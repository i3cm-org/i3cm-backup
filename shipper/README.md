# i3cm-shipper

The backup drone of an i3cm instance. It reads every tenant's change stream from the kernel's
backup routes, turns each transaction into a hash-chained entry, and writes the entries, the
contents they refer to and signed head states to one or more S3 targets with Object Lock. It
also replicates targets, watches them, and fetches a set back into an exchange format for a
restore.

The drone holds no database credentials and never writes to the kernel. It is an ordinary
account with read access to the backup routes; its token is read from a file. Under `i3cm-start`
it runs as a drone in its own container and takes its configuration from the kernel and its
credentials from secrets (section 6); by hand it runs with a configuration file.

A test bench against a real kernel (two drones, restores with the kernel's `restore`, both
phases, redaction) is in [bench/](bench/README.md).

## 1. What it does

- **Reads** `GET /v1/backup/tenants` once per round and, per target and tenant,
  `GET /v1/backup/tenants/<tenant>/changes?after=<n>&maxRows=<m>` (NDJSON: one head line per
  transaction, its rows, an end line). Contents come from the link a content row carries.
- **Keeps its own position per target and tenant.** A target that fails does not hold up any
  other target; a tenant that fails does not hold up any other tenant.
- **Checks the source.** Every read that extends a chain starts one `seq` before the position;
  the transaction there must match the anchor (id and commit time of the last transaction
  read). `lifeId` and `createdAt` of the tenant must not change. A source that was rolled back
  or renumbered raises `backup.source_rewound`; the chain takes nothing more.
- **Writes** segments (runs of entries), manifests, contents, a tenant list and signed head
  states. Nothing is ever overwritten: every write is `If-None-Match: *`, under retention.
- **Renews the retention** of every record of a running set, so a set that runs for years
  stays complete.

What it does not do: restore (that is the kernel's `restore` command, which reads the exchange
format `fetch` writes), delete (only `retire-set`, with administrator credentials), or keep
plaintext of tenants on disk.

## 2. Rounds

One round:

1. `tenants` is read once. `401` ends the round (see *Token* in section 6); `403` writes nothing, not even a head
   state (`backup.source_denied`); an unreachable kernel writes head states only and raises
   `backup.source_unreachable` after `alerts.warn` (warning) and `alerts.alarm` (alarm).
2. Every target is prepared: Object Lock and conditional writes are probed once per start
   (whole records and records in parts), uploads left open by a crash (older than an hour) are
   aborted, the set is
   opened or begun, keys of replaced sets are removed from the volume, and a new set is begun
   if the policy asks for one (section 4).
3. Every tenant of every target is read, the largest lag first, one answer of up to `max_rows`
   rows (head lines included) per tenant and round. The answer starts one `seq` before the
   position, so the transaction at the position can be compared with the stored anchor (its
   `txn` id and commit time); when that transaction alone fills the answer, a second answer
   follows from the position. An answer also stops between two transactions once it holds half
   of `buffer_budget`. Only complete transactions are taken; an answer with a gap or without its
   end line (also one whose connection breaks off) adds nothing and is asked again next round.
   A content row or purge log row that cannot be read keeps `complete` below it and raises
   `backup.ship_error`. When a tenant has more to read and the round wrote something, the next
   round follows after a second instead of `poll_interval`. A round that read but wrote nothing
   and failed (the target refuses writes) doubles the pause, from `poll_interval` up to 15 min,
   until a round writes again. `429 backup.too_many` on `changes` waits as told
   and asks again; `403` raises `backup.source_denied` for the target; `401` ends the round
   after what was read is written.
4. Collected entries are written by the flush rule of the target. When the collected entries of
   all targets together exceed `buffer_budget`, the largest collected chains are written at
   once, also in the middle of the round.
5. Contents named by the written entries are fetched and written (section 5).
6. A tenant list (when the tenants changed), the head state and the alerts follow; the state is
   saved. The tenant list names every chain of the set, also of tenants that were purged or
   left the scope since (with their last row). A head state follows a round that wrote
   something; while a target catches up, at most one every `min(heads_interval, 30 s)`, and one
   as soon as a round ends caught up; otherwise one every `heads_interval`. A sealing head state
   that could not be written is written again, also after a restart. The first head state after
   a start (or after one whose write was not confirmed) continues number and hash of the newest
   one on the target, so a crash between head state and state file does not fork the chain of
   head states. After a lost state, a chain whose manifests cannot be read yet is left out of
   the head states and tried again every round; it is never named empty.

## 3. Entries, segments, manifests

An **entry** is one transaction: a header line
`{"v":3,"seq":…,"txn":…,"at":…,"prev":"<hash of the previous entry>"}` followed by the
kernel's lines byte for byte. Its hash is the SHA-256 of these bytes; the first entry of a
chain has `prev` = 64 zeros.

A **segment** is a header line and a run of entries, zstd-compressed and sealed with the set's
data key under a context that binds the chain pseudonym and the range. A segment larger than
`inline_max` is written as a record in parts. A transaction larger than
`policy.flush.max_bytes` is not collected: from the row that crosses the limit on, it is
compressed, sealed part by part and uploaded as a segment of its own while the answer is read.
The upload is completed (after the entries collected before it) only when the answer is
complete; an answer that breaks off aborts it, and nothing is visible on the target.

A **manifest** names the segment, the contents written since the previous manifest
(`blobs`) and the contents waived since then (`waived`), and chains to the previous manifest
by hash. A manifest with `count = 0` (key suffix `k > 0`) lists contents only.

A **record in parts** is a multipart upload whose parts are each sealed under
`part:<key>:<n>:<last|more>`; the manifest names the size and SHA-256 of each part. Contents
above `inline_max` are read from the kernel in ranges of `part_size`, a SHA-256 runs over the
plain bytes, and the upload is completed only if size and SHA-256 match the content row;
otherwise it is aborted and nothing is visible.

## 4. Sets

A **set** is everything one drone writes to one target under one data key, below
`sets/<set>/`. A set's descriptor (`set.json`) is signed and names the instance, the drone, the
signing key, the target, the scope, whether it is encrypted, its holders, its generation, its
predecessor, and whether it was begun beside that one while it still ran (`beside`).

**Holders.** In an encrypted set the data key is wrapped with age for every recipient in
`holders`; any one of them opens the set. `holder-add` wraps it for one more. For a tenant
target from a change stream the drone does so itself when a holder is linked; an instance
target gets a new holder in its running set only by `holder-add`. A holder removed, or a change
of `encrypt`, takes effect with the next set; two holders with the same key count once.

**A new store.** When a tenant target from a change stream names another `s3.endpoint` or
`s3.bucket` (the tenant changed it and the operator's entry followed), the drone begins a new set
in the new store from the start of each chain; the old store keeps its sets. An instance target whose
store is changed by hand goes on with its set when the set is there; stop the drone before you copy
the bucket, since rounds missing in the copy are not noticed. When the set is not there, the drone
begins a new one from the start of each chain. An unfinished snapshot is not begun again: the drone
writes nothing and raises `backup.snapshot_incomplete`; a finished one stays as it is.

**Ownership** (a lost state, or several drones on one target). The newest descriptor decides:

| The target holds a set … | The drone … |
|---|---|
| of its own drone name, signed with its own key, key on the volume | continues it |
| of its own drone name, signed with another key (empty volume) | begins a new set naming the old one as predecessor; never writes to the old one |
| of another drone name or instance (also with the state still there) | writes nothing into the sets and raises `backup.target_foreign` |

While the descriptor of the predecessor cannot be read after a lost state, the drone writes nothing
to this target and raises `backup.ship_error` each round: it cannot tell yet whether the old set
still runs.

**A new set** begins on `new-set --target T [--force]`, when `policy.set.generation` is raised,
when the set reaches `policy.set.max_age`, and, with `policy.set.on_rewind = "new-set"`, when a
chain was rewound. It is built beside the running one from `seq` 1 of every tenant (overlap).
Once it holds every chain of the old set as far and complete, and lacks no row the old one could
read, the old set gets a last head
state naming its `successor`, and its data key is removed from the volume (after a crash in
between, at the next start). `new-set` is refused while the current set lacks something the
source had; `--force` begins anyway and switches as soon as the new set has its first head
state, so the old set's last head state shows how far it got. While a set is being built,
`new-set` is refused; `--force` then lets that set take over with its next head state, however
little it holds yet: from there on it is the one `fetch` and `replicate` take for the current
one. It is the way out when the new set alone lacks a row and so never takes over by itself.

**Retention.** A record of a running set with less than half of `policy.lock.days` left is
locked again for `lock.days` from now. The drone goes through the set in a slow pass (at most
1000 records per round, a new pass every quarter of `lock.days`). A refused renewal raises
`backup.retention_error`, a warning, and an alarm once the earliest affected record has less
than a quarter of `lock.days` left. A replaced or sealed set is no longer renewed; `retire-set`
deletes it once its retention has passed. `replicate` copies descriptor, holder files,
segments, contents and manifests up to the newest signed head state, then every head state not
yet on the replica in order, each only if it follows the one before (number and hash of its
predecessor) and with the tenant list it names, checked against it; a head state that does not
follow raises `backup.heads_invalid` and is not copied. Records in parts are read and copied
part by part. `replicate` renews running sets on the replica in the same way.

**Snapshot.** With `mode = "snapshot"` the drone fixes each tenant's highest `seq` in its first
round, reads up to it, and seals the set: the last head state has `sealed: true` and the info
`backup.snapshot_complete` is raised (`backup.snapshot_incomplete` when a tenant does not reach the
point). Tenants that come later are not in it. After sealing the
drone neither writes nor asks the kernel anything. After a lost state it takes the snapshot
point from the set's first head state.

## 5. Contents

A content row `opened` names an object, the SHA-256 and size of its content, and a download
link. When the entry is written the content becomes pending. It is written once per set and
chain under an HMAC name of chain and SHA-256 (a HEAD first: nothing is fetched twice), whole
up to `inline_max`, otherwise in parts. Two targets of one drone share a fetched content within
a round (contents up to `downloads` × `part_size`).

- `policy.binaries.when`: `immediately` and `with_flush` send pending contents in the round
  their entry is written; `window` only inside the daily UTC window `policy.binaries.window`
  (`"HH:MM-HH:MM"`).
- `429 backup.too_many` waits as told and asks again; `503 content.not_restored` tries again
  after `Retry-After`.
- A content that is gone or differs from its row is **missing**. It is waived once a later
  entry of the chain for the same object carries a `purge_log` row `purged` (it waives its
  `target` and every id in `summary.ids`) or `redacted` with a replacement content, which is
  then pending itself (fetched through the row's link). A redaction of attributes or texts only
  waives nothing: the kernel keeps the content. Waived contents are listed in the next manifest.
- A content missing longer than `alerts.alarm`, or answered with `404 content.lost`, raises
  `backup.content_unavailable` (one alert per chain, naming the object ids, never a hash).
- While a content is pending, the chain's `complete` stays below its `last`.

## 6. Configuration

TOML, unknown keys are refused. Sizes take `KiB`, `MiB`, `GiB`; durations `s`, `m`, `h`, `d`.

```toml
instance = "erp-prod"
drone = "erp-prod-fast"            # default: the instance name; A-Z a-z 0-9 . _ -, at most 64
profile = "fast"                   # fast | remote
mode = "continuous"                # continuous | snapshot
state_dir = "/data/state"
keys_dir = "/data/keys"
signing_key_file = "/run/secrets/signing.key"
ca_file = "/etc/i3cm-shipper/ca.pem"      # own CA beside the system's roots; empty file: none
heads_interval = "5m"
# poll_interval = "10s"            # from the profile unless given
max_rows = 10000
downloads = 4                      # 1 to 8
inline_max = "8MiB"                # at most part_size
part_size = "16MiB"                # 5 MiB to 1 GiB
buffer_budget = "128MiB"
trusted_heads_keys = []            # replicate, watch, fetch, sets
trusted_ack_keys = []              # acknowledgements of replicas
run_interval = "5m"                # drone with the module backup: records of runs at most this often (10s to 1d)
run_retention = "30d"              # drone with the module backup: own records kept this long (2d to 3650d)

[alerts]
webhook = "https://alerts.example.org/hook"
warn = "1h"
alarm = "24h"
dead = "2h"                        # read by watch and replicate only

[[target]]
name = "inhouse"                   # [a-z0-9-], at most 40 characters
scope = "instance"                 # instance | tenant
# tenants = ["<id>", "<id>"]       # instance targets: only these tenants
# tenant = "<id>"                  # tenant targets: the one tenant
encrypt = true
holders = ["age1…"]
location = "rack 2"
avv = ""
s3 = { endpoint = "https://s3.example.org", bucket = "backup", prefix = "erp/", access_key_file = "/run/secrets/s3-access", secret_key_file = "/run/secrets/s3-secret" }

[target.policy]
round_times = false
flush = { on = "first", max_bytes = "8MiB", max_age = "50s" }   # on: size | time | first
binaries = { when = "with_flush" }                              # immediately | with_flush | window
lock = { mode = "compliance", days = 30, require = true }
set = { generation = 0, on_rewind = "stop" }                    # max_age = "365d" optional

[[replica]]
name = "offsite"
via = "inhouse"
mode = "pull"                      # pull | push
```

**Profiles** fill what is not given:

| | `fast` | `remote` |
|---|---|---|
| `poll_interval` | 10 s | 300 s |
| `policy.flush.max_bytes` | 8 MiB | 64 MiB |
| `policy.flush.max_age` | 50 s | 600 s |

`status` prints the effective values. The configuration is refused at start when a key is
unknown, `downloads` lies outside 1 to 8, `part_size` outside 5 MiB to 1 GiB, `inline_max` above
`part_size`, `flush.max_bytes` above `buffer_budget`, a target name repeats, `tenants` is given
for a tenant target, or a replica has no target of its `via` name.

**Kernel.** `run`, `once` and `new-set` take `--server <url>` and `--token-file <file>` (or
`I3CM_SHIPPER_SERVER`, `I3CM_SHIPPER_TOKEN_FILE`). By hand the address must be `https://`; a
plain `http://` address is refused unless `--insecure-http` (`I3CM_SHIPPER_INSECURE_HTTP`) is
given, meant for tests against `mock`. As a drone the address is the relay of its deployment
(`http://kern:8480`) and plain `http://` is allowed. Redirects are not followed. A tenant row
without `seq` makes the answer of `tenants` invalid.

**Token.** The token file is read again every 60 s and at once after a `401`. While a token is
held, a missing, unreadable or empty file changes nothing; before the first token the drone
waits (no request, no alert). A line end at the end of the file is dropped; a file with white
space or control characters inside is no token. A new token is confirmed with
`GET /v1/drones/me` before the previous one is let go; refused there (`401`), the drone goes back
to the previous token and does not take the refused one again until the file holds another.
When the kernel refuses the token in use (`auth.invalid_token`, `auth.revoked_token`,
`auth.expired_token`) and there is no previous one, the drone reads the file after 1, 2, 4 and
8 s, then every 15 s, and goes on with a new token; after 120 s without one it ends with **exit
4**. Another `auth.*` id refuses the account: **exit 3** at once. What was written is kept
either way. `once` ends at the first refusal with the same codes. It ends with exit 1 when a
target had errors or the tenant list could not be read, for example because the kernel does not
answer. Its line per target has `pending`, the contents that still wait; that alone is no error.

**CA.** `ca_file` (PEM) adds certificates to the system's roots (`SSL_CERT_FILE` or the system's
store) for the targets and the webhook; an empty file adds none; anything but certificates is
refused. The webhook does not follow redirects.

### Running as a drone

Started with `--token-file` and without `--config` (the fixed command of a deployment is
`/i3cm/i3cm-drone --server http://kern:8480 --token-file /run/secrets/token`; no command means
`run`), the shipper runs as a drone:

- **Configuration** from the settings of its `base:DroneConfig` (`GET /v1/drones/me`, field
  `config.settings`), read every 60 s: a JSON object with the keys of the file. `state_dir`,
  `keys_dir`, `signing_key_file` and `ca_file` are fixed (`/data/state`, `/data/keys`,
  `/data/signing.key`, `/run/secrets/secret.ca-bundle`) and refused when given;
  `s3.access_key_file` and `s3.secret_key_file` are refused. `drone` defaults to the name of the
  drone account. `config.paused` (kernel 0.13) makes the drone rest: no round runs and no change of
  the configuration takes effect until it is taken back; `status` names since when (`paused`).
- **Only TLS with names:** every `s3.endpoint` is `https://<host>` on port 443 without a path,
  the webhook `https://<host>/…` on port 443; `http://`, another port, an IP address or a user in
  the address is refused. `path_style` stays `true`.
- **Secrets** in `/run/secrets/secret.<name>`: `s3-credentials` (`{"<target>": {"access_key",
  "secret_key", "endpoint", "bucket"}}`; `endpoint` and `bucket` optional for instance targets,
  required for tenant targets, and when given they must match the target), `ca-bundle` (PEM, may
  be empty), `webhook` (an address that replaces `alerts.webhook`, may be empty). Values are
  never logged; an error about `s3-credentials` names line and column only.
- **Not ready:** a target without a matching entry in `s3-credentials` raises
  `backup.target_not_ready` and is left out with the replicas filled from it; the other targets
  run. A host of a target or the webhook that is not among the egress names the kernel lists
  (`config.egressHosts`; `host` or `host:443`), or more than 8 hosts, give a warning (log,
  `status`); whether a name was approved the drone cannot see.
- **Kernel address:** plain `http://` only to `kern` (the relay of the deployment) or the
  loopback; otherwise `https://` as by hand.
- **End:** `SIGTERM` or `SIGINT` end the drone (and `run` by hand) after the step in progress,
  with exit 0. A step still running after `--stop-grace` (default `20s`, also
  `I3CM_SHIPPER_STOP_GRACE`) is cut off where it waits, with a warning, and the program ends with
  exit 0; should the step not even give way to that, the process ends 5 s later regardless. Keep
  the grace at 25 s or below (the deployment kills the container after 30 s; above it the drone
  warns at its start). A second signal changes nothing: by hand, Ctrl-C ends the program within
  the grace too. The
  state survives this as it survives a crash (state files replaced atomically, nothing
  unconfirmed counted as written, uploads left open aborted later).
- **Memory:** one line of `changes` is at most `buffer_budget / 2`, in the drone at most 16 MiB.
- **Refused configuration:** settings that cannot be read or are not allowed, or secrets that are
  not what they should be, change nothing in running operation and raise
  `backup.config_invalid`; at the start nothing runs until a valid configuration comes. A
  `/data/config.toml` is not read; while it lies there, `backup.config_invalid` says so.
- **Changes** of the settings or the secrets take effect at the next reading: the drone lets go of
  its targets and takes them again; collected entries not yet written are read again. A
  configuration that cannot be built (the one in effect is then built again) is tried again only
  when settings or secrets change, or after 5, 10, 20, 40 and then every 60 minutes;
  `backup.config_invalid` stays meanwhile.
- **Volume:** only `/data` is written. The signing key is created at the first start; its public
  part is logged (`signing key created`) and shown by `status`. `/data/state/drone.json` holds the
  drone's name, signing key, targets, targets not ready and its own alerts.
- **Image** (`Dockerfile`): the program at `/i3cm/i3cm-drone`, user 10001, a read-only root file
  system, the CA roots at `/etc/ssl/certs/ca-certificates.crt`; no shell. The manifest of the
  kind of drone is `drone-manifest.json`.

### Drone with the module `backup`

When the module `backup` is installed (the operator tenant has a room `backup`), the drone reads
its targets from objects instead of the settings, every 60 s with the rest of its configuration.

- **Targets and holders:** each `backup:Target` in the room `backup` is a target; its holders are
  the `backup:Holder` objects at its end `holders` (their `recipient`). The object maps to the
  file form: `encrypt = !plaintext`, `s3.path_style = !virtualHost`, `policy` is the JSON text of
  `[target.policy]`; the profile fills what it leaves out. The drone needs the profile
  `backup:drone` to read them (besides the right to read the change streams).
- **Precedence:** with the module, the objects rule. Instance targets and tenant targets in the
  settings are ignored, with a hint in the log and in `status`; replicas of the settings stay. A
  replica whose `via` target is gone is left out. Without the module (no room `backup`, the type
  unknown, or a kernel without `GET /v1/rooms`) the settings rule as before; one reading without
  the module changes nothing, the second switches. When no target object is readable the
  settings' instance targets keep running and `backup.config_invalid` (drone scope) says why;
  when no target runs at all, `backup.config_invalid` says that too. Renaming a target object
  makes it a new target (keys under the new name in `s3-credentials`, a new set).
- **Checks the kernel cannot make**, by the drone: the name (`[a-z0-9-]`, at most 40 characters,
  unique), `https://<host>` on port 443, `scope = "instance"` only (the operator tenant backs up
  the instance), `tenants` only with `scope = "instance"`, a prefix only here, the policy limits
  (`flush.max_bytes` 1 MiB to 64 MiB and at most `buffer_budget`, `flush.max_age` 10 s to 1 h,
  `lock.days` 7 to 400, `set.max_age` at least 1 d), at least one holder when encrypted, and at
  most 5 targets (the oldest by creation win). An object that fails makes only its own target
  `backup.config_invalid`; the others run. A target without keys in `s3-credentials` is
  `backup.target_not_ready` as before.
- **Unreadable objects:** when the object API cannot be reached, or an object it listed does not
  come back in the batch read, the configuration in effect stays.
- **Records of runs:** the drone writes a `backup:Run` per target into the room `backup` when
  the state advanced (a tenant's shipped or complete `seq`, a new set, a sealed set) at most every
  `run_interval`, and at once when the alerts of the target changed, unless the last such record
  is younger than `run_interval`. A record names the tenants that changed (`name`, `shippedSeq`,
  `completeSeq`, `shippedAt`, `headSeq`, `headAt`, `redacted`, `purged`), its alerts, events and
  hints; events are `new_set`, `snapshot_complete` or `snapshot_incomplete`, and `holder_added`. At least every 24 h a
  record is `full: true` with every tenant of the scope. Transactions of the operator tenant that
  only wrote or deleted records of runs count as no progress, so records beget no records (a
  deletion names no type: the drone remembers the ids it deleted). The drone deletes its own
  records older than `run_retention` (at least 2 d), never the newest full record of a target nor
  any after it; records of a target no longer configured go after twice the retention. A record
  the kernel refuses to delete, because something refers to it for example, stays; the others go,
  and a hint in the next records names how many stay and the first of them. Such a record is tried
  again after a day. It lists
  them narrowed to itself, and runs again at once while more wait. When it cannot read its own
  records (the profile lacks `read` on `backup:Run`), `backup.config_invalid` says so.
  `/data/state/runlog.json` remembers what was last recorded. Details of alerts in a record are
  one line of at most 300 characters.
- **Tasks:** when a person must act, the drone attaches the part type `tasks:Task` to the
  `backup:Target` (`subject` says what, `status: open`, `role: backup:owner`, no `origin`):
  the object is invalid (a new set without a holder included), the target is not ready, or the
  target cannot be written to for `alerts.warn`. When the cause is gone the drone detaches it,
  after ending the links at the task's ends (assignees, parent and the others). Where the kernel
  or `tasks` refuses the role (`attribute.unknown` for `role`, `tasks.role_reserved`,
  `tasks.role_invalid`), the drone attaches without it while it runs and logs that once. An
  attach after a detach starts afresh. The drone never closes a task; one with a role cannot be
  closed and ends with the detach. Its own tasks are those with the role `backup:owner`, and
  without a role those on targets it attached them to itself (kept in `/data/state/tasks.json`,
  so a restart keeps them; a task with the former `origin: backup` counts too). A task someone
  else attached is neither changed nor detached; the drone's message waits until it is gone.
  Without a role a person may close the drone's task; it stays closed until the cause changes.
  When `tasks` reserves the part on a target to the module's bearer (`tasks.part_reserved`, also
  after `tasks.role_reserved` and the try without the role; a drone counts
  as the bearer only where the kernel registers its account with the module, which no release up to
  0.13.0-alpha.4 does), the drone attaches nothing more, logs it once and tries again after an hour;
  the cause stays in the record of the run. Tasks are attached in the operator tenant only.
- **Tenant targets** come from the change streams of the tenants: a `backup:Target` with
  `scope = "tenant"` and its `backup:Holder`s in a tenant's own room `backup`, created by the
  tenant's admin. The drone reads the rows of `t_backup_target`, `t_backup_holder` and
  `r_backup_target_holders` (and the deletions in `object_state`, which name no type) in passing
  for tenants a target reads anyway, and reads the others for this alone (nothing written, no
  contents fetched). `/data/state/discovery.json` keeps, per tenant, the `seq` read up to and what
  was found. A tenant's targets count only once its stream is read up to the highest `seq` of the
  round the reading began in.
  - The target is named `<tenant id>/<name>` (`name`: `[a-z0-9-]`, at most 40 characters); its
    store prefix is fixed to `<tenant id>/<name>/`. `scope` must be `tenant` with `tenants` empty
    or the own id; a prefix is refused.
  - The tenant's objects are foreign input. The target runs only when the operator's entry under
    its full name in `s3-credentials` names the same `endpoint` and `bucket`, and, where the kernel
    lists egress names, the host is among them. Without an entry the target **waits for the
    operator**: a hint in `status` (`waiting`) and the next record, no alert. With an entry,
    anything missing or not matching is `backup.target_not_ready` with what is missing.
  - Limits (both sides): `flush.max_bytes` 1 MiB to 64 MiB and at most `buffer_budget`,
    `flush.max_age` 10 s to 1 h, `lock.days` 7 to 400, `set.max_age` at least 1 d or unset, at
    most one new set a day by the policy (`set.generation` and `set.max_age` together), and five
    targets per tenant (the sixth by creation is refused; it takes a free place once it is saved
    again), `lock.require` not `false`. A target that breaks a rule is
    `backup.target_not_ready` with the reason once the operator's entry is there, a hint before.
  - The tenant's objects are bounded in the drone: a read keeps at most 10 000 lines or 4 MiB
    for discovery (only rows of the three tables, and of a deletion only the id of a known
    object; a read that holds more is read again by discovery on its own); per tenant five
    targets, the names of 100 more, 250 holders and 250 links are kept, the rest counted as left
    out (links of deleted targets make room first). Reasons and hints from a tenant's text are one line of at most 200 characters; at most
    five targets per tenant are named, at most ten waiting targets in a record of a run, and at
    most 20 hints per record. Discovery reads at most 50 answers per round over all tenants, in
    turn, and changes of the targets found reach the configuration at most once a minute.
  - Changes follow the stream: a holder linked is added to the running set; a holder unlinked or
    `plaintext` changed takes effect with the next set; a changed address or bucket is not ready
    until the operator's entry follows, then a new set begins in the new store; a deleted target
    gets what was read written and a last head state (in the background, at most 30 s), then
    nothing more. A target that leaves for another reason (the operator's entry removed or
    changed, not ready, the tenant's stream read anew) gets no last head state.
  - After a lost state a tenant target comes back from its own sets; the discovery state is
    rebuilt from the sets of an instance target of the drone, or, without one, by reading each
    tenant of the scope once from the beginning.
  - The records of runs cover tenant targets; they and the tasks lie in the operator tenant. **The
    tenant's admin sees nothing of the backup in this version.**

## 7. What lies on a target

Below `s3.prefix`; `<p>` is a chain's pseudonym in the set (the chain of tenant `<id>` is
`t-<id>`), numbers have 20 digits.

| Key (below `sets/<set>/`) | Content |
|---|---|
| `set.json` | signed descriptor (kind `set`) |
| `holders/<holder>-<rand>.age` | the data key wrapped for one holder |
| `tenants/<time>-<rand>.age` | sealed tenant list (the rows of `tenants`) |
| `c/<p>/s/<first>-<last>-<rand>.age` | segment |
| `c/<p>/m/<first>-<last>-<k>.json` | manifest (version 3) |
| `c/<p>/b/<name>.age` | content, whole or in parts |
| `heads/<time>-<n>.json` | signed head state (kind `heads`): per chain `last`, `last_entry`, `manifest`, `complete`, `closed`, `source_seq`, `oldest_incomplete`; also `drone`, `sealed`, `snapshot`, `tenants`, `successor` |
| `acks/<replica>/<p>/…json` | signed acknowledgement of a replica |

`probe/` (outside the sets) holds the probes of the start check and of `probe-lock`.

In an encrypted set tenant ids, rows and contents are sealed; visible are pseudonyms, ranges,
sizes, times, hashes of entries, manifests and stored bytes, and the structure of the set. In a
plain set (`encrypt = false`) the same objects are framed, not encrypted.

## 8. Alerts

Alerts go to `alerts.webhook` when raised and when they end. An event the webhook does not take
waits in the state and is sent again, in order, after 10 s, doubling up to 15 min; one refused
20 times is dropped with a log line; at most 1000 wait. Ids:

| Id | When |
|---|---|
| `backup.lag_warn`, `backup.lag_alarm` | the oldest transaction not complete on a target is older than `warn` / `alarm` |
| `backup.source_unreachable` | the kernel cannot be reached |
| `backup.source_denied` | the kernel refuses the drone's right |
| `backup.source_gap` | an answer left out a `seq` |
| `backup.source_rewound` | the source was rolled back or renumbered |
| `backup.tenant_out_of_scope`, `backup.tenant_closed_incomplete` | a tenant left the scope; a purged tenant's chain ended below its highest `seq` |
| `backup.content_unavailable` | a content does not come and was not waived |
| `backup.ship_error`, `backup.heads_error` | a write failed |
| `backup.no_object_lock`, `backup.no_conditional_put` | the target is unfit; nothing is written |
| `backup.target_foreign` | the target belongs to another drone or instance, or `drone` or `instance` was changed |
| `backup.fork` | the target holds manifests the state does not follow |
| `backup.retention_error` | the retention could not be renewed |
| `backup.snapshot_complete` | (info) a snapshot set is sealed |
| `backup.snapshot_incomplete` | (alarm) a snapshot set is sealed, but the named tenants do not reach the snapshot point: a rewound or purged tenant, or rows that cannot be read; or an unfinished snapshot is not on the target any more (another bucket or prefix). It stands as long as the set; a one-shot command exits 1 |
| `backup.config_invalid` | (drone) the configuration or a secret cannot be read or is not allowed; the one in effect stays. Also while a `/data/config.toml` lies on the volume |
| `backup.paused` (level `alarm`) | (drone) `paused` is set in the drone's `base:DroneConfig` (kernel 0.13): the drone rests, nothing is backed up |
| `backup.target_not_ready` | (drone) a target has no matching keys in `s3-credentials`; the other targets run |
| `backup.config_invalid` per target | (drone with the module `backup`) a `backup:Target` object fails a check; the other targets run |
| `backup.config_invalid`, key `module-unreadable` | (drone with the module `backup`) no `backup:Target` object is readable; the instance targets of the settings keep running |
| `backup.config_invalid`, key `nothing-runs` (level `alarm`) | (drone with the module `backup`) no target runs: the drone backs up nothing |
| `backup.config_invalid`, key `run-retention` | (drone with the module `backup`) the drone cannot read its records of runs, or the kernel refused their retention as a whole (the right to delete them is missing, say); single records it refuses are a hint, and a kernel not reachable or busy for a moment raises none (another try in 5 minutes) |
| `backup.config_invalid` (module unreadable) | (drone with the module `backup`) the module's objects could not be read for 10 minutes (a holder the drone may not read, say); the configuration in effect stays |
| `backup.target_dead` | (`watch`, `replicate`) no head state for `dead`; not for sealed sets or sets whose chains are all closed |
| `backup.set_invalid`, `backup.set_without_heads`, `backup.heads_invalid`, `backup.heads_rollback` | (`replicate`, `watch`) a descriptor or head state does not verify, two sets run at once, a set has no head state |
| `backup.replica_behind`, `backup.replica_error` | (`replicate`) |

## 9. Commands

| Command | |
|---|---|
| `run --config C --server U --token-file F` | ship continuously, by hand |
| `[run] --server U --token-file F` | ship continuously as a drone (no `--config`); no command means `run` |
| `once …` | one round, then exit |
| `new-set --config C --server U --token-file F --target T [--force]` | begin a new set beside the current one |
| `replicate --config C --from T --to R [--loop]` | copy a target's sets to a replica (pull, or push beside the in-house target) |
| `watch --config C --target T` | dead man's switch: exit 2 if the newest head state is too old |
| `fetch --config C --target T --identities I --out DIR [--set S] [--tenant X]… [--until SEQ \| --until-time T] [--phase rows\|contents\|all]` | a set in the exchange format, up to a state, in one run or in two phases |
| `verify-export DIR [--complete]` | check an exchange directory as the restore reads it (`--complete`: pending contents are errors) |
| `sets`, `status` | list the sets of a target; effective configuration, public signing key and, per chain, positions and counts (never a content's hash). `status` without `--config` reads the drone's volume (`/data`) |
| `holder-keygen`, `holder-add`, `set-key` | holders and data keys |
| `signing-keygen`, `init-bucket`, `probe-lock`, `retire-set` | setup and retirement |
| `mock --listen A --token-file F` | an in-memory stand-in for the kernel's backup routes (a test tool) |

**Exchange format** (`fetch`), read by the kernel's `i3cm-server restore --from DIR`:
`tenants.json` (the rows of the set's newest tenant list for the tenants fetched);
`changes/<tenant>/<first seq, 20 digits>.ndjson` with the kernel's lines from seq 1 up to the
state, without the end line (`<tenant>` is the tenant id as a lower case UUID, the form the
restore reads); `blobs/aa/bb/<sha256>` (each content once, only whole and checked);
`export.json` (`exportId`, a UUID, and `createdAt`). The shipper's own files lie under `shipper/`,
which the restore does not read: `fetch.json` (instance, target, set, drone, filter, state per
tenant, tenants left out, phases), `verify.json` (per chain: head, entries checked, state, hash,
later redactions and purges, counts of pending, waived and skipped contents with a few examples,
problems; tenants left out; `ok`), `contents.ndjson` (per content: tenant, object, seq, SHA-256,
size, current at the state, present / pending / waived / skipped with the reason),
`later/<tenant>.ndjson` (the head and the redaction or purge rows of each transaction after the
state: the targets and the new values, never an old value), `tmp/` and `lock`. The directory is
plain text of the tenants: `fetch` creates its directories with mode 0700 and its files with
0600, and holds `shipper/lock` while it writes, so two runs never write into one directory.

- **Tenants:** `--tenant` takes an id or a name of the tenant list, repeatable or comma
  separated; an unknown name, or one that more than one tenant carries, is refused before
  anything is written. Without it, every tenant of the set. A tenant whose id is no UUID is
  refused (`ok: false`).
- **State:** `--until SEQ` for exactly one tenant; `--until-time T` per tenant the largest seq
  up to which every transaction is no later than T (a transaction at exactly T belongs to it).
  All entries are checked to the signed head state either way.
- **Left out:** a tenant without a transaction up to the state, or whose chain does not check
  out, is not in the directory and is listed under `left_out` in `fetch.json` and `verify.json`.
  A tenant named with `--tenant` that is left out makes the export not ok. A chain that fails
  leaves no rows behind: its files appear only when the whole chain checked out.
- **Phases:** `rows` writes everything but the contents and lists every content as pending; it
  runs once per directory. `contents` fetches what is pending into a directory of phase rows,
  current contents first, then the others from new to old; it can be cut short and run again,
  takes neither `--tenant` nor a state, and a content it cannot fetch stays pending. `all`
  (default) does both.
- **Skipped contents:** a content whose object was purged up to the state, or which a later
  redaction up to the state replaced, is never loaded by the restore. `fetch` does not fetch it
  and lists it as `skipped` with the reason (`purged`, `replaced`); `verify-export` does not miss
  it. So the plain text an operator redacted or purged does not come back into an export at a
  later state. Consequence: a restore with `--until` below the state of the export lacks them
  and reports them lost (exit 8). To restore an earlier state, fetch with that state
  (`--until`, `--until-time`); `verify-export` warns when an export has skipped contents.
- **Runs cut short:** the run that holds `shipper/lock` removes what earlier runs left in
  `shipper/tmp/` and their temporary files before it writes. A phase rows that did not finish
  (no `export.json`) leaves a directory to delete before running again.
- **Replicas:** a replica is read under its own name (`--target R`); its descriptors name the
  target it is filled from, which `fetch` takes from the replica's `via`.
- **Findings** that block a restore without a decision (`ok: false`): a descriptor or head state
  that names another target or instance, a newer head state that does not verify, a chain that
  does not check out, a row naming a content without a proper SHA-256, a tenant asked for and
  left out.
- **Output:** problems in `verify.json` are counted in full and kept up to 20 per list; a
  content that fails is not asked for again in the same run. stdout gets counts per chain; object ids and problems are in `shipper/verify.json`
  and `shipper/contents.ndjson`.
- **`verify-export`** reads every file line by line and checks what the restore checks on the
  directory alone; it cannot check the tables, columns and modules of the instance restored into.
- **The restore's exit codes** (kernel): 0 restored; 1 a tenant failed, also when the
  instance holds its id or name already (`restore.tenant_exists` in the report; a later kernel may
  exit 3 when every failure is of that kind, as of 0.12.10 and 0.13.0-alpha.1 none does); 8
  restored, but contents were missing in the directory and are lost (`content.lost`); 9 the
  `--report` file could not be written. The others are restored in any case; the report names
  each tenant with its result.

## 10. Limits

**Known limits**

- **Only MinIO is tested as a store.** AWS S3 and other S3-compatible stores are untested: how
  they keep and report checksums of parts, how they name a record in parts (ETag, composite
  checksum), how strictly Object Lock refuses deletes and overwrites, and how
  `GetObjectAttributes` lists the parts of a record may differ. Before relying on another store,
  run `init-bucket`, `probe-lock` and one round with a record in parts against it (the drone's
  start check writes such a probe) and fetch it back.

- `fetch` holds per tenant the content versions open at the end and the objects redacted or
  purged, and per set the listing of its contents (from the manifests); rows and contents are
  streamed.
- Contents are fetched one after the other; `downloads` is checked but not yet used for
  parallel fetches.
- Content shared between targets is fetched once per round only up to `downloads` ×
  `part_size`; larger contents are fetched once per target.
- A lost state is rebuilt by reading the set's segments again, part by part; this takes time
  proportional to the set.
- A manifest names waived contents by their bytes: when an object with the same bytes comes after
  the manifest that waived them, `fetch` calls its content waived instead of pending until it is
  on the target.
- Every start leaves two small probe records under retention on each target.
- A tenant's admin sees nothing of a tenant target's state in the tenant; records of runs and
  tasks lie in the operator tenant.
- Without an instance target, a lost discovery state means reading every tenant of the scope
  from the beginning once (rows only).

## 11. Store permissions and state files

**Permissions on a target** (AWS names; other stores map them the same way). GetObjectAttributes
has no action of its own: it runs under `s3:GetObject`. With SSE-KMS the key's `kms:Decrypt`
and `kms:GenerateDataKey` are needed as well.

| Who | Actions |
|---|---|
| the drone (`run`, `once`, `new-set`, `holder-add`) | `s3:PutObject` (also creating, uploading and completing records in parts), `s3:GetObject` (reads, ranges, HEAD, GetObjectAttributes for the parts of a record), `s3:ListBucket`, `s3:ListBucketMultipartUploads`, `s3:AbortMultipartUpload`, `s3:GetBucketObjectLockConfiguration`, `s3:PutObjectRetention` |
| `replicate` | on the source as `fetch`; on the replica as the drone |
| `fetch`, `watch`, `sets`, `set-key` | `s3:GetObject`, `s3:ListBucket` |
| `retire-set` | `s3:ListBucketVersions`, `s3:DeleteObjectVersion` (and `s3:GetObject`, `s3:ListBucket`) |
| `probe-lock` | the drone's, plus `s3:DeleteObject` and `s3:DeleteObjectVersion`: the probe checks that the store refuses the delete, so it needs credentials that could delete |
| `init-bucket` | `s3:CreateBucket` with Object Lock; on AWS also `s3:PutBucketObjectLockConfiguration` and `s3:PutBucketVersioning` (creating a bucket with Object Lock sets both), and `s3:GetBucketObjectLockConfiguration` for the check after creating it |

The drone never deletes. A record in parts is confirmed after writing by reading its parts
(GetObjectAttributes, page by page); a store that does not keep a SHA-256 per part cannot hold
records in parts, and the drone says so at its start check. Tested against MinIO only; see
[§10](#10-limits).

**State files** below `state_dir` (one volume with `keys_dir`; neither holds plaintext of
tenants): `t-<target>.json` (position, anchors and pending contents per chain),
`t-<target>.lock` (one process per target),
`replica-<replica>.json` and `.lock` (`replicate`), `discovery.json` (tenant targets found in
the change streams), `tasks.json` (the targets the drone attached a task to), `runlog.json`, `watch-<target>.json` and
`watch-<target>.outbox.json` (`watch`). `<target>` is a hash of the target's name. `keys_dir`
holds the data key of each set (`<target>/<set>.key`). A lost state is rebuilt from the target;
a lost key makes the drone begin a new set.
