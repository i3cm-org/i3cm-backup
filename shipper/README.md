# i3cm-shipper

The backup drone of an i3cm instance. It reads every tenant's change stream from the kernel's
backup routes, turns each transaction into a hash-chained entry, and writes the entries, the
contents they refer to and signed head states to one or more S3 targets with Object Lock. It
also replicates targets, watches them, and fetches a set back into an exchange format for a
restore.

The drone holds no database credentials and never writes to the kernel. It is an ordinary
account with read access to the backup routes; its token is read from a file.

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

1. `tenants` is read once. `401` ends the drone (exit 4); `403` writes nothing, not even a head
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
   and asks again; `403` raises `backup.source_denied` for the target; `401` ends the drone
   after the round (exit 4).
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
signing key, the target, the scope, whether it is encrypted, its holders, its generation and its
predecessor.

**Holders.** In an encrypted set the data key is wrapped with age for every recipient in
`holders`; any one of them opens the set. `holder-add` wraps it for one more.

**Ownership** (a lost state, or several drones on one target). The newest descriptor decides:

| The target holds a set … | The drone … |
|---|---|
| of its own drone name, signed with its own key, key on the volume | continues it |
| of its own drone name, signed with another key (empty volume) | begins a new set naming the old one as predecessor; never writes to the old one |
| of another drone name | writes nothing and raises `backup.target_foreign` |

**A new set** begins on `new-set --target T [--force]`, when `policy.set.generation` is raised,
when the set reaches `policy.set.max_age`, and, with `policy.set.on_rewind = "new-set"`, when a
chain was rewound. It is built beside the running one from `seq` 1 of every tenant (overlap).
Once it holds every chain of the old set as far and complete, the old set gets a last head
state naming its `successor`, and its data key is removed from the volume (after a crash in
between, at the next start). `new-set` is refused while the current set lacks something the
source had; `--force` begins anyway and switches as soon as the new set has its first head
state, so the old set's last head state shows how far it got.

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
`backup.snapshot_complete` is raised. Tenants that come later are not in it. After sealing the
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
  entry of the chain for the same object carries a `purge_log` row `redacted` or `purged` (a
  `purged` row waives its `target` and every id in `summary.ids`); a
  redaction with replacement content makes the replacement pending (fetched through the row's
  link, or the last link seen for the object). Waived contents are listed in the next manifest.
- A content missing longer than `alerts.alarm`, or answered with `404 content.lost`, raises
  `backup.content_unavailable` (one alert per chain, naming the object ids, never a hash).
- While a content is pending, the chain's `complete` stays below its `last`.

## 6. Configuration

TOML, unknown keys are refused. Sizes take `KiB`, `MiB`, `GiB`; durations `s`, `m`, `h`, `d`.

```toml
instance = "erp-prod"
drone = "erp-prod-fast"            # default: the instance name
profile = "fast"                   # fast | remote
mode = "continuous"                # continuous | snapshot
state_dir = "/data/state"
keys_dir = "/data/keys"
signing_key_file = "/run/secrets/signing.key"
heads_interval = "5m"
# poll_interval = "10s"            # from the profile unless given
max_rows = 10000
downloads = 4                      # 1 to 8
inline_max = "8MiB"                # at most part_size
part_size = "16MiB"                # 5 MiB to 1 GiB
buffer_budget = "128MiB"
trusted_heads_keys = []            # replicate, watch, fetch, sets
trusted_ack_keys = []              # acknowledgements of replicas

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
`I3CM_SHIPPER_SERVER`, `I3CM_SHIPPER_TOKEN_FILE`). The address must be `https://`; a plain
`http://` address is refused unless `--insecure-http` (`I3CM_SHIPPER_INSECURE_HTTP`) is given,
meant for tests against `mock`. Redirects are not followed. The token file is read again every
minute and after every `401`; an empty or missing file skips the round. A tenant row without
`seq` makes the answer of `tenants` invalid.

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
| `backup.target_foreign` | the target belongs to another drone |
| `backup.fork` | the target holds manifests the state does not follow |
| `backup.retention_error` | the retention could not be renewed |
| `backup.snapshot_complete` | (info) a snapshot set is sealed |
| `backup.target_dead` | (`watch`, `replicate`) no head state for `dead`; not for sealed sets or sets whose chains are all closed |
| `backup.set_invalid`, `backup.set_without_heads`, `backup.heads_invalid`, `backup.heads_rollback` | (`replicate`, `watch`) a descriptor or head state does not verify, two sets run at once, a set has no head state |
| `backup.replica_behind`, `backup.replica_error` | (`replicate`) |

## 9. Commands

| Command | |
|---|---|
| `run --config C --server U --token-file F` | ship continuously |
| `once …` | one round, then exit |
| `new-set --config C --server U --token-file F --target T [--force]` | begin a new set beside the current one |
| `replicate --config C --from T --to R [--loop]` | copy a target's sets to a replica (pull, or push beside the in-house target) |
| `watch --config C --target T` | dead man's switch: exit 2 if the newest head state is too old |
| `fetch --config C --target T --identities I --out DIR [--set S] [--tenant X]… [--until SEQ \| --until-time T] [--phase rows\|contents\|all]` | a set in the exchange format, up to a state, in one run or in two phases |
| `verify-export DIR [--complete]` | check an exchange directory as the restore reads it (`--complete`: pending contents are errors) |
| `sets`, `status` | list the sets of a target; effective configuration and, per chain, positions and counts (never a content's hash) |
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
- **The restore's exit codes** (kernel): 0 restored; 1 a tenant failed; 8 restored, but contents
  were missing in the directory and are lost (`content.lost`); 9 the `--report` file could not
  be written.

## 10. Limits

- `fetch` holds per tenant the content versions open at the end and the objects redacted or
  purged, and per set the listing of its contents (from the manifests); rows and contents are
  streamed.
- Contents are fetched one after the other; `downloads` is checked but not yet used for
  parallel fetches.
- Content shared between targets is fetched once per round only up to `downloads` ×
  `part_size`; larger contents are fetched once per target.
- A lost state is rebuilt by reading the set's segments again, part by part; this takes time
  proportional to the set.
- Every start leaves two small probe records under retention on each target.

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
| `init-bucket` | `s3:CreateBucket` with Object Lock |

The drone never deletes. A record in parts is confirmed after writing by reading its parts
(GetObjectAttributes, page by page); a store that does not keep a SHA-256 per part cannot hold
records in parts, and the drone says so at its start check. Tested against MinIO; AWS S3 and
other stores are not tested yet.

**State files** below `state_dir` (one volume with `keys_dir`; neither holds plaintext of
tenants): `t-<target>.json` (position, anchors and pending contents per chain),
`links-<target>.ndjson` (index of content links), `t-<target>.lock` (one process per target),
`replica-<replica>.json` and `.lock` (`replicate`), `watch-<target>.json` and
`watch-<target>.outbox.json` (`watch`). `<target>` is a hash of the target's name. `keys_dir`
holds the data key of each set (`<target>/<set>.key`). A lost state is rebuilt from the target;
a lost key makes the drone begin a new set.
