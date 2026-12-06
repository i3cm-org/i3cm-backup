# i3cm-shipper

Ships the i3cm backup journal in backup sets, each sealed with one data key that several holders
can open (or stored plain, by a switch per target), to S3-compatible object stores with Object
Lock, replicates it to a second store by pull or by push, and fetches it back for a restore.

This document is for operators. Where it and the code in `src/` disagree, the code is right.

## 1. What it does, and what it does not do

It does:

- read the journal (hash chains of entries, one chain per tenant plus the chain `instance`) and
  the contents (binaries, addressed by SHA-256) the entries refer to, and verify each chain
  before anything is written (entry hashes, event digests, order, no gaps);
- write to each target in backup sets (section 3): segments of entries, contents and bases are
  sealed with the set's data key (or framed only, in a plain set) and written as new objects
  under retention (Object Lock), with plaintext manifests and signed head states, so that order,
  completeness and bit rot can be checked without a key;
- start a new set from a base of every chain (`new-set`), which leaves out what was purged, and
  delete a replaced set once its retention has passed (`retire-set`);
- keep an instance backup (all chains in one set, every tenant restorable alone) and, beside it,
  tenant backups (a target of its own with only that tenant's chain and its own holders);
- report watermarks per target and chain back to the source, and raise alerts;
- copy from an in-house target to a replica out of house, by pull (`replicate` on the replica's
  host) or by push (the in-house side uploads), acknowledged in both modes with signed objects
  written back into the in-house target;
- start a new set by itself when the kernel recorded a gap (a full journal in the mode
  `discard`, section 3);
- fetch a set from any target into a directory in the exchange format, verified, for a restore.

It does not (stage 1):

- erase single records on a target. Inside a set nothing is deleted or rewritten. Erasure is
  done by starting a new set and retiring the old one after its retention (section 3);
- read the kernel's journal from the kernel: the journal is not yet part of it. What the
  shipper reads today is PostgreSQL tables and functions of the shape created by `init-pg`, or a
  directory in the exchange format. `init-pg`, `mock` and `export-pg` are stand-ins for the
  kernel;
- restore. `fetch` produces the input for the kernel's restore; it changes no database.

## 2. Architecture

```
                 heads, entries, contents               put-only-new, Object Lock
 +-----------+  ----------------------->  +---------+  ------------------------>  +------------------+
 |  source   |                            | shipper |                              | in-house target  |
 | (journal) |  <-----------------------  | run/once|  <------------------------   | sets/<set>/...   |
 +-----------+   watermarks per target    +---------+   HEAD confirms each write   +------------------+
                 and chain (incl. replica)       ^      reads acks/<replica>/         |          ^
                                                 |                                    | pull     | signed
                                                 +--- alerts (log, webhook)           v          | acks
                                                                                 +-----------+   |
        restore  <---  fetch  <---  any target (in-house or replica)             | replicate |---+
                                                                                 +-----------+
                                                                                      | put-only-new, own retention
                                                                                      v
                                                                                 +-----------+
                                                                                 |  replica  |
                                                                                 +-----------+
```

- The shipper (`run`, `once`) writes to every `[[target]]` that is not named as a replica. For a
  pull replica it needs no route to the replica.
- The diagram shows a pull replica: `replicate` runs out of house with its own configuration and signing key. It copies set by
  set only what a signed head state covers, checks descriptors, manifests and checksums without
  a data key, and writes a signed acknowledgement per chain, position and head state into
  `acks/<replica>/` of the set on the in-house target (also the replica's heartbeat).
- The shipper reads these acknowledgements each time it has written a head state and reports
  them to the source as the watermarks of a target named like the replica.
- `watch` and `replicate` are the dead man's switch; `fetch` works against any target.

Pull and push, chosen per replica (`mode`, section 4):

| | `pull` (default) | `push` |
|---|---|---|
| Who copies | `replicate` on the replica's host | The in-house side: `run`/`once` of the instance's shipper, or `replicate --from <via> --to <name>` on a host of its own next to the in-house target |
| Routes | Replica host to both stores. The instance has no route to the replica | In-house side to both stores. The replica needs no access to the in-house target |
| Credentials out of house | Read on the in-house target, write only below `acks/<replica>/` | None |
| Credentials in house | None for the replica's store | Write on the replica's store (put only, no delete) |
| Acknowledgement key | The replica host's `signing_key_file` | `signing_key_file` of the `[[replica]]` entry, a key of its own |

Both modes use the same copier and write the same acknowledgements, so watermarks, lag alerts
and `fetch` do not differ. What differs is what a taken-over host can reach. With pull, a
taken-over instance cannot reach the replica at all. With push from the instance's own shipper,
credentials for the replica's store lie on the instance host; Object Lock protects what is
written there, but not against added objects. Prefer pushing from a separate host next to the
in-house target. A copier that runs on the instance host is also no independent dead man's
switch: it stops with the instance. Run `watch` somewhere else in that case.

## 3. Sets, keys and holders

A target holds one or more backup sets. A set is everything below `sets/<set>/` (section 5): a
signed descriptor, the data key wrapped for each holder, and per chain a base (if the chain
does not start at its first entry), segments, manifests and contents. The set id is
`<UTC yyyymmddThhmmssZ>-<8 hex>`. The shipper writes to one set per target, the current one; a
new set replaces it, and the replaced set stays readable for its holders until it is retired.

| Key | Kind | Where | Used for |
|---|---|---|---|
| Data key of a set | 32 random bytes | On the instance: `keys_dir/<target>/<set>.key` (mode 0600), only for the current set. On the target: wrapped for each holder in `sets/<set>/holders/`. | Seals every record of the set (XChaCha20-Poly1305); names of contents and pseudonyms of chains are derived from it. |
| Holder key | age X25519 identity | With the holder, away from the instance. Created by `holder-keygen`; only its recipient (public) goes into `holders` of a target. | Unwraps the data key of a set: `fetch`, `set-key`. Any one holder opens the whole set. |
| Signing key | ed25519 seed, hex | `signing_key_file` (mode 0600), created by `signing-keygen` | Instance: signs head states and set descriptors. Replica: signs acknowledgements. A push replica has its own key for that (`signing_key_file` of its `[[replica]]` entry), never the instance's. |

Records and names:

- Every record (segment, base, content) is sealed under a key derived from the data key, with a
  fresh 24-byte nonce. The set id and the record's context (`seg:<pseudonym>:<first>-<last>`,
  `blob:<pseudonym>:<name>`, `base:<pseudonym>:<seq>`) are authenticated with it, so a record
  can be passed off neither under another name nor in another set.
- Names of contents are `HMAC-SHA256(names key, "<chain>:<sha256 of content>")`, pseudonyms of chains the
  first 32 hex digits of `HMAC-SHA256(pseudonym key, "chain:<chain>")`; both keys are derived
  from the data key. A new set therefore has new names and new pseudonyms.
- The descriptor carries a check value of the data key, so a holder can tell that the key it
  unwrapped is the set's.

Holders:

- `holders` of a target lists the recipients the data key of every new set is wrapped for. An
  encrypted target needs at least one. Losing one holder key loses nothing while another is
  left; losing all of them leaves a replaced set unreadable.
- `holder-add` wraps the data key of the current set for one more recipient, always as a new
  file. To have that holder in later sets too, add the recipient to `holders`.
- A holder cannot be removed from a set that exists. Take the recipient out of `holders`: it is
  left out from the next new set on.
- Holder files are named `<holder id>-<8 hex random>.age`; the holder id is the first 16 hex
  digits of the SHA-256 of the recipient. Readers try every file, so a planted or repeated file
  cannot stand in for a holder.

The data key on the instance:

- The instance holds the data key of the current set only. That adds nothing to what the
  instance can read: it holds the live data anyway.
- The key of a replaced set is removed from the instance once the new set has a head state.
  This is checked in every round, so it also happens after a crash. From then on only the
  holders open the old set.
- `keys_dir` must survive with the instance. If it is lost, `set-key --set S --identities F`
  takes the data key of a set back from the target with a holder's identity, so that a new
  instance host can continue the set. Without it a round stops with an error that names both
  ways out: take the key back with `set-key`, or start a new set. `new-set` without `--force`
  then refuses as well, because the current set cannot be continued, and asks for `--force`.
- A key file is never overwritten.

Plain sets (`encrypt = false` on the target):

- Records are framed with their context but not encrypted. The set has no holders, and `fetch`
  needs no identities.
- The set's "key" is derived from the set id, so any reader can form the same names as the
  writer. Nothing in a plain set is secret, pseudonyms included.
- The switch is part of the signed descriptor. A reader refuses a plain record in an encrypted
  set and an encrypted record in a plain set.
- Changing `encrypt` does not change the current set. The shipper raises
  `backup.set_differs_from_config` until a new set is started.

Signing keys have exactly one role each:

- `trusted_heads_keys`: public keys whose head states and set descriptors are believed. Used by
  `replicate`, `watch`, `fetch`, `sets`, `set-key` and `retire-set`. Put the instance's public
  key here. The last three also believe the key in `signing_key_file`.
- `trusted_ack_keys`: public keys whose acknowledgements are believed. Used by the in-house
  shipper. Put each replica's public key here, for a push replica the public key of its
  `signing_key_file`. The instance's own signing key in this list is refused.

The role is part of the signed message (`i3cm-shipper:<kind>:<body>`), and a configuration that
lists one key in both lists is refused.

### The first set, and chains that come later

- The first set of a target starts every chain at its first entry if the journal still holds
  every chain from sequence number 0 (full history). Otherwise it starts from a base cut
  (below); if the source can make none, no set is started.
- A chain that appears later starts at its first entry if the source still holds it from
  there, otherwise from a base of its own.

### A gap in the journal: a new set by itself

A kernel whose journal ran full in the mode `discard` drops the entries no mandatory target
acknowledged and records the span: a row in `journal_gap(chain, from_seq, to_seq, at)` for a
PostgreSQL source (read only if the table exists), an entry in `gaps.json` for a directory
source. The current set cannot continue such a chain. Every round therefore reads the gaps:

- A gap counts when the target takes the chain, the set knows the chain, and the gap reaches
  beyond what the set holds of it completely (`to_seq > complete_seq`; the kernel discards
  after the smallest `complete_seq`, so entries whose contents still wait are gone too).
- The round then starts a new set as `new-set` does, without `--force`, with one allowance: the
  chains with a gap are shipped into the old set only up to `from_seq - 1` and need not reach
  the cut. Contents of other chains that still wait for their window do not hold up the switch.
  Any other chain that is forked or behind still stops it.
- If the switch succeeds, the round prints the reason in `gap` and the new set in `new_set`, and
  raises `backup.journal_gap` as a warning for that round. The gap is noted in the state file
  (`gaps_handled`, as `<chain>:<from_seq>`), so each gap starts at most one new set.
- If the switch fails (the target refuses writes, the source makes no base cut, another chain is
  forked), the round goes on for the other chains, `backup.journal_gap` is raised as an alarm,
  the round has an error, and the next round tries again. The gap stays open until a new set is
  written.
- A fork found on a chain for which a gap is recorded counts as the gap, not as a fork; the
  next round starts the new set.

The first set of a target is not affected: it has no earlier state of the chain, and starts
from a base when the journal no longer holds the chain from its first entry.

What was in the gap is on no target. The old set ends before the gap, the new one starts with
the state at its base; a point in time inside the gap cannot be restored. The gap itself is not
written to the target: it is in the source (`journal_gap`), in the round's output and in the
alert.

### Erasure: new set and retire

Nothing is erased inside a set. What was purged in the source leaves a target in two steps.

1. `new-set --target T` starts a new set:
   - it ships the current set up to the source (the flush rule is ignored);
   - it takes a base cut: the rows of every chain as they are now, at one consistent point,
     and the contents they refer to. Rows that were physically deleted are not in it;
   - it ships the old set again, up to the cut. Every chain of the cut must then be in the old
     set up to its base, complete with its contents and not forked. Otherwise nothing is
     switched and nothing of a new set is written;
   - it writes the new set (holder files, descriptor, one base per chain) and its first head
     state;
   - only then it writes the old set's last head state, which names the successor, and removes
     the old data key from the instance.
2. `retire-set --target T --set S` deletes a replaced set, all versions of all its objects:
   - never the current set, and only a set that a valid newer set with a head state names as
     its predecessor;
   - records first. Holder files and the descriptor go only if no record was refused, so a set
     is never left with records but without the means to open them;
   - while the retention runs, Object Lock refuses: the command stops at the first refusal,
     prints `deleted`, `refused` and `first_refusal`, and exits 1. Run it again later.

`new-set --force` switches although the old set is not complete up to the cut, and also when
the old set cannot be continued at all (its data key is lost). The old set then ends where it
is.

Until the old set is retired, its holders can still read what was purged. The date after which
purged data is gone is therefore the retirement of the old set, on every target and replica.

A replica is retired with the replica's configuration (`retire-set` against the replica's
target). Retire in-house first: as long as the set lies on the in-house target, `replicate`
copies it again.

Retention and the life of a set:

- Records keep the retention they got when they were written (`now + lock.days`).
- The retention of the descriptor and the holder files is renewed together with the head
  states, whenever less than half of `lock.days` is left, so that they outlive every record of
  the set.
- A set that lives longer than `lock.days` therefore has old records without a lock. Start a
  new set at least every `lock.days`.

### Instance backup and tenant backup

- `scope = "instance"` (default): the operator's backup. All chains go into one set; `fetch
  --tenant` takes single tenants out of it, together with the chain `instance` they need.
- `scope = "tenant"` with `tenant = "<id>"`: a tenant's own backup. The target takes only the
  chain `t-<id>`, has its own holders (or is plain) and its own policy. It holds no chain
  `instance`; a restore from it needs an instance whose catalogue fits. Watermarks are reported
  for that chain only.

When the source marks a chain as closed (a purged tenant), its remaining entries are shipped at
once regardless of the flush rule, and head states carry `closed: true` for it. There is no
tenant key to destroy: the data of a purged tenant leave the instance backup with the next new
set. The chain itself stays: the next set holds it as an empty, closed base, so it remains
visible as a closed chain.

## 4. Configuration reference

TOML; the path is given with `--config` or `I3CM_SHIPPER_CONFIG`. Unknown keys are ignored
without a message. Durations are strings: `90s`, `15m` (or `min`), `1h`, `2d`, or plain seconds.
Sizes are strings: `512KiB` (`K`), `8MiB` (`M`), `1GiB` (`G`), `B`, or plain bytes.

Top level:

| Key | Default | Meaning |
|---|---|---|
| `instance` | required | Name of the instance; appears only inside signed head states. |
| `state_dir` | required | State files (section 8). Created if missing. |
| `keys_dir` | required | Data keys of the sets the shipper writes: `<target>/<set>.key` (section 3). Created if missing. Used by `run`, `once`, `new-set`, `holder-add`, `set-key` and `retire-set`, but every command that loads the configuration requires the key. |
| `signing_key_file` | required | Signing key of this process (instance for `run`/`once`/`new-set`/`holder-add`, replica for `replicate` to a pull replica). Must not be listed in `trusted_ack_keys`. |
| `heads_interval` | `300s` | A signed head state is written per target when the last one is this old. Also the pause between push rounds of `run`, clamped to 10 s to 60 s. |
| `poll_interval` | `2s` | Pause between rounds of `run`; `replicate --loop` pauses at least 10 s. |
| `trusted_heads_keys` | `[]` | Hex public keys, see section 3. In the shipper's own configuration: earlier instance keys, so that head state numbering continues after a lost state and a key change. |
| `trusted_ack_keys` | `[]` | Hex public keys, see section 3. |

`[source]` (required for `run`, `once`, `new-set`, `holder-add`):

| Key | Meaning |
|---|---|
| `kind = "pg"` | PostgreSQL. `url_file`: file with a connection string (the connection is made without TLS). `data_dir` (optional): contents are read from `<data_dir>/blobs/<aa>/<bb>/<sha256>` first, then from the table `blob`. Reads `journal_head`, `journal`, `journal_event`, `blob` and, if it exists, `journal_gap`; writes `journal_target`, `journal_ack`. For a base cut it calls `journal_base_rows(chain)` and `journal_base_refs(chain)` together with `journal_head` in one REPEATABLE READ, READ ONLY transaction on a connection of its own; rows travel as text. A database without these functions makes no base cut. |
| `kind = "dir"` | Directory in the exchange format. `path`: its root (`chains/<chain>/<seq, 20 digits>.json`, `chains/<chain>/CLOSED`, `base/<chain>.json`, `blobs/<aa>/<bb>/<sha256>`). Watermarks are written to `targets/<name>.json` and `acks/<name>.json` in it. Gaps are read from `gaps.json` in it, if present. A base cut is the bases lying in it, if there is one for every chain asked for. |

`[alerts]`:

| Key | Default | Meaning |
|---|---|---|
| `webhook` | none | URL; each raised or cleared alert is POSTed as JSON (timeout 10 s, no retry). |
| `warn` | `1h` | Age of the oldest entry not complete on a target for `backup.lag_warn`. |
| `alarm` | `24h` | The same for `backup.lag_alarm`. |
| `dead` | `15m` | Age of the newest valid signed head state for `backup.target_dead`. |

`[[target]]` (any number):

| Key | Default | Meaning |
|---|---|---|
| `name` | required | Name of the target; used in its state and key file names and for its rows in the source. For a target the shipper writes to: 1 to 80 characters of `A-Z a-z 0-9 - _`. |
| `scope` | `instance` | `instance`: all chains. `tenant`: only the chain of `tenant` (section 3). |
| `tenant` | none | With `scope = "tenant"`: the tenant's id; its chain is `t-<id>`. Required there, refused with `scope = "instance"`. |
| `encrypt` | `true` | `false`: the sets of this target are plain (section 3). Applies from the next new set. |
| `holders` | `[]` | age recipients (`age1…`) the data key of every new set is wrapped for. At least one is required when `encrypt` is true. |
| `mandatory` | `false` | Reported to the source as is. |
| `location`, `avv` | `""` | Operator/place and data processing agreement; reported to the source as is. |
| `s3.endpoint` | required | URL of the S3 endpoint. |
| `s3.region` | `us-east-1` | |
| `s3.bucket` | required | |
| `s3.prefix` | `""` | Put in front of every key verbatim, so it must end with `/`, e.g. `i3cm/<instance>/`. |
| `s3.access_key_file`, `s3.secret_key_file` | required | Files with the credentials. |
| `s3.path_style` | `true` | Path-style addressing. |
| `policy.flush.on` | `first` | `size`: a segment goes when the collected entries reach `max_bytes`. `time`: when the oldest collected entry is `max_age` old (by its commit time). `first`: whichever comes first. |
| `policy.flush.max_bytes` | `8MiB` | Size of entries (bodies, nonces, payloads) per segment; must be above 0. In every mode reading stops with the entry that reaches it, so it is also the upper size of a segment (plus one entry). |
| `policy.flush.max_age` | `60s` | See `on`. |
| `policy.binaries.when` | `with_flush` | `immediately`: contents are written as soon as an entry referring to them is seen, before its segment is due. `with_flush`: together with the segment. `window`: only inside the daily window; entries go by the flush rule, contents follow in the window and are listed in a manifest of their own. |
| `policy.binaries.window` | none | `HH:MM-HH:MM` in UTC, start inclusive, end exclusive, may wrap midnight. Required for `when = "window"`. |
| `policy.lock.mode` | `compliance` | `compliance` or `governance`; sent with every object. |
| `policy.lock.days` | `30` | Retention from the time of writing. `0`: no retention is sent (only for buckets whose default retention does it); the per-object retention is then not checked either. `probe-lock` exits 1 for such a target (no retention configured). |
| `policy.lock.require` | `true` | At the first round check that the bucket has Object Lock, and write nothing otherwise. With `days > 0` also fail every write whose retention the target does not confirm by HEAD. |
| `policy.round_times` | `false` | Round `last_committed` and `written_at` to the minute in the manifests the shipper writes to this target. Nothing else: times in head states and in object keys stay exact. `replicate` copies manifests byte for byte, so for a replica out of house set it on the in-house target it copies from; on the replica's own target entry it has no effect. |

`[[replica]]` (in the shipper's configuration, and on a host that pushes):

| Key | Default | Meaning |
|---|---|---|
| `name` | required | Name of the replica; the name `replicate --to` uses and the target name of its watermarks in the source. |
| `via` | required | The target it is copied from; must be a `[[target]]`. Acknowledgements are written back into it. |
| `mode` | `pull` | `pull`: the replica's host copies with `replicate`. `push`: the in-house side copies (section 2). |
| `signing_key_file` | none | `push` only, required there: the key the pusher signs acknowledgements with. Its public key must be in `trusted_ack_keys`; it must not be the instance's signing key. |
| `mandatory` | `false` | Reported to the source as is. |
| `location`, `avv` | `""` | Reported to the source as is. |

- A pull replica may not also be a `[[target]]` in a configuration that has a `[source]`.
- A push replica needs a `[[target]]` of the same name: the replica's store and its
  `policy.lock`. The shipper does not ship to that target; only the copier writes there.
  `scope`, `tenant`, `encrypt` and `holders` of it have no effect.
- `run` starts one task per push replica, which copies every `heads_interval` (at least 10 s, at
  most 60 s apart) beside the shipping rounds, so a slow store out of house does not hold up
  shipping. `once` pushes once after its round.
- `run`, `once` and `replicate` refuse to push when the public key of `signing_key_file` is not
  in `trusted_ack_keys`. Pushing from a configuration with a `[source]` also reads the instance's
  signing key, to trust its head states and to refuse the same key in both roles.

Example for the shipper:

```toml
instance = "prod"
state_dir = "/var/lib/i3cm-shipper/state"
keys_dir = "/var/lib/i3cm-shipper/keys"
signing_key_file = "/etc/i3cm-shipper/signing.key"
trusted_ack_keys = ["<public key of the replica's signing key>"]

[source]
kind = "pg"
url_file = "/etc/i3cm-shipper/pg-url"
data_dir = "/var/lib/i3cm"

[alerts]
webhook = "https://alerts.example/hook"

[[target]]
name = "inhouse"
mandatory = true
location = "own data centre"
holders = ["<recipient of holder 1>", "<recipient of holder 2>"]
[target.s3]
endpoint = "https://s3.inhouse.example"
bucket = "i3cm-backup"
prefix = "i3cm/prod/"
access_key_file = "/etc/i3cm-shipper/s3-access"
secret_key_file = "/etc/i3cm-shipper/s3-secret"
[target.policy]
flush = { on = "first", max_bytes = "8MiB", max_age = "60s" }
binaries = { when = "window", window = "22:00-06:00" }
lock = { mode = "compliance", days = 30, require = true }

[[replica]]
name = "offsite"
via = "inhouse"
mandatory = true
location = "provider X, EU"

# a second replica, pushed from here (trusted_ack_keys then also lists the public key of push.key)
# [[target]]
# name = "offsite2"
# s3 = { endpoint = "https://s3.other.example", bucket = "i3cm-backup-2", prefix = "i3cm/prod/", access_key_file = "/etc/i3cm-shipper/offsite2-access", secret_key_file = "/etc/i3cm-shipper/offsite2-secret" }
# policy = { lock = { mode = "compliance", days = 90 } }
# [[replica]]
# name = "offsite2"
# via = "inhouse"
# mode = "push"
# signing_key_file = "/etc/i3cm-shipper/push.key"

# a tenant's own backup, here plain
[[target]]
name = "tenant-acme"
scope = "tenant"
tenant = "<tenant id>"
encrypt = false
[target.s3]
endpoint = "https://s3.acme.example"
bucket = "acme-i3cm-backup"
access_key_file = "/etc/i3cm-shipper/acme-access"
secret_key_file = "/etc/i3cm-shipper/acme-secret"
```

`scope`, `tenant`, `encrypt` and `holders` are checked only for targets the shipper writes to
(a configuration with a `[source]`, targets that are not also named as a replica).

Example for the replica host (no `[source]`, both stores as targets, own signing key):

```toml
instance = "prod"
state_dir = "/var/lib/i3cm-replica/state"
keys_dir = "/var/empty"
signing_key_file = "/etc/i3cm-replica/replica.key"
trusted_heads_keys = ["<public key of the instance's signing key>"]

[[target]]
name = "inhouse"            # same endpoint, bucket and prefix as above, the replica's credentials
s3 = { endpoint = "https://s3.inhouse.example", bucket = "i3cm-backup", prefix = "i3cm/prod/", access_key_file = "/etc/i3cm-replica/inhouse-access", secret_key_file = "/etc/i3cm-replica/inhouse-secret" }

[[target]]
name = "offsite"
s3 = { endpoint = "https://s3.offsite.example", bucket = "i3cm-backup-replica", prefix = "i3cm/prod/", access_key_file = "/etc/i3cm-replica/offsite-access", secret_key_file = "/etc/i3cm-replica/offsite-secret" }
policy = { lock = { mode = "compliance", days = 90 } }
```

On the replica host `encrypt` and `holders` have no effect: `replicate` copies descriptors and
holder files as they are. `fetch --tenant` looks at `scope` of the target in the configuration
it is run with (see section 7).

To push from a host of its own next to the in-house target instead of from the instance host,
give that host a configuration like the replica host's (no `[source]`, both stores as targets,
`trusted_heads_keys` with the instance's public key) plus the `[[replica]]` entry with
`mode = "push"` and `signing_key_file`, and `trusted_ack_keys` with that key's public key. Run
`replicate --from inhouse --to <name> --loop` there. The instance's configuration lists the
replica as a pull replica (name, `via`), so its shipper does not push as well, and has the
pusher's public key in `trusted_ack_keys`.

`replicate` uses only `policy.lock` of the `--to` target: for the objects it copies and for the
acknowledgements it writes into the `--from` target. An acknowledgement is confirmed by a HEAD
that compares the checksum only, not the retention.

## 5. What lies on a target

All keys below `s3.prefix`. Everything of a set lies below `sets/<set>/`; the keys in the table
are relative to that, except the last row. `<p>` is the chain's pseudonym in this set; sequence
numbers have 20 digits.

| Key | Content |
|---|---|
| `set.json` | Descriptor of the set, signed by the instance (kind `set`), plaintext: `set`, `instance`, `target`, `scope` (`instance`, or `tenant` with the chain's pseudonym), `encrypted`, `holders` (id and recipient of each holder at the start), `check` (of the data key), `created_at`, `predecessor`. Written before any record. |
| `holders/<holder id>-<8 hex random>.age` | The data key, wrapped with age for one holder. One file per holder at the start and one per `holder-add`. None in a plain set. |
| `c/<p>/base/<seq>-<8 hex random>.age` | Base of a chain: its rows after entry `seq`, the real chain name and the map from content SHA-256 to name on the target; JSON, zstd, sealed. Only for a chain that starts from a base. |
| `c/<p>/s/<first>-<last>-<8 hex random>.age` | Segment: entries `first..=last`, JSON, zstd, sealed. Holds the real chain name and the map from content SHA-256 to name on the target. |
| `c/<p>/m/<first>-<last>-<k, 8 digits>.json` | Manifest (version 2), plaintext. `k = 0` for a segment; `k > 0` (with `first = last + 1`) for a manifest that only lists contents sent late. The first manifest of a chain that starts from a base names the base instead of a segment: `first = seq + 1`, `last = seq`, count 0, no previous manifest. |
| `c/<p>/b/<name>.age` | Content, sealed. One object per content and chain, however often it is referred to. |
| `heads/<UTC time, microseconds>-<n, 10 digits>.json` | Signed head state (version 2) of all chains of this set. It names its set and is refused in any other; the last head state of a replaced set names its `successor`. |
| `acks/<replica>/<p>/<last>-<complete + 1>-<n, 10 digits>.json` | Signed acknowledgement of a replica, one per position and head state number `n` (in-house target only). |
| `probe/<time>.txt`, `probe/shipper-<target>-<time>.txt` (below `s3.prefix`, outside the sets) | Left by `probe-lock` and by the shipper's check at start. |

The extension `.age` is kept for all sealed objects; only the holder files are age files. In a
plain set the same objects are framed, not encrypted.

Every object carries the user metadata `sha256` (of the stored bytes).

Manifests chain to each other (`prev_manifest` is the SHA-256 of the previous manifest's bytes)
and name the key, size and SHA-256 of the segment (or base) and the name, size and SHA-256 of
every content written since the previous manifest. A head state names the newest manifest hash
per chain. A replica copies, set by set, the descriptor and the holder files (also those added
later), `c/` objects and manifests byte for byte under the same keys, and the newest head state
of a set once every chain of that set was copied without error; it holds no `acks/`.

The current set of a target is the one with a valid descriptor and a valid head state that no
other such set names as its predecessor (the newest by name if there are several). Set names
alone do not decide, so a clock that went back does not make an old set current.

Visible in plaintext to whoever can read the bucket:

- the sets, when each was made, which set replaced which, whether a set is plain or encrypted,
  instance or tenant backup, and the recipients (public keys) of its holders at the start;
  the number of holder files;
- per chain a pseudonym that is stable within a set (not the tenant name), and therefore the
  number of chains; pseudonyms change with every new set;
- for a chain that starts from a base: at which sequence number, and the size of the base;
- sequence ranges and entry counts of every segment, in keys and manifests;
- sizes of segments (after compression) and of every content (plaintext size plus the overhead
  of the seal), and how many contents were written between two manifests;
- names of contents: stable per set, chain and content. Equal contents of two chains carry
  different names, so they cannot be matched by name;
- hashes: of entries (`prev_entry`, `last_entry`), of manifests and of ciphertexts;
- times: `last_committed` and `written_at` in manifests, the store's own object timestamps and
  retention dates, the time in the key of every head state, and in head states `at` and, per
  chain, `oldest_incomplete`. `round_times` rounds only the two manifest fields;
- in head states also: set, successor, instance name, target name, running number, key id, and per chain the
  epoch, `last`, `complete`, `source_seq` (head of the chain in the source) and the `closed`
  flag (a purged tenant is recognisable as such);
- in acknowledgements: replica name, pseudonym, `last`, `complete`, manifest hash, time.

Not visible in an encrypted set: tenant and chain names, payloads, rows of a base, content,
content SHA-256. In a plain set all of this is readable by whoever can read the bucket.

## 6. Watermarks, acknowledgements, alerts

Per target and chain (chains the source currently lists) the shipper reports to the source
(`journal_ack`, or `acks/<target>.json`
for a directory source), together with a heartbeat and the first 16 hex digits of the SHA-256 of
the configuration file (`journal_target`):

- `shipped_seq`: last entry that is on the target in a segment with its manifest. A write counts
  only after a HEAD on the object returned the expected SHA-256 and, if required, a retention
  date.
- `complete_seq`: last entry up to which all entries and all contents they refer to are on the
  target. It stays behind `shipped_seq` while contents wait (window, or missing in the source).
- `receipt`: key of the last manifest (for a replica: hash of its last manifest).

Head states carry a third value, `complete`, which is `complete_seq` only as far as manifests
list the contents (`listed_complete` in the state file). A replica that has copied up to the
manifest named in a head state therefore holds everything up to that `complete`, and
acknowledges it. The shipper accepts the newest acknowledgement per chain that is signed by a
trusted acknowledgement key, names this replica and this chain, and does not go beyond what the
in-house target holds. A replica that never acknowledged is reported with a heartbeat of
1970-01-01.

### Forks

A chain ships nothing, raises `backup.fork`, and is reported to the source with
`shipped_seq = -1`, `complete_seq = -1` and the receipt `fork` (so that nothing is cleaned up on
the strength of an earlier acknowledgement), when

- the target holds a manifest that does not follow the known state, goes beyond the source's
  head, or ends in an entry whose hash differs from the source's;
- the source's head is behind what the target holds, or its entry at `shipped_seq` has another
  hash (restored or rewritten source);
- the entries to ship do not form a valid chain.

The check is repeated every round; no command resolves a fork within a set. `new-set --force`
starts a new set from a base and leaves the forked chain behind in the old one.

### Alerts

Alerts are kept in the state file, logged, and sent to the webhook as
`{"event": "raised" | "cleared", "alert": {"id", "level", "target", "chain", "since", "detail"}}`
when they appear, change level or disappear.

| Id | Level | Raised by | Meaning |
|---|---|---|---|
| `backup.no_object_lock` | alarm | shipper | Bucket has no Object Lock and `lock.require` is set; nothing is written. |
| `backup.no_conditional_put` | alarm | shipper | The start probe (`probe/shipper-<target>-<time>.txt`) could be overwritten despite `If-None-Match`; nothing is written. Checked at the first round of every start, whatever `lock.require` says. |
| `backup.fork` | alarm | shipper | See above. |
| `backup.journal_gap` | warn / alarm | shipper | The source recorded a gap beyond what the set holds completely (section 3). warn: a new set was started; raised for that round, cleared in the next. alarm: the new set could not be started; tried again every round. |
| `backup.ship_error` | warn | shipper | A chain failed in this round (store or source error, a journal that does not start at its first entry while the source makes no base). |
| `backup.set_differs_from_config` | warn | shipper | The current set is plain while the configuration says `encrypt = true`, or the other way round. The switch applies with the next new set. |
| `backup.heads_error` | warn | shipper | The head state could not be written. |
| `backup.lag_warn` / `backup.lag_alarm` | warn / alarm | shipper | Oldest entry not complete on the target is older than `warn` / `alarm`. Also raised with the replica's name as target, judged from its acknowledgements. |
| `backup.replica_ack_invalid` | alarm | shipper | An acknowledgement under `acks/<replica>/` does not verify. |
| `backup.replica_ack_error` | warn | shipper | Acknowledgements could not be read. |
| `backup.target_dead` | alarm | `replicate`, `watch` | No valid signed head state of the current set, or the newest is older than `dead`. |
| `backup.set_invalid` | alarm | `replicate` | The descriptor of a set does not verify; the set is not copied. |
| `backup.set_without_heads` | alarm | `replicate` | The newest set was started at least `dead` ago and has no valid head state. |
| `backup.heads_invalid` | alarm | `replicate`, `watch` | An object under `heads/` of a set newer than the newest valid one does not verify, belongs to another set, is named or dated more than 300 s ahead, or lies under another key than its content says. |
| `backup.heads_rollback` | alarm | `replicate` | The newest valid head state of a set has a lower number than one seen before; nothing of that set is copied. |
| `backup.replica_error` | alarm | `replicate` | A set or a chain could not be copied (manifests do not lead to the signed head state, checksum mismatch, other content on the replica, store error). |
| `backup.replica_behind` | warn | `replicate` | After the round a chain on the replica is behind the head state. |

### Dead man's switch

The shipper writes a head state per target every `heads_interval`, whether or not anything was
shipped, provided the round got that far (start checks passed, source reachable). `replicate`
(every round) and `watch` (one shot, for a timer) raise `backup.target_dead` when the newest
valid one of the current set is older than `dead`. Both must run where a failure of the instance does not stop
them. The switch is also the backstop for errors of a whole round of `run` (source unreachable,
watermarks not written, store errors outside a chain): those are only logged, not alerted, and
a round that fails before the head state writes none.

## 7. Commands

`--config` may be replaced by the environment variable `I3CM_SHIPPER_CONFIG`. Logs go to stderr
(`RUST_LOG`, default `info`), results to stdout.

| Command | Does |
|---|---|
| `run --config F` | Rounds over all targets forever, `poll_interval` apart; the process does not exit. Errors of a chain are alerted (`backup.ship_error`, `backup.fork`); errors of a whole round are only logged. The PostgreSQL connection is opened once at start and not reopened: restart `run` after the database connection was lost. |
| `once --config F [--advance 2m]` | One round; one JSON line per target: `set`, `new_set` (the id, if this round started the set), `gap` (the recorded gap that made the round start a new set, or try to; else `null`), `bases`, `segments`, `blobs`, `heads`, `errors`, or `target` and `error` if the round as a whole failed. Then one push round per push replica, one JSON line each: `push` (the replica), `manifests`, `objects` (copied), `errors`, or `push` and `error`. Exit 1 on any error. `--advance` shifts the clock of the round (tests of the flush rules only). |
| `replicate --config F --from A --to B [--loop]` | One copy round from target A to target B over all sets on A (pull on the replica's host; push when B is a `[[replica]]` with `mode = "push"` in this configuration, then signed with that entry's key); JSON line with `manifests`, `objects` (copied) and `errors` (sets and chains that failed); exit 1 if the round or any chain failed. A second `replicate` to the same replica with the same `state_dir` refuses to start. With `--loop` it repeats, logs and alerts errors and keeps going. A rollback or a dead target raises alerts only and does not change the exit code. |
| `watch --config F --target T` | Dead man's switch, one shot, on the current set. Exit 2: the newest valid head state is too old or missing (`backup.target_dead`), or invalid head states lie in the set (`backup.heads_invalid`). Exit 1: the check could not be made (configuration or store error). Raised and cleared alerts go to the webhook once. |
| `fetch --config F --target T [--set S] [--identities I] [--tenant ID,...] [--chain C]... --out D` | Fetches one set, by default the current one (section 5), `--set` for another, e.g. a replaced one. Takes all chains of the set's newest valid head state, or only those named: `--chain` by chain name or pseudonym, `--tenant` by tenant id (chain `t-<id>`). With `--tenant` the chain `instance` is added if the target has `scope = "instance"` in this configuration. `--identities` is a holder's identity file; not needed for a plain set. Writes into `D` (mode 0700, must be empty or missing): `chains/`, `base/` (for chains that start from a base), `blobs/`, `manifest.json`, `verify.json`. Prints `ok`, `set`, `encrypted` and the chains. Exit 1 unless `verify.json` says `ok: true`. With named chains, `ok` needs every one of them found and complete; a chain that failed before its name could be read stays in the report. |
| `verify-export D` | Checks the hash chains of a directory in the exchange format (from the base on, where a chain has one) and that referenced contents are present, those of a base included; exit 1 on a finding. |
| `holder-keygen --out FILE` | Creates a holder key (mode 0600, must not exist); prints its recipient for `holders`. Keep the file away from the instance. |
| `new-set --config F --target T [--force]` | Starts a new set on the target (section 3). Prints `set`, `bases`, `segments`, `errors`; exit 1 on errors. Without `--force` nothing is switched unless the old set is complete up to the cut. Needs a source that makes a base cut. |
| `retire-set --config F --target T --set S` | Deletes a replaced set (section 3). Prints `successor`, `deleted`, `refused`, `first_refusal`; exit 1 if anything was refused. Needs credentials that may list and delete versions. |
| `holder-add --config F --target T --recipient R` | Wraps the data key of the current set for another holder; prints the set and the holder id. Refused for a plain set. |
| `set-key --config F --target T --set S --identities I` | Takes the data key of a set back from the target with a holder's identity and keeps it in `keys_dir`. Refuses a set whose descriptor names another target, and a plain set. |
| `sets --config F --target T` | Lists the sets on the target as JSON: descriptor (or the reason it does not verify), number of holder files, time of the newest valid head state, successor, number of objects. |
| `signing-keygen --out FILE` | Creates a signing key; prints the public key (hex). |
| `init-bucket --config F --target T` | Creates the bucket with Object Lock. |
| `probe-lock --config F --target T` | Writes a probe under retention, tries to delete that version and to overwrite it; prints JSON; exit 1 unless a retention date is reported and both attempts are refused. A delete refused with `AccessDenied` proves nothing about the lock: the command then fails as inconclusive. Run it with credentials that may delete versions. |
| `status --config F` | Prints `target-<name>.json` of every `[[target]]` (current set, replaced sets, watermarks, pending contents, active alerts). The state files of `replicate` and `watch` are not shown. |
| `init-pg --url-file U [--base]` | Stand-in: creates the journal tables; with `--base` also the base cut functions. The stand-in has no business tables: its base of a chain is one row with the chain's position, and all contents the chain ever referred to. |
| `mock (--dir D \| --pg-url-file U) --tenants a,b [--entries 20] [--blob-every 5] [--blob-size 4096] [--close CHAIN]` | Stand-in: appends `--entries` entries to each chain `t-<tenant>`, every `--blob-every`-th with a content (0: none), and at most 2 per call to `instance`, each after its seq 0 with a content. `--close` takes the full chain name (`t-b`), appends an erasure entry and marks the chain closed. |
| `export-pg --url-file U [--data-dir D] --out D [--base]` | Stand-in: writes the journal tables into the exchange format. With `--base` every chain starts from a base cut (`base/<chain>.json`), with entries only after it. |

`run` and `once` take a lock on every target they write to and, while they push, on every push
replica (`state_dir/replica-<name>.lock`, as `replicate` does; `run` holds it as long as it
lives). `new-set` and `holder-add` lock only
the target they are given (`state_dir/target-<name>.lock`); a second process on the same
target refuses to start. So stop `run` before `new-set` or `holder-add` on one of its targets,
and start it again afterwards.

```sh
# each holder, on a machine of their own: the key stays there, the recipient goes to the operator
i3cm-shipper holder-keygen --out holder.key > holder.pub
# instance host: signing key; holders = [...] of the target in config.toml
i3cm-shipper signing-keygen --out /etc/i3cm-shipper/signing.key > signing.pub
# replica host: its own signing key
i3cm-shipper signing-keygen --out /etc/i3cm-replica/replica.key > replica.pub
# exchange public keys: signing.pub -> trusted_heads_keys of replica.toml,
#                       replica.pub -> trusted_ack_keys of config.toml
# buckets, with administrator credentials (admin.toml: same targets, other key files); the
# shipper's credentials may not delete, so its probe-lock would fail as inconclusive
i3cm-shipper init-bucket --config admin.toml --target inhouse
i3cm-shipper probe-lock  --config admin.toml --target inhouse
# then; the first round starts the first set
i3cm-shipper run --config config.toml                                              # instance
i3cm-shipper replicate --config replica.toml --from inhouse --to offsite --loop    # replica
# erasure, and at least every lock.days: a new set (run stopped), later the old one goes
i3cm-shipper new-set --config config.toml --target inhouse
i3cm-shipper sets --config config.toml --target inhouse
i3cm-shipper retire-set --config admin.toml --target inhouse --set <old set>
i3cm-shipper retire-set --config replica-admin.toml --target offsite --set <old set>
# restore preparation, with a holder's key
i3cm-shipper fetch --config replica.toml --target offsite --identities holder.key --out export
i3cm-shipper fetch --config replica.toml --target offsite --identities holder.key --tenant <id> --out export-one
i3cm-shipper verify-export export
```

`fetch` checks first without a data key (signed descriptor, signed head state, manifest chain up
to the signed manifest, checksums of bases, segments and listed contents), then with the set's
key (record context, base, entry hash chain from the base on, event digests, content SHA-256).
Findings are in `verify.json`; an export with `ok: false` must not be restored without a
decision. Manifests beyond the signed head state are ignored. In the output, a chain that
starts from a base has `base/<chain>.json` (chain, `seq`, epoch, hash of entry `seq`, commit
time, rows as table and JSON text, content SHA-256s) and entries only after `seq`. A point in
time before the base cannot be restored from this set; fetch the set before it.

## 8. Operating notes

Required of the object store (check with `probe-lock`, as an administrator; tested against
MinIO):

- Object Lock on the bucket, which implies versioning; a version under retention cannot be
  deleted, and HEAD returns the retain-until date;
- conditional writes: `PutObject` with `If-None-Match: *` is refused with 412 for an existing
  key. An existing object with the same SHA-256 then counts as a repeat, any other as an error;
- `x-amz-checksum-sha256` on upload, user metadata returned by HEAD, `ListObjectsV2` with
  `start-after`, `GetObjectLockConfiguration`. Every object is written with one `PutObject`.

Suggested permissions (action names as on AWS; stores differ):

- shipper on the in-house bucket: `PutObject`, `PutObjectRetention`, `GetObject`,
  `GetObjectRetention`, `ListBucket`, `GetBucketObjectLockConfiguration`. `PutObjectRetention`
  is also what renews the retention of descriptors and holder files. No `DeleteObject`, no
  `DeleteObjectVersion`, no `BypassGovernanceRetention`, no change of bucket settings. `run`,
  `once`, `new-set` and `holder-add` never delete; `probe-lock` calls delete and expects the
  lock to refuse.
- `retire-set`: `ListBucketVersions` and `DeleteObjectVersion`, an administrator's credentials.
  It deletes versions and delete markers below `sets/<set>/` only. Without
  `BypassGovernanceRetention` the lock still decides when.
- replica process on the in-house bucket: `GetObject`, `ListBucket`; `PutObject` and
  `PutObjectRetention` only below `<prefix>sets/*/acks/<replica name>/`. With wider write rights it
  could plant manifests or objects under `heads/` and so stop shipping (fork) or raise alarms;
  it could still not forge head states.
- replica process on the replica bucket: as the shipper on the in-house bucket.
- push: the pushing process needs on the replica bucket what the shipper needs on the in-house
  bucket, and on the in-house bucket what a replica process needs there (the instance's shipper
  has more anyway). No delete rights on either.
- `watch` and `fetch`: `ListBucket` and `GetObject`. `init-bucket` and `probe-lock`: an
  administrator's credentials, not the shipper's.

State files in `state_dir` are caches:

- `target-<name>.json` (shipper). Lost or empty, the shipper continues the newest set on the
  target whose data key lies in `keys_dir` and whose descriptor names this target, and rebuilds
  the rest at the next round from the manifests of that set, each checked against the source.
  The list of replaced sets is lost with it; their keys are then no longer removed from
  `keys_dir` by the shipper. If the state file and `keys_dir` are both lost, the next round
  finds no set it can continue and starts a first set, without a predecessor: take the key
  back with `set-key` before starting `run` if the old set is to go on. Contents of adopted entries that
  are on the target but listed in no adopted manifest are listed again in a late manifest, so
  replicas copy them. The numbering of head states continues from the newest head state signed
  by the own key or one of `trusted_heads_keys`. A damaged file is an error; remove it. Lost
  with it: the first-seen time of active alerts (they are raised again) and the commit times
  used to judge the lag of replicas (the source is asked instead).
- `replica-<name>.json` (`replicate`), kept per set. Lost, the replica walks all manifests of
  all sets again, finds its objects and acknowledgements in place and writes nothing twice. The highest head state number
  seen (rollback detection) starts anew.
- `watch-<target>.json` (`watch`): active alerts only.
- `target-<name>.lock`, `replica-<name>.lock`: lock files (section 7). They are empty and stay.

`keys_dir` is not a cache: back it up with the instance, or be ready to use `set-key`.

Restart and repeats:

- At start, and after any error of a chain, the shipper lists the manifests on the target after
  the last one it knows and adopts them, so it never writes a second manifest for a position.
- A segment repeated after a crash gets a new random key; the earlier object stays as an orphan.
- A crash during `new-set`: once the state file names the new set, the next round goes on in
  it. A chain whose base was not written yet starts like a chain that comes later (section 3).
  The old set's last head state may then lack the successor; the new descriptor names its
  predecessor, which is what readers go by. The old key is removed in the first round after
  the new set has a head state. A crash before that point leaves the old set current and an
  unfinished set (no head state) on the target; run `new-set` again.
- Contents already on the target are found by HEAD and not sent again.
- Every start with a reachable target leaves one small probe object under `probe/`.

Tests:

- `cargo test`: 25 unit tests and the 38 tests of `tests/flow.rs` against an in-memory store with the same rules
  (sets, holders, plain targets, tenant targets, new set, retiring included).
- `it/run.sh`: the worked end-to-end example against two MinIO servers with Object Lock and
  PostgreSQL (`it/compose.yaml`; ports 19000, 19100, 15432 on loopback). It covers two holders
  and a stranger, a new set with bases, the old set fetched from the replica, a refused
  retirement, an added holder, a plain tenant backup, `fetch --tenant` and a push replica
  (`remote`, on the second MinIO) whose acknowledgements equal the in-house target's and whose
  fetch equals the journal. Final run of 2026-11-30: `ALL OK`. 2,914 entries identical on the
  in-house target and the pull replica; a new set with 4 bases and 62 entries after them
  identical; tenant backup with 630 entries identical; the push copied 1,422 manifests and
  3,111 objects, acknowledgements equal for 4 chains. It needs Docker
  Compose (or rootless Podman with `COMPOSE="podman compose"`; `PG_IMAGE` and `MINIO_IMAGE`
  override the images), `curl` and `python3`, works in `$I3CM_IT_DIR` (default `/opt/i3cm-test/backup`) and
  expects `bin/i3cm-shipper` and `compose.yaml` there; `it/run.sh clean` removes everything.

## 9. Known limits of stage 1

- Epochs are carried (entries, manifests, head states) but not interpreted. A restored or
  rewritten source is detected as a fork and stops the chain; continuing in a new epoch is not
  implemented.
- A content missing in the source is waived when any event of the referring entry is marked
  erased; the journal format binds references to the entry, not to a single event. `fetch` and
  `verify-export` apply the same rule.
- Inside a set nothing is erased or shortened; storage shrinks only when a set is retired.
  Retention of records is set once, at writing (`now + lock.days`), and never extended; only
  the descriptor and the holder files are renewed. A set older than `lock.days` has records
  without a lock: start a new set at least every `lock.days`. Nothing does that by itself, and
  nothing reminds of it. The shipper does not notice later deletions of objects it does not
  read again.
- `replicate` does not renew the retention of descriptors and holder files on the replica; they
  keep what they got when copied.
- A purge in the source between the base cut and the writing of the bases (a short window)
  leaves the purged rows in the base of the new set. A restore still applies the purge, which
  is in the entries after the base; only another new set removes the rows physically.
- The stand-ins make no real base of the chain `instance` (the mock of `init-pg --base` returns
  one position row for any chain); the kernel must return its catalogue and module tables and
  the contents they refer to.
- `fetch` does not compare the target named in the descriptor with the target it reads. A whole
  valid set of the same instance moved into another bucket is not detected; that needs write
  access to the bucket and yields only a genuine set of the same instance.
- Tenant targets are entries of the operator's configuration file; there is no way yet for a
  tenant administrator to register one or to ask for a new set.
- Segments, bases and contents are held in memory whole and sent with one `PutObject` each.
- The lock between processes is a file lock in `state_dir`. It does not help against two hosts
  or two `state_dir`s writing to the same target prefix: run one shipper per target prefix and
  one `replicate` per replica.
- Whoever may delete without a version id can set delete markers. Locked versions stay, but the
  shipper reads no versions: a hidden object looks absent (to the shipper, `replicate` and
  `fetch`) until the marker is removed by hand.
- The plaintext metadata of section 5 stays until the set is retired; `round_times` covers only
  the two manifest fields (section 4).
- A crash between a segment and its manifest leaves an orphan segment under retention.
- `heads/` grows by one object per `heads_interval` and target and is listed in full by every
  round of `replicate`, `watch` and `fetch` (and by the shipper after a lost state); `acks/`
  grows by one object per chain for every head state a replica processes and is listed each
  time the shipper writes a head state. Both are per set, so they start anew with a new set.
  `fetch` always starts at a chain's first manifest of the set.
- Head states are not checked as a chain (`prev`) by any reader, and `source_seq` and
  `oldest_incomplete` are read by none; rollback is detected only by `replicate`, by number,
  as long as its state file exists.
- A gap (section 3) is not recorded on the target; only the source, the round's output and the
  alert name it, and `fetch` does not report it. Gaps are read in full every round, and
  `gaps_handled` in the state file only grows. If the state file is lost, a gap that reaches
  beyond what the adopted set holds completely starts a new set once more.
- The gap switch needs a source that makes a base cut. Without one it fails every round with
  the alarm `backup.journal_gap`.
- Push from the instance host puts credentials for the replica's store on that host, and the
  copier there is no independent dead man's switch (section 2).
- No flow test covers push, and no test covers the refusals of a wrong push key; `it/run.sh`
  pushes from the instance's shipper only, not with `replicate` from a separate host.
- Unknown configuration keys are ignored silently, and `keys_dir` is required by commands that
  never read it.
- The PostgreSQL connection has no TLS; webhook deliveries are not retried.
