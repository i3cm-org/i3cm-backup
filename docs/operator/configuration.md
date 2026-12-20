# Configuration

The shipper takes its configuration from one of two places, in the same shape:

| Running | Configuration | Credentials of the targets | Own CA, webhook |
|---|---|---|---|
| **As a drone** (started by `i3cm-start`, with `--token-file` and without `--config`) | the settings of the drone's `base:DroneConfig` (a JSON object), read every 60 s; with the module `backup` installed, the targets come from its objects ([below](#targets-from-the-module-backup)) | the secret `s3-credentials` | the secrets `ca-bundle` and `webhook` |
| **By hand** (`run --config F`) | a TOML file, read at start | `s3.access_key_file`, `s3.secret_key_file` | `ca_file`, `alerts.webhook` |

Every key with its default is in
[shipper/README.md §6](../../shipper/README.md#6-configuration). Unknown keys are refused, in
both places.

## As a drone

The drone reads its own entry from the kernel (`GET /v1/drones/me`) every minute and takes the
free settings (`base:settings`) as its configuration: the same keys as the file, written as
JSON. Durations and sizes are strings (`"10s"`, `"8MiB"`).

```json
{
  "instance": "prod",
  "profile": "fast",
  "trusted_ack_keys": ["<hex public key of the replica host>"],
  "alerts": { "warn": "1h", "alarm": "24h" },
  "target": [
    {
      "name": "inhouse",
      "holders": ["age1...first holder", "age1...second holder"],
      "s3": { "endpoint": "https://s3.inhouse.example", "bucket": "i3cm-backup", "prefix": "prod/" },
      "policy": { "lock": { "mode": "compliance", "days": 90 } }
    }
  ],
  "replica": [{ "name": "offsite", "via": "inhouse" }]
}
```

Written to the drone account as the text `base:settings` (see the kernel's API documentation on
drone accounts). What differs from the file:

- **Fixed places.** `state_dir`, `keys_dir`, `signing_key_file` and `ca_file` are not given: the
  drone keeps its data in `/data` (`state/`, `keys/`, `signing.key`) and takes its own CA from
  `/run/secrets/secret.ca-bundle`. Giving one of them is refused.
- **No credentials in the settings.** The kernel refuses keys that look like credentials, and
  the drone needs none there: `s3.access_key_file` and `s3.secret_key_file` are refused; the keys
  come from the secret `s3-credentials`.
- **`drone`** defaults to the name of the drone account (without `drone:`).
- **Only TLS with names.** Every `s3.endpoint` is `https://<host name>` (port 443 or none), no
  path; the webhook `https://<host name>/<path>` on port 443. `http://`, another port or an IP
  address is refused. By hand, `http://` stays possible for tests.
- **`path_style`** stays `true` (the default): with the bucket in the host name, every bucket would
  need a name of its own on the way out.

**A configuration that is refused changes nothing.** When the settings cannot be read or are not
allowed (an unknown key, a fixed place, an address against the rules, a secret that is not what
it should be, the drone's own signing key among `trusted_ack_keys`, `signing_key_file` of a
replica), or the drone cannot be built with it (for example a target another process holds),
the drone keeps running with the configuration in effect and raises
`backup.config_invalid` with the reason; at the start it runs nothing until a valid one comes.
A configuration that could not be built is tried again when the settings or the secrets change,
otherwise only after 5 minutes, then 10, 20, 40 and at most every 60 minutes (each try lets go of
the targets for a moment); the alert names the earliest time of the next try (it comes with the
first reading after it). Once the cause is removed (for example the other process let go of the
target), change a setting or a secret, or restart the drone, to have it tried at once.
The alert ends with the next valid configuration. A file `/data/config.toml` is not read in the
drone; while it is there, `backup.config_invalid` says so.

**Changes take effect within a minute.** When the settings or the secrets change, the drone
lets go of its targets and takes them again with the new configuration; what it collected and
had not written yet is read again from the kernel.

### Targets from the module `backup`

When the module `backup` is installed in the operator tenant (its room `backup` exists), the
drone takes its instance targets from the `backup:Target` objects in that room, and their
holders from the `backup:Holder` objects linked at the end `holders`, read with the rest of the
configuration every minute. The operator manages them on the module's page or over the API; the
settings keep everything else (`instance`, `profile`, `alerts`, replicas, tenant targets).

| Object | Configuration |
|---|---|
| `name`, `scope`, `tenants`, `location`, `avv` | the same keys |
| `endpoint`, `bucket`, `prefix` | `s3.endpoint`, `s3.bucket`, `s3.prefix` |
| `plaintext` | `encrypt = !plaintext` (unticked: encrypted) |
| `virtualHost` | `s3.path_style = !virtualHost` |
| `policy` (JSON text) | `policy`; the profile fills what it leaves out |
| holders at the end `holders` | `holders` (their `recipient`) |

- **Precedence.** With the module, the objects rule: instance targets in the settings are
  ignored, with a hint in the log, in `status` and in the records of runs. Replicas and tenant
  targets of the settings stay; a replica whose `via` target is gone is left out. While the
  module is installed but no target object is readable (none created yet, or the drone lacks the
  profile), the targets of the settings keep running and `backup.config_invalid` says why. When
  no target runs at all, `backup.config_invalid` says that too. One reading without the module
  changes nothing; after the second the settings rule again.
- **Checks.** The drone checks what the kernel cannot: the name (`a-z`, `0-9`, `-`, at most 40
  characters), `https://<host>` on port 443, `scope` `instance` only (a tenant's own targets do
  not come from objects yet; give them in the settings), `tenants` only with `instance`, the
  policy within its limits (`flush.max_bytes` 1 MiB to 64 MiB and at most `buffer_budget`,
  `flush.max_age` 10 s to 1 h, `lock.days` 7 to 400, `set.max_age` at least 1 d), at least one
  holder when encrypted, and at most five targets (the oldest by creation). An object that fails
  raises `backup.config_invalid` for its target only; the others run. An object that is listed
  but cannot be read for a moment changes nothing.
- **Credentials** stay in the secret `s3-credentials`, under the target's name. **Renaming a
  target makes it a new target:** it needs an entry under the new name (until then it is not
  ready), and it begins a new set; the old name's state stays on the volume.
- **Profiles.** Assign `base:backupReader` and `backup:drone` to the drone account at the root of
  the operator tenant. `backup:drone` reads targets and holders, creates, reads and deletes the
  records of runs, and attaches and detaches tasks.
- **Records of runs.** The drone writes `backup:Run` records into the room `backup` (the page
  "Backup" shows them) when its state advanced or its alerts changed, at most every
  `run_interval` (default `5m`, `10s` to `1d`), a full one at least daily. It deletes its own
  records after `run_retention` (default `30d`, `2d` to `3650d`), never the newest full record of
  a target nor any after it; records of a target no longer configured go after twice the time.
- **Tasks.** When a person must act (a target object is invalid, a target is not ready, or a
  target cannot be written to for `alerts.warn`), the drone attaches a task (`tasks:Task`,
  `origin: backup`, role `backup:owner`) to the target and detaches it when the cause is gone,
  ending the task's links first. Where the kernel or `tasks` refuses the role (kernels before
  0.12.9), it attaches the task without the role, so it is found in the room `backup`, not by the
  role; a person may then close it, and it stays closed until the cause changes. A task someone
  else attached to a target is left alone. How long a target has not taken writes is counted from
  the drone's start.

### Secrets

The deployment does not start without its secrets; each may hold nothing where noted.

| Secret | Content |
|---|---|
| `s3-credentials` | a JSON object: `{"<target>": {"access_key": "…", "secret_key": "…", "endpoint": "…", "bucket": "…"}, …}`. `endpoint` and `bucket` are optional for instance targets and required for tenant targets; when they are given, the drone uses the target only if they match its `s3.endpoint` and `s3.bucket` |
| `ca-bundle` | PEM certificates of an own CA, trusted for the targets and the webhook beside the roots of the image; empty: no own CA |
| `webhook` | the address for alerts when it carries a token (the kernel refuses such a value in the settings); empty: the webhook of the settings, if any. Read also while no valid configuration runs, so `backup.config_invalid` reaches it. The address is never shown, also not in an error |

A target without its entry in `s3-credentials`, or with an entry that does not match, is **not
ready**: it raises `backup.target_not_ready` with the reason and is left out; the other targets
run. A host of a target or of the webhook that is not among the egress names the kernel lists
for the drone (`egressHosts`, the names asked for) gives a warning in the log and in `status`;
the drone cannot see whether a name was approved, so the target still runs. A
replica filled from it is left out with it. Once the entry is there, the target runs from the
next reading of the configuration. The values of the secrets are never logged or shown; an
error about `s3-credentials` names line and column only.

## By hand

The same keys as TOML, given with `--config` or `I3CM_SHIPPER_CONFIG`:

```toml
instance = "prod"
state_dir = "/var/lib/i3cm-shipper/state"
keys_dir = "/var/lib/i3cm-shipper/keys"          # data key of the current set per target
signing_key_file = "/etc/i3cm-shipper/signing.key"
ca_file = "/etc/i3cm-shipper/ca.pem"              # optional: an own CA beside the system's roots
trusted_ack_keys = ["<hex public key of the replica host>"]

[alerts]
webhook = "https://alerts.example/i3cm"           # optional
warn = "1h"
alarm = "24h"

[[target]]
name = "inhouse"
s3 = { endpoint = "https://s3.inhouse.example", bucket = "i3cm-backup", prefix = "prod/", access_key_file = "/etc/i3cm-shipper/inhouse-access", secret_key_file = "/etc/i3cm-shipper/inhouse-secret" }
holders = ["age1...first holder", "age1...second holder"]
policy = { lock = { mode = "compliance", days = 90 } }

[[replica]]                                       # copied by the replica host (pull, the default);
name = "offsite"                                  # its store is a [[target]] in the replica
via = "inhouse"                                   # host's configuration, not in this one
```

The file is the way for the commands around the drone (`replicate`, `watch`, `fetch`, `sets`,
`init-bucket`, `probe-lock`, `retire-set`), which run on other hosts, and for running the
shipper without `i3cm-start`. A replica host has a configuration of its own: both stores as
targets, its own signing key, and the drone's public signing key in `trusted_heads_keys`.

## Decisions per target

| Decision | Key | Notes |
|---|---|---|
| Who can open a set | `holders` | age recipients; at least one for an encrypted target. Changes apply from the next new set; `holder-add` adds one to the current set. |
| Encrypted or plain | `encrypt` (default `true`) | Plain sets have no holders and no secrets; the switch is part of the signed descriptor and takes effect with the next new set. |
| How long objects are locked | `policy.lock` | `compliance` or `governance`, in days. The drone renews the retention of the running set. |
| How often to send | `profile`, `policy.flush` | `fast` (in house, about a minute) or `remote` (out of house, about 15 minutes); every key of the profile can be given on its own. |
| Instance or tenant backup | `scope`, `tenant`, `tenants` | `scope = "tenant"` with a tenant id: a target that receives only that tenant's chain, with its own holders. |
| Out of house by pull or push | `[[replica]] mode` | Push needs `signing_key_file` in the copier's replica entry, and its public key in `trusted_ack_keys`. |

Credentials are never part of a configuration: by hand they are files (mode 0600), in the drone
secrets.
