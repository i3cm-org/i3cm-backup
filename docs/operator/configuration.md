# Configuration

The shipper reads one TOML file, given with `--config` or `I3CM_SHIPPER_CONFIG`. This page shows
the shape and the decisions an operator makes; every key with its default is in
[shipper/README.md §4](../../shipper/README.md#4-configuration-reference).

> **In progress for kernel 0.12.** `[source]` is replaced by the address of the kernel and the
> drone's token; the configuration moves into settings the operator keeps in the instance, and a
> `backup` module is **planned** to hold targets, holders, runs and backlog as objects. The
> sections `[[target]]`, `[[replica]]` and `[alerts]` keep their meaning.

## Shape

```toml
instance = "prod"
state_dir = "/var/lib/i3cm-shipper/state"
keys_dir = "/var/lib/i3cm-shipper/keys"          # data key of the current set per target
signing_key_file = "/etc/i3cm-shipper/signing.key"
trusted_ack_keys = ["<hex public key of the replica host>"]

[source]                                          # on main: the journal stand-in or a directory
kind = "pg"
url_file = "/etc/i3cm-shipper/pg-url"

[alerts]
webhook = "https://alerts.example/i3cm"           # optional
warn = "1h"
alarm = "24h"

[[target]]
name = "inhouse"
s3 = { endpoint = "https://s3.inhouse.example", bucket = "i3cm-backup", prefix = "prod/", access_key_file = "/etc/i3cm-shipper/inhouse-access", secret_key_file = "/etc/i3cm-shipper/inhouse-secret" }
holders = ["age1...first holder", "age1...second holder"]
policy = { lock = { mode = "compliance", days = 90 }, flush = { max_bytes = "8MiB", max_age = "60s" } }

[[replica]]                                       # copied by the replica host (pull, the default);
name = "offsite"                                  # its store is a [[target]] in the replica
via = "inhouse"                                   # host's configuration, not in this one
```

The replica host has a configuration of its own without `[source]`: both stores as targets, its
own signing key, and the instance's public key in `trusted_heads_keys`; see the example in
[shipper/README.md §4](../../shipper/README.md#4-configuration-reference).

## Decisions per target

| Decision | Key | Notes |
|---|---|---|
| Who can open a set | `holders` | age recipients; at least one for an encrypted target. Changes apply from the next new set; `holder-add` adds one to the current set. |
| Encrypted or plain | `encrypt` (default `true`) | Plain sets have no holders and no secrets; the switch is part of the signed descriptor and takes effect with the next new set. |
| How long objects are locked | `policy.lock` | `compliance` or `governance`, in days. Start a new set at least every `days`, or the oldest records lose their lock. |
| How often to send | `policy.flush` | By size, by age, or both; together with the poll interval this gives the recovery point. The defaults (`max_age = 60s`, `poll_interval = 2s`) give about a minute in house; a replica lags by its own copy interval on top. |
| Instance or tenant backup | `scope`, `tenant` | `scope = "tenant"` with a tenant id: a target that receives only that tenant's chain, with its own holders. |
| Out of house by pull or push | `[[replica]] mode` | Push needs `signing_key_file` in the replica entry, and its public key in `trusted_ack_keys`. |

Keys and credentials are always given as files (mode 0600), never inline. The configuration file
itself holds no secrets.
