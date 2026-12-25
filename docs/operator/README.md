# Running the backup

This page takes an operator from nothing to a running backup with an in-house target and a replica
out of house. The full reference of every key, command, alert and file is
[shipper/README.md](../../shipper/README.md).

> **Two ways to run.** Under `i3cm-start` the shipper runs as a drone: configuration from the
> kernel, credentials from secrets, data in its volume; see [drone.md](drone.md). By hand, the
> same program runs with a configuration file, as shown below; the commands around the drone
> (`replicate`, `watch`, `fetch`, setup) always run this way, on hosts other than the instance.

## What you need

- An S3-compatible object store with Object Lock (versioning, retention that refuses deletes,
  conditional writes with `If-None-Match`). One bucket in house; for the copy out of house a
  second store with its own credentials.
- Two sets of credentials per bucket: an administrator's (create the bucket, prove the lock, delete
  retired sets) and the shipper's (add objects only, no delete).
- At least one holder: a person or a system that keeps a holder key away from the instance. Two or
  more are better; any one of them can open a set.
- A host for the replica process (pull) or for the pushing process, separate from the instance
  host if possible.

> **Known limit: only MinIO is tested as a store.** AWS S3 and other S3-compatible stores are
> untested; how they keep checksums of parts, enforce Object Lock and answer
> `GetObjectAttributes` may differ. Prove a store before you rely on it: `init-bucket`,
> `probe-lock`, a first round (its start check writes a record in parts) and a `fetch` back. See
> [shipper/README.md §10](../../shipper/README.md#10-limits).

## Setting up

```sh
# 1. each holder, on a machine of their own: the key stays there, the recipient goes to the operator
i3cm-shipper holder-keygen --out holder.key > holder.pub

# 2. signing keys: the instance's, and the replica host's
i3cm-shipper signing-keygen --out /etc/i3cm-shipper/signing.key > signing.pub
i3cm-shipper signing-keygen --out /etc/i3cm-replica/replica.key > replica.pub
#    signing.pub -> trusted_heads_keys of the replica's configuration
#    replica.pub -> trusted_ack_keys of the instance's configuration

# 3. buckets, with the administrator's configuration (same targets, other key files)
i3cm-shipper init-bucket --config admin.toml --target inhouse
i3cm-shipper probe-lock  --config admin.toml --target inhouse     # must report the lock as working

# 4. start by hand; the first round starts the first set (as a drone: drone.md)
i3cm-shipper run --config config.toml --server https://erp.example.org --token-file /etc/i3cm-shipper/token
i3cm-shipper replicate --config replica.toml --from inhouse --to offsite --loop   # on the replica host
```

The configuration is described in [configuration.md](configuration.md). `run` writes to every
target that is not a replica; `replicate` copies set by set what a signed head state covers and
writes a signed acknowledgement back, which `run` reports as the replica's progress.

## Watching it

- `status --config F` (in the drone: `status` without `--config`) prints, per target, the current set, replaced sets, progress per chain,
  pending contents and active alerts.
- Alerts go to the log and, if configured, to a webhook as JSON. The important ones:
  `backup.lag_warn` and `backup.lag_alarm` (oldest incomplete entry older than 1 h / 24 h, both
  adjustable), `backup.fork` (a chain no longer continues the target), `backup.ship_error` and
  `backup.no_object_lock` (a target that does not take writes or has no lock),
  `backup.replica_behind`, and `backup.target_dead` from `watch`. The full list is in
  [shipper/README.md §8](../../shipper/README.md#8-alerts).
- `backup.retention_error`: the lock of a running set could not be renewed.
- `watch --config F --target T` is the dead man's switch: run it from cron on a host other than the
  instance; exit 2 means the newest signed head state is too old or does not verify.

## Pull or push out of house

| | Pull (default) | Push |
|---|---|---|
| Who copies | `replicate` on the replica's host | the in-house side: the instance's `run`, or `replicate` on a host next to the in-house store |
| The instance can reach the replica | no | yes, with put-only credentials |
| Acknowledgements | signed by the replica host | signed by a key of the push entry, never the instance's |

Pull keeps a taken-over instance away from the copy out of house. Push suits replicas that cannot
reach in; prefer pushing from a host of its own. Details:
[shipper/README.md §9](../../shipper/README.md#9-commands) (`replicate`).

## As a drone

Setting up the deployment, rights, scope, configuration, secrets and the token file is in
[drone.md](drone.md).

**Trust.** Whoever holds the operator right can give a drone the profile `base:backupReader` and
so, indirectly, read every tenant's data. Treat the drone account like an operator account.

**Redaction.** Old values of a redacted object stay readable in existing sets until those sets are
retired; see [sets-and-erasure.md](sets-and-erasure.md).

## Next

- Running as a drone: [drone.md](drone.md)
- Erasure, new sets, retiring old sets: [sets-and-erasure.md](sets-and-erasure.md)
- One backup and restore from start to end: [one-tenant.md](one-tenant.md)
- Restore: [restore.md](restore.md)
- Infrastructure backup beside this one: [infrastructure-backup.md](infrastructure-backup.md)
- Configuration, commands and limits: [shipper/README.md §6](../../shipper/README.md#6-configuration), [§9](../../shipper/README.md#9-commands), [§10](../../shipper/README.md#10-limits)
- Required store permissions and state files: [shipper/README.md §11](../../shipper/README.md#11-store-permissions-and-state-files)
