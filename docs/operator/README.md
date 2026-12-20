# Running the backup

This page takes an operator from nothing to a running backup with an in-house target and a replica
out of house. The full reference of every key, command, alert and file is
[shipper/README.md](../../shipper/README.md).

> **State.** The shipper on `main` reads a change journal of the shape of a kernel draft, which
> released kernels do not have; on `main` it runs against the stand-in of the acceptance bench or a
> directory in the exchange format. For kernel 0.12 the shipper is being rebuilt as a drone that
> `i3cm-start` starts and that reads the kernel's backup routes (**in progress**). Targets, sets,
> holders, replicas and `fetch` work as described here in both cases.

## What you need

- An S3-compatible object store with Object Lock (versioning, retention that refuses deletes,
  conditional writes with `If-None-Match`). MinIO is tested. One bucket in house; for the copy out
  of house a second store with its own credentials.
- Two sets of credentials per bucket: an administrator's (create the bucket, prove the lock, delete
  retired sets) and the shipper's (add objects only, no delete).
- At least one holder: a person or a system that keeps a holder key away from the instance. Two or
  more are better; any one of them can open a set.
- A host for the replica process (pull) or for the pushing process, separate from the instance
  host if possible.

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

# 4. start; the first round starts the first set
i3cm-shipper run --config config.toml
i3cm-shipper replicate --config replica.toml --from inhouse --to offsite --loop   # on the replica host
```

The configuration is described in [configuration.md](configuration.md). `run` writes to every
target that is not a replica; `replicate` copies set by set what a signed head state covers and
writes a signed acknowledgement back, which `run` reports as the replica's progress.

## Watching it

- `status --config F` prints, per target, the current set, replaced sets, progress per chain,
  pending contents and active alerts.
- Alerts go to the log and, if configured, to a webhook as JSON. The important ones:
  `backup.lag_warn` and `backup.lag_alarm` (oldest incomplete entry older than 1 h / 24 h, both
  adjustable), `backup.fork` (a chain no longer continues the target), `backup.ship_error` and
  `backup.no_object_lock` (a target that does not take writes or has no lock),
  `backup.replica_behind`, and `backup.target_dead` from `watch`. The full list is in
  [shipper/README.md §6](../../shipper/README.md#6-watermarks-acknowledgements-alerts).
- Nothing warns yet when a set grows older than its retention; plan new sets yourself (an alert
  for it is **planned**).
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
[shipper/README.md §2](../../shipper/README.md#2-architecture).

## Kernel 0.12: account, scope, token, trust (in progress)

Proposed, not yet confirmed: when the shipper runs as a drone against the kernel's backup routes,
the operator also:

- creates an ordinary account for it in the operator tenant, gives it the right `backup` and sets
  the scope of tenants it may read;
- issues it a token that expires (at most 90 days) and renews it in time; the token lies in a file
  only the shipper reads;
- approves the drone's deployment in `i3cm-start` with its data volume (positions, keys) and the
  names of the targets it may reach by TLS.

**Trust.** Whoever holds the operator right can give a drone the right `backup` and so, indirectly,
read every tenant's data. Treat the backup account like an operator account.

**Redaction.** Old values of a redacted object stay readable in existing sets until those sets are
retired; see [sets-and-erasure.md](sets-and-erasure.md).

## Next

- Erasure, new sets, retiring old sets: [sets-and-erasure.md](sets-and-erasure.md)
- Restore: [restore.md](restore.md)
- Infrastructure backup beside this one: [infrastructure-backup.md](infrastructure-backup.md)
- Required store permissions and state files: [shipper/README.md §11](../../shipper/README.md#11-store-permissions-and-state-files)
