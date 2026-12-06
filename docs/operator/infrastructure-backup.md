# Infrastructure backup beside the application backup

The application backup does not replace a backup of the infrastructure: the database cluster, the
file store and the module volumes. This page says what each covers, how to run them side by side,
and what is lost when the application backup is switched off. Tools named here (pgBackRest,
restic, rsync) are examples, not requirements. Parts marked **proposal** are recommendations that
have not been tested as a procedure.

## Two backups, two jobs

| | Infrastructure backup | Application backup |
|---|---|---|
| Covers | The whole PostgreSQL cluster, the file store (`I3CM_DATA_DIR/blobs`), module volumes, configuration | The data of each tenant as a chain of changes, plus the contents they refer to |
| Unit | The instance | The tenant |
| Restores | The whole instance, to a point in time | The whole instance, one tenant or several, to a committed point |
| Encryption | That of the repository, if enabled | One data key per set, opened by holders; plain by a switch per target |
| Erasure | None per record; erased data remain until the backup expires | A new set without the erased data; the old one is retired after its retention |
| Out of house | Up to the operator | Replicas by pull or push, acknowledged |
| A tenant's own backup | No | Yes (tenant target with its own holders) |

A third tool, `i3cm-start backup`, dumps a whole instance for a move or an upgrade; it is neither
of the two above and keeps no history.

## Side by side (recommended for production)

- The **infrastructure backup** is the fast way back after losing a host: restore cluster and
  file store, start. Keep it short and in house.
- The **application backup** covers what the infrastructure backup cannot: restoring one tenant,
  erasing data in backups, copies out of house with their own retention, a backup in the tenant's
  hands.
- **Erasure:** the retention of the infrastructure backup decides how long erased data survive
  there. Erasure is complete only when the old set is retired **and** the last infrastructure
  backup from before the erasure has expired. State both dates in the erasure policy; a short
  infrastructure retention keeps that period small.
- **After restoring the infrastructure backup** to a point before an erasure, the erased data are
  back and must be erased again (**proposal:** from the erasure log before the instance is
  released). The source is then older than the targets: start a new set or a new target.

## Instead of it (application backup switched off)

An instance can run without the application backup: no shipper runs, so nothing is read and
nothing costs anything at commit. The infrastructure backup is then the only backup, and with it:

- no restore of a single tenant (only the whole instance comes back);
- no erasure in backups beyond their retention;
- no encryption per set and no holders, unless the repository encrypts (pgBackRest
  `repo1-cipher-type`, `repo1-cipher-pass`) and the copy of the file store does too;
- no tenant backups, no lag alerts, no acknowledged copies out of house.

What to do then (**proposal**): encrypt repository and file store copy and keep the keys away from
the host; set up a copy out of house on storage that refuses deletes for the retention period;
write the retention into the erasure policy; monitor from another host; tell tenants that there is
no restore per tenant.

## Consistency of database, file store and modules

- The database refers to contents by SHA-256. Every restored state of the database needs every
  content it refers to; extra contents do no harm. So take the copy of the file store **after** the
  backup point of the database; for a point-in-time restore use a file store copy younger than
  that point.
- Garbage collection of contents must not delete what an older state still refers to.
  **Proposal:** keep deleted contents (in the copy, e.g. restic snapshots, never `rsync --delete`
  into the same copy) as long as the database backup reaches back.
- Back up module volumes together with the database, from the same point in time.

## Drills, monitoring, keys

- **Practise restores** at least quarterly and after larger changes: on a second host, measure the
  time, check that every referenced content is present. For the application backup: `fetch`,
  restore one tenant, compare.
- **Monitor** from a host other than the instance: archive and repository checks (pgBackRest
  `check`), age of the last full and last backup, gaps in the WAL archive, age of the last file
  store copy, fill level. For the application backup: lag alerts and `watch`.
- **Keys and passwords** (repository key, credentials out of house, database passwords, holder
  keys, signing keys) do not live only on the host they protect. Keep a copy apart, with at least
  two people, and check it in the drill. Credentials the host writes with must not delete.
