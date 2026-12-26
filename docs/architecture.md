# Architecture

The application backup of i3cm keeps every change of an instance in backup sets on object stores
with Object Lock, so that an instance or a single tenant can be restored to any committed transaction,
and data can be erased from backups by starting a new set. It works beside an infrastructure
backup of the database cluster and the file store (see
[operator/infrastructure-backup.md](operator/infrastructure-backup.md)).

## The parts

```
 +-----------------+   changes per tenant,      +-----------+  put-only-new,     +-----------------+
 |  i3cm kernel    |   in commit order          |  shipper  |  Object Lock       | in-house target |
 |  (source)       |  ----------------------->  |  (drone)  |  --------------->  | sets/<set>/...  |
 |                 |   contents by download     |           |                    +-----------------+
 +-----------------+                            +-----------+                       |  pull or push
        ^                                             |  alerts (log, webhook)       v
        |  restore (kernel command)                   v                         +-----------------+
        +------------------  fetch  <-----  any target or replica  <----------  | replica         |
                         exchange format                                        | (out of house)  |
                                                                                +-----------------+
```

- **Source.** The kernel numbers the transactions of each tenant without gaps, in commit order
  (the transaction sequence). A reader asks "everything of tenant T after number N" and gets the
  changed rows of whole transactions in that order. The kernel keeps no record of who reads; it
  does not know the shipper.
- **Shipper.** A drone with an ordinary account in the operator tenant, the profile
  `base:backupReader` and a scope that names its tenants; the same program also runs by hand with a
  configuration file. Keeps its own position per tenant and target, reads what came after it, builds the
  chain (each entry hashed over the one before), seals segments and contents with the set's data
  key and writes them to every target as new objects under retention. Several shippers may run,
  each with its own position and targets; a shipper started on an empty target begins at 0 and so
  makes a full backup.
- **Targets.** S3-compatible buckets with Object Lock. Each holds backup sets; the shipper's
  credentials may only add objects, never delete or overwrite.
- **Replicas.** Out-of-house targets fed from an in-house target, by pull (the replica's host
  copies, the instance has no route to it) or by push (an in-house host uploads). Both write
  signed acknowledgements back, so the shipper sees how far each replica is.
- **Module `backup`.** Optional. With it, targets and holders are objects in the operator tenant
  (and in a tenant that wants a backup of its own), the drone writes records of its runs and
  attaches a task where a person must act (where the module `tasks` lets it), and the page "Backup" shows them. Positions and keys
  stay with the shipper. See [module/README.md](../module/README.md).
- **Restore.** `fetch` reads a set from any target, verifies it without trusting the store and
  writes the exchange format; the kernel's restore command builds the instance or single tenants
  from it, up to a chosen point, in one run or in two phases (rows first, contents after).

## Status

Everything on this page is built and runs against kernel 0.12.8 and later. The test bench proves
the path from shipping to the kernel's restore ([developer/testing.md](developer/testing.md)).
Not built yet:

- a signed package of the module `backup` and a published image of the drone;
- a view for a tenant's administrator of the state of the tenant's own backup;
- tests with stores other than MinIO, and parallel fetches of contents. The full list of limits is
  in [shipper/README.md §10](../shipper/README.md#10-limits).

## Guarantees

- **Order and completeness can be checked without a key.** Manifests and head states are plain
  and signed; a replica, a dead man's switch (`watch`) and `fetch` verify order, gaps and bit rot
  before anything is trusted.
- **Nothing inside a set is changed.** Objects are written once under retention. Erasure happens
  only by starting a new set without the erased data and retiring the old one after its retention.
- **One key per set, many holders.** Any one holder can open a whole set; losing one holder key
  loses nothing while another is left. The instance holds the key of the current set only.
- **No silent fallback.** A fork in a chain or a target without Object Lock stops shipping to
  that target with an alarm. A content missing in the source holds back the point up to which
  the target is complete and raises the lag alerts. A head state that does not verify is reported
  by replicas, `watch` and `fetch` and not trusted.

## What the backup does not contain

- Credentials for third-party systems (mail servers, office suites); they are entered again after
  a restore.
- The module packages and the catalogue themselves; they come from the packages again. What the
  instance knows about them per tenant is in objects and therefore in the backup.
- The state of the shipper itself (positions, keys); it is rebuilt from the target or, for keys,
  taken back with a holder's identity.
- Volatile state (locks, sessions, caches), the instance's own secrets and the volumes of deployed
  drones.

## Where to go next

- Why it is built this way: [decisions/](decisions/README.md)
- Running it: [operator/README.md](operator/README.md)
- What lies on a target: [developer/formats.md](developer/formats.md)
