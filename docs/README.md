# Documentation

Where to start, by what you want to do. The documents describe what is
built on `main`, for kernel 0.12.8 and later; what is **planned** is marked so.

| You want to | Read |
|---|---|
| Understand how the backup works and how the parts fit together | [architecture.md](architecture.md), then [decisions/](decisions/README.md) for why |
| Run the shipper, set up targets, holders and replicas | [operator/README.md](operator/README.md), [operator/configuration.md](operator/configuration.md) |
| Run the shipper as a drone under `i3cm-start`: image, secrets, token, volume | [operator/drone.md](operator/drone.md) |
| Erase data from backups, retire old sets | [operator/sets-and-erasure.md](operator/sets-and-erasure.md) |
| Take one backup before an upgrade or as a drill, and restore it | [operator/one-tenant.md](operator/one-tenant.md) |
| Restore a tenant, or every tenant of an instance | [operator/restore.md](operator/restore.md) |
| Run the backup next to an infrastructure backup | [operator/infrastructure-backup.md](operator/infrastructure-backup.md) |
| Give a tenant a backup of its own | [tenant-admin/README.md](tenant-admin/README.md) |
| Know what the shipper reads and what lies on a target | [developer/source.md](developer/source.md), [developer/formats.md](developer/formats.md) |
| Install the module `backup`: targets, holders and records as objects (no signed package yet) | [module/README.md](../module/README.md) |
| Test changes, run the test bench | [developer/testing.md](developer/testing.md) |

The crate READMEs are the full references: [shipper/README.md](../shipper/README.md) (configuration,
target layout, alerts, every command) and [shipper/bench/README.md](../shipper/bench/README.md) (the
bench).
Where a document and the code disagree, the code is right.

## Terms

| Term | Meaning |
|---|---|
| **Backup set** | Everything a target holds under one data key: descriptor, wrapped keys, segments, contents, head states. A target holds one current set and replaced ones until they are retired. |
| **Holder** | Someone who can open a set: the data key is wrapped for each holder's public key (age X25519). |
| **Chain** | The changes of one tenant in commit order, each entry hashed over the one before. |
| **Target** | One S3-compatible bucket and prefix with Object Lock, written by the shipper. |
| **Replica** | A target out of house that receives a copy of an in-house target, by pull or by push. |
| **Head state** | A signed object that names, per chain, how far the set is complete. |
| **Exchange format** | The directory `fetch` writes and the kernel's restore reads. |
| **Entry** | One transaction of one tenant in a chain: its number, hashes, commit time and changed rows. |
| **Drone** | A program beside the kernel with an account of its own, started by `i3cm-start`, the deployment tool of i3cm. The shipper is one. |
| **Operator tenant** | The tenant from which an instance is operated; the drone's account lives there. |
| **Redaction** | Overwriting named attributes of an object with replacement values while the object stays valid. |
| **Transaction sequence** (`seq`) | The number of a transaction within its tenant, without gaps, in commit order. |
| **Backup scope** | The tenants a drone may read, set by the operator (`base:BackupScope`). |
