# Decisions

Decisions that shape the application backup, in the format of MADR (Markdown Architectural
Decision Records): context, decision, alternatives considered, consequences. A record is never
rewritten in substance: a later decision supersedes it and the old record points to its successor.

Where the original decision named no alternatives or consequences, these sections give the
reasoning as it was understood when the record was written.

New records start from [the template](0000-template.md).

| Record | Decision | Status |
|---|---|---|
| [0001](0001-application-backup-beside-infrastructure-backup.md) | The application backup works beside an infrastructure backup and can be switched off | accepted |
| [0002](0002-off-site-to-s3-with-object-lock.md) | Backups go to S3-compatible object stores with Object Lock, with a send policy per target | accepted |
| [0003](0003-one-data-key-per-set-several-holders.md) | One data key per backup set, wrapped for several holders; plain sets by a switch | accepted |
| [0004](0004-erasure-by-new-set.md) | Data are erased from backups by starting a new set, never inside a set | accepted |
| [0005](0005-instance-and-tenant-backups.md) | Instance backups and tenant backups, and restore filtered by tenant | accepted |
| [0006](0006-push-and-pull-replicas.md) | Copies out of house by pull or by push, chosen per replica, acknowledged in both | accepted |
| [0007](0007-source-is-the-transaction-sequence.md) | The backup reads each tenant's transaction sequence; the shipper keeps its own progress | accepted |
| [0008](0008-everything-but-third-party-credentials.md) | The backup contains everything that makes up a tenant's state, except credentials for third-party systems | accepted |
| [0009](0009-redaction-as-new-entry.md) | Redaction reaches backups as a new entry; backups are not rewritten | accepted |
| [0010](0010-shipper-as-drone.md) | The shipper runs as a drone | accepted in part (points 3 and 4 proposed or open) |
| [0011](0011-contents-by-download-link.md) | The backup has a credential of its own and fetches contents by download link | accepted |
