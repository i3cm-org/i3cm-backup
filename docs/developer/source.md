# What the shipper reads

The shipper reads the kernel's API and nothing else: no database, no files of the instance. It
needs kernel 0.12.8 or later.

| Route | Gives |
|---|---|
| `GET /v1/backup/tenants` | The tenants in the account's scope, with their highest number |
| `GET /v1/backup/tenants/{id}/changes?after=N&maxRows=M` | The changed rows of whole transactions after number N, in order, as NDJSON: one head line per transaction, its rows, an end line |
| the link in a content row | The bytes of a content, through the normal download path |
| `GET /v1/drones/me` | As a drone: its account, settings and egress names; also used to confirm a new token |

With the module `backup` the drone also reads its targets and holders and writes its records of
runs and tasks through the object API ([module/README.md](../../module/README.md)). The kernel
describes its side in its own documentation.

- **Position.** The kernel numbers the transactions of each tenant without gaps, in commit order.
  The shipper keeps, per tenant and target, the last number it has read and written; the kernel
  stores nothing about it. Several shippers can read the same instance, each with its own position
  and targets. A shipper on an empty target starts at the beginning: a full backup.
- **Account.** An ordinary drone account in the operator tenant with the profile
  `base:backupReader` and a backup scope set by the operator: named tenants, or all.
- **Whole transactions only.** An answer with a gap, or without its end line, adds nothing and is
  asked again.
- **Contents only by download link.** The shipper never asks for a content by its hash and never
  builds links itself. Large contents are read in ranges and written in parts, not held whole.
- **Erased and redacted data.** What the kernel has erased is no longer delivered. A redaction or a
  purge is a new transaction with a new number, whose rows say what was done.
- **Detecting a rolled-back source.** Every read that extends a chain starts one transaction before
  the position. Its id and commit time must match what was stored, and the tenant's `lifeId` and
  `createdAt` must not change. Otherwise the chain takes nothing more and `backup.source_rewound`
  is raised.

For tests without a kernel, `i3cm-shipper mock` serves the backup routes from memory.
