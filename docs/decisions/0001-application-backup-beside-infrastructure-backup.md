# 0001 — The application backup works beside an infrastructure backup and can be switched off

- Status: accepted
- Date: 2026-11-30

## Context

A database cluster backup with a write-ahead log archive restores a whole instance to a point in time, fast. It cannot restore one tenant, cannot erase single records from its backups, and knows nothing of tenants or holders. Operators who already back up the database by other means do not want to pay for a second backup.

## Decision

1. The application backup copies the data of every tenant as a chain of changes into backup sets; it is built for restoring single tenants, erasure, encrypted copies out of house and backups in a tenant's hands.
2. It does not replace a backup of the infrastructure (database cluster, file store, module volumes); the operator documentation describes both and how to run them together.
3. The application backup can be switched off per instance. Switched off, it costs nothing at commit.

**Open question:** with the transaction sequence as source, the kernel needs no switch of its own: "off" means that no shipper runs, and a shipper that falls behind never holds up the instance. An earlier design let a full journal put the instance into read-only mode by default; that mode would fall away. Both points are proposed and await confirmation.

## Alternatives considered

- **Only an infrastructure backup:** no restore per tenant, no erasure in backups.
- **Only the application backup:** a whole-instance restore after a host loss is slower, and the backup would depend on the instance being able to deliver its changes.

## Consequences

Two backups to run and to watch in production. Erasure is complete only when both have let go of the erased data, so both retentions belong in the erasure policy.

## Later

2026-12-25: built that way. The kernel has no switch: the backup is off when no shipper runs, and a shipper that falls behind does not hold up the instance.
