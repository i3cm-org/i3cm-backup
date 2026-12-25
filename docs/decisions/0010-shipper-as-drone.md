# 0010 — The shipper runs as a drone

- Status: accepted (points 3 and 4 were open when it was written, see Later)
- Date: 2026-12-05

## Context

The backup reads the changes of many tenants and writes to stores out of house, with credentials and keys that should not live in the kernel.

## Decision

1. The shipper is a separate program (a drone) that uses the kernel's interface instead of reading the database. It has a backup credential of its own; one token may cover several tenants, and it fetches contents through download links like any other caller.
2. It is started and supervised by `i3cm-start`, with its own data volume for positions and keys, and network access only to the names it is allowed.
3. Proposed, not yet confirmed: the credential is an ordinary drone account in the operator tenant with the right `backup`, a scope object naming the tenants it may read, and tokens that expire after at most 90 days.
4. **Open question:** a `backup` module is confirmed in principle, but what it holds is not: whether targets and holders are objects in it or settings of the drone, and which events become objects. Status that changes every run cannot be an object, since every object is itself a new transaction the shipper would back up.

## Alternatives considered

- **Reading the database directly:** bypasses the kernel's rights and ties the backup to its internal tables.

## Consequences

Backup credentials and keys never enter the kernel. The drone must stream large contents, since its temporary space is small, and reach its targets by TLS and name.

## Later

2026-12-25: built. Point 3: an ordinary drone account with the profile `base:backupReader` and a `base:BackupScope`; how long its token lives is up to the deployment, the drone takes a new one while it runs. Point 4: the module `backup` holds targets, holders and records of runs; positions and keys stay with the drone, and transactions that only write such records do not lead to further records (see [module/README.md](../../module/README.md)).
