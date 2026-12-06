# 0010 — The shipper runs as a drone

- Status: accepted in part (point 1 proposed)
- Date: 2026-12-05

## Context

The backup reads the changes of many tenants and writes to stores out of house, with credentials and keys that should not live in the kernel.

## Decision

1. Proposed, not yet confirmed: the shipper has an ordinary account in the operator tenant and the right `backup`; the operator sets which tenants it may read, and one token may cover several tenants.
2. The shipper is a separate program (a drone), uses the operator interface instead of reading the database, and is started and supervised by `i3cm-start`, with its own data volume for positions and keys, and network access only to the names it is allowed.
3. A `backup` module is planned for targets, holders, runs and backlog as objects.

## Alternatives considered

- **Reading the database directly:** bypasses the kernel's rights and ties the backup to its internal tables.

## Consequences

Backup credentials and keys never enter the kernel. The drone must stream large contents, since its temporary space is small, and reach its targets by TLS and name.
