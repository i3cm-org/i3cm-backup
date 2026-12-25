# 0007 — The backup reads each tenant's transaction sequence; the shipper keeps its own progress

- Status: accepted
- Date: 2026-12-03

## Context

Every write in i3cm creates new versions, nothing is overwritten. A separate change journal in the kernel would duplicate what the versioned tables already hold. Global database ids are assigned at write time, not at commit, so a reader that asks "after id N" can miss a transaction that commits late.

## Decision

1. The kernel numbers the transactions of each tenant without gaps, in commit order, and offers the changes after a given number.
2. The kernel keeps no journal for the backup and does not know its readers; the shipper keeps its own position per tenant and target.
3. Several shippers may run, each with its own position and targets; a shipper started from 0 makes a full backup.
4. The hash chain over the entries is built by the shipper when it writes to a target, not by the kernel at commit.

## Alternatives considered

- **A change journal written at commit (an earlier draft):** double bookkeeping and cost at every commit.
- **Global database ids:** not in commit order; late commits would be lost.

## Consequences

The shipper on `main` still reads the earlier journal draft through a stand-in; it is being rebuilt against the kernel's routes. A source restored to an earlier state reuses numbers, which the shipper must detect; how it does so reliably (also across the upgrade that introduces the sequence) is not yet fixed.

## Later

2026-12-25: built. The shipper reads the kernel's routes; it detects a source that was rolled back by comparing the last transaction it read, and the tenant's `lifeId`, before it extends a chain (see [source.md](../developer/source.md)).
