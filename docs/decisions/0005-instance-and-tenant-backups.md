# 0005 — Instance backups and tenant backups, and restore filtered by tenant

- Status: accepted
- Date: 2026-11-30

## Context

An operator does not want to maintain hundreds of backups, one per tenant. A tenant may want a backup in its own hands.

## Decision

1. An instance backup holds every tenant in one set, each tenant in a chain of its own, so each can be restored alone.
2. A tenant backup is a target with only that tenant's chain, its own holders and its own retention.
3. Fetching a backup takes all tenants by default; a single tenant or a list is given explicitly. The kernel's restore takes one tenant per call; a list in one call is planned.

## Alternatives considered

- **Only per-tenant backups:** too many backups for an operator.
- **Only an instance backup:** a tenant could not hold its own.

## Consequences

How a tenant administrator triggers a tenant backup without the operator is being decided; today the operator configures tenant targets.
