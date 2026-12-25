# 0005 — Instance backups and tenant backups, and restore filtered by tenant

- Status: accepted
- Date: 2026-11-30

## Context

An operator does not want to maintain hundreds of backups, one per tenant. A tenant may want a backup in its own hands.

## Decision

1. An instance backup holds every tenant in one set, each tenant in a chain of its own, so each can be restored alone.
2. A tenant backup is a target with only that tenant's chain, its own holders and its own retention.
3. Fetching a backup takes all tenants by default; a single tenant or a list is given explicitly. The restore itself is a kernel command, one tenant per call, optionally under a new id and up to a transaction number; the shipper only fetches. A list of tenants in one call and a two-phase restore (current versions first, history afterwards; the full restore stays the default) are confirmed as wishes but not yet offered by the kernel.

## Alternatives considered

- **Only per-tenant backups:** too many backups for an operator.
- **Only an instance backup:** a tenant could not hold its own.

## Consequences

The decision says the tenant administrator triggers a tenant backup. **Open question:** how, for kernel 0.12: by asking the operator, or by keeping target and holders as objects in the tenant while credentials and scope stay with the operator. Today the operator configures tenant targets.

## Later

2026-12-25: built. Target and holders of a tenant backup are objects in the tenant (module `backup`); the credentials and the scope stay with the operator (see [tenant-admin/README.md](../tenant-admin/README.md)). The kernel restores one tenant, several or all in one call, and in two phases as an option.
