# 0008 — The backup contains everything that makes up a tenant's state, except credentials for third-party systems

- Status: accepted
- Date: 2026-12-03

## Context

A restore must bring back a working tenant: data, configuration, installed modules as the tenant sees them. Whoever holds a backup holds the system, so it must be kept as carefully as the system.

## Decision

1. Everything that makes up the state of a tenant is a versioned object and therefore in the backup.
2. Credentials for third-party systems (mail servers, office suites) are not in the backup; they are entered again after a restore.
3. Module packages and the catalogue themselves come from the packages again; what a tenant knows about them is in objects.
4. Volatile state (locks, sessions, caches), the instance's own secrets and the volumes of deployed drones are not in the backup.

## Alternatives considered

- **Leaving out tokens and devices as well:** a restore would lock out every user and agent.

## Consequences

A token revoked after the last backed-up state comes back with a restore; the operator documentation names this risk.
