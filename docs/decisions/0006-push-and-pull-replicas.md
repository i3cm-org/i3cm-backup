# 0006 — Copies out of house by pull or by push, chosen per replica, acknowledged in both

- Status: accepted
- Date: 2026-11-30

## Context

Some out-of-house stores can reach into the house, others cannot. Pull keeps the instance away from the copy; push works when nothing may reach in. In both cases the instance must know how far each copy is.

## Decision

1. Each replica is copied either by pull (the replica's host copies from the in-house target) or by push (an in-house process uploads).
2. Both use the same copier, which checks what it copies without a data key, and write signed acknowledgements back into the in-house target.
3. A push signs with a key of its own, never with the instance's signing key.

## Alternatives considered

- **Pull only:** stores that cannot reach in would need a relay.
- **Push only:** a taken-over instance would always hold credentials for the copy out of house.

## Consequences

Lag alerts and fetch work the same for both. Push from the instance host gives that host put-only access to the replica; pushing from a separate host next to the in-house store is preferred.
