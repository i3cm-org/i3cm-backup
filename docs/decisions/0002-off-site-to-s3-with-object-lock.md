# 0002 — Backups go to S3-compatible object stores with Object Lock, with a send policy per target

- Status: accepted
- Date: 2026-11-29

## Context

Backups must survive the loss or takeover of the instance host. A standard interface lets operators choose a provider or run their own store. How often data and large contents are sent differs between a store in house and one out of house.

## Decision

1. Every target is an S3-compatible bucket with Object Lock; objects are written once under retention, with credentials that may add but not delete.
2. Each target has its own send policy: when large contents are sent, how long changes are collected locally, and when they are passed on (by size, by time, or both).

## Alternatives considered

- **A vault protocol of our own:** rejected; a standard interface lets operators use any provider or run their own store.

## Consequences

A taken-over host cannot delete or rewrite what was written. The shipper implements the send policy as flush rules and a window for large contents, and the retention as a lock period per target. Retention also binds the operator: nothing leaves a set before its lock ends, which shapes erasure ([0004](0004-erasure-by-new-set.md)).
