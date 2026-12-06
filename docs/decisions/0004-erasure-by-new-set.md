# 0004 — Data are erased from backups by starting a new set, never inside a set

- Status: accepted
- Date: 2026-11-30

## Context

Data must sometimes be erased: a purged object, a removed tenant, a request under data protection law. Objects under Object Lock cannot be changed, and rewriting a backup in place would destroy the property that makes it trustworthy.

## Decision

1. Nothing inside a set is deleted or rewritten.
2. To erase, a new set is started that no longer contains the erased data; the old set is retired once its retention has passed.
3. The time until erasure is complete is bounded by the retention of the old set; it is stated in the erasure policy.

## Alternatives considered

- **Erasing single records at the target:** needs write access that a taken-over host could misuse, and breaks the verification of the chain.

## Consequences

A new set reads every tenant from number 0 again: the whole history minus what the kernel has erased, redacted rows in their current state. It is also how retention is renewed: a set should be replaced at least once per retention period.
