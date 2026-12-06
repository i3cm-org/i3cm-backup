# 0003 — One data key per backup set, wrapped for several holders; plain sets by a switch

- Status: accepted
- Date: 2026-11-30

## Context

A backup must be readable when it is needed and unreadable to whoever only holds the bucket. A key per tenant or per person makes key management the hardest part of the backup, and a single key holder is a single point of loss.

## Decision

1. A backup set is sealed with one symmetric data key.
2. The data key is wrapped asymmetrically for several holders (age, X25519); any one holder opens the whole set. Holders can be added and removed; a removed holder does not see future sets.
3. A target can store its sets plain, by a switch per target; the switch is part of the signed set descriptor.

## Alternatives considered

- **A key per tenant:** erasure by destroying a key, but many keys to keep and to lose.

## Consequences

Losing one holder key loses nothing while another is left. A removed holder can still open the sets made before its removal. The instance holds only the current set's key; replaced sets can be opened by holders only. Erasure cannot rely on destroying keys and is done by new sets instead.
