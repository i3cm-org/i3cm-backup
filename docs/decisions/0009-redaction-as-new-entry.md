# 0009 — Redaction reaches backups as a new entry; backups are not rewritten

- Status: accepted
- Date: 2026-12-03

## Context

An operator can redact named attributes of an object (overwrite them with replacement values) while the object stays valid. The kernel changes the stored versions in place, gives the redaction a new transaction number and freezes the object. Backups must reflect that without being changed.

## Decision

1. A redaction is a transaction with a new number; the backup gains an entry that names what was redacted.
2. Entries already in a set are not touched; the old values leave the backup with the next new set and the retirement of the old one.
3. A restore applies redactions.

## Alternatives considered

- **Rewriting backups automatically:** impossible under Object Lock and against the verification of chains.

## Consequences

Old values stay readable in existing sets until they are retired. A restore applies redactions up to its end point; later ones are listed for the operator to repeat. The form of redaction itself is provisional; if it changes, this record will be superseded.
