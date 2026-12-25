# 0009 — Redaction reaches backups as a new entry; backups are not rewritten

- Status: accepted
- Date: 2026-12-03

## Context

An operator can redact named attributes of an object (overwrite them with replacement values) while the object stays valid. The kernel changes the stored versions in place, gives the redaction a new transaction number and freezes the object. Backups must reflect that without being changed.

## Decision

1. A redaction is a transaction with a new number; the backup gains an entry that names what was redacted.
2. Entries already in a set are not touched; the old values leave the backup with the next new set and the retirement of the old one.
3. A restore applies redactions (see the open question below for those after its end point).

## Alternatives considered

- **Rewriting backups automatically:** impossible under Object Lock and against the verification of chains.

## Consequences

Old values stay readable in existing sets until they are retired; nothing removes them automatically.

**Open questions:** (1) Does a restore up to a point before a redaction apply it anyway (always apply all redactions), or only those up to its end point, listing later ones for the operator to repeat? (2) Should a redaction start a new set automatically (a switch per target), and how soon must the old set go?

 The form of redaction itself is provisional; if it changes, this record will be superseded.

## Later

2026-12-25: built. A restore applies the redactions up to its end point and lists later ones in its report (see [restore.md](../operator/restore.md)). A redaction starts no new set by itself; the operator decides (see [sets-and-erasure.md](../operator/sets-and-erasure.md)).
