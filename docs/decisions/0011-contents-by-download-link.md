# 0011 — The backup has a credential of its own and fetches contents by download link

- Status: accepted
- Date: 2026-12-05

## Context

The shipper reads the changes of several tenants and the contents (files) they refer to. Contents
are stored by their hash. A route that hands out a content for a given hash would let anyone who
learns a hash fetch the file, and would make hashes worth hiding everywhere.

## Decision

1. The backup has a credential of its own; one token may cover several tenants.
2. It reads through dedicated backup routes, not through the database.
3. Contents are fetched through the normal download path, by the link a change row names, like
   any other caller does. There is no route that hands out a content by its hash.

## Alternatives considered

- **A route that returns a content by its hash:** a hash would become a key to the file.
- **A database role for the backup:** bypasses the kernel's rights and ties the backup to its
  internal tables.

## Consequences

The shipper never builds links itself, and hashes do not appear in addresses, logs or messages.
The right that lets the credential use these routes is proposed in
[0010](0010-shipper-as-drone.md).

## Later

2026-12-25: built. The right is the profile `base:backupReader`.
