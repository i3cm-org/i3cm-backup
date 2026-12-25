# Formats: what lies on a target, and the exchange format

The full key-by-key description is [shipper/README.md §7](../../shipper/README.md#7-what-lies-on-a-target).
This page gives the model behind it.

## A target

```
<prefix>sets/<set>/
  set.json                         signed descriptor: instance, target, scope, encrypted, holders, check, predecessor, beside
  holders/<id>-<rand>.age          the data key wrapped for one holder (age, X25519)
  c/<pseudonym>/s/...              segments: entries first..last, JSON, zstd, sealed
  c/<pseudonym>/m/...              manifests (plain): segment and contents, chained by hash
  c/<pseudonym>/b/<name>.age       contents (binaries), one object per content and chain, sealed
  tenants/<time>-<rand>.age        sealed tenant list: the kernel's row of every tenant of the set
  heads/<time>-<n>.json            signed head states: per chain how far the set is complete
  acks/<replica>/...               signed acknowledgements of replicas (in-house target)
```

- **Set id:** `<UTC yyyymmddThhmmssZ>-<8 hex>`. The current set is the one with a valid descriptor
  and head state that no other such set has replaced; names alone do not decide. A set has
  replaced the one it names as its predecessor when the predecessor's newest head state names it
  as `successor`, when another signing key began it, or when the predecessor got no head state
  since it began. Until then it is still being built, and the predecessor is the current one.
  `beside: true` in the descriptor says that its drone builds it beside the running predecessor;
  two running sets without it are a sign of two drones on one target.
- **Sealing:** every record under a key derived from the set's data key, XChaCha20-Poly1305 with a
  fresh 24-byte nonce; the set id and the record's context are authenticated, so a record cannot
  be passed off under another name or in another set. In a plain set records are framed, not
  encrypted.
- **Names:** chains appear under pseudonyms and contents under names derived from the data key;
  both change with every set, so equal contents of two chains or two sets cannot be matched.
- **Checking without a key:** manifests chain by SHA-256 and name size and SHA-256 of every
  object; head states are signed. Order, gaps and bit rot can be checked by anyone with read
  access; the payload only by a holder.
- **Plaintext metadata:** what a reader of the bucket can see (sets, pseudonyms, sizes, counts,
  times) is listed in the shipper README; tenant names, payloads and content hashes are not
  visible in an encrypted set.

## Entries

An entry is one transaction of one tenant: a header line with the format version, the number
(`seq`), the transaction's id, its commit time and the hash of the previous entry, followed by the
kernel's lines byte for byte. Its hash is the SHA-256 of these bytes. A chain starts at number 1 in
every set; the first entry names 64 zeros as its predecessor. Chains are checked before anything is
written (hashes, order, no gaps) and again by `fetch`. A redaction or a purge arrives as an entry of
its own; earlier entries are not rewritten. See
[shipper/README.md §3](../../shipper/README.md#3-entries-segments-manifests).

## The exchange format

The directory `fetch` writes and the kernel's `i3cm-server restore --from` reads (directories 0700,
files 0600):

| Path | Content |
|---|---|
| `tenants.json` | The tenants' rows, from the set's newest tenant list |
| `changes/<tenant id>/<first seq, 20 digits>.ndjson` | The kernel's lines from number 1 up to the state fetched |
| `blobs/<aa>/<bb>/<sha256>` | Contents, addressed by SHA-256, only whole and checked |
| `export.json` | Id and time of the export |
| `shipper/` | The shipper's own files, not read by the restore: what was fetched (`fetch.json`), the findings (`verify.json`), the state of each content (`contents.ndjson`), redactions and purges after the state (`later/`) |

`verify-export DIR` checks a directory in this format on its own. All fields are described in
[shipper/README.md §9](../../shipper/README.md#9-commands).
