# Formats: what lies on a target, and the exchange format

The full key-by-key description is [shipper/README.md §7](../../shipper/README.md#7-what-lies-on-a-target).
This page gives the model behind it.

## A target

```
<prefix>sets/<set>/
  set.json                         signed descriptor: instance, target, scope, encrypted, holders, check, predecessor
  holders/<id>-<rand>.age          the data key wrapped for one holder (age, X25519)
  c/<pseudonym>/s/...              segments: entries first..last, JSON, zstd, sealed
  c/<pseudonym>/m/...              manifests (plain): segment and contents, chained by hash
  c/<pseudonym>/b/<name>.age       contents (binaries), one object per content and chain, sealed
  c/<pseudonym>/base/...           base of a chain (on main only, see below)
  heads/<time>-<n>.json            signed head states: per chain how far the set is complete
  acks/<replica>/...               signed acknowledgements of replicas (in-house target)
```

- **Set id:** `<UTC yyyymmddThhmmssZ>-<8 hex>`. The current set is the one with a valid descriptor
  and head state that no other such set has replaced; names alone do not decide. A set has
  replaced the one it names as its predecessor when the predecessor's newest head state names it
  as `successor`, when another signing key began it, or when the predecessor got no head state
  since it began. Until then it is still being built, and the predecessor is the current one.
  `beside: true` in the descriptor says that its drone builds it beside the running predecessor;
  without it two sets with head states are a sign of two drones on one target.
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

An entry is one transaction of one tenant: its number, the previous entry's hash, its own hash,
the commit time and the changed rows. Chains are verified before anything is written (hashes,
order, no gaps) and again by `fetch`.

> **On `main`** an entry mirrors the draft journal (events with digests, an epoch, references to
> contents) and a chain can start from a base (its rows at a cut) after a new set. **For kernel
> 0.12 (in progress)** an entry is built by the shipper from one transaction of the kernel's
> change list; a new set reads from number 0, so bases and epochs fall away, and a redaction
> arrives as an entry of its own. The target layout, the sealing and the manifests stay; the
> format version of the entries is raised.

## The exchange format

The directory `fetch` writes and the kernel's restore reads (mode 0700):

| Path | Content |
|---|---|
| `chains/<chain>/<seq, 20 digits>.json` | One entry per file |
| `chains/<chain>/CLOSED` | Marks a chain that ended (a removed tenant) |
| `base/<chain>.json` | Base of a chain, where it has one (`main` only) |
| `blobs/<aa>/<bb>/<sha256>` | Contents, addressed by SHA-256 |
| `manifest.json`, `verify.json` | What was fetched, and the findings of the check |

`verify-export DIR` checks a directory in this format on its own. The same format serves as a
source for the shipper (`kind = "dir"`) and, as a subset (no `manifest.json`, `verify.json` or
`CLOSED`), as the output of the bench's stand-in export, which is
how the tests run without a kernel. For kernel 0.12 the exact contents the restore expects are
being fixed together with the kernel (**in progress**).
