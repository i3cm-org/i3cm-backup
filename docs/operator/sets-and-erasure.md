# Sets, erasure and retention

A target holds backup sets. Nothing inside a set is ever deleted or rewritten: every object is
written once under retention (Object Lock). Data leaves the backup only with a whole set. This
page explains how that serves erasure and how long data remain.

## The life of a set

1. **First set.** The first round on an empty target starts a set: a new data key, wrapped for
   every holder, and a signed descriptor.
2. **Current set.** The shipper appends segments, contents and head states to it.
3. **New set.** `new-set` (with `run` stopped) starts a successor that leaves out what was erased,
   brings the old set up to the cut and marks it with its successor. From then on the shipper
   writes only the new set; the old set's data key is removed from the instance, so only the
   holders can open it.
4. **Retire.** After the old set's retention has passed, `retire-set` (administrator's
   credentials) deletes it. It refuses everything that is still locked, and a set that no newer
   set has replaced: while a new set is still being built, the old one is the current set.

```sh
i3cm-shipper new-set    --config config.toml --target inhouse
i3cm-shipper sets       --config config.toml --target inhouse        # descriptors, successors, ages
i3cm-shipper retire-set --config admin.toml  --target inhouse  --set <old set>
i3cm-shipper retire-set --config replica-admin.toml --target offsite --set <old set>
```

## Erasure

When data must be erased (a purged object, a removed tenant, a request under data protection law):

1. The kernel erases the data in the instance; the backup records that as a change.
2. Start a new set. On `main` it starts from a base cut of every chain without the purged rows;
   for kernel 0.12 it reads every tenant from number 0 again (**in progress**) — what the kernel
   has erased is no longer there to read.
3. Retire the old set on every target and replica once its retention allows.

Only then are the erased data gone from this backup. Retention is a promise in both directions:
nobody can delete a set earlier, so erased data stay in it until the lock ends.

**Redaction** (overwriting named attributes of an object in place, kernel 0.12, **planned**)
reaches the backup as a new change with a new number and a new entry that names what was
redacted; old entries are not rewritten. The old values stay in existing sets until a new set is
started and the old one is retired; today the operator does both. Whether a redaction starts a new
set automatically is an **open question**.

## Retention and new sets

- Records are locked for `policy.lock.days` from the time they are written; the lock is not
  extended. The descriptor and the holder files are renewed while the set lives.
- A set older than `lock.days` therefore has records without a lock. Start a new set at least
  every `lock.days`. On `main` nothing does that by itself; plan it.
- Choose `lock.days` from two sides: long enough to survive an attack that is noticed late, short
  enough that erasure becomes effective in time. State both dates in the erasure policy: when the
  old set is retired, and when the last infrastructure backup taken before the erasure expires
  (see [infrastructure-backup.md](infrastructure-backup.md)).

## Holders and keys across sets

- Each set has its own data key. A holder added to `holders` is in every set started afterwards;
  `holder-add` adds one to the current set.
- A holder cannot be removed from an existing set; take the recipient out of `holders`, and the
  next new set leaves it out.
- Losing every holder key makes replaced sets unreadable. Keep at least two, in different places.

## Instance and tenant backups

An instance target holds every tenant, each in a chain of its own, so each tenant can be restored
alone. A tenant target (`scope = "tenant"`) holds one tenant's chain under its own holders, for a
tenant that wants a backup in its own hands; it has its own sets and its own new-set and retire
cycle. See [../tenant-admin/README.md](../tenant-admin/README.md).
