# Restore

A restore has two halves: `i3cm-shipper fetch` reads a set from a target and writes the exchange
format, verified; the kernel's restore command builds the instance or a tenant from that
directory, up to a chosen point.

> **State.** `fetch` and `verify-export` are built. The kernel's restore command for this format
> is part of kernel 0.12 (**in progress**); until then the acceptance bench has a reference
> restore that plays its part against the stand-in.

## Fetch

```sh
# all tenants of the current set, with a holder's key
i3cm-shipper fetch --config replica.toml --target offsite --identities holder.key --out export
# one tenant, or several (ids or names, repeatable)
i3cm-shipper fetch --config replica.toml --target offsite --identities holder.key --tenant <id> --out export-one
# up to a time, rows first, contents in the background
i3cm-shipper fetch --config replica.toml --target offsite --identities holder.key --until-time 2026-12-01T00:00:00Z --phase rows --out export-early
i3cm-shipper fetch --config replica.toml --target offsite --identities holder.key --phase contents --out export-early
# a replaced set, e.g. to reach a point before the current set's start
i3cm-shipper fetch --config replica.toml --target offsite --identities holder.key --set <set> --out export-old
i3cm-shipper verify-export export
```

- Without `--tenant`, every tenant of the set is fetched; a single tenant or a list is given
  explicitly.
- `--identities` is any one holder's key file; a plain set needs none.
- `fetch` checks first without the data key (signed descriptor, signed head state, the manifest
  chain up to it, checksums), then with it (record context, entry hash chain, contents). The
  findings are in `verify.json`. An export with `ok: false` must not be restored without a
  decision. `fetch` exits 1 in that case.
- It works against any target: in house, a replica (read under its own name), or a tenant's own
  target.
- The directory is plain text: `fetch` makes it readable by its owner only (directories 0700,
  files 0600). Keep it like the database. Run the restore as the same user, or hand the
  directory to the restore's user with `chown -R`; do not open it with `chmod -R a+r`.
- To restore an earlier state, fetch with that state (`--until`, `--until-time`). `fetch` skips
  contents of objects purged or replaced up to the state of the export, because the restore at
  that state never loads them; a restore with `--until` below it would lack them and end with
  exit 8. `verify-export` warns when an export has skipped contents.
- Details of the format, the state, the phases and skipped contents:
  [../../shipper/README.md](../../shipper/README.md).

## The kernel's restore (kernel 0.12, in progress)

The kernel restores one tenant per call from the directory, optionally under a new id and up to a
transaction number of that tenant:

```sh
i3cm-server restore --tenant NAME [--as NEW] --from DIR [--until SEQ]
```

- Exit codes: 0 restored; 1 a tenant failed, also when the instance holds it already by id or
  name (`restore.tenant_exists` in the report; a later kernel may exit 3 when that is the only
  kind of failure); 8 restored, but contents were missing and are lost (they answer `content.lost`); 9
  the `--report` file could not be written. Run
  `i3cm-shipper verify-export --complete DIR` before it: exit 8 then means contents waived in the
  backup.
- It checks first that the modules the backup needs are installed in the same or a newer version,
  then writes the objects, applies erasures up to `--until`, recomputes what is derived and runs
  the module sync.
- `--until` counts per tenant. Restoring "to a point in time" means choosing the last
  transaction number committed before that time; a time option for this is not yet decided.
- Credentials for third-party systems are not in the backup and must be entered again.
- **Tokens** (proposed, not yet confirmed). With `--as` or `--until`, the restored tenant's tokens are revoked and their number
  reported; they are issued anew. With a plain restore they stay valid, and a token revoked after
  the last backed-up state is valid again: revoke it once more after the restore.
- **Requested of the kernel, not committed:** a list of tenants in one call (today "all" means one call per tenant), and a
  two-phase restore as an option (current versions first, history afterwards); the full restore
  stays the default.

## After a restore

- A shipper that kept running against a source that was rolled back sees chains that no longer
  continue its targets. Start a new set (`new-set --force`) or a new target, so that the backup
  does not mix two histories.
- Erasures up to `--until` are applied by the restore; later ones are listed in its report. Repeat
  them before the instance is released. **Open question:** whether redactions after `--until`
  are always applied, or listed like erasures.
- Run the comparison of your restore drill: the acceptance bench shows how
  ([../developer/testing.md](../developer/testing.md)).
