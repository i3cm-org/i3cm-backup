# Restore

A restore has two halves: `i3cm-shipper fetch` reads a set from a target and writes the exchange
format, verified; the kernel's restore command builds the instance or a tenant from that
directory, up to a chosen point.

> **First time?** [one-tenant.md](one-tenant.md) walks through a whole backup and restore, step by
> step. This page explains the two halves.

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

## The kernel's restore

```sh
i3cm-server restore --from DIR [--tenant ID_OR_NAME]... [--as OLD=NEW]... [--until SEQ]
                    [--phase rows|contents|all] [--complete] [--report FILE] [--revoke-credentials]
```

The kernel's documentation describes it in full
([Restoring](https://github.com/i3cm-org/i3cm-base/blob/main/docs/operator/tokens-backup-fuse.md#restoring)).
In short:

- Without `--tenant` it restores every tenant of the directory. A tenant whose id or name the
  instance holds is refused (`restore.tenant_exists`), the others go on; `--as` restores under a new
  name and id.
- Exit codes: 0 restored; 1 a tenant failed, also when the instance holds it already; 8 restored, but contents were missing and are
  lost (they answer `content.lost`); 9 the `--report` file could not be written. Run
  `i3cm-shipper verify-export --complete DIR` before it: exit 8 then means contents waived in the
  backup.
- The modules the tenant used must be installed in the same or a newer version. The instance must know every table
  and column of the rows: restore into the same kernel version or a newer one.
- `--until` is a transaction number of one tenant. To restore to a point in time, `fetch` with
  `--until-time`, which finds the number per tenant.
- **Two phases:** `--phase rows` makes the tenant usable, contents answer `503
  content.not_restored` until `--phase contents --complete` has brought them.
- **Tokens.** Under the same id they work as before, also one revoked after the last backed-up
  state: revoke it once more. With `--as`, `--until` or `--revoke-credentials`, and when the
  directory ends before the backup did (`fetch --until`, `--until-time`), all tokens and open
  invitations of the tenant are revoked. Tokens of backup readers are always revoked.
- Generators, credentials for third-party systems, module packages and the instance's own secrets are not
  in the backup and are set up again.

## After a restore

- A shipper that kept running against a source that was rolled back sees chains that no longer
  continue its targets. Start a new set (`new-set --force`) or a new target, so that the backup
  does not mix two histories.
- Erasures up to `--until` are applied by the restore; later ones are listed in its report. Repeat
  them before the instance is released. The same holds for redactions: those after `--until` are
  listed, not applied.
- Run the comparison of your restore drill: the acceptance bench shows how
  ([../developer/testing.md](../developer/testing.md)).
