# i3cm-abnahme

> **Kept for reference.** This bench belongs to an earlier design with a change journal and does not
> build against the current shipper. The bench in use is [`shipper/bench/`](../shipper/bench/README.md).

Acceptance bench for the i3cm backup journal, stage 1.

The kernel part of the journal does not exist yet. This bench implements the capture and closing rules of an earlier kernel design as a PL/pgSQL stand-in on a small schema of the kernel's shape, puts parallel load on it, and checks that a restore from the journal alone reproduces the source database row by row. It is the test the kernel implementation has to pass later, and it is where the rules were tried out first.

Contents:

| Path | What |
|---|---|
| `sql/schema.sql` | Business tables in the kernel's shape; also the schema of a restore target |
| `sql/journal.sql` | The journal stand-in: tables, capture trigger, closing trigger, base cut functions, the limit of a full journal, the off switch |
| `src/load.rs` | Parallel orders |
| `src/catalog.rs` | The tables to restore and compare, read from the database; the purge rules that follow from their columns |
| `src/snapshot.rs` | A consistent cut: journal heads and all compared tables in one snapshot |
| `src/restore.rs` | Reference restore from a directory in the exchange format, also from a base and for single tenants; knows the kernel's facts and cuts by snapshot or by time |
| `src/compare.rs` | Table-by-table comparison |
| `it/run.sh`, `it/compose.yaml` | The full run against PostgreSQL 17 and MinIO |

The crate depends on `../shipper` for the entry format, chain verification, the base cut and the exchange directory.

## The stand-in

`sql/journal.sql` needs PostgreSQL 13 or later. `schema.sql` must be loaded first.

**Capture.** Every tracked table has a row trigger `journal_capture(<key columns>)`. It writes into `journal_buf`, one row per transaction, table and key, and keeps the end state:

| What the transaction did to a key | Event |
|---|---|
| inserted, possibly changed afterwards | `put` with the final row |
| existing row, only `valid_to` went from NULL to a value | `closed` with the key and `valid_to` |
| any other change of an existing row, or any change after an earlier one | `put` with the full final row |
| deleted | `deleted` with the key only |
| deleted and inserted again | `put` with the final row |
| inserted and deleted | nothing |
| key or tenant changed | `deleted` for the old key, `put` for the new one |

An update that changes nothing is ignored. The column `token.hash` is removed before the row is buffered, and the key of `token` is `id`. The function pins `TimeZone`, `extra_float_digits`, `IntervalStyle` and `DateStyle`, so the bytes do not depend on the writer's session.

**Closing.** The first captured row of a transaction inserts one row into `journal_txn`. A deferred constraint trigger on that table runs `journal_close()` at commit, once per transaction. It

1. takes the chain from the buffered rows (`t-<tenant id>`) and raises `journal.two_chains` if there is more than one;
2. locks `journal_head` of the chain, raises `journal.chain_closed` if the chain is closed, checks the limit of a full journal (below), and takes `seq = head.seq + 1` and `committed_at = greatest(clock, head.committed_at + 1 µs)`;
3. writes one `journal_event` per buffered row, in the order the keys were first touched, with a 16-byte random nonce and the payload as UTF-8 JSON text;
4. writes the `journal` row. `body` is JSON text with `v`, `chain`, `epoch`, `seq`, `prev`, `committed_at`, `core`, `xid`, `txn` (ids of the `txn` rows put), `events` (`sha256(nonce ‖ payload)` each) and `refs` (`content.sha256` of the rows put). `hash` is `sha256(body)`;
5. moves the head and empties the buffer.

The head lock is held until the commit ends. That makes `seq` gap-free and in commit order; a rollback gives the number back.

**Rules enforced by the stand-in**

| Rule | Error |
|---|---|
| One transaction writes one chain | `journal.two_chains` |
| No tracked write after the entry was closed (for example after `SET CONSTRAINTS journal_close_trg IMMEDIATE`, or from a later deferred trigger) | `journal.after_close` |
| No `TRUNCATE` of a tracked table | `journal.truncate` |
| No commit on a closed chain | `journal.chain_closed` |
| With `on_full = 'read_only'`: no commit on a chain whose unacknowledged part is over the limit | `backup.journal_full` (SQLSTATE 53400, with a HINT) |
| Every tracked row belongs to a tenant | `journal.no_chain` |
| `journal_track()` refuses key columns the table does not have | `journal_track: … has no column …` |

**Rules stated in the header but not enforced:** no `session_replication_role = replica`, no `DISABLE TRIGGER`, no `PREPARE TRANSACTION` with tracked writes, no `NOTIFY` in the commit path, row-rewriting DDL as a fact of its own. Writers in REPEATABLE READ or SERIALIZABLE get error 40001 at the close when the chain moved since their snapshot, and must retry.

Tracked tables: `tenant`, `txn`, `txn_audit`, `object`, `object_state`, `t_tasks_task`, `content`, `text_part`, `r_tasks_task_related`, `profile`, `profile_right`, `token`, `purge_log`. Not tracked: `tenant_clock`, `blob`, `idempotency`.

The stand-in also creates `journal_target` and `journal_ack`, which the shipper writes.

**Full journal.** `journal_settings` holds at most one row (`id = 1`): `on_full` (`read_only` or `discard`), `max_unacked_bytes`, `max_lag`. No row means no limit; a limit that is NULL does not apply. After the head lock `journal_close()` works out what is unacknowledged of the chain: the entries after the smallest `complete_seq` that the mandatory targets (`journal_target.mandatory`) report for it in `journal_ack`. A mandatory target without a row for the chain counts as holding nothing, except a tenant target (`kind = 's3 tenant'`), which counts only for the chain it has a row for. With no mandatory target at all, everything is unacknowledged. The limit is passed when the bytes of these entries exceed `max_unacked_bytes`, or the oldest of them is older than `max_lag`; the entry being committed is not counted. Then:

- `read_only`: the commit is refused with `backup.journal_full: <n> bytes of chain <chain> not yet on every mandatory target`, SQLSTATE 53400, and the hint `the instance is read only until a backup target takes the journal again`. Nothing is written and the head does not move. Reading is not affected, and commits are taken again as soon as acknowledgements bring the chain under the limit.
- `discard`: the unacknowledged entries of the chain and their events are deleted, and their span goes into `journal_gap(chain, from_seq, to_seq, at)`. The commit goes on and gets the next `seq`. The chain in the journal then has a hole; the shipper reads `journal_gap` and starts a new set from a base.

The stand-in measures per chain. The kernel is to measure over the instance and to write a fact `journal.gap` into the instance chain as well; the stand-in has no instance chain.

**Backup off.** `journal_off()` drops every capture trigger, every `TRUNCATE` guard and the closing trigger, and returns how many it dropped. After it a commit touches no journal table: nothing is buffered and no entry is written. The journal tables and their rows stay. There is no function that switches it on again; the kernel does that with a genesis.

**Base cut.** A new backup set of the shipper starts every chain from a base: the rows of the chain as they are now, instead of its history. The stand-in offers the two functions the shipper calls:

- `journal_base_rows(chain) RETURNS TABLE(tbl text, data jsonb)`: all rows of the tenant in all tracked tables except `token`, as `to_jsonb` of the row, with the same pinned settings as the capture. Rows a purge deleted are gone from the tables and so from the base.
- `journal_base_refs(chain) RETURNS TABLE(sha256 text)`: `content.sha256` of the tenant.

Both return nothing for a chain that is not `t-<tenant id>`. The reader (`base_cut` in the shipper's source) calls them together with `journal_head` in one REPEATABLE READ, READ ONLY transaction, so the rows agree with the head: the base is the state after entry `seq`. Rows travel as text.

## Commands

Every `--db` and `--*-db` argument is the path of a file that holds a PostgreSQL connection string. All commands print JSON or a short line on stdout.

| Command | Flags | What it does |
|---|---|---|
| `setup` | `--db <file>` `[--restore-target]` | Loads `schema.sql` and the journal stand-in. With `--restore-target` only the schema |
| `load` | `--db <file>` `[--tenants 3]` `[--workers 8]` `[--orders 200]` `[--purge-every 50]` `[--no-clock]` `[--hot 0]` `[--first-tenant 0]` | Creates the tenants and runs `workers` connections with `orders` orders each. Prints committed, retried, purged and the count per kind of order |
| `snapshot` | `--db <file>` `--out <file>` | Reads `journal_head` and all compared tables in one REPEATABLE READ transaction and writes them as JSON |
| `export` | `--db <file>` `--out <dir>` `[--base]` | Writes every chain to `<dir>/chains/<chain>/<seq, 20 digits>.json` and the referenced contents to `<dir>/blobs/`. With `--base` it takes a base cut first, writes `<dir>/base/<chain>.json` per chain and only the entries after it; the count of bases and rows goes to stderr |
| `restore` | `--from <dir>` `--db <file>` `[--until <snapshot file>` or `--until-time <RFC 3339>]` `[--tenant <id>,…]` `[--report <file>]` | Reference restore into an empty database that holds the schema. `--until` cuts at the heads of a snapshot, `--until-time` at a time (every entry committed up to it); the two exclude each other. With `--tenant` only the chains of these tenants, in whatever epoch (`t-<id>`, `t-<id>-e<n>`). An instance chain is never restored |
| `compare` | `--expected-db <file>` or `--expected-snapshot <file>`, `[--restore-report <file>]`, `[--tenant <id>,…]`, `--actual-db <file>` | Compares all rows of all compared tables. Exit code 1 and the differences per table if they differ. With `--tenant` the expected side is cut down to these tenants, and the command fails if the actual side holds rows of any other tenant |
| `check-journal` | `--db <file>` | Checks the journal itself. Exit code 1 and the list of problems if any |
| `check-catalog` | `--db <file>` | Reads the catalog from the database (below), prints the table names and fails unless they are exactly the stand-in's expected tables with their keys (`TABLES` in `src/lib.rs`). A check of the catalog rule against the stand-in; against the kernel the expected list does not apply |
| `add-fact` | `--dir <dir>` `--chain <chain>` `--payload <JSON>` | Appends one correctly chained entry with a single event, the given payload, to a chain of an exchange directory: after the chain's last entry above its base, or right after the base, or as entry 0 (then with the epoch of a `…-e<n>` name, else 1). It is how the bench puts kernel facts into an export, since the stand-in writes none |

**The catalog rule.** The bench no longer works from a fixed list of tables. `restore`, `compare`, `snapshot` and `check-catalog` read the tables from the database they are given (`src/catalog.rs`), as they will against the kernel after `migrate`:

- every table of the current schema that has a primary key, plain or a partitioned parent (partitions themselves are left out); the key is the primary key's key columns, without `INCLUDE` columns;
- only tenant data: tables with a column `tenant_id`, and `tenant` itself;
- without the exempt tables: the list `JOURNAL_EXEMPT`, plus `token` (journaled, never restored), plus every table whose name starts with `journal` or `restore_`;
- a table that is not exempt and has no primary key is an error: it could be neither restored nor compared by key.

What a purge of an object removes follows from the columns, as in the kernel's `purge_object`, and only in tables with `tenant_id`: rows by `object_id`; relation rows by `a_id` or `b_id`; `assignment` rows by `carrier`; the generators an account owns or runs as, with their templates; the `object` row last. Identifiers are quoted everywhere, because kernel columns are camelCase.
Notes on `load`:

- Half of the workers write to the first tenant, the others to a random one.
- An order on objects locks them in id order, takes a number from `txn_seq`, writes a `txn` row, closes old versions and writes new ones. Kinds: `create`, `update`, `delete` (a version with `deleted_at`), `content`, `text`, `link`, `unlink`, `mixed`. Only these take a transaction number.
- Orders without a transaction number: `profile`, `token-issue`, `token-revoke`, `purge`.
- Orders that commit without writing: `gone` (the chosen object was purged before it could be locked), `purge-none` (no object to purge), `purge-gone` (the object to purge was already gone). They count as committed in the report.
- `mixed` puts several changes into one transaction: insert and delete of the same row, an insert undone by a savepoint, an update of the open version followed by its closing, and a change of a key column.
- Every `--purge-every`-th order of a worker deletes all rows of one object and writes a `purge_log` row with the object id (0: never).
- By default each commit is numbered through `tenant_clock`, as the kernel does, and the number is stored in `txn.seq`. With `--no-clock` only the journal head serialises the commits of a tenant.
- `--hot n` limits the tenant to about `n` objects and sets a lock timeout of 50 ms, so orders collide. Deadlocks, serialization failures, lock timeouts and unique violations are retried up to 20 times.
- `--first-tenant` runs a second load on fresh tenants.

Notes on `restore`:

- Refuses if a compared table is missing or not empty in the target, and if `verify.json` exists in the directory and does not say `ok: true`.
- Each chain is verified before it is applied (see `check-journal`), then applied in `seq` order, one transaction per entry. Within an entry deletions come first, then closings, then puts. The payload goes to PostgreSQL as text; only the columns the row carries are written (never generated columns or `GENERATED ALWAYS` identities; the stand-in schema has none, so no run exercises this).
- `closed` and `deleted` that find no row are skipped only in a chain with erased payloads and only for keys this restore never wrote. Anything else is an error.
- A chain with `base/<chain>.json` starts from the rows of the base, written in one transaction by the same rule as a `put`; then the entries after `base.seq` follow, verified from the base's hash on. A cut before the base is refused (`the point in time … lies before the base of this set …: restore from the set before`).
- `--until` cuts each chain at the head recorded in the snapshot. Chains the snapshot does not know are not restored. `--until-time` takes every entry with `committed_at` up to the time; a chain whose base lies after the time is an error (`… lies before its base …: restore from the set before`). Entries after the cut are still read: objects purged later are removed by object id, as a purge does, including rows under keys they had earlier.
- Facts of the kernel (the stand-in writes none of them; `run.sh` adds them to an export with `add-fact` and restores it, step 10a):
  - `erasure` with `kind=object`: inside the cut it is applied in the transaction of its entry, with the purge rules above; after the cut its ids are collected and removed at the end; in both places the ids are checked and brought to their canonical form. The objects erased inside the cut are listed in `erased_in_cut`. `kind=tenant`: the chain is not restored at all and is listed in `tenants_erased`. An unknown kind, ids that cannot be read, or an erasure in a chain without a tenant is an error.
  - `genesis`: needs a base, unless it is marked `"empty": true` and has no `from`.
  - `token.issued`, `token.revoked`: nothing is written; the tokens are listed in `tokens_to_reissue`.
  - any other fact (`catalog.applied`, `package.installed`, `restored`, `digest.check`, `journal.gap`, `backup.off`): nothing is written; counted by name in `facts_skipped`.
- Of the epochs of a chain one is restored, the newest, at a cut the newest the cut reaches; the others are listed in `epochs_skipped`. Instance chains are skipped and listed in `instance_skipped`.
- Afterwards the sequences are set from the catalog: `txn_seq`, if the database has it, to the highest `txn` id of the whole export (not only up to the cut); every serial column of a restored table (`pg_get_serial_sequence`) to the restored maximum (a sequence of an empty table starts at 1); and `tenant_clock` to the highest restored `txn.seq` per tenant.
- The report holds the last `seq` per chain, counts of entries and events, `bases` (chains started from a base, with its `seq`), `base_rows`, `erased_events`, `tokens_skipped`, `skipped_after_erasure`, `purged_after_cut`, `erased_after_cut`, `epochs_skipped`, `tenants_erased`, `instance_skipped`, `erasures_applied` and `erasure_rows` (erasures inside the cut and the rows they removed), `erased_in_cut` (the objects of those erasures, by chain), `tokens_to_reissue`, `facts_skipped` and `txn_seq`.

`compare --restore-report` removes from the expected state the rows of the objects in `purged_after_cut` and in `erased_in_cut` and all rows of the tenants in `tenants_erased`; a report field of the wrong shape is an error. It is meant for a snapshot as the expected side, or for the source when the export carries erasures the source never ran. The comparison goes by tenant, so a chain of a later epoch counts for its tenant.

## What each check proves

| Check | Proves | Does not prove |
|---|---|---|
| `check-journal` | Per chain: `seq` gap-free from 0, `hash = sha256(body)`, `prev` links, body and row agree, every event matches its digest or is marked erased, `committed_at` strictly increasing, head equals the last entry. `journal_buf` is empty. Per tenant: the number of `txn` rows equals the number of `txn` ids in the entries, no `txn` id appears in more than one entry, no entry carries more than one `txn` id, and entries follow the commit numbers in `txn.seq` | Nothing about orders without a `txn` row (profile, token, purge). No order check where `txn.seq` is NULL (`--no-clock`). Not that the business tables match the journal |
| `compare` against the source | The journal carries everything: all rows of all versions of the compared tables are equal after a restore | Nothing about `token`, `tenant_clock`, `blob`, `idempotency`, sequences, or the contents behind `content.sha256` |
| `compare` against a snapshot | A restore up to a cut reproduces the state at that cut, minus objects purged later | The snapshot is only as good as the rule that the entry and its rows commit together |
| Restore from an export with bases, `compare` against the source | A base cut plus the entries after it carry the same state as the full history | Nothing about states before the base; those need the set before |
| Purged objects against the base rows (`run.sh`) | No id of a purged object appears in a base row of the tables a purge empties (`object`, `object_state`, `t_tasks_task`, `content`, `text_part`, `r_tasks_task_related`) | `txn_audit` and `purge_log` keep the ids by design, in the source too; they are left out of this check |
| `restore --tenant`, `compare --tenant` | One tenant can be restored alone and equals that tenant in the source; no row of another tenant arrives | Nothing about the instance chain (the bench has none) |
| `check-catalog` on the source and on a restore target (`run.sh`) | Read from the stand-in's database, the catalog rule gives exactly the tables and keys the bench used as a fixed list before | Nothing about the kernel's schema: partitions, tables without `tenant_id` and the generator rules are covered by unit tests only |
| Kernel facts in the reference restore (`run.sh`) | Given an export that carries them, the reference restore applies an `erasure kind=object`, leaves out a tenant erased whole, lists a token to issue anew, skips and counts a `digest.check`, and refuses a `genesis` with rows that has no base | The facts are put into the export by `add-fact`, in the shape the earlier design gives; nothing shows that the kernel writes them so. One fact of each kind, no erasure after a cut, no `genesis` with `from`, no instance chain |
| Old set restored `--until-time` (`run.sh`) | A cut by time gives the same state as the cut by snapshot heads taken at that moment | Only a quiet moment: the load has ended when the time is taken. Nothing about a time inside running commits |
| New set through the shipper (`run.sh`) | The new set restores to the source; the old set, restored up to the cut, equals the snapshot taken before the switch; the old data key is off the instance; a retirement under Object Lock is refused | Nothing about a retirement that succeeds (the retention does not run out in a test) |
| Backup switched off (`run.sh`) | Without the triggers a load writes nothing into `journal`, `journal_buf` or `journal_txn`: no extra work at commit, shown by structure | Nothing about cost in time (one run each, printed only). Nothing about the kernel's switch, about switching on again, or about a server start check |
| Full journal, read only (`run.sh`) | Over the limit a commit is refused with the error id and a hint, the head stays, reads work | Not that writing resumes after an acknowledgement (no step acknowledges afterwards). Nothing about `max_lag`, HTTP 503 or `Retry-After`. The limit is per chain |
| Full journal, discard (`run.sh`) | Commits go on over the limit, the gap is recorded, the shipper starts one new set for it and no second, and a restore from that set equals the source | Nothing about what was lost in the gap (it is lost by design), about a point in time inside the gap, or about a fact in the instance chain. The outage is a shipper that does not run, not a store that refuses |
| Rule checks in `run.sh` | Three refusals (two chains, write after the close, `TRUNCATE`) and the gap-free numbering after a rollback | The rules that are not enforced (see above) |

## Running the full test

`it/run.sh` runs in a directory of its own (default `/opt/i3cm-test/backup`, set `I3CM_IT_DIR` to change it). Before the first run that directory must hold `compose.yaml` (from `it/`) and the release binaries `bin/i3cm-abnahme` and `bin/i3cm-shipper`; the script does not build or copy anything. It needs `docker compose` (or rootless Podman: set `COMPOSE="podman compose"`), `curl` and `python3`; `PG_IMAGE` and `MINIO_IMAGE` override the images.

It starts the compose project `i3cm-backup-test`: PostgreSQL 17 (`max_connections=200`) and MinIO, both on local ports only (see `it/compose.yaml`), with their data under `data/`. Passwords are generated into `secrets/`, output goes to `out/`.

Databases:

| Database | Use |
|---|---|
| `src` | Source with the journal stand-in |
| `restored` | Full restore from the export |
| `pit` | Restore up to the cut, from the export after the erasure |
| `pitraw` | Restore up to the cut, from the export taken before the erasure |
| `based` | Restore from the export with bases |
| `onlyone` | Restore of one tenant from the export with bases |
| `vias3` | Full restore from what the shipper wrote to MinIO and fetched back (first set, from genesis) |
| `tenant1` | Restore from the plain tenant backup |
| `newset` | Restore from the new set |
| `oldset` | Restore from the old set up to the cut before the switch |
| `prebase` | Target of the refused restore to a point in time before the base |
| `oldtime` | Restore from the old set up to a time (`--until-time`) |
| `facts` | Restore from the copy of the base export with kernel facts added |
| `genesis` | Target of the refused restore of a genesis with rows and no base |
| `offdb` | Source of its own for the step “backup switched off” |
| `fullro` | Source of its own for the step “full journal, read only” |
| `fulldisc` | Source of its own for the step “full journal, discard” |
| `fullrest` | Restore from the new set after the gap |

Steps, in order:

1. Catalog: `check-catalog` on `src` and on a restore target must give the stand-in's tables. Rules: two chains in one transaction refused; rollback leaves no gap; a write after `SET CONSTRAINTS … IMMEDIATE` and `TRUNCATE` refused.
2. Phase 1: 16 workers, 3 tenants, 300 orders each, a purge every 40th order. After 3 seconds a snapshot is taken while the load runs. The cut of the first tenant must lie at least 100 entries from both ends, and `mixed` orders and a key change must have happened.
3. Phase 2: 2 fresh tenants, 150 orders, `--no-clock --hot 5`. There must be retries.
4. `check-journal`; `journal_txn` is empty.
5. Tokens: no payload contains the hash of an existing token; no event on `token` has a `hash` in its key or row (this also covers revoked tokens, whose rows are gone); at least one revoked token appears as `deleted`.
6. Export (`out/export-raw`). Then payloads of events that name a purged object are blanked by an SQL statement in the script, `check-journal` again, and a second export (`out/export`).
7. Full restore, comparison with `src`, at least one fact skipped after an erasure, sequences usable.
8. Restore up to the cut from both exports, each compared with the snapshot.
9. Base cut: `export --base` (`out/export-base`), restore, comparison with `src`. The report must name one base per chain and base rows. No id of a purged object may appear in a base row of the object tables.
10. One tenant: `restore --tenant` from the export with bases, `compare --tenant`; the target holds exactly one tenant.
10a. Kernel facts in the reference restore: a copy of the export with bases (`out/export-facts`) gets four entries by `add-fact`: an `erasure kind=object` for one object of the second tenant (`…0001`), a `token.issued` and a `digest.check` in the same chain, and an `erasure kind=tenant` for the third tenant (`…0002`). Restore into `facts`; the report must show one erasure applied with rows removed, that tenant's chain in `tenants_erased`, one token to reissue and one skipped fact `digest.check`; `compare` against `src` with the report must find no difference. Then an export of one chain whose entry 0 is a `genesis` with rows and no base (`out/export-genesis`): the restore into `genesis` must be refused.
11. Through the shipper: two holder keys, a target `inhouse` (encrypted, both holders) and a target `tenant-target` (`scope = "tenant"` for the second tenant, `…0001`, the one `restore --tenant` uses in step 10; plain, bucket of its own), both on MinIO with Object Lock. `i3cm-shipper once`; the first set must start without bases (the journal still holds every chain from its first entry); every chain acknowledged as complete for `inhouse` in `journal_ack`. `fetch` with the second holder's key, restore, comparison with `src`. `fetch` of the tenant backup without a key: only that tenant's chain, restore, `compare --tenant`.
12. New set: more load, `once` into the old set, a second snapshot, `i3cm-shipper new-set`. It must report bases, the state file must name another set, and the old set's key must be gone from `keys/inhouse/`. More load, `once` into the new set. `fetch` (takes the new set), restore, comparison with `src`. `fetch --set <old>` with the other holder's key, restore up to the second snapshot, comparison with it. The same old set restored into `oldtime` with `--until-time` set to the clock right after that snapshot (the load has ended) must equal the snapshot too. A restore of the new set up to the first snapshot must fail with “before the base”. `retire-set` on the old set must be refused (retention of one day).
13. Backup switched off (`offdb`): a load with the journal (8 workers, 2 tenants, 200 orders each, no purge), then `journal_off()`, then the same load on fresh tenants. `journal_off()` must have dropped triggers, no trigger named `journal_…` may be left, the row count of `journal` must be unchanged, and `journal_buf` and `journal_txn` must be empty. The times of both loads are printed; nothing is asserted about them.
14. Full journal, read only (`fullro`): `journal_settings` with `read_only` and 3,000 bytes, no target. Single commits until one is refused; the error must contain `backup.journal_full` and a HINT. A further commit must be refused too, the head must not have moved, and a `SELECT` must work.
15. Full journal, discard (`fulldisc`): `journal_settings` with `discard` and 60,000 bytes; a shipper configuration of its own (`shipper-full.toml`, one mandatory target `voll` in the bucket `bench-full`). A small load, `once`; then a larger load while no shipper runs, which is the outage: it must not fail, and `journal_gap` must have rows. The next `once` must print a `gap` and a `new_set`; the one after must print `"gap":null`. Then `fetch`, restore into `fullrest`, comparison with `fulldisc`.
16. One payload in `src` is overwritten; `check-journal` must fail.

The run ends with `ALL OK`, or with `FAIL: …` and exit code 1.

Result of the final run on the current code (2026-11-30, PostgreSQL 17, MinIO with Object Lock): `ALL OK`.

- 7,063 entries; 12 table-by-table comparisons, all equal.
- Kernel facts in the reference restore: erasure applied (8 rows; the object is picked from each run's load, so the count differs from run to run), tenant `…0002` left out, 1 token to reissue, 1 fact skipped; a genesis with rows and no base refused.
- Every other step passed as in the earlier run.

The figures below are from an earlier run of the same day, before the catalog, time cut and kernel fact steps existed. The final run's own figures for those steps are not recorded here.

- 7,093 entries; the cut of the first tenant at 648 of 3,182; phase 2 with 722 collisions. Full restore, restore up to the cut and restore up to the cut from the export before the erasure: equal.
- Export with bases: 6 bases, 17,484 rows; restore equal to the source. 191 purged objects, none of them in the 5,350 base rows of the object tables.
- One tenant restored alone: equal.
- Through the shipper: first set from genesis equal; plain tenant backup equal.
- New set after more load: 6 bases, restore equal to the source. The old set restored at the cut equals the snapshot. A point in time before the base is refused. Retirement is refused under the lock.
- Backup switched off: `journal_off()` dropped 27 triggers; no journal rows and no buffer while off. The load took 8,037 ms with the journal and 7,688 ms without (one run, different tenants, informative only).
- Full journal, read only: limit 3,000 bytes; the 5th commit was refused at head 4 with `backup.journal_full` and a HINT; the head did not move; reading went on.
- Full journal, discard: limit 60,000 bytes; 44 gaps recorded. The discarding began during the first load, before any target had acknowledged (no target was registered yet, so everything counted as unacknowledged); the `once` before the outage therefore started the first set with 2 bases. The next `once` saw the gap (entries 116 to 145 of the first tenant's chain, the set held it completely up to 115) and started a new set from bases; the one after started none. Fetch, restore and comparison with the source: equal. No `backup.fork` alert in the whole run.
- Tampering in the journal: found.

`run.sh clean` stops the project, removes its volumes and deletes the whole directory, including `bin/` and `compose.yaml`.

A run needs a fresh directory state: the rule checks insert a fixed tenant, and the last step damages the journal of `src`. Run `clean` before a second run. The shipper's own integration test (`../shipper/it/run.sh`) uses the same directory, project name and ports with a different database user; run `clean` when switching between the two.

Unit tests: `cargo test` (8 tests: comparison, tenant filter, SQL shapes of the restore, purge rules from the columns and exempt tables; no database needed).

## Known limits

These are properties of the bench, not of the design.

- **No instance chain, and none restored.** The stand-in has only tenant chains; a row without a tenant is refused. There is no catalog in the journal, no DDL from it, no packages; the restore target gets its schema from `schema.sql`. The base cut functions return nothing for the chain `instance`; the kernel must return its catalogue and module tables and the contents they refer to. The reference restore skips an instance chain it finds in an export (`instance_skipped`) and reads only tenant data, so it cannot build a target from the journal alone.
- **The stand-in writes events only.** No genesis, erasure, token or restored facts; seq 0 of a chain is the `put` of the tenant row. The reference restore knows the kernel's facts and one run step exercises them (10a), but on entries made by `add-fact`, not written by a kernel.
- **Generator rules follow kernel 0.11.1.** The purge of an account's generators and their templates is written after `purge_object` of that version (`generator.owner`, `generator.identity`, `generator_template.generator_id`). If the kernel changes what a purge removes, `src/catalog.rs` has to follow; nothing detects the difference by itself.
- **Purge is simplified.** A purge is recorded as `deleted` events plus a `put` of `purge_log`; the object ids come from `purge_log.summary.ids`. Blanking the payloads of older events is done by `run.sh` with a text match on the object id, not by the closing function, and it leaves `txn_audit` rows alone. There is no purge of a tenant and no test of a closed chain.
- **A cut by time is tried only at a quiet moment.** `--until` cuts by snapshot heads, a `seq` per chain; `--until-time` cuts by `committed_at`. The run takes the time after the load has ended, so it and the snapshot name the same state. A time while commits run is not tried in the bench.
- **A purge between the cut and the writing of the bases** (a short window in `new-set`) leaves the purged rows in the base of the new set. The restore still applies the purge, which is in the entries after the base; no step of the run provokes this.
- **Bases are built whole in memory**, like segments.
- **Tokens are not restored.** They are journaled without the hash; the restore skips them and counts them.
- **The restore is sequential and not resumable.** Chains are verified and applied one after the other, so a broken chain is found after earlier chains were written. There is no progress table, no gap acceptance, no new tenant id. A tenant filter exists, but only into an empty database.
- **No journal in the restore target.** No new epoch, no quarantine, no approvals.
- **The export is not the complete exchange format.** It writes `chains/`, `blobs/` and, with `--base`, `base/` only: no `manifest.json`, no `verify.json`, no `CLOSED` marker. Contents are exported but neither restored nor compared here.
- **Body differs from the specified entry.** `core` is the fixed text `attrappe`, there is an extra `xid`, and no `catalog`.
- **Not implemented:** state digest, acknowledgement-based cleanup, the reading role for the shipper (the bench connects as the owner), large texts as contents.
- **The limit of a full journal is per chain**, not over the instance, and has no HTTP side (503, `Retry-After`), no entry in an operator endpoint and no fact `journal.gap`. `check-journal` is not run on a database with a gap: its chain no longer starts at 0. The reference restore knows nothing of gaps and names none in its report.
- **The off switch is a function**, not a setting: `journal_off()` cannot be undone in the stand-in.
- **The cut depends on timing.** The snapshot is taken 3 seconds after the load starts. On a much faster or slower machine the check that the cut lies inside the load can fail; change `--orders` or the sleep.
- **No performance figures.** The load exercises ordering and collisions; it says nothing about throughput of the kernel.
