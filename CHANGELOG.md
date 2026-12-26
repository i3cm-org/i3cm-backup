# Changelog

## Unreleased

## 0.1.0-alpha.7 — 2026-12-26

Checked against kernel 0.12.8 (the oldest supported) and 0.13.0-beta.2. With 0.13.0-beta.2 the drone
attaches its tasks to targets again.

### Fixed

- An instance target moved to a bucket or prefix without its set begins a new set there. Before, the
  drone wrote on into the old set, whose descriptor, holders and beginning were missing in the new
  place, so that nothing could be restored from it, and gave no alert. This version does so
  itself at its next start, also when the move was made with an earlier version. An unfinished
  snapshot is not begun again but reported (`backup.snapshot_incomplete`).
- The state on the volume is kept when a target could not be opened at the start (refused or not
  reached). Before, it was emptied and rebuilt from the target.

### Changed

- The names of a set on the target are compared before the start probes: on a target of another
  drone or instance the drone now writes no probe either and aborts no upload left open there.
  This also holds for a drone with a state whose target was moved to such a bucket.
- When the drone starts and cannot read the descriptor that says whose the target is, it writes
  nothing (`backup.ship_error`) instead of deciding without it.

## 0.1.0-alpha.6 — 2026-12-26

Checked against kernel 0.12.8 (the oldest supported) and 0.13.0-beta.1, and against the kernel's
branch that registers the accounts of drone forms with their module.

### Fixed

- A drone deployed from the module's drone form starts without `drone` in its settings. The kernel
  calls its account `backup:shipper`; the colon made the drone refuse its configuration
  (`backup.config_invalid`), and nothing was backed up. The name is now `backup.shipper`, also after
  the kernel has renewed the account. Before this version, set `drone` in the settings.
- A drone whose `drone` or `instance` was changed no longer writes on into its set under the new
  name, which made `fetch` and `verify` report the set as not restorable. It writes nothing into
  the sets and reports `backup.target_foreign` until the old name is back. The same alarm
  now also comes for a set of another instance on the target.

### Known limits

- With `tasks` 0.7 or later the drone attaches no task to a target (`tasks.part_reserved`) until the
  kernel registers the account of the module's drone form (0.13.0-beta.1 does not yet), and cannot detach one it attached before an
  upgrade of `tasks`: the administrator of the operator tenant takes it off by
  hand. The backup runs on, and the alert stays in the log, at the webhook and in the records of runs.

### Documentation

- The documents describe the shipper as it is built; statements on which kernels let the drone
  attach tasks were wrong and are corrected.

## 0.1.0-alpha.5 — 2026-12-25

Checked against kernel 0.12.8 (the oldest supported) and 0.13.0-alpha.4, and against the kernel's
branch that protects references.

### Changed

- For kernels that protect references (a later 0.13): the page "Backup" names what refers to a target or holder
  that cannot be deleted; the retention of the records of runs takes every object a refusal names
  out of its order at once; the holders of a deleted tenant target stay known, for kernels that
  will restore deleted objects.
- `once` ends with exit 1 and says why when the kernel's tenant list could not be read; its line per
  target counts the contents that still wait (`pending`).
- A snapshot is not begun while the kernel lists no tenant (an account without a `BackupScope`);
  before, an empty set was sealed at once and looked finished. One left by an earlier version is
  reported (`backup.snapshot_incomplete`); begin a new snapshot with an unused prefix.
- A snapshot whose local state is lost finds its point again also when the first head states of the
  set carry none, and stops with an error when it cannot name every tenant of the point.

### Documentation

- A guide for one backup and restore from start to end: `docs/operator/one-tenant.md`.
- The exit codes of `i3cm-server restore`: a tenant that exists already is exit 1 with every kernel
  so far, not 3 from kernel 0.12.10 on.

### Tests

- From kernel 0.13.0-alpha.2 on a deletion also writes the
  row of the type table, which the drone already takes; unit tests cover it.
- The bench has a case with a kernel upgrade in the middle of a set (`BENCH_UPGRADE_FROM`).

## 0.1.0-alpha.4 — 2026-12-24

Checked against kernel 0.12.8 (the oldest supported) and 0.13.0-alpha.1.

### Shipper

- A snapshot set that does not hold every tenant up to its point says so
  (`backup.snapshot_incomplete`) instead of calling itself complete.
- A new set takes over only when it could read every row the old one could; `new-set --force` lets
  one being built take over as it is.
- A line of the kernel that begins like the head of an entry in a segment is refused.
- `replicate` no longer raises `backup.set_invalid` for two running sets while a drone builds a new set beside the old one
  (sets begun by this version on).
- `fetch` no longer calls a content waived that still waits for another object with the same bytes.
- After a crash at the start of a new set the old one gets its head state at once, so it stays the
  current set.
- A content whose checksum the store does not name stays out of the manifest, which could not be
  read again otherwise.
- After a lost state, a predecessor that cannot be read just then no longer counts as gone.
- A standing `backup.retention_error` no longer lengthens the pauses between rounds.
- `retire-set` beside a running drone no longer writes the drone's state.

## 0.1.0-alpha.3 — 2026-12-24

Checked against kernel 0.12.8 (the oldest supported) and 0.13.0-alpha.1.

### Shipper

- An old record of a run the kernel refuses to delete no longer stops the deletion of the others;
  a hint says how many stay.
- The drone obeys `paused` in its `base:DroneConfig` (kernel 0.13): it rests, with the alarm
  `backup.paused` and a task on every target of the operator tenant meanwhile.
  Changes of its configuration take effect after the pause; a restart keeps it.

### Test bench

- `paused` against the real kernel (0.13).
- An explicit transaction (kernel 0.13) of 6000 documents: not in the backup while it is open, whole
  under one `seq` once ended, restored with every content; one rolled back leaves nothing.

## 0.1.0-alpha.2 — 2026-12-24

### Shipper

- Tenant targets from the tenants' change streams: a `backup:Target` with `scope = "tenant"` and
  its holders, created by a tenant's admin, are found in the tenant's stream (no new right) and
  kept in `state/discovery.json`; they act once the stream is read to its end. Named
  `<tenant id>/<name>`, written below the fixed prefix `<tenant id>/<name>/`.
- A tenant target runs only when the operator's entry in `s3-credentials` names the same endpoint
  and bucket (and the host is among the egress names); without an entry it waits for the
  operator (a hint, no alert), otherwise `backup.target_not_ready` names what is missing.
- Limits for tenant targets: policy bounds, Object Lock required, at most one new set a day, five
  targets per tenant. What a tenant writes is bounded in memory, state, hints and records; discovery
  reads within a budget per round and applies changes at most once a minute.
- Changes follow the stream: a holder linked is added to the running set, a changed store begins
  a new set there, a deleted target gets a last head state (bounded in time) and stops; a revoked
  entry stops it without one. Instance targets keep `holder-add` by hand and their state on a
  store changed by hand.
- After a lost state the discovery is rebuilt from an instance target's sets, or by reading each
  tenant from the beginning.
- With the module, tenant targets in the settings are ignored with a hint.
- Tasks: no `origin` any more; own tasks are known by the role or by the ids the drone attached
  (kept in `state/tasks.json`, not dropped on an empty reading). `tasks.part_reserved` stops
  attaching for an hour, logged once; the role is tried again after the pause.
- Deletions of targets and holders made while the drone was down, or read right after a change of
  its configuration, take effect.
- **Fixed: contents missing from the backup.** A redaction of attributes or texts waived the
  object's contents although the kernel keeps them; read together with the upload (a first run,
  every new set) they were never fetched, and the set called itself complete. A set begun by
  0.1.0-alpha.1 whose tenants have such redactions should be replaced by a new one (raise
  `policy.set.generation`).
- Fixed: a manifest of late contents that was stored but not confirmed no longer forks the chain.
- While a new set is built beside the old one, the old one counts as the current set for `fetch`
  and cannot be retired; both go on when the drone's state is lost meanwhile.
- `fetch` names every tenant of the list that has no chain in the head state.
- Renewing the retention lists page by page; a record that cannot be looked at raises
  `backup.retention_error` until a pass without failures, which follows within a day.
- The index of content links is gone (kernel 0.12.8 names the address of a replacement content).
- Two holders with the same key count once; a set that cannot begin leaves no key behind.

### Test bench

- A tenant target created by a tenant's admin against the real kernel: waiting, shipping to the
  fixed prefix, fetch and restore, a bucket that does not match, deletion with a last head state.

## 0.1.0-alpha.1 — 2026-12-20

First reviewed pre-release of the shipper (the backup drone) and the module `backup`. Requires
kernel 0.12.8. No signed packages or published image yet.

### Shipper

- Reads the kernel's backup routes per tenant (`/v1/backup/tenants`, `.../changes`), with chains,
  replicas, head states, a webhook outbox and alerts.
- `fetch` writes the kernel's restore exchange format, with `--until`/`--until-time` and the
  phases `rows` and `contents`; `verify-export` checks it.
- Runs as a drone: fixed entry point, token file with confirmation, configuration from
  `base:DroneConfig`, secrets as files, TLS only with names and an own CA, bounded stop on
  SIGTERM, backoff for a configuration that cannot be built.
- Uses the objects of the module `backup`: targets and holders from `backup:Target` and
  `backup:Holder`, records of runs as `backup:Run` (a full record at least daily, retention),
  tasks attached to a target when a person must act.
- S3 store: multipart records checked part by part, with paged part listings.

### Module `backup`

- Types `backup:Target`, `backup:Holder`, `backup:Run`; profiles for the drone, administrators
  and the operator; the role "backup owner".
- Administration page "Backup": state per drone, target and tenant, backlog as "at least / at
  most", open alerts, targets and holders.
- The drone's build form in the package.

### Test bench

- Runs the shipper and the drone image against the real kernel in containers: two drones,
  fetch and restore per tenant in both phases, redaction and purge, earlier states, lost and
  waived contents, large contents with memory measurement, MinIO behind TLS, the module
  installed.

### Known limits

- Only MinIO is tested as a store.
- Tenant targets from the tenants' change streams are not built yet.
- Tasks carry a role only from kernel 0.12.9 on; before, they are attached without one.
- People see the kernel's highest state per tenant only from a later kernel; until then the page
  uses the state the drone last saw.
