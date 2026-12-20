# Module `backup`

The kernel module of the application backup: targets and holders as objects, the records of the
shipper drone's runs, the drone form of the shipper, and the administration page "Backup". It has
no module code (no operations, hooks, carriers or schedules).

Install it in the operator tenant, and in every tenant that keeps a backup of its own. It requires
`base` and `tasks` (mandatory, so active everywhere) and kernel 0.12.8 or later (`minKernel`).

## Types

| Type | Attributes | Written by |
|---|---|---|
| `backup:Target` | `name` (unique in the tenant), `scope` (`instance` or `tenant`), `tenants` (tenant ids, only for `instance`), `endpoint` (`https://<host name>`), `bucket`, `prefix` (operator tenant only), `pathStyle`, `encrypt`, `holders` (references to `backup:Holder`), `location`, `avv`, `policy` (JSON text: `flush`, `binaries`, `lock`, `set`) | in the operator tenant the operator, in a tenant its administrator |
| `backup:Holder` | `name` (unique in the tenant), `recipient` (public `age` key) | as `backup:Target` |
| `backup:Run` | `drone`, `target`, `at`, `set`, `setStartedAt`, `tenants` (per tenant whose state advanced: `tenant`, `name`, `shippedSeq`, `completeSeq`, `shippedAt`, `redacted`, `purged`, `headSeq`, `headAt`), `events` (`kind`, `at`, `detail`), `alerts` (`id`, `level`, `since`, `detail`), `hints` | the shipper drone, in the operator tenant |

No type holds credentials. The drone takes the credentials of a target from its secret
`s3-credentials`, under the target's name (`<tenant id>/<name>` for a tenant target).

**What the kernel checks and what the drone checks.** The kernel checks the value types: `scope`
is one of its values, `endpoint` is an `http://` or `https://` address, names are unique per
tenant, required attributes are set. Everything else the kernel cannot express without module
code, and the drone checks it when it reads a target, with `backup.config_invalid` or
`backup.target_not_ready`:

- `name` matches `[a-z0-9-]{1,40}`;
- `endpoint` is `https://` with a host name, port 443;
- `prefix` is set only in the operator tenant (a tenant target always gets `<tenant id>/<name>/`);
- `tenants` only with `scope = "instance"`, and a target outside the operator tenant has
  `scope = "tenant"`;
- `policy` is JSON with known keys within the limits, at most five targets per tenant.

**Note on the frame's form.** The form of the frame sends an unticked checkbox of a new object as
`false`. Tick `encrypt` for an encrypted target and `pathStyle` for the bucket in the path (the
drone's default when the attribute is missing); the page "Backup" marks unencrypted targets.

`backup:Run` is for display only. The drone keeps the state it works from in its volume and in the
target, never in objects: a restore of the operator tenant would otherwise turn it back.

## Profiles

All rights act at the module's room `backup`.

| Profile | For | Rights |
|---|---|---|
| `backup:admin` | the tenant administrator (in the operator tenant: the operator) | read, create, change, delete `backup:Target` and `backup:Holder`; read `tasks:Task` |
| `backup:instanceAdmin` | the operator, in the operator tenant | `backup:admin`, and read `backup:Run` (the page "Backup") |
| `backup:owner` | the responsible role ("backup owner") | read targets, holders and records; read and write `tasks:Task` |
| `backup:drone` | the shipper drone's account, in the operator tenant only, beside `base:backupReader` | read `backup:Target` and `backup:Holder`; create `backup:Run`; read, create, write, delete `tasks:Task` |

The kernel does not assign the profiles of a drone: the operator assigns `base:backupReader` and
`backup:drone` to the drone account of the deployment, at the root of the operator tenant.

## Tasks for the backup owner

Failures the drone can retry stay with the drone. When a person must act (a target is not ready,
a target stays unreachable after the retries, a new set has no holder), the drone attaches the
part type `tasks:Task` to the `backup:Target` with `role: "backup:owner"`, `status: "open"` and the
message in `subject`, and detaches it once the cause is gone. Whoever holds `backup:owner` finds it
in the views of the module `tasks`.

## The page "Backup"

An administration page (level `moduleadmin`), listed for whoever may read `backup:Run`, which in
practice is the operator tenant. It shows, per drone and target:

- the newest record of a run and its age (a drone that stands still shows here), the current set
  and when it started, open alerts, hints and events of the set;
- per tenant the state from the newest record that names the tenant, compared with the tenant's
  highest transaction number: the backlog is an estimate, "at least" the age of the newest change
  and at most that of the change at the state; records written in the operator tenant after the
  state are not counted as backlog;
- the counts of redacted and purged entries of the current set.

Below, the targets and holders of the tenant, each linked to its object, where the frame's form
edits it, and a button to delete it. New targets and holders are created with "New…" in the
frame's header. The page reads only through the public API and writes nothing but these
deletions.

The highest transaction numbers come from `GET /v1/backup/tenants`, which kernel 0.12.8 answers
only to backup readers. Until a person of the operator tenant may read them, the page uses the
numbers the drone reported at the start of its run (`headSeq`, `headAt`) and says so.

## Drone form

`i3cm/drones.json` holds the form `shipper` (format 2). It must equal
`shipper/drone-manifest.json`; the tests check this. Activating the module in a tenant makes the
kernel request a deployment of the form for that tenant; only the deployment of the operator
tenant is to be approved.

## Planned

- Kernel 0.13: the tenant's own administration page for its targets and holders.
- `@displays(tasks:Task)` on `backup:Target`, once the kernel knows it.
- `@signals` once the kernel knows it: an open alert of level `warning` or `alarm` maps to the class
  `warning`; no alert gets no signal.

## Checks

`sh check.sh` runs the declaration tests and the tests of the page logic (`node --test test/*.test.mjs`),
`typecat check` against kernel v0.12.8 with the package of `tasks` that kernel bundles, `pack`
(unsigned), and `i3cm-server module check` in the kernel image. CI runs the same
(`.github/workflows/module.yml`).
