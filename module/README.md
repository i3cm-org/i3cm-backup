# Module `backup`

The kernel module of the application backup: targets and holders as objects, the records of the
shipper drone's runs, the drone form of the shipper, and the administration page "Backup". It has
no module code (no operations, hooks, carriers or schedules).

Install it in the operator tenant, and in every tenant that keeps a backup of its own. It requires
`base` and `tasks` (mandatory, so active everywhere) and kernel 0.12.8 or later (`minKernel`).

## Types

| Type | Attributes | Written by |
|---|---|---|
| `backup:Target` | `name` (unique in the tenant), `scope` (`instance` or `tenant`), `tenants` (tenant ids, only for `instance`), `endpoint` (`https://<host name>`), `bucket`, `prefix` (operator tenant only), `virtualHost`, `plaintext`, `holders` (references to `backup:Holder`), `location`, `avv`, `policy` (JSON text: `flush`, `binaries`, `lock`, `set`) | in the operator tenant the operator, in a tenant its administrator |
| `backup:Holder` | `name` (unique in the tenant), `recipient` (public `age` key) | as `backup:Target` |
| `backup:Run` | `drone`, `target`, `at`, `full`, `set`, `setStartedAt`, `tenants` (per tenant whose state advanced: `tenant`, `name`, `shippedSeq`, `completeSeq`, `shippedAt`, `redacted`, `purged`, `headSeq`, `headAt`), `events` (`kind`, `at`, `detail`), `alerts` (`id`, `level`, `since`, `detail`), `hints` | the shipper drone, in the operator tenant |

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
- `policy` is JSON with known keys within the limits, at most five targets per tenant. For a
  tenant target the limits are `flush.max_bytes` 1 MiB to 64 MiB, `flush.max_age` 10 s to 1 h,
  `lock.days` 7 to 400, `lock.require` not `false`, `set.max_age` at least 1 d or unset, and at
  most one new set a day.

**Safe defaults.** The form of the frame sends an unticked checkbox of a new object as `false`, so
both switches of a target are written so that `false` or a missing value is the safe default:

- `plaintext`: `true` writes the sets unencrypted; missing or `false` encrypts them for the
  holders. In the shipper's configuration file this is `encrypt = !plaintext`.
- `virtualHost`: `true` puts the bucket into the host name; missing or `false` keeps it in the
  path (`path_style = true` in the configuration file).

The page "Backup" marks unencrypted targets and targets with the bucket in the host name. The
form of kernel 0.12.8 labels fields with the attribute names; `en.ftl` carries field labels
(`backup-Target--field-…`) for when the frame reads them.

**Where objects lie.** Every right of the module acts at its room `backup`. Create targets and
holders there (the room of "New…"); a target in another room is not read by the drone. The drone
creates its records there as well.

`backup:Run` is for display only. The drone keeps the state it works from in its volume and in the
target, never in objects: a restore of the operator tenant would otherwise turn it back.

**Full records and retention.** A record names only the tenants whose state advanced. At least every
24 hours the drone writes a full record (`full: true`) that names every tenant of its scope for
the target, so that a reader needs nothing older than the newest full record of each drone and
target. The drone writes a record at most every `run_interval` (5 minutes by default, 10 s to
1 d) and deletes its own records after its retention time (`run_retention`, 30 days by default,
2 d to 3650 d), never the newest full one of a target nor any after it; the records of a target
that no longer exists go after twice the retention time.

**How the drone takes the objects.** With the module installed, the shipper drone of the
operator tenant takes its instance targets from the `backup:Target` objects (read every minute)
and ignores the instance and tenant targets of its settings, with a hint; replicas of the
settings stay. While no target object is readable (none yet, or the drone lacks `backup:drone`),
the settings' targets keep running and `backup.config_invalid` says why. The credentials stay in
the drone's secret `s3-credentials` under the target's name: renaming a target makes it a new
target, which needs an entry under the new name and begins a new set. The drone's checks above
fail only the object concerned (`backup.config_invalid` for its target).

**Tenant targets.** A tenant that keeps a backup of its own has the module installed and active;
its administrator (`backup:admin`) creates a `backup:Target` with `scope = "tenant"` and its
holders in the tenant's room `backup`. The drone needs no right in the tenant: it finds the
objects in the tenant's change stream, which it reads for the backup anyway, and acts on them
once it has read the stream to its end. The target is named `<tenant id>/<name>` and written
below the fixed prefix `<tenant id>/<name>/`. It runs only after the operator has put an entry
under that name into `s3-credentials` with the same `endpoint` and `bucket` (and allowed the host
on the way out); until then it waits for the operator, a hint and not an alert. A holder linked
later is added to the running set; a deleted target gets a last head state and is not written to
any more. In this version the records of runs and the tasks lie in the operator tenant only: **the
tenant's administrator sees nothing of the backup in the tenant**.

## Profiles

All rights act at the module's room `backup`.

| Profile | For | Rights |
|---|---|---|
| `backup:admin` | the tenant administrator (in the operator tenant: the operator) | read, create, change, delete `backup:Target` and `backup:Holder`; read and delete `tasks:Task` |
| `backup:instanceAdmin` | the operator, in the operator tenant | `backup:admin`, and read `backup:Run` (the page "Backup") |
| `backup:owner` | the responsible role ("backup owner") | read targets, holders and records; read and write `tasks:Task` |
| `backup:drone` | the shipper drone's account, in the operator tenant only, beside `base:backupReader` | read `backup:Target` and `backup:Holder`; read, create and delete `backup:Run` (the retention lists them); read, create, write, delete `tasks:Task` |

Detaching a part type needs `delete` on it, so the drone holds `delete` on `tasks:Task`. Profiles
carry no conditions: the drone could delete any task in the room `backup`, not only those it
attached. Deleting an object needs `delete` on every type it carries, so `backup:admin` holds
`delete` on `tasks:Task`: a target with an attached task can still be deleted, and the task goes
with it.

The drone ends a task by detaching it when the cause is gone; with `tasks` 0.7 and later nobody
closes a task that has a role, and the owner works on it (notes, status in progress) until then.

The kernel does not assign the profiles of a drone: the operator assigns `base:backupReader` and
`backup:drone` to the drone account of the deployment, at the root of the operator tenant.

## Tasks for the backup owner

Failures the drone can retry stay with the drone. When a person must act (a target is not ready,
a target stays unreachable after the retries, a new set has no holder), the drone attaches the
part type `tasks:Task` to the `backup:Target` with `role: "backup:owner"`, `status: "open"` and the
message in `subject`, and detaches it once the cause is gone. Whoever holds `backup:owner` finds it
in the views of the module `tasks`.

`tasks` 0.6 has no attribute `role` (`attribute.unknown`), and `tasks` 0.7 and later reserve the
role for the module's own carrier (`tasks.role_reserved`). The
drone then attaches the task without a role while it runs and logs this once; such a task is
found in the target's room, not by the role, and a person may close it: it then stays closed
until the cause changes (another message). Unreachable after the retries means: no write to the
target succeeded for `alerts.warn`, counted from the drone's start.

The drone sets no `origin`. It knows its own tasks by the role `backup:owner`, and without a role
by the targets it attached a task to itself (kept in its state, so a restart keeps them); a task
someone else attached to a target is neither changed nor detached (the part type can be attached
only once, so the drone's message waits until that task is gone). The drone never closes a task.
Where `tasks` reserves the part on a target to the module's bearer (`tasks.part_reserved`, from
`tasks` 0.7 on; a drone counts as the bearer only where the kernel registers its account with the
module, which no release up to 0.13.0-alpha.4 does), the drone attaches no task, logs it once and tries again
after an hour; the cause stays visible in the records of runs. Tasks are attached to targets in
the operator tenant only. Before detaching, the drone ends the
links at the task's ends (and any end the kernel names in its refusal).

## The page "Backup"

An administration page (level `moduleadmin`), listed for whoever may read `backup:Run`, which in
practice is the operator tenant. It shows, per drone and target:

- the newest record of a run and its age (a drone that stands still shows here), the current set
  and when it started, open alerts, hints and events of the set;
- per tenant the state from the newest record that names the tenant, compared with the tenant's
  highest transaction number: the backlog is an estimate, "at least" the age of the newest change
  and at most that of the change at the state. With numbers from the kernel, records written in
  the operator tenant after the state are not counted as backlog; other transactions of the
  backup itself (tasks attached or detached, old records deleted) may be, so the count there is
  "up to";
- the counts of redacted and purged entries of the current set.

The page reads the full records, then every record from the oldest of the newest full records
per drone and target on. While the drones write no full records it reads the newest 2000 and says
that quiet tenants may be missing. Safety limits (5000 full records, 20000 records) are shown on
the page when reached.

Below, the targets and holders of the tenant, each linked to its object, where the frame's form
edits it, and a button to delete it, shown only where a dry run of the deletion passes. Where the
kernel refuses it because others refer to the object (`object.referenced`, a kernel that protects
references), the page names them instead, a holder's targets for example. New targets and holders
are created with "New…" in the frame's header. The page reads only through the public API and writes nothing but these
deletions.

The highest transaction numbers come from `GET /v1/backup/tenants`, which kernel 0.12.8 answers
only to backup readers. The kernel is to let operators of the operator tenant read it; until then
the page uses the numbers the drone reported at the start of its run (`headSeq`, `headAt`) and
says so.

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
