# Changelog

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
