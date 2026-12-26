# Running the shipper as a drone

Under `i3cm-start` the shipper runs as a drone: a container of its own with an account of its
own in the operator tenant, started and kept by `i3cm-start`. This page lists what the operator
sets up and what the drone expects in its container. The configuration itself is in
[configuration.md](configuration.md).

## The image and the kind of drone

| | |
|---|---|
| Image | `i3cm-shipper`, built from [`shipper/Dockerfile`](../../shipper/Dockerfile): one static program at `/i3cm/i3cm-drone`, the CA roots, nothing else (no shell) |
| User, file system | UID 10001, read-only root file system; the program writes only below `/data` and nothing to `/tmp` |
| Command | fixed by the deployment: `/i3cm/i3cm-drone --server http://kern:8480 --token-file /run/secrets/token`. Without a command the program runs `run`; without `--config` it runs as a drone. Plain `http://` is taken only for the relay `kern` (or the loopback); any other kernel address must be `https://` |
| End | the program is PID 1: `SIGTERM` (or `SIGINT`) ends it after the step in progress, with exit 0; the targets are let go. A step still running 20 s after the signal (`--stop-grace`, `I3CM_SHIPPER_STOP_GRACE`) is cut off where it waits, with a warning in the log, and the program ends with exit 0 all the same, within the 30 s the deployment waits before it kills the container. Cutting off is safe: the state is left as after a crash, and it is made to survive crashes. Entries collected but not yet written are read again from the kernel at the next start |
| Manifest of the kind | [`shipper/drone-manifest.json`](../../shipper/drone-manifest.json) |

The manifest asks for:

| Field | Value | Why |
|---|---|---|
| `size` | `M` | rows are collected in memory up to `buffer_budget` (128 MiB by default) |
| `data`, `dataMb` | `required`, 512 | state and data keys; no contents |
| `secrets` | `s3-credentials`, `ca-bundle`, `webhook` | see [configuration.md](configuration.md#secrets) |
| `egressDynamic` | port 443, at most 8 names | the hosts of the targets and of the webhook |
| `profiles` | `base:backupReader`, `backup:drone` | reading the backup routes; the drone's own objects of the module `backup` |

## Setting up a drone

1. **Deployment.** Create the deployment of the kind `shipper` in the operator tenant and approve
   it; nothing starts before.
2. **Rights and scope.** Give the drone account the profile `base:backupReader` (a person with the
   operator right does this) and set its scope (`base:BackupScope`: some tenants or all). Without
   a scope the drone sees no tenant. With the module `backup`, also give it `backup:drone` at the
   root of the operator tenant: it reads the targets and holders there, writes and deletes its
   records of runs, and attaches tasks.
3. **Configuration.** Attach `base:DroneConfig` to the drone account and write the settings
   ([configuration.md](configuration.md#as-a-drone)). With the module `backup`, create the targets
   and holders as objects instead ([targets from the module](configuration.md#targets-from-the-module-backup));
   the instance targets of the settings are then ignored. `run_interval` and `run_retention` in
   the settings set how often the drone writes records of runs and how long it keeps them. Name the host of every target and of the
   webhook as an egress name of the deployment, and approve the names. The drone sees only the
   names asked for (`egressHosts`, when the kernel gives them), not whether they were approved:
   a host that is not asked for gives a warning in the log and in `status`, the target still
   runs; a name that is asked for but not approved shows only when its requests fail
   (`backup.ship_error`).
4. **Secrets.** Store `s3-credentials` (keys that may add objects and extend retention, never
   delete), `ca-bundle` (empty if the targets have certificates of a public CA) and `webhook`
   (empty if none, or if the address in the settings carries no token). The drone takes a file
   that is empty or holds only white space (a line end) as empty; whether `i3cm-start secret`
   takes such a value is up to `i3cm-start`.
5. **Buckets.** Create each bucket with Object Lock and prove the lock from an administrator's
   host, with the administrator's keys: `init-bucket` and `probe-lock` with a configuration file
   (by hand).
6. **Signing key.** At the first start the drone creates its signing key in `/data/signing.key`
   and logs its public part (`signing key created`, `public_key=…`); `status` shows it too. Put
   it into `trusted_heads_keys` of the hosts that run `watch`, `replicate` and `fetch`.

The drone reads its configuration every minute; a target whose keys are missing or do not match
raises `backup.target_not_ready` and the others run. A configuration that is refused keeps the
one in effect and raises `backup.config_invalid`. A configuration that passes every check but
cannot be built (a target whose lock another process holds, a key directory that cannot be read)
is not tried again at every reading: only when the settings or the secrets change, otherwise
after 5 minutes, then 10, 20, 40 and at most every 60 minutes. The alert stays meanwhile and
names the time of the next try.

## Pausing the backup

`paused: true` in the drone's `base:DroneConfig` (kernel 0.13 and later) makes the drone rest within
a minute, once the round under way has ended: it reads no changes, writes nothing to any target
(no segments, contents or head states) and renews no retention. That holds for every target of the
drone, those of tenants as well. So that nobody forgets it, the alarm `backup.paused` stays open
meanwhile, in `status` and the webhook, and with the module `backup` in the records of runs and as a
task on every target of the operator tenant (where `tasks` lets the drone attach one, see
[configuration.md](configuration.md#targets-from-the-module-backup)). An independent `watch` raises `backup.target_dead`
after its time, as for a drone that is gone.

With `paused: false` the drone goes on where it stopped; nothing is lost as long as the kernel keeps
it. Changed settings, targets and secrets take effect then as well, and new or deleted targets of
tenants are found then. A tenant with targets of its own gets no task: tell its administrator. Do not
leave a drone paused for long: the locks of the records are not renewed and run out, the first of
them after about a quarter of `lock.days` at the earliest.

## The token

The token of the drone account lies in `/run/secrets/token`, written by `i3cm-start`.

- The drone reads the file again every 60 s and at once after a `401`.
- A missing, unreadable or empty file changes nothing while the drone holds a token (a
  replacement in progress); before the first token the drone waits and asks the kernel nothing.
- A new token is confirmed with `GET /v1/drones/me` before the previous one is let go. If the
  kernel refuses it (for example half a token, read while the file was written), the drone goes
  back to the previous token and does not take the refused one again until the file holds
  another.
- **Exit 4:** the kernel refused the token (`auth.invalid_token`, `auth.revoked_token`,
  `auth.expired_token`), there was no previous token to go back to, and no new token came within
  120 s (the file is read after 1, 2, 4 and 8 s, then every 15 s). What was written before is
  kept. `auth.invalid_token` always waits for the 120 s, also outside a change of tokens (where
  the contract of `i3cm-start` would end at once with exit 3); for the controller both mean the
  same: no restart until a new token file. The wait also starts when the first token after a
  start is a half-written one (there is no previous token to go back to); a complete token
  written within the 120 s is taken.
- **Exit 3:** the kernel refused the account itself (another `auth.*` id, for example
  `auth.account_inactive`); no new token helps, the drone ends at once.

## Memory

A drone of size `M` has 256 MiB. Collected entries of all targets together stay below
`buffer_budget` (128 MiB by default; above it the largest chains are written at once). One line
of an answer of the kernel is at most half of `buffer_budget` and never more than 16 MiB in the
drone: while it is parsed it lies in memory a few times over (bytes, text, parsed value), so
128 MiB of entries plus about 4 × 16 MiB for one line stay within the limit. Contents are not
held as lines; they are fetched by link, at most `downloads` × `part_size` at a time.

## The volume

| Path in `/data` | Content | If lost |
|---|---|---|
| `state/` | positions per target and tenant, pending contents, alerts, `drone.json` (for `status`) | rebuilt from the target |
| `keys/<h>/<set>.key` | data key of the running set per target | back with `set-key` and a holder's key, or a new set |
| `signing.key` | the drone's signing key | a new key is created; its public part must go to `trusted_heads_keys` again |

The data key of the running set lies unwrapped on this volume. `i3cm-start backup` does not save
the volumes of deployments.

## Status

`docker exec` (or `podman exec`) into the container and run `/i3cm/i3cm-drone status`: without
`--config` it reads `/data` and prints the drone's name, its public signing key, the targets in
effect, the targets that are not ready with the reason, warnings about the way out, the drone's
own alerts, and per target the state as by hand.

## Trust of certificates

The targets and the webhook trust the same roots: those of the system in the image
(`/etc/ssl/certs/ca-certificates.crt`, named by `SSL_CERT_FILE`) and, beside them, the
certificates of the secret `ca-bundle`. Redirects of the webhook are not followed.

## Trust

Whoever holds the operator right can give a drone the profile `base:backupReader` and so,
indirectly, read every tenant's data. Treat the drone account like an operator account. The
drone needs no database credentials and never writes to the kernel's tables.

## Running without `i3cm-start`

The same program runs by hand: `run --config F --server U --token-file T`, with the targets'
keys in files ([configuration.md](configuration.md#by-hand)). The token file follows the same
rules, including exit 4 and exit 3.
