# Test bench against the kernel

The bench runs the shipper against a real kernel: two drones ship two tenants to MinIO with
Object Lock, `fetch` brings the sets back into the exchange format, and the kernel's own
`i3cm-server restore` restores them into a second instance, where they are compared with the
source over the API, version by version, with the hashes of every content and text.

It needs a Docker host with network access (images, the kernel's source and its module
packages), Rust (unless `SHIPPER` names a built binary), git, OpenSSL (the CA of a run) and
Python 3 (standard library only). Nothing is installed on the host. Run it on a host you do not share with untrusted
users: the secrets of a run are random and live only as long as the run, but the containers
see them while it lasts (PostgreSQL and the kernel's database address from files in a volume of
the run; MinIO and the kernel's operator secret from env files of mode 0600 in the work
directory).

## Running it

```sh
sh shipper/bench/run.sh
```

`run.sh` builds the shipper (`cargo build --release`), makes sure the kernel image is there
(`kernel-image.sh`) and starts `bench.py`. The first run builds the kernel image from the tag
`v0.12.8` of the kernel repository; later runs reuse it (image `i3cm-shipper-bench/kernel:<tag>`).
A run takes about 7 minutes after that (the first one also builds the drone image, a few
minutes more) and ends with a line `N passed, M failed`; the exit code is 0 only when every
check passed. It needs about 2 GiB of disk beside the images while it runs, most of it for the
large content (the source's files, MinIO, the export, the restore target); `BENCH_LARGE=0`
leaves that out.

| Variable | Default | Meaning |
|---|---|---|
| `SHIPPER` | (built) | a shipper binary built elsewhere; then `run.sh` builds nothing |
| `KERNEL_REF` | `v0.12.8` | kernel tag to build (a tag: the image is kept by its name) |
| `KERNEL_REPO` | `https://github.com/i3cm-org/i3cm-base` | where to clone it from |
| `KERNEL_IMAGE` | (built) | use this image instead, e.g. `ghcr.io/i3cm-org/i3cm-kernel:v0.12.8` |
| `PG_IMAGE` | PostgreSQL 16.16, pinned by digest | database |
| `MINIO_IMAGE` | MinIO RELEASE.2026-12-14, pinned by digest | S3 target with Object Lock |
| `BENCH_TEXT_TYPE` | `dms:txt` | the text type written on documents (the run stops if it does not work) |
| `BENCH_LARGE` | `1` | `0` leaves out the case with one large content |
| `BENCH_LARGE_MIB` | `256` | size of that content |
| `BENCH_RSS_MAX_MIB` | `256` | the most resident memory the shipper (drone and `fetch`) may reach in that case |
| `BENCH_TX_FILES` | `6000` | documents of the case with an explicit transaction; `0` leaves it out |
| `BENCH_DRONE` | `1` | `0` leaves out the case with the drone image |
| `BENCH_MODULE` | `1` | `0` leaves out the case with the module `backup` (needs node 22.18 or later for `module/check.sh`) |
| `BENCH_DRONE_IMAGE` | (built) | the drone image to run; otherwise `shipper/Dockerfile` is built as `i3cm-shipper-bench/drone:local` (cached by Docker, kept like the kernel image) |
| `BENCH_UPGRADE_FROM` | unset | an earlier kernel image, e.g. `ghcr.io/i3cm-org/i3cm-kernel:v0.12.10`: runs the case with an upgrade within a set (needs a kernel from 0.13.0-alpha.2 under test) |
| `BENCH_SWEEP_HOURS` | `6` | at its start a run removes what runs of this bench that began longer ago left behind (killed with SIGKILL, host gone down); `0` removes nothing |
| `BENCH_KEEP` | unset | `1` keeps containers, volumes and the work directory |
| `BENCH_WORK` | `$TMPDIR` | parent of the work directory (keys, state, exports) |

Every container, volume and network of a run carries the label
`i3cm.bench=bkbench-<start time>-<random>` and has that prefix in its name; the run removes
exactly those at its end, also after a failure, Ctrl-C, SIGTERM, SIGHUP or a dropped terminal
(every docker command is bounded in time), and a later run removes those of runs that began more
than `BENCH_SWEEP_HOURS` ago. Nothing else on the host is touched. To remove the leftovers of a
run killed with SIGKILL at once:

```sh
docker ps -aq --filter label=i3cm.bench=<prefix> | xargs -r docker rm -f -v
docker volume ls -q --filter label=i3cm.bench=<prefix> | xargs -r docker volume rm
docker network ls -q --filter label=i3cm.bench=<prefix> | xargs -r docker network rm
```

## Set-up

- One network; PostgreSQL with two databases (source, restore target); MinIO; two kernel
  servers from the same image, started as in production (read-only root file system, no
  capabilities, uid 10001, volumes for modules and data), each published on a random port of
  `127.0.0.1`.
- On the source: an operator tenant, the tenants `acme` and `beta` (`init-tenant`), tokens from
  `create-token`; two drone accounts in the operator tenant with `base:backupReader`; scopes
  through `/v1/operator/backup-scopes`: drone `bench-a` with `allTenants`, drone `bench-b` with
  `acme` and `beta`.
- The shippers run on the host in manual mode (`run --config F --token-file T`), `bench-a` to an
  encrypted target with one holder, `bench-b` to a plain one, each its own bucket.
- Restores run the kernel image's `restore` against the second instance, from a copy of the
  fetched directory in a volume.
- A second MinIO behind TLS on port 443, with a certificate of a CA made for the run (OpenSSL,
  valid two days, removed with the work directory), known in the network as `s3.bench.test`.

## Cases

1. **Seed:** documents with contents in both tenants over many transactions: replaced contents,
   one content shared by both tenants, a 6 MiB content (written as a record in parts), a deleted
   object, a frozen one, texts.
2. **Two drones ship:** both catch up (`shipped_seq` and `complete_seq` reach the kernel's `seq`
   per tenant, nothing pending), head states advance; the scope decides which tenants each
   reads. One drone stands while the other ships more; after its restart both targets reach the
   kernel's `seq` per tenant. A token the kernel refuses ends the shipper with exit code 4.
3. **Fetch and restore:** `fetch` of every tenant, `verify-export --complete`; the export reaches the
   seq both drones shipped, and the kernel wrote nothing after it but its own background
   transactions; the rows under `changes/` equal the kernel's `changes` route byte for byte,
   and every row `state` of the route lies in the export (such a row moves to the transaction
   that writes it last, so the export may also hold where it was before), and every row
   `state` of the export is one of the route's; the operator tenant is restored first, as for a
   whole instance: into an instance without one it comes back as the operator tenant, under its
   id, with its drone accounts; `restore --tenant beta` under its id; two phases under a new
   name: `fetch --phase rows`, `restore --phase rows` (content answers
   `503 content.not_restored`), `fetch --phase contents`, `restore --phase contents` (found by
   origin), `--complete`, a further run refused. Meanwhile a third drone with `allTenants` runs
   on the restore target: it reads the restored tenant whole as a new chain and holds its
   `complete_seq` back while contents answer `content.not_restored`, without
   `backup.content_unavailable` or `backup.source_unreachable`, and is complete after the last
   contents run. Each restored tenant is compared with a snapshot of the source taken at the
   same state.
4. **Earlier states:** `fetch --until <seq>` and `fetch --until-time <time>`, restored under new
   names; equal to the snapshot at that state; the copy's tokens are revoked and counted.
5. **Redaction and purge:** one object redacted with a replaced content (`deleteBlob`), one
   redacted in an attribute only, one purged; the route carries the `redacted` lines (the one
   with a content with its link); a restore of the newest state carries the replacement in every
   version and lacks the purged object; a restore of the state before keeps the old values and
   the old content, and `fetch` lists exactly the three later transactions with a redaction or a purge in
   `shipper/later/`.
   The document type of the `dms` module keeps the hash of its content in an attribute of its
   own (`contentHash`); the redaction replaces it as well, or the old hash stays in every version.
6. **New set after a redaction:** raising `policy.set.generation` makes the drone build a new
   set; a fetch of it holds neither the old title nor the old content's hash, a fetch of the old
   set holds both, and `retire-set` of the old set is refused during its retention.
7. **Selecting tenants:** `fetch --tenant` by name and by id give the same rows; an unknown name
   is refused before anything is written. `restore --tenant <id>` selects by id; an unknown
   name (`restore.tenant_unknown`) and a name two tenants of `tenants.json` carry
   (`restore.tenant_ambiguous`, from a list edited by hand: the kernel keeps names unique) are
   refused with exit 2 and write nothing. Two tenants of one name in a set's list are covered by
   the flow tests only.
8. **Never over an existing tenant:** `--as acme=<an existing name>` beside `--tenant beta`
   refuses acme (`restore.tenant_exists`) and restores beta, the report names both, exit 1
   (or 3, planned for a later kernel); the
   existing tenant is unchanged. The same without `--as` where the id exists, and where only the
   name exists; after `purge-tenant` of the other tenant the same call succeeds.
9. **Phase contents by origin:** `restore --phase rows --as acme=acme-b` while `acme` exists;
   the report names the export id, and the tenant list says `contentsPending: true`.
   `--phase contents --tenant acme` narrows to `acme-b`; a
   tenant of no origin here is an error. A directory fetched again (another export id) is refused
   without `--export-id` (`restore.not_pending`) and taken with it; `acme-b` then equals the
   source, and `acme` of the instance is untouched.
10. **Damaged directory:** one blob with other bytes, one missing. `--phase rows`, then
    `--phase contents` loads everything else and names both without stopping; both answer `503
    content.not_restored`; once the directory is set right a further run loads them. Counter-check
    on a second copy: `--complete` before setting it right ends with exit 8, `lost` is the number
    of versions that hold the two contents (the kernel counts per version), in the report and for
    the tenant, the report file names the lost contents with their hashes, stdout names the objects without hashes, and both answer
    `404 content.lost`.
11. **Waived content:** a drone whose contents go only in a window hours away ships the rows of
    a new object, which is purged before its content goes: the set waives it. `fetch --until`
    the state before the purge marks it `waived`; `verify-export --complete` takes it; `restore`
    (phase all) ends with exit 8 and `lost` 1, the content answers `404 content.lost`, the other
    contents are there and no marker stays. A drone on the restore target raises
    `backup.content_unavailable` for that object; after `purge/object` there the alert ends and
    the chain is complete.
12. **TLS:** a drone ships to MinIO behind TLS (`ca_file` with the run's CA) and `fetch` reads
    it back; `init-bucket`, `probe-lock` and `watch` work over TLS, and `watch` reaches a webhook
    over https with the same CA. Without `ca_file` the store's certificate is refused.
13. **The drone image** (`BENCH_DRONE`): the image runs as a container in drone mode with the
    fixed command (`--server http://kern:8480 --token-file /run/secrets/token`), read-only, user
    10001, its secrets as files (`token`, `secret.s3-credentials`, `secret.ca-bundle`,
    `secret.webhook`), its settings as `base:DroneConfig` with the text `base:settings` attached
    over the kernel's API. It ships to MinIO behind TLS by name on port 443. Then the kernel is
    paused while the drone asks it and `docker stop` comes: the round is cut off after the grace
    (20 s) and the drone ends with exit 0 before the 30 s after which the deployment would kill
    it. `fetch` reads its set back with the key it logged.
14. **The module `backup`** (`BENCH_MODULE`): `module/check.sh` packs the module (unsigned); a
    third kernel on its own database, with `I3CM_ALLOW_DEVELOPMENT` and
    `I3CM_ALLOW_UNSIGNED_PACKAGES`, installs it (`i3cm-server module install`), and the operator
    activates it. A `backup:Holder` and two `backup:Target` objects are created over the API, one
    without keys in `s3-credentials`; the settings hold a target of their own. The drone runs with the
    account the kernel made for the module's drone form (`backup:shipper`) and without `drone` in its
    settings, so its records name `backup-shipper`. The drone image
    (`run_interval` 10 s, `run_retention` 1 min with the test switch
    `I3CM_SHIPPER_SHORT_RETENTION=1`, which also makes a full record due every 30 s) takes its targets from the objects and ignores the
    settings' target with a hint, writes a full `backup:Run` with every tenant of its scope and
    further records on progress, and attaches `tasks:Task` to the target that is not ready
    (`tasks` 0.6: without a role). Where `tasks` 0.7 or later refuses it (`tasks.part_reserved`), the
    run checks that the drone's account is indeed not registered with the module, that the drone
    says so and that the alert stands in the records of runs; the operator then attaches a task and
    takes it off again, so that the refused deletion of a target with a task is tried either way,
    and the checks of the drone's own task are left out. The page's list queries run against the kernel (`where=full =
    true`; `attr=at&from=…&desc=true` paged with `after`; `DELETE …?dry_run=true` by the operator
    and by `backup:owner`), and a detach of `tasks:Task` by `backup:owner` (no `delete`) is tried
    as a dry run. Keys for the second target end its task; records older than the retention go,
    a full one stays. The rows of a deletion are checked (only `object_change`, `object_state` and,
    from kernel 0.13.0-alpha.2 on, the type table `t_backup_run`), and over three
    passes of the retention no record that is not full is written without another transaction.

    Then a **tenant target**: the module is activated in `acme`, whose admin (with
    `backup:admin`) creates a `backup:Target` with `scope = "tenant"` and a holder over the API.
    Without an entry in `s3-credentials` it waits for the operator (a hint, no alert); with the
    entry (endpoint and bucket) the drone ships `acme` to the fixed prefix `<acme id>/tt/`, from
    where it is fetched and restored as `acme-tt` and compared. A bucket changed by the tenant's
    admin gives `backup.target_not_ready`; changed back, the target runs again. With `paused` in the
    drone's `base:DroneConfig` (left out on kernels before 0.13) the alarm `backup.paused` and a
    task on `mods` (unless refused as above) appear and nothing is written to the target; taken back, both end and it is
    written again. Deleted, it gets a
    last head state and nothing is written after it.
15. **An explicit transaction** (`BENCH_TX_FILES`; left out on kernels before 0.13): a transaction
    writes 6000 documents with contents and changes an existing object twice. While it is open, the
    change stream holds nothing of it, and a restore of that state equals the source and leaves no
    lock behind. Ended, all of it comes under the one `seq` of its end, is shipped and fetched
    within `BENCH_RSS_MAX_MIB` and restored with every content. One rolled back leaves nothing.
16. **Clones** (left out on kernels without the feature `clone`): a document is cloned, the clone
    cloned again, and the source redacted with a replaced content, once after the drone shipped it
    and once before. The clones share the content by its hash: they keep it in the set, in the
    export and after the restore, and still name their sources.
17. **An upgrade within a set** (`BENCH_UPGRADE_FROM`): under the earlier kernel two groups are
    created and deleted, and a drone ships the tenant. The same database then runs under the
    kernel under test, the name of one group is given to a new one, and the drone goes on with the
    same set, which still holds the rows of the deleted groups without their deletion mark. The
    set restores; the name in use is taken there and the other one is free.
18. **A large content** (`BENCH_LARGE`): one content of 256 MiB (an upload session in parts) is
    shipped, fetched and restored with its hash; the peak resident memory of the drone and of
    `fetch` stays within `BENCH_RSS_MAX_MIB`.

Not covered here: the audit lines of a restore (the kernel has no route to read them), the
answer `object.not_found` for an account without read right on a lost content, and a crash of
`restore --phase all` between rows and contents.
