# Test bench against the kernel

The bench runs the shipper against a real kernel: two drones ship two tenants to MinIO with
Object Lock, `fetch` brings the sets back into the exchange format, and the kernel's own
`i3cm-server restore` restores them into a second instance, where they are compared with the
source over the API, version by version, with the hashes of every content and text.

It needs a Docker host with network access (images, the kernel's source and its module
packages), Rust (unless `SHIPPER` names a built binary), git and Python 3 (standard library
only). Nothing is installed on the host. Run it on a host you do not share with untrusted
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
A run takes a few minutes after that and ends with a line `N passed, M failed`; the exit code
is 0 only when every check passed.

| Variable | Default | Meaning |
|---|---|---|
| `SHIPPER` | (built) | a shipper binary built elsewhere; then `run.sh` builds nothing |
| `KERNEL_REF` | `v0.12.8` | kernel tag to build (a tag: the image is kept by its name) |
| `KERNEL_REPO` | `https://github.com/i3cm-org/i3cm-base` | where to clone it from |
| `KERNEL_IMAGE` | (built) | use this image instead, e.g. `ghcr.io/i3cm-org/i3cm-kernel:v0.12.8` |
| `PG_IMAGE` | PostgreSQL 16.16, pinned by digest | database |
| `MINIO_IMAGE` | MinIO RELEASE.2026-12-14, pinned by digest | S3 target with Object Lock |
| `BENCH_TEXT_TYPE` | `dms:txt` | the text type written on documents (the run stops if it does not work) |
| `BENCH_KEEP` | unset | `1` keeps containers, volumes and the work directory |
| `BENCH_WORK` | `$TMPDIR` | parent of the work directory (keys, state, exports) |

Every container, volume and network of a run carries the label `i3cm.bench=bkbench-<random>`
and has that prefix in its name; the run removes exactly those at its end, also after a
failure, Ctrl-C, SIGTERM or SIGHUP. Nothing else on the host is touched. To remove the
leftovers of a run killed with SIGKILL:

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
   that writes it last, so the export may also hold where it was before); `restore --tenant beta` under its id; two phases
   under a new name: `fetch --phase rows`, `restore --phase rows` (content answers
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
