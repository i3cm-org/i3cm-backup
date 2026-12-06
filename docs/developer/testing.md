# Testing

## Unit and flow tests

```sh
cd shipper && cargo test     # unit tests and tests/flow.rs (end to end against an in-memory store)
cd abnahme && cargo test     # comparison, tenant filter, SQL forms, purge rules
```

They need no database, store or network. The flow tests run the shipper against an in-memory
object store and a directory or mock source: sets, holders, new set, retire, replicas by pull and
push, gaps, forks, tampering, `fetch` with tenant filter.

## Integration test of the shipper (`shipper/it/run.sh`)

Starts two MinIO stores with Object Lock and PostgreSQL 17 with Docker Compose (or rootless Podman:
`COMPOSE="podman compose"`), then runs the release binary: keys and holders, shipping, a lost
state rebuilt from the target, `fetch` compared with the journal, a replica by pull and one by
push, new set and retire (refused while locked), a tenant target, and tampering found by `fetch`.

```sh
export I3CM_IT_DIR=/path/to/workdir          # holds compose.yaml and bin/i3cm-shipper
sh shipper/it/run.sh                          # ALL OK at the end, or the failing step
sh shipper/it/run.sh clean                    # removes containers and data
```

`PG_IMAGE` and `MINIO_IMAGE` override the images.

## Acceptance bench (`abnahme/`)

`i3cm-abnahme` proves the backup end to end against a stand-in of the kernel journal:

1. load a small business schema with parallel writers, while
2. a cut is taken during the load;
3. the export is restored into a second database by a reference restore that applies erasures,
   skips removed tenants and lists tokens to be issued anew;
4. the restored database is compared with the source table by table, at the cut;
5. the same path is run through the shipper: ship to MinIO, `fetch`, restore, compare.

It also covers a new set from a base, the tenant filter, a cut by time, and the modes of a full
journal (read only, discard with a gap and an automatic new set) and the off switch of the
stand-in. The table list comes from the database catalogue, so the same bench can later run
against the real kernel. Details and the recorded results: [abnahme/README.md](../../abnahme/README.md).

```sh
sh abnahme/it/run.sh                          # needs bin/i3cm-abnahme and bin/i3cm-shipper in I3CM_IT_DIR
```

> **For kernel 0.12 (planned):** the bench switches from the journal stand-in to the kernel: load
> through the kernel's API, backup through the drone, restore by the kernel's command, then the
> same table-by-table comparison.

## Continuous integration

**Planned:** every push runs format check, clippy and the unit and flow tests on the shared
workflows of the organisation; the integration tests run on a test host with Podman.
