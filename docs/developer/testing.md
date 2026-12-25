# Testing

## Unit and flow tests

```sh
cd shipper && cargo test
```

They need no database, store or kernel. The flow tests (`tests/`) run the shipper against the
in-memory kernel (`mock`) and an in-memory object store: sets, holders, new set, retire, snapshots,
replicas, gaps, rewound sources, forks, tampering, `fetch` with tenant filter and earlier states,
the drone's configuration and token, targets from the module and from tenants, records of runs and
tasks, TLS.

## Test bench against a real kernel (`shipper/bench/`)

```sh
sh shipper/bench/run.sh
KERNEL_IMAGE=ghcr.io/i3cm-org/i3cm-kernel:<tag> sh shipper/bench/run.sh
```

Ships tenants of a real kernel to MinIO with Object Lock, fetches the sets, restores them with the
kernel's own `restore` into a second instance and compares source and copy over the API, version by
version. It also covers earlier states, redaction and purge, damaged directories, TLS, the drone
image, the module `backup`, tenant targets and a large content; with a kernel from 0.13 on explicit
transactions, and with `BENCH_UPGRADE_FROM` a kernel upgrade within a set. Without variables it
builds and tests kernel 0.12.8. It needs a Docker host with network access, Rust, git, OpenSSL and
Python 3 (node 22.18 or later for the module), removes what it created, and ends with
`N passed, M failed`. Variables and cases: [shipper/bench/README.md](../../shipper/bench/README.md).

Run it for every kernel version you want to support, and after every change to the source, the
formats or `fetch`.

## Module check (`module/check.sh`)

Declaration tests, the logic of the page "Backup", the type check against the oldest supported
kernel, packing (unsigned) and the kernel's own `module check`.

## Continuous integration

On every push the workflow `image` builds the drone image and checks it (user, no shell, read-only
start, end on `SIGTERM`); the workflow `module` runs `module/check.sh` when the module or the drone
manifest changed. The Rust tests, clippy and the bench do **not** run there yet: run them before a
merge.

## Earlier benches

`abnahme/` and `shipper/it/` date from a stage at which a PostgreSQL stand-in played the kernel's
part. They use commands and interfaces the shipper no longer has, so they neither build nor run
against it; `shipper/bench/` has taken their place.
