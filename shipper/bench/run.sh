#!/bin/sh
# Test bench of i3cm-shipper against the real kernel, on a Docker host. Builds the shipper
# (release), makes sure the kernel image is there (kernel-image.sh), then runs bench.py, which
# starts its containers, runs the cases and removes everything it started.
#
#   sh shipper/bench/run.sh          from the repository root (or any directory)
#
# Environment: KERNEL_REF, KERNEL_REPO, KERNEL_IMAGE (kernel-image.sh), PG_IMAGE, MINIO_IMAGE,
# BENCH_KEEP=1 (keep containers, volumes and the work directory), BENCH_WORK (parent of the work
# directory, default $TMPDIR).
set -eu
here=$(cd "$(dirname "$0")" && pwd)
crate=$(cd "$here/.." && pwd)
cargo build --release --locked --manifest-path "$crate/Cargo.toml" --bin i3cm-shipper
SHIPPER="$crate/target/release/i3cm-shipper"
KERNEL_IMAGE=$(sh "$here/kernel-image.sh")
export SHIPPER KERNEL_IMAGE
exec python3 -I "$here/bench.py"
