#!/bin/sh
# Test bench of i3cm-shipper against the real kernel, on a Docker host. Builds the shipper
# (release), makes sure the kernel image is there (kernel-image.sh), then runs bench.py, which
# starts its containers, runs the cases and removes everything it started.
#
#   sh shipper/bench/run.sh          from the repository root (or any directory)
#
# Environment: SHIPPER (a prebuilt binary; then nothing is built), KERNEL_REF, KERNEL_REPO,
# KERNEL_IMAGE (kernel-image.sh), PG_IMAGE, MINIO_IMAGE, BENCH_LARGE=0 (leave out the large
# content), BENCH_DRONE=0 or BENCH_DRONE_IMAGE (the drone image case), BENCH_MODULE=0 (leave out
# the module case), BENCH_UPGRADE_FROM (an earlier kernel image: the upgrade case), BENCH_KEEP=1 (keep
# containers, volumes and the work directory), BENCH_WORK (parent of the work directory, default
# $TMPDIR); see README.md.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
crate=$(cd "$here/.." && pwd)
# SHIPPER: a shipper binary built elsewhere; otherwise it is built here
if [ -z "${SHIPPER:-}" ]; then
  cargo build --release --locked --manifest-path "$crate/Cargo.toml" --bin i3cm-shipper
  SHIPPER="$crate/target/release/i3cm-shipper"
fi
KERNEL_IMAGE=$(sh "$here/kernel-image.sh")
export SHIPPER KERNEL_IMAGE
exec python3 -I "$here/bench.py"
