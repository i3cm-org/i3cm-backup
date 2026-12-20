#!/bin/sh
# Builds the kernel image the bench runs against, from a tag of the kernel repository, unless an
# image of that tag is there already. Prints the image name.
#
#   KERNEL_REF    tag of the kernel to build (default v0.12.8)
#   KERNEL_REPO   repository to clone it from (default https://github.com/i3cm-org/i3cm-base)
#   KERNEL_IMAGE  use this image instead and build nothing (e.g. a published one)
set -eu
REF=${KERNEL_REF:-v0.12.8}
REPO=${KERNEL_REPO:-https://github.com/i3cm-org/i3cm-base}
if [ -n "${KERNEL_IMAGE:-}" ]; then
  docker image inspect "$KERNEL_IMAGE" >/dev/null 2>&1 || docker pull "$KERNEL_IMAGE" >&2
  echo "$KERNEL_IMAGE"
  exit 0
fi
IMAGE="i3cm-shipper-bench/kernel:$REF"
if docker image inspect "$IMAGE" >/dev/null 2>&1; then
  echo "$IMAGE"
  exit 0
fi
src=$(mktemp -d "${TMPDIR:-/tmp}/bench-kernel-XXXXXX")
trap 'rm -rf "$src"' EXIT
echo "building $IMAGE from $REPO $REF (once; later runs reuse the image)" >&2
git clone --quiet --depth 1 --branch "$REF" "$REPO" "$src/k" >&2
rev=$(git -C "$src/k" rev-parse --short=12 HEAD)
docker build --quiet -f "$src/k/deploy/Dockerfile" --build-arg "I3CM_REV=$rev" -t "$IMAGE" "$src/k" >&2
echo "$IMAGE"
