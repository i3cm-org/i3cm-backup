#!/bin/sh
# Checks the module package against the kernel it needs (minKernel), as the kernel would load it:
# the declaration tests and the page logic (node --test), typecat check (types, profiles, pages,
# texts, icons, browser code), pack (unsigned), and `i3cm-server module check` in the kernel's
# image (or with a server built from the kernel tag). Needs git, node 22, and docker or podman
# with access to the image, else cargo.
# The kernel checkout, the package of `tasks` and the results go to .kernel/, .deps/ and .out/.
set -eu
cd "$(dirname "$0")"
KERNEL_REF=v0.12.8
KERNEL_IMAGE=ghcr.io/i3cm-org/i3cm-kernel:$KERNEL_REF
# the version of tasks the kernel bundles (deploy/modules.lock.json of the kernel tag)
TASKS=tasks-0.6.0.tar.gz
TASKS_URL=https://github.com/i3cm-org/i3cm-tasks/releases/download/v0.6.0/$TASKS
TASKS_SHA256=9393101a23df2b95eb90a51e6f1a50397e0e4abe7f3994b88d5f6eeeaf24a44d
VERSION=$(sed -n 's/.*version: "\([^"]*\)".*/\1/p' i3cm/module.ts | head -1)
K=.kernel

# the tests import TypeScript directly: node strips types without a flag from 22.18 on
node -e 'const [a, b] = process.versions.node.split(".").map(Number); process.exit(a > 22 || (a === 22 && b >= 18) ? 0 : 1)' ||
  { echo "check: node 22.18 or later is needed, found $(node --version)" >&2; exit 1; }

if [ ! -d "$K/.git" ] || [ "$(git -C "$K" describe --tags --exact-match 2>/dev/null)" != "$KERNEL_REF" ]; then
  rm -rf "$K"
  git -c advice.detachedHead=false clone -q --depth 1 -b "$KERNEL_REF" https://github.com/i3cm-org/i3cm-base "$K"
fi
[ -d "$K/tools/typecat/node_modules" ] || (cd "$K/tools/typecat" && npm ci --no-audit --no-fund --silent)
grep -q "\"name\": \"tasks\", \"version\": \"0.6.0\"" "$K/deploy/modules.lock.json" || { echo "check: $KERNEL_REF bundles another tasks; update TASKS" >&2; exit 1; }

mkdir -p .deps .out
if ! echo "$TASKS_SHA256  .deps/$TASKS" | sha256sum -c --status 2>/dev/null; then
  curl -fsSL -o ".deps/$TASKS" "$TASKS_URL"
  echo "$TASKS_SHA256  .deps/$TASKS" | sha256sum -c --quiet
fi

echo "== node --test"
node --test test/*.test.mjs

echo "== typecat check against $KERNEL_REF"
rc=0
node "$K/tools/typecat/typecat.mjs" check "$K/types" --module . --module ".deps/$TASKS" --server none > .out/typecat.json || rc=$?
node -e '
const r = JSON.parse(require("fs").readFileSync(process.argv[1], "utf8"));

for (const i of r.issues) console.log(`${i.severity}: ${i.error_id}: ${i.description}${i.params ? " " + JSON.stringify(i.params) : ""}`);
console.log(`${r.issues.length} issue(s)`);
const bad = r.issues.filter((i) => i.severity === "error");
process.exit(bad.length ? 1 : 0);
' .out/typecat.json
[ "$rc" -eq 0 ] || { echo "typecat check exited with $rc" >&2; exit 1; }

echo "== pack (unsigned) $VERSION"
rm -rf .out/dist
env -u I3CM_SIGNING_KEY node "$K/tools/typecat/pack.mjs" "$K/types" . --version "$VERSION" --out .out/dist --module ".deps/$TASKS"
ls -l .out/dist
tar -tzf ".out/dist/backup-$VERSION.tar.gz" | sort

# `i3cm-server module check`: with I3CM_SERVER (a server binary of the kernel tag), else in the
# kernel's image when it can be pulled, else with a server built from the kernel checkout.
chmod -R a+rX .out/dist .deps
if command -v podman >/dev/null 2>&1; then run=podman; elif command -v docker >/dev/null 2>&1; then run=docker; else run=; fi
rc=0
if [ -z "${I3CM_SERVER:-}" ] && [ -n "$run" ] && $run pull -q "$KERNEL_IMAGE" >/dev/null 2>&1; then
  echo "== module check in $KERNEL_IMAGE"
  $run run --rm --network none -v "$PWD/.out/dist:/check:ro" -v "$PWD/.deps:/deps:ro" "$KERNEL_IMAGE" \
    module check "/check/backup-$VERSION.tar.gz" "/deps/$TASKS" > .out/module-check.json || rc=$?
else
  server=${I3CM_SERVER:-}
  if [ -z "$server" ]; then
    echo "== building i3cm-server $KERNEL_REF (the image could not be pulled)"
    (cd "$K" && cargo build -q --locked --release -p i3cm-server)
    server=$K/target/release/i3cm-server
  fi
  echo "== module check with $server"
  node "$K/tools/typecat/typecat.mjs" types "$K/types" --out .out/kernel-catalog.json
  "$server" --catalog .out/kernel-catalog.json module check --no-bundled \
    ".out/dist/backup-$VERSION.tar.gz" ".deps/$TASKS" > .out/module-check.json || rc=$?
fi
cat .out/module-check.json
[ "$rc" -eq 0 ] || { echo "module check failed" >&2; exit 1; }
echo "== all checks passed"
