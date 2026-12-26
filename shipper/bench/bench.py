#!/usr/bin/env python3
"""Test bench of i3cm-shipper against the real kernel.

Starts PostgreSQL, MinIO and two kernel servers (a source and a restore target) as containers in
a network of their own, seeds two tenants, ships them with two drones (two shippers in manual
mode, each with its own target and scope), fetches the sets back and restores them with the
kernel's `i3cm-server restore`, then compares the restored tenants with the source over the API.

Python standard library only. Run it through run.sh, which builds the shipper and the kernel
image first. Everything it starts carries the label `i3cm.bench=<prefix>` and is removed at the
end, also after a failure, Ctrl-C, SIGTERM or SIGHUP (BENCH_KEEP=1 keeps it for a look).
Secrets are made per run; the kernel and PostgreSQL read theirs from files in a volume of the
run, MinIO and the kernel's operator secret come from env files (mode 0600) in the work
directory. Run it on a Docker host you do not share with untrusted users.
"""

import concurrent.futures
import datetime
import hashlib
import json
import re
import os
import secrets
import shutil
import signal
import ssl
import subprocess
import sys
import tempfile
import time
import traceback
import uuid
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter

SHIPPER = os.environ["SHIPPER"]
KERNEL_IMAGE = os.environ["KERNEL_IMAGE"]
# pinned, so that runs months apart compare (PostgreSQL 16.16; MinIO RELEASE.2026-12-14)
PG_IMAGE = os.environ.get(
    "PG_IMAGE", "docker.io/library/postgres:16.16@sha256:ecbbbb0453093dc78b6b392958709fe7a7c631c1e860f0123ef4938c2c5246ea")
MINIO_IMAGE = os.environ.get(
    "MINIO_IMAGE", "cgr.dev/chainguard/minio@sha256:e4d7e793dd1057d6b5c1157100022f00b3f78ca562aded06e88a6c32f75cb9a6")
KEEP = os.environ.get("BENCH_KEEP") == "1"
# the prefix carries the start time, so that a later run can tell leftovers of a killed run
PFX = os.environ.get("BENCH_PREFIX") or f"bkbench-{int(time.time())}-{secrets.token_hex(3)}"
# leftovers with the label i3cm.bench older than this many hours are removed at the start (0: none)
SWEEP_HOURS = float(os.environ.get("BENCH_SWEEP_HOURS", "6"))
# the longest one command may take (a restore of the large content included)
CMD_TIMEOUT = 1800
LABEL = f"i3cm.bench={PFX}"
NET = f"{PFX}-net"
PG_PW = secrets.token_hex(16)
OP_TOKEN = secrets.token_hex(24)
WORK = None  # made by run()
SECRETS = f"{PFX}-secrets"  # volume with the secrets the containers read from files
DOC = "dms:Document"
# a text type of the document type that is no derived text (the dms module defines it)
TEXT = os.environ.get("BENCH_TEXT_TYPE", "dms:txt")
# transactions the kernel writes by itself (schedules of modules), allowed after a drone's state
BACKGROUND = {"generator", "escalate"}

# the most bytes of one upload request; larger contents go in an upload session
UPLOAD_PART = 64 << 20
# optional cases: a content of 256 MiB with the shipper's memory measured; the drone image
LARGE = os.environ.get("BENCH_LARGE", "1") == "1"
LARGE_MIB = int(os.environ.get("BENCH_LARGE_MIB", "256"))
# documents of the case with an explicit transaction (0 leaves it out)
TX_FILES = int(os.environ.get("BENCH_TX_FILES", "6000"))
RSS_MAX_MIB = int(os.environ.get("BENCH_RSS_MAX_MIB", "256"))
DRONE_IMAGE = os.environ.get("BENCH_DRONE_IMAGE", "")
DRONE = os.environ.get("BENCH_DRONE", "1") == "1"
MODULE = os.environ.get("BENCH_MODULE", "1") == "1"
# an earlier kernel image for the case with an upgrade in the middle of a set (unset leaves it out)
UPGRADE_FROM = os.environ.get("BENCH_UPGRADE_FROM", "")

RESULTS = []  # (name, ok, detail)
PROCS = []


def log(*a):
    # the terminal may be gone (a dropped connection): the run and its cleaning up go on
    try:
        print(f"[{datetime.datetime.now().strftime('%H:%M:%S')}]", *a, flush=True)
    except OSError:
        pass


def check(ok, name, detail=""):
    RESULTS.append((name, bool(ok), detail))
    log(("PASS " if ok else "FAIL ") + name + ("" if ok or not detail else f": {detail}"))
    return ok


class Fatal(Exception):
    pass


def need(ok, name, detail=""):
    """A step the rest depends on: only a failure is recorded, and it ends the run."""
    if not ok:
        check(False, name, detail)
        raise Fatal(name)


# ---------------------------------------------------------------- docker


def sh(args, check_rc=True, input=None, quiet=False, timeout=CMD_TIMEOUT):
    try:
        p = subprocess.run(args, capture_output=True, text=True, input=input, timeout=timeout)
    except subprocess.TimeoutExpired:
        if check_rc:
            raise Fatal(f"{' '.join(args[:6])}… did not end within {timeout} s")
        log(f"{' '.join(args[:4])}… did not end within {timeout} s")
        return subprocess.CompletedProcess(args, 124, "", "timeout")
    if check_rc and p.returncode != 0:
        raise Fatal(f"{' '.join(args[:6])}… exit {p.returncode}: {p.stderr.strip()[-2000:]}")
    if not quiet and p.returncode != 0:
        log(f"{' '.join(args[:4])}… exit {p.returncode}: {p.stderr.strip()[-600:]}")
    return p


def docker(*args, **kw):
    return sh(["docker", *args], **kw)


def volume(name):
    docker("volume", "create", "--label", LABEL, f"{PFX}-{name}")
    return f"{PFX}-{name}"


def cleanup():
    for p in PROCS:
        if p.poll() is None:
            p.terminate()
            try:
                p.wait(10)
            except subprocess.TimeoutExpired:
                p.kill()
    if KEEP:
        log(f"BENCH_KEEP=1: containers, volumes and {WORK} kept (label {LABEL})")
        return
    if WORK is None:
        return
    ids, vols, nets = remove_labelled(lambda v: v == PFX)
    shutil.rmtree(WORK, ignore_errors=True)
    log(f"cleaned up {ids} containers, {vols} volumes, {nets} networks")


def remove_labelled(chosen):
    """Removes the containers, volumes and networks with the label i3cm.bench whose value
    `chosen` takes; each docker call bounded in time. The counts removed."""
    counts = []
    for kind, rm in ((["ps", "-a"], ["rm", "-f", "-v"]), (["volume", "ls"], ["volume", "rm", "-f"]),
                     (["network", "ls"], ["network", "rm"])):
        out = docker(*kind, "--filter", "label=i3cm.bench", "--format", '{{.ID}} {{.Label "i3cm.bench"}}' if kind[0] == "ps"
                     else ('{{.Name}} {{.Label "i3cm.bench"}}'), check_rc=False, quiet=True, timeout=60).stdout.split("\n")
        ids = [line.split(" ", 1)[0] for line in out if " " in line and chosen(line.split(" ", 1)[1].strip())]
        if ids:
            docker(*rm, *ids, check_rc=False, timeout=120)
        counts.append(len(ids))
    return counts


def sweep():
    """Leftovers of runs killed without cleaning up (SIGKILL, a host that went down): resources
    labelled by a run that began more than BENCH_SWEEP_HOURS ago. Only values this bench writes
    (bkbench-<start time>-<random>) are taken; nothing else on the host is touched."""
    if SWEEP_HOURS <= 0:
        return
    def stale(v):
        parts = v.split("-")
        return len(parts) == 3 and parts[0] == "bkbench" and parts[1].isdigit() and time.time() - int(parts[1]) > SWEEP_HOURS * 3600
    ids, vols, nets = remove_labelled(stale)
    if ids or vols or nets:
        log(f"removed leftovers of earlier runs: {ids} containers, {vols} volumes, {nets} networks")


def put_secret(name, value, uid, vol=None):
    """A file in the secrets volume, owned by `uid` with mode 0400; the value goes over stdin."""
    docker("run", "--rm", "-i", "--label", LABEL, "--network", "none", "--user", "0", "--entrypoint", "sh",
           "-v", f"{vol or SECRETS}:/s", KERNEL_IMAGE, "-c", f"cat > /s/{name} && chown {uid} /s/{name} && chmod 0400 /s/{name}",
           input=value)


def env_file(name, values):
    """An env file (mode 0600) in the work directory, removed with it."""
    path = os.path.join(WORK, "secrets", name)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as f:
        f.writelines(f"{k}={v}\n" for k, v in values.items())
    return path


def port_of(container, inner):
    out = docker("port", container, f"{inner}/tcp").stdout.strip().splitlines()[0]
    return int(out.rsplit(":", 1)[1])


# ---------------------------------------------------------------- http


def http(method, url, token=None, body=None, headers=None, scheme="Bearer", timeout=120, ctx=None):
    h = dict(headers or {})
    if token:
        h["Authorization"] = f"{scheme} {token}"
    data = None
    if body is not None:
        if isinstance(body, (bytes, bytearray)):
            data = bytes(body)
        else:
            data = json.dumps(body).encode()
            h.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, method=method, headers=h)
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=ctx) as r:
            return r.status, dict(r.headers), r.read()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read()


def js(b):
    try:
        return json.loads(b)
    except Exception:
        return {"_raw": b[:500].decode(errors="replace")}


def sha(b):
    return hashlib.sha256(b).hexdigest()


# ---------------------------------------------------------------- kernel


class Kernel:
    """A kernel server on its own database, with its volumes."""

    def __init__(self, name, db, env=None, image=None):
        self.name = name
        self.image = image or KERNEL_IMAGE
        self.db = db
        self.env = env  # a further env file (switches of the instance)
        self.container = f"{PFX}-{name}"
        self.modules = volume(f"{name}-modules")
        self.data = volume(f"{name}-data")
        put_secret(f"db-{name}", f"postgresql://postgres:{PG_PW}@{PFX}-pg:5432/{db}\n", 10001)

    def common(self):
        return ["--network", NET, "--label", LABEL, "--read-only", "--cap-drop=ALL", "--security-opt", "no-new-privileges",
                "--user", "10001:10001", "--tmpfs", "/tmp", "-v", f"{self.modules}:/var/lib/i3cm/modules",
                "-v", f"{self.data}:/var/lib/i3cm/data", "-v", f"{SECRETS}:/run/bench:ro",
                "-e", f"I3CM_DATABASE_URL_FILE=/run/bench/db-{self.name}", *(["--env-file", self.env] if self.env else [])]

    def start(self):
        docker("run", "-d", "--name", self.container, *self.common(), "--env-file", OP_ENV,
               "-p", "127.0.0.1::8480", self.image)
        self.base = f"http://127.0.0.1:{port_of(self.container, 8480)}"
        for _ in range(180):
            if docker("inspect", "-f", "{{.State.Running}}", self.container, check_rc=False, quiet=True).stdout.strip() != "true":
                break
            try:
                st, _, b = http("GET", self.base + "/health?format=json", timeout=5)
                if st == 200 and "syncing" not in js(b):
                    break
            except Exception:
                pass
            time.sleep(1)
        try:
            st = http("GET", self.base + "/health", timeout=5)[0] if self.running() else 0
        except Exception:
            st = 0
        if st != 200:
            logs = docker("logs", "--tail", "50", self.container, check_rc=False)
            raise Fatal(f"kernel {self.name} did not start: {logs.stdout[-2000:]}{logs.stderr[-2000:]}")
        st, _, b = http("GET", self.base + "/v1/version")
        log(f"kernel {self.name} at {self.base}: {js(b).get('version')}")

    def stop(self):
        docker("rm", "-f", self.container, check_rc=False, quiet=True)

    def running(self):
        return docker("inspect", "-f", "{{.State.Running}}", self.container, check_rc=False, quiet=True).stdout.strip() == "true"

    def cli(self, *args, extra=(), check_rc=True):
        return docker("run", "--rm", *self.common(), *extra, self.image, *args, check_rc=check_rc)

    def token(self, tenant, login="admin"):
        p = self.cli("create-token", tenant, login, "--ttl", "2", "--json")
        return json.loads(p.stdout)["token"]

    def init_tenant(self, name, operator=False):
        self.cli("init-tenant", name, *(["--operator", "--admin", "admin"] if operator else []))
        t = Tenant(self, name, self.token(name))
        return t

    def op(self, method, path, body=None):
        st, _, b = http(method, self.base + path, OP_TOKEN, body)
        return st, js(b)


class Tenant:
    def __init__(self, kernel, name, token):
        self.k = kernel
        self.name = name
        self.token = token
        # a tenant restored into a running server answers 503 tenant.syncing until its module sync
        for _ in range(120):
            st, me = self.api("GET", "/v1/me")
            if st != 503 and not me.get("syncing") and not (me.get("_tenant") or {}).get("syncing"):
                break
            time.sleep(1)
        need(st == 200, f"token of {name} on {kernel.name}", me)
        self.id = me["_tenant"]["id"]

    def api(self, method, path, body=None, headers=None):
        st, _, b = http(method, self.k.base + path, self.token, body, headers)
        return st, js(b)

    def raw(self, path):
        return http("GET", self.k.base + path, self.token)

    def upload(self, data, filename, media):
        st, t = self.api("POST", "/v1/upload-tokens", {})
        need(st in (200, 201), "upload token", t)
        url = t["url"] if t["url"].startswith("http") else self.k.base + t["url"]
        if len(data) > UPLOAD_PART:
            return self.upload_parts(url, t["token"], data, filename, media)
        st, _, b = http("POST", f"{url}?single=1&mediaType={media}", t["token"], data, {"X-Filename": filename}, scheme="Upload")
        r = js(b)
        need(st in (200, 201) and r.get("sha256") == sha(data), f"upload {filename}", r)
        return r["ticket"]

    def upload_parts(self, url, token, data, filename, media):
        """A content above the limit of one request: an upload session, part by part."""
        st, _, b = http("POST", f"{url}/sessions", token, b"", scheme="Upload")
        sid = js(b).get("id")
        need(st in (200, 201) and sid, f"upload session for {filename}", js(b))
        for n, i in enumerate(range(0, len(data), UPLOAD_PART), start=1):
            st, _, b = http("PUT", f"{url}/sessions/{sid}/parts/{n}", token, data[i:i + UPLOAD_PART], scheme="Upload", timeout=600)
            need(st in (200, 201), f"upload part {n} of {filename}", js(b))
        st, _, b = http("POST", f"{url}/sessions/{sid}/complete", token, {"sha256": sha(data), "mediaType": media},
                        {"X-Filename": filename}, scheme="Upload", timeout=900)
        r = js(b)
        need(st in (200, 201) and r.get("ticket"), f"upload {filename} in parts", r)
        return r["ticket"]

    def order(self, ops, what):
        st, r = self.api("POST", "/v1/orders", {"ops": ops})
        need(st in (200, 201), what, r)
        return r

    def create(self, title, content=None, text=None, what="create"):
        ops = [{"op": "create", "ref": "d", "types": {DOC: {"title": title}}}]
        if content:
            ops.append({"op": "content", "id": "d", "ticket": self.upload(*content), "mediaType": content[2], "filename": content[1]})
        if text is not None:
            ops.append({"op": "text", "id": "d", "textType": TEXT, "content": text})
        r = self.order(ops, what)
        return r["created"]["d"]

    def update(self, oid, title=None, content=None, text=None):
        ops = []
        if title is not None:
            ops.append({"op": "update", "id": oid, "types": {DOC: {"title": title}}})
        if content:
            ops.append({"op": "content", "id": oid, "ticket": self.upload(*content), "mediaType": content[2], "filename": content[1]})
        if text is not None:
            ops.append({"op": "text", "id": oid, "textType": TEXT, "content": text})
        if not ops:
            return None
        return self.order(ops, f"update {oid}")

    def snapshot(self, ids):
        """Every version of the objects as the API shows them, with the hashes of contents and texts."""
        out = {}
        for oid in sorted(ids):
            st, cur = self.api("GET", f"/v1/objects/{oid}")
            if st != 200:
                out[oid] = {"status": st, "error": cur.get("error") or cur.get("errorId")}
                continue
            versions, after = [], None
            while True:
                q = f"/v1/objects/{oid}/versions?limit=1000" + (f"&after={after}" if after else "")
                st2, h, b = self.raw(q)
                if st2 != 200:
                    versions = {"status": st2, "body": js(b)}
                    break
                versions += js(b) if isinstance(js(b), list) else js(b).get("versions", [])
                after = h.get("I3cm-Next") or h.get("i3cm-next")
                if not after:
                    break
            states = {}
            for v in versions if isinstance(versions, list) else []:
                n = v["version"]
                st3, o = self.api("GET", f"/v1/objects/{oid}?at={n}")
                entry = {"status": st3, "object": o}
                if st3 == 200 and o.get("content"):
                    c3, hd, cb = self.raw(f"/v1/objects/{oid}/content?at={n}")
                    entry["content"] = sha(cb) if c3 == 200 else {"status": c3, "error": js(cb).get("error")}
                if st3 == 200:
                    for tt in o.get("texts") or []:
                        name = tt if isinstance(tt, str) else tt.get("type") or tt.get("textType")
                        c4, _, tb = self.raw(f"/v1/objects/{oid}/texts/{name}?at={n}")
                        entry[f"text:{name}"] = sha(tb) if c4 == 200 else {"status": c4}
                states[str(n)] = entry
            out[oid] = {"status": 200, "current": cur, "versions": versions, "states": states}
        return out


def diff(a, b, path="", out=None, limit=12):
    out = [] if out is None else out
    if len(out) >= limit:
        return out
    if isinstance(a, dict) and isinstance(b, dict):
        for k in sorted(set(a) | set(b)):
            if k not in a or k not in b:
                out.append(f"{path}/{k}: only in {'restored' if k in b else 'source'}")
            else:
                diff(a[k], b[k], f"{path}/{k}", out, limit)
    elif isinstance(a, list) and isinstance(b, list) and len(a) == len(b):
        for i, (x, y) in enumerate(zip(a, b)):
            diff(x, y, f"{path}[{i}]", out, limit)
    elif a != b:
        out.append(f"{path}: source {json.dumps(a)[:200]} restored {json.dumps(b)[:200]}")
    return out


def same(name, src_snap, dst_tenant, ids):
    d = diff(src_snap, dst_tenant.snapshot(ids))
    return check(not d, name, "; ".join(d))


# ---------------------------------------------------------------- shipper


def keygen(kind, name):
    path = os.path.join(WORK, "secrets", name)
    p = sh([SHIPPER, kind, "--out", path])
    return path, p.stdout.strip()


class Drone:
    """One shipper in manual mode: its token file, configuration and one target."""

    def __init__(self, name, token, target, bucket, encrypt, holder_pub, signing, minio, ca_file=None, webhook=None, binaries=None):
        self.name = name
        self.ca_file, self.webhook, self.binaries = ca_file, webhook, binaries
        self.endpoint = None  # another S3 endpoint than MinIO's plain one
        self.prefix = "i3cm/bench/"
        self.extra = ""  # more keys of the target (a tenant target's scope and tenant)
        self.trusted = []  # more keys trusted for head states (another drone's)
        self.dir = os.path.join(WORK, name)
        os.makedirs(self.dir, mode=0o700)
        self.token_file = os.path.join(self.dir, "token")
        with open(self.token_file, "w") as f:
            f.write(token)
        self.target, self.bucket, self.encrypt = target, bucket, encrypt
        self.holder_pub, self.signing, self.minio = holder_pub, signing, minio
        self.generation = 0
        self.proc = None
        self.config = os.path.join(self.dir, "config.toml")
        self.write_config()

    def write_config(self):
        sk, spub = self.signing
        holders = f'holders = ["{self.holder_pub}"]' if self.encrypt else ""
        ca = f'ca_file = "{self.ca_file}"' if self.ca_file else ""
        hook = f'webhook = "{self.webhook}"' if self.webhook else ""
        binaries = ""
        if self.binaries:
            binaries = "[target.policy.binaries]\n" + "".join(f'{k} = "{v}"\n' for k, v in self.binaries.items())
        with open(self.config, "w") as f:
            f.write(f"""instance = "bench"
{ca}
drone = "{self.name}"
state_dir = "{self.dir}/state"
keys_dir = "{self.dir}/keys"
signing_key_file = "{sk}"
heads_interval = "1s"
poll_interval = "2s"
max_rows = 40
inline_max = "1MiB"
part_size = "5MiB"
trusted_heads_keys = [{", ".join(f'"{k}"' for k in [spub, *self.trusted])}]
[alerts]
{hook}
warn = "1h"
alarm = "24h"
dead = "15m"
[[target]]
name = "{self.target}"
encrypt = {str(self.encrypt).lower()}
{holders}
location = "bench"
{self.extra}
[target.s3]
endpoint = "{self.endpoint or self.minio}"
bucket = "{self.bucket}"
prefix = "{self.prefix}"
access_key_file = "{WORK}/secrets/minio-user"
secret_key_file = "{WORK}/secrets/minio-password"
[target.policy.flush]
max_age = "1s"
[target.policy.lock]
days = 1
[target.policy.set]
generation = {self.generation}
{binaries}""")

    def args(self, k):
        return ["--server", k.base, "--token-file", self.token_file, "--insecure-http"]

    def start(self, k):
        self.stop()
        logf = open(os.path.join(self.dir, "run.log"), "a")
        self.proc = subprocess.Popen([SHIPPER, "run", "--config", self.config, *self.args(k)], stdout=logf, stderr=logf)
        PROCS.append(self.proc)

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            self.proc.wait(30)
        self.proc = None

    def once(self, k):
        return sh([SHIPPER, "once", "--config", self.config, *self.args(k)], check_rc=False, quiet=True)

    def status(self):
        p = sh([SHIPPER, "status", "--config", self.config], check_rc=False, quiet=True)
        if p.returncode != 0 or not p.stdout.strip():
            return {}
        return json.loads(p.stdout)["state"]

    def tenants(self, k):
        with open(self.token_file) as f:
            st, _, b = http("GET", k.base + "/v1/backup/tenants", f.read().strip())
        need(st == 200, f"{self.name}: GET /v1/backup/tenants", js(b))
        return [t for t in js(b)["tenants"] if not t.get("purged")]

    def caught_up(self, k, must, timeout=240):
        """Waits until every tenant of `must` is shipped and complete up to its seq now."""
        want = {t["id"]: t["seq"] for t in self.tenants(k) if t["id"] in must}
        end = time.time() + timeout
        st = {}
        while time.time() < end:
            st = self.status()
            chains = ((st.get("cur") or {}).get("chains")) or {}
            if all(tid in chains and chains[tid]["shipped_seq"] >= s and chains[tid]["complete_seq"] >= s
                   and chains[tid]["pending"] == 0 for tid, s in want.items()):
                return st
            if self.proc and self.proc.poll() is not None:
                raise Fatal(f"{self.name} ended with {self.proc.returncode}: {self.tail()}")
            time.sleep(1)
        raise Fatal(f"{self.name} did not catch up to {want}: {json.dumps(st)[:1500]} {self.tail()}")

    def tail(self):
        try:
            with open(os.path.join(self.dir, "run.log")) as f:
                return f.read()[-3000:]
        except OSError:
            return ""

    def fetch(self, name, *extra):
        out = os.path.join(WORK, "exports", name)
        ident = ["--identities", HOLDER_KEY] if self.encrypt else []
        p = sh([SHIPPER, "fetch", "--config", self.config, "--target", self.target, *ident, "--out", out, *extra],
               check_rc=False, quiet=True)
        rep = js(p.stdout.encode()) if p.stdout.strip() else {}
        return out, p.returncode, rep, p.stderr


def verify_export(d, complete=True):
    p = sh([SHIPPER, "verify-export", d, *(["--complete"] if complete else [])], check_rc=False, quiet=True)
    return p.returncode, (p.stdout + p.stderr).strip()


def export_lines(d, tid):
    lines = []
    cd = os.path.join(d, "changes", tid)
    for f in sorted(os.listdir(cd)) if os.path.isdir(cd) else []:
        with open(os.path.join(cd, f), "rb") as fh:
            lines += fh.read().splitlines()
    return lines


def route_lines(k, token, tid):
    lines, after = [], 0
    while True:
        st, _, b = http("GET", f"{k.base}/v1/backup/tenants/{tid}/changes?after={after}&maxRows=500", token)
        need(st == 200, "changes route", b[:300])
        ls = b.splitlines()
        end = json.loads(ls[-1])
        lines += ls[:-1]
        after = end["seq"]
        if not end.get("more"):
            return lines


def restore(k, d, *args, name):
    """`i3cm-server restore` in the kernel image against `k`, from a copy of the directory `d`."""
    vol = volume(f"exp-{name}")
    rep = volume(f"rep-{name}")
    docker("run", "--rm", "--label", LABEL, "--network", "none", "--user", "0", "--entrypoint", "sh",
           "-v", f"{os.path.abspath(d)}:/src:ro", "-v", f"{vol}:/x", "-v", f"{rep}:/r", KERNEL_IMAGE,
           "-c", "cp -a /src/. /x/ && chown -R 10001:10001 /x /r")
    p = k.cli("restore", "--from", "/export", *args, "--report", "/r/report.json",
              extra=["-v", f"{vol}:/export:ro", "-v", f"{rep}:/r"], check_rc=False)
    r = docker("run", "--rm", "--label", LABEL, "--network", "none", "--entrypoint", "cat", "-v", f"{rep}:/r", KERNEL_IMAGE,
               "/r/report.json", check_rc=False)
    report = js(r.stdout.encode()) if r.returncode == 0 else {}
    log(f"restore {' '.join(args)}: exit {p.returncode}")
    if p.returncode not in (0,):
        log(f"  stdout: {p.stdout[-1500:]}")
        log(f"  stderr: {p.stderr[-1500:]}")
    docker("volume", "rm", vol, rep, check_rc=False)
    return p.returncode, report, p.stdout + p.stderr


def tenant_report(report, name=None):
    for t in report.get("tenants", []):
        if name is None or name in (t.get("name"), t.get("as"), t.get("newName"), t.get("tenant")):
            return t
    return report.get("tenants", [{}])[0] if report.get("tenants") else {}


def grep_dir(d, needles):
    hits = {n: [] for n in needles}
    for root, _, files in os.walk(d):
        for f in files:
            p = os.path.join(root, f)
            if os.path.relpath(p, d).split(os.sep)[0] == "shipper":
                continue
            with open(p, "rb") as fh:
                data = fh.read()
            for n in needles:
                if n in f:
                    hits[n].append(os.path.relpath(p, d))
                for line in data.splitlines() if p.endswith(".ndjson") else []:
                    if n.encode() in line:
                        hits[n].append(line[:700].decode(errors="replace"))
    return hits


def optional(what, f, *args):
    """A case whose failure is recorded and does not stop the cases after it."""
    try:
        f(*args)
    except Fatal as e:
        log(f"{what} stopped: {e}")
        if not any(n == str(e) and not ok for n, ok, _ in RESULTS):
            RESULTS.append((f"{what}: {str(e)[:300]}", False, ""))


def tenant_exists(k, name):
    """Whether the instance has a tenant of this name (a token can be made in it)."""
    return k.cli("create-token", name, "admin", "--ttl", "1", "--json", check_rc=False).returncode == 0


def copy_export(d, name):
    """A copy of an export directory under a new export id, as a second fetch would write it."""
    out = os.path.join(WORK, "exports", name)
    shutil.copytree(d, out)
    p = os.path.join(out, "export.json")
    with open(p) as f:
        e = json.load(f)
    e["exportId"] = str(uuid.uuid4())
    with open(p, "w") as f:
        json.dump(e, f)
    return out


def blob_file(d, h):
    return os.path.join(d, "blobs", h[0:2], h[2:4], h)


def restore_blobs(good, d, hashes):
    for h in hashes:
        os.makedirs(os.path.dirname(blob_file(d, h)), exist_ok=True)
        shutil.copyfile(blob_file(good, h), blob_file(d, h))


def read_ndjson(path):
    try:
        with open(path) as f:
            return [json.loads(l) for l in f if l.strip()]
    except OSError:
        return []


def peak_rss_mib(pid):
    """The most resident memory a running process had so far (VmHWM), in MiB."""
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("VmHWM:"):
                    return int(line.split()[1]) / 1024
    except OSError:
        pass
    return None


def run_measured(args):
    """A command to its end, with its exit code, output and its peak resident memory in MiB, read
    from /proc while it runs (the rusage of a child would count the memory of this process
    before the program was started in it)."""
    with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
        p = subprocess.Popen(args, stdout=out, stderr=err)
        peak = 0.0
        while p.poll() is None:
            peak = max(peak, peak_rss_mib(p.pid) or 0.0)
            time.sleep(0.02)
        out.seek(0)
        err.seek(0)
        return p.returncode, out.read().decode(errors="replace"), err.read().decode(errors="replace"), peak


# ---------------------------------------------------------------- TLS


def openssl(*args):
    sh(["openssl", *args])


def make_ca(d, names):
    """A CA of this run and a server certificate for `names` (DNS names and 127.0.0.1)."""
    os.makedirs(d, mode=0o700)
    ca_key, ca, key, csr, crt = (os.path.join(d, n) for n in ("ca.key", "ca.pem", "server.key", "server.csr", "server.pem"))
    openssl("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-keyout", ca_key, "-out", ca,
            "-days", "2", "-subj", f"/CN=bench CA {PFX}", "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign")
    openssl("req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-keyout", key, "-out", csr,
            "-subj", f"/CN={names[0]}")
    ext = os.path.join(d, "ext.cnf")
    with open(ext, "w") as f:
        f.write("basicConstraints=CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\n"
                "subjectAltName=" + ",".join([f"DNS:{n}" for n in names] + ["IP:127.0.0.1"]) + "\n")
    openssl("x509", "-req", "-in", csr, "-CA", ca, "-CAkey", ca_key, "-CAcreateserial", "-out", crt, "-days", "2", "-extfile", ext)
    # the CA signs nothing more: its key goes at once
    os.remove(ca_key)
    # MinIO reads them as public.crt and private.key (it runs as root in its container)
    shutil.copyfile(crt, os.path.join(d, "public.crt"))
    shutil.copyfile(key, os.path.join(d, "private.key"))
    for n in os.listdir(d):
        os.chmod(os.path.join(d, n), 0o600 if n.endswith(".key") else 0o644)
    os.chmod(d, 0o755)
    return ca, crt, key


class Hook:
    """An https endpoint on the host that keeps what the webhook posts."""

    def __init__(self, crt, key):
        import http.server
        import threading
        self.posts = []
        hook = self

        class H(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                n = int(self.headers.get("Content-Length") or 0)
                hook.posts.append((self.path, self.rfile.read(n)))
                self.send_response(204)
                self.end_headers()

            def log_message(self, *a):
                pass

        self.srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(crt, key)
        self.srv.socket = ctx.wrap_socket(self.srv.socket, server_side=True)
        self.url = f"https://localhost:{self.srv.server_address[1]}/hook/bench"
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def close(self):
        self.srv.shutdown()
        self.srv.server_close()


TLS_NAME = "s3.bench.test"  # the name of MinIO behind TLS in the network of the run


def start_minio_tls(certs):
    """MinIO behind TLS on port 443 with the certificate of this run's CA; its host port."""
    name = f"{PFX}-minio-tls"
    docker("run", "-d", "--name", name, "--network", NET, "--network-alias", TLS_NAME, "--label", LABEL, "--user", "0",
           "--env-file", os.path.join(WORK, "secrets", "minio.env"), "-v", f"{certs}:/certs:ro", "--tmpfs", "/data",
           "-p", "127.0.0.1::443", MINIO_IMAGE, "server", "/data", "--address", ":443", "--certs-dir", "/certs")
    return port_of(name, 443)


def tls_case(src, ops, beta, reader, holder_pub, minio):
    """MinIO behind TLS with a CA of the run: the shipper trusts it through ca_file, the webhook
    goes over https as well; without the CA the shipper refuses the store."""
    global TLS
    certs = os.path.join(WORK, "tls")
    ca, crt, key = make_ca(certs, [TLS_NAME, "localhost"])
    TLS = (certs, ca)
    port = start_minio_tls(certs)
    ctx = ssl.create_default_context(cafile=ca)
    ready = False
    for _ in range(60):
        try:
            if http("GET", f"https://localhost:{port}/minio/health/ready", timeout=3, ctx=ctx)[0] == 200:
                ready = True
                break
        except Exception:
            pass
        time.sleep(1)
    need(ready, "MinIO answers over TLS with the run's CA", docker("logs", "--tail", "20", f"{PFX}-minio-tls", check_rc=False).stderr[-800:])
    hook = Hook(crt, key)
    try:
        _, tok = reader("bench-t", {"tenants": [beta.id]})
        t = Drone("bench-t", tok, "tls", "bench-t", True, holder_pub, keygen("signing-keygen", "sign-t.key"), minio,
                  ca_file=ca, webhook=hook.url)
        t.endpoint = f"https://localhost:{port}"
        t.write_config()
        p = sh([SHIPPER, "init-bucket", "--config", t.config, "--target", t.target], check_rc=False)
        check(p.returncode == 0, "init-bucket over TLS with ca_file", p.stderr[-400:])
        p = sh([SHIPPER, "probe-lock", "--config", t.config, "--target", t.target], check_rc=False)
        check(p.returncode == 0, "probe-lock over TLS", p.stderr[-400:])
        # nothing shipped yet: watch finds no head state and alerts the webhook over https
        p = sh([SHIPPER, "watch", "--config", t.config, "--target", t.target], check_rc=False, quiet=True)
        end = time.time() + 30
        while time.time() < end and not hook.posts:
            time.sleep(0.5)
        bodies = [js(b) for _, b in hook.posts]
        check(p.returncode == 2 and any("backup." in json.dumps(b) for b in bodies),
              "the webhook is reached over https with the run's CA (watch alerts a target without head states)",
              f"exit {p.returncode} posts {len(hook.posts)} {p.stderr[-300:]}")
        t.start(src)
        t.caught_up(src, {beta.id})
        t.stop()
        d, rc, rep, err = t.fetch("tls", "--tenant", "beta")
        check(rc == 0 and rep.get("ok"), "a drone ships to MinIO behind TLS and fetch reads it back", f"exit {rc} {err[-400:]}")
        rc, out = verify_export(d)
        check(rc == 0, "verify-export --complete of the set over TLS", out[-300:])
        # without the CA the store's certificate is refused
        t.ca_file = None
        t.write_config()
        p = sh([SHIPPER, "sets", "--config", t.config, "--target", t.target], check_rc=False, quiet=True)
        log(f"without the CA: exit {p.returncode}: {p.stderr.strip()[-300:]}")
        check(p.returncode != 0 and ("UnknownIssuer" in p.stderr or "invalid peer certificate" in p.stderr),
              "without the CA the shipper refuses the store's certificate (invalid peer certificate: UnknownIssuer)",
              f"exit {p.returncode} {p.stderr[-400:]}")
    finally:
        hook.close()


TLS = None  # (directory of the certificates, CA file) once the TLS case ran


# ---------------------------------------------------------------- the drone image


def drone_image():
    """The image of shipper/Dockerfile: BENCH_DRONE_IMAGE, or built here (the build is cached)."""
    if DRONE_IMAGE:
        return DRONE_IMAGE
    crate = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    image = "i3cm-shipper-bench/drone:local"
    log(f"building {image} from {crate}/Dockerfile (cached after the first time)")
    p = sh(["docker", "build", "--quiet", "-f", os.path.join(crate, "Dockerfile"), "-t", image, crate], check_rc=False)
    need(p.returncode == 0, "the drone image builds", p.stderr[-1500:])
    return image


def drone_image_case(src, ops, beta, reader):
    """The image as a container in drone mode: the fixed command with --token-file, secrets as
    files, its configuration as base:DroneConfig at the kernel; it ships to MinIO behind TLS by
    name on port 443 and ends with exit 0 on SIGTERM."""
    if TLS is None:
        check(False, "the drone image case needs MinIO behind TLS")
        return
    certs, ca = TLS
    image = drone_image()
    did, tok = reader("bench-d", {"tenants": [beta.id]})
    settings = {
        "instance": "bench", "heads_interval": "1s", "poll_interval": "2s", "max_rows": 40,
        "alerts": {"warn": "1h", "alarm": "24h", "dead": "15m"},
        "target": [{"name": "tlsd", "encrypt": False, "location": "bench",
                    "s3": {"endpoint": f"https://{TLS_NAME}", "bucket": "bench-d", "prefix": "i3cm/bench/"},
                    "policy": {"flush": {"max_age": "1s"}, "lock": {"days": 1}}}],
    }
    r = ops.order([{"op": "attach", "id": did, "type": "base:DroneConfig", "values": {"pollSeconds": 60}},
                   {"op": "text", "id": did, "textType": "base:settings", "content": json.dumps(settings)}],
                  "attach base:DroneConfig with base:settings to the drone account")
    st, _, b = http("GET", src.base + "/v1/drones/me", tok)
    check(st == 200 and js(b).get("config", {}).get("settings") == settings, "GET /v1/drones/me gives the drone its settings",
          json.dumps(js(b))[:400])
    # the bucket, from the host (the name of the store resolves only inside the network)
    with open(os.path.join(WORK, "secrets", "minio-user")) as f:
        mu = f.read()
    with open(os.path.join(WORK, "secrets", "minio-password")) as f:
        mp = f.read()
    host = Drone("bench-d-host", tok, "tlsd", "bench-d", False, None, keygen("signing-keygen", "sign-dh.key"), None, ca_file=ca)
    host.endpoint = f"https://localhost:{port_of(f'{PFX}-minio-tls', 443)}"
    host.write_config()
    p = sh([SHIPPER, "init-bucket", "--config", host.config, "--target", "tlsd"], check_rc=False)
    need(p.returncode == 0, "bucket of the drone image", p.stderr[-400:])
    with open(ca) as f:
        ca_pem = f.read()
    vol = volume("drone-secrets")
    for name, value in (("token", tok), ("secret.s3-credentials", json.dumps({"tlsd": {"access_key": mu, "secret_key": mp}})),
                        ("secret.ca-bundle", ca_pem), ("secret.webhook", "")):
        put_secret(name, value, 10001, vol=vol)
    data = volume("drone-data")
    kern = docker("inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", src.container).stdout.strip()
    name = f"{PFX}-drone"
    docker("run", "-d", "--name", name, "--label", LABEL, "--network", NET, "--add-host", f"kern:{kern}", "--read-only",
           "--user", "10001:10001", "--cap-drop=ALL", "--security-opt", "no-new-privileges", "--tmpfs", "/tmp:rw,size=8m",
           "-v", f"{data}:/data", "-v", f"{vol}:/run/secrets:ro", image,
           "/i3cm/i3cm-drone", "--server", "http://kern:8480", "--token-file", "/run/secrets/token")
    want = {t["id"]: t["seq"] for t in host.tenants(src)}
    end, ch, stv = time.time() + 180, {}, {}
    while time.time() < end:
        p = docker("exec", name, "/i3cm/i3cm-drone", "status", check_rc=False, quiet=True)
        if p.returncode == 0 and p.stdout.strip():
            stv = json.loads(p.stdout)
            ch = (((stv.get("state") or {}).get("tlsd") or {}).get("cur") or {}).get("chains", {}).get(beta.id) or {}
            if ch.get("complete_seq", 0) >= want.get(beta.id, 1) and ch.get("pending", 1) == 0:
                break
        if docker("inspect", "-f", "{{.State.Running}}", name, check_rc=False, quiet=True).stdout.strip() != "true":
            break
        time.sleep(2)
    logs = docker("logs", "--tail", "40", name, check_rc=False)
    check(ch.get("complete_seq", 0) >= want.get(beta.id, 1), "the drone image ships beta to MinIO behind TLS by name on port 443",
          f"{json.dumps(stv)[:600]} {logs.stderr[-1200:]}")
    need(stv.get("signing_key"), "the drone's status names its signing key", json.dumps(stv)[:400])
    # a round held up in the middle: the kernel stands still (paused) while the drone asks it, and
    # then SIGTERM comes; the round is cut off after the grace (20 s) and the drone ends with exit 0
    # before the deployment would kill it (30 s)
    docker("pause", src.container)
    try:
        time.sleep(5)
        t0 = time.time()
        docker("stop", "-t", "30", name, check_rc=False, timeout=90)
        took = time.time() - t0
    finally:
        docker("unpause", src.container, check_rc=False)
    code = docker("inspect", "-f", "{{.State.ExitCode}}", name, check_rc=False, quiet=True).stdout.strip()
    logs = docker("logs", name, check_rc=False)
    text = logs.stderr + logs.stdout
    check(code == "0" and 15 <= took < 28 and "stop signal" in text and "cut off" in text,
          "SIGTERM during a round held up by the kernel: cut off after the grace, exit 0 before the deployment's 30 s",
          f"exit {code} after {took:.1f}s {text[-600:]}")
    host.trusted = [stv["signing_key"]]
    host.write_config()
    d, rc, rep, err = host.fetch("drone-image", "--tenant", "beta")
    check(rc == 0 and rep.get("ok"), "fetch reads the drone container's set back, trusting the key it logged", f"exit {rc} {err[-400:]}")


# ---------------------------------------------------------------- the module backup


def module_package():
    """The package of module/ as module/check.sh packs it (unsigned): its directory and file name."""
    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    p = sh(["sh", os.path.join(root, "module", "check.sh")], check_rc=False, quiet=True)
    need(p.returncode == 0, "module/check.sh packs the module backup", (p.stdout + p.stderr)[-1500:])
    dist = os.path.join(root, "module", ".out", "dist")
    pkgs = [f for f in os.listdir(dist) if f.startswith("backup-") and f.endswith(".tar.gz")]
    need(len(pkgs) == 1, "one package of the module backup", pkgs)
    return dist, pkgs[0]


def module_case(holder_pub):
    """The drone image with the module backup on a kernel of its own (development with unsigned
    packages): targets and holders from objects, records of runs, their retention, a task on a
    target that is not ready, and the page's list queries against the real kernel."""
    if TLS is None:
        check(False, "the module case needs MinIO behind TLS")
        return
    certs, ca = TLS
    image = drone_image()
    dist, pkg = module_package()
    docker("exec", f"{PFX}-pg", "psql", "-U", "postgres", "-c", "CREATE DATABASE mod")
    k = Kernel("mod", "mod", env=env_file("mod.env", {"I3CM_ALLOW_DEVELOPMENT": "true", "I3CM_ALLOW_UNSIGNED_PACKAGES": "true"}))
    k.start()
    ops = k.init_tenant("ops", operator=True)
    acme = k.init_tenant("acme")
    k.stop()
    p = k.cli("module", "install", f"/pkg/{pkg}", extra=["-v", f"{dist}:/pkg:ro"], check_rc=False)
    need(p.returncode == 0, "i3cm-server module install of the unsigned package", (p.stdout + p.stderr)[-800:])
    k.start()
    ops = Tenant(k, "ops", k.token("ops"))
    st, r = ops.api("POST", "/v1/modules/backup/activate")
    need(st in (200, 201), "activate the module backup in the operator tenant", r)
    st, rooms = ops.api("GET", "/v1/rooms")
    need(st == 200 and "backup" in rooms, "the room backup exists", rooms)
    room = rooms["backup"]
    st, me = ops.api("GET", "/v1/me")
    admin_id = (me.get("account") or {}).get("id") or me.get("id") or (me.get("_account") or {}).get("id")
    st, a = ops.api("POST", "/v1/assignments", {"profile": "backup:instanceAdmin", "carrier": admin_id})
    need(st in (200, 201), "assign backup:instanceAdmin to the operator's admin", {"me": me, "r": a})
    # a person with backup:owner
    r = ops.order([{"op": "create", "ref": "p", "types": {"base:Person": {"lastName": "Owner"}, "base:PersonAccount": {"login": "owner1"}}}],
                  "a person owner1")
    owner_id = r["created"]["p"]
    st, a = ops.api("POST", "/v1/assignments", {"profile": "backup:owner", "carrier": owner_id})
    need(st in (200, 201), "assign backup:owner to owner1", a)
    owner = Tenant(k, "ops", k.token("ops", "owner1"))
    # the drone: the account the kernel made for the module's drone form when it was activated, with
    # base:backupReader and backup:drone, scope ops and acme; its deployment is not approved, so the
    # token comes from the tenant's administrator
    st, ds = ops.api("GET", "/v1/drones")
    ds = ds if isinstance(ds, list) else ds.get("drones") or []
    did = next((x["id"] for x in ds if x.get("name") == "backup:shipper"), None)
    need(st == 200 and did, "the kernel made the drone account of the form backup:shipper", ds)
    for pr in ("base:backupReader", "backup:drone"):
        st, a = ops.api("POST", "/v1/assignments", {"profile": pr, "carrier": did})
        need(st in (200, 201), f"assign {pr} to the drone", a)
    st, d = ops.api("POST", f"/v1/drones/{did}/rotate-token", {"ttl": 30})
    need(st in (200, 201), "a token for the drone", d)
    tok = d["token"]["token"] if isinstance(d.get("token"), dict) else d["token"]
    st, sc = k.op("PUT", f"/v1/operator/backup-scopes/{did}", {"tenants": [ops.id, acme.id]})
    need(st == 200, "scope of the module's drone", sc)
    # holder and targets as objects, by the operator
    endpoint = f"https://{TLS_NAME}"
    policy = json.dumps({"flush": {"max_age": "10s"}, "lock": {"days": 7}})
    r = ops.order([
        {"op": "create", "ref": "h", "room": room, "types": {"backup:Holder": {"name": "bench holder", "recipient": holder_pub}}},
        {"op": "create", "ref": "t", "room": room, "types": {"backup:Target": {
            "name": "mods", "scope": "instance", "endpoint": endpoint, "bucket": "bench-m", "prefix": "i3cm/m1/",
            "location": "bench", "policy": policy}}},
        {"op": "create", "ref": "u", "room": room, "types": {"backup:Target": {
            "name": "modlate", "scope": "instance", "endpoint": endpoint, "bucket": "bench-m", "prefix": "i3cm/m2/",
            "plaintext": True, "location": "bench", "policy": policy}}},
        {"op": "link", "reference": "backup:Target.holders", "from": "t", "to": "h"},
    ], "create a holder and two targets in the room backup")
    t_mods, t_late = r["created"]["t"], r["created"]["u"]
    # settings with a target of their own: ignored while the module is there
    settings = {
        "instance": "bench", "heads_interval": "1s", "poll_interval": "2s", "max_rows": 40, "run_interval": "10s",
        "run_retention": "1m", "alerts": {"warn": "1h", "alarm": "24h", "dead": "15m"},
        "target": [{"name": "fromsettings", "encrypt": False, "s3": {"endpoint": endpoint, "bucket": "bench-m"}}],
    }
    ops.order([{"op": "attach", "id": did, "type": "base:DroneConfig", "values": {"pollSeconds": 60}},
               {"op": "text", "id": did, "textType": "base:settings", "content": json.dumps(settings)}],
              "attach base:DroneConfig to the module's drone")
    with open(os.path.join(WORK, "secrets", "minio-user")) as f:
        mu = f.read()
    with open(os.path.join(WORK, "secrets", "minio-password")) as f:
        mp = f.read()
    host = Drone("bench-m-host", tok, "mods", "bench-m", False, None, keygen("signing-keygen", "sign-mh.key"), None, ca_file=ca)
    host.endpoint = f"https://localhost:{port_of(f'{PFX}-minio-tls', 443)}"
    host.write_config()
    p = sh([SHIPPER, "init-bucket", "--config", host.config, "--target", "mods"], check_rc=False)
    need(p.returncode == 0, "bucket of the module's drone", p.stderr[-400:])
    with open(ca) as f:
        ca_pem = f.read()
    keys = {"access_key": mu, "secret_key": mp}
    vol = volume("mod-secrets")
    # modlate has no keys yet: not ready
    for name, value in (("token", tok), ("secret.s3-credentials", json.dumps({"mods": keys, "fromsettings": keys})),
                        ("secret.ca-bundle", ca_pem), ("secret.webhook", "")):
        put_secret(name, value, 10001, vol=vol)
    data = volume("mod-data")
    kern = docker("inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", k.container).stdout.strip()
    name = f"{PFX}-mod-drone"
    docker("run", "-d", "--name", name, "--label", LABEL, "--network", NET, "--add-host", f"kern:{kern}", "--read-only",
           "--user", "10001:10001", "--cap-drop=ALL", "--security-opt", "no-new-privileges", "--tmpfs", "/tmp:rw,size=8m",
           "-v", f"{data}:/data", "-v", f"{vol}:/run/secrets:ro", "-e", "I3CM_SHIPPER_SHORT_RETENTION=1", image,
           "/i3cm/i3cm-drone", "--server", "http://kern:8480", "--token-file", "/run/secrets/token")
    seen = set()  # ids of every record of a run seen

    def status():
        p = docker("exec", name, "/i3cm/i3cm-drone", "status", check_rc=False, quiet=True)
        return json.loads(p.stdout) if p.returncode == 0 and p.stdout.strip() else {}

    def logs():
        p = docker("logs", "--tail", "60", name, check_rc=False)
        return (p.stdout + p.stderr)[-2500:]

    def ids(who, query, limit=1000):
        st, r = who.api("GET", f"/v1/types/backup:Run/objects?{query}&limit={limit}")
        need(st == 200, f"list backup:Run ?{query}", r)
        return [x["id"] for x in r]

    def objects(who, idl):
        out = []
        for i in range(0, len(idl), 200):
            st, r = who.api("POST", "/v1/objects/batch", {"ids": idl[i:i + 200]})
            need(st == 200, "batch read", r)
            out += r["objects"]
        return out

    def attrs(o, ty):
        return next((p_["attributes"] for p_ in o.get("parts", []) if p_["type"] == ty), None)

    def runs():
        out = [dict(attrs(o, "backup:Run"), _id=o["id"], _created=o.get("created_at")) for o in objects(ops, ids(ops, "attr=at"))]
        seen.update(r_["_id"] for r_ in out)
        return out

    def changes(tenant, after=0):
        """The change lines of a tenant after a seq, by seq."""
        b_ = http("GET", f"{k.base}/v1/backup/tenants/{tenant}/changes?after={after}&maxRows=100000", tok)[2]
        by = {}
        for l_ in b_.decode(errors="replace").splitlines():
            if l_.startswith("{"):
                v_ = json.loads(l_)
                by.setdefault(v_.get("seq"), []).append(v_)
        return by

    def runs_only(rows):
        """As the drone decides it: a transaction that only wrote or deleted records of runs."""
        touched, rid = set(), set()
        for v_ in rows:
            t_ = v_.get("table")
            if t_ is None:
                continue
            if t_ not in ("object", "object_change", "object_state", "object_room", "object_type", "t_backup_run"):
                return False
            row = v_.get("row") or {}
            i_ = row.get("id") if t_ == "object" else row.get("objectId")
            if t_ == "object_type" and row.get("typeName") != "backup:Run":
                return False
            if t_ == "t_backup_run" or t_ == "object_type" or i_ in seen:
                rid.add(i_)
            touched.add(i_)
        return bool(touched) and touched <= rid

    def written_not_full():
        p_ = docker("logs", name, check_rc=False)
        return sum(1 for l_ in (p_.stdout + p_.stderr).splitlines() if "record of the run written" in l_ and "full=false" in l_)

    def wait(f, what, timeout=150):
        end, v = time.time() + timeout, None
        while time.time() < end:
            v = f()
            if v:
                return v
            if docker("inspect", "-f", "{{.State.Running}}", name, check_rc=False, quiet=True).stdout.strip() != "true":
                break
            time.sleep(3)
        check(False, what, f"{json.dumps(v)[:600] if v is not None else ''} {logs()}")
        return None

    # targets from the objects, the settings' target ignored with a hint
    stv = wait(lambda: (lambda s_: s_ if s_.get("targets") == ["mods"] else None)(status()), "the drone takes its targets from the objects (mods)")
    if stv:
        check(True, "the drone takes its targets from the objects (mods)")
        hints = json.dumps((stv.get("module") or {}).get("hints"))
        check("fromsettings" in hints and "ignored" in hints, "the target of the settings is ignored with a hint", hints[:400])
        check("modlate" in (stv.get("not_ready") or {}), "modlate without keys is not ready", json.dumps(stv.get("not_ready")))
    # a full record with the fields of the type
    full = wait(lambda: [r_ for r_ in runs() if r_.get("target") == "mods" and r_.get("full")], "a full record of mods")
    if full:
        r0 = full[0]
        log(f"the first full record of mods: {json.dumps(r0)[:900]}")
    # a record after shipping: the tenants with every field (shippedAt once complete up to shippedSeq)
    shipped = wait(lambda: [r_ for r_ in runs() if r_.get("target") == "mods" and any(
        t_.get("tenant") == acme.id and t_.get("shippedSeq", 0) > 0 and t_.get("shippedAt") for t_ in r_.get("tenants") or [])],
        "a record of mods after shipping acme")
    if full and shipped:
        r0 = dict(full[0], tenants=shipped[0]["tenants"])
        ten = {t_["tenant"]: t_ for t_ in r0.get("tenants") or []}
        a_ = ten.get(acme.id) or {}
        check(r0.get("drone") == "backup.shipper" and r0.get("set") and r0.get("setStartedAt") and ops.id in ten and acme.id in ten
              and a_.get("name") == "acme" and all(k_ in a_ for k_ in ("shippedSeq", "completeSeq", "shippedAt", "headSeq", "headAt", "redacted", "purged")),
              "the full record names drone, set and every tenant of the scope; a later record gives every field", json.dumps(r0)[:800])
    # the task on the target that is not ready
    def task_of(tid):
        o = objects(ops, [tid])
        return attrs(o[0], "tasks:Task") if o else None
    # `tasks` from 0.7 on leaves a task on a module's object to the module's bearer; where the kernel
    # does not count the drone as one, it attaches none, says so and keeps the alert
    def refused():
        """The drone's lines on a task refused, from its whole log."""
        p = docker("logs", name, check_rc=False)
        return [l_ for l_ in (p.stdout + p.stderr).splitlines() if "refuses the drone a task on backup:Target" in l_]
    task = wait(lambda: task_of(t_late) or (refused() and "reserved"), "a task is attached to modlate (not ready), or refused by tasks")
    reserved = task == "reserved"
    if reserved:
        task = None
        log("tasks reserves the part: " + " | ".join(refused())[:900])
        account = objects(ops, [did])
        check(account and not attrs(account[0], "base:Registered"),
              "tasks refuses only a drone whose account is not registered with its module", json.dumps(account)[:600])
        check(any("tasks.part_reserved" in l_ for l_ in refused()) and task_of(t_late) is None, "tasks refuses the drone the part (tasks.part_reserved), none is attached")
        check(wait(lambda: any("target_not_ready" in json.dumps(r_.get("alerts")) for r_ in runs() if r_.get("target") == "modlate"),
                   "without a task the alert stands in the records of runs"), "without a task the alert stands in the records of runs")
        # a task of the operator's own, for the check of the deletion below
        ops.order([{"op": "attach", "id": t_late, "type": "tasks:Task", "values": {"subject": "by the operator", "status": "open"}},
                   {"op": "link", "reference": "tasks:Task.assignees", "from": t_late, "to": owner_id}],
                  "the operator attaches a task to modlate")
    if task:
        check(task.get("status") == "open" and "not ready" in (task.get("subject") or ""), "the task is open and says why",
              json.dumps(task))
        log(f"task on modlate: {json.dumps(task)}; role {'set' if task.get('role') else 'not set (fallback)'}")
        check("without a role" in logs() or task.get("role") == "backup:owner", "the role or the fallback without it, logged",
              logs()[-600:])
    # progress in acme: further records that are not full
    for i in range(3):
        acme_t = Tenant(k, "acme", k.token("acme"))
        acme_t.create(f"module bench {i}")
        time.sleep(12)
    later = wait(lambda: [r_ for r_ in runs() if r_.get("target") == "mods" and not r_.get("full")], "records that are not full follow progress")
    # the page's list queries; the records seen first may be gone by the retention
    full = sorted((r_ for r_ in runs() if r_.get("target") == "mods" and r_.get("full")), key=lambda r_: r_["at"])[-1:] or full
    st, r = ops.api("GET", "/v1/types/backup:Run/objects?where=" + urllib.parse.quote("full = true") + "&limit=500")
    check(st == 200 and full and any(x["id"] == full[0]["_id"] for x in r), "where=full = true finds the full record", json.dumps(r)[:300])
    all_ids = ids(ops, "attr=at")
    start = "2000-01-01T00:00:00Z"
    q = "attr=at&desc=true&from=" + urllib.parse.quote(start)
    st, p1 = ops.api("GET", f"/v1/types/backup:Run/objects?{q}&limit=2")
    st2, p2 = ops.api("GET", f"/v1/types/backup:Run/objects?{q}&limit=1000&after={p1[-1]['id'] if p1 else ''}")
    paged = [x["id"] for x in p1 + (p2 if st2 == 200 else [])]
    at = {r_["_id"]: r_.get("at") for r_ in runs()}
    ordered = [at.get(i) for i in paged]
    check(st == 200 and st2 == 200 and sorted(paged) == sorted(set(paged)) and set(paged) == set(all_ids)
          and ordered == sorted(ordered, reverse=True),
          "attr=at&from=…&desc=true pages with after, newest first, every record once",
          f"{st} {st2} {len(paged)} of {len(all_ids)} {ordered[:6]}")
    if full:
        st, r = ops.api("DELETE", f"/v1/objects/{full[0]['_id']}?dry_run=true")
        check(st == 200, "DELETE ?dry_run=true of a record: the operator (backup:instanceAdmin) may", json.dumps(r)[:300])
        st, r = owner.api("DELETE", f"/v1/objects/{full[0]['_id']}?dry_run=true")
        log(f"DELETE ?dry_run=true of a record by backup:owner: {st} {json.dumps(r)[:200]}")
        check(st in (403, 404), "DELETE ?dry_run=true of a record: backup:owner may not", f"{st} {json.dumps(r)[:300]}")
    # does a detach need delete on tasks:Task? backup:owner may read and write tasks, not delete them
    if task:
        st, r = owner.api("POST", "/v1/orders", {"ops": [{"op": "detach", "id": t_late, "type": "tasks:Task"}], "dry_run": True})
        log(f"detach of tasks:Task by backup:owner (dry run): {st} {json.dumps(r)[:300]}")
        # tasks 0.7 and later refuse everybody but the module's bearer before the right counts
        t = json.dumps(r)
        check(st in (403, 404, 422) and ("rights.denied" in t and '"delete"' in t or r.get("error_id") == "tasks.part_reserved"),
              "backup:owner may not detach the drone's task (no delete on tasks:Task, or reserved for the module)",
              f"{st} {json.dumps(r)[:300]}")
    if task or reserved:
        # the drone may delete tasks and records of runs, not targets: a target that carries a task
        # is no exception, whatever the kernel asks of a deletion
        st, r = Tenant(k, "ops", tok).api("DELETE", f"/v1/objects/{t_late}?dry_run=true")
        # refused for the right, by the kernel or by the module tasks; not for some other conflict
        check(st in (403, 404, 409, 422) and any(e_ in json.dumps(r) for e_ in ("rights.denied", "tasks.delete_reserved")),
              "the drone may not delete a target that carries a task", f"{st} {json.dumps(r)[:400]}")
        log(f"DELETE ?dry_run=true of a target with a task by the drone: {st} {json.dumps(r)[:300]}")
    if reserved:
        ops.order([{"op": "unlink", "id": t_late, "end": "assignees"}, {"op": "detach", "id": t_late, "type": "tasks:Task"}], "the operator takes the task off again")
    # the fix: keys for modlate; the target runs, the task is detached
    put_secret("secret.s3-credentials", json.dumps({"mods": keys, "modlate": keys, "fromsettings": keys}), 10001, vol=vol)
    name_ = "after the fix modlate runs" + ("" if reserved else " and its task is detached")
    gone = wait(lambda: "modlate" in (status().get("targets") or []) and task_of(t_late) is None, name_, 200)
    if gone:
        check(True, name_)
    # retention: records older than run_retention (1 min) go, the newest full one of a target stays
    if later and full:
        old = {r_["_id"] for r_ in later}
        left = wait(lambda: (lambda now_: now_ if not (old & {r_["_id"] for r_ in now_}) else None)(runs()),
                    "records older than run_retention are deleted", 200)
        p_ = docker("logs", name, check_rc=False)
        log("retention in the drone's log: " + " | ".join(l_ for l_ in (p_.stdout + p_.stderr).splitlines() if "retention" in l_)[-1500:])
        if left:
            check(True, "records older than run_retention are deleted")
            check(any(r_["target"] == "mods" and r_.get("full") for r_ in left), "a full record of mods stays",
                  json.dumps([(r_["target"], r_["full"], r_["at"]) for r_ in left])[:600])
    # what a transaction that wrote one record of a run looks like in the change stream
    st_, _, b_ = http("GET", f"{k.base}/v1/backup/tenants/{ops.id}/changes?after=0&maxRows=100000", tok)
    lines_ = b_.decode(errors="replace").splitlines()
    rid = (full or [{}])[0].get("_id", "")
    seqs = {json.loads(l_).get("seq") for l_ in lines_ if rid and rid in l_ and l_.startswith("{")}
    log("change lines of the transaction of the first record: " + " ".join(l_ for l_ in lines_ if any(f'"seq":{q_}' in l_.replace(" ", "") for q_ in seqs))[:3000])
    # the rows of a deletion as the kernel writes them, and the drone's verdict on them
    if later:
        did_ = later[0]["_id"]
        by = changes(ops.id)
        dels = [q_ for q_, rows in by.items() if any((r_.get("row") or {}).get("objectId") == did_ and r_.get("table") == "object_state"
                                                     and (r_.get("row") or {}).get("deletedAt") for r_ in rows)]
        tables = sorted({r_.get("table") for q_ in dels for r_ in by[q_] if r_.get("table")})
        log(f"tables of the deletion of records: {tables}")
        check(dels and set(tables) <= {"object_change", "object_state", "t_backup_run"} and all(runs_only(by[q_]) for q_ in dels),
              "a deletion of records writes object_change, object_state and rows of the record only (the last from 0.13.0-alpha.2)", f"{dels} {tables}")
    # records and their deletions beget no records: over three passes of the retention, records
    # that are not full come only from other transactions
    s0 = {t_: max(changes(t_) or [0]) for t_ in (ops.id, acme.id)}
    c0 = written_not_full()
    time.sleep(200)
    c1 = written_not_full()
    foreign = sum(1 for t_, q0 in s0.items() for q_, rows in changes(t_, q0).items() if not runs_only(rows))
    check(c1 - c0 == 0 if foreign == 0 else c1 - c0 <= foreign,
          "records of runs and their deletion beget no records (three passes of the retention)",
          f"{c1 - c0} records not full after {foreign} other transactions")
    tenant_target_case(k, acme, did, tok, keys, ca, endpoint, holder_pub, vol, status, runs, wait, reserved)
    docker("stop", "-t", "30", name, check_rc=False, timeout=90)
    k.stop()


def tenant_target_case(k, acme, did, tok, keys, ca, endpoint, holder_pub, vol, status, runs, wait, reserved):
    """A tenant target from the tenant's change stream: the tenant's admin creates target and
    holder in acme; it waits for the operator; with the operator's entry the drone ships acme to
    the fixed prefix; fetch and restore from it; a bucket that does not match the entry; the
    target deleted stops after a last head state."""
    admin = Tenant(k, "acme", k.token("acme"))
    st, r = admin.api("POST", "/v1/modules/backup/activate")
    need(st in (200, 201), "activate the module backup in acme", r)
    st, rooms = admin.api("GET", "/v1/rooms")
    need(st == 200 and "backup" in rooms, "the room backup exists in acme", rooms)
    st, me = admin.api("GET", "/v1/me")
    aid = (me.get("account") or {}).get("id") or me.get("id") or (me.get("_account") or {}).get("id")
    st, a = admin.api("POST", "/v1/assignments", {"profile": "backup:admin", "carrier": aid})
    need(st in (200, 201), "assign backup:admin to acme's admin", {"me": me, "r": a})
    tt = f"{acme.id}/tt"
    # the bucket, made by the operator; a configuration of the same target for fetch
    host = Drone("bench-tt-host", tok, tt, "bench-tt", True, holder_pub, keygen("signing-keygen", "sign-tt.key"), None, ca_file=ca)
    host.endpoint = f"https://localhost:{port_of(f'{PFX}-minio-tls', 443)}"
    host.prefix = f"{acme.id}/tt/"
    host.extra = f'scope = "tenant"\ntenant = "{acme.id}"'
    host.write_config()
    p = sh([SHIPPER, "init-bucket", "--config", host.config, "--target", tt], check_rc=False)
    need(p.returncode == 0, "bucket of the tenant target", p.stderr[-400:])
    policy = json.dumps({"flush": {"max_age": "10s"}, "lock": {"days": 7}})
    r = admin.order([
        {"op": "create", "ref": "h", "room": rooms["backup"], "types": {"backup:Holder": {"name": "acme holder", "recipient": holder_pub}}},
        {"op": "create", "ref": "t", "room": rooms["backup"], "types": {"backup:Target": {
            "name": "tt", "scope": "tenant", "endpoint": endpoint, "bucket": "bench-tt", "policy": policy}}},
        {"op": "link", "reference": "backup:Target.holders", "from": "t", "to": "h"},
    ], "the tenant's admin creates a tenant target and a holder in acme")
    t_tt, holder = r["created"]["t"], r["created"]["h"]
    docs = [admin.create(f"tenant target {i}") for i in range(3)]
    # no entry of the operator yet: a hint, no alert
    w = wait(lambda: (lambda s_: s_ if tt in (s_.get("waiting") or {}) else None)(status()), "the tenant target waits for the operator", 200)
    if w:
        check(tt not in (w.get("not_ready") or {}) and not any(a_.get("target") == tt for a_ in w.get("alerts") or []),
              "the tenant target waits for the operator: a hint, no alert", json.dumps(w)[:800])
    # the operator's entry, with endpoint and bucket
    creds = {"mods": keys, "modlate": keys, "fromsettings": keys, tt: dict(keys, endpoint=endpoint, bucket="bench-tt")}
    put_secret("secret.s3-credentials", json.dumps(creds), 10001, vol=vol)
    st_, _, b_ = http("GET", f"{k.base}/v1/backup/tenants", tok)
    head = next((t_["seq"] for t_ in js(b_)["tenants"] if t_["id"] == acme.id), 0)
    shipped = wait(lambda: [r_ for r_ in runs() if r_.get("target") == tt and any(
        t_.get("tenant") == acme.id and t_.get("shippedSeq", 0) >= head and t_.get("completeSeq", 0) >= head for t_ in r_.get("tenants") or [])],
        "with the operator's entry the drone ships acme to the tenant target", 240)
    if shipped:
        check(all(t_.get("tenant") == acme.id for r_ in runs() if r_.get("target") == tt for t_ in r_.get("tenants") or []),
              "the records of the tenant target name acme only", json.dumps(shipped[-1])[:600])
    # fetch and restore from the fixed prefix <tenant id>/<name>/
    sk = status().get("signing_key")
    host.trusted = [sk] if sk else []
    host.write_config()
    out, rc, rep, err = host.fetch("tt", "--tenant", "acme")
    check(rc == 0, "fetch of acme from the tenant target under its fixed prefix", err[-800:])
    if rc == 0:
        snap = admin.snapshot(docs)
        rc2, _, o = restore(k, out, "--as", "acme=acme-tt", name="tt")
        check(rc2 == 0, "restore of acme from the tenant target", o[-800:])
        if rc2 == 0:
            same("acme restored from the tenant target equals the source", snap, Tenant(k, "acme-tt", k.token("acme-tt")), docs)
    # a bucket the operator's entry does not name
    admin.order([{"op": "update", "id": t_tt, "types": {"backup:Target": {"bucket": "bench-x"}}}], "the tenant's admin changes the bucket")
    nr = wait(lambda: (lambda s_: s_ if "bucket" in ((s_.get("not_ready") or {}).get(tt) or "") else None)(status()),
              "a bucket that does not match the operator's entry: not ready", 200)
    if nr:
        check(any(a_.get("id") == "backup.target_not_ready" and a_.get("target") == tt for a_ in nr.get("alerts") or []),
              "a bucket that does not match the operator's entry: backup.target_not_ready", json.dumps(nr)[:800])
    admin.order([{"op": "update", "id": t_tt, "types": {"backup:Target": {"bucket": "bench-tt"}}}], "the tenant's admin changes the bucket back")
    wait(lambda: tt in (status().get("targets") or []), "the bucket back: the tenant target runs again", 200)

    def sets_info():
        p_ = sh([SHIPPER, "sets", "--config", host.config, "--target", tt], check_rc=False, quiet=True)
        return {s_["set"]: (s_.get("heads_at"), s_.get("objects")) for s_ in js(p_.stdout.encode())} if p_.returncode == 0 else {}

    pause_case(k, admin, did, tok, tt, status, sets_info, wait, reserved)

    # a kernel that protects references: a holder a target names cannot be deleted
    protects = admin.api("GET", f"/v1/objects/{holder}/blockers")[0] == 200
    if protects:
        for q_ in ("?dry_run=true", ""):
            st, e_ = admin.api("DELETE", f"/v1/objects/{holder}{q_}")
            p_ = e_.get("params") or {}
            check(st == 409 and e_.get("error_id") == "object.referenced" and p_.get("total") == 1
                  and [(b_.get("object"), b_.get("target")) for b_ in p_.get("blockers") or []] == [(t_tt, holder)],
                  f"DELETE{q_} of a holder in use is refused and names the target", f"{st} {json.dumps(e_)[:600]}")
    else:
        log("this kernel does not protect references: the case is left out")

    # the target deleted: a last head state, then nothing more
    before = time.time()
    r = admin.api("POST", "/v1/orders", {"ops": [{"op": "delete", "id": t_tt}]})
    check(r[0] in (200, 201), "the tenant's admin deletes the target", json.dumps(r[1])[:400])
    stopped = wait(lambda: (lambda s_: s_ if s_ and tt not in (s_.get("targets") or []) and tt not in (s_.get("waiting") or {}) else None)(status()),
                   "the deleted tenant target is no longer written to", 200)
    if stopped:
        time.sleep(5)
        i1 = sets_info()
        last = max((h_ for h_, _ in i1.values() if h_), default=None)
        check(last is not None and datetime.datetime.fromisoformat(re.sub(r"(\.\d{6})\d+", r"\1", last).replace("Z", "+00:00")).timestamp() >= before - 2,
              "a last head state after the deletion", json.dumps(i1)[:400])
        admin.create("after the deletion")
        time.sleep(25)
        i2 = sets_info()
        check(i1 == i2 and i1, "nothing is written after the last head state", f"{json.dumps(i1)[:300]} {json.dumps(i2)[:300]}")
    # the links of the deleted target: kept or ended by the kernel, the drone follows
    p_ = docker("cp", f"{PFX}-mod-drone:/data/state/discovery.json", os.path.join(WORK, "discovery.json"), check_rc=False)
    if p_.returncode == 0:
        with open(os.path.join(WORK, "discovery.json")) as f:
            found = (json.load(f).get("tenants") or {}).get(acme.id) or {}
        kept = [l_ for l_ in (found.get("links") or {}).values() if l_["target"] == t_tt]
        check(t_tt not in (found.get("targets") or {}) and len(kept) == (1 if protects else 0),
              "the drone keeps the holders of a deleted target exactly when the kernel does", json.dumps(found)[:600])
    else:
        check(False, "the discovery state of the drone can be read", p_.stderr[-300:])
    if protects:
        st, e_ = admin.api("DELETE", f"/v1/objects/{holder}?dry_run=true")
        check(st == 200, "the holder of a deleted target only can be deleted", f"{st} {json.dumps(e_)[:400]}")


def pause_case(k, admin, did, tok, tt, status, sets_info, wait, reserved):
    """`paused` in the drone's base:DroneConfig (kernel 0.13): nothing goes to any target, with an
    alarm and (unless `tasks` refuses the drone one) a task, until it is taken back."""
    st, _, b = http("GET", k.base + "/v1/drones/me", tok)
    if "paused" not in (js(b).get("config") or {}):
        log("this kernel has no switch `paused`: the case is left out")
        return
    ops = Tenant(k, "ops", k.token("ops"))

    def switch(on):
        ops.order([{"op": "update", "id": did, "types": {"base:DroneConfig": {"paused": on}}}], f"paused: {on}")

    def state():
        s_ = status()
        task = (((s_.get("module") or {}).get("targets") or {}).get("mods") or {}).get("task") or ""
        return bool(s_.get("paused")), "backup.paused" in json.dumps(s_.get("alerts")), "paused" in task

    name = "paused: the alarm is open" + ("" if reserved else " and mods carries a task")
    switch(True)
    if not wait(lambda: state() == (True, True, not reserved), name, 200):
        switch(False)  # or the cases after this one meet a drone at rest
        return
    check(True, name)
    i1 = sets_info()
    admin.create("written in the pause")
    time.sleep(75)
    i2 = sets_info()
    check(i1 and i1 == i2 and state()[0], "paused: nothing is written to the target, not even a head state",
          f"{json.dumps(i1)[:300]} {json.dumps(i2)[:300]}")
    switch(False)
    if wait(lambda: state() == (False, False, False) and sets_info() != i2, "taken back: alarm and task end, the target is written again", 200):
        check(True, "taken back: alarm and task end, the target is written again")


# ---------------------------------------------------------------- an explicit transaction


def transaction_case(src, dst, reader, holder_pub, minio):
    """Explicit transactions (kernel 0.13): one of BENCH_TX_FILES documents with contents is not in
    the backup while it is open, comes whole under one seq once it ends, and is restored; one
    rolled back leaves nothing."""
    t = src.init_tenant("txn")
    st, r = t.api("GET", "/v1/transactions")
    if st != 200:
        log(f"this kernel has no explicit transactions ({st}): the case is left out")
        return
    before = t.create("Before", (b"before " + os.urandom(100), "b.bin", "application/octet-stream"), "text before")
    beside = t.create("Beside")
    did, tok = reader("bench-txn", {"tenants": [t.id]})
    d = Drone("bench-txn", tok, "txn", "bench-txn", True, holder_pub, keygen("signing-keygen", "sign-txn.key"), minio)
    sh([SHIPPER, "init-bucket", "--config", d.config, "--target", d.target])
    d.start(src)
    d.caught_up(src, {t.id})

    def seq():
        return next(x["seq"] for x in d.tenants(src) if x["id"] == t.id)

    def begin():
        st_, x = t.api("POST", "/v1/transactions", {"ttl": 3600})
        need(st_ in (200, 201) and x.get("id"), "begin a transaction", x)
        return x["id"]

    def order(tx, ops, what):
        st_, x = t.api("POST", "/v1/orders", {"ops": ops, "transaction": tx})
        need(st_ in (200, 201), what, x)
        return x

    def doc(ref, title, ticket):
        return [{"op": "create", "ref": ref, "types": {DOC: {"title": title}}},
                {"op": "content", "id": ref, "ticket": ticket, "mediaType": "application/octet-stream", "filename": f"{ref}.bin"}]

    # one rolled back
    tx = begin()
    lost = order(tx, doc("a", "Rolled back", t.upload(b"rolled back " + os.urandom(50), "a.bin", "application/octet-stream")),
                 "an order in the transaction")["created"]["a"]
    st, x = t.api("POST", f"/v1/transactions/{tx}/rollback")
    need(st == 200, "roll the transaction back", x)

    # a large one: documents with contents, and an existing object written twice
    t0 = time.time()
    tx = begin()
    order(tx, [{"op": "update", "id": before, "types": {DOC: {"title": "Changed once"}}}], "a change of an existing object")
    made, hashes = [], {}
    with concurrent.futures.ThreadPoolExecutor(8) as pool:
        for i in range(0, TX_FILES, 100):
            datas = [b"file %d " % n + os.urandom(2000) for n in range(i, min(i + 100, TX_FILES))]
            tickets = list(pool.map(lambda x_: t.upload(x_, "f.bin", "application/octet-stream"), datas))
            ops = [o for n, tk in enumerate(tickets) for o in doc(f"f{n}", f"File {i + n}", tk)]
            created = order(tx, ops, "an order of many documents")["created"]
            for n, x_ in enumerate(datas):
                made.append(created[f"f{n}"])
                hashes[created[f"f{n}"]] = sha(x_)
    order(tx, [{"op": "update", "id": before, "types": {DOC: {"title": "Changed twice"}}}], "a second change of it")
    log(f"transaction: {len(made)} documents written in {time.time() - t0:.0f}s")

    # open: the backup goes on without it
    t.update(beside, title="Beside, changed")
    d.caught_up(src, {t.id})
    s_open = seq()
    snap_open = t.snapshot([before, beside])
    raw = b"\n".join(route_lines(src, tok, t.id))
    seen = [o for o in [lost, *made] if o.encode() in raw]
    check(not seen and b"Changed once" not in raw and b"Changed twice" not in raw,
          "nothing of an open or a rolled back transaction is in the change stream", seen[:3])
    out, rc, rep, err = d.fetch("txn_open")
    rcv, ov = verify_export(out)
    check(rc == 0 and rcv == 0, "fetch and verify-export while the transaction is open", f"{rc} {rcv} {err[-300:]} {ov[-300:]}")
    rc, report, o = restore(dst, out, "--as", "txn=txn-open", name="txn_open")
    check(rc == 0, "restore of the state while the transaction was open", o[-400:])
    to = Tenant(dst, "txn-open", dst.token("txn-open"))
    same("the state while it was open equals the source then", snap_open, to, [before, beside])
    st, x = to.api("PATCH", f"/v1/objects/{before}", {"types": {DOC: {"title": "Free again"}}})
    check(st == 200, "the object the transaction held can be written on the restored instance", x)

    # ended: all of it under one seq
    t0 = time.time()
    st, x = t.api("POST", f"/v1/transactions/{tx}/end", {})
    need(st in (200, 201), "end the transaction", x)
    st, x = t.api("GET", f"/v1/transactions/{tx}")
    s_end = x.get("seq")
    need(x.get("state") == "committed" and s_end, "the transaction is committed with a seq", x)
    log(f"transaction: ended in {time.time() - t0:.0f}s under seq {s_end}")
    t0 = time.time()
    d.caught_up(src, {t.id}, timeout=1800)
    rss = peak_rss_mib(d.proc.pid)
    log(f"transaction: shipped in {time.time() - t0:.0f}s, peak RSS {rss:.0f} MiB")
    check(rss <= RSS_MAX_MIB, f"shipping a transaction of {len(made)} documents stays within {RSS_MAX_MIB} MiB", f"{rss:.0f} MiB")
    d.stop()
    by = {}
    for l in route_lines(src, tok, t.id):
        v = json.loads(l)
        oid = (v.get("row") or {}).get("objectId") or ((v.get("row") or {}).get("id") if v.get("table") == "object" else None)
        by.setdefault(oid, set()).add(v.get("seq"))
    # texts and derived data of the kernel's own may follow later, never before the end
    early = [o for o in made if min(by.get(o) or {0}) != s_end]
    check(s_end > s_open and not early, "every document of the transaction comes first under the seq of its end",
          f"end {s_end}, open {s_open}, {[(o, sorted(by.get(o) or [])) for o in early[:3]]}")
    check(lost not in by, "nothing of the transaction rolled back follows later")
    out = os.path.join(WORK, "exports", "txn")
    rc, so, se, frss = run_measured([SHIPPER, "fetch", "--config", d.config, "--target", d.target, "--identities", HOLDER_KEY, "--out", out])
    rcv, ov = verify_export(out)
    check(rc == 0 and rcv == 0 and frss <= RSS_MAX_MIB, f"fetch of the transaction, verified, within {RSS_MAX_MIB} MiB",
          f"{rc} {rcv} {frss:.0f} MiB {se[-300:]} {ov[-300:]}")
    log(f"transaction: fetch peak RSS {frss:.0f} MiB, lines {len(export_lines(out, t.id))}")
    t0 = time.time()
    sample = [before, beside, *made[:20], *made[-20:]]
    snap = t.snapshot(sample)
    rc, report, o = restore(dst, out, "--as", "txn=txn-r", name="txn")
    check(rc == 0, "restore of the transaction", o[-400:])
    log(f"transaction: restored in {time.time() - t0:.0f}s")
    tr = Tenant(dst, "txn-r", dst.token("txn-r"))
    same("the restored transaction equals the source (versions, contents)", snap, tr, sample)

    def right(oid):
        c, _, body = tr.raw(f"/v1/objects/{oid}/content")
        return c == 200 and sha(body) == hashes[oid]
    with concurrent.futures.ThreadPoolExecutor(8) as pool:
        wrong = [o_ for o_, ok in zip(made, pool.map(right, made)) if not ok]
    check(not wrong, f"all {len(made)} contents of the transaction are there with their hashes", f"{len(wrong)} wrong: {wrong[:3]}")


# ---------------------------------------------------------------- clones


def clone_case(src, dst, reader, holder_pub, minio):
    """Cloned objects (kernels with the feature `clone`): a clone shares its content with its
    source by the hash and links to it. A redaction of the source must not take the content from
    the clone, neither in the set nor in an export, whether the drone had shipped it or not."""
    st, _, v = http("GET", src.base + "/v1/version")
    need(st == 200, "the kernel names its features", js(v))
    if "clone" not in (js(v).get("features") or []):
        log("this kernel has no clone operation: the case is left out")
        return
    t = src.init_tenant("clones")

    def clone(oid, title=None):
        op = {"op": "clone", "id": oid, "ref": "c"}
        if title:
            op["types"] = {DOC: {"title": title}}
        return t.order([op], f"clone {oid}")["created"]["c"]

    new = b"removed\n"

    def redact(oid):
        body = {"object": oid, "reason": "bench redaction",
                "attributes": {f"{DOC}.title": "xxx", f"{DOC}.contentHash": f"sha256:{sha(new)}"}, "texts": {TEXT: "xxx"},
                "content": {"ticket": t.upload(new, "removed.txt", "text/plain"), "deleteBlob": True,
                            "mediaType": "text/plain", "filename": "removed.txt"}}
        st_, x = src.op("POST", f"/v1/operator/tenants/{t.id}/redact", body)
        need(st_ == 200, "redact the source of a clone", x)

    def content(who, oid):
        c, _, b = who.raw(f"/v1/objects/{oid}/content")
        return sha(b) if c == 200 else c

    def redacted(who, oid):
        """Every version with a content shows the replacement, and the old title is gone."""
        c, _, b = who.raw(f"/v1/objects/{oid}/versions?limit=1000")
        vs = js(b) if isinstance(js(b), list) else js(b).get("versions", [])
        got = []
        for v_ in vs:
            c2, o_ = who.api("GET", f"/v1/objects/{oid}?at={v_['version']}")
            if c2 == 200 and o_.get("content"):
                c3, _, cb = who.raw(f"/v1/objects/{oid}/content?at={v_['version']}")
                got.append(c3 == 200 and sha(cb) == sha(new) and [x["attributes"].get("title") for x in o_["parts"] if x["type"] == DOC] == ["xxx"])
        return c == 200 and bool(got) and all(got)

    def source_of(who, oid):
        c, x = who.api("GET", f"/v1/objects/{oid}/ends/clonedFrom")
        return c == 200 and x

    datas = [b"early " + os.urandom(3000), b"late " + os.urandom(3000)]
    early = t.create("Early", (b"first version", "e.bin", "application/octet-stream"), "text of early")
    t.update(early, content=(datas[0], "e.bin", "application/octet-stream"))
    c1 = clone(early, "Clone of early")
    c2 = clone(c1)
    did, tok = reader("bench-clone", {"tenants": [t.id]})
    d = Drone("bench-clone", tok, "clones", "bench-clone", True, holder_pub, keygen("signing-keygen", "sign-clone.key"), minio)
    sh([SHIPPER, "init-bucket", "--config", d.config, "--target", d.target])
    d.start(src)
    d.caught_up(src, {t.id})
    d.stop()
    # while the drone stands: one more pair, and both sources are redacted
    late = t.create("Late", (datas[1], "l.bin", "application/octet-stream"), "text of late")
    c3 = clone(late, "Clone of late")
    redact(early)
    redact(late)
    want = {c1: sha(datas[0]), c2: sha(datas[0]), c3: sha(datas[1])}
    need(all(content(t, o) == h for o, h in want.items()), "the kernel keeps the contents of the clones", {o: content(t, o) for o in want})
    need(redacted(t, early) and redacted(t, late), "the redaction replaced the contents of the sources in every version")
    ids = [early, late, *want]
    snap = t.snapshot(ids)
    links = {o: source_of(t, o) for o in want}
    need(all(s_ in json.dumps(links[o]) for o, s_ in ((c1, early), (c2, c1), (c3, late))), "every clone names its source", links)
    d.start(src)
    d.caught_up(src, {t.id})
    d.stop()
    out, rc, rep, err = d.fetch("clones")
    rcv, ov = verify_export(out)
    check(rc == 0 and rep.get("ok") and rcv == 0, "fetch of clones whose sources were redacted, verified",
          f"{rc} {rcv} {json.dumps(rep)[:400]} {err[-300:]} {ov[-300:]}")
    check(all(os.path.exists(blob_file(out, sha(x))) for x in datas), "the export holds the contents the clones still have")
    rc, report, o = restore(dst, out, "--as", "clones=clones-r", name="clones")
    check(rc == 0, "restore of the clones", o[-600:])
    r = Tenant(dst, "clones-r", dst.token("clones-r"))
    same("the restored clones and sources equal the source (versions, contents, texts)", snap, r, ids)
    got = {o_: content(r, o_) for o_ in want}
    check(got == want, "every clone has its content after the redaction of its source", got)
    check(redacted(r, early) and redacted(r, late), "the restored sources carry the replacement in every version")
    back = {o_: source_of(r, o_) for o_ in want}
    check(all(s_ in json.dumps(back[o_]) for o_, s_ in ((c1, early), (c2, c1), (c3, late))), "every restored clone names its source", back)


# ---------------------------------------------------------------- an upgrade within a set


def upgrade_case(dst, holder_pub, minio):
    """A set begun under an earlier kernel (BENCH_UPGRADE_FROM) goes on under this one. The upgrade
    to 0.13 marks the rows of objects deleted before it in place, which no change stream shows; a
    unique value freed by that and given away again must not stop the restore."""
    docker("exec", f"{PFX}-pg", "psql", "-U", "postgres", "-c", "CREATE DATABASE upg")
    k = Kernel("upg", "upg", image=UPGRADE_FROM)
    drones = []
    try:
        upgrade_steps(k, drones, dst, holder_pub, minio)
    finally:
        for d in drones:
            d.stop()
        k.stop()


def upgrade_steps(k, drones, dst, holder_pub, minio):
    k.start()
    v_old = js(http("GET", k.base + "/v1/version")[2]).get("version")
    kops = k.init_tenant("ops", operator=True)
    t = k.init_tenant("upg")

    def group(who, name):
        st_, r_ = who.api("POST", "/v1/orders", {"ops": [{"op": "create", "ref": "g", "types": {"base:Group": {"name": name}}}]})
        return st_, r_, (r_.get("created") or {}).get("g")

    doc = t.create("Before the upgrade", (b"before " + os.urandom(100), "b.bin", "application/octet-stream"), "text before")
    gone = {}
    for name in ("Taken again", "Left free"):
        st, r, gone[name] = group(t, name)
        need(st in (200, 201), f"create the group {name}", r)
        st, r = t.api("DELETE", f"/v1/objects/{gone[name]}")
        need(st == 200, f"delete the group {name}", r)
    st, r, _ = group(t, "Taken again")
    need(st not in (200, 201) and "value.not_unique" in json.dumps(r), f"kernel {v_old} keeps the unique value of a deleted object taken", r)

    st, r = kops.api("POST", "/v1/drones", {"name": "bench-upg", "profiles": ["base:backupReader"], "ttl": 30})
    need(st in (200, 201), "drone account bench-upg", r)
    did = r.get("id") or r.get("drone", {}).get("id")
    tok = r["token"]["token"] if isinstance(r.get("token"), dict) else r["token"]
    st, r = k.op("PUT", f"/v1/operator/backup-scopes/{did}", {"tenants": [t.id]})
    need(st == 200, "scope of bench-upg", r)
    d = Drone("bench-upg", tok, "upg", "bench-upg", True, holder_pub, keygen("signing-keygen", "sign-upg.key"), minio)
    drones.append(d)
    sh([SHIPPER, "init-bucket", "--config", d.config, "--target", d.target])
    d.start(k)
    before = d.caught_up(k, {t.id})["cur"]
    d.stop()

    k.stop()
    k.image = KERNEL_IMAGE
    k.start()
    v_new = js(http("GET", k.base + "/v1/version")[2]).get("version")
    log(f"upgrade: {v_old} -> {v_new}")
    t = Tenant(k, "upg", t.token)
    st, r, again = group(t, "Taken again")
    if not check(st in (200, 201), "after the upgrade the value of the deleted object is free", r):
        return
    t.update(doc, title="After the upgrade", content=(b"after " + os.urandom(100), "b.bin", "application/octet-stream"))
    d.start(k)
    after = d.caught_up(k, {t.id})["cur"]
    d.stop()
    a_, b_ = before["chains"][t.id]["shipped_seq"], after["chains"][t.id]["shipped_seq"]
    check(before.get("set") and before.get("set") == after.get("set") and b_ > a_, "the drone goes on with the same set after the upgrade",
          f"{before.get('set')} seq {a_} -> {after.get('set')} seq {b_}")

    out, rc, rep, err = d.fetch("upg")
    rcv, ov = verify_export(out)
    check(rc == 0 and rcv == 0, "fetch and verify-export of the set across the upgrade", f"{rc} {rcv} {err[-300:]} {ov[-300:]}")
    rows = [v["row"] for v in map(json.loads, export_lines(out, t.id))
            if v.get("op") == "opened" and (v.get("row") or {}).get("objectId") in gone.values() and v.get("table") == "t_base_group"]
    check(len(rows) >= 2 and not any(x.get("deletedAt") for x in rows), "the set holds the rows of the deleted objects as before the upgrade",
          json.dumps(rows)[:500])
    snap = t.snapshot([doc, again, *gone.values()])
    rc, report, o = restore(dst, out, "--as", "upg=upg-r", name="upg")
    if not check(rc == 0, "restore of a set across the upgrade, its unique value in use again", f"exit {rc} {o[-600:]}"):
        return
    tr = Tenant(dst, "upg-r", dst.token("upg-r"))
    same("the tenant restored across the upgrade equals the source", snap, tr, [doc, again, *gone.values()])
    st, r, _ = group(tr, "Taken again")
    check(st not in (200, 201) and "value.not_unique" in json.dumps(r), "the value in use is taken on the restored tenant", f"{st} {r}")
    st, r, _ = group(tr, "Left free")
    check(st in (200, 201), "the value nobody took again is free on the restored tenant", f"{st} {r}")


# ---------------------------------------------------------------- a large content


def large_case(src, dst, reader, holder_pub, minio):
    """One content of BENCH_LARGE_MIB (256 MiB): shipped, fetched and restored, with the peak
    resident memory of the shipper's drone and of fetch held to BENCH_RSS_MAX_MIB."""
    big_t = src.init_tenant("big")
    data = os.urandom(LARGE_MIB << 20)
    want = sha(data)
    oid = big_t.create("Large", (data, "large.bin", "application/octet-stream"))
    del data
    _, tok = reader("bench-l", {"tenants": [big_t.id]})
    l = Drone("bench-l", tok, "large", "bench-l", True, holder_pub, keygen("signing-keygen", "sign-l.key"), minio)
    sh([SHIPPER, "init-bucket", "--config", l.config, "--target", l.target])
    t0 = time.time()
    l.start(src)
    l.caught_up(src, {big_t.id}, timeout=900)
    rss = peak_rss_mib(l.proc.pid)
    log(f"large content: shipped in {time.time() - t0:.0f}s, peak RSS {rss} MiB")
    l.stop()
    check(rss is not None and rss <= RSS_MAX_MIB, f"shipping {LARGE_MIB} MiB keeps the drone's peak memory within {RSS_MAX_MIB} MiB",
          f"{rss} MiB")
    out = os.path.join(WORK, "exports", "large")
    rc, so, se, frss = run_measured([SHIPPER, "fetch", "--config", l.config, "--target", l.target, "--identities", HOLDER_KEY,
                                     "--out", out, "--tenant", "big"])
    log(f"large content: fetch peak RSS {frss:.0f} MiB")
    p = blob_file(out, want)
    check(rc == 0 and os.path.exists(p) and os.path.getsize(p) == LARGE_MIB << 20,
          f"fetch brings the {LARGE_MIB} MiB content back", f"exit {rc} {se[-400:]}")
    check(frss <= RSS_MAX_MIB, f"fetch of {LARGE_MIB} MiB stays within {RSS_MAX_MIB} MiB", f"{frss:.0f} MiB")
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(8 << 20), b""):
            h.update(chunk)
    check(h.hexdigest() == want, "the fetched content has its hash")
    rc, report, o = restore(dst, out, "--as", "big=big-r", name="large")
    check(rc == 0, "restore of the large content", o[-400:])
    br = Tenant(dst, "big-r", dst.token("big-r"))
    c, _, body = br.raw(f"/v1/objects/{oid}/content")
    check(c == 200 and sha(body) == want, "the restored content has its hash", c)


# ---------------------------------------------------------------- the bench


def main():
    global HOLDER_KEY, OP_ENV
    os.makedirs(os.path.join(WORK, "secrets"), mode=0o700)
    os.makedirs(os.path.join(WORK, "exports"), mode=0o700)
    log(f"bench {PFX}, work {WORK}, kernel image {KERNEL_IMAGE}")
    docker("network", "create", "--label", LABEL, NET)
    volume("secrets")
    OP_ENV = env_file("kernel.env", {"I3CM_OPERATOR_TOKEN": OP_TOKEN})

    # ---- infrastructure
    put_secret("pg-password", PG_PW, 999)
    docker("run", "-d", "--name", f"{PFX}-pg", "--network", NET, "--label", LABEL, "-v", f"{SECRETS}:/run/bench:ro",
           "-e", "POSTGRES_PASSWORD_FILE=/run/bench/pg-password", "-e", "POSTGRES_DB=src", "--tmpfs", "/var/lib/postgresql/data",
           PG_IMAGE)
    ok = 0
    for _ in range(90):
        if docker("exec", f"{PFX}-pg", "psql", "-U", "postgres", "-d", "src", "-Atc", "SELECT 1", check_rc=False, quiet=True).returncode == 0:
            ok += 1
            if ok >= 3:
                break
        time.sleep(1)
    need(ok >= 3, "PostgreSQL answers", docker("logs", "--tail", "20", f"{PFX}-pg", check_rc=False).stderr[-1500:])
    docker("exec", f"{PFX}-pg", "psql", "-U", "postgres", "-c", "CREATE DATABASE dst")
    mu, mp = secrets.token_hex(8), secrets.token_hex(16)
    for n, v in (("minio-user", mu), ("minio-password", mp)):
        fd = os.open(os.path.join(WORK, "secrets", n), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as f:
            f.write(v)
    docker("run", "-d", "--name", f"{PFX}-minio", "--network", NET, "--label", LABEL, "--user", "0",
           "--env-file", env_file("minio.env", {"MINIO_ROOT_USER": mu, "MINIO_ROOT_PASSWORD": mp}),
           "--tmpfs", "/data", "-p", "127.0.0.1::9000", MINIO_IMAGE, "server", "/data", "--address", ":9000")
    minio = f"http://127.0.0.1:{port_of(f'{PFX}-minio', 9000)}"
    ready = False
    for _ in range(60):
        try:
            if http("GET", minio + "/minio/health/ready", timeout=3)[0] == 200:
                ready = True
                break
        except Exception:
            pass
        time.sleep(1)
    need(ready, "MinIO answers", docker("logs", "--tail", "20", f"{PFX}-minio", check_rc=False).stderr[-1500:])

    if UPGRADE_FROM and docker("image", "inspect", UPGRADE_FROM, check_rc=False, quiet=True).returncode != 0:
        docker("pull", UPGRADE_FROM)  # a wrong name ends the run here, not in the last cases

    src, dst = Kernel("src", "src"), Kernel("dst", "dst")
    src.start()
    dst.start()

    # ---- tenants and readers on the source
    ops = src.init_tenant("ops", operator=True)
    acme = src.init_tenant("acme")
    beta = src.init_tenant("beta")
    st, ty = acme.api("GET", f"/v1/types/{DOC}")
    need(st == 200, f"type {DOC} in a new tenant", ty)

    def reader(name, scope):
        st, d = ops.api("POST", "/v1/drones", {"name": name, "profiles": ["base:backupReader"], "ttl": 30})
        need(st in (200, 201), f"drone account {name}", d)
        did = d.get("id") or d.get("drone", {}).get("id")
        tok = d["token"]["token"] if isinstance(d.get("token"), dict) else d["token"]
        st, s = src.op("PUT", f"/v1/operator/backup-scopes/{did}", scope)
        need(st == 200, f"scope of {name}", s)
        return did, tok

    _, tok_a = reader("bench-a", {"allTenants": True})
    _, tok_b = reader("bench-b", {"tenants": [acme.id, beta.id]})

    HOLDER_KEY, holder_pub = keygen("holder-keygen", "holder.key")
    sig_a = keygen("signing-keygen", "sign-a.key")
    sig_b = keygen("signing-keygen", "sign-b.key")
    a = Drone("bench-a", tok_a, "inhouse", "bench-a", True, holder_pub, sig_a, minio)
    b = Drone("bench-b", tok_b, "plain", "bench-b", False, holder_pub, sig_b, minio)
    for d in (a, b):
        sh([SHIPPER, "init-bucket", "--config", d.config, "--target", d.target])
        need(sh([SHIPPER, "probe-lock", "--config", d.config, "--target", d.target], check_rc=False).returncode == 0,
             f"Object Lock on {d.bucket}")

    # ---- case 1: seed, several transactions, contents (shared, replaced, large, deleted)
    shared = b"shared content of two tenants\n" * 50
    pdf_old = b"%PDF-1.4 invoice R, recipient Alice Example, 4711 EUR\n" + os.urandom(2000)
    big = os.urandom(6 * 1024 * 1024 + 12345)
    x = acme.create("X first", (b"x v1 " + os.urandom(300), "x.bin", "application/octet-stream"), "x text v1")
    st, xo = acme.api("GET", f"/v1/objects/{x}")
    need(st == 200 and TEXT in json.dumps(xo.get("texts")), f"a document carries the text {TEXT}", xo.get("texts"))
    y = acme.create("Y shared", (shared, "s.txt", "text/plain"))
    z = acme.create("Z to delete", (b"z " + os.urandom(100), "z.bin", "application/octet-stream"))
    r = acme.create("Invoice R to Alice Example", (pdf_old, "r.pdf", "application/pdf"), "R says Alice Example owes 4711")
    q = acme.create("Invoice Q to Bob Example", (b"%PDF q " + os.urandom(500), "q.pdf", "application/pdf"))
    st, fr = acme.api("POST", f"/v1/objects/{q}/freeze", {})
    need(st == 200, "freeze Q", fr)
    p_ = acme.create("P to purge", (b"p secret " + os.urandom(400), "p.bin", "application/octet-stream"))
    lg = acme.create("L large", (big, "large.bin", "application/octet-stream"))
    acme.update(x, title="X second", content=(b"x v2 " + os.urandom(300), "x.bin", "application/octet-stream"))
    acme.update(x, text="x text v2")
    st, de = acme.api("DELETE", f"/v1/objects/{z}")
    need(st == 200, "delete Z", de)
    b1 = beta.create("B1 shared", (shared, "s.txt", "text/plain"), "beta text")
    b2 = beta.create("B2 first", (b"b2 v1 " + os.urandom(200), "b2.bin", "application/octet-stream"))
    for i in range(2, 6):
        beta.update(b2, title=f"B2 v{i}", content=(f"b2 v{i} ".encode() + os.urandom(200), "b2.bin", "application/octet-stream"))
    acme_ids = [x, y, z, r, q, p_, lg]
    beta_ids = [b1, b2]

    s1 = {t["id"]: t for t in a.tenants(src)}
    S1, T1 = s1[acme.id]["seq"], s1[acme.id]["lastSeqAt"]
    snap_acme_s1 = acme.snapshot(acme_ids)
    log(f"acme at S1 = {S1} ({T1}), beta at {s1[beta.id]['seq']}")

    # ---- case 2: two drones ship
    a.start(src)
    b.start(src)
    st_a = a.caught_up(src, {acme.id, beta.id})
    st_b = b.caught_up(src, {acme.id, beta.id})
    heads_a1 = st_a["cur"]["heads_n"]
    check(heads_a1 > 0 and st_b["cur"]["heads_n"] > 0, "both drones wrote signed head states",
          f"a {heads_a1}, b {st_b['cur']['heads_n']}")
    check(ops.id in st_a["cur"]["chains"] and ops.id not in st_b["cur"]["chains"], "scopes: drone a reads every tenant, drone b only its list",
          f"a {sorted(st_a['cur']['chains'])} b {sorted(st_b['cur']['chains'])}")

    # drone b stands while more changes come (X changes after S1)
    b.stop()
    time.sleep(2)
    acme.update(x, title="X third after S1")
    acme.update(y, title="Y renamed")
    beta.update(b1, title="B1 renamed")
    s2 = {t["id"]: t for t in a.tenants(src)}
    S2 = s2[acme.id]["seq"]
    snap_acme_s2 = acme.snapshot(acme_ids)
    snap_beta_s2 = beta.snapshot(beta_ids)
    st_a = a.caught_up(src, {acme.id, beta.id})
    check(st_a["cur"]["heads_n"] > heads_a1, "drone a: head states advance with new transactions",
          f"{heads_a1} -> {st_a['cur']['heads_n']}")
    check(b.status()["cur"]["chains"][acme.id]["shipped_seq"] < S2, "drone b stood still meanwhile")
    b.start(src)
    st_b = b.caught_up(src, {acme.id, beta.id})
    # the kernel's own background work (module schedules) may add transactions meanwhile: both
    # are compared at one kernel state
    st_a = a.caught_up(src, {acme.id, beta.id})
    s2 = {t["id"]: t for t in a.tenants(src)}
    st_b = b.caught_up(src, {acme.id, beta.id})
    st_a = a.caught_up(src, {acme.id, beta.id})
    ca, cb = st_a["cur"]["chains"], st_b["cur"]["chains"]
    check(all(ca[t]["shipped_seq"] >= s2[t]["seq"] and cb[t]["shipped_seq"] >= s2[t]["seq"] for t in (acme.id, beta.id)),
          "both targets reach the kernel's seq per tenant", f"a {[(ca[t]['shipped_seq']) for t in (acme.id, beta.id)]} "
          f"b {[(cb[t]['shipped_seq']) for t in (acme.id, beta.id)]} kernel {[s2[t]['seq'] for t in (acme.id, beta.id)]}")
    log(f"acme at S2 = {S2}")

    # 401: a token the kernel refuses ends a round with exit 4
    bad = Drone("bench-bad", "not-a-token", "inhouse", "bench-a", True, holder_pub, sig_a, minio)
    p = bad.once(src)
    check(p.returncode == 4, "a refused token ends the shipper with exit 4", f"exit {p.returncode}: {p.stderr[-300:]}")

    # ---- case 3: fetch everything, verify, restore one tenant under its id, compare
    s_ship = s2  # the kernel's seq per tenant both drones reached
    d_all, rc, rep, err = a.fetch("all")
    check(rc == 0 and rep.get("ok"), "fetch of every tenant from the encrypted target", f"exit {rc} {json.dumps(rep)[:600]} {err[-600:]}")
    rc, out = verify_export(d_all)
    check(rc == 0, "verify-export --complete", out[-800:])
    for t in (acme, beta):
        ex = [(l, json.loads(l)) for l in export_lines(d_all, t.id)]
        rt = [(l, json.loads(l)) for l in route_lines(src, tok_a, t.id)]
        last = ex[-1][1]["seq"] if ex else 0
        check(last >= s_ship[t.id]["seq"], f"export of {t.name} reaches the seq the drones shipped",
              f"export ends at {last}, shipped {s_ship[t.id]['seq']}")
        beyond = [j["txn"] for _, j in rt if j["seq"] > last and "txn" in j]
        check(all(h.get("function") in BACKGROUND for h in beyond),
              f"{t.name}: after the export's state only the kernel's background transactions",
              json.dumps([(h["seq"], h.get("function"), h.get("module")) for h in beyond])[:800])
        rt_all = rt
        rt = [(l, j) for l, j in rt if j["seq"] <= last]
        ex_ns = [l for l, j in ex if j.get("op") != "state"]
        rt_ns = [l for l, j in rt if j.get("op") != "state"]
        first = next((i for i, (u, v) in enumerate(zip(ex_ns, rt_ns)) if u != v), None)
        check(ex_ns == rt_ns, f"export of {t.name} equals the changes route byte for byte (rows state apart)",
              f"{len(ex_ns)} vs {len(rt_ns)} lines; first difference at {first}: "
              f"{(ex_ns[first][:300] if first is not None else b'')!r} / {(rt_ns[first][:300] if first is not None else b'')!r}")
        # A state row moves to the transaction that writes it last: the route holds each where it
        # is now, the export also where it was when read. Every state row of the route must lie in
        # the export as it is; the export may hold older places of the same row besides.
        canon = lambda j: json.dumps(j, sort_keys=True)
        ex_st = Counter(canon(j) for _, j in ex if j.get("op") == "state")
        rt_st = Counter(canon(j) for _, j in rt if j.get("op") == "state")
        missing = rt_st - ex_st
        check(not missing, f"export of {t.name} holds every state row of the route",
              f"{sum(rt_st.values())} in the route, {sum(missing.values())} missing: {list(missing)[:3]}")
        # ... and nothing else: each state row of the export is one of the route's, at an older
        # place at most (the same row with another seq)
        unseq = lambda j: canon({k: v for k, v in j.items() if k != "seq"})
        rt_rows = {unseq(j) for _, j in rt_all if j.get("op") == "state"}
        foreign = [canon(j) for _, j in ex if j.get("op") == "state" and unseq(j) not in rt_rows]
        check(not foreign, f"export of {t.name}: every state row is one of the route's",
              f"{len(foreign)} rows the route does not hold: {foreign[:3]}")
    with open(os.path.join(d_all, "tenants.json")) as f:
        tj = json.load(f)
    names = sorted(t.get("name") for t in tj.get("tenants", []))
    check(names == ["acme", "beta", "ops"], "tenants.json names the three tenants", names)
    # the operator tenant first, as for a whole instance: into an instance that has none it comes
    # back as the operator tenant, under its id
    rc, report, out = restore(dst, d_all, "--tenant", "ops", name="ops")
    tr = tenant_report(report, "ops")
    if check(rc == 0 and tr.get("operator") is True and not tr.get("error"),
             "restore --tenant ops: the operator tenant comes back as such into an instance without one",
             f"exit {rc} operator {tr.get('operator')} {json.dumps(tr.get('error'))[:300]} {out[-600:]}"):
        dst_ops = Tenant(dst, "ops", dst.token("ops"))
        check(dst_ops.id == ops.id, "the operator tenant keeps its id")
        st, dl = dst_ops.api("GET", "/v1/drones")
        names = sorted(d.get("name", "") for d in (dl if isinstance(dl, list) else dl.get("drones", [])))
        check(st == 200 and any("bench-a" in n for n in names), "its drone accounts came back with it", f"{st} {names}")
    else:
        dst_ops = dst.init_tenant("ops", operator=True)
    rc, report, out = restore(dst, d_all, "--tenant", "beta", name="beta")
    check(rc == 0, "restore --tenant beta (same id) into another instance", out[-800:])
    beta_d = Tenant(dst, "beta", dst.token("beta"))
    check(beta_d.id == beta.id, "beta keeps its id")
    same("beta restored equals the source (every version, contents, texts)", snap_beta_s2, beta_d, beta_ids)

    # ---- case 3b: two phases from the plain target, under a new name, while a drone with
    # allTenants runs on the restore target
    st, dc = dst_ops.api("POST", "/v1/drones", {"name": "bench-c", "profiles": ["base:backupReader"], "ttl": 30})
    need(st in (200, 201), "drone account bench-c on the restore target", dc)
    st, sc = dst.op("PUT", f"/v1/operator/backup-scopes/{dc['id']}", {"allTenants": True})
    need(st == 200, "scope of bench-c", sc)
    cdr = Drone("bench-c", dc["token"]["token"] if isinstance(dc.get("token"), dict) else dc["token"], "restored", "bench-c",
                False, holder_pub, keygen("signing-keygen", "sign-c.key"), minio)
    sh([SHIPPER, "init-bucket", "--config", cdr.config, "--target", cdr.target])
    cdr.start(dst)
    d_fast, rc, rep, err = b.fetch("fast", "--phase", "rows", "--tenant", "acme")
    check(rc == 0, "fetch --phase rows --tenant acme (plain target)", f"exit {rc} {err[-600:]}")
    check(not os.path.isdir(os.path.join(d_fast, "blobs")) or not any(os.scandir(os.path.join(d_fast, "blobs"))),
          "phase rows fetched no contents")
    rc, report, out = restore(dst, d_fast, "--phase", "rows", "--as", "acme=acme-fast", name="fast-rows")
    check(rc == 0, "restore --phase rows --as acme=acme-fast", out[-800:])
    fast = Tenant(dst, "acme-fast", dst.token("acme-fast"))
    st, obj = fast.api("GET", f"/v1/objects/{x}")
    check(st == 200 and obj["parts"][0]["attributes"].get("title") == "X third after S1", "after rows the objects are there", obj)
    c, hd, body = fast.raw(f"/v1/objects/{x}/content")
    check(c == 503 and b"content.not_restored" in body and any(k.lower() == "retry-after" for k in hd), "after rows a content answers 503 content.not_restored with Retry-After",
          f"{c} {hd} {body[:200]!r}")
    # the drone of the restore target reads the new tenant whole, as a new chain from seq 1, and
    # waits for the contents not restored yet
    want = {t["id"]: t["seq"] for t in cdr.tenants(dst)}.get(fast.id, 0)
    ch, end = {}, time.time() + 90
    while time.time() < end:
        ch = ((cdr.status().get("cur") or {}).get("chains") or {}).get(fast.id) or {}
        if ch.get("shipped_seq", 0) >= want:
            break
        time.sleep(1)
    alerts = list((cdr.status().get("alerts") or {}).keys())
    check(ch.get("shipped_seq", 0) >= want > 0 and ch.get("complete_seq", 0) < ch.get("shipped_seq", 0),
          "the restore target's drone reads acme-fast whole, contents still pending", json.dumps(ch)[:600])
    check(not any("content_unavailable" in k or "source_unreachable" in k for k in alerts),
          "no content_unavailable or source_unreachable for contents not restored yet", alerts)
    _, rc, rep, err = b.fetch("fast", "--phase", "contents")
    check(rc == 0, "fetch --phase contents", f"exit {rc} {err[-600:]}")
    rc, out = verify_export(d_fast)
    check(rc == 0, "verify-export --complete after phase contents", out[-800:])
    rc, report, out = restore(dst, d_fast, "--phase", "contents", name="fast-c1")
    check(rc == 0, "restore --phase contents (found by origin, no --tenant, no --as)", out[-800:])
    c, _, body = fast.raw(f"/v1/objects/{x}/content")
    check(c == 200, "after contents the content is there", c)
    rc, report, out = restore(dst, d_fast, "--phase", "contents", "--complete", name="fast-c2")
    check(rc == 0, "restore --phase contents --complete", out[-800:])
    rc, report, out = restore(dst, d_fast, "--phase", "contents", name="fast-c3")
    check(rc != 0, "a further contents run is refused (nothing pending)", f"exit {rc}")
    same("acme-fast (two phases) equals acme at S2", snap_acme_s2, fast, acme_ids)
    stc = cdr.caught_up(dst, {fast.id}, timeout=180)
    check(not any("content_unavailable" in k for k in (stc.get("alerts") or {})),
          "after the contents the restore target's drone holds acme-fast complete", list((stc.get("alerts") or {}).keys()))
    cdr.stop()

    # ---- case 4: an earlier state, by seq and by time
    d_alt, rc, rep, err = a.fetch("alt", "--tenant", "acme", "--until", str(S1))
    check(rc == 0, f"fetch --tenant acme --until {S1}", f"exit {rc} {err[-600:]}")
    rc, report, out = restore(dst, d_alt, "--as", "acme=acme-alt", name="alt")
    check(rc == 0, "restore --as acme=acme-alt from the earlier state", out[-800:])
    alt = Tenant(dst, "acme-alt", dst.token("acme-alt"))
    check(alt.id != acme.id, "acme-alt has a new id")
    st, obj = alt.api("GET", f"/v1/objects/{x}")
    check(st == 200 and obj["parts"][0]["attributes"].get("title") == "X second", "X has its value at S1", obj.get("parts"))
    tr = tenant_report(report)
    revoked = (tr.get("tokens") or {}).get("revoked")
    check((revoked or 0) > 0, "the restore revoked the copy's tokens and counts them", tr.get("tokens"))
    st, _, _ = http("GET", dst.base + "/v1/me", acme.token)
    check(st == 401, "acme's token does not open anything on the other instance", st)
    same("acme-alt equals acme at S1", snap_acme_s1, alt, acme_ids)

    d_t, rc, rep, err = b.fetch("time", "--tenant", "acme", "--until-time", T1)
    states = [c.get("state") for c in rep.get("chains", [])]
    check(rc == 0 and states == [S1], f"fetch --until-time {T1} stops at S1", f"exit {rc} states {states} {err[-400:]}")
    rc, report, out = restore(dst, d_t, "--as", "acme=acme-t", name="time")
    check(rc == 0, "restore of the state by time", out[-800:])
    same("acme-t equals acme at S1", snap_acme_s1, Tenant(dst, "acme-t", dst.token("acme-t")), acme_ids)

    # ---- case 5: redaction with a replaced content, a second redaction, a purge
    pdf_new = b"%PDF-1.4 redacted\n"
    ticket = acme.upload(pdf_new, "removed.pdf", "application/pdf")
    # The document type keeps the hash of its content in an attribute of its own (contentHash):
    # replacing the content alone leaves the old hash in every version, and so in every new set.
    body = {"object": r, "reason": "bench redaction",
            "attributes": {f"{DOC}.title": "xxx", f"{DOC}.contentHash": f"sha256:{sha(pdf_new)}"},
            "texts": {TEXT: "xxx"},
            "content": {"ticket": ticket, "deleteBlob": True, "mediaType": "application/pdf", "filename": "removed.pdf"}}
    st, red = src.op("POST", f"/v1/operator/tenants/{acme.id}/redact", body)
    if st != 200:
        log(f"redaction with {DOC}.contentHash refused ({red}); again without it")
        del body["attributes"][f"{DOC}.contentHash"]
        st, red = src.op("POST", f"/v1/operator/tenants/{acme.id}/redact", body)
    need(st == 200, "redact R (title, text, content with deleteBlob)", red)
    st, red = src.op("POST", f"/v1/operator/tenants/{acme.id}/redact", {"object": q, "reason": "bench redaction",
                                                                        "attributes": {f"{DOC}.title": "xxx"}})
    need(st == 200, "redact Q (title)", red)
    st, pu = src.op("POST", "/v1/operator/purge/object", {"tenant": "acme", "id": p_, "confirm": "acme"})
    need(st == 200, "purge P", pu)
    s3 = {t["id"]: t for t in a.tenants(src)}
    S5 = s3[acme.id]["seq"]
    rt = [json.loads(l) for l in route_lines(src, tok_a, acme.id)]
    reds = [l for l in rt if l.get("op") == "redacted"]
    check(len(reds) == 2 and any(l.get("download") for l in reds), "the route names two redactions, the one with a content with a link",
          json.dumps(reds)[:600])
    snap_acme_s5 = acme.snapshot(acme_ids)
    a.caught_up(src, {acme.id, beta.id})
    st_b = b.caught_up(src, {acme.id, beta.id})
    d_new, rc, rep, err = a.fetch("new", "--tenant", "acme")
    check(rc == 0 and rep.get("ok"), "fetch after redaction and purge", f"exit {rc} {json.dumps(rep)[:600]} {err[-600:]}")
    rc, out = verify_export(d_new)
    check(rc == 0, "verify-export --complete after redaction and purge", out[-800:])
    rc, report, out = restore(dst, d_new, "--as", "acme=acme-new", name="new")
    check(rc == 0, "restore --as acme=acme-new after redaction and purge", out[-800:])
    new = Tenant(dst, "acme-new", dst.token("acme-new"))
    same("acme-new equals acme now (redacted in every version, P purged)", snap_acme_s5, new, acme_ids)
    st, _ = new.api("GET", f"/v1/objects/{p_}")
    check(st == 404, "the purged object is not in acme-new", st)
    olds = [new.raw(f"/v1/objects/{r}/content?at={v}") for v in snap_acme_s2[r]["states"]]
    check(all(c == 200 and sha(bd) == sha(pdf_new) for c, _, bd in olds), "every version of R serves the replacement in acme-new",
          [(c, sha(bd)[:12]) for c, _, bd in olds])

    d_bef, rc, rep, err = a.fetch("before", "--tenant", "acme", "--until", str(S2))
    later = os.path.join(d_bef, "shipper", "later", f"{acme.id}.ndjson")
    later_seqs = []
    if os.path.exists(later):
        with open(later) as f:
            later_seqs = sorted({json.loads(l)["seq"] for l in f if l.strip()})
    removals = sorted({l["seq"] for l in rt if l.get("op") in ("redacted", "purged") and l["seq"] > S2})
    check(rc == 0 and len(removals) == 3 and later_seqs == removals,
          "fetch --until S2 names the two redactions and the purge after the state, and nothing else",
          f"exit {rc} later {later_seqs}, route {removals} {err[-300:]}")
    rc, report, out = restore(dst, d_bef, "--as", "acme=acme-before", name="before")
    check(rc == 0, "restore --as acme=acme-before (state before the redactions)", out[-800:])
    same("acme-before equals acme at S2 (old values, old content, P there)", snap_acme_s2, Tenant(dst, "acme-before", dst.token("acme-before")), acme_ids)

    # ---- case 6: a new set holds no old value; the old set may not go yet
    old_set = a.status()["cur"]["set"]
    a.stop()
    a.generation = 1
    a.write_config()
    a.start(src)
    end, switched = time.time() + 240, False
    while time.time() < end:
        s = a.status()
        if s.get("cur", {}).get("set") not in (None, old_set) and not s.get("next"):
            switched = True
            break
        time.sleep(2)
    need(switched, "drone a switched to a new set in time", json.dumps(a.status())[:800] + a.tail())
    s = a.caught_up(src, {acme.id, beta.id})
    new_set = s["cur"]["set"]
    check(new_set != old_set and old_set in s.get("old_sets", []), "raised generation: drone a switched to a new set",
          f"{old_set} -> {new_set}, old {s.get('old_sets')}")
    needles = ["Alice Example", sha(pdf_old)]
    d_ns, rc, rep, err = a.fetch("newset", "--tenant", "acme")
    hits = grep_dir(d_ns, needles)
    check(rc == 0 and not any(hits.values()), "the new set holds neither the old title nor the old content",
          f"exit {rc} {hits} {err[-300:]}")
    d_os, rc, rep, err = a.fetch("oldset", "--tenant", "acme", "--set", old_set)
    hits = grep_dir(d_os, needles)
    check(rc == 0 and all(hits.values()), "the old set still holds both until it is retired", f"exit {rc} {hits}")
    p = sh([SHIPPER, "retire-set", "--config", a.config, "--target", a.target, "--set", old_set], check_rc=False, quiet=True)
    check(p.returncode != 0, "retire-set of the old set is refused during its retention", f"exit {p.returncode}")

    # the drones of the source are not needed any more; the cases below run their own
    a.stop()
    b.stop()

    # ---- case 7: selecting tenants by name or id; unknown and ambiguous names
    d_byid, rc1, _, err1 = b.fetch("byid", "--phase", "rows", "--tenant", acme.id)
    d_byname, rc2, _, err2 = b.fetch("byname", "--phase", "rows", "--tenant", "acme")
    check(rc1 == 0 and rc2 == 0 and export_lines(d_byid, acme.id) == export_lines(d_byname, acme.id) != [],
          "fetch --tenant: the name selects the same tenant as the id", f"exit {rc1}/{rc2} {err1[-300:]} {err2[-300:]}")
    d_unk, rc, _, err = b.fetch("unknown", "--tenant", "nosuch")
    check(rc != 0 and "nosuch" in err and not os.path.exists(os.path.join(d_unk, "export.json"))
          and not os.path.isdir(os.path.join(d_unk, "changes")),
          "fetch --tenant with an unknown name is refused before anything is written", f"exit {rc} {err[-300:]}")
    rc, report, out = restore(dst, d_all, "--tenant", acme.id, "--as", f"{acme.id}=acme-byid", name="byid")
    tr = tenant_report(report)
    check(rc == 0 and tr.get("id") == acme.id and (tr.get("as") or {}).get("name") == "acme-byid",
          "restore --tenant <id> --as <id>=acme-byid selects the tenant by id", f"exit {rc} {json.dumps(tr)[:300]} {out[-400:]}")
    rc, report, out = restore(dst, d_all, "--json", "--tenant", "nosuch", "--as", "nosuch=x", name="unknown")
    check(rc == 2 and "restore.tenant_unknown" in out and not tenant_exists(dst, "x"),
          "restore --tenant with an unknown name: refused (restore.tenant_unknown, exit 2), nothing written", f"exit {rc} {out[-400:]}")
    # two tenants of one name can only come from a list edited by hand: the kernel keeps names unique
    d_amb = copy_export(d_all, "ambiguous")
    with open(os.path.join(d_amb, "tenants.json")) as f:
        tj2 = json.load(f)
    twin = dict(next(t for t in tj2["tenants"] if t["name"] == "beta"), id=str(uuid.uuid4()))
    tj2["tenants"].append(twin)
    with open(os.path.join(d_amb, "tenants.json"), "w") as f:
        json.dump(tj2, f)
    rc, report, out = restore(dst, d_amb, "--json", "--tenant", "beta", "--as", "beta=beta-twin", name="ambiguous")
    check(rc == 2 and "restore.tenant_ambiguous" in out and not tenant_exists(dst, "beta-twin"),
          "restore --tenant with a name two tenants carry: refused (restore.tenant_ambiguous, exit 2), nothing written",
          f"exit {rc} {out[-400:]}")

    # ---- case 8: never over an existing tenant
    snap_fast = fast.snapshot([x, q])
    rc, report, out = restore(dst, d_all, "--tenant", "acme", "--tenant", "beta", "--as", "acme=acme-fast", "--as", "beta=beta-other",
                              name="clash-as")
    ra, rb = tenant_report(report, "acme"), tenant_report(report, "beta")
    # exit 1; 3 when every failure is restore.tenant_exists is planned for a later kernel
    check(rc in (1, 3) and "restore.tenant_exists" in json.dumps(ra.get("error")) and not rb.get("error")
          and len(report.get("tenants", [])) == 2,
          "--as acme=<an existing name> beside --tenant beta: acme refused (restore.tenant_exists), beta restored, the report names both, exit 1 (or 3 on a later kernel)",
          f"exit {rc} acme {json.dumps(ra)[:300]} beta {json.dumps(rb.get('error'))[:200]}")
    check(tenant_exists(dst, "beta-other"), "beta-other is there")
    d = diff(snap_fast, fast.snapshot([x, q]))
    check(not d, "the existing acme-fast is unchanged", "; ".join(d))
    rc, report, out = restore(dst, d_all, "--tenant", "beta", name="clash-id")
    check(rc in (1, 3) and "restore.tenant_exists" in json.dumps(tenant_report(report).get("error")),
          "restore without --as onto an instance that holds the tenant's id: refused (restore.tenant_exists)", f"exit {rc} {out[-400:]}")
    same("beta on the restore target is unchanged", snap_beta_s2, beta_d, beta_ids)
    other_acme = dst.init_tenant("acme")
    rc, report, out = restore(dst, d_all, "--tenant", "acme", name="clash-name")
    check(rc in (1, 3) and "restore.tenant_exists" in json.dumps(tenant_report(report).get("error")),
          "restore without --as onto an instance that holds the tenant's name only: refused (restore.tenant_exists)", f"exit {rc} {out[-400:]}")
    st, _ = other_acme.api("GET", f"/v1/objects/{x}")
    check(st == 404 and other_acme.id != acme.id, "the other acme holds nothing of the backup", st)
    # the running server may be busy with the tenant just then: the kernel asks for another try
    for _ in range(5):
        p = dst.cli("purge-tenant", "acme", "--confirm", "acme", check_rc=False)
        if p.returncode == 0 or "order.retry" not in p.stderr:
            break
        log("purge-tenant: order.retry, tried again")
        time.sleep(3)
    need(p.returncode == 0, "purge-tenant acme on the restore target", p.stderr[-400:])
    rc, report, out = restore(dst, d_all, "--tenant", "acme", name="after-purge")
    check(rc == 0, "after the other acme is purged the same restore succeeds", f"exit {rc} {out[-400:]}")
    acme_d = Tenant(dst, "acme", dst.token("acme"))
    check(acme_d.id == acme.id, "acme came back under its id")

    # ---- case 9: phase contents found by origin; a replacement directory with --export-id
    repl, rc, _, err = b.fetch("repl", "--phase", "rows", "--tenant", "acme")
    need(rc == 0, "fetch --phase rows for the replacement case", err[-400:])
    with open(os.path.join(repl, "export.json")) as f:
        exp_repl = json.load(f)["exportId"]
    snap_acme_d = acme_d.snapshot([x, q])
    rc, report, out = restore(dst, repl, "--phase", "rows", "--as", "acme=acme-b", name="repl-rows")
    tr = tenant_report(report)
    check(rc == 0 and tr.get("exportId") == exp_repl, "restore --phase rows --as acme=acme-b: the report names the export's id",
          f"exit {rc} {tr.get('exportId')} vs {exp_repl} {out[-300:]}")
    acme_b = Tenant(dst, "acme-b", dst.token("acme-b"))
    # the positive control for the field: set while the contents wait
    pend = {t["id"]: t for t in cdr.tenants(dst)}.get(acme_b.id, {})
    check(pend.get("contentsPending") is True, "after --phase rows the tenant list says contentsPending: true", pend)
    rc, report, out = restore(dst, repl, "--phase", "contents", "--tenant", "acme", name="repl-narrow")
    names = [t.get("tenant") for t in report.get("tenants", [])]
    check(rc == 0 and names == ["acme-b"], "--phase contents --tenant acme narrows to acme-b (by origin), not the acme of the instance",
          f"exit {rc} {names} {out[-300:]}")
    rc, report, out = restore(dst, repl, "--json", "--phase", "contents", "--tenant", "nosuch", name="repl-foreign")
    check(rc != 0, "--phase contents --tenant <a tenant of no origin here> is an error", f"exit {rc} {out[-300:]}")
    c, _, _ = acme_b.raw(f"/v1/objects/{x}/content")
    check(c == 503, "acme-b still waits for its contents (the directory has none)", c)
    repl2, rc, _, err = b.fetch("repl2", "--tenant", "acme")
    need(rc == 0, "fetch of a replacement directory", err[-400:])
    rc, report, out = restore(dst, repl2, "--json", "--phase", "contents", name="repl2-refused")
    check(rc != 0 and "restore.not_pending" in out, "a directory with another export id is refused without --export-id (restore.not_pending)",
          f"exit {rc} {out[-300:]}")
    rc, report, out = restore(dst, repl2, "--phase", "contents", "--complete", "--export-id", exp_repl, name="repl2")
    check(rc == 0 and [t.get("tenant") for t in report.get("tenants", [])] == ["acme-b"],
          "with --export-id <the old id> the replacement directory is taken for acme-b", f"exit {rc} {out[-400:]}")
    same("acme-b equals acme now (after the redactions and the purge)", snap_acme_s5, acme_b, acme_ids)
    d = diff(snap_acme_d, acme_d.snapshot([x, q]))
    check(not d, "the acme of the instance is untouched by the contents runs", "; ".join(d))

    # ---- case 10: a blob with other bytes and a missing blob in the directory
    cur = lambda snap, oid: snap[oid]["states"][max(snap[oid]["states"], key=int)]["content"]
    sha_x, sha_q = cur(snap_acme_s2, x), cur(snap_acme_s2, q)
    bad = {"x": sha_x, "q": sha_q}
    def damaged(name):
        d = copy_export(d_all, name)
        os.remove(blob_file(d, sha_x))
        with open(blob_file(d, sha_q), "r+b") as f:
            f.write(b"other bytes")
        return d
    bad1 = damaged("bad1")
    rc, report, out = restore(dst, bad1, "--phase", "rows", "--tenant", "acme", "--as", "acme=acme-bad1", name="bad1-rows")
    check(rc == 0, "restore --phase rows from a directory with a damaged and a missing blob", f"exit {rc} {out[-300:]}")
    t_bad1 = Tenant(dst, "acme-bad1", dst.token("acme-bad1"))
    rc, report, out = restore(dst, bad1, "--phase", "contents", name="bad1-c1")
    c1 = tenant_report(report).get("contents") or {}
    probs = {p.get("objectId") for p in c1.get("problems", [])}
    check(rc == 0 and probs == {x, q} and c1.get("loaded", 0) > 0 and c1.get("lost") == 0,
          "phase contents loads everything else and names the damaged and the missing content, without stopping",
          f"exit {rc} {json.dumps(c1)[:600]}")
    codes = {k: t_bad1.raw(f"/v1/objects/{o}/content")[0] for k, o in (("x", x), ("q", q), ("y", y))}
    check(codes == {"x": 503, "q": 503, "y": 200}, "both answer 503 content.not_restored, the others are there", codes)
    restore_blobs(d_all, bad1, bad.values())
    rc, report, out = restore(dst, bad1, "--phase", "contents", "--complete", name="bad1-c2")
    c2 = tenant_report(report).get("contents") or {}
    check(rc == 0 and c2.get("missing") == 0 and c2.get("lost") == 0, "after the directory is set right a further run loads both",
          f"exit {rc} {json.dumps(c2)[:400]}")
    same("acme-bad1 equals acme at S2", snap_acme_s2, t_bad1, acme_ids)
    # the counter-check: --complete before the directory is set right
    bad2 = damaged("bad2")
    rc, report, out = restore(dst, bad2, "--phase", "rows", "--tenant", "acme", "--as", "acme=acme-bad2", name="bad2-rows")
    need(rc == 0, "restore --phase rows of acme-bad2", out[-300:])
    t_bad2 = Tenant(dst, "acme-bad2", dst.token("acme-bad2"))
    rc, report, out = restore(dst, bad2, "--phase", "contents", "--complete", name="bad2-c")
    tr = tenant_report(report)
    lost_ids = {p.get("objectId") for p in (tr.get("contents") or {}).get("problems", [])}
    # the kernel counts a lost content once per version of an object that holds it: one per
    # content row (object, valid from) with that hash, as the seeded versions wrote them
    want_lost = len({(r.get("objectId"), r.get("validFrom")) for l in export_lines(d_all, acme.id) for j in [json.loads(l)]
                     for r in [j.get("row") or {}] if j.get("table") == "content" and r.get("sha256") in (sha_x, sha_q)})
    check(rc == 8 and want_lost >= 2 and report.get("lost") == want_lost and (tr.get("contents") or {}).get("lost") == want_lost
          and tr.get("lost") == want_lost and lost_ids == {x, q},
          f"--complete with a damaged and a missing blob: exit 8, lost {want_lost} (the versions holding them) in the report and for the tenant",
          f"exit {rc} lost {report.get('lost')}/{(tr.get('contents') or {}).get('lost')}/{tr.get('lost')} want {want_lost} {sorted(lost_ids)} {out[-300:]}")
    check(x in out and q in out and sha_x not in out and sha_q not in out and sha_x in json.dumps(report),
          "stdout names the objects but no hash; the hashes are only in the report file", out[-600:])
    c, _, bd = t_bad2.raw(f"/v1/objects/{x}/content")
    c2_, _, bd2 = t_bad2.raw(f"/v1/objects/{q}/content")
    check(c == 404 and b"content.lost" in bd and c2_ == 404 and b"content.lost" in bd2,
          "both answer 404 content.lost to an account that may read them", f"{c} {bd[:120]!r} {c2_} {bd2[:120]!r}")

    # ---- case 11: a content waived in the backup, restored with a state before its purge
    wav = src.init_tenant("wav")
    _, tok_w = reader("bench-w", {"tenants": [wav.id]})
    w = Drone("bench-w", tok_w, "waived", "bench-w", False, holder_pub, keygen("signing-keygen", "sign-w.key"), minio)
    sh([SHIPPER, "init-bucket", "--config", w.config, "--target", w.target])
    kept = wav.create("K kept", (b"kept " + os.urandom(3000), "k.bin", "application/octet-stream"))
    w.start(src)
    w.caught_up(src, {wav.id})
    # contents only in a window hours away: the next content waits in the drone
    w.stop()
    later_h = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=6)).strftime("%H:%M")
    end_h = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=7)).strftime("%H:%M")
    w.binaries = {"when": "window", "window": f"{later_h}-{end_h}"}
    w.write_config()
    gone = wav.create("W waived", (b"waived " + os.urandom(3000), "w.bin", "application/octet-stream"))
    snap_wav = wav.snapshot([kept, gone])
    S_W = {t["id"]: t for t in w.tenants(src)}[wav.id]["seq"]
    w.start(src)
    end = time.time() + 120
    while time.time() < end:
        ch = ((w.status().get("cur") or {}).get("chains") or {}).get(wav.id) or {}
        if ch.get("shipped_seq", 0) >= S_W:
            break
        time.sleep(1)
    check(ch.get("shipped_seq", 0) >= S_W and ch.get("complete_seq", 0) < S_W, "the drone shipped the rows of W, its content waits",
          json.dumps(ch)[:300])
    st, pu = src.op("POST", "/v1/operator/purge/object", {"tenant": "wav", "id": gone, "confirm": "wav"})
    need(st == 200, "purge W", pu)
    w.caught_up(src, {wav.id})
    w.stop()
    waived_dir, rc, rep, err = w.fetch("waived_dir", "--tenant", "wav", "--until", str(S_W))
    waived = [c for c in read_ndjson(os.path.join(waived_dir, "shipper", "contents.ndjson")) if c.get("state") == "waived"]
    check(rc == 0 and len(waived) == 1, "fetch --until before the purge: the content of W is waived in the set",
          f"exit {rc} {json.dumps(waived)[:300]} {err[-300:]}")
    rc, out = verify_export(waived_dir)
    check(rc == 0, "verify-export --complete takes a waived content", out[-400:])
    cdr.start(dst)
    rc, report, out = restore(dst, waived_dir, "--as", "wav=wav-r", name="waived_dir")
    tr = tenant_report(report)
    sha_w = snap_wav[gone]["states"][max(snap_wav[gone]["states"], key=int)]["content"]
    # one per version of W holding the content (content rows with its hash), as seeded
    want_w = len({(r.get("objectId"), r.get("validFrom")) for l in export_lines(waived_dir, wav.id) for j in [json.loads(l)]
                  for r in [j.get("row") or {}] if j.get("table") == "content" and r.get("sha256") == sha_w})
    check(rc == 8 and want_w >= 1 and tr.get("lost") == want_w and report.get("lost") == want_w
          and (tr.get("contents") or {}).get("lost", want_w) == want_w,
          f"restore --phase all with a waived content: exit 8, lost {want_w} (the versions holding it) in the report and for the tenant",
          f"exit {rc} want {want_w} {json.dumps(tr)[:400]} {out[-300:]}")
    check(gone in out and sha_w not in out, "stdout names W but not its hash", out[-400:])
    wr = Tenant(dst, "wav-r", dst.token("wav-r"))
    c, _, bd = wr.raw(f"/v1/objects/{gone}/content")
    ck, _, bk = wr.raw(f"/v1/objects/{kept}/content")
    check(c == 404 and b"content.lost" in bd and ck == 200, "W answers 404 content.lost, the other content is there",
          f"{c} {bd[:120]!r} {ck}")
    rows = {t["id"]: t for t in cdr.tenants(dst)}
    # the kernel leaves contentsPending out while it is false: missing counts as false
    check(wr.id in rows and rows[wr.id].get("contentsPending") in (False, None), "no marker stays (contentsPending false)", rows.get(wr.id))
    def unavailable():
        return [a_ for a_ in (cdr.status().get("alerts") or {}).values() if "content_unavailable" in json.dumps(a_) and gone in json.dumps(a_)]
    end, al = time.time() + 120, []
    while time.time() < end and not al:
        al = unavailable()
        time.sleep(1)
    check(al, "the restore target's drone raises backup.content_unavailable for W", json.dumps(cdr.status().get("alerts"))[:600])
    st, pu = dst.op("POST", "/v1/operator/purge/object", {"tenant": "wav-r", "id": gone, "confirm": "wav-r"})
    need(st == 200, "purge W on the restore target", pu)
    stc = cdr.caught_up(dst, {wr.id}, timeout=180)
    check(not unavailable(), "after the purge the alert ends and wav-r is complete", json.dumps(stc.get("alerts"))[:400])
    cdr.stop()

    optional("MinIO behind TLS", tls_case, src, ops, beta, reader, holder_pub, minio)
    if DRONE:
        optional("the drone image", drone_image_case, src, ops, beta, reader)
    if MODULE:
        optional("the module backup", module_case, holder_pub)
    if TX_FILES:
        optional("an explicit transaction", transaction_case, src, dst, reader, holder_pub, minio)
    optional("clones", clone_case, src, dst, reader, holder_pub, minio)
    if UPGRADE_FROM:
        optional("an upgrade within a set", upgrade_case, dst, holder_pub, minio)
    if LARGE:
        optional("a large content", large_case, src, dst, reader, holder_pub, minio)


def run():
    global WORK
    done = False
    # SIGTERM and SIGHUP end the run like Ctrl-C: through `finally`, so everything is removed
    for sig in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, lambda n, _f: sys.exit(128 + n))
    WORK = tempfile.mkdtemp(prefix=f"{PFX}-", dir=os.environ.get("BENCH_WORK") or None)
    try:
        sweep()
        main()
        done = True
    except Fatal as e:
        log(f"stopped: {e}")
        if not any(n == str(e) and not ok for n, ok, _ in RESULTS):
            RESULTS.append((str(e)[:300], False, ""))
    except Exception:
        traceback.print_exc()
        RESULTS.append(("unexpected error (traceback above)", False, ""))
    finally:
        # a second signal must not break off the cleaning up; a handler (not SIG_IGN) so that the
        # docker commands started now get the default handling of signals
        for sig in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
            signal.signal(sig, lambda n, _f: log(f"signal {n} while cleaning up: ignored"))
        try:
            for d in os.listdir(WORK):
                lp = os.path.join(WORK, d, "run.log")
                if os.path.exists(lp) and any(not ok for _, ok, _ in RESULTS):
                    with open(lp) as f:
                        log(f"--- {d}/run.log (tail)\n" + f.read()[-2500:])
        except Exception:
            pass
        finally:
            cleanup()
    failed = [n for n, ok, _ in RESULTS if not ok]
    log(f"{len(RESULTS) - len(failed)} passed, {len(failed)} failed")
    for n in failed:
        log(f"  FAIL {n}")
    sys.exit(0 if done and not failed else 1)


HOLDER_KEY = None
OP_ENV = None

if __name__ == "__main__":
    run()
