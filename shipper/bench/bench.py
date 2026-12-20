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

import datetime
import hashlib
import json
import os
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import traceback
import urllib.error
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
PFX = os.environ.get("BENCH_PREFIX") or "bkbench-" + secrets.token_hex(4)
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

RESULTS = []  # (name, ok, detail)
PROCS = []


def log(*a):
    print(f"[{datetime.datetime.now().strftime('%H:%M:%S')}]", *a, flush=True)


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


def sh(args, check_rc=True, input=None, quiet=False):
    p = subprocess.run(args, capture_output=True, text=True, input=input)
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
    ids = docker("ps", "-aq", "--filter", f"label={LABEL}", check_rc=False).stdout.split()
    if ids:
        docker("rm", "-f", "-v", *ids, check_rc=False)
    vols = docker("volume", "ls", "-q", "--filter", f"label={LABEL}", check_rc=False).stdout.split()
    if vols:
        docker("volume", "rm", "-f", *vols, check_rc=False)
    nets = docker("network", "ls", "-q", "--filter", f"label={LABEL}", check_rc=False).stdout.split()
    if nets:
        docker("network", "rm", *nets, check_rc=False)
    shutil.rmtree(WORK, ignore_errors=True)
    log(f"cleaned up {len(ids)} containers, {len(vols)} volumes, {len(nets)} networks")


def put_secret(name, value, uid):
    """A file in the secrets volume, owned by `uid` with mode 0400; the value goes over stdin."""
    docker("run", "--rm", "-i", "--label", LABEL, "--network", "none", "--user", "0", "--entrypoint", "sh",
           "-v", f"{SECRETS}:/s", KERNEL_IMAGE, "-c", f"cat > /s/{name} && chown {uid} /s/{name} && chmod 0400 /s/{name}",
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


def http(method, url, token=None, body=None, headers=None, scheme="Bearer", timeout=120):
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
        with urllib.request.urlopen(req, timeout=timeout) as r:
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

    def __init__(self, name, db):
        self.name = name
        self.db = db
        self.container = f"{PFX}-{name}"
        self.modules = volume(f"{name}-modules")
        self.data = volume(f"{name}-data")
        put_secret(f"db-{name}", f"postgresql://postgres:{PG_PW}@{PFX}-pg:5432/{db}\n", 10001)

    def common(self):
        return ["--network", NET, "--label", LABEL, "--read-only", "--cap-drop=ALL", "--security-opt", "no-new-privileges",
                "--user", "10001:10001", "--tmpfs", "/tmp", "-v", f"{self.modules}:/var/lib/i3cm/modules",
                "-v", f"{self.data}:/var/lib/i3cm/data", "-v", f"{SECRETS}:/run/bench:ro",
                "-e", f"I3CM_DATABASE_URL_FILE=/run/bench/db-{self.name}"]

    def start(self):
        docker("run", "-d", "--name", self.container, *self.common(), "--env-file", OP_ENV,
               "-p", "127.0.0.1::8480", KERNEL_IMAGE)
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

    def running(self):
        return docker("inspect", "-f", "{{.State.Running}}", self.container, check_rc=False, quiet=True).stdout.strip() == "true"

    def cli(self, *args, extra=(), check_rc=True):
        return docker("run", "--rm", *self.common(), *extra, KERNEL_IMAGE, *args, check_rc=check_rc)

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
        st, _, b = http("POST", f"{url}?single=1&mediaType={media}", t["token"], data, {"X-Filename": filename}, scheme="Upload")
        r = js(b)
        need(st in (200, 201) and r.get("sha256") == sha(data), f"upload {filename}", r)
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

    def __init__(self, name, token, target, bucket, encrypt, holder_pub, signing, minio):
        self.name = name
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
        with open(self.config, "w") as f:
            f.write(f"""instance = "bench"
drone = "{self.name}"
state_dir = "{self.dir}/state"
keys_dir = "{self.dir}/keys"
signing_key_file = "{sk}"
heads_interval = "1s"
poll_interval = "2s"
max_rows = 40
inline_max = "1MiB"
part_size = "5MiB"
trusted_heads_keys = ["{spub}"]
[alerts]
warn = "1h"
alarm = "24h"
dead = "15m"
[[target]]
name = "{self.target}"
encrypt = {str(self.encrypt).lower()}
{holders}
location = "bench"
[target.s3]
endpoint = "{self.minio}"
bucket = "{self.bucket}"
prefix = "i3cm/bench/"
access_key_file = "{WORK}/secrets/minio-user"
secret_key_file = "{WORK}/secrets/minio-password"
[target.policy.flush]
max_age = "1s"
[target.policy.lock]
days = 1
[target.policy.set]
generation = {self.generation}
""")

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
    with open(os.path.join(d_all, "tenants.json")) as f:
        tj = json.load(f)
    names = sorted(t.get("name") for t in tj.get("tenants", []))
    check(names == ["acme", "beta", "ops"], "tenants.json names the three tenants", names)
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

    log("dst ops tenant kept for reference: " + dst_ops.id)


def run():
    global WORK
    done = False
    # SIGTERM and SIGHUP end the run like Ctrl-C: through `finally`, so everything is removed
    for sig in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, lambda n, _f: sys.exit(128 + n))
    WORK = tempfile.mkdtemp(prefix=f"{PFX}-", dir=os.environ.get("BENCH_WORK") or None)
    try:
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
        try:
            for d in os.listdir(WORK):
                lp = os.path.join(WORK, d, "run.log")
                if os.path.exists(lp) and any(not ok for _, ok, _ in RESULTS):
                    with open(lp) as f:
                        log(f"--- {d}/run.log (tail)\n" + f.read()[-2500:])
        except OSError:
            pass
        cleanup()
    failed = [n for n, ok, _ in RESULTS if not ok]
    print()
    print(f"{len(RESULTS) - len(failed)} passed, {len(failed)} failed")
    for n in failed:
        print(f"  FAIL {n}")
    sys.exit(0 if done and not failed else 1)


HOLDER_KEY = None
OP_ENV = None

if __name__ == "__main__":
    run()
