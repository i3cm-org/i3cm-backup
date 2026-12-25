#!/bin/sh
# Integration test of i3cm-shipper against MinIO with Object Lock and a PostgreSQL stand-in journal.
# Kept for reference: it uses commands the shipper no longer has; the bench in use is shipper/bench/run.sh.
# Runs in its own directory (default /opt/i3cm-test/backup); `run.sh clean` removes everything.
set -eu
# container tool: "docker compose" (default) or "podman compose" for rootless Podman
COMPOSE=${COMPOSE:-docker compose}
D=${I3CM_IT_DIR:-/opt/i3cm-test/backup}
P=i3cm-backup-test
cd "$D"
S="$D/bin/i3cm-shipper"
if [ "${1:-}" = clean ]; then
  $COMPOSE -p $P down -v --remove-orphans || true
  cd / && rm -rf "$D"
  exit 0
fi
fail() { echo "FAIL: $*"; exit 1; }
step() { echo; echo "== $*"; }

umask 077
mkdir -p secrets keys state out
[ -f secrets/minio-user ] || head -c 12 /dev/urandom | od -An -tx1 | tr -d ' \n' > secrets/minio-user
[ -f secrets/minio-password ] || head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' > secrets/minio-password
[ -f secrets/pg-password ] || head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' > secrets/pg-password
printf 'host=127.0.0.1 port=15432 user=journal dbname=journal password=%s\n' "$(cat secrets/pg-password)" > secrets/pg-url
cat > .env <<ENV
MINIO_USER=$(cat secrets/minio-user)
MINIO_PASSWORD=$(cat secrets/minio-password)
PG_PASSWORD=$(cat secrets/pg-password)
ENV

step "start MinIO (2x) and PostgreSQL"
$COMPOSE -p $P up -d
for i in $(seq 1 60); do
  if curl -sf http://127.0.0.1:19000/minio/health/ready >/dev/null && curl -sf http://127.0.0.1:19100/minio/health/ready >/dev/null \
     && $COMPOSE -p $P exec -T db pg_isready -U journal >/dev/null 2>&1; then break; fi
  sleep 1
done
# a fresh PostgreSQL restarts once after its first initialisation: wait until it answers a query twice
for i in $(seq 1 30); do
  if $COMPOSE -p $P exec -T db psql -U journal -Atc 'SELECT 1' >/dev/null 2>&1; then
    sleep 2
    $COMPOSE -p $P exec -T db psql -U journal -Atc 'SELECT 1' >/dev/null 2>&1 && break
  fi
  sleep 1
done

step "keys: two holders (away from the instance), signing keys"
[ -f secrets/holder1.key ] || $S holder-keygen --out secrets/holder1.key > secrets/holder1.pub
[ -f secrets/holder2.key ] || $S holder-keygen --out secrets/holder2.key > secrets/holder2.pub
[ -f secrets/signing.key ] || $S signing-keygen --out secrets/signing.key > secrets/signing.pub
[ -f secrets/replica.key ] || $S signing-keygen --out secrets/replica.key > secrets/replica.pub
HOLDERS="\"$(cat secrets/holder1.pub)\", \"$(cat secrets/holder2.pub)\""

target() { # name port bucket max_bytes round_times mandatory
cat <<T
[[target]]
name = "$1"
holders = [$HOLDERS]
mandatory = ${6:-false}
location = "test"
avv = "none (test)"
[target.s3]
endpoint = "http://127.0.0.1:$2"
bucket = "$3"
prefix = "i3cm/test/"
access_key_file = "$D/secrets/minio-user"
secret_key_file = "$D/secrets/minio-password"
[target.policy]
round_times = ${5:-false}
[target.policy.flush]
on = "first"
max_bytes = "$4"
max_age = "1s"
[target.policy.lock]
mode = "compliance"
days = 1
T
}
write_config() { # max_bytes of inhouse
cat > config.toml <<C
instance = "it"
state_dir = "$D/state"
keys_dir = "$D/keys"
signing_key_file = "$D/secrets/signing.key"
heads_interval = "1s"
trusted_heads_keys = ["$(cat secrets/signing.pub)"]
trusted_ack_keys = ["$(cat secrets/replica.pub)"$( [ -n "${PUSH:-}" ] && printf ', "%s"' "$(cat secrets/pusher.pub)")]
[source]
kind = "pg"
url_file = "$D/secrets/pg-url"
[alerts]
warn = "1h"
alarm = "24h"
dead = "15m"
$(target inhouse 19000 backup-inhouse "$1" true true)
$( [ "${2:-}" = tenant ] && cat <<T
[[target]]
name = "tenant-a"
scope = "tenant"
tenant = "a"
encrypt = false
location = "test"
[target.s3]
endpoint = "http://127.0.0.1:19000"
bucket = "backup-tenant"
prefix = "i3cm/test/"
access_key_file = "$D/secrets/minio-user"
secret_key_file = "$D/secrets/minio-password"
[target.policy.flush]
max_age = "1s"
[target.policy.lock]
days = 1
T
)
[[replica]]
name = "offsite"
via = "inhouse"
$( [ -n "${PUSH:-}" ] && cat <<T
$(target remote 19100 backup-remote 8MiB true false)
[[replica]]
name = "remote"
via = "inhouse"
mode = "push"
signing_key_file = "$D/secrets/pusher.key"
T
)
C
cat > config-replica.toml <<C
instance = "it"
state_dir = "$D/state-replica"
keys_dir = "$D/keys"
signing_key_file = "$D/secrets/replica.key"
trusted_heads_keys = ["$(cat secrets/signing.pub)"]
$(target inhouse 19000 backup-inhouse 8MiB true true)
$(target offsite 19100 backup-offsite 8MiB false false)
C
}
write_config 8MiB

step "buckets with Object Lock"
$S init-bucket --config config.toml --target inhouse >/dev/null 2>&1 || echo "bucket inhouse exists"
$S init-bucket --config config-replica.toml --target offsite >/dev/null 2>&1 || echo "bucket offsite exists"
$S probe-lock --config config.toml --target inhouse || fail "Object Lock probe on inhouse"
$S probe-lock --config config-replica.toml --target offsite || fail "Object Lock probe on offsite"

step "stand-in journal: 3 tenants x 200 entries, a content of 200 KB every 5th (no base cut yet: the first set starts at genesis)"
$S init-pg --url-file secrets/pg-url
$S mock --pg-url-file secrets/pg-url --tenants a,b,c --entries 200 --blob-every 5 --blob-size 200000

step "ship (collected entries are older than max_age: everything goes)"
sleep 1; $S once --config config.toml || fail "ship"
$COMPOSE -p $P exec -T db psql -U journal -At -c "SELECT target, chain, shipped_seq, complete_seq FROM journal_ack ORDER BY 1,2" | tee out/acks1.txt
grep -q '^inhouse|t-a|199|199$' out/acks1.txt || fail "ack of inhouse for t-a"

step "replica out of house (pull), then acknowledgements back via inhouse"
$S replicate --config config-replica.toml --from inhouse --to offsite || fail "replicate"
sleep 1; $S once --config config.toml || fail "ship 2"
$COMPOSE -p $P exec -T db psql -U journal -At -c "SELECT target, chain, shipped_seq, complete_seq FROM journal_ack WHERE target='offsite' ORDER BY 2" | tee out/acks2.txt
grep -q '^offsite|t-c|199|199$' out/acks2.txt || fail "ack of the replica for t-c"

step "many small segments, lost state rebuilt from the target"
write_config 2KiB
$S mock --pg-url-file secrets/pg-url --tenants a,b,c --entries 400 --blob-every 0
rm -f state/target-inhouse.json
sleep 1; $S once --config config.toml || fail "ship 3"
N=$($COMPOSE -p $P exec -T db psql -U journal -At -c "SELECT count(*) FROM journal_ack WHERE target='inhouse' AND shipped_seq=599 AND complete_seq=599")
[ "$N" = 3 ] || fail "after the rebuild not all tenants complete ($N)"
$S replicate --config config-replica.toml --from inhouse --to offsite || fail "replicate 2"
sleep 1; $S once --config config.toml || fail "ship 4"
$S replicate --config config-replica.toml --from inhouse --to offsite || fail "replicate 3"

step "more than 1000 manifests in one chain (listing in pages), state lost again"
write_config 1
$S mock --pg-url-file secrets/pg-url --tenants c --entries 1100 --blob-every 0
sleep 1; $S once --config config.toml >/dev/null || fail "ship 1100"
rm -f state/target-inhouse.json
$S mock --pg-url-file secrets/pg-url --tenants c --entries 5 --blob-every 0
sleep 1; $S once --config config.toml || fail "ship after rebuild over pages"
$COMPOSE -p $P exec -T db psql -U journal -At -c "SELECT shipped_seq, complete_seq FROM journal_ack WHERE target='inhouse' AND chain='t-c'" | grep -qx '1704|1704' || fail "t-c after rebuild over pages"
$S replicate --config config-replica.toml --from inhouse --to offsite > out/replicate-1100.json || fail "replicate 1100"; tail -1 out/replicate-1100.json

step "purged tenant: closed chain goes at once"
$S mock --pg-url-file secrets/pg-url --close t-b
write_config 1GiB
sleep 1; $S once --config config.toml || fail "ship closed chain"
$COMPOSE -p $P exec -T db psql -U journal -At -c "SELECT shipped_seq FROM journal_ack WHERE target='inhouse' AND chain='t-b'" | grep -qx 600 || fail "closed chain not shipped"

step "dead man's switch: head state is fresh"
$S watch --config config.toml --target inhouse || fail "watch"

step "fetch from both targets and compare with the journal"
$S export-pg --url-file secrets/pg-url --out out/export
sleep 1; $S once --config config.toml >/dev/null || fail "ship 5"
$S replicate --config config-replica.toml --from inhouse --to offsite || fail "replicate 4"
rm -rf out/fetch-inhouse out/fetch-offsite
$S fetch --config config.toml --target inhouse --identities secrets/holder1.key --out out/fetch-inhouse > out/fetch-inhouse.json || fail "fetch inhouse"
$S fetch --config config-replica.toml --target offsite --identities secrets/holder2.key --out out/fetch-offsite > out/fetch-offsite.json || fail "fetch offsite"
$S verify-export out/fetch-offsite || fail "verify fetched export"
diff -r out/export/chains out/fetch-inhouse/chains >/dev/null || fail "inhouse differs from the journal"
diff -r out/export/chains out/fetch-offsite/chains >/dev/null || fail "offsite differs from the journal"
diff -r out/export/blobs out/fetch-offsite/blobs >/dev/null || fail "contents differ"
echo "chains and contents identical: $(find out/export/chains -name '*.json' | wc -l) entries, $(find out/export/blobs -type f | wc -l) contents"
$S holder-keygen --out secrets/stranger.key > /dev/null 2>&1 || true
rm -rf out/fetch-stranger
if $S fetch --config config.toml --target inhouse --identities secrets/stranger.key --out out/fetch-stranger > out/fetch-stranger.json 2>&1; then fail "a stranger opened the set"; fi
echo "not a holder: refused"

# entries after the base of each chain in a fetched set equal the journal's
same_after_base() { python3 - "$1" "$2" <<'PY'
import json, os, sys
exp, got = sys.argv[1], sys.argv[2]
n = 0
chains = set(os.listdir(os.path.join(got, 'chains'))) if os.path.isdir(os.path.join(got, 'chains')) else set()
bases = {f[:-5]: json.load(open(os.path.join(got, 'base', f))) for f in os.listdir(os.path.join(got, 'base'))} if os.path.isdir(os.path.join(got, 'base')) else {}
for c in sorted(chains | set(bases)):
    b = bases.get(c, {}).get('seq', -1)
    if c in bases:
        e = json.load(open(os.path.join(exp, 'chains', c, '%020d.json' % b)))
        assert e['hash'] == bases[c]['hash'], (c, 'base hash')
    want = sorted(f for f in os.listdir(os.path.join(exp, 'chains', c)) if f.endswith('.json') and int(f[:-5]) > b)
    have = sorted(os.listdir(os.path.join(got, 'chains', c))) if c in chains else []
    have = [f for f in have if f.endswith('.json')]
    assert want == have, (c, len(want), len(have))
    for f in want:
        assert open(os.path.join(exp, 'chains', c, f), 'rb').read() == open(os.path.join(got, 'chains', c, f), 'rb').read(), (c, f)
    n += len(want)
print(f"{len(chains | set(bases))} chains, {len(bases)} from a base, {n} entries after it identical")
PY
}

step "new set: base cut, the old set brought up to it and closed with a successor, old key off the instance"
$S init-pg --url-file secrets/pg-url --base
OLD=$(python3 -c "import json;print(json.load(open('state/target-inhouse.json'))['set'])")
$S new-set --config config.toml --target inhouse > out/newset.json || { cat out/newset.json; fail "new set"; }
cat out/newset.json
NEW=$(python3 -c "import json;print(json.load(open('state/target-inhouse.json'))['set'])")
[ "$OLD" != "$NEW" ] || fail "no new set"
[ ! -f "keys/inhouse/$OLD.key" ] || fail "the old set's key is still on the instance"
$S mock --pg-url-file secrets/pg-url --tenants a,c --entries 30 --blob-every 5 --blob-size 50000
sleep 1; $S once --config config.toml || fail "ship into the new set"
$S replicate --config config-replica.toml --from inhouse --to offsite || fail "replicate both sets"
sleep 1; $S once --config config.toml || fail "ship 6"
$S sets --config config.toml --target inhouse > out/sets.json
python3 - "$OLD" "$NEW" <<'PY' || fail "sets on inhouse"
import json, sys
old, new = sys.argv[1], sys.argv[2]
s = {x['set']: x for x in json.load(open('out/sets.json'))}
assert set(s) == {old, new}, s.keys()
assert s[old]['successor'] == new, s[old]['successor']
assert s[new]['descriptor']['predecessor'] == old
assert len(s[new]['descriptor']['holders']) == 2 and s[new]['holder_files'] == 2
print("sets:", old, "->", new)
PY
rm -rf out/export2 out/fetch-new out/fetch-old
$S export-pg --url-file secrets/pg-url --out out/export2
$S fetch --config config.toml --target inhouse --identities secrets/holder1.key --out out/fetch-new > out/fetch-new.json || fail "fetch the new set"
grep -q "\"set\": \"$NEW\"" out/fetch-new.json || fail "fetch did not take the newest set"
$S verify-export out/fetch-new > /dev/null || fail "verify the new set"
same_after_base out/export2 out/fetch-new || fail "new set differs from the journal"
$S fetch --config config-replica.toml --target offsite --set "$OLD" --identities secrets/holder2.key --out out/fetch-old > out/fetch-old.json || fail "fetch the old set from the replica"
diff -r out/export/chains out/fetch-old/chains >/dev/null || fail "old set differs from the journal before the switch"
echo "old set on the replica: as the journal before the switch"
if $S retire-set --config config.toml --target inhouse --set "$OLD" > out/retire.json 2>&1; then fail "retired a set under retention"; fi
grep -q '"refused":[1-9]' out/retire.json || { cat out/retire.json; fail "retire: no refusal"; }
if $S retire-set --config config.toml --target inhouse --set "$NEW" > /dev/null 2>&1; then fail "retired the current set"; fi
$S fetch --config config.toml --target inhouse --set "$OLD" --identities secrets/holder1.key --out out/fetch-old2 > /dev/null || fail "old set gone after a refused retirement"
echo "retirement refused under Object Lock, old set intact"

step "a holder added to the current set"
$S holder-keygen --out secrets/holder3.key > secrets/holder3.pub 2>/dev/null || true
$S holder-add --config config.toml --target inhouse --recipient "$(cat secrets/holder3.pub)" || fail "holder add"
rm -rf out/fetch-h3
$S fetch --config config.toml --target inhouse --identities secrets/holder3.key --out out/fetch-h3 > /dev/null || fail "added holder cannot open the set"
echo "added holder opens the current set"

step "tenant backup: own target, only its chain, plain (the journal still starts at genesis: no base)"
write_config 1GiB tenant
$S init-bucket --config config.toml --target tenant-a >/dev/null 2>&1 || echo "bucket backup-tenant exists"
sleep 1; $S once --config config.toml || fail "ship with the tenant target"
rm -rf out/fetch-tenant out/export3
$S export-pg --url-file secrets/pg-url --out out/export3
$S fetch --config config.toml --target tenant-a --out out/fetch-tenant > out/fetch-tenant.json || fail "fetch the tenant backup without a key"
grep -q '"encrypted": false' out/fetch-tenant.json || fail "tenant set not plain"
[ "$(ls out/fetch-tenant/chains)" = "t-a" ] || fail "tenant backup holds other chains: $(ls out/fetch-tenant/chains)"
same_after_base out/export3 out/fetch-tenant || fail "tenant backup differs"
$COMPOSE -p $P exec -T db psql -U journal -At -c "SELECT chain FROM journal_ack WHERE target='tenant-a'" | tr '\n' ' ' | grep -qx 't-a ' || fail "tenant target acknowledges other chains"
write_config 1GiB

step "restore filter by tenant: one tenant with the instance chain"
rm -rf out/fetch-c
$S fetch --config config.toml --target inhouse --identities secrets/holder2.key --tenant c --out out/fetch-c > /dev/null || fail "fetch tenant c"
[ "$(ls out/fetch-c/base | tr '\n' ' ')" = "instance.json t-c.json " ] || fail "tenant filter: $(ls out/fetch-c/base)"
echo "fetched: $(ls out/fetch-c/base | tr '\n' ' ')"

step "off-site push (second mode): the in-house side uploads every set, the acknowledgements come back through inhouse"
[ -f secrets/pusher.key ] || $S signing-keygen --out secrets/pusher.key > secrets/pusher.pub
PUSH=1 write_config 1GiB
$S init-bucket --config config.toml --target remote >/dev/null 2>&1 || echo "bucket remote exists"
sleep 1; $S once --config config.toml > out/push1.json || { cat out/push1.json; fail "ship and push"; }
grep '"push":"remote"' out/push1.json
grep -q '"errors":\[\],.*"push":"remote"' out/push1.json || fail "push errors"
sleep 1; $S once --config config.toml > /dev/null || fail "ship after push"
$COMPOSE -p $P exec -T db psql -U journal -At -c "SELECT count(*) FROM journal_ack a JOIN journal_ack h ON h.chain = a.chain AND h.target = 'inhouse' WHERE a.target = 'remote' AND a.complete_seq = h.complete_seq" | tee out/push-acks.txt
[ "$(cat out/push-acks.txt)" -ge 4 ] || fail "acknowledgements of the push replica"
rm -rf out/fetch-remote
cat > config-remote.toml <<C
instance = "it"
state_dir = "$D/state-remote"
keys_dir = "$D/keys"
signing_key_file = "$D/secrets/replica.key"
trusted_heads_keys = ["$(cat secrets/signing.pub)"]
$(target remote 19100 backup-remote 8MiB true false)
C
$S fetch --config config-remote.toml --target remote --identities secrets/holder2.key --out out/fetch-remote > out/fetch-remote.json || fail "fetch from the push replica"
rm -rf out/export4; $S export-pg --url-file secrets/pg-url --out out/export4 > /dev/null
same_after_base out/export4 out/fetch-remote || fail "push replica differs"
write_config 1GiB

step "nothing readable on the target"
# encrypted objects: no plaintext of the journal; plaintext objects (manifests, head states,
# acknowledgements): no chain names
if grep -rla 't_tasks_task' data/inhouse/backup-inhouse data/offsite/backup-offsite 2>/dev/null | grep -q .; then fail "plaintext on an encrypted target"; fi
if find data/inhouse/backup-inhouse data/offsite/backup-offsite -type f \( -path '*/m/*' -o -path '*/heads/*' -o -path '*/acks/*' \) -print0 | xargs -0 grep -la -e '"t-a"' -e '"t-b"' -e '"t-c"' -e '"instance"' | grep -q .; then fail "chain names in plaintext"; fi
echo "objects inhouse: $(find data/inhouse/backup-inhouse -type f | wc -l)"

step "tampering on the target is found"
SEG=$(find "data/inhouse/backup-inhouse/i3cm/test/sets/$NEW/c" -path '*/s/*' -name 'xl.meta' | head -1)
python3 - "$SEG" <<'PY'
import sys
p=sys.argv[1]; b=bytearray(open(p,'rb').read()); b[-40]^=1; open(p,'wb').write(b)
PY
rm -rf out/fetch-bad
if $S fetch --config config.toml --target inhouse --identities secrets/holder1.key --out out/fetch-bad > out/fetch-bad.json 2>&1; then fail "tampered segment accepted"; fi
echo "tampered segment refused"

echo; echo "ALL OK"
