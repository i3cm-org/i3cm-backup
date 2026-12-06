#!/bin/sh
# Acceptance bench: parallel orders on the journal stand-in, a cut during the load, restore into
# second databases, table-by-table comparison; then the same through shipper, MinIO and fetch.
# `run.sh clean` removes everything.
set -eu
# container tool: "docker compose" (default) or "podman compose" for rootless Podman
COMPOSE=${COMPOSE:-docker compose}
D=${I3CM_IT_DIR:-/opt/i3cm-test/backup}
P=i3cm-backup-test
cd "$D"
A="$D/bin/i3cm-abnahme"
S="$D/bin/i3cm-shipper"
if [ "${1:-}" = clean ]; then
  $COMPOSE -p $P down -v --remove-orphans || true
  cd / && rm -rf "$D"
  exit 0
fi
fail() { echo "FAIL: $*"; exit 1; }
# run a command, show the start of its output, fail on its exit code (no pipe that hides it)
show() { msg=$1; shift; if "$@" > out/last.out 2>&1; then cut -c1-600 out/last.out; else cut -c1-1500 out/last.out; fail "$msg"; fi; }
step() { echo; echo "== $*"; }
psql_() { $COMPOSE -p $P exec -T db psql -U bench -v ON_ERROR_STOP=1 -At "$@"; }

umask 077
mkdir -p secrets out keys state
[ -f secrets/pg-password ] || head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' > secrets/pg-password
[ -f secrets/minio-user ] || head -c 12 /dev/urandom | od -An -tx1 | tr -d ' \n' > secrets/minio-user
[ -f secrets/minio-password ] || head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' > secrets/minio-password
DBS="restored pit pitraw based onlyone vias3 tenant1 newset oldset prebase fullrest oldtime facts genesis"
FULLDBS="offdb fullro fulldisc"
for db in src $DBS $FULLDBS; do
  printf 'host=127.0.0.1 port=15432 user=bench dbname=%s password=%s\n' $db "$(cat secrets/pg-password)" > secrets/$db.url
done
printf 'MINIO_USER=%s\nMINIO_PASSWORD=%s\nPG_PASSWORD=%s\n' "$(cat secrets/minio-user)" "$(cat secrets/minio-password)" "$(cat secrets/pg-password)" > .env

step "start PostgreSQL and MinIO"
$COMPOSE -p $P up -d --quiet-pull 2>&1 | grep -v -e Creat -e Start -e Network -e Pull -e Extract -e Download -e Wait || true
for i in $(seq 1 60); do
  if $COMPOSE -p $P exec -T db pg_isready -U bench >/dev/null 2>&1 && curl -sf http://127.0.0.1:19000/minio/health/ready >/dev/null; then break; fi
  sleep 1
done
sleep 2
for db in $DBS $FULLDBS; do
  for i in $(seq 1 30); do
    if [ "$(psql_ -d src -c "SELECT count(*) FROM pg_database WHERE datname='$db'" 2>/dev/null)" = 1 ]; then break; fi
    psql_ -d src -c "CREATE DATABASE $db" >/dev/null 2>&1 || sleep 1
  done
done
$A setup --db secrets/src.url
for db in $DBS; do $A setup --db secrets/$db.url --restore-target; done
for db in $FULLDBS; do $A setup --db secrets/$db.url; done
# the tables come from the database, as they will from the kernel: here they must be the stand-in's
show "catalog of the source" $A check-catalog --db secrets/src.url
show "catalog of a restore target" $A check-catalog --db secrets/restored.url

step "journal rules (SPEC §2.2): two chains in one transaction refused, rollback leaves no gap"
psql_ -d src -c "INSERT INTO tenant (id, name) VALUES ('00000000-0000-4000-8000-0000000000a1','x1')" >/dev/null
if psql_ -d src -c "BEGIN; INSERT INTO tenant (id, name) VALUES ('00000000-0000-4000-8000-0000000000a2','x2'); INSERT INTO object (tenant_id, id, created_txn) VALUES ('00000000-0000-4000-8000-0000000000a1', gen_random_uuid(), 1); COMMIT;" 2>out/two.err; then fail "two chains accepted"; fi
grep -q journal.two_chains out/two.err || fail "two chains: wrong error"
psql_ -d src -c "BEGIN; INSERT INTO object (tenant_id, id, created_txn) VALUES ('00000000-0000-4000-8000-0000000000a1', gen_random_uuid(), 1); ROLLBACK;" >/dev/null
psql_ -d src -c "INSERT INTO object (tenant_id, id, created_txn) VALUES ('00000000-0000-4000-8000-0000000000a1', gen_random_uuid(), 1)" >/dev/null
psql_ -d src -c "SELECT string_agg(seq::text, ',' ORDER BY seq) FROM journal WHERE chain='t-00000000-0000-4000-8000-0000000000a1'" | tee out/x1.seq
grep -qx '0,1' out/x1.seq || fail "gap after rollback"
echo "ok"

step "journal rules: SET CONSTRAINTS IMMEDIATE and TRUNCATE are refused"
if psql_ -d src -c "BEGIN; SET CONSTRAINTS journal_close_trg IMMEDIATE; INSERT INTO object (tenant_id, id, created_txn) VALUES ('00000000-0000-4000-8000-0000000000a1', gen_random_uuid(), 1); INSERT INTO object (tenant_id, id, created_txn) VALUES ('00000000-0000-4000-8000-0000000000a1', gen_random_uuid(), 1); COMMIT;" 2>out/imm.err >/dev/null; then fail "immediate close accepted"; fi
grep -q journal.after_close out/imm.err || fail "immediate close: wrong error"
if psql_ -d src -c "TRUNCATE text_part" 2>out/trunc.err >/dev/null; then fail "TRUNCATE accepted"; fi
grep -q journal.truncate out/trunc.err || fail "TRUNCATE: wrong error"
echo "ok"

step "phase 1: parallel orders as the kernel does them (16 workers, 3 tenants, half on tenant 0), cut during the load"
$A load --db secrets/src.url --tenants 3 --workers 16 --orders 300 --purge-every 40 > out/load.json &
LOAD=$!
sleep 3
$A snapshot --db secrets/src.url --out out/snap.json > out/snap-summary.json
wait $LOAD || fail "load"
cat out/load.json; echo
T0=t-7e5a0000-0000-4000-8000-000000000000
CUT=$(python3 -c "import json;print(json.load(open('out/snap.json'))['heads'].get('$T0',-1))")
END=$(psql_ -d src -c "SELECT seq FROM journal_head WHERE chain='$T0'")
echo "cut of $T0 at $CUT of $END"
[ "$CUT" -gt 100 ] && [ "$CUT" -lt $((END - 100)) ] || fail "the cut does not lie inside the load"
grep -q '"mixed"' out/load.json || fail "no mixed orders"
[ "$(psql_ -d src -c "SELECT count(*) FROM text_part WHERE text_type='notes2'")" -gt 0 ] || fail "no key change happened"

step "phase 2: without tenant_clock (only the journal head orders the commits), few hot objects, short lock timeout"
$A load --db secrets/src.url --first-tenant 10 --tenants 2 --workers 16 --orders 150 --purge-every 30 --no-clock --hot 5 > out/load2.json || fail "load 2"
cat out/load2.json; echo
python3 -c "import json,sys;r=json.load(open('out/load2.json'));sys.exit(0 if r['retried']>0 else 1)" || fail "no collisions in the hot load"

step "journal itself: chains verify, commit order = kernel numbering, one entry per transaction, buffer empty"
$A check-journal --db secrets/src.url || fail "journal check"
[ "$(psql_ -d src -c "SELECT count(*) FROM journal_txn")" = 0 ] || fail "journal_txn not empty"

step "no token hash anywhere in the journal"
N=$(psql_ -d src -c "SELECT count(*) FROM journal_event e JOIN token t ON position(convert_to(t.hash,'UTF8') in e.payload) > 0")
[ "$N" = 0 ] || fail "token hash in the journal ($N)"
# also for revoked tokens (their rows are gone): no token fact carries a hash at all
N=$(psql_ -d src -c "SELECT count(*) FROM journal_event WHERE payload IS NOT NULL AND (convert_from(payload,'UTF8')::jsonb ->> 't') = 'token' AND ((convert_from(payload,'UTF8')::jsonb -> 'k') ? 'hash' OR (convert_from(payload,'UTF8')::jsonb -> 'row') ? 'hash')")
[ "$N" = 0 ] || fail "token fact with a hash ($N)"
[ "$(psql_ -d src -c "SELECT count(*) FROM journal_event WHERE payload IS NOT NULL AND (convert_from(payload,'UTF8')::jsonb ->> 't') = 'token' AND (convert_from(payload,'UTF8')::jsonb ->> 'op') = 'deleted'")" -gt 0 ] || fail "no revoked token in the journal"
echo "ok"

step "export before the erasure (payloads still there)"
rm -rf out/export-raw
$A export --db secrets/src.url --out out/export-raw

step "erasure as in SPEC §5: payloads of purged objects' rows blanked (digest stays)"
psql_ -d src -c "UPDATE journal_event e SET payload = NULL, erased = true FROM purge_log p
  WHERE e.payload IS NOT NULL AND e.chain = 't-' || p.tenant_id
    AND position(convert_to(p.target, 'UTF8') in e.payload) > 0
    AND convert_from(e.payload, 'UTF8') ~ '\"t\": \"(object|object_state|t_tasks_task|content|text_part|r_tasks_task_related)\"'
    AND NOT EXISTS (SELECT 1 FROM journal_event e2 WHERE e2.chain = e.chain AND e2.seq = e.seq AND e2.payload IS NOT NULL AND position(convert_to('\"purge_log\"', 'UTF8') in e2.payload) > 0)" | tee out/erased.txt
[ "$(psql_ -d src -c 'SELECT count(*) FROM journal_event WHERE erased')" -gt 0 ] || fail "nothing erased"
$A check-journal --db secrets/src.url > /dev/null || fail "journal check after erasure"

step "export, full restore into a second database, table-by-table comparison"
rm -rf out/export
$A export --db secrets/src.url --out out/export
$A restore --from out/export --db secrets/restored.url --report out/full-report.json
show "full restore differs" $A compare --expected-db secrets/src.url --actual-db secrets/restored.url
python3 -c "import json,sys;r=json.load(open('out/full-report.json'));print('skipped after erasure:', r['skipped_after_erasure']);sys.exit(0 if r['skipped_after_erasure']>0 else 1)" || fail "erasure path not exercised"
MAXTXN=$(psql_ -d src -c "SELECT max(id) FROM txn")
NEXT=$(psql_ -d restored -c "SELECT nextval('txn_seq')")
[ "$NEXT" -gt "$MAXTXN" ] || fail "txn_seq after restore ($NEXT) not above the source ($MAXTXN)"
psql_ -d restored -c "INSERT INTO r_tasks_task_related (tenant_id, id, a_id, b_id, valid_from) VALUES (gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), 1); INSERT INTO purge_log (tenant_id, kind, target, summary) VALUES (gen_random_uuid(), 'x', 'x', '{}')" >/dev/null || fail "serials collide after restore"
echo "sequences ok"

step "point in time: restore up to the cut, compare with the snapshot (minus later purges)"
$A restore --from out/export --db secrets/pit.url --until out/snap.json --report out/pit-report.json
python3 -c "import json,sys;r=json.load(open('out/pit-report.json'));n=sum(len(v) for v in r['purged_after_cut'].values());print('objects purged after the cut:', n);sys.exit(0 if n else 1)" || fail "no purge after the cut"
show "point in time differs" $A compare --expected-snapshot out/snap.json --restore-report out/pit-report.json --actual-db secrets/pit.url

step "point in time from the export before the erasure: the restore removes later-purged objects by id (also under earlier keys)"
$A restore --from out/export-raw --db secrets/pitraw.url --until out/snap.json --report out/pitraw-report.json
python3 -c "import json,sys;r=json.load(open('out/pitraw-report.json'));print('rows removed for objects purged after the cut:', r['erased_after_cut']);sys.exit(0 if r['erased_after_cut']>0 else 1)" || fail "restore removed nothing after the cut"
show "point in time (before erasure) differs" $A compare --expected-snapshot out/snap.json --restore-report out/pitraw-report.json --actual-db secrets/pitraw.url

T1=7e5a0000-0000-4000-8000-000000000001
step "base cut: every chain from a base without the purged objects, restore, compare"
rm -rf out/export-base
show "export with a base" $A export --db secrets/src.url --out out/export-base --base
$A restore --from out/export-base --db secrets/based.url --report out/based-report.json > out/based.json
python3 - <<'PY' || fail "base"
import json, os
r = json.load(open('out/based-report.json'))
chains = len(os.listdir('out/export-base/base'))
assert len(r['bases']) == chains and r['base_rows'] > 0, r
for f in os.listdir('out/export-base/base'):
    d = json.load(open(os.path.join('out/export-base/base', f))).get('digest', '')
    assert d.startswith('stand-in-sha256:'), (f, 'base without digest')
print(f"{chains} chains from a base, {r['base_rows']} rows, {r['entries']} entries after it, each base with its digest")
PY
show "restore from the base differs" $A compare --expected-db secrets/src.url --actual-db secrets/based.url
psql_ -d src -c "SELECT DISTINCT target FROM purge_log WHERE kind = 'object'" > out/purged-ids
[ -s out/purged-ids ] || fail "no purged object"
python3 - <<'PY' || fail "a purged object is in the base"
import json, os
ids = [l.strip() for l in open('out/purged-ids') if l.strip()]
n = 0
for f in os.listdir('out/export-base/base'):
    b = json.load(open(os.path.join('out/export-base/base', f)))
    for r in b['rows']:
        # the tables purge_object empties (txn_audit and purge_log keep the id, also in the source)
        if r['table'] not in ('object', 'object_state', 't_tasks_task', 'content', 'text_part', 'r_tasks_task_related'):
            continue
        n += 1
        for i in ids:
            assert i not in r['row'], (f, r['table'], i)
print(f"{len(ids)} purged objects, none of them in {n} base rows of the object tables")
PY

step "restore filtered by tenant: only $T1"
$A restore --from out/export-base --db secrets/onlyone.url --tenant $T1 > /dev/null
show "tenant restore differs" $A compare --expected-db secrets/src.url --actual-db secrets/onlyone.url --tenant $T1
[ "$(psql_ -d onlyone -c 'SELECT count(*) FROM tenant')" = 1 ] || fail "other tenants restored"
echo "one tenant restored"

step "kernel facts in the reference restore (prepared for the kernel; the stand-in writes none)"
rm -rf out/export-facts out/export-genesis
cp -r out/export-base out/export-facts
OBJ=$(psql_ -d src -c "SELECT id FROM object WHERE tenant_id='$T1' ORDER BY id LIMIT 1")
T2CH=t-7e5a0000-0000-4000-8000-000000000002
$A add-fact --dir out/export-facts --chain t-$T1 --payload "{\"fact\":\"erasure\",\"kind\":\"object\",\"ids\":[\"$OBJ\"],\"rows\":{}}" > /dev/null
$A add-fact --dir out/export-facts --chain t-$T1 --payload '{"op":"fact","fact":"token.issued","id":"tok-1"}' > /dev/null
$A add-fact --dir out/export-facts --chain t-$T1 --payload '{"op":"fact","fact":"digest.check","seq":1,"digest":"x"}' > /dev/null
$A add-fact --dir out/export-facts --chain $T2CH --payload '{"fact":"erasure","kind":"tenant","log":{}}' > /dev/null
$A restore --from out/export-facts --db secrets/facts.url --report out/facts-report.json > /dev/null
python3 - "$T2CH" <<'PY' || fail "kernel facts"
import json, sys
r = json.load(open('out/facts-report.json'))
assert r['erasures_applied'] == 1 and r['erasure_rows'] > 0, r
assert r['tenants_erased'] == [sys.argv[1]], r['tenants_erased']
assert r['tokens_to_reissue'] == ['tok-1'], r['tokens_to_reissue']
assert r['facts_skipped'] == {'digest.check': 1}, r['facts_skipped']
print(f"erasure applied ({r['erasure_rows']} rows), tenant {sys.argv[1]} left out, 1 token to reissue, 1 fact skipped")
PY
show "restore with kernel facts differs" $A compare --expected-db secrets/src.url --restore-report out/facts-report.json --actual-db secrets/facts.url
mkdir -p out/export-genesis
$A add-fact --dir out/export-genesis --chain t-00000000-0000-4000-8000-0000000000b1 --payload '{"fact":"genesis","rows":{"object":3},"digest":"x"}' > /dev/null
if $A restore --from out/export-genesis --db secrets/genesis.url > out/genesis.out 2>&1; then fail "a genesis with rows was restored without its base"; fi
grep -q "needs its base" out/genesis.out || { cat out/genesis.out; fail "genesis without base: wrong error"; }
echo "genesis with rows and no base: refused"

step "through the shipper: MinIO with Object Lock, two holders, the first set from genesis; a plain tenant backup beside it"
[ -f secrets/holder1.key ] || $S holder-keygen --out secrets/holder1.key > secrets/holder1.pub
[ -f secrets/holder2.key ] || $S holder-keygen --out secrets/holder2.key > secrets/holder2.pub
[ -f secrets/signing.key ] || $S signing-keygen --out secrets/signing.key > secrets/signing.pub
cat > shipper.toml <<C
instance = "bench"
state_dir = "$D/state"
keys_dir = "$D/keys"
signing_key_file = "$D/secrets/signing.key"
heads_interval = "1s"
trusted_heads_keys = ["$(cat secrets/signing.pub)"]
[source]
kind = "pg"
url_file = "$D/secrets/src.url"
[[target]]
name = "inhouse"
mandatory = true
holders = ["$(cat secrets/holder1.pub)", "$(cat secrets/holder2.pub)"]
[target.s3]
endpoint = "http://127.0.0.1:19000"
bucket = "bench"
prefix = "i3cm/bench/"
access_key_file = "$D/secrets/minio-user"
secret_key_file = "$D/secrets/minio-password"
[target.policy.flush]
max_bytes = "64KiB"
max_age = "1s"
[target.policy.lock]
days = 1
[[target]]
name = "tenant-target"
scope = "tenant"
tenant = "$T1"
encrypt = false
[target.s3]
endpoint = "http://127.0.0.1:19000"
bucket = "bench-tenant"
prefix = "i3cm/bench/"
access_key_file = "$D/secrets/minio-user"
secret_key_file = "$D/secrets/minio-password"
[target.policy.flush]
max_age = "1s"
[target.policy.lock]
days = 1
C
$S init-bucket --config shipper.toml --target inhouse >/dev/null 2>&1 || true
$S init-bucket --config shipper.toml --target tenant-target >/dev/null 2>&1 || true
show "ship" $S once --config shipper.toml
grep -q '"bases":0' out/last.out || fail "the first set did not start at genesis"
psql_ -d src -c "SELECT count(*) FROM journal_ack a JOIN journal_head h USING (chain) WHERE a.target = 'inhouse' AND a.complete_seq = h.seq" | tee out/acked
[ "$(cat out/acked)" = "$(psql_ -d src -c 'SELECT count(*) FROM journal_head')" ] || fail "not every chain complete on the target"
rm -rf out/fetch
show "fetch" $S fetch --config shipper.toml --target inhouse --identities secrets/holder2.key --out out/fetch
$A restore --from out/fetch --db secrets/vias3.url > /dev/null
show "restore via the shipper differs" $A compare --expected-db secrets/src.url --actual-db secrets/vias3.url
rm -rf out/fetch-tenant
show "fetch the tenant backup without a key" $S fetch --config shipper.toml --target tenant-target --out out/fetch-tenant
[ "$(ls out/fetch-tenant/chains)" = "t-$T1" ] || fail "tenant backup holds other chains"
$A restore --from out/fetch-tenant --db secrets/tenant1.url > /dev/null
show "tenant backup differs" $A compare --expected-db secrets/src.url --actual-db secrets/tenant1.url --tenant $T1

step "new set: load goes on, cut, new set; the old set ends at the cut, the new one starts there"
$A load --db secrets/src.url --tenants 3 --workers 8 --orders 80 --purge-every 20 > out/load3.json || fail "load 3"
sleep 2
show "ship into the old set" $S once --config shipper.toml
OLD=$(python3 -c "import json;print(json.load(open('state/target-inhouse.json'))['set'])")
# a cut by time as the kernel's restore takes it (--until <RFC3339>): the load has ended, so the
# time and the snapshot name the same state
T2=$(psql_ -d src -c "SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')")
$A snapshot --db secrets/src.url --out out/snap2.json > /dev/null
show "new set" $S new-set --config shipper.toml --target inhouse
grep -q '"bases":[1-9]' out/last.out || fail "the new set has no bases"
NEW=$(python3 -c "import json;print(json.load(open('state/target-inhouse.json'))['set'])")
[ "$OLD" != "$NEW" ] || fail "no new set"
[ ! -f "keys/inhouse/$OLD.key" ] || fail "old key still on the instance"
$A load --db secrets/src.url --tenants 3 --workers 8 --orders 80 --purge-every 20 > out/load4.json || fail "load 4"
sleep 2  # older than max_age (1s): everything goes
show "ship into the new set" $S once --config shipper.toml
rm -rf out/fetch-new out/fetch-old
show "fetch the new set" $S fetch --config shipper.toml --target inhouse --identities secrets/holder1.key --out out/fetch-new
grep -q "\"set\": \"$NEW\"" out/last.out || fail "fetch did not take the new set"
$A restore --from out/fetch-new --db secrets/newset.url > /dev/null
show "restore of the new set differs" $A compare --expected-db secrets/src.url --actual-db secrets/newset.url
show "fetch the old set" $S fetch --config shipper.toml --target inhouse --set "$OLD" --identities secrets/holder2.key --out out/fetch-old
$A restore --from out/fetch-old --db secrets/oldset.url --until out/snap2.json --report out/oldset-report.json > /dev/null
show "the old set at the cut differs" $A compare --expected-snapshot out/snap2.json --restore-report out/oldset-report.json --actual-db secrets/oldset.url
$A restore --from out/fetch-old --db secrets/oldtime.url --until-time "$T2" --report out/oldtime-report.json > /dev/null
show "the old set at the time $T2 differs" $A compare --expected-snapshot out/snap2.json --restore-report out/oldtime-report.json --actual-db secrets/oldtime.url
if $A restore --from out/fetch-new --db secrets/prebase.url --until out/snap.json > out/before-base.out 2>&1; then fail "a point in time before the base was restored from the new set"; fi
grep -q "before the base" out/before-base.out || fail "point in time before the base: wrong error"
if $S retire-set --config shipper.toml --target inhouse --set "$OLD" > out/retire.json 2>&1; then fail "retired a set under retention"; fi
grep -q '"refused":[1-9]' out/retire.json || { cat out/retire.json; fail "retire: no refusal"; }
echo "old set refused to retire under Object Lock"

step "backup switched off (SPEC §1.1): no trigger, nothing buffered or journaled, commit cost"
t0=$(date +%s%N)
$A load --db secrets/offdb.url --tenants 2 --workers 8 --orders 200 --purge-every 0 > out/off-on.json || fail "load with the journal"
t1=$(date +%s%N)
N_OFF=$(psql_ -d offdb -c "SELECT journal_off()")
[ "$N_OFF" -gt 0 ] || fail "journal_off removed nothing"
[ "$(psql_ -d offdb -c "SELECT count(*) FROM pg_trigger WHERE tgname LIKE 'journal_%'")" = 0 ] || fail "journal triggers left"
J0=$(psql_ -d offdb -c "SELECT count(*) FROM journal")
t2=$(date +%s%N)
$A load --db secrets/offdb.url --first-tenant 30 --tenants 2 --workers 8 --orders 200 --purge-every 0 > out/off-off.json || fail "load without the journal"
t3=$(date +%s%N)
[ "$(psql_ -d offdb -c "SELECT count(*) FROM journal")" = "$J0" ] || fail "journal written while off"
[ "$(psql_ -d offdb -c "SELECT (SELECT count(*) FROM journal_buf) + (SELECT count(*) FROM journal_txn)")" = 0 ] || fail "buffered while off"
echo "off: $N_OFF triggers removed, no journal rows, no buffer; 200 orders with journal $(( (t1 - t0) / 1000000 )) ms, without $(( (t3 - t2) / 1000000 )) ms (informative)"

step "full journal, read only (SPEC §8.3, default): commits refused with backup.journal_full and a hint, reads go on"
psql_ -d fullro -c "INSERT INTO journal_settings VALUES (1, 'read_only', 3000, NULL); INSERT INTO tenant (id, name) VALUES ('00000000-0000-4000-8000-0000000000f1', 'full')" > /dev/null
REFUSED=0
for i in $(seq 1 40); do
  if ! psql_ -d fullro -c "INSERT INTO object (tenant_id, id, created_txn) VALUES ('00000000-0000-4000-8000-0000000000f1', gen_random_uuid(), $i)" > /dev/null 2> out/ro.err; then REFUSED=1; break; fi
done
[ "$REFUSED" = 1 ] || fail "the full journal took every commit"
grep -q 'backup.journal_full' out/ro.err && grep -q 'HINT' out/ro.err || { cat out/ro.err; fail "read only: wrong error"; }
H1=$(psql_ -d fullro -c "SELECT seq FROM journal_head")
psql_ -d fullro -c "INSERT INTO object (tenant_id, id, created_txn) VALUES ('00000000-0000-4000-8000-0000000000f1', gen_random_uuid(), 99)" > /dev/null 2>&1 && fail "second commit accepted"
[ "$(psql_ -d fullro -c "SELECT seq FROM journal_head")" = "$H1" ] || fail "head moved while read only"
psql_ -d fullro -c "SELECT count(*) FROM object" > /dev/null || fail "reading refused"
echo "refused after $i commits at head $H1: $(grep -o 'backup.journal_full[^\n]*' out/ro.err | head -1 | cut -c1-90)"

step "full journal, discard (SPEC §8.3): the target is away, the queue is discarded and the gap recorded; back again, the shipper starts a new set from a base"
psql_ -d fulldisc -c "INSERT INTO journal_settings VALUES (1, 'discard', 60000, NULL)" > /dev/null
cat > shipper-full.toml <<C
instance = "bench-full"
state_dir = "$D/state-full"
keys_dir = "$D/keys-full"
signing_key_file = "$D/secrets/signing.key"
heads_interval = "1s"
trusted_heads_keys = ["$(cat secrets/signing.pub)"]
[source]
kind = "pg"
url_file = "$D/secrets/fulldisc.url"
[[target]]
name = "voll"
mandatory = true
holders = ["$(cat secrets/holder1.pub)"]
[target.s3]
endpoint = "http://127.0.0.1:19000"
bucket = "bench-full"
prefix = "i3cm/bench/"
access_key_file = "$D/secrets/minio-user"
secret_key_file = "$D/secrets/minio-password"
[target.policy.flush]
max_age = "1s"
[target.policy.lock]
days = 1
C
$S init-bucket --config shipper-full.toml --target voll >/dev/null 2>&1 || true
$A load --db secrets/fulldisc.url --tenants 2 --workers 4 --orders 40 --purge-every 10 > /dev/null || fail "load before the outage"
sleep 2
show "ship before the outage" $S once --config shipper-full.toml
$A load --db secrets/fulldisc.url --tenants 2 --workers 4 --orders 300 --purge-every 25 > out/full-load.json || fail "load during the outage (discard must not refuse)"
GAPS=$(psql_ -d fulldisc -c "SELECT count(*) FROM journal_gap")
[ "$GAPS" -gt 0 ] || fail "no gap recorded"
echo "gaps recorded: $GAPS"
sleep 2
show "ship after the outage" $S once --config shipper-full.toml
grep -q '"gap":"the journal discarded' out/last.out || fail "the shipper did not see the gap"
grep -q '"new_set":"' out/last.out || fail "no new set after the gap"
sleep 2
show "ship again" $S once --config shipper-full.toml
grep -q '"gap":null' out/last.out || fail "a second new set for the same gap"
rm -rf out/fetch-full
show "fetch after the gap" $S fetch --config shipper-full.toml --target voll --identities secrets/holder1.key --out out/fetch-full
$A restore --from out/fetch-full --db secrets/fullrest.url > /dev/null
show "restore after the gap differs" $A compare --expected-db secrets/fulldisc.url --actual-db secrets/fullrest.url

step "tampering in the journal is found"
psql_ -d src -c "UPDATE journal_event SET payload = convert_to('{\"op\":\"put\",\"t\":\"object\",\"k\":{},\"row\":{}}', 'UTF8') WHERE (chain, seq, idx) = (SELECT chain, seq, idx FROM journal_event WHERE payload IS NOT NULL ORDER BY seq DESC LIMIT 1)" >/dev/null
if $A check-journal --db secrets/src.url > out/tamper.json; then fail "tampered event not found"; fi
cut -c1-300 out/tamper.json
echo; echo "ALL OK"
