-- Stand-in for the kernel's backup journal, on a small schema of the
-- kernel's shape. Capture by row trigger into journal_buf; closing by a deferred constraint
-- trigger at COMMIT on journal_txn (one row per transaction): one entry per transaction, one chain
-- per tenant, gap-free seq in commit order.
-- Requires PostgreSQL 13+ (gen_random_uuid, pg_current_xact_id). Load schema.sql first.
--
-- Rules the kernel must keep (checked here where possible):
--  * no tracked write after the close: under SET CONSTRAINTS ... IMMEDIATE the close runs after
--    the first tracked statement, and every later tracked write raises `journal.after_close`
--    (a transaction with a single tracked statement still commits as one entry); the same for
--    tracked writes of later deferred triggers;
--  * no TRUNCATE of tracked tables (raises), no session_replication_role = replica, no DISABLE
--    TRIGGER; DDL that rewrites rows (ADD COLUMN ... DEFAULT backfill) is a fact of its own;
--  * no PREPARE TRANSACTION with tracked writes (the head lock would be held until COMMIT PREPARED);
--  * no NOTIFY in the commit path: one NOTIFY serialises the commits of all tenants database-wide.
--    The shipper polls journal_head instead.
--  * writers in REPEATABLE READ / SERIALIZABLE get 40001 at the close when the chain moved since
--    their snapshot and must retry.

-- ---------------------------------------------------------------- journal (SPEC §2.2, §8.1)
CREATE TABLE IF NOT EXISTS journal_buf (xid xid8 NOT NULL, chain text NOT NULL, tbl text NOT NULL, pk jsonb NOT NULL, op text NOT NULL, inserted boolean NOT NULL, row_data jsonb, valid_to bigint, ord bigserial, PRIMARY KEY (xid, tbl, pk));
CREATE TABLE IF NOT EXISTS journal_txn (xid xid8 PRIMARY KEY);
CREATE TABLE IF NOT EXISTS journal_head (chain text PRIMARY KEY, seq bigint NOT NULL, epoch bigint NOT NULL DEFAULT 1, hash text NOT NULL, committed_at timestamptz NOT NULL, closed boolean NOT NULL DEFAULT false);
CREATE TABLE IF NOT EXISTS journal (chain text NOT NULL, seq bigint NOT NULL, epoch bigint NOT NULL, prev text NOT NULL, committed_at timestamptz NOT NULL, body bytea NOT NULL, hash text NOT NULL, bytes bigint NOT NULL, PRIMARY KEY (chain, seq));
CREATE TABLE IF NOT EXISTS journal_event (chain text NOT NULL, seq bigint NOT NULL, idx int NOT NULL, nonce bytea NOT NULL, payload bytea, erased boolean NOT NULL DEFAULT false, PRIMARY KEY (chain, seq, idx));
CREATE TABLE IF NOT EXISTS journal_target (name text PRIMARY KEY, mandatory boolean NOT NULL, kind text NOT NULL, location text NOT NULL, avv text NOT NULL, heartbeat_at timestamptz NOT NULL, cert_expires_at timestamptz, config_hash text NOT NULL);
CREATE TABLE IF NOT EXISTS journal_ack (target text NOT NULL, chain text NOT NULL, shipped_seq bigint NOT NULL, complete_seq bigint NOT NULL, acked_at timestamptz NOT NULL, receipt text NOT NULL, PRIMARY KEY (target, chain));
-- Full journal (SPEC §8.3): what happens when the unacknowledged part of a chain exceeds the limit.
-- No row: no limit. on_full 'read_only' (default of the kernel): the commit is refused with
-- backup.journal_full; 'discard': the unacknowledged entries of the chain are dropped, the gap
-- is recorded in journal_gap, and the shipper starts a new set from a base when it sees it.
-- The stand-in measures per chain; the kernel measures over the instance (§8.3).
CREATE TABLE IF NOT EXISTS journal_settings (id int PRIMARY KEY CHECK (id = 1), on_full text NOT NULL CHECK (on_full IN ('read_only', 'discard')),
  max_unacked_bytes bigint, max_lag interval);
CREATE TABLE IF NOT EXISTS journal_gap (chain text NOT NULL, from_seq bigint NOT NULL, to_seq bigint NOT NULL, at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (chain, from_seq));

-- Buffer one fact for (transaction, table, key), keeping the end state. `ins`: the row comes into
-- existence with this fact (INSERT, or the new key of a key change).
CREATE OR REPLACE FUNCTION journal_buffer(x xid8, ch text, t text, k jsonb, kind text, r jsonb, old_r jsonb) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  have record;
BEGIN
  SELECT * INTO have FROM journal_buf WHERE xid = x AND tbl = t AND pk = k;
  IF kind = 'insert' THEN
    IF FOUND THEN
      -- deleted and inserted again in the same transaction: the end state
      UPDATE journal_buf SET op = 'put', row_data = r, valid_to = NULL WHERE xid = x AND tbl = t AND pk = k;
    ELSE
      INSERT INTO journal_buf (xid, chain, tbl, pk, op, inserted, row_data) VALUES (x, ch, t, k, 'put', true, r);
    END IF;
  ELSIF kind = 'update' THEN
    IF FOUND THEN
      -- changed again in this transaction (also after a closing): the full end state
      UPDATE journal_buf SET op = 'put', row_data = r, valid_to = NULL WHERE xid = x AND tbl = t AND pk = k;
    ELSIF (old_r ? 'valid_to') AND (old_r -> 'valid_to') = 'null'::jsonb AND (r -> 'valid_to') <> 'null'::jsonb
          AND (old_r - 'valid_to') = (r - 'valid_to') THEN
      INSERT INTO journal_buf (xid, chain, tbl, pk, op, inserted, valid_to) VALUES (x, ch, t, k, 'closed', false, (r ->> 'valid_to')::bigint);
    ELSE
      INSERT INTO journal_buf (xid, chain, tbl, pk, op, inserted, row_data) VALUES (x, ch, t, k, 'put', false, r);
    END IF;
  ELSE -- delete
    IF FOUND AND have.inserted THEN
      DELETE FROM journal_buf WHERE xid = x AND tbl = t AND pk = k;
    ELSIF FOUND THEN
      UPDATE journal_buf SET op = 'deleted', row_data = NULL, valid_to = NULL WHERE xid = x AND tbl = t AND pk = k;
    ELSE
      INSERT INTO journal_buf (xid, chain, tbl, pk, op, inserted) VALUES (x, ch, t, k, 'deleted', false);
    END IF;
  END IF;
END $$;

-- Capture. Settings pinned, so the facts do not depend on the writer's session.
CREATE OR REPLACE FUNCTION journal_capture() RETURNS trigger LANGUAGE plpgsql
SET TimeZone = 'UTC' SET extra_float_digits = 1 SET IntervalStyle = 'iso_8601' SET DateStyle = 'ISO, YMD' AS $$
DECLARE
  pkcols text[] := TG_ARGV;
  x xid8 := pg_current_xact_id();
  r jsonb;
  o jsonb;
  k jsonb := '{}';
  ko jsonb := '{}';
  c text;
  ch text;
  cho text;
BEGIN
  IF current_setting('i3cm.journal_closed', true) = x::text THEN
    RAISE EXCEPTION 'journal.after_close: % written after the journal entry of this transaction was closed', TG_TABLE_NAME;
  END IF;
  IF TG_OP <> 'DELETE' THEN r := to_jsonb(NEW); END IF;
  IF TG_OP <> 'INSERT' THEN o := to_jsonb(OLD); END IF;
  IF TG_OP = 'UPDATE' AND o = r THEN RETURN NULL; END IF; -- no change
  FOREACH c IN ARRAY pkcols LOOP
    IF r IS NOT NULL THEN k := k || jsonb_build_object(c, r -> c); END IF;
    IF o IS NOT NULL THEN ko := ko || jsonb_build_object(c, o -> c); END IF;
  END LOOP;
  IF TG_TABLE_NAME = 'tenant' THEN
    ch := 't-' || (r ->> 'id'); cho := 't-' || (o ->> 'id');
  ELSE
    ch := 't-' || (r ->> 'tenant_id'); cho := 't-' || (o ->> 'tenant_id');
  END IF;
  IF coalesce(ch, cho) IS NULL THEN
    RAISE EXCEPTION 'journal.no_chain: row of % without tenant (instance chain not part of this stand-in)', TG_TABLE_NAME;
  END IF;
  IF TG_TABLE_NAME = 'token' THEN r := r - 'hash'; o := o - 'hash'; END IF;
  INSERT INTO journal_txn (xid) VALUES (x) ON CONFLICT DO NOTHING;
  IF TG_OP = 'INSERT' THEN
    PERFORM journal_buffer(x, ch, TG_TABLE_NAME, k, 'insert', r, NULL);
  ELSIF TG_OP = 'DELETE' THEN
    PERFORM journal_buffer(x, cho, TG_TABLE_NAME, ko, 'delete', NULL, o);
  ELSIF k = ko AND ch = cho THEN
    PERFORM journal_buffer(x, ch, TG_TABLE_NAME, k, 'update', r, o);
  ELSE
    -- the key or the tenant changed: the old row goes, a new one comes (another tenant: two
    -- chains in one transaction, refused at the close)
    PERFORM journal_buffer(x, cho, TG_TABLE_NAME, ko, 'delete', NULL, o);
    PERFORM journal_buffer(x, ch, TG_TABLE_NAME, k, 'insert', r, NULL);
  END IF;
  RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION journal_no_truncate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'journal.truncate: TRUNCATE of % bypasses the journal', TG_TABLE_NAME;
END $$;

-- Close: at COMMIT, once per transaction (the constraint trigger sits on journal_txn).
CREATE OR REPLACE FUNCTION journal_close() RETURNS trigger LANGUAGE plpgsql
SET TimeZone = 'UTC' AS $$
DECLARE
  x xid8 := NEW.xid;
  chains text[];
  ch text;
  h record;
  s bigint;
  at timestamptz;
  b record;
  i int := 0;
  nonce bytea;
  payload bytea;
  digests jsonb := '[]';
  refs jsonb := '[]';
  txns jsonb := '[]';
  body bytea;
  hsh text;
  total bigint := 0;
  lim record;
  acked bigint;
  unacked bigint;
  oldest timestamptz;
  g1 bigint;
  g2 bigint;
BEGIN
  -- from here on no tracked write of this transaction may follow
  PERFORM set_config('i3cm.journal_closed', x::text, true);
  DELETE FROM journal_txn WHERE xid = x;
  SELECT array_agg(DISTINCT chain) INTO chains FROM journal_buf WHERE xid = x;
  IF chains IS NULL THEN RETURN NULL; END IF;
  IF array_length(chains, 1) > 1 THEN
    RAISE EXCEPTION 'journal.two_chains: one transaction wrote % chains', array_length(chains, 1);
  END IF;
  ch := chains[1];
  INSERT INTO journal_head (chain, seq, hash, committed_at) VALUES (ch, -1, repeat('0', 64), '-infinity') ON CONFLICT (chain) DO NOTHING;
  SELECT * INTO h FROM journal_head WHERE chain = ch FOR UPDATE;
  IF h.closed THEN RAISE EXCEPTION 'journal.chain_closed: chain % is closed', ch; END IF;
  -- full journal: the part after what every mandatory target holds completely
  SELECT * INTO lim FROM journal_settings WHERE id = 1;
  IF FOUND THEN
    -- tenant targets count only for their own chain (they have acks for no other); without any
    -- mandatory target everything is unacknowledged (backup on means a target is expected)
    SELECT coalesce(min(coalesce(a.complete_seq, -1)), -1) INTO acked
      FROM journal_target t LEFT JOIN journal_ack a ON a.target = t.name AND a.chain = ch
     WHERE t.mandatory AND (t.kind <> 's3 tenant' OR a.chain IS NOT NULL);
    SELECT coalesce(sum(j.bytes), 0), min(j.committed_at) INTO unacked, oldest FROM journal j WHERE j.chain = ch AND j.seq > acked;
    IF (lim.max_unacked_bytes IS NOT NULL AND unacked > lim.max_unacked_bytes)
       OR (lim.max_lag IS NOT NULL AND oldest < clock_timestamp() - lim.max_lag) THEN
      IF lim.on_full = 'read_only' THEN
        RAISE EXCEPTION 'backup.journal_full: % bytes of chain % not yet on every mandatory target', unacked, ch
          USING ERRCODE = '53400', HINT = 'the instance is read only until a backup target takes the journal again';
      END IF;
      SELECT min(j.seq), max(j.seq) INTO g1, g2 FROM journal j WHERE j.chain = ch AND j.seq > acked;
      DELETE FROM journal_event WHERE chain = ch AND seq BETWEEN g1 AND g2;
      DELETE FROM journal WHERE chain = ch AND seq BETWEEN g1 AND g2;
      INSERT INTO journal_gap (chain, from_seq, to_seq) VALUES (ch, g1, g2);
    END IF;
  END IF;
  s := h.seq + 1;
  at := date_trunc('microseconds', greatest(clock_timestamp(), h.committed_at + interval '1 microsecond'));
  FOR b IN SELECT * FROM journal_buf WHERE xid = x ORDER BY ord LOOP
    IF b.op = 'put' THEN
      payload := convert_to(jsonb_build_object('op', 'put', 't', b.tbl, 'k', b.pk, 'row', b.row_data)::text, 'UTF8');
      IF b.tbl = 'content' THEN refs := refs || to_jsonb(b.row_data ->> 'sha256'); END IF;
      IF b.tbl = 'txn' THEN txns := txns || (b.row_data -> 'id'); END IF;
    ELSIF b.op = 'closed' THEN
      payload := convert_to(jsonb_build_object('op', 'closed', 't', b.tbl, 'k', b.pk, 'valid_to', b.valid_to)::text, 'UTF8');
    ELSE
      payload := convert_to(jsonb_build_object('op', 'deleted', 't', b.tbl, 'k', b.pk)::text, 'UTF8');
    END IF;
    nonce := substring(uuid_send(gen_random_uuid()) from 1 for 16);
    digests := digests || to_jsonb(encode(sha256(nonce || payload), 'hex'));
    INSERT INTO journal_event (chain, seq, idx, nonce, payload) VALUES (ch, s, i, nonce, payload);
    total := total + length(payload) + 16;
    i := i + 1;
  END LOOP;
  body := convert_to(jsonb_build_object(
    'v', 1, 'chain', ch, 'epoch', h.epoch, 'seq', s, 'prev', h.hash,
    'committed_at', to_char(at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
    'core', 'attrappe', 'xid', x::text, 'txn', txns, 'events', digests, 'refs', refs)::text, 'UTF8');
  hsh := encode(sha256(body), 'hex');
  INSERT INTO journal (chain, seq, epoch, prev, committed_at, body, hash, bytes) VALUES (ch, s, h.epoch, h.hash, at, body, hsh, total + length(body));
  UPDATE journal_head SET seq = s, hash = hsh, committed_at = at WHERE chain = ch;
  DELETE FROM journal_buf WHERE xid = x;
  RETURN NULL;
END $$;

DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'journal_close_trg' AND tgrelid = 'journal_txn'::regclass) THEN
    CREATE CONSTRAINT TRIGGER journal_close_trg AFTER INSERT ON journal_txn DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION journal_close();
  END IF;
END $$;

-- Track a table: row trigger with its key columns (checked against the table), TRUNCATE refused.
CREATE OR REPLACE FUNCTION journal_track(t text, VARIADIC pk text[]) RETURNS void LANGUAGE plpgsql AS $$
DECLARE c text;
BEGIN
  FOREACH c IN ARRAY pk LOOP
    IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = t AND column_name = c) THEN
      RAISE EXCEPTION 'journal_track: % has no column %', t, c;
    END IF;
  END LOOP;
  EXECUTE format('DROP TRIGGER IF EXISTS journal_capture_trg ON %I', t);
  EXECUTE format('CREATE TRIGGER journal_capture_trg AFTER INSERT OR UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION journal_capture(%s)', t,
                 (SELECT string_agg(quote_literal(c2), ', ') FROM unnest(pk) c2));
  EXECUTE format('DROP TRIGGER IF EXISTS journal_no_truncate_trg ON %I', t);
  EXECUTE format('CREATE TRIGGER journal_no_truncate_trg BEFORE TRUNCATE ON %I FOR EACH STATEMENT EXECUTE FUNCTION journal_no_truncate()', t);
END $$;

SELECT journal_track('tenant', 'id');
SELECT journal_track('txn', 'tenant_id', 'id');
SELECT journal_track('txn_audit', 'tenant_id', 'txn', 'seq');
SELECT journal_track('object', 'tenant_id', 'id');
SELECT journal_track('object_state', 'tenant_id', 'object_id', 'valid_from');
SELECT journal_track('t_tasks_task', 'tenant_id', 'object_id', 'valid_from');
SELECT journal_track('content', 'tenant_id', 'object_id', 'valid_from');
SELECT journal_track('text_part', 'tenant_id', 'object_id', 'text_type', 'valid_from');
SELECT journal_track('r_tasks_task_related', 'tenant_id', 'id', 'valid_from');
SELECT journal_track('profile', 'tenant_id', 'name');
SELECT journal_track('profile_right', 'tenant_id', 'profile', 'idx');
SELECT journal_track('token', 'id');  -- key without the hash (SPEC §2.1)
SELECT journal_track('purge_log', 'id');

-- Base cut: the rows of a chain as they are now, without what was purged (purged rows
-- are gone from the tables), in the shape of the captured rows (same settings, token not part of
-- it: tokens are never restored). Read in one REPEATABLE READ snapshot with journal_head, the
-- rows agree with the head: a transaction's rows and its entry commit together.
CREATE OR REPLACE FUNCTION journal_base_rows(ch text) RETURNS TABLE(tbl text, data jsonb) LANGUAGE plpgsql STABLE
SET TimeZone = 'UTC' SET extra_float_digits = 1 SET IntervalStyle = 'iso_8601' SET DateStyle = 'ISO, YMD' AS $$
DECLARE
  t text;
  tid uuid;
BEGIN
  IF ch NOT LIKE 't-%' THEN RETURN; END IF;
  tid := substr(ch, 3)::uuid;
  FOR t IN SELECT c.relname::text FROM pg_trigger g JOIN pg_class c ON c.oid = g.tgrelid
           WHERE g.tgname = 'journal_capture_trg' AND c.relname <> 'token' ORDER BY 1 LOOP
    IF t = 'tenant' THEN
      RETURN QUERY EXECUTE format('SELECT %L::text, to_jsonb(x) FROM %I x WHERE x.id = $1', t, t) USING tid;
    ELSE
      RETURN QUERY EXECUTE format('SELECT %L::text, to_jsonb(x) FROM %I x WHERE x.tenant_id = $1', t, t) USING tid;
    END IF;
  END LOOP;
END $$;

-- Contents the base refers to (as journal_close collects refs: content.sha256).
CREATE OR REPLACE FUNCTION journal_base_refs(ch text) RETURNS TABLE(sha256 text) LANGUAGE sql STABLE AS $$
  SELECT DISTINCT c.sha256 FROM content c WHERE ch LIKE 't-%' AND c.tenant_id = substr(ch, 3)::uuid AND c.sha256 IS NOT NULL $$;

-- Backup switched off (SPEC §1.1): no capture, no close, nothing buffered, nothing at commit.
CREATE OR REPLACE FUNCTION journal_off() RETURNS int LANGUAGE plpgsql AS $$
DECLARE t record; n int := 0;
BEGIN
  FOR t IN SELECT g.tgname, c.relname FROM pg_trigger g JOIN pg_class c ON c.oid = g.tgrelid
           WHERE g.tgname IN ('journal_capture_trg', 'journal_no_truncate_trg', 'journal_close_trg') LOOP
    EXECUTE format('DROP TRIGGER %I ON %I', t.tgname, t.relname);
    n := n + 1;
  END LOOP;
  RETURN n;
END $$;

-- Digest of a base (SPEC §7, computed over the base rows themselves). The stand-in uses a plain
-- sha256 over the sorted rows; the kernel uses its LtHash. The shipper carries it through.
CREATE OR REPLACE FUNCTION journal_base_digest(ch text) RETURNS text LANGUAGE sql STABLE AS $$
  SELECT 'stand-in-sha256:' || encode(sha256(convert_to(coalesce(string_agg(tbl || ':' || data::text, E'\n' ORDER BY tbl, data::text), ''), 'UTF8')), 'hex')
  FROM journal_base_rows(ch) $$;
