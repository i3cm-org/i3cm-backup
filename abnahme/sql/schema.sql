-- Business tables of the stand-in, in the kernel's shape. Also the schema of the restore target.
-- ---------------------------------------------------------------- business tables (kernel shape)
CREATE SEQUENCE IF NOT EXISTS txn_seq;
CREATE TABLE IF NOT EXISTS tenant (id uuid PRIMARY KEY, name text UNIQUE NOT NULL, created_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS tenant_clock (tenant_id uuid PRIMARY KEY, seq bigint NOT NULL);
CREATE TABLE IF NOT EXISTS txn (tenant_id uuid NOT NULL, id bigint NOT NULL, seq bigint, at timestamptz NOT NULL DEFAULT now(), account uuid, PRIMARY KEY (tenant_id, id));
CREATE TABLE IF NOT EXISTS txn_audit (tenant_id uuid NOT NULL, txn bigint NOT NULL, seq int NOT NULL, action text NOT NULL, target text, PRIMARY KEY (tenant_id, txn, seq));
CREATE TABLE IF NOT EXISTS object (tenant_id uuid NOT NULL, id uuid NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), created_txn bigint NOT NULL, last_txn bigint, PRIMARY KEY (tenant_id, id));
CREATE TABLE IF NOT EXISTS object_state (tenant_id uuid NOT NULL, object_id uuid NOT NULL, room_id uuid NOT NULL, deleted_at timestamptz, valid_from bigint NOT NULL, valid_to bigint, PRIMARY KEY (tenant_id, object_id, valid_from));
CREATE TABLE IF NOT EXISTS t_tasks_task (tenant_id uuid NOT NULL, object_id uuid NOT NULL, valid_from bigint NOT NULL, valid_to bigint, deleted_at timestamptz, title text, done boolean, PRIMARY KEY (tenant_id, object_id, valid_from));
CREATE TABLE IF NOT EXISTS content (tenant_id uuid NOT NULL, object_id uuid NOT NULL, sha256 text NOT NULL, media_type text NOT NULL, size bigint NOT NULL, valid_from bigint NOT NULL, valid_to bigint, PRIMARY KEY (tenant_id, object_id, valid_from));
CREATE TABLE IF NOT EXISTS text_part (tenant_id uuid NOT NULL, object_id uuid NOT NULL, text_type text NOT NULL, content text NOT NULL, valid_from bigint NOT NULL, valid_to bigint, PRIMARY KEY (tenant_id, object_id, text_type, valid_from));
CREATE TABLE IF NOT EXISTS r_tasks_task_related (tenant_id uuid NOT NULL, id uuid NOT NULL, a_id uuid NOT NULL, b_id uuid NOT NULL, rank int, valid_from bigint NOT NULL, valid_to bigint, seq bigserial, PRIMARY KEY (tenant_id, id, valid_from));
CREATE TABLE IF NOT EXISTS profile (tenant_id uuid NOT NULL, name text NOT NULL, guardian boolean NOT NULL, PRIMARY KEY (tenant_id, name));
CREATE TABLE IF NOT EXISTS profile_right (tenant_id uuid NOT NULL, profile text NOT NULL, idx int NOT NULL, sign text NOT NULL, arts text[] NOT NULL, cond text, PRIMARY KEY (tenant_id, profile, idx));
CREATE TABLE IF NOT EXISTS token (hash text PRIMARY KEY, id uuid NOT NULL, tenant_id uuid NOT NULL, account uuid NOT NULL, label text, expires_at timestamptz, created_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS purge_log (id bigserial PRIMARY KEY, at timestamptz NOT NULL DEFAULT now(), tenant_id uuid NOT NULL, kind text NOT NULL, target text NOT NULL, summary jsonb NOT NULL);
-- exempt (SPEC §2.1): content-addressed store, caches
CREATE TABLE IF NOT EXISTS blob (sha256 text PRIMARY KEY, data bytea NOT NULL);
CREATE TABLE IF NOT EXISTS idempotency (tenant_id uuid NOT NULL, key text NOT NULL, answer jsonb, PRIMARY KEY (tenant_id, key));

