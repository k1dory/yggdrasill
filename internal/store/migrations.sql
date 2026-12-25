-- The schema, in ordered steps. Each step runs once, in its own transaction, and is recorded
-- in schema_migrations; a database already at the latest step runs nothing at startup (the
-- ALTER TABLE ... IF NOT EXISTS of a step take ACCESS EXCLUSIVE even when they change nothing).
--
-- Steps 1-7 are the schema as it stood when the version table came in. They stay idempotent:
-- a database migrated before then has no schema_migrations row yet and runs them all again.
-- A change is a new step appended at the end, never an edit of an applied one.

-- step 1: sandboxes, runs, events, instances, idempotency
CREATE TABLE IF NOT EXISTS sandboxes (
    id              text PRIMARY KEY,
    name            text NOT NULL,
    slug            text NOT NULL,
    owner           text NOT NULL,
    tenant          text NOT NULL,
    repo            text NOT NULL DEFAULT '',
    idle_timeout    integer NOT NULL DEFAULT 3600,
    wake_on_preview boolean NOT NULL DEFAULT true,
    status          text NOT NULL,
    ip              text NOT NULL DEFAULT '',
    instance        integer NOT NULL DEFAULT 0,
    pod_name        text NOT NULL DEFAULT '',
    last_activity   timestamptz NOT NULL,
    created_at      timestamptz NOT NULL,
    expires_at      timestamptz,
    preview_port    integer,
    preview_access  text,
    preview_host    text,
    error           text NOT NULL DEFAULT ''
);
ALTER TABLE sandboxes ADD COLUMN IF NOT EXISTS expires_at timestamptz;
CREATE INDEX IF NOT EXISTS sandboxes_tenant ON sandboxes (tenant, created_at, id);
CREATE UNIQUE INDEX IF NOT EXISTS sandboxes_preview_host ON sandboxes (preview_host) WHERE preview_host IS NOT NULL;

-- Runs and events are the accounting record: no foreign key to sandboxes, so deleting a
-- sandbox does not erase what it cost. tenant/slug are copied in for that reason.
CREATE TABLE IF NOT EXISTS runs (
    id                 text PRIMARY KEY,
    sandbox_id         text NOT NULL,
    tenant             text NOT NULL DEFAULT '',
    slug               text NOT NULL DEFAULT '',
    task               text NOT NULL,
    status             text NOT NULL,
    exit_code          integer NOT NULL DEFAULT 0,
    created_at         timestamptz NOT NULL,
    started_at         timestamptz,
    finished_at        timestamptz,
    model              text NOT NULL DEFAULT '',
    input_tokens       bigint NOT NULL DEFAULT 0,
    output_tokens      bigint NOT NULL DEFAULT 0,
    cache_read_tokens  bigint NOT NULL DEFAULT 0,
    cache_write_tokens bigint NOT NULL DEFAULT 0,
    cost_usd           double precision NOT NULL DEFAULT 0,
    turns              integer NOT NULL DEFAULT 0
);
ALTER TABLE runs DROP CONSTRAINT IF EXISTS runs_sandbox_id_fkey;
ALTER TABLE runs
    ADD COLUMN IF NOT EXISTS tenant text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS slug text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS model text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS input_tokens bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS output_tokens bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS cache_read_tokens bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS cache_write_tokens bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS cost_usd double precision NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS turns integer NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS runs_sandbox ON runs (sandbox_id, created_at);
CREATE INDEX IF NOT EXISTS runs_tenant ON runs (tenant, created_at);
CREATE INDEX IF NOT EXISTS runs_slug ON runs (slug, created_at);

CREATE TABLE IF NOT EXISTS events (
    id          bigserial PRIMARY KEY,
    sandbox_id  text NOT NULL,
    tenant      text NOT NULL DEFAULT '',
    slug        text NOT NULL DEFAULT '',
    run_id      text NOT NULL DEFAULT '',
    type        text NOT NULL,
    data        text NOT NULL DEFAULT '',
    at          timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE events
    ADD COLUMN IF NOT EXISTS tenant text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS slug text NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS events_sandbox ON events (sandbox_id, id);
CREATE INDEX IF NOT EXISTS events_sandbox_type ON events (sandbox_id, type, id);
CREATE INDEX IF NOT EXISTS events_tenant ON events (tenant, id);
CREATE INDEX IF NOT EXISTS events_type_at ON events (type, at);

-- Instance numbers come from a sequence: allocation is atomic and numbers are never reused.
CREATE SEQUENCE IF NOT EXISTS instance_seq;

CREATE TABLE IF NOT EXISTS instances (
    n           integer PRIMARY KEY,
    sandbox_id  text NOT NULL,
    slug        text NOT NULL,
    tenant      text NOT NULL,
    pod_name    text NOT NULL,
    serial      text NOT NULL UNIQUE,
    issued_at   timestamptz NOT NULL,
    not_after   timestamptz NOT NULL,
    retired_at  timestamptz
);
CREATE INDEX IF NOT EXISTS instances_sandbox ON instances (sandbox_id);

-- Idempotency-Key reservations and stored responses (24h). status 0 = request in progress.
CREATE TABLE IF NOT EXISTS idempotency (
    key        text PRIMARY KEY,
    body_hash  text NOT NULL DEFAULT '',
    status     integer NOT NULL,
    body       bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE idempotency ADD COLUMN IF NOT EXISTS body_hash text NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS idempotency_created ON idempotency (created_at);

-- step 2: agent versions, conversation mode, blobs, admin grant
-- Agent versioning and optimistic locking (see model.Sandbox).
ALTER TABLE sandboxes
    ADD COLUMN IF NOT EXISTS agent_version text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS desired_version text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS env_version text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS revision bigint NOT NULL DEFAULT 1;
CREATE INDEX IF NOT EXISTS sandboxes_instance ON sandboxes (instance);
ALTER TABLE runs
    ADD COLUMN IF NOT EXISTS agent_version text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS resume_of text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS session text NOT NULL DEFAULT '';
-- Conversation continuity: how a run relates to the one it continues (resume | message).
ALTER TABLE runs ADD COLUMN IF NOT EXISTS mode text NOT NULL DEFAULT '';

-- Shared blobs: the agent CA (certificate + key) when replicas must sign with one key.
CREATE TABLE IF NOT EXISTS blobs (
    name       text PRIMARY KEY,
    data       bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE sandboxes ADD COLUMN IF NOT EXISTS admin_grant boolean NOT NULL DEFAULT false;

-- step 3: catalogue
-- Catalogue: AgentDefinition / EnvironmentProfile revisions (append-only, latest = current).
CREATE TABLE IF NOT EXISTS catalog_items (
    kind        text NOT NULL,
    tenant      text NOT NULL DEFAULT '',
    name        text NOT NULL,
    revision    integer NOT NULL,
    description text NOT NULL DEFAULT '',
    spec        jsonb NOT NULL,
    created_by  text NOT NULL DEFAULT '',
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (kind, tenant, name, revision)
);
-- Deletion keeps history: revisions are marked, never removed, and numbers are never reused.
ALTER TABLE catalog_items ADD COLUMN IF NOT EXISTS deleted_at timestamptz;
-- Provenance of a revision: the apply that wrote it and the Git commit its bundle came from
-- (model.Source as JSON); NULL for a revision written directly through the resource API.
ALTER TABLE catalog_items ADD COLUMN IF NOT EXISTS source jsonb;
ALTER TABLE sandboxes
    ADD COLUMN IF NOT EXISTS agent_ref text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS agent_revision integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS environment_ref text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS environment_revision integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS launch jsonb,
    ADD COLUMN IF NOT EXISTS connections jsonb;
ALTER TABLE runs
    ADD COLUMN IF NOT EXISTS agent_ref text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS agent_revision integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS environment_ref text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS environment_revision integer NOT NULL DEFAULT 0;

-- step 4: applies, API keys, token uses
-- Applies: one application of a bundle, continued by key, a step written with its item in
-- one transaction (see store.Applies).
CREATE TABLE IF NOT EXISTS applies (
    id         text PRIMARY KEY,
    key        text NOT NULL,
    tenant     text NOT NULL DEFAULT '',
    status     text NOT NULL,
    doc        jsonb NOT NULL,
    version    bigint NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (tenant, key)
);

-- Tenant API keys: created, rotated and revoked through the API; only the secret's hash is kept.
CREATE TABLE IF NOT EXISTS api_keys (
    id           text PRIMARY KEY,
    tenant       text NOT NULL,
    name         text NOT NULL DEFAULT '',
    hash         text NOT NULL,
    created_by   text NOT NULL DEFAULT '',
    created_at   timestamptz NOT NULL DEFAULT now(),
    expires_at   timestamptz,
    revoked_at   timestamptz,
    rotated_to   text NOT NULL DEFAULT '',
    last_used_at timestamptz
);
CREATE INDEX IF NOT EXISTS api_keys_tenant ON api_keys (tenant, created_at DESC);
-- trust names the CITrust that issued a key to a CI job (short-lived; pruned once long expired).
ALTER TABLE api_keys ADD COLUMN IF NOT EXISTS trust text NOT NULL DEFAULT '';
-- The key's expiry before its first rotation shortened it to the grace period ('infinity':
-- none; NULL: never rotated, or rotated before this was kept): an omitted-TTL retry of the
-- rotation gives the new key this lifetime, not the earlier successor's.
ALTER TABLE api_keys ADD COLUMN IF NOT EXISTS original_expires_at timestamptz;
-- Tokens used once (a CI provider's ID token exchanged for a key), until they expire anyway.
CREATE TABLE IF NOT EXISTS token_uses (
    id         text PRIMARY KEY,
    expires_at timestamptz NOT NULL
);
-- key_id: the key the token was exchanged for, written in the same transaction as the key.
ALTER TABLE token_uses ADD COLUMN IF NOT EXISTS key_id text NOT NULL DEFAULT '';

-- step 5: credentials, OAuth sign-ins
-- Tenant-brought credentials (BYOK): ciphertext only; the server key never touches the database.
CREATE TABLE IF NOT EXISTS credentials (
    tenant      text NOT NULL DEFAULT '',
    name        text NOT NULL,
    version     integer NOT NULL DEFAULT 1,
    fingerprint text NOT NULL DEFAULT '',
    ciphertext  bytea NOT NULL,
    created_by  text NOT NULL DEFAULT '',
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant, name)
);

-- Tenant sign-ins sandboxd keeps fresh (OAuth device flow): metadata in the clear, the device
-- code or the tokens as ciphertext. lease_owner/lease_until serialize the replicas: one at a
-- time polls or refreshes a row (a refresh token may be single-use). generation is bumped by
-- every new sign-in, so a replica still working on the old one cannot save over it.
CREATE TABLE IF NOT EXISTS oauth_credentials (
    tenant           text NOT NULL DEFAULT '',
    name             text NOT NULL,
    provider         text NOT NULL,
    status           text NOT NULL,
    generation       integer NOT NULL DEFAULT 1,
    verification_url text NOT NULL DEFAULT '',
    user_code        text NOT NULL DEFAULT '',
    login_expires_at timestamptz,
    account_id       text NOT NULL DEFAULT '',
    expires_at       timestamptz,
    refreshed_at     timestamptz,
    next_at          timestamptz NOT NULL,
    error            text NOT NULL DEFAULT '',
    ciphertext       bytea NOT NULL,
    created_by       text NOT NULL DEFAULT '',
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    lease_owner      text NOT NULL DEFAULT '',
    lease_until      timestamptz,
    PRIMARY KEY (tenant, name)
);
CREATE INDEX IF NOT EXISTS oauth_credentials_due ON oauth_credentials (next_at) WHERE status <> 'failed';

-- step 6: git syncs
-- Git repositories: the last check and the last sync of each GitRepository (model.GitSync);
-- the applies and the revisions carry the history.
CREATE TABLE IF NOT EXISTS git_syncs (
    tenant     text NOT NULL DEFAULT '',
    name       text NOT NULL,
    doc        jsonb NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant, name)
);

-- step 7: git webhook jobs
-- Webhook jobs (model.GitJob): an accepted delivery survives the replica that accepted it; one
-- job per delivery; claimed under a lease by one replica at a time (store.GitJobs).
CREATE TABLE IF NOT EXISTS git_jobs (
    id          text PRIMARY KEY,
    tenant      text NOT NULL DEFAULT '',
    name        text NOT NULL,
    action      text NOT NULL,
    delivery    text NOT NULL,
    payload     bytea NOT NULL,
    status      text NOT NULL,
    attempts    integer NOT NULL DEFAULT 0,
    owner       text NOT NULL DEFAULT '',
    lease_until timestamptz,
    outcome     text NOT NULL DEFAULT '',
    error       text NOT NULL DEFAULT '',
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    UNIQUE (tenant, name, delivery)
);
CREATE INDEX IF NOT EXISTS git_jobs_waiting ON git_jobs (status, lease_until, created_at);
-- run counts a job's executions for good (attempts starts over when a redelivery requeues
-- the job): the identity an execution's writes are fenced by.
ALTER TABLE git_jobs ADD COLUMN IF NOT EXISTS run integer NOT NULL DEFAULT 0;

-- step 8: preview access generation
-- Bumped when a preview is closed or its access level changes; preview sign-ins carry the
-- generation they were issued under, and older ones are refused.
ALTER TABLE sandboxes ADD COLUMN IF NOT EXISTS preview_gen bigint NOT NULL DEFAULT 0;

-- step 9: run delivery
-- attempt counts the times a run was handed to a runner; claimed_by/claim_acked let a claim
-- whose response was lost be handed to the same instance again (and to no other).
ALTER TABLE runs
    ADD COLUMN IF NOT EXISTS attempt integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS claimed_by text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS claim_acked boolean NOT NULL DEFAULT false;
-- The progress of each X-Batch-Id of a run's output: how many of its lines are stored, the
-- running hash of those lines and whether they were the whole body, written in the
-- transaction that stores them.
CREATE TABLE IF NOT EXISTS run_output_batches (
    run_id     text NOT NULL,
    batch_id   text NOT NULL,
    lines      integer NOT NULL,
    hash       text NOT NULL,
    complete   boolean NOT NULL DEFAULT true,
    touched_at timestamptz NOT NULL DEFAULT now(), -- the last call under the id: retention counts from it
    PRIMARY KEY (run_id, batch_id)
);
CREATE INDEX IF NOT EXISTS run_output_batches_touched ON run_output_batches (touched_at);

-- step 10: event ids in commit order
-- Readers page events by id, so an id must not become visible before a smaller one: a writer
-- holding id N uncommitted while another commits N+1 makes a listener move past N for good.
-- The id is drawn here, under a transaction-scoped lock held to the commit, so the next
-- writer's id is drawn only after this one is visible. In the database, not in the Go code:
-- during a rolling update the replicas of an older release keep sending a bare INSERT, and
-- they must take the same lock. The column default has already drawn a value when a BEFORE
-- trigger runs, outside the lock; it is replaced (the gap it leaves is harmless).
CREATE OR REPLACE FUNCTION events_ordered_id() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(hashtext('agent-sandbox:events'));
    NEW.id := nextval(pg_get_serial_sequence('events', 'id'));
    RETURN NEW;
END
$$;
DROP TRIGGER IF EXISTS events_ordered_id ON events;
CREATE TRIGGER events_ordered_id BEFORE INSERT ON events FOR EACH ROW EXECUTE FUNCTION events_ordered_id();

-- step 11: idempotency reservation owners and seeds
-- token is the random owner of a reservation: finishing it (result or release) is conditional
-- on it, and a token never repeats, so a handler that lost its reservation can never finish a
-- later one. generation counts the attempts under the key. seed names what the keyed request
-- creates and is kept by every later attempt with the same body, so one finds what an earlier
-- one created. Rows of an older replica have no seed: an unfinished one is never run again
-- (the resource it may have made has a random name nothing can find). created and said record
-- what the seed's attempts did (the sandbox inserted, in the same transaction; a message's
-- delivery): they live exactly as long as the reservation, and a deleted sandbox is not made
-- again under its key.
ALTER TABLE idempotency
    ADD COLUMN IF NOT EXISTS generation integer NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS seed text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS token text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS created text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS said text NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS idempotency_seed ON idempotency (seed) WHERE seed <> '';

-- step 12: idempotency reservations outlive an older replica's cleanup
-- An older replica deletes every unfinished reservation older than two minutes on each
-- reservation it makes (it took one that old for abandoned). Under a seed that would drop the
-- record of what an attempt created and the seed itself: the retry would draw a new seed and
-- create a second sandbox or run. A seeded reservation is kept until its TTL (store
-- IdempotencyTTL, 24 hours) whatever deletes it; the row is skipped, not the statement failed,
-- so the rest of the older replica's cleanup (expired rows, its own legacy releases) goes on.
-- In the database, as step 10's events trigger: the older replicas' SQL cannot be changed.
CREATE OR REPLACE FUNCTION idempotency_keep_seeded() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.seed <> '' AND OLD.created_at >= now() - interval '24 hours' THEN
        RETURN NULL;
    END IF;
    RETURN OLD;
END
$$;
DROP TRIGGER IF EXISTS idempotency_keep_seeded ON idempotency;
CREATE TRIGGER idempotency_keep_seeded BEFORE DELETE ON idempotency FOR EACH ROW EXECUTE FUNCTION idempotency_keep_seeded();

-- step 13: unfinished runs by status
-- The metrics collector counts queued and running runs on every cache refresh of every replica.
-- Without an index that is a scan of the whole run history; the partial index holds only the
-- unfinished rows, so the count stays proportional to the live work. Its predicate matches the
-- query in StatusCounts.
CREATE INDEX IF NOT EXISTS runs_unfinished_status ON runs (status) WHERE status IN ('queued', 'running');

-- step 14: how far old events were deleted
-- With an event retention set (sandbox.event_retention) old events are deleted in batches. Per
-- sandbox and type: the highest id and the latest time deleted, written with the deletion, so a
-- reader whose cursor is below is told that events are gone. Empty while nothing is deleted.
CREATE TABLE IF NOT EXISTS events_pruned (
    sandbox_id text NOT NULL,
    type       text NOT NULL,
    tenant     text NOT NULL DEFAULT '',
    slug       text NOT NULL DEFAULT '',
    through_id bigint NOT NULL,
    through_at timestamptz NOT NULL,
    PRIMARY KEY (sandbox_id, type)
);

-- step 15: how far a run's input got
-- The last input event handed to the run's runner, and the last its harness took as the runner
-- reports it. When the pod goes away, the messages past the first go to the next run and those in
-- between are shown as unconfirmed. NULL: a run from before this step, or an older runner.
ALTER TABLE runs ADD COLUMN IF NOT EXISTS input_offered bigint;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS input_taken bigint;

-- step 16: the text an agent is writing now
-- One draft per run, overwritten several times a second while a message is written and shown to
-- clients that ask (messages/stream?partial=true). Unlogged: a crash may lose it, the finished
-- message is in events. No reference to runs: it would take a lock on the run's row.
CREATE UNLOGGED TABLE IF NOT EXISTS run_partials (
    run_id      text PRIMARY KEY,
    sandbox_id  text NOT NULL,
    message_key text NOT NULL,
    kind        text NOT NULL,
    text        text NOT NULL,
    done        boolean NOT NULL,
    updated_at  timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS run_partials_sandbox ON run_partials (sandbox_id);

-- step 17: a model per message
-- The model a run was asked to start on and the one an input event asks for ('': the profile's),
-- whether the run's runner can change the model between messages, and the run's usage by model
-- when it used more than one.
ALTER TABLE runs ADD COLUMN IF NOT EXISTS requested_model text NOT NULL DEFAULT '';
ALTER TABLE runs ADD COLUMN IF NOT EXISTS switches_model boolean NOT NULL DEFAULT false;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS usage_by_model jsonb;
ALTER TABLE events ADD COLUMN IF NOT EXISTS model text NOT NULL DEFAULT '';

-- step 18: several conversations in one sandbox
-- '' in runs and events is the main chat, which has no row here: nothing written before changes.
-- An event is of its run's chat. The trigger of step 10 fills it in, so the events of a run are in
-- its chat also when a replica of an older release writes them; the run is read before the lock.
CREATE TABLE IF NOT EXISTS chats (
    id         text PRIMARY KEY,
    sandbox_id text NOT NULL REFERENCES sandboxes (id) ON DELETE CASCADE,
    title      text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS chats_sandbox ON chats (sandbox_id, created_at);
ALTER TABLE runs ADD COLUMN IF NOT EXISTS chat_id text NOT NULL DEFAULT '';
ALTER TABLE events ADD COLUMN IF NOT EXISTS chat_id text NOT NULL DEFAULT '';
CREATE OR REPLACE FUNCTION events_ordered_id() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.run_id <> '' THEN
        NEW.chat_id := COALESCE((SELECT chat_id FROM runs WHERE id = NEW.run_id), '');
    END IF;
    PERFORM pg_advisory_xact_lock(hashtext('agent-sandbox:events'));
    NEW.id := nextval(pg_get_serial_sequence('events', 'id'));
    RETURN NEW;
END
$$;

-- step 19: deleting a conversation
-- erased_at: the text of the run (or the chat) was deleted. The run stays for accounting.
-- erasures: conversations whose events are still being deleted, up to through_id; chat_id '*' is a
-- whole sandbox: through_id 0 until the sandbox is gone, and the row stays when it is done.
-- The triggers hold for every writer, older replicas included: after the short transaction that
-- gives a conversation up (store EraseChat) nothing with text is stored for it. New runs and
-- drafts take the shared form of its lock, so each is before it or after it.
ALTER TABLE runs ADD COLUMN IF NOT EXISTS erased_at timestamptz;
ALTER TABLE chats ADD COLUMN IF NOT EXISTS erased_at timestamptz;
CREATE TABLE IF NOT EXISTS erasures (
    sandbox_id   text NOT NULL,
    chat_id      text NOT NULL,
    through_id   bigint NOT NULL DEFAULT 0,
    after_id     bigint NOT NULL DEFAULT 0,
    requested_at timestamptz NOT NULL DEFAULT now(),
    done_at      timestamptz,
    PRIMARY KEY (sandbox_id, chat_id)
);

CREATE OR REPLACE FUNCTION runs_of_live_chat() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock_shared(hashtextextended('agent-sandbox:erase:' || NEW.sandbox_id, 0));
    IF EXISTS (SELECT 1 FROM erasures WHERE sandbox_id = NEW.sandbox_id AND chat_id = '*' AND through_id > 0) THEN
        RAISE EXCEPTION 'the sandbox and its conversation were deleted' USING ERRCODE = 'ASE01';
    END IF;
    IF NEW.chat_id <> '' AND EXISTS (SELECT 1 FROM chats WHERE id = NEW.chat_id AND erased_at IS NOT NULL) THEN
        RAISE EXCEPTION 'the chat was deleted' USING ERRCODE = 'ASE01';
    END IF;
    IF NEW.resume_of <> '' AND EXISTS (SELECT 1 FROM runs WHERE id = NEW.resume_of AND erased_at IS NOT NULL) THEN
        IF NEW.mode = 'resume' THEN -- its task is the deleted one
            RAISE EXCEPTION 'the conversation to resume was deleted' USING ERRCODE = 'ASE01';
        END IF;
        NEW.resume_of := '';
        NEW.session := '';
    END IF;
    RETURN NEW;
END
$$;
DROP TRIGGER IF EXISTS runs_of_live_chat ON runs;
CREATE TRIGGER runs_of_live_chat BEFORE INSERT ON runs FOR EACH ROW EXECUTE FUNCTION runs_of_live_chat();

CREATE OR REPLACE FUNCTION runs_erased_stay_so() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.task := '';
    NEW.session := '';
    RETURN NEW;
END
$$;
DROP TRIGGER IF EXISTS runs_erased_stay_so ON runs;
CREATE TRIGGER runs_erased_stay_so BEFORE UPDATE OF task, session ON runs FOR EACH ROW
    WHEN (OLD.erased_at IS NOT NULL) EXECUTE FUNCTION runs_erased_stay_so();

CREATE OR REPLACE FUNCTION run_partials_of_live_run() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock_shared(hashtextextended('agent-sandbox:erase:' || NEW.sandbox_id, 0));
    IF EXISTS (SELECT 1 FROM runs WHERE id = NEW.run_id AND erased_at IS NOT NULL) THEN
        RETURN NULL;
    END IF;
    RETURN NEW;
END
$$;
DROP TRIGGER IF EXISTS run_partials_of_live_run ON run_partials;
CREATE TRIGGER run_partials_of_live_run BEFORE INSERT ON run_partials FOR EACH ROW EXECUTE FUNCTION run_partials_of_live_run();

-- As in step 18, and an event of an erased run keeps no text. The run is read under the lock: an
-- erasure holds it to its commit, so an event is either before the erasure's own or sees it.
CREATE OR REPLACE FUNCTION events_ordered_id() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    run record;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtext('agent-sandbox:events'));
    IF NEW.run_id <> '' THEN
        SELECT chat_id, erased_at INTO run FROM runs WHERE id = NEW.run_id;
        NEW.chat_id := COALESCE(run.chat_id, '');
        IF run.erased_at IS NOT NULL THEN
            NEW.data := CASE WHEN NEW.type LIKE 'egress.%' THEN '{}' ELSE '' END;
        END IF;
    END IF;
    NEW.id := nextval(pg_get_serial_sequence('events', 'id'));
    RETURN NEW;
END
$$;

-- step 20: services
-- Commands kept running in a sandbox. revision is new with every change, also of a service deleted
-- and declared again; instance and what follows it are the runner's last report about it (0: none).
-- services_runner is the last pod instance whose runner asked for the sandbox's services.
CREATE SEQUENCE IF NOT EXISTS service_revisions;
CREATE TABLE IF NOT EXISTS services (
    sandbox_id text NOT NULL REFERENCES sandboxes (id) ON DELETE CASCADE,
    name       text NOT NULL,
    command    text NOT NULL,
    workdir    text NOT NULL,
    port       integer NOT NULL,
    revision   bigint NOT NULL,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    instance   integer NOT NULL DEFAULT 0,
    state      text NOT NULL DEFAULT '',
    error      text NOT NULL DEFAULT '',
    restarts   integer NOT NULL DEFAULT 0,
    log        text NOT NULL DEFAULT '',
    PRIMARY KEY (sandbox_id, name),
    UNIQUE (sandbox_id, port)
);
ALTER TABLE sandboxes ADD COLUMN IF NOT EXISTS services_runner integer NOT NULL DEFAULT 0;

-- step 21: what deleted conversations left on the volume
-- The agent's sessions and the attachments the pod's runner is to erase. A run gives its session up
-- here when it is erased, and when it names one after that.
CREATE TABLE IF NOT EXISTS agent_erasures (
    id         bigserial PRIMARY KEY,
    sandbox_id text NOT NULL REFERENCES sandboxes (id) ON DELETE CASCADE,
    kind       text NOT NULL,
    name       text NOT NULL,
    UNIQUE (sandbox_id, kind, name)
);

CREATE OR REPLACE FUNCTION runs_session_to_erase() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO agent_erasures (sandbox_id, kind, name)
        SELECT id, 'session', OLD.session FROM sandboxes WHERE id = OLD.sandbox_id FOR KEY SHARE
        ON CONFLICT DO NOTHING;
    RETURN NEW;
END
$$;
DROP TRIGGER IF EXISTS runs_session_to_erase ON runs;
CREATE TRIGGER runs_session_to_erase BEFORE UPDATE OF erased_at ON runs FOR EACH ROW
    WHEN (OLD.erased_at IS NULL AND NEW.erased_at IS NOT NULL AND OLD.session <> '') EXECUTE FUNCTION runs_session_to_erase();

CREATE OR REPLACE FUNCTION runs_erased_stay_so() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.session <> '' THEN
        INSERT INTO agent_erasures (sandbox_id, kind, name)
            SELECT id, 'session', NEW.session FROM sandboxes WHERE id = NEW.sandbox_id FOR KEY SHARE
            ON CONFLICT DO NOTHING;
    END IF;
    NEW.task := '';
    NEW.session := '';
    RETURN NEW;
END
$$;

-- step 22: instructions and permissions of one message
-- settings: what the run's messages add to its profile (model.TurnSettings). takes_settings: the
-- runner it was handed to follows them. A replica of an older release sets neither, and must not
-- hand such a run out as if it had none.
ALTER TABLE runs ADD COLUMN IF NOT EXISTS settings jsonb;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS takes_settings boolean NOT NULL DEFAULT false;

CREATE OR REPLACE FUNCTION runs_settings_followed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'run % has settings this release does not know', NEW.id;
END
$$;
DROP TRIGGER IF EXISTS runs_settings_followed ON runs;
CREATE TRIGGER runs_settings_followed BEFORE UPDATE OF status ON runs FOR EACH ROW
    WHEN (OLD.status = 'queued' AND NEW.status = 'running' AND NEW.settings IS NOT NULL AND NOT NEW.takes_settings)
    EXECUTE FUNCTION runs_settings_followed();

CREATE OR REPLACE FUNCTION runs_settings_erased() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.settings := NULL;
    RETURN NEW;
END
$$;
DROP TRIGGER IF EXISTS runs_settings_erased ON runs;
CREATE TRIGGER runs_settings_erased BEFORE INSERT OR UPDATE ON runs FOR EACH ROW
    WHEN (NEW.erased_at IS NOT NULL AND NEW.settings IS NOT NULL) EXECUTE FUNCTION runs_settings_erased();

-- step 23: messages of a person
-- One row for each message of POST /messages: where it is and what became of it. event_id: the input
-- event it is to run_id (0: it is in the run's task). turn_id: the event of the turn that shows it.
-- The runs' trigger moves the state, so a replica of an older release moves it too.
CREATE TABLE IF NOT EXISTS messages (
    id         text PRIMARY KEY,
    sandbox_id text NOT NULL,
    chat_id    text NOT NULL DEFAULT '',
    run_id     text NOT NULL,
    event_id   bigint NOT NULL DEFAULT 0,
    turn_id    bigint NOT NULL DEFAULT 0,
    state      text NOT NULL DEFAULT 'waiting',
    text       text NOT NULL DEFAULT '',
    client     jsonb,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS messages_run ON messages (run_id, event_id);
CREATE INDEX IF NOT EXISTS messages_turn ON messages (sandbox_id, turn_id);
CREATE INDEX IF NOT EXISTS messages_waiting ON messages (sandbox_id, chat_id) WHERE state IN ('waiting', 'recalled');
-- recalls_input: the runner it was handed to gives back a message its agent has not got.
ALTER TABLE runs ADD COLUMN IF NOT EXISTS recalls_input boolean NOT NULL DEFAULT false;

CREATE OR REPLACE FUNCTION runs_move_messages() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.erased_at IS NOT NULL THEN
        DELETE FROM messages WHERE run_id = NEW.id;
        RETURN NULL;
    END IF;
    IF OLD.status = 'queued' AND NEW.status = 'running' THEN
        UPDATE messages SET state = 'taken', text = '' WHERE run_id = NEW.id AND event_id = 0 AND state = 'waiting';
    END IF;
    IF NEW.input_taken IS DISTINCT FROM OLD.input_taken THEN
        UPDATE messages SET state = 'taken' WHERE run_id = NEW.id AND event_id > 0 AND event_id <= NEW.input_taken AND state = 'waiting';
    END IF;
    RETURN NULL;
END
$$;
DROP TRIGGER IF EXISTS runs_move_messages ON runs;
CREATE TRIGGER runs_move_messages AFTER UPDATE OF status, input_taken, erased_at ON runs FOR EACH ROW
    WHEN (OLD.status IS DISTINCT FROM NEW.status OR OLD.input_taken IS DISTINCT FROM NEW.input_taken OR OLD.erased_at IS DISTINCT FROM NEW.erased_at)
    EXECUTE FUNCTION runs_move_messages();

-- step 24: the list of chats
-- One row for each chat a person can see, '' being the main one of its sandbox, kept by triggers so
-- that a replica of an older release keeps it too. They run at commit (DEFERRED): the row is the last
-- thing a transaction locks, whatever order it wrote runs, sandboxes and events in.
CREATE TABLE IF NOT EXISTS chat_activity (
    sandbox_id    text NOT NULL REFERENCES sandboxes (id) ON DELETE CASCADE,
    chat_id       text NOT NULL,
    tenant        text NOT NULL,
    owner         text NOT NULL,
    last_activity timestamptz NOT NULL,
    last_run      text NOT NULL DEFAULT '',
    last_run_at   timestamptz NOT NULL DEFAULT '-infinity',
    PRIMARY KEY (sandbox_id, chat_id)
);
CREATE INDEX IF NOT EXISTS chat_activity_latest ON chat_activity (last_activity, sandbox_id, chat_id);
CREATE INDEX IF NOT EXISTS chat_activity_tenant ON chat_activity (tenant, last_activity, sandbox_id, chat_id);
CREATE INDEX IF NOT EXISTS chat_activity_owner ON chat_activity (owner, last_activity, sandbox_id, chat_id);
CREATE INDEX IF NOT EXISTS runs_unfinished_chat ON runs (sandbox_id, chat_id) WHERE status IN ('queued', 'running');
-- The lines of a run in which its agent asks a person something, or has the answer.
CREATE INDEX IF NOT EXISTS events_requests ON events (run_id, id) WHERE type = 'run.output' AND data LIKE '{"type":"acp.request%';

CREATE OR REPLACE FUNCTION chat_activity_of_sandbox() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO chat_activity (sandbox_id, chat_id, tenant, owner, last_activity)
            SELECT id, '', tenant, owner, created_at FROM sandboxes WHERE id = NEW.id ON CONFLICT DO NOTHING;
    ELSE
        UPDATE chat_activity a SET tenant = s.tenant, owner = s.owner FROM sandboxes s WHERE s.id = NEW.id AND a.sandbox_id = s.id;
    END IF;
    RETURN NULL;
END
$$;
DROP TRIGGER IF EXISTS chat_activity_new_sandbox ON sandboxes;
CREATE CONSTRAINT TRIGGER chat_activity_new_sandbox AFTER INSERT ON sandboxes DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION chat_activity_of_sandbox();
DROP TRIGGER IF EXISTS chat_activity_sandbox_moved ON sandboxes;
CREATE CONSTRAINT TRIGGER chat_activity_sandbox_moved AFTER UPDATE OF tenant, owner ON sandboxes DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW WHEN (OLD.tenant <> NEW.tenant OR OLD.owner <> NEW.owner) EXECUTE FUNCTION chat_activity_of_sandbox();

CREATE OR REPLACE FUNCTION chat_activity_of_chat() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.erased_at IS NOT NULL THEN
        DELETE FROM chat_activity WHERE sandbox_id = NEW.sandbox_id AND chat_id = NEW.id;
    ELSE
        INSERT INTO chat_activity (sandbox_id, chat_id, tenant, owner, last_activity)
            SELECT id, NEW.id, tenant, owner, NEW.created_at FROM sandboxes WHERE id = NEW.sandbox_id ON CONFLICT DO NOTHING;
    END IF;
    RETURN NULL;
END
$$;
DROP TRIGGER IF EXISTS chat_activity_of_chat ON chats;
CREATE CONSTRAINT TRIGGER chat_activity_of_chat AFTER INSERT OR UPDATE OF erased_at ON chats DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION chat_activity_of_chat();

CREATE OR REPLACE FUNCTION chat_activity_of_run() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    newer boolean;
BEGIN
    SELECT (last_run_at, last_run) < (NEW.created_at, NEW.id) INTO newer FROM chat_activity
        WHERE sandbox_id = NEW.sandbox_id AND chat_id = NEW.chat_id FOR UPDATE;
    UPDATE chat_activity SET
        last_activity = GREATEST(last_activity, NEW.created_at, NEW.started_at, NEW.finished_at),
        last_run = CASE WHEN newer THEN NEW.id ELSE last_run END,
        last_run_at = CASE WHEN newer THEN NEW.created_at ELSE last_run_at END
        WHERE sandbox_id = NEW.sandbox_id AND chat_id = NEW.chat_id;
    RETURN NULL;
END
$$;
DROP TRIGGER IF EXISTS chat_activity_new_run ON runs;
CREATE CONSTRAINT TRIGGER chat_activity_new_run AFTER INSERT ON runs DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION chat_activity_of_run();
DROP TRIGGER IF EXISTS chat_activity_run_moved ON runs;
CREATE CONSTRAINT TRIGGER chat_activity_run_moved AFTER UPDATE OF status ON runs DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW WHEN (OLD.status <> NEW.status) EXECUTE FUNCTION chat_activity_of_run();

CREATE OR REPLACE FUNCTION chat_activity_of_input() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE chat_activity SET last_activity = NEW.at WHERE sandbox_id = NEW.sandbox_id AND chat_id = NEW.chat_id AND last_activity < NEW.at;
    RETURN NULL;
END
$$;
DROP TRIGGER IF EXISTS chat_activity_of_input ON events;
CREATE CONSTRAINT TRIGGER chat_activity_of_input AFTER INSERT ON events DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW WHEN (NEW.type = 'input') EXECUTE FUNCTION chat_activity_of_input();

INSERT INTO chat_activity (sandbox_id, chat_id, tenant, owner, last_activity, last_run, last_run_at)
    SELECT c.sandbox_id, c.chat_id, c.tenant, c.owner, GREATEST(c.created_at, r.active), COALESCE(r.last_run, ''), COALESCE(r.last_run_at, '-infinity')
    FROM (SELECT id AS sandbox_id, '' AS chat_id, tenant, owner, created_at FROM sandboxes
          UNION ALL
          SELECT s.id, c.id, s.tenant, s.owner, c.created_at FROM chats c JOIN sandboxes s ON s.id = c.sandbox_id WHERE c.erased_at IS NULL) c
    LEFT JOIN (SELECT sandbox_id, chat_id, max(GREATEST(created_at, started_at, finished_at)) AS active, max(created_at) AS last_run_at,
                      (array_agg(id ORDER BY created_at DESC, id DESC))[1] AS last_run
               FROM runs GROUP BY sandbox_id, chat_id) r USING (sandbox_id, chat_id)
    ON CONFLICT DO NOTHING;

-- step 25: services no preview shows
ALTER TABLE services ADD COLUMN IF NOT EXISTS private boolean NOT NULL DEFAULT false;

-- Triggers, not code: a replica of an older release does not know the column and would open a preview
-- on the port. The sandbox's row, which both sides lock, puts one change before the other.
CREATE OR REPLACE FUNCTION preview_of_no_private_service() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM services WHERE sandbox_id = NEW.id AND port = NEW.preview_port AND private) THEN
        RAISE EXCEPTION 'port % is of a private service', NEW.preview_port USING ERRCODE = 'ASP01';
    END IF;
    RETURN NEW;
END
$$;
DROP TRIGGER IF EXISTS preview_of_no_private_service ON sandboxes;
CREATE TRIGGER preview_of_no_private_service BEFORE UPDATE OF preview_port ON sandboxes
    FOR EACH ROW WHEN (NEW.preview_port IS NOT NULL) EXECUTE FUNCTION preview_of_no_private_service();

CREATE OR REPLACE FUNCTION private_service_has_no_preview() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    preview integer;
BEGIN
    SELECT preview_port INTO preview FROM sandboxes WHERE id = NEW.sandbox_id FOR NO KEY UPDATE;
    IF preview = NEW.port THEN
        RAISE EXCEPTION 'the preview shows port %', NEW.port USING ERRCODE = 'ASP01';
    END IF;
    RETURN NEW;
END
$$;
DROP TRIGGER IF EXISTS private_service_has_no_preview ON services;
CREATE TRIGGER private_service_has_no_preview BEFORE INSERT OR UPDATE OF port, private ON services
    FOR EACH ROW WHEN (NEW.private) EXECUTE FUNCTION private_service_has_no_preview();

-- every start: repairs of rows a replica of an older release may still write
-- No DDL here: these run on every start, after the steps, because during a rolling update an
-- older replica keeps writing the old form after the step that introduced the new one ran.

-- Records written before the record had two halves kept check and sync fields at the root.
-- Each half missing in the new form is built from those fields (a half already written in the
-- new form wins), then the root fields go. Idempotent: a converted record has no root field.
UPDATE git_syncs SET doc =
    (doc - 'tenant' - 'name' - 'head' - 'checked_at' - 'check_error' - 'commit' - 'bundles' - 'status' - 'error' - 'synced_at' - 'updated_at')
    || CASE WHEN doc ? 'check' OR NOT (doc ? 'checked_at') THEN '{}'::jsonb
            ELSE jsonb_build_object('check', jsonb_strip_nulls(jsonb_build_object('head', doc->'head', 'at', doc->'checked_at', 'error', doc->'check_error'))) END
    || CASE WHEN doc ? 'sync' OR NOT (doc ? 'synced_at') THEN '{}'::jsonb
            ELSE jsonb_build_object('sync', jsonb_strip_nulls(jsonb_build_object('commit', doc->'commit', 'bundles', doc->'bundles', 'status', doc->'status', 'error', doc->'error', 'at', doc->'synced_at'))) END
WHERE doc ?| array['checked_at', 'synced_at', 'head', 'commit', 'status', 'bundles', 'check_error', 'tenant', 'name', 'updated_at'];

-- Rows from before git_jobs.run (or written by a replica that does not know it) carry their
-- attempts as the executions so far.
UPDATE git_jobs SET run = attempts WHERE run = 0 AND attempts > 0;
