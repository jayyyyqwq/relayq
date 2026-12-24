-- relayq schema. The rules about what a job may be and how it may change
-- live here, so no worker, script or future version of the Go code can break them.

CREATE TABLE relayq_jobs (
    id               bigserial   PRIMARY KEY,
    queue            text        NOT NULL DEFAULT 'default',
    kind             text        NOT NULL,
    payload          jsonb       NOT NULL DEFAULT '{}'::jsonb,
    state            text        NOT NULL DEFAULT 'queued',
    priority         integer     NOT NULL DEFAULT 0,
    -- How many times the job has been leased. Incremented once per lease.
    attempt          integer     NOT NULL DEFAULT 0,
    max_attempts     integer     NOT NULL DEFAULT 5,
    -- Not eligible to run before this moment (delays and retry backoff).
    run_at           timestamptz NOT NULL DEFAULT now(),
    -- A random token per lease. Whoever holds it may finish the job; a worker
    -- whose lease expired and was reclaimed holds a stale one and is refused.
    lease_token      uuid,
    lease_expires_at timestamptz,
    locked_by        text,
    last_error       text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    finished_at      timestamptz,

    CONSTRAINT state_valid CHECK (state IN ('queued', 'running', 'succeeded', 'dead')),
    CONSTRAINT attempts_in_range CHECK (max_attempts >= 1 AND attempt >= 0 AND attempt <= max_attempts),
    -- A job holds a lease exactly while it is running, and a lease is all three fields or none.
    CONSTRAINT lease_iff_running CHECK (
        (state = 'running') = (lease_token IS NOT NULL AND lease_expires_at IS NOT NULL AND locked_by IS NOT NULL)),
    CONSTRAINT lease_all_or_none CHECK (
        (lease_token IS NULL) = (lease_expires_at IS NULL) AND (lease_token IS NULL) = (locked_by IS NULL)),
    -- Finished exactly when terminal.
    CONSTRAINT finished_iff_terminal CHECK ((state IN ('succeeded', 'dead')) = (finished_at IS NOT NULL))
);

-- Finding the next ready job must not scan finished work.
CREATE INDEX relayq_jobs_ready_idx ON relayq_jobs (queue, priority DESC, run_at, id) WHERE state = 'queued';
-- Finding expired leases to reclaim.
CREATE INDEX relayq_jobs_lease_idx ON relayq_jobs (lease_expires_at) WHERE state = 'running';

-- Allowed state changes:
--   queued    -> queued     (reschedule), running (a lease)
--   running   -> running    (heartbeat, same lease), queued (retry), succeeded, dead
--   dead      -> queued     (manual retry, attempts reset)
-- A succeeded job never changes again.
CREATE FUNCTION relayq_check_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.state = 'succeeded' THEN
        RAISE EXCEPTION 'job % already succeeded and cannot change', OLD.id USING ERRCODE = 'RQ001';
    END IF;

    IF NOT (
        (OLD.state = 'queued'  AND NEW.state IN ('queued', 'running')) OR
        (OLD.state = 'running' AND NEW.state IN ('running', 'queued', 'succeeded', 'dead')) OR
        (OLD.state = 'dead'    AND NEW.state = 'queued')
    ) THEN
        RAISE EXCEPTION 'job %: % -> % is not allowed', OLD.id, OLD.state, NEW.state USING ERRCODE = 'RQ001';
    END IF;

    -- Every lease counts exactly one attempt; nothing else may move the counter,
    -- except a manual retry which starts over.
    IF OLD.state = 'queued' AND NEW.state = 'running' AND NEW.attempt <> OLD.attempt + 1 THEN
        RAISE EXCEPTION 'job %: a lease must add exactly one attempt', OLD.id USING ERRCODE = 'RQ001';
    END IF;
    IF OLD.state = 'dead' AND NEW.attempt <> 0 THEN
        RAISE EXCEPTION 'job %: retrying a dead job resets attempts', OLD.id USING ERRCODE = 'RQ001';
    END IF;
    IF NOT (OLD.state = 'queued' AND NEW.state = 'running')
       AND OLD.state <> 'dead'
       AND NEW.attempt <> OLD.attempt THEN
        RAISE EXCEPTION 'job %: attempts changed outside a lease', OLD.id USING ERRCODE = 'RQ001';
    END IF;

    -- A heartbeat may extend a lease, never hand it to someone else.
    IF OLD.state = 'running' AND NEW.state = 'running' AND NEW.lease_token IS DISTINCT FROM OLD.lease_token THEN
        RAISE EXCEPTION 'job %: a running lease cannot be taken over', OLD.id USING ERRCODE = 'RQ001';
    END IF;

    RETURN NEW;
END $$;

CREATE TRIGGER relayq_jobs_transition BEFORE UPDATE ON relayq_jobs
    FOR EACH ROW EXECUTE FUNCTION relayq_check_transition();

-- Only finished jobs may be deleted (retention), never waiting or running ones.
CREATE FUNCTION relayq_check_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.state IN ('queued', 'running') THEN
        RAISE EXCEPTION 'job % is % and cannot be deleted', OLD.id, OLD.state USING ERRCODE = 'RQ002';
    END IF;
    RETURN OLD;
END $$;

CREATE TRIGGER relayq_jobs_no_delete_live BEFORE DELETE ON relayq_jobs
    FOR EACH ROW EXECUTE FUNCTION relayq_check_delete();
