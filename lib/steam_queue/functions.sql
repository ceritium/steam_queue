-- States: 0 arriving, 1 ready, 2 blocked, 3 running, 4 failed, 5 scheduled.
-- Ready and running jobs hold a slot of their key.
-- Lock order: process, job, then keys sorted by key.
-- Rows are found with = ANY(ARRAY(SELECT ... LIMIT n)) and not with a join: without knowing n,
-- the planner expects a tenth of the table, and reads it whole.

-- The only place that grants slots. The caller must hold the locks on the keys.
CREATE OR REPLACE FUNCTION steam_queue_fill(ks text[]) RETURNS void LANGUAGE sql AS $$
  UPDATE steam_queue_jobs SET state = 1 WHERE id = ANY(ARRAY(
    SELECT j.id FROM steam_queue_keys k
    CROSS JOIN LATERAL (
      SELECT b.id FROM steam_queue_jobs b WHERE b.key = k.key AND b.state = 2 ORDER BY b.priority, b.id
      LIMIT greatest(coalesce(k.limit_override, k.job_limit) -
        (SELECT count(*) FROM steam_queue_jobs h WHERE h.key = k.key AND h.state IN (1, 3)), 0)
    ) j
    WHERE k.key = ANY(ks)))
$$;

-- Moves due scheduled jobs and arriving jobs on, and returns how many.
CREATE OR REPLACE FUNCTION steam_queue_admit(batch_size int) RETURNS int LANGUAGE plpgsql AS $$
DECLARE ids bigint[]; ks text[]; due int;
BEGIN
  -- With two admitters, SKIP LOCKED can lock a row the other one already moved, and deadlock on the key.
  IF NOT pg_try_advisory_xact_lock(hashtext('steam_queue'), 1) THEN RETURN 0; END IF;

  UPDATE steam_queue_jobs SET state = CASE WHEN key IS NULL THEN 1 ELSE 0 END WHERE id = ANY(ARRAY(
    SELECT id FROM steam_queue_jobs WHERE state = 5 AND run_at <= now() ORDER BY run_at LIMIT batch_size FOR UPDATE SKIP LOCKED));
  GET DIAGNOSTICS due = ROW_COUNT;

  SELECT array_agg(id), array_agg(DISTINCT key) INTO ids, ks FROM
    (SELECT id, key FROM steam_queue_jobs WHERE state = 0 ORDER BY id LIMIT batch_size FOR UPDATE SKIP LOCKED) arriving;
  IF ids IS NULL THEN RETURN due; END IF;

  -- Creates and locks the keys in a single ordered pass. The latest job sets the limit.
  INSERT INTO steam_queue_keys AS k (key, job_limit, limit_job_id)
    SELECT * FROM (SELECT DISTINCT ON (key) key, key_limit, id FROM steam_queue_jobs WHERE id = ANY(ids) ORDER BY key, id DESC) latest
    ORDER BY key
  ON CONFLICT (key) DO UPDATE SET
    job_limit = CASE WHEN excluded.limit_job_id > k.limit_job_id THEN excluded.job_limit ELSE k.job_limit END,
    limit_job_id = greatest(k.limit_job_id, excluded.limit_job_id);

  UPDATE steam_queue_jobs SET state = 2 WHERE id = ANY(ids);
  PERFORM steam_queue_fill(ks);
  RETURN greatest(due, cardinality(ids));
END $$;

-- Locks the process so that a pruned one can't claim. Claims from every queue if qs is {*}.
-- Skips the jobs up to a priority and id, as finding the first one means reading all the claimed ones not yet vacuumed.
-- With several queues it locks up to n jobs of each for a moment, to choose among them without scanning the rest.
-- A range instead of queue = q, because only the index by queue can return it in order. With =, the planner can choose
-- the other one, and scan all the jobs of the other queues.
CREATE OR REPLACE FUNCTION steam_queue_claim(p bigint, qs text[], n int, after_priority int, after_id bigint)
  RETURNS TABLE(id bigint, payload json, batch_id bigint, batch_callback boolean, priority int) LANGUAGE sql AS $$
  WITH alive AS MATERIALIZED (SELECT 1 FROM steam_queue_processes WHERE id = p FOR KEY SHARE),
  from_any AS MATERIALIZED (
    SELECT j.id FROM steam_queue_jobs j
    WHERE j.state = 1 AND (j.priority, j.id) > (after_priority, after_id) AND qs = '{*}' AND EXISTS (SELECT FROM alive)
    ORDER BY j.priority, j.id LIMIT n FOR UPDATE SKIP LOCKED),
  from_queues AS MATERIALIZED (
    SELECT j.id FROM unnest(qs) q CROSS JOIN LATERAL (
      SELECT i.id, i.priority FROM steam_queue_jobs i
      WHERE i.state = 1 AND (i.queue, i.priority, i.id) > (q, after_priority, after_id) AND i.queue <= q AND qs <> '{*}' AND EXISTS (SELECT FROM alive)
      ORDER BY i.queue, i.priority, i.id LIMIT n FOR UPDATE SKIP LOCKED) j
    ORDER BY j.priority, j.id LIMIT n),
  claimed AS (
    UPDATE steam_queue_jobs j SET state = 3, process_id = p, started_at = clock_timestamp()
    WHERE j.id = ANY(ARRAY(SELECT id FROM from_any UNION ALL SELECT id FROM from_queues))
    RETURNING j.id, j.payload, j.batch_id, j.batch_callback, j.priority)
  SELECT id, payload, batch_id, batch_callback, priority FROM claimed ORDER BY priority, id
$$;

-- Returns false if the job no longer belongs to the process. Finished jobs are moved to their own table if keep is true.
-- "state + 0" rules out the partial indexes: the planner can take them for empty and prefer them to the primary key,
-- and then read every job claimed since the last vacuum.
CREATE OR REPLACE FUNCTION steam_queue_finish(j bigint, p bigint, err text, keep boolean DEFAULT false) RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE k text;
BEGIN
  IF err IS NULL AND keep THEN
    WITH finished AS (DELETE FROM steam_queue_jobs WHERE id = j AND process_id = p AND state + 0 = 3 RETURNING *)
    INSERT INTO steam_queue_finished_jobs (id, active_job_id, queue, priority, key, batch_id, payload, created_at, started_at, finished_at)
      SELECT id, active_job_id, queue, priority, key, batch_id, payload, created_at, started_at, clock_timestamp() FROM finished
      RETURNING key INTO k;
  ELSIF err IS NULL THEN
    DELETE FROM steam_queue_jobs WHERE id = j AND process_id = p AND state + 0 = 3 RETURNING key INTO k;
  ELSE
    UPDATE steam_queue_jobs SET state = 4, process_id = NULL, error = err
      WHERE id = j AND process_id = p AND state + 0 = 3 RETURNING key INTO k;
  END IF;
  IF NOT FOUND THEN RETURN false; END IF;

  IF k IS NOT NULL THEN
    PERFORM 1 FROM steam_queue_keys WHERE key = k FOR UPDATE;
    PERFORM steam_queue_fill(ARRAY[k]);
  END IF;
  RETURN true;
END $$;

-- Removes a process. Its jobs go back to ready keeping their slot, unless they crashed too many workers.
CREATE OR REPLACE FUNCTION steam_queue_release(p bigint, crashed boolean, max_crashes int) RETURNS void LANGUAGE plpgsql AS $$
DECLARE j bigint;
BEGIN
  DELETE FROM steam_queue_processes WHERE id = p;
  UPDATE steam_queue_jobs SET crashes = crashes + 1 WHERE process_id = p AND state = 3 AND crashed;
  FOR j IN SELECT id FROM steam_queue_jobs WHERE process_id = p AND state = 3 AND crashed AND crashes >= max_crashes ORDER BY key LOOP
    PERFORM steam_queue_finish(j, p, 'SteamQueue: the worker died ' || max_crashes || ' times while running this job');
  END LOOP;
  UPDATE steam_queue_jobs SET state = 1, process_id = NULL WHERE process_id = p AND state = 3;
END $$;

-- Releases the jobs of one dead process, and deletes idle keys. Returns whether there was a dead process.
-- A host that disappears can leave a transaction open with one of its jobs locked: gives up, and at random tries another.
CREATE OR REPLACE FUNCTION steam_queue_reap(alive_threshold float8, max_crashes int) RETURNS boolean LANGUAGE plpgsql SET lock_timeout = '1s' AS $$
DECLARE p bigint; ks text[];
BEGIN
  SELECT id INTO p FROM steam_queue_processes
    WHERE last_heartbeat_at < clock_timestamp() - make_interval(secs => alive_threshold)
    ORDER BY random() LIMIT 1 FOR UPDATE SKIP LOCKED;
  IF p IS NOT NULL THEN
    PERFORM steam_queue_release(p, true, max_crashes);
    RETURN true;
  END IF;

  -- Checked again once locked: a job may have been admitted after the first snapshot.
  SELECT array_agg(key) INTO ks FROM (
    SELECT key FROM steam_queue_keys k WHERE limit_override IS NULL
      AND NOT EXISTS (SELECT FROM steam_queue_jobs WHERE key = k.key AND state IN (1, 2, 3))
    LIMIT 1000 FOR UPDATE SKIP LOCKED) idle;
  DELETE FROM steam_queue_keys k WHERE key = ANY(ks) AND limit_override IS NULL
    AND NOT EXISTS (SELECT FROM steam_queue_jobs WHERE key = k.key AND state IN (1, 2, 3));
  RETURN false;
END $$;

CREATE OR REPLACE FUNCTION steam_queue_set_limit(k text, n int) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO steam_queue_keys (key, limit_override) VALUES (k, n)
    ON CONFLICT (key) DO UPDATE SET limit_override = n;
  PERFORM steam_queue_fill(ARRAY[k]);
END $$;
