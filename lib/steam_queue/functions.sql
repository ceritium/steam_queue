-- States: 0 arriving, 1 ready, 2 blocked, 3 running, 4 failed, 5 scheduled.
-- Ready and running jobs hold a slot of their key.
-- Outcomes: 0 succeeded, 1 failed, 2 retried, 3 discarded, 4 crashed, 5 interrupted.
-- Lock order: process, job, then keys sorted by key.
-- Rows are found with = ANY(ARRAY(SELECT ... LIMIT n)) and not with a join: without knowing n,
-- the planner expects a tenth of the table, and reads it whole.
-- Connections reuse the plans of the functions, and may have made them when the tables were empty. They must be right for
-- any size: hence no sequential nor bitmap scans. Those called for each job never plan again, which takes longer than running.

-- The only place that grants slots. The caller must hold the lock on the key. Returns one of the jobs that got a slot, or 0.
-- Without counting, it grants one: a finished job hands its slot over. That's right unless recount is true, because if any
-- job is blocked, all the slots are taken.
-- Counting also moves slots_from and blocked_from, where the jobs with a slot and the blocked ones begin. Without them,
-- each call would read all the finished jobs that can't be vacuumed yet.
CREATE OR REPLACE FUNCTION steam_queue_fill(k text, counting boolean) RETURNS bigint LANGUAGE plpgsql
  SET plan_cache_mode = force_generic_plan SET enable_seqscan = off SET enable_bitmapscan = off AS $$
DECLARE this record; held int; oldest bigint; free int := 1; granted record; first_blocked record;
BEGIN
  SELECT * INTO this FROM steam_queue_keys WHERE key = k;
  IF counting THEN
    SELECT count(*), min(id) INTO held, oldest FROM steam_queue_jobs WHERE key = k AND state IN (1, 3) AND id >= this.slots_from;
    free := coalesce(this.limit_override, this.job_limit) - held;
  END IF;

  -- Skips the jobs that the app is changing or deleting: waiting for them would hold the key, and could deadlock
  WITH updated AS (
    UPDATE steam_queue_jobs SET state = 1 WHERE id = ANY(ARRAY(
      SELECT id FROM steam_queue_jobs
      WHERE key = k AND state = 2 AND (priority, id) >= (this.blocked_from_priority, this.blocked_from_id)
      ORDER BY priority, id LIMIT greatest(free, 0) FOR UPDATE SKIP LOCKED))
    RETURNING id)
  SELECT min(id) AS oldest, count(*) AS size INTO granted FROM updated;

  IF counting THEN
    SELECT priority, id INTO first_blocked FROM steam_queue_jobs
      WHERE key = k AND state = 2 AND (priority, id) >= (this.blocked_from_priority, this.blocked_from_id) ORDER BY priority, id LIMIT 1;
    UPDATE steam_queue_keys SET recount = coalesce(free < 0 OR (free > granted.size AND first_blocked.id IS NOT NULL), false),
      slots_from = coalesce(least(oldest, granted.oldest), slots_from),
      blocked_from_priority = coalesce(first_blocked.priority, blocked_from_priority),
      blocked_from_id = coalesce(first_blocked.id, blocked_from_id)
    WHERE key = k;
  ELSIF granted.oldest < this.slots_from THEN
    UPDATE steam_queue_keys SET slots_from = granted.oldest WHERE key = k;
  ELSIF granted.size = 0 THEN
    UPDATE steam_queue_keys SET recount = true WHERE key = k AND EXISTS (SELECT FROM steam_queue_jobs
      WHERE key = k AND state = 2 AND (priority, id) >= (this.blocked_from_priority, this.blocked_from_id));
  END IF;
  RETURN coalesce(granted.oldest, 0);
END $$;

-- Gives the slot of a job that ended to the next one. Returns its id, or 0.
CREATE OR REPLACE FUNCTION steam_queue_hand_over(k text) RETURNS bigint LANGUAGE plpgsql
  SET enable_seqscan = off SET enable_bitmapscan = off AS $$
DECLARE counting boolean;
BEGIN
  IF k IS NULL THEN RETURN 0; END IF;

  SELECT recount OR random() < 1.0 / 64 INTO counting FROM steam_queue_keys WHERE key = k FOR UPDATE;
  RETURN steam_queue_fill(k, counting);
END $$;

-- Moves due scheduled jobs and arriving jobs on, and returns how many, or NULL if someone else is doing it.
-- If someone holds the lock on a key for long, its jobs are left for another time.
CREATE OR REPLACE FUNCTION steam_queue_admit(batch_size int) RETURNS int LANGUAGE plpgsql
  SET lock_timeout = '100ms' SET enable_seqscan = off SET enable_bitmapscan = off AS $$
DECLARE ids bigint[]; ks text[]; due int; locked text[]; busy text[] := '{}'; waits int := 0; new_key text;
BEGIN
  -- With two admitters, SKIP LOCKED can lock a row the other one already moved, and deadlock on the key.
  IF NOT pg_try_advisory_xact_lock(hashtext('steam_queue'), 1) THEN RETURN NULL; END IF;

  UPDATE steam_queue_jobs SET state = CASE WHEN key IS NULL THEN 1 ELSE 0 END WHERE id = ANY(ARRAY(
    SELECT id FROM steam_queue_jobs WHERE state = 5 AND run_at <= now() ORDER BY run_at LIMIT batch_size FOR UPDATE SKIP LOCKED));
  GET DIAGNOSTICS due = ROW_COUNT;

  LOOP
    SELECT array_agg(id), array_agg(DISTINCT key) INTO ids, ks FROM
      (SELECT id, key FROM steam_queue_jobs WHERE state = 0 AND key <> ALL(busy) ORDER BY id LIMIT batch_size FOR UPDATE SKIP LOCKED) arriving;
    IF ids IS NULL THEN RETURN due; END IF;

    BEGIN
      -- Creates and locks the keys in a single ordered pass. The latest job sets the limit.
      INSERT INTO steam_queue_keys AS k (key, job_limit, limit_job_id, slots_from, blocked_from_priority, blocked_from_id)
        SELECT key, (array_agg(key_limit ORDER BY id DESC))[1], max(id), min(id),
          (array_agg(priority ORDER BY priority, id))[1], (array_agg(id ORDER BY priority, id))[1]
        FROM steam_queue_jobs WHERE id = ANY(ids) GROUP BY key ORDER BY key
      ON CONFLICT (key) DO UPDATE SET
        job_limit = CASE WHEN excluded.limit_job_id > k.limit_job_id THEN excluded.job_limit ELSE k.job_limit END,
        limit_job_id = greatest(k.limit_job_id, excluded.limit_job_id),
        recount = k.recount OR (excluded.limit_job_id > k.limit_job_id AND excluded.job_limit IS DISTINCT FROM k.job_limit),
        blocked_from_priority = least(k.blocked_from_priority, excluded.blocked_from_priority),
        blocked_from_id = CASE WHEN (excluded.blocked_from_priority, excluded.blocked_from_id) < (k.blocked_from_priority, k.blocked_from_id)
          THEN excluded.blocked_from_id ELSE k.blocked_from_id END;
      EXIT;
    EXCEPTION WHEN lock_not_available THEN
      locked := ARRAY(SELECT key FROM steam_queue_keys WHERE key = ANY(ks) ORDER BY key FOR UPDATE SKIP LOCKED);
      ks := ARRAY(SELECT unnest(ks) EXCEPT SELECT unnest(locked));
      locked := ARRAY(SELECT key FROM steam_queue_keys WHERE key = ANY(ks));
      busy := busy || locked;
      IF locked = '{}' THEN
        -- Someone is creating one of those that don't exist yet, and only trying tells which. At random, as after a few
        -- waits it leaves the rest.
        FOREACH new_key IN ARRAY ARRAY(SELECT key FROM unnest(ks) key ORDER BY random()) LOOP
          IF waits < 5 THEN
            BEGIN
              INSERT INTO steam_queue_keys (key) VALUES (new_key) ON CONFLICT DO NOTHING;
              CONTINUE;
            EXCEPTION WHEN lock_not_available THEN waits := waits + 1;
            END;
          END IF;
          busy := busy || new_key;
        END LOOP;
      END IF;
    END;
  END LOOP;

  -- If a key already had blocked jobs, it has no free slots
  SELECT array_agg(key) INTO ks FROM steam_queue_keys k WHERE key = ANY(ks) AND (recount OR NOT EXISTS (
    SELECT FROM steam_queue_jobs b WHERE b.key = k.key AND b.state = 2 AND (b.priority, b.id) >= (k.blocked_from_priority, k.blocked_from_id)));
  UPDATE steam_queue_jobs SET state = 2 WHERE id = ANY(ids);
  PERFORM steam_queue_fill(key, true) FROM unnest(ks) key;
  RETURN greatest(due, cardinality(ids));
END $$;

-- The queues with jobs ready, jumping from each one to the next in the index
CREATE OR REPLACE FUNCTION steam_queue_names() RETURNS SETOF text LANGUAGE plpgsql STABLE
  SET plan_cache_mode = force_generic_plan SET enable_seqscan = off SET enable_bitmapscan = off AS $$
DECLARE q text := '';
BEGIN
  LOOP
    SELECT queue INTO q FROM steam_queue_jobs WHERE state = 1 AND queue > q ORDER BY queue LIMIT 1;
    EXIT WHEN q IS NULL;
    RETURN NEXT q;
  END LOOP;
END $$;

-- Locks the process so that a pruned one can't claim.
-- Takes the jobs of the queues with rank 0, which are the first in the array, and goes on to the next rank only if there aren't enough. The queues
-- with the same rank are mixed by priority. * is every queue.
-- Skips the jobs of each queue up to a priority and id, except the ones in granted, as finding the first one means reading
-- all the claimed ones not yet vacuumed. If the priority is null it skips the queue.
-- With several queues in a rank it locks up to n jobs of each for a moment, to choose among them without scanning the rest.
-- A range instead of queue = q, because only the index by queue can return it in order. With =, the planner can choose
-- the other one, and scan all the jobs of the other queues.
CREATE OR REPLACE FUNCTION steam_queue_claim(p bigint, qs text[], ranks int[], n int, after_priorities int[], after_ids bigint[], granted bigint[])
  RETURNS TABLE(id bigint, payload json, batch_id bigint, batch_callback boolean, priority int, interruption smallint, advanced boolean, queue varchar)
  LANGUAGE plpgsql SET plan_cache_mode = force_generic_plan SET enable_seqscan = off SET enable_bitmapscan = off AS $$
#variable_conflict use_column
DECLARE ids bigint[] := '{}'; missing int; star int := array_position(qs, '*');
BEGIN
  PERFORM FROM steam_queue_processes WHERE id = p AND last_heartbeat_at > '-infinity' FOR KEY SHARE;
  IF NOT FOUND THEN RETURN; END IF;

  FOR r IN 0..ranks[cardinality(ranks)] LOOP
    missing := n - cardinality(ids);
    EXIT WHEN missing <= 0;
    IF r = ranks[star] THEN
      CONTINUE WHEN after_priorities[star] IS NULL;
      ids := ids || ARRAY(
        SELECT id FROM steam_queue_jobs WHERE state = 1 AND (priority, id) > (after_priorities[star], after_ids[star]) AND id <> ALL(ids)
        ORDER BY priority, id LIMIT missing FOR UPDATE SKIP LOCKED);
    ELSE
      ids := ids || ARRAY(
        SELECT j.id FROM unnest(qs, ranks, after_priorities, after_ids) q(name, rank, after_priority, after_id) CROSS JOIN LATERAL (
          SELECT i.id, i.priority FROM steam_queue_jobs i
          WHERE i.state = 1 AND (i.queue, i.priority, i.id) > (q.name, q.after_priority, q.after_id) AND i.queue <= q.name
          ORDER BY i.queue, i.priority, i.id LIMIT missing FOR UPDATE SKIP LOCKED) j
        WHERE q.rank = r AND q.after_priority IS NOT NULL
        ORDER BY j.priority, j.id LIMIT missing);
    END IF;
  END LOOP;

  IF granted <> '{}' THEN
    ids := ids || ARRAY(
      SELECT id FROM steam_queue_jobs WHERE id = ANY(granted) AND state + 0 = 1 AND (star IS NOT NULL OR queue = ANY(qs))
      FOR UPDATE SKIP LOCKED);
    ids := ARRAY(SELECT id FROM steam_queue_jobs WHERE id = ANY(ids)
      ORDER BY coalesce(ranks[array_position(qs, queue::text)], ranks[star]), priority, id LIMIT n);
  END IF;

  RETURN QUERY
    WITH claimed AS (
      UPDATE steam_queue_jobs SET state = 3, process_id = p, started_at = clock_timestamp() WHERE id = ANY(ids)
      RETURNING id, payload, batch_id, batch_callback, priority, interruption, advanced, queue)
    SELECT * FROM claimed ORDER BY array_position(ids, id);
END $$;

-- For the workers with version 1, during a deploy
CREATE OR REPLACE FUNCTION steam_queue_claim(p bigint, qs text[], n int, after_priority int, after_id bigint, granted bigint[])
  RETURNS TABLE(id bigint, payload json, batch_id bigint, batch_callback boolean, priority int, interruption smallint, advanced boolean) LANGUAGE sql AS $$
  SELECT id, payload, batch_id, batch_callback, priority, interruption, advanced FROM steam_queue_claim(p, qs, array_fill(0, ARRAY[cardinality(qs)]), n,
    array_fill(after_priority, ARRAY[cardinality(qs)]), array_fill(after_id, ARRAY[cardinality(qs)]), granted)
$$;

-- Returns NULL if the job no longer belongs to the process, and if not the job that got its slot, or 0.
-- A process given up for dead can still finish its job, unless it was retried: it knows how the job really ended.
-- "state + 0" rules out the partial indexes: the planner can take them for empty and prefer them to the primary key,
-- and then read every job claimed since the last vacuum.
CREATE OR REPLACE FUNCTION steam_queue_finish(j bigint, p bigint, outcome int, err text, keep boolean) RETURNS bigint LANGUAGE plpgsql
  SET enable_seqscan = off SET enable_bitmapscan = off AS $$
DECLARE job record;
BEGIN
  IF outcome = 1 THEN
    SELECT * INTO job FROM steam_queue_jobs
      WHERE id = j AND (process_id = p AND state + 0 = 3 OR interrupted_by = p AND state + 0 IN (1, 4)) FOR UPDATE;
    UPDATE steam_queue_jobs SET state = 4, process_id = NULL, interrupted_by = nullif(interrupted_by, p), error = err WHERE id = job.id;
  ELSE
    DELETE FROM steam_queue_jobs
      WHERE id = j AND (process_id = p AND state + 0 = 3 OR interrupted_by = p AND state + 0 IN (1, 4)) RETURNING * INTO job;
  END IF;
  IF job.id IS NULL THEN RETURN NULL; END IF;

  -- Failing because of an interruption isn't another execution
  IF keep AND (job.interruption IS NULL OR job.interrupted_by = p) THEN
    INSERT INTO steam_queue_executions (job_id, active_job_id, queue, priority, key, batch_id, process_id, payload, created_at, started_at, outcome, error)
      VALUES (j, job.active_job_id, job.queue, job.priority, job.key, job.batch_id, p,
        coalesce(job.recorded_payload, job.payload), job.created_at, job.started_at, outcome, err);
  END IF;
  -- If it had failed, it already gave its slot
  RETURN CASE WHEN job.state = 4 THEN 0 ELSE steam_queue_hand_over(job.key) END;
END $$;

-- Takes the jobs of a process that died, or that stopped without waiting for them. They may have run in part, so they go
-- back to ready, with their slot, only to raise an error in another worker. Each job decides what to do with it.
-- Returns the jobs that failed, or NULL if it did nothing. A host that disappears can leave a transaction open with one of the jobs locked.
-- Those are left for another time, with the process marked as dead so that it can't claim more if it comes back.
CREATE OR REPLACE FUNCTION steam_queue_release(p bigint, crashed boolean, keep boolean) RETURNS bigint[]
  LANGUAGE plpgsql SET lock_timeout = '1s' SET enable_seqscan = off SET enable_bitmapscan = off AS $$
DECLARE ids bigint[]; job record; failed bigint[] := '{}';
BEGIN
  -- Waits for its claims
  PERFORM FROM steam_queue_processes WHERE id = p FOR UPDATE;
  UPDATE steam_queue_processes SET last_heartbeat_at = '-infinity' WHERE id = p;

  ids := ARRAY(SELECT id FROM steam_queue_jobs WHERE process_id = p AND state = 3 FOR UPDATE SKIP LOCKED);
  INSERT INTO steam_queue_executions (job_id, active_job_id, queue, priority, key, batch_id, process_id, payload, created_at, started_at, outcome)
    SELECT id, active_job_id, queue, priority, key, batch_id, p, coalesce(recorded_payload, payload), created_at, started_at, CASE WHEN crashed THEN 4 ELSE 5 END
    FROM steam_queue_jobs WHERE id = ANY(ids) AND interruption IS NULL AND keep;

  -- It may kill its workers even without running, e.g. when its arguments are loaded
  UPDATE steam_queue_jobs SET crashes = crashes + 1 WHERE id = ANY(ids) AND crashed;
  FOR job IN SELECT id, key FROM steam_queue_jobs WHERE id = ANY(ids) AND crashes >= 3 ORDER BY key LOOP
    UPDATE steam_queue_jobs SET state = 4, process_id = NULL, error = 'SteamQueue::WorkerDied: The worker died 3 times with this job' WHERE id = job.id;
    failed := failed || job.id;
    PERFORM steam_queue_hand_over(job.key);
  END LOOP;
  UPDATE steam_queue_jobs SET state = 1, process_id = NULL, interrupted_by = coalesce(interrupted_by, p),
    interruption = coalesce(interruption, CASE WHEN crashed THEN 4 ELSE 5 END) WHERE id = ANY(ids) AND state + 0 = 3;

  DELETE FROM steam_queue_processes WHERE id = p AND NOT EXISTS (SELECT FROM steam_queue_jobs WHERE process_id = p AND state = 3);
  RETURN CASE WHEN FOUND OR ids <> '{}' THEN failed END;
END $$;

-- Whether any job of a key has a slot, or is blocked
CREATE OR REPLACE FUNCTION steam_queue_in_use(k text) RETURNS TABLE(slots boolean, blocked boolean) LANGUAGE sql STABLE AS $$
  SELECT EXISTS (SELECT FROM steam_queue_jobs j WHERE j.key = k AND j.state IN (1, 3) AND j.id >= slots_from),
    EXISTS (SELECT FROM steam_queue_jobs j WHERE j.key = k AND j.state = 2 AND (j.priority, j.id) >= (blocked_from_priority, blocked_from_id))
  FROM steam_queue_keys WHERE key = k
$$;

-- Releases the jobs of one dead process, as steam_queue_release. If there isn't any, fills the keys whose next job didn't
-- get its slot, because it was being changed. See docs/adr/0001-sweeping-keys.md.
-- The threshold is for the workers with version 2, which don't say theirs. Their column is read through JSON because it
-- doesn't exist if the migration is rolled back.
-- Before PostgreSQL 18, a scan that can't be avoided seems so expensive with enable_seqscan = off that the query is compiled.
CREATE OR REPLACE FUNCTION steam_queue_reap(default_threshold float8, keep boolean) RETURNS bigint[] LANGUAGE plpgsql
  SET lock_timeout = '1s' SET enable_seqscan = off SET enable_bitmapscan = off SET jit = off AS $$
DECLARE p bigint; failed bigint[];
BEGIN
  -- At random, in case there's one whose jobs are locked
  SELECT id INTO p FROM steam_queue_processes process
    WHERE last_heartbeat_at < clock_timestamp() - make_interval(secs => coalesce((to_jsonb(process)->>'alive_threshold')::float8, default_threshold))
    ORDER BY random() LIMIT 1 FOR UPDATE SKIP LOCKED;
  IF p IS NULL THEN
    SELECT process_id INTO p FROM steam_queue_jobs j WHERE state = 3 AND NOT EXISTS (SELECT FROM steam_queue_processes WHERE id = j.process_id) LIMIT 1;
  END IF;
  IF p IS NOT NULL THEN failed := steam_queue_release(p, true, keep); END IF;
  IF failed IS NOT NULL THEN RETURN failed; END IF;

  PERFORM steam_queue_fill(key, true) FROM (
    SELECT key FROM steam_queue_keys k WHERE recount AND EXISTS (SELECT FROM steam_queue_in_use(k.key) WHERE blocked)
    LIMIT 1000 FOR UPDATE SKIP LOCKED) stuck;
  RETURN NULL;
END $$;

-- Deletes the idle keys among the next ones, and fills those whose jobs were deleted with SQL, which don't hand their slot
-- over. Returns the last key it looked at, or NULL if there are no more. See docs/adr/0001-sweeping-keys.md.
CREATE OR REPLACE FUNCTION steam_queue_sweep_keys(after text, size int) RETURNS text LANGUAGE plpgsql
  SET enable_seqscan = off SET enable_bitmapscan = off SET jit = off AS $$
DECLARE ks text[] := ARRAY(SELECT key FROM steam_queue_keys WHERE key > after ORDER BY key LIMIT size); idle text[];
BEGIN
  -- Checked again once locked: a job may have been admitted after the first snapshot.
  idle := ARRAY(SELECT key FROM steam_queue_keys k WHERE key = ANY(ks) AND limit_override IS NULL
    AND NOT EXISTS (SELECT FROM steam_queue_in_use(k.key) WHERE slots OR blocked) FOR UPDATE SKIP LOCKED);
  DELETE FROM steam_queue_keys k WHERE key = ANY(idle) AND limit_override IS NULL AND NOT EXISTS (SELECT FROM steam_queue_in_use(k.key) WHERE slots OR blocked);

  PERFORM steam_queue_fill(key, true) FROM (
    SELECT key FROM steam_queue_keys k WHERE key = ANY(ks) AND coalesce(limit_override, job_limit) > 0
      AND EXISTS (SELECT FROM steam_queue_in_use(k.key) WHERE blocked AND (recount OR NOT slots)) FOR UPDATE SKIP LOCKED) stuck;
  RETURN ks[size];
END $$;

CREATE OR REPLACE FUNCTION steam_queue_set_limit(k text, n int) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO steam_queue_keys (key, limit_override) VALUES (k, n)
    ON CONFLICT (key) DO UPDATE SET limit_override = n;
  PERFORM steam_queue_fill(k, true);
END $$;

-- For jobs whose priority is changed while they're blocked
CREATE OR REPLACE FUNCTION steam_queue_reprioritize() RETURNS trigger LANGUAGE plpgsql
  SET enable_seqscan = off SET enable_bitmapscan = off AS $$
BEGIN
  -- Until the commit, as nobody else can see yet that the job has moved
  PERFORM FROM steam_queue_keys WHERE key = NEW.key FOR UPDATE;
  UPDATE steam_queue_keys SET blocked_from_priority = NEW.priority, blocked_from_id = NEW.id
    WHERE key = NEW.key AND (NEW.priority, NEW.id) < (blocked_from_priority, blocked_from_id);
  RETURN NULL;
END $$;

-- Even replacing it waits for every transaction that has enqueued a job, and makes the next ones wait
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_trigger WHERE tgname = 'steam_queue_reprioritize' AND tgrelid = 'steam_queue_jobs'::regclass) THEN
    CREATE TRIGGER steam_queue_reprioritize AFTER UPDATE OF priority ON steam_queue_jobs
      FOR EACH ROW WHEN (NEW.state = 2 AND NEW.priority < OLD.priority) EXECUTE FUNCTION steam_queue_reprioritize();
  END IF;
END $$;
