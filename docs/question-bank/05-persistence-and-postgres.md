# 5. Persistence and PostgreSQL

This chapter is the schema and the locking story an interviewer can check against the tree. Flyway lives in `engine/src/main/resources/db/migration/`. The highest engine version is 15. There is no `V8` and no `V10`. The worker database is a second Postgres with its own three migrations. Deeper table notes are in [the data model](../final-architecture/03-data-model.md).

## Schema through the matching tables

### 5.1 What does `V1__init.sql` create, and which statuses does it allow?

*Difficulty: easy* · *Type: implementation*

**Answer.** It creates `workflow_instance` and `workflow_step`. Instance status is checked to `PENDING`, `RUNNING`, `COMPLETED`, or `FAILED`. Step status is the same four. `definition_version` must be at least 1 (`chk_workflow_instance_def_ver`). `ORDER` stores `OrderWorkflowDefinition.version()` which returns 1. `version` defaults to 0. Payloads are `JSONB`. `created_at` and `updated_at` are `TIMESTAMPTZ NOT NULL DEFAULT now()`.

**Follow-up.** What else does V1 install that later writers must not fight? A `BEFORE UPDATE` trigger `trg_workflow_instance_updated_at` calls `workflow_instance_set_updated_at()` and sets `NEW.updated_at = now()`. The entity maps both timestamps `insertable = false, updatable = false`, so Hibernate does not send them.

### 5.2 Why is idempotency a unique index, and what does a conflict return?

*Difficulty: medium* · *Type: trade-off*

**Answer.** `uq_workflow_instance_idempotency_key` is a unique index on `workflow_instance (idempotency_key)`, not the primary key. The primary key is a server-generated UUID. The key is required and 1..128 characters; missing, blank, or too long is HTTP 400. Concurrent posts serialize on that index. The INSERT winner submits `WorkflowExecutor` once. The loser reloads the existing snapshot and returns HTTP 200 without submitting. There is still no lookup-by-key API.

**Follow-up.** Why not make the client id the primary key? A business id would couple shard placement and history identity to the caller. `ShardOwnership.workflowIdOnHeldShard` generates UUIDs until `floorMod(id.hashCode(), workflow.shard.count)` is a shard this process holds. The default count is 16.

### 5.3 How is step order stored, and why must a reader not sort by `started_at`?

*Difficulty: easy* · *Type: concept*

**Answer.** Order is `workflow_step.position`, with `uq_workflow_step_instance_position` on `(workflow_instance_id, position)` and `uq_workflow_step_instance_name` on `(workflow_instance_id, name)`. `position` must be at least 0. `GetWorkflowService.get` loads the instance with `WorkflowInstanceRepository.findById` and an entity graph on `steps`. `WorkflowSnapshots.from` sorts with `Comparator.comparingInt` on `position`. `findByWorkflowInstanceIdOrderByPositionAsc` is on `WorkflowStepRepository` and is called from `WorkflowPersistenceTest`, not from GET. Names are identifiers, not an order. `started_at` is null until the activity is scheduled, so sorting on it would move unstarted steps.

### 5.4 What did `V2` and `V3` add, and does `TimeoutPoller` query those indexes?

*Difficulty: medium* · *Type: internals*

**Answer.** `V2__step_next_attempt_at.sql` adds `workflow_step.next_attempt_at` and a partial index `idx_workflow_step_next_attempt_at` where the column is not null. `V3__step_deadline_at.sql` adds `deadline_at` and `idx_workflow_step_deadline_at` the same way. The live poller does not use those indexes. `TimeoutPoller.scan` calls `findByStatusIn` for `PENDING`, `RUNNING`, and `COMPENSATING`, skips shards this process does not `ownsOrPrefers`, and then checks `deadline_at`, `heartbeat_deadline_at`, and `workflow_task_deadline_at` in memory against the engine `Clock`.

**Follow-up.** What writes `next_attempt_at` today? `WorkflowProjection.scheduleActivity` sets it to the engine clock plus `workflow.dispatch.republish-after-ms` (default 30000) when an activity is scheduled. `ActivityRetries.scheduleRetry` and `promote` set it too. `RecoveryScanner` submits a `RUNNING` step once that instant is null or due and `deadline_at` is not due. It does not move the column. `WorkflowExecutor.republishDueActivities` then spaces publishes inside one process with the `activityRepublishedAt` map.

### 5.5 What statuses did `V4__compensation_status.sql` add?

*Difficulty: easy* · *Type: implementation*

**Answer.** It drops and recreates `chk_workflow_instance_status` to add `COMPENSATING` and `COMPENSATED`, and `chk_workflow_step_status` to add step `COMPENSATED`. There is still no `TIMED_OUT` status. A start-to-close timeout is an event `ACTIVITY_TIMED_OUT` with error `TIMED_OUT`, not an instance status. Spelling of the later cancel status is `CANCELED` (one L), and that value is not in V4.

### 5.6 Why is `workflow_event` keyed by `(workflow_instance_id, event_id)`?

*Difficulty: medium* · *Type: trade-off*

**Answer.** `V5__workflow_event.sql` makes that pair the primary key, with `chk_workflow_event_id` requiring `event_id >= 1`. Identity is per execution, so two runs can both have `event_id` 1. A global sequence would couple unrelated shards to one counter and would not match command position, which is "command i matches recorded command event i". `WorkflowHistory` assigns the next id from the instance's `last_event_id` inside the append transaction.

**Follow-up.** Which columns did the first history table have? `event_type` `VARCHAR(64)`, nullable `step_name`, `step_position`, `attempt`, `instance_status`, `step_status`, `error`, `detail`, and `created_at TIMESTAMPTZ NOT NULL DEFAULT now()`. Payload, timer, and link columns came later.

### 5.7 Is `workflow_event` append-only in PostgreSQL?

*Difficulty: hard* · *Type: internals*

**Answer.** The Java contract is append-only. `WorkflowEventEntity` says rows are never updated or deleted. Inserts go through `WorkflowHistory.append` or, on admit, `prepare` plus `persist`. Both run in the same transaction as `WorkflowProjection`. Nothing in the engine updates or deletes those rows. The database does not enforce that. `engine-privileges.sql` runs `ALTER DEFAULT PRIVILEGES FOR ROLE workflow_migrator` and grants `workflow_runtime` `SELECT, INSERT, UPDATE, DELETE` on tables that role creates, including `workflow_event`. `V14` revokes the runtime role on `flyway_schema_history` only. A SQL session as `workflow_runtime` can update or delete history. Replay would then disagree with the projection.

**Follow-up.** What would a real privilege revoke look like? `REVOKE UPDATE, DELETE ON workflow_event FROM workflow_runtime`, plus a matching change to default privileges for later event columns. That revoke is not in the migrations. Interviews should not claim the role is insert-only.

### 5.8 What mutable workflow-task columns did `V6__workflow_tasks.sql` add?

*Difficulty: medium* · *Type: implementation*

**Answer.** On `workflow_event`: `scheduled_event_id`, `payload_json JSONB`, `timeout_ms`. On `workflow_instance`: `last_event_id BIGINT NOT NULL DEFAULT 0` (backfilled from `max(event_id)`), `workflow_task_scheduled_event_id`, `workflow_task_attempt` default 0, `workflow_task_dispatch_at`, `workflow_task_deadline_at`. On `workflow_step`: `scheduled_event_id`. Checks require `last_event_id >= 0` and `workflow_task_attempt >= 0`. At most one workflow task is outstanding, stored in those instance columns. `ddl-auto` is `none`, so Hibernate does not create them.

### 5.9 Why does V6 call itself expand-only, and what happens to a Phase 13 open execution?

*Difficulty: hard* · *Type: scenario*

**Answer.** The migration only adds columns and backfills `last_event_id`. It does not rewrite event types. An execution admitted by Phase 13 code can still be open and have history with no `WORKFLOW_TASK_SCHEDULED`. `RecoveryScanner` logs `reason=no_workflow_task_history` and skips it. It does not invent a workflow task. A disagreement between history's outstanding task and `workflow_task_scheduled_event_id` is `reason=history_row_mismatch` and is also skipped.

**Follow-up.** Why is a backfill inside the migration still "expand"? Existing rows gain a column with a default, and old readers that do not select it keep working. The contract in `AGENTS.md` is that schema changes after Phase 1 are expand/contract when rows exist that matter. V6 does the expand and the backfill in one file because the new column is derived from history that is already there.

### 5.10 What does `task_attempt` guarantee?

*Difficulty: medium* · *Type: implementation*

**Answer.** `V7__task_queues.sql` creates `task_attempt` with primary key `token VARCHAR(64)`. `kind` is `WORKFLOW` or `ACTIVITY`. `routing` is `PENDING`, `STICKY`, or `NORMAL`. `attempt` is at least 1. `uq_task_attempt_identity` is unique on `(workflow_instance_id, kind, scheduled_event_id, attempt)`. `idx_task_attempt_workflow_kind` supports lookup by execution and kind. The token is `UUID.randomUUID()` text, not derived from the workflow id. Deleting the row makes that token unknown. A completion with an unknown, stale, or reused token appends nothing. The token is not logged at INFO.

### 5.11 What is `workflow_sticky`, and why is it not history?

*Difficulty: medium* · *Type: concept*

**Answer.** `workflow_sticky` has primary key `workflow_instance_id`, plus `sticky_queue`, `seen_event_id`, and `schedule_to_start_ms` (`chk_workflow_sticky_timeout` requires the timeout `>= 0`). It names which worker cache should receive the next workflow task and how far that cache has read. `TaskAttempts.assignSticky` writes it after a workflow-task completion. The timeout stored is the engine property `workflow.matching.sticky-schedule-to-start-ms` (default 5000), not a number the worker sends. A redirect to the normal queue deletes the row and appends no event.

### 5.12 What did V7 do to instances that were already open?

*Difficulty: medium* · *Type: scenario*

**Answer.** It sets `task_queue` to `order-workflows` where null, then makes the column `NOT NULL`. It inserts a `WORKFLOW` `task_attempt` for instances in `PENDING`, `RUNNING`, or `COMPENSATING` that already have `workflow_task_scheduled_event_id`, using `gen_random_uuid()::text` and `greatest(workflow_task_attempt, 1)`. It inserts an `ACTIVITY` row for each `RUNNING` step that has `scheduled_event_id`, on queue `order-activities`. History event types did not change, so `@Version` counts stayed the Phase 14 numbers.

### 5.13 Why do the filenames jump from V7 to V9?

*Difficulty: easy* · *Type: concept*

**Answer.** `docs/architecture.md` states there is no `V8` and no `V10`. Flyway versions are the numbers that exist on disk. The current version reported by `RuntimeRolePrivilegeTest` is `"15"`, from `flyway.info().current()`. Do not invent a migration to fill the gap. The next file would be `V16__…sql`. Applied files are not edited; a laptop volume from before the role split needs `docker compose down -v`.

## Timers, children, and the visibility index

### 5.14 What does `V9__timers.sql` store, and who deletes a timer row?

*Difficulty: medium* · *Type: implementation*

**Answer.** It adds `workflow_event.event_name VARCHAR(128)` and `workflow_event.fire_at TIMESTAMPTZ`. It creates `workflow_timer` with primary key `(workflow_instance_id, started_event_id)`, columns `timer_id` and `fire_at`, and `idx_workflow_timer_fire_at`. A row exists from `TIMER_STARTED` until `TimerPoller` appends `TIMER_FIRED`, deletes the row, and schedules a workflow task when none is outstanding. That happens only for a stored shard this process owns or prefers. A non-owner leaves the row. Continue-as-new and terminate also delete pending timers. They are not copied onto the new run.

**Follow-up.** Why can a restart not fire the timer twice? The delete commits in the same transaction as `TIMER_FIRED`. A second pass finds no row. The fire time is the engine `Clock` written into both the event and the timer row. It is not `PostgreSQL now()`, and workflow code must not branch on it.

### 5.15 Which link columns did `V11__child_and_continue_as_new.sql` add?

*Difficulty: medium* · *Type: implementation*

**Answer.** The instance check grows `CONTINUED_AS_NEW`. New instance columns are `parent_workflow_id`, `lineage_id` (backfilled to `id`, then `NOT NULL`), `continued_from_workflow_id`, and `continued_workflow_id`. Indexes are `idx_workflow_instance_parent` and `idx_workflow_instance_lineage`. Events gain `parent_workflow_id`, `related_workflow_id`, and `workflow_type`. A child and a continue-as-new run are inserted in the parent's local transaction by `LinkedExecutions`, on the parent's stored `shard_id`. That is not XA.

### 5.16 Why replace the status check in one migration instead of a two-phase contract?

*Difficulty: hard* · *Type: trade-off*

**Answer.** V4, V11, and V15 each `DROP CONSTRAINT` and `ADD CONSTRAINT` the status check in the same file. The new list is a superset, so existing rows still pass. PostgreSQL still takes a lock while it validates the new check. A classic expand/contract (add a new check as not valid, backfill, validate, drop the old one) matters when old rows would violate the new predicate. These status changes do not have that problem. `AGENTS.md` still says later schema work is expand/contract when live rows matter. V13's comment is the cautionary case: existing instances are forced to `shard_id = 0`, which may not match the hash, and this process will not append to them.

**Follow-up.** What is the honest upgrade instruction? Drop the local volume (`docker compose down -v`). Do not change `workflow.shard.count` on a database that already has executions. V13 says that change is not supported.

### 5.17 What is in the visibility tables, and what is deliberately absent?

*Difficulty: medium* · *Type: concept*

**Answer.** `V12__visibility.sql` creates `visibility_task` and `workflow_visibility`. A task is unique on `(workflow_id, event_id)` (`uq_visibility_task_workflow_event`) and `event_id >= 1`. The index row's primary key is `workflow_id`, with `last_event_id >= 1`. V12's status check includes `CONTINUED_AS_NEW` and does not yet include `CANCELED` or `TERMINATED`. Neither table stores the idempotency key, `input_json`, or `output_json`. `task_queue` is copied from the instance (`VARCHAR(255)` here, `VARCHAR(128)` on the instance). `parent_workflow_id` is set when the run is a child. `GET /api/v1/workflows/{id}` does not read these tables.

### 5.18 How does the list page, and what is inside `nextPageToken`?

*Difficulty: hard* · *Type: implementation*

**Answer.** `VisibilityQuery.list` is a read-only transaction. `pageSize` is 1..100 (`MAX_PAGE_SIZE`), default 100. `startTimeFrom` is inclusive (`start_time >=`) and `startTimeTo` is exclusive (`start_time <`). The order is `start_time DESC, workflow_id DESC`. A cursor adds `start_time < :cursorStart OR (start_time = :cursorStart AND workflow_id < :cursorId)`. The query asks for `limit + 1` rows. If an extra row exists, `VisibilityPageToken.encode` turns the last returned row into URL-safe Base64 without padding of `epochSecond.nano|workflowId`. `nano` is `Instant.getNano()`. A blank token, a token longer than 512 characters, or a year outside -4712..294275 is `InvalidWorkflowListException`, HTTP 400, and the token text is not copied into the message.

**Follow-up.** Which indexes match that order? `idx_workflow_visibility_start` on `(start_time DESC, workflow_id DESC)`, and `idx_workflow_visibility_type_status` on `(workflow_type, status, start_time DESC, workflow_id DESC)` when both filters are present. A bad token is 400 with body `Bad Request`. The page can lag history.

### 5.19 How does `VisibilityIndexer` apply a task without regressing the row?

*Difficulty: hard* · *Type: internals*

**Answer.** `WorkflowHistory.append` calls `VisibilityTaskWriter.enqueue`. A later enqueue for the same execution in that transaction replaces the pending snapshot. `beforeCommit` inserts that one `visibility_task`, not one row per event. The id is `UUID.randomUUID()`, so the insert does not bump `@Version`. `VisibilityIndexer` on the `visibility-` thread (interval `workflow.visibility.interval-ms`, default 1000) locks one due row with `SELECT … FOR UPDATE SKIP LOCKED` where `not_before <= now()` and `shard_id` is in `heldShards()`. The upsert is `ON CONFLICT (workflow_id) DO UPDATE … WHERE workflow_visibility.last_event_id < EXCLUDED.last_event_id`. An older `event_id` does not overwrite. The task is deleted in that same transaction. There is no high-water mark. A failure sets `not_before = now() + interval '1 second'` and retries without a backoff cap. The conflict update does not change `start_time`.

**Follow-up.** Why `now()` in the indexer and the engine `Clock` on the lease? `not_before` is a queue delay in the database. `leased_until`, `fire_at`, and `deadline_at` are decisions the engine clock owns so tests can move `Clock` without sleeping. Those two clocks are not the same source.

### 5.20 What does `shard_lease` look like, and when does `epoch` change?

*Difficulty: medium* · *Type: implementation*

**Answer.** `V13__shard_ownership.sql` adds `workflow_instance.shard_id` (backfill 0, then `NOT NULL`, check `>= 0`) and `idx_workflow_instance_shard_status` on `(shard_id, status)`. Events gain `owner_id VARCHAR(128)`. `shard_lease` has primary key `shard_id`, nullable `owner_id`, `epoch BIGINT NOT NULL` with `chk_shard_lease_epoch` (`epoch >= 1`), and nullable `leased_until`. The first insert in `ShardOwnership.acquireMutate` sets `epoch` to 1. Acquiring a dead row, stealing, and `releaseOne` on shutdown all set `epoch` to `epoch + 1`. `renewMutate` extends `leased_until` and does not increment `epoch`. `leased_until` is an engine `Clock` instant, not `PostgreSQL now()`.

### 5.21 How does `ShardOwnership.fence` use the row lock?

*Difficulty: hard* · *Type: internals*

**Answer.** Inside the append transaction, `fence` checks the in-memory lease first. If that local deadline has already passed it removes the map entry and throws `ShardNotOwnedException` before touching the row. Otherwise `entityManager.find(ShardLeaseEntity.class, shard, LockModeType.PESSIMISTIC_WRITE)` holds `SELECT FOR UPDATE` until commit. The row must still have this `owner_id`, the same `epoch`, and a `leased_until` strictly after the engine clock. A mismatch calls `dropEpoch` and throws, which rolls the append back: no event, no new token, no visibility task. Renewal's monitor is never held across a database call, so an append that already has a connection cannot deadlock the pool against the `shard-lease-` thread.

**Follow-up.** What is the lock order after the fence? `lockOpen` and `lockForDecision` fence first, then lock `workflow_instance` with `PESSIMISTIC_WRITE`. A child close also locks the parent. `lockForDecision` uses `UUID.compareTo` and locks the smaller id first, so a parent decision and a child completion cannot deadlock. Parent and child share the parent's stored shard, so one fence covers both rows.

### 5.22 What does `V14__runtime_role_flyway_history.sql` actually change?

*Difficulty: medium* · *Type: implementation*

**Answer.** It does not create roles. `docker/postgres/init-engine-roles.sh` runs `CREATE ROLE` for `workflow_migrator` and `workflow_runtime` as the bootstrap superuser `postgres`. `engine-privileges.sql` runs after those roles exist: it revokes `CREATE` on schema `public` from `PUBLIC` and sets `ALTER DEFAULT PRIVILEGES`. It does not `CREATE ROLE`. V14, if `pg_roles` contains `workflow_runtime`, runs `REVOKE ALL PRIVILEGES ON TABLE flyway_schema_history FROM workflow_runtime`. Tests that never create the role skip the revoke. `RuntimeRolePrivilegeTest` asserts the runtime connection cannot `SELECT` from `flyway_schema_history`, cannot `CREATE TABLE`, `ALTER`, or `DROP`, and can `INSERT`/`UPDATE`/`DELETE` matching tables including `shard_lease` and `activity_retry`.

### 5.23 What does `ALTER DEFAULT PRIVILEGES` cover, and what does it leave out?

*Difficulty: hard* · *Type: internals*

**Answer.** `engine-privileges.sql` revokes `CREATE` on schema `public` from `PUBLIC`, grants `USAGE, CREATE` to `workflow_migrator`, and grants `USAGE` only to `workflow_runtime`. Defaults for objects the migrator creates later are `SELECT, INSERT, UPDATE, DELETE` on tables, `USAGE, SELECT, UPDATE` on sequences, and `EXECUTE` on functions. That is why `task_attempt`, `workflow_sticky`, `workflow_timer`, `visibility_task`, `workflow_visibility`, `shard_lease`, and `activity_retry` are writable by the runtime role even though the grant script ran before Flyway. It does not grant `CREATE` or `DROP`. The worker database has the same shape in `worker-privileges.sql` for `worker_migrator` and `worker_runtime`.

**Follow-up.** Why not put `CREATE ROLE` in Flyway? Role creation is the bootstrap superuser's job, and default privileges have to exist before the migrator creates tables. Flyway connects as `workflow_migrator` only when `SPRING_FLYWAY_USER` is set. Left unset, tests migrate as the datasource user.

### 5.24 What did `V15__cancel_heartbeat_retry.sql` add to the checks and the tables?

*Difficulty: easy* · *Type: implementation*

**Answer.** It rewrites the status checks on `workflow_instance`, `visibility_task`, and `workflow_visibility` to keep `CONTINUED_AS_NEW` and add `CANCELED` and `TERMINATED`. It adds `workflow_instance.cancel_requested BOOLEAN NOT NULL DEFAULT FALSE` and `workflow_step.heartbeat_deadline_at`. It creates `activity_retry` with primary key `(workflow_instance_id, scheduled_event_id)`, `phase` in `IN_FLIGHT` or `WAITING`, `attempt >= 1`, and `maximum_attempts >= 0`. Heartbeats and intermediate retries are matching state. They are not history events. The final activity event carries the attempt number that produced the outcome.

### 5.25 What does the partial index on `activity_retry` select, and what is missing?

*Difficulty: medium* · *Type: internals*

**Answer.** `idx_activity_retry_waiting` is on `(workflow_instance_id, next_attempt_at) WHERE phase = 'WAITING'`. `IN_FLIGHT` rows are not in that index. There is no index on `workflow_step.heartbeat_deadline_at`. `TimeoutPoller` still finds a due heartbeat by loading open instances and reading the step in memory, then the owner fails the attempt with `HEARTBEAT_TIMEOUT`. A non-owner does not write it. `non_retryable_types` is `TEXT NOT NULL` on the retry row, not a separate table.

## Types, locks, and operations

### 5.26 Where is JSON stored, and why must tests not compare it to the raw POST body?

*Difficulty: medium* · *Type: implementation*

**Answer.** `workflow_instance.input_json` is `NOT NULL`. `output_json` is nullable. Step `input_json` and `output_json` are `JSONB`. `workflow_event.payload_json` is `JSONB`. The entities use `@ColumnTransformer(write = "?::jsonb")` because the Java field is a `String`. PostgreSQL re-parses the text, so key order and insignificant whitespace can change. Every activity receives `workflowInputJson` re-serialized from the instance input, the same JSON value for every step. Step `input_json` stays SQL `NULL`. Instance `output_json` is set from the `WORKFLOW_COMPLETED` payload and is null on `FAILED` and while the run is in flight.

### 5.27 Which timestamps come from PostgreSQL `now()`, and which come from the engine `Clock`?

*Difficulty: hard* · *Type: internals*

**Answer.** `workflow_event.created_at` is a column default. `WorkflowEventEntity.createdAt` is `@Generated` on insert, `insertable = false`. `updated_at` is the V1 trigger. `WorkflowHistory.databaseNow()` runs `select now()` before the projection mutates entities, and `WorkflowProjection` copies that instant into `workflow_step.started_at` and `completed_at`. Those two columns have no default in V1. `fire_at` on the event and on `workflow_timer`, `deadline_at`, `heartbeat_deadline_at`, `next_attempt_at`, workflow-task dispatch and deadline, and `shard_lease.leased_until` are the engine `Clock` (`Clock.systemUTC()` unless a test replaces the bean). Tests must not assert equality with `Instant.now()`.

**Follow-up.** Where does the version marker put its two facts? `NewHistoryEvent.markerRecorded` passes the change id as `activityName` and the version as `attempt`. `WorkflowProjection` returns no step for `MARKER_RECORDED`, so `WorkflowHistory.prepare` stores the change id in `workflow_event.step_name` and the version in `workflow_event.attempt`. `CommandMatcher` compares those fields. The timer fire time is not compared.

### 5.28 What isolation level do append transactions run at?

*Difficulty: hard* · *Type: internals*

**Answer.** `WorkflowExecutor`, `StartWorkflowService`, `ShardOwnership`, and `VisibilityIndexer` build a `TransactionTemplate` and do not call `setIsolationLevel`. Spring then leaves the connection at the database default. PostgreSQL 16's default is `READ COMMITTED`. `LockModeType.PESSIMISTIC_WRITE` is `SELECT … FOR UPDATE`. Under `READ COMMITTED`, that lock waits, then the locked row is the latest committed version, not a snapshot from before the wait. The project does not set `SERIALIZABLE` and does not use `SELECT FOR UPDATE NOWAIT` on the instance row. `SKIP LOCKED` appears on the visibility claim query only.

**Follow-up.** What does the fence lock buy that `READ COMMITTED` alone does not? Two transactions can both read `owner_id` before either writes. The row lock is held until commit, so a steal cannot land between the epoch check and the insert of `workflow_event`. The epoch is what rejects a transaction that locked the row only after a newer owner committed.

### 5.29 What happens if two transactions deadlock?

*Difficulty: hard* · *Type: scenario*

**Answer.** PostgreSQL aborts one of them with SQLSTATE `40P01`. Nothing in this repository catches that SQLSTATE. On the HTTP thread it is not `DataAccessResourceFailureException`, so `RestExceptionHandler.unexpected` returns 500 `Internal Server Error` and does not include SQL text. `onActivityResult` and `onWorkflowTaskCompleted` catch only `ShardNotOwnedException`. Any other database failure propagates. `KafkaRecordErrorConfig`'s `DefaultErrorHandler` uses its default backoff, then logs the record and commits the offset. `run`, `timeoutIfDue`, and `fireTimer` log and return. The transaction rolls back, so `event_id` and `@Version` stay at the last commit. After that offset is committed, `RecoveryScanner` republishes an outstanding workflow task or a due `RUNNING` activity.

**Follow-up.** Which deadlock did the child path remove on purpose? A child close and a parent decision both need the parent row and the child row. `lockForDecision` locks the smaller UUID first after the shard fence. That ordering is safe because `parent_workflow_id` does not change after insert. The code does not take locks on two different `shard_lease` rows in one transaction. A transfer onto another shard was rejected for that reason.

### 5.30 Why keep `@Version` if every append already takes a pessimistic lock?

*Difficulty: hard* · *Type: trade-off*

**Answer.** `WorkflowInstanceEntity.version` is the only incrementer. Nothing writes `version = version + 1` in SQL. Every append dirties `last_event_id`, so Hibernate's optimistic check rises by exactly one per transaction. Happy-path `ORDER` ends at 11, `failAt=CREATE_ORDER` ends `FAILED` at 3, and `failAt=PROCESS_PAYMENT` ends `COMPENSATED` at 11. The pessimistic lock serializes the writers who go through `WorkflowExecutor`. `@Version` still rejects a writer that updated the row without that lock, and it gives tests a single count of committed transitions. A visibility insert in `beforeCommit` must not add a second increment. There is no `catch` of `ObjectOptimisticLockingFailureException` in the engine sources. A conflict on the executor thread is log-and-stop. The client then sees the leftover on `GET`.

### 5.31 What lives in the worker database, and why is it a second Postgres?

*Difficulty: medium* · *Type: concept*

**Answer.** The engine schema has no `activity_completion` table. The worker database, `jdbc:postgresql://localhost:5433/worker` in `worker/src/main/resources/application.yml`, has Flyway location `classpath:db/worker`. `V1__activity_completion.sql` creates `activity_completion` with primary key `(workflow_id, step_name, attempt)`. `V2` adds nullable `task_token VARCHAR(64)`. `V3` adds `error_type TEXT`. `completed_at` defaults to `now()`. `ActivityIdempotencyStore.record` commits that row after `execute` returns and before the result is published. The two databases never enlist in one transaction. A row written before V2 has a null token, and the engine discards a republish of it.

**Follow-up.** Who migrates it? Compose and the host run set `SPRING_FLYWAY_USER=worker_migrator`. The datasource user is `worker_runtime` (default password `worker_runtime`, local demo only). `worker-privileges.sql` is the same default-privilege pattern as the engine. The worker's highest migration is 3.

### 5.32 How is the connection pool configured?

*Difficulty: medium* · *Type: internals*

**Answer.** `application.yml` sets the JDBC URL and the runtime user and does not set `spring.datasource.hikari.*`. Spring Boot 4.1.1's JDBC starter auto-configures HikariCP. The engine pool and the worker pool are separate processes against separate databases. Tomcat request threads, the `workflow-` executor (core 4, max 8, queue 100), the single `schedule-` thread, the `visibility-` thread, and the `shard-lease-` thread share the engine pool. An append holds its connection from `fence` until commit because the `FOR UPDATE` lock has to survive until the events are inserted. `ShardOwnership` documents that its monitor is not held across that database call, so renewal cannot deadlock the pool against an append that already borrowed a connection.

**Follow-up.** What is a pool exhaustion symptom here? `CannotGetJdbcConnectionException` or `CannotCreateTransactionException` on the request thread is HTTP 503 from `RestExceptionHandler`, body `Service Unavailable`, with no connection string in the body. Executor threads log and stop. They do not mark the step `FAILED` because they could not get a connection.

### 5.33 What bloats, and what does VACUUM have to do on an append-only history?

*Difficulty: hard* · *Type: trade-off*

**Answer.** If `workflow_event` is only inserted, its dead tuples come from rolled-back inserts, not from updates. Autovacuum still has to freeze old tuples and update the visibility map, and the primary key `(workflow_instance_id, event_id)` grows with every event. The hot rows are elsewhere: `workflow_instance` is updated on every append (`last_event_id`, status, the trigger's `updated_at`), `task_attempt` is inserted and deleted, `visibility_task` is inserted and deleted, and `activity_retry` is updated on heartbeats. Those are the tables that accumulate dead tuples under the default `READ COMMITTED` workload. There is no `VACUUM` schedule in this repository and no fillfactor setting. Phase 11 metrics, which would graph bloat, are not implemented.

**Follow-up.** Why is the runtime `UPDATE` grant on `workflow_event` a vacuum problem as well as a correctness problem? An accidental update creates a dead tuple and can leave indexes pointing at a version replay does not expect. The Java writers never issue that update. The grant still allows it.

### 5.34 Is history partitioned or retained?

*Difficulty: medium* · *Type: trade-off*

**Answer.** No. `docs/architecture.md` says a million historical workflows are on the order of 10 GB for Phase 1 and that partitioning, archival, and Elasticsearch were out of scope. `docs/production.md` marks namespace retention and archival as not implemented. Closed executions stay in `workflow_event` for the life of the database. There is no `completed_at` column on `workflow_instance`. Close time for the list is `workflow_visibility.close_time`. Continue-as-new is the bound that did ship: the closed run keeps its history, and the new run starts empty. A sweeper that deleted terminal rows after a namespace retention period is a design in that production page. It is not a class and not a migration.

**Follow-up.** What would the design refuse to delete? Open statuses `PENDING`, `RUNNING`, and `COMPENSATING`. The design also says the shard fence runs before a delete so a stale owner cannot remove history. That sweeper does not exist, so a stale owner is rejected only on the append path that does exist.

### 5.35 Who connects as whom in Compose?

*Difficulty: easy* · *Type: implementation*

**Answer.** `postgres:16` bootstraps database `workflow` as user `postgres`. That user is not in `application.yml`. Init scripts create `workflow_migrator` / `workflow_runtime` with the local demo passwords of the same names. The engine datasource is `workflow_runtime`. Flyway uses `SPRING_FLYWAY_URL`, `SPRING_FLYWAY_USER=workflow_migrator`, and `SPRING_FLYWAY_PASSWORD`. The engine container talks to `postgres:5432`. A host `mvn spring-boot:run` uses `localhost:5432`. `spring.jpa.hibernate.ddl-auto=none`. Roles are not superusers, which `RuntimeRolePrivilegeTest` asserts with `rolsuper`.

### 5.36 How should a new column land if rows already exist?

*Difficulty: hard* · *Type: scenario*

**Answer.** Add a nullable column or a column with a default in `V16__….sql`. Do not edit `V1__init.sql` once a database has been used beyond a disposable laptop drop. Deploy the code that tolerates the old shape before a later migration tightens the constraint, when old rows would fail the new check. V6, V7, V11, and V13 already show the in-repo pattern: `ADD COLUMN`, `UPDATE` to backfill, then `SET NOT NULL` or a new check. V13 backfills `shard_id` to 0, which may not equal `floorMod(id.hashCode(), workflow.shard.count)`. A row whose hash is already 0 still matches, and the process that holds shard 0 can append it. A row whose hash is not 0 is appended only by the holder of stored shard 0, not by the holder of the hash. The migration comment says to drop the local volume. Status-check replacements in V15 must keep every status that already exists, including `CONTINUED_AS_NEW`.

### 5.37 Which indexes exist on `workflow_event` itself?

*Difficulty: easy* · *Type: internals*

**Answer.** Only the primary key `(workflow_instance_id, event_id)`. Later migrations add columns and do not add a secondary index on `event_type`, `owner_id`, or `fire_at`. Reads are `WorkflowHistory.read`, oldest event first, for one execution id, which is a primary-key prefix scan. Cross-execution scans of history are not how recovery works. `RecoveryScanner` loads open instances by status, then reads one history. `fire_at` is indexed on `workflow_timer`, not on the event table, because the poller deletes the side row when the timer fires.

### 5.38 Why is `activity_completion.task_token` nullable?

*Difficulty: medium* · *Type: scenario*

**Answer.** `V2__activity_completion_task_token.sql` adds the column without a default and without `NOT NULL`. The comment says rows written before Phase 15 have no token, and a republish of those rows is discarded by the engine. A current completion stores the token so a redelivery publishes an `ActivityCompletion` the engine will accept. `V3` adds `error_type` so that redelivery still tells the engine whether the failure is retryable. The primary key did not change, so a second insert of the same `(workflow_id, step_name, attempt)` loses on `DataIntegrityViolationException` and the listener publishes the winner's row.

### 5.39 What does a long `FOR UPDATE` on `shard_lease` block?

*Difficulty: hard* · *Type: scenario*

**Answer.** `fence` holds the lease row until the append commits. A renew, a steal, and a shutdown release of that same `shard_id` take `PESSIMISTIC_WRITE` too, so they wait. Other shards are different primary keys and do not wait on this row. The instance row is locked only after the lease, so a `GET` that does not append does not need the lease. `VisibilityQuery` is a different table. A signal, cancel, or terminate on this execution waits, because those methods fence the stored shard. A peer that already lost the epoch fails its own fence once it gets the lock and sees the new epoch. It does not wait in the hope that the epoch will change back.

### 5.40 Why is there no `TIMED_OUT` value in any status check?

*Difficulty: easy* · *Type: concept*

**Answer.** Instance checks from V1 through V15 allow `PENDING`, `RUNNING`, `COMPLETED`, `FAILED`, `COMPENSATING`, `COMPENSATED`, `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED`. Step checks allow `PENDING`, `RUNNING`, `COMPLETED`, `FAILED`, and `COMPENSATED`. A timed-out activity becomes step `FAILED` with error `TIMED_OUT` when the attempt is the last one the policy allows, or it schedules another attempt and appends nothing. A missed heartbeat uses error `HEARTBEAT_TIMEOUT`. Adding a status would be a check change on the instance, both visibility tables, and the step, and the tests that pin terminal versions would have to change with it.

### 5.41 What is `idx_visibility_task_shard_due` for?

*Difficulty: medium* · *Type: internals*

**Answer.** V13 adds `visibility_task.shard_id` (backfill 0, check `>= 0`) and `idx_visibility_task_shard_due` on `(shard_id, not_before, id)`. V12 already had `idx_visibility_task_due` on `(not_before, id)`. The indexer query filters `shard_id IN (:shards)` and orders by `not_before, id`, with `LIMIT 1`. The shard-leading index matches that filter. Tasks for a shard this process does not hold stay queued. `SKIP LOCKED` covers two passes on the same server (startup and the scheduler) rather than two owners. Two owners do not select the same shard's tasks because `heldShards()` is disjoint while epochs are respected.

### 5.42 What would you refuse to claim about the schema in an interview?

*Difficulty: easy* · *Type: trade-off*

**Answer.** Namespaces are not a column. Retention and archival are not jobs. Kafka SASL is not in Compose. CI is not a required gate. `replicas` is not greater than 1 in `docker-compose.yml`. Phase 11 metrics are not in the tree. `workflow_event` is append-only in `WorkflowHistory`, and the runtime role can still `UPDATE` and `DELETE` it. The version marker's change id is `step_name` and its version is `attempt`, which is a column reuse, not a dedicated marker table. Flyway's engine version is 15, with V8 and V10 absent, and the worker version is 3.
