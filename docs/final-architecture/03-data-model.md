# Data model

Two PostgreSQL 16 databases. The engine database (`workflow` in Compose) holds orchestration state. The worker database (`worker` in Compose, host port 5433) holds one table, `activity_completion`. The engine schema is Flyway under `engine/src/main/resources/db/migration/`. The worker schema is Flyway under `worker/src/main/resources/db/worker/`. `spring.jpa.hibernate.ddl-auto` is `none` in both `application.yml` files. Hibernate does not create columns.

There is no `V8` and no `V10`. The highest engine migration is `V15__cancel_heartbeat_retry.sql`. Flyway applies the files that exist, in version order. Gaps in the numbers are allowed.

JSON payloads are `JSONB` on the engine. JPA maps them as `String` with `@ColumnTransformer(write = "?::jsonb")`. Row clocks that say `DEFAULT now()` are PostgreSQL timestamps. The entities mark `created_at` and `updated_at` `insertable = false, updatable = false`. `fire_at`, `deadline_at`, `next_attempt_at`, `workflow_task_dispatch_at`, `workflow_task_deadline_at`, `heartbeat_deadline_at`, and `leased_until` are written by the application from the engine `Clock`. `visibility_task.not_before` is different: `VisibilityTaskWriter` sets `Instant.EPOCH` on insert, and `VisibilityIndexer.delay` sets it to PostgreSQL `now()` plus one second after a failed apply. The column default `now()` is not what those writes use. Do not compare the engine-clock columns to `created_at`.

`CANCELED` is one L everywhere it appears in a check constraint.

## Entity diagram

Solid foreign keys exist only where a migration says `REFERENCES`. `parent_workflow_id`, `continued_from_workflow_id`, `continued_workflow_id`, `workflow_event` link columns, `visibility_task.workflow_id`, and `workflow_visibility.workflow_id` are UUIDs with no foreign key. `shard_lease` does not reference instances. `activity_completion` is in the other database and is not on this diagram.

```mermaid
erDiagram
  WORKFLOW_INSTANCE ||--o{ WORKFLOW_STEP : steps
  WORKFLOW_INSTANCE ||--o{ WORKFLOW_EVENT : history
  WORKFLOW_INSTANCE ||--o{ TASK_ATTEMPT : attempts
  WORKFLOW_INSTANCE ||--o| WORKFLOW_STICKY : sticky
  WORKFLOW_INSTANCE ||--o{ WORKFLOW_TIMER : timers
  WORKFLOW_INSTANCE ||--o{ ACTIVITY_RETRY : retries
  WORKFLOW_INSTANCE ||--o{ VISIBILITY_TASK : index_queue
  WORKFLOW_INSTANCE ||--o| WORKFLOW_VISIBILITY : list_row
  SHARD_LEASE ||--o{ WORKFLOW_INSTANCE : shard_id
```

`WORKFLOW_EVENT`, `TASK_ATTEMPT`, `WORKFLOW_STICKY`, `WORKFLOW_TIMER`, and `ACTIVITY_RETRY` declare `REFERENCES workflow_instance (id)`. `WORKFLOW_VISIBILITY` and `VISIBILITY_TASK` do not. `SHARD_LEASE` matches `workflow_instance.shard_id` by value.

## `workflow_instance`

One run. Created in `V1__init.sql`. Later migrations add columns. The JPA type is `WorkflowInstanceEntity`.

Purpose: the projection `GET /api/v1/workflows/{id}` reads, plus mutable bookkeeping (`last_event_id`, the outstanding workflow task, `shard_id`, `cancel_requested`, the lineage links). Since Phase 14 the source of truth is `workflow_event`. This row is updated in the same transaction as each append by `WorkflowProjection`.

**Primary key:** `id`.

**Unique:** `uq_workflow_instance_idempotency_key` on `idempotency_key`.

**Indexes:** `idx_workflow_instance_status (status)`, `idx_workflow_instance_parent (parent_workflow_id)`, `idx_workflow_instance_lineage (lineage_id)`, `idx_workflow_instance_shard_status (shard_id, status)`.

**Checks:**

| Name | Rule | Migration |
|---|---|---|
| `chk_workflow_instance_status` | `PENDING`, `RUNNING`, `COMPLETED`, `FAILED`, `COMPENSATING`, `COMPENSATED`, `CONTINUED_AS_NEW`, `CANCELED`, `TERMINATED` | Replaced by `V4`, `V11`, and `V15` |
| `chk_workflow_instance_def_ver` | `definition_version >= 1` | `V1` |
| `chk_workflow_instance_last_event_id` | `last_event_id >= 0` | `V6` |
| `chk_workflow_instance_workflow_task_attempt` | `workflow_task_attempt >= 0` | `V6` |
| `chk_workflow_instance_shard_id` | `shard_id >= 0` | `V13` |

**Trigger:** `trg_workflow_instance_updated_at` is `BEFORE UPDATE` and calls `workflow_instance_set_updated_at()`, which sets `NEW.updated_at = now()`. Created in `V1`.

| Column | Type | Null | Default | Meaning | Since |
|---|---|---|---|---|---|
| `id` | `UUID` | no | | Server-generated primary key. Not a client business id. | `V1` |
| `type` | `VARCHAR(64)` | no | | Workflow type. `ORDER` for the production definition. | `V1` |
| `definition_version` | `INT` | no | | `WorkflowDefinition.version()` at admit. `ORDER` is 1. | `V1` |
| `status` | `VARCHAR(32)` | no | | `WorkflowStatus` name. See the check above. | `V1` |
| `input_json` | `JSONB` | no | | Workflow input. Re-serialized by Jackson on admit. | `V1` |
| `output_json` | `JSONB` | yes | | Result of `WORKFLOW_COMPLETED`. Null on every other status, including `FAILED`, `COMPENSATED`, and `CONTINUED_AS_NEW`. | `V1` |
| `current_step` | `VARCHAR(64)` | yes | | Name of the activity most recently scheduled. Null until the first `ACTIVITY_SCHEDULED`. | `V1` |
| `idempotency_key` | `VARCHAR(128)` | no | | Client retry handle, 1..128 characters. | `V1` |
| `version` | `INT` | no | `0` | JPA `@Version` on `WorkflowInstanceEntity.version`. The only incrementer. | `V1` |
| `error` | `TEXT` | yes | | Error from `FAIL_WORKFLOW` once the run has closed failed or compensated. | `V1` |
| `created_at` | `TIMESTAMPTZ` | no | `now()` | Insert clock. Not written by JPA. | `V1` |
| `updated_at` | `TIMESTAMPTZ` | no | `now()` | Insert clock, then the trigger on every update. | `V1` |
| `last_event_id` | `BIGINT` | no | `0` | Highest `workflow_event.event_id`, or 0 before the first append. The next event id is this plus one. | `V6` |
| `workflow_task_scheduled_event_id` | `BIGINT` | yes | | Outstanding `WORKFLOW_TASK_SCHEDULED` event, or null when none is outstanding. | `V6` |
| `workflow_task_attempt` | `INT` | no | `0` | Attempt of the outstanding workflow task. Reset when a new task is scheduled after a completed one. | `V6` |
| `workflow_task_dispatch_at` | `TIMESTAMPTZ` | yes | | Engine-clock instant when the outstanding task may be published. Later than schedule time only for a retry backoff. | `V6` |
| `workflow_task_deadline_at` | `TIMESTAMPTZ` | yes | | `workflow_task_dispatch_at` plus `workflow.workflow-task.timeout-ms`. | `V6` |
| `task_queue` | `VARCHAR(128)` | no | | Normal workflow queue. `order-workflows` for `ORDER`. Sticky delivery does not change this column. Existing rows were backfilled to `order-workflows` before the column became `NOT NULL`. | `V7` |
| `parent_workflow_id` | `UUID` | yes | | Run that started this child. Copied onto a continue-as-new of the child. No foreign key. | `V11` |
| `lineage_id` | `UUID` | no | | First run in the continue-as-new chain. Equal to `id` when this run was not continued. Backfilled to `id`. | `V11` |
| `continued_from_workflow_id` | `UUID` | yes | | Previous run, when this one was started by continue-as-new. | `V11` |
| `continued_workflow_id` | `UUID` | yes | | Next run, set from `WORKFLOW_CONTINUED_AS_NEW`. | `V11` |
| `shard_id` | `INT` | no | | Stored at admission and never updated. HTTP starts use `floorMod(id.hashCode(), shard count)`. A child or continued run copies the parent. Upgraded rows were set to 0. | `V13` |
| `cancel_requested` | `BOOLEAN` | no | `FALSE` | Set when `WORKFLOW_CANCEL_REQUESTED` is applied. A second cancel sees it and appends nothing. Not cleared when the run later closes. | `V15` |

**Who writes it.** `StartWorkflowService.insert` inserts the admit row inside its `TransactionTemplate`. `WorkflowProjection.apply`, called from `WorkflowHistory`, updates it on every append. `LinkedExecutions` inserts a child or a continued run in the caller's transaction. `ShardOwnership` does not update this row when it renews a lease.

**Who reads it.** `GetWorkflowService.get` for `GET /api/v1/workflows/{id}`. `WorkflowExecutor` locks it with `PESSIMISTIC_WRITE` inside append transactions. `RecoveryScanner` and `TimeoutPoller` select open statuses `PENDING`, `RUNNING`, and `COMPENSATING`. The visibility list does not read this table.

## `workflow_step`

One activity row for a run. Created in `V1__init.sql`. JPA type `WorkflowStepEntity`. Order is `position`, not `started_at` and not the name.

Purpose: the projection of activities. Admission inserts the definition's forward names as `PENDING`. A compensation row is inserted by `WorkflowProjection.scheduleActivity` at the next position when that activity is scheduled. `input_json` stays SQL `NULL`. The engine does not chain step outputs.

**Primary key:** `id`.

**Unique:** `uq_workflow_step_instance_name (workflow_instance_id, name)`, `uq_workflow_step_instance_position (workflow_instance_id, position)`.

**Foreign key:** `workflow_instance_id` references `workflow_instance (id)`. The migration does not name the constraint.

**Indexes:** `idx_workflow_step_next_attempt_at` on `next_attempt_at` WHERE `next_attempt_at IS NOT NULL` (`V2`). `idx_workflow_step_deadline_at` on `deadline_at` WHERE `deadline_at IS NOT NULL` (`V3`). There is no index on `heartbeat_deadline_at`.

**Checks:** `chk_workflow_step_status` allows `PENDING`, `RUNNING`, `COMPLETED`, `FAILED`, `COMPENSATED` (`V4` replaced the `V1` list). `chk_workflow_step_attempt` is `attempt >= 0`. `chk_workflow_step_position` is `position >= 0`. There is no `CANCELED` step status.

| Column | Type | Null | Default | Meaning | Since |
|---|---|---|---|---|---|
| `id` | `UUID` | no | | Server-generated primary key. | `V1` |
| `workflow_instance_id` | `UUID` | no | | Owning run. | `V1` |
| `name` | `VARCHAR(64)` | no | | Activity name. Unique per run. | `V1` |
| `position` | `INT` | no | | Zero-based order. Unique per run. | `V1` |
| `status` | `VARCHAR(32)` | no | | `StepStatus` name. | `V1` |
| `attempt` | `INT` | no | `0` | 0 while `PENDING`. Set to 1 when `ACTIVITY_SCHEDULED` is applied. Phase 23 can raise it when a retry is promoted, without a new history event. The final outcome event copies it. | `V1` |
| `input_json` | `JSONB` | yes | | Always null. | `V1` |
| `output_json` | `JSONB` | yes | | Activity output. A compensated forward row keeps its forward output. | `V1` |
| `error` | `TEXT` | yes | | Failure text. `TERMINATED` when terminate marks a `RUNNING` step failed. | `V1` |
| `started_at` | `TIMESTAMPTZ` | yes | | PostgreSQL time of the transaction that scheduled the activity. | `V1` |
| `completed_at` | `TIMESTAMPTZ` | yes | | PostgreSQL time of the transaction that recorded the result or the timeout. | `V1` |
| `next_attempt_at` | `TIMESTAMPTZ` | yes | | Earliest engine-clock instant a `RUNNING` attempt may be republished. Null means due now. | `V2` |
| `deadline_at` | `TIMESTAMPTZ` | yes | | Engine clock plus the schedule command's start-to-close timeout. Null means no timeout. Cleared while a retry is `WAITING` and set again when the next attempt is promoted. | `V3` |
| `scheduled_event_id` | `BIGINT` | yes | | `ACTIVITY_SCHEDULED` event that started the current attempt. Null while `PENDING`. | `V6` |
| `heartbeat_deadline_at` | `TIMESTAMPTZ` | yes | | Engine-clock heartbeat deadline for the current attempt. Null means no heartbeat timeout. | `V15` |

**Who writes it.** The admit transaction inserts forward rows (`StartWorkflowService`). `WorkflowProjection` updates them and inserts compensation rows. `ActivityRetries.promote` sets `attempt`, `deadline_at`, `next_attempt_at`, and `heartbeat_deadline_at` without appending history. `ActivityRetries.recordHeartbeat` sets `heartbeat_deadline_at` when `heartbeat_timeout_ms` is set, and does not change `attempt`, `deadline_at`, or `next_attempt_at`. `WorkflowExecutor.terminate` marks `RUNNING` steps `FAILED` with error `TERMINATED`.

**Who reads it.** `GetWorkflowService` returns steps ordered by `position` (`WorkflowInstanceEntity` maps them with `@OrderBy("position ASC")`). `WorkflowExecutor` reads `RUNNING` steps when applying a result, a timeout, or a republish.

## `workflow_event`

Append-only history. Created in `V5__workflow_event.sql`. JPA type `WorkflowEventEntity`, id class `WorkflowEventKey`. Rows are not updated or deleted.

Purpose: the source of truth for one run. Replay uses event type, references, payload, error, and timeout. `instance_status` and `step_status` are a convenience copy of the projection after the event. `detail` is not replayed. `owner_id` is not replayed.

**Primary key:** `(workflow_instance_id, event_id)`.

**Foreign key:** `workflow_instance_id` references `workflow_instance (id)`.

**Check:** `chk_workflow_event_id` is `event_id >= 1`.

**Indexes:** none beyond the primary key.

| Column | Type | Null | Default | Meaning | Since |
|---|---|---|---|---|---|
| `workflow_instance_id` | `UUID` | no | | Run. | `V5` |
| `event_id` | `BIGINT` | no | | Monotonic within the run, starting at 1. | `V5` |
| `event_type` | `VARCHAR(64)` | no | | `HistoryEventType` name. | `V5` |
| `step_name` | `VARCHAR(64)` | yes | | Activity name on activity events. Change id on `MARKER_RECORDED`. | `V5` |
| `step_position` | `INT` | yes | | `workflow_step.position` when the event names a step. | `V5` |
| `attempt` | `INT` | yes | | Workflow-task attempt, activity attempt, or marker version. | `V5` |
| `instance_status` | `VARCHAR(32)` | no | | Projection status after this event. | `V5` |
| `step_status` | `VARCHAR(32)` | yes | | Step status after this event, or null when the event names no step. | `V5` |
| `error` | `TEXT` | yes | | Failure text, or a workflow-task rejection cause such as `NON_DETERMINISTIC`. | `V5` |
| `detail` | `TEXT` | yes | | Explanation. Not replayed. | `V5` |
| `created_at` | `TIMESTAMPTZ` | no | `now()` | Database insert time. | `V5` |
| `scheduled_event_id` | `BIGINT` | yes | | The scheduling event this one answers. | `V6` |
| `payload_json` | `JSONB` | yes | | Input, activity output, workflow result, signal body, child input or result, or continue-as-new input. | `V6` |
| `timeout_ms` | `BIGINT` | yes | | Start-to-close timeout on `ACTIVITY_SCHEDULED`, or the timer duration on `TIMER_STARTED`. | `V6` |
| `event_name` | `VARCHAR(128)` | yes | | Timer id or signal name. | `V9` |
| `fire_at` | `TIMESTAMPTZ` | yes | | Engine-clock fire time of `TIMER_STARTED`. Not a database default. | `V9` |
| `parent_workflow_id` | `UUID` | yes | | Parent, recorded on the child's `WORKFLOW_ADMITTED`. | `V11` |
| `related_workflow_id` | `UUID` | yes | | The other run: child id, continued-from id, or next run id, depending on the event. | `V11` |
| `workflow_type` | `VARCHAR(64)` | yes | | Child type on `CHILD_WORKFLOW_STARTED`. | `V11` |
| `owner_id` | `VARCHAR(128)` | yes | | History server that appended the event. Null only on rows written before `V13`. | `V13` |

**Who writes it.** `WorkflowHistory` is the only inserter. Callers are the admit transaction, `WorkflowExecutor` append paths, and `LinkedExecutions`. Nothing in the repository issues an update or a delete of these rows.

**Who reads it.** `WorkflowHistory` when building a `WorkflowTask` or a query task. `RecoveryScanner` reads it to find the outstanding workflow task. `QueryWorkflowService` reads it without locking the instance. The decider on the worker sees the copy inside the Kafka record, not this table.

## `task_attempt`

Outstanding attempt and its token. Created entirely in `V7__task_queues.sql`. JPA type `TaskAttemptEntity`. This is matching state. It is not a history event. Deleting the row makes the token unknown.

**Primary key:** `token`.

**Unique:** `uq_task_attempt_identity (workflow_instance_id, kind, scheduled_event_id, attempt)`.

**Foreign key:** `workflow_instance_id` references `workflow_instance (id)`.

**Index:** `idx_task_attempt_workflow_kind (workflow_instance_id, kind)`.

**Checks:** `chk_task_attempt_kind` is `WORKFLOW` or `ACTIVITY` (`TaskKind`). `chk_task_attempt_routing` is `PENDING`, `STICKY`, or `NORMAL` (`TaskRouting`). `chk_task_attempt_attempt` is `attempt >= 1`.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `token` | `VARCHAR(64)` | no | | Random UUID string. Primary key. Not derived from the workflow id. Not logged at INFO. |
| `kind` | `VARCHAR(16)` | no | | `WORKFLOW` or `ACTIVITY`. |
| `queue_name` | `VARCHAR(128)` | no | | Topic suffix for the next publish. |
| `normal_queue` | `VARCHAR(128)` | no | | Queue a sticky attempt falls back to. Equal to `queue_name` when the attempt is not sticky. |
| `workflow_instance_id` | `UUID` | no | | Owning run. |
| `scheduled_event_id` | `BIGINT` | no | | `WORKFLOW_TASK_SCHEDULED` or `ACTIVITY_SCHEDULED` event id. |
| `attempt` | `INT` | no | | Attempt number, starting at 1. |
| `activity_name` | `VARCHAR(64)` | yes | | Set for `ACTIVITY`. Null for a workflow task. |
| `routing` | `VARCHAR(16)` | no | | `PENDING`, `STICKY`, or `NORMAL`. |
| `schedule_to_start_deadline_at` | `TIMESTAMPTZ` | yes | | Engine-clock deadline for a sticky delivery. Null until the attempt is routed sticky, and null again after fallback. |
| `created_at` | `TIMESTAMPTZ` | no | `now()` | Database insert time. Present in the table. `TaskAttemptEntity` does not map it. |

`V7` backfills a `WORKFLOW` token for open instances that already have `workflow_task_scheduled_event_id`, and an `ACTIVITY` token for `RUNNING` steps that already have `scheduled_event_id`. Those statements are upgrade data, not the steady-state writer.

**Who writes it.** `TaskAttempts`, inside a transaction that has already called `ShardOwnership.fence`: `mintWorkflow` on admit and when a new workflow task is first routed, `routeOutstanding`, `assignSticky`, `forceNormal`, `consume`, `consumeActivity`, `consumeAll` on terminate, and `activityAttempt` when an activity task is published. `WorkflowExecutor.promoteDueActivityRetries` mints a new token for the next attempt.

**Who reads it.** `WorkflowExecutor` when a completion, a heartbeat, or a publish needs the live token. `RecoveryScanner` republishes the queue the row names. A completion whose token is absent appends nothing.

## `workflow_sticky`

One sticky assignment per run. Created in `V7__task_queues.sql`. JPA type `WorkflowStickyEntity`. Not a history event. Not copied onto a child or a continue-as-new run.

**Primary key:** `workflow_instance_id`, which is also a foreign key to `workflow_instance (id)`.

**Check:** `chk_workflow_sticky_timeout` is `schedule_to_start_ms >= 0`.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `workflow_instance_id` | `UUID` | no | | Run. |
| `sticky_queue` | `VARCHAR(128)` | no | | Worker queue, for example `sticky-worker-1`. |
| `seen_event_id` | `BIGINT` | no | | Last history event the worker cached. The next sticky task carries events after this id. |
| `schedule_to_start_ms` | `BIGINT` | no | | Copied from `workflow.matching.sticky-schedule-to-start-ms` when the row is written. |

**Who writes it.** `TaskAttempts.assignSticky` when a workflow-task completion names a sticky queue. `TaskAttempts.forceNormal` deletes it on a cache miss or an expired sticky deadline.

**Who reads it.** `WorkflowExecutor.buildWorkflowTask` when choosing the queue and whether the task is partial.

## `workflow_timer`

One unfired durable timer. Created in `V9__timers.sql`. JPA type `WorkflowTimerEntity`, id class `WorkflowTimerKey`.

**Primary key:** `(workflow_instance_id, started_event_id)`.

**Foreign key:** `workflow_instance_id` references `workflow_instance (id)`.

**Index:** `idx_workflow_timer_fire_at (fire_at)`.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `workflow_instance_id` | `UUID` | no | | Run. |
| `started_event_id` | `BIGINT` | no | | `TIMER_STARTED` event id. |
| `timer_id` | `VARCHAR(128)` | no | | Timer id from the command (`"1"`, `"2"`, …). Compared on replay. |
| `fire_at` | `TIMESTAMPTZ` | no | | Engine `Clock` plus the command duration. Not PostgreSQL `now()`. |

**Who writes it.** `WorkflowExecutor` inserts the row in the same transaction that appends `TIMER_STARTED` (`timers.save`). `applyTimerFired` deletes the row in the same transaction that appends `TIMER_FIRED`. `LinkedExecutions.continueAsNew` deletes every timer for the closing run (`timers.deleteAll`). `WorkflowExecutor.terminate` calls `timers.deleteByWorkflowInstanceId`. A closed run's row is deleted by the owner and not fired.

**Who reads it.** `TimerPoller` via `WorkflowTimerRepository.findByFireAtLessThanEqualOrderByFireAtAsc`, at most `workflow.timer.batch-size` rows. `fireTimer` loads one row by `WorkflowTimerKey`.

## `visibility_task`

One queued list update. Created in `V12__visibility.sql`. `shard_id` added in `V13__shard_ownership.sql`. JPA type `VisibilityTaskEntity`. Not history and not the GET projection.

**Primary key:** `id` (client UUID).

**Unique:** `uq_visibility_task_workflow_event (workflow_id, event_id)`.

**Checks:** `chk_visibility_task_event_id` is `event_id >= 1`. `chk_visibility_task_status` is the same status list as `workflow_instance`, including `CANCELED` and `TERMINATED` (`V15` replaced the `V12` check and kept `CONTINUED_AS_NEW`). `chk_visibility_task_shard_id` is `shard_id >= 0`.

**Indexes:** `idx_visibility_task_due (not_before, id)`. `idx_visibility_task_shard_due (shard_id, not_before, id)`.

No foreign key.

| Column | Type | Null | Default | Meaning | Since |
|---|---|---|---|---|---|
| `id` | `UUID` | no | | Assigned in the engine, not by a sequence. | `V12` |
| `workflow_id` | `UUID` | no | | Run this update describes. | `V12` |
| `event_id` | `BIGINT` | no | | `last_event_id` after the append transaction. | `V12` |
| `workflow_type` | `VARCHAR(64)` | no | | Copied from the instance. | `V12` |
| `status` | `VARCHAR(32)` | no | | Instance status after the append. | `V12` |
| `start_time` | `TIMESTAMPTZ` | no | | Instance `created_at`. | `V12` |
| `close_time` | `TIMESTAMPTZ` | yes | | Set when the status is terminal. | `V12` |
| `task_queue` | `VARCHAR(255)` | yes | | Copied from `workflow_instance.task_queue`. The column is wider than the instance column. | `V12` |
| `parent_workflow_id` | `UUID` | yes | | Set when the run is a child. | `V12` |
| `not_before` | `TIMESTAMPTZ` | no | `now()` | Earliest time the indexer may lock the row. `VisibilityTaskWriter` inserts `Instant.EPOCH`, so the default is not used. `VisibilityIndexer.delay` sets `now() + interval '1 second'` after a failed apply. | `V12` |
| `shard_id` | `INT` | no | | Copied from the instance after the fence. Upgraded rows were set to 0. | `V13` |

The index stores no idempotency key, no input, and no output.

**Who writes it.** `VisibilityTaskWriter` inserts one row per execution touched by the append transaction, in `beforeCommit`, after `ShardOwnership.fence`. A rejected fence rolls the insert back. `VisibilityIndexer` deletes the row in the same transaction as a successful upsert. On a failed apply it updates `not_before` and leaves the row.

**Who reads it.** `VisibilityIndexer.drain` only, and only for shards `ShardOwnership` currently holds.

## `workflow_visibility`

One list row per run. Created in `V12__visibility.sql`. JPA type `WorkflowVisibilityEntity`. The upsert SQL is the constant `VisibilityIndexer.UPSERT`.

**Primary key:** `workflow_id`.

**Checks:** `chk_workflow_visibility_event_id` is `last_event_id >= 1`. `chk_workflow_visibility_status` matches the instance status list (`V15`).

**Indexes:** `idx_workflow_visibility_start (start_time DESC, workflow_id DESC)`. `idx_workflow_visibility_type_status (workflow_type, status, start_time DESC, workflow_id DESC)`.

No foreign key.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `workflow_id` | `UUID` | no | | Run id. |
| `workflow_type` | `VARCHAR(64)` | no | | Searchable type. |
| `status` | `VARCHAR(32)` | no | | Latest applied status. May lag the projection. |
| `start_time` | `TIMESTAMPTZ` | no | | Set on insert from the task. Not updated later. The upsert's `ON CONFLICT` clause does not assign `start_time`. |
| `close_time` | `TIMESTAMPTZ` | yes | | Close time of the newest applied terminal status. |
| `task_queue` | `VARCHAR(255)` | yes | | Copied from the task. |
| `parent_workflow_id` | `UUID` | yes | | Parent of a child run. |
| `last_event_id` | `BIGINT` | no | | Highest applied `event_id`. An update applies only when `workflow_visibility.last_event_id < EXCLUDED.last_event_id`. |

**Who writes it.** `VisibilityIndexer` only. `drain` commits each successful upsert and delete in its own transaction. A failed apply calls `delay`, a second transaction that sets `not_before` to PostgreSQL `now()` plus one second and leaves the row. `scheduled` runs `drain` on the `visibility-` thread. `onReady` runs `drain` on the `ApplicationReadyEvent` thread. Tests can call `apply` directly.

**Who reads it.** `VisibilityQuery.list`, called by `GET /api/v1/workflows`. Any server may list. The read does not take a lease. `pageSize` is 1..100, default `VisibilityQuery.DEFAULT_PAGE_SIZE` (100), capped by `VisibilityQuery.MAX_PAGE_SIZE` (100).

## `shard_lease`

One row per shard. Created in `V13__shard_ownership.sql`. JPA type `ShardLeaseEntity`. `ShardOwnership` is the only writer.

**Primary key:** `shard_id`.

**Checks:** `chk_shard_lease_shard_id` is `shard_id >= 0`. `chk_shard_lease_epoch` is `epoch >= 1`.

No foreign key. No secondary index.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `shard_id` | `INT` | no | | Shard number, from 0 inclusive through `workflow.shard.count` exclusive. |
| `owner_id` | `VARCHAR(128)` | yes | | Server that holds the lease. Null after a graceful release. |
| `epoch` | `BIGINT` | no | | Fencing token. Increases on acquire, steal, or release. A renew does not increase it. Not JPA `@Version`. |
| `leased_until` | `TIMESTAMPTZ` | yes | | Engine `Clock` instant. Null is not a live lease. Equal to the clock is already expired. |

**Who writes it.** `ShardOwnership`. `start` runs the first `leaseTick` on the `@PostConstruct` thread. Later acquire and renew run on `shard-lease-`. `shutdown` releases on the `@PreDestroy` thread, after the renewer has stopped. Any append thread that calls `fence` locks the row for the rest of that transaction. `fence` does not by itself change `epoch`.

**Who reads it.** `ShardOwnership.holds`, `ownsOrPrefers`, and `fence`. HTTP GET, list, and query do not lock it.

## `activity_retry`

Server-side retry and heartbeat state for one `ACTIVITY_SCHEDULED` event. Created in `V15__cancel_heartbeat_retry.sql`. JPA type `ActivityRetryEntity`, id class `ActivityRetryKey`. One row per schedule, not per attempt. Not a history event. Updates do not change `workflow_instance.version`.

**Primary key:** `(workflow_instance_id, scheduled_event_id)`.

**Foreign key:** `workflow_instance_id` references `workflow_instance (id)`.

**Index:** `idx_activity_retry_waiting` on `(workflow_instance_id, next_attempt_at)` WHERE `phase = 'WAITING'`.

**Checks:** `chk_activity_retry_phase` is `IN_FLIGHT` or `WAITING` (`ActivityRetryPhase`). `chk_activity_retry_attempt` is `attempt >= 1`. `chk_activity_retry_maximum_attempts` is `maximum_attempts >= 0`. Zero means no cap.

| Column | Type | Null | Default | Meaning |
|---|---|---|---|---|
| `workflow_instance_id` | `UUID` | no | | Run. |
| `scheduled_event_id` | `BIGINT` | no | | `ACTIVITY_SCHEDULED` event. Stable across attempts. |
| `activity_name` | `VARCHAR(64)` | no | | Same name as the step row. |
| `attempt` | `INT` | no | | Attempt in flight, or the attempt that just failed while `WAITING`. |
| `phase` | `VARCHAR(16)` | no | | `IN_FLIGHT` or `WAITING`. |
| `next_attempt_at` | `TIMESTAMPTZ` | yes | | When `WAITING`, the engine-clock instant the next attempt may be published. Null while `IN_FLIGHT`. |
| `heartbeat_timeout_ms` | `BIGINT` | yes | | Null means no heartbeat deadline. |
| `last_heartbeat_at` | `TIMESTAMPTZ` | yes | | Engine clock of the last heartbeat on this attempt. |
| `heartbeat_details` | `TEXT` | yes | | Last heartbeat details. Copied onto the next attempt. Not logged at INFO. |
| `initial_interval_ms` | `BIGINT` | no | | Delay before the second attempt. |
| `backoff_coefficient` | `DOUBLE PRECISION` | no | | Multiplier, at least 1. |
| `maximum_interval_ms` | `BIGINT` | no | | Cap on one delay. |
| `maximum_attempts` | `INT` | no | | Total attempts including the first. 0 means no cap. A null `RetryPolicy` on the command is stored as one attempt. |
| `non_retryable_types` | `TEXT` | no | | JSON array of error types that stop the schedule. Never null. |
| `last_error` | `TEXT` | yes | | Error text of the attempt that entered `WAITING`. |
| `last_error_type` | `TEXT` | yes | | Error type of that attempt. |
| `start_to_close_ms` | `BIGINT` | yes | | Copied from the schedule command. Null means no start-to-close deadline. |
| `started_at` | `TIMESTAMPTZ` | no | | Engine-clock start of the current in-flight attempt. |

**Who writes it.** `ActivityRetries`, inside the caller's fenced transaction: `open` when the activity is scheduled, `scheduleRetry` on a retryable failure, `recordHeartbeat`, `promote`, `finish` when the final event is appended (the row is deleted), and `deleteAll` on terminate.

**Who reads it.** `WorkflowExecutor` when applying a result, a heartbeat, a timeout, or a promotion. `TimeoutPoller` and `WorkflowExecutor.run` promote a due `WAITING` row only for the shard owner.

## `activity_completion` (worker database)

Created in `worker/src/main/resources/db/worker/V1__activity_completion.sql`. `task_token` added in `V2__activity_completion_task_token.sql`. `error_type` added in `V3__activity_completion_error_type.sql`. JPA type `ActivityCompletionEntity`, id class `ActivityCompletionKey`. The engine database does not contain this table.

Purpose: the worker's record that an attempt already finished. Redelivery of the same key republishes the row and does not call `Activity.execute`.

**Primary key:** `(workflow_id, step_name, attempt)`.

No foreign key. The workflow id is not a key into the engine database. No secondary index. No `@Version`.

| Column | Type | Null | Default | Meaning | Since |
|---|---|---|---|---|---|
| `workflow_id` | `UUID` | no | | Engine run id, stored as a value. | `V1` |
| `step_name` | `VARCHAR(128)` | no | | Activity name. Wider than `workflow_step.name`. | `V1` |
| `attempt` | `INTEGER` | no | | Attempt that finished. | `V1` |
| `success` | `BOOLEAN` | no | | Whether the activity result was a success. | `V1` |
| `output_json` | `TEXT` | yes | | Activity output as text, not `JSONB`. | `V1` |
| `error` | `TEXT` | yes | | Failure text. | `V1` |
| `completed_at` | `TIMESTAMPTZ` | no | `now()` | Database insert time. The entity does not set it (`insertable = false`). | `V1` |
| `task_token` | `VARCHAR(64)` | yes | | Token to echo on republish. Null only for a row written before Phase 15. The engine discards a completion without a token. | `V2` |
| `error_type` | `TEXT` | yes | | Classified failure type for the retry policy. Null means the engine uses `error`. | `V3` |

**Who writes it.** `ActivityIdempotencyStore.record`, on the worker listener thread, after `execute` returns and before the result is published.

**Who reads it.** `ActivityIdempotencyStore.find`, from `TaskListener.onTask`, before `execute`.

## History is the source of truth

From Phase 14 on, a decision is a comparison against `workflow_event`, not a read of `status` that then chooses the next step. `WorkflowHistory` assigns `event_id = last_event_id + 1`, `WorkflowProjection.apply` updates the instance and the step, and both writes commit together. `GET /api/v1/workflows/{id}` reads the projection because replaying on the request thread would put workflow code in the engine. The projection can answer "where is this run" only because every append updated it before commit. A reader never sees an event without the matching status, or a status without the event.

That is why the instance and step rows are allowed to hold extra mutable columns (`deadline_at`, the outstanding workflow task, `cancel_requested`). They are bookkeeping for the pollers and for GET. `CommandMatcher` does not read them to decide whether a command matches. The worker does not read them at all.

Phase 13 wrote the same table and still let the executor decide from the rows. Phase 14 removed that. An open execution admitted by Phase 13 code, with no `WORKFLOW_TASK_SCHEDULED`, is skipped by `RecoveryScanner` with a warning. Drop the local volume when upgrading (`docker compose down -v`). `V13` says the same about rows backfilled to `shard_id` 0.

`@Version` is on `WorkflowInstanceEntity.version` only. Application code does not run `version = version + 1`. Hibernate increments the column when the instance is dirty at flush. Every append dirties `last_event_id`, so each append transaction increases `version` by one. An insert starts at 0 and does not count as an increment. The 201 body is that insert: `PENDING`, `version` 0.

These writes share the append transaction and do not add another increment:

- `task_attempt`, `workflow_sticky`, `workflow_timer`, and `activity_retry` are other rows.
- `shard_lease` is another row. `fence` locks it. A renew on `shard-lease-` is its own transaction and does not touch the instance.
- `visibility_task` is inserted in `beforeCommit` with a client-generated UUID. Inserting it does not flush the dirty instance a second time. `VisibilityIndexer` later writes `workflow_visibility` in a different transaction and never loads `WorkflowInstanceEntity`.

A discarded completion, a heartbeat, a sticky fallback, and a `WAITING` retry append no event. `version` stays where it was. `WorkflowExecutor.heartbeat` and `ActivityRetries.scheduleRetry` are the matching-state examples.

## Why the terminal versions are 11, 3, and 11

`ORDER` schedules five activities with a null retry policy and a null heartbeat timeout, and `OrderWorkflowImpl` does not call `Workflow.getVersion`. Each accepted workflow task and each activity result is its own transaction. The closing command is one more accept. Count only those append transactions. The admit insert is version 0.

### Happy path: `COMPLETED` at 11

| After transaction | `version` | What was appended |
|---|---|---|
| Admit | 0 | `WORKFLOW_ADMITTED`, `WORKFLOW_TASK_SCHEDULED` attempt 1 |
| Accept task | 1 | `WORKFLOW_TASK_COMPLETED`, `ACTIVITY_SCHEDULED` `CREATE_ORDER`. Status becomes `RUNNING`. |
| Activity result | 2 | `ACTIVITY_COMPLETED` `CREATE_ORDER`, `WORKFLOW_TASK_SCHEDULED` |
| Accept task | 3 | `WORKFLOW_TASK_COMPLETED`, `ACTIVITY_SCHEDULED` `RESERVE_INVENTORY` |
| Activity result | 4 | `ACTIVITY_COMPLETED` `RESERVE_INVENTORY`, `WORKFLOW_TASK_SCHEDULED` |
| Accept task | 5 | `WORKFLOW_TASK_COMPLETED`, `ACTIVITY_SCHEDULED` `PROCESS_PAYMENT` |
| Activity result | 6 | `ACTIVITY_COMPLETED` `PROCESS_PAYMENT`, `WORKFLOW_TASK_SCHEDULED` |
| Accept task | 7 | `WORKFLOW_TASK_COMPLETED`, `ACTIVITY_SCHEDULED` `CREATE_SHIPMENT` |
| Activity result | 8 | `ACTIVITY_COMPLETED` `CREATE_SHIPMENT`, `WORKFLOW_TASK_SCHEDULED` |
| Accept task | 9 | `WORKFLOW_TASK_COMPLETED`, `ACTIVITY_SCHEDULED` `SEND_NOTIFICATION` |
| Activity result | 10 | `ACTIVITY_COMPLETED` `SEND_NOTIFICATION`, `WORKFLOW_TASK_SCHEDULED` |
| Accept task | 11 | `WORKFLOW_TASK_COMPLETED`, `WORKFLOW_COMPLETED`. Status `COMPLETED`. `output_json` is the last activity output. |

Five rounds of (accept, then result) are 10. The closing accept is the 11th update. Through Phase 13 the documented happy path was 10, because the last step completion and the instance completion were one transaction. Phase 14 split them. The current code is 11.

Between version 10 and version 11 the instance is `RUNNING` and every forward step is `COMPLETED`. That window is legal. The outstanding workflow task is what closes it. A lost task is republished or retried. It is not a stuck success.

### `failAt=CREATE_ORDER`: `FAILED` at 3

The stub fails the first activity. `OrderWorkflowImpl` has an empty compensation list and throws `WorkflowFailure`.

| After transaction | `version` | What was appended |
|---|---|---|
| Admit | 0 | The admit pair |
| Accept task | 1 | `WORKFLOW_TASK_COMPLETED`, `ACTIVITY_SCHEDULED` `CREATE_ORDER` |
| Activity result | 2 | `ACTIVITY_FAILED`, `WORKFLOW_TASK_SCHEDULED`. The step is `FAILED`. The instance stays `RUNNING`. |
| Accept task | 3 | `WORKFLOW_TASK_COMPLETED`, `WORKFLOW_FAILED`. No compensation row exists, so `WorkflowProjection` sets `FAILED`. `output_json` is null. |

A start-to-close timeout of `CREATE_ORDER` has the same shape: `ACTIVITY_TIMED_OUT` instead of `ACTIVITY_FAILED`, then `FAIL_WORKFLOW`, `FAILED` at 3. The decider sees the timeout as an `ActivityFailure`.

### `failAt=PROCESS_PAYMENT`: `COMPENSATED` at 11

Two forward activities complete. Payment fails. The function compensates reserve, then create, then fails the workflow with the original error.

| After transaction | `version` | What was appended |
|---|---|---|
| Admit | 0 | The admit pair |
| Accept, then result | 1, then 2 | `CREATE_ORDER` scheduled, then completed |
| Accept, then result | 3, then 4 | `RESERVE_INVENTORY` scheduled, then completed |
| Accept, then result | 5, then 6 | `PROCESS_PAYMENT` scheduled, then `ACTIVITY_FAILED` and a new workflow task |
| Accept | 7 | `ACTIVITY_SCHEDULED` `COMPENSATE_RESERVE_INVENTORY`. The new step is inserted. Status becomes `COMPENSATING`. |
| Result | 8 | Compensation `COMPLETED`. The forward `RESERVE_INVENTORY` row becomes `COMPENSATED`. A workflow task is scheduled. |
| Accept | 9 | `ACTIVITY_SCHEDULED` `COMPENSATE_CREATE_ORDER` |
| Result | 10 | That compensation completes. `CREATE_ORDER` becomes `COMPENSATED`. |
| Accept | 11 | `WORKFLOW_FAILED`. Both compensation rows are `COMPLETED`, so the instance status is `COMPENSATED`. `error` is the forward failure. `output_json` stays null. |

Three forward rounds and two compensation rounds are 10 updates. The closing accept is the 11th. A failed compensation would take `WORKFLOW_FAILED` while a compensation row is not `COMPLETED`, and the status would be `FAILED` instead. Remaining compensations are not inserted in advance, so there is no tail of `PENDING` compensation rows after that failure.

A version marker, a timer, or a signal on some other workflow type adds events inside an existing append transaction or as its own append. It does not add a transaction to this ORDER count, because `OrderWorkflowImpl` does not record a marker, sleep, or wait for a signal. Heartbeats and `activity_retry` do not add one either, because ORDER's schedule command carries no retry policy and no heartbeat timeout.

## Matching, timers, retries, visibility, shards, linked runs

**Matching.** Kafka carries the bytes. Postgres remembers which attempt is live. `task_attempt` is that memory. `workflow_sticky` is which worker should see the next decision, and how much history that worker already has. History gained no column in `V7` for the token. That is why Phase 15 did not change the 11 / 3 / 11 counts.

**Timers.** `workflow_timer` exists so `TimerPoller` can find due work without scanning `workflow_event`. The event `TIMER_STARTED` is what replay sees. The row is deleted in the same transaction as `TIMER_FIRED`, so a restart cannot fire a timer twice and cannot lose one that is still unfired. Continue-as-new and terminate delete rows without appending `TIMER_FIRED`.

**Retries and heartbeats.** `activity_retry` holds the policy and the gap between attempts. `ActivityRetries.promote` moves `workflow_step.attempt`, `deadline_at`, `next_attempt_at`, and `heartbeat_deadline_at`. `recordHeartbeat` sets `last_heartbeat_at` and `heartbeat_details`, and sets `heartbeat_deadline_at` only when `heartbeat_timeout_ms` is non-null. History records one final `ACTIVITY_COMPLETED`, `ACTIVITY_FAILED`, or `ACTIVITY_TIMED_OUT`, and that event's `attempt` is the attempt that produced it. A `WAITING` row survives restart and is published by the owner. Promotion sets the phase back to `IN_FLIGHT` in that transaction so the same row is not published twice.

**Visibility.** The list is a third copy, built after commit by `VisibilityIndexer`. It can omit a run or show an older status. `GET` by id does not wait for it. There is no high-water mark: the indexer locks due rows, and a task that commits later is still selected. The upsert ignores an `event_id` that is not greater than `last_event_id`.

**Shards.** `shard_id` on the instance is the authority for later appends. The hash is used only when choosing an id at HTTP start. `shard_lease.epoch` fences a process that still thinks it owns the shard after another process has stolen it. `workflow_event.owner_id` records who appended. Replay ignores it.

**Linked runs.** A child and a continue-as-new run are new `workflow_instance` rows. `V11` added the link columns and the status `CONTINUED_AS_NEW`. The parent event and the new run commit together. The child's idempotency key is `child:` plus parent id, workflow-task event id, and command index (`LinkedExecutions.startChild`). The continued run's key is `can:` plus the closed run id (`LinkedExecutions.continueAsNew`). The new row copies `shard_id` and does not copy `workflow_sticky`. Its `version` starts at 0. The parent's version rises once for that transaction, because the child token is not minted inside the parent's dirty persistence context.

`GET` returns the id you asked for. Walk `continued_workflow_id` yourself. A child result uses `related_workflow_id` equal to the lineage id stored at start, so a child that continued-as-new still completes the same child.

## Database roles

Compose does not run the application as the bootstrap superuser. `docker/postgres/init-engine-roles.sh` creates `workflow_migrator` and `workflow_runtime` and grants them `CONNECT` on the database after `REVOKE CONNECT ON DATABASE ... FROM PUBLIC`. `docker/postgres/init-worker-roles.sh` does the same for `worker_migrator` and `worker_runtime`. Passwords come from the Compose environment (`ENGINE_MIGRATOR_PASSWORD`, `ENGINE_RUNTIME_PASSWORD`, `WORKER_MIGRATOR_PASSWORD`, `WORKER_RUNTIME_PASSWORD`). The demo values are the role names. They are local-only.

`engine/src/main/resources/db/engine-privileges.sql` and `worker/src/main/resources/db/worker-privileges.sql` are not Flyway migrations. Compose mounts them into `docker-entrypoint-initdb.d`. They:

- `REVOKE CREATE ON SCHEMA public FROM PUBLIC`
- `GRANT USAGE, CREATE ON SCHEMA public` to the migrator role
- `GRANT USAGE ON SCHEMA public` to the runtime role
- `ALTER DEFAULT PRIVILEGES FOR ROLE` the migrator, so tables that role creates later grant `SELECT`, `INSERT`, `UPDATE`, `DELETE` to the runtime role
- Grant sequence `USAGE`, `SELECT`, `UPDATE` and function `EXECUTE` the same way

The runtime role does not receive `CREATE` or `DROP`. Default privileges cover tables created after the grant, including `task_attempt`, `workflow_sticky`, `workflow_timer`, `visibility_task`, `workflow_visibility`, `shard_lease`, and `activity_retry`, and they cover columns added later to tables the runtime role can already update (`V11` link columns, `V15` `cancel_requested` and `heartbeat_deadline_at`).

The engine datasource user is `workflow_runtime`. Flyway uses `workflow_migrator` when `SPRING_FLYWAY_USER` is set. The worker process uses `worker_runtime` and `worker_migrator` the same way. `V14` takes back the engine runtime role's privileges on `flyway_schema_history`. The worker has no equivalent migration.

`RuntimeRolePrivilegeTest` and `WorkerRuntimeRolePrivilegeTest` run those privilege files. Other tests still use the Testcontainers superuser.

## `flyway_schema_history`

Flyway creates this table in each database when it migrates. This repository does not declare its columns. On the engine database, `V14__runtime_role_flyway_history.sql` runs `REVOKE ALL PRIVILEGES ON TABLE flyway_schema_history FROM workflow_runtime` when that role exists. The worker database has no matching revoke. Tests that never create `workflow_runtime` skip the revoke.
