# Final system guide

This directory is a standalone guide to the distributed workflow engine in this repository. A strong backend engineer who has never opened the tree should be able to read it and then answer how the system admits work, how history becomes the source of truth, how a worker decides, how Postgres and Kafka are split, and why the design differs from Temporal.

The code is the authority. `docs/architecture.md`, `AGENTS.md`, `engine/code-flow.md`, `docs/production.md`, and the root `README.md` explain decisions. Where those documents and the code disagree, follow the code. Each chapter cites the file that implements the fact it states.

The product is a Temporal-style durable execution engine written in Java 21 and Spring Boot 4.1.1 (`pom.xml`), with PostgreSQL 16 and Kafka as the task carrier. It is one Maven reactor (`com.workflowengine:distributed-workflow-engine:0.1.0-SNAPSHOT`) with four modules: `engine-api`, `workflow-sdk`, `worker`, and `engine`. Phases 1–3, 5–7, and 13–23 are in the tree. Phase 4 was skipped. Phases 8 and 9 are not planned. Phases 10 and 12 are withdrawn. Phase 11 (metrics and tracing beyond the health endpoint and structured logs) is still planned. Namespaces, history retention, extra Compose replicas, Kafka SASL, and CI are described in `docs/production.md` and are not built.

## Who this is for

Read this when you need to work in the code or defend it in an interview. The guide assumes you know Java, Spring, SQL transactions, and the idea of a message broker. It does not assume you know Temporal's service split. Temporal comparisons are included where they make a local choice easier to remember.

Spelling in this guide is US English. The status value `CANCELED` is spelled with one L, matching `WorkflowStatus` in `engine-api/src/main/java/com/workflowengine/api/WorkflowStatus.java`.

## How to read it

**Thirty minutes.** Read [01-overview.md](01-overview.md) from the opening through the ORDER sequence diagram, then the phase table, then the Temporal map. Skim the glossary below for any word the overview uses that you cannot define. Stop. You should be able to draw the process picture and walk one successful ORDER from `POST` to `COMPLETED`.

**Full path.** Read in this order:

1. [01-overview.md](01-overview.md) — what the system is, one ORDER, how the phases stacked, Temporal names.
2. [02-modules-and-code.md](02-modules-and-code.md) — modules, packages, the classes that matter, configuration, threads.
3. [03-data-model.md](03-data-model.md) — every table and column, and why `@Version` ends at 11, 3, or 11.
4. [04-history-and-commands.md](04-history-and-commands.md) — event types, command types, matching, and replay.
5. [05-flows.md](05-flows.md) — admit, decide, activity result, timer, signal, query, child, continue-as-new, cancel, terminate.
6. [06-transport-and-api.md](06-transport-and-api.md) — HTTP routes, status codes, Kafka topics, and the TLS edge.
7. [07-failure-and-recovery.md](07-failure-and-recovery.md) — leftovers, timeouts, retries, heartbeats, fencing, and what a crash leaves behind.
8. [08-decisions.md](08-decisions.md) — the decisions and the refusals, and why each one was made.
9. [09-interview-qa.md](09-interview-qa.md) — questions an interviewer can ask, with answers grounded in the earlier chapters.

For a longer bank of 509 questions (Spring Boot and Java internals, PostgreSQL, Kafka, patterns, deployment, testing, and scaling), see [`../question-bank/`](../question-bank/README.md).

The class-by-class path from `POST /api/v1/workflows` is also drawn in `engine/code-flow.md`. Use that file when you are already in the engine sources and want the next method. Use this guide when you want the whole system.

## Chapters

### [01-overview.md](01-overview.md)

What problem a durable workflow engine solves, and what this repository actually implements. A picture of the client, the Caddy edge, one or more engine processes, PostgreSQL, Kafka, and the worker. The life of one `ORDER` execution in prose and in a sequence diagram. A table of phases 1–23: what each phase added, and which phases were skipped, withdrawn, or left unplanned. A side-by-side map from this project's types onto Temporal's History service, Matching service, Frontend, Worker, SDK, visibility, and shards.

### [02-modules-and-code.md](02-modules-and-code.md)

Why there are four Maven modules and why `engine-api` has no dependencies beyond the JDK. What each package owns. The classes you open first, who calls them, which thread they run on, and which transaction they open. Spring profiles, including the `test` profile types and `failAt`. Configuration keys from the engine and worker `application.yml` files, with the defaults the code uses. The thread model: HTTP, `workflow-`, Kafka listener containers, `workflow-sdk-`, `shard-lease-`, `visibility-`, and the `schedule-` pollers.

### [03-data-model.md](03-data-model.md)

Every table in the engine database and the worker database: purpose, columns, keys, indexes, check constraints, and the Flyway file that created or changed each one. Who writes each table and who reads it. An entity diagram. Why `workflow_event` is the source of truth and `workflow_instance` / `workflow_step` are a projection. The `@Version` counts 11, 3, and 11, transaction by transaction. Matching rows, timers, activity retries, the visibility index, the shard lease, and linked runs. The migrator role versus the runtime role.

### [04-history-and-commands.md](04-history-and-commands.md)

The append-only history and the commands a worker returns. How `CommandMatcher` lines a command up with a recorded command event, what counts as a command event, and what is an external event. How the SDK replays `OrderWorkflowImpl` and parks on an activity, a timer, or a child.

### [05-flows.md](05-flows.md)

The runtime paths: admission, workflow-task publish and completion, activity execution and result, recovery, timeouts, timers, signals, queries, children, continue-as-new, cancel, and terminate. Each path names the transaction boundary and what is published only after commit.

### [06-transport-and-api.md](06-transport-and-api.md)

The HTTP API under `/api/v1`, the status codes, the bearer check, the body limit, and the Kafka topics that carry tasks, results, queries, and heartbeats. How Caddy terminates TLS for the local demo.

### [07-failure-and-recovery.md](07-failure-and-recovery.md)

What "leftover" means, how `RecoveryScanner` and `TimeoutPoller` repair a lost publish or a deadline, how activity retry and heartbeats stay off the history log until the final attempt, and how a stale shard epoch is fenced out.

### [08-decisions.md](08-decisions.md)

The load-bearing choices: admit-then-run, commit-before-invoke, Postgres as the source of truth, Kafka as transport, one worker process, no XA, history over a second state machine, parent and child on one shard, and the production platform that shipped in Phase 22.

### [09-interview-qa.md](09-interview-qa.md)

Questions about durability, exactly-once, version counts, sticky workers, visibility lag, shard fencing, cancellation versus termination, and what this project deliberately does not copy from Temporal. Answers point back at the chapter that holds the detail.

## Glossary

**Workflow.** A type of business process, identified by a string such as `ORDER`. The engine stores the type on `workflow_instance.type`. The decisions for `ORDER` are the Java function `OrderWorkflowImpl` (`worker/src/main/java/com/workflowengine/worker/workflow/OrderWorkflowImpl.java`). `OrderWorkflowDefinition` (`engine/src/main/java/com/workflowengine/definition/OrderWorkflowDefinition.java`) only lays out projection rows and queue names. It does not decide the next step.

**Run.** One `workflow_instance` row and the `workflow_event` rows that belong to that id. Continue-as-new does not reuse the row. It inserts a new run. `lineage_id` ties the chain. `GET /api/v1/workflows/{id}` returns the run you asked for and does not follow `continued_workflow_id`.

**Execution.** The same thing as a run in this codebase: one id, one history. Temporal uses "workflow execution" for the same idea. This guide uses "run" when the distinction from the workflow type matters, and "execution" when quoting the code's language (`workflow_instance_id`, "execution's stored shard").

**History.** The ordered log of what happened to one run, stored in `workflow_event`. Event identity is `(workflow_instance_id, event_id)` with `event_id` starting at 1 (`V5__workflow_event.sql`). Since Phase 14 this log is the source of truth. Replay reads it. The decider does not read the projection to choose the next command.

**Event.** One row in `workflow_event`, whose `event_type` is a `HistoryEventType` (`engine-api/src/main/java/com/workflowengine/api/workflow/HistoryEventType.java`). Command events are written when the engine accepts a worker command. External events (an activity result, a timer firing, a signal, a cancel request, a child result, a terminate) are written because something outside the workflow function happened. Workflow-task events (`WORKFLOW_TASK_SCHEDULED`, `WORKFLOW_TASK_COMPLETED`, `WORKFLOW_TASK_FAILED`, `WORKFLOW_TASK_TIMED_OUT`) record the decision loop itself.

**Command.** One decision the workflow function wants the engine to record, carried as a `WorkflowCommand` whose type is a `WorkflowCommandType` (`engine-api/.../workflow/WorkflowCommandType.java`). The set is `SCHEDULE_ACTIVITY`, `COMPLETE_WORKFLOW`, `FAIL_WORKFLOW`, `START_TIMER`, `RECORD_MARKER`, `START_CHILD_WORKFLOW`, `CONTINUE_AS_NEW`, and `CANCEL_WORKFLOW`. A signal, a timer firing, a cancel request, and a terminate are events. They are not commands.

**Workflow task.** A request that the worker replay history and return commands. At most one is outstanding per run. History identifies it by the `WORKFLOW_TASK_SCHEDULED` event id and the attempt. Phase 15 also binds a random task token in `task_attempt`. The engine publishes it on `workflow.tasks.` plus the queue name after the scheduling transaction commits.

**Activity task.** A request that the worker run one activity attempt. It is a different queue and a different Kafka topic from the workflow task (`activity.tasks.` plus the activity queue). The completion must echo the activity task token. The engine never calls `Activity.execute`.

**Task queue.** A named stream of tasks of one kind. `ORDER` workflow tasks use `order-workflows`. Its activities use `order-activities`. Both constants live on `TaskQueueNames` (`engine-api/src/main/java/com/workflowengine/api/matching/TaskQueueNames.java`). A queue name is at most 128 characters. The topic is the configured prefix plus the queue name (`TaskQueueNames.topic`).

**Task token.** The primary key of one `task_attempt` row: a random UUID string, not derived from the workflow id (`V7__task_queues.sql`). The worker sends it back on the completion. An unknown, stale, or reused token causes the engine to append nothing. Do not log it at INFO.

**Sticky queue.** A workflow-task queue that belongs to one worker (`workflow.worker.sticky-queue`, default `sticky-worker-1` in `worker/src/main/resources/application.yml`). After a workflow task completes, the engine stores that queue and the last history event the worker has seen in `workflow_sticky`. The next workflow task for that same run goes there with only the new events. The worker prepends its cached prefix and replays from the first event. A cache miss or a sticky schedule-to-start deadline sends the same attempt back to the normal queue with the full history and appends nothing.

**Decider / SDK replay.** The worker's `OrderWorkflowDecider` calls `WorkflowRuntime.decide`. That runs a new `OrderWorkflowImpl` on a thread named `workflow-sdk-N` (`ReplayDriver`, pool size `WorkflowRuntime.MAX_WORKFLOW_THREADS`, which is 8). The function runs from the first event every time. An activity stub, `Workflow.sleep`, `Workflow.await`, or a child call parks until history contains the result, or stops at the first command history cannot yet answer. The listener thread waits. It does not run the function. The engine does not depend on `workflow-sdk`.

**Projection.** The current-state rows `workflow_instance` and `workflow_step`. `WorkflowProjection` updates them in the same transaction that appends each event. `GET /api/v1/workflows/{id}` reads the projection. Nothing that decides the next command reads it for that decision.

**Visibility.** The list index in `workflow_visibility`, fed asynchronously from `visibility_task`. `GET /api/v1/workflows` reads it. The list can lag history. It stores no input, no output, and no idempotency key. Indexing does not change `workflow_instance.version`.

**Shard.** An integer partition of history ownership. `workflow.shard.count` defaults to 16 (`engine/src/main/resources/application.yml`). An HTTP start stores `shard_id = floorMod(workflowId.hashCode(), count)` on a shard this process holds. The value is never recomputed. A child or a continue-as-new run copies the parent's stored `shard_id`, which may disagree with the hash of the new id.

**Lease.** One `shard_lease` row: `owner_id`, `epoch`, and `leased_until`. `leased_until` is an engine `Clock` instant. `ShardOwnership.start` takes the first leases on the startup thread (`leaseTick`), then the `shard-lease-` thread renews them and acquires shards that become free. `shutdown` releases them on the `@PreDestroy` thread.

**Epoch.** The fencing token on `shard_lease.epoch`. It starts at 1 and increases when a server acquires, steals, or releases the shard. A renew extends `leased_until` and does not increment `epoch`. It is not JPA `@Version`.

**Fencing.** `ShardOwnership.fence` locks the lease row inside the append transaction and appends only when this process still holds the epoch it acquired for the execution's stored shard. A stale owner rolls the transaction back: no event, no new task token, no visibility task.

**Marker.** A version marker. Workflow code calls `Workflow.getVersion`. When the call extends history, the SDK emits `RECORD_MARKER` and the engine appends `MARKER_RECORDED` in the same workflow-task completion. The change id is stored in `workflow_event.step_name` and the version in `attempt`. `Workflow.DEFAULT_VERSION` is `-1` and means "this history has no marker at the next command position." The deployed `OrderWorkflowImpl` does not call `getVersion`, so ORDER's terminal versions stay 11, 3, and 11.

**Child.** A new run started by `START_CHILD_WORKFLOW`. `LinkedExecutions` appends `CHILD_WORKFLOW_STARTED` on the parent and admits the child in the same Postgres transaction. The child's idempotency key is `child:` plus the parent id, the workflow-task event id, and the command index (`LinkedExecutions`). Parent close policy is abandon: cancel, terminate, and continue-as-new of the parent do not write a cancel or a terminate onto the child.

**Continue-as-new.** Closing this run as `CONTINUED_AS_NEW` and admitting a new run with a new id, the same `lineage_id`, and a history that starts at `WORKFLOW_ADMITTED`. The idempotency key is `can:` plus the closed run id. Unfired `workflow_timer` rows are deleted and are not copied. Signals already recorded stay on the closed run. Stickiness is not copied.

**Signal.** An external event. `POST /api/v1/workflows/{id}/signals/{name}` appends `WORKFLOW_SIGNALED` when this process holds the shard. The JSON body is the payload. The workflow observes it at a yield point (`Workflow.await` and signal handlers). Handlers must not call `Workflow`.

**Query.** A read that replays history on a worker and appends nothing. `POST /api/v1/workflows/{id}/queries/{name}` publishes `workflow.queries.` plus the task queue and waits up to `workflow.query.timeout-ms` (default 3000). It is not `GET`. Any server may run it. It does not take a shard lease.

**Timer.** A durable sleep. `Workflow.sleep` records `START_TIMER`. The engine appends `TIMER_STARTED`, sets `fire_at` from its own `Clock` plus the duration, and inserts `workflow_timer`. `TimerPoller` later appends `TIMER_FIRED` and deletes the row in that same transaction. `TimeoutPoller` is not this timer. It is the activity and workflow-task deadline.

**Heartbeat.** A progress report from a running activity. The worker publishes `ActivityHeartbeat` on `activity.heartbeats`, keyed by the activity task token. The shard owner stores `last_heartbeat_at` and `heartbeat_details` on `activity_retry`. `ActivityRetries.recordHeartbeat` moves `workflow_step.heartbeat_deadline_at` only when `heartbeat_timeout_ms` is non-null. A heartbeat is not a history event and does not change `@Version`. A missed deadline fails the attempt with `HEARTBEAT_TIMEOUT`.

**Retry policy.** The optional `RetryPolicy` on a schedule-activity command: initial interval, backoff coefficient, maximum interval, maximum attempts, and non-retryable error types (`engine-api/.../workflow/RetryPolicy.java`). Null means one attempt, which is what `ORDER` sends. Intermediate failures update `activity_retry` to `WAITING` and append nothing. History records only the final `ACTIVITY_COMPLETED`, `ACTIVITY_FAILED`, or `ACTIVITY_TIMED_OUT`.

**Saga / compensation.** The ORDER failure path inside `OrderWorkflowImpl`: on `ActivityFailure`, run `COMPENSATE_<name>` for each completed forward activity, newest first, then `FAIL_WORKFLOW`. The engine does not interpret a compensation graph. A compensation activity is just another scheduled activity. When `WORKFLOW_FAILED` is applied, the projection is `COMPENSATED` if at least one compensation ran and every compensation row is `COMPLETED`. Otherwise it is `FAILED`.

**Idempotency key.** A required client string, 1 to 128 characters, unique on `uq_workflow_instance_idempotency_key`. `StartWorkflowService` rejects a blank or longer key with `InvalidStartWorkflowException` (HTTP 400). A second `POST` with the same key returns the existing snapshot with HTTP 200 and does not submit the executor again. There is no lookup-by-key API.

**Admit-then-run.** The admit transaction commits the instance as `PENDING` with `version` 0, the forward steps as `PENDING`, `WORKFLOW_ADMITTED`, and the first `WORKFLOW_TASK_SCHEDULED`. HTTP then returns `201` and `Location` with that in-memory snapshot. The request thread does not wait for a worker. Only the insert winner submits `WorkflowExecutor.run`.

**Commit-before-invoke.** Every workflow-state change commits before any activity runs and before any task is published. `Activity.execute` is never inside an open workflow transaction. `StartWorkflowService.start` and `WorkflowExecutor.run` are not `@Transactional` methods that both write state and invoke work.

**Leftover.** An open run whose progress was committed and then the process died or the publish was lost. Examples: instance `PENDING` with a workflow task that was never published, or a step `RUNNING` whose activity result has not been applied. `GET` returns it with HTTP 200. `RecoveryScanner` republishes outstanding work for shards this process holds. Terminal statuses are not leftovers: `COMPLETED`, `FAILED`, `COMPENSATED`, `CONTINUED_AS_NEW`, `CANCELED`, `TERMINATED`.

**`failAt`.** A demo field inside the workflow input JSON. The worker stubs fail the named activity only when `spring.profiles.active` includes `test` (`FailAt`, `FailAtSwitch`, `StubSupport` under `worker/.../activity/`). An unknown name means every stub succeeds. It is not a production kill switch. `failAt=CREATE_ORDER` ends `FAILED` at version 3. `failAt=PROCESS_PAYMENT` ends `COMPENSATED` at version 11.
