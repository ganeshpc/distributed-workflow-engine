# AGENTS.md

Instructions for anyone (human or coding agent) changing this repository.

## GitHub workflow (mandatory)

`main` on GitHub accepts changes **only through pull requests**. Direct commits, direct pushes, force-pushes, and merges to `main` are forbidden.

Coding agents **open a pull request and stop**. The user reviews the PR and merges it. Do not merge, squash-merge, rebase-merge, approve, or enable auto-merge unless the user explicitly asked in that conversation.

Required sequence:

1. Fetch and branch from latest `origin/main`. Do not commit on `main`.
2. Put the work on a feature branch (`docs/…`, `feat/…`, `fix/…`).
3. Push **that branch** (`git push -u origin <branch>`). Never `git push origin main`.
4. Open a PR targeting `main`.
5. Hand the PR URL to the user. Do not merge it.

Also forbidden: deleting `main`, force-pushing `main` or the PR branch after review comments unless the user asked to rewrite, and pushing leftover `execute-plan/*` branches unless asked.

The design contract is `docs/architecture.md`. If code and that document disagree, stop and update the document first. Do not silently change Phase 1 invariants, the REST contract, the schema, or the transaction model.

The product aim is a **production-ready Temporal clone**: event-sourced history, deterministic replay of workflow code, task-queue matching, durable timers, signals, query handlers, and worker SDKs. This repository is that product. It is not a learning exercise and not a side project.

The code through Phase 7 is the current-state core (Conductor / Step Functions / saga shape). History replay, task-queue matching, the Java workflow SDK, timers, signals, queries, version markers, child workflows, the visibility index, shard ownership, the production platform (bearer auth, TLS at the edge, DML-only database roles), cancellation, termination, heartbeats, and per-activity retry have shipped (Phases 13–23). Do not describe Phase 7 as the finished clone.

Honesty labels used in `docs/architecture.md`:

- **Phase 1** — implemented, and later phases changed it. It shipped one process, PostgreSQL, a linear `ORDER` saga, in-process stubs, and REST start/get. It did not auto-resume. Phase 5 removed the in-process invoker. Phase 14 resumes by republishing history. The live rules are the current contract in `docs/architecture.md`.
- **Planned** — later increment. Do not start unless the user asked for that phase.
- **Theoretical** — discussed, and not part of the Temporal-clone destination unless a later revision promotes it.

Current code is Phases 15–23. Phase 22 is the production platform: a bearer token on every `/api/v1` route, TLS terminated at the Compose edge, and a DML-only runtime role. Under that sits Phase 23 (cancellation, termination, activity heartbeats, and per-activity retry) together with Phase 21 shard ownership, Phase 20 (visibility), Phase 19 (child workflows and continue-as-new), Phase 18 version markers, Phase 17 timers, signals, and queries, the Phase 16 SDK, and the Phase 15 delivery path. The SDK runs on the Phase 15 sticky worker path: a sticky task carries only the new events, and the worker replays the cached prefix plus those events. Signal, query, cancel, and terminate require the same bearer token as start and the visibility list. A missing token is 401 and appends nothing. History in `workflow_event` is the source of truth, and `workflow_instance` / `workflow_step` are a projection that `WorkflowProjection` updates in the same transaction as each event. The engine schedules a workflow task on the execution's workflow task queue (`ORDER` uses `order-workflows`, topic `workflow.tasks.order-workflows`). The worker's `OrderWorkflowDecider` asks `WorkflowRuntime` to replay the ORDER saga as the Java function `OrderWorkflowImpl` on a `workflow-sdk-` thread (pool of 8). Activity calls, timer waits, and child calls park until the recorded result is applied, or stop at the first command history does not contain yet. The worker returns every command (`workflow.task.results`) and echoes the task token. `CommandMatcher` appends only commands that match or extend recorded history, and only after this process has fenced the execution's stored shard. A mismatch appends `WORKFLOW_TASK_FAILED` (`NON_DETERMINISTIC`) and a retry, and nothing for the commands. Command events are `ACTIVITY_SCHEDULED`, `TIMER_STARTED` (timer id and duration; the fire time, heartbeat timeout, and retry policy are not compared), `MARKER_RECORDED` (change id in `step_name`, version in `attempt`), `CHILD_WORKFLOW_STARTED` (child type and id), `WORKFLOW_COMPLETED`, `WORKFLOW_FAILED`, `WORKFLOW_CANCELED`, and `WORKFLOW_CONTINUED_AS_NEW`. A marker, a timer, and a child start do not close the run. `Workflow.getVersion` emits a marker only when the next recorded command is that marker or when replay is past recorded commands (it then records `maxSupported`). Replaying history from before the marker emits no command and returns `Workflow.DEFAULT_VERSION` (`-1`), so later commands stay aligned. A version outside `[minSupported, maxSupported]` fails the workflow task with `UNSUPPORTED_VERSION` and does not close the execution. The marker is appended in the same workflow-task completion, so it does not add a `@Version` increment. The deployed ORDER function is still `OrderWorkflowImpl` and does not call `getVersion`, so terminal versions stay 11, 3, and 11. `OrderChange` can deploy `VersionedOrderWorkflow` for a test. An exception that is not `ActivityFailure`, `ChildWorkflowFailure`, `WorkflowFailure`, `ContinueAsNew`, or `CanceledFailure` fails the workflow task (`WORKER_FAILURE`, or `UNSUPPORTED_VERSION` when that is the reason) and does not close the execution. `CanceledFailure` appends `CANCEL_WORKFLOW`. Activities use the activity task queue (`order-activities`, topic `activity.tasks.order-activities`) and `activity.results`. Each outstanding attempt has a random task token in `task_attempt`. A completion whose token is unknown, stale, or reused appends nothing. Do not log the token at INFO. After a workflow-task completion the worker names its sticky queue; the next workflow task for that same run goes there with only the new events. `StickyHistoryCache` (LRU, default 1000 executions) is keyed by run id. It appends those events to the cached prefix, and the SDK replays that full history from the first event, so a marker, a timer, a signal, a cancel request, or a child event in the prefix or in the new events is visible. It does not keep a parked workflow thread. A cache miss, or the sticky schedule-to-start timeout (`workflow.matching.sticky-schedule-to-start-ms`, default 5000, engine clock), republishes the same attempt on the normal queue with full history and appends nothing. That redirect, and task-token minting, run only inside a transaction that has fenced the execution's stored shard. The worker still stores a finished attempt so a redelivery of the same `(workflowId, step, attempt)` publishes the stored result, including the token. Compensation is a try/catch in `OrderWorkflowImpl`. `FAILED`, `COMPENSATED`, `COMPLETED`, `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED` are not retried. After `WORKFLOW_TERMINATED` nothing else is appended. `RecoveryScanner` republishes the outstanding workflow task from history and the matching row, onto the queue that row names, only for a shard this process holds, and a restart of that owner publishes a due `activity_retry` `WAITING` row. `TimeoutPoller` times out activities, including a due heartbeat, and workflow tasks, promotes a due activity retry, and redirects an expired sticky delivery, only for those shards. It is not the durable timer.

Phase 17: `Workflow.sleep` records `START_TIMER`. The engine appends `TIMER_STARTED` with `fire_at` from its `Clock` (never the worker clock) and a `workflow_timer` row (Flyway `V9`). `TimerPoller` appends `TIMER_FIRED` once, deletes that row, and schedules a workflow task when none is outstanding, and only for a stored shard this process owns or prefers. A non-owner leaves the row. A restart of the owner fires a row that is still there and cannot fire it twice. `POST /api/v1/workflows/{id}/signals/{name}` appends `WORKFLOW_SIGNALED` when this process holds the execution's stored shard: 404 unknown, 409 closed when the owner sees it (including `CONTINUED_AS_NEW`), 503 when this process does not hold the shard (nothing is appended and the shard is not acquired), 202 accepted. The JSON body is not logged at INFO. If a workflow task is outstanding, its completion schedules the follow-up so the signal is not lost. `POST /api/v1/workflows/{id}/queries/{name}` publishes `workflow.queries.<queue>` (full history) and waits `workflow.query.timeout-ms` (default 3000). No answer is 504. A publish failure is 503. A query appends nothing, takes no shard lease, and may run on any server. Query results use a per-owner consumer group so the process that is waiting receives the reply. A query of a parent parked on a running child answers from that replay. Query and signal handlers must not call `Workflow`. `TIMER_SIGNAL` is registered on the engine and the worker only when `spring.profiles.active` includes `test`. The engine bean is `TimerSignalWorkflowConfiguration` in main sources, so a deployed engine with that profile admits the type. The worker `test` profile also subscribes to `timer-signal-workflows`.

Phase 19: a child workflow is a new run on that same queue path. `Workflow.executeChild` parks on `START_CHILD_WORKFLOW`. `LinkedExecutions` writes `CHILD_WORKFLOW_STARTED` and admits the child in the same Postgres transaction (not XA), with `task_queue` copied from the child type's definition. The new run stores the parent's `shard_id` and does not recompute it from the new id, so one fence covers the parent event, the new run, both visibility tasks, and a later child-close. A child whose id would hash onto another shard still completes on the parent's owner. The child's task token is minted when that task is first routed for publish, not inside the parent's dirty transaction, so the parent's `@Version` still rises once and the child stays at 0. The smaller run id is locked first when a child close also updates the parent. Parent close policy is abandon, including when Phase 23 cancels or terminates the parent: the child sees no cancel and no terminate and keeps running. Terminate of that parent fences the shared shard once and does not write the child. Continue-as-new closes the run as `CONTINUED_AS_NEW` and admits a new run id on the same shard in that same transaction; `lineage_id` ties the chain, and `GET /api/v1/workflows/{id}` returns that run only (`continuedWorkflowId` / `continuedFromWorkflowId`). The new run's history starts empty. Pending timers are deleted and are not copied. Signals already recorded stay on the closed run and are not copied. Stickiness is not copied, so the new run does not reuse another run's sticky cache entry. The first workflow-task completion moves `PENDING` to `RUNNING` in that transaction even when the task schedules no activity, so a timer-only or signal-only run is not left `PENDING` at version 1. ORDER still schedules its first activity in that same transaction, so its terminal versions stay 11 / 3 / 11. Probe types `PARENT_CHILD`, `CHILD_ECHO`, `CONTINUE_RUN`, `SIGNAL_CONTINUE`, `TIMER_CONTINUE`, and `HOLD_CONTINUE` exist only on the `test` profile and use the `order-workflows` queue.

Phase 20 visibility follows shard ownership. Each append transaction, after the shard fence, writes one `visibility_task` (including `shard_id`) in `beforeCommit`. A linked run's task carries the inherited shard, so the parent's owner indexes the child. `VisibilityIndexer` on the `visibility-` thread drains only tasks for shards this process holds, so two servers do not race, and upserts `workflow_visibility`. The list can lag history. `GET /api/v1/workflows/{id}` is still a point read of the projection. `GET /api/v1/workflows` lists the index (`type`, `status`, `startTimeFrom` inclusive, `startTimeTo` exclusive, `pageSize` 1..100, opaque `nextPageToken`) and does not return input, output, or the idempotency key. The row copies `task_queue` from the instance and `parent_workflow_id` when the run is a child. `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED` are indexed as terminal, with a close time. A child run and a timer-only or signal-only run are indexed the same way. There is no high-water mark: a task that commits later is still applied, and an older `event_id` does not overwrite a newer row. The index does not change `@Version`. `@Version` counts stay 11 / 3 / 11. Schema is `V7__task_queues.sql`, `V9__timers.sql`, `V11__child_and_continue_as_new.sql`, `V12__visibility.sql`, `V13__shard_ownership.sql`, and `V15__cancel_heartbeat_retry.sql`. Flyway's current version is 15, the highest migration present. `V15` keeps `CONTINUED_AS_NEW` in the status check and adds `CANCELED` and `TERMINATED`.

Phase 21 shard ownership: an HTTP start stores `shard_id = floorMod(UUID.hashCode(), workflow.shard.count)` (default 16) and that id is chosen on a shard this process holds. A child or a continue-as-new run copies the parent's stored shard and may disagree with the hash of its own id. A transfer-task outbox was rejected: the parent event and the new run commit in one local transaction, and that transaction can fence only one lease. Splitting them would give up that crash rule. Phase 22 documents more than one replica of an owner and does not turn that on in Compose. A hot parent pins its children and continued runs to its shard. `shard_lease.epoch` is the fencing token. Acquiring, stealing, or releasing a shard increments it. `ShardOwnership.fence`, inside the append transaction, locks that row and appends only when this process still holds the epoch it acquired for the stored shard. A stale owner writes zero events, mints no task token, and leaves no visibility task. Renewal runs on the `shard-lease-` thread using the engine `Clock`; a failed renew drops that shard immediately. Each process uses its own Kafka consumer group (the group id contains `workflow.shard.owner-id`) and acknowledges results for other shards without appending. Heartbeats use that same per-owner group (`workflow-engine-heartbeats-<owner>`). `GET`, a query, and an idempotent `POST` do not append. A signal, cancel, or terminate for a shard this process does not hold is 503. A heartbeat, a heartbeat timeout, and promotion of a `WAITING` `activity_retry` row run only for the owner. Graceful shutdown clears the owner and increments the epoch. Process death leaves the row until `leased_until`. `docker-compose.yml` still runs one engine replica; do not set `replicas > 1` there (Phase 22).

Phase 23: `POST /api/v1/workflows/{id}/cancel` appends `WORKFLOW_CANCEL_REQUESTED` when this process holds the stored shard (202 the first time, 200 when a cancel is already pending, 409 closed including `CONTINUED_AS_NEW` when the owner sees it, 404 unknown, 503 when this process does not hold the shard). The SDK throws `CanceledFailure` at the next activity, sleep, await, or child wait so `OrderWorkflowImpl` can compensate inside `Workflow.runDetached` and close as `CANCELED`. A parent parked on a running child closes and abandons the child. `POST /api/v1/workflows/{id}/terminate` appends `WORKFLOW_TERMINATED` and closes as `TERMINATED` immediately (202, 409 when the owner sees a closed run, 404 unknown, 503 from a non-owner). That transaction fences the stored shard once, deletes `workflow_timer` rows and `activity_retry` rows for that run, and does not write a child that shares the shard. The current run of a continue-as-new chain is addressed by its own id. Heartbeats travel on `activity.heartbeats`, keyed by the activity task token, on the sticky and normal delivery path, and are stored on `activity_retry`, not in history. Only the owner records one and replies. A missed heartbeat fails the attempt with `HEARTBEAT_TIMEOUT` on that owner. A schedule command may carry a `RetryPolicy`. Null means one attempt. The server waits on the engine clock and records only the final activity event, with that attempt number. A `WAITING` retry row survives restart and is published by the owner, not by a server that does not hold the shard. ORDER sends no retry policy and no heartbeat timeout, so versions stay 11 / 3 / 11. The first workflow-task completion still moves `PENDING` to `RUNNING`.

Phase 22 production platform: `ApiKeyAuthFilter` matches the prefix `/api/v1`, so start, get, the visibility list, signals, queries, cancel, and terminate require `Authorization: Bearer`. Tokens come from `workflow.auth.api-keys` (`WORKFLOW_AUTH_API_KEYS`). There is no default. Empty configuration refuses startup. `401` body is `{"error":"Unauthorized"}`. Do not log the credential. `/actuator/health` is open. HTTP tests send `TestCredentials.AUTHORIZATION`. TLS is terminated by Caddy. The engine port is not published. Flyway uses the migrator role when `SPRING_FLYWAY_USER` is set (`workflow_migrator` on the engine database, `worker_migrator` on the worker database). The datasource user is the runtime role and has DML only. `ALTER DEFAULT PRIVILEGES FOR ROLE` the migrator covers tables that role creates, including `task_attempt`, `workflow_sticky`, `workflow_timer`, `visibility_task`, `workflow_visibility`, `shard_lease`, and `activity_retry`, and the child and continue-as-new columns on tables that role can already update. `V14` revokes `workflow_runtime` on `flyway_schema_history` when that role exists. Flyway's current version is 15. The Postgres bootstrap user is `postgres` and is not an application credential. Compose demo passwords and `local-demo-key` are local-only. TLS material comes from `scripts/generate-dev-certs.sh` and is gitignored. Namespaces, retention, archival, extra Compose replicas, CI, and Kafka SASL are design-only in `docs/production.md`.

Phases 15–23 are implemented. There is no later clone phase on this roadmap. Phases 8 and 9 are not planned (Phase 15 and Phase 21 replace them). Phases 10 and 12 are withdrawn. Do not scaffold a designer. `@Version` counts stay 11 / 3 / 11.


---

## Tech stack

| Item | Standard |
|---|---|
| Language | Java 21 (`maven.compiler.release=21`) |
| Build | Maven 3.9+ multi-module aggregator |
| App | Spring Boot **4.1.x** (BOM import; parent is **not** `spring-boot-starter-parent`) |
| Persistence | PostgreSQL 16, Flyway SQL, Spring Data JPA |
| API | REST JSON under `/api/v1` |
| Tests | JUnit Jupiter (managed JUnit 6), AssertJ, Spring Boot Test, Testcontainers 2 PostgreSQL |
| Local infra | `docker-compose.yml` — Postgres, worker Postgres, Kafka, engine, Caddy (TLS), and worker |

Do not add Spring Statemachine, Redis, Elasticsearch, gRPC, or Micrometer dashboards. Kafka is already the task carrier (Phase 5) and stays the carrier after Phase 15 matching. Do not make Kafka the source of truth. Phase 22 adds the Caddy edge proxy. Do not add further Compose services without a phase that asks for them.

---

## Modules and packages

```
distributed-workflow-engine/     aggregator POM; Boot BOM; pluginManagement
  engine-api/                    JDK-only contracts (no Spring, JPA, Jackson, Kafka, Lombok)
  workflow-sdk/                  Deterministic Java workflow SDK. Depends on engine-api only.
  worker/                        One Spring Boot process. Kafka consumer. ORDER workflow function and five stub activities. Own Postgres for finished attempts.
  engine/                        Spring Boot app + orchestration. Publishes tasks, applies results. Must not depend on workflow-sdk.
```

Maven coordinates: `groupId` `com.workflowengine`, version `0.1.0-SNAPSHOT`.

### `engine-api` (`com.workflowengine.api`)

Allowed: JDK types only. JSON travels as `String` (UTF-8 JSON text). Status enums, snapshots, `StartWorkflowCommand`, `Activity`, `ActivityContext`, `ActivityResult`.

Forbidden here: `WorkflowDefinition`, `StepDefinition`, JPA entities, Spring types, Jackson, HTTP DTOs that leak servlet/Jackson types.

A worker module depends on `engine-api` and `workflow-sdk`, never on `engine`. The engine must not depend on `workflow-sdk`.

### `workflow-sdk` (`com.workflowengine.sdk`)

The Phase 16 replay runtime, with Phase 17 timers, signals, and queries, Phase 18 version markers, and Phase 19 child workflows, on the Phase 15 sticky path. Workflow code calls `Workflow.newActivityStub`, `Workflow.sleep`, `Workflow.await`, `Workflow.getVersion`, `Workflow.patched`, `Workflow.executeChild`, and `Workflow.continueAsNew`. `WorkflowRuntime.decide` runs the workflow function on a `workflow-sdk-` thread and returns `WorkflowCommand`s. `ActivityFailure` is a recorded activity failure the function may catch. `ChildWorkflowFailure` is a recorded child failure the parent may catch. `WorkflowFailure` closes the execution. `ContinueAsNew` is an `Error` that closes the run and carries the next run's input. `UnsupportedWorkflowVersion` fails the workflow task and does not close the execution. Any other exception is a worker failure. `WorkflowReplayer` replays a JSON history and throws `NonDeterministicWorkflowException` when the commands are not exactly the recorded ones. Do not add clocks, random values, or I/O on the workflow-thread types. Do not call `UUID.randomUUID` for a child id. The pool size is `WorkflowRuntime.MAX_WORKFLOW_THREADS` (8). The worker's `StickyHistoryCache` stores history only, keyed by run id. A sticky task is expanded to the cached prefix plus the new events before `decide`, and every task still starts the function from the first event of that list, so a marker, a timer, a signal, or a child event in either part is visible. A new run does not reuse another run's entry. `Workflow.sleep` records `START_TIMER` and parks until `TIMER_FIRED`. `Workflow.await` parks with no command. `@SignalMethod` runs at those yield points in history order. `@QueryMethod` runs after that replay and must not call `Workflow`. `Workflow.getVersion` records a version marker when the call extends history and returns the recorded version on replay. A marker does not park the workflow thread. History written before the call returns `Workflow.DEFAULT_VERSION` and emits no command. A version outside the call's range fails the workflow task with `UNSUPPORTED_VERSION` and does not close the execution. A child call parks the same way an activity does. Pending timers are not copied onto a continue-as-new run. Phase 23 throws `CanceledFailure` at an activity, sleep, await, or a child wait whose result is not yet recorded, when `WORKFLOW_CANCEL_REQUESTED` is visible before the next command. `Workflow.runDetached` is the cleanup scope. A running child is abandoned. Heartbeats and retry policies are on the activity command and use the Phase 15 task token.

### `engine` package map

| Package | Owns |
|---|---|
| `com.workflowengine` | `WorkflowEngineApplication` |
| `com.workflowengine.web` | REST adapters only. Not named `.api`. |
| `com.workflowengine.application` | Admission, get, signal, query, cancel, terminate, snapshots, request-thread exceptions |
| `com.workflowengine.domain` / `definition` | Projection layout (forward and compensation names) and registry. Not a decider. |
| `com.workflowengine.history` | `WorkflowHistory` (append, read) and `WorkflowProjection` (event → rows) |
| `com.workflowengine.visibility` | List index and the indexer that feeds it from append transactions. Not history and not the GET projection. |
| `com.workflowengine.worker` (worker module) | One worker process. Workflow-task listener, the ORDER workflow function (`.workflow`), sticky history cache, activity listener and stubs. |
| `com.workflowengine.matching` | Task tokens, sticky assignment (`task_attempt`, `workflow_sticky`), and activity heartbeats and retries (`activity_retry`). Not history. |
| `com.workflowengine.runtime` | `WorkflowExecutor`, `CommandMatcher`, `RecoveryScanner`, `TimeoutPoller`, `TimerPoller`, `QueryDispatcher`, Kafka publisher and listeners |
| `com.workflowengine.shard` | `ShardOwnership`: lease, epoch fence, renew thread. `ShardLeaseEntity`. |
| `com.workflowengine.persistence` | Entities, Spring Data, Flyway-aligned mapping |
| `com.workflowengine.timer` | `workflow_timer` rows. Not history. Deleted when `TIMER_FIRED` is appended, when the run continues as new, or when it is terminated. |
| `com.workflowengine.config` | Boot configuration beans |

Engine `runtime` and `history` classes must not reference `com.workflowengine.worker` or `com.workflowengine.sdk`. They append history, publish tasks, and accept commands. `WorkflowExecutorPackageTest` checks their bytecode; keep it green.

`engine/code-flow.md` draws this path from `POST /api/v1/workflows`. Update that file in the same change as the classes it names. See Changing the system.

Do not create empty `worker*` modules. Modules appear in the PR that first has a class a JVM will load.

---

## Architecture invariants (Phase 1)

These are load-bearing. A PR that violates them is out of spec even if tests are green by accident.

### Product shape

- PostgreSQL is the source of truth for orchestration metadata. Kafka is transport only. It is not the source of truth.
- The engine owns workflow/step lifecycle. It does **not** own orders, inventory, payments, shipments, or notifications.
- Stubs return canned JSON. They do not check stock or talk to a card network. Do not add business tables to the engine schema.
- No XA / two-phase commit. Ever.
- Spelling is `CANCELED` (one L). Phase 23 adds instance `CANCELED` and `TERMINATED`. There is still no `TIMED_OUT` status.

### Admit-then-run

1. The **admit transaction** commits instance `PENDING` + all steps `PENDING`.
2. HTTP may return `201` + `Location` + **the in-memory admit snapshot**. Do not reload after submit. A fast executor must not change the `201` body.
3. Only the INSERT winner submits `WorkflowExecutor.run(id)` on `workflowTaskExecutor`.
4. Idempotent retry (unique violation on `idempotency_key`) returns the existing snapshot and **must not** submit the executor.
5. There is no `?wait=` flag. Clients and tests poll `GET`.

### Commit-before-invoke

Every state transition is its own committed transaction. `Activity.execute` runs with **no** open workflow transaction.

Do **not** put `@Transactional` on `StartWorkflowService.start`, `WorkflowExecutor.run`, or any method that both writes workflow state and invokes an activity.

Fold instance `PENDING→RUNNING` into the transaction that completes the first workflow task, whatever commands that task returns. Do **not** add a separate instance-only `RUNNING` transaction. ORDER schedules its first activity in that same transaction, so the terminal versions stay 11 / 3 / 11.

Since Phase 14 the last activity result and the instance close are two transactions. Instance `RUNNING` with every forward step `COMPLETED` is legal **only** while the closing workflow task is outstanding. Every transaction that appends a result, a signal, or `TIMER_FIRED` must schedule a workflow task when none is outstanding, and a workflow-task completion must schedule a follow-up when one of those events arrived after its scheduled event.

### Workflow tasks (Phase 14)

- History is the source of truth. Only `WorkflowHistory.append` writes events, and every projection change goes through `WorkflowProjection` in that transaction. Nothing that decides reads the projection.
- Every append transaction fences the execution's stored shard, then locks the instance row (`PESSIMISTIC_WRITE`), and appends at least one event. A discarded message appends nothing. A stale epoch appends nothing. A server that does not hold the shard appends nothing. Task-token minting and sticky fallback run in that same fenced transaction.
- At most one workflow task is outstanding. Identity is `(workflowId, scheduledEventId, attempt)`, and since Phase 15 the completion must also present the task token for that attempt. A completion that does not name it, or whose token is unknown, is discarded.
- The worker returns every command from the beginning. Command `i` must match recorded command event `i` (type; activity name; timer id and duration; marker change id and version; child type and id). The timer fire time is not compared. Only the extension is appended. A marker, a timer, and a child start do not close the workflow. Replaying history that has no marker at the next position must not emit one: `Workflow.getVersion` returns `DEFAULT_VERSION` and records nothing, which is how old executions stay aligned. A sticky task carries only the new events; the worker replays the cached prefix plus those events, so a marker, a timer, a signal, or a child event in either part stays at its command position. A rejection (`NON_DETERMINISTIC`, `BAD_COMMAND`, `UNSUPPORTED_VERSION`, `WORKER_FAILURE`) appends `WORKFLOW_TASK_FAILED` plus `WORKFLOW_TASK_SCHEDULED(attempt+1)` and **nothing** for the commands. Rejections never close the execution. `UNSUPPORTED_VERSION` means the recorded version (or `DEFAULT_VERSION` when there is no marker) is outside `[minSupported, maxSupported]`. The detail text is `UNSUPPORTED_VERSION: changeId=<id> version=<n> supported=[<min>,<max>]`.
- Workflow functions and deciders are deterministic: no clock, randomness, I/O, or database. The function runs on a `workflow-sdk-` thread and is given only the task history; that runtime does not read a clock or do I/O either. Tasks are published only after the scheduling transaction commits. An unexpected exception from the function fails the workflow task and does not close the execution.

### Crash contract (Phase 2, Phase 14)

On process death the **recovery scanner** reads history and republishes. Idempotent `200` still must not submit the executor.

| Leftover | Behavior |
|---|---|
| Outstanding workflow task, not published by this process | The owner publishes it on the queue the matching row names (a restart republishes every outstanding task on a shard it holds). A non-owner leaves it. |
| Outstanding workflow task past its deadline | `TimeoutPoller` appends `WORKFLOW_TASK_TIMED_OUT` and a retry with the next attempt. |
| Step `RUNNING`, `activity_retry` `IN_FLIGHT`, deadline still in the future, `next_attempt_at` due | Republish that activity at the same `attempt` and token. Do not invoke inside the engine. Do not append. |
| Step `RUNNING`, `activity_retry` `WAITING`, `next_attempt_at` due | The owner publishes the next attempt with a new token. Do not append. The row survives restart. A non-owner leaves it `WAITING`. `@Version` does not change. |
| Step `RUNNING`, `deadline_at` due | Fail the attempt with `TIMED_OUT`. If the activity's retry policy allows another attempt, schedule it and append nothing. Otherwise append `ACTIVITY_TIMED_OUT` with the final attempt. Do not invoke. |
| Step `RUNNING`, `heartbeat_deadline_at` due | The owner treats it as a deadline, with error `HEARTBEAT_TIMEOUT`. A non-owner does not write it. |
| Instance `FAILED` / `COMPENSATED` / `COMPLETED` / `CONTINUED_AS_NEW` / `CANCELED` / `TERMINATED` | Leave terminal. Do not retry. There is no `TIMED_OUT` enum value. After `WORKFLOW_TERMINATED` is committed, nothing else is appended. |
| Open execution with no workflow-task history (admitted by Phase 13 code) | Skip with WARN. |
| Sticky delivery past its schedule-to-start deadline, or a worker cache miss | Republish the same attempt on the normal queue with full history. Append nothing. |
| Unfired row in `workflow_timer` | The owner of that execution's stored shard appends `TIMER_FIRED` once, deletes the row, and schedules a workflow task when none is outstanding. A non-owner leaves the row. |

### Timeouts (Phase 3, Phase 14)

- The activity timeout travels on the schedule command (`ORDER`: `OrderWorkflow.ACTIVITY_TIMEOUT`, 5 minutes, re-exported as `OrderWorkflowDecider.ACTIVITY_TIMEOUT`). The projection sets `workflow_step.deadline_at` from the engine `Clock`. `started_at` stays PostgreSQL `now()`.
- The workflow-task deadline is the dispatch time plus `workflow.workflow-task.timeout-ms`. Retries after attempt 1 wait an exponential backoff.
- `TimeoutPoller` writes the timeout transaction. It does not submit `WorkflowDispatcher`.
- Do not interrupt the activity thread. A result after the timeout commit is discarded.

Same-process double-submit is prevented by `WorkflowDispatcher`'s inflight set. Activity retry is the `RetryPolicy` on the schedule command (Phase 23). A null policy is one attempt. The server does not append the attempts it retries. The workflow-task retry backoff is a separate clock and is unchanged.

### Optimistic locking

JPA `@Version` on `WorkflowInstanceEntity.version` is the **only** incrementer. Do not write `version = version + 1` in SQL or `@Modifying` queries.

Every append transaction changes `last_event_id`, so `@Version` rises by exactly one per transaction. Happy-path terminal `version == 11`; `failAt=CREATE_ORDER` ends `FAILED` at 3; `failAt=PROCESS_PAYMENT` ends `COMPENSATED` at 11. Tests must assert these. The visibility task inserted in that transaction must not add another increment: its id is client-generated and the insert is deferred to `beforeCommit`.

### Inter-step I/O

- Every activity receives `workflowInputJson` re-serialized from instance `input_json` (same JSON **value** for every step). Not the raw HTTP bytes.
- `stepInputJson` is always `null`. Step `input_json` stays SQL `NULL`.
- Do not chain step N-1 `output_json` into step N.
- On instance `COMPLETED`, `output_json` is the `WORKFLOW_COMPLETED` payload (the workflow function's return value). For `ORDER` that is the last step's output; a run with no activities completes with a payload and no step rows. On `FAILED` / in-flight, instance `output_json` is `null`.

### Identity and idempotency

- Server-generated workflow UUID. Not a client business id.
- `idempotencyKey` is required, 1..128 characters. Missing/blank/too long → `400`.
- Unique index `uq_workflow_instance_idempotency_key`. Concurrent POSTs: one INSERT wins and submits once; loser reloads and returns `200`.

### Activity port

The worker's invoker is local to that process. Lookup miss → `ActivityResult(false, null, "UNKNOWN_ACTIVITY:" + stepName)`. `Activity.execute` throwing → `ACTIVITY_EXCEPTION:…`. Neither throws to the listener. The engine does not block on the worker. A producer `get` waits only for the broker ack.

`failAt` is honored only when the worker's `spring.profiles.active=test`.

`failAt` is a demo backdoor on stubs only. Unknown `failAt` → all steps succeed. Future workers ignore it unless `spring.profiles.active=test`.

### Executor-thread vs request-thread failures

| Where | What | Client sees |
|---|---|---|
| Request thread (POST/GET) | Missing credential, validation, admit transaction, unique-violation reload, GET load, no shard held | `401` / `400` / `404` / `413` / `503` / `500`. Generic body. **No SQL.** `401` is written by `ApiKeyAuthFilter` before the controller. |
| Executor / `TaskExecutor` thread | Persistence, `@Version` conflict, unexpected transition failure | Log ERROR with `workflowId`. **Stop.** Do not retry the activity. Do not mark the step `FAILED`. Subsequent `GET` is `200` with the leftover. |

---

## REST surface (Phase 1)

Base path `/api/v1`. JSON. Bearer API key required (`Authorization: Bearer`). `/actuator/health` stays open. The Compose edge binds to localhost.

| Method | Path | Contract |
|---|---|---|
| `POST` | `/api/v1/workflows` | Admit. `201` + `Location: /api/v1/workflows/{id}` + admit body, or `200` existing snapshot |
| `GET` | `/api/v1/workflows/{id}` | Snapshot, steps `ORDER BY position`. Point read of the projection. |
| `GET` | `/api/v1/workflows` | Visibility list. Filters `type`, `status`, `startTimeFrom` (inclusive), `startTimeTo` (exclusive). `pageSize` 1..100 (default 100). Opaque `nextPageToken`. No input, output, or idempotency key. A child row includes `parentWorkflowId`. May lag `GET` by id. |
| `POST` | `/api/v1/workflows/{id}/signals/{name}` | JSON body. `202` appended when this process holds the execution's stored shard. `404` unknown id. `409` closed, including `CONTINUED_AS_NEW`, when the owner sees it. `503` when this process does not hold the shard; nothing is appended and the shard is not acquired. |
| `POST` | `/api/v1/workflows/{id}/queries/{name}` | Optional JSON body. `200` `{"result":...}` from a replay. Appends nothing. `504` when no worker answers within `workflow.query.timeout-ms`. `503` when the query cannot be published. |
| `POST` | `/api/v1/workflows/{id}/cancel` | No body. `202` when this process holds the shard and appends `WORKFLOW_CANCEL_REQUESTED`. `200` when a cancel is already pending and the owner handles it. `404` unknown. `409` closed, including `CONTINUED_AS_NEW`, when the owner sees it. `503` when this process does not hold the shard; nothing is appended. |
| `POST` | `/api/v1/workflows/{id}/terminate` | No body. `202` when this process holds the shard and appends `WORKFLOW_TERMINATED`. `404` unknown. `409` closed, including `CONTINUED_AS_NEW`, when the owner sees it. `503` when this process does not hold the shard. A running child on the same shard is left running. |

Phase 1 did not have a list, a signal, or a query. Phase 17 adds signal and query. Phase 20 adds `GET /api/v1/workflows`. Phase 23 adds cancel and terminate. Do not add GET-by-key or `?wait=`. A bad list filter or token is `400` with the generic body. `GET` by id stays the projection.

`201` body: `status=PENDING`, `version=0`, `currentStep=null`, five `PENDING` steps, `output=null`. Tests must not accept an already-advanced `201`.

Payload limit **65536 bytes** via servlet `Filter` on `/api/` POST/PUT/PATCH. `Content-Length` too large or counted bytes overflowing → `413`. Do not rely on Tomcat multipart/file settings.

Actuator: expose **`health` only**. Do not enable `env`, `heapdump`, `beans`, or `configprops`.

Error bodies are generic (`Bad Request`, `Unauthorized`, `Forbidden`, `Not Found`, `Conflict`, `Payload Too Large`, `Service Unavailable`, `Gateway Timeout`, `Internal Server Error`). Never include SQLSTATE, SQL text, connection strings, stack traces, or credentials. Do not log a signal or query payload at INFO. `Forbidden` is the body a later authorization check must use. Phase 22 keys are full access, so requests that fail the bearer check are `401`.

---

## Persistence

- Flyway SQL under `engine/src/main/resources/db/migration/`. `spring.jpa.hibernate.ddl-auto=none`.
- JSON payloads are `JSONB`. Row timestamps such as `created_at` are `TIMESTAMPTZ`, assigned by PostgreSQL. Map those with Hibernate `@Generated` / `insertable=false, updatable=false`. Tests must not assert equality with `Instant.now()` from the JVM. Phase 17 `fire_at` on `workflow_event` and `workflow_timer` is the engine `Clock`, not PostgreSQL `now()`.
- Step order is `workflow_step.position`. Names are not an order. Do not `ORDER BY started_at`.
- `workflow_event` is append-only and is written only in the transition transaction that updates the projection. Do not update or delete those rows.
- Do not add a `TIMED_OUT` status. A start-to-close timeout on the last allowed attempt is recorded as `ACTIVITY_TIMED_OUT` with error `TIMED_OUT` (column `deadline_at`); earlier attempts are retried by policy without an event (Phase 23). Phase 23 records a missed heartbeat as `HEARTBEAT_TIMEOUT` and adds instance statuses `CANCELED` and `TERMINATED` (`V15`). `COMPENSATING` / `COMPENSATED` have been in the schema since Phase 7. `CONTINUED_AS_NEW` has been in the schema since Phase 19. `V15` must keep it.
- Schema PRs after Phase 1 are expand/contract if rows exist that matter.

New migrations: `V{n}__{snake_description}.sql`. Never edit an applied `V1__init.sql` once this database has been used beyond a disposable laptop drop. Phase 22 database roles are created by the Compose init scripts, not by Flyway. `V14` only revokes `workflow_runtime` on `flyway_schema_history`.

---

## Java and Spring style

- Match existing code: 4-space indent, K&R braces, no wildcard imports except JUnit/MockMvc static imports in tests.
- **`engine-api` is the only JDK-only module.** Every other module uses Lombok and the other standard libraries in the next section. Do not copy the `engine-api` style into `engine`, `worker`, or a later module.
- JPA entities: `@Getter` `@Setter` `@NoArgsConstructor`. Never `@Data` or `@EqualsAndHashCode` (identity is the UUID). DB-generated timestamps use `@Setter(AccessLevel.NONE)`.
- Logging: `@Slf4j`. Do not declare `LoggerFactory` by hand outside `engine-api`.
- Simple constructor injection: `@RequiredArgsConstructor` on `final` fields. Keep an explicit constructor when it wraps `TransactionTemplate` or validates uniqueness at construction (`StartWorkflowService`, `WorkflowExecutor`, registries).
- Constructor injection only. No field `@Autowired`. No setter injection.
- Prefer `record` for immutable values (commands, snapshots, results, HTTP JSON records). JPA entities stay mutable classes. Lombok does not replace records.
- Jackson 3 (`tools.jackson.*`) in every module except `engine-api`. Annotations stay `com.fasterxml.jackson.annotation` if you add them. Do not import `com.fasterxml.jackson.databind`.

### Standard libraries (every module except `engine-api`)

`engine-api` stays a plain JDK jar: no Lombok, Spring, JPA, Jackson, or Kafka. Every other module uses the libraries this repository already chose. Do not hand-write a replacement.

| Need | Use |
|---|---|
| Getters, setters, constructors, loggers | Lombok: `@Getter`, `@Setter`, `@NoArgsConstructor`, `@RequiredArgsConstructor`, `@Slf4j`. Never `@Data` or `@EqualsAndHashCode`. Do not write those members by hand. |
| JSON | Jackson 3 (`tools.jackson.*`). Do not write a JSON parser or codec. |
| Kafka task and result values | The `engine-api` records themselves. Spring Kafka `JacksonJsonSerializer` and `JacksonJsonDeserializer` (Jackson 3). Do not use the deprecated Jackson 2 `JsonSerializer` / `JsonDeserializer`. Do not build a field map and then turn it into a string. |
| Persistence | Spring Data JPA and Flyway. Do not hand-roll a JDBC client for workflow state. |
| Logging | SLF4J through `@Slf4j`. Do not use `System.out`, `System.err`, or `LoggerFactory`. |
| HTTP | `spring-boot-starter-webmvc` and the existing controller records. Do not add a second web stack. |
| Tests | JUnit Jupiter, AssertJ, Spring Boot test starters, Testcontainers. Do not mock PostgreSQL for state-machine tests. |

A new module follows this table on the day it is created. `engine-api` is the exception, and it stays the exception.

- Web starter is `spring-boot-starter-webmvc` (not `spring-boot-starter-web`). Flyway is `spring-boot-starter-flyway`. Tests use the matching `*-test` starters and Testcontainers 2 artifacts (`testcontainers-postgresql`, `testcontainers-junit-jupiter`).
- `final` on fields that are not reassigned. Do not make entities `final` in a way that breaks Hibernate proxies if proxies appear later; current entities are concrete with no lazy-to-one graphs that require that.
- Java 21 language is fine (records, text blocks, pattern matching for instanceof). Do not use preview features.
- Do not use `System.out` / `System.err`. Use SLF4J.
- Do not swallow exceptions empty. Request-thread mapping and invoker catch-and-convert are explicit, documented contracts.
- Checked exceptions: do not put them on `Activity.execute`. Runtime failures are converted by the invoker.
- Collections: never return `null` lists; use empty lists. Snapshot `steps` are ordered by `position`.
- `Optional` is for repository `find*` misses, not for every field.
- Do not use Spring Statemachine. The state machine is the tables plus `WorkflowExecutor`.
- Keep methods small enough that one unit of work is obvious. A method that opens a workflow transaction must not invoke an activity.
- New Spring `@Bean` / `@Component` types need a reason. Do not add unused configuration.

### Naming

- Types: `UpperCamelCase`. Methods/fields: `lowerCamelCase`. Constants: `UPPER_SNAKE`.
- Packages: `com.workflowengine.{layer}`.
- HTTP records in `web`: `StartWorkflowRequest`, `WorkflowResponse`, `StepResponse`, `WorkflowListResponse`, `WorkflowListItem`, `ErrorResponse`.
- Domain snapshots in `engine-api`: `WorkflowSnapshot`, `StepSnapshot`.
- Status enums: `PENDING`, `RUNNING`, `COMPLETED`, `FAILED`, plus instance `COMPENSATING` / `COMPENSATED`, instance `CONTINUED_AS_NEW` (Phase 19), instance `CANCELED` / `TERMINATED` (Phase 23), and forward-step `COMPENSATED`.
- Step names and workflow type `ORDER` are identifiers; do not rename them without a `definition_version` policy.

### Imports and dependencies

- `engine-api/pom.xml` has **no** dependencies beyond the JDK.
- Every other module may use Jackson 3 where it reads or writes JSON, including Kafka values. Spring Kafka serializes `ActivityContext` and `ActivityCompletion`. Persistence still stores JSON as `String` + `jsonb` casts. `engine-api` does not depend on Jackson.
- Do not add a dependency that the matching phase does not need.

---

## Javadoc (mandatory)

Javadoc is **mandatory** for all production and test support types this project keeps. A new person who has not read the PR history must be able to understand a type from its Javadoc plus `docs/architecture.md`.

If you add or edit a type, you write or update its Javadoc in the same change. Do not leave a touched file undocumented. Do not "fix later".

### What must be documented

| Surface | Required |
|---|---|
| Every class, interface, enum, record, annotation | Type-level Javadoc |
| Every enum constant | Constant Javadoc |
| Every public and protected constructor, method, and field | Member Javadoc |
| Record components | `@param` on the record (or compact canonical constructor) |
| Private methods/fields | Javadoc when they encode a transaction boundary, concurrency rule, leftover/crash behavior, or a non-obvious invariant |
| Each package that introduces a concept | `package-info.java` |

Test methods may use a one-line Javadoc or a method name that states the scenario; test **fixtures**, hooks, and support types (`ActivityBlockHook`, `WorkflowAwait`, counters) follow the same type-level rules as production code.

Lombok-generated members (`@Getter`/`@Setter`/`@RequiredArgsConstructor`/`@Slf4j` `log`) do not get handwritten Javadoc. Document the field or the type instead.

### Type-level Javadoc must include

Write complete sentences. Do not restate the class name. Cover all of the following when they apply; if one does not apply, say so briefly (for example "Not thread-safe; request-scoped" or "No special failure handling beyond letting exceptions propagate to `RestExceptionHandler`").

1. **What the type represents or is responsible for.** One or two sentences. Be precise about the boundary (HTTP adapter vs admission vs executor vs persistence vs stub).
2. **Role in the architecture** when that is not obvious from the package. Name the collaborators and the direction of the dependency. Point to the phase when the type is a seam a later phase replaced (`failAt` is test-profile only).
3. **Important invariants or lifecycle behavior.** Examples: admit snapshot must remain `PENDING`/`version=0`; `@Version` is the only incrementer; step `position` is order; `output_json` is copied only on instance `COMPLETED`; a lost task is republished by `RecoveryScanner` for a shard this process holds.
4. **Important concurrency or thread-safety characteristics.** Which thread runs it (Tomcat request, `workflow-` executor, later scanner). Whether two threads may touch the same instance. What the unique-key and `@Version` races mean. Whether the type is immutable, request-scoped, or a process-wide singleton.
5. **Important failure or error-handling behavior.** What it returns vs throws. Request-thread HTTP mapping vs executor-thread log-and-stop. Invoker never throws for stub/business failure. Unique-violation reload. Generic error bodies.

### Concepts must be documented where they are introduced

When a type or package introduces a project concept, the Javadoc (type, `package-info.java`, or both) must define it in place. Do not assume the reader already knows these terms. Concepts that already exist and must stay defined at their introduction site:

| Concept | Introduce / keep defined at |
|---|---|
| Admit-then-run | `StartWorkflowService`, `WorkflowController` |
| Commit-before-invoke / unit of work | `WorkflowExecutor` |
| Idempotent admission | `StartWorkflowService`, unique index on `idempotency_key` |
| Leftover (`PENDING` never-started, `RUNNING` mid-step) | `WorkflowExecutor`, Phase 1 crash contract |
| `@Version` / optimistic concurrency | `WorkflowInstanceEntity` |
| Worker activity invoke | `WorkerActivityInvoker`. The Phase 1 in-process invoker is gone. |
| `failAt` demo failure injection | stub package / `StubSupport` |
| Admit snapshot vs polled `GET` | `WorkflowController`, `AdmissionResult` |
| Visibility index (list that can lag history; not the projection) | `VisibilityTaskWriter`, `VisibilityIndexer`, `package-info` in `com.workflowengine.visibility` |
| Engine metadata consistency vs business saga eventual consistency | `docs/architecture.md` and engine `package-info` / application types as touched |
| Workflow function, activity stub, replay park | `com.workflowengine.sdk` package-info, `Workflow`, `WorkflowRuntime` |
| Durable timer | `workflow_timer`, `TimerPoller`, `Workflow.sleep` |
| Signal | `SignalWorkflowService`, `Workflow.await`, `@SignalMethod` |
| Query handler | `QueryWorkflowService`, `QueryTaskListener`, `@QueryMethod` |
| Version marker (`getVersion`, `DEFAULT_VERSION`) | `Workflow`, `MarkerAttributes`, `CommandMatcher` |
| Task token and sticky history | `TaskAttempts`, `WorkflowTask`, `StickyHistoryCache` |
| Child workflow, continue-as-new, abandon | `LinkedExecutions`, `Workflow.executeChild`, `Workflow.continueAsNew` |
| Cancellation | `CancelWorkflowService`, `CanceledFailure`, `Workflow.runDetached` |
| Termination | `TerminateWorkflowService`, `WORKFLOW_TERMINATED` |
| Activity heartbeat | `ActivityHeartbeats`, `activity_retry.last_heartbeat_at` |
| Activity retry policy | `RetryPolicy`, `ActivityRetries` |
| Shard, lease, epoch (fencing token) | `ShardOwnership`, `shard_lease` |
| Bearer API key | `ApiKeyAuthFilter`, `ApiKeyAuthProperties` |

When you add a new concept (retry policy, `next_attempt_at`, outbox, compensation, `SKIP LOCKED`, …), define it in Javadoc at the first type that implements it, not only in the design doc.

### Method, constructor, and field Javadoc

- First sentence is a summary that can stand in an index (end with a period).
- `@param` every parameter: meaning, units, nullability, allowed range (for example idempotency key 1..128).
- `@return` what the caller gets, including nullability and admit snapshot vs current snapshot.
- `@throws` every declared or documented unchecked exception the caller must handle (`InvalidStartWorkflowException`, `WorkflowNotFoundException`, `PayloadTooLargeException`).
- Document side effects: which named transaction commits, whether the executor is submitted, whether `attempt` increments, whether a stub is invoked.
- Document thread: "runs on the HTTP request thread" vs "runs on `workflowTaskExecutor`" vs "must be called with no open workflow transaction".
- Use `{@code …}` for types, method names, JSON fields, SQL identifiers, and status values.
- Use `@implNote` for implementation constraints (do not reload after submit; do not catch `Exception` on the executor and convert to step `FAILED`).
- Use `@apiNote` for caller-facing warnings (`201` is not terminal; a lost task is republished, it is not left stuck the way Phase 1 left it).
- Do not write Javadoc that only repeats the identifier (`/** The id. */`). If there is nothing to add, the member is probably in the wrong place or should be documented as part of the type.

### Style

- HTML Javadoc tags: `<p>`, `<ul>/<li>`, `{@code}`, `{@link}`, `{@literal}`.
- `{@link}` to collaborators the reader should open next. Do not `{@link}` every type in the signature.
- Do not paste stack traces, SQL, secrets, or full example payloads with PII.
- Do not put PR numbers or "added in this commit" in Javadoc. Use phase labels.
- Keep Javadoc in sync with behavior. A wrong comment is a bug.
- English, complete sentences, US spelling except `CANCELED` as specified.

### Example shape (illustrative)

```java
/**
 * Persists a new ORDER instance and submits in-process execution after commit.
 *
 * <p>This is the Phase 1 admission service: it is the only writer that creates
 * rows, and the only place that may submit {@link WorkflowExecutor}. HTTP adapters
 * in {@code com.workflowengine.web} call this type; they do not talk to the
 * executor or repositories directly.
 *
 * <p>Invariant: the admit transaction inserts the instance as {@code PENDING}, {@code version = 0},
 * {@code current_step} null, and every step {@code PENDING}. The returned snapshot
 * is that admit aggregate. Callers must not reload it after submit.
 *
 * <p>Concurrency: many request threads may call {@link #start} at once. Concurrent
 * posts with the same idempotency key serialize on
 * {@code uq_workflow_instance_idempotency_key}. Only the INSERT winner submits
 * the executor. This type is a Spring singleton; it holds no per-request state.
 *
 * <p>Failure handling: validation failures throw
 * {@link InvalidStartWorkflowException} (HTTP 400). Unique-key conflict reloads
 * the existing row and returns {@code created = false} without submitting.
 * Executor-thread failures after a successful admit are not reported on this
 * call; clients poll GET.
 */
```

---

## Logging and observability

Structured logs (key=value) on admit, each step transition, complete, and fail.

Required fields: `workflowId`, `type`, `step`, `attempt`, `status`, `version`.

- INFO: lifecycle transitions. Do not log full `input_json` / `output_json` at INFO (PII). Do not log a task token at INFO.
- DEBUG: stub output if needed.
- ERROR: executor-thread infrastructure failures, unexpected request-thread errors.
- WARN: database unreachable on the request thread (`503`), and a rejected API key (`401`) with `path` and `reason` only. Never log the credential.

No Prometheus, Jaeger, ELK, or Zipkin in Compose until Phase 11.

---

## Testing

- JUnit Jupiter. AssertJ. Testcontainers 2 `postgres:16` (`org.testcontainers.postgresql.PostgreSQLContainer`) with `@ServiceConnection` for persistence and API tests.
- Kafka delivery tests use Testcontainers. Do not mock the broker for those tests.
- Do not mock PostgreSQL for state-machine tests. The point is committed visibility.
- Do not use `Instant.now()` equality against DB timestamps.
- Do not `assertEquals` snapshot JSON against the raw POST body (JSONB re-serializes).
- `201` tests must pin the **admit snapshot**: `PENDING`, `version=0`, `currentStep=null`, all steps `PENDING`. Prove it with a blocked first stub while POST returns.
- Poll `GET` (or repository load) until terminal with a ~5s timeout. Happy path: five `COMPLETED` in position order, `attempt = 1`, `version = 11`, `currentStep = SEND_NOTIFICATION`, instance output equals last step output.
- `failAt=PROCESS_PAYMENT` and `failAt=CREATE_ORDER` plus unknown `failAt` are required scenarios when changing the executor or stubs.
- Durability / recovery: block inside the worker `execute`; a **second DB connection** must see `RUNNING`. A **new** engine context against the same database republishes that task at the same `attempt`. The in-flight call stores the completion before that republish is read, so the stub count does not increase, and the saga still finishes at `attempt` 1. Inserting a `RUNNING` row by hand is not a substitute. A `FAILED` instance must not be retried after restart.
- Activity idempotency: after the worker has committed the attempt, a second delivery of the same task does not increment the stub counter and publishes the stored result. Prove it with Testcontainers Kafka, including a new worker process against the same worker database.
- Timeout: move the engine `Clock` (do not `Thread.sleep` for the deadline). An in-flight step past `deadline_at` becomes `FAILED` with error `TIMED_OUT` and a late success must not overwrite it. A restarted process past `deadline_at` must not invoke again. An unanswered workflow task past its deadline is retried with the next attempt and the late answer appends nothing.
- Workflow tasks: a non-deterministic command fails the task and appends no command event; replaying each recorded prefix through the decider must reproduce the appended commands; a workflow task lost before publish is recovered by a restarted engine. `WorkflowReplayer` must reproduce a recorded ORDER history resource exactly, and a workflow that schedules a different activity first must fail with `NON_DETERMINISTIC`. An unexpected exception in the workflow function fails the task and leaves the execution open. A completion without the live task token appends nothing. A sticky task carries only the new events; the worker replays the cached prefix plus those events through the SDK, including a version marker, a timer, a signal, or a child event in either part. A cache miss or an expired sticky deadline redirects the same attempt to the normal queue with full history and appends nothing. A new run id does not reuse another run's sticky cache entry. The first workflow-task completion moves `PENDING` to `RUNNING` even when it schedules no activity, at version 1, and ORDER versions stay 11 / 3 / 11.
- Timers, signals, and queries: a workflow that sleeps completes only after the engine clock passes `fire_at`, and history contains `TIMER_STARTED` then `TIMER_FIRED`. A timer row survives a new engine context on the same database and fires once, and only on the owner of that execution's stored shard. A non-owner does not append `TIMER_FIRED` and does not delete the row. A signal sent while a workflow task is outstanding is visible to the workflow after that task completes. A signal to a completed or `CONTINUED_AS_NEW` execution is `409` when the owner handles it; an unknown id is `404`; a signal to a shard this process does not hold is `503` and appends nothing. A query returns replayed state from any server and does not change the `workflow_event` count, including a query of a parent whose child is still running. No worker on the query topic returns `504` within `workflow.query.timeout-ms`. A recorded timer-and-signal history replays to the same commands. A history that also contains a marker and a child replays to the same commands. Move the engine `Clock`; do not sleep for the fire time. ORDER versions stay 11 / 3 / 11.
- Child workflows and continue-as-new: a parent receives the child's result and both histories link; a child failure is catchable; a restart after the child exists leaves exactly one child; five continue-as-new steps produce six runs whose histories stay short; a recorded parent history with a child replays to the same commands. A history that contains both a marker and a child start matches positionally. A signal that causes continue-as-new stays on the closed run. An unfired timer in the same completion is dropped and is not on the new run. A child or continued run whose id would hash onto another shard stores the parent's shard and is appended only by that owner.
- Version markers: a v1 ORDER history replays on `VersionedOrderWorkflow` without a marker and keeps shipment then notification; a new execution records `MARKER_RECORDED` for `order-notify-before-ship` at version 1 and notifies first, still at `version == 11`; removing the `getVersion` call while history has the marker fails the workflow task `NON_DETERMINISTIC` and leaves the execution open; a recorded version below `minSupported` fails the task with `UNSUPPORTED_VERSION` and leaves it open. A sticky partial task still replays a marker that is only in the cached prefix, and a marker that arrives in the new events.
- Visibility: poll the list until it catches up; a redelivered or older visibility task must not duplicate or regress the row; `GET /{id}` stays the projection and `@Version` stays 11 / 3 / 11. The indexer is not on the request thread. The task is written in the append transaction after the shard fence. The list includes `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED` runs with a close time, a child with its parent id, and a timer-only or signal-only run. `task_queue` is copied from the instance. Each server drains `visibility_task` rows only for shards it holds.
- Cancellation, termination, heartbeats, and retry: cancel a running ORDER after a completed activity and the saga compensates and ends `CANCELED`; a second cancel while that request is pending is `200` and appends nothing. Terminate a running execution and the status is `TERMINATED` before the blocked activity returns; the late result appends nothing, pending timers are deleted, and a waiting activity retry is not published. Cancel or terminate of a closed execution, including `CONTINUED_AS_NEW`, is `409` when the owner handles it; an unknown id is `404`; a non-owner is `503` and appends nothing. The current run of a chain is addressed by its own id. Cancel or terminate of a parent with a running child abandons the child: the child history gains no cancel or terminate event, and terminate of that parent is one fenced transaction on the shared shard. An activity that heartbeats once and then stops fails with `HEARTBEAT_TIMEOUT` after the engine clock passes the heartbeat deadline, and the late success appends nothing. A heartbeat after cancel reports cancellation to the activity. A non-owner does not record a heartbeat, does not apply a heartbeat timeout, and does not promote a `WAITING` retry. A retry policy that fails twice then succeeds writes one `ACTIVITY_COMPLETED` with `attempt` 3 and no `ACTIVITY_FAILED`; the backoff matches the policy when the clock moves. Heartbeats and retries use the activity task token on the sticky and normal path. A non-retryable error type and `maximumAttempts` stop without a further attempt. A `WAITING` retry row is published by a new engine context on the same database when that context holds the shard. ORDER versions stay 11 / 3 / 11.
- Shard ownership: two engine contexts and one Postgres. Each shard has one owner. An execution started on either server completes with gap-free `event_id`s appended only by that shard's owner. A stale epoch appends nothing, and it leaves no visibility task past the last committed event. After lease expiry (move the `Clock`) the survivor acquires a crashed owner's shards and finishes the execution. Graceful shutdown clears the owner before the method returns. A non-owner appends nothing on workflow-task completion (including sticky fallback and token minting), activity result, timer fire, signal, cancel, terminate, heartbeat, heartbeat timeout, or activity-retry promotion.
- Concurrent admit with the same key: one instance, one executor submit. Test the unique-violation path, not only sequential SELECT-then-INSERT.
- Idempotent `200` must not submit a second executor.
- HTTP: unknown type / missing key → `400`; unknown id → `404`; body `> 64 KB` → `413`. Missing or unknown bearer token on `/api/v1/**`, including `/signals/{name}`, `/queries/{name}`, `/cancel`, and `/terminate`, → `401` with body `Unauthorized`. `/actuator/health` stays open. HTTP tests send `Authorization: Bearer` from `TestCredentials`. `TestApiKeyEnvironmentPostProcessor` installs that key. Do not add `engine/src/test/resources/application.yml`; a second file of that name hides the engine config, including the Kafka JSON serializer. The runtime DB role cannot `CREATE TABLE` and can change `task_attempt`, `workflow_sticky`, `workflow_timer`, the child and continue-as-new columns, `visibility_task`, `workflow_visibility`, `shard_lease`, and `activity_retry`. Flyway as the migrator role still applies. Flyway's current version is 15.
- Keep `WorkflowExecutorPackageTest` (no worker or `workflow-sdk` references from `runtime` or `history`) passing.
- Reset stub hooks/counters, including `OrderChange`, in `@BeforeEach` / `@AfterEach` when tests share JVM-static stub state.
- New behavior needs a test that would fail if the invariant were broken. Do not add features that cannot be tested locally with Maven + Testcontainers.

Run `mvn test` before considering work done. There is no CI requirement in Phase 1; local green is the gate.

---

## Local run

```text
./scripts/generate-dev-certs.sh
docker compose up -d --build
# Postgres, worker Postgres, Kafka, engine (internal :8080), Caddy on 127.0.0.1:8443, worker
```

Health: `curl -sk https://localhost:8443/actuator/health` → `{"status":"UP"}`.

API (local demo token `local-demo-key`):

```text
curl -sk -D - -X POST https://localhost:8443/api/v1/workflows \
  -H 'Authorization: Bearer local-demo-key' \
  -H 'Content-Type: application/json' \
  -d '{"type":"ORDER","idempotencyKey":"order-1001","input":{"customerId":"cust-9","amountCents":4999}}'
```

Host-side `mvn spring-boot:run` stays available: `docker compose up -d postgres worker-postgres kafka`, then run `engine` and `worker` on the laptop. Pass the migrator on the command, not as a shell export that `mvn test` would inherit:

```text
SPRING_FLYWAY_URL=jdbc:postgresql://localhost:5432/workflow \
SPRING_FLYWAY_USER=workflow_migrator \
SPRING_FLYWAY_PASSWORD=workflow_migrator \
WORKFLOW_AUTH_API_KEYS=local-demo-key \
mvn -pl engine -am spring-boot:run
```

The worker command sets `SPRING_FLYWAY_URL=jdbc:postgresql://localhost:5433/worker`, `SPRING_FLYWAY_USER=worker_migrator`, and `SPRING_FLYWAY_PASSWORD=worker_migrator`. The engine datasource default is `workflow_runtime` on `localhost:5432`. The worker datasource default is `worker_runtime` on `localhost:5433`. Both use `localhost:9092`. Containers use `postgres:5432`, `worker-postgres:5432`, and `kafka:19092`.

Parent POM skips `spring-boot-maven-plugin` so reactor CLI goals do not run against `engine-api`. `engine` sets `<skip>false</skip>` and `mainClass` `com.workflowengine.WorkflowEngineApplication`. Keep that split.

Do not publish port 8080. Demo idempotency keys should be unguessable. Demo passwords and `local-demo-key` are local-only. A volume from before Phase 22 needs `docker compose down -v`.

---

## Security

Phase 22: bearer API keys on `/api/v1/**`, TLS at Caddy, runtime DB roles with DML only. Details and the design-only items (namespaces, retention, Kafka SASL, CI) are in `docs/production.md`.

- 64 KB body filter is required (DoS). It runs after the auth filter, so an anonymous oversized body is `401`.
- Do not log PII payloads at INFO. Do not log `Authorization` or configured API keys.
- Do not commit secrets, `.env`, private keys, or real credentials. `docker/certs/` is gitignored. Compose demo passwords and `local-demo-key` are local-only.
- The Postgres bootstrap user `postgres` is not an application credential. Do not put it in `application.yml`.
- `401` and `403` bodies are generic (`Unauthorized`, `Forbidden`).
- Do not treat `failAt` as a production kill switch.
- Actuator stays health-only. `env` would print the API keys.

---

## What not to add

Refuse even if it photographs well. Changing these requires an architecture-doc revision, not a drive-by PR.

- gRPC, a fifth service, or an empty worker module. Kafka is already the task carrier (see the next bullet)
- Kafka (or anything else) as source of truth for workflow state
- Shared business tables in the engine database
- XA / 2PC
- A second history design, a second matcher, a second SDK, or a second visibility store. History, replay, matching, the workflow SDK, timers, signals, queries, version markers, child workflows, the visibility index, shard ownership, the production platform, cancellation, termination, heartbeats, and per-activity retry have shipped.
- Business rules inside the engine or stubs that stop being stubs
- Visual designer, BPMN, custom DSL parser
- Kubernetes operators, service mesh
- Spring Statemachine as the durability story
- One `@Transactional` around admission + all invokes
- Starting the executor on idempotent `200` (scanner resumes leftovers; POST `200` must not submit)
- `replicas > 1` in `docker-compose.yml`. Phase 21 shard ownership is implemented: a second engine process may append, and may index visibility, only for shards it currently leases. Tests cover that. Compose runs one engine. N replicas are described in `docs/production.md`. Phases 8 and 9 are not planned.
- Optional idempotency keys. Phase 20 lists executions and still has no lookup-by-key; keys stay required
- Output chaining between steps
- A second query design beside Phase 17. `GET` of stored state is the projection. `POST .../queries/{name}` is the replay handler.

---

## Changing the system

1. Read `docs/architecture.md` for the phase you are in. Phase 1 forks in Key Decisions are decided.
2. If you need a new state, column, endpoint, or module, check the roadmap (Phase 2 recovery, Phase 3 timeout poller, Phase 5 Kafka + one worker, …) and implement that phase — do not invent a parallel design.
3. Update `docs/architecture.md` in the same change when behavior, schema, or API contracts change.
4. Update `engine/code-flow.md` in the same change when engine code on that path changes. The file is the class flow from `POST /api/v1/workflows` through admission, dispatch, `WorkflowExecutor`, task publish, result apply, compensation, recovery, and timeout. If a drawn class changes its thread, transaction, status write, publish, or the next class it calls, change the diagram and the class table in that same commit. Include the worker classes the result diagram names (`TaskListener`, `ActivityIdempotencyStore`, `WorkerActivityInvoker`) when their part of the path changes. A diagram that disagrees with the code is a bug. Do not leave the update for a later docs PR.
5. Keep README curl path accurate when the local run story changes.
6. Javadoc and tests land with the code.

### Git and pull requests

- **Never commit or push to `main`.** GitHub branch protection requires a pull request. The agent raises the PR; the user reviews and merges.
- Do not merge PRs, even if `gh pr merge` would succeed. Do not use admin bypass.
- Do not commit `target/`, IDE files, or secrets.
- Commit messages: imperative summary line, then a short body that says why. Match existing history (feature commits + `fix: address review feedback for …` when responding to review).
- Do not force-push `main`. Do not force-push a shared PR branch unless the user asked to rewrite it.
- Do not push leftover `execute-plan/*` branches unless asked.

### PR-sized work

Keep changes independently reviewable. Phase 1 was PR-01..PR-04. Later work maps to PR-05+ in `docs/architecture.md`. Do not mix recovery, Kafka, and compensation in one change. One concern per PR.
