# Overview

This repository is a durable workflow engine. A client starts a workflow by HTTP. The engine records an append-only history in PostgreSQL, publishes a workflow task on Kafka, and a separate worker process replays workflow code and returns commands. The engine accepts those commands only when they match or extend the recorded history, then publishes activity tasks the same way. Current status is a projection of that history. A second index lists runs and is allowed to lag.

The destination described in `docs/architecture.md` is a production-style Temporal clone: event-sourced history, deterministic replay, task queues, durable timers, signals, queries, a worker SDK, visibility, and shard ownership. Phases 1–3, 5–7, and 13–23 implement that core. The tree is not a hosted Temporal cluster, and it does not speak Temporal's gRPC API.

## What is implemented

The running system can:

- Admit an `ORDER` saga and return an id before any activity runs (`StartWorkflowService`, `WorkflowController.start`).
- Keep `workflow_event` as the source of truth and update `workflow_instance` and `workflow_step` in the same transaction (`WorkflowHistory`, `WorkflowProjection`).
- Replay `OrderWorkflowImpl` on the worker through `WorkflowRuntime` (`workflow-sdk`).
- Match workflow tasks and activity tasks onto named queues with opaque task tokens and sticky workflow workers (`task_attempt`, `workflow_sticky`, Flyway `V7__task_queues.sql`).
- Fire durable timers from `workflow_timer` (`TimerPoller`), accept signals, and answer queries by replay.
- Record version markers (`MARKER_RECORDED`) so changed workflow code can replay older history. The deployed ORDER function does not call `Workflow.getVersion`.
- Start a child run or continue-as-new in the same local transaction as the parent event (`LinkedExecutions`, `V11__child_and_continue_as_new.sql`).
- List runs from `workflow_visibility` (`V12__visibility.sql`).
- Let only the owner of the execution's stored shard append history (`ShardOwnership`, `V13__shard_ownership.sql`).
- Require `Authorization: Bearer` on `/api/v1/**` (`ApiKeyAuthFilter`), terminate TLS at Caddy (`docker/caddy/Caddyfile`), and connect as a DML-only runtime role (`V14__runtime_role_flyway_history.sql`, `engine/src/main/resources/db/engine-privileges.sql`).
- Cancel cooperatively (`CANCELED`), terminate immediately (`TERMINATED`), record activity heartbeats, and retry activities from `activity_retry` (`V15__cancel_heartbeat_retry.sql`).

`docker-compose.yml` runs one engine, one worker, one Kafka broker, two PostgreSQL servers (engine database `workflow` on host port 5432, worker database `worker` on host port 5433), and Caddy on `127.0.0.1:8443`. The engine container listens on port 8080 inside the Compose network. That port is not published to the host.

## What the tree does not include

These are named in `docs/architecture.md` or `docs/production.md` and are absent from the code and Compose file:

- A multi-tenant namespace, history retention, or archival.
- More than one engine replica in `docker-compose.yml`. A second engine process can append, but only for shards it leases. That is covered by tests, and Compose does not set `replicas` above 1.
- Kafka SASL, a CI pipeline, Micrometer, tracing, or a metrics stack. Actuator exposes `health` only (`management.endpoints.web.exposure.include: health` in `engine/src/main/resources/application.yml`).
- A visual designer, BPMN, or a workflow DSL. Workflows are Java.
- A Kubernetes operator or a service mesh.
- gRPC, an HTTP long-poll for workers, or a `WORKFLOW_TASK_STARTED` event.
- Cross-shard transfer tasks. A child stays on the parent's shard.
- XA or two-phase commit.
- A `TIMED_OUT` status on `WorkflowStatus`. A timeout is an event (`ACTIVITY_TIMED_OUT` or `WORKFLOW_TASK_TIMED_OUT`) or an error string (`TIMED_OUT`, `HEARTBEAT_TIMEOUT`).
- Lookup of a run by idempotency key. The key is required on start and is not returned by the list API.

Phase 4 was skipped. Phases 8 and 9 are not planned. Phases 10 and 12 are withdrawn. Phase 11 is still the planned observability increment. The phase table below says what each of those means.

## The problem a durable engine solves

A business process that calls several services fails in the gaps. Payment succeeds, then the process that was supposed to create the shipment dies. Restarting the HTTP handler and "calling the next service" has no record of which calls already happened. Cron jobs that scan logs are a second, unofficial state machine.

A durable engine makes three things explicit:

1. **What has happened** is an ordered history that survives process death. In this repository that is `workflow_event`.
2. **What should happen next** is a decision made by replaying workflow code against that history, not by reading a status column and guessing. The worker's `OrderWorkflowImpl` is that code. The engine checks the commands against history (`CommandMatcher`) so a changed function cannot silently rewrite the past.
3. **Work moves to another process only after the decision is committed.** Kafka carries the task. If the publish is lost, `RecoveryScanner` reads the committed history and publishes again. The activity handler stores a finished attempt in its own database (`activity_completion`) so a second delivery does not run the stub again.

The engine does not own orders, inventory, payments, shipments, or notifications. The five activities are stubs in `com.workflowengine.worker.activity`. They return canned JSON. They do not check stock or talk to a card network. That split is the point: orchestration state and business effects stay in different databases.

Temporal solves the same gap with a History service (the log), a Matching service (queues and long-poll), a Frontend (the client API), and worker processes that replay SDK code. This project puts history, matching state, the HTTP API, and shard leases in one Spring Boot process per engine replica, and puts replay plus activities in the worker process. Kafka replaces Temporal's long-poll. The comparison table at the end of this chapter maps the names.

## Big picture

```mermaid
flowchart LR
  client[Client]
  edge[Caddy_8443]
  engine[Engine_8080]
  pg[(Postgres_workflow)]
  kafka[Kafka]
  worker[Worker]
  wpg[(Postgres_worker)]

  client -->|HTTPS| edge
  edge -->|HTTP| engine
  engine -->|history_and_projection| pg
  engine -->|tasks_after_commit| kafka
  kafka -->|tasks| worker
  worker -->|results| kafka
  kafka -->|results| engine
  worker -->|activity_completion| wpg
```

The client talks only to Caddy. `docker/caddy/Caddyfile` listens on `:8443`, terminates a certificate from `scripts/generate-dev-certs.sh`, and reverse-proxies to `engine:8080`. The engine process itself speaks HTTP.

`ApiKeyAuthFilter` runs on the Tomcat thread and requires a bearer token on `/api/v1` and everything under it. `BodySizeFilter` then caps POST, PUT, and PATCH bodies under `/api/` at 65536 bytes. `/actuator/health` is outside that prefix.

PostgreSQL database `workflow` holds history, the projection, matching rows, timers, visibility, and shard leases. Database `worker` holds only `activity_completion`. Kafka is transport. It is not replayed to rebuild workflow state.

A second engine process would use the same Postgres and the same Kafka, with its own `workflow.shard.owner-id`. Each process appends only for shards whose `shard_lease` it holds. Compose starts one engine, so that process acquires every shard.

## One ORDER, end to end

`ORDER` is the only workflow type a default engine admits. `OrderWorkflowDefinition.TYPE` is `ORDER`, `version()` is 1, the workflow queue is `order-workflows`, and the activity queue is `order-activities`. Admission inserts five forward steps, in position order 0 through 4:

| Position | Forward activity | Compensation name, inserted later |
|---|---|---|
| 0 | `CREATE_ORDER` | `COMPENSATE_CREATE_ORDER` |
| 1 | `RESERVE_INVENTORY` | `COMPENSATE_RESERVE_INVENTORY` |
| 2 | `PROCESS_PAYMENT` | `COMPENSATE_PROCESS_PAYMENT` |
| 3 | `CREATE_SHIPMENT` | `COMPENSATE_CREATE_SHIPMENT` |
| 4 | `SEND_NOTIFICATION` | `COMPENSATE_SEND_NOTIFICATION` |

Compensation rows are not inserted at admission. `WorkflowProjection.scheduleActivity` inserts a row at the next position when that activity is first scheduled.

The client posts JSON to `POST /api/v1/workflows` with `type`, `idempotencyKey` (1 to 128 characters), and an object `input`. The happy path below uses no `failAt`.

1. **Authenticate and admit.** `ApiKeyAuthFilter` rejects a missing or unknown token with 401 and body `{"error":"Unauthorized"}` before the body is read. `StartWorkflowService` validates the type and the key. It picks a workflow id whose shard this process holds (`ShardOwnership.workflowIdOnHeldShard`). The admit transaction fences that shard, inserts the instance as `PENDING` with `version` 0, inserts the five steps as `PENDING` with `attempt` 0, and appends `WORKFLOW_ADMITTED` (event 1) and `WORKFLOW_TASK_SCHEDULED` attempt 1 (event 2). `TaskAttempts.mintWorkflow` inserts a random token. `VisibilityTaskWriter` enqueues one `visibility_task` in `beforeCommit`. The HTTP response is 201, `Location: /api/v1/workflows/{id}`, and the admit snapshot: still `PENDING`, `version` 0. The handler does not reload after submit, so a fast worker cannot change the 201 body.

2. **Publish the workflow task.** `WorkflowDispatcher.submit` runs `WorkflowExecutor.run` on a `workflow-` thread. That method appends nothing. It publishes a `WorkflowTask` to `workflow.tasks.order-workflows` after the admit commit, keyed by the workflow id, and waits for the broker ack. The record carries the token and the history through the scheduling event.

3. **Replay.** `WorkflowTaskListener` (consumer group `workflow-worker-workflow-tasks`) calls `OrderWorkflowDecider.decide`, which calls `WorkflowRuntime.decide`. `OrderWorkflowImpl.execute` runs on a `workflow-sdk-` thread. The first activity stub records `SCHEDULE_ACTIVITY` for `CREATE_ORDER` with a start-to-close timeout of five minutes (`OrderWorkflow.ACTIVITY_TIMEOUT`) and parks. The listener publishes a `WorkflowTaskCompletion` on `workflow.task.results`, echoing the token and naming the worker's sticky queue.

4. **Accept the commands.** `WorkflowTaskResultListener` delivers the completion to `WorkflowExecutor.onWorkflowTaskCompleted`. The owner fences the shard, locks the instance, and checks the token. `CommandMatcher` accepts the new command. One transaction appends `WORKFLOW_TASK_COMPLETED` and `ACTIVITY_SCHEDULED`. `WORKFLOW_TASK_COMPLETED` moves `PENDING` to `RUNNING`. The step row becomes `RUNNING`, `attempt` 1, with `deadline_at` and `next_attempt_at` from the engine `Clock`. `@Version` becomes 1. After commit the engine publishes an `ActivityTask` on `activity.tasks.order-activities`.

5. **Run the activity.** `TaskListener` (group `workflow-worker-tasks`) looks up `activity_completion` by `(workflow_id, step_name, attempt)`. A miss calls `WorkerActivityInvoker`, which calls the stub. The worker commits the completion row, then publishes `ActivityCompletion` on `activity.results` with the same token. A second delivery of the same attempt publishes the stored row and does not call `execute` again.

6. **Record the result and schedule the next decision.** The shard owner appends `ACTIVITY_COMPLETED` and, because no workflow task is outstanding, `WORKFLOW_TASK_SCHEDULED`. The step is `COMPLETED`. The instance stays `RUNNING`. `@Version` becomes 2. After commit the next workflow task is published. From here the worker's sticky cache usually holds the prefix, so later workflow tasks on `workflow.tasks.sticky-worker-1` carry only the new events. Replay still starts at the first event of the cached prefix plus those events.

7. **Repeat for the other four activities.** Each round is one accepted workflow task (schedule the activity) and one activity result (complete it and schedule the next task). After `SEND_NOTIFICATION` completes, the next replay returns the last output. The SDK turns that return into `COMPLETE_WORKFLOW`.

8. **Close.** The closing completion appends `WORKFLOW_TASK_COMPLETED` and `WORKFLOW_COMPLETED`. The projection sets status `COMPLETED`, copies the result into `output_json`, and clears the outstanding workflow task. `@Version` is 11. `GET /api/v1/workflows/{id}` reads that projection. `GET /api/v1/workflows` reads `workflow_visibility` and can still show an older status until `VisibilityIndexer` upserts the last event.

`failAt=CREATE_ORDER` on the `test` profile makes the first activity fail. The function has nothing to compensate, throws `WorkflowFailure`, and the run ends `FAILED` at version 3. `failAt=PROCESS_PAYMENT` compensates `RESERVE_INVENTORY` and `CREATE_ORDER`, then fails the workflow. The projection is `COMPENSATED` at version 11. Chapter 3 counts every transaction.

An idempotent retry of the same `idempotencyKey` hits `uq_workflow_instance_idempotency_key`, reloads the row, returns HTTP 200, and does not submit `WorkflowExecutor` again.

```mermaid
sequenceDiagram
  autonumber
  participant Client
  participant Caddy
  participant Engine
  participant Postgres
  participant Kafka
  participant Worker

  Client->>Caddy: POST /api/v1/workflows
  Caddy->>Engine: HTTP to port 8080
  Engine->>Postgres: PENDING version 0 plus two events
  Engine-->>Client: 201 Location admit snapshot
  Engine->>Kafka: workflow.tasks.order-workflows
  Kafka->>Worker: WorkflowTask
  Worker->>Worker: OrderWorkflowImpl on workflow-sdk thread
  Worker->>Kafka: workflow.task.results
  Kafka->>Engine: WorkflowTaskCompletion
  Engine->>Postgres: WORKFLOW_TASK_COMPLETED and ACTIVITY_SCHEDULED
  Engine->>Kafka: activity.tasks.order-activities
  Kafka->>Worker: ActivityTask
  Worker->>Postgres: activity_completion in the worker database
  Worker->>Kafka: activity.results
  Kafka->>Engine: ActivityCompletion
  Engine->>Postgres: ACTIVITY_COMPLETED and next workflow task
  Note over Engine,Worker: Four more activity rounds then COMPLETE_WORKFLOW
  Engine->>Postgres: WORKFLOW_COMPLETED version 11
```

Instance status for that path:

```mermaid
stateDiagram-v2
  [*] --> PENDING
  PENDING --> RUNNING: WORKFLOW_TASK_COMPLETED
  RUNNING --> COMPENSATING: ACTIVITY_SCHEDULED for a COMPENSATE name
  RUNNING --> COMPLETED: WORKFLOW_COMPLETED
  RUNNING --> FAILED: WORKFLOW_FAILED and compensated is false
  RUNNING --> CANCELED: WORKFLOW_CANCELED
  RUNNING --> CONTINUED_AS_NEW: WORKFLOW_CONTINUED_AS_NEW
  RUNNING --> TERMINATED: WORKFLOW_TERMINATED
  PENDING --> TERMINATED: WORKFLOW_TERMINATED
  COMPENSATING --> COMPENSATED: WORKFLOW_FAILED and every compensation row is COMPLETED
  COMPENSATING --> FAILED: WORKFLOW_FAILED and a compensation row is not COMPLETED
  COMPENSATING --> TERMINATED: WORKFLOW_TERMINATED
```

`WorkflowProjection.apply` is the writer of those edges. `ACTIVITY_FAILED` and `ACTIVITY_TIMED_OUT` mark the step `FAILED` and leave the instance status unchanged. `MARKER_RECORDED`, `TIMER_STARTED`, `TIMER_FIRED`, and `WORKFLOW_SIGNALED` do not change status. `WORKFLOW_CANCEL_REQUESTED` sets `cancel_requested` and leaves the status open until the workflow sends `CANCEL_WORKFLOW`.

The transaction-by-transaction version count is in [03-data-model.md](03-data-model.md).

## How the phases built it

`docs/architecture.md` is the design record. The code is phases 1–3, 5–7, and 13–23. Flyway files under `engine/src/main/resources/db/migration/` are the schema evidence. There is no `V8` and no `V10`. The highest file is `V15__cancel_heartbeat_retry.sql`.

| Phase | Status | What it added, or why it stopped |
|---|---|---|
| 0 | Document only | `docs/architecture.md`. No runtime. |
| 1 | Implemented | Admit-then-run, commit-before-invoke, `ORDER`, REST start and get, Flyway `V1__init.sql`, optimistic `@Version`. Activities ran in-process. That invoker is gone. Kafka and the worker replaced it in Phase 5. |
| 2 | Implemented | Crash recovery. `RecoveryScanner` republishes committed work. `V2__step_next_attempt_at.sql` adds `next_attempt_at`. An idempotent HTTP 200 still does not submit the executor. |
| 3 | Implemented | `TimeoutPoller` and `deadline_at` (`V3__step_deadline_at.sql`). The original poller failed the instance with error `TIMED_OUT`. Phase 14 replaced that close with `ACTIVITY_TIMED_OUT` and left the instance status to the decider. There is still no `TIMED_OUT` enum constant. |
| 4 | Skipped | The activity port was already `Activity` in `engine-api`, and `WorkflowExecutorPackageTest` keeps worker types out of `runtime` and `history`. Phase 5 did not need a separate hardening phase. |
| 5 | Implemented | Kafka (KRaft, no ZooKeeper) and one `worker` process. The engine publishes an activity task after commit and applies `activity.results`. Republish uses the same attempt. `workflow.dispatch.republish-after-ms` defaults to 30000. |
| 6 | Implemented | Worker database table `activity_completion`. A redelivery of the same `(workflow_id, step_name, attempt)` publishes the stored result and does not call `Activity.execute`. |
| 7 | Implemented | Saga compensation. `V4__compensation_status.sql` adds instance `COMPENSATING` and `COMPENSATED`, and step `COMPENSATED`. Phase 16 moved the walk into `OrderWorkflowImpl`. The engine no longer inserts every compensation row when a forward step fails. A compensation row appears when that activity is scheduled. |
| 8 | Not planned | Split workers into separate business services. Phase 15 task queues already let more than one worker process subscribe to the topics they serve. A split waits until a worker owns its own service data. |
| 9 | Not planned | Multi-engine claiming of current-state rows with `SKIP LOCKED`. Phase 21 shard ownership replaced it. Two engines appending one history would fork `event_id`. |
| 10 | Withdrawn | Signals, timer steps, and branches stored only as updates to `workflow_step`. Replay would discard them. Phase 17 records timers and signals as history events. Branches are workflow code. |
| 11 | Planned | Metrics, tracing, and an optional UI. Structured logs exist (`workflowId`, `type`, `step`, `attempt`, `status`, `version`). Compose has no Prometheus or Jaeger. |
| 12 | Withdrawn | A second worker protocol "if Kafka is slow." Phase 15 kept Kafka and added queues and tokens on top of it. |
| 13 | Implemented | Append-only `workflow_event` (`V5__workflow_event.sql`). The projection was still what the executor decided from. Phase 14 retired that. |
| 14 | Implemented | Workflow tasks (`V6__workflow_tasks.sql`). History is the source of truth. The worker returns commands. Terminal `@Version` values become 11, 3, and 11. `RetryPolicy` on the step definition was removed here and returned, on the schedule command, in Phase 23. |
| 15 | Implemented | Matching (`V7__task_queues.sql`): `task_queue`, `task_attempt`, `workflow_sticky`. Topics `workflow.tasks.<queue>` and `activity.tasks.<queue>`. Sticky delivery carries only new events. No new history event, so the version counts stay. |
| 16 | Implemented | Module `workflow-sdk`. `OrderWorkflowImpl` is the saga. The engine does not depend on the SDK. No schema change. |
| 17 | Implemented | Durable timers (`V9__timers.sql`), `POST .../signals/{name}`, `POST .../queries/{name}`. `TIMER_SIGNAL` is registered only on the `test` profile (`TimerSignalWorkflowConfiguration`). ORDER versions stay 11, 3, and 11. |
| 18 | Implemented | `Workflow.getVersion` and `MARKER_RECORDED`. No schema change and no REST change. A marker is one more event inside the workflow-task completion that records it, so `@Version` does not gain an extra increment. `OrderWorkflowImpl` does not call `getVersion`. |
| 19 | Implemented | Child workflows and continue-as-new (`V11__child_and_continue_as_new.sql`). One local transaction writes the parent event and the new run. Parent close policy is abandon. Test-profile types include `PARENT_CHILD`, `CHILD_ECHO`, `CONTINUE_RUN`, `SIGNAL_CONTINUE`, `TIMER_CONTINUE`, and `HOLD_CONTINUE` (`ProbeWorkflowConfiguration`). |
| 20 | Implemented | Visibility list (`V12__visibility.sql`). `GET /api/v1/workflows` reads the index. `GET /api/v1/workflows/{id}` stays a projection read. The index does not change `@Version`. |
| 21 | Implemented | `shard_id` and `shard_lease` (`V13__shard_ownership.sql`). `epoch` fences a stale owner. A child copies the parent's shard so one lease covers both rows. A transfer-task outbox was rejected because it would give up the single-commit crash rule. |
| 22 | Implemented | Bearer tokens (`workflow.auth.api-keys`), TLS at Caddy, migrator and runtime roles. `V14__runtime_role_flyway_history.sql` revokes `workflow_runtime` on `flyway_schema_history` when that role exists. Namespaces, retention, extra Compose replicas, Kafka SASL, and CI stay in `docs/production.md`. |
| 23 | Implemented | Cancel, terminate, heartbeats, and per-activity retry (`V15__cancel_heartbeat_retry.sql`). Heartbeats and intermediate retries are matching state. History stores the final activity outcome. `ORDER` sends no retry policy and no heartbeat timeout, so versions stay 11, 3, and 11. |

There is no later clone phase on this roadmap. `docs/architecture.md` says so, and the code stops at the Phase 23 types (`WORKFLOW_CANCEL_REQUESTED`, `WORKFLOW_CANCELED`, `WORKFLOW_TERMINATED`, `activity_retry`).

## This project and Temporal

Temporal splits the control plane into separate services that have had years of production hardening. This repository keeps the same ideas and a smaller process boundary. The differences are deliberate. They are recorded in `docs/architecture.md` under Key Decisions and Architectural Refusals.

| Temporal idea | Where it lives here | How it differs |
|---|---|---|
| Frontend | `WorkflowController`, `ApiKeyAuthFilter`, Caddy | HTTP JSON under `/api/v1`, bearer API keys, TLS at the edge. No gRPC frontend. |
| History service | `WorkflowHistory`, `WorkflowProjection`, `workflow_event` | One engine process owns history for the shards it leases. Events are rows, not a separate history binary. |
| Matching service | `TaskAttempts`, `task_attempt`, `workflow_sticky`, Kafka | Kafka topics are the queues. Workers do not long-poll. There is no `WORKFLOW_TASK_STARTED`. The workflow-task timeout counts from dispatch, so time spent in Kafka counts. |
| Worker | `worker` module, `WorkerApplication` | One process hosts the ORDER function and the five stub activities. More processes can join the same consumer groups. |
| SDK | `workflow-sdk`, `Workflow`, `WorkflowRuntime` | Java only. Replay starts from the first event on every task. A sticky task is expanded to cached prefix plus new events before `decide`. The SDK does not keep a parked thread across tasks. |
| Workflow task | `WORKFLOW_TASK_SCHEDULED` and `WorkflowTask` | At most one outstanding. Rejection appends `WORKFLOW_TASK_FAILED` and a retry, and appends nothing for the commands. The execution stays open, which is the same rule Temporal uses for a non-determinism failure. |
| Activity task | `ACTIVITY_SCHEDULED` and `ActivityTask` | At-least-once delivery. The worker database makes a finished attempt effectively once. |
| Task token | `task_attempt.token` | Random UUID string. Unknown tokens append nothing. |
| Sticky execution | `workflow_sticky`, `StickyHistoryCache` | LRU, default 1000 runs, keyed by run id. Schedule-to-start default 5000 ms. Fallback appends nothing. |
| Visibility | `workflow_visibility`, `VisibilityIndexer` | Standard visibility attributes only: type, status, start time, close time, task queue, parent. No custom search attributes. The list may lag. |
| Shard and range id | `workflow_instance.shard_id`, `shard_lease.epoch` | Default 16 shards. `epoch` is the fencing token. Renewal does not bump it. |
| Child workflow | `LinkedExecutions.startChild` | Same Postgres transaction as `CHILD_WORKFLOW_STARTED`. The child copies the parent's shard. Temporal would transfer the child onto the shard of the child id. |
| Continue-as-new | `LinkedExecutions.continueAsNew` | New run id, same lineage, empty history. Timers and signals are not copied. |
| Signal | `WORKFLOW_SIGNALED` | HTTP append by the shard owner. 202 accepted, 409 when the owner sees a closed run, 503 from a non-owner. |
| Query | `QueryDispatcher`, `QueryTaskListener` | Any server may query. Appends nothing. 504 when no worker answers within `workflow.query.timeout-ms`. |
| Timer | `workflow_timer`, `TimerPoller` | Fire time comes from the engine `Clock`. The worker sends a duration. |
| Heartbeat | `activity.heartbeats`, `activity_retry` | Matching state. A missed heartbeat is `HEARTBEAT_TIMEOUT` on the final event if retries are exhausted. |
| Retry policy | `RetryPolicy`, `ActivityRetries` | Null policy is one attempt. Intermediate attempts are not history events. |
| Cancel and terminate | `CancelWorkflowService`, `TerminateWorkflowService` | Cancel is cooperative and ends `CANCELED`. Terminate appends `WORKFLOW_TERMINATED` and does not run workflow code. Both abandon a running child. |
| Namespace, retention, archival | Not in the tree | `docs/production.md` holds the design. Phase 22 built auth, TLS, and database roles. |

Two rules fall out of that map and show up in almost every interview question:

- **Postgres commits, then Kafka publishes.** A crash between them loses the message and leaves the row. Recovery reads the row. There is no transactional outbox.
- **One shard fence per transaction.** Parent and child share `shard_id` so the fence of that one `shard_lease` row covers both writes. Locking two leases in one transaction was rejected.

The next chapter walks the modules and the threads those boxes run on. The data chapter walks the tables behind the boxes.
