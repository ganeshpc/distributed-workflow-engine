# Distributed Workflow Engine

A Java 21 / Spring Boot 4.1 workflow engine. The product aim is a **production-ready Temporal clone**: event-sourced history, deterministic replay of workflow code, task-queue matching, durable timers, signals, query handlers, and worker SDKs.

It coordinates a linear e-commerce **ORDER** saga (create order → reserve inventory → process payment → create shipment → send notification). Since Phase 14 the execution's **history** in `workflow_event` is the source of truth, and the decisions are made by a worker that replays that history.

**Current stage: Phase 22 (auth, TLS, database roles), on the Phase 21 shard lease, the Phase 20 visibility index, and the Phase 14 workflow-task loop.** The engine schedules a *workflow task* whenever the workflow must decide. The worker replays the history through deterministic decision code (`OrderWorkflowDecider`) and returns commands: schedule an activity, complete the workflow, or fail it. The engine appends a command only if it matches recorded history or extends it, and only when this process holds the execution's shard. A command that disagrees fails that workflow task and appends nothing for it. The instance and step rows that `GET` by id reads are a projection updated in the same transaction as each event. That transaction also writes one visibility task, and `GET /api/v1/workflows` lists the index, which can lag and requires the same bearer token. Each server indexes only the shards it holds. Compose runs one engine and one worker beside Postgres, a separate worker Postgres, Kafka, and a Caddy proxy that terminates TLS. `/api/v1` requires a bearer token. Flyway and the running process use different database roles. A second engine process may append, and may index visibility, only for shards it leases; tests cover that, and Compose `replicas` stays 1. How to run more is [`docs/production.md`](docs/production.md). The worker runs each canned stub once per attempt. A forward failure after completed activities compensates them newest first and ends `COMPENSATED`. A failure with nothing to undo ends `FAILED`. The stubs are still canned JSON.

The design contract is [`docs/architecture.md`](docs/architecture.md). The production platform (what is built, and the interview design for the rest) is [`docs/production.md`](docs/production.md). Agent rules are in [`AGENTS.md`](AGENTS.md). The class-by-class path from `POST /api/v1/workflows` is in [`engine/code-flow.md`](engine/code-flow.md).

---

## Table of contents

1. [Quick start](#quick-start)
2. [What the engine owns (and what it does not)](#what-the-engine-owns-and-what-it-does-not)
3. [Repository layout](#repository-layout)
4. [Concepts](#concepts)
5. [Named transactions](#named-transactions)
6. [Database](#database)
7. [Step-by-step code flow](#step-by-step-code-flow)
8. [Happy-path state table](#happy-path-state-table)
9. [Scenarios](#scenarios)
10. [What changed in Phase 2](#what-changed-in-phase-2)
11. [What changed in Phase 3](#what-changed-in-phase-3)
12. [What changed in Phase 14](#what-changed-in-phase-14)
13. [What changed in Phase 20](#what-changed-in-phase-20)
14. [What changed in Phase 21](#what-changed-in-phase-21)
15. [What changed in Phase 22](#what-changed-in-phase-22)
16. [Current code vs the end goal](#current-code-vs-the-end-goal)
17. [HTTP contract](#http-contract)
18. [Configuration](#configuration)
19. [Tests](#tests)
20. [Roadmap](#roadmap)

---

## Quick start

**Prerequisites:** Java 21, Maven 3.9+, Docker.

```text
./scripts/generate-dev-certs.sh
docker compose up -d --build
# builds the engine and worker images, then starts Postgres, worker Postgres, Kafka, both processes, and Caddy
```

`https://localhost:8443` is the edge. The engine container listens on port 8080 and that port is not published. Inside Compose the engine uses `postgres:5432`, the worker uses `worker-postgres:5432`, and both use Kafka at `kafka:19092` (the broker's in-network listener). Host tools use `localhost:5432` for the engine database, `localhost:5433` for the worker database, and `localhost:9092` for Kafka.

A volume created before Phase 22 does not have these roles. Drop it once: `docker compose down -v`.

To run the processes on the host instead, start only the infrastructure and point the apps at localhost. Put the Flyway variables on the command. Do not `export` them into a shell you use for `mvn test`.

```text
docker compose up -d postgres worker-postgres kafka
SPRING_FLYWAY_URL=jdbc:postgresql://localhost:5432/workflow \
SPRING_FLYWAY_USER=workflow_migrator \
SPRING_FLYWAY_PASSWORD=workflow_migrator \
WORKFLOW_AUTH_API_KEYS=local-demo-key \
mvn -pl engine -am spring-boot:run
# second terminal
SPRING_FLYWAY_URL=jdbc:postgresql://localhost:5433/worker \
SPRING_FLYWAY_USER=worker_migrator \
SPRING_FLYWAY_PASSWORD=worker_migrator \
mvn -pl worker -am spring-boot:run
```

The host process listens on `http://localhost:8080`. Compose clients use the proxy.

Health (no token):

```text
curl -sk https://localhost:8443/actuator/health
# {"status":"UP"}
```

Interactive API docs (Scalar). Try-it-out needs the bearer token. On the host process the same pages are `http://localhost:8080/scalar` and `http://localhost:8080/v3/api-docs`.

```text
open https://localhost:8443/scalar
```

Start an ORDER workflow, then poll until it finishes. The local demo token is `local-demo-key`.

```text
curl -sk -D - -X POST https://localhost:8443/api/v1/workflows \
  -H 'Authorization: Bearer local-demo-key' \
  -H 'Content-Type: application/json' \
  -d '{"type":"ORDER","idempotencyKey":"order-1001","input":{"customerId":"cust-9","amountCents":4999}}'
# 201 + Location: /api/v1/workflows/<id>
# body is PENDING, version=0 — that is admission, not “saga finished”

curl -sk https://localhost:8443/api/v1/workflows/<id> \
  -H 'Authorization: Bearer local-demo-key'
# poll until status=COMPLETED

curl -sk 'https://localhost:8443/api/v1/workflows?type=ORDER&status=COMPLETED&pageSize=20' \
  -H 'Authorization: Bearer local-demo-key'
# visibility list; it can lag the GET above. Same token as every other /api/v1 route. Poll until the id appears.
# {"workflows":[{"workflowId":"<id>","type":"ORDER","status":"COMPLETED","startTime":"...","closeTime":"...","taskQueue":null}],"nextPageToken":null}
```

Compose credentials (local only, not production secrets):

| Who | Database | User | Password |
|---|---|---|---|
| Engine Flyway | workflow | workflow_migrator | workflow_migrator |
| Engine process | workflow | workflow_runtime | workflow_runtime |
| Worker Flyway | worker | worker_migrator | worker_migrator |
| Worker process | worker | worker_runtime | worker_runtime |
| Bootstrap superuser | both | postgres | postgres |

The apps do not connect as `postgres`. The API token in Compose is `local-demo-key`. Actuator exposes **`health` only**. Missing or unknown tokens get `401` and `{"error":"Unauthorized"}`.

---

## What the engine owns (and what it does not)

The engine owns **orchestration metadata**: workflow id, type, definition version, status, current step, idempotency key, optimistic-lock version, per-step status/attempt/output/error/timestamps.

It does **not** own orders, inventory, payments, shipments, or notifications. The activities are stubs in the `worker` process. They return `{"stub":true,"activity":"CREATE_ORDER"}` (and so on). They do not check stock or talk to a card network. `failAt` works only when that process runs with the `test` profile.

Two consistency domains stay separate:

1. **Engine metadata** — strong consistency. After a commit, `GET` sees that commit.
2. **Business saga** — eventually consistent across real systems (planned, when stubs become workers).

There is no XA / two-phase commit between those domains.

---

## Repository layout

```
distributed-workflow-engine/     Maven aggregator; imports Spring Boot 4.1 BOM
  engine-api/                    JDK-only contracts (no Spring, JPA, Jackson, Lombok)
  engine/                        Spring Boot app: HTTP, admission, history, command matching, scanner, poller, JPA
  worker/                        Spring Boot app: ORDER decider, activity stubs, its own Postgres for finished attempts
  docker-compose.yml             Postgres, worker Postgres, Kafka, engine, Caddy, worker
  docs/architecture.md           Design contract
  AGENTS.md                      Rules for humans and coding agents
```

**`engine-api`** (`com.workflowengine.api`): `WorkflowStatus`, `StepStatus`, `StartWorkflowCommand`, `WorkflowSnapshot`, `StepSnapshot`, `Activity`, `ActivityContext`, `ActivityResult`, `ActivityCompletion`. `com.workflowengine.api.workflow` holds the workflow-task records: `WorkflowTask`, `HistoryEvent`, `HistoryEventType`, `WorkflowCommand` and its attributes, `WorkflowTaskCompletion`. The worker depends on this jar, never on `engine`. Spring Kafka writes the records as JSON.

**`engine` package map:**

| Package | Role |
|---|---|
| `com.workflowengine.web` | REST adapters. Not named `.api`. |
| `com.workflowengine.application` | Admit, get, snapshots. Request-thread exceptions. |
| `com.workflowengine.domain` / `definition` | `ORDER` projection layout: forward names and their compensators. |
| `com.workflowengine.history` | `WorkflowHistory` (append and read) and `WorkflowProjection` (event → rows). |
| `com.workflowengine.visibility` | List index. One task per append transaction; the shard owner upserts `workflow_visibility`. |
| `com.workflowengine.shard` | `ShardOwnership`: lease, epoch fence, renew thread. |
| `com.workflowengine.runtime` | `WorkflowExecutor`, `CommandMatcher`, `WorkflowDispatcher`, `RecoveryScanner`, `TimeoutPoller`, Kafka publisher and listeners. |
| `com.workflowengine.persistence` | JPA entities and Spring Data. |
| `com.workflowengine.config` | Task executor, clock, daemon scheduler, Kafka error handling. |

**`worker`**: `com.workflowengine.worker.workflow` (`WorkflowTaskListener`, `OrderWorkflowDecider`), `TaskListener` and the stub activities, `idempotency` (finished attempts).

The engine's `runtime` and `history` classes must not reference the worker module. They append history, publish tasks, and accept commands.

---

## Concepts

### Admit-then-run

Admission is durable **before** any activity runs. `POST` may return as soon as the instance row is committed. The saga runs on a `workflow-*` thread afterward. Clients and tests wait by polling `GET`. There is no `?wait=` flag.

### Commit-before-invoke

Every state transition is its own committed Postgres transaction. `Activity.execute` runs with **no** open workflow transaction. If the process dies during invoke, the last **committed** leftover is still in the database (`RUNNING` step). That is the point of the durability test.

Do not put `@Transactional` on `StartWorkflowService.start` or `WorkflowExecutor.run`.

### Idempotent admission

`idempotencyKey` is **required** (1–128 characters). Unique index `uq_workflow_instance_idempotency_key`. Concurrent POSTs: one INSERT wins and submits the executor; the loser reloads and returns `200`. The `200` path **must not** submit the executor (Phase 2 recovery is what continues a leftover, not a retry POST).

### Workflow task (Phase 14)

A workflow task asks the worker "what next?". The engine appends `WORKFLOW_TASK_SCHEDULED` after admission, after each activity result or timeout, and after a failed or timed-out workflow task. At most one is outstanding per execution. Its identity is `(workflowId, scheduledEventId, attempt)`. The worker replays the history from the beginning and returns every command it issues. `CommandMatcher` checks that command `i` matches recorded command event `i` (`ACTIVITY_SCHEDULED` by name, `WORKFLOW_COMPLETED`, `WORKFLOW_FAILED`) and appends only the commands past them. A mismatch is non-determinism: the engine appends `WORKFLOW_TASK_FAILED` and a retry, and nothing for the commands.

### Leftover

Committed state that nothing is currently acting on:

| Leftover | Meaning |
|---|---|
| Workflow task outstanding, never published or never answered | Recovery republishes it after a restart. The workflow-task timeout retries it with the next attempt. |
| Activity `RUNNING`, worker never answered | Republished at the same attempt after `next_attempt_at`. The deadline records `ACTIVITY_TIMED_OUT`. |
| Instance `FAILED` / `COMPENSATED` / `COMPLETED` | Terminal. Not retried. |

### Optimistic locking

JPA `@Version` on `workflow_instance.version` is the **only** incrementer. Do not write `version = version + 1` in SQL. Every append transaction locks the instance row (`SELECT … FOR UPDATE`) and changes `last_event_id`, so `version` rises by exactly one per transaction. Happy-path terminal (no crash) is **`version = 11`**. `failAt=CREATE_ORDER` ends `FAILED` at 3. `failAt=PROCESS_PAYMENT` ends `COMPENSATED` at 11.

### Inter-step I/O

Every activity receives the same `workflowInputJson` (JSONB re-serialized from instance `input_json`). `stepInputJson` is always `null`. The engine does **not** chain step N-1 output into step N. On instance `COMPLETED`, instance `output_json` is a copy of the last step’s output. Otherwise it is `null`.

### `failAt`

Demo failure injection on stubs only. If input JSON contains `"failAt":"PROCESS_PAYMENT"`, that stub returns `STUB_FORCED_FAILURE`. Unknown values are ignored; all steps succeed. The invoker does not interpret `failAt`.

### At-least-once (Phase 2)

Re-invoking a leftover `RUNNING` step can run the stub a second time when that attempt is not stored yet. Phase 6 stores a finished attempt in the worker database, so a later delivery of the same attempt does not execute again. A crash during execute, before that row commits, can still run twice. Phase 2 makes **progress** after crash.

### Timeouts (Phase 3, Phase 14)

Each ORDER activity has a 5-minute start-to-close timeout (`OrderWorkflowDecider.ACTIVITY_TIMEOUT`). It travels on the schedule command, and the projection stores it on `workflow_step.deadline_at` using the engine `Clock`. A workflow task has its own deadline (`workflow.workflow-task.timeout-ms`, default 10 s) on `workflow_instance.workflow_task_deadline_at`.

`TimeoutPoller` loads open instances on startup and every `workflow.timeout.interval-ms`. A due activity deadline appends `ACTIVITY_TIMED_OUT` with error `TIMED_OUT`. `attempt` does not increase and the activity is not called again. The decider treats the timeout as a failure: it fails the workflow, or compensates first. A due workflow-task deadline appends `WORKFLOW_TASK_TIMED_OUT` and a new task with the next attempt. A late answer to the old attempt is discarded.

The poller does not submit through `WorkflowDispatcher`. The stub is not interrupted. If it returns afterward, its result is discarded.

---

## Named transactions

Each transaction fences the shard lease, locks the instance row, appends one or more history events, applies them to the projection, enqueues one visibility task for that shard, and commits. The visibility insert does not add a `@Version` increment. A rejected fence rolls the task back with the history. Tasks it scheduled are published only after the commit. The list index is updated later, on the `visibility-` thread of the server that holds the shard, and can lag.

| Name | Appends | Then |
|---|---|---|
| **Admit** | `WORKFLOW_ADMITTED`, `WORKFLOW_TASK_SCHEDULED(1)`. Instance `PENDING`, `version=0`, five steps `PENDING`, `attempt=0` | HTTP may return `201`. Only the INSERT winner submits the executor, which publishes the workflow task. |
| **Workflow-task accept** | `WORKFLOW_TASK_COMPLETED`, one event per new command (`ACTIVITY_SCHEDULED`, `WORKFLOW_COMPLETED`, `WORKFLOW_FAILED`), and a follow-up task if a result arrived after the task was scheduled | Publish the new activity tasks and the follow-up task. |
| **Workflow-task reject** | `WORKFLOW_TASK_FAILED` (`NON_DETERMINISTIC`, `BAD_COMMAND`, or `WORKER_FAILURE`) and `WORKFLOW_TASK_SCHEDULED(attempt+1)` | Publish the retry after its backoff. |
| **Activity result** | `ACTIVITY_COMPLETED` or `ACTIVITY_FAILED`, then `WORKFLOW_TASK_SCHEDULED(1)` if none is outstanding | Publish the workflow task. |
| **Timeout** | `ACTIVITY_TIMED_OUT` and/or `WORKFLOW_TASK_TIMED_OUT` with a retry, then a workflow task if none is outstanding | Publish the workflow task. |

The instance goes `PENDING→RUNNING` when its first activity is scheduled. The last activity result and the close are now two transactions: an instance `RUNNING` with all five steps `COMPLETED` is legal while the closing workflow task is outstanding.

---

## Database

Flyway only. `spring.jpa.hibernate.ddl-auto=none`. Migrations:

- `V1__init.sql` — instance + step tables, unique keys, status index, `updated_at` trigger.
- `V2__step_next_attempt_at.sql` — Phase 2: `workflow_step.next_attempt_at` and a partial index.
- `V3__step_deadline_at.sql` — Phase 3: `workflow_step.deadline_at` and a partial index.
- `V4__compensation_status.sql` — Phase 7: `COMPENSATING` / `COMPENSATED` statuses.
- `V5__workflow_event.sql` — Phase 13: the append-only `workflow_event` history.
- `V6__workflow_tasks.sql` — Phase 14: event `scheduled_event_id`, `payload_json`, `timeout_ms`; instance `last_event_id` and the outstanding workflow task (`workflow_task_scheduled_event_id`, `_attempt`, `_dispatch_at`, `_deadline_at`); step `scheduled_event_id`.
- `V12__visibility.sql` — Phase 20: `visibility_task` (one row per append transaction) and `workflow_visibility` (one row per execution). Not the history and not the GET projection. No idempotency key and no payloads.
- `V13__shard_ownership.sql` — Phase 21: `workflow_instance.shard_id`, `workflow_event.owner_id`, `shard_lease` (owner, epoch, engine-clock `leased_until`), and `visibility_task.shard_id` so each server indexes only shards it holds.
- `V14__runtime_role_flyway_history.sql` — Phase 22: revoke `workflow_runtime` on `flyway_schema_history` when that role exists. Roles and default privileges live in the Compose init scripts, not in Flyway. Those defaults cover the V12 and V13 tables.

JSON is `JSONB`. `started_at`, `completed_at`, `created_at`, and `updated_at` are `TIMESTAMPTZ` assigned by PostgreSQL (`now()`). `next_attempt_at` and `deadline_at` are written from the engine `Clock`. Tests must not assert equality with `Instant.now()` from the JVM.

### `workflow_instance`

| Column | Role |
|---|---|
| `id` | Server-generated UUID. Not a client business id. |
| `type` | Definition type (`ORDER`). |
| `definition_version` | Copied from `OrderWorkflowDefinition.version()` at admit (currently 1). |
| `status` | `PENDING` / `RUNNING` / `COMPLETED` / `FAILED` / `COMPENSATING` / `COMPENSATED`. |
| `input_json` | Opaque workflow input. |
| `output_json` | Last-step output on `COMPLETED`; otherwise `NULL`. |
| `current_step` | `NULL` if never started; running/last/failed step name otherwise. |
| `idempotency_key` | Required, unique, 1–128 chars. |
| `shard_id` | `floorMod(id.hashCode(), shard count)`, stored at admission and never updated. |
| `version` | JPA `@Version`. Happy path ends at 11. |
| `error` | Copy of failed step error. |
| `created_at` / `updated_at` | DB clock. `updated_at` is a `BEFORE UPDATE` trigger. |

Indexes: unique `idempotency_key`; `idx_workflow_instance_status` for the Phase 2 scanner (`WHERE status IN ('PENDING','RUNNING')`).

### `workflow_step`

| Column | Role |
|---|---|
| `id` | UUID. |
| `workflow_instance_id` | FK to instance. |
| `name` | Activity name (`CREATE_ORDER`, …). Unique per instance. |
| `position` | Zero-based definition order. Unique per instance. **This** is order, not name, not `started_at`. |
| `status` | `PENDING` / `RUNNING` / `COMPLETED` / `FAILED`. |
| `attempt` | 0 while `PENDING`; incremented on each step-start **and** each Phase 2 running-resume. |
| `input_json` | Always `NULL` in Phase 1/2. |
| `output_json` | Stub/activity output. |
| `error` | Set on `FAILED`. |
| `started_at` / `completed_at` | DB `now()` at start / complete-or-fail. |
| `next_attempt_at` | Phase 2. When a leftover `RUNNING` step is due. `NULL` means due now. `FAILED` ignores this. |
| `deadline_at` | Phase 3. Engine-clock end of the current attempt. `NULL` means no timeout. Due + `RUNNING` → `FAILED` / `TIMED_OUT`. Refreshed on running-resume. |

### How rows change (happy path, no crash)

Admit (one commit):

```
instance: PENDING, version=0, current_step=NULL, output_json=NULL
steps 0..4: PENDING, attempt=0, timestamps NULL
```

After first step-start, then invoke, then mid-step complete, … through workflow-complete:

See [Happy-path state table](#happy-path-state-table). Each line is one committed transaction touching the instance row (`version` +1).

---

## Step-by-step code flow

Diagrams of the same path, with the class that owns each decision, are in [`engine/code-flow.md`](engine/code-flow.md).

### A. `POST /api/v1/workflows` (request thread)

1. `BodySizeFilter` (highest precedence) rejects bodies over **65536** bytes with 413.
2. `WorkflowController.start` maps JSON to `StartWorkflowCommand` (`type`, `idempotencyKey`, `input` serialized with Jackson 3 to a `String`).
3. `StartWorkflowService.start`:
   - Validates type (`ORDER` only), key 1..128, non-blank input JSON. Failures → `InvalidStartWorkflowException` → HTTP 400, generic body.
   - When this process holds no shard, an existing key returns HTTP **200** and does not append. A new key is HTTP **503**.
   - **Admit transaction:** insert instance `PENDING` + five `PENDING` steps (`saveAndFlush`), with `shard_id` set. Unique violation on `idempotency_key` → reload by key → `AdmissionResult(created=false)` → HTTP **200**, **no submit**.
   - INSERT winner: `WorkflowDispatcher.submit(id)` then return `AdmissionResult(created=true)` with the **in-memory admit snapshot**. Do **not** reload after submit. HTTP **201** + `Location: /api/v1/workflows/{id}`. Body is always `PENDING` / `version=0` / `currentStep=null` / five `PENDING` steps.
4. The request thread never calls `Activity.execute`.

`WorkflowDispatcher` puts the id in an in-memory inflight set and runs `WorkflowExecutor.run` on `workflowTaskExecutor` (`workflow-*` daemon threads). If the id is already inflight, submit is a no-op (scanner vs admission race).

### B. Workflow-task loop (workflow thread, Kafka listener threads)

1. `WorkflowExecutor.run` reads the outstanding workflow task and publishes a `WorkflowTask` on `workflow.tasks`. The task carries the history up to its own scheduled event. `run` appends nothing.
2. The worker's `WorkflowTaskListener` runs `OrderWorkflowDecider`, which replays: for each forward activity it issues a schedule command, and stops at the first one without a result. If all succeeded, it completes with the last output. If one failed or timed out, it schedules `COMPENSATE_*` for the completed ones, newest first, then fails. The completion goes to `workflow.task.results`.
3. `WorkflowTaskResultListener` calls `onWorkflowTaskCompleted`. Under the row lock, a completion that does not name the outstanding task and attempt is discarded. `CommandMatcher` accepts or rejects. Accepted new commands are appended, then activity tasks are published on `activity.tasks`.
4. The worker's `TaskListener` runs the stub (or returns the stored result for that attempt) and publishes `ActivityCompletion` on `activity.results`.
5. `ActivityResultListener` calls `onActivityResult`: a result for an attempt that is no longer `RUNNING` is discarded. Otherwise the result is appended and a workflow task is scheduled, and the loop goes back to step 1.

Infrastructure failures on `run` are logged and stop. Listener failures propagate, so Kafka redelivers, and the redelivery is checked again against committed history. `GET` still returns 200 with the leftover.

### C. `GET /api/v1/workflows/{id}` (request thread)

`GetWorkflowService` loads the instance with steps (`ORDER BY position`). Missing id → 404. Leftovers (`PENDING` / `RUNNING` / `FAILED`) are returned as-is. Executor-thread failures are never HTTP 500 on GET.

### D. Recovery scanner (Phase 2, Phase 14)

`RecoveryScanner`:

- Runs once on `ApplicationReadyEvent` and every `workflow.recovery.interval-ms` (default 2000).
- Selects open instances (`PENDING`, `RUNNING`, `COMPENSATING`) and reads each history. The outstanding task is the newest `WORKFLOW_TASK_SCHEDULED` that nothing answered.
- Submits when that task is due and this process has not published it, or when a `RUNNING` activity's `next_attempt_at` is due inside its deadline.
- The executor remembers in memory which tasks it published. After a crash that record is empty, so the startup pass republishes every outstanding workflow task (lost-task recovery).
- Skips with WARN an open execution admitted before Phase 14 (no workflow-task events). Never selects terminal instances.

### E. Timeout poller (Phase 3, Phase 14)

`TimeoutPoller`:

- Runs once on `ApplicationReadyEvent` and every `workflow.timeout.interval-ms` (default 2000).
- A due activity `deadline_at` appends `ACTIVITY_TIMED_OUT`. A due `workflow_task_deadline_at` appends `WORKFLOW_TASK_TIMED_OUT` and a retry.
- Does not call `WorkflowDispatcher`.

---

## Happy-path state table

`N` is instance `version` **after** the commit. No crash.

| Transaction | Instance | What changed | `version` |
|---|---|---|---|
| Admit | `PENDING` | five × `PENDING`; events 1–2 | 0 |
| Accept task 1 | `RUNNING` | `CREATE_ORDER` scheduled (`RUNNING`, `attempt=1`) | 1 |
| Result | `RUNNING` | `CREATE_ORDER` `COMPLETED`; task 2 scheduled | 2 |
| Accept task 2 / result | `RUNNING` | `RESERVE_INVENTORY` | 3 / 4 |
| Accept task 3 / result | `RUNNING` | `PROCESS_PAYMENT` | 5 / 6 |
| Accept task 4 / result | `RUNNING` | `CREATE_SHIPMENT` | 7 / 8 |
| Accept task 5 / result | `RUNNING` | `SEND_NOTIFICATION` | 9 / 10 |
| Accept task 6 | **`COMPLETED`** | `WORKFLOW_COMPLETED`; instance `output_json` = last output | **11** |

`failAt=CREATE_ORDER`: schedule (1), failure (2), the decider fails the workflow (3) → `FAILED`, steps 1–4 `PENDING`.

`failAt=PROCESS_PAYMENT`: three forward rounds (6), `COMPENSATE_RESERVE_INVENTORY` and `COMPENSATE_CREATE_ORDER` rounds (10), close (11) → `COMPENSATED`. Compensation rows appear when they are scheduled.

---

## Scenarios

### 1. Happy path

`POST` → 201 admit snapshot → poll `GET` → `COMPLETED`, `version=11`, five `COMPLETED` steps, `attempt=1` each, instance output equals last step output.

### 2. Idempotent retry

Same `idempotencyKey` again → 200, same id, no second executor. If the first run already finished, stub counters do not increase.

### 3. Forced failure

`"failAt":"PROCESS_PAYMENT"` → payment fails, the two completed activities are compensated, `COMPENSATED` at `version=11`. `"failAt":"CREATE_ORDER"` → first activity fails, nothing to undo, `FAILED` at `version=3`. Unknown `failAt` → all succeed.

### 4. Validation / limits

Unknown `type` or missing key → 400. Unknown id → 404. Body > 64 KB → 413. Error JSON is generic (`Bad Request`, …). No SQL in the body.

### 5. Lost workflow task (Phase 14)

Admission committed `WORKFLOW_TASK_SCHEDULED` but the task never reached a worker. Client retries POST → 200 + id, **does not** submit. On the next process start, the recovery scanner reads history, finds the outstanding task, and publishes it. The saga completes at `version=11`.

### 6. Crash during an activity (Phase 2, Phase 6)

Leftover: instance `RUNNING`, one step `RUNNING`, `attempt=1`. A new engine republishes that activity task at the **same** attempt. The worker returns the stored result if the attempt already finished, so the stub runs once and the saga finishes at `version=11`.

A second JDBC connection can see `RUNNING` **while** `execute` is still blocked (commit-before-publish). That is required; inserting a `RUNNING` row by hand is not a substitute for the automated test.

### 7. Failed workflow after restart (Phase 2)

`FAILED` stays `FAILED`. Scanner does not select it. Stub invocation count does not increase.

### 8. Workflow task timeout and non-determinism (Phase 14)

A workflow task that is not answered before its deadline is timed out and rescheduled with the next attempt, after a backoff. A completion whose commands disagree with history is rejected (`NON_DETERMINISTIC`), and nothing is appended for its commands. Neither failure ends the execution; it waits for a worker that decides correctly. The Phase 2 retry cap (`RetryPolicy`, `RETRY_EXHAUSTED`) is removed; per-activity retry policy is Phase 23.

### 9. Executor-thread infrastructure failure

Persistence or `@Version` conflict on the `workflow-*` thread: log ERROR, stop, do not mark `FAILED`. GET is 200 with leftover. Scanner may submit again if the deadline is still in the future.

### 10. Activity timeout (Phase 3)

`CREATE_ORDER` is blocked inside `execute` (`RUNNING`, `attempt=1`, `version=1`, `deadline_at` set). A poller pass before the deadline changes nothing. Move the engine clock past `deadline_at` and scan again: `ACTIVITY_TIMED_OUT` is appended, and the decider fails the workflow: `FAILED`, error `TIMED_OUT`, attempt stays 1, later steps `PENDING`, `version=3`. Release the stub. The late success is discarded and does not start `RESERVE_INVENTORY`.

Restart after the deadline has passed: the new process does not invoke the stub again. `attempt` stays 1.

---

## What changed in Phase 2

Phase 1 left leftovers stuck on purpose: restart did **not** resume, and idempotent `200` did not start the executor. Phase 2 keeps the second rule and **adds a scanner** so leftovers make progress.

| Area | Phase 1 | Phase 2 |
|---|---|---|
| Never-started `PENDING` | Stuck | Scanner starts the first step |
| Leftover `RUNNING` | Stuck; no second invoke | Re-invoke, `attempt++` |
| `FAILED` | Terminal | Still terminal (not retried) |
| Idempotent POST `200` | Must not submit | Unchanged — scanner continues leftovers |
| Schema | `V1` only | `V2`: `workflow_step.next_attempt_at` |
| Definition | Step name only | `RetryPolicy` (max attempts, backoff) |
| Submit path | Admission called `TaskExecutor` + executor directly | `WorkflowDispatcher` (inflight set) used by admission **and** scanner |
| Executor walk | `startStep` only; non-`PENDING` stopped the whole run | `prepareStep`: skip `COMPLETED`, resume `RUNNING`, stop if not due / poison |
| Startup | No scan | `RecoveryScanner` on `ApplicationReadyEvent` + every 2s |
| Durability test | New context must **not** increment stub counter | New context **must** re-invoke (`attempt=2`) then complete |
| Tests | 24 | 26 (`WorkflowRecoveryTest`: pending resume + failed-not-retried) |

---

## What changed in Phase 3

Phase 2 would re-invoke a `RUNNING` step whenever `next_attempt_at` was due, with no limit on how long the attempt could sit there. Phase 3 adds that limit.

| Area | Phase 2 | Phase 3 |
|---|---|---|
| How long a step may stay `RUNNING` | Unbounded | `deadline_at` = engine clock + `StepDefinition.timeout` (ORDER: 5 minutes) |
| Deadline elapsed while `execute` is in progress | Invoke finishes and may complete the step | Poller commits `FAILED` / `TIMED_OUT`. Late success is discarded. |
| Deadline elapsed across a crash | Next process re-invokes (`attempt++`) | Next process fails the step. No second invoke. `attempt` stays. |
| Status value | `FAILED` for activity failure and `RETRY_EXHAUSTED` | Same `FAILED`. Timeout is the error text `TIMED_OUT`, not a new enum. |
| Schema | `V2` `next_attempt_at` | `V3` `deadline_at` |
| Startup | Recovery scan | Recovery scan and timeout scan |

A null `deadline_at` never times out. Rows that were already `RUNNING` when `V3` was added stay on the Phase 2 resume path until something refreshes the deadline.

**New types:** `RetryPolicy`, `WorkflowDispatcher`, `RecoveryScanner`. **New config:** `workflow.recovery.enabled` (default true), `workflow.recovery.interval-ms` (default 2000). **Clock** bean for due-time. Daemon `TaskScheduler` so recovery ticks do not keep the JVM alive after shutdown.

**Unchanged on purpose:** REST paths, admit snapshot (`201` still `PENDING`/`version=0`), no Kafka, no worker module, no compensation, stubs still canned JSON. No `TIMED_OUT` status value.

---

## What changed in Phase 14

| Area | Phase 13 | Phase 14 |
|---|---|---|
| Who decides the next step | `WorkflowExecutor` walking step rows | Worker `OrderWorkflowDecider`, replaying history |
| Source of truth | Instance and step rows; history written beside them | History; rows are a projection of it |
| Events | Step-level (`STEP_STARTED`, …) | `WORKFLOW_TASK_*`, `ACTIVITY_*`, `WORKFLOW_COMPLETED` / `FAILED` |
| Topics | `activity.tasks`, `activity.results` | Plus `workflow.tasks`, `workflow.task.results` |
| Compensation | Engine inserted all `COMPENSATE_*` rows on failure | Decider schedules each compensation; its row appears then |
| Terminal versions | 10 / 2 / 10 | 11 / 3 / 11 |
| Lost work | Scanner republished from rows | Scanner republishes the outstanding workflow task from history; workflow-task timeout retries |
| Schema | `V5` | `V6__workflow_tasks.sql` |

**Unchanged on purpose:** REST paths and `GET` body shape, admit snapshot (`201` still `PENDING`/`version=0`), activity topics, Phase 6 attempt dedupe, `failAt` only in the worker's `test` profile, stubs still canned JSON.

An execution still open from Phase 13 code has no workflow-task history and is not resumed. Drop the local volume (`docker compose down -v`) when upgrading.

---

## What changed in Phase 20

| Area | Phase 14 | Phase 20 |
|---|---|---|
| "Where are the workflows?" | `GET /api/v1/workflows/{id}` only | That point read, plus `GET /api/v1/workflows` |
| What the list reads | — | `workflow_visibility`, fed by `visibility_task` rows written in the append transaction |
| Consistency | `GET` matches the last commit | `GET` by id still does. The list can lag by about one indexer pass (default 1s) |
| `@Version` | 11 / 3 / 11 | Unchanged. The visibility insert does not bump it |

The indexer runs on a `visibility-` thread. It does not touch the projection. An older or redelivered task does not move a row backwards. `task_queue` is null until Phase 15. List results omit input, output, and the idempotency key. Phase 21 limits each server to tasks for shards it holds; see the next section. Phase 22 requires the bearer token on this list, the same check as `GET` by id.

## What changed in Phase 21

History appends are fenced by shard. `shard_id` is `floorMod(workflowId.hashCode(), 16)` by default and is stored on the execution. `shard_lease` records the one owner and an epoch. The `shard-lease-` thread renews the lease from the engine clock. A second process uses its own Kafka consumer group, acknowledges results for shards it does not hold, and does not append. The same rule covers visibility: the append transaction writes one `visibility_task` after the fence, with that execution's `shard_id`, and this process indexes only shards it holds. A second server does not race the upsert. Graceful shutdown clears the owner immediately. A crash leaves the row until the lease expires. Compose starts one engine. Phase 22 does not raise `replicas`; how to run more is [`docs/production.md`](docs/production.md). `@Version` on the happy path is still 11, `failAt=CREATE_ORDER` is still 3, and `failAt=PROCESS_PAYMENT` is still 11.

Drop the local volume when upgrading (`docker compose down -v`). Rows from before `V13` are not given a real shard id.

---

## What changed in Phase 22

| Area | Before | Phase 22 |
|---|---|---|
| `/api/v1/**` | Open on the laptop | Bearer API key. Missing or unknown → `401`. Health stays open. |
| TLS | Engine published on 8080 | Caddy on `https://127.0.0.1:8443`. Engine port not published. |
| Database login | One superuser-style app user | Flyway migrator, runtime DML-only. Same split on the worker database. |
| Namespaces, retention, CI, extra replicas | Roadmap bullets | Design in [`docs/production.md`](docs/production.md). Compose stays one engine. |

`@Version` counts are unchanged (11 / 3 / 11). Drop the local volume when upgrading (`docker compose down -v`).

---

## Current code vs the end goal

The **end goal** is a production-ready Temporal clone: history, deterministic replay, task-queue matching, and worker SDKs. Phases 1–7 are the current-state core. The clone roadmap starts at Phase 13 (history log), then workflow tasks, matching, a Java workflow SDK, and history-backed timers, signals, and queries. Phases 8 and 9 are optional current-state work and are not that path.

Since Phase 14 the history in Postgres is the source of truth, and the instance and step rows are a projection. Kafka carries workflow and activity tasks until matching (Phase 15) replaces that dispatch model with task queues and task tokens.

### Topology

| Concern | Now (Phases 20, 21, and 22) | Later |
|---|---|---|
| Processes | Engine JVM + one worker JVM. `/api/v1` requires a bearer token. | Optional split into service-owned workers (Phase 8). |
| Compose | Postgres, worker Postgres, Kafka, one engine, one worker, and Caddy on `127.0.0.1:8443`. The engine port is not published. | No five microservices. `replicas` stays 1. |
| Who runs activities | Worker process implements `Activity` from `engine-api` and skips a stored attempt | Stubs still return canned JSON. No card network or stock database. |
| Engine replicas | Compose runs one engine. A second process appends and indexes visibility only for shards it leases (Phase 21). | N replicas are a deployment of that lease. See `docs/production.md`. Compose stays at 1. |

### How a step runs

**Now (Phase 14):** commit-before-publish, with the decision in the worker.

1. Engine commits `WORKFLOW_TASK_SCHEDULED`, then publishes the workflow task.
2. Worker replays history and returns commands.
3. Engine commits `WORKFLOW_TASK_COMPLETED` and `ACTIVITY_SCHEDULED` (step `RUNNING`), then publishes the activity task. It does not wait for the worker.
4. Worker executes the activity, or returns the stored result for that `(workflowId, step, attempt)`.
5. Engine commits `ACTIVITY_COMPLETED` or `ACTIVITY_FAILED` with the next workflow task, and the loop repeats.

The producer waits for the broker ack only. An outbox can still replace the direct publish.

### Recovery

| Now | End goal |
|---|---|
| Scanner reads history for shards this process holds and republishes the outstanding workflow task, and a due `RUNNING` activity at the same attempt. The shard owner appends and indexes visibility. | More processes are a deployment of the Phase 21 lease, described in `docs/production.md`. Phase 22 does not set Compose `replicas` above 1. |
| Inflight set is in-memory (one process) | Optional Phase 9 claims current-state rows. The clone uses one shard owner per execution history (Phase 21). |
| `FAILED` is never retried, including error `TIMED_OUT` | Retry policy on `FAILED` can be turned on once backoff/`next_attempt_at` are used for that path. A distinct `TIMED_OUT` status waits until a phase branches on it. |

### Time, failure, and side effects

| Concern | Now | End goal |
|---|---|---|
| Time | Per-attempt `deadline_at` (ORDER: 5 minutes). Poller fails a due `RUNNING` step with `TIMED_OUT`. Backoff field exists; ORDER uses zero delay. | Phase 17: timers are history events. The poller is not that. |
| Activity failure | `failAt=CREATE_ORDER` ends `FAILED` at version 3 and leaves later steps `PENDING`. `failAt=PROCESS_PAYMENT` compensates completed steps and ends `COMPENSATED` at version 11. | Real side effects still use the Phase 6 completion row. Per-activity retry policy is Phase 23. |
| Double invoke after crash | A delivery that arrives before the worker commits the attempt can run the stub again. After that row exists, the same attempt is not executed again. Stubs still have no money/stock. | Real payment and inventory calls use this store. A crash during execute, before the row commits, can still run twice. |
| `failAt` | Worker honors it only when `spring.profiles.active=test`. | Unchanged. |

### API and definitions

| Now | End goal |
|---|---|
| `POST`, `GET` by id, and a visibility list. No cancel, signal, `?wait=`, or lookup-by-key. | Signals and queries are Phase 17, recorded in history. `GET` of the projection is not a query handler. |
| ORDER is hand-written deterministic decision code in the worker (`OrderWorkflowDecider`). | Phase 16 moves ORDER into a workflow function on the Java SDK. Branching is that code, not a step-row interpreter. Not BPMN, not a designer. |
| Activity records in `engine-api`. Spring Kafka serializes them as JSON on the topics. | Workers depend on `engine-api`, not on `engine`. |

### Data that stays vs data that appears later

**Stays:** `workflow_instance` / `workflow_step` as the projection `GET` reads. `@Version`. `definition_version`. `attempt`. `idx_workflow_instance_status`.

**Already added:** `next_attempt_at`, `deadline_at`, the `workflow_event` history (Phase 13), the workflow-task columns (Phase 14), the visibility index (Phase 20), and `shard_id` / `shard_lease` / `owner_id` (Phase 21). Phase 22 adds no workflow table; `V14` only revokes the runtime role on `flyway_schema_history`.

**Planned with the clone:** Outbox only by replacing the direct publish path. `CANCELED` and a distinct `TIMED_OUT` status wait until a phase branches on them. Task queues (Phase 15) fill `workflow_visibility.task_queue`, which is null today.

### Picture

```
Now (Phase 14)
  Client → Engine HTTP → admit commit (WORKFLOW_ADMITTED, WORKFLOW_TASK_SCHEDULED)
      → workflow-* thread → workflow.tasks → worker decider replays history
      → workflow.task.results → engine matches commands → commit → activity.tasks
      → worker stub.execute (deduped per attempt) → activity.results → engine commit + next workflow task
      ↘ workflow task unanswered → TimeoutPoller → WORKFLOW_TASK_TIMED_OUT, attempt + 1
      ↘ activity deadline due → ACTIVITY_TIMED_OUT → decider fails or compensates
      ↘ restart → scanner reads history, republishes the outstanding workflow task

Next (Phase 15)
  Task queues and task tokens replace the per-kind topics; sticky workers keep a hot execution cached.
```

Phase 20 does not change that decision loop. Each append, after the shard fence, also enqueues a visibility task. The `visibility-` thread on the shard owner updates the index. `GET /api/v1/workflows` reads it and can lag the point read. A second engine does not index the same execution.

If a sentence in this README and [`docs/architecture.md`](docs/architecture.md) disagree, the architecture doc wins.

---

## HTTP contract

Base path `/api/v1`. JSON. Bearer token required (`Authorization: Bearer`). `/actuator/health` is open.

| Method | Path | Result |
|---|---|---|
| `POST` | `/api/v1/workflows` | Admit. `201` + Location + admit body, or `200` existing snapshot |
| `GET` | `/api/v1/workflows/{id}` | Current snapshot, steps by `position`. Point read of the projection. |
| `GET` | `/api/v1/workflows` | Visibility list. `type`, `status`, `startTimeFrom` (inclusive), `startTimeTo` (exclusive), `pageSize` 1..100 (default 100), opaque `nextPageToken`. No input, output, or idempotency key. Can lag `GET` by id. |
| `GET` | `/scalar` | Interactive Scalar API reference (try-it-out) |
| `GET` | `/v3/api-docs` | OpenAPI 3 JSON |

No cancel, signal, GET-by-key, or `?wait=` in this phase. A bad list filter or token is `400`.

Request:

```json
{
  "type": "ORDER",
  "idempotencyKey": "order-1001",
  "input": { "customerId": "cust-9", "amountCents": 4999 }
}
```

`201` body: `status=PENDING`, `version=0`, `currentStep=null`, five `PENDING` steps, `output=null`. That is **not** terminal.

Statuses: `401` missing or unknown bearer token, `400` validation, `404` unknown id, `413` payload too large, `503` when the database is unreachable on the **request** thread or this process holds no shard for a new key, `500` unexpected request-thread failure (generic body, no SQL, no credential). An existing idempotency key is still `200`. Executor-thread failures are not HTTP 500.

---

## Configuration

`engine/src/main/resources/application.yml`:

```yaml
server.port: 8080
spring.datasource: jdbc:postgresql://localhost:5432/workflow as workflow_runtime
spring.jpa.hibernate.ddl-auto: none
spring.flyway.enabled: true
# SPRING_FLYWAY_USER=workflow_migrator when running against Compose Postgres
workflow.auth.api-keys: ${WORKFLOW_AUTH_API_KEYS:}  # empty refuses startup
management.endpoints.web.exposure.include: health
workflow.recovery.enabled: true
workflow.recovery.interval-ms: 2000
workflow.timeout.enabled: true
workflow.timeout.interval-ms: 2000
workflow.workflow-task.timeout-ms: 10000
workflow.workflow-task.retry-initial-backoff-ms: 1000
workflow.workflow-task.retry-max-backoff-ms: 60000
workflow.visibility.enabled: true
workflow.visibility.interval-ms: 1000
workflow.visibility.batch-size: 100
workflow.dispatch.workflow-tasks-topic: workflow.tasks
workflow.dispatch.workflow-task-results-topic: workflow.task.results
workflow.shard.count: 16
workflow.shard.lease-ms: 30000
workflow.shard.renew-interval-ms: 10000
```

`workflow.shard.owner-id` defaults to a new id per process and is part of the Kafka consumer group id. `workflow.shard.prefer` is empty (this process may take every shard) or a list such as `0-7`.

Set `workflow.recovery.enabled=false` only in tests that plant leftovers before a second process should resume them. `workflow.timeout.enabled=false` stops the poller only, including workflow-task timeouts. `workflow.visibility.enabled=false` stops the indexer schedule only; it does not stop append transactions from enqueueing tasks. With the schedule on, each server indexes only shards it holds.

---

## Tests

```text
# Rancher Desktop
export DOCKER_HOST=unix://$HOME/.rd/docker.sock
export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock

mvn test
```

Testcontainers starts its own `postgres:16`. You do not need Compose for tests.

| Class | What it proves |
|---|---|
| `WorkflowApiTest` | HTTP admit snapshot, poll to terminal, idempotency, `failAt`, 400/401/404/413, health open, Scalar UI |
| `ApiKeyAuthFilterTest` | Bearer prefix match, generic 401/403 bodies, credential absent from the log |
| `RuntimeRolePrivilegeTest` | Flyway as `workflow_migrator`; `workflow_runtime` cannot `CREATE TABLE` and can change `visibility_task`, `workflow_visibility`, and `shard_lease` |
| `WorkerRuntimeRolePrivilegeTest` | Same split on the worker database |
| `WorkflowExecutionTest` | Version 11, recorded history, `failAt`, concurrent admit, blocked-stub admit snapshot, replay of every accepted task reproduces the appended commands |
| `WorkflowTaskTest` | Non-deterministic command fails the task and appends nothing; stale completions discarded; worker failure and bad command retried; follow-up task |
| `CommandMatcherTest` | Match-or-extend rule without Spring |
| `WorkflowDurabilityTest` | Second connection sees `RUNNING`; new engine republishes the same attempt |
| `WorkflowRecoveryTest` | Lost workflow task republished from history after restart; `FAILED` not retried |
| `WorkflowTimeoutTest` | Activity deadline → `FAILED` / `TIMED_OUT`; late success discarded; restart does not re-invoke; unanswered workflow task retried with attempt 2 |
| `WorkflowPersistenceTest` | Flyway v14, unique keys, `@Version` starts at 0 |
| `VisibilityIndexerTest` | One task per admit, no version bump, out-of-order apply, redelivery, late commit, bounded drain |
| `VisibilityApiTest` | List by status and type after the index catches up, pagination, bad filter is 400, `GET /{id}` unchanged |
| `BodySizeFilterTest` | 64 KB cap without Spring |
| `WorkflowExecutorPackageTest` | `runtime` and `history` bytecode does not name the worker module |
| `ShardOwnershipTest` | Two engines, one Postgres: one owner per shard, fenced stale append writes no visibility task past history, each server indexes only its shards, takeover after the clock passes the lease, immediate release on shutdown |
| `OrderWorkflowDeciderTest` | ORDER replay: first task, extension, completion, compensation, determinism, unknown version |
| `ActivityIdempotencyTest` | Second delivery of the same attempt does not execute; a restarted worker republishes the stored result |

Manual leftover checks (SQL plant + restart) are described in the Phase 2 PR discussion; automated tests are the gate.

---

## Roadmap

| Phase | Status | Focus |
|---|---|---|
| 1 | Done | Admit-then-run, stubs, REST, commit-before-invoke, no resume |
| 2 | Done | Scanner, `RUNNING` re-invoke, `FAILED` left alone, retry policy + `next_attempt_at` |
| 3 | Done | Timeout poller: `deadline_at`, `FAILED` / `TIMED_OUT`, late completion discarded |
| 4 | Skipped | The worker contract was already `Activity` in `engine-api` |
| 5 | Done | Kafka plus one worker. Republish keeps the same attempt. |
| 6 | Done | Worker stores a finished attempt and skips a second execute. |
| 7 | Done | Linear compensation after a forward failure. |
| 8 | Not planned | Optional worker split. Phase 15 task queues are the clone's way to split workers. |
| 9 | Not planned | Superseded by Phase 21 shard ownership. |
| 10, 12 | Withdrawn | See `docs/architecture.md`. |
| 11 | Planned | Observability on the history service. |
| 13 | Done | Append-only history log in `workflow_event`. |
| 14 | Done | Workflow tasks: a worker replays history and returns commands. |
| 15 | Planned | Matching: task queues, task tokens, sticky workers. |
| 16 | Planned | Java workflow SDK. ORDER becomes a workflow function. |
| 17 | Planned | Durable timers, signals, and query handlers. |
| 18 | Planned | Versioning with patch markers. |
| 19 | Planned | Child workflows and continue-as-new. |
| 20 | Done | Visibility: list and search fed from history. `GET` by id stays the projection. Each server indexes only shards it holds. The list requires the bearer token. |
| 21 | Done | Shard ownership: one history owner per execution, and that owner indexes its visibility tasks. Compose stays one engine replica. |
| 22 | Done for auth, TLS, and DB roles | The visibility list is under the same bearer check. Namespaces, retention, extra replicas, and CI are design-only in `docs/production.md`. |
| 23 | Planned | Cancellation, termination, activity heartbeats, per-activity retry policy. |

Do not set Compose `replicas` above 1. Phase 21 is the ownership rule. Phase 22 documents how to run more than one process and leaves the laptop file at one.
