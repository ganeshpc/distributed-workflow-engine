# Distributed Workflow Orchestration Platform

| Field | Value |
|---|---|
| **Author** | Engineering |
| **Date** | 2026-09-13 |
| **Status** | Draft. Phases 1–3, 5–7, and 13–23 are implemented. Phase 4 was skipped. Phases 8 and 9 are not planned. Phases 10 and 12 are withdrawn. The product aim is a production-ready Temporal clone. Phase 13 is the history log. Phase 14 makes history the source of truth. Phase 15 matches tasks onto named queues, with opaque task tokens and sticky workflow workers. Phase 16 replays the ORDER saga as a Java workflow function on that path: a sticky task is the cached history plus the new events. Phase 17 adds durable timers, signals, and queries on that path. Phase 18 records a version marker so changed workflow code can replay older history, including on a sticky task. Phase 19 adds child workflows and continue-as-new as new runs on the parent's shard: each new run starts with an empty history and its own task token, and does not reuse another run's sticky cache. Pending timers and signals are not copied onto that run. Phase 20 lists every execution from a visibility index that can lag history. Phase 21 lets only the owner of the execution's stored shard append history and index that execution. Phase 22 requires a bearer token on every `/api/v1` route (the visibility list, signals, queries, cancel, and terminate), terminates TLS at the Compose edge, and splits database roles. Phase 23 cancels and terminates on that same history, and heartbeats and retries use the Phase 15 task token, only on that owner. Kafka remains the carrier. Namespaces, retention, extra Compose replicas, Kafka SASL, and CI stay design-only in [`docs/production.md`](production.md). Where an early section still says Phase 1 is the next slice, [Incremental Roadmap](#incremental-roadmap) is the status to follow. |
| **Type** | Architecture + incremental implementation plan |
| **Code in this revision** | Phases 1–3, 5–7, and 13–23. History is the source of truth. The worker replays a Java workflow function and returns commands. Matching puts workflow tasks and activity tasks on separate named queues, binds each outstanding attempt to an opaque token, and can keep a hot execution on one worker by sending only the new events. The SDK replays the cached full history plus those events. A timer is a history event fired from a Postgres row by the shard owner. A signal, a cancel, and a terminate are history events from HTTP, appended only by that owner, and each of those routes requires the bearer token. A query replays history on a worker and appends nothing, on any server, and requires the same token. A version marker in that list lets changed code replay older history. A child or a continued run is a new execution on the parent's shard. Cancel is cooperative and ends `CANCELED`. Terminate closes the execution immediately as `TERMINATED` and abandons a running child. Heartbeats and activity retries are matching state on the task-token path; history records only the final activity outcome, and only the owner writes them. `GET` by id reads the projection. `GET /api/v1/workflows` reads a visibility index that can lag, including `CANCELED` and `TERMINATED`. Each server indexes only shards it holds. TLS ends at the Compose edge proxy. Flyway uses the migrator role and the process uses a DML-only runtime role. Flyway's current version is 15. |

Honesty labels used throughout:

- **Implemented** — in this tree and covered by tests.
- **Skipped** — considered, and not built, because the seam was already clean (Phase 4).
- **Not planned** — will not be built on this roadmap (Phases 8 and 9).
- **Withdrawn** — an earlier sketch that a later phase replaced (Phases 10 and 12).
- **Planned** — still ahead (Phase 11 observability beyond logs and health). A section titled Phase 1 records that slice. It is not the running system.

| Phase | Status | What shipped, or why it did not |
|---|---|---|
| 1 | Implemented | Durable admit-then-run `ORDER` saga, Postgres, REST start/get. The in-process invoker is gone (Phase 5). |
| 2 | Implemented | Recovery scanner. Row re-invoke with `attempt++` was replaced in Phase 14. |
| 3 | Implemented | `TimeoutPoller` and `deadline_at`. Failing the instance in that poller was replaced by history events (Phase 14) and per-activity retry (Phase 23). |
| 4 | Skipped | `Activity` was already in `engine-api`. |
| 5 | Implemented | Kafka as the task carrier, and one worker process. Direct publish after commit. No outbox table. |
| 6 | Implemented | Worker `activity_completion` dedupes a finished attempt. |
| 7 | Implemented | Compensation. Since Phase 16 that walk is a try/catch in `OrderWorkflowImpl`. |
| 8 | Not planned | Service-owned worker split. Phase 15 task queues are how workers scale. |
| 9 | Not planned | `SKIP LOCKED` on current-state rows. Phase 21 shard ownership replaced it. |
| 10 | Withdrawn | Signals, timers, and branches as updates to step rows. Phase 17 records them as history. |
| 11 | Planned | Metrics, traces, and an optional UI. Logs and `/actuator/health` are already required. |
| 12 | Withdrawn | A second worker protocol. Phase 15 kept Kafka. |
| 13 | Implemented | Append-only `workflow_event`. |
| 14 | Implemented | Workflow tasks. History is the source of truth. The projection is derived. |
| 15 | Implemented | Named queues, task tokens, sticky workers. Kafka stays the carrier. |
| 16 | Implemented | Java workflow SDK. `OrderWorkflowImpl` is the saga. |
| 17 | Implemented | Durable timers, signals, and queries. |
| 18 | Implemented | Version markers (`getVersion` / `MARKER_RECORDED`). |
| 19 | Implemented | Child workflows and continue-as-new, on the parent's shard. |
| 20 | Implemented | Visibility list that can lag the projection. |
| 21 | Implemented | One shard owner appends and indexes each execution. |
| 22 | Implemented | Bearer auth, TLS at Caddy, DML-only runtime role. Namespaces, retention, extra Compose replicas, Kafka SASL, and CI are specified in [`docs/production.md`](production.md) and are not built here. |
| 23 | Implemented | Cancel, terminate, heartbeats, and per-activity retry. |

There is no phase after 23 on this roadmap. Flyway's highest engine migration is **15** (`V15__cancel_heartbeat_retry.sql`). There is no `V8` and no `V10`. The worker database's highest migration is **3**.

---

## Current contract

This section is the present-tense contract for how the system works. Phase sections below record what each phase introduced. Where a later phase changed an earlier rule, the earlier section says so and points here. If an earlier sentence disagrees with this section, this section wins.

### Transaction model

PostgreSQL history is the source of truth. One local database transaction appends `workflow_event` and updates the projection. Kafka is written after that transaction commits. There is no outbox table and no XA transaction.

`StartWorkflowService` and `WorkflowExecutor` open transactions with `TransactionTemplate`. They do not carry `@Transactional` on a method that both writes workflow state and invokes an activity or waits for Kafka.

**Admit transaction** (`StartWorkflowService.insert`):

1. Choose an id whose shard this process holds, then `ShardOwnership.fence` that shard.
2. Insert `workflow_instance` as `PENDING`, `version` 0, `lineage_id` equal to `id`, `shard_id`, `definition_version` from the definition (`ORDER` is 1), `task_queue` from the definition (`order-workflows`), `current_step` null, `output_json` null, and one `PENDING` step per forward activity (`attempt` 0, null I/O and timestamps).
3. Append `WORKFLOW_ADMITTED` (event 1, the input) and `WORKFLOW_TASK_SCHEDULED` (attempt 1). The row is inserted once, still at version 0.
4. Mint the first workflow-task token in that same transaction (`TaskAttempts.mintWorkflow`).
5. Enqueue one `visibility_task` and insert it in `beforeCommit`. That insert does not add a second `@Version` increment.

After commit, only the INSERT winner calls `WorkflowDispatcher.submit`. A unique violation on `uq_workflow_instance_idempotency_key` reloads the existing row, returns it, and does not submit.

**Every later append** fences the execution's stored `shard_id` before it dirties the instance, locks the instance with `SELECT … FOR UPDATE`, and appends at least one event. `WorkflowHistory.append` runs in that transaction (`@Transactional(MANDATORY)`): it assigns `last_event_id + 1`, `WorkflowProjection` applies the event, and one visibility task is enqueued for `beforeCommit`. `workflow_event` rows are not updated or deleted.

JPA `@Version` on `WorkflowInstanceEntity.version` is the only optimistic-lock incrementer. There is no `@Version` on any other entity. `shard_lease.epoch` is a fencing token, not `@Version`. Do not write `version = version + 1` in SQL. Each append dirties `last_event_id`, so version rises by one per append transaction. A discarded message appends nothing and leaves version unchanged. Heartbeats and promotion of a `WAITING` activity retry do not append, so they do not change version.

Publish runs in `afterCommit` (`KafkaTaskPublisher`). The producer waits up to 10 seconds for the broker ack. A failed publish is logged. The row stays outstanding and the scanner republishes it. `Activity.execute` runs in the worker, outside any engine transaction.

**`PENDING` → `RUNNING`.** Admission leaves the instance `PENDING`. The first `WORKFLOW_TASK_COMPLETED` moves `PENDING` to `RUNNING` in that same transaction, including when the task schedules no activity. A forward `ACTIVITY_SCHEDULED` also sets `RUNNING` if the instance is still `PENDING`. A compensation schedule sets `COMPENSATING` instead. A rejected or timed-out workflow task does not move `PENDING`. There is no separate instance-only `RUNNING` transaction. Phase 1 folded this into the first step-start transaction; Phase 14 replaced that rule.

ORDER schedules its first activity in that first completion, so the terminal versions stay **11** (happy path `COMPLETED`), **3** (`failAt=CREATE_ORDER`, `FAILED`), and **11** (`failAt=PROCESS_PAYMENT`, `COMPENSATED`). Through Phase 13 those terminals were 10, 2, and 6 (or 10 on the compensation path). The Phase 1–13 transition table is history.

The last activity result and the instance close are two transactions. Instance `RUNNING` with every forward step `COMPLETED` is legal while the closing workflow task is outstanding.

A child start or continue-as-new writes the parent event and the new run in one local Postgres transaction. The new run's task token is minted when that task is first routed for publish, not inside the parent's dirty transaction, so the parent's version rises once and the new run stays at 0.

### Crash contract

`RecoveryScanner` loads `PENDING`, `RUNNING`, and `COMPENSATING` executions on a shard this process holds or prefers. It submits `WorkflowDispatcher` when a workflow task or a same-attempt activity republish is due. It does not append. `WorkflowExecutor.run` publishes and, on that same pass, promotes a due `activity_retry` row in `WAITING` after fencing. Terminal `FAILED`, `COMPENSATED`, `COMPLETED`, `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED` are not selected. An idempotent `POST` that returns 200 does not submit.

An open execution with no `WORKFLOW_TASK_SCHEDULED` is skipped with a warning (a row admitted by Phase 13 code). If history and `workflow_task_scheduled_event_id` disagree, the scanner skips it with an error.

After a restart the in-memory set of published workflow tasks is empty, so the startup pass republishes every outstanding workflow task on a shard this process holds. A due activity deadline is not submitted for another invoke. `TimeoutPoller` records it.

| Leftover | Behavior |
|---|---|
| Outstanding workflow task, not published by this process, dispatch time due | The owner publishes it on the queue the matching row names, same attempt and token. A non-owner leaves it. |
| Outstanding workflow task past `workflow_task_deadline_at` | `TimeoutPoller` appends `WORKFLOW_TASK_TIMED_OUT` and `WORKFLOW_TASK_SCHEDULED` at `attempt + 1`, and mints a new workflow-task token. A late completion for the old attempt appends nothing. |
| Step `RUNNING`, retry phase `IN_FLIGHT` or no retry row, `deadline_at` still in the future, `next_attempt_at` due | Republish that activity at the same attempt and token. Append nothing. |
| Step `RUNNING`, `activity_retry` phase `WAITING`, `next_attempt_at` due | The owner publishes the next attempt with a new token. Append nothing. `@Version` does not change. A non-owner leaves the row `WAITING`. The row survives restart. |
| Step `RUNNING`, `deadline_at` due, and the retry policy allows another attempt | Schedule that attempt (`WAITING`) and append nothing. Do not invoke inside the engine. |
| Step `RUNNING`, `deadline_at` due, and the policy does not allow another attempt | Append `ACTIVITY_TIMED_OUT` with error `TIMED_OUT` and that attempt, then a workflow task when none is outstanding. The step becomes `FAILED`. The instance status stays for the workflow function to close. |
| Step `RUNNING`, `heartbeat_deadline_at` due | Same split as a start-to-close deadline. The error string is `HEARTBEAT_TIMEOUT`. The final history event, when the policy is exhausted, is still `ACTIVITY_TIMED_OUT`. A non-owner does not write it. When both deadlines are due, the error is `HEARTBEAT_TIMEOUT`. |
| Sticky delivery past its schedule-to-start deadline, or a worker cache miss | Republish the same attempt on the normal queue with full history. Append nothing. Only inside a transaction that has fenced the stored shard. |
| Unfired row in `workflow_timer` | The owner appends `TIMER_FIRED` once, deletes the row, and schedules a workflow task when none is outstanding. A non-owner leaves the row. |
| `WORKFLOW_TERMINATED` committed | Nothing else is appended. That transaction already deleted `workflow_timer` and `activity_retry` rows for the run. |

Phase 1 left a crash mid-step at `RUNNING` and did not resume. Phase 2 re-invoked and incremented `attempt`. Phase 14 replaced that with republish-from-history. The rows above are the live contract.

### Timeouts

Deadlines use the engine `Clock`. `started_at` and `completed_at` use PostgreSQL `now()`. There is no workflow-execution timeout and no `TIMED_OUT` status value.

| Clock | Default | What a due deadline does |
|---|---|---|
| Activity start-to-close | On `SCHEDULE_ACTIVITY`. `ORDER` is 5 minutes (`OrderWorkflow.ACTIVITY_TIMEOUT`). Stored on `workflow_step.deadline_at`. | See the crash table. Null means no deadline. |
| Activity heartbeat | Optional `heartbeatTimeoutMillis` on the same command. `ORDER` sends null. Stored on `heartbeat_deadline_at`. | See the crash table. |
| Worker wait for a heartbeat reply | `workflow.heartbeat.timeout-ms` = 5000, on the worker | The worker stops waiting. The activity keeps running. This is not the engine heartbeat deadline. |
| Workflow task | `workflow.workflow-task.timeout-ms` = 10000, from `workflow_task_dispatch_at` | `WORKFLOW_TASK_TIMED_OUT` and a retry. The execution stays open. |
| Workflow-task retry delay | `retry-initial-backoff-ms` = 1000, doubled per attempt, cap `retry-max-backoff-ms` = 60000. Attempt 1 waits 0. | No extra status. There is no attempt cap. |
| Sticky schedule-to-start | `workflow.matching.sticky-schedule-to-start-ms` = 5000 | Redirect. No history event. |
| Activity republish spacing | `workflow.dispatch.republish-after-ms` = 30000 | Same-attempt republish. No history event. |
| Durable timer | `workflow.timer.interval-ms` = 1000, `batch-size` = 100 | `TimerPoller` appends `TIMER_FIRED`. `TimeoutPoller` does not. |
| Query HTTP wait | `workflow.query.timeout-ms` = 3000 | HTTP 504. No history event. |

`TimeoutPoller` (`workflow.timeout.interval-ms` = 2000) writes the activity and workflow-task timeout transactions and promotes due `WAITING` retries. It does not interrupt the activity thread. A result whose token was consumed appends nothing. `workflow.recovery.interval-ms` is 2000.

### Idempotency

- `idempotencyKey` is required, 1..128 characters. Missing, blank, or longer is HTTP 400. The unique index is `uq_workflow_instance_idempotency_key`. One INSERT wins and submits once. The loser returns 200 and the original snapshot, even when the input differs, and even when this process holds no shard. A new key when this process holds no shard is 503. There is no GET-by-key.
- The worker database table `activity_completion` has primary key `(workflow_id, step_name, attempt)`. Flyway for that database is `classpath:db/worker` (`V1` the row, `V2` `task_token`, `V3` `error_type`). A second delivery of a stored attempt publishes the stored result and does not call `execute`. Two deliveries that both miss may both execute. The primary key keeps one row. A crash before that commit can execute again. The engine database does not contain this table.
- `task_attempt.token` is a random UUID string, not derived from the workflow id, and it is not logged at INFO. A completion applies only when kind, workflow, scheduled event, and attempt match the outstanding attempt. An unknown, stale, or reused token appends nothing.
- A child idempotency key is `child:<parent id>:<scheduled event id>:<command index>`. A continue-as-new key is `can:<closed run id>`.

### Shard fencing

`workflow.shard.count` defaults to 16 and stays fixed for the life of the database. An HTTP start stores `shard_id = floorMod(workflowId.hashCode(), count)` (`UUID.hashCode`, so `floorMod` is required) and chooses the id until that shard is one this process holds. Later appends fence the stored value. They do not recompute the hash.

`shard_lease` has `shard_id`, `owner_id`, `epoch` (starts at 1; increments on acquire, steal, or release), and `leased_until` (engine clock). Renewal runs on the `shard-lease-` thread (`workflow.shard.renew-interval-ms` = 10000, which must be shorter than `workflow.shard.lease-ms` = 30000). Renewal extends `leased_until` and does not increment `epoch`. A failed renew drops that shard immediately.

`ShardOwnership.fence`, inside the append transaction, locks the lease row and appends only when this process still holds the epoch it acquired. A stale owner rolls back: zero events, no new task token, no visibility task. `workflow.shard.owner-id` defaults to a random id and `ShardOwnerEnvironmentPostProcessor` pins it for the process. Kafka consumer groups for results include that id (`workflow-engine-<owner>`, `workflow-engine-workflow-tasks-<owner>`, `workflow-engine-query-results-<owner>`, `workflow-engine-heartbeats-<owner>`), with `auto-offset-reset: earliest`. A server that does not hold the shard acknowledges the record and appends nothing.

`workflow.shard.prefer` empty means every shard, which is what Compose and the single-process tests do. A server that holds nothing returns 503 for a new idempotency key. `GET`, the visibility list, a query, and an idempotent `POST` of an existing key do not fence. A signal, cancel, or terminate fences before the closed check: a non-owner gets 503 and appends nothing, including when the run is already closed, and does not acquire the shard. Unknown id is 404. A closed run the owner sees is 409.

`docker-compose.yml` runs one engine replica. A second process may append, and may index visibility, only for shards it currently leases. Tests cover that. Do not set Compose `replicas` above 1. Phase 9 is not planned. `workflow_event.owner_id` records which server appended. It is not an input to replay.

### Child workflows and continue-as-new

A child run and a continue-as-new run copy the parent's stored `shard_id`. They do not use `floorMod` of the new id, so the stored shard may disagree with the hash. One fence of that shard covers the parent event, the new run, both visibility tasks, and a later child-close notification. `LinkedExecutions` refuses a child-close when the shards differ.

A transfer-task outbox was rejected. Phase 19 commits the parent event and the new run in one local transaction, so a crash before commit leaves neither and a crash after commit leaves both. That transaction can fence one lease. Locking a second shard in the same transaction deadlocks or appends on a shard the caller does not own. The limit is that a hot parent pins its children and continued runs to its shard.

Parent close policy is abandon, including continue-as-new, cancel, and terminate. The child history gains no `WORKFLOW_CANCEL_REQUESTED` and no `WORKFLOW_TERMINATED`. Terminate fences the parent's stored shard once and does not write the child.

Continue-as-new sets the closed run to `CONTINUED_AS_NEW` and admits the next run on the same shard with the same type, definition version, lineage, and parent. `lineage_id` is the first run's id. `GET /api/v1/workflows/{id}` returns that run only (`continuedWorkflowId`, `continuedFromWorkflowId`). The new history is `WORKFLOW_ADMITTED` plus `WORKFLOW_TASK_SCHEDULED`. Pending timers on the closed run are deleted and are not copied. Signals already recorded stay on the closed run. `workflow_sticky` and `StickyHistoryCache` are keyed by run id and are not copied.

### Auth, TLS, and roles

`ApiKeyAuthFilter` (highest precedence) requires `Authorization: Bearer` on a path equal to `/api/v1` or starting with `/api/v1/`. Tokens come from `workflow.auth.api-keys` (`WORKFLOW_AUTH_API_KEYS`), a comma-separated secret with no default. Empty configuration refuses startup. Comparison is SHA-256 of the UTF-8 token and `MessageDigest.isEqual` over every configured digest. Missing, malformed, or unknown tokens return 401, body `{"error":"Unauthorized"}`, and `WWW-Authenticate: Bearer`. The credential is not logged and is not read from the query string. `/actuator/health`, `/scalar`, and `/v3/api-docs` are outside the prefix. Actuator exposes `health` only. Phase 22 keys are full access. `writeDenial` can emit `{"error":"Forbidden"}` for a later check. No production path returns 403 today.

`BodySizeFilter` runs after auth and caps POST, PUT, and PATCH under `/api/` at 65536 bytes. Over the limit is 413 `{"error":"Payload Too Large"}`. An anonymous oversized body is 401, because auth runs first.

Caddy publishes `127.0.0.1:8443`, terminates the certificate from `scripts/generate-dev-certs.sh` (gitignored), and proxies to `engine:8080` on the Compose network. The engine port is not published. The process speaks HTTP. Tests call the engine directly.

Compose init creates `workflow_migrator` (Flyway) and `workflow_runtime` (the engine datasource), and `worker_migrator` / `worker_runtime` on the worker database. The runtime role has DML only. `ALTER DEFAULT PRIVILEGES FOR ROLE` the migrator covers tables that role creates, including `task_attempt`, `workflow_sticky`, `workflow_timer`, `visibility_task`, `workflow_visibility`, `shard_lease`, and `activity_retry`. `V14` revokes `workflow_runtime` on `flyway_schema_history` when that role exists. The bootstrap user `postgres` is not an application credential. Demo passwords and `local-demo-key` are local-only.

Namespaces, retention, archival, more than one Compose replica, CI, and Kafka authentication are specified in [`docs/production.md`](production.md). They are not built in this tree.

---

## Overview

The engine coordinates multi-step business processes. The business example is a linear e-commerce order saga: create order, reserve inventory, process payment, create shipment, send notification. The engine owns orchestration state, scheduling, and recovery. The worker owns the ORDER function and the activity stubs. Those two concerns must never collapse into an e-commerce monolith that happens to have a "workflow" package.

The product aim is a **production-ready Temporal clone**: event-sourced workflow history, deterministic replay of workflow code, task-queue matching, durable timers, signals, query handlers, and worker SDKs. This repository is that product. It is not a learning exercise and not a side project.

Phases 1–7 built the current-state core the clone stands on. Phases 13–23 added history, workflow-task replay, matching, the Java workflow SDK, timers, signals, queries, version markers, child workflows with continue-as-new, a visibility index, shard ownership, bearer authentication with TLS at the edge and a DML-only runtime role, and cancellation, termination, heartbeats, and per-activity retry. How that runs now is [Current contract](#current-contract).

Phase 1 was one Spring Boot process, PostgreSQL, a Java `ORDER` definition, in-process stub activities, and REST start/get. It had no Kafka, no worker process, no compensation, and no replay. A crash mid-step left a readable `RUNNING` row and Phase 1 did not resume it. Phase 2 added a scanner. Phase 5 moved activities to a worker over Kafka. Phase 14 made history the source of truth and replaced row re-invoke with republish. See the [crash contract](#crash-contract).

---

## Background & Motivation

### Why this exists

Business workflows fail in the gaps between services. Payment succeeds and shipment create crashes. The process restarts and nobody can answer "where is order 1001?" without tailing four log files. Ad-hoc cron retry jobs and "just call the next service from the controller" do not survive process death, deploys, or a second instance of the same app.

A workflow engine exists to make those gaps first-class:

- a durable record of *what has happened* and *what is next*
- a single query path for progress
- a place to hang retries, timeouts, compensation, and async dispatch (Kafka since Phase 5)

### What the production Temporal clone is

Temporal is not "a REST API that runs steps." The production system this repository is building is approximately:

1. **Event-sourced history.** Every workflow decision, activity completion, timer, and signal is an event in an append-only history. Current state is *derived* by replay, not stored as `status = RUNNING`.
2. **Deterministic workflow replay.** Worker processes re-execute workflow *code* from the beginning on every wake-up. Non-determinism (time, random, unrecorded I/O) is a product bug. This forces a specialized SDK, versioning rules, and "patch" APIs.
3. **Task queues and a matching service.** Workflow and activity tasks are placed on queues; workers long-poll. This is a distributed matching problem, not `kafkaTemplate.send`.
4. **Durable timers, signals, queries, updates.** These are history events, not `Thread.sleep` and not a REST afterthought.
5. **A multi-service control plane.** Frontend, history, matching, worker SDK — years of work by a dedicated team.

The implemented phases built the persisted state machine first, so a history service and a replay loop have a correct saga underneath them. The destination is that full system, production-ready.

We are honest about prior art:

| System | What it really is | Relation to us |
|---|---|---|
| Temporal / Cadence | Durable execution via history + deterministic replay + worker poll | **Product destination.** Phases 1–7 are the current-state core, not the finished clone. |
| AWS Step Functions | Managed state machine, JSON (ASL) definitions, external activities | Close to our *target* shape |
| Netflix Conductor | Server-owned state, JSON definitions, HTTP-polling workers | Close to early **Planned** phases |
| Local saga / process manager | Orchestrator with current-state rows | **Phase 1** |

### Current state of this repository

The tree implements Phases 1–3, 5–7, and 13–23. There was no legacy schema and no client to stay wire-compatible with. History in `workflow_event` is the source of truth. The worker replays the ORDER function on the Phase 15 task-queue path. Phase 17 timers, signals, and queries use that same history. Phase 18 version markers let that function change without rewriting older events. Phase 19 starts a child or a continued run on the parent's shard; the new run's history is empty and its sticky cache key is its own id. Pending timers and signals are not copied onto it. Phase 20 lists every one of those runs from an index that can lag the projection. Phase 21 lets only the owner of the stored shard append and index. Phase 22 requires a bearer token on every `/api/v1` route, terminates TLS at Caddy, and gives the process a DML-only database role. Phase 23 cancels and terminates on that history. A running child is abandoned. Heartbeats and activity retries use the Phase 15 task token, including when the workflow task arrived on the sticky queue, and only the owner records them. When an early section still speaks in the present tense about Phase 1, [Incremental Roadmap](#incremental-roadmap) is the status to follow.

### Pain we refuse to import on day 1

A tempting "serious" first commit is: five microservices, Kafka, gRPC, a saga library, Prometheus, Jaeger, and empty `workers-*` modules. That commit produces a compose file and zero confidence that workflow state is correct. We will not do it. The reasoning is in [Architectural Refusals](#architectural-refusals) and [Alternatives Considered](#alternatives-considered).

---

## Goals & Non-Goals

### Goals

- Ship a production-ready Temporal clone in phases. Each phase is a running, tested system with an explicit consistency story.
- **Phase 1:** persist a linear order workflow, return an id after admission, run five stub steps in-process, query status, survive process restart *as committed data*, prove transaction boundaries with Testcontainers.
- Keep activity *implementations* movable. Do not pretend the Phase 1 synchronous invoker is the Phase 5 dispatch path.
- Keep business rules out of the engine. Stubs return canned JSON. They do not check stock or talk to a card network.
- Make PostgreSQL the system of record for orchestration metadata. Kafka is transport. It is not the source of truth.
- Label every capability **implemented**, **Planned**, or **destination** so Phase 7 is not described as the finished clone.

### Shipped, and what is still ahead

Phases 13–23 are implemented: event-sourced history, deterministic replay of the ORDER workflow function, task-queue matching, the Java workflow SDK, durable timers, signals, and queries, version markers, child workflows with continue-as-new on the parent's shard, a visibility list, one shard owner per execution, bearer authentication with TLS at the edge and a DML-only runtime role, and cancellation, termination, heartbeats, and per-activity retry.

Still specified only in [`docs/production.md`](production.md), and not built in this tree:

- A sandbox stricter than the current replay rules.
- Namespaces, retention and archival, extra Compose replicas, Kafka SASL, and CI. Phase 22 built the bearer check, the edge proxy, and the database roles. The rest of that page stays a design.

### Non-goals of the current-state phases

- Treating Phase 7 as a finished Temporal replacement. History, replay, matching, the SDK, timers, signals, queries, version markers, child workflows, visibility, shard ownership, the production platform, cancellation, termination, heartbeats, and per-activity retry landed in Phases 13–23.
- Kafka or a second worker protocol inside Phase 1. Kafka dispatch is implemented in Phase 5. Task queues and task tokens are Phase 15. Phase 12 is withdrawn.
- Separate order / inventory / payment / shipping / notification services until a real ownership boundary exists (Phase 8). One worker process is what Phase 5 shipped.
- Adding query handlers inside the current-state executor. Query handlers shipped in Phase 17 on the history path (`POST .../queries/{name}`). `GET` of stored state is not a query handler.
- Visual workflow designer, BPMN, and a custom DSL parser. The clone is workflow-as-code, as Temporal is.
- Multi-tenant namespaces, a service mesh, and Kubernetes operators before the durable-execution core is production-ready.
- XA / two-phase commit across business resources. Refused permanently. The saga model stays.
- A production SLA or horizontal scale in Phase 1. Shard ownership (Phase 21), matching and the SDK (Phases 15 and 16), and bearer auth, TLS, and database roles (Phase 22) are implemented. Extra Compose replicas, namespaces, retention, and CI are design-only in [`docs/production.md`](production.md).

---

## Key Decisions

These are decided. They are not open questions. Phase 1 implementation forks that used to be implicit are in this table on purpose.

| Decision | Choice | Rationale |
|---|---|---|
| Product shape | Current code is Phases 13–23. History is the source of truth. A worker replays the ORDER function on the task-queue path, including a sticky task's cached prefix plus its new events. The owner of the stored shard appends and indexes, including cancel, terminate, heartbeats, and activity retry. A child or continued run stays on the parent's shard. Every `/api/v1` route requires a bearer token. TLS ends at the Compose edge. The process uses a DML-only database role. | The state machine shipped first so replay has a correct core. |
| Phase 1 topology | One Spring Boot process + Postgres. No Kafka. No worker modules. | State-machine correctness is independent of transport. Kafka before a SoT is how you distribute bugs. |
| Source of truth | PostgreSQL `workflow_event` since Phase 14. `workflow_instance` and `workflow_step` are a projection. | Queryable, transactional, restart-safe. Kafka is transport, not a workflow store. |
| Workflow definition | `OrderWorkflowImpl` is the saga (Phase 16). `OrderWorkflowDefinition` is only the projection layout, `version() = 1`, persisted as `definition_version`. | Replay runs the function. The definition does not decide. |
| Identity | Server-generated workflow UUID | Primary key is not a client-owned business id. |
| Idempotency key | **Required** on `POST` (`1..128` chars) | Crash during `POST` after admission must still have a client-visible handle. Retry is `POST` with the same key. Phase 20 lists executions and does not add lookup-by-key, so keys stay required. |
| Maven coordinates | `groupId`: `com.workflowengine` | Readable, not trademark-adjacent. Artifact names in English. No Temporal type names that imply wire compatibility. |
| Parent POM | Aggregator `pom` imports `spring-boot-dependencies` **4.1.x BOM**. It does **not** use `spring-boot-starter-parent`. `engine` applies `spring-boot-maven-plugin`. | `engine-api` must stay a plain jar. Starter-parent on the root would push Boot plugin/config onto the API module. |
| Module layout | Parent + `engine-api` + `workflow-sdk` + `worker` + `engine` | `engine-api` is the shared contract. The SDK is the replay runtime. The engine does not depend on the SDK. Empty extra worker modules are refused. |
| `engine-api` dependencies | JDK only. No Spring, JPA, Kafka, Jackson, Lombok. JSON inside activity records travels as `String`. | Workers must depend on contracts, not the Boot app. Spring Kafka serializes `ActivityContext` and `ActivityCompletion` as JSON on the topics. |
| Lombok | Every module except `engine-api`. `@Getter`/`@Setter`/`@NoArgsConstructor` on JPA entities; `@Slf4j`; `@RequiredArgsConstructor` for simple injection. Never `@Data` / `@EqualsAndHashCode` on entities. | `engine-api` stays a plain JDK jar. |
| Execution model | **Admit-then-run**, still. The admit transaction commits the instance, the steps, and the first workflow task. `POST` returns `201` + `Location` + the admit snapshot. After commit the dispatcher publishes that task to Kafka. Phase 1 ran the saga on an in-process executor with no Kafka. Phase 5 replaced that invoker. | Sync-to-terminal lost the only handle on crash-during-POST. |
| Wait-for-terminal on POST | **Not** in the Phase 1 API | A `?wait=true` flag would ossify "POST is complete" and is unnecessary once the id is in the `201`. Curl uses `POST` then `GET`. |
| Units of work | **Commit-before-invoke.** Activity `execute` is never inside an open workflow transaction. See [Units of work](#units-of-work-phase-1). | A single `@Transactional` around start+run rolls back `RUNNING` on crash and falsifies the Phase 1 guarantee. |
| Crash mid-step | Commit before publish. A restart republishes from history and matching rows. Idempotent `200` does not submit. Phase 1 left `RUNNING` stuck on purpose. Phase 2 re-invoked and incremented `attempt`. The live rows are the [crash contract](#crash-contract). | A lost task must be recoverable without a second side effect after the worker has stored the attempt (Phase 6). |
| Step timeout | Per-attempt `deadline_at` from the engine `Clock` plus the schedule command's start-to-close timeout (`ORDER`: 5 minutes). The poller appends `ACTIVITY_TIMED_OUT` when the retry policy is exhausted, or schedules another attempt and appends nothing. No `TIMED_OUT` status. Late success is discarded. Phase 3 failed the step and the instance together; Phase 14 and Phase 23 replaced that. See [Timeouts](#timeouts). | Durable time is a row plus a clock. Not a timer step. Timers are Phase 17. |
| Version column | Integer `version` on `workflow_instance`, mapped as JPA **`@Version` only** (the only `@Version` in the tree) | Do **not** also write `version = version + 1` in custom SQL. One increment per append transaction. Happy-path terminal is **11**. It was 10 through Phase 13. See [Transaction model](#transaction-model). |
| Step order | `workflow_step.position INT NOT NULL` + `UNIQUE (workflow_instance_id, position)` | Names are not an order. `ORDER BY started_at` fails for `PENDING` tails. |
| Inter-step I/O | Every activity receives `workflowInputJson` re-serialized from the instance `input_json` row (same JSON **value** for every step). `stepInputJson` is **null**. Engine does **not** chain `output_json`. | JSONB will not preserve request whitespace/key order. Chaining is a later product decision. |
| Instance `output_json` | On instance `COMPLETED`, copy the last step’s `output_json`. On `FAILED` / in-flight, `null`. | The column is not a zombie and is not an aggregate of all steps. |
| History table | `workflow_event` since Phase 13. Source of truth since Phase 14. | Replay, matching, the SDK, timers, signals, queries, version markers, child workflows, visibility, shard ownership, cancellation, termination, heartbeats, and activity retry are implemented. |
| Activity port honesty | Phase 1's `ActivityInvoker` was a sync in-process port. Phase 5 rewrote `WorkflowExecutor` from invoke-and-wait to dispatch-and-complete-later and deleted that invoker. Reuse `Activity` and the stub classes. Do not block the engine on a worker reply. | A blocking `ActivityResult` cannot be Kafka without `future.get()` theatre. |
| Where `Activity*` live | `engine-api`: `Activity`, `ActivityContext`, `ActivityResult`, statuses, snapshots, start command | Worker module must not depend on `engine`. |
| Activity stub location | `com.workflowengine.worker.activity` in the worker | Demo adapters. They implement `engine-api` `Activity`. The engine does not run them. |
| Schema migrations | Flyway SQL | Reviewable, explicit. `ddl-auto` is a spike tool. |
| Repo shape | Monorepo | One team, one version, atomic `engine-api` changes. |
| REST package | `com.workflowengine.web` | Do not call the controller package `com.workflowengine.api` — that name is the `engine-api` module. |
| Canceled spelling | `CANCELED` (one L), instance status since Phase 23 | One spelling. Phase 1 had no cancel status. There is still no `TIMED_OUT` status. |
| Worker extraction order | `Activity` in Phase 1 → one out-of-process worker (Phase 5) → split services only when a service owns its data (Phase 8) | Five microservices on day 1 optimize for org-chart theatre. |
| Multi-instance engine | Phase 21 shard ownership. Compose runs one engine replica. A second process appends only for shards it leases. Phase 9 is not planned. | Two engines appending one execution fork history. `SKIP LOCKED` on current-state rows would not fence history. |
| Product aim | A production-ready Temporal clone | This repository is that product. Phases 1–7 were the current-state core. Phases 13–23 are implemented. Do not describe the project as a learning exercise or a side project. |

---

## Architectural Refusals

A senior engineer would reject the following even if they photograph well in a slide deck. We reject them in writing so a later PR cannot "just add" them without changing this document.

### 1. Five microservices + Kafka + gRPC on day 1

**Refused.** That is an operations project masquerading as a workflow project. The first question we must answer is: *after the process dies, is the workflow still there, and is it consistent?* That is a Postgres transaction and a state machine. It does not require a broker, a mesh, or five `Dockerfile`s.

Cost of the naive start: weeks of compose, topic naming, consumer-group debugging, and still no proof that `PROCESS_PAYMENT` cannot run twice after a crash.

### 2. Kafka as the source of truth for workflow state

**Refused.** Kafka is transport. Workflow history for replay is an append-only history owned by the engine, not a rebuild of instance state from task topics. Consumers lag, compaction is easy to get wrong, and "where is order 1001?" must not depend on a consumer-group assignment. Since Phase 14, `workflow_event` answers that question. `GET` by id reads the projection, and the visibility list reads the index. Kafka does not.


### 3. Shared database across future business services

**Refused.** The engine database stores orchestration metadata only. When workers are extracted, each owns its data. Phase 1 stubs write *no* business tables — that emptiness is correct. An `orders` table in the engine schema would make extraction a migration project and would turn the engine into a commerce monolith.

### 4. Two-phase commit / XA for the order saga

**Refused permanently.** Payment providers, inventory systems, and carriers do not join our XA transaction. 2PC does not survive a participant being down for an hour. The model is a saga: forward steps, then compensation in the workflow function (Phase 7, implemented).

### 5. Deterministic replay before a working state machine

**Refused inside the current-state phases, which ended at Phase 7.** Replay is how the clone makes workflow code durable. It shipped in Phases 13–16, with timers, signals, and queries in Phase 17, version markers in Phase 18, and child workflows in Phase 19. The rows through Phase 7 stored current state. Do not bolt a second history log onto `WorkflowExecutor`.

### 6. Business logic inside the engine

**Refused.** The engine may know that `ORDER` has five named steps and that a step failed. It may not know what "insufficient stock" means, how to authorize a card, or how to rate-shop a carrier. Stubs exist only to exercise the state machine.

### 7. Generic visual designer / BPMN / custom DSL

**Refused** for the entire near-term roadmap. That is a separate product. We have one linear workflow defined in Java.

### 8. Service mesh, Kubernetes operators, custom controllers

**Refused** until we have multiple processes with a real network failure story. Phase 1 runs on a laptop with Docker for Postgres.

### 9. Empty worker modules "for later"

**Refused.** Dead Maven modules rot, CI wastes time, and they create the illusion of a distributed system. Modules appear in the PR that first has a class a JVM will load. `engine-api` is created in PR-01 *with* `WorkflowStatus` and `StepStatus`, not as a placeholder `package-info`.

### 10. Spring Statemachine (or similar in-process SM library) as the engine

**Refused** as the durability story. Those libraries coordinate an in-memory machine. We need many instances, disk, and `GET /workflows/{id}`. Our state machine *is* the tables plus `WorkflowExecutor`.

### 11. One `@Transactional` around admission + all invokes

**Refused.** That pattern is the default Spring instinct and it destroys the Phase 1 crash guarantee. See [Units of work](#units-of-work-phase-1).

---

## Proposed Design

### Target architecture (Kafka and one worker have shipped; an outbox has not)

One control-plane process (`engine`) owns instance lifecycle, history, and task dispatch. One worker process owns the ORDER function and the activity stubs. Clients talk REST to the engine. The engine talks to the worker over Kafka. Postgres history is the source of truth. Kafka is not.

Outbox, when introduced, is a *table written in the same transaction as state*, plus a relay. It is not a sidecar in front of the database and it is not a second publish path next to a direct `Exec → Kafka` edge.

```mermaid
flowchart LR
  subgraph clients [Clients]
    APIClient[API client]
  end

  subgraph engineSvc [workflow-engine]
    REST[REST API]
    Exec[Executor / scheduler]
    Recov[Recovery / retry]
    DB[(PostgreSQL SoT\nworkflow_event\nprojection rows)]
    Relay[No outbox relay]
    REST --> Exec
    Exec --> DB
    Recov --> DB
    Relay --> DB
  end

  subgraph bus [Transport - Kafka, implemented]
    Kafka[Kafka topics\nworkflow.tasks.order-workflows\nactivity.tasks.order-activities]
  end

  subgraph workers [Worker - one process, implemented]
    W1[worker process\nORDER function and activity stubs]
    WLater[Phase 8 worker split\nnot planned]
    W1 --> WDB1[(worker-owned DBs)]
    WLater --> WDB2[(per-service DBs)]
  end

  APIClient -->|POST/GET /api/v1/workflows| REST
  Exec -->|after commit, no outbox| Kafka
  Kafka --> W1
  W1 -->|result| Kafka
  Kafka --> Exec
  WLater -.->|same protocol| Kafka
```

Phase 5 first cut (implemented, and still the publish path): the engine commits, then publishes to Kafka directly. The scanner republishes a task that commit did not get onto the broker. That path replaces a relay. It does not sit beside one. An outbox would replace this path. There is no outbox table.

Status of what that picture leaves open:

- Optional current-state multi-instance with `SELECT FOR UPDATE SKIP LOCKED` (Phase 9). Not planned. Shard ownership shipped in Phase 21.
- History, workflow tasks, matching, the Java workflow SDK, timers, signals, queries, version markers, child workflows, visibility, shard ownership, the production platform, cancellation, termination, heartbeats, and activity retry (Phases 13–23) — **implemented**.
- Observability after the history service exists (Phase 11, scheduled after Phase 13).
- Production auth, TLS, and separate database roles (Phase 22, implemented). Namespaces and retention are design-only in `docs/production.md`.

### Phase 1 architecture (historical; the in-process invoker is gone)

```mermaid
flowchart TB
  Client[curl / test client]
  subgraph jvm [Single JVM: engine]
    Ctrl[WorkflowController\ncom.workflowengine.web]
    App[StartWorkflowService\nGetWorkflowService]
    Pool[TaskExecutor\nin-process, not Kafka]
    DefReg[WorkflowDefinitionRegistry]
    Exec[WorkflowExecutor]
    Inv[InProcessActivityInvoker\nsync port only]
    Stubs[activity.stub.*\nNOT business services]
    Repos[Spring Data repos]
    Ctrl --> App
    App -->|admit transaction, then submit| Pool
    Pool --> Exec
    App --> DefReg
    Exec --> DefReg
    Exec --> Inv
    Inv --> Stubs
    Exec --> Repos
    App --> Repos
  end
  PG[(PostgreSQL 16\nworkflow_instance\nworkflow_step)]
  Client -->|HTTP :8080| Ctrl
  Repos --> PG
```

What this diagram deliberately omits: Kafka, gRPC, five workers, Redis, Elasticsearch, a UI, a history service.

**Phase 1 performance posture:** correctness-first, single instance, no SLA. Throughput targets (workflows/sec) are irrelevant. Local/dev only. Tests are local (Maven + Testcontainers). There is no CI job in the repository; the shape of one is in [`docs/production.md`](production.md). Phase 9 is not planned. The clone's multi-instance rule is Phase 21 (implemented): one shard owner per execution history. Compose runs one engine replica. Running more is a deployment of that lease, described in `docs/production.md`. Two processes are supported when each appends only for shards it currently leases.

### Distributed-systems concepts

These invariants are in the running code. The Phase 1 wording is noted where a later phase changed the mechanism.

- **Orchestration vs choreography.** The worker's workflow function decides the next command. The engine appends it only when it matches history. Services do not subscribe to each other's domain events. Phase 1's engine process chose the next step itself.
- **Source of truth.** Engine metadata is strongly consistent in Postgres. Real downstream business calls, when stubs stop being canned JSON, stay eventually consistent. The worker process already exists. Those are different guarantees. Do not mix them.
- **Idempotent admission.** Concurrent `POST`s with the same key must not create two instances and must not return `500`.
- **Commit visibility.** A second connection can read `RUNNING` *before* the activity returns. That is the definition of persist-before-invoke.
- **Optimistic concurrency.** `@Version` is the contract two writers will need, even if Phase 1 has one writer.
- **At-least-once delivery.** A crash after a stub ran and before `COMPLETED` was persisted used to leave the step `RUNNING`. Phase 1 did not re-run it. Phase 2 re-invoked and incremented `attempt`. Phase 6 stores a finished attempt so a redelivery does not execute again. Phase 14 republishes the same attempt instead of incrementing it. The live rule is the [crash contract](#crash-contract).
- **Exactly-once is not a transport feature.** It is at-least-once + idempotent handlers. We say this out loud so nobody "adds Kafka transactions" to dodge activity idempotency.

### Order workflow as a linear state machine (**Phase 1**)

Phase 1 `ORDER` is a static, versionable, ordered list of steps. No branches, no parallel gate, no timers, no signals.

```mermaid
stateDiagram-v2
  [*] --> PENDING: admit: instance + 5 PENDING steps
  PENDING --> RUNNING: first step-start
  RUNNING --> COMPLETED: workflow-complete
  RUNNING --> FAILED: step-fail
  COMPLETED --> [*]
  FAILED --> [*]

  note right of RUNNING
    current_step walks
    CREATE_ORDER →
    RESERVE_INVENTORY →
    PROCESS_PAYMENT →
    CREATE_SHIPMENT →
    SEND_NOTIFICATION
  end note
```

Step-level machine (same four states in Phase 1):

```mermaid
stateDiagram-v2
  [*] --> PENDING: created in admit transaction
  PENDING --> RUNNING: commit RUNNING then invoke
  RUNNING --> COMPLETED: activity returned success
  RUNNING --> FAILED: ActivityResult.success=false
  COMPLETED --> [*]
  FAILED --> [*]
```

`COMPENSATING` and `COMPENSATED` shipped in Phase 7. Instance `CONTINUED_AS_NEW` shipped in Phase 19. Instance `CANCELED` (one L) and `TERMINATED` shipped in Phase 23. Do not add `TIMED_OUT` or `SKIPPED`. The Phase 1 diagram above does not show those later statuses. The live enum is in [Enums](#enums).

### Units of work (Phase 1)

The refusal is still load-bearing: do not wrap `StartWorkflowService.start` or `WorkflowExecutor.run` in one `@Transactional` that holds a workflow transaction across an activity invoke. `Activity.execute` runs with no open engine transaction. The named transactions in the tables below are what Phase 1 committed. Phase 14 replaced them with the append transactions in [Transaction model](#transaction-model). Do not implement the step-start rows as the current executor.

Named transactions (do not number them TX1/TX2):

| Name | Meaning |
|---|---|
| **Admit transaction** | First commit: instance + steps `PENDING`. The `201` body is this snapshot. |
| **First step-start transaction** | First step `RUNNING` and instance `PENDING→RUNNING` in one commit. Then invoke. |
| **Step-start transaction** | Later steps `PENDING→RUNNING`. Then invoke. |
| **Mid-step complete transaction** | A non-last step `COMPLETED`. Instance stays `RUNNING`. |
| **Workflow-complete transaction** | Last step `COMPLETED` and instance `COMPLETED` in one commit. |
| **Step-fail transaction** | Failed step and instance `FAILED` in one commit. |

| Transaction | Writes | Then |
|---|---|---|
| **Admit** | `INSERT` instance `PENDING`, `version=0`, `definition_version=1`, `current_step=NULL`, `output_json=NULL` **and** five steps `PENDING`, `position=0..4`, `attempt=0`, null timestamps / I/O / error. One commit. | HTTP thread may return `201`. Only the INSERT winner submits the executor. |
| **First step-start** | First step → `RUNNING`, `attempt=1`, `started_at=now()`; instance → `RUNNING`, `current_step=CREATE_ORDER`. `@Version` 0→1. | **Commit. Then** invoke. |
| **Step-start** (steps 2–5) | That step → `RUNNING`, `attempt++`, `started_at=now()`; instance `current_step=name`. `@Version` +1. | **Commit. Then** invoke. |
| **Mid-step complete** (steps 1–4) | Step → `COMPLETED`, `output_json`, `completed_at=now()`, `error=NULL`; instance unchanged except `@Version` +1. | Next step-start transaction. |
| **Workflow-complete** | Last step → `COMPLETED` **and** instance → `COMPLETED`, `current_step=SEND_NOTIFICATION`, `output_json` = last step output, `error=NULL`. One commit. `@Version` +1. | Stop. |
| **Step-fail** | Failed step → `FAILED`, `error`, `completed_at=now()` (yes, set on failure); instance → `FAILED`, `current_step` = failed step, `error` = copy of step error, `output_json=NULL`. One commit. `@Version` +1. | Stop. Later steps stay `PENDING`. |

Phase 1 folded instance `PENDING→RUNNING` into the **first step-start** transaction, so there was no extra `version++` and no window of instance `RUNNING` with every step still `PENDING`. Phase 14 replaced that fold. The first `WORKFLOW_TASK_COMPLETED` moves `PENDING` to `RUNNING`, in the [transaction model](#transaction-model).

Phase 1 also committed last-step `COMPLETED` and instance `COMPLETED` in one transaction. Phase 14 split them. The window of instance `RUNNING` and five `COMPLETED` steps is legal while the closing workflow task is outstanding. See [Phase 14](#phase-14--workflow-tasks-implemented).

### Transition table (the implementable contract)

Historical, Phases 1–13 only. `N` was instance `@Version` after the transaction committed. Start of life was `N=0`. Happy-path terminal was **`N=10`**. Phase 14 replaced this table. Current terminals are 11, 3, and 11. See [Transaction model](#transaction-model). Do not implement from the numbers in this table.

| Event | From instance | From step | To instance | To step | `version` after commit | `current_step` after commit | Other columns |
|---|---|---|---|---|---|---|---|
| Admit | — | — | `PENDING` | five × `PENDING` | 0 | `NULL` | `definition_version=1`; step `position=0..4`; `attempt=0` |
| Start step 1 | `PENDING` | step0 `PENDING` | `RUNNING` | step0 `RUNNING` | 1 | `CREATE_ORDER` | `attempt=1`; `started_at=now()` |
| Complete step 1 | `RUNNING` | step0 `RUNNING` | `RUNNING` | step0 `COMPLETED` | 2 | `CREATE_ORDER` | step `output_json`; `completed_at=now()` |
| Start step 2 | `RUNNING` | step1 `PENDING` | `RUNNING` | step1 `RUNNING` | 3 | `RESERVE_INVENTORY` | `attempt=1`; `started_at` |
| Complete step 2 | `RUNNING` | step1 `RUNNING` | `RUNNING` | step1 `COMPLETED` | 4 | `RESERVE_INVENTORY` | |
| Start step 3 | `RUNNING` | step2 `PENDING` | `RUNNING` | step2 `RUNNING` | 5 | `PROCESS_PAYMENT` | |
| Complete step 3 | `RUNNING` | step2 `RUNNING` | `RUNNING` | step2 `COMPLETED` | 6 | `PROCESS_PAYMENT` | |
| Start step 4 | `RUNNING` | step3 `PENDING` | `RUNNING` | step3 `RUNNING` | 7 | `CREATE_SHIPMENT` | |
| Complete step 4 | `RUNNING` | step3 `RUNNING` | `RUNNING` | step3 `COMPLETED` | 8 | `CREATE_SHIPMENT` | |
| Start step 5 | `RUNNING` | step4 `PENDING` | `RUNNING` | step4 `RUNNING` | 9 | `SEND_NOTIFICATION` | |
| Complete step 5 | `RUNNING` | step4 `RUNNING` | **`COMPLETED`** | step4 `COMPLETED` | **10** | `SEND_NOTIFICATION` | instance `output_json` = step4 output |
| Fail step k | `RUNNING` (or `PENDING` if k=0 start already flipped) | step k `RUNNING` | **`FAILED`** | step k `FAILED` | previous+1 | failed step name | instance+step `error` set; `completed_at` set; later steps remain `PENDING` |

`current_step` rules:

- `PENDING` never started: `NULL`.
- `RUNNING`: the step that is `RUNNING` (the one last started).
- `COMPLETED`: last step name (`SEND_NOTIFICATION`).
- `FAILED`: the step that failed.

On that historical table, `failAt=PROCESS_PAYMENT` ended `FAILED` at version 6, and `failAt=CREATE_ORDER` ended `FAILED` at version 2. Unknown `failAt` completed. Phase 7 compensates a payment failure. Phase 14 changed the counts. The live terminals are `COMPENSATED` at 11, `FAILED` at 3, and `COMPLETED` at 11. Unknown `failAt` still completes.

### Package boundaries

Phase 1 kept an in-process `ActivityInvoker` and the five stubs inside `engine`. Phase 5 removed that invoker. The stubs live in `worker` (`com.workflowengine.worker.activity`). The engine does not invoke them. Current packages:

```
engine
  com.workflowengine                 WorkflowEngineApplication
  web                                REST. WorkflowController, filters, advice
  application                        admit, get, signal, query, cancel, terminate
  domain / definition                projection layout and registry. Not a decider.
  history                            WorkflowHistory, WorkflowProjection
  visibility                         list index and indexer
  matching                           task tokens, sticky rows, activity_retry
  runtime                            WorkflowExecutor, CommandMatcher, scanners, Kafka
  shard                              ShardOwnership, shard_lease
  timer                              workflow_timer
  persistence                        workflow_instance, workflow_step
worker
  activity                           five stubs
  workflow                           OrderWorkflowImpl, listeners, sticky cache
  idempotency                        activity_completion
workflow-sdk
  com.workflowengine.sdk             replay runtime. Engine does not depend on it.
engine-api
  com.workflowengine.api             JDK-only contracts
```

`engine-api` (`com.workflowengine.api`):

```
com.workflowengine.api
  WorkflowStatus
  StepStatus
  StartWorkflowCommand
  WorkflowSnapshot
  StepSnapshot
  activity
    Activity
    ActivityContext
    ActivityResult
```

`WorkflowDefinition` and `StepDefinition` live **only** in `engine` (`domain` / `definition`). Workers do not need them. Do not put those types in `engine-api`.

`WorkflowExecutor` must not import worker or `workflow-sdk` types. `WorkflowExecutorPackageTest` checks that bytecode.

Phase 5 moved `Activity` implementations to `worker` and rewrote the executor from invoke-and-wait to dispatch-and-complete-later. There is no `InProcessActivityInvoker` and no `ActivityInvoker` in the engine. The worker's invoker is `WorkerActivityInvoker`.

---

## Repository Structure

### Phase 1 layout (historical)

Phase 1 created only the tree below. The repository now also has `workflow-sdk/`, `worker/`, worker Flyway scripts, Caddy, and a second Postgres service. Do not delete those to match this sketch.

```
distributed-workflow-engine/
  pom.xml                      aggregator; imports spring-boot-dependencies 4.1.x BOM
  engine-api/                  JDK-only contracts
    pom.xml
    src/main/java/com/workflowengine/api/...
  engine/                      Spring Boot application + orchestration core
    pom.xml                    spring-boot-maven-plugin
    src/main/java/com/workflowengine/...
    src/main/resources/
      application.yml
      db/migration/V1__init.sql
    src/test/java/com/workflowengine/...
  docker-compose.yml           PostgreSQL 16 only
  docs/                        this design document, copied when docs/ is created (PR-04)
  README.md
```

Parent coordinates:

- `groupId`: `com.workflowengine`
- `artifactId`: `distributed-workflow-engine`
- `version`: `0.1.0-SNAPSHOT`
- `packaging`: `pom`
- modules: `engine-api`, `workflow-sdk`, `worker`, `engine`
- Java 21
- `dependencyManagement`: import `org.springframework.boot:spring-boot-dependencies:4.1.x` (BOM)
- JUnit 5, Testcontainers PostgreSQL managed via that BOM / Testcontainers BOM as needed

`engine-api` allowed dependencies: **none** beyond the JDK. No Spring, JPA, Kafka, Jackson, Lombok.

`engine-api` exists in Phase 1 because it is a *used* seam: REST snapshots, status enums, and `Activity` types that a future `worker` can depend on without depending on `engine`.

### How the repo grew

| When | Module | What shipped |
|---|---|---|
| Phase 5 | `worker` (**implemented**) | One out-of-process process. Depends on `engine-api` and `workflow-sdk`. |
| Phase 8 | `worker-order`, … only when a service owns its data | Not planned. Not on the clone path. |
| Phase 5 | `docker-compose.yml` gains Kafka + worker | **implemented**. |
| Phase 13 | `workflow_event` | **implemented**. History is the source of truth since Phase 14. |
| Phase 16 | `workflow-sdk` (**implemented**) | Java workflow functions. ORDER saga is `OrderWorkflowImpl`. The engine does not depend on this module. |
| Phase 11 | optional `console` UI | After Phase 13, when there is history to show. |

### Monorepo vs polyrepo

**Monorepo.** This is one product and one team. `engine-api`, `workflow-sdk`, `worker`, and `engine` change in the same repository. Polyrepo would buy independent release cycles we do not have.

---

## Service Boundaries

### Engine owns

- Workflow instance lifecycle (`PENDING` → `RUNNING` → `COMPLETED` | `FAILED`, later more).
- Step records, scheduling order (`position`), current step pointer.
- Admission idempotency (required key, unique constraint, unique-violation → reload).
- Orchestration-level optimistic locking (`@Version`).
- Retry and timeout execution, recovery scanning, compensation in the workflow function, task dispatch, and result correlation — **implemented** (Phases 2, 3, 5, 7, 14–16).
- The engine database.

The engine does **not** own order totals, inventory counts, payment authorizations, tracking numbers, or email templates.

### Workers own (**implemented**, one process)

- The business operation for one activity name (or several, in the first worker process).
- Their own databases and schemas.
- Activity-level idempotency keys (engine will pass `workflowId + stepName + attempt` so workers can dedupe).
- Their own retries against *downstream* systems if those are not the engine's problem.

### Boundary rule that keeps us honest

If a class in `engine` needs a column like `inventory_reserved` or `payment_intent_id` as *business state*, it is in the wrong process. Those values may appear *opaquely* in `output_json` for debugging; the engine must not query them to make commerce decisions. The engine also must not read step `output_json` to build the next `stepInputJson` in Phase 1.

---

## Data Model Changes

### Phase 1 schema (Flyway `V1__init.sql`)

The SQL in this section is the text of `V1__init.sql`. Later migrations added columns and replaced the status checks. The live instance statuses are the `V15` check. The live step statuses are the `V4` check. See [Enums](#enums) and the migration list in [Current contract](#current-contract).

PostgreSQL 16. JSON payloads are `JSONB`. Row timestamps such as `created_at` are `TIMESTAMPTZ`, assigned by PostgreSQL. The API serializes values read back from the database. Tests must not assert equality with `Instant.now()` from the JVM. Phase 17 `fire_at` is the engine `Clock`, not `now()`.

```sql
CREATE TABLE workflow_instance (
    id                  UUID PRIMARY KEY,
    type                VARCHAR(64)  NOT NULL,
    definition_version  INT          NOT NULL,
    status              VARCHAR(32)  NOT NULL,
    input_json          JSONB        NOT NULL,
    output_json         JSONB,
    current_step        VARCHAR(64),
    idempotency_key     VARCHAR(128) NOT NULL,
    version             INT          NOT NULL DEFAULT 0,
    error               TEXT,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT chk_workflow_instance_status
      CHECK (status IN ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED')),
    CONSTRAINT chk_workflow_instance_def_ver
      CHECK (definition_version >= 1)
);

CREATE UNIQUE INDEX uq_workflow_instance_idempotency_key
    ON workflow_instance (idempotency_key);

CREATE INDEX idx_workflow_instance_status
    ON workflow_instance (status);

CREATE TABLE workflow_step (
    id                    UUID PRIMARY KEY,
    workflow_instance_id  UUID         NOT NULL
        REFERENCES workflow_instance (id),
    name                  VARCHAR(64)  NOT NULL,
    position              INT          NOT NULL,
    status                VARCHAR(32)  NOT NULL,
    attempt               INT          NOT NULL DEFAULT 0,
    input_json            JSONB,
    output_json           JSONB,
    error                 TEXT,
    started_at            TIMESTAMPTZ,
    completed_at          TIMESTAMPTZ,
    CONSTRAINT uq_workflow_step_instance_name
      UNIQUE (workflow_instance_id, name),
    CONSTRAINT uq_workflow_step_instance_position
      UNIQUE (workflow_instance_id, position),
    CONSTRAINT chk_workflow_step_status
      CHECK (status IN ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED')),
    CONSTRAINT chk_workflow_step_attempt
      CHECK (attempt >= 0),
    CONSTRAINT chk_workflow_step_position
      CHECK (position >= 0)
);
```

There is **no** `idx_workflow_step_instance`. `UNIQUE (workflow_instance_id, name)` and `UNIQUE (workflow_instance_id, position)` already support lookup-by-instance. Snapshot queries: `ORDER BY position`.

`idx_workflow_instance_status` is unused by the Phase 1 *runtime* and is present for Phase 2: find `PENDING` (never started) and `RUNNING` (mid-step) leftovers. It is not a license to treat `FAILED` as resumeable.

`idempotency_key` is `NOT NULL` with a full unique index. Phase 1 does not allow key-less instances, so a partial unique index is unnecessary.

#### Later columns (expand-only)

| Migration | Column | Who writes it |
|---|---|---|
| `V2__step_next_attempt_at.sql` | `workflow_step.next_attempt_at` | Phase 2 wrote the engine `Clock` on running-resume when backoff was non-zero. Now `WorkflowProjection.scheduleActivity` sets it from `workflow.dispatch.republish-after-ms`, and `ActivityRetries` sets it on retry schedule and promotion. Null means due now. |
| `V3__step_deadline_at.sql` | `workflow_step.deadline_at` | Phase 3 wrote the engine `Clock` on step-start and running-resume. Now `WorkflowProjection.scheduleActivity` sets it from the schedule command's start-to-close timeout, and `ActivityRetries.promote` refreshes it. Null means no timeout. `TimeoutPoller` reads it. |

#### Why these columns exist now

| Column | Phase 1 use | Why not later |
|---|---|---|
| `idempotency_key` unique NOT NULL | Safe POST retry; crash handle | Phase 20 lists executions and does not add lookup-by-key. Keys stay required. |
| `version` + `@Version` | One increment per instance-touching transaction | Multi-instance and recovery need it |
| `definition_version` | Written from `OrderWorkflowDefinition.version()` | Resume against a renamed Java list is undefined without it |
| `position` | Snapshot order; executor walk | `ORDER BY started_at` is wrong for `PENDING` tails |
| `attempt` | Set to 1 when the step first starts | Phase 2 retry must not add a column under load |
| `status` index on instance | Unused at runtime | Phase 2 scanner is `WHERE status IN ('PENDING','RUNNING')` |
| `input_json` / `output_json` on steps | `input_json` stays null in Phase 1; `output_json` holds stub output | Avoids a later "nowhere to put activity I/O" migration |

#### Step write protocol (Phase 1)

Phase 1 wrote steps in the transactions below. Phase 14's `WorkflowProjection` replaced this protocol. A compensation row is inserted when its activity is scheduled, not as a batch of `PENDING` rows when the forward step fails.

| When | `status` | `attempt` | `input_json` | `output_json` | `error` | `started_at` | `completed_at` |
|---|---|---|---|---|---|---|---|
| Admit | `PENDING` | 0 | `NULL` | `NULL` | `NULL` | `NULL` | `NULL` |
| Step-start | `RUNNING` | increment (0→1 in Phase 1) | stays `NULL` | `NULL` | `NULL` | `now()` | `NULL` |
| Mid-step complete / workflow-complete | `COMPLETED` | unchanged | `NULL` | result JSON | `NULL` | unchanged | `now()` |
| Step-fail | `FAILED` | unchanged | `NULL` | optional stub output or `NULL` | non-null message | unchanged | `now()` |

Instance write protocol (same transactions):

| When | `status` | `current_step` | `output_json` | `error` | `updated_at` |
|---|---|---|---|---|---|
| Admit | `PENDING` | `NULL` | `NULL` | `NULL` | `now()` |
| First start | `RUNNING` | first step name | `NULL` | `NULL` | `now()` |
| Mid success | `RUNNING` | unchanged until next start | `NULL` | `NULL` | `now()` |
| Later start | `RUNNING` | that step name | `NULL` | `NULL` | `now()` |
| Last success | `COMPLETED` | last step name | last step `output_json` | `NULL` | `now()` |
| Any step fail | `FAILED` | failed step name | `NULL` | copy of step `error` | `now()` |

#### `workflow_event` (added in Phase 13)

Phase 1 had no history table. Phase 13 added `workflow_event`, and since Phase 14 it is the source of truth. The step rows are a projection. Do not add a second history table.

Storage math: one order workflow ≈ 5–10 KB. A million historical workflows is on the order of 10 GB. Irrelevant for Phase 1. No partitioning, archival, or Elasticsearch.

### Enums

Phase 1 had four values on each enum. The live enums are:

```java
public enum WorkflowStatus {
    PENDING, RUNNING, COMPLETED, FAILED,
    COMPENSATING, COMPENSATED,      // Phase 7
    CONTINUED_AS_NEW,               // Phase 19
    CANCELED, TERMINATED            // Phase 23. CANCELED has one L.
}
public enum StepStatus {
    PENDING, RUNNING, COMPLETED, FAILED, COMPENSATED
}
```

There is no `TIMED_OUT`, `CANCELED`, or `SKIPPED` step status. Instance `CANCELED` and `TERMINATED` are the only cancel-family statuses. The live check constraints are `V15` for `workflow_instance`, `visibility_task`, and `workflow_visibility` (the nine instance statuses) and `V4` for `workflow_step` (the five step statuses). `V1__init.sql` still shows the original four-value check. Later migrations replaced the instance check. Do not treat the `V1` text as the live constraint.

### Order definition (**Phase 1**)

Java, not JSON. Version 1 is linear. Retry policy is Phase 2. Timeout is Phase 3: `StepDefinition.timeout` plus `workflow_step.deadline_at`. `ORDER` uses 5 minutes per attempt. A null timeout means no deadline.

```java
public final class OrderWorkflowDefinition implements WorkflowDefinition {
    public static final String TYPE = "ORDER";

    @Override public String type() { return TYPE; }
    @Override public int version() { return 1; }

    @Override
    public List<StepDefinition> steps() {
        return List.of(
            new StepDefinition("CREATE_ORDER"),
            new StepDefinition("RESERVE_INVENTORY"),
            new StepDefinition("PROCESS_PAYMENT"),
            new StepDefinition("CREATE_SHIPMENT"),
            new StepDefinition("SEND_NOTIFICATION")
        );
    }
}
```

`position` is the index in this list (`0..4`). Unknown `type` on POST is HTTP 400. The snippet above is the Phase 1 shape. The live `OrderWorkflowDefinition` pairs each forward name with `COMPENSATE_<name>`, returns `order-workflows` and `order-activities`, and still reports `version()` 1. The default profile registers `ORDER`. `TIMER_SIGNAL`, `PARENT_CHILD`, `CHILD_ECHO`, `CONTINUE_RUN`, `SIGNAL_CONTINUE`, `TIMER_CONTINUE`, and `HOLD_CONTINUE` are registered only when `spring.profiles.active` includes `test`.

### Critical interfaces (historical shape; the types exist)

Definitions stay in **`engine`** (`com.workflowengine.domain`). They are not worker contract types:

```java
public interface WorkflowDefinition {
    String type();
    int version();
    List<StepDefinition> steps();
}

public record StepDefinition(String name) {}
```

`engine-api` — no Jackson, no Spring. Statuses, snapshots, start command, and `Activity*` only:

```java
public interface Activity {
    String name();
    ActivityResult execute(ActivityContext context);
}

public record ActivityContext(
    java.util.UUID workflowId,
    String workflowType,
    int definitionVersion,
    String stepName,
    int attempt,
    String workflowInputJson,  // JSON value re-serialized from instance.input_json; never null
    String stepInputJson       // Phase 1: always null
) {}

public record ActivityResult(
    boolean success,
    String outputJson,
    String error
) {}
```

Phase 1's engine port was a synchronous `ActivityInvoker`. Phase 5 did not implement that interface with Kafka. The class is gone. The worker's `WorkerActivityInvoker` looks up `Activity` by name. A miss returns `ActivityResult(false, null, "UNKNOWN_ACTIVITY:" + stepName)` and does not throw. `Activity.execute` throwing becomes `ACTIVITY_EXCEPTION:…`. Neither throws to the Kafka listener. Stubs interpret `failAt`. The invoker does not.

A `success=false` result is an activity failure the workflow function observes. It is not an automatic instance `FAILED` from the engine. Persistence and optimistic-lock failures on the executor thread are infrastructure: log and stop, do not mark the step `FAILED`. See [Executor-thread infrastructure failures](#executor-thread-infrastructure-failures-phase-1).

### Inter-step I/O (**Phase 1**)

- `workflowInputJson` is the JSON **value** re-serialized from the instance `input_json` row after the admit transaction. Every step of that instance receives an identical string. It is **not** the original HTTP request bytes: JSONB will not preserve whitespace or key order. Tests must not `assertEquals` against the raw POST body.
- `stepInputJson` = `null`. Step row `input_json` stays SQL `NULL`.
- The engine does **not** pass step N-1 `output_json` into step N.
- Stubs may read `failAt` from `workflowInputJson` only.
- **Planned** (not before we have a second real consumer): an explicit chaining rule, tested, then `stepInputJson` becomes non-null.

### Optimistic locking protocol

JPA `@Version` on `WorkflowInstanceEntity.version` is the **only** incrementer. Each transaction that loads the instance, mutates it (and/or its steps via the instance aggregate), and commits increments `version` by exactly 1.

Do not write `SET version = version + 1` in Flyway or `@Modifying` queries. That double-increments or fights Hibernate.

Optimistic lock failure (`ObjectOptimisticLockingFailureException`) in Phase 1 is unexpected (single writer per instance after admission). Do not retry the activity. If it happens on a **request thread** (POST/GET), map it to HTTP `500` with a generic body. If it happens on the **executor thread**, it is not an HTTP status — see below.

Tests assert happy-path terminal `version == 11` (Phase 14; it was `10` through Phase 13).

### Executor-thread infrastructure failures (Phase 1)

Admit-then-run means most executor work has **no** HTTP request to fail.

| Where | What | Client sees |
|---|---|---|
| Request thread (POST/GET) | Validation, admit transaction, unique-violation reload, GET load, no shard for a new key | `400` / `404` / `413` / `503` (database unreachable, or this process holds no shard for a new key) / `500` (unexpected on that request). Generic body; no SQL. An existing idempotency key is still `200`. |
| Executor / scheduler thread | Persistence failure, `@Version` conflict, unexpected runtime while applying a transition | Log at ERROR with `workflowId`. **Stop.** Do not convert the infrastructure failure into step `FAILED`. Subsequent `GET` is **`200`** with the last committed rows. The [crash contract](#crash-contract) is what a later pass may republish. |

A controller that calls `executor.run()` on the request thread violates admit-then-run and is out of spec.

### Failure injection (`failAt`)

Demo-only. Each stub: if the workflow input JSON has `"failAt":"<this stub's name>"`, return `success=false` with a short error (e.g. `STUB_FORCED_FAILURE`). Otherwise succeed with a small JSON object such as `{"stub":true,"activity":"CREATE_ORDER"}`.

- Unknown `failAt` → all steps succeed.
- `failAt` on the first step → instance `FAILED`, step 0 `FAILED`, steps 1–4 `PENDING`.
- The worker **ignores** `failAt` unless `spring.profiles.active=test`. The backdoor must not ship as a production kill switch.

---

## Communication and Consistency

### Consistency model by phase

Each row is that phase as it shipped. The running system is the [current contract](#current-contract), not the Phase 1 row.

| Phase | Writers | SoT | Activity execution | Admission | Failure story |
|---|---|---|---|---|---|
| **Phase 1** | One engine process (many Tomcat threads) | Postgres | In-process, **after** each `RUNNING` commit, on a `TaskExecutor` thread | Required key; unique violation → reload → `200`; only INSERT winner starts executor | Crash mid-step leaves committed `RUNNING`; no resume |
| **Phase 2** | One engine process | Postgres | In-process; recovery may re-invoke `RUNNING` steps and start `PENDING` instances | Same | At-least-once steps; stubs still non-idempotent (documented). Terminal `FAILED` is **not** retried until a retry policy exists. |
| **Phase 3** | One engine process | Postgres | In-process. A poller may fail a `RUNNING` step while `execute` is still on the executor thread | Same | Due `deadline_at` → `FAILED` with error `TIMED_OUT`. Not retried. Late completion is discarded. |
| **Phase 5** | Engine + one worker | Postgres (orchestration), Kafka (transport) | Async, at-least-once delivery | Same | Lost messages recovered by the scanner. An outbox would replace that path. It was not built. |
| **Phase 6** | Engine + one worker | Postgres (orchestration and a separate worker database), Kafka (transport) | Worker skips execute when `(workflowId, step, attempt)` is already stored, and republishes that result | Same | Effectively-once for a finished attempt. A crash before that row is committed can still execute again |
| **Phase 9** (optional, current-state only) | N engines | Postgres rows | Workers only; engines never run stubs | Same + row claim | `@Version` + `SKIP LOCKED` on the current rows. Not the clone's scale story |
| **Phase 13+** | History owner per shard (Phase 21) | Append-only history; rows are a projection | Workflow tasks return commands; activities stay at-least-once (Phase 6) | Same admit key until a later API says otherwise | A command that disagrees with recorded history fails the workflow task |

**Two consistency domains, always:**

1. **Engine metadata** — strong consistency. A `GET` after a committed transition sees that transition.
2. **Business saga** — eventual consistency across worker-owned systems (**Planned**).

Do not put a distributed transaction around (1) and (2).

### Phase 1 happy path (historical)

The sequence below is the in-process executor. Phase 5 replaced `InProcessActivityInvoker` with Kafka. The live path is a workflow task, then an activity task. See [Phase 14](#phase-14--workflow-tasks-implemented).

```mermaid
sequenceDiagram
  actor Client
  participant API as WorkflowController
  participant Start as StartWorkflowService
  participant DB as PostgreSQL
  participant Pool as TaskExecutor
  participant Exec as WorkflowExecutor
  participant Inv as InProcessActivityInvoker

  Client->>API: POST /api/v1/workflows
  API->>Start: StartWorkflowCommand
  Start->>DB: admit INSERT instance PENDING + 5 steps
  alt unique_violation on idempotency_key
    Start->>DB: SELECT by idempotency_key
    Start-->>API: existing snapshot
    API-->>Client: 200 OK (do not submit executor)
  else inserted
    Note over DB: admit committed - id is durable
    Start->>Pool: submit run(id)
    Start-->>API: admit snapshot (do not re-load)
    API-->>Client: 201 + Location + PENDING version=0
  end

  Note over API,Client: 201 body is always the admit aggregate. Transition table is normative.

  Pool->>Exec: run(id)
  Exec->>DB: first step-start: position 0 RUNNING + instance RUNNING
  Note over DB: committed - visible on a second connection
  Exec->>Inv: invoke (no open workflow transaction)
  Inv-->>Exec: success
  Exec->>DB: mid-step complete position 0
  loop positions 1..3
    Exec->>DB: step-start position n RUNNING
    Exec->>Inv: invoke
    Exec->>DB: mid-step complete position n
  end
  Exec->>DB: step-start position 4 RUNNING
  Exec->>Inv: invoke
  Exec->>DB: workflow-complete: position 4 COMPLETED + instance COMPLETED

  Client->>API: GET /api/v1/workflows/{id}
  API->>DB: load instance + steps ORDER BY position
  API-->>Client: 200 snapshot (poll until COMPLETED)
```

### Phase 1 crash mid-step (actual guarantee)

```mermaid
sequenceDiagram
  actor Client
  participant Eng as Engine process
  participant DB as PostgreSQL

  Client->>Eng: POST /api/v1/workflows
  Eng->>DB: admit COMMIT
  Eng-->>Client: 201 + id
  Eng->>DB: first step-start CREATE_ORDER RUNNING COMMIT
  Eng->>DB: CREATE_ORDER COMPLETED COMMIT
  Eng->>DB: RESERVE_INVENTORY RUNNING COMMIT
  Note over Eng: stub begins (no real side effect in Phase 1)
  Eng--xEng: process killed
  Note over DB: instance=RUNNING, step1=RUNNING, version=3
  Client->>Eng: GET (process down)
  Eng--xClient: connection refused
  Note over Eng: process restarted, no recovery scanner
  Client->>Eng: GET /api/v1/workflows/{id}
  Eng->>DB: SELECT instance + steps
  Eng-->>Client: 200 status=RUNNING, RESERVE_INVENTORY=RUNNING
  Note over Client,DB: Phase 1: stuck by design. No second invoke.
```

### Phase 1 crash during POST after admission (lost response, not lost id)

```mermaid
sequenceDiagram
  actor Client
  participant Eng as Engine process
  participant DB as PostgreSQL

  Client->>Eng: POST key=order-1001
  Eng->>DB: admit COMMIT
  Eng--xClient: connection reset before 201
  Note over Client: client has no UUID
  Client->>Eng: POST key=order-1001 (retry)
  Eng->>DB: INSERT → unique_violation
  Eng->>DB: SELECT by key
  Eng-->>Client: 200 + id + current snapshot
  Note over Client: GET by id from here
```

If the first request won the INSERT, it may also have submitted the dispatcher before dying. The retry does not submit a second time. If the process died after COMMIT and before submit, the instance stays `PENDING`. Phase 1 left that row stuck. The scanner now publishes the outstanding workflow task. Retry still returns `200` and the id.

**What Phase 1 guaranteed, and what replaced it:**

- The admit commit makes the id durable. Retry with the same required key returns that id. Still true.
- Anything committed before a crash is visible after restart. Still true.
- A second DB connection can observe `step=RUNNING` while the activity is still running. Still true. Since Phase 5 that activity runs in the worker.
- A completed or failed workflow stays terminal across restart. Still true. Phase 23 added `CANCELED` and `TERMINATED` to that set, and Phase 19 added `CONTINUED_AS_NEW`.
- Phase 1 did not continue or retry. Startup did not scan. Phase 2 added `RecoveryScanner`. The live rows are the [crash contract](#crash-contract). Idempotent `200` still does not submit.

### Leftovers Phase 2 and Phase 3 resumed (historical)

The live rows are the [crash contract](#crash-contract). This table is what Phases 2 and 3 did, before Phase 14 replaced row re-invoke and Phase 23 added activity retry. It is not the current poller.

| Leftover | How it happens | Phase 1 | Phase 2 / 3 |
|---|---|---|---|
| Instance `PENDING`, all steps `PENDING` | Crash after admit before first step-start, submit lost, or executor-thread infra failure before first step-start | Stuck in Phase 1 | **Resume:** start first step |
| Instance `RUNNING`, one step `RUNNING`, earlier `COMPLETED`, later `PENDING`, deadline still in the future | Crash during invoke after `RUNNING` commit, or executor-thread infra failure after that commit | Stuck in Phase 1 | **Resume:** re-invoke that `RUNNING` step (`attempt++`) and refresh `deadline_at` |
| Instance `RUNNING`, one step `RUNNING`, `deadline_at` due | Attempt exceeded its timeout, including a crash that outlived the deadline | Not in Phase 1 | **Fail:** step and instance `FAILED`, error `TIMED_OUT`. Do not increment `attempt`. Do not invoke |
| Instance `FAILED`, some `COMPLETED`, one `FAILED`, rest `PENDING` | `failAt` or stub failure | Terminal | **Do not retry** (policy exists for `RUNNING` leftovers only) |
| Instance `RUNNING`, all steps `COMPLETED` | Must **not** occur if workflow-complete is one transaction | Not an expected leftover | N/A if Phase 1 holds the one-transaction rule |

The required idempotency key is how a client learns the id after a lost `201`. That rule still holds.

Phase 14 replaced this table: recovery republishes the outstanding workflow task from history, and an instance `RUNNING` with every forward row `COMPLETED` is legal while the closing workflow task is outstanding. Phase 21 limits that republish to a shard this process holds. Phase 23 adds heartbeat deadlines and `WAITING` retries. The live table is the [crash contract](#crash-contract).

### Dispatch via Kafka (**implemented**, Phase 5; queues since Phase 15)

```mermaid
sequenceDiagram
  participant API as Engine REST
  participant Exec as Executor
  participant DB as PostgreSQL
  participant K as Kafka
  participant W as worker (one process)

  API->>Exec: start (201, already returned after admit)
  Exec->>DB: step RUNNING commit
  Exec--xK: first cut: persist-then-publish (no outbox)
  Note over Exec,K: scanner republishes stale RUNNING
  K->>W: deliver (at-least-once)
  W->>W: execute activity (worker Postgres stores the finished attempt)
  W->>K: activity.results
  K->>Exec: result consumer
  Exec->>DB: complete or fail step (@Version)
  Exec->>DB: next step-start or already terminal
```

Outbox variant (**Planned**, replace the dashed publish — do not keep both):

```mermaid
sequenceDiagram
  participant Exec
  participant DB as PostgreSQL
  participant Relay as Outbox relay
  participant K as Kafka

  Exec->>DB: one transaction: step RUNNING + outbox row
  Relay->>DB: claim unpublished outbox
  Relay->>K: publish
  Relay->>DB: mark published
```

---

## API / Interface Changes

Phase 1 API is small and real. Later phases added the visibility list, signals, queries, cancel, and terminate. Every one of those `/api/v1` routes requires the Phase 22 bearer token. No `?wait=`.

Base path: `/api/v1`. JSON. Since Phase 22 every `/api/v1` path requires `Authorization: Bearer`. `/actuator/health` stays open. Phase 1 had no auth; that shape is historical. See [Phase 22](#phase-22--production-platform-implemented-pr-25).

### `POST /api/v1/workflows`

Admit an `ORDER` workflow. Execution happens after the response is allowed to return.

Request:

```json
{
  "type": "ORDER",
  "idempotencyKey": "order-1001",
  "input": {
    "customerId": "cust-9",
    "items": [{ "sku": "SKU-1", "qty": 1 }],
    "amountCents": 4999
  }
}
```

- `type` required. Only `ORDER` in Phase 1.
- `idempotencyKey` **required**, 1–128 characters. Missing/blank → `400`.
- `input` required object; treated as opaque JSON by the engine (stubs may read `failAt`).

Responses:

- `201 Created` — new instance. Headers: `Location: /api/v1/workflows/{id}`. Body is **exactly** the in-memory admit snapshot: `status=PENDING`, `version=0`, `currentStep=null`, five steps `PENDING` in `position` order, `output=null`. Do **not** re-load the instance after `submit`. A fast executor must not change this body. This is not a terminal promise; `GET` is how clients observe progress.
- `200 OK` — `idempotencyKey` already existed (including unique-violation on insert → reload). Body: existing snapshot at current status. **Do not** re-run and **do not** submit the executor. No requirement to compare payloads. Same key + different input still returns the original instance (payload compare is **Planned** if abuse shows up).
- `400 Bad Request` — unknown type, malformed JSON, missing `input`, missing/blank/too-long key.
- `401 Unauthorized` — missing or unknown bearer token. The body is `Unauthorized`.
- `413 Payload Too Large` — body larger than 64 KB (see Security). An anonymous oversized body is `401`, because the auth filter runs first.
- `503 Service Unavailable` — database unreachable **on this request thread**, or this process holds no shard and the idempotency key is new. An existing key is still `200`.
- `500 Internal Server Error` — unexpected failure **on this request thread** (admit, reload, GET load). Body is a generic error; **no** SQLSTATE, SQL text, or connection string. Executor-thread failures are **not** HTTP `500` — see [Executor-thread infrastructure failures](#executor-thread-infrastructure-failures-phase-1).

Admission algorithm (normative):

1. Validate.
2. If this process holds no shard: an existing idempotency key returns `200` and does not append; a new key is `503`.
3. Pick an id on a shard this process holds. Begin the **admit transaction**, fence that shard, then `INSERT` instance (with `shard_id`) + steps and the first two history events.
4. On unique-key violation (constraint `uq_workflow_instance_idempotency_key` / `DataIntegrityViolationException`): roll back, `SELECT` by key, if found return `200` + snapshot; if not found (shouldn't happen) `500`. Do not submit the executor.
5. On success: commit the admit transaction, submit `WorkflowExecutor.run(id)` to the `TaskExecutor`, return `201` + `Location` + **the admit aggregate already in hand**. Do not `SELECT` again after submit.

Two concurrent POSTs with the same key: one INSERT wins and submits once; the loser takes the unique-violation path and returns `200`.

### `GET /api/v1/workflows/{id}`

- `200 OK` — snapshot, steps `ORDER BY position`. Includes Phase 1 leftovers (`PENDING` / `RUNNING` stuck). Never turns an executor-thread failure into `500`.
- `404 Not Found`.
- `401` when the bearer token is missing or unknown. The body is `Unauthorized`.
- `503` / `500` only if **this GET** cannot talk to the database or hits an unexpected request-thread error.

This is how clients and tests wait for `COMPLETED` or `FAILED`. Poll with a test timeout (e.g. 5 seconds). There is still no `GET` by idempotency key: the key's job is retry-of-POST. Phase 20 adds `GET /api/v1/workflows` as a visibility list that can lag this point read.

Snapshot (both endpoints):

```json
{
  "id": "8f2a0b6e-3c1d-4a77-9b0e-2d5c1a9e4f10",
  "type": "ORDER",
  "definitionVersion": 1,
  "status": "COMPLETED",
  "currentStep": "SEND_NOTIFICATION",
  "idempotencyKey": "order-1001",
  "version": 11,
  "input": { "customerId": "cust-9" },
  "output": { "stub": true, "activity": "SEND_NOTIFICATION" },
  "error": null,
  "createdAt": "2026-09-13T10:00:00Z",
  "updatedAt": "2026-09-13T10:00:00Z",
  "steps": [
    {
      "name": "CREATE_ORDER",
      "position": 0,
      "status": "COMPLETED",
      "attempt": 1,
      "output": { "stub": true, "activity": "CREATE_ORDER" },
      "error": null,
      "startedAt": "2026-09-13T10:00:00Z",
      "completedAt": "2026-09-13T10:00:00Z"
    }
  ]
}
```

`version: 11` is the happy-path terminal value since Phase 14 (the Phase 1–13 transition table ended at 10). Tests assert it after `GET` sees `COMPLETED`. `failAt=CREATE_ORDER` ends at 3. `failAt=PROCESS_PAYMENT` ends `COMPENSATED` at 11.

`201` is always `version=0` / `PENDING`. Idempotent `200` and `GET` may show `version` 0..11 and `output` null until last-success.

Phase 1 had no list, no `POST /signals`, and no `POST /cancel`. Phase 17 adds signals and queries, Phase 20 adds `GET /api/v1/workflows`, Phase 22 requires a bearer token on every `/api/v1` route, and Phase 23 adds cancel and terminate.

### API evolution

Phase 1 `201` means *the instance exists* and the body is the admit snapshot, not *the saga finished*. Tests assert that body, then poll `GET`. Phase 5 keeps this admission shape; only the executor side changes (Kafka instead of `TaskExecutor`). We will not need to break the POST contract to go async.

---

## Incremental Roadmap

Each phase is a meaningful, testable increment. Nothing below Phase 1 is included in the first implementation.

### Phase 0 — Architecture (this document)

No code. Approve or revise this doc.

### Phase 1 — Durable linear orchestrator (**implemented**)

Admit-then-run, in-process stubs, REST start/get, Postgres, Flyway, Testcontainers, commit-before-invoke, restart *as data*. See [First Milestone](#first-milestone-acceptance-criteria-phase-1).

Concepts: state machine, SoT, committed visibility, idempotent admission, optimistic lock, orchestration.

### Phase 2 — Crash recovery + retry with backoff (**implemented**, PR-05)

Phase 2 resumed a committed `RUNNING` step by invoking it again and incrementing `attempt`, and it started a `PENDING` instance that had never left `PENDING`. It did not retry terminal `FAILED`. `next_attempt_at` (`V2`) and a `RetryPolicy` on `StepDefinition` were added here. The scanner used `idx_workflow_instance_status`. The process was still one JVM and activities were still in-process.

Phase 5 moved the invoke to the worker and republished the same attempt. Phase 6 stored the finished attempt. Phase 14 replaced row re-invoke with republish of the outstanding workflow task. Phase 14 removed `StepDefinition`'s `RetryPolicy` and `RETRY_EXHAUSTED`. Phase 23 put `RetryPolicy` on the schedule command. The live rows are the [crash contract](#crash-contract). `FAILED`, `COMPENSATED`, `COMPLETED`, `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED` are still not retried. Idempotent `200` still does not submit.

### Phase 3 — Timeout poller (**implemented**, PR-06)

Phase 3 added a per-attempt deadline. It was not a timer step. Durable timers arrived as history events in Phase 17.

Phase 3 stored `StepDefinition.timeout` (`ORDER` was 5 minutes, `OrderWorkflowDefinition.STEP_TIMEOUT`) and wrote `workflow_step.deadline_at` from the engine `Clock` (`V3`). `started_at` stayed PostgreSQL `now()`. A due `RUNNING` step was committed as step and instance `FAILED`, error text `TIMED_OUT`, `attempt` unchanged. The activity was not interrupted. A late completion was discarded. There was no `TIMED_OUT` enum value. `RETRY_EXHAUSTED` was a Phase 2 failure text. Tests moved a controllable `Clock`.

Phase 14 replaced the instance-fail transaction with `ACTIVITY_TIMED_OUT` and a workflow task, and replaced `StepDefinition.timeout` with the timeout on the schedule command. Phase 23 retries that attempt when the schedule command carries a `RetryPolicy`, and appends `ACTIVITY_TIMED_OUT` only for the final attempt. A missed heartbeat uses the same event with error `HEARTBEAT_TIMEOUT`. The live clocks are [Timeouts](#timeouts). There is still no `TIMED_OUT` status. A late result whose token is no longer live appends nothing.

### Phase 4 — Harden the worker port (**Skipped**)

Skipped. Review of Phase 1 found the seam already clean: `Activity` lives in `engine-api`, and `WorkflowExecutorPackageTest` keeps stub imports out of the executor. Phase 5 then replaced the in-process invoker with Kafka dispatch. The original scope is kept below for the record.

Phase 1 had `Activity` in `engine-api` and a sync `ActivityInvoker` in `engine`. The recorded scope, which was skipped, was:

- contract tests for `Activity` / snapshots
- no remaining `stub` imports outside the invoker package
- document the Phase 5 executor rewrite (do not implement Kafka here)

Phase 1 review found the seam already clean, so this phase was skipped. The bullets above are the scope that was not built.

### Phase 5 — Kafka dispatch + one worker process (**implemented**, PR-08)

- Phase 5 added Kafka (KRaft, no ZooKeeper) to Compose.
- Phase 5's `worker` module depended on `engine-api` only and hosted the five activities. Phase 16 added a dependency on `workflow-sdk`. `failAt` is honored only when `spring.profiles.active=test`.
- After the step-start commit the engine published `activity.tasks` and returned. `workflow_step.next_attempt_at` was the earliest republish time (`workflow.dispatch.republish-after-ms`, default 30 seconds). The publish waited for the broker ack, not for the worker. Phase 15 changed the topic to `activity.tasks.<queue>` (`activity.tasks.order-activities` for ORDER).
- The worker published `activity.results`. A result for a step that was no longer the outstanding attempt was discarded. That discard still holds, and Phase 15 also requires the task token.
- Republish used the same `attempt`. It did not increment `attempt` and it did not consult `RetryPolicy.maxAttempts`. Phase 23 consults the schedule command's `RetryPolicy` only when the attempt has failed or timed out. Same-attempt republish of an `IN_FLIGHT` row is still the Phase 5 rule.
- A crash after a mid-step complete and before the next step-start used to leave a `PENDING` gap the executor started. Phase 14 covers that gap with the outstanding workflow task.
- This cut had no outbox. The scanner republish replaced a lost publish. Do not add a second publish path beside it. There is still no outbox table.
- One worker JVM. No five-service split. Phase 5 had no worker database. Phase 6 added one for `activity_completion`. Stubs are still canned JSON.

Concepts: at-least-once delivery, correlation by `(workflowId, step, attempt)`.

### Phase 6 — Activity idempotency + explicit at-least-once (**implemented**, PR-09)

The worker database (not the engine database) stores one row per finished attempt. The correlation id is `(workflowId, stepName, attempt)`, already present on the task and the result. Phase 6 added no second id and no engine migration. Later phases added engine migrations for other features. `activity_completion` is still the only activity-completion store.

- `activity_completion` primary key is that triple. Flyway for the worker lives in `classpath:db/worker` so the engine migrator does not see it.
- The listener loads the row first. A hit publishes the stored success, output, and error and does not call `Activity.execute`.
- A miss executes, then commits the row, then publishes the committed row. Execute is not inside the completion transaction.
- Two deliveries that both miss may both execute. The primary key keeps one row. The loser publishes the stored winner.
- A crash after the commit and before the publish is recovered by the next delivery, which does not execute.
- A crash during execute, before the commit, still executes again. That is the remaining at-least-once window. Real payment or inventory calls are still not in this phase; the stubs stay canned JSON. The store is the gate those calls must use.
- Tests publish the same task twice through Testcontainers Kafka, including after a new worker process against the same database. The invocation count stays 1 and the second result payload equals the first.

Concepts: effectively-once for a finished attempt = at-least-once delivery + idempotent handler.

### Phase 7 — Compensation / saga rollback (**implemented**, PR-10)

Phase 7 did not leave a forward failure `FAILED` when earlier steps had completed. Its failure transaction set the instance to `COMPENSATING` and inserted one `PENDING` row per completed forward step that had a compensator, in reverse `position` order. The failed step itself was not compensated. A failure of the first step, with nothing completed, stayed `FAILED`.

- Compensation rows were new steps (`COMPENSATE_CREATE_ORDER`, and so on). They used the normal `PENDING` / `RUNNING` / `COMPLETED` walk.
- When a compensation activity succeeded, the forward step it undid became `COMPENSATED`. Its forward `output_json` stayed.
- Phase 7 committed the last compensation success and instance `COMPENSATED` together. Instance `output_json` stayed null. `error` stayed the forward failure.
- A compensation failure or timeout set the instance `FAILED`. Remaining compensation rows stayed `PENDING`.
- `COMPENSATING` was resumed by the scanner. `COMPENSATED` and `FAILED` were terminal.

Phase 14 and Phase 16 replaced that batch insert. `ACTIVITY_FAILED` and `ACTIVITY_TIMED_OUT` leave the instance status alone. A compensation row is inserted when that activity is scheduled, and the instance becomes `COMPENSATING` in that same schedule. `ACTIVITY_COMPLETED` only completes the step. Instance `COMPENSATED` is set later, on `WORKFLOW_FAILED`, when every compensation row is `COMPLETED`. Otherwise `WORKFLOW_FAILED` sets `FAILED`. There are no leftover `PENDING` compensation rows after a compensation failure. The saga itself is a try/catch in `OrderWorkflowImpl`. Stubs still return canned JSON. This is not a graph engine. See [Phase 14](#phase-14--workflow-tasks-implemented).

### Phase 7 statuses

`COMPENSATING` and `COMPENSATED` are instance statuses. `COMPENSATED` is also a forward-step status. Compensation activity rows do not use those values.

## After Phase 7

Phases 1–7 were the current-state core: `WorkflowExecutor` read `workflow_instance` and `workflow_step` and published one activity. Since Phase 14 the executor appends history and publishes workflow tasks. The worker decides.

Phases 8 and 9 are not on the clone path. The clone starts at Phase 13 and, through Phase 23, has shipped history, workflow tasks, matching, the Java SDK, timers, signals, queries, version markers, child workflows with continue-as-new, a visibility index, shard ownership, the production platform, and cancellation, termination, heartbeats, and per-activity retry. There is no later clone phase on this roadmap. Namespaces, retention, extra Compose replicas, Kafka SASL, and CI stay design-only.

Phase 10 and Phase 12, as previously sketched, are withdrawn. Signals, timers, and branches recorded only as updates to `workflow_step` are discarded by replay, which has shipped. A worker protocol chosen only because Kafka "feels slow" is not a matching service. Matching shipped in Phase 15 and kept Kafka. Signals and timers shipped as history events in Phase 17.

The source of truth for the clone is an ordered history of events for each workflow execution. The current rows become a projection that `GET` can read. They stop being the record replay trusts. The decision loop is:

1. The server writes a workflow task when the workflow should make a decision.
2. A worker replays the history in workflow code and returns commands: schedule an activity, start a timer, record a version marker, start a child workflow, continue-as-new, complete, or fail. Signals are external events, not commands.
3. The server compares those commands with the events already recorded. A match advances the replay. A new command is appended and then turned into an activity task, a child run, or a continued run. A command that disagrees with recorded history fails the workflow task.
4. An activity result, a child result, a fired timer, or a signal appends another event and schedules the next workflow task when none is outstanding.

Through Phase 13, `OrderWorkflowDefinition` and the `COMPENSATE_*` rows were the interpreter for the saga. Phase 14 moved the decision into the worker. Phase 16 runs it as the workflow function `OrderWorkflowImpl`: compensation is a try/catch in that function, and `OrderWorkflowDefinition` is only the projection layout. The engine does not grow a general `COMPENSATING` graph. Activity execution stays at-least-once. Phase 6's `(workflowId, stepName, attempt)` completion row remains the guard for a retried activity. Workflow decisions are once-only because they are history events.

Kafka carries tasks and completions. Phase 15 did not replace that transport. It added the queue, the token, and the workflow-task versus activity-task split on top of it. A lost task is recovered by reading history and the matching rows, which is the role the recovery scanner has.

### Phase 8 — Split workers (**Not planned**, optional, not on the clone path)

Not scheduled. Phase 15 task queues let any number of worker processes subscribe to the Kafka topics for the queues they serve, which is the clone's way to split workers. Build this only if a worker must own its own service data before then.

Only when a worker must own its own service data. Same Kafka protocol. Engine unchanged. Skip a split that adds processes without an ownership boundary.

### Phase 9 — Current-state multi-instance (**Not planned**, superseded by Phase 21)

Not scheduled. Phase 21 shard ownership is the clone's multi-instance design and replaces this phase.

Prerequisites: Phase 5 (no in-process activities on the engine) and Phase 6 (idempotent activities) if anything with side effects can run.

- Claim current-state rows with `SELECT … FOR UPDATE SKIP LOCKED`.
- `@Version` rejects stale writers.
- Scheduler and poller are safe with more than one engine process.

That claim would have protected two engines deciding the next step from `workflow_instance`. Since Phase 14 the worker decides from history. Phase 21 shards that history: one owner appends each execution's events. Do not build Phase 9.

### Phase 10 — Withdrawn

Signals, timer steps, and branching on the current-state rows are not a phase. Durable timers, signals, and queries are history events in Phase 17. Conditional next steps and parallel work are workflow code after Phase 16, joined by history rather than by a step-row interpreter.

### Phase 11 — Observability (**Planned**, after Phase 13)

Structured logs exist from Phase 1 (`workflowId`, `type`, `step`, `attempt`, `status`, `version`). History exists. Micrometer, tracing baggage, and an optional UI are still this phase. Do not add a metrics vendor stack to Compose before there is a consumer.

### Phase 12 — Withdrawn

gRPC-if-Kafka-is-slow is not a phase. Workflow tasks and activity tasks, task queues, and task tokens are Phase 15, and that phase kept Kafka as the carrier. Do not add a second worker protocol beside those Kafka topics.

### Phase 13 — History log (**implemented**)

Append-only events for one execution, written in one transaction. Event identity is the workflow execution plus a monotonic `event_id` starting at 1. `workflow_event` is that log. `GET` still reads `workflow_instance` and `workflow_step`, which are the projection updated in the same transaction.

- Phase 13 appended `WORKFLOW_ADMITTED` at admission. Each later committed transition appended its own step-level event: step start, step complete, workflow complete, step fail, compensation planned, instance `COMPENSATING` or `FAILED`, forward step `COMPENSATED`, and instance `COMPENSATED`. Those type names are not in `HistoryEventType`. Phase 14 replaced them. The live set is listed in [Phase 14](#phase-14--workflow-tasks-implemented).
- Phase 13's scanner read that history and then decided from the projection. An empty history was logged and the projection was still used, so a row written before the table existed could resume. Phase 14 replaced that: the scanner republishes the outstanding workflow task, and the worker decides by replaying history.
- Nothing replayed workflow code in this phase. A republish that did not change a row appended nothing. Phase 14 is the phase that replays.

### Phase 14 — Workflow tasks (**implemented**)

Depends on Phase 13. History is now the source of truth. `workflow_instance` and `workflow_step` are a projection that `WorkflowProjection` updates from each event in the same transaction that appends the event. `GET` reads the projection. Nothing that decides the workflow reads it. The engine no longer chooses the next activity. A worker does, by replaying history.

**Decision loop**

1. The engine appends `WORKFLOW_TASK_SCHEDULED` whenever the workflow must decide. That happens at admission, after an activity result or a final activity timeout, after a failed or timed-out workflow task, and, since Phases 17 and 23, after a signal, a fired timer, or a cancel request when no task is outstanding. At most one workflow task is outstanding per execution. A task is identified by `(workflowId, scheduledEventId, attempt)`. Since Phase 15 the completion must also present the task token.
2. After commit, the engine publishes a `WorkflowTask`. Since Phase 15 the topic is `workflow.tasks.<queue>` (`workflow.tasks.order-workflows` for ORDER, or the worker's sticky queue). The task carries the type, `definitionVersion`, input, the task token, and the history up to and including its own `WORKFLOW_TASK_SCHEDULED`. A sticky delivery carries only the events after the prefix that worker cached. A child or a continued run is published the same way, on its own queue and token, with that run's history only. The run lives on its parent's stored shard.
3. The worker (`WorkflowTaskListener`, group `workflow-worker-workflow-tasks`) runs the `WorkflowDecider` for the type. Since Phase 16 that is a thin adapter over the workflow function (`OrderWorkflowImpl` in production). The SDK replays the function from the beginning on a workflow-sdk thread and returns every command, up to the first activity or child whose result is not in history yet. On a sticky delivery the listener first appends the new events to `StickyHistoryCache` and the SDK replays that full list. The cache key is the run id. The listener publishes a `WorkflowTaskCompletion` on `workflow.task.results`, echoing the task token and naming the worker's sticky queue.
4. The engine (`WorkflowTaskResultListener`, group `workflow-engine-workflow-tasks-` plus this server's owner id) acknowledges a completion for a shard it does not hold and appends nothing. The owner fences the stored shard, then locks the instance. A completion whose task token is unknown is discarded. `CommandMatcher` compares command `i` with recorded command event `i`. The command events are `ACTIVITY_SCHEDULED`, `TIMER_STARTED`, `MARKER_RECORDED`, `WORKFLOW_COMPLETED`, `WORKFLOW_FAILED`, `WORKFLOW_CANCELED`, `CHILD_WORKFLOW_STARTED`, and `WORKFLOW_CONTINUED_AS_NEW`. A marker, a timer, and a child start do not close the workflow. `WORKFLOW_CANCELED` does (Phase 23).
5. On acceptance, one transaction appends `WORKFLOW_TASK_COMPLETED`, then one event per new command. A child start and continue-as-new also admit the new run in that transaction, on the parent's shard. If a result the worker did not see arrived after the task's scheduled event, it also appends a follow-up `WORKFLOW_TASK_SCHEDULED`. After commit, the engine publishes each new activity task and each scheduled workflow task. The new run's token is minted on that first route, inside a fenced transaction.
6. An activity result (`activity.results`) is applied only by the shard owner, and only when the token is live. It appends `ACTIVITY_COMPLETED` or `ACTIVITY_FAILED`, and `WORKFLOW_TASK_SCHEDULED` when no task is outstanding. A child result is the same kind of external event for the parent, on that same shard.


Commands (`WorkflowCommandType`): `SCHEDULE_ACTIVITY`, `COMPLETE_WORKFLOW`, `FAIL_WORKFLOW`, `START_TIMER`, `RECORD_MARKER`, `START_CHILD_WORKFLOW`, `CONTINUE_AS_NEW`, and `CANCEL_WORKFLOW`. `SCHEDULE_ACTIVITY` carries the activity name, start-to-close timeout, optional heartbeat timeout, and optional `RetryPolicy` (`ScheduleActivityAttributes`). ORDER uses the two-argument form: name and start-to-close only. `WorkflowCommand` is a tagged union of one attributes record per type. Signals, timer firings, a cancel request, and a terminate are external events, not commands.

Events (`HistoryEventType`), the live set: `WORKFLOW_ADMITTED`, `WORKFLOW_TASK_SCHEDULED`, `WORKFLOW_TASK_COMPLETED`, `WORKFLOW_TASK_FAILED`, `WORKFLOW_TASK_TIMED_OUT`, `ACTIVITY_SCHEDULED`, `ACTIVITY_COMPLETED`, `ACTIVITY_FAILED`, `ACTIVITY_TIMED_OUT`, `WORKFLOW_COMPLETED`, `WORKFLOW_FAILED`, `TIMER_STARTED`, `TIMER_FIRED`, `WORKFLOW_SIGNALED`, `MARKER_RECORDED`, `CHILD_WORKFLOW_STARTED`, `CHILD_WORKFLOW_COMPLETED`, `CHILD_WORKFLOW_FAILED`, `WORKFLOW_CONTINUED_AS_NEW`, `WORKFLOW_CANCEL_REQUESTED`, `WORKFLOW_CANCELED`, and `WORKFLOW_TERMINATED`. Phase 14 replaced the Phase 13 step-level event types. Later phases added the timer, signal, marker, child, continue-as-new, cancel, and terminate events. A result or task event names its scheduling event in `scheduled_event_id`. A marker stores its change id in `step_name` and its version in `attempt`. A child event stores the other run in `related_workflow_id`. Heartbeats are not events.

**Rejection (non-determinism)**

A completion is rejected for any of these reasons:

- `NON_DETERMINISTIC`: a command disagrees with the recorded event at its position, or the replay produced fewer commands than history records. Omitting a recorded marker, or emitting one history does not have at that position, is this cause.
- `BAD_COMMAND`: the extension is invalid. A command follows a closing command, a command is null, or an activity name is scheduled a second time. A marker is not a closing command.
- `WORKER_FAILURE`: the worker sent `failure`, and the text does not start with `UNSUPPORTED_VERSION`.
- `UNSUPPORTED_VERSION` (Phase 18): the recorded marker version, or `DEFAULT_VERSION` when history has no marker, is outside the range the worker's code passed to `getVersion`. The detail is `UNSUPPORTED_VERSION: changeId=<id> version=<n> supported=[<min>,<max>]`.

The transaction appends `WORKFLOW_TASK_FAILED`, with the cause in `error` and the explanation in `detail`, and then `WORKFLOW_TASK_SCHEDULED(attempt + 1)`. It appends **nothing** for any command in the rejected list. Retries never fail the execution, which matches Temporal: a non-determinism bug blocks the execution until a fixed worker is deployed.

**Workflow-task timeout and retry**

A task's dispatch time is the time it was scheduled. For attempt 2 and later, it is that time plus a backoff: `retry-initial-backoff-ms` (default 1000) doubled for each further attempt, capped at `retry-max-backoff-ms` (default 60000). Its deadline is the dispatch time plus `workflow.workflow-task.timeout-ms` (default 10000), read from the engine `Clock`. `TimeoutPoller` appends `WORKFLOW_TASK_TIMED_OUT` and `WORKFLOW_TASK_SCHEDULED(attempt + 1)` for a due deadline. A late completion for the old attempt is discarded. In Phase 14 a due activity `deadline_at` appended `ACTIVITY_TIMED_OUT` with error `TIMED_OUT`; since Phase 23 that happens only on the last attempt the retry policy allows (see the Current contract). The decider treats it as a failure.

**Schema (`V6__workflow_tasks.sql`, expand-only)**

- `workflow_event` gains `scheduled_event_id`, `payload_json JSONB`, and `timeout_ms`.
- `workflow_instance` gains `last_event_id`, which is the next-id counter, and the outstanding task: `workflow_task_scheduled_event_id`, `workflow_task_attempt`, `workflow_task_dispatch_at`, and `workflow_task_deadline_at`.
- `workflow_step` gains `scheduled_event_id`.

These columns are derived mutable state. Every one of them is set by `WorkflowProjection` from an event.

**Transactions and locking**

Every append transaction fences the shard lease (Phase 21), then loads the instance with `SELECT … FOR UPDATE`, and appends at least one event. Every append sets `last_event_id`, so `@Version` increases by exactly one per transaction. The lease update is a different row and does not change that count. A discarded message appends nothing and leaves `version` unchanged. `started_at` and `completed_at` come from PostgreSQL `now()` in the same transaction. Tasks are published only after commit (commit-before-publish).

| Transaction | Appends | `version` |
|---|---|---|
| Admit | `WORKFLOW_ADMITTED`, `WORKFLOW_TASK_SCHEDULED(1)` | 0 |
| Accept a workflow task | `WORKFLOW_TASK_COMPLETED`, new command events, optional follow-up task | +1 |
| Reject a workflow task | `WORKFLOW_TASK_FAILED`, `WORKFLOW_TASK_SCHEDULED(n+1)` | +1 |
| Activity result | `ACTIVITY_COMPLETED` or `ACTIVITY_FAILED`, then `WORKFLOW_TASK_SCHEDULED(1)` if none is outstanding | +1 |
| Timeout | `ACTIVITY_TIMED_OUT` and/or `WORKFLOW_TASK_TIMED_OUT` + retry, then a task if none is outstanding | +1 |

Terminal versions:

- Happy path: **11**. Five rounds of (accept + schedule, then result + task) is 10, plus the closing accept.
- `failAt=CREATE_ORDER`: `FAILED` at **3**.
- `failAt=PROCESS_PAYMENT`: `COMPENSATED` at **11**. That is three forward rounds and two compensation rounds, plus the close.
- `CREATE_ORDER` timed out: `FAILED` at **3**.

These replace the Phase 1 transition table's `10`, `2`, and `6`/`10`.

**Projection rules**

- `WORKFLOW_TASK_COMPLETED` moves a `PENDING` instance to `RUNNING` in that same transaction, whatever commands the task returns. A timer-only or signal-only workflow is therefore `RUNNING` at version 1. ORDER schedules its first activity in that same transaction, so the terminal versions stay 11 / 3 / 11. A rejected or timed-out task does not do this fold.
- `ACTIVITY_SCHEDULED` moves the activity's row to `RUNNING`, sets `attempt = 1`, and sets `deadline_at` from the command timeout and `next_attempt_at` from the republish delay. A compensation sets the instance to `COMPENSATING`. A forward activity leaves `RUNNING` in place when the task completion already set it.
- A compensation row is inserted at the next `position` when its activity is scheduled. That is a change from Phase 7, which inserted every compensation row `PENDING` when the forward step failed. After a compensation failure, there are no `PENDING` compensation rows for the rest.
- `ACTIVITY_COMPLETED` sets the row `COMPLETED`. A completed compensation marks its forward row `COMPENSATED`.
- `ACTIVITY_FAILED` and `ACTIVITY_TIMED_OUT` set the row `FAILED` and leave the instance status alone. What happens next is the decider's choice.
- `WORKFLOW_COMPLETED` sets `COMPLETED` and copies the result, which is the last activity's output, into `output_json`.
- `WORKFLOW_FAILED` sets `COMPENSATED` when at least one compensation ran and all of them are `COMPLETED`. Otherwise it sets `FAILED`. Either way it sets `error` to the command's error and `output_json` to null.

The `GET` body is unchanged in shape.

**Saga in the decider**

Phase 16 moved this saga into `OrderWorkflowImpl`. The behavior Phase 14 shipped is unchanged: five forward activities in order, each with a 5-minute start-to-close timeout; on success, complete with the last output; on failure or timeout, `COMPENSATE_<name>` for each completed activity, newest first, then `FAIL_WORKFLOW` with the original error; a failed compensation fails with that compensation's error. `OrderWorkflowDecider` is the adapter that replays the function. `OrderWorkflowDefinition` keeps only the row layout and the forward/compensation names that the projection uses. `failAt` still lives only in the worker's stubs under the `test` profile.

**Crash and recovery (as Phase 14 left it)**

Phase 14 republished an outstanding workflow task from history, timed out an unanswered task, discarded a stale completion, and republished a due `RUNNING` activity at the same attempt. A due activity deadline appended `ACTIVITY_TIMED_OUT`. Terminal executions were not selected. An open execution with no workflow-task history was skipped with a warning. A history/row mismatch was skipped with an error.

Phase 21 limits republish, timeout, and timer fire to a shard this process holds. Phase 23 adds `HEARTBEAT_TIMEOUT` and `WAITING` retries that append nothing until the final attempt. The live table is the [crash contract](#crash-contract). Do not implement from this paragraph alone. The in-memory published set is still cleared on restart, so the owner's startup pass republishes outstanding tasks on shards it holds.

The scanner reads history to find the outstanding task, which is the newest `WORKFLOW_TASK_SCHEDULED` that no completion, failure, or timeout references. It cross-checks the row.

**Replaced invariants**

- *"Commit last-step `COMPLETED` and instance `COMPLETED` in one transaction"* no longer holds. The last activity's result commits with a workflow task, and the close commits when that task is accepted. The window between them (instance `RUNNING` and all forward rows `COMPLETED`) is legal, because the outstanding workflow task covers it, and a lost task is repaired by recovery or by the timeout.
- Phase 14 removed the `RetryPolicy` that had lived on `StepDefinition`, and the `RETRY_EXHAUSTED` failure text. Neither name is in the code. Phase 23 added a different `RetryPolicy` on `ScheduleActivityAttributes`. Null means one attempt.
- Phase 14 removed `StepDefinition.timeout` and `OrderWorkflowDefinition.STEP_TIMEOUT`. The start-to-close timeout is on the schedule command (`ORDER`: `OrderWorkflow.ACTIVITY_TIMEOUT`, 5 minutes).

**Known gaps left after Phase 15**

- There is no `WORKFLOW_TASK_STARTED` event. The workflow-task timeout still counts from dispatch, so a task that waits in Kafka behind a busy worker can time out. Recording a start would add an event on every task and change the `@Version` counts, so Phase 15 did not add it. Sticky delivery has its own schedule-to-start timeout, and that timeout appends nothing.
- A long run of failing retries still grows history by two events per attempt. Temporal stops recording transient retries after the first. Compacting that history would also change versions on the retry path, so it stays as Phase 14 left it.
- A sticky task carries only the new events. The worker still returns every command from the start of history. Phase 16 replays the cached prefix plus those events; it does not resume a parked thread. `CommandMatcher` still matches from the first command, including a Phase 18 marker. Accepting only the new commands would break that rule.

### Phase 15 — Matching (**implemented**)

Depends on Phase 14. Kafka stays the carrier. Postgres holds the matching state. History is unchanged, so the Phase 14 `@Version` counts stay: happy path **11**, `failAt=CREATE_ORDER` **3**, `failAt=PROCESS_PAYMENT` **11**.

**Queues**

`ORDER` starts on the workflow task queue `order-workflows`. Its activities are scheduled on the activity task queue `order-activities`. The queue name is copied onto `workflow_instance.task_queue` at admission. A workflow task and an activity task are never the same delivery.

Kafka topic is one per (kind, queue): `{prefix}{queue}`. The default prefixes are `workflow.tasks.` and `activity.tasks.`, so the topics are `workflow.tasks.order-workflows` and `activity.tasks.order-activities`. A sticky queue is just another workflow queue, for example `sticky-worker-1`, topic `workflow.tasks.sticky-worker-1`. A worker subscribes to the topics for the queues it serves, plus its own sticky topic unless `workflow.worker.consume-sticky` is false. Completions still use the single topics `workflow.task.results` and `activity.results`. The record key is the workflow id. The token is not logged.

**Tokens**

Each outstanding attempt has one row in `task_attempt`. The primary key is a random UUID string. It is not derived from the workflow id. The task carries that token. The completion must send it back. The engine fences the stored shard first (Phase 21), then loads that row. An unknown token, including a missing one, returns after the fence and appends nothing. A stolen epoch drops the local lease even when the token is absent. A known token is then checked under the instance lock: it applies only when its kind, workflow, scheduled event, and attempt are the outstanding attempt. A stale token (the attempt moved on) or a reused token appends nothing and leaves `workflow_event` and `@Version` unchanged. Accepting a completion deletes the row, or replaces it when the same transaction schedules the next attempt. A restarted engine reads the row and republishes the same token to the queue the row names.

**Sticky workers**

When a worker completes a workflow task it names its sticky queue (`workflow.worker.sticky-queue`, default `sticky-worker-1`). The engine stores that queue and the scheduling event id of the task the worker just saw in `workflow_sticky`. The next workflow task for that execution is published to the sticky topic with `partialHistory` true and only the events after that id. That slice is every event id in the range, including a `MARKER_RECORDED` event (Phase 18) when the marker was appended after the cached id. The worker appends them to `StickyHistoryCache` and replays the full history. Since Phase 16 that replay is the workflow SDK, which starts the workflow function from the first event of the cached prefix plus the new events. A marker that was cached earlier is in the prefix, so a later sticky task whose new events do not repeat it still sees it. The cache is least-recently-used, capped by `workflow.worker.sticky-cache-size` (default 1000 executions). The worker still returns every command from the start; `CommandMatcher` compares markers the same way it compares other command events.

The sticky route gets a schedule-to-start deadline: the engine clock plus `workflow.matching.sticky-schedule-to-start-ms` (default 5000). That value should stay shorter than `workflow.workflow-task.timeout-ms` (default 10000) so a dead sticky worker is redirected before the workflow-task timeout appends a retry. `TimeoutPoller` compares the deadline to the engine clock. When it is due, the same attempt is published to the normal queue with the full history and the sticky assignment is removed. A worker that has no cached prefix reports `cacheMiss`; the engine does the same redirect immediately. Neither path appends a history event. A worker crash with an outstanding sticky task is recovered by that deadline. An engine restart republishes the outstanding attempt to whichever queue the row currently names, because the in-memory "already published" record is empty.

**Schema (`V7__task_queues.sql`, expand-only)**

- `workflow_instance.task_queue` — the normal workflow queue, set at admission.
- `task_attempt` — token, kind, queue, normal queue, identity `(workflow, kind, scheduled event, attempt)`, routing `PENDING` / `STICKY` / `NORMAL`, sticky deadline.
- `workflow_sticky` — sticky queue, last event the worker has cached, schedule-to-start timeout.

Open executions are backfilled with a token so an upgrade can republish them. The worker database's `activity_completion` gains a nullable `task_token` (`V2`) so a redelivery publishes a completion the engine will accept.

**Not in this phase**

No HTTP long-poll. No `WORKFLOW_TASK_STARTED`. No compaction of workflow-task retries. See the Phase 14 gaps above.

### Phase 16 — Java workflow SDK (**implemented**, PR-19)

Depends on Phase 14 and runs on the Phase 15 delivery path (named queues, task tokens, sticky workers). The SDK does no I/O on the workflow thread. No schema change.

**Module**

`workflow-sdk` (`com.workflowengine.sdk`) depends on `engine-api` only. The worker depends on it. The engine does not: `runtime` and `history` must not name `com.workflowengine.sdk`, same rule as the worker package. `OrderWorkflowDecider` is a thin adapter. The saga is `OrderWorkflowImpl`, one workflow function. `OrderWorkflowDefinition` stays the projection layout.

**Execution model**

On each workflow task the listener calls `WorkflowRuntime.decide`. That borrows one thread from a fixed pool of 8 daemon threads named `workflow-sdk-N` and runs a new instance of the workflow class there. The Kafka listener thread blocks until the call returns; the function does not run on it. That listener thread is non-daemon. The worker sets `spring.main.web-application-type` to `none`, so those threads are what keep the process up after `main` returns. They stop when the Spring context stops.

The function calls an activity stub (`Workflow.newActivityStub`). The stub appends `SCHEDULE_ACTIVITY` (activity name and start-to-close timeout) and parks the workflow thread. The listener thread then looks at recorded history:

- The command matches the recorded command event at that index and the activity's result is in history: the thread resumes. Success returns the output JSON. `ACTIVITY_FAILED` and `ACTIVITY_TIMED_OUT` throw `ActivityFailure` with the recorded error (a blank error becomes `ACTIVITY_FAILED:<name>`).
- The command is past the recorded commands, the result is not in history yet, or the command disagrees with the recorded event: the thread is stopped. The task returns every command issued from the first line, including the one that stopped it.

Sticky delivery does not keep a parked workflow thread. `WorkflowTaskListener` stores a normal task's full history in `StickyHistoryCache`, keyed by run id. A sticky task (`partialHistory`) carries only the new events, including a marker, a timer, a signal, a child event, or a cancel request appended after the cached prefix. The listener appends them when the first new event id is the cached last id plus one, then calls `WorkflowRuntime.decide` with that full list (the cached prefix plus the new events). The SDK replays the workflow function from the first event of the list it is given, the same way it replays a normal task, so a marker that sits only in the cached prefix is still the next command when a later sticky task does not repeat it. A cache miss sets `cacheMiss` on the completion and does not decide; the engine republishes the same attempt on the normal queue with full history and appends nothing. A decision's completion echoes the task token and names this worker's sticky queue. The session and the thread-local are dropped when the task returns, and the thread goes back to the pool. A function that spins and ignores interrupt can hold one of the 8 threads until it returns; that is the bound. Phase 17 timers and awaits park the same way an activity does. A version marker does not park. A child call parks the same way an activity does, and continue-as-new throws `ContinueAsNew`. A new run is a different cache key. Phase 23 throws `CanceledFailure` at an activity, a sleep, an await, or a child wait when a cancel request is visible, including on a sticky task. Heartbeat timeouts and retry policies ride on the schedule command and are enforced with the activity task token. Activity arguments are not sent on the command in this phase; the activity still receives the workflow input from the task, and step input stays null.

A normal return appends `COMPLETE_WORKFLOW` with the returned string (or null for `void`). `WorkflowFailure`, an `ActivityFailure` the function does not catch, and an uncaught `ChildWorkflowFailure` append `FAIL_WORKFLOW`. `ContinueAsNew` appends `CONTINUE_AS_NEW`. `CanceledFailure`, and a normal return while a cancel is still visible, append `CANCEL_WORKFLOW`. `UnsupportedWorkflowVersion` (Phase 18) fails the workflow task with `UNSUPPORTED_VERSION` and an empty command list. Any other exception is a worker failure: the completion's `failure` is set, the command list is empty, and the engine records `WORKFLOW_TASK_FAILED` with `WORKER_FAILURE` and a retry. The execution is not closed.

**Determinism**

Workflow code and the SDK types that run on the workflow thread must not call `System.currentTimeMillis`, `Instant.now`, `Random`, `UUID.randomUUID`, or do I/O. Activities are the only place for clocks, random values, and I/O. The replay deadline uses `System.nanoTime` on the caller thread only. The same history must produce the same commands. A command that disagrees with the recorded event is returned as-is; `CommandMatcher` records `NON_DETERMINISTIC` and appends nothing for the commands. `WorkflowReplayer` replays a JSON history resource against a workflow class and throws `NonDeterministicWorkflowException` (message starts with `NON_DETERMINISTIC`) when the commands are not exactly the recorded ones. That check is for tests. The live worker does not throw it.

**ORDER**

`OrderWorkflowImpl.execute` runs `CREATE_ORDER`, `RESERVE_INVENTORY`, `PROCESS_PAYMENT`, `CREATE_SHIPMENT`, `SEND_NOTIFICATION`, each with a 5-minute start-to-close timeout. It returns the last output. On `ActivityFailure` it runs `COMPENSATE_<name>` for the completed activities, newest first, then throws `WorkflowFailure` with the original error. A compensation failure throws `WorkflowFailure` with that compensation's error and stops. Terminal versions are unchanged: happy path `COMPLETED` at 11, `failAt=CREATE_ORDER` `FAILED` at 3, `failAt=PROCESS_PAYMENT` `COMPENSATED` at 11, unknown `failAt` completes.

### Phase 17 — Timers, signals, and queries (**implemented**, PR-20)

Depends on Phase 14 and Phase 16. ORDER's `@Version` counts stay 11 / 3 / 11. The test type `TIMER_SIGNAL` is registered in engine main and on the worker only when `spring.profiles.active=test` (`TimerSignalWorkflowConfiguration`, the same profile gate as the Phase 19 probes). It is not part of the ORDER saga. The worker's test profile subscribes to `timer-signal-workflows` as well as `order-workflows`, so Compose can run the timer, signal, and query demo. A first task that only sleeps or waits for a signal still moves the instance to `RUNNING` in that completion.

**Timer**

`Workflow.sleep(Duration)` records `START_TIMER`. The timer id is the count of timers that replay has started (`"1"`, `"2"`, …). The command carries the duration, not a fire time. `CommandMatcher` accepts it when the id and the duration match `TIMER_STARTED`. The engine, in that same transaction, sets `workflow_event.fire_at` to the engine `Clock` plus the duration and inserts `workflow_timer` (`V9__timers.sql`). `TimerPoller` reads at most `workflow.timer.batch-size` due rows per pass (default 100), using that same clock. `WorkflowExecutor.fireTimer` appends `TIMER_FIRED` (referencing the started event), deletes the row, and schedules a workflow task when none is outstanding. The delete commits with the event, so a timer fires once and a restart does not lose a row that is still there. The startup pass fires timers that came due while the process was down. `TimeoutPoller` is unchanged: it is the activity and workflow-task deadline, not this timer.

**Signal**

`POST /api/v1/workflows/{id}/signals/{name}` with a JSON body appends `WORKFLOW_SIGNALED` under the instance lock. The name is 1..128 characters. The body is limited by the 64 KB filter and is not logged at INFO. Unknown id is 404. The stored shard is fenced before the closed check. A server that does not hold that shard returns 503, appends nothing, and does not acquire it, including when the run is already closed. A closed execution the owner sees (`COMPLETED`, `FAILED`, `COMPENSATED`, `CONTINUED_AS_NEW`) is 409 and appends nothing. Success is 202. When no workflow task is outstanding, the same transaction schedules one. When one is outstanding, that task's completion schedules the follow-up, the same rule as an activity result that arrived during the task, so the signal is not dropped. Delivery order is history order. At `Workflow.await`, and before a timer command, the SDK invokes `@SignalMethod` handlers for signals whose event id is before the next recorded command (or every signal still in the task, when the workflow is only waiting). Handlers must not call `Workflow`.

**Query**

`POST /api/v1/workflows/{id}/queries/{name}` is not `GET`. The engine reads history without locking the instance, publishes a `QueryTask` on `workflow.queries.<queue>` (full history, not the sticky suffix), and waits up to `workflow.query.timeout-ms` (default 3000) for `workflow.query.results`. The worker's query listener is a different Kafka consumer from the workflow-task listener. It replays the workflow function on a `workflow-sdk-` thread and runs the `@QueryMethod`. The answer is `{"result": ...}`. Nothing is appended. A handler that calls `Workflow` fails the query (`QUERY_MUTATION`) and the HTTP call is 500. An unknown query name is 404. No worker answering is 504 `Gateway Timeout`. A publish failure is 503. The payload and the result are not logged at INFO.

**Commands and events added**

`START_TIMER` → `TIMER_STARTED`. External events: `TIMER_FIRED`, `WORKFLOW_SIGNALED`. `HistoryEvent` carries `eventName` and `fireAtEpochMilli` beside the Phase 19 link fields. Workflow code must not branch on the fire time. A timer is one command position, the same as a marker or a child start. Continue-as-new deletes unfired `workflow_timer` rows and does not copy them or recorded signals onto the new run.

### Phase 18 — Versioning (**implemented**, PR-21)

Depends on Phase 16. No schema change and no REST change. The deployed ORDER function does not call `getVersion`, so the documented terminal versions stay 11, 3, and 11. A marker is one more event inside the workflow-task completion that first records it, not its own transaction, so `@Version` does not rise an extra time.

**API**

`Workflow.getVersion(changeId, minSupported, maxSupported)` and `Workflow.patched(changeId)`. `Workflow.DEFAULT_VERSION` is `-1`. It is not stored. It means this history has no marker for that change id at the next command position.

The call runs on the workflow thread and reads no clock and no configuration. The version is the recorded marker or, when the call extends history, `maxSupported`.

- No recorded command is left at this position: append `RECORD_MARKER` with version `maxSupported` and return it. The thread does not park. The engine appends `MARKER_RECORDED` in the same transaction as `WORKFLOW_TASK_COMPLETED` and the other new commands.
- The next recorded command event is `MARKER_RECORDED` for this change id: return its version and emit the same command, so command positions stay aligned. A second call with the same change id in one replay returns that version and does not emit another marker.
- The next recorded command is anything else: return `DEFAULT_VERSION` and emit no command. A marker later in history is not consulted. Emitting one here would shift every following command and `CommandMatcher` would reject the task. This is the rule that lets an execution started on older code replay after the function changes. The matcher itself has no hole for a missing marker; the SDK simply does not produce a command.

A version outside `[minSupported, maxSupported]`, including `DEFAULT_VERSION` when `minSupported` is higher, throws `UnsupportedWorkflowVersion`. That fails the workflow task. The event error is `UNSUPPORTED_VERSION` and the detail is `UNSUPPORTED_VERSION: changeId=<id> version=<n> supported=[<min>,<max>]`. The execution is not closed. The engine schedules a retry, the same as every other task failure, so a worker whose range includes the recorded version can take the task. The same code fails again. The failure extends `Error`, so a workflow `catch (Exception)` does not swallow it.

`patched(changeId)` is `getVersion(changeId, DEFAULT_VERSION, 1) != DEFAULT_VERSION`.

**Storage and matching**

`MARKER_RECORDED` is a command event, with `ACTIVITY_SCHEDULED`, `TIMER_STARTED`, `WORKFLOW_COMPLETED`, `WORKFLOW_FAILED`, `WORKFLOW_CANCELED`, `CHILD_WORKFLOW_STARTED`, and `WORKFLOW_CONTINUED_AS_NEW`. The change id is `workflow_event.step_name` (1..64 characters, replayed as `HistoryEvent.activityName`). The version is `workflow_event.attempt` (replayed as `HistoryEvent.attempt`). `WorkflowProjection` ignores the event: no step row and no status change. Command `i` must still match recorded command event `i`. A marker matches when the change id and the version match. It does not close the workflow, so later commands in that completion remain valid. Omitting a recorded marker, or emitting a different one at that position, is `NON_DETERMINISTIC`. Nothing from that completion is appended, and the execution stays open.

**ORDER**

`OrderWorkflowImpl` is unchanged and is what `OrderWorkflowDecider` runs. `OrderChange.deploy` selects another class on the listener thread before replay; the workflow thread does not read the hook. `VersionedOrderWorkflow` calls `getVersion("order-notify-before-ship", DEFAULT_VERSION, 1)`. Version `-1` keeps shipment then notification, which is what a recorded v1 history replays. Version `1` sends the notification first. `NarrowOrderWorkflow` passes `[2, 2]`, so a history that recorded version 1 fails the task with `UNSUPPORTED_VERSION`.

**Sticky replay**

Phase 18 runs on the Phase 15 sticky path. A sticky workflow task carries only the events after `workflow_sticky`'s last seen event id. `MARKER_RECORDED` is an ordinary history event, so it is in that slice when it was appended after the event the worker last cached, and it is in `StickyHistoryCache` when it was appended earlier. `WorkflowTaskListener` builds the full list (cached prefix plus the new events) before `WorkflowRuntime.decide`. The SDK's history index treats `MARKER_RECORDED` as a command event in that list. `getVersion` therefore sees the same next command it would see on a normal task that carried the full history. The SDK does not read the partial-history flag. A cache miss still falls back to the normal queue with the full history, markers included, and appends nothing. The marker stays inside the workflow-task completion that first records it, so the `@Version` counts stay 11, 3, and 11.

### Phase 19 — Child workflows and continue-as-new (**implemented**, PR-22)

Depends on Phase 14 and Phase 16. No change to ORDER's terminal versions (11 / 3 / 11). Kafka stays the carrier. Postgres history stays the source of truth.

**Runs**

A run is one `workflow_instance` row and its `workflow_event` history. Continue-as-new does not reuse that row. It allocates a new run id. `lineage_id` is the first run's id and is copied onto every later run. `continued_from_workflow_id` points at the previous run. The closed run stores `continued_workflow_id` and status `CONTINUED_AS_NEW`.

`GET /api/v1/workflows/{id}` returns that run only. It does not follow the chain. The body adds `parentWorkflowId`, `lineageId`, `continuedFromWorkflowId`, and `continuedWorkflowId`. A continued run has `output` null; the state that was passed is the next run's input. A client walks `continuedWorkflowId`.

**Child workflow**

`Workflow.executeChild(type, inputJson, workflowId)` records `START_CHILD_WORKFLOW`. The engine accepts it as `CHILD_WORKFLOW_STARTED` on the parent (child run id, child type, input). In that same transaction it admits the child: `WORKFLOW_ADMITTED` (which records `parentWorkflowId`) and `WORKFLOW_TASK_SCHEDULED`. The child's idempotency key is `child:<parent id>:<task event id>:<command index>`. A null `workflowId` is assigned by the engine. Replay copies that id from `CHILD_WORKFLOW_STARTED`, so the command matches. Workflow code must not call `UUID.randomUUID`.

When a child run reaches `COMPLETED`, the same transaction appends `CHILD_WORKFLOW_COMPLETED` on the parent and schedules a workflow task if the parent has none outstanding. `FAILED` and `COMPENSATED` append `CHILD_WORKFLOW_FAILED`. The related id is the child's `lineage_id`, which is the id the parent stored at start, so a child that continued-as-new still completes the same child. The SDK returns the result or throws `ChildWorkflowFailure`, which the parent may catch. An uncaught child failure becomes `FAIL_WORKFLOW`.

**One local transaction, not XA**

The parent event and the new run live in the same Postgres database, so one local transaction writes both. There is no distributed transaction and no outbox. Phase 21 keeps that single transaction and places the new run on the parent's shard rather than adding a transfer-task outbox. The reasoning is in the Phase 21 section. A crash before commit leaves neither the event nor the new run. A crash after commit leaves both. Recovery republishes the new run's workflow task if the publish was lost. A redelivered completion is not an extension once the command event is recorded, so it does not admit a second run. The idempotency key is the second guard if a bug tried to insert again.

A child close that also updates the parent locks the smaller run id first, then the other. That cannot deadlock with a decision that locks the parent.

**Parent close policy: abandon**

Closing a parent, including by continue-as-new, cancel, or terminate, does not terminate or cancel its children. The child sees nothing: its history gains no `WORKFLOW_CANCEL_REQUESTED` and no `WORKFLOW_TERMINATED`. It keeps running and closes on its own. A child result is not appended to a parent run that is already terminal, including `CANCELED`, `TERMINATED`, and `CONTINUED_AS_NEW`. The child notifies the run that started it. A later run of that parent does not inherit the in-flight child. Upgrade when continue-as-new of a parent must keep waiting on children it already started. Phase 23's cancel of a parent that is parked on a child throws `CanceledFailure` at that wait, so the parent can close while the child is still running. Terminate does not run the parent at all. Terminate fences the parent's stored shard once. The child inherited that shard, so the transaction does not lock a second lease and does not write the child.

A child that continues-as-new copies `parent_workflow_id` onto the next run and does not notify the parent until a run truly closes.

**Continue-as-new**

`Workflow.continueAsNew(inputJson)` throws `ContinueAsNew` (an `Error`, so `catch (Exception)` does not swallow it). The engine appends `WORKFLOW_CONTINUED_AS_NEW` and, in that same transaction, admits the next run with that input, the same type and definition version, the same lineage, the same parent, and a history of only `WORKFLOW_ADMITTED` plus `WORKFLOW_TASK_SCHEDULED`. The idempotency key is `can:<closed run id>`. `CONTINUED_AS_NEW` is terminal. The scanner does not select it. Each run's history stays the events of that run, so a loop that continues N times does not grow one history without bound.

**Commands and events**

Command events gained `CHILD_WORKFLOW_STARTED` and `WORKFLOW_CONTINUED_AS_NEW`. External events gained `CHILD_WORKFLOW_COMPLETED` and `CHILD_WORKFLOW_FAILED`. `CommandMatcher` compares child type and child id, and it still compares a marker's change id and version at that marker's own position. A marker and a child start in one history are two positions; the marker does not close the run, so the child command after it is still valid. The matcher does not compare input JSON, because JSONB may rewrite whitespace, the same way it does not compare an activity timeout. `START_CHILD_WORKFLOW` does not close the parent. `CONTINUE_AS_NEW` does close the run. A `PENDING` parent becomes `RUNNING` when that workflow task completes, which is the same transaction as the child start, and the same transaction in which ORDER schedules its first activity.

**Queues, tokens, and sticky cache**

A new run is dispatched on the Phase 15 path and stored on the parent's shard (Phase 21). The child's workflow task queue is the queue on its definition (`order-workflows` for the test probes, which is the queue the worker already subscribes to). A continued run copies the closing run's `task_queue`. The first publish of that run mints its task token. The admit transaction does not insert the token: minting flushes the persistence context, and that flush would also write the already-dirty parent and bump `@Version` a second time. The new run's own version stays 0.

Stickiness is one row per run id in `workflow_sticky`, and `StickyHistoryCache` is keyed by the same id. This phase does not copy either from the parent or from the previous run. The new run's history starts at `WORKFLOW_ADMITTED`, so its first task is a full history on the normal queue. A later task for that same run can be sticky. A task for a different run id is a cache miss against the previous run's entry, which is what keeps replay from feeding one run's events into another.

**Schema (`V11__child_and_continue_as_new.sql`)**

`workflow_instance.status` allows `CONTINUED_AS_NEW`. New columns: `parent_workflow_id`, `lineage_id` (not null, backfilled to `id`), `continued_from_workflow_id`, `continued_workflow_id`. `workflow_event` gains `parent_workflow_id`, `related_workflow_id`, and `workflow_type`.

**Test types**

`PARENT_CHILD`, `CHILD_ECHO`, `CONTINUE_RUN`, `SIGNAL_CONTINUE`, `TIMER_CONTINUE`, and `HOLD_CONTINUE` are registered only on the `test` profile, in the engine and the worker. `HOLD_CONTINUE` continues once, then the fresh run waits for a signal. They schedule no activities. `SIGNAL_CONTINUE` waits for a signal and then continues as new. `TIMER_CONTINUE` emits an unfired timer and continue-as-new in one decision so the engine's drop rule can be tested; `Workflow.sleep` itself parks until the timer fires, so ordinary workflow code does not emit both before the fire.

**Transactions**

| Transaction | Appends | Versions |
|---|---|---|
| Accept a start-child command | Parent: `WORKFLOW_TASK_COMPLETED`, `CHILD_WORKFLOW_STARTED`. Child: admit pair | Parent +1. Child stays 0 |
| Accept continue-as-new | Closing run: `WORKFLOW_TASK_COMPLETED`, `WORKFLOW_CONTINUED_AS_NEW`. Next run: admit pair | Closing run +1. Next run stays 0 |
| Child closes | Child close event. Parent: `CHILD_WORKFLOW_COMPLETED` or `CHILD_WORKFLOW_FAILED`, and a workflow task when the parent is idle and open | Each updated run +1 |

Nothing is published until that transaction commits.

**Timers, signals, and queries on this path**

Phase 17 and Phase 19 share the Phase 16 SDK and the Phase 15 sticky worker. One replay index treats `TIMER_STARTED`, `MARKER_RECORDED`, `CHILD_WORKFLOW_STARTED`, and `WORKFLOW_CONTINUED_AS_NEW` as command positions. A sticky task still carries only the new events; the worker prepends the cached prefix for that run id before `decide`, so a marker, a timer, a signal, or a child event in either part stays aligned. A new run does not reuse another run's cache entry.

Continue-as-new starts the new run with an empty history. An unfired timer on the closing run is deleted in that transaction and is not started again on the new run. A timer that becomes due after the close finds the run closed, or finds no row, and appends nothing. A signal already in the closing run's history stays there. It is not copied. A signal posted to the closed run id is `409` when the owner handles it, and `503` from a server that does not hold the shard. The workflow may put into `inputJson` only the state it wants the next run to see. A query against a parent that is parked on a running child replays up to that park, runs the query handler, and appends nothing.

### Phase 20 — Visibility (**implemented**)

Depends on Phase 13 and runs on the history Phases 15–19 already append. The list index is not `workflow_event` and not the `workflow_instance` / `workflow_step` projection. `GET /api/v1/workflows/{id}` still reads the projection and matches the last committed append. `GET /api/v1/workflows` reads the index and can lag.

The SDK keeps running on the Phase 15 sticky path. Visibility does not change that delivery. `WorkflowHistory.append` and `persist` enqueue the index task, so a child admit and a continue-as-new admit are indexed in the same transaction that writes the new run, without an extra `@Version` increment. `task_queue` is the Phase 15 queue already stored on the instance.

**Store (`V12__visibility.sql`)**

- `visibility_task`: one row per append transaction, inserted in `beforeCommit` of that transaction. It carries workflow id, the transaction's last `event_id`, type, status, start time (`created_at`), close time when the status is terminal (`COMPLETED`, `FAILED`, `COMPENSATED`, `CONTINUED_AS_NEW`, `CANCELED`, `TERMINATED`), `task_queue` copied from the instance, `parent_workflow_id` when the run is a child, and `shard_id` (column added in `V13`). No idempotency key and no input or output.
- `workflow_visibility`: one row per execution, including a child and each run of a continue-as-new chain. `VisibilityIndexer` upserts it, and only for shards this process holds.

**Indexer**

- Thread prefix `visibility-`, its own scheduler. Not the request thread, not `workflow-`, and not the recovery/timeout thread. It does not read or write the projection tables.
- A pass locks at most 100 due rows (`batch-size`, capped at 100) with `FOR UPDATE SKIP LOCKED`. There is no high-water mark. A task that commits after one inserted later is still selected on a later pass, because uncommitted rows are invisible and nothing advances past a gap. Phase 21 adds `shard_id` on `visibility_task` (`V13`) and each server locks only shards it holds, so two engines do not take the same task. The ownership rule is in the Phase 21 section.
- The upsert changes a row only when `event_id` is greater than `last_event_id`. An equal id is a redelivery and changes nothing. A smaller id does not move status or close time backwards. `start_time` is written on insert and kept. The task is deleted in the same transaction as the upsert. A crash retries the task. A second delivery does not insert a second visibility row.
- A failed apply is logged with `workflowId` and `eventId`. The task stays queued, `not_before` moves one second ahead, and the rest of the pass continues. The next pass retries. Workflow execution is unaffected.
- `workflow.visibility.enabled=false` stops the schedule only.

**Lag**

After an append commits, the list can omit the execution or show an older status until the indexer passes (default interval 1s, longer when the queue exceeds the batch). `GET` by id does not wait and does not change. The index does not change `workflow_instance.version` (still 11 / 3 / 11).

**List**

`GET /api/v1/workflows`. Filters: `type` (exact), `status` (exact), `startTimeFrom` (inclusive), `startTimeTo` (exclusive). `pageSize` is 1..100, default 100. `nextPageToken` is opaque; send it back unchanged. Order is start time descending, then workflow id descending. A bad filter or token is `400` with the generic body. An empty match is `200` and an empty page. The body has `workflowId`, `type`, `status`, `startTime`, `closeTime`, `taskQueue`, and `parentWorkflowId`. It has no input, output, steps, version, or idempotency key. A missing or unknown bearer token is `401` with body `Unauthorized`, the same rule as every other `/api/v1` route.

The index covers every status the projection can hold, including `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED`, each with a close time. A child row carries the parent id. A workflow that never schedules an activity (a timer or a signal wait) is listed too: its first workflow-task completion has already moved it to `RUNNING`, so the list does not leave it `PENDING` while it is running.

Custom search attributes are not in this phase.

### Phase 21 — Shard ownership (**implemented**, PR-24)

Depends on Phase 13, and on every append path Phases 15–19 and 23 added. This is the clone's horizontal scale. It replaces Phase 9 for that purpose. `docker-compose.yml` runs one engine replica. Running more is a deployment choice in [`docs/production.md`](production.md), using the lease this phase implements. Phase 22 does not set `replicas` above 1. Tests start two engine contexts against one Postgres and one Kafka.

**Shard map.** The shard count is `workflow.shard.count` (default 16) and is fixed for the life of the database. An HTTP start stores `Math.floorMod(workflowId.hashCode(), count)`. `UUID.hashCode` is the Java specification (stable across JVMs). `floorMod` is required because a negative hash must still land in `0 .. count-1`. The id is chosen until that shard is one this process holds. The number is written to `workflow_instance.shard_id` and never changes. Later appends fence that stored value. They do not recompute the hash.

**Linked runs.** A child and a continue-as-new run copy the parent's stored `shard_id`. They do not use `floorMod` of the new id, so the stored shard may disagree with the hash. One fence of that shard covers the parent event, the new run, both visibility tasks, and a later child-close notification, because both rows live on the same shard.

Temporal spreads a child onto the shard of the child's id with a transfer task: the parent's transaction writes "start child", the owner of the child's shard admits the child idempotently, and a child-close travels back the same way. That is the right design when one family is too hot for one shard. It was not used here. Phase 19 commits the parent event and the new run in one local Postgres transaction, so a crash cannot leave a child event without a run, or a run without the event. That transaction can fence one lease row. Locking a second shard's lease in the same transaction deadlocks with the opposite lock order, or it appends on a shard the caller does not own if it locks only one side. A transfer-task outbox is a second protocol (an outbox, an idempotent apply, and a reverse notification) and it gives up the single-commit crash rule the child tests already pin. More than one replica of an owner is the scale step Phase 22 documents and does not turn on in Compose. Cross-shard transfers were not used. The limit is that a hot parent pins every child and every continued run to its shard.

**Lease and fencing.** `shard_lease` has one row per shard: `owner_id`, `epoch`, and `leased_until`. `epoch` starts at 1 and increases when a server acquires, steals, or releases the shard. It is the fencing token (Temporal's `rangeId`), not JPA `@Version`. `leased_until` is an engine `Clock` instant, not PostgreSQL `now()`. Renewal runs on a daemon thread named `shard-lease-` (`workflow.shard.renew-interval-ms`, default 10 seconds, which must be shorter than `workflow.shard.lease-ms`, default 30 seconds). Renewal extends `leased_until` only when `owner_id` and `epoch` still match; it does not increment `epoch`. A failed renew drops that shard from the process immediately. A failed tick drops every shard. If ownership is uncertain, the process does not append.

Every append transaction calls `ShardOwnership.fence` before it dirties the instance. That locks the lease row for the rest of the transaction and requires the epoch this process acquired. A paused or partitioned previous owner, whose lease has been taken at a higher epoch, appends nothing: the transaction rolls back and `workflow_event` is unchanged. The same check rejects a process whose local deadline has passed.

**Who serves a shard.** `workflow.shard.prefer` is empty (every shard) or a list of ids and inclusive ranges such as `0-7`. A single server with an empty preference acquires every shard, which is the Compose and existing-test behavior. A server takes a preferred shard as soon as it is free. It takes a non-preferred shard when the row is not a live lease: the previous owner crashed and `leased_until` has passed, or a graceful shutdown cleared `owner_id`. A missing non-preferred row is left alone for one lease period so two servers starting together do not both grab every shard. `workflow.shard.owner-id` defaults to a random id per process.

**Routing.** Kafka stays the carrier and is not the source of truth.

- **Start.** The server generates ids until the shard is one it holds, then fences and appends `WORKFLOW_ADMITTED` and the first `WORKFLOW_TASK_SCHEDULED`. A server that holds nothing answers `503` for a new key. An idempotent `POST` of an existing key returns the snapshot from any server, including one that holds no shard, and does not append or submit. A second process that reuses a live `owner_id` does not adopt that epoch. It appends only after the lease expires and it takes the shard at `epoch + 1`.
- **GET.** Any server reads the projection. A read does not take a lease.
- **Signal.** `POST .../signals/{name}` appends only when this process holds the execution's stored shard. A non-owner appends nothing and returns 503, the same failure admission uses for a new key it cannot own. The request does not acquire the shard. An unknown id is 404. A closed execution the owner sees is 409, including `CONTINUED_AS_NEW`.
- **Cancel and terminate.** `POST .../cancel` and `POST .../terminate` use that same fence and the same 503 rule. The rules, including a parent's one-fence terminate, are in the Phase 23 section.
- **Heartbeat and activity retry.** Recording a heartbeat, applying a heartbeat timeout, and promoting a `WAITING` `activity_retry` row run only for the owner of the stored shard. A non-owner leaves the row.
- **Query.** `POST .../queries/{name}` reads history and appends nothing. It does not take a lease, so any server may run it. Query results use a per-owner group, `workflow-engine-query-results-<owner>`, so the server that is waiting receives the reply. Other servers ignore a request id they are not waiting on.
- **Timers, tokens, and sticky fallback.** `TimerPoller` fires only timers whose execution's stored shard this process owns or prefers. `fireTimer` fences that shard. A non-owner does not append `TIMER_FIRED` and does not delete the row. Workflow-task completion, a cache-miss redirect, sticky schedule-to-start fallback, and task-token minting run only inside a transaction that has fenced the stored shard. `TimeoutPoller` does not select an execution on a shard this process does not serve.
- **Results.** `ShardOwnerEnvironmentPostProcessor` reads `workflow.shard.owner-id` once (the default `${random.uuid}` would otherwise be a new value on every lookup) and sets the activity-result and workflow-task-result consumer groups from that same string: `workflow-engine-<owner>` and `workflow-engine-workflow-tasks-<owner>`, with `auto-offset-reset: earliest`. Every server therefore receives every activity result and workflow-task result. A server that does not hold the stored shard acknowledges the record and appends nothing. The holder appends, and only when the task token is live. A shared group would stick the partition on the non-owner; not acknowledging would stall that partition for every execution on it. Replaying an old result is safe: a completion that is no longer outstanding, or whose token is unknown, appends nothing. A result that arrives while no server holds the shard is recovered by the new owner's `RecoveryScanner`, which republishes the outstanding workflow task or the `RUNNING` activity. Phase 6 dedupe keeps the activity attempt from running twice after the worker has stored it.

**Failure.**

| Case | What happens |
|---|---|
| Renew fails, or the engine clock passes `leased_until` before renew | That shard is dropped locally. Appends stop until a successful renew or re-acquire. |
| Another server acquired a higher epoch | The old owner's append rolls back. Zero events. Its next renew sees the mismatch and drops the shard. |
| Process crash (`kill -9`, or `ShardOwnership.crash` in tests) | Rows stay owned until the `leased_until` already committed. An in-flight renew or acquire that sees the crash rolls back, so it does not push that deadline later or take a new shard. Peers take the rows after the clock passes that instant, increment `epoch`, and finish in-flight executions from history. |
| Graceful shutdown | Owner cleared and `epoch` incremented before the process exits. A peer takes the shard on its next pass without waiting out the lease. |
| Two servers both try to append one execution | The lease row lock plus the epoch check allow one transaction. `event_id` stays gap-free. |

`workflow_event.owner_id` records which server appended the event. It is not part of replay. Rows that existed before `V13` were backfilled to `shard_id` 0, so the owner of shard 0 may append them. Drop the local volume when upgrading (`docker compose down -v`). A linked run whose hash disagrees with its stored shard is appended by the owner of the stored shard. That disagreement is the parent-shard rule, not an upgraded row.

**Visibility.** Phase 20's list index follows this ownership rule. The append transaction calls `ShardOwnership.fence` before it dirties the instance. `WorkflowHistory` then enqueues one `visibility_task` for the state after the last event in that transaction. `VisibilityTaskWriter` inserts the row in `beforeCommit`, so a fence rejection rolls the task back with the history. The row stores `shard_id` (column added in `V13`; the table is `V12`). `VisibilityIndexer` selects due tasks only for shards this process currently holds (`FOR UPDATE SKIP LOCKED` inside that set). A server that does not hold the shard leaves the row for the owner, so two servers do not race to upsert one execution. When the lease moves, the new owner indexes a task that is still queued. The `event_id` upsert guard still ignores an older task. `GET /api/v1/workflows` reads the index from any server and does not take a lease. Indexing does not change `@Version`.

`@Version` counts are unchanged: the lease update is a different row, the visibility insert is a different row deferred to `beforeCommit`, and a fenced append does not dirty the instance an extra time. Happy path is still 11, `failAt=CREATE_ORDER` is still 3, and `failAt=PROCESS_PAYMENT` is still 11. This phase's migration is `V13`. Flyway's current version on this tree is `15` (`V14` revokes `workflow_runtime` on `flyway_schema_history`; Phase 23's `V15` is applied after it).

### Phase 22 — Production platform (**implemented**, PR-25)

Depends on Phase 21. Three items are in the code. Namespaces, history retention and archival, more than one Compose replica, CI, Kafka authentication, and observability past health and logs are specified in [`docs/production.md`](production.md) and are not built here. Real side effects still go through the Phase 6 activity completion row.

**Authentication.** `ApiKeyAuthFilter` requires `Authorization: Bearer` on `/api/v1` and every path under it. Tokens are `workflow.auth.api-keys` (`WORKFLOW_AUTH_API_KEYS`), a comma-separated secret with no default. An empty value aborts startup. Missing, malformed, and unknown tokens return `401` and `{"error":"Unauthorized"}`. The token is not logged and is not taken from the query string. Comparison is SHA-256 plus `MessageDigest.isEqual` over every configured token. `/actuator/health` stays open. `/scalar` and `/v3/api-docs` are outside the prefix. The visibility list `GET /api/v1/workflows`, `POST .../signals/{name}`, `POST .../queries/{name}`, `POST .../cancel`, and `POST .../terminate` are under that prefix and require the same token. Those routes were added by Phases 17 and 23. The filter was not edited for them. Phase 22 keys are full access. The denial writer can emit `{"error":"Forbidden"}` for a later authorization check; nothing returns 403 today.

**TLS.** Caddy publishes `127.0.0.1:8443`, terminates a certificate from `scripts/generate-dev-certs.sh` (gitignored, not a committed key), and reverse-proxies to `engine:8080` on the Compose network. The engine port is not published. The engine process still speaks HTTP. Tests call the engine directly and do not start the proxy.

**Database credentials.** The image bootstrap user is a superuser and is not an application user. Compose init creates `workflow_migrator` (Flyway) and `workflow_runtime` (the engine), and the same split on the worker database (`worker_migrator`, `worker_runtime`). The runtime role has DML only. `ALTER DEFAULT PRIVILEGES FOR ROLE` the migrator covers tables that role creates after the grant, including `task_attempt` and `workflow_sticky` (`V7`), `workflow_timer` (`V9`), `visibility_task` and `workflow_visibility` (`V12`), `shard_lease` (`V13`), and `activity_retry` (`V15`). The child and continue-as-new columns (`V11`) are on `workflow_instance`, which that role can already update. `V14` revokes the engine runtime role's privileges on `flyway_schema_history` when that role exists. Flyway's current version is 15. Demo passwords in Compose are local-only. A laptop volume from before this phase needs `docker compose down -v`. Tests other than the privilege tests still use the Testcontainers superuser.

**Replicas.** Compose still runs one engine. Phase 21 leases are how a second process appends and how it indexes visibility. `ShardOwnership.fence` is the check inside the append transaction. How to run N of them, with disjoint `workflow.shard.prefer` ranges, is [`docs/production.md`](production.md). Do not set Compose `replicas` above 1.

`@Version` counts are unchanged: happy path 11, `failAt=CREATE_ORDER` 3, `failAt=PROCESS_PAYMENT` 11.

### Phase 23 — Cancellation, termination, heartbeats, and activity retry policy (**implemented**, PR-26)

Depends on Phase 14, Phase 16, Phase 17, and the Phase 21 shard fence. ORDER's `@Version` counts stay 11 / 3 / 11 because `OrderWorkflowImpl` still schedules activities with no retry policy and no heartbeat timeout. Schema is Flyway `V15__cancel_heartbeat_retry.sql`. Heartbeats and intermediate retries are matching state. They are not history events.

The SDK keeps running on the Phase 15 sticky worker path. A cancel is visible in a sticky task the same way a signal is: the worker replays the cached prefix plus the new events, and the completion still echoes the task token. Heartbeats and retries use that same activity task token on both the sticky and the normal delivery path.

Phase 22's `ApiKeyAuthFilter` requires the bearer token on cancel, terminate, signal, and query. The match is the `/api/v1` prefix, so this phase did not add a second check. A missing token is 401 and appends nothing. The runtime role can change `task_attempt`, `workflow_sticky`, `workflow_timer`, the child and continue-as-new columns, and `activity_retry` because `ALTER DEFAULT PRIVILEGES` was granted for the migrator before Flyway ran. Flyway's current version is 15.

**Cancel**

`POST /api/v1/workflows/{id}/cancel` takes no body. The first request on an open execution appends `WORKFLOW_CANCEL_REQUESTED`, sets `workflow_instance.cancel_requested`, and schedules a workflow task when none is outstanding. That response is **202**. A second request while the execution is still open and the flag is already set appends nothing and is **200**. A closed execution the owner sees (`COMPLETED`, `FAILED`, `COMPENSATED`, `CONTINUED_AS_NEW`, `CANCELED`, `TERMINATED`) is **409**. An unknown id is **404**. A process that does not hold the stored shard is **503** and appends nothing. A run that already continued as new is closed; cancel that run id and the engine rejects it. The current run of the chain is a different id and is the one cancel addresses.

The SDK throws `CanceledFailure` at the next activity call, `Workflow.sleep`, `Workflow.await`, or a child wait whose result is not in history yet, when that event is before the next command. Commands already recorded before the event are replayed unchanged, including a child start. `Workflow.runDetached` is the cleanup scope: activity calls inside it do not throw. `OrderWorkflowImpl` catches `CanceledFailure`, compensates completed activities inside that scope, and rethrows. The SDK records `CANCEL_WORKFLOW`, which becomes `WORKFLOW_CANCELED` and instance status `CANCELED` (one L). A normal return while a cancel is still visible at the end of the function also records `CANCEL_WORKFLOW`. An in-flight activity is not aborted by the cancel request. Its heartbeat reply reports `cancelRequested: true`. When it finishes, the next decision observes the cancel. A child that is already running is abandoned: the parent closes, and the child history is unchanged. The same rule is Phase 19's parent close policy. This runs on the Phase 15 sticky path: a sticky task carries only the new events, the worker replays the cached prefix plus those events, and the completion still echoes the task token.

**Terminate**

`POST /api/v1/workflows/{id}/terminate` appends `WORKFLOW_TERMINATED` and sets status `TERMINATED` in that transaction. Workflow code does not run. The same transaction deletes outstanding task tokens, `activity_retry` rows (so a `WAITING` retry is not published), and `workflow_timer` rows, and the projection marks `RUNNING` steps `FAILED` with error `TERMINATED`. Success is **202**. Closed, including `CONTINUED_AS_NEW`, is **409** when the owner sees it. Unknown is **404**. A non-owner is **503** and appends nothing. The transaction fences the parent's stored shard once and does not write a child that inherited that shard. The current run of a continue-as-new chain is terminated only when the request names that run's id. Once `WORKFLOW_TERMINATED` is committed, a later activity result, workflow-task completion, timer fire, or signal appends nothing. The instance row lock is what makes terminate win the race. A running child is abandoned, the same parent close policy as cancel and continue-as-new. The child keeps its own timers and retries.

**Heartbeat**

An activity calls `ActivityHeartbeats.heartbeat(detailsJson)` on the worker thread. The worker publishes `ActivityHeartbeat` on `activity.heartbeats`, keyed by the activity task token, and waits up to `workflow.heartbeat.timeout-ms` (default 5000) for `activity.heartbeat.results`. The owner stores `last_heartbeat_at` and the details on `activity_retry` and moves `workflow_step.heartbeat_deadline_at`. A server that does not hold the shard stores nothing and does not reply. It does not append history and does not change `@Version`. Details are not logged. The reply's `cancelRequested` is true when `cancel_requested` is set or the execution is already closed.

A schedule command may set `heartbeatTimeoutMillis`. The deadline is the engine clock plus that timeout, from schedule time until the first heartbeat and from each heartbeat after that. There is no `ACTIVITY_STARTED` event, so time spent in Kafka counts. `TimeoutPoller` on the owner treats a due `heartbeat_deadline_at` as a failed attempt with error `HEARTBEAT_TIMEOUT`. A non-owner leaves the deadline. A null timeout means no heartbeat deadline. The last details are copied onto the next attempt's `ActivityContext.heartbeatDetails`.

**Retry**

`ScheduleActivityAttributes` carries an optional `RetryPolicy`: `initialIntervalMillis`, `backoffCoefficient` (at least 1), `maximumIntervalMillis`, `maximumAttempts`, and `nonRetryableErrorTypes`. Null means one attempt, which is ORDER. `maximumAttempts` of 0 means no cap. The policy is stored on `activity_retry` when `ACTIVITY_SCHEDULED` is appended. It is not part of the non-determinism comparison.

A retryable failure does not append history. The row becomes `WAITING`, the current token is consumed, and `next_attempt_at` is the engine clock plus the backoff. After attempt 1 the delay is the initial interval. After each later failure the delay is the previous delay times the coefficient, capped at the maximum. `TimeoutPoller` and the recovery `run` on the owner publish the next attempt when that instant is due, with a new token and the next attempt number. A restart of the owner publishes a row that is still waiting. A non-owner leaves it `WAITING`. The same row cannot be published twice: promotion sets the phase back to `IN_FLIGHT` in that transaction. `@Version` does not change, because nothing was appended.

The attempt cap and a listed error type stop the schedule. The error type is `ActivityResult.errorType`, or the error text when the type is null. The final outcome is one `ACTIVITY_COMPLETED`, `ACTIVITY_FAILED`, or `ACTIVITY_TIMED_OUT`, and that event's `attempt` is the attempt that produced it. `HEARTBEAT_TIMEOUT` and `TIMED_OUT` are retryable unless listed. Start-to-close still wins as `TIMED_OUT` when the heartbeat deadline is not the one that is due.

`workflow_step.attempt`, `deadline_at`, `next_attempt_at`, and `heartbeat_deadline_at` move with the retry without a history event. They are matching state until the final event. A `WAITING` row is not republished as the same attempt. An `IN_FLIGHT` row whose `next_attempt_at` is due is still republished at the same attempt and token, which is the Phase 5 rule. The workflow task that scheduled the activity, and the one that records the final outcome, use the Phase 15 sticky or normal queue and echo the workflow task token. The activity attempt itself echoes the activity task token. A heartbeat for an unknown or stale token is rejected and appends nothing.

**With Phases 18–20**

Cancel and terminate cooperate with the phases that were merged in. A version marker stays a command position and is replayed before a later cancel is observed. Parent close policy stays abandon, documented under Phase 19: the child sees no cancel and no terminate. `CONTINUED_AS_NEW` is closed. Visibility indexes `CANCELED` and `TERMINATED` with a close time. The first workflow-task completion still moves `PENDING` to `RUNNING` even when it schedules no activity, so a timer-only or signal-only run is not left `PENDING`. ORDER terminal versions stay 11 / 3 / 11. Flyway's current version is 15, the highest migration present (`V9` timers, `V11` child and continue-as-new, `V12` visibility, `V13` shard ownership, `V15` cancel, heartbeat, and retry). `V15` keeps `CONTINUED_AS_NEW` in the instance and visibility status checks and adds `CANCELED` and `TERMINATED` to all three.

**With Phase 21**

Cancel, terminate, heartbeat recording, a heartbeat timeout, and promotion of a `WAITING` `activity_retry` row run only on the server that holds the execution's stored shard. The HTTP request fences that shard before the closed check. A non-owner appends nothing and returns 503, the same rule as a signal, and does not acquire the shard. An unknown id is still 404. A closed execution the owner sees is 409.

Heartbeats use a per-owner consumer group, `workflow-engine-heartbeats-<owner>`, so every history server receives every heartbeat. A server that does not hold the shard stores nothing and does not publish a reply. The holder stores `last_heartbeat_at` and replies. `TimeoutPoller` applies a due `heartbeat_deadline_at` only for a shard this process serves, inside a transaction that fences first.

`TimeoutPoller` and `WorkflowExecutor.run` (the recovery path, including a restart) promote a due `WAITING` row only after that fence. A non-owner leaves the row `WAITING`. Promotion sets the phase back to `IN_FLIGHT` in that transaction, so the same row is not published twice.

Terminate of a parent whose children share its shard stays one fenced transaction. Children copy `shard_id` at admit, so the parent's fence is the only lease lock. The transaction does not write the child. Parent close policy stays abandon. The child keeps its own timers and retries.

The SDK still runs on the Phase 15 sticky path. A sticky task carries only the new events, including `WORKFLOW_CANCEL_REQUESTED` when that event is new, and the worker replays the cached prefix plus those events. The completion still echoes the task token. ORDER's `@Version` counts stay 11 / 3 / 11. Flyway's current version is 15 (`V13` shard ownership, then `V15`).

### Still not the clone

- Visual designer, BPMN, and a custom DSL. The clone is workflow-as-code.
- A Kubernetes operator.

---

## Alternatives Considered

### 1. Temporal-style event-sourced replay vs stored current-state

| | Replay (shipped, Phases 13–23) | Current-state machine (Phases 1–7) |
|---|---|---|
| Durability | History is truth; state is derived | Rows are truth |
| Workflow authoring | Code that must be deterministic | Explicit steps / later a document |
| Versioning | History + code patches | `definition_version` + migration policy |
| Implementation cost | SDK, history service, matching, determinism | Tables + executor |
| Query "where is it?" | Query handler over replayed state | `SELECT` |
| Fits Phase 1? | No | Yes |

**Choice for Phases 1–7:** current-state rows were the source of truth. **Choice since Phase 14:** history is the source of truth and the rows are a projection. Replay, matching, the Java SDK, timers, signals, queries, version markers, child workflows, visibility, shard ownership, cancellation, termination, heartbeats, and per-activity retry have shipped.

### 2. Choreography (no engine) vs orchestration

Choreography fails the product intent: no single place to ask "where is order 1001?", every new step rewires N consumers, retry policy is copy-pasted.

**Choice:** orchestration. Choreography between *workers and their own downstreams* is fine and invisible to the engine.

### 3. Use Temporal / Cadence / Conductor instead of building one

This repository is the production system. The aim is a production-ready Temporal clone, not a recommendation to adopt Temporal instead, and not a learning project. Phase 7 is the current-state core. History, deterministic replay, task matching, the Java workflow SDK, timers, signals, queries, version markers, child workflows, visibility, shard ownership, bearer authentication, TLS at the edge, separate database roles, cancellation, termination, heartbeats, and per-activity retry have shipped (Phases 13–23). Namespaces, retention, extra Compose replicas, Kafka SASL, and CI stay design-only.

### 4. One deployable vs many microservices on day 1

**Choice:** one engine deployable and one worker deployable. The worker was extracted in Phase 5. Many workers only in Phase 8 if the boundary is real, and Phase 8 is not planned.

### 5. REST vs gRPC vs Kafka for the worker protocol

**Choice:** in-process in Phase 1; Kafka transport in Phase 5; task queues, task tokens, and a workflow-task versus activity-task split in Phase 15, still carried by Kafka. Phase 12's gRPC-if-slow option is withdrawn.

### 6. JSON/YAML definitions vs Java

**Choice:** Java. Phase 16 is the workflow function (`OrderWorkflowImpl`). A JSON or YAML definition is not the authoring model. Revisit only if a second team must ship workflows without compiling.

### 7. Synchronous POST-to-terminal vs admit-then-run in the same JVM

This is the Phase 1 fork that actually affects correctness.

| | Sync POST runs all steps, then returns id | Admit, return `201`+id, run on `TaskExecutor` |
|---|---|---|
| Demo curl | One call, body is `COMPLETED` | Two calls: `POST` then poll `GET` |
| Crash during POST after some steps | Client has **no id**; key-less retry duplicates | the admit transaction already returned or is retryable by key; client has a handle |
| GET as SoT | Fiction until Phase 5 | True from day 1 |
| Tests | Ossify `201` + five `COMPLETED` | Poll `GET`; Phase 5 does not break POST tests |
| Still one JVM? | Yes | Yes |
| Kafka required? | No | No |
| Complexity | Slightly less threading | One `TaskExecutor` + poll in tests |

**Choice:** admit-then-run. Sync-to-terminal drops the only handle when the process dies during `POST`. Phase 1 has no `?wait=true`. That flag would make clients treat `POST` as the terminal response.

---

## Security & Privacy Considerations

### Phase 1 threat model

Phase 1 bound the engine to the laptop with no authentication and no TLS. Phase 22 is the deployment story: bearer tokens on `/api/v1/**`, TLS at Caddy, and separate database roles. There is still no multi-tenant isolation (namespaces are design-only in [`docs/production.md`](production.md)). The engine port is not published. Hosts use `https://127.0.0.1:8443`. Do not publish port 8080.

Threats that already exist locally:

- **Idempotency-key oracle:** guessing a key returns another client's snapshot, including `input_json`. Demo keys should be UUIDs or unguessable order ids if this API is ever networked.
- **Payload size:** unbounded `input` JSON is a memory/DoS footgun. Enforce **64 KB** with a servlet `Filter` (not multipart/Tomcat file settings): if `Content-Length` is present and `> 65536` → `413`; if absent, count bytes read and abort at 65536 + 1 with `413`.
- **PII in JSON:** order payloads may contain names and addresses. No full-payload logging at INFO. `workflowId` and `step` only in logs.
- **`failAt` kill switch:** client-supplied. Acceptable only because stubs are demo adapters. Phase 5 workers ignore it outside the test profile.
- **Actuator:** expose **`health` only** (`management.endpoints.web.exposure.include=health`). Do not enable `env`, `heapdump`, `beans`, or `configprops`.

### In place since Phase 22

- Authn on REST: bearer API keys from `WORKFLOW_AUTH_API_KEYS`. OIDC waits until there are users. See [`docs/production.md`](production.md).
- Separate DB credentials. The bootstrap superuser is not in `application.yml`. Flyway uses the migrator role; the process uses the runtime role.
- TLS at the edge (Caddy). The dev certificate is generated, not committed.
- Compose demo passwords and `local-demo-key` are local-only.

Still design-only, in [`docs/production.md`](production.md): namespaces, retention and archival, Kafka authentication, CI, and an audit record of which API key admitted a workflow. `workflow_event.owner_id` records which engine appended. It does not record the caller.

### Workers (**implemented**, one process)

Workers must treat Kafka payloads as untrusted input. Include workflow id in activity identity; do not accept client-supplied attempt numbers from outside the engine. Do not log a task token at INFO.

---

## Observability

### Phase 1 (minimal, required)

- Structured logs (JSON or key=value) on admit, each step transition, complete, fail.
- Fields: `workflowId`, `type`, `step`, `attempt`, `status`, `version`.
- Spring Boot Actuator `/actuator/health` only.
- No Prometheus, no Jaeger, no ELK, no Zipkin in compose.
- No CI pipeline required in Phase 1; `mvn test` locally is the gate.

### Planned (Phase 11, with earlier hooks if cheap)

| Signal | What | Alert idea (later) |
|---|---|---|
| `workflow.started` / `.completed` / `.failed` | counters | failure ratio |
| `workflow.step.duration` | timer | p99 by step name |
| `workflow.stuck.running` | gauge of `RUNNING`/`PENDING` older than N minutes | page in Phase 2+ |
| `workflow.version.conflict` | counter | unexpected in single-instance |
| Traces | one span per step, `workflowId` baggage | — |

Logging of stub `output_json` at DEBUG only.

---

## Rollout Plan

There is no production fleet yet. Rollout of the current core is the phase plan. Production readiness is the Temporal-clone destination, not Phase 7.

### Phase 1 "rollout"

1. Approve this document.
2. Implement PRs in [PR Plan](#pr-plan) order.
3. Merge only when the [acceptance criteria](#first-milestone-acceptance-criteria-phase-1) pass locally (`mvn test`, compose + curl).

Feature flags: none in Phase 1. One path.

### Rollback

Phase 1 has no migrator-down story beyond "drop the database" on a laptop. Flyway undo is not worth it until we have production data. **Planned:** every schema PR after Phase 1 is expand/contract if rows exist that matter.

### What must change before a second engine instance

- Activities must not run in the engine JVM (Phase 5, done).
- Activity idempotency for a redelivered attempt (Phase 6, done).
- Phase 9 row claiming is not planned.
- One shard owner appends each execution's history and indexes its visibility tasks (Phase 21, implemented). `ShardOwnership.fence` rejects a stale epoch. Tests run two engine contexts against one Postgres.
- `docker-compose.yml` has one engine service. Setting `replicas: 2` there is a deployment change described in [`docs/production.md`](production.md), not a switch this file turns on. Phase 22 does not raise `replicas`.

Two processes are supported when each appends only for shards it currently leases. Compose stays at one engine so the laptop path stays one process.


---

## First Milestone: Acceptance Criteria (Phase 1)

This was the Phase 1 gate. Later phases changed several rows. The live behavior is [Current contract](#current-contract). A new PR is not limited to this list.

### What Phase 1 required

1. Phase 1 `docker compose up -d` started PostgreSQL 16 only. Compose now also starts worker Postgres, Kafka, the engine, Caddy, and the worker.
2. The engine starts against that database. Flyway applies every migration through `V15` (there is no `V8` or `V10`). Actuator exposes **health** only. Still true.
3. `POST /api/v1/workflows` with `type=ORDER` and a required `idempotencyKey` returns `201`, `Location: /api/v1/workflows/{id}`, and the admit snapshot: `status=PENDING`, `version=0`, `currentStep=null`, five `PENDING` steps, `output=null`. Tests must not accept an already-advanced `201`. Still true. Since Phase 22 the call also sends a bearer token.
4. Poll `GET` until `COMPLETED`. Five steps `COMPLETED` in position order, `attempt = 1`, `definitionVersion = 1`, `currentStep = SEND_NOTIFICATION`, instance output equals the last step output. Phase 1 ended at `version = 10`. Since Phase 14 the happy path ends at **11**.
5. Unknown `type` or missing `idempotencyKey` is `400`. Unknown id is `404`. Body over 64 KB is `413`. Still true. A missing bearer token is `401`, and an anonymous oversized body is `401` because auth runs first.
6. A second `POST` with the same key returns `200` and the same id, does not create a second instance, and does not submit again. Still true.
7. Phase 1 `failAt=PROCESS_PAYMENT` ended `FAILED` at the payment step. Phase 7 compensates. The live result is `COMPENSATED` at version **11**, with compensation steps completed and the forward payment step `FAILED`. `failAt=CREATE_ORDER` is `FAILED` at version **3** (it was 2 through Phase 13). Unknown `failAt` still completes.
8. After `GET` has observed a terminal status, a restart returns that same snapshot. Phase 1 did no work on startup. `RecoveryScanner` now republishes outstanding work. It does not retry a terminal instance.
9. Durability still requires a second database connection to observe `RUNNING` while the activity is blocked. Phase 1's new context did not invoke again. Phase 2 re-invoked. Phase 14 republishes the same attempt. Phase 6 returns the stored result when the worker has already committed the attempt, so the stub counter does not increase. Inserting a `RUNNING` row by hand is not a substitute.
10. `@Version` matches the [transaction model](#transaction-model): happy path **11**, not the Phase 1–13 table's 10. Read-back timestamps come from the database.
11. Tests use JUnit and Testcontainers PostgreSQL. Kafka tests use Testcontainers Kafka since Phase 5. There is still no CI job in the repository.
12. The Phase 1 curl against `http://localhost:8080` is historical. The current commands are in the README (`https://localhost:8443` and a bearer token).

### Explicitly out of scope for Phase 1

Later phases built Kafka, the worker, recovery, timeouts, compensation, history, and the routes this list excluded. This list is the Phase 1 boundary, not a description of the tree.

- Kafka, Redis, Elasticsearch, schema registry
- Any `worker*` module or empty service
- Retry, backoff, timeout, scheduler, compensation, auto-resume
- Starting the executor on idempotent `200`
- Auth, TLS, list/search API, GET-by-key, cancel, signal, `?wait=`
- Branching, parallel, timer steps, visual designer
- Real payment/inventory/shipping logic or business tables
- gRPC, Kubernetes manifests, operators
- Throughput / latency SLOs
- `workflow_event` table
- Micrometer dashboards, tracing vendors
- Output chaining between steps

### Local run sketch (Phase 1, historical)

The block below is the Phase 1 shape. It is not the current run. Phase 22 does not publish the engine port. TLS ends at Caddy on `https://localhost:8443`, and `/api/v1` requires a bearer token. The current commands are in the README.

```text
docker compose up -d --build
# Historical Phase 1 shape. The current Compose file does not publish port 8080.

curl -sD - -X POST http://localhost:8080/api/v1/workflows \
  -H 'Content-Type: application/json' \
  -d '{"type":"ORDER","idempotencyKey":"order-1001","input":{"customerId":"cust-9","amountCents":4999}}'
# 201 + Location: /api/v1/workflows/<id>

curl -s http://localhost:8080/api/v1/workflows/<id>
# poll until status=COMPLETED
```

Phase 22 replaced the live run story. The engine port is not published. TLS ends at Caddy on `https://localhost:8443`, and `/api/v1` requires a bearer token. The current commands are in the README.

---

## Risks

| Risk | Severity | Mitigation |
|---|---|---|
| Adding history or replay inside a current-state phase, before that phase is specified | High | This document; history and replay get their own phase |
| One `@Transactional` around start+run silently ships | High | Units-of-work table; PR-03 second-connection test |
| Stubs accrete real commerce rules and engine-owned `orders` tables | High | Package name `activity.stub`; no business schema; review bar |
| Phase 2 auto-resume double-charges once stubs become real | High | Phase 2 tests prove double-invoke; Phase 6 is the fix; PR-09 is a hard dep of side-effect PRs |
| `@Version` plus manual increment | Medium | Forbidden; tests lock happy path `version==11`, `failAt=CREATE_ORDER` at 3, and `failAt=PROCESS_PAYMENT` at 11. The visibility insert does not add an increment. |
| Persist-then-publish in Phase 5 loses a Kafka message | Medium | `RUNNING` scanner republishes; outbox *replaces* the dashed path |
| Compose `replicas > 1` without disjoint shard preferences | High | Phase 21 leases fence appends. Compose stays one engine. N replicas are a deployment choice in `docs/production.md`. |
| Describing Phase 7 as the finished Temporal clone | High | Status table; product-destination list |
| `failAt` ships in production workers | Medium | Phase 5 profile rule |

---

## Open Questions

Phase 1 implementation forks are **decided** in [Key Decisions](#key-decisions) (commit-before-invoke, admit-then-run, required key, unique-violation → 200, null `stepInputJson`, `Activity*` in `engine-api`, `@Version` only, instance output = last step on `COMPLETED`). They are not dumped here.

If a Phase 1 PR wants to change those, that is a document revision, not a silent code change.

Deferred, **non-blocking** for Phase 1:

- Phase 5 shipped republish without an outbox. Move to an outbox only by replacing that publish path.
- Whether optional Phase 8 or Phase 9 is ever built. Neither is on the clone path.
- Phase 16 shipped one workflow type, ORDER, as a Java function. Probe types and `TIMER_SIGNAL` exist only on the `test` profile.
- Idempotency keys stay required. Phase 20 lists executions and does not add lookup-by-key.

---

## References

- Temporal architecture (history, matching, workers, determinism) — the product this repository is cloning. Current types are not yet wire-compatible with Temporal.
- Netflix Conductor — closer operational shape (server-owned state, workers poll).
- AWS Step Functions + ASL — managed current-state machines.
- Garcia-Molina & Salem, *Sagas* (1987) — compensation vs 2PC; Phase 7 prior art.
- Kleppmann, *Designing Data-Intensive Applications* — SoT, at-least-once, idempotency.
- Transactional outbox pattern — Phase 5/6 option.

No Temporal trademarked protocol names are used as our types. `WorkflowExecutor`, `WorkflowInstance`, and `Activity` are ours and imply no wire compatibility. Phase 1's `ActivityInvoker` is gone. The worker calls `WorkerActivityInvoker`.

---

## PR Plan

Incremental, independently reviewable, independently mergeable. **PR-01 through PR-04 were Phase 1.** Later PRs were not opened until that phase was accepted. PR-05 through PR-26 have landed, except Phase 4 (skipped), Phases 8 and 9 (not planned), and Phases 10 and 12 (withdrawn).

Do not open a PR that scaffolds an unused worker module or a designer. Kafka is already the task carrier. Do not add a second one, and do not make it the source of truth.

### PR-01 — Bootstrap parent, modules, Postgres, and a bootable engine

- **Title:** Bootstrap Maven parent, `engine-api`, `engine`, and Postgres Compose
- **Files/components:** root `pom.xml` (aggregator + Boot **BOM** import, not `spring-boot-starter-parent`); `engine-api/pom.xml` with **real types** `WorkflowStatus` and `StepStatus` (no empty `package-info`); `engine/pom.xml` + `spring-boot-maven-plugin`; `WorkflowEngineApplication`; `application.yml` (datasource, Flyway on, port 8080, actuator exposure `health` only); Actuator health; `docker-compose.yml` (Postgres 16 + healthcheck + volume); `.gitignore`; README with compose + `mvn -pl engine -am spring-boot:run`
- **Depends on:** none (this document approved)
- **Description:** Smallest bootable multi-module system. App starts, health is UP. No workflow tables yet. **Does not** create worker modules, Kafka, or extra services.

### PR-02 — Workflow schema and persistence

- **Title:** Persist workflow instances and steps
- **Files/components:** `V1__init.sql` as specified (including `position`, `definition_version`, NOT NULL `idempotency_key`, no redundant step instance index); JPA entities with `@Version` on the instance **only**; Spring Data repositories; Testcontainers test that inserts/loads an instance + five positioned steps and asserts unique key, unique position, and `@Version` starting at 0
- **Depends on:** PR-01
- **Description:** Schema and mapping only. No executor, no REST start. Proves Flyway + Testcontainers are the testing path.

### PR-03 — Definitions, invoker, stubs, executor, admission, durability

- **Title:** Execute a linear ORDER workflow in-process with commit-before-invoke
- **Files/components:** `WorkflowDefinition` / `StepDefinition` / `OrderWorkflowDefinition` / registry **in `engine` only** (not `engine-api`); `engine-api` `Activity`, `ActivityContext`, `ActivityResult`; `ActivityInvoker`, `InProcessActivityInvoker`, stubs with invocation counters and a test hook to **block** inside `execute`; `WorkflowExecutor` implementing the [transition table](#transition-table-the-implementable-contract) and [units of work](#units-of-work-phase-1); `StartWorkflowService` (admit transaction + unique-violation reload + submit-once); transaction policy (no class-level `@Transactional` on the executor run method); tests:
  - happy path: five `COMPLETED`, `version==10` in that PR (`11` since Phase 14), `ORDER BY position`
  - `failAt` on first and on payment; unknown `failAt` succeeds
  - **durability:** blocked stub ⇒ second connection sees committed `RUNNING` ⇒ new context does not increment invocation count
  - concurrent admit with same key: one instance, one executor submit
  - executor does not import stub classes
- **Depends on:** PR-02
- **Description:** The state machine and admission. Still no HTTP. This PR is the durability gate.

### PR-04 — REST start/get and Phase 1 acceptance

- **Title:** REST API to start and query ORDER workflows
- **Files/components:** `engine-api` request/snapshot DTOs (`StartWorkflowCommand` may already exist from PR-03; HTTP JSON records if separate); `com.workflowengine.web` (`WorkflowController`, `BodySizeFilter`, exception → `400`/`404`/`413`/`503`/`500` on the **request thread**); `GetWorkflowService`; `Location` on `201`; tests for HTTP codes and polling GET to terminal; **blocked-first-stub test:** `POST` returns `201` with the admit body (`PENDING`, `version=0`, `currentStep=null`, five `PENDING` steps) while the stub is still blocked; README curl path; copy this design document into `docs/`
- **Depends on:** PR-03
- **Description:** Closes Phase 1 HTTP surface. Domain idempotency and no-resume are already proven in PR-03; this PR maps them to status codes and pins admit-then-run at HTTP (request thread must not run the executor). After this PR the [acceptance criteria](#first-milestone-acceptance-criteria-phase-1) must all pass. Still no Kafka, no recovery scanner, no workers.

---

### PR-05 — Crash recovery and retry (**Phase 2**)

- **Title:** Resume PENDING admissions and RUNNING steps; do not retry FAILED
- **Files/components:** scanner in `engine`; possible `next_attempt_at` Flyway migration; retry policy types added **here**; tests proving a second invoke after simulated crash; tests proving `FAILED` is left alone
- **Depends on:** PR-04 (Phase 1 accepted)
- **Description:** Makes at-least-once operational for the leftovers named in Phase 1. Does not add Kafka or worker idempotency.

### PR-06 — Timeout poller (**Phase 3**, **implemented**)

- **Title:** Step timeouts via Postgres-backed poller
- **Files/components:** `StepDefinition.timeout`; `V3` `deadline_at`; `TimeoutPoller`; discard of a late completion; tests with a controllable clock
- **Depends on:** PR-05
- **Description:** Durable time, as Phase 3 shipped it: one process, not a timer step, instance `FAILED` with error `TIMED_OUT`. Phase 14 and Phase 23 replaced that close. The live rule is the [crash contract](#crash-contract): `ACTIVITY_TIMED_OUT` only when the retry policy is exhausted, and the instance status is left for the workflow.

### PR-07 — Invoker / Activity contract hardening (**Phase 4**, skip if redundant)

- **Title:** Freeze engine-api Activity as the worker contract
- **Files/components:** contract tests; package-level guards; notes for the Phase 5 executor rewrite
- **Depends on:** **PR-04** (Phase 1 accepted). Does **not** depend on PR-06.
- **Description:** No new runtime behavior unless Phase 1 leaked stub dependencies. May run in parallel with PR-05/PR-06.

### PR-08 — Kafka and a single worker process (**Phase 5**, **implemented**)

- **Title:** Dispatch activities over Kafka to one worker module
- **Files/components:** new `worker` module depending on `engine-api`; compose Kafka; executor rewrite (async complete); task/result topics; republish of stale `RUNNING`; Testcontainers Kafka; `failAt` ignored outside test profile
- **Depends on:** PR-05 (need a scanner to republish) and preferably PR-07 if it landed
- **Description:** First extra process. **One** worker JVM, all activity types. No five-service split.

### PR-09 — Activity idempotency (**Phase 6**, **implemented**)

- **Title:** Make at-least-once activity execution safe
- **Files/components:** worker-side idempotency store; engine correlation ids; redelivery tests
- **Depends on:** PR-08
- **Description:** Effectively-once side effects. **Hard dependency** of any later PR that runs activities with real side effects (compensation against money/stock, multi-instance engines that can double-dispatch, split workers talking to real systems).

### PR-10 — Compensation (**Phase 7**, **implemented**)

- **Title:** Linear saga compensation for ORDER
- **Files/components:** compensate step list; `COMPENSATING` / `COMPENSATED`; tests for payment failure after reserve
- **Depends on:** **PR-09** (hard)
- **Description:** Reverse linear walk. Not a general graph engine.

### PR-11 — Optional worker split (**Phase 8**, not on the clone path)

- **Title:** Split worker into service-owned processes (only if justified)
- **Files/components:** new modules/DBs; same Kafka protocol; engine unchanged
- **Depends on:** PR-10 and **PR-09** (hard, if those workers have side effects — they will)
- **Description:** Skip a split with no ownership boundary. Do not treat this as progress toward replay.

### PR-12 — Current-state multi-instance (**Phase 9**, optional)

- **Title:** Claim current-state rows with Postgres locks
- **Files/components:** `SKIP LOCKED` claim path; two-instance tests; scheduler safety
- **Depends on:** PR-08 and **PR-09** (hard)
- **Description:** Scale for the current-state engine only. The clone's scale is PR-24. Skip this PR when the next requested work is the history log.

### PR-13 — Withdrawn (**Phase 10**)

Signals, timer steps, and branching on current-state rows are not this PR. That work is PR-20, recorded as history events.

### PR-14 — Metrics, traces, optional UI (**Phase 11**, after history)

- **Title:** Observability for the history service
- **Files/components:** Micrometer bindings; tracing config; optional `console` module
- **Depends on:** PR-16
- **Description:** Do not introduce an observability vendor stack in Compose without a consumer. Do not start this before the history log exists.

### PR-15 — Withdrawn (**Phase 12**)

gRPC-if-Kafka-is-slow is not this PR. Task queues and task tokens are PR-18.

### PR-16 — History log (**Phase 13**, **implemented**)

- **Title:** Append-only execution history and a projection
- **Files/components:** history table; writer in the existing transition transactions; reader test; projection still served by `GET`
- **Depends on:** PR-10
- **Description:** First clone phase. The table has a reader in this PR. No workflow-code replay yet.

### PR-17 — Workflow tasks (**Phase 14**, **implemented**)

- **Status:** **implemented**
- **Title:** Replay history and accept commands
- **Files/components:** `engine-api` workflow-task, event, and command records; `V6__workflow_tasks.sql`; `WorkflowProjection`; `CommandMatcher`; `WorkflowExecutor`; `WorkflowTaskResultListener`; worker `OrderWorkflowDecider` and `WorkflowTaskListener`
- **Depends on:** PR-16
- **Description:** The worker decides. The server appends only a command that matches or extends history. See [Phase 14](#phase-14--workflow-tasks-implemented).

### PR-18 — Matching (**Phase 15**, **implemented**)

- **Status:** **implemented**
- **Title:** Workflow-task and activity-task queues
- **Files/components:** `V7__task_queues.sql`; `TaskAttempts`; queue-scoped Kafka topics; task tokens on `WorkflowTask`, `ActivityTask`, and completions; worker `StickyHistoryCache`
- **Depends on:** PR-17
- **Description:** The queue, the token, and the workflow-task versus activity-task split. Kafka stays the carrier. See [Phase 15](#phase-15--matching-implemented).

### PR-19 — Java workflow SDK (**Phase 16**, **implemented**)

- **Status:** **implemented**
- **Title:** Deterministic ORDER workflow function
- **Files/components:** `workflow-sdk` (replay runtime, activity stubs, `WorkflowReplayer`); worker `OrderWorkflowImpl`; `OrderWorkflowDecider` as the adapter
- **Depends on:** PR-17 and PR-18
- **Description:** One language. The ORDER saga and its compensation are one workflow function. Replay of a recorded history fails on non-determinism. On the Phase 15 path the listener expands a sticky partial history and the SDK replays that full list; the completion echoes the task token. See [Phase 16](#phase-16--java-workflow-sdk-implemented-pr-19).

### PR-20 — Timers, signals, queries (**Phase 17**, **implemented**)

- **Status:** **implemented**
- **Title:** History events for time, signals, and queries
- **Files/components:** `workflow_timer` and `TimerPoller`; `POST` signal; query on `workflow.queries.<queue>` that appends nothing; SDK `Workflow.sleep` and `Workflow.await`
- **Depends on:** PR-17 and PR-19
- **Description:** The Phase 3 poller stays the activity and workflow-task deadline. It is not the timer. A timer row survives restart and fires once. A signal during an outstanding workflow task is delivered on the follow-up task. A query replays history and appends nothing. See [Phase 17](#phase-17--timers-signals-and-queries-implemented-pr-20).

### PR-21 — Versioning (**Phase 18**, **implemented**)

- **Title:** Replay older executions after the workflow function changes
- **Files/components:** `Workflow.getVersion`; `MARKER_RECORDED` on the existing `workflow_event` columns; `CommandMatcher`
- **Depends on:** PR-19
- **Description:** A version marker is a command appended with the workflow-task completion. Replaying history from before the marker emits no command and returns `DEFAULT_VERSION`. See [Phase 18](#phase-18--versioning-implemented-pr-21).

### PR-22 — Child workflows and continue-as-new (**Phase 19**, **implemented**)

- **Status:** **implemented**
- **Title:** Linked executions and a fresh history
- **Files/components:** `START_CHILD_WORKFLOW` and `CONTINUE_AS_NEW`; `V11__child_and_continue_as_new.sql`; `LinkedExecutions`; SDK `Workflow.executeChild` and `Workflow.continueAsNew`; test-profile probe workflows
- **Depends on:** PR-17 and PR-19
- **Description:** A child is a new run linked from the parent's history in one local transaction. Continue-as-new closes the run as `CONTINUED_AS_NEW` and starts a new run with the passed input. `GET` returns the run you asked for. See [Phase 19](#phase-19--child-workflows-and-continue-as-new-implemented-pr-22).

### PR-23 — Visibility (**Phase 20**, **implemented**)

- **Status:** **implemented**
- **Title:** List and search fed from history
- **Files/components:** `V12__visibility.sql`; `VisibilityTaskWriter` (one task per append transaction, inserted in `beforeCommit`); `VisibilityIndexer` (`visibility-` thread, conditional upsert, no high-water mark); `VisibilityQuery`; `GET /api/v1/workflows`
- **Depends on:** PR-16
- **Description:** The index is not the history and not the `GET` projection. The list can lag. `@Version` is unchanged. See [Phase 20](#phase-20--visibility-implemented).

### PR-24 — Shard ownership (**Phase 21**, **implemented**)

- **Status:** **implemented**
- **Title:** One history owner per shard
- **Files/components:** `shard_lease` and `visibility_task.shard_id` (`V13`); `ShardOwnership` fence and `shard-lease-` renewal; per-owner Kafka groups; visibility tasks written after the fence and indexed only by the shard owner; two-server test
- **Depends on:** PR-16 and PR-23
- **Description:** One server appends each execution. A higher epoch fences the previous owner, and the visibility task rolls back with that history. The indexer drains only shards this process holds. Compose stays one engine replica. Running more is this lease, described in `docs/production.md`. See [Phase 21](#phase-21--shard-ownership-implemented-pr-24).

### PR-25 — Production platform (**Phase 22**, **implemented**)

- **Title:** Auth, TLS at the edge, and least-privilege database roles
- **Files/components:** `ApiKeyAuthFilter` on `/api/v1/**`; Caddy on `127.0.0.1:8443`; migrator and runtime roles; `V14` revoke on `flyway_schema_history`; [`docs/production.md`](production.md) for namespaces, retention, replicas, CI
- **Depends on:** PR-24
- **Description:** Bearer tokens, TLS terminated in front of the engine, Flyway as owner and the process as DML-only. Namespaces, retention, archival, a second Compose replica, and CI are design-only. Real side effects still go through the Phase 6 activity completion row. See [Phase 22](#phase-22--production-platform-implemented-pr-25).

### PR-26 — Cancellation, termination, and heartbeats (**Phase 23**, **implemented**)

- **Status:** **implemented**
- **Title:** Cancel, terminate, heartbeat, and per-activity retry
- **Files/components:** `POST /cancel` and `POST /terminate`; `CANCELED` and `TERMINATED`; `V15__cancel_heartbeat_retry.sql`; `activity_retry`; heartbeat topics; `RetryPolicy` on `SCHEDULE_ACTIVITY`; SDK `CanceledFailure`
- **Depends on:** PR-19 and PR-20
- **Description:** Cooperative cancel, immediate terminate, heartbeats that are not history, and a durable per-activity retry that records only the final outcome. See [Phase 23](#phase-23--cancellation-termination-heartbeats-and-activity-retry-policy-implemented-pr-26).

---

*Phases 1–3, 5–7, and 13–23 are implemented. Namespaces, retention, extra Compose replicas, Kafka SASL, and CI stay design-only in `docs/production.md`.*

