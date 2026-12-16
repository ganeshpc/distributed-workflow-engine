# Transport and API

Two transports move work, and neither one is the source of truth. HTTP admits, reads, signals, queries, cancels, and terminates. Kafka carries tasks and results between the engine and the worker. PostgreSQL holds the history, the projection, and the matching rows. A redelivered Kafka record is applied only when those rows still name the same attempt. A lost task is rebuilt from those rows and published again. There is no outbox and no Kafka transaction.

The records on the wire live in `engine-api`. Jackson uses the record component names. No `@JsonProperty` renames them. Trusted packages on both sides are `com.workflowengine.api.activity` and `com.workflowengine.api.workflow`.

How a record becomes history is [04-history-and-commands.md](04-history-and-commands.md). The sequence of each call is [05-flows.md](05-flows.md). Shard ownership, which decides who may append, is [07-failure-and-recovery.md](07-failure-and-recovery.md) as well as the last sections here.

## Why Kafka is only the carrier

`KafkaTaskPublisher` (`engine/src/main/java/com/workflowengine/runtime/KafkaTaskPublisher.java`) publishes after the scheduling transaction commits. A failed publish is logged. The matching row stays outstanding, and `RecoveryScanner` republishes it. Records for tasks and queries are keyed by workflow id, so one execution's tasks stay in one partition. Heartbeats and heartbeat replies are keyed by the activity task token, not the workflow id.

Both `application.yml` files set `spring.kafka.producer.acks: all`. Neither sets `retries` or `enable.idempotence`. Each send waits up to 10 seconds on `Future.get` (`KafkaTaskPublisher.send`). A send that fails throws `IllegalStateException`.

Consumers use `StringDeserializer` for the key and `ErrorHandlingDeserializer` around `JacksonJsonDeserializer` for the value. `auto-offset-reset` is `earliest`. No listener sets `concurrency` or an ack mode. The engine's `KafkaRecordErrorConfig` and the worker's copy each install a `DefaultErrorHandler` that logs `discard record topic={} offset={}` and does not call `setBackOff`. A value that is not the expected record is not retried. Any other listener failure uses the container's default backoff, then that handler logs and the offset is committed. Database failures are thrown out of the listener so the container can retry them first. They are not retried forever. A result that is eventually discarded is repaired by republishing the still-`RUNNING` activity (same attempt, same token). The worker's idempotency store returns the stored completion instead of running the activity again.

Each history server has its own consumer group, so every server receives every result, heartbeat, and query reply. `WorkflowExecutor` appends only when this process holds the execution's shard. Group assignment is not the ownership rule. A non-owner acknowledges the record and writes nothing.

## Topics

Queue topics are `prefix + queue` from `TaskQueueNames.topic`. The name must match `[A-Za-z0-9][A-Za-z0-9._-]{0,127}` (`MAX_LENGTH` 128). Default prefixes are `activity.tasks.`, `workflow.tasks.`, and `workflow.queries.`.

| Topic | Key | Value | Producer | Consumer | Group |
| --- | --- | --- | --- | --- | --- |
| `activity.tasks.<queue>` | workflow id | `ActivityTask` | `KafkaTaskPublisher.publishActivityTask` | `TaskListener.onTask` | `workflow.worker.consumer-group`, default `workflow-worker-tasks` |
| `workflow.tasks.<queue>` | workflow id | `WorkflowTask` | `KafkaTaskPublisher.publishWorkflowTask` | `WorkflowTaskListener.onWorkflowTask` | `workflow.worker.workflow-task-consumer-group`, default `workflow-worker-workflow-tasks` |
| `workflow.queries.<queue>` | workflow id | `QueryTask` | `KafkaTaskPublisher.publishQuery` | `QueryTaskListener.onQuery` | `workflow.worker.query-consumer-group`, default `workflow-worker-queries` |
| `activity.results` | workflow id | `ActivityCompletion` | `TaskListener` | `ActivityResultListener.onResult` | `spring.kafka.consumer.group-id`, forced to `workflow-engine-<ownerId>` |
| `workflow.task.results` | workflow id | `WorkflowTaskCompletion` | `WorkflowTaskListener` | `WorkflowTaskResultListener.onResult` | `workflow-engine-workflow-tasks-<ownerId>` |
| `workflow.query.results` | workflow id | `QueryCompletion` | `QueryTaskListener` | `QueryResultListener.onResult` | `workflow.dispatch.query-results-group` |
| `activity.heartbeats` | activity task token | `ActivityHeartbeat` | `ActivityHeartbeatClient` | `HeartbeatListener.onHeartbeat` | `workflow-engine-heartbeats-<ownerId>` |
| `activity.heartbeat.results` | activity task token | `ActivityHeartbeatResponse` | `KafkaTaskPublisher.publishHeartbeatResponse` | `HeartbeatResponseListener.onResponse` | `workflow.worker.heartbeat-results-group`, default `workflow-worker-heartbeats` |

```mermaid
flowchart LR
    KafkaTaskPublisher -->|WorkflowTask| wt[workflow.tasks.queue]
    KafkaTaskPublisher -->|ActivityTask| at[activity.tasks.queue]
    KafkaTaskPublisher -->|QueryTask| qt[workflow.queries.queue]
    KafkaTaskPublisher -->|ActivityHeartbeatResponse| hbr[activity.heartbeat.results]
    TaskListener -->|ActivityCompletion| ar[activity.results]
    WorkflowTaskListener -->|WorkflowTaskCompletion| wtr[workflow.task.results]
    QueryTaskListener -->|QueryCompletion| qr[workflow.query.results]
    ActivityHeartbeatClient -->|ActivityHeartbeat| hb[activity.heartbeats]
    wt -->|workflow-worker-workflow-tasks| WorkflowTaskListener
    at -->|workflow-worker-tasks| TaskListener
    qt -->|workflow-worker-queries| QueryTaskListener
    ar -->|workflow-engine- plus owner id| ActivityResultListener
    wtr -->|workflow-engine-workflow-tasks- plus owner id| WorkflowTaskResultListener
    qr -->|workflow-engine-query-results- plus owner id| QueryResultListener
    hb -->|workflow-engine-heartbeats- plus owner id| HeartbeatListener
    hbr -->|workflow-worker-heartbeats| HeartbeatResponseListener
```

The node after each topic is the consumer. The edge label is the consumer group that process uses. `ownerId` is the frozen `workflow.shard.owner-id`. Queue topics are `prefix` plus the queue name. Heartbeat records are keyed by the activity task token. Every other record is keyed by the workflow id.

Property keys and the defaults in `engine/src/main/resources/application.yml`:

| Key | Default |
| --- | --- |
| `workflow.dispatch.activity-task-topic-prefix` | `activity.tasks.` |
| `workflow.dispatch.workflow-task-topic-prefix` | `workflow.tasks.` |
| `workflow.dispatch.query-topic-prefix` | `workflow.queries.` |
| `workflow.dispatch.results-topic` | `activity.results` |
| `workflow.dispatch.workflow-task-results-topic` | `workflow.task.results` |
| `workflow.dispatch.query-results-topic` | `workflow.query.results` |
| `workflow.dispatch.heartbeat-topic` | `activity.heartbeats` |
| `workflow.dispatch.heartbeat-results-topic` | `activity.heartbeat.results` |

`ShardOwnerEnvironmentPostProcessor` freezes `workflow.shard.owner-id` (the YAML value is `${random.uuid}`, which Spring would otherwise re-resolve) and overwrites three group ids from that one string:

- `spring.kafka.consumer.group-id` = `workflow-engine-<ownerId>`
- `workflow.dispatch.workflow-task-results-group` = `workflow-engine-workflow-tasks-<ownerId>`
- `workflow.dispatch.heartbeat-group` = `workflow-engine-heartbeats-<ownerId>`

It does not overwrite `workflow.dispatch.query-results-group`. The YAML sets that to `workflow-engine-query-results-${workflow.shard.owner-id}`, so with this file it also contains the owner id. The `@KafkaListener` default on `QueryResultListener`, used only when the property is absent, is `workflow-engine-query-results` with no owner suffix.

`ActivityResultListener` sets no `groupId`, so it uses `spring.kafka.consumer.group-id`.

## How queues become topics

`TaskQueueNames` (`engine-api/.../matching/TaskQueueNames.java`):

| Constant | Value | Used by |
| --- | --- | --- |
| `ORDER_WORKFLOWS` | `order-workflows` | `ORDER` workflow tasks and queries |
| `ORDER_ACTIVITIES` | `order-activities` | `ORDER` activities |
| `TIMER_SIGNAL_WORKFLOWS` | `timer-signal-workflows` | `TIMER_SIGNAL`, admitted only on the `test` profile |
| `TIMER_SIGNAL_ACTIVITIES` | `timer-signal-activities` | named by `TIMER_SIGNAL`; that function schedules no activities |

With the default prefixes the topics are `workflow.tasks.order-workflows`, `workflow.queries.order-workflows`, and `activity.tasks.order-activities`.

The worker's `workflow.worker.workflow-task-queues` (default `order-workflows`) and `activity-task-queues` (default `order-activities`) are comma-separated lists. `WorkerTaskQueues` subscribes to `prefix + name` for each. `consume-sticky` defaults to true, so the workflow-task subscription also includes `workflow.tasks.<sticky-queue>`. The default sticky queue is `sticky-worker-1`, topic `workflow.tasks.sticky-worker-1`. Query topics are the workflow queues only. A query carries full history, so it does not need the worker that cached a prefix.

`workflow.worker.sticky-cache-size` defaults to 1000. `workflow.matching.sticky-schedule-to-start-ms` defaults to 5000. After a completion names `stickyQueue`, the next workflow task for that execution is routed `STICKY` on `task_attempt` and published to that queue with `partialHistory` true. If the worker does not complete it before the schedule-to-start deadline, or it answers `cacheMiss`, the same attempt is published to `normal_queue` with the full history. No history event is appended for the redirect. Activity attempts stay `TaskRouting.NORMAL`.

The `test` profile adds `timer-signal-workflows` and `timer-signal-activities` (`worker/src/main/resources/application-test.yml`). Lifecycle probes in tests also use queue names `lifecycle-workflows` and `lifecycle-activities`. Those names are not in the main YAML.

## What redelivery and loss do

| Record | On redelivery | On loss |
| --- | --- | --- |
| Activity task | `ActivityIdempotencyStore` keys `(workflowId, stepName, attempt)`. A hit republishes the stored `ActivityCompletion` and does not call the activity. A crash before that commit can run the activity twice. | `RecoveryScanner` submits when `activityRepublishDue` is true. `run` republishes that `RUNNING` attempt, same token, unless the `activity_retry` row is `WAITING`. Spacing is `activityRepublishedAt`, at most once per `workflow.dispatch.republish-after-ms` (default 30000) for that step and attempt. |
| Workflow task | The worker decides again. The engine drops a completion whose token is unknown, stale, or reused, or that is not the outstanding `(scheduledEventId, attempt)`. | After a restart `publishedWorkflowTasks` is empty, so `workflowTaskPublished` is false. The recovery pass republishes an outstanding workflow task whose `workflow_task_dispatch_at` is null or not after the engine clock. A task still inside retry backoff waits. |
| `cacheMiss` | Not a second decision. `TaskAttempts.forceNormal` redirects the same attempt. | The normal-queue publish is the repair. |
| Activity result | Applied when the token names that `RUNNING` attempt. If an `activity_retry` row exists it must be `IN_FLIGHT` at that attempt. A null row does not block the append. A wrong phase or a step that is not `RUNNING` consumes the token and appends nothing. An unknown token appends nothing. | The activity stays `RUNNING` until a republished task produces the result again, or until the deadline fires. |
| Query reply | `QueryDispatcher.complete` ignores an unknown or already removed `requestId`. | The HTTP call waits `workflow.query.timeout-ms` (default 3000) and returns 504. Nothing was appended. A restart drops in-memory waiters. |
| Heartbeat | A non-owner does not reply. A duplicate reply is ignored by `ActivityHeartbeatClient`. | A missed reply does not fail the activity. The heartbeat deadline still runs on the engine clock. |

`RecoveryScanner` selects open executions (`PENDING`, `RUNNING`, `COMPENSATING`) on a shard this process holds. It does not select terminal runs. The interval is `workflow.recovery.interval-ms` (default 2000). A due activity deadline is not appended here. `TimeoutPoller` (`workflow.timeout.interval-ms`, default 2000) records it.

## HTTP surface

`WorkflowController` is mapped at `/api/v1/workflows`. The engine listens on port 8080 (`server.port`). Compose does not publish that port to the host. Hosts use the Caddy edge at `https://localhost:8443`, which reverse-proxies to `engine:8080`.

JSON bodies from the controller use these records in `engine/.../web/`. `input` and `output` on the snapshot are JSON trees, not escaped strings. Error bodies are `ErrorResponse`, one field `error`, with a fixed phrase. SQL and stack traces stay in the logs. `RestExceptionHandler` maps the request thread only.

| Phrase | Status | When |
| --- | --- | --- |
| `Bad Request` | 400 | `InvalidStartWorkflowException`, `InvalidWorkflowListException`, `BadWorkflowRequestException`, unreadable JSON, or a path or query type mismatch (`MethodArgumentTypeMismatchException`). |
| `Unauthorized` | 401 | `ApiKeyAuthFilter`. Also sets `WWW-Authenticate: Bearer`. |
| `Not Found` | 404 | `WorkflowNotFoundException` or `NoResourceFoundException`. |
| `Conflict` | 409 | `WorkflowClosedException`. The owner sees a closed execution. |
| `Payload Too Large` | 413 | Body over 64 KiB, including when the too-large exception is nested under a parse error. |
| `Service Unavailable` | 503 | `ShardNotOwnedException`, `QueryUnavailableException`, or the database is unreachable on the request thread (`DataAccessResourceFailureException`, `CannotGetJdbcConnectionException`, `CannotCreateTransactionException`). |
| `Gateway Timeout` | 504 | `QueryTimeoutException`. |
| `Internal Server Error` | 500 | Any other request-thread exception, including `IllegalStateException("query failed")` when a query handler fails. |

`ApiKeyAuthFilter.writeDenial` can also write `{"error":"Forbidden"}` with status 403. No request path in `src/main` calls it. The filter's own rejections are 401. A request that passes the filter is not turned into 403. Keys are full access.

### `POST /api/v1/workflows`

Body `StartWorkflowRequest`: `type` (string), `idempotencyKey` (string, 1..128), `input` (JSON object). `WorkflowController.toCommand` rejects a null body and a non-object `input` with `InvalidStartWorkflowException`. `StartWorkflowService.validate` rejects a blank type, an unknown type, a key that is null, blank, or longer than 128, and a blank `inputJson`.

`AdmissionResult.created` true: **201**, header `Location: /api/v1/workflows/{id}`, body `WorkflowResponse`. The snapshot is `PENDING`, `version` 0. The call does not wait for a worker.

`created` false: **200** and the current snapshot of the existing key. An idempotent retry does not start a second run and does not need to own a shard. A new key when this process holds no shard is **503**.

Also 400, 401, 413, 503 as in the table above. The OpenAPI annotation on this method lists 201, 200, 400, 401, 413, and 503.

### `GET /api/v1/workflows`

Visibility index, not the projection. Query parameters:

| Name | Rule |
| --- | --- |
| `type` | Exact workflow type, or omitted. Blank or longer than 64 is 400. |
| `status` | Exact `WorkflowStatus`, or omitted. An unknown token is a type mismatch (400). |
| `startTimeFrom` | Inclusive `Instant`, or omitted. |
| `startTimeTo` | Exclusive `Instant`, or omitted. 400 when it is before `startTimeFrom`. |
| `pageSize` | 1..100. Omitted means 100 (`VisibilityQuery.DEFAULT_PAGE_SIZE` and `MAX_PAGE_SIZE`). |
| `nextPageToken` | Opaque cursor, or omitted. Blank is 400. A token that does not decode is 400. |

**200** `WorkflowListResponse`: `workflows` (`WorkflowListItem`) and `nextPageToken`. Each item is `workflowId`, `type`, `status`, `startTime`, `closeTime`, `taskQueue`, `parentWorkflowId`. No input, output, idempotency key, steps, or version. The page can lag `GET` by id. Order is newest `start_time` first, then workflow id descending. An empty match is an empty page, not an error.

Also 400 and 401. This route has no body, so the 64 KB cap does not apply (the cap is POST, PUT, and PATCH under `/api/`).

### `GET /api/v1/workflows/{id}`

**200** `WorkflowResponse` for the run with that id, including a leftover (`PENDING` never started, `RUNNING` mid-step, a terminal status). It does not follow `continuedWorkflowId`. Steps are ordered by position.

`WorkflowResponse` fields: `id`, `type`, `definitionVersion`, `status`, `currentStep`, `idempotencyKey`, `version`, `input`, `output`, `error`, `createdAt`, `updatedAt`, `steps`, `parentWorkflowId`, `lineageId`, `continuedFromWorkflowId`, `continuedWorkflowId`.

`StepResponse`: `name`, `position`, `status`, `attempt`, `output`, `error`, `startedAt`, `completedAt`.

Unknown id is 404. A bad UUID in the path is 400. Also 401. No shard check: any engine process that can read PostgreSQL can serve this.

### `POST /api/v1/workflows/{id}/signals/{name}`

Body is a required JSON value (`JsonNode`). The controller writes it back to text and does not log it. `SignalWorkflowService` rejects a name that is null, blank, or longer than 128, and a null or blank payload, with 400.

**202** with an empty body after `WORKFLOW_SIGNALED` commits. The call does not wait for the workflow to observe the signal. If a workflow task is already outstanding, the signal is still appended and no second task is scheduled. The outstanding task's completion schedules the follow-up. See [05-flows.md](05-flows.md).

404 unknown id (the id is resolved before the shard fence). 409 when this process holds the shard and the execution is closed, including `CONTINUED_AS_NEW`. 503 when the id exists and this process does not hold the shard. Nothing is appended and the shard is not acquired. Also 401 and 413.

### `POST /api/v1/workflows/{id}/cancel`

No body. `CancelWorkflowService.cancel` returns true when `WORKFLOW_CANCEL_REQUESTED` was appended.

**202** empty body when the request was appended. **200** empty body when a cancel is already pending (`cancel_requested` is already true). Nothing is appended on the duplicate.

404, 409, and 503 follow the same ownership order as signal: unknown id, then fence, then the closed check. Also 401.

### `POST /api/v1/workflows/{id}/terminate`

No body. **202** after `WORKFLOW_TERMINATED` commits. Workflow code does not run. 404, 409, and 503 as for cancel. Also 401. A running child is not terminated.

### `POST /api/v1/workflows/{id}/queries/{name}`

Body is optional JSON. Omitted or JSON null becomes a null payload. The name must be 1..128 characters or the call is 400.

**200** `QueryResponse`, one field `result` (the handler's string, or null). The call appends nothing and does not take a shard lease. Any engine process may publish the query. It waits on `QueryDispatcher` for `workflow.query.timeout-ms` (default 3000, values below 1 treated as 1).

404 when the id is unknown, or when the worker's failure starts with `UNKNOWN_QUERY` (the default `WorkflowDecider.answerQuery` throws `IllegalArgumentException("UNKNOWN_QUERY:" + queryName)`). 504 when no reply arrives. 503 when publish fails or the wait is interrupted. 500 when the worker reports some other failure (`IllegalStateException("query failed")`). Also 401 and 413.

## Authentication

`workflow.auth.api-keys` is `${WORKFLOW_AUTH_API_KEYS:}`, a comma-separated list. There is no default token in the packaged application. Blank segments are dropped. A value that is only commas is empty. `ApiKeyAuthFilter` hashes each token with SHA-256 (UTF-8) at startup and refuses to start when the list is empty, so the process does not serve an open API. The raw tokens are not kept on the filter.

Every path equal to `/api/v1` or starting with `/api/v1/` requires `Authorization: Bearer <token>`. The comparison is `MessageDigest.isEqual` against every configured digest, so it does not stop at the first match. The header is never logged. A missing header, a header that is not `Bearer`, an empty token, a token that contains a space, and an unknown token all produce the same 401 body. The reason in the log is `missing`, `malformed`, or `rejected`.

`/actuator/health`, `/scalar`, and `/v3/api-docs` are outside the prefix and are not authenticated.

Compose sets `WORKFLOW_AUTH_API_KEYS: local-demo-key` on the engine service. That is a local demo secret in `docker-compose.yml`, not a default of `ApiKeyAuthProperties`.

## TLS

`docker/caddy/Caddyfile` turns `admin` and `auto_https` off and listens on `:8443` with `tls /certs/localhost.crt /certs/localhost.key`, reverse-proxying to `engine:8080`. `scripts/generate-dev-certs.sh` writes those two files under `docker/certs/` with `openssl req -x509 -newkey rsa:2048 -sha256 -days 825`. The certificate's CN is `localhost` and the SAN is `DNS:localhost,IP:127.0.0.1`. The script exits without rewriting if both files already exist. The key mode is 644 so the Caddy user can read the bind mount. The files are not committed. Compose publishes `127.0.0.1:8443:8443` only.

Kafka in Compose is plaintext. Host clients use `localhost:9092`. Containers use `kafka:19092` (`SPRING_KAFKA_BOOTSTRAP_SERVERS`).

```mermaid
sequenceDiagram
    participant Client
    participant Caddy
    participant ApiKeyAuthFilter
    participant BodySizeFilter
    participant WorkflowController
    Client->>Caddy: HTTPS localhost:8443 Authorization Bearer
    Caddy->>ApiKeyAuthFilter: reverse_proxy engine:8080
    alt missing, malformed, or unknown token
        ApiKeyAuthFilter-->>Client: 401 Unauthorized
    else token accepted
        ApiKeyAuthFilter->>BodySizeFilter: doFilter
        alt POST body over 65536 bytes
            BodySizeFilter-->>Client: 413 Payload Too Large
        else within the cap
            BodySizeFilter->>WorkflowController: POST /api/v1/workflows
            WorkflowController-->>Client: 201 Location, or 200 for the same key
        end
    end
```

A request through the edge:

```bash
curl --cacert docker/certs/localhost.crt \
  -H "Authorization: Bearer local-demo-key" \
  -H "Content-Type: application/json" \
  -d '{"type":"ORDER","idempotencyKey":"order-1001","input":{"customerId":"cust-9","amountCents":4999}}' \
  https://localhost:8443/api/v1/workflows
```

A create returns 201 and `Location: /api/v1/workflows/<id>`. The same command again returns 200 and the same id. Poll:

```bash
curl --cacert docker/certs/localhost.crt \
  -H "Authorization: Bearer local-demo-key" \
  https://localhost:8443/api/v1/workflows/<id>
```

## Body limit

`BodySizeFilter` runs at `HIGHEST_PRECEDENCE + 1`, immediately after the API-key filter, so a missing credential is 401 before the body is read. It caps POST, PUT, and PATCH under `/api/` at `MAX_BYTES` 65536 (64 KiB). GET is not capped. If `Content-Length` is present and greater than 65536, the filter writes 413 itself and does not read the body. If `Content-Length` is absent, it counts bytes and throws `PayloadTooLargeException` at byte 65537. `RestExceptionHandler` maps that to 413 `{"error":"Payload Too Large"}`, including when a parse exception wraps it.

## Actuator and API docs

`management.endpoints.web.exposure.include` is `health` only. There is no `management.server.port`, so health is on 8080 at `/actuator/health`. The Compose healthcheck opens a TCP connection to `127.0.0.1:8080` inside the engine container. It does not call the health URL. The edge does not expose 8080.

`springdoc.paths-to-match` is `/api/**`. The spec is at `/v3/api-docs`. Scalar is at `/scalar` (`scalar.path` and `OpenApiConfig`). Both are unauthenticated. The spec's security scheme is HTTP bearer, name `bearerAuth`. The title is `Distributed Workflow Engine`, version `0.1.0`. Try-it-out calls this process and must send the bearer token. The description in `OpenApiConfig` says a step that stays `RUNNING` past its deadline fails with error `TIMED_OUT`. That is the start-to-close path. A heartbeat deadline fails with `HEARTBEAT_TIMEOUT` instead. The description does not mention that second error.

## Worker-to-engine records

These are the public types in `engine-api`. Kafka values are the activity and workflow records. `StartWorkflowCommand` and the snapshots are in-process. HTTP JSON is the web records above, which mirror the snapshots but parse `input` and `output` as trees.

### `com.workflowengine.api`

| Type | Fields |
| --- | --- |
| `StartWorkflowCommand` | `type`, `idempotencyKey`, `inputJson` |
| `WorkflowSnapshot` | `id`, `type`, `definitionVersion`, `status`, `currentStep`, `idempotencyKey`, `version`, `inputJson`, `outputJson`, `error`, `createdAt`, `updatedAt`, `steps`, `parentWorkflowId`, `lineageId`, `continuedFromWorkflowId`, `continuedWorkflowId` |
| `StepSnapshot` | `name`, `position`, `status`, `attempt`, `outputJson`, `error`, `startedAt`, `completedAt` |
| `WorkflowStatus` | `PENDING`, `RUNNING`, `COMPLETED`, `FAILED`, `COMPENSATING`, `COMPENSATED`, `CONTINUED_AS_NEW`, `CANCELED`, `TERMINATED` |
| `StepStatus` | `PENDING`, `RUNNING`, `COMPLETED`, `FAILED`, `COMPENSATED` |

### `com.workflowengine.api.activity`

| Type | Fields |
| --- | --- |
| `ActivityTask` | `taskToken`, `taskQueue`, `context` |
| `ActivityContext` | `workflowId`, `workflowType`, `definitionVersion`, `stepName`, `attempt`, `workflowInputJson`, `stepInputJson`, `heartbeatDetails` |
| `ActivityCompletion` | `workflowId`, `stepName`, `attempt`, `success`, `outputJson`, `error`, `taskToken`, `errorType` |
| `ActivityResult` | `success`, `outputJson`, `error`, `errorType` |
| `ActivityHeartbeat` | `taskToken`, `detailsJson`, `replyToken` |
| `ActivityHeartbeatResponse` | `replyToken`, `accepted`, `cancelRequested` |

`Activity` is the worker-side interface (`name()`, `execute(ActivityContext)`). `ActivityHeartbeats.heartbeat` is the static call an activity uses to publish a heartbeat. `stepInputJson` is always null. Every step receives the same `workflowInputJson`. `WorkflowExecutor.activityTaskFor` copies `heartbeatDetails` from `ActivityRetryEntity.getHeartbeatDetails()`, or null when there is no retry row. `ActivityRetries.recordHeartbeat` writes that field on the current `IN_FLIGHT` row, and `promote` keeps it, so a republish of the same attempt and the next attempt both carry the latest stored details. The `ActivityContext` javadoc calls this the previous attempt's last heartbeat. The value is whatever `recordHeartbeat` last wrote. It is not a history event.

`ActivityHeartbeat` rejects a blank token, a blank `replyToken`, and `detailsJson` longer than 65536 characters. The engine also rejects details longer than 65536 in `applyHeartbeat` and returns `HeartbeatDecision.REJECTED` without storing them.

### `com.workflowengine.api.workflow`

| Type | Role |
| --- | --- |
| `WorkflowTask` | `workflowId`, `workflowType`, `definitionVersion`, `scheduledEventId`, `attempt`, `workflowInputJson`, `history`, `taskToken`, `taskQueue`, `partialHistory` |
| `WorkflowTaskCompletion` | `workflowId`, `scheduledEventId`, `attempt`, `commands`, `failure`, `taskToken`, `stickyQueue`, `cacheMiss` |
| `WorkflowCommand` | `type` plus exactly one of `scheduleActivity`, `completeWorkflow`, `failWorkflow`, `startTimer`, `recordMarker`, `startChild`, `continueAsNew`, `cancelWorkflow` |
| `HistoryEvent` | The thirteen replay fields in [04-history-and-commands.md](04-history-and-commands.md) |
| `QueryTask` | `requestId`, `workflowId`, `workflowType`, `definitionVersion`, `workflowInputJson`, `history`, `queryName`, `queryPayloadJson`, `taskQueue` |
| `QueryCompletion` | `requestId`, `workflowId`, `resultJson`, `failure` |
| `RetryPolicy` | `initialIntervalMillis`, `backoffCoefficient`, `maximumIntervalMillis`, `maximumAttempts`, `nonRetryableErrorTypes` |

Attribute records: `ScheduleActivityAttributes` (`activityName`, `startToCloseTimeoutMillis`, `heartbeatTimeoutMillis`, `retryPolicy`), `CompleteWorkflowAttributes` (`resultJson`), `FailWorkflowAttributes` (`error`), `StartTimerAttributes` (`timerId`, `durationMillis`), `MarkerAttributes` (`changeId`, `version`), `StartChildWorkflowAttributes` (`workflowType`, `inputJson`, `workflowId`), `ContinueAsNewAttributes` (`inputJson`), `CancelWorkflowAttributes` (no components).

`TaskQueueNames` is the queue-name helper, not a message.

### `com.workflowengine.api.matching`

Only `TaskQueueNames`. There is no Kafka record in this package. Matching state stays in PostgreSQL (`task_attempt`, `workflow_sticky`, `activity_retry`).
