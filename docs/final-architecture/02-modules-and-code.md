# Modules and code

The reactor is `com.workflowengine:distributed-workflow-engine:0.1.0-SNAPSHOT` (`pom.xml`). Java 21 (`maven.compiler.release` 21). Spring Boot 4.1.1 is imported as a BOM. The parent is not `spring-boot-starter-parent`, so Boot's plugin configuration does not land on `engine-api`. The parent sets `spring-boot-maven-plugin` to `skip` true. `engine` and `worker` set `skip` false and name their main classes.

```text
distributed-workflow-engine
  engine-api     JDK contracts
  workflow-sdk   replay runtime, depends on engine-api
  worker         Spring Boot process, depends on engine-api and workflow-sdk
  engine         Spring Boot process, depends on engine-api
```

`engine` depends on `worker` only with Maven `test` scope (`engine/pom.xml`), so engine tests can start the worker in the same JVM. Production packaging does not put the worker on the engine classpath. `WorkflowExecutorPackageTest` fails the build if `com.workflowengine.runtime` or `com.workflowengine.history` references `com.workflowengine.worker` or `com.workflowengine.sdk`.

## Why four modules

| Module | Artifact | Why it exists |
|---|---|---|
| `engine-api` | `engine-api` | Types that cross the process boundary: statuses, snapshots, `StartWorkflowCommand`, activity records, workflow-task records, command records, `RetryPolicy`, `TaskQueueNames`. A worker must compile against this jar and must not compile against the engine. |
| `workflow-sdk` | `workflow-sdk` | Deterministic replay. Workflow code calls `Workflow`. The engine must not link this jar, or a history server could accidentally run workflow code. |
| `worker` | `worker` | The process that replays `OrderWorkflowImpl` and executes activity stubs. It has its own PostgreSQL database for `activity_completion`. `spring.main.web-application-type` is `none`. |
| `engine` | `engine` | Admission, history, projection, matching state, shard leases, visibility, timers, and the HTTP API. Main class `com.workflowengine.WorkflowEngineApplication`. |

`Dockerfile` builds both jars in a Maven 3.9.9 / Temurin 21 stage, then has a runtime target `engine` and a runtime target `worker`. Compose builds those two targets.

### Why `engine-api` is JDK-only

`engine-api/pom.xml` declares no dependencies. The jar uses the JDK and nothing else: no Spring, no JPA, no Jackson, no Kafka, no Lombok. JSON inside the records travels as `String`. Spring Kafka, on the engine and the worker, serializes those records with Jackson 3 (`tools.jackson`). The trusted packages are `com.workflowengine.api.activity` and `com.workflowengine.api.workflow` (`application.yml` on both processes).

That split is what lets the worker depend on contracts instead of the Boot application. If the API module imported Spring, every worker would drag in the engine's web stack. The parent POM's decision not to use `spring-boot-starter-parent` is the same rule at the build level.

The other three modules use Lombok (`@Getter`, `@Setter`, `@NoArgsConstructor`, `@RequiredArgsConstructor`, `@Slf4j`). Entities do not use `@Data` or `@EqualsAndHashCode`. `lombok.config` is at the repository root.

## Dependency direction

```mermaid
flowchart LR
  api[engine-api]
  sdk[workflow-sdk]
  worker[worker]
  engine[engine]

  sdk --> api
  worker --> api
  worker --> sdk
  engine --> api
```

Allowed calls:

- HTTP and runtime code in `engine` talk to `com.workflowengine.api` records.
- `worker` talks to `com.workflowengine.api` and `com.workflowengine.sdk`.
- Workflow functions in `worker` call `Workflow` and activity stubs. They do not call repositories.

Forbidden:

- `engine` production code depending on `workflow-sdk` or `worker`.
- `engine-api` containing `WorkflowDefinition`, JPA entities, or servlet types. Definitions live in `com.workflowengine.domain` and `com.workflowengine.definition`.
- Workflow code calling `UUID.randomUUID`, `Instant.now`, or performing I/O. The engine assigns a child id with `UUID.randomUUID` inside `LinkedExecutions` when the command's workflow id is null. That call is on the engine thread, inside the append transaction, and the id is then stored on `CHILD_WORKFLOW_STARTED` so replay copies it.

## Packages

### `engine-api` (`com.workflowengine.api`)

| Package | Responsibility |
|---|---|
| `com.workflowengine.api` | `WorkflowStatus`, `StepStatus`, `WorkflowSnapshot`, `StepSnapshot`, `StartWorkflowCommand`. |
| `com.workflowengine.api.activity` | `Activity`, `ActivityContext`, `ActivityResult`, `ActivityTask`, `ActivityCompletion`, `ActivityHeartbeat`, `ActivityHeartbeatResponse`, `ActivityHeartbeats`. |
| `com.workflowengine.api.matching` | `TaskQueueNames`: `ORDER_WORKFLOWS`, `ORDER_ACTIVITIES`, `TIMER_SIGNAL_WORKFLOWS`, `TIMER_SIGNAL_ACTIVITIES`, `MAX_LENGTH` 128, `topic(prefix, queue)`. |
| `com.workflowengine.api.workflow` | `HistoryEvent`, `HistoryEventType`, `WorkflowCommand`, `WorkflowCommandType`, attribute records, `WorkflowTask`, `WorkflowTaskCompletion`, `QueryTask`, `QueryCompletion`, `RetryPolicy`. |

### `workflow-sdk` (`com.workflowengine.sdk`)

One package. `Workflow` is the static API workflow code calls (`newActivityStub`, `sleep`, `await`, `getVersion`, `patched`, `executeChild`, `continueAsNew`, `runDetached`). `WorkflowRuntime.decide` blocks the caller and runs the function on the pool in `ReplayDriver`. `WorkflowReplayer` checks a JSON history in tests and throws `NonDeterministicWorkflowException` when the commands are not the recorded ones. The live worker does not throw that type. Failures the function may see or throw: `ActivityFailure`, `ChildWorkflowFailure`, `WorkflowFailure`, `CanceledFailure`, `ContinueAsNew` (an `Error`), `UnsupportedWorkflowVersion` (an `Error`). `DestroyWorkflowThreadError` stops a replay that has produced the command history cannot answer yet.

`ReplayDriver.MAX_WORKFLOW_THREADS` is 8. `WorkflowRuntime.MAX_WORKFLOW_THREADS` re-exports it. `ReplayDriver.REPLAY_DEADLINE_MS` is 60000. The deadline uses `System.nanoTime` on the caller side. The workflow thread does not read a clock.

### `worker` (`com.workflowengine.worker`)

| Package | Responsibility |
|---|---|
| `com.workflowengine.worker` | `WorkerApplication`, `TaskListener`, `WorkerActivityInvoker`, `WorkerTaskQueues`, `ActivityHeartbeatClient`, `HeartbeatResponseListener`, `ActivityTaskDelivery`. |
| `com.workflowengine.worker.activity` | Five ORDER stubs and their compensations, `StubSupport`, `FailAt`, `FailAtSwitch`, test probes. |
| `com.workflowengine.worker.idempotency` | `ActivityIdempotencyStore` and `activity_completion`. |
| `com.workflowengine.worker.workflow` | `OrderWorkflowImpl`, `OrderWorkflowDecider`, `WorkflowTaskListener`, `QueryTaskListener`, `StickyHistoryCache`, test workflow types. |

### `engine` (`com.workflowengine`)

| Package | Responsibility |
|---|---|
| `com.workflowengine` | `WorkflowEngineApplication`. |
| `com.workflowengine.web` | REST, bearer filter, body-size filter, error bodies. Not named `.api`. |
| `com.workflowengine.application` | Use cases on the request thread: start, get, signal, query, cancel, terminate, and the exceptions those map to HTTP. |
| `com.workflowengine.domain` | `WorkflowDefinition`, `StepDefinition`, `WorkflowDefinitionRegistry`. Layout and queue names. Not a decider. |
| `com.workflowengine.definition` | `OrderWorkflowDefinition`. Test-profile probes and `TIMER_SIGNAL`. |
| `com.workflowengine.history` | `WorkflowHistory` (append and read) and `WorkflowProjection` (event to rows). |
| `com.workflowengine.persistence` | `WorkflowInstanceEntity`, `WorkflowStepEntity`, repositories. |
| `com.workflowengine.matching` | `TaskAttempts`, `ActivityRetries`, and their entities. Not history. |
| `com.workflowengine.runtime` | `WorkflowExecutor`, `CommandMatcher`, dispatcher, publisher, listeners, recovery, timeout, timer poller, query wait. |
| `com.workflowengine.shard` | `ShardOwnership`, `ShardLeaseEntity`, `ShardOwnerEnvironmentPostProcessor`. |
| `com.workflowengine.timer` | `WorkflowTimerEntity`. Deleted when the timer fires, when the run continues as new, or when it is terminated. |
| `com.workflowengine.visibility` | Queue, index, indexer, list query. |
| `com.workflowengine.config` | `WorkflowExecutionConfig` (pools and `Clock`), `OpenApiConfig`, Kafka error handling. |

## Classes that carry the ORDER path

Paths below are under `engine/src/main/java/com/workflowengine/` unless noted. "Transaction" means a Spring `TransactionTemplate` or a `MANDATORY` transaction joined to the caller's template. History appends go through `WorkflowHistory` inside that transaction, after `ShardOwnership.fence`.

### HTTP

| Class | Called by | Thread | Transaction |
|---|---|---|---|
| `ApiKeyAuthFilter` | Servlet container, before the controller | Tomcat request thread | None. Writes 401 itself. |
| `BodySizeFilter` | Servlet container, after the auth filter | Tomcat request thread | None. 413 above `BodySizeFilter.MAX_BYTES` (65536). |
| `WorkflowController` | Spring MVC | Tomcat request thread | None of its own. Delegates. |
| `StartWorkflowService.start` | `WorkflowController.start` | Tomcat request thread | `insert` runs in a `TransactionTemplate`: fence, instance, steps, two events, token, visibility task. `start` is not `@Transactional`. |
| `GetWorkflowService.get` | `WorkflowController.get` | Tomcat request thread | Read of the projection. No lease. |
| `VisibilityQuery.list` | `WorkflowController.list` | Tomcat request thread | Read of `workflow_visibility`. No lease. |
| `SignalWorkflowService.signal` | `WorkflowController.signal` | Tomcat request thread | Calls `WorkflowExecutor.signal`, which opens the append transaction. |
| `CancelWorkflowService.cancel` | `WorkflowController.cancel` | Tomcat request thread | `WorkflowExecutor.cancel`. |
| `TerminateWorkflowService.terminate` | `WorkflowController.terminate` | Tomcat request thread | `WorkflowExecutor.terminate`. |
| `QueryWorkflowService.query` | `WorkflowController.query` | Tomcat request thread | Reads history. Does not lock the instance and does not append. `QueryDispatcher.ask` blocks this thread up to `workflow.query.timeout-ms`. |
| `RestExceptionHandler` | Spring MVC | Tomcat request thread | None. Maps exceptions to generic bodies. |

`AdmissionResult.created` true is the 201 path. False is the 200 path. `WorkflowResponses.from` builds the JSON. The 201 body is the snapshot taken inside the admit transaction, not a reload.

### History and projection

| Class | Called by | Thread | Transaction |
|---|---|---|---|
| `WorkflowHistory` | `StartWorkflowService`, `WorkflowExecutor`, `LinkedExecutions` | The caller's thread, inside the caller's transaction | Assigns `event_id`, stamps `owner_id`, calls `WorkflowProjection.apply`, inserts `workflow_event`, asks `VisibilityTaskWriter` to enqueue. |
| `WorkflowProjection` | `WorkflowHistory` | Same | Updates `workflow_instance` and `workflow_step` only. No Kafka. |
| `WorkflowDefinitionRegistry` | Admission and projection | Any | None. Maps `ORDER` to `OrderWorkflowDefinition`. |

### Runtime

| Class | Called by | Thread | Transaction |
|---|---|---|---|
| `WorkflowDispatcher.submit` | `StartWorkflowService` after the insert wins, and `RecoveryScanner` | The caller. The body runs later. | None. Keeps an in-flight set so two `run` calls for one id do not overlap. |
| `WorkflowExecutor.run` | The `workflow-` pool, via the dispatcher | `workflow-` | May open a fenced transaction in `buildWorkflowTask` to route or mint a token. Does not append history. `KafkaTaskPublisher` sends after that work. |
| `WorkflowExecutor.onWorkflowTaskCompleted` | `WorkflowTaskResultListener` | Kafka listener container | One fenced transaction (`applyWorkflowTaskCompletion` or `failWorkflowTask`), then `afterCommit` publishes. |
| `WorkflowExecutor.onActivityResult` | `ActivityResultListener` | Kafka listener container | One fenced transaction (`applyActivityResult`). A retryable failure updates `activity_retry` and appends nothing. |
| `WorkflowExecutor.timeoutIfDue` | `TimeoutPoller.scan` | Caller's thread: `schedule-` from `scheduled()`, or the `ApplicationReadyEvent` thread from `onReady()` | `applyTimeouts` is one fenced transaction, then `afterCommit` publishes. The method then calls `republishWorkflowTaskIfNeeded`, which opens another transaction around `buildWorkflowTask`. |
| `WorkflowExecutor.fireTimer` | `TimerPoller.scan` | Caller's thread: `schedule-` from `scheduled()`, or the `ApplicationReadyEvent` thread from `onReady()` | One fenced transaction (`applyTimerFired`): append `TIMER_FIRED`, delete the timer row. |
| `WorkflowExecutor.signal` | `SignalWorkflowService` | Tomcat request thread | One fenced transaction (`applySignal`). |
| `WorkflowExecutor.cancel` | `CancelWorkflowService` | Tomcat request thread | One fenced transaction (`applyCancel`). Returns whether a new `WORKFLOW_CANCEL_REQUESTED` was appended. |
| `WorkflowExecutor.terminate` | `TerminateWorkflowService` | Tomcat request thread | One fenced transaction (`applyTerminate`): `WORKFLOW_TERMINATED`, delete tokens, `activity_retry` rows, and timers. |
| `WorkflowExecutor.heartbeat` | `HeartbeatListener` | Kafka listener container | Fenced transaction (`applyHeartbeat`). `ActivityRetries.recordHeartbeat` sets `last_heartbeat_at` and `heartbeat_details`. It sets `heartbeat_deadline_at` only when `heartbeat_timeout_ms` is non-null. Appends nothing. `@Version` does not change. |
| `WorkflowExecutor.promoteDueActivityRetries` | `TimeoutPoller.scan` (production). `ShardOwnershipTest` also calls it. | Caller's thread. `scheduled()` is `schedule-`. `onReady()` is the `ApplicationReadyEvent` thread. | Fenced transaction via private `promoteDue`. Moves a due `WAITING` row to `IN_FLIGHT`, mints a new activity token, and appends nothing. `WorkflowExecutor.run` calls that same private method on a `workflow-` thread when recovery publishes. |
| `CommandMatcher` | `applyWorkflowTaskCompletion` | Caller's thread, inside the transaction | None of its own. Pure compare. |
| `LinkedExecutions` | `WorkflowExecutor` during an accepted child or continue-as-new command, and when a child run closes | Caller's transaction (`@Transactional(MANDATORY)` on `continueAsNew`) | Writes the new run and the link events. Does not publish. `continueAsNew` deletes unfired timers. |
| `KafkaTaskPublisher` | `WorkflowExecutor.afterCommit` and query/heartbeat paths | Whatever thread committed or is publishing | None. Sends and waits for the broker ack. |
| `RecoveryScanner` | `onReady` on `ApplicationReadyEvent`, then `scheduled` | `onReady` runs `scan` on the event thread. `scheduled` runs on `schedule-`. | Reads. Submits `WorkflowDispatcher`. Does not append inside the scanner. |
| `TimeoutPoller` | `onReady` on `ApplicationReadyEvent`, then `scheduled` | `onReady` runs `scan` on the event thread. `scheduled` runs on `schedule-`. | Calls `timeoutIfDue` when a deadline is due, otherwise `republishWorkflowTaskIfNeeded`, then always `promoteDueActivityRetries`. Does not use `WorkflowDispatcher`. |
| `TimerPoller` | `onReady` on `ApplicationReadyEvent`, then `scheduled` | `onReady` runs `scan` on the event thread. `scheduled` runs on `schedule-`. | Calls `fireTimer` per due row. |
| `QueryDispatcher` | `QueryWorkflowService` | Tomcat thread waits. `QueryResultListener` completes the future. | No append. |
| `ShardOwnership` | Every append path calls `fence`. `start` calls `leaseTick` once, then schedules the renew thread. | `fence` on the caller's thread. The first `leaseTick` runs on the `@PostConstruct` thread. Later ticks run on `shard-lease-`. `shutdown` releases on the `@PreDestroy` thread. | `fence` does not open a transaction. It locks `shard_lease` with `PESSIMISTIC_WRITE` inside the caller's append transaction and does not change `epoch`. Acquire and renew open their own transaction in `leaseTransaction`. Release opens its own in `releaseOne`. |

`WorkflowExecutor` constants you will see in events and errors: `TIMED_OUT_ERROR` is `TIMED_OUT`, `HEARTBEAT_TIMEOUT_ERROR` is `HEARTBEAT_TIMEOUT`, `WORKER_FAILURE`, `UNSUPPORTED_VERSION`.

### Matching, visibility, shard

| Class | Role |
|---|---|
| `TaskAttempts` | Mints tokens (`mintWorkflow`), routes sticky versus normal (`routeOutstanding`, `forceNormal`, `assignSticky`), consumes tokens. Called inside an already fenced transaction. |
| `ActivityRetries` | Opens a row when an activity is scheduled (`open`), records a heartbeat, schedules a `WAITING` retry, `promote`s it, `finish`es it when the final event is appended. |
| `VisibilityTaskWriter` | Remembers one snapshot per execution during the append transaction and inserts `visibility_task` in `beforeCommit`. The id is a client UUID so the insert does not flush the dirty instance early. |
| `VisibilityIndexer` | `scheduled` runs on `visibility-`. `onReady` calls `drain` on the `ApplicationReadyEvent` thread. `drain` locks due tasks for shards this process holds (`FOR UPDATE SKIP LOCKED`) and upserts `workflow_visibility`. |
| `ShardOwnerEnvironmentPostProcessor` | Not a bean. Registered from `engine/src/main/resources/META-INF/spring.factories`. Pins `workflow.shard.owner-id` once and sets `spring.kafka.consumer.group-id`, `workflow.dispatch.workflow-task-results-group`, and `workflow.dispatch.heartbeat-group` from that same string. |

### Worker

| Class | Called by | Thread | Transaction |
|---|---|---|---|
| `WorkflowTaskListener.onWorkflowTask` | Kafka | Listener container, group `workflow-worker-workflow-tasks` | None for history. Updates `StickyHistoryCache` in memory. Blocks until `WorkflowRuntime.decide` returns, then publishes `WorkflowTaskCompletion`. |
| `OrderWorkflowDecider.decide` | The listener | Listener thread calls it. The function runs on `workflow-sdk-`. | None. |
| `OrderWorkflowImpl.execute` | The SDK | `workflow-sdk-N` | None. No I/O. |
| `QueryTaskListener.onQuery` | Kafka | A separate listener container, group `workflow-worker-queries` | None. Replays and publishes `QueryCompletion`. |
| `TaskListener.onTask` | Kafka | Group `workflow-worker-tasks` | `ActivityIdempotencyStore.record` commits `activity_completion` before publish. `execute` is not inside that transaction. |
| `WorkerActivityInvoker.invoke` | `TaskListener` | Listener thread | None. A missing bean returns `ActivityResult` error `UNKNOWN_ACTIVITY:` plus the step name. A `RuntimeException` returns `ACTIVITY_EXCEPTION:` plus the exception class name, and `:` plus the message when that message is non-blank. |
| `ActivityIdempotencyStore` | `TaskListener` | Listener thread | `find` reads. `record` inserts. |
| `ActivityHeartbeatClient` | Activity code via `ActivityHeartbeats` | The activity's listener thread | None. Waits up to `workflow.heartbeat.timeout-ms` for `activity.heartbeat.results`. |
| `StickyHistoryCache` | `WorkflowTaskListener` | Listener thread | None. LRU keyed by run id. |

The five forward stubs are `CreateOrderActivity`, `ReserveInventoryActivity`, `ProcessPaymentActivity`, `CreateShipmentActivity`, and `SendNotificationActivity`. Compensations live in `CompensationActivities`. `StubSupport` applies `failAt` and the block hook.

## Spring wiring and profiles

`OrderWorkflowDefinition` is a `@Component` with no profile. A default engine admits `ORDER` and rejects every other type in `StartWorkflowService.validate`.

These engine configurations are `@Profile("test")`:

| Type | What it registers |
|---|---|
| `TimerSignalWorkflowConfiguration` | Workflow type `TIMER_SIGNAL` on queues `timer-signal-workflows` and `timer-signal-activities`. The bean is in main sources so a deployed engine with `spring.profiles.active=test` admits it. |
| `ProbeWorkflowConfiguration` | `PARENT_CHILD`, `CHILD_ECHO`, `CONTINUE_RUN`, `SIGNAL_CONTINUE`, `TIMER_CONTINUE`, `HOLD_CONTINUE`. No activity rows. They use `order-workflows`. |

On the worker, `FailAtSwitch` calls `FailAt.setHonor` only when `environment.matchesProfiles("test")` is true. A worker without that profile ignores `failAt`. These worker types are also `@Profile("test")`: `ProbeActivity`, `ProbeWorkflows`, `InteractionWorkflows`, `TimerSignalWorkflowDecider`, `LifecycleWorkflowDecider`. `worker/src/main/resources/application-test.yml` adds `timer-signal-workflows` and `timer-signal-activities` to the worker's queue lists when the `test` profile is active.

`WorkflowExecutionConfig` defines these beans:

| Bean | Settings |
|---|---|
| `workflowTaskExecutor` | `ThreadPoolTaskExecutor`, core 4, max 8, queue 100, prefix `workflow-`, daemon, `setWaitForTasksToCompleteOnShutdown(false)`. |
| `taskScheduler` | `@Primary` `ThreadPoolTaskScheduler`, pool size 1, prefix `schedule-`, daemon. `RecoveryScanner.scheduled`, `TimeoutPoller.scheduled`, and `TimerPoller.scheduled` share it. Their `onReady` methods do not. |
| `visibilityTaskScheduler` | Pool size 1, prefix `visibility-`, daemon. `VisibilityIndexer.scheduled` names this scheduler. |
| `clock` | `Clock.systemUTC()` unless a test registered a `Clock` bean (`@ConditionalOnMissingBean`). |

`@EnableScheduling` is on that configuration. `ShardOwnership` builds its own `shard-lease-` executor in the constructor. `@PostConstruct` `start` runs `leaseTick` on the startup thread, then schedules that executor.

OpenAPI documents `springdoc.paths-to-match` `/api/**`, so the generated docs include `/api/v1/**`, and `ApiKeyAuthFilter` still requires a bearer token on those API routes. The UI paths `/v3/api-docs` and `/scalar` (`engine/src/main/resources/application.yml`) are outside `/api/v1`, so the filter does not cover them.

Kafka deserialization wraps Jackson in `ErrorHandlingDeserializer`. Producer `acks` is `all`. Consumer `auto-offset-reset` is `earliest`.

## Configuration

Values below are the keys in the packaged YAML, which match the `@Value` defaults in the constructors unless noted. Environment variables override them the usual Spring way. Compose sets the datasource, Flyway user, Kafka bootstrap, and `WORKFLOW_AUTH_API_KEYS`.

### Engine (`engine/src/main/resources/application.yml`)

| Key | YAML value | What it controls |
|---|---|---|
| `server.port` | 8080 | Engine HTTP. Unpublished in Compose. |
| `spring.datasource.url` | `jdbc:postgresql://localhost:5432/workflow` | Runtime role. Username default `workflow_runtime` via `WORKFLOW_DB_USERNAME`. |
| `spring.jpa.hibernate.ddl-auto` | `none` | Schema comes from Flyway only. |
| `spring.flyway.enabled` | `true` | User and password are unset in YAML so tests keep the datasource user. Compose sets `SPRING_FLYWAY_USER` to `workflow_migrator`. |
| `spring.kafka.bootstrap-servers` | `localhost:9092` | Compose uses `kafka:19092`. |
| `spring.kafka.consumer.group-id` | `workflow-engine-${workflow.shard.owner-id}` | `ShardOwnerEnvironmentPostProcessor` replaces this with `workflow-engine-` plus the pinned owner id. `ActivityResultListener` uses it because its `@KafkaListener` sets no `groupId`. |
| `workflow.shard.count` | 16 | Fixed for the life of a database. `ShardOwnership` rejects a value outside 1..4096. |
| `workflow.shard.owner-id` | `${random.uuid}` | Pinned once by the environment post-processor. Blank in the `@Value` default generates a UUID. Longer than 128 characters is rejected. |
| `workflow.shard.lease-ms` | 30000 | `leased_until` length. |
| `workflow.shard.renew-interval-ms` | 10000 | Must be shorter than the lease or startup fails. |
| `workflow.shard.prefer` | unset, default `""` | Empty means every shard. Otherwise comma-separated ids or inclusive ranges such as `0-7`. |
| `workflow.recovery.enabled` | true | |
| `workflow.recovery.interval-ms` | 2000 | `RecoveryScanner` fixed delay. |
| `workflow.timeout.enabled` | true | |
| `workflow.timeout.interval-ms` | 2000 | `TimeoutPoller` fixed delay. |
| `workflow.dispatch.activity-task-topic-prefix` | `activity.tasks.` | |
| `workflow.dispatch.results-topic` | `activity.results` | |
| `workflow.dispatch.workflow-task-topic-prefix` | `workflow.tasks.` | |
| `workflow.dispatch.workflow-task-results-topic` | `workflow.task.results` | |
| `workflow.dispatch.workflow-task-results-group` | `workflow-engine-workflow-tasks-${workflow.shard.owner-id}` | Post-processor writes `workflow-engine-workflow-tasks-` plus the owner id. |
| `workflow.dispatch.query-topic-prefix` | `workflow.queries.` | |
| `workflow.dispatch.query-results-topic` | `workflow.query.results` | |
| `workflow.dispatch.query-results-group` | `workflow-engine-query-results-${workflow.shard.owner-id}` | The `@KafkaListener` fallback, if this property were absent, is `workflow-engine-query-results` with no owner suffix. The YAML sets the owner suffix. The post-processor does not rewrite this key. |
| `workflow.dispatch.heartbeat-topic` | `activity.heartbeats` | |
| `workflow.dispatch.heartbeat-results-topic` | `activity.heartbeat.results` | |
| `workflow.dispatch.heartbeat-group` | `workflow-engine-heartbeats-${workflow.shard.owner-id}` | Post-processor writes `workflow-engine-heartbeats-` plus the owner id. |
| `workflow.dispatch.republish-after-ms` | 30000 | Minimum gap between republishes of the same in-flight activity attempt. |
| `workflow.matching.sticky-schedule-to-start-ms` | 5000 | Copied onto `workflow_sticky.schedule_to_start_ms`. |
| `workflow.workflow-task.timeout-ms` | 10000 | Added to dispatch time to form `workflow_task_deadline_at`. |
| `workflow.workflow-task.retry-initial-backoff-ms` | 1000 | `WorkflowProjection.retryBackoff`: attempt 1 waits 0. Attempt 2 waits this value. Each later attempt doubles the previous delay, capped by `retry-max-backoff-ms`. |
| `workflow.workflow-task.retry-max-backoff-ms` | 60000 | |
| `workflow.auth.api-keys` | `${WORKFLOW_AUTH_API_KEYS:}` | Empty fails startup in `ApiKeyAuthFilter`. No default token. |
| `workflow.visibility.enabled` | true | `false` stops the schedule. `drain` still runs if called. |
| `workflow.visibility.interval-ms` | 1000 | |
| `workflow.visibility.batch-size` | 100 | `VisibilityIndexer` caps this at `MAX_BATCH` (100) and rejects a value below 1. |
| `workflow.timer.enabled` | true | |
| `workflow.timer.interval-ms` | 1000 | |
| `workflow.timer.batch-size` | 100 | `TimerPoller` uses `Math.max(batchSize, 1)`. |
| `workflow.query.timeout-ms` | 3000 | `QueryDispatcher` treats a value below 1 as 1. |
| `management.endpoints.web.exposure.include` | `health` | |
| `springdoc.paths-to-match` | `/api/**` | |
| `springdoc.api-docs.path` | `/v3/api-docs` | |
| `scalar.path` | `/scalar` | |

### Worker (`worker/src/main/resources/application.yml`)

| Key | YAML value | What it controls |
|---|---|---|
| `spring.main.web-application-type` | `none` | No HTTP port. |
| `spring.datasource.url` | `jdbc:postgresql://localhost:5433/worker` | Username default `worker_runtime`. |
| `spring.flyway.locations` | `classpath:db/worker` | So the worker migrator does not see the engine scripts. |
| `spring.kafka.consumer.group-id` | `workflow-worker-tasks` | Default group. Listeners that set `groupId` override it. |
| `workflow.worker.sticky-queue` | `sticky-worker-1` | Sent on workflow-task completions. |
| `workflow.worker.consume-sticky` | true | Subscribe to the sticky topic. |
| `workflow.worker.sticky-cache-size` | 1000 | `StickyHistoryCache` capacity, in runs. |
| `workflow.worker.consumer-group` | `workflow-worker-tasks` | Activity tasks. |
| `workflow.worker.workflow-task-consumer-group` | `workflow-worker-workflow-tasks` | |
| `workflow.worker.query-consumer-group` | `workflow-worker-queries` | |
| `workflow.worker.heartbeat-results-group` | `workflow-worker-heartbeats` | |
| `workflow.worker.workflow-task-queues` | `order-workflows` | `application-test.yml` adds `timer-signal-workflows`. |
| `workflow.worker.activity-task-queues` | `order-activities` | `application-test.yml` adds `timer-signal-activities`. |
| `workflow.heartbeat.timeout-ms` | 5000 | How long `ActivityHeartbeatClient` waits for a reply. |
| `workflow.dispatch.*` | same topic names as the engine | The worker must publish on the topics the engine consumes. |

## Thread model

```mermaid
flowchart TB
  http[Tomcat request threads]
  wf[workflow- pool]
  sched[schedule- single thread]
  vis[visibility- single thread]
  lease[shard-lease- daemon]
  keng[Engine Kafka listener containers]
  kwork[Worker Kafka listener containers]
  sdk[workflow-sdk- pool of 8]

  http -->|submit after admit| wf
  http -->|signal cancel terminate query| http
  sched -->|RecoveryScanner submits| wf
  sched -->|TimeoutPoller and TimerPoller| sched
  keng -->|results heartbeats| keng
  kwork -->|blocks in decide| sdk
```

| Threads | Who runs there | What they must not do |
|---|---|---|
| Tomcat request threads | Auth, body limit, admit, GET, list, signal, cancel, terminate, and the HTTP wait inside `QueryDispatcher.ask`. | They do not call `Activity.execute`. Admit returns before publish. |
| `workflow-` (core 4, max 8, queue 100) | `WorkflowExecutor.run`: route a token if needed, publish the workflow task, republish a due in-flight activity. | Does not append history on the publish path. Shutdown does not wait for the queue. Outstanding tasks stay in Postgres for the scanner. |
| `schedule-` | `RecoveryScanner.scheduled`, `TimeoutPoller.scheduled`, and `TimerPoller.scheduled`. One thread, so a slow tick delays the others. Their `onReady` methods run `scan` on the `ApplicationReadyEvent` thread instead. None of them sleeps for a step timeout. | The timeout poller does not call `WorkflowDispatcher`. The inflight set would hide a run whose publish is still on a `workflow-` thread. |
| `visibility-` | `VisibilityIndexer.scheduled`, which calls `drain`. `onReady` calls `drain` on the `ApplicationReadyEvent` thread. | Does not read or write `workflow_instance` or `workflow_step`. |
| `shard-lease-` | `ShardOwnership` renew. A failed renew drops that shard immediately. | Not an append thread. `fence` runs on the thread that is appending. |
| Engine Kafka listener containers | `ActivityResultListener.onResult`, `WorkflowTaskResultListener.onResult`, `HeartbeatListener.onHeartbeat`, `QueryResultListener.onResult`. Each listener in this tree leaves concurrency at Spring Kafka's default of one consumer thread. | A record for a shard this process does not hold is acknowledged and not appended. The listener does not retry the activity. |
| Worker Kafka listener containers | `TaskListener`, `WorkflowTaskListener`, `QueryTaskListener`, `HeartbeatResponseListener`. | The workflow-task listener does not run `OrderWorkflowImpl` on itself. |
| `workflow-sdk-1` through `workflow-sdk-8` | The workflow function and query handlers. Daemon threads. `ReplayDriver` throws `IllegalStateException` if the caller thread name already starts with `workflow-sdk-`. | No clock, no random, no I/O. The caller gives up after `ReplayDriver.REPLAY_DEADLINE_MS` (60000) and records failure text `replay deadline exceeded`. `join` then waits at most 5 seconds and cancels the future. A function that ignores interrupt can still occupy its pool thread until it returns. |

Query handling is the odd wait: the HTTP thread publishes a `QueryTask` and blocks. The worker's query listener replays on a `workflow-sdk-` thread and publishes `QueryCompletion`. `QueryResultListener` completes the future. The group id contains the owner id so the engine that is waiting receives the reply. Other engines ignore a request id they are not waiting on.

## How to navigate

| Question | Open this first |
|---|---|
| Where does `POST /api/v1/workflows` enter? | `web/WorkflowController.java` method `start`, then `application/StartWorkflowService.java`. |
| What does the 201 body contain? | The admit snapshot. `version` 0, status `PENDING`. `WorkflowResponses`. |
| Where is an event inserted? | `history/WorkflowHistory.java`. The row shape is `history/WorkflowEventEntity.java`. |
| How does an event change status? | `history/WorkflowProjection.java` method `apply`. |
| Where is the ORDER saga? | `worker/.../workflow/OrderWorkflowImpl.java`. The engine's `definition/OrderWorkflowDefinition.java` is only the row layout. |
| Where is command matching? | `runtime/CommandMatcher.java`. |
| Where is the task token checked? | `runtime/WorkflowExecutor.java` (`onWorkflowTaskCompleted`, `onActivityResult`) and `matching/TaskAttempts.java`. |
| Where is the shard fence? | `shard/ShardOwnership.java` method `fence`. |
| Why is the consumer group stable? | `shard/ShardOwnerEnvironmentPostProcessor.java`. |
| Where is the class-by-class diagram? | `engine/code-flow.md`. Update it in the same change as the classes it names. |
| Where is a column defined? | The Flyway file in [03-data-model.md](03-data-model.md), then the JPA entity. |
| Where do interviews start? | [01-overview.md](01-overview.md), then the version table in chapter 3, then [09-interview-qa.md](09-interview-qa.md). |
