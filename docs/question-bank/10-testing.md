# 10. Testing

This chapter is how the suite proves durability, replay, and shard ownership, and what it deliberately does not cover. The stack is JUnit Jupiter, AssertJ, Spring Boot test slices, and Testcontainers against PostgreSQL 16 and Kafka. The gate is `mvn test` on a laptop. There is no CI workflow in the tree.

## What the suite runs against

### 10.1 What is on the test classpath, and what is not pinned in the aggregator POM?

*Difficulty: easy* · *Type: implementation*

**Answer.** Tests import `org.junit.jupiter.api.Test` and `org.assertj.core.api.Assertions`. The engine module uses `spring-boot-starter-webmvc-test`, `spring-boot-starter-data-jpa-test`, `spring-boot-starter-flyway-test`, and `spring-boot-testcontainers`. Postgres and Kafka containers come from `testcontainers-postgresql`, `testcontainers-junit-jupiter`, and `testcontainers-kafka`. The aggregator POM imports `spring-boot-dependencies` `4.1.1` and does not pin JUnit or Testcontainers itself. `AGENTS.md` calls that managed JUnit stack JUnit 6. The container classes are the Testcontainers 2 packages: `org.testcontainers.postgresql.PostgreSQLContainer` and `org.testcontainers.kafka.KafkaContainer`.

### 10.2 Which database image do the tests start, and how does Spring see it?

*Difficulty: easy* · *Type: implementation*

**Answer.** Spring tests construct `new PostgreSQLContainer("postgres:16")` and wait until the log says the database is ready to accept connections twice, plus a listening port, with a 60 second startup timeout. `@SpringBootTest` classes such as `WorkflowApiTest` and `WorkflowPersistenceTest` add `@ServiceConnection` on that container so the datasource URL is injected. Kafka is separate: `KafkaWorkers.newContainer()` is `apache/kafka-native:3.8.1`, and `@DynamicPropertySource` sets `spring.kafka.bootstrap-servers`. Kafka is not given `@ServiceConnection` in those classes.

**Follow-up.** `WorkflowDurabilityTest` and `WorkflowRecoveryTest` do not use `@SpringBootTest`. They start the container themselves and pass `--spring.datasource.url` into `SpringApplicationBuilder`. Those contexts still talk to the same Postgres. They do not mock a `DataSource`.

### 10.3 Why are state-machine tests forbidden from mocking PostgreSQL?

*Difficulty: medium* · *Type: trade-off*

**Answer.** The property under test is committed visibility. `WorkflowDurabilityTest.committedRunningIsVisibleAndResumesAfterRestart` blocks `CreateOrderActivity` with `ActivityBlockHook`, then opens a second JDBC connection with `DriverManager.getConnection` and reads `workflow_instance.status` and `workflow_step.status` for `position = 0`. Both must be `RUNNING` while the first engine context is still blocked inside the worker. A mock repository would return `RUNNING` because the test told it to. The second connection is a different session, so it only sees a commit. `AGENTS.md` says inserting a `RUNNING` row by hand is not a substitute.

### 10.4 That same durability test then closes the engine. What has to be true after a new context?

*Difficulty: hard* · *Type: scenario*

**Answer.** `first.close()` drops the process. `startContext(true)` builds another `SpringApplicationBuilder` against the same JDBC URL with `workflow.recovery.interval-ms=200` and `workflow.dispatch.republish-after-ms=0`. The hook is released. `WorkflowAwait.awaitTerminal` sees `COMPLETED`, `@Version` 11, and the first step's `attempt` still 1. `CreateOrderActivity.invocationCount()` equals the count taken while the stub was blocked, so the republish did not run the stub again. The in-flight worker had stored the completion before that republish was read.

**Follow-up.** The first context is started with recovery interval `600000` so it does not race the test's own block. The worker process from `KafkaWorkers.startWorker` is already up and uses `--spring.profiles.active=test`.

### 10.5 `WorkflowRecoveryTest` is a different restart. What does it republish?

*Difficulty: medium* · *Type: implementation*

**Answer.** `lostWorkflowTaskIsRepublishedFromHistoryAfterRestart` starts an engine whose workflow-task topic prefix is the constant `LOST_PREFIX` (`lost.workflow.tasks.`), which no worker consumes, then closes that context. The next context uses the prefix `workflow.tasks.`. Its `RecoveryScanner` republishes the outstanding task from history and the matching row. `failedWorkflowIsNotRetriedAfterRestart` leaves a `FAILED` instance terminal. Both use `SpringApplicationBuilder` against one Postgres. The new Spring context is the crash stand-in.

### 10.6 How do shard tests run two engines without two laptops?

*Difficulty: medium* · *Type: implementation*

**Answer.** `ShardOwnershipTest` starts one Postgres and two `ConfigurableApplicationContext`s. Each gets its own `workflow.shard.owner-id`. `eachShardHasOneOwnerAndOnlyThatOwnerAppends` checks a single owner and gap-free `event_id`s. `staleEpochAppendsNothing` steals the lease. `crashedOwnerLosesShardsAfterLeaseExpiryAndSurvivorFinishes` calls `ShardOwnership.crash` and moves `AdjustableClock` past `leased_until`. `gracefulShutdownReleasesShardsImmediately` closes the context and expects the peer to take the shard without waiting out the lease. `nonOwnerAppendsNothingOnLaterPaths` covers completion, timer, signal, cancel, terminate, heartbeat, and retry promotion.

**Follow-up.** `linkedRunsStayOnTheParentShard` and `terminateOfParentOnSharedShardIsOneOwnerAppend` are in the same class. A child whose id would hash elsewhere still stores the parent's `shard_id`.

## Time, without sleeping for the deadline

### 10.7 Why do timeout tests move a `Clock` instead of sleeping?

*Difficulty: easy* · *Type: trade-off*

**Answer.** Activity start-to-close for ORDER is `OrderWorkflow.ACTIVITY_TIMEOUT`, five minutes. Workflow-task timeout defaults to `workflow.workflow-task.timeout-ms` of 10000, and a sticky deadline is 5000. Sleeping those intervals makes the suite slow and sensitive to load. `AdjustableClock` extends `java.time.Clock`, and `advance(Duration)` moves `instant()`. `WorkflowExecutionConfig.clock` is `@ConditionalOnMissingBean(Clock.class)` and otherwise returns `Clock.systemUTC()`. A test that registers `AdjustableClock` replaces the engine clock. `Workflow.sleep` still records a timer whose `fire_at` comes from that clock, never from the worker.

### 10.8 Which tests actually advance the clock, and what do they assert?

*Difficulty: medium* · *Type: implementation*

**Answer.** `WorkflowTimeoutTest` holds a static `AdjustableClock`. `overdueActivityFailsTheWorkflowAndLateSuccessIsDiscarded` advances `ACTIVITY_TIMEOUT.plusMinutes(1)` and expects the step to fail with `TIMED_OUT` so a late success appends nothing. `expiredLeftoverIsNotReinvokedAfterRestart` restarts past `deadline_at` and must not invoke again. `unansweredWorkflowTaskTimesOutAndIsRetriedWithTheNextAttempt` advances `WORKFLOW_TASK_TIMEOUT.plusSeconds(1)`. `TimerSignalQueryTest`, `Phase23LifecycleTest`, `ShardOwnershipTest`, `TaskMatchingTest`, and `SystemIntegrationTest` also construct `AdjustableClock`. Heartbeat deadlines and retry backoff in the Phase 23 class move the same clock. They do not `Thread.sleep` until `fire_at`.

**Follow-up.** `WorkflowAwait` does `Thread.sleep(25)` between repository polls. That sleep is the poll interval, capped by the caller's timeout (often `Duration.ofSeconds(5)` in `WorkflowApiTest`). It is not a stand-in for a five-minute deadline.

### 10.9 A timer row survives a new engine. How is "fires once" proved?

*Difficulty: hard* · *Type: scenario*

**Answer.** `TimerPoller` appends `TIMER_FIRED` once, deletes the `workflow_timer` row, and schedules a workflow task when none is outstanding, only for a stored shard this process owns. `TimerSignalQueryTest` moves `AdjustableClock` past `fire_at` instead of sleeping the duration. A second context on the same database, holding the shard, fires a row that is still there. A context that does not hold the shard must leave the row and must not append `TIMER_FIRED`. Restarting the owner cannot fire it twice because the row is gone after the first append. ORDER itself does not sleep, so these cases use the `TIMER_SIGNAL` type, which exists only when the `test` profile is on.

## Proving the HTTP contract

### 10.10 How does a test prove the 201 body is the admit snapshot?

*Difficulty: medium* · *Type: implementation*

**Answer.** `WorkflowApiTest.postReturnsAdmitSnapshotWhileFirstStubIsBlocked` installs `ActivityBlockHook` on `CreateOrderActivity.NAME` before the POST. The worker blocks inside the stub, so a fast executor cannot finish the saga before the response is written. `assertAdmitSnapshot` requires `status=PENDING`, `version=0`, `currentStep` null, five `PENDING` steps, and `output` null. The test must not accept an already-advanced 201. `postReturnsAdmitSnapshotThenGetReachesCompleted` then polls GET until terminal, with `TERMINAL_TIMEOUT` of 5 seconds: five `COMPLETED` steps in position order, `attempt` 1, `version` 11, `currentStep` `SEND_NOTIFICATION`.

**Follow-up.** JSONB re-serializes input. Tests compare the JSON value, not the raw POST bytes. Row timestamps from PostgreSQL `now()` are not compared to `Instant.now()`.

### 10.11 What does the idempotent POST test have to prove beyond a second 200?

*Difficulty: medium* · *Type: scenario*

**Answer.** `secondPostSameKeyReturnsExistingAndDoesNotRerun` posts the same `idempotencyKey` twice. The second response is 200 with the existing snapshot, and the stub counters must not show a second saga. `AGENTS.md` also requires a concurrent unique-violation test, not only SELECT-then-INSERT. The loser of `uq_workflow_instance_idempotency_key` reloads and must not submit `WorkflowDispatcher`. One instance, one executor submit.

### 10.12 Which HTTP status cases are locked, and which body texts?

*Difficulty: easy* · *Type: implementation*

**Answer.** `validationAndNotFoundAndPayloadTooLarge` covers unknown type and a bad idempotency key as 400, an unknown id as 404, and a body over 64 KB as 413. `apiRoutesRejectMissingAndInvalidCredentials` requires 401 with body `Unauthorized` on `/api/v1/**`, including signals, queries, cancel, and terminate. Health stays open. Error bodies are the generic phrases (`Bad Request`, `Not Found`, `Payload Too Large`). They must not contain SQLSTATE or a stack trace. Requests that should pass send `TestCredentials.AUTHORIZATION`, which is `Bearer test-api-key`, not the Compose demo key.

## Replay and the package boundary

### 10.13 How does a recorded history get replayed without an engine?

*Difficulty: medium* · *Type: implementation*

**Answer.** `worker/src/test/resources/replay/order-completed.json` is a closed happy-path history. `OrderWorkflowReplayTest.recordedHistoryReproducesTheCommands` calls `WorkflowReplayer.replayResource(OrderWorkflowImpl.class, "replay/order-completed.json")` and expects five `SCHEDULE_ACTIVITY` commands in ORDER's order plus `COMPLETE_WORKFLOW` with the `SEND_NOTIFICATION` stub payload. `swappedActivityOrderIsNonDeterministic` replays the same file through `SwappedOrderWorkflow` and expects `NonDeterministicWorkflowException` mentioning `NON_DETERMINISTIC`, `RESERVE_INVENTORY`, and `CREATE_ORDER`. No Postgres is required for that class.

**Follow-up.** The same test reads `OrderWorkflowImpl.class` as ISO-8859-1 and fails if the bytecode contains `currentTimeMillis`, `nanoTime`, `randomUUID`, `java/util/Random`, or `java/time/Instant`. Determinism is checked on the bytes, not only on the command list.

### 10.14 What do the SDK replay tests add beyond ORDER?

*Difficulty: medium* · *Type: implementation*

**Answer.** `workflow-sdk` tests do not boot Spring. `VersionMarkerTest` covers `getVersion`, `DEFAULT_VERSION`, and `UNSUPPORTED_VERSION` detail strings. `TimerSignalReplayTest` replays a timer and a signal to the same commands. `CombinedReplayTest` replays a history that contains a marker and a child. `ReplayModelTest` covers the park-and-command model. `ParentChildReplayTest` and `OrderVersioningTest` on the worker side replay recorded parent and versioned histories through the functions. A history that schedules a different activity first must fail. A marker that is only in the cached prefix still has to sit at its command position when the sticky task is expanded.

### 10.15 What does `WorkflowExecutorPackageTest` actually read?

*Difficulty: hard* · *Type: internals*

**Answer.** `runtimeAndHistoryBytecodeDoNotReferenceTheWorker` lists every `.class` file next to `WorkflowExecutor` and next to `WorkflowHistory`. It requires the names `WorkflowExecutor.class`, `CommandMatcher.class`, `WorkflowHistory.class`, and `WorkflowProjection.class` to be present. Each file is decoded as ISO-8859-1, which is enough to see UTF-8 class-name strings in the constant pool, and must not contain `com/workflowengine/worker`, `com/workflowengine/sdk`, or `activity/stub`. If `src/main/java/.../WorkflowExecutor.java` is readable it also must not contain `com.workflowengine.worker`. This is not ASM. It is a string search on the class bytes. The engine test compile puts the worker on the classpath, so the test is what stops a reference that would still compile.

**Follow-up.** The engine jar does not depend on `workflow-sdk`. A green `mvn -pl engine -am package` with the test skipped would not catch a source import. The package test is the check that has to stay green. `AGENTS.md` says to keep it passing.

### 10.16 `CommandMatcherTest` has no database. What does that say about the matcher?

*Difficulty: easy* · *Type: concept*

**Answer.** `CommandMatcher.match` is a pure function of two lists. The test can build `HistoryEvent`s and `WorkflowCommand`s in memory and assert `Accepted.newCommands` or `Rejected.cause` (`NON_DETERMINISTIC` or `BAD_COMMAND`). It does not prove the append, the fence, or `@Version`. Those live in `WorkflowTaskTest` and `WorkflowExecutionTest`, which run the executor against Testcontainers and expect a rejected task to append `WORKFLOW_TASK_FAILED` plus a retry and nothing for the commands.

## `failAt`, hooks, and shared JVM state

### 10.17 What is `failAt`, and when is it ignored?

*Difficulty: easy* · *Type: implementation*

**Answer.** `FailAt` reads a `failAt` field from workflow input JSON and returns true when it equals the activity name. `FailAtSwitch`, a worker `@Component`, calls `FailAt.setHonor(environment.matchesProfiles("test"))` at startup and `setHonor(false)` on destroy so a later context in the same JVM does not inherit it. `KafkaWorkers.startWorker` passes `--spring.profiles.active=test`. A worker without that profile completes every stub. `failAt` is not a production kill switch. Unknown values succeed all steps.

### 10.18 Which `failAt` cases are required when the executor or the stubs change?

*Difficulty: easy* · *Type: implementation*

**Answer.** `WorkflowApiTest.failAtProcessPaymentViaHttp` ends `COMPENSATED` at version 11. `failAtCreateOrderViaHttp` ends `FAILED` at version 3. `unknownFailAtCompletesViaHttp` completes. The same scenarios exist at the service layer in the execution tests. HTTP tests reset `StubInvocationCounters` and `ActivityBlockHook` in `@BeforeEach` and `@AfterEach`. `OrderChange` is JVM-static and must be cleared the same way when a test deploys `VersionedOrderWorkflow` or `NarrowOrderWorkflow`.

**Follow-up.** `application-test.yml` on the worker adds `timer-signal-workflows` and `timer-signal-activities` to the subscribed queues. That file is how the test profile demonstrates timers. It is not the production `application.yml`, which subscribes to `order-workflows` and `order-activities` only.

### 10.19 Why do blocked stubs live in a static hook?

*Difficulty: medium* · *Type: internals*

**Answer.** The worker runs in the same JVM as the engine test, started by `KafkaWorkers`, so the test can call `ActivityBlockHook.install` and see `CreateOrderActivity.invocationCount`. The hook is not a database column and not an engine feature. `awaitBlocked` gives the test a few seconds to observe that the activity thread has entered `execute`. `release` lets it finish. `WorkflowDurabilityTest` uses that window to open the second JDBC connection. A hook that is not cleared leaks into the next test in the same JVM, which is why `@AfterEach` calls `ActivityBlockHook.clear`.

### 10.20 What does `NonDaemonThreadGuard` catch that an assertion would miss?

*Difficulty: medium* · *Type: internals*

**Answer.** `engine/src/test/resources/junit-platform.properties` sets `junit.jupiter.extensions.autodetection.enabled=true` and includes `com.workflowengine.support.NonDaemonThreadGuard`. The class implements `AfterAllCallback` and fails a test class whose Spring context left project threads running. A context that is closed but leaves the `shard-lease-` thread, a Kafka listener, or the workflow pool as non-daemon threads will hang the Maven JVM after the assertions have passed. The check is process-wide. The JUnit context argument is unused.

**Follow-up.** There is no `junit.jupiter.execution.parallel.enabled` in that properties file. Classes are not configured to run in parallel. Slowness is container startup, not a parallel scheduler.

## Speed, flakes, and privilege tests

### 10.21 Why is the suite slow, and what is the wrong way to speed it up?

*Difficulty: medium* · *Type: trade-off*

**Answer.** Each engine class that needs history starts a `postgres:16` container, and classes that need delivery also start `apache/kafka-native:3.8.1` plus a worker Spring context with its own Postgres. `WorkflowPersistenceTest` javadoc says Flyway must reach version 15, the highest migration present. `docs/production.md` says CI, if it existed, would be one `mvn test` job and would not shard the suite until wall time is why people skip it. Mocking Postgres or the broker would be faster and would drop the commit and redelivery proofs. `@DirtiesContext(classMode = AFTER_CLASS)` on the Spring tests throws the context away so the next class does not reuse a dirty engine.

### 10.22 What flake is the suite trying not to grow?

*Difficulty: medium* · *Type: trade-off*

**Answer.** Fixed sleeps for deadlines, `Instant.now()` compared to `created_at`, and a 201 assertion that races the executor. The replacements are `AdjustableClock`, database timestamps left unchecked against the JVM clock, and a blocked first stub. Poll timeouts stay short (`Duration.ofSeconds(5)` on the HTTP happy path, 10 seconds in the durability restart). `docs/production.md` says a flaky timing assertion gets a longer poll, not a retry of the whole suite. Static stub state is reset because the worker and the test share a JVM. `OrderWorkflowImpl` must not read a clock, or replay tests fail on the bytecode check as well as on the commands.

### 10.23 How do the privilege tests differ from every other Postgres test?

*Difficulty: hard* · *Type: implementation*

**Answer.** `RuntimeRolePrivilegeTest` and `WorkerRuntimeRolePrivilegeTest` create `workflow_migrator` / `workflow_runtime` and `worker_migrator` / `worker_runtime`, run Flyway as the migrator, and assert `CREATE TABLE` fails for the runtime role. The engine test also inserts, updates, and deletes `visibility_task`, `workflow_visibility`, `shard_lease`, `task_attempt`, `workflow_sticky`, `workflow_timer`, and `activity_retry` as `workflow_runtime`, and updates the child and continue-as-new columns. Other tests use the container superuser and do not depend on Compose init. `V14`'s revoke is skipped when the role does not exist, which is why those other tests still migrate.

**Follow-up.** The worker test's current Flyway version is 3. It checks DML on `activity_completion` including `task_token` and `error_type`. It does not revoke `worker_runtime` on `flyway_schema_history`, because no worker migration does that either.

### 10.24 What does an activity-idempotency test restart?

*Difficulty: medium* · *Type: scenario*

**Answer.** `ActivityIdempotencyTest.secondDeliveryPublishesTheStoredResultWithoutExecuting` delivers the same task twice against Testcontainers Kafka and expects the stub counter to stay put while the stored `ActivityCompletion` is published again. `restartedWorkerReplaysTheStoredResult` closes the worker and starts another against the same worker database. The correlation key is `(workflowId, stepName, attempt)` in `ActivityIdempotencyStore`. The engine-side token check is a different test: a completion without the live token appends nothing (`WorkflowTaskTest` and the matching tests).

## What the suite does not claim

### 10.25 Which workflow types exist only so tests can reach a path ORDER never takes?

*Difficulty: medium* · *Type: concept*

**Answer.** `TimerSignalWorkflowConfiguration` and `ProbeWorkflowConfiguration` are `@Profile("test")` and live in engine main sources, so a process with `spring.profiles.active=test` admits them and a process without that profile does not. Probe type strings are `PARENT_CHILD`, `CHILD_ECHO`, `CONTINUE_RUN`, `SIGNAL_CONTINUE`, `TIMER_CONTINUE`, and `HOLD_CONTINUE`. `TIMER_SIGNAL` schedules no activities, which is how tests show that the first workflow-task completion still moves `PENDING` to `RUNNING` at version 1. They must not change ORDER's terminal versions of 11, 3, and 11. The worker subscribes to `timer-signal-workflows` only from `application-test.yml`.

### 10.26 What behavior has no test because the feature is not built?

*Difficulty: easy* · *Type: concept*

**Answer.** Namespaces, retention, archival, Kafka SASL, and a second Compose replica are design-only in `docs/production.md`. There is no test that a namespace column isolates rows, no test that a sweeper deletes history, and no test that a broker rejects a PLAINTEXT client. `mvn test` does not run `docker compose` and does not start Caddy, so certificate expiry and "port 8080 is unpublished" are not JUnit assertions. Search attributes and cron schedules are not in the schema, so nothing asserts them. There is no `.github` workflow that could be red.

### 10.27 `VisibilityIndexerTest` is not an HTTP test. What invariant does it hold?

*Difficulty: hard* · *Type: internals*

**Answer.** The indexer runs off the request thread and only drains `visibility_task` rows for shards this process holds. A redelivered or older task must not duplicate `workflow_visibility` or move it backward: there is no high-water table, and an older `event_id` does not overwrite a newer row. The list can lag, so HTTP tests poll `GET /api/v1/workflows` until it catches up. The list omits input, output, and the idempotency key. `pageSize` is 1..100, default `VisibilityQuery.DEFAULT_PAGE_SIZE` of 100. A bad token is 400. `@Version` on the instance stays 11 / 3 / 11 because the task insert is in `beforeCommit` and is not a second version bump. `ShardOwnershipTest.eachServerIndexesOnlyVisibilityTasksForShardsItHolds` is the two-context form of the same rule.

### 10.28 How are cancel and heartbeat proved without a five-minute sleep?

*Difficulty: medium* · *Type: scenario*

**Answer.** `Phase23LifecycleTest` uses `AdjustableClock` and `ActivityBlockHook`. Cancel after a completed activity must compensate and end `CANCELED`. A second cancel while the request is pending is 200 and appends nothing. Terminate reaches `TERMINATED` before the blocked activity returns, the late result appends nothing, pending timers are deleted, and a `WAITING` retry is not published. A heartbeat that stops fails with `HEARTBEAT_TIMEOUT` after the clock passes the heartbeat deadline. A non-owner does not record a heartbeat and does not promote a `WAITING` `activity_retry` row. ORDER sends no retry policy, so these cases are probe or test activities, and the ORDER version counts stay 11 / 3 / 11.

**Follow-up.** A retry policy that fails twice then succeeds writes one `ACTIVITY_COMPLETED` with `attempt` 3 and no `ACTIVITY_FAILED`. The server records the final attempt, not the waits. The backoff is asserted by moving the clock, not by sleeping the policy.

### 10.29 What does a child-workflow test have to show about restarts?

*Difficulty: hard* · *Type: scenario*

**Answer.** `ChildWorkflowTest` starts a parent, lets the child exist, and restarts the engine against the same database. Exactly one child must remain. The parent receives the child's result and both histories link. A child failure is catchable (`ChildWorkflowFailure`). Five continue-as-new steps produce six runs whose histories stay short. A signal that causes continue-as-new stays on the closed run. An unfired timer in that completion is deleted and is not on the new run. A child whose id would hash onto another shard stores the parent's shard and is appended only by that owner. `ParentChildReplayTest` replays a recorded parent history to the same commands.

### 10.30 Why is there no `engine/src/test/resources/application.yml`?

*Difficulty: medium* · *Type: trade-off*

**Answer.** A second file of that name would hide `engine/src/main/resources/application.yml`, including the Kafka `JacksonJsonSerializer` and the empty `workflow.auth.api-keys` default. Tests pass properties on `@SpringBootTest`, `@DynamicPropertySource`, or `SpringApplicationBuilder` arguments. `TestApiKeyEnvironmentPostProcessor` installs the test key so the filter's fail-closed constructor succeeds. Auth tests that want a missing key construct `ApiKeyAuthFilter` with an empty list, or omit the header, rather than shipping a second YAML that the whole module would inherit.

### 10.31 `WorkflowApiTest` uses MockMvc. What does `SystemIntegrationTest` add?

*Difficulty: easy* · *Type: implementation*

**Answer.** `SystemIntegrationTest` starts a real engine web process and calls it with `java.net.http.HttpClient`, sending `TestCredentials.AUTHORIZATION`. Postgres and Kafka are Testcontainers, and the worker is the production process in the same JVM. The class javadoc limits the story to Phase 14's shape: every ORDER decision is a workflow task the worker answers by replaying history. Tests poll GET. They do not pass `?wait=`. `TERMINAL_TIMEOUT` here is 8 seconds. Health stays unauthenticated. MockMvc never binds a socket. This class does.

### 10.32 Why does the worker need a test that the process stays up?

*Difficulty: medium* · *Type: internals*

**Answer.** `worker` `application.yml` sets `spring.main.web-application-type` to `none`. There is no Tomcat thread to keep the JVM alive. `WorkerProcessStaysUpTest.listenerThreadsAreNonDaemonSoTheProcessStaysUp` calls `SpringApplication.run(WorkerApplication.class, ...)` against Testcontainers Kafka (`apache/kafka-native:3.8.1`) and `postgres:16`, then asserts the web application type is `none` and that listener threads are non-daemon while the context is up. Daemon listeners would let the JVM exit and the shutdown hook stop the consumers. The test closes the context before the broker so the test JVM itself can exit.

### 10.33 `StickyHistoryCacheTest` never starts Kafka. What can it still prove?

*Difficulty: easy* · *Type: implementation*

**Answer.** `extendHitsOnlyWhenTheSuffixContinuesTheCache` builds `new StickyHistoryCache(10)`, `put`s events 1 and 2, and expects `extend` of events 3 and 4 to return the four-event list. A different run id, a gap at event 9, and a non-contiguous event 3 are empty. The class javadoc also covers dropping the eldest execution past capacity. Those are the LRU and the contiguous-suffix rules. The engine's redirect onto the normal queue is a different test, in the shard and matching classes, because it needs a fenced transaction.

### 10.34 A completion arrives without the live task token. Which layer asserts "append nothing"?

*Difficulty: medium* · *Type: scenario*

**Answer.** `TaskMatchingTest` and `WorkflowTaskTest` run the engine against Postgres. The completion is applied only when `task_attempt` has that token for the outstanding attempt. An unknown, stale, or reused token is discarded. The INFO line uses `reason=token` and does not log the token. The worker-side store is a different key: `(workflowId, stepName, attempt)` in the worker database. Both have to hold. A worker that republishes a stored result still has to present the token the engine minted, or the engine appends nothing and the saga stalls until timeout or recovery.

**Follow-up.** Token minting runs inside the fenced transaction, not in the caller's dirty transaction before the fence. A stale owner mints nothing. `ShardOwnershipTest.nonOwnerAppendsNothingOnLaterPaths` includes that path.

### 10.35 Which assertions pin the numbers 11, 3, and 11?

*Difficulty: easy* · *Type: implementation*

**Answer.** Happy-path terminal `@Version` is 11. `failAt=CREATE_ORDER` ends `FAILED` at 3. `failAt=PROCESS_PAYMENT` ends `COMPENSATED` at 11. `WorkflowApiTest`, `WorkflowDurabilityTest`, and `WorkflowExecutionTest` assert these. A test-only type that completes with no activities is allowed to sit at version 1 after the first workflow task moves `PENDING` to `RUNNING`. That must not be used as the ORDER assertion. Visibility indexing must not add a twelfth bump. A marker on `VersionedOrderWorkflow` is appended in the same workflow-task completion, so a versioned ORDER run is still version 11.

### 10.36 How does a test show that a query appends nothing?

*Difficulty: medium* · *Type: scenario*

**Answer.** `TimerSignalQueryTest` counts `workflow_event` rows, sends `POST /api/v1/workflows/{id}/queries/{name}`, and expects the count to be unchanged. The body is `{"result":...}` when a worker answers. No answer within `workflow.query.timeout-ms` (default 3000 in `application.yml`; a test may set a shorter one) is 504. A publish failure is 503. The call takes no shard lease, so a second engine context may serve it. A query of a parent whose child is still running answers from that replay. Query handlers must not call `Workflow`. A test that only checks HTTP 200 and skips the event count would miss an accidental append.

### 10.37 What does `@DirtiesContext` buy, and what does it cost?

*Difficulty: medium* · *Type: trade-off*

**Answer.** `WorkflowApiTest` and `WorkflowPersistenceTest` use `@DirtiesContext(classMode = AFTER_CLASS)`. The Spring context is closed when the class finishes, so the next class does not see its Kafka groups, shard leases, or static-looking beans. The cost is another context startup and another pair of containers for the next class. Classes that build `SpringApplicationBuilder` by hand close the context in a `finally` block instead. Sharing one context across the whole module would be faster and would leak owner ids, consumer groups, and `failAt` honor flags.

### 10.38 The suite is green. Which production failure is still untested?

*Difficulty: hard* · *Type: trade-off*

**Answer.** A green `mvn test` does not start Caddy, does not check certificate SAN validation, and does not run two engines inside Compose. It does not revoke `worker_runtime` on the worker Flyway history table. It does not exercise Kafka SASL. It does not delete old history. It does not prove a rolling deploy of two worker binaries on one sticky queue, beyond the replay tests' single-JVM `OrderChange` hook. `OrderChange` swaps the function inside one process. It is not two operating-system processes with two versions of the jar. That gap is why version-marker tests replay a recorded JSON file through a second class, which is necessary and still not a deploy.

**Follow-up.** `NonDaemonThreadGuard` fails the class if project threads outlive it. It does not fail a Compose `docker compose up` that leaves a container running. The test JVM and the laptop stack are different lifetimes.

### 10.39 How should a new invariant be tested, according to the repo rules?

*Difficulty: easy* · *Type: concept*

**Answer.** `AGENTS.md` says new behavior needs a test that would fail if the invariant were broken, and that the feature has to be testable locally with Maven and Testcontainers. State-machine changes use Postgres, not a mock. Delivery changes use a real broker. Deadline changes move `AdjustableClock`. HTTP changes send `TestCredentials.AUTHORIZATION` and pin status codes and generic bodies. Replay changes add or extend a JSON history under test resources and expect `WorkflowReplayer` to reproduce the commands. The package test stays green. There is no CI requirement in Phase 1. Local green is the gate.

### 10.40 A test sleeps for two seconds "to be safe" after POST. Why is that a review comment?

*Difficulty: medium* · *Type: trade-off*

**Answer.** The 201 body must be proved while the first stub is blocked, not after a sleep that happens to be longer than the saga on the author's laptop. Terminal state is `WorkflowAwait` or a poll of GET with a timeout of about 5 seconds, and the assertion is on status, version, and step order. A sleep that is too short flakes under load. A sleep that is too long hides a saga that never completes until the job times out. Deadlines are clock advances. The 25 ms sleep inside `WorkflowAwait` is the poll step, and it gives up at the caller's timeout with an `AssertionError`.

### 10.41 Where do version-marker tests draw the line between worker and SDK?

*Difficulty: hard* · *Type: implementation*

**Answer.** `VersionMarkerTest` in `workflow-sdk` calls the runtime directly and expects strings such as `UNSUPPORTED_VERSION: changeId=add-step version=1 supported=[2,2]` and the `DEFAULT_VERSION` case `version=-1`. `OrderVersioningTest` drives `OrderChange` and `OrderWorkflowDecider`: a v1 history replays on the versioned function without a marker and keeps shipment then notification; a new execution records `MARKER_RECORDED` for `order-notify-before-ship` at version 1 and notifies first, still at instance `@Version` 11. Removing `getVersion` while history has the marker fails the task `NON_DETERMINISTIC` and leaves the execution open. The engine test `WorkflowTaskTest` checks the stored event's error equals `WorkflowExecutor.UNSUPPORTED_VERSION` and that the detail text matches.

### 10.42 How many test classes is this, and what is the one command?

*Difficulty: easy* · *Type: concept*

**Answer.** The tree has 32 `*Test.java` files outside `target/`: eight in `worker`, four in `workflow-sdk`, and the rest in `engine` (web, runtime, persistence, visibility, matching, and `SystemIntegrationTest`). The command is `mvn test` from the aggregator. `mvn -pl engine -am test` builds dependencies and runs the engine module. It does not run the worker module's tests unless that module is included. `docs/production.md` says a future CI job would run `mvn test` with Docker available and would not run `docker compose`. Until that job exists, a reviewer's laptop is the only place the 32 classes run.
