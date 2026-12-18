# 3. Spring Boot internals

How this repository uses Spring Boot 4.1.1: the BOM, the servlet stack, transactions, JPA, Kafka listeners, filters, and the test context. Answers name the class or property in this tree. Items `docs/production.md` marks as not built (namespaces, retention, archival, CI, Kafka SASL, Compose replicas above 1, Phase 11 metrics) stay not built.

## Boot 4.1 dependency model

### 3.1 Why does the parent POM import `spring-boot-dependencies` instead of inheriting `spring-boot-starter-parent`?

*Difficulty: easy* · *Type: trade-off*

**Answer.** The aggregator `distributed-workflow-engine` is itself the parent of `engine`, `worker`, `workflow-sdk`, and `engine-api`. A module can have only one Maven parent, so Boot 4.1.1 enters through a BOM import (`spring-boot-dependencies`, `type` `pom`, `scope` `import`) in the root `pom.xml`. The starter parent would also have dragged in plugin defaults this build does not want on `engine-api`. `pluginManagement` sets `maven-compiler-plugin` 3.14.0 to `maven.compiler.release` 21 and sets `spring-boot-maven-plugin` to `<skip>true</skip>` so reactor CLI goals do not repackage the JDK-only module. `engine` and `worker` override `<skip>false</skip>` and name their main classes.

**Follow-up.** What do you lose by not using the starter parent? Its resource filtering, the default repackage execution, and the parent’s compiler plugin wiring. This repo sets those by hand: only `engine` and `worker` run the `repackage` goal, and Lombok is an annotation-processor path plus a plugin exclude so it is not inside the fat jar.

### 3.2 Why `spring-boot-starter-webmvc` and not `spring-boot-starter-web`?

*Difficulty: easy* · *Type: trade-off*

**Answer.** Boot 4 splits the old web starter. `engine/pom.xml` depends on `spring-boot-starter-webmvc` (servlet MVC) and a separate `spring-boot-starter-jackson`. The worker does not depend on either web starter: `worker` `application.yml` sets `spring.main.web-application-type: none`. There is no WebFlux stack and no second HTTP library. Tests use `spring-boot-starter-webmvc-test`, not a generic web test starter.

### 3.3 What does `spring-boot-starter-flyway` actually run here, and what is the current schema version?

*Difficulty: medium* · *Type: implementation*

**Answer.** Both processes enable Flyway. The engine uses the default location `classpath:db/migration`. The worker sets `spring.flyway.locations: classpath:db/worker`. `flyway-database-postgresql` is a runtime dependency so the Postgres support module is on the classpath. Engine scripts present are `V1` through `V7`, `V9`, and `V11` through `V15` (no `V8`, no `V10`). The highest version is 15 (`V15__cancel_heartbeat_retry.sql`). User and password are left unset in YAML so a test context migrates as the datasource user. Compose and the host run set `SPRING_FLYWAY_USER` to `workflow_migrator` or `worker_migrator`. Hibernate is not the schema owner: `spring.jpa.hibernate.ddl-auto=none` on both apps.

**Follow-up.** Why can the version number be 15 when two integers are missing? Flyway orders the versions that exist. A gap is not a pending migration. `V14` only revokes `workflow_runtime` on `flyway_schema_history` when that role exists.

### 3.4 How does `@ServiceConnection` wire Postgres in tests, and what does it not wire?

*Difficulty: medium* · *Type: implementation*

**Answer.** `WorkflowApiTest` declares `@Container @ServiceConnection static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16")`, importing `org.testcontainers.postgresql.PostgreSQLContainer` and `org.springframework.boot.testcontainers.service.connection.ServiceConnection`. Boot reads the container’s JDBC URL, username, and password into the test `DataSource`. Kafka is not a service connection in that class: `@DynamicPropertySource` sets `spring.kafka.bootstrap-servers` from a `KafkaContainer`. There is no second `application.yml` under `engine/src/test/resources`, so the main Kafka JSON serializer config stays visible.

**Follow-up.** Why a static container field? JUnit Jupiter and Testcontainers start it once for the class, and Spring’s context cache can reuse the same broker and database coordinates. `@DirtiesContext(classMode = AFTER_CLASS)` then throws that context away so listener threads do not outlive the containers. See `NonDaemonThreadGuard`.

### 3.5 Where is Jackson 3, and where is Jackson 2 forbidden?

*Difficulty: easy* · *Type: concept*

**Answer.** Application code and tests import `tools.jackson.*` (`JsonNode`, `ObjectMapper`, `JsonMapper`). Kafka values use Spring Kafka’s `JacksonJsonSerializer` and `JacksonJsonDeserializer`, not the deprecated Jackson 2 `JsonSerializer` / `JsonDeserializer`. A repo search shows no `com.fasterxml.jackson.databind` import. `engine-api` has no Jackson dependency at all: payloads cross the wire as `String`. `workflow-sdk` depends on `tools.jackson.core:jackson-databind` directly because it is not a Boot application. If a Jackson annotation were added, the project rule is to keep it on `com.fasterxml.jackson.annotation`.

## Auto-configuration and the application context

### 3.6 What does `WorkflowEngineApplication` component-scan, and why is the list explicit?

*Difficulty: medium* · *Type: implementation*

**Answer.** `@SpringBootApplication(scanBasePackages = { ... })` lists `application`, `config`, `definition`, `domain`, `history`, `matching`, `persistence`, `runtime`, `shard`, `timer`, `visibility`, and `web`. The class sits in `com.workflowengine`. The default scan would include every subpackage, and engine tests put the worker jar on the classpath. An explicit list keeps `com.workflowengine.worker` out of the engine context so `activity_completion` is not mapped onto the engine datasource. `WorkerApplication` scans only `com.workflowengine.worker`.

**Follow-up.** Startup failure (Postgres, Kafka, or Flyway) is a JVM exit from `SpringApplication.run`, not an HTTP status. The process never reaches `RestExceptionHandler`.

### 3.7 Why is `com.workflowengine.shard` on `@EntityScan` but not on `@EnableJpaRepositories`?

*Difficulty: medium* · *Type: implementation*

**Answer.** `@EntityScan` includes `persistence`, `history`, `matching`, `shard`, `timer`, and `visibility`, so `ShardLeaseEntity` is a managed type. `@EnableJpaRepositories` omits `shard`. That package has no Spring Data interface. `ShardOwnership` loads the row with `entityManager.find(ShardLeaseEntity.class, shard, LockModeType.PESSIMISTIC_WRITE)`. Adding a repository there would not change the fence, and scanning `worker` would bind the wrong database.

### 3.8 What does `@ConditionalOnMissingBean(Clock.class)` change?

*Difficulty: easy* · *Type: concept*

**Answer.** `WorkflowExecutionConfig.clock()` returns `Clock.systemUTC()` only when no other `Clock` bean exists. Tests register one first (`generic.registerBean("clock", Clock.class, () -> clock)` in `WorkflowTimeoutTest.startContext`) so `AdjustableClock` wins and deadlines move without `Thread.sleep`. The condition matches the type, not the bean name. `WorkflowExecutor`, `TimeoutPoller`, `TimerPoller`, and `ShardOwnership` all inject that same `Clock`.

### 3.9 When does the `TIMER_SIGNAL` bean exist?

*Difficulty: medium* · *Type: implementation*

**Answer.** `TimerSignalWorkflowConfiguration` is `@Configuration @Profile("test")` in main sources, and its `@Bean` method `timerSignalWorkflow()` registers type `TIMER_SIGNAL` at definition version 1 with empty `steps()`. A packaged engine admits that type only when `spring.profiles.active` includes `test`. Without the profile the type is unknown and `StartWorkflowService.validate` throws `InvalidStartWorkflowException` (HTTP 400). `ProbeWorkflowConfiguration` is the same pattern for `PARENT_CHILD`, `CHILD_ECHO`, `CONTINUE_RUN`, `SIGNAL_CONTINUE`, `TIMER_CONTINUE`, and `HOLD_CONTINUE`. The worker’s `application-test.yml` adds the `timer-signal-*` queues. `failAt` is honored only on that same profile.

**Follow-up.** Why is the configuration not under `src/test`? A deployed process with the profile active must see the class. `TimerSignalTestConfig` is a `@TestConfiguration` (not component-scanned) for tests that do not turn the profile on. Loading both registers the type twice and the registry rejects the duplicate.

### 3.10 How is an `EnvironmentPostProcessor` different from a `@Component`?

*Difficulty: medium* · *Type: concept*

**Answer.** It runs while the `Environment` is assembled, before bean instantiation, so it cannot `@Autowired` anything. `ShardOwnerEnvironmentPostProcessor` and `TestApiKeyEnvironmentPostProcessor` implement `EnvironmentPostProcessor` and `Ordered`, and both return `Ordered.LOWEST_PRECEDENCE` so they run after config-data loading. Registration is `META-INF/spring.factories` under the key `org.springframework.boot.EnvironmentPostProcessor`. The main file lists the shard processor. The test file lists the API-key processor. Spring merges factory files from the whole classpath. Neither type is a bean.

**Follow-up.** What fails if the main factory file is missing? `application.yml` leaves `workflow.shard.owner-id: ${random.uuid}`. That placeholder is re-resolved on every lookup, so the lease owner and the Kafka group ids become different UUIDs. The processor’s own Javadoc says that is the failure mode.

### 3.11 What does `ShardOwnerEnvironmentPostProcessor` pin, and what does it leave alone?

*Difficulty: hard* · *Type: internals*

**Answer.** `postProcessEnvironment` reads `workflow.shard.owner-id`. A blank value becomes `UUID.randomUUID()`. It then `addFirst`s a `MapPropertySource` named `shardOwner` with that id, `spring.kafka.consumer.group-id` = `workflow-engine-` + id, `workflow.dispatch.workflow-task-results-group` = `workflow-engine-workflow-tasks-` + id, and `workflow.dispatch.heartbeat-group` = `workflow-engine-heartbeats-` + id. A command-line `--workflow.shard.owner-id` is already in the environment when this runs, so it wins the read and the groups are derived from it. `workflow.dispatch.query-results-group` is not rewritten here. The YAML value `workflow-engine-query-results-${workflow.shard.owner-id}` stays stable only because later lookups see the pinned owner id.

**Follow-up.** Why `addFirst` rather than `addLast`? Property sources are searched first to last. The new source must beat both `application.yml` and a second resolution of `random.uuid`. `TestApiKeyEnvironmentPostProcessor` uses the same trick for `workflow.auth.api-keys`.

### 3.12 Why is the test API key not in `src/test/resources/application.yml`?

*Difficulty: medium* · *Type: trade-off*

**Answer.** Classpath search returns one `application.yml`. A test file of that name would hide `engine/src/main/resources/application.yml`, including `JacksonJsonSerializer` and the topic names. `TestApiKeyEnvironmentPostProcessor` puts a `MapPropertySource` named `testApiKey` first, mapping `workflow.auth.api-keys` to `TestCredentials.API_KEY`. That value is a fixture, not a deploy secret. HTTP tests send `TestCredentials.AUTHORIZATION`. Empty keys still fail `ApiKeyAuthFilter`’s constructor in a context that does not load this processor.

## Bean scopes, injection, and proxies

### 3.13 What is the scope of `StartWorkflowService`, and what state may it hold?

*Difficulty: easy* · *Type: concept*

**Answer.** `@Service` is a singleton. The class holds repositories, the dispatcher, and one `TransactionTemplate`. It holds no per-request fields. Many Tomcat threads may call `start`. Concurrent admits with the same key serialize on `uq_workflow_instance_idempotency_key`, not on a lock inside the bean. Only the INSERT winner calls `WorkflowDispatcher.submit`.

### 3.14 Why does `StartWorkflowService` have a handwritten constructor instead of `@RequiredArgsConstructor`?

*Difficulty: medium* · *Type: implementation*

**Answer.** The constructor takes `PlatformTransactionManager` and assigns `this.transactionTemplate = new TransactionTemplate(transactionManager)`. Lombok would not build that wrapper. The same pattern is on `WorkflowExecutor`, `ShardOwnership`, `VisibilityIndexer`, and the worker’s `ActivityIdempotencyStore`. Other collaborators use constructor injection only: no field `@Autowired`, no setter injection. `ApiKeyAuthFilter` is the exception that puts `@Autowired` on its public constructor, because a second package-private constructor exists for tests and Spring would otherwise see two candidates.

**Follow-up.** What is the default propagation of that `TransactionTemplate`? `Propagation.REQUIRED` and `Isolation.DEFAULT`. Nothing in this repo calls `setPropagationBehavior` or `setIsolationLevel`.

### 3.15 What goes wrong if `start` is annotated `@Transactional` instead of using the template?

*Difficulty: hard* · *Type: trade-off*

**Answer.** `dispatcher.submit` is deliberately after `transactionTemplate.execute` returns, so the admit transaction has committed before a `workflow-` thread runs. A `@Transactional` `start` that also submitted would hold the connection across handoff and could let the executor observe uncommitted rows. The other break is the unique-key catch. `DataIntegrityViolationException` marks the transaction rollback-only. Catching it inside the same `@Transactional` method does not clear that flag, so the reload of the existing row cannot commit. The catch sits outside `execute`, after Spring has already rolled the insert back. The Javadoc says the template exists so admit is not a class-level `@Transactional` around invoke.

**Follow-up.** The returned snapshot is the in-memory admit aggregate (`PENDING`, `version` 0). The method must not reload after submit. A fast executor must not change the HTTP 201 body.

### 3.16 Why does self-invocation matter for `@Transactional`, and where does this project avoid it?

*Difficulty: hard* · *Type: internals*

**Answer.** Spring’s transaction interceptor sits on the proxy (Boot’s default is class-based proxies, `spring.aop.proxy-target-class=true`). A call from one method of a bean to another method of the same bean does not enter the proxy, so `@Transactional` on the callee is ignored. `WorkflowExecutor` has no class-level `@Transactional`. Each unit of work is `tx.execute(...)`. Inside that callback it calls other beans: `WorkflowHistory.append`, `TaskAttempts`, `ActivityRetries`, and `LinkedExecutions`, whose methods are `@Transactional(propagation = Propagation.MANDATORY)`. Those calls cross a proxy and join the template’s transaction. A direct self-call would neither join nor reject.

**Follow-up.** What does `MANDATORY` throw when there is no transaction? `IllegalTransactionStateException`, before any insert. That is the guard against an append that commits on its own, outside the shard fence and the instance lock the caller took.

### 3.17 Which methods are `MANDATORY`, and which open their own read-only transaction?

*Difficulty: medium* · *Type: implementation*

**Answer.** `WorkflowHistory.append`, `persist`, and `databaseNow` are `MANDATORY`. So are the mutators on `TaskAttempts`, `ActivityRetries`, and `LinkedExecutions`. `WorkflowHistory.read` and `readApi`, and `VisibilityQuery`, are `@Transactional(readOnly = true)` and may start a transaction. Read-only tells Hibernate it can skip dirty checking. Those methods must not append. A query of a running workflow does not take a shard lease and does not go through `append`.

## Transactions

### 3.18 What isolation do append transactions use, and why not `SERIALIZABLE`?

*Difficulty: hard* · *Type: trade-off*

**Answer.** No `@Transactional` and no `TransactionTemplate` sets an isolation. Spring’s `Isolation.DEFAULT` leaves PostgreSQL at `READ COMMITTED`. Two transactions can both see a committed row and both try to update it. This project closes that race with `LockModeType.PESSIMISTIC_WRITE` (`SELECT … FOR UPDATE`) on `workflow_instance` and on `shard_lease`, with the unique index `uq_workflow_instance_idempotency_key`, and with JPA `@Version` on `WorkflowInstanceEntity.version`. `SERIALIZABLE` would turn those same writes into serialization failures. Nothing here retries `40001`. The row lock is held until the append transaction commits, which is the critical section `ShardOwnership.fence` documents.

**Follow-up.** `shard_lease.epoch` is not `@Version`. It is a fencing token incremented in Java when a process acquires, steals, or releases a shard. A stale owner fails the fence check and writes zero events.

### 3.19 What are the rollback rules, and where does a checked exception show up?

*Difficulty: medium* · *Type: concept*

**Answer.** The default rule, for both `@Transactional` and `TransactionTemplate`, is rollback on `RuntimeException` and `Error`, commit on a checked exception. This repo sets no `rollbackFor` and no `noRollbackFor`. `Activity.execute` is not allowed to throw checked exceptions. The invoker converts stub failures into an `ActivityResult`. `DataIntegrityViolationException` is unchecked, so the admit template rolls back and `start` can catch it outside the transaction. A checked exception escaping a template callback would commit unless the code wrapped it.

### 3.20 Why does the visibility task insert in `beforeCommit` instead of next to the history insert?

*Difficulty: hard* · *Type: internals*

**Answer.** `VisibilityTaskWriter.enqueue` does not insert. It stores a `PendingTask` (client `UUID` id, shard, last event id, status) in a list bound with `TransactionSynchronizationManager.bindResource`, and registers `EnqueueSynchronization` once. `beforeCommit` calls `insertPending` when `readOnly` is false, `persist`s one `VisibilityTaskEntity`, and `entityManager.flush()`. `afterCompletion` unbinds the list on any outcome. Inserting while the instance is still dirty would auto-flush that row once per event and increment `@Version` more than once. The task’s id is client-generated so the insert itself is not another version bump of the instance. A rejected fence throws before commit, so the synchronization either does not insert or rolls back with the history. A committed event is not left without its task: a failed insert fails the append.

**Follow-up.** Why not `afterCommit`? `afterCommit` runs after the database commit. A failure there cannot roll the history back, which is the opposite of the crash rule this writer documents. `WorkflowExecutor.afterCommit` is a different mechanism, covered next.

### 3.21 `WorkflowExecutor.afterCommit` is not `TransactionSynchronization.afterCommit`. What is it?

*Difficulty: hard* · *Type: deep-dive*

**Answer.** It is a private method. `onWorkflowTaskCompleted`, `onActivityResult`, and `timeoutIfDue` call `tx.execute(...)` and, only if that returns, call `afterCommit(workflowId, dispatch)`. `TransactionTemplate.execute` commits before it returns, so the publish runs after the scheduling transaction. The method publishes activity tasks and workflow tasks. A `RuntimeException` from the publisher is logged with `workflowId` and does not append. The outstanding row stays for `RecoveryScanner`. Publishing inside the transaction would emit a task for a state that might still roll back. If `execute` throws `ShardNotOwnedException` or a database exception, this method is not called.

**Follow-up.** A true `afterCommit` callback also cannot roll back, and an exception there is not a transaction failure. The private method is used so each publish is caught on its own and a broker error does not look like a failed append. Kafka is transport. Postgres is the source of truth.

### 3.22 Why `saveAndFlush` on admit, and how is the unique-key race recognized?

*Difficulty: medium* · *Type: implementation*

**Answer.** `StartWorkflowService.insert` calls `instances.saveAndFlush(instance)` before `history.persist` and `taskAttempts.mintWorkflow`. The flush sends the INSERT before the callback returns, so a concurrent duplicate key becomes `DataIntegrityViolationException` inside `execute`. `isIdempotencyKeyViolation` returns true only when `getMostSpecificCause().getMessage()` contains `uq_workflow_instance_idempotency_key`. Other integrity errors are rethrown. The loser reloads by `findByIdempotencyKey` and returns `AdmissionResult` with `created = false`, and does not `submit`. The events are applied to the new row before that single insert, so the admit row is written at `version` 0.

## Spring Data JPA and Hibernate

### 3.23 When does Hibernate flush, and why does `databaseNow` have to run first?

*Difficulty: medium* · *Type: internals*

**Answer.** The persistence context is transaction-scoped. The default flush mode is `AUTO`: a query flushes dirty entities first so the database sees them. `WorkflowHistory.databaseNow` runs `select now()` and the Javadoc says to call it before changing entities, so that flush does not write a half-applied projection. `VisibilityTaskWriter.insertPending` then calls `entityManager.flush()` from `beforeCommit` so the visibility rows and the history commit together. After `TransactionTemplate.execute` returns, the context is closed and the `WorkflowInstanceEntity` is detached.

**Follow-up.** `StartWorkflowService` builds the HTTP snapshot from that detached object. A setter after commit does not write. A reload might already show `RUNNING` if the first workflow task completed. The 201 body must stay the admit snapshot.

### 3.24 What does `@Version` increment, and what does it not?

*Difficulty: medium* · *Type: implementation*

**Answer.** `WorkflowInstanceEntity.version` is the only `@Version` column. Hibernate adds it to the `UPDATE` `WHERE` clause and increments it when the dirty row is flushed. Every append changes `last_event_id`, so the row is dirty and the version rises by one per append transaction. Do not also write `version = version + 1` in SQL or in a `@Modifying` query. `shard_lease.epoch` is a plain `long` updated by `ShardOwnership`. `ActivityCompletionEntity` on the worker has no `@Version`. The visibility insert uses a client-generated id and is deferred so it does not add a second increment. No production class catches `OptimisticLockException` or `ObjectOptimisticLockingFailureException` by name.

**Follow-up.** On the Kafka listener, `onWorkflowTaskCompleted` lets a conflict propagate so the container retries the record. `run` catches `RuntimeException`, logs `workflowId`, and returns. `timeoutIfDue` logs `reason=timeout` and then still calls `republishWorkflowTaskIfNeeded` on that same invocation. The client of `POST` does not see that failure.

### 3.25 What SQL does `PESSIMISTIC_WRITE` become, and in what order are parent and child locked?

*Difficulty: hard* · *Type: implementation*

**Answer.** `entityManager.find(type, id, LockModeType.PESSIMISTIC_WRITE)` and `entityManager.lock(entity, LockModeType.PESSIMISTIC_WRITE)` are `SELECT … FOR UPDATE` on PostgreSQL. `WorkflowExecutor.lockForDecision` fences the stored shard first, loads the row, then locks the smaller UUID first when `parent_workflow_id` is set: if `parentId.compareTo(workflowId) < 0` the parent is locked before `entityManager.lock(self, …)`. The other order locks self, then the parent. Parent and child share the parent’s stored shard, so one fence covers both rows. `ShardOwnership.fence` holds the `shard_lease` row lock until the same transaction commits.

**Follow-up.** A missing or closed execution returns null and appends nothing. The lock is not a substitute for the epoch check. A stale owner fails `fence` before it takes the instance lock.

### 3.26 Which timestamps are `@Generated`, and which are the engine clock?

*Difficulty: medium* · *Type: implementation*

**Answer.** `WorkflowInstanceEntity.createdAt` is `@Generated(event = EventType.INSERT)` and `updatedAt` is `@Generated` for `INSERT` and `UPDATE`, both `insertable = false, updatable = false`, with `@Setter(AccessLevel.NONE)`. `WorkflowEventEntity.createdAt` is insert-only the same way. Hibernate reads back the value Postgres assigned. `fire_at` on `workflow_event` and `workflow_timer` is `Clock` from the engine, not a database default. `WorkflowStepEntity.startedAt` and `completedAt` are ordinary columns the projection sets from `select now()` in that transaction. Tests must not assert equality with `Instant.now()` from the JVM.

### 3.27 Why is `ddl-auto` `none` rather than `update` or `validate`?

*Difficulty: easy* · *Type: trade-off*

**Answer.** Both `application.yml` files set `spring.jpa.hibernate.ddl-auto=none`. Schema changes are Flyway SQL only. `update` would emit DDL from the entities and fight the migrations, and the runtime role has no `CREATE`. `validate` is not configured: a mapping drift is not a startup failure. The tests that round-trip rows are what catch a column the entity forgot. `V1__init.sql` is not edited once a database has been used past a disposable volume.

### 3.28 The Java code treats `workflow_event` as append-only. Does the database role?

*Difficulty: hard* · *Type: scenario*

**Answer.** `WorkflowHistory` only `persist`s new rows. Nothing in the engine issues an update or delete of `workflow_event`. The privilege story is weaker. `engine/src/main/resources/db/engine-privileges.sql` sets default privileges so tables the migrator creates are `GRANT SELECT, INSERT, UPDATE, DELETE` to `workflow_runtime`. `V14` revokes that role on `flyway_schema_history` only. There is no later `REVOKE UPDATE, DELETE ON workflow_event`. A session as `workflow_runtime` can still mutate history. Append-only is enforced in Java, not by Postgres.

**Follow-up.** What does the role actually stop? `CREATE` on the schema is revoked from `PUBLIC` and not granted to `workflow_runtime`. The bootstrap user `postgres` is not in `application.yml`. Demo passwords are local only.

## Spring Kafka

### 3.29 Why does every engine process use its own consumer group?

*Difficulty: medium* · *Type: implementation*

**Answer.** `ShardOwnerEnvironmentPostProcessor` sets `spring.kafka.consumer.group-id` to `workflow-engine-<ownerId>`. `ActivityResultListener` does not override `groupId`, so it uses that group. `WorkflowTaskResultListener` uses `workflow.dispatch.workflow-task-results-group` (`workflow-engine-workflow-tasks-<ownerId>`). `HeartbeatListener` uses `workflow.dispatch.heartbeat-group` (`workflow-engine-heartbeats-<ownerId>`). `QueryResultListener` uses `workflow.dispatch.query-results-group`. Distinct groups mean every engine receives every record. `WorkflowExecutor.onActivityResult` appends only when `prepareStored` says this process holds the shard, and otherwise acknowledges by returning. The worker’s groups are shared on purpose: `workflow-worker-tasks`, `workflow-worker-workflow-tasks`, `workflow-worker-queries`, and `workflow-worker-heartbeats`. Competing workers share a group. History servers must not.

**Follow-up.** `TaskListener`’s Javadoc says concurrency 1 by default. The `@KafkaListener` annotations do not set `concurrency`. One listener thread per container is the container default this code relies on.

### 3.30 What do producer `acks` mean here, and what Kafka settings are deliberately absent?

*Difficulty: medium* · *Type: trade-off*

**Answer.** Engine and worker YAML set `spring.kafka.producer.acks: all`, so the producer call returns after the full ISR has the record. Keys are `StringSerializer`. Values are `JacksonJsonSerializer`. Consumers use `ErrorHandlingDeserializer` with `spring.deserializer.value.delegate.class` = `JacksonJsonDeserializer`, `auto-offset-reset: earliest`, and `spring.json.trusted.packages` limited to `com.workflowengine.api.activity` and `com.workflowengine.api.workflow`. The YAML does not set `spring.kafka.listener.ack-mode` or `enable-auto-commit`. Kafka SASL is not implemented: `docs/production.md` says Compose is `PLAINTEXT` and tests use a Testcontainers broker with no SASL. A producer `get` waits only for the broker ack, not for the worker.

**Follow-up.** A type outside the trusted packages fails deserialization. `KafkaRecordErrorConfig` does not retry that record. Nothing is appended. The execution stays where history left it until a timeout or a later good record.

### 3.31 What does `DefaultErrorHandler` do with a listener failure?

*Difficulty: medium* · *Type: implementation*

**Answer.** `KafkaRecordErrorConfig` (engine and worker) exposes a `CommonErrorHandler` bean: `new DefaultErrorHandler((record, exception) -> log.error("discard record topic={} offset={}", ...))`. The Javadoc says a payload that is not the expected record is not retried, and any other listener failure uses the container’s default backoff, then this recoverer logs and the offset is committed. `ActivityResultListener.onResult` does not catch database exceptions, so they reach that handler. `WorkflowExecutor.onActivityResult` documents that database failures propagate so the record is redelivered. After the handler gives up, the offset moves and that delivery is gone.

**Follow-up.** If the result is skipped, the activity row can still be `RUNNING` with a live token. `TimeoutPoller` later fails the attempt from `deadline_at` or `heartbeat_deadline_at`. The late success, if it ever arrives, appends nothing because the token was consumed. Do not interrupt the activity thread.

### 3.32 How can a query reply reach the HTTP thread that published it?

*Difficulty: hard* · *Type: internals*

**Answer.** `QueryDispatcher.ask` puts a `CompletableFuture` in a `ConcurrentHashMap` keyed by `requestId` before `publisher.publishQuery`. `QueryResultListener.onResult` runs on the query-results listener and calls `complete`, which `remove`s the future and `complete`s it. The HTTP thread is blocked in `future.get(timeoutMs, TimeUnit.MILLISECONDS)`. The map is process-local. The per-owner group is what makes this process see the reply it is waiting for. Another engine also receives the reply, finds no waiter, and ignores it. A query appends nothing and takes no shard lease. `workflow.query.timeout-ms` defaults to 3000 in both YAML and the `@Value` default. Values below 1 are treated as 1.

**Follow-up.** `TimeoutException` becomes `QueryTimeoutException` (HTTP 504). `InterruptedException` restores the interrupt flag and becomes `QueryUnavailableException` (HTTP 503), as does a publish failure and an `ExecutionException`. A late `complete` after `remove` finds no future and drops the reply.

## Servlet filters and exception handling

### 3.33 In what order do `ApiKeyAuthFilter` and `BodySizeFilter` run, and why is an anonymous oversized body 401?

*Difficulty: medium* · *Type: implementation*

**Answer.** Both are `@Component` `OncePerRequestFilter`s. `ApiKeyAuthFilter` is `@Order(Ordered.HIGHEST_PRECEDENCE)`. `BodySizeFilter` is `@Order(Ordered.HIGHEST_PRECEDENCE + 1)`. Lower order runs first, so auth runs, and on failure it writes the response and returns without calling `filterChain`. The body filter never reads that request. `requiresCredential` is true for the path `/api/v1` and anything under it, which covers start, get, list, signals, queries, cancel, and terminate. `shouldNotFilter` skips everything else, including `/actuator/health`, `/scalar`, and `/v3/api-docs`.

**Follow-up.** `BodySizeFilter.shouldLimit` is only `POST`, `PUT`, and `PATCH` whose URI starts with `/api/`. A `GET` of any size is not capped. A `POST` outside `/api/` is not capped.

### 3.34 When does the body filter write 413 itself, and when does it throw?

*Difficulty: medium* · *Type: implementation*

**Answer.** `MAX_BYTES` is 65_536. If `Content-Length` is present and greater than that, `writeTooLarge` sets `SC_REQUEST_ENTITY_TOO_LARGE` and writes `{"error":"Payload Too Large"}` without reading the stream. If the length is present and within the cap, the filter does not wrap the stream. If the length is absent (`getContentLengthLong()` negative), `LimitedServletInputStream.increment` throws `PayloadTooLargeException` when the running count exceeds 65_536. `RestExceptionHandler` maps that exception, including when it is nested under `HttpMessageNotReadableException`, to `HttpStatus.CONTENT_TOO_LARGE` and the phrase `Payload Too Large`. This is not a Tomcat `max-http-form-post-size` or multipart setting.

**Follow-up.** A declared `Content-Length` of 65536 is accepted and not re-counted. A client that lies with a small `Content-Length` and a larger body is not caught by this filter. The check trusts the header when it is non-negative.

### 3.35 How are bearer tokens compared, and what happens when none are configured?

*Difficulty: hard* · *Type: internals*

**Answer.** `ApiKeyAuthProperties` binds `workflow.auth.api-keys` (`WORKFLOW_AUTH_API_KEYS`). The YAML default is empty. `tokens()` splits on comma, trims, drops blanks, and `distinct`s. `ApiKeyAuthFilter`’s constructor hashes each token with SHA-256 over UTF-8 and stores only the digests. An empty list throws `IllegalStateException` and the context does not start. `accepts` hashes the presented token and ORs `MessageDigest.isEqual` across every digest, so it does not return on the first hit. Missing, malformed, and unknown credentials all call `writeDenial` with 401, body `{"error":"Unauthorized"}`, and `WWW-Authenticate: Bearer`. The header value is not logged. The warn line is `path` and `reason` (`missing`, `malformed`, or `rejected`).

**Follow-up.** `writeDenial` can also write 403 `{"error":"Forbidden"}`, but `reject` never passes 403. Phase 22 keys are full access. `Forbidden` is reserved for a later authorization check. There is no per-namespace scope. Namespaces are not implemented.

### 3.36 Which exceptions does `RestExceptionHandler` map, and which status does it never write?

*Difficulty: medium* · *Type: implementation*

**Answer.** `@RestControllerAdvice`. 400: `InvalidStartWorkflowException`, `InvalidWorkflowListException`, `BadWorkflowRequestException`, plus `HttpMessageNotReadableException` and `MethodArgumentTypeMismatchException` when they are not a nested payload limit. 409: `WorkflowClosedException` (`Conflict`). 504: `QueryTimeoutException` (`Gateway Timeout`). 503: `QueryUnavailableException`, `ShardNotOwnedException`, `DataAccessResourceFailureException`, `CannotGetJdbcConnectionException`, `CannotCreateTransactionException` (`Service Unavailable`). 404: `WorkflowNotFoundException` and `NoResourceFoundException`. 413: `PayloadTooLargeException`. 500: any other `Exception`, unless the cause chain contains `PayloadTooLargeException`. Bodies are `ErrorResponse` phrases. SQLSTATE, SQL text, and stack traces stay in the log. This advice does not write 401. The filter already committed that response, and a controller advice does not run for a filter that returned early. Executor-thread failures never reach this class.

**Follow-up.** `ShardNotOwnedException` on admit of a new key, and on signal, cancel, or terminate for a shard this process does not hold, is 503 and appends nothing. An idempotent replay of an existing key does not need the shard and does not throw that exception.

## Properties, profiles, actuator, and lifecycle

### 3.37 How does `workflow.auth.api-keys` get its value from the environment?

*Difficulty: easy* · *Type: concept*

**Answer.** `ApiKeyAuthProperties` is `@Component @ConfigurationProperties(prefix = "workflow.auth")` with a field `apiKeys`. Relaxed binding maps `WORKFLOW_AUTH_API_KEYS`, `WORKFLOW_AUTH_APIKEYS`, and the YAML key onto that field. The same mechanism maps `SPRING_FLYWAY_USER` to `spring.flyway.user` and `SPRING_DATASOURCE_URL` to `spring.datasource.url`. Most other tunables are `@Value` with a default in the annotation and the same default in YAML, for example `workflow.shard.count:16`, `workflow.shard.lease-ms:30000`, `workflow.shard.renew-interval-ms:10000` (must be shorter than the lease), and `workflow.dispatch.republish-after-ms:30000`. `shardCount` outside 1..4096 fails `ShardOwnership`’s constructor.

### 3.38 What does actuator expose, and what is the Compose healthcheck actually probing?

*Difficulty: easy* · *Type: concept*

**Answer.** `management.endpoints.web.exposure.include: health`. `env`, `heapdump`, `beans`, and `configprops` are not exposed. `env` would print `workflow.auth.api-keys`. `/actuator/health` is outside `ApiKeyAuthFilter`. Phase 11 metrics are not implemented: no Prometheus, Jaeger, or Micrometer dashboard is in Compose. The engine service in `docker-compose.yml` has no published port. Its healthcheck is `echo > /dev/tcp/127.0.0.1/8080` inside the container, a TCP connect, not an HTTP GET of actuator. The edge proxy publishes `127.0.0.1:8443` only. `replicas` above 1 are not set. That deployment shape is design-only in `docs/production.md`.

### 3.39 What runs on graceful shutdown, and what does process death leave behind?

*Difficulty: hard* · *Type: scenario*

**Answer.** `application.yml` does not set `server.shutdown=graceful` or a lifecycle timeout. Lease release is `ShardOwnership.shutdown`, annotated `@PreDestroy`. It `shutdown`s the `shard-lease-` executor, waits up to 5 seconds, and `shutdownNow`s if needed. Unless `crash()` already set the `volatile` `crashed` flag, it sets `renewPaused` and `releaseOne`s every shard still in `owned`, which clears `owner_id` and increments `epoch` before the method returns. An interrupt restores the interrupt status and still `shutdownNow`s the renewer. Process death never calls `@PreDestroy`. The row stays until `leased_until`, which is an engine `Clock` instant. `workflowTaskExecutor` sets `setWaitForTasksToCompleteOnShutdown(false)` and uses daemon threads, so an in-flight publish is abandoned. History still has the outstanding task. `RecoveryScanner` republishes it for a shard this process holds.

**Follow-up.** `crash()` is the test stand-in for process death. It sets `crashed` and `renewPaused` and does not release. A later `shutdown` sees `crashed` and returns without incrementing the epoch again. Another context acquires after `leased_until`.

### 3.40 What pools exist, and which thread runs admission versus publish?

*Difficulty: medium* · *Type: implementation*

**Answer.** `WorkflowExecutionConfig.workflowTaskExecutor` is a `ThreadPoolTaskExecutor`: core 4, max 8, queue 100, name prefix `workflow-`, daemon, `setWaitForTasksToCompleteOnShutdown(false)`. `WorkflowDispatcher` injects it with `@Qualifier("workflowTaskExecutor")` and `execute`s `WorkflowExecutor.run` there. The HTTP thread only admits and submits. The `@Primary` `TaskScheduler` is one daemon thread named `schedule-`, shared by `RecoveryScanner`, `TimeoutPoller`, and `TimerPoller`. `visibilityTaskScheduler` is a second daemon scheduler, pool size 1, prefix `visibility-`, and it also refuses to wait on shutdown. The shard renewer is not a Spring `TaskScheduler`. `ShardOwnership` builds `Executors.newSingleThreadScheduledExecutor` with the thread name `shard-lease-` and `scheduleWithFixedDelay`. The workflow-sdk pool of 8 is not a Spring bean. It lives in `ReplayDriver`.

**Follow-up.** `WorkflowDispatcher`’s `inflight` set is `ConcurrentHashMap.newKeySet()`. A second `submit` of the same id while the first `run` is on a `workflow-` thread returns without queuing another. After a crash the set is empty, so leftovers are submitted again. An idempotent HTTP 200 must not call `submit`.

### 3.41 Why do the pollers use `fixedDelayString` on a pool of one, and what stalls?

*Difficulty: hard* · *Type: scenario*

**Answer.** `RecoveryScanner.scheduled`, `TimeoutPoller.scheduled`, and `TimerPoller.scheduled` are `@Scheduled(fixedDelayString = "...")` with no `scheduler` attribute, so they use the `@Primary` `schedule-` bean. Pool size is 1. `fixedDelay` starts the next invocation after the previous method returns, so those three cannot overlap each other. A long recovery scan delays activity timeouts and `TIMER_FIRED`. They are not the same job: `TimeoutPoller` applies `deadline_at`, `heartbeat_deadline_at`, workflow-task deadlines, sticky redirect, and due `activity_retry` waits. `TimerPoller` appends `TIMER_FIRED` for due `workflow_timer` rows. Defaults are `workflow.recovery.interval-ms` and `workflow.timeout.interval-ms` 2000, and `workflow.timer.interval-ms` 1000. `VisibilityIndexer.scheduled` sets `scheduler = "visibilityTaskScheduler"` and `workflow.visibility.interval-ms` 1000 so a list pass does not sit on that same thread. None of them `Thread.sleep` for a deadline. They read `Clock`.

**Follow-up.** Each poller also has `@EventListener(ApplicationReadyEvent.class)` calling `scan` or `drain`. The first pass does not wait for the interval. `@PostConstruct` would run earlier, before listeners and leases are ready. `workflow.timeout.enabled=false` makes `TimeoutPoller.scan` return immediately. It does not remove the scheduled method.

### 3.42 Why are the tests full `@SpringBootTest` contexts instead of `@WebMvcTest` or `@DataJpaTest`?

*Difficulty: medium* · *Type: trade-off*

**Answer.** `engine/pom.xml` brings in `spring-boot-starter-webmvc-test`, `spring-boot-starter-data-jpa-test`, `spring-boot-starter-flyway-test`, and `spring-boot-testcontainers`. The test sources do not use `@WebMvcTest` or `@DataJpaTest`. A slice would not start Flyway, the shard lease, the Kafka listeners, or the pollers, which is what `WorkflowApiTest`, `WorkflowExecutionTest`, and `ShardOwnershipTest` exist to prove. HTTP tests add `@AutoConfigureMockMvc` on a full context. Several classes set `webEnvironment = NONE` when they do not need a port. `@Testcontainers` starts Postgres 16 and, where needed, Kafka.

**Follow-up.** `@Profile("test")` beans such as `TIMER_SIGNAL` appear only when that profile is active. `VisibilityApiTest` sets `@ActiveProfiles("test")`. A context without the profile does not register those definitions. Do not add `engine/src/test/resources/application.yml`.

### 3.43 What is in Spring’s test context cache key, and why is `@DirtiesContext` on these classes?

*Difficulty: hard* · *Type: internals*

**Answer.** The cache key includes the test’s configuration classes, `@ActiveProfiles`, and `@SpringBootTest` `properties`. `WorkflowApiTest` sets `spring.kafka.consumer.group-id=api-test-activity-results` and a distinct workflow-task results group. `WorkflowExecutionTest` and `WorkflowTaskTest` set different group ids, so they do not share a context. `@DirtiesContext(classMode = AFTER_CLASS)` closes the context at the end of the class and drops the cache entry. `NonDaemonThreadGuard`, registered from `engine/src/test/resources/junit-platform.properties` (`junit.jupiter.extensions.autodetection.enabled=true`), fails the class if any live thread matches `isProjectThread`. That match is by name (`workflow-`, `schedule-`, `visibility-`, `shard-lease-`, Kafka listener, `HikariPool-`, `Catalina-`, `http-nio-`), not by `Thread.isDaemon()`. Those four pools are created as daemons, and a live one still fails the class. A cached context is closed only by the JVM shutdown hook, which runs after Testcontainers has stopped Kafka, and that close blocks in the client. `workflow-sdk-` is excluded by name and may outlive the class.

**Follow-up.** `TestApiKeyEnvironmentPostProcessor` is on the test classpath’s `spring.factories`, so every engine test context gets the fixture key even when the cached contexts differ. It is not a `@TestConfiguration` bean.

### 3.44 Why does the worker set `spring.main.web-application-type: none`?

*Difficulty: easy* · *Type: implementation*

**Answer.** `WorkerApplication` is a `@SpringBootApplication` with no web starter. The YAML forces a non-web context so Boot does not start Tomcat. The process stays up because the Kafka listener containers use non-daemon threads. `WorkerProcessStaysUpTest` exists so a daemon-only pool cannot let the JVM exit and stop the consumers from a shutdown hook. The engine is the opposite: a servlet app whose `server.port` is 8080, unpublished by Compose, with TLS ended at Caddy.

### 3.45 Which HTTP paths are outside the bearer filter, and what publishes the OpenAPI model?

*Difficulty: easy* · *Type: concept*

**Answer.** `OpenApiConfig.workflowEngineOpenApi` builds an `OpenAPI` bean with a bearer scheme. `springdoc.paths-to-match` is `/api/**`, the spec is `/v3/api-docs`, and Scalar is `/scalar` (`springdoc-openapi-starter-webmvc-scalar` version 3.1.1, pinned in the engine POM). Those two documentation paths are not under `/api/v1`, so `ApiKeyAuthFilter.shouldNotFilter` returns true. Try-it-out still has to send `Authorization: Bearer` or the filter returns 401. The description text block in `OpenApiConfig` lists the terminal statuses the 201 body is not.

### 3.46 What fails at startup when `WORKFLOW_AUTH_API_KEYS` is unset?

*Difficulty: easy* · *Type: scenario*

**Answer.** The YAML value is `${WORKFLOW_AUTH_API_KEYS:}`, an empty default. `ApiKeyAuthProperties.tokens()` returns an empty list. `ApiKeyAuthFilter` throws `IllegalStateException` with the text that it is refusing to serve `/api/v1` without a credential. Context refresh fails. There is no in-code default token. Compose sets `WORKFLOW_AUTH_API_KEYS: local-demo-key`, which is a local demo value. Tests never put that demo key in a second YAML file. They install `TestCredentials.API_KEY` from the environment post-processor.

### 3.47 How does the worker’s `TransactionTemplate` stay off the activity call?

*Difficulty: medium* · *Type: implementation*

**Answer.** `ActivityIdempotencyStore` builds its own `TransactionTemplate` from the worker’s `PlatformTransactionManager`, which points at `worker_runtime` on database `worker` (port 5433 on the host). `find` and the insert of `activity_completion` run inside `tx.execute`. The Javadoc says the activity has already returned before that transaction opens. The engine’s rule is the same shape: `Activity.execute` runs with no open workflow transaction. The worker Flyway location is `classpath:db/worker` (`V1`, `V2`, `V3`). The engine must not map that table. That is why `WorkflowEngineApplication` does not scan `com.workflowengine.worker`.

**Follow-up.** A second delivery of the same `(workflowId, step, attempt)` loads the stored row and publishes it again, including the task token. The stub counter does not increase. The token is not logged at INFO.

### 3.48 What does `@EnableScheduling` turn on, and which bean receives the pollers?

*Difficulty: easy* · *Type: concept*

**Answer.** `WorkflowExecutionConfig` is `@EnableScheduling`. Without that annotation the `@Scheduled` methods are ordinary methods and nothing calls them. When several `TaskScheduler` beans exist, the one marked `@Primary` is the default. That is `taskScheduler()` (`schedule-`). `VisibilityIndexer` opts out by name: `scheduler = "visibilityTaskScheduler"`. `@EnableScheduling` does not start the shard renewer. That thread is created in `ShardOwnership`’s constructor and started from `@PostConstruct` `start()`.

### 3.49 Postgres is unreachable on `POST /api/v1/workflows`. What does the client see, and what did Spring throw?

*Difficulty: medium* · *Type: scenario*

**Answer.** The request thread’s failed `getConnection` or `begin` surfaces as `CannotGetJdbcConnectionException`, `CannotCreateTransactionException`, or `DataAccessResourceFailureException`. `RestExceptionHandler.unavailable` logs a warning and returns 503 `Service Unavailable`. The body has no SQL. The YAML does not set `spring.datasource.hikari.*`, so the pool size is left to Boot’s Hikari default. The same exceptions on a `workflow-` thread are not this handler. `WorkflowExecutor.run` logs ERROR with `workflowId` and returns. A later `GET` is 200 with whatever committed. Admission that lost the shard is a different 503: `ShardNotOwnedException`, and it is not a connection failure.

### 3.50 The admit method returns a JPA entity’s fields after commit. What is the persistence context doing?

*Difficulty: hard* · *Type: scenario*

**Answer.** `transactionTemplate.execute` commits and closes the transaction-scoped persistence context before `start` builds `AdmissionResult`. The `WorkflowInstanceEntity` is detached. `WorkflowSnapshots.from(created)` reads its fields in memory: `PENDING`, `version` 0, `currentStep` null, steps still `PENDING`. Hibernate will not flush a later setter. If the code reloaded by id, it could observe a workflow task that already moved the row, and the 201 body would violate admit-then-run. The unique-violation path is different: `findByIdempotencyKey` opens a new read and returns the winner’s current snapshot, which may no longer be `PENDING`. That response is HTTP 200, not 201.

### 3.51 A read-only transaction calls `VisibilityTaskWriter.enqueue`. Does a row appear?

*Difficulty: medium* · *Type: concept*

**Answer.** `enqueue` requires `TransactionSynchronizationManager.isSynchronizationActive()` and then registers `EnqueueSynchronization`. `beforeCommit` inserts only when `readOnly` is false. A `@Transactional(readOnly = true)` caller would queue a snapshot and then skip the insert. The list is unbound in `afterCompletion`. Production appends are not read-only: `append` and `persist` are `MANDATORY` inside the executor’s writable template. `read` and `readApi` never call `enqueue`.

### 3.52 Why is there no `@Transactional` on `WorkflowExecutor.run`?

*Difficulty: hard* · *Type: trade-off*

**Answer.** `run` may open more than one short transaction: `buildWorkflowTask` (which fences and locks), `promoteDue`, and `republishDueActivities`. Between them it calls `TaskPublisher`, which waits for the Kafka ack. One transaction around `run` would hold `workflow_instance` `FOR UPDATE` and the `shard_lease` row across that network wait, and a rollback after a successful publish would have sent a task for a state that no longer exists. The constructor Javadoc says each unit of work uses the `TransactionTemplate` and there is no class-level `@Transactional`. The same ban is on `StartWorkflowService.start`. Commit-before-invoke is the reason, not a dislike of the annotation.

**Follow-up.** `timeoutIfDue` is the same shape: one `tx.execute` that appends the timeout, then `afterCommit` publishes. It does not call `WorkflowDispatcher`. A result that arrives after the timeout commit is discarded because the token no longer matches.

### 3.53 A record’s JSON type is not in `spring.json.trusted.packages`. What happens?

*Difficulty: medium* · *Type: scenario*

**Answer.** The consumer property lists only `com.workflowengine.api.activity` and `com.workflowengine.api.workflow`. `JacksonJsonDeserializer` refuses other types. `ErrorHandlingDeserializer` turns that into a deserialization failure. `DefaultErrorHandler` does not retry it, the recoverer logs topic and offset, and the offset is committed. `WorkflowExecutor` is never called, so nothing is appended and no shard is fenced. The engine does not depend on `workflow-sdk`, and SDK exceptions are not Kafka values. The values are the `engine-api` records (`ActivityCompletion`, `WorkflowTaskCompletion`, `QueryCompletion`, `ActivityHeartbeat`).

### 3.54 Who migrates, who writes rows, and which Spring properties select them?

*Difficulty: medium* · *Type: implementation*

**Answer.** `spring.datasource.username` defaults to `workflow_runtime` on the engine and `worker_runtime` on the worker. `spring.flyway.user` is unset in YAML. When the process is started with `SPRING_FLYWAY_USER=workflow_migrator` (and the matching URL and password), Flyway’s auto-configuration uses that account and the datasource pool stays the runtime role. `V14__runtime_role_flyway_history.sql` revokes `workflow_runtime` on `flyway_schema_history` if the role exists. The bootstrap role `postgres` is only in the Compose init environment. It is not an application credential. Default privileges for tables the migrator creates, including `task_attempt`, `workflow_sticky`, `workflow_timer`, `visibility_task`, `workflow_visibility`, `shard_lease`, and `activity_retry`, are applied from `db/engine-privileges.sql` before Flyway runs, because Flyway as the migrator cannot `CREATE ROLE`.

### 3.55 `OncePerRequestFilter` has already committed the 401. Can `@RestControllerAdvice` replace it?

*Difficulty: medium* · *Type: internals*

**Answer.** No. `ApiKeyAuthFilter.writeDenial` calls `response.resetBuffer()`, `setStatus(401)`, and `getWriter().write`. It does not call `filterChain.doFilter`. The dispatcher servlet, argument resolvers, and `RestExceptionHandler` never see the request. `writeDenial` also returns immediately if `response.isCommitted()` is already true, so a later filter cannot overwrite it either. `BodySizeFilter.writeTooLarge` has the same committed-response guard. That is why 401 and the `Content-Length` 413 are written as raw JSON in the filter, while a streaming overflow is an exception the advice can still map: the response is not committed yet.

**Follow-up.** `ErrorResponse` is a one-field record, `error`. The filter bodies are the same JSON shape written by hand so the filter does not depend on message conversion. The phrases are fixed. They never include the credential.

### 3.56 The YAML never sets a listener ack mode. What does a successful listener return actually commit?

*Difficulty: hard* · *Type: trade-off*

**Answer.** `spring.kafka.listener.ack-mode` is unset, and no `@KafkaListener` takes an `Acknowledgment` argument. `ContainerProperties` therefore keeps its default `AckMode.BATCH`. This YAML also leaves `enable.auto.commit` unset. Spring Kafka’s `KafkaMessageListenerContainer` then forces `enable.auto.commit=false` and the container commits the batch after the listener returns, not when Postgres commits. `TaskListener`’s Javadoc states the consequence: a crash before the worker’s completion row commits can redeliver and may execute the stub again; a crash after that commit republishes the stored result and does not execute again. Returning from `ActivityResultListener.onResult` after `onActivityResult` has committed is what allows the offset to move. Throwing leaves the record to `DefaultErrorHandler`. Manual ack was not added. The task token in Postgres, not the Kafka offset, is what makes a duplicate completion append nothing.

**Follow-up.** Why not `AckMode.MANUAL` after the transaction? It would tie the offset to the commit, which is closer to exactly-once delivery. It is also another code path on every listener, and a commit that succeeds with an ack that fails is still at-least-once. The project keeps at-least-once Kafka and idempotent apply. See `docs/final-architecture/07-failure-and-recovery.md`.

### 3.57 `leaseTick` reads `crashed` before taking `monitor`. What makes that safe?

*Difficulty: hard* · *Type: internals*

**Answer.** `ShardOwnership` stores `crashed` and `renewPaused` as `volatile`. `leaseTick`, which runs on `shard-lease-`, returns immediately when either is true, then rechecks inside `synchronized (monitor)`. `crash()` and `shutdown()` write those flags. A `volatile` write happens-before a later `volatile` read, so the renew thread cannot keep a stale `false` in a register and renew after a crash. The second check under `monitor` covers the race where `shutdown` is between the two reads, because `shutdown` also takes `monitor` before it copies `owned`. The flags are not a substitute for the database epoch. A renew that already passed the check still opens its own transaction. `renewMutate` extends `leased_until` only when the row still has this process’s owner and epoch, and it does not increment `epoch`. A stolen row returns a forget. `renewOne` then calls `applyLocked`, which removes the local entry when it still has that epoch. A renew that throws uses `dropEpoch` instead of that forget path.

### 3.58 `@ConditionalOnMissingBean` is on the clock. What other conditions does this application not use?

*Difficulty: medium* · *Type: trade-off*

**Answer.** Pollers are not `@ConditionalOnProperty`. `workflow.recovery.enabled`, `workflow.timeout.enabled`, `workflow.timer.enabled`, and `workflow.visibility.enabled` default to true and are read with `@Value` into a field. `scan` returns immediately when the flag is false, but the bean and the `@Scheduled` method still exist. `@Profile("test")` is the condition that actually omits beans (`TimerSignalWorkflowConfiguration`, `ProbeWorkflowConfiguration`, and the worker’s test deciders and `ProbeActivity`). There is no `@ConditionalOnClass` in the engine. Auto-configuration from the starters (web, JPA, Flyway, Kafka, actuator) supplies the rest. A missing `Clock` bean is the one place the project writes its own condition, so tests can replace time without a profile.

**Follow-up.** Disabling a poller does not disable shard renewal. `shard-lease-` starts from `@PostConstruct` as long as the `ShardOwnership` bean is created. A process with `workflow.timeout.enabled=false` still fences and still renews.


