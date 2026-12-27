# 6. Kafka and messaging

This chapter is how tasks move between the engine and the worker. PostgreSQL remains the record. Kafka is the carrier: topics, keys, groups, and what a redelivery is allowed to do. The route list and the failure matrix are in [transport](../final-architecture/06-transport-and-api.md) and [failure and recovery](../final-architecture/07-failure-and-recovery.md).

## Topics and the publish path

### 6.1 How does a queue name become a topic?

*Difficulty: easy* · *Type: implementation*

**Answer.** `TaskQueueNames.topic` concatenates a prefix and a queue name. Defaults in both `application.yml` files are `workflow.tasks.`, `activity.tasks.`, and `workflow.queries.`. ORDER uses `order-workflows` and `order-activities`, so the topics are `workflow.tasks.order-workflows`, `activity.tasks.order-activities`, and `workflow.queries.order-workflows`. The Compose worker's sticky queue is `sticky-worker-1`, topic `workflow.tasks.sticky-worker-1`. Fixed topics, not derived from a queue, are `workflow.task.results`, `activity.results`, `workflow.query.results`, `activity.heartbeats`, and `activity.heartbeat.results`.

**Follow-up.** Who subscribes to the sticky topic? `WorkerTaskQueues` adds `workflow.worker.sticky-queue` to the workflow-task subscription when `workflow.worker.consume-sticky` is true, which is the default. Query topics are built from the workflow queues only, not from the sticky queue.

### 6.2 Why is the broker not a second history?

*Difficulty: easy* · *Type: concept*

**Answer.** A record can arrive twice or not arrive until somebody publishes it again. The ordered facts of an execution are rows in `workflow_event`, and the projection is updated in that same local transaction. `KafkaTaskPublisher` sends only after commit. Rebuilding a run by consuming `workflow.tasks.*` would miss a task that never reached the broker and would treat a redelivery as a new decision. The engine applies a result only when `task_attempt` still names that token.

### 6.3 What does publish-after-commit look like in code?

*Difficulty: medium* · *Type: implementation*

**Answer.** `WorkflowExecutor` commits through its `TransactionTemplate`, then calls `KafkaTaskPublisher`. `send` does `kafka.send(topic, key, value).get(10, TimeUnit.SECONDS)`. That wait is the producer future, with `acks: all` in `application.yml`. It is not a worker result, and it is not inside the database transaction. The class comment says there is no outbox row. A lost task is republished by `RecoveryScanner` from the matching row, on the queue that row names, with the same token.

**Follow-up.** What is keyed by workflow id? Workflow tasks, activity tasks, and queries use `workflowId.toString()` as the record key. Heartbeat replies use the activity task token as the key, and that key is not logged.

### 6.4 Why was an outbox rejected for child workflows?

*Difficulty: hard* · *Type: trade-off*

**Answer.** `LinkedExecutions` writes `CHILD_WORKFLOW_STARTED` and inserts the child run in one Postgres transaction, on the parent's stored `shard_id`. A crash commits neither or both. A transfer-task outbox would admit the child on the shard of the child's own id, which is what Temporal does with a transfer task. This transaction can fence only one `shard_lease` row. Locking a second lease deadlocks with the opposite order or appends on a shard the caller does not own. The cost is that a hot parent pins its children and its continue-as-new runs to its shard. There is still no outbox table anywhere in the migrations.

### 6.5 What stands in for an outbox relay?

*Difficulty: easy* · *Type: concept*

**Answer.** `RecoveryScanner.scan` loads open instances (`PENDING`, `RUNNING`, `COMPENSATING`). It skips a shard it does not `ownsOrPrefers`, and a shard where `prepareAppend` returns false. `prepareAppend` does not call `fence`. If the shard is not already held, `tryAcquire` locks that lease row while it acquires it. `fence` is the later check inside an append transaction. `due` only returns a boolean. When it is true, `scan` calls `WorkflowDispatcher.submit`. A workflow task counts as due when history's outstanding task matches `workflow_task_scheduled_event_id`, this process has not published it, and `workflow_task_dispatch_at` is null or not after the engine clock. A backed-off task is left alone. An activity counts as due when `activityRepublishDue` is true: `RUNNING`, `deadline_at` not due, `next_attempt_at` null or due. `WorkflowExecutor.run` publishes and appends nothing. `publishedWorkflowTasks` is empty after a restart, so a due task is published again. An outbox relay drawn in early `docs/architecture.md` was not built. The scanner is that path.

### 6.6 Where is idempotency applied on a redelivery?

*Difficulty: medium* · *Type: implementation*

**Answer.** Three different keys, none of them a Kafka transactional id. HTTP admission uses `uq_workflow_instance_idempotency_key`. The worker uses primary key `(workflow_id, step_name, attempt)` on `activity_completion` and republishes the stored result, including `task_token` and `error_type`. The engine uses `task_attempt.token` plus the outstanding workflow-task identity `(workflowId, scheduledEventId, attempt)`. A second result whose token is gone appends nothing and does not change `@Version`. `CommandMatcher` then refuses commands that do not extend recorded history.

**Follow-up.** What if two workers insert the same attempt together? The loser gets `DataIntegrityViolationException`, loads the winner's row, and publishes that row. `execute` does not run twice once the winner has committed.

## Groups, keys, and order

### 6.7 Why does every engine process have its own consumer group?

*Difficulty: hard* · *Type: internals*

**Answer.** A shared group would assign `activity.results` and `workflow.task.results` partitions to one member. If that member does not hold the shard, acknowledging drops the record for the real owner, and not acknowledging stalls the partition for every execution on it. `ShardOwnerEnvironmentPostProcessor` pins `spring.kafka.consumer.group-id` to `workflow-engine-<owner>`, `workflow.dispatch.workflow-task-results-group` to `workflow-engine-workflow-tasks-<owner>`, and `workflow.dispatch.heartbeat-group` to `workflow-engine-heartbeats-<owner>`. Each process therefore reads every result and every heartbeat. A non-owner acknowledges and appends nothing. The holder appends only when the token is live.

**Follow-up.** Which listener uses which group? `ActivityResultListener` sets no `groupId`, so it uses the consumer `group-id`. `WorkflowTaskResultListener` and `HeartbeatListener` set the two dispatch properties. `QueryResultListener` uses `workflow.dispatch.query-results-group`, which `application.yml` sets to `workflow-engine-query-results-${workflow.shard.owner-id}`.

### 6.8 What bug does `ShardOwnerEnvironmentPostProcessor` prevent?

*Difficulty: hard* · *Type: internals*

**Answer.** `application.yml` sets `workflow.shard.owner-id` to `${random.uuid}`. That placeholder is also inside `spring.kafka.consumer.group-id`, `workflow.dispatch.workflow-task-results-group`, `workflow.dispatch.query-results-group`, and `workflow.dispatch.heartbeat-group`. Spring resolves `${random.uuid}` on every lookup, so those values would not be one id. The processor runs at `Ordered.LOWEST_PRECEDENCE`, reads the owner id once (or generates one if it is blank), and installs that string as the owner, the activity-result group (`workflow-engine-<owner>`), the workflow-task-result group, and the heartbeat group. It does not rewrite `query-results-group`. That property still interpolates the frozen `workflow.shard.owner-id`. Registration is `META-INF/spring.factories`. A command-line `--workflow.shard.owner-id` wins the read.

### 6.9 What do record keys buy you?

*Difficulty: medium* · *Type: implementation*

**Answer.** Tasks and queries are keyed by workflow id, so one execution's records stay in one partition and keep producer order for that key. Heartbeats and heartbeat replies are keyed by the activity task token (`ActivityHeartbeatClient.beat` sends `kafka.send(topic, taskToken, …)` on `activity.heartbeats`). The token is the identity the engine looks up. It is not the workflow id, so two activities of one run can land on different partitions. The default topic partition count is whatever the broker assigns on auto-create. Compose does not pre-create topics or set a partition count. With one partition, keying does not add parallelism. It still keeps the contract if the topic is expanded later.

### 6.10 What ordering must the engine not assume?

*Difficulty: medium* · *Type: trade-off*

**Answer.** Order is per partition, for records that were both successfully produced. A crash between commit and publish leaves a hole that the scanner fills later, so a later task can be on the broker before the earlier one is retried. Results from different executions share a topic and are not a global order. The history order is `event_id` inside one `workflow_instance_id`, assigned under the instance row lock. A sticky task carries only events after `seen_event_id`. The worker prepends its cache and still starts the workflow function at the first event of that combined list. Kafka offset order is not replay order.

### 6.11 What happens when Kafka redelivers an activity result?

*Difficulty: medium* · *Type: scenario*

**Answer.** `ActivityResultListener` calls `WorkflowExecutor.onActivityResult`. The transaction fences the stored shard before it trusts the token. If the token is unknown, the kind is not `ACTIVITY`, or the workflow id, attempt, or activity name disagrees, the completion is discarded (`reason=token`). If the step is not `RUNNING` or the attempt disagrees, the token is consumed and nothing is appended (`reason=not_running`). A retry row that is not `IN_FLIGHT` at that attempt is `reason=retry_phase`. A live token appends `ACTIVITY_COMPLETED` or `ACTIVITY_FAILED` once, or schedules a retry and appends nothing. A second delivery then finds the token gone.

### 6.12 What happens when Kafka redelivers an activity task?

*Difficulty: medium* · *Type: scenario*

**Answer.** `TaskListener.onTask`, group `workflow.worker.consumer-group` (default `workflow-worker-tasks`), calls `ActivityIdempotencyStore.find` first. A hit publishes the stored `ActivityCompletion` and does not call `WorkerActivityInvoker`. A miss runs the activity, then `record` commits `activity_completion`, then publish waits up to 10 seconds for the broker ack on `activity.results`, key the workflow id. A crash before `record` commits leaves no row, so the next delivery executes again. That second run is the at-least-once gap. A crash after `record` is closed by the primary key.

**Follow-up.** What does the invoker return for a bad step name? `ActivityResult(false, null, "UNKNOWN_ACTIVITY:" + stepName)`. A thrown exception becomes `ACTIVITY_EXCEPTION:` plus `ex.getClass().getName()`, and `:` plus the message when that message is non-blank. Neither is thrown to the listener. The engine records them as a normal failed result when the token is still live.

### 6.13 A sticky worker is gone. What is on the wire, and what is in Postgres?

*Difficulty: hard* · *Type: scenario*

**Answer.** `workflow_sticky` still names that queue, and the `task_attempt` token is unchanged. The published task has `partialHistory = true` and only events with `event_id` greater than `seen_event_id`. Two redirects put the same attempt back on the normal queue with full history and append no event. `TimeoutPoller.scan` calls `republishWorkflowTaskIfNeeded` on the branch whose activity, heartbeat, and workflow-task deadlines are not due. `timeoutIfDue` also calls it when those deadlines are due. The sticky check itself is `TaskAttempts.routeOutstanding`, which calls `forceNormal` when `schedule_to_start_deadline_at` is due. That deadline is the engine clock plus `workflow.matching.sticky-schedule-to-start-ms` (default 5000). `forceNormal` deletes `workflow_sticky` and does not append. A worker cache miss sends `WorkflowTaskCompletion.cacheMiss()`, and that completion path calls `forceNormal` too. `StickyHistoryCache` is an LRU of histories, default 1000, keyed by run id. It does not keep a parked thread. Continue-as-new does not copy stickiness.

## Queries, heartbeats, and serialization

### 6.14 How does a query reply find the process that is waiting?

*Difficulty: medium* · *Type: internals*

**Answer.** `QueryDispatcher` publishes `workflow.queries.<queue>` with full history and blocks the HTTP thread on a future for `workflow.query.timeout-ms` (default 3000, values below 1 are treated as 1). No answer is `QueryTimeoutException`, HTTP 504. A publish failure is `QueryUnavailableException`, HTTP 503. The worker `QueryTaskListener` uses group `workflow.worker.query-consumer-group` (default `workflow-worker-queries`) and produces `workflow.query.results`. The engine listens with a per-owner group, so every engine receives every reply and the process that parked the future completes it. A query appends nothing, takes no shard lease, and may run on any server. Query handlers must not call `Workflow`.

**Follow-up.** Why is a shared query-results group the wrong default? The HTTP waiter is on one JVM. If another member of a shared group took the reply, this process would wait out the 3000 ms and return 504 even though a worker answered. The annotation's fallback group id, if the property were missing, is `workflow-engine-query-results` with no owner suffix. The checked-in YAML does not use that fallback.

### 6.15 What is on the heartbeat topics?

*Difficulty: easy* · *Type: implementation*

**Answer.** The worker produces `activity.heartbeats`, keyed by the activity task token, and waits up to `workflow.heartbeat.timeout-ms` (default 5000) for a reply. The engine consumes that topic with group `workflow-engine-heartbeats-<owner>`. Only the owner records the heartbeat, on `activity_retry` (`last_heartbeat_at`, `heartbeat_details`), and may set `workflow_step.heartbeat_deadline_at`. It replies on `activity.heartbeat.results`, again keyed by the token. The worker's `HeartbeatResponseListener` uses group `workflow-worker-heartbeats`. Heartbeats are not `workflow_event` rows. ORDER sends no heartbeat timeout, so this path is idle for the demo saga.

### 6.16 How are Kafka values serialized?

*Difficulty: medium* · *Type: implementation*

**Answer.** Producers use `StringSerializer` for the key and Spring Kafka `JacksonJsonSerializer` (Jackson 3, `tools.jackson`) for the value. Consumers use `StringDeserializer` and `ErrorHandlingDeserializer` delegating to `JacksonJsonDeserializer`. Trusted packages are `com.workflowengine.api.activity` and `com.workflowengine.api.workflow`. The values are the `engine-api` records themselves. The repository does not use the deprecated Jackson 2 `JsonSerializer`. `engine-api` does not depend on Jackson. Persistence still stores JSON as `String` plus a `jsonb` cast. A second `application.yml` under `engine/src/test/resources` is forbidden because it would hide this serializer config.

**Follow-up.** What happens to a value that is not the expected record? `KafkaRecordErrorConfig` installs a `DefaultErrorHandler` that does not retry a deserialization failure. It logs `topic` and `offset` and the container commits the offset. The Postgres row is the repair, not an infinite redelivery.

## Failure, exactly-once, and what is not built

### 6.17 What does `acks: all` wait for on this Compose broker?

*Difficulty: medium* · *Type: internals*

**Answer.** The producer waits until the broker accepts the record under `acks: all`. `KafkaTaskPublisher` then blocks the caller for up to 10 seconds on `Future.get`. Compose runs one Kafka process, `apache/kafka:3.8.1`, KRaft combined (`KAFKA_PROCESS_ROLES: broker,controller`), and `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1`. With one replica, `acks: all` is an acknowledgement from that one broker. It is not a quorum of three. The engine container's bootstrap server is `kafka:19092`. A host process uses `localhost:9092`. Neither `application.yml` sets `transactional.id`.

### 6.18 Kafka is down when the engine tries to publish. What is durable?

*Difficulty: hard* · *Type: scenario*

**Answer.** The scheduling transaction has already committed: the event, the projection, the `task_attempt` token, and the `visibility_task` are on disk. `KafkaTaskPublisher.send` throws `IllegalStateException` ("publish failed …") if the future fails, or the same type if the thread is interrupted (the interrupt flag is restored). That exception does not roll back the commit. `run` logs `executor infrastructure failure` and returns. `afterCommit` catches a failed follow-up publish the same way. The outstanding workflow task stays in `workflow_task_scheduled_event_id`. A `RUNNING` step stays `RUNNING` with its deadline. `RecoveryScanner` republishes when the broker is back, for a shard this process `ownsOrPrefers` and can `prepareAppend`, and appends nothing. `ownsOrPrefers` includes a preferred shard that is not held yet. HTTP `GET` still returns the projection. A query publish failure is HTTP 503 and also appends nothing.

**Follow-up.** Does the admit `POST` fail if Kafka is down? The request thread commits, calls `WorkflowDispatcher.submit`, and returns the in-memory admit snapshot (HTTP 201, `PENDING`, `version` 0). `submit` only queues `WorkflowExecutor.run` on the `workflow-` pool. `run` calls `dispatchWorkflowTask`, which publishes after the transaction that builds the task. That transaction can update `task_attempt` routing and delete `workflow_sticky`. It appends no history event. `run` catches a failed publish, logs `executor infrastructure failure`, and returns. The task stays outstanding. The client polls `GET`. `RecoveryScanner` republishes once the broker accepts records again.

### 6.19 A new process starts with a new `owner-id` and `auto-offset-reset: earliest`. What does it read?

*Difficulty: hard* · *Type: scenario*

**Answer.** `application.yml` sets `auto-offset-reset: earliest`. A new owner id is a new group (`workflow-engine-<new id>` and the sibling groups), so that group has no committed offsets and starts at the earliest offset still retained. It will see old results. Applying them is safe: `TaskAttempts.find` rejects a token that was already consumed, and a token that is still live is applied once. A process restarted with the same owner id resumes that group's committed offsets. The default `${random.uuid}` is a new id on every process start unless the operator pins `workflow.shard.owner-id`. The post processor freezes one id for the life of that process. It does not remember it across restarts.

### 6.20 The listener throws after the default backoff. Is the record redelivered forever?

*Difficulty: medium* · *Type: internals*

**Answer.** No. `KafkaRecordErrorConfig` uses `DefaultErrorHandler`. A deserialization failure is not retried. Any other listener failure uses the container's default backoff, then the handler logs the record and the container commits the offset. Process death before the listener returns is different: the offset is not committed by a successful return, so a restart of the same group reads the record again. Do not describe the error handler as infinite redelivery. The repair for a committed offset and an unapplied result is the row: `RecoveryScanner` or `TimeoutPoller`, on the owner.

### 6.21 Why is `acks: all` not exactly-once?

*Difficulty: hard* · *Type: trade-off*

**Answer.** `acks: all` means the broker accepted the record. It does not mean the database commit and the produce are one atomic action. The window after commit and before a successful `get` is at-least-once: the scanner may publish a task the first publish also delivered. The window after the activity runs and before `activity_completion` commits is at-least-once the other way: a crash re-executes the stub. Idempotent producer defaults in the Kafka client, if the client turns them on, dedupe producer retries of one session. They do not dedupe a second publish from `RecoveryScanner`, and this YAML does not set `transactional.id` or a consume-transform-produce transaction. Effects are exactly-once only where the token and the history primary key make a second apply a no-op.

**Follow-up.** Where do people smuggle the myth in? "The worker returns every command and the engine appends the extension once" is exactly-once history for a matched completion, after the token check. It is not exactly-once execution of `Activity.execute`. Business stubs are not idempotent unless the activity itself is. These stubs are canned JSON.

### 6.22 Why not a Kafka transaction that includes the database?

*Difficulty: hard* · *Type: trade-off*

**Answer.** Kafka transactions cover Kafka produces and offset commits. They do not enlist PostgreSQL. A transactional producer plus a database write is still two systems, which is the outbox problem again, or XA, which this repository forbids. Compose sets `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR` and `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR` to 1 because the image is a single broker. The application never starts a Kafka transaction. The child-admit crash rule is one local Postgres commit. Adding a broker transaction around it would not make the child row and the parent event atomic with the produce.

### 6.23 Why not one shared consumer group so only one engine sees each result?

*Difficulty: medium* · *Type: trade-off*

**Answer.** That group would be a second shard map, based on which member Kafka assigned, and it would not match `shard_lease`. A result for shard 3 stuck on a process that holds shard 4 is either dropped or it blocks the partition. Per-owner groups spend duplicate reads so the owner can apply and everyone else can acknowledge. The duplicate work is bounded by the token check, which appends nothing. Visibility indexing does not use this trick. `VisibilityIndexer` selects only `shard_id` values in `heldShards()`, so two engines do not upsert the same execution.

### 6.24 Are worker consumer groups per process?

*Difficulty: easy* · *Type: implementation*

**Answer.** No. Defaults are shared: `workflow-worker-tasks` for activities, `workflow-worker-workflow-tasks` for workflow tasks (normal and sticky topics on that listener), `workflow-worker-queries`, and `workflow-worker-heartbeats` for heartbeat replies. Two worker processes in one group split partitions. A sticky topic is consumed only by workers that subscribe to it. With one Compose worker and `consume-sticky: true`, that process is the only member subscribed to `workflow.tasks.sticky-worker-1`. The engine groups are the ones that embed `owner-id`. The worker does not.

### 6.25 What is the Compose broker, in one sentence an interviewer can check?

*Difficulty: easy* · *Type: implementation*

**Answer.** `docker-compose.yml` runs `apache/kafka:3.8.1` as a single KRaft node, advertised as `PLAINTEXT_HOST://localhost:9092` and `PLAINTEXT://kafka:19092`, offsets topic replication factor 1, no SASL. `docs/production.md` says Compose Kafka is PLAINTEXT and that tests use a Testcontainers broker with no SASL. Turning SASL on only in Compose would be an untested fork of the broker config, because `mvn test` would not run it.

### 6.26 Who produces `activity.results`, and who consumes them?

*Difficulty: easy* · *Type: concept*

**Answer.** The worker produces `activity.results` after `activity_completion` commits. The engine consumes them on `ActivityResultListener` (`workflow.dispatch.results-topic`, default `activity.results`) in the per-owner group `workflow-engine-<owner>`. The worker must not produce `activity.tasks.*` or `workflow.tasks.*`. The engine must not produce results. That split is the ACL table in `docs/production.md`. The ACLs themselves are not configured. The fence and the token check are what the tests actually run.

### 6.27 Why key a heartbeat by the task token?

*Difficulty: medium* · *Type: internals*

**Answer.** The heartbeat and the reply are keyed by the activity task token so `WorkflowExecutor.applyHeartbeat` can find the attempt. `ActivityHeartbeatClient.beat` generates a separate `replyToken`, parks the future under that token, and `complete` removes it by `response.replyToken()`, not by the Kafka key. `ActivityHeartbeats` only calls the bound transport. The row write is `ActivityRetries.recordHeartbeat`: `last_heartbeat_at`, `heartbeat_details`, and `heartbeat_deadline_at` only when `heartbeat_timeout_ms` is set. An unknown token is not history and is not logged at INFO. A missed reply logs `heartbeat reply missed` and `beat` returns false. The activity keeps running. A non-owner does not record the beat.

### 6.28 Someone publishes a forged `ActivityCompletion` on the PLAINTEXT broker. What is applied?

*Difficulty: hard* · *Type: scenario*

**Answer.** The engine fences the shard and ignores a result that is not the outstanding attempt. A forged result that names the live token, the right attempt, and the right activity name is applied. `docs/production.md` states that directly: once activities stop being stubs, that is a real side effect. SASL/SCRAM or mTLS, with different principals for engine and worker, is the design on that page and is not implemented. The shard fence does not authenticate the producer. It only checks that this process still owns the epoch.

**Follow-up.** What damage can a worker principal that can also produce tasks do? The decider would run a task the engine did not schedule. The engine still appends a completion only when it names the outstanding task and token. The damage is wasted work, not a forked history, as long as non-outstanding completions append nothing. An engine principal that can produce results can complete an activity without the worker. That is why the design separates the principals.

### 6.29 Lost publish versus a committed offset with no apply. How do the repairs differ?

*Difficulty: hard* · *Type: scenario*

**Answer.** Lost publish: the database has the schedule, the broker may not, the in-memory published set is empty after a restart, and `RecoveryScanner` sends the same token again. Committed offset without apply: the listener's error handler already moved past the record, so the same group will not read it again. The scanner still sees the outstanding task or the `RUNNING` step and publishes a task. The worker, if it stored `activity_completion`, publishes the stored result without executing. If it did not store the row, the activity runs again. `TimeoutPoller` is the path when `deadline_at` or `heartbeat_deadline_at` is due. The scanner does not append a timeout.

### 6.30 Why does a query use Kafka if it appends nothing?

*Difficulty: easy* · *Type: concept*

**Answer.** The answer is a replay on a worker that has the workflow code. The engine does not depend on `workflow-sdk` and must not run the function. `POST /api/v1/workflows/{id}/queries/{name}` publishes the history and waits. The worker's `QueryTaskListener` replays and produces `workflow.query.results`. The event count in `workflow_event` does not change, including a query of a parent parked on a running child. A signal is the opposite: it appends `WORKFLOW_SIGNALED` and requires the shard. A query does not.

### 6.31 Where is backpressure on this path?

*Difficulty: medium* · *Type: trade-off*

**Answer.** `WorkflowExecutionConfig.workflowTaskExecutor` has core 4, max 8, queue 100, daemon threads, and `setWaitForTasksToCompleteOnShutdown(false)`. `ThreadPoolTaskExecutor` aborts when the pool and the queue are both full, and `WorkflowDispatcher.submit` does not catch that. The id was already added to the in-memory inflight set, so this process will not submit it again until restart. Shutdown does not wait for in-flight publishes. After a restart the set is empty and `RecoveryScanner` publishes from history. The Kafka producer wait is the 10 second `get`. There is no application-level quota and no paused consumer when the database is slow. A slow append holds a Hikari connection and a `shard_lease` row lock. `TaskListener` documents concurrency 1 by default. Phase 11 metrics that would show lag are not implemented.

**Follow-up.** What does the worker do with a flood of the same task? The second delivery hits `activity_completion` and publishes the stored result. It does not multiply stub executions after the first commit. Before that commit, two deliveries can both execute. The primary key lets one win.

### 6.32 What messaging features are specified and absent?

*Difficulty: medium* · *Type: trade-off*

**Answer.** No outbox table, no Kafka transaction in the application, no SASL, no ACLs, no topic pre-creation, and no replication factor above 1 in Compose. The transaction-state-log settings in `docker-compose.yml` do not mean the engine uses transactions. gRPC long-poll was Phase 12 and is withdrawn. A shared result group was considered and rejected because it fights the lease. The implemented carrier is direct publish after commit, per-owner engine groups, shared worker groups, and idempotent apply against Postgres. See [decisions](../final-architecture/08-decisions.md).
