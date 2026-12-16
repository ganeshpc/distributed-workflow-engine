# Engine code flow

The `engine` module is the Spring Boot process that admits an ORDER workflow, records its history, and accepts the decisions a worker makes by replaying that history. This page follows a start request through the classes that handle it.

Keep this file in the same change as the code it draws. When a class in the table below changes its thread, transaction, status write, publish, or the next class it calls, update the matching diagram and the table row. That includes the worker classes drawn on the result paths (`WorkflowTaskListener`, `OrderWorkflowDecider`, `TaskListener`, `ActivityIdempotencyStore`, `WorkerActivityInvoker`). `AGENTS.md` requires the update. A diagram that no longer matches the code is a bug.

A client posts to `POST /api/v1/workflows` with `Authorization: Bearer`. `ApiKeyAuthFilter` rejects a missing or unknown token with `401` before the body is read. The request thread then commits the instance as `PENDING` with the events `WORKFLOW_ADMITTED` and `WORKFLOW_TASK_SCHEDULED`, and returns. A `workflow-*` thread publishes that **workflow task** on `workflow.tasks`. The worker replays the history through `OrderWorkflowDecider` and answers with commands on `workflow.task.results`. The engine matches those commands with history, appends the new ones, and publishes any scheduled activity on `activity.tasks`. Each activity result on `activity.results` appends an event and schedules the next workflow task. The loop ends when an accepted command closes the workflow.

History in `workflow_event` is the source of truth. `workflow_instance` and `workflow_step` are a projection that `WorkflowProjection` updates from each event in the same transaction. Each of those transactions fences the shard, then enqueues one `visibility_task` for that shard. `VisibilityIndexer` on the server that holds the shard upserts `workflow_visibility` later, on its own thread, and that list can lag. Each transaction commits before anything it scheduled is published. The happy path ends at instance `COMPLETED` with `version` 11. The visibility insert does not change that. `GET /api/v1/workflows/{id}` reads the projection. `GET /api/v1/workflows` reads the index. The `201` body is the admit snapshot and stays `PENDING` / `version` 0.

Phase 21: a history server appends only for shards it holds. `ShardOwnership` maps `workflowId` to `floorMod(UUID.hashCode(), shard count)`, stores that on the instance, and fences `shard_lease` inside the append transaction. The `shard-lease-` thread renews those leases from the engine `Clock`. A second server acknowledges Kafka results for shards it does not hold and does not append. It also leaves that execution's visibility tasks for the owner.

## Admit the request

`ApiKeyAuthFilter` runs first on the Tomcat thread and requires a bearer token on `/api/v1/**`. `BodySizeFilter` then caps the body. `WorkflowController` turns the JSON body into a `StartWorkflowCommand`. `StartWorkflowService` validates it. When this process holds no shard, an existing key returns 200 and a new key is 503. Otherwise it inserts the rows and the first two events, and only the insert winner calls `WorkflowDispatcher`.

```mermaid
flowchart TD
  post["Client<br/>POST /api/v1/workflows"]
  auth["ApiKeyAuthFilter.doFilterInternal<br/>web/ApiKeyAuthFilter.java<br/>/api/v1 and /api/v1/**<br/>Bearer token from workflow.auth.api-keys<br/>Missing or unknown returns 401<br/>Credential is not logged"]
  unauth["401 Unauthorized<br/>Generic body"]
  filter["BodySizeFilter.doFilterInternal<br/>web/BodySizeFilter.java<br/>POST, PUT, and PATCH under /api/<br/>Content-Length or counted bytes over 65536 returns 413"]
  ctrl["WorkflowController.start<br/>web/WorkflowController.java<br/>toCommand requires an object input<br/>Jackson 3 writes input to a JSON string<br/>Builds StartWorkflowCommand"]
  validate["StartWorkflowService.validate<br/>application/StartWorkflowService.java<br/>WorkflowDefinitionRegistry.findByType<br/>domain/WorkflowDefinitionRegistry.java<br/>ORDER only, via OrderWorkflowDefinition<br/>definition/OrderWorkflowDefinition.java<br/>idempotencyKey length 1..128<br/>inputJson required"]
  bad["RestExceptionHandler.badRequest<br/>web/RestExceptionHandler.java<br/>InvalidStartWorkflowException or InvalidWorkflowListException becomes 400<br/>Generic body, no SQL"]
  hold{"StartWorkflowService.start<br/>application/StartWorkflowService.java<br/>ShardOwnership.workflowIdOnHeldShard"}
  unavailable["RestExceptionHandler.shardUnavailable<br/>web/RestExceptionHandler.java<br/>New key and this process holds no shard<br/>HTTP 503 Service Unavailable<br/>Generic body, no SQL"]
  admit["StartWorkflowService.insert<br/>application/StartWorkflowService.java<br/>Admit transaction<br/>Id on a shard this process holds<br/>ShardOwnership.fence locks shard_lease<br/>shard/ShardOwnership.java<br/>Instance PENDING, version 0, shard_id set, current_step null<br/>Five steps PENDING, attempt 0, position 0..4<br/>WorkflowHistory.prepare: WORKFLOW_ADMITTED, WORKFLOW_TASK_SCHEDULED attempt 1<br/>history/WorkflowHistory.java<br/>owner_id stamped on each event<br/>WorkflowInstanceRepository.saveAndFlush, then WorkflowHistory.persist<br/>VisibilityTaskWriter enqueues one task in beforeCommit, after the fence<br/>visibility/VisibilityTaskWriter.java<br/>version stays 0"]
  race{"StartWorkflowService.start<br/>application/StartWorkflowService.java<br/>DataIntegrityViolationException<br/>on uq_workflow_instance_idempotency_key"}
  existing["StartWorkflowService.start<br/>application/StartWorkflowService.java<br/>WorkflowInstanceRepository.findByIdempotencyKey<br/>AdmissionResult created false<br/>application/AdmissionResult.java<br/>WorkflowController returns 200<br/>WorkflowResponses.from<br/>web/WorkflowResponses.java<br/>Dispatcher is not called"]
  submit["WorkflowDispatcher.submit<br/>runtime/WorkflowDispatcher.java<br/>Inflight set rejects a second submit<br/>WorkflowExecutionConfig.workflowTaskExecutor<br/>config/WorkflowExecutionConfig.java<br/>Threads are named workflow-"]
  created["WorkflowController.start<br/>web/WorkflowController.java<br/>HTTP 201 and Location /api/v1/workflows/id<br/>WorkflowResponses.from of the admit snapshot<br/>Still PENDING, version 0"]
  run["WorkflowExecutor.run<br/>runtime/WorkflowExecutor.java"]

  post --> auth
  auth -->|"no or bad bearer"| unauth
  auth -->|"token matches"| filter --> ctrl --> validate
  validate -->|"invalid type, key, or input"| bad
  validate --> hold
  hold -->|"no shard, existing key"| existing
  hold -->|"no shard, new key"| unavailable
  hold -->|"id on a held shard"| admit --> race
  race -->|duplicate key| existing
  race -->|"insert wins"| submit --> created
  submit --> run
```

`OrderWorkflowDefinition` supplies the projection's row layout: the five forward names `CREATE_ORDER`, `RESERVE_INVENTORY`, `PROCESS_PAYMENT`, `CREATE_SHIPMENT`, `SEND_NOTIFICATION`, and the `COMPENSATE_*` name of each. Admission copies only the forward names. A compensation row is inserted when its activity is scheduled. The definition does not choose what runs; the worker's decider does.

`RestExceptionHandler` also maps an unknown id to `404` and a body over 64 KB that surfaces during JSON parse to `413`. Database unreachable on the request thread is 503 from `RestExceptionHandler.unavailable`.

## Publish the workflow task

`WorkflowExecutor.run` appends nothing. It returns immediately when this process does not hold the execution's shard. Otherwise it publishes the outstanding workflow task unless this process already published that exact task, and republishes a due `RUNNING` activity. It catches an infrastructure failure, logs it with `workflowId`, and returns; the task stays outstanding in the record.

```mermaid
flowchart TD
  run["WorkflowExecutor.run<br/>runtime/WorkflowExecutor.java<br/>workflow- thread, no write<br/>Return when this process does not hold the shard"]
  build["WorkflowExecutor.buildWorkflowTask<br/>runtime/WorkflowExecutor.java<br/>Read-only transaction<br/>Outstanding workflow_task_scheduled_event_id<br/>Skip if already published by this process<br/>Skip until workflow_task_dispatch_at<br/>History up to the scheduled event, via WorkflowHistory.readApi"]
  wpub["KafkaTaskPublisher.publishWorkflowTask<br/>runtime/KafkaTaskPublisher.java<br/>Topic workflow.tasks, key workflow id<br/>Value api.workflow.WorkflowTask<br/>Records the published task id in memory"]
  rep["WorkflowExecutor.republishDueActivities<br/>runtime/WorkflowExecutor.java<br/>RUNNING step inside deadline_at, next_attempt_at due<br/>Same attempt, no write<br/>At most once per republish-after-ms per attempt"]
  apub["KafkaTaskPublisher.publishActivityTask<br/>runtime/KafkaTaskPublisher.java<br/>Topic activity.tasks<br/>Value api.activity.ActivityContext"]

  run --> build --> wpub
  run --> rep --> apub
```

Both publishes wait for the broker ack, up to 10 seconds, and never for a worker.

## Decide, and accept the commands

The worker is a separate process. It is on this path because the engine's next transaction runs only after its answer arrives.

```mermaid
flowchart TD
  wtopic["Topic workflow.tasks<br/>Value is WorkflowTask"]
  wlisten["WorkflowTaskListener.onWorkflowTask<br/>worker/src/main/java/com/workflowengine/worker/workflow/WorkflowTaskListener.java<br/>Group workflow-worker-workflow-tasks<br/>Unknown type: UNKNOWN_WORKFLOW_TYPE failure<br/>Thrown exception: DECIDER_EXCEPTION failure"]
  decide["OrderWorkflowDecider.decide<br/>worker/src/main/java/com/workflowengine/worker/workflow/OrderWorkflowDecider.java<br/>HistoryReplay indexes recorded results<br/>Replays from the start, returns every command<br/>up to the first activity without a result"]
  rtopic["Topic workflow.task.results<br/>Value is WorkflowTaskCompletion"]
  rlisten["WorkflowTaskResultListener.onResult<br/>runtime/WorkflowTaskResultListener.java<br/>Group workflow-engine-workflow-tasks plus this server's owner id<br/>Calls WorkflowExecutor.onWorkflowTaskCompleted"]
  lock["WorkflowExecutor.applyWorkflowTaskCompletion<br/>runtime/WorkflowExecutor.java<br/>One transaction<br/>ShardOwnership.fence, then instance SELECT FOR UPDATE<br/>Not the owner, closed, or not the outstanding task: discard, no write"]
  match{"CommandMatcher.match<br/>runtime/CommandMatcher.java<br/>Command i must match recorded command event i<br/>ACTIVITY_SCHEDULED name, WORKFLOW_COMPLETED, WORKFLOW_FAILED"}
  reject["WorkflowExecutor.failWorkflowTask<br/>runtime/WorkflowExecutor.java<br/>Append WORKFLOW_TASK_FAILED: NON_DETERMINISTIC, BAD_COMMAND, or WORKER_FAILURE<br/>Append WORKFLOW_TASK_SCHEDULED attempt plus 1<br/>Nothing for the commands"]
  accept["WorkflowExecutor.applyWorkflowTaskCompletion<br/>runtime/WorkflowExecutor.java<br/>Append WORKFLOW_TASK_COMPLETED<br/>One event per new command<br/>Follow-up WORKFLOW_TASK_SCHEDULED if a result arrived after the task"]
  proj["WorkflowHistory.append and WorkflowProjection.apply<br/>history/WorkflowHistory.java, history/WorkflowProjection.java<br/>event_id = last_event_id plus 1<br/>ACTIVITY_SCHEDULED: row RUNNING, attempt 1, deadline_at, next_attempt_at<br/>instance RUNNING, or COMPENSATING for COMPENSATE_*<br/>WORKFLOW_COMPLETED: COMPLETED, output_json<br/>WORKFLOW_FAILED: COMPENSATED or FAILED<br/>VisibilityTaskWriter keeps one task for the transaction's last event<br/>version plus 1 at commit"]
  after["WorkflowExecutor.afterCommit<br/>runtime/WorkflowExecutor.java<br/>Publish new activity tasks<br/>Publish the retry or follow-up workflow task"]

  wtopic --> wlisten --> decide --> wlisten --> rtopic --> rlisten --> lock --> match
  match -->|"mismatch or invalid extension"| reject --> proj
  match -->|"matches, extension valid"| accept --> proj
  proj --> after
```

`WORKFLOW_FAILED` projects as `COMPENSATED` when at least one compensation ran and every compensation row is `COMPLETED`, and as `FAILED` otherwise. A rejected task never closes or advances the workflow; it is retried with backoff (`retry-initial-backoff-ms`, doubled per attempt, capped at `retry-max-backoff-ms`).

## Apply an activity result

```mermaid
flowchart TD
  task["Topic activity.tasks<br/>Value is ActivityContext"]
  listen["TaskListener.onTask<br/>worker/src/main/java/com/workflowengine/worker/TaskListener.java<br/>Group workflow-worker-tasks"]
  store["ActivityIdempotencyStore.find<br/>worker/src/main/java/com/workflowengine/worker/idempotency/ActivityIdempotencyStore.java<br/>Key workflowId, stepName, attempt<br/>Table activity_completion"]
  hit["TaskListener.onTask<br/>worker/src/main/java/com/workflowengine/worker/TaskListener.java<br/>Publish the stored ActivityCompletion<br/>Activity.execute is not called"]
  invoke["WorkerActivityInvoker.invoke<br/>worker/src/main/java/com/workflowengine/worker/WorkerActivityInvoker.java<br/>Activity beans in com.workflowengine.worker.activity<br/>Lookup miss: UNKNOWN_ACTIVITY<br/>Thrown exception: ACTIVITY_EXCEPTION<br/>Stub success or STUB_FORCED_FAILURE"]
  record["ActivityIdempotencyStore.record<br/>worker/src/main/java/com/workflowengine/worker/idempotency/ActivityIdempotencyStore.java<br/>Commit the completion row<br/>TaskListener then publishes it"]
  results["Topic activity.results<br/>Value is ActivityCompletion"]
  result["ActivityResultListener.onResult<br/>runtime/ActivityResultListener.java<br/>Group workflow-engine plus this server's owner id<br/>Calls WorkflowExecutor.onActivityResult"]
  apply["WorkflowExecutor.applyActivityResult<br/>runtime/WorkflowExecutor.java<br/>One transaction<br/>ShardOwnership.fence, then instance SELECT FOR UPDATE<br/>Not the owner, or step not RUNNING at the same attempt: discard, no write"]
  append["WorkflowHistory.append<br/>history/WorkflowHistory.java<br/>ACTIVITY_COMPLETED: row COMPLETED, output stored<br/>a compensation marks its forward row COMPENSATED<br/>ACTIVITY_FAILED: row FAILED, instance status unchanged"]
  next["WorkflowExecutor.scheduleWorkflowTaskIfIdle<br/>runtime/WorkflowExecutor.java<br/>Append WORKFLOW_TASK_SCHEDULED attempt 1 when none is outstanding<br/>Otherwise the outstanding task's completion schedules the follow-up<br/>afterCommit publishes it"]

  task --> listen --> store
  store -->|"row exists"| hit --> results
  store -->|miss| invoke --> record --> results
  results --> result --> apply --> append --> next
```

The engine never decides what a failure means. A forward failure of `CREATE_ORDER` reaches the decider, which has nothing to undo and sends `FAIL_WORKFLOW`: `FAILED` at `version` 3. A failure of `PROCESS_PAYMENT` after two completed activities makes the decider schedule `COMPENSATE_RESERVE_INVENTORY`, then `COMPENSATE_CREATE_ORDER`, then `FAIL_WORKFLOW`: `COMPENSATED` at `version` 11.

## Recover a lost task, and time out

These classes do not run on the POST thread. They act after the request has returned, or after a restart.

```mermaid
flowchart TD
  readyScan["RecoveryScanner.onReady<br/>RecoveryScanner.scheduled<br/>runtime/RecoveryScanner.java<br/>ApplicationReadyEvent, then every recovery interval<br/>Thread schedule- from WorkflowExecutionConfig"]
  scan["RecoveryScanner.scan<br/>runtime/RecoveryScanner.java<br/>WorkflowInstanceRepository.findByStatusIn<br/>Statuses PENDING, RUNNING, COMPENSATING<br/>Skip a shard this process does not hold"]
  hist["RecoveryScanner.due<br/>runtime/RecoveryScanner.java<br/>WorkflowHistory.read<br/>No WORKFLOW_TASK_SCHEDULED: Phase 13 execution, WARN and skip<br/>outstandingWorkflowTask disagrees with the row: ERROR and skip"]
  submit["RecoveryScanner.due<br/>runtime/RecoveryScanner.java<br/>Outstanding task due and not published by this process<br/>or a RUNNING activity republish is due<br/>WorkflowDispatcher.submit, then WorkflowExecutor.run"]
  readyPoll["TimeoutPoller.onReady<br/>TimeoutPoller.scheduled<br/>runtime/TimeoutPoller.java<br/>ApplicationReadyEvent, then every timeout interval"]
  poll["TimeoutPoller.scan<br/>runtime/TimeoutPoller.java<br/>Statuses PENDING, RUNNING, COMPENSATING<br/>Skip a shard this process does not hold<br/>Activity deadline_at or workflow_task_deadline_at due<br/>Does not use WorkflowDispatcher"]
  timeout["WorkflowExecutor.applyTimeouts<br/>runtime/WorkflowExecutor.java<br/>One transaction<br/>ShardOwnership.fence, then instance SELECT FOR UPDATE<br/>ACTIVITY_TIMED_OUT error TIMED_OUT, attempt unchanged<br/>WORKFLOW_TASK_TIMED_OUT plus WORKFLOW_TASK_SCHEDULED attempt plus 1<br/>afterCommit publishes the workflow task"]

  readyScan --> scan --> hist --> submit
  readyPoll --> poll --> timeout
```

`WorkflowExecutor` remembers in memory which workflow task this process last published for each execution. After a crash that record is empty, so the startup scan republishes every outstanding workflow task; that is how a task lost between its commit and its publish is recovered. A task that was published but never answered times out and is retried. `WorkflowDispatcher` keeps an inflight set so the scanner does not start a second `run` for the same id. `FAILED`, `COMPLETED`, and `COMPENSATED` are terminal; the scanner does not select them, and an idempotent `POST` does not submit them.

`GET` is separate from this loop.

```mermaid
flowchart TD
  get["Client<br/>GET /api/v1/workflows/id"]
  auth["ApiKeyAuthFilter.doFilterInternal<br/>web/ApiKeyAuthFilter.java<br/>Same bearer check as POST<br/>Missing or unknown returns 401"]
  unauth["401 Unauthorized<br/>Generic body"]
  ctrl["WorkflowController.get<br/>web/WorkflowController.java"]
  load["GetWorkflowService.get<br/>application/GetWorkflowService.java<br/>WorkflowInstanceRepository.findById<br/>Steps ordered by position<br/>Returns the committed projection, including a leftover"]
  body["WorkflowResponses.from<br/>web/WorkflowResponses.java<br/>HTTP 200 WorkflowResponse"]
  missing["RestExceptionHandler.notFound<br/>web/RestExceptionHandler.java<br/>WorkflowNotFoundException becomes 404"]

  get --> auth
  auth -->|"no or bad bearer"| unauth
  auth -->|"token matches"| ctrl --> load
  load -->|row exists| body
  load -->|no row| missing
```

## Index visibility, and list

The indexer is not on the path above. `VisibilityTaskWriter` only remembers a snapshot during the append transaction and inserts `visibility_task` in `beforeCommit`. `VisibilityIndexer` drains that queue afterward. `GET /api/v1/workflows` reads `workflow_visibility` and does not touch the projection. `ApiKeyAuthFilter` runs first on that GET, the same prefix check as every other `/api/v1` route. A missing or unknown token is 401 and the index is not read.

```mermaid
flowchart TD
  append["WorkflowHistory.append or persist<br/>history/WorkflowHistory.java<br/>Caller's append transaction, after ShardOwnership.fence"]
  enqueue["VisibilityTaskWriter.enqueue<br/>visibility/VisibilityTaskWriter.java<br/>Replaces any earlier snapshot in this transaction<br/>Copies shard_id<br/>No flush, no version bump here"]
  commit["beforeCommit inserts one visibility_task<br/>Client UUID, event_id = last event, shard_id<br/>type, status, start time, close time if terminal<br/>Same commit as the history events<br/>A rejected fence rolls the task back<br/>version still plus 1 for the whole transaction"]
  tick["VisibilityIndexer.scheduled<br/>visibility/VisibilityIndexer.java<br/>Thread visibility-<br/>ApplicationReadyEvent, then every visibility interval<br/>Not the request thread"]
  lock["VisibilityIndexer.drain<br/>SELECT one due row for a shard this process holds<br/>FOR UPDATE SKIP LOCKED<br/>No high-water mark<br/>At most batch-size rows, capped at 100<br/>Another owner's task stays queued"]
  upsert["VisibilityIndexer.applyLocked<br/>INSERT workflow_visibility<br/>ON CONFLICT update only when event_id is greater<br/>Delete the task in that same transaction"]
  fail["Log ERROR workflowId and eventId<br/>Push not_before one second ahead<br/>Workflow execution is unchanged"]
  list["WorkflowController.list<br/>web/WorkflowController.java<br/>GET /api/v1/workflows<br/>VisibilityQuery on the request thread"]
  page["WorkflowResponses.list<br/>web/WorkflowResponses.java<br/>No input, output, or idempotency key<br/>400 on a bad filter or token"]

  append --> enqueue --> commit --> tick --> lock --> upsert
  lock -->|apply throws| fail
  list --> page
```

A task committed after a later insert is still selected, because the indexer reads rows that exist instead of advancing a watermark. Applying event 6 and then event 5 leaves the status from event 6. Applying the same task twice does not insert a second visibility row. Two engines do not select the same shard's tasks: each drain filters on the shards that server holds.

## Classes

Engine paths are under `engine/src/main/java/com/workflowengine/`. Worker and `engine-api` rows use their full path. Each diagram block starts with `Class.method` and names that file.

| Class | Source | Thread | What it does on this path |
|---|---|---|---|
| `ApiKeyAuthFilter` | `web/ApiKeyAuthFilter.java` | HTTP | Requires a bearer API key on `/api/v1/**`, including the visibility list. Writes 401. Does not log the credential. Runs before the body-size filter. |
| `BodySizeFilter` | `web/BodySizeFilter.java` | HTTP | Rejects an authenticated `/api/` body over 64 KB with 413. |
| `WorkflowController` | `web/WorkflowController.java` | HTTP | Admits on POST, loads a projection snapshot on GET by id, and lists the visibility index on GET of the collection. |
| `WorkflowResponses` | `web/WorkflowResponses.java` | HTTP | Turns a snapshot or a visibility page into the JSON body. The list body has no input, output, or idempotency key. |
| `RestExceptionHandler` | `web/RestExceptionHandler.java` | HTTP | Generic 400, 404, 413, 503, and 500 bodies. 401 is written by the auth filter. |
| `StartWorkflowService` | `application/StartWorkflowService.java` | HTTP | Validates, picks an id on a shard this process holds, fences that lease, commits the admit transaction with `WORKFLOW_ADMITTED` and the first workflow task, submits only the insert winner. |
| `AdmissionResult` | `application/AdmissionResult.java` | HTTP | `created` true is the 201 path. `created` false is the 200 path. |
| `GetWorkflowService` | `application/GetWorkflowService.java` | HTTP | Returns the committed projection for GET. |
| `WorkflowDefinitionRegistry` | `domain/WorkflowDefinitionRegistry.java` | any | Maps `ORDER` to `OrderWorkflowDefinition`. |
| `OrderWorkflowDefinition` | `definition/OrderWorkflowDefinition.java` | any | Projection layout: five forward names and their compensators. Does not decide. |
| `WorkflowInstanceRepository` | `persistence/WorkflowInstanceRepository.java` | any | Loads and inserts the instance and its steps. |
| `WorkflowExecutionConfig` | `config/WorkflowExecutionConfig.java` | startup | Builds the `workflow-` pool, the `schedule-` thread, and the `visibility-` thread. |
| `WorkflowDispatcher` | `runtime/WorkflowDispatcher.java` | HTTP or `schedule-` | One inflight `run` per id on `workflowTaskExecutor`. |
| `WorkflowExecutor` | `runtime/WorkflowExecutor.java` | `workflow-*`, Kafka listeners, or `schedule-` | `run` publishes for a held shard; `onWorkflowTaskCompleted`, `onActivityResult`, and `timeoutIfDue` each fence the shard, then run one locked append transaction, then `afterCommit` publishes. A result for another shard is acknowledged and not appended. |
| `CommandMatcher` | `runtime/CommandMatcher.java` | caller's | Pure match-or-extend check; returns the new commands or a rejection cause. |
| `WorkflowHistory` | `history/WorkflowHistory.java` | the caller's transaction | Assigns `event_id`, stamps `owner_id`, applies the projection, persists `workflow_event`, and enqueues one visibility task after the caller has fenced the shard. Reads history oldest first. |
| `WorkflowProjection` | `history/WorkflowProjection.java` | the caller's transaction | Applies one event to `workflow_instance` and `workflow_step`, including the outstanding workflow task's dispatch time and deadline. |
| `KafkaTaskPublisher` | `runtime/KafkaTaskPublisher.java` | any engine thread, after commit | Sends `WorkflowTask` on `workflow.tasks` and `ActivityContext` on `activity.tasks`. |
| `WorkflowTaskResultListener` | `runtime/WorkflowTaskResultListener.java` | Kafka listener | Delivers `WorkflowTaskCompletion` to `onWorkflowTaskCompleted`. Group id includes this server's owner id. |
| `ActivityResultListener` | `runtime/ActivityResultListener.java` | Kafka listener | Delivers `ActivityCompletion` to `onActivityResult`. Group id includes this server's owner id. |
| `RecoveryScanner` | `runtime/RecoveryScanner.java` | `schedule-` | Reads history for shards this process holds, finds the outstanding workflow task, submits what is due and unpublished. |
| `TimeoutPoller` | `runtime/TimeoutPoller.java` | `schedule-` | Asks `timeoutIfDue` to record due activity and workflow-task deadlines on shards this process holds. |
| `ShardOwnership` | `shard/ShardOwnership.java` | `shard-lease-`, and the caller's transaction for `fence` | Acquires and renews `shard_lease`, fences appends, releases on shutdown. |
| `ShardLeaseEntity` | `shard/ShardLeaseEntity.java` | the caller's transaction | One `shard_lease` row: owner, epoch, engine-clock `leased_until`. |
| `VisibilityTaskWriter` | `visibility/VisibilityTaskWriter.java` | the append transaction | Remembers one snapshot per execution, including `shard_id`, and inserts `visibility_task` in `beforeCommit` after the fence. Does not add a `@Version` increment. |
| `VisibilityIndexer` | `visibility/VisibilityIndexer.java` | `visibility-` | Drains due tasks for shards this process holds. Upserts `workflow_visibility` only when `event_id` moves forward, then deletes the task. Does not touch the projection. |
| `VisibilityQuery` | `visibility/VisibilityQuery.java` | HTTP | Reads the index for the list: filters, a capped page, and an opaque cursor. Any server may list. |
| `WorkflowTaskListener` | `worker/src/main/java/com/workflowengine/worker/workflow/WorkflowTaskListener.java` | worker listener | Runs the decider for the task's type and publishes `WorkflowTaskCompletion`. |
| `OrderWorkflowDecider` | `worker/src/main/java/com/workflowengine/worker/workflow/OrderWorkflowDecider.java` | worker listener | Deterministic ORDER saga over history: forward activities, compensation, close. |
| `TaskListener` | `worker/src/main/java/com/workflowengine/worker/TaskListener.java` | worker listener | Consumes an activity task, skips a stored attempt, publishes `ActivityCompletion`. |
| `ActivityIdempotencyStore` | `worker/src/main/java/com/workflowengine/worker/idempotency/ActivityIdempotencyStore.java` | worker listener | `find` and `record` on `activity_completion`. |
| `WorkerActivityInvoker` | `worker/src/main/java/com/workflowengine/worker/WorkerActivityInvoker.java` | worker listener | Looks up the `Activity` bean and calls `execute`. |
| `WorkflowTask`, `WorkflowTaskCompletion`, `WorkflowCommand`, `HistoryEvent` | `engine-api/src/main/java/com/workflowengine/api/workflow/` | Kafka | Workflow-task and command records. JSON inside them stays text. |
| `ActivityContext` | `engine-api/src/main/java/com/workflowengine/api/activity/ActivityContext.java` | Kafka | Activity task record. |
| `ActivityCompletion` | `engine-api/src/main/java/com/workflowengine/api/activity/ActivityCompletion.java` | Kafka | Activity result record. |
