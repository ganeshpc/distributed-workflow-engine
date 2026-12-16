# Engine code flow

The `engine` module is the Spring Boot process that admits an ORDER workflow, records its history, and accepts the decisions a worker makes by replaying that history. This page follows a start request through the classes that handle it.

Keep this file in the same change as the code it draws. When a class in the table below changes its thread, transaction, status write, publish, or the next class it calls, update the matching diagram and the table row. That includes the worker classes drawn on the result paths (`WorkflowTaskListener`, `QueryTaskListener`, `OrderWorkflowDecider`, `OrderWorkflowImpl`, `StickyHistoryCache`, `WorkflowRuntime`, `TaskListener`, `ActivityIdempotencyStore`, `WorkerActivityInvoker`) and the timer and signal classes (`TimerPoller`, `SignalWorkflowService`, `QueryWorkflowService`). `AGENTS.md` requires the update. A diagram that no longer matches the code is a bug.

A client posts to `POST /api/v1/workflows` with `Authorization: Bearer`. `ApiKeyAuthFilter` rejects a missing or unknown token with `401` before the body is read. The same check covers signals, queries, cancel, terminate, and the visibility list. The request thread then commits the instance as `PENDING` with the events `WORKFLOW_ADMITTED` and `WORKFLOW_TASK_SCHEDULED`, and a task token for that workflow task, and returns. A `workflow-*` thread publishes that **workflow task** on `workflow.tasks.<queue>` (`order-workflows` for ORDER, or the worker's sticky queue when the execution is sticky). The worker appends a sticky partial history to `StickyHistoryCache` and replays the full list through `OrderWorkflowImpl` on a `workflow-sdk-` thread. A version marker is one of those commands and one of those events. A sticky slice keeps it, and replay of the cached prefix plus the new events still sees it. The worker answers with commands and the token on `workflow.task.results`. The engine matches those commands with history, appends the new ones, and publishes any scheduled activity on `activity.tasks.<queue>` (`order-activities` for ORDER). Each activity result on `activity.results` names the activity token, appends an event, and schedules the next workflow task. The loop ends when an accepted command closes the workflow. A completion with an unknown token appends nothing.

History in `workflow_event` is the source of truth. `workflow_instance` and `workflow_step` are a projection that `WorkflowProjection` updates from each event in the same transaction. Each of those transactions fences the execution's stored shard, then enqueues one `visibility_task` for that shard. `VisibilityIndexer` on the server that holds the shard upserts `workflow_visibility` later, on its own thread, and that list can lag. Each transaction commits before anything it scheduled is published. The happy path ends at instance `COMPLETED` with `version` 11. The visibility insert does not change that. `GET /api/v1/workflows/{id}` reads the projection. `GET /api/v1/workflows` reads the index. The `201` body is the admit snapshot and stays `PENDING` / `version` 0. A timer, a signal, and a query are separate from that ORDER path. A timer row lives in `workflow_timer` until the owner appends `TIMER_FIRED`. A signal is appended on `POST /api/v1/workflows/{id}/signals/{name}` only by the owner. A query replays history on `workflow.queries.<queue>` from any server and appends nothing. The first accepted workflow task moves `PENDING` to `RUNNING` in that completion, including when the task schedules no activity.

Phase 21: a history server appends only for shards it holds. An HTTP start stores `floorMod(UUID.hashCode(), shard count)` on the instance. A child or a continue-as-new run copies the parent's stored shard. `ShardOwnership.fence` locks `shard_lease` inside the append transaction. The `shard-lease-` thread renews those leases from the engine `Clock`. A second server acknowledges Kafka results for shards it does not hold and does not append, mint a token, or fire a timer. It also leaves that execution's visibility tasks for the owner.

Phase 23: cancel and terminate are HTTP appends on that same fence, and they require the Phase 22 bearer token. A missing token is 401 and writes nothing. A non-owner gets 503 and writes nothing. Terminate of a parent fences the shared shard once and does not write the child. A heartbeat and a `WAITING` activity retry are matching state, not history, and only the owner records or promotes them. The heartbeat consumer group contains the owner id. The SDK still runs on the Phase 15 sticky path: a sticky task carries only the new events, and the worker replays the cached prefix plus those events before it returns the cancel command.


## Admit the request

`ApiKeyAuthFilter` runs first on the Tomcat thread and requires a bearer token on `/api/v1/**`. `BodySizeFilter` then caps the body. `WorkflowController` turns the JSON body into a `StartWorkflowCommand`. `StartWorkflowService` validates it. When this process holds no shard, an existing key returns 200 and a new key is 503. Otherwise it inserts the rows and the first two events, and only the insert winner calls `WorkflowDispatcher`.

```mermaid
flowchart TD
  post["Client<br/>POST /api/v1/workflows"]
  auth["ApiKeyAuthFilter.doFilterInternal<br/>web/ApiKeyAuthFilter.java<br/>/api/v1 and /api/v1/**<br/>Bearer token from workflow.auth.api-keys<br/>Missing or unknown returns 401<br/>Credential is not logged"]
  unauth["401 Unauthorized<br/>Generic body"]
  filter["BodySizeFilter.doFilterInternal<br/>web/BodySizeFilter.java<br/>POST, PUT, and PATCH under /api/<br/>Content-Length or counted bytes over 65536 returns 413"]
  ctrl["WorkflowController.start<br/>web/WorkflowController.java<br/>toCommand requires an object input<br/>Jackson 3 writes input to a JSON string<br/>Builds StartWorkflowCommand"]
  validate["StartWorkflowService.validate<br/>application/StartWorkflowService.java<br/>WorkflowDefinitionRegistry.findByType<br/>Default profile: ORDER via OrderWorkflowDefinition<br/>test profile also admits the probe types and TIMER_SIGNAL<br/>idempotencyKey length 1..128<br/>inputJson required"]
  bad["RestExceptionHandler.badRequest<br/>web/RestExceptionHandler.java<br/>InvalidStartWorkflowException becomes 400<br/>Generic body, no SQL"]
  hold{"StartWorkflowService.start<br/>application/StartWorkflowService.java<br/>ShardOwnership.workflowIdOnHeldShard"}
  unavailable["RestExceptionHandler.shardUnavailable<br/>web/RestExceptionHandler.java<br/>New key and this process holds no shard<br/>HTTP 503 Service Unavailable<br/>Generic body, no SQL"]
  admit["StartWorkflowService.insert<br/>application/StartWorkflowService.java<br/>Admit transaction<br/>Id on a shard this process holds, lineage_id equals that id<br/>ShardOwnership.fence locks shard_lease<br/>Instance PENDING, version 0, shard_id set, task_queue order-workflows<br/>Five steps PENDING, attempt 0, position 0..4<br/>WorkflowHistory.prepare: WORKFLOW_ADMITTED, WORKFLOW_TASK_SCHEDULED attempt 1<br/>owner_id stamped on each event<br/>saveAndFlush, then WorkflowHistory.persist<br/>TaskAttempts.mintWorkflow: random token, routing PENDING<br/>VisibilityTaskWriter enqueues one task in beforeCommit, after the fence<br/>version stays 0"]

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
  run["WorkflowExecutor.run<br/>runtime/WorkflowExecutor.java<br/>workflow- thread, no write<br/>Return when this process does not hold the stored shard"]
  build["WorkflowExecutor.buildWorkflowTask<br/>runtime/WorkflowExecutor.java<br/>Fences the stored shard, then locks the instance<br/>TaskAttempts.routeOutstanding mints a token if the schedule has none<br/>PENDING plus a sticky row: sticky queue, partial history, deadline<br/>Sticky deadline due, or no cached prefix: normal queue, full history<br/>A non-owner writes nothing<br/>Skip if this process already published that event on that queue<br/>Skip until workflow_task_dispatch_at"]
  wpub["KafkaTaskPublisher.publishWorkflowTask<br/>runtime/KafkaTaskPublisher.java<br/>Topic workflow.tasks. plus the task queue<br/>Key workflow id<br/>Value api.workflow.WorkflowTask, including the token<br/>Records the published event id and queue in memory<br/>Does not log the token"]
  rep["WorkflowExecutor.republishDueActivities<br/>runtime/WorkflowExecutor.java<br/>Fenced transaction<br/>RUNNING step inside deadline_at, next_attempt_at due<br/>Same attempt and the same activity token<br/>At most once per republish-after-ms per attempt"]
  apub["KafkaTaskPublisher.publishActivityTask<br/>runtime/KafkaTaskPublisher.java<br/>Topic activity.tasks. plus the activity queue<br/>Value api.activity.ActivityTask"]


  run --> build --> wpub
  run --> rep --> apub
```

Both publishes wait for the broker ack, up to 10 seconds, and never for a worker.

## Decide, and accept the commands

The worker is a separate process. It is on this path because the engine's next transaction runs only after its answer arrives.

```mermaid
flowchart TD
  wtopic["Topic workflow.tasks.queue<br/>Value is WorkflowTask<br/>Sticky queue carries only new events, including markers"]
  wlisten["WorkflowTaskListener.onWorkflowTask<br/>worker/src/main/java/com/workflowengine/worker/workflow/WorkflowTaskListener.java<br/>Subscribes to the worker's workflow queues and its sticky queue<br/>Group workflow-worker-workflow-tasks<br/>StickyHistoryCache extends a partial history, markers included<br/>Cache miss: completion cacheMiss true, no decision<br/>Unknown type: UNKNOWN_WORKFLOW_TYPE failure<br/>Failure text starting with UNSUPPORTED_VERSION is forwarded unchanged<br/>Any other thrown exception: DECIDER_EXCEPTION failure"]
  decide["OrderWorkflowDecider.decide<br/>worker/src/main/java/com/workflowengine/worker/workflow/OrderWorkflowDecider.java<br/>WorkflowRuntime.decide runs OrderChange.implementation<br/>which is OrderWorkflowImpl unless a test deploys another class<br/>on a workflow-sdk thread, not this listener<br/>Replays the cached prefix plus the new events<br/>Activity calls park until the recorded result<br/>A child call parks the same way. A version marker does not park<br/>Returns every command up to the first one history cannot answer<br/>Completion echoes the token and the sticky queue"]
  rtopic["Topic workflow.task.results<br/>Value is WorkflowTaskCompletion"]
  rlisten["WorkflowTaskResultListener.onResult<br/>runtime/WorkflowTaskResultListener.java<br/>Group workflow-engine-workflow-tasks plus this server owner id<br/>Calls WorkflowExecutor.onWorkflowTaskCompleted<br/>A shard this process does not hold is acknowledged and not appended"]
  lock["WorkflowExecutor.applyWorkflowTaskCompletion<br/>runtime/WorkflowExecutor.java<br/>One transaction<br/>ShardOwnership.fence on the stored shard first<br/>Unknown token: discard, no history write<br/>cacheMiss: TaskAttempts.forceNormal only after the fence, no history write<br/>Then instance SELECT FOR UPDATE, and the parent when this run is a child, smaller id first<br/>Parent and child share the shard<br/>Stale token, closed execution, or not the owner: discard, no history write"]
  match{"CommandMatcher.match<br/>runtime/CommandMatcher.java<br/>Command i must match recorded command event i<br/>ACTIVITY_SCHEDULED name, TIMER_STARTED id and duration,<br/>MARKER_RECORDED change id and version,<br/>CHILD_WORKFLOW_STARTED type and id, WORKFLOW_CONTINUED_AS_NEW,<br/>WORKFLOW_COMPLETED, WORKFLOW_FAILED, WORKFLOW_CANCELED<br/>A marker, a timer, and a child start do not close the workflow"}
  reject["WorkflowExecutor.failWorkflowTask<br/>runtime/WorkflowExecutor.java<br/>Append WORKFLOW_TASK_FAILED: NON_DETERMINISTIC, BAD_COMMAND, UNSUPPORTED_VERSION, or WORKER_FAILURE<br/>Append WORKFLOW_TASK_SCHEDULED attempt plus 1<br/>Nothing for the commands. The execution stays open"]
  accept["WorkflowExecutor.applyWorkflowTaskCompletion<br/>runtime/WorkflowExecutor.java<br/>Append WORKFLOW_TASK_COMPLETED, which moves PENDING to RUNNING<br/>One event per new command, including TIMER_STARTED and MARKER_RECORDED<br/>START_CHILD_WORKFLOW and CONTINUE_AS_NEW admit the new run via LinkedExecutions on the parent's shard<br/>Continue-as-new deletes unfired workflow_timer rows and does not copy signals<br/>The new run copies task_queue and shard_id and does not copy stickiness<br/>Follow-up WORKFLOW_TASK_SCHEDULED if a result, signal, timer fire, cancel request, or child close arrived after the task<br/>CANCEL_WORKFLOW appends WORKFLOW_CANCELED"]
  proj["WorkflowHistory.append and WorkflowProjection.apply<br/>history/WorkflowHistory.java, history/WorkflowProjection.java<br/>event_id = last_event_id plus 1<br/>WORKFLOW_TASK_COMPLETED: PENDING becomes RUNNING<br/>ACTIVITY_SCHEDULED: row RUNNING, attempt 1, deadline_at, next_attempt_at<br/>instance stays RUNNING, or COMPENSATING for COMPENSATE_*<br/>MARKER_RECORDED, TIMER_STARTED, TIMER_FIRED, WORKFLOW_SIGNALED: no further status change<br/>WORKFLOW_COMPLETED: COMPLETED, output_json<br/>WORKFLOW_FAILED: COMPENSATED or FAILED<br/>WORKFLOW_CONTINUED_AS_NEW: CONTINUED_AS_NEW<br/>WORKFLOW_CANCELED: CANCELED. WORKFLOW_TERMINATED: TERMINATED<br/>VisibilityTaskWriter keeps one task per execution, including shard_id, for the transaction's last event<br/>version plus 1 at commit"]
  after["WorkflowExecutor.afterCommit<br/>runtime/WorkflowExecutor.java<br/>Publish new activity tasks<br/>Publish the retry, the follow-up, and each new run's workflow task<br/>The new run's token is minted on that first route, inside a fenced transaction"]

  wtopic --> wlisten --> decide --> wlisten --> rtopic --> rlisten --> lock --> match
  match -->|"mismatch or invalid extension"| reject --> proj
  match -->|"matches, extension valid"| accept --> proj
  proj --> after
```

`WORKFLOW_FAILED` projects as `COMPENSATED` when at least one compensation ran and every compensation row is `COMPLETED`, and as `FAILED` otherwise. A rejected task never closes or advances the workflow; it is retried with backoff (`retry-initial-backoff-ms`, doubled per attempt, capped at `retry-max-backoff-ms`).

## Apply an activity result

```mermaid
flowchart TD
  task["Topic activity.tasks.queue<br/>Value is ActivityTask"]
  listen["TaskListener.onTask<br/>worker/src/main/java/com/workflowengine/worker/TaskListener.java<br/>Group workflow-worker-tasks<br/>Completion echoes the task token"]
  store["ActivityIdempotencyStore.find<br/>worker/src/main/java/com/workflowengine/worker/idempotency/ActivityIdempotencyStore.java<br/>Key workflowId, stepName, attempt<br/>Table activity_completion"]
  hit["TaskListener.onTask<br/>worker/src/main/java/com/workflowengine/worker/TaskListener.java<br/>Publish the stored ActivityCompletion<br/>Activity.execute is not called"]
  invoke["WorkerActivityInvoker.invoke<br/>worker/src/main/java/com/workflowengine/worker/WorkerActivityInvoker.java<br/>Activity beans in com.workflowengine.worker.activity<br/>Lookup miss: UNKNOWN_ACTIVITY<br/>Thrown exception: ACTIVITY_EXCEPTION<br/>Stub success or STUB_FORCED_FAILURE"]
  record["ActivityIdempotencyStore.record<br/>worker/src/main/java/com/workflowengine/worker/idempotency/ActivityIdempotencyStore.java<br/>Commit the completion row<br/>TaskListener then publishes it"]
  results["Topic activity.results<br/>Value is ActivityCompletion"]
  result["ActivityResultListener.onResult<br/>runtime/ActivityResultListener.java<br/>Group workflow-engine plus this server owner id<br/>Calls WorkflowExecutor.onActivityResult<br/>A shard this process does not hold is acknowledged and not appended"]
  apply["WorkflowExecutor.applyActivityResult<br/>runtime/WorkflowExecutor.java<br/>One transaction<br/>ShardOwnership.fence on the stored shard first, including when the token is absent<br/>Unknown token: discard after the fence, no history write<br/>Then instance SELECT FOR UPDATE<br/>Step must be RUNNING at the same attempt<br/>Otherwise consume the token and discard, no history write"]

  append["WorkflowHistory.append<br/>history/WorkflowHistory.java<br/>ACTIVITY_COMPLETED: row COMPLETED, output stored<br/>a compensation marks its forward row COMPENSATED<br/>ACTIVITY_FAILED: row FAILED, instance status unchanged"]
  next["WorkflowExecutor.scheduleWorkflowTaskIfIdle<br/>runtime/WorkflowExecutor.java<br/>Append WORKFLOW_TASK_SCHEDULED attempt 1 when none is outstanding<br/>Otherwise the outstanding task's completion schedules the follow-up<br/>afterCommit publishes it"]

  task --> listen --> store
  store -->|"row exists"| hit --> results
  store -->|miss| invoke --> record --> results
  results --> result --> apply --> append --> next
```

A retryable activity failure does not take the append edge. The fenced transaction moves `activity_retry` to `WAITING`, consumes the token, and appends nothing. The owner publishes the next attempt when `next_attempt_at` is due. A non-owner's fence rejects the result and the heartbeat. The engine never decides what a final failure means. A forward failure of `CREATE_ORDER` reaches `OrderWorkflowImpl`, which has nothing to undo and sends `FAIL_WORKFLOW`: `FAILED` at `version` 3. A failure of `PROCESS_PAYMENT` after two completed activities makes the function schedule `COMPENSATE_RESERVE_INVENTORY`, then `COMPENSATE_CREATE_ORDER`, then `FAIL_WORKFLOW`: `COMPENSATED` at `version` 11. An exception that is not an activity failure, a child-workflow failure, `WorkflowFailure`, `ContinueAsNew`, or `CanceledFailure` fails the workflow task and does not close the execution. `ContinueAsNew` closes the run and admits the next one. `CanceledFailure` closes the run as `CANCELED`. An uncaught child failure closes the parent with `FAIL_WORKFLOW`.

## Recover a lost task, and time out

These classes do not run on the POST thread. They act after the request has returned, or after a restart.

```mermaid
flowchart TD
  readyScan["RecoveryScanner.onReady<br/>RecoveryScanner.scheduled<br/>runtime/RecoveryScanner.java<br/>ApplicationReadyEvent, then every recovery interval<br/>Thread schedule- from WorkflowExecutionConfig"]
  scan["RecoveryScanner.scan<br/>runtime/RecoveryScanner.java<br/>WorkflowInstanceRepository.findByStatusIn<br/>Statuses PENDING, RUNNING, COMPENSATING<br/>Skip a shard this process does not hold"]
  hist["RecoveryScanner.due<br/>runtime/RecoveryScanner.java<br/>WorkflowHistory.read<br/>No WORKFLOW_TASK_SCHEDULED: Phase 13 execution, WARN and skip<br/>outstandingWorkflowTask disagrees with the row: ERROR and skip"]
  submit["RecoveryScanner.due<br/>runtime/RecoveryScanner.java<br/>Outstanding task due and not published by this process<br/>or a RUNNING activity republish is due<br/>WorkflowDispatcher.submit, then WorkflowExecutor.run"]
  readyPoll["TimeoutPoller.onReady<br/>TimeoutPoller.scheduled<br/>runtime/TimeoutPoller.java<br/>ApplicationReadyEvent, then every timeout interval"]
  poll["TimeoutPoller.scan<br/>runtime/TimeoutPoller.java<br/>Statuses PENDING, RUNNING, COMPENSATING<br/>Skip a shard this process does not serve<br/>Activity deadline_at, heartbeat_deadline_at, or workflow_task_deadline_at due<br/>Promotes a due activity_retry row that is WAITING<br/>Does not use WorkflowDispatcher"]
  timeout["WorkflowExecutor.applyTimeouts<br/>runtime/WorkflowExecutor.java<br/>One transaction<br/>ShardOwnership.fence, then instance SELECT FOR UPDATE<br/>A due heartbeat or start-to-close deadline fails the attempt. A retryable failure schedules the next attempt and appends nothing<br/>The final attempt appends ACTIVITY_TIMED_OUT (TIMED_OUT or HEARTBEAT_TIMEOUT) and consumes the activity token<br/>WORKFLOW_TASK_TIMED_OUT plus WORKFLOW_TASK_SCHEDULED attempt plus 1<br/>afterCommit publishes the workflow task<br/>When those deadlines are not due, republishWorkflowTaskIfNeeded<br/>redirects a sticky task whose schedule-to-start deadline has passed<br/>only for the owner, appending nothing"]

  readyScan --> scan --> hist --> submit
  readyPoll --> poll --> timeout
```

`WorkflowExecutor` remembers in memory which workflow task this process last published for each execution. After a crash that record is empty, so the startup scan republishes every outstanding workflow task; that is how a task lost between its commit and its publish is recovered. A task that was published but never answered times out and is retried. `WorkflowDispatcher` keeps an inflight set so the scanner does not start a second `run` for the same id. `FAILED`, `COMPLETED`, `COMPENSATED`, `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED` are terminal; the scanner does not select them, and an idempotent `POST` does not submit them.

## Start a child, or continue as new

Phase 19. Both happen inside the workflow-task completion transaction, after `CommandMatcher` accepts the new command. `LinkedExecutions` does not publish. `afterCommit` publishes the new run's workflow task, and the parent's task when a child close scheduled one.

```mermaid
flowchart TD
  cmd{"New command"}
  child["LinkedExecutions.startChild<br/>runtime/LinkedExecutions.java<br/>Same transaction as the parent<br/>Append CHILD_WORKFLOW_STARTED<br/>Insert the child PENDING, version 0, shard_id copied from the parent, on the child's task queue<br/>WORKFLOW_ADMITTED records the parent<br/>Idempotency key child:parent:task:index<br/>No flush and no sticky copy, so the parent @Version rises once<br/>The child's token is minted when its first task is routed"]
  can["LinkedExecutions.continueAsNew<br/>runtime/LinkedExecutions.java<br/>Append WORKFLOW_CONTINUED_AS_NEW<br/>Insert the next run, same lineage, parent, and shard_id<br/>Idempotency key can:closedRun<br/>Status CONTINUED_AS_NEW, output null"]
  close{"Child run just closed<br/>COMPLETED, FAILED, or COMPENSATED"}
  note["LinkedExecutions.notifyParent<br/>runtime/LinkedExecutions.java<br/>Parent locked, smaller id first<br/>CHILD_WORKFLOW_COMPLETED or CHILD_WORKFLOW_FAILED<br/>Schedule the parent's workflow task when it is idle<br/>A terminal parent, including CONTINUED_AS_NEW, is left alone"]
  pub["WorkflowExecutor.afterCommit<br/>runtime/WorkflowExecutor.java<br/>Publish each scheduled workflow task after commit"]

  cmd -->|START_CHILD_WORKFLOW| child --> pub
  cmd -->|CONTINUE_AS_NEW| can --> pub
  close --> note --> pub
```

A crash before commit leaves neither the command event nor the new run. A crash after commit leaves both. `RecoveryScanner` republishes the new run's outstanding workflow task. `GET` returns the run whose id was requested and does not follow `continuedWorkflowId`.

## Fire a timer, accept a signal, answer a query

These paths do not run the ORDER activities. `TimeoutPoller` is not the timer.

```mermaid
flowchart TD
  sleep["Workflow.sleep<br/>workflow-sdk Workflow.java<br/>START_TIMER command, timer id 1, 2, ...<br/>Parks until TIMER_FIRED is in history"]
  accept["WorkflowExecutor.applyWorkflowTaskCompletion<br/>runtime/WorkflowExecutor.java<br/>Appends TIMER_STARTED<br/>fire_at is the engine Clock plus the duration<br/>Inserts workflow_timer in the same transaction"]
  poll["TimerPoller.scan<br/>runtime/TimerPoller.java<br/>schedule- thread<br/>At most workflow.timer.batch-size due rows<br/>WorkflowExecutor.fireTimer"]
  fired["WorkflowExecutor.applyTimerFired<br/>runtime/WorkflowExecutor.java<br/>One transaction, instance lock<br/>Appends TIMER_FIRED, deletes the timer row<br/>Schedules a workflow task when none is outstanding"]
  postSig["WorkflowController.signal<br/>web/WorkflowController.java<br/>POST /api/v1/workflows/id/signals/name<br/>JSON body, not logged"]
  sig["SignalWorkflowService.signal<br/>application/SignalWorkflowService.java<br/>WorkflowExecutor.signal<br/>404 unknown, 409 closed when the owner handles it, 503 when this process does not hold the shard<br/>Appends WORKFLOW_SIGNALED<br/>Schedules a workflow task when none is outstanding<br/>Otherwise the open task's completion schedules the follow-up"]
  postQ["WorkflowController.query<br/>web/WorkflowController.java<br/>POST /api/v1/workflows/id/queries/name"]
  qsvc["QueryWorkflowService.query<br/>application/QueryWorkflowService.java<br/>Reads history, does not lock, appends nothing"]
  qpub["KafkaTaskPublisher.publishQuery<br/>runtime/KafkaTaskPublisher.java<br/>Topic workflow.queries. plus the task queue<br/>QueryDispatcher waits workflow.query.timeout-ms"]
  qlisten["QueryTaskListener.onQuery<br/>worker workflow/QueryTaskListener.java<br/>Separate consumer from WorkflowTaskListener<br/>WorkflowRuntime.query runs the handler<br/>Publishes workflow.query.results"]
  qback["QueryResultListener.onResult<br/>runtime/QueryResultListener.java<br/>Completes the HTTP wait<br/>200 result, 504 on timeout, 503 if publish fails"]

  sleep --> accept --> poll --> fired
  postSig --> sig
  postQ --> qsvc --> qpub --> qlisten --> qback
```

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
  enqueue["VisibilityTaskWriter.enqueue<br/>visibility/VisibilityTaskWriter.java<br/>Replaces any earlier snapshot for that execution in this transaction<br/>Copies shard_id, task queue, and parent id<br/>No flush, no version bump here"]
  commit["beforeCommit inserts one visibility_task per execution touched<br/>Client UUID, event_id = last event, shard_id<br/>type, status, start time, close time if terminal, task queue, parent id<br/>Same commit as the history events<br/>A rejected fence rolls the task back<br/>version still plus 1 for the whole transaction"]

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
| `ApiKeyAuthFilter` | `web/ApiKeyAuthFilter.java` | HTTP | Requires a bearer API key on `/api/v1/**`, including the visibility list, signals, queries, cancel, and terminate. Writes 401. Does not log the credential. Runs before the body-size filter. |
| `BodySizeFilter` | `web/BodySizeFilter.java` | HTTP | Rejects an authenticated `/api/` body over 64 KB with 413. |
| `WorkflowController` | `web/WorkflowController.java` | HTTP | Admits on POST, loads a projection snapshot on GET by id, lists the visibility index on GET of the collection, appends a signal, cancel, or terminate for the shard owner, and waits for a query. |
| `WorkflowResponses` | `web/WorkflowResponses.java` | HTTP | Turns a snapshot or a visibility page into the JSON body. The list body has no input, output, or idempotency key. |
| `RestExceptionHandler` | `web/RestExceptionHandler.java` | HTTP | Generic 400, 404, 409, 413, 503, 504, and 500 bodies. 401 is written by the auth filter. A new key, or a signal, cancel, or terminate on a shard this process does not hold, is 503. |
| `StartWorkflowService` | `application/StartWorkflowService.java` | HTTP | Validates, picks an id on a shard this process holds, fences that lease, commits the admit transaction with `WORKFLOW_ADMITTED`, the first workflow task, and its token, submits only the insert winner. |
| `AdmissionResult` | `application/AdmissionResult.java` | HTTP | `created` true is the 201 path. `created` false is the 200 path. |
| `GetWorkflowService` | `application/GetWorkflowService.java` | HTTP | Returns the committed projection for GET. |
| `WorkflowDefinitionRegistry` | `domain/WorkflowDefinitionRegistry.java` | any | Maps `ORDER` to `OrderWorkflowDefinition`. |
| `OrderWorkflowDefinition` | `definition/OrderWorkflowDefinition.java` | any | Projection layout: five forward names and their compensators. Workflow queue `order-workflows`, activity queue `order-activities`. Does not decide. |
| `WorkflowInstanceRepository` | `persistence/WorkflowInstanceRepository.java` | any | Loads and inserts the instance and its steps. |
| `WorkflowExecutionConfig` | `config/WorkflowExecutionConfig.java` | startup | Builds the `workflow-` pool, the `schedule-` thread, and the `visibility-` thread. |
| `WorkflowDispatcher` | `runtime/WorkflowDispatcher.java` | HTTP or `schedule-` | One inflight `run` per id on `workflowTaskExecutor`. |
| `WorkflowExecutor` | `runtime/WorkflowExecutor.java` | `workflow-*`, Kafka listeners, HTTP, or `schedule-` | `run` publishes for a held stored shard and promotes a due `WAITING` activity retry. `onWorkflowTaskCompleted`, `onActivityResult`, `signal`, `fireTimer`, `cancel`, `terminate`, `heartbeat`, and `timeoutIfDue` each fence that shard, then run one locked transaction, then `afterCommit` publishes. A result or heartbeat for another shard is acknowledged and not applied. A signal, cancel, or terminate from a non-owner throws and appends nothing. Terminate fences once and does not write a child on the same shard. The first accepted workflow task moves `PENDING` to `RUNNING`. A marker, a timer, and `WORKFLOW_CANCELED` are appended in the workflow-task completion. A child close locks the parent too, smaller id first. Both rows share the shard. Continue-as-new and terminate drop unfired timers. Terminate also deletes `activity_retry` rows. A heartbeat does not append and does not change `@Version`. A sticky miss or an expired sticky route republishes without appending, and only after the fence. |
| `LinkedExecutions` | `runtime/LinkedExecutions.java` | caller's transaction | Admits a child or a continued run on the caller's stored shard in that transaction, copies `task_queue`, and appends the parent's child result when a child run closes. `WorkflowHistory.persist` enqueues that new run for visibility without an extra version bump. Continue-as-new deletes unfired timers and does not copy signals. Does not publish, does not flush, and does not copy stickiness. The new run's token is minted on first publish. |
| `CommandMatcher` | `runtime/CommandMatcher.java` | caller's | Pure match-or-extend check. A timer matches id and duration and does not close the workflow. A marker matches change id and version and does not close the workflow. A child start must repeat the child type and id. `WORKFLOW_CANCELED` closes the run. Returns the new commands or a rejection cause. |
| `WorkflowHistory` | `history/WorkflowHistory.java` | the caller's transaction | Assigns `event_id`, stamps `owner_id`, applies the projection, persists `workflow_event`, and enqueues one visibility task after the caller has fenced the shard. |
| `WorkflowProjection` | `history/WorkflowProjection.java` | the caller's transaction | Applies one event to `workflow_instance` and `workflow_step`, including the outstanding workflow task's dispatch time and deadline. `WORKFLOW_TASK_COMPLETED` moves `PENDING` to `RUNNING`. `MARKER_RECORDED`, `TIMER_STARTED`, `TIMER_FIRED`, and `WORKFLOW_SIGNALED` do not. `WORKFLOW_CANCELED` and `WORKFLOW_TERMINATED` close the run. |
| `TaskAttempts` | `matching/TaskAttempts.java` | the caller's fenced transaction | Mints random task tokens, routes a workflow task to the sticky or normal queue, and drops a consumed token. Does not append history and does not log the token. |
| `ActivityRetries` | `matching/ActivityRetries.java` | Inside the caller's fenced transaction | Heartbeat and retry rows. Not history. A `WAITING` row is published when `next_attempt_at` is due, with a new task token, and only after the shard fence. |
| `KafkaTaskPublisher` | `runtime/KafkaTaskPublisher.java` | any engine thread, after commit | Sends `WorkflowTask` on `workflow.tasks.<queue>`, `ActivityTask` on `activity.tasks.<queue>`, and a heartbeat reply on `activity.heartbeat.results`. |
| `WorkflowTaskResultListener` | `runtime/WorkflowTaskResultListener.java` | Kafka listener | Delivers `WorkflowTaskCompletion` to `onWorkflowTaskCompleted`. Group id includes this server's owner id. |
| `ActivityResultListener` | `runtime/ActivityResultListener.java` | Kafka listener | Delivers `ActivityCompletion` to `onActivityResult`. Group id includes this server's owner id. |
| `HeartbeatListener` | `runtime/HeartbeatListener.java` | Kafka listener | Delivers `ActivityHeartbeat` to `WorkflowExecutor.heartbeat`. Group id includes this server's owner id. A non-owner does not reply. |
| `RecoveryScanner` | `runtime/RecoveryScanner.java` | `schedule-` | Reads history for shards this process holds and submits what is due and unpublished, including a due `WAITING` activity retry. |
| `TimeoutPoller` | `runtime/TimeoutPoller.java` | `schedule-` | Records due activity, heartbeat, and workflow-task deadlines on shards this process serves, promotes a due activity retry, and asks for a sticky fallback when those deadlines are not due. Not the durable timer. |
| `TimerPoller` | `runtime/TimerPoller.java` | `schedule-` | Fires due `workflow_timer` rows whose stored shard this process serves. A non-owner leaves the row. A closed run's row is deleted by the owner and not fired. |
| `ShardOwnership` | `shard/ShardOwnership.java` | `shard-lease-`, and the caller's transaction for `fence` | Acquires and renews `shard_lease`, fences appends on the stored shard, releases on shutdown. |
| `ShardLeaseEntity` | `shard/ShardLeaseEntity.java` | the caller's transaction | One `shard_lease` row: owner, epoch, engine-clock `leased_until`. |
| `QueryDispatcher` | `runtime/QueryDispatcher.java` | HTTP, completed by the query listener | Publishes a query task and waits up to `workflow.query.timeout-ms`. Appends nothing and takes no lease. |
| `QueryResultListener` | `runtime/QueryResultListener.java` | Kafka listener | Delivers `QueryCompletion` to the waiting HTTP call. The group id contains the owner id so every engine receives every reply. |
| `SignalWorkflowService` | `application/SignalWorkflowService.java` | HTTP | Validates the signal name and asks `WorkflowExecutor.signal`. Unknown id is 404. The owner of a closed run, including `CONTINUED_AS_NEW`, gets 409. A non-owner gets 503 and appends nothing. |
| `CancelWorkflowService` | `application/CancelWorkflowService.java` | HTTP | Asks `WorkflowExecutor.cancel`. 202 the first time, 200 when a cancel is already pending, 409 when the owner sees a closed run, 503 when this process does not hold the shard. A running child is abandoned. |
| `TerminateWorkflowService` | `application/TerminateWorkflowService.java` | HTTP | Asks `WorkflowExecutor.terminate`. Appends `WORKFLOW_TERMINATED` in one fenced transaction, deletes timers and activity retries for that run, and does not run workflow code or write the child. 409 when the owner sees a closed run. 503 when this process does not hold the shard. |
| `QueryWorkflowService` | `application/QueryWorkflowService.java` | HTTP | Reads history and asks `QueryDispatcher`. Does not lock the instance. Any server may query. |
| `VisibilityTaskWriter` | `visibility/VisibilityTaskWriter.java` | the append transaction | Remembers one snapshot per execution, including `shard_id`, task queue, and parent id, and inserts `visibility_task` in `beforeCommit` after the fence. Does not add a `@Version` increment. `CANCELED` and `TERMINATED` are terminal. |
| `VisibilityIndexer` | `visibility/VisibilityIndexer.java` | `visibility-` | Drains due tasks for shards this process holds. Upserts `workflow_visibility` only when `event_id` moves forward, then deletes the task. |
| `VisibilityQuery` | `visibility/VisibilityQuery.java` | HTTP | Reads the index for the list. Any server may list. |
| `WorkflowTaskListener` | `worker/src/main/java/com/workflowengine/worker/workflow/WorkflowTaskListener.java` | worker listener | Extends the sticky cache or reports a miss, runs the decider, and publishes `WorkflowTaskCompletion` with the token and sticky queue. The listener thread waits; it does not run the workflow function. A failure text that starts with `UNSUPPORTED_VERSION` is forwarded unchanged. |
| `QueryTaskListener` | `worker/src/main/java/com/workflowengine/worker/workflow/QueryTaskListener.java` | worker query listener | Replays full history and runs the named query handler. Separate consumer from the workflow-task listener. Publishes `QueryCompletion`. Appends nothing. |
| `OrderWorkflowDecider` | `worker/src/main/java/com/workflowengine/worker/workflow/OrderWorkflowDecider.java` | worker listener | Adapter: checks the ORDER definition version and calls `WorkflowRuntime.decide` on `OrderChange.implementation()`, which is `OrderWorkflowImpl` unless a test deploys another class, using the expanded history. A worker failure is rethrown so the listener reports it. |
| `StickyHistoryCache` | `worker/src/main/java/com/workflowengine/worker/workflow/StickyHistoryCache.java` | worker listener | LRU cache of replayed history, keyed by run id, default 1000 executions. A gap is a miss. A different run id does not reuse the entry. Marker, timer, signal, cancel, and child events stay in the prefix. The SDK replays the cached prefix plus the new events. |
| `WorkflowRuntime` | `workflow-sdk/src/main/java/com/workflowengine/sdk/WorkflowRuntime.java` | caller waits; function on `workflow-sdk-` | Borrows one of 8 pooled threads, replays the workflow function from the first event, returns every command or a worker failure. A timer parks until `TIMER_FIRED`. A child call parks until `CHILD_WORKFLOW_COMPLETED` or `CHILD_WORKFLOW_FAILED`. `ContinueAsNew` becomes `CONTINUE_AS_NEW`. `CanceledFailure` becomes `CANCEL_WORKFLOW`. A marker does not park. |
| `OrderWorkflowImpl` | `worker/src/main/java/com/workflowengine/worker/workflow/OrderWorkflowImpl.java` | `workflow-sdk-` | Deployed ORDER saga. Activity stubs park for a recorded result. Compensation is a try/catch. It catches `CanceledFailure`, compensates inside `Workflow.runDetached`, and rethrows. It does not call `getVersion`. |
| `TaskListener` | `worker/src/main/java/com/workflowengine/worker/TaskListener.java` | worker listener | Consumes an `ActivityTask`, skips a stored attempt, publishes `ActivityCompletion` with the same token. A heartbeat uses that token and does not append history. |
| `ActivityIdempotencyStore` | `worker/src/main/java/com/workflowengine/worker/idempotency/ActivityIdempotencyStore.java` | worker listener | `find` and `record` on `activity_completion`. |
| `WorkerActivityInvoker` | `worker/src/main/java/com/workflowengine/worker/WorkerActivityInvoker.java` | worker listener | Looks up the `Activity` bean and calls `execute`. |
| `WorkflowTask`, `WorkflowTaskCompletion`, `WorkflowCommand`, `HistoryEvent` | `engine-api/src/main/java/com/workflowengine/api/workflow/` | Kafka | Workflow-task and command records. JSON inside them stays text. |
| `ActivityTask` | `engine-api/src/main/java/com/workflowengine/api/activity/ActivityTask.java` | Kafka | Activity task record: token, queue, and `ActivityContext`. |
| `ActivityCompletion` | `engine-api/src/main/java/com/workflowengine/api/activity/ActivityCompletion.java` | Kafka | Activity result record, including the token. |
