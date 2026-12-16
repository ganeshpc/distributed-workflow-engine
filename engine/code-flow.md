# Engine code flow

The `engine` module is the Spring Boot process that admits an ORDER workflow, records its history, and accepts the decisions a worker makes by replaying that history. This page follows a start request through the classes that handle it.

Keep this file in the same change as the code it draws. When a class in the table below changes its thread, transaction, status write, publish, or the next class it calls, update the matching diagram and the table row. That includes the worker classes drawn on the result paths (`WorkflowTaskListener`, `OrderWorkflowDecider`, `OrderWorkflowImpl`, `TaskListener`, `ActivityIdempotencyStore`, `WorkerActivityInvoker`). `AGENTS.md` requires the update. A diagram that no longer matches the code is a bug.

A client posts to `POST /api/v1/workflows`. The request thread commits the instance as `PENDING` with the events `WORKFLOW_ADMITTED` and `WORKFLOW_TASK_SCHEDULED`, and returns. A `workflow-*` thread publishes that **workflow task** on `workflow.tasks`. The worker replays the history through `OrderWorkflowImpl` on a `workflow-sdk-` thread and answers with commands on `workflow.task.results`. The engine matches those commands with history, appends the new ones, and publishes any scheduled activity on `activity.tasks`. Each activity result on `activity.results` appends an event and schedules the next workflow task. The loop ends when an accepted command closes the workflow.

History in `workflow_event` is the source of truth. `workflow_instance` and `workflow_step` are a projection that `WorkflowProjection` updates from each event in the same transaction. Each transaction commits before anything it scheduled is published. The happy path ends at instance `COMPLETED` with `version` 11. `GET /api/v1/workflows/{id}` reads the projection. The `201` body is the admit snapshot and stays `PENDING` / `version` 0.

## Admit the request

`BodySizeFilter` runs first on the Tomcat thread. `WorkflowController` turns the JSON body into a `StartWorkflowCommand`. `StartWorkflowService` validates it, inserts the rows and the first two events, and only the insert winner calls `WorkflowDispatcher`.

```mermaid
flowchart TD
  post["Client<br/>POST /api/v1/workflows"]
  filter["BodySizeFilter.doFilterInternal<br/>web/BodySizeFilter.java<br/>POST, PUT, and PATCH under /api/<br/>Content-Length or counted bytes over 65536 returns 413"]
  ctrl["WorkflowController.start<br/>web/WorkflowController.java<br/>toCommand requires an object input<br/>Jackson 3 writes input to a JSON string<br/>Builds StartWorkflowCommand"]
  validate["StartWorkflowService.validate<br/>application/StartWorkflowService.java<br/>WorkflowDefinitionRegistry.findByType<br/>domain/WorkflowDefinitionRegistry.java<br/>ORDER only, via OrderWorkflowDefinition<br/>definition/OrderWorkflowDefinition.java<br/>idempotencyKey length 1..128<br/>inputJson required"]
  bad["RestExceptionHandler.badRequest<br/>web/RestExceptionHandler.java<br/>InvalidStartWorkflowException becomes 400<br/>Database unreachable becomes 503<br/>Generic body, no SQL"]
  admit["StartWorkflowService.insert<br/>application/StartWorkflowService.java<br/>Admit transaction<br/>New UUID, definition_version 1<br/>Instance PENDING, version 0, current_step null<br/>Five steps PENDING, attempt 0, position 0..4<br/>WorkflowHistory.prepare: WORKFLOW_ADMITTED, WORKFLOW_TASK_SCHEDULED attempt 1<br/>history/WorkflowHistory.java<br/>WorkflowInstanceRepository.saveAndFlush, then WorkflowHistory.persist"]
  race{"StartWorkflowService.start<br/>application/StartWorkflowService.java<br/>DataIntegrityViolationException<br/>on uq_workflow_instance_idempotency_key"}
  existing["StartWorkflowService.start<br/>application/StartWorkflowService.java<br/>WorkflowInstanceRepository.findByIdempotencyKey<br/>AdmissionResult created false<br/>application/AdmissionResult.java<br/>WorkflowController returns 200<br/>WorkflowResponses.from<br/>web/WorkflowResponses.java<br/>Dispatcher is not called"]
  submit["WorkflowDispatcher.submit<br/>runtime/WorkflowDispatcher.java<br/>Inflight set rejects a second submit<br/>WorkflowExecutionConfig.workflowTaskExecutor<br/>config/WorkflowExecutionConfig.java<br/>Threads are named workflow-"]
  created["WorkflowController.start<br/>web/WorkflowController.java<br/>HTTP 201 and Location /api/v1/workflows/id<br/>WorkflowResponses.from of the admit snapshot<br/>Still PENDING, version 0"]
  run["WorkflowExecutor.run<br/>runtime/WorkflowExecutor.java"]

  post --> filter --> ctrl --> validate
  validate -->|"invalid type, key, or input"| bad
  validate --> admit --> race
  race -->|duplicate key| existing
  race -->|"insert wins"| submit --> created
  submit --> run
```

`OrderWorkflowDefinition` supplies the projection's row layout: the five forward names `CREATE_ORDER`, `RESERVE_INVENTORY`, `PROCESS_PAYMENT`, `CREATE_SHIPMENT`, `SEND_NOTIFICATION`, and the `COMPENSATE_*` name of each. Admission copies only the forward names. A compensation row is inserted when its activity is scheduled. The definition does not choose what runs; the worker's decider does.

`RestExceptionHandler` also maps an unknown id to `404` and a body over 64 KB that surfaces during JSON parse to `413`.

## Publish the workflow task

`WorkflowExecutor.run` appends nothing. It publishes the outstanding workflow task unless this process already published that exact task, and republishes a due `RUNNING` activity. It catches an infrastructure failure, logs it with `workflowId`, and returns; the task stays outstanding in the record.

```mermaid
flowchart TD
  run["WorkflowExecutor.run<br/>runtime/WorkflowExecutor.java<br/>workflow- thread, no write"]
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
  decide["OrderWorkflowDecider.decide<br/>worker/src/main/java/com/workflowengine/worker/workflow/OrderWorkflowDecider.java<br/>WorkflowRuntime.decide runs OrderWorkflowImpl<br/>on a workflow-sdk thread, not this listener<br/>Activity calls park until the recorded result<br/>Returns every command up to the first one history cannot answer"]
  rtopic["Topic workflow.task.results<br/>Value is WorkflowTaskCompletion"]
  rlisten["WorkflowTaskResultListener.onResult<br/>runtime/WorkflowTaskResultListener.java<br/>Group workflow-engine-workflow-task-results<br/>Calls WorkflowExecutor.onWorkflowTaskCompleted"]
  lock["WorkflowExecutor.applyWorkflowTaskCompletion<br/>runtime/WorkflowExecutor.java<br/>One transaction, instance SELECT FOR UPDATE<br/>Closed execution or not the outstanding task and attempt: discard, no write"]
  match{"CommandMatcher.match<br/>runtime/CommandMatcher.java<br/>Command i must match recorded command event i<br/>ACTIVITY_SCHEDULED name, WORKFLOW_COMPLETED, WORKFLOW_FAILED<br/>CHILD_WORKFLOW_STARTED type and id, WORKFLOW_CONTINUED_AS_NEW"}
  reject["WorkflowExecutor.failWorkflowTask<br/>runtime/WorkflowExecutor.java<br/>Append WORKFLOW_TASK_FAILED: NON_DETERMINISTIC, BAD_COMMAND, or WORKER_FAILURE<br/>Append WORKFLOW_TASK_SCHEDULED attempt plus 1<br/>Nothing for the commands"]
  accept["WorkflowExecutor.applyWorkflowTaskCompletion<br/>runtime/WorkflowExecutor.java<br/>Append WORKFLOW_TASK_COMPLETED<br/>One event per new command<br/>START_CHILD_WORKFLOW and CONTINUE_AS_NEW also admit the new run via LinkedExecutions<br/>Follow-up WORKFLOW_TASK_SCHEDULED if a result arrived after the task"]
  proj["WorkflowHistory.append and WorkflowProjection.apply<br/>history/WorkflowHistory.java, history/WorkflowProjection.java<br/>event_id = last_event_id plus 1<br/>ACTIVITY_SCHEDULED: row RUNNING, attempt 1, deadline_at, next_attempt_at<br/>instance RUNNING, or COMPENSATING for COMPENSATE_*<br/>WORKFLOW_COMPLETED: COMPLETED, output_json<br/>WORKFLOW_FAILED: COMPENSATED or FAILED<br/>version plus 1 at commit"]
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
  result["ActivityResultListener.onResult<br/>runtime/ActivityResultListener.java<br/>Group workflow-engine-results<br/>Calls WorkflowExecutor.onActivityResult"]
  apply["WorkflowExecutor.applyActivityResult<br/>runtime/WorkflowExecutor.java<br/>One transaction, instance SELECT FOR UPDATE<br/>Step must be RUNNING at the same attempt<br/>Otherwise discard, no write"]
  append["WorkflowHistory.append<br/>history/WorkflowHistory.java<br/>ACTIVITY_COMPLETED: row COMPLETED, output stored<br/>a compensation marks its forward row COMPENSATED<br/>ACTIVITY_FAILED: row FAILED, instance status unchanged"]
  next["WorkflowExecutor.scheduleWorkflowTaskIfIdle<br/>runtime/WorkflowExecutor.java<br/>Append WORKFLOW_TASK_SCHEDULED attempt 1 when none is outstanding<br/>Otherwise the outstanding task's completion schedules the follow-up<br/>afterCommit publishes it"]

  task --> listen --> store
  store -->|"row exists"| hit --> results
  store -->|miss| invoke --> record --> results
  results --> result --> apply --> append --> next
```

The engine never decides what a failure means. A forward failure of `CREATE_ORDER` reaches `OrderWorkflowImpl`, which has nothing to undo and sends `FAIL_WORKFLOW`: `FAILED` at `version` 3. A failure of `PROCESS_PAYMENT` after two completed activities makes the function schedule `COMPENSATE_RESERVE_INVENTORY`, then `COMPENSATE_CREATE_ORDER`, then `FAIL_WORKFLOW`: `COMPENSATED` at `version` 11. An exception that is not an activity failure, a child-workflow failure, `WorkflowFailure`, or `ContinueAsNew` fails the workflow task and does not close the execution. `ContinueAsNew` closes the run and admits the next one. An uncaught child failure closes the parent with `FAIL_WORKFLOW`.

## Recover a lost task, and time out

These classes do not run on the POST thread. They act after the request has returned, or after a restart.

```mermaid
flowchart TD
  readyScan["RecoveryScanner.onReady<br/>RecoveryScanner.scheduled<br/>runtime/RecoveryScanner.java<br/>ApplicationReadyEvent, then every recovery interval<br/>Thread schedule- from WorkflowExecutionConfig"]
  scan["RecoveryScanner.scan<br/>runtime/RecoveryScanner.java<br/>WorkflowInstanceRepository.findByStatusIn<br/>Statuses PENDING, RUNNING, COMPENSATING"]
  hist["RecoveryScanner.due<br/>runtime/RecoveryScanner.java<br/>WorkflowHistory.read<br/>No WORKFLOW_TASK_SCHEDULED: Phase 13 execution, WARN and skip<br/>outstandingWorkflowTask disagrees with the row: ERROR and skip"]
  submit["RecoveryScanner.due<br/>runtime/RecoveryScanner.java<br/>Outstanding task due and not published by this process<br/>or a RUNNING activity republish is due<br/>WorkflowDispatcher.submit, then WorkflowExecutor.run"]
  readyPoll["TimeoutPoller.onReady<br/>TimeoutPoller.scheduled<br/>runtime/TimeoutPoller.java<br/>ApplicationReadyEvent, then every timeout interval"]
  poll["TimeoutPoller.scan<br/>runtime/TimeoutPoller.java<br/>Statuses PENDING, RUNNING, COMPENSATING<br/>Activity deadline_at or workflow_task_deadline_at due<br/>Does not use WorkflowDispatcher"]
  timeout["WorkflowExecutor.applyTimeouts<br/>runtime/WorkflowExecutor.java<br/>One transaction, instance SELECT FOR UPDATE<br/>ACTIVITY_TIMED_OUT error TIMED_OUT, attempt unchanged<br/>WORKFLOW_TASK_TIMED_OUT plus WORKFLOW_TASK_SCHEDULED attempt plus 1<br/>afterCommit publishes the workflow task"]

  readyScan --> scan --> hist --> submit
  readyPoll --> poll --> timeout
```

`WorkflowExecutor` remembers in memory which workflow task this process last published for each execution. After a crash that record is empty, so the startup scan republishes every outstanding workflow task; that is how a task lost between its commit and its publish is recovered. A task that was published but never answered times out and is retried. `WorkflowDispatcher` keeps an inflight set so the scanner does not start a second `run` for the same id. `FAILED`, `COMPLETED`, `COMPENSATED`, and `CONTINUED_AS_NEW` are terminal; the scanner does not select them, and an idempotent `POST` does not submit them.

## Start a child, or continue as new

Phase 19. Both happen inside the workflow-task completion transaction, after `CommandMatcher` accepts the new command. `LinkedExecutions` does not publish. `afterCommit` publishes the new run's workflow task, and the parent's task when a child close scheduled one.

```mermaid
flowchart TD
  cmd{"New command"}
  child["LinkedExecutions.startChild<br/>runtime/LinkedExecutions.java<br/>Same transaction as the parent<br/>Append CHILD_WORKFLOW_STARTED<br/>Insert the child PENDING, version 0<br/>WORKFLOW_ADMITTED records the parent<br/>Idempotency key child:parent:task:index<br/>No flush, so the parent @Version rises once"]
  can["LinkedExecutions.continueAsNew<br/>runtime/LinkedExecutions.java<br/>Append WORKFLOW_CONTINUED_AS_NEW<br/>Insert the next run, same lineage and parent<br/>Idempotency key can:closedRun<br/>Status CONTINUED_AS_NEW, output null"]
  close{"Child run just closed<br/>COMPLETED, FAILED, or COMPENSATED"}
  note["LinkedExecutions.notifyParent<br/>runtime/LinkedExecutions.java<br/>Parent locked, smaller id first<br/>CHILD_WORKFLOW_COMPLETED or CHILD_WORKFLOW_FAILED<br/>Schedule the parent's workflow task when it is idle<br/>A terminal parent, including CONTINUED_AS_NEW, is left alone"]
  pub["WorkflowExecutor.afterCommit<br/>runtime/WorkflowExecutor.java<br/>Publish each scheduled workflow task after commit"]

  cmd -->|START_CHILD_WORKFLOW| child --> pub
  cmd -->|CONTINUE_AS_NEW| can --> pub
  close --> note --> pub
```

A crash before commit leaves neither the command event nor the new run. A crash after commit leaves both. `RecoveryScanner` republishes the new run's outstanding workflow task. `GET` returns the run whose id was requested and does not follow `continuedWorkflowId`.

`GET` is separate from this loop.

```mermaid
flowchart TD
  get["WorkflowController.get<br/>web/WorkflowController.java<br/>GET /api/v1/workflows/id"]
  load["GetWorkflowService.get<br/>application/GetWorkflowService.java<br/>WorkflowInstanceRepository.findById<br/>Steps ordered by position<br/>Returns the committed projection, including a leftover"]
  body["WorkflowResponses.from<br/>web/WorkflowResponses.java<br/>HTTP 200 WorkflowResponse"]
  missing["RestExceptionHandler.notFound<br/>web/RestExceptionHandler.java<br/>WorkflowNotFoundException becomes 404"]

  get --> load
  load -->|row exists| body
  load -->|no row| missing
```

## Classes

Engine paths are under `engine/src/main/java/com/workflowengine/`. Worker and `engine-api` rows use their full path. Each diagram block starts with `Class.method` and names that file.

| Class | Source | Thread | What it does on this path |
|---|---|---|---|
| `BodySizeFilter` | `web/BodySizeFilter.java` | HTTP | Rejects an `/api/` body over 64 KB with 413. |
| `WorkflowController` | `web/WorkflowController.java` | HTTP | Admits on POST and loads a snapshot on GET. |
| `WorkflowResponses` | `web/WorkflowResponses.java` | HTTP | Turns a snapshot into the JSON body. |
| `RestExceptionHandler` | `web/RestExceptionHandler.java` | HTTP | Generic 400, 404, 413, 503, and 500 bodies. |
| `StartWorkflowService` | `application/StartWorkflowService.java` | HTTP | Validates, commits the admit transaction with `WORKFLOW_ADMITTED` and the first workflow task, submits only the insert winner. |
| `AdmissionResult` | `application/AdmissionResult.java` | HTTP | `created` true is the 201 path. `created` false is the 200 path. |
| `GetWorkflowService` | `application/GetWorkflowService.java` | HTTP | Returns the committed projection for GET. |
| `WorkflowDefinitionRegistry` | `domain/WorkflowDefinitionRegistry.java` | any | Maps `ORDER` to `OrderWorkflowDefinition`. |
| `OrderWorkflowDefinition` | `definition/OrderWorkflowDefinition.java` | any | Projection layout: five forward names and their compensators. Does not decide. |
| `WorkflowInstanceRepository` | `persistence/WorkflowInstanceRepository.java` | any | Loads and inserts the instance and its steps. |
| `WorkflowExecutionConfig` | `config/WorkflowExecutionConfig.java` | startup | Builds the `workflow-` pool and the `schedule-` thread. |
| `WorkflowDispatcher` | `runtime/WorkflowDispatcher.java` | HTTP or `schedule-` | One inflight `run` per id on `workflowTaskExecutor`. |
| `WorkflowExecutor` | `runtime/WorkflowExecutor.java` | `workflow-*`, Kafka listeners, or `schedule-` | `run` publishes; `onWorkflowTaskCompleted`, `onActivityResult`, and `timeoutIfDue` each run one locked append transaction, then `afterCommit` publishes. A child close locks the parent too, smaller id first. |
| `LinkedExecutions` | `runtime/LinkedExecutions.java` | caller's transaction | Admits a child or a continued run in that transaction, and appends the parent's child result when a child run closes. Does not publish and does not flush. |
| `CommandMatcher` | `runtime/CommandMatcher.java` | caller's | Pure match-or-extend check; returns the new commands or a rejection cause. Child start must repeat the child type and id. |
| `WorkflowHistory` | `history/WorkflowHistory.java` | the caller's transaction | Assigns `event_id`, applies the projection, persists `workflow_event`; reads history oldest first. |
| `WorkflowProjection` | `history/WorkflowProjection.java` | the caller's transaction | Applies one event to `workflow_instance` and `workflow_step`, including the outstanding workflow task's dispatch time and deadline. |
| `KafkaTaskPublisher` | `runtime/KafkaTaskPublisher.java` | any engine thread, after commit | Sends `WorkflowTask` on `workflow.tasks` and `ActivityContext` on `activity.tasks`. |
| `WorkflowTaskResultListener` | `runtime/WorkflowTaskResultListener.java` | Kafka listener | Delivers `WorkflowTaskCompletion` to `onWorkflowTaskCompleted`. |
| `ActivityResultListener` | `runtime/ActivityResultListener.java` | Kafka listener | Delivers `ActivityCompletion` to `onActivityResult`. |
| `RecoveryScanner` | `runtime/RecoveryScanner.java` | `schedule-` | Reads history, finds the outstanding workflow task, submits what is due and unpublished. |
| `TimeoutPoller` | `runtime/TimeoutPoller.java` | `schedule-` | Asks `timeoutIfDue` to record due activity and workflow-task deadlines. |
| `WorkflowTaskListener` | `worker/src/main/java/com/workflowengine/worker/workflow/WorkflowTaskListener.java` | worker listener | Runs the decider for the task's type and publishes `WorkflowTaskCompletion`. The listener thread waits; it does not run the workflow function. |
| `OrderWorkflowDecider` | `worker/src/main/java/com/workflowengine/worker/workflow/OrderWorkflowDecider.java` | worker listener | Adapter: checks the ORDER definition version and calls `WorkflowRuntime.decide`. A worker failure is rethrown so the listener reports it. |
| `WorkflowRuntime` | `workflow-sdk/src/main/java/com/workflowengine/sdk/WorkflowRuntime.java` | caller waits; function on `workflow-sdk-` | Borrows one of 8 pooled threads, replays the workflow function, returns every command or a worker failure. A child call parks until `CHILD_WORKFLOW_COMPLETED` or `CHILD_WORKFLOW_FAILED`. `ContinueAsNew` becomes `CONTINUE_AS_NEW`. |
| `OrderWorkflowImpl` | `worker/src/main/java/com/workflowengine/worker/workflow/OrderWorkflowImpl.java` | `workflow-sdk-` | ORDER saga. Activity stubs park for a recorded result. Compensation is a try/catch. |
| `TaskListener` | `worker/src/main/java/com/workflowengine/worker/TaskListener.java` | worker listener | Consumes an activity task, skips a stored attempt, publishes `ActivityCompletion`. |
| `ActivityIdempotencyStore` | `worker/src/main/java/com/workflowengine/worker/idempotency/ActivityIdempotencyStore.java` | worker listener | `find` and `record` on `activity_completion`. |
| `WorkerActivityInvoker` | `worker/src/main/java/com/workflowengine/worker/WorkerActivityInvoker.java` | worker listener | Looks up the `Activity` bean and calls `execute`. |
| `WorkflowTask`, `WorkflowTaskCompletion`, `WorkflowCommand`, `HistoryEvent` | `engine-api/src/main/java/com/workflowengine/api/workflow/` | Kafka | Workflow-task and command records. JSON inside them stays text. |
| `ActivityContext` | `engine-api/src/main/java/com/workflowengine/api/activity/ActivityContext.java` | Kafka | Activity task record. |
| `ActivityCompletion` | `engine-api/src/main/java/com/workflowengine/api/activity/ActivityCompletion.java` | Kafka | Activity result record. |
