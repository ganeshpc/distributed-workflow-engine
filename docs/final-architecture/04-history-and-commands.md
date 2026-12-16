# History and commands

History is the source of truth for one workflow execution. The rows in `workflow_instance` and `workflow_step` are a projection of that log. A worker does not read the projection to decide what happens next. It replays `HistoryEvent` values and returns `WorkflowCommand` values. The engine accepts those commands only when they line up with the command events already stored, then appends the new ones.

That is the same split Temporal uses. Temporal's history service stores an append-only event log; a workflow task worker replays it in deterministic code and returns commands; the server validates the commands against history before appending. This project keeps that split and drops the rest of Temporal's surface: there is one history table rather than a sharded history service, commands are a fixed tagged union of eight types, and an activity name may be scheduled at most once per execution. Signals, timer firings, cancel requests, and terminate are external events, not commands. Heartbeats are matching state, not events.

The types live in `engine-api` so the engine and the worker share them without either module depending on the other. `HistoryEventType` (`engine-api/src/main/java/com/workflowengine/api/workflow/HistoryEventType.java`) and `WorkflowCommandType` (`WorkflowCommandType.java` in the same package) are the closed sets. Adding a kind means a constant, an attributes record, a field on `WorkflowCommand`, and a branch in `WorkflowExecutor.applyWorkflowTaskCompletion`.

How those events are produced in a running system is [05-flows.md](05-flows.md). The tables they land in are [03-data-model.md](03-data-model.md). The records on the wire are [06-transport-and-api.md](06-transport-and-api.md).

## What the worker replays

`HistoryEvent` (`engine-api/.../workflow/HistoryEvent.java`) is one recorded event as the worker sees it. Decision code may branch only on these fields. It must not branch on the projection, on `fireAtEpochMilli`, or on anything it did not itself put into a command.

| Field | Meaning |
| --- | --- |
| `eventId` | Monotonic id within the execution, starting at 1. |
| `eventType` | `HistoryEventType`. |
| `activityName` | Activity name on `ACTIVITY_*`. Change id on `MARKER_RECORDED`. Null otherwise. |
| `scheduledEventId` | The event this one answers: `ACTIVITY_SCHEDULED`, `WORKFLOW_TASK_SCHEDULED`, or `TIMER_STARTED`. |
| `attempt` | Workflow-task attempt on `WORKFLOW_TASK_*`, activity attempt on `ACTIVITY_*`, or the chosen version on `MARKER_RECORDED`. |
| `payloadJson` | Input, output, result, signal body, child input, child result, or the next run's input. JSON text, not a parsed tree. |
| `error` | Failure text. On `WORKFLOW_TASK_FAILED` this is the cause (`NON_DETERMINISTIC`, `BAD_COMMAND`, `WORKER_FAILURE`, or `UNSUPPORTED_VERSION`). |
| `timeoutMillis` | Start-to-close timeout on `ACTIVITY_SCHEDULED`, or the timer duration on `TIMER_STARTED`. |
| `eventName` | Timer id on `TIMER_STARTED` and `TIMER_FIRED`. Signal name on `WORKFLOW_SIGNALED`. |
| `fireAtEpochMilli` | Engine-clock fire time of `TIMER_STARTED`, epoch milliseconds. Workflow code must not branch on it. |
| `parentWorkflowId` | On a child's `WORKFLOW_ADMITTED`, the parent run. Null for a root and on every other type. |
| `relatedWorkflowId` | Child run id, child lineage id, previous run, or next run, depending on the type. |
| `workflowType` | Child type on `CHILD_WORKFLOW_STARTED` only. |

`WorkflowHistory.toApi` (`engine/src/main/java/com/workflowengine/history/WorkflowHistory.java`) builds this record from `workflow_event`. It does not copy `instance_status`, `step_status`, `detail`, `step_position`, or `owner_id`. Those columns are for operators and for the projection. Replay ignores them. Jackson serializes the record with its component names. Examples below show the fields that carry meaning for that type; every other component is null.

The stored row is `WorkflowEventEntity` (`engine/.../history/WorkflowEventEntity.java`), table `workflow_event`, primary key `(workflow_instance_id, event_id)`. Rows are never updated or deleted. `created_at` is assigned by PostgreSQL. The application must not compare it with `Instant.now()`.

## How an event is written

`WorkflowHistory.append` is the only write of a history row during a normal transaction. It requires an existing transaction (`@Transactional(propagation = MANDATORY)`). Inside that transaction the caller already holds `SELECT ... FOR UPDATE` on the instance and has fenced the shard (see [05-flows.md](05-flows.md)). `append`:

1. Assigns `event_id = last_event_id + 1` and stores it on the instance (`WorkflowHistory.prepare`).
2. Calls `WorkflowProjection.apply`, which mutates `workflow_instance` and `workflow_step` in the same transaction.
3. Persists the event, including `owner_id` from `ShardOwnership.ownerId()`.
4. Enqueues one visibility task via `VisibilityTaskWriter.enqueue`. The insert is deferred to `beforeCommit`, so a rolled-back fence rolls the task back too. It does not add a second `@Version` increment.

Because the instance row is dirty, JPA `@Version` increases by exactly one per append transaction, even when that transaction appends several events. A discarded Kafka message appends nothing and does not change `version`.

Admission is the exception to `append`. `StartWorkflowService` and `LinkedExecutions.admit` call `prepare` while the instance is still transient, insert the instance once (already carrying `last_event_id` and the outstanding workflow task, so `version` stays 0), then `WorkflowHistory.persist` inserts the event rows. `persist` also enqueues one visibility task.

`NewHistoryEvent` (`engine/.../history/NewHistoryEvent.java`) is the draft, before it has an id. The static factories are the complete set of events the engine writes. `WorkflowProjection.apply` is the complete set of projection changes.

## The twenty-two event types

Three groups, as `HistoryEventType` documents them.

Command events are written only when the engine accepts a `WorkflowCommand`. Positional matching compares commands against exactly these, in order: `ACTIVITY_SCHEDULED`, `TIMER_STARTED`, `MARKER_RECORDED`, `WORKFLOW_COMPLETED`, `WORKFLOW_FAILED`, `WORKFLOW_CANCELED`, `CHILD_WORKFLOW_STARTED`, `WORKFLOW_CONTINUED_AS_NEW`.

Workflow-task events record the decision loop itself: `WORKFLOW_TASK_SCHEDULED`, `WORKFLOW_TASK_COMPLETED`, `WORKFLOW_TASK_FAILED`, `WORKFLOW_TASK_TIMED_OUT`.

External events record something the workflow did not decide. When none is outstanding they cause a new workflow task: `ACTIVITY_COMPLETED`, `ACTIVITY_FAILED`, `ACTIVITY_TIMED_OUT`, `TIMER_FIRED`, `WORKFLOW_SIGNALED`, `WORKFLOW_CANCEL_REQUESTED`, `CHILD_WORKFLOW_COMPLETED`, `CHILD_WORKFLOW_FAILED`. `WORKFLOW_TERMINATED` closes the execution in the same transaction and does not schedule a workflow task. `WORKFLOW_ADMITTED` is the first event and is not a command. Heartbeats are not events.

| Event | Group | Written by | Projection change |
| --- | --- | --- | --- |
| `WORKFLOW_ADMITTED` | admission | `StartWorkflowService`, `LinkedExecutions.admit` | Copies parent and continued-from onto the instance when present. Status stays `PENDING`. |
| `WORKFLOW_TASK_SCHEDULED` | workflow task | Admit, `WorkflowExecutor.scheduleWorkflowTaskIfIdle`, `failWorkflowTask`, `applyTimeouts`, `LinkedExecutions.notifyParent` | Sets outstanding task id, attempt, dispatch time, deadline. |
| `WORKFLOW_TASK_COMPLETED` | workflow task | `WorkflowExecutor.applyWorkflowTaskCompletion` | Clears the outstanding task. `PENDING` becomes `RUNNING`. |
| `WORKFLOW_TASK_FAILED` | workflow task | `WorkflowExecutor.failWorkflowTask` | Clears the outstanding task. Status unchanged, including `PENDING`. |
| `WORKFLOW_TASK_TIMED_OUT` | workflow task | `WorkflowExecutor.applyTimeouts` | Clears the outstanding task. Status unchanged. |
| `ACTIVITY_SCHEDULED` | command | `applyWorkflowTaskCompletion` | Step `RUNNING`, `attempt` incremented, deadlines set. A compensation moves the instance to `COMPENSATING`. |
| `ACTIVITY_COMPLETED` | external | `WorkflowExecutor.applyActivityResult` | Step `COMPLETED` with output. A completed compensation marks its forward step `COMPENSATED`. Instance status unchanged. |
| `ACTIVITY_FAILED` | external | `applyActivityResult` | Step `FAILED` with the error. Instance status unchanged. |
| `ACTIVITY_TIMED_OUT` | external | `applyTimeouts` | Step `FAILED` with `TIMED_OUT` or `HEARTBEAT_TIMEOUT`. Instance status unchanged. |
| `TIMER_STARTED` | command | `WorkflowExecutor.appendTimer` | None. A `workflow_timer` row is inserted beside the event. |
| `TIMER_FIRED` | external | `WorkflowExecutor.applyTimerFired` | None. The timer row is deleted. |
| `MARKER_RECORDED` | command | `applyWorkflowTaskCompletion` | None. |
| `WORKFLOW_SIGNALED` | external | `WorkflowExecutor.applySignal` | None. |
| `WORKFLOW_COMPLETED` | command | `applyWorkflowTaskCompletion` | Status `COMPLETED`, `output_json` set, `error` cleared, task cleared. |
| `WORKFLOW_FAILED` | command | `applyWorkflowTaskCompletion` | Status `FAILED`, or `COMPENSATED` when at least one compensation row exists and every one is `COMPLETED`. An empty compensation list stays `FAILED`. `output_json` null. `error` set. Task cleared. |
| `CHILD_WORKFLOW_STARTED` | command | `LinkedExecutions.startChild` | None on the parent. The child is admitted in the same transaction. |
| `CHILD_WORKFLOW_COMPLETED` | external | `LinkedExecutions.notifyParent` | None on the parent's status. |
| `CHILD_WORKFLOW_FAILED` | external | `LinkedExecutions.notifyParent` | None on the parent's status. |
| `WORKFLOW_CONTINUED_AS_NEW` | command | `LinkedExecutions.continueAsNew` | Status `CONTINUED_AS_NEW`, `continued_workflow_id` set, task cleared. |
| `WORKFLOW_CANCEL_REQUESTED` | external | `WorkflowExecutor.applyCancel` | `cancel_requested = true`. Status unchanged. |
| `WORKFLOW_CANCELED` | command | `applyWorkflowTaskCompletion` | Status `CANCELED`, `output_json` null, task cleared. |
| `WORKFLOW_TERMINATED` | external | `WorkflowExecutor.applyTerminate` | Status `TERMINATED`. Running steps become `FAILED` with error `TERMINATED`. Task cleared. |

### `WORKFLOW_ADMITTED`

Always event 1. The payload is the workflow input JSON.

Root admission is `StartWorkflowService`, which calls `NewHistoryEvent.admitted(inputJson)`. A child or a continue-as-new run is `LinkedExecutions.admit`, which calls `NewHistoryEvent.admitted(inputJson, parentWorkflowId, continuedFrom)`. A child sets `parentWorkflowId`. A continued run sets `continuedFrom` as `relatedWorkflowId`. A continued child sets both.

```json
{
  "eventId": 1,
  "eventType": "WORKFLOW_ADMITTED",
  "payloadJson": "{\"orderId\":\"o-1\"}"
}
```

On the row, `payload_json` holds the input. `parent_workflow_id` and `related_workflow_id` are set only for a linked run. `WorkflowProjection.apply` copies those two onto `workflow_instance.parent_workflow_id` and `continued_from_workflow_id` and changes nothing else. The instance was inserted as `PENDING`.

### `WORKFLOW_TASK_SCHEDULED`

A workflow task was scheduled at this attempt. History identifies the task by this event id plus the attempt. The random task token is matching state on `task_attempt`, not a field of this event.

`NewHistoryEvent.workflowTaskScheduled(attempt)` sets `attempt` and nothing else. Attempt 1 is the first task (admit, or a follow-up after an external event). Attempt 2 and higher is a retry after `WORKFLOW_TASK_FAILED` or `WORKFLOW_TASK_TIMED_OUT`.

```json
{
  "eventId": 2,
  "eventType": "WORKFLOW_TASK_SCHEDULED",
  "attempt": 1
}
```

`WorkflowProjection.scheduleWorkflowTask` sets `workflow_task_scheduled_event_id`, `workflow_task_attempt`, `workflow_task_dispatch_at`, and `workflow_task_deadline_at`. Dispatch time is the engine clock for attempt 1. For attempt 2 and later it is the clock plus `retryBackoff`: `workflow.workflow-task.retry-initial-backoff-ms` (default 1000) doubled per attempt, capped at `workflow.workflow-task.retry-max-backoff-ms` (default 60000). The deadline is the dispatch time plus `workflow.workflow-task.timeout-ms` (default 10000). Status does not change.

### `WORKFLOW_TASK_COMPLETED`

The worker's commands for the referenced task were accepted. Accepted new commands follow this event in the same transaction. Written by `WorkflowExecutor.applyWorkflowTaskCompletion` via `NewHistoryEvent.workflowTaskCompleted(scheduledEventId, attempt)` before any new command is appended.

```json
{
  "eventId": 3,
  "eventType": "WORKFLOW_TASK_COMPLETED",
  "scheduledEventId": 2,
  "attempt": 1
}
```

`clearWorkflowTask` nulls the scheduled-event id, the dispatch time, and the deadline. The attempt number stays, so a later retry can count from it. If the instance is `PENDING`, status becomes `RUNNING`. That is the `PENDING` to `RUNNING` transition, including when the task schedules no activity (a timer-only or signal-only run). A marker, a timer, and a child start do not themselves move the status; the completion event already did.

### `WORKFLOW_TASK_FAILED`

The referenced task failed. None of its commands were appended. `NewHistoryEvent.workflowTaskFailed` stores the cause in `error` and the explanation in `detail`. `detail` is not copied into `HistoryEvent`, so the worker does not replay it.

Causes, all produced by `failWorkflowTask`, which then appends `WORKFLOW_TASK_SCHEDULED` at `attempt + 1` in the same transaction:

| Cause constant | Who sets it | When |
| --- | --- | --- |
| `NON_DETERMINISTIC` | `CommandMatcher.NON_DETERMINISTIC` | A command disagrees with the recorded command event at its position, or replay produced fewer commands than history records. |
| `BAD_COMMAND` | `CommandMatcher.BAD_COMMAND`, or `LinkedExecutions.rejectReason` | The extension is invalid, or a child / continue-as-new command fails a check the matcher cannot make. |
| `UNSUPPORTED_VERSION` | `WorkflowExecutor.UNSUPPORTED_VERSION` | `completion.failure()` starts with `UNSUPPORTED_VERSION`. The detail is the worker's text. |
| `WORKER_FAILURE` | `WorkflowExecutor.WORKER_FAILURE` | `completion.failure()` is set and does not start with `UNSUPPORTED_VERSION`. |

```json
{
  "eventId": 4,
  "eventType": "WORKFLOW_TASK_FAILED",
  "scheduledEventId": 2,
  "attempt": 1,
  "error": "NON_DETERMINISTIC"
}
```

The projection only clears the outstanding task. A failed first task leaves the instance `PENDING`. The execution is not closed. The same code fails the same way on the retry; a different worker can take an `UNSUPPORTED_VERSION` retry if its range includes the recorded marker.

### `WORKFLOW_TASK_TIMED_OUT`

The task did not complete before `workflow_task_deadline_at`. `WorkflowExecutor.applyTimeouts` appends `NewHistoryEvent.workflowTaskTimedOut(scheduledEventId, attempt)` and then `WORKFLOW_TASK_SCHEDULED` at `attempt + 1`. A completion that arrives later fails the token check or the outstanding-task check and appends nothing.

```json
{
  "eventId": 5,
  "eventType": "WORKFLOW_TASK_TIMED_OUT",
  "scheduledEventId": 2,
  "attempt": 1
}
```

`error` is null. This is not `WORKER_FAILURE`. The projection clears the task and leaves status as it was.

### `ACTIVITY_SCHEDULED`

Command event for `SCHEDULE_ACTIVITY`. `NewHistoryEvent.activityScheduled(activityName, startToCloseTimeoutMillis)` carries the name and the per-attempt start-to-close timeout. The heartbeat timeout and the retry policy are not on the event. They are stored on `activity_retry` by `ActivityRetries.open` in the same transaction, and `CommandMatcher` does not compare them.

```json
{
  "eventId": 4,
  "eventType": "ACTIVITY_SCHEDULED",
  "activityName": "CREATE_ORDER",
  "attempt": 1,
  "timeoutMillis": 300000
}
```

The draft's `attempt` is null. `prepare` copies `step.attempt` whenever the event touches a step, so the replay event carries the attempt `scheduleActivity` just stored. `scheduleActivity` finds the step by name or inserts one at the next position (`PENDING`, `attempt` 0, then immediately overwritten). It sets status `RUNNING`, increments `attempt` (so the first schedule stores 1), sets `scheduled_event_id` to this event, `started_at` from PostgreSQL `now()`, `deadline_at` from the engine clock plus the timeout (null timeout means no deadline), and `next_attempt_at` from `workflow.dispatch.republish-after-ms` (default 30000; zero stores null). `current_step` points at the activity.

If `WorkflowDefinition.isCompensation(name)` is true, the instance becomes `COMPENSATING`. Otherwise, a still-`PENDING` instance becomes `RUNNING`. In the normal completion transaction the preceding `WORKFLOW_TASK_COMPLETED` has already done that.

An activity name may be scheduled at most once per execution. A second `SCHEDULE_ACTIVITY` for the same name is `BAD_COMMAND`. That is stricter than Temporal, where one activity type can be scheduled many times and identity is a separate activity id.

### `ACTIVITY_COMPLETED`

External event. The worker's `ActivityCompletion.success` is true, and `ActivityRetries.scheduleRetry` did not take the outcome (a success is not a retry). `NewHistoryEvent.activityCompleted(name, scheduledEventId, outputJson, finalAttempt)`. `finalAttempt` is `activity_retry.attempt` when the row exists, which it does for every activity opened by `ActivityRetries.open`, including `ORDER`. A retried activity therefore records the attempt that produced the outcome. `finalAttempt` is null only when `find` returns no row; `completeActivity` then leaves the step's current attempt in place.

```json
{
  "eventId": 5,
  "eventType": "ACTIVITY_COMPLETED",
  "activityName": "CREATE_ORDER",
  "scheduledEventId": 4,
  "attempt": 1,
  "payloadJson": "{\"stub\":true,\"activity\":\"CREATE_ORDER\"}"
}
```

The step becomes `COMPLETED`, `output_json` is the payload, `error` is cleared, `completed_at` is database `now()`, and `heartbeat_deadline_at` is cleared. If the activity is a compensation, `definition.forwardOf(name)` marks that forward step `COMPENSATED`. Its `output_json` stays the forward output. The instance status does not change. What happens next is the workflow's next decision. `scheduleWorkflowTaskIfIdle` appends `WORKFLOW_TASK_SCHEDULED` at attempt 1 when no workflow task is outstanding.

A result whose task token is unknown, whose step is not `RUNNING` at that attempt, or whose retry row is not `IN_FLIGHT` at that attempt is discarded. `task_attempt` is consumed on the not-running and wrong-phase paths so the token cannot be reused. No event is appended.

### `ACTIVITY_FAILED`

External event for a final failure. Intermediate retryable failures do not append this. `NewHistoryEvent.activityFailed(name, scheduledEventId, outputJson, error, finalAttempt)`. `error` is the worker's failure text. `payloadJson` is the optional output the worker sent.

```json
{
  "eventId": 7,
  "eventType": "ACTIVITY_FAILED",
  "activityName": "PROCESS_PAYMENT",
  "scheduledEventId": 6,
  "attempt": 1,
  "error": "STUB_FORCED_FAILURE"
}
```

The step becomes `FAILED`, `error` is copied, `completed_at` is set, and the heartbeat deadline is cleared. A non-null payload is stored on `output_json`. The instance status does not change. The workflow function observes `ActivityFailure` on replay and decides whether to compensate and fail, or to do something else. The engine does not start compensation by itself.

### `ACTIVITY_TIMED_OUT`

External event when the final attempt passes `deadline_at` or `heartbeat_deadline_at`. `WorkflowExecutor.applyTimeouts` chooses the error: `HEARTBEAT_TIMEOUT` (`WorkflowExecutor.HEARTBEAT_TIMEOUT_ERROR`) when the heartbeat deadline is due, otherwise `TIMED_OUT` (`TIMED_OUT_ERROR`). If both deadlines are due, the heartbeat check wins and the error is `HEARTBEAT_TIMEOUT`. A retryable miss calls `ActivityRetries.scheduleRetry` and appends nothing. The event is the final attempt only.

```json
{
  "eventId": 8,
  "eventType": "ACTIVITY_TIMED_OUT",
  "activityName": "CREATE_SHIPMENT",
  "scheduledEventId": 6,
  "attempt": 1,
  "error": "TIMED_OUT"
}
```

The step becomes `FAILED` with that error, the same path as `ACTIVITY_FAILED` (`failActivity`). A late `ActivityCompletion` for that attempt finds the step no longer `RUNNING` and is discarded. There is no `TIMED_OUT` step status and no `TIMED_OUT` workflow status.

### `TIMER_STARTED`

Command event for `START_TIMER`. `WorkflowExecutor.appendTimer` computes `fireAt` as the engine clock plus `durationMillis` and appends `NewHistoryEvent.timerStarted(timerId, durationMillis, fireAt)`. The worker's clock is not used. The same method inserts a `workflow_timer` row keyed by `(workflow_instance_id, started_event_id)`.

```json
{
  "eventId": 4,
  "eventType": "TIMER_STARTED",
  "timeoutMillis": 1000,
  "eventName": "1",
  "fireAtEpochMilli": 1710000001000
}
```

`eventName` is the timer id. `timeoutMillis` is the duration, which `CommandMatcher` compares. `fireAtEpochMilli` is not compared and must not be branched on. The projection changes nothing: no step is inserted and the status stays. A timer id may be started at most once per execution.

The SDK's `Workflow.sleep` uses timer ids `"1"`, `"2"`, … counting timers this replay has started (`ReplaySession` `timerSequence`). The same code path produces the same id.

### `TIMER_FIRED`

External event. `WorkflowExecutor.applyTimerFired` appends `NewHistoryEvent.timerFired(timerId, startedEventId)` at most once and deletes the `workflow_timer` row. `scheduledEventId` is the `TIMER_STARTED` id. `eventName` is the timer id.

```json
{
  "eventId": 5,
  "eventType": "TIMER_FIRED",
  "scheduledEventId": 4,
  "eventName": "1"
}
```

The projection changes nothing. If no workflow task is outstanding, `scheduleWorkflowTaskIfIdle` appends one. A second fire of the same timer appends nothing. Continue-as-new deletes unfired timer rows and does not copy them, so those timers never fire.

### `MARKER_RECORDED`

Command event for `RECORD_MARKER`. `NewHistoryEvent.markerRecorded(changeId, version)` stores the change id as `activityName` (`workflow_event.step_name`, `VARCHAR(64)`) and the version as `attempt` (`workflow_event.attempt`). Neither column was added for markers. `MarkerAttributes.MAX_CHANGE_ID_LENGTH` is 64.

```json
{
  "eventId": 4,
  "eventType": "MARKER_RECORDED",
  "activityName": "order-notify-before-ship",
  "attempt": 1
}
```

The projection ignores it. It does not close the execution and does not by itself schedule a workflow task. It occupies one command position so later commands stay aligned. See the version-marker example under positional matching.

### `WORKFLOW_SIGNALED`

External event. `WorkflowExecutor.applySignal` appends `NewHistoryEvent.signal(name, payloadJson)` under the instance lock. Order in history is the delivery order. There is no separate signal buffer table. A signal that arrives while a workflow task is outstanding is still appended immediately; it does not wait. The worker that is currently deciding does not see it, because `WorkflowTask.history` ends at the scheduling event. When that task completes, `hasUnseenResults` sees the signal (its event id is after `scheduledEventId` and its type is one of the external types listed there) and the same transaction appends a new `WORKFLOW_TASK_SCHEDULED` at attempt 1.

```json
{
  "eventId": 6,
  "eventType": "WORKFLOW_SIGNALED",
  "payloadJson": "{\"sku\":\"A\"}",
  "eventName": "addItem"
}
```

The projection changes nothing. A signal to a closed run, including `CONTINUED_AS_NEW`, appends nothing and throws `WorkflowClosedException`. The name is 1..128 characters (`event_name` is `VARCHAR(128)`). The payload is not logged.

### `WORKFLOW_COMPLETED`

Command event for `COMPLETE_WORKFLOW`. Must be the last command. `NewHistoryEvent.workflowCompleted(resultJson)`.

```json
{
  "eventId": 12,
  "eventType": "WORKFLOW_COMPLETED",
  "payloadJson": "{\"shipped\":true}"
}
```

Status becomes `COMPLETED`. `output_json` is the result (null is allowed). `error` is cleared. The outstanding task is cleared. This is terminal. `GET /api/v1/workflows/{id}` returns this run and does not follow `continuedWorkflowId`.

`WorkflowStatus.COMPLETED`'s javadoc still says the last step committed `COMPLETED` in the same transaction. The code does not do that. `WorkflowProjection.apply` sets `COMPLETED` from this event alone. A timer-only run can complete with no step row. The enum comment is older than the history model.

### `WORKFLOW_FAILED`

Command event for `FAIL_WORKFLOW`. Must be the last command. `NewHistoryEvent.workflowFailed(error)`.

```json
{
  "eventId": 14,
  "eventType": "WORKFLOW_FAILED",
  "error": "STUB_FORCED_FAILURE"
}
```

`output_json` is set null. `error` is the command's text. The task is cleared. Status is `COMPENSATED` when `compensated(instance)` is true: the execution scheduled at least one compensation activity and every compensation row is `COMPLETED`. Otherwise status is `FAILED`. The forward failure text stays on `error` even when the status is `COMPENSATED`. Both statuses are terminal. The engine does not retry a failed workflow.

`ORDER` reaches this because `OrderWorkflowImpl` catches `ActivityFailure`, runs compensations newest first, and throws `WorkflowFailure`. The SDK turns `WorkflowFailure` into `FAIL_WORKFLOW`. A compensation activity that itself fails throws `WorkflowFailure` with that compensation's error and does not run the older compensations, so `compensated()` is false and the status stays `FAILED`.

### `CHILD_WORKFLOW_STARTED`

Command event for `START_CHILD_WORKFLOW`. `LinkedExecutions.startChild` appends `NewHistoryEvent.childStarted(workflowType, childId, inputJson)` on the parent and admits the child in the same transaction. `relatedWorkflowId` is the child run id. `workflowType` is the child type. `payloadJson` is the child input.

```json
{
  "eventId": 4,
  "eventType": "CHILD_WORKFLOW_STARTED",
  "payloadJson": "{\"echo\":1}",
  "relatedWorkflowId": "6f1c2a0e-1b2c-4d5e-8f90-123456789abc",
  "workflowType": "CHILD_ECHO"
}
```

The parent's projection status does not change because of this event. The child is a new row: `PENDING`, empty history aside from `WORKFLOW_ADMITTED` (with `parentWorkflowId`) and `WORKFLOW_TASK_SCHEDULED` attempt 1, same `shard_id` as the parent, idempotency key `child:<parentId>:<scheduledEventId>:<commandIndex>`. When the command omits `workflowId`, the engine assigns `UUID.randomUUID()` once, on the first accept. Replay copies that id from `relatedWorkflowId`, so later decisions name the same child. A function-supplied id must be stable. Generating one with `UUID.randomUUID` on the workflow thread is non-deterministic.

The projection does not move `PENDING` to `RUNNING` for a child start. That fold already happened on `WORKFLOW_TASK_COMPLETED` in the same transaction.

### `CHILD_WORKFLOW_COMPLETED` and `CHILD_WORKFLOW_FAILED`

External events on the parent, written by `LinkedExecutions.notifyParent` in the child's close transaction. The smaller run id is locked first. `relatedWorkflowId` is the child's lineage id, which is the id the parent stored at start (a continue-as-new child keeps the lineage of the run the parent started).

`COMPLETED` on the child becomes `CHILD_WORKFLOW_COMPLETED` with the child's `output_json`. `FAILED` and `COMPENSATED` become `CHILD_WORKFLOW_FAILED`. If the child's `error` is null or blank, the error text is the literal `CHILD_WORKFLOW_FAILED`. `CANCELED`, `TERMINATED`, and `CONTINUED_AS_NEW` are not results: continue-as-new is not a close of the lineage, and cancel or terminate of a child does not notify the parent.

```json
{
  "eventId": 9,
  "eventType": "CHILD_WORKFLOW_COMPLETED",
  "payloadJson": "{\"done\":true}",
  "relatedWorkflowId": "6f1c2a0e-1b2c-4d5e-8f90-123456789abc"
}
```

The parent's status does not change. If the parent has no outstanding workflow task, `notifyParent` appends `WORKFLOW_TASK_SCHEDULED` at attempt 1 and returns the parent id so the caller publishes it. A parent that is already closed is left unchanged. Parent close policy is abandon: closing the parent does not cancel or terminate the child, and a later child result is not appended to a closed parent.

### `WORKFLOW_CONTINUED_AS_NEW`

Command event for `CONTINUE_AS_NEW`. Must be the last command. `LinkedExecutions.continueAsNew` appends `NewHistoryEvent.continuedAsNew(nextId, inputJson)`, deletes every `workflow_timer` row for this run, and admits the next run. `relatedWorkflowId` is the new run id. `payloadJson` is the input passed to that run.

```json
{
  "eventId": 8,
  "eventType": "WORKFLOW_CONTINUED_AS_NEW",
  "payloadJson": "{\"page\":2}",
  "relatedWorkflowId": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
}
```

Status becomes `CONTINUED_AS_NEW`. `output_json` and `error` are cleared. `continued_workflow_id` stores the next run. The task is cleared. This is terminal. `GET` of this id returns this run and does not follow the chain. Pending timers are not copied and do not fire. Signals already in this history stay here. The new run's history is only `WORKFLOW_ADMITTED` (with `relatedWorkflowId` pointing at this run, and the same parent if this run is a child) and `WORKFLOW_TASK_SCHEDULED` attempt 1. Its idempotency key is `can:<thisRunId>`. It keeps this run's lineage id, type, definition version, task queue, and shard.

### `WORKFLOW_CANCEL_REQUESTED`

External event. The first `WorkflowExecutor.applyCancel` for an open execution appends `NewHistoryEvent.cancelRequested()` and sets `cancel_requested`. A second request while that flag is already set, or while this event is already in the history, appends nothing. The HTTP layer maps the first to 202 and the duplicate to 200.

```json
{
  "eventId": 6,
  "eventType": "WORKFLOW_CANCEL_REQUESTED"
}
```

Status does not change. If no workflow task is outstanding, one is scheduled. A running child is not canceled.

The SDK observes the event at the next yield. `ReplaySession.observeCancellation` throws `CanceledFailure` before the next command when `HistoryView.cancelVisible` says the request is in history before that command position. Inside `Workflow.runDetached` it does not throw, so cleanup can still schedule activities. `OrderWorkflowImpl` catches `CanceledFailure`, compensates inside `runDetached`, and rethrows. The SDK then emits `CANCEL_WORKFLOW`.

### `WORKFLOW_CANCELED`

Command event for `CANCEL_WORKFLOW`. `NewHistoryEvent.workflowCanceled()` has no payload. The workflow sends it after cleanup, or the SDK sends it when cancellation is still unhandled at the end of the function. It must be the last command. The command attributes are the empty record `CancelWorkflowAttributes`.

```json
{
  "eventId": 10,
  "eventType": "WORKFLOW_CANCELED"
}
```

Status becomes `CANCELED` (one L, matching Temporal's spelling in this project). `output_json` is cleared. The task is cleared. Terminal. A running child is abandoned.

### `WORKFLOW_TERMINATED`

External event, and the last event for this execution. `WorkflowExecutor.applyTerminate` appends `NewHistoryEvent.workflowTerminated()`. Workflow code does not run. The same transaction calls `TaskAttempts.consumeAll` for the execution, `ActivityRetries.deleteAll`, and `WorkflowTimerRepository.deleteByWorkflowInstanceId`. Nothing is published. A running child is not terminated and is not locked.

```json
{
  "eventId": 7,
  "eventType": "WORKFLOW_TERMINATED"
}
```

Status becomes `TERMINATED`. The outstanding task is cleared. Every step still `RUNNING` becomes `FAILED` with `error` `TERMINATED`, deadlines cleared, and `completed_at` set. No later event is appended. A result that arrives after the commit fails the open-execution check and appends nothing.

## The eight commands

`WorkflowCommand` (`engine-api/.../workflow/WorkflowCommand.java`) is a tagged union. `type` names the command and exactly one attributes field is non-null. The compact constructor rejects any other shape, so a command cannot be both a schedule and a completion. JSON has no polymorphic type annotation. Build instances with the static factories. `closesWorkflow()` is true for `COMPLETE_WORKFLOW`, `FAIL_WORKFLOW`, `CONTINUE_AS_NEW`, and `CANCEL_WORKFLOW`. A timer, a marker, and a child start do not close the run, so commands after them in the same completion are still an extension.

The worker returns every command the replay produced, from the first event, not only the new ones (`WorkflowTaskCompletion.commands`). `CommandMatcher` keeps the prefix and the engine appends only the extension, inside the workflow-task completion transaction, after `WORKFLOW_TASK_COMPLETED`. A rejection appends none of them.

| Command | Attributes record | History event | Closes |
| --- | --- | --- | --- |
| `SCHEDULE_ACTIVITY` | `ScheduleActivityAttributes` | `ACTIVITY_SCHEDULED` | no |
| `COMPLETE_WORKFLOW` | `CompleteWorkflowAttributes` | `WORKFLOW_COMPLETED` | yes |
| `FAIL_WORKFLOW` | `FailWorkflowAttributes` | `WORKFLOW_FAILED` | yes |
| `START_TIMER` | `StartTimerAttributes` | `TIMER_STARTED` | no |
| `RECORD_MARKER` | `MarkerAttributes` | `MARKER_RECORDED` | no |
| `START_CHILD_WORKFLOW` | `StartChildWorkflowAttributes` | `CHILD_WORKFLOW_STARTED` | no |
| `CONTINUE_AS_NEW` | `ContinueAsNewAttributes` | `WORKFLOW_CONTINUED_AS_NEW` | yes |
| `CANCEL_WORKFLOW` | `CancelWorkflowAttributes` | `WORKFLOW_CANCELED` | yes |

### `SCHEDULE_ACTIVITY`

Emitted by `ActivityStub.invoke` when workflow code calls a method on a `Workflow.newActivityStub` proxy. The activity name is `@ActivityMethod.name` when that annotation is present and not blank, otherwise the Java method name. Method arguments are ignored. The stub's return type must be `String` or `void`; the recorded output JSON is returned as a `String`. `ORDER` builds the stub with `ActivityOptions.startToClose`, which requires a non-null, non-negative start-to-close timeout. The command record itself still allows a null timeout (no deadline). Heartbeat timeout and retry policy may be null. Phase 23 added those two fields. Neither is compared on replay.

`ScheduleActivityAttributes` (`ScheduleActivityAttributes.java`): `activityName` (not blank; also the identity of the activity inside the execution), `startToCloseTimeoutMillis` (null means no deadline; must not be negative), `heartbeatTimeoutMillis` (null means no heartbeat deadline), `retryPolicy` (null means one attempt).

```json
{
  "type": "SCHEDULE_ACTIVITY",
  "scheduleActivity": {
    "activityName": "CREATE_ORDER",
    "startToCloseTimeoutMillis": 300000,
    "heartbeatTimeoutMillis": null,
    "retryPolicy": null
  },
  "completeWorkflow": null,
  "failWorkflow": null,
  "startTimer": null,
  "recordMarker": null,
  "startChild": null,
  "continueAsNew": null,
  "cancelWorkflow": null
}
```

On accept, the engine appends `ACTIVITY_SCHEDULED`, calls `ActivityRetries.open` for every scheduled activity, and publishes an `ActivityTask` after commit. `open` always inserts an `activity_retry` row. A null policy is stored as one attempt (`maximumAttempts` 1, intervals 0, coefficient 1), which is why `ORDER` records the first failure and does not retry it. A non-null `heartbeatTimeoutMillis` also sets `workflow_step.heartbeat_deadline_at` from the engine clock. The other attributes fields on the command are null. Factories in the rest of this section follow the same rule: one field set, the rest null.

`RetryPolicy` (`RetryPolicy.java`): `initialIntervalMillis` (≥ 0), `backoffCoefficient` (≥ 1, not NaN), `maximumIntervalMillis` (≥ the initial interval), `maximumAttempts` (total attempts including the first; 0 means no cap), `nonRetryableErrorTypes` (never null after the constructor; a blank entry is rejected). After attempt `n` fails with a retryable error, the next wait is `initialIntervalMillis` for the first failure, then the previous delay times the coefficient, capped at `maximumIntervalMillis`. `ActivityRetries.backoffMillis` implements that loop. Matching is exact against `errorType`, or against `error` when `errorType` is null or blank.

### `COMPLETE_WORKFLOW`

Emitted when the workflow method returns normally. The SDK wraps the return value as result JSON. `CompleteWorkflowAttributes.resultJson` may be null. On accept the engine appends `WORKFLOW_COMPLETED` and does not schedule another workflow task for this run. If this run is a child and the parent is open, `notifyParent` appends `CHILD_WORKFLOW_COMPLETED` in the same transaction.

```json
{
  "type": "COMPLETE_WORKFLOW",
  "completeWorkflow": { "resultJson": "{\"shipped\":true}" }
}
```

### `FAIL_WORKFLOW`

Emitted by `WorkflowInvocation.handle` when the workflow method throws `WorkflowFailure`, and also when an `ActivityFailure` or a `ChildWorkflowFailure` escapes the method. `ORDER` catches `ActivityFailure` itself, compensates, and throws `WorkflowFailure`, so the command's error is the activity error the saga chose. An uncaught `ActivityFailure` still becomes `FAIL_WORKFLOW` with `failure.getError()`. `FailWorkflowAttributes.error` is not blank. An unexpected exception does not become this command. It fails the workflow task and leaves the execution open. On accept the engine appends `WORKFLOW_FAILED`. A child whose status lands on `FAILED` or `COMPENSATED` notifies the parent with `CHILD_WORKFLOW_FAILED`.

```json
{
  "type": "FAIL_WORKFLOW",
  "failWorkflow": { "error": "STUB_FORCED_FAILURE" }
}
```

### `START_TIMER`

Emitted by `Workflow.sleep` and by direct `WorkflowCommand.startTimer` in replay tests. `StartTimerAttributes`: `timerId` (1..128 characters, `MAX_TIMER_ID_LENGTH`), `durationMillis` (≥ 0). The matcher compares both. It does not compare the fire time the engine will compute.

```json
{
  "type": "START_TIMER",
  "startTimer": { "timerId": "1", "durationMillis": 1000 }
}
```

On accept, `appendTimer` writes `TIMER_STARTED` and a `workflow_timer` row. The workflow thread parks (`ParkKind.TIMER`) until history contains `TIMER_FIRED` for that id. A timer that has not fired ends the workflow task with the commands so far.

### `RECORD_MARKER`

Emitted by `Workflow.getVersion` when this call extends history, and again on replay when the next recorded command is the marker for that change id. It is not emitted when the next recorded command is something else (history written before the call existed). It does not park the thread.

`MarkerAttributes`: `changeId` (1..64 characters), `version` (any `int`, including a negative maximum). `Workflow.DEFAULT_VERSION` is `-1`. That value is returned for old history and is not written.

```json
{
  "type": "RECORD_MARKER",
  "recordMarker": { "changeId": "order-notify-before-ship", "version": 1 }
}
```

On accept the engine appends `MARKER_RECORDED` and keeps going through the rest of the extension. `Workflow.patched(changeId)` is `getVersion(changeId, DEFAULT_VERSION, 1) != DEFAULT_VERSION`.

### `START_CHILD_WORKFLOW`

Emitted by `Workflow.executeChild`. `StartChildWorkflowAttributes`: `workflowType` (not blank), `inputJson` (not blank, must be JSON), `workflowId` (null when the engine should assign one; a blank id is rejected by the record).

```json
{
  "type": "START_CHILD_WORKFLOW",
  "startChild": {
    "workflowType": "CHILD_ECHO",
    "inputJson": "{\"echo\":1}",
    "workflowId": null
  }
}
```

Before any event of the task is appended, `LinkedExecutions.rejectReason` can still reject the extension as `BAD_COMMAND`:

| Detail | Condition |
| --- | --- |
| `child workflow type is too long` | Type longer than 64 characters. |
| `unknown child workflow type <type>` | `WorkflowDefinitionRegistry.findByType` is empty. |
| `input is not JSON` | Jackson cannot read the input. Also used for continue-as-new. |
| `child workflow id is not a UUID` | A supplied id does not parse. |
| `child workflow id already exists` | `instances.existsById` is true. |

On accept, `startChild` appends `CHILD_WORKFLOW_STARTED` and admits the child. The workflow thread parks (`ParkKind.CHILD`) until `CHILD_WORKFLOW_COMPLETED` or `CHILD_WORKFLOW_FAILED` for that child. A failure throws `ChildWorkflowFailure`. If a cancel is visible and the child result is not in history yet, `executeChild` throws `CanceledFailure` and leaves the child running.

### `CONTINUE_AS_NEW`

Emitted when workflow code calls `Workflow.continueAsNew`, which throws `ContinueAsNew`. The SDK turns that into this command. The method does not return. `ContinueAsNewAttributes.inputJson` is not blank and must be JSON (`rejectReason` returns `input is not JSON` otherwise).

```json
{
  "type": "CONTINUE_AS_NEW",
  "continueAsNew": { "inputJson": "{\"page\":2}" }
}
```

On accept, `continueAsNew` appends `WORKFLOW_CONTINUED_AS_NEW`, drops unfired timers, and admits the next run. Replay must pass the same input text. State crosses the boundary only in that string.

### `CANCEL_WORKFLOW`

Emitted by `WorkflowInvocation.handle` when the method throws `CanceledFailure`, and by `WorkflowInvocation.complete` when the method returns normally while `ReplaySession.cancelRequested()` is still true. That second path is the "cancellation still unhandled at the end of the function" case. `WorkflowCommand.cancel()` carries `CancelWorkflowAttributes` with no fields.

```json
{
  "type": "CANCEL_WORKFLOW",
  "cancelWorkflow": {}
}
```

On accept the engine appends `WORKFLOW_CANCELED`. A command after it is `BAD_COMMAND` (`commandAfterCloseIsABadCommand` in `CommandMatcherTest`).

## Statuses

### Instance status

`WorkflowStatus` (`engine-api/src/main/java/com/workflowengine/api/WorkflowStatus.java`) is stored as a string on `workflow_instance.status` and, lagging, on `workflow_visibility.status`. There is no separate visibility status enum. There is no `TIMED_OUT` status. A timeout is an `ACTIVITY_TIMED_OUT` event whose step is `FAILED`, or a `WORKFLOW_TASK_TIMED_OUT` that leaves the instance status alone. Spelling is `CANCELED`, one L.

`WorkflowExecutor.open` and `LinkedExecutions.open` treat `PENDING`, `RUNNING`, and `COMPENSATING` as open. Everything else is terminal: `COMPLETED`, `FAILED`, `COMPENSATED`, `CONTINUED_AS_NEW`, `CANCELED`, `TERMINATED`. A signal, cancel, or terminate of a terminal run throws `WorkflowClosedException` when this process holds the shard.

```mermaid
stateDiagram-v2
    [*] --> PENDING: admit inserts the row
    PENDING --> RUNNING: WORKFLOW_TASK_COMPLETED
    PENDING --> RUNNING: ACTIVITY_SCHEDULED while still PENDING
    RUNNING --> COMPENSATING: ACTIVITY_SCHEDULED of a compensation
    RUNNING --> COMPLETED: WORKFLOW_COMPLETED
    RUNNING --> FAILED: WORKFLOW_FAILED and compensations are not all COMPLETED
    RUNNING --> COMPENSATED: WORKFLOW_FAILED and at least one compensation is COMPLETED, all of them
    RUNNING --> CONTINUED_AS_NEW: WORKFLOW_CONTINUED_AS_NEW
    RUNNING --> CANCELED: WORKFLOW_CANCELED
    RUNNING --> TERMINATED: WORKFLOW_TERMINATED
    COMPENSATING --> COMPENSATING: another compensation ACTIVITY_SCHEDULED
    COMPENSATING --> FAILED: WORKFLOW_FAILED and compensations are not all COMPLETED
    COMPENSATING --> COMPENSATED: WORKFLOW_FAILED and at least one compensation is COMPLETED, all of them
    COMPENSATING --> COMPLETED: WORKFLOW_COMPLETED
    COMPENSATING --> CONTINUED_AS_NEW: WORKFLOW_CONTINUED_AS_NEW
    COMPENSATING --> CANCELED: WORKFLOW_CANCELED
    COMPENSATING --> TERMINATED: WORKFLOW_TERMINATED
    COMPLETED --> [*]
    FAILED --> [*]
    COMPENSATED --> [*]
    CONTINUED_AS_NEW --> [*]
    CANCELED --> [*]
    TERMINATED --> [*]
```

`WORKFLOW_TASK_FAILED` and `WORKFLOW_TASK_TIMED_OUT` do not change status. A first task that fails leaves `PENDING`, and the retry's `WORKFLOW_TASK_SCHEDULED` leaves it there until a completion is accepted.

`ACTIVITY_SCHEDULED` while `PENDING` is a second rule in `scheduleActivity`. The usual completion transaction has already applied `WORKFLOW_TASK_COMPLETED`, so the activity event sees `RUNNING`. The branch matters if a schedule is applied while the status is still `PENDING`.

Closing events do not check the previous status. `WORKFLOW_COMPLETED` from `COMPENSATING` would set `COMPLETED`. `ORDER` does not do that: after compensations it throws `WorkflowFailure`, which becomes `WORKFLOW_FAILED`, and the status is `COMPENSATED` only when `compensated(instance)` is true: at least one compensation row exists and every one is `COMPLETED`. An empty list is `FAILED`.

`cancel_requested` is a boolean on the instance, set by `WORKFLOW_CANCEL_REQUESTED`. It is not a status. The run stays `RUNNING` or `COMPENSATING` until `WORKFLOW_CANCELED`.

### Step status

`StepStatus` (`engine-api/.../StepStatus.java`) is `workflow_step.status`. There is no `TIMED_OUT` or `CANCELED` step status. A timed-out activity is `FAILED`. A step of a terminated run that was `RUNNING` is `FAILED` with error `TERMINATED`.

| Value | When it is set |
| --- | --- |
| `PENDING` | Admit inserts one row per forward activity of the definition. `attempt` is 0. Timestamps and I/O are null. A compensation row is constructed as `PENDING` and set to `RUNNING` before the transaction commits, so it is not observed as `PENDING`. |
| `RUNNING` | `ACTIVITY_SCHEDULED`, and again on `ActivityRetries.promote` for the next attempt. `started_at` is database `now()` on the schedule. |
| `COMPLETED` | `ACTIVITY_COMPLETED`. `output_json` and `completed_at` are set. |
| `FAILED` | `ACTIVITY_FAILED`, `ACTIVITY_TIMED_OUT`, or terminate of a `RUNNING` step. `error` and `completed_at` are set. |
| `COMPENSATED` | A completed forward step whose compensation activity has committed `COMPLETED`. `output_json` stays the forward output. Compensation rows themselves use the forward statuses; they are not marked `COMPENSATED`. |

```mermaid
stateDiagram-v2
    [*] --> PENDING: admit, or a new compensation row before it is started
    PENDING --> RUNNING: ACTIVITY_SCHEDULED
    RUNNING --> RUNNING: ActivityRetries.promote
    RUNNING --> COMPLETED: ACTIVITY_COMPLETED
    RUNNING --> FAILED: ACTIVITY_FAILED or ACTIVITY_TIMED_OUT
    RUNNING --> FAILED: WORKFLOW_TERMINATED
    COMPLETED --> COMPENSATED: the compensation activity completes
    COMPLETED --> [*]
    FAILED --> [*]
    COMPENSATED --> [*]
```

A retryable failure does not leave `RUNNING`. `scheduleRetry` clears `deadline_at` and `heartbeat_deadline_at`, sets the retry row to `WAITING`, and appends no history. `promote` increments the attempt and sets the step `RUNNING` again with new deadlines.

`StepStatus`'s javadoc says a crash after a `RUNNING` commit leaves the step `RUNNING` and that Phase 1 does not re-invoke it. The recovery scanner does republish a `RUNNING` activity. The comment describes Phase 1, not the current executor. See [07-failure-and-recovery.md](07-failure-and-recovery.md).

### Visibility

`workflow_visibility.status` is the same `WorkflowStatus` enum (`WorkflowVisibilityEntity`). `VisibilityIndexer` copies it from a `visibility_task` and moves `last_event_id` only forward, so an older task cannot regress the status. `start_time` is set on insert and left alone. `close_time` is set for a terminal status. The row can lag `GET /api/v1/workflows/{id}`. It stores no input, output, or idempotency key.

### Matching-state enums

These are not workflow statuses. Changing them does not append history and does not bump `workflow_instance.version`.

| Enum | Values | Where |
| --- | --- | --- |
| `TaskKind` | `WORKFLOW`, `ACTIVITY` | `task_attempt.kind`. A workflow token cannot complete an activity. |
| `TaskRouting` | `PENDING`, `STICKY`, `NORMAL` | `task_attempt.routing`. Activity attempts stay `NORMAL`. |
| `ActivityRetryPhase` | `IN_FLIGHT`, `WAITING` | `activity_retry.phase`. `WAITING` has no outstanding token. |
| `HeartbeatDecision` | not an enum: `accepted` and `cancelRequested`, plus constants `REJECTED` `(false, false)` and `CLOSED` `(false, true)` | Reply to one heartbeat. Not a history event. |

`ReplaySession.ParkKind` (`ACTIVITY`, `TIMER`, `CHILD`, `AWAIT`) and the private `State` (`RUNNING`, `PARKED`, `DESTROY`, `FINISHED`) are the SDK handshake for one task. They are not stored.

## Positional matching

`CommandMatcher.match` (`engine/src/main/java/com/workflowengine/runtime/CommandMatcher.java`) is a pure function. It takes the recorded history, oldest first, and every command the replay produced, in order.

1. Keep only command events, in the order they appear. `commandTypeOf` maps the eight command event types to the eight command types. Workflow-task events, activity results, timer firings, signals, cancel requests, child results, and terminate drop out. They do not occupy a command position.
2. For each recorded command event `i`, command `i` must exist and `matches`. A missing command, a null command, or a mismatch returns `Rejected(NON_DETERMINISTIC, detail)`. Nothing in the list is appended.
3. Walk the recorded command events once more and remember activity names, timer ids, explicit child ids, and whether a closing command has been seen. A marker is remembered only as a position. It does not close the run.
4. Every command past the recorded prefix is an extension. A null command, a command after a closing command, a repeated activity name, a repeated timer id, or a repeated explicit child id returns `Rejected(BAD_COMMAND, detail)`. The whole completion is rejected, including commands that would have been valid on their own.
5. Otherwise return `Accepted` with only the extension. An empty extension is valid: the transaction appends `WORKFLOW_TASK_COMPLETED` and no command events (`exactReplayWithNothingNewIsAccepted`).

`matches` compares:

| Command | Compared | Not compared |
| --- | --- | --- |
| `SCHEDULE_ACTIVITY` | `activityName` equals the event's `activityName` | Timeout, heartbeat timeout, retry policy, input JSON |
| `START_TIMER` | `timerId` equals `eventName`, and `durationMillis` equals `timeoutMillis` | `fireAtEpochMilli` |
| `RECORD_MARKER` | `changeId` equals `activityName`, and `version` equals `attempt` | Nothing else is on the marker |
| `START_CHILD_WORKFLOW` | Supplied `workflowId` equals `relatedWorkflowId`, and `workflowType` equals the event's `workflowType` | `inputJson`, because JSONB may rewrite whitespace. A null child id does not match a recorded start: replay must copy the id from history first, which `Workflow.executeChild` does |
| `COMPLETE_WORKFLOW`, `FAIL_WORKFLOW`, `CANCEL_WORKFLOW`, `CONTINUE_AS_NEW` | Type only | Result JSON, error text, next-run input |

There is no special case that slides commands left when a marker is missing. Code that is replaying history written before `getVersion` existed does not emit a marker, so the commands that follow keep their positions. Emitting a marker the history does not have at that position is `NON_DETERMINISTIC`.

`WorkflowExecutor.applyWorkflowTaskCompletion` runs the matcher only after the task token matches `task_attempt` and `(scheduledEventId, attempt)` is still the outstanding task. On `Rejected`, or when `LinkedExecutions.rejectReason` returns a detail, it calls `failWorkflowTask` with that cause. On `Accepted` it appends `WORKFLOW_TASK_COMPLETED` and then one event per new command.

### A normal extension

`CommandMatcherTest.matchingPrefixIsReplayedAndTheRestExtends` builds history:

| eventId | type | activity |
| --- | --- | --- |
| 1 | `WORKFLOW_ADMITTED` | |
| 2 | `WORKFLOW_TASK_SCHEDULED` | |
| 3 | `WORKFLOW_TASK_COMPLETED` | |
| 4 | `ACTIVITY_SCHEDULED` | `CREATE_ORDER` |
| 5 | `ACTIVITY_COMPLETED` | `CREATE_ORDER` |
| 6 | `WORKFLOW_TASK_SCHEDULED` | |

The only command event is event 4. The worker returns `SCHEDULE_ACTIVITY(CREATE_ORDER)` then `SCHEDULE_ACTIVITY(RESERVE_INVENTORY)`. Position 0 matches. `RESERVE_INVENTORY` is past the prefix, the name is new, and nothing has closed the run. The outcome is `Accepted` of that one command. The engine will append `WORKFLOW_TASK_COMPLETED` for event 6 and then `ACTIVITY_SCHEDULED` for `RESERVE_INVENTORY`.

`timeoutIsNotComparedOnReplay` sends `SCHEDULE_ACTIVITY(CREATE_ORDER)` with `startToCloseTimeoutMillis` 1. The recorded `ACTIVITY_SCHEDULED` in that test is built with a null timeout. The match still accepts an empty extension, because the timeout is not compared. The 300000 on the commands in `matchingPrefixIsReplayedAndTheRestExtends` comes from the test helper `schedule`, which calls `WorkflowCommand.scheduleActivity(activity, 300_000L)`. It is not a field of the recorded event. `ORDER`'s own start-to-close timeout is `OrderWorkflow.ACTIVITY_TIMEOUT`, `Duration.ofMinutes(5)`.

### A non-deterministic mismatch

`differentActivityIsNonDeterministic` sends `RESERVE_INVENTORY` then `PROCESS_PAYMENT` against the same history. Position 0 is `SCHEDULE_ACTIVITY(RESERVE_INVENTORY)` and history records `ACTIVITY_SCHEDULED(CREATE_ORDER)`. The cause is `NON_DETERMINISTIC`. The detail contains both names (`command 0 is SCHEDULE_ACTIVITY(RESERVE_INVENTORY); history records ACTIVITY_SCHEDULED(CREATE_ORDER)`). `PROCESS_PAYMENT` is not appended. The task fails and a new attempt is scheduled.

`differentCommandTypeIsNonDeterministic` puts `COMPLETE_WORKFLOW` at position 0. `missingRecordedCommandIsNonDeterministic` sends an empty command list. Both are `NON_DETERMINISTIC`. Fewer commands than history records is non-determinism, not a legal short completion. `schedulingTheSameActivityTwiceIsABadCommand` matches `CREATE_ORDER` and then schedules it again: that is `BAD_COMMAND`, because the name is already in the recorded set. `commandAfterCloseIsABadCommand` accepts nothing when `RESERVE_INVENTORY` follows `COMPLETE_WORKFLOW`.

### A version marker on old history and on new history

`Workflow.getVersion` (`workflow-sdk/.../Workflow.java`) asks `ReplaySession.version` what sits at the next command index.

New history, the call extends the log. `history.commandAt(commands.size())` is null. The session appends `RECORD_MARKER(changeId, maxSupported)` and returns `maxSupported`. `markerMatchesPositionallyAndDoesNotCloseTheWorkflow` records a marker for `order-notify-before-ship` at version 1 and then `ACTIVITY_SCHEDULED(CREATE_ORDER)`. Replay emits the same marker and the same activity, then `RESERVE_INVENTORY`. The marker matches on change id and version. It does not set the closed flag, so `RESERVE_INVENTORY` is the extension.

Old history, the call was not in the code that wrote the log. The next command event is `ACTIVITY_SCHEDULED`, not a marker for this change id. `version` returns `Workflow.DEFAULT_VERSION` (`-1`) and emits no command, provided `-1` is still inside `[minSupported, maxSupported]`. The activity command stays at the same index it had when the history was recorded. `Workflow.patched` is this case with `maxSupported` 1: old history returns false and records nothing.

Putting a marker where history has an activity is `NON_DETERMINISTIC` (`markerWhereHistoryHasAnActivityIsNonDeterministic`). Dropping a recorded marker is also `NON_DETERMINISTIC` (`missingMarkerIsNonDeterministic`): the following `SCHEDULE_ACTIVITY` does not slide left into the marker's position. The detail contains `MARKER_RECORDED`. A different version is `NON_DETERMINISTIC` (`differentMarkerVersionIsNonDeterministic`, history has version 1, replay sends 2).

If the recorded version, or the default `-1`, is outside `[minSupported, maxSupported]`, `UnsupportedWorkflowVersion.check` throws. That error's message starts with `UNSUPPORTED_VERSION`. The SDK fails the workflow task, clears the command list, and does not close the execution. The engine records that cause and schedules the next attempt.

### A child command

`markerAndChildMatchPositionallyInOneHistory` records, in order, `WORKFLOW_ADMITTED`, `MARKER_RECORDED(parent-branch, 1)`, and `CHILD_WORKFLOW_STARTED(CHILD_ECHO, <childId>)`. Replay sends the marker, `startChild("CHILD_ECHO", "{\"echo\":1}", childId)`, and `completeWorkflow("{\"done\":true}")`. The marker and the child match. The child id must be the recorded `relatedWorkflowId` and the type must be `CHILD_ECHO`. Input JSON is not compared. `COMPLETE_WORKFLOW` is the extension because a child start does not close the parent.

A second `START_CHILD_WORKFLOW` with the same explicit id is `BAD_COMMAND` (`command i starts child <id> a second time`). A null id on the command does not enter the child set, so the duplicate check does not see it. The engine assigns an id only when accepting a new command, and replay of that accept copies the id back, so the next completion sends the same id.

### A timer

`CommandMatcherTest` does not build a timer history. The rule is `matches` for `START_TIMER`, and `WorkflowReplayer` covers it in `TimerSignalReplayTest`.

History (from `recordedTimerAndSignalReplayDeterministically`):

| eventId | type | notes |
| --- | --- | --- |
| 1 | `WORKFLOW_ADMITTED` | payload `{}` |
| 2 | `WORKFLOW_TASK_SCHEDULED` | attempt 1 |
| 3 | `WORKFLOW_TASK_COMPLETED` | answers event 2 |
| 4 | `TIMER_STARTED` | `eventName` `"1"`, `timeoutMillis` 1000 |
| 5 | `TIMER_FIRED` | answers event 4 |
| 6 | `WORKFLOW_SIGNALED` | name `ping` |
| 7 | `WORKFLOW_TASK_SCHEDULED` | |
| 8 | `WORKFLOW_TASK_COMPLETED` | |
| 9 | `WORKFLOW_COMPLETED` | payload `"go"` |

Command events are event 4 (`START_TIMER`) and event 9 (`COMPLETE_WORKFLOW`). `Workflow.sleep(Duration.ofMillis(1000))` emits `startTimer("1", 1000)` because `timerSequence` starts at 0 and the first sleep increments it to 1. That matches event 4 on id and duration. The completion matches event 9 on type only. Replaying twice yields the same list: `START_TIMER("1", 1000)` then `COMPLETE_WORKFLOW("\"go\"")`.

`changedTimerDurationIsNonDeterministic` rewrites event 4's duration to 2000 and leaves the code sleeping for 1000. `WorkflowReplayer.replay` throws `NonDeterministicWorkflowException` whose message starts with `NON_DETERMINISTIC`. The live worker does not throw that exception. It returns the commands, and `CommandMatcher` records the cause on `WORKFLOW_TASK_FAILED`. The fire time is not part of either check.

A second `START_TIMER` with timer id `"1"` in the extension is `BAD_COMMAND`. A timer in the middle of a completion does not close the run, so a later `SCHEDULE_ACTIVITY` or `COMPLETE_WORKFLOW` in that same extension is still legal.

## Workflow-task identity and failure

The attempt's identity is `(workflowId, scheduledEventId, attempt)`, documented on `WorkflowTask` and `WorkflowTaskCompletion`. `scheduledEventId` is the `WORKFLOW_TASK_SCHEDULED` event id. `attempt` starts at 1 and increases by one on each `WORKFLOW_TASK_FAILED` or `WORKFLOW_TASK_TIMED_OUT`. The projection copies the same pair onto `workflow_task_scheduled_event_id` and `workflow_task_attempt` while the task is outstanding.

Since Phase 15 that triple is not enough. `task_attempt` stores a random UUID string as `token` (primary key, not derived from the workflow id). `TaskAttempts.mintWorkflow` inserts one row per outstanding workflow-task attempt: `kind = WORKFLOW`, `scheduled_event_id`, `attempt`, `queue_name`, `normal_queue`, `routing`. There is at most one row per `(workflow, kind, scheduled event, attempt)`. The completion must echo `taskToken`. `workflowTokenMatches` requires `kind = WORKFLOW`, the same workflow id, the same scheduled event id, and the same attempt. A null token, an unknown token, a stale token, or a reused token is discarded and appends nothing, even when the triple still names the outstanding attempt. Accepting the completion, or replacing the attempt, deletes the row, so a replay of the same Kafka record cannot append twice.

`cacheMiss` on the completion is not a failure cause. `TaskAttempts.forceNormal` points that same attempt at the normal queue. The engine appends nothing and publishes the attempt again with full history.

What each failure does:

| Cause | Event | Next task | Execution |
| --- | --- | --- | --- |
| `NON_DETERMINISTIC` | `WORKFLOW_TASK_FAILED`, `error` is the cause, `detail` is the matcher's sentence | `WORKFLOW_TASK_SCHEDULED` at `attempt + 1`, new token | Stays open. Status unchanged. Commands dropped. |
| `BAD_COMMAND` | Same | Same | Same. Also used when `rejectReason` returns a child or JSON detail. |
| `WORKER_FAILURE` | Same. `detail` is the worker's `failure` text | Same | Same. The worker sent `commands` but the engine ignores them. |
| `UNSUPPORTED_VERSION` | Same. Chosen when `failure` starts with that token, not by the matcher | Same | Stays open so a worker whose range includes the recorded version can take the retry. The same binary fails again. |
| Workflow-task timeout | `WORKFLOW_TASK_TIMED_OUT` with a null `error`, then `WORKFLOW_TASK_SCHEDULED` at `attempt + 1` | New token | Stays open. A late completion for the old token appends nothing. |

There is no attempt cap on workflow-task retries. Backoff grows and then sticks at `retry-max-backoff-ms`. The task is always rescheduled.

The text on `WorkflowTaskCompletion.failure` is what the listener publishes, and that is what the engine classifies. `ReplayDriver.decisionOf` returns `WorkflowRuntime.Decision(commands, null)` on success, or `Decision(empty, failure)` when `ReplaySession.failure()` is set. `finishFailure` clears the command list. `OrderWorkflowDecider.decide` throws `IllegalStateException` with that text. `WorkflowTaskListener.decide` then:

- Publishes `UNKNOWN_WORKFLOW_TYPE:<workflowType>` when no `WorkflowDecider` is registered for the type.
- Forwards the exception message unchanged when it starts with `UNSUPPORTED_VERSION`. `UnsupportedWorkflowVersion.getMessage()` does, and the decider's `IllegalStateException` carries it, so the engine records `UNSUPPORTED_VERSION`.
- Otherwise publishes `DECIDER_EXCEPTION:<exception class>[:message]`. The engine records that as `WORKER_FAILURE`. An unsupported `definitionVersion` takes this path: `OrderWorkflowDecider` throws `IllegalArgumentException("unsupported ORDER definition version " + version)`, which does not start with `UNSUPPORTED_VERSION`.

SDK strings that become `Decision.failure()`, and then `DECIDER_EXCEPTION:...` after the decider rethrows them, include `replay deadline exceeded` (`ReplayDriver.REPLAY_DEADLINE_MS` is 60000), `workflow method must return String or void`, and `WorkflowInvocation.describe` (`class name`, or `class name: message`). A caller interrupt is different. `ReplayDriver.decide` calls `finishFailure("interrupted", ...)` and then throws `IllegalStateException("interrupted during workflow replay")` before `decisionOf` returns, so the listener records `DECIDER_EXCEPTION:<IllegalStateException class>:interrupted during workflow replay`. `WorkflowCodeHook` is the test seam that throws an unexpected exception from `OrderWorkflowImpl`. `NonDeterministicWorkflowException` is thrown by `WorkflowReplayer` in tests. The live path returns the disagreeing commands instead, and the engine's matcher records `NON_DETERMINISTIC`.

## How the SDK replays

`ReplayDriver` (`workflow-sdk/.../ReplayDriver.java`) runs the workflow function off the Kafka listener thread. A fixed pool of `MAX_WORKFLOW_THREADS` (8) daemon threads is named `workflow-sdk-N`. `decide` refuses to run if the caller thread's name already starts with `workflow-sdk-`, so a workflow cannot start another replay. Each task constructs a new workflow instance (`WorkflowInvocation`) and a new `ReplaySession`. The session is not kept across tasks. Sticky caching stores history events, not a suspended thread.

`drive` waits on `session.lock`. When the workflow thread parks, `resumeParked` looks at the command just appended:

- `ACTIVITY`: if `HistoryView` has an outcome for that activity name, `resume` the outcome. A recorded failure becomes `ActivityFailure` on the workflow thread. No outcome means the task ends here (`destroy`).
- `TIMER`: if `TIMER_FIRED` answers the recorded `TIMER_STARTED`, `resumeTimer`. Otherwise destroy.
- `CHILD`: if a child outcome exists for the child id, resume it. Otherwise destroy.
- `AWAIT`: always destroy. `Workflow.await` parked because the condition was false. No command was added for the wait. The next workflow task, scheduled by a signal or a timer, replays from the first event and evaluates the condition again.

`destroy` sets state `DESTROY`. The workflow thread throws `DestroyWorkflowThreadError` (`Error`, so a `catch (Exception)` does not swallow it) and unwinds without running further workflow code. The borrowed thread is back in the pool before `decide` returns, unless the function ignores interruption and never parks. A function that spins without parking and ignores interrupt keeps one pool thread until it returns. `REPLAY_DEADLINE_MS` stops the caller; `join` then waits 5 seconds and cancels the pool task. The deadline is read with `System.nanoTime` on the caller thread only. The workflow thread does not read a clock.

`ReplaySession.PARKS` increments on every park: `awaitActivity` and `parkReturning`, so activity, timer, child, and await all count. The class comment mentions activity, timer, and await; the child path uses the same counter. `commandCount` is what `executeChild` uses to find the recorded child id before it appends the command.

### Sticky cache plus new events

`StickyHistoryCache` (`worker/.../workflow/StickyHistoryCache.java`) is an LRU `LinkedHashMap` keyed by run id, capacity `workflow.worker.sticky-cache-size` (default 1000, values below 1 treated as 1). After a successful decision the listener `put`s the full history it replayed. The next task for that execution is published with `partialHistory` true and only the events after the cached last id.

`extend` appends those events when the cached entry exists and the first new event id is `lastId + 1` (or the new list is empty). It returns the full list. A gap or a missing entry removes any stale row and returns empty. The listener completes the task with `cacheMiss` true. The engine redirects that same attempt to the normal queue with the full history and appends nothing. A child or a continue-as-new run has a new id, so `extend` cannot return another run's prefix.

The decider then calls `WorkflowTask.withHistory(full)` so `partialHistory` is false and replay cannot tell the delivery was partial. Replay always starts at event 1. The cache only avoids shipping the prefix on the sticky topic.

### Query replay

`ReplayDriver.query` uses the same pool, the same deadline, and the same `drive` loop. The session is constructed with `queryName` and `queryPayload`. When replay parks or the function returns, the session invokes the `@QueryMethod` of that name on the workflow object. The answer is `WorkflowRuntime.QueryAnswer`. Commands are not returned. Neither this method nor the engine appends history for a query. A query is not a command and does not occupy a position. `TimerSignalReplayTest.queryReadsReplayState` replays up through an unfired timer and reads the field the function set before it parked; the result is `"sleeping"`.

A signal handler (`@SignalMethod`) and a query handler must not call `Workflow`. `ReplaySession.rejectIfBlocked` fails those calls. Signals already in history are delivered to handlers during replay, before `Workflow.await` evaluates its condition. The delivery count is replay state, not a command.

## Activity result error codes

The engine does not invent an activity failure from a thrown exception. The worker converts every outcome into `ActivityResult` / `ActivityCompletion` before it publishes `activity.results`. `error` is the failure text. `errorType` is what `RetryPolicy.nonRetryableErrorTypes` is matched against. `WorkflowExecutor.errorType` uses `errorType` when it is non-blank and otherwise uses `error`. A null or blank type therefore means the whole error text is the type.

| Code | Where it is set | What history and the workflow see |
| --- | --- | --- |
| `UNKNOWN_ACTIVITY:<stepName>` | `WorkerActivityInvoker.invoke` when no `Activity` bean has that name. `errorType` is null, so the type is the whole string. | `ActivityRetries.retryable` stops the schedule when `maximumAttempts != 0` and `attempt >= maximumAttempts`, or when the type is listed in `nonRetryableErrorTypes`. Otherwise `scheduleRetry` appends nothing. A null policy is stored as `maximumAttempts` 1, so the first failure is final `ACTIVITY_FAILED`. A policy with attempts left retries this string. `ActivityFailure.getError()` is this text. |
| `ACTIVITY_EXCEPTION:<className>` or `ACTIVITY_EXCEPTION:<className>:<message>` | `WorkerActivityInvoker` catches `RuntimeException`. The message is appended only when it is non-blank. | The same `retryable` rule as `UNKNOWN_ACTIVITY`. The exception is not rethrown to the listener, so the engine still gets a result. |
| `STUB_FORCED_FAILURE` | `StubSupport.execute` when `FailAt.matches` the workflow input. Test profile interprets `failAt`. `errorType` is null. | `ACTIVITY_FAILED` with that error. `ORDER` compensates and then `FAIL_WORKFLOW` with the same text. |
| `TIMED_OUT` | `WorkflowExecutor.TIMED_OUT_ERROR`, written by `applyTimeouts` when `deadline_at` is due and the heartbeat deadline is not. | `ACTIVITY_TIMED_OUT`. The workflow sees `ActivityFailure` with this error. A retryable policy appends it only on the final attempt. |
| `HEARTBEAT_TIMEOUT` | `WorkflowExecutor.HEARTBEAT_TIMEOUT_ERROR`, when `heartbeat_deadline_at` is due. | Same event type, `ACTIVITY_TIMED_OUT`, with this error. Heartbeat wins if both deadlines are due. |
| `NON_RETRYABLE` | `ActivityProbe.NON_RETRYABLE`, `error` `"stop"`, `errorType` `NON_RETRYABLE`. The `PROBE` bean exists only on the `test` profile. | The type matches `nonRetryableErrorTypes` exactly, so the attempt is final even if attempts remain. |
| `TRANSIENT` | `ActivityProbe.TRANSIENT`, `error` `"again"`. | Retryable unless the policy lists `TRANSIENT` or the attempt cap is exhausted. |
| `TERMINATED` | Not an activity result. `WorkflowProjection.terminate` sets it on steps that were `RUNNING`. | No `ACTIVITY_*` event. The step row's `error` column is `TERMINATED`. |
| `CHILD_WORKFLOW_FAILED` | Not an activity code. `LinkedExecutions.notifyParent` uses it when a failed child's `error` is null or blank. | `CHILD_WORKFLOW_FAILED.error` on the parent. |

Success output from the ORDER stubs is the JSON text `{"stub":true,"activity":"<name>"}`. That string is `ACTIVITY_COMPLETED.payloadJson`.

`ActivityIdempotencyStore` stores `error` and `errorType` on `activity_completion` in the worker database, keyed so a redelivered task returns the same result and does not run the activity again. The stored type is whatever `ActivityResult.errorType` was. The engine's retry decision uses the type on the Kafka `ActivityCompletion`, which the worker copies from that result. Redelivery of a result the engine has already applied appends nothing, because the step is no longer `RUNNING` at that attempt or the token is already consumed.

