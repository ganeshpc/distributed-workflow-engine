# Flows

Each flow below is one thing a caller or a poller does, the classes that do it, the transaction that commits, and where it can stop without corrupting history. The engine's rule is commit, then publish. A transaction never waits for a worker. A discarded Kafka record appends nothing.

History event names and the projection changes they cause are [04-history-and-commands.md](04-history-and-commands.md). Topic names, HTTP codes, and record fields are [06-transport-and-api.md](06-transport-and-api.md). Tables are [03-data-model.md](03-data-model.md).

Open executions are `PENDING`, `RUNNING`, and `COMPENSATING` (`WorkflowExecutor.open`). Everything else is terminal. The engine clock (`java.time.Clock` injected into the executor, pollers, and `ShardOwnership`) decides deadlines and timer fire times. PostgreSQL `now()` stamps `started_at` and `completed_at`. Those two clocks are not the same value.

## Admit

`POST /api/v1/workflows` is idempotent on `idempotency_key`. The unique index is `uq_workflow_instance_idempotency_key`.

```mermaid
sequenceDiagram
    participant Client
    participant WorkflowController
    participant StartWorkflowService
    participant ShardOwnership
    participant WorkflowHistory
    participant TaskAttempts
    participant WorkflowDispatcher
    participant WorkflowExecutor
    Client->>WorkflowController: POST /api/v1/workflows
    WorkflowController->>StartWorkflowService: start(StartWorkflowCommand)
    StartWorkflowService->>ShardOwnership: workflowIdOnHeldShard()
    StartWorkflowService->>ShardOwnership: fence(shard)
    StartWorkflowService->>WorkflowHistory: prepare ADMITTED and TASK_SCHEDULED
    StartWorkflowService->>TaskAttempts: mintWorkflow
    Note over StartWorkflowService: commit version 0
    StartWorkflowService->>WorkflowDispatcher: submit(workflowId)
    Note over WorkflowDispatcher: schedules run on a workflow- thread
    WorkflowDispatcher->>WorkflowExecutor: run(workflowId)
    WorkflowExecutor->>WorkflowExecutor: publish after the admit commit
```

`StartWorkflowService.validate` rejects a blank or unknown type, a key that is null, blank, or longer than 128, and a blank input. The controller rejects a non-object `input` before that.

When `ShardOwnership.workflowIdOnHeldShard` throws `ShardNotOwnedException`, the service looks up the key. An existing row returns `AdmissionResult(created=false)` and HTTP 200, without fencing. A new key rethrows, and the client gets 503.

The admit transaction (`insert`):

1. `fence` on `shardOf(workflowId)` (`Math.floorMod(id.hashCode(), workflow.shard.count)`, default count 16).
2. Insert `workflow_instance` as `PENDING`, `version` 0, `lineage_id` equal to the id, `current_step` null, `task_queue` from the definition.
3. Insert one `workflow_step` per forward activity, `PENDING`, `attempt` 0.
4. `WorkflowHistory.prepare` builds `WORKFLOW_ADMITTED` (event 1, payload is the input) and `WORKFLOW_TASK_SCHEDULED` (event 2, attempt 1) before the insert, so `last_event_id` is already 2.
5. `history.persist` inserts those rows and enqueues one visibility task in `beforeCommit`.
6. `TaskAttempts.mintWorkflow` inserts the `task_attempt` token.

`saveAndFlush` makes a concurrent insert of the same key throw `DataIntegrityViolationException` inside this transaction. `isIdempotencyKeyViolation` looks for `uq_workflow_instance_idempotency_key`, reloads the winner, and returns 200. The loser does not call `submit`. Any other integrity error propagates.

After commit, only the insert winner calls `WorkflowDispatcher.submit`. The HTTP thread returns the admit snapshot. It does not publish and it does not wait. A publish failure after commit leaves the task outstanding. `RecoveryScanner` republishes it.

`ORDER` is the type the packaged registry admits. Other types exist on the `test` profile. An unknown type is 400, not a new row.

## First workflow task, and `PENDING` to `RUNNING`

```mermaid
sequenceDiagram
    participant WorkflowExecutor
    participant KafkaTaskPublisher
    participant WorkflowTaskListener
    participant WorkflowTaskResultListener
    participant CommandMatcher
    participant WorkflowProjection
    WorkflowExecutor->>KafkaTaskPublisher: publishWorkflowTask
    KafkaTaskPublisher->>WorkflowTaskListener: WorkflowTask full history
    WorkflowTaskListener->>WorkflowTaskResultListener: WorkflowTaskCompletion
    Note over WorkflowTaskResultListener,WorkflowProjection: one transaction
    WorkflowTaskResultListener->>WorkflowExecutor: onWorkflowTaskCompleted
    WorkflowExecutor->>CommandMatcher: match
    WorkflowExecutor->>WorkflowProjection: apply WORKFLOW_TASK_COMPLETED
    Note over WorkflowProjection: PENDING becomes RUNNING
    Note over WorkflowExecutor: commit, then publish
```

Admission has already appended `WORKFLOW_TASK_SCHEDULED` at attempt 1. Status is still `PENDING`. `WorkflowExecutor.run` publishes that task when `workflow_task_dispatch_at` has arrived. Attempt 1's dispatch delay is zero (`WorkflowProjection.retryBackoff`). The record goes to `workflow.tasks.<taskQueue>` with the full history, which is the two admit events.

The worker's `WorkflowTaskListener` replays and returns commands. `WorkflowTaskResultListener` calls `WorkflowExecutor.onWorkflowTaskCompleted`. The completion transaction fences the shard, checks the token and the outstanding `(scheduledEventId, attempt)`, runs `CommandMatcher`, and appends `WORKFLOW_TASK_COMPLETED` before any new command. `WorkflowProjection.apply` for that event clears the outstanding task and, because status is `PENDING`, sets `RUNNING`. That is the transition, including when the task schedules no activity.

A failed or timed-out first task appends `WORKFLOW_TASK_FAILED` or `WORKFLOW_TASK_TIMED_OUT`, which clears the outstanding task, and then `WORKFLOW_TASK_SCHEDULED` at `attempt + 1`. `mintWorkflow` stores a new token for that new task. The net row is still outstanding. Status stays `PENDING`.

Failure points: unknown or reused token appends nothing. `NON_DETERMINISTIC` or `BAD_COMMAND` appends the failure and the retry, not the commands. A publish of the task that never happens is repaired by the recovery scanner, not by the HTTP call.

## Activity schedule, worker execution, result

An accepted `SCHEDULE_ACTIVITY` is applied in the same completion transaction as `WORKFLOW_TASK_COMPLETED`.

```mermaid
sequenceDiagram
    participant WorkflowExecutor
    participant WorkflowHistory
    participant ActivityRetries
    participant KafkaTaskPublisher
    participant TaskListener
    participant ActivityIdempotencyStore
    participant WorkerActivityInvoker
    participant ActivityResultListener
    WorkflowExecutor->>WorkflowHistory: append ACTIVITY_SCHEDULED
    WorkflowExecutor->>ActivityRetries: open
    Note over WorkflowExecutor: commit, then publish
    WorkflowExecutor->>KafkaTaskPublisher: publishActivityTask
    KafkaTaskPublisher->>TaskListener: ActivityTask
    TaskListener->>ActivityIdempotencyStore: find(workflowId, stepName, attempt)
    alt miss
        TaskListener->>WorkerActivityInvoker: invoke
        WorkerActivityInvoker-->>TaskListener: ActivityResult
        TaskListener->>ActivityIdempotencyStore: record
    else hit
        ActivityIdempotencyStore-->>TaskListener: stored ActivityCompletion
    end
    TaskListener->>ActivityResultListener: ActivityCompletion
    ActivityResultListener->>WorkflowExecutor: onActivityResult
    WorkflowExecutor->>WorkflowHistory: append ACTIVITY_COMPLETED or ACTIVITY_FAILED
```

What commits together on the engine, before the publish: the history events (`WORKFLOW_TASK_COMPLETED`, `ACTIVITY_SCHEDULED`, and any sibling commands), the projection (`workflow_step` becomes `RUNNING`, `attempt` incremented, `deadline_at` set), the `activity_retry` row (`ActivityRetries.open`, one attempt when the policy is null), and the activity `task_attempt` token. The visibility task is inserted in `beforeCommit` of that same transaction.

`TaskListener` does not run the activity inside the idempotency transaction. `ActivityIdempotencyStore` commits the result, then the listener publishes `activity.results`. The key is `(workflowId, stepName, attempt)`. A second delivery of the same attempt republishes the stored completion and does not call `WorkerActivityInvoker`. Two threads can both miss and both execute. The primary key keeps one row, and the loser publishes the winner. A crash after that commit and before publish is recovered by the next delivery. A crash during execute, before commit, runs the activity again. That window is the remaining at-least-once gap.

`applyActivityResult` fences, checks the token (`kind = ACTIVITY`, same workflow, attempt, and activity name), and locks the instance. The step must be `RUNNING` at that attempt. If an `activity_retry` row exists, it must be `IN_FLIGHT` at that attempt. A null row does not block the append. A success appends `ACTIVITY_COMPLETED`. A final failure appends `ACTIVITY_FAILED`. `scheduleWorkflowTaskIfIdle` appends `WORKFLOW_TASK_SCHEDULED` at attempt 1 when none is outstanding. The token is consumed. Publish of the follow-up workflow task happens after commit.

A result for a step that is no longer `RUNNING`, or a retry row in the wrong phase, consumes the token and appends nothing. An unknown token appends nothing and is not consumed, because there is no row. A retryable failure does not append. See the retry section.

`UNKNOWN_ACTIVITY` and `ACTIVITY_EXCEPTION` are ordinary failed results. The invoker does not throw them to the listener, so the engine still receives a completion.

## Sticky delivery and fallback

```mermaid
sequenceDiagram
    participant WorkflowExecutor
    participant TaskAttempts
    participant KafkaTaskPublisher
    participant WorkflowTaskListener
    participant StickyHistoryCache
    Note over WorkflowExecutor,TaskAttempts: completion transaction
    WorkflowExecutor->>TaskAttempts: assignSticky
    Note over WorkflowExecutor: commit
    WorkflowExecutor->>KafkaTaskPublisher: partial history, sticky queue
    KafkaTaskPublisher->>WorkflowTaskListener: WorkflowTask partialHistory
    WorkflowTaskListener->>StickyHistoryCache: extend
    alt contiguous prefix
        WorkflowTaskListener->>WorkflowTaskListener: decide full history
    else miss
        WorkflowTaskListener->>WorkflowExecutor: cacheMiss completion
        Note over WorkflowExecutor: forceNormal, no history event
        WorkflowExecutor->>KafkaTaskPublisher: full history, normal queue
    end
```

After a workflow-task completion whose `stickyQueue` is set and `cacheMiss` is false, `WorkflowExecutor.rememberSticky` writes `workflow_sticky` (`sticky_queue`, `seen_event_id`). The next workflow task for that run is routed `STICKY` on `task_attempt`. `queue_name` becomes the worker's sticky queue. `normal_queue` stays the execution's queue. `schedule_to_start_deadline_at` is the engine clock plus `workflow.matching.sticky-schedule-to-start-ms` (default 5000). The published `WorkflowTask` has `partialHistory` true and only the events after `seen_event_id`.

`WorkflowTaskListener` calls `StickyHistoryCache.extend`. A contiguous prefix returns the full history, and the decider replays that. The completion names the same sticky queue, which refreshes the assignment. A gap or a missing entry publishes `cacheMiss` true and does not decide. `TaskAttempts.forceNormal` points the same attempt at `normal_queue`, deletes the sticky row, and appends no event. The republish carries the full history.

`TimeoutPoller` also redirects when `schedule_to_start_deadline_at` has passed and the workflow-task deadline has not. That path appends nothing. The attempt number does not change. Activity tasks are never sticky. A child or a continue-as-new run has a new id and no sticky row, so it cannot reuse this run's cache.

Failure point: a sticky worker that dies without answering hits the schedule-to-start deadline (5 seconds by default) or, if the task itself runs long, the workflow-task timeout (10 seconds). The first redirects. The second appends `WORKFLOW_TASK_TIMED_OUT` and schedules the next attempt, which is routed again from current sticky state.

## Workflow close

```mermaid
sequenceDiagram
    participant WorkflowInvocation
    participant WorkflowExecutor
    participant WorkflowHistory
    participant LinkedExecutions
    participant KafkaTaskPublisher
    WorkflowInvocation->>WorkflowExecutor: COMPLETE, FAIL, CANCEL, or CONTINUE_AS_NEW
    Note over WorkflowExecutor,LinkedExecutions: one completion transaction
    WorkflowExecutor->>WorkflowHistory: append WORKFLOW_TASK_COMPLETED
    WorkflowExecutor->>WorkflowHistory: append the close event
    WorkflowExecutor->>LinkedExecutions: notifyParent when this run is a child
    Note over WorkflowExecutor: commit
    WorkflowExecutor->>KafkaTaskPublisher: afterCommit still publishes activity tasks
```

A closing command is the last command of a completion. The same transaction appends `WORKFLOW_TASK_COMPLETED` and exactly one of the close events. `clearWorkflowTask` runs. If this run is a child and the parent is open, `LinkedExecutions.notifyParent` runs in that transaction. `Dispatch.closed` only drops `publishedWorkflowTasks` and `activityRepublishedAt` for this run. `afterCommit` still publishes every `ActivityTask` collected in that completion, including an activity scheduled before the closing command, and it still publishes workflow tasks for other runs (the child, the next run, or the parent). It does not schedule another workflow task for the closed run. A result for an activity published after the close finds the run no longer open and appends nothing.

| Command | Event | Status |
| --- | --- | --- |
| `COMPLETE_WORKFLOW` | `WORKFLOW_COMPLETED` | `COMPLETED`, `output_json` set |
| `FAIL_WORKFLOW` | `WORKFLOW_FAILED` | `FAILED`, or `COMPENSATED` when at least one compensation step exists and every one is `COMPLETED` |
| `CANCEL_WORKFLOW` | `WORKFLOW_CANCELED` | `CANCELED` |
| `CONTINUE_AS_NEW` | `WORKFLOW_CONTINUED_AS_NEW` | `CONTINUED_AS_NEW`, and a new run is admitted |

`WorkflowInvocation` chooses the command. A normal return of `String` or `void` becomes `COMPLETE_WORKFLOW`, unless `cancelRequested()` is still true, in which case it becomes `CANCEL_WORKFLOW`. `WorkflowFailure`, an escaping `ActivityFailure`, and an escaping `ChildWorkflowFailure` become `FAIL_WORKFLOW`. `CanceledFailure` becomes `CANCEL_WORKFLOW`. `ContinueAsNew` becomes `CONTINUE_AS_NEW`.

A command after a closing command is `BAD_COMMAND`. The whole completion is rejected and the execution stays open.

`notifyParent` writes `CHILD_WORKFLOW_COMPLETED` for `COMPLETED`, and `CHILD_WORKFLOW_FAILED` for `FAILED` or `COMPENSATED`. `CANCELED`, `TERMINATED`, and `CONTINUED_AS_NEW` do not notify. A closed parent is not updated.

## Compensation inside workflow code

The engine does not walk steps backward. `OrderWorkflowImpl.execute` does.

```mermaid
sequenceDiagram
    participant OrderWorkflowImpl
    participant Workflow
    participant ActivityStub
    OrderWorkflowImpl->>ActivityStub: createOrder through sendNotification
    ActivityStub-->>OrderWorkflowImpl: ActivityFailure
    OrderWorkflowImpl->>OrderWorkflowImpl: compensate newest first
    OrderWorkflowImpl->>Workflow: runDetached on CanceledFailure
    OrderWorkflowImpl-->>Workflow: throw WorkflowFailure or rethrow CanceledFailure
```

The forward calls are `CREATE_ORDER`, `RESERVE_INVENTORY`, `PROCESS_PAYMENT`, `CREATE_SHIPMENT`, `SEND_NOTIFICATION`. Each success is appended to a local list. That list is replay state: it is rebuilt from history on every workflow task, because a new `OrderWorkflowImpl` is constructed per task.

On `ActivityFailure`, `compensate` walks the list from newest to oldest and calls the matching `COMPENSATE_*` activity. A compensation failure throws `WorkflowFailure` with that compensation's error and does not run the older ones. When the walk finishes, the original `ActivityFailure` is rethrown as `WorkflowFailure`. The SDK emits `FAIL_WORKFLOW`. `WorkflowProjection.compensated` then sets `COMPENSATED` only when the compensation list is non-empty and every row is `COMPLETED`. An empty list, and a failed compensation, leave the instance `FAILED`. The failed forward activity is not compensated. With an empty list the function fails immediately.

On `CanceledFailure`, the same walk runs inside `Workflow.runDetached`, which suppresses `CanceledFailure` for the duration so the compensation activities can be scheduled. The original `CanceledFailure` is then rethrown, and the SDK emits `CANCEL_WORKFLOW`. Status becomes `CANCELED`, not `COMPENSATED`.

Scheduling a compensation activity sets the instance to `COMPENSATING` (`WorkflowDefinition.isCompensation`). Completing it marks the forward step `COMPENSATED` and leaves the instance status for the closing command.

## Timer start and fire

```mermaid
sequenceDiagram
    participant ReplaySession
    participant WorkflowExecutor
    participant WorkflowHistory
    participant TimerPoller
    ReplaySession->>WorkflowExecutor: START_TIMER command
    Note over WorkflowExecutor,WorkflowHistory: completion transaction
    WorkflowExecutor->>WorkflowHistory: append TIMER_STARTED
    WorkflowExecutor->>WorkflowExecutor: insert workflow_timer
    Note over WorkflowExecutor: commit, task ends if the timer has not fired
    TimerPoller->>WorkflowExecutor: fireTimer when fire_at is due
    Note over WorkflowExecutor,WorkflowHistory: fire transaction
    WorkflowExecutor->>WorkflowHistory: append TIMER_FIRED and delete the row
```

`Workflow.sleep` emits `START_TIMER` with id `"1"`, `"2"`, … and parks (`ParkKind.TIMER`). On accept, `WorkflowExecutor.appendTimer` appends `TIMER_STARTED` in the completion transaction and inserts `workflow_timer` (`fire_at` = engine clock plus `durationMillis`). The projection does not change. The workflow task ends if the timer has not fired, because replay cannot resume the park.

`TimerPoller` scans at `workflow.timer.interval-ms` (default 1000) and once on `ApplicationReadyEvent`. Each pass loads at most `workflow.timer.batch-size` rows (default 100) with `fire_at <= clock`. A row is offered to `WorkflowExecutor.fireTimer` only when this process `ownsOrPrefers` the execution's stored shard. `applyTimerFired` fences, appends `TIMER_FIRED` once, deletes the row, and schedules a workflow task when none is outstanding. A closed run deletes the row and appends nothing. A timer whose fire time is still ahead appends nothing and keeps the row. Delete and append commit together, so a restart cannot fire the same timer twice.

`workflow.timer.enabled` false stops this scan only. A lost publish of the follow-up workflow task is the recovery scanner's job. The timer row is already gone.

## Signal, including during an outstanding task

```mermaid
sequenceDiagram
    participant WorkflowController
    participant SignalWorkflowService
    participant WorkflowExecutor
    participant WorkflowHistory
    participant KafkaTaskPublisher
    WorkflowController->>SignalWorkflowService: signal
    SignalWorkflowService->>WorkflowExecutor: signal
    Note over WorkflowExecutor,WorkflowHistory: one transaction, fence then lock
    WorkflowExecutor->>WorkflowHistory: append WORKFLOW_SIGNALED
    alt no workflow task outstanding
        WorkflowExecutor->>WorkflowHistory: append WORKFLOW_TASK_SCHEDULED attempt 1
    else task already outstanding
        Note over WorkflowHistory: signal stays in history, no second task yet
    end
    Note over WorkflowExecutor: commit
    WorkflowExecutor->>KafkaTaskPublisher: publish only if a task was scheduled
```

`SignalWorkflowService.signal` checks the name (1..128) and a non-blank JSON body, then `WorkflowExecutor.signal`. The transaction resolves the shard, fences, locks the instance, rejects a closed run with `WorkflowClosedException`, appends `WORKFLOW_SIGNALED`, and calls `scheduleWorkflowTaskIfIdle`. Publish is after commit. HTTP returns 202. The payload is not logged.

There is no signal buffer table. If `workflow_task_scheduled_event_id` is already set, `scheduleWorkflowTaskIfIdle` appends nothing. The signal is still in history, with an event id greater than the outstanding task's id. `WorkflowTask.history` for that task ends at the scheduling event, so the worker does not see the signal yet. When the completion is accepted, `hasUnseenResults` is true because `WORKFLOW_SIGNALED` sits after `scheduledEventId`. The same transaction appends a new `WORKFLOW_TASK_SCHEDULED` at attempt 1. The next replay delivers the signal to `@SignalMethod` handlers before the next park.

A signal to a missing id is 404 before the fence. A signal to a closed run on the owner is 409. A signal to an id whose shard this process does not hold is 503, including when the run is closed, because the fence runs before the closed check. Nothing is appended on 503, and the process does not try to acquire the shard.

Duplicate delivery of the same HTTP request appends a second signal. HTTP signals are not idempotent. Kafka redelivery of a workflow-task completion is idempotent on the task token, which is a different record.

## Query

```mermaid
sequenceDiagram
    participant WorkflowController
    participant QueryWorkflowService
    participant QueryDispatcher
    participant KafkaTaskPublisher
    participant QueryTaskListener
    participant QueryResultListener
    WorkflowController->>QueryWorkflowService: query
    QueryWorkflowService->>QueryDispatcher: ask
    Note over QueryWorkflowService: no lock, no history append
    QueryDispatcher->>KafkaTaskPublisher: publishQuery
    KafkaTaskPublisher->>QueryTaskListener: QueryTask full history
    QueryTaskListener->>QueryResultListener: QueryCompletion
    QueryResultListener->>QueryDispatcher: complete the in-memory future
    QueryDispatcher-->>WorkflowController: result, or 504 on timeout
```

`QueryWorkflowService.query` loads the instance and `WorkflowHistory.readApi`, builds a `QueryTask` with a new `requestId` and the full history, and calls `QueryDispatcher.ask`. That publishes `workflow.queries.<taskQueue>` and waits up to `workflow.query.timeout-ms` (default 3000) on an in-memory `CompletableFuture`. No row is locked. No event is appended. Any engine process may do this. It does not take a lease.

`QueryTaskListener` replays through `ReplayDriver.query` and publishes `QueryCompletion` on `workflow.query.results`. `QueryResultListener` completes the future. A late or duplicate reply is ignored. A failure starting with `UNKNOWN_QUERY` becomes 404. Any other failure becomes 500. No reply becomes 504. A publish failure becomes 503. A process restart drops waiters. The client can retry. Nothing was written.

A query handler must not call `Workflow`. If it does, the session records a query failure and does not append a command.

## Child start and close notification

`START_CHILD_WORKFLOW` is accepted inside the parent's workflow-task completion, after `WORKFLOW_TASK_COMPLETED`. `LinkedExecutions.rejectReason` can still fail the task as `BAD_COMMAND` (unknown type, bad JSON, id not a UUID, id already exists, type longer than 64) before any event of that transaction is appended.

```mermaid
sequenceDiagram
    participant WorkflowExecutor
    participant LinkedExecutions
    participant Child as child workflow_instance
    participant Parent as parent workflow_instance
    WorkflowExecutor->>LinkedExecutions: startChild
    LinkedExecutions->>Parent: append CHILD_WORKFLOW_STARTED
    LinkedExecutions->>Child: admit PENDING, events 1 and 2, same shard
    Note over WorkflowExecutor: commit, then publish child workflow task
    Note over Child: child later closes in its own completion
    Child->>LinkedExecutions: notifyParent
    LinkedExecutions->>Parent: append CHILD_WORKFLOW_COMPLETED or FAILED
    LinkedExecutions->>Parent: WORKFLOW_TASK_SCHEDULED if idle
```

The child id is `UUID.randomUUID()` when the command omits one, generated once on accept. Replay copies it from `relatedWorkflowId`. The child's idempotency key is `child:<parentId>:<scheduledEventId>:<commandIndex>`. `shard_id` is the parent's shard, not `shardOf(childId)`. History on the child is `WORKFLOW_ADMITTED` (with `parentWorkflowId`) and `WORKFLOW_TASK_SCHEDULED` attempt 1. The parent's status does not change because of the child-start event. `PENDING` to `RUNNING` already happened on the parent's `WORKFLOW_TASK_COMPLETED`.

The smaller run id is locked first (`lockForDecision`) so a parent decision and a child close cannot deadlock. `notifyParent` runs in the child's close transaction. It appends the result only for `COMPLETED`, `FAILED`, or `COMPENSATED`, and only when the parent is open. The related id is the child's lineage id. If the parent already has a workflow task, the result is appended and no second task is scheduled. The parent's completion will see it as an unseen result, the same way a signal works.

Parent close policy is abandon. Cancel and terminate of the parent do not write anything on the child. A later child result finds the parent closed and appends nothing.

Failure points: a child id collision is `BAD_COMMAND` and the parent's task is retried with none of its commands appended. A publish of the child's first workflow task can fail after commit. The child's row is `PENDING` with an outstanding task, and the owner's recovery scanner republishes it.

## Continue-as-new

```mermaid
sequenceDiagram
    participant Workflow
    participant WorkflowInvocation
    participant WorkflowExecutor
    participant LinkedExecutions
    Workflow->>WorkflowInvocation: throw ContinueAsNew
    WorkflowInvocation->>WorkflowExecutor: CONTINUE_AS_NEW command
    Note over WorkflowExecutor,LinkedExecutions: same completion transaction
    WorkflowExecutor->>LinkedExecutions: continueAsNew
    LinkedExecutions->>LinkedExecutions: append WORKFLOW_CONTINUED_AS_NEW
    LinkedExecutions->>LinkedExecutions: delete workflow_timer rows
    LinkedExecutions->>LinkedExecutions: admit the next run, empty history
    Note over WorkflowExecutor: commit, then publish the new run
```

`Workflow.continueAsNew` throws `ContinueAsNew`. The SDK emits `CONTINUE_AS_NEW`, which must be the last command. `LinkedExecutions.continueAsNew` in that same completion transaction:

1. Appends `WORKFLOW_CONTINUED_AS_NEW` on this run. Status becomes `CONTINUED_AS_NEW`. `continued_workflow_id` is the new id.
2. Deletes every `workflow_timer` row for this run. Those timers do not fire and are not copied.
3. Admits the next run: same lineage, type, definition version, task queue, parent, and shard. Idempotency key `can:<thisRunId>`. History is only admission (with `relatedWorkflowId` pointing at this run) and `WORKFLOW_TASK_SCHEDULED` attempt 1.

Signals already in this history stay here. `GET` of this id returns this run. The new run is addressed by its own id. A sticky cache entry for this id is not the new run's history.

`rejectReason` returns `input is not JSON` when the payload is not JSON, and the task fails as `BAD_COMMAND` before any event of the transaction is appended.

## Cancel

```mermaid
sequenceDiagram
    participant WorkflowController
    participant CancelWorkflowService
    participant WorkflowExecutor
    participant WorkflowHistory
    participant ReplaySession
    WorkflowController->>CancelWorkflowService: cancel
    CancelWorkflowService->>WorkflowExecutor: cancel
    Note over WorkflowExecutor,WorkflowHistory: fence, then lock
    alt cancel_requested already true
        WorkflowExecutor-->>WorkflowController: 200, append nothing
    else first request on an open run
        WorkflowExecutor->>WorkflowHistory: append WORKFLOW_CANCEL_REQUESTED
        Note over WorkflowExecutor: commit, 202
    end
    ReplaySession->>ReplaySession: observeCancellation throws CanceledFailure
    ReplaySession->>WorkflowExecutor: CANCEL_WORKFLOW on a later task
```

`POST /api/v1/workflows/{id}/cancel` calls `CancelWorkflowService`, which calls `WorkflowExecutor.cancel`. The transaction fences, locks, and:

- Throws `WorkflowNotFoundException` when the id is unknown (404).
- Throws `ShardNotOwnedException` when this process does not hold the shard (503). Appends nothing.
- Throws `WorkflowClosedException` when the owner sees a terminal status (409).
- Returns without appending when `cancel_requested` is already true (HTTP 200).
- Otherwise appends `WORKFLOW_CANCEL_REQUESTED`, sets `cancel_requested`, and schedules a workflow task when none is outstanding (HTTP 202).

The workflow observes the event at the next yield. `ReplaySession.observeCancellation` throws `CanceledFailure` before the next command when the request is visible at that position. Inside `runDetached` it does not throw. The SDK then emits `CANCEL_WORKFLOW` unless the function already handled it. A running child is not canceled.

A second cancel while the flag is set does not append a second event. Kafka redelivery is not involved. This is the HTTP call.

## Terminate

```mermaid
sequenceDiagram
    participant WorkflowController
    participant TerminateWorkflowService
    participant WorkflowExecutor
    participant WorkflowHistory
    participant TaskAttempts
    participant ActivityRetries
    WorkflowController->>TerminateWorkflowService: terminate
    TerminateWorkflowService->>WorkflowExecutor: terminate
    Note over WorkflowExecutor,ActivityRetries: one transaction, fence before the closed check
    WorkflowExecutor->>WorkflowHistory: append WORKFLOW_TERMINATED
    WorkflowExecutor->>TaskAttempts: consumeAll
    WorkflowExecutor->>ActivityRetries: deleteAll
    WorkflowExecutor->>WorkflowExecutor: delete workflow_timer rows
    Note over WorkflowExecutor: commit, publish nothing
```

`POST /api/v1/workflows/{id}/terminate` calls `WorkflowExecutor.terminate`. The transaction fences before the closed check, locks the instance, and appends `WORKFLOW_TERMINATED`. The same transaction calls `TaskAttempts.consumeAll`, `ActivityRetries.deleteAll`, and `WorkflowTimerRepository.deleteByWorkflowInstanceId`. The projection sets `TERMINATED` and marks `RUNNING` steps `FAILED` with error `TERMINATED`. No workflow task is published. Workflow code does not run. A later result finds the run closed or the token gone and appends nothing.

404, 503, and 409 follow the same order as cancel. A running child shares the shard and is not locked or written. It keeps running.

## Heartbeat and heartbeat timeout

```mermaid
sequenceDiagram
    participant TaskListener
    participant ActivityHeartbeats
    participant ActivityHeartbeatClient
    participant HeartbeatListener
    participant WorkflowExecutor
    participant ActivityRetries
    participant KafkaTaskPublisher
    participant HeartbeatResponseListener
    participant TimeoutPoller
    TaskListener->>ActivityHeartbeats: bind beat
    ActivityHeartbeats->>ActivityHeartbeatClient: beat
    ActivityHeartbeatClient->>HeartbeatListener: ActivityHeartbeat on activity.heartbeats
    Note over HeartbeatListener,ActivityRetries: no history append, version unchanged
    HeartbeatListener->>WorkflowExecutor: heartbeat
    WorkflowExecutor->>ActivityRetries: recordHeartbeat
    HeartbeatListener->>KafkaTaskPublisher: publishHeartbeatResponse
    KafkaTaskPublisher->>HeartbeatResponseListener: activity.heartbeat.results
    HeartbeatResponseListener->>ActivityHeartbeatClient: complete the waiter
    TimeoutPoller->>WorkflowExecutor: timeoutIfDue
    Note over WorkflowExecutor: HEARTBEAT_TIMEOUT, retry or ACTIVITY_TIMED_OUT
```

An activity calls `ActivityHeartbeats`, which sends `ActivityHeartbeat` on `activity.heartbeats`, keyed by the activity token. `HeartbeatListener` calls `WorkflowExecutor.heartbeat`. The transaction does not append history and does not bump `@Version`. `ActivityRetries.recordHeartbeat` stores `last_heartbeat_at` and the details, and moves `workflow_step.heartbeat_deadline_at` to now plus `heartbeat_timeout_ms` when that timeout is set. The reply is `ActivityHeartbeatResponse` on `activity.heartbeat.results`, published after commit, keyed by the token.

A non-owner throws `ShardNotOwnedException`. The listener returns without a reply. An unknown token, a non-activity token, details longer than 65536 characters, or a retry row that is not `IN_FLIGHT` returns `HeartbeatDecision.REJECTED` (`accepted` false). A closed execution returns `CLOSED` (`cancelRequested` true) and stores nothing. `cancel_requested` on an open run is reported as `cancelRequested` true with `accepted` true when the heartbeat was stored.

`TimeoutPoller` (`workflow.timeout.interval-ms`, default 2000, plus a pass on startup) calls `WorkflowExecutor.timeoutIfDue`. When `heartbeat_deadline_at` is due, the error is `HEARTBEAT_TIMEOUT`. If the retry policy allows another attempt, `scheduleRetry` moves the row to `WAITING`, clears both deadlines, and appends nothing. Otherwise the transaction appends `ACTIVITY_TIMED_OUT` with that error, consumes the token, and schedules a workflow task if none is outstanding. The activity thread is not interrupted. A late completion is discarded. If both the start-to-close deadline and the heartbeat deadline are due, the heartbeat error wins.

`workflow.heartbeat.timeout-ms` (default 5000) is how long `ActivityHeartbeatClient.beat` waits for the reply. A missed reply returns false and the activity keeps running. It is not the engine's heartbeat deadline and it is not a send interval. The engine's deadline is `heartbeatTimeoutMillis` on the schedule command. The activity decides when to call `beat`.

## Activity retry by policy

```mermaid
sequenceDiagram
    participant WorkflowExecutor
    participant ActivityRetries
    participant TaskAttempts
    participant KafkaTaskPublisher
    participant TimeoutPoller
    Note over WorkflowExecutor,ActivityRetries: failure or deadline transaction, no history event
    WorkflowExecutor->>ActivityRetries: scheduleRetry
    ActivityRetries->>ActivityRetries: phase WAITING, next_attempt_at set
    WorkflowExecutor->>TaskAttempts: consume the current token
    Note over WorkflowExecutor: commit
    TimeoutPoller->>WorkflowExecutor: promoteDueActivityRetries
    Note over WorkflowExecutor,TaskAttempts: promote transaction
    WorkflowExecutor->>ActivityRetries: promote, attempt plus 1, IN_FLIGHT
    WorkflowExecutor->>TaskAttempts: mint the new activity token
    Note over WorkflowExecutor: commit
    WorkflowExecutor->>KafkaTaskPublisher: publishActivityTask
```

`RetryPolicy` rides on `SCHEDULE_ACTIVITY` and is copied into `activity_retry` by `ActivityRetries.open`. A null policy is stored as `maximumAttempts` 1, so the first failure is final. History does not record intermediate attempts.

On a failed completion or a due deadline, `scheduleRetry` returns true when the row is `IN_FLIGHT`, the attempt is under the cap (`maximumAttempts` 0 means no cap), and the error type is not in `nonRetryableErrorTypes`. The type is `errorType` when it is non-blank, otherwise the `error` text. The row becomes `WAITING`, `next_attempt_at` is the engine clock plus `backoffMillis`, and the step stays `RUNNING` with deadlines cleared. The current token is consumed. No history event is appended.

`promote` runs from `TimeoutPoller` and from `WorkflowExecutor.run` when `next_attempt_at` is due. It increments `attempt`, sets the phase back to `IN_FLIGHT`, mints a new activity token, and restores deadlines. The new `ActivityTask` is published after commit. A second pass sees `IN_FLIGHT` and does not promote again. A non-owner does not promote.

The final attempt appends one of `ACTIVITY_COMPLETED`, `ACTIVITY_FAILED`, or `ACTIVITY_TIMED_OUT`. The event's `attempt` is the attempt that produced the outcome.

Backoff after the attempt that just failed: `initialIntervalMillis` for attempt 1, then the previous delay times `backoffCoefficient`, capped at `maximumIntervalMillis` (`ActivityRetries.backoffMillis`).

## Workflow-task timeout and retry

```mermaid
sequenceDiagram
    participant TimeoutPoller
    participant WorkflowExecutor
    participant WorkflowHistory
    participant TaskAttempts
    participant KafkaTaskPublisher
    TimeoutPoller->>WorkflowExecutor: timeoutIfDue
    Note over WorkflowExecutor,TaskAttempts: one transaction
    WorkflowExecutor->>WorkflowHistory: append WORKFLOW_TASK_TIMED_OUT
    WorkflowExecutor->>WorkflowHistory: append WORKFLOW_TASK_SCHEDULED attempt plus 1
    WorkflowExecutor->>TaskAttempts: mintWorkflow
    Note over WorkflowExecutor: commit
    WorkflowExecutor->>KafkaTaskPublisher: publish the new attempt
    Note over WorkflowExecutor: a late completion for the old token appends nothing
```

`TimeoutPoller` treats `workflow_task_deadline_at` as due when it is non-null and not after the engine clock. The deadline was set at schedule time: dispatch time plus `workflow.workflow-task.timeout-ms` (default 10000). Dispatch time is now for attempt 1, and now plus `retryBackoff` for later attempts. The backoff starts at `workflow.workflow-task.retry-initial-backoff-ms` (default 1000), doubles per attempt, and caps at `retry-max-backoff-ms` (default 60000).

The timeout transaction appends `WORKFLOW_TASK_TIMED_OUT` and `WORKFLOW_TASK_SCHEDULED` at `attempt + 1`, and `mintWorkflow` replaces the token. There is no attempt cap. A completion for the old token finds either a consumed token or an attempt that is no longer outstanding, and appends nothing.

The same poll, when the workflow-task deadline is not due, republishes a sticky attempt whose schedule-to-start deadline has passed. That republish appends no event.

A worker that throws, an `UNSUPPORTED_VERSION`, a matcher rejection, and a timeout all leave the execution open. They differ in the event: failure causes use `WORKFLOW_TASK_FAILED`, and the deadline uses `WORKFLOW_TASK_TIMED_OUT`.

## Recovery scanner after a restart

```mermaid
sequenceDiagram
    participant RecoveryScanner
    participant ShardOwnership
    participant WorkflowHistory
    participant WorkflowDispatcher
    participant WorkflowExecutor
    participant KafkaTaskPublisher
    RecoveryScanner->>ShardOwnership: ownsOrPrefers then prepareAppend
    RecoveryScanner->>WorkflowHistory: read, find outstanding WORKFLOW_TASK_SCHEDULED
    RecoveryScanner->>WorkflowDispatcher: submit when dispatch time has come
    WorkflowDispatcher->>WorkflowExecutor: run
    Note over WorkflowExecutor: appends nothing
    WorkflowExecutor->>KafkaTaskPublisher: republish the same token
```

`RecoveryScanner` runs on `ApplicationReadyEvent` and then every `workflow.recovery.interval-ms` (default 2000). `workflow.recovery.enabled` false makes `scan` return immediately.

It loads open executions on a shard this process holds or prefers, then `prepareAppend`. For each one `due` reads history and finds the outstanding workflow task: the newest `WORKFLOW_TASK_SCHEDULED` that no `WORKFLOW_TASK_COMPLETED`, `WORKFLOW_TASK_FAILED`, or `WORKFLOW_TASK_TIMED_OUT` answers. It submits when that id is still the row's `workflow_task_scheduled_event_id`, `workflowTaskPublished` is false for it, and `workflow_task_dispatch_at` is null or not after the engine clock. A task still inside retry backoff is not submitted. It also submits when `activityRepublishDue` is true: the step is `RUNNING`, its `deadline_at` is not due (null is not due), and `next_attempt_at` is null or due. A `WAITING` retry clears the deadlines and sets `next_attempt_at`, so that same check submits the execution when the backoff elapses. `WorkflowExecutor.run` then skips republish of a `WAITING` row and `promoteDueActivityRetries` publishes the next attempt. `run` appends nothing on the republish path. A due activity deadline is left for `TimeoutPoller`.

After a restart `publishedWorkflowTasks` is empty, so `workflowTaskPublished` is false. The first pass republishes outstanding workflow tasks whose dispatch time has come, on the queue the matching row names, with the same token. It does not republish a task whose `workflow_task_dispatch_at` is still ahead. Activity republish spacing is the other in-memory map, `activityRepublishedAt`, keyed by workflow id and then `step:attempt`. That map is empty after a restart, so the first eligible republish happens immediately, and later ones are at most once per `workflow.dispatch.republish-after-ms` (default 30000). Terminal executions are never selected. An idempotent POST does not submit.

An open execution whose history has no workflow-task event is logged and skipped. The scanner does not resume a pre-history row. A disagreement between history and the mutable task columns is logged and skipped.

A non-owner does not submit. After a lease moves, the next pass on the new owner publishes what is still outstanding.

## Visibility indexing

```mermaid
sequenceDiagram
    participant WorkflowHistory
    participant VisibilityTaskWriter
    participant VisibilityIndexer
    participant Visibility as workflow_visibility
    Note over WorkflowHistory,VisibilityTaskWriter: append transaction
    WorkflowHistory->>VisibilityTaskWriter: enqueue, replaced by later events
    Note over VisibilityTaskWriter: beforeCommit inserts visibility_task
    VisibilityIndexer->>VisibilityIndexer: lock next task FOR UPDATE SKIP LOCKED
    Note over VisibilityIndexer,Visibility: indexer transaction
    VisibilityIndexer->>Visibility: upsert where last_event_id moves forward
    VisibilityIndexer->>VisibilityIndexer: delete the visibility_task
```

Every append transaction enqueues one visibility task. `VisibilityTaskWriter.enqueue` keeps a single snapshot on the transaction, replaced by later events in the same transaction, and inserts it in `beforeCommit`. The row is the state after the last event: workflow id, shard, event id, type, status, start time, close time (only when the status is terminal, and then `databaseNow`), task queue, and parent. A rolled-back fence rolls the task back. The insert does not add a second `@Version` bump. A failed insert rolls the history back with it, so a committed event is not left without a task.

`VisibilityIndexer` drains on startup and every `workflow.visibility.interval-ms` (default 1000), on the `visibility-` scheduler (`visibilityTaskScheduler`), separate from the `schedule-` thread the other pollers share. Each pass takes at most `workflow.visibility.batch-size` tasks (default 100). Values above `VisibilityIndexer.MAX_BATCH` (100) are reduced. It locks the next `visibility_task` with `FOR UPDATE SKIP LOCKED` where `not_before <= now()` and `shard_id` is a shard this process holds. `applyLocked` upserts `workflow_visibility` and deletes the task in that same transaction:

```sql
INSERT INTO workflow_visibility (
    workflow_id, workflow_type, status, start_time, close_time, task_queue,
    parent_workflow_id, last_event_id)
VALUES (
    :workflowId, :workflowType, :status, :startTime, :closeTime, :taskQueue,
    :parentWorkflowId, :eventId)
ON CONFLICT (workflow_id) DO UPDATE SET
    workflow_type = EXCLUDED.workflow_type,
    status = EXCLUDED.status,
    close_time = EXCLUDED.close_time,
    task_queue = EXCLUDED.task_queue,
    parent_workflow_id = EXCLUDED.parent_workflow_id,
    last_event_id = EXCLUDED.last_event_id
WHERE workflow_visibility.last_event_id < EXCLUDED.last_event_id
```

`last_event_id` moves only forward, so a redelivered or older task does not change `status` or `close_time`. `start_time` is not in the `UPDATE` clause, so it stays at the value from the insert. `entityManager.remove(task)` deletes the task in that same transaction. A failed apply rolls that transaction back and `delay` sets `not_before` to `now() + interval '1 second'`, then the pass continues. An indexer failure does not roll back history. The list API can lag `GET` by id until the drain runs. `workflow.visibility.enabled` false skips `scheduled` and `onReady`. It does not stop `VisibilityTaskWriter.enqueue`.

## Shard lease: acquire, renew, steal, release, fence

`workflow.shard.count` defaults to 16. `workflow.shard.lease-ms` defaults to 30000. `workflow.shard.renew-interval-ms` defaults to 10000 and must be shorter than the lease, or `ShardOwnership` refuses to start. `workflow.shard.prefer` defaults to every shard when blank (`parsePrefer`). A non-blank value is a comma-separated list of ids and inclusive ranges such as `0-7,8`.

The row is `shard_lease`: `shard_id`, `owner_id`, `epoch`, `leased_until`. `epoch` starts at 1. It is not JPA `@Version`. `leased_until` is an engine-clock instant, truncated to microseconds. Equal to the clock is already expired (`isAfter` is false).

```mermaid
sequenceDiagram
    participant Renew as shard-lease- thread
    participant ShardOwnership
    participant Lease as shard_lease
    Renew->>ShardOwnership: leaseTick
    ShardOwnership->>Lease: renewOne when epoch matches
    Note over Lease: leased_until extended, epoch unchanged
    ShardOwnership->>Lease: tryAcquire when not live
    Note over Lease: insert epoch 1, or steal epoch plus 1
```

`start` runs one `leaseTick`, then schedules `shard-lease-` at the renew interval. Each tick renews shards in the local map, then tries to acquire every shard this process does not currently hold.

Acquire (`acquireMutate`):

- A row whose `owner_id` is someone else and whose `leased_until` is still after now is left alone. No lock is kept for a steal of a live owner. The method returns without changing the row.
- A missing row is inserted with `epoch` 1, this `owner_id`, and `leased_until` = now plus the lease, but only if the shard is preferred or `startedAt` plus one lease period has passed. A missing non-preferred row during that first period is left alone.
- A row this process already holds live, at the same epoch, is renewed in place.
- Any other row (expired owner, null owner after a graceful release, or a dead owner's deadline) is taken: `epoch` becomes `epoch + 1`, `owner_id` is this process, `leased_until` is now plus the lease. That increment is the steal. A peer that still has the old epoch fails `fence`.

Renew (`renewMutate`) requires the same `owner_id` and the same `epoch`, then sets `leased_until` to now plus the lease. It does not increment `epoch`. A renew that finds the row stolen drops the local epoch. A renew that throws also drops it. A failed `leaseTick` clears the whole local map. The rows stay until they expire or another process steals them. `crash` clears the local map and does not update `shard_lease`, so the rows remain until `leased_until`. A later `shutdown` does not release them again.

Release is `shutdown`. For each locally held shard, `releaseOne` locks the row and, if `owner_id` and `epoch` still match, sets `owner_id` null, increments `epoch`, and sets `leased_until` to now truncated to microseconds. The shard can be taken immediately because a null owner is not a live lease. A release that loses the race logs `reason=not_owner` and still drops the local epoch.

`fence` runs inside the append transaction, before the instance is dirtied. It requires a local lease that is still after now, then locks the row with `PESSIMISTIC_WRITE` and requires the same `owner_id`, the same `epoch`, and `leased_until` still after now. A mismatch drops the local epoch and throws `ShardNotOwnedException`, which rolls the transaction back. The lock is held until commit, so a steal cannot land in the middle of an append.

Child runs and continue-as-new runs store the parent's `shard_id`. `fence` uses that column, not `shardOf` of the new id. One fence covers the parent and the child because they share the shard.

## A request that reaches a non-owner

```mermaid
sequenceDiagram
    participant Client
    participant WorkflowController
    participant WorkflowExecutor
    participant ShardOwnership
    Client->>WorkflowController: signal, cancel, or terminate
    WorkflowController->>WorkflowExecutor: signal, cancel, or terminate
    WorkflowExecutor->>ShardOwnership: fence stored shard
    alt this process holds the shard
        WorkflowExecutor->>WorkflowExecutor: append, or 409 if closed
    else not the owner
        ShardOwnership-->>WorkflowController: ShardNotOwnedException
        Note over WorkflowController: 503, nothing appended
    end
```

Reads do not care who holds the lease. `GET /api/v1/workflows/{id}` and `GET /api/v1/workflows` run on any process that can read PostgreSQL. A query does not take a lease either. It publishes a `QueryTask` and waits.

Writes do.

| Call | Unknown id | This process does not hold the shard | Owner, but closed |
| --- | --- | --- | --- |
| `POST /api/v1/workflows` with a new key | n/a | 503. No row is inserted. | n/a |
| `POST /api/v1/workflows` with an existing key | n/a | 200 and the existing snapshot. No fence. | 200 and the current snapshot |
| Signal, cancel, terminate | 404 before the fence | 503. Nothing appended. The shard is not acquired. | 409 |
| Activity result, workflow-task completion, timer fire, heartbeat | The record is acknowledged | Acknowledged. No append, and a heartbeat gets no reply. | Result or completion appends nothing. Heartbeat replies `cancelRequested` when the run is closed. |

Kafka makes this look like every server received the record, because each server has its own consumer group. The group is not ownership. `fence` is ownership. A completion that arrives on the wrong server is a no-op, and the owner's copy of the same record performs the append. If the owner's copy was lost, the recovery scanner on the owner republishes the task. The worker answers again. The token check makes the second apply safe if the first one already committed.

A client that is routed to a non-owner for a new admit receives 503 and can retry against an owner. The API does not return the owner id. Compose in this repo runs one engine, which prefers every shard, so the single process is the owner once `leaseTick` has inserted the rows.
