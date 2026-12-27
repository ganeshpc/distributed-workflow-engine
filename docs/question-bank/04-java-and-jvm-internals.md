# 4. Java and JVM internals

Java 21 as this repository actually uses it: records and pattern matching, the workflow-sdk thread pool, the memory model around leases and replay, the exception hierarchy, determinism, Lombok, and the container JVM. Virtual threads are not used. Sealed types appear in one matcher result. Claims below are from the sources at HEAD.

## Language level

### 4.1 Where do records replace Lombok, and where are they refused?

*Difficulty: easy* · *Type: concept*

**Answer.** Immutable values are records: HTTP `ErrorResponse`, `WorkflowRuntime.Decision` and `QueryAnswer`, `CommandMatcher.Accepted` and `Rejected`, and the private `VisibilityTaskWriter.PendingTask`. `engine-api` has no Lombok and no dependencies. It is not records only: it also has enums, the `Activity` interface, and classes such as `TaskQueueNames` and `ActivityHeartbeats`. JPA entities stay mutable classes (`WorkflowInstanceEntity`, `WorkflowEventEntity`, `ShardLeaseEntity`) because Hibernate needs a no-arg constructor and setters. Lombok does not replace records, and records do not replace entities.

### 4.2 Where does pattern matching show up on a hot path?

*Difficulty: easy* · *Type: implementation*

**Answer.** `WorkflowInvocation.handle` matches with `instanceof` patterns (`ContinueAsNew continued`, `UnsupportedWorkflowVersion unsupported`, `CanceledFailure`, `WorkflowFailure`, `ActivityFailure`, `ChildWorkflowFailure`). `VisibilityTaskWriter.toInstant` switches on `null`, `Instant`, `OffsetDateTime`, `ZonedDateTime`, and `Timestamp`. `WorkflowHistory.databaseNow` switches on those four types and then `default`. It has no `case null`. Those are standard Java 21 patterns, not preview features. The compiler release is `maven.compiler.release` 21.

### 4.3 Where are text blocks used, and what are they not?

*Difficulty: easy* · *Type: concept*

**Answer.** `VisibilityIndexer` keeps its upsert and the native selects in text blocks. `OpenApiConfig` puts the API description in a text block. They are still ordinary `String`s. The SQL text blocks bind named parameters (`:workflowId`, `:shards`, `:id`) through `setParameter`, not positional `?` placeholders. Test sources use text blocks for JSON fixtures. Nothing here turns a text block into a query builder.

### 4.4 Is anything sealed?

*Difficulty: medium* · *Type: implementation*

**Answer.** `CommandMatcher.Outcome` is `public sealed interface Outcome permits Accepted, Rejected`. Both permits are records in the same file. A caller can switch on the result of `match` and the compiler knows those two shapes. Workflow exceptions are not sealed. `WorkflowStatus` is an ordinary enum. There is no sealed hierarchy of workflow definitions.

**Follow-up.** `Accepted` carries `newCommands`, the extension past recorded history. `Rejected` carries `cause` (`NON_DETERMINISTIC` or `BAD_COMMAND`) and `detail`. A rejection appends `WORKFLOW_TASK_FAILED` and a retry, and nothing for the commands. `UNSUPPORTED_VERSION` is a separate worker-failure path, not a third `Outcome` permit.

### 4.5 Are virtual threads used? Why is the replay pool still platform threads?

*Difficulty: medium* · *Type: trade-off*

**Answer.** No `Thread.ofVirtual`, no `Executors.newVirtualThreadPerTaskExecutor`, and neither YAML sets `spring.threads.virtual.enabled`. `ReplayDriver` documents “platform threads” and builds them with `new Thread`. `ThreadPoolTaskExecutor` and Tomcat are the Boot 4.1 defaults, also platform threads. A virtual thread would not make workflow code deterministic, and this design does not park a workflow across Kafka deliveries. `decide` borrows one thread, drives it to completion or to a stop, and returns it to the pool before the call returns. The bound of 8 is the concurrency limit. Virtual threads would remove that bound without removing the single-threaded replay rule.

**Follow-up.** Parking is `Object.wait` on `ReplaySession.lock`, which blocks whatever thread is inside it. That is acceptable because the wait lasts one task, on a caller that is already a Kafka listener or a test, plus one pooled workflow thread. It is not a long-lived sticky thread.

### 4.6 What Java 21 features are explicitly out of bounds?

*Difficulty: easy* · *Type: concept*

**Answer.** The style guide allows records, text blocks, and pattern matching for `instanceof`, and forbids preview features. The POM sets `<maven.compiler.release>21</maven.compiler.release>` and does not pass `--enable-preview`. `engine-api` stays on the JDK: no Lombok, Spring, JPA, Jackson, or Kafka. The other modules may use those libraries. They still may not use preview syntax.

## The workflow thread

### 4.7 How big is the SDK pool, and who creates the threads?

*Difficulty: medium* · *Type: implementation*

**Answer.** `ReplayDriver.MAX_WORKFLOW_THREADS` is 8. `WorkflowRuntime.MAX_WORKFLOW_THREADS` is that same constant. A static `Executors.newFixedThreadPool(8, …)` names each thread `workflow-sdk-` plus `CREATED.incrementAndGet()` and sets `setDaemon(true)`. The factory uses `new Thread`, so these are platform threads, and `CREATED` never exceeds 8 because the pool does not grow. `BUSY` counts threads currently inside a workflow function. The pool is process-wide and is not a Spring bean. `NonDaemonThreadGuard` allows `workflow-sdk-` threads to outlive a test class because they are daemon.

**Follow-up.** `decide` throws `IllegalStateException` if the caller’s name already starts with `workflow-sdk-`. Replay must not nest on a workflow thread. An interface class fails earlier with `IllegalArgumentException`. The implementation needs a no-arg constructor. `WorkflowInvocation` calls `getDeclaredConstructor()` and `setAccessible(true)`.

### 4.8 Who waits, and who runs the workflow function?

*Difficulty: medium* · *Type: internals*

**Answer.** The Kafka listener (or a test) calls `WorkflowRuntime.decide`. That submits `WorkflowInvocation.run` to the pool and then `drive`s the `ReplaySession` on the caller thread. The workflow thread appends a command and waits. The caller thread looks at `HistoryView` and either resumes the park with the recorded result or stops the thread. There is no cache of parked workflows. Every task starts the function from the first event of the history it was given. The worker’s `StickyHistoryCache` has already concatenated the cached prefix and the new events before `decide`.

### 4.9 How does the park and resume handshake work?

*Difficulty: hard* · *Type: internals*

**Answer.** Both threads share `ReplaySession.lock`. `awaitActivity` sets `parkKind` to `ACTIVITY`, `notifyAll`, and `wait`s while state stays `PARKED`. `parkReturning` does that for `TIMER`, `CHILD`, and `AWAIT`. `ReplayDriver.drive`, holding the same lock, `wait`s until `parked()` or `finished()`. On a matching activity or child, `resume` stores the outcome, sets state `RUNNING`, and `notifyAll`. `resumeTimer` does the same without an outcome. `awaitActivity` then clears `resume` and sets state `RUNNING`. It does not clear `parkKind`. `parkReturning` does set `parkKind` back to null. `AWAIT` is not resumed from a command. `drive` calls `destroy` so the task can finish and a later signal is a new task. `PARKS` counts parks in this JVM so tests can see that a call blocked.

**Follow-up.** A version marker does not park. `versionOf` appends `RECORD_MARKER` and returns, or returns `Workflow.DEFAULT_VERSION` (`-1`) with no command when the next recorded command is not that marker. The thread stays on the workflow function the whole time.

### 4.10 What is `DestroyWorkflowThreadError`, and why is it an `Error`?

*Difficulty: hard* · *Type: internals*

**Answer.** When the next command is not in history, or it disagrees with the recorded event, the caller calls `destroy`. The parked `wait` wakes, sees `DESTROY`, and throws `DestroyWorkflowThreadError`. The constructor is `super(null, null, false, false)`: no message, no cause, suppression disabled, and `writableStackTrace` false, so this control-flow signal does not fill a stack. It extends `Error` so a workflow `catch (Exception)` — the normal handler for `ActivityFailure` — does not swallow it. `WorkflowInvocation` catches it, keeps the commands already issued, and does not append a completion. The execution is not closed. Workflow code must not catch `Throwable` or `Error`. A swallowed stop is ignored.

**Follow-up.** An `InterruptedException` from `lock.wait` restores the interrupt flag and throws `DestroyWorkflowThreadError`. `drive` records `finishFailure("interrupted", ex)` and rethrows `InterruptedException`. `decide` and `query` restore the flag, call `finishFailure` again, and throw `IllegalStateException("interrupted during workflow replay")`.

### 4.11 What stops a workflow that never parks?

*Difficulty: hard* · *Type: scenario*

**Answer.** `drive` waits on `session.lock` with a deadline of `REPLAY_DEADLINE_MS` (60_000). The deadline is `System.nanoTime()` on the caller thread only. The workflow thread does not read a clock. `millisLeft` returns at least 1 while time remains, so `Object.wait(long)` cannot be handed 0 and wait forever, and returns 0 once the deadline has passed, which records `replay deadline exceeded`. `join` then does `future.get(5, TimeUnit.SECONDS)`. On timeout it `cancel(true)` and logs `workflow thread did not stop after replay`. The class comment marks the hole: a function that spins and ignores interrupt keeps one of the 8 threads until it returns. The pool size is the bound. The failure is a worker failure: no commands, execution not closed.

### 4.12 What does the caller do with `InterruptedException` while it is blocked in `decide`?

*Difficulty: medium* · *Type: implementation*

**Answer.** `ReplayDriver.decide` and `query` catch `InterruptedException` from `drive`, call `Thread.currentThread().interrupt()`, tell the session `finishFailure("interrupted", ex)`, and throw `IllegalStateException`. `join` does the same restore and `future.cancel(true)` if it is interrupted while waiting for the workflow thread to leave. Swallowing the interrupt without restoring the flag would hide cancellation from the Kafka listener thread. `QueryDispatcher.ask` is the HTTP-side twin: it restores the flag and throws `QueryUnavailableException`, which `RestExceptionHandler` maps to 503, not to the 504 used for `TimeoutException`.

## Caches, maps, and futures

### 4.13 What does `StickyHistoryCache` store, and what does it refuse to store?

*Difficulty: medium* · *Type: implementation*

**Answer.** It stores `List<HistoryEvent>` keyed by run id. The default capacity is `workflow.worker.sticky-cache-size` (1000), and any capacity below 1 is treated as 1. It does not store a parked workflow thread, a `ReplaySession`, or another run’s history. `put` stores `List.copyOf(fullHistory)` after a decision. `extend` appends new events only when a cached list exists and the first new `eventId` is the cached last id plus one (an empty new list is contiguous). Otherwise it `remove`s the entry and returns `Optional.empty()`, and the listener tells the engine to republish the same attempt on the normal queue with full history. A child or a continue-as-new run has a new id, so `extend` cannot return the parent’s prefix.

### 4.14 How is the LRU implemented, and why is it not `ConcurrentHashMap`?

*Difficulty: hard* · *Type: trade-off*

**Answer.** The map is `new LinkedHashMap<>(16, 0.75f, true)`. The `true` is access order, so `get` and `put` move the entry to the newest end. `removeEldestEntry` returns `size() > capacity`, which `LinkedHashMap` calls after an insert, so the eldest run is dropped and `size()` stays at the cap. One `ReentrantLock` (unfair, the default) wraps every method. `ConcurrentHashMap` does not maintain access order, so an LRU on top of it would be a second structure and a second race. The lock is process-wide for this cache: a slow `extend` blocks `put` for every run. That is acceptable at one worker’s sticky set, and it is not sharded.

**Follow-up.** A miss or an eviction is repaired by the engine, not by the cache. The sticky schedule-to-start timeout is `workflow.matching.sticky-schedule-to-start-ms` (default 5000) on the engine clock. That redirect appends nothing.

### 4.15 What does a sticky hit allocate, and what can the GC collect?

*Difficulty: hard* · *Type: internals*

**Answer.** `extend` allocates a new `ArrayList` of `cached.size() + newEvents.size()`, copies both, then `List.copyOf`, which is an unmodifiable copy. The previous list becomes garbage as soon as no replay still holds it. Entries are not mutated in place, so a reader that already received an `Optional` of the old list is not racing the next `put`. The bound is the memory limit the class documents: each entry is the full history of one hot run, and the eldest is dropped when the cap is passed. A dropped run misses its next sticky task and falls back to the normal queue. The cache does not intern payloads. A long history makes each of those copies expensive, which is one reason continue-as-new starts a new run id with an empty history instead of growing one list forever.

**Follow-up.** `get` in an access-order `LinkedHashMap` is structural from the iterator’s point of view. That is why every call holds `lock` even for `size()`. Iterating an access-order map without the lock is not safe.

### 4.16 Where is `ConcurrentHashMap` the right structure?

*Difficulty: medium* · *Type: implementation*

**Answer.** `QueryDispatcher.pending` is a `ConcurrentHashMap<UUID, CompletableFuture<QueryCompletion>>`. The HTTP thread `put`s before publish. The Kafka thread `remove`s and `complete`s. `WorkflowDispatcher.inflight` is `ConcurrentHashMap.newKeySet()`: `add` returns false when that id is already dispatching, so two submits do not queue two `run`s. `WorkflowExecutor.publishedWorkflowTasks` and `activityRepublishedAt` are `ConcurrentHashMap`s updated on the `workflow-` threads and read on the scheduler. Those maps are empty after a restart, which is why the first recovery pass republishes. They are not the source of truth. History is.

**Follow-up.** `ConcurrentHashMap`’s `put` happens-before a later `get` of that key. That is the visibility between the HTTP `put` of the future and the listener’s `remove`. It is not a transaction. A restart drops the map and the waiter sees a failure. Nothing was appended.

### 4.17 `future.get` timed out and a reply arrived in the same millisecond. Which wins?

*Difficulty: hard* · *Type: scenario*

**Answer.** `ask` uses `future.get(timeoutMs, TimeUnit.MILLISECONDS)`, not `orTimeout`. On `TimeoutException` it `pending.remove(requestId, future)`, which deletes the entry only if it is still that instance, then throws `QueryTimeoutException` (HTTP 504). `complete` does a plain `remove` and, if it gets the future, `complete`s it. If `complete` wins the remove first, `get` returns the result and the HTTP call succeeds. If `get` times out first, a later `complete` sees a null future and drops the reply. If `complete` runs after the timeout is thrown but before `remove`, it completes a future the HTTP thread has already abandoned, and the conditional `remove` then does not delete a newer entry. A duplicate or late reply is ignored. The payload is not logged.

### 4.18 `HistoryView` uses `HashMap` and `HashSet`. Why is that not a determinism bug?

*Difficulty: hard* · *Type: deep-dive*

**Answer.** `HistoryView.of` walks the history list in order and builds an `ArrayList` of command events in that order. The `HashMap`s (`outcomes` by activity name, `children` by child id) and the `HashSet` of fired timer ids are lookup tables. Replay reads them by key (`outcome(name)`, `childOutcome(id)`, `timerFired(eventId)`). It does not iterate them to decide the next command. Command order is the list order, which follows `eventId`. `ReplaySession.versions` is also a `HashMap`, guarded by `session.lock`, and a second `getVersion` for a change id returns the stored integer instead of appending another marker. `WorkflowMethods` uses `LinkedHashMap` where insertion order is the order handlers were found. A `HashMap` iterated to emit commands would be non-deterministic. This code does not do that.

## Exceptions and determinism

### 4.19 Why does `ContinueAsNew` extend `Error`?

*Difficulty: medium* · *Type: trade-off*

**Answer.** `Workflow.continueAsNew` throws `ContinueAsNew`. It extends `Error`, not `RuntimeException`, so a workflow that catches `Exception` to handle `ActivityFailure` or `ChildWorkflowFailure` does not swallow the signal. `WorkflowInvocation.handle` sees `ContinueAsNew` and appends `CONTINUE_AS_NEW` with `inputJson()`. It does not also append `COMPLETE_WORKFLOW`. Catching `Throwable` or `Error` hides the signal and the run does not continue. The input must be JSON text. The engine rejects anything else as a bad command. The new run’s history starts empty. Pending timers are not copied.

### 4.20 Which failures close the run, and which only fail the workflow task?

*Difficulty: medium* · *Type: implementation*

**Answer.** `ActivityFailure`, `ChildWorkflowFailure`, `WorkflowFailure`, and `CanceledFailure` extend `RuntimeException`. Uncaught, `WorkflowInvocation` turns the first three into `FAIL_WORKFLOW` and `CanceledFailure` into `CANCEL_WORKFLOW`. A normal return while cancellation is still visible also appends `CANCEL_WORKFLOW`. `ContinueAsNew` and `UnsupportedWorkflowVersion` extend `Error`. The former closes the run as continue-as-new. The latter calls `finishFailure` with the message, clears the idea of a successful command list, and does not close the execution. The engine records `UNSUPPORTED_VERSION` and schedules a retry. `DestroyWorkflowThreadError` keeps the commands already produced and closes nothing. Any other throwable is a worker failure (`WORKER_FAILURE` on the engine): empty command list, execution left open.

**Follow-up.** `NonDeterministicWorkflowException` also extends `RuntimeException`. `WorkflowReplayer` throws it when a recorded history does not match the commands. That is a test and tooling failure, not a type the workflow function is supposed to catch.

### 4.21 A workflow writes `catch (Throwable)` around `Workflow.sleep`. What breaks?

*Difficulty: hard* · *Type: scenario*

**Answer.** `Throwable` catches `CanceledFailure` (a `RuntimeException`, so this is wider than needed), `ContinueAsNew`, `UnsupportedWorkflowVersion`, and `DestroyWorkflowThreadError`. Swallowing `DestroyWorkflowThreadError` lets the function keep running after replay has decided the next command is not in history. The SDK does not append a completion after a swallowed stop, so the commands and the code diverge. Swallowing `ContinueAsNew` skips `CONTINUE_AS_NEW`. Swallowing `UnsupportedWorkflowVersion` turns a task failure into whatever the `catch` does next, which will not match history on the next replay. The intended shape is `catch (ActivityFailure)` or `catch (ChildWorkflowFailure)` for business compensation, and `catch (CanceledFailure)` only inside code that then compensates and rethrows, with cleanup that must schedule work inside `Workflow.runDetached`.

### 4.22 Which clocks and random calls are deterministic, and which are not?

*Difficulty: medium* · *Type: concept*

**Answer.** `Workflow`’s Javadoc forbids `System.currentTimeMillis`, `Instant.now`, `Random`, `UUID.randomUUID`, and any external call on the workflow thread. `Workflow.sleep` records a duration. The engine `Clock` computes `fire_at` when it appends `TIMER_STARTED`. `ReplayDriver` may call `System.nanoTime()` on the caller thread to enforce the 60 second deadline. The workflow thread does not. `UUID.randomUUID` in `ShardOwnership.workflowIdOnHeldShard` and in `StartWorkflowService` (step ids) runs on the request thread, before replay. `VisibilityTaskWriter` mints its task id with `UUID.randomUUID` inside the append transaction, not inside the workflow function. A child id is an argument to `Workflow.executeChild`. On replay, a null argument is replaced from the recorded `CHILD_WORKFLOW_STARTED` `relatedWorkflowId`. The SDK does not generate one.

### 4.23 Why is `UUID.hashCode` plus `Math.floorMod` the shard function?

*Difficulty: hard* · *Type: internals*

**Answer.** `ShardOwnership.shardOf` returns `Math.floorMod(workflowId.hashCode(), shardCount)`. `UUID.hashCode` is specified by Java and is stable across JVMs: on this JDK it is `Long.hashCode(mostSigBits ^ leastSigBits)`, which folds the high 32 bits in, not a bare cast of the xor. Java’s `%` truncates toward zero, so a negative hash would be a negative shard. `floorMod` maps every `int` into `0` inclusive through `shardCount` exclusive. The count defaults to 16 and must be 1..4096. Admission stores that integer on `workflow_instance.shard_id` and does not recompute it later. A child or a continue-as-new run copies the parent’s stored shard and may disagree with `shardOf` of its own id, so one fence covers both rows.

**Follow-up.** `workflowIdOnHeldShard` tries `shardCount * 64` random UUIDs and returns the first whose `shardOf` is in `holds`. If this process holds nothing, it throws `ShardNotOwnedException`. It does not acquire a shard. That random call is not replayed.

### 4.24 What happens if workflow code iterates a `HashMap` to choose the next activity?

*Difficulty: medium* · *Type: scenario*

**Answer.** `HashMap` iteration order is not specified and can change with the JDK, with capacity, and with the keys’ hash spread. Two replays can schedule different activities first. `CommandMatcher.match` is pure: it returns `Rejected` with cause `NON_DETERMINISTIC` and appends nothing. `WorkflowExecutor.failWorkflowTask` then appends `WORKFLOW_TASK_FAILED` and `WORKFLOW_TASK_SCHEDULED` at `attempt + 1`, and none of the commands. The execution stays open and retries the same disagreement. The fix is a stable order: the history list, a sorted key set, or no map at all. `HistoryView` is safe only because it does not iterate its maps to produce commands. `StickyHistoryCache` uses `LinkedHashMap` for LRU order, which is deterministic given the same access sequence, but that map is on the worker, not on the workflow thread, and it is not an input to the function.

## Memory model

### 4.25 `leaseTick` reads `crashed` with no lock. What is the happens-before?

*Difficulty: hard* · *Type: internals*

**Answer.** `crashed` and `renewPaused` are `volatile`. `crash()` and `shutdown()` write them. `leaseTick` on `shard-lease-` reads them before taking `monitor`, then reads them again inside the synchronized block. A `volatile` write happens-before a later `volatile` read of the same field, so the renew thread cannot keep a stale `false` cached in a register. The second read under `monitor` covers the window where `shutdown` is between the two checks, because `shutdown` holds `monitor` while it copies `owned`. The flags do not replace `shard_lease.epoch`. A renew that already passed the check still updates the row in its own transaction, and a lost epoch writes nothing.

**Follow-up.** `AdjustableClock.instant` is also `volatile`. A test thread’s `reset` or advance happens-before the next `clock.instant()` on `schedule-` or `shard-lease-`. Without `volatile`, the poller could keep seeing the old instant and never fire a timer the test had moved.

### 4.26 What does `synchronized (session.lock)` establish between the two replay threads?

*Difficulty: hard* · *Type: internals*

**Answer.** Unlock of `session.lock` happens-before the next lock of it. The workflow thread writes `commands`, `parkKind`, and `state` before `notifyAll` and before leaving the synchronized block. The caller thread, after acquiring the lock, sees those writes. The caller writes `resume` and `state` before waking the workflow thread, and the workflow thread sees them after it reacquires the lock. `wait` releases the lock atomically with the wait, which is why `parkReturning` can `wait` without missing the `notify` that happens while it is inside the same synchronized block only if the state is checked in a loop. The loop `while (state == PARKED)` is that check. An `if` plus `wait` would lose a notify that landed before `wait`.

### 4.27 Why are the activity-probe flags `volatile`?

*Difficulty: medium* · *Type: implementation*

**Answer.** `ActivityProbe` in the worker keeps `plan`, `failuresLeft`, `cancelSeen`, and the `CountDownLatch` references in `static volatile` fields. Tests in the same JVM write them from the test thread. The activity runs on the Kafka listener thread. `volatile` makes that write visible without a lock around every stub call. `FailAt.honor` is the same pattern: the test profile turns the demo backdoor on, and a production profile leaves it false. These fields are not workflow state and are not replayed. `ActivityTaskDelivery.recording` and `WorkflowTaskDelivery.recording` are `volatile` for the same test observation.

**Follow-up.** A `CountDownLatch` already has its own happens-before. The `volatile` is on the field that holds the latch, so the activity thread sees the latch the test published, not a stale null or a previous test’s latch. `NonDaemonThreadGuard` is unrelated: it polls thread names after the Spring context closes.

### 4.28 `WorkflowDispatcher.inflight` is a concurrent set. What race does `add` close?

*Difficulty: medium* · *Type: implementation*

**Answer.** `ConcurrentHashMap.newKeySet()` gives a `Set` whose `add` is atomic. `submit` returns without queueing when `add` returns false, which means this process already has a `run` in flight for that id. The `finally` on the `workflow-` thread `remove`s the id. Two request threads, or a request thread and `RecoveryScanner`, cannot both pass the check. After a crash the set is empty, so a new process submits leftovers again. The set is not durable and is not a shard fence. An idempotent HTTP 200 must not call `submit` at all.

## Lombok, equality, and time

### 4.29 What does Lombok generate on an entity, and what does it not generate?

*Difficulty: easy* · *Type: concept*

**Answer.** Entities use `@Getter`, `@Setter`, and `@NoArgsConstructor`. `@Slf4j` adds the logger. `@RequiredArgsConstructor` is used where every dependency is a `final` field and the constructor does not wrap a `TransactionTemplate`. `lombok.config` sets `lombok.addLombokGeneratedAnnotation = true`, so generated members are marked `@lombok.Generated`. There is no `@Data` and no `@EqualsAndHashCode` anywhere under `engine`, `worker`, or `workflow-sdk`. `engine-api` does not depend on Lombok. Generated getters and setters are not given handwritten Javadoc. The field or the type is documented instead.

### 4.30 Why is `@Data` forbidden on `WorkflowInstanceEntity`?

*Difficulty: medium* · *Type: trade-off*

**Answer.** `@Data` would generate `equals` and `hashCode` from every field, including `status`, `version`, `lastEventId`, and the `steps` list. Those change during an append. An entity placed in a `HashSet` or used as a `HashMap` key would move buckets when Hibernate flushed it. It would also pull in lazy state if a later mapping added any, and two persistent instances of the same id would compare unequal to a detached copy with a different version. Identity in this project is the UUID. The class Javadoc says so. `shard_lease` identity is `shardId`. The worker’s `ActivityCompletionEntity` is the same style and has no `@Version`.

**Follow-up.** `lombok.equalsAndHashCode.callSuper = call` is set so that if someone later adds `@EqualsAndHashCode` on a subclass, Lombok calls `super` instead of ignoring the superclass. It does not generate `equals` today. `config.stopBubbling = true` stops Lombok from reading a config file in a parent directory.

### 4.31 Two `WorkflowInstanceEntity` objects have the same id. Are they equal?

*Difficulty: hard* · *Type: internals*

**Answer.** No `equals` or `hashCode` is declared, so identity is reference equality. Two instances with the same `id` are not `equals`. Inside one persistence context Hibernate’s first-level cache returns the same instance for that id, so reference equality matches persistence identity for the duration of the transaction. After detach, a reload is a different object. Code that needs “same execution” compares `getId()`, as `lockForDecision` does with `parentId.compareTo(workflowId)` for lock order, and as `VisibilityTaskWriter` does with `existing.workflowId().equals(task.workflowId())` on the `PendingTask` record, whose `equals` is the record’s component equality. Do not put the entity itself in a `HashMap`.

### 4.32 `@Setter(AccessLevel.NONE)` is on `createdAt`. What does that stop?

*Difficulty: medium* · *Type: implementation*

**Answer.** Lombok still generates the getter and skips the setter. Combined with `insertable = false, updatable = false` and Hibernate `@Generated`, application code cannot assign `created_at` or `updated_at` through the entity. Postgres assigns them. `WorkflowEventEntity.createdAt` is the same. `fire_at` is not: it has a normal setter because the engine `Clock` writes it. A test that compares `createdAt` to `Instant.now()` is racing two clocks. The durable timer’s fire time is the engine clock on purpose, so a test moves `AdjustableClock` instead of sleeping.

### 4.33 How does a test replace `Clock.systemUTC()` without a profile?

*Difficulty: medium* · *Type: implementation*

**Answer.** `WorkflowExecutionConfig.clock()` is `@ConditionalOnMissingBean(Clock.class)` and returns `Clock.systemUTC()`. `WorkflowTimeoutTest.startContext` calls `generic.registerBean("clock", Clock.class, () -> clock)` before the configuration runs, so the condition sees a `Clock` and does not register the system clock. `AdjustableClock` extends `Clock`, stores `instant` in a `volatile` field, and `reset()` restores the constructor instant. `ZoneOffset.UTC` matches `Clock.systemUTC()`. `ShardOwnership`, `TimeoutPoller`, `TimerPoller`, `RecoveryScanner`, and `WorkflowExecutor` all inject that bean. Moving it does not bump `@Version` by itself. A JPA `save` of a row just to change a deadline would.

**Follow-up.** The workflow thread still must not read this clock. `Workflow.sleep` sends a duration. Seeing `fire_at` inside workflow code and branching on it would be non-deterministic across replays, because the fire time is assigned when the engine appends, not when the function runs.

### 4.34 Records are immutable. Which mutable objects cross a thread boundary anyway?

*Difficulty: medium* · *Type: concept*

**Answer.** `HistoryEvent` and the command records are immutable, and `StickyHistoryCache` stores `List.copyOf` so the cached list cannot be mutated by a later replay. `WorkflowInstanceEntity` is mutable and must not be handed to another thread. The admit path reads it on the request thread after the persistence context has closed, and does not pass the entity to `WorkflowDispatcher`. It passes the `UUID`. `ReplaySession` is mutable and confined to the caller thread and one workflow thread, both under `lock`. It is dropped when the task returns. Publishing a mutable entity to Kafka does not happen. Kafka values are the `engine-api` records, serialized by `JacksonJsonSerializer`.

## Class loading, proxies, and the container

### 4.35 What does `WorkflowExecutorPackageTest` actually inspect?

*Difficulty: hard* · *Type: internals*

**Answer.** It is not an ASM visitor. `classFiles` resolves `WorkflowExecutor.class` and `WorkflowHistory.class` through `getResource`, then lists every `.class` in those two directories. Each file is read as `ISO_8859_1` and asserted not to contain the strings `com/workflowengine/worker`, `com/workflowengine/sdk`, or `activity/stub`. It also checks that the class names `WorkflowExecutor`, `CommandMatcher`, `WorkflowHistory`, and `WorkflowProjection` are in that set, and if `src/main/java/.../WorkflowExecutor.java` exists it checks the source text for `com.workflowengine.worker`. The point is the process boundary. `runtime` and `history` must not name the worker or the SDK. Both jars are on the engine test classpath, so a bad import would still compile in tests and then break the engine jar, which must not depend on `workflow-sdk`.

**Follow-up.** `ISO_8859_1` is a byte-preserving charset for values 0–255, so the constant-pool UTF-8 bytes of an ASCII internal name round-trip into the string. A non-ASCII character in a class file would be misread, but the forbidden names are ASCII. The test does not walk subpackages. `runtime` and `history` have none.

### 4.36 Why can a string search of a class file false-positive, and why is that accepted?

*Difficulty: medium* · *Type: trade-off*

**Answer.** Any constant-pool or debug string that contains `com/workflowengine/sdk` fails the test, including a comment that survived into a `SourceFile` or a string literal. The test is a tripwire, not a linker. It does not prove that a method is unreferenced, and it does not look at the packaged jar separately from `target/classes`. The matching source assertion is only for `WorkflowExecutor.java`, and only when that path exists, so a run from a jar without sources still checks bytecode. The forbidden dependency is also a Maven fact: `engine/pom.xml` depends on `engine-api`, not on `workflow-sdk`. The worker depends on both.

### 4.37 The activity stub is a `Proxy`. Whose proxy?

*Difficulty: medium* · *Type: implementation*

**Answer.** `ActivityStub.create` calls `Proxy.newProxyInstance` with the activity interface’s class loader. That is a JDK dynamic proxy, not a Spring AOP proxy and not a Hibernate proxy. The handler ignores arguments, reads the method’s activity name, and calls `ReplaySession.addCommand` then `awaitActivity`. `Object` methods are forwarded so `toString` does not schedule an activity. Calling the stub when `ReplaySession.current()` is null throws `IllegalStateException`. A recorded failure throws `ActivityFailure`. A missing result throws `DestroyWorkflowThreadError` out of the park. The interface must be annotated `@ActivityInterface`. Spring’s class proxy (`spring.aop.proxy-target-class=true`) is a different mechanism, used for `@Transactional` beans in the engine.

### 4.38 What does the engine image configure on the JVM?

*Difficulty: medium* · *Type: implementation*

**Answer.** The runtime stage is `eclipse-temurin:21-jre-jammy`. The entrypoint is `java -jar /app/engine.jar` with no `-Xmx`, no `-XX` GC flag, and no `--enable-preview`. `EXPOSE 8080` documents the port. Compose does not publish it. Java 21 turns container support on by default (`UseContainerSupport`), so a cgroup memory limit would be visible to the ergonomics. This `docker-compose.yml` does not set a memory limit or a heap flag, so the heap is whatever the Temurin 21 ergonomics choose for the memory the process can see. The worker stage is the same JRE and the same lack of flags. There is no native image and no virtual-thread flag.

**Follow-up.** A healthcheck failure is not an `OutOfMemoryError` handler. The engine healthcheck opens a TCP connection to `127.0.0.1:8080` inside the container. Actuator exposes `health` only. Phase 11 metrics, which would be the place to watch heap and GC, are not implemented.

### 4.39 Which threads are daemon, and which ones keep a worker process alive?

*Difficulty: medium* · *Type: concept*

**Answer.** Daemon: `workflow-sdk-` (the SDK factory), `workflow-` (`setDaemon(true)` on the task executor), `schedule-`, `visibility-`, and `shard-lease-`. They do not keep the JVM alive after the non-daemon threads exit. The worker sets `spring.main.web-application-type: none`, so there is no Tomcat thread. `WorkerProcessStaysUpTest` and `NonDaemonThreadGuard` document that the Kafka listener threads are non-daemon: they are what keeps the worker up, and a context closed only by the shutdown hook after the broker is gone blocks in the client. `workflowTaskExecutor` also sets `setWaitForTasksToCompleteOnShutdown(false)`, so a closing engine does not wait for an in-flight publish. The outstanding task remains in history for `RecoveryScanner`.

### 4.40 `join` cancels the workflow future. What does `cancel(true)` interrupt?

*Difficulty: hard* · *Type: scenario*

**Answer.** `Future.cancel(true)` interrupts the pooled thread if it is running. `parkReturning` treats `InterruptedException` as `DestroyWorkflowThreadError` after restoring the interrupt flag, so a park unwinds. A workflow that is inside pure Java and never touches `wait`, `sleep`, or a blocking call does not see the interrupt until it next parks. `ReplayDriver`’s comment states that case: the thread stays borrowed until the function returns, and the pool of 8 is the only bound. `cancel` does not roll back a Postgres transaction. The workflow thread has no persistence context. Commands already collected stay on the session only if the invocation catches `DestroyWorkflowThreadError`. A function that swallows `Error` can ignore the cancel.

### 4.41 Why is the SDK pool static, and what does that mean for tests in one JVM?

*Difficulty: medium* · *Type: trade-off*

**Answer.** `POOL` is a `private static final` on `ReplayDriver`. Every `decide` and `query` in the process shares it, including engine tests that load the worker. There is no `shutdown` of the pool. Daemon threads let the JVM exit. `BUSY` and `PARKS` are static `AtomicInteger`s, so a test can observe parks, and a leaked busy count is process-wide, not scoped to a Spring context. `@DirtiesContext` does not replace this pool. That is why the guard ignores `workflow-sdk-` names. A second worker process has its own pool of 8. Threads are not shared across JVMs. Sticky history is also per process, keyed by run id, and is not this pool.

### 4.42 `HashMap` is not thread-safe. Which maps in the SDK are still plain `HashMap`s, and why is that allowed?

*Difficulty: medium* · *Type: internals*

**Answer.** `ReplaySession.versions` and `HistoryView`’s outcome maps are `HashMap`. `versions` is touched only while the thread holds `session.lock`. `HistoryView` is built once in `of` before either thread drives the session, then only read. A data race on a `HashMap` can loop forever during resize. These maps do not have that race. The maps that are shared without a single lock are `ConcurrentHashMap`: `QueryDispatcher.pending`, `WorkflowDispatcher.inflight`, and the executor’s publish bookkeeping. `StickyHistoryCache` is a `LinkedHashMap` under a `ReentrantLock`, because access order cannot be done on a concurrent map. `ShardOwnership.owned` is a plain `HashMap` guarded by `monitor`.

### 4.43 What does `floorMod` return for a negative hash, in numbers?

*Difficulty: easy* · *Type: concept*

**Answer.** `Math.floorMod(-1, 16)` is 15. The remainder operator `-1 % 16` is `-1`. `shardOf` must return a value in `0 .. shardCount-1` because `shard_id` is that integer and `shard_lease.shard_id` is the primary key the renewer loops from `0` inclusive to `shardCount` exclusive. A negative id would never be leased and could never be fenced. `UUID.hashCode` returns a signed `int`, so it is negative for many ids. Using `%` would strand those executions.

**Follow-up.** Changing `workflow.shard.count` after rows exist would send `shardOf` to a different lease than the stored `shard_id`. The code stores the value at admission and fences the stored value. It does not rehash on read. The count is fixed for the life of the database. That is a comment on `ShardOwnership`, not a migration that rewrites shards.

### 4.44 `ActivityFailure` is a `RuntimeException` with a filled stack. `DestroyWorkflowThreadError` is not. Why the split?

*Difficulty: hard* · *Type: trade-off*

**Answer.** `ActivityFailure` is a result the workflow author is supposed to catch and log or compensate. A stack trace is a normal exception. `DestroyWorkflowThreadError` is thrown on every replay that stops at the first unrecorded command, which is the steady state of a workflow that has just scheduled a new activity. Filling a stack there would allocate on every park that ends the task. The four-argument `Error` constructor with `writableStackTrace` false skips `fillInStackTrace`. It is package-private (`final class`) so workflow code cannot name it without another catch-all. `ContinueAsNew` does fill a stack (`super("continue-as-new")`) because it is rare and the message identifies the signal. `UnsupportedWorkflowVersion` fills a stack and a deterministic message that starts with `REASON` (`UNSUPPORTED_VERSION`).

### 4.45 Can the workflow thread observe `Thread.interrupt` from a timeout poller?

*Difficulty: medium* · *Type: scenario*

**Answer.** No. `TimeoutPoller` does not look up the workflow thread, and the engine does not depend on `workflow-sdk`, which `WorkflowExecutorPackageTest` locks in. The activity timeout is a row update on the owner: `ACTIVITY_TIMED_OUT` or a retry row, written from `deadline_at` on the engine clock. The worker may still be inside the stub. A late `ActivityCompletion` is discarded because the token no longer matches. The SDK’s only interrupt is `Future.cancel(true)` from `join`, or an interrupt of the caller blocked in `decide`. Neither is the durable timer. `TimerPoller` appends `TIMER_FIRED` and schedules a workflow task. The next `decide` replays the fire and `resumeTimer` returns from `Workflow.sleep`.

### 4.46 What is the memory shape of one query wait?

*Difficulty: medium* · *Type: internals*

**Answer.** `QueryDispatcher.ask` allocates one `CompletableFuture` and one map entry until `complete`, timeout, interrupt, or a failed publish. The HTTP thread blocks in `get`. It does not hold a JDBC connection: `QueryWorkflowService` reads history, publishes, and waits, and the Javadoc says the wait does not hold a database lock. The future is not completed exceptionally on timeout. The code throws after removing the entry, so a late `complete` is a no-op rather than a second result. A restart drops the map. The client sees a failure and can retry. The query appended nothing, so a retry is safe. The per-owner consumer group is what delivers the reply to this JVM’s map. Another engine’s map has no entry for that `requestId`.

### 4.47 Why does `executeChild` take the child id from the caller instead of `UUID.randomUUID`?

*Difficulty: medium* · *Type: trade-off*

**Answer.** A random id would differ on every replay, so the `START_CHILD_WORKFLOW` command would not match the recorded `CHILD_WORKFLOW_STARTED` and `CommandMatcher` would reject the task as `NON_DETERMINISTIC`. `Workflow.executeChild` uses the argument the workflow passed. When the argument is null and the next recorded command is `CHILD_WORKFLOW_STARTED` with a `relatedWorkflowId`, it reuses that id so old history still matches. The engine then admits the child on the parent’s stored shard, not on `shardOf` of the new id. The child’s task token is minted later, outside the parent’s dirty transaction, so the parent’s `@Version` rises once. That mint is Java `UUID` randomness on the engine, after the command has been matched, not inside the workflow function.

### 4.48 The class file mentions `com.workflowengine.sdk` only inside `WorkflowExecutorPackageTest`. Why is that allowed?

*Difficulty: easy* · *Type: concept*

**Answer.** The test class lives in `engine/src/test`, and the assertion walks the directories of `WorkflowExecutor` and `WorkflowHistory`, which are `target/classes` under `com/workflowengine/runtime` and `history`. The test’s own class file is under `target/test-classes` and is not in that list. A production class in those packages that mentioned the SDK would fail the assertion. The test is allowed to name `WorkflowExecutor` and `WorkflowHistory` because it loads them. It must not make production code load the SDK. The engine module’s main dependencies do not include `workflow-sdk`. The worker does.

