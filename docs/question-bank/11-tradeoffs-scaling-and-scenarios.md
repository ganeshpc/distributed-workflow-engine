# 11. Trade-offs, scaling, and scenarios

These are the open questions an interviewer asks after the walkthrough: where this design bends, what it refuses to become, and how you would extend it without breaking replay. Numbers below are the defaults in `engine/src/main/resources/application.yml` and the constants next to them. The repository does not publish a load-test result, so none of these answers invent a throughput measurement. Design-only items are the ones `docs/production.md` names. The decision log is [decisions](../final-architecture/08-decisions.md). Failure behavior is [failure and recovery](../final-architecture/07-failure-and-recovery.md).

## Scale

### 11.1 How would you scale this to 10,000 workflow starts per second?

*Difficulty: hard* · *Type: scenario*

**Answer.** Admission is an insert into one Postgres, with `uq_workflow_instance_idempotency_key` and a shard id of `floorMod(UUID.hashCode(), workflow.shard.count)`. The count defaults to 16 and `V13` says changing it for a database that already has rows is not supported. Each start is served only by a process that holds that shard (`ShardOwnership.workflowIdOnHeldShard`). Ten thousand starts per second is ten thousand commits on that primary, spread over at most 16 single-writer leases, plus a workflow task and, for ORDER, an activity, per run. Compose runs one engine. The documented next step is N engines with disjoint `workflow.shard.prefer` ranges, not a bigger laptop. Past that you need a larger shard count chosen before the first row, a Postgres that can take the append rate, and a broker that is more than replication factor 1. This repo has not measured that rate.

**Follow-up.** Every engine uses its own consumer group (`workflow-engine-${workflow.shard.owner-id}`), so every process reads every result and only the lease holder appends. That fan-in grows with N. It is simple and it is not free.

### 11.2 What are the bottlenecks you can point at in this repository?

*Difficulty: hard* · *Type: trade-off*

**Answer.** One Postgres is the source of truth. One lease holder appends for a shard. A hot parent pins children and continue-as-new runs to its `shard_id`, so hashing the child id does not spread that load. Each execution has at most one outstanding workflow task, and the worker replays from the first event on every task (`StickyHistoryCache` only skips shipping the prefix). The SDK pool is `WorkflowRuntime.MAX_WORKFLOW_THREADS` (8) per worker process. `VisibilityIndexer` polls every `workflow.visibility.interval-ms` (1000) with `batch-size` 100, so the list lags. Kafka in Compose has replication factor 1 and `acks: all`. The sticky cache defaults to 1000 run ids. None of these is a measured cap. They are the places a design review starts.

### 11.3 Where does a single execution serialize, even if you add engines?

*Difficulty: medium* · *Type: internals*

**Answer.** `ShardOwnership.fence` locks `shard_lease`, then the append locks the instance row. One outstanding workflow task means the next decision waits for this completion. Activity retries do not append until the final attempt, but they still occupy the step. Signals that arrive during a task are applied when that task completes, which schedules a follow-up. A second engine that does not hold the shard returns 503 on signal, cancel, and terminate and does not take the lock. `GET` and a query do not append, so they are the calls that scale with replicas. The decision itself does not.

### 11.4 What would you change if you started the schema again?

*Difficulty: hard* · *Type: trade-off*

**Answer.** Three scars are in the code on purpose. `workflow_runtime` still has `UPDATE` and `DELETE` on `workflow_event` because `ALTER DEFAULT PRIVILEGES` grants DML on every table the migrator creates. Append-only is `WorkflowHistory`. A marker stores its change id in `step_name` and its version in `attempt`, and `WorkflowHistory.toApi` has to special-case `MARKER_RECORDED`. `worker_runtime` can still DML `flyway_schema_history` because no worker migration revokes it. A restart would revoke history DML, give markers their own columns, and revoke the worker Flyway grant in `V1` of that database. It would not add XA, and it would not make Kafka the log.

**Follow-up.** `V8` and `V10` do not exist. Flyway's current version is 15 because version numbers are not a dense count of files. A new schema would still be expand-only once a database had real rows. `V1__init.sql` is not edited in place after that.

### 11.5 Is this production-ready?

*Difficulty: medium* · *Type: trade-off*

**Answer.** Phase 22 shipped three controls: `ApiKeyAuthFilter` with no default key, TLS at Caddy on `127.0.0.1:8443` with the engine port unpublished, and runtime roles that cannot `CREATE TABLE`. Shard fencing is implemented and tested with two Spring contexts. The same `docs/production.md` page lists what is not built: namespaces, retention, archival, Compose `replicas` above 1, CI, Kafka SASL, and Phase 11 metrics. Demo passwords and `local-demo-key` are in `docker-compose.yml`. The product goal in `AGENTS.md` is a production-ready Temporal clone. The honest status is that the orchestration core through Phase 23 is in the code, and the operational shell around it is partly a document.

### 11.6 What does "one replica in Compose" cost you in an outage?

*Difficulty: medium* · *Type: scenario*

**Answer.** Process death leaves `shard_lease` until `leased_until`. Defaults are `workflow.shard.lease-ms` 30000 and `workflow.shard.renew-interval-ms` 10000. Nothing else is running to acquire the shard, because Compose does not start a second engine. History is intact. Tasks resume when an owner exists again: `RecoveryScanner` republishes outstanding workflow tasks, and a due `activity_retry` `WAITING` row is published by that owner. Graceful shutdown would have incremented `epoch` and cleared the owner so a peer could take the shard immediately. With no peer, the lease wait and the restart are the same outage. Clients of signal, cancel, and terminate get 503 from a process that does not hold the shard. During the outage there is no such process at all.

## Adding something the schema does not have

### 11.7 How would you add namespaces?

*Difficulty: hard* · *Type: trade-off*

**Answer.** Not implemented. One deployment is one tenant, and `uq_workflow_instance_idempotency_key` is global. `docs/production.md` would add a `namespace` column on `workflow_instance`, copy it onto `workflow_event` (it is not an input to replay), and change the unique key to `(namespace, idempotency_key)`. Workflow ids stay globally unique UUIDs so `shardOf` does not change. The API takes the namespace so a key for namespace A cannot read B. Each API key binds to one namespace or an explicit list. The wrong namespace is 403 with `{"error":"Forbidden"}`, which `ApiKeyAuthFilter.writeDenial` can already write and which no controller returns today. The check belongs after the bearer match. Child workflows default to the parent's namespace. One schema, not a database per namespace. Row-level security is deferred unless a query can bypass the repository.

**Follow-up.** A key with no namespace binding would fail startup, the same way an empty `workflow.auth.api-keys` fails `ApiKeyAuthFilter`. Deleting a namespace with open runs is data loss. The sketch is refuse new admits, then delete only after retention, and retention is also not built.

### 11.8 How do you add a workflow type without editing `CommandMatcher`?

*Difficulty: medium* · *Type: implementation*

**Answer.** Add a `WorkflowDefinition` bean. `WorkflowDefinitionRegistry` indexes `type()` and fails startup on a duplicate. Unknown types are HTTP 400. Add a `WorkflowDecider` on the worker. `WorkflowTaskListener` indexes those the same way and returns `UNKNOWN_WORKFLOW_TYPE:<type>` when the map misses. The function uses `Workflow.newActivityStub`, stays free of clocks and I/O, and runs through `WorkflowRuntime.decide` on a `workflow-sdk-` thread. Give the type its own task queue names. Topics are the prefixes in `application.yml` (`workflow.tasks.`, `activity.tasks.`, `workflow.queries.`) plus the queue. The worker must list the queue in `workflow.worker.workflow-task-queues` and `activity-task-queues`. ORDER's queues are `order-workflows` and `order-activities`. The matcher stays generic. A new command kind would edit it. A new type does not.

**Follow-up.** Definition version is checked in the decider. `OrderWorkflowDecider.VERSION` is 1. A mismatch becomes `DECIDER_EXCEPTION:` and the engine records `WORKER_FAILURE` without closing the run. Ship a version bump of the function only with a `getVersion` marker, or old histories fail `NON_DETERMINISTIC`.

### 11.9 How would you add cron schedules?

*Difficulty: hard* · *Type: trade-off*

**Answer.** There is no schedule table and no cron parser. `Workflow.sleep` is a per-run timer: `TIMER_STARTED`, a `workflow_timer` row, `TimerPoller` appending `TIMER_FIRED` once. That starts nothing new. A cron feature would be an admit path that inserts a workflow on a schedule, with its own idempotency so a restarted owner does not double-start, fenced like every other append. `docs/final-architecture/08-decisions.md` lists an in-memory timer wheel, `pg_cron`, and Kafka delayed messages as alternatives that were not used for durable timers. Those are not a cron product. Reusing `TimerPoller` for "start a new ORDER every minute" would mix a deadline with admission. A separate schedule row, owned by the shard of the schedule id, is the shape that matches the lease. It is not in the migrations.

### 11.10 How would you add search attributes?

*Difficulty: medium* · *Type: trade-off*

**Answer.** `workflow_visibility` copies type, status, start time, close time, task queue, and parent workflow id. `GET /api/v1/workflows` filters `type`, `status`, `startTimeFrom` (inclusive), `startTimeTo` (exclusive), with `pageSize` 1..100 and an opaque `nextPageToken`. Custom search attributes are not stored. `docs/final-architecture/01-overview.md` says so. Adding them means more columns or a second index, written by `VisibilityIndexer` from the same `visibility_task`, still lagging history, still not the source of truth. Putting them on `workflow_event` and scanning history for the list would turn the list into a sequential scan. The point read stays `GET /api/v1/workflows/{id}` on the projection. Elasticsearch is one of the dependencies `AGENTS.md` tells you not to add.

**Follow-up.** The list omits input, output, and the idempotency key. A search attribute that copies a customer field into the index is a PII decision. INFO logs are already forbidden from carrying `input_json`.

### 11.11 What if you replaced Kafka?

*Difficulty: hard* · *Type: trade-off*

**Answer.** Kafka is the task carrier. Topics are named in `workflow.dispatch.*`: `activity.tasks.` plus queue, `activity.results`, `workflow.tasks.` plus queue, `workflow.task.results`, `workflow.queries.` plus queue, `workflow.query.results`, `activity.heartbeats`, `activity.heartbeat.results`. Producer `acks` are `all`. A lost publish is repaired by `RecoveryScanner` and by the worker's `ActivityIdempotencyStore`, because the outstanding task is in Postgres. A replacement transport has to keep that split. `AGENTS.md` forbids gRPC and forbids making the bus the source of truth. Temporal's workers long-poll matching over RPC. This repository would be choosing a different product shape, not a config change. Consumer groups that contain `workflow.shard.owner-id` are how every engine sees every result. A new transport needs an equivalent fan-out or it will drop completions on the wrong replica.

### 11.12 Can this run multi-region?

*Difficulty: hard* · *Type: trade-off*

**Answer.** `docs/production.md` calls multi-cluster replication a different project. The lease is a row in one Postgres. `leased_until` is the engine `Clock`. Two regions with two primaries do not have one fence. The document's clock rule is already "run the processes on the same time source" for two processes in one cluster. A child stores the parent's `shard_id`, so a hot region that owns the parent owns the children. There is no namespace replication configuration because there are no namespaces. The thing that does exist, and that a second region would have to preserve, is `shard_lease.epoch`: a stale writer appends nothing.

## Hot shards and long histories

### 11.13 What is a hot shard in this design?

*Difficulty: medium* · *Type: scenario*

**Answer.** `workflow.shard.count` defaults to 16. An HTTP start stores `floorMod(workflowId.hashCode(), count)` and only on a shard this process holds. A child or a continue-as-new run copies the parent's stored shard and may disagree with the hash of its own id. One parent that fans out children piles those runs on one `shard_lease` row and one append lock. `VisibilityIndexer` drains only that owner's tasks, so the list for those children lags on the same process. Disjoint `workflow.shard.prefer` ranges move cold shards to other engines. They do not split one parent's children. A transfer-task outbox that would move the child to `shardOf(childId)` was rejected so the parent event and the child insert could commit under one fence.

**Follow-up.** `ShardOwnershipTest.linkedRunsStayOnTheParentShard` is the test that the hash of the child id is not what the row stores. Stealing the parent's shard moves the children with it, because the shard id is a column, not a function of the id at read time.

### 11.14 Histories get long. What breaks, and what is the tool you already have?

*Difficulty: hard* · *Type: scenario*

**Answer.** Every workflow task replays from the first event. A sticky task ships only the suffix, and the worker still stitches the cached prefix and replays the whole list. `StickyHistoryCache` defaults to 1000 executions and evicts the eldest. A miss republishes full history on the normal queue. Command matching walks every command event. Queries ship full history on `workflow.queries.<queue>`. There is no history truncation and no retention sweeper. Continue-as-new closes the run as `CONTINUED_AS_NEW`, admits a new run id on the same shard with an empty history, copies `lineage_id`, and drops pending timers and uncopied signals. `GET /api/v1/workflows/{id}` returns that run only, with `continuedWorkflowId` and `continuedFromWorkflowId`. Five continue-as-new steps are six short histories, which `ChildWorkflowTest` locks in. The closed runs stay in `workflow_event` until somebody deletes them. Nobody does.

**Follow-up.** Replay of a long history holds one of 8 `workflow-sdk-` threads for the whole function. A cache of 1000 hot runs does not help the run whose history is the large one. Continue-as-new is the bound. It is a workflow-author decision. ORDER does not call it.

### 11.15 The sticky cache is an LRU of 1000. What is the failure mode when it is wrong?

*Difficulty: medium* · *Type: scenario*

**Answer.** Too small, and every extra run is a cache miss: full history on `workflow.tasks.order-workflows`, more replay, more broker bytes, and still zero extra events. Too large, and the worker holds every `HistoryEvent` of that many runs in heap. The map does not hold threads. `removeEldestEntry` drops the least recently used run id. A gap in `extend` also drops the entry. The schedule-to-start timeout (`workflow.matching.sticky-schedule-to-start-ms`, default 5000) redirects even on a hit if the worker does not pick up the sticky task. That timeout is an engine clock, handled by `TimeoutPoller` for owned shards. It appends nothing.

### 11.16 Why does every engine read every result? What would you change?

*Difficulty: hard* · *Type: trade-off*

**Answer.** The group id contains `workflow.shard.owner-id`, so N engines are N groups, and each group is a full consumer of `activity.results`, `workflow.task.results`, heartbeats, and query results. A process that does not hold the shard acknowledges without appending. That is how a completion survives a lease move: the new owner is also reading the topic. Partitioning the topic by shard and subscribing each engine only to its partitions would cut the fan-in and would drop a record when the lease moves and the old owner's assignment goes away before the new owner seeks. The recovery scanner is the backstop, not the partition assignment. The current choice spends bandwidth to keep the fence as the only correctness check. At 10,000 completions a second that bill matters. The code does not switch on a flag to the partitioned design.

## Known caveats

### 11.17 The comments say history is append-only. What is the caveat you should say out loud?

*Difficulty: medium* · *Type: internals*

**Answer.** `WorkflowHistory` never updates or deletes `workflow_event`. `engine-privileges.sql` grants `workflow_runtime` `UPDATE` and `DELETE` on future tables, and `workflow_event` is one of them. `V14` revokes that role only on `flyway_schema_history`. A leaked runtime password can rewrite the source of truth. It cannot `CREATE TABLE`. `RuntimeRolePrivilegeTest` proves the DDL denial and the DML grant on the operational tables. It does not install a trigger that rejects history updates. Interviews should not describe a database constraint that is not in the migrations.

### 11.18 Explain the version-marker storage caveat without calling it a dedicated column.

*Difficulty: hard* · *Type: internals*

**Answer.** `MARKER_RECORDED` does not get its own change-id column. `WorkflowHistory.prepare` stores the change id in `step_name` (from `event.activityName()` when there is no step) and the version in `attempt`. `toApi` copies `step_name` into the history event's activity-name field only for activities and markers, and copies `attempt` through. `CommandMatcher` requires `recordMarker().changeId()` to equal that name and `version()` to equal `attempt`. The same `attempt` column is the workflow-task attempt on `WORKFLOW_TASK_*` events and the activity attempt on `ACTIVITY_*` events. A query that "sums attempts" across event types is meaningless. `OrderChange.CHANGE_ID` is `order-notify-before-ship`.

**Follow-up.** The deployed `OrderWorkflowImpl` does not call `getVersion`. Terminal versions stay 11, 3, and 11. A marker recorded by `VersionedOrderWorkflow` is in the same workflow-task transaction as the commands around it, so it does not add a `@Version` increment.

### 11.19 `@Version` is 11 on the happy path. What would make a correct saga land on 12?

*Difficulty: hard* · *Type: scenario*

**Answer.** `@Version` rises once per append transaction, because `last_event_id` changes. The happy path is 11 because of how many of those transactions ORDER takes, including the first workflow task that both moves `PENDING` to `RUNNING` and schedules `CREATE_ORDER`. A second bump inside one of those transactions would land on 12. The visibility insert was the trap: it is deferred to `VisibilityTaskWriter.beforeCommit` with a client-generated id so it does not add one. Minting the child task token inside the parent's dirty transaction was the other trap. The token is minted when the child task is first routed, and the child stays at version 0. A separate instance-only `RUNNING` transaction is forbidden for the same reason. Tests assert 11, 3, and 11 so a well-meaning extra commit fails review.

### 11.20 A non-owner returns 503 and you retry on another host. What must the client not assume?

*Difficulty: medium* · *Type: scenario*

**Answer.** 503 on signal, cancel, terminate, or a fresh POST means this process does not hold the shard, or it holds none. Nothing was appended, and the shard was not acquired. Retrying another replica can succeed. Retrying the same replica before a lease move will 503 again. An idempotent POST of an existing key is 200 on any replica and must not be treated as a second start. A 409 means the owner saw a closed run, including `CONTINUED_AS_NEW`. A 404 is an unknown id. A 401 never reached admission. The edge Caddyfile has one upstream, so this retry is a client or a future proxy behavior. It is not configured today.

**Follow-up.** Query is the exception. It takes no lease. 504 means no worker answered within `workflow.query.timeout-ms` (default 3000). 503 means the query could not be published. Retrying a query cannot double-append, because a query appends nothing.

## "Why not" the usual alternatives

### 11.21 Why not run Temporal?

*Difficulty: medium* · *Type: trade-off*

**Answer.** The repository is a Temporal-shaped engine: event history, deterministic replay, task queues, timers, signals, queries, version markers, child workflows, continue-as-new, a visibility index, shard fencing, and a Java SDK. It is one engine process plus one worker, Postgres, and Kafka. Temporal splits frontend, history, and matching, uses `rangeId` as the fence, and typically long-polls over RPC with mTLS. This project keeps Kafka as the Phase 5 carrier and keeps the fence in `shard_lease.epoch`. Choosing Temporal would replace this code. The interview answer is which invariants you would keep (history as truth, replay, a fence) and which operational pieces you still do not have (namespaces, retention, SASL, metrics, CI).

### 11.22 Why not Raft?

*Difficulty: hard* · *Type: trade-off*

**Answer.** The single-writer rule is a row lock and an epoch in Postgres, not a replicated log of history. Postgres is already the source of truth, with its own durability. A Raft group per shard would be a second consensus system in front of a database that also serializes writes. Lease expiry is the failure detector (`leased_until` on the engine clock), and a stale epoch cannot append even if the clock is wrong. That is a smaller mechanism than membership and log replication. `docs/production.md` says static `prefer` ranges are not a membership ring, and a ring is more moving parts than this system has. Raft would become attractive if the history log itself had to survive the loss of the primary without a database replica. That is not the current failure model. The current model is "Postgres is up, engines come and go."

### 11.23 Why not XA, a general outbox, or one `@Transactional` around the saga?

*Difficulty: medium* · *Type: trade-off*

**Answer.** The engine database and the worker database commit separately. `Activity.execute` runs with no engine transaction. The worker commits `activity_completion`, then produces to Kafka. The engine appends in its own transaction. A crash in between is redelivery plus `ActivityIdempotencyStore`, keyed by `(workflowId, stepName, attempt)`. `visibility_task` is the one outbox, and it is for the list index, inserted in `beforeCommit` of the same Postgres transaction. It is not an outbox for Kafka. `StartWorkflowService.start` and `WorkflowExecutor.run` are not `@Transactional`. One transaction around every activity would hold the instance lock while stubs run, and a rollback would erase work the 201 already returned. Parent and child still share one local transaction, which is why the child inherits `shard_id`.

### 11.24 Why not Redis, Elasticsearch, gRPC, or five services?

*Difficulty: easy* · *Type: trade-off*

**Answer.** `AGENTS.md` forbids them. Redis would be a second place for leases or caches that Postgres and `StickyHistoryCache` already cover, and a cache of workflow state would compete with history. Elasticsearch would make the list look like a product search engine. The list is `workflow_visibility`, allowed to lag. gRPC would be a second API next to `/api/v1` and a second worker protocol next to Kafka. A fifth service would split the engine before the lease, the auth filter, and the metrics exist. Spring Statemachine is the same kind of refusal: the statuses are columns, and `RecoveryScanner` rebuilds work from history.

**Follow-up.** Micrometer dashboards are in the same "do not add" list until Phase 11. Actuator exposure is `health` only. The POM does not declare a Prometheus registry.

### 11.25 Why is the idempotency key required, and why is there no get-by-key?

*Difficulty: easy* · *Type: trade-off*

**Answer.** `idempotencyKey` is 1..128 characters. Missing, blank, or too long is 400. The unique index makes concurrent POSTs one insert. The loser returns 200 and must not submit the executor. Optional keys were rejected. Phase 20 added a list and still has no lookup by key. Clients that forget the workflow id poll the list by type and status, which omits the key, the input, and the output, and which can lag. The point read is `GET /api/v1/workflows/{id}`. A get-by-key endpoint would be a new contract. `AGENTS.md` says not to add one.

### 11.26 Why doesn't the engine chain step outputs?

*Difficulty: easy* · *Type: trade-off*

**Answer.** `ActivityContext.stepInputJson` is always null. Every activity receives `workflowInputJson` re-serialized from the instance input, the same JSON value each time. The workflow function is what passes data from one activity result to the next, in memory, during replay. Persisting that chain in the projection would let a non-deterministic function hide inside the engine, and it would make JSONB whitespace part of the match. `CommandMatcher` already refuses to compare input JSON. On `COMPLETED`, instance `output_json` is the `WORKFLOW_COMPLETED` payload. On `FAILED` and in flight it is null.

## Failure scenarios

### 11.27 Postgres is down. What does the client see, and what is on disk?

*Difficulty: medium* · *Type: scenario*

**Answer.** The request thread maps `DataAccessResourceFailureException`, `CannotGetJdbcConnectionException`, and `CannotCreateTransactionException` through `RestExceptionHandler.unavailable` to 503 with body `Service Unavailable`. The WARN line is `database unreachable on request thread` plus the exception. The HTTP body does not include SQL text. Nothing new is committed. Kafka may still be up. Workers may still be executing an activity they already received. The completion sits on the broker or in the worker's `activity_completion` row until the engine can append. Executor threads that fail mid-append roll back that transaction. They log ERROR with `workflowId` and do not mark the step `FAILED`. The next GET, once Postgres is back, shows the last commit. There is no `?wait=` that could hide this.

### 11.28 The broker is down. The engine is up. Where is the workflow?

*Difficulty: medium* · *Type: scenario*

**Answer.** The append that scheduled the task has committed. `WorkflowExecutor.afterCommit` logs ERROR `reason=activity_publish` or `reason=workflow_task_publish` and leaves the task outstanding. `RecoveryScanner` submits that execution to `WorkflowDispatcher` on `workflow.recovery.interval-ms` (default 2000) when `ownsOrPrefers` is true. `WorkflowExecutor.run` fences, publishes, and appends nothing. A process that lost the epoch publishes nothing. Activity republish inside that run is spaced by `workflow.dispatch.republish-after-ms` (default 30000) in this process's memory, so a restart republishes at once and a live process does not stampede. History does not gain a failure event because the broker was down. A query publish failure is HTTP 503 and is not recovered by the scanner. Queries are not durable. Signals already appended stay in history even when the follow-up task is not published yet.

**Follow-up.** `acks: all` with replication factor 1 in Compose means the broker ack is one node. Losing that disk loses an in-flight record. The scanner republishes from Postgres when a broker exists again. `WorkflowExecutor.onWorkflowTaskCompleted` documents that a database failure during apply propagates so the Kafka record is redelivered.

### 11.29 A signal arrives while a workflow task is outstanding. Who can lose it?

*Difficulty: medium* · *Type: scenario*

**Answer.** `POST .../signals/{name}` appends `WORKFLOW_SIGNALED` when this process holds the shard (202, or 409 when the owner sees a closed run, 404 unknown, 503 from a non-owner). If a workflow task is already outstanding, its completion schedules the follow-up so the signal is visible on the next replay. The JSON body is not logged at INFO. A non-owner that returned 503 appended nothing. The client must retry on the owner. Two signals are two events, in history order, delivered at yield points (`Workflow.await`, the next activity, sleep, or child wait). They are not dropped because a task was in flight.

### 11.30 Cancel and terminate hit the same parent. What is the difference at the child?

*Difficulty: hard* · *Type: scenario*

**Answer.** Both require the shard. Cancel appends `WORKFLOW_CANCEL_REQUESTED` and lets the function compensate inside `Workflow.runDetached`, then close `CANCELED`. Terminate appends `WORKFLOW_TERMINATED` and closes `TERMINATED` in that transaction, deletes `workflow_timer` and `activity_retry` rows for the run, and does not wait for the workflow function. A blocked activity's late result appends nothing. Parent close policy is abandon for both: the child sees no cancel and no terminate. Terminate of the parent fences the shared shard once and does not write the child, even though the child row is on that shard. The current run of a continue-as-new chain is addressed by its own id. A second cancel while one is pending is 200 and appends nothing. Cancel or terminate of a closed run, including `CONTINUED_AS_NEW`, is 409 when the owner handles it.

### 11.31 The owner dies between fence and commit. Can the survivor double-apply?

*Difficulty: hard* · *Type: internals*

**Answer.** The append transaction holds the `shard_lease` row lock and the instance lock. A crash rolls the transaction back. No event, no visibility task, no minted token from that attempt. `epoch` does not change until someone acquires or the dead process had already committed a release. The survivor waits until `leased_until`, increments `epoch`, and reads history. It republishes the outstanding task that did commit. It does not replay an uncommitted one. A late completion from the old owner carries the old epoch's token or fails the fence and appends nothing. Gap-free `event_id`s are per execution because `last_event_id` only moves on commit. `ShardOwnershipTest.staleEpochAppendsNothing` is the regression.

### 11.32 Heartbeats and retries are durable. Why are they not events?

*Difficulty: medium* · *Type: trade-off*

**Answer.** A heartbeat is a liveness ping. Writing one `workflow_event` per ping would grow history on the hot path `CommandMatcher` and the SDK both replay. `last_heartbeat_at` is stored on `activity_retry`. The deadline `heartbeat_deadline_at` is a column on `workflow_step` (`V15__cancel_heartbeat_retry.sql`). Heartbeats travel on `activity.heartbeats`, keyed by the task token. Only the owner records one. A miss fails the attempt with `HEARTBEAT_TIMEOUT`. A `RetryPolicy` on the schedule command waits on the engine clock and appends only the final activity event, with that attempt number. Null policy means one attempt. The waits are rows in `WAITING` or `IN_FLIGHT`, published by the owner, and they survive restart. They do not change `@Version`. ORDER sets neither a heartbeat timeout nor a retry policy, so the 11 / 3 / 11 counts stay put.

**Follow-up.** A non-retryable error type or `maximumAttempts` stops without another publish. A non-owner does not promote a `WAITING` row and does not apply the heartbeat timeout. The late success after `HEARTBEAT_TIMEOUT` appends nothing, same as a late success after `TIMED_OUT`.

## Behavior the author has to live with

### 11.33 Why was this built as an engine instead of a library of retries?

*Difficulty: easy* · *Type: concept*

**Answer.** The problem stated in the architecture docs is a business process that dies between calls. Payment has succeeded, shipment create has not, and the HTTP handler that knew that fact is gone. Cron jobs that scan logs are a second state machine with no history. The engine's job is the record: `workflow_event` is the source of truth, the projection is what GET reads, and the worker runs the function again from that record. The engine does not own orders, inventory, payments, or shipments. Stubs return canned JSON. Putting business tables in the engine schema is forbidden. The retry library inside one service cannot answer "where is this run" after that process is replaced.

### 11.34 What is the design trap you would tell a new engineer about first?

*Difficulty: hard* · *Type: scenario*

**Answer.** The 201 body is the in-memory admit snapshot: `PENDING`, `version` 0, `currentStep` null. Reloading after submit lets a fast worker change the body the contract promises. `WorkflowApiTest.postReturnsAdmitSnapshotWhileFirstStubIsBlocked` exists because that race is real. The matching trap on the write path is an extra commit. Visibility in `beforeCommit`, the child token minted later, and `PENDING` to `RUNNING` folded into the first workflow-task completion are all there so `@Version` stays 11, 3, and 11. A new event type that opens its own transaction will fail those tests, and it should.

**Follow-up.** The other trap is replay. `UUID.randomUUID` for a child id, `Instant.now()` in the function, or branching on wall-clock time fails the next workflow task with `NON_DETERMINISTIC` and leaves the execution open. `OrderWorkflowReplayTest` rejects `currentTimeMillis`, `nanoTime`, `randomUUID`, and `java/time/Instant` in the function's bytecode.

### 11.35 You ship a worker that reorders two activities, with no marker. What do open runs do?

*Difficulty: hard* · *Type: scenario*

**Answer.** Sticky tasks go to the worker that named `sticky-worker-1` (or whichever queue the completion set). That process replays with the new function. `CommandMatcher` sees command `i` disagree and returns `NON_DETERMINISTIC`. The engine appends `WORKFLOW_TASK_FAILED` and `WORKFLOW_TASK_SCHEDULED` at the next attempt, and nothing for the commands. The execution stays open. The same binary fails the retry. Rolling back the worker, or deploying a function that uses `Workflow.getVersion` so old histories return `DEFAULT_VERSION` and emit no marker, is how the run moves again. `OrderWorkflowImpl` does not call `getVersion`. A reorder of that class is a breaking deploy for every open ORDER.

### 11.36 `spring.profiles.active=test` on a deployed engine. What did you just admit?

*Difficulty: medium* · *Type: scenario*

**Answer.** `TimerSignalWorkflowConfiguration` and `ProbeWorkflowConfiguration` are in main sources with `@Profile("test")`. A deployed engine with that profile admits `TIMER_SIGNAL`, `PARENT_CHILD`, `CHILD_ECHO`, `CONTINUE_RUN`, `SIGNAL_CONTINUE`, `TIMER_CONTINUE`, and `HOLD_CONTINUE`. The worker test profile also subscribes to `timer-signal-workflows`. `FailAtSwitch` honors `failAt` only on that profile, so a client can force a stub to fail. Those types are how the suite reaches paths ORDER does not take. They are not a production feature flag. A production process leaves the profile off. `failAt` is not a kill switch.

### 11.37 A customer asks why the list and GET disagree. What do you tell them?

*Difficulty: easy* · *Type: scenario*

**Answer.** `GET /api/v1/workflows/{id}` reads the projection, updated in the append transaction. `GET /api/v1/workflows` reads `workflow_visibility`, filled by `VisibilityIndexer` from `visibility_task` on a one-second poll, batch 100, and only for shards this process holds. The list can lag. It can show a child with `parentWorkflowId`, and it indexes `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED` as terminal with a close time, once the task is applied. An older `event_id` does not overwrite a newer row. There is no high-water mark to wait for. If the point read and the list disagree, the point read is the one that matches history for that commit. The list is allowed to catch up.

### 11.38 How do you add a third engine without thrashing the leases?

*Difficulty: medium* · *Type: trade-off*

**Answer.** `workflow.shard.count` is 16 and must not change under existing rows. Give each process a distinct `workflow.shard.owner-id` and a disjoint `workflow.shard.prefer`, for example `0-4`, `5-10`, and `11-15`. A process takes a preferred shard as soon as it is free, and a non-preferred shard only after the lease is dead. Empty `prefer` means every shard, which is correct for the single Compose engine and wrong for three. There is no controller that rebalances when the third process joins. You edit the ranges and restart. A ring would do that automatically. `docs/production.md` says static ranges are the right cut until hand-assigned ranges are the outage. Compose still has one engine. This is an operator procedure, not a manifest in the repo.

**Follow-up.** Two processes with the same owner id do not split the work. The second will not adopt a live epoch, and they share Kafka groups, so they also split partitions of the result topics. Generate the id with `${random.uuid}`, which is the packaged default, or set it explicitly and keep it unique.

### 11.39 What would you page on, if you only added the Phase 11 counters?

*Difficulty: medium* · *Type: scenario*

**Answer.** The sketch in `docs/production.md` is auth rejections by `reason`, appends by event type and latency, leases held, renew failures, outstanding workflow tasks past their deadline, and activity results discarded because the attempt was no longer `RUNNING`. Page on renew failures and on workflow tasks older than `workflow.workflow-task.timeout-ms` (default 10000) that are not being retried, and on a lease count of zero when this process is supposed to hold a `prefer` range. Do not page because a non-preferred shard is owned elsewhere. Do not label metrics with the bearer token or the payload. None of these counters exist. Today's signal is the log line: ERROR `shard renew failed`, ERROR `executor infrastructure failure`, WARN `api key rejected`.

### 11.40 Backups exist. A restore is an hour old. What do you tell the caller who retried?

*Difficulty: hard* · *Type: scenario*

**Answer.** There is no backup job in Compose and no retention sweeper. A restore of the `workflow` database rolls history back to that hour. Idempotency keys committed after the snapshot are free again, so a retry will start a second run. Keys that were in the snapshot return 200 and do not submit the executor, even if the caller thinks the run was lost. Kafka offsets are not restored with the database. Workers may redeliver completions for attempts the restored history does not have. Those tokens are unknown and append nothing. The scanner republishes whatever the restored history still shows as outstanding. Continue-as-new runs that existed only after the snapshot are gone, and `lineage_id` stops early. This is why the production doc wants archival before delete, and why a restore drill is not a test in this suite.

## Decisions you would defend

### 11.41 Why is the workflow function re-executed instead of a stored stack?

*Difficulty: medium* · *Type: trade-off*

**Answer.** `WorkflowDecider.decide` runs the function from the first line on every task. The SDK parks on an activity, a timer, a child, or `Workflow.await` when the result is not in history yet, and returns the commands so far. A stored stack would be a second source of truth that has to match the code that is deployed today. Re-execution makes determinism checkable: `CommandMatcher` compares the commands to recorded command events, position by position. The cost is CPU linear in history length, which continue-as-new is there to bound. `StickyHistoryCache` does not store the parked thread. It stores events. A new run id does not reuse another run's entry.

### 11.42 Why abandon a child when the parent is canceled or terminated?

*Difficulty: hard* · *Type: trade-off*

**Answer.** Parent and child share a shard so one fence can commit the parent event and the child insert. Cascading cancel would write the child in that same transaction or in a later one. Terminate is specified as one fenced transaction that does not write the child. Cancel closes the parent at the next yield and also does not append a cancel on the child. The child keeps running. A cascade looks safer and it breaks the "terminate is one transaction" rule, and it surprises a child that was started as an independent run with its own activities. The author who wants the child to stop has to say so in the child function, or terminate the child by its own id. The id is on `CHILD_WORKFLOW_STARTED` (`related_workflow_id`). The policy is abandon, including Phase 23.

### 11.43 The worker pool is eight threads. What saturates first?

*Difficulty: medium* · *Type: internals*

**Answer.** `ReplayDriver` builds a fixed pool of `MAX_WORKFLOW_THREADS` (8), named with the `workflow-sdk-` prefix. `WorkflowRuntime.MAX_WORKFLOW_THREADS` re-exports it. `decide` blocks the caller until a thread finishes the replay. A sticky worker with many long histories holds those eight threads in replay and stops taking new decisions. Activities are a different pool on the worker. They do not consume the SDK threads, and they must not run on them: the workflow thread cannot do I/O. Adding engines does not add SDK threads inside one worker. You add workers, and you keep histories short. Eight is a constant, not a property in `application.yml`.

### 11.44 What is the difference between definition version and `Workflow.getVersion`?

*Difficulty: medium* · *Type: concept*

**Answer.** `OrderWorkflowDefinition.version` and `OrderWorkflowDecider.VERSION` are both 1. The decider rejects any other `definitionVersion` on the task before replay. That is a hard switch for the whole type. `Workflow.getVersion` is a per-change marker inside one function, so old histories and new histories can share a binary. The marker's recorded version has to sit in `[minSupported, maxSupported]` or the task fails with `UNSUPPORTED_VERSION` and the run stays open. History from before the call returns `DEFAULT_VERSION` (`-1`) and records nothing. Using the definition version as a silent default for that range would make every old run take the new branch and fail the matcher. They solve different upgrades.

### 11.45 A noisy tenant shares the database. What isolation do you actually have?

*Difficulty: hard* · *Type: trade-off*

**Answer.** None at the tenant layer. Namespaces are not implemented. One API key is full access. One Postgres, 16 shards, and a parent that pins its children is the isolation you get: shard leases. A noisy parent is a hot shard for everyone else hashed onto that shard, and for every child it starts. `workflow.shard.prefer` can move other shards to another engine. It cannot move that parent's children. The list indexer on that owner falls behind for every execution on those shards, because `batch-size` is 100 and the interval is one second. The documented namespace design would not fix the hot shard by itself. It would stop the other tenant from reading the rows. Capacity is still the lease.

### 11.46 What do you refuse to add even if it would demo well?

*Difficulty: easy* · *Type: trade-off*

**Answer.** The list in `AGENTS.md` is the answer. No gRPC, no fifth service, no Kafka-as-history, no business tables, no XA, no second history or second matcher or second SDK, no BPMN designer, no Kubernetes operator, no Spring Statemachine, no `@Transactional` around admission plus every invoke, no executor submit on idempotent 200, no `replicas` above 1 in Compose, no optional idempotency key, no output chaining, no second query design. Phase 11 dashboards wait for a phase that asks for them. A visual status page on Elasticsearch would violate several of those at once. The visibility list is the status page that exists.

## Putting it together

### 11.47 Walk an ORDER from POST to `COMPLETED` in the terms a scaling review cares about.

*Difficulty: medium* · *Type: scenario*

**Answer.** The request thread checks the bearer token, admits one row at `PENDING` version 0 on a held shard, commits, returns 201, and only the insert winner submits `WorkflowDispatcher`. The first workflow-task completion moves the instance to `RUNNING` and schedules `CREATE_ORDER` in that same transaction, then publishes `activity.tasks.order-activities` after commit. Each activity result appends and schedules the next workflow task. The function's five calls and the completion are the rest of the transactions that land `@Version` at 11. The worker may be sticky after the first completion, replaying a cached prefix plus the new events. `VisibilityIndexer` copies the terminal row later. A reviewer who wants fewer round trips has to say which of those commits they are willing to merge, knowing the crash rule is "every transition is its own commit" and the activity runs outside all of them.

### 11.48 Which bug would you rather have: a duplicate activity, or a forked history?

*Difficulty: hard* · *Type: trade-off*

**Answer.** The engine chooses at-least-once activities and a single-writer history. `ActivityIdempotencyStore` collapses a redelivery after the worker has committed, and the remaining gap is a crash during `execute` before that commit. The stub can run twice. The engine still appends one result for the live token and discards the rest. A forked history would be two owners appending, which `shard_lease.epoch` and the instance lock are there to prevent. Duplicate side effects in a stub are the caller's problem until activities stop being canned JSON. Forked `event_id`s would break replay for every later task. The project spends the fence on the second bug. It does not pretend the first is impossible.

**Follow-up.** Once stubs talk to a card network, the activity has to be idempotent on `(workflowId, stepName, attempt)` or on a business key inside the recorded input. The engine will not become XA to make that true. Kafka SASL, still design-only, is what stops a stranger from completing the attempt. The fence does not.

### 11.49 How do you explain shard ownership in two minutes without drawing Temporal?

*Difficulty: easy* · *Type: concept*

**Answer.** There are 16 shards. A row in `shard_lease` names the owner, an `epoch`, and a `leased_until`. This process renews the rows it holds on a thread named `shard-lease-`. Before any append it locks the row and checks the epoch. Acquiring, stealing, or releasing increments the epoch. Renewing does not. If the renew fails, this process drops the shard immediately and writes nothing. If the process is killed, the row sits until the deadline and someone else increments the epoch. Children keep the parent's shard so one lock covers both inserts. That is the whole mechanism. Compose starts one process, so the lease is quiet until a test builds a second Spring context.

### 11.50 What is the smallest change that makes a stuck timer fire, and what is the wrong change?

*Difficulty: medium* · *Type: scenario*

**Answer.** A `workflow_timer` row fires only on the owner of the execution's stored shard, when the engine `Clock` is at or past `fire_at`. `TimerPoller` appends `TIMER_FIRED`, deletes the row, and schedules a workflow task if none is outstanding. The wrong change is to delete the row by hand, or to append `TIMER_FIRED` from a non-owner, or to sleep in the workflow function. The right operational change is to make sure an owner exists and that its clock has passed `fire_at`. A non-owner leaving the row alone is what makes the owner's restart safe. `TimeoutPoller` will not fire it. They are different types so a start-to-close deadline is not a durable sleep.

### 11.51 You are asked to "just add metrics tomorrow." What do you refuse to instrument?

*Difficulty: medium* · *Type: trade-off*

**Answer.** Phase 11 is not started. A counter of auth failures may use `reason` (`missing`, `malformed`, `rejected`) and must not use the header. A timer on append latency must not use the payload or the task token. `management.endpoints.web.exposure.include` stays `health`, because `env` prints `workflow.auth.api-keys`. A health check that fails when this process does not hold every shard will pull a replica out of rotation for doing the prefer-range split correctly. Do not add Prometheus to Compose in the same change as a business feature. The production doc's list is the allowlist. Anything with PII waits.

### 11.52 What would you build next, and what would you leave written down?

*Difficulty: hard* · *Type: trade-off*

**Answer.** The core through cancellation, heartbeats, and per-activity retry is in the tree. The document that is still a document is `docs/production.md`: CI as one `mvn test` job, SASL when activities stop being stubs, namespaces before a second team shares the database, retention so `workflow_event` is not the archive, and N engines with disjoint `prefer` ranges instead of a second Compose replica with empty `prefer`. Metrics are Phase 11 and should not jump the queue in front of "a leaked runtime password can `UPDATE` history." The leave-written-down list is Raft, multi-region, gRPC, Elasticsearch, and a Kubernetes operator. Those change the product. Prefer ranges and a revoke on `workflow_event` do not.
