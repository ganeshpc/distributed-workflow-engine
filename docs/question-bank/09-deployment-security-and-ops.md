# 9. Deployment, security, and operations

This chapter is the production platform that has shipped, and the pieces `docs/production.md` still marks as design-only. Bearer auth, TLS at the Compose edge, and DML-only database roles are implemented. Namespaces, retention, archival, extra Compose replicas, CI, Kafka SASL, and Phase 11 metrics are not. Answers name the file, property, or HTTP body.

## Compose topology

### 9.1 What processes does `docker-compose.yml` start?

*Difficulty: easy* · *Type: implementation*

**Answer.** Six services: `postgres` (`postgres:16`, database `workflow`), `kafka` (`apache/kafka:3.8.1`), `engine` (multi-stage image target `engine`), `edge` (`caddy:2`), `worker-postgres` (`postgres:16`, database `worker`), and `worker` (image target `worker`). There is no `replicas` key. Phase 22 documents a second engine and does not turn it on here. Volumes are `postgres_data` and `worker_postgres_data`. A volume from before the role split needs `docker compose down -v`.

### 9.2 Which ports are bound on the host, and which stay on the Compose network?

*Difficulty: easy* · *Type: implementation*

**Answer.** Published on `127.0.0.1` only: Postgres `5432`, Kafka `9092`, worker Postgres `5433`, and Caddy `8443`. The engine container listens on 8080 and has no `ports:` entry. The worker has no published port and `spring.main.web-application-type: none`. Inside the network the engine datasource is `postgres:5432`, the worker datasource is `worker-postgres:5432`, and Kafka is `kafka:19092`. Host-side `mvn spring-boot:run` uses `localhost:5432`, `localhost:5433`, and `localhost:9092`.

**Follow-up.** `Dockerfile` still has `EXPOSE 8080` on the engine stage. Compose does not publish that port. Clients use `https://localhost:8443`.

### 9.3 What does the edge proxy actually terminate?

*Difficulty: easy* · *Type: implementation*

**Answer.** `docker/caddy/Caddyfile` turns `admin` off and `auto_https` off, listens on `:8443`, loads `/certs/localhost.crt` and `/certs/localhost.key`, and `reverse_proxy`s to `engine:8080`. The engine still speaks HTTP. Compose does not publish port 80, so a missing certificate does not fall back to cleartext on the host. `edge` starts only after the engine healthcheck passes.

### 9.4 What does `scripts/generate-dev-certs.sh` write, and why is the key mode 644?

*Difficulty: easy* · *Type: implementation*

**Answer.** The script writes a self-signed RSA-2048 certificate, SHA-256, valid 825 days, into `docker/certs/`. The subject is `CN=localhost` and the SAN is `DNS:localhost, IP:127.0.0.1`. `keyUsage` is digital signature and key encipherment, `extendedKeyUsage` is server auth, and basic constraints say it is not a CA. Both files are `chmod 644` so the Caddy image user can read the mount. `docker/certs/` is gitignored. If both files already exist, the script exits without regenerating them.

**Follow-up.** Mode 644 is acceptable only for this local key. `docs/production.md` says a production secret must not be copied from the Compose file. `curl -k` skips verification. `curl --cacert docker/certs/localhost.crt` checks the name.

### 9.5 The engine is healthy and Caddy will not serve. What failed?

*Difficulty: medium* · *Type: scenario*

**Answer.** A missing or expired certificate means Caddy does not serve `:8443`. The engine can still pass its own healthcheck. That check is a bash TCP open to `127.0.0.1:8080` inside the engine container, not a call through TLS. There is no published HTTP port a client can use to skip the proxy. Someone attached to the Compose network can still send cleartext HTTP to `engine:8080`, including a bearer token. That network is the trust boundary.

### 9.6 How is Compose Kafka different from the broker the tests start?

*Difficulty: hard* · *Type: trade-off*

**Answer.** Compose runs `apache/kafka:3.8.1` in KRaft mode (`broker,controller`), with `PLAINTEXT` listeners, advertised `localhost:9092` for the host and `kafka:19092` for containers, and replication factor 1 for offsets and the transaction state log. Tests call `KafkaWorkers.newContainer()`, which is `apache/kafka-native:3.8.1`. Neither enables SASL. `docs/production.md` leaves SASL as design-only, because a Compose-only SASL config would be an untested fork of the broker the suite actually runs.

**Follow-up.** A forged `ActivityCompletion` that names the live task token is applied. The shard fence drops a result for a shard this process does not hold, and an unknown token appends nothing. It does not stop a principal that can produce a completion for the outstanding attempt. That threat is accepted while activities are stubs.

## Bearer tokens

### 9.7 Which requests require a bearer token, and which stay open?

*Difficulty: easy* · *Type: implementation*

**Answer.** `ApiKeyAuthFilter.requiresCredential` is true for the path `/api/v1` and anything under `/api/v1/`. That covers start, get, the visibility list, signals, queries, cancel, and terminate. The filter was not given a route list, so a new controller under that prefix is covered. `/actuator/health`, `/scalar`, and `/v3/api-docs` are outside the prefix. `springdoc.paths-to-match` is `/api/**`, `api-docs.path` is `/v3/api-docs`, and `scalar.path` is `/scalar`.

### 9.8 Where is the key configured, and what is the default?

*Difficulty: easy* · *Type: implementation*

**Answer.** `ApiKeyAuthProperties` binds `workflow.auth.api-keys`. The packaged `application.yml` sets `api-keys: ${WORKFLOW_AUTH_API_KEYS:}` with an empty default. `tokens()` splits on commas, trims, drops blanks, and de-duplicates. An empty list fails `ApiKeyAuthFilter`'s constructor with `IllegalStateException` (`workflow.auth.api-keys is empty`). Compose sets `WORKFLOW_AUTH_API_KEYS: local-demo-key`, which is a local demo value. Tests install `TestCredentials.API_KEY` (`test-api-key`) through `TestApiKeyEnvironmentPostProcessor` and send `TestCredentials.AUTHORIZATION`.

**Follow-up.** The properties bean keeps the raw text because that is how Spring binds it. The filter stores only SHA-256 digests. Do not log the environment. A token must not contain a comma, because the comma is the separator.

### 9.9 What exactly is returned for a bad credential?

*Difficulty: medium* · *Type: implementation*

**Answer.** Missing, malformed, and unknown tokens all take `reject`, which logs `api key rejected path={} reason={}` and writes status 401. The body is `{"error":"Unauthorized"}`. `WWW-Authenticate` is `Bearer` with no token and no error detail. `reason` is `missing`, `malformed`, or `rejected`. The header value is not a log argument. A token in the query string is never read. `ErrorResponse` is the same shape for later controller errors, but this 401 is written by the filter before the controller.

### 9.10 Why hash the key, and why does `accepts` not return on the first match?

*Difficulty: hard* · *Type: internals*

**Answer.** `digest` is SHA-256 over the UTF-8 bytes, a new `MessageDigest` per call. `accepts` computes the presented digest once, then `match |= MessageDigest.isEqual(expected, presented)` for every configured digest. The loop does not return early, so a match against key 1 does not skip the comparison with key 2. `isEqual` is the constant-time byte compare. The filter still depends on every configured key having been hashed at startup. Phase 22 keys are full access: a match is not turned into 403.

**Follow-up.** `writeDenial` can emit `{"error":"Forbidden"}` for a later check that accepts the credential and still refuses the operation. Nothing in the current controllers returns 403. `docs/production.md` reserves that body for a namespace check that is not built.

### 9.11 An anonymous client posts a 1 MB body. Why is the status 401?

*Difficulty: hard* · *Type: scenario*

**Answer.** `ApiKeyAuthFilter` is `Ordered.HIGHEST_PRECEDENCE`. `BodySizeFilter` is `HIGHEST_PRECEDENCE + 1`. The auth filter rejects before `doFilter` reaches the body cap, so the oversized body is not the status the client sees. `BodySizeFilter` only limits POST, PUT, and PATCH whose URI starts with `/api/`. `MAX_BYTES` is 65536. A `Content-Length` above that writes `{"error":"Payload Too Large"}` with status 413 and does not read the stream. A missing length is counted by `LimitedRequest`, which fails at 65536 + 1 via `PayloadTooLargeException`.

**Follow-up.** The cap is a servlet `Filter`, not Tomcat's multipart or `max-http-form-post-size` setting. `AGENTS.md` forbids relying on those. GET is not capped by this filter.

### 9.12 How do you rotate a key without a gap where every caller is rejected?

*Difficulty: medium* · *Type: trade-off*

**Answer.** `tokens()` accepts a comma-separated list. Overlap the old key and the new key, restart so the filter re-hashes both, then remove the old key and restart again. There is no reload endpoint. `docs/production.md` rejects a reload endpoint because it would be another place to leak the secret. A restart leaves the old process holding the old password in memory until it exits. Database passwords rotate the same way, and the migrator password rotates independently of the runtime password.

## Database roles and secrets

### 9.13 Who connects as `postgres`, and who must not?

*Difficulty: easy* · *Type: implementation*

**Answer.** The Postgres image creates the bootstrap superuser `postgres` with the Compose password `postgres` so init can run. That account is not in `application.yml`. `docker/postgres/init-engine-roles.sh` creates `workflow_migrator` and `workflow_runtime`, revokes `CONNECT` from `PUBLIC`, and grants it to those two roles. The worker script does the same for `worker_migrator` and `worker_runtime` on database `worker`. Demo passwords are the role names and are local-only.

### 9.14 What can `workflow_runtime` do after init?

*Difficulty: medium* · *Type: implementation*

**Answer.** `engine-privileges.sql` revokes `CREATE` on schema `public` from `PUBLIC`, grants `USAGE, CREATE` to `workflow_migrator`, and grants `USAGE` only to `workflow_runtime`. `ALTER DEFAULT PRIVILEGES FOR ROLE workflow_migrator` then grants the runtime role `SELECT, INSERT, UPDATE, DELETE` on future tables, sequence usage, and `EXECUTE` on future functions. It does not grant `CREATE` or `DROP`. Tables that includes, because the grant is in place before Flyway, are `task_attempt`, `workflow_sticky`, `workflow_timer`, `visibility_task`, `workflow_visibility`, `shard_lease`, and `activity_retry`, plus column adds on tables the role can already update.

**Follow-up.** The same statement grants `UPDATE` and `DELETE` on `workflow_event`. Append-only is enforced by `WorkflowHistory`, not by a revoke. `RuntimeRolePrivilegeTest` asserts `CREATE TABLE` fails and that DML on the tables above succeeds. It does not prove history is immutable.

### 9.15 What does `V14` change, and what is still loose on the worker database?

*Difficulty: hard* · *Type: internals*

**Answer.** Flyway creates `flyway_schema_history` as the migrator, so the default grant would include it. `V14__runtime_role_flyway_history.sql` runs `REVOKE ALL PRIVILEGES ON TABLE flyway_schema_history FROM workflow_runtime` only when that role exists. Tests that never create the role skip the `DO` block. The worker schema is three migrations (`activity_completion`, then `task_token`, then `error_type`). No worker migration revokes `worker_runtime` on the worker's Flyway history table, so that role can DML it. Flyway's current version on the engine database is 15. There is no `V8` or `V10`.

### 9.16 Flyway runs as `workflow_runtime`, or as `postgres`. What breaks?

*Difficulty: medium* · *Type: scenario*

**Answer.** As the runtime role, migration fails with permission denied and the schema stays at the last successful version. As the bootstrap superuser, new tables are owned by `postgres`. The runtime role cannot write them, because default privileges are `FOR ROLE workflow_migrator`. Compose sets `SPRING_FLYWAY_USER` and `SPRING_FLYWAY_PASSWORD` to the migrator, and `SPRING_DATASOURCE_*` to the runtime role. The packaged `application.yml` leaves Flyway user and password unset so `mvn test` keeps the Testcontainers superuser.

**Follow-up.** Do not export `SPRING_FLYWAY_USER` into the shell that runs `mvn test`. Tests that are not the privilege test expect the container superuser. The host run passes the migrator on the command line.

### 9.17 Where should a production secret live, and what is already in git?

*Difficulty: medium* · *Type: trade-off*

**Answer.** `docs/production.md` says production injects `WORKFLOW_AUTH_API_KEYS`, `SPRING_DATASOURCE_PASSWORD`, `SPRING_FLYWAY_PASSWORD`, and the worker equivalents from a secret store. The image build copies the source and runs `mvn -pl engine,worker -am package -Dmaven.test.skip=true`. It does not bake those environment values into the jar. Compose values are explicitly local, including `local-demo-key`. A secret on the process command line is visible to `ps`. The document prefers an env file the supervisor loads, mode 600. There is no reload-from-disk endpoint.

## Actuator, logs, and the body cap in operations

### 9.18 What does actuator expose, and why is `env` forbidden?

*Difficulty: easy* · *Type: implementation*

**Answer.** `management.endpoints.web.exposure.include` is `health`. `/actuator/health` is outside the auth prefix so the proxy can probe it. `WorkflowApiTest.actuatorExposesHealthOnly` locks that in. `env`, `heapdump`, `beans`, and `configprops` are not enabled. `env` would print `workflow.auth.api-keys` and the datasource password. The local health check is `curl -sk https://localhost:8443/actuator/health`, expecting `{"status":"UP"}`.

**Follow-up.** The Spring health endpoint includes the database when the datasource health indicator is on. A lease this process does not hold is not a health failure. `docs/production.md` says not to fail a pod because preferred shards are owned elsewhere. There is no Kubernetes manifest in this repo.

### 9.19 What may an INFO line contain?

*Difficulty: easy* · *Type: implementation*

**Answer.** The logging contract is key=value lifecycle fields: `workflowId`, `type`, `step`, `attempt`, `status`, `version`, on the lines that have them. Full `input_json` and `output_json` stay off INFO. A signal or query payload stays off INFO. Task tokens stay off INFO. `TaskAttempts` logs `workflow task token minted` with workflow id, event id, attempt, and queue, and does not print the token. A discarded completion logs `reason=token` the same way. Auth failures are WARN with `path` and `reason` only. Executor infrastructure failures are ERROR with `workflowId`.

### 9.20 The 64 KB filter is a DoS control. What does it not stop?

*Difficulty: medium* · *Type: trade-off*

**Answer.** It stops a large `/api/` write body from being buffered. It does not cap GET, and it does not run for an unauthenticated request that already failed the bearer check. It does not limit Kafka record size, history length, or how many signals a caller with a valid key can append. A valid key is full access to every workflow this process serves. Per-namespace scope is design-only. Many small admits are a capacity problem for Postgres and the single outstanding workflow task, not for this filter.

## Shutdown, replicas, and what is still a document

### 9.21 What does a graceful engine stop do to shard ownership?

*Difficulty: medium* · *Type: implementation*

**Answer.** Context close runs `ShardOwnership.shutdown` (`@PreDestroy`). The `shard-lease-` thread is stopped, with `awaitTermination` of 5 seconds and then `shutdownNow`. Unless `crash()` already dropped local ownership, each held shard is released: `owner_id` cleared and `epoch` incremented. A peer can take the shard without waiting out `leased_until`. Renewal uses the engine `Clock`. `leased_until` is that clock, not PostgreSQL `now()`. `application.yml` does not set a Spring lifecycle timeout of its own.

**Follow-up.** `ShardOwnershipTest.gracefulShutdownReleasesShardsImmediately` is the proof. `crash` is the other path: local maps drop, the row stays, and `crashedOwnerLosesShardsAfterLeaseExpiryAndSurvivorFinishes` moves the clock past the lease.

### 9.22 The process is killed. Who finishes the open ORDER, and when?

*Difficulty: hard* · *Type: scenario*

**Answer.** The `shard_lease` row stays until `leased_until`. Default `workflow.shard.lease-ms` is 30000 and `workflow.shard.renew-interval-ms` is 10000, and the renew interval must be shorter than the lease. A survivor acquires after the lease is dead, increments `epoch`, and continues from history. In-flight appends from the dead process roll back. `RecoveryScanner` on the new owner republishes the outstanding workflow task. A stale epoch appends nothing and leaves no visibility task past the last committed event. `docker-compose.yml` has only one engine, so on a laptop the survivor is a process you start yourself. The two-context test is what covers the second process.

### 9.23 How would you run N engines, and why is that not in Compose?

*Difficulty: medium* · *Type: trade-off*

**Answer.** The lease and the fence are implemented. `docs/production.md` says run N processes, each with its own `workflow.shard.owner-id` (the packaged default is `${random.uuid}`; do not share one) and a disjoint `workflow.shard.prefer`, for example `0-7` and `8-15` when `workflow.shard.count` is 16. A process acquires a preferred shard as soon as it is free, and a non-preferred shard only after the lease is dead. Compose stays at one replica so a laptop does not run two JVMs. `replicas: 2` with an empty `prefer` makes both processes fight for every shard. The lease still allows one owner. They thrash instead of splitting.

**Follow-up.** Empty `prefer` means every shard, which is the right setting for the single Compose engine. `shardCount` must be 1..4096. Changing the count for a database that already has executions is not supported. `V13` backfills old rows to shard 0.

### 9.24 Two processes start with the same `workflow.shard.owner-id`. Who appends?

*Difficulty: hard* · *Type: scenario*

**Answer.** The second does not adopt a live epoch. `ShardOwnership` extends a lease only when this process already stored that epoch. The second appends only after the lease expires and it acquires `epoch + 1`. Kafka consumer groups on the engine contain the owner id (`workflow-engine-${workflow.shard.owner-id}`, plus the workflow-task, query-result, and heartbeat groups). Two processes that share an owner id also share those groups, so they split the partitions and can each miss records the other consumed. The documented rule is one owner id per process.

### 9.25 Which HTTP calls are safe on any replica, and which return 503?

*Difficulty: medium* · *Type: implementation*

**Answer.** `GET` by id, a query, and an idempotent POST of an existing key do not append. A new POST is served by a process that holds at least one shard: admission calls `ShardOwnership.workflowIdOnHeldShard` and generates ids until the shard is one it holds. A process that holds nothing returns 503. A signal, cancel, or terminate for a shard this process does not hold is 503, nothing is appended, and the shard is not acquired. The edge can round-robin. Sticky sessions are not required. 503 is the signal to try another replica. That proxy behavior is described in `docs/production.md` and is not configured in the Caddyfile, which has one upstream.

### 9.26 What does Phase 11 name, and what is actually exported today?

*Difficulty: medium* · *Type: concept*

**Answer.** Phase 11 is the metrics design in `docs/production.md`: counters for auth rejections by `reason`, appends by event type, leases held, renew failures, overdue workflow tasks, and discarded activity results, with no credentials and no payloads. It is not implemented. Compose has no Prometheus, Jaeger, ELK, or Zipkin. The engine POM declares `spring-boot-starter-actuator` and does not declare a Micrometer registry or a Prometheus dependency. Exposure stays `health`. There is no dashboard to page from. A stuck workflow is a SQL query and a log line.

**Follow-up.** A trace, if one existed, would be one span per append and the workflow id as baggage. That is the document's sketch. No tracer is wired in `com.workflowengine`.

### 9.27 CI is design-only. What would the job do, and what must it not do?

*Difficulty: medium* · *Type: trade-off*

**Answer.** There is no `.github/workflows` tree. The gate is `mvn test` on a laptop, with Testcontainers. `docs/production.md` specifies one required job: JDK 21, `mvn test`, Docker available, and no `docker compose`. Compose is a reviewer checkpoint because of host ports, the TLS proxy, and demo secrets. The job would not `mvn install` or `mvn deploy`, and it would not print the environment. A second optional job would `mvn -q -DskipTests package`. The full suite is slow because classes start Postgres and Kafka containers. The document says to start with one job and split only when people start skipping it.

### 9.28 Why is a Kubernetes operator out of scope?

*Difficulty: easy* · *Type: trade-off*

**Answer.** `AGENTS.md` and `docs/production.md` list a Kubernetes operator, a service mesh, and a visual designer as things this repository does not add. Multi-cluster replication, Temporal's global namespaces, is called a different project. The deployment that exists is Compose plus a host-side `mvn spring-boot:run`. Shard prefer ranges are static. They are not a membership ring and not a controller that watches pods. Adding that ring is a later design, not a manifest someone can apply today.

## Upgrades, determinism, and backups

### 9.29 How do you change ORDER workflow code without failing every open run?

*Difficulty: hard* · *Type: implementation*

**Answer.** `OrderWorkflowImpl` does not call `Workflow.getVersion`, so a deploy that reorders activities makes replay disagree with recorded commands and `CommandMatcher` returns `NON_DETERMINISTIC`. The supported seam is a marker. `Workflow.getVersion` records `maxSupported` only when replay is past recorded commands, and returns the recorded version when the next command event is already that marker. History written before the call returns `Workflow.DEFAULT_VERSION` (`-1`) and emits no command, so later commands stay aligned. `OrderChange.CHANGE_ID` is `order-notify-before-ship`. A test deploys `VersionedOrderWorkflow` through `OrderChange`. The production function stays `OrderWorkflowImpl`.

**Follow-up.** A recorded version outside `[minSupported, maxSupported]` fails the workflow task with `UNSUPPORTED_VERSION` and does not close the execution. The detail is `UNSUPPORTED_VERSION: changeId=<id> version=<n> supported=[<min>,<max>]`. Roll the worker forward to a binary that still accepts the recorded version, or leave the run open until you do. The task is retried. The same binary fails it again.

### 9.30 Two worker versions are in the fleet during a rolling deploy. Which one replays a sticky task?

*Difficulty: hard* · *Type: scenario*

**Answer.** After a workflow-task completion the worker names its sticky queue. The Compose worker's queue is `sticky-worker-1`, topic `workflow.tasks.sticky-worker-1`. The next task for that run goes there with only the new events. The worker that owns that queue replays the cached prefix plus those events, using the code in that process. A different replica does not see the sticky task until the schedule-to-start timeout (`workflow.matching.sticky-schedule-to-start-ms`, default 5000) or a cache miss redirects the same attempt to `workflow.tasks.order-workflows` with full history. Both binaries must reproduce the recorded commands. The marker is how they can take different branches and still match.

### 9.31 Where is the version marker stored, and why is that an awkward column choice?

*Difficulty: hard* · *Type: internals*

**Answer.** There is no `change_id` column. `WorkflowHistory.toApi` documents that a marker's change id is copied from `workflow_event.step_name` and its version from `attempt`. `CommandMatcher` compares `recordMarker().changeId()` to the history event's activity-name field, which `toApi` filled from `step_name`, and compares `version()` to `attempt`. `MARKER_RECORDED` does not create a projection step (`WorkflowProjection` returns null for it). The same `attempt` column means a workflow-task attempt on `WORKFLOW_TASK_*` events and an activity attempt on `ACTIVITY_*` events. Readers have to branch on `event_type`.

### 9.32 What is the backup story today?

*Difficulty: medium* · *Type: trade-off*

**Answer.** Retention and archival are not implemented. `workflow_event` grows for the life of the database, and closed executions stay readable. A backup of the `workflow` database is a backup of every customer payload ever admitted. `docs/production.md` sketches a sweeper on the shard owner that would delete terminal executions past a namespace retention, and an archival upload that must be recorded before the delete. There is no sweeper class, no object-store client, and no backup service in Compose. Continue-as-new is the mechanism that exists for keeping one run's history short. It does not delete the closed run.

**Follow-up.** The sketched sweeper would use `completed_at` from the database, fence the shard first, and delete in one transaction per batch. An engine-clock jump must not be the age check. Open statuses `PENDING`, `RUNNING`, and `COMPENSATING` would never be eligible. None of that code is in `com.workflowengine`.

### 9.33 Namespaces are not implemented. What is global?

*Difficulty: medium* · *Type: concept*

**Answer.** One deployment is one tenant. `idempotency_key` is unique on `uq_workflow_instance_idempotency_key` with no namespace column. Workflow ids are server-generated UUIDs. A bearer key that matches can read and admit every workflow this process serves. `docs/production.md` would add `namespace` on the instance and copy it onto the event (it is not part of replay), change the unique key to `(namespace, idempotency_key)`, and return 403 when a key is presented for the wrong namespace. Child workflows would default to the parent's namespace. The design starts with one schema, not a database per namespace. The column is not in `V1` through `V15`.

### 9.34 Kafka authentication is not implemented. What is the ACL sketch if it were?

*Difficulty: medium* · *Type: trade-off*

**Answer.** Compose and Testcontainers are PLAINTEXT. `docs/production.md` would put SASL/SCRAM or mTLS on the broker when activities stop being canned JSON, in the same change as both clients. The worker would consume `workflow.tasks.<queue>`, `activity.tasks.<queue>`, and `workflow.queries.<queue>`, and produce results, heartbeats, and query results. The worker would not produce tasks. The engine would produce tasks and heartbeat replies and consume results. ORDER's topics are `workflow.tasks.order-workflows` and `activity.tasks.order-activities`. The heartbeat topic is `activity.heartbeats`. Credentials would come from the same secret store as the database passwords. None of those ACLs exist in the Kafka container environment.

**Follow-up.** A downed broker stalls tasks. History still has the outstanding task, and `RecoveryScanner` submits it again when the broker returns. `WorkflowExecutor.run` publishes only after the shard fence. The broker does not become the source of truth.

## Day-2 operations on the laptop

### 9.35 Walk through a local start that does not publish the engine port.

*Difficulty: easy* · *Type: scenario*

**Answer.** Run `./scripts/generate-dev-certs.sh`, then `docker compose up -d --build`. Check `curl -sk https://localhost:8443/actuator/health`. Admit with `Authorization: Bearer local-demo-key` and a JSON body whose `type` is `ORDER`, whose `idempotencyKey` is unguessable, and whose `input` is the demo customer payload from `AGENTS.md`. The response is 201 with `status=PENDING`, `version=0`, and `Location: /api/v1/workflows/{id}`. Poll GET. There is no `?wait=` flag.

### 9.36 The host engine and the Compose engine are different. What must the host command set?

*Difficulty: easy* · *Type: implementation*

**Answer.** `docker compose up -d postgres worker-postgres kafka`, then run the engine with `SPRING_FLYWAY_URL` pointing at `jdbc:postgresql://localhost:5432/workflow`, `SPRING_FLYWAY_USER=workflow_migrator`, the matching password, and `WORKFLOW_AUTH_API_KEYS=local-demo-key`. The datasource default in `application.yml` is already `workflow_runtime` on `localhost:5432`. The worker command points Flyway at `localhost:5433/worker` as `worker_migrator`. Pass those on the command. Do not export them into the test shell. The parent POM skips `spring-boot-maven-plugin`. The engine module sets `skip` false and `mainClass` `com.workflowengine.WorkflowEngineApplication`.

### 9.37 A reviewer turns on `management.endpoints.web.exposure.include=env` "just for the demo." What did they publish?

*Difficulty: hard* · *Type: scenario*

**Answer.** Actuator `env` would show the bound `workflow.auth.api-keys`, the datasource password, and the Flyway password. The auth filter's in-memory digests are not the only copy. `ApiKeyAuthProperties` holds the raw text. The health endpoint would no longer be the only management route, and `/actuator/env` is outside `/api/v1`, so the bearer filter would not protect it. The exposure property exists specifically to keep that off. `WorkflowApiTest` asserts health is the exposed web endpoint.

### 9.38 Clock skew between two engines. What breaks, and what still holds?

*Difficulty: hard* · *Type: scenario*

**Answer.** `leased_until`, activity `deadline_at`, heartbeat deadlines, sticky schedule-to-start, and timer `fire_at` are engine-clock instants. A jump can drop a lease early or hold it too long, and it can fire a timer or time out an activity on one process's notion of now. `docs/production.md` says to run the processes on the same time source. The fence is what stops a split-brain write: a stale epoch appends nothing even if that process's clock still thinks the lease is live. Worker clocks are not consulted for `fire_at`. `TimerPoller` uses the engine `Clock`.

**Follow-up.** `started_at` and `completed_at` on the projection are PostgreSQL `now()` from `WorkflowHistory.databaseNow`, not the engine clock. Tests must not assert equality with `Instant.now()` from the JVM for those columns. `fire_at` is the exception: it is the engine clock.

### 9.39 How do you know a workflow is stuck, with the tools that exist?

*Difficulty: medium* · *Type: scenario*

**Answer.** `GET /api/v1/workflows/{id}` is the projection: status, current step, version, and step rows ordered by `position`. History is `workflow_event` ordered by `event_id`. An outstanding workflow task is the matching row and `workflow_task_scheduled_event_id` on the instance. A due timer is a `workflow_timer` row whose `fire_at` has passed and whose shard owner is not polling. A visibility row can lag, so the list is the wrong tool for "is this run finished." There is no UI and no alert. Phase 11 would count outstanding workflow tasks older than their deadline. `workflow.workflow-task.timeout-ms` defaults to 10000, with retry backoff from `retry-initial-backoff-ms` 1000 up to `retry-max-backoff-ms` 60000.

### 9.40 What is in the engine image, and what is not?

*Difficulty: easy* · *Type: implementation*

**Answer.** The build stage is `maven:3.9.9-eclipse-temurin-21`. It copies the repo and packages `engine` and `worker` with tests skipped, then the runtime stage is `eclipse-temurin:21-jre-jammy` with a single jar. TLS material is a bind mount of `docker/certs`, not a layer. Demo API keys are environment on the Compose service, not files in the image. `engine-api` is a library inside the jar, not a service. The worker image is the same pattern and has no HTTP port.

### 9.41 `mvn test` never starts Caddy. What security behavior is still tested?

*Difficulty: medium* · *Type: implementation*

**Answer.** `ApiKeyAuthFilterTest` and `WorkflowApiTest.apiRoutesRejectMissingAndInvalidCredentials` hit the filter in the engine process: missing and unknown tokens are 401 with body `Unauthorized`, and `/actuator/health` stays open. `BodySizeFilterTest` covers 413. `RuntimeRolePrivilegeTest` and `WorkerRuntimeRolePrivilegeTest` create the roles, run Flyway as the migrator, and assert the runtime role cannot `CREATE TABLE`. They use Testcontainers. They do not mount `docker/certs` and do not speak TLS. Certificate expiry and "no published port 8080" are a Compose review, not a JUnit assertion.

**Follow-up.** HTTP tests send `Authorization: Bearer test-api-key`. They must not depend on `local-demo-key`. Adding `engine/src/test/resources/application.yml` would hide the engine config, including the Kafka JSON serializer. The suite does not do that.

### 9.42 A laptop volume created before Phase 22 is reused. What fails?

*Difficulty: medium* · *Type: scenario*

**Answer.** Init scripts in `docker-entrypoint-initdb.d` run only on an empty data directory. An old volume has no `workflow_migrator` or `workflow_runtime`, and `V13` would also have backfilled `shard_id` 0 on rows that do not match the hash. Compose then points the engine at a role that does not exist, or at tables the runtime role cannot write if Flyway was ever run as `postgres`. The documented fix is `docker compose down -v`, which deletes the local data. That is a laptop instruction, not an online migration.

### 9.43 Who consumes heartbeats, and why is that group per owner?

*Difficulty: hard* · *Type: internals*

**Answer.** Workers produce `activity.heartbeats`, keyed by the activity task token. The engine group is `workflow-engine-heartbeats-${workflow.shard.owner-id}` (`workflow.dispatch.heartbeat-group`). Only the owner records a heartbeat, on `activity_retry`, not in history, and replies on `activity.heartbeat.results`. A non-owner does not record one and does not apply `HEARTBEAT_TIMEOUT`. A missed heartbeat fails the attempt on that owner. ORDER sends no heartbeat timeout and no retry policy, so those paths do not move the 11 / 3 / 11 versions. The reply topic exists so the activity can see cancellation. A lost reply makes the activity's wait time out. The heartbeat row is already stored.

### 9.44 Query results use a per-owner group. What goes wrong if every engine shared one group?

*Difficulty: hard* · *Type: scenario*

**Answer.** `workflow.dispatch.query-results-group` is `workflow-engine-query-results-${workflow.shard.owner-id}`. The process that published the query is the process blocked in `QueryWorkflowService` for up to `workflow.query.timeout-ms` (default 3000). A shared group would let another engine consume the reply, and this caller would hit 504 even though a worker answered. Queries append nothing and take no shard lease, so any server may publish one. The group id is what pins the reply to the waiter. A publish failure is 503. No worker on `workflow.queries.<queue>` is 504.

**Follow-up.** The worker query group is `workflow.worker.query-consumer-group`, default `workflow-worker-queries`, and it is not per engine owner. Full history is on the query task, including for a parent parked on a running child.

### 9.45 What would you monitor first if you were on call, given only today's logs?

*Difficulty: medium* · *Type: scenario*

**Answer.** WARN `api key rejected` for a spike of `reason=rejected` or `missing`. ERROR `executor infrastructure failure` with `workflowId`, which means the append or the publish threw and the activity was not marked `FAILED`. `ShardOwnership` logs ERROR `shard renew failed` when a renew drops a shard, and WARN `shard owner crashed` from `crash()`. A workflow task past `workflow.workflow-task.timeout-ms` shows up as `WORKFLOW_TASK_TIMED_OUT` plus a retry, visible in `workflow_event`. None of those page anyone. Phase 11's list is the one the production doc would turn into counters. Until then the on-call tool is SQL plus those log keys.

### 9.46 Is this deployment production-ready?

*Difficulty: hard* · *Type: trade-off*

**Answer.** The implemented bar in Phase 22 is a bearer token with no default, TLS terminated at Caddy on localhost, and a runtime role that cannot create tables. History is still the source of truth, and the shard fence is tested with two engine contexts. The same document lists what a production system still does not have here: more than one Compose replica, Kafka authentication, namespaces, retention, archival, CI, and metrics. Demo passwords and `local-demo-key` are in the Compose file. The worker's Flyway history table is still writable by `worker_runtime`. Calling the laptop stack production-ready overclaims what shipped.

**Follow-up.** Workers do not call the HTTP API. Their network credential would be the Kafka principal in the SASL section, which is not turned on. Tests call the engine directly with `TestCredentials` and do not go through Caddy.
