# Production platform

Phase 22 puts the engine off an open laptop port. Three pieces are implemented: bearer authentication on `/api/v1/**`, TLS at a Compose edge proxy, and separate database roles. Namespaces, history retention and archival, a multi-replica Compose deployment, CI, Kafka authentication, and metrics are specified here and are not built. The point of this page is to explain each one the way you would in a system-design interview: the problem, the design, the trade-off, what fails, what Temporal does, and what this project does.

The code that is real:

| Piece | Where |
|---|---|
| Bearer check | `ApiKeyAuthFilter`, `workflow.auth.api-keys` |
| TLS edge | `docker/caddy/Caddyfile`, `scripts/generate-dev-certs.sh` |
| DB roles | `docker/postgres/init-*-roles.sh`, `db/engine-privileges.sql`, `db/worker-privileges.sql`, `V14__runtime_role_flyway_history.sql` |

Postgres history stays the source of truth. Kafka stays the carrier for tasks and results. Phase 21 shard leases are implemented and stay the rule for who may append and who may index visibility. `ShardOwnership.fence` is that check: a stale epoch writes zero events and no visibility task. `GET /api/v1/workflows` is under the same bearer prefix as every other `/api/v1` route.

## Authentication

**Problem.** Anyone who can open the HTTP port can admit a workflow, read its input, and replay an idempotency key. That input is customer data.

**Design.** Every path that is `/api/v1` or starts with `/api/v1/` requires `Authorization: Bearer <token>`. That includes the visibility list `GET /api/v1/workflows`. Accepted tokens are the comma-separated secret `WORKFLOW_AUTH_API_KEYS`. The packaged `application.yml` has no default token. An empty list aborts startup, so a forgotten secret fails closed. The filter hashes each configured token and the presented token with SHA-256 and compares the digests with `MessageDigest.isEqual`, always walking the whole list. Missing, malformed, and unknown tokens all return `401` and `{"error":"Unauthorized"}`, plus `WWW-Authenticate: Bearer` with no error detail. The header is never logged. A token in the query string is ignored, because query strings land in access logs. `/actuator/health` is outside the prefix so the proxy can probe the process. `/scalar` and `/v3/api-docs` are also outside it.

The prefix is the whole authorization boundary. Signals (`POST /api/v1/workflows/{id}/signals/{name}`), queries (`POST .../queries/{name}`), cancel, and terminate are under that prefix and use the same bearer token. The filter was not edited when those routes arrived.

Phase 22 tokens are full access. The denial writer can emit `{"error":"Forbidden"}` for a later check that accepts the credential and still refuses the operation. Nothing returns 403 today.

**Trade-off.** An API key is a shared secret. It is easy to configure and easy to leak. JWT would let us expire a token and carry a namespace claim without storing sessions, at the cost of a signing key, clock skew, and a validation library. OIDC is the step after we have users. The architecture note was "API key first; OIDC if we have users." This phase keeps the key.

**Failure.**

| Case | What happens |
|---|---|
| Secret unset | The process does not start. |
| Wrong or missing token | `401`, generic body. The log line is `path` and `reason` (`missing`, `malformed`, `rejected`). |
| Key rotated badly | Old callers get 401 until the new key is in the list. Overlap two keys during rotation, then remove the old one. |
| `env` actuator turned on | The key would be readable. Exposure stays `health` only. |
| Leaked key | The holder can admit and read every workflow this process serves. There is no per-namespace scope until that design lands. |

**Temporal.** The frontend is the only process clients talk to. Self-hosted Temporal commonly uses mTLS: the client certificate is the credential. Temporal Cloud and recent servers also accept an Authorization JWT, and an Authorizer plugin maps claims to a namespace and an API (`StartWorkflow`, `SignalWorkflow`, `QueryWorkflow`, …). Workers present their own credentials. Internal services (frontend, history, matching) use mTLS between themselves.

**This project.** One engine process speaks HTTP. The bearer key is the frontend authorizer's first cut. Workers do not call this API. Their credential is the Kafka one in the section below, which is not turned on. Tests call the engine directly with `TestCredentials` and do not go through the proxy.

## TLS at the edge

**Problem.** A bearer token on plain HTTP is visible to anything on the path. Terminating TLS inside the engine mixes certificate operations into the process that owns history.

**Design.** Caddy listens on `127.0.0.1:8443`, terminates TLS, and reverse-proxies to `engine:8080` on the Compose network. The engine port is not published. `scripts/generate-dev-certs.sh` writes a self-signed certificate for `localhost` into `docker/certs/`, which is gitignored. The key is mode 644 so the Caddy image user can read the mount. That is acceptable only for this local key. Compose does not publish port 80, and Caddy's automatic HTTPS is off, so a failed certificate does not fall back to cleartext.

**Trade-off.** The engine still speaks HTTP. The Compose network is trusted. That is one proxy and one certificate to operate. TLS inside the JVM would protect the hop from the proxy to the engine and would put key loading, ciphers, and renewal in the same process as the shard lease. We would do that, or use a mesh, when the engine and the proxy are on different hosts. We would not do it for a single-host Compose demo.

**Failure.**

| Case | What happens |
|---|---|
| Certificate missing or expired | Caddy does not serve the port. The engine can be healthy and still unreachable. That is fail-closed. |
| Client verifies the name | The certificate's SAN is `DNS:localhost` and `IP:127.0.0.1`. `curl -k` skips verification. `curl --cacert docker/certs/localhost.crt` checks it. |
| Proxy down, engine up | Clients have no published HTTP port to bypass the proxy. |
| Someone on the Compose network | They can send cleartext HTTP to `engine:8080`, including a stolen bearer token. The network is the trust boundary. |

**Temporal.** The frontend has its own TLS listener (`tls.frontend`). Internally, Temporal can require mutual TLS on every service-to-service RPC, so a process on the cluster network still has to present a certificate. There is no separate "dev proxy" in the server itself; operators terminate TLS at the frontend or at an ingress in front of it.

**This project.** Ingress-style termination, local certificate, engine unbound from the host. The reviewer checks this with Compose. `mvn test` never starts Caddy.

## Database credentials

**Problem.** One superuser in `application.yml` means a bug, a SQL injection, or a leaked config can `DROP` the history. Flyway and the running engine do different jobs and should not share that power.

**Design.** The Postgres image still creates a bootstrap superuser (`postgres` / `postgres` in Compose). That account exists so the data directory can be initialized. It is not in the engine or worker configuration.

Compose init then creates two login roles per database:

| Database | Migrator (Flyway) | Runtime (the process) |
|---|---|---|
| `workflow` | `workflow_migrator` | `workflow_runtime` |
| `worker` | `worker_migrator` | `worker_runtime` |

The migrator has `USAGE` and `CREATE` on schema `public`. The runtime has `USAGE` only, plus DML. `CONNECT` is revoked from `PUBLIC` and granted to those two roles. Neither role is a superuser.

`ALTER DEFAULT PRIVILEGES FOR ROLE workflow_migrator` grants `SELECT`, `INSERT`, `UPDATE`, `DELETE` on future tables, `USAGE`/`SELECT`/`UPDATE` on future sequences, and `EXECUTE` on future functions to the runtime role. The grant is in place before Flyway runs, so tables that migration creates are writable without editing this script. That includes `task_attempt` and `workflow_sticky` (`V7`), `workflow_timer` (`V9`), the child and continue-as-new columns on `workflow_instance` (`V11`), `visibility_task` and `workflow_visibility` (`V12`), `shard_lease` (`V13`), and `activity_retry` (`V15`). Column adds on a table the runtime role can already update, such as `cancel_requested` and `heartbeat_deadline_at`, are usable for the same reason. Flyway's current version is 15. The same default-privilege statement exists for the worker migrator.

Flyway creates `flyway_schema_history` as the migrator, so the default grant would include it. `V14` revokes that grant when `workflow_runtime` exists. Tests that never create the role skip the revoke. The worker schema is at version 3 (`activity_completion`, then `task_token`, then `error_type`). There is no worker migration that revokes `worker_runtime` on `flyway_schema_history`; that role can also DML the worker's Flyway history table. Tightening that is a one-statement worker migration when a phase next touches the worker schema.

Demo passwords are the role names (`workflow_runtime`, and so on). They are local-only. A volume created before this phase does not have the roles. Drop it with `docker compose down -v`.

**Trade-off.** Default privileges are broader than a table allowlist: the runtime role can change every table the migrator creates, including ones a later phase did not mean to expose. An allowlist breaks the moment V15 adds a table and nobody updates the grant. The default-privilege rule is the one that survives a merge with the other phases. The cost is that a leaked runtime password can rewrite history. It cannot `CREATE` or `DROP`.

**Failure.**

| Case | What happens |
|---|---|
| Flyway runs as the runtime role | Migration fails with permission denied. The schema stays at the last successful version. |
| Flyway runs as the bootstrap superuser | Tables are owned by `postgres`. The runtime role cannot write them, because the default privileges are `FOR ROLE workflow_migrator`. Compose sets `SPRING_FLYWAY_USER` so this does not happen. |
| Runtime password leaked | The caller can read and change rows. `CREATE TABLE` fails. |
| Migrator password leaked | The caller can change the schema. Rotate it without rotating the runtime password. |
| `V14` on a database with no runtime role | The `DO` block skips. Existing tests use the container superuser and stay valid. |

**Temporal.** Schema setup is a separate tool (`temporal-sql-tool` / `temporal-cassandra-tool`) run as a privileged user. The frontend, history, and matching services connect as a server user that can read and write the tables and cannot rebuild the schema. Visibility can use yet another user. We have two databases (engine history, worker attempt store) instead of Temporal's several services, and the same split inside each.

**This project.** `SPRING_DATASOURCE_*` is the runtime role. `SPRING_FLYWAY_*` is the migrator. Tests that are not the privilege test still use the Testcontainers superuser, so they do not depend on Compose. `RuntimeRolePrivilegeTest` and `WorkerRuntimeRolePrivilegeTest` create the roles, run Flyway as the migrator, and assert `CREATE TABLE` fails for the runtime role. The engine test also inserts, updates, and deletes `visibility_task`, `workflow_visibility`, `shard_lease`, `task_attempt`, `workflow_sticky`, `workflow_timer`, and `activity_retry` as `workflow_runtime`, and updates the child and continue-as-new columns.

## Deployment topology

```text
laptop client
    |  TLS, bearer token, 127.0.0.1:8443
    v
Caddy  ----HTTP---->  engine:8080     (not published)
                         |  runtime DML          |  Kafka plaintext (demo)
                         v                       v
                    Postgres workflow         Kafka
                    Flyway as migrator           ^
                                                 |  tasks / results
                                            worker process
                                                 |  runtime DML
                                                 v
                                            Postgres worker
                                            Flyway as worker_migrator
```

Host-side `mvn spring-boot:run` skips Caddy. The process listens on `127.0.0.1` only if you bind it that way; the default port is still 8080, and `/api/v1` still requires the bearer token. Point Flyway at the migrator and the datasource at the runtime role. Do not export `SPRING_FLYWAY_USER` into the shell you use for `mvn test`. Tests leave that variable unset and use the container superuser.

A second engine replica is not in this Compose file. The section below is how you would add one.

## Secrets

**Problem.** A demo password in git becomes a production password the moment someone copies the Compose file.

**Design.** Production injects `WORKFLOW_AUTH_API_KEYS`, `SPRING_DATASOURCE_PASSWORD`, `SPRING_FLYWAY_PASSWORD`, and the worker equivalents from a secret store (a cloud secret, a Kubernetes secret, or a local untracked env file). The image does not contain them. Compose values are explicitly local. API-key rotation is "add the new key to the comma list, restart, remove the old key, restart." Database rotation is "alter the role password, then restart the process that uses it." The migrator and the runtime role rotate independently.

**Trade-off.** Restart-to-pick-up-a-secret is simple and has a window where the old process still holds the old password in memory. A reload endpoint would avoid the restart and would be another place to leak the secret. We restart.

**Failure.** A secret in a command line is visible in `ps` and in shell history. Prefer an env file with mode 600 that the process supervisor loads. A secret in a log line is forever. The filter does not log the header. Actuator `env` stays off because it would print the bound property.

**Temporal.** Operators pass TLS certs and the database password through the server YAML, which is usually mounted from a secret rather than baked into the image. Frontend tokens are issued by an identity provider, so the server holds a verification key rather than every client secret.

**This project.** The server holds the raw API keys in the Spring environment, because a shared key has no issuer. The filter keeps only digests. The properties object still holds the raw text. Do not log the environment.

## Namespaces

**Not implemented.** One deployment is one tenant today. An idempotency key and a workflow id are global.

**Problem.** Two teams on one engine can read each other's input by guessing a key, and they cannot have different retention or different credentials.

**Design.** A namespace is a string name, the unit of isolation Temporal uses. We would add `namespace` on `workflow_instance` and copy it onto `workflow_event` (it is not part of replay). The idempotency unique key becomes `(namespace, idempotency_key)`. Workflow ids stay globally unique UUIDs so the shard map does not change; the API still takes the namespace so a key from namespace A cannot read namespace B. Each API key is bound to one namespace, or to an explicit list. A key presented for the wrong namespace is `403` with the generic body. Child workflows (Phase 19) default to the parent's namespace. Cross-namespace children would be a separate, explicit command.

We would not start with a database per namespace. One schema, one pool, the namespace column on every read and write. A database per namespace isolates a missed `WHERE` and multiplies connections, migrations, and shard leases. Row isolation first; a noisy tenant can move to its own database later without changing the API.

**Trade-off.** A forgotten predicate leaks rows. Reviews and a repository method that requires the namespace are the mitigation. Postgres row-level security would enforce the predicate even if a query forgets it, and it surprises ORMs. We would add RLS only if a review found a query that could not be forced through the namespace-aware repository.

**Failure.** A key with no namespace binding is a configuration error and should fail startup, the same way an empty key list does now. Deleting a namespace while executions are open has to be a two-step operation: refuse new admits, then delete only after retention has removed the closed ones. Deleting open history is data loss.

**Temporal.** The namespace is required on every frontend call. It carries retention, archival, a bad-binary list, search attributes, and (in a multi-cluster deployment) replication. Workflow ids are unique inside the namespace. Authorization is per namespace.

**This project.** The column, the key binding, and the `403` path are the work. Phase 22's filter is the place the namespace check would run, after the token matches and before the controller.

## History retention and archival

**Not implemented.** History in `workflow_event` grows for the life of the database. Closed executions stay queryable forever.

**Problem.** A completed ORDER is a few dozen rows. A long-lived workflow with signals (Phase 17) and continue-as-new (Phase 19) is not. Postgres becomes the archive, and a backup contains every customer payload ever admitted.

**Design.** Retention is a duration on the namespace, measured from the execution's close time (`completed_at` on the projection, which is PostgreSQL `now()` at the closing transaction). A sweeper on the shard owner deletes terminal executions older than that. Open executions (`PENDING`, `RUNNING`, `COMPENSATING`) are never eligible. The delete is one transaction per batch: `workflow_event`, `workflow_step`, `workflow_instance`. The shard fence runs first, so a stale owner cannot delete. `GET` of a removed id is `404`.

Archival, when enabled on the namespace, writes one sealed object per execution (history events in order, plus the closing projection) to object storage. The sweeper deletes a row only after that object's write is recorded on the execution. Archival off means the sweeper deletes when the age exceeds retention. That mode is a choice, and it throws the audit trail away.

Continue-as-new is the other lever: a workflow that would otherwise grow without bound closes itself and starts a fresh history. Retention then applies to the closed run. That is Phase 19's mechanism. Retention does not replace it.

**Trade-off.** Short retention keeps the primary small and makes "what happened last year?" a blob-store read, or impossible if archival is off. Long retention makes Postgres the archive and makes backups heavy. Temporal's default is short, with archival for the teams that need the trail.

**Failure.**

| Case | What happens |
|---|---|
| Sweeper uses the engine clock, and the clock jumps forward | It could delete executions that are not old. Use `completed_at` from the database. |
| Archival upload fails | The row stays. The next pass retries. Delete-before-ack is the data-loss bug; the order is upload, record, delete. |
| Upload succeeds, record fails | The blob is an orphan. The row remains. The next pass uploads again under the same key. |
| Owner crashes mid-batch | The transaction rolls back. The next owner continues. |
| Caller still has the workflow id | `GET` is 404. The archival store is the read path for that id, and it is a different API so a live `GET` does not silently change shape. |

**Temporal.** Namespace retention applies after the workflow closes. The history service deletes closed executions past retention. Archival is a namespace setting (history archival and visibility archival) to S3, GCS, or a filestore. An open workflow is not deleted for retention. Continue-as-new exists so a single run does not grow without a bound. A workflow that is still open past a workflow-execution timeout is a different timer, not retention.

**This project.** The sweeper belongs to the shard owner, because Phase 21 already says only that owner writes the execution. Archival is a side effect after the close transaction commits, never inside it. There is no XA with the blob store.

## More than one shard owner

**Not turned on in Compose.** The lease and the fence are implemented (Phase 21). `ShardOwnership` acquires `shard_lease`. `epoch` is the fencing token: it increments when a process acquires, steals, or releases a shard. `ShardOwnership.fence`, inside the append transaction, locks that row and appends only when this process still holds the epoch it acquired. A stale owner writes zero events and no visibility task. `VisibilityIndexer` drains `visibility_task` only for shards this process holds. Tests run two engine contexts against one Postgres. This Compose file still starts one engine. `replicas: 2` without disjoint `workflow.shard.prefer` ranges makes two processes fight for the same shards.

**Problem.** One engine process is one failure domain and one CPU. A crash waits out the lease before anybody else appends.

**Design.** Run N engine processes. Each has its own `workflow.shard.owner-id` (the default is a random id per process; do not share one). Each sets `workflow.shard.prefer` to a disjoint range, for example `0-7` and `8-15` when `workflow.shard.count` is 16. A process acquires a preferred shard as soon as it is free. It takes a non-preferred shard only after the lease is dead, which is the failover path. Kafka consumer groups already contain the owner id, so every process receives every result and only the lease holder appends. `GET` and an idempotent `POST` of an existing key are safe on any process. A new `POST` is served by a process that holds at least one shard: admission generates ids until the shard is one it holds. A process that holds nothing returns `503`, and the client tries another process.

The edge proxy can round-robin. Sticky sessions are not required. A `503` is the signal to retry another replica.

**Trade-off.** Static `prefer` ranges are not a membership ring. Adding a third process means editing the ranges. A ring (Temporal's shard controller) rebalances on membership changes and is more moving parts than this system has. Static ranges are the right cut until the cluster is large enough that hand-assigned ranges are the outage.

Compose stays at one replica so a laptop does not run two JVMs and so a reviewer does not have to reason about two logs. The mechanism they would turn up is the Phase 21 lease, not a new one.

**Failure.**

| Case | What happens |
|---|---|
| Two processes, empty `prefer` | Both want every shard. The lease still allows one owner. They thrash instead of splitting. Set disjoint ranges. |
| Two processes, same `owner-id` | The second does not adopt a live epoch. It appends only after the lease expires and it acquires `epoch + 1`. |
| Owner crashes | The row stays until `leased_until`. The survivor takes the shard, increments the epoch, and finishes the execution from history. In-flight appends from the corpse roll back. |
| Clock jumps | `leased_until` is the engine clock. A jump can drop a lease early or hold it too long. Run the processes on the same time source. The fence, not the clock, stops a split-brain write. |
| Graceful shutdown | The owner clears itself and increments the epoch, so a peer takes the shard without waiting out the lease. |

**Temporal.** History is sharded. One history host owns a shard. `rangeId` is the fencing token; a stale owner with a lower range id cannot append. A shard controller steals shards whose owner has missed heartbeats. Matching is a different service and is also sharded. Frontend is stateless and can be replicated freely. Our engine is frontend plus history in one process, so replicating it means replicating both, and the lease is what keeps the history half single-writer.

**This project.** `shard_lease.epoch` is the range id, and it is the token `ShardOwnership.fence` checks on every append. The `shard-lease-` thread renews the lease from the engine clock and is the heartbeat. There is no separate shard controller: each process tries to acquire on its own tick. That is enough for a fixed set of replicas. It is not a membership protocol. Visibility follows the same lease. The append transaction enqueues one `visibility_task` only after the fence succeeds, and only the holder of that shard applies the row.

## Kafka authentication

**Not implemented.** Compose Kafka is PLAINTEXT. Tests use a Testcontainers broker with no SASL. Turning SASL on in Compose would not be what `mvn test` runs, so it would be an untested fork of the broker config.

**Problem.** Anyone who can reach the broker can publish an `ActivityCompletion` or a `WorkflowTaskCompletion`. The engine fences the shard and ignores a result that is not the outstanding attempt. A forged result that *does* name the outstanding attempt is applied. That is a real side effect once activities stop being stubs.

**Design.** SASL/SCRAM (or mTLS) on the broker. The engine and the worker use different principals. Topics in this system, and the ACL each principal needs:

| Topic | Who produces | Who consumes |
|---|---|---|
| `workflow.tasks.<queue>` | Engine | Worker. ORDER's queue is `order-workflows`, so the topic is `workflow.tasks.order-workflows`. |
| `workflow.tasks.<sticky-queue>` | Engine | The worker that owns that sticky queue. The Compose worker's queue is `sticky-worker-1`, topic `workflow.tasks.sticky-worker-1`. A sticky queue is another workflow-task topic, not a second design. |
| `activity.tasks.<queue>` | Engine | Worker. ORDER's queue is `order-activities`, topic `activity.tasks.order-activities`. |
| `workflow.queries.<queue>` | Engine | Worker. Full history, not a sticky suffix. ORDER uses `workflow.queries.order-workflows`. The test type `TIMER_SIGNAL` uses `workflow.queries.timer-signal-workflows`. |
| `activity.heartbeats` | Worker | Engine. Keyed by the activity task token. |
| `activity.heartbeat.results` | Engine | Worker. The reply that says whether cancel was requested. |
| `workflow.task.results` | Worker | Engine. |
| `activity.results` | Worker | Engine. |
| `workflow.query.results` | Worker | Engine. One reply per query request. |

The worker can consume `workflow.tasks.<queue>`, `activity.tasks.<queue>`, and `workflow.queries.<queue>`, and produce `workflow.task.results`, `activity.results`, `activity.heartbeats`, and `workflow.query.results`. The worker cannot produce tasks. The engine can produce `workflow.tasks.<queue>` (including sticky queues), `activity.tasks.<queue>`, `workflow.queries.<queue>`, and `activity.heartbeat.results`, and consume `workflow.task.results`, `activity.results`, `activity.heartbeats`, and `workflow.query.results`. The engine cannot be the worker. Credentials come from the same secret store as the database passwords. A principal is not a superuser on the cluster.

**Trade-off.** SCRAM is a username and password: familiar, and another secret to rotate. mTLS is the same credential shape as Temporal's workers and is more work to issue. Either is enough. PLAINTEXT is the demo. The broker remains transport. It does not become the source of truth.

**Failure.** A worker credential that can also produce tasks can inject a workflow task the engine did not schedule. The decider would run it, and the engine would still only append a completion that names the outstanding task. The damage is wasted work and a confused worker, not a forked history, as long as the engine ignores non-outstanding completions. An engine credential that can produce results can complete an activity without the worker. ACLs are what stop that. A downed broker stalls tasks; the history still has the outstanding task, and the recovery scanner republishes it when the broker returns.

**Temporal.** Workers open a long-poll RPC to matching, with the same mTLS or JWT the frontend uses. There is no shared bus. A worker that cannot authenticate cannot poll. We keep Kafka because that was the Phase 5 decision, and we put the credential on the bus.

**This project.** Implement SASL when the activities stop being canned JSON, in the same change as the broker, the engine client, and the worker client. Until then the threat is local, and the shard fence is the check that is actually tested.

## Observability

**Not implemented beyond what earlier phases already log.** Actuator exposes `health` only. There is no Prometheus, Jaeger, or log stack in Compose. Phase 11 is the metrics phase. This section is the shape, so we do not invent a dashboard in the security phase.

**Problem.** "The workflow is stuck" is currently a SQL query and a log line. An auth failure is a warn line. A lease flap is a warn line. None of those page anyone.

**Design.** Keep `/actuator/health` unauthenticated for the proxy. Add, in Phase 11, counters and timers that do not include credentials or payloads:

- auth rejections, labeled by `reason` only
- appends, by event type, and append latency
- shard leases held by this process, and renew failures
- outstanding workflow tasks older than their deadline
- activity results discarded because the attempt was no longer `RUNNING`

Logs stay key=value with `workflowId`, `type`, `step`, `attempt`, `status`, `version`. No `input_json` at INFO. No `Authorization` header. A trace, when one exists, has one span per append transaction and the workflow id as baggage. The edge proxy access log records the path and the status, not the bearer token.

**Trade-off.** Metrics on the engine are enough while the engine is one process. Temporal's matching and history latencies are separate signals because they are separate services. We would split the metric names the day we split the process, not before.

**Failure.** A health check that requires the database will mark the process down when Postgres blips, and the proxy will stop sending it traffic, which is what we want for admits. A health check that only checks the JVM will keep sending traffic into a process that cannot append. The current check is the Spring health endpoint, which includes the database when the datasource health indicator is on. A lease that this process does not hold is not a health failure: another replica may hold it. Do not fail the pod because `prefer` shards are owned elsewhere.

**Temporal.** Server metrics cover persistence latency, shard lock latency, and poll rates. SDKs emit workflow and activity metrics. The Web UI reads visibility. We have `GET` of one projection, the Phase 20 visibility list, and health. The UI is not this phase.

## CI

**Not implemented.** The gate is `mvn test` on a laptop, with Testcontainers.

**Problem.** A phase merged because the author ran the tests is a phase that might not run on the next machine. Parallel worktrees already share a Docker daemon. CI is the place that runs the suite on a clean checkout.

**Design.** One required job on every pull request: checkout, set up JDK 21, run `mvn test`. Docker is available for Testcontainers. The job does not run `docker compose` (host ports, the TLS proxy, and demo secrets are a reviewer checkpoint). The job does not run `mvn install` or `mvn deploy`. Cache the Maven repository by the hash of the POMs. A second, optional job runs `mvn -q -DskipTests package` so the engine and worker jars still build. Fail the job on a test failure, an error, or a compile failure. Do not print the environment. There are no production secrets in this job.

**Trade-off.** The full suite is slow (Postgres and Kafka containers per test class). Sharding the suite across jobs cuts wall time and makes a failure harder to reproduce. Start with one job. Split when it is the thing people skip.

**Failure.** Docker-in-Docker that cannot see the host socket makes Testcontainers fail at startup. That is a red build, not a skip. A flaky timing assertion gets fixed with a longer poll timeout, not with a retry of the whole suite. A job that `mvn install`s `0.1.0-SNAPSHOT` into a shared cache races the other phases. This repository already forbids that.

**Temporal.** Temporal's own CI runs the server test suite and the integration tests against real databases. We are smaller. The same rule applies: the tests that talk to Postgres talk to Postgres, not a mock. This phase's privilege test is one of those, and it belongs in that job unchanged.

## What stays out

A Kubernetes operator, a service mesh, and a visual designer are still out. Multi-cluster replication, Temporal's global namespaces, is a different project. Phase 22 does not set Compose `replicas` above 1. It does not add a second web framework. It does not put a secret in `engine-api`.
