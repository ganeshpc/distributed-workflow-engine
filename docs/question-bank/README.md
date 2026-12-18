# Question bank

509 interview questions about this repository, with short answers. Each answer names the class, table, property, migration, or file it relies on, so you can open the source and check it. The answers were checked against the code at the commit that added them. If code and an answer disagree, the code and [`docs/architecture.md`](../architecture.md) win. Fix the answer.

Read [`docs/final-architecture/`](../final-architecture/README.md) first if you have not run the system. Its [09-interview-qa.md](../final-architecture/09-interview-qa.md) is the short version of this bank. The questions here cover more topics and come at them from different angles.

## How to use it

- Each question has a tag line: `*Difficulty: easy | medium | hard*` and `*Type: concept | implementation | deep-dive | trade-off | scenario | internals*`.
- `**Answer.**` is what you say first. `**Follow-up.**` is what the interviewer asks when that first answer was tidy.
- Questions are numbered `N.k`, where `N` is the chapter number.
- Practice by reading the question aloud, answering, then checking. For a deep-dive question, open the class it names.
- Things `docs/production.md` lists as design-only (namespaces, retention, archival, CI, Kafka SASL, more than one Compose replica, Phase 11 metrics) are described as not implemented.

## Chapters

| # | Chapter | Questions | Covers |
|---|---|---|---|
| 1 | [Architecture and concepts](01-architecture-and-concepts.md) | 48 | Product shape, comparison with Temporal, event sourcing, workflow tasks, replay, timers, signals, queries, markers, children, cancel and terminate, visibility, shards, and the phase history |
| 2 | [Implementation deep dive](02-implementation-deep-dive.md) | 54 | Class-by-class walkthrough: admission, `WorkflowExecutor`, `CommandMatcher`, task tokens, sticky routing, pollers, `LinkedExecutions`, heartbeats, retries, the fence, the worker, and the SDK |
| 3 | [Spring Boot internals](03-spring-boot-internals.md) | 58 | Boot 4.1 setup, auto-configuration, `@Transactional` and `TransactionTemplate`, transaction synchronization, JPA and locking, Spring Kafka, filters, profiles, properties, executors, and tests |
| 4 | [Java and JVM internals](04-java-and-jvm-internals.md) | 48 | Java 21 features, the SDK thread pool and parking, the memory model, the LRU cache, the exception hierarchy, determinism hazards, Lombok, `Clock`, and bytecode checks |
| 5 | [Persistence and PostgreSQL](05-persistence-and-postgres.md) | 42 | Migrations V1–V15, the event table, indexes, JSONB, locks and lock order, the lease epoch in SQL, keyset pagination, database roles, HikariCP, and an append-only table over time |
| 6 | [Kafka and messaging](06-kafka-and-messaging.md) | 32 | Topics, transport versus truth, publish after commit, at-least-once delivery, per-owner consumer groups, redelivery, sticky queues, query replies, heartbeats, and why there is no outbox |
| 7 | [Distributed systems and failure](07-distributed-systems-and-failure.md) | 42 | Crash contract, fencing and split brain, leases, clocks, idempotency at each hop, sagas, consistency, and "what happens if…" scenarios |
| 8 | [Design patterns](08-design-patterns.md) | 45 | Patterns that are in the code and where, anti-patterns it avoids on purpose, and SOLID questions tied to classes |
| 9 | [Deployment, security, and operations](09-deployment-security-and-ops.md) | 46 | Compose, Caddy TLS, bearer keys, database roles, secrets, actuator, logging, the payload limit, shutdown, scaling out, and safe workflow-code upgrades |
| 10 | [Testing](10-testing.md) | 42 | Testcontainers, moving the `Clock`, blocked stubs, restart and two-context tests, replay tests, package rules, and what is not tested |
| 11 | [Trade-offs, scaling, and scenarios](11-tradeoffs-scaling-and-scenarios.md) | 52 | Open-ended design questions, bottlenecks, extensions, known caveats, and project-story questions |

Difficulty across the bank: 117 easy, 237 medium, 155 hard.
