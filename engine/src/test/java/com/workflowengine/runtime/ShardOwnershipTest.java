package com.workflowengine.runtime;

import com.workflowengine.WorkflowEngineApplication;
import com.workflowengine.api.StartWorkflowCommand;
import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.api.activity.ActivityCompletion;
import com.workflowengine.application.AdmissionResult;
import com.workflowengine.application.StartWorkflowService;
import com.workflowengine.history.WorkflowEventEntity;
import com.workflowengine.history.WorkflowHistory;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import com.workflowengine.persistence.WorkflowInstanceRepository;
import com.workflowengine.shard.ShardNotOwnedException;
import com.workflowengine.shard.ShardOwnership;
import com.workflowengine.support.AdjustableClock;
import com.workflowengine.visibility.VisibilityIndexer;
import com.workflowengine.visibility.VisibilityTaskEntity;
import com.workflowengine.visibility.VisibilityTaskRepository;
import com.workflowengine.visibility.WorkflowVisibilityRepository;
import com.workflowengine.web.ErrorResponse;
import com.workflowengine.web.RestExceptionHandler;
import com.workflowengine.support.KafkaWorkers;
import com.workflowengine.support.WorkflowAwait;
import com.workflowengine.worker.activity.ActivityBlockHook;
import com.workflowengine.worker.activity.CreateOrderActivity;
import com.workflowengine.worker.activity.StubInvocationCounters;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Two history servers, one Postgres and one Kafka, under Phase 21 shard leases.
 *
 * <p>Proves one owner per shard, gap-free history appended only by that owner,
 * a stale epoch appending nothing, takeover after the engine clock passes
 * {@code leased_until}, immediate release on shutdown, and rejection of a new
 * key when this process holds no shard. Does not sleep for the lease.
 */
class ShardOwnershipTest {

    private static final Instant START = Instant.parse("2026-06-01T00:00:00Z");
    private static final AdjustableClock CLOCK = new AdjustableClock(START);
    private static final Duration LEASE = Duration.ofSeconds(60);
    private static final Duration WAIT = Duration.ofSeconds(60);

    private static PostgreSQLContainer postgres;
    private static KafkaContainer kafka;
    private static ConfigurableApplicationContext worker;

    @BeforeAll
    static void startInfra() {
        kafka = KafkaWorkers.newContainer();
        kafka.start();
        worker = KafkaWorkers.startWorker(kafka);
        postgres = new PostgreSQLContainer("postgres:16")
                .waitingFor(new WaitAllStrategy()
                        .withStrategy(Wait.forLogMessage(
                                ".*database system is ready to accept connections.*\\s", 2))
                        .withStrategy(Wait.forListeningPort())
                        .withStartupTimeout(Duration.ofSeconds(90)));
        postgres.start();
    }

    @AfterAll
    static void stopInfra() {
        if (worker != null) {
            worker.close();
        }
        if (kafka != null) {
            kafka.close();
        }
        if (postgres != null) {
            postgres.close();
        }
    }

    @BeforeEach
    void resetStubs() {
        ActivityBlockHook.clear();
        StubInvocationCounters.reset();
        clearLeases();
    }

    @AfterEach
    void releaseHooks() {
        ActivityBlockHook.clear();
    }

    @Test
    void eachShardHasOneOwnerAndOnlyThatOwnerAppends() {
        ConfigurableApplicationContext engineA = start("engine-a", "0-7", 1000);
        ConfigurableApplicationContext engineB = start("engine-b", "8-15", 1000);
        try {
            ShardOwnership ownershipA = engineA.getBean(ShardOwnership.class);
            ShardOwnership ownershipB = engineB.getBean(ShardOwnership.class);
            assertThat(ownershipA.heldShards()).containsExactlyInAnyOrderElementsOf(range(0, 8));
            assertThat(ownershipB.heldShards()).containsExactlyInAnyOrderElementsOf(range(8, 16));
            Map<Integer, LeaseRow> leases = readLeases();
            assertThat(leases).hasSize(16);
            for (int shard = 0; shard < 16; shard++) {
                LeaseRow row = leases.get(shard);
                assertThat(row).isNotNull();
                String owner = shard < 8 ? ownershipA.ownerId() : ownershipB.ownerId();
                assertThat(row.owner()).isEqualTo(owner);
            }

            UUID onA = complete(engineA, "shard-a-");
            UUID onB = complete(engineB, "shard-b-");
            assertOwnedOnlyBy(engineA, engineB, onA, ownershipA.ownerId());
            assertOwnedOnlyBy(engineB, engineA, onB, ownershipB.ownerId());

            String key = engineA.getBean(WorkflowInstanceRepository.class)
                    .findById(onA).orElseThrow().getIdempotencyKey();
            int events = engineA.getBean(WorkflowHistory.class).read(onA).size();
            AdmissionResult replay = engineB.getBean(StartWorkflowService.class).start(
                    new StartWorkflowCommand("ORDER", key, "{\"customerId\":\"cust-9\"}"));
            assertThat(replay.created()).isFalse();
            assertThat(replay.snapshot().id()).isEqualTo(onA);
            assertThat(engineB.getBean(WorkflowHistory.class).read(onA)).hasSize(events);
        } finally {
            engineB.close();
            engineA.close();
        }
    }

    @Test
    void idempotentPostWithNoHeldShardReturnsTheExistingExecution() {
        ConfigurableApplicationContext owner = start("engine-only", "", 1000);
        try {
            String key = "held-none-" + UUID.randomUUID();
            AdmissionResult created = owner.getBean(StartWorkflowService.class).start(
                    new StartWorkflowCommand("ORDER", key, "{\"customerId\":\"cust-9\"}"));
            assertThat(created.created()).isTrue();
            UUID workflowId = created.snapshot().id();

            ConfigurableApplicationContext idle = start("engine-idle", "0", 1000);
            try {
                ShardOwnership idleOwnership = idle.getBean(ShardOwnership.class);
                assertThat(idleOwnership.heldShards()).isEmpty();
                int before = owner.getBean(WorkflowHistory.class).read(workflowId).size();
                AdmissionResult replay = idle.getBean(StartWorkflowService.class).start(
                        new StartWorkflowCommand("ORDER", key, "{\"customerId\":\"cust-9\"}"));
                assertThat(replay.created()).isFalse();
                assertThat(replay.snapshot().id()).isEqualTo(workflowId);
                List<WorkflowEventEntity> events = owner.getBean(WorkflowHistory.class).read(workflowId);
                assertThat(events.size()).isGreaterThanOrEqualTo(before);
                assertThat(events).allMatch(event -> owner.getBean(ShardOwnership.class).ownerId().equals(event.getOwnerId()));
                assertThatThrownBy(() -> idle.getBean(StartWorkflowService.class).start(
                        new StartWorkflowCommand("ORDER", "missing-" + UUID.randomUUID(), "{\"customerId\":\"cust-9\"}")))
                        .isInstanceOf(ShardNotOwnedException.class);
                ResponseEntity<ErrorResponse> rejected = new RestExceptionHandler()
                        .shardUnavailable(new ShardNotOwnedException("shard 0 is not held"));
                assertThat(rejected.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
                assertThat(rejected.getBody()).isEqualTo(new ErrorResponse("Service Unavailable"));
            } finally {
                idle.close();
            }
        } finally {
            owner.close();
        }
    }

    @Test
    void secondProcessWithTheSameOwnerIdDoesNotAdoptALiveEpoch() {
        ConfigurableApplicationContext first = start("engine-same", "0-7", 1000);
        try {
            assertThat(first.getBean(ShardOwnership.class).heldShards())
                    .containsExactlyInAnyOrderElementsOf(range(0, 8));
            ConfigurableApplicationContext second = start("engine-same", "0-7", 1000);
            try {
                assertThat(second.getBean(ShardOwnership.class).heldShards()).isEmpty();
                assertThat(first.getBean(ShardOwnership.class).heldShards())
                        .containsExactlyInAnyOrderElementsOf(range(0, 8));
                String ownerId = first.getBean(ShardOwnership.class).ownerId();
                assertThat(second.getEnvironment().getProperty("spring.kafka.consumer.group-id"))
                        .isEqualTo("workflow-engine-" + ownerId);
                assertThat(second.getEnvironment().getProperty("workflow.dispatch.workflow-task-results-group"))
                        .isEqualTo("workflow-engine-workflow-tasks-" + ownerId);
            } finally {
                second.close();
            }
        } finally {
            first.close();
        }
    }

    @Test
    void defaultOwnerIdIsTheSuffixOfBothKafkaGroups() {
        SpringApplicationBuilder builder = new SpringApplicationBuilder(WorkflowEngineApplication.class)
                .web(WebApplicationType.NONE)
                .initializers(applicationContext -> {
                    GenericApplicationContext generic = (GenericApplicationContext) applicationContext;
                    generic.registerBean("clock", Clock.class, () -> CLOCK);
                });
        ConfigurableApplicationContext engine = builder.run(
                "--spring.datasource.url=" + postgres.getJdbcUrl(),
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword(),
                "--spring.datasource.driver-class-name=org.postgresql.Driver",
                "--spring.jpa.hibernate.ddl-auto=none",
                "--spring.flyway.enabled=true",
                "--spring.jmx.enabled=false",
                "--workflow.shard.lease-ms=" + LEASE.toMillis(),
                "--workflow.shard.renew-interval-ms=1000",
                "--workflow.recovery.interval-ms=600000",
                "--workflow.timeout.interval-ms=600000",
                KafkaWorkers.bootstrapArg(kafka)
        );
        try {
            String ownerId = engine.getBean(ShardOwnership.class).ownerId();
            assertThat(ownerId).isNotBlank();
            assertThat(engine.getEnvironment().getProperty("workflow.shard.owner-id")).isEqualTo(ownerId);
            assertThat(engine.getEnvironment().getProperty("spring.kafka.consumer.group-id"))
                    .isEqualTo("workflow-engine-" + ownerId);
            assertThat(engine.getEnvironment().getProperty("workflow.dispatch.workflow-task-results-group"))
                    .isEqualTo("workflow-engine-workflow-tasks-" + ownerId);
        } finally {
            engine.close();
        }
    }

    @Test
    void staleEpochAppendsNothing() throws Exception {
        ActivityBlockHook.install(CreateOrderActivity.NAME);
        ConfigurableApplicationContext engine = start("engine-fence", "", 50_000, 600_000);
        try {
            engine.getBean(ShardOwnership.class).pauseRenewal();
            StartWorkflowService start = engine.getBean(StartWorkflowService.class);
            WorkflowInstanceRepository instances = engine.getBean(WorkflowInstanceRepository.class);
            WorkflowHistory history = engine.getBean(WorkflowHistory.class);
            ShardOwnership ownership = engine.getBean(ShardOwnership.class);
            WorkflowExecutor executor = engine.getBean(WorkflowExecutor.class);
            AdmissionResult admission = start.start(new StartWorkflowCommand(
                    "ORDER", "fence-" + UUID.randomUUID(), "{\"customerId\":\"cust-9\"}"));
            UUID workflowId = admission.snapshot().id();
            assertThat(ActivityBlockHook.awaitBlocked(CreateOrderActivity.NAME, WAIT)).isTrue();

            WorkflowInstanceEntity running = instances.findById(workflowId).orElseThrow();
            assertThat(running.getStatus()).isEqualTo(WorkflowStatus.RUNNING);
            int shard = running.getShardId();
            int before = history.read(workflowId).size();
            long version = running.getVersion();
            ownership.pauseRenewal();
            steal(shard);

            executor.onActivityResult(new ActivityCompletion(
                    workflowId, CreateOrderActivity.NAME, 1, true, "{\"stub\":true}", null));

            WorkflowInstanceEntity after = instances.findById(workflowId).orElseThrow();
            List<WorkflowEventEntity> events = history.read(workflowId);
            assertThat(events).hasSize(before);
            assertThat(after.getVersion()).isEqualTo(version);
            assertThat(events).allMatch(event -> ownership.ownerId().equals(event.getOwnerId()));
            assertThat(events).noneMatch(event -> "usurper".equals(event.getOwnerId()));
            assertThat(ownership.holds(shard)).isFalse();
            long maxEvent = events.stream().mapToLong(WorkflowEventEntity::getEventId).max().orElse(0);
            assertThat(engine.getBean(VisibilityTaskRepository.class).findByWorkflowId(workflowId))
                    .allSatisfy(task -> assertThat(task.getEventId()).isLessThanOrEqualTo(maxEvent));
            engine.getBean(WorkflowVisibilityRepository.class).findById(workflowId).ifPresent(row ->
                    assertThat(row.getLastEventId()).isLessThanOrEqualTo(maxEvent));

            free(shard);
            ownership.resumeRenewal();
            ownership.leaseTick();
            assertThat(ownership.holds(shard)).isTrue();
            ActivityBlockHook.release(CreateOrderActivity.NAME);
            WorkflowInstanceEntity done = WorkflowAwait.awaitTerminal(instances, workflowId, WAIT);
            assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        } finally {
            engine.close();
        }
    }

    @Test
    void crashedOwnerLosesShardsAfterLeaseExpiryAndSurvivorFinishes() throws Exception {
        ActivityBlockHook.install(CreateOrderActivity.NAME);
        ConfigurableApplicationContext engineA = start("engine-crash-a", "0-7", 200);
        ConfigurableApplicationContext engineB = start("engine-crash-b", "8-15", 200);
        try {
            ShardOwnership ownershipA = engineA.getBean(ShardOwnership.class);
            ShardOwnership ownershipB = engineB.getBean(ShardOwnership.class);
            WorkflowHistory history = engineA.getBean(WorkflowHistory.class);
            AdmissionResult admission = engineA.getBean(StartWorkflowService.class).start(new StartWorkflowCommand(
                    "ORDER", "crash-" + UUID.randomUUID(), "{\"customerId\":\"cust-9\"}"));
            UUID workflowId = admission.snapshot().id();
            assertThat(ActivityBlockHook.awaitBlocked(CreateOrderActivity.NAME, WAIT)).isTrue();
            int shard = ownershipA.shardOf(workflowId);
            assertThat(ownershipA.heldShards()).contains(shard);
            long prefixed = history.read(workflowId).stream()
                    .mapToLong(WorkflowEventEntity::getEventId).max().orElse(0);

            ownershipA.crash();
            CLOCK.advance(LEASE.plusSeconds(1));
            awaitHolds(ownershipB, shard);

            ActivityBlockHook.release(CreateOrderActivity.NAME);
            WorkflowInstanceEntity done = WorkflowAwait.awaitTerminal(
                    engineB.getBean(WorkflowInstanceRepository.class), workflowId, WAIT);
            assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
            assertThat(done.getVersion()).isEqualTo(11);
            List<WorkflowEventEntity> events = engineB.getBean(WorkflowHistory.class).read(workflowId);
            assertGapFree(events);
            assertThat(events).filteredOn(event -> event.getEventId() <= prefixed)
                    .allMatch(event -> ownershipA.ownerId().equals(event.getOwnerId()));
            assertThat(events).filteredOn(event -> event.getEventId() > prefixed)
                    .isNotEmpty()
                    .allMatch(event -> ownershipB.ownerId().equals(event.getOwnerId()));
        } finally {
            engineA.close();
            engineB.close();
        }
    }

    @Test
    void inFlightRenewThatSeesCrashDoesNotExtendTheLease() {
        AtomicReference<Runnable> hook = new AtomicReference<>();
        Clock clock = new Clock() {
            @Override
            public ZoneId getZone() {
                return CLOCK.getZone();
            }

            @Override
            public Clock withZone(ZoneId zone) {
                return CLOCK.withZone(zone);
            }

            @Override
            public Instant instant() {
                Runnable armed = hook.getAndSet(null);
                if (armed != null) {
                    armed.run();
                }
                return CLOCK.instant();
            }
        };
        ConfigurableApplicationContext owner = start("engine-renew-crash", "", 50_000, 600_000, clock);
        try {
            ShardOwnership ownership = owner.getBean(ShardOwnership.class);
            ownership.pauseRenewal();
            Map<Integer, Instant> before = readDeadlines();
            assertThat(before).hasSize(16);
            hook.set(() -> {
                ownership.crash();
                CLOCK.advance(LEASE.plusSeconds(1));
            });
            ownership.resumeRenewal();
            ownership.leaseTick();
            assertThat(hook.get()).isNull();
            assertThat(ownership.heldShards()).isEmpty();
            assertThat(readDeadlines()).isEqualTo(before);
            ConfigurableApplicationContext peer = start("engine-renew-peer", "", 50_000);
            try {
                assertThat(peer.getBean(ShardOwnership.class).heldShards())
                        .containsExactlyInAnyOrderElementsOf(range(0, 16));
            } finally {
                peer.close();
            }
        } finally {
            owner.close();
        }
    }

    @Test
    void gracefulShutdownReleasesShardsImmediately() {
        ConfigurableApplicationContext engineA = start("engine-stop-a", "0-7", 200);
        ConfigurableApplicationContext engineB = start("engine-stop-b", "8-15", 200);
        try {
            ShardOwnership ownershipA = engineA.getBean(ShardOwnership.class);
            ShardOwnership ownershipB = engineB.getBean(ShardOwnership.class);
            Set<Integer> released = ownershipA.heldShards();
            assertThat(released).containsExactlyInAnyOrderElementsOf(range(0, 8));
            ownershipB.pauseRenewal();
            Map<Integer, LeaseRow> before = readLeases();

            engineA.close();
            engineA = null;

            Map<Integer, LeaseRow> after = readLeases();
            for (int shard : released) {
                assertThat(after.get(shard).owner()).isNull();
                assertThat(after.get(shard).epoch()).isEqualTo(before.get(shard).epoch() + 1);
            }
            ownershipB.resumeRenewal();
            ownershipB.leaseTick();
            assertThat(ownershipB.heldShards()).containsAll(released);
        } finally {
            if (engineA != null) {
                engineA.close();
            }
            engineB.close();
        }
    }

    /**
     * Two engines index only the visibility tasks for shards they hold.
     *
     * <p>The schedule is off. Each {@link VisibilityIndexer#drain} is explicit,
     * so a task left queued was not taken by the other server.
     */
    @Test
    void eachServerIndexesOnlyVisibilityTasksForShardsItHolds() {
        ActivityBlockHook.install(CreateOrderActivity.NAME);
        ConfigurableApplicationContext engineA = null;
        ConfigurableApplicationContext engineB = null;
        try {
            engineA = start("vis-a", "0-7", 1000, 600_000, CLOCK, false);
            engineB = start("vis-b", "8-15", 1000, 600_000, CLOCK, false);
            UUID onA = admitted(engineA, "vis-shard-a-");
            UUID onB = admitted(engineB, "vis-shard-b-");
            int shardA = engineA.getBean(ShardOwnership.class).shardOf(onA);
            int shardB = engineB.getBean(ShardOwnership.class).shardOf(onB);
            assertThat(shardA).isBetween(0, 7);
            assertThat(shardB).isBetween(8, 15);

            VisibilityTaskRepository tasks = engineA.getBean(VisibilityTaskRepository.class);
            WorkflowHistory historyA = engineA.getBean(WorkflowHistory.class);
            assertShardTasks(tasks, historyA, onA, shardA);
            assertShardTasks(tasks, engineB.getBean(WorkflowHistory.class), onB, shardB);

            engineA.getBean(VisibilityIndexer.class).drain();
            WorkflowVisibilityRepository visibility = engineA.getBean(WorkflowVisibilityRepository.class);
            assertThat(visibility.existsById(onA)).isTrue();
            assertThat(visibility.existsById(onB)).isFalse();
            assertThat(tasks.findByWorkflowId(onB)).isNotEmpty()
                    .allMatch(task -> task.getShardId() == shardB);

            engineB.getBean(VisibilityIndexer.class).drain();
            assertThat(visibility.existsById(onB)).isTrue();
            assertThat(visibility.findById(onA).orElseThrow().getLastEventId()).isPositive();
            assertThat(visibility.findById(onB).orElseThrow().getLastEventId()).isPositive();
        } finally {
            ActivityBlockHook.clear();
            if (engineB != null) {
                engineB.close();
            }
            if (engineA != null) {
                engineA.close();
            }
        }
    }

    /**
     * Admits on {@code engine} and returns the new id. The admit snapshot stays at version 0.
     *
     * @param engine server that holds the new execution's shard
     * @param keyPrefix idempotency key prefix
     * @return execution id
     */
    private static UUID admitted(ConfigurableApplicationContext engine, String keyPrefix) {
        AdmissionResult admission = engine.getBean(StartWorkflowService.class).start(
                new StartWorkflowCommand("ORDER", keyPrefix + UUID.randomUUID(), "{\"customerId\":\"cust-9\"}"));
        assertThat(admission.created()).isTrue();
        assertThat(admission.snapshot().version()).isZero();
        return admission.snapshot().id();
    }

    /**
     * The latest history event has a queued visibility task on {@code shard}.
     * That task was written in the append transaction, which fenced first.
     *
     * @param tasks shared visibility queue
     * @param history history of the server that appended
     * @param workflowId execution id
     * @param shard shard stored on the execution
     */
    private static void assertShardTasks(
            VisibilityTaskRepository tasks,
            WorkflowHistory history,
            UUID workflowId,
            int shard
    ) {
        long maxEvent = history.read(workflowId).stream()
                .mapToLong(WorkflowEventEntity::getEventId).max().orElse(0);
        assertThat(maxEvent).isPositive();
        List<VisibilityTaskEntity> queued = tasks.findByWorkflowId(workflowId);
        assertThat(queued).isNotEmpty().allMatch(task -> task.getShardId() == shard);
        assertThat(queued).anyMatch(task -> task.getEventId() == maxEvent);
    }

    /**
     * Admits on {@code engine} and waits until the execution completes.
     *
     * @param engine server that should own the new execution
     * @param keyPrefix idempotency key prefix
     * @return completed execution id
     */
    private static UUID complete(ConfigurableApplicationContext engine, String keyPrefix) {
        String key = keyPrefix + UUID.randomUUID();
        AdmissionResult admission = engine.getBean(StartWorkflowService.class).start(
                new StartWorkflowCommand("ORDER", key, "{\"customerId\":\"cust-9\"}"));
        assertThat(admission.created()).isTrue();
        UUID workflowId = admission.snapshot().id();
        WorkflowInstanceEntity done = WorkflowAwait.awaitTerminal(
                engine.getBean(WorkflowInstanceRepository.class), workflowId, WAIT);
        assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(done.getVersion()).isEqualTo(11);
        return workflowId;
    }

    /**
     * Asserts {@code workflowId} was appended only by {@code ownerId}, with no gaps.
     *
     * @param owner server that holds the shard
     * @param other server that must not have appended
     * @param workflowId execution id
     * @param ownerId expected {@code workflow_event.owner_id}
     */
    private static void assertOwnedOnlyBy(
            ConfigurableApplicationContext owner,
            ConfigurableApplicationContext other,
            UUID workflowId,
            String ownerId
    ) {
        ShardOwnership ownership = owner.getBean(ShardOwnership.class);
        ShardOwnership otherOwnership = other.getBean(ShardOwnership.class);
        WorkflowInstanceEntity row = owner.getBean(WorkflowInstanceRepository.class)
                .findById(workflowId).orElseThrow();
        int shard = row.getShardId();
        assertThat(shard).isEqualTo(ownership.shardOf(workflowId));
        assertThat(ownership.heldShards()).contains(shard);
        assertThat(otherOwnership.heldShards()).doesNotContain(shard);
        List<WorkflowEventEntity> events = owner.getBean(WorkflowHistory.class).read(workflowId);
        assertGapFree(events);
        assertThat(events).isNotEmpty();
        assertThat(events).allMatch(event -> ownerId.equals(event.getOwnerId()));
    }

    private static void assertGapFree(List<WorkflowEventEntity> events) {
        for (int i = 0; i < events.size(); i++) {
            assertThat(events.get(i).getEventId()).isEqualTo(i + 1L);
        }
    }

    private static void awaitHolds(ShardOwnership ownership, int shard) {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            if (ownership.holds(shard)) {
                return;
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted waiting for shard " + shard, ex);
            }
        }
        throw new AssertionError("shard " + shard + " was not acquired; held=" + ownership.heldShards());
    }

    private static Set<Integer> range(int fromInclusive, int toExclusive) {
        Set<Integer> ids = new HashSet<>();
        for (int shard = fromInclusive; shard < toExclusive; shard++) {
            ids.add(shard);
        }
        return ids;
    }

    /**
     * Drops lease rows so one test's released shards are not taken by the next
     * test's first server. The table is absent until the first engine migrates.
     */
    private static void clearLeases() {
        try (Connection connection = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
             Statement statement = connection.createStatement()) {
            statement.execute("DELETE FROM shard_lease");
        } catch (SQLException ex) {
            if (!"42P01".equals(ex.getSQLState())) {
                throw new IllegalStateException("could not clear shard_lease", ex);
            }
        }
    }

    private static Map<Integer, LeaseRow> readLeases() {
        Map<Integer, LeaseRow> rows = new HashMap<>();
        try (Connection connection = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(
                     "SELECT shard_id, owner_id, epoch FROM shard_lease ORDER BY shard_id")) {
            while (result.next()) {
                rows.put(result.getInt("shard_id"),
                        new LeaseRow(result.getString("owner_id"), result.getLong("epoch")));
            }
        } catch (Exception ex) {
            throw new IllegalStateException("could not read shard_lease", ex);
        }
        return rows;
    }

    private static Map<Integer, Instant> readDeadlines() {
        Map<Integer, Instant> rows = new HashMap<>();
        try (Connection connection = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(
                     "SELECT shard_id, leased_until FROM shard_lease ORDER BY shard_id")) {
            while (result.next()) {
                rows.put(result.getInt("shard_id"), result.getTimestamp("leased_until").toInstant());
            }
        } catch (Exception ex) {
            throw new IllegalStateException("could not read shard deadlines", ex);
        }
        return rows;
    }

    private static void steal(int shard) {
        updateLease(shard, """
                UPDATE shard_lease
                   SET owner_id = 'usurper',
                       epoch = epoch + 1,
                       leased_until = TIMESTAMP WITH TIME ZONE '2099-01-01 00:00:00+00'
                 WHERE shard_id = ?
                """);
    }

    private static void free(int shard) {
        updateLease(shard, """
                UPDATE shard_lease
                   SET owner_id = NULL,
                       leased_until = TIMESTAMP WITH TIME ZONE '2000-01-01 00:00:00+00'
                 WHERE shard_id = ?
                """);
    }

    private static void updateLease(int shard, String sql) {
        try (Connection connection = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setInt(1, shard);
            assertThat(statement.executeUpdate()).isEqualTo(1);
        } catch (Exception ex) {
            throw new IllegalStateException("could not update shard " + shard, ex);
        }
    }

    private static ConfigurableApplicationContext start(String ownerId, String prefer, long renewMs) {
        return start(ownerId, prefer, renewMs, 200);
    }

    /**
     * Starts one engine against the shared Postgres, Kafka, and clock.
     *
     * @param ownerId lease owner id and Kafka client id
     * @param prefer shard list, or blank for every shard
     * @param renewMs lease renew delay
     * @param scanMs recovery and timeout scan delay
     * @return running context; the caller closes it
     */
    private static ConfigurableApplicationContext start(String ownerId, String prefer, long renewMs, long scanMs) {
        return start(ownerId, prefer, renewMs, scanMs, CLOCK);
    }

    /**
     * Starts one engine on {@code clock}. The other overload uses the shared clock.
     *
     * @param ownerId lease owner id and Kafka client id
     * @param prefer shard list, or blank for every shard
     * @param renewMs lease renew delay
     * @param scanMs recovery and timeout scan delay
     * @param clock engine clock bean
     * @return running context; the caller closes it
     */
    private static ConfigurableApplicationContext start(
            String ownerId, String prefer, long renewMs, long scanMs, Clock clock) {
        return start(ownerId, prefer, renewMs, scanMs, clock, true);
    }

    /**
     * Starts one engine on {@code clock}. {@code visibilityEnabled} false leaves
     * the queue for an explicit {@link VisibilityIndexer#drain}.
     *
     * @param ownerId lease owner id and Kafka client id
     * @param prefer shard list, or blank for every shard
     * @param renewMs lease renew delay
     * @param scanMs recovery and timeout scan delay
     * @param clock engine clock bean
     * @param visibilityEnabled when false, the indexer schedule does not drain
     * @return running context; the caller closes it
     */
    private static ConfigurableApplicationContext start(
            String ownerId, String prefer, long renewMs, long scanMs, Clock clock, boolean visibilityEnabled) {
        SpringApplicationBuilder builder = new SpringApplicationBuilder(WorkflowEngineApplication.class)
                .web(WebApplicationType.NONE)
                .initializers(applicationContext -> {
                    GenericApplicationContext generic = (GenericApplicationContext) applicationContext;
                    generic.registerBean("clock", Clock.class, () -> clock);
                });
        return builder.run(
                "--spring.datasource.url=" + postgres.getJdbcUrl(),
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword(),
                "--spring.datasource.driver-class-name=org.postgresql.Driver",
                "--spring.jpa.hibernate.ddl-auto=none",
                "--spring.flyway.enabled=true",
                "--spring.jmx.enabled=false",
                "--spring.kafka.consumer.client-id=" + ownerId,
                "--workflow.shard.count=16",
                "--workflow.shard.owner-id=" + ownerId,
                "--workflow.shard.prefer=" + prefer,
                "--workflow.shard.lease-ms=" + LEASE.toMillis(),
                "--workflow.shard.renew-interval-ms=" + renewMs,
                "--workflow.recovery.interval-ms=" + scanMs,
                "--workflow.timeout.interval-ms=" + scanMs,
                "--workflow.workflow-task.timeout-ms=600000",
                "--workflow.visibility.enabled=" + visibilityEnabled,
                KafkaWorkers.bootstrapArg(kafka)
        );
    }

    /**
     * One {@code shard_lease} row as read by the test.
     *
     * @param owner current owner, or null when released
     * @param epoch fencing token
     */
    private record LeaseRow(String owner, long epoch) {
    }
}
