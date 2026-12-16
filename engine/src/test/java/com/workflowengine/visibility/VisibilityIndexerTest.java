package com.workflowengine.visibility;

import com.workflowengine.api.StartWorkflowCommand;
import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.application.AdmissionResult;
import com.workflowengine.application.StartWorkflowService;
import com.workflowengine.persistence.WorkflowInstanceRepository;
import com.workflowengine.support.KafkaWorkers;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Visibility queue invariants against committed Postgres rows: one task per
 * append transaction, no {@code @Version} change, out-of-order apply, redelivery,
 * a late commit that must not be skipped, and a bounded drain.
 *
 * <p>The scheduled indexer is off. Tests call {@link VisibilityIndexer} themselves.
 * {@code @DirtiesContext} closes this context at the end of the class, while the
 * Kafka container is still up. A cached context would otherwise close from the
 * JVM shutdown hook after the broker is gone.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@Testcontainers
class VisibilityIndexerTest {

    @Container
    static KafkaContainer kafka = KafkaWorkers.newContainer();

    @Container
    @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16")
            .waitingFor(new WaitAllStrategy()
                    .withStrategy(Wait.forLogMessage(
                            ".*database system is ready to accept connections.*\\s", 2))
                    .withStrategy(Wait.forListeningPort())
                    .withStartupTimeout(Duration.ofSeconds(60)));

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("workflow.visibility.enabled", () -> "false");
        registry.add("workflow.visibility.batch-size", () -> "2");
        registry.add("workflow.recovery.enabled", () -> "false");
        registry.add("workflow.timeout.enabled", () -> "false");
    }

    @Autowired
    private VisibilityIndexer indexer;

    @Autowired
    private VisibilityTaskRepository tasks;

    @Autowired
    private WorkflowVisibilityRepository visibility;

    @Autowired
    private WorkflowInstanceRepository instances;

    @Autowired
    private StartWorkflowService startWorkflowService;

    @Autowired
    private DataSource dataSource;

    @Autowired
    private JdbcTemplate jdbc;

    @BeforeEach
    void clearQueue() {
        tasks.deleteAll();
    }

    @Test
    void admitWritesOneTaskAndDoesNotChangeVersion() {
        String key = "vis-admit-" + UUID.randomUUID();
        AdmissionResult admission = startWorkflowService.start(
                new StartWorkflowCommand("ORDER", key, "{\"customerId\":\"c\"}"));
        assertThat(admission.created()).isTrue();
        assertThat(admission.snapshot().version()).isZero();
        UUID workflowId = admission.snapshot().id();

        List<VisibilityTaskEntity> queued = tasks.findByWorkflowId(workflowId);
        assertThat(queued).hasSize(1);
        assertThat(queued.get(0).getEventId()).isEqualTo(2);
        assertThat(queued.get(0).getStatus()).isEqualTo(WorkflowStatus.PENDING);
        assertThat(queued.get(0).getCloseTime()).isNull();
        assertThat(queued.get(0).getTaskQueue()).isEqualTo("order-workflows");
        assertThat(queued.get(0).getParentWorkflowId()).isNull();

        indexer.drain();

        assertThat(tasks.findByWorkflowId(workflowId)).isEmpty();
        WorkflowVisibilityEntity row = visibility.findById(workflowId).orElseThrow();
        assertThat(row.getStatus()).isEqualTo(WorkflowStatus.PENDING);
        assertThat(row.getLastEventId()).isEqualTo(2);
        assertThat(row.getWorkflowType()).isEqualTo("ORDER");
        assertThat(row.getCloseTime()).isNull();
        assertThat(row.getTaskQueue()).isEqualTo("order-workflows");
        assertThat(row.getParentWorkflowId()).isNull();
        assertThat(row.getStartTime()).isEqualTo(instances.findById(workflowId).orElseThrow().getCreatedAt());
        assertThat(instances.findById(workflowId).orElseThrow().getVersion()).isZero();
    }

    @Test
    void outOfOrderTasksKeepTheNewestStatus() {
        Instant start = Instant.parse("2026-03-01T00:00:00Z");
        Instant close = Instant.parse("2026-03-01T00:10:00Z");
        UUID newestFirst = UUID.randomUUID();
        indexer.apply(queued(newestFirst, 5, WorkflowStatus.COMPLETED, start, close).getId());
        indexer.apply(queued(newestFirst, 2, WorkflowStatus.RUNNING, start, null).getId());
        WorkflowVisibilityEntity reversed = visibility.findById(newestFirst).orElseThrow();
        assertThat(reversed.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(reversed.getLastEventId()).isEqualTo(5);
        assertThat(reversed.getCloseTime()).isEqualTo(close);

        UUID oldestFirst = UUID.randomUUID();
        indexer.apply(queued(oldestFirst, 2, WorkflowStatus.RUNNING, start, null).getId());
        indexer.apply(queued(oldestFirst, 5, WorkflowStatus.COMPLETED, start, close).getId());
        WorkflowVisibilityEntity forward = visibility.findById(oldestFirst).orElseThrow();
        assertThat(forward.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(forward.getLastEventId()).isEqualTo(5);
        assertThat(forward.getCloseTime()).isEqualTo(close);
    }

    @Test
    void redeliveryDoesNotDuplicateOrRegress() {
        Instant start = Instant.parse("2026-04-01T00:00:00Z");
        Instant close = Instant.parse("2026-04-01T01:00:00Z");
        UUID workflowId = UUID.randomUUID();
        VisibilityTaskEntity first = queued(workflowId, 4, WorkflowStatus.COMPLETED, start, close);
        indexer.apply(first.getId());
        indexer.apply(first.getId());

        VisibilityTaskEntity sameEvent = queued(workflowId, 4, WorkflowStatus.COMPLETED, start, close);
        indexer.apply(sameEvent.getId());
        indexer.apply(queued(workflowId, 3, WorkflowStatus.RUNNING, start, null).getId());

        assertThat(visibility.findById(workflowId).orElseThrow().getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(visibility.findById(workflowId).orElseThrow().getLastEventId()).isEqualTo(4);
        assertThat(visibility.findById(workflowId).orElseThrow().getCloseTime()).isEqualTo(close);
        assertThat(tasks.findByWorkflowId(workflowId)).isEmpty();
    }

    @Test
    void lateCommittedOlderTaskIsAppliedAndDoesNotRegress() throws Exception {
        UUID workflowId = UUID.randomUUID();
        Instant start = Instant.parse("2026-06-01T00:00:00Z");
        Instant close = Instant.parse("2026-06-01T00:05:00Z");
        try (Connection held = dataSource.getConnection()) {
            held.setAutoCommit(false);
            insertTask(held, UUID.randomUUID(), workflowId, 1, "RUNNING", start, null);
            try (Connection other = dataSource.getConnection()) {
                other.setAutoCommit(true);
                insertTask(other, UUID.randomUUID(), workflowId, 2, "COMPLETED", start, close);
            }
            indexer.drain();
            WorkflowVisibilityEntity mid = visibility.findById(workflowId).orElseThrow();
            assertThat(mid.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
            assertThat(mid.getLastEventId()).isEqualTo(2);
            assertThat(tasks.findByWorkflowId(workflowId)).isEmpty();

            held.commit();
        }
        assertThat(tasks.findByWorkflowId(workflowId)).extracting(VisibilityTaskEntity::getEventId).containsExactly(1L);
        indexer.drain();
        WorkflowVisibilityEntity done = visibility.findById(workflowId).orElseThrow();
        assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(done.getLastEventId()).isEqualTo(2);
        assertThat(done.getCloseTime()).isEqualTo(close);
        assertThat(tasks.findByWorkflowId(workflowId)).isEmpty();
    }

    @Test
    void drainIsBounded() {
        Instant start = Instant.parse("2026-05-01T00:00:00Z");
        UUID first = UUID.randomUUID();
        UUID second = UUID.randomUUID();
        UUID third = UUID.randomUUID();
        VisibilityTaskEntity a = queued(first, 1, WorkflowStatus.PENDING, start, null);
        VisibilityTaskEntity b = queued(second, 1, WorkflowStatus.PENDING, start, null);
        VisibilityTaskEntity c = queued(third, 1, WorkflowStatus.PENDING, start, null);
        indexer.drain();
        long remaining = List.of(a, b, c).stream().filter(task -> tasks.existsById(task.getId())).count();
        long indexed = List.of(first, second, third).stream().filter(visibility::existsById).count();
        assertThat(remaining).isEqualTo(1);
        assertThat(indexed).isEqualTo(2);
    }

    @Test
    void continuedAsNewCloseAndChildParentAreIndexed() {
        Instant start = Instant.parse("2026-04-01T00:00:00Z");
        Instant close = Instant.parse("2026-04-01T01:00:00Z");
        UUID parentId = UUID.randomUUID();
        UUID childId = UUID.randomUUID();

        VisibilityTaskEntity child = queued(childId, 2, WorkflowStatus.RUNNING, start, null);
        child.setParentWorkflowId(parentId);
        child.setTaskQueue("order-workflows");
        tasks.saveAndFlush(child);
        indexer.apply(child.getId());

        WorkflowVisibilityEntity indexedChild = visibility.findById(childId).orElseThrow();
        assertThat(indexedChild.getStatus()).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(indexedChild.getParentWorkflowId()).isEqualTo(parentId);
        assertThat(indexedChild.getCloseTime()).isNull();
        assertThat(indexedChild.getTaskQueue()).isEqualTo("order-workflows");

        VisibilityTaskEntity closed = queued(parentId, 4, WorkflowStatus.CONTINUED_AS_NEW, start, close);
        closed.setTaskQueue("order-workflows");
        tasks.saveAndFlush(closed);
        indexer.apply(closed.getId());

        WorkflowVisibilityEntity indexedParent = visibility.findById(parentId).orElseThrow();
        assertThat(indexedParent.getStatus()).isEqualTo(WorkflowStatus.CONTINUED_AS_NEW);
        assertThat(indexedParent.getCloseTime()).isEqualTo(close);
        assertThat(indexedParent.getParentWorkflowId()).isNull();
    }

    @Test
    void visibilityTablesDoNotStorePayloadsOrTheIdempotencyKey() {
        List<String> columns = jdbc.queryForList("""
                select column_name from information_schema.columns
                 where table_name in ('visibility_task', 'workflow_visibility')
                """, String.class);
        assertThat(columns).isNotEmpty();
        assertThat(columns).noneMatch(name -> name.contains("idempotency")
                || name.contains("input")
                || name.contains("output"));
    }

    private VisibilityTaskEntity queued(
            UUID workflowId,
            long eventId,
            WorkflowStatus status,
            Instant start,
            Instant close
    ) {
        VisibilityTaskEntity task = new VisibilityTaskEntity();
        task.setId(UUID.randomUUID());
        task.setWorkflowId(workflowId);
        task.setShardId(0);
        task.setEventId(eventId);
        task.setWorkflowType("ORDER");
        task.setStatus(status);
        task.setStartTime(start);
        task.setCloseTime(close);
        task.setNotBefore(Instant.EPOCH);
        return tasks.saveAndFlush(task);
    }

    private static void insertTask(
            Connection connection,
            UUID id,
            UUID workflowId,
            long eventId,
            String status,
            Instant start,
            Instant close
    ) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("""
                INSERT INTO visibility_task
                    (id, workflow_id, event_id, workflow_type, status, start_time, close_time, shard_id)
                VALUES (?, ?, ?, 'ORDER', ?, ?, ?, 0)
                """)) {
            statement.setObject(1, id);
            statement.setObject(2, workflowId);
            statement.setLong(3, eventId);
            statement.setString(4, status);
            statement.setObject(5, start.atOffset(ZoneOffset.UTC));
            if (close == null) {
                statement.setNull(6, Types.TIMESTAMP_WITH_TIMEZONE);
            } else {
                statement.setObject(6, close.atOffset(ZoneOffset.UTC));
            }
            statement.executeUpdate();
        }
    }
}
