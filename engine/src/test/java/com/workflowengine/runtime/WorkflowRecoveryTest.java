package com.workflowengine.runtime;

import com.workflowengine.WorkflowEngineApplication;
import com.workflowengine.support.KafkaWorkers;
import com.workflowengine.worker.activity.CreateOrderActivity;
import com.workflowengine.worker.activity.StubInvocationCounters;
import com.workflowengine.api.StartWorkflowCommand;
import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.application.AdmissionResult;
import com.workflowengine.application.StartWorkflowService;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.history.WorkflowEventEntity;
import com.workflowengine.history.WorkflowHistory;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import com.workflowengine.persistence.WorkflowInstanceRepository;
import com.workflowengine.support.WorkflowAwait;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Recovery of outstanding tasks after a restart, read from history.
 *
 * <p>A workflow task lost between its commit and its publish (simulated by a
 * first engine that publishes workflow tasks to a topic no worker reads) is
 * republished by the next engine's startup scan, and the saga completes. A
 * terminal {@code FAILED} execution is left alone across restart.
 */
class WorkflowRecoveryTest {

    private static final String LOST_PREFIX = "lost.workflow.tasks.";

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
                        .withStartupTimeout(Duration.ofSeconds(60)));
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
    }

    @BeforeEach
    void resetStubs() {
        StubInvocationCounters.reset();
    }

    @AfterEach
    void resetCounters() {
        StubInvocationCounters.reset();
    }

    @Test
    void lostWorkflowTaskIsRepublishedFromHistoryAfterRestart() {
        UUID workflowId;
        ConfigurableApplicationContext first = startContext(false, LOST_PREFIX);
        try {
            StartWorkflowService start = first.getBean(StartWorkflowService.class);
            WorkflowInstanceRepository instances = first.getBean(WorkflowInstanceRepository.class);
            AdmissionResult admission = start.start(new StartWorkflowCommand(
                    "ORDER", "lost-task-" + UUID.randomUUID(), "{\"customerId\":\"cust-9\"}"));
            workflowId = admission.snapshot().id();
            assertThat(admission.created()).isTrue();

            WorkflowInstanceEntity pending = instances.findById(workflowId).orElseThrow();
            assertThat(pending.getStatus()).isEqualTo(WorkflowStatus.PENDING);
            assertThat(pending.getWorkflowTaskScheduledEventId()).isEqualTo(2L);
            assertThat(pending.getVersion()).isZero();
            assertThat(CreateOrderActivity.invocationCount()).isZero();
        } finally {
            first.close();
        }

        ConfigurableApplicationContext recovered = startContext(true, "workflow.tasks.");
        try {
            WorkflowInstanceRepository instances = recovered.getBean(WorkflowInstanceRepository.class);
            WorkflowHistory history = recovered.getBean(WorkflowHistory.class);
            WorkflowInstanceEntity done = WorkflowAwait.awaitTerminal(
                    instances, workflowId, Duration.ofSeconds(10));
            assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
            assertThat(done.getVersion()).isEqualTo(11);
            assertThat(CreateOrderActivity.invocationCount()).isEqualTo(1);
            List<WorkflowEventEntity> events = history.read(workflowId);
            assertThat(events.get(2).getEventType()).isEqualTo(HistoryEventType.WORKFLOW_TASK_COMPLETED);
            assertThat(events.get(2).getScheduledEventId()).isEqualTo(2L);
            assertThat(events.get(2).getAttempt()).isEqualTo(1);
            assertThat(events).extracting(WorkflowEventEntity::getEventType)
                    .doesNotContain(HistoryEventType.WORKFLOW_TASK_TIMED_OUT, HistoryEventType.WORKFLOW_TASK_FAILED);
        } finally {
            recovered.close();
        }
    }

    @Test
    void failedWorkflowIsNotRetriedAfterRestart() {
        UUID workflowId;
        int invocations;

        ConfigurableApplicationContext first = startContext(true, "workflow.tasks.");
        try {
            StartWorkflowService start = first.getBean(StartWorkflowService.class);
            WorkflowInstanceRepository instances = first.getBean(WorkflowInstanceRepository.class);
            AdmissionResult admission = start.start(new StartWorkflowCommand(
                    "ORDER",
                    "failed-" + UUID.randomUUID(),
                    "{\"failAt\":\"CREATE_ORDER\"}"
            ));
            workflowId = admission.snapshot().id();
            WorkflowInstanceEntity failed = WorkflowAwait.awaitTerminal(
                    instances, workflowId, Duration.ofSeconds(5));
            assertThat(failed.getStatus()).isEqualTo(WorkflowStatus.FAILED);
            invocations = CreateOrderActivity.invocationCount();
            assertThat(invocations).isEqualTo(1);
        } finally {
            first.close();
        }

        ConfigurableApplicationContext second = startContext(true, "workflow.tasks.");
        try {
            WorkflowInstanceRepository instances = second.getBean(WorkflowInstanceRepository.class);
            try {
                Thread.sleep(500);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(ex);
            }
            WorkflowInstanceEntity still = instances.findById(workflowId).orElseThrow();
            assertThat(still.getStatus()).isEqualTo(WorkflowStatus.FAILED);
            assertThat(CreateOrderActivity.invocationCount()).isEqualTo(invocations);
        } finally {
            second.close();
        }
    }

    /**
     * Starts an engine against the shared Postgres and Kafka.
     *
     * @param recoveryEnabled whether the recovery scanner runs
     * @param workflowTaskTopicPrefix prefix for workflow task topics; a prefix no
     * worker subscribes to simulates a lost publish. The worker listens on
     * {@code workflow.tasks.}
     * @return running context; the caller closes it
     */
    private static ConfigurableApplicationContext startContext(boolean recoveryEnabled, String workflowTaskTopicPrefix) {
        return new SpringApplicationBuilder(WorkflowEngineApplication.class)
                .web(WebApplicationType.NONE)
                .run(
                        "--spring.datasource.url=" + postgres.getJdbcUrl(),
                        "--spring.datasource.username=" + postgres.getUsername(),
                        "--spring.datasource.password=" + postgres.getPassword(),
                        "--spring.datasource.driver-class-name=org.postgresql.Driver",
                        "--spring.jpa.hibernate.ddl-auto=none",
                        "--spring.flyway.enabled=true",
                        "--workflow.recovery.enabled=" + recoveryEnabled,
                        "--workflow.recovery.interval-ms=200",
                        "--workflow.dispatch.workflow-task-topic-prefix=" + workflowTaskTopicPrefix,
                        KafkaWorkers.bootstrapArg(kafka)
                );
    }
}
