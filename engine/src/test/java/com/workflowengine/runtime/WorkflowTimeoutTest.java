package com.workflowengine.runtime;

import com.workflowengine.WorkflowEngineApplication;
import com.workflowengine.support.KafkaWorkers;
import com.workflowengine.worker.activity.ActivityBlockHook;
import com.workflowengine.worker.activity.CreateOrderActivity;
import com.workflowengine.worker.activity.StubInvocationCounters;
import com.workflowengine.api.StartWorkflowCommand;
import com.workflowengine.api.StepStatus;
import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.application.AdmissionResult;
import com.workflowengine.application.StartWorkflowService;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.history.WorkflowEventEntity;
import com.workflowengine.history.WorkflowHistory;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import com.workflowengine.persistence.WorkflowInstanceRepository;
import com.workflowengine.persistence.WorkflowStepEntity;
import com.workflowengine.support.AdjustableClock;
import com.workflowengine.support.WorkflowAwait;
import com.workflowengine.worker.workflow.OrderWorkflowDecider;
import com.workflowengine.worker.workflow.WorkflowTaskBlockHook;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.support.GenericApplicationContext;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Engine-clock deadlines. A due activity {@code deadline_at} records
 * {@code ACTIVITY_TIMED_OUT}; the decider then fails the workflow with
 * {@code TIMED_OUT}, a late success does not overwrite that, and a restart past
 * the deadline does not invoke the stub again. A workflow task that is not
 * answered before its deadline is rescheduled with the next attempt, and the
 * late answer to the old attempt appends nothing.
 *
 * <p>Uses a controllable {@link Clock}. Does not sleep for
 * {@link OrderWorkflowDecider#ACTIVITY_TIMEOUT} or the workflow-task timeout.
 */
class WorkflowTimeoutTest {

    private static final Duration STABILITY = Duration.ofSeconds(2);
    private static final Duration WORKFLOW_TASK_TIMEOUT = Duration.ofSeconds(10);
    private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");
    private static final AdjustableClock CLOCK = new AdjustableClock(START);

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
    void resetStubsAndClock() {
        ActivityBlockHook.clear();
        WorkflowTaskBlockHook.clear();
        StubInvocationCounters.reset();
        CLOCK.reset();
    }

    @AfterEach
    void releaseStubs() {
        ActivityBlockHook.clear();
        WorkflowTaskBlockHook.clear();
        CLOCK.reset();
    }

    @Test
    void overdueActivityFailsTheWorkflowAndLateSuccessIsDiscarded() throws Exception {
        ActivityBlockHook.install(CreateOrderActivity.NAME);
        ConfigurableApplicationContext context = startContext(CLOCK);
        try {
            StartWorkflowService start = context.getBean(StartWorkflowService.class);
            WorkflowInstanceRepository instances = context.getBean(WorkflowInstanceRepository.class);
            TimeoutPoller poller = context.getBean(TimeoutPoller.class);
            Instant startedAtClock = CLOCK.instant();

            AdmissionResult admission = start.start(new StartWorkflowCommand(
                    "ORDER",
                    "timeout-live-" + UUID.randomUUID(),
                    "{\"customerId\":\"cust-9\"}"
            ));
            UUID workflowId = admission.snapshot().id();
            assertThat(ActivityBlockHook.awaitBlocked(CreateOrderActivity.NAME, Duration.ofSeconds(5))).isTrue();

            WorkflowInstanceEntity running = instances.findById(workflowId).orElseThrow();
            WorkflowStepEntity first = stepAt(running, 0);
            assertThat(running.getStatus()).isEqualTo(WorkflowStatus.RUNNING);
            assertThat(running.getVersion()).isEqualTo(1);
            assertThat(first.getStatus()).isEqualTo(StepStatus.RUNNING);
            assertThat(first.getAttempt()).isEqualTo(1);
            assertThat(first.getDeadlineAt()).isEqualTo(startedAtClock.plus(OrderWorkflowDecider.ACTIVITY_TIMEOUT));

            poller.scan();
            assertThat(instances.findById(workflowId).orElseThrow().getStatus()).isEqualTo(WorkflowStatus.RUNNING);

            CLOCK.advance(OrderWorkflowDecider.ACTIVITY_TIMEOUT.plusMinutes(1));
            poller.scan();

            WorkflowInstanceEntity failed = WorkflowAwait.awaitTerminal(instances, workflowId, Duration.ofSeconds(5));
            assertTimedOut(failed);
            assertThat(failed.getVersion()).isEqualTo(3);
            assertThat(CreateOrderActivity.invocationCount()).isEqualTo(1);
            assertThat(context.getBean(WorkflowHistory.class).read(workflowId))
                    .extracting(WorkflowEventEntity::getEventType)
                    .containsExactly(
                            HistoryEventType.WORKFLOW_ADMITTED,
                            HistoryEventType.WORKFLOW_TASK_SCHEDULED,
                            HistoryEventType.WORKFLOW_TASK_COMPLETED,
                            HistoryEventType.ACTIVITY_SCHEDULED,
                            HistoryEventType.ACTIVITY_TIMED_OUT,
                            HistoryEventType.WORKFLOW_TASK_SCHEDULED,
                            HistoryEventType.WORKFLOW_TASK_COMPLETED,
                            HistoryEventType.WORKFLOW_FAILED);

            ActivityBlockHook.release(CreateOrderActivity.NAME);
            long deadline = System.nanoTime() + STABILITY.toNanos();
            while (System.nanoTime() < deadline) {
                WorkflowInstanceEntity latest = instances.findById(workflowId).orElseThrow();
                assertTimedOut(latest);
                assertThat(latest.getVersion()).isEqualTo(3);
                assertThat(CreateOrderActivity.invocationCount()).isEqualTo(1);
                Thread.sleep(50);
            }
        } finally {
            context.close();
        }
    }

    @Test
    void expiredLeftoverIsNotReinvokedAfterRestart() throws Exception {
        ActivityBlockHook.install(CreateOrderActivity.NAME);
        UUID workflowId;

        ConfigurableApplicationContext first = startContext(null);
        try {
            StartWorkflowService start = first.getBean(StartWorkflowService.class);
            WorkflowInstanceRepository instances = first.getBean(WorkflowInstanceRepository.class);
            AdmissionResult admission = start.start(new StartWorkflowCommand(
                    "ORDER",
                    "timeout-restart-" + UUID.randomUUID(),
                    "{\"customerId\":\"cust-9\"}"
            ));
            workflowId = admission.snapshot().id();
            assertThat(ActivityBlockHook.awaitBlocked(CreateOrderActivity.NAME, Duration.ofSeconds(5))).isTrue();

            WorkflowInstanceEntity running = instances.findById(workflowId).orElseThrow();
            assertThat(running.getStatus()).isEqualTo(WorkflowStatus.RUNNING);
            assertThat(stepAt(running, 0).getAttempt()).isEqualTo(1);
            assertThat(stepAt(running, 0).getDeadlineAt()).isNotNull();
            assertThat(CreateOrderActivity.invocationCount()).isEqualTo(1);
        } finally {
            first.close();
        }

        ConfigurableApplicationContext second = startContext(
                Clock.fixed(Instant.parse("2099-01-01T00:00:00Z"), ZoneOffset.UTC));
        try {
            WorkflowInstanceRepository instances = second.getBean(WorkflowInstanceRepository.class);
            WorkflowInstanceEntity failed = WorkflowAwait.awaitTerminal(
                    instances, workflowId, Duration.ofSeconds(5));
            assertTimedOut(failed);
            assertThat(failed.getVersion()).isEqualTo(3);
            assertThat(stepAt(failed, 0).getAttempt()).isEqualTo(1);
            assertThat(CreateOrderActivity.invocationCount()).isEqualTo(1);
        } finally {
            second.close();
        }
    }

    @Test
    void unansweredWorkflowTaskTimesOutAndIsRetriedWithTheNextAttempt() throws Exception {
        WorkflowTaskBlockHook.install();
        ConfigurableApplicationContext context = startContext(CLOCK);
        try {
            StartWorkflowService start = context.getBean(StartWorkflowService.class);
            WorkflowInstanceRepository instances = context.getBean(WorkflowInstanceRepository.class);
            WorkflowHistory history = context.getBean(WorkflowHistory.class);
            TimeoutPoller poller = context.getBean(TimeoutPoller.class);

            UUID workflowId = start.start(new StartWorkflowCommand(
                    "ORDER", "wft-timeout-" + UUID.randomUUID(), "{\"customerId\":\"cust-9\"}"
            )).snapshot().id();
            assertThat(WorkflowTaskBlockHook.awaitBlocked(Duration.ofSeconds(5))).isTrue();

            WorkflowInstanceEntity pending = instances.findById(workflowId).orElseThrow();
            assertThat(pending.getStatus()).isEqualTo(WorkflowStatus.PENDING);
            assertThat(pending.getWorkflowTaskScheduledEventId()).isEqualTo(2L);
            assertThat(pending.getWorkflowTaskAttempt()).isEqualTo(1);
            assertThat(pending.getWorkflowTaskDeadlineAt()).isEqualTo(START.plus(WORKFLOW_TASK_TIMEOUT));

            poller.scan();
            assertThat(instances.findById(workflowId).orElseThrow().getWorkflowTaskAttempt()).isEqualTo(1);

            CLOCK.advance(WORKFLOW_TASK_TIMEOUT.plusSeconds(1));
            poller.scan();
            WorkflowInstanceEntity retried = instances.findById(workflowId).orElseThrow();
            assertThat(retried.getWorkflowTaskScheduledEventId()).isEqualTo(4L);
            assertThat(retried.getWorkflowTaskAttempt()).isEqualTo(2);
            assertThat(retried.getVersion()).isEqualTo(1);

            WorkflowTaskBlockHook.release();
            WorkflowInstanceEntity done = WorkflowAwait.awaitTerminal(instances, workflowId, Duration.ofSeconds(10));
            assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
            assertThat(done.getVersion()).isEqualTo(12);
            assertThat(CreateOrderActivity.invocationCount()).isEqualTo(1);

            List<WorkflowEventEntity> events = history.read(workflowId);
            assertThat(events.subList(0, 6)).extracting(WorkflowEventEntity::getEventType).containsExactly(
                    HistoryEventType.WORKFLOW_ADMITTED,
                    HistoryEventType.WORKFLOW_TASK_SCHEDULED,
                    HistoryEventType.WORKFLOW_TASK_TIMED_OUT,
                    HistoryEventType.WORKFLOW_TASK_SCHEDULED,
                    HistoryEventType.WORKFLOW_TASK_COMPLETED,
                    HistoryEventType.ACTIVITY_SCHEDULED);
            assertThat(events.get(2).getScheduledEventId()).isEqualTo(2L);
            assertThat(events.get(3).getAttempt()).isEqualTo(2);
            assertThat(events.get(4).getScheduledEventId()).isEqualTo(4L);
            assertThat(events.get(4).getAttempt()).isEqualTo(2);
            assertThat(events)
                    .filteredOn(event -> event.getEventType() == HistoryEventType.ACTIVITY_SCHEDULED)
                    .extracting(WorkflowEventEntity::getStepName)
                    .containsExactlyElementsOf(OrderWorkflowDecider.FORWARD_ACTIVITIES);
            assertThat(WorkflowTaskBlockHook.decisions()).isGreaterThanOrEqualTo(7);
        } finally {
            context.close();
        }
    }

    private static void assertTimedOut(WorkflowInstanceEntity instance) {
        assertThat(instance.getStatus()).isEqualTo(WorkflowStatus.FAILED);
        assertThat(instance.getCurrentStep()).isEqualTo("CREATE_ORDER");
        assertThat(instance.getError()).isEqualTo(WorkflowExecutor.TIMED_OUT_ERROR);
        assertThat(instance.getOutputJson()).isNull();
        WorkflowStepEntity first = stepAt(instance, 0);
        assertThat(first.getStatus()).isEqualTo(StepStatus.FAILED);
        assertThat(first.getError()).isEqualTo(WorkflowExecutor.TIMED_OUT_ERROR);
        assertThat(first.getAttempt()).isEqualTo(1);
        assertThat(first.getCompletedAt()).isNotNull();
        assertThat(instance.getSteps()).hasSize(5);
        for (int position = 1; position < instance.getSteps().size(); position++) {
            WorkflowStepEntity later = stepAt(instance, position);
            assertThat(later.getStatus()).isEqualTo(StepStatus.PENDING);
            assertThat(later.getStartedAt()).isNull();
            assertThat(later.getDeadlineAt()).isNull();
        }
    }

    private static WorkflowStepEntity stepAt(WorkflowInstanceEntity instance, int position) {
        return instance.getSteps().stream()
                .filter(step -> step.getPosition() == position)
                .findFirst()
                .orElseThrow();
    }

    /**
     * Starts an engine against the shared Postgres. {@code clock} is registered
     * as the {@code Clock} bean when non-null, before configuration runs, so
     * deadlines and the poller share it. Null leaves the UTC system clock.
     *
     * @param clock primary clock override, or null
     * @return running context; the caller closes it
     */
    private static ConfigurableApplicationContext startContext(Clock clock) {
        SpringApplicationBuilder builder = new SpringApplicationBuilder(WorkflowEngineApplication.class)
                .web(WebApplicationType.NONE);
        if (clock != null) {
            builder.initializers(applicationContext -> {
                GenericApplicationContext generic = (GenericApplicationContext) applicationContext;
                generic.registerBean("clock", Clock.class, () -> clock);
            });
        }
        return builder.run(
                "--spring.datasource.url=" + postgres.getJdbcUrl(),
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword(),
                "--spring.datasource.driver-class-name=org.postgresql.Driver",
                "--spring.jpa.hibernate.ddl-auto=none",
                "--spring.flyway.enabled=true",
                "--workflow.recovery.interval-ms=600000",
                "--workflow.timeout.interval-ms=600000",
                "--workflow.workflow-task.timeout-ms=" + WORKFLOW_TASK_TIMEOUT.toMillis(),
                "--workflow.workflow-task.retry-initial-backoff-ms=0",
                KafkaWorkers.bootstrapArg(kafka)
        );
    }
}
