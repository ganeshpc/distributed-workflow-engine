package com.workflowengine.runtime;

import com.workflowengine.support.KafkaWorkers;
import com.workflowengine.worker.activity.ActivityBlockHook;
import com.workflowengine.worker.activity.CreateOrderActivity;
import com.workflowengine.worker.activity.StubInvocationCounters;
import com.workflowengine.api.StartWorkflowCommand;
import com.workflowengine.api.StepSnapshot;
import com.workflowengine.api.StepStatus;
import com.workflowengine.api.WorkflowSnapshot;
import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.application.AdmissionResult;
import com.workflowengine.application.InvalidStartWorkflowException;
import com.workflowengine.application.StartWorkflowService;
import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;
import com.workflowengine.history.WorkflowEventEntity;
import com.workflowengine.history.WorkflowHistory;
import com.workflowengine.worker.workflow.NarrowOrderWorkflow;
import com.workflowengine.worker.workflow.OrderChange;
import com.workflowengine.worker.workflow.OrderWorkflowDecider;
import com.workflowengine.worker.workflow.VersionedOrderWorkflow;
import com.workflowengine.worker.workflow.WorkflowCodeHook;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import com.workflowengine.persistence.WorkflowInstanceRepository;
import com.workflowengine.persistence.WorkflowStepEntity;
import com.workflowengine.support.WorkflowAwait;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Workflow-task tests without HTTP: the ORDER saga runs through workflow tasks
 * decided by the real worker. Happy path ends at {@code version == 11},
 * {@code failAt} drives failure and compensation, concurrent admit submits once,
 * and the recorded history replays deterministically through the decider.
 *
 * <p>Uses Testcontainers Postgres and Kafka. Does not mock the database.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
        "spring.kafka.consumer.group-id=execution-test-activity-results",
        "workflow.dispatch.workflow-task-results-group=execution-test-workflow-results"
})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@Testcontainers
class WorkflowExecutionTest {

    private static final Duration TERMINAL_TIMEOUT = Duration.ofSeconds(5);
    private static final List<String> ORDER_STEPS = List.of(
            "CREATE_ORDER",
            "RESERVE_INVENTORY",
            "PROCESS_PAYMENT",
            "CREATE_SHIPMENT",
            "SEND_NOTIFICATION"
    );

    @Container
    static KafkaContainer kafka = KafkaWorkers.newContainer();

    private static ConfigurableApplicationContext worker;

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @BeforeAll
    static void startWorker() {
        worker = KafkaWorkers.startWorker(kafka);
    }

    @AfterAll
    static void stopWorker() {
        if (worker != null) {
            worker.close();
        }
    }

    @Container
    @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16")
            .waitingFor(new WaitAllStrategy()
                    .withStrategy(Wait.forLogMessage(
                            ".*database system is ready to accept connections.*\\s", 2))
                    .withStrategy(Wait.forListeningPort())
                    .withStartupTimeout(Duration.ofSeconds(60)));

    @Autowired
    private StartWorkflowService startWorkflowService;

    @Autowired
    private WorkflowInstanceRepository instances;

    @Autowired
    private WorkflowHistory history;

    @BeforeEach
    void resetStubs() {
        ActivityBlockHook.clear();
        WorkflowCodeHook.clear();
        OrderChange.clear();
        StubInvocationCounters.reset();
    }

    @AfterEach
    void releaseStubs() {
        ActivityBlockHook.clear();
        WorkflowCodeHook.clear();
        OrderChange.clear();
    }

    @Test
    void happyPathCompletesAllStepsAtVersion11() {
        AdmissionResult admission = startWorkflowService.start(command(
                "happy-" + UUID.randomUUID(),
                "{\"customerId\":\"cust-9\",\"amountCents\":4999}"
        ));

        assertAdmitSnapshot(admission);

        WorkflowInstanceEntity done = WorkflowAwait.awaitTerminal(
                instances, admission.snapshot().id(), TERMINAL_TIMEOUT);

        assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(done.getVersion()).isEqualTo(11);
        assertThat(done.getDefinitionVersion()).isEqualTo(1);
        assertThat(done.getCurrentStep()).isEqualTo("SEND_NOTIFICATION");
        assertThat(done.getError()).isNull();
        assertThat(done.getSteps()).hasSize(5);
        assertThat(done.getSteps())
                .extracting(WorkflowStepEntity::getName)
                .containsExactlyElementsOf(ORDER_STEPS);
        assertThat(done.getSteps())
                .extracting(WorkflowStepEntity::getPosition)
                .containsExactly(0, 1, 2, 3, 4);
        assertThat(done.getSteps())
                .extracting(WorkflowStepEntity::getStatus)
                .containsOnly(StepStatus.COMPLETED);
        assertThat(done.getSteps())
                .extracting(WorkflowStepEntity::getAttempt)
                .containsOnly(1);
        assertThat(done.getSteps())
                .allSatisfy(step -> {
                    assertThat(step.getStartedAt()).isNotNull();
                    assertThat(step.getCompletedAt()).isNotNull();
                    assertThat(step.getDeadlineAt()).isNotNull();
                    assertThat(step.getInputJson()).isNull();
                    assertThat(step.getError()).isNull();
                    assertThat(step.getOutputJson()).contains(step.getName());
                });
        WorkflowStepEntity last = done.getSteps().get(4);
        assertThat(done.getOutputJson()).isEqualTo(last.getOutputJson());
        assertThat(done.getOutputJson()).contains("SEND_NOTIFICATION");
        List<HistoryEventType> expected = new ArrayList<>(List.of(
                HistoryEventType.WORKFLOW_ADMITTED, HistoryEventType.WORKFLOW_TASK_SCHEDULED));
        for (int i = 0; i < ORDER_STEPS.size(); i++) {
            expected.addAll(activityRound(HistoryEventType.ACTIVITY_COMPLETED));
        }
        expected.add(HistoryEventType.WORKFLOW_TASK_COMPLETED);
        expected.add(HistoryEventType.WORKFLOW_COMPLETED);
        assertThat(history.read(done.getId()))
                .extracting(WorkflowEventEntity::getEventType)
                .containsExactlyElementsOf(expected);
        assertThat(history.read(done.getId()))
                .filteredOn(event -> event.getEventType() == HistoryEventType.ACTIVITY_SCHEDULED)
                .extracting(WorkflowEventEntity::getStepName)
                .containsExactlyElementsOf(ORDER_STEPS);
        assertThat(history.read(done.getId()).getFirst().getPayloadJson()).contains("cust-9");
        assertThat(history.read(done.getId()).getLast().getPayloadJson()).isEqualTo(done.getOutputJson());
        assertThat(done.getWorkflowTaskScheduledEventId()).isNull();
        assertThat(done.getLastEventId()).isEqualTo(expected.size());
        assertMonotonicHistory(done.getId(), WorkflowStatus.COMPLETED);
    }

    /**
     * An exception from the workflow function fails the workflow task and leaves the execution open.
     */
    @Test
    void unexpectedWorkflowExceptionFailsTheTaskAndDoesNotCloseTheExecution() throws Exception {
        WorkflowCodeHook.failWith("workflow-code-boom");
        try {
            UUID id = startWorkflowService.start(command(
                    "boom-" + UUID.randomUUID(), "{\"customerId\":\"cust-9\"}")).snapshot().id();
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            WorkflowEventEntity failed = null;
            while (System.nanoTime() < deadline && failed == null) {
                failed = history.read(id).stream()
                        .filter(event -> event.getEventType() == HistoryEventType.WORKFLOW_TASK_FAILED)
                        .findFirst()
                        .orElse(null);
                if (failed == null) {
                    Thread.sleep(25);
                }
            }
            assertThat(failed).as("workflow task failure").isNotNull();
            assertThat(failed.getError()).isEqualTo(WorkflowExecutor.WORKER_FAILURE);
            assertThat(failed.getDetail()).contains("workflow-code-boom");
            WorkflowInstanceEntity instance = instances.findById(id).orElseThrow();
            assertThat(instance.getStatus()).isEqualTo(WorkflowStatus.PENDING);
            assertThat(instance.getWorkflowTaskScheduledEventId()).isNotNull();
            assertThat(instance.getWorkflowTaskAttempt()).isGreaterThanOrEqualTo(2);
            assertThat(history.read(id))
                    .extracting(WorkflowEventEntity::getEventType)
                    .doesNotContain(HistoryEventType.WORKFLOW_COMPLETED, HistoryEventType.WORKFLOW_FAILED,
                            HistoryEventType.ACTIVITY_SCHEDULED);
            assertThat(instance.getSteps())
                    .extracting(WorkflowStepEntity::getStatus)
                    .containsOnly(StepStatus.PENDING);
        } finally {
            WorkflowCodeHook.clear();
        }
    }

    @Test
    void failAtProcessPaymentCompensatesCompletedSteps() {
        AdmissionResult admission = startWorkflowService.start(command(
                "fail-pay-" + UUID.randomUUID(),
                "{\"customerId\":\"cust-9\",\"failAt\":\"PROCESS_PAYMENT\"}"
        ));
        assertThat(admission.created()).isTrue();

        WorkflowInstanceEntity done = WorkflowAwait.awaitTerminal(
                instances, admission.snapshot().id(), TERMINAL_TIMEOUT);

        assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPENSATED);
        assertThat(done.getCurrentStep()).isEqualTo("COMPENSATE_CREATE_ORDER");
        assertThat(done.getVersion()).isEqualTo(11);
        assertThat(done.getOutputJson()).isNull();
        assertThat(done.getError()).isEqualTo("STUB_FORCED_FAILURE");

        List<WorkflowStepEntity> steps = done.getSteps();
        assertThat(steps.get(0).getName()).isEqualTo("CREATE_ORDER");
        assertThat(steps.get(0).getStatus()).isEqualTo(StepStatus.COMPENSATED);
        assertThat(steps.get(1).getName()).isEqualTo("RESERVE_INVENTORY");
        assertThat(steps.get(1).getStatus()).isEqualTo(StepStatus.COMPENSATED);
        assertThat(steps.get(2).getName()).isEqualTo("PROCESS_PAYMENT");
        assertThat(steps.get(2).getStatus()).isEqualTo(StepStatus.FAILED);
        assertThat(steps.get(2).getError()).isEqualTo("STUB_FORCED_FAILURE");
        assertThat(steps.get(3).getStatus()).isEqualTo(StepStatus.PENDING);
        assertThat(steps.get(4).getStatus()).isEqualTo(StepStatus.PENDING);
        assertThat(steps.get(5).getName()).isEqualTo("COMPENSATE_RESERVE_INVENTORY");
        assertThat(steps.get(5).getStatus()).isEqualTo(StepStatus.COMPLETED);
        assertThat(steps.get(5).getAttempt()).isEqualTo(1);
        assertThat(steps.get(6).getName()).isEqualTo("COMPENSATE_CREATE_ORDER");
        assertThat(steps.get(6).getStatus()).isEqualTo(StepStatus.COMPLETED);
        assertThat(steps.get(6).getAttempt()).isEqualTo(1);
        List<HistoryEventType> expected = new ArrayList<>(List.of(
                HistoryEventType.WORKFLOW_ADMITTED, HistoryEventType.WORKFLOW_TASK_SCHEDULED));
        expected.addAll(activityRound(HistoryEventType.ACTIVITY_COMPLETED));
        expected.addAll(activityRound(HistoryEventType.ACTIVITY_COMPLETED));
        expected.addAll(activityRound(HistoryEventType.ACTIVITY_FAILED));
        expected.addAll(activityRound(HistoryEventType.ACTIVITY_COMPLETED));
        expected.addAll(activityRound(HistoryEventType.ACTIVITY_COMPLETED));
        expected.add(HistoryEventType.WORKFLOW_TASK_COMPLETED);
        expected.add(HistoryEventType.WORKFLOW_FAILED);
        assertThat(history.read(done.getId()))
                .extracting(WorkflowEventEntity::getEventType)
                .containsExactlyElementsOf(expected);
        assertThat(history.read(done.getId()))
                .filteredOn(event -> event.getEventType() == HistoryEventType.ACTIVITY_SCHEDULED)
                .extracting(WorkflowEventEntity::getStepName)
                .containsExactly("CREATE_ORDER", "RESERVE_INVENTORY", "PROCESS_PAYMENT",
                        "COMPENSATE_RESERVE_INVENTORY", "COMPENSATE_CREATE_ORDER");
        assertThat(history.read(done.getId()).getLast().getInstanceStatus())
                .isEqualTo(WorkflowStatus.COMPENSATED);
        assertReplaysDeterministically(done.getId());
    }

    @Test
    void failAtCreateOrderLeavesLaterStepsPending() {
        AdmissionResult admission = startWorkflowService.start(command(
                "fail-create-" + UUID.randomUUID(),
                "{\"failAt\":\"CREATE_ORDER\"}"
        ));

        WorkflowInstanceEntity done = WorkflowAwait.awaitTerminal(
                instances, admission.snapshot().id(), TERMINAL_TIMEOUT);

        assertThat(done.getStatus()).isEqualTo(WorkflowStatus.FAILED);
        assertThat(done.getCurrentStep()).isEqualTo("CREATE_ORDER");
        assertThat(done.getVersion()).isEqualTo(3);
        assertThat(done.getError()).isEqualTo("STUB_FORCED_FAILURE");

        List<WorkflowStepEntity> steps = done.getSteps();
        assertThat(steps.get(0).getStatus()).isEqualTo(StepStatus.FAILED);
        assertThat(steps.get(0).getCompletedAt()).isNotNull();
        assertThat(steps.subList(1, 5))
                .allSatisfy(step -> {
                    assertThat(step.getStatus()).isEqualTo(StepStatus.PENDING);
                    assertThat(step.getStartedAt()).isNull();
                    assertThat(step.getAttempt()).isZero();
                });
        assertThat(history.read(done.getId()))
                .extracting(WorkflowEventEntity::getEventType)
                .containsExactly(
                        HistoryEventType.WORKFLOW_ADMITTED,
                        HistoryEventType.WORKFLOW_TASK_SCHEDULED,
                        HistoryEventType.WORKFLOW_TASK_COMPLETED,
                        HistoryEventType.ACTIVITY_SCHEDULED,
                        HistoryEventType.ACTIVITY_FAILED,
                        HistoryEventType.WORKFLOW_TASK_SCHEDULED,
                        HistoryEventType.WORKFLOW_TASK_COMPLETED,
                        HistoryEventType.WORKFLOW_FAILED);
    }

    @Test
    void unknownFailAtCompletesSuccessfully() {
        AdmissionResult admission = startWorkflowService.start(command(
                "fail-unknown-" + UUID.randomUUID(),
                "{\"failAt\":\"NOT_A_REAL_STEP\"}"
        ));

        WorkflowInstanceEntity done = WorkflowAwait.awaitTerminal(
                instances, admission.snapshot().id(), TERMINAL_TIMEOUT);

        assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(done.getVersion()).isEqualTo(11);
        assertThat(done.getSteps())
                .extracting(WorkflowStepEntity::getStatus)
                .containsOnly(StepStatus.COMPLETED);
    }

    /**
     * Replay determinism: every workflow task that was accepted is decided again
     * from the recorded history prefix it carried. The decider reproduces the
     * recorded commands and returns exactly the commands the engine appended
     * after that task's completion.
     */
    @Test
    void recordedHistoryReplaysToTheSameCommands() {
        AdmissionResult admission = startWorkflowService.start(command(
                "replay-" + UUID.randomUUID(), "{\"customerId\":\"cust-9\"}"));
        WorkflowInstanceEntity done = WorkflowAwait.awaitTerminal(
                instances, admission.snapshot().id(), TERMINAL_TIMEOUT);
        assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);

        int accepted = assertReplaysDeterministically(done.getId());
        assertThat(accepted).isEqualTo(6);
    }

    @Test
    void concurrentAdmitSameKeySubmitsOnce() throws Exception {
        String key = "concurrent-" + UUID.randomUUID();
        StartWorkflowCommand command = command(key, "{\"customerId\":\"cust-9\"}");

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch go = new CountDownLatch(1);
        try {
            Future<AdmissionResult> first = pool.submit(() -> {
                ready.countDown();
                go.await();
                return startWorkflowService.start(command);
            });
            Future<AdmissionResult> second = pool.submit(() -> {
                ready.countDown();
                go.await();
                return startWorkflowService.start(command);
            });
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            go.countDown();

            AdmissionResult a = first.get(5, TimeUnit.SECONDS);
            AdmissionResult b = second.get(5, TimeUnit.SECONDS);

            assertThat(a.created() ^ b.created()).isTrue();
            assertThat(a.snapshot().id()).isEqualTo(b.snapshot().id());
            assertThat(instances.findByIdempotencyKey(key)).hasValueSatisfying(instance ->
                    assertThat(instance.getId()).isEqualTo(a.snapshot().id()));

            WorkflowInstanceEntity done = WorkflowAwait.awaitTerminal(
                    instances, a.snapshot().id(), TERMINAL_TIMEOUT);
            assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
            assertThat(CreateOrderActivity.invocationCount()).isEqualTo(1);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void rejectsUnknownTypeAndMissingKey() {
        assertThatThrownBy(() -> startWorkflowService.start(
                new StartWorkflowCommand("UNKNOWN", "key-1", "{}")))
                .isInstanceOf(InvalidStartWorkflowException.class);
        assertThatThrownBy(() -> startWorkflowService.start(
                new StartWorkflowCommand("ORDER", "", "{}")))
                .isInstanceOf(InvalidStartWorkflowException.class);
        assertThatThrownBy(() -> startWorkflowService.start(
                new StartWorkflowCommand("ORDER", "k", "  ")))
                .isInstanceOf(InvalidStartWorkflowException.class);
    }

    private static void assertAdmitSnapshot(AdmissionResult admission) {
        assertThat(admission.created()).isTrue();
        WorkflowSnapshot snapshot = admission.snapshot();
        assertThat(snapshot.status()).isEqualTo(WorkflowStatus.PENDING);
        assertThat(snapshot.version()).isZero();
        assertThat(snapshot.currentStep()).isNull();
        assertThat(snapshot.outputJson()).isNull();
        assertThat(snapshot.definitionVersion()).isEqualTo(1);
        assertThat(snapshot.steps()).hasSize(5);
        assertThat(snapshot.steps())
                .extracting(StepSnapshot::status)
                .containsOnly(StepStatus.PENDING);
        assertThat(snapshot.steps())
                .extracting(StepSnapshot::position)
                .containsExactly(0, 1, 2, 3, 4);
        assertThat(snapshot.steps())
                .extracting(StepSnapshot::attempt)
                .containsOnly(0);
    }

    /** New v2 code records the marker in the first completion and notifies before it ships. */
    @Test
    void versionedOrderRecordsTheMarkerAndNotifiesBeforeShipping() {
        OrderChange.deploy(VersionedOrderWorkflow.class);
        try {
            UUID id = startWorkflowService.start(command(
                    "v2-" + UUID.randomUUID(), "{\"customerId\":\"cust-9\"}")).snapshot().id();
            WorkflowInstanceEntity done = WorkflowAwait.awaitTerminal(instances, id, Duration.ofSeconds(30));

            assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
            assertThat(done.getVersion()).isEqualTo(11);
            assertThat(done.getCurrentStep()).isEqualTo("CREATE_SHIPMENT");
            assertThat(done.getOutputJson()).contains("CREATE_SHIPMENT");
            List<WorkflowEventEntity> events = history.read(id);
            assertThat(events).hasSize(25);
            assertThat(events.get(3).getEventType()).isEqualTo(HistoryEventType.MARKER_RECORDED);
            assertThat(events.get(3).getStepName()).isEqualTo(OrderChange.CHANGE_ID);
            assertThat(events.get(3).getAttempt()).isEqualTo(1);
            assertThat(events)
                    .filteredOn(event -> event.getEventType() == HistoryEventType.ACTIVITY_SCHEDULED)
                    .extracting(WorkflowEventEntity::getStepName)
                    .containsExactly("CREATE_ORDER", "RESERVE_INVENTORY", "PROCESS_PAYMENT",
                            "SEND_NOTIFICATION", "CREATE_SHIPMENT");
            assertThat(assertReplaysDeterministically(id)).isEqualTo(6);
        } finally {
            OrderChange.clear();
        }
    }

    /** Deploying code that does not call getVersion fails the task and leaves the execution open. */
    @Test
    void removingTheMarkerCallFailsTheTaskAndLeavesTheExecutionOpen() throws Exception {
        OrderChange.deploy(VersionedOrderWorkflow.class);
        ActivityBlockHook.install("CREATE_ORDER");
        try {
            UUID id = startWorkflowService.start(command(
                    "strip-" + UUID.randomUUID(), "{\"customerId\":\"cust-9\"}")).snapshot().id();
            assertThat(ActivityBlockHook.awaitBlocked("CREATE_ORDER", Duration.ofSeconds(30))).isTrue();
            assertThat(history.read(id)).extracting(WorkflowEventEntity::getEventType)
                    .contains(HistoryEventType.MARKER_RECORDED);
            OrderChange.clear();
            ActivityBlockHook.release("CREATE_ORDER");

            WorkflowEventEntity failed = awaitEvent(id, HistoryEventType.WORKFLOW_TASK_FAILED, Duration.ofSeconds(30));
            assertThat(failed.getError()).isEqualTo(CommandMatcher.NON_DETERMINISTIC);
            WorkflowInstanceEntity open = instances.findById(id).orElseThrow();
            assertThat(open.getStatus()).isEqualTo(WorkflowStatus.RUNNING);
            assertThat(open.getWorkflowTaskScheduledEventId()).isNotNull();
            assertThat(history.read(id)).extracting(WorkflowEventEntity::getEventType)
                    .doesNotContain(HistoryEventType.WORKFLOW_COMPLETED, HistoryEventType.WORKFLOW_FAILED);
        } finally {
            OrderChange.clear();
            ActivityBlockHook.clear();
        }
    }

    /** A binary whose minimum is above the recorded version fails the task and leaves the execution open. */
    @Test
    void recordedVersionBelowMinSupportedFailsTheTaskAndLeavesTheExecutionOpen() throws Exception {
        OrderChange.deploy(VersionedOrderWorkflow.class);
        ActivityBlockHook.install("CREATE_ORDER");
        try {
            UUID id = startWorkflowService.start(command(
                    "narrow-" + UUID.randomUUID(), "{\"customerId\":\"cust-9\"}")).snapshot().id();
            assertThat(ActivityBlockHook.awaitBlocked("CREATE_ORDER", Duration.ofSeconds(30))).isTrue();
            OrderChange.deploy(NarrowOrderWorkflow.class);
            ActivityBlockHook.release("CREATE_ORDER");

            WorkflowEventEntity failed = awaitEvent(id, HistoryEventType.WORKFLOW_TASK_FAILED, Duration.ofSeconds(30));
            assertThat(failed.getError()).isEqualTo(WorkflowExecutor.UNSUPPORTED_VERSION);
            assertThat(failed.getDetail()).isEqualTo(
                    "UNSUPPORTED_VERSION: changeId=" + OrderChange.CHANGE_ID + " version=1 supported=[2,2]");
            WorkflowInstanceEntity open = instances.findById(id).orElseThrow();
            assertThat(open.getStatus()).isEqualTo(WorkflowStatus.RUNNING);
            assertThat(open.getWorkflowTaskScheduledEventId()).isNotNull();
            assertThat(history.read(id)).extracting(WorkflowEventEntity::getEventType)
                    .doesNotContain(HistoryEventType.WORKFLOW_COMPLETED, HistoryEventType.WORKFLOW_FAILED);
        } finally {
            OrderChange.clear();
            ActivityBlockHook.clear();
        }
    }

    /**
     * Polls history until {@code type} is appended.
     *
     * @param workflowId execution id
     * @param type event to wait for
     * @param timeout maximum wait
     * @return the first matching event
     */
    private WorkflowEventEntity awaitEvent(UUID workflowId, HistoryEventType type, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            WorkflowEventEntity found = history.read(workflowId).stream()
                    .filter(event -> event.getEventType() == type)
                    .findFirst()
                    .orElse(null);
            if (found != null) {
                return found;
            }
            try {
                Thread.sleep(25);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted waiting for " + type, ex);
            }
        }
        throw new AssertionError("workflow " + workflowId + " did not record " + type);
    }

    /**
     * Decides every accepted workflow task again from its recorded prefix.
     *
     * @param workflowId closed execution
     * @return number of accepted workflow tasks checked
     */
    private int assertReplaysDeterministically(UUID workflowId) {
        List<HistoryEvent> events = history.readApi(workflowId);
        WorkflowInstanceEntity instance = instances.findById(workflowId).orElseThrow();
        OrderWorkflowDecider decider = new OrderWorkflowDecider();
        int accepted = 0;
        for (int i = 0; i < events.size(); i++) {
            HistoryEvent completed = events.get(i);
            if (completed.eventType() != HistoryEventType.WORKFLOW_TASK_COMPLETED) {
                continue;
            }
            long scheduled = completed.scheduledEventId();
            List<HistoryEvent> prefix = events.stream().filter(event -> event.eventId() <= scheduled).toList();
            List<WorkflowCommand> commands = decider.decide(new WorkflowTask(workflowId, "ORDER", 1, scheduled,
                    completed.attempt(), instance.getInputJson(), prefix));

            List<WorkflowCommand> appended = new ArrayList<>();
            for (int j = i + 1; j < events.size() && CommandMatcher.commandTypeOf(events.get(j).eventType()) != null;
                    j++) {
                appended.add(asCommand(events.get(j)));
            }
            assertThat(CommandMatcher.match(prefix, commands))
                    .as("workflow task %d", scheduled)
                    .isEqualTo(new CommandMatcher.Accepted(appended));
            accepted++;
        }
        List<WorkflowCommand> full = decider.decide(new WorkflowTask(workflowId, "ORDER", 1, events.size(), 1,
                instance.getInputJson(), events));
        assertThat(CommandMatcher.match(events, full)).isEqualTo(new CommandMatcher.Accepted(List.of()));
        return accepted;
    }

    private static WorkflowCommand asCommand(HistoryEvent event) {
        return switch (event.eventType()) {
            case ACTIVITY_SCHEDULED -> WorkflowCommand.scheduleActivity(event.activityName(), event.timeoutMillis());
            case MARKER_RECORDED -> WorkflowCommand.recordMarker(event.activityName(), event.attempt());
            case WORKFLOW_COMPLETED -> WorkflowCommand.completeWorkflow(event.payloadJson());
            case WORKFLOW_FAILED -> WorkflowCommand.failWorkflow(event.error());
            default -> throw new IllegalArgumentException("not a command event: " + event.eventType());
        };
    }

    private static List<HistoryEventType> activityRound(HistoryEventType result) {
        return List.of(HistoryEventType.WORKFLOW_TASK_COMPLETED, HistoryEventType.ACTIVITY_SCHEDULED,
                result, HistoryEventType.WORKFLOW_TASK_SCHEDULED);
    }

    private void assertMonotonicHistory(UUID workflowId, WorkflowStatus terminal) {
        List<WorkflowEventEntity> events = history.read(workflowId);
        assertThat(events).isNotEmpty();
        for (int i = 0; i < events.size(); i++) {
            assertThat(events.get(i).getEventId()).isEqualTo(i + 1L);
            assertThat(events.get(i).getWorkflowInstanceId()).isEqualTo(workflowId);
        }
        assertThat(events.get(events.size() - 1).getInstanceStatus()).isEqualTo(terminal);
    }

    private static StartWorkflowCommand command(String idempotencyKey, String inputJson) {
        return new StartWorkflowCommand("ORDER", idempotencyKey, inputJson);
    }
}
