package com.workflowengine.runtime;

import com.workflowengine.api.StartWorkflowCommand;
import com.workflowengine.api.StepStatus;
import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.api.activity.ActivityCompletion;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTaskCompletion;
import com.workflowengine.application.StartWorkflowService;
import com.workflowengine.matching.TaskAttemptEntity;
import com.workflowengine.matching.TaskAttemptRepository;
import com.workflowengine.matching.TaskKind;
import com.workflowengine.history.WorkflowEventEntity;
import com.workflowengine.history.WorkflowHistory;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import com.workflowengine.persistence.WorkflowInstanceRepository;
import com.workflowengine.persistence.WorkflowStepEntity;
import com.workflowengine.support.KafkaWorkers;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Server-side acceptance of workflow-task commands, driven by hand.
 *
 * <p>No worker runs: workflow and activity tasks go to topics nobody reads, and
 * the test calls {@link WorkflowExecutor} with the completions a worker would
 * send. That makes it possible to send commands a correct decider never would:
 * a command that disagrees with history must fail the workflow task and append
 * nothing for any of its commands. Postgres and Kafka are Testcontainers.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
        "workflow.dispatch.workflow-task-topic-prefix=nobody.workflow.tasks.",
        "workflow.dispatch.activity-task-topic-prefix=nobody.activity.tasks.",
        "spring.kafka.consumer.group-id=workflow-task-test-activity-results",
        "workflow.dispatch.workflow-task-results-group=workflow-task-test-workflow-results",
        "workflow.recovery.enabled=false",
        "workflow.timeout.enabled=false"
})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@Testcontainers
class WorkflowTaskTest {

    private static final long TIMEOUT = 300_000L;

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
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired
    private StartWorkflowService startWorkflowService;

    @Autowired
    private WorkflowExecutor executor;

    @Autowired
    private WorkflowHistory history;

    @Autowired
    private WorkflowInstanceRepository instances;

    @Autowired
    private TaskAttemptRepository attempts;

    /** A forged token, and a token already used, append no event. */
    @Test
    void forgedAndStaleTokenAppendNoEvent() {
        UUID id = admit();
        int before = history.read(id).size();
        int version = load(id).getVersion();

        executor.onWorkflowTaskCompleted(new WorkflowTaskCompletion(
                id, 2, 1, List.of(schedule("CREATE_ORDER")), null, UUID.randomUUID().toString(), null, false));

        assertThat(history.read(id)).hasSize(before);
        assertThat(load(id).getVersion()).isEqualTo(version);

        WorkflowTaskCompletion real = completion(id, 2, 1, schedule("CREATE_ORDER"));
        executor.onWorkflowTaskCompleted(real);
        int afterAccept = history.read(id).size();
        int versionAfterAccept = load(id).getVersion();
        assertThat(afterAccept).isGreaterThan(before);

        executor.onWorkflowTaskCompleted(real);
        executor.onActivityResult(new ActivityCompletion(
                id, "CREATE_ORDER", 1, true, "{}", null, UUID.randomUUID().toString()));

        assertThat(history.read(id)).hasSize(afterAccept);
        assertThat(load(id).getVersion()).isEqualTo(versionAfterAccept);
    }

    /** A command that disagrees with recorded history fails the task and appends no command. */
    @Test
    void nonDeterministicCommandFailsTheWorkflowTaskWithoutAppending() {
        UUID id = admit();
        executor.onWorkflowTaskCompleted(completion(id, 2, 1, schedule("CREATE_ORDER")));
        executor.onActivityResult(activity(id, "CREATE_ORDER", 1, true, "{\"ok\":true}", null));
        assertThat(load(id).getWorkflowTaskScheduledEventId()).isEqualTo(6L);
        assertThat(load(id).getVersion()).isEqualTo(2);

        executor.onWorkflowTaskCompleted(completion(id, 6, 1, schedule("RESERVE_INVENTORY")));

        List<WorkflowEventEntity> events = history.read(id);
        assertThat(events).extracting(WorkflowEventEntity::getEventType).containsExactly(
                HistoryEventType.WORKFLOW_ADMITTED,
                HistoryEventType.WORKFLOW_TASK_SCHEDULED,
                HistoryEventType.WORKFLOW_TASK_COMPLETED,
                HistoryEventType.ACTIVITY_SCHEDULED,
                HistoryEventType.ACTIVITY_COMPLETED,
                HistoryEventType.WORKFLOW_TASK_SCHEDULED,
                HistoryEventType.WORKFLOW_TASK_FAILED,
                HistoryEventType.WORKFLOW_TASK_SCHEDULED);
        WorkflowEventEntity failed = events.get(6);
        assertThat(failed.getScheduledEventId()).isEqualTo(6L);
        assertThat(failed.getAttempt()).isEqualTo(1);
        assertThat(failed.getError()).isEqualTo(CommandMatcher.NON_DETERMINISTIC);
        assertThat(failed.getDetail()).contains("RESERVE_INVENTORY", "CREATE_ORDER");
        assertThat(events.get(7).getAttempt()).isEqualTo(2);

        WorkflowInstanceEntity instance = load(id);
        assertThat(instance.getVersion()).isEqualTo(3);
        assertThat(instance.getStatus()).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(instance.getWorkflowTaskScheduledEventId()).isEqualTo(8L);
        assertThat(instance.getWorkflowTaskAttempt()).isEqualTo(2);
        WorkflowStepEntity reserve = step(instance, "RESERVE_INVENTORY");
        assertThat(reserve.getStatus()).isEqualTo(StepStatus.PENDING);
        assertThat(reserve.getAttempt()).isZero();

        executor.onWorkflowTaskCompleted(completion(id, 8, 2, schedule("CREATE_ORDER"), schedule("RESERVE_INVENTORY")));

        WorkflowInstanceEntity accepted = load(id);
        assertThat(accepted.getVersion()).isEqualTo(4);
        assertThat(accepted.getWorkflowTaskScheduledEventId()).isNull();
        assertThat(step(accepted, "RESERVE_INVENTORY").getStatus()).isEqualTo(StepStatus.RUNNING);
        assertThat(step(accepted, "RESERVE_INVENTORY").getScheduledEventId()).isEqualTo(10L);
        assertThat(history.read(id)).extracting(WorkflowEventEntity::getEventType).endsWith(
                HistoryEventType.WORKFLOW_TASK_COMPLETED, HistoryEventType.ACTIVITY_SCHEDULED);
    }

    /** Completions for a task that is no longer outstanding append nothing. */
    @Test
    void staleCompletionsAndDuplicateResultsAreDiscarded() {
        UUID id = admit();
        WorkflowTaskCompletion first = completion(id, 2, 1, schedule("CREATE_ORDER"));
        executor.onWorkflowTaskCompleted(first);
        ActivityCompletion create = activity(id, "CREATE_ORDER", 1, true, "{}", null);
        executor.onActivityResult(create);
        long eventsBefore = history.read(id).size();
        int versionBefore = load(id).getVersion();

        executor.onWorkflowTaskCompleted(first);
        executor.onWorkflowTaskCompleted(completion(id, 6, 2, schedule("CREATE_ORDER")));
        executor.onActivityResult(create);
        executor.onActivityResult(activity(id, "RESERVE_INVENTORY", 1, true, "{}", null));

        assertThat(history.read(id)).hasSize((int) eventsBefore);
        assertThat(load(id).getVersion()).isEqualTo(versionBefore);
    }

    /** A worker-reported failure and an invalid extension both fail the task; a closed execution ignores more. */
    @Test
    void workerFailureAndBadCommandFailTheTaskThenACloseIsFinal() {
        UUID id = admit();

        executor.onWorkflowTaskCompleted(new WorkflowTaskCompletion(
                id, 2, 1, List.of(), "DECIDER_EXCEPTION:boom", token(id, TaskKind.WORKFLOW, 2, 1), null, false));
        executor.onWorkflowTaskCompleted(completion(id, 4, 2,
                WorkflowCommand.completeWorkflow("{}"), schedule("CREATE_ORDER")));
        executor.onWorkflowTaskCompleted(completion(id, 6, 3, WorkflowCommand.completeWorkflow("{\"done\":true}")));
        executor.onWorkflowTaskCompleted(completion(id, 6, 3, WorkflowCommand.completeWorkflow("{\"done\":true}")));

        List<WorkflowEventEntity> events = history.read(id);
        assertThat(events).extracting(WorkflowEventEntity::getEventType).containsExactly(
                HistoryEventType.WORKFLOW_ADMITTED,
                HistoryEventType.WORKFLOW_TASK_SCHEDULED,
                HistoryEventType.WORKFLOW_TASK_FAILED,
                HistoryEventType.WORKFLOW_TASK_SCHEDULED,
                HistoryEventType.WORKFLOW_TASK_FAILED,
                HistoryEventType.WORKFLOW_TASK_SCHEDULED,
                HistoryEventType.WORKFLOW_TASK_COMPLETED,
                HistoryEventType.WORKFLOW_COMPLETED);
        assertThat(events.get(2).getError()).isEqualTo(WorkflowExecutor.WORKER_FAILURE);
        assertThat(events.get(2).getDetail()).isEqualTo("DECIDER_EXCEPTION:boom");
        assertThat(events.get(4).getError()).isEqualTo(CommandMatcher.BAD_COMMAND);
        assertThat(events.get(5).getAttempt()).isEqualTo(3);

        WorkflowInstanceEntity done = load(id);
        assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(done.getOutputJson()).contains("done");
        assertThat(done.getVersion()).isEqualTo(3);
        assertThat(done.getSteps()).extracting(WorkflowStepEntity::getStatus).containsOnly(StepStatus.PENDING);
    }

    /**
     * A marker is appended in the workflow-task completion, so {@code version} rises by one.
     * A later completion that omits the marker fails the task and leaves the execution open.
     */
    @Test
    void markerIsAppendedWithTheTaskAndOmittingItFailsWithoutClosing() {
        UUID id = admit();
        assertThat(load(id).getVersion()).isZero();

        executor.onWorkflowTaskCompleted(completion(id, 2, 1,
                WorkflowCommand.recordMarker("order-notify-before-ship", 1),
                schedule("CREATE_ORDER")));

        WorkflowInstanceEntity running = load(id);
        assertThat(running.getVersion()).isEqualTo(1);
        assertThat(running.getStatus()).isEqualTo(WorkflowStatus.RUNNING);
        List<WorkflowEventEntity> events = history.read(id);
        assertThat(events).extracting(WorkflowEventEntity::getEventType).containsExactly(
                HistoryEventType.WORKFLOW_ADMITTED,
                HistoryEventType.WORKFLOW_TASK_SCHEDULED,
                HistoryEventType.WORKFLOW_TASK_COMPLETED,
                HistoryEventType.MARKER_RECORDED,
                HistoryEventType.ACTIVITY_SCHEDULED);
        WorkflowEventEntity marker = events.get(3);
        assertThat(marker.getStepName()).isEqualTo("order-notify-before-ship");
        assertThat(marker.getAttempt()).isEqualTo(1);
        assertThat(marker.getStepStatus()).isNull();

        executor.onActivityResult(activity(id, "CREATE_ORDER", 1, true, "{\"ok\":true}", null));
        assertThat(load(id).getVersion()).isEqualTo(2);
        assertThat(load(id).getStatus()).isEqualTo(WorkflowStatus.RUNNING);

        executor.onWorkflowTaskCompleted(completion(id, 7, 1,
                schedule("CREATE_ORDER"), schedule("RESERVE_INVENTORY")));

        WorkflowInstanceEntity open = load(id);
        assertThat(open.getStatus()).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(open.getVersion()).isEqualTo(3);
        assertThat(open.getWorkflowTaskScheduledEventId()).isNotNull();
        assertThat(open.getWorkflowTaskAttempt()).isEqualTo(2);
        List<WorkflowEventEntity> after = history.read(id);
        assertThat(after).extracting(WorkflowEventEntity::getEventType).containsExactly(
                HistoryEventType.WORKFLOW_ADMITTED,
                HistoryEventType.WORKFLOW_TASK_SCHEDULED,
                HistoryEventType.WORKFLOW_TASK_COMPLETED,
                HistoryEventType.MARKER_RECORDED,
                HistoryEventType.ACTIVITY_SCHEDULED,
                HistoryEventType.ACTIVITY_COMPLETED,
                HistoryEventType.WORKFLOW_TASK_SCHEDULED,
                HistoryEventType.WORKFLOW_TASK_FAILED,
                HistoryEventType.WORKFLOW_TASK_SCHEDULED);
        assertThat(after.get(7).getError()).isEqualTo(CommandMatcher.NON_DETERMINISTIC);
        assertThat(after).extracting(WorkflowEventEntity::getEventType)
                .doesNotContain(HistoryEventType.WORKFLOW_COMPLETED, HistoryEventType.WORKFLOW_FAILED);
        assertThat(step(open, "RESERVE_INVENTORY").getStatus()).isEqualTo(StepStatus.PENDING);
    }

    /** A worker that cannot support the recorded version fails the task and leaves the execution open. */
    @Test
    void unsupportedVersionFailsTheWorkflowTaskWithoutClosing() {
        UUID id = admit();

        executor.onWorkflowTaskCompleted(new WorkflowTaskCompletion(id, 2, 1, List.of(),
                "UNSUPPORTED_VERSION: changeId=order-notify-before-ship version=1 supported=[2,2]",
                token(id, TaskKind.WORKFLOW, 2, 1), null, false));

        WorkflowInstanceEntity open = load(id);
        assertThat(open.getStatus()).isEqualTo(WorkflowStatus.PENDING);
        assertThat(open.getWorkflowTaskScheduledEventId()).isNotNull();
        assertThat(open.getWorkflowTaskAttempt()).isEqualTo(2);
        List<WorkflowEventEntity> events = history.read(id);
        assertThat(events.get(2).getEventType()).isEqualTo(HistoryEventType.WORKFLOW_TASK_FAILED);
        assertThat(events.get(2).getError()).isEqualTo(WorkflowExecutor.UNSUPPORTED_VERSION);
        assertThat(events.get(2).getDetail()).isEqualTo(
                "UNSUPPORTED_VERSION: changeId=order-notify-before-ship version=1 supported=[2,2]");
        assertThat(events).extracting(WorkflowEventEntity::getEventType)
                .doesNotContain(HistoryEventType.WORKFLOW_FAILED, HistoryEventType.WORKFLOW_COMPLETED,
                        HistoryEventType.MARKER_RECORDED);
    }

    /** A result that arrives while a workflow task is outstanding gets a follow-up task after it completes. */
    @Test
    void resultTheWorkerDidNotSeeSchedulesAFollowUpTask() {
        UUID id = admit();
        executor.onWorkflowTaskCompleted(completion(id, 2, 1,
                schedule("CREATE_ORDER"), schedule("RESERVE_INVENTORY")));
        executor.onActivityResult(activity(id, "CREATE_ORDER", 1, true, "{}", null));
        assertThat(load(id).getWorkflowTaskScheduledEventId()).isEqualTo(7L);
        executor.onActivityResult(activity(id, "RESERVE_INVENTORY", 1, false, null, "BROKEN"));
        assertThat(load(id).getWorkflowTaskScheduledEventId()).isEqualTo(7L);

        executor.onWorkflowTaskCompleted(completion(id, 7, 1,
                schedule("CREATE_ORDER"), schedule("RESERVE_INVENTORY")));

        List<WorkflowEventEntity> events = history.read(id);
        assertThat(events.subList(6, events.size())).extracting(WorkflowEventEntity::getEventType).containsExactly(
                HistoryEventType.WORKFLOW_TASK_SCHEDULED,
                HistoryEventType.ACTIVITY_FAILED,
                HistoryEventType.WORKFLOW_TASK_COMPLETED,
                HistoryEventType.WORKFLOW_TASK_SCHEDULED);
        WorkflowInstanceEntity instance = load(id);
        assertThat(instance.getWorkflowTaskScheduledEventId()).isEqualTo(10L);
        assertThat(instance.getWorkflowTaskAttempt()).isEqualTo(1);
        assertThat(step(instance, "RESERVE_INVENTORY").getStatus()).isEqualTo(StepStatus.FAILED);
        assertThat(step(instance, "RESERVE_INVENTORY").getError()).isEqualTo("BROKEN");
    }

    private UUID admit() {
        return startWorkflowService.start(new StartWorkflowCommand(
                "ORDER", "manual-" + UUID.randomUUID(), "{\"customerId\":\"cust-9\"}")).snapshot().id();
    }

    private WorkflowInstanceEntity load(UUID id) {
        return instances.findById(id).orElseThrow();
    }

    private static WorkflowStepEntity step(WorkflowInstanceEntity instance, String name) {
        return instance.getSteps().stream().filter(step -> step.getName().equals(name)).findFirst().orElseThrow();
    }

    private WorkflowTaskCompletion completion(UUID id, long scheduledEventId, int attempt,
                                              WorkflowCommand... commands) {
        return new WorkflowTaskCompletion(
                id, scheduledEventId, attempt, List.of(commands), null,
                token(id, TaskKind.WORKFLOW, scheduledEventId, attempt), null, false);
    }

    private ActivityCompletion activity(
            UUID id, String step, int attempt, boolean success, String output, String error
    ) {
        String token = attempts.findByWorkflowInstanceIdAndKind(id, TaskKind.ACTIVITY).stream()
                .filter(row -> step.equals(row.getActivityName()) && row.getAttempt() == attempt)
                .map(TaskAttemptEntity::getToken)
                .findFirst()
                .orElseGet(() -> UUID.randomUUID().toString());
        return new ActivityCompletion(id, step, attempt, success, output, error, token);
    }

    private String token(UUID id, TaskKind kind, long scheduledEventId, int attempt) {
        return attempts.findByWorkflowInstanceIdAndKindAndScheduledEventIdAndAttempt(
                        id, kind, scheduledEventId, attempt)
                .map(TaskAttemptEntity::getToken)
                .orElseGet(() -> UUID.randomUUID().toString());
    }

    private static WorkflowCommand schedule(String activity) {
        return WorkflowCommand.scheduleActivity(activity, TIMEOUT);
    }
}
