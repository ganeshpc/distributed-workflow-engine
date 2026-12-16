package com.workflowengine.worker.workflow;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowCommandType;
import com.workflowengine.api.workflow.WorkflowTask;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Replays hand-built histories through the ORDER decider. No Spring, no Kafka:
 * the decider is a pure function of the workflow task.
 */
class OrderWorkflowDeciderTest {

    private static final long TIMEOUT = OrderWorkflowDecider.ACTIVITY_TIMEOUT.toMillis();

    private final OrderWorkflowDecider decider = new OrderWorkflowDecider();

    /** The first workflow task schedules only CREATE_ORDER. */
    @Test
    void firstTaskSchedulesTheFirstActivity() {
        History history = new History().admitted().workflowTask();

        List<WorkflowCommand> commands = decider.decide(history.task());

        assertThat(commands).containsExactly(WorkflowCommand.scheduleActivity("CREATE_ORDER", TIMEOUT));
    }

    /** Replay reproduces recorded commands and adds the next one after a recorded result. */
    @Test
    void replayReproducesRecordedCommandsThenExtends() {
        History history = new History().admitted().workflowTask()
                .completedTask().scheduled("CREATE_ORDER").completed("CREATE_ORDER", "{\"a\":1}")
                .workflowTask();

        List<WorkflowCommand> commands = decider.decide(history.task());

        assertThat(commands).containsExactly(
                WorkflowCommand.scheduleActivity("CREATE_ORDER", TIMEOUT),
                WorkflowCommand.scheduleActivity("RESERVE_INVENTORY", TIMEOUT));
    }

    /** All five results recorded: the workflow completes with the last output. */
    @Test
    void allResultsCompleteTheWorkflowWithTheLastOutput() {
        History history = new History().admitted().workflowTask();
        for (String activity : OrderWorkflowDecider.FORWARD_ACTIVITIES) {
            history.completedTask().scheduled(activity).completed(activity, "{\"activity\":\"" + activity + "\"}")
                    .workflowTask();
        }

        List<WorkflowCommand> commands = decider.decide(history.task());

        assertThat(commands).hasSize(6);
        assertThat(commands.get(5)).isEqualTo(
                WorkflowCommand.completeWorkflow("{\"activity\":\"SEND_NOTIFICATION\"}"));
    }

    /** A failure after two completed activities compensates them newest first. */
    @Test
    void paymentFailureCompensatesNewestFirstThenFails() {
        History history = new History().admitted().workflowTask()
                .completedTask().scheduled("CREATE_ORDER").completed("CREATE_ORDER", "{}").workflowTask()
                .completedTask().scheduled("RESERVE_INVENTORY").completed("RESERVE_INVENTORY", "{}").workflowTask()
                .completedTask().scheduled("PROCESS_PAYMENT").failed("PROCESS_PAYMENT", "STUB_FORCED_FAILURE")
                .workflowTask();

        assertThat(names(decider.decide(history.task()))).containsExactly(
                "CREATE_ORDER", "RESERVE_INVENTORY", "PROCESS_PAYMENT", "COMPENSATE_RESERVE_INVENTORY");

        history.completedTask().scheduled("COMPENSATE_RESERVE_INVENTORY")
                .completed("COMPENSATE_RESERVE_INVENTORY", "{}").workflowTask()
                .completedTask().scheduled("COMPENSATE_CREATE_ORDER")
                .completed("COMPENSATE_CREATE_ORDER", "{}").workflowTask();
        List<WorkflowCommand> done = decider.decide(history.task());
        assertThat(names(done)).containsExactly(
                "CREATE_ORDER", "RESERVE_INVENTORY", "PROCESS_PAYMENT",
                "COMPENSATE_RESERVE_INVENTORY", "COMPENSATE_CREATE_ORDER", "FAIL_WORKFLOW");
        assertThat(done.getLast()).isEqualTo(WorkflowCommand.failWorkflow("STUB_FORCED_FAILURE"));
    }

    /** A failure of the first activity has nothing to compensate. */
    @Test
    void firstActivityFailureFailsImmediately() {
        History history = new History().admitted().workflowTask()
                .completedTask().scheduled("CREATE_ORDER").failed("CREATE_ORDER", "STUB_FORCED_FAILURE")
                .workflowTask();

        assertThat(decider.decide(history.task())).containsExactly(
                WorkflowCommand.scheduleActivity("CREATE_ORDER", TIMEOUT),
                WorkflowCommand.failWorkflow("STUB_FORCED_FAILURE"));
    }

    /** A timed-out activity is a failure; a failed compensation fails with its own error. */
    @Test
    void compensationFailureFailsWithTheCompensationError() {
        History history = new History().admitted().workflowTask()
                .completedTask().scheduled("CREATE_ORDER").completed("CREATE_ORDER", "{}").workflowTask()
                .completedTask().scheduled("RESERVE_INVENTORY").timedOut("RESERVE_INVENTORY").workflowTask()
                .completedTask().scheduled("COMPENSATE_CREATE_ORDER")
                .failed("COMPENSATE_CREATE_ORDER", "STUB_FORCED_FAILURE").workflowTask();

        List<WorkflowCommand> commands = decider.decide(history.task());

        assertThat(names(commands)).containsExactly(
                "CREATE_ORDER", "RESERVE_INVENTORY", "COMPENSATE_CREATE_ORDER", "FAIL_WORKFLOW");
        assertThat(commands.getLast()).isEqualTo(WorkflowCommand.failWorkflow("STUB_FORCED_FAILURE"));
    }

    /** Same history, same commands: the decision is deterministic. */
    @Test
    void sameHistoryYieldsSameCommands() {
        History history = new History().admitted().workflowTask()
                .completedTask().scheduled("CREATE_ORDER").completed("CREATE_ORDER", "{}").workflowTask();

        assertThat(decider.decide(history.task())).isEqualTo(decider.decide(history.task()));
    }

    /** A definition version this code does not know is rejected. */
    @Test
    void unknownDefinitionVersionIsRejected() {
        WorkflowTask task = new History().admitted().workflowTask().task(2);

        assertThatThrownBy(() -> decider.decide(task)).isInstanceOf(IllegalArgumentException.class);
    }

    private static List<String> names(List<WorkflowCommand> commands) {
        return commands.stream()
                .map(command -> command.type() == WorkflowCommandType.SCHEDULE_ACTIVITY
                        ? command.scheduleActivity().activityName()
                        : command.type().name())
                .toList();
    }

    /**
     * Builds a history the way the engine records it. Activity events reference
     * their schedule event; workflow-task completions reference their task.
     */
    private static final class History {

        private final UUID workflowId = UUID.randomUUID();
        private final List<HistoryEvent> events = new ArrayList<>();
        private long lastTask;

        History admitted() {
            return add(HistoryEventType.WORKFLOW_ADMITTED, null, null, null, "{\"customerId\":\"c\"}", null, null);
        }

        History workflowTask() {
            add(HistoryEventType.WORKFLOW_TASK_SCHEDULED, null, null, 1, null, null, null);
            lastTask = events.getLast().eventId();
            return this;
        }

        History completedTask() {
            return add(HistoryEventType.WORKFLOW_TASK_COMPLETED, null, lastTask, 1, null, null, null);
        }

        History scheduled(String activity) {
            return add(HistoryEventType.ACTIVITY_SCHEDULED, activity, null, 1, null, null, TIMEOUT);
        }

        History completed(String activity, String output) {
            return add(HistoryEventType.ACTIVITY_COMPLETED, activity, scheduleOf(activity), 1, output, null, null);
        }

        History failed(String activity, String error) {
            return add(HistoryEventType.ACTIVITY_FAILED, activity, scheduleOf(activity), 1, null, error, null);
        }

        History timedOut(String activity) {
            return add(HistoryEventType.ACTIVITY_TIMED_OUT, activity, scheduleOf(activity), 1, null, "TIMED_OUT", null);
        }

        WorkflowTask task() {
            return task(OrderWorkflowDecider.VERSION);
        }

        WorkflowTask task(int definitionVersion) {
            return new WorkflowTask(workflowId, "ORDER", definitionVersion, lastTask, 1,
                    "{\"customerId\":\"c\"}", events);
        }

        private long scheduleOf(String activity) {
            return events.stream()
                    .filter(event -> event.eventType() == HistoryEventType.ACTIVITY_SCHEDULED
                            && activity.equals(event.activityName()))
                    .reduce((first, second) -> second)
                    .orElseThrow()
                    .eventId();
        }

        private History add(HistoryEventType type, String activity, Long scheduled, Integer attempt,
                            String payload, String error, Long timeout) {
            events.add(new HistoryEvent(events.size() + 1L, type, activity, scheduled, attempt, payload, error,
                    timeout, null, null, null));
            return this;
        }
    }
}
