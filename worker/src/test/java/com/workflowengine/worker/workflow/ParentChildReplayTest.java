package com.workflowengine.worker.workflow;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;
import com.workflowengine.sdk.WorkflowReplayer;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Replays a parent history that already contains a child result.
 *
 * <p>The SDK must reproduce the start command, including the child id history
 * recorded, and then complete with the child's result. A second replay of the
 * same history produces the same commands. No database and no Kafka.
 */
class ParentChildReplayTest {

    private static final UUID PARENT = UUID.fromString("00000000-0000-0000-0000-000000000019");
    private static final UUID CHILD = UUID.fromString("00000000-0000-0000-0000-00000000001a");
    private static final String INPUT = "{\"echo\":1}";

    /** A completed child is replayed to the same start and complete commands twice. */
    @Test
    void parentHistoryWithACompletedChildReplaysDeterministically() {
        List<WorkflowCommand> once = WorkflowReplayer.replay(ProbeWorkflows.ParentChildImpl.class, task(successHistory()));
        List<WorkflowCommand> twice = WorkflowReplayer.replay(ProbeWorkflows.ParentChildImpl.class, task(successHistory()));

        List<WorkflowCommand> expected = List.of(
                WorkflowCommand.startChild(ProbeWorkflows.CHILD, INPUT, CHILD.toString()),
                WorkflowCommand.completeWorkflow(INPUT));
        assertThat(once).containsExactlyElementsOf(expected);
        assertThat(twice).containsExactlyElementsOf(expected);
    }

    /** A failed child is caught and the parent completes with the caught failure. */
    @Test
    void parentHistoryWithAFailedChildCompletesWithTheCaughtFailure() {
        String caught = "{\"caught\":\"child-failed\"}";
        List<HistoryEvent> history = List.of(
                event(1, HistoryEventType.WORKFLOW_ADMITTED, INPUT, null, null, null),
                event(2, HistoryEventType.WORKFLOW_TASK_SCHEDULED, null, null, 1, null),
                event(3, HistoryEventType.WORKFLOW_TASK_COMPLETED, null, 2L, 1, null),
                childStarted(4),
                new HistoryEvent(5, HistoryEventType.CHILD_WORKFLOW_FAILED, null, null, null, null, "child-failed",
                        null, null, CHILD, null),
                event(6, HistoryEventType.WORKFLOW_TASK_SCHEDULED, null, null, 1, null),
                event(7, HistoryEventType.WORKFLOW_TASK_COMPLETED, null, 6L, 1, null),
                event(8, HistoryEventType.WORKFLOW_COMPLETED, caught, null, null, null));

        assertThat(WorkflowReplayer.replay(ProbeWorkflows.ParentChildImpl.class, task(history)))
                .containsExactly(
                        WorkflowCommand.startChild(ProbeWorkflows.CHILD, INPUT, CHILD.toString()),
                        WorkflowCommand.completeWorkflow(caught));
    }

    private static WorkflowTask task(List<HistoryEvent> history) {
        return new WorkflowTask(PARENT, ProbeWorkflows.PARENT, 1, history.getLast().eventId(), 1, INPUT, history);
    }

    private static List<HistoryEvent> successHistory() {
        return List.of(
                event(1, HistoryEventType.WORKFLOW_ADMITTED, INPUT, null, null, null),
                event(2, HistoryEventType.WORKFLOW_TASK_SCHEDULED, null, null, 1, null),
                event(3, HistoryEventType.WORKFLOW_TASK_COMPLETED, null, 2L, 1, null),
                childStarted(4),
                new HistoryEvent(5, HistoryEventType.CHILD_WORKFLOW_COMPLETED, null, null, null, INPUT, null, null,
                        null, CHILD, null),
                event(6, HistoryEventType.WORKFLOW_TASK_SCHEDULED, null, null, 1, null),
                event(7, HistoryEventType.WORKFLOW_TASK_COMPLETED, null, 6L, 1, null),
                event(8, HistoryEventType.WORKFLOW_COMPLETED, INPUT, null, null, null));
    }

    private static HistoryEvent childStarted(long id) {
        return new HistoryEvent(id, HistoryEventType.CHILD_WORKFLOW_STARTED, null, null, null, INPUT, null, null,
                null, CHILD, ProbeWorkflows.CHILD);
    }

    private static HistoryEvent event(
            long id, HistoryEventType type, String payload, Long scheduled, Integer attempt, UUID related) {
        return new HistoryEvent(id, type, null, scheduled, attempt, payload, null, null, null, related, null);
    }
}
