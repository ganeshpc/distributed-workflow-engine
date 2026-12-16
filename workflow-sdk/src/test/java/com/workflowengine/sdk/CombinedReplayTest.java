package com.workflowengine.sdk;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * One history that contains a version marker, a timer, a signal, and a child
 * replays through the SDK to the same commands.
 */
class CombinedReplayTest {

    private static final UUID CHILD = UUID.fromString("00000000-0000-0000-0000-000000000019");

    /** Marker, timer, signal, and child in one history stay aligned. */
    @Test
    void markerTimerSignalAndChildReplayTogether() {
        List<HistoryEvent> history = history();
        List<WorkflowCommand> commands = WorkflowReplayer.replay(Together.class, task(history));
        assertThat(commands).containsExactly(
                WorkflowCommand.recordMarker("combo", 1),
                WorkflowCommand.startTimer("1", 500L),
                WorkflowCommand.startChild("CHILD_ECHO", "{}", CHILD.toString()),
                WorkflowCommand.completeWorkflow("1:go:echo"));
        assertThat(WorkflowReplayer.replay(Together.class, task(history))).isEqualTo(commands);
    }

    private static WorkflowTask task(List<HistoryEvent> history) {
        return new WorkflowTask(UUID.randomUUID(), "COMBINED", 1, history.getLast().eventId(), 1, "{}", history);
    }

    private static List<HistoryEvent> history() {
        List<HistoryEvent> history = new ArrayList<>();
        history.add(plain(1, HistoryEventType.WORKFLOW_ADMITTED, null, null, null, "{}", null, null));
        history.add(plain(2, HistoryEventType.WORKFLOW_TASK_SCHEDULED, null, null, 1, null, null, null));
        history.add(plain(3, HistoryEventType.WORKFLOW_TASK_COMPLETED, null, 2L, 1, null, null, null));
        history.add(plain(4, HistoryEventType.MARKER_RECORDED, "combo", null, 1, null, null, null));
        history.add(named(5, HistoryEventType.TIMER_STARTED, null, null, null, null, null, 500L, "1"));
        history.add(named(6, HistoryEventType.TIMER_FIRED, null, 5L, null, null, null, null, "1"));
        history.add(named(7, HistoryEventType.WORKFLOW_SIGNALED, null, null, null, "go", null, null, "ping"));
        history.add(plain(8, HistoryEventType.WORKFLOW_TASK_SCHEDULED, null, null, 1, null, null, null));
        history.add(plain(9, HistoryEventType.WORKFLOW_TASK_COMPLETED, null, 8L, 1, null, null, null));
        history.add(new HistoryEvent(10, HistoryEventType.CHILD_WORKFLOW_STARTED, null, null, null, "{}",
                null, null, null, CHILD, "CHILD_ECHO"));
        history.add(new HistoryEvent(11, HistoryEventType.CHILD_WORKFLOW_COMPLETED, null, null, null, "echo",
                null, null, null, CHILD, null));
        history.add(plain(12, HistoryEventType.WORKFLOW_TASK_SCHEDULED, null, null, 1, null, null, null));
        history.add(plain(13, HistoryEventType.WORKFLOW_TASK_COMPLETED, null, 12L, 1, null, null, null));
        history.add(plain(14, HistoryEventType.WORKFLOW_COMPLETED, null, null, null, "1:go:echo", null, null));
        return history;
    }

    private static HistoryEvent plain(
            long id, HistoryEventType type, String activity, Long scheduled, Integer attempt,
            String payload, String error, Long timeout
    ) {
        return new HistoryEvent(id, type, activity, scheduled, attempt, payload, error, timeout);
    }

    private static HistoryEvent named(
            long id, HistoryEventType type, String activity, Long scheduled, Integer attempt,
            String payload, String error, Long timeout, String name
    ) {
        return new HistoryEvent(id, type, activity, scheduled, attempt, payload, error, timeout, name, null);
    }

    /**
     * Records a marker, sleeps, waits for {@code ping}, then runs a child.
     *
     * <p>Deterministic. The child id is copied from history.
     */
    public static class Together {

        private String signal;

        /**
         * Replays the combined history.
         *
         * @param input ignored
         * @return version, signal, and child result
         */
        @WorkflowMethod
        public String run(String input) {
            int version = Workflow.getVersion("combo", Workflow.DEFAULT_VERSION, 1);
            Workflow.sleep(Duration.ofMillis(500));
            Workflow.await(() -> signal != null);
            String child = Workflow.executeChild("CHILD_ECHO", "{}", null);
            return version + ":" + signal + ":" + child;
        }

        /**
         * Stores the signal body.
         *
         * @param payload signal JSON text
         */
        @SignalMethod
        public void ping(String payload) {
            signal = payload;
        }
    }
}
