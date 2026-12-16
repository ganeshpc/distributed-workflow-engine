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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A recorded timer and signal replay to the same commands, and a query reads
 * state without being a command.
 */
class TimerSignalReplayTest {

    /** The same history replayed twice produces the same commands. */
    @Test
    void recordedTimerAndSignalReplayDeterministically() {
        List<HistoryEvent> history = completed();
        List<WorkflowCommand> first = WorkflowReplayer.replay(Sample.class, task(history));
        List<WorkflowCommand> second = WorkflowReplayer.replay(Sample.class, task(history));
        assertThat(second).isEqualTo(first);
        assertThat(first).containsExactly(
                WorkflowCommand.startTimer("1", 1_000L),
                WorkflowCommand.completeWorkflow("\"go\""));
    }

    /** A different timer duration is non-determinism. */
    @Test
    void changedTimerDurationIsNonDeterministic() {
        List<HistoryEvent> history = new ArrayList<>(completed());
        HistoryEvent started = history.get(3);
        history.set(3, new HistoryEvent(
                started.eventId(), started.eventType(), null, null, null, null, null, 2_000L, "1", null));
        assertThatThrownBy(() -> WorkflowReplayer.replay(Sample.class, task(history)))
                .isInstanceOf(NonDeterministicWorkflowException.class)
                .hasMessageStartingWith("NON_DETERMINISTIC");
    }

    /** A query sees the field set before the unfired timer and is not a command. */
    @Test
    void queryReadsReplayState() {
        List<HistoryEvent> history = new ArrayList<>();
        history.add(event(1, HistoryEventType.WORKFLOW_ADMITTED, null, null, null, "{}", null, null, null));
        history.add(event(2, HistoryEventType.WORKFLOW_TASK_SCHEDULED, null, null, 1, null, null, null, null));
        history.add(event(3, HistoryEventType.WORKFLOW_TASK_COMPLETED, null, 2L, 1, null, null, null, null));
        history.add(event(4, HistoryEventType.TIMER_STARTED, null, null, null, null, null, 1_000L, "1"));
        WorkflowRuntime.QueryAnswer answer = WorkflowRuntime.query(Sample.class, task(history), "phase", null);
        assertThat(answer.failure()).isNull();
        assertThat(answer.result()).isEqualTo("sleeping");
    }

    private static WorkflowTask task(List<HistoryEvent> history) {
        return new WorkflowTask(UUID.randomUUID(), "TIMER_SIGNAL", 1, history.getLast().eventId(), 1, "{}", history);
    }

    private static List<HistoryEvent> completed() {
        List<HistoryEvent> history = new ArrayList<>();
        history.add(event(1, HistoryEventType.WORKFLOW_ADMITTED, null, null, null, "{}", null, null, null));
        history.add(event(2, HistoryEventType.WORKFLOW_TASK_SCHEDULED, null, null, 1, null, null, null, null));
        history.add(event(3, HistoryEventType.WORKFLOW_TASK_COMPLETED, null, 2L, 1, null, null, null, null));
        history.add(event(4, HistoryEventType.TIMER_STARTED, null, null, null, null, null, 1_000L, "1"));
        history.add(event(5, HistoryEventType.TIMER_FIRED, null, 4L, null, null, null, null, "1"));
        history.add(event(6, HistoryEventType.WORKFLOW_SIGNALED, null, null, null, "\"go\"", null, null, "ping"));
        history.add(event(7, HistoryEventType.WORKFLOW_TASK_SCHEDULED, null, null, 1, null, null, null, null));
        history.add(event(8, HistoryEventType.WORKFLOW_TASK_COMPLETED, null, 7L, 1, null, null, null, null));
        history.add(event(9, HistoryEventType.WORKFLOW_COMPLETED, null, null, null, "\"go\"", null, null, null));
        return history;
    }

    private static HistoryEvent event(
            long id, HistoryEventType type, String activity, Long scheduled, Integer attempt,
            String payload, String error, Long timeout, String name
    ) {
        return new HistoryEvent(id, type, activity, scheduled, attempt, payload, error, timeout, name, null);
    }

    /** Timer, then a signal, then the signal payload. */
    public static class Sample {

        private String phase = "init";
        private String signal;

        /**
         * Sleeps one second of engine time, then waits for {@code ping}.
         *
         * @param input ignored
         * @return the signal payload
         */
        @WorkflowMethod
        public String run(String input) {
            phase = "sleeping";
            Workflow.sleep(Duration.ofMillis(1_000));
            phase = "awake";
            Workflow.await(() -> signal != null);
            return signal;
        }

        /**
         * Stores the signal payload.
         *
         * @param payload JSON text
         */
        @SignalMethod
        public void ping(String payload) {
            signal = payload;
        }

        /**
         * Reports the phase reached before the current park.
         *
         * @return the phase
         */
        @QueryMethod
        public String phase() {
            return phase;
        }
    }
}
