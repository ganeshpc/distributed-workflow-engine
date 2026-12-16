package com.workflowengine.sdk;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Version markers: old history returns the default and emits no command, a new
 * execution records the maximum, and a recorded version outside the range fails
 * the workflow task.
 */
class VersionMarkerTest {

    private static final String CHANGE = "add-step";

    /** History from before the call keeps the old branch and does not gain a marker. */
    @Test
    void oldHistoryReturnsTheDefaultWithoutAMarker() {
        List<HistoryEvent> history = new ArrayList<>();
        history.add(admitted());
        history.add(task(2));
        history.add(completedTask(3, 2));
        history.add(scheduled(4, "old"));
        history.add(done(5, "old", 4));
        history.add(task(6));

        WorkflowRuntime.Decision decision = WorkflowRuntime.decide(Chooses.class, taskOf(history));

        assertThat(decision.failure()).isNull();
        assertThat(decision.commands()).containsExactly(
                WorkflowCommand.scheduleActivity("old", 1_000L),
                WorkflowCommand.completeWorkflow("ok"));
    }

    /** A new execution records the maximum and takes the new branch in the same command list. */
    @Test
    void newExecutionRecordsTheMaximumAndTakesTheNewBranch() {
        WorkflowRuntime.Decision decision = WorkflowRuntime.decide(Chooses.class, taskOf(List.of(admitted(), task(2))));

        assertThat(decision.failure()).isNull();
        assertThat(decision.commands()).containsExactly(
                WorkflowCommand.recordMarker(CHANGE, 1),
                WorkflowCommand.scheduleActivity("new", 1_000L));
    }

    /** Replay of a recorded marker returns that version and does not record a second one. */
    @Test
    void replayReturnsTheRecordedVersionOnce() {
        List<HistoryEvent> history = new ArrayList<>();
        history.add(admitted());
        history.add(task(2));
        history.add(completedTask(3, 2));
        history.add(marker(4, CHANGE, 1));
        history.add(scheduled(5, "new"));
        history.add(done(6, "new", 5));
        history.add(task(7));

        WorkflowRuntime.Decision decision = WorkflowRuntime.decide(Chooses.class, taskOf(history));

        assertThat(decision.failure()).isNull();
        assertThat(decision.commands()).containsExactly(
                WorkflowCommand.recordMarker(CHANGE, 1),
                WorkflowCommand.scheduleActivity("new", 1_000L),
                WorkflowCommand.completeWorkflow("ok"));
    }

    /** Dropping the getVersion call while history has the marker is non-determinism. */
    @Test
    void removingTheMarkerCallIsNonDeterministic() {
        List<HistoryEvent> history = new ArrayList<>();
        history.add(admitted());
        history.add(task(2));
        history.add(completedTask(3, 2));
        history.add(marker(4, CHANGE, 1));
        history.add(scheduled(5, "new"));
        history.add(done(6, "new", 5));
        history.add(task(7));
        history.add(completedTask(8, 7));
        history.add(event(9, HistoryEventType.WORKFLOW_COMPLETED, null, null, null, "\"new\"", null, null));

        assertThatThrownBy(() -> WorkflowReplayer.replay(Plain.class, taskOf(history)))
                .isInstanceOf(NonDeterministicWorkflowException.class)
                .hasMessageStartingWith("NON_DETERMINISTIC");
    }

    /** A recorded version below minSupported fails the task and produces no commands. */
    @Test
    void recordedVersionBelowMinSupportedFailsTheWorkflowTask() {
        List<HistoryEvent> history = new ArrayList<>();
        history.add(admitted());
        history.add(task(2));
        history.add(completedTask(3, 2));
        history.add(marker(4, CHANGE, 1));
        history.add(task(5));

        WorkflowRuntime.Decision decision = WorkflowRuntime.decide(Narrow.class, taskOf(history));

        assertThat(decision.commands()).isEmpty();
        assertThat(decision.failure()).isEqualTo("UNSUPPORTED_VERSION: changeId=add-step version=1 supported=[2,2]");
    }

    /** History with no marker is also outside a range that starts above the default. */
    @Test
    void defaultVersionBelowMinSupportedFailsTheWorkflowTask() {
        List<HistoryEvent> history = new ArrayList<>();
        history.add(admitted());
        history.add(task(2));
        history.add(completedTask(3, 2));
        history.add(scheduled(4, "old"));
        history.add(task(5));

        WorkflowRuntime.Decision decision = WorkflowRuntime.decide(Narrow.class, taskOf(history));

        assertThat(decision.commands()).isEmpty();
        assertThat(decision.failure()).isEqualTo(
                "UNSUPPORTED_VERSION: changeId=add-step version=-1 supported=[2,2]");
    }

    /** Two change ids at the frontier record two markers, in call order. */
    @Test
    void twoChangeIdsRecordTwoMarkers() {
        WorkflowRuntime.Decision decision = WorkflowRuntime.decide(Two.class, taskOf(List.of(admitted(), task(2))));

        assertThat(decision.failure()).isNull();
        assertThat(decision.commands()).containsExactly(
                WorkflowCommand.recordMarker("a", 1),
                WorkflowCommand.recordMarker("b", 2),
                WorkflowCommand.scheduleActivity("step", 1_000L));
    }

    /** patched is false on old history and records version 1 on a new execution. */
    @Test
    void patchedFollowsTheSameMarkerRule() {
        WorkflowRuntime.Decision oldRun = WorkflowRuntime.decide(Patches.class, taskOf(List.of(
                admitted(), task(2), completedTask(3, 2), scheduled(4, "old"), done(5, "old", 4), task(6))));
        WorkflowRuntime.Decision newRun = WorkflowRuntime.decide(Patches.class, taskOf(List.of(admitted(), task(2))));

        assertThat(oldRun.commands()).containsExactly(
                WorkflowCommand.scheduleActivity("old", 1_000L),
                WorkflowCommand.completeWorkflow("ok"));
        assertThat(newRun.commands()).containsExactly(
                WorkflowCommand.recordMarker("patch", 1),
                WorkflowCommand.scheduleActivity("new", 1_000L));
    }

    /** The version decision does not touch a clock, random source, or I/O. */
    @Test
    void versionDecisionDoesNotReadAClock() throws Exception {
        String session = bytecode(ReplaySession.class);
        String workflow = bytecode(Workflow.class);
        assertThat(session).doesNotContain("currentTimeMillis").doesNotContain("nanoTime");
        assertThat(workflow).doesNotContain("currentTimeMillis").doesNotContain("nanoTime")
                .doesNotContain("java/time/Instant");
    }

    private static String bytecode(Class<?> type) throws Exception {
        try (var in = type.getResourceAsStream(type.getSimpleName() + ".class")) {
            return new String(in.readAllBytes(), StandardCharsets.ISO_8859_1);
        }
    }

    private static WorkflowTask taskOf(List<HistoryEvent> history) {
        return new WorkflowTask(UUID.randomUUID(), "TEST", 1, history.getLast().eventId(), 1, "{}", history);
    }

    private static HistoryEvent admitted() {
        return event(1, HistoryEventType.WORKFLOW_ADMITTED, null, null, null, "{}", null, null);
    }

    private static HistoryEvent task(long id) {
        return event(id, HistoryEventType.WORKFLOW_TASK_SCHEDULED, null, null, 1, null, null, null);
    }

    private static HistoryEvent completedTask(long id, long scheduled) {
        return event(id, HistoryEventType.WORKFLOW_TASK_COMPLETED, null, scheduled, 1, null, null, null);
    }

    private static HistoryEvent marker(long id, String changeId, int version) {
        return event(id, HistoryEventType.MARKER_RECORDED, changeId, null, version, null, null, null);
    }

    private static HistoryEvent scheduled(long id, String activity) {
        return event(id, HistoryEventType.ACTIVITY_SCHEDULED, activity, null, 1, null, null, 1_000L);
    }

    private static HistoryEvent done(long id, String activity, long scheduled) {
        return event(id, HistoryEventType.ACTIVITY_COMPLETED, activity, scheduled, 1, "ok", null, null);
    }

    private static HistoryEvent event(long id, HistoryEventType type, String activity, Long scheduled,
                                      Integer attempt, String payload, String error, Long timeout) {
        return new HistoryEvent(id, type, activity, scheduled, attempt, payload, error, timeout);
    }

    /** Activity contract for the marker tests. */
    @ActivityInterface
    public interface Steps {
        /** The branch taken when no marker was recorded. */
        @ActivityMethod(name = "old")
        String old();

        /** The branch taken when the marker records version 1. */
        @ActivityMethod(name = "new")
        String newer();

        /** A step that follows two markers. */
        @ActivityMethod(name = "step")
        String step();
    }

    /** Branches on one change id. */
    public static final class Chooses implements RunnableWorkflow {
        private final Steps activities = Workflow.newActivityStub(Steps.class, ActivityOptions.startToClose(Duration.ofMillis(1_000)));

        /** {@inheritDoc} */
        @Override
        public String run(String input) {
            int version = Workflow.getVersion(CHANGE, Workflow.DEFAULT_VERSION, 1);
            Workflow.getVersion(CHANGE, Workflow.DEFAULT_VERSION, 1);
            if (version >= 1) {
                return activities.newer();
            }
            return activities.old();
        }
    }

    /** Schedules {@code new} with no version check, so a recorded marker disagrees. */
    public static final class Plain implements RunnableWorkflow {
        private final Steps activities = Workflow.newActivityStub(Steps.class, ActivityOptions.startToClose(Duration.ofMillis(1_000)));

        /** {@inheritDoc} */
        @Override
        public String run(String input) {
            return activities.newer();
        }
    }

    /** Accepts only version 2 of {@code add-step}. */
    public static final class Narrow implements RunnableWorkflow {
        /** {@inheritDoc} */
        @Override
        public String run(String input) {
            Workflow.getVersion(CHANGE, 2, 2);
            return "nope";
        }
    }

    /** Records two markers before parking. */
    public static final class Two implements RunnableWorkflow {
        private final Steps activities = Workflow.newActivityStub(Steps.class, ActivityOptions.startToClose(Duration.ofMillis(1_000)));

        /** {@inheritDoc} */
        @Override
        public String run(String input) {
            Workflow.getVersion("a", Workflow.DEFAULT_VERSION, 1);
            Workflow.getVersion("b", Workflow.DEFAULT_VERSION, 2);
            return activities.step();
        }
    }

    /** Uses {@link Workflow#patched}. */
    public static final class Patches implements RunnableWorkflow {
        private final Steps activities = Workflow.newActivityStub(Steps.class, ActivityOptions.startToClose(Duration.ofMillis(1_000)));

        /** {@inheritDoc} */
        @Override
        public String run(String input) {
            if (Workflow.patched("patch")) {
                return activities.newer();
            }
            return activities.old();
        }
    }

    /** Test workflow method. */
    @WorkflowInterface
    public interface RunnableWorkflow {
        /** Runs one replay. */
        @WorkflowMethod
        String run(String input);
    }
}
