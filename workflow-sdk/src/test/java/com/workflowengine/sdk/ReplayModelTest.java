package com.workflowengine.sdk;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Blocking replay: an activity call parks the workflow thread, a recorded
 * result resumes it, and a missing result stops the function there.
 */
@Timeout(10)
class ReplayModelTest {

    private static final AtomicReference<String> THREAD = new AtomicReference<>();
    private static final AtomicBoolean AFTER = new AtomicBoolean();

    /** A call with no recorded result parks once and does not run the next line. */
    @Test
    void unresolvedActivityParksAndStopsTheFunction() {
        AFTER.set(false);
        int parks = ReplaySession.PARKS.get();

        WorkflowRuntime.Decision decision = WorkflowRuntime.decide(Stops.class, task(List.of(admitted(), workflowTask(2))));

        assertThat(decision.failure()).isNull();
        assertThat(decision.commands()).containsExactly(WorkflowCommand.scheduleActivity("step", 1_000L));
        assertThat(AFTER).isFalse();
        assertThat(ReplaySession.PARKS.get()).isEqualTo(parks + 1);
        assertThat(THREAD.get()).startsWith(ReplayDriver.THREAD_PREFIX);
        assertThat(THREAD.get()).isNotEqualTo(Thread.currentThread().getName());
        assertThat(ReplayDriver.BUSY.get()).isZero();
    }

    /** A recorded success resumes the parked call and the function continues. */
    @Test
    void recordedResultResumesTheParkedCall() {
        AFTER.set(false);
        List<HistoryEvent> history = new ArrayList<>();
        history.add(admitted());
        history.add(workflowTask(2));
        history.add(taskCompleted(3, 2));
        history.add(scheduled(4, "step"));
        history.add(completed(5, "step", 4, "\"ok\""));
        history.add(workflowTask(6));

        WorkflowRuntime.Decision decision = WorkflowRuntime.decide(Stops.class, task(history));

        assertThat(decision.failure()).isNull();
        assertThat(decision.commands()).containsExactly(
                WorkflowCommand.scheduleActivity("step", 1_000L),
                WorkflowCommand.completeWorkflow("\"ok\""));
        assertThat(AFTER).isTrue();
        assertThat(ReplayDriver.BUSY.get()).isZero();
    }

    /** A recorded failure is an exception the workflow can catch. */
    @Test
    void activityFailureIsCatchable() {
        List<HistoryEvent> history = new ArrayList<>();
        history.add(admitted());
        history.add(workflowTask(2));
        history.add(taskCompleted(3, 2));
        history.add(scheduled(4, "step"));
        history.add(failed(5, "step", 4, "NOPE"));
        history.add(workflowTask(6));

        WorkflowRuntime.Decision decision = WorkflowRuntime.decide(Catches.class, task(history));

        assertThat(decision.failure()).isNull();
        assertThat(decision.commands()).containsExactly(
                WorkflowCommand.scheduleActivity("step", 1_000L),
                WorkflowCommand.completeWorkflow("caught:NOPE"));
    }

    /** An uncaught activity failure closes the workflow instead of failing the task. */
    @Test
    void uncaughtActivityFailureFailsTheWorkflow() {
        List<HistoryEvent> history = new ArrayList<>();
        history.add(admitted());
        history.add(workflowTask(2));
        history.add(taskCompleted(3, 2));
        history.add(scheduled(4, "step"));
        history.add(failed(5, "step", 4, "NOPE"));
        history.add(workflowTask(6));

        WorkflowRuntime.Decision decision = WorkflowRuntime.decide(Stops.class, task(history));

        assertThat(decision.failure()).isNull();
        assertThat(decision.commands()).containsExactly(
                WorkflowCommand.scheduleActivity("step", 1_000L),
                WorkflowCommand.failWorkflow("NOPE"));
    }

    /** An unexpected exception fails the task and produces no commands. */
    @Test
    void unexpectedExceptionFailsTheWorkflowTask() {
        WorkflowRuntime.Decision decision = WorkflowRuntime.decide(Boom.class, task(List.of(admitted(), workflowTask(2))));

        assertThat(decision.failure()).contains("IllegalStateException").contains("boom");
        assertThat(decision.commands()).isEmpty();
        assertThat(ReplayDriver.BUSY.get()).isZero();
    }

    /** A deliberate workflow failure is a close command, not a task failure. */
    @Test
    void workflowFailureClosesTheExecution() {
        WorkflowRuntime.Decision decision = WorkflowRuntime.decide(GivesUp.class, task(List.of(admitted(), workflowTask(2))));

        assertThat(decision.failure()).isNull();
        assertThat(decision.commands()).containsExactly(WorkflowCommand.failWorkflow("done-for"));
    }

    /** A swapped activity is returned to the engine, and the replayer names it non-deterministic. */
    @Test
    void swappedActivityIsNonDeterministic() {
        List<HistoryEvent> history = new ArrayList<>();
        history.add(admitted());
        history.add(workflowTask(2));
        history.add(taskCompleted(3, 2));
        history.add(scheduled(4, "step"));
        history.add(completed(5, "step", 4, "\"ok\""));
        history.add(workflowTask(6));
        history.add(taskCompleted(7, 6));
        history.add(new HistoryEvent(8, HistoryEventType.WORKFLOW_COMPLETED, null, null, null, "\"ok\"", null, null,
                null, null, null));
        WorkflowTask recorded = task(history);

        WorkflowRuntime.Decision decision = WorkflowRuntime.decide(Swapped.class, recorded);
        assertThat(decision.failure()).isNull();
        assertThat(decision.commands()).containsExactly(WorkflowCommand.scheduleActivity("other", 1_000L));

        assertThatThrownBy(() -> WorkflowReplayer.replay(Swapped.class, recorded))
                .isInstanceOf(NonDeterministicWorkflowException.class)
                .hasMessageContaining("NON_DETERMINISTIC")
                .hasMessageContaining("other")
                .hasMessageContaining("step");
        assertThat(ReplayDriver.BUSY.get()).isZero();
    }

    /** Replays share a bounded pool and do not leave a thread parked. */
    @Test
    void threadsStayBoundedAndAreReleased() throws Exception {
        ExecutorService callers = Executors.newFixedThreadPool(WorkflowRuntime.MAX_WORKFLOW_THREADS);
        try {
            for (int i = 0; i < WorkflowRuntime.MAX_WORKFLOW_THREADS; i++) {
                callers.submit(() -> WorkflowRuntime.decide(Stops.class, task(List.of(admitted(), workflowTask(2)))));
            }
        } finally {
            callers.shutdown();
            assertThat(callers.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(ReplayDriver.BUSY.get()).isZero();
        assertThat(ReplayDriver.CREATED.get()).isLessThanOrEqualTo(WorkflowRuntime.MAX_WORKFLOW_THREADS);
    }

    /** Workflow-thread classes do not reference clocks, random values, or I/O. */
    @Test
    void workflowThreadClassesDoNotTouchClocksOrIo() throws Exception {
        for (Class<?> type : List.of(Workflow.class, ActivityStub.class, WorkflowInvocation.class,
                ReplaySession.class, HistoryView.class)) {
            String bytecode = bytecode(type);
            assertThat(bytecode).as(type.getName())
                    .doesNotContain("currentTimeMillis")
                    .doesNotContain("nanoTime")
                    .doesNotContain("randomUUID")
                    .doesNotContain("java/util/Random")
                    .doesNotContain("java/time/Instant")
                    .doesNotContain("java/time/Clock")
                    .doesNotContain("java/io/")
                    .doesNotContain("java/nio/")
                    .doesNotContain("java/net/Socket")
                    .doesNotContain("java/sql/");
        }
    }

    private static String bytecode(Class<?> type) throws Exception {
        try (var in = type.getResourceAsStream(type.getSimpleName() + ".class")) {
            return new String(in.readAllBytes(), java.nio.charset.StandardCharsets.ISO_8859_1);
        }
    }

    private static WorkflowTask task(List<HistoryEvent> history) {
        return new WorkflowTask(UUID.randomUUID(), "TEST", 1, history.getLast().eventId(), 1, "{}", history);
    }

    private static HistoryEvent admitted() {
        return new HistoryEvent(1, HistoryEventType.WORKFLOW_ADMITTED, null, null, null, "{}", null, null, null, null, null);
    }

    private static HistoryEvent workflowTask(long id) {
        return new HistoryEvent(id, HistoryEventType.WORKFLOW_TASK_SCHEDULED, null, null, 1, null, null, null, null, null, null);
    }

    private static HistoryEvent taskCompleted(long id, long scheduled) {
        return new HistoryEvent(id, HistoryEventType.WORKFLOW_TASK_COMPLETED, null, scheduled, 1, null, null, null, null, null, null);
    }

    private static HistoryEvent scheduled(long id, String activity) {
        return new HistoryEvent(id, HistoryEventType.ACTIVITY_SCHEDULED, activity, null, 1, null, null, 1_000L, null, null, null);
    }

    private static HistoryEvent completed(long id, String activity, long scheduled, String output) {
        return new HistoryEvent(id, HistoryEventType.ACTIVITY_COMPLETED, activity, scheduled, 1, output, null, null, null, null, null);
    }

    private static HistoryEvent failed(long id, String activity, long scheduled, String error) {
        return new HistoryEvent(id, HistoryEventType.ACTIVITY_FAILED, activity, scheduled, 1, null, error, null, null, null, null);
    }

    /** Activity contract for the replay tests. */
    @ActivityInterface
    public interface Steps {

        /** Schedules {@code step}. */
        @ActivityMethod(name = "step")
        String step();

        /** Schedules {@code other}. */
        @ActivityMethod(name = "other")
        String other();
    }

    /** Parks on {@code step}, then records that the line after the call ran. */
    public static class Stops implements WorkflowRunnable {
        private final Steps activities = Workflow.newActivityStub(Steps.class, ActivityOptions.startToClose(Duration.ofMillis(1_000)));

        /** {@inheritDoc} */
        @Override
        public String run(String input) {
            THREAD.set(Thread.currentThread().getName());
            String value = activities.step();
            AFTER.set(true);
            return value;
        }
    }

    /** Catches an activity failure and completes with its error. */
    public static class Catches implements WorkflowRunnable {
        private final Steps activities = Workflow.newActivityStub(Steps.class, ActivityOptions.startToClose(Duration.ofMillis(1_000)));

        /** {@inheritDoc} */
        @Override
        public String run(String input) {
            try {
                return activities.step();
            } catch (ActivityFailure failure) {
                return "caught:" + failure.getError();
            }
        }
    }

    /** Throws an exception that is not an activity or workflow failure. */
    public static class Boom {
        /** Fails the workflow task. */
        @WorkflowMethod
        public void run(String input) {
            throw new IllegalStateException("boom");
        }
    }

    /** Fails the execution on purpose. */
    public static class GivesUp {
        /** Closes the workflow. */
        @WorkflowMethod
        public void run(String input) {
            throw new WorkflowFailure("done-for");
        }
    }

    /** Schedules {@code other} where history recorded {@code step}. */
    public static class Swapped implements WorkflowRunnable {
        private final Steps activities = Workflow.newActivityStub(Steps.class, ActivityOptions.startToClose(Duration.ofMillis(1_000)));

        /** {@inheritDoc} */
        @Override
        public String run(String input) {
            return activities.other();
        }
    }

    /** Test workflow method shared by the classes that return a string. */
    @WorkflowInterface
    public interface WorkflowRunnable {
        /** Runs one replay. */
        @WorkflowMethod
        String run(String input);
    }
}
