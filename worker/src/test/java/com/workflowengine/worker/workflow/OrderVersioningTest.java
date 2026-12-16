package com.workflowengine.worker.workflow;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;
import com.workflowengine.sdk.NonDeterministicWorkflowException;
import com.workflowengine.sdk.UnsupportedWorkflowVersion;
import com.workflowengine.sdk.WorkflowReplayer;
import com.workflowengine.worker.WorkerTaskQueues;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * ORDER replay across a version marker. The recorded v1 history has no marker.
 * {@link VersionedOrderWorkflow} keeps that branch. A new execution records the
 * marker and notifies before it ships. A sticky task carries only the new
 * events; the listener prepends the cached prefix so the marker is still visible.
 */
class OrderVersioningTest {

    private static final String RESOURCE = "replay/order-completed.json";
    private static final long TIMEOUT = OrderWorkflow.ACTIVITY_TIMEOUT.toMillis();

    @AfterEach
    void resetDeploy() {
        OrderChange.clear();
    }

    /** A history recorded before the patch replays on the old branch. */
    @Test
    void v1HistoryReplaysOnTheOldBranch() {
        List<WorkflowCommand> commands = WorkflowReplayer.replayResource(VersionedOrderWorkflow.class, RESOURCE);

        assertThat(commands).extracting(this::label).containsExactly(
                "CREATE_ORDER", "RESERVE_INVENTORY", "PROCESS_PAYMENT",
                "CREATE_SHIPMENT", "SEND_NOTIFICATION", "COMPLETE");
        assertThat(commands).noneMatch(command -> command.recordMarker() != null);
    }

    /** A new execution records version 1 and the next task notifies before it ships. */
    @Test
    void newExecutionRecordsTheMarkerAndNotifiesBeforeShipping() {
        OrderChange.deploy(VersionedOrderWorkflow.class);
        OrderWorkflowDecider decider = new OrderWorkflowDecider();

        List<WorkflowCommand> first = decider.decide(new History().admitted().workflowTask().task());
        assertThat(first).containsExactly(
                WorkflowCommand.recordMarker(OrderChange.CHANGE_ID, 1),
                WorkflowCommand.scheduleActivity("CREATE_ORDER", TIMEOUT));

        History history = new History().admitted().workflowTask()
                .completedTask().marker(1).scheduled("CREATE_ORDER").completed("CREATE_ORDER").workflowTask()
                .completedTask().scheduled("RESERVE_INVENTORY").completed("RESERVE_INVENTORY").workflowTask()
                .completedTask().scheduled("PROCESS_PAYMENT").completed("PROCESS_PAYMENT").workflowTask();
        assertThat(decider.decide(history.task())).extracting(this::label).containsExactly(
                "MARKER:" + OrderChange.CHANGE_ID + ":1",
                "CREATE_ORDER", "RESERVE_INVENTORY", "PROCESS_PAYMENT", "SEND_NOTIFICATION");
    }

    /** Code that no longer calls getVersion disagrees with a history that has the marker. */
    @Test
    void removingTheMarkerCallIsNonDeterministic() {
        History history = new History().admitted().workflowTask()
                .completedTask().marker(1).scheduled("CREATE_ORDER").completed("CREATE_ORDER").workflowTask();
        history.events.add(new HistoryEvent(history.events.size() + 1L, HistoryEventType.WORKFLOW_TASK_COMPLETED,
                null, history.lastTask, 1, null, null, null));
        history.events.add(new HistoryEvent(history.events.size() + 1L, HistoryEventType.WORKFLOW_COMPLETED,
                null, null, null, "\"done\"", null, null));

        assertThatThrownBy(() -> WorkflowReplayer.replay(OrderWorkflowImpl.class, history.task()))
                .isInstanceOf(NonDeterministicWorkflowException.class)
                .hasMessageStartingWith("NON_DETERMINISTIC");
    }

    /** Version 1 is below the narrow binary's minimum, so the task fails and stays unclosed. */
    @Test
    void recordedVersionBelowMinSupportedFailsTheTask() {
        OrderChange.deploy(NarrowOrderWorkflow.class);
        History history = new History().admitted().workflowTask().completedTask().marker(1).workflowTask();

        assertThatThrownBy(() -> new OrderWorkflowDecider().decide(history.task()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("UNSUPPORTED_VERSION: changeId=" + OrderChange.CHANGE_ID + " version=1 supported=[2,2]");
        assertThat(UnsupportedWorkflowVersion.REASON).isEqualTo("UNSUPPORTED_VERSION");
    }

    /**
     * The first sticky delivery after a marker is recorded carries the marker in
     * the new events. The cache still holds only the history from before it.
     */
    @Test
    void stickyPartialTaskKeepsAMarkerThatArrivesInTheNewEvents() {
        OrderChange.deploy(VersionedOrderWorkflow.class);
        History history = new History().admitted().workflowTask()
                .completedTask().marker(1).scheduled("CREATE_ORDER").completed("CREATE_ORDER").workflowTask();
        WorkflowTask partial = history.partialAfter(2);
        assertThat(partial.partialHistory()).isTrue();
        assertThat(partial.history()).anyMatch(event -> event.eventType() == HistoryEventType.MARKER_RECORDED);

        List<WorkflowCommand> commands = replaySticky(history, 2, partial);
        assertThat(commands).extracting(this::label).startsWith(
                "MARKER:" + OrderChange.CHANGE_ID + ":1",
                "CREATE_ORDER", "RESERVE_INVENTORY");
    }

    /**
     * A later sticky delivery does not repeat the marker. Replay must still see
     * it in the cached prefix and stay on the recorded branch.
     */
    @Test
    void stickyPartialTaskReplaysMarkerFromTheCachedPrefix() {
        OrderChange.deploy(VersionedOrderWorkflow.class);
        History history = new History().admitted().workflowTask()
                .completedTask().marker(1).scheduled("CREATE_ORDER").completed("CREATE_ORDER").workflowTask()
                .completedTask().scheduled("RESERVE_INVENTORY").completed("RESERVE_INVENTORY").workflowTask();
        long cachedThrough = history.through(Long.MAX_VALUE).stream()
                .filter(event -> event.eventType() == HistoryEventType.WORKFLOW_TASK_SCHEDULED)
                .skip(1)
                .findFirst()
                .orElseThrow()
                .eventId();
        WorkflowTask partial = history.partialAfter(cachedThrough);
        assertThat(partial.history()).noneMatch(event -> event.eventType() == HistoryEventType.MARKER_RECORDED);

        List<WorkflowCommand> commands = replaySticky(history, cachedThrough, partial);
        assertThat(commands).extracting(this::label).startsWith(
                "MARKER:" + OrderChange.CHANGE_ID + ":1",
                "CREATE_ORDER", "RESERVE_INVENTORY", "PROCESS_PAYMENT");
        assertThat(commands).extracting(this::label).doesNotContain("SEND_NOTIFICATION");
    }

    /**
     * Expands a sticky task the way {@link WorkflowTaskListener} does, then decides it.
     *
     * @param history full history the engine has recorded
     * @param cachedThrough last event id the worker cached before this delivery
     * @param partial sticky task whose history is only the new events
     * @return the commands the SDK produced from the expanded history
     */
    private List<WorkflowCommand> replaySticky(History history, long cachedThrough, WorkflowTask partial) {
        StickyHistoryCache cache = new StickyHistoryCache(10);
        cache.put(history.id(), history.through(cachedThrough));
        // A cache hit does not publish, so the template is unused.
        WorkflowTaskListener listener = new WorkflowTaskListener(
                List.of(new OrderWorkflowDecider()),
                null,
                cache,
                new WorkerTaskQueues("workflow.tasks.", "activity.tasks.", "workflow.queries.",
                        "order-workflows", "order-activities", "sticky-worker-1", true),
                "workflow.task.results");
        WorkflowTask full = listener.prepare(partial);
        assertThat(full).isNotNull();
        assertThat(full.partialHistory()).isFalse();
        assertThat(full.history()).anyMatch(event -> event.eventType() == HistoryEventType.MARKER_RECORDED
                && OrderChange.CHANGE_ID.equals(event.activityName())
                && Integer.valueOf(1).equals(event.attempt()));
        return listener.decide(full).commands();
    }

    private String label(WorkflowCommand command) {
        return switch (command.type()) {
            case SCHEDULE_ACTIVITY -> command.scheduleActivity().activityName();
            case START_TIMER -> "TIMER:" + command.startTimer().timerId();
            case RECORD_MARKER -> "MARKER:" + command.recordMarker().changeId() + ":" + command.recordMarker().version();
            case COMPLETE_WORKFLOW -> "COMPLETE";
            case FAIL_WORKFLOW -> "FAIL";
            case START_CHILD_WORKFLOW -> "CHILD:" + command.startChild().workflowType();
            case CONTINUE_AS_NEW -> "CONTINUE";
            case CANCEL_WORKFLOW -> "CANCEL";
        };
    }

    /**
     * Hand-built history in engine event order. Command events are what replay matches.
     */
    private static final class History {
        private final List<HistoryEvent> events = new ArrayList<>();
        private final UUID workflowId = UUID.randomUUID();
        private long lastTask;

        private History admitted() {
            return add(HistoryEventType.WORKFLOW_ADMITTED, null, null, null, "{}", null, null);
        }

        private History workflowTask() {
            lastTask = events.size() + 1L;
            return add(HistoryEventType.WORKFLOW_TASK_SCHEDULED, null, null, 1, null, null, null);
        }

        private History completedTask() {
            return add(HistoryEventType.WORKFLOW_TASK_COMPLETED, null, lastTask, 1, null, null, null);
        }

        private History marker(int version) {
            return add(HistoryEventType.MARKER_RECORDED, OrderChange.CHANGE_ID, null, version, null, null, null);
        }

        private History scheduled(String activity) {
            return add(HistoryEventType.ACTIVITY_SCHEDULED, activity, null, 1, null, null, TIMEOUT);
        }

        private History completed(String activity) {
            long scheduled = events.stream()
                    .filter(event -> event.eventType() == HistoryEventType.ACTIVITY_SCHEDULED
                            && activity.equals(event.activityName()))
                    .reduce((first, second) -> second)
                    .orElseThrow()
                    .eventId();
            return add(HistoryEventType.ACTIVITY_COMPLETED, activity, scheduled, 1, "{\"ok\":true}", null, null);
        }

        private WorkflowTask task() {
            return new WorkflowTask(workflowId, "ORDER", 1, lastTask, 1, "{}", events);
        }

        private UUID id() {
            return workflowId;
        }

        private List<HistoryEvent> through(long eventId) {
            return events.stream().filter(event -> event.eventId() <= eventId).toList();
        }

        private WorkflowTask partialAfter(long seenEventId) {
            List<HistoryEvent> slice = events.stream().filter(event -> event.eventId() > seenEventId).toList();
            return new WorkflowTask(workflowId, "ORDER", 1, lastTask, 1, "{}",
                    slice, "token", "sticky-worker-1", true);
        }

        private History add(HistoryEventType type, String activity, Long scheduled, Integer attempt,
                            String payload, String error, Long timeout) {
            events.add(new HistoryEvent(events.size() + 1L, type, activity, scheduled, attempt, payload, error, timeout));
            return this;
        }
    }
}
