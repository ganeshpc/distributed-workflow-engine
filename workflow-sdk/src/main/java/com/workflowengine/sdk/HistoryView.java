package com.workflowengine.sdk;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowCommandType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Read-only index of one workflow task's history for replay.
 *
 * <p>Command events are {@code ACTIVITY_SCHEDULED}, {@code TIMER_STARTED},
 * {@code MARKER_RECORDED}, {@code WORKFLOW_COMPLETED}, {@code WORKFLOW_FAILED},
 * {@code WORKFLOW_CANCELED}, {@code CHILD_WORKFLOW_STARTED}, and
 * {@code WORKFLOW_CONTINUED_AS_NEW}, in the order the engine recorded them.
 * That is the same set {@code CommandMatcher} compares.
 * {@code WORKFLOW_CANCEL_REQUESTED} is remembered so a later yield can observe
 * cancellation. It is not a command. A marker's change id is
 * {@link HistoryEvent#activityName()} and its version is
 * {@link HistoryEvent#attempt()}. A marker, a timer, and a child start are all
 * command positions. Activity results are indexed by activity name, which
 * Phase 14 uses as the activity's identity. A later result for the same name
 * replaces the earlier one. Signals stay in history order. A timer is fired
 * when history contains {@code TIMER_FIRED} for its {@code TIMER_STARTED}
 * event. Child results are indexed by the child lineage id on
 * {@code CHILD_WORKFLOW_COMPLETED} and {@code CHILD_WORKFLOW_FAILED}.
 *
 * <p>Built once per task on the caller thread and then only read. Safe to
 * share with the workflow thread. It does not read a clock or the projection.
 */
final class HistoryView {

    private final List<HistoryEvent> commands;
    private final Map<String, ActivityOutcome> outcomes;
    private final List<Signal> signals;
    private final Set<Long> firedTimers;
    private final Map<String, ChildOutcome> children;
    private final Long cancelEventId;

    private HistoryView(
            List<HistoryEvent> commands,
            Map<String, ActivityOutcome> outcomes,
            List<Signal> signals,
            Set<Long> firedTimers,
            Map<String, ChildOutcome> children,
            Long cancelEventId
    ) {
        this.commands = commands;
        this.outcomes = outcomes;
        this.signals = signals;
        this.firedTimers = firedTimers;
        this.children = children;
        this.cancelEventId = cancelEventId;
    }

    /**
     * Indexes {@code history}.
     *
     * @param history recorded events, oldest first; not null
     * @return the view
     */
    static HistoryView of(List<HistoryEvent> history) {
        List<HistoryEvent> commands = new ArrayList<>();
        Map<String, ActivityOutcome> outcomes = new HashMap<>();
        List<Signal> signals = new ArrayList<>();
        Set<Long> firedTimers = new HashSet<>();
        Map<String, ChildOutcome> children = new HashMap<>();
        Long cancelEventId = null;
        for (HistoryEvent event : history) {
            if (commandType(event.eventType()) != null) {
                commands.add(event);
            }
            switch (event.eventType()) {
                case ACTIVITY_COMPLETED -> outcomes.put(event.activityName(),
                        new ActivityOutcome(true, event.payloadJson(), null));
                case ACTIVITY_FAILED, ACTIVITY_TIMED_OUT -> outcomes.put(event.activityName(),
                        new ActivityOutcome(false, event.payloadJson(), event.error()));
                case WORKFLOW_SIGNALED -> signals.add(new Signal(event.eventId(), event.eventName(), event.payloadJson()));
                case TIMER_FIRED -> {
                    if (event.scheduledEventId() != null) {
                        firedTimers.add(event.scheduledEventId());
                    }
                }
                case CHILD_WORKFLOW_COMPLETED -> putChild(children, event.relatedWorkflowId(),
                        new ChildOutcome(true, event.payloadJson(), null));
                case CHILD_WORKFLOW_FAILED -> putChild(children, event.relatedWorkflowId(),
                        new ChildOutcome(false, null, event.error()));
                case WORKFLOW_CANCEL_REQUESTED -> {
                    if (cancelEventId == null) {
                        cancelEventId = event.eventId();
                    }
                }
                default -> {
                }
            }
        }
        return new HistoryView(List.copyOf(commands), Map.copyOf(outcomes), List.copyOf(signals),
                Set.copyOf(firedTimers), Map.copyOf(children), cancelEventId);
    }

    private static void putChild(Map<String, ChildOutcome> children, UUID childId, ChildOutcome outcome) {
        if (childId != null) {
            children.put(childId.toString(), outcome);
        }
    }

    /**
     * The recorded command event at {@code index}, or null past the end.
     *
     * @param index zero-based command position
     * @return the event, or null when replay has produced a new command
     */
    HistoryEvent commandAt(int index) {
        if (index < 0 || index >= commands.size()) {
            return null;
        }
        return commands.get(index);
    }

    /**
     * Whether {@code command} is the same decision as {@code recorded}.
     *
     * <p>Type must match. An activity must also use the same name. A timer must
     * use the same id and duration. A marker must use the same change id and
     * version. A child start must use the same type and child id. The fire time
     * and the closing payload are not compared here; the engine's matcher uses
     * the same rule. {@link WorkflowReplayer} compares closing payloads when it
     * demands an exact reproduction.
     *
     * @param recorded command event from history; not null
     * @param command command the workflow just issued; not null
     * @return true when replay may continue past this position
     */
    boolean matches(HistoryEvent recorded, WorkflowCommand command) {
        WorkflowCommandType expected = commandType(recorded.eventType());
        if (expected == null || command.type() != expected) {
            return false;
        }
        return switch (command.type()) {
            case SCHEDULE_ACTIVITY -> command.scheduleActivity().activityName().equals(recorded.activityName());
            case START_TIMER -> command.startTimer().timerId().equals(recorded.eventName())
                    && recorded.timeoutMillis() != null
                    && recorded.timeoutMillis() == command.startTimer().durationMillis();
            case RECORD_MARKER -> recorded.attempt() != null
                    && recorded.attempt() == command.recordMarker().version()
                    && command.recordMarker().changeId().equals(recorded.activityName());
            case START_CHILD_WORKFLOW -> {
                String childId = command.startChild().workflowId();
                yield childId != null
                        && recorded.relatedWorkflowId() != null
                        && childId.equals(recorded.relatedWorkflowId().toString())
                        && command.startChild().workflowType().equals(recorded.workflowType());
            }
            default -> true;
        };
    }

    /**
     * The recorded result of {@code activityName}.
     *
     * @param activityName activity the workflow is awaiting
     * @return the result, or null when history has none yet
     */
    ActivityOutcome outcome(String activityName) {
        return outcomes.get(activityName);
    }

    /**
     * The recorded result of the child whose lineage id is {@code childWorkflowId}.
     *
     * @param childWorkflowId child id the workflow is awaiting; may be null
     * @return the result, or null when history has none yet
     */
    ChildOutcome childOutcome(String childWorkflowId) {
        if (childWorkflowId == null) {
            return null;
        }
        return children.get(childWorkflowId);
    }

    /**
     * Recorded command events, oldest first.
     *
     * @return immutable list; never null
     */
    List<HistoryEvent> commands() {
        return commands;
    }

    /**
     * The command type that produces {@code type}, or null when {@code type}
     * is not a command event.
     *
     * @param type recorded event type
     * @return matching command type, or null
     */
    static WorkflowCommandType commandType(HistoryEventType type) {
        return switch (type) {
            case ACTIVITY_SCHEDULED -> WorkflowCommandType.SCHEDULE_ACTIVITY;
            case TIMER_STARTED -> WorkflowCommandType.START_TIMER;
            case MARKER_RECORDED -> WorkflowCommandType.RECORD_MARKER;
            case WORKFLOW_COMPLETED -> WorkflowCommandType.COMPLETE_WORKFLOW;
            case WORKFLOW_FAILED -> WorkflowCommandType.FAIL_WORKFLOW;
            case WORKFLOW_CANCELED -> WorkflowCommandType.CANCEL_WORKFLOW;
            case CHILD_WORKFLOW_STARTED -> WorkflowCommandType.START_CHILD_WORKFLOW;
            case WORKFLOW_CONTINUED_AS_NEW -> WorkflowCommandType.CONTINUE_AS_NEW;
            default -> null;
        };
    }

    /**
     * Whether history already contains {@code TIMER_FIRED} for the started event.
     *
     * @param startedEventId {@code TIMER_STARTED} event id
     * @return true when the timer has fired in this task's history
     */
    boolean timerFired(long startedEventId) {
        return firedTimers.contains(startedEventId);
    }

    /**
     * Whether cancellation is visible before the command at {@code commandIndex}.
     *
     * <p>Visible when history contains {@code WORKFLOW_CANCEL_REQUESTED} and
     * that event is before the recorded command at {@code commandIndex}, or
     * before the frontier when no command is recorded there. A command that
     * was recorded before the cancel request stays invisible to cancellation,
     * so replay reproduces it. The first request wins; a second event is not
     * stored because the engine does not append one. A child start recorded
     * before the request is replayed; the wait for a missing child result
     * then observes the request and abandons the child.
     *
     * @param commandIndex zero-based command position the workflow is about to issue
     * @return true when workflow code should observe cancellation before that command
     */
    boolean cancelVisible(int commandIndex) {
        if (cancelEventId == null) {
            return false;
        }
        HistoryEvent next = commandAt(commandIndex);
        if (next == null) {
            return true;
        }
        return cancelEventId < next.eventId();
    }

    /**
     * Signals not yet delivered, in history order, stopping before
     * {@code exclusiveEventId} when it is non-null.
     *
     * @param fromIndex first undelivered index in {@link #signals}
     * @param exclusiveEventId deliver only signals with a smaller event id; null delivers the rest
     * @return the signals to hand to handlers; never null
     */
    List<Signal> signalsFrom(int fromIndex, Long exclusiveEventId) {
        List<Signal> due = new ArrayList<>();
        for (int i = Math.max(fromIndex, 0); i < signals.size(); i++) {
            Signal signal = signals.get(i);
            if (exclusiveEventId != null && signal.eventId() >= exclusiveEventId) {
                break;
            }
            due.add(signal);
        }
        return List.copyOf(due);
    }

    /**
     * One recorded activity result.
     *
     * @param succeeded true for {@code ACTIVITY_COMPLETED}
     * @param outputJson recorded output, or null
     * @param error recorded failure text for a failure or timeout, otherwise null
     */
    record ActivityOutcome(boolean succeeded, String outputJson, String error) {
    }

    /**
     * One {@code WORKFLOW_SIGNALED} event, in history order.
     *
     * @param eventId history id
     * @param name signal name; may be null when the event was malformed
     * @param payloadJson JSON body; may be null
     */
    record Signal(long eventId, String name, String payloadJson) {
    }

    /**
     * One recorded child-workflow result.
     *
     * @param succeeded true for {@code CHILD_WORKFLOW_COMPLETED}
     * @param resultJson recorded result, or null
     * @param error recorded failure text, or null on success
     */
    record ChildOutcome(boolean succeeded, String resultJson, String error) {
    }
}
