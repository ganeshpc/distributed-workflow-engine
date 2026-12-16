package com.workflowengine.sdk;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowCommandType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Read-only index of one workflow task's history for replay.
 *
 * <p>Command events are {@code ACTIVITY_SCHEDULED}, {@code MARKER_RECORDED},
 * {@code WORKFLOW_COMPLETED}, {@code WORKFLOW_FAILED}, and since Phase 19
 * {@code CHILD_WORKFLOW_STARTED} and {@code WORKFLOW_CONTINUED_AS_NEW}, in the
 * order the engine recorded them. That is the same set {@code CommandMatcher}
 * compares. A marker's change id is {@link HistoryEvent#activityName()} and
 * its version is {@link HistoryEvent#attempt()}. A marker and a child start
 * are both command positions. Activity results are indexed by activity name,
 * which Phase 14 uses as the activity's identity. A later result for the same
 * name replaces the earlier one. Child results are indexed by the child
 * lineage id on {@code CHILD_WORKFLOW_COMPLETED} and
 * {@code CHILD_WORKFLOW_FAILED}.
 *
 * <p>Built once per task on the caller thread and then only read. Safe to
 * share with the workflow thread. It does not read a clock or the projection.
 */
final class HistoryView {

    private final List<HistoryEvent> commands;
    private final Map<String, ActivityOutcome> outcomes;
    private final Map<String, ChildOutcome> children;

    private HistoryView(
            List<HistoryEvent> commands,
            Map<String, ActivityOutcome> outcomes,
            Map<String, ChildOutcome> children
    ) {
        this.commands = commands;
        this.outcomes = outcomes;
        this.children = children;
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
        Map<String, ChildOutcome> children = new HashMap<>();
        for (HistoryEvent event : history) {
            if (commandType(event.eventType()) != null) {
                commands.add(event);
            }
            switch (event.eventType()) {
                case ACTIVITY_COMPLETED -> outcomes.put(event.activityName(),
                        new ActivityOutcome(true, event.payloadJson(), null));
                case ACTIVITY_FAILED, ACTIVITY_TIMED_OUT -> outcomes.put(event.activityName(),
                        new ActivityOutcome(false, event.payloadJson(), event.error()));
                case CHILD_WORKFLOW_COMPLETED -> putChild(children, event.relatedWorkflowId(),
                        new ChildOutcome(true, event.payloadJson(), null));
                case CHILD_WORKFLOW_FAILED -> putChild(children, event.relatedWorkflowId(),
                        new ChildOutcome(false, null, event.error()));
                default -> {
                }
            }
        }
        return new HistoryView(List.copyOf(commands), Map.copyOf(outcomes), Map.copyOf(children));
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
     * <p>Type must match. An activity must also use the same name. A marker must
     * use the same change id and version. A child start must use the same type
     * and child id. The timeout and the closing payload
     * are not compared here; the engine's matcher uses the same rule.
     * {@link WorkflowReplayer} compares closing payloads when it demands an
     * exact reproduction.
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
            case MARKER_RECORDED -> WorkflowCommandType.RECORD_MARKER;
            case WORKFLOW_COMPLETED -> WorkflowCommandType.COMPLETE_WORKFLOW;
            case WORKFLOW_FAILED -> WorkflowCommandType.FAIL_WORKFLOW;
            case CHILD_WORKFLOW_STARTED -> WorkflowCommandType.START_CHILD_WORKFLOW;
            case WORKFLOW_CONTINUED_AS_NEW -> WorkflowCommandType.CONTINUE_AS_NEW;
            default -> null;
        };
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
     * One recorded child-workflow result.
     *
     * @param succeeded true for {@code CHILD_WORKFLOW_COMPLETED}
     * @param resultJson recorded result, or null
     * @param error recorded failure text, or null on success
     */
    record ChildOutcome(boolean succeeded, String resultJson, String error) {
    }
}
