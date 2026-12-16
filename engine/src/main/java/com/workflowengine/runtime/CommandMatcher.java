package com.workflowengine.runtime;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowCommandType;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Decides whether a worker's commands may be appended to history.
 *
 * <p>The worker replays the whole history and returns every command its
 * decision code produced, from the beginning. The recorded <em>command
 * events</em> are the history's {@code ACTIVITY_SCHEDULED},
 * {@code MARKER_RECORDED}, {@code WORKFLOW_COMPLETED}, and
 * {@code WORKFLOW_FAILED} events, in order. Command {@code i} must match
 * recorded command event {@code i}: the same command type, the same activity
 * name for an activity, and the same change id and version for a marker. A
 * marker does not close the workflow, so commands after it in the same
 * completion are still an extension. The commands past the last recorded
 * command event <em>extend</em> history and are the only ones appended.
 *
 * <p>There is no special case for a missing marker. Workflow code that is
 * replaying history written before {@code getVersion} existed does not emit a
 * marker command, so the commands that follow keep their positions. Emitting
 * a marker the history does not have at that position is
 * {@link #NON_DETERMINISTIC}.
 *
 * <p>Rejections:
 * <ul>
 *   <li>{@link #NON_DETERMINISTIC}: a command disagrees with the recorded event
 *   at its position, or the replay produced fewer commands than history
 *   records. The decision code did not reproduce history.</li>
 *   <li>{@link #BAD_COMMAND}: the extension is invalid. A command follows a
 *   closing command, or an activity name is scheduled a second time (in Phase
 *   14 an activity name identifies one activity in the execution and one
 *   projection row).</li>
 * </ul>
 * A rejection appends nothing for any command in the list.
 *
 * <p>Pure function with no state. Thread-safe.
 */
public final class CommandMatcher {

    /** Workflow-task failure cause: a command disagreed with recorded history. */
    public static final String NON_DETERMINISTIC = "NON_DETERMINISTIC";

    /** Workflow-task failure cause: a new command was not a valid extension of history. */
    public static final String BAD_COMMAND = "BAD_COMMAND";

    private CommandMatcher() {
    }

    /**
     * Result of {@link #match}.
     */
    public sealed interface Outcome permits Accepted, Rejected {
    }

    /**
     * The commands are consistent with history.
     *
     * @param newCommands commands past the recorded ones, in order; possibly empty
     */
    public record Accepted(List<WorkflowCommand> newCommands) implements Outcome {
    }

    /**
     * The workflow task must fail without appending any command.
     *
     * @param cause {@link #NON_DETERMINISTIC} or {@link #BAD_COMMAND}
     * @param detail what disagreed, for the {@code WORKFLOW_TASK_FAILED} event and logs
     */
    public record Rejected(String cause, String detail) implements Outcome {
    }

    /**
     * Matches {@code commands} against the command events in {@code recorded}.
     *
     * @param recorded execution history, oldest first; not null
     * @param commands every command the replay produced, in order; not null
     * @return {@link Accepted} with the new commands, or {@link Rejected}
     */
    public static Outcome match(List<HistoryEvent> recorded, List<WorkflowCommand> commands) {
        List<HistoryEvent> recordedCommands = recorded.stream()
                .filter(event -> commandTypeOf(event.eventType()) != null)
                .toList();
        for (int i = 0; i < recordedCommands.size(); i++) {
            HistoryEvent expected = recordedCommands.get(i);
            if (i >= commands.size()) {
                return new Rejected(NON_DETERMINISTIC, "command " + i + " missing; history records "
                        + describe(expected));
            }
            WorkflowCommand actual = commands.get(i);
            if (actual == null || !matches(expected, actual)) {
                return new Rejected(NON_DETERMINISTIC, "command " + i + " is " + describe(actual)
                        + "; history records " + describe(expected));
            }
        }

        Set<String> scheduled = new HashSet<>();
        boolean closed = false;
        for (HistoryEvent event : recordedCommands) {
            if (event.eventType() == HistoryEventType.ACTIVITY_SCHEDULED) {
                scheduled.add(event.activityName());
            } else if (event.eventType() != HistoryEventType.MARKER_RECORDED) {
                closed = true;
            }
        }
        List<WorkflowCommand> extension = new ArrayList<>();
        for (int i = recordedCommands.size(); i < commands.size(); i++) {
            WorkflowCommand command = commands.get(i);
            if (command == null) {
                return new Rejected(BAD_COMMAND, "command " + i + " is null");
            }
            if (closed) {
                return new Rejected(BAD_COMMAND, "command " + i + " " + describe(command)
                        + " follows a closing command");
            }
            if (command.type() == WorkflowCommandType.SCHEDULE_ACTIVITY
                    && !scheduled.add(command.scheduleActivity().activityName())) {
                return new Rejected(BAD_COMMAND, "command " + i + " schedules "
                        + command.scheduleActivity().activityName() + " a second time");
            }
            closed = command.closesWorkflow();
            extension.add(command);
        }
        return new Accepted(List.copyOf(extension));
    }

    /**
     * The command type that produces {@code type}, or null when {@code type} is
     * not a command event.
     *
     * @param type recorded event type
     * @return matching command type, or null
     */
    static WorkflowCommandType commandTypeOf(HistoryEventType type) {
        return switch (type) {
            case ACTIVITY_SCHEDULED -> WorkflowCommandType.SCHEDULE_ACTIVITY;
            case MARKER_RECORDED -> WorkflowCommandType.RECORD_MARKER;
            case WORKFLOW_COMPLETED -> WorkflowCommandType.COMPLETE_WORKFLOW;
            case WORKFLOW_FAILED -> WorkflowCommandType.FAIL_WORKFLOW;
            default -> null;
        };
    }

    private static boolean matches(HistoryEvent expected, WorkflowCommand actual) {
        if (actual.type() != commandTypeOf(expected.eventType())) {
            return false;
        }
        return switch (actual.type()) {
            case SCHEDULE_ACTIVITY -> actual.scheduleActivity().activityName().equals(expected.activityName());
            case RECORD_MARKER -> expected.attempt() != null
                    && expected.attempt() == actual.recordMarker().version()
                    && actual.recordMarker().changeId().equals(expected.activityName());
            default -> true;
        };
    }

    private static String describe(HistoryEvent event) {
        return switch (event.eventType()) {
            case ACTIVITY_SCHEDULED -> "ACTIVITY_SCHEDULED(" + event.activityName() + ")";
            case MARKER_RECORDED -> "MARKER_RECORDED(" + event.activityName() + "," + event.attempt() + ")";
            default -> event.eventType().name();
        };
    }

    private static String describe(WorkflowCommand command) {
        if (command == null) {
            return "null";
        }
        return switch (command.type()) {
            case SCHEDULE_ACTIVITY -> "SCHEDULE_ACTIVITY(" + command.scheduleActivity().activityName() + ")";
            case RECORD_MARKER -> "RECORD_MARKER(" + command.recordMarker().changeId()
                    + "," + command.recordMarker().version() + ")";
            default -> command.type().name();
        };
    }
}
