package com.workflowengine.api.workflow;

/**
 * One decision returned by workflow decision code.
 *
 * <p>The shape is a tagged union: {@link #type()} names the command and exactly
 * the matching attributes field is non-null. That keeps the JSON free of
 * polymorphic type annotations, which this JDK-only module cannot carry, and
 * lets a later phase add a command kind without changing existing ones.
 *
 * <p>Immutable. Build instances with the static factories.
 *
 * @param type command kind; not null
 * @param scheduleActivity attributes when {@code type} is {@code SCHEDULE_ACTIVITY}; otherwise null
 * @param completeWorkflow attributes when {@code type} is {@code COMPLETE_WORKFLOW}; otherwise null
 * @param failWorkflow attributes when {@code type} is {@code FAIL_WORKFLOW}; otherwise null
 * @param recordMarker attributes when {@code type} is {@code RECORD_MARKER}; otherwise null
 */
public record WorkflowCommand(
        WorkflowCommandType type,
        ScheduleActivityAttributes scheduleActivity,
        CompleteWorkflowAttributes completeWorkflow,
        FailWorkflowAttributes failWorkflow,
        MarkerAttributes recordMarker
) {

    /**
     * Checks that exactly the attributes for {@code type} are present.
     *
     * @throws IllegalArgumentException if {@code type} is null or the attributes do not match it
     */
    public WorkflowCommand {
        if (type == null) {
            throw new IllegalArgumentException("type is required");
        }
        boolean matches = switch (type) {
            case SCHEDULE_ACTIVITY -> scheduleActivity != null && completeWorkflow == null
                    && failWorkflow == null && recordMarker == null;
            case COMPLETE_WORKFLOW -> completeWorkflow != null && scheduleActivity == null
                    && failWorkflow == null && recordMarker == null;
            case FAIL_WORKFLOW -> failWorkflow != null && scheduleActivity == null
                    && completeWorkflow == null && recordMarker == null;
            case RECORD_MARKER -> recordMarker != null && scheduleActivity == null
                    && completeWorkflow == null && failWorkflow == null;
        };
        if (!matches) {
            throw new IllegalArgumentException("attributes do not match command type " + type);
        }
    }

    /**
     * Builds a {@code SCHEDULE_ACTIVITY} command.
     *
     * @param activityName activity to run; not blank
     * @param startToCloseTimeoutMillis per-attempt deadline; null means none
     * @return the command
     */
    public static WorkflowCommand scheduleActivity(String activityName, Long startToCloseTimeoutMillis) {
        return new WorkflowCommand(WorkflowCommandType.SCHEDULE_ACTIVITY,
                new ScheduleActivityAttributes(activityName, startToCloseTimeoutMillis), null, null, null);
    }

    /**
     * Builds a {@code COMPLETE_WORKFLOW} command.
     *
     * @param resultJson result JSON text; may be null
     * @return the command
     */
    public static WorkflowCommand completeWorkflow(String resultJson) {
        return new WorkflowCommand(WorkflowCommandType.COMPLETE_WORKFLOW,
                null, new CompleteWorkflowAttributes(resultJson), null, null);
    }

    /**
     * Builds a {@code FAIL_WORKFLOW} command.
     *
     * @param error failure text; not blank
     * @return the command
     */
    public static WorkflowCommand failWorkflow(String error) {
        return new WorkflowCommand(WorkflowCommandType.FAIL_WORKFLOW,
                null, null, new FailWorkflowAttributes(error), null);
    }

    /**
     * Builds a {@code RECORD_MARKER} command.
     *
     * <p>The engine appends this in the same transaction as the rest of the
     * workflow-task completion. It does not close the execution.
     *
     * @param changeId stable name of the code change; 1..64 characters
     * @param version version the code chose
     * @return the command
     */
    public static WorkflowCommand recordMarker(String changeId, int version) {
        return new WorkflowCommand(WorkflowCommandType.RECORD_MARKER,
                null, null, null, new MarkerAttributes(changeId, version));
    }

    /**
     * Whether this command closes the execution.
     *
     * @return true for {@code COMPLETE_WORKFLOW} and {@code FAIL_WORKFLOW}
     */
    public boolean closesWorkflow() {
        return type == WorkflowCommandType.COMPLETE_WORKFLOW || type == WorkflowCommandType.FAIL_WORKFLOW;
    }
}
