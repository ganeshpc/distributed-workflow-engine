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
 * @param startTimer attributes when {@code type} is {@code START_TIMER}; otherwise null
 * @param cancelWorkflow attributes when {@code type} is {@code CANCEL_WORKFLOW}; otherwise null
 */
public record WorkflowCommand(
        WorkflowCommandType type,
        ScheduleActivityAttributes scheduleActivity,
        CompleteWorkflowAttributes completeWorkflow,
        FailWorkflowAttributes failWorkflow,
        StartTimerAttributes startTimer,
        CancelWorkflowAttributes cancelWorkflow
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
            case SCHEDULE_ACTIVITY -> scheduleActivity != null
                    && completeWorkflow == null && failWorkflow == null && startTimer == null
                    && cancelWorkflow == null;
            case COMPLETE_WORKFLOW -> completeWorkflow != null
                    && scheduleActivity == null && failWorkflow == null && startTimer == null
                    && cancelWorkflow == null;
            case FAIL_WORKFLOW -> failWorkflow != null
                    && scheduleActivity == null && completeWorkflow == null && startTimer == null
                    && cancelWorkflow == null;
            case START_TIMER -> startTimer != null
                    && scheduleActivity == null && completeWorkflow == null && failWorkflow == null
                    && cancelWorkflow == null;
            case CANCEL_WORKFLOW -> cancelWorkflow != null
                    && scheduleActivity == null && completeWorkflow == null && failWorkflow == null
                    && startTimer == null;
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
        return scheduleActivity(activityName, startToCloseTimeoutMillis, null, null);
    }

    /**
     * Builds a {@code SCHEDULE_ACTIVITY} command with a heartbeat timeout and retry policy.
     *
     * <p>Phase 23. A null heartbeat timeout means the attempt has no heartbeat
     * deadline. A null retry policy means one attempt. Neither value is
     * compared when the engine checks the command against recorded history.
     *
     * @param activityName activity to run; not blank
     * @param startToCloseTimeoutMillis per-attempt deadline; null means none
     * @param heartbeatTimeoutMillis heartbeat deadline; null means none; not negative
     * @param retryPolicy server-side retry; null means one attempt
     * @return the command
     */
    public static WorkflowCommand scheduleActivity(
            String activityName,
            Long startToCloseTimeoutMillis,
            Long heartbeatTimeoutMillis,
            RetryPolicy retryPolicy
    ) {
        return new WorkflowCommand(WorkflowCommandType.SCHEDULE_ACTIVITY,
                new ScheduleActivityAttributes(activityName, startToCloseTimeoutMillis,
                        heartbeatTimeoutMillis, retryPolicy),
                null, null, null, null);
    }

    /**
     * Builds a {@code COMPLETE_WORKFLOW} command.
     *
     * @param resultJson result JSON text; may be null
     * @return the command
     */
    public static WorkflowCommand completeWorkflow(String resultJson) {
        return new WorkflowCommand(WorkflowCommandType.COMPLETE_WORKFLOW,
                null, new CompleteWorkflowAttributes(resultJson), null, null, null);
    }

    /**
     * Builds a {@code FAIL_WORKFLOW} command.
     *
     * @param error failure text; not blank
     * @return the command
     */
    public static WorkflowCommand failWorkflow(String error) {
        return new WorkflowCommand(WorkflowCommandType.FAIL_WORKFLOW,
                null, null, new FailWorkflowAttributes(error), null, null);
    }

    /**
     * Builds a {@code START_TIMER} command.
     *
     * @param timerId deterministic timer id; not blank
     * @param durationMillis delay the engine adds to its clock; zero or positive
     * @return the command
     */
    public static WorkflowCommand startTimer(String timerId, long durationMillis) {
        return new WorkflowCommand(WorkflowCommandType.START_TIMER,
                null, null, null, new StartTimerAttributes(timerId, durationMillis), null);
    }

    /**
     * Builds a {@code CANCEL_WORKFLOW} command.
     *
     * <p>Phase 23. The execution closes as {@code CANCELED}. The workflow
     * sends this after cleanup, or the SDK sends it when cancellation is
     * still unhandled at the end of the function.
     *
     * @return the command
     */
    public static WorkflowCommand cancel() {
        return new WorkflowCommand(WorkflowCommandType.CANCEL_WORKFLOW,
                null, null, null, null, new CancelWorkflowAttributes());
    }

    /**
     * Whether this command closes the execution.
     *
     * @return true for {@code COMPLETE_WORKFLOW}, {@code FAIL_WORKFLOW}, and {@code CANCEL_WORKFLOW}
     */
    public boolean closesWorkflow() {
        return type == WorkflowCommandType.COMPLETE_WORKFLOW
                || type == WorkflowCommandType.FAIL_WORKFLOW
                || type == WorkflowCommandType.CANCEL_WORKFLOW;
    }
}
