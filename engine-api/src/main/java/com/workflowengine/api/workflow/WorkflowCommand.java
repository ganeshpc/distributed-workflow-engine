package com.workflowengine.api.workflow;

/**
 * One decision returned by workflow decision code.
 *
 * <p>The shape is a tagged union: {@link #type()} names the command and exactly
 * the matching attributes field is non-null. That keeps the JSON free of
 * polymorphic type annotations, which this JDK-only module cannot carry, and
 * lets a later phase add a command kind without changing existing ones.
 * Phase 17 adds {@link #startTimer()}. Phase 18 adds {@link #recordMarker()}.
 * Phase 19 adds {@link #startChild()} and {@link #continueAsNew()}. Phase 23
 * adds {@link #cancelWorkflow()} and the heartbeat and retry fields on
 * {@link #scheduleActivity()}.
 *
 * <p>Immutable. Build instances with the static factories.
 *
 * @param type command kind; not null
 * @param scheduleActivity attributes when {@code type} is {@code SCHEDULE_ACTIVITY}; otherwise null
 * @param completeWorkflow attributes when {@code type} is {@code COMPLETE_WORKFLOW}; otherwise null
 * @param failWorkflow attributes when {@code type} is {@code FAIL_WORKFLOW}; otherwise null
 * @param startTimer attributes when {@code type} is {@code START_TIMER}; otherwise null
 * @param recordMarker attributes when {@code type} is {@code RECORD_MARKER}; otherwise null
 * @param startChild attributes when {@code type} is {@code START_CHILD_WORKFLOW}; otherwise null
 * @param continueAsNew attributes when {@code type} is {@code CONTINUE_AS_NEW}; otherwise null
 * @param cancelWorkflow attributes when {@code type} is {@code CANCEL_WORKFLOW}; otherwise null
 */
public record WorkflowCommand(
        WorkflowCommandType type,
        ScheduleActivityAttributes scheduleActivity,
        CompleteWorkflowAttributes completeWorkflow,
        FailWorkflowAttributes failWorkflow,
        StartTimerAttributes startTimer,
        MarkerAttributes recordMarker,
        StartChildWorkflowAttributes startChild,
        ContinueAsNewAttributes continueAsNew,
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
                    && recordMarker == null && startChild == null && continueAsNew == null
                    && cancelWorkflow == null;
            case COMPLETE_WORKFLOW -> completeWorkflow != null
                    && scheduleActivity == null && failWorkflow == null && startTimer == null
                    && recordMarker == null && startChild == null && continueAsNew == null
                    && cancelWorkflow == null;
            case FAIL_WORKFLOW -> failWorkflow != null
                    && scheduleActivity == null && completeWorkflow == null && startTimer == null
                    && recordMarker == null && startChild == null && continueAsNew == null
                    && cancelWorkflow == null;
            case START_TIMER -> startTimer != null
                    && scheduleActivity == null && completeWorkflow == null && failWorkflow == null
                    && recordMarker == null && startChild == null && continueAsNew == null
                    && cancelWorkflow == null;
            case RECORD_MARKER -> recordMarker != null
                    && scheduleActivity == null && completeWorkflow == null && failWorkflow == null
                    && startTimer == null && startChild == null && continueAsNew == null
                    && cancelWorkflow == null;
            case START_CHILD_WORKFLOW -> startChild != null
                    && scheduleActivity == null && completeWorkflow == null && failWorkflow == null
                    && startTimer == null && recordMarker == null && continueAsNew == null
                    && cancelWorkflow == null;
            case CONTINUE_AS_NEW -> continueAsNew != null
                    && scheduleActivity == null && completeWorkflow == null && failWorkflow == null
                    && startTimer == null && recordMarker == null && startChild == null
                    && cancelWorkflow == null;
            case CANCEL_WORKFLOW -> cancelWorkflow != null
                    && scheduleActivity == null && completeWorkflow == null && failWorkflow == null
                    && startTimer == null && recordMarker == null && startChild == null
                    && continueAsNew == null;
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
     * The command still travels on the Phase 15 task-token path: the worker
     * echoes the activity token, whether the workflow task that scheduled it
     * arrived on the sticky queue or the normal queue.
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
                null, null, null, null, null, null, null);
    }

    /**
     * Builds a {@code COMPLETE_WORKFLOW} command.
     *
     * @param resultJson result JSON text; may be null
     * @return the command
     */
    public static WorkflowCommand completeWorkflow(String resultJson) {
        return new WorkflowCommand(WorkflowCommandType.COMPLETE_WORKFLOW,
                null, new CompleteWorkflowAttributes(resultJson), null, null, null, null, null, null);
    }

    /**
     * Builds a {@code FAIL_WORKFLOW} command.
     *
     * @param error failure text; not blank
     * @return the command
     */
    public static WorkflowCommand failWorkflow(String error) {
        return new WorkflowCommand(WorkflowCommandType.FAIL_WORKFLOW,
                null, null, new FailWorkflowAttributes(error), null, null, null, null, null);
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
                null, null, null, new StartTimerAttributes(timerId, durationMillis), null, null, null, null);
    }

    /**
     * Builds a {@code RECORD_MARKER} command.
     *
     * <p>The engine appends this in the same transaction as the rest of the
     * workflow-task completion. It does not close the execution. A marker, a
     * timer, and a child start are all positional commands: each occupies one
     * index in {@code CommandMatcher}.
     *
     * @param changeId stable name of the code change; 1..64 characters
     * @param version version the code chose
     * @return the command
     */
    public static WorkflowCommand recordMarker(String changeId, int version) {
        return new WorkflowCommand(WorkflowCommandType.RECORD_MARKER,
                null, null, null, null, new MarkerAttributes(changeId, version), null, null, null);
    }

    /**
     * Builds a {@code START_CHILD_WORKFLOW} command.
     *
     * @param workflowType child workflow type; not blank
     * @param inputJson child input JSON; not blank
     * @param workflowId child run id, or null when the engine assigns one
     * @return the command
     */
    public static WorkflowCommand startChild(String workflowType, String inputJson, String workflowId) {
        return new WorkflowCommand(WorkflowCommandType.START_CHILD_WORKFLOW,
                null, null, null, null, null,
                new StartChildWorkflowAttributes(workflowType, inputJson, workflowId), null, null);
    }

    /**
     * Builds a {@code CONTINUE_AS_NEW} command.
     *
     * @param inputJson input JSON of the next run; not blank
     * @return the command
     */
    public static WorkflowCommand continueAsNew(String inputJson) {
        return new WorkflowCommand(WorkflowCommandType.CONTINUE_AS_NEW,
                null, null, null, null, null, null, new ContinueAsNewAttributes(inputJson), null);
    }

    /**
     * Builds a {@code CANCEL_WORKFLOW} command.
     *
     * <p>Phase 23. The execution closes as {@code CANCELED}. The workflow
     * sends this after cleanup, or the SDK sends it when cancellation is
     * still unhandled at the end of the function. A running child is not
     * canceled: parent close policy is abandon.
     *
     * @return the command
     */
    public static WorkflowCommand cancel() {
        return new WorkflowCommand(WorkflowCommandType.CANCEL_WORKFLOW,
                null, null, null, null, null, null, null, new CancelWorkflowAttributes());
    }

    /**
     * Whether this command closes the run.
     *
     * <p>A timer, a version marker, and a child start do not close the run.
     *
     * @return true for {@code COMPLETE_WORKFLOW}, {@code FAIL_WORKFLOW},
     * {@code CONTINUE_AS_NEW}, and {@code CANCEL_WORKFLOW}
     */
    public boolean closesWorkflow() {
        return type == WorkflowCommandType.COMPLETE_WORKFLOW
                || type == WorkflowCommandType.FAIL_WORKFLOW
                || type == WorkflowCommandType.CONTINUE_AS_NEW
                || type == WorkflowCommandType.CANCEL_WORKFLOW;
    }
}
