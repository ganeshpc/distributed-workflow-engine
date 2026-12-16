package com.workflowengine.matching;

/**
 * Which kind of outstanding attempt a {@code task_attempt} row is.
 *
 * <p>Workflow tasks and activity tasks are matched separately. The kind is
 * part of the row so a workflow-task token cannot complete an activity, and
 * the other way around. Stored as the enum name. Not a history concept.
 */
public enum TaskKind {

    /** A workflow task, one outstanding per execution. */
    WORKFLOW,

    /** An activity attempt that is still {@code RUNNING}. */
    ACTIVITY
}
