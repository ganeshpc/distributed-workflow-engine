package com.workflowengine.worker.workflow;

import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;

import java.util.List;

/**
 * Deterministic decision code for one workflow type.
 *
 * <p>{@link #decide} re-executes the workflow from the beginning against the
 * task's recorded history and returns every command it issues, in order, up to
 * the first point where it must wait for a result history does not have yet.
 * Given the same history it must return the same commands; the engine rejects
 * a list that disagrees with recorded command events as non-determinism.
 *
 * <p>Implementations are Spring singletons with no mutable state. They may be
 * called concurrently for different executions. They must not perform I/O,
 * read clocks, or generate random values. Throwing makes the listener report a
 * worker failure; the engine records {@code WORKFLOW_TASK_FAILED} and retries
 * the task.
 */
public interface WorkflowDecider {

    /**
     * Workflow type this decider handles, for example {@code ORDER}.
     *
     * @return non-blank type, unique among deciders in this process
     */
    String workflowType();

    /**
     * Replays the history and returns every command, from the first.
     *
     * @param task workflow task with its history; not null
     * @return commands in issue order; never null
     * @throws RuntimeException when the task cannot be decided, for example an
     * unsupported {@code definitionVersion}
     */
    List<WorkflowCommand> decide(WorkflowTask task);
}
