package com.workflowengine.sdk;

import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;

import java.util.List;

/**
 * Replays one workflow task through a workflow implementation class.
 *
 * <p>The worker calls {@link #decide} from the Kafka listener. The workflow
 * function itself runs on a {@code workflow-sdk-} thread from a pool of
 * {@link #MAX_WORKFLOW_THREADS}. {@link #decide} blocks the caller until that
 * thread has produced the full command list or a worker failure, and the
 * thread is free for the next task before the call returns. There is no
 * cache of parked workflows across tasks: every task starts the function
 * from the first event of the history it is given. The worker's sticky
 * cache, when a task arrived with only the new events, has already appended
 * those events to the cached prefix and passed that full list in.
 *
 * <p>Safe for concurrent calls up to the pool size. Further callers wait on
 * the pool queue. A worker failure ({@link Decision#failure()} not null) means
 * the commands are empty and the execution must stay open. A successful
 * decision returns every command from the first, including ones history
 * already records, so the engine can match them.
 */
public final class WorkflowRuntime {

    /**
     * Maximum workflow threads this process will create. Each task borrows one
     * and returns it before {@link #decide} returns.
     */
    public static final int MAX_WORKFLOW_THREADS = ReplayDriver.MAX_WORKFLOW_THREADS;

    private WorkflowRuntime() {
    }

    /**
     * Replays {@code task} from the first event.
     *
     * @param workflowClass implementation with one {@link WorkflowMethod}; not an interface
     * @param task workflow task, including its history; not null
     * @return commands, or a worker failure with an empty command list
     * @throws IllegalStateException if called on a workflow thread, or if the
     * caller is interrupted
     * @throws IllegalArgumentException if {@code workflowClass} is an interface
     */
    public static Decision decide(Class<?> workflowClass, WorkflowTask task) {
        return ReplayDriver.decide(workflowClass, task);
    }

    /**
     * What one replay produced.
     *
     * <p>When {@code failure} is null, {@code commands} is the full list from
     * the first command. When {@code failure} is not null, {@code commands}
     * is empty and the worker must report a workflow-task failure. The
     * execution is not closed by this value.
     *
     * @param commands commands in issue order; never null
     * @param failure worker-failure text, or null when {@code commands} stands
     */
    public record Decision(List<WorkflowCommand> commands, String failure) {

        /**
         * Copies {@code commands}. A null list becomes empty.
         */
        public Decision {
            commands = commands == null ? List.of() : List.copyOf(commands);
        }
    }
}
