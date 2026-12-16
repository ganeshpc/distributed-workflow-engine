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
     * Replays {@code task} and runs the named query handler.
     *
     * <p>Uses one workflow-sdk thread, the same pool as {@link #decide}. The
     * caller blocks until the handler returns or the replay deadline passes.
     * This method does not append history. A query handler that calls
     * {@link Workflow} fails the query. The workflow-task listener is not
     * involved; a query must be invoked from its own thread.
     *
     * @param workflowClass implementation with the query method; not an interface
     * @param task history to replay; not null
     * @param queryName handler name; not blank
     * @param queryPayload JSON text for a one-argument handler; may be null
     * @return the handler result, or a failure with a null result
     * @throws IllegalStateException if called on a workflow thread, or if the caller is interrupted
     * @throws IllegalArgumentException if {@code workflowClass} is an interface or the name is blank
     */
    public static QueryAnswer query(Class<?> workflowClass, WorkflowTask task, String queryName, String queryPayload) {
        return ReplayDriver.query(workflowClass, task, queryName, queryPayload);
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

    /**
     * What one query replay produced.
     *
     * <p>When {@code failure} is null, {@code result} is the handler's return
     * value (possibly null). When {@code failure} is set, the HTTP caller
     * must not treat {@code result} as an answer, and history is unchanged
     * because this type never appends.
     *
     * @param result handler return value; null when {@code failure} is set or the handler returned null
     * @param failure {@code UNKNOWN_QUERY}, {@code QUERY_MUTATION}, {@code QUERY_FAILED},
     * a replay failure, or null on success
     */
    public record QueryAnswer(String result, String failure) {
    }
}
