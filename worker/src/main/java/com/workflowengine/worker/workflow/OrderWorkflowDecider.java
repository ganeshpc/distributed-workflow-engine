package com.workflowengine.worker.workflow;

import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Decision code for the {@code ORDER} saga, written as a deterministic replay
 * over history.
 *
 * <p>The workflow, read top to bottom:
 * <ol>
 *   <li>Run {@code CREATE_ORDER}, {@code RESERVE_INVENTORY},
 *   {@code PROCESS_PAYMENT}, {@code CREATE_SHIPMENT}, {@code SEND_NOTIFICATION}
 *   one at a time, each with a {@link #ACTIVITY_TIMEOUT} start-to-close
 *   timeout.</li>
 *   <li>If all succeed, complete the workflow with the last activity's output.</li>
 *   <li>If one fails or times out, run {@code COMPENSATE_<name>} for each
 *   completed activity, newest first. The failed activity is not compensated.
 *   When every compensation succeeds, fail the workflow with the original error;
 *   the engine projects that as {@code COMPENSATED}. When a compensation fails,
 *   fail the workflow with that compensation's error; the engine projects that
 *   as {@code FAILED}. With nothing to compensate, fail with the original error.</li>
 * </ol>
 *
 * <p>Each call replays from the beginning: an activity whose result is in
 * history continues with that result, and the first activity without one ends
 * the replay. The returned list is every command issued so far, which the
 * engine matches against history. This replaces the Phase 7 engine-side
 * compensation walk; Phase 16 replaces this class with a workflow function.
 *
 * <p>Stateless Spring singleton; safe for concurrent calls. Rejects a
 * {@code definitionVersion} other than {@link #VERSION} by throwing.
 */
@Component
public class OrderWorkflowDecider implements WorkflowDecider {

    /** Workflow type handled. */
    public static final String TYPE = "ORDER";

    /** Definition version this code replays. */
    public static final int VERSION = 1;

    /** Start-to-close timeout put on every schedule-activity command. */
    public static final Duration ACTIVITY_TIMEOUT = Duration.ofMinutes(5);

    /** Forward activities in order. */
    public static final List<String> FORWARD_ACTIVITIES = List.of(
            "CREATE_ORDER",
            "RESERVE_INVENTORY",
            "PROCESS_PAYMENT",
            "CREATE_SHIPMENT",
            "SEND_NOTIFICATION"
    );

    /** {@inheritDoc} */
    @Override
    public String workflowType() {
        return TYPE;
    }

    /**
     * {@inheritDoc}
     *
     * @throws IllegalArgumentException when {@code definitionVersion} is not {@link #VERSION}
     */
    @Override
    public List<WorkflowCommand> decide(WorkflowTask task) {
        if (task.definitionVersion() != VERSION) {
            throw new IllegalArgumentException("unsupported ORDER definition version " + task.definitionVersion());
        }
        HistoryReplay replay = HistoryReplay.of(task.history());
        List<WorkflowCommand> commands = new ArrayList<>();
        List<String> completed = new ArrayList<>();
        String lastOutput = null;
        String failure = null;

        for (String activity : FORWARD_ACTIVITIES) {
            commands.add(schedule(activity));
            Optional<HistoryReplay.ActivityOutcome> outcome = replay.outcome(activity);
            if (outcome.isEmpty()) {
                return commands;
            }
            if (!outcome.get().succeeded()) {
                failure = errorOf(activity, outcome.get());
                break;
            }
            completed.add(activity);
            lastOutput = outcome.get().outputJson();
        }
        if (failure == null) {
            commands.add(WorkflowCommand.completeWorkflow(lastOutput));
            return commands;
        }
        for (int i = completed.size() - 1; i >= 0; i--) {
            String compensation = compensationOf(completed.get(i));
            commands.add(schedule(compensation));
            Optional<HistoryReplay.ActivityOutcome> outcome = replay.outcome(compensation);
            if (outcome.isEmpty()) {
                return commands;
            }
            if (!outcome.get().succeeded()) {
                commands.add(WorkflowCommand.failWorkflow(errorOf(compensation, outcome.get())));
                return commands;
            }
        }
        commands.add(WorkflowCommand.failWorkflow(failure));
        return commands;
    }

    /**
     * Name of the activity that undoes {@code forwardActivity}.
     *
     * @param forwardActivity forward activity name
     * @return {@code COMPENSATE_} plus that name
     */
    public static String compensationOf(String forwardActivity) {
        return "COMPENSATE_" + forwardActivity;
    }

    private static WorkflowCommand schedule(String activity) {
        return WorkflowCommand.scheduleActivity(activity, ACTIVITY_TIMEOUT.toMillis());
    }

    private static String errorOf(String activity, HistoryReplay.ActivityOutcome outcome) {
        String error = outcome.error();
        return error == null || error.isBlank() ? "ACTIVITY_FAILED:" + activity : error;
    }
}
