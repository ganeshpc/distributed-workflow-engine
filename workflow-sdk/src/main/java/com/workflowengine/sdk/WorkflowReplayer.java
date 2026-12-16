package com.workflowengine.sdk;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowCommandType;
import com.workflowengine.api.workflow.WorkflowTask;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Replays a recorded history through a workflow class and fails on disagreement.
 *
 * <p>This is the test utility for determinism. {@link #replay} runs the class
 * the same way the worker does, then requires the commands to equal the
 * recorded command events: same type, same activity name, same completion
 * payload, and same failure text. A difference throws
 * {@link NonDeterministicWorkflowException}. The live worker does not use
 * this check. It returns the commands and the engine records
 * {@code NON_DETERMINISTIC} itself.
 *
 * <p>File reads happen on the caller thread before the workflow thread starts.
 * The workflow thread still does not do I/O. A missing resource or unreadable
 * JSON throws {@link IllegalArgumentException} and does not start replay.
 * A worker failure inside the function throws {@link IllegalStateException},
 * not a non-determinism error, because the function did not produce commands
 * to compare.
 */
public final class WorkflowReplayer {

    /** Synthetic execution id for a history that is not a live task. */
    private static final UUID REPLAY_ID = UUID.fromString("00000000-0000-0000-0000-000000000016");

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private WorkflowReplayer() {
    }

    /**
     * Replays {@code task} and requires an exact command match.
     *
     * @param workflowClass workflow implementation; not null
     * @param task recorded history wrapped as a task; not null
     * @return the commands, which equal the recorded command events
     * @throws NonDeterministicWorkflowException if the commands differ
     * @throws IllegalStateException if the function fails the workflow task
     */
    public static List<WorkflowCommand> replay(Class<?> workflowClass, WorkflowTask task) {
        WorkflowRuntime.Decision decision = WorkflowRuntime.decide(workflowClass, task);
        if (decision.failure() != null) {
            throw new IllegalStateException(decision.failure());
        }
        List<WorkflowCommand> recorded = recordedCommands(task.history());
        if (!decision.commands().equals(recorded)) {
            throw new NonDeterministicWorkflowException(
                    "replay produced " + describe(decision.commands()) + "; history records " + describe(recorded));
        }
        return decision.commands();
    }

    /**
     * Loads a {@link RecordedExecution} resource and {@link #replay replays} it.
     *
     * @param workflowClass workflow implementation; not null
     * @param resourcePath classpath path, for example {@code replay/order-completed.json}; not blank
     * @return the commands the history records
     * @throws IllegalArgumentException if the resource is missing or not valid JSON
     * @throws NonDeterministicWorkflowException if the workflow does not reproduce the history
     */
    public static List<WorkflowCommand> replayResource(Class<?> workflowClass, String resourcePath) {
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        if (loader == null) {
            loader = WorkflowReplayer.class.getClassLoader();
        }
        try (InputStream in = loader.getResourceAsStream(resourcePath)) {
            if (in == null) {
                throw new IllegalArgumentException("history resource not found: " + resourcePath);
            }
            RecordedExecution recorded = MAPPER.readValue(in, RecordedExecution.class);
            long scheduledEventId = recorded.history().getLast().eventId();
            WorkflowTask task = new WorkflowTask(REPLAY_ID, recorded.workflowType(), recorded.definitionVersion(),
                    scheduledEventId, 1, recorded.workflowInputJson(), recorded.history());
            return replay(workflowClass, task);
        } catch (JacksonException | IOException ex) {
            throw new IllegalArgumentException("cannot read history resource " + resourcePath, ex);
        }
    }

    /**
     * Command events in {@code history} as the commands that produced them.
     *
     * @param history recorded events, oldest first; not null
     * @return commands in that order; never null
     */
    static List<WorkflowCommand> recordedCommands(List<HistoryEvent> history) {
        List<WorkflowCommand> commands = new ArrayList<>();
        for (HistoryEvent event : history) {
            switch (event.eventType()) {
                case ACTIVITY_SCHEDULED -> commands.add(
                        WorkflowCommand.scheduleActivity(event.activityName(), event.timeoutMillis()));
                case WORKFLOW_COMPLETED -> commands.add(WorkflowCommand.completeWorkflow(event.payloadJson()));
                case WORKFLOW_FAILED -> commands.add(WorkflowCommand.failWorkflow(event.error()));
                case CHILD_WORKFLOW_STARTED -> commands.add(WorkflowCommand.startChild(
                        event.workflowType(), event.payloadJson(),
                        event.relatedWorkflowId() == null ? null : event.relatedWorkflowId().toString()));
                case WORKFLOW_CONTINUED_AS_NEW -> commands.add(WorkflowCommand.continueAsNew(event.payloadJson()));
                default -> {
                }
            }
        }
        return List.copyOf(commands);
    }

    /**
     * Renders a command list for a non-determinism message.
     *
     * @param commands commands; not null
     * @return a single line
     */
    private static String describe(List<WorkflowCommand> commands) {
        return commands.stream().map(WorkflowReplayer::describe).collect(Collectors.joining(", "));
    }

    /**
     * Renders one command.
     *
     * @param command command; not null
     * @return a short label
     */
    private static String describe(WorkflowCommand command) {
        if (command.type() == WorkflowCommandType.SCHEDULE_ACTIVITY) {
            return "SCHEDULE_ACTIVITY(" + command.scheduleActivity().activityName() + ")";
        }
        if (command.type() == WorkflowCommandType.COMPLETE_WORKFLOW) {
            return "COMPLETE_WORKFLOW(" + command.completeWorkflow().resultJson() + ")";
        }
        if (command.type() == WorkflowCommandType.START_CHILD_WORKFLOW) {
            return "START_CHILD_WORKFLOW(" + command.startChild().workflowType() + ")";
        }
        if (command.type() == WorkflowCommandType.CONTINUE_AS_NEW) {
            return "CONTINUE_AS_NEW(" + command.continueAsNew().inputJson() + ")";
        }
        return "FAIL_WORKFLOW(" + command.failWorkflow().error() + ")";
    }
}
