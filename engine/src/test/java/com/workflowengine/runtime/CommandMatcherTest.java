package com.workflowengine.runtime;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.api.workflow.WorkflowCommand;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pure checks of the match-or-extend rule. No Spring and no database.
 */
class CommandMatcherTest {

    private static final List<HistoryEvent> ONE_SCHEDULED = List.of(
            event(1, HistoryEventType.WORKFLOW_ADMITTED, null),
            event(2, HistoryEventType.WORKFLOW_TASK_SCHEDULED, null),
            event(3, HistoryEventType.WORKFLOW_TASK_COMPLETED, null),
            event(4, HistoryEventType.ACTIVITY_SCHEDULED, "CREATE_ORDER"),
            event(5, HistoryEventType.ACTIVITY_COMPLETED, "CREATE_ORDER"),
            event(6, HistoryEventType.WORKFLOW_TASK_SCHEDULED, null));

    /** Matching commands are replayed; the rest are returned as the extension. */
    @Test
    void matchingPrefixIsReplayedAndTheRestExtends() {
        CommandMatcher.Outcome outcome = CommandMatcher.match(ONE_SCHEDULED, List.of(
                schedule("CREATE_ORDER"), schedule("RESERVE_INVENTORY")));

        assertThat(outcome).isEqualTo(new CommandMatcher.Accepted(List.of(schedule("RESERVE_INVENTORY"))));
    }

    /** An empty extension is a valid completion that appends only the task completion. */
    @Test
    void exactReplayWithNothingNewIsAccepted() {
        assertThat(CommandMatcher.match(ONE_SCHEDULED, List.of(schedule("CREATE_ORDER"))))
                .isEqualTo(new CommandMatcher.Accepted(List.of()));
    }

    /** A different activity at a recorded position is non-determinism. */
    @Test
    void differentActivityIsNonDeterministic() {
        CommandMatcher.Outcome outcome = CommandMatcher.match(ONE_SCHEDULED, List.of(
                schedule("RESERVE_INVENTORY"), schedule("PROCESS_PAYMENT")));

        assertThat(outcome).isInstanceOf(CommandMatcher.Rejected.class);
        assertThat(((CommandMatcher.Rejected) outcome).cause()).isEqualTo(CommandMatcher.NON_DETERMINISTIC);
        assertThat(((CommandMatcher.Rejected) outcome).detail()).contains("CREATE_ORDER", "RESERVE_INVENTORY");
    }

    /** A different command type at a recorded position is non-determinism. */
    @Test
    void differentCommandTypeIsNonDeterministic() {
        CommandMatcher.Outcome outcome = CommandMatcher.match(ONE_SCHEDULED, List.of(
                WorkflowCommand.completeWorkflow(null)));

        assertThat(((CommandMatcher.Rejected) outcome).cause()).isEqualTo(CommandMatcher.NON_DETERMINISTIC);
    }

    /** Dropping a recorded command is non-determinism. */
    @Test
    void missingRecordedCommandIsNonDeterministic() {
        CommandMatcher.Outcome outcome = CommandMatcher.match(ONE_SCHEDULED, List.of());

        assertThat(((CommandMatcher.Rejected) outcome).cause()).isEqualTo(CommandMatcher.NON_DETERMINISTIC);
    }

    /** Scheduling a recorded activity name again is a bad command. */
    @Test
    void schedulingTheSameActivityTwiceIsABadCommand() {
        CommandMatcher.Outcome outcome = CommandMatcher.match(ONE_SCHEDULED, List.of(
                schedule("CREATE_ORDER"), schedule("CREATE_ORDER")));

        assertThat(((CommandMatcher.Rejected) outcome).cause()).isEqualTo(CommandMatcher.BAD_COMMAND);
    }

    /** Nothing may follow a closing command. */
    @Test
    void commandAfterCloseIsABadCommand() {
        CommandMatcher.Outcome outcome = CommandMatcher.match(ONE_SCHEDULED, List.of(
                schedule("CREATE_ORDER"), WorkflowCommand.completeWorkflow("{}"), schedule("RESERVE_INVENTORY")));

        assertThat(((CommandMatcher.Rejected) outcome).cause()).isEqualTo(CommandMatcher.BAD_COMMAND);
    }

    /** The timeout is recorded but is not part of the identity comparison. */
    @Test
    void timeoutIsNotComparedOnReplay() {
        assertThat(CommandMatcher.match(ONE_SCHEDULED, List.of(WorkflowCommand.scheduleActivity("CREATE_ORDER", 1L))))
                .isEqualTo(new CommandMatcher.Accepted(List.of()));
    }

    private static WorkflowCommand schedule(String activity) {
        return WorkflowCommand.scheduleActivity(activity, 300_000L);
    }

    private static HistoryEvent event(long id, HistoryEventType type, String activity) {
        return new HistoryEvent(id, type, activity, null, 1, null, null, null, null, null, null);
    }
}
