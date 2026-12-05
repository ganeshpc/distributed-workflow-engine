package com.workflowengine.worker.workflow;

import com.workflowengine.api.workflow.HistoryEvent;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Read-only view of recorded activity results that decision code awaits during replay.
 *
 * <p>Replay walks the workflow from the beginning. When the code reaches an
 * activity, {@link #outcome} answers whether history already holds that
 * activity's result. Present means the code continues with the recorded value;
 * empty means the code stops there and waits for a later workflow task. Only
 * {@code ACTIVITY_COMPLETED}, {@code ACTIVITY_FAILED}, and
 * {@code ACTIVITY_TIMED_OUT} count as results.
 *
 * <p>Immutable after construction; built per workflow task on the listener thread.
 */
public final class HistoryReplay {

    private final Map<String, ActivityOutcome> outcomes;

    private HistoryReplay(Map<String, ActivityOutcome> outcomes) {
        this.outcomes = Map.copyOf(outcomes);
    }

    /**
     * Indexes the results recorded in {@code history} by activity name.
     *
     * @param history recorded events, oldest first; not null
     * @return replay view
     */
    public static HistoryReplay of(List<HistoryEvent> history) {
        Map<String, ActivityOutcome> outcomes = new HashMap<>();
        for (HistoryEvent event : history) {
            switch (event.eventType()) {
                case ACTIVITY_COMPLETED -> outcomes.put(event.activityName(),
                        new ActivityOutcome(true, event.payloadJson(), null));
                case ACTIVITY_FAILED, ACTIVITY_TIMED_OUT -> outcomes.put(event.activityName(),
                        new ActivityOutcome(false, event.payloadJson(), event.error()));
                default -> {
                }
            }
        }
        return new HistoryReplay(outcomes);
    }

    /**
     * The recorded result of {@code activityName}.
     *
     * @param activityName activity the code is awaiting
     * @return the result, or empty when history has none yet
     */
    public Optional<ActivityOutcome> outcome(String activityName) {
        return Optional.ofNullable(outcomes.get(activityName));
    }

    /**
     * One recorded activity result.
     *
     * @param succeeded true for {@code ACTIVITY_COMPLETED}
     * @param outputJson recorded output, or null
     * @param error recorded failure text for a failure or timeout, otherwise null
     */
    public record ActivityOutcome(boolean succeeded, String outputJson, String error) {
    }
}
