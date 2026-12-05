package com.workflowengine.domain;

/**
 * One forward activity in a {@link WorkflowDefinition}'s projection layout.
 *
 * <p>Since Phase 14 the engine does not decide which activity runs next; the
 * worker's decision code does, by replaying history. The engine keeps this
 * record for two projection jobs only: admission creates one {@code PENDING}
 * {@code workflow_step} row per forward activity, in list order, and the
 * projection marks a forward row {@code COMPENSATED} when the activity named by
 * {@link #compensationName()} completes. Timeouts and retry policy travel on the
 * schedule-activity command, not here.
 *
 * <p>Immutable. Safe to share from a singleton definition.
 *
 * @param name activity name, for example {@code CREATE_ORDER}; not blank
 * @param compensationName activity that undoes this one after a later failure;
 * null when this activity has no compensator
 */
public record StepDefinition(String name, String compensationName) {

    /**
     * Rejects a blank name.
     *
     * @throws IllegalArgumentException if {@code name} is null or blank
     */
    public StepDefinition {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("name is required");
        }
    }

    /**
     * Forward activity with no compensator.
     *
     * @param name activity name; not blank
     */
    public StepDefinition(String name) {
        this(name, null);
    }
}
