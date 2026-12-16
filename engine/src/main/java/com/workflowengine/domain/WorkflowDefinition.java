package com.workflowengine.domain;

import java.util.List;
import java.util.Optional;

/**
 * Engine-side registration of one workflow type.
 *
 * <p>Since Phase 14 this is not the workflow's logic. Decision code runs in the
 * worker and replays history; the engine never walks this list to pick the next
 * activity. The engine uses a definition to accept the type on admission, to
 * copy {@link #version()} onto {@code definition_version}, to lay out the
 * forward activities as {@code PENDING} projection rows, and to know which
 * activities are compensations so the projection can show {@code COMPENSATING},
 * {@code COMPENSATED} forward rows, and a {@code COMPENSATED} instance.
 *
 * <p>Not part of {@code engine-api}: workers do not load definitions.
 * Implementations are Spring singletons and must be immutable after
 * construction. Duplicate {@link #type()} values fail registry startup.
 */
public interface WorkflowDefinition {

    /**
     * Returns the type clients send on POST, for example {@code ORDER}.
     *
     * @return non-blank type key
     */
    String type();

    /**
     * Returns the definition version copied onto {@code definition_version}
     * and sent on every workflow task.
     *
     * @return integer {@code >= 1}
     */
    int version();

    /**
     * Returns the forward activities in projection order. Index is {@code position}.
     *
     * @return immutable list, empty when the type schedules no activities
     */
    List<StepDefinition> steps();

    /**
     * Whether {@code activityName} is the compensator of some forward activity.
     *
     * @param activityName activity name; may be null
     * @return true when a step names it as {@link StepDefinition#compensationName()}
     */
    default boolean isCompensation(String activityName) {
        return forwardOf(activityName).isPresent();
    }

    /**
     * Finds the forward activity that {@code compensationName} undoes.
     *
     * @param compensationName activity name; may be null
     * @return the forward activity name, or empty when {@code compensationName} is not a compensator
     */
    default Optional<String> forwardOf(String compensationName) {
        if (compensationName == null) {
            return Optional.empty();
        }
        return steps().stream()
                .filter(step -> compensationName.equals(step.compensationName()))
                .map(StepDefinition::name)
                .findFirst();
    }
}
