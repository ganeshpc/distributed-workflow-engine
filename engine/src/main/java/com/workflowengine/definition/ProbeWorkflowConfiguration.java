package com.workflowengine.definition;

import com.workflowengine.api.matching.TaskQueueNames;
import com.workflowengine.domain.StepDefinition;
import com.workflowengine.domain.WorkflowDefinition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

import java.util.List;
import java.util.Optional;

/**
 * Test-profile registrations for the Phase 19 probe workflows.
 *
 * <p>These types have no activities. The worker runs the functions only when
 * its {@code test} profile is on, which is how engine tests start them. A
 * production engine does not admit them. They are not {@code ORDER} and do
 * not change ORDER's terminal versions.
 *
 * <p>Spring configuration, active only on the {@code test} profile. The
 * definitions are immutable. An unknown type is still rejected by admission.
 */
@Configuration
@Profile("test")
public class ProbeWorkflowConfiguration {

    /** Parent that starts {@link #CHILD} and returns or catches its result. */
    public static final String PARENT = "PARENT_CHILD";

    /** Child that echoes its input, or fails when the input says {@code fail}. */
    public static final String CHILD = "CHILD_ECHO";

    /** Workflow that continue-as-new until its {@code n} input reaches 5. */
    public static final String CONTINUE = "CONTINUE_RUN";

    /** Waits for a signal, then continues as new. The signal stays on the closed run. */
    public static final String SIGNAL_CONTINUE = "SIGNAL_CONTINUE";

    /**
     * Starts a timer and continues as new in one decision. The unfired timer is
     * dropped and the new run starts with an empty history.
     */
    public static final String TIMER_CONTINUE = "TIMER_CONTINUE";

    /** Continues once, then waits. The fresh run stays open until signaled. */
    public static final String HOLD_CONTINUE = "HOLD_CONTINUE";

    /**
     * Registers {@link #PARENT}.
     *
     * @return the definition
     */
    @Bean
    public WorkflowDefinition parentChildProbe() {
        return new EmptyDefinition(PARENT);
    }

    /**
     * Registers {@link #CHILD}.
     *
     * @return the definition
     */
    @Bean
    public WorkflowDefinition childEchoProbe() {
        return new EmptyDefinition(CHILD);
    }

    /**
     * Registers {@link #CONTINUE}.
     *
     * @return the definition
     */
    @Bean
    public WorkflowDefinition continueRunProbe() {
        return new EmptyDefinition(CONTINUE);
    }

    /**
     * Registers {@link #SIGNAL_CONTINUE}.
     *
     * @return the definition
     */
    @Bean
    public WorkflowDefinition signalContinueProbe() {
        return new EmptyDefinition(SIGNAL_CONTINUE);
    }

    /**
     * Registers {@link #TIMER_CONTINUE}.
     *
     * @return the definition
     */
    @Bean
    public WorkflowDefinition timerContinueProbe() {
        return new EmptyDefinition(TIMER_CONTINUE);
    }

    /**
     * Registers {@link #HOLD_CONTINUE}.
     *
     * @return the definition
     */
    @Bean
    public WorkflowDefinition holdContinueProbe() {
        return new EmptyDefinition(HOLD_CONTINUE);
    }

    /**
     * A workflow type with no projection rows.
     *
     * <p>Immutable. Version is 1. No compensation activities, so a failed close
     * stays {@code FAILED}. Workflow tasks use the ORDER workflow queue so the
     * test worker, which subscribes to that queue, receives them. The types
     * schedule no activities. No failure handling of its own.
     */
    private static final class EmptyDefinition implements WorkflowDefinition {

        private final String type;

        private EmptyDefinition(String type) {
            this.type = type;
        }

        /** {@inheritDoc} */
        @Override
        public String type() {
            return type;
        }

        /** {@inheritDoc} */
        @Override
        public int version() {
            return 1;
        }

        /** {@inheritDoc} */
        @Override
        public String workflowTaskQueue() {
            return TaskQueueNames.ORDER_WORKFLOWS;
        }

        /** {@inheritDoc} */
        @Override
        public String activityTaskQueue() {
            return TaskQueueNames.ORDER_ACTIVITIES;
        }

        /** {@inheritDoc} */
        @Override
        public List<StepDefinition> steps() {
            return List.of();
        }

        /** {@inheritDoc} */
        @Override
        public Optional<String> forwardOf(String compensationName) {
            return Optional.empty();
        }
    }
}
