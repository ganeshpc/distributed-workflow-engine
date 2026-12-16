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
 * Test-profile registration of {@code TIMER_SIGNAL}.
 *
 * <p>Phase 17. The worker runs the function only when its {@code test} profile
 * is on, and that profile also subscribes to {@link TaskQueueNames#TIMER_SIGNAL_WORKFLOWS}.
 * A production engine does not admit the type. It schedules no activities, so
 * the first workflow task moves the instance {@code PENDING} to {@code RUNNING}
 * without an activity row. It is not {@code ORDER} and does not change ORDER's
 * terminal versions.
 *
 * <p>Spring configuration, active only on the {@code test} profile. The
 * definition is immutable. Putting the bean in main, rather than only in test
 * sources, is what lets a deployed engine with {@code spring.profiles.active=test}
 * accept the type. An unknown type is still rejected by admission.
 */
@Configuration
@Profile("test")
public class TimerSignalWorkflowConfiguration {

    /** Workflow type clients send. Matches the worker's test decider. */
    public static final String TYPE = "TIMER_SIGNAL";

    /**
     * Registers {@link #TYPE}.
     *
     * @return the definition bean
     */
    @Bean
    public WorkflowDefinition timerSignalWorkflow() {
        return new TimerSignalDefinition();
    }

    /**
     * {@code TIMER_SIGNAL} with no projection rows.
     *
     * <p>Immutable. Version is 1. Workflow tasks use the timer-signal queue so
     * they do not share a delivery with {@code ORDER}. No failure handling of
     * its own.
     */
    private static final class TimerSignalDefinition implements WorkflowDefinition {

        /** {@inheritDoc} */
        @Override
        public String type() {
            return TYPE;
        }

        /** {@inheritDoc} */
        @Override
        public int version() {
            return 1;
        }

        /** {@inheritDoc} */
        @Override
        public String workflowTaskQueue() {
            return TaskQueueNames.TIMER_SIGNAL_WORKFLOWS;
        }

        /** {@inheritDoc} */
        @Override
        public String activityTaskQueue() {
            return TaskQueueNames.TIMER_SIGNAL_ACTIVITIES;
        }

        /**
         * No projection rows. The function uses a timer and a signal.
         *
         * @return an empty list
         */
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
