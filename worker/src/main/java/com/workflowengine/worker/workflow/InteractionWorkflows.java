package com.workflowengine.worker.workflow;

import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;
import com.workflowengine.sdk.SignalMethod;
import com.workflowengine.sdk.Workflow;
import com.workflowengine.sdk.WorkflowMethod;
import com.workflowengine.sdk.WorkflowRuntime;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

import java.util.List;

/**
 * Test-profile workflows for timers and signals meeting continue-as-new.
 *
 * <p>Phase 17 and Phase 19 together. {@code SIGNAL_CONTINUE} waits for a signal
 * and then continues as new. The signal stays on the closed run. The new run's
 * history starts at admission. {@code TIMER_CONTINUE} returns a timer command
 * and continue-as-new in one decision, which is the case {@link Workflow#sleep}
 * cannot produce because sleep parks until the timer fires. The engine drops
 * that unfired timer and does not copy it. Both types run only on the
 * {@code test} profile.
 *
 * <p>Spring configuration. The workflow classes are constructed per task.
 */
@Configuration
@Profile("test")
public class InteractionWorkflows {

    /** Signal, then continue-as-new. Keep equal to the engine registration. */
    public static final String SIGNAL_CONTINUE = "SIGNAL_CONTINUE";

    /** Unfired timer in the same completion as continue-as-new. */
    public static final String TIMER_CONTINUE = "TIMER_CONTINUE";

    /** Input of the run started by either continue-as-new. */
    public static final String FRESH = "{\"fresh\":true}";

    /**
     * Decider for {@link #SIGNAL_CONTINUE}.
     *
     * @return the decider
     */
    @Bean
    public WorkflowDecider signalContinueDecider() {
        return new SdkDecider(SIGNAL_CONTINUE, SignalContinueImpl.class);
    }

    /**
     * Decider for {@link #TIMER_CONTINUE}.
     *
     * @return the decider
     */
    @Bean
    public WorkflowDecider timerContinueDecider() {
        return new TimerContinueDecider();
    }

    /**
     * Waits for signal {@code go}, then continues as new with {@link #FRESH}.
     *
     * <p>The fresh run returns without reading a signal. Constructed per task.
     * Must stay deterministic.
     */
    public static final class SignalContinueImpl {

        private boolean go;

        /**
         * Continues after {@code go}, or completes when the input is fresh.
         *
         * @param input workflow input JSON
         * @return {@code fresh} on the new run
         */
        @WorkflowMethod
        public String run(String input) {
            if (input != null && input.replace(" ", "").contains("\"fresh\":true")) {
                return "\"fresh\"";
            }
            Workflow.await(() -> go);
            Workflow.continueAsNew(FRESH);
            return "\"fresh\"";
        }

        /**
         * Lets {@link #run} continue as new.
         *
         * @param payload ignored JSON body
         */
        @SignalMethod
        public void go(String payload) {
            go = true;
        }
    }

    /**
     * Runs one class through {@link WorkflowRuntime}.
     *
     * <p>Stateless. A worker failure is rethrown.
     */
    private static final class SdkDecider implements WorkflowDecider {

        private final String type;
        private final Class<?> workflowClass;

        private SdkDecider(String type, Class<?> workflowClass) {
            this.type = type;
            this.workflowClass = workflowClass;
        }

        /** {@inheritDoc} */
        @Override
        public String workflowType() {
            return type;
        }

        /** {@inheritDoc} */
        @Override
        public List<WorkflowCommand> decide(WorkflowTask task) {
            WorkflowRuntime.Decision decision = WorkflowRuntime.decide(workflowClass, task);
            if (decision.failure() != null) {
                throw new IllegalStateException(decision.failure());
            }
            return decision.commands();
        }
    }

    /**
     * Emits an unfired timer and continue-as-new together, then completes the fresh run.
     *
     * <p>Stateless. The same history always yields the same commands. The fresh
     * run has no timer and no signal.
     */
    private static final class TimerContinueDecider implements WorkflowDecider {

        /** {@inheritDoc} */
        @Override
        public String workflowType() {
            return TIMER_CONTINUE;
        }

        /** {@inheritDoc} */
        @Override
        public List<WorkflowCommand> decide(WorkflowTask task) {
            if (task.workflowInputJson() != null && task.workflowInputJson().replace(" ", "").contains("\"fresh\":true")) {
                return List.of(WorkflowCommand.completeWorkflow("\"fresh\""));
            }
            return List.of(
                    WorkflowCommand.startTimer("pending", 3_600_000L),
                    WorkflowCommand.continueAsNew(FRESH));
        }
    }
}
