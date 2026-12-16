package com.workflowengine.worker.workflow;

import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;
import com.workflowengine.sdk.ChildWorkflowFailure;
import com.workflowengine.sdk.QueryMethod;
import com.workflowengine.sdk.SignalMethod;
import com.workflowengine.sdk.Workflow;
import com.workflowengine.sdk.WorkflowFailure;
import com.workflowengine.sdk.WorkflowInterface;
import com.workflowengine.sdk.WorkflowMethod;
import com.workflowengine.sdk.WorkflowRuntime;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

import java.util.List;

/**
 * Test-profile workflow functions for child workflows and continue-as-new.
 *
 * <p>Phase 19. The type names match {@code ProbeWorkflowConfiguration} in the
 * engine. None of them schedules an activity. They run only when the worker's
 * {@code test} profile is on. Each function is deterministic: it branches on
 * the workflow input and on recorded child results, and it does not read a
 * clock or generate an id.
 *
 * <p>The configuration is a Spring singleton on the {@code test} profile. The
 * workflow classes are constructed by the SDK per task, on a workflow-sdk thread.
 */
@Configuration
@Profile("test")
public class ProbeWorkflows {

    /** Parent type. Keep equal to the engine's {@code PARENT_CHILD}. */
    public static final String PARENT = "PARENT_CHILD";

    /** Child type. Keep equal to the engine's {@code CHILD_ECHO}. */
    public static final String CHILD = "CHILD_ECHO";

    /** Continue-as-new type. Keep equal to the engine's {@code CONTINUE_RUN}. */
    public static final String CONTINUE = "CONTINUE_RUN";

    /** Continues once, then waits. Keep equal to the engine's {@code HOLD_CONTINUE}. */
    public static final String HOLD_CONTINUE = "HOLD_CONTINUE";

    /**
     * Decider for {@link #PARENT}.
     *
     * @return the decider
     */
    @Bean
    public WorkflowDecider parentChildDecider() {
        return new ProbeDecider(PARENT, ParentChildImpl.class);
    }

    /**
     * Decider for {@link #CHILD}.
     *
     * @return the decider
     */
    @Bean
    public WorkflowDecider childEchoDecider() {
        return new ProbeDecider(CHILD, ChildEchoImpl.class);
    }

    /**
     * Decider for {@link #CONTINUE}.
     *
     * @return the decider
     */
    @Bean
    public WorkflowDecider continueRunDecider() {
        return new ProbeDecider(CONTINUE, ContinueRunImpl.class);
    }

    /**
     * Decider for {@link #HOLD_CONTINUE}.
     *
     * @return the decider
     */
    @Bean
    public WorkflowDecider holdContinueDecider() {
        return new ProbeDecider(HOLD_CONTINUE, HoldContinueImpl.class);
    }

    /**
     * Parent contract: one method that starts {@link ChildEcho} and returns its result.
     *
     * <p>Runs on a workflow-sdk thread. No failure handling on the interface.
     */
    @WorkflowInterface
    public interface ParentChild {

        /**
         * Starts the echo child with the same input.
         *
         * @param input workflow input JSON
         * @return the child result, or a caught-failure JSON object
         */
        @WorkflowMethod
        String run(String input);
    }

    /**
     * Starts {@link #CHILD} and completes with its result. A child failure is caught
     * and returned as JSON so the parent still completes.
     *
     * <p>Constructed per workflow task. Must stay deterministic.
     */
    public static final class ParentChildImpl implements ParentChild {

        /** Set before the child call so a query can see the park. */
        private String phase = "before";

        /** {@inheritDoc} */
        @Override
        public String run(String input) {
            phase = "parent";
            try {
                String result = Workflow.executeChild(CHILD, input, null);
                phase = "done";
                return result;
            } catch (ChildWorkflowFailure failure) {
                phase = "failed";
                return "{\"caught\":\"" + failure.getError() + "\"}";
            }
        }

        /**
         * Reports where replay stopped. A running child leaves this at {@code parent}.
         *
         * @return the phase
         */
        @QueryMethod
        public String phase() {
            return phase;
        }
    }

    /**
     * Child contract: echo the input, or fail when it asks to.
     *
     * <p>Runs on a workflow-sdk thread. No failure handling on the interface.
     */
    @WorkflowInterface
    public interface ChildEcho {

        /**
         * Echoes {@code input}, or fails the workflow.
         *
         * @param input workflow input JSON
         * @return the same JSON when the child succeeds
         */
        @WorkflowMethod
        String run(String input);
    }

    /**
     * Echoes its input. Input containing {@code "fail":true}, with or without a
     * space after the colon, fails the workflow with {@code child-failed}.
     *
     * <p>Constructed per workflow task. Must stay deterministic. The returned
     * text is stored as JSONB, so success returns the input unchanged.
     */
    public static final class ChildEchoImpl implements ChildEcho {

        /** Set by {@link #go} so a held child can finish after the parent has closed. */
        private boolean go;

        /** {@inheritDoc} */
        @Override
        public String run(String input) {
            if (input != null && input.replace(" ", "").contains("\"hold\":true")) {
                Workflow.await(() -> go);
            }
            if (input != null && input.replace(" ", "").contains("\"fail\":true")) {
                throw new WorkflowFailure("child-failed");
            }
            return input;
        }

        /**
         * Releases a child that was started with {@code hold}.
         *
         * @param payload ignored JSON body
         */
        @SignalMethod
        public void go(String payload) {
            go = true;
        }
    }

    /**
     * Continue-as-new contract. The input is a JSON object with an {@code n} field.
     *
     * <p>Runs on a workflow-sdk thread. No failure handling on the interface.
     */
    @WorkflowInterface
    public interface ContinueRun {

        /**
         * Continues until {@code n} is 5, then returns the input.
         *
         * @param input JSON object {@code {"n": <number>}}
         * @return that JSON once {@code n} is at least 5
         */
        @WorkflowMethod
        String run(String input);
    }

    /**
     * Continues as new five times from {@code n = 0}, then returns the input
     * that carries {@code n = 5}. Each run's history stays the events of that
     * run only.
     *
     * <p>Constructed per workflow task. The number parse tolerates the space
     * JSONB inserts after a colon. Must stay deterministic.
     */
    public static final class ContinueRunImpl implements ContinueRun {

        /** {@inheritDoc} */
        @Override
        public String run(String input) {
            int n = number(input);
            if (n < 5) {
                Workflow.continueAsNew(withNumber(input, n + 1));
            }
            return input;
        }

        /**
         * Reads the integer after the {@code n} field.
         *
         * @param input workflow input; contains {@code "n"}
         * @return the integer
         */
        static int number(String input) {
            int colon = input.indexOf(':', input.indexOf("\"n\""));
            int start = colon + 1;
            while (start < input.length() && input.charAt(start) == ' ') {
                start++;
            }
            int end = start;
            while (end < input.length() && Character.isDigit(input.charAt(end))) {
                end++;
            }
            return Integer.parseInt(input.substring(start, end));
        }

        /**
         * Replaces the integer after {@code n} and leaves the rest of the JSON.
         *
         * @param input current input
         * @param n replacement value
         * @return JSON text for the next run
         */
        static String withNumber(String input, int n) {
            int colon = input.indexOf(':', input.indexOf("\"n\""));
            int start = colon + 1;
            while (start < input.length() && input.charAt(start) == ' ') {
                start++;
            }
            int end = start;
            while (end < input.length() && Character.isDigit(input.charAt(end))) {
                end++;
            }
            return input.substring(0, start) + n + input.substring(end);
        }
    }

    /**
     * Continues once, then waits until {@code go}. Used to show that cancel and
     * terminate of the closed run are rejected while the current run is open.
     *
     * <p>Constructed per task. Must stay deterministic. The fresh input is the
     * only state copied onto the new run.
     */
    public static final class HoldContinueImpl {

        /** Set by {@link #go}. */
        private boolean go;

        /**
         * Continues as new, or waits on the fresh run.
         *
         * @param input workflow input JSON
         * @return the fresh input after the wait
         */
        @WorkflowMethod
        public String run(String input) {
            if (input != null && input.replace(" ", "").contains("\"fresh\":true")) {
                Workflow.await(() -> go);
                return input;
            }
            Workflow.continueAsNew("{\"fresh\":true}");
            return input;
        }

        /**
         * Releases the fresh run.
         *
         * @param payload ignored JSON body
         */
        @SignalMethod
        public void go(String payload) {
            go = true;
        }
    }

    /**
     * Adapter from one probe type to {@link WorkflowRuntime}.
     *
     * <p>Stateless. A worker failure is rethrown so the listener retries the
     * task without closing the execution. Definition version must be 1.
     */
    private static final class ProbeDecider implements WorkflowDecider {

        private final String type;
        private final Class<?> workflowClass;

        private ProbeDecider(String type, Class<?> workflowClass) {
            this.type = type;
            this.workflowClass = workflowClass;
        }

        /** {@inheritDoc} */
        @Override
        public String workflowType() {
            return type;
        }

        /**
         * {@inheritDoc}
         *
         * @throws IllegalArgumentException when the definition version is not 1
         * @throws IllegalStateException when the function fails the task
         */
        @Override
        public List<WorkflowCommand> decide(WorkflowTask task) {
            if (task.definitionVersion() != 1) {
                throw new IllegalArgumentException("unsupported definition version " + task.definitionVersion());
            }
            WorkflowRuntime.Decision decision = WorkflowRuntime.decide(workflowClass, task);
            if (decision.failure() != null) {
                throw new IllegalStateException(decision.failure());
            }
            return decision.commands();
        }

        /**
         * {@inheritDoc}
         *
         * @throws IllegalArgumentException when the query name is unknown
         * @throws IllegalStateException when replay or the handler fails
         */
        @Override
        public String answerQuery(WorkflowTask task, String queryName, String queryPayloadJson) {
            WorkflowRuntime.QueryAnswer answer = WorkflowRuntime.query(
                    workflowClass, task, queryName, queryPayloadJson);
            if (answer.failure() != null) {
                if (answer.failure().startsWith("UNKNOWN_QUERY")) {
                    throw new IllegalArgumentException(answer.failure());
                }
                throw new IllegalStateException(answer.failure());
            }
            return answer.result();
        }
    }
}
