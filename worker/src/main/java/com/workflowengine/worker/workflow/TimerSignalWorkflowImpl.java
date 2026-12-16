package com.workflowengine.worker.workflow;

import com.workflowengine.sdk.Workflow;

/**
 * {@link TimerSignalWorkflow} as one workflow function.
 *
 * <p>Replay constructs a new instance per task. {@code phase} and {@code signal}
 * are rebuilt from history: a timer parks in {@code sleeping} until
 * {@code TIMER_FIRED}, and {@code ping} is delivered when {@link Workflow#await}
 * runs. The function does not read a clock. Signal and query methods do not
 * call {@link Workflow}. Not a Spring bean; the decider names this class.
 */
public class TimerSignalWorkflowImpl implements TimerSignalWorkflow {

    private String phase = "init";
    private String signal;

    /** {@inheritDoc} */
    @Override
    public String run(String input) {
        if (input != null && input.contains("\"timer\"")) {
            phase = "sleeping";
            Workflow.sleep(SLEEP);
            phase = "slept";
            return "\"slept\"";
        }
        phase = "waiting";
        Workflow.await(() -> signal != null);
        phase = "signaled";
        return signal;
    }

    /** {@inheritDoc} */
    @Override
    public void ping(String payload) {
        signal = payload;
    }

    /** {@inheritDoc} */
    @Override
    public String phase() {
        return phase;
    }
}
