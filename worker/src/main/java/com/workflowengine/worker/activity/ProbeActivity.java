package com.workflowengine.worker.activity;

import com.workflowengine.api.activity.Activity;
import com.workflowengine.api.activity.ActivityContext;
import com.workflowengine.api.activity.ActivityResult;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/**
 * Test activity named {@code PROBE}.
 *
 * <p>Present only when the worker's {@code test} profile is on. The body is
 * {@link ActivityProbe}, which tests arm before they start a workflow. It is
 * not part of ORDER. A production worker does not register it. Runs on the
 * activity listener thread. Does not throw for the plans the hook defines.
 */
@Component
@Profile("test")
public class ProbeActivity implements Activity {

    /** Activity name the lifecycle workflow schedules. */
    public static final String NAME = "PROBE";

    /** {@inheritDoc} */
    @Override
    public String name() {
        return NAME;
    }

    /**
     * {@inheritDoc}
     *
     * <p>Delegates to {@link ActivityProbe#execute}. The listener has already
     * bound the heartbeat transport.
     */
    @Override
    public ActivityResult execute(ActivityContext context) {
        return ActivityProbe.execute(context);
    }
}
