package com.workflowengine.runtime;

import com.workflowengine.domain.WorkflowDefinition;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;

/**
 * Adds the {@code TIMER_SIGNAL} definition to an engine context.
 *
 * <p>{@code @TestConfiguration} is not component-scanned, so other engine tests
 * keep admitting only {@code ORDER}. Phase 17 tests pass this class as a source.
 * No failure handling of its own.
 */
@TestConfiguration
public class TimerSignalTestConfig {

    /**
     * The test workflow type.
     *
     * @return the definition bean
     */
    @Bean
    public WorkflowDefinition timerSignalWorkflowDefinition() {
        return new TimerSignalWorkflowDefinition();
    }
}
