package com.workflowengine.runtime;

import com.workflowengine.domain.WorkflowDefinition;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;

/**
 * Adds the {@code TIMER_SIGNAL} definition to an engine context.
 *
 * <p>{@code @TestConfiguration} is not component-scanned. Phase 17 tests that do
 * not activate the {@code test} profile pass this class as a source. The same
 * type is also registered from {@code TimerSignalWorkflowConfiguration} when
 * that profile is on. Do not load both: the registry rejects a duplicate type.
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
