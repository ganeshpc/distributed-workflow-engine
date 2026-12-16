package com.workflowengine.runtime;

import com.workflowengine.domain.WorkflowDefinition;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;

/**
 * Adds the {@code LIFECYCLE} definition to an engine context.
 *
 * <p>{@code @TestConfiguration} is not component-scanned. Phase 23 tests pass
 * this class as a source. Other engine tests keep admitting only {@code ORDER}.
 */
@TestConfiguration
public class LifecycleTestConfig {

    /**
     * The test workflow type.
     *
     * @return the definition bean
     */
    @Bean
    public WorkflowDefinition lifecycleWorkflowDefinition() {
        return new LifecycleWorkflowDefinition();
    }
}
