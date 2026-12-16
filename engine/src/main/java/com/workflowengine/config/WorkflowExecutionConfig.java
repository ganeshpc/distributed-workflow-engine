package com.workflowengine.config;

import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.TaskExecutor;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import java.time.Clock;

/**
 * Pool that runs {@link com.workflowengine.runtime.WorkflowExecutor#run} (task
 * publishing) after the admit transaction commits, plus the clock and scheduler.
 *
 * <p>Daemon threads, prefix {@code workflow-}. Shutdown does not wait for
 * in-flight publishes: outstanding tasks stay recorded in history for the
 * recovery scanner.
 * Enables scheduling for {@link com.workflowengine.runtime.RecoveryScanner}
 * and {@link com.workflowengine.runtime.TimeoutPoller}.
 */
@Configuration
@EnableScheduling
public class WorkflowExecutionConfig {

    /**
     * Builds the pool admission submits to.
     *
     * @return initialized {@code TaskExecutor} named {@code workflowTaskExecutor}
     */
    @Bean
    public TaskExecutor workflowTaskExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(4);
        executor.setMaxPoolSize(8);
        executor.setQueueCapacity(100);
        executor.setThreadNamePrefix("workflow-");
        executor.setWaitForTasksToCompleteOnShutdown(false);
        executor.setDaemon(true);
        executor.initialize();
        return executor;
    }

    /**
     * Clock used for {@code next_attempt_at}, {@code deadline_at}, and the
     * workflow-task dispatch time and deadline. Tests replace
     * it by registering a {@code Clock} bean before this configuration is processed.
     *
     * @return UTC system clock when no other {@code Clock} bean exists
     */
    @Bean
    @ConditionalOnMissingBean(Clock.class)
    public Clock clock() {
        return Clock.systemUTC();
    }

    /**
     * Daemon scheduler so recovery and timeout ticks do not keep the JVM alive
     * after tests or {@code spring-boot:run} shutdown. Both pollers share this
     * single thread; neither sleeps for a step's timeout.
     *
     * @return single-thread scheduler named {@code schedule-}
     */
    @Bean
    public TaskScheduler taskScheduler() {
        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(1);
        scheduler.setThreadNamePrefix("schedule-");
        scheduler.setDaemon(true);
        scheduler.initialize();
        return scheduler;
    }
}
