package com.workflowengine.runtime;

import com.workflowengine.timer.WorkflowTimerEntity;
import com.workflowengine.timer.WorkflowTimerRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.data.domain.Limit;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.util.List;

/**
 * Fires durable timers whose engine-clock fire time has passed.
 *
 * <p>This is not {@link TimeoutPoller}. That poller records activity and
 * workflow-task deadlines. This one reads {@code workflow_timer}, at most
 * {@code workflow.timer.batch-size} rows per pass, and asks
 * {@link WorkflowExecutor#fireTimer} to append {@code TIMER_FIRED} and delete
 * the row. A timer that is not yet due is left for a later pass. A restarted
 * process runs {@link #onReady} and fires whatever the table still holds.
 *
 * <p>Runs on the scheduler thread, the same single thread as the other
 * pollers. Does not sleep for a fire time: the test clock moves, and the next
 * pass observes it. Disabling {@code workflow.timer.enabled} stops this scan
 * only. A database failure is logged by the executor and the next pass retries.
 */
@Slf4j
@Component
public class TimerPoller {

    private final WorkflowTimerRepository timers;
    private final WorkflowExecutor executor;
    private final Clock clock;
    private final boolean enabled;
    private final int batchSize;

    /**
     * Builds the poller.
     *
     * @param timers due-timer query
     * @param executor writer of {@code TIMER_FIRED}
     * @param clock same clock that stamped {@code fire_at}
     * @param enabled when false, scans are no-ops
     * @param batchSize maximum timers one pass will fire; at least 1
     */
    public TimerPoller(
            WorkflowTimerRepository timers,
            WorkflowExecutor executor,
            Clock clock,
            @Value("${workflow.timer.enabled:true}") boolean enabled,
            @Value("${workflow.timer.batch-size:100}") int batchSize
    ) {
        this.timers = timers;
        this.executor = executor;
        this.clock = clock;
        this.enabled = enabled;
        this.batchSize = Math.max(batchSize, 1);
    }

    /** Startup pass so a timer that came due while the process was down fires immediately. */
    @EventListener(ApplicationReadyEvent.class)
    public void onReady() {
        scan();
    }

    /** Periodic pass. The delay is {@code workflow.timer.interval-ms}, not a fire time. */
    @Scheduled(fixedDelayString = "${workflow.timer.interval-ms:1000}")
    public void scheduled() {
        scan();
    }

    /**
     * Fires up to {@code batchSize} due timers. Each fire is its own transaction.
     */
    public void scan() {
        if (!enabled) {
            return;
        }
        List<WorkflowTimerEntity> due = timers.findByFireAtLessThanEqualOrderByFireAtAsc(
                clock.instant(), Limit.of(batchSize));
        for (WorkflowTimerEntity timer : due) {
            executor.fireTimer(timer.getWorkflowInstanceId(), timer.getStartedEventId());
        }
    }
}
