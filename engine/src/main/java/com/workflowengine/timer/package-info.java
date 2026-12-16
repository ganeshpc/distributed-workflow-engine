/**
 * Durable timers (Phase 17).
 *
 * <p>A <strong>timer</strong> is a row in {@code workflow_timer} created in the
 * same transaction that appends {@code TIMER_STARTED}. The fire time is the
 * engine {@link java.time.Clock} plus the duration on the command, never the
 * worker's clock. {@link com.workflowengine.runtime.TimerPoller} deletes the
 * row in the transaction that appends {@code TIMER_FIRED}. A fired timer is
 * not in the table, so a restarted engine cannot fire it again. A timer whose
 * row is still there fires after the restart. This is not the Phase 3
 * activity deadline.
 */
package com.workflowengine.timer;
