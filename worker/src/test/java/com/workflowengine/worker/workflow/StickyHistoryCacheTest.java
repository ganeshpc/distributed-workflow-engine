package com.workflowengine.worker.workflow;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.HistoryEventType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The sticky history cache appends a contiguous suffix and drops the eldest
 * execution past its capacity.
 */
class StickyHistoryCacheTest {

    @Test
    void extendHitsOnlyWhenTheSuffixContinuesTheCache() {
        StickyHistoryCache cache = new StickyHistoryCache(10);
        UUID id = UUID.randomUUID();
        cache.put(id, List.of(event(1), event(2)));

        assertThat(cache.extend(id, List.of(event(3), event(4)))).contains(List.of(event(1), event(2), event(3), event(4)));
        assertThat(cache.extend(UUID.randomUUID(), List.of(event(1)))).isEmpty();
        assertThat(cache.extend(id, List.of(event(9)))).isEmpty();
        assertThat(cache.extend(id, List.of(event(3)))).isEmpty();
    }

    /**
     * A new run starts at event 1 under its own id. Extending it must not
     * return another run's cached prefix, even when that prefix is still present.
     */
    @Test
    void aNewRunDoesNotReuseAnotherRunsCache() {
        StickyHistoryCache cache = new StickyHistoryCache(10);
        UUID continued = UUID.randomUUID();
        UUID next = UUID.randomUUID();
        List<HistoryEvent> previous = List.of(event(1), event(2), event(3));
        cache.put(continued, previous);

        assertThat(cache.extend(next, List.of(event(1)))).isEmpty();
        assertThat(cache.extend(continued, List.of(event(4)))).contains(List.of(event(1), event(2), event(3), event(4)));
    }

    @Test
    void capacityEvictsTheLeastRecentlyUsedExecution() {
        StickyHistoryCache cache = new StickyHistoryCache(1);
        UUID first = UUID.randomUUID();
        UUID second = UUID.randomUUID();
        cache.put(first, List.of(event(1)));
        cache.put(second, List.of(event(1)));

        assertThat(cache.size()).isEqualTo(1);
        assertThat(cache.extend(first, List.of(event(2)))).isEmpty();
        assertThat(cache.extend(second, List.of(event(2)))).isPresent();
    }

    private static HistoryEvent event(long id) {
        return new HistoryEvent(id, HistoryEventType.WORKFLOW_TASK_SCHEDULED, null, null, 1, null, null, null);
    }
}
