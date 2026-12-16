package com.workflowengine.worker.workflow;

import com.workflowengine.api.workflow.HistoryEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;

/**
 * This worker's bounded cache of replayed workflow history, for sticky tasks.
 *
 * <p>After a workflow task is decided, the worker keeps the full history it
 * replayed. The engine sends the next task for that execution to this worker's
 * sticky queue with only the events after the last cached one. {@link #extend}
 * appends them when the first new event id is the cached last id plus one.
 * A gap or a missing entry is a miss: the listener tells the engine, which
 * republishes the same attempt on the normal queue with the full history.
 * Entries are evicted least-recently-used once the cache exceeds
 * {@code workflow.worker.sticky-cache-size} (default 1000 executions). The
 * cache holds history only, not a suspended workflow. Since Phase 16 the
 * decider is the workflow SDK, which replays the cached prefix plus the new
 * events from the first event. A version marker is an ordinary event in that
 * list: one recorded earlier stays in the prefix, and one just appended
 * arrives in the new events. The key is the run id. A child or a
 * continue-as-new run has a new id and an empty history, so
 * {@link #extend} on that id does not return another run's prefix.
 *
 * <p>Thread-safe through one lock. Process-wide singleton. The bound is the
 * memory limit: each entry is the history of one hot execution, and the eldest
 * is dropped when the cap is passed. A dropped execution misses its next
 * sticky task and is repaired by the normal-queue fallback.
 */
@Component
public class StickyHistoryCache {

    private final int capacity;
    private final ReentrantLock lock = new ReentrantLock();
    private final LinkedHashMap<UUID, List<HistoryEvent>> entries;

    /**
     * Builds the cache.
     *
     * @param capacity maximum cached executions; values below 1 are treated as 1
     */
    public StickyHistoryCache(@Value("${workflow.worker.sticky-cache-size:1000}") int capacity) {
        this.capacity = Math.max(capacity, 1);
        this.entries = new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<UUID, List<HistoryEvent>> eldest) {
                return size() > StickyHistoryCache.this.capacity;
            }
        };
    }

    /**
     * Appends partial history to the cached history of an execution.
     *
     * @param workflowId execution id
     * @param newEvents events after the last cached one, oldest first; not null
     * @return the full history on a hit; empty on a miss, and the stale entry is dropped
     */
    public Optional<List<HistoryEvent>> extend(UUID workflowId, List<HistoryEvent> newEvents) {
        lock.lock();
        try {
            List<HistoryEvent> cached = entries.get(workflowId);
            long lastId = cached == null || cached.isEmpty() ? -1 : cached.getLast().eventId();
            boolean contiguous = cached != null
                    && (newEvents.isEmpty() || newEvents.getFirst().eventId() == lastId + 1);
            if (!contiguous) {
                entries.remove(workflowId);
                return Optional.empty();
            }
            List<HistoryEvent> full = new ArrayList<>(cached.size() + newEvents.size());
            full.addAll(cached);
            full.addAll(newEvents);
            List<HistoryEvent> stored = List.copyOf(full);
            entries.put(workflowId, stored);
            return Optional.of(stored);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Stores the full history this worker replayed.
     *
     * @param workflowId execution id
     * @param fullHistory every event from the first, oldest first; not null
     */
    public void put(UUID workflowId, List<HistoryEvent> fullHistory) {
        lock.lock();
        try {
            entries.put(workflowId, List.copyOf(fullHistory));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Drops one execution.
     *
     * @param workflowId execution id
     */
    public void evict(UUID workflowId) {
        lock.lock();
        try {
            entries.remove(workflowId);
        } finally {
            lock.unlock();
        }
    }

    /**
     * How many executions are cached.
     *
     * @return size, at most the configured capacity
     */
    public int size() {
        lock.lock();
        try {
            return entries.size();
        } finally {
            lock.unlock();
        }
    }
}
