package com.workflowengine.shard;

/**
 * The caller tried to append history for a shard this process does not hold
 * at the epoch it acquired.
 *
 * <p>Thrown from {@link ShardOwnership#fence} inside the append transaction,
 * which rolls that transaction back so zero events are written. Kafka listeners
 * catch it and acknowledge the record: retrying on this server cannot succeed
 * after a newer epoch took the shard. Admission of a new key, and a signal,
 * cancel, or terminate for an execution on a shard this process does not hold,
 * let it reach {@code RestExceptionHandler}, which maps it to HTTP 503. The
 * body stays generic. A heartbeat on another shard is caught by the listener
 * and is not replied to. A query does not throw this: a query appends nothing.
 *
 * <p>Not a database error. Correctness over availability: an uncertain or stale
 * owner appends nothing.
 */
public class ShardNotOwnedException extends RuntimeException {

    /**
     * Records why this process must not append.
     *
     * @param message log text; shard and owner only, never SQL
     */
    public ShardNotOwnedException(String message) {
        super(message);
    }
}
