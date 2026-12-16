package com.workflowengine.api.activity;

/**
 * How an activity reports progress while {@link Activity#execute} is running.
 *
 * <p>Phase 23. The worker binds a {@link Transport} on the listener thread
 * before it calls the activity and clears it afterwards. {@link #heartbeat}
 * sends the details to the engine over Kafka, keyed by the activity task
 * token, and returns whether cancellation was requested. The engine does not
 * append a history event for the call. Workflow code must not call this type:
 * it is for activity implementations, and there is no transport on a
 * workflow thread.
 *
 * <p>The binding is a thread-local. Two activities on different threads do
 * not see each other's transport. A call with no binding returns false and
 * records nothing, so a unit test that does not start the worker can call it.
 */
public final class ActivityHeartbeats {

    private static final ThreadLocal<Transport> CURRENT = new ThreadLocal<>();

    private ActivityHeartbeats() {
    }

    /**
     * Sends one heartbeat and waits for the engine's reply.
     *
     * <p>Called on the activity thread. Details are not logged by this type.
     *
     * @param detailsJson progress JSON; may be null
     * @return true when the reply says cancellation was requested
     */
    public static boolean heartbeat(String detailsJson) {
        Transport transport = CURRENT.get();
        if (transport == null) {
            return false;
        }
        return transport.record(detailsJson);
    }

    /**
     * Installs {@code transport} on this thread.
     *
     * <p>The worker calls this immediately before {@link Activity#execute}
     * and {@link #clear()} in a {@code finally}. A nested bind replaces the
     * previous transport until clear.
     *
     * @param transport heartbeat sender for the current attempt; not null
     */
    public static void bind(Transport transport) {
        if (transport == null) {
            throw new IllegalArgumentException("transport is required");
        }
        CURRENT.set(transport);
    }

    /**
     * Drops this thread's transport so a pooled thread cannot heartbeat for
     * an attempt that has already finished.
     */
    public static void clear() {
        CURRENT.remove();
    }

    /**
     * Sends one heartbeat for the attempt the worker is executing.
     *
     * <p>Implementations belong to the worker. They may block the activity
     * thread until the engine replies. They must not append history.
     */
    public interface Transport {

        /**
         * Records {@code detailsJson} and returns the cancellation flag.
         *
         * @param detailsJson progress JSON; may be null
         * @return true when the engine asked the activity to stop
         */
        boolean record(String detailsJson);
    }
}
