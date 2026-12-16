package com.workflowengine.worker;

import com.workflowengine.api.activity.ActivityHeartbeatResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Delivers a heartbeat reply to the activity thread that is waiting for it.
 *
 * <p>Phase 23. This consumer is not the activity-task listener, so a reply
 * can arrive while that listener is blocked inside the activity. A value
 * that is not an {@link ActivityHeartbeatResponse} is skipped by the
 * consumer error handler. Nothing is appended.
 *
 * <p>Spring singleton. One group for this worker process.
 */
@Component
@RequiredArgsConstructor
public class HeartbeatResponseListener {

    private final ActivityHeartbeatClient heartbeats;

    /**
     * Hands one reply to {@link ActivityHeartbeatClient#complete}.
     *
     * @param response reply Spring Kafka deserialized; not null when the method is invoked
     */
    @KafkaListener(
            topics = "${workflow.dispatch.heartbeat-results-topic:activity.heartbeat.results}",
            groupId = "${workflow.worker.heartbeat-results-group:workflow-worker-heartbeats}"
    )
    public void onResponse(ActivityHeartbeatResponse response) {
        heartbeats.complete(response);
    }
}
