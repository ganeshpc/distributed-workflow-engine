package com.workflowengine.runtime;

import com.workflowengine.api.activity.ActivityHeartbeat;
import com.workflowengine.api.activity.ActivityHeartbeatResponse;
import com.workflowengine.matching.HeartbeatDecision;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Records an activity heartbeat and replies with the cancellation flag.
 *
 * <p>Phase 23. Runs on the engine's Kafka listener for
 * {@code activity.heartbeats}. The record is keyed by the activity task
 * token. {@link WorkflowExecutor#heartbeat} stores the time and the details
 * in matching state and does not append history. The reply is published
 * after that transaction commits. A value that is not an
 * {@link ActivityHeartbeat} is skipped by the consumer error handler. The
 * token and the details are not logged.
 *
 * <p>Spring singleton. One consumer group for this process.
 */
@Component
@RequiredArgsConstructor
public class HeartbeatListener {

    private final WorkflowExecutor executor;
    private final TaskPublisher publisher;

    /**
     * Handles one heartbeat.
     *
     * @param heartbeat request Spring Kafka deserialized; not null when the method is invoked
     */
    @KafkaListener(
            topics = "${workflow.dispatch.heartbeat-topic:activity.heartbeats}",
            groupId = "${workflow.dispatch.heartbeat-group:workflow-engine-heartbeats}"
    )
    public void onHeartbeat(ActivityHeartbeat heartbeat) {
        HeartbeatDecision decision = executor.heartbeat(heartbeat.taskToken(), heartbeat.detailsJson());
        publisher.publishHeartbeatResponse(heartbeat.taskToken(), new ActivityHeartbeatResponse(
                heartbeat.replyToken(), decision.accepted(), decision.cancelRequested()));
    }
}
