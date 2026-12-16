package com.workflowengine.runtime;

import com.workflowengine.api.activity.ActivityHeartbeat;
import com.workflowengine.api.activity.ActivityHeartbeatResponse;
import com.workflowengine.matching.HeartbeatDecision;
import com.workflowengine.shard.ShardNotOwnedException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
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
 * <p>The consumer group contains this server's owner id, so every history
 * server receives every heartbeat. A server that does not hold the execution's
 * stored shard acknowledges the record and does not publish a reply. The
 * holder is the one the worker waits for. Spring singleton.
 */
@Slf4j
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
            groupId = "${workflow.dispatch.heartbeat-group:workflow-engine-heartbeats-${workflow.shard.owner-id}}"
    )
    public void onHeartbeat(ActivityHeartbeat heartbeat) {
        HeartbeatDecision decision;
        try {
            decision = executor.heartbeat(heartbeat.taskToken(), heartbeat.detailsJson());
        } catch (ShardNotOwnedException ex) {
            log.info("heartbeat skipped reason=not_owner detail={}", ex.getMessage());
            return;
        }
        publisher.publishHeartbeatResponse(heartbeat.taskToken(), new ActivityHeartbeatResponse(
                heartbeat.replyToken(), decision.accepted(), decision.cancelRequested()));
    }
}
