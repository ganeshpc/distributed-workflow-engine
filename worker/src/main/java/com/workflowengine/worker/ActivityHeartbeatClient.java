package com.workflowengine.worker;

import com.workflowengine.api.activity.ActivityHeartbeat;
import com.workflowengine.api.activity.ActivityHeartbeatResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Sends an activity heartbeat on Kafka and waits for the engine's reply.
 *
 * <p>Phase 23. The record is published on {@code activity.heartbeats} with
 * the activity task token as the key. The engine replies on
 * {@code activity.heartbeat.results}. This class does not append history and
 * does not log the token or the details. A missing reply returns false so
 * the activity keeps running; the next heartbeat can try again. The map is
 * process-wide. A restart drops in-flight waits.
 *
 * <p>Called on the activity listener thread. The reply arrives on a different
 * listener thread. Safe for concurrent heartbeats from different activities.
 */
@Component
@Slf4j
public class ActivityHeartbeatClient {

    private final KafkaTemplate<String, ActivityHeartbeat> kafka;
    private final String topic;
    private final long timeoutMs;
    private final ConcurrentHashMap<String, CompletableFuture<ActivityHeartbeatResponse>> pending =
            new ConcurrentHashMap<>();

    /**
     * Builds the client.
     *
     * @param kafka producer; the value is the heartbeat record
     * @param topic {@code activity.heartbeats}
     * @param timeoutMs how long to wait for the reply, in milliseconds
     */
    public ActivityHeartbeatClient(
            KafkaTemplate<String, ActivityHeartbeat> kafka,
            @Value("${workflow.dispatch.heartbeat-topic:activity.heartbeats}") String topic,
            @Value("${workflow.heartbeat.timeout-ms:5000}") long timeoutMs
    ) {
        this.kafka = kafka;
        this.topic = topic;
        this.timeoutMs = Math.max(timeoutMs, 1);
    }

    /**
     * Records {@code detailsJson} for {@code taskToken}.
     *
     * @param taskToken activity task token; not logged
     * @param detailsJson progress JSON; may be null; not logged
     * @return true when the engine says cancellation was requested
     */
    public boolean beat(String taskToken, String detailsJson) {
        String replyToken = UUID.randomUUID().toString();
        CompletableFuture<ActivityHeartbeatResponse> future = new CompletableFuture<>();
        pending.put(replyToken, future);
        try {
            kafka.send(topic, taskToken, new ActivityHeartbeat(taskToken, detailsJson, replyToken))
                    .get(10, TimeUnit.SECONDS);
            ActivityHeartbeatResponse response = future.get(timeoutMs, TimeUnit.MILLISECONDS);
            return response.cancelRequested();
        } catch (TimeoutException ex) {
            log.info("heartbeat reply missed");
            return false;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted publishing heartbeat", ex);
        } catch (ExecutionException ex) {
            throw new IllegalStateException("heartbeat publish failed", ex.getCause() == null ? ex : ex.getCause());
        } catch (RuntimeException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalStateException("heartbeat publish failed", ex);
        } finally {
            pending.remove(replyToken, future);
        }
    }

    /**
     * Completes the waiter for {@code response}, if the activity is still waiting.
     *
     * <p>Called on the heartbeat-results listener thread. A late or duplicate
     * reply is ignored.
     *
     * @param response engine reply; ignored when null
     */
    public void complete(ActivityHeartbeatResponse response) {
        if (response == null || response.replyToken() == null) {
            return;
        }
        CompletableFuture<ActivityHeartbeatResponse> future = pending.remove(response.replyToken());
        if (future != null) {
            future.complete(response);
        }
    }
}
