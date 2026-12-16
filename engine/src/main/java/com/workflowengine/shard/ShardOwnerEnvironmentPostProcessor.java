package com.workflowengine.shard;

import org.springframework.boot.EnvironmentPostProcessor;
import org.springframework.boot.SpringApplication;
import org.springframework.core.Ordered;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Pins one shard owner id and the two Kafka consumer groups that must carry it.
 *
 * <p>Phase 21. {@code application.yml} sets {@code workflow.shard.owner-id} to
 * {@code ${random.uuid}}. Spring resolves that placeholder again on every
 * lookup, so the lease owner and the two group ids would be three different
 * values. This processor runs after config data is loaded, reads the owner id
 * once (or generates one when it is blank), and installs that same string as
 * the lease owner, {@code spring.kafka.consumer.group-id},
 * {@code workflow.dispatch.workflow-task-results-group}, and
 * {@code workflow.dispatch.heartbeat-group}. Heartbeats use a per-owner group
 * so every history server receives every heartbeat and only the shard owner replies.
 *
 * <p>A command-line {@code --workflow.shard.owner-id} wins the read, and the
 * groups are derived from it. Not a Spring bean. Failure to load this class
 * leaves the placeholder split in place; registration is
 * {@code META-INF/spring.factories}.
 */
public class ShardOwnerEnvironmentPostProcessor implements EnvironmentPostProcessor, Ordered {

    /** Property that names this history server. */
    static final String OWNER_ID = "workflow.shard.owner-id";

    /** Activity-result consumer group. */
    static final String ACTIVITY_GROUP = "spring.kafka.consumer.group-id";

    /** Workflow-task-result consumer group. */
    static final String WORKFLOW_TASK_GROUP = "workflow.dispatch.workflow-task-results-group";

    /** Activity-heartbeat consumer group. Phase 23 records ride this group. */
    static final String HEARTBEAT_GROUP = "workflow.dispatch.heartbeat-group";

    /**
     * Freezes the owner id and writes the result and heartbeat group ids from it.
     *
     * @param environment application environment, including config data and command line
     * @param application the starting application; unused
     */
    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
        String ownerId = environment.getProperty(OWNER_ID);
        if (ownerId == null || ownerId.isBlank()) {
            ownerId = UUID.randomUUID().toString();
        }
        Map<String, Object> values = new LinkedHashMap<>();
        values.put(OWNER_ID, ownerId);
        values.put(ACTIVITY_GROUP, "workflow-engine-" + ownerId);
        values.put(WORKFLOW_TASK_GROUP, "workflow-engine-workflow-tasks-" + ownerId);
        values.put(HEARTBEAT_GROUP, "workflow-engine-heartbeats-" + ownerId);
        environment.getPropertySources().addFirst(new MapPropertySource("shardOwner", values));
    }

    /**
     * Runs after config data so {@code application.yml} and the command line are visible.
     *
     * @return lowest precedence
     */
    @Override
    public int getOrder() {
        return Ordered.LOWEST_PRECEDENCE;
    }
}
