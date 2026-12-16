package com.workflowengine.worker;

import com.workflowengine.api.matching.TaskQueueNames;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * The task queues this worker process subscribes to, and the sticky queue it
 * advertises when it completes a workflow task.
 *
 * <p>Phase 15. A worker subscribes to the Kafka topic for each configured
 * queue ({@link TaskQueueNames#topic}). Workflow tasks and activity tasks use
 * different prefixes, so they are different deliveries even when the queue
 * names differ only by kind. When {@code workflow.worker.consume-sticky} is
 * true (the default), the worker also subscribes to its own sticky workflow
 * queue. A test can turn that off to simulate a sticky worker that is gone:
 * completions still name the sticky queue, and nothing consumes it until the
 * engine falls back to the normal queue.
 *
 * <p>Spring singleton. The topic lists are fixed at construction; a listener
 * container reads them once at start. Not a source of tasks. No failure
 * handling beyond rejecting an empty queue list at startup.
 */
@Component("workerTaskQueues")
@Slf4j
public class WorkerTaskQueues {

    private final String[] workflowTopics;
    private final String[] activityTopics;
    private final String[] queryTopics;
    private final String stickyQueue;

    /**
     * Builds the topic lists from configuration.
     *
     * @param workflowPrefix prefix for workflow task topics, including the separator
     * @param activityPrefix prefix for activity task topics, including the separator
     * @param queryPrefix prefix for query topics, including the separator
     * @param workflowQueues comma-separated workflow task queues this worker serves
     * @param activityQueues comma-separated activity task queues this worker serves
     * @param stickyQueue queue named on workflow-task completions; one worker owns it
     * @param consumeSticky when true, also subscribe to {@code stickyQueue}
     */
    public WorkerTaskQueues(
            @Value("${workflow.dispatch.workflow-task-topic-prefix:workflow.tasks.}") String workflowPrefix,
            @Value("${workflow.dispatch.activity-task-topic-prefix:activity.tasks.}") String activityPrefix,
            @Value("${workflow.dispatch.query-topic-prefix:workflow.queries.}") String queryPrefix,
            @Value("${workflow.worker.workflow-task-queues:order-workflows}") String workflowQueues,
            @Value("${workflow.worker.activity-task-queues:order-activities}") String activityQueues,
            @Value("${workflow.worker.sticky-queue:sticky-worker-1}") String stickyQueue,
            @Value("${workflow.worker.consume-sticky:true}") boolean consumeSticky
    ) {
        if (!TaskQueueNames.isValid(stickyQueue)) {
            throw new IllegalStateException("sticky queue is invalid");
        }
        this.stickyQueue = stickyQueue;
        List<String> workflow = split(workflowQueues);
        this.queryTopics = topics(queryPrefix, workflow);
        if (consumeSticky) {
            workflow.add(stickyQueue);
        }
        this.workflowTopics = topics(workflowPrefix, workflow);
        this.activityTopics = topics(activityPrefix, split(activityQueues));
        log.info("worker queues workflowTopics={} activityTopics={} stickyQueue={} consumeSticky={}",
                Arrays.toString(this.workflowTopics), Arrays.toString(this.activityTopics), stickyQueue, consumeSticky);
    }

    /**
     * Workflow task topics this process consumes.
     *
     * @return at least one topic
     */
    public String[] workflowTopics() {
        return workflowTopics.clone();
    }

    /**
     * Activity task topics this process consumes.
     *
     * @return at least one topic
     */
    public String[] activityTopics() {
        return activityTopics.clone();
    }

    /**
     * Query topics for the workflow queues this process serves, not the sticky queue.
     *
     * <p>A query carries full history, so it does not need the worker that cached
     * a prefix. Phase 17.
     *
     * @return one topic per configured workflow queue
     */
    public String[] queryTopics() {
        return queryTopics.clone();
    }

    /**
     * Sticky queue named on a workflow-task completion.
     *
     * @return queue name; not null
     */
    public String stickyQueue() {
        return stickyQueue;
    }

    private static List<String> split(String csv) {
        List<String> names = new ArrayList<>();
        for (String part : csv.split(",")) {
            String name = part.trim();
            if (name.isEmpty()) {
                continue;
            }
            if (!TaskQueueNames.isValid(name)) {
                throw new IllegalStateException("task queue is invalid");
            }
            names.add(name);
        }
        if (names.isEmpty()) {
            throw new IllegalStateException("at least one task queue is required");
        }
        return names;
    }

    private static String[] topics(String prefix, List<String> queues) {
        return queues.stream().distinct().map(queue -> TaskQueueNames.topic(prefix, queue)).toArray(String[]::new);
    }
}
