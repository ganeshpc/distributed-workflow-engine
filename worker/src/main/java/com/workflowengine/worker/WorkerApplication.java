package com.workflowengine.worker;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * One worker process for ORDER decisions and every ORDER activity.
 *
 * <p>Depends on {@code engine-api} and {@code workflow-sdk}, never on
 * {@code engine}. Since Phase 14 it has two jobs on two listeners. It consumes
 * {@code workflow.tasks.<queue>} (and its sticky queue), replays each task's
 * history through the ORDER workflow function on a workflow-sdk thread, and
 * publishes the commands and the task token on {@code workflow.task.results};
 * that is where the next step is decided. A sticky task carries only the new
 * events; the listener appends them to the cached prefix before replay. It
 * consumes {@code activity.tasks.<queue>}, runs the stub, and publishes
 * {@code activity.results}; its own database stores finished attempts so a
 * redelivery does not run the stub again. Scan stays in this package so an
 * engine test classpath cannot pick these beans up inside the engine context.
 *
 * <p>Process singleton. A missing broker fails startup. Activity failures
 * become result messages; they do not crash the process.
 */
@SpringBootApplication(scanBasePackages = "com.workflowengine.worker")
public class WorkerApplication {

    /**
     * Starts the worker.
     *
     * @param args Spring Boot arguments, including the Kafka bootstrap servers
     */
    public static void main(String[] args) {
        SpringApplication.run(WorkerApplication.class, args);
    }
}
