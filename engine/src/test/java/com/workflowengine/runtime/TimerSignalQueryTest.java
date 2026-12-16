package com.workflowengine.runtime;

import com.workflowengine.WorkflowEngineApplication;
import com.workflowengine.api.StartWorkflowCommand;
import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.application.StartWorkflowService;
import com.workflowengine.history.WorkflowEventEntity;
import com.workflowengine.history.WorkflowHistory;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import com.workflowengine.persistence.WorkflowInstanceRepository;
import com.workflowengine.support.AdjustableClock;
import com.workflowengine.support.KafkaWorkers;
import com.workflowengine.support.TestCredentials;
import com.workflowengine.support.WorkflowAwait;
import com.workflowengine.web.ApiKeyAuthFilter;
import com.workflowengine.timer.WorkflowTimerEntity;
import com.workflowengine.timer.WorkflowTimerRepository;
import com.workflowengine.worker.workflow.TimerSignalWorkflow;
import com.workflowengine.worker.workflow.WorkflowTaskBlockHook;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.context.WebApplicationContext;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static org.springframework.test.web.servlet.setup.MockMvcBuilders.webAppContextSetup;

/**
 * Phase 17: a timer fires from the engine clock, survives a restart, a signal
 * sent during a workflow task is observed later, and a query appends nothing.
 *
 * <p>Uses Testcontainers Postgres and Kafka. Does not sleep for the timer's
 * fire time. {@code ORDER} is not started here. MockMvc includes
 * {@link com.workflowengine.web.ApiKeyAuthFilter} and sends
 * {@link com.workflowengine.support.TestCredentials}, because signal and query
 * are {@code /api/v1} routes.
 */
class TimerSignalQueryTest {

    private static final Instant START = Instant.parse("2026-06-01T00:00:00Z");
    private static final AdjustableClock CLOCK = new AdjustableClock(START);
    private static final Duration WAIT = Duration.ofSeconds(20);

    private static PostgreSQLContainer postgres;
    private static KafkaContainer kafka;
    private static ConfigurableApplicationContext worker;

    @BeforeAll
    static void startInfra() {
        kafka = KafkaWorkers.newContainer();
        kafka.start();
        worker = KafkaWorkers.startWorker(kafka,
                "--workflow.worker.workflow-task-queues=order-workflows," + TimerSignalWorkflow.TASK_QUEUE);
        postgres = new PostgreSQLContainer("postgres:16")
                .waitingFor(new WaitAllStrategy()
                        .withStrategy(Wait.forLogMessage(
                                ".*database system is ready to accept connections.*\\s", 2))
                        .withStrategy(Wait.forListeningPort())
                        .withStartupTimeout(Duration.ofSeconds(90)));
        postgres.start();
    }

    @AfterAll
    static void stopInfra() {
        if (worker != null) {
            worker.close();
        }
        if (kafka != null) {
            kafka.close();
        }
        if (postgres != null) {
            postgres.close();
        }
    }

    @BeforeEach
    void resetClock() {
        WorkflowTaskBlockHook.clear();
        CLOCK.reset();
    }

    @AfterEach
    void releaseHook() {
        WorkflowTaskBlockHook.clear();
        CLOCK.reset();
    }

    /**
     * The first workflow task marks the instance running even when it schedules
     * no activity. A signal wait returns no command. A timer returns only
     * {@code START_TIMER}. Both stay at version 1, the one increment of that
     * completion. ORDER still folds inside the transaction that schedules its
     * first activity, so this does not add a version.
     */
    @Test
    void firstWorkflowTaskWithoutAnActivityMarksTheInstanceRunning() {
        ConfigurableApplicationContext context = startContext(CLOCK);
        try {
            assertRunningAtVersionOne(start(context, "signal").instance());
            assertRunningAtVersionOne(start(context, "timer").instance());
        } finally {
            context.close();
        }
    }

    /** The workflow stays open until the engine clock reaches the fire time. */
    @Test
    void timerCompletesOnlyAfterTheClockPassesTheFireTime() throws Exception {
        ConfigurableApplicationContext context = startContext(CLOCK);
        try {
            Started started = start(context, "timer");
            TimerPoller poller = context.getBean(TimerPoller.class);
            WorkflowTimerEntity timer = context.getBean(WorkflowTimerRepository.class)
                    .findByWorkflowInstanceIdAndStartedEventId(
                            started.id(), started.instance().getLastEventId())
                    .orElseThrow();
            assertThat(timer.getFireAt()).isEqualTo(START.plus(TimerSignalWorkflow.SLEEP));
            poller.scan();
            assertThat(types(context, started.id())).doesNotContain(HistoryEventType.TIMER_FIRED);
            assertThat(context.getBean(WorkflowInstanceRepository.class).findById(started.id()).orElseThrow().getStatus())
                    .isNotEqualTo(WorkflowStatus.COMPLETED);

            CLOCK.advance(TimerSignalWorkflow.SLEEP);
            poller.scan();
            WorkflowInstanceEntity done = WorkflowAwait.awaitTerminal(
                    context.getBean(WorkflowInstanceRepository.class), started.id(), WAIT);
            assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
            assertThat(done.getOutputJson()).isEqualTo("\"slept\"");
            List<HistoryEventType> events = types(context, started.id());
            assertThat(events.indexOf(HistoryEventType.TIMER_STARTED))
                    .isLessThan(events.indexOf(HistoryEventType.TIMER_FIRED));
            assertThat(events.stream().filter(type -> type == HistoryEventType.TIMER_FIRED).count()).isEqualTo(1);
        } finally {
            context.close();
        }
    }

    /** A new engine against the same database fires the stored timer once. */
    @Test
    void timerSurvivesRestartAndFiresOnce() {
        UUID workflowId;
        ConfigurableApplicationContext first = startContext(CLOCK);
        try {
            workflowId = start(first, "timer").id();
        } finally {
            first.close();
        }

        CLOCK.advance(TimerSignalWorkflow.SLEEP.plusSeconds(1));
        ConfigurableApplicationContext recovered = startContext(CLOCK);
        try {
            WorkflowInstanceEntity done = WorkflowAwait.awaitTerminal(
                    recovered.getBean(WorkflowInstanceRepository.class), workflowId, WAIT);
            assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
            assertThat(types(recovered, workflowId).stream()
                    .filter(type -> type == HistoryEventType.TIMER_FIRED).count()).isEqualTo(1);
            recovered.getBean(TimerPoller.class).scan();
            assertThat(types(recovered, workflowId).stream()
                    .filter(type -> type == HistoryEventType.TIMER_FIRED).count()).isEqualTo(1);
        } finally {
            recovered.close();
        }
    }

    /** A signal that arrives while a workflow task is outstanding is seen later. */
    @Test
    void signalDuringOutstandingTaskIsNotLost() throws Exception {
        WorkflowTaskBlockHook.install();
        ConfigurableApplicationContext context = startContext(CLOCK);
        try {
            var admission = context.getBean(StartWorkflowService.class).start(new StartWorkflowCommand(
                    TimerSignalWorkflow.TYPE, "signal-" + UUID.randomUUID(), "{\"mode\":\"signal\"}"));
            UUID id = admission.snapshot().id();
            assertThat(WorkflowTaskBlockHook.awaitBlocked(WAIT)).isTrue();
            long scheduled = context.getBean(WorkflowInstanceRepository.class)
                    .findById(id).orElseThrow().getWorkflowTaskScheduledEventId();
            mock(context).perform(post("/api/v1/workflows/" + id + "/signals/ping")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"note\":\"go\"}"))
                    .andExpect(status().isAccepted());
            WorkflowInstanceEntity during = context.getBean(WorkflowInstanceRepository.class)
                    .findById(id).orElseThrow();
            assertThat(during.getWorkflowTaskScheduledEventId()).isEqualTo(scheduled);
            assertThat(types(context, id)).contains(HistoryEventType.WORKFLOW_SIGNALED);
            assertThat(types(context, id).stream()
                    .filter(type -> type == HistoryEventType.WORKFLOW_TASK_SCHEDULED).count()).isEqualTo(1);

            WorkflowTaskBlockHook.release();
            WorkflowInstanceEntity done = WorkflowAwait.awaitTerminal(
                    context.getBean(WorkflowInstanceRepository.class), id, WAIT);
            assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
            assertThat(done.getOutputJson()).contains("note").contains("go");
        } finally {
            WorkflowTaskBlockHook.release();
            context.close();
        }
    }

    /** A signal to a finished execution is 409, and an unknown id is 404. */
    @Test
    void signalToCompletedIsConflictAndUnknownIdIsNotFound() throws Exception {
        ConfigurableApplicationContext context = startContext(CLOCK);
        try {
            Started started = start(context, "timer");
            context.getBean(TimerPoller.class).scan();
            CLOCK.advance(TimerSignalWorkflow.SLEEP);
            context.getBean(TimerPoller.class).scan();
            WorkflowAwait.awaitTerminal(context.getBean(WorkflowInstanceRepository.class), started.id(), WAIT);

            mock(context).perform(post("/api/v1/workflows/" + started.id() + "/signals/ping")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"note\":\"late\"}"))
                    .andExpect(status().isConflict())
                    .andExpect(jsonPath("$.error").value("Conflict"));
            mock(context).perform(post("/api/v1/workflows/" + UUID.randomUUID() + "/signals/ping")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"note\":\"missing\"}"))
                    .andExpect(status().isNotFound())
                    .andExpect(jsonPath("$.error").value("Not Found"));
            assertThat(types(context, started.id())).doesNotContain(HistoryEventType.WORKFLOW_SIGNALED);
        } finally {
            context.close();
        }
    }

    /** A query returns replayed state and does not append a history row. */
    @Test
    void queryReturnsReplayStateWithoutAppending() throws Exception {
        ConfigurableApplicationContext context = startContext(CLOCK);
        try {
            Started started = start(context, "signal");
            awaitIdle(context, started.id());
            int rows = context.getBean(WorkflowHistory.class).read(started.id()).size();
            int version = context.getBean(WorkflowInstanceRepository.class)
                    .findById(started.id()).orElseThrow().getVersion();
            mock(context).perform(post("/api/v1/workflows/" + started.id() + "/queries/phase")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.result").value("waiting"));
            assertThat(context.getBean(WorkflowHistory.class).read(started.id())).hasSize(rows);
            assertThat(context.getBean(WorkflowInstanceRepository.class)
                    .findById(started.id()).orElseThrow().getVersion()).isEqualTo(version);
        } finally {
            context.close();
        }
    }

    /** No consumer on the query topic returns 504 inside the configured bound. */
    @Test
    void queryWithNoWorkerTimesOut() throws Exception {
        ConfigurableApplicationContext context = startContext(CLOCK,
                "--workflow.query.timeout-ms=400",
                "--workflow.dispatch.query-topic-prefix=workflow.queries.absent.");
        try {
            Started started = start(context, "signal");
            awaitIdle(context, started.id());
            int rows = context.getBean(WorkflowHistory.class).read(started.id()).size();
            long startedAt = System.nanoTime();
            mock(context).perform(post("/api/v1/workflows/" + started.id() + "/queries/phase")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{}"))
                    .andExpect(status().isGatewayTimeout())
                    .andExpect(jsonPath("$.error").value("Gateway Timeout"));
            long elapsedMs = (System.nanoTime() - startedAt) / 1_000_000L;
            assertThat(elapsedMs).isGreaterThanOrEqualTo(300L).isLessThan(2_500L);
            assertThat(context.getBean(WorkflowHistory.class).read(started.id())).hasSize(rows);
        } finally {
            context.close();
        }
    }

    private static void assertRunningAtVersionOne(WorkflowInstanceEntity instance) {
        assertThat(instance.getStatus()).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(instance.getVersion()).isEqualTo(1);
        assertThat(instance.getSteps()).isEmpty();
    }

    private static Started start(ConfigurableApplicationContext context, String mode) {
        StartWorkflowService service = context.getBean(StartWorkflowService.class);
        var admission = service.start(new StartWorkflowCommand(
                TimerSignalWorkflow.TYPE, mode + "-" + UUID.randomUUID(), "{\"mode\":\"" + mode + "\"}"));
        Started started = awaitStarted(context, admission.snapshot().id(), "timer".equals(mode));
        return started;
    }

    private static Started awaitStarted(ConfigurableApplicationContext context, UUID id, boolean timer) {
        WorkflowInstanceRepository instances = context.getBean(WorkflowInstanceRepository.class);
        WorkflowHistory history = context.getBean(WorkflowHistory.class);
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            WorkflowInstanceEntity instance = instances.findById(id).orElseThrow();
            List<WorkflowEventEntity> events = history.read(id);
            boolean marker = events.stream().anyMatch(event -> event.getEventType()
                    == (timer ? HistoryEventType.TIMER_STARTED : HistoryEventType.WORKFLOW_TASK_COMPLETED));
            if (marker && instance.getWorkflowTaskScheduledEventId() == null) {
                return new Started(id, instance);
            }
            pause();
        }
        throw new AssertionError("workflow " + id + " did not reach the waiting point");
    }

    private static void awaitIdle(ConfigurableApplicationContext context, UUID id) {
        awaitStarted(context, id, false);
    }

    private static List<HistoryEventType> types(ConfigurableApplicationContext context, UUID id) {
        return context.getBean(WorkflowHistory.class).read(id).stream()
                .map(WorkflowEventEntity::getEventType)
                .toList();
    }

    private static MockMvc mock(ConfigurableApplicationContext context) {
        return webAppContextSetup((WebApplicationContext) context)
                .addFilters(context.getBean(ApiKeyAuthFilter.class))
                .defaultRequest(post("/").header("Authorization", TestCredentials.AUTHORIZATION))
                .build();
    }

    private static void pause() {
        try {
            Thread.sleep(25);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(ex);
        }
    }

    private static ConfigurableApplicationContext startContext(Clock clock, String... extra) {
        SpringApplicationBuilder builder = new SpringApplicationBuilder(
                WorkflowEngineApplication.class, TimerSignalTestConfig.class)
                .web(WebApplicationType.SERVLET);
        if (clock != null) {
            builder.initializers(applicationContext -> {
                GenericApplicationContext generic = (GenericApplicationContext) applicationContext;
                generic.registerBean("clock", Clock.class, () -> clock);
            });
        }
        List<String> args = new ArrayList<>(List.of(
                "--server.port=0",
                "--spring.datasource.url=" + postgres.getJdbcUrl(),
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword(),
                "--spring.datasource.driver-class-name=org.postgresql.Driver",
                "--spring.jpa.hibernate.ddl-auto=none",
                "--spring.flyway.enabled=true",
                "--workflow.recovery.interval-ms=600000",
                "--workflow.timeout.interval-ms=600000",
                "--workflow.timer.interval-ms=600000",
                "--workflow.workflow-task.timeout-ms=60000",
                "--workflow.workflow-task.retry-initial-backoff-ms=0",
                "--spring.kafka.consumer.group-id=phase17-" + UUID.randomUUID(),
                "--workflow.dispatch.workflow-task-results-group=phase17-wft-" + UUID.randomUUID(),
                "--workflow.dispatch.query-results-group=phase17-q-" + UUID.randomUUID(),
                KafkaWorkers.bootstrapArg(kafka)
        ));
        if (extra != null) {
            args.addAll(List.of(extra));
        }
        return builder.run(args.toArray(String[]::new));
    }

    /**
     * An admitted execution that has reached its first waiting point.
     *
     * @param id workflow id
     * @param instance projection at that point
     */
    private record Started(UUID id, WorkflowInstanceEntity instance) {
    }
}
