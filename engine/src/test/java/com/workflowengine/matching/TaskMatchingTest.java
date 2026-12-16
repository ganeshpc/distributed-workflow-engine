package com.workflowengine.matching;

import com.workflowengine.WorkflowEngineApplication;
import com.workflowengine.api.StartWorkflowCommand;
import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;
import com.workflowengine.api.workflow.WorkflowTaskCompletion;
import com.workflowengine.application.StartWorkflowService;
import com.workflowengine.history.WorkflowHistory;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import com.workflowengine.persistence.WorkflowInstanceRepository;
import com.workflowengine.runtime.TimeoutPoller;
import com.workflowengine.support.AdjustableClock;
import com.workflowengine.support.KafkaWorkers;
import com.workflowengine.support.WorkflowAwait;
import com.workflowengine.worker.ActivityTaskDelivery;
import com.workflowengine.worker.workflow.WorkflowTaskBlockHook;
import com.workflowengine.worker.workflow.WorkflowTaskDelivery;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Phase 15 matching over Kafka: separate queues, opaque tokens, and sticky
 * delivery with a clock-driven fallback.
 *
 * <p>Postgres and Kafka are Testcontainers. The worker runs in this JVM so the
 * delivery hooks can see the topic each task arrived on. The engine clock does
 * not advance unless a test moves it. Timeouts of the sticky schedule are not
 * slept for.
 */
class TaskMatchingTest {

    private static final Instant START = Instant.parse("2026-06-01T00:00:00Z");
    private static final Duration TERMINAL = Duration.ofSeconds(20);
    private static final AdjustableClock CLOCK = new AdjustableClock(START);
    private static final String NORMAL_WORKFLOW_TOPIC = "workflow.tasks.order-workflows";
    private static final String STICKY_TOPIC = "workflow.tasks.sticky-worker-1";
    private static final String ACTIVITY_TOPIC = "activity.tasks.order-activities";

    private static PostgreSQLContainer postgres;
    private static KafkaContainer kafka;
    private static ConfigurableApplicationContext worker;
    private static ConfigurableApplicationContext engine;

    @BeforeAll
    static void startInfra() {
        kafka = KafkaWorkers.newContainer();
        kafka.start();
        postgres = new PostgreSQLContainer("postgres:16")
                .waitingFor(new WaitAllStrategy()
                        .withStrategy(Wait.forLogMessage(
                                ".*database system is ready to accept connections.*\\s", 2))
                        .withStrategy(Wait.forListeningPort())
                        .withStartupTimeout(Duration.ofSeconds(90)));
        postgres.start();
        worker = KafkaWorkers.startWorker(kafka);
        engine = startEngine();
    }

    @AfterAll
    static void stopInfra() {
        if (worker != null) {
            worker.close();
        }
        if (engine != null) {
            engine.close();
        }
        if (kafka != null) {
            kafka.close();
        }
        if (postgres != null) {
            postgres.close();
        }
    }

    @BeforeEach
    void resetHooks() {
        CLOCK.reset();
        WorkflowTaskBlockHook.clear();
        WorkflowTaskDelivery.record(true);
        ActivityTaskDelivery.record(true);
    }

    @AfterEach
    void releaseHooks() {
        WorkflowTaskBlockHook.clear();
        WorkflowTaskDelivery.clear();
        ActivityTaskDelivery.clear();
    }

    @Test
    void workflowAndActivityTasksUseDifferentQueues() {
        WorkflowInstanceEntity done = awaitStarted("queues");
        assertThat(done.getVersion()).isEqualTo(11);
        assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);

        assertThat(WorkflowTaskDelivery.seen()).isNotEmpty();
        assertThat(ActivityTaskDelivery.seen()).isNotEmpty();
        assertThat(WorkflowTaskDelivery.seen()).allSatisfy(delivery ->
                assertThat(delivery.topic()).startsWith("workflow.tasks."));
        assertThat(ActivityTaskDelivery.seen()).allSatisfy(delivery ->
                assertThat(delivery.topic()).isEqualTo(ACTIVITY_TOPIC));
        assertThat(WorkflowTaskDelivery.seen()).extracting(WorkflowTaskDelivery.Delivery::topic)
                .doesNotContain(ACTIVITY_TOPIC);
        assertThat(WorkflowTaskDelivery.seen()).anySatisfy(delivery ->
                assertThat(delivery.topic()).isEqualTo(NORMAL_WORKFLOW_TOPIC));
    }

    @Test
    void secondWorkflowTaskIsPartialOnTheStickyQueue() {
        WorkflowInstanceEntity done = awaitStarted("sticky");
        assertThat(done.getVersion()).isEqualTo(11);
        assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);

        List<WorkflowTaskDelivery.Delivery> partial = WorkflowTaskDelivery.seen().stream()
                .filter(delivery -> delivery.task().partialHistory())
                .toList();
        assertThat(partial).isNotEmpty();
        WorkflowTaskDelivery.Delivery sticky = partial.getFirst();
        assertThat(sticky.topic()).isEqualTo(STICKY_TOPIC);
        assertThat(sticky.task().taskQueue()).isEqualTo("sticky-worker-1");
        assertThat(sticky.task().history()).isNotEmpty();
        assertThat(sticky.task().history()).noneMatch(event ->
                event.eventType() == HistoryEventType.WORKFLOW_ADMITTED);
        assertThat(sticky.task().history().getFirst().eventId()).isGreaterThan(1);
    }

    @Test
    void forgedTokenWhileTheTaskIsOutstandingAppendsNothing() throws Exception {
        WorkflowTaskBlockHook.install();
        UUID id = start("forged").snapshot().id();
        assertThat(WorkflowTaskBlockHook.awaitBlocked(Duration.ofSeconds(15))).isTrue();
        WorkflowHistory history = engine.getBean(WorkflowHistory.class);
        int events = history.read(id).size();
        WorkflowTask task = WorkflowTaskDelivery.seen().getFirst().task();

        try (KafkaProducer<String, WorkflowTaskCompletion> producer = completionProducer()) {
            producer.send(new ProducerRecord<>("workflow.task.results", id.toString(),
                    new WorkflowTaskCompletion(id, task.scheduledEventId(), task.attempt(),
                            List.of(WorkflowCommand.scheduleActivity("CREATE_ORDER", 300_000L)),
                            null, UUID.randomUUID().toString(), null, false))).get();
        }
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline) {
            assertThat(history.read(id)).hasSize(events);
            Thread.sleep(50);
        }

        WorkflowTaskBlockHook.release();
        WorkflowInstanceEntity done = WorkflowAwait.awaitTerminal(instances(), id, TERMINAL);
        assertThat(done.getVersion()).isEqualTo(11);
        assertThat(history.read(id).size()).isGreaterThan(events);
    }

    @Test
    void stickyTimeoutFallsBackToFullHistoryOnTheNormalQueue() throws Exception {
        worker.close();
        worker = KafkaWorkers.startWorker(kafka,
                "--workflow.worker.sticky-queue=sticky-gone",
                "--workflow.worker.consume-sticky=false");
        WorkflowTaskDelivery.record(true);
        ActivityTaskDelivery.record(true);
        List<String> stickyPayloads = new ArrayList<>();
        List<WorkflowTaskDelivery.Delivery> delivered;
        try (KafkaConsumer<String, String> sticky = stickyConsumer()) {
            sticky.subscribe(List.of("workflow.tasks.sticky-gone"));
            UUID id = start("fallback").snapshot().id();
            WorkflowInstanceEntity done = driveUntilTerminal(id, sticky, stickyPayloads);
            assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
            assertThat(done.getVersion()).isEqualTo(11);
            delivered = List.copyOf(WorkflowTaskDelivery.seen());
        } finally {
            worker.close();
            worker = KafkaWorkers.startWorker(kafka);
            WorkflowTaskDelivery.record(true);
            ActivityTaskDelivery.record(true);
        }

        assertThat(stickyPayloads).isNotEmpty();
        assertThat(stickyPayloads).anySatisfy(payload -> {
            assertThat(payload).contains("\"partialHistory\":true");
            assertThat(payload).doesNotContain("WORKFLOW_ADMITTED");
        });
        assertThat(delivered).anySatisfy(delivery -> {
            assertThat(delivery.topic()).isEqualTo(NORMAL_WORKFLOW_TOPIC);
            assertThat(delivery.task().partialHistory()).isFalse();
            assertThat(delivery.task().scheduledEventId()).isGreaterThan(2);
            assertThat(delivery.task().history()).anyMatch(event ->
                    event.eventType() == HistoryEventType.WORKFLOW_ADMITTED);
        });
    }

    @Test
    void failAtCreateOrderEndsFailedAtVersion3() {
        WorkflowInstanceEntity done = awaitStarted("create-order", "{\"failAt\":\"CREATE_ORDER\"}");
        assertThat(done.getStatus()).isEqualTo(WorkflowStatus.FAILED);
        assertThat(done.getVersion()).isEqualTo(3);
    }

    @Test
    void failAtProcessPaymentEndsCompensatedAtVersion11() {
        WorkflowInstanceEntity done = awaitStarted("payment", "{\"failAt\":\"PROCESS_PAYMENT\"}");
        assertThat(done.getStatus()).isEqualTo(WorkflowStatus.COMPENSATED);
        assertThat(done.getVersion()).isEqualTo(11);
    }

    private WorkflowInstanceEntity driveUntilTerminal(
            UUID id, KafkaConsumer<String, String> sticky, List<String> stickyPayloads
    ) throws InterruptedException {
        TimeoutPoller poller = engine.getBean(TimeoutPoller.class);
        TaskAttemptRepository attempts = engine.getBean(TaskAttemptRepository.class);
        long deadline = System.nanoTime() + Duration.ofSeconds(40).toNanos();
        WorkflowInstanceEntity latest = null;
        while (System.nanoTime() < deadline) {
            pollSticky(sticky, stickyPayloads);
            latest = instances().findById(id).orElseThrow();
            if (latest.getStatus() == WorkflowStatus.COMPLETED
                    || latest.getStatus() == WorkflowStatus.FAILED
                    || latest.getStatus() == WorkflowStatus.COMPENSATED) {
                return latest;
            }
            attempts.findByWorkflowInstanceIdAndKind(id, TaskKind.WORKFLOW).stream()
                    .filter(row -> row.getRouting() == TaskRouting.STICKY)
                    .map(TaskAttemptEntity::getScheduleToStartDeadlineAt)
                    .filter(at -> at != null)
                    .findFirst()
                    .ifPresent(at -> {
                        if (!CLOCK.instant().isAfter(at)) {
                            CLOCK.advance(Duration.between(CLOCK.instant(), at).plusMillis(1));
                        }
                        poller.scan();
                    });
            Thread.sleep(50);
        }
        throw new AssertionError("workflow " + id + " did not finish; last="
                + (latest == null ? "null" : latest.getStatus() + " v" + latest.getVersion()));
    }

    private static void pollSticky(KafkaConsumer<String, String> sticky, List<String> payloads) {
        ConsumerRecords<String, String> records = sticky.poll(Duration.ofMillis(50));
        for (ConsumerRecord<String, String> record : records) {
            payloads.add(record.value());
        }
    }

    private WorkflowInstanceEntity awaitStarted(String key) {
        return awaitStarted(key, "{\"customerId\":\"cust-9\"}");
    }

    private WorkflowInstanceEntity awaitStarted(String key, String input) {
        var admission = start(key, input);
        return WorkflowAwait.awaitTerminal(instances(), admission.snapshot().id(), TERMINAL);
    }

    private com.workflowengine.application.AdmissionResult start(String key) {
        return start(key, "{\"customerId\":\"cust-9\"}");
    }

    private com.workflowengine.application.AdmissionResult start(String key, String input) {
        return engine.getBean(StartWorkflowService.class).start(new StartWorkflowCommand(
                "ORDER", key + "-" + UUID.randomUUID(), input));
    }

    private static WorkflowInstanceRepository instances() {
        return engine.getBean(WorkflowInstanceRepository.class);
    }

    private static ConfigurableApplicationContext startEngine() {
        SpringApplicationBuilder builder = new SpringApplicationBuilder(WorkflowEngineApplication.class)
                .web(WebApplicationType.NONE);
        builder.initializers(applicationContext -> {
            GenericApplicationContext generic = (GenericApplicationContext) applicationContext;
            generic.registerBean("clock", Clock.class, () -> CLOCK);
        });
        return builder.run(
                "--spring.datasource.url=" + postgres.getJdbcUrl(),
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword(),
                "--spring.datasource.driver-class-name=org.postgresql.Driver",
                "--spring.jpa.hibernate.ddl-auto=none",
                "--spring.flyway.enabled=true",
                "--workflow.recovery.interval-ms=600000",
                "--workflow.timeout.interval-ms=600000",
                "--workflow.workflow-task.timeout-ms=120000",
                "--workflow.matching.sticky-schedule-to-start-ms=5000",
                "--workflow.workflow-task.retry-initial-backoff-ms=0",
                "--spring.kafka.consumer.group-id=matching-test-activity-results",
                "--workflow.dispatch.workflow-task-results-group=matching-test-workflow-results",
                KafkaWorkers.bootstrapArg(kafka)
        );
    }

    private static KafkaProducer<String, WorkflowTaskCompletion> completionProducer() {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        return new KafkaProducer<>(properties);
    }

    private static KafkaConsumer<String, String> stickyConsumer() {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "sticky-watch-" + UUID.randomUUID());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return new KafkaConsumer<>(properties);
    }
}
