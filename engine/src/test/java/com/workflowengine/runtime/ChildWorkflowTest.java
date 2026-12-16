package com.workflowengine.runtime;

import com.workflowengine.WorkflowEngineApplication;
import com.workflowengine.api.StartWorkflowCommand;
import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.application.StartWorkflowService;
import com.workflowengine.definition.ProbeWorkflowConfiguration;
import com.workflowengine.history.WorkflowEventEntity;
import com.workflowengine.history.WorkflowHistory;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import com.workflowengine.persistence.WorkflowInstanceRepository;
import com.workflowengine.timer.WorkflowTimerRepository;
import com.workflowengine.support.KafkaWorkers;
import com.workflowengine.support.TestCredentials;
import com.workflowengine.support.WorkflowAwait;
import com.workflowengine.worker.workflow.WorkflowTaskBlockHook;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Child workflows and continue-as-new, through a real worker and Postgres.
 *
 * <p>The probe types exist only on the {@code test} profile. ORDER is not used,
 * so its terminal versions stay untouched. Timeouts are widened so a busy
 * machine does not record a workflow-task retry into a history this test
 * asserts is short. HTTP calls send {@link com.workflowengine.support.TestCredentials},
 * the same bearer token the Phase 22 filter requires on these routes.
 */
class ChildWorkflowTest {

    private static final Duration WAIT = Duration.ofSeconds(60);
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private static PostgreSQLContainer postgres;
    private static KafkaContainer kafka;
    private static ConfigurableApplicationContext worker;

    private ConfigurableApplicationContext engine;
    private String baseUrl;

    @BeforeAll
    static void startInfra() {
        kafka = KafkaWorkers.newContainer();
        kafka.start();
        worker = KafkaWorkers.startWorker(kafka);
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
    void resetHook() {
        WorkflowTaskBlockHook.clear();
    }

    @AfterEach
    void stopEngine() {
        WorkflowTaskBlockHook.clear();
        if (engine != null) {
            engine.close();
        }
    }

    /** Parent starts one child, the child echoes, and both histories name each other. */
    @Test
    void parentReceivesTheChildResultAndTheHistoriesLink() throws Exception {
        startEngine();
        UUID parentId = post(ProbeWorkflowConfiguration.PARENT, "{\"echo\":1}");
        JsonNode parent = poll(parentId);
        assertThat(parent.path("status").asString()).isEqualTo("COMPLETED");
        assertThat(parent.path("output").path("echo").asInt()).isEqualTo(1);
        assertThat(parent.path("parentWorkflowId").isNull()).isTrue();
        assertThat(parent.path("lineageId").asString()).isEqualTo(parentId.toString());
        assertThat(parent.path("continuedFromWorkflowId").isNull()).isTrue();
        assertThat(parent.path("continuedWorkflowId").isNull()).isTrue();

        WorkflowInstanceRepository instances = engine.getBean(WorkflowInstanceRepository.class);
        WorkflowHistory history = engine.getBean(WorkflowHistory.class);
        List<WorkflowInstanceEntity> children = instances.findByParentWorkflowId(parentId);
        assertThat(children).hasSize(1);
        WorkflowInstanceEntity child = children.getFirst();
        assertThat(child.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(child.getLineageId()).isEqualTo(child.getId());

        JsonNode childBody = get(child.getId());
        assertThat(childBody.path("parentWorkflowId").asString()).isEqualTo(parentId.toString());
        assertThat(childBody.path("status").asString()).isEqualTo("COMPLETED");

        assertThat(history.read(parentId))
                .filteredOn(event -> event.getEventType() == HistoryEventType.CHILD_WORKFLOW_STARTED)
                .singleElement()
                .extracting(WorkflowEventEntity::getRelatedWorkflowId)
                .isEqualTo(child.getId());
        assertThat(history.read(child.getId()).getFirst().getParentWorkflowId()).isEqualTo(parentId);
    }

    /** A failing child is caught by the parent, which still completes. */
    @Test
    void childFailureIsCaughtByTheParent() throws Exception {
        startEngine();
        UUID parentId = post(ProbeWorkflowConfiguration.PARENT, "{\"fail\":true}");
        JsonNode parent = poll(parentId);
        assertThat(parent.path("status").asString()).isEqualTo("COMPLETED");
        assertThat(parent.path("output").path("caught").asString()).isEqualTo("child-failed");

        WorkflowInstanceRepository instances = engine.getBean(WorkflowInstanceRepository.class);
        WorkflowHistory history = engine.getBean(WorkflowHistory.class);
        WorkflowInstanceEntity child = instances.findByParentWorkflowId(parentId).getFirst();
        assertThat(child.getStatus()).isEqualTo(WorkflowStatus.FAILED);
        assertThat(child.getError()).isEqualTo("child-failed");
        assertThat(history.read(parentId))
                .filteredOn(event -> event.getEventType() == HistoryEventType.CHILD_WORKFLOW_FAILED)
                .singleElement()
                .extracting(WorkflowEventEntity::getRelatedWorkflowId, WorkflowEventEntity::getError)
                .containsExactly(child.getId(), "child-failed");
    }

    /** A restart after the child exists and before it finishes leaves exactly one child. */
    @Test
    void restartAfterChildStartDoesNotDuplicateTheChild() throws Exception {
        WorkflowTaskBlockHook.install(ProbeWorkflowConfiguration.CHILD);
        startEngine();
        StartWorkflowService start = engine.getBean(StartWorkflowService.class);
        WorkflowInstanceRepository instances = engine.getBean(WorkflowInstanceRepository.class);
        UUID parentId = start.start(new StartWorkflowCommand(
                ProbeWorkflowConfiguration.PARENT, "crash-" + UUID.randomUUID(), "{\"echo\":1}")).snapshot().id();
        assertThat(WorkflowTaskBlockHook.awaitBlocked(WAIT)).isTrue();
        assertThat(instances.findByParentWorkflowId(parentId)).hasSize(1);
        assertThat(instances.findByParentWorkflowId(parentId).getFirst().getStatus())
                .isNotIn(WorkflowStatus.COMPLETED, WorkflowStatus.FAILED, WorkflowStatus.COMPENSATED);

        engine.close();
        engine = null;
        startEngine();
        instances = engine.getBean(WorkflowInstanceRepository.class);
        assertThat(instances.findByParentWorkflowId(parentId)).hasSize(1);

        WorkflowTaskBlockHook.release();
        WorkflowInstanceEntity parent = WorkflowAwait.awaitTerminal(instances, parentId, WAIT);
        List<WorkflowInstanceEntity> children = instances.findByParentWorkflowId(parentId);
        assertThat(children).hasSize(1);
        assertThat(children.getFirst().getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(parent.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(parent.getOutputJson()).contains("echo");
    }

    /** Five continue-as-new steps produce six short runs and the passed state. */
    @Test
    void continueAsNewKeepsEachRunShort() throws Exception {
        startEngine();
        UUID firstId = post(ProbeWorkflowConfiguration.CONTINUE, "{\"n\":0}");
        WorkflowInstanceRepository instances = engine.getBean(WorkflowInstanceRepository.class);
        WorkflowHistory history = engine.getBean(WorkflowHistory.class);
        List<WorkflowInstanceEntity> chain = awaitChain(instances, firstId);

        assertThat(chain).hasSize(6);
        assertThat(instances.findByLineageIdOrderByCreatedAtAsc(firstId)).hasSize(6);
        for (int i = 0; i < chain.size(); i++) {
            WorkflowInstanceEntity run = chain.get(i);
            assertThat(history.read(run.getId())).hasSize(4);
            assertThat(JSON.readTree(run.getInputJson()).path("n").asInt()).isEqualTo(i);
            if (i < chain.size() - 1) {
                assertThat(run.getStatus()).isEqualTo(WorkflowStatus.CONTINUED_AS_NEW);
                assertThat(run.getContinuedWorkflowId()).isEqualTo(chain.get(i + 1).getId());
                assertThat(chain.get(i + 1).getContinuedFromWorkflowId()).isEqualTo(run.getId());
                assertThat(chain.get(i + 1).getLineageId()).isEqualTo(firstId);
            }
        }
        WorkflowInstanceEntity last = chain.getLast();
        assertThat(last.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(JSON.readTree(last.getOutputJson()).path("n").asInt()).isEqualTo(5);

        JsonNode first = get(firstId);
        assertThat(first.path("status").asString()).isEqualTo("CONTINUED_AS_NEW");
        assertThat(first.path("continuedWorkflowId").asString()).isEqualTo(chain.get(1).getId().toString());
        assertThat(first.path("output").isNull()).isTrue();
        JsonNode done = get(last.getId());
        assertThat(done.path("status").asString()).isEqualTo("COMPLETED");
        assertThat(done.path("continuedFromWorkflowId").asString()).isEqualTo(chain.get(4).getId().toString());
        assertThat(done.path("output").path("n").asInt()).isEqualTo(5);
    }

    /**
     * A signal that causes continue-as-new stays on the closed run. The new run
     * starts fresh, and a later signal to the closed run is 409.
     */
    @Test
    void signalStaysOnTheContinuedRun() throws Exception {
        startEngine();
        UUID firstId = post(ProbeWorkflowConfiguration.SIGNAL_CONTINUE, "{}");
        assertThat(postSignal(firstId, "go", "{}")).isEqualTo(202);
        JsonNode closed = poll(firstId);
        assertThat(closed.path("status").asString()).isEqualTo("CONTINUED_AS_NEW");
        UUID nextId = UUID.fromString(closed.path("continuedWorkflowId").asString());
        JsonNode fresh = poll(nextId);
        assertThat(fresh.path("status").asString()).isEqualTo("COMPLETED");
        assertThat(fresh.path("output").asString()).isEqualTo("fresh");

        WorkflowHistory history = engine.getBean(WorkflowHistory.class);
        assertThat(history.read(firstId)).anyMatch(event -> event.getEventType() == HistoryEventType.WORKFLOW_SIGNALED);
        assertThat(history.read(nextId)).noneMatch(event -> event.getEventType() == HistoryEventType.WORKFLOW_SIGNALED);
        assertThat(history.read(nextId)).noneMatch(event -> event.getEventType() == HistoryEventType.TIMER_STARTED);
        assertThat(postSignal(firstId, "go", "{}")).isEqualTo(409);
    }

    /**
     * A timer command in the same completion as continue-as-new is dropped.
     * The new run has no timer and no signal. Signaling the closed run is 409.
     */
    @Test
    void pendingTimerIsDroppedOnContinueAsNew() throws Exception {
        startEngine();
        UUID firstId = post(ProbeWorkflowConfiguration.TIMER_CONTINUE, "{}");
        JsonNode closed = poll(firstId);
        assertThat(closed.path("status").asString()).isEqualTo("CONTINUED_AS_NEW");
        UUID nextId = UUID.fromString(closed.path("continuedWorkflowId").asString());
        JsonNode fresh = poll(nextId);
        assertThat(fresh.path("status").asString()).isEqualTo("COMPLETED");

        WorkflowHistory history = engine.getBean(WorkflowHistory.class);
        assertThat(history.read(firstId)).anyMatch(event -> event.getEventType() == HistoryEventType.TIMER_STARTED);
        assertThat(history.read(firstId)).noneMatch(event -> event.getEventType() == HistoryEventType.TIMER_FIRED);
        assertThat(history.read(nextId)).noneMatch(event -> event.getEventType() == HistoryEventType.TIMER_STARTED
                || event.getEventType() == HistoryEventType.WORKFLOW_SIGNALED);
        assertThat(engine.getBean(WorkflowTimerRepository.class).findByWorkflowInstanceId(firstId)).isEmpty();
        assertThat(engine.getBean(WorkflowTimerRepository.class).findByWorkflowInstanceId(nextId)).isEmpty();
        assertThat(postSignal(firstId, "go", "{}")).isEqualTo(409);
    }

    /** A query of a parent parked on a running child appends nothing. */
    @Test
    void queryOfParentWithRunningChildAppendsNothing() throws Exception {
        startEngine();
        WorkflowTaskBlockHook.install(ProbeWorkflowConfiguration.CHILD);
        UUID parentId = post(ProbeWorkflowConfiguration.PARENT, "{\"echo\":1}");
        assertThat(WorkflowTaskBlockHook.awaitBlocked(WAIT)).isTrue();
        WorkflowHistory history = engine.getBean(WorkflowHistory.class);
        int before = history.read(parentId).size();
        assertThat(history.read(parentId)).anyMatch(event -> event.getEventType() == HistoryEventType.CHILD_WORKFLOW_STARTED);
        HttpResponse<String> query = postQuery(parentId, "phase");
        assertThat(query.statusCode()).isEqualTo(200);
        assertThat(JSON.readTree(query.body()).path("result").asString()).isEqualTo("parent");
        assertThat(history.read(parentId)).hasSize(before);
        WorkflowTaskBlockHook.clear();
        assertThat(poll(parentId).path("status").asString()).isEqualTo("COMPLETED");
    }

    /**
     * Cancel of a parent parked on a running child closes the parent and leaves
     * the child running. The child history has no cancel event. After the child
     * finishes, the closed parent does not gain the child's result.
     */
    @Test
    void cancelParentAbandonsTheRunningChild() throws Exception {
        startEngine();
        UUID parentId = post(ProbeWorkflowConfiguration.PARENT, "{\"hold\":true,\"echo\":1}");
        WorkflowInstanceRepository instances = engine.getBean(WorkflowInstanceRepository.class);
        WorkflowInstanceEntity child = awaitChildRunning(instances, parentId);
        assertThat(postAction(parentId, "cancel")).isEqualTo(202);
        WorkflowInstanceEntity parent = WorkflowAwait.awaitTerminal(instances, parentId, WAIT);
        assertThat(parent.getStatus()).isEqualTo(WorkflowStatus.CANCELED);
        WorkflowHistory history = engine.getBean(WorkflowHistory.class);
        assertThat(history.read(child.getId())).noneMatch(event ->
                event.getEventType() == HistoryEventType.WORKFLOW_CANCEL_REQUESTED
                        || event.getEventType() == HistoryEventType.WORKFLOW_TERMINATED);
        assertThat(instances.findById(child.getId()).orElseThrow().getStatus()).isEqualTo(WorkflowStatus.RUNNING);
        int parentRows = history.read(parentId).size();

        assertThat(postSignal(child.getId(), "go", "{}")).isEqualTo(202);
        WorkflowInstanceEntity finished = WorkflowAwait.awaitTerminal(instances, child.getId(), WAIT);
        assertThat(finished.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(history.read(parentId)).hasSize(parentRows);
        assertThat(history.read(parentId)).noneMatch(event ->
                event.getEventType() == HistoryEventType.CHILD_WORKFLOW_COMPLETED);
    }

    /**
     * Terminate closes the parent at once, deletes nothing on the child, and
     * the child still completes when it is released.
     */
    @Test
    void terminateParentAbandonsTheRunningChild() throws Exception {
        startEngine();
        UUID parentId = post(ProbeWorkflowConfiguration.PARENT, "{\"hold\":true,\"echo\":1}");
        WorkflowInstanceRepository instances = engine.getBean(WorkflowInstanceRepository.class);
        WorkflowInstanceEntity child = awaitChildRunning(instances, parentId);
        assertThat(postAction(parentId, "terminate")).isEqualTo(202);
        WorkflowInstanceEntity parent = instances.findById(parentId).orElseThrow();
        assertThat(parent.getStatus()).isEqualTo(WorkflowStatus.TERMINATED);
        WorkflowHistory history = engine.getBean(WorkflowHistory.class);
        assertThat(history.read(parentId).getLast().getEventType()).isEqualTo(HistoryEventType.WORKFLOW_TERMINATED);
        assertThat(history.read(child.getId())).noneMatch(event ->
                event.getEventType() == HistoryEventType.WORKFLOW_CANCEL_REQUESTED
                        || event.getEventType() == HistoryEventType.WORKFLOW_TERMINATED);
        int parentRows = history.read(parentId).size();

        assertThat(postSignal(child.getId(), "go", "{}")).isEqualTo(202);
        assertThat(WorkflowAwait.awaitTerminal(instances, child.getId(), WAIT).getStatus())
                .isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(history.read(parentId)).hasSize(parentRows);
    }

    /**
     * A run that already continued as new is closed. Cancel and terminate of
     * that id are 409. The current run is addressed by its own id.
     */
    @Test
    void continuedRunRejectsCancelAndTheCurrentRunIsAddressedByItsOwnId() throws Exception {
        startEngine();
        UUID firstId = post(ProbeWorkflowConfiguration.HOLD_CONTINUE, "{\"n\":0}");
        JsonNode closed = poll(firstId);
        assertThat(closed.path("status").asString()).isEqualTo("CONTINUED_AS_NEW");
        UUID currentId = UUID.fromString(closed.path("continuedWorkflowId").asString());
        JsonNode current = awaitStatus(currentId, "RUNNING");
        assertThat(current.path("status").asString()).isEqualTo("RUNNING");
        assertThat(postAction(firstId, "cancel")).isEqualTo(409);
        assertThat(postAction(firstId, "terminate")).isEqualTo(409);
        WorkflowHistory history = engine.getBean(WorkflowHistory.class);
        int closedRows = history.read(firstId).size();

        assertThat(postAction(currentId, "cancel")).isEqualTo(202);
        JsonNode canceled = poll(currentId);
        assertThat(canceled.path("status").asString()).isEqualTo("CANCELED");
        assertThat(get(firstId).path("status").asString()).isEqualTo("CONTINUED_AS_NEW");
        assertThat(history.read(firstId)).hasSize(closedRows);
        assertThat(history.read(currentId)).anyMatch(event ->
                event.getEventType() == HistoryEventType.WORKFLOW_CANCELED);
    }

    private WorkflowInstanceEntity awaitChildRunning(WorkflowInstanceRepository instances, UUID parentId) {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            List<WorkflowInstanceEntity> children = instances.findByParentWorkflowId(parentId);
            if (children.size() == 1 && children.getFirst().getStatus() == WorkflowStatus.RUNNING) {
                return children.getFirst();
            }
            sleep();
        }
        throw new AssertionError("child of " + parentId + " did not start");
    }

    private JsonNode awaitStatus(UUID id, String status) throws Exception {
        long deadline = System.nanoTime() + WAIT.toNanos();
        JsonNode latest = null;
        while (System.nanoTime() < deadline) {
            latest = get(id);
            if (status.equals(latest.path("status").asString())) {
                return latest;
            }
            sleep();
        }
        throw new AssertionError("workflow " + id + " did not reach " + status + "; last=" + latest);
    }

    private int postAction(UUID id, String action) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + "/api/v1/workflows/" + id + "/" + action))
                .header("Authorization", TestCredentials.AUTHORIZATION)
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        return HTTP.send(request, HttpResponse.BodyHandlers.ofString()).statusCode();
    }

    private List<WorkflowInstanceEntity> awaitChain(WorkflowInstanceRepository instances, UUID firstId) {
        long deadline = System.nanoTime() + WAIT.toNanos();
        List<WorkflowInstanceEntity> latest = List.of();
        while (System.nanoTime() < deadline) {
            latest = chain(instances, firstId);
            if (latest.size() == 6 && latest.getLast().getStatus() == WorkflowStatus.COMPLETED) {
                return latest;
            }
            sleep();
        }
        throw new AssertionError("continue-as-new chain did not finish; runs=" + latest.size()
                + " last=" + (latest.isEmpty() ? "none" : latest.getLast().getStatus()));
    }

    private static List<WorkflowInstanceEntity> chain(WorkflowInstanceRepository instances, UUID firstId) {
        List<WorkflowInstanceEntity> runs = new ArrayList<>();
        UUID cursor = firstId;
        while (cursor != null && runs.size() < 8) {
            WorkflowInstanceEntity run = instances.findById(cursor).orElseThrow();
            runs.add(run);
            cursor = run.getContinuedWorkflowId();
        }
        return runs;
    }

    private void startEngine() {
        engine = new SpringApplicationBuilder(WorkflowEngineApplication.class).run(
                "--spring.datasource.url=" + postgres.getJdbcUrl(),
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword(),
                "--spring.datasource.driver-class-name=org.postgresql.Driver",
                "--spring.jpa.hibernate.ddl-auto=none",
                "--spring.flyway.enabled=true",
                "--spring.profiles.active=test",
                "--server.port=0",
                "--workflow.recovery.interval-ms=200",
                "--workflow.timeout.interval-ms=600000",
                "--workflow.workflow-task.timeout-ms=120000",
                "--workflow.query.timeout-ms=15000",
                KafkaWorkers.bootstrapArg(kafka));
        baseUrl = "http://127.0.0.1:" + engine.getEnvironment().getProperty("local.server.port");
    }

    private UUID post(String type, String input) throws Exception {
        String body = "{\"type\":\"" + type + "\",\"idempotencyKey\":\"" + UUID.randomUUID()
                + "\",\"input\":" + input + "}";
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + "/api/v1/workflows"))
                .header("Content-Type", "application/json")
                .header("Authorization", TestCredentials.AUTHORIZATION)
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(201);
        return UUID.fromString(JSON.readTree(response.body()).path("id").asString());
    }

    private JsonNode poll(UUID id) throws Exception {
        long deadline = System.nanoTime() + WAIT.toNanos();
        JsonNode latest = null;
        while (System.nanoTime() < deadline) {
            latest = get(id);
            String status = latest.path("status").asString();
            if ("COMPLETED".equals(status) || "FAILED".equals(status) || "COMPENSATED".equals(status)
                    || "CONTINUED_AS_NEW".equals(status) || "CANCELED".equals(status)
                    || "TERMINATED".equals(status)) {
                return latest;
            }
            sleep();
        }
        throw new AssertionError("workflow " + id + " did not finish; last=" + latest);
    }

    private int postSignal(UUID id, String name, String body) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + "/api/v1/workflows/" + id + "/signals/" + name))
                .header("Content-Type", "application/json")
                .header("Authorization", TestCredentials.AUTHORIZATION)
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return HTTP.send(request, HttpResponse.BodyHandlers.ofString()).statusCode();
    }

    private HttpResponse<String> postQuery(UUID id, String name) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + "/api/v1/workflows/" + id + "/queries/" + name))
                .header("Content-Type", "application/json")
                .header("Authorization", TestCredentials.AUTHORIZATION)
                .POST(HttpRequest.BodyPublishers.ofString("{}"))
                .build();
        return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private JsonNode get(UUID id) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + "/api/v1/workflows/" + id))
                .header("Authorization", TestCredentials.AUTHORIZATION)
                .GET()
                .build();
        HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        return JSON.readTree(response.body());
    }

    private static void sleep() {
        try {
            Thread.sleep(25);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(ex);
        }
    }
}
