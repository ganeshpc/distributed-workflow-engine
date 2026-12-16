package com.workflowengine.web;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.persistence.WorkflowInstanceRepository;
import com.workflowengine.support.KafkaWorkers;
import com.workflowengine.support.TestCredentials;
import com.workflowengine.visibility.VisibilityTaskRepository;
import com.workflowengine.visibility.WorkflowVisibilityEntity;
import com.workflowengine.visibility.WorkflowVisibilityRepository;
import com.workflowengine.worker.activity.ActivityBlockHook;
import com.workflowengine.worker.activity.StubInvocationCounters;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * List and search over the visibility index, with {@code GET /{id}} still the projection.
 *
 * <p>Real workflows are polled until the indexer catches up. Pagination and
 * rejected filters use committed rows. Testcontainers Postgres and Kafka.
 * Every call sends {@link com.workflowengine.support.TestCredentials#AUTHORIZATION}.
 * The list is not anonymous. {@code @DirtiesContext} closes the engine context
 * at the end of the class, while Kafka is still up. A cached context would
 * otherwise close from the JVM shutdown hook after the broker is gone.
 */
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@Testcontainers
class VisibilityApiTest {

    private static final Duration WAIT = Duration.ofSeconds(60);

    @Container
    static KafkaContainer kafka = KafkaWorkers.newContainer();

    @Container
    @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16")
            .waitingFor(new WaitAllStrategy()
                    .withStrategy(Wait.forLogMessage(
                            ".*database system is ready to accept connections.*\\s", 2))
                    .withStrategy(Wait.forListeningPort())
                    .withStartupTimeout(Duration.ofSeconds(60)));

    private static ConfigurableApplicationContext worker;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("workflow.visibility.interval-ms", () -> "200");
    }

    @BeforeAll
    static void startWorker() {
        worker = KafkaWorkers.startWorker(kafka,
                "--workflow.worker.workflow-task-queues=order-workflows,timer-signal-workflows");
    }

    @AfterAll
    static void stopWorker() {
        if (worker != null) {
            worker.close();
        }
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private WorkflowInstanceRepository instances;

    @Autowired
    private WorkflowVisibilityRepository visibility;

    @Autowired
    private VisibilityTaskRepository tasks;

    @BeforeEach
    void resetStubs() {
        ActivityBlockHook.clear();
        StubInvocationCounters.reset();
    }

    @AfterEach
    void releaseStubs() {
        ActivityBlockHook.clear();
    }

    @Test
    void listFiltersByStatusAndTypeAndGetByIdStaysTheProjection() throws Exception {
        String completedKey = "vis-ok-" + UUID.randomUUID();
        String failedKey = "vis-fail-" + UUID.randomUUID();
        String compensatedKey = "vis-comp-" + UUID.randomUUID();
        UUID completed = admit(completedKey, "{\"customerId\":\"cust-visibility\",\"amountCents\":4999}");
        UUID failed = admit(failedKey, "{\"failAt\":\"CREATE_ORDER\"}");
        UUID compensated = admit(compensatedKey, "{\"failAt\":\"PROCESS_PAYMENT\"}");

        JsonNode completedGet = pollGet(completed, "COMPLETED");
        JsonNode failedGet = pollGet(failed, "FAILED");
        JsonNode compensatedGet = pollGet(compensated, "COMPENSATED");
        assertThat(completedGet.path("version").asInt()).isEqualTo(11);
        assertThat(failedGet.path("version").asInt()).isEqualTo(3);
        assertThat(compensatedGet.path("version").asInt()).isEqualTo(11);
        assertThat(completedGet.path("steps")).hasSize(5);
        assertThat(completedGet.path("input").path("customerId").asString()).isEqualTo("cust-visibility");
        assertThat(completedGet.path("idempotencyKey").asString()).isEqualTo(completedKey);

        JsonNode listed = pollList("?type=ORDER", body ->
                statuses(body).contains(completed.toString())
                        && statusOf(body, completed).equals("COMPLETED")
                        && statusOf(body, failed).equals("FAILED")
                        && statusOf(body, compensated).equals("COMPENSATED"));

        MvcResult completedPage = http(get("/api/v1/workflows")
                        .param("type", "ORDER")
                        .param("status", "COMPLETED"))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode completedList = read(completedPage);
        assertThat(ids(completedList)).contains(completed.toString());
        assertThat(ids(completedList)).doesNotContain(failed.toString(), compensated.toString());

        JsonNode failedList = read(http(get("/api/v1/workflows")
                        .param("type", "ORDER")
                        .param("status", "FAILED"))
                .andExpect(status().isOk())
                .andReturn());
        assertThat(ids(failedList)).contains(failed.toString());
        assertThat(ids(failedList)).doesNotContain(completed.toString(), compensated.toString());

        JsonNode compensatedList = read(http(get("/api/v1/workflows")
                        .param("status", "COMPENSATED")
                        .param("type", "ORDER"))
                .andExpect(status().isOk())
                .andReturn());
        assertThat(ids(compensatedList)).contains(compensated.toString());
        assertThat(ids(compensatedList)).doesNotContain(completed.toString(), failed.toString());

        JsonNode otherType = read(http(get("/api/v1/workflows").param("type", "NO_SUCH"))
                .andExpect(status().isOk())
                .andReturn());
        assertThat(otherType.path("workflows")).isEmpty();
        assertThat(otherType.path("nextPageToken").isNull()).isTrue();

        String listBody = listed.toString();
        assertThat(listBody).doesNotContain(completedKey, failedKey, compensatedKey, "cust-visibility");
        JsonNode hit = item(listed, completed);
        assertThat(hit.propertyNames()).containsExactlyInAnyOrder(
                "workflowId", "type", "status", "startTime", "closeTime", "taskQueue", "parentWorkflowId");
        assertThat(hit.path("taskQueue").asString()).isEqualTo("order-workflows");
        assertThat(hit.path("parentWorkflowId").isNull()).isTrue();
        assertThat(hit.path("closeTime").isNull()).isFalse();
        assertThat(hit.has("input")).isFalse();
        assertThat(hit.has("output")).isFalse();
        assertThat(hit.has("idempotencyKey")).isFalse();
        assertThat(hit.has("steps")).isFalse();

        JsonNode again = read(http(get("/api/v1/workflows/" + completed))
                .andExpect(status().isOk())
                .andReturn());
        assertThat(again.path("version").asInt()).isEqualTo(11);
        assertThat(again.path("status").asString()).isEqualTo("COMPLETED");
        assertThat(again.path("steps")).hasSize(5);
        assertThat(again.path("idempotencyKey").asString()).isEqualTo(completedKey);
        assertThat(instances.findById(failed).orElseThrow().getVersion()).isEqualTo(3);
        assertThat(instances.findById(compensated).orElseThrow().getVersion()).isEqualTo(11);

        WorkflowVisibilityEntity indexed = visibility.findById(completed).orElseThrow();
        assertThat(indexed.getLastEventId()).isEqualTo(instances.findById(completed).orElseThrow().getLastEventId());
        assertThat(tasks.findByWorkflowId(completed)).isEmpty();

        http(get("/api/v1/workflows")
                        .param("type", "ORDER")
                        .param("startTimeFrom", "2999-01-01T00:00:00Z"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.workflows").isEmpty());
        http(get("/api/v1/workflows")
                        .param("type", "ORDER")
                        .param("startTimeTo", "2000-01-01T00:00:00Z"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.workflows").isEmpty());
    }

    @Test
    void paginationReturnsEveryRowOnce() throws Exception {
        Instant base = Instant.parse("2030-01-01T00:00:00Z");
        List<UUID> expected = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            expected.add(savePageRow(base.plusSeconds(i)));
        }
        Instant tie = base.plusSeconds(10);
        expected.add(savePageRow(tie));
        expected.add(savePageRow(tie));

        List<String> seen = new ArrayList<>();
        String token = null;
        int pages = 0;
        do {
            var request = get("/api/v1/workflows").param("type", "PAGE").param("pageSize", "2");
            if (token != null) {
                request.param("nextPageToken", token);
            }
            JsonNode body = read(http(request).andExpect(status().isOk()).andReturn());
            assertThat(body.path("workflows").size()).isLessThanOrEqualTo(2);
            for (JsonNode item : body.path("workflows")) {
                seen.add(item.path("workflowId").asString());
            }
            token = body.path("nextPageToken").isNull() ? null : body.path("nextPageToken").asString();
            pages++;
        } while (token != null && pages < 10);

        assertThat(seen).doesNotHaveDuplicates();
        assertThat(seen).containsExactlyInAnyOrderElementsOf(expected.stream().map(UUID::toString).toList());

        Instant from = base.plusSeconds(1);
        Instant to = base.plusSeconds(4);
        JsonNode ranged = read(http(get("/api/v1/workflows")
                        .param("type", "PAGE")
                        .param("pageSize", "100")
                        .param("startTimeFrom", from.toString())
                        .param("startTimeTo", to.toString()))
                .andExpect(status().isOk())
                .andReturn());
        assertThat(ids(ranged)).containsExactlyInAnyOrder(
                expected.get(1).toString(), expected.get(2).toString(), expected.get(3).toString());
    }

    @Test
    void badFilterOrTokenIs400AndGetByIdIsUnchanged() throws Exception {
        http(get("/api/v1/workflows").param("status", "NOT_A_STATUS"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("Bad Request"));
        http(get("/api/v1/workflows").param("pageSize", "0"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("Bad Request"));
        http(get("/api/v1/workflows").param("pageSize", "101"))
                .andExpect(status().isBadRequest());
        http(get("/api/v1/workflows").param("pageSize", "nope"))
                .andExpect(status().isBadRequest());
        http(get("/api/v1/workflows").param("type", " "))
                .andExpect(status().isBadRequest());
        http(get("/api/v1/workflows").param("startTimeFrom", "yesterday"))
                .andExpect(status().isBadRequest());
        http(get("/api/v1/workflows")
                        .param("startTimeFrom", "2020-01-02T00:00:00Z")
                        .param("startTimeTo", "2020-01-01T00:00:00Z"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("Bad Request"));
        String secret = "secret-token-value";
        String body = http(get("/api/v1/workflows").param("nextPageToken", secret))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("Bad Request"))
                .andReturn()
                .getResponse()
                .getContentAsString();
        assertThat(body).doesNotContain(secret);
        String garbage = Base64.getUrlEncoder().withoutPadding().encodeToString("nope".getBytes());
        http(get("/api/v1/workflows").param("nextPageToken", garbage))
                .andExpect(status().isBadRequest());
        String outOfRange = Long.MAX_VALUE + ".0|" + UUID.randomUUID();
        String outOfRangeToken = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(outOfRange.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        http(get("/api/v1/workflows").param("nextPageToken", outOfRangeToken))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("Bad Request"));
        Instant outsidePostgres = OffsetDateTime.of(300_000, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC).toInstant();
        String outsideToken = Base64.getUrlEncoder().withoutPadding().encodeToString(
                (outsidePostgres.getEpochSecond() + "." + outsidePostgres.getNano() + "|" + UUID.randomUUID())
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8));
        http(get("/api/v1/workflows").param("nextPageToken", outsideToken))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("Bad Request"));
        http(get("/api/v1/workflows").param("startTimeFrom", outsidePostgres.toString()))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("Bad Request"));

        http(get("/api/v1/workflows/" + UUID.randomUUID()))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.error").value("Not Found"));

        String key = "vis-get-" + UUID.randomUUID();
        UUID id = admit(key, "{\"customerId\":\"cust-visibility\"}");
        http(get("/api/v1/workflows/" + id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.version").value(0))
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(jsonPath("$.idempotencyKey").value(key))
                .andExpect(jsonPath("$.steps.length()").value(5))
                .andExpect(jsonPath("$.input.customerId").value("cust-visibility"));
    }

    /**
     * Canceled and terminated executions show up in the list with a close time.
     */
    @Test
    void listShowsCanceledAndTerminatedWithCloseTime() throws Exception {
        ActivityBlockHook.install("RESERVE_INVENTORY");
        UUID canceled = admit("vis-cancel-" + UUID.randomUUID(), "{\"customerId\":\"c\",\"amountCents\":1}");
        assertThat(ActivityBlockHook.awaitBlocked("RESERVE_INVENTORY", WAIT)).isTrue();
        http(post("/api/v1/workflows/" + canceled + "/cancel")).andExpect(status().isAccepted());
        ActivityBlockHook.release("RESERVE_INVENTORY");
        pollGet(canceled, "CANCELED");
        JsonNode canceledPage = pollList("?type=ORDER&status=CANCELED", body ->
                statusOf(body, canceled).equals("CANCELED"));
        JsonNode canceledHit = item(canceledPage, canceled);
        assertThat(canceledHit.path("closeTime").isNull()).isFalse();
        assertThat(canceledHit.path("status").asString()).isEqualTo("CANCELED");

        ActivityBlockHook.install("RESERVE_INVENTORY");
        UUID terminated = admit("vis-term-" + UUID.randomUUID(), "{\"customerId\":\"c\",\"amountCents\":1}");
        assertThat(ActivityBlockHook.awaitBlocked("RESERVE_INVENTORY", WAIT)).isTrue();
        http(post("/api/v1/workflows/" + terminated + "/terminate")).andExpect(status().isAccepted());
        pollGet(terminated, "TERMINATED");
        JsonNode terminatedPage = pollList("?type=ORDER&status=TERMINATED", body ->
                statusOf(body, terminated).equals("TERMINATED"));
        JsonNode terminatedHit = item(terminatedPage, terminated);
        assertThat(terminatedHit.path("closeTime").isNull()).isFalse();
        assertThat(terminatedHit.path("status").asString()).isEqualTo("TERMINATED");
        ActivityBlockHook.release("RESERVE_INVENTORY");
    }

    /**
     * The index lists a continued run, a child (with its parent id), and a
     * signal-only workflow that never schedules an activity.
     */
    @Test
    void listFindsContinuedRunsChildrenAndSignalOnlyWorkflows() throws Exception {
        String continueKey = "vis-can-" + UUID.randomUUID();
        UUID continued = admitType(continueKey, "CONTINUE_RUN", "{\"n\":0}");
        pollGet(continued, "CONTINUED_AS_NEW");
        JsonNode continuedPage = pollList("?type=CONTINUE_RUN&status=CONTINUED_AS_NEW", body ->
                statusOf(body, continued).equals("CONTINUED_AS_NEW"));
        JsonNode continuedHit = item(continuedPage, continued);
        assertThat(continuedHit.path("closeTime").isNull()).isFalse();
        assertThat(continuedHit.path("parentWorkflowId").isNull()).isTrue();
        assertThat(continuedHit.path("taskQueue").asString()).isEqualTo("order-workflows");
        assertThat(continuedPage.toString()).doesNotContain(continueKey);

        String parentKey = "vis-parent-" + UUID.randomUUID();
        UUID parentId = admitType(parentKey, "PARENT_CHILD", "{\"echo\":1}");
        pollGet(parentId, "COMPLETED");
        UUID childId = instances.findByParentWorkflowId(parentId).getFirst().getId();
        JsonNode childPage = pollList("?type=CHILD_ECHO&status=COMPLETED", body ->
                statusOf(body, childId).equals("COMPLETED"));
        JsonNode childHit = item(childPage, childId);
        assertThat(childHit.path("parentWorkflowId").asString()).isEqualTo(parentId.toString());
        assertThat(childHit.path("taskQueue").asString()).isEqualTo("order-workflows");
        assertThat(childPage.toString()).doesNotContain(parentKey);

        String signalKey = "vis-signal-" + UUID.randomUUID();
        UUID signalId = admitType(signalKey, "TIMER_SIGNAL", "{\"mode\":\"signal\"}");
        JsonNode signalPage = pollList("?type=TIMER_SIGNAL&status=RUNNING", body ->
                statusOf(body, signalId).equals("RUNNING"));
        JsonNode signalHit = item(signalPage, signalId);
        assertThat(signalHit.path("closeTime").isNull()).isTrue();
        assertThat(signalHit.path("parentWorkflowId").isNull()).isTrue();
        assertThat(signalHit.path("taskQueue").asString()).isEqualTo("timer-signal-workflows");
        assertThat(signalPage.toString()).doesNotContain(signalKey);
        JsonNode signalGet = read(http(get("/api/v1/workflows/" + signalId))
                .andExpect(status().isOk())
                .andReturn());
        assertThat(signalGet.path("status").asString()).isEqualTo("RUNNING");
        assertThat(signalGet.path("version").asInt()).isEqualTo(1);
        assertThat(signalGet.path("steps")).isEmpty();
    }

    /**
     * Sends the test bearer token. The visibility list uses the same check as {@code GET /{id}}.
     *
     * @param request built request, without an Authorization header
     * @return the MVC result
     */
    private ResultActions http(MockHttpServletRequestBuilder request) throws Exception {
        return mockMvc.perform(request.header("Authorization", TestCredentials.AUTHORIZATION));
    }

    private UUID admit(String key, String inputJson) throws Exception {
        MvcResult created = http(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"type\":\"ORDER\",\"idempotencyKey\":\"" + key + "\",\"input\":" + inputJson + "}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.version").value(0))
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andReturn();
        return UUID.fromString(read(created).path("id").asString());
    }

    private UUID admitType(String key, String type, String inputJson) throws Exception {
        MvcResult created = http(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"type\":\"" + type + "\",\"idempotencyKey\":\"" + key
                                + "\",\"input\":" + inputJson + "}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.version").value(0))
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andReturn();
        return UUID.fromString(read(created).path("id").asString());
    }

    private JsonNode pollGet(UUID id, String terminal) throws Exception {
        long deadline = System.nanoTime() + WAIT.toNanos();
        JsonNode latest = null;
        while (System.nanoTime() < deadline) {
            latest = read(http(get("/api/v1/workflows/" + id)).andExpect(status().isOk()).andReturn());
            if (terminal.equals(latest.path("status").asString())) {
                return latest;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("workflow " + id + " last=" + latest);
    }

    private JsonNode pollList(String query, java.util.function.Predicate<JsonNode> ready) throws Exception {
        long deadline = System.nanoTime() + WAIT.toNanos();
        JsonNode latest = null;
        while (System.nanoTime() < deadline) {
            latest = read(http(get("/api/v1/workflows" + query)).andExpect(status().isOk()).andReturn());
            if (ready.test(latest)) {
                return latest;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("list did not match; last=" + latest);
    }

    private UUID savePageRow(Instant start) {
        WorkflowVisibilityEntity row = new WorkflowVisibilityEntity();
        UUID id = UUID.randomUUID();
        row.setWorkflowId(id);
        row.setWorkflowType("PAGE");
        row.setStatus(WorkflowStatus.RUNNING);
        row.setStartTime(start);
        row.setLastEventId(1);
        visibility.saveAndFlush(row);
        return id;
    }

    private JsonNode read(MvcResult result) throws Exception {
        return objectMapper.readTree(result.getResponse().getContentAsByteArray());
    }

    private static Set<String> ids(JsonNode body) {
        Set<String> ids = new HashSet<>();
        for (JsonNode item : body.path("workflows")) {
            ids.add(item.path("workflowId").asString());
        }
        return ids;
    }

    private static Set<String> statuses(JsonNode body) {
        return ids(body);
    }

    private static String statusOf(JsonNode body, UUID id) {
        JsonNode item = item(body, id);
        return item == null ? "" : item.path("status").asString();
    }

    private static JsonNode item(JsonNode body, UUID id) {
        for (JsonNode item : body.path("workflows")) {
            if (id.toString().equals(item.path("workflowId").asString())) {
                return item;
            }
        }
        return null;
    }
}
