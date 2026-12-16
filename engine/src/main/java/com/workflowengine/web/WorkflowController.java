package com.workflowengine.web;

import com.workflowengine.api.StartWorkflowCommand;
import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.application.AdmissionResult;
import com.workflowengine.application.CancelWorkflowService;
import com.workflowengine.application.GetWorkflowService;
import com.workflowengine.application.InvalidStartWorkflowException;
import com.workflowengine.application.QueryWorkflowService;
import com.workflowengine.application.SignalWorkflowService;
import com.workflowengine.application.StartWorkflowService;
import com.workflowengine.application.TerminateWorkflowService;
import com.workflowengine.visibility.VisibilityQuery;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.headers.Header;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.time.Instant;
import java.util.UUID;

/**
 * REST adapter for admit-then-run. Maps HTTP JSON to
 * {@link StartWorkflowCommand} and snapshots back to Jackson 3 JSON.
 *
 * <p>POST returns the admit snapshot ({@code PENDING}, {@code version = 0}) with
 * {@code 201} and {@code Location}, or {@code 200} for an idempotent retry.
 * The request thread does not publish tasks or wait for a worker. GET by id
 * is how clients wait for {@code COMPLETED}, {@code FAILED}, {@code COMPENSATED},
 * {@code CONTINUED_AS_NEW}, {@code CANCELED}, or {@code TERMINATED}. GET returns
 * the run whose id was requested and does not follow {@code continuedWorkflowId}.
 * {@code GET /api/v1/workflows} reads the visibility index and can lag that point read.
 * Cancel and terminate append only when this process holds the execution's shard.
 *
 * <p>Request-thread singleton. {@link ApiKeyAuthFilter} has already rejected a
 * missing credential with 401, including {@code GET /api/v1/workflows}.
 * Validation failures become 400; missing ids 404. Executor leftovers remain
 * 200 on GET by id.
 */
@RestController
@RequiredArgsConstructor
@RequestMapping("/api/v1/workflows")
@Tag(name = "Workflows", description = "Admit, list, and query ORDER workflows")
public class WorkflowController {

    private final StartWorkflowService startWorkflowService;
    private final GetWorkflowService getWorkflowService;
    private final VisibilityQuery visibilityQuery;
    private final SignalWorkflowService signalWorkflowService;
    private final QueryWorkflowService queryWorkflowService;
    private final CancelWorkflowService cancelWorkflowService;
    private final TerminateWorkflowService terminateWorkflowService;
    private final ObjectMapper objectMapper;

    /**
     * Admits an ORDER workflow. {@code 201} is not terminal.
     *
     * @param request JSON body; {@code type}, {@code idempotencyKey}, object {@code input}
     * @return admit body on create, existing snapshot on idempotent retry
     * @throws InvalidStartWorkflowException mapped to 400
     * @throws com.workflowengine.shard.ShardNotOwnedException mapped to 503 when this process holds no shard for a new key
     */
    @PostMapping
    @Operation(
            summary = "Admit an ORDER workflow",
            description = "Commits instance PENDING plus five PENDING steps and schedules the "
                    + "first workflow task; a worker then decides each step by replaying history. "
                    + "The 201 body is that admit snapshot "
                    + "(version 0), not a terminal status. Poll GET for COMPLETED, FAILED, "
                    + "COMPENSATED, or CONTINUED_AS_NEW. GET returns that run and does not "
                    + "follow continue-as-new. "
                    + "The same idempotencyKey returns 200 and does not start a second run."
    )
    @ApiResponses({
            @ApiResponse(
                    responseCode = "201",
                    description = "Admitted. Location points at GET by id.",
                    headers = @Header(name = "Location", description = "/api/v1/workflows/{id}"),
                    content = @Content(schema = @Schema(implementation = WorkflowResponse.class))
            ),
            @ApiResponse(
                    responseCode = "200",
                    description = "Idempotent retry; existing snapshot at current status.",
                    content = @Content(schema = @Schema(implementation = WorkflowResponse.class))
            ),
            @ApiResponse(responseCode = "400", description = "Unknown type, missing key, or invalid input"),
            @ApiResponse(responseCode = "401", description = "Missing or unknown bearer token"),
            @ApiResponse(responseCode = "413", description = "Body larger than 64 KB"),
            @ApiResponse(responseCode = "503", description = "Database unreachable, or this process holds no shard for a new key")
    })
    public ResponseEntity<WorkflowResponse> start(@RequestBody StartWorkflowRequest request) {
        AdmissionResult admission = startWorkflowService.start(toCommand(request));
        WorkflowResponse body = WorkflowResponses.from(admission.snapshot(), objectMapper);
        if (admission.created()) {
            return ResponseEntity.created(URI.create("/api/v1/workflows/" + body.id())).body(body);
        }
        return ResponseEntity.ok(body);
    }

    /**
     * Lists executions from the visibility index. Not a projection read.
     *
     * <p>The page can lag history. {@code pageSize} defaults to 100 and must be
     * 1..100. {@code startTimeFrom} is inclusive and {@code startTimeTo} is exclusive.
     *
     * @param type exact workflow type, or omitted
     * @param status exact status, or omitted
     * @param startTimeFrom inclusive lower bound on start time, or omitted
     * @param startTimeTo exclusive upper bound on start time, or omitted
     * @param pageSize 1..100, or omitted for 100
     * @param nextPageToken opaque cursor from a previous page, or omitted
     * @return one page, with no input, output, or idempotency key
     * @throws com.workflowengine.visibility.InvalidWorkflowListException mapped to 400
     */
    @GetMapping
    @Operation(
            summary = "List workflows",
            description = "Visibility index fed from history. May lag GET by id. "
                    + "Filters: type, status, startTimeFrom (inclusive), startTimeTo (exclusive). "
                    + "pageSize is 1..100 (default 100). nextPageToken is opaque. "
                    + "Results omit input, output, and the idempotency key. "
                    + "parentWorkflowId is set when the run is a child."
    )
    @ApiResponses({
            @ApiResponse(
                    responseCode = "200",
                    description = "One page of the index",
                    content = @Content(schema = @Schema(implementation = WorkflowListResponse.class))
            ),
            @ApiResponse(responseCode = "400", description = "Bad filter or nextPageToken"),
            @ApiResponse(responseCode = "401", description = "Missing or unknown bearer token")
    })
    public WorkflowListResponse list(
            @Parameter(description = "Exact workflow type")
            @RequestParam(value = "type", required = false) String type,
            @Parameter(description = "Exact status")
            @RequestParam(value = "status", required = false) WorkflowStatus status,
            @Parameter(description = "Inclusive start-time lower bound")
            @RequestParam(value = "startTimeFrom", required = false) Instant startTimeFrom,
            @Parameter(description = "Exclusive start-time upper bound")
            @RequestParam(value = "startTimeTo", required = false) Instant startTimeTo,
            @Parameter(description = "Page size, 1..100, default 100")
            @RequestParam(value = "pageSize", required = false) Integer pageSize,
            @Parameter(description = "Opaque cursor from the previous page")
            @RequestParam(value = "nextPageToken", required = false) String nextPageToken
    ) {
        return WorkflowResponses.list(visibilityQuery.list(
                type, status, startTimeFrom, startTimeTo, pageSize, nextPageToken));
    }

    /**
     * Returns the committed snapshot, including leftovers.
     *
     * @param id workflow id
     * @return current snapshot
     * @throws com.workflowengine.application.WorkflowNotFoundException mapped to 404
     */
    @GetMapping("/{id}")
    @Operation(
            summary = "Get workflow snapshot",
            description = "The run with this id, including leftovers (PENDING never-started, "
                    + "RUNNING mid-step, FAILED, CONTINUED_AS_NEW). Does not follow "
                    + "continuedWorkflowId. Steps are ordered by position."
    )
    @ApiResponses({
            @ApiResponse(
                    responseCode = "200",
                    description = "Current snapshot",
                    content = @Content(schema = @Schema(implementation = WorkflowResponse.class))
            ),
            @ApiResponse(responseCode = "401", description = "Missing or unknown bearer token"),
            @ApiResponse(responseCode = "404", description = "Unknown id")
    })
    public WorkflowResponse get(
            @Parameter(description = "Server-generated workflow id", required = true)
            @PathVariable("id") UUID id
    ) {
        return WorkflowResponses.from(getWorkflowService.get(id), objectMapper);
    }

    /**
     * Records a signal and schedules a workflow task when none is outstanding.
     *
     * <p>The body is JSON and is not logged. An unknown id is 404. The stored
     * shard is fenced before the closed check. A closed execution is 409 when
     * this process holds that shard. A process that does not hold it is 503,
     * appends nothing, and does not acquire the shard. Runs on the request
     * thread and returns after the append commits; it does not wait for the
     * workflow to observe the signal.
     *
     * @param id workflow id
     * @param name signal name, 1..128 characters
     * @param body JSON payload; required
     * @throws com.workflowengine.application.WorkflowNotFoundException unknown id, 404
     * @throws com.workflowengine.application.WorkflowClosedException closed execution the owner sees, 409
     * @throws com.workflowengine.shard.ShardNotOwnedException this process does not hold the shard, 503
     * @throws com.workflowengine.application.BadWorkflowRequestException invalid name or body, 400
     */
    @PostMapping("/{id}/signals/{name}")
    @ResponseStatus(HttpStatus.ACCEPTED)
    @Operation(summary = "Signal a workflow", description = "Appends the signal to history and "
            + "schedules a workflow task when none is outstanding. 409 when the owner sees a closed "
            + "execution. 503 when this process does not hold the shard.")
    @ApiResponses({
            @ApiResponse(responseCode = "202", description = "Signal appended"),
            @ApiResponse(responseCode = "400", description = "Invalid name or body"),
            @ApiResponse(responseCode = "404", description = "Unknown id"),
            @ApiResponse(responseCode = "409", description = "Owner sees a closed execution"),
            @ApiResponse(responseCode = "413", description = "Body larger than 64 KB"),
            @ApiResponse(responseCode = "503", description = "This process does not hold the shard")
    })
    public void signal(
            @PathVariable("id") UUID id,
            @PathVariable("name") String name,
            @RequestBody JsonNode body
    ) {
        signalWorkflowService.signal(id, name, write(body));
    }

    /**
     * Asks the workflow to cancel.
     *
     * <p>The first request appends {@code WORKFLOW_CANCEL_REQUESTED} and is
     * 202. A second request while that cancel is still pending appends nothing
     * and is 200. The stored shard is fenced before the closed check. A closed
     * execution is 409 when this process holds that shard. A process that does
     * not hold it is 503, appends nothing, and does not acquire the shard. An
     * unknown id is 404. Runs on the request thread and does not wait for the
     * workflow to finish cleanup.
     *
     * @param id workflow id
     * @return 202 when the request was appended, 200 when a cancel is already pending
     * @throws com.workflowengine.application.WorkflowNotFoundException unknown id, 404
     * @throws com.workflowengine.application.WorkflowClosedException closed execution the owner sees, 409
     * @throws com.workflowengine.shard.ShardNotOwnedException this process does not hold the shard, 503
     */
    @PostMapping("/{id}/cancel")
    @Operation(summary = "Cancel a workflow", description = "Appends WORKFLOW_CANCEL_REQUESTED and "
            + "schedules a workflow task when none is outstanding. The workflow may run cleanup "
            + "and then closes as CANCELED. A second cancel while one is pending is 200 and appends nothing. "
            + "409 when the owner sees a closed execution. 503 when this process does not hold the shard.")
    @ApiResponses({
            @ApiResponse(responseCode = "202", description = "Cancel request appended"),
            @ApiResponse(responseCode = "200", description = "A cancel is already pending; nothing appended"),
            @ApiResponse(responseCode = "404", description = "Unknown id"),
            @ApiResponse(responseCode = "409", description = "Owner sees a closed execution"),
            @ApiResponse(responseCode = "503", description = "This process does not hold the shard")
    })
    public ResponseEntity<Void> cancel(@PathVariable("id") UUID id) {
        if (cancelWorkflowService.cancel(id)) {
            return ResponseEntity.accepted().build();
        }
        return ResponseEntity.ok().build();
    }

    /**
     * Closes the execution immediately.
     *
     * <p>Appends {@code WORKFLOW_TERMINATED}. Workflow code does not run.
     * Results that arrive after the commit append nothing. A closed execution
     * is 409 when this process holds that shard. A process that does not hold it
     * is 503, appends nothing, and does not acquire the shard. An unknown id is
     * 404. A running child shares the shard and is left running; this request
     * fences the parent's shard once.
     *
     * @param id workflow id
     * @throws com.workflowengine.application.WorkflowNotFoundException unknown id, 404
     * @throws com.workflowengine.application.WorkflowClosedException closed execution the owner sees, 409
     * @throws com.workflowengine.shard.ShardNotOwnedException this process does not hold the shard, 503
     */
    @PostMapping("/{id}/terminate")
    @ResponseStatus(HttpStatus.ACCEPTED)
    @Operation(summary = "Terminate a workflow", description = "Appends WORKFLOW_TERMINATED and "
            + "closes the execution at once. Workflow code does not run. 409 when the owner sees a closed "
            + "execution. 503 when this process does not hold the shard.")
    @ApiResponses({
            @ApiResponse(responseCode = "202", description = "Execution terminated"),
            @ApiResponse(responseCode = "404", description = "Unknown id"),
            @ApiResponse(responseCode = "409", description = "Owner sees a closed execution"),
            @ApiResponse(responseCode = "503", description = "This process does not hold the shard")
    })
    public void terminate(@PathVariable("id") UUID id) {
        terminateWorkflowService.terminate(id);
    }

    /**
     * Runs a query handler by replaying history on a worker.
     *
     * <p>Appends nothing. This is not {@link #get}. A worker that does not
     * answer before the configured timeout is 504. The body is optional JSON
     * and is not logged.
     *
     * @param id workflow id
     * @param name query name, 1..128 characters
     * @param body JSON payload; may be omitted
     * @return the handler's string
     * @throws com.workflowengine.application.WorkflowNotFoundException unknown id or query name, 404
     * @throws com.workflowengine.application.QueryTimeoutException no worker answered, 504
     * @throws com.workflowengine.application.QueryUnavailableException publish failed, 503
     */
    @PostMapping("/{id}/queries/{name}")
    @Operation(summary = "Query a workflow", description = "Replays history on a worker and runs the "
            + "named query handler. Appends nothing. 504 when no worker answers in time.")
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "Handler result",
                    content = @Content(schema = @Schema(implementation = QueryResponse.class))),
            @ApiResponse(responseCode = "400", description = "Invalid name"),
            @ApiResponse(responseCode = "404", description = "Unknown id or query name"),
            @ApiResponse(responseCode = "413", description = "Body larger than 64 KB"),
            @ApiResponse(responseCode = "503", description = "Query could not be published"),
            @ApiResponse(responseCode = "504", description = "No worker answered before the timeout")
    })
    public QueryResponse query(
            @PathVariable("id") UUID id,
            @PathVariable("name") String name,
            @RequestBody(required = false) JsonNode body
    ) {
        String payload = body == null || body.isNull() ? null : write(body);
        return new QueryResponse(queryWorkflowService.query(id, name, payload));
    }

    /**
     * Writes a JSON tree to text for history or a query task.
     *
     * @param body parsed JSON; not null
     * @return JSON text
     * @throws IllegalStateException if the tree cannot be written
     */
    private String write(JsonNode body) {
        try {
            return objectMapper.writeValueAsString(body);
        } catch (JacksonException ex) {
            throw new IllegalStateException("cannot write JSON body", ex);
        }
    }

    /**
     * Serializes {@code input} to JSON text. Non-object input is rejected.
     *
     * @param request HTTP body
     * @return engine command
     * @throws InvalidStartWorkflowException when the body is missing or input is not an object
     */
    private StartWorkflowCommand toCommand(StartWorkflowRequest request) {
        if (request == null) {
            throw new InvalidStartWorkflowException("command is required");
        }
        if (request.input() != null && !request.input().isObject()) {
            throw new InvalidStartWorkflowException("input is required");
        }
        String inputJson = null;
        if (request.input() != null) {
            try {
                inputJson = objectMapper.writeValueAsString(request.input());
            } catch (JacksonException ex) {
                throw new InvalidStartWorkflowException("input is required");
            }
        }
        return new StartWorkflowCommand(request.type(), request.idempotencyKey(), inputJson);
    }
}
