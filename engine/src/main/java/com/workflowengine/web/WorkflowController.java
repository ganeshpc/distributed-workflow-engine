package com.workflowengine.web;

import com.workflowengine.api.StartWorkflowCommand;
import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.application.AdmissionResult;
import com.workflowengine.application.GetWorkflowService;
import com.workflowengine.application.InvalidStartWorkflowException;
import com.workflowengine.application.StartWorkflowService;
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
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.core.JacksonException;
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
 * is how clients wait for {@code COMPLETED}, {@code FAILED}, or {@code COMPENSATED}.
 * {@code GET /api/v1/workflows} reads the visibility index and can lag that point read.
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
                    + "(version 0), not a terminal status. Poll GET for COMPLETED or FAILED. "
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
                    + "Results omit input, output, and the idempotency key."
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
            description = "Committed state including leftovers (PENDING never-started, "
                    + "RUNNING mid-step, FAILED). Steps are ordered by position."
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
