package com.workflowengine.web;

import com.workflowengine.api.StepSnapshot;
import com.workflowengine.api.WorkflowSnapshot;
import com.workflowengine.visibility.VisibilityPage;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.util.List;

/**
 * Maps domain snapshots and visibility pages into HTTP records.
 *
 * <p>Invalid stored JSON is an illegal state (the engine wrote it), not a
 * client 400. Package-private; only the web adapter uses this.
 */
final class WorkflowResponses {

    private WorkflowResponses() {
    }

    /**
     * Builds the HTTP body. Null JSON strings become JSON null.
     *
     * @param snapshot domain snapshot
     * @param mapper Jackson 3 mapper
     * @return HTTP record
     */
    static WorkflowResponse from(WorkflowSnapshot snapshot, ObjectMapper mapper) {
        List<StepResponse> steps = snapshot.steps().stream()
                .map(step -> from(step, mapper))
                .toList();
        return new WorkflowResponse(
                snapshot.id(),
                snapshot.type(),
                snapshot.definitionVersion(),
                snapshot.status(),
                snapshot.currentStep(),
                snapshot.idempotencyKey(),
                snapshot.version(),
                parse(mapper, snapshot.inputJson()),
                parse(mapper, snapshot.outputJson()),
                snapshot.error(),
                snapshot.createdAt(),
                snapshot.updatedAt(),
                steps,
                snapshot.parentWorkflowId(),
                snapshot.lineageId(),
                snapshot.continuedFromWorkflowId(),
                snapshot.continuedWorkflowId()
        );
    }

    /**
     * Copies a visibility page into the list body. Does not add input, output,
     * or the idempotency key; those fields are not on the page.
     *
     * @param page index page; not null
     * @return HTTP list body
     */
    static WorkflowListResponse list(VisibilityPage page) {
        List<WorkflowListItem> items = page.workflows().stream()
                .map(hit -> new WorkflowListItem(
                        hit.workflowId(),
                        hit.type(),
                        hit.status(),
                        hit.startTime(),
                        hit.closeTime(),
                        hit.taskQueue(),
                        hit.parentWorkflowId()))
                .toList();
        return new WorkflowListResponse(items, page.nextPageToken());
    }

    /**
     * Maps one step snapshot.
     *
     * @param step domain step
     * @param mapper Jackson 3 mapper
     * @return HTTP step
     */
    private static StepResponse from(StepSnapshot step, ObjectMapper mapper) {
        return new StepResponse(
                step.name(),
                step.position(),
                step.status(),
                step.attempt(),
                parse(mapper, step.outputJson()),
                step.error(),
                step.startedAt(),
                step.completedAt()
        );
    }

    /**
     * Parses stored JSON text.
     *
     * @param mapper Jackson 3 mapper
     * @param json UTF-8 JSON or null
     * @return tree or null
     * @throws IllegalStateException if stored JSON is corrupt
     */
    private static JsonNode parse(ObjectMapper mapper, String json) {
        if (json == null || json.isBlank()) {
            return null;
        }
        try {
            return mapper.readTree(json);
        } catch (JacksonException ex) {
            throw new IllegalStateException("stored json is not valid", ex);
        }
    }
}
