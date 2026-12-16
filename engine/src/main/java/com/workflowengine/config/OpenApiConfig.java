package com.workflowengine.config;

import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.security.SecurityRequirement;
import io.swagger.v3.oas.models.security.SecurityScheme;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * OpenAPI spec and Scalar UI for the HTTP surface.
 *
 * <p>Scalar (cleaner than Swagger UI) is at {@code /scalar}. Spec is at
 * {@code /v3/api-docs}. Those two paths are outside {@code /api/v1} and are
 * not authenticated. Try-it-out calls the live engine on this process and
 * must send the bearer token declared on the spec. {@link com.workflowengine.web.ApiKeyAuthFilter}
 * enforces that token on {@code /api/v1/**}.
 *
 * <p>Spring singleton. Does not change admit-then-run, recovery, or timeouts.
 */
@Configuration
public class OpenApiConfig {

    /**
     * API title, description, and bearer scheme shown in Scalar.
     *
     * @return OpenAPI model with the {@code /api/v1} bearer requirement
     */
    @Bean
    public OpenAPI workflowEngineOpenApi() {
        return new OpenAPI()
                .info(new Info()
                        .title("Distributed Workflow Engine")
                        .version("0.1.0")
                        .description("""
                                Admit-then-run ORDER workflows. POST commits a PENDING instance \
                                and returns that admit snapshot (version 0); poll GET until \
                                COMPLETED, FAILED, COMPENSATED, CONTINUED_AS_NEW, CANCELED, or TERMINATED. \
                                Each execution is an append-only \
                                history; a worker replays it to decide each step, and GET by id reads the \
                                projection of that history. GET /api/v1/workflows lists a visibility index \
                                that can lag that projection. Idempotent POST with the same key returns \
                                200 and does not start a second run. Outstanding tasks are republished \
                                after a crash. A step past its deadline fails with error TIMED_OUT, or \
                                HEARTBEAT_TIMEOUT for a missed heartbeat, once its retry policy is spent. FAILED is not retried. A child workflow is another \
                                run linked from the parent. Continue-as-new closes a run as \
                                CONTINUED_AS_NEW and GET of that id returns that run, not the next one. \
                                Every /api/v1 call, including the visibility list, signals, queries, \
                                cancel, and terminate, sends Authorization: Bearer with a configured API key."""))
                .components(new Components().addSecuritySchemes("bearerAuth", new SecurityScheme()
                        .type(SecurityScheme.Type.HTTP)
                        .scheme("bearer")
                        .description("Token from workflow.auth.api-keys. The header is Authorization: Bearer.")))
                .addSecurityItem(new SecurityRequirement().addList("bearerAuth"));
    }
}
