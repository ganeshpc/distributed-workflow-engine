package com.workflowengine.web;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.List;

/**
 * Bearer tokens accepted on {@code /api/v1/**}.
 *
 * <p>Phase 22 authentication. The value is {@code workflow.auth.api-keys}, a
 * comma-separated secret from the environment ({@code WORKFLOW_AUTH_API_KEYS}).
 * There is no default token in the packaged application. An empty value fails
 * startup in {@link ApiKeyAuthFilter} so a misconfigured process does not
 * serve an open API.
 *
 * <p>This bean is a process-wide singleton. It holds the raw configured text
 * because that is how Spring binds the secret. Do not log it, do not put it
 * in an exception message, and do not rely on {@code toString}. The filter
 * keeps only digests. Request threads read {@link #tokens()}; they do not
 * mutate the property after startup.
 *
 * <p>A blank segment is ignored. A value that is only commas is empty and
 * startup fails. Tokens must not contain a comma. Demo Compose tokens are
 * local-only and are not this class's default.
 */
@Getter
@Setter
@Component
@ConfigurationProperties(prefix = "workflow.auth")
public class ApiKeyAuthProperties {

    /**
     * Comma-separated bearer tokens. Blank when no secret is configured.
     * Never log this field.
     */
    private String apiKeys = "";

    /**
     * Splits {@link #apiKeys} into distinct tokens.
     *
     * @return trimmed tokens, possibly empty; never {@code null}
     */
    public List<String> tokens() {
        if (apiKeys == null || apiKeys.isBlank()) {
            return List.of();
        }
        return Arrays.stream(apiKeys.split(","))
                .map(String::trim)
                .filter(token -> !token.isEmpty())
                .distinct()
                .toList();
    }
}
