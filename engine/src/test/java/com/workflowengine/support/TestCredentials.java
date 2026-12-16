package com.workflowengine.support;

/**
 * Bearer token used by engine HTTP tests.
 *
 * <p>The value is a fixture installed by {@link TestApiKeyEnvironmentPostProcessor}.
 * It is not a Compose demo token and not a production secret. Production reads
 * {@code WORKFLOW_AUTH_API_KEYS} and has no default.
 */
public final class TestCredentials {

    /** Configured API key for the test Spring context. */
    public static final String API_KEY = "test-api-key";

    /** {@code Authorization} header value for {@link #API_KEY}. */
    public static final String AUTHORIZATION = "Bearer " + API_KEY;

    private TestCredentials() {
    }
}
