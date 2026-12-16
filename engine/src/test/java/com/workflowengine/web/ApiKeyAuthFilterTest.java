package com.workflowengine.web;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import jakarta.servlet.ServletRequest;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit checks for {@link ApiKeyAuthFilter} without Postgres or Spring.
 *
 * <p>Covers the {@code /api/v1} prefix, generic 401 and 403 bodies, rejection
 * of a query-string token, and logs that do not contain the presented secret.
 */
class ApiKeyAuthFilterTest {

    private static final String KEY = "test-api-key";
    private static final String OTHER = "second-key";

    @Test
    void emptyConfigurationRefusesToStart() {
        assertThatThrownBy(() -> new ApiKeyAuthFilter(List.of()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("workflow.auth.api-keys");
    }

    @Test
    void propertiesSplitCommaSeparatedTokensAndDropBlanks() {
        ApiKeyAuthProperties properties = new ApiKeyAuthProperties();
        properties.setApiKeys("  one , ,two,one ");
        assertThat(properties.tokens()).containsExactly("one", "two");

        properties.setApiKeys(" , , ");
        assertThat(properties.tokens()).isEmpty();
        assertThatThrownBy(() -> new ApiKeyAuthFilter(properties))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void missingOrUnknownCredentialIs401AndDoesNotContinue() throws Exception {
        ApiKeyAuthFilter filter = new ApiKeyAuthFilter(List.of(KEY, OTHER));
        String secret = "not-the-key";

        assertUnauthorized(filter, request("GET", "/api/v1/workflows"), null, secret);
        assertUnauthorized(filter, request("GET", "/api/v1/workflows/abc"), null, secret);
        assertUnauthorized(filter, request("POST", "/api/v1/workflows"), "Bearer " + secret, secret);
        assertUnauthorized(filter, request("POST", "/api/v1/workflows/abc/signals/ping"), "Basic dGVzdA==", secret);
        assertUnauthorized(filter, request("POST", "/api/v1/workflows/abc/queries/phase"), null, secret);
        assertUnauthorized(filter, request("POST", "/api/v1/workflows/abc/cancel"), "Bearer ", secret);
        assertUnauthorized(filter, request("POST", "/api/v1/workflows/abc/terminate"), "Bearer " + secret, secret);
        assertUnauthorized(filter, request("GET", "/api/v1"), "Bearer token extra", secret);

        MockHttpServletRequest query = request("GET", "/api/v1/workflows");
        query.setQueryString("access_token=" + KEY);
        assertUnauthorized(filter, query, null, KEY);
    }

    @Test
    void validKeyReachesTheChainAndASecondKeyIsAccepted() throws Exception {
        ApiKeyAuthFilter filter = new ApiKeyAuthFilter(List.of(KEY, OTHER));
        AtomicReference<ServletRequest> seen = new AtomicReference<>();

        MockHttpServletRequest request = request("GET", "/api/v1/workflows/abc/terminate");
        request.addHeader("Authorization", "bearer " + OTHER);
        MockHttpServletResponse response = new MockHttpServletResponse();
        filter.doFilter(request, response, (req, res) -> seen.set(req));

        assertThat(seen.get()).isSameAs(request);
        assertThat(response.getStatus()).isEqualTo(200);
    }

    @Test
    void healthDocsAndOtherPrefixesAreNotAuthenticated() throws Exception {
        ApiKeyAuthFilter filter = new ApiKeyAuthFilter(List.of(KEY));
        for (String path : List.of("/actuator/health", "/scalar", "/v3/api-docs", "/api/v2/workflows")) {
            AtomicReference<ServletRequest> seen = new AtomicReference<>();
            MockHttpServletRequest request = request("GET", path);
            filter.doFilter(request, new MockHttpServletResponse(), (req, res) -> seen.set(req));
            assertThat(seen.get()).as(path).isSameAs(request);
        }
    }

    @Test
    void contextPathIsStrippedBeforeThePrefixCheck() {
        MockHttpServletRequest request = request("GET", "/engine/api/v1/workflows");
        request.setContextPath("/engine");
        assertThat(ApiKeyAuthFilter.requiresCredential(request)).isTrue();

        MockHttpServletRequest health = request("GET", "/engine/actuator/health");
        health.setContextPath("/engine");
        assertThat(ApiKeyAuthFilter.requiresCredential(health)).isFalse();
    }

    @Test
    void forbiddenBodyIsGenericAndDoesNotAdvertiseAChallenge() throws Exception {
        MockHttpServletResponse response = new MockHttpServletResponse();
        ApiKeyAuthFilter.writeDenial(response, 403);
        assertThat(response.getStatus()).isEqualTo(403);
        assertThat(response.getContentAsString()).isEqualTo(ApiKeyAuthFilter.FORBIDDEN_BODY);
        assertThat(response.getHeader("WWW-Authenticate")).isNull();
    }

    @Test
    void rejectionLogDoesNotContainThePresentedToken() throws Exception {
        Logger logger = (Logger) LoggerFactory.getLogger(ApiKeyAuthFilter.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        String secret = "super-secret-token";
        try {
            ApiKeyAuthFilter filter = new ApiKeyAuthFilter(List.of(KEY));
            MockHttpServletRequest request = request("POST", "/api/v1/workflows/abc/queries/phase");
            request.addHeader("Authorization", "Bearer " + secret);
            request.setContent("{\"secret\":\"".getBytes(StandardCharsets.UTF_8));
            filter.doFilter(request, new MockHttpServletResponse(), (req, res) -> {
                throw new AssertionError("chain must not run");
            });
            assertThat(appender.list).isNotEmpty();
            for (ILoggingEvent event : appender.list) {
                assertThat(event.getFormattedMessage()).doesNotContain(secret);
                if (event.getArgumentArray() != null) {
                    for (Object argument : event.getArgumentArray()) {
                        assertThat(String.valueOf(argument)).doesNotContain(secret);
                    }
                }
            }
        } finally {
            logger.detachAppender(appender);
        }
    }

    private static void assertUnauthorized(
            ApiKeyAuthFilter filter,
            MockHttpServletRequest request,
            String authorization,
            String secret
    ) throws Exception {
        if (authorization != null) {
            request.addHeader("Authorization", authorization);
        }
        MockHttpServletResponse response = new MockHttpServletResponse();
        filter.doFilter(request, response, (req, res) -> {
            throw new AssertionError("chain must not run");
        });
        assertThat(response.getStatus()).isEqualTo(401);
        assertThat(response.getContentAsString()).isEqualTo(ApiKeyAuthFilter.UNAUTHORIZED_BODY);
        assertThat(response.getContentAsString()).doesNotContain(secret);
        assertThat(response.getHeader("WWW-Authenticate")).isEqualTo("Bearer");
        assertThat(response.getHeader("WWW-Authenticate")).doesNotContain(secret);
    }

    private static MockHttpServletRequest request(String method, String path) {
        return new MockHttpServletRequest(method, path);
    }
}
