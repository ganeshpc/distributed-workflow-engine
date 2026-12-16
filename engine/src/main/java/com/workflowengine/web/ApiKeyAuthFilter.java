package com.workflowengine.web;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;

/**
 * Requires a bearer API key on every {@code /api/v1} path.
 *
 * <p>Phase 22 authentication. The match is the prefix {@code /api/v1} and
 * {@code /api/v1/}, so a route added later ({@code /signals}, {@code /queries},
 * {@code /cancel}, {@code /terminate}, list) is covered without editing this
 * filter. {@code /actuator/health}, {@code /scalar}, and {@code /v3/api-docs}
 * are outside that prefix and stay open. The edge proxy, not this filter,
 * terminates TLS.
 *
 * <p>Configured tokens are hashed at startup. A presented token is hashed the
 * same way and compared with {@link MessageDigest#isEqual}. Every configured
 * digest is checked, so the filter does not stop at the first match. The raw
 * configured tokens are not kept here. The {@code Authorization} header is
 * never logged and is not read from the query string.
 *
 * <p>Runs at the highest precedence on the request thread, before
 * {@link BodySizeFilter}. An unauthenticated request is rejected before the
 * body is read. This type is a Spring singleton. Many request threads call it.
 * It holds no per-request state. An empty {@link ApiKeyAuthProperties#tokens()}
 * list fails construction so the process does not start open.
 *
 * <p>Missing, malformed, and unknown credentials all produce the same
 * {@code 401} body, {@code {"error":"Unauthorized"}}. Phase 22 keys are full
 * access, so a request that passes this filter is not turned into {@code 403}
 * here. {@link #writeDenial} still writes {@code {"error":"Forbidden"}} for a
 * later authorization check, which must not fall through to a container error
 * page. Neither body includes the credential.
 */
@Slf4j
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class ApiKeyAuthFilter extends OncePerRequestFilter {

    /** Generic 401 body. Same shape as {@link ErrorResponse}. */
    static final String UNAUTHORIZED_BODY = "{\"error\":\"Unauthorized\"}";

    /** Generic 403 body. Same shape as {@link ErrorResponse}. */
    static final String FORBIDDEN_BODY = "{\"error\":\"Forbidden\"}";

    private static final String BEARER = "Bearer ";

    private final List<byte[]> digests;

    /**
     * Hashes the configured tokens and refuses to start when none are set.
     *
     * <p>Annotated because the package-private constructor used by tests would
     * otherwise leave Spring with no single autowirable constructor.
     *
     * @param properties bound {@code workflow.auth.api-keys}; the raw text is not copied
     * @throws IllegalStateException when no token is configured
     */
    @Autowired
    public ApiKeyAuthFilter(ApiKeyAuthProperties properties) {
        this(properties.tokens());
    }

    /**
     * Hashes {@code tokens} for later comparison.
     *
     * @param tokens trimmed bearer tokens; empty fails startup
     * @throws IllegalStateException when {@code tokens} is empty
     */
    ApiKeyAuthFilter(List<String> tokens) {
        if (tokens == null || tokens.isEmpty()) {
            throw new IllegalStateException(
                    "workflow.auth.api-keys is empty; refusing to serve /api/v1 without a credential");
        }
        List<byte[]> hashed = new ArrayList<>(tokens.size());
        for (String token : tokens) {
            hashed.add(digest(token));
        }
        this.digests = List.copyOf(hashed);
    }

    /**
     * Whether this request must present a bearer token.
     *
     * @param request current request
     * @return {@code true} for {@code /api/v1} and anything under it
     */
    static boolean requiresCredential(HttpServletRequest request) {
        String path = pathWithinApplication(request);
        return "/api/v1".equals(path) || path.startsWith("/api/v1/");
    }

    /**
     * Skips health, docs, and any path outside {@code /api/v1}.
     *
     * @param request current request
     * @return {@code true} when the filter must not authenticate
     */
    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return !requiresCredential(request);
    }

    /**
     * Rejects a request that does not present a configured bearer token.
     *
     * @param request HTTP request; the Authorization value is not logged
     * @param response HTTP response
     * @param filterChain remaining filters, including the body-size cap
     * @throws ServletException when a later filter fails
     * @throws IOException when the response cannot be written
     */
    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        String header = request.getHeader("Authorization");
        if (header == null || header.isBlank()) {
            reject(request, response, "missing");
            return;
        }
        if (header.length() <= BEARER.length() || !header.regionMatches(true, 0, BEARER, 0, BEARER.length())) {
            reject(request, response, "malformed");
            return;
        }
        String token = header.substring(BEARER.length()).trim();
        if (token.isEmpty() || token.indexOf(' ') >= 0) {
            reject(request, response, "malformed");
            return;
        }
        if (!accepts(token)) {
            reject(request, response, "rejected");
            return;
        }
        filterChain.doFilter(request, response);
    }

    /**
     * Writes a generic denial body.
     *
     * <p>{@code 401} also sets {@code WWW-Authenticate: Bearer} with no token
     * and no error detail. {@code 403} is the body a later authorization check
     * must use. The credential is not a parameter of this method.
     *
     * @param response HTTP response
     * @param status {@code 401} or {@code 403}
     * @throws IOException when the body cannot be written
     * @throws IllegalArgumentException when {@code status} is not a denial this filter owns
     */
    static void writeDenial(HttpServletResponse response, int status) throws IOException {
        if (response.isCommitted()) {
            return;
        }
        String body = switch (status) {
            case HttpServletResponse.SC_UNAUTHORIZED -> UNAUTHORIZED_BODY;
            case HttpServletResponse.SC_FORBIDDEN -> FORBIDDEN_BODY;
            default -> throw new IllegalArgumentException("denial status must be 401 or 403");
        };
        response.resetBuffer();
        response.setStatus(status);
        if (status == HttpServletResponse.SC_UNAUTHORIZED) {
            response.setHeader("WWW-Authenticate", "Bearer");
        }
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.getWriter().write(body);
    }

    /**
     * Logs a rejection without the header value and writes {@code 401}.
     *
     * @param request current request, used only for the path
     * @param response HTTP response
     * @param reason {@code missing}, {@code malformed}, or {@code rejected}
     * @throws IOException when the body cannot be written
     */
    private void reject(HttpServletRequest request, HttpServletResponse response, String reason) throws IOException {
        log.warn("api key rejected path={} reason={}", pathWithinApplication(request), reason);
        writeDenial(response, HttpServletResponse.SC_UNAUTHORIZED);
    }

    /**
     * Compares {@code token} to every configured digest.
     *
     * @param token presented bearer token; not logged
     * @return {@code true} when one configured key matches
     */
    private boolean accepts(String token) {
        byte[] presented = digest(token);
        boolean match = false;
        for (byte[] expected : digests) {
            match |= MessageDigest.isEqual(expected, presented);
        }
        return match;
    }

    /**
     * Request path with the context path removed.
     *
     * @param request current request
     * @return path starting at {@code /}, or an empty string
     */
    private static String pathWithinApplication(HttpServletRequest request) {
        String uri = request.getRequestURI();
        if (uri == null) {
            return "";
        }
        String context = request.getContextPath();
        if (context != null && !context.isEmpty() && uri.startsWith(context)) {
            return uri.substring(context.length());
        }
        return uri;
    }

    /**
     * SHA-256 of the UTF-8 token. A new digest instance is used per call.
     *
     * @param token secret material; not logged
     * @return 32-byte digest
     */
    private static byte[] digest(String token) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(token.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is required for API key comparison", ex);
        }
    }
}
