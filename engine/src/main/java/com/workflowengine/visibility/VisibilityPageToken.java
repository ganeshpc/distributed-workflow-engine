package com.workflowengine.visibility;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.UUID;

/**
 * Opaque cursor for visibility pages. Callers pass it back as {@code nextPageToken}
 * and do not parse it.
 *
 * <p>The payload is {@code epochSecond.nano|workflowId} in URL-safe Base64 without
 * padding. {@code nano} is {@link Instant#getNano()}, not a fractional second.
 * A token that does not decode to that shape is rejected. The type is stateless
 * and safe to share. Failure is {@link InvalidWorkflowListException}; the token
 * text is not copied into the exception message.
 */
final class VisibilityPageToken {

    private static final int MAX_LENGTH = 512;

    private VisibilityPageToken() {
    }

    /**
     * Encodes the last row of a page.
     *
     * @param startTime that row's start time; not null
     * @param workflowId that row's id; not null
     * @return opaque token
     */
    static String encode(Instant startTime, UUID workflowId) {
        String raw = startTime.getEpochSecond() + "." + startTime.getNano() + "|" + workflowId;
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString(raw.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    /**
     * Decodes a client token.
     *
     * @param token raw query value; not null
     * @return cursor position
     * @throws InvalidWorkflowListException when the token is blank, too long, or not ours
     */
    static VisibilityCursor decode(String token) {
        if (token.isBlank() || token.length() > MAX_LENGTH) {
            throw new InvalidWorkflowListException("nextPageToken");
        }
        String raw;
        try {
            raw = new String(Base64.getUrlDecoder().decode(token), java.nio.charset.StandardCharsets.UTF_8);
        } catch (IllegalArgumentException ex) {
            throw new InvalidWorkflowListException("nextPageToken");
        }
        int bar = raw.indexOf('|');
        if (bar <= 0 || bar != raw.lastIndexOf('|') || bar == raw.length() - 1) {
            throw new InvalidWorkflowListException("nextPageToken");
        }
        String time = raw.substring(0, bar);
        int dot = time.indexOf('.');
        if (dot <= 0 || dot != time.lastIndexOf('.') || dot == time.length() - 1) {
            throw new InvalidWorkflowListException("nextPageToken");
        }
        try {
            long seconds = Long.parseLong(time.substring(0, dot));
            int nanos = Integer.parseInt(time.substring(dot + 1));
            if (nanos < 0 || nanos > 999_999_999) {
                throw new InvalidWorkflowListException("nextPageToken");
            }
            UUID workflowId = UUID.fromString(raw.substring(bar + 1));
            Instant startTime = Instant.ofEpochSecond(seconds, nanos);
            requireStorable(startTime);
            return new VisibilityCursor(startTime, workflowId);
        } catch (IllegalArgumentException | DateTimeException ex) {
            throw new InvalidWorkflowListException("nextPageToken");
        }
    }

    /**
     * Rejects an instant outside years -4712 through 294275. PostgreSQL
     * {@code timestamptz} ends at 294276, so this bound stays inside that type
     * and a value past it is HTTP 400 instead of a database error.
     *
     * @param instant start time from a filter or a cursor; null is allowed
     * @throws InvalidWorkflowListException when the year is outside that range
     */
    static void requireStorable(Instant instant) {
        if (instant == null) {
            return;
        }
        int year = instant.atOffset(ZoneOffset.UTC).getYear();
        if (year < -4712 || year > 294275) {
            throw new InvalidWorkflowListException("startTime");
        }
    }

    /**
     * Position of the last row already returned. The next page is strictly after it
     * in {@code (start_time desc, workflow_id desc)} order.
     *
     * @param startTime start time of that row
     * @param workflowId id of that row
     */
    record VisibilityCursor(Instant startTime, UUID workflowId) {
    }
}
