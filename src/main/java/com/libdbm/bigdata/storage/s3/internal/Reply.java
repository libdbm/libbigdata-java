package com.libdbm.bigdata.storage.s3.internal;

import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * One HTTP response, read whole.
 *
 * @param status  the status code
 * @param headers the first value of each header, by lower-case name
 * @param body    the body; empty for none
 */
public record Reply(int status, Map<String, String> headers, byte[] body) {

    private static final Pattern DATE = Pattern.compile(
            "^\\w{3}, (\\d{2}) (\\w{3}) (\\d{4}) (\\d{2}):(\\d{2}):(\\d{2}) GMT$");
    private static final List<String> MONTHS = List.of("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep",
            "Oct", "Nov", "Dec");

    /**
     * A header as an HTTP date ({@code Fri, 24 May 2013 00:00:00 GMT}), whole seconds as a listing's time is.
     *
     * @param name the lower-case header name
     * @return the time, or empty when the header is absent or unreadable
     */
    public Optional<Instant> date(final String name) {
        final var match = DATE.matcher(headers.getOrDefault(name, ""));
        final var month = match.matches() ? MONTHS.indexOf(match.group(2)) + 1 : 0;
        if (month == 0) {
            return Optional.empty();
        }
        try {
            return Optional.of(LocalDateTime.of(Integer.parseInt(match.group(3)), month,
                    Integer.parseInt(match.group(1)), Integer.parseInt(match.group(4)),
                    Integer.parseInt(match.group(5)), Integer.parseInt(match.group(6)))
                    .toInstant(ZoneOffset.UTC));
        } catch (final DateTimeException error) {
            return Optional.empty();
        }
    }

    /**
     * The value of a header.
     *
     * @param name the lower-case header name
     * @return its value, or null when the response has none
     */
    public String header(final String name) {
        return headers.get(name);
    }

    /**
     * The body as text.
     *
     * @return the body decoded as UTF-8, a malformed byte replaced
     */
    public String text() {
        return new String(body, StandardCharsets.UTF_8);
    }
}
