package org.libdbm.bigdata.storage.s3.internal;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Result;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Text encoded as S3 requires: every UTF-8 byte but the unreserved
 * characters ({@code A-Z a-z 0-9 - _ . ~}) as {@code %XX} in upper case. Never {@code URLEncoder}, which writes a
 * space as {@code +} and encodes {@code ~}. {@link #decode} reads a listing's keys back.
 */
public final class Escapes {

    private static final char[] HEX = "0123456789ABCDEF".toCharArray();

    private Escapes() {
    }

    /**
     * {@code text} encoded as a query key or value: a {@code /} is encoded too.
     *
     * @param text the text
     * @return the encoded text
     */
    public static String encode(final String text) {
        return encode(text, false);
    }

    /**
     * {@code text} encoded as a request path, which keeps its slashes.
     *
     * @param text the path
     * @return the encoded path
     */
    public static String path(final String text) {
        return encode(text, true);
    }

    private static String encode(final String text, final boolean slash) {
        final var out = new StringBuilder(text.length() + 16);
        for (final byte code : text.getBytes(StandardCharsets.UTF_8)) {
            final var value = code & 0xff;
            final var unreserved = value >= 'A' && value <= 'Z' || value >= 'a' && value <= 'z'
                    || value >= '0' && value <= '9' || value == '-' || value == '_' || value == '.' || value == '~'
                    || value == '/' && slash;
            if (unreserved) {
                out.append((char) value);
            } else {
                out.append('%').append(HEX[value >> 4]).append(HEX[value & 0xf]);
            }
        }
        return out.toString();
    }

    /**
     * {@code text} decoded as a URL query component: {@code +} is a space
     * and {@code %XX} a byte, the bytes read as UTF-8.
     *
     * @param text the encoded text
     * @return the decoded text, or an Err of kind IO with the reason {@code Truncated URI},
     * {@code Invalid URL encoding}, {@code Illegal percent encoding in URI} for a character past ASCII, or
     * {@code Invalid UTF-8 byte}
     */
    public static Result<String, ErrorDetails> decode(final String text) {
        var simple = true;
        for (var i = 0; i < text.length() && simple; i++) {
            final var code = text.charAt(i);
            simple = code <= 127 && code != '%' && code != '+';
        }
        if (simple) {
            return Result.ok(text);
        }
        final var bytes = new ByteArrayOutputStream(text.length());
        for (var i = 0; i < text.length(); i++) {
            final var code = text.charAt(i);
            if (code > 127) {
                return Result.fail(Kind.IO, "Illegal percent encoding in URI");
            }
            if (code == '%') {
                if (i + 3 > text.length()) {
                    return Result.fail(Kind.IO, "Truncated URI");
                }
                final var high = Character.digit(text.charAt(i + 1), 16);
                final var low = Character.digit(text.charAt(i + 2), 16);
                if (high < 0 || low < 0) {
                    return Result.fail(Kind.IO, "Invalid URL encoding");
                }
                bytes.write(high << 4 | low);
                i += 2;
            } else {
                bytes.write(code == '+' ? ' ' : code);
            }
        }
        try {
            return Result.ok(StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes.toByteArray()))
                    .toString());
        } catch (final CharacterCodingException error) {
            return Result.fail(Kind.IO, "Invalid UTF-8 byte", error);
        }
    }

    /**
     * {@code query} as the query string a request signed with it carries: each key and value encoded, the pairs
     * sorted by encoded key and joined by {@code &}.
     *
     * @param query the unencoded parameters
     * @return the canonical query string; empty for no parameters
     */
    public static String query(final Map<String, String> query) {
        final var pairs = new ArrayList<String[]>(query.size());
        for (final var entry : query.entrySet()) {
            pairs.add(new String[]{encode(entry.getKey()), encode(entry.getValue())});
        }
        pairs.sort(Comparator.comparing(pair -> pair[0]));
        return pairs.stream().map(pair -> pair[0] + "=" + pair[1]).collect(Collectors.joining("&"));
    }
}
