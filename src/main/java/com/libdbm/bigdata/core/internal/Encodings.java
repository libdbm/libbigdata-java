package com.libdbm.bigdata.core.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Character encodings and strict UTF-8 validation.
 */
public final class Encodings {

    /**
     * The encodings a name may give, by their IANA names and aliases, lower case: UTF-8, ISO-8859-1 and US-ASCII
     * only.
     */
    private static final Map<String, Charset> NAMES = names();

    private Encodings() {
    }

    private static Map<String, Charset> names() {
        final var names = new HashMap<String, Charset>();
        for (final var name : List.of("utf-8", "csutf8")) {
            names.put(name, StandardCharsets.UTF_8);
        }
        for (final var name : List.of("iso-8859-1", "iso_8859-1:1987", "iso-ir-100", "iso_8859-1", "latin1", "l1",
                "ibm819", "cp819", "csisolatin1")) {
            names.put(name, StandardCharsets.ISO_8859_1);
        }
        for (final var name : List.of("us-ascii", "iso-ir-6", "ansi_x3.4-1968", "ansi_x3.4-1986", "iso_646.irv:1991",
                "iso646-us", "us", "ibm367", "cp367", "csascii", "ascii")) {
            names.put(name, StandardCharsets.US_ASCII);
        }
        return Map.copyOf(names);
    }

    /**
     * The character encoding {@code name} names, or {@link Kind#INVALID} for any other name rather than a silent fall
     * back to UTF-8, which would produce mojibake on read or write bytes in another encoding than asked for. It knows
     * UTF-8, ISO-8859-1 and US-ASCII under their IANA names and aliases, in any case ({@code UTF-8}, {@code latin1},
     * {@code ascii}); {@code utf8} and {@code utf-16} are unknown. A null or empty name means UTF-8.
     *
     * @param name the encoding's name, or null
     * @return the charset, or an Err of kind INVALID for a name not among them
     */
    public static Result<Charset, ErrorDetails> resolve(final String name) {
        if (name == null || name.isEmpty()) {
            return Result.ok(StandardCharsets.UTF_8);
        }
        final var charset = NAMES.get(name.toLowerCase(Locale.ROOT));
        return charset == null ? Result.fail(Kind.INVALID, "Unknown character encoding: " + name)
                : Result.ok(charset);
    }

    /**
     * The index in {@code text} of its first UTF-16 surrogate without its pair, which UTF-8 cannot represent.
     *
     * @param text the text
     * @return the index, or -1 when every surrogate is paired
     */
    public static int unpaired(final String text) {
        for (var i = 0; i < text.length(); i++) {
            final var unit = text.charAt(i);
            if (Character.isHighSurrogate(unit) && i + 1 < text.length()
                    && Character.isLowSurrogate(text.charAt(i + 1))) {
                i++;
            } else if (Character.isSurrogate(unit)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Ok unless text nested in a value of {@code table} holds an unpaired UTF-16 surrogate: then {@link Kind#INVALID}
     * naming the column and the row, with the message a string column gives when it is built. A writer checks a table
     * with it, so no text is silently changed. A string column refuses such text when it is built, so only
     * nested columns are read.
     *
     * @param table the table to write
     * @return Ok, or INVALID
     */
    public static Result<Void, ErrorDetails> paired(final Table table) {
        for (var c = 0; c < table.width(); c++) {
            final var column = table.column(c);
            if (!column.type().nested()) {
                continue;
            }
            for (var i = 0; i < column.size(); i++) {
                if (!paired(column.value(i))) {
                    return Result.fail(Kind.INVALID, "Column \"" + column.name() + "\" value at index " + i
                            + " holds an unpaired UTF-16 surrogate, which UTF-8 cannot represent");
                }
            }
        }
        return Result.ok(null);
    }

    /**
     * Whether every text in {@code value}, a value or a list or map of values at any depth, is well-formed.
     */
    private static boolean paired(final Object value) {
        return switch (value) {
            case String text -> unpaired(text) < 0;
            case List<?> list -> list.stream().allMatch(Encodings::paired);
            case Map<?, ?> map -> map.entrySet().stream()
                    .allMatch(entry -> paired(entry.getKey()) && paired(entry.getValue()));
            case null, default -> true;
        };
    }

    /**
     * Whether {@code bytes[start, end)} is well-formed UTF-8, the bytes a strict decoder accepts: no overlong forms,
     * surrogates or code points past U+10FFFF. Checks without making a {@link String}.
     */
    public static boolean valid(final byte[] bytes, final int start, final int end) {
        var i = start;
        while (i < end) {
            final var lead = bytes[i] & 0xff;
            if (lead < 0x80) {
                i++;
                continue;
            }
            final int size;
            var low = 0x80;
            var high = 0xbf;
            if (lead >= 0xc2 && lead <= 0xdf) {
                size = 2;
            } else if (lead >= 0xe0 && lead <= 0xef) {
                size = 3;
                if (lead == 0xe0) {
                    low = 0xa0;
                }
                if (lead == 0xed) {
                    high = 0x9f;
                }
            } else if (lead >= 0xf0 && lead <= 0xf4) {
                size = 4;
                if (lead == 0xf0) {
                    low = 0x90;
                }
                if (lead == 0xf4) {
                    high = 0x8f;
                }
            } else {
                return false;
            }
            if (i + size > end) {
                return false;
            }
            final var second = bytes[i + 1] & 0xff;
            if (second < low || second > high) {
                return false;
            }
            for (var k = 2; k < size; k++) {
                final var next = bytes[i + k] & 0xff;
                if (next < 0x80 || next > 0xbf) {
                    return false;
                }
            }
            i += size;
        }
        return true;
    }
}
