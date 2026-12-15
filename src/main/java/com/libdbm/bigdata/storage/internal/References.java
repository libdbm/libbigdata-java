package com.libdbm.bigdata.storage.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Location;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * The parsing behind {@link Location}, in a given path style, and the {@code file:} URI helpers that table
 * metadata needs.
 */
public final class References {

    private static final Pattern SCHEME = Pattern.compile("[a-z][a-z0-9+.-]*");

    private References() {
    }

    /**
     * Parses {@code /abs/path}, {@code relative/path}, {@code file:///abs/path}, {@code s3://bucket/key} or
     * {@code mem://name/key}, with local paths in the style of {@code paths}.
     *
     * @param text  the location text
     * @param paths the local path style
     * @return the location, or an Err of kind INVALID for empty text, text holding a NUL, a bad scheme, a {@code file} URI naming a host,
     * an object-store URI without an authority or with one made only of dots, or a key with an empty, {@code .} or {@code ..} segment
     */
    public static Result<Location, ErrorDetails> parse(final String text, final Paths paths) {
        final var access = StorageInternals.access();
        if (text.isEmpty()) {
            return Result.fail(Kind.INVALID, "Empty location");
        }
        // A file system ends a path at a NUL, or refuses it.
        if (text.indexOf('\0') >= 0) {
            return Result.fail(Kind.INVALID, "A location cannot hold a NUL character");
        }
        final var index = text.indexOf("://");
        if (index < 0) {
            return Result.ok(access.location("file", "", paths.normalize(text)));
        }
        final var scheme = text.substring(0, index).toLowerCase(Locale.ROOT);
        if (!SCHEME.matcher(scheme).matches()) {
            return Result.fail(Kind.INVALID, "Invalid scheme in location \"" + text + "\"");
        }
        final var rest = text.substring(index + 3);
        final var slash = rest.indexOf('/');
        final var authority = slash < 0 ? rest : rest.substring(0, slash);
        final var path = slash < 0 ? "" : rest.substring(slash + 1);
        if (scheme.equals("file")) {
            if (!authority.isEmpty() && !authority.equals("localhost")) {
                return Result.fail(Kind.INVALID, "File location with a host: \"" + text + "\"");
            }
            // The same decoding resolve uses, so file:///C:/x is C:\x on Windows; not percent-decoded.
            final var local = filePath(text, false, paths).value().orElseThrow();
            return Result.ok(access.location("file", "", local));
        }
        if (authority.isEmpty()) {
            return Result.fail(Kind.INVALID, "Location without authority: \"" + text + "\"");
        }
        // "." or ".." as a path-style bucket would climb out of the endpoint's prefix.
        if (dots(authority)) {
            return Result.fail(Kind.INVALID, "Invalid authority in location \"" + text + "\"");
        }
        return key(path, text).map(key -> access.location(scheme, authority, key));
    }

    /**
     * Whether {@code name} is made only of dots, as {@code .} and {@code ..} are.
     *
     * @param name the name
     * @return whether it is non-empty and every character is a dot
     */
    public static boolean dots(final String name) {
        return !name.isEmpty() && name.chars().allMatch(c -> c == '.');
    }

    /**
     * {@code path} checked as an object key: one trailing {@code /} dropped, then no empty, {@code .} or {@code ..}
     * segments.
     *
     * @param path the key text
     * @param text the text to name in the error
     * @return the key, or an Err of kind INVALID for a bad segment
     */
    public static Result<String, ErrorDetails> key(final String path, final String text) {
        final var key = path.endsWith("/") ? path.substring(0, path.length() - 1) : path;
        if (key.isEmpty()) {
            return Result.ok(key);
        }
        for (final var segment : key.split("/", -1)) {
            if (segment.isEmpty() || segment.equals(".") || segment.equals("..")) {
                return Result.fail(Kind.INVALID, "Invalid segment in location \"" + text + "\"");
            }
        }
        return Result.ok(key);
    }

    /**
     * The {@code file:} URI that table metadata records for the absolute local {@code path}: {@code file://} plus the
     * path with {@code /} separators, so {@code /data/t} is {@code file:///data/t} and {@code C:\data\t} is
     * {@code file:///C:/data/t}. Not percent-encoded: Iceberg locations are literal, as Hadoop writes them.
     *
     * @param path  an absolute local path
     * @param paths the style {@code path} is written in
     * @return the URI text
     */
    public static String fileURI(final String path, final Paths paths) {
        final var forward = paths.style() == Paths.Style.WINDOWS ? path.replace('\\', '/') : path;
        return forward.startsWith("/") ? "file://" + forward : "file:///" + forward;
    }

    /**
     * The local path the {@code file:} URI {@code reference} names, in the style of {@code paths}, normalized.
     *
     * @param reference a {@code file:} URI in any form ({@code file:/x}, {@code file:///x},
     *                  {@code file://localhost/x})
     * @param encoded   whether to percent-decode the path
     * @param paths     the local path style
     * @return the path, empty for a URI naming another host, or an Err of kind CORRUPT for malformed
     * percent-encoding
     */
    public static Result<Optional<String>, ErrorDetails> filePath(final String reference, final boolean encoded,
            final Paths paths) {
        var rest = reference.substring(reference.indexOf(':') + 1);
        if (rest.startsWith("//")) {
            final var slash = rest.indexOf('/', 2);
            final var host = rest.substring(2, slash < 0 ? rest.length() : slash);
            if (!host.isEmpty() && !host.equals("localhost")) {
                return Result.ok(Optional.empty());
            }
            rest = slash < 0 ? "/" : rest.substring(slash);
        }
        // A drive path rides after the URI's root: /C:/x is C:\x.
        if (paths.style() == Paths.Style.WINDOWS && rest.length() >= 3 && rest.charAt(0) == '/'
                && letter(rest.charAt(1)) && rest.charAt(2) == ':') {
            rest = rest.substring(1);
        }
        if (!encoded) {
            return Result.ok(Optional.of(paths.normalize(rest)));
        }
        return decode(rest, reference).map(text -> Optional.of(paths.normalize(text)));
    }

    private static boolean letter(final char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
    }

    /**
     * {@code text} percent-decoded: {@code %XX} escapes are UTF-8 bytes, {@code +} is kept, and an unencoded non-ASCII
     * character beside an escape is kept as it is.
     *
     * @param text      the encoded text
     * @param reference the reference to name in the error
     * @return the decoded text, or an Err of kind CORRUPT for a truncated or non-hex escape, a lone surrogate, or
     * escapes that are not UTF-8
     */
    public static Result<String, ErrorDetails> decode(final String text, final String reference) {
        if (text.indexOf('%') < 0) {
            return Result.ok(text);
        }
        final var bytes = new ByteArrayOutputStream(text.length());
        for (var i = 0; i < text.length(); i++) {
            final var c = text.charAt(i);
            if (c > 127) {
                // An unencoded character, as Spark leaves non-ASCII ones in Delta paths: its own UTF-8 bytes.
                final var point = text.codePointAt(i);
                if (Character.isSurrogate(c) && Character.charCount(point) == 1) {
                    return malformed(reference);
                }
                bytes.writeBytes(Character.toString(point).getBytes(StandardCharsets.UTF_8));
                i += Character.charCount(point) - 1;
                continue;
            }
            if (c != '%') {
                bytes.write(c);
                continue;
            }
            if (i + 2 >= text.length()) {
                return malformed(reference);
            }
            final var high = Character.digit(text.charAt(i + 1), 16);
            final var low = Character.digit(text.charAt(i + 2), 16);
            if (high < 0 || low < 0) {
                return malformed(reference);
            }
            bytes.write(high * 16 + low);
            i += 2;
        }
        try {
            return Result.ok(StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes.toByteArray()))
                    .toString());
        } catch (final CharacterCodingException error) {
            return malformed(reference);
        }
    }

    private static <T> Result<T, ErrorDetails> malformed(final String reference) {
        return Result.fail(Kind.CORRUPT, "Malformed percent-encoding in the table path \"" + reference + "\"");
    }

    /**
     * The location the relative SQL path {@code text} names under {@code root}. Under a {@code file} root it is a
     * local path in the style of {@code paths}; under any other root it is an object key, {@code /}-separated in
     * every style, so {@code dir/x.parquet} names the same key on Windows as on POSIX.
     *
     * @param root  the location relative paths resolve under
     * @param text  a relative path
     * @param paths the local path style
     * @return the location, or an Err of kind INVALID for text that is not a valid location or a key that climbs out
     * of {@code root}
     */
    public static Result<Location, ErrorDetails> relative(final Location root, final String text, final Paths paths) {
        if (!root.scheme().equals("file")) {
            return root.child(Paths.POSIX.normalize(text));
        }
        final var parsed = parse(text, paths);
        if (!(parsed instanceof Ok<Location, ErrorDetails>(var location))) {
            return parsed;
        }
        return root.child(location.path());
    }
}
