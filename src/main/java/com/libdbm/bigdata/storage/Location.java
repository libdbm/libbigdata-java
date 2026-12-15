package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.internal.Paths;
import com.libdbm.bigdata.storage.internal.References;
import com.libdbm.bigdata.storage.internal.StorageInternals;

import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * An immutable, parsed storage address: a {@link #scheme}, an {@link #authority} (bucket or store name) and a
 * {@link #path}. It has no filesystem access.
 *
 * <p>A {@code file} location's path is a normalized path in the host platform's style, absolute or relative. Any
 * other scheme's path is the object key: {@code /}-separated, without a leading or trailing {@code /}, and empty
 * for the root of the store. Object-store keys are literal, so {@code ..} has no parent meaning there; such
 * locations reject {@code .}, {@code ..} and empty segments rather than normalizing them, which keeps
 * {@link #contains} a pure prefix check.
 */
public final class Location {

    // A scheme is two or more characters, so a Windows drive (C:) is a path.
    private static final Pattern REFERENCE = Pattern.compile("^([a-zA-Z][a-zA-Z0-9+.-]+):");
    private static final Paths HOST = Paths.HOST;

    static {
        StorageInternals.install(new Installer());
    }

    private final String scheme;
    private final String authority;
    private final String path;

    Location(final String scheme, final String authority, final String path) {
        this.scheme = scheme;
        this.authority = authority;
        this.path = path;
    }

    /**
     * Parses {@code /abs/path}, {@code relative/path}, {@code file:///abs/path}, {@code s3://bucket/key} or
     * {@code mem://name/key}, with local paths in the host's style.
     *
     * @param text the location text
     * @return the location, or an Err of kind INVALID when {@code text} is not one of these
     */
    public static Result<Location, ErrorDetails> parse(final String text) {
        return References.parse(text, HOST);
    }

    /**
     * The local file location of {@code path}, absolute or relative, normalized. {@code path} is a filesystem path,
     * never a URI: use {@link #parse} for text that may name another scheme, or that comes from an untrusted source.
     * Throws {@link IllegalArgumentException} for an empty path, or one holding a NUL (which the file system would
     * refuse, or end the path at).
     *
     * @param path a local filesystem path
     * @return the {@code file} location
     */
    public static Location file(final String path) {
        if (path.isEmpty()) {
            throw new IllegalArgumentException("The path is empty");
        }
        if (path.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("The path holds a NUL character");
        }
        return new Location("file", "", HOST.normalize(path));
    }

    private static Result<String, ErrorDetails> decode(final String reference, final boolean encoded) {
        return encoded ? References.decode(reference, reference) : Result.ok(reference);
    }

    /**
     * {@code result}, with a failure restated as a corrupt table path.
     */
    private static Result<Location, ErrorDetails> table(final String reference,
            final Result<Location, ErrorDetails> result) {
        if (result instanceof Ok) {
            return result;
        }
        return Result.fail(Kind.CORRUPT,
                "Invalid table path \"" + reference + "\": " + result.error().message());
    }

    /**
     * The scheme this location is served by.
     *
     * @return the lower-case scheme ({@code file}, {@code s3}, {@code mem})
     */
    public String scheme() {
        return scheme;
    }

    /**
     * The bucket or store name.
     *
     * @return the authority; empty for a {@code file} location
     */
    public String authority() {
        return authority;
    }

    /**
     * The local path or object key.
     *
     * @return a normalized host path for {@code file}, otherwise the key, empty for the root of a store
     */
    public String path() {
        return path;
    }

    private boolean local() {
        return scheme.equals("file");
    }

    /**
     * The location of {@code name} (one or more {@code /}-separated segments) under this one.
     *
     * @param name a relative name
     * @return the child location, or an Err of kind INVALID for an absolute {@code name}, or one that is not a valid
     * key on an object store
     */
    public Result<Location, ErrorDetails> child(final String name) {
        if (name.startsWith("/") || (local() && HOST.isAbsolute(name))) {
            return Result.fail(Kind.INVALID, "Absolute child \"" + name + "\" of " + this);
        }
        if (local()) {
            return Result.ok(new Location(scheme, "", HOST.normalize(HOST.join(path, name))));
        }
        return References.key(name, name).map(key -> key.isEmpty() ? this
                : new Location(scheme, authority, path.isEmpty() ? key : path + "/" + key));
    }

    /**
     * The location a {@code reference} embedded in table metadata (a Delta {@code add} path, an Iceberg manifest
     * entry) names, with this location as the table root.
     *
     * <ul>
     *   <li>A {@code file:} URI in any form ({@code file:/x}, {@code file:///x}, {@code file://localhost/x}) is its
     *       path.</li>
     *   <li>Any other absolute URI ({@code s3://b/k}) is parsed as a location.</li>
     *   <li>An absolute path is a file location; a relative one is joined under this one.</li>
     *   <li>When {@code encoded} (Delta, whose spec defines the path as a URI), the reference is percent-decoded.
     *       Iceberg paths are locations, not encoded URIs: pass false.</li>
     * </ul>
     *
     * @param reference the path as the metadata wrote it
     * @param encoded   whether the reference is percent-encoded
     * @return the location, empty for a {@code file:} URI on another host (which nothing can address), or an Err of
     * kind DENIED for a relative reference that climbs out of an object-store root, or of kind CORRUPT for
     * malformed percent-encoding or a reference that is not a valid location
     */
    public Result<Optional<Location>, ErrorDetails> resolve(final String reference, final boolean encoded) {
        final var match = REFERENCE.matcher(reference);
        if (match.find()) {
            if (!match.group(1).equalsIgnoreCase("file")) {
                return decode(reference, encoded).then(text -> table(reference, Location.parse(text)))
                        .map(Optional::of);
            }
            return References.filePath(reference, encoded, HOST)
                    .map(local -> local.map(text -> new Location("file", "", text)));
        }
        final var decoded = decode(reference, encoded);
        if (!(decoded instanceof Ok<String, ErrorDetails>(var text))) {
            return decoded.cast();
        }
        if (local()) {
            final var joined = HOST.isAbsolute(text) ? text : HOST.join(path, text);
            return Result.ok(Optional.of(new Location("file", "", HOST.normalize(joined))));
        }
        if (Arrays.asList(text.split("/", -1)).contains("..")) {
            return Result.fail(Kind.DENIED, "Access denied: \"" + reference + "\" resolves outside \"" + this + "\"");
        }
        final var key = text.startsWith("/") ? text.substring(1) : text;
        return table(reference, child(key)).map(Optional::of);
    }

    /**
     * The {@code /}-separated path of {@code other} below this location.
     *
     * @param other the location to place
     * @return the relative path, empty text for this location itself, or empty when {@code other} is not within it
     */
    public Optional<String> within(final Location other) {
        if (!contains(other)) {
            return Optional.empty();
        }
        if (local()) {
            final var relative = HOST.relative(other.path, path).orElseThrow();
            return Optional.of(relative.equals(".") ? "" : String.join("/", HOST.split(relative)));
        }
        if (other.path.equals(path)) {
            return Optional.of("");
        }
        return Optional.of(path.isEmpty() ? other.path : other.path.substring(path.length() + 1));
    }

    /**
     * The enclosing location.
     *
     * @return the parent; the root of a store is its own parent
     */
    public Location parent() {
        if (local()) {
            return new Location(scheme, "", HOST.dirname(path));
        }
        final var index = path.lastIndexOf('/');
        return new Location(scheme, authority, index < 0 ? "" : path.substring(0, index));
    }

    /**
     * The last segment of the path.
     *
     * @return the name; empty for the root of a store
     */
    public String name() {
        return local() ? HOST.basename(path) : path.substring(path.lastIndexOf('/') + 1);
    }

    /**
     * The {@link #name} without its extension: the default table name of a file ({@code /data/sales.csv} is
     * {@code sales}, {@code a/foo.bar.csv} is {@code foo.bar}).
     *
     * @return the stem
     */
    public String stem() {
        return HOST.stem(name());
    }

    /**
     * Whether {@code other} is this location or lies under it, on the same scheme and authority.
     *
     * @param other the location to test
     * @return true when {@code other} is this location or below it
     */
    public boolean contains(final Location other) {
        if (!other.scheme.equals(scheme) || !other.authority.equals(authority)) {
            return false;
        }
        if (local()) {
            return HOST.same(path, other.path) || HOST.isWithin(path, other.path);
        }
        return path.isEmpty() || other.path.equals(path) || other.path.startsWith(path + "/");
    }

    @Override
    public boolean equals(final Object other) {
        return other instanceof Location location && location.scheme.equals(scheme)
                && location.authority.equals(authority) && location.path.equals(path);
    }

    @Override
    public int hashCode() {
        return Objects.hash(scheme, authority, path);
    }

    /**
     * The location as text that {@link #parse} reads back.
     *
     * @return the path for a {@code file} location, otherwise {@code scheme://authority} plus {@code /key}
     */
    @Override
    public String toString() {
        if (local()) {
            return path;
        }
        return path.isEmpty() ? scheme + "://" + authority : scheme + "://" + authority + "/" + path;
    }
}
