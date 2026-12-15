package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.internal.Prepares;

import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * What every format reader, format writer and commit protocol reads and writes through. An implementation serves one
 * {@link #scheme}; a {@link Location} with another scheme is {@link Kind#INVALID}. Implementations are safe to use
 * from several threads.
 *
 * <p>There is deliberately no {@code rename}, {@code exists}, {@code lock} or directory creation: object stores
 * cannot rename or lock, {@link #stat} answers existence, and {@link #create} creates parents implicitly.
 */
public interface Storage {

    /**
     * {@code location} as a table rooted at {@code root} in {@code storage} may read it, for metadata that names its
     * own files.
     *
     * <p>Without {@code external}, {@code location} must lie within {@code root} under {@code storage}'s resolution
     * rules ({@link #confine}); anything else, a location on another storage included, is denied. With
     * {@code external}, any location on {@code storage} is returned as it is, and one on another storage is
     * unsupported: there is nothing to read it with.
     *
     * @param storage  the table's storage
     * @param root     the table's root
     * @param location the location the metadata names; null for one nothing can address (see
     *                 {@link Location#resolve}), which is treated as being on another storage
     * @param label    how the metadata wrote the location, for the error
     * @param external whether locations outside {@code root} are permitted
     * @return the location to read, or an Err of kind DENIED or UNSUPPORTED as above
     */
    static Result<Location, ErrorDetails> confined(final Storage storage, final Location root,
            final Location location, final String label, final boolean external) {
        final var local = location != null && location.scheme().equals(root.scheme())
                && location.authority().equals(root.authority());
        if (!local) {
            return external
                    ? Result.fail(Kind.UNSUPPORTED,
                            "No storage for \"" + label + "\" (the table is on " + root.scheme() + ")")
                    : Result.fail(Kind.DENIED, "Access denied: \"" + label + "\" resolves outside \"" + root
                            + "\" (pass allowExternalPaths to permit external locations)");
        }
        if (external) {
            return Result.ok(location);
        }
        return storage.confine(root, location);
    }

    /**
     * The scheme this storage serves.
     *
     * @return the scheme ({@code file}, {@code mem}, {@code s3})
     */
    String scheme();

    /**
     * A random-access read handle on the object at {@code location}.
     *
     * @param location the object to read
     * @return the handle, or an Err of kind MISSING when the object is absent
     */
    Result<Input, ErrorDetails> open(Location location);

    /**
     * A streaming write that replaces any existing object. Nothing is visible at {@code location} until
     * {@link Output#commit} returns Ok; a failed or abandoned write leaves any previous object intact.
     *
     * @param location the object to write
     * @return the write handle
     */
    Result<Output, ErrorDetails> create(Location location);

    /**
     * Creates {@code location} holding {@code bytes} only if it does not exist.
     *
     * @param location the object to create
     * @param bytes    its content
     * @return Ok when created, visible and durable; an Err of kind CONFLICT when it already existed and nothing was
     * written; or of kind INDETERMINATE when the outcome is unknown, so the caller inspects rather than
     * retries
     */
    Result<Void, ErrorDetails> publish(Location location, byte[] bytes);

    /**
     * The entries under {@code prefix}. A missing prefix lists nothing. The stream is lazy; close it to release what
     * it holds.
     *
     * @param prefix    the directory or key prefix to list
     * @param recursive false for the direct children, with common prefixes reported as directories; true for every
     *                  object below {@code prefix} and no directories
     * @return the entries, in no promised order; a failure ends the stream with an Err
     */
    Stream<Result<Entry, ErrorDetails>> list(Location prefix, boolean recursive);

    /**
     * The direct children of {@code prefix}, as {@link #list(Location, boolean)} without recursion.
     *
     * @param prefix the directory or key prefix to list
     * @return the entries; a failure ends the stream with an Err
     */
    default Stream<Result<Entry, ErrorDetails>> list(final Location prefix) {
        return list(prefix, false);
    }

    /**
     * The entry at {@code location}.
     *
     * @param location the object to look up
     * @return the entry, or empty when the object is absent
     */
    Result<Optional<Entry>, ErrorDetails> stat(Location location);

    /**
     * Removes {@code location}.
     *
     * @param location the object to remove
     * @return Ok when it is removed, or was already absent
     */
    Result<Void, ErrorDetails> delete(Location location);

    /**
     * {@code location} if it lies within {@code root} under this storage's resolution rules.
     *
     * @param root     the location reads must stay within
     * @param location the location to check
     * @return the location as checked (canonical for a local file), or an Err of kind DENIED when it lies outside
     * {@code root}
     */
    Result<Location, ErrorDetails> confine(Location root, Location location);

    /**
     * Stages a write of {@code location} for transaction {@code id}: nothing is visible at {@code location} until the
     * {@link Prepared} that {@link Pending#stage} gives commits. The staged object is {@code .<name>.<id>.staged}
     * beside {@code location}, which a leading dot keeps out of Delta, Iceberg, Spark and dataset listings.
     *
     * <p>By default the commit moves the staged object through {@link #create} (a replace) or {@link #publish} (an
     * exclusive create); a storage with a cheaper move overrides this and {@link #resume}.
     *
     * @param location  the write's target
     * @param id        the transaction: letters, digits, {@code -} and {@code _}
     * @param exclusive whether the commit creates {@code location} only if it does not exist, as {@link #publish}
     *                  does, reading the staged content into memory to do so; otherwise it replaces it whole
     * @return the pending write, or an Err of kind INVALID for an id that is no name
     */
    default Result<Pending, ErrorDetails> prepare(final Location location, final String id, final boolean exclusive) {
        return Prepares.prepare(this, location, id, exclusive, Prepares.copier(this));
    }

    /**
     * The {@link Prepared} write {@code token} stands for ({@link Prepared#token}), on this storage, after a restart.
     *
     * @param token the token
     * @return the write, or an Err of kind INVALID for a token of another storage, or none
     */
    default Result<Prepared, ErrorDetails> resume(final Map<String, Object> token) {
        return Prepares.resume(this, token, Prepares.copier(this));
    }
}
