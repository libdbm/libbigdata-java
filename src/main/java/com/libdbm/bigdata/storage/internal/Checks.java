package com.libdbm.bigdata.storage.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

/**
 * The argument checks every {@link Storage} makes: the location's scheme and a read's range.
 */
public final class Checks {

    private Checks() {
    }

    /**
     * The failure for a location {@code storage} does not serve.
     *
     * @param <T>      the value type of the result
     * @param storage  the storage asked
     * @param location the location it was given
     * @return an Err of kind INVALID when {@code location}'s scheme is not {@code storage}'s, or null when it is
     */
    public static <T> Result<T, ErrorDetails> scheme(final Storage storage, final Location location) {
        return location.scheme().equals(storage.scheme()) ? null
                : Result.fail(Kind.INVALID,
                        "Location " + location + " is not served by " + storage.scheme() + " storage");
    }

    /**
     * The failure for a read that {@code Input.read} refuses.
     *
     * @param <T>    the value type of the result
     * @param offset where the read starts
     * @param count  how many bytes it asks for
     * @param length the object's size
     * @return an Err of kind INVALID for a negative {@code offset} or {@code count}, or an {@code offset} past
     * {@code length}; null for a read that may proceed
     */
    public static <T> Result<T, ErrorDetails> range(final long offset, final int count, final long length) {
        return offset < 0 || count < 0 || offset > length
                ? Result.fail(Kind.INVALID,
                        "Read of " + count + " bytes at " + offset + " is outside [0, " + length + "]")
                : null;
    }
}
