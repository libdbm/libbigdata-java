package org.libdbm.bigdata.storage.s3.internal;

import org.libdbm.bigdata.storage.Location;

import java.util.Map;

/**
 * One S3 request as the storage asks for it, before it is signed and addressed.
 *
 * @param operation what the request is for, as failure messages name it ({@code open}, {@code list}, ...)
 * @param method    the HTTP method
 * @param location  the object, or the prefix of a listing, failures name
 * @param key       the object key the request addresses; empty for the bucket itself
 * @param query     the unencoded query parameters
 * @param headers   the headers to sign and send, lower-cased
 * @param body      the array holding the body; never copied
 * @param offset    where the body starts in {@code body}
 * @param count     how many bytes the body has
 * @param safe      whether the request may be repeated: a safe one is retried, and an unsafe one that fails in transport
 *                  is INDETERMINATE
 * @param limit     the most bytes the reply's body may hold ({@link Request#limit})
 */
public record Call(String operation, String method, Location location, String key, Map<String, String> query,
                   Map<String, String> headers, byte[] body, int offset, int count, boolean safe, int limit) {

    private static final byte[] EMPTY = new byte[0];

    /**
     * An unsafe request (never repeated, see {@link #idempotent()}) with no query, headers or body for the object at
     * {@code location}, whose reply may hold {@link Request#XML} bytes.
     *
     * @param operation what the request is for
     * @param method    the HTTP method
     * @param location  the object
     * @return the request
     */
    public static Call of(final String operation, final String method, final Location location) {
        return new Call(operation, method, location, location.path(), Map.of(), Map.of(), EMPTY, 0, 0, false,
                Request.XML);
    }

    /**
     * This request addressed to the bucket, as a listing is.
     *
     * @return the request
     */
    public Call bucket() {
        return new Call(operation, method, location, "", query, headers, body, offset, count, safe, limit);
    }

    /**
     * This request with {@code value} as its query.
     *
     * @param value the unencoded query parameters
     * @return the request
     */
    public Call query(final Map<String, String> value) {
        return new Call(operation, method, location, key, value, headers, body, offset, count, safe, limit);
    }

    /**
     * This request with {@code value} as its headers.
     *
     * @param value the lower-case headers
     * @return the request
     */
    public Call headers(final Map<String, String> value) {
        return new Call(operation, method, location, key, query, value, body, offset, count, safe, limit);
    }

    /**
     * This request with a body.
     *
     * @param bytes the array holding it
     * @param from  where it starts
     * @param size  how many bytes it has
     * @return the request
     */
    public Call body(final byte[] bytes, final int from, final int size) {
        return new Call(operation, method, location, key, query, headers, bytes, from, size, safe, limit);
    }

    /**
     * This request, safe to repeat: retried, and IO when it fails in transport.
     *
     * @return the request
     */
    public Call idempotent() {
        return new Call(operation, method, location, key, query, headers, body, offset, count, true, limit);
    }

    /**
     * This request with a reply of at most {@code value} bytes.
     *
     * @param value the most bytes the reply's body may hold
     * @return the request
     */
    public Call limit(final int value) {
        return new Call(operation, method, location, key, query, headers, body, offset, count, safe, value);
    }
}
