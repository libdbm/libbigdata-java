package org.libdbm.bigdata.storage.s3.internal;

import java.net.URI;
import java.util.Map;

/**
 * One HTTP request as a {@link Transport} sends it.
 *
 * @param method  the HTTP method
 * @param uri     the request URI, already escaped
 * @param headers the headers to send, lower-cased, without {@code host} (the URI's authority is the host)
 * @param body    the array holding the body; never copied
 * @param offset  where the body starts in {@code body}
 * @param count   how many bytes the body has
 * @param limit   the most bytes the reply's body may hold; a transport ends the exchange past it
 */
public record Request(String method, URI uri, Map<String, String> headers, byte[] body, int offset, int count,
                      int limit) {

    /**
     * The most bytes an XML reply, or an error reply, may hold: 1 MiB.
     */
    public static final int XML = 1 << 20;

    /**
     * The most bytes the body of a reply of {@code status} may hold: {@link #limit} for a success, and for an error
     * at least {@link #XML}, so a ranged read's error reply is read whole.
     *
     * @param status the reply's status
     * @return the most bytes
     */
    public int bound(final int status) {
        return status / 100 == 2 ? limit : Math.max(limit, XML);
    }

    /**
     * The value of a header.
     *
     * @param name the lower-case header name
     * @return its value, or null when it is not sent
     */
    public String header(final String name) {
        return headers.get(name);
    }
}
