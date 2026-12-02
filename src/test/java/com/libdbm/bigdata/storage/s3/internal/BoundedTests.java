package com.libdbm.bigdata.storage.s3.internal;

import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A reply's body is allocated at its stated {@code Content-Length} only once its bytes arrive,
 * so a reply stating the caller's whole bound and sending nothing allocates nothing.
 */
class BoundedTests {

    private static final int BOUND = 64 << 20;

    /**
     * A reply of status 200 stating {@code length}.
     */
    private static HTTPTransport.Bounded bounded(final long length) {
        final var request = new Request("GET", URI.create("http://store.test/b/k"), Map.of(), null, 0, 0, BOUND);
        final var headers = HttpHeaders.of(Map.of("content-length", List.of(Long.toString(length))), (a, b) -> true);
        final var info = new HttpResponse.ResponseInfo() {
            @Override
            public int statusCode() {
                return 200;
            }

            @Override
            public HttpHeaders headers() {
                return headers;
            }

            @Override
            public HttpClient.Version version() {
                return HttpClient.Version.HTTP_1_1;
            }
        };
        final var body = new HTTPTransport.Bounded(request, info, new AtomicLong());
        body.onSubscribe(new Flow.Subscription() {
            @Override
            public void request(final long n) {
            }

            @Override
            public void cancel() {
            }
        });
        return body;
    }

    @Test
    void testAStatedLengthIsNotAllocatedBeforeItsBytesArrive() throws Exception {
        final var body = bounded(BOUND);
        assertEquals(0, body.capacity());
        body.onComplete();
        assertArrayEquals(new byte[0], body.getBody().toCompletableFuture().get());
    }

    @Test
    void testAStatedLengthIsAllocatedOnceWhenItsBytesArrive() throws Exception {
        final var body = bounded(5);
        body.onNext(List.of(ByteBuffer.wrap(new byte[]{1, 2})));
        assertEquals(5, body.capacity());
        body.onNext(List.of(ByteBuffer.wrap(new byte[]{3, 4, 5})));
        body.onComplete();
        assertArrayEquals(new byte[]{1, 2, 3, 4, 5}, body.getBody().toCompletableFuture().get());
    }
}
