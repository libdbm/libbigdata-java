package com.libdbm.bigdata.storage.s3.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Durations;
import com.libdbm.bigdata.storage.s3.S3Options;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The {@link Transport} over {@code java.net.http}: one {@link HttpClient}, pinned to HTTP/1.1 (S3 speaks no HTTP/2,
 * and an {@code h2c} upgrade over plain http confuses some stores), which keeps its connections alive between
 * requests and gives a connection {@link #CONNECT} to open. A reply's body is counted as it arrives, and the exchange
 * is ended once it passes the request's limit, so a server that ignores {@code Range} never sends a whole object into
 * the heap; it is assembled into one array as it arrives. An exchange that makes no progress for the idle bound (no
 * headers, and no byte of the request's body or the reply's) is ended, which closes its connection.
 */
public final class HTTPTransport implements Transport {

    /**
     * How long a connection may take to open.
     */
    private static final Duration CONNECT = Duration.ofSeconds(10);

    /**
     * The first array a body of no stated length is assembled into.
     */
    private static final int START = 8 << 10;

    // No redirect is followed, so a signed request's Authorization goes to no other host (the JDK's default, stated).
    private final HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(CONNECT).followRedirects(HttpClient.Redirect.NEVER).build();
    private final Duration idle;

    /**
     * A transport with a client of its own and the default idle bound, {@code S3Options.defaults().idle()}.
     */
    public HTTPTransport() {
        this(S3Options.defaults().idle());
    }

    /**
     * A transport with a client of its own.
     *
     * @param idle how long an exchange may go without progress
     */
    public HTTPTransport(final Duration idle) {
        this.idle = idle;
    }

    private static Reply reply(final HttpResponse<byte[]> response) {
        final var headers = new HashMap<String, String>();
        response.headers().map().forEach((name, values) -> {
            if (!values.isEmpty()) {
                headers.putIfAbsent(name.toLowerCase(Locale.ROOT), values.getFirst());
            }
        });
        return new Reply(response.statusCode(), headers, response.body() == null ? new byte[0] : response.body());
    }

    private static String reason(final Throwable error) {
        return error.getMessage() == null ? error.getClass().getSimpleName() : error.getMessage();
    }

    @Override
    public Result<Reply, ErrorDetails> send(final Request request, final Duration timeout) {
        final var deadline = System.nanoTime() + Durations.nanos(timeout);
        // When the exchange last made progress: sent, its headers or a byte of a body.
        final var progress = new AtomicLong(System.nanoTime());
        final var builder = HttpRequest.newBuilder(request.uri()).timeout(timeout);
        request.headers().forEach(builder::header);
        builder.method(request.method(), request.count() == 0 && !"PUT".equals(request.method())
                && !"POST".equals(request.method()) ? HttpRequest.BodyPublishers.noBody()
                        : new Counted(HttpRequest.BodyPublishers.ofByteArray(request.body(), request.offset(),
                                request.count()), progress));
        // The request's own timeout stops at the headers; one deadline covers the whole exchange, so the exchange
        // is cancelled when it passes, or when it makes no progress for the idle bound, and a body too slow to arrive
        // stops arriving.
        final var future = client.sendAsync(builder.build(), info -> {
            progress.set(System.nanoTime());
            return new Bounded(request, info, progress);
        });
        try {
            while (true) {
                final var now = System.nanoTime();
                final var wait = Math.min(deadline - now, progress.get() - now + Durations.nanos(idle));
                if (wait <= 0) {
                    future.cancel(true);
                    return Result.fail(Kind.TIMEOUT, deadline - now <= 0 ? "timed out"
                            : "timed out: nothing sent or received for " + idle);
                }
                try {
                    return Result.ok(reply(future.get(wait, TimeUnit.NANOSECONDS)));
                } catch (final TimeoutException waited) {
                    // Progress may have been made meanwhile; the bounds are checked again.
                }
            }
        } catch (final ExecutionException error) {
            final var cause = error.getCause() == null ? error : error.getCause();
            if (cause instanceof Over over) {
                return Transport.over(request, over.status);
            }
            return cause instanceof HttpTimeoutException ? Result.fail(Kind.TIMEOUT, "timed out", cause)
                    : Result.fail(Kind.IO, reason(cause), cause);
        } catch (final InterruptedException error) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            return Result.fail(Kind.IO, "interrupted", error);
        }
    }

    /**
     * Closes the client, waiting for the exchanges in flight to end; idempotent.
     */
    @Override
    public void close() {
        client.close();
    }

    /**
     * A body past its bound, of a reply of {@code status}.
     */
    private static final class Over extends IOException {

        private static final long serialVersionUID = 1L;

        private final int status;

        Over(final int status) {
            super("reply body past its bound");
            this.status = status;
        }
    }

    /**
     * A request body's publisher that marks progress as each of its buffers is taken to be sent.
     */
    private record Counted(HttpRequest.BodyPublisher publisher, AtomicLong progress)
            implements
                HttpRequest.BodyPublisher {

        @Override
        public long contentLength() {
            return publisher.contentLength();
        }

        @Override
        public void subscribe(final Flow.Subscriber<? super ByteBuffer> subscriber) {
            publisher.subscribe(new Flow.Subscriber<ByteBuffer>() {
                @Override
                public void onSubscribe(final Flow.Subscription subscription) {
                    subscriber.onSubscribe(subscription);
                }

                @Override
                public void onNext(final ByteBuffer item) {
                    progress.set(System.nanoTime());
                    subscriber.onNext(item);
                }

                @Override
                public void onError(final Throwable error) {
                    subscriber.onError(error);
                }

                @Override
                public void onComplete() {
                    subscriber.onComplete();
                }
            });
        }
    }

    /**
     * Assembles a body of at most {@link Request#bound} bytes into one array as it arrives, sized by its
     * {@code Content-Length} when it states one, so a body is held once, never as its buffers and its array at once.
     * The array is allocated when the first bytes arrive, so a reply that states a length and sends nothing
     * allocates nothing;
     * one byte more cancels the subscription, which closes the connection, and fails the body with {@link Over}. Each
     * buffer marks progress.
     */
    static final class Bounded implements HttpResponse.BodySubscriber<byte[]> {

        private final int status;
        private final int limit;
        private final AtomicLong progress;
        private final CompletableFuture<byte[]> body = new CompletableFuture<>();
        // The stated length, or -1; the array, once the first bytes arrive.
        private final long stated;
        private Flow.Subscription subscription;
        private byte[] out;
        private int count;

        Bounded(final Request request, final HttpResponse.ResponseInfo info, final AtomicLong progress) {
            this.status = info.statusCode();
            this.limit = request.bound(status);
            this.progress = progress;
            this.stated = info.headers().firstValueAsLong("content-length").orElse(-1);
        }

        /**
         * The bytes the body's array holds now, allocated or not: for a test.
         */
        int capacity() {
            return out == null ? 0 : out.length;
        }

        @Override
        public CompletionStage<byte[]> getBody() {
            return body;
        }

        @Override
        public void onSubscribe(final Flow.Subscription value) {
            subscription = value;
            value.request(Long.MAX_VALUE);
        }

        @Override
        public void onNext(final List<ByteBuffer> items) {
            if (body.isDone()) {
                return;
            }
            progress.set(System.nanoTime());
            if (out == null) {
                out = new byte[(int) (stated >= 0 && stated <= limit ? stated : Math.min(limit, START))];
            }
            for (final var item : items) {
                final var size = item.remaining();
                if ((long) count + size > limit) {
                    out = null;
                    subscription.cancel();
                    body.completeExceptionally(new Over(status));
                    return;
                }
                if (count + size > out.length) {
                    out = Arrays.copyOf(out, (int) Math.min(limit, Math.max(count + size, 2L * out.length)));
                }
                item.get(out, count, size);
                count += size;
            }
        }

        @Override
        public void onError(final Throwable error) {
            out = null;
            body.completeExceptionally(error);
        }

        @Override
        public void onComplete() {
            body.complete(out == null ? new byte[0] : count == out.length ? out : Arrays.copyOf(out, count));
            out = null;
        }
    }
}
