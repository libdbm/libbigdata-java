package com.libdbm.bigdata.storage.s3;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.s3.internal.Reply;
import com.libdbm.bigdata.storage.s3.internal.Request;
import com.libdbm.bigdata.storage.s3.internal.Transport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Locale;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static com.libdbm.bigdata.storage.s3.FakeS3.at;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Each attempt bounded by its progress, the requests in flight
 * bounded, the storage closed, and a ranged read assembled as it arrives; against a loopback socket through the real
 * transport.
 */
class AttemptTests {

    private final AtomicInteger requests = new AtomicInteger();
    private final AtomicInteger open = new AtomicInteger();
    private final AtomicInteger most = new AtomicInteger();
    private ServerSocket server;

    private static String head(final InputStream in) throws IOException {
        final var text = new StringBuilder();
        for (int code = in.read(); code >= 0; code = in.read()) {
            text.append((char) code);
            if (text.length() >= 4 && text.substring(text.length() - 4).equals("\r\n\r\n")) {
                return text.toString().toLowerCase(Locale.ROOT);
            }
        }
        return null;
    }

    /**
     * A {@code HEAD}'s answer: an object of 5 bytes.
     */
    private static boolean found(final OutputStream out) throws IOException {
        out.write(("HTTP/1.1 200 OK\r\nContent-Length: 5\r\nETag: \"x\"\r\n"
                + "Last-Modified: Mon, 01 Jan 2024 00:00:00 GMT\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
        return true;
    }

    @BeforeEach
    void setup() throws IOException {
        server = new ServerSocket(0, 1000, InetAddress.getLoopbackAddress());
    }

    @AfterEach
    void teardown() throws IOException {
        server.close();
    }

    /**
     * Serves every connection with {@code handler}, counting the connections open at once.
     */
    private void serve(final Handler handler) {
        Thread.ofPlatform().daemon().start(() -> {
            while (!server.isClosed()) {
                try {
                    final var socket = server.accept();
                    most.accumulateAndGet(open.incrementAndGet(), Math::max);
                    Thread.ofVirtual().start(() -> connection(socket, handler));
                } catch (final IOException closed) {
                    return;
                }
            }
        });
    }

    private void connection(final Socket socket, final Handler handler) {
        try (socket; var in = socket.getInputStream(); var out = socket.getOutputStream()) {
            for (var head = head(in); head != null; head = head(in)) {
                if (!handler.answer(requests.getAndIncrement(), head, out)) {
                    return;
                }
                out.flush();
            }
        } catch (final IOException | InterruptedException gone) {
            // the client went
        } finally {
            open.decrementAndGet();
        }
    }

    /**
     * The options for a storage on the server.
     */
    private S3Options.Builder options() {
        return S3Options.builder().region("us-east-1").credentials(new Credentials("AKID", "TOPSECRET"))
                .endpoint(URI.create("http://127.0.0.1:" + server.getLocalPort())).path(true);
    }

    /**
     * A request the server never answers ends once nothing arrives for {@code idle}, and is retried
     * on a new connection, which the server answers.
     */
    @Test
    @Timeout(20)
    void testAStalledAttemptEndsAtItsIdleBoundAndIsRetried() {
        serve((index, head, out) -> {
            if (index == 0) {
                Thread.sleep(30_000);
                return false;
            }
            return found(out);
        });
        final var storage = new S3Storage(options().retries(3).timeout(Duration.ofSeconds(10))
                .idle(Duration.ofMillis(500)).build());
        final var start = System.nanoTime();
        assertEquals(5, ok(storage.stat(at("k"))).orElseThrow().size());
        assertTrue(System.nanoTime() - start < 3_000_000_000L, () -> (System.nanoTime() - start) + " ns");
        assertEquals(2, requests.get());
    }

    /**
     * A reply whose headers come after more than 10 s, as SeaweedFS answers the last of 20 racing conditional PUTs,
     * is within the default idle bound of 30 s. Takes 11 s.
     */
    @Test
    @Timeout(40)
    void testAReplyLaterThanTenSecondsIsWithinTheDefaultIdleBound() {
        serve((index, head, out) -> {
            Thread.sleep(11_000);
            return found(out);
        });
        final var storage = new S3Storage(options().retries(0).build());
        final var start = System.nanoTime();
        assertEquals(5, ok(storage.stat(at("k"))).orElseThrow().size());
        final var took = System.nanoTime() - start;
        assertTrue(took > 10_500_000_000L, () -> took + " ns");
        assertEquals(1, requests.get());
    }

    /**
     * A reply that never comes ends the attempt at the idle bound.
     */
    @Test
    @Timeout(20)
    void testAReplyThatNeverComesEndsAtTheIdleBound() {
        serve((index, head, out) -> {
            Thread.sleep(30_000);
            return false;
        });
        final var storage = new S3Storage(options().retries(0).timeout(Duration.ofSeconds(10))
                .idle(Duration.ofMillis(500)).build());
        final var start = System.nanoTime();
        failsWith(storage.stat(at("k")), Kind.IO, "timed out");
        final var took = System.nanoTime() - start;
        assertTrue(took < 3_000_000_000L, () -> took + " ns");
        assertEquals(1, requests.get());
    }

    /**
     * A body that stops arriving ends at the idle bound, while one that keeps arriving goes on.
     */
    @Test
    @Timeout(20)
    void testABodyThatStopsArrivingEndsAtItsIdleBound() {
        serve((index, head, out) -> {
            if (head.contains("range: bytes=-")) {
                out.write(("HTTP/1.1 206 Partial Content\r\nContent-Length: 10\r\nContent-Range: bytes"
                        + " 1999990-1999999/2000000\r\nETag: \"t\"\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                out.write(new byte[10]);
                return true;
            }
            out.write("HTTP/1.1 206 Partial Content\r\nContent-Length: 1999990\r\n\r\n"
                    .getBytes(StandardCharsets.US_ASCII));
            // A kilobyte each 100 ms for a second, then nothing.
            for (var i = 0; i < 10; i++) {
                out.write(new byte[1 << 10]);
                out.flush();
                Thread.sleep(100);
            }
            Thread.sleep(30_000);
            return false;
        });
        final var storage = new S3Storage(options().retries(0).timeout(Duration.ofSeconds(15))
                .idle(Duration.ofMillis(400)).build());
        final var input = ok(storage.open(at("k")));
        final var start = System.nanoTime();
        failsWith(input.read(0, 1_999_990), Kind.IO, "timed out");
        final var took = System.nanoTime() - start;
        assertTrue(took > 1_000_000_000L && took < 3_000_000_000L, () -> took + " ns");
    }

    /**
     * 400 parallel stats open at most the 64 connections a storage allows by default.
     */
    @Test
    @Timeout(60)
    void testTheRequestsInFlightAreBounded() {
        serve((index, head, out) -> {
            Thread.sleep(300);
            return found(out);
        });
        final var storage = new S3Storage(options().retries(0).timeout(Duration.ofSeconds(30)).build());
        final var failed = new AtomicInteger();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (var i = 0; i < 400; i++) {
                final var key = "k" + i;
                pool.submit(() -> {
                    if (!storage.stat(at(key)).ok()) {
                        failed.incrementAndGet();
                    }
                });
            }
        }
        assertEquals(0, failed.get());
        assertTrue(most.get() <= 64, () -> most.get() + " connections at once");
    }

    /**
     * The wait for a connection counts in the request's deadline: with one connection held by a request whose
     * transport ignores its deadline, another request times out waiting and is never sent.
     */
    @Test
    @Timeout(20)
    void testTheWaitForAConnectionIsInsideTheDeadline() throws InterruptedException {
        final Transport held = (request, timeout) -> {
            requests.incrementAndGet();
            try {
                Thread.sleep(2000);
            } catch (final InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            return FakeS3.reply(404, "");
        };
        final var storage = new S3Storage(options().retries(0).timeout(Duration.ofMillis(500)).connections(1).build(),
                held);
        final var first = Thread.ofVirtual().start(() -> storage.stat(at("a")));
        Thread.sleep(100);
        final var start = System.nanoTime();
        failsWith(storage.stat(at("b")), Kind.IO, "timed out");
        final var took = System.nanoTime() - start;
        assertTrue(took > 300_000_000L && took < 1_500_000_000L, () -> took + " ns");
        first.join();
        assertEquals(1, requests.get());
    }

    /**
     * Closing a storage closes its transport once, and every later call is INVALID.
     */
    @Test
    void testAClosedStorageClosesItsTransportAndRefusesCalls() {
        final var closes = new AtomicInteger();
        final var transport = new Transport() {
            @Override
            public Result<Reply, ErrorDetails> send(final Request request, final Duration timeout) {
                return FakeS3.reply(404, "");
            }

            @Override
            public void close() {
                closes.incrementAndGet();
            }
        };
        final var storage = new S3Storage(options().build(), transport);
        ok(storage.stat(at("k")));
        storage.close();
        storage.close();
        assertEquals(1, closes.get());
        failsWith(storage.stat(at("k")), Kind.INVALID, "Use after close: s3://bucket/k");
        failsWith(storage.open(at("k")), Kind.INVALID, "Use after close");
        failsWith(storage.publish(at("k"), new byte[1]), Kind.INVALID, "Use after close");
    }

    /**
     * A ranged read is assembled into one array as its bytes arrive, so 48 MiB reads under a 96 MiB heap, which could
     * not hold the received buffers and the assembled array at once.
     */
    @Test
    @Timeout(60)
    void testARangedReadHoldsAboutItsSize() throws IOException, InterruptedException {
        assertEquals(0, RangedRead.run("96m", 48 << 20));
    }

    /**
     * What the server does with the request {@code index} (from 0) it reads on a connection.
     */
    private interface Handler {

        /**
         * Answers one request, or returns without answering after holding the connection.
         *
         * @param index how many requests the server read before this one, on every connection
         * @param head  the request's head, lower-cased
         * @param out   the connection's output
         * @return false to close the connection
         * @throws IOException          when the client went
         * @throws InterruptedException when the server stops
         */
        boolean answer(int index, String head, OutputStream out) throws IOException, InterruptedException;
    }
}
