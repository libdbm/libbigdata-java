package com.libdbm.bigdata.storage.s3;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.s3.internal.Client;
import com.libdbm.bigdata.storage.s3.internal.Reply;
import com.libdbm.bigdata.storage.s3.internal.Transport;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.libdbm.bigdata.sql.Results.err;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static com.libdbm.bigdata.storage.s3.FakeS3.at;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the retries of an {@link S3Storage}, its retry budget and backoff, the hashing of request bodies and the
 * request deadline; the deadline test runs the real transport against a loopback socket.
 */
class RetryTests {

    /**
     * The bytes the loopback server has sent of {@link #HUGE}.
     */
    private static final AtomicLong SENT = new AtomicLong();
    /**
     * The size of the object {@code huge}, which the loopback server answers whole, ignoring Range.
     */
    private static final long HUGE = 400L << 20;
    private FakeS3 fake;

    /**
     * A storage on {@code transport}, signing as {@link FakeS3#storage} does, with 5 MiB parts.
     */
    private static S3Storage on(final Transport transport, final int retries) {
        return new S3Storage(S3Options.builder().region("us-east-1").credentials(new Credentials("AKID", "TOPSECRET"))
                .endpoint(URI.create("http://store.test:9000")).path(true).retries(retries).part(5 << 20).build(),
                transport);
    }

    /**
     * A 429 with {@code Retry-After: seconds}.
     */
    private static Result<Reply, ErrorDetails> throttled(final String seconds) {
        return FakeS3.reply(429, "<Error><Code>TooManyRequests</Code></Error>".getBytes(StandardCharsets.UTF_8),
                "retry-after", seconds);
    }

    /**
     * A loopback server: the open's suffix range at once, then any other range's headers at once and a body too slow
     * to arrive in time, 1 KiB each 100 ms; and any request for {@code huge} with a 200 and its whole 400 MB, as a
     * server ignoring Range sends it, made as it is sent.
     */
    private static void serve(final Socket socket) {
        try (socket; var in = socket.getInputStream(); var out = socket.getOutputStream()) {
            for (var head = head(in); head != null; head = head(in)) {
                if (head.startsWith("get /bucket/huge ")) {
                    out.write(("HTTP/1.1 200 OK\r\nContent-Length: " + HUGE + "\r\nETag: \"h\"\r\n\r\n")
                            .getBytes(StandardCharsets.US_ASCII));
                    final var chunk = new byte[1 << 16];
                    for (var sent = 0L; sent < HUGE; sent += chunk.length) {
                        out.write(chunk);
                        SENT.addAndGet(chunk.length);
                    }
                    out.flush();
                    continue;
                }
                if (head.contains("range: bytes=-")) {
                    out.write(("HTTP/1.1 206 Partial Content\r\nContent-Length: 65536\r\nContent-Range: bytes "
                            + ((1 << 20) - 65536) + "-" + ((1 << 20) - 1) + "/" + (1 << 20) + "\r\nETag: \"t\"\r\n\r\n")
                            .getBytes(StandardCharsets.US_ASCII));
                    out.write(new byte[65536]);
                    out.flush();
                    continue;
                }
                out.write(("HTTP/1.1 206 Partial Content\r\nContent-Length: " + ((1 << 20) - 65536) + "\r\n\r\n")
                        .getBytes(StandardCharsets.US_ASCII));
                for (var i = 0; i < 100; i++) {
                    out.write(new byte[1 << 10]);
                    out.flush();
                    Thread.sleep(100);
                }
                return;
            }
        } catch (final IOException | InterruptedException gone) {
            // the client went
        }
    }

    /**
     * A request's head, lower-cased, or null at the end of the connection.
     */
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
     * Serves each connection to {@code server} with {@link #serve}; a storage on it with {@code timeout}.
     */
    private static S3Storage loopback(final ServerSocket server, final Duration timeout) {
        Thread.ofPlatform().daemon().start(() -> {
            while (!server.isClosed()) {
                try {
                    final var socket = server.accept();
                    Thread.ofPlatform().daemon().start(() -> serve(socket));
                } catch (final IOException closed) {
                    return;
                }
            }
        });
        return new S3Storage(S3Options.builder().region("us-east-1").credentials(new Credentials("AKID", "TOPSECRET"))
                .endpoint(URI.create("http://127.0.0.1:" + server.getLocalPort())).path(true).retries(0)
                .timeout(timeout).build());
    }

    @BeforeEach
    void setup() {
        fake = new FakeS3();
    }

    /**
     * Throttling backs off from 500 ms, not 50: over three retries of six stats
     * at once some pause passes 400 ms, which a 50 ms base (at most 50, 100 and 200 ms) never reaches.
     */
    @Test
    @Timeout(30)
    void testThrottlingBacksOffFromHalfASecond() throws Exception {
        final var times = new ConcurrentHashMap<String, List<Long>>();
        fake.fault(request -> {
            times.computeIfAbsent(request.uri().getRawPath(), key -> new CopyOnWriteArrayList<>())
                    .add(System.nanoTime());
            return FakeS3.error(503, "SlowDown");
        });
        final var storage = on(fake, 3);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            final var stats = new ArrayList<Future<?>>();
            for (var i = 0; i < 6; i++) {
                final var key = "k" + i;
                stats.add(pool.submit(() -> failsWith(storage.stat(at(key)), Kind.IO)));
            }
            for (final var stat : stats) {
                stat.get();
            }
        }
        var longest = 0L;
        for (final var list : times.values()) {
            assertEquals(4, list.size());
            for (var i = 1; i < list.size(); i++) {
                longest = Math.max(longest, list.get(i) - list.get(i - 1));
            }
        }
        assertTrue(longest > 400_000_000L, longest + " ns");
    }

    /**
     * A throttled retry's window starts at 500 ms and stops at 20 s; any other's is 50 ms to 2 s. Each window is seen
     * through its widest of a thousand draws.
     */
    @Test
    void testTheBackoffWindowsAreDecisionFives() {
        final var random = ThreadLocalRandom.current();
        for (final var window : List.of(new long[]{0, 1, 500}, new long[]{3, 1, 4000}, new long[]{6, 1, 20_000},
                new long[]{12, 1, 20_000}, new long[]{0, 0, 50}, new long[]{5, 0, 1600}, new long[]{9, 0, 2000})) {
            var widest = 0L;
            for (var i = 0; i < 1000; i++) {
                widest = Math.max(widest, Client.backoff((int) window[0], window[1] == 1, random).toMillis());
            }
            final var seen = widest;
            assertTrue(seen <= window[2] && seen > window[2] * 9 / 10, () -> seen + " for " + window[2]);
        }
    }

    /**
     * 128 parallel stats, each throttled once, all succeed: a throttled retry costs one token of 500, where a retry
     * of 5 tokens of 100 would allow 20.
     */
    @Test
    @Timeout(30)
    void testParallelStatsOverAThrottledBurstAllSucceed() throws Exception {
        final Set<String> seen = ConcurrentHashMap.newKeySet();
        for (var i = 0; i < 128; i++) {
            fake.put("k" + i, new byte[10]);
        }
        fake.fault(request -> seen.add(request.uri().getRawPath()) ? FakeS3.error(503, "SlowDown") : null);
        final var storage = on(fake, 3);
        final var failed = new AtomicInteger();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (var i = 0; i < 128; i++) {
                final var key = "k" + i;
                pool.submit(() -> {
                    if (!storage.stat(at(key)).ok()) {
                        failed.incrementAndGet();
                    }
                });
            }
        }
        assertEquals(0, failed.get());
        assertEquals(256, fake.log().size());
    }

    /**
     * A 503 with no error code, as a throttled HEAD is answered, is throttling: 128
     * parallel stats, each answered so once, all succeed, where a retry of 5 tokens of 500 allows 100.
     */
    @Test
    @Timeout(30)
    void testABare503IsThrottling() throws Exception {
        final Set<String> seen = ConcurrentHashMap.newKeySet();
        for (var i = 0; i < 128; i++) {
            fake.put("k" + i, new byte[10]);
        }
        fake.fault(request -> seen.add(request.uri().getRawPath())
                ? Result.ok(new Reply(503, Map.of(), new byte[0])) : null);
        final var storage = on(fake, 3);
        final var failed = new AtomicInteger();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (var i = 0; i < 128; i++) {
                final var key = "k" + i;
                pool.submit(() -> {
                    if (!storage.stat(at(key)).ok()) {
                        failed.incrementAndGet();
                    }
                });
            }
        }
        assertEquals(0, failed.get());
        assertEquals(256, fake.log().size());
    }

    /**
     * An interrupted attempt is returned at once, neither retried nor charged: one the
     * transport reports by its cause is sent once, and a hundred on an interrupted thread leave the budget whole.
     */
    @Test
    @Timeout(30)
    void testAnInterruptedAttemptIsNeitherRetriedNorCharged() {
        final var calls = new AtomicInteger();
        failsWith(on((request, timeout) -> {
            calls.incrementAndGet();
            return Result.fail(Kind.IO, "interrupted", new InterruptedException());
        }, 3).stat(at("k")), Kind.IO, "interrupted");
        assertEquals(1, calls.get());
        final var interrupted = new AtomicBoolean(true);
        fake.fault(request -> {
            if (interrupted.get()) {
                Thread.currentThread().interrupt();
                return Result.fail(Kind.IO, "interrupted");
            }
            return FakeS3.error(503, "ServiceUnavailable");
        });
        final var storage = on(fake, 3);
        for (var i = 0; i < 100; i++) {
            failsWith(storage.stat(at("k")), Kind.IO);
            assertTrue(Thread.interrupted());
        }
        assertEquals(100, fake.log().size());
        interrupted.set(false);
        failsWith(storage.stat(at("k")), Kind.IO, "status 503");
        assertEquals(104, fake.log().size());
    }

    /**
     * Ten streams closed early, their reads in flight interrupted, take nothing
     * from the budget: a stat against a 503 afterwards still sends its four requests.
     */
    @Test
    @Timeout(60)
    void testClosedStreamsLeaveTheRetryBudget() throws InterruptedException {
        fake.put("big", new byte[8 << 20]);
        final var running = new AtomicInteger();
        fake.fault(request -> {
            final var range = request.header("range");
            if ("GET".equals(request.method()) && range != null && !range.startsWith("bytes=0-")
                    && !range.startsWith("bytes=-")) {
                running.incrementAndGet();
                try {
                    Thread.sleep(5000);
                } catch (final InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return Result.fail(Kind.IO, "interrupted");
                } finally {
                    running.decrementAndGet();
                }
            }
            return null;
        });
        final var storage = on(fake, 3);
        for (var i = 0; i < 10; i++) {
            final var input = ok(storage.open(at("big")));
            try (var stream = input.stream(0)) {
                assertEquals(1 << 20, ok(stream.iterator().next()).length);
            }
        }
        // The reads closed before they started never run; those running end at their interrupt.
        for (var waited = 0; running.get() > 0 && waited < 100; waited++) {
            Thread.sleep(100);
        }
        assertEquals(0, running.get(), "reads still running");
        Thread.sleep(300);
        fake.fault(request -> FakeS3.error(503, "ServiceUnavailable"));
        final var before = fake.log().size();
        failsWith(storage.stat(at("k")), Kind.IO, "status 503");
        assertEquals(4, fake.log().size() - before);
    }

    /**
     * An unsafe call is retried on {@code SlowDown}, which the store sends
     * before doing anything: a throttled CreateMultipartUpload and a throttled publish both go through.
     */
    @Test
    @Timeout(30)
    void testAnUnsafeCallIsRetriedOnSlowDown() {
        final var once = new AtomicBoolean(true);
        fake.fault(request -> "POST".equals(request.method()) && once.getAndSet(false) ? FakeS3.error(503, "SlowDown")
                : null);
        final var storage = on(fake, 3);
        final var output = ok(storage.create(at("big")));
        ok(output.write(new byte[6 << 20]));
        ok(output.commit());
        assertEquals(6 << 20, fake.objects().get("big").bytes().length);
        once.set(true);
        fake.fault(request -> "PUT".equals(request.method()) && once.getAndSet(false) ? FakeS3.error(503, "SlowDown")
                : null);
        ok(storage.publish(at("p"), new byte[3]));
        assertEquals(3, fake.objects().get("p").bytes().length);
    }

    @Test
    void testAPayloadOverHttpsIsNotHashedOverHttpItIs() {
        final var hashes = new ArrayList<String>();
        fake.fault(request -> {
            hashes.add(request.header("x-amz-content-sha256"));
            return null;
        });
        ok(fake.storage("https://store.test", true, 1).stat(at("k")));
        ok(fake.storage("http://store.test:9000", true, 1).stat(at("k")));
        assertEquals("UNSIGNED-PAYLOAD", hashes.getFirst());
        assertEquals(64, hashes.getLast().length());
    }

    @Test
    @Timeout(10)
    void testARequestEndsAtItsOneDeadline() throws IOException {
        try (var server = new ServerSocket(0, 8, InetAddress.getLoopbackAddress())) {
            final var storage = loopback(server, Duration.ofMillis(300));
            final var input = ok(storage.open(at("k")));
            final var start = System.nanoTime();
            final var read = input.read(0, 1 << 20);
            // The deadline covers the body too, not only the headers: the body trickles for 10 s, and the read ends
            // in about 300 ms. The bound leaves room for a slow build machine, which has taken near 3 s.
            assertEquals("S3 read of s3://bucket/k failed: timed out", failsWith(read, Kind.IO).message());
            final var elapsed = Duration.ofNanos(System.nanoTime() - start);
            assertTrue(elapsed.compareTo(Duration.ofSeconds(5)) < 0, () -> elapsed + " to time out");
        }
    }

    /**
     * A server ignoring Range sends a 400 MB object to the open, which takes no more than its tail:
     * the body is counted as it arrives and the exchange ends past the limit, so nothing near the object reaches the
     * heap.
     */
    @Test
    @Timeout(30)
    void testAReplyPastItsLimitEndsTheExchange() throws IOException {
        try (var server = new ServerSocket(0, 8, InetAddress.getLoopbackAddress())) {
            final var storage = loopback(server, Duration.ofSeconds(20));
            SENT.set(0);
            failsWith(storage.open(at("huge")), Kind.IO,
                    "Ranged read of s3://bucket/huge returned more than the 65536 bytes requested");
            assertTrue(SENT.get() < 64 << 20, () -> SENT.get() + " bytes sent");
        }
    }

    @Nested
    class Requests {

        private S3Storage storage;

        @BeforeEach
        void setup() {
            fake = new FakeS3(2, true);
            storage = fake.storage("http://store.test:9000", true, 2);
        }

        @Test
        void testAreRetriedOnThrottlingThenFailAsIo() {
            fake.fault(request -> FakeS3.error(503, "SlowDown"));
            assertEquals(Kind.IO, err(storage.stat(at("k"))).kind());
            assertEquals(3, fake.log().size()); // one try and two retries
        }

        @Test
        void testRecoverWhenARetrySucceeds() {
            final var calls = new AtomicInteger();
            fake.put("k", ReadTests.bytes("x"));
            fake.fault(request -> calls.getAndIncrement() == 0 ? FakeS3.error(500, "InternalError") : null);
            assertEquals(1, ok(storage.stat(at("k"))).orElseThrow().size());
        }

        @Test
        void testThatFailInTransportAreRetriedThenIo() {
            fake.fault(request -> FakeS3.lost());
            failsWith(storage.stat(at("k")), Kind.IO);
            assertEquals(3, fake.log().size());
        }

        /**
         * A 429 is retried, after at least the pause its {@code Retry-After} asks for.
         */
        @Test
        @Timeout(10)
        void testATooManyRequestsIsRetriedAfterItsRetryAfter() {
            final var times = new ArrayList<Long>();
            fake.fault(request -> {
                times.add(System.nanoTime());
                return times.size() == 1 ? throttled("1") : null;
            });
            assertTrue(ok(storage.stat(at("k"))).isEmpty());
            assertEquals(2, fake.log().size());
            assertTrue(times.getLast() - times.getFirst() >= 1_000_000_000L, () -> times.toString());
        }

        /**
         * A {@code Retry-After} past the request's deadline is not waited for.
         */
        @Test
        @Timeout(10)
        void testARetryAfterPastTheDeadlineEndsTheRetries() {
            final var storage = new S3Storage(S3Options.builder().region("us-east-1")
                    .credentials(new Credentials("AKID", "TOPSECRET")).endpoint(URI.create("http://store.test:9000"))
                    .path(true).retries(2).timeout(Duration.ofSeconds(2)).build(), fake);
            fake.fault(request -> throttled("30"));
            final var start = System.nanoTime();
            failsWith(storage.stat(at("k")), Kind.IO, "status 429");
            assertEquals(1, fake.log().size());
            assertTrue(System.nanoTime() - start < 1_000_000_000L);
        }

        /**
         * A {@code Retry-After} of 100,000,000,000 seconds is past any deadline: the retries end with the
         * reply's IO, never an {@code ArithmeticException} from the pause's nanoseconds.
         */
        @Test
        @Timeout(10)
        void testAHugeRetryAfterEndsTheRetries() {
            fake.fault(request -> throttled("100000000000"));
            failsWith(storage.stat(at("k")), Kind.IO, "status 429");
            assertEquals(1, fake.log().size());
        }

        /**
         * A request that is not safe to repeat is not retried on a 429 either.
         */
        @Test
        void testAnUnsafeRequestIsNotRetriedOnA429() {
            fake.fault(request -> throttled("0"));
            failsWith(storage.publish(at("k"), ReadTests.bytes("x")), Kind.IO, "status 429");
            assertEquals(1, fake.log().size());
        }

        /**
         * One deadline covers a request and its retries, each attempt given what is left of
         * it, so retries cannot multiply the time a request takes.
         */
        @Test
        @Timeout(10)
        void testOneDeadlineCoversARequestAndItsRetries() {
            final var given = new ArrayList<Duration>();
            final Transport slow = (request, timeout) -> {
                given.add(timeout);
                try {
                    Thread.sleep(200);
                } catch (final InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
                return FakeS3.error(503, "SlowDown");
            };
            final var start = System.nanoTime();
            failsWith(new S3Storage(S3Options.builder().region("us-east-1")
                    .credentials(new Credentials("AKID", "TOPSECRET")).endpoint(URI.create("http://store.test:9000"))
                    .path(true).retries(5).timeout(Duration.ofMillis(500)).build(), slow).stat(at("k")), Kind.IO);
            assertTrue(System.nanoTime() - start < 900_000_000L);
            assertTrue(given.size() <= 3, given::toString);
            assertTrue(given.getFirst().compareTo(Duration.ofMillis(500)) <= 0, given::toString);
            for (var i = 1; i < given.size(); i++) {
                assertTrue(given.get(i).compareTo(given.get(i - 1)) < 0, given::toString);
            }
        }

        /**
         * A storage's retries draw on one budget, so a store failing every request is not
         * sent each one {@code retries} more times: once the budget is spent, requests are tried once.
         */
        @Test
        @Timeout(60)
        void testSustainedFailuresSpendTheRetryBudgetAndRetriesAreShed() {
            final var storage = fake.storage("http://store.test:9000", true, 3);
            fake.fault(request -> FakeS3.error(500, "InternalError"));
            final var counts = new ArrayList<Integer>();
            for (var i = 0; i < 40; i++) {
                final var before = fake.log().size();
                failsWith(storage.stat(at("k")), Kind.IO);
                counts.add(fake.log().size() - before);
            }
            assertEquals(4, counts.getFirst());
            assertEquals(1, counts.getLast());
            // 500 tokens, 5 a retry: 100 retries.
            assertEquals(40 + 100, fake.log().size(), counts::toString);
        }

        /**
         * A timeout's retry costs 10 tokens, so 50 are sent before they are shed.
         */
        @Test
        @Timeout(60)
        void testTimeoutsSpendTheRetryBudgetTwiceAsFast() {
            final var storage = fake.storage("http://store.test:9000", true, 3);
            fake.fault(request -> Result.fail(Kind.TIMEOUT, "deadline"));
            for (var i = 0; i < 40; i++) {
                failsWith(storage.stat(at("k")), Kind.IO);
            }
            assertEquals(40 + 50, fake.log().size());
        }

        /**
         * A deadline passed is IO {@code timed out}, and retried.
         */
        @Test
        void testADeadlinePassedIsIoTimedOutAndRetried() {
            fake.fault(request -> Result.fail(Kind.TIMEOUT, "deadline"));
            assertEquals("S3 stat of s3://bucket/k failed: timed out",
                    failsWith(storage.stat(at("k")), Kind.IO).message());
            assertEquals(3, fake.log().size());
        }

        /**
         * An error a retry cannot mend is answered at once.
         */
        @Test
        void testAnErrorThatIsNotTransientIsNotRetried() {
            fake.fault(request -> FakeS3.error(400, "InvalidArgument"));
            failsWith(storage.delete(at("k")), Kind.INVALID);
            assertEquals(1, fake.log().size());
        }
    }
}
