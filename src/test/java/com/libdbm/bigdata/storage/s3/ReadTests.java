package com.libdbm.bigdata.storage.s3;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.s3.internal.Request;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static com.libdbm.bigdata.storage.s3.FakeS3.at;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the requests (URLs and signing), reads and confinement of an {@link S3Storage}, on the in-process
 * {@link FakeS3}, and the suffix-range open. A test's object is put in the fake; one a read must reach the store for is
 * larger than the tail the open holds.
 */
class ReadTests {

    /**
     * The bytes {@link S3Storage#open} reads from an object's end.
     */
    static final int TAIL = 64 << 10;

    private FakeS3 fake;
    private S3Storage storage;

    static byte[] bytes(final String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * {@code size} bytes, each its index modulo 251, so a misplaced byte shows.
     */
    static byte[] counted(final int size) {
        final var bytes = new byte[size];
        for (var i = 0; i < size; i++) {
            bytes[i] = (byte) (i % 251);
        }
        return bytes;
    }

    static String text(final byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    static byte[] joined(final Input input, final long offset) {
        final var out = new ByteArrayOutputStream();
        try (var chunks = input.stream(offset)) {
            chunks.forEach(chunk -> out.writeBytes(ok(chunk)));
        }
        return out.toByteArray();
    }

    @BeforeEach
    void setup() {
        fake = new FakeS3(2, true);
        storage = make(true);
    }

    private S3Storage make(final boolean path) {
        return fake.storage("http://store.test:9000", path, 2);
    }

    @Test
    void testConfineKeepsTheBucketAndPrefix() {
        final var root = at("lake");
        assertEquals(at("lake/t/x"), ok(storage.confine(root, at("lake/t/x"))));
        failsWith(storage.confine(root, at("lakeside/x")), Kind.DENIED);
        failsWith(storage.confine(root, Location.parse("s3://other/lake/x").value()), Kind.DENIED);
    }

    /**
     * Closing a stream early ends the reads it has in flight, rather than leaving them running.
     */
    @Test
    @Timeout(10)
    void testClosingAStreamEndsItsReadsInFlight() throws InterruptedException {
        fake.put("s", counted(8 << 20));
        final var input = ok(storage.open(at("s")));
        // The three reads ahead of the first chunk, counted once each is in the server and once each has ended.
        final var entered = new CountDownLatch(3);
        final var ended = new CountDownLatch(3);
        fake.fault(request -> {
            if (!"bytes=0-1048575".equals(request.header("range"))) {
                entered.countDown();
                try {
                    Thread.sleep(8000);
                } catch (final InterruptedException interrupted) {
                    ended.countDown();
                    Thread.currentThread().interrupt();
                    return FakeS3.lost();
                }
            }
            return null;
        });
        try (var stream = input.stream(0)) {
            assertEquals(1 << 20, ok(stream.findFirst().orElseThrow()).length);
            // A read still queued when the stream closes is cancelled before it is sent, and never reaches the
            // server: wait until all three are in flight, so each must be ended by the close.
            assertTrue(entered.await(5, TimeUnit.SECONDS), () -> entered.getCount() + " reads never started");
        }
        assertTrue(ended.await(3, TimeUnit.SECONDS), () -> ended.getCount() + " reads still running");
    }

    @Nested
    class Requests {

        @Test
        void testUsePathStyleOrVirtualHostedURLs() {
            final var hosts = new ArrayList<String>();
            fake.fault(request -> {
                hosts.add(request.uri().getHost() + ":" + request.uri().getPort() + request.uri().getRawPath());
                return FakeS3.reply(404, "");
            });
            assertTrue(ok(storage.stat(at("a/b c"))).isEmpty());
            assertTrue(ok(make(false).stat(at("a/b c"))).isEmpty());
            assertEquals(List.of("store.test:9000/bucket/a/b%20c", "bucket.store.test:9000/a/b%20c"), hosts);
        }

        @Test
        void testAreSignedAndNeverCarryTheSecret() {
            final var sent = new ArrayList<Request>();
            fake.fault(request -> {
                sent.add(request);
                return FakeS3.reply(404, "");
            });
            ok(storage.stat(at("k")));
            assertTrue(sent.getFirst().header("authorization").startsWith("AWS4-HMAC-SHA256 "));
            assertFalse(String.join("", sent.getFirst().headers().values()).contains("TOPSECRET"));
        }
    }

    @Nested
    class ErrorsMapToKinds {

        @Test
        void testAnotherSchemeIsInvalid() {
            failsWith(storage.stat(Location.file("/tmp/x")), Kind.INVALID);
        }
    }

    @Nested
    class Reads {

        @Test
        void testStatOpenAndRanges() {
            fake.put("k", bytes("0123456789"));
            assertEquals(10, ok(storage.stat(at("k"))).orElseThrow().size());
            assertTrue(ok(storage.stat(at("none"))).isEmpty());
            final var input = ok(storage.open(at("k")));
            assertEquals(10, input.length());
            assertEquals("234", text(ok(input.read(2, 3))));
            assertEquals("89", text(ok(input.read(8, 10))));
            assertEquals(0, ok(input.read(10, 5)).length);
            failsWith(input.read(11, 1), Kind.INVALID);
            assertEquals("456789", text(joined(input, 4)));
        }

        @ParameterizedTest
        @ValueSource(strings = {"a 200 with the whole object (Range ignored)", "a short 206"})
        void testNameIsAnIoErrorNotData(final String name) {
            final var data = counted(TAIL + 10);
            fake.put("k", data);
            final var input = ok(storage.open(at("k")));
            fake.fault(request -> !"GET".equals(request.method()) ? null
                    : name.startsWith("a 200") ? FakeS3.reply(200, data)
                            : FakeS3.reply(206, Arrays.copyOfRange(data, 2, 4)));
            failsWith(input.read(2, 3), Kind.IO, "(the server ignored or cut short the Range header)");
            try (var chunks = input.stream(0)) {
                assertTrue(chunks.anyMatch(chunk -> chunk instanceof Err));
            }
        }

        @Test
        void testABodyThatIsNotValidTextStillReads() {
            fake.put("k", counted(TAIL + 2));
            final var input = ok(storage.open(at("k")));
            fake.fault(request -> "GET".equals(request.method()) ? FakeS3.reply(206,
                    new byte[]{(byte) 0xff, (byte) 0xfe}, "content-type", "text/plain; charset=utf-8") : null);
            assertArrayEquals(new byte[]{(byte) 0xff, (byte) 0xfe}, ok(input.read(0, 2)));
        }

        @Test
        void testAnObjectReplacedAfterOpenIsAConflict() {
            fake.put("k", counted(TAIL + 3));
            final var input = ok(storage.open(at("k")));
            fake.put("k", bytes("new!"));
            failsWith(input.read(0, 3), Kind.CONFLICT);
        }

        @Test
        void testOpeningAMissingObjectIsMissing() {
            failsWith(storage.open(at("none")), Kind.MISSING);
        }

        @Test
        void testDeleteIsIdempotent() {
            fake.put("k", bytes("x"));
            ok(storage.delete(at("k")));
            ok(storage.delete(at("k")));
            assertTrue(fake.objects().isEmpty());
        }
    }

    /**
     * The suffix-range open: one request, never a HEAD and then a ranged GET.
     */
    @Nested
    class Open {

        @Test
        void testAnOpenIsOneRequestAndAReadInsideTheTailIsNone() {
            final var data = counted(100_000);
            fake.put("k", data);
            final var input = ok(storage.open(at("k")));
            assertEquals(100_000, input.length());
            assertEquals(List.of("GET /bucket/k"), fake.log());
            assertArrayEquals(Arrays.copyOfRange(data, 99_900, 100_000), ok(input.read(99_900, 200)));
            assertEquals(1, fake.log().size());
            final var sent = new ArrayList<Request>();
            fake.fault(request -> {
                sent.add(request);
                return null;
            });
            assertArrayEquals(Arrays.copyOfRange(data, 0, 10), ok(input.read(0, 10)));
            assertEquals(2, fake.log().size());
            assertEquals("bytes=0-9", sent.getFirst().header("range"));
            assertEquals(fake.objects().get("k").tag(), sent.getFirst().header("if-match"));
        }

        @Test
        void testASmallObjectIsReadWholeByTheOpen() {
            fake.put("k", bytes("0123456789"));
            final var input = ok(storage.open(at("k")));
            assertEquals("0123456789", text(ok(input.read(0, 10))));
            assertEquals("0123456789", text(joined(input, 0)));
            assertEquals(1, fake.log().size());
        }

        @Test
        void testAReadAcrossTheTailAsksOnlyForTheBytesBeforeIt() {
            final var data = counted(100_000);
            fake.put("k", data);
            final var input = ok(storage.open(at("k")));
            final var ranges = new ArrayList<String>();
            fake.fault(request -> {
                ranges.add(request.header("range"));
                return null;
            });
            assertArrayEquals(Arrays.copyOfRange(data, 30_000, 40_000), ok(input.read(30_000, 10_000)));
            assertEquals(List.of("bytes=30000-" + (100_000 - TAIL - 1)), ranges);
            assertArrayEquals(data, joined(input, 0));
        }

        @Test
        void testAReplacedObjectReadsInsideTheTailAsItWasAtOpen() {
            fake.put("k", bytes("old"));
            final var input = ok(storage.open(at("k")));
            fake.put("k", bytes("new!"));
            assertEquals("old", text(ok(input.read(0, 3))));
        }

        @Test
        void testAZeroLengthObjectFallsBackToAHead() {
            fake.put("k", new byte[0]);
            final var input = ok(storage.open(at("k")));
            assertEquals(List.of("GET /bucket/k", "HEAD /bucket/k"), fake.log());
            assertEquals(0, input.length());
            assertEquals(0, ok(input.read(0, 1)).length);
            assertEquals(0, joined(input, 0).length);
        }

        @Test
        void testAnEmpty200OpensAnEmptyObject() {
            fake.fault(request -> FakeS3.reply(200, new byte[0]));
            assertEquals(0, ok(storage.open(at("k"))).length());
        }

        /**
         * A server may answer a range with the whole object; a small one opens from that reply.
         */
        @Test
        void testASmallObjectAnsweredWholeOpensFromThatReply() {
            fake.ignore(true);
            fake.put("k", bytes("0123456789"));
            final var input = ok(storage.open(at("k")));
            assertEquals(10, input.length());
            assertEquals("0123456789", text(ok(input.read(0, 10))));
            assertEquals("0123456789", text(joined(input, 0)));
            assertEquals(List.of("GET /bucket/k"), fake.log());
        }

        /**
         * A server ignoring Range answers with the whole object, which no request takes past the
         * bytes it asked for: IO naming the limit, not retried.
         */
        @Test
        void testAReplyPastItsLimitIsAnIoErrorNamingIt() {
            fake.put("k", counted(100_000));
            fake.ignore(true);
            assertEquals("Ranged read of s3://bucket/k returned more than the 65536 bytes requested (the server ignored"
                    + " or cut short the Range header)", failsWith(storage.open(at("k")), Kind.IO).message());
            assertEquals(1, fake.log().size());
            fake.ignore(false);
            final var input = ok(storage.open(at("k")));
            fake.ignore(true);
            failsWith(input.read(0, 10), Kind.IO, "more than the 10 bytes requested");
            assertEquals(3, fake.log().size());
        }

        @Test
        void testA200ToTheTailIsAnIoError() {
            fake.fault(request -> FakeS3.reply(200, bytes("0123456789")));
            failsWith(storage.open(at("k")), Kind.IO, "ignored the Range header");
        }

        @Test
        void testAShortOrUnreadableContentRangeIsAnIoError() {
            fake.fault(request -> FakeS3.reply(206, bytes("789")));
            failsWith(storage.open(at("k")), Kind.IO, "no readable Content-Range (null)");
            fake.fault(request -> FakeS3.reply(206, bytes("789"), "content-range", "bytes 7-9/20"));
            failsWith(storage.open(at("k")), Kind.IO, "cut short");
            fake.fault(request -> FakeS3.reply(206, bytes("78"), "content-range", "bytes 7-9/10"));
            failsWith(storage.open(at("k")), Kind.IO, "cut short");
        }

        /**
         * The open's GET has a body, whose S3 code the failure keeps.
         */
        @Test
        void testARefusedOpenFailsAsAHEADDoes() {
            fake.fault(request -> FakeS3.error(403, "AccessDenied"));
            assertEquals("S3 open of s3://bucket/k failed with status 403 (AccessDenied: AccessDenied)",
                    failsWith(storage.open(at("k")), Kind.DENIED).message());
        }

        /**
         * A refused open or stat names the S3 code: a skewed clock, an expired token. A
         * HEAD's reply has no body, so a failed one is asked again by a one-byte GET, whose error reply has.
         */
        @Test
        void testARefusedOpenOrStatNamesTheS3Code() {
            fake.fault(request -> FakeS3.error(403, "RequestTimeTooSkewed"));
            final var clock = "S3 open of s3://bucket/k failed: the local clock differs too much from the server's"
                    + " (RequestTimeTooSkewed)";
            assertEquals(clock, failsWith(storage.open(at("k")), Kind.IO).message());
            fake.fault(request -> "HEAD".equals(request.method()) ? FakeS3.reply(400, new byte[0])
                    : FakeS3.error(400, "ExpiredToken"));
            assertEquals("S3 stat of s3://bucket/k failed with status 400 (ExpiredToken: ExpiredToken)",
                    failsWith(storage.stat(at("k")), Kind.DENIED).message());
            fake.put("e", new byte[0]);
            fake.fault(request -> "HEAD".equals(request.method()) ? FakeS3.reply(403, new byte[0])
                    : "bytes=-65536".equals(request.header("range")) ? FakeS3.error(416, "InvalidRange")
                            : FakeS3.error(403, "ExpiredToken"));
            assertEquals("S3 open of s3://bucket/e failed with status 403 (ExpiredToken: ExpiredToken)",
                    failsWith(storage.open(at("e")), Kind.DENIED).message());
        }

        @Test
        void testAHeadWithoutALengthIsAnIoError() {
            for (final var length : new String[]{null, "ten", "-1"}) {
                fake.fault(request -> length == null ? FakeS3.reply(200, new byte[0])
                        : FakeS3.reply(200, new byte[0], "content-length", length));
                failsWith(storage.stat(at("k")), Kind.IO,
                        "S3 stat of s3://bucket/k returned no readable Content-Length (" + length + ")");
                fake.fault(request -> "GET".equals(request.method()) ? FakeS3.error(416, "InvalidRange")
                        : length == null ? FakeS3.reply(200, new byte[0])
                                : FakeS3.reply(200, new byte[0], "content-length", length));
                failsWith(storage.open(at("k")), Kind.IO,
                        "S3 open of s3://bucket/k returned no readable Content-Length");
            }
        }

        @Test
        void testAStatWithoutAModificationTimeIsAnIoError() {
            for (final var modified : new String[]{null, "yesterday", "Mon, 32 Jan 2024 00:00:00 GMT"}) {
                fake.fault(request -> modified == null ? FakeS3.reply(200, new byte[0], "content-length", "3")
                        : FakeS3.reply(200, new byte[0], "content-length", "3", "last-modified", modified));
                assertEquals("S3 stat of s3://bucket/k returned no readable Last-Modified",
                        failsWith(storage.stat(at("k")), Kind.IO).message(), modified);
            }
            fake.fault(request -> FakeS3.reply(200, new byte[0], "content-length", "3", "last-modified",
                    "Mon, 01 Jan 2024 00:00:00 GMT"));
            assertEquals(Instant.parse("2024-01-01T00:00:00Z"), ok(storage.stat(at("k"))).orElseThrow().modified());
        }
    }

    /**
     * Credentials stay out of every header but their own and out of every failure.
     */
    @Nested
    class Secrets {

        @Test
        void testTheSecretAndTheTokenAreInNoHeaderButTheirOwnAndInNoFailure() {
            final var sent = new ArrayList<Request>();
            final var storage = new S3Storage(S3Options.builder().region("us-east-1")
                    .credentials(new Credentials("AKID", "TOPSECRET", "SESSIONTOKEN"))
                    .endpoint(URI.create("http://store.test:9000")).path(true).retries(0).build(), fake);
            final var failures = new ArrayList<Result<?, ErrorDetails>>();
            for (final var answer : List.of(FakeS3.error(403, "SignatureDoesNotMatch"), FakeS3.error(400, "Weird"),
                    FakeS3.lost(), FakeS3.reply(200, new byte[0]))) {
                fake.fault(request -> {
                    sent.add(request);
                    return answer;
                });
                failures.add(storage.stat(at("k")));
                failures.add(storage.open(at("k")));
                failures.add(storage.delete(at("k")));
            }
            assertFalse(sent.isEmpty());
            for (final var request : sent) {
                for (final Map.Entry<String, String> header : request.headers().entrySet()) {
                    assertFalse(header.getValue().contains("TOPSECRET"), header::getKey);
                    assertEquals("x-amz-security-token".equals(header.getKey()),
                            header.getValue().contains("SESSIONTOKEN"), header::getKey);
                }
            }
            for (final var failure : failures) {
                if (failure instanceof Err<?, ErrorDetails>(var error)) {
                    assertFalse(error.message().contains("TOPSECRET") || error.message().contains("SESSIONTOKEN"),
                            error::message);
                }
            }
            assertTrue(failures.stream().filter(failure -> failure instanceof Err).count() >= 10);
        }
    }
}
