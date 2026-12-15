package com.libdbm.bigdata.storage.s3;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.s3.internal.Request;
import com.libdbm.bigdata.storage.s3.internal.Transport;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static com.libdbm.bigdata.storage.s3.FakeS3.at;
import static com.libdbm.bigdata.storage.s3.ReadTests.bytes;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the create of an {@link S3Storage}: single PUTs and multipart uploads, their completion, abort and the
 * outcomes of replies lost in transport.
 */
class CreateTests {

    private FakeS3 fake;

    private static byte[] filled(final int size, final int value) {
        final var bytes = new byte[size];
        Arrays.fill(bytes, (byte) value);
        return bytes;
    }

    private static boolean completion(final Request request) {
        return "POST".equals(request.method()) && request.uri().getRawQuery().startsWith("uploadId");
    }

    /**
     * A storage on {@code transport}, signing as {@link FakeS3#storage} does, retrying twice.
     */
    private static S3Storage on(final Transport transport) {
        return new S3Storage(S3Options.builder().region("us-east-1").credentials(new Credentials("AKID", "TOPSECRET"))
                .endpoint(URI.create("http://store.test:9000")).path(true).retries(2).build(), transport);
    }

    /**
     * A storage on {@code transport}, signing as {@link FakeS3#storage} does, with 5 MiB parts.
     */
    private static S3Storage parted(final Transport transport, final int retries) {
        return new S3Storage(S3Options.builder().region("us-east-1").credentials(new Credentials("AKID", "TOPSECRET"))
                .endpoint(URI.create("http://store.test:9000")).path(true).retries(retries).part(5 << 20).build(),
                transport);
    }

    /**
     * A multipart create of 6 MiB on {@code storage}, its commit's outcome.
     */
    private static Result<Void, ErrorDetails> six(final S3Storage storage) {
        final var output = ok(storage.create(at("big")));
        ok(output.write(filled(6 << 20, 4)));
        return output.commit();
    }

    @Test
    void testACompletionWhoseReplyIsLostLandsByItsPartsETags() {
        fake = new FakeS3();
        final var lost = new AtomicBoolean(true);
        fake.fault(request -> {
            if (!completion(request) || !lost.getAndSet(false)) {
                return null;
            }
            // The upload completes, and its reply is lost.
            fake.send(request, Duration.ofSeconds(1));
            return FakeS3.error(500, "InternalError");
        });
        final var storage = fake.storage("http://store.test:9000", true, 1);
        final var output = ok(storage.create(at("big")));
        final var data = filled(12 << 20, 7);
        ok(output.write(data));
        ok(output.commit());
        assertArrayEquals(data, fake.objects().get("big").bytes());
    }

    @Test
    void testAStreamGivesEveryByteInOrder() {
        fake = new FakeS3();
        final var storage = fake.storage("http://store.test:9000", true, 1);
        final var data = new byte[5 << 20];
        for (var i = 0; i < data.length; i++) {
            data[i] = (byte) i;
        }
        ok(storage.publish(at("s"), data));
        final var input = ok(storage.open(at("s")));
        assertArrayEquals(Arrays.copyOfRange(data, 3, data.length), ReadTests.joined(input, 3));
    }

    /**
     * The fake, but every request {@code lost} accepts is answered by the fake and its reply then lost.
     */
    private Transport lose(final Predicate<Request> lost) {
        return (request, timeout) -> {
            final var reply = fake.send(request, timeout);
            return lost.test(request) ? Result.fail(Kind.TIMEOUT, "deadline") : reply;
        };
    }

    /**
     * A single PUT whose reply is lost after it landed is Ok, its HEAD showing its MD5.
     */
    @Test
    void testASinglePutThatLandedThoughItsReplyWasLostIsOk() {
        fake = new FakeS3();
        fake.put("k", bytes("old"));
        final var output = ok(on(lose(request -> "PUT".equals(request.method()))).create(at("k")));
        ok(output.write(bytes("new")));
        ok(output.commit());
        assertEquals("new", fake.text("k"));
        assertEquals("HEAD /bucket/k", fake.log().getLast());
    }

    /**
     * A single PUT that never reached the store is IO, the HEAD showing the old object.
     */
    @Test
    void testASinglePutThatDidNotLandIsIO() {
        fake = new FakeS3();
        fake.put("k", bytes("old"));
        fake.fault(request -> "PUT".equals(request.method()) ? FakeS3.lost() : null);
        final var output = ok(fake.storage("http://store.test:9000", true, 2).create(at("k")));
        ok(output.write(bytes("new")));
        assertEquals("S3 create of s3://bucket/k failed: reset", failsWith(output.commit(), Kind.IO).message());
        assertEquals("old", fake.text("k"));
        assertEquals(List.of("PUT /bucket/k", "PUT /bucket/k", "PUT /bucket/k", "HEAD /bucket/k"), fake.log());
    }

    /**
     * A single PUT lost in transport whose HEAD fails too is INDETERMINATE.
     */
    @Test
    void testASinglePutWhoseCheckFailsTooIsIndeterminate() {
        fake = new FakeS3();
        fake.fault(request -> FakeS3.lost());
        final var output = ok(fake.storage("http://store.test:9000", true, 2).create(at("k")));
        ok(output.write(bytes("new")));
        assertEquals("S3 create of s3://bucket/k may or may not have taken effect: S3 create of s3://bucket/k failed:"
                + " reset, and the HEAD checking it failed too: S3 create of s3://bucket/k failed: reset",
                failsWith(output.commit(), Kind.INDETERMINATE).message());
    }

    /**
     * CreateMultipartUpload is not retried, since a lost reply has already started an
     * upload and a repeat would start another; the write fails IO, as nothing is written.
     */
    @Test
    void testCreateMultipartUploadIsNeverRepeated() {
        fake = new FakeS3();
        final var output = ok(on(lose(request -> "POST".equals(request.method())
                && request.uri().getRawQuery().startsWith("uploads"))).create(at("big")));
        failsWith(output.write(filled(9 << 20, 1)), Kind.IO, "S3 create of s3://bucket/big may or may not have taken"
                + " effect: timed out");
        assertEquals(1, fake.log().stream().filter(line -> line.startsWith("POST")).count());
        assertTrue(fake.objects().isEmpty());
    }

    /**
     * An abort that fails is logged once, with its upload id, rather than dropped.
     */
    @Test
    void testAFailedAbortIsLoggedWithItsUploadId() {
        fake = new FakeS3();
        final var storage = fake.storage("http://store.test:9000", true, 2);
        final var output = ok(storage.create(at("big")));
        ok(output.write(filled(9 << 20, 1)));
        fake.fault(request -> "DELETE".equals(request.method()) ? FakeS3.error(503, "SlowDown") : null);
        final var err = System.err;
        final var captured = new ByteArrayOutputStream();
        System.setErr(new PrintStream(captured, true, StandardCharsets.UTF_8));
        try {
            output.abort();
        } finally {
            System.setErr(err);
        }
        final var lines = captured.toString(StandardCharsets.UTF_8).lines().filter(line -> line.contains("upload-0"))
                .toList();
        assertEquals(1, lines.size(), lines::toString);
        assertTrue(lines.getFirst().contains("WARN") && lines.getFirst().contains("s3://bucket/big")
                && lines.getFirst().contains("SlowDown"), lines::toString);
        assertEquals(1, fake.open());
    }

    /**
     * The buffer grows to a part as it fills, so a small create holds about its size, not a
     * whole part; the PUT is sent from that buffer.
     */
    @Test
    void testASmallCreateHoldsItsSizeNotAPart() {
        fake = new FakeS3();
        final var arrays = new ArrayList<byte[]>();
        fake.fault(request -> {
            arrays.add(request.body());
            return null;
        });
        final var storage = fake.storage("http://store.test:9000", true, 2);
        final var output = ok(storage.create(at("k")));
        ok(output.write(new byte[100]));
        ok(output.write(new byte[30]));
        ok(output.commit());
        assertEquals(200, arrays.getFirst().length);
        assertEquals(130, fake.objects().get("k").bytes().length);
    }

    /**
     * The requests in the fake's log that abort an upload.
     */
    private long aborts() {
        return fake.log().stream().filter(line -> line.startsWith("DELETE")).count();
    }

    /**
     * A completion whose every reply is lost in transport, though the store
     * completed it, is Ok by the object's ETag, and the upload is never aborted.
     */
    @Test
    void testACompletionLostInTransportThatLandedIsOk() {
        fake = new FakeS3();
        final var storage = parted(lose(CreateTests::completion), 3);
        ok(six(storage));
        assertArrayEquals(filled(6 << 20, 4), fake.objects().get("big").bytes());
        assertEquals(0, aborts());
    }

    /**
     * With no retries, the first completion's lost reply is Ok too.
     */
    @Test
    void testACompletionLostInTransportWithNoRetriesIsOk() {
        fake = new FakeS3();
        ok(six(parted(lose(CreateTests::completion), 0)));
        assertEquals(6 << 20, fake.objects().get("big").bytes().length);
        assertEquals(0, aborts());
    }

    /**
     * A completion lost in transport with the object absent at the check is
     * INDETERMINATE, since the completion may still be under way and land after it; it is not aborted.
     */
    @Test
    void testACompletionLostInTransportThatIsAbsentIsIndeterminateAndNotAborted() {
        fake = new FakeS3();
        fake.fault(request -> completion(request) ? FakeS3.lost() : null);
        failsWith(six(parted(fake, 2)), Kind.INDETERMINATE, "S3 create of s3://bucket/big may or may not have taken");
        assertEquals(0, aborts());
        assertEquals(1, fake.open());
    }

    /**
     * A completion lost in transport whose HEAD fails too is INDETERMINATE.
     */
    @Test
    void testACompletionLostInTransportWhoseCheckFailsIsIndeterminate() {
        fake = new FakeS3();
        fake.fault(request -> completion(request) || "HEAD".equals(request.method()) ? FakeS3.lost() : null);
        final var output = ok(parted(fake, 1).create(at("big")));
        ok(output.write(filled(6 << 20, 4)));
        assertEquals("S3 create of s3://bucket/big may or may not have taken effect: S3 create of s3://bucket/big"
                + " failed: reset, and the HEAD checking it failed too: S3 create of s3://bucket/big failed: reset",
                failsWith(output.commit(), Kind.INDETERMINATE).message());
        output.abort();
        assertEquals(0, aborts());
    }

    /**
     * A completion lost in transport with another object in place is INDETERMINATE.
     */
    @Test
    void testACompletionLostInTransportWithAnotherObjectThereIsIndeterminate() {
        fake = new FakeS3();
        fake.put("big", bytes("another"));
        fake.fault(request -> completion(request) ? FakeS3.lost() : null);
        failsWith(six(parted(fake, 1)), Kind.INDETERMINATE, "the object there now may be another's");
        assertEquals(0, aborts());
    }

    /**
     * A retried completion answered {@code NoSuchUpload}, an earlier attempt having
     * completed it, whose HEAD then fails, is INDETERMINATE, not MISSING.
     */
    @Test
    void testARetriedCompletionsNoSuchUploadWhoseCheckFailsIsIndeterminate() {
        fake = new FakeS3();
        final var first = new AtomicBoolean(true);
        fake.fault(request -> {
            if (completion(request) && first.getAndSet(false)) {
                fake.send(request, Duration.ofSeconds(1));
                return FakeS3.error(503, "ServiceUnavailable");
            }
            return "HEAD".equals(request.method()) ? FakeS3.lost() : null;
        });
        failsWith(six(parted(fake, 2)), Kind.INDETERMINATE, "NoSuchUpload");
    }

    /**
     * Under SSE-KMS a single PUT that landed, its reply lost, is INDETERMINATE: its ETag
     * is not the body's MD5, so the HEAD cannot tell it from another's.
     */
    @Test
    void testASinglePutUnderSSEKMSThatLandedIsIndeterminate() {
        fake = new FakeS3();
        fake.kms(true);
        final var output = ok(on(lose(request -> "PUT".equals(request.method()))).create(at("k")));
        ok(output.write(bytes("new")));
        failsWith(output.commit(), Kind.INDETERMINATE, "the object there now may be another's");
        assertEquals("new", fake.text("k"));
    }

    /**
     * Under SSE-KMS a multipart create whose completion's reply is lost is INDETERMINATE,
     * its parts' ETags giving no MD5 to check against; with its replies, it is Ok.
     */
    @Test
    void testAMultipartCreateUnderSSEKMSLostInTransportIsIndeterminate() {
        fake = new FakeS3();
        fake.kms(true);
        ok(six(parted(fake, 1)));
        failsWith(six(parted(lose(CreateTests::completion), 1)), Kind.INDETERMINATE,
                "the object there now may be another's");
        assertEquals(0, aborts());
    }

    @Nested
    class Create {

        private S3Storage storage;

        @BeforeEach
        void setup() {
            fake = new FakeS3(2, true);
            storage = fake.storage("http://store.test:9000", true, 2);
        }

        @Test
        void testASmallObjectIsOnePutVisibleOnlyAfterClose() {
            final var output = ok(storage.create(at("k")));
            ok(output.write(bytes("ab")));
            ok(output.write(bytes("c")));
            assertTrue(fake.objects().isEmpty());
            assertEquals(3, output.position());
            ok(output.commit());
            assertEquals("abc", fake.text("k"));
            assertEquals(1, fake.log().size());
        }

        @Test
        void testALargeObjectIsAMultipartUpload() {
            final var output = ok(storage.create(at("k")));
            ok(output.write(filled(6 << 20, 1)));
            ok(output.write(filled(6 << 20, 2)));
            assertTrue(fake.objects().isEmpty());
            ok(output.commit());
            final var stored = fake.objects().get("k");
            assertEquals(12 << 20, stored.bytes().length);
            assertEquals(1, stored.bytes()[(6 << 20) - 1]);
            assertEquals(2, stored.bytes()[6 << 20]);
            assertTrue(stored.tag().endsWith("-2\"")); // 8 MiB, then 4 MiB
            assertEquals(0, fake.open());
        }

        /**
         * A completed upload is forgotten, so an abort after the commit sends nothing.
         */
        @Test
        void testAnAbortAfterACommittedUploadSendsNothing() {
            final var output = ok(storage.create(at("k")));
            ok(output.write(filled(9 << 20, 1)));
            ok(output.commit());
            final var sent = fake.log().size();
            output.abort();
            output.close();
            assertEquals(sent, fake.log().size(), String.join("\n", fake.log()));
            assertEquals(9 << 20, fake.objects().get("k").bytes().length);
        }

        @Test
        void testAbortLeavesNothingAndNoOpenUpload() {
            final var output = ok(storage.create(at("k")));
            ok(output.write(filled(9 << 20, 1)));
            assertEquals(1, fake.open());
            output.abort();
            assertTrue(fake.objects().isEmpty());
            assertEquals(0, fake.open());
        }

        @Test
        void testAFailedCompletionAbortsTheUploadAndStaysFailed() {
            fake.fault(request -> completion(request) ? FakeS3.error(400, "InvalidPart") : null);
            final var output = ok(storage.create(at("k")));
            ok(output.write(filled(9 << 20, 1)));
            failsWith(output.commit(), Kind.IO);
            failsWith(output.commit(), Kind.IO);
            assertTrue(fake.objects().isEmpty());
            assertEquals(0, fake.open());
        }

        @Test
        void testACompletionFailingWithStatus200IsRetried() {
            final var failed = new AtomicBoolean();
            fake.fault(request -> completion(request) && !failed.getAndSet(true) ? FakeS3.error(200, "InternalError")
                    : null);
            final var output = ok(storage.create(at("k")));
            ok(output.write(filled(9 << 20, 1)));
            ok(output.commit());
            assertTrue(failed.get());
            assertEquals(9 << 20, fake.objects().get("k").bytes().length);
        }

        @Test
        void testACompletionWhoseResponseWasLostStillSucceeds() {
            final var lost = new AtomicBoolean();
            fake.fault(request -> {
                if (completion(request) && !lost.getAndSet(true)) {
                    // The server completes the upload, then the response is lost.
                    fake.send(request, Duration.ofSeconds(1));
                    return FakeS3.error(503, "ServiceUnavailable");
                }
                return null;
            });
            final var output = ok(storage.create(at("k")));
            ok(output.write(filled(9 << 20, 1)));
            ok(output.commit());
            assertTrue(lost.get());
            assertEquals(9 << 20, fake.objects().get("k").bytes().length);
        }

        @Test
        void testAWriteAfterCloseIsInvalid() {
            final var output = ok(storage.create(at("k")));
            ok(output.commit());
            failsWith(output.write(bytes("x")), Kind.INVALID, "Write after close: s3://bucket/k");
        }

        /**
         * A commit after an abort publishes nothing and is INVALID, as in the other storages.
         */
        @Test
        void testACommitAfterAnAbortIsInvalid() {
            final var output = ok(storage.create(at("k")));
            ok(output.write(bytes("x")));
            output.abort();
            failsWith(output.commit(), Kind.INVALID, "Close after abort: s3://bucket/k");
            assertTrue(fake.objects().isEmpty());
        }

        /**
         * A whole part within one write is sent from the caller's array, uncopied.
         */
        @Test
        void testAWholePartIsSentFromTheCallersBytes() {
            final var bodies = new ArrayList<byte[]>();
            fake.fault(request -> {
                if (request.uri().getRawQuery() != null && request.uri().getRawQuery().contains("partNumber")) {
                    bodies.add(request.body());
                }
                return null;
            });
            final var data = filled(17 << 20, 3);
            final var output = ok(storage.create(at("k")));
            ok(output.write(data));
            ok(output.commit());
            assertEquals(3, bodies.size());
            assertSame(data, bodies.getFirst());
            assertSame(data, bodies.get(1));
            assertArrayEquals(data, fake.objects().get("k").bytes());
        }

        /**
         * A failed part keeps its failure; a close then aborts and publishes nothing.
         */
        @Test
        void testAFailedPartClosedPublishesNothing() {
            fake.fault(request -> "PUT".equals(request.method()) ? FakeS3.error(400, "InvalidPart") : null);
            final var output = ok(storage.create(at("k")));
            failsWith(output.write(filled(8 << 20, 1)), Kind.IO);
            assertEquals(0, fake.open());
            output.close();
            assertTrue(fake.objects().isEmpty());
            assertEquals(0, fake.open());
        }

        /**
         * An output closed without a commit publishes nothing and leaves no upload open.
         */
        @Test
        void testAnOutputClosedUncommittedPublishesNothing() {
            final var output = ok(storage.create(at("k")));
            ok(output.write(filled(9 << 20, 2)));
            output.close();
            assertTrue(fake.objects().isEmpty());
            assertEquals(0, fake.open());
        }
    }

    @Test
    void testAWriteToAnInvalidBucketIsInvalidBeforeAnyRequest() {
        final var sent = new ArrayList<Request>();
        final var storage = on((request, timeout) -> {
            sent.add(request);
            return Result.fail(Kind.IO, "offline");
        });
        final var location = Location.parse("s3://a b/key").value();
        final var message = "Invalid S3 bucket name \"a b\"";
        assertEquals(message, failsWith(storage.create(location), Kind.INVALID).message());
        assertEquals(message, failsWith(storage.publish(location, new byte[1]), Kind.INVALID).message());
        assertEquals(message, failsWith(storage.open(location), Kind.INVALID).message());
        assertEquals(message, failsWith(storage.stat(location), Kind.INVALID).message());
        assertEquals(message, failsWith(storage.delete(location), Kind.INVALID).message());
        try (var entries = storage.list(location, true)) {
            assertEquals(message, failsWith(entries.findFirst().orElseThrow(), Kind.INVALID).message());
        }
        assertTrue(sent.isEmpty(), sent::toString);
    }
}
