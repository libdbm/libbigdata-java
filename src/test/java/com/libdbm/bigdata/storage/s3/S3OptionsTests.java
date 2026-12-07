package com.libdbm.bigdata.storage.s3;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.s3.internal.Signer;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The options and credentials of an {@link S3Storage}, and their checks.
 */
class S3OptionsTests {

    /**
     * The access key an {@code Authorization} header names.
     */
    private static final Pattern KEY = Pattern.compile(".*Credential=(\\w+)/.*");

    /**
     * The form of {@code x-amz-date}.
     */
    private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'")
            .withZone(ZoneOffset.UTC);

    private static S3Options.Builder valid() {
        return S3Options.builder().region("us-east-1").credentials(new Credentials("AKID", "TOPSECRET", "TOKEN"));
    }

    @Test
    void testTheDefaults() {
        final var options = S3Options.defaults();
        assertNull(options.endpoint());
        assertFalse(options.path());
        assertEquals(8 << 20, options.part());
        assertEquals(3, options.retries());
        assertEquals(Duration.ofSeconds(60), options.timeout());
        assertTrue(valid().build().check().ok());
    }

    @Test
    void testCheckNamesWhatIsOutOfRange() {
        failsWith(S3Options.defaults().check(), Kind.INVALID, "S3Options.region is required");
        failsWith(S3Options.builder().region("r").build().check(), Kind.INVALID, "S3Options.credentials");
        failsWith(valid().part((5 << 20) - 1).build().check(), Kind.INVALID,
                "S3Options.part must be at least 5 MiB (got 5242879)");
        assertTrue(valid().part(5 << 20).build().check().ok());
        failsWith(valid().retries(-1).build().check(), Kind.INVALID, "S3Options.retries");
        failsWith(valid().timeout(Duration.ZERO).build().check(), Kind.INVALID, "S3Options.timeout");
        failsWith(valid().endpoint(URI.create("ftp://store.test")).build().check(), Kind.INVALID,
                "S3Options.endpoint");
        assertTrue(valid().endpoint(URI.create("http://store.test:9000")).build().check().ok());
    }

    /**
     * The idle bound is 30 s and the connections 64, and both are checked.
     */
    @Test
    void testTheIdleBoundAndTheConnectionsAreDecisionSixs() {
        assertEquals(Duration.ofSeconds(30), S3Options.defaults().idle());
        assertEquals(64, S3Options.defaults().connections());
        failsWith(valid().idle(Duration.ZERO).build().check(), Kind.INVALID,
                "S3Options.idle must be more than zero (got PT0S)");
        failsWith(valid().connections(0).build().check(), Kind.INVALID,
                "S3Options.connections must be at least 1 (got 0)");
        assertTrue(valid().connections(1).build().check().ok());
    }

    /**
     * An endpoint with a path needs path-style addressing; virtual-hosted, it is refused, never its path silently
     * dropped.
     */
    @Test
    void testAnEndpointWithAPathNeedsPathStyle() {
        failsWith(valid().endpoint(URI.create("https://gateway.test/s3")).build().check(), Kind.INVALID,
                "S3Options.endpoint with a path needs path-style addressing (got https://gateway.test/s3)");
        assertTrue(valid().endpoint(URI.create("https://gateway.test/s3")).path(true).build().check().ok());
        assertTrue(valid().endpoint(URI.create("https://gateway.test/")).build().check().ok());
        assertTrue(valid().endpoint(URI.create("https://gateway.test")).build().check().ok());
    }

    /**
     * An endpoint's path is the start of every request's path, and is signed with it.
     */
    @Test
    void testAnEndpointPathStartsEveryRequest() {
        for (final var endpoint : List.of("http://gateway.test:9000/s3", "http://gateway.test:9000/s3/")) {
            final var fake = new FakeS3();
            final var storage = fake.storage(endpoint, true, 0);
            final var signatures = new ArrayList<String>();
            fake.fault(request -> {
                if ("HEAD".equals(request.method())) {
                    final var time = Instant.from(STAMP.parse(request.header("x-amz-date")));
                    final var signed = new Signer(new Credentials("AKID", "TOPSECRET"), "us-east-1").sign("HEAD",
                            "/s3/bucket/k", Map.of(), Map.of("host", "gateway.test:9000"),
                            request.header("x-amz-content-sha256"), time);
                    signatures.add(signed.get("authorization") + " " + request.header("authorization"));
                }
                return null;
            });
            ok(storage.publish(FakeS3.at("k"), new byte[]{1}));
            ok(storage.stat(FakeS3.at("k")));
            final var listed = storage.list(Location.parse("s3://bucket").value()).toList();
            assertFalse(listed.isEmpty());
            assertEquals("PUT /s3/bucket/k", fake.log().get(0));
            assertEquals("HEAD /s3/bucket/k", fake.log().get(1));
            assertTrue(fake.log().get(2).startsWith("GET /s3/bucket?"), fake.log().get(2));
            final var pair = signatures.getFirst().split(" (?=AWS4)");
            assertEquals(pair[0], pair[1]);
        }
    }

    /**
     * Credentials given as a supplier are asked for once a signing, so keys that
     * rotate (an STS session renewed) sign every request after the rotation.
     */
    @Test
    void testRotatingCredentialsAreAskedForOnceASigning() {
        final var fake = new FakeS3();
        final var calls = new AtomicInteger();
        final Supplier<Credentials> rotating = () -> {
            final var call = calls.incrementAndGet();
            return new Credentials("AKID" + call, "TOPSECRET" + call, "TOKEN" + call);
        };
        final var storage = new S3Storage(S3Options.builder().region("us-east-1").credentials(rotating)
                .endpoint(URI.create("http://store.test:9000")).path(true).retries(2).build(), fake);
        final var keys = new ArrayList<String>();
        fake.fault(request -> {
            keys.add(KEY.matcher(request.header("authorization")).replaceAll("$1") + " "
                    + request.header("x-amz-security-token"));
            return keys.size() == 1 ? FakeS3.error(503, "SlowDown") : null;
        });
        assertTrue(ok(storage.stat(FakeS3.at("k"))).isEmpty());
        ok(storage.delete(FakeS3.at("k")));
        assertEquals(List.of("AKID1 TOKEN1", "AKID2 TOKEN2", "AKID3 TOKEN3"), keys);
        assertEquals(3, calls.get());
    }

    /**
     * A supplier that fails or gives none fails the request, naming no secret, sending nothing.
     */
    @Test
    void testASupplierThatFailsOrGivesNoneFailsTheRequest() {
        final var fake = new FakeS3();
        final Supplier<Credentials> broken = () -> {
            throw new IllegalStateException("TOPSECRET");
        };
        final var failed = failsWith(new S3Storage(valid().credentials(broken)
                .endpoint(URI.create("http://store.test:9000")).path(true).build(), fake).stat(FakeS3.at("k")),
                Kind.IO);
        assertEquals("S3 stat of s3://bucket/k failed: the credentials supplier threw IllegalStateException",
                failed.message());
        assertFalse(failed.message().contains("TOPSECRET"));
        // Nor in its cause, which a logger prints with its message.
        assertNull(failed.cause());
        failsWith(new S3Storage(valid().credentials(() -> null).endpoint(URI.create("http://store.test:9000"))
                .path(true).build(), fake).stat(FakeS3.at("k")), Kind.DENIED,
                "S3 stat of s3://bucket/k failed: the credentials supplier gave none");
        assertTrue(fake.log().isEmpty());
    }

    @Test
    void testCredentialsNeverShowTheSecretOrTheToken() {
        final var options = valid().build();
        assertEquals("Credentials(AKID)", options.credentials().toString());
        assertFalse(options.toString().contains("TOPSECRET"));
        assertFalse(options.toString().contains("TOKEN"));
    }

    /**
     * A request timeout too long for nanoseconds is no limit: the request is sent.
     */
    @Test
    void testAForeverTimeoutIsNoLimit() {
        final var sent = new AtomicInteger();
        final var storage = new S3Storage(valid().timeout(Duration.ofSeconds(Long.MAX_VALUE))
                .idle(Duration.ofSeconds(Long.MAX_VALUE)).retries(0).build(), (request, timeout) -> {
                    sent.incrementAndGet();
                    return Result.fail(Kind.IO, "offline");
                });
        assertEquals(Kind.IO, storage.stat(Location.parse("s3://bucket/key").value()).error().kind());
        assertEquals(1, sent.get());
    }
}
