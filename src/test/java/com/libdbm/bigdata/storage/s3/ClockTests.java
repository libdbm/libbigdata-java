package com.libdbm.bigdata.storage.s3;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.s3.internal.Reply;
import com.libdbm.bigdata.storage.s3.internal.Request;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static com.libdbm.bigdata.storage.s3.FakeS3.at;

/**
 * A request refused as signed at a time too far from the server's is signed again once
 * with the offset its reply's {@code Date} gives, and the storage keeps the offset for every request after.
 */
@Timeout(10)
class ClockTests {

    private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'");
    private static final DateTimeFormatter HTTP = DateTimeFormatter
            .ofPattern("EEE, dd MMM yyyy HH:mm:ss 'GMT'", Locale.ROOT).withZone(ZoneOffset.UTC);

    /**
     * How far the server's clock is ahead of this one.
     */
    private static final Duration AHEAD = Duration.ofHours(1);

    private FakeS3 fake;
    private S3Storage storage;

    /**
     * Whether {@code request} was signed more than 15 minutes from the server's time, as S3 refuses.
     */
    private static boolean skewed(final Request request) {
        final var signed = LocalDateTime.parse(request.header("x-amz-date"), STAMP).toInstant(ZoneOffset.UTC);
        return Duration.between(signed, Instant.now().plus(AHEAD)).abs().compareTo(Duration.ofMinutes(15)) > 0;
    }

    /**
     * S3's refusal of a skewed request: an error body, but for a HEAD, whose reply has none, and the server's date.
     */
    private static Result<Reply, ErrorDetails> refused(final Request request) {
        final var body = "HEAD".equals(request.method()) ? ""
                : "<Error><Code>RequestTimeTooSkewed</Code><Message>skewed</Message></Error>";
        return FakeS3.reply(403, body.getBytes(StandardCharsets.UTF_8), "date",
                HTTP.format(Instant.now().plus(AHEAD)));
    }

    @BeforeEach
    void setup() {
        fake = new FakeS3();
        fake.put("k", new byte[5]);
        storage = fake.storage("http://store.test:9000", true, 0);
    }

    @Test
    void testASkewedRequestIsSignedAgainOnceAndTheOffsetIsKept() {
        fake.fault(request -> skewed(request) ? refused(request) : null);
        assertEquals(5, ok(storage.open(at("k"))).length());
        assertEquals(2, fake.log().size());
        // Every later request, a HEAD among them, is signed with the offset.
        assertEquals(5, ok(storage.stat(at("k"))).orElseThrow().size());
        ok(storage.publish(at("p"), new byte[1]));
        assertEquals(4, fake.log().size());
    }

    @Test
    void testASkewedHeadWithNoBodyIsSignedAgainByItsDate() {
        fake.fault(request -> skewed(request) ? refused(request) : null);
        assertEquals(5, ok(storage.stat(at("k"))).orElseThrow().size());
        assertEquals(2, fake.log().size());
    }

    @Test
    void testAnUnsafeSkewedRequestIsSignedAgainToo() {
        fake.fault(request -> skewed(request) ? refused(request) : null);
        ok(storage.publish(at("p"), new byte[1]));
        assertEquals(2, fake.log().size());
    }

    @Test
    void testARequestStillSkewedIsNotSignedAgainTwice() {
        fake.fault(ClockTests::refused);
        failsWith(storage.open(at("k")), Kind.IO, "the local clock differs too much from the server's");
        assertEquals(2, fake.log().size());
    }

    /**
     * A 403 whose date is close to this clock is not a skew, and is not sent again.
     */
    @Test
    void testARefusalWithAnAgreeingDateIsNotSignedAgain() {
        fake.fault(request -> FakeS3.reply(403, new byte[0], "date", HTTP.format(Instant.now())));
        failsWith(storage.stat(at("k")), Kind.DENIED);
        // The HEAD, and the one-byte GET asking for its code.
        assertEquals(2, fake.log().size());
    }
}
