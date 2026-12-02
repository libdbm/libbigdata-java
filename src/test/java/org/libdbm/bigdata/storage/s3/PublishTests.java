package org.libdbm.bigdata.storage.s3;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Result;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.libdbm.bigdata.sql.Results.failsWith;
import static org.libdbm.bigdata.sql.Results.ok;
import static org.libdbm.bigdata.storage.s3.FakeS3.at;
import static org.libdbm.bigdata.storage.s3.ReadTests.bytes;

/**
 * Tests the publish of an {@link S3Storage}: a conditional PUT, its conflicts, retries and indeterminate outcomes.
 */
class PublishTests {

    private FakeS3 fake;
    private S3Storage storage;

    @BeforeEach
    void setup() {
        fake = new FakeS3(2, true);
        storage = fake.storage("http://store.test:9000", true, 2);
    }

    @Test
    void testCreatesAnAbsentObject() {
        ok(storage.publish(at("log/0.json"), bytes("{}")));
        assertEquals("{}", fake.text("log/0.json"));
    }

    @Test
    void testOfAnExistingObjectConflictsAndKeepsIt() {
        ok(storage.publish(at("k"), bytes("first")));
        assertEquals("Already exists: s3://bucket/k",
                failsWith(storage.publish(at("k"), bytes("second")), Kind.CONFLICT).message());
        assertEquals("first", fake.text("k"));
    }

    @Test
    void testSendsIfNoneMatch() {
        final var sent = new AtomicReference<String>();
        fake.fault(request -> {
            sent.set(request.header("if-none-match"));
            return null;
        });
        ok(storage.publish(at("k"), bytes("x")));
        assertEquals("*", sent.get());
    }

    @Test
    void testOfEmptyBytesCreatesAnEmptyObject() {
        ok(storage.publish(at("k"), new byte[0]));
        assertEquals(0, fake.objects().get("k").bytes().length);
    }

    @ParameterizedTest
    @ValueSource(strings = {"a server error", "a lost response"})
    void testAfterNameIsIndeterminateAndNeverRetried(final String name) {
        fake.fault(request -> "a server error".equals(name) ? FakeS3.reply(503, "") : FakeS3.lost());
        failsWith(storage.publish(at("k"), bytes("x")), Kind.INDETERMINATE);
        assertEquals(1, fake.log().stream().filter(line -> line.startsWith("PUT")).count());
    }

    /**
     * A 409 says another conditional write is in flight and this one did not take effect, so it is retried, and when
     * it never clears, INDETERMINATE, not CONFLICT: the other write may yet fail.
     */
    @Test
    void testAConcurrentConditionalWriteIsAConflict() {
        fake.fault(request -> FakeS3.error(409, "ConditionalRequestConflict"));
        assertEquals("S3 publish of s3://bucket/k met a concurrent conditional write (ConditionalRequestConflict) on"
                        + " every attempt: whether it exists now is unknown",
                failsWith(storage.publish(at("k"), bytes("x")), Kind.INDETERMINATE).message());
        assertEquals(3, fake.log().size());
    }

    /**
     * A concurrent conditional write that clears lets the retried publish land.
     */
    @Test
    void testAConditionalRequestConflictThatClearsPublishes() {
        final var calls = new AtomicInteger();
        fake.fault(request -> calls.getAndIncrement() == 0 ? FakeS3.error(409, "ConditionalRequestConflict") : null);
        ok(storage.publish(at("k"), bytes("x")));
        assertEquals("x", fake.text("k"));
        assertEquals(2, fake.log().size());
    }

    /**
     * Any other 409 is not retried.
     */
    @Test
    void testAnotherConflictIsNotRetried() {
        fake.fault(request -> FakeS3.error(409, "OperationAborted"));
        failsWith(storage.publish(at("k"), bytes("x")), Kind.IO, "OperationAborted");
        assertEquals(1, fake.log().size());
    }

    /**
     * A publish whose deadline passed may have landed, so it is INDETERMINATE, and never retried.
     */
    @Test
    void testAPublishTimedOutIsIndeterminate() {
        fake.fault(request -> Result.fail(Kind.TIMEOUT, "deadline"));
        assertEquals("S3 publish of s3://bucket/k may or may not have taken effect: timed out",
                failsWith(storage.publish(at("k"), bytes("x")), Kind.INDETERMINATE).message());
        assertEquals(1, fake.log().size());
        assertTrue(fake.objects().isEmpty());
    }
}
