package com.libdbm.bigdata.storage.s3;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Pending;
import com.libdbm.bigdata.storage.Prepared;
import com.libdbm.bigdata.storage.internal.Prepares;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static com.libdbm.bigdata.storage.s3.FakeS3.at;
import static com.libdbm.bigdata.storage.s3.ReadTests.bytes;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * Tests the commit of an {@link S3Storage}'s prepared write: a replace is one {@code CopyObject}, and a copy whose
 * reply is lost is settled by the target's content.
 */
class PreparedS3Tests {

    private FakeS3 fake;
    private S3Storage storage;

    @BeforeEach
    void setup() {
        fake = new FakeS3();
        storage = fake.storage("http://store.test:9000", true, 2);
    }

    private static Prepared staged(final Result<Pending, ErrorDetails> prepared, final String text) {
        try (var pending = ok(prepared)) {
            ok(pending.write(bytes(text)));
            return ok(pending.stage());
        }
    }

    @Test
    void testAReplaceIsOneCopy() {
        ok(storage.publish(at("t.json"), bytes("old")));
        final var write = staged(storage.prepare(at("t.json"), "tx1", false), "new");
        final var puts = new ArrayList<String>();
        fake.fault(request -> {
            if (request.method().equals("PUT")) {
                puts.add(request.uri().getRawPath() + " from " + request.header("x-amz-copy-source"));
            }
            return null;
        });
        ok(write.commit());
        assertEquals(List.of("/bucket/t.json from /bucket/.t.json.tx1.staged"), puts);
        assertEquals("new", fake.text("t.json"));
        assertFalse(fake.objects().containsKey(".t.json.tx1.staged"));
    }

    @Test
    void testAnObjectOverTheCopyLimitIsCopiedThroughAnUpload() {
        final var write = staged(Prepares.prepare(storage, at("t.json"), "tx1", false, storage.mover(2)), "new");
        final var copies = new AtomicInteger();
        fake.fault(request -> {
            if (request.header("x-amz-copy-source") != null) {
                copies.incrementAndGet();
            }
            return null;
        });
        ok(write.commit());
        assertEquals(0, copies.get());
        assertEquals("new", fake.text("t.json"));
    }

    @Test
    void testALostCopyThatLandedIsOk() {
        final var write = staged(storage.prepare(at("t.json"), "tx1", false), "new");
        fake.fault(request -> {
            if (request.header("x-amz-copy-source") == null) {
                return null;
            }
            fake.fault(null);
            fake.send(request, null);
            return FakeS3.lost();
        });
        ok(write.commit());
        assertEquals("new", fake.text("t.json"));
    }

    @Test
    void testALostCopyThatDidNotLandIsIndeterminate() {
        final var write = staged(storage.prepare(at("t.json"), "tx1", false), "new");
        fake.fault(request -> request.header("x-amz-copy-source") == null ? null : FakeS3.lost());
        failsWith(write.commit(), Kind.INDETERMINATE);
        fake.fault(null);
        assertFalse(ok(write.committed()));
    }

    @Test
    void testACopyFailingInItsBodyIsAnError() {
        final var write = staged(storage.prepare(at("t.json"), "tx1", false), "new");
        fake.fault(request -> request.header("x-amz-copy-source") == null ? null
                : FakeS3.reply(200, "<Error><Code>InternalError</Code><Message>x</Message></Error>"));
        assertFalse(write.commit().ok());
        assertFalse(fake.objects().containsKey("t.json"));
    }
}
