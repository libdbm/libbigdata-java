package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Malformed;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import static com.libdbm.bigdata.sql.internal.Fixtures.decimals;
import static com.libdbm.bigdata.sql.internal.Fixtures.ints;
import static com.libdbm.bigdata.sql.internal.Fixtures.strings;
import static com.libdbm.bigdata.sql.internal.Fixtures.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link Batch}, {@link Deadline}, {@link Started} and {@link Operator#release}. The batch values are the
 * reference values for the same batch, captured by running a reference implementation.
 */
class BatchTests {

    private static Batch batch() {
        final var schema = new Schema(List.of(Field.of("a", DataType.INT64).withQualifier("t"),
                Field.of("s", DataType.STRING).withQualifier("t")));
        return new Batch(List.of(ints(1L, 2L, null, 4L).withName("a"),
                strings("apple", "banana", "avocado", null).withName("s")), schema, 4);
    }

    @Test
    void testFilterSliceAndConcat() {
        final var batch = batch();
        assertEquals("int64[1,null,4]", text(batch.filter(new boolean[]{true, false, true, true}).columns()
                .getFirst()));
        assertEquals("int64[2,null]", text(batch.slice(1, 3).columns().getFirst()));
        assertEquals(1, batch.slice(3, 10).rows());
        assertEquals(0, batch.slice(5, 2).rows());
        final var joined = Batch.concat(List.of(batch, batch.slice(0, 1)), batch.schema()).value();
        assertEquals("string[apple,banana,avocado,null,apple]", text(joined.columns().get(1)));
        assertEquals(5, joined.rows());
        assertSame(batch, Batch.concat(List.of(batch), batch.schema()).value());
        assertEquals(0, Batch.concat(List.of(), batch.schema()).value().rows());
    }

    @Test
    void testBatchMayHaveRowsWithoutColumns() {
        final var empty = new Batch(List.of(), new Schema(List.of()), 3);
        assertEquals(3, empty.rows());
        assertEquals(2, empty.slice(1, 3).rows());
        assertEquals(0, empty.memory());
    }

    @Test
    void testABatchRefusesANonNullFieldOverANull() {
        // A planning bug: the field says the column holds no NULL, and it does.
        final var schema = new Schema(List.of(Field.of("a", DataType.INT64, false)));
        final var error = assertThrows(RuntimeException.class, () -> new Batch(List.of(ints(1L, null)), schema, 2));
        assertEquals("Field a is non-nullable but its column holds a null", error.getMessage());
        assertEquals(1, new Batch(List.of(ints(1L)), schema, 1).rows());
        assertEquals(2, new Batch(List.of(ints(1L, null)), new Schema(List.of(Field.of("a", DataType.INT64))), 2)
                .rows());
    }

    @Test
    void testTheRefusalIsAnInternalErrorAtTheBoundary() {
        final var schema = new Schema(List.of(Field.of("a", DataType.INT64, false)));
        final var error = Runner.report(() -> Result.ok(new Batch(List.of(ints(1L, null)), schema, 2))).error();
        assertEquals(Kind.INVALID, error.kind());
        assertEquals("internal error in Batch.check", error.message());
        assertEquals("Field a is non-nullable but its column holds a null",
                assertInstanceOf(RuntimeException.class, error.cause()).getMessage());
    }

    @Test
    void testColumnAndSelect() {
        final var batch = batch();
        assertEquals("a", batch.column("a", "t").value().orElseThrow().name());
        assertEquals("a", batch.column("a", null).value().orElseThrow().name());
        assertTrue(batch.column("zz", null).value().isEmpty());
        assertEquals(List.of("s"), batch.select(List.of("s")).value().schema().names());
        assertEquals("ERR Field not found: zz", text(batch.select(List.of("zz"))));
    }

    @Test
    void testAmbiguousBareNameFails() {
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64).withQualifier("t"),
                Field.of("id", DataType.INT64).withQualifier("u")));
        final var batch = new Batch(List.of(ints(1L).withName("id"), ints(2L).withName("id")), schema, 1);
        assertEquals("ERR Ambiguous column \"id\" (qualify it, e.g. alias.id)", text(batch.column("id", null)));
        assertEquals(Kind.INVALID, Malformed.caught(() -> batch.select(List.of("id"))).error().kind());
        assertEquals("int64[2]", text(batch.column("id", "u").value().orElseThrow()));
    }

    @Test
    void testSchemaOfTakesMetadataFromTheTemplate() {
        final var columns = List.of(ints(1L).withName("a"), decimals(150L).withName("d"));
        final var template = new Schema(List.of(Field.decimal("d", 10, 2), Field.of("a", DataType.INT32),
                Field.of("z", DataType.STRING)));
        final var named = Batch.schema(columns, template);
        assertEquals(DataType.INT64, named.fields().getFirst().type());
        assertEquals(10, named.get(1).precision());
        assertEquals(2, named.get(1).scale());
        final var positional = Batch.schema(columns, new Schema(List.of(Field.of("a", DataType.INT32)
                .withQualifier("t"), Field.decimal("d", 12, 3).withQualifier("u"))));
        assertEquals("t", positional.fields().getFirst().qualifier());
        assertEquals(DataType.INT64, positional.fields().getFirst().type());
        assertEquals(3, positional.get(1).scale());
        assertEquals(List.of("a", "d"), Batch.schema(columns, null).names());
    }

    @Test
    void testDeadline() {
        assertTrue(Deadline.check().ok());
        assertTrue(Deadline.current().isEmpty());
        final var expired = new Deadline(Duration.ZERO);
        final var failed = expired.run(() -> {
            final var start = System.nanoTime();
            while (System.nanoTime() == start) {
                Thread.onSpinWait();
            }
            return Deadline.check();
        });
        assertEquals(Kind.TIMEOUT, failed.error().kind());
        assertEquals("Query exceeded its deadline", failed.error().message());
        assertEquals(Optional.of(Duration.ZERO), expired.remaining());
        final var open = new Deadline(Duration.ofHours(1));
        assertTrue(open.run(Deadline::check).ok());
        assertTrue(open.run(() -> Deadline.current().orElseThrow() == open));
        // Bound without a timeout too, so SQLEngine.cancel reaches it.
        final var none = new Deadline(null);
        assertTrue(none.run(() -> Deadline.current().orElseThrow() == none));
        assertTrue(none.run(Deadline::check).ok());
        assertTrue(new Deadline(null).remaining().isEmpty());
        assertFalse(Deadline.current().isPresent());
    }

    @Test
    void testStarted() {
        final var at = Instant.parse("2026-01-02T03:04:05Z");
        assertTrue(Started.current().isEmpty());
        assertEquals(at, Started.run(at, () -> Started.current().orElseThrow()));
        assertTrue(Started.current().isEmpty());
    }

    @Test
    void testReleaseRunsEveryStepAndReportsTheFirstFailure() {
        final var ran = new ArrayList<Integer>();
        final List<Supplier<Result<Void, ErrorDetails>>> steps = List.of(
                () -> {
                    ran.add(1);
                    return Result.ok(null);
                },
                () -> {
                    ran.add(2);
                    return Result.fail(Kind.IO, "first");
                },
                () -> {
                    ran.add(3);
                    return Result.fail(Kind.IO, "second");
                });
        assertEquals("first", Operator.release(steps).error().message());
        assertEquals(List.of(1, 2, 3), ran);
        assertTrue(Operator.release(List.of()).ok());
    }

    @Test
    void testReleaseRethrowsAfterEveryStep() {
        final var ran = new ArrayList<Integer>();
        final List<Supplier<Result<Void, ErrorDetails>>> steps = List.of(
                () -> {
                    throw new IllegalStateException("boom");
                },
                () -> {
                    ran.add(2);
                    throw new IllegalArgumentException("later");
                },
                () -> {
                    ran.add(3);
                    return Result.ok(null);
                });
        final var thrown = assertThrows(IllegalStateException.class, () -> Operator.release(steps));
        assertEquals("boom", thrown.getMessage());
        assertEquals(1, thrown.getSuppressed().length);
        assertEquals(List.of(2, 3), ran);
    }

    @Nested
    class RecordBatchSelectFailsLoudOnAnUnknownColumn {

        private static Batch batch() {
            final var schema = new Schema(List.of(Field.of("a", DataType.INT64, false),
                    Field.of("b", DataType.INT64, false)));
            return new Batch(List.of(ints(1L, 2L).withName("a"), ints(3L, 4L).withName("b")), schema, 2);
        }

        @Test
        void testSelectingAnExistingColumnWorks() {
            assertEquals(List.of("b"), batch().select(List.of("b")).value().schema().names());
        }

        @Test
        void testSelectingAMissingColumnThrowsWasSilentlySkipped() {
            final var selected = batch().select(List.of("a", "missing"));
            assertEquals(Kind.INVALID, selected.error().kind());
            assertEquals("ERR Field not found: missing", text(selected));
        }
    }

    @Nested
    class RecordBatchSelectAmbiguity {

        @Test
        void testSelectingAnAmbiguousBareNameThrows() {
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64).withQualifier("a"),
                    Field.of("id", DataType.INT64).withQualifier("b")));
            final var batch = new Batch(List.of(ints(1L).withName("id"), ints(2L).withName("id")), schema, 1);
            final var selected = Malformed.caught(() -> batch.select(List.of("id")));
            assertEquals(Kind.INVALID, selected.error().kind());
            assertEquals("ERR Ambiguous column \"id\" (qualify it, e.g. alias.id)", text(selected));
        }
    }
}
