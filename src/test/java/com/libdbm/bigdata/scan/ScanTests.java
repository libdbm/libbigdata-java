package com.libdbm.bigdata.scan;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Limits;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the default {@link Scan#read}, which drains the scan's batches into one table, and {@link ScanOptions}.
 */
class ScanTests {

    private static final Schema SCHEMA = new Schema(List.of(Field.of("a", DataType.INT64),
            Field.of("b", DataType.INT64)));

    private static Table table(final long... values) {
        final var list = new ArrayList<Long>();
        for (final var value : values) {
            list.add(value);
        }
        final var a = IntegerColumn.of("a", DataType.INT64, list).value();
        final var b = IntegerColumn.of("b", DataType.INT64, list).value();
        return Table.of("t", List.of(a, b), SCHEMA).value();
    }

    @Test
    void testReadConcatenatesTheBatches() {
        final var scan = new Fixed(SCHEMA, List.of(Result.ok(table(1, 2)), Result.ok(table(3))));
        final var table = scan.read(ScanOptions.defaults()).value();
        assertEquals(3, table.size());
        assertEquals(3L, table.column("a").value().orElseThrow().value(2));
        assertTrue(scan.closed.get());
        assertEquals(Scan.BATCH, scan.size);
    }

    @Test
    void testReadPassesTheProjectionAndFilterThrough() {
        final var scan = new Fixed(SCHEMA, List.of(Result.ok(table(1))));
        final var filter = RowFilter.nulls("a", false);
        assertTrue(scan.read(ScanOptions.builder().projection(List.of("a")).filter(filter).build()).ok());
        assertEquals(List.of("a"), scan.projection);
        assertEquals(filter, scan.filter);
    }

    @Test
    void testReadEnforcesTheRowCapWithTheLimitsMessage() {
        final var scan = new Fixed(SCHEMA, List.of(Result.ok(table(1, 2)), Result.ok(table(3, 4))));
        final var error = scan.read(ScanOptions.builder().maxRows(3L).build()).error();
        assertEquals(Kind.LIMIT, error.kind());
        assertEquals(Limits.enforce(4, 0, 3L, null, "Scan result").error().message(), error.message());
        assertTrue(scan.closed.get());
    }

    @Test
    void testReadEnforcesTheByteCap() {
        final var batch = table(1, 2, 3);
        final var scan = new Fixed(SCHEMA, List.of(Result.ok(batch)));
        final var cap = batch.memory();
        assertEquals(Kind.LIMIT, scan.read(ScanOptions.builder().maxBytes(cap).build()).error().kind());
        assertTrue(new Fixed(SCHEMA, List.of(Result.ok(batch))).read(ScanOptions.builder().maxBytes(cap * 2)
                .build()).ok());
    }

    @Test
    void testNullCapsAreUnbounded() {
        final var scan = new Fixed(SCHEMA, List.of(Result.ok(table(1, 2)), Result.ok(table(3, 4))));
        assertEquals(4, scan.read(ScanOptions.builder().maxRows(null).maxBytes(null).build()).value().size());
    }

    @Test
    void testAFailedBatchEndsTheReadWithItsError() {
        final var scan = new Fixed(SCHEMA, List.of(Result.ok(table(1)), Result.fail(Kind.CORRUPT, "bad page"),
                Result.ok(table(2))));
        final var error = scan.read(ScanOptions.defaults()).error();
        assertEquals(Kind.CORRUPT, error.kind());
        assertEquals("bad page", error.message());
        assertTrue(scan.closed.get());
    }

    @Test
    void testAnEmptySourceReadsAsAnEmptyTableOfTheProjectedSchema() {
        final var empty = new Fixed(SCHEMA, List.of()).read(ScanOptions.builder().projection(List.of("b")).build())
                .value();
        assertEquals(0, empty.size());
        assertEquals(List.of("b"), empty.schema().fields().stream().map(Field::name).toList());
        final var reordered = new Fixed(SCHEMA, List.of()).read(ScanOptions.builder().projection(List.of("b", "a"))
                .build()).value();
        assertEquals(List.of("b", "a"), reordered.schema().fields().stream().map(Field::name).toList());
        final var unknown = new Fixed(SCHEMA, List.of()).read(ScanOptions.builder().projection(List.of("b", "zz"))
                .build());
        assertEquals(Kind.INVALID, unknown.error().kind());
        assertEquals("Unknown column(s) in projection: zz", unknown.error().message());
        final var none = new Fixed(null, List.of()).read(ScanOptions.defaults()).value();
        assertEquals(0, none.size());
        assertEquals(List.of(), none.schema().fields());
    }

    @Test
    void testTheOptionsDefaultToTheLibraryCaps() {
        final var options = ScanOptions.defaults();
        assertEquals(Limits.ROWS, options.maxRows());
        assertEquals(Limits.BYTES, options.maxBytes());
        assertNull(options.projection());
        assertNull(options.filter());
        assertNull(options.limit());
        assertEquals(10_000, Scan.BATCH);
        assertEquals(options, ScanOptions.builder().build());
    }

    @Test
    void testTheOptionsCopyTheirProjection() {
        final var projection = new ArrayList<>(List.of("a"));
        final var options = ScanOptions.builder().projection(projection).build();
        projection.add("b");
        assertEquals(List.of("a"), options.projection());
    }

    @Test
    void testReadStopsAtTheLimitAndClosesTheStream() {
        final var pulled = new AtomicInteger();
        final var scan = new Fixed(SCHEMA, List.of(Result.ok(table(1, 2)), Result.ok(table(3, 4)),
                Result.ok(table(5, 6))));
        final var limited = new Scan() {
            @Override
            public Result<Optional<Schema>, ErrorDetails> schema() {
                return scan.schema();
            }

            @Override
            public Stream<Result<Table, ErrorDetails>> batches(final int size, final List<String> projection,
                    final RowFilter filter) {
                return scan.batches(size, projection, filter).peek(batch -> pulled.incrementAndGet());
            }
        };
        final var table = limited.read(ScanOptions.builder().limit(3).build()).value();
        assertEquals(3, table.size());
        assertEquals(3L, table.column("a").value().orElseThrow().value(2));
        assertEquals(2, pulled.get());
        assertTrue(scan.closed.get());
    }

    @Test
    void testALimitOfZeroReadsNoRowsAndKeepsTheSchema() {
        final var table = new Fixed(SCHEMA, List.of(Result.ok(table(1)))).read(ScanOptions.builder().limit(0)
                .build()).value();
        assertEquals(0, table.size());
        assertEquals(2, table.schema().fields().size());
    }

    @Test
    void testTheCapsCountOnlyTheRowsKept() {
        final var scan = new Fixed(SCHEMA, List.of(Result.ok(table(1, 2, 3, 4))));
        assertEquals(2, scan.read(ScanOptions.builder().limit(2).maxRows(2L).build()).value().size());
    }

    @Test
    void testANegativeLimitIsAPrecondition() {
        assertThrows(IllegalArgumentException.class, () -> ScanOptions.builder().limit(-1).build());
    }

    /**
     * A scan over fixed batches that records what it was asked for and whether its stream was closed.
     */
    private static final class Fixed implements Scan {

        private final List<Result<Table, ErrorDetails>> batches;
        private final Schema schema;
        private final AtomicBoolean closed = new AtomicBoolean();
        private List<String> projection;
        private RowFilter filter;
        private int size;

        Fixed(final Schema schema, final List<Result<Table, ErrorDetails>> batches) {
            this.schema = schema;
            this.batches = batches;
        }

        @Override
        public Result<Optional<Schema>, ErrorDetails> schema() {
            return Result.ok(Optional.ofNullable(schema));
        }

        @Override
        public Stream<Result<Table, ErrorDetails>> batches(final int size, final List<String> projection,
                final RowFilter filter) {
            this.size = size;
            this.projection = projection;
            this.filter = filter;
            return batches.stream().onClose(() -> closed.set(true));
        }
    }
}
