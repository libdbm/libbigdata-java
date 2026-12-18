package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.format.arrow.internal.Flat;
import com.libdbm.bigdata.format.arrow.internal.Frames;
import com.libdbm.bigdata.format.arrow.internal.Messages;
import com.libdbm.bigdata.format.arrow.internal.Messages.Block;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.ByteArrayOutputStream;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link ArrowReader}'s storage reads, {@code schema}, {@code read} and {@code batches}: the footer by range, each
 * block by its offset under the block cap, the materialization caps, the projection pushed into the decode, the
 * filter check, and the file closed on every path. The files are written through storage by {@link ArrowWriter}.
 */
class ReaderTests {

    private static final ArrowReader READER = new ArrowReader(ArrowOptions.defaults());

    private static final Location AT = Location.parse("mem://test/t.arrow").value();

    private static final ScanOptions NONE = ScanOptions.builder().maxRows(null).maxBytes(null).build();

    // The table of int64 ids.
    private static Table ids(final long count) {
        final var values = LongStream.range(0, count).boxed().toList();
        return ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, values, false))),
                new Schema(List.of(Field.of("id", DataType.INT64, false)))));
    }

    private static Column column(final String name, final DataType type, final boolean nullable,
            final Object... values) {
        return ok(ListColumn.of(name, type, Arrays.asList(values), nullable));
    }

    // A store holding the file of table, written in batches of rows.
    private static Watched stored(final Table table, final int rows) {
        final var storage = new Watched(new MemoryStorage());
        ok(new ArrowWriter(ArrowOptions.builder().rows(rows).build()).write(storage, AT, table));
        return storage;
    }

    private static Watched stored(final Table table) {
        return stored(table, ArrowOptions.defaults().rows());
    }

    private static List<Result<Table, ErrorDetails>> drain(final Stream<Result<Table, ErrorDetails>> stream) {
        try (stream) {
            return stream.toList();
        }
    }

    private static List<Table> tables(final Stream<Result<Table, ErrorDetails>> stream) {
        return drain(stream).stream().map(result -> ok(result)).toList();
    }

    private static ScanOptions projected(final String... names) {
        return ScanOptions.builder().projection(List.of(names)).build();
    }

    // The int64 ids of a table's id column, across tables.
    private static List<Object> values(final List<Table> tables) {
        final var out = new ArrayList<Object>();
        tables.forEach(table -> out.addAll(table.column("id").value().orElseThrow().values()));
        return out;
    }

    @Test
    void testADateFileFromAnEarlierVersionStillReadsAsDays() throws URISyntaxException {
        final var path = Path.of(Objects.requireNonNull(ReaderTests.class.getResource("arrow_date_without_unit.arrow"))
                .toURI());
        final var table = ok(READER.read(new LocalStorage(), Location.file(path.toString()), ScanOptions.defaults()));
        assertEquals(List.of(Instant.parse("2020-01-01T00:00:00Z"), Instant.parse("1969-12-31T00:00:00Z")),
                table.column("d").value().orElseThrow().values());
    }

    @Test
    void testAWideBatchReadsWithMaxRowsNull() {
        final var rows = 1_000_000;
        final var values = LongStream.range(0, rows).boxed().toList();
        final var fields = new ArrayList<Field>();
        final var columns = new ArrayList<Column>();
        for (var c = 0; c < 11; c++) {
            fields.add(Field.of("c" + c, DataType.INT64, false));
            columns.add(ok(IntegerColumn.of("c" + c, DataType.INT64, values, false)));
        }
        // One batch, so its nodes together declare 11M rows.
        final var storage = stored(ok(Table.of("t", columns, new Schema(fields))), rows);
        final var table = ok(READER.read(storage, AT, ScanOptions.builder().maxRows(null).build()));
        assertEquals(rows, table.size());
        assertEquals((long) rows - 1, table.column("c10").value().orElseThrow().value(rows - 1));
    }

    @Test
    void testALimitGivesTheFirstRowsThroughEitherOverload() {
        final var storage = stored(ids(1000), 100);
        final byte[] bytes;
        try (var input = ok(storage.open(AT))) {
            bytes = ok(input.read(0, (int) input.length()));
        }
        for (final var limit : List.of(0, 1, 150, 1000, 2000)) {
            final var options = ScanOptions.builder().limit(limit).build();
            final var expected = LongStream.range(0, Math.min(limit, 1000)).boxed().<Object>map(id -> id).toList();
            assertEquals(expected, values(List.of(ok(READER.read(storage, AT, options)))), "storage, " + limit);
            assertEquals(expected, values(List.of(ok(READER.read(bytes, options)))), "bytes, " + limit);
        }
    }

    @Test
    void testAFileOverTheRowCapIsALimit() {
        final var storage = stored(ids(1000), 100);
        failsWith(READER.read(storage, AT, ScanOptions.builder().maxRows(250L).build()), Kind.LIMIT,
                "Arrow file exceeds maxRows=250");
        failsWith(READER.read(storage, AT, ScanOptions.builder().maxBytes(4000L).build()), Kind.LIMIT,
                "Arrow file exceeds maxBytes=4000");
        assertEquals(1000, ok(READER.read(storage, AT, ScanOptions.builder().maxRows(1000L).build())).size());
        assertEquals(storage.opened.get(), storage.closed.get());
    }

    @Test
    void testAReadJoinsEveryBatch() {
        final var table = ok(READER.read(stored(ids(250), 100), AT, ScanOptions.defaults()));
        assertEquals("arrow_table", table.name());
        assertEquals(LongStream.range(0, 250).boxed().toList(), table.column("id").value().orElseThrow().values());
    }

    @Test
    void testBatchesAreSlicedToTheirSize() {
        final var storage = stored(ids(250), 100);
        final var tables = tables(READER.batches(storage, AT, 30, ScanOptions.defaults()));
        assertEquals(List.of(30, 30, 30, 10, 30, 30, 30, 10, 30, 20), tables.stream().map(Table::size).toList());
        assertTrue(tables.stream().allMatch(table -> table.name().equals("arrow_batch")));
        assertEquals(LongStream.range(0, 250).boxed().toList(), values(tables));
        assertEquals(1, storage.closed.get());
    }

    @Test
    @Timeout(10)
    void testABatchSizeBelow1IsInvalid() {
        final var storage = stored(ids(10));
        failsWith(drain(READER.batches(storage, AT, 0, ScanOptions.defaults())).getFirst(), Kind.INVALID,
                "The batch size must be at least 1: 0");
        assertEquals(0, storage.opened.get());
    }

    @Test
    void testAnEmptyBatchYieldsNoTable() {
        // The bytes of an empty table hold one empty batch; its write is schema-only.
        final var storage = new Watched(new MemoryStorage());
        ok(storage.publish(AT, ok(FileTests.WRITER.bytes(ids(0)))));
        assertEquals(List.of(), tables(READER.batches(storage, AT, 10, ScanOptions.defaults())));
        assertEquals(List.of(), tables(READER.batches(stored(ids(0)), AT, 10, ScanOptions.defaults())));
    }

    @Test
    void testBatchesApplyTheBlockCapAndNoMaterializationCap() {
        final var storage = stored(ids(1000), 100);
        final var many = tables(READER.batches(storage, AT, 1000, ScanOptions.builder().maxRows(10L).build()));
        assertEquals(1000, values(many).size());
        final var results = drain(READER.batches(storage, AT, 1000, ScanOptions.builder().maxBytes(100L).build()));
        assertEquals(1, results.size());
        failsWith(results.getFirst(), Kind.LIMIT,
                "exceeds maxBytes=100; pass ScanOptions.builder().maxBytes(null)");
        assertEquals(storage.opened.get(), storage.closed.get());
    }

    @Test
    void testAFilterOnAMissingColumnIsInvalid() {
        final var storage = stored(ids(10));
        final var ghost = ScanOptions.builder().filter(RowFilter.compare("ghost", FilterOp.EQ, 1L)).build();
        failsWith(READER.read(storage, AT, ghost), Kind.INVALID, "Unknown column(s) in filter: ghost");
        failsWith(drain(READER.batches(storage, AT, 5, ghost)).getFirst(), Kind.INVALID,
                "Unknown column(s) in filter: ghost");
        // A filter on a column the file has prunes nothing.
        final var kept = ScanOptions.builder().filter(RowFilter.compare("id", FilterOp.LT, 0L)).build();
        assertEquals(10, ok(READER.read(storage, AT, kept)).size());
        assertEquals(storage.opened.get(), storage.closed.get());
    }

    @Test
    void testTheSchemaIsProjected() {
        final var table = ok(Table.of("t", List.of(column("a", DataType.INT64, false, 1L),
                column("b", DataType.STRING, true, "x")),
                new Schema(List.of(Field.of("a", DataType.INT64, false),
                        Field.of("b", DataType.STRING, true)))));
        final var storage = stored(table);
        assertEquals(new Schema(List.of(Field.of("b", DataType.STRING, true))),
                ok(READER.schema(storage, AT, projected("b"))));
        failsWith(READER.schema(storage, AT, projected("nope")), Kind.INVALID,
                "Unknown column(s) in projection: nope");
        failsWith(READER.read(storage, AT, projected("b", "nope", "z")), Kind.INVALID,
                "Unknown column(s) in projection: nope, z");
    }

    @Test
    void testAProjectionKeepsFileOrder() {
        final var table = ok(Table.of("t", List.of(column("a", DataType.INT64, false, 1L),
                column("b", DataType.STRING, true, "x"), column("c", DataType.INT64, true, 9L)),
                new Schema(List.of(Field.of("a", DataType.INT64, false), Field.of("b", DataType.STRING, true),
                        Field.of("c", DataType.INT64, true)))));
        final var read = ok(READER.read(stored(table), AT, projected("c", "a")));
        assertEquals(List.of("a", "c"), read.schema().names());
    }

    @Test
    void testAMissingFileIsMissing() {
        final var storage = new Watched(new MemoryStorage());
        failsWith(READER.read(storage, AT, ScanOptions.defaults()), Kind.MISSING);
        failsWith(READER.schema(storage, AT, ScanOptions.defaults()), Kind.MISSING);
        failsWith(drain(READER.batches(storage, AT, 10, ScanOptions.defaults())).getFirst(), Kind.MISSING);
    }

    @Test
    void testOptionsThatFailTheirCheckAreInvalidBeforeTheFileIsOpened() {
        final var storage = stored(ids(3));
        final var bad = new ArrowReader(ArrowOptions.builder().rows(0).build());
        final var message = "ArrowOptions.rows must be at least 1 (got 0)";
        failsWith(bad.schema(storage, AT, ScanOptions.defaults()), Kind.INVALID, message);
        failsWith(bad.read(storage, AT, ScanOptions.defaults()), Kind.INVALID, message);
        failsWith(drain(bad.batches(storage, AT, 10, ScanOptions.defaults())).getFirst(), Kind.INVALID, message);
        failsWith(bad.read(ok(new ArrowWriter(ArrowOptions.defaults()).bytes(ids(3)))), Kind.INVALID, message);
        final var scan = ArrowScan.builder(storage, AT).options(ArrowOptions.builder().rows(-1).build()).build();
        failsWith(scan.schema(), Kind.INVALID, "ArrowOptions.rows must be at least 1 (got -1)");
        failsWith(scan.read(ScanOptions.defaults()), Kind.INVALID, "ArrowOptions.rows");
        failsWith(drain(scan.batches(10, null, null)).getFirst(), Kind.INVALID, "ArrowOptions.rows");
        assertEquals(0, storage.opened.get());
    }

    @Test
    void testATinyFileIsCorrupt() {
        final var storage = new Watched(new MemoryStorage());
        // Data beginning with the magic is a file; anything else is read as a stream.
        final var tiny = Arrays.copyOf(new byte[]{'A', 'R', 'R', 'O', 'W', '1'}, 11);
        ok(storage.publish(AT, tiny));
        failsWith(READER.read(storage, AT, ScanOptions.defaults()), Kind.CORRUPT,
                "Not an Arrow IPC file (too small): 11 bytes");
        ok(storage.publish(Location.parse("mem://test/u.arrow").value(), Arrays.copyOf(tiny, 64)));
        failsWith(READER.schema(storage, Location.parse("mem://test/u.arrow").value(), ScanOptions.defaults()),
                Kind.CORRUPT, "Not an Arrow IPC file (missing ARROW1 magic)");
        assertEquals(storage.opened.get(), storage.closed.get());
    }

    @Test
    void testABlockOutsideTheFileIsCorruptBeforeItIsRead() {
        final var table = ids(10);
        final var bytes = ok(FileTests.WRITER.bytes(table));
        // The footer rebuilt with its block's body made far longer than the file.
        final var size = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getInt(bytes.length - 10);
        final var start = bytes.length - 10 - size;
        final var block = Messages.footer(new Flat(bytes, start, size)).blocks().getFirst();
        final var out = new ByteArrayOutputStream();
        out.write(bytes, 0, start);
        out.writeBytes(Frames.tail(Messages.footer(table.schema().fields(), List.of(new Block(block.offset(),
                block.metadata(), 1L << 40)))));
        final var storage = new Watched(new MemoryStorage());
        ok(storage.publish(AT, out.toByteArray()));
        final var error = failsWith(READER.read(storage, AT, NONE), Kind.CORRUPT);
        assertTrue(error.message().startsWith("Corrupt Arrow footer block"), error::message);
        // The leading magic, the tail and the footer: the block is never read.
        assertEquals(3, storage.reads.get());
    }

    @Test
    void testTheFileIsClosedOnEveryPath() {
        final var storage = stored(ids(300), 100);
        ok(READER.read(storage, AT, ScanOptions.defaults()));
        ok(READER.schema(storage, AT, ScanOptions.defaults()));
        failsWith(READER.read(storage, AT, projected("nope")), Kind.INVALID);
        failsWith(drain(READER.batches(storage, AT, 10, projected("nope"))).getFirst(), Kind.INVALID);
        // A stream closed before its end, and one read to its end.
        try (var stream = READER.batches(storage, AT, 10, ScanOptions.defaults())) {
            ok(stream.iterator().next());
        }
        // A stream read to its end closes the file though the stream is never closed.
        READER.batches(storage, AT, 10, ScanOptions.defaults()).forEach(result -> ok(result));
        assertEquals(6, storage.opened.get());
        assertEquals(6, storage.closed.get());
    }

    @Test
    void testAReadFailureEndsTheStreamAndClosesTheFile() {
        final var reads = new AtomicInteger();
        final var storage = new Watched(new MemoryStorage(
                (operation, location) -> operation == Fault.Operation.READ && reads.incrementAndGet() > 4
                        ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "disk gone"), false))
                        : Optional.empty()));
        ok(new ArrowWriter(ArrowOptions.builder().rows(100).build()).write(storage, AT, ids(300)));
        // The stream is never closed: its failure closes the file.
        final var results = new ArrayList<Result<Table, ErrorDetails>>();
        READER.batches(storage, AT, 100, ScanOptions.defaults()).forEach(results::add);
        assertEquals(2, results.size());
        ok(results.getFirst());
        failsWith(results.get(1), Kind.IO, "disk gone");
        assertEquals(1, storage.closed.get());
        failsWith(READER.read(storage, AT, ScanOptions.defaults()), Kind.IO, "disk gone");
        assertEquals(2, storage.closed.get());
    }

    /**
     * A storage that counts the inputs it opens and closes, and the reads made through them.
     */
    private static final class Watched implements Storage {

        private final Storage inner;
        private final AtomicInteger opened = new AtomicInteger();
        private final AtomicInteger closed = new AtomicInteger();
        private final AtomicInteger reads = new AtomicInteger();

        Watched(final Storage inner) {
            this.inner = inner;
        }

        @Override
        public String scheme() {
            return inner.scheme();
        }

        @Override
        public Result<Input, ErrorDetails> open(final Location location) {
            return inner.open(location).map(input -> {
                opened.incrementAndGet();
                return new Input() {
                    @Override
                    public long length() {
                        return input.length();
                    }

                    @Override
                    public Result<byte[], ErrorDetails> read(final long offset, final int count) {
                        reads.incrementAndGet();
                        return input.read(offset, count);
                    }

                    @Override
                    public Stream<Result<byte[], ErrorDetails>> stream(final long offset) {
                        return input.stream(offset);
                    }

                    @Override
                    public void close() {
                        closed.incrementAndGet();
                        input.close();
                    }
                };
            });
        }

        @Override
        public Result<Output, ErrorDetails> create(final Location location) {
            return inner.create(location);
        }

        @Override
        public Result<Void, ErrorDetails> publish(final Location location, final byte[] bytes) {
            return inner.publish(location, bytes);
        }

        @Override
        public Stream<Result<Entry, ErrorDetails>> list(final Location prefix, final boolean recursive) {
            return inner.list(prefix, recursive);
        }

        @Override
        public Result<Optional<Entry>, ErrorDetails> stat(final Location location) {
            return inner.stat(location);
        }

        @Override
        public Result<Void, ErrorDetails> delete(final Location location) {
            return inner.delete(location);
        }

        @Override
        public Result<Location, ErrorDetails> confine(final Location root, final Location location) {
            return inner.confine(root, location);
        }
    }

    @Nested
    class ZeroBodyRead {

        @Test
        void testAnEmptyTableRoundTripsWithoutAWholeFileSlurp() {
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64, true)));
            final var back = ok(READER.read(stored(Table.empty("t", schema)), AT, ScanOptions.defaults()));
            assertEquals(0, back.size());
            assertEquals(DataType.INT64, back.schema().field("id").orElseThrow().type());
        }
    }

    @Nested
    class Contracts {

        @Test
        void testReadMaxBytesTinyRejectsAnOversizedBlockPreDecode() {
            final var storage = stored(ids(1000));
            final var error = failsWith(READER.read(storage, AT, ScanOptions.builder().maxBytes(1L).build()),
                    Kind.LIMIT, "exceeds maxBytes=1; pass ScanOptions.builder().maxBytes(null)");
            assertTrue(error.message().startsWith("Arrow record batch is "), error::message);
            // The leading magic, the tail and the footer are read; the block is not.
            assertEquals(3, storage.reads.get());
            assertEquals(1000, ok(READER.read(storage, AT, NONE)).size());
        }

        @Nested
        class MetadataSafety {

            private static Field nest(final int depth) {
                var field = Field.of("leaf", DataType.INT64, true);
                for (var i = 0; i < depth; i++) {
                    field = Field.nested("s" + i, DataType.STRUCT, List.of(field));
                }
                return field;
            }

            @Test
            void testASchemaNestedPastTheDepthCapThrowsNotStackOverflow() {
                final var storage = stored(Table.empty("t", new Schema(List.of(nest(Limits.DEPTH + 30)))));
                failsWith(READER.schema(storage, AT, ScanOptions.defaults()), Kind.CORRUPT,
                        "Arrow schema nesting exceeds depth " + Limits.DEPTH);
            }

            @Test
            void testAModestlyNestedSchemaStillReads() {
                final var storage = stored(Table.empty("t", new Schema(List.of(nest(5)))));
                assertEquals("s4", ok(READER.schema(storage, AT, ScanOptions.defaults())).fields().getFirst().name());
            }

            @Test
            void testReadSchemaReturnsTheFooterSchemaWithoutDecodingABatch() {
                final var table = ok(Table.of("t", List.of(column("a", DataType.INT64, true, 1L, 2L),
                        column("b", DataType.STRING, true, "x", "y")),
                        new Schema(List.of(
                                Field.of("a", DataType.INT64, true), Field.of("b", DataType.STRING, true)))));
                final var storage = stored(table);
                assertEquals(List.of("a", "b"), ok(READER.schema(storage, AT, ScanOptions.defaults())).names());
                // The leading magic, the tail and the footer only.
                assertEquals(3, storage.reads.get());
            }
        }
    }

    @Nested
    class OutOfCore {

        @Nested
        class ArrowLazyReadBatches {

            @Test
            void testYieldsOneTablePerRecordBatchBlockWithCorrectData() {
                final var tables = tables(READER.batches(stored(ids(250), 100), AT, 10_000, ScanOptions.defaults()));
                assertEquals(3, tables.size());
                assertEquals(List.of(100, 100, 50), tables.stream().map(Table::size).toList());
                assertEquals(LongStream.range(0, 250).boxed().toList(), values(tables));
            }

            @Test
            void testMatchesWholeFileRead() {
                final var storage = stored(ids(200), 100);
                final var whole = ok(READER.read(storage, AT, ScanOptions.defaults()));
                final var streamed = values(tables(READER.batches(storage, AT, 10_000, ScanOptions.defaults())));
                assertEquals(whole.column("id").value().orElseThrow().values(), streamed);
            }
        }
    }

    @Nested
    class Pushdown {

        // The rows of the batches of the file of table, projected to names.
        private static List<Map<String, Object>> rows(final Table table, final String... names) {
            final var out = new ArrayList<Map<String, Object>>();
            tables(READER.batches(stored(table), AT, 10_000, projected(names))).forEach(t -> out.addAll(t.rows()));
            return out;
        }

        private static Map<String, Object> row(final Object... pairs) {
            final var out = new LinkedHashMap<String, Object>();
            for (var i = 0; i < pairs.length; i += 2) {
                out.put((String) pairs[i], pairs[i + 1]);
            }
            return out;
        }

        @Test
        void testArrowProjectionYieldsOnlySelectedColumns() {
            final var table = ok(Table.of("t", List.of(column("a", DataType.INT64, false, 1L, 2L),
                    column("b", DataType.STRING, false, "x", "y"), column("c", DataType.INT64, false, 9L, 8L)),
                    new Schema(List.of(Field.of("a", DataType.INT64, false), Field.of("b", DataType.STRING, false),
                            Field.of("c", DataType.INT64, false)))));
            assertEquals(List.of(row("a", 1L, "c", 9L), row("a", 2L, "c", 8L)), rows(table, "a", "c"));
        }

        @Test
        void testArrowSkipDecodeKeepsLaterColumnsAlignedPastANestedOne() {
            final var tags = Field.nested("tags", DataType.LIST, List.of(Field.of("item", DataType.INT64, true)));
            final var table = ok(Table.of("t", List.of(column("a", DataType.INT64, false, 1L, 2L),
                    column("tags", DataType.LIST, true, List.of(1L, 2L), List.of(3L)),
                    column("z", DataType.INT64, false, 70L, 80L)),
                    new Schema(List.of(
                            Field.of("a", DataType.INT64, false), tags, Field.of("z", DataType.INT64, false)))));
            assertEquals(List.of(row("a", 1L, "z", 70L), row("a", 2L, "z", 80L)), rows(table, "a", "z"));
        }

        @Nested
        class ProjectionOfAnUnknownColumnFailsLoud {

            @Test
            void testArrowReaderThrowsWasSilentNarrowing() {
                final var results = drain(READER.batches(stored(ids(1)), AT, 10_000, projected("id", "nope")));
                failsWith(results.getLast(), Kind.INVALID, "Unknown column(s) in projection: nope");
            }
        }
    }
}
