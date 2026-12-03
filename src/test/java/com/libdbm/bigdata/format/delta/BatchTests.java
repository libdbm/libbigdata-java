package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.URISyntaxException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.ReaderTests.READER;
import static com.libdbm.bigdata.format.delta.ReaderTests.add;
import static com.libdbm.bigdata.format.delta.ReaderTests.metadata;
import static com.libdbm.bigdata.format.delta.ReaderTests.parquet;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.schema;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.ReplayTests.ROOT;
import static com.libdbm.bigdata.format.delta.ReplayTests.commit;
import static com.libdbm.bigdata.format.delta.ReplayTests.fixtures;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link DeltaReader#batches}: a deletion vector
 * across batches on {@code libbigdata_written}, every fixture's batches against its read, the size of each batch, the
 * projection pushed into the Parquet read, stored {@code TIME}s, a size below 1, and the failures that end the
 * stream.
 */
@Timeout(60)
class BatchTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    /**
     * Every element of {@code root}'s batches.
     */
    static List<Result<Table, ErrorDetails>> drain(final Storage storage, final Location root, final int size,
            final ScanOptions scan) {
        try (var stream = READER.batches(storage, root, size, scan)) {
            return stream.toList();
        }
    }

    /**
     * {@code root}'s batches, each asserted Ok.
     */
    static List<Table> batches(final Storage storage, final Location root, final int size, final ScanOptions scan) {
        return drain(storage, root, size, scan).stream().map(result -> ok(result)).toList();
    }

    /**
     * The rows of {@code tables} as sorted text.
     */
    static List<String> rows(final List<Table> tables) {
        return tables.stream().flatMap(table -> table.rows().stream()).map(String::valueOf).sorted().toList();
    }

    @Nested
    class Streaming {

        @Test
        void testADeletionVectorAppliesAcrossBatchesOfAWrittenTable() throws URISyntaxException {
            final var root = location(fixtures().resolve("libbigdata_written"));
            for (final var size : List.of(1, 3, 4, 100)) {
                final var tables = batches(LOCAL, root, size, ScanOptions.defaults());
                assertTrue(tables.stream().allMatch(table -> table.size() > 0 && table.size() <= size));
                final var ids = tables.stream()
                        .flatMap(table -> table.column("id").value().orElseThrow().values().stream())
                        .map(value -> (Long) value).sorted().toList();
                assertEquals(List.of(1L, 3L, 5L, 7L, 9L, 100L, 101L, 102L, 103L, 104L), ids, "size " + size);
                assertTrue(tables.stream().allMatch(table -> table.name().equals("delta")));
            }
        }

        @ParameterizedTest
        @ValueSource(strings = {"libbigdata_written", "spark_written", "spark4_written", "spark4_row_groups",
                "rs_checkpoint", "rs_multipart", "rs_cleaned", "rs_nested"})
        void testTheBatchesOfEachFixtureHoldItsRows(final String name) throws URISyntaxException {
            final var root = location(fixtures().resolve(name));
            final var read = ok(READER.read(LOCAL, root, ScanOptions.defaults()));
            for (final var size : List.of(1, 2, 1000)) {
                final var tables = batches(LOCAL, root, size, ScanOptions.defaults());
                assertEquals(rows(List.of(read)), rows(tables), name + " " + size);
                for (final var table : tables) {
                    assertEquals(read.schema(), table.schema());
                }
            }
        }

        @Test
        void testTheProjectionIsPushedIntoTheParquetRead() throws URISyntaxException {
            final var storage = new MemoryStorage();
            final var data = schema(Field.of("id", DataType.INT64), Field.of("name", DataType.STRING),
                    Field.of("extra", DataType.FLOAT64));
            parquet(storage, "a.parquet", table(data, List.of(row("id", 1L, "name", "a", "extra", 1.0))));
            parquet(storage, "b.parquet", table(data, List.of(row("id", 2L, "name", "b", "extra", 2.0))));
            final var full = schema(Field.of("id", DataType.INT64), Field.of("name", DataType.STRING),
                    Field.of("extra", DataType.FLOAT64), Field.of("part", DataType.STRING));
            commit(storage, 0, metadata(full, List.of("part"), Map.of()), add("a.parquet", Map.of("part", "x"), null),
                    add("b.parquet", Map.of("part", "y"), null));
            final var start = Counters.current().columns.get();
            final var ids = batches(storage, ROOT, 100, ScanOptions.builder().projection(List.of("part", "id"))
                    .build());
            // One column of each file's one row group: the partition column is in none.
            assertEquals(2, Counters.current().columns.get() - start);
            assertEquals(List.of("{id=1, part=x}", "{id=2, part=y}"), rows(ids));
            final var whole = Counters.current().columns.get();
            final var parts = batches(storage, ROOT, 100, ScanOptions.builder().projection(List.of("part")).build());
            // A file holding none of the projected columns still reads one, to count its rows.
            assertEquals(2, Counters.current().columns.get() - whole);
            assertEquals(List.of("{part=x}", "{part=y}"), rows(parts));
            final var rest = Counters.current().columns.get();
            batches(storage, ROOT, 100, ScanOptions.defaults());
            assertEquals(6, Counters.current().columns.get() - rest);
        }

        @Test
        void testStoredTimesAreDecodedInEachBatch() {
            final var storage = new MemoryStorage();
            final var stored = schema(Field.of("at", DataType.INT64).withMetadata(Map.of("extended.type", "time")));
            parquet(storage, "a.parquet", table(schema(Field.of("at", DataType.INT64)), List.of(row("at", 1L),
                    row("at", 2L), row("at", 3L))));
            commit(storage, 0, metadata(stored), add("a.parquet"));
            final var tables = batches(storage, ROOT, 2, ScanOptions.defaults());
            assertEquals(List.of(2, 1), tables.stream().map(Table::size).toList());
            assertEquals(List.of(Duration.ofNanos(1000), Duration.ofNanos(2000), Duration.ofNanos(3000)),
                    tables.stream().flatMap(table -> table.column("at").value().orElseThrow().values().stream())
                            .toList());
        }

        @Test
        void testAFileWhoseRowsAreAllDeletedGivesNoBatch() throws URISyntaxException {
            // spark_written's live file at version 2 keeps ids 0 to 4 of 10: with a batch of 5 rows, the second
            // Parquet batch is all deleted and is not given.
            final var tables = batches(LOCAL, location(fixtures().resolve("spark_written")), 5,
                    ScanOptions.defaults());
            assertEquals(List.of(5), tables.stream().map(Table::size).toList());
        }
    }

    @Nested
    class Failures {

        @Test
        void testASizeBelow1IsInvalidTheStreamsOnlyElement() throws URISyntaxException {
            final var root = location(fixtures().resolve("libbigdata_written"));
            for (final var size : List.of(0, -1)) {
                final var results = drain(LOCAL, root, size, ScanOptions.defaults());
                assertEquals(1, results.size());
                failsWith(results.getFirst(), Kind.INVALID, "The batch size must be at least 1: " + size);
            }
            // A table with no live files: the size is checked at the call, not by a data file's read.
            final var storage = new MemoryStorage();
            commit(storage, 0, metadata(schema(Field.of("id", DataType.INT64))));
            final var empty = drain(storage, ROOT, 0, ScanOptions.defaults());
            assertEquals(1, empty.size());
            failsWith(empty.getFirst(), Kind.INVALID, "The batch size must be at least 1: 0");
        }

        @Test
        void testAFailureBeforeTheFirstFileIsTheStreamsOnlyElement() {
            final var missing = drain(new MemoryStorage(), ROOT, 10, ScanOptions.defaults());
            assertEquals(1, missing.size());
            failsWith(missing.getFirst(), Kind.MISSING);
            final var storage = new MemoryStorage();
            commit(storage, 0, metadata(schema(Field.of("id", DataType.INT64))), add("gone.parquet"));
            final var unknown = drain(storage, ROOT, 10, ScanOptions.builder().projection(List.of("x")).build());
            assertEquals(1, unknown.size());
            failsWith(unknown.getFirst(), Kind.INVALID, "Unknown column(s) x in " + ROOT);
            final var invalid = new DeltaReader(DeltaOptions.builder().concurrency(0).build()).batches(storage,
                    ROOT, 10, ScanOptions.defaults()).toList();
            assertEquals(1, invalid.size());
            failsWith(invalid.getFirst(), Kind.INVALID, "concurrency");
        }

        @Test
        void testAnAbsentDataFileEndsTheStreamAfterTheFilesBeforeIt() {
            final var storage = new MemoryStorage();
            final var ids = schema(Field.of("id", DataType.INT64));
            parquet(storage, "a.parquet", table(ids, List.of(row("id", 1L), row("id", 2L))));
            commit(storage, 0, metadata(ids), add("a.parquet"), add("gone.parquet"), add("a.parquet"));
            final var results = drain(storage, ROOT, 1, ScanOptions.defaults());
            assertEquals(3, results.size());
            assertTrue(results.getFirst().ok() && results.get(1).ok());
            failsWith(results.get(2), Kind.MISSING);
        }

        @Test
        void testTheProtocolIsCheckedBeforeAnyBatch() {
            final var storage = new MemoryStorage();
            commit(storage, 0, ReaderTests.protocol(3, 7, List.of("variantType"), List.of()),
                    metadata(schema(Field.of("id", DataType.INT64))), add("gone.parquet"));
            final var results = drain(storage, ROOT, 10, ScanOptions.defaults());
            assertEquals(1, results.size());
            failsWith(results.getFirst(), Kind.UNSUPPORTED, "unsupported reader feature \"variantType\"");
        }

        @Test
        void testAStreamClosedEarlyReadsNoFurther() {
            final var storage = new MemoryStorage();
            final var ids = schema(Field.of("id", DataType.INT64));
            parquet(storage, "a.parquet", table(ids, List.of(row("id", 1L), row("id", 2L))));
            commit(storage, 0, metadata(ids), add("a.parquet"), add("gone.parquet"));
            try (var stream = READER.batches(storage, ROOT, 1, ScanOptions.defaults())) {
                final var first = stream.findFirst().orElseThrow();
                assertEquals(List.of(1L), ok(first).column("id").value().orElseThrow().values());
            }
            final var collected = new ArrayList<Long>();
            try (var stream = READER.batches(storage, ROOT, 1, ScanOptions.defaults())) {
                stream.limit(2).forEach(result -> collected.add((Long) ok(result).column("id").value().orElseThrow()
                        .value(0)));
            }
            // The absent file after them is never opened.
            assertEquals(List.of(1L, 2L), collected);
        }
    }
}
