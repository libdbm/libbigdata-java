package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONReader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.atomic.AtomicInteger;

import static com.libdbm.bigdata.format.dataset.DiscoveryTests.LOCAL;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.READER;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.ids;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.parquet;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.values;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Partition pruning and projection: partition predicates pruning whole files, projections, a projection of an unknown
 * column, footers parsed once a file, a pruned read against the unpruned read filtered, the filter's terms on a
 * file's own columns reaching its reader, a pruned file opened for its schema alone, and a partition field's type
 * under a filter.
 */
class PruningTests {

    /**
     * The dataset at {@code path} read with {@code scan}.
     */
    static Table read(final Path path, final ScanOptions scan) {
        return ok(READER.read(LOCAL, Location.file(path.toString()), scan));
    }

    /**
     * The dataset at {@code path} read with {@code filter}.
     */
    static Table filtered(final Path path, final RowFilter filter) {
        return read(path, ScanOptions.builder().filter(filter).build());
    }

    /**
     * The rows of {@code table} {@code filter} matches, sorted by id.
     */
    private static List<Map<String, Object>> matching(final Table table, final RowFilter filter) {
        return table.rows().stream().filter(filter::matches)
                .sorted(Comparator.comparing(row -> (Long) row.get("id"))).toList();
    }

    /**
     * A pruned read holds every row the filter matches that the unpruned read holds, over filters on partition
     * columns, on file columns and on both, with AND, OR, IS NULL and IS NOT NULL: pruning skips only what cannot
     * match.
     */
    @Test
    void testAPrunedReadEqualsTheUnprunedReadFiltered(@TempDir final Path directory) {
        parquet(directory.resolve("year=2024/month=01/part.parquet"), ids(0, 1, 2, 3, 4));
        parquet(directory.resolve("year=2024/month=02/part.parquet"), ids(5, 6, 7, 8, 9));
        parquet(directory.resolve("year=2023/month=01/part.parquet"), ids(10, 11, 12, 13, 14));
        parquet(directory.resolve("year=2023/month=__HIVE_DEFAULT_PARTITION__/part.parquet"), ids(15, 16));
        final var whole = read(directory, ScanOptions.defaults());
        final var year = RowFilter.compare("year", FilterOp.EQ, 2024L);
        final var filters = List.of(year, RowFilter.compare("year", FilterOp.LT, 2024),
                RowFilter.compare("month", FilterOp.EQ, "02"), RowFilter.nulls("month", true),
                RowFilter.nulls("month", false), RowFilter.compare("id", FilterOp.GE, 7),
                RowFilter.and(List.of(year, RowFilter.compare("month", FilterOp.EQ, "01"))),
                RowFilter.and(List.of(year, RowFilter.compare("id", FilterOp.GE, 8))),
                RowFilter.or(List.of(RowFilter.compare("year", FilterOp.EQ, 2023), RowFilter.compare("id",
                        FilterOp.LT, 3))),
                RowFilter.or(List.of(RowFilter.nulls("month", true), RowFilter.compare("month", FilterOp.EQ, "02"))),
                RowFilter.and(List.of(RowFilter.or(List.of(year, RowFilter.compare("v", FilterOp.GT, 12.0))),
                        RowFilter.nulls("month", false))),
                RowFilter.compare("year", FilterOp.EQ, "2024"));
        for (final var filter : filters) {
            final var pruned = filtered(directory, filter);
            assertEquals(matching(whole, filter), matching(pruned, filter), filter.toString());
            assertEquals(whole.schema(), pruned.schema(), filter.toString());
        }
        assertEquals(10, filtered(directory, year).size());
        assertEquals(2, filtered(directory, RowFilter.nulls("month", true)).size());
    }

    /**
     * The filter's terms on a file's own columns reach its reader: a row group whose statistics rule out
     * {@code id >= 8} is pruned in a file the partition term keeps; and a file the partition values rule out is
     * opened for its schema alone, and each kept one is opened once.
     */
    @Test
    void testAFiltersTermsOnAFilesColumnsReachItsReader() {
        final var opened = new CopyOnWriteArraySet<String>();
        final var opens = new AtomicInteger();
        final var storage = new MemoryStorage((operation, location) -> {
            if (operation == Fault.Operation.OPEN) {
                opened.add(location.path());
                opens.incrementAndGet();
            }
            return Optional.empty();
        });
        final var root = ok(Location.parse("mem://b/p"));
        parquet(storage, ok(root.child("year=2024/month=01/part.parquet")), ids(0, 1, 2, 3, 4));
        parquet(storage, ok(root.child("year=2024/month=02/part.parquet")), ids(5, 6, 7, 8, 9));
        parquet(storage, ok(root.child("year=2023/month=01/part.parquet")), ids(10, 11, 12, 13, 14));
        opened.clear();
        opens.set(0);
        final var counters = new Counters();
        final var filter = RowFilter.and(List.of(RowFilter.compare("year", FilterOp.EQ, 2024),
                RowFilter.compare("id", FilterOp.GE, 8)));
        final var table = counters.measure(() -> ok(READER.read(storage, root, ScanOptions.builder().filter(filter)
                .build())));
        assertEquals(List.of(5L, 6L, 7L, 8L, 9L), values(table, "id"));
        assertEquals(1, counters.pruned.get());
        assertEquals(Set.of("p/year=2024/month=01/part.parquet", "p/year=2024/month=02/part.parquet",
                "p/year=2023/month=01/part.parquet"), opened);
        // Each kept file opened once, its schema read for the pushdown and its rows through that input; the skipped
        // file once for its schema.
        assertEquals(3, opens.get());
    }

    /**
     * A partition field has its key's type over every listed file, so {@code part IS NULL}, which keeps only the null
     * partition, gives an INT64 column as the unfiltered read does.
     */
    @Test
    void testAPartitionIsNullFilterKeepsTheKeysType(@TempDir final Path directory) {
        parquet(directory.resolve("part=5/f.parquet"), PartitionTests.one(1));
        parquet(directory.resolve("part=__HIVE_DEFAULT_PARTITION__/f.parquet"), PartitionTests.one(2));
        final var table = filtered(directory, RowFilter.nulls("part", true));
        assertEquals(List.of(2L), values(table, "v"));
        assertEquals(DataType.INT64, table.schema().field("part").orElseThrow().type());
        assertEquals(DataType.INT64, read(directory, ScanOptions.defaults()).schema().field("part").orElseThrow()
                .type());
    }

    /**
     * A filter on a partition key that replaces a file column of its name is judged by the key, not pushed into the
     * file, whose own column's statistics would prune the rows the key keeps.
     */
    @Test
    void testAFilterOnAKeyOverAFileColumnIsNotPushed(@TempDir final Path directory) {
        parquet(directory.resolve("k=a/f.parquet"), ok(Table.rows("t", List.of(Map.of("v", 1L, "k", "file")))));
        assertEquals(List.of(1L), values(filtered(directory, RowFilter.compare("k", FilterOp.EQ, "a")), "v"));
    }

    /**
     * A projected column no file has is INVALID, after the read.
     */
    @Test
    void testAnUnknownProjectedColumnIsInvalid(@TempDir final Path directory) {
        parquet(directory.resolve("k=1/a.parquet"), ids(1));
        failsWith(READER.read(LOCAL, Location.file(directory.toString()), ScanOptions.builder()
                .projection(List.of("id", "ghost", "nope")).build()), Kind.INVALID,
                "Unknown column(s) in projection: ghost, nope");
    }

    /**
     * A projection of partition keys alone reads the file's first column, so its
     * row count survives, and no other.
     */
    @Test
    void testAProjectionOfKeysAloneReadsOneColumnOfAFile(@TempDir final Path directory) {
        parquet(directory.resolve("k=1/a.parquet"), ids(1, 2));
        final var counters = new Counters();
        final var keys = counters.measure(() -> read(directory, ScanOptions.builder().projection(List.of("k"))
                .build()));
        assertEquals(List.of("k"), keys.schema().names());
        assertEquals(List.of(1L, 1L), values(keys, "k"));
        assertEquals(1, counters.columns.get());
    }

    @Nested
    class PartitionedDataset {

        @TempDir
        Path directory;

        @BeforeEach
        void setup() {
            parquet(directory.resolve("year=2024/month=01/part.parquet"), ids(0, 1, 2, 3, 4));
            parquet(directory.resolve("year=2024/month=02/part.parquet"), ids(5, 6, 7, 8, 9));
            parquet(directory.resolve("year=2023/month=01/part.parquet"), ids(10, 11, 12, 13, 14));
        }

        @Test
        void testAPartitionPredicatePrunesWholeFiles() {
            final var table = filtered(directory, RowFilter.compare("year", FilterOp.EQ, 2024));
            assertEquals(10, table.size());
            assertTrue(values(table, "year").stream().allMatch(year -> year.equals(2024L)));
        }

        @Test
        void testAnANDOfPartitionPredicatesNarrowsToOneFile() {
            final var table = filtered(directory, RowFilter.and(List.of(RowFilter.compare("year", FilterOp.EQ, 2024),
                    RowFilter.compare("month", FilterOp.EQ, "02"))));
            assertEquals(5, table.size());
            assertEquals(Set.of(5L, 6L, 7L, 8L, 9L), new HashSet<>(values(table, "id")));
        }

        @Test
        void testProjectionKeepsOnlyRequestedColumns() {
            final var table = read(directory, ScanOptions.builder().projection(List.of("id", "year")).build());
            assertEquals(List.of("id", "year"), table.schema().names());
        }
    }

    @Nested
    class Pushdown {

        @Nested
        class ProjectionOfAnUnknownColumnFailsLoud {

            @Test
            void testJSONReaderThrowsWasSilentNarrowing(@TempDir final Path directory) throws IOException {
                final var path = Files.writeString(directory.resolve("u.jsonl"), "{\"a\":1,\"b\":2}\n");
                try (var batches = new JSONReader(JSONOptions.builder().lines(true).build()).batches(LOCAL,
                        Location.file(path.toString()), 10_000, ScanOptions.builder()
                                .projection(List.of("a", "nope")).build(),
                        null)) {
                    failsWith(batches.toList().getLast(), Kind.INVALID);
                }
            }
        }
    }

    @Nested
    class FooterParsesPerFile {

        @TempDir
        Path directory;

        /**
         * Writes {@code a} = {@code base} and {@code b} = twice it as {@code name}.
         */
        private void write(final String name, final long base) {
            parquet(directory.resolve(name), ok(Table.rows("t", List.of(Map.of("a", base, "b", base * 2)))));
        }

        /**
         * The projected read of {@code a} with both caps off, counted.
         */
        private Counters projected(final List<String> names) {
            final var counters = new Counters();
            final var table = counters.measure(() -> read(directory, ScanOptions.builder().maxRows(null)
                    .maxBytes(null).projection(List.of("a")).build()));
            assertEquals(names.size(), table.size());
            assertEquals(List.of("a"), table.schema().names());
            return counters;
        }

        @Test
        void testTheEagerProjectedReadParsesEachFooterONCE() {
            for (var i = 0; i < 3; i++) {
                write("f" + i + ".parquet", i);
            }
            assertEquals(3, projected(List.of("f0", "f1", "f2")).footers.get());
        }

        @Test
        void testTheProjectionStillReachesTheReader() {
            write("g.parquet", 7);
            assertEquals(1, projected(List.of("g")).columns.get());
        }
    }
}
