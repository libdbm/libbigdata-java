package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Parquet leaves are told apart by their path segments, not a dotted name, so a top-level
 * column named {@code a.b} beside a struct {@code a} with a field {@code b} reads both as DuckDB does; a filter still
 * names a nested field by its dotted path; and a map that repeats a key in a row is corrupt, never read with entries
 * silently lost. The fixtures are pyarrow's: {@code {'a.b': [1, 2], 'a': [{'b': 10}, {'b':
 * 20}]}} and a map row {@code [('k', 1), ('k', 2)]}.
 */
class LeafNamesTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final Location DOTTED = Chunks.fixture("dotted_names.parquet");

    @TempDir
    Path directory;

    private static Table read(final Location location, final ScanOptions scan) {
        return ok(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, location, scan));
    }

    @Test
    void testATopLevelABBesideAStructA() {
        assertEquals(List.of(Map.of("a.b", 1L, "a", Map.of("b", 10L)), Map.of("a.b", 2L, "a", Map.of("b", 20L))),
                read(DOTTED, ScanOptions.defaults()).rows());
        final var pruned = read(DOTTED, ScanOptions.builder().filter(RowFilter.compare("a.b", FilterOp.GT, 1L))
                .build());
        assertTrue(pruned.rows().stream().anyMatch(row -> Long.valueOf(2).equals(row.get("a.b"))));
    }

    @Test
    void testAReferenceFileOfThatShapeReadsBackUnchanged() {
        final var source = read(DOTTED, ScanOptions.defaults());
        final var location = Location.file(directory.resolve("again.parquet").toString());
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, location, source));
        assertEquals(source.rows(), read(location, ScanOptions.defaults()).rows());
    }

    @Test
    void testAMapThatRepeatsAKeyInARowIsCorrupt() {
        failsWith(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, Chunks.fixture("map_repeated_keys.parquet"),
                ScanOptions.defaults()), Kind.CORRUPT, "Parquet map column \"m\" repeats the key k in one row");
    }

    /**
     * With no top-level column of that name, a filter's dotted name is the nested leaf's path.
     */
    @Test
    void testAFilterNamesANestedFieldByItsDottedPath() {
        final var scan = ScanOptions.builder().filter(RowFilter.compare("s.a", FilterOp.GT, 2000L)).build();
        final var table = read(Chunks.fixture("nested_pages.parquet"), scan);
        assertTrue(table.size() < 3000, () -> table.size() + " rows");
        assertTrue(table.rows().stream().anyMatch(row -> Long.valueOf(2999).equals(row.get("id"))));
    }

    /**
     * Both nested-read paths, the batches too, tell the leaves apart and refuse the repeated key.
     */
    @Test
    void testTheBatchesReadTheSameAsTheWholeRead() {
        try (var batches = new ParquetReader(ParquetOptions.defaults()).batches(LOCAL, DOTTED, 1,
                ScanOptions.defaults())) {
            assertEquals(read(DOTTED, ScanOptions.defaults()).rows(),
                    batches.flatMap(batch -> ok(batch).rows().stream()).toList());
        }
        try (var batches = new ParquetReader(ParquetOptions.defaults()).batches(LOCAL,
                Chunks.fixture("map_repeated_keys.parquet"), 10, ScanOptions.defaults())) {
            failsWith(batches.findFirst().orElseThrow(), Kind.CORRUPT, "repeats the key k in one row");
        }
    }
}
