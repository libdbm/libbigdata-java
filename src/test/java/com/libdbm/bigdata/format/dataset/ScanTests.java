package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

import static com.libdbm.bigdata.format.dataset.DiscoveryTests.LOCAL;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.ids;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.parquet;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@link DatasetScan}: its schema is the unified schema from the files' footers with no batch read, its count adds the
 * files' footer counts when its filter names partition columns alone, and its batches check the size as every
 * reader's do.
 */
class ScanTests {

    /**
     * Two partitions: {@code k=0} of {@code id} and {@code v}, {@code k=1} of {@code id} and {@code w}.
     */
    private static Location dataset(final Path directory) {
        parquet(directory.resolve("k=0/a.parquet"), ids(0, 1, 2));
        parquet(directory.resolve("k=1/b.parquet"), ok(Table.rows("t", List.of(Map.of("id", 3L, "w", "x")))));
        return Location.file(directory.toString());
    }

    @Test
    void testTheSchemaIsTheUnifiedSchemaWithNoBatchRead(@TempDir final Path directory) {
        final var location = dataset(directory);
        final var counters = new Counters();
        final var schema = counters.measure(() -> ok(DatasetScan.builder(LOCAL, location).build().schema()));
        assertEquals(List.of("id", "v", "k", "w"), schema.orElseThrow().names());
        assertEquals(0, counters.columns.get(), "no column read");
        assertEquals(2, counters.footers.get(), "each footer parsed once");
        final var projected = ok(DatasetScan.builder(LOCAL, location).columns(List.of("w", "id")).build().schema());
        assertEquals(List.of("w", "id"), projected.orElseThrow().names());
        failsWith(DatasetScan.builder(LOCAL, location).columns(List.of("id", "ghost")).build().schema(),
                Kind.INVALID, "Unknown column(s) in projection: ghost");
    }

    @Test
    void testTheCountAddsTheFilesFooterCountsForAFilterOnTheKeysAlone(@TempDir final Path directory) {
        final var location = dataset(directory);
        final var counters = new Counters();
        assertEquals(OptionalLong.of(4), counters.measure(() -> ok(DatasetScan.builder(LOCAL, location).build()
                .count())));
        assertEquals(OptionalLong.of(1), counters.measure(() -> ok(DatasetScan.builder(LOCAL, location)
                .filter(RowFilter.compare("k", FilterOp.EQ, 1L)).build().count())));
        assertEquals(0, counters.columns.get(), "no column read");
        assertEquals(OptionalLong.empty(), ok(DatasetScan.builder(LOCAL, location)
                .filter(RowFilter.compare("id", FilterOp.GE, 1L)).build().count()));
        assertEquals(OptionalLong.empty(), ok(DatasetScan.builder(LOCAL, location)
                .filter(RowFilter.and(List.of(RowFilter.compare("k", FilterOp.EQ, 1L),
                        RowFilter.compare("w", FilterOp.EQ, "x"))))
                .build().count()));
    }

    @Test
    void testABatchSizeBelow1IsTheStreamsOnlyElement(@TempDir final Path directory) {
        final var scan = DatasetScan.builder(LOCAL, dataset(directory)).build();
        try (var batches = scan.batches(0, null, null)) {
            final var all = batches.toList();
            assertEquals(1, all.size());
            failsWith(all.getFirst(), Kind.INVALID, "The batch size must be at least 1: 0");
        }
        // Checked before the files, so a scan that keeps none is INVALID too.
        final var none = DatasetScan.builder(LOCAL, Location.file(directory.toString()))
                .filter(RowFilter.compare("k", FilterOp.EQ, 9L)).build();
        try (var batches = none.batches(0, null, null)) {
            failsWith(batches.toList().getFirst(), Kind.INVALID, "The batch size must be at least 1: 0");
        }
    }

    /**
     * A read conforms to a pinned schema, as the scan's schema and batches do.
     */
    @Test
    void testAReadConformsToAPinnedSchema(@TempDir final Path directory) {
        final var pinned = new Schema(List.of(Field.of("id", DataType.INT64, true), Field.of("w", DataType.STRING,
                true)));
        final var scan = DatasetScan.builder(LOCAL, dataset(directory)).options(DatasetOptions.builder()
                .schema(pinned).build()).build();
        assertEquals(List.of("id", "w"), ok(scan.schema()).orElseThrow().names());
        final var table = ok(scan.read(ScanOptions.defaults()));
        assertEquals(List.of("id", "w"), table.schema().names());
        assertEquals(4, table.size());
    }
}
