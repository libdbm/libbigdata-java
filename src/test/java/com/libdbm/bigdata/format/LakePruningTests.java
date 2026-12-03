package com.libdbm.bigdata.format;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.dataset.DatasetOptions;
import com.libdbm.bigdata.format.dataset.DatasetReader;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaReader;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergReader;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Delta, Iceberg and dataset scans prune by bloom filters and page indexes as they read their Parquet
 * files, with nothing of their own beyond the filter. Each table is one file
 * of two row groups of 300,000 even, sorted ids, three pages a group, a bloom filter on {@code id}. An odd id inside
 * the second group's range is pruned in both groups, the first by its statistics and the second only by its bloom
 * filter; an even id in the first group prunes the second by its statistics and skips pages of the first, its rows
 * read fewer than the group's.
 */
class LakePruningTests {

    private static final int ROWS = 600_000;

    private static final ParquetOptions PARQUET = ParquetOptions.builder().rows(ROWS / 2).blooms(Set.of("id"))
            .build();

    private static Table table() {
        final var rows = LongStream.range(0, ROWS).mapToObj(i -> Map.<String, Object>of("id", i * 2)).toList();
        return ok(Table.rows("t", rows, new Schema(List.of(Field.of("id", DataType.INT64, false)))));
    }

    /**
     * Point lookups through {@code read}, checking the row groups and pages they skip.
     */
    private static void lookup(final Function<ScanOptions, Table> read) {
        final var odd = new Counters();
        final var none = odd.measure(() -> read.apply(scan(ROWS + 7L)));
        assertEquals(0, none.size());
        assertEquals(2, odd.pruned.get());
        // A scan's filter prunes: the rows of the pages kept come back, the match among them.
        final var even = new Counters();
        final var kept = even.measure(() -> read.apply(scan(200_000L)));
        final var filter = RowFilter.compare("id", FilterOp.EQ, 200_000L);
        assertEquals(List.of(Map.of("id", 200_000L)), kept.where(filter::matches).rows());
        assertEquals(1, even.pruned.get());
        assertTrue(even.pages.get() > 0, "pages skipped: " + even.pages.get());
        assertTrue(kept.size() < ROWS / 2, "rows read: " + kept.size());
    }

    private static ScanOptions scan(final long value) {
        return ScanOptions.builder().maxRows(null).filter(RowFilter.compare("id", FilterOp.EQ, value)).build();
    }

    @Test
    void testADeltaLookupSkipsRowGroupsAndPages() {
        final var storage = new MemoryStorage();
        final var root = ok(Location.parse("mem://b/delta"));
        ok(new DeltaWriter(DeltaOptions.builder().parquet(PARQUET).build()).write(storage, root, table()));
        final var reader = new DeltaReader(DeltaOptions.defaults());
        lookup(scan -> ok(reader.read(storage, root, scan)));
    }

    @Test
    void testAnIcebergLookupSkipsRowGroupsAndPages() {
        final var storage = new MemoryStorage();
        final var root = ok(Location.parse("mem://b/iceberg"));
        ok(new IcebergWriter(IcebergOptions.builder().parquet(PARQUET).build()).write(storage, root, table()));
        final var reader = new IcebergReader(IcebergOptions.defaults());
        lookup(scan -> ok(reader.read(storage, root, scan)));
    }

    @Test
    void testADatasetLookupSkipsRowGroupsAndPages() {
        final var storage = new MemoryStorage();
        final var root = ok(Location.parse("mem://b/dataset"));
        ok(new ParquetWriter(PARQUET).write(storage, ok(root.child("part.parquet")), table()));
        final var reader = new DatasetReader(DatasetOptions.defaults());
        lookup(scan -> ok(reader.read(storage, root, scan)));
    }
}
