package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Sketch;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.Sources;
import com.libdbm.bigdata.sql.internal.planner.QueryPlanner;
import com.libdbm.bigdata.sql.parser.SQLParser;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;

import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The statistics a join order is chosen by. A HyperLogLog sketch's
 * distinct counts within its error; each source's row count (in-memory tables, Parquet, Delta, Iceberg) and its
 * columns' profiles (distinct counts, least and greatest values); and a filter's estimate from them.
 */
class StatisticsTests {

    private static final int ROWS = 100_000;

    /**
     * {@code id} distinct, {@code g} 100 values, {@code s} 1,000 texts, {@code v} a double from 0 to 1,000.
     */
    private static Table table() {
        final var rows = new ArrayList<Map<String, Object>>(ROWS);
        for (var i = 0; i < ROWS; i++) {
            final var row = new HashMap<String, Object>();
            row.put("id", (long) i);
            row.put("g", (long) (i % 100));
            row.put("s", "s" + i % 1000);
            row.put("v", i / 100.0);
            rows.add(row);
        }
        return ok(Table.rows("t", rows, new Schema(List.of(Field.of("id", DataType.INT64), Field.of("g",
                DataType.INT64), Field.of("s", DataType.STRING), Field.of("v", DataType.FLOAT64)))));
    }

    private static PhysicalPlan plan(final Catalog catalog, final String sql) {
        return ok(new QueryPlanner(catalog, EngineOptions.defaults()).plan(ok(new SQLParser().parse(sql))));
    }

    private static void near(final long want, final OptionalLong got, final double error, final String label) {
        assertTrue(got.isPresent(), label + ": no estimate");
        assertTrue(Math.abs(got.getAsLong() - want) <= want * error, label + ": " + got.getAsLong() + " for "
                + want);
    }

    @Test
    void testASketchCountsDistinctValuesWithinItsError() {
        for (final var count : List.of(10, 1_000, 50_000, 1_000_000)) {
            final var numbers = new Sketch();
            final var texts = new Sketch();
            for (var repeat = 0; repeat < 3; repeat++) {
                for (var i = 0; i < count; i++) {
                    numbers.add((long) i * 7919);
                    texts.add("key-" + i);
                }
            }
            near(count, OptionalLong.of(numbers.estimate()), 0.05, "numbers " + count);
            near(count, OptionalLong.of(texts.estimate()), 0.05, "texts " + count);
        }
        final var empty = new Sketch();
        empty.add(null);
        assertEquals(0, empty.estimate());
    }

    @Test
    void testAnInMemoryTableIsProfiledAndItsFiltersEstimated() {
        final var catalog = new Catalog();
        catalog.register("t", table());
        final var all = plan(catalog, "SELECT id, g, s, v FROM t");
        assertEquals(OptionalLong.of(ROWS), all.estimate());
        near(ROWS, all.profile(0).distinct(), 0.05, "id");
        near(100, all.profile(1).distinct(), 0.05, "g");
        near(1000, all.profile(2).distinct(), 0.05, "s");
        assertEquals(0L, all.profile(0).low());
        assertEquals((long) ROWS - 1, all.profile(0).high());
        assertEquals("s0", all.profile(2).low());
        // Filters: an equality, an IN, ranges, both together, and what nothing is known of.
        near(1000, plan(catalog, "SELECT id FROM t WHERE g = 5").estimate(), 0.1, "g = 5");
        near(3000, plan(catalog, "SELECT id FROM t WHERE g IN (1, 2, 3)").estimate(), 0.1, "g IN");
        near(25_000, plan(catalog, "SELECT id FROM t WHERE id < 25000").estimate(), 0.01, "id <");
        near(10_000, plan(catalog, "SELECT id FROM t WHERE 900 < v").estimate(), 0.01, "900 < v");
        near(250, plan(catalog, "SELECT id FROM t WHERE id < 25000 AND g = 5").estimate(), 0.1, "AND");
        near(30_000, plan(catalog, "SELECT id FROM t WHERE s LIKE 's1%'").estimate(), 0.01, "LIKE");
    }

    @Test
    void testAnIcebergTablesRowsAreItsSnapshotsTotal() throws URISyntaxException {
        // pyiceberg's table: its current snapshot's summary gives total-records 5. libbigdata's own writer gives
        // none, so its tables have no estimate.
        final var base = Path.of(Objects.requireNonNull(IcebergOptions.class.getResource(
                "/com/libdbm/bigdata/format/iceberg/README.md")).toURI()).getParent();
        final var catalog = new Catalog();
        ok(Sources.register(catalog, "i", new Sources.Target(new LocalStorage(), Location.file(base.resolve(
                "pyiceberg_written").toString())), "i", EngineOptions.defaults()));
        assertEquals(OptionalLong.of(5), plan(catalog, "SELECT * FROM i").estimate());
    }

    @Test
    void testAnIcebergTableWrittenHereGivesItsRows() {
        // Its snapshot summaries give total-records, summed from the manifest list's row counts.
        final var storage = new MemoryStorage();
        final var root = ok(Location.parse("mem://b/iceberg"));
        final var writer = new IcebergWriter(IcebergOptions.defaults());
        ok(writer.write(storage, root, table()));
        final var catalog = new Catalog();
        ok(Sources.register(catalog, "i", new Sources.Target(storage, root), "i", EngineOptions.defaults()));
        assertEquals(OptionalLong.of(ROWS), plan(catalog, "SELECT id FROM i").estimate());
        ok(writer.write(storage, root, table()));
        final var again = new Catalog();
        ok(Sources.register(again, "i", new Sources.Target(storage, root), "i", EngineOptions.defaults()));
        assertEquals(OptionalLong.of(2L * ROWS), plan(again, "SELECT id FROM i").estimate());
    }

    @Test
    void testAFilesRowsAndProfilesComeFromItsMetadata() {
        final var storage = new MemoryStorage();
        final var parquet = ok(Location.parse("mem://b/t.parquet"));
        ok(new ParquetWriter(ParquetOptions.builder().rows(ROWS / 4).build()).write(storage, parquet, table()));
        final var delta = ok(Location.parse("mem://b/delta"));
        ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, delta, table()));
        final var catalog = new Catalog();
        for (final var entry : List.of(Map.entry("p", parquet), Map.entry("d", delta))) {
            ok(Sources.register(catalog, entry.getKey(), new Sources.Target(storage, entry.getValue()),
                    entry.getKey(), EngineOptions.defaults()));
            final var all = plan(catalog, "SELECT id, g FROM " + entry.getKey());
            assertEquals(OptionalLong.of(ROWS), all.estimate(), entry.getKey());
        }
        // A Parquet file's least and greatest values from its row groups' statistics, which estimate a range.
        final var all = plan(catalog, "SELECT id, v FROM p");
        assertEquals(0L, all.profile(0).low());
        assertEquals((long) ROWS - 1, all.profile(0).high());
        assertEquals(999.99, all.profile(1).high());
        near(25_000, plan(catalog, "SELECT id FROM p WHERE id < 25000").estimate(), 0.01, "p id <");
        // Our writer writes no distinct counts: an equality keeps the fixed share.
        assertTrue(all.profile(0).distinct().isEmpty());
        near(30_000, plan(catalog, "SELECT id FROM p WHERE g = 5").estimate(), 0.01, "p g =");
    }
}
