package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.lang.ProcessBuilder.Redirect;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * A column chunk's bloom filter prunes a row group whose statistics keep it, for an equality and an
 * IN. A read's filter only skips row groups, so the rows it keeps that match are the
 * unpruned read's that do: pruning loses no match. The row groups skipped are counted, and a damaged filter is
 * CORRUPT. The files: one DuckDB 1.5.5 wrote (four row groups of 2,000 rows, every column's values
 * even, so an odd one inside its range passes the statistics and only a filter can prune it; bloom filters on f, s
 * and z in every group and on n in the first three, none on k), and parquet-testing's
 * {@code data_index_bloom_encoding_stats.parquet}.
 */
class BloomFilterTests {

    private static final ParquetReader READER = new ParquetReader(ParquetOptions.defaults());
    private static final ParquetOptions BLOOMS = ParquetOptions.builder().rows(1000)
            .blooms(Set.of("n", "r", "f", "s", "z")).build();

    private static byte[] resource(final String name) throws IOException {
        try (InputStream in = Objects.requireNonNull(BloomFilterTests.class.getResourceAsStream(name), name)) {
            return in.readAllBytes();
        }
    }

    private static Location file(final MemoryStorage storage, final byte[] bytes) {
        final var location = ok(Location.parse("mem://b/f.parquet"));
        ok(storage.publish(location, bytes));
        return location;
    }

    /**
     * {@code filter}'s rows of the file, and the row groups the read skipped.
     */
    private static Map.Entry<Table, Long> read(final byte[] bytes, final RowFilter filter) {
        final var storage = new MemoryStorage();
        final var location = file(storage, bytes);
        final var counters = new Counters();
        final var table = counters.measure(() -> ok(READER.read(storage, location,
                ScanOptions.builder().maxRows(null).filter(filter).build())));
        return Map.entry(table, counters.pruned.get());
    }

    /**
     * The rows of the file that match {@code filter}, from every row read, none skipped.
     */
    private static List<Map<String, Object>> unpruned(final byte[] bytes, final RowFilter filter) {
        final var storage = new MemoryStorage();
        final var location = file(storage, bytes);
        return ok(READER.read(storage, location, ScanOptions.builder().maxRows(null).build())).where(filter::matches)
                .rows();
    }

    private static RowFilter eq(final String column, final Object value) {
        return RowFilter.compare(column, FilterOp.EQ, value);
    }

    /**
     * Four row groups of 1,000 rows, every value even, NULLs in z: ints, longs, floats, doubles and text.
     */
    private static Table written() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 4000; i++) {
            final var row = new HashMap<String, Object>();
            row.put("n", (long) (i % 400) * 2);
            row.put("k", (long) (i % 500) * 2);
            row.put("r", (double) ((i % 100) * 2));
            row.put("f", (double) ((i % 200) * 2));
            row.put("s", "v" + (i % 300) * 2);
            row.put("z", i % 7 == 0 ? null : (long) (i % 100) * 2);
            rows.add(row);
        }
        return ok(Table.rows("t", rows, new Schema(List.of(Field.of("n", DataType.INT32), Field.of("k", DataType.INT64),
                Field.of("r", DataType.FLOAT32), Field.of("f", DataType.FLOAT64), Field.of("s", DataType.STRING),
                Field.of("z", DataType.INT64)))));
    }

    /**
     * The bytes of {@code location} in {@code storage}.
     */
    private static byte[] whole(final MemoryStorage storage, final Location location) {
        final var input = ok(storage.open(location));
        return ok(input.read(0, (int) input.length()));
    }

    private static boolean available(final String... command) {
        try {
            return new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(Redirect.DISCARD).start()
                    .waitFor() == 0;
        } catch (final IOException error) {
            return false;
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    @Test
    void testABloomFilterPrunesTheRowGroupsItProvesHoldNoMatch() throws IOException {
        final var bytes = resource("/com/libdbm/bigdata/format/blooms/duckdb_blooms.parquet");
        // Each filter, and the row groups the filters prune.
        final var cases = List.of(
                Map.entry(eq("s", "v0007"), 4L), Map.entry(eq("s", "v0008"), 0L),
                Map.entry(eq("f", 7.0), 4L), Map.entry(eq("f", 8.0), 0L),
                Map.entry(eq("z", 7L), 4L), Map.entry(eq("z", 8L), 0L),
                // The fourth group has no filter on n: its statistics keep it.
                Map.entry(eq("n", 7L), 3L),
                // No filter on k: no group is pruned.
                Map.entry(eq("k", 7L), 0L),
                // An IN, an OR of equalities: pruned only where every value is absent.
                Map.entry(RowFilter.or(List.of(eq("s", "v0007"), eq("s", "v0009"))), 4L),
                Map.entry(RowFilter.or(List.of(eq("s", "v0007"), eq("s", "v0008"))), 0L),
                // An AND: pruned where any part is.
                Map.entry(RowFilter.and(List.of(eq("k", 8L), eq("s", "v0007"))), 4L),
                // An integer literal in a double column compares as its double, 7.0, which is absent.
                Map.entry(eq("f", 7), 4L), Map.entry(eq("f", 8), 0L));
        for (final var entry : cases) {
            final var read = read(bytes, entry.getKey());
            assertEquals(entry.getValue(), read.getValue(), entry.getKey().toString());
            assertEquals(unpruned(bytes, entry.getKey()), read.getKey().where(entry.getKey()::matches).rows(),
                    entry.getKey().toString());
        }
    }

    @Test
    void testAParquetMrFilterPrunesAnAbsentText() throws IOException {
        final var bytes = resource("parquet-testing/data/data_index_bloom_encoding_stats.parquet");
        // "Hellow" lies between the column's min "Hello" and max "today": only the filter prunes it.
        for (final var entry : List.of(Map.entry("Hello", 0L), Map.entry("Hellow", 1L), Map.entry("today", 0L))) {
            final var filter = eq("String", entry.getKey());
            final var read = read(bytes, filter);
            assertEquals(entry.getValue(), read.getValue(), entry.getKey());
            assertEquals(unpruned(bytes, filter), read.getKey().where(filter::matches).rows(), entry.getKey());
        }
    }

    @Test
    void testADamagedFilterIsCorrupt() throws IOException {
        final var bytes = resource("/com/libdbm/bigdata/format/blooms/duckdb_blooms.parquet");
        // The first group's filter on s, at 193857: its numBytes, the zigzag varint 128 8 (512), made 513, not of
        // 32-byte blocks.
        bytes[193857 + 1] = (byte) 130;
        final var storage = new MemoryStorage();
        final var location = file(storage, bytes);
        failsWith(READER.read(storage, location, ScanOptions.builder().filter(eq("s", "v0007")).build()),
                Kind.CORRUPT, "A Parquet bloom filter of 513 bytes at 193857 is damaged");
    }

    @Test
    void testOnlyTheCandidatesAreJudged() throws IOException {
        final var bytes = resource("/com/libdbm/bigdata/format/blooms/duckdb_blooms.parquet");
        final var filter = eq("s", "v0007");
        final var storage = new MemoryStorage();
        final List<Integer> all;
        try (var file = ok(ParquetFile.open(storage, file(storage, bytes), ParquetOptions.defaults()))) {
            all = ok(file.groups(filter)).stream().map(ParquetFile.Group::index).toList();
            // In any order, a repeat judged once, the kept ones in file order: those of every group judged.
            final var chosen = ok(file.groups(filter, List.of(3, 1, 3, 2))).stream().map(ParquetFile.Group::index)
                    .toList();
            assertEquals(all.stream().filter(index -> index > 0).toList(), chosen);
            assertEquals(List.of(), ok(file.groups(filter, List.of())));
            failsWith(file.groups(filter, List.of(1, 4)), Kind.INVALID, "Row group 4 is out of range: the file has 4");
            failsWith(file.groups(filter, List.of(-1)), Kind.INVALID);
        }
        // The first group's filter damaged, as testADamagedFilterIsCorrupt damages it: unread unless named.
        bytes[193857 + 1] = (byte) 130;
        final var damaged = new MemoryStorage();
        try (var file = ok(ParquetFile.open(damaged, file(damaged, bytes), ParquetOptions.defaults()))) {
            assertEquals(all.stream().filter(index -> index > 0).toList(), ok(file.groups(filter, List.of(1, 2, 3)))
                    .stream().map(ParquetFile.Group::index).toList());
            failsWith(file.groups(filter, List.of(0)), Kind.CORRUPT);
        }
    }

    @Test
    void testTheColumnsNamedGetFiltersThatPruneAsTheyRead() {
        final var storage = new MemoryStorage();
        final var location = ok(Location.parse("mem://b/w.parquet"));
        ok(new ParquetWriter(BLOOMS).write(storage, location, written()));
        final var bytes = whole(storage, location);
        // Every column named has a filter, and k, not named, none: its odd value is kept by its statistics.
        final var cases = List.of(Map.entry(eq("n", 7L), 4L), Map.entry(eq("n", 8L), 0L),
                Map.entry(eq("r", 7.0), 4L), Map.entry(eq("r", 8.0), 0L), Map.entry(eq("f", 7.0), 4L),
                Map.entry(eq("s", "v7"), 4L), Map.entry(eq("s", "v8"), 0L), Map.entry(eq("z", 7L), 4L),
                Map.entry(eq("z", 8L), 0L), Map.entry(eq("k", 7L), 0L));
        for (final var entry : cases) {
            final var read = read(bytes, entry.getKey());
            assertEquals(entry.getValue(), read.getValue(), entry.getKey().toString());
            assertEquals(unpruned(bytes, entry.getKey()), read.getKey().where(entry.getKey()::matches).rows(),
                    entry.getKey().toString());
        }
        // Unnamed: no filter is written.
        final var none = whole(storage, location).length;
        final var plain = new MemoryStorage();
        ok(new ParquetWriter(ParquetOptions.builder().rows(1000).build()).write(plain, location, written()));
        assertTrue(whole(plain, location).length < none, "the filters add bytes");
    }

    @Test
    void testDuckDBProbesTheFiltersWritten(@TempDir final Path directory) throws IOException, InterruptedException {
        assumeTrue(available("duckdb", "--version"), "duckdb not available");
        final var file = directory.resolve("w.parquet");
        ok(new ParquetWriter(BLOOMS).write(new LocalStorage(), ok(Location.parse(file.toUri().toString())),
                written()));
        // Excluded (true) in every row group for an odd value, never for an even one.
        final var sql = "SELECT string_agg(bloom_filter_excludes::VARCHAR, ',' ORDER BY row_group_id) FROM parquet_bloom_probe('"
                + file + "', '%s', %s)";
        for (final var entry : List.of(List.of("n", "7", "true,true,true,true"), List.of("n", "8",
                "false,false,false,false"), List.of("f", "7.0", "true,true,true,true"),
                List.of("s", "'v7'",
                        "true,true,true,true"),
                List.of("s", "'v8'", "false,false,false,false"), List.of("z", "7",
                        "true,true,true,true"))) {
            final var process = new ProcessBuilder("duckdb", "-noheader", "-list", "-c",
                    sql.formatted(entry.get(0), entry.get(1))).redirectErrorStream(true).start();
            final var out = new String(process.getInputStream().readAllBytes()).strip();
            assertEquals(0, process.waitFor(), out);
            assertEquals(entry.get(2), out, entry.toString());
        }
    }
}
