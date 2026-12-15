package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.arrow.ArrowWriter;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.avro.AvroWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Finding a dataset's files and reading them one after another: globs that recurse, a single file read as a dataset,
 * projections of CSV and JSON files, skipped {@code _} and {@code .} files and directories, a missing path, the file
 * extensions listed, a glob matching nothing, and the storage operations a read costs (one stat, one listing, one open
 * a file).
 */
class DiscoveryTests {

    static final LocalStorage LOCAL = new LocalStorage();

    static final DatasetReader READER = new DatasetReader(DatasetOptions.defaults());

    /**
     * A table of {@code id} int64 and {@code v} float64, neither nullable.
     */
    static Table ids(final long... values) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var value : values) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("id", value);
            row.put("v", (double) value);
            rows.add(row);
        }
        return ok(Table.rows("t", rows, new Schema(List.of(Field.of("id", DataType.INT64, false),
                Field.of("v", DataType.FLOAT64, false)))));
    }

    /**
     * Writes {@code table} as the Parquet file {@code location} of {@code storage}.
     */
    static void parquet(final Storage storage, final Location location, final Table table) {
        ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, location, table));
    }

    /**
     * Writes {@code table} as the local Parquet file {@code path}, making its directories.
     */
    static void parquet(final Path path, final Table table) {
        parquet(LOCAL, Location.file(path.toString()), table);
    }

    /**
     * The dataset at {@code path} read with the default options.
     */
    static Table read(final Path path) {
        return read(path.toString());
    }

    /**
     * The dataset at the local {@code path} (a glob, say) read with the default options.
     */
    static Table read(final String path) {
        return ok(READER.read(LOCAL, Location.file(path), ScanOptions.defaults()));
    }

    /**
     * The values of {@code table}'s column {@code name}.
     */
    static List<Object> values(final Table table, final String name) {
        final var column = table.column(name).value().orElseThrow();
        final var out = new ArrayList<Object>();
        for (var i = 0; i < column.size(); i++) {
            out.add(column.value(i));
        }
        return out;
    }

    /**
     * The {@code id}s of {@code table}, sorted.
     */
    static List<Object> sorted(final Table table) {
        return values(table, "id").stream().sorted().toList();
    }

    @Test
    void testSingleFileWorksThroughTheDatasetPath(@TempDir final Path directory) {
        parquet(directory.resolve("solo.parquet"), ids(1, 2, 3));
        assertEquals(3, read(directory.resolve("solo.parquet")).size());
    }

    @Test
    void testAMissingPathIsKindMissingForEveryReader(@TempDir final Path directory) {
        final var none = directory.resolve("none").toString();
        failsWith(READER.read(LOCAL, Location.file(none), ScanOptions.defaults()), Kind.MISSING,
                "Dataset path not found: " + none);
    }

    /**
     * A {@code **}{@code /} matches zero or more directories, so it takes in {@code a.parquet}.
     */
    @Test
    void testADoubleStarSlashMatchesZeroOrMoreDirectories(@TempDir final Path directory) {
        parquet(directory.resolve("g/a.parquet"), ids(1));
        parquet(directory.resolve("g/sub/b.parquet"), ids(2));
        parquet(directory.resolve("g/sub/deeper/c.parquet"), ids(3));
        assertEquals(List.of(1L, 2L, 3L), sorted(read(directory + "/g/**/*.parquet")));
        assertEquals(List.of(2L, 3L), sorted(read(directory + "/g/sub/**/*.parquet")));
        assertEquals(List.of(1L), sorted(read(directory + "/g/*.parquet")));
    }

    /**
     * A path holding only {@code ?} is a glob, so {@code ?.parquet} matches a one-character name.
     */
    @Test
    void testAQuestionMarkAloneMakesAGlob(@TempDir final Path directory) {
        parquet(directory.resolve("g/a.parquet"), ids(1));
        parquet(directory.resolve("g/bc.parquet"), ids(2));
        assertEquals(List.of(1L), sorted(read(directory + "/g/?.parquet")));
    }

    /**
     * A glob is never missing; one matching no file is a table of no rows and no columns.
     */
    @Test
    void testAGlobMatchingNothingIsAnEmptyTable(@TempDir final Path directory) {
        parquet(directory.resolve("g/a.parquet"), ids(1));
        final var table = read(directory + "/g/*.csv");
        assertEquals(0, table.size());
        assertEquals(List.of(), table.schema().fields());
    }

    /**
     * Every extension the registry reads is listed, so a directory of Avro and Arrow stream files reads its rows on
     * local and on memory storage.
     */
    @Test
    void testEveryExtensionTheRegistryReadsIsListed(@TempDir final Path directory) {
        final var memory = new MemoryStorage();
        final var root = ok(Location.parse("mem://b/d"));
        for (final var storage : List.of(LOCAL, memory)) {
            final var at = storage == LOCAL ? Location.file(directory.toString()) : root;
            ok(new AvroWriter(AvroOptions.defaults()).write(storage, ok(at.child("a.avro")), ids(1)));
            final var stream = new ArrowWriter(ArrowOptions.builder().stream(true).build());
            ok(stream.write(storage, ok(at.child("b.arrows")), ids(2)));
            ok(stream.write(storage, ok(at.child("c.ipc")), ids(3)));
            assertEquals(List.of(1L, 2L, 3L), sorted(ok(READER.read(storage, at, ScanOptions.defaults()))),
                    storage.scheme());
        }
    }

    /**
     * A listed object is known to be a file, so it is opened by its extension with no stat; and each file is opened
     * once. The location is stated once and probed for a table at it: one stat and one listing of a Delta log, one
     * listing of an Iceberg {@code metadata/}.
     */
    @Test
    void testAReadStatsNoListedFileAndOpensEachFileOnce() {
        final var counts = new EnumMap<Fault.Operation, AtomicLong>(Fault.Operation.class);
        final var storage = new MemoryStorage((operation, location) -> {
            counts.computeIfAbsent(operation, key -> new AtomicLong()).incrementAndGet();
            return Optional.empty();
        });
        final var root = ok(Location.parse("mem://b/c"));
        for (var i = 0; i < 3; i++) {
            parquet(storage, ok(root.child("k" + i + "/f.parquet")), ids(i));
        }
        counts.clear();
        assertEquals(List.of(0L, 1L, 2L), sorted(ok(READER.read(storage, root, ScanOptions.defaults()))));
        assertEquals(2, counts.get(Fault.Operation.STAT).get());
        // The directory, and its parent (the bucket) asked whether it is a table.
        assertEquals(4, counts.get(Fault.Operation.LIST).get());
        assertEquals(3, counts.get(Fault.Operation.OPEN).get());
    }

    /**
     * A cap passed over the files, or by one file alone, is LIMIT naming the dataset.
     */
    @Test
    void testACapPassedIsLimitNamingTheDataset(@TempDir final Path directory) {
        parquet(directory.resolve("a.parquet"), ids(1, 2, 3));
        parquet(directory.resolve("b.parquet"), ids(4, 5, 6));
        for (final var cap : List.of(4L, 2L)) {
            failsWith(READER.read(LOCAL, Location.file(directory.toString()), ScanOptions.builder().maxRows(cap)
                    .build()), Kind.LIMIT, "dataset exceeds maxRows=" + cap
                            + "; pass ScanOptions.builder().maxRows(null) to allow it");
        }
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
        void testGlobRecurses() {
            assertEquals(15, read(directory + "/**.parquet").size());
        }
    }

    @Nested
    class Pushdown {

        @TempDir
        Path directory;

        private static List<Map<String, Object>> expected() {
            return List.of(Map.of("a", 1L, "c", 9L), Map.of("a", 2L, "c", 8L));
        }

        /**
         * The rows of the dataset at {@code path} projected to {@code columns}.
         */
        private List<Map<String, Object>> rows(final Path path, final List<String> columns) {
            return ok(READER.read(LOCAL, Location.file(path.toString()),
                    ScanOptions.builder().projection(columns).build())).rows();
        }

        @Test
        void testCSVProjectionYieldsOnlySelectedColumns() throws IOException {
            final var path = Files.writeString(directory.resolve("d.csv"), "a,b,c\n1,x,9\n2,y,8\n");
            assertEquals(expected(), rows(path, List.of("a", "c")));
        }

        @Test
        void testJSONLinesProjectionYieldsOnlySelectedColumns() throws IOException {
            final var path = Files.writeString(directory.resolve("d.jsonl"),
                    "{\"a\":1,\"b\":\"x\",\"c\":9}\n{\"a\":2,\"b\":\"y\",\"c\":8}\n");
            assertEquals(expected(), rows(path, List.of("a", "c")));
        }

        @Test
        void testPlainJSONArrayProjectionYieldsOnlySelectedColumns() throws IOException {
            final var path = Files.writeString(directory.resolve("d.json"),
                    "[{\"a\":1,\"b\":\"x\",\"c\":9},{\"a\":2,\"b\":\"y\",\"c\":8}]");
            assertEquals(expected(), rows(path, List.of("a", "c")));
        }
    }

    @Nested
    class Discovery {

        @Test
        void testFilesAndDirectoriesStartingWithOrAreSkipped(@TempDir final Path directory) throws IOException {
            final var root = directory.resolve("data");
            parquet(root.resolve("a.parquet"), ids(1));
            parquet(root.resolve("_temporary/0/b.parquet"), ids(2));
            parquet(root.resolve(".hidden/c.parquet"), ids(3));
            parquet(root.resolve("_d.parquet"), ids(4));
            Files.writeString(root.resolve("_SUCCESS"), "");
            Files.writeString(root.resolve(".a.parquet.crc"), "");
            assertEquals(List.of(1L), sorted(read(root)));
            assertEquals(List.of(1L), sorted(read(root + "/**.parquet")));
        }
    }
}
