package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.iceberg.IcebergBackend;
import com.libdbm.bigdata.format.iceberg.IcebergCatalog;
import com.libdbm.bigdata.format.iceberg.IcebergMutations;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergReader;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalCatalog;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.DeltaSQLTests.LOCAL;
import static com.libdbm.bigdata.sql.DeltaSQLTests.row;
import static com.libdbm.bigdata.sql.DeltaSQLTests.table;
import static com.libdbm.bigdata.sql.DeltaSQLTests.writable;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * SQL reads and DML on Iceberg tables, through the engine and the {@code iceberg} format's mutations: SQL UPDATE,
 * DELETE and MERGE on an Iceberg table, SQL through a catalog backend, and new rows of different partitions never
 * sharing a file (its MERGE half is in {@code format.iceberg.MergeTests}). Then an INSERT that appends a snapshot, an
 * UPDATE moving rows between the partitions of a partitioned table, and a filter that skips files. The Iceberg runs of
 * MERGE's SET values are in {@link DeltaMergeTests}; {@link DMLTests} runs the same statements over in-memory tables.
 */
@Timeout(60)
class IcebergSQLTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();

    @TempDir
    Path directory;

    private SQLEngine engine;

    private String root;

    private Location at;

    /**
     * The ids of {@code table}, sorted.
     */
    private static List<Long> ids(final Table table) {
        return table.column("id").value().orElseThrow().values().stream().map(Long.class::cast).sorted().toList();
    }

    @BeforeEach
    void setup() {
        engine = writable();
        root = directory.resolve("t").toString();
        at = Location.file(root);
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * Writes {@code rows} to the table, partitioned by {@code partitions}, through {@code options}.
     */
    private void write(final IcebergOptions options, final Table rows, final String... partitions) {
        ok(new IcebergWriter(options.toBuilder().partitions(List.of(partitions)).build()).write(LOCAL, at, rows));
    }

    /**
     * The table read through {@code options}.
     */
    private Table read(final IcebergOptions options) {
        return ok(new IcebergReader(options).read(LOCAL, at, ScanOptions.defaults()));
    }

    /**
     * The rows as {@code id name p}, sorted.
     */
    private List<String> lines() {
        return DMLTests.lines(read(DEFAULTS));
    }

    /**
     * Writes {@code rows} as a Parquet file at {@code name} in the directory, and gives its path.
     */
    private String parquet(final String name, final Table rows) {
        final var path = directory.resolve(name).toString();
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(path), rows));
        return path;
    }

    @Test
    void testSQLUPDATEDELETEAndMERGEOnAnIcebergTable() {
        write(DEFAULTS, DMLTests.rows(IntStream.range(0, 6).toArray()), "p");
        final var source = parquet("source.parquet", DMLTests.rows(4, 9));
        ok(engine.execute("UPDATE '" + root + "' SET name = CONCAT('u', name) WHERE id < 2"));
        ok(engine.execute("DELETE FROM '" + root + "' WHERE id = 3"));
        ok(engine.execute("MERGE INTO '" + root + "' t USING '" + source + "' s ON t.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"));
        ok(engine.execute("INSERT INTO '" + root + "' VALUES (20, 'v', 2)"));
        assertEquals(List.of("0 un0 0", "1 un1 1", "2 n2 2", "20 v 2", "4 n4 1", "5 n5 2", "9 n9 0"), lines());
    }

    @Test
    void testNewRowsOfDifferentPartitionsNeverShareAFile() {
        // Two string tuples whose values, joined as text, would read the same.
        final var fields = List.of(Field.of("id", DataType.INT64, false), Field.of("a", DataType.STRING),
                Field.of("b", DataType.STRING));
        write(DEFAULTS, table(fields, row(0L, "x", "y")), "a", "b");
        ok(new IcebergMutations(LOCAL, at, DEFAULTS).merge(table(fields, row(1L, "a\u0000String:b", "c"),
                row(2L, "a", "b\u0000String:c")), List.of("id"), null, true, true));
        assertEquals(List.of(2L), ids(ok(engine.execute("SELECT id FROM '" + root + "' WHERE a = 'a'"))));
        // The partition values decide the DELETE, file by file.
        ok(engine.execute("DELETE FROM '" + root + "' WHERE a = 'a'"));
        assertEquals(List.of(0L, 1L), ids(read(DEFAULTS)));
    }

    @Test
    void testAnINSERTAppendsASnapshot() {
        write(DEFAULTS, DMLTests.rows(0, 1));
        final var result = ok(engine.execute("INSERT INTO '" + root + "' VALUES (5, 'v', 2), (6, NULL, 0)"));
        assertEquals(1L, DMLTests.version(result));
        assertEquals(List.of("0 n0 0", "1 n1 1", "5 v 2", "6 null 0"), lines());
        @SuppressWarnings("unchecked")
        final var snapshots = (List<Object>) ok(IcebergCatalog.filesystem().current(LOCAL, at, false)).orElseThrow()
                .json().get("snapshots");
        assertEquals(2, snapshots.size());
    }

    // Appends, partition moves and file skipping

    @Test
    void testAnUPDATEMovesRowsBetweenPartitions() {
        write(DEFAULTS, DMLTests.rows(IntStream.range(0, 6).toArray()), "p");
        ok(engine.execute("UPDATE '" + root + "' SET p = 2 WHERE p = 0"));
        assertEquals(List.of("0 n0 2", "1 n1 1", "2 n2 2", "3 n3 2", "4 n4 1", "5 n5 2"), lines());
        final var footers = Counters.current().footers.get();
        assertEquals(List.of(1L, 4L), ids(ok(engine.execute("SELECT id FROM '" + root + "' WHERE p = 1"))));
        // Only the file of partition 1 is opened.
        assertEquals(1, Counters.current().footers.get() - footers);
    }

    @Test
    void testAFilterSkipsTheFilesItCannotMatch() {
        write(DEFAULTS, DMLTests.rows(0, 1, 2));
        write(DEFAULTS, DMLTests.rows(10, 11, 12));
        write(DEFAULTS, DMLTests.rows(20, 21, 22));
        final var footers = Counters.current().footers.get();
        assertEquals(List.of(21L, 22L), ids(ok(engine.execute("SELECT id FROM '" + root + "' WHERE id > 20"))));
        assertEquals(1, Counters.current().footers.get() - footers);
        // A DELETE reads only the file whose bounds allow a match: twice, to decide and then to rewrite it.
        final var before = Counters.current().footers.get();
        ok(engine.execute("DELETE FROM '" + root + "' WHERE id < 2"));
        assertEquals(2, Counters.current().footers.get() - before);
        assertEquals(List.of(2L, 10L, 11L, 12L, 20L, 21L, 22L), ids(read(DEFAULTS)));
    }

    @Nested
    class SQLThroughACatalogBackend {

        private IcebergBackend backend;

        @BeforeEach
        void setup() {
            backend = IcebergBackend.catalog(new LocalCatalog(Location.file(directory.resolve("catalog.json")
                    .toString())));
        }

        private List<Long> select(final SQLEngine engine) {
            return ids(ok(engine.execute("SELECT id FROM '" + root + "'")));
        }

        @Test
        void testAReadTakesTheCatalogsCurrentMetadata() {
            write(DEFAULTS.toBuilder().backend(backend).build(), DMLTests.rows(0, 1));
            // A commit the catalog does not record: the newest metadata file on disk has row 2, and the catalog's
            // pointer does not.
            write(DEFAULTS, DMLTests.rows(2));
            try (var catalogued = ok(SQLEngine.open(EngineOptions.builder().external(true)
                    .context(Context.of(backend)).build()))) {
                assertEquals(List.of(0L, 1L), select(catalogued));
            }
            try (var plain = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
                assertEquals(List.of(0L, 1L, 2L), select(plain));
            }
        }

        @Test
        void testUPDATEDELETEMERGEINSERTAndCOPYCommitThroughIt() throws IOException {
            write(DEFAULTS.toBuilder().backend(backend).build(), DMLTests.rows(0, 1, 2, 3));
            final var source = parquet("source.parquet", DMLTests.rows(3, 9));
            try (var catalogued = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true)
                    .context(Context.of(backend)).build()))) {
                ok(catalogued.execute("UPDATE '" + root + "' SET name = CONCAT('u', name) WHERE id < 1"));
                ok(catalogued.execute("DELETE FROM '" + root + "' WHERE id = 2"));
                ok(catalogued.execute("MERGE INTO '" + root + "' t USING '" + source + "' s ON t.id = s.id "
                        + "WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT *"));
                ok(catalogued.execute("INSERT INTO '" + root + "' VALUES (20, 'v', 2)"));
                final var more = directory.resolve("more.csv");
                Files.writeString(more, "id,name,p\n30,c,0\n");
                ok(catalogued.execute("COPY '" + root + "' FROM '" + more + "'"));
            }
            // The catalog's pointer has every commit.
            final var read = ok(new IcebergReader(DEFAULTS.toBuilder().backend(backend).build()).read(LOCAL, at,
                    ScanOptions.defaults()));
            assertEquals(List.of("0 un0 0", "1 n1 1", "20 v 2", "30 c 0", "9 n9 0"), DMLTests.lines(read));
            assertEquals(5L, ok(backend.current(LOCAL, at, false)).orElseThrow().version());
        }
    }
}
