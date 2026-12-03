package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaMutations;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergReader;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.format.iceberg.Tables;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.DeltaSQLTests.LOCAL;
import static com.libdbm.bigdata.sql.DeltaSQLTests.by;
import static com.libdbm.bigdata.sql.DeltaSQLTests.read;
import static com.libdbm.bigdata.sql.DeltaSQLTests.row;
import static com.libdbm.bigdata.sql.DeltaSQLTests.table;
import static com.libdbm.bigdata.sql.DeltaSQLTests.writable;
import static com.libdbm.bigdata.sql.DeltaSQLTests.write;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * SQL MERGE on Delta tables, through the engine and the {@code delta} format's mutations: the upsert and the matched
 * delete, the merge cap, both write strategies giving the same rows, SET values from the target and the source (on
 * Delta, and on Iceberg under each {@code write.merge.mode}), and a SET that cannot apply is invalid.
 * {@link MergeTests} runs the same SET statements over in-memory tables.
 */
@Timeout(60)
class DeltaMergeTests {

    @TempDir
    Path directory;

    private SQLEngine engine;

    private String table;

    /**
     * Writes {@code rows} as a Parquet file at {@code path}.
     */
    private static void parquet(final String path, final Table rows) {
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(path), rows));
    }

    /**
     * The mutations of the Delta table at {@code path}.
     */
    private static DeltaMutations mutations(final String path) {
        return new DeltaMutations(LOCAL, Location.file(path), DeltaOptions.defaults());
    }

    /**
     * Removes the row of id 99, so the table gains the {@code deletionVectors} feature.
     */
    private static void vectored(final String path) {
        assertEquals(OptionalLong.of(1), ok(mutations(path).delete(rows -> {
            final var answers = new ArrayList<Boolean>();
            for (final var id : rows.column(rows.schema().index("id")).values()) {
                answers.add((Long) id == 99L);
            }
            return BoolColumn.of("where", answers);
        }, null)));
    }

    @BeforeEach
    void setup() {
        engine = writable();
        table = directory.resolve("tbl").toString();
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @Test
    void testBothStrategiesGiveTheSameRowsForMERGE() {
        final var source = directory.resolve("source.parquet").toString();
        parquet(source, DMLTests.rows(4, 5, 6, 20, 21));
        assertEquals(strategy("plain", source, false), strategy("vectors", source, true));
    }

    /**
     * The rows after each of two MERGE statements, and an insert-only merge, by one strategy.
     */
    private List<String> strategy(final String name, final String source, final boolean vectors) {
        final var path = directory.resolve(name).toString();
        final var values = IntStream.range(0, 10).toArray();
        write(path, DMLTests.rows(vectors ? IntStream.concat(IntStream.of(values), IntStream.of(99)).toArray()
                : values));
        if (vectors) {
            vectored(path);
        }
        final var results = new ArrayList<String>();
        for (final var statement : List.of(
                "MERGE INTO {t} d USING '" + source + "' s ON d.id = s.id "
                        + "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
                "MERGE INTO {t} d USING '" + source + "' s ON d.id = s.id WHEN MATCHED THEN DELETE")) {
            ok(engine.execute(statement.replace("{t}", "'" + path + "'")));
            results.add(String.join(";", DMLTests.maps(read(path))));
        }
        // Insert-only, which SQL cannot write (it needs WHEN MATCHED first).
        ok(mutations(path).merge(DMLTests.rows(7, 30), List.of("id"), null, false, true));
        results.add(String.join(";", DMLTests.maps(read(path))));
        return results;
    }

    // Both write strategies

    @Nested
    class SQLDML {

        /**
         * A table of a non-nullable int64 {@code id} and a non-nullable string {@code name}.
         */
        private static Table t(final long[] ids, final String... names) {
            final var rows = IntStream.range(0, ids.length).mapToObj(i -> row(ids[i], names.length == 0
                    ? "n" + ids[i] : names[i])).toArray(Object[][]::new);
            return table(List.of(Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING, false)),
                    rows);
        }

        private static long[] ids(final long... ids) {
            return ids;
        }

        @Test
        void testSQLMERGEINTOUPDATESETINSERTUpsert() {
            write(table, t(ids(0, 1, 2, 3, 4)));
            final var source = directory.resolve("src.parquet").toString();
            parquet(source, t(ids(3, 5), "s3", "s5"));
            ok(engine.execute("MERGE INTO '" + table + "' t USING '" + source + "' s ON t.id = s.id "
                    + "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"));
            assertEquals(Map.of(0L, "n0", 1L, "n1", 2L, "n2", 3L, "s3", 4L, "n4", 5L, "s5"), by(table, "name"));
        }

        @Test
        void testSQLMERGEWHENMATCHEDTHENDELETE() {
            write(table, t(ids(0, 1, 2, 3, 4)));
            final var source = directory.resolve("d.parquet").toString();
            parquet(source, t(ids(1, 3)));
            ok(engine.execute("MERGE INTO '" + table + "' USING '" + source + "' ON id = id WHEN MATCHED THEN "
                    + "DELETE"));
            assertEquals(List.of(0L, 2L, 4L), List.copyOf(by(table, "name").keySet()));
        }

        @Test
        void testSQLMERGEWithOnlyWHENNOTMATCHEDInserts() {
            write(table, t(ids(0, 1, 2)));
            final var source = directory.resolve("i.parquet").toString();
            parquet(source, t(ids(1, 5), "s1", "s5"));
            ok(engine.execute("MERGE INTO '" + table + "' t USING '" + source + "' s ON t.id = s.id "
                    + "WHEN NOT MATCHED THEN INSERT *"));
            assertEquals(Map.of(0L, "n0", 1L, "n1", 2L, "n2", 5L, "s5"), by(table, "name"));
        }
    }

    @Nested
    class SQLMergeCap {

        private String source;

        private static Table t(final long... ids) {
            final var rows = Arrays.stream(ids).mapToObj(id -> row(id, id * 10)).toArray(Object[][]::new);
            return table(List.of(Field.of("id", DataType.INT64, false), Field.of("v", DataType.INT64, false)), rows);
        }

        @BeforeEach
        void setup() {
            source = directory.resolve("src.parquet").toString();
            write(table, t(0, 1, 2));
            // A five-row source.
            parquet(source, t(2, 3, 4, 5, 6));
        }

        private SQLEngine capped(final long rows) {
            return ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).maxMaterializedRows(rows)
                    .build()));
        }

        @Test
        void testOversizedMERGESubquerySourceFailsLoudNoOOM() {
            try (var capped = capped(2)) {
                failsWith(capped.execute("MERGE INTO '" + table + "' t USING (SELECT * FROM '" + source + "') s "
                        + "ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"), Kind.LIMIT,
                        "maxRows");
            }
        }

        @Test
        void testAWithinCapMERGESubquerySourceStillWorks() {
            try (var capped = capped(100)) {
                ok(capped.execute("MERGE INTO '" + table + "' t USING (SELECT * FROM '" + source + "') s "
                        + "ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"));
            }
            assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L), List.copyOf(by(table, "v").keySet()));
        }
    }

    // SET values from the target and the source

    @Nested
    class MergeSet {

        private String source;

        @BeforeEach
        void setup() {
            // The source names its key `key`, and its values differ from the target's.
            source = directory.resolve("source.parquet").toString();
            parquet(source, table(List.of(Field.of("key", DataType.INT64, false), Field.of("name", DataType.STRING),
                    Field.of("p", DataType.INT64, false)), row(2L, "a", 7L), row(5L, "b", 8L), row(20L, "c", 9L)));
        }

        /**
         * A table of {@code values} partitioned by {@code p}, with the {@code deletionVectors} feature when asked.
         */
        private void create(final String path, final boolean vectors, final int... values) {
            final var all = vectors ? IntStream.concat(IntStream.of(values), IntStream.of(99)).toArray() : values;
            ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("p")).build()).write(LOCAL,
                    Location.file(path), DMLTests.rows(all)));
            if (vectors) {
                // The first deletion vector adds the table feature.
                vectored(path);
            }
        }

        /**
         * Runs 'Delta, rewriting files' and 'Delta, with deletion vectors'.
         */
        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        void testSETValuesFromTheTargetAndTheSource(final boolean vectors) {
            final var path = directory.resolve("t").toString();
            create(path, vectors, IntStream.range(0, 8).toArray());
            ok(engine.execute("MERGE INTO '" + path + "' t USING '" + source + "' s ON t.id = s.key "
                    + "WHEN MATCHED THEN UPDATE SET t.name = CONCAT(t.name, '-', s.name), p = s.p + s.key "
                    + "WHEN NOT MATCHED THEN INSERT *"));
            // Matched: the name joins both, and the row moves to partition 7 + 2.
            assertEquals(List.of("0 n0 0", "1 n1 1", "2 n2-a 9", "20 c 9", "3 n3 0", "4 n4 1", "5 n5-b 13", "6 n6 0",
                    "7 n7 1"), DMLTests.lines(read(path)));
        }

        /**
         * A source of {@code keys}, each named after its key and position.
         */
        private String repeated(final long... keys) {
            final var path = directory.resolve("repeated-" + Arrays.toString(keys) + ".parquet").toString();
            final var rows = new Object[keys.length][];
            for (var i = 0; i < keys.length; i++) {
                rows[i] = row(keys[i], "r" + keys[i] + "-" + i, 1L);
            }
            parquet(path, table(List.of(Field.of("key", DataType.INT64, false), Field.of("name", DataType.STRING),
                    Field.of("p", DataType.INT64, false)), rows));
            return path;
        }

        /**
         * A repeated source key decides by the target rows it matches, over the table at {@code path}.
         */
        private void repeatedKeys(final String path, final Supplier<Table> read) {
            final var merge = " WHEN MATCHED THEN UPDATE SET name = s.name WHEN NOT MATCHED THEN INSERT *";
            // 30 twice matches no target row: both rows are inserted.
            ok(engine.execute("MERGE INTO '" + path + "' t USING '" + repeated(2, 30, 30) + "' s ON t.id = s.key"
                    + merge));
            assertEquals(List.of("1 n1", "2 r2-0", "30 r30-1", "30 r30-2"),
                    read.get().rows().stream().map(row -> row.get("id") + " " + row.get("name")).sorted().toList());
            // 1 twice matches a target row: which value would it take?
            failsWith(engine.execute("MERGE INTO '" + path + "' t USING '" + repeated(1, 1) + "' s ON t.id = s.key"
                    + merge), Kind.INVALID, "cardinality");
            assertEquals(List.of("1", "2", "30", "30"), read.get().rows().stream().map(row -> String.valueOf(row
                    .get("id"))).sorted().toList());
        }

        /**
         * Runs 'Delta, rewriting files' and 'Delta, with deletion vectors'.
         */
        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        void testARepeatedSourceKeyDecidesByTheTargetRowsItMatches(final boolean vectors) {
            final var path = directory.resolve("t").toString();
            create(path, vectors, 1, 2);
            repeatedKeys(path, () -> read(path));
        }

        /**
         * Runs 'Iceberg, copy-on-write' and 'Iceberg, merge-on-read'.
         */
        @ParameterizedTest
        @ValueSource(strings = {"copy-on-write", "merge-on-read"})
        void testARepeatedSourceKeyDecidesByTheTargetRowsItMatches(final String mode) {
            final var path = directory.resolve("t");
            final var root = Location.file(path.toString());
            ok(new IcebergWriter(IcebergOptions.builder().partitions(List.of("p")).build()).write(LOCAL, root,
                    DMLTests.rows(1, 2)));
            Tables.properties(path, Map.of("write.merge.mode", mode));
            repeatedKeys(path.toString(), () -> ok(new IcebergReader(IcebergOptions.defaults()).read(LOCAL, root,
                    ScanOptions.defaults())));
        }

        /**
         * Runs 'Iceberg, copy-on-write' and 'Iceberg, merge-on-read'.
         */
        @ParameterizedTest
        @ValueSource(strings = {"copy-on-write", "merge-on-read"})
        void testSETValuesFromTheTargetAndTheSource(final String mode) {
            final var path = directory.resolve("t");
            final var root = Location.file(path.toString());
            ok(new IcebergWriter(IcebergOptions.builder().partitions(List.of("p")).build()).write(LOCAL, root,
                    DMLTests.rows(IntStream.range(0, 8).toArray())));
            Tables.properties(path, Map.of("write.merge.mode", mode));
            ok(engine.execute("MERGE INTO '" + path + "' t USING '" + source + "' s ON t.id = s.key "
                    + "WHEN MATCHED THEN UPDATE SET t.name = CONCAT(t.name, '-', s.name), p = s.p + s.key "
                    + "WHEN NOT MATCHED THEN INSERT *"));
            // Matched: the name joins both, and the row moves to partition 7 + 2.
            assertEquals(List.of("0 n0 0", "1 n1 1", "2 n2-a 9", "20 c 9", "3 n3 0", "4 n4 1", "5 n5-b 13", "6 n6 0",
                    "7 n7 1"),
                    DMLTests.lines(ok(new IcebergReader(IcebergOptions.defaults()).read(LOCAL, root,
                            ScanOptions.defaults()))));
        }

        @Nested
        class ASETThatCannotApplyIsInvalid {

            private String path;

            @BeforeEach
            void setup() {
                path = directory.resolve("t").toString();
                create(path, false, 1, 2);
            }

            private void invalid(final String set, final String message) {
                failsWith(engine.execute("MERGE INTO '" + path + "' t USING '" + source + "' s ON t.id = s.key "
                        + "WHEN MATCHED THEN UPDATE SET " + set), Kind.INVALID, message);
                assertEquals(List.of("n1", "n2"), read(path).column("name").value().orElseThrow().values().stream()
                        .map(String.class::cast).sorted().toList());
            }

            @Test
            void testAColumnOfTheSource() {
                invalid("s.name = 1", "column of the target");
            }

            @Test
            void testAColumnTheTargetLacks() {
                invalid("missing = 1", "not a column");
            }

            @Test
            void testANameBothSidesHaveUnqualified() {
                invalid("name = name", "Ambiguous");
            }
        }
    }
}
