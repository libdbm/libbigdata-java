package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.DeltaSQLTests.LOCAL;
import static com.libdbm.bigdata.sql.DeltaSQLTests.by;
import static com.libdbm.bigdata.sql.DeltaSQLTests.row;
import static com.libdbm.bigdata.sql.DeltaSQLTests.table;
import static com.libdbm.bigdata.sql.DeltaSQLTests.version;
import static com.libdbm.bigdata.sql.DeltaSQLTests.writable;
import static com.libdbm.bigdata.sql.DeltaSQLTests.write;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * SQL INSERT and the read-only engines on Delta tables, through the engine and the {@code delta} format's mutations:
 * INSERT VALUES evaluates its expressions, a read-only engine rejects writes, a sandboxed engine is read-only unless
 * told otherwise, INSERT INTO ... VALUES, and an INSERT that fails leaves the table untouched.
 */
@Timeout(60)
class DeltaInsertTests {

    @TempDir
    Path directory;

    private SQLEngine engine;

    private String table;

    /**
     * A table of a non-nullable int64 {@code id} and a non-nullable string {@code name} n&lt;id&gt;.
     */
    private static Table t(final long... ids) {
        final var rows = Arrays.stream(ids).mapToObj(id -> row(id, "n" + id)).toArray(Object[][]::new);
        return table(List.of(Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING, false)), rows);
    }

    /**
     * {@code values} as a map of id to name, with nulls allowed.
     */
    private static Map<Long, Object> map(final Object... values) {
        final var map = new HashMap<Long, Object>();
        for (var i = 0; i < values.length; i += 2) {
            map.put((Long) values[i], values[i + 1]);
        }
        return map;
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

    /**
     * The names of the table, by id.
     */
    private Map<Long, Object> names() {
        return by(table, "name");
    }

    @Nested
    class SQLDML {

        @Test
        void testSQLINSERTVALUESWithExpressionsEvaluatesThem() {
            write(table, t(1));
            ok(engine.execute("INSERT INTO '" + table + "' VALUES (1 + 1, UPPER('a'))"));
            assertEquals(Map.of(1L, "n1", 2L, "A"), names());
        }

        @Test
        void testAReadOnlyEngineRejectsWrites() {
            write(table, t(1, 2));
            try (var readOnly = ok(SQLEngine.open(EngineOptions.builder().external(true).readOnly(true).build()))) {
                for (final var statement : List.of("UPDATE '" + table + "' SET name = 'X'",
                        "INSERT INTO '" + table + "' VALUES (3, 'c')",
                        "MERGE INTO '" + table + "' USING '" + table + "' ON id = id WHEN MATCHED THEN DELETE",
                        "DELETE FROM '" + table + "' WHERE id = 1",
                        "CREATE VIEW v AS (SELECT * FROM '" + table + "')")) {
                    failsWith(readOnly.execute(statement), Kind.DENIED);
                    try (var stream = readOnly.stream(statement)) {
                        failsWith(stream.findFirst().orElseThrow(), Kind.DENIED);
                    }
                }
            }
            assertEquals(Map.of(1L, "n1", 2L, "n2"), names());
        }

        @Test
        void testASandboxedEngineIsReadOnlyUnlessToldOtherwise() {
            write(table, t(1, 2));
            final var mounts = List.of(new Mount(new LocalStorage(), Location.file(directory.toString())));
            try (var sandboxed = ok(SQLEngine.open(EngineOptions.builder().mounts(mounts).build()))) {
                failsWith(sandboxed.execute("UPDATE 'tbl' SET name = 'X'"), Kind.DENIED);
            }
            assertEquals(Map.of(1L, "n1", 2L, "n2"), names());
            try (var open = ok(SQLEngine.open(EngineOptions.builder().mounts(mounts).readOnly(false).build()))) {
                ok(open.execute("UPDATE 'tbl' SET name = 'X'"));
            }
            assertEquals(Map.of(1L, "X", 2L, "X"), names());
        }

        @Nested
        class SQLINSERTINTOVALUES {

            @Test
            void testAppendsASingleRowAndReturnsTheVersion() {
                write(table, t(0));
                final var result = ok(engine.execute("INSERT INTO '" + table + "' VALUES (1, 'a')"));
                assertEquals(1, version(result));
                assertEquals(Map.of(0L, "n0", 1L, "a"), names());
            }

            @Test
            void testAppendsSeveralRowsInOneCommit() {
                write(table, t(0));
                final var result = ok(engine.execute("INSERT INTO '" + table + "' VALUES (1, 'a'), (2, 'b'), "
                        + "(3, 'c')"));
                assertEquals(1, version(result), "one commit");
                assertEquals(Map.of(0L, "n0", 1L, "a", 2L, "b", 3L, "c"), names());
            }

            @Test
            void testAColumnListMayReorderTheColumns() {
                write(table, t(0));
                ok(engine.execute("INSERT INTO '" + table + "' (name, id) VALUES ('a', 1)"));
                assertEquals(Map.of(0L, "n0", 1L, "a"), names());
            }

            @Test
            void testAnOmittedNullableColumnDefaultsToNULL() {
                write(table, table(List.of(Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING,
                        true)), row(0L, "n0")));
                ok(engine.execute("INSERT INTO '" + table + "' (id) VALUES (1)"));
                ok(engine.execute("INSERT INTO '" + table + "' VALUES (2, NULL)"));
                assertEquals(map(0L, "n0", 1L, null, 2L, null), names());
            }

            @Test
            void testAnIntLiteralWidensIntoAFloatColumn() {
                write(table, table(List.of(Field.of("id", DataType.INT64, false), Field.of("amt", DataType.FLOAT64,
                        false)), row(0L, 1.5)));
                ok(engine.execute("INSERT INTO '" + table + "' VALUES (1, 3)"));
                assertEquals(Map.of(0L, 1.5, 1L, 3.0), by(table, "amt"));
            }

            @Test
            void testWorksThroughExecuteStream() {
                // The stream has its own statement dispatch; without INSERT there it would fall through to the
                // SELECT path.
                write(table, t(0));
                try (var stream = engine.stream("INSERT INTO '" + table + "' VALUES (1, 'a')")) {
                    stream.forEach(Results::ok);
                }
                assertEquals(Map.of(0L, "n0", 1L, "a"), names());
            }

            @Test
            void testAppendsToAPartitionedTable() {
                // The append has to repeat the table's partition layout, recoverable only from the committed
                // metadata.
                ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("name")).build()).write(LOCAL,
                        Location.file(table), t(0, 1)));
                ok(engine.execute("INSERT INTO '" + table + "' VALUES (2, 'n2')"));
                assertEquals(Map.of(0L, "n0", 1L, "n1", 2L, "n2"), names());
            }

            @Test
            void testAMissingTableFailsLoudInsteadOfCreatingOne() {
                // A Delta write creates a table on an empty location, so a mistyped path must be refused before it
                // gets there.
                final var missing = directory.resolve("nosuch");
                failsWith(engine.execute("INSERT INTO '" + missing + "' VALUES (1, 'a')"), Kind.MISSING);
                assertFalse(Files.exists(missing));
            }

            @Nested
            class INSERTFailsClosedTableUntouched {

                private void rejects(final String sql, final Kind kind) {
                    write(table, t(0, 1));
                    failsWith(engine.execute(sql), kind);
                    assertEquals(Map.of(0L, "n0", 1L, "n1"), names());
                }

                @Test
                void testTooFewValues() {
                    rejects("INSERT INTO '" + table + "' VALUES (2)", Kind.SCHEMA);
                }

                @Test
                void testTooManyValues() {
                    rejects("INSERT INTO '" + table + "' VALUES (2, 'a', 'extra')", Kind.SCHEMA);
                }

                @Test
                void testAColumnListNamingAnUnknownColumn() {
                    rejects("INSERT INTO '" + table + "' (nope) VALUES (2)", Kind.SCHEMA);
                }

                @Test
                void testAColumnNamedTwice() {
                    rejects("INSERT INTO '" + table + "' (id, id) VALUES (2, 3)", Kind.SCHEMA);
                }

                @Test
                void testAStringIntoAnIntColumn() {
                    rejects("INSERT INTO '" + table + "' VALUES ('x', 'a')", Kind.SCHEMA);
                }

                @Test
                void testAnIntIntoAStringColumn() {
                    rejects("INSERT INTO '" + table + "' VALUES (2, 9)", Kind.SCHEMA);
                }

                @Test
                void testNULLIntoANonNullableColumn() {
                    rejects("INSERT INTO '" + table + "' VALUES (2, NULL)", Kind.SCHEMA);
                }

                @Test
                void testANonConstantValue() {
                    rejects("INSERT INTO '" + table + "' VALUES (2, name)", Kind.INVALID);
                }
            }
        }
    }
}
