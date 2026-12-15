package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.DMLTests.engine;
import static com.libdbm.bigdata.sql.DMLTests.lines;
import static com.libdbm.bigdata.sql.DMLTests.maps;
import static com.libdbm.bigdata.sql.DMLTests.rows;
import static com.libdbm.bigdata.sql.DMLTests.version;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MERGE through {@code scan.Mutations}, over in-memory tables a {@link TestFormat} holds: the values SET takes, the
 * rows each statement leaves, and the engine's decisions over keys, sources, value types and caps.
 */
class MergeTests {

    private final List<SQLEngine> engines = new ArrayList<>();

    /**
     * A MERGE source: its key is {@code key}, and its values differ from the target's.
     */
    private static Table keyed() {
        return ok(Table.rows("s", List.of(Map.of("key", 2L, "name", "a", "p", 7L), Map.of("key", 5L, "name", "b",
                "p", 8L), Map.of("key", 20L, "name", "c", "p", 9L)), new Schema(
                        List.of(
                                Field.of("key", DataType.INT64, false), Field.of("name", DataType.STRING, true),
                                Field.of("p", DataType.INT64, false)))));
    }

    @AfterEach
    void teardown() {
        engines.forEach(SQLEngine::close);
    }

    private SQLEngine engine(final Map<String, TestMutations> tables) {
        return DMLTests.engine(engines, tables, EngineOptions.builder().readOnly(false));
    }

    // The values SET takes

    @Test
    void testSETValuesFromTheTargetAndTheSource() {
        final var t = new TestMutations(rows(IntStream.range(0, 8).toArray()));
        final var engine = engine(Map.of("t", t, "source", new TestMutations(keyed())));
        ok(engine.execute("MERGE INTO 't' t USING 'source' s ON t.id = s.key "
                + "WHEN MATCHED THEN UPDATE SET t.name = CONCAT(t.name, '-', s.name), p = s.p + s.key "
                + "WHEN NOT MATCHED THEN INSERT *"));
        // Matched: the name joins both, and p is 7 + 2.
        assertEquals(List.of("0 n0 0", "1 n1 1", "2 n2-a 9", "20 c 9", "3 n3 0", "4 n4 1", "5 n5-b 13", "6 n6 0",
                "7 n7 1"), lines(t.table()));
    }

    private void invalid(final String set, final String message) {
        final var t = new TestMutations(rows(1, 2));
        final var engine = engine(Map.of("t", t, "source", new TestMutations(keyed())));
        failsWith(engine.execute("MERGE INTO 't' t USING 'source' s ON t.id = s.key WHEN MATCHED THEN UPDATE SET "
                + set), Kind.INVALID, message);
        assertEquals(List.of("1 n1 1", "2 n2 2"), lines(t.table()));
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

    /**
     * MERGE matches its qualifiers in any case, in ON and SET, as names are matched elsewhere; a target and source
     * whose names differ only in case are refused, as they cannot be told apart.
     */
    @Test
    void testMERGEQualifiersMatchInAnyCase() {
        final var t = new TestMutations(rows(IntStream.range(0, 8).toArray()));
        final var engine = engine(Map.of("t", t, "source", new TestMutations(keyed())));
        ok(engine.execute("MERGE INTO 't' m USING 'source' s ON M.id = S.key "
                + "WHEN MATCHED THEN UPDATE SET M.name = S.name, p = S.p"));
        assertEquals(List.of("0 n0 0", "1 n1 1", "2 a 7", "3 n3 0", "4 n4 1", "5 b 8", "6 n6 0", "7 n7 1"),
                lines(t.table()));
        failsWith(engine.execute("MERGE INTO 't' m USING 'source' M ON m.id = M.key "
                + "WHEN MATCHED THEN UPDATE SET p = 1"), Kind.INVALID,
                "MERGE target and source are both named m; alias one to tell their columns apart");
    }

    // MERGE over a mutable table

    @Test
    void testBothStrategiesGiveTheSameRowsForMERGE() {
        // The rows after each statement.
        final var t = new TestMutations(rows(IntStream.range(0, 10).toArray()));
        final var engine = engine(Map.of("t", t, "source", new TestMutations(rows(4, 5, 6, 20, 21))));
        assertEquals(1, version(ok(engine.execute("MERGE INTO 't' d USING 'source' s ON d.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"))));
        assertEquals(List.of("0 n0 0", "1 n1 1", "2 n2 2", "20 n20 2", "21 n21 0", "3 n3 0", "4 n4 1", "5 n5 2",
                "6 n6 0", "7 n7 1", "8 n8 2", "9 n9 0"), lines(t.table()));
        assertEquals(2, version(ok(engine.execute("MERGE INTO 't' d USING 'source' s ON d.id = s.id "
                + "WHEN MATCHED THEN DELETE"))));
        assertEquals(List.of("0 n0 0", "1 n1 1", "2 n2 2", "3 n3 0", "7 n7 1", "8 n8 2", "9 n9 0"),
                lines(t.table()));
    }

    @Test
    void testMERGETakesARegisteredTableAndDifferentlyNamedKeys() {
        final var target = new TestMutations(ok(Table.rows("target", List.of(Map.of("id", 1L, "v", 10L),
                Map.of("id", 2L, "v", 20L)))));
        final var engine = engine(Map.of("target", target));
        ok(engine.register("updates", ok(Table.rows("updates", List.of(Map.of("id", 2L, "v", 99L))))));
        ok(engine.execute("MERGE INTO 'target' USING updates ON target.id = updates.id "
                + "WHEN MATCHED THEN UPDATE SET *"));
        ok(engine.register("renamed", ok(Table.rows("renamed", List.of(Map.of("key", 1L, "v", 77L))))));
        ok(engine.execute("MERGE INTO 'target' AS t USING renamed AS r ON t.id = r.key "
                + "WHEN MATCHED THEN UPDATE SET *"));
        assertEquals(List.of(Map.of("id", 1L, "v", 77L), Map.of("id", 2L, "v", 99L)),
                ok(engine.execute("SELECT id, v FROM 'target' ORDER BY id")).rows());
    }

    // The engine's decisions

    @Test
    void testTheWriterIsGivenTheStatementsActions() {
        final var t = new TestMutations(rows(1, 2, 3));
        final var engine = engine(Map.of("t", t));
        ok(engine.execute("MERGE INTO 't' t USING (SELECT id + 1 AS k, 'm' AS name, 0 AS p FROM 't') s "
                + "ON t.id = s.k WHEN MATCHED THEN UPDATE SET name = s.name WHEN NOT MATCHED THEN INSERT *"));
        ok(engine.execute("MERGE INTO 't' t USING (SELECT 1 AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE"));
        final var calls = t.calls();
        assertEquals(List.of("id"), calls.getFirst().on());
        assertEquals(Set.of("name"), calls.getFirst().columns());
        assertTrue(calls.getFirst().insert());
        // The source's key takes the target's name.
        assertEquals(List.of("id", "name", "p"), calls.getFirst().rows().schema().names());
        assertTrue(calls.get(1).delete());
        assertEquals(Set.of(), calls.get(1).columns());
        assertFalse(calls.get(1).insert());
        assertNull(calls.get(1).reads());
        assertEquals(List.of("2 m 2", "3 m 0", "4 m 0"), lines(t.table()));
    }

    @Test
    void testAMERGESourceMayBeAFileOrAQuery() {
        final var t = new TestMutations(rows(1, 2, 3));
        final var engine = engine(Map.of("t", t, "source", new TestMutations(rows(3))));
        ok(engine.execute("MERGE INTO 't' t USING (SELECT id + 1 AS id, 'm' AS name, 1 AS p FROM 'source') s "
                + "ON t.id = s.id WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT *"));
        ok(engine.execute("MERGE INTO 't' t USING 'source' s ON t.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET name = CONCAT(t.name, s.name, CAST(s.id AS VARCHAR))"));
        assertEquals(List.of("{id: 1, name: n1, p: 1}", "{id: 2, name: n2, p: 2}", "{id: 3, name: n3n33, p: 0}",
                "{id: 4, name: m, p: 1}"), maps(t.table()));
    }

    @Test
    void testAMERGESourceKeyMustBeAColumnOfItsOwn() {
        final var t = new TestMutations(rows(1, 2));
        final var engine = engine(Map.of("t", t));
        assertEquals("MERGE source has no column nope", failsWith(engine.execute("MERGE INTO 't' t USING "
                + "(SELECT id + 1 AS k FROM 't') s ON t.id = s.nope WHEN MATCHED THEN DELETE"), Kind.INVALID)
                .message());
        assertTrue(t.calls().isEmpty());
    }

    // A source column that a key's target name would hide moves aside; an expression still reads it as s.id, and
    // UPDATE SET * does not set it.
    @Test
    void testASourceColumnAKeysTargetNameWouldHideMovesAside() {
        final var source = "MERGE INTO 't' t USING (SELECT id + 1 AS k, 7 AS id, 'z' AS name FROM 't') s "
                + "ON t.id = s.k ";
        final var updated = new TestMutations(rows(1, 2));
        ok(engine(Map.of("t", updated)).execute(source + "WHEN MATCHED THEN UPDATE SET p = s.id + 10"));
        assertEquals(List.of("1 n1 1", "2 n2 17"), lines(updated.table()));
        final var all = new TestMutations(rows(1, 2));
        ok(engine(Map.of("t", all)).execute(source + "WHEN MATCHED THEN UPDATE SET *"));
        assertEquals(List.of("1 n1 1", "2 z 2"), lines(all.table()));
        final var inserted = new TestMutations(rows(1, 2));
        ok(engine(Map.of("t", inserted)).execute("MERGE INTO 't' t USING (SELECT id + 1 AS k, 7 AS id, 'z' AS name, "
                + "id AS p FROM 't') s ON t.id = s.k WHEN NOT MATCHED THEN INSERT *"));
        assertEquals(List.of("1 n1 1", "2 n2 2", "3 z 2"), lines(inserted.table()));
        final var deleted = new TestMutations(rows(1, 2));
        ok(engine(Map.of("t", deleted)).execute(source + "WHEN MATCHED THEN DELETE"));
        assertEquals(List.of("1 n1 1"), lines(deleted.table()));
    }

    @Test
    void testAMERGESETOverSidesOfOneNameIsInvalid() {
        final var t = new TestMutations(rows(1, 2));
        final var engine = engine(Map.of("t", t));
        assertEquals("MERGE target and source are both named t; alias one to tell their columns apart",
                failsWith(engine.execute("MERGE INTO 't' t USING (SELECT 1 AS id) t ON t.id = t.id "
                        + "WHEN MATCHED THEN UPDATE SET name = 'z'"), Kind.INVALID).message());
        // Without SET values the names need not differ.
        ok(engine.execute("MERGE INTO 't' t USING (SELECT 1 AS id) t ON t.id = t.id WHEN MATCHED THEN DELETE"));
        assertEquals(List.of("2 n2 2"), lines(t.table()));
    }

    @Test
    void testAMERGESETOfAColumnTheTargetLacksIsInvalid() {
        final var t = new TestMutations(rows(1));
        final var engine = engine(Map.of("t", t));
        assertEquals("MERGE sets \"nope\", which is not a column of t", failsWith(engine.execute("MERGE INTO 't' t "
                + "USING (SELECT 1 AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET nope = 'z'"), Kind.INVALID)
                .message());
    }

    @Test
    void testAMERGESETConvertsAsUPDATEDoes() {
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false),
                Field.decimal("d", 10, 2).withNullable(true), Field.of("f", DataType.FLOAT64, true),
                Field.of("s", DataType.INT32, true)));
        final var t = new TestMutations(ok(Table.rows("t", List.of(Map.of("id", 1L, "f", 1.5, "s", 10L)), schema)));
        final var engine = engine(Map.of("t", t));
        ok(engine.execute("MERGE INTO 't' t USING (SELECT 1 AS id) s ON t.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET s = s.id * 100, d = 2"));
        assertEquals(List.of("{id: 1, d: 2.00, f: 1.5, s: 100}"), maps(t.table()));
        failsWith(engine.execute("MERGE INTO 't' t USING (SELECT 1 AS id) s ON t.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET d = s.id / 3"), Kind.INVALID, "SET value of type float64 cannot be "
                        + "stored in column \"d\" of type decimal; CAST it explicitly");
        // A decimal is stored into a float column.
        ok(engine.execute("MERGE INTO 't' t USING (SELECT 1 AS id) s ON t.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET f = t.d"));
        assertEquals(List.of("{id: 1, d: 2.00, f: 2.0, s: 100}"), maps(t.table()));
        ok(engine.execute("MERGE INTO 't' t USING (SELECT 1 AS id, 2.5 AS f, 3.25 AS d) s ON t.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET *"));
        assertEquals(List.of("{id: 1, d: 3.25, f: 2.5, s: 100}"), maps(t.table()));
    }

    @Test
    void testAMERGESourceQueryIsCapped() {
        final var t = new TestMutations(rows(1, 2));
        final var engine = DMLTests.engine(engines, Map.of("t", t), EngineOptions.builder().readOnly(false)
                .maxMaterializedRows(1L));
        failsWith(engine.execute("MERGE INTO 't' t USING (SELECT id FROM 't') s ON t.id = s.id "
                + "WHEN MATCHED THEN DELETE"), Kind.LIMIT, "maxRows=1");
        assertTrue(t.calls().isEmpty());
        ok(engine.execute("MERGE INTO 't' t USING (SELECT id FROM 't' WHERE id = 1) s ON t.id = s.id "
                + "WHEN MATCHED THEN DELETE"));
        assertEquals(List.of("2 n2 2"), lines(t.table()));
    }

    @Test
    void testAMERGEWithOnlyWHENNOTMATCHEDInsertsTheUnmatchedRows() {
        // Matched rows are left as they are.
        final var t = new TestMutations(rows(0, 1, 2, 3));
        final var engine = engine(Map.of("t", t, "source", new TestMutations(keyed())));
        assertEquals(1, version(ok(engine.execute("MERGE INTO 't' t USING 'source' s ON t.id = s.key "
                + "WHEN NOT MATCHED THEN INSERT *"))));
        assertEquals(List.of("0 n0 0", "1 n1 1", "2 n2 2", "20 c 9", "3 n3 0", "5 b 8"), lines(t.table()));
    }

    @Test
    void testTheWritersErrPassesThrough() {
        final var t = new TestMutations(rows(1, 2));
        final var engine = engine(Map.of("t", t));
        failsWith(engine.execute("MERGE INTO 't' t USING (SELECT 1 AS id UNION ALL SELECT 1) s ON t.id = s.id "
                + "WHEN MATCHED THEN DELETE"), Kind.INVALID, "cardinality");
        assertEquals(0, t.version());
    }

    /**
     * A file a query loads whole takes the engine's materialization caps.
     */
    @Nested
    class LoadCaps {

        @TempDir
        Path directory;

        private String json;

        private String delta;

        @BeforeEach
        void setup() throws IOException {
            // A JSON array: its schema needs the whole file, so it loads whole.
            final var path = directory.resolve("f.json");
            Files.writeString(path, "[" + String.join(", ", IntStream.range(0, 5).mapToObj(i -> "{\"id\": " + i
                    + "}").toList()) + "]");
            json = path.toString();
            delta = directory.resolve("d").toString();
            ok(new DeltaWriter(DeltaOptions.defaults()).write(new LocalStorage(), Location.file(delta),
                    ok(Table.rows("d", List.of(Map.of("id", 1L))))));
        }

        private SQLEngine open(final long rows) {
            return ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).maxMaterializedRows(rows)
                    .build()));
        }

        /**
         * COUNT(*) reads the file batch by batch and materializes one row, so the cap of 2 does not apply.
         */
        @Test
        void testAQueryStreamsAFileRatherThanLoadingItWhole() {
            try (var engine = open(2)) {
                assertEquals(5L, ok(engine.execute("SELECT COUNT(*) AS n FROM '" + json + "'")).row(0).get("n"));
            }
        }

        @Test
        void testAMERGESourceFilePastTheRowCapIsLimit() {
            try (var engine = open(2)) {
                failsWith(engine.execute("MERGE INTO '" + delta + "' t USING '" + json + "' s ON t.id = s.id "
                        + "WHEN MATCHED THEN DELETE"), Kind.LIMIT);
            }
        }

        @Test
        void testAMERGESourceFileWithinTheCapIsRead() {
            try (var engine = open(5)) {
                ok(engine.execute("MERGE INTO '" + delta + "' t USING '" + json + "' s ON t.id = s.id "
                        + "WHEN MATCHED THEN DELETE"));
            }
        }
    }
}
