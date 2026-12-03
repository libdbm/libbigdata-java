package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * CREATE TABLE AS, CREATE TABLE with columns, DROP TABLE and CREATE TEMP VIEW on an engine's registered tables; then
 * the engine's checks and their messages.
 */
class CreateTableTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).build()));
        final var third = new HashMap<String, Object>();
        third.put("id", 3L);
        third.put("name", null);
        ok(engine.register("t", ok(Table.rows("t", List.of(Map.of("id", 1L, "name", "a"), Map.of("id", 2L,
                "name", "b"), third), new Schema(
                        List.of(Field.of("id", DataType.INT64, true), Field.of("name",
                                DataType.STRING, true)))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * The rows {@code sql} gives, each as its values in order.
     */
    private List<List<Object>> rows(final String sql) {
        final var table = ok(engine.execute(sql));
        final var out = new ArrayList<List<Object>>();
        for (var i = 0; i < table.size(); i++) {
            final var row = i;
            out.add(Arrays.asList(IntStream.range(0, table.columns().size())
                    .mapToObj(k -> table.column(k).value(row)).toArray()));
        }
        return out;
    }

    /**
     * The one status value a DDL statement answers.
     */
    private String status(final String sql) {
        return (String) ok(engine.execute(sql)).column("result").value().orElseThrow().value(0);
    }

    @Test
    void testCREATETABLEASHoldsTheResultWhichLaterReadsSee() {
        ok(engine.execute("CREATE TABLE c AS SELECT id, name FROM t WHERE id > 1"));
        assertEquals(List.of(List.of(2L, "b"), Arrays.asList(3L, null)), rows("SELECT id, name FROM c ORDER BY id"));
        // A snapshot: changing t afterwards does not change c.
        ok(engine.register("t", ok(Table.rows("t", List.of(Map.of("id", 9L, "name", "z"))))));
        assertEquals(List.of(List.of(2L)), rows("SELECT COUNT(*) FROM c"));
    }

    @Test
    void testCREATETABLEASTakesAWITHAndORREPLACEAndIFNOTEXISTS() {
        ok(engine.execute("CREATE TABLE c AS WITH w AS (SELECT 5 AS x) SELECT x FROM w"));
        failsWith(engine.execute("CREATE TABLE c AS SELECT 1 AS x"), Kind.INVALID, "already exists");
        ok(engine.execute("CREATE TABLE IF NOT EXISTS c AS SELECT 1 AS x"));
        assertEquals(List.of(List.of(5L)), rows("SELECT x FROM c"));
        ok(engine.execute("CREATE OR REPLACE TABLE c AS SELECT 7 AS x"));
        assertEquals(List.of(List.of(7L)), rows("SELECT x FROM c"));
    }

    @Test
    void testCREATETABLEWithColumnsIsAnEmptyTableOfThatSchema() {
        ok(engine.execute("CREATE TEMP TABLE e(a INTEGER, b VARCHAR, c DECIMAL(5,2))"));
        final var result = ok(engine.execute("SELECT * FROM e"));
        assertEquals(0, result.size());
        assertEquals(List.of(DataType.INT32, DataType.STRING, DataType.DECIMAL),
                result.schema().fields().stream().map(Field::type).toList());
        assertEquals(2, result.schema().fields().getLast().scale());
    }

    @Test
    void testDROPTABLEUnregistersIFEXISTSToleratesNone() {
        ok(engine.execute("DROP TABLE t"));
        failsWith(engine.execute("SELECT * FROM t"), Kind.MISSING);
        failsWith(engine.execute("DROP TABLE t"), Kind.MISSING);
        ok(engine.execute("DROP TABLE IF EXISTS t"));
    }

    @Test
    void testAViewNameIsNotATableName() {
        ok(engine.execute("CREATE TEMP VIEW v AS SELECT 1 AS x"));
        assertEquals(List.of(List.of(1L)), rows("SELECT x FROM v"));
        failsWith(engine.execute("CREATE TABLE v AS SELECT 1 AS x"), Kind.INVALID, "view");
        failsWith(engine.execute("DROP TABLE v"), Kind.INVALID, "view");
    }

    @Test
    void testTheResultIsHeldWithinTheEngineCaps() {
        try (var capped = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).maxMaterializedRows(2L)
                .build()))) {
            ok(capped.register("t", ok(Table.rows("t", IntStream.range(0, 5)
                    .mapToObj(i -> Map.<String, Object>of("id", (long) i)).toList()))));
            failsWith(capped.execute("CREATE TABLE c AS SELECT id FROM t"), Kind.LIMIT);
            failsWith(capped.execute("SELECT * FROM c"), Kind.MISSING);
        }
    }

    @Test
    void testAReadOnlyEngineRefusesBoth() {
        try (var reader = ok(SQLEngine.open(EngineOptions.defaults()))) {
            ok(reader.register("t", ok(Table.rows("t", List.of(Map.of("id", 1L))))));
            failsWith(reader.execute("CREATE TABLE c AS SELECT 1 AS x"), Kind.DENIED);
            failsWith(reader.execute("DROP TABLE t"), Kind.DENIED);
        }
    }

    // The engine's checks and their messages.

    @Test
    void testEachStatementAnswersItsStatus() {
        assertEquals("CREATE TABLE c", status("CREATE TABLE c AS SELECT 1 AS x"));
        assertEquals("table exists: c", status("CREATE TABLE IF NOT EXISTS c AS SELECT 2 AS x"));
        assertEquals("table exists: t", status("CREATE TABLE IF NOT EXISTS t(a INTEGER)"));
        assertEquals("CREATE TABLE c", status("CREATE OR REPLACE TEMPORARY TABLE c AS SELECT 7 AS x"));
        assertEquals("DROP TABLE c", status("DROP TABLE c"));
        assertEquals("table absent: c", status("DROP TABLE IF EXISTS c"));
        assertEquals("CREATE VIEW w", status("CREATE TEMPORARY VIEW w AS SELECT 2 AS x"));
        assertEquals(List.of(List.of(2L)), rows("SELECT x FROM w"));
    }

    @Test
    void testTheFormsOfCREATETABLE() {
        ok(engine.execute("CREATE TABLE p AS (SELECT 1 AS x)"));
        ok(engine.execute("CREATE TABLE q AS VALUES (1, 'a')"));
        assertEquals(List.of(List.of(1L, "a")), rows("SELECT * FROM q"));
        // A column NOT NULL, a bare DECIMAL (18,3), DECIMAL(5) of scale 0; an INSERT makes every column nullable.
        ok(engine.execute("CREATE TABLE e(a INTEGER NOT NULL, b VARCHAR, c DECIMAL, d DECIMAL(5), m TINYINT)"));
        final var fields = ok(engine.execute("SELECT * FROM e")).schema().fields();
        assertEquals(List.of(false, true, true, true, true), fields.stream().map(Field::nullable).toList());
        assertEquals(Arrays.asList(null, null, 18, 5, null), fields.stream().map(Field::precision).toList());
        assertEquals(Arrays.asList(null, null, 3, 0, null), fields.stream().map(Field::scale).toList());
        assertEquals(DataType.INT8, fields.getLast().type());
        ok(engine.execute("INSERT INTO e (a, c, d) VALUES (1, 2.5, 3)"));
        assertEquals(1, ok(engine.execute("SELECT * FROM e WHERE c = 2.5 AND d = 3")).size());
        // OR REPLACE takes a table's name whatever it held.
        ok(engine.execute("CREATE OR REPLACE TABLE t(a INTEGER)"));
        assertEquals(List.of("a"), ok(engine.execute("SELECT * FROM t")).schema().names());
    }

    @Test
    void testAQueryWithAWITHIsHeldWithinTheCapsToo() {
        try (var capped = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).maxMaterializedRows(2L)
                .build()))) {
            ok(capped.register("t", ok(Table.rows("t", IntStream.range(0, 5)
                    .mapToObj(i -> Map.<String, Object>of("id", (long) i)).toList()))));
            failsWith(capped.execute("CREATE TABLE c AS WITH w AS (SELECT id FROM t) SELECT id FROM w"), Kind.LIMIT);
            failsWith(capped.execute("SELECT * FROM c"), Kind.MISSING);
        }
    }

    @Test
    void testADataFrameIsReplacedOrDropped() {
        ok(engine.register("f", DataFrame.of(ok(Table.rows("f", List.of(Map.of("x", 1L)))))));
        failsWith(engine.execute("CREATE TABLE f AS SELECT 2 AS x"), Kind.INVALID, "Table already exists: f");
        ok(engine.execute("DROP TABLE f"));
        failsWith(engine.execute("SELECT * FROM f"), Kind.MISSING, "Table not found: f");
        ok(engine.register("f", DataFrame.of(ok(Table.rows("f", List.of(Map.of("x", 1L)))))));
        ok(engine.execute("CREATE OR REPLACE TABLE f AS SELECT 2 AS x"));
        assertEquals(List.of(List.of(2L)), rows("SELECT x FROM f"));
    }

    @Test
    void testTheTableStatementsAreRefused() {
        ok(engine.execute("CREATE VIEW v AS SELECT 1 AS x"));
        for (final var entry : List.of(
                List.of("CREATE TABLE T AS SELECT 1 AS x", "invalid", "Table already exists: T"),
                List.of("CREATE TABLE v AS SELECT 1 AS x", "invalid", "v is a view, not a table"),
                List.of("CREATE TABLE IF NOT EXISTS v AS SELECT 1", "invalid", "v is a view, not a table"),
                List.of("DROP TABLE v", "invalid", "v is a view: use DROP VIEW"),
                List.of("DROP TABLE nowhere", "missing", "Table not found: nowhere"),
                List.of("CREATE TABLE z(a INTEGER, a VARCHAR)", "invalid", "Duplicate field name: a"),
                List.of("CREATE TABLE z AS SELECT * FROM nowhere", "missing", "Table not found: nowhere"),
                List.of("CREATE TABLE z(a FOO)", "invalid",
                        "SQL Parse Error at line 1, column 1: \"SELECT\" (case-insensitive) expected"),
                List.of("CREATE TABLE z()", "invalid",
                        "SQL Parse Error at line 1, column 1: \"SELECT\" (case-insensitive) expected"))) {
            final var error = Results.err(engine.execute(entry.getFirst()));
            assertEquals(Kind.valueOf(entry.get(1).toUpperCase(Locale.ROOT)), error.kind(), entry.getFirst());
            assertEquals(entry.get(2), error.message(), entry.getFirst());
        }
        failsWith(engine.execute("SELECT * FROM z"), Kind.MISSING);
    }

    @Test
    void testAReadOnlyEngineRefusesEachWrite() {
        try (var reader = ok(SQLEngine.open(EngineOptions.defaults()))) {
            assertEquals("Access denied: CreateTableStatement on a read-only engine",
                    failsWith(reader.execute("CREATE TABLE e(a INTEGER)"), Kind.DENIED).message());
            assertEquals("Access denied: DropTableStatement on a read-only engine",
                    failsWith(reader.execute("DROP TABLE IF EXISTS t"), Kind.DENIED).message());
        }
    }

    @Test
    void testCreateTableWhoseWorkerIsInterruptedRegistersTheTable() {
        // A storage whose reads interrupt the reading thread: the interrupt lands after the statement took the engine
        // lock and before it registers its table, so it answers as the catalog stands.
        final Fault fault = (operation, location) -> {
            if (operation == Fault.Operation.READ) {
                Thread.currentThread().interrupt();
            }
            return Optional.empty();
        };
        final var memory = new MemoryStorage(fault);
        final var lake = ok(Location.parse("mem://lake"));
        ok(new ParquetWriter(ParquetOptions.defaults()).write(memory, ok(lake.child("f.parquet")), ok(Table.rows("f",
                List.of(Map.of("id", 1L), Map.of("id", 2L))))));
        try (var mounted = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(memory, lake)))
                .readOnly(false).build()))) {
            ok(mounted.execute("CREATE TABLE c AS SELECT * FROM 'f.parquet'"));
            assertEquals(2, ok(mounted.execute("SELECT * FROM c")).size());
        }
    }
}
