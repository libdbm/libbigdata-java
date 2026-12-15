package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The engine end to end over registered tables: a filtered, projected SELECT, the output column names and types,
 * the failures and their kinds, the read-only check, the lock and deadline, and the catalog calls.
 */
class SQLEngineTests {

    private SQLEngine engine;

    private static Table table() {
        return Table.of("t", List.of(IntegerColumn.of("a", DataType.INT64, List.of(1L, 2L, 3L, 4L), false).value(),
                IntegerColumn.of("c", DataType.INT64, List.of(1L, 2L, 3L, 4L), false).value(),
                StringColumn.of("s", List.of("x", "y", "z", "w"), false).value()),
                new Schema(List.of(Field.of("a", DataType.INT64, false), Field.of("c", DataType.INT64, false),
                        Field.of("s", DataType.STRING, false))))
                .value();
    }

    // The fields as qualifier.name:type:nullable.
    private static List<String> fields(final Table table) {
        return table.schema().fields().stream()
                .map(field -> field.qualifier() + "." + field.name() + ":" + field.type() + ":" + field.nullable())
                .toList();
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", table()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Table query(final String sql) {
        return ok(engine.execute(sql));
    }

    @Test
    void testAFilteredProjectionRunsOverARegisteredTable() {
        final var result = query("SELECT a + 1 AS b FROM t WHERE c > 2");
        assertEquals(List.of("null.b:int64:true"), fields(result));
        assertEquals(List.of(Map.of("b", 4L), Map.of("b", 5L)), result.rows());
        assertEquals("result", result.name());
    }

    @Test
    void testAStarKeepsTheTablesFieldsQualifiedByItsName() {
        final var result = query("SELECT * FROM t WHERE a > 3");
        assertEquals(List.of("t.a:int64:false", "t.c:int64:false", "t.s:string:false"), fields(result));
        assertEquals(List.of(Map.of("a", 4L, "c", 4L, "s", "w")), result.rows());
        assertEquals(List.of("T.a:int64:false", "T.c:int64:false", "T.s:string:false"),
                fields(query("SELECT * FROM T")));
    }

    @Test
    void testUnaliasedColumnsAreNamed() {
        assertEquals(List.of("null.expr:int64:true", "null.expr_2:int64:true"), fields(query("SELECT a + 1, c * 2 "
                + "FROM t")));
        // A repeated column name is numbered.
        assertEquals(List.of("null.a:int64:true", "null.a_1:int64:true"), fields(query("SELECT a, a FROM t")));
        assertEquals(List.of("null.a:int64:true", "null.a_1:int64:true"), fields(query("SELECT t.a, a FROM t")));
        final var derived = query("SELECT d.x, x FROM (SELECT a AS x FROM t) d");
        assertEquals(List.of("null.x:int64:true", "null.x_1:int64:true"), fields(derived));
        assertEquals(Map.of("x", 1L, "x_1", 1L), derived.row(0));
    }

    @Test
    void testASelectWithoutFromReadsOneRow() {
        final var one = query("SELECT 1");
        assertEquals(List.of("null.expr:int32:true"), fields(one));
        assertEquals(List.of(Map.of("expr", 1L)), one.rows());
        final var two = query("SELECT 1 + 1, 2");
        assertEquals(List.of("null.expr:int32:true", "null.expr_2:int32:true"), fields(two));
        assertEquals(List.of(Map.of("expr", 2L, "expr_2", 2L)), two.rows());
        final var nothing = query("SELECT NULL");
        assertEquals(List.of("null.expr:null:true"), fields(nothing));
        assertNull(nothing.row(0).get("expr"));
        assertEquals(4, query("SELECT 1 FROM t").size());
    }

    @Test
    void testArithmeticAndPredicates() {
        // Division and modulo by zero are INVALID, as in standard SQL (SQLSTATE 22012).
        failsWith(engine.execute("SELECT 1 / 0"), Kind.INVALID, "division by zero");
        failsWith(engine.execute("SELECT 5 % 0"), Kind.INVALID, "division by zero");
        assertEquals(List.of(1L, 4L), query("SELECT a, s FROM t WHERE s LIKE 'x%' OR a >= 4").column("a")
                .value().orElseThrow().values());
        assertEquals(List.of(2L), query("SELECT a FROM t WHERE a > 1 AND c < 4 AND a <> 3").column("a")
                .value().orElseThrow().values());
        // IS [NOT] TRUE takes a boolean, as in standard SQL.
        failsWith(engine.execute("SELECT a FROM t WHERE a IS NOT TRUE"), Kind.INVALID,
                "Cannot compare an int64 with a boolean");
        assertEquals(0, query("SELECT a FROM t WHERE NULL").size());
        // A number compared with a boolean is refused, as in standard SQL.
        failsWith(engine.execute("SELECT a FROM t WHERE a = true"), Kind.INVALID,
                "Cannot compare an int64 with a boolean");
        // NOT takes a boolean, as in standard SQL.
        failsWith(engine.execute("SELECT NOT a FROM t"), Kind.INVALID, "Cannot compare an int64 with a boolean");
        // AND and OR take booleans too, as NOT does.
        for (final var sql : List.of("SELECT a AND TRUE FROM t", "SELECT a FROM t WHERE a > 1 AND c")) {
            failsWith(engine.execute(sql), Kind.INVALID, "An operand of AND must be boolean, not int64");
        }
        for (final var sql : List.of("SELECT TRUE OR a FROM t", "SELECT a FROM t WHERE c OR a > 1",
                "SELECT a FROM t WHERE NOT (a OR c)")) {
            failsWith(engine.execute(sql), Kind.INVALID, "An operand of OR must be boolean, not int64");
        }
        assertEquals("An operand of AND must be boolean, not decimal; compare it (for example x <> 0)",
                failsWith(engine.execute("SELECT 1.5 AND TRUE"), Kind.INVALID).message());
        failsWith(engine.execute("SELECT CAST(1 AS DOUBLE) OR FALSE"), Kind.INVALID,
                "An operand of OR must be boolean, not float64");
        assertEquals(List.of(2L, 3L), query("SELECT a FROM t WHERE (a > 1 AND c < 4) OR NULL").column("a")
                .value().orElseThrow().values());
        final var negated = query("SELECT NOT (a > 2) FROM t");
        assertEquals(List.of("null.expr:boolean:true"), fields(negated));
        assertEquals(List.of(true, true, false, false), negated.column("expr").value().orElseThrow().values());
        failsWith(engine.execute("SELECT 9223372036854775807 + 1"), Kind.INVALID,
                "integer overflow in \"expr\": 9223372036854775807 + 1 exceeds the signed 64-bit range");
    }

    @Test
    void testTableNamesAndUnquotedColumnNamesMatchInAnyCase() {
        assertEquals(4, query("SELECT a FROM T").size());
        // An unquoted column matches in any case and a quoted one exactly.
        assertEquals(List.of("a"), query("SELECT A FROM t").schema().names());
        failsWith(engine.execute("SELECT \"A\" FROM t"), Kind.INVALID,
                "Unknown column: A (for the string 'A', use single quotes)");
    }

    @Test
    void testAliasesQualifyTheirTablesColumns() {
        assertEquals(4, query("SELECT x.a FROM t x").size());
        assertEquals(List.of("null.a:int64:true"), fields(query("SELECT a FROM t x")));
        assertEquals("Unknown column: t.a", failsWith(engine.execute("SELECT t.a FROM t x"), Kind.INVALID)
                .message());
        assertEquals("Unknown column: zz.a", failsWith(engine.execute("SELECT zz.a FROM t"), Kind.INVALID)
                .message());
    }

    @Test
    void testAColumnAliasListRenamesTheLeadingColumns() {
        assertEquals(List.of(1L, 2L, 3L, 4L), query("SELECT p FROM t x(p)").column("p").value().orElseThrow().values());
        assertEquals(List.of("x.p:int64:true", "x.c:int64:true", "x.s:string:true"),
                fields(query("SELECT * FROM t x(p)")));
        failsWith(engine.execute("SELECT a FROM t x(p)"), Kind.INVALID,
                "Unknown column: a (for the string 'a', use single quotes)");
        assertEquals("Table x has 3 columns but 4 column aliases were given",
                failsWith(engine.execute("SELECT a FROM t x(p, q, r, z)"), Kind.INVALID).message());
    }

    @Test
    void testSQLIsAFrameOverTheResultOfExecute() {
        final var frame = ok(engine.sql("SELECT a, s FROM t WHERE a > 2"));
        final var table = ok(frame.execute());
        assertEquals(ok(engine.execute("SELECT a, s FROM t WHERE a > 2")).rows(), table.rows());
        assertEquals(List.of(Map.of("a", 3L, "s", "z"), Map.of("a", 4L, "s", "w")), table.rows());
        // Failures as execute reports them.
        assertEquals("Table not found: nope", failsWith(engine.sql("SELECT a FROM nope"), Kind.MISSING).message());
        assertEquals("Cannot apply + to string and int32; CAST the string to a number",
                failsWith(engine.sql("SELECT s + 1 FROM t"), Kind.INVALID).message());
        failsWith(engine.sql("SELECT FROM"), Kind.INVALID, "SQL Parse Error");
    }

    @Test
    void testFailuresKeepKindsAndMessages() {
        assertEquals("Table not found: nope", failsWith(engine.execute("SELECT a FROM nope"), Kind.MISSING)
                .message());
        assertEquals("Cannot apply + to string and int32; CAST the string to a number",
                failsWith(engine.execute("SELECT s + 1 FROM t"), Kind.INVALID).message());
        assertEquals("A string literal '1' cannot be compared or combined with a int64 value; write a number, or "
                + "CAST('1' AS BIGINT)",
                failsWith(engine.execute("SELECT a FROM t WHERE a = '1'"), Kind.INVALID)
                        .message());
        assertEquals("A string value cannot be compared or combined with a int32 value; CAST one side to the other's "
                + "type", failsWith(engine.execute("SELECT a FROM t WHERE s = 1"), Kind.INVALID).message());
        assertEquals("the operand of IS must be NULL, TRUE, or FALSE",
                failsWith(engine.execute("SELECT a FROM t WHERE a IS 5"), Kind.UNSUPPORTED).message());
        // EXISTS in a select list, as standard SQL takes it.
        assertEquals(List.of(true),
                ok(engine.execute("SELECT EXISTS (SELECT 1) AS e")).column("e").value().orElseThrow()
                        .values());
        assertEquals("An aggregate function is not allowed in WHERE; use HAVING",
                failsWith(engine.execute("SELECT a FROM t WHERE SUM(a) > 1"), Kind.INVALID).message());
        failsWith(engine.execute("SELECT FROM"), Kind.INVALID, "SQL Parse Error");
    }

    @Test
    void testARepeatedAliasIsNumberedOnceTheColumnsAreKnown() {
        // A repeated alias is numbered.
        assertEquals(List.of("x", "x_1"), ok(engine.execute("SELECT a AS x, c AS x FROM t")).schema().names());
        failsWith(engine.execute("SELECT nope AS x, c AS x FROM t"), Kind.INVALID, "Unknown column: nope");
        // Inside a derived table the second is numbered, as DuckDB numbers it.
        assertEquals(List.of("p"), ok(engine.execute("SELECT d.p FROM (SELECT a AS x, c AS x FROM t) d(p, q)"))
                .schema().names());
    }

    @Test
    void testMainAndMemoryMainNameTheCatalogAndAnyOtherSchemaIsInvalid() {
        // DuckDB's default schema, in any case, while parsing.
        final var rows = ok(engine.execute("SELECT a FROM t ORDER BY a")).rows();
        assertEquals(rows, ok(engine.execute("SELECT a FROM main.t ORDER BY a")).rows());
        assertEquals(rows, ok(engine.execute("SELECT t.a FROM Memory.MAIN.t ORDER BY a")).rows());
        assertEquals(rows, ok(engine.execute("SELECT x.a FROM `main`.t AS x ORDER BY a")).rows());
        assertEquals("SQL Parse Error: Unknown schema s: tables are in main",
                failsWith(engine.execute("SELECT a FROM s.t"), Kind.INVALID).message());
        assertEquals("SQL Parse Error: Unknown schema a.b.c: tables are in main",
                failsWith(engine.execute("SELECT a FROM t JOIN a.b.c.t ON TRUE"), Kind.INVALID).message());
    }

    @Test
    void testISUNKNOWNIsISNULL() {
        // The standard's <truth value> UNKNOWN.
        assertEquals(Map.of("x", true, "y", false), ok(engine.execute("SELECT NULL IS UNKNOWN AS x, "
                + "NULL IS NOT UNKNOWN AS y")).row(0));
        assertEquals(List.of(false), ok(engine.execute("SELECT 1 IS UNKNOWN AS x")).column(0).values());
        assertEquals(List.of(2L), ok(engine.execute("SELECT a FROM t WHERE ((CASE WHEN a = 2 THEN NULL ELSE a END) "
                + "> 1) IS UNKNOWN")).column(0).values());
        assertEquals(List.of(1L, 3L, 4L), ok(engine.execute("SELECT a FROM t WHERE (CASE WHEN a = 2 THEN NULL "
                + "ELSE a END > 1) IS NOT UNKNOWN ORDER BY a")).column(0).values());
    }

    @Test
    void testAReadOnlyEngineRefusesWrites() {
        assertEquals("Access denied: CreateViewStatement on a read-only engine",
                failsWith(engine.execute("CREATE VIEW v AS SELECT 1"), Kind.DENIED).message());
        assertEquals("Access denied: DeleteStatement on a read-only engine",
                failsWith(engine.execute("DELETE FROM 'data.parquet'"), Kind.DENIED).message());
        final var writable = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).build()));
        // The default writer, Delta, reports that no table is there.
        failsWith(writable.execute("DELETE FROM 'data.parquet'"), Kind.MISSING, "Not a Delta table (no _delta_log)");
        writable.close();
    }

    @Test
    void testTheCapsStopAResultThatPassesThem() {
        failsWith(engine.execute("SELECT a FROM t", ScanOptions.builder().maxRows(3L).build()), Kind.LIMIT,
                "query result exceeds maxRows=3");
        assertEquals(4, ok(engine.execute("SELECT a FROM t", ScanOptions.builder().maxRows(4L).build())).size());
    }

    @Test
    void testTheCatalogListsReplacesAndDescribesTables() {
        assertEquals(List.of("t"), engine.tables());
        ok(engine.register("U", table()));
        assertEquals(List.of("t", "u"), engine.tables());
        assertEquals(table().schema(), ok(engine.schema("T")));
        assertEquals("Table not found: nope", failsWith(engine.schema("nope"), Kind.MISSING).message());
        final var replacement = Table.of("t", List.of(IntegerColumn.of("a", DataType.INT64, List.of(9L), false)
                .value()), new Schema(List.of(Field.of("a", DataType.INT64, false)))).value();
        ok(engine.register("T", replacement));
        assertEquals(List.of(9L), query("SELECT a FROM t").column("a").value().orElseThrow().values());
    }

    @Test
    void testADisposedEngineThrows() {
        ok(engine.dispose(Duration.ofSeconds(1)));
        ok(engine.dispose(Duration.ofSeconds(1)));
        assertThrows(IllegalStateException.class, () -> engine.execute("SELECT 1"));
    }

    @Test
    void testAQueryWaitsForTheOneBeforeItAtMostTheLockTimeout() throws Exception {
        final var clock = new Stall();
        final var locked = ok(SQLEngine.open(EngineOptions.builder().clock(clock).lock(Duration.ofMillis(50))
                .build()));
        ok(locked.register("t", table()));
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            final var first = executor.submit(() -> locked.execute("SELECT a FROM t"));
            assertTrue(clock.entered.await(5, TimeUnit.SECONDS));
            failsWith(locked.execute("SELECT a FROM t"), Kind.TIMEOUT,
                    "Timed out waiting for a prior query on this SQLEngine to finish after PT0.05S");
            failsWith(locked.dispose(Duration.ofMillis(20)), Kind.TIMEOUT, "with 1 operation(s) still active");
            clock.released.countDown();
            assertEquals(4, ok(first.get(5, TimeUnit.SECONDS)).size());
        }
        ok(locked.dispose(Duration.ofSeconds(1)));
    }

    @Test
    void testAQueryDeadlineBoundsTheWaitAndTheRun() throws Exception {
        final var clock = new Stall();
        final var timed = ok(SQLEngine.open(EngineOptions.builder().clock(clock).timeout(Duration.ofMillis(100))
                .build()));
        ok(timed.register("t", table()));
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            final var first = executor.submit(() -> timed.execute("SELECT a FROM t"));
            assertTrue(clock.entered.await(5, TimeUnit.SECONDS));
            failsWith(timed.execute("SELECT a FROM t"), Kind.TIMEOUT,
                    "Query exceeded its deadline waiting for an earlier query on this SQLEngine");
            Thread.sleep(150);
            clock.released.countDown();
            // The first query, stalled under the lock, is answered at its deadline.
            assertEquals("Query exceeded its deadline while running", failsWith(first.get(5, TimeUnit.SECONDS),
                    Kind.TIMEOUT).message());
        }
        assertFalse(ok(timed.execute("SELECT a FROM t")).isEmpty());
        timed.close();
    }

    // toBuilder copies every setting, and only the ones set again are replaced.
    @Test
    void testToBuilderCopiesEverySetting() {
        final var options = EngineOptions.builder().mounts(List.of(new Mount(new MemoryStorage(),
                Location.parse("mem://root").value()))).external(true).readOnly(false).lock(Duration.ofSeconds(1))
                .threshold(7L).directory(Path.of("spill")).maxOutputRows(1L).memory(2L).maxSpillBytes(3L)
                .maxMaterializedRows(4L).maxMaterializedBytes(5L).unbounded(true).strict(true)
                .timeout(Duration.ofSeconds(2)).maxJoinPairs(6L).clock(Clock.fixed(Instant.EPOCH, ZoneOffset.UTC))
                .formats(Formats.of(List.of())).context(Context.of("x")).build();
        assertEquals(options, options.toBuilder().build());
        final var copy = options.toBuilder().maxJoinPairs(9L).build();
        assertEquals(9L, copy.maxJoinPairs());
        assertEquals(6L, options.maxJoinPairs());
        assertEquals(options, copy.toBuilder().maxJoinPairs(6L).build());
    }

    /**
     * A clock that holds the first statement inside the engine lock until it is released.
     */
    private static final class Stall extends Clock {

        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(final ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            if (entered.getCount() > 0) {
                entered.countDown();
                try {
                    released.await(5, TimeUnit.SECONDS);
                } catch (final InterruptedException error) {
                    Thread.currentThread().interrupt();
                }
            }
            return Instant.EPOCH;
        }
    }
}
