package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.internal.planner.LogicalPlanBuilder;
import com.libdbm.bigdata.sql.internal.planner.PhysicalPlanBuilder;
import com.libdbm.bigdata.sql.internal.planner.Pushdown;
import com.libdbm.bigdata.sql.parser.SQLParser;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * A WHERE conjunct over one relation is applied at that relation's scan, below joins, so fewer rows reach the join.
 * The tests read the logical plan the filter rule gives, the step above a scan being its parent there. The test that a
 * date comparand prunes a Parquet file to the same answer writes {@code DATE '...' - INTERVAL 10 DAY}.
 */
class JoinPushdownTests {

    private final Catalog catalog = new Catalog();
    private SQLEngine engine;

    /**
     * The node directly above the scan of {@code table} in {@code plan}.
     */
    private static LogicalPlan above(final LogicalPlan plan, final String table) {
        for (final var child : plan.children()) {
            if (child instanceof LogicalPlan.Scan scan && scan.table().equals(table)) {
                return plan;
            }
            final var found = above(child, table);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    /**
     * The conjuncts of each filter of {@code plan}, outermost first, each written as its column and operator.
     */
    private static List<String> tests(final LogicalPlan plan) {
        final var out = new ArrayList<String>();
        if (plan instanceof LogicalPlan.Filter filter) {
            for (final var conjunct : LogicalExpression.conjuncts(filter.predicate())) {
                out.add(written(conjunct));
            }
        }
        plan.children().forEach(child -> out.addAll(tests(child)));
        return out;
    }

    private static String written(final LogicalExpression expression) {
        return switch (expression) {
            case LogicalExpression.Column column -> (column.table() == null ? "" : column.table() + ".")
                    + column.name();
            case LogicalExpression.Literal literal -> String.valueOf(literal.value());
            case LogicalExpression.Binary binary -> "(" + written(binary.left()) + " " + binary.operator() + " "
                    + written(binary.right()) + ")";
            default -> expression.toString();
        };
    }

    @BeforeEach
    void setup() {
        final var c = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 50; i++) {
            c.add(Map.of("ck", (long) i, "seg", i % 5 == 0 ? "B" : "A"));
        }
        final var o = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 500; i++) {
            o.add(Map.of("ok", (long) i, "ock", (long) (i % 50), "day", (long) (i % 30)));
        }
        final var tables = Map.of("c", ok(Table.rows("c", c)), "o", ok(Table.rows("o", o)));
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        tables.forEach((name, table) -> {
            ok(engine.register(name, table));
            catalog.register(name, table);
        });
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * The plan of {@code sql} after the filter rule.
     */
    private LogicalPlan plan(final String sql) {
        return Pushdown.filter(ok(new LogicalPlanBuilder(catalog).plan(ok(new SQLParser().parse(sql)))),
                new PhysicalPlanBuilder(catalog, EngineOptions.defaults()));
    }

    private Object count(final String sql) {
        return ok(engine.execute(sql)).rows().getFirst().get("n");
    }

    @Test
    void testAnInnerJoinFiltersEachSideAtItsScan() {
        final var plan = plan("SELECT o.ok FROM c JOIN o ON c.ck = o.ock WHERE c.seg = 'B' AND o.day < 10");
        assertEquals(List.of("(c.seg EQUAL B)"), tests(assertInstanceOf(LogicalPlan.Filter.class, above(plan, "c"))));
        assertEquals(List.of("(o.day LESS 10)"), tests(assertInstanceOf(LogicalPlan.Filter.class, above(plan, "o"))));
    }

    @Test
    void testAnOuterJoinFiltersOnlyItsPreservedSideOrANULLRejectingConjunct() {
        final var left = plan("SELECT c.ck FROM c LEFT JOIN o ON c.ck = o.ock WHERE o.day IS NULL");
        assertFalse(above(left, "o") instanceof LogicalPlan.Filter);
        final var rejecting = plan("SELECT c.ck FROM c LEFT JOIN o ON c.ck = o.ock WHERE o.day < 10");
        assertEquals(List.of("(o.day LESS 10)"),
                tests(assertInstanceOf(LogicalPlan.Filter.class, above(rejecting, "o"))));
    }

    @Test
    void testAConjunctTheScanAppliesIsTestedOnceExceptOverAPaddedSide() {
        assertEquals(List.of("(c.seg EQUAL B)"), tests(plan("SELECT c.ck FROM c WHERE c.seg = 'B'")));
        assertEquals(List.of("(c.seg EQUAL B)"), tests(plan("SELECT o.ok FROM c JOIN o ON c.ck = o.ock "
                + "WHERE c.seg = 'B'")));
        // The NULL-padded rows of a LEFT JOIN are tested above it.
        assertEquals(List.of("(o.day LESS 10)", "(o.day LESS 10)"), tests(plan("SELECT c.ck FROM c LEFT JOIN o "
                + "ON c.ck = o.ock WHERE o.day < 10")));
    }

    @Test
    void testTheAnswersAreTheSameAsWithoutThePushdown() {
        final var cases = new LinkedHashMap<String, Long>();
        cases.put("SELECT COUNT(*) AS n FROM c JOIN o ON c.ck = o.ock WHERE c.seg = 'B' AND o.day < 10", 34L);
        cases.put("SELECT COUNT(*) AS n FROM c LEFT JOIN o ON c.ck = o.ock AND o.day < 0 WHERE o.day IS NULL", 50L);
        cases.put("SELECT COUNT(*) AS n FROM c LEFT JOIN o ON c.ck = o.ock WHERE o.day < 10", 170L);
        cases.put("SELECT COUNT(*) AS n FROM c FULL JOIN o ON c.ck = o.ock WHERE c.seg = 'B'", 100L);
        cases.forEach((sql, n) -> assertEquals(n, count(sql), sql));
    }

    @Test
    void testANegatedNullTestIsNotPushedToAPaddedSide() {
        // `NOT (n.day IS NOT NULL)` is TRUE for a NULL-padded row: pushed to n's scan, it would leave c rows whose
        // only matches have a day unmatched.
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 100; i++) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("nk", (long) (i % 50));
            row.put("day", i < 10 ? null : (long) i);
            rows.add(row);
        }
        ok(engine.register("n", ok(Table.rows("n", rows))));
        assertEquals(10L, count("SELECT COUNT(*) AS n FROM c FULL JOIN n ON c.ck = n.nk "
                + "WHERE NOT (n.day IS NOT NULL)"));
    }

    @Test
    void testAConjunctThatCouldFailStaysAboveTheJoin() {
        final var plan = plan("SELECT o.ok FROM c JOIN o ON c.ck = o.ock WHERE 10 / (o.day - 5) > 1");
        assertFalse(above(plan, "o") instanceof LogicalPlan.Filter);
    }

    @Test
    void testADateComparandPrunesAParquetFileToTheSameAnswer(@TempDir final Path directory) {
        final var path = directory.resolve("d.parquet").toString();
        final var rows = new ArrayList<Map<String, Object>>();
        final var first = Instant.parse("1995-01-01T00:00:00Z");
        for (var i = 0; i < 4000; i++) {
            rows.add(Map.of("k", (long) i, "day", first.plus(Duration.ofDays(i / 10))));
        }
        final var dates = ok(Table.rows("d", rows, new Schema(List.of(Field.of("k", DataType.INT64),
                Field.of("day", DataType.DATE)))));
        ok(new ParquetWriter(ParquetOptions.builder().rows(500).build()).write(new LocalStorage(),
                Location.file(path), dates));
        try (var files = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
            ok(files.register("d", dates));
            for (final var where : List.of("day < DATE '1995-03-15'",
                    "day >= DATE '1995-03-15' - INTERVAL 10 DAY",
                    "day IN (DATE '1995-02-01', CAST('1995-06-30' AS DATE))")) {
                final var file = ok(files.execute("SELECT COUNT(*) AS n FROM '" + path + "' WHERE " + where));
                final var memory = ok(files.execute("SELECT COUNT(*) AS n FROM d WHERE " + where));
                assertEquals(memory.rows().getFirst().get("n"), file.rows().getFirst().get("n"), where);
            }
        }
    }
}
