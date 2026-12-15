package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.ColumnBounds;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.internal.BinaryOperator;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.Materializer;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.internal.physical.PhysicalFilter;
import com.libdbm.bigdata.sql.internal.physical.PhysicalHashJoin;
import com.libdbm.bigdata.sql.internal.physical.PhysicalProjection;
import com.libdbm.bigdata.sql.internal.physical.PhysicalTableScan;
import com.libdbm.bigdata.sql.internal.planner.Converter;
import com.libdbm.bigdata.sql.internal.planner.LogicalPlanBuilder;
import com.libdbm.bigdata.sql.internal.planner.PhysicalPlanBuilder;
import com.libdbm.bigdata.sql.internal.planner.Pushdown;
import com.libdbm.bigdata.sql.internal.planner.QueryPlanner;
import com.libdbm.bigdata.sql.parser.SQLParser;
import com.libdbm.bigdata.sql.parser.Statement;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigInteger;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.CTETests.row;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Filter and projection pushdown: pushdown is scoped to its scan and keeps results exact, over CSV (which prunes
 * nothing, so the tests check that pushdown changes no result), with the scoping's row-group tests over Parquet, SQL
 * pushdown and row-group pruning over Parquet,
 * then the rules on the plans they rewrite, and queries over a scan that drops every row its filter rejects, so a
 * filter pushed where it does not belong changes the result.
 */
class PushdownTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();
    private final SQLParser parser = new SQLParser();
    private final Catalog catalog = new Catalog();
    private final Map<String, Pruned> scans = new HashMap<>();

    private static long count(final SQLEngine engine, final String sql) {
        return (Long) ok(engine.execute(sql)).rows().getFirst().get("n");
    }

    private static List<LogicalPlan.Scan> scans(final LogicalPlan plan) {
        final var out = new ArrayList<LogicalPlan.Scan>();
        walk(plan, out);
        return out;
    }

    private static void walk(final LogicalPlan plan, final List<LogicalPlan.Scan> out) {
        if (plan instanceof LogicalPlan.Scan scan) {
            out.add(scan);
        }
        plan.children().forEach(child -> walk(child, out));
    }

    @BeforeEach
    void setup() {
        source("l", List.of(row("id", 1L, "v", 10L), row("id", 2L, "v", 20L), row("id", 3L, "v", 30L)));
        source("r", List.of(row("id", 1L, "w", 1L), row("id", 2L, "w", 5L)));
    }

    // Register rows as a lazy source of the catalog, and the same rows as the table name_whole.
    private void source(final String name, final List<Map<String, Object>> rows) {
        final var table = ok(Table.rows(name, rows));
        final var scan = new Pruned(table);
        scans.put(name, scan);
        catalog.register(name, Table.empty(name, table.schema()));
        catalog.register(name, new Catalog.Source(name, table.schema(), () -> Result.ok(scan)));
        catalog.register(name + "_whole", table);
    }

    /**
     * A builder over the catalog, whose conversion folds a pushed filter's constants.
     */
    private PhysicalPlanBuilder builder() {
        return new PhysicalPlanBuilder(catalog, EngineOptions.defaults());
    }

    /**
     * A comparand that reads no column prunes by its value folded as the plan folds it: arithmetic and a function call
     * of literals as a CAST does, a decimal at its scale, and the answer is the same.
     */
    @Test
    void testAConstantComparandPrunesByItsFoldedValue() {
        assertEquals(RowFilter.compare("v", FilterOp.LT, 20L), pushed("SELECT id FROM l WHERE v < 10 * 2").getFirst()
                .filter());
        assertEquals(RowFilter.compare("v", FilterOp.GT, 15L), pushed("SELECT id FROM l WHERE v > ABS(-15)")
                .getFirst().filter());
        // A decimal keeps its scale.
        assertEquals(RowFilter.compare("v", FilterOp.GT, new Decimal(BigInteger.valueOf(150), 2)),
                pushed("SELECT id FROM l WHERE v > 1.50 + 0").getFirst().filter());
        assertEquals(List.of(row("id", 1L)), exact("SELECT id FROM l WHERE v < 10 * 2"));
    }

    private Statement.Select select(final String sql) {
        return (Statement.Select) ok(parser.parse(sql));
    }

    private List<Map<String, Object>> rows(final String sql) {
        return ok(new Materializer(catalog, EngineOptions.defaults()).run(List.of(), select(sql), null, null))
                .rows();
    }

    // The rows of sql over the pruning scans, which must be those over the whole tables.
    private List<Map<String, Object>> exact(final String sql) {
        final var pruned = rows(sql);
        final var whole = (sql + " ").replace(" l ", " l_whole l ").replace(" r ", " r_whole r ")
                .replace(" l)", " l_whole l)");
        assertEquals(rows(whole), pruned, sql);
        return pruned;
    }

    private List<LogicalPlan.Scan> pushed(final String sql) {
        final var plan = Pushdown.projection(Pushdown.filter(ok(new LogicalPlanBuilder(catalog).plan(select(sql))),
                builder()));
        return scans(plan);
    }

    @Test
    void testAWHEREConjunctIsPushedToTheScanItReads() {
        final var scan = pushed("SELECT id FROM l WHERE v > 15 AND id <> 3").getFirst();
        assertEquals(RowFilter.and(List.of(RowFilter.compare("v", FilterOp.GT, 15L),
                RowFilter.compare("id", FilterOp.NE, 3L))), scan.filter());
        assertEquals(List.of("id", "v"), scan.projection());
        assertEquals(List.of(Map.of("id", 2L)), exact("SELECT id FROM l WHERE v > 15 AND id <> 3"));
        assertEquals(scan.filter(), scans.get("l").filters.getLast());
    }

    /**
     * A WHERE over a derived table follows each column to the table it binds to: a column the subquery selected from a
     * VALUES list is not pushed to a joined scan holding a column of that name, while one selected from the scan is.
     */
    @Test
    void testAPushedConjunctFollowsTheColumnsBinding() {
        final var values = "SELECT * FROM (SELECT x.v, l.id FROM (VALUES (25)) x(v), l) s WHERE v > 15";
        assertNull(pushed(values).getFirst().filter());
        assertEquals(3, exact(values).size());
        final var renamed = "SELECT * FROM (SELECT x.v, l.id, l.v AS w FROM (VALUES (25)) x(v), l) s WHERE v > 15";
        assertNull(pushed(renamed).getFirst().filter());
        assertEquals(3, exact(renamed).size());
        // The scan's own column is still pushed to it.
        final var bound = "SELECT * FROM (SELECT x.v AS t, l.v, l.id FROM (VALUES (25)) x(v), l) s WHERE v > 15";
        assertEquals(RowFilter.compare("v", FilterOp.GT, 15L), pushed(bound).getFirst().filter());
        assertEquals(2, exact(bound).size());
    }

    /**
     * The same through an aggregate's group keys and a window's partition keys: a key selected from a VALUES list is
     * not pushed to a joined scan holding a column of that name, and a key of the scan's own is still pushed through.
     */
    @Test
    void testAConjunctThroughAnAggregateOrWindowFollowsTheKeysBinding() {
        final var grouped = "SELECT * FROM (SELECT x.v, COUNT(*) AS c FROM (VALUES (25)) x(v), l GROUP BY x.v) s "
                + "WHERE v > 15";
        assertNull(pushed(grouped).getFirst().filter());
        assertEquals(3L, exact(grouped).getFirst().get("c"));
        final var windowed = "SELECT * FROM (SELECT x.v, l.id, COUNT(*) OVER (PARTITION BY x.v) AS c "
                + "FROM (VALUES (25)) x(v), l) s WHERE v > 15";
        assertNull(pushed(windowed).getFirst().filter());
        assertEquals(3, exact(windowed).size());
        // A key of the scan's own reaches it.
        final var own = "SELECT * FROM (SELECT l.v, COUNT(*) AS c FROM l GROUP BY l.v) s WHERE v > 15";
        assertEquals(RowFilter.compare("v", FilterOp.GT, 15L), pushed(own).getFirst().filter());
        assertEquals(2, exact(own).size());
        final var partitioned = "SELECT * FROM (SELECT l.v, l.id, COUNT(*) OVER (PARTITION BY l.v) AS c FROM l) s "
                + "WHERE v > 15";
        assertEquals(RowFilter.compare("v", FilterOp.GT, 15L), pushed(partitioned).getFirst().filter());
        assertEquals(2, exact(partitioned).size());
    }

    @Test
    void testALiteralOnTheLeftIsTurnedRound() {
        assertEquals(RowFilter.compare("v", FilterOp.LT, 15L), pushed("SELECT id FROM l WHERE 15 > v").getFirst()
                .filter());
    }

    @Test
    void testINAndISNULLConvertAndTheRestIsLeftToThePlan() {
        assertEquals(RowFilter.or(List.of(RowFilter.compare("id", FilterOp.EQ, 1L),
                RowFilter.compare("id", FilterOp.EQ, 3L))), pushed("SELECT * FROM l WHERE id IN (1, 3)").getFirst()
                        .filter());
        assertEquals(RowFilter.and(List.of(RowFilter.compare("id", FilterOp.NE, 1L),
                RowFilter.compare("id", FilterOp.NE, 3L))), pushed("SELECT * FROM l WHERE id NOT IN (1, 3)")
                        .getFirst().filter());
        assertEquals(RowFilter.nulls("v", false), pushed("SELECT * FROM l WHERE v IS NOT NULL").getFirst().filter());
        // An OR is pushed only when both sides convert; an AND keeps the side that does.
        assertNull(pushed("SELECT * FROM l WHERE v > 1 OR v + 1 > 2").getFirst().filter());
        assertEquals(RowFilter.compare("v", FilterOp.GT, 1L),
                pushed("SELECT * FROM l WHERE v > 1 AND v + 1 > 2").getFirst().filter());
        assertNull(pushed("SELECT * FROM l WHERE v = NULL").getFirst().filter());
        assertNull(pushed("SELECT * FROM l WHERE UPPER(CAST(v AS VARCHAR)) = '10'").getFirst().filter());
        assertEquals(List.of(Map.of("id", 1L, "v", 10L), Map.of("id", 3L, "v", 30L)),
                exact("SELECT * FROM l WHERE id IN (1, 3)"));
    }

    @Test
    void testAJoinPushesEachSidesConjunctsAndKeepsTheRest() {
        final var scans = pushed("SELECT l.id FROM l JOIN r ON l.id = r.id WHERE l.v > 10 AND r.w < 5 AND l.v > r.w");
        assertEquals(RowFilter.compare("v", FilterOp.GT, 10L), scans.getFirst().filter());
        assertEquals(RowFilter.compare("w", FilterOp.LT, 5L), scans.get(1).filter());
        // A bare name both sides hold stays above the join.
        assertNull(pushed("SELECT l.id FROM l JOIN r ON l.id = r.id WHERE id > 1").getFirst().filter());
        assertEquals(List.of(), exact("SELECT l.id FROM l JOIN r ON l.id = r.id WHERE l.v > 10 AND r.w < 5"));
    }

    @Test
    void testNothingThatCanBeTRUEForNULLIsPushedToTheNULLPaddedSide() {
        // Pruning r by w IS NULL would turn r's matches into NULL-padded rows that IS NULL then keeps.
        final var padded = pushed("SELECT l.id FROM l LEFT JOIN r ON l.id = r.id WHERE r.w IS NULL");
        assertNull(padded.get(1).filter());
        assertEquals(List.of(Map.of("id", 3L)), exact("SELECT l.id FROM l LEFT JOIN r ON l.id = r.id WHERE r.w "
                + "IS NULL"));
        // A predicate that rejects NULL is pushed to either side; an IS NULL on the preserved side is too.
        final var rejecting = pushed("SELECT l.id FROM l LEFT JOIN r ON l.id = r.id WHERE r.w > 1 AND l.v IS NULL");
        assertEquals(RowFilter.nulls("v", true), rejecting.getFirst().filter());
        assertEquals(RowFilter.compare("w", FilterOp.GT, 1L), rejecting.get(1).filter());
        assertEquals(List.of(Map.of("id", 2L)), exact("SELECT l.id FROM l LEFT JOIN r ON l.id = r.id WHERE r.w > 1"));
        final var full = pushed("SELECT * FROM l FULL JOIN r ON l.id = r.id WHERE l.v IS NULL OR r.w IS NULL");
        assertNull(full.getFirst().filter());
        assertNull(full.get(1).filter());
        assertEquals(1, exact("SELECT * FROM l FULL JOIN r ON l.id = r.id WHERE l.v IS NULL OR r.w IS NULL").size());
    }

    @Test
    void testAFilterStaysOutOfOtherBranchesLimitsAndDerivedTables() {
        final var branches = pushed("SELECT id FROM l WHERE v > 15 UNION ALL SELECT id FROM l");
        assertEquals(RowFilter.compare("v", FilterOp.GT, 15L), branches.getFirst().filter());
        assertNull(branches.get(1).filter());
        assertEquals(5, exact("SELECT id FROM l WHERE v > 15 UNION ALL SELECT id FROM l").size());
        assertNull(pushed("SELECT * FROM (SELECT v FROM l LIMIT 1) s WHERE v > 15").getFirst().filter());
        assertNull(pushed("SELECT * FROM l x(v, id) WHERE v > 1").getFirst().filter());
        assertEquals(List.of(), exact("SELECT * FROM (SELECT v FROM l ORDER BY v LIMIT 1) s WHERE v > 15"));
    }

    @Test
    void testAFilterReachesIntoADerivedTableAndKeepsItsRows() {
        // Through a derived table the filter prunes the scan beneath, and every result is the one the whole tables
        // give.
        assertEquals(RowFilter.compare("v", FilterOp.GT, 15L),
                pushed("SELECT * FROM (SELECT id, v FROM l) s WHERE s.v > 15").getFirst().filter());
        assertEquals(List.of(Map.of("id", 2L), Map.of("id", 3L)),
                exact("SELECT id FROM (SELECT id, v FROM l) s WHERE s.v > 15 ORDER BY id"));
        // Below the NULL-padded side of an outer join in the derived table, IS NULL is not pushed.
        assertNull(pushed("SELECT * FROM (SELECT l.id, r.w FROM l LEFT JOIN r ON l.id = r.id) s WHERE w IS NULL")
                .get(1).filter());
        assertEquals(1, exact("SELECT * FROM (SELECT l.id, r.w FROM l LEFT JOIN r ON l.id = r.id) s "
                + "WHERE w IS NULL").size());
        // A computed or renamed column, an aggregate and a LIMIT stop it.
        assertEquals(2, exact("SELECT * FROM (SELECT id, v + 1 AS v FROM l) s WHERE v > 15").size());
        assertEquals(1, exact("SELECT * FROM (SELECT id, SUM(v) AS v FROM l GROUP BY id) s WHERE v > 25").size());
        assertEquals(List.of(), exact("SELECT * FROM (SELECT v FROM l ORDER BY v LIMIT 1) s WHERE v > 15"));
        assertNull(pushed("SELECT * FROM (SELECT id, v + 1 AS v FROM l) s WHERE v > 15").getFirst().filter());
        // The columns a query reads of a derived table narrow the scan beneath it.
        assertEquals(List.of("v"), pushed("SELECT v FROM (SELECT * FROM l) s").getFirst().projection());
    }

    @Test
    void testAFilterDoesNotReachThroughASetOperationLimitOrRenamingProjection() {
        // No SQL puts a WHERE right above these, so the plans are built by hand.
        final var schema = catalog.table("l").orElseThrow().schema();
        final var v = new LogicalExpression.Column("v", "l", DataType.INT64, true);
        final var predicate = new LogicalExpression.Binary(v, BinaryOperator.GREATER,
                new LogicalExpression.Literal(15L, DataType.INT64));
        final var scan = new LogicalPlan.Scan("l", "l", schema);
        assertEquals(RowFilter.compare("v", FilterOp.GT, 15L),
                scans(Pushdown.filter(new LogicalPlan.Filter(scan, predicate), builder())).getFirst().filter());
        // The other branch's alias is m, so l.v names the first scan alone.
        for (final var input : List.of(new LogicalPlan.Union(List.of(scan, new LogicalPlan.Scan("l", "m", schema))),
                new LogicalPlan.Operation(scan, new LogicalPlan.Scan("l", "m", schema),
                        LogicalPlan.Operation.Type.EXCEPT, false),
                new LogicalPlan.Limit(scan, 1L, null),
                new LogicalPlan.Projection(scan, List.of(new LogicalExpression.Column("id", null, DataType.INT64,
                        true)), List.of("v")))) {
            for (final var each : scans(Pushdown.filter(new LogicalPlan.Filter(input, predicate), builder()))) {
                assertNull(each.filter(), input::toString);
            }
        }
    }

    @Test
    void testAFilterReachesThroughAGroupKeyButNotAnAggregate() {
        assertEquals(RowFilter.compare("id", FilterOp.GT, 1L),
                pushed("SELECT id, SUM(v) AS s FROM l GROUP BY id HAVING id > 1").getFirst().filter());
        assertNull(pushed("SELECT id, SUM(v) AS s FROM l GROUP BY id HAVING SUM(v) > 1").getFirst().filter());
        assertEquals(2, exact("SELECT id, SUM(v) AS s FROM l GROUP BY id HAVING id > 1").size());
    }

    @Test
    void testTheProjectionNarrowsTheScanToTheColumnsRead() {
        assertEquals(List.of("v"), pushed("SELECT v FROM l").getFirst().projection());
        // A COUNT(*) reads one column, so the reader still reports the rows.
        assertEquals(List.of("id"), pushed("SELECT COUNT(*) AS n FROM l").getFirst().projection());
        assertNull(pushed("SELECT * FROM l").getFirst().projection());
        // A column read only by FILTER (WHERE ...) is read.
        assertEquals(List.of("id", "v"),
                pushed("SELECT COUNT(id) FILTER (WHERE v > 1) AS n FROM l").getFirst().projection());
        // An IN list is read as any expression is.
        assertEquals(List.of("id", "v"), pushed("SELECT id FROM l WHERE v IN (10, 20)").getFirst().projection());
        assertEquals(List.of(Map.of("n", 3L)), exact("SELECT COUNT(id) FILTER (WHERE v > 1) AS n FROM l"));
        assertEquals(List.of("id", "v"), scans.get("l").projections.getLast());
    }

    /**
     * A scan that keeps only the rows its filter matches, recording what each read asked for.
     */
    private static final class Pruned implements Scan {

        private final Table table;
        private final List<RowFilter> filters = Collections.synchronizedList(new ArrayList<>());
        private final List<List<String>> projections = Collections.synchronizedList(new ArrayList<>());

        Pruned(final Table table) {
            this.table = table;
        }

        @Override
        public Result<Optional<Schema>, ErrorDetails> schema() {
            return Result.ok(Optional.of(table.schema()));
        }

        @Override
        public Stream<Result<Table, ErrorDetails>> batches(final int size, final List<String> projection,
                final RowFilter filter) {
            filters.add(filter);
            projections.add(projection);
            final var kept = table.rows().stream().filter(row -> filter == null || filter.matches(row)).toList();
            final var whole = Table.rows(table.name(), kept, table.schema());
            return Stream.of(projection == null ? whole : whole.then(value -> value.select(projection)));
        }
    }

    /**
     * Pushdown is scoped to its scan: 4000 rows, every parent some row's id.
     */
    @Nested
    class Scoped {

        @TempDir
        Path directory;

        private SQLEngine engine;
        private String path;

        // The same rows in Parquet row groups of 500.
        private String parquet;

        @BeforeEach
        void setup() throws IOException {
            engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
            path = Files.writeString(directory.resolve("f.csv"), "id,a,parent\n" + IntStream.range(0, 4000)
                    .mapToObj(i -> i + "," + i + "," + (i * 7 + 3000) % 4000).collect(Collectors.joining("\n"))
                    + "\n").toAbsolutePath().toString();
            final var ids = IntStream.range(0, 4000).mapToObj(i -> (long) i).toList();
            final var parents = IntStream.range(0, 4000).mapToObj(i -> (long) ((i * 7L + 3000) % 4000)).toList();
            final var table = ok(Table.of("f", List.of(ok(IntegerColumn.of("id", DataType.INT64, ids, false)),
                    ok(IntegerColumn.of("a", DataType.INT64, ids, false)),
                    ok(IntegerColumn.of("parent", DataType.INT64, parents, false))),
                    new Schema(List.of(
                            Field.of("id", DataType.INT64, false), Field.of("a", DataType.INT64, false),
                            Field.of("parent", DataType.INT64, false)))));
            parquet = directory.resolve("f.parquet").toString();
            ok(new ParquetWriter(ParquetOptions.builder().rows(500).build()).write(new LocalStorage(),
                    Location.file(parquet), table));
        }

        @AfterEach
        void teardown() {
            engine.close();
        }

        @Test
        void testAWHEREInOneUNIONALLBranchDoesNotFilterTheOther() {
            assertEquals(5000, ok(engine.execute("SELECT id FROM '" + path + "' WHERE a < 1000 UNION ALL SELECT id "
                    + "FROM '" + path + "'")).size());
        }

        @Test
        void testAWHEREDoesNotFilterAnINSubqueryOverTheSameFile() {
            assertEquals(1000, ok(engine.execute("SELECT id FROM '" + path + "' WHERE a < 1000 AND parent IN "
                    + "(SELECT id FROM '" + path + "')")).size());
        }

        @Test
        void testEachUNIONALLBranchPrunesWithItsOwnWHERE() {
            final var pruned = Counters.current().pruned.get();
            assertEquals(1000, ok(engine.execute("SELECT id FROM '" + parquet + "' WHERE a >= 3500 UNION ALL SELECT id "
                    + "FROM '" + parquet + "' WHERE a < 500")).size());
            // Each branch reads one of its eight groups.
            assertEquals(14, Counters.current().pruned.get() - pruned);
        }

        @Test
        void testASingleScanWHEREStillPrunesRowGroups() {
            final var pruned = Counters.current().pruned.get();
            assertEquals(500, ok(engine.execute("SELECT id FROM '" + parquet + "' WHERE a >= 3500")).size());
            assertTrue(Counters.current().pruned.get() - pruned > 0);
        }
    }

    /**
     * End-to-end SQL pushdown over Parquet: {@code id} (int32) 0 to 999 and
     * {@code name} n0 to n999, in row groups of 100.
     */
    @Nested
    class EndToEndSQLPushdownOverParquet {

        @TempDir
        Path directory;

        private SQLEngine engine;
        private String path;

        @BeforeEach
        void setup() {
            engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
            final var ids = IntStream.range(0, 1000).mapToObj(i -> (long) i).toList();
            final var names = IntStream.range(0, 1000).mapToObj(i -> "n" + i).toList();
            final var table = ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT32, ids, false)),
                    ok(StringColumn.of("name", names, false))),
                    new Schema(List.of(
                            Field.of("id", DataType.INT32, false), Field.of("name", DataType.STRING, false)))));
            path = directory.resolve("d.parquet").toString();
            ok(new ParquetWriter(ParquetOptions.builder().rows(100).build()).write(new LocalStorage(),
                    Location.file(path), table));
        }

        @AfterEach
        void teardown() {
            engine.close();
        }

        private List<Object> ids(final Table table) {
            return table.column("id").value().orElseThrow().values();
        }

        @Test
        void testWHEREPrunesRowGroupsAndReturnsExactRows() {
            final var pruned = Counters.current().pruned.get();
            final var result = ok(engine.execute("SELECT * FROM '" + path + "' WHERE id >= 500"));
            assertEquals(500, result.size());
            assertEquals(500L, ids(result).getFirst());
            assertEquals(999L, ids(result).getLast());
            assertTrue(Counters.current().pruned.get() - pruned > 0, "pushdown should skip the leading row groups");
        }

        @Test
        void testMultiConjunctWHEREPrunesBothEndsThroughTheRule() {
            final var pruned = Counters.current().pruned.get();
            final var result = ok(engine.execute("SELECT * FROM '" + path + "' WHERE id >= 500 AND id < 800"));
            assertEquals(300, result.size());
            assertEquals(500L, ids(result).getFirst());
            assertEquals(799L, ids(result).getLast());
            assertTrue(Counters.current().pruned.get() - pruned > 0);
        }

        @Test
        void testANonPrunablePredicateStillReturnsCorrectRows() {
            final var result = ok(engine.execute("SELECT * FROM '" + path + "' WHERE name = 'n7'"));
            assertEquals(1, result.size());
            assertEquals(List.of(7L), ids(result));
        }
    }

    /**
     * Row-group pruning over Parquet: {@code a} and {@code b}, 1000 rows in 10 row groups of 100, each an
     * {@code id} and a nullable column twice the id, {@code a.x} NULL in row groups 0 to 2 and {@code b.y} in 7 to
     * 9. Each SQL test checks the count and how many row groups its scans pruned.
     */
    @Nested
    class PushdownOverParquet {

        @TempDir
        Path directory;

        private SQLEngine engine;
        private String a;
        private String b;

        private static Table table(final String name, final IntPredicate nulls) {
            final var ids = IntStream.range(0, 1000).mapToObj(i -> (long) i).toList();
            final var values = IntStream.range(0, 1000).mapToObj(i -> nulls.test(i) ? null : i * 2L).toList();
            return ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, ids, false)),
                    ok(IntegerColumn.of(name, DataType.INT64, values, true))),
                    new Schema(List.of(
                            Field.of("id", DataType.INT64, false), Field.of(name, DataType.INT64, true)))));
        }

        @BeforeEach
        void setup() {
            a = directory.resolve("a.parquet").toString();
            b = directory.resolve("b.parquet").toString();
            final var writer = new ParquetWriter(ParquetOptions.builder().rows(100).build());
            ok(writer.write(new LocalStorage(), Location.file(a), table("x", id -> id < 300)));
            ok(writer.write(new LocalStorage(), Location.file(b), table("y", id -> id >= 700)));
            engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
        }

        @AfterEach
        void teardown() {
            engine.close();
        }

        /**
         * The count {@code sql} returns, and how many row groups its scans pruned.
         */
        private List<Long> run(final String sql) {
            final var pruned = Counters.current().pruned.get();
            final var n = count(engine, sql);
            return List.of(n, Counters.current().pruned.get() - pruned);
        }

        @Test
        void testINPrunesTheRowGroupsHoldingNoneOfItsValues() {
            assertEquals(List.of(3L, 8L), run("SELECT COUNT(*) AS n FROM '" + a + "' WHERE id IN (5, 15, 950)"));
        }

        @Test
        void testISNULLPrunesRowGroupsWithNoNULLs() {
            assertEquals(List.of(300L, 7L), run("SELECT COUNT(*) AS n FROM '" + a + "' WHERE x IS NULL"));
        }

        @Test
        void testISNOTNULLPrunesRowGroupsOfOnlyNULLs() {
            assertEquals(List.of(700L, 3L), run("SELECT COUNT(*) AS n FROM '" + a + "' WHERE x IS NOT NULL"));
        }

        @Test
        void testISNULLIsNotPushedBelowTheNULLPaddedSideOfAnOuterJoin() {
            // Pruning b by y IS NULL would turn a's matches in row groups 0 to 6 into NULL-padded rows, which the
            // filter would then keep: 1000, not 300.
            assertEquals(List.of(300L, 0L), run("SELECT COUNT(*) AS n FROM '" + a + "' AS a LEFT JOIN '" + b
                    + "' AS b ON a.id = b.id WHERE b.y IS NULL"));
        }

        @Test
        void testISNOTNULLIsStillPushedBelowTheNULLPaddedSide() {
            assertEquals(List.of(700L, 3L), run("SELECT COUNT(*) AS n FROM '" + a + "' AS a LEFT JOIN '" + b
                    + "' AS b ON a.id = b.id WHERE b.y IS NOT NULL"));
        }

        @Test
        void testANullFilterKeepsAUnitWhoseNullCountIsUnknown() {
            final var unknown = Map.of("x", new ColumnBounds(null, null, null, null, 10, true));
            assertTrue(RowFilter.nulls("x", true).keep(unknown));
            assertTrue(RowFilter.nulls("x", false).keep(unknown));
            assertFalse(RowFilter.nulls("x", true).keep(Map.of("x", new ColumnBounds(null, null, 0L, null, 10,
                    true))));
        }

        @Test
        void testANullFilterMatchesRowsExactly() {
            final var empty = new HashMap<String, Object>();
            empty.put("x", null);
            assertTrue(RowFilter.nulls("x", true).matches(empty));
            assertFalse(RowFilter.nulls("x", true).matches(Map.of("x", 1L)));
            assertTrue(RowFilter.nulls("x", false).matches(Map.of("x", 1L)));
        }

        @Nested
        class AQualifiedPredicateOnAJoinWhoseSidesShareAName {

            @Test
            void testPrunesOnlyItsOwnScan() {
                // Both files have id, so only the qualifier says this is a's: the WHERE prunes a's nine groups. The
                // join's runtime filter (a's one key, 42) then prunes b's nine too.
                assertEquals(List.of(1L, 18L), run("SELECT COUNT(*) AS n FROM '" + a + "' AS a JOIN '" + b
                        + "' AS b ON a.id = b.id WHERE a.id = 42"));
            }

            @Test
            void testPrunesThePreservedSideOfAnOuterJoin() {
                assertEquals(List.of(2L, 9L), run("SELECT COUNT(*) AS n FROM '" + a + "' AS a LEFT JOIN '" + b
                        + "' AS b ON a.id = b.id WHERE a.id IN (1, 2)"));
            }

            @Test
            void testIsNotPushedToANULLPaddedSideWhenItAcceptsNULL() {
                assertEquals(List.of(300L, 0L), run("SELECT COUNT(*) AS n FROM '" + b + "' AS b LEFT JOIN '" + a
                        + "' AS a ON a.id = b.id WHERE a.x IS NULL"));
            }
        }

        @Nested
        class AFilterReachesIntoACTEOrADerivedTable {

            @Test
            void testAFilterOnItPrunesTheScan() {
                assertEquals(List.of(3L, 8L), run("WITH c AS (SELECT * FROM '" + a + "') "
                        + "SELECT COUNT(*) AS n FROM c WHERE id IN (5, 15, 950)"));
            }

            @Test
            void testAFilterOnADerivedTablePrunesTheScan() {
                assertEquals(List.of(3L, 8L), run("SELECT COUNT(*) AS n FROM (SELECT * FROM '" + a + "') s "
                        + "WHERE s.id IN (5, 15, 950)"));
            }

            @Test
            void testALIMITAndTheColumnsUsedReachTheScan() {
                final var before = Counters.current().columns.get();
                final var table = ok(engine.execute("WITH c AS (SELECT * FROM '" + a + "') SELECT id FROM c LIMIT 5"));
                assertEquals(5, table.size());
                // One column of one row group, where running the CTE into a table first would read both columns
                // of all ten.
                assertEquals(1, Counters.current().columns.get() - before);
            }
        }

        /**
         * A CTE or view read more than once: a projection or filter over one table is planned again at each
         * reference, so each reads its scan; any other is run once, holding only the columns its readers use.
         */
        @Nested
        class ACTEOrViewReadMoreThanOnce {

            /**
             * The ids {@code sql} returns, joined by commas, and how many column chunks its scans read: 1 for each
             * read of {@code a.id} below 3, the other row groups pruned.
             */
            private List<Object> reads(final SQLEngine engine, final String sql) {
                final var before = Counters.current().columns.get();
                final var table = ok(engine.execute(sql));
                return List.of(table.columns().getFirst().values().stream().map(String::valueOf)
                        .collect(Collectors.joining(",")), Counters.current().columns.get() - before);
            }

            private List<Object> reads(final String sql) {
                return reads(engine, sql);
            }

            @Test
            void testACTEReadTwice() {
                // Inlined at each reference, so each reads its scan.
                assertEquals(List.of("0,1,2", 2L), reads("WITH c AS (SELECT id FROM '" + a
                        + "' WHERE id < 3) SELECT x.id FROM c x JOIN c y ON x.id = y.id ORDER BY x.id"));
            }

            @Test
            void testACTEWithADISTINCTReadTwiceIsRunOnce() {
                assertEquals(List.of("0,1,2", 1L), reads("WITH c AS (SELECT DISTINCT id FROM '" + a
                        + "' WHERE id < 3) SELECT x.id FROM c x JOIN c y ON x.id = y.id ORDER BY x.id"));
            }

            @Test
            void testAHeldCTEReadsOnlyTheColumnsItsReadersUse() {
                // ORDER BY: held, not inlined. Its readers use id alone: the scan under it reads the ten id chunks,
                // not x's too.
                assertEquals(List.of("1000", 10L), reads("WITH c AS (SELECT id, x FROM '" + a
                        + "' ORDER BY id) SELECT COUNT(*) AS n FROM c p JOIN c q ON p.id = q.id"));
            }

            @Test
            void testAnInlinedCTEOverAHeldOneReadsItOnce() {
                assertEquals(List.of("0,1,2", 1L), reads("WITH c AS (SELECT DISTINCT id FROM '" + a
                        + "' WHERE id < 3), d AS (SELECT id FROM c WHERE id >= 0) "
                        + "SELECT x.id FROM d x JOIN d y ON x.id = y.id ORDER BY x.id"));
            }

            @Test
            void testACTEReadTwiceFromInsideAnotherCTE() {
                assertEquals(List.of("0,1,2", 2L), reads("WITH c AS (SELECT id FROM '" + a
                        + "' WHERE id < 3), d AS (SELECT x.id FROM c x JOIN c y ON x.id = y.id) "
                        + "SELECT id FROM d ORDER BY id"));
            }

            @Test
            void testAViewReadTwice() {
                final var writable = ok(SQLEngine.open(EngineOptions.builder().external(true).readOnly(false)
                        .build()));
                try {
                    ok(writable.execute("CREATE VIEW v AS SELECT id FROM '" + a + "' WHERE id < 3"));
                    assertEquals(List.of("0,1,2", 2L), reads(writable,
                            "SELECT x.id FROM v x JOIN v y ON x.id = y.id ORDER BY x.id"));
                } finally {
                    writable.close();
                }
            }
        }
    }

    /**
     * Filter pushdown keeps results exact: {@code a} 0 to 999, {@code b} 0 everywhere.
     */
    @Nested
    class Exact {

        @TempDir
        Path directory;

        private SQLEngine engine;
        private String path;

        @BeforeEach
        void setup() throws IOException {
            engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
            path = Files.writeString(directory.resolve("t.csv"), "a,b\n" + IntStream.range(0, 1000)
                    .mapToObj(i -> i + ",0").collect(Collectors.joining("\n")) + "\n").toAbsolutePath().toString();
        }

        @AfterEach
        void teardown() {
            engine.close();
        }

        @Test
        void testAFilterOverALIMITSeesOnlyTheLimitedRows() {
            assertEquals(0L, count(engine, "SELECT COUNT(*) AS n FROM (SELECT a FROM '" + path + "' LIMIT 100) s "
                    + "WHERE a >= 900"));
        }

        @Test
        void testAFilterOnSwappedColumnAliasesDoesNotPruneTheRawColumn() {
            // x.a is the file's b (all 0), so every row matches.
            assertEquals(1000L, count(engine, "SELECT COUNT(*) AS n FROM '" + path + "' x(b, a) WHERE a < 1"));
        }

        @Test
        void testASelectOverDISTINCTKeepsTheDistinctColumns() {
            assertEquals(1000L, count(engine, "SELECT COUNT(*) AS n FROM (SELECT DISTINCT a, b FROM '" + path
                    + "') s"));
        }
    }

    /**
     * -0.0 and NaN statistics: pruning ties -0.0 with 0.0, and a NaN bound never prunes.
     */
    @Nested
    class NegativeZeroAndNaNStatistics {

        @TempDir
        Path directory;

        private SQLEngine engine;

        @BeforeEach
        void setup() {
            engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
        }

        @AfterEach
        void teardown() {
            engine.close();
        }

        /**
         * A DuckDB-written file: two rows, both -0.0, its bounds -0.0.
         */
        private String zeros() throws URISyntaxException {
            final var resource = Objects.requireNonNull(PushdownTests.class.getResource("negative_zero.parquet"));
            return "'" + Path.of(resource.toURI()) + "'";
        }

        private List<Long> counts(final String from, final List<String> wheres) {
            return wheres.stream().map(where -> count(engine, "SELECT COUNT(*) AS n FROM " + from + " WHERE "
                    + where)).toList();
        }

        @Test
        void testADuckDBFileHoldingOnly00KeepsItsRows() throws URISyntaxException {
            assertEquals(List.of(2L, 2L, 2L), counts(zeros(), List.of("f >= 0", "f = 0", "f <= 0")));
        }

        @Test
        void testAFloatingZeroLiteralKeepsANegativeZeroBound() throws URISyntaxException {
            final var wheres = List.of("f >= 0e0", "f = 0e0", "f <= 0e0", "f >= 0.0", "f = 0.0");
            assertEquals(List.of(2L, 2L, 2L, 2L, 2L), counts(zeros(), wheres));
            final var table = ok(Table.of("z", List.of(ok(FloatColumn.of("f", DataType.FLOAT64, List.of(-0.0, -0.0)))),
                    new Schema(List.of(Field.of("f", DataType.FLOAT64)))));
            final var parquet = directory.resolve("zeros.parquet").toString();
            ok(new ParquetWriter(ParquetOptions.defaults()).write(new LocalStorage(), Location.file(parquet), table));
            assertEquals(List.of(2L, 2L, 2L, 2L, 2L), counts("'" + parquet + "'", wheres));
            final var delta = directory.resolve("zeros_delta").toString();
            ok(new DeltaWriter(DeltaOptions.defaults()).write(new LocalStorage(), Location.file(delta), table));
            assertEquals(List.of(2L, 2L, 2L, 2L, 2L), counts("'" + delta + "'", wheres));
            final var bound = Map.of("f", new ColumnBounds(-0.0, -0.0, 0L, 0L, 2, true));
            for (final var operation : List.of(FilterOp.GE, FilterOp.EQ, FilterOp.LE)) {
                assertTrue(RowFilter.compare("f", operation, 0.0).keep(bound), operation.toString());
                assertTrue(RowFilter.compare("f", operation, 0L).keep(bound), operation.toString());
            }
            final var positive = Map.of("f", new ColumnBounds(0.0, 0.0, 0L, 0L, 2, true));
            assertTrue(RowFilter.compare("f", FilterOp.LE, -0.0).keep(positive));
            assertFalse(RowFilter.compare("f", FilterOp.LT, -0.0).keep(positive));
            assertFalse(RowFilter.compare("f", FilterOp.GT, 0.0).keep(bound));
        }

        @Test
        void testReadCsvFilterKeepsA00RowForF0() throws IOException {
            final var path = Files.writeString(directory.resolve("zeros.csv"), "f\n-0.0\n1.5\n");
            final var table = ok(ok(DataFrame.read(new LocalStorage(), Location.file(path.toString()),
                    CSVOptions.defaults(), ScanOptions.builder().filter(RowFilter.compare("f", FilterOp.EQ, 0L))
                            .build()))
                    .execute());
            assertEquals(List.of(-0.0), table.column("f").value().orElseThrow().values());
        }

        @Test
        void testANaNBoundNeverPrunes() {
            for (final var bounds : List.of(new ColumnBounds(1.0, Double.NaN, null, null, 3, true),
                    new ColumnBounds(Double.NaN, 2.0, null, null, 3, true))) {
                for (final var operation : FilterOp.values()) {
                    assertTrue(RowFilter.compare("f", operation, 0.5).keep(Map.of("f", bounds)),
                            operation + " over " + bounds.min() + ".." + bounds.max());
                }
            }
        }
    }

    /**
     * NaN is above every number in statistics pruning.
     */
    @Nested
    class NaNIsAboveEveryNumberInStatisticsPruning {

        @Test
        void testKeepAFloatUnitWithNaNOrAnUnknownNaNCountStays() {
            final var cases = new ArrayList<Long>();
            cases.add(null);
            cases.add(1L);
            cases.add(0L);
            for (final var operation : List.of(FilterOp.GT, FilterOp.GE)) {
                for (final var nans : cases) {
                    final var range = new ColumnBounds(1.0, 1.0, null, nans, 2, true);
                    assertEquals(nans == null || nans != 0, RowFilter.compare("x", operation, 5L).keep(Map.of("x",
                            range)), operation + ", nanCount " + nans);
                }
            }
            assertTrue(RowFilter.compare("x", FilterOp.EQ, Double.NaN).keep(Map.of("x", new ColumnBounds(1.0, 1.0,
                    null, null, 2, true))));
        }
    }

    /**
     * Each walker reaches a column nested in an expression: the projection pushed into the scan reads it, one test
     * over each nesting.
     */
    @Nested
    class EachWalkerReachesAColumnNestedIn {

        private static LogicalExpression one() {
            return new LogicalExpression.Literal(1L, DataType.INT64);
        }

        /**
         * {@code x} nested in each logical expression that has children, at each position a child can take.
         */
        private static Map<String, Function<LogicalExpression, LogicalExpression>> nestings() {
            final var out = new LinkedHashMap<String, Function<LogicalExpression, LogicalExpression>>();
            out.put("IN value", x -> new LogicalExpression.In(x, List.of(one()), false));
            out.put("IN list", x -> new LogicalExpression.In(one(), List.of(x), false));
            out.put("binary left", x -> new LogicalExpression.Binary(x, BinaryOperator.PLUS, one()));
            out.put("binary right", x -> new LogicalExpression.Binary(one(), BinaryOperator.PLUS, x));
            out.put("aggregate", x -> new LogicalExpression.Aggregate(new LogicalExpression.Aggregate.Function("SUM",
                    DataType.INT64), x, false, null));
            out.put("function", x -> new LogicalExpression.Call("ABS", List.of(x), DataType.INT64));
            out.put("CASE condition", x -> new LogicalExpression.Case(List.of(new LogicalExpression.Case.When(
                    new LogicalExpression.Binary(x, BinaryOperator.GREATER, one()), one())), null));
            out.put("CASE result", x -> new LogicalExpression.Case(List.of(new LogicalExpression.Case.When(
                    new LogicalExpression.Literal(true, DataType.BOOLEAN), x)), null));
            out.put("CASE else", x -> new LogicalExpression.Case(List.of(new LogicalExpression.Case.When(
                    new LogicalExpression.Literal(false, DataType.BOOLEAN), one())), x));
            out.put("CAST", x -> new LogicalExpression.Cast(x, DataType.FLOAT64, null, null, false));
            return out;
        }

        @Test
        void testTheProjectionPushedIntoTheScanReadsIt() {
            final var schema = catalog.table("l").orElseThrow().schema();
            for (final var nesting : nestings().entrySet()) {
                final var plan = new LogicalPlan.Projection(new LogicalPlan.Scan("l", null, schema),
                        List.of(nesting.getValue().apply(new LogicalExpression.Column("v", null, DataType.INT64,
                                true))),
                        List.of("x"));
                assertEquals(List.of("v"), scans(Pushdown.projection(plan)).getFirst().projection(),
                        nesting.getKey());
            }
        }
    }

    /**
     * A filter is pushed to the scan its qualifier names: a filter
     * over a cross join of two scans of one table, aliased {@code a} and {@code b}.
     */
    @Nested
    class AFilterIsPushedToTheScanItsQualifierNames {

        private void pushes(final String predicate) {
            final var schema = catalog.table("l").orElseThrow().schema();
            final var plan = new LogicalPlan.Filter(new LogicalPlan.Join(new LogicalPlan.Scan("l", "a", schema),
                    new LogicalPlan.Scan("l", "b", schema), LogicalPlan.Join.Type.CROSS, null, null, null),
                    ok(new Converter().convert(ok(parser.expression(predicate)))));
            final var scans = scans(Pushdown.filter(plan, builder()));
            assertNotNull(scans.getFirst().filter(), predicate);
            assertNull(scans.get(1).filter(), predicate);
        }

        @Test
        void testComparison() {
            pushes("a.v > 1");
        }

        @Test
        void testIN() {
            pushes("a.v IN (1, 2)");
        }

        @Test
        void testAND() {
            pushes("a.v > 1 AND a.id < 3");
        }

        @Test
        void testOROfIN() {
            pushes("a.v IN (1) OR a.v > 5");
        }
    }

    /**
     * Projection pushdown by field identity.
     */
    @Nested
    class ProjectionPushdownByFieldIdentity {

        private QueryPlanner local;

        private static void walk(final PhysicalPlan node, final Map<String, List<String>> found) {
            switch (node) {
                case PhysicalTableScan scan -> found.put(scan.name(), scan.projection());
                case PhysicalProjection projection -> walk(projection.input(), found);
                case PhysicalFilter filter -> walk(filter.input(), found);
                case PhysicalHashJoin join -> {
                    walk(join.left(), found);
                    walk(join.right(), found);
                }
                default -> throw new IllegalStateException("not walked: " + node);
            }
        }

        @BeforeEach
        void setup() {
            final var scope = new Catalog();
            scope.register("orders", ok(Table.rows("orders", List.of(row("id", 1L, "user_id", 7L, "amount", 2.5)))));
            scope.register("users", ok(Table.rows("users", List.of(row("id", 7L, "name", "Ann")))));
            local = new QueryPlanner(scope, EngineOptions.defaults());
        }

        /**
         * The columns each scan of {@code sql}'s plan reads, by table name; null when it reads every column.
         */
        private Map<String, List<String>> reads(final String sql) {
            final var found = new HashMap<String, List<String>>();
            walk(ok(local.plan(ok(parser.parse(sql)))), found);
            return found;
        }

        @Test
        void testAJoinReadsEachSidesOwnColumnsOnly() {
            assertEquals(Map.of("orders", List.of("user_id"), "users", List.of("id")),
                    reads("SELECT o.user_id FROM orders o JOIN users u ON o.user_id = u.id"));
        }

        @Test
        void testAnINListIsAnalyzedLikeAnyOtherExpression() {
            assertEquals(Map.of("orders", List.of("id", "user_id")),
                    reads("SELECT user_id FROM orders WHERE id IN (1, 2)"));
        }

        @Test
        void testAFrameReadsARenamedDuplicateColumnByPosition() {
            // A registered frame over a cross join of two tables sharing `id` and `v`: the frame names the second
            // pair `id_1` and `v_1`.
            final var scope = new Catalog();
            scope.register("f", new Catalog.Frame(roots -> {
                roots.register("a", ok(Table.rows("a", List.of(row("id", 1L, "v", 10L), row("id", 2L, "v", 20L)))));
                roots.register("b", ok(Table.rows("b", List.of(row("id", 7L, "v", 70L)))));
                final Function<String, LogicalPlan> scan = name -> new LogicalPlan.Scan(name, name,
                        roots.table(name).orElseThrow().schema());
                return Result.ok(new LogicalPlan.Join(scan.apply("a"), scan.apply("b"), LogicalPlan.Join.Type.CROSS,
                        null, null, null));
            }, null, null));
            final Function<String, List<List<Object>>> rows = sql -> ok(new Materializer(scope,
                    EngineOptions.defaults()).run(List.of(), (Statement.Select) ok(parser.parse(sql)), null, null))
                    .rows().stream().map(row -> List.copyOf(row.values())).toList();
            assertEquals(List.of(List.of(70L), List.of(70L)), rows.apply("SELECT f.v_1 FROM f"));
            assertEquals(List.of(List.of(7L, 10L), List.of(7L, 20L)),
                    rows.apply("SELECT f.id_1, f.v FROM f ORDER BY f.v"));
        }
    }
}
