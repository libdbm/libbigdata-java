package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.physical.PhysicalFilter;
import com.libdbm.bigdata.sql.internal.physical.PhysicalHashJoin;
import com.libdbm.bigdata.sql.internal.physical.PhysicalProjection;
import com.libdbm.bigdata.sql.internal.planner.QueryPlanner;
import com.libdbm.bigdata.sql.parser.SQLParser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A comma-separated FROM: each WHERE equality that relates an entry to the entries before it becomes that join's hash
 * key and the rest stay a filter, and an entry that is itself a join folds too.
 */
class CommaJoinTests {

    private SQLEngine engine;

    private static Table table(final String name, final String column, final List<Long> values) {
        return ok(Table.of(name, List.of(ok(IntegerColumn.of(column, DataType.INT64, values, false))),
                new Schema(List.of(Field.of(column, DataType.INT64, false)))));
    }

    private static List<Object> sorted(final List<Object> values) {
        final var out = new ArrayList<>(values);
        out.sort((x, y) -> Long.compare((Long) x, (Long) y));
        return out;
    }

    // The first join under the projections and filters at the plan's top.
    private static PhysicalHashJoin join(final PhysicalPlan plan) {
        return switch (plan) {
            case PhysicalHashJoin join -> join;
            case PhysicalProjection projection -> join(projection.input());
            case PhysicalFilter filter -> join(filter.input());
            default -> throw new IllegalStateException("no join: " + plan);
        };
    }

    private static Map<String, Object> row(final Object... pairs) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        register("a", "id", List.of(1L, 2L, 3L, 4L));
        register("b", "bid", List.of(2L, 3L, 5L));
        register("c", "cid", List.of(3L, 9L));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private void register(final String name, final String column, final List<Long> values) {
        ok(engine.register(name, table(name, column, values)));
    }

    private List<Object> column(final String sql, final String name) {
        return ok(engine.execute(sql)).column(name).value().orElseThrow().values();
    }

    @Test
    void testCommaJoinMatchesTheExplicitJOINResult() {
        final var comma = column("SELECT a.id FROM a, b WHERE a.id = b.bid", "id");
        final var join = column("SELECT a.id FROM a JOIN b ON a.id = b.bid", "id");
        assertEquals(sorted(join), sorted(comma));
        assertEquals(Set.of(2L, 3L), Set.copyOf(comma));
    }

    @Test
    void testResidualConjunctsStillFilter() {
        assertEquals(List.of(3L), column("SELECT a.id FROM a, b WHERE a.id = b.bid AND a.id > 2", "id"));
    }

    @Test
    void testAThreeTableCommaChainJoinsEachStep() {
        assertEquals(List.of(3L), column("SELECT a.id FROM a, b, c WHERE a.id = b.bid AND b.bid = c.cid", "id"));
    }

    @Test
    void testUnqualifiedUnambiguousColumnsExtractToo() {
        assertEquals(Set.of(2L, 3L), Set.copyOf(column("SELECT id FROM a, b WHERE id = bid", "id")));
    }

    @Test
    void testALargeCommaJoinCompletesAtHashJoinSpeed() {
        final var n = 20_000;
        register("big1", "x", LongStream.range(0, n).boxed().toList());
        register("big2", "y", LongStream.range(0, n).boxed().toList());
        // As a cartesian product this is 400M pairs; as a hash join it is instant.
        final var start = System.nanoTime();
        final var values = column("SELECT x FROM big1, big2 WHERE x = y AND x < 3", "x");
        final var elapsed = (System.nanoTime() - start) / 1_000_000;
        assertEquals(List.of(0L, 1L, 2L), sorted(values));
        assertTrue(elapsed < 5000, "hash join, not a 400M-row cartesian product");
    }

    @Test
    void testNoExtractableEqualityKeepsCrossJoinSemantics() {
        // A plain cross join and filter: the pairs where id < bid.
        assertEquals(7, ok(engine.execute("SELECT a.id FROM a, b WHERE a.id < b.bid")).size());
    }

    @Test
    void testACommaEntryThatIsAJoinOfTablesSharingANameFolds() {
        // The repeated name id is numbered.
        ok(engine.register("t", ok(Table.rows("t", List.of(row("id", 1L, "a", 10L), row("id", 3L, "a", null))))));
        ok(engine.register("u", ok(Table.rows("u", List.of(row("id", 3L, "b", 300L), row("id", 4L, "b", 400L))))));
        ok(engine.register("v", ok(Table.rows("v", List.of(row("id", 3L, "c", "c3"), row("id", 4L, "c", "c4"))))));
        final var result = ok(engine.execute("SELECT * FROM t JOIN u ON t.id = u.id, v WHERE v.id = u.id"));
        assertEquals(List.of("id", "a", "id_1", "b", "id_2", "c"), result.schema().names());
        assertEquals(List.of(Arrays.asList(3L, null, 3L, 300L, 3L, "c3")),
                result.rows().stream().map(row -> new ArrayList<>(row.values())).toList());
    }

    @Test
    void testACommaJoinWhoseEqualityNamesADerivedTablesQualifierIsAHashJoin() {
        // The equality is the join's key, so no full cross product is filtered.
        final var sql = "SELECT s.id FROM (SELECT id FROM a) s, b WHERE s.id = b.bid";
        final var catalog = new Catalog();
        catalog.register("a", table("a", "id", List.of(1L, 2L, 3L, 4L)));
        catalog.register("b", table("b", "bid", List.of(2L, 3L, 5L)));
        final var plan = ok(new QueryPlanner(catalog, EngineOptions.defaults()).plan(ok(new SQLParser().parse(sql))));
        assertFalse(join(plan).keys().isEmpty());
        assertEquals(Set.of(2L, 3L), Set.copyOf(column(sql, "id")));
    }
}
