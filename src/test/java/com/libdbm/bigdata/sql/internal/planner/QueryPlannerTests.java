package com.libdbm.bigdata.sql.internal.planner;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.BinaryOperator;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.expression.PhysicalAggregateExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.internal.physical.PhysicalAggregate;
import com.libdbm.bigdata.sql.internal.physical.PhysicalAlias;
import com.libdbm.bigdata.sql.internal.physical.PhysicalArrange;
import com.libdbm.bigdata.sql.internal.physical.PhysicalFilter;
import com.libdbm.bigdata.sql.internal.physical.PhysicalHashJoin;
import com.libdbm.bigdata.sql.internal.physical.PhysicalLimit;
import com.libdbm.bigdata.sql.internal.physical.PhysicalProjection;
import com.libdbm.bigdata.sql.internal.physical.PhysicalSort;
import com.libdbm.bigdata.sql.internal.physical.PhysicalTableScan;
import com.libdbm.bigdata.sql.internal.physical.PhysicalTopN;
import com.libdbm.bigdata.sql.parser.SQLParser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The query planner, against the internals: the lowering of a logical plan, the plan shapes of a scan, a projection,
 * a WHERE, an aggregate, an ORDER BY, a LIMIT and a join, the hoisting of aggregates, the hash join's build side, the
 * top-n, and the conversion of expressions. Expected strings are in the rendering of {@code render}, with the
 * operator names of {@code operator}.
 */
class QueryPlannerTests {

    private final Schema schema = new Schema(List.of(Field.of("a", DataType.INT64).withQualifier("t"),
            Field.of("b", DataType.FLOAT64).withQualifier("t"), Field.of("name", DataType.STRING).withQualifier("t")));

    private Catalog catalog;
    private SQLParser parser;
    private QueryPlanner planner;

    private static Table nums(final String name) {
        return Table.of(name, List.of(IntegerColumn.of("id", DataType.INT64, List.of(1L, 2L, 3L), false).value(),
                IntegerColumn.of("v", DataType.INT64, List.of(10L, 20L, 30L), false).value(),
                StringColumn.of("k", List.of("a", "b", "a"), false).value()),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("v", DataType.INT64, false),
                        Field.of("k", DataType.STRING, false))))
                .value();
    }

    private static List<PhysicalPlan> children(final PhysicalPlan plan) {
        return switch (plan) {
            case PhysicalAlias alias -> List.of(alias.input());
            case PhysicalArrange arrange -> List.of(arrange.input());
            case PhysicalFilter filter -> List.of(filter.input());
            case PhysicalProjection projection -> List.of(projection.input());
            case PhysicalAggregate aggregate -> List.of(aggregate.input());
            case PhysicalSort sort -> List.of(sort.input());
            case PhysicalTopN top -> List.of(top.input());
            case PhysicalLimit limit -> List.of(limit.input());
            case PhysicalHashJoin join -> List.of(join.left(), join.right());
            default -> List.of();
        };
    }

    // Walk the plan tree looking for a node of a given type.
    private static boolean has(final PhysicalPlan plan, final Predicate<PhysicalPlan> wanted) {
        return wanted.test(plan) || children(plan).stream().anyMatch(child -> has(child, wanted));
    }

    // The outermost PhysicalAggregate: the one whose aggregates the SELECT and HAVING above it read. (A DISTINCT
    // rewrite stacks a second one below.)
    private static PhysicalAggregate aggregate(final PhysicalPlan plan) {
        if (plan instanceof PhysicalAggregate aggregate) {
            return aggregate;
        }
        for (final var child : children(plan)) {
            final var found = aggregate(child);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private static Table sized(final String name, final int rows) {
        final var keys = new ArrayList<Long>(rows);
        for (var i = 0; i < rows; i++) {
            keys.add((long) i);
        }
        return Table.of(name, List.of(IntegerColumn.of("k", DataType.INT64, keys, false).value()),
                new Schema(List.of(Field.of("k", DataType.INT64, false)))).value();
    }

    private static PhysicalHashJoin join(final PhysicalPlan plan) {
        return plan instanceof PhysicalHashJoin join ? join : join(children(plan).getFirst());
    }

    private static String operator(final BinaryOperator operator) {
        return switch (operator) {
            case PLUS -> "add";
            case MINUS -> "subtract";
            case TIMES -> "multiply";
            case DIVIDE -> "divide";
            case MODULO -> "modulo";
            case EQUAL -> "eq";
            case UNEQUAL -> "neq";
            case LESS -> "lt";
            case LESSEQUAL -> "lte";
            case GREATER -> "gt";
            case GREATEREQUAL -> "gte";
            case AND -> "and";
            case OR -> "or";
            case LIKE -> "like";
            case UNLIKE -> "notLike";
            case ISNULL -> "isNull";
            case NOTNULL -> "isNotNull";
            case DISTINCT -> "distinct";
            case NOTDISTINCT -> "notDistinct";
        };
    }

    private static String render(final LogicalExpression expression) {
        return switch (expression) {
            case LogicalExpression.Column(var name, var table, var _, var _) -> table == null ? name
                    : table + "." + name;
            case LogicalExpression.Literal(var value, var type) -> value instanceof String ? "'" + value + "':" + type
                    : value + ":" + type;
            case LogicalExpression.Binary(var left, var operator, var right) -> "(" + render(left) + " "
                    + operator(operator) + " " + render(right) + ")";
            case LogicalExpression.In(var value, var list, var negated) -> "(" + render(value) + " "
                    + (negated ? "notIn" : "in") + " [" + list.stream().map(QueryPlannerTests::render)
                            .collect(Collectors.joining(", "))
                    + "])";
            case LogicalExpression.Call(var name, var arguments, var _) -> name + "("
                    + arguments.stream().map(QueryPlannerTests::render).collect(Collectors.joining(", ")) + ")";
            case LogicalExpression.Case(var whens, var otherwise) -> "case(" + whens.stream()
                    .map(when -> render(when.condition()) + " -> " + render(when.result()))
                    .collect(Collectors.joining("; ")) + (otherwise == null ? "" : "; else " + render(otherwise))
                    + ")";
            case LogicalExpression.Cast(var operand, var type, var precision, var scale, var _, var _) -> "cast("
                    + render(operand) + " as " + type + (precision == null ? ""
                            : "(" + precision + (scale == null ? "" : "," + scale) + ")")
                    + ")";
            case LogicalExpression.Aggregate aggregate -> throw new IllegalStateException("unexpected " + aggregate);
            case LogicalExpression.Marked marked -> throw new IllegalStateException("unexpected " + marked);
        };
    }

    @BeforeEach
    void setup() {
        catalog = new Catalog();
        catalog.register("t", nums("t"));
        catalog.register("u", nums("u"));
        parser = new SQLParser();
        planner = new QueryPlanner(catalog, EngineOptions.defaults());
    }

    private PhysicalPlan plan(final String sql) {
        return ok(planner.plan(ok(parser.parse(sql))));
    }

    @Test
    void testALogicalPlanLowersThroughTheRulesAndTheBuilder() {
        // ORDER BY and LIMIT built by hand, as a DataFrame will: lowering picks the top-N.
        final var scan = new LogicalPlan.Scan("t", null, catalog.table("t").orElseThrow().schema());
        final var plan = new LogicalPlan.Limit(new LogicalPlan.Sort(scan, List.of(new LogicalPlan.Order(
                new LogicalExpression.Column("v", null, DataType.INT64, true), true, false))), 2L, null);
        assertTrue(has(ok(planner.lower(plan)), PhysicalTopN.class::isInstance));
    }

    @Test
    void testABareScanPlansToATableScan() {
        assertTrue(has(plan("SELECT * FROM t"), PhysicalTableScan.class::isInstance));
    }

    @Test
    void testAProjectionPlansAPhysicalProjection() {
        assertTrue(has(plan("SELECT id, v FROM t"), PhysicalProjection.class::isInstance));
    }

    @Test
    void testAWherePlansAFilterOrPushesItIntoTheScan() {
        final var plan = plan("SELECT * FROM t WHERE id > 1");
        assertTrue(has(plan, PhysicalFilter.class::isInstance) || has(plan, PhysicalTableScan.class::isInstance));
    }

    @Test
    void testAJoinPlansAPhysicalHashJoin() {
        assertTrue(has(plan("SELECT * FROM t JOIN u ON t.id = u.id"), PhysicalHashJoin.class::isInstance));
    }

    @Test
    void testAGROUPBYPlansAPhysicalAggregate() {
        assertTrue(has(plan("SELECT k, SUM(v) FROM t GROUP BY k"), PhysicalAggregate.class::isInstance));
    }

    @Test
    void testAGlobalAggregatePlansAPhysicalAggregate() {
        assertTrue(has(plan("SELECT SUM(v) FROM t"), PhysicalAggregate.class::isInstance));
    }

    @Test
    void testAnORDERBYPlansAPhysicalSort() {
        assertTrue(has(plan("SELECT * FROM t ORDER BY v"), PhysicalSort.class::isInstance));
    }

    @Test
    void testALIMITPlansAPhysicalLimit() {
        assertTrue(has(plan("SELECT * FROM t LIMIT 2"), PhysicalLimit.class::isInstance));
    }

    @Test
    void testANestedAggregateIsHoistedNotRejected() {
        final var plan = plan("SELECT SUM(v) + 1 FROM t");
        assertTrue(has(plan, PhysicalAggregate.class::isInstance));
        // The aggregate step computes the bare SUM; the `+ 1` runs in a projection above it.
        assertTrue(has(plan, PhysicalProjection.class::isInstance));
        assertEquals("SUM", aggregate(plan).aggregates().getFirst().function());
        assertEquals(1, aggregate(plan).aggregates().size());
    }

    @Test
    void testAnAggregateWrittenTwiceIsComputedOnce() {
        assertEquals(1, aggregate(plan("SELECT SUM(v) - SUM(v) FROM t")).aggregates().size());
    }

    @Test
    void testDistinctAggregatesOverTheSameColumnStaySeparate() {
        // COUNT(v) and COUNT(DISTINCT v) are different aggregates.
        assertEquals(2, aggregate(plan("SELECT COUNT(v) + COUNT(DISTINCT v) FROM t")).aggregates().size());
    }

    @Test
    void testAnAggregateOnlyInHAVINGIsStillComputed() {
        final var aggregates = aggregate(plan("SELECT k FROM t GROUP BY k HAVING SUM(v) > 5")).aggregates();
        assertEquals(List.of("SUM"), aggregates.stream().map(PhysicalAggregateExpression::function).toList());
    }

    @Test
    void testAnAggregateInORDERBYIsHoistedNotRejected() {
        final var plan = plan("SELECT k, SUM(v) AS s FROM t GROUP BY k ORDER BY SUM(v)");
        assertTrue(has(plan, PhysicalSort.class::isInstance));
        assertEquals(List.of("SUM"), aggregate(plan).aggregates().stream().map(PhysicalAggregateExpression::function)
                .toList());
    }

    // hash join build side

    @Test
    void testAnAggregateWrittenInBothSELECTAndORDERBYIsComputedOnce() {
        // The ORDER BY hoist binds to the SELECT list's aggregate rather than adding a second.
        assertEquals(1, aggregate(plan("SELECT k, SUM(v) AS s FROM t GROUP BY k ORDER BY SUM(v)")).aggregates().size());
    }

    @Test
    void testAnAggregateOnlyInORDERBYIsStillComputed() {
        final var aggregates = aggregate(plan("SELECT k FROM t GROUP BY k ORDER BY SUM(v)")).aggregates();
        assertEquals(List.of("SUM"), aggregates.stream().map(PhysicalAggregateExpression::function).toList());
    }

    @Test
    void testAnAggregateInORDERBYUnderDISTINCTIsRejectedAtPlanTime() {
        // The carry is unavailable under DISTINCT (an extra column changes which rows are distinct).
        failsWith(Malformed.caught(() -> planner.plan(ok(parser.parse(
                "SELECT DISTINCT k FROM t GROUP BY k ORDER BY SUM(v)")))), Kind.UNSUPPORTED);
    }

    @Test
    void testASingleDISTINCTAggregateStacksTwoAggregates() {
        // The DISTINCT rewrite: the inner groups by (k, v), the outer counts v per k.
        final var outer = aggregate(plan("SELECT k, COUNT(DISTINCT v) FROM t GROUP BY k"));
        assertInstanceOf(PhysicalAggregate.class, outer.input());
        assertEquals(List.of("k", "v"), ((PhysicalAggregate) outer.input()).schema().names());
        assertFalse(outer.aggregates().getFirst().distinct());
        // A FILTER keeps the one aggregate.
        final var filtered = aggregate(plan("SELECT k, COUNT(DISTINCT v) FILTER (WHERE v > 1) FROM t GROUP BY k"));
        assertInstanceOf(PhysicalTableScan.class, filtered.input());
    }

    private void sizes() {
        catalog.register("big", sized("big", 1_000_000));
        catalog.register("small", sized("small", 100));
    }

    // top-n

    @Test
    void testAnInnerJoinBuildsOnTheSmallerSide() {
        sizes();
        assertFalse(join(plan("SELECT * FROM big b JOIN small s ON b.k = s.k")).swapped());
        assertTrue(join(plan("SELECT * FROM small s JOIN big b ON s.k = b.k")).swapped());
    }

    /**
     * An outer join keeps building on the right, unless its right side is the larger and could come near
     * the spill threshold: then it runs as a RIGHT join of its sides swapped, building on
     * the smaller. A million-row side is some 9 MB, far under the default 256 MiB threshold and over half of 8 MiB.
     */
    @Test
    void testAnOuterJoinBuildsOnTheSmallerSideOnlyNearTheSpillThreshold() {
        sizes();
        final var sql = "SELECT * FROM small s LEFT JOIN big b ON s.k = b.k";
        final var kept = join(plan(sql));
        assertEquals(LogicalPlan.Join.Type.LEFT, kept.type());
        assertEquals(OptionalLong.of(1_000_000), kept.right().estimate());
        final var near = new QueryPlanner(catalog, EngineOptions.builder().threshold(8 << 20).build());
        final var swapped = join(ok(near.plan(ok(parser.parse(sql)))));
        assertEquals(LogicalPlan.Join.Type.RIGHT, swapped.type());
        assertEquals(OptionalLong.of(100), swapped.right().estimate());
        final var smaller = join(ok(near.plan(ok(parser.parse("SELECT * FROM big b LEFT JOIN small s ON b.k = s.k")))));
        assertEquals(LogicalPlan.Join.Type.LEFT, smaller.type());
    }

    @Test
    void testORDERBYWithASmallLIMITPlansATopNInPlaceOfTheSort() {
        final var plan = plan("SELECT * FROM t ORDER BY v LIMIT 2 OFFSET 1");
        assertTrue(has(plan, PhysicalTopN.class::isInstance));
        assertFalse(has(plan, PhysicalSort.class::isInstance));
        assertTrue(has(plan, PhysicalLimit.class::isInstance));
    }

    // expression conversion: conversion reads no scope; columns stay unbound (typed as string) and are bound when
    // the plan holding the expression is lowered, which is where an unknown or ambiguous column is reported.

    @Test
    void testATopNSitsUnderTheProjectionThatTrimsSortColumns() {
        final var plan = plan("SELECT id FROM t ORDER BY v DESC LIMIT 2");
        assertTrue(has(plan, PhysicalTopN.class::isInstance));
        assertFalse(has(plan, PhysicalSort.class::isInstance));
    }

    @Test
    void testLIMIT0ALargeLIMITOrNoORDERBYKeepTheirPlans() {
        assertFalse(has(plan("SELECT * FROM t ORDER BY v LIMIT 0"), PhysicalTopN.class::isInstance));
        assertFalse(has(plan("SELECT * FROM t ORDER BY v LIMIT 1000000"), PhysicalTopN.class::isInstance));
        assertFalse(has(plan("SELECT * FROM t LIMIT 2"), PhysicalTopN.class::isInstance));
    }

    private Result<LogicalExpression, ErrorDetails> convert(final String text) {
        return new Converter().convert(ok(parser.expression(text)));
    }

    private String converted(final String text) {
        return render(ok(convert(text)));
    }

    // Lowers a projection of text over an empty input with input's schema, the path a SELECT item takes.
    private Result<PhysicalPlan, ErrorDetails> bind(final String text, final Schema input) {
        return Malformed.caught(() -> convert(text).then(expression -> new PhysicalPlanBuilder(catalog,
                EngineOptions.defaults()).build(
                        new LogicalPlan.Projection(new LogicalPlan.Values(List.of(), input),
                                List.of(expression), List.of("x")))));
    }

    @Test
    void testColumnsConvertUnresolvedWithTheirQualifier() {
        assertEquals("a", converted("a"));
        assertEquals("t.a", converted("t.a"));
        final var column = assertInstanceOf(LogicalExpression.Column.class, ok(convert("t.a")));
        assertEquals(DataType.STRING, column.type());
    }

    @Test
    void testAnIntegerLiteralIsAnINTEGEROrABIGINTPastIt() {
        assertEquals("42:int32", converted("42"));
        assertEquals("3000000000:int64", converted("3000000000"));
        assertEquals("cast('1.50':string as decimal(3,2))", converted("1.50"));
        assertEquals("1000.0:float64", converted("1e3"));
        assertEquals("'x':string", converted("'x'"));
        assertEquals("true:boolean", converted("TRUE"));
        assertEquals("null:" + DataType.NULL, converted("NULL"));
        assertEquals("-5:int32", converted("-5"));
        assertEquals("cast('2024-01-31':string as date)", converted("DATE '2024-01-31'"));
        assertEquals("cast('2024-01-31 10:00:00':string as timestamp)",
                converted("TIMESTAMP '2024-01-31 10:00:00'"));
    }

    @Test
    void testOperatorsConvertWithSQLPrecedence() {
        assertEquals("(a add (b multiply 2:int32))", converted("a + b * 2"));
        assertEquals("((a add b) multiply 2:int32)", converted("(a + b) * 2"));
        assertEquals("((a eq 1:int32) or ((b eq 2:int32) and (name neq 'x':string)))",
                converted("a = 1 OR b = 2 AND name <> 'x'"));
        assertEquals("((a eq 1:int32) eq false:boolean)", converted("NOT a = 1"));
        assertEquals("(0:int64 subtract a)", converted("-a"));
        assertEquals("a", converted("+a"));
    }

    @Test
    void testCaseConvertsItsOperandAndEveryBranch() {
        assertEquals("case((a gt 1:int32) -> 'big':string; else 'small':string)",
                converted("CASE WHEN a > 1 THEN 'big' ELSE 'small' END"));
        assertEquals("case((a eq 1:int32) -> 'one':string)", converted("CASE a WHEN 1 THEN 'one' END"));
    }

    @Test
    void testCastConvertsItsTargetType() {
        assertEquals("cast(a as int64)", converted("CAST(a AS BIGINT)"));
        assertEquals("cast(b as decimal(10,2))", converted("CAST(b AS DECIMAL(10,2))"));
        assertEquals("cast(b as decimal(8,3))", converted("CAST(b AS NUMERIC(8,3))"));
        assertEquals("cast(b as decimal(18,3))", converted("CAST(b AS DECIMAL)"));
        assertEquals("cast(name as time)", converted("CAST(name AS TIME)"));
    }

    @Test
    void testFunctionCallsConvertTheirArguments() {
        assertEquals("UPPER(name)", converted("UPPER(name)"));
        assertEquals("COALESCE(a, 0:int32)", converted("COALESCE(a, 0)"));
    }

    @Test
    void testInConvertsItsValueList() {
        assertEquals("(a in [1:int32, 2:int32])", converted("a IN (1, 2)"));
        assertEquals("(a notIn [1:int32])", converted("a NOT IN (1)"));
        final var error = failsWith(convert("a IN (SELECT a FROM t)"), Kind.UNSUPPORTED);
        assertTrue(error.message().startsWith("IN (SELECT …) is only supported as a top-level WHERE"));
    }

    @Test
    void testIsRewritesToNullSafeComparisons() {
        assertEquals("(a isNull null:" + DataType.NULL + ")", converted("a IS NULL"));
        assertEquals("(a isNotNull null:" + DataType.NULL + ")", converted("a IS NOT NULL"));
        assertEquals("((a isNotNull null:boolean) and (a eq true:boolean))", converted("a IS TRUE"));
        assertEquals("((a isNull null:boolean) or (a eq true:boolean))", converted("a IS NOT FALSE"));
        assertEquals("the operand of IS must be NULL, TRUE, or FALSE",
                failsWith(convert("a IS 5"), Kind.UNSUPPORTED).message());
    }

    @Test
    void testLikeConvertsToItsOperator() {
        assertEquals("(name like 'a%':string)", converted("name LIKE 'a%'"));
        assertEquals("(name notLike 'a%':string)", converted("name NOT LIKE 'a%'"));
    }

    @Test
    void testSubqueriesAreRefusedWithTheExistingMessages() {
        assertEquals("Unsupported SQL expression: ExistsExpression",
                failsWith(convert("EXISTS (SELECT a FROM t)"), Kind.UNSUPPORTED).message());
    }

    @Test
    void testAnUnknownColumnIsReportedWhenThePlanBinds() {
        // Conversion accepts it; binding against the schema reports it.
        assertEquals("(zz add 1:int32)", converted("zz + 1"));
        assertEquals("Unknown column: zz (for the string 'zz', use single quotes)",
                failsWith(bind("zz + 1", schema), Kind.INVALID).message());
        assertEquals("Unknown column: u.a", failsWith(bind("u.a", schema), Kind.INVALID).message());
    }

    @Test
    void testAnAmbiguousBareColumnIsReportedWhenThePlanBinds() {
        final var joined = new Schema(List.of(Field.of("a", DataType.INT64).withQualifier("t"),
                Field.of("a", DataType.INT64).withQualifier("u")));
        assertEquals("Ambiguous column \"a\" (qualify it, e.g. alias.a)",
                failsWith(bind("a", joined), Kind.INVALID).message());
        assertInstanceOf(PhysicalProjection.class, ok(bind("u.a", joined)));
        assertInstanceOf(PhysicalProjection.class, ok(bind("t.a + b", schema)));
    }
}
