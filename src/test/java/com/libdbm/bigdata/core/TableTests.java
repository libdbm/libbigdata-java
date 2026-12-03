package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Columns;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link Table}: building from rows and columns, its schema checks, selection, splits and chunks.
 */
class TableTests {

    private static Map<String, Object> row(final Object... pairs) {
        final var out = new HashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            out.put((String) pairs[i], pairs[i + 1]);
        }
        return out;
    }

    private static Schema schema(final DataType type) {
        return new Schema(List.of(Field.of("n", type, false)));
    }

    private static Column integers(final DataType type, final Long... values) {
        return IntegerColumn.of("n", type, Arrays.asList(values), false).value();
    }

    private static Table chunk(final DataType type, final Long... values) {
        return Table.of("t", List.of(integers(type, values)), schema(type)).value();
    }

    private static Table table(final Column column, final Field field) {
        return Table.of("t", List.of(column), new Schema(List.of(field))).value();
    }

    /**
     * One row of {@code value} under {@code field}, through {@link Table#rows(String, List, Schema)}.
     */
    private static Result<Table, ErrorDetails> nested(final Field field, final Object value) {
        final var row = new HashMap<String, Object>();
        row.put(field.name(), value);
        return Table.rows("t", List.of(row), new Schema(List.of(field)));
    }

    private static Table keyed() {
        final var p = StringColumn.of("p", Arrays.asList("null", null, "null", null)).value();
        final var id = IntegerColumn.of("id", DataType.INT64, List.of(1L, 2L, 3L, 4L), false).value();
        return Table.of("t", List.of(p, id), new Schema(List.of(Field.of("p", DataType.STRING),
                Field.of("id", DataType.INT64)))).value();
    }

    private static Table people() {
        return Table.rows("people", List.of(row("name", "a", "age", 30L), row("name", "b", "age", 15L),
                row("name", "c", "age", 45L))).value();
    }

    @Test
    void testFromRowsCoercesIntegerLiteralsForAFloatField() {
        final var schema = new Schema(List.of(Field.of("v", DataType.FLOAT64)));
        final var table = Table.rows("t", List.of(row("v", 10), row("v", 10.5)), schema).value();
        assertEquals(List.of(10.0, 10.5), table.column("v").value().orElseThrow().values());
    }

    @Test
    void testAppendPromotesWidthAndReconcilesTheSchema() {
        final var joined = chunk(DataType.INT32, 1L, 2L).append(chunk(DataType.INT64, 3L, 4L)).value();
        assertEquals(List.of(1L, 2L, 3L, 4L), joined.column("n").value().orElseThrow().values());
        assertEquals(DataType.INT64, joined.schema().fields().getFirst().type());
    }

    @Test
    void testTableRejectsAConcreteColumnUnderANullField() {
        final var result = Table.of("t", List.of(integers(DataType.INT64, 1L)),
                new Schema(List.of(Field.of("n", DataType.NULL))));
        assertEquals(Kind.INVALID, result.error().kind());
    }

    @Test
    void testTableRejectsANullColumnUnderANonNullableField() {
        final var column = IntegerColumn.of("v", DataType.INT64, Arrays.asList(1L, null), true).value();
        final var result = Table.of("t", List.of(column), new Schema(List.of(Field.of("v", DataType.INT64, false))));
        assertEquals(Kind.INVALID, result.error().kind());
    }

    @Test
    void testTableRejectsANullUnderANonNullableStructChild() {
        final var field = Field.nested("s", DataType.STRUCT, List.of(Field.of("a", DataType.INT64, false)));
        final var inner = new HashMap<String, Object>();
        inner.put("a", null);
        assertEquals(new ErrorDetails(Kind.INVALID, "Column s contains nulls but schema field s.a is declared "
                + "non-nullable", null), nested(field, inner).error());
        assertTrue(nested(field, Map.of("a", 5L)).ok());
        assertTrue(nested(field, null).ok(), "a NULL struct holds no child");
    }

    @Test
    void testTableRejectsANullUnderANonNullableListElement() {
        final var field = Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.INT64, false)));
        assertEquals(new ErrorDetails(Kind.INVALID, "Column l contains nulls but schema field l.element is declared "
                + "non-nullable", null), nested(field, Arrays.asList(1L, null)).error());
        assertTrue(nested(field, List.of(1L, 2L)).ok());
        final var open = Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.INT64)));
        assertTrue(nested(open, Arrays.asList(1L, null)).ok());
    }

    @Test
    void testTableRejectsANullUnderANonNullableMapValue() {
        final var field = Field.nested("m", DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT, List.of(
                Field.of("key", DataType.STRING, false), Field.of("value", DataType.INT64, false)))));
        final var entries = new HashMap<String, Object>();
        entries.put("x", null);
        assertEquals(new ErrorDetails(Kind.INVALID, "Column m contains nulls but schema field m.key_value.value is "
                + "declared non-nullable", null), nested(field, entries).error());
        assertTrue(nested(field, Map.of("x", 1L)).ok());
    }

    @Test
    void testTableRejectsANullTwoLevelsDown() {
        final var field = Field.nested("s", DataType.STRUCT, List.of(Field.nested("l", DataType.LIST, List.of(
                Field.of("element", DataType.STRING, false)))));
        assertEquals(new ErrorDetails(Kind.INVALID, "Column s contains nulls but schema field s.l.element is "
                + "declared non-nullable", null), nested(field, Map.of("l", Arrays.asList("a", null))).error());
    }

    @Test
    void testTableRejectsACrossFamilyMislabel() {
        final var result = Table.of("x", List.of(integers(DataType.INT64, 1L).withName("v")),
                new Schema(List.of(Field.of("v", DataType.STRING))));
        assertEquals(Kind.INVALID, result.error().kind());
    }

    @Test
    void testTableRejectsAnIntegerWidthMismatch() {
        final var result = Table.of("x", List.of(integers(DataType.INT32, 1L).withName("v")),
                new Schema(List.of(Field.of("v", DataType.INT8))));
        assertEquals(Kind.INVALID, result.error().kind());
    }

    @Test
    void testTableAcceptsAnExactWidthMatchAfterConcat() {
        final var merged = Column.concat(List.of(integers(DataType.INT8, 1L, 2L), integers(DataType.INT8, 3L)))
                .value();
        assertEquals(DataType.INT8, merged.type());
        assertTrue(Table.of("x", List.of(merged), new Schema(List.of(Field.of("n", DataType.INT8)))).ok());
    }

    @Test
    void testTableColumnsRejectStructuralMutation() {
        final var column = IntegerColumn.of("v", DataType.INT64, Arrays.asList(1L, 2L, null, 4L)).value();
        final var schema = new Schema(List.of(Field.of("v", DataType.INT64)));
        final var table = Table.of("t", List.of(column), schema).value();
        assertThrows(UnsupportedOperationException.class, () -> table.columns().add(column));
        // Changing the source list after construction does not affect the table.
        final var source = new ArrayList<Column>(List.of(column));
        final var copy = Table.of("t", source, schema).value();
        source.clear();
        assertEquals(1, copy.width());
    }

    @Test
    void testRowsWithAnExplicitSchemaRejectAnUnknownKey() {
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("name",
                DataType.STRING)));
        assertEquals(Kind.INVALID, Table.rows("t", List.of(row("id", 1L, "nmae", "typo")), schema).error().kind());
    }

    @Test
    void testInferredRowsMakeEveryKeyAField() {
        final var table = Table.rows("t", List.of(row("id", 1L, "extra", 9L))).value();
        assertEquals(Set.of("id", "extra"), new HashSet<>(table.schema().names()));
    }

    @Test
    void testRowsWithAnExplicitFloatSchemaCoerceIntegers() {
        final var schema = new Schema(List.of(Field.of("price", DataType.FLOAT64)));
        final var table = Table.rows("t", List.of(row("price", 10), row("price", 10.5), row("price", null)), schema)
                .value();
        assertEquals(Arrays.asList(10.0, 10.5, null), table.column("price").value().orElseThrow().values());
        final var single = Table.rows("t", List.of(row("x", 1), row("x", 2)),
                new Schema(List.of(Field.of("x", DataType.FLOAT32, false)))).value();
        assertEquals(DataType.FLOAT32, single.column("x").value().orElseThrow().type());
    }

    @Test
    void testRowsAreBuiltAsTypedColumns() {
        final var table = Table.rows("t", List.of(row("b", true), row("b", null), row("b", false))).value();
        assertInstanceOf(BoolColumn.class, table.column("b").value().orElseThrow());
        assertEquals(Arrays.asList(true, null, false), table.column("b").value().orElseThrow().values());
        final var strings = Table.rows("t", List.of(row("s", "x\ud83d\ude00"))).value();
        assertInstanceOf(StringColumn.class, strings.column("s").value().orElseThrow());
        assertEquals(List.of("x\ud83d\ude00"), strings.column("s").value().orElseThrow().values());
    }

    @Test
    void testAnExplicitSchemaRefusesAnIntForADateAnInexactFloat() {
        final var temporal = new Schema(List.of(Field.of("d", DataType.DATE), Field.of("ts", DataType.TIMESTAMP)));
        final var date = Table.rows("t", List.of(row("d", 5L, "ts", Instant.parse("2024-01-01T00:00:00Z"))),
                temporal);
        assertEquals(Kind.INVALID, date.error().kind());
        assertEquals("Column \"d\" is date but the value 5 is a Long", date.error().message());
        assertEquals(Kind.INVALID, Table.rows("t", List.of(row("ts", 5L)),
                new Schema(List.of(Field.of("ts", DataType.TIMESTAMP)))).error().kind());
        final var floats = new Schema(List.of(Field.of("a", DataType.FLOAT64)));
        final var inexact = Table.rows("t", List.of(row("a", (1L << 60) + 1)), floats);
        assertEquals(Kind.INVALID, inexact.error().kind());
        assertEquals("Column \"a\": 1152921504606846977 cannot be represented exactly as float64 (it would become "
                + "1152921504606846976). CAST the operands explicitly to choose how to handle the loss.",
                inexact.error().message());
        // An int a double holds exactly is still coerced.
        final var exact = Table.rows("t", List.of(row("a", 3L)), floats).value();
        assertEquals(3.0, exact.row(0).get("a"));
    }

    @Test
    void testRowsRoundTripDecimalsTemporalsAndNestedValues() {
        final var instant = Instant.parse("2024-01-15T10:30:00.123456Z");
        final var rows = List.of(row("d", new Decimal(BigInteger.valueOf(150), 2), "t", instant, "l",
                List.of(1L, 2L), "m", Map.of("k", "v")));
        final var table = Table.rows("t", rows).value();
        assertEquals(rows.getFirst(), table.rows().getFirst());
        assertEquals(rows, Table.rows("t", table.rows(), table.schema()).value().rows());
    }

    @Test
    void testFromChunksConcatenatesAllChunksOnce() {
        final var table = Table.from("t", List.of(chunk(DataType.INT64, 1L, 2L), chunk(DataType.INT64, 3L),
                chunk(DataType.INT64, 4L, 5L, 6L))).value();
        assertEquals(6, table.size());
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L), table.column("n").value().orElseThrow().values());
        final var single = Table.from("t", List.of(chunk(DataType.INT64, 7L, 8L))).value();
        assertEquals(List.of(7L, 8L), single.column("n").value().orElseThrow().values());
        final var wider = Table.from("t", List.of(chunk(DataType.INT32, 1L), chunk(DataType.INT64, 2L))).value();
        assertEquals(DataType.INT64, wider.schema().fields().getFirst().type());
        final var text = Table.rows("t", List.of(row("n", "x"))).value();
        assertEquals("All chunks must have compatible schemas",
                Table.from("t", List.of(chunk(DataType.INT64, 1L), text)).error().message());
        assertThrows(IllegalArgumentException.class, () -> Table.from("t", List.of()));
    }

    @Test
    void testColumnLookupGivesInvalidForAnAmbiguousName() {
        final var a = Field.of("n", DataType.INT64, false).withQualifier("a");
        final var b = Field.of("n", DataType.INT64, false).withQualifier("b");
        final var table = Table.of("t", List.of(integers(DataType.INT64, 1L), integers(DataType.INT64, 2L)),
                new Schema(List.of(a, b))).value();
        assertEquals(new ErrorDetails(Kind.INVALID, "Ambiguous column \"n\" (qualify it, e.g. alias.n)"),
                table.column("n").error());
        assertEquals(Optional.empty(), table.column("m").value());
        assertEquals(List.of(2L), table.column(1).values());
    }

    /**
     * A join's output names {@code n} twice; select and split give INVALID, never throw.
     */
    @Test
    void testSelectAndSplitOfAnAmbiguousNameAreInvalid() {
        final var a = Field.of("n", DataType.INT64, false).withQualifier("a");
        final var b = Field.of("n", DataType.INT64, false).withQualifier("b");
        final var schema = new Schema(List.of(a, b));
        final var table = Table.of("t", List.of(integers(DataType.INT64, 1L), integers(DataType.INT64, 2L)), schema)
                .value();
        for (final var outcome : List.of(table.select(List.of("n")), table.split(List.of("n"), null),
                schema.select(List.of("n")))) {
            assertFalse(outcome.ok());
            assertEquals(Kind.INVALID, outcome.error().kind());
            assertTrue(outcome.error().message().startsWith("Ambiguous column \"n\""), outcome.error().message());
        }
    }

    @Test
    void testTableToChunks0Throws() {
        final var table = table(integers(DataType.INT64, 1L, 2L, 3L), Field.of("n", DataType.INT64, false));
        assertThrows(IllegalArgumentException.class, () -> table.chunks(0));
    }

    @Test
    void testTableToChunksSlicesIntoTablesOfAtMostTheSize() {
        final var table = table(integers(DataType.INT64, 1L, 2L, 3L), Field.of("n", DataType.INT64, false));
        final List<Table> chunks = table.chunks(2);
        assertEquals(List.of(List.of(Map.of("n", 1L), Map.of("n", 2L)), List.of(Map.of("n", 3L))),
                chunks.stream().map(Table::rows).toList());
        assertEquals("t", chunks.getFirst().name());
        assertEquals(table.schema(), chunks.get(1).schema());
        final var empty = Table.empty("t", schema(DataType.INT64)).chunks();
        assertEquals(1, empty.size());
        assertTrue(empty.getFirst().isEmpty());
    }

    @Test
    void testUnifyNullFillsAColumnATableLacks() {
        final var schema = new Schema(List.of(Field.of("n", DataType.INT64), Field.of("s", DataType.STRING)));
        final var old = table(integers(DataType.INT64, 1L), Field.of("n", DataType.INT64, false));
        final var current = Table.rows("t", List.of(row("n", 2L, "s", "x")), schema).value();
        final var unified = Columns.unify("u", List.of(old, current), schema)
                .value();
        assertEquals(Arrays.asList(null, "x"), unified.column("s").value().orElseThrow().values());
        assertEquals(List.of(1L, 2L), unified.column("n").value().orElseThrow().values());
    }

    @Test
    void testSplitDistinguishesARealNullFromTheStringNull() {
        final var parts = new ArrayList<Table.Partition>();
        keyed().split(List.of("p"), null).value().forEach(parts::add);
        assertEquals(2, parts.size());
        final var byNull = new HashMap<Boolean, Set<Object>>();
        for (final var part : parts) {
            final var ids = new HashSet<Object>();
            part.table().rows().forEach(r -> ids.add(r.get("id")));
            byNull.put(part.values().get("p") == null, ids);
        }
        assertEquals(Set.of(1L, 3L), byNull.get(false));
        assertEquals(Set.of(2L, 4L), byNull.get(true));
    }

    @Test
    void testSplitKeepsTuplesAStringJoinWouldCollideSeparate() {
        final var table = Table.rows("t", List.of(row("a", "1", "b", "23", "v", "x"), row("a", "12", "b", "3", "v",
                "y"))).value();
        final var firsts = new HashSet<Object>();
        table.split(List.of("a", "b"), null).value().forEach(part -> firsts.add(part.values().get("a")));
        assertEquals(Set.of("1", "12"), firsts);
    }

    @Test
    void testSplitGroupsNaNKeysTogether() {
        final var k = FloatColumn.of("k", DataType.FLOAT64, List.of(Double.NaN, Double.NaN, 1.5), false).value();
        final var v = integers(DataType.INT64, 1L, 2L, 3L).withName("v");
        final var table = Table.of("t", List.of(k, v), new Schema(List.of(Field.of("k", DataType.FLOAT64, false),
                Field.of("v", DataType.INT64, false)))).value();
        final var parts = new ArrayList<Table.Partition>();
        table.split(List.of("k"), null).value().forEach(parts::add);
        assertEquals(2, parts.size());
        final var nan = parts.stream().filter(part -> ((Double) part.values().get("k")).isNaN()).findFirst()
                .orElseThrow();
        assertEquals(2, nan.table().size());
    }

    @Test
    void testSplitFailsAtTheFirstKeyPastTheCap() {
        final var result = keyed().split(List.of("id"), 3);
        assertEquals(Kind.LIMIT, result.error().kind());
        assertEquals("partitioning by id would create more than 3 partitions; a high-cardinality partition column "
                + "(e.g. an id) produces millions of tiny files: partition by a low-cardinality column",
                result.error().message());
        assertEquals(Kind.INVALID, keyed().split(List.of("missing"), null).error().kind());
    }

    @Test
    void testAddRejectsABareDecimalColumn() {
        final var base = Table.rows("t", List.of(row("a", 1L)), new Schema(List.of(Field.of("a", DataType.INT64,
                false)))).value();
        final var decimal = ListColumn.of("p", DataType.DECIMAL, List.of(BigInteger.valueOf(150)), false).value();
        assertEquals(Kind.INVALID, base.add(decimal).error().kind());
        final var added = base.add(decimal, Field.decimal("p", 10, 2).withNullable(false)).value();
        assertEquals(2, added.schema().field("p").orElseThrow().scale());
        assertEquals(List.of(BigInteger.valueOf(150)), added.column("p").value().orElseThrow().values());
        final var plain = base.add(integers(DataType.INT64, 7L).withName("b")).value();
        assertEquals(DataType.INT64, plain.schema().field("b").orElseThrow().type());
        assertEquals(Kind.INVALID, base.add(integers(DataType.INT64, 1L, 2L).withName("c")).error().kind());
        assertEquals(Kind.INVALID, base.add(decimal, Field.of("p", DataType.STRING)).error().kind());
    }

    @Test
    void testANullableNumericColumnWithoutNullsFitsANonNullField() {
        final var column = IntegerColumn.of("id", DataType.INT64, List.of(1L, 2L)).value();
        assertFalse(column.nulls());
        assertEquals(2, table(column, Field.of("id", DataType.INT64, false)).size());
    }

    @Test
    void testGatheredStringsPastThe32BitOffsetsAreRefused() {
        final var column = StringColumn.of("s", List.of("x".repeat(1 << 20))).value();
        final var gathered = assertThrows(IllegalArgumentException.class, () -> column.gather(new int[2100]));
        assertTrue(gathered.getMessage().contains("holds more than"));
        final var filtered = assertThrows(IllegalArgumentException.class, () -> column.filter(new int[2100]));
        assertTrue(filtered.getMessage().contains("holds more than"));
    }

    @Test
    void testFieldsThatNeedACastToCombineAreNotCompatible() {
        assertTrue(Field.of("a", DataType.INT32).compatible(Field.of("a", DataType.INT64)));
        assertTrue(Field.of("a", DataType.FLOAT32).compatible(Field.of("a", DataType.FLOAT64)));
        assertTrue(Field.of("a", DataType.NULL).compatible(Field.of("a", DataType.STRING)));
        assertFalse(Field.of("a", DataType.INT64).compatible(Field.of("a", DataType.STRING)));
        assertFalse(Field.of("a", DataType.INT64).compatible(Field.of("a", DataType.DECIMAL)));
        assertFalse(Field.of("a", DataType.INT64).compatible(Field.of("a", DataType.FLOAT64)));
        assertFalse(Field.of("a", DataType.DATE).compatible(Field.of("a", DataType.TIMESTAMP)));
    }

    @Test
    void testTypedAndBoxedIntegerPiecesConcatenate() {
        final var column = Column.concat(List.of(IntegerColumn.of("a", DataType.INT32, List.of(1L)).value(),
                ListColumn.of("a", DataType.INT64, List.of(2L)).value())).value();
        assertEquals(DataType.INT64, column.type());
        assertEquals(List.of(1L, 2L), column.values());
    }

    @Test
    void testSelectFilterWhereSliceHeadTail() {
        final var table = people();
        assertEquals(List.of("age"), table.select(List.of("age")).value().schema().names());
        assertEquals(Kind.INVALID, table.select(List.of("nope")).error().kind());
        assertEquals(List.of(45L, 30L), table.filter(new int[]{2, 0}).column("age").value().orElseThrow().values());
        assertEquals(List.of("a", "c"), table.where(r -> (Long) r.get("age") >= 18).column("name").value().orElseThrow()
                .values());
        assertEquals(List.of(15L), table.slice(1, 2).column("age").value().orElseThrow().values());
        assertEquals(2, table.slice(1).size());
        assertEquals(2, table.head(2).size());
        assertEquals(3, table.head().size());
        assertEquals(List.of("c"), table.tail(1).column("name").value().orElseThrow().values());
        assertEquals(0, table.head(-1).size());
        assertEquals(3, table.tail(10).size());
    }

    @Test
    void testRenameAppendConcat() {
        final var table = people();
        final var renamed = table.rename(Map.of("age", "years")).value();
        assertEquals(List.of(30L, 15L, 45L), renamed.column("years").value().orElseThrow().values());
        assertEquals(6, table.append(table).value().size());
        assertEquals(Kind.INVALID, table.append(renamed).error().kind());
        assertEquals(9, Table.concat(List.of(table, table, table)).value().size());
        assertTrue(Table.concat(List.of()).value().isEmpty());
        assertEquals(Kind.INVALID, Table.concat(List.of(table, renamed)).error().kind());
    }

    @Test
    void testStatsCoverNumericAndDecimalColumns() {
        final var table = Table.rows("t", List.of(row("n", 1L, "d", new Decimal(BigInteger.valueOf(150), 2), "s",
                "x"), row("n", 3L, "d", new Decimal(BigInteger.valueOf(250), 2), "s", "y"))).value();
        final var stats = table.stats();
        assertEquals(2.0, stats.get("n").orElseThrow().mean());
        assertEquals(1.5, stats.get("d").orElseThrow().min());
        assertTrue(stats.get("s").isEmpty());
        // Entries follow column order.
        assertEquals(table.schema().names(), List.copyOf(stats.keySet()));
    }

    @Test
    void testDescribeHasItsLayout() {
        final var table = Table.rows("t", List.of(row("n", 1L), row("n", 2L), row("n", 3L)),
                new Schema(List.of(Field.of("n", DataType.INT64, false)))).value();
        // Captured from a reference implementation: the same rows and schema, describe(2).
        assertEquals("Table: t\nRows: 3, Columns: 1\nMemory: 0.00 MB\n\nSchema:\n  n: int64\n\n"
                + "Preview (first 2 rows):\n  {n: 1}\n  {n: 2}\n  ... 1 more rows\n", table.describe(2));
        assertEquals(table.describe(5), table.toString());
    }
}
