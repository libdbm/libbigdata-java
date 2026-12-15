package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.arrow.internal.Declared;
import com.libdbm.bigdata.format.arrow.internal.Decoder;
import com.libdbm.bigdata.format.arrow.internal.Encoder;
import com.libdbm.bigdata.format.arrow.internal.Encoder.Encoded;
import com.libdbm.bigdata.format.arrow.internal.Flat;
import com.libdbm.bigdata.format.arrow.internal.Messages;
import com.libdbm.bigdata.format.arrow.internal.Messages.Node;
import com.libdbm.bigdata.format.arrow.internal.Messages.Slice;
import com.libdbm.bigdata.format.arrow.internal.Position;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.format.arrow.DecoderTests.declared;
import static com.libdbm.bigdata.format.arrow.DecoderTests.little;
import static com.libdbm.bigdata.format.arrow.DecoderTests.slices;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Nested columns through {@link Encoder} and {@link Decoder#tree}: LIST, STRUCT and MAP walked depth first with nulls
 * at every level, LargeList and FixedSizeList read from crafted buffers, and {@link Decoder#skip} passing a field by
 * its node and buffer counts.
 */
class NestedTests {

    private static Laid lay(final List<Column> columns, final List<Field> fields) {
        final var nodes = new ArrayList<Node>();
        final var slices = new ArrayList<Slice>();
        final var body = new ByteArrayOutputStream();
        for (var i = 0; i < columns.size(); i++) {
            final var encoded = Encoder.column(columns.get(i), fields.get(i));
            nodes.addAll(encoded.nodes());
            for (final var buffer : encoded.buffers()) {
                slices.add(Encoder.append(body, buffer, null));
            }
        }
        return new Laid(nodes, slices, body.toByteArray());
    }

    private static Result<Column, ErrorDetails> tree(final Declared declared, final Laid laid) {
        return Malformed.capture(() -> Decoder.tree(declared, laid.nodes(), laid.slices(), laid.body(),
                new Position(), Map.of()));
    }

    // The column encoded and decoded through its parsed field; the decode and a skip each pass every node and
    // buffer the encoder wrote.
    private static Column trip(final Column column, final Field field) {
        final var laid = lay(List.of(column), List.of(field));
        final var declared = declared(field);
        final var position = new Position();
        final var back = ok(Malformed.capture(() -> Decoder.tree(declared, laid.nodes(), laid.slices(), laid.body(),
                position, Map.of())));
        assertEquals(laid.nodes().size(), position.node());
        assertEquals(laid.slices().size(), position.buffer());
        final var skipped = new Position();
        Decoder.skip(declared, skipped);
        assertEquals(laid.nodes().size(), skipped.node());
        assertEquals(laid.slices().size(), skipped.buffer());
        return back;
    }

    private static Column column(final String name, final DataType type, final Object... values) {
        return ok(ListColumn.of(name, type, Arrays.asList(values), true));
    }

    // A map that keeps its order and may hold null values.
    private static Map<Object, Object> map(final Object... pairs) {
        final var out = new LinkedHashMap<Object, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            out.put(pairs[i], pairs[i + 1]);
        }
        return out;
    }

    private static Field list(final String name, final Field element) {
        return Field.nested(name, DataType.LIST, List.of(element));
    }

    private static Field map(final String name, final Field key, final Field value) {
        return Field.nested(name, DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT,
                List.of(key, value)).withNullable(false)));
    }

    // The field written to a Schema message and parsed back.
    private static Result<List<Declared>, ErrorDetails> parse(final Field field) {
        return Malformed.capture(() -> {
            final var flat = new Flat(Messages.schema(List.of(field)));
            return Messages.schema(flat, Messages.message(flat).header());
        });
    }

    private static Result<Encoded, ErrorDetails> encode(final Column column, final Field field) {
        return Malformed.capture(() -> Encoder.column(column, field));
    }

    // A record batch's nodes and buffers, laid out as the writer lays them.
    private record Laid(List<Node> nodes, List<Slice> slices, byte[] body) {
    }

    @Nested
    class RoundTrips {

        @Test
        void testAListRoundTripsWithNullsAtEachLevel() {
            final var lists = column("l", DataType.LIST, Arrays.asList(1L, null, 3L), null, List.of(), List.of(4L));
            final var back = trip(lists, list("l", Field.of("element", DataType.INT64)));
            assertEquals(DataType.LIST, back.type());
            assertEquals(lists.values(), back.values());
        }

        @Test
        void testAStructRoundTripsWithNullsAtEachLevel() {
            final var field = Field.nested("s", DataType.STRUCT, List.of(Field.of("a", DataType.INT64),
                    Field.of("b", DataType.STRING)));
            final var structs = column("s", DataType.STRUCT, map("a", 1L, "b", "x"), null, map("a", null, "b", "y"),
                    map("a", 2L, "b", null));
            final var back = trip(structs, field);
            assertEquals(DataType.STRUCT, back.type());
            assertEquals(structs.values(), back.values());
        }

        @Test
        void testAMapRoundTripsWithNullsAtEachLevel() {
            final var field = map("m", Field.of("key", DataType.STRING, false), Field.of("value", DataType.INT64));
            final var maps = column("m", DataType.MAP, map("b", 2L, "a", null), null, map(), map("c", 3L));
            final var back = trip(maps, field);
            assertEquals(DataType.MAP, back.type());
            assertEquals(maps.values(), back.values());
            // The entries keep their order.
            assertEquals(List.of("b", "a"), List.copyOf(((Map<?, ?>) back.value(0)).keySet()));
        }

        @Test
        void testNestingAtEveryDepthRoundTrips() {
            final var inner = list("value", Field.of("element", DataType.INT32));
            final var member = map("m", Field.of("key", DataType.STRING, false), inner);
            final var field = list("d", Field.nested("element", DataType.STRUCT, List.of(member,
                    Field.of("n", DataType.INT64))));
            final var deep = column("d", DataType.LIST,
                    Arrays.asList(map("m", map("a", Arrays.asList(1L, null), "b", null), "n", 5L), null,
                            map("m", null, "n", null)),
                    null, List.of(), List.of(map("m", map(), "n", 7L)));
            assertEquals(deep.values(), trip(deep, field).values());
        }

        @Test
        void testNodesAndBuffersAreDepthFirst() {
            // A struct of a list of strings and an int: the struct's node and validity, then the list's node,
            // validity and offsets, then the strings' node, validity, offsets and data, then the int's.
            final var field = Field.nested("s", DataType.STRUCT, List.of(list("l", Field.of("element",
                    DataType.STRING)), Field.of("i", DataType.INT32)));
            final var structs = column("s", DataType.STRUCT, map("l", List.of("x", "yz"), "i", 1L), null);
            final var encoded = Encoder.column(structs, field);
            assertEquals(List.of(new Node(2, 1), new Node(2, 1), new Node(2, 0), new Node(2, 1)), encoded.nodes());
            final var sizes = encoded.buffers().stream().map(buffer -> buffer.length).toList();
            assertEquals(List.of(1, 1, 12, 0, 12, 3, 1, 8), sizes);
            assertEquals(Arrays.asList(map("l", List.of("x", "yz"), "i", 1L), null), trip(structs, field).values());
        }

        @Test
        void testAnEmptyNestedColumnRoundTrips() {
            final var field = list("l", Field.of("element", DataType.STRING));
            assertEquals(List.of(), trip(column("l", DataType.LIST), field).values());
        }
    }

    @Nested
    class Skipping {

        @Test
        void testASkippedNestedFieldKeepsLaterColumnsAligned() {
            final var fields = List.of(Field.of("a", DataType.INT64), Field.nested("s", DataType.STRUCT,
                    List.of(list("l", Field.of("element", DataType.STRING)), Field.of("x", DataType.BOOLEAN))),
                    Field.of("z", DataType.NULL), map("m", Field.of("key", DataType.STRING, false),
                            Field.of("value", DataType.FLOAT64)),
                    Field.of("c", DataType.STRING));
            final var columns = List.of(ok(IntegerColumn.of("a", DataType.INT64, List.of(1L, 2L), true)),
                    column("s", DataType.STRUCT, map("l", List.of("p", "q"), "x", true), null),
                    column("z", DataType.NULL, null, null),
                    column("m", DataType.MAP, map("k", 1.5), null),
                    ok(StringColumn.of("c", List.of("first", "second"), true)));
            final var laid = lay(columns, fields);
            final var position = new Position();
            final var parsed = fields.stream().map(DecoderTests::declared).toList();
            final var a = Decoder.tree(parsed.getFirst(), laid.nodes(), laid.slices(), laid.body(), position,
                    Map.of());
            Decoder.skip(parsed.get(1), position);
            Decoder.skip(parsed.get(2), position);
            Decoder.skip(parsed.get(3), position);
            final var c = Decoder.tree(parsed.get(4), laid.nodes(), laid.slices(), laid.body(), position, Map.of());
            assertEquals(List.of(1L, 2L), a.values());
            assertEquals(List.of("first", "second"), c.values());
            assertEquals(laid.nodes().size(), position.node());
            assertEquals(laid.slices().size(), position.buffer());
        }

        @Test
        void testASkipPassesEachFormsNodesAndBuffers() {
            final var element = new Declared(Field.of("element", DataType.INT32), Declared.INT, 32, -1, true,
                    List.of());
            final var forms = List.of(
                    List.of(Declared.NULL, 1, 0), List.of(Declared.INT, 1, 2), List.of(Declared.BOOL, 1, 2),
                    List.of(Declared.UTF8, 1, 3), List.of(Declared.LARGE_BINARY, 1, 3),
                    List.of(Declared.FIXED_BINARY, 1, 2), List.of(Declared.DECIMAL, 1, 2),
                    List.of(Declared.LIST, 2, 4), List.of(Declared.LARGE_LIST, 2, 4),
                    List.of(Declared.FIXED_LIST, 2, 3), List.of(Declared.MAP, 2, 4), List.of(Declared.STRUCT, 3, 5));
            for (final var form : forms) {
                final int code = form.getFirst();
                final var children = code == Declared.STRUCT ? List.of(element, element)
                        : code == Declared.LIST || code == Declared.LARGE_LIST || code == Declared.FIXED_LIST
                                || code == Declared.MAP ? List.of(element) : List.<Declared>of();
                final var position = new Position();
                Decoder.skip(new Declared(Field.of("f", DataType.INT32), code, 0, -1, true, children), position);
                assertEquals((int) form.get(1), position.node(), "nodes of " + code);
                assertEquals((int) form.get(2), position.buffer(), "buffers of " + code);
            }
        }
    }

    @Nested
    class Widened {

        private final Declared element = new Declared(Field.of("element", DataType.INT32), Declared.INT, 32, -1,
                true, List.of());
        private final Field field = list("l", Field.of("element", DataType.INT32));

        @Test
        void testALargeListReadsAsList() {
            final var body = new byte[40];
            System.arraycopy(little(8, 0, 1, 3), 0, body, 0, 24);
            System.arraycopy(little(4, 1, 2, 3), 0, body, 24, 12);
            final var laid = new Laid(List.of(new Node(2, 0), new Node(3, 0)), slices(0, 0, 0, 24, 0, 0, 24, 12),
                    body);
            final var back = ok(tree(new Declared(field, Declared.LARGE_LIST, 0, -1, false, List.of(element)),
                    laid));
            assertEquals(DataType.LIST, back.type());
            assertEquals(List.of(List.of(1L), List.of(2L, 3L)), back.values());
        }

        @Test
        void testALargeListOffsetPastItsValuesIsCorrupt() {
            final var body = new byte[40];
            System.arraycopy(little(8, 0, 4), 0, body, 0, 16);
            final var laid = new Laid(List.of(new Node(1, 0), new Node(3, 0)), slices(0, 0, 0, 16, 0, 0, 24, 12),
                    body);
            failsWith(tree(new Declared(field, Declared.LARGE_LIST, 0, -1, false, List.of(element)), laid),
                    Kind.CORRUPT, "Arrow l: invalid list offsets [0, 4)");
        }

        @Test
        void testAFixedSizeListReadsAsList() {
            final var body = new byte[32];
            body[0] = 0b101;
            System.arraycopy(little(4, 1, 2, 3, 4, 5, 6), 0, body, 8, 24);
            final var laid = new Laid(List.of(new Node(3, 1), new Node(6, 0)), slices(0, 1, 0, 0, 8, 24), body);
            final var back = ok(tree(new Declared(field, Declared.FIXED_LIST, 2, -1, false, List.of(element)),
                    laid));
            assertEquals(DataType.LIST, back.type());
            assertEquals(Arrays.asList(List.of(1L, 2L), null, List.of(5L, 6L)), back.values());
        }

        @Test
        void testAFixedSizeListShortOfValuesIsCorrupt() {
            final var laid = new Laid(List.of(new Node(3, 0), new Node(5, 0)), slices(0, 0, 0, 0, 8, 20),
                    new byte[32]);
            failsWith(tree(new Declared(field, Declared.FIXED_LIST, 2, -1, false, List.of(element)), laid),
                    Kind.CORRUPT, "Arrow l: a fixed-size list of 3 rows of 2 needs 6 values, has 5");
        }
    }

    @Nested
    class Corrupt {

        private final Field field = list("l", Field.of("element", DataType.INT64));

        // One list row of offsets [start, end) over three int64 values.
        private Laid offsets(final int start, final int end, final long length) {
            final var body = new byte[32];
            System.arraycopy(little(4, start, end), 0, body, 0, 8);
            return new Laid(List.of(new Node(1, 0), new Node(3, 0)), slices(0, 0, 0, length, 0, 0, 8, 24), body);
        }

        @Test
        void testListOffsetsOutOfRangeAreCorrupt() {
            ok(tree(declared(field), offsets(0, 3, 8)));
            failsWith(tree(declared(field), offsets(0, 4, 8)), Kind.CORRUPT, "Arrow l: invalid list offsets [0, 4)");
            failsWith(tree(declared(field), offsets(2, 1, 8)), Kind.CORRUPT, "Arrow l: invalid list offsets [2, 1)");
            failsWith(tree(declared(field), offsets(-1, 1, 8)), Kind.CORRUPT, "Arrow l: invalid list offsets [-1, 1)");
        }

        @Test
        void testANullListRowsOffsetsAreChecked() {
            // Rows valid, null, valid over offsets 0, 3, 0, 3: the null row falls, so the last row would read the
            // first row's values again.
            final var body = new byte[48];
            body[0] = 0b101;
            System.arraycopy(little(4, 0, 3, 0, 3), 0, body, 8, 16);
            final var laid = new Laid(List.of(new Node(3, 1), new Node(3, 0)), slices(0, 1, 8, 16, 0, 0, 24, 24),
                    body);
            failsWith(tree(declared(field), laid), Kind.CORRUPT, "Arrow l: invalid list offsets [3, 0)");
        }

        @Test
        void testAListOffsetsBufferTooShortIsCorrupt() {
            failsWith(tree(declared(field), offsets(0, 3, 4)), Kind.CORRUPT, "Arrow l: offsets buffer too short");
        }

        @Test
        void testAMapWhoseEntriesAreNotStructsIsCorrupt() {
            // A crafted map whose one child, of two children, is an int: its entries are not key and value pairs.
            final var leaf = new Declared(Field.of("k", DataType.INT64), Declared.INT, 64, -1, true, List.of());
            final var entries = new Declared(Field.of("entries", DataType.INT64), Declared.INT, 64, -1, true,
                    List.of(leaf, leaf));
            final var laid = new Laid(List.of(new Node(1, 0), new Node(1, 0)), slices(0, 0, 0, 8, 0, 0, 8, 8),
                    new byte[16]);
            final var body = laid.body();
            System.arraycopy(little(4, 0, 1), 0, body, 0, 8);
            failsWith(tree(new Declared(Field.of("m", DataType.MAP), Declared.MAP, 0, -1, false, List.of(entries)),
                    laid), Kind.CORRUPT, "Arrow m: a map entry is not a key and value struct");
        }

        @Test
        void testAStructMemberShorterThanTheStructIsCorrupt() {
            final var member = new Declared(Field.of("a", DataType.INT64), Declared.INT, 64, -1, true, List.of());
            final var laid = new Laid(List.of(new Node(3, 0), new Node(2, 0)), slices(0, 0, 0, 0, 0, 16),
                    new byte[16]);
            failsWith(tree(new Declared(Field.of("s", DataType.STRUCT), Declared.STRUCT, 0, -1, false,
                    List.of(member)), laid), Kind.CORRUPT, "Arrow s: member a holds 2 values for 3 rows");
        }

        @Test
        void testAMisshapedListOrMapIsCorruptWhenTheSchemaParses() {
            final var two = Field.nested("l", DataType.LIST, List.of(Field.of("a", DataType.INT64),
                    Field.of("b", DataType.INT64)));
            failsWith(parse(two), Kind.CORRUPT, "Arrow list field l has 2 children");
            final var bare = Field.nested("m", DataType.MAP, List.of(Field.nested("entries", DataType.STRUCT,
                    List.of(Field.of("key", DataType.STRING)))));
            failsWith(parse(bare), Kind.CORRUPT, "Arrow map field m has 1 children");
        }

        @Test
        void testALeafDecodeOfANestedFieldIsAProgrammingError() {
            assertThrows(IllegalArgumentException.class, () -> Decoder.column(declared(field), new Node(0, 0),
                    slices(0, 0, 0, 0), new byte[0]));
        }
    }

    @Nested
    class Invalid {

        @Test
        void testAListOrMapWithoutAChildIsInvalid() {
            failsWith(encode(column("l", DataType.LIST, List.of(1L)), Field.of("l", DataType.LIST)), Kind.INVALID,
                    "Nested list field \"l\" requires a child field describing its element");
            failsWith(encode(column("m", DataType.MAP, map()), Field.of("m", DataType.MAP)), Kind.INVALID,
                    "Nested map field \"m\" requires a child field describing its element");
        }

        @Test
        void testAMapWithoutAKeyAndValueIsInvalid() {
            final var field = Field.nested("m", DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT,
                    List.of(Field.of("key", DataType.STRING)))));
            failsWith(encode(column("m", DataType.MAP, map("a", 1L)), field), Kind.INVALID,
                    "Nested map field \"m\" requires an entries struct of a key and a value");
        }

        @Test
        void testANestedValueOfAnotherClassIsInvalid() {
            failsWith(encode(column("l", DataType.LIST, "x"), list("l", Field.of("element", DataType.INT64))),
                    Kind.INVALID, "Arrow column \"l\": a list value must be of class List, not String");
            failsWith(encode(column("s", DataType.STRUCT, List.of()), Field.nested("s", DataType.STRUCT,
                    List.of(Field.of("a", DataType.INT64)))), Kind.INVALID,
                    "Arrow column \"s\": a struct value must be of class Map, not ");
            failsWith(encode(column("l", DataType.LIST, List.of("x")), list("l", Field.of("element",
                    DataType.INT64))), Kind.INVALID, "Arrow column \"element\": a int64 value must be of class Number");
        }

        @Test
        void testANullElementOfANonNullableChildIsInvalid() {
            failsWith(encode(column("l", DataType.LIST, Arrays.asList(1L, null)), list("l", Field.of("element",
                    DataType.INT64, false))), Kind.INVALID, "Column \"element\" is non-nullable but contains a null");
        }
    }
}
