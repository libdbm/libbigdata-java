package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.arrow.internal.Builder;
import com.libdbm.bigdata.format.arrow.internal.Declared;
import com.libdbm.bigdata.format.arrow.internal.Flat;
import com.libdbm.bigdata.format.arrow.internal.Messages;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The Schema message of {@link Messages}, written and parsed: every core type written and read back, the reference
 * bytes, and every Arrow type code read from a crafted message, with the widenings, the
 * UNSUPPORTED and CORRUPT codes, and the depth and field caps.
 */
class SchemaMessageTests {

    // The reference bytes for the Schema message of fields(), its timestamp zoned "UTC"; pyarrow reads them back.
    private static final String REFERENCE = "1400000000000e000c000a0009000400000000000e00000014000000000104000c00080000000400000000000c000000"
            + "0400000012000000e8030000b003000078030000500300002403000000030000dc020000bc0200009c0200007c020000"
            + "5802000020020000f8010000c40100009401000040010000c000000004000000d6ffffff1c0000001400000000000011"
            + "a00000000000060004000000060000000100000018000000000012001400100000000f00080000000400000012000000"
            + "140000000c0000000000000d5800000094fdffff020000003000000004000000d2fcffff0c0000000000020110000000"
            + "c0fcffff00000001200000000500000076616c75650000002efdffff0c0000000000000508000000dcfdffff03000000"
            + "6b65790007000000656e747269657300010000007200000096ffffff140000000c00000000000d015400000010feffff"
            + "0200000024000000040000004efdffff0c000000000005010800000030feffff01000000790000006afdffff0c000000"
            + "000002011000000058fdffff000000014000000001000000780000000100000071001200140010000f000e0008000000"
            + "0400000012000000140000000c00000000000c01380000008cfeffff0100000004000000c6fdffff0c00000000000201"
            + "10000000b4fdffff0000000120000000040000006974656d000000000100000070000000f6fdffff1800000000000701"
            + "1800000000000a0008000400000000000a00000026000000010000006f00000022feffff18000000000007011c000000"
            + "00000a000c000800040000000a000000020000000a000000010000006e00000052feffff0c0000000000090110000000"
            + "dcffffff4000000000000200010000006d00000076feffff1400000000000a012000000008000c000a00040008000000"
            + "08000000000002000300000055544300010000006c000000aafeffff0c000000000008010c0000004affffff00000000"
            + "010000006b000000cafeffff0c0000000000010108000000acffffff010000006a000000e6feffff0c00000000000401"
            + "08000000c8ffffff010000006900000002ffffff0c0000000000050108000000e4ffffff01000000680000001effffff"
            + "10000000000006010c000000040004000400000001000000670000003effffff0c000000000003010c000000deffffff"
            + "0000020001000000660000005effffff1400000000000301140000000000060008000600060000000000010001000000"
            + "6500000086ffffff0c000000000002011000000074ffffff00000001400000000100000064000000aaffffff0c000000"
            + "000002011000000098ffffff0000000120000000010000006300120010000c0000000b00040000000000000012000000"
            + "0c0000000000000210000000ccffffff0000000110000000010000006200120010000c000b000a000400000000000000"
            + "1200000014000000000002011800000008000c00080007000800000000000001080000000100000061000000";

    private static Field field(final String name, final DataType type, final boolean nullable) {
        return Field.of(name, type, nullable);
    }

    // A field of every core type.
    private static List<Field> fields() {
        return List.of(field("a", DataType.INT8, true), field("b", DataType.INT16, false),
                field("c", DataType.INT32, true), field("d", DataType.INT64, true), field("e", DataType.FLOAT32, true),
                field("f", DataType.FLOAT64, true), field("g", DataType.BOOLEAN, true),
                field("h", DataType.STRING, true), field("i", DataType.BINARY, true), field("j", DataType.NULL, true),
                field("k", DataType.DATE, true), field("l", DataType.TIMESTAMP, true), field("m", DataType.TIME, true),
                Field.decimal("n", 10, 2), field("o", DataType.DECIMAL, true),
                Field.nested("p", DataType.LIST, List.of(field("item", DataType.INT32, true))),
                Field.nested("q", DataType.STRUCT,
                        List.of(field("x", DataType.INT64, true), field("y", DataType.STRING, true))),
                Field.nested("r", DataType.MAP, List.of(Field.nested("entries", DataType.STRUCT,
                        List.of(field("key", DataType.STRING, false), field("value", DataType.INT32, true)))
                        .withNullable(false))).withNullable(false));
    }

    private static Result<List<Declared>, ErrorDetails> parse(final byte[] bytes) {
        return Malformed.capture(() -> {
            final var flat = new Flat(bytes);
            final var message = Messages.message(flat);
            assertEquals(Messages.SCHEMA, message.type());
            return Messages.schema(flat, message.header());
        });
    }

    private static Result<byte[], ErrorDetails> build(final List<Field> fields) {
        return Malformed.capture(() -> Messages.schema(fields));
    }

    // A Schema message of the fields, little-endian unless big.
    private static byte[] schema(final boolean big, final Part... fields) {
        final var builder = new Builder();
        final var tails = Arrays.stream(fields).mapToInt(part -> part.write(builder)).toArray();
        final var vector = builder.offsets(tails);
        builder.start(4);
        builder.i16(0, big ? 1 : 0, 0);
        builder.offset(1, vector);
        final var table = builder.end();
        builder.start(5);
        builder.i16(0, Messages.V5, 0);
        builder.u8(1, Messages.SCHEMA, 0);
        builder.offset(2, table);
        return builder.finish(builder.end());
    }

    private static byte[] schema(final Part... fields) {
        return schema(false, fields);
    }

    // A Field table: its name (null for none), type code and type table (null for none), children, and whether it
    // is dictionary-encoded.
    private static Part field(final String name, final int code, final Part type, final boolean dictionary,
            final Part... children) {
        return builder -> {
            final var label = name == null ? 0 : builder.string(name);
            final var nested = children.length == 0 ? 0
                    : builder.offsets(Arrays.stream(children).mapToInt(part -> part.write(builder)).toArray());
            final var typed = type == null ? 0 : type.write(builder);
            var encoding = 0;
            if (dictionary) {
                builder.start(1);
                builder.i64(0, 1, 0);
                encoding = builder.end();
            }
            builder.start(7);
            builder.offset(0, label);
            builder.bool(1, true, false);
            builder.u8(2, code, 0);
            builder.offset(3, typed);
            builder.offset(4, encoding);
            builder.offset(5, nested);
            return builder.end();
        };
    }

    private static Part field(final String name, final int code, final Part type, final Part... children) {
        return field(name, code, type, false, children);
    }

    // A type table of no fields.
    private static Part empty() {
        return builder -> {
            builder.start(0);
            return builder.end();
        };
    }

    // An Int table.
    private static Part integer(final int bits, final boolean signed) {
        return builder -> {
            builder.start(2);
            builder.i32(0, bits, 0);
            builder.bool(1, signed, false);
            return builder.end();
        };
    }

    // A table of one 16-bit field, always written: a precision or a unit.
    private static Part short16(final int value) {
        return builder -> {
            builder.start(1);
            builder.i16(0, value, Integer.MIN_VALUE);
            return builder.end();
        };
    }

    // A table of one 32-bit field, always written: a byte width or a list size.
    private static Part int32(final int value) {
        return builder -> {
            builder.start(1);
            builder.i32(0, value, Integer.MIN_VALUE);
            return builder.end();
        };
    }

    private static Part time(final int unit, final int bits) {
        return builder -> {
            builder.start(2);
            builder.i16(0, unit, Integer.MIN_VALUE);
            builder.i32(1, bits, Integer.MIN_VALUE);
            return builder.end();
        };
    }

    private static Part zoned(final int unit, final String zone) {
        return builder -> {
            final var name = builder.string(zone);
            builder.start(2);
            builder.i16(0, unit, Integer.MIN_VALUE);
            builder.offset(1, name);
            return builder.end();
        };
    }

    private static Part decimal(final int precision, final int scale, final int bits) {
        return builder -> {
            builder.start(3);
            builder.i32(0, precision, Integer.MIN_VALUE);
            builder.i32(1, scale, Integer.MIN_VALUE);
            builder.i32(2, bits, 0);
            return builder.end();
        };
    }

    // The one field a crafted message of one field declares.
    private static Declared one(final int code, final Part type, final Part... children) {
        return ok(parse(schema(field("x", code, type, children)))).getFirst();
    }

    private static ErrorDetails fails(final Kind kind, final String message, final int code, final Part type,
            final Part... children) {
        final var error = failsWith(parse(schema(field("x", code, type, children))), kind);
        assertEquals(message, error.message());
        return error;
    }

    // A Utf8 field dictionary-encoded as id 7 with an Int index of bits, signed or not: is_signed is written only
    // when true, as pyarrow writes it.
    private static Part encoded(final String name, final int bits, final boolean signed) {
        return builder -> {
            final var label = builder.string(name);
            final var typed = empty().write(builder);
            builder.start(2);
            builder.i32(0, bits, 0);
            builder.bool(1, signed, false);
            final var index = builder.end();
            builder.start(2);
            builder.i64(0, 7, 0);
            builder.offset(1, index);
            final var encoding = builder.end();
            builder.start(7);
            builder.offset(0, label);
            builder.bool(1, true, false);
            builder.u8(2, Declared.UTF8, 0);
            builder.offset(3, typed);
            builder.offset(4, encoding);
            return builder.end();
        };
    }

    // A struct field nesting an int64 leaf depth levels down.
    private static Field nest(final int depth) {
        var field = Field.of("leaf", DataType.INT64);
        for (var i = 0; i < depth; i++) {
            field = Field.nested("s" + i, DataType.STRUCT, List.of(field));
        }
        return field;
    }

    @Test
    void testTheBytes() {
        assertEquals(REFERENCE, HexFormat.of().formatHex(ok(build(fields()))));
    }

    @Test
    void testTheMessageHeaderReadsBack() {
        final var flat = new Flat(ok(build(fields())));
        final var message = Messages.message(flat);
        assertEquals(Messages.SCHEMA, message.type());
        assertEquals(0, message.body());
        assertTrue(message.header() > 0);
    }

    @Test
    void testEveryCoreTypeRoundTrips() {
        final var declared = ok(parse(ok(build(fields()))));
        // An absent decimal precision and scale are written as 38 and 0.
        final var expected = fields().stream()
                .map(field -> field.name().equals("o") ? field.withDecimal(38, 0) : field).toList();
        assertEquals(expected.size(), declared.size());
        for (var i = 0; i < expected.size(); i++) {
            assertEquals(expected.get(i).json(), declared.get(i).field().json());
            assertEquals(declared.get(i).field().children(),
                    declared.get(i).children().stream().map(Declared::field).toList());
        }
        // The units and widths each type is written with.
        final int[][] written = {
                {Declared.INT, 8, -1}, {Declared.INT, 16, -1}, {Declared.INT, 32, -1}, {Declared.INT, 64, -1},
                {Declared.FLOAT, 32, -1}, {Declared.FLOAT, 64, -1}, {Declared.BOOL, 0, -1}, {Declared.UTF8, 0, -1},
                {Declared.BINARY, 0, -1}, {Declared.NULL, 0, -1}, {Declared.DATE, 0, Declared.DAY},
                {Declared.TIMESTAMP, 0, Declared.MICROSECOND}, {Declared.TIME, 64, Declared.MICROSECOND},
                {Declared.DECIMAL, 128, -1}, {Declared.DECIMAL, 128, -1}, {Declared.LIST, 0, -1},
                {Declared.STRUCT, 0, -1}, {Declared.MAP, 0, -1},
        };
        for (var i = 0; i < written.length; i++) {
            final var field = declared.get(i);
            assertEquals(written[i][0], field.code(), field.field().name());
            assertEquals(written[i][1], field.width(), field.field().name());
            assertEquals(written[i][2], field.unit(), field.field().name());
            assertEquals(field.code() == Declared.INT, field.signed(), field.field().name());
        }
    }

    @Test
    void testADecimalAbovePrecision38IsWrittenAs256Bits() {
        // A 128-bit Decimal cannot hold the precision.
        final var declared = ok(parse(ok(build(List.of(Field.decimal("wide", 39, 4), Field.decimal("max", 38, 0))))));
        assertEquals(256, declared.getFirst().width());
        assertEquals(39, declared.getFirst().field().precision());
        assertEquals(4, declared.getFirst().field().scale());
        assertEquals(128, declared.get(1).width());
    }

    @Test
    void testAListOrMapWithoutAChildIsInvalid() {
        for (final var type : List.of(DataType.LIST, DataType.MAP)) {
            final var error = failsWith(build(List.of(Field.of("bare", type))), Kind.INVALID);
            assertEquals("Nested " + type.label() + " field \"bare\" requires a child field describing its element",
                    error.message());
        }
        // Below the top level too.
        failsWith(build(List.of(Field.nested("s", DataType.STRUCT, List.of(Field.of("bare", DataType.LIST))))),
                Kind.INVALID);
    }

    @Test
    void testUnnamedFieldsAreNamedByPosition() {
        final var declared = ok(parse(schema(field(null, Declared.BOOL, empty()),
                field(null, Declared.STRUCT, empty(), field(null, Declared.UTF8, empty()),
                        field(null, Declared.UTF8, empty())))));
        assertEquals("col0", declared.getFirst().field().name());
        assertEquals("col1", declared.get(1).field().name());
        assertEquals(List.of("child0", "child1"),
                declared.get(1).field().children().stream().map(Field::name).toList());
    }

    @Test
    void testTheIntWidths() {
        final DataType[] signed = {DataType.INT8, DataType.INT16, DataType.INT32, DataType.INT64};
        // Unsigned ints widen as parquet reads them.
        final DataType[] unsigned = {DataType.INT16, DataType.INT32, DataType.INT64, DataType.DECIMAL};
        for (var i = 0; i < 4; i++) {
            final var bits = 8 << i;
            final var plain = one(Declared.INT, integer(bits, true));
            assertEquals(signed[i], plain.field().type());
            assertEquals(bits, plain.width());
            assertTrue(plain.signed());
            final var widened = one(Declared.INT, integer(bits, false));
            assertEquals(unsigned[i], widened.field().type());
            assertEquals(bits, widened.width());
            assertFalse(widened.signed());
        }
        final var large = one(Declared.INT, integer(64, false)).field();
        assertEquals(20, large.precision());
        assertEquals(0, large.scale());
        fails(Kind.CORRUPT, "Arrow int bitWidth 24", Declared.INT, integer(24, true));
        fails(Kind.CORRUPT, "Arrow int bitWidth 12", Declared.INT, integer(12, false));
        // No type table: a signed 32-bit int.
        assertEquals(DataType.INT32, one(Declared.INT, null).field().type());
    }

    @Test
    void testTheFloatPrecisions() {
        // A half float reads as FLOAT32.
        final var half = one(Declared.FLOAT, short16(0));
        assertEquals(DataType.FLOAT32, half.field().type());
        assertEquals(16, half.width());
        assertEquals(DataType.FLOAT32, one(Declared.FLOAT, short16(1)).field().type());
        assertEquals(DataType.FLOAT64, one(Declared.FLOAT, short16(2)).field().type());
        assertEquals(DataType.FLOAT64, one(Declared.FLOAT, null).field().type());
        fails(Kind.CORRUPT, "Arrow float precision 3", Declared.FLOAT, short16(3));
        fails(Kind.CORRUPT, "Arrow float precision -1", Declared.FLOAT, short16(-1));
    }

    @Test
    void testTheScalarTypes() {
        assertEquals(DataType.NULL, one(Declared.NULL, empty()).field().type());
        assertEquals(DataType.BOOLEAN, one(Declared.BOOL, empty()).field().type());
        assertEquals(DataType.STRING, one(Declared.UTF8, empty()).field().type());
        assertEquals(DataType.BINARY, one(Declared.BINARY, empty()).field().type());
        // The large and fixed-size forms.
        assertEquals(DataType.STRING, one(Declared.LARGE_UTF8, empty()).field().type());
        assertEquals(DataType.BINARY, one(Declared.LARGE_BINARY, empty()).field().type());
        final var fixed = one(Declared.FIXED_BINARY, int32(12));
        assertEquals(DataType.BINARY, fixed.field().type());
        assertEquals(12, fixed.width());
        fails(Kind.CORRUPT, "Arrow fixed-size binary byteWidth -1", Declared.FIXED_BINARY, int32(-1));
    }

    @Test
    void testTheDecimals() {
        final var declared = one(Declared.DECIMAL, decimal(10, 2, 256));
        assertEquals(10, declared.field().precision());
        assertEquals(2, declared.field().scale());
        assertEquals(256, declared.width());
        assertEquals(128, one(Declared.DECIMAL, decimal(76, 76, 0)).width());
        final var bare = one(Declared.DECIMAL, null);
        assertEquals(38, bare.field().precision());
        assertEquals(0, bare.field().scale());
        assertEquals(128, bare.width());
        fails(Kind.CORRUPT, "Invalid decimal(77,0)", Declared.DECIMAL, decimal(77, 0, 0));
        fails(Kind.CORRUPT, "Invalid decimal(5,6)", Declared.DECIMAL, decimal(5, 6, 0));
        fails(Kind.CORRUPT, "Invalid decimal(0,0)", Declared.DECIMAL, decimal(0, 0, 0));
        fails(Kind.CORRUPT, "Invalid decimal(5,-1)", Declared.DECIMAL, decimal(5, -1, 0));
    }

    @Test
    void testADecimalBitWidthMustBeArrows() {
        // Arrow allows only 32, 64, 128 and 256 bits.
        for (final var bits : List.of(32, 64, 128, 256)) {
            assertEquals(bits, one(Declared.DECIMAL, decimal(5, 2, bits)).width());
        }
        for (final var bits : List.of(8, 96, 512, -128, 7)) {
            fails(Kind.CORRUPT, "Arrow decimal field x bitWidth " + bits, Declared.DECIMAL, decimal(5, 2, bits));
        }
    }

    @Test
    void testTheDateUnits() {
        assertEquals(Declared.DAY, one(Declared.DATE, short16(0)).unit());
        assertEquals(Declared.MILLISECOND, one(Declared.DATE, short16(1)).unit());
        // A missing unit is read by the buffer's width, as some reference files omit DAY.
        final var missing = one(Declared.DATE, empty());
        assertEquals(DataType.DATE, missing.field().type());
        assertEquals(-1, missing.unit());
        assertEquals(-1, one(Declared.DATE, null).unit());
    }

    @Test
    void testTheTimeUnits() {
        final int[] bits = {32, 32, 64, 64};
        for (var unit = 0; unit < 4; unit++) {
            final var declared = one(Declared.TIME, time(unit, bits[unit]));
            assertEquals(DataType.TIME, declared.field().type());
            assertEquals(unit, declared.unit());
            assertEquals(bits[unit], declared.width());
            final var wrong = 96 - bits[unit];
            fails(Kind.CORRUPT, "Arrow time unit " + unit + " with bitWidth " + wrong, Declared.TIME,
                    time(unit, wrong));
        }
        // No type table: MILLISECOND in 32 bits.
        final var bare = one(Declared.TIME, null);
        assertEquals(Declared.MILLISECOND, bare.unit());
        assertEquals(32, bare.width());
    }

    @Test
    void testTheTimestampUnits() {
        for (var unit = 0; unit < 4; unit++) {
            final var declared = one(Declared.TIMESTAMP, short16(unit));
            assertEquals(DataType.TIMESTAMP, declared.field().type());
            assertEquals(unit, declared.unit());
        }
        // No unit sets a fractional-seconds precision on the field.
        assertEquals(Arrays.asList(null, null, null, null), IntStream.range(0, 4)
                .mapToObj(unit -> one(Declared.TIMESTAMP, short16(unit)).field().precision()).toList());
        // The zone is dropped; the value is the UTC instant.
        final var zoned = one(Declared.TIMESTAMP, zoned(Declared.NANOSECOND, "Europe/Paris"));
        assertEquals(DataType.TIMESTAMP, zoned.field().type());
        assertEquals(Declared.NANOSECOND, zoned.unit());
        assertEquals(Declared.SECOND, one(Declared.TIMESTAMP, empty()).unit());
        assertEquals(Declared.SECOND, one(Declared.TIMESTAMP, null).unit());
    }

    @Test
    void testTheNestedTypes() {
        final var item = field("item", Declared.INT, integer(32, true));
        final var list = one(Declared.LIST, empty(), item);
        assertEquals(DataType.LIST, list.field().type());
        assertEquals(DataType.INT32, list.field().children().getFirst().type());
        assertEquals(DataType.INT32, list.children().getFirst().field().type());
        // LargeList and FixedSizeList read as LIST.
        assertEquals(DataType.LIST, one(Declared.LARGE_LIST, empty(), item).field().type());
        final var fixed = one(Declared.FIXED_LIST, int32(3), item);
        assertEquals(DataType.LIST, fixed.field().type());
        assertEquals(3, fixed.width());
        fails(Kind.CORRUPT, "Arrow fixed-size list listSize -2", Declared.FIXED_LIST, int32(-2), item);
        final var struct = one(Declared.STRUCT, empty(), item, field("y", Declared.UTF8, empty()));
        assertEquals(List.of("item", "y"), struct.field().children().stream().map(Field::name).toList());
        final var entries = field("entries", Declared.STRUCT, empty(), field("key", Declared.UTF8, empty()), item);
        final var map = one(Declared.MAP, empty(), entries);
        assertEquals(DataType.MAP, map.field().type());
        assertEquals(DataType.STRUCT, map.field().children().getFirst().type());
    }

    @Test
    void testAMisshapedListOrMapIsCorrupt() {
        final var item = field("item", Declared.INT, integer(32, true));
        fails(Kind.CORRUPT, "Arrow list field x has 2 children", Declared.LIST, empty(), item, item);
        fails(Kind.CORRUPT, "Arrow list field x has 0 children", Declared.LIST, empty());
        fails(Kind.CORRUPT, "Arrow list field x has 0 children", Declared.LARGE_LIST, empty());
        fails(Kind.CORRUPT, "Arrow list field x has 2 children", Declared.FIXED_LIST, int32(1), item, item);
        fails(Kind.CORRUPT, "Arrow map field x has 0 children", Declared.MAP, empty());
        fails(Kind.CORRUPT, "Arrow map field x has 2 children", Declared.MAP, empty(), item, item);
        // One entries child, but not of two.
        fails(Kind.CORRUPT, "Arrow map field x has 1 children", Declared.MAP, empty(),
                field("entries", Declared.STRUCT, empty(), item));
    }

    @Test
    void testTheUnsupportedTypeCodes() {
        // Union, Duration, RunEndEncoded and the view types.
        for (final var code : new int[]{14, 18, 22, 23, 24, 25, 26}) {
            fails(Kind.UNSUPPORTED, "Arrow type code " + code + " unsupported", code, empty());
        }
    }

    /**
     * An interval is month_day_nano, written as the reference bytes for it.
     */
    @Test
    void testAnIntervalIsMonthDayNano() {
        final var fields = List.of(field("v", DataType.INTERVAL, true));
        assertEquals("1400000000000e000c000a0009000400000000000e00000014000000000104000c00080000000400000000000c00"
                + "00000400000001000000180000000000120012000c000b000a000400000000000000120000001400000000000b011400"
                + "0000000006000800060006000000000002000100000076000000", HexFormat.of().formatHex(ok(build(fields))));
        final var declared = ok(parse(ok(build(fields)))).getFirst();
        assertEquals(Declared.INTERVAL, declared.code());
        assertEquals(fields.getFirst().json(), declared.field().json());
        assertEquals(DataType.INTERVAL, one(Declared.INTERVAL, short16(Declared.MONTH_DAY_NANO)).field().type());
    }

    /**
     * The other interval units are UNSUPPORTED.
     */
    @Test
    void testAnIntervalOfAnotherUnitIsUnsupported() {
        fails(Kind.UNSUPPORTED, "Arrow interval unit 0 is not supported; MONTH_DAY_NANO is", Declared.INTERVAL,
                empty());
        fails(Kind.UNSUPPORTED, "Arrow interval unit 1 is not supported; MONTH_DAY_NANO is", Declared.INTERVAL,
                short16(1));
    }

    @Test
    void testAnInvalidTypeCodeIsCorrupt() {
        for (final var code : new int[]{0, 27, 255}) {
            fails(Kind.CORRUPT, "Invalid Arrow type code " + code, code, empty());
        }
    }

    @Test
    void testADictionaryEncodedFieldReadsAsItsValueType() {
        final var plain = ok(parse(schema(field("tags", Declared.UTF8, empty(), true)))).getFirst();
        assertEquals(DataType.STRING, plain.field().type());
        assertEquals(new Declared.Encoding(1, 32, true), plain.encoding());
        final var unsigned = ok(parse(schema(encoded("tags", 8, false)))).getFirst();
        assertEquals(new Declared.Encoding(7, 8, false), unsigned.encoding());
        assertNull(ok(parse(schema(field("x", Declared.BOOL, empty())))).getFirst().encoding());
    }

    @Test
    void testADictionaryIndexOfAnotherWidthIsCorrupt() {
        final var error = failsWith(parse(schema(encoded("tags", 12, true))), Kind.CORRUPT);
        assertEquals("Arrow column tags has dictionary index width 12", error.message());
    }

    @Test
    void testBigEndianDataIsUnsupported() {
        final var error = failsWith(parse(schema(true, field("x", Declared.BOOL, empty()))), Kind.UNSUPPORTED);
        assertEquals("Big-endian Arrow data is not supported", error.message());
    }

    @Test
    void testTheDepthCap() {
        // The top-level field is at depth 1, so 99 struct levels above the leaf are the most that read.
        final var deepest = ok(parse(ok(build(List.of(nest(Limits.DEPTH - 1))))));
        assertEquals("s98", deepest.getFirst().field().name());
        final var error = failsWith(parse(ok(build(List.of(nest(Limits.DEPTH))))), Kind.CORRUPT);
        assertEquals("Arrow schema nesting exceeds depth 100", error.message());
        failsWith(parse(ok(build(List.of(nest(Limits.DEPTH + 30))))), Kind.CORRUPT);
        assertEquals("s4", ok(parse(ok(build(List.of(nest(5)))))).getFirst().field().name());
    }

    @Test
    void testTheFieldCap() {
        // One field table referenced past the cap, which counts every field, children included.
        final var builder = new Builder();
        final var name = builder.string("x");
        builder.start(3);
        builder.offset(0, name);
        builder.u8(2, Declared.NULL, 0);
        final var field = builder.end();
        final var tails = new int[Limits.FIELDS + 1];
        Arrays.fill(tails, field);
        final var vector = builder.offsets(tails);
        builder.start(2);
        builder.offset(1, vector);
        final var table = builder.end();
        builder.start(5);
        builder.u8(1, Messages.SCHEMA, 0);
        builder.offset(2, table);
        final var error = failsWith(parse(builder.finish(builder.end())), Kind.CORRUPT);
        assertEquals("Arrow schema declares more than 1048576 fields", error.message());
    }

    @Test
    void testAFieldOutsideTheMessageIsCorrupt() {
        final var bytes = ok(build(List.of(Field.of("a", DataType.INT64))));
        failsWith(parse(Arrays.copyOf(bytes, bytes.length - 12)), Kind.CORRUPT);
    }

    // A part of a crafted FlatBuffer: writes itself and returns its tail.
    private interface Part {
        int write(Builder builder);
    }
}
