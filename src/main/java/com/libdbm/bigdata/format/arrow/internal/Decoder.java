package com.libdbm.bigdata.format.arrow.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.internal.Access;
import com.libdbm.bigdata.core.internal.Encodings;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.arrow.internal.Messages.Node;
import com.libdbm.bigdata.format.arrow.internal.Messages.Slice;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.core.internal.Calendar.DAY;

/**
 * Builds core columns from a record batch's Arrow buffers. A fixed-width buffer is copied into its column's primitive
 * array without boxing. Every buffer shorter than its node needs is CORRUPT, so a corrupt batch never reads a
 * neighbouring buffer's bytes as its values.
 *
 * <p>Types core has no exact form for are widened: an unsigned int to the next signed width, a uint64 to
 * DECIMAL(20,0), a half float to FLOAT32, a LargeUtf8 or LargeBinary to STRING or BINARY, a FixedSizeBinary to
 * BINARY. A column is nullable when its field is or its node has nulls; a node of more values, or a variable-width
 * column of more bytes, than a Java array holds is LIMIT. A date or timestamp past 100,000,000 days either side of
 * 1970 (the range of an ECMAScript {@code Date}) is CORRUPT naming its column, as the Parquet and Avro readers refuse
 * one.
 */
public final class Decoder {

    // The most values a Java array holds, as parquet's reader has it.
    private static final long LONGEST = Limits.ARRAY;

    private static final BigInteger UNSIGNED = BigInteger.ONE.shiftLeft(64);

    // The most seconds whose microseconds fit in 64 bits: 2^63 / 10^6.
    private static final long SECONDS = 9_223_372_036_854L;

    // The most days, milliseconds and microseconds either side of 1970 a date or timestamp may be: the range of an
    // ECMAScript Date.
    private static final long DAYS = 100_000_000L;
    private static final long MILLIS = DAYS * 86_400_000L;
    private static final long MICROS = MILLIS * 1_000L;

    // The milliseconds in a day.
    private static final long DAY_MILLIS = 86_400_000L;

    // The largest unscaled value a primitive decimal column holds: 18 digits.
    private static final long EIGHTEEN = 999_999_999_999_999_999L;

    private Decoder() {
    }

    /**
     * The column of {@code declared} from its node and buffers.
     *
     * <p>Each slice must lie within {@code body}; the reader checks that before decoding.
     *
     * @param declared the parsed field
     * @param node     the field's node
     * @param slices   the field's buffers, validity first
     * @param body     the record batch's body
     * @return the column
     * @throws Malformed                CORRUPT for a buffer shorter than the node needs, nulls without a validity buffer, an offset
     *                                  outside the data buffer, invalid UTF-8, a time outside a day or seconds past a 64-bit count of
     *                                  microseconds; LIMIT for a node of more values, or more bytes, than a column holds
     * @throws IllegalArgumentException for a LIST, MAP or STRUCT field, which {@link #tree} decodes
     */
    public static Column column(final Declared declared, final Node node, final List<Slice> slices,
            final byte[] body) {
        final var field = declared.field();
        final var name = field.name();
        if (node.length() > LONGEST) {
            throw new Malformed(new ErrorDetails(Kind.LIMIT, "Arrow column \"" + name + "\" holds " + node.length()
                    + " values, more than a column can hold"));
        }
        final var rows = (int) node.length();
        // The Null type carries no buffers.
        if (declared.code() == Declared.NULL) {
            return Malformed.unwrap(ListColumn.of(name, DataType.NULL, Collections.nCopies(rows, null), true));
        }
        final var bitmap = bitmap(body, slices.getFirst(), node, rows, field.nullable());
        final var access = Internals.access();
        return switch (declared.code()) {
            case Declared.INT -> integers(declared, rows, view(body, slices.get(1), rows, declared.width() / 8),
                    bitmap, access);
            case Declared.FLOAT -> floats(declared, rows, view(body, slices.get(1), rows, declared.width() / 8),
                    bitmap, access);
            case Declared.BOOL -> {
                final var bytes = (rows + 7) >> 3;
                need(slices.get(1), bytes, 1);
                final var bits = new byte[bytes];
                System.arraycopy(body, (int) slices.get(1).offset(), bits, 0, bytes);
                // A null row's value bit is clear, as is every bit past the last row.
                for (var i = 0; i < bytes; i++) {
                    bits[i] &= (byte) ~(bitmap == null ? 0 : bitmap[i]);
                }
                trim(bits, rows);
                yield access.booleans(name, rows, bits, bitmap);
            }
            case Declared.UTF8, Declared.BINARY, Declared.LARGE_UTF8,
                    Declared.LARGE_BINARY -> variable(declared, rows, body, slices, bitmap, access);
            case Declared.FIXED_BINARY -> {
                // A FixedSizeBinary reads as BINARY, each value its byteWidth bytes; one of the arrow.uuid extension
                // type as a UUID, its buffer copied whole.
                final var width = declared.width();
                need(slices.get(1), rows, width);
                final var offset = (int) slices.get(1).offset();
                if (declared.field().type() == DataType.UUID) {
                    yield access.fixed(name, DataType.UUID, width, Arrays.copyOfRange(body, offset,
                            offset + rows * width), bitmap);
                }
                final var out = new ArrayList<byte[]>(rows);
                for (var i = 0; i < rows; i++) {
                    out.add(bitmap != null && missing(bitmap, i) ? null
                            : Arrays.copyOfRange(body, offset + i * width, offset + (i + 1) * width));
                }
                yield Malformed.unwrap(ListColumn.of(name, DataType.BINARY, out, bitmap != null));
            }
            case Declared.DATE -> dates(declared, rows, body, slices.get(1), bitmap, access);
            case Declared.TIME -> times(declared, rows, body, slices.get(1), bitmap, access);
            case Declared.INTERVAL -> intervals(declared, rows, view(body, slices.get(1), rows, 16), bitmap);
            case Declared.TIMESTAMP -> timestamps(declared, rows, view(body, slices.get(1), rows, 8), bitmap, access);
            case Declared.DECIMAL -> decimals(declared, rows, body, slices.get(1), bitmap, access);
            default -> throw new IllegalArgumentException("Arrow type code " + declared.code()
                    + " is not a leaf: decode it with tree");
        };
    }

    /**
     * The column of {@code declared} and its children, walked depth first from {@code position}, which moves past
     * every node and buffer of the subtree. A leaf is decoded by {@link #column}; a LIST,
     * MAP or STRUCT gathers its child columns' values into {@code List}s and {@code LinkedHashMap}s, as parquet's
     * reader gives them. A dictionary-encoded field's indices are decoded, each replaced by its value in
     * {@code dictionaries}.
     *
     * <p>The nodes and slices must hold what {@link #skip} counts for the field, and each slice must lie within
     * {@code body}; the reader checks both before decoding.
     *
     * @param declared     the parsed field
     * @param nodes        the record batch's nodes
     * @param slices       the record batch's buffers
     * @param body         the record batch's body
     * @param position     where the field's first node and buffer are; moved past the field
     * @param dictionaries the values of each dictionary by its id
     * @return the column
     * @throws Malformed CORRUPT as {@link #column}, and for list offsets outside the child's values, a fixed-size
     *                   list or struct member with fewer values than its rows need, a map entry that is not a struct, a dictionary
     *                   no batch gave or an index outside its dictionary; LIMIT as {@link #column}
     */
    public static Column tree(final Declared declared, final List<Node> nodes, final List<Slice> slices,
            final byte[] body, final Position position, final Map<Long, Column> dictionaries) {
        if (declared.encoding() != null) {
            return dictionary(declared, nodes, slices, body, position, dictionaries);
        }
        final var node = nodes.get(position.next());
        final var count = buffers(declared);
        final var at = position.take(count);
        final var mine = slices.subList(at, at + count);
        final var code = declared.code();
        if (code != Declared.LIST && code != Declared.LARGE_LIST && code != Declared.FIXED_LIST
                && code != Declared.MAP && code != Declared.STRUCT) {
            return column(declared, node, mine, body);
        }
        final var field = declared.field();
        final var name = field.name();
        if (node.length() > LONGEST) {
            throw new Malformed(new ErrorDetails(Kind.LIMIT, "Arrow column \"" + name + "\" holds " + node.length()
                    + " values, more than a column can hold"));
        }
        final var rows = (int) node.length();
        final var bitmap = bitmap(body, mine.getFirst(), node, rows, field.nullable());
        final var out = new ArrayList<Object>(rows);
        if (code == Declared.STRUCT) {
            final var members = new ArrayList<List<Object>>();
            for (final var child : declared.children()) {
                final var values = tree(child, nodes, slices, body, position, dictionaries).values();
                if (values.size() < rows) {
                    throw Malformed.corrupt("Arrow " + name + ": member " + child.field().name() + " holds "
                            + values.size() + " values for " + rows + " rows");
                }
                members.add(values);
            }
            for (var i = 0; i < rows; i++) {
                if (bitmap != null && missing(bitmap, i)) {
                    out.add(null);
                    continue;
                }
                final var record = new LinkedHashMap<String, Object>();
                for (var j = 0; j < members.size(); j++) {
                    record.put(declared.children().get(j).field().name(), members.get(j).get(i));
                }
                out.add(Collections.unmodifiableMap(record));
            }
            return Malformed.unwrap(ListColumn.of(name, DataType.STRUCT, out, bitmap != null));
        }
        final var items = tree(declared.children().getFirst(), nodes, slices, body, position, dictionaries).values();
        if (code == Declared.FIXED_LIST) {
            // A FixedSizeList reads as LIST, each row its listSize values, with no offsets.
            final long size = declared.width();
            if (items.size() < rows * size) {
                throw Malformed.corrupt("Arrow " + name + ": a fixed-size list of " + rows + " rows of " + size
                        + " needs " + rows * size + " values, has " + items.size());
            }
            for (var i = 0; i < rows; i++) {
                out.add(bitmap != null && missing(bitmap, i) ? null
                        : Collections.unmodifiableList(new ArrayList<>(items.subList((int) (i * size),
                                (int) ((i + 1) * size)))));
            }
            return Malformed.unwrap(ListColumn.of(name, DataType.LIST, out, bitmap != null));
        }
        // A LargeList reads as LIST through 64-bit offsets.
        final var wide = code == Declared.LARGE_LIST;
        final var size = wide ? 8 : 4;
        final var positions = mine.get(1);
        if (positions.length() < (rows + 1L) * size) {
            throw Malformed.corrupt("Arrow " + name + ": offsets buffer too short");
        }
        final var offsets = ByteBuffer.wrap(body, (int) positions.offset(), (rows + 1) * size).slice()
                .order(ByteOrder.LITTLE_ENDIAN);
        for (var i = 0; i < rows; i++) {
            if (bitmap != null && missing(bitmap, i)) {
                out.add(null);
                continue;
            }
            final var start = offset(offsets, wide, i);
            final var end = offset(offsets, wide, i + 1);
            if (start < 0 || end < start || end > items.size()) {
                throw Malformed.corrupt("Arrow " + name + ": invalid list offsets [" + start + ", " + end + ")");
            }
            final var slice = items.subList((int) start, (int) end);
            out.add(code == Declared.MAP ? map(declared, slice) : Collections.unmodifiableList(new ArrayList<>(slice)));
        }
        return Malformed.unwrap(ListColumn.of(name, field.type(), out, bitmap != null));
    }

    /**
     * Moves {@code position} past {@code declared}'s subtree without decoding it, so an unprojected column's
     * buffers are never read. It passes exactly the nodes and buffers {@link #tree} would.
     *
     * @param declared the parsed field
     * @param position moved past the field's nodes and buffers
     */
    public static void skip(final Declared declared, final Position position) {
        position.next();
        // A dictionary-encoded field's batch holds its indices: validity and data.
        if (declared.encoding() != null) {
            position.take(2);
            return;
        }
        position.take(buffers(declared));
        final var code = declared.code();
        if (code == Declared.LIST || code == Declared.LARGE_LIST || code == Declared.FIXED_LIST
                || code == Declared.MAP) {
            skip(declared.children().getFirst(), position);
        } else if (code == Declared.STRUCT) {
            for (final var child : declared.children()) {
                skip(child, position);
            }
        }
    }

    // The dictionary-encoded field's column: its indices, integers of the encoding's width read as an Int is read
    // (so an unsigned index is its unsigned value), each replaced by its value in
    // the dictionary of the encoding's id. A null index is a null value.
    private static Column dictionary(final Declared declared, final List<Node> nodes, final List<Slice> slices,
            final byte[] body, final Position position, final Map<Long, Column> dictionaries) {
        final var field = declared.field();
        final var name = field.name();
        final var encoding = declared.encoding();
        // The index field's type is not read: the width and sign decide the column.
        final var index = new Declared(Field.of(name, DataType.INT64, true), Declared.INT, encoding.width(), -1,
                encoding.signed(), List.of());
        final var node = nodes.get(position.next());
        final var at = position.take(2);
        final var indices = column(index, node, slices.subList(at, at + 2), body).values();
        final var values = dictionaries.get(encoding.id());
        if (values == null) {
            throw Malformed.corrupt("Arrow column " + name + " uses dictionary " + encoding.id()
                    + ", which no dictionary batch before it gave");
        }
        final var entries = values.values();
        final var out = new ArrayList<Object>(indices.size());
        var nulls = false;
        for (final var item : indices) {
            if (item == null) {
                out.add(null);
                nulls = true;
                continue;
            }
            // A uint64 index reads as a BigInteger, one past a long outside every dictionary.
            final var number = item instanceof BigInteger big ? (big.bitLength() < 64 ? big.longValue() : -1)
                    : ((Number) item).longValue();
            if (number < 0 || number >= entries.size()) {
                throw Malformed.corrupt("Arrow column " + name + ": dictionary index " + item + " outside its "
                        + entries.size() + " values");
            }
            out.add(entries.get((int) number));
        }
        return Malformed.unwrap(Column.of(field.withNullable(field.nullable() || nulls), out));
    }

    // The buffers one node of the field has, its children's apart, by the Arrow form. None for
    // Null; validity only for a Struct and a FixedSizeList; validity and data for a fixed-width value; validity and
    // offsets for a List, LargeList or Map; validity, offsets and data for a variable-width value.
    private static int buffers(final Declared declared) {
        return switch (declared.code()) {
            case Declared.NULL -> 0;
            case Declared.STRUCT, Declared.FIXED_LIST -> 1;
            case Declared.UTF8, Declared.BINARY, Declared.LARGE_UTF8, Declared.LARGE_BINARY -> 3;
            default -> 2;
        };
    }

    // A map row from its entries, each a struct of a key and a value. A later duplicate key wins.
    private static Map<Object, Object> map(final Declared declared, final List<Object> entries) {
        final var pair = declared.children().getFirst().children();
        final var key = pair.getFirst().field().name();
        final var value = pair.get(1).field().name();
        final var out = new LinkedHashMap<Object, Object>();
        for (final var entry : entries) {
            if (!(entry instanceof Map<?, ?> fields)) {
                throw Malformed.corrupt("Arrow " + declared.field().name() + ": a map entry is not a key and value "
                        + "struct");
            }
            out.put(fields.get(key), fields.get(value));
        }
        return Collections.unmodifiableMap(out);
    }

    // A Utf8 or Binary column from its offsets and data buffers; a LargeUtf8 or LargeBinary from 64-bit
    // offsets. Each valid row's range must lie within the data buffer; a null row's range is not read.
    private static Column variable(final Declared declared, final int rows, final byte[] body,
            final List<Slice> slices, final byte[] bitmap, final Access access) {
        final var name = declared.field().name();
        final var wide = declared.code() == Declared.LARGE_UTF8 || declared.code() == Declared.LARGE_BINARY;
        final var size = wide ? 8 : 4;
        final var positions = slices.get(1);
        final var data = slices.get(2);
        if (positions.length() < (rows + 1L) * size) {
            throw Malformed.corrupt("Arrow " + name + ": offsets buffer too short");
        }
        final var offsets = ByteBuffer.wrap(body, (int) positions.offset(), (rows + 1) * size).slice()
                .order(ByteOrder.LITTLE_ENDIAN);
        var total = 0L;
        for (var i = 0; i < rows; i++) {
            if (bitmap != null && missing(bitmap, i)) {
                continue;
            }
            final var start = offset(offsets, wide, i);
            final var end = offset(offsets, wide, i + 1);
            if (start < 0 || end < start || end > data.length()) {
                throw Malformed.corrupt("Arrow " + name + ": invalid byte offsets [" + start + ", " + end + ")");
            }
            total += end - start;
        }
        // Ranges may overlap, so the values together can exceed what an array holds.
        if (total > LONGEST) {
            throw new Malformed(new ErrorDetails(Kind.LIMIT, "Arrow column \"" + name + "\" holds " + total
                    + " bytes, more than a column can hold"));
        }
        final var base = (int) data.offset();
        if (declared.field().type() != DataType.STRING) {
            final var values = new ArrayList<byte[]>(rows);
            for (var i = 0; i < rows; i++) {
                values.add(bitmap != null && missing(bitmap, i) ? null : Arrays.copyOfRange(body,
                        base + (int) offset(offsets, wide, i), base + (int) offset(offsets, wide, i + 1)));
            }
            return Malformed.unwrap(ListColumn.of(name, DataType.BINARY, values, bitmap != null));
        }
        // The valid rows' bytes end to end, a null row empty.
        final var bytes = new byte[(int) total];
        final var ends = new int[rows + 1];
        var at = 0;
        for (var i = 0; i < rows; i++) {
            if (bitmap == null || !missing(bitmap, i)) {
                final var start = base + (int) offset(offsets, wide, i);
                final var end = base + (int) offset(offsets, wide, i + 1);
                if (!Encodings.valid(body, start, end)) {
                    throw Malformed.corrupt("Invalid UTF-8 in an Arrow string");
                }
                System.arraycopy(body, start, bytes, at, end - start);
                at += end - start;
            }
            ends[i + 1] = at;
        }
        return access.strings(name, ends, bytes, bitmap);
    }

    // A date32 (days) or date64 (milliseconds, read as its day, the time of day dropped) by the declared unit, within
    // the range of an ECMAScript Date. A date with no unit (some writers omit DAY) is read by the values' width: 8-byte
    // values when the buffer holds them (the schema's default, MILLISECOND, which pyarrow omits and whose buffer may be
    // longer than its rows need), 4-byte otherwise (a DAY buffer written to its exact length). The days are the
    // column's integers, as a date column holds them.
    private static Column dates(final Declared declared, final int rows, final byte[] body, final Slice data,
            final byte[] bitmap, final Access access) {
        final var unit = declared.unit();
        final var wide = unit < 0 ? rows > 0 && data.length() >= rows * 8L : unit == Declared.MILLISECOND;
        final var view = view(body, data, rows, wide ? 8 : 4);
        final var name = declared.field().name();
        final var out = new long[rows];
        for (var i = 0; i < rows; i++) {
            if (bitmap != null && missing(bitmap, i)) {
                continue;
            }
            if (wide) {
                final var millis = view.getLong(i * 8);
                if (millis > MILLIS || millis < -MILLIS) {
                    // Milliseconds past the range are named by the first microsecond past it.
                    throw outside(name, MICROS + 1);
                }
                out[i] = Math.floorDiv(millis, DAY_MILLIS);
            } else {
                final var days = view.getInt(i * 4);
                if (days > DAYS || days < -DAYS) {
                    throw Malformed.corrupt("Arrow column " + name + ": date " + days
                            + " days from 1970-01-01 is outside the representable range");
                }
                out[i] = days;
            }
        }
        return access.primitives(name, DataType.DATE, out, bitmap);
    }

    // A time32 (SECOND, MILLISECOND) or time64 (MICROSECOND, NANOSECOND) as microseconds since midnight, nanoseconds
    // truncated toward zero, as the column's integers; a value outside a day is CORRUPT.
    private static Column times(final Declared declared, final int rows, final byte[] body, final Slice data,
            final byte[] bitmap, final Access access) {
        final var unit = declared.unit();
        final var wide = unit >= Declared.MICROSECOND;
        final var view = view(body, data, rows, wide ? 8 : 4);
        final var out = new long[rows];
        for (var i = 0; i < rows; i++) {
            if (bitmap != null && missing(bitmap, i)) {
                continue;
            }
            final var raw = wide ? view.getLong(i * 8) : view.getInt(i * 4);
            final var micros = switch (unit) {
                case Declared.SECOND -> raw * 1_000_000;
                case Declared.MILLISECOND -> raw * 1_000;
                case Declared.NANOSECOND -> raw / 1_000;
                default -> raw;
            };
            // The raw value too: a negative nanosecond count above -1,000 divides to 0.
            if (raw < 0 || micros >= DAY) {
                throw Malformed.corrupt("Arrow time value " + raw + " is outside a day");
            }
            out[i] = micros;
        }
        return access.primitives(declared.field().name(), DataType.TIME, out, bitmap);
    }

    // A month_day_nano as an interval: 32-bit months and days, and 64-bit nanoseconds as micros truncated toward
    // zero.
    private static Column intervals(final Declared declared, final int rows, final ByteBuffer data,
            final byte[] bitmap) {
        final var out = new ArrayList<Interval>(rows);
        for (var i = 0; i < rows; i++) {
            out.add(bitmap != null && missing(bitmap, i) ? null : new Interval(data.getInt(i * 16),
                    data.getInt(i * 16 + 4), data.getLong(i * 16 + 8) / 1_000));
        }
        return Malformed.unwrap(ListColumn.of(declared.field().name(), DataType.INTERVAL, out, bitmap != null));
    }

    // A timestamp of any unit as the UTC instant, nanoseconds truncated toward zero, within the range of an ECMAScript
    // Date: past it, CORRUPT naming the column (seconds past a 64-bit count of microseconds have their own message).
    // The microseconds are the column's integers.
    private static Column timestamps(final Declared declared, final int rows, final ByteBuffer data,
            final byte[] bitmap, final Access access) {
        final var name = declared.field().name();
        final var out = new long[rows];
        for (var i = 0; i < rows; i++) {
            if (bitmap != null && missing(bitmap, i)) {
                continue;
            }
            final var raw = data.getLong(i * 8);
            final var micros = switch (declared.unit()) {
                case Declared.SECOND -> seconds(name, raw);
                // Milliseconds past the range are named by the first microsecond past it.
                case Declared.MILLISECOND -> raw > MILLIS || raw < -MILLIS ? MICROS + 1 : raw * 1_000;
                case Declared.NANOSECOND -> raw / 1_000;
                default -> raw;
            };
            if (micros > MICROS || micros < -MICROS) {
                throw outside(name, micros);
            }
            out[i] = micros;
        }
        return access.primitives(name, DataType.TIMESTAMP, out, bitmap);
    }

    // Seconds as microseconds, which must fit in 64 bits.
    private static long seconds(final String name, final long seconds) {
        if (seconds > SECONDS || seconds < -SECONDS) {
            throw Malformed.corrupt("Arrow column " + name + ": Arrow timestamp of " + seconds
                    + " seconds is out of range");
        }
        return seconds * 1_000_000;
    }

    // A timestamp of micros microseconds past the range of an ECMAScript Date, in column name.
    private static Malformed outside(final String name, final long micros) {
        return Malformed.corrupt("Arrow column " + name + ": timestamp " + micros
                + " microseconds from 1970-01-01 is outside the representable range");
    }

    // Unscaled decimals of the declared bit width (128 by default, 32, 64 or 256), little-endian two's complement.
    // A decimal of at most 18 digits is its unscaled longs, as a decimal column of that precision holds it, when
    // every value fits 18 digits.
    private static Column decimals(final Declared declared, final int rows, final byte[] body, final Slice data,
            final byte[] bitmap, final Access access) {
        final var name = declared.field().name();
        // The width is 32, 64, 128 or 256 bits, checked when the schema is read.
        final var width = declared.width() / 8;
        need(data, rows, width);
        final var offset = (int) data.offset();
        final var precision = declared.field().precision();
        if ((precision == null ? 38 : precision) <= 18 && width <= 16) {
            final var view = ByteBuffer.wrap(body, offset, rows * width).slice().order(ByteOrder.LITTLE_ENDIAN);
            final var out = new long[rows];
            var fits = true;
            for (var i = 0; i < rows && fits; i++) {
                if (bitmap != null && missing(bitmap, i)) {
                    continue;
                }
                final long value = width == 4 ? view.getInt(i * 4) : view.getLong(i * width);
                // The high half of a 16-byte value only extends the sign.
                fits = value >= -EIGHTEEN && value <= EIGHTEEN
                        && (width != 16 || view.getLong(i * 16 + 8) == (value < 0 ? -1 : 0));
                out[i] = value;
            }
            if (fits) {
                return access.primitives(name, DataType.DECIMAL, out, bitmap);
            }
        }
        final var out = new ArrayList<BigInteger>(rows);
        for (var i = 0; i < rows; i++) {
            out.add(bitmap != null && missing(bitmap, i) ? null
                    : Conversions.integer(Arrays.copyOfRange(body, offset + i * width, offset + (i + 1) * width),
                            true));
        }
        return Malformed.unwrap(ListColumn.of(name, DataType.DECIMAL, out, bitmap != null));
    }

    private static long offset(final ByteBuffer offsets, final boolean wide, final int index) {
        return wide ? offsets.getLong(index * 8) : offsets.getInt(index * 4);
    }

    // The core null bitmap (a set bit is null) from the Arrow validity bitmap (a set bit is valid), or null when the
    // field is not nullable and has no nulls. A field with nulls must say which rows they are, one bit per row.
    private static byte[] bitmap(final byte[] body, final Slice validity, final Node node, final int rows,
            final boolean nullable) {
        final var bytes = (rows + 7) >> 3;
        if (node.nulls() == 0) {
            return nullable ? new byte[bytes] : null;
        }
        need(validity, bytes, 1);
        final var out = new byte[bytes];
        final var offset = (int) validity.offset();
        for (var i = 0; i < bytes; i++) {
            out[i] = (byte) ~body[offset + i];
        }
        trim(out, rows);
        return out;
    }

    // Clears the bits past the last row.
    private static void trim(final byte[] bits, final int rows) {
        if ((rows & 7) != 0) {
            bits[bits.length - 1] &= (byte) ((1 << (rows & 7)) - 1);
        }
    }

    private static Column integers(final Declared declared, final int rows, final ByteBuffer data,
            final byte[] bitmap, final Access access) {
        final var name = declared.field().name();
        final var signed = declared.signed();
        return switch (declared.width()) {
            case 8 -> {
                if (signed) {
                    final var out = new byte[rows];
                    data.get(out);
                    yield access.integers(name, DataType.INT8, out, bitmap);
                }
                final var out = new short[rows];
                for (var i = 0; i < rows; i++) {
                    out[i] = (short) Byte.toUnsignedInt(data.get(i));
                }
                yield access.integers(name, DataType.INT16, out, bitmap);
            }
            case 16 -> {
                if (signed) {
                    final var out = new short[rows];
                    data.asShortBuffer().get(out);
                    yield access.integers(name, DataType.INT16, out, bitmap);
                }
                final var out = new int[rows];
                for (var i = 0; i < rows; i++) {
                    out[i] = Short.toUnsignedInt(data.getShort(i * 2));
                }
                yield access.integers(name, DataType.INT32, out, bitmap);
            }
            case 32 -> {
                if (signed) {
                    final var out = new int[rows];
                    data.asIntBuffer().get(out);
                    yield access.integers(name, DataType.INT32, out, bitmap);
                }
                final var out = new long[rows];
                for (var i = 0; i < rows; i++) {
                    out[i] = Integer.toUnsignedLong(data.getInt(i * 4));
                }
                yield access.integers(name, DataType.INT64, out, bitmap);
            }
            default -> {
                if (signed) {
                    final var out = new long[rows];
                    data.asLongBuffer().get(out);
                    yield access.integers(name, DataType.INT64, out, bitmap);
                }
                // A uint64 is DECIMAL(20,0), which holds every value.
                final var out = new ArrayList<BigInteger>(rows);
                for (var i = 0; i < rows; i++) {
                    final var value = data.getLong(i * 8);
                    out.add(bitmap != null && missing(bitmap, i) ? null
                            : value >= 0 ? BigInteger.valueOf(value) : BigInteger.valueOf(value).add(UNSIGNED));
                }
                yield Malformed.unwrap(ListColumn.of(name, DataType.DECIMAL, out, bitmap != null));
            }
        };
    }

    private static Column floats(final Declared declared, final int rows, final ByteBuffer data,
            final byte[] bitmap, final Access access) {
        final var name = declared.field().name();
        return switch (declared.width()) {
            case 16 -> {
                // A half float reads as FLOAT32, which holds every value.
                final var out = new float[rows];
                for (var i = 0; i < rows; i++) {
                    out[i] = Float.float16ToFloat(data.getShort(i * 2));
                }
                yield access.floats(name, DataType.FLOAT32, out, bitmap);
            }
            case 32 -> {
                final var out = new float[rows];
                data.asFloatBuffer().get(out);
                yield access.floats(name, DataType.FLOAT32, out, bitmap);
            }
            default -> {
                final var out = new double[rows];
                data.asDoubleBuffer().get(out);
                yield access.floats(name, DataType.FLOAT64, out, bitmap);
            }
        };
    }

    private static boolean missing(final byte[] bitmap, final int index) {
        return (bitmap[index >> 3] & (1 << (index & 7))) != 0;
    }

    // A little-endian view of the first rows * width bytes of a buffer, which must hold them.
    private static ByteBuffer view(final byte[] body, final Slice slice, final int rows, final int width) {
        need(slice, rows, width);
        return ByteBuffer.wrap(body, (int) slice.offset(), rows * width).slice().order(ByteOrder.LITTLE_ENDIAN);
    }

    /**
     * Rejects a buffer whose declared length is shorter than the node's values need.
     * Reading past it would take the values from the neighbouring buffer's bytes.
     *
     * @param slice the buffer
     * @param rows  the number of values the node declares
     * @param width the bytes of each value
     * @throws Malformed CORRUPT when the buffer is too short
     */
    private static void need(final Slice slice, final long rows, final long width) {
        if (slice.length() < rows * width) {
            throw Malformed.corrupt("Arrow record batch buffer holds " + slice.length()
                    + " bytes but the field node declares " + rows + " " + width * 8 + "-bit values ("
                    + rows * width + " bytes): corrupt batch");
        }
    }
}
