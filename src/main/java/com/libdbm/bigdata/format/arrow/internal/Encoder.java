package com.libdbm.bigdata.format.arrow.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.arrow.internal.Messages.Node;
import com.libdbm.bigdata.format.arrow.internal.Messages.Slice;
import com.libdbm.compress.Codec;

import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Writes core columns as a record batch's Arrow nodes and buffers. A typed column's primitive array is copied into its
 * buffer without boxing. The validity bitmap (a set bit is valid) is a length-0 buffer when the column has no nulls.
 */
public final class Encoder {

    // The widest precision a 128-bit Decimal holds.
    private static final int NARROW = 38;

    // The most bytes an array, and so a column's data, can hold: within the 32-bit offsets.
    private static final long LONGEST = Limits.ARRAY;

    private Encoder() {
    }

    /**
     * The nodes and buffers of {@code column} under {@code field}.
     *
     * @param column the column, of the field's type or of nulls
     * @param field  the field it is written as
     * @return its nodes and buffers
     * @throws Malformed INVALID for a value not of its type's class, a date or time past the Arrow form's range, or
     *                   a decimal too wide for its 16 or 32 bytes, each naming the column
     */
    public static Encoded column(final Column column, final Field field) {
        final var type = field.type();
        final var rows = column.size();
        var nulls = 0;
        if (column.nulls()) {
            for (var i = 0; i < rows; i++) {
                nulls += column.isNull(i) ? 1 : 0;
            }
        }
        final var validity = nulls == 0 ? new byte[0] : validity(column);
        final var node = List.of(new Node(rows, nulls));
        return switch (type) {
            // The Null type has no buffers at all, not even validity.
            case NULL -> new Encoded(List.of(new Node(rows, rows)), List.of());
            case BOOLEAN -> new Encoded(node, List.of(validity, booleans(column)));
            case INT8, INT16, INT32, INT64, FLOAT32, FLOAT64 -> new Encoded(node, List.of(validity,
                    numbers(column, type)));
            case STRING, BINARY -> {
                final var buffers = variable(column, type);
                yield new Encoded(node, List.of(validity, buffers.getFirst(), buffers.get(1)));
            }
            case DATE, TIMESTAMP, TIME -> new Encoded(node, List.of(validity, temporal(column, field)));
            case DECIMAL -> new Encoded(node, List.of(validity, decimals(column, field)));
            case LIST, MAP -> nested(column, field, node.getFirst(), validity);
            case STRUCT -> struct(column, field, node.getFirst(), validity);
            case INTERVAL -> new Encoded(node, List.of(validity, intervals(column, field)));
            case UUID -> new Encoded(node, List.of(validity, uuids(column, field)));
        };
    }

    // A list's or map's 32-bit offsets over its child's values, then the child's nodes and buffers; a map's values
    // are its entries, each a struct of its key and value. A null row is empty.
    private static Encoded nested(final Column column, final Field field, final Node node, final byte[] validity) {
        final var type = field.type();
        if (field.children().isEmpty()) {
            throw Malformed.invalid("Nested " + type.label() + " field \"" + field.name()
                    + "\" requires a child field describing its element");
        }
        final var child = field.children().getFirst();
        if (type == DataType.MAP && (child.type() != DataType.STRUCT || child.children().size() != 2)) {
            throw Malformed.invalid("Nested map field \"" + field.name()
                    + "\" requires an entries struct of a key and a value");
        }
        final var rows = column.size();
        final var offsets = ByteBuffer.allocate((rows + 1) * 4).order(ByteOrder.LITTLE_ENDIAN);
        final var values = new ArrayList<Object>();
        for (var i = 0; i < rows; i++) {
            final var value = column.value(i);
            if (value != null) {
                values.addAll(elements(field, value));
            }
            offsets.putInt((i + 1) * 4, values.size());
        }
        final var encoded = column(Malformed.unwrap(ListColumn.of(child.name(), child.type(), values,
                child.nullable())), child);
        final var nodes = new ArrayList<Node>();
        nodes.add(node);
        nodes.addAll(encoded.nodes());
        final var buffers = new ArrayList<byte[]>();
        buffers.add(validity);
        buffers.add(offsets.array());
        buffers.addAll(encoded.buffers());
        return new Encoded(nodes, buffers);
    }

    // The child values of one list or map row: a list's items, or a map's entries as structs of its key and value.
    private static List<?> elements(final Field field, final Object value) {
        if (field.type() == DataType.LIST) {
            return cast(field.name(), DataType.LIST, value, List.class);
        }
        final var pair = field.children().getFirst().children();
        final Map<?, ?> map = cast(field.name(), DataType.MAP, value, Map.class);
        final var out = new ArrayList<Object>(map.size());
        for (final var entry : map.entrySet()) {
            final var record = new LinkedHashMap<String, Object>();
            record.put(pair.getFirst().name(), entry.getKey());
            record.put(pair.get(1).name(), entry.getValue());
            out.add(record);
        }
        return out;
    }

    // A struct's validity, then each member's nodes and buffers; a null row's members are null.
    private static Encoded struct(final Column column, final Field field, final Node node, final byte[] validity) {
        final var nodes = new ArrayList<Node>();
        nodes.add(node);
        final var buffers = new ArrayList<byte[]>();
        buffers.add(validity);
        for (final var member : field.children()) {
            final var values = new ArrayList<Object>(column.size());
            for (var i = 0; i < column.size(); i++) {
                final var value = column.value(i);
                values.add(value == null ? null
                        : cast(field.name(), DataType.STRUCT, value, Map.class).get(member.name()));
            }
            final var encoded = column(Malformed.unwrap(ListColumn.of(member.name(), member.type(), values,
                    member.nullable())), member);
            nodes.addAll(encoded.nodes());
            buffers.addAll(encoded.buffers());
        }
        return new Encoded(nodes, buffers);
    }

    /**
     * Appends one buffer to a record batch's body, padded with zeros to 8 bytes. With a
     * {@code codec}, a non-empty buffer is written behind an 8-byte prefix: its uncompressed length before the
     * compressed bytes, or {@code -1} before the buffer as it is when compressing does not shrink it. The body's
     * size is checked by {@link #padded} before the bytes are appended.
     *
     * @param body  the body so far, whose length is a multiple of 8
     * @param raw   the buffer
     * @param codec the codec of the body, or null for none
     * @return the buffer's place in the body
     * @throws Malformed the codec's failure; LIMIT when the body would pass the largest array
     */
    public static Slice append(final ByteArrayOutputStream body, final byte[] raw, final Codec codec) {
        final var offset = body.size();
        if (codec == null || raw.length == 0) {
            padded(offset, raw.length);
            body.writeBytes(raw);
        } else {
            final var compressed = codec.compress(raw);
            final var smaller = compressed.length < raw.length;
            padded(offset, 8L + (smaller ? compressed.length : raw.length));
            body.writeBytes(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN)
                    .putLong(smaller ? raw.length : -1).array());
            body.writeBytes(smaller ? compressed : raw);
        }
        final var length = body.size() - offset;
        body.writeBytes(new byte[(-body.size()) & 7]);
        return new Slice(offset, length);
    }

    /**
     * The length of a record batch's body once a buffer of {@code length} bytes, as stored (after any compression and
     * its prefix), is appended at {@code offset} and padded to 8 bytes.
     *
     * @param offset the body's length before the buffer
     * @param length the bytes of the buffer as stored
     * @return the body's length after the buffer and its padding
     * @throws Malformed LIMIT when that length passes the largest array, {@code Integer.MAX_VALUE - 8} bytes
     */
    public static long padded(final long offset, final long length) {
        final var end = offset + length;
        final var size = end + ((-end) & 7);
        if (size > LONGEST) {
            throw new Malformed(new ErrorDetails(Kind.LIMIT, "Arrow record batch body of " + size
                    + " bytes is past the largest a batch holds"));
        }
        return size;
    }

    // The Arrow validity bitmap: a set bit is a valid row.
    private static byte[] validity(final Column column) {
        final var bytes = new byte[(column.size() + 7) >> 3];
        for (var i = 0; i < column.size(); i++) {
            if (!column.isNull(i)) {
                bytes[i >> 3] |= (byte) (1 << (i & 7));
            }
        }
        return bytes;
    }

    // The value bits: a set bit is true; a null row's bit is clear.
    private static byte[] booleans(final Column column) {
        final var bytes = new byte[(column.size() + 7) >> 3];
        for (var i = 0; i < column.size(); i++) {
            if (Boolean.TRUE.equals(column.value(i))) {
                bytes[i >> 3] |= (byte) (1 << (i & 7));
            }
        }
        return bytes;
    }

    // The 32-bit offsets and the data of a Utf8 or Binary column: a null row is empty. A string column's UTF-8 bytes
    // are copied without decoding them, and fit an array; a boxed column's values, a string encoded as UTF-8, are
    // measured first, so data past the 32-bit offsets is LIMIT before it is copied.
    private static List<byte[]> variable(final Column column, final DataType type) {
        final var rows = column.size();
        final var offsets = ByteBuffer.allocate((rows + 1) * 4).order(ByteOrder.LITTLE_ENDIAN);
        if (column instanceof StringColumn strings) {
            final var access = Internals.access();
            final var ends = access.offsets(strings);
            final var data = new ByteArrayOutputStream();
            for (var i = 0; i < rows; i++) {
                if (!column.isNull(i)) {
                    data.write((byte[]) access.buffer(strings), ends[i], ends[i + 1] - ends[i]);
                }
                offsets.putInt((i + 1) * 4, data.size());
            }
            return List.of(offsets.array(), data.toByteArray());
        }
        final var values = new byte[rows][];
        var total = 0L;
        for (var i = 0; i < rows; i++) {
            if (!column.isNull(i)) {
                values[i] = type == DataType.STRING ? column.value(i).toString().getBytes(StandardCharsets.UTF_8)
                        : cast(column.name(), type, column.value(i), byte[].class);
                total += values[i].length;
            }
        }
        if (total > LONGEST) {
            throw new Malformed(new ErrorDetails(Kind.LIMIT, "Arrow column \"" + column.name() + "\" holds " + total
                    + " bytes in one record batch, past the 32-bit offsets"));
        }
        final var data = new ByteArrayOutputStream((int) total);
        for (var i = 0; i < rows; i++) {
            if (values[i] != null) {
                data.writeBytes(values[i]);
            }
            offsets.putInt((i + 1) * 4, data.size());
        }
        return List.of(offsets.array(), data.toByteArray());
    }

    // A date as 32-bit days, a timestamp as 64-bit microseconds since the epoch, a time as 64-bit microseconds since
    // midnight: date32, timestamp[us] and time64[us]. A null row is 0.
    private static byte[] temporal(final Column column, final Field field) {
        final var name = field.name();
        final var type = field.type();
        final var out = ByteBuffer.allocate(column.size() * type.size()).order(ByteOrder.LITTLE_ENDIAN);
        for (var i = 0; i < column.size(); i++) {
            final var value = column.value(i);
            if (value == null) {
                continue;
            }
            if (type == DataType.DATE) {
                final var date = cast(name, type, value, Instant.class);
                final var days = Conversions.days(date);
                if (days != (int) days) {
                    throw Malformed.invalid("Arrow column \"" + name + "\": the date " + date
                            + " is outside a 32-bit day count");
                }
                out.putInt(i * 4, (int) days);
                continue;
            }
            try {
                out.putLong(i * 8, type == DataType.TIMESTAMP ? Conversions.micros(cast(name, type, value,
                        Instant.class)) : Conversions.micros(cast(name, type, value, Duration.class)));
            } catch (final ArithmeticException overflow) {
                throw Malformed.invalid("Arrow column \"" + name + "\": the " + type.label() + " " + value
                        + " is outside a 64-bit microsecond count");
            }
        }
        return out.array();
    }

    // month_day_nano: 32-bit months, 32-bit days and 64-bit nanoseconds, little endian; a null row is 0. Micros whose
    // nanoseconds pass 64 bits are CORRUPT.
    private static byte[] intervals(final Column column, final Field field) {
        final var out = ByteBuffer.allocate(column.size() * 16).order(ByteOrder.LITTLE_ENDIAN);
        for (var i = 0; i < column.size(); i++) {
            final var value = column.value(i);
            if (value == null) {
                continue;
            }
            final var interval = cast(field.name(), DataType.INTERVAL, value, Interval.class);
            if (Math.abs(interval.micros()) > Long.MAX_VALUE / 1_000) {
                throw Malformed.corrupt("The interval " + interval + " does not fit Arrow");
            }
            out.putInt(i * 16, interval.months());
            out.putInt(i * 16 + 4, interval.days());
            out.putLong(i * 16 + 8, interval.micros() * 1_000);
        }
        return out.array();
    }

    // Each UUID's 16 bytes, most significant first, as the arrow.uuid extension type holds them. A null row is 0.
    private static byte[] uuids(final Column column, final Field field) {
        final var out = new byte[column.size() * 16];
        for (var i = 0; i < column.size(); i++) {
            final var value = column.value(i);
            if (value != null) {
                System.arraycopy(Conversions.bytes(cast(field.name(), DataType.UUID, value, UUID.class)), 0, out,
                        i * 16, 16);
            }
        }
        return out;
    }

    // Unscaled decimals as little-endian two's complement: 16 bytes, or 32 above precision 38 (the schema's 256-bit
    // Decimal). A value too wide for them is INVALID, naming the column. A null row is 0.
    private static byte[] decimals(final Column column, final Field field) {
        final var width = field.precision() != null && field.precision() > NARROW ? 32 : 16;
        final var out = new byte[column.size() * width];
        for (var i = 0; i < column.size(); i++) {
            final var value = column.value(i);
            if (value == null) {
                continue;
            }
            final var unscaled = cast(field.name(), DataType.DECIMAL, value, BigInteger.class);
            final var bytes = Conversions.bytes(unscaled, width, true);
            if (bytes instanceof Err<byte[], ErrorDetails>(final var error)) {
                throw Malformed.invalid("Arrow column \"" + field.name() + "\": " + error.message());
            }
            System.arraycopy(bytes.value(), 0, out, i * width, width);
        }
        return out;
    }

    // The value as the type's Java class, or INVALID naming the column.
    private static <T> T cast(final String name, final DataType type, final Object value, final Class<T> kind) {
        if (!kind.isInstance(value)) {
            throw Malformed.invalid("Arrow column \"" + name + "\": a " + type.label()
                    + " value must be of class " + kind.getSimpleName() + ", not " + value.getClass().getSimpleName());
        }
        return kind.cast(value);
    }

    // The values at the type's width, little-endian. A typed column of the same type copies its array; any other
    // column (of nulls, or boxed) is read value by value, a null as 0.
    private static byte[] numbers(final Column column, final DataType type) {
        final var rows = column.size();
        final var out = ByteBuffer.allocate(rows * type.size()).order(ByteOrder.LITTLE_ENDIAN);
        if ((column instanceof IntegerColumn || column instanceof FloatColumn) && column.type() == type) {
            // A slice's rows from its first.
            final var from = Internals.access().start(column);
            switch (Internals.access().buffer(column)) {
                case byte[] values -> out.put(values, from, rows);
                case short[] values -> out.asShortBuffer().put(values, from, rows);
                case int[] values -> out.asIntBuffer().put(values, from, rows);
                case long[] values -> out.asLongBuffer().put(values, from, rows);
                case float[] values -> out.asFloatBuffer().put(values, from, rows);
                case double[] values -> out.asDoubleBuffer().put(values, from, rows);
                default -> throw new IllegalStateException("Not a numeric buffer: " + column.type());
            }
            return out.array();
        }
        for (var i = 0; i < rows; i++) {
            if (column.isNull(i)) {
                continue;
            }
            final var value = cast(column.name(), type, column.value(i), Number.class);
            final var at = i * type.size();
            switch (type) {
                case INT8 -> out.put(at, value.byteValue());
                case INT16 -> out.putShort(at, value.shortValue());
                case INT32 -> out.putInt(at, value.intValue());
                case INT64 -> out.putLong(at, value.longValue());
                case FLOAT32 -> out.putFloat(at, value.floatValue());
                default -> out.putDouble(at, value.doubleValue());
            }
        }
        return out.array();
    }

    /**
     * A column's Arrow form: its nodes and its buffers, depth first.
     *
     * @param nodes   the field nodes
     * @param buffers the buffers, unpadded, validity first
     */
    public record Encoded(List<Node> nodes, List<byte[]> buffers) {

        /**
         * Copies the lists.
         *
         * @param nodes   the field nodes, copied
         * @param buffers the buffers, copied
         */
        public Encoded {
            nodes = List.copyOf(nodes);
            buffers = List.copyOf(buffers);
        }
    }
}
