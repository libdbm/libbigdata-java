package com.libdbm.bigdata.format.parquet.internal.schema;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.format.parquet.internal.thrift.ConvertedType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.DecimalType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.IntType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.Tag;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimeType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimestampType;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.Repetition;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.format.parquet.internal.thrift.TimeUnit;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * The mapping between Parquet schema elements and the core types, both ways.
 */
public final class Converter {

    /**
     * The key-value metadata that lists a file's interval columns: a JSON list of their paths, each a list of the
     * names from the top-level field to the leaf, as {@code path_in_schema} writes them.
     */
    public static final String INTERVALS = "libbigdata.interval";
    /**
     * The bytes of an interval in the form this library writes: months, days and micros, little endian.
     */
    public static final int WIDE = 16;
    /**
     * The bytes of Parquet's own INTERVAL: unsigned months, days and milliseconds, little endian.
     */
    public static final int NARROW = 12;
    private static final BigInteger UNSIGNED = BigInteger.ONE.shiftLeft(64);

    private Converter() {
    }

    /**
     * The physical form of a decimal of {@code precision} digits: INT32 up to 9, INT64 up to 18, and otherwise a
     * {@code FIXED_LEN_BYTE_ARRAY} wide enough for the unscaled two's-complement value.
     *
     * @param precision the decimal's precision
     * @return its physical form
     */
    public static Physical decimal(final int precision) {
        if (precision <= 9) {
            return new Physical(ParquetType.INT32, null);
        }
        if (precision <= 18) {
            return new Physical(ParquetType.INT64, null);
        }
        final var bits = (int) Math.ceil(precision * 3.3219) + 1;
        return new Physical(ParquetType.FIXED_LEN_BYTE_ARRAY, (bits + 7) / 8);
    }

    /**
     * The columns of a Parquet schema, each named by its dotted path, so nested columns that share a leaf name stay
     * apart. Throws {@link Malformed} (CORRUPT) for a decimal whose precision or scale is out of range: they come
     * from the file.
     *
     * @param elements the flattened schema, root first
     * @return the columns, in schema order
     */
    public static List<Leaf> leaves(final List<SchemaElement> elements) {
        final var leaves = new ArrayList<Leaf>();
        final var paths = Tree.paths(elements);
        var leaf = 0;
        for (var i = 1; i < elements.size(); i++) {
            final var element = elements.get(i);
            if (element.type() == null) {
                continue;
            }
            // A missing name is empty, as in the paths.
            final var path = leaf < paths.size() ? paths.get(leaf) : element.name() == null ? "" : element.name();
            final var type = type(element);
            Integer precision = null;
            Integer scale = null;
            if (type == DataType.DECIMAL) {
                // UINT64 reads as decimal(20,0); other decimals carry the file's precision and scale, checked below.
                final var unsigned = unsigned(element);
                final var declared = element.logical() instanceof DecimalType found ? found : null;
                precision = first(unsigned == null ? null : unsigned.precision(),
                        declared == null ? null : declared.precision(), element.precision());
                scale = first(unsigned == null ? null : unsigned.scale(), declared == null ? null : declared.scale(),
                        element.scale());
            }
            if (precision != null || scale != null) {
                Malformed.unwrap(Conversions.checked(precision != null ? precision : Conversions.MAX_PRECISION,
                        scale != null ? scale : 0));
            }
            // Nested (dotted) columns are reassembled as lists, so they are nullable.
            final var local = element.logical() instanceof TimestampType timestamp && !timestamp.utc();
            leaves.add(new Leaf(path, type, nullable(element) || path.contains("."), precision, scale, element.id(),
                    local));
            leaf++;
        }
        return List.copyOf(leaves);
    }

    private static Integer first(final Integer... values) {
        for (final var value : values) {
            if (value != null) {
                return value;
            }
        }
        return null;
    }

    /**
     * The Parquet schema of {@code schema}: a root named {@code schema}, then each field, a nested one as a group
     * with its children: a struct as itself, a list in the standard three levels ({@code list}, then
     * {@code element}), and a map as {@code key_value} holding a required {@code key} and a {@code value}. Field
     * ids sit on the list or map group and on the element, not on the synthetic repeated level.
     * <p>
     * Throws {@link Malformed} (INVALID) for a list or map with no child, and for a map whose child is not a struct of
     * a key and a value.
     *
     * @param schema the schema
     * @return the flattened schema, root first
     */
    public static List<SchemaElement> elements(final Schema schema) {
        final var elements = new ArrayList<SchemaElement>();
        elements.add(SchemaElement.builder().name("schema").children(schema.fields().size()).build());
        for (final var field : schema.fields()) {
            emit(field, elements);
        }
        return List.copyOf(elements);
    }

    private static void emit(final Field field, final List<SchemaElement> out) {
        // A list or map with no child is INVALID.
        if ((field.type() == DataType.LIST || field.type() == DataType.MAP) && field.children().isEmpty()) {
            throw Malformed.invalid("No element");
        }
        final var repetition = field.nullable() ? Repetition.OPTIONAL : Repetition.REQUIRED;
        switch (field.type()) {
            case STRUCT -> {
                out.add(SchemaElement.builder().name(field.name()).repetition(repetition).id(field.id())
                        .children(field.children().size()).build());
                for (final var child : field.children()) {
                    emit(child, out);
                }
            }
            case LIST -> {
                out.add(SchemaElement.builder().name(field.name()).repetition(repetition)
                        .converted(ConvertedType.LIST).id(field.id()).children(1).build());
                out.add(SchemaElement.builder().name("list").repetition(Repetition.REPEATED).children(1).build());
                emit(field.children().getFirst().withName("element"), out);
            }
            case MAP -> {
                final var entries = field.children().getFirst();
                // An entries struct without a key and a value is INVALID; the message says why.
                if (entries.children().size() < 2) {
                    throw Malformed.invalid("map field \"" + field.name() + "\" must have a single key_value struct "
                            + "child whose children are [key, value]; got a malformed shape");
                }
                out.add(SchemaElement.builder().name(field.name()).repetition(repetition)
                        .converted(ConvertedType.MAP).id(field.id()).children(1).build());
                out.add(SchemaElement.builder().name("key_value").repetition(Repetition.REPEATED).children(2)
                        .build());
                // Map keys are required by the format; pyarrow refuses optional ones.
                emit(entries.children().getFirst().withName("key").withNullable(false), out);
                emit(entries.children().get(1).withName("value"), out);
            }
            default -> out.add(scalar(field));
        }
    }

    /**
     * The schema element of a scalar {@code field}: its physical type, both the logical and the legacy converted
     * annotation (so current readers see a UTC timestamp and older ones still read the column), a decimal's
     * precision, scale and byte length, and the field id when it has one. A TIMESTAMP field marked
     * {@link ParquetWriter#LOCAL} is not adjusted to UTC and has no converted annotation, which implies UTC; a UUID
     * field, and a STRING field marked {@link ParquetWriter#UUID}, is the UUID logical type over a 16-byte fixed-length
     * byte array, and a
     * BINARY field marked {@link ParquetWriter#FIXED} a fixed-length byte array of its length.
     *
     * @param field a field of a scalar type
     * @return its element
     */
    public static SchemaElement scalar(final Field field) {
        final var builder = SchemaElement.builder().name(field.name())
                .repetition(field.nullable() ? Repetition.OPTIONAL : Repetition.REQUIRED).id(field.id());
        // 16 bytes with no annotation, listed under INTERVALS.
        if (field.type() == DataType.INTERVAL) {
            return builder.type(ParquetType.FIXED_LEN_BYTE_ARRAY).length(WIDE).build();
        }
        if (field.type() == DataType.DECIMAL) {
            final var precision = field.precision() != null ? field.precision() : 38;
            final var scale = field.scale() != null ? field.scale() : 0;
            final var physical = decimal(precision);
            return builder.type(physical.type()).length(physical.length()).scale(scale).precision(precision)
                    .converted(ConvertedType.DECIMAL).logical(new DecimalType(scale, precision)).build();
        }
        if (uuid(field)) {
            return builder.type(ParquetType.FIXED_LEN_BYTE_ARRAY).length(16).logical(Tag.UUID).build();
        }
        if (width(field) != null) {
            return builder.type(ParquetType.FIXED_LEN_BYTE_ARRAY).length(width(field)).build();
        }
        final var local = Boolean.TRUE.equals(field.metadata().get(ParquetWriter.LOCAL));
        final var converted = switch (field.type()) {
            case STRING -> ConvertedType.UTF8;
            case DATE -> ConvertedType.DATE;
            case TIMESTAMP -> local ? null : ConvertedType.TIMESTAMP_MICROS;
            case TIME -> ConvertedType.TIME_MICROS;
            // INT8 and INT16 are stored as INT32; the annotation keeps their width on a read back.
            case INT8 -> ConvertedType.INT8;
            case INT16 -> ConvertedType.INT16;
            default -> null;
        };
        final LogicalType logical = switch (field.type()) {
            // A column of only NULLs: INT32 under the UNKNOWN (Null) logical type, as pyarrow writes one.
            case NULL -> Tag.UNKNOWN;
            case STRING -> Tag.STRING;
            case DATE -> Tag.DATE;
            // UTC microseconds since the epoch, or a wall-clock time's.
            case TIMESTAMP -> new TimestampType(!local, TimeUnit.MICROS);
            // Microseconds since midnight, with no time zone.
            case TIME -> new TimeType(false, TimeUnit.MICROS);
            default -> null;
        };
        return builder.type(physical(field.type())).converted(converted).logical(logical).build();
    }

    /**
     * The physical form of a logical {@code value} of {@code type}. A date is its
     * days since the epoch, a timestamp and a time their microseconds, an interval its {@link #WIDE} bytes, and a
     * decimal's unscaled value a {@code Long} when {@code precision} stores it as INT32 or INT64, otherwise its
     * big-endian two's-complement bytes at the layout's length. Any other value is returned as it is. Throws
     * {@link Malformed} (INVALID) for a value that is not of the type's Java class, or an unscaled decimal its layout
     * cannot hold.
     *
     * @param type      the field's type
     * @param precision the decimal's precision (38 when the field has none)
     * @param value     the value, or null
     * @return the physical value, or null
     */
    public static Object physical(final DataType type, final int precision, final Object value) {
        if (value == null) {
            return null;
        }
        return switch (type) {
            case DATE -> Conversions.days(cast(value, Instant.class, type));
            case TIMESTAMP -> Conversions.micros(cast(value, Instant.class, type));
            case TIME -> Conversions.micros(cast(value, Duration.class, type));
            case UUID -> Conversions.bytes(cast(value, UUID.class, type));
            case INTERVAL -> {
                final var interval = cast(value, Interval.class, type);
                yield ByteBuffer.allocate(WIDE).order(ByteOrder.LITTLE_ENDIAN).putInt(interval.months())
                        .putInt(interval.days()).putLong(interval.micros()).array();
            }
            case DECIMAL -> {
                final var unscaled = cast(value, BigInteger.class, type);
                // A value with more digits than the precision would be clamped into an INT32 or INT64 or misread:
                // refuse it (PQ-J1).
                if (unscaled.abs().compareTo(BigInteger.TEN.pow(precision)) >= 0) {
                    throw Malformed.invalid("Decimal value " + unscaled + " (unscaled) has more than " + precision
                            + " digits, the column's precision");
                }
                final var layout = decimal(precision);
                if (layout.type() == ParquetType.FIXED_LEN_BYTE_ARRAY) {
                    yield Malformed.unwrap(Conversions.bytes(unscaled, layout.length(), false));
                }
                if (unscaled.bitLength() > 63) {
                    throw Malformed.invalid("Parquet " + layout.type() + " cannot hold the unscaled decimal "
                            + unscaled);
                }
                yield unscaled.longValue();
            }
            default -> value;
        };
    }

    private static <T> T cast(final Object value, final Class<T> kind, final DataType type) {
        if (!kind.isInstance(value)) {
            throw Malformed.invalid("A " + type.label() + " value must be a " + kind.getSimpleName() + ", not a "
                    + value.getClass().getSimpleName());
        }
        return kind.cast(value);
    }

    /**
     * The type a column reads as: an unsigned integer's widened type, else its logical annotation's, else its
     * converted annotation's, else its physical type's. An unannotated byte array is binary; a half-precision float
     * ({@link #half(SchemaElement)}) is FLOAT32 and a UUID ({@link #uuid(SchemaElement)}) UUID.
     *
     * @param element the column's element, which has a physical type
     * @return the type
     */
    public static DataType type(final SchemaElement element) {
        final var unsigned = unsigned(element);
        if (unsigned != null) {
            return unsigned.type();
        }
        if (half(element)) {
            return DataType.FLOAT32;
        }
        if (interval(element)) {
            return DataType.INTERVAL;
        }
        final var logical = element.logical();
        if (uuid(element)) {
            return DataType.UUID;
        }
        if (logical == Tag.STRING || logical == Tag.JSON || logical == Tag.ENUM) {
            return DataType.STRING;
        }
        if (logical == Tag.DATE) {
            return DataType.DATE;
        }
        if (logical instanceof TimestampType) {
            return DataType.TIMESTAMP;
        }
        if (logical instanceof TimeType) {
            return DataType.TIME;
        }
        if (logical instanceof DecimalType) {
            return DataType.DECIMAL;
        }
        if (logical instanceof IntType integer) {
            return integer(integer.width() != null ? integer.width() : 32);
        }
        if (element.converted() != null) {
            switch (element.converted()) {
                case UTF8, JSON, ENUM -> {
                    return DataType.STRING;
                }
                case DATE -> {
                    return DataType.DATE;
                }
                case TIMESTAMP_MILLIS, TIMESTAMP_MICROS -> {
                    return DataType.TIMESTAMP;
                }
                case TIME_MILLIS, TIME_MICROS -> {
                    return DataType.TIME;
                }
                case DECIMAL -> {
                    return DataType.DECIMAL;
                }
                case INT8 -> {
                    return DataType.INT8;
                }
                case INT16 -> {
                    return DataType.INT16;
                }
                case INT32 -> {
                    return DataType.INT32;
                }
                case INT64 -> {
                    return DataType.INT64;
                }
                default -> {
                }
            }
        }
        return switch (element.type()) {
            case BOOLEAN -> DataType.BOOLEAN;
            case INT32 -> DataType.INT32;
            case INT64 -> DataType.INT64;
            case INT96 -> DataType.TIMESTAMP;
            case FLOAT -> DataType.FLOAT32;
            case DOUBLE -> DataType.FLOAT64;
            case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY -> DataType.BINARY;
        };
    }

    /**
     * The signed integer type of {@code bits}.
     */
    private static DataType integer(final int bits) {
        return switch (bits) {
            case 8 -> DataType.INT8;
            case 16 -> DataType.INT16;
            case 32 -> DataType.INT32;
            default -> DataType.INT64;
        };
    }

    /**
     * The unsigned integer a column holds, by its logical annotation (an integer that is not signed) or its legacy
     * one ({@code UINT_8} to {@code UINT_64}). UINT8 to UINT32 widen to the next signed type, so a large UINT32 does
     * not read as negative; UINT64 reads as {@code decimal(20,0)}, losing nothing, as in Spark.
     *
     * @param element the column's element
     * @return the unsigned integer, or null for any other column
     */
    public static Unsigned unsigned(final SchemaElement element) {
        Integer bits = null;
        if (element.logical() instanceof IntType(Integer width, Boolean signed) && Boolean.FALSE.equals(signed)) {
            bits = width != null ? width : 32;
        } else if (element.converted() != null) {
            bits = switch (element.converted()) {
                case UINT8 -> 8;
                case UINT16 -> 16;
                case UINT32 -> 32;
                case UINT64 -> 64;
                default -> null;
            };
        }
        if (bits == null) {
            return null;
        }
        return switch (bits) {
            case 8 -> new Unsigned(8, DataType.INT16, null, null);
            case 16 -> new Unsigned(16, DataType.INT32, null, null);
            case 32 -> new Unsigned(32, DataType.INT64, null, null);
            case 64 -> new Unsigned(64, DataType.DECIMAL, 20, 0);
            default -> null;
        };
    }

    /**
     * A signed physical integer, read as two's complement, as the unsigned value of {@code bits}.
     *
     * @param value the physical value
     * @param bits  the unsigned width: 8, 16, 32 or 64
     * @return a {@link Long} up to 32 bits, and a {@link BigInteger} for 64
     */
    public static Object reinterpret(final long value, final int bits) {
        if (bits >= 64) {
            final var big = BigInteger.valueOf(value);
            return value >= 0 ? big : big.add(UNSIGNED);
        }
        if (value >= 0) {
            return value;
        }
        return value + (1L << bits);
    }

    /**
     * Whether a column may hold nulls: it is not required.
     *
     * @param element the column's element
     * @return true unless it is required
     */
    public static boolean nullable(final SchemaElement element) {
        return element.repetition() != Repetition.REQUIRED;
    }

    /**
     * Whether {@code field} is written as a UUID's 16 bytes: a UUID field, or a STRING field marked
     * {@link ParquetWriter#UUID}, whose text is converted.
     *
     * @param field the field
     * @return whether it is written as a UUID
     */
    public static boolean uuid(final Field field) {
        return field.type() == DataType.UUID
                || field.type() == DataType.STRING && Boolean.TRUE.equals(field.metadata().get(ParquetWriter.UUID));
    }

    /**
     * The length a BINARY {@code field} marked {@link ParquetWriter#FIXED} is written at, as a
     * {@code FIXED_LEN_BYTE_ARRAY}; null for any other field.
     *
     * @param field the field
     * @return the length, above 0, or null
     */
    public static Integer width(final Field field) {
        return field.type() == DataType.BINARY && field.metadata().get(ParquetWriter.FIXED) instanceof Integer width
                && width > 0 ? width : null;
    }

    /**
     * Whether {@code element} is a UUID: a {@code FIXED_LEN_BYTE_ARRAY(16)} of the UUID logical type, which reads as a
     * UUID column.
     *
     * @param element the column's element
     * @return whether it is a UUID
     */
    public static boolean uuid(final SchemaElement element) {
        return element.logical() == Tag.UUID && element.type() == ParquetType.FIXED_LEN_BYTE_ARRAY
                && Integer.valueOf(16).equals(element.length());
    }

    /**
     * Whether {@code element} reads as an interval: a {@code FIXED_LEN_BYTE_ARRAY} under the INTERVAL converted
     * type, of Parquet's {@link #NARROW} bytes, or of this library's {@link #WIDE} bytes, which the footer marks so
     * only for a column {@link #INTERVALS} lists.
     *
     * @param element the column's element
     * @return whether it is an interval
     */
    public static boolean interval(final SchemaElement element) {
        return element.converted() == ConvertedType.INTERVAL && element.type() == ParquetType.FIXED_LEN_BYTE_ARRAY
                && (Integer.valueOf(NARROW).equals(element.length()) || Integer.valueOf(WIDE).equals(element.length()));
    }

    /**
     * The path of each interval leaf of {@code schema}, as {@link #elements} names its levels: a list's element under
     * {@code list} and {@code element}, a map's key and value under {@code key_value}. The value of
     * {@link #INTERVALS}.
     *
     * @param schema the schema, one {@link #elements} accepts
     * @return the paths, in schema order
     */
    public static List<List<String>> intervals(final Schema schema) {
        final var out = new ArrayList<List<String>>();
        for (final var field : schema.fields()) {
            intervals(field, List.of(), out);
        }
        return List.copyOf(out);
    }

    private static void intervals(final Field field, final List<String> prefix, final List<List<String>> out) {
        final var path = new ArrayList<>(prefix);
        path.add(field.name());
        switch (field.type()) {
            case STRUCT -> field.children().forEach(child -> intervals(child, path, out));
            case LIST -> intervals(field.children().getFirst().withName("element"), extend(path, "list"), out);
            case MAP -> {
                final var pair = field.children().getFirst().children();
                intervals(pair.getFirst().withName("key"), extend(path, "key_value"), out);
                intervals(pair.get(1).withName("value"), extend(path, "key_value"), out);
            }
            case INTERVAL -> out.add(List.copyOf(path));
            default -> {
            }
        }
    }

    private static List<String> extend(final List<String> path, final String name) {
        final var out = new ArrayList<>(path);
        out.add(name);
        return out;
    }

    /**
     * Whether {@code element} is a half-precision float: a {@code FIXED_LEN_BYTE_ARRAY(2)} of the FLOAT16 logical
     * type, which reads as FLOAT32 ({@link #half(byte[])}), as DuckDB reads it.
     *
     * @param element the column's element
     * @return whether it is a half-precision float
     */
    public static boolean half(final SchemaElement element) {
        return element.logical() == Tag.FLOAT16 && element.type() == ParquetType.FIXED_LEN_BYTE_ARRAY
                && Integer.valueOf(2).equals(element.length());
    }

    /**
     * The value of a half-precision float's two bytes, little-endian as the format stores them, NaN and the sign of
     * zero kept.
     *
     * @param bytes the two bytes
     * @return the value
     */
    public static float half(final byte[] bytes) {
        return Float.float16ToFloat((short) (bytes[0] & 0xff | bytes[1] << 8));
    }

    /**
     * The 16 bytes of the UUID {@code text}, most significant first, or null when it is not a UUID: 32 hexadecimal
     * digits, either case, in groups of 8, 4, 4, 4 and 12 joined by hyphens. Stricter than Java's
     * {@code UUID.fromString}, which takes shorter groups.
     *
     * @param text the text
     * @return the bytes, or null
     */
    public static byte[] uuid(final String text) {
        if (text.length() != 36) {
            return null;
        }
        final var bytes = new byte[16];
        var at = 0;
        for (var i = 0; i < 36; i++) {
            final var c = text.charAt(i);
            if (i == 8 || i == 13 || i == 18 || i == 23) {
                if (c != '-') {
                    return null;
                }
                continue;
            }
            final var digit = Character.digit(c, 16);
            if (digit < 0 || c > 'f') {
                return null;
            }
            bytes[at / 2] |= (byte) (at % 2 == 0 ? digit << 4 : digit);
            at++;
        }
        return bytes;
    }

    /**
     * The physical type a scalar type is stored as; a nested or null type is a byte array.
     *
     * @param type the type
     * @return its physical type
     */
    public static ParquetType physical(final DataType type) {
        return switch (type) {
            case BOOLEAN -> ParquetType.BOOLEAN;
            case INT8, INT16, INT32, DATE, NULL -> ParquetType.INT32;
            case INT64, TIMESTAMP, TIME -> ParquetType.INT64;
            case FLOAT32 -> ParquetType.FLOAT;
            case FLOAT64 -> ParquetType.DOUBLE;
            case DECIMAL, INTERVAL -> ParquetType.FIXED_LEN_BYTE_ARRAY;
            default -> ParquetType.BYTE_ARRAY;
        };
    }

    /**
     * The physical form of a value: its type, and its byte length for a {@code FIXED_LEN_BYTE_ARRAY}.
     *
     * @param type   the physical type
     * @param length the fixed byte length, or null
     */
    public record Physical(ParquetType type, Integer length) {
    }

    /**
     * An unsigned integer column, as either annotation declares it.
     *
     * @param bits      the width: 8, 16, 32 or 64
     * @param type      the type it reads as: the next wider signed integer, or {@code decimal(20,0)} for 64 bits
     * @param precision the decimal precision, or null
     * @param scale     the decimal scale, or null
     */
    public record Unsigned(int bits, DataType type, Integer precision, Integer scale) {
    }
}
