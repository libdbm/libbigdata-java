package com.libdbm.bigdata.format.parquet.internal.reader;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.internal.Access;
import com.libdbm.bigdata.core.internal.Encodings;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.internal.encoding.ByteReader;
import com.libdbm.bigdata.format.parquet.internal.encoding.Decoder;
import com.libdbm.bigdata.format.parquet.internal.encoding.Decoder.Body;
import com.libdbm.bigdata.format.parquet.internal.encoding.Delta;
import com.libdbm.bigdata.format.parquet.internal.encoding.Dictionary;
import com.libdbm.bigdata.format.parquet.internal.encoding.Plain;
import com.libdbm.bigdata.format.parquet.internal.schema.Converter;
import com.libdbm.bigdata.format.parquet.internal.schema.Levels;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.ConvertedType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.DecimalType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimeType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimestampType;
import com.libdbm.bigdata.format.parquet.internal.thrift.PageHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.format.parquet.internal.thrift.TimeUnit;
import com.libdbm.bigdata.storage.Input;

import java.lang.reflect.Array;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static com.libdbm.bigdata.core.internal.Calendar.DAY;

/**
 * One column chunk's reading, shared by its cursors. It holds the chunk's metadata and
 * schema element, builds its pages and decoder, counts its pages' values against the chunk ({@link #count}), and gives
 * decoded values their column: {@link Cursor} reads a flat or repeated column a window of rows at a time, and
 * {@link Feed} a nested leaf with its levels for {@link Dremel}. A flat column takes four paths: numeric
 * and boolean columns decode straight into a primitive buffer; UTF-8 columns copy their bytes into a
 * {@link StringColumn} with no string per value ({@link Strings}, {@link Text}); fixed-length columns that read as
 * BINARY copy theirs into a {@code FixedColumn} with no array per value ({@link Fixed}); anything these leave
 * (another encoding, malformed text, tolerant mode) goes through the boxed decode. Each value is then given its logical form:
 * dates, timestamps (INT96 too) and times as {@code Instant} and {@code Duration}, decimals as unscaled
 * {@link BigInteger}s, unsigned integers widened, and INT8 and INT16 narrowed from INT32. A typed date, timestamp, time
 * or decimal of at most 18 digits keeps its integers in a primitive column, with no value made. Every failure is
 * {@link Malformed}.
 */
public final class Columns {

    /**
     * The longest array the JVM allocates.
     */
    static final long LONGEST = Limits.ARRAY;

    /**
     * The microseconds either side of 1970 a timestamp may hold.
     */
    private static final long RANGE = Limits.RANGE;

    /**
     * The Julian day of 1970-01-01, the epoch of INT96 timestamps.
     */
    private static final long JULIAN = 2_440_588L;
    final SchemaElement element;
    final int definition;
    final int repetition;
    final String name;
    final ParquetOptions options;
    final Access access = Internals.access();
    private final Input input;
    private final ColumnMetaData metadata;
    private final Budget budget;
    /**
     * The file offsets of the data pages a page index passes over.
     */
    private final Map<Long, Integer> skipped;
    /**
     * The values the data pages read so far declare, held to the chunk's count.
     */
    private long slots;

    Columns(final Input input, final ColumnMetaData metadata, final SchemaElement element, final Levels levels,
            final String name, final ParquetOptions options, final Budget budget) {
        this(input, metadata, element, levels, name, options, budget, Map.of());
    }

    /**
     * As the constructor above, the data pages at {@code skipped} passed over ({@link Pages}).
     */
    Columns(final Input input, final ColumnMetaData metadata, final SchemaElement element, final Levels levels,
            final String name, final ParquetOptions options, final Budget budget, final Map<Long, Integer> skipped) {
        this.skipped = skipped;
        this.input = input;
        this.metadata = metadata;
        this.element = element;
        this.definition = levels.definition();
        this.repetition = levels.repetition();
        this.name = name;
        this.options = options;
        this.budget = budget;
    }

    /**
     * The column chunk {@code metadata} describes, read whole from {@code input} through a {@link Cursor}, by which
     * tests read one chunk. A repeated column is a list of its values for each record. Throws {@link Malformed} for a
     * corrupt chunk, a value with no logical form, or a page past {@link ParquetOptions#page}; a flat chunk whose pages
     * hold fewer values than it declares is CORRUPT, or with {@link ParquetOptions#tolerate} padded with nulls.
     *
     * @param input    the file
     * @param metadata the chunk's metadata
     * @param element  the column's schema element
     * @param levels   the column's maximum levels
     * @param name     the column's name
     * @param options  how pages are read: {@link ParquetOptions#verify}, {@link ParquetOptions#tolerate} and
     *                 {@link ParquetOptions#page}
     * @return the column, with {@code metadata.values()} rows, or a row for each record of a repeated column
     */
    public static Column read(final Input input, final ColumnMetaData metadata, final SchemaElement element,
            final Levels levels, final String name, final ParquetOptions options) {
        final var total = metadata.values();
        if (total < 0) {
            throw Malformed.corrupt("Parquet column \"" + name + "\": negative numValues " + total);
        }
        final var cursor = Cursor.of(input, metadata, element, levels, name, options);
        // A flat column stops at its declared count; a repeated one reads every page.
        cursor.fill(cursor.flat() ? (int) Math.min(total, Integer.MAX_VALUE) : Integer.MAX_VALUE);
        final var ready = cursor.ready();
        if (!cursor.flat() || ready >= total) {
            return cursor.take(cursor.flat() ? (int) total : ready);
        }
        // A short column means a truncated chunk: CORRUPT, or padded with nulls to the declared count.
        if (!options.tolerate()) {
            throw Malformed.corrupt("Parquet column \"" + name + "\": decoded " + ready + " of " + total
                    + " values (truncated chunk)");
        }
        if (total > LONGEST) {
            throw new Malformed(new ErrorDetails(Kind.LIMIT, "Parquet column \"" + name + "\" holds " + total
                    + " values, more than a column can hold"));
        }
        return cursor.pad((int) total);
    }

    /**
     * {@code values} with each INT32 as a {@code Long}, the boxed form of an integer, in place: a repeated column's
     * values keep their physical form, with every integer one boxed type.
     */
    static List<Object> widen(final List<Object> values) {
        values.replaceAll(value -> value instanceof Integer number ? (Object) number.longValue() : value);
        return values;
    }

    /**
     * Flat leaf values grouped into one list for each record by their repetition levels. A level of 0 starts a record.
     * Within one, a slot whose definition level reaches {@code definition} holds a value, and one level below is a null
     * element when the leaf is {@code optional}; lower levels mean the list itself is empty or null, and add nothing. A
     * first value that does not start a record, or levels fewer than the values, are CORRUPT.
     *
     * @param values      the leaf's values, nulls in place
     * @param repetitions the repetition level of each value
     * @param definitions the definition level of each value
     * @param definition  the leaf's maximum definition level
     * @param optional    whether the leaf itself is optional
     * @return a list for each record, each unmodifiable
     */
    public static List<Object> assemble(final List<Object> values, final int[] repetitions, final int[] definitions,
            final int definition, final boolean optional) {
        if (repetitions.length < values.size() || definitions.length < values.size()) {
            throw Malformed.corrupt("Parquet levels (" + repetitions.length + " repetition, " + definitions.length
                    + " definition) are fewer than the " + values.size() + " values (corrupt levels)");
        }
        final var rows = new ArrayList<Object>();
        List<Object> current = null;
        for (var i = 0; i < values.size(); i++) {
            if (repetitions[i] == 0) {
                if (current != null) {
                    rows.add(Collections.unmodifiableList(current));
                }
                current = new ArrayList<>();
            } else if (current == null) {
                throw Malformed.corrupt("Parquet repetition level " + repetitions[i] + " at value " + i
                        + " continues a record that never started (corrupt levels)");
            }
            final var level = definitions[i];
            if (level == definition) {
                current.add(values.get(i));
            } else if (optional && level == definition - 1) {
                // A null element; for a required leaf this level means an empty list instead.
                current.add(null);
            }
        }
        if (current != null) {
            rows.add(Collections.unmodifiableList(current));
        }
        return rows;
    }

    /**
     * 10^{@code precision}, or -1 past 18 digits, where a decimal stays boxed.
     */
    private static long limit(final int precision) {
        if (precision > 18) {
            return -1;
        }
        var limit = 1L;
        for (var i = 0; i < precision; i++) {
            limit *= 10;
        }
        return limit;
    }

    /**
     * The value of {@code result}, or its failure as a value with no logical form.
     */
    private static Object represent(final Result<BigInteger, ErrorDetails> result) {
        if (result instanceof Err<BigInteger, ErrorDetails>(var error)) {
            throw new Unrepresentable(error.message());
        }
        return result.value();
    }

    private static long integer(final Object value) {
        if (value instanceof Number number && !(value instanceof Float) && !(value instanceof Double)) {
            return number.longValue();
        }
        throw new Unrepresentable("a " + value.getClass().getSimpleName() + " is not an integer");
    }

    // ---- the typed path

    /**
     * {@code days} after 1970-01-01, checked within the range a timestamp may hold ({@link #RANGE}).
     */
    private static long days(final long days) {
        final long micros;
        try {
            micros = Math.multiplyExact(days, DAY);
        } catch (final ArithmeticException error) {
            throw outside();
        }
        ranged(micros);
        return days;
    }

    /**
     * An interval's bytes as an {@link Interval}: this library's 16 (signed months, days and micros) or Parquet's 12
     * (unsigned months, days and milliseconds), little endian. Months or days past an interval's 32 bits, as
     * Parquet's unsigned ones can be, have no logical form.
     */
    /**
     * The UUID of {@code value}, its 16 bytes; {@link Unrepresentable} for any other value.
     */
    private static Object uuid(final Object value) {
        if (!(value instanceof byte[] bytes) || bytes.length != 16) {
            throw new Unrepresentable("a UUID value is 16 bytes");
        }
        return Conversions.uuid(bytes);
    }

    private static Object interval(final Object value) {
        if (!(value instanceof byte[] bytes) || bytes.length != Converter.WIDE && bytes.length != Converter.NARROW) {
            throw new Unrepresentable("an interval value is " + Converter.WIDE + " or " + Converter.NARROW
                    + " bytes");
        }
        final var data = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        if (bytes.length == Converter.WIDE) {
            return new Interval(data.getInt(), data.getInt(), data.getLong());
        }
        final var months = Integer.toUnsignedLong(data.getInt());
        final var days = Integer.toUnsignedLong(data.getInt());
        final var millis = Integer.toUnsignedLong(data.getInt());
        if (months > Integer.MAX_VALUE || days > Integer.MAX_VALUE) {
            throw new Unrepresentable("INTERVAL of " + months + " months and " + days + " days is past 32 bits");
        }
        return new Interval((int) months, (int) days, millis * 1_000);
    }

    private static void ranged(final long micros) {
        if (micros < -RANGE || micros > RANGE) {
            throw outside();
        }
    }

    private static Unrepresentable outside() {
        return new Unrepresentable("the value is outside the supported date range");
    }

    // ---- the UTF-8 path

    /**
     * The values the chunk's metadata declares.
     *
     * @return the count
     */
    long declared() {
        return metadata.values();
    }

    /**
     * Fails when the pages hold more values than the chunk declares, counting the data page {@code header} before it
     * is decoded, as a page's count is the input's to choose. A tolerant read counts nothing.
     *
     * @param header a page's header
     */
    void count(final PageHeader header) {
        final var values = header.data() != null ? Integer.valueOf(header.data().values())
                : header.v2() != null ? Integer.valueOf(header.v2().values()) : null;
        if (values == null || options.tolerate()) {
            return;
        }
        slots += values;
        if (slots > metadata.values()) {
            throw Malformed.corrupt("Parquet column \"" + name + "\" pages hold more than the " + metadata.values()
                    + " values its metadata declares");
        }
    }

    /**
     * Fails for a UTF8 annotation on a type the format does not allow it on (a number or a boolean): the message
     * {@link #text} gives, which both read paths give. Fails for TIME(MILLIS), by its converted or logical type, on
     * any type but INT32, the one the format annotates with it.
     */
    void annotated() {
        final var millis = element.converted() == ConvertedType.TIME_MILLIS
                || element.logical() instanceof TimeType time && time.unit() == TimeUnit.MILLIS;
        if (millis && element.type() != ParquetType.INT32) {
            throw Malformed.corrupt("Parquet column \"" + name + "\": a TIME(MILLIS) annotation on " + element.type());
        }
        if (Converter.type(element) == DataType.STRING && element.type() != ParquetType.BYTE_ARRAY
                && element.type() != ParquetType.FIXED_LEN_BYTE_ARRAY) {
            throw Malformed.corrupt("Parquet column \"" + name + "\": a UTF8 annotation on " + element.type());
        }
    }

    /**
     * The pages of the chunk, from its dictionary page when it has one, read whole within the budget.
     */
    Pages pages() {
        return new Pages(input, Blocks.start(metadata), metadata.compressed(), metadata.codec(), options.verify(),
                options.page(),
                budget, skipped);
    }

    Decoder decoder(final boolean tolerant) {
        return new Decoder(element.type(), element, definition, repetition, tolerant, options.page());
    }

    // ---- the boxed path

    /**
     * Whether {@code type} decodes into a primitive buffer.
     */
    boolean kind(final ParquetType type) {
        return switch (type) {
            case INT32, INT64, FLOAT, DOUBLE -> true;
            case BOOLEAN -> !options.tolerate();
            default -> false;
        };
    }

    // ---- logical forms

    /**
     * A primitive buffer of {@code size} values of the column's type; booleans one byte a value.
     */
    Object allocate(final int size) {
        return switch (element.type()) {
            case INT32 -> new int[size];
            case INT64 -> new long[size];
            case FLOAT -> new float[size];
            case DOUBLE -> new double[size];
            default -> new byte[size];
        };
    }

    /**
     * {@code buffer} copied into a new one of {@code size} values.
     */
    private Object resize(final Object buffer, final int size) {
        final var out = allocate(size);
        System.arraycopy(buffer, 0, out, 0, Math.min(size, Array.getLength(buffer)));
        return out;
    }

    /**
     * The first {@code count} values of {@code buffer} as a column, with the null {@code bitmap} when given.
     */
    Column column(final Object buffer, final int count, final byte[] bitmap) {
        final var values = Array.getLength(buffer) == count ? buffer : resize(buffer, count);
        final var nulls = bitmap == null ? null : Arrays.copyOf(bitmap, (count + 7) >> 3);
        return switch (values) {
            case int[] ints -> access.integers(name, DataType.INT32, ints, nulls);
            case long[] longs -> access.integers(name, DataType.INT64, longs, nulls);
            case float[] floats -> access.floats(name, DataType.FLOAT32, floats, nulls);
            case double[] doubles -> access.floats(name, DataType.FLOAT64, doubles, nulls);
            case byte[] bytes -> {
                final var bits = new byte[(count + 7) >> 3];
                for (var i = 0; i < count; i++) {
                    bits[i >> 3] |= (byte) (bytes[i] << (i & 7));
                }
                yield access.booleans(name, count, bits, nulls);
            }
            default -> throw new IllegalStateException("No column for " + values.getClass());
        };
    }

    /**
     * Boxed values of a UTF-8 column as a {@link StringColumn}. FIXED_LEN_BYTE_ARRAY values
     * are bytes, decoded as BYTE_ARRAY text is; any other value means the annotation is on a numeric or boolean type,
     * which the format does not allow.
     */
    Column text(final List<Object> values, final boolean nullable) {
        final var fixed = element.type() == ParquetType.FIXED_LEN_BYTE_ARRAY;
        final var strings = new ArrayList<String>(values.size());
        for (final var value : values) {
            strings.add(switch (value) {
                case null -> null;
                case String string -> string;
                case byte[] bytes when fixed -> (String) Plain.value(bytes, element);
                default -> throw Malformed.corrupt("Parquet column \"" + name + "\": a UTF8 annotation on "
                        + element.type());
            });
        }
        return Malformed.unwrap(StringColumn.of(name, strings, nullable));
    }

    /**
     * A typed column in its logical form, after the typed path.
     */
    Column finish(final Column column) {
        final var logical = Converter.type(element);
        return switch (logical) {
            case DATE, TIMESTAMP, TIME, DECIMAL -> {
                final var direct = primitive(column, logical);
                yield direct != null ? direct : finish(column.values(), column.nullable());
            }
            // INT8 and INT16 decode through the INT32 buffer; narrow it to the declared width.
            case INT8, INT16 -> column.type() == logical ? column : narrow((IntegerColumn) column, logical);
            default -> column;
        };
    }

    /**
     * The integers of the typed {@code column} in their {@code logical} form, as a primitive column with no value
     * made. Null when {@code column} is not an integer column, a decimal's precision is past
     * 18, or a value has no logical form, for the boxed path to report it as it does.
     */
    private Column primitive(final Column column, final DataType logical) {
        if (!(column instanceof IntegerColumn)) {
            return null;
        }
        // From the column's first row; a column this decoder made starts at 0.
        final var buffer = access.range(column);
        final var bitmap = access.aligned(column);
        final var count = column.size();
        final var limit = logical == DataType.DECIMAL ? limit(precision()) : 0L;
        if (limit < 0) {
            return null;
        }
        final var out = new long[count];
        try {
            for (var i = 0; i < count; i++) {
                if (bitmap != null && (bitmap[i >> 3] & (1 << (i & 7))) != 0) {
                    continue;
                }
                final long value = buffer instanceof int[] ints ? ints[i] : ((long[]) buffer)[i];
                out[i] = switch (logical) {
                    case DATE -> days(value);
                    case TIMESTAMP -> stamp(value);
                    case TIME -> clock(value);
                    default -> {
                        // Bounded by the declared precision, as the boxed path is.
                        if (value <= -limit || value >= limit) {
                            throw outside();
                        }
                        yield value;
                    }
                };
            }
        } catch (final Unrepresentable error) {
            return null;
        }
        return access.primitives(name, logical, out, bitmap);
    }

    /**
     * {@code column}, read as INT32, narrowed to {@code type}, its values cut to that width.
     */
    private Column narrow(final IntegerColumn column, final DataType type) {
        final var ints = (int[]) access.range(column);
        final Object buffer;
        if (type == DataType.INT8) {
            final var bytes = new byte[ints.length];
            for (var i = 0; i < ints.length; i++) {
                bytes[i] = (byte) ints[i];
            }
            buffer = bytes;
        } else {
            final var shorts = new short[ints.length];
            for (var i = 0; i < ints.length; i++) {
                shorts[i] = (short) ints[i];
            }
            buffer = shorts;
        }
        return access.integers(name, type, buffer, access.aligned(column));
    }

    /**
     * Boxed physical values in their logical form, after the boxed path.
     */
    Column finish(final List<Object> values, final boolean nullable) {
        // A half-precision float reads as FLOAT32; it is mapped first.
        if (Converter.half(element)) {
            return floats(logical(values, DataType.FLOAT32, value -> value instanceof byte[] bytes
                    ? (Object) Converter.half(bytes) : value), DataType.FLOAT32, nullable);
        }
        final var unsigned = Converter.unsigned(element);
        if (unsigned != null) {
            final var widened = logical(values, unsigned.type(),
                    value -> Converter.reinterpret(integer(value), unsigned.bits()));
            return unsigned.type() == DataType.DECIMAL
                    ? Malformed.unwrap(ListColumn.of(name, DataType.DECIMAL, widened, nullable))
                    : integers(widened, unsigned.type(), nullable);
        }
        final var logical = Converter.type(element);
        return switch (logical) {
            case DATE -> listed(logical, logical(values, logical, value -> Conversions.date(days(integer(value)))),
                    nullable);
            case TIMESTAMP -> listed(logical, logical(values, logical, this::timestamp), nullable);
            case TIME -> listed(logical, logical(values, logical, this::time), nullable);
            case INTERVAL -> listed(logical, logical(values, logical, Columns::interval), nullable);
            case UUID -> listed(logical, logical(values, logical, Columns::uuid), nullable);
            case DECIMAL -> {
                // Bounded by the declared precision before conversion.
                final var precision = precision();
                yield listed(logical, logical(values, logical, value -> represent(value instanceof byte[] bytes
                        ? Conversions.unscaled(bytes, precision)
                        : Conversions.unscaled(BigInteger.valueOf(integer(value)), precision))), nullable);
            }
            case INT8, INT16, INT32, INT64 -> integers(values, logical, nullable);
            case FLOAT32, FLOAT64 -> floats(values, logical, nullable);
            case BOOLEAN -> booleans(values, nullable);
            default -> listed(logical, values, nullable);
        };
    }

    /**
     * The declared precision of a decimal column, or the most a decimal holds when none is declared.
     */
    private int precision() {
        return element.logical() instanceof DecimalType declared && declared.precision() != null
                ? declared.precision()
                : element.precision() != null ? element.precision() : Conversions.MAX_PRECISION;
    }

    private Column listed(final DataType type, final List<Object> values, final boolean nullable) {
        // A value with no logical form is null in tolerant mode, so the column may hold nulls it did not declare.
        return Malformed.unwrap(ListColumn.of(name, type, values, nullable || values.contains(null)));
    }

    /**
     * Integer values as a column of {@code type}, each cut to its width.
     */
    // Each fills only the array its type keeps, with no wider array narrowed after.
    private Column integers(final List<Object> values, final DataType type, final boolean nullable) {
        final var count = values.size();
        final var bitmap = nullable ? new byte[(count + 7) >> 3] : null;
        final Object buffer = switch (type) {
            case INT8 -> new byte[count];
            case INT16 -> new short[count];
            case INT32 -> new int[count];
            default -> new long[count];
        };
        for (var i = 0; i < count; i++) {
            final var value = values.get(i);
            if (value == null) {
                bitmap[i >> 3] |= (byte) (1 << (i & 7));
                continue;
            }
            final var number = number(value, type).longValue();
            switch (buffer) {
                case byte[] out -> out[i] = (byte) number;
                case short[] out -> out[i] = (short) number;
                case int[] out -> out[i] = (int) number;
                case long[] out -> out[i] = number;
                default -> throw new IllegalStateException("Not an integer buffer: " + buffer.getClass());
            }
        }
        return access.integers(name, type, buffer, bitmap);
    }

    private Column floats(final List<Object> values, final DataType type, final boolean nullable) {
        final var count = values.size();
        final var bitmap = nullable ? new byte[(count + 7) >> 3] : null;
        final var single = type == DataType.FLOAT32;
        final var doubles = single ? null : new double[count];
        final var floats = single ? new float[count] : null;
        for (var i = 0; i < count; i++) {
            final var value = values.get(i);
            if (value == null) {
                bitmap[i >> 3] |= (byte) (1 << (i & 7));
            } else if (single) {
                floats[i] = number(value, type).floatValue();
            } else {
                doubles[i] = number(value, type).doubleValue();
            }
        }
        return access.floats(name, type, single ? floats : doubles, bitmap);
    }

    private Column booleans(final List<Object> values, final boolean nullable) {
        final var count = values.size();
        final var bitmap = nullable ? new byte[(count + 7) >> 3] : null;
        final var bits = new byte[(count + 7) >> 3];
        for (var i = 0; i < count; i++) {
            switch (values.get(i)) {
                case null -> bitmap[i >> 3] |= (byte) (1 << (i & 7));
                case Boolean flag -> {
                    if (flag) {
                        bits[i >> 3] |= (byte) (1 << (i & 7));
                    }
                }
                default -> throw mismatch(values.get(i), DataType.BOOLEAN);
            }
        }
        return access.booleans(name, count, bits, bitmap);
    }

    /**
     * {@code value} as a number, or CORRUPT for a value of another kind in a numeric column.
     */
    private Number number(final Object value, final DataType type) {
        if (value instanceof Number number) {
            return number;
        }
        throw mismatch(value, type);
    }

    Malformed mismatch(final Object value, final DataType type) {
        return Malformed.corrupt("Parquet column \"" + name + "\": a " + value.getClass().getSimpleName()
                + " value in a " + type.label() + " column");
    }

    /**
     * Each non-null value through {@code convert}, as {@code logical}. A value with no
     * logical form is CORRUPT, or null in tolerant mode.
     */
    private List<Object> logical(final List<Object> values, final DataType logical,
            final Function<Object, Object> convert) {
        final var out = new ArrayList<Object>(values.size());
        for (var i = 0; i < values.size(); i++) {
            final var value = values.get(i);
            if (value == null) {
                out.add(null);
                continue;
            }
            try {
                out.add(convert.apply(value));
            } catch (final Unrepresentable error) {
                if (!options.tolerate()) {
                    throw Malformed.corrupt("Cannot represent " + logical.label() + " value at row " + i
                            + " in column \"" + name + "\": " + error.getMessage()
                            + " (set ParquetOptions.tolerate to coerce to null)");
                }
                out.add(null);
            }
        }
        return out;
    }

    /**
     * A timestamp of INT96, or of milliseconds, microseconds or nanoseconds by the column's annotations.
     */
    private Object timestamp(final Object value) {
        if (element.type() != ParquetType.INT96) {
            return Conversions.timestamp(stamp(integer(value)));
        }
        if (!(value instanceof byte[] bytes) || bytes.length != 12) {
            throw new Unrepresentable("an INT96 value is 12 bytes");
        }
        final var nanos = (bytes[0] & 0xFFL) | (bytes[1] & 0xFFL) << 8 | (bytes[2] & 0xFFL) << 16
                | (bytes[3] & 0xFFL) << 24 | (bytes[4] & 0xFFL) << 32 | (bytes[5] & 0xFFL) << 40
                | (bytes[6] & 0xFFL) << 48 | (bytes[7] & 0xFFL) << 56;
        final var day = (bytes[8] & 0xFF) | (bytes[9] & 0xFF) << 8 | (bytes[10] & 0xFF) << 16
                | (bytes[11] & 0xFF) << 24;
        // Nanoseconds of a day, checked to lie within one day.
        if (nanos < 0 || nanos >= DAY * 1000) {
            throw new Unrepresentable("INT96 nanoseconds of day " + nanos + " is out of range");
        }
        final long micros;
        try {
            micros = Math.addExact(Math.multiplyExact(day - JULIAN, DAY), nanos / 1000);
        } catch (final ArithmeticException error) {
            throw outside();
        }
        ranged(micros);
        return Conversions.timestamp(micros);
    }

    /**
     * A timestamp of {@code count} milliseconds, microseconds or nanoseconds by the annotations, in microseconds.
     */
    private long stamp(final long count) {
        final var unit = element.logical() instanceof TimestampType stamp ? stamp.unit() : null;
        final long micros;
        if (element.converted() == ConvertedType.TIMESTAMP_MILLIS || unit == TimeUnit.MILLIS) {
            try {
                micros = Math.multiplyExact(count, 1000L);
            } catch (final ArithmeticException error) {
                throw outside();
            }
        } else if (unit == TimeUnit.NANOS) {
            // Truncated toward zero.
            micros = count / 1000;
        } else {
            micros = count;
        }
        ranged(micros);
        return micros;
    }

    /**
     * A time of day of milliseconds, microseconds or nanoseconds; outside a day it has no form.
     */
    private Object time(final Object value) {
        return Conversions.time(clock(integer(value)));
    }

    /**
     * A time of day of {@code count} milliseconds, microseconds or nanoseconds, in microseconds, within a day.
     */
    private long clock(final long count) {
        final var unit = element.logical() instanceof TimeType time ? time.unit() : null;
        final var millis = element.converted() == ConvertedType.TIME_MILLIS || unit == TimeUnit.MILLIS;
        // Milliseconds past a day are refused before they are multiplied, so a count whose microseconds would wrap
        // a long cannot land inside a day.
        // A negative count of any unit is before midnight: refused before nanoseconds are divided toward zero, which
        // would make -999 to -1 midnight.
        if (count < 0 || millis && count >= DAY / 1000) {
            throw new Unrepresentable("TIME value " + count + " is outside a day");
        }
        final var micros = millis ? count * 1000 : unit == TimeUnit.NANOS ? count / 1000 : count;
        if (micros < 0 || micros >= DAY) {
            throw new Unrepresentable("TIME value " + count + " is outside a day");
        }
        return micros;
    }

    /**
     * What the UTF-8 path leaves to the boxed path.
     */
    static final class Fallback extends RuntimeException {

        static final Fallback INSTANCE = new Fallback();
        private static final long serialVersionUID = 1L;

        private Fallback() {
            super(null, null, false, false);
        }
    }

    /**
     * A string column's values while it is read, grown by doubling. Each row holds its own
     * UTF-8 bytes or, for a row of a dictionary-encoded page, its index into {@link #dictionary}, whose bytes are
     * copied only when a column is built, after its size is known.
     */
    static final class Strings {

        private int[] offsets = new int[1024];
        private byte[] bytes = new byte[16384];
        private byte[] nulls;
        private int rows;

        /**
         * The entries {@link #codes} index: the chunk's one dictionary.
         */
        private Strings dictionary;

        /**
         * Each row's index into {@link #dictionary}, or -1 for a row holding its own bytes; null until one refers.
         */
        private int[] codes;

        Strings(final boolean nullable) {
            this.nulls = nullable ? new byte[128] : null;
        }

        /**
         * Append {@code source[start, start + length)} as the next value.
         */
        void add(final byte[] source, final int start, final int length) {
            final var at = offsets[rows];
            final var end = (long) at + length;
            if (end > LONGEST) {
                throw Fallback.INSTANCE;
            }
            if (end > bytes.length) {
                var size = bytes.length * 2L;
                while (size < end) {
                    size *= 2;
                }
                bytes = Arrays.copyOf(bytes, (int) Math.min(size, LONGEST));
            }
            System.arraycopy(source, start, bytes, at, length);
            row((int) end);
        }

        /**
         * Append entry {@code index} of {@code entries} as the next value, by reference.
         */
        void refer(final Strings entries, final int index) {
            dictionary = entries;
            if (codes == null) {
                codes = new int[offsets.length];
                Arrays.fill(codes, 0, rows, -1);
            }
            final var row = rows;
            row(offsets[row]);
            codes[row] = index;
        }

        void none() {
            final var row = rows;
            row(offsets[row]);
            nulls[row >> 3] |= (byte) (1 << (row & 7));
        }

        private void row(final int end) {
            if (rows + 2 > offsets.length) {
                if (offsets.length * 2L > LONGEST) {
                    throw Fallback.INSTANCE;
                }
                offsets = Arrays.copyOf(offsets, offsets.length * 2);
                if (nulls != null) {
                    nulls = Arrays.copyOf(nulls, offsets.length >> 3);
                }
                if (codes != null) {
                    codes = Arrays.copyOf(codes, offsets.length);
                }
            }
            if (codes != null) {
                codes[rows] = -1;
            }
            rows++;
            offsets[rows] = end;
        }

        /**
         * The number of values appended.
         */
        int rows() {
            return rows;
        }

        /**
         * Append {@code value}, encoded as UTF-8.
         */
        void text(final String value) {
            final var encoded = value.getBytes(StandardCharsets.UTF_8);
            add(encoded, 0, encoded.length);
        }

        /**
         * Rows {@code start} to {@code start + count} as a column of their own.
         */
        StringColumn slice(final int start, final int count, final String name, final Access access) {
            if (codes != null) {
                return gather(start, count, name, access);
            }
            final var base = offsets[start];
            final var rebased = new int[count + 1];
            for (var i = 1; i <= count; i++) {
                rebased[i] = offsets[start + i] - base;
            }
            return access.strings(name, rebased, Arrays.copyOfRange(bytes, base, offsets[start + count]),
                    flags(start, count));
        }

        /**
         * Rows {@code start} to {@code start + count} with each dictionary row's bytes copied from
         * {@link #dictionary}. Their size is summed first, so a column past what a string
         * column holds fails before anything is copied.
         */
        private StringColumn gather(final int start, final int count, final String name, final Access access) {
            final var entries = dictionary.offsets;
            final var rebased = new int[count + 1];
            var total = 0L;
            for (var i = 0; i < count; i++) {
                final var row = start + i;
                final var code = codes[row];
                total += code < 0 ? offsets[row + 1] - offsets[row] : entries[code + 1] - entries[code];
                if (total > LONGEST) {
                    // A string column holds at most 2 GiB of text.
                    throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "string column past 2 GiB"));
                }
                rebased[i + 1] = (int) total;
            }
            final var out = new byte[(int) total];
            for (var i = 0; i < count; i++) {
                final var row = start + i;
                final var code = codes[row];
                final var length = rebased[i + 1] - rebased[i];
                if (code < 0) {
                    System.arraycopy(bytes, offsets[row], out, rebased[i], length);
                } else {
                    System.arraycopy(dictionary.bytes, entries[code], out, rebased[i], length);
                }
            }
            return access.strings(name, rebased, out, flags(start, count));
        }

        /**
         * The null flags of rows {@code start} to {@code start + count}, from bit 0, or null for no nulls.
         */
        private byte[] flags(final int start, final int count) {
            if (nulls == null) {
                return null;
            }
            final var flags = new byte[(count + 7) >> 3];
            for (var i = 0; i < count; i++) {
                final var row = start + i;
                if ((nulls[row >> 3] & (1 << (row & 7))) != 0) {
                    flags[i >> 3] |= (byte) (1 << (i & 7));
                }
            }
            return flags;
        }

        /**
         * Remove the first {@code count} rows, moving the rest to the front.
         */
        void drop(final int count) {
            final var base = offsets[count];
            final var remaining = rows - count;
            System.arraycopy(bytes, base, bytes, 0, offsets[rows] - base);
            for (var i = 0; i <= remaining; i++) {
                offsets[i] = offsets[count + i] - base;
            }
            if (codes != null) {
                System.arraycopy(codes, count, codes, 0, remaining);
            }
            if (nulls != null) {
                for (var i = 0; i < rows; i++) {
                    final var row = count + i;
                    if (i < remaining && (nulls[row >> 3] & (1 << (row & 7))) != 0) {
                        nulls[i >> 3] |= (byte) (1 << (i & 7));
                    } else {
                        nulls[i >> 3] &= (byte) ~(1 << (i & 7));
                    }
                }
            }
            rows = remaining;
        }

        /**
         * The column, its buffers copied down to their used size.
         */
        StringColumn build(final String name, final Access access) {
            if (codes != null) {
                return gather(0, rows, name, access);
            }
            return access.strings(name, Arrays.copyOf(offsets, rows + 1), Arrays.copyOf(bytes, offsets[rows]),
                    nulls == null ? null : Arrays.copyOf(nulls, (rows + 7) >> 3));
        }
    }

    /**
     * Appends the values of a flat UTF-8 column's pages to {@link Strings} as byte ranges. {@link #page} throws {@link
     * Fallback} for what it leaves to the boxed path: an encoding other than PLAIN, dictionary or
     * DELTA_LENGTH_BYTE_ARRAY, malformed UTF-8 (which the boxed path reads as replacement characters), or levels that
     * disagree with the page's value count.
     */
    static final class Text {

        private final int definition;
        private Strings entries;

        /**
         * Whether a dictionary page has arrived, so an indexed page with no usable dictionary is malformed text.
         */
        private boolean seen;
        private int[] indices = new int[0];
        private int[] starts = new int[0];
        private int[] lengths = new int[0];

        Text(final int definition) {
            this.definition = definition;
        }

        /**
         * The rows, values and nulls, {@code body} holds.
         */
        static int slots(final Body body) {
            return body.definitions() != null ? body.definitions().length : body.values();
        }

        void dictionary(final PageHeader header, final byte[] data) {
            seen = true;
            entries = null;
            if (header.dictionary() == null) {
                throw Malformed.corrupt("Dictionary page without its header");
            }
            final var count = header.dictionary().values();
            if (count < 0 || count > data.length / 4) {
                throw Malformed.corrupt("Implausible dictionary size " + count);
            }
            reserve(count);
            plain(data, 0, data.length, count);
            final var strings = new Strings(false);
            for (var i = 0; i < count; i++) {
                strings.add(data, starts[i], lengths[i]);
            }
            entries = strings;
        }

        void page(final Body body, final Strings out) {
            final var levels = body.definitions();
            final var count = slots(body);
            final var present = body.present();
            var expected = count;
            if (levels != null) {
                expected = 0;
                for (var i = 0; i < count; i++) {
                    if (levels[i] == definition) {
                        expected++;
                    }
                }
            }
            if (expected != present) {
                throw Fallback.INSTANCE;
            }
            reserve(present);
            // Locate each present value as a byte range of the source.
            final byte[] source;
            switch (body.encoding()) {
                case PLAIN -> {
                    source = body.data();
                    plain(source, body.offset(), body.length(), present);
                }
                case PLAIN_DICTIONARY, RLE_DICTIONARY -> {
                    if (entries == null) {
                        if (seen) {
                            throw Fallback.INSTANCE;
                        }
                        throw Malformed.corrupt("Dictionary encoding without dictionary page");
                    }
                    if (indices.length < present) {
                        indices = new int[present];
                    }
                    final var decoded = Dictionary.indices(body.data(), body.offset(), body.length(), present,
                            indices);
                    if (decoded < present) {
                        throw Malformed.corrupt("Dictionary index run shorter than declared: " + decoded + " < "
                                + present);
                    }
                    for (var i = 0; i < present; i++) {
                        final var index = indices[i];
                        if (index < 0 || index >= entries.rows) {
                            throw Malformed.corrupt("Dictionary index out of bounds: " + index);
                        }
                    }
                    // Each value by reference: its bytes are copied when a column is built, and were checked as
                    // UTF-8 once, with the dictionary.
                    var next = 0;
                    for (var i = 0; i < count; i++) {
                        if (levels == null || levels[i] == definition) {
                            out.refer(entries, indices[next++]);
                        } else {
                            out.none();
                        }
                    }
                    return;
                }
                case DELTA_LENGTH_BYTE_ARRAY -> {
                    source = body.data();
                    lengths(source, body.offset(), body.length(), present);
                }
                default -> throw Fallback.INSTANCE;
            }
            var next = 0;
            for (var i = 0; i < count; i++) {
                if (levels == null || levels[i] == definition) {
                    out.add(source, starts[next], lengths[next]);
                    next++;
                } else {
                    out.none();
                }
            }
        }

        /**
         * {@code page} opened to be read a window at a time ({@link #window}), or null for a page {@link #page} reads
         * whole: another encoding, a dictionary that is not usable text, or PLAIN values that do not fill the page as
         * UTF-8.
         */
        Window open(final Decoder.Open page) {
            switch (page.encoding()) {
                case PLAIN_DICTIONARY, RLE_DICTIONARY -> {
                    if (entries == null) {
                        return null;
                    }
                    return new Window(page, Dictionary.stream(page.data(), page.offset(), page.length()));
                }
                case PLAIN -> {
                    // Each value takes at least its 4-byte length.
                    final var bound = page.length() / 4;
                    final var starts = new int[bound];
                    final var lengths = new int[bound];
                    final var data = page.data();
                    final var end = page.offset() + page.length();
                    var at = page.offset();
                    var located = 0;
                    while (located < bound && at + 4 <= end) {
                        final var size = (data[at] & 0xFF) | (data[at + 1] & 0xFF) << 8
                                | (data[at + 2] & 0xFF) << 16 | (data[at + 3] & 0xFF) << 24;
                        if (size < 0 || (long) at + 4 + size > end || !Encodings.valid(data, at + 4, at + 4 + size)) {
                            break;
                        }
                        starts[located] = at + 4;
                        lengths[located++] = size;
                        at += 4 + size;
                    }
                    if (at != end) {
                        return null;
                    }
                    return new Window(page, null, starts, lengths, located, null);
                }
                default -> {
                    return null;
                }
            }
        }

        /**
         * Append a window of {@code page}'s rows to {@code out}: {@code count} rows, {@code present} of them not
         * NULL by {@code levels} (all, when null).
         */
        void window(final Window page, final int[] levels, final int count, final int present, final Strings out) {
            if (page.indices != null) {
                if (indices.length < present) {
                    indices = new int[present];
                }
                final var read = page.indices.read(indices, 0, present);
                if (read < present) {
                    throw Malformed.corrupt("Dictionary index run shorter than declared: " + read + " < " + present);
                }
                for (var i = 0; i < present; i++) {
                    if (indices[i] < 0 || indices[i] >= entries.rows) {
                        throw Malformed.corrupt("Dictionary index out of bounds: " + indices[i]);
                    }
                }
                var next = 0;
                for (var i = 0; i < count; i++) {
                    if (levels == null || levels[i] == definition) {
                        out.refer(entries, indices[next++]);
                    } else {
                        out.none();
                    }
                }
                return;
            }
            if (page.value + present > page.located) {
                throw Malformed.corrupt("Corrupt page: definition levels claim more present values than the "
                        + page.located + " it holds");
            }
            var next = page.value;
            for (var i = 0; i < count; i++) {
                if (levels == null || levels[i] == definition) {
                    out.add(page.page.data(), page.starts[next], page.lengths[next]);
                    next++;
                } else {
                    out.none();
                }
            }
            page.value = next;
        }

        private void reserve(final int count) {
            if (starts.length < count) {
                starts = new int[count];
                lengths = new int[count];
            }
        }

        /**
         * The ranges of the first {@code count} PLAIN byte arrays, each checked as UTF-8.
         */
        private void plain(final byte[] data, final int offset, final int length, final int count) {
            final var end = offset + length;
            var at = offset;
            for (var i = 0; i < count; i++) {
                if (at + 4 > end) {
                    throw Fallback.INSTANCE;
                }
                final var size = (data[at] & 0xFF) | (data[at + 1] & 0xFF) << 8 | (data[at + 2] & 0xFF) << 16
                        | (data[at + 3] & 0xFF) << 24;
                at += 4;
                if (size < 0 || (long) at + size > end) {
                    throw Fallback.INSTANCE;
                }
                range(data, i, at, size);
                at += size;
            }
        }

        /**
         * The ranges of the first {@code count} DELTA_LENGTH_BYTE_ARRAY values (a DELTA_BINARY_PACKED stream of
         * lengths, then the bytes end to end), each checked as UTF-8.
         */
        private void lengths(final byte[] data, final int offset, final int length, final int count) {
            if (count == 0) {
                return;
            }
            final var end = offset + length;
            final var stream = new ByteReader(data, offset, length, "DELTA_BINARY_PACKED stream");
            final var sizes = Delta.decode(stream, count, 64);
            if (sizes.length < count) {
                throw Fallback.INSTANCE;
            }
            var at = stream.position();
            for (var i = 0; i < count; i++) {
                final var size = sizes[i];
                // As size > length - position: a size near 2^63 wraps at + size negative.
                if (size < 0 || size > end - at) {
                    throw Fallback.INSTANCE;
                }
                range(data, i, at, (int) size);
                at += (int) size;
            }
        }

        /**
         * Records value {@code index} at {@code data[at, at + size)}, once it is checked as UTF-8.
         */
        private void range(final byte[] data, final int index, final int at, final int size) {
            if (!Encodings.valid(data, at, at + size)) {
                throw Fallback.INSTANCE;
            }
            starts[index] = at;
            lengths[index] = size;
        }
    }

    /**
     * A value with no logical form.
     */
    private static final class Unrepresentable extends RuntimeException {

        private static final long serialVersionUID = 1L;

        Unrepresentable(final String message) {
            super(message, null, false, false);
        }
    }
}
