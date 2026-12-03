package com.libdbm.bigdata.core.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;

import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.function.Function;
import java.util.regex.Pattern;

/**
 * Partition value encoding. There are two conventions, and they are not interchangeable:
 *
 * <ul>
 *   <li>the Hive {@code col=value} path segment, shared by the Delta and Iceberg writers and the Delta and Dataset
 *       readers ({@link #encode}, {@link #isNullPath});
 *   <li>the Delta protocol's {@code partitionValues} map ({@link #value}, {@link #decode}, {@link #isNullValue}), whose
 *       rules are fixed by the spec's Partition Value Serialization.
 * </ul>
 *
 * <p>Conflating them would send a null partition value to Spark as the literal text of the Hive marker.
 */
public final class Partitions {

    /**
     * The marker Hive and Spark write in a {@code col=value} path segment for a null value.
     */
    public static final String HIVE = "__HIVE_DEFAULT_PARTITION__";

    /**
     * Characters Hive and Spark escape in a path segment: path metacharacters and what a URI treats specially.
     */
    private static final String SPECIAL = "\"#%'*/:=?\\{[]^";

    /**
     * A partition integer: decimal digits, with an optional minus.
     */
    private static final Pattern INTEGER = Pattern.compile("^-?[0-9]+$");

    /**
     * A partition date: {@code yyyy-MM-dd}, the year of four digits or more.
     */
    private static final Pattern DATE = Pattern.compile("^-?[0-9]{4,}-[0-9]{2}-[0-9]{2}$");

    /**
     * A Hive directory integer in canonical form: no sign but a minus, no leading zero.
     */
    private static final Pattern CANONICAL = Pattern.compile("^-?(0|[1-9][0-9]*)$");

    /**
     * A Hive directory number: a canonical integer part, with an optional fraction and exponent.
     */
    private static final Pattern NUMBER = Pattern.compile("^-?(0|[1-9][0-9]*)(\\.[0-9]+)?([eE][-+]?[0-9]+)?$");

    private Partitions() {
    }

    /**
     * Whether {@code text} is an integer as a Hive directory name is inferred one: decimal digits in canonical form
     * that fit 64 bits, so {@code z=02134} (a ZIP code) stays text, as DuckDB keeps it, and {@code +5} or {@code 0x10}
     * are text too.
     *
     * @param text a partition value
     * @return whether it infers as an integer
     */
    public static boolean integer(final String text) {
        if (!CANONICAL.matcher(text).matches()) {
            return false;
        }
        try {
            Long.parseLong(text);
            return true;
        } catch (final NumberFormatException overflow) {
            return false;
        }
    }

    /**
     * Whether {@code text} is a finite number as a Hive directory name is inferred one: its integer part in canonical
     * form, as for {@link #integer}, with an optional fraction and exponent; {@code NaN} and a number past the double
     * range are text.
     *
     * @param text a partition value
     * @return whether it infers as a number
     */
    public static boolean number(final String text) {
        return NUMBER.matcher(text).matches() && Double.isFinite(Double.parseDouble(text));
    }

    /**
     * {@code table} with a column for each of {@code fields} it lacks, every row holding the {@code value} of that
     * field, which is asked only for a field added. A column {@code table} already has
     * wins, a file's own column over a partition's. The schema's and the table's metadata are kept.
     *
     * @param table  the rows
     * @param fields the constant columns' fields, in order
     * @param value  the value of a field added
     * @return the table, or the failure to build a column of a value that does not fit its field
     */
    public static Result<Table, ErrorDetails> constants(final Table table, final List<Field> fields,
            final Function<Field, Object> value) {
        final var columns = new ArrayList<Column>(table.columns());
        final var schema = new ArrayList<Field>(table.schema().fields());
        for (final var field : fields) {
            if (table.schema().has(field.name())) {
                continue;
            }
            final var column = Columns.of(field, Collections.nCopies(table.size(), value.apply(field)));
            if (!(column instanceof Ok<Column, ErrorDetails>(var made))) {
                return column.cast();
            }
            columns.add(made);
            schema.add(field);
        }
        if (columns.size() == table.width()) {
            return Result.ok(table);
        }
        return Table.of(table.name(), columns, new Schema(schema, table.schema().metadata()), table.metadata());
    }

    /**
     * {@code value} for a path segment without a type: null is the Hive marker, else its text, escaped.
     */
    public static String encode(final Object value) {
        return value == null ? HIVE : escape(value.toString());
    }

    /**
     * {@code value} of {@code type} for a {@code col=value} path segment: null is the Hive marker, else the text
     * {@link #value} gives (a date as {@code 2024-01-01}, a decimal at {@code scale} as {@code 1.50}), escaped. This
     * names a directory; a Delta action's {@code partitionValues} map uses {@link #value}.
     */
    public static String encode(final Object value, final DataType type, final int scale) {
        return value == null ? HIVE : escape(value(value, type, scale));
    }

    /**
     * Hive path escaping for a segment value: each special or control character becomes {@code %XX} (uppercase
     * hex), so {@code 50%} reads back and {@code a/b} does not become a nested directory. Non-ASCII stays raw.
     */
    public static String escape(final String value) {
        final var out = new StringBuilder(value.length());
        for (var i = 0; i < value.length(); i++) {
            final var unit = value.charAt(i);
            if (unit < 0x20 || unit == 0x7f || SPECIAL.indexOf(unit) >= 0) {
                out.append('%').append(String.format(Locale.ROOT, "%02X", (int) unit));
            } else {
                out.append(unit);
            }
        }
        return out.toString();
    }

    /**
     * The inverse of {@link #escape}: decodes {@code %XX}, keeping a malformed sequence literally. The escaped bytes
     * are UTF-8 ({@code %C3%A9} is {@code é}), as Hive and DuckDB write them; escapes that are not UTF-8 read
     * one character a byte.
     */
    public static String unescape(final String value) {
        if (value.indexOf('%') < 0) {
            return value;
        }
        final var bytes = new ByteArrayOutputStream(value.length());
        final var out = new StringBuilder(value.length());
        // The text since the last escape, encoded whole so a surrogate pair stays one character.
        var run = 0;
        for (var i = 0; i < value.length(); i++) {
            final var unit = value.charAt(i);
            if (unit == '%' && i + 3 <= value.length() && HexFormat.isHexDigit(value.charAt(i + 1))
                    && HexFormat.isHexDigit(value.charAt(i + 2))) {
                bytes.writeBytes(value.substring(run, i).getBytes(StandardCharsets.UTF_8));
                final var code = Integer.parseInt(value.substring(i + 1, i + 3), 16);
                bytes.write(code);
                out.append((char) code);
                i += 2;
                run = i + 1;
                continue;
            }
            out.append(unit);
        }
        bytes.writeBytes(value.substring(run).getBytes(StandardCharsets.UTF_8));
        final var encoded = bytes.toByteArray();
        return Encodings.valid(encoded, 0, encoded.length) ? new String(encoded, StandardCharsets.UTF_8)
                : out.toString();
    }

    /**
     * Whether every {@code %} of {@code value} starts a two-hex-digit escape and the escaped bytes, with the text
     * around them, decode as UTF-8: a value {@link #unescape} reads without its fallback to the text as it is.
     *
     * @param value a percent-encoded partition value
     * @return false for a malformed escape or bytes that are not UTF-8
     */
    public static boolean escaped(final String value) {
        if (value.indexOf('%') < 0) {
            return true;
        }
        final var bytes = new ByteArrayOutputStream(value.length());
        var run = 0;
        for (var i = 0; i < value.length(); i++) {
            if (value.charAt(i) != '%') {
                continue;
            }
            if (i + 3 > value.length() || !HexFormat.isHexDigit(value.charAt(i + 1))
                    || !HexFormat.isHexDigit(value.charAt(i + 2))) {
                return false;
            }
            bytes.writeBytes(value.substring(run, i).getBytes(StandardCharsets.UTF_8));
            bytes.write(Integer.parseInt(value.substring(i + 1, i + 3), 16));
            i += 2;
            run = i + 1;
        }
        bytes.writeBytes(value.substring(run).getBytes(StandardCharsets.UTF_8));
        final var encoded = bytes.toByteArray();
        return Encodings.valid(encoded, 0, encoded.length);
    }

    /**
     * Whether a raw path segment value is null: absent, the Hive marker, or the legacy literal {@code null}.
     */
    public static boolean isNullPath(final String value) {
        return value == null || value.equals(HIVE) || value.equals("null");
    }

    /**
     * Whether a {@code partitionValues} map entry is null: a null value or the empty string, as the Delta protocol
     * says. The text {@code "null"} and the Hive marker are strings there, as
     * other engines read them; the marker means NULL only in a directory name ({@link #isNullPath}).
     */
    public static boolean isNullValue(final String value) {
        return value == null || value.isEmpty();
    }

    /**
     * {@code value} for a Delta {@code partitionValues} map, per the protocol: null is the empty string; a date
     * {@code yyyy-MM-dd}; a timestamp ISO-8601 in UTC; a decimal written out at {@code scale}; binary as escaped
     * bytes ({@code \u0001}); anything else its own string form. Not the Hive marker: Spark casts this string to the
     * column's type, so the marker would read back as text.
     */
    public static String value(final Object value, final DataType type, final int scale) {
        if (value == null) {
            return "";
        }
        return switch (type) {
            case DATE -> value instanceof Instant instant ? date(instant) : value.toString();
            case TIMESTAMP -> value instanceof Instant instant ? timestamp(instant) : value.toString();
            case DECIMAL -> value instanceof BigInteger unscaled ? Conversions.format(unscaled, scale)
                    : value.toString();
            case BINARY -> {
                if (!(value instanceof byte[] bytes)) {
                    yield value.toString();
                }
                final var out = new StringBuilder(bytes.length * 6);
                for (final var unit : bytes) {
                    out.append(String.format(Locale.ROOT, "\\u%04x", unit & 0xff));
                }
                yield out.toString();
            }
            default -> value.toString();
        };
    }

    private static String date(final Instant value) {
        final var day = value.atOffset(ZoneOffset.UTC);
        return year(day.getYear()) + "-" + pad(day.getMonthValue(), 2) + "-" + pad(day.getDayOfMonth(), 2);
    }

    /**
     * A UTC time as ISO-8601 text: milliseconds, and microseconds only when set.
     */
    private static String timestamp(final Instant value) {
        final var time = value.atOffset(ZoneOffset.UTC);
        final var micros = time.getNano() / 1_000;
        return date(value) + "T" + pad(time.getHour(), 2) + ":" + pad(time.getMinute(), 2) + ":"
                + pad(time.getSecond(), 2) + "." + pad(micros / 1_000, 3)
                + (micros % 1_000 == 0 ? "" : pad(micros % 1_000, 3)) + "Z";
    }

    private static String year(final int year) {
        return year >= 0 && year <= 9999 ? pad(year, 4) : (year < 0 ? "-" : "+") + pad(Math.abs(year), 6);
    }

    private static String pad(final int value, final int width) {
        final var text = Integer.toString(value);
        return text.length() >= width ? text : "0".repeat(width - text.length()) + text;
    }

    /**
     * A {@code partitionValues} entry parsed into {@code type}, the one codec for every read and mutation path.
     * Malformed input is {@link Kind#CORRUPT}, naming the column, type and text, rather than fabricating a value from
     * corrupt or foreign metadata. The forms are strict: an integer is decimal
     * digits ({@code 0x10}, {@code +5} and {@code " 5"} are malformed), a float has no surrounding whitespace, and a
     * date is {@code yyyy-MM-dd} naming a real day, rebuilt as UTC midnight of it; an unzoned timestamp
     * (delta-rs writes {@code yyyy-MM-dd HH:mm:ss.SSSSSS}, the UTC wall-clock time) is read at UTC, whatever the host's
     * zone. Any other type but a string (an interval, a time, a nested type) is
     * {@link Kind#UNSUPPORTED}, naming it, rather than a string in a column of that type. {@code column} may be null.
     */
    public static Result<Object, ErrorDetails> decode(final String value, final DataType type, final int scale,
            final String column) {
        if (isNullValue(value)) {
            return Result.ok(null);
        }
        return switch (type) {
            case INT8, INT16, INT32, INT64 -> !INTEGER.matcher(value).matches() ? bad(value, type, column)
                    : Conversions.integral(value).<Result<Object, ErrorDetails>>map(Result::ok)
                            .orElseGet(() -> bad(value, type, column));
            case FLOAT32, FLOAT64 -> !value.strip().equals(value) ? bad(value, type, column)
                    : Conversions.floating(value).<Result<Object, ErrorDetails>>map(Result::ok)
                            .orElseGet(() -> bad(value, type, column));
            case BOOLEAN -> value.equals("true") ? Result.ok(true)
                    : value.equals("false") ? Result.ok(false) : bad(value, type, column);
            case DATE -> !DATE.matcher(value).matches() ? bad(value, type, column) : Conversions.parse(value)
                    .<Result<Object, ErrorDetails>>map(at -> Result.ok(Conversions.day(at)))
                    .orElseGet(() -> bad(value, type, column));
            case TIMESTAMP -> Conversions.parse(value).<Result<Object, ErrorDetails>>map(Result::ok)
                    .orElseGet(() -> bad(value, type, column));
            case DECIMAL -> Conversions.unscaled(value, scale).map(unscaled -> (Object) unscaled);
            case BINARY -> binary(value, type, column);
            case STRING -> Result.ok(value);
            default -> Result.fail(Kind.UNSUPPORTED, "A partition value of type " + type + " cannot be read"
                    + (column == null ? "" : " (column \"" + column + "\")"));
        };
    }

    /**
     * The escaped form {@link #value} writes for binary: {@code \u0001\u0002}.
     */
    private static Result<Object, ErrorDetails> binary(final String value, final DataType type, final String column) {
        if (value.length() % 6 != 0) {
            return bad(value, type, column);
        }
        final var out = new byte[value.length() / 6];
        for (var i = 0; i < value.length(); i += 6) {
            final var digits = value.substring(i + 2, i + 6);
            if (!value.startsWith("\\u", i) || !digits.chars().allMatch(HexFormat::isHexDigit)) {
                return bad(value, type, column);
            }
            out[i / 6] = (byte) Integer.parseInt(digits, 16);
        }
        return Result.ok(out);
    }

    private static Result<Object, ErrorDetails> bad(final String value, final DataType type, final String column) {
        return Result.fail(Kind.CORRUPT, "Malformed partition value \"" + value + "\""
                + (column == null ? "" : " for column \"" + column + "\"") + " (declared type " + type + ")");
    }
}
