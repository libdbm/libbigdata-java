package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.internal.Calendar;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Encodings;
import com.libdbm.bigdata.core.internal.Internals;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Builds typed columns from CSV field text.
 */
final class Cells {

    /**
     * Decimal text with no exponent ({@code -12.50}, {@code .5}, {@code 7.}): its digits give the value exactly.
     */
    private static final Pattern PLAIN = Pattern.compile("[+-]?(\\d+\\.?\\d*|\\.\\d+)");

    /**
     * {@code nan}, {@code inf} and {@code infinity}, signed or not, in any case.
     */
    private static final Pattern SPECIAL = Pattern.compile("[+-]?(nan|inf|infinity)", Pattern.CASE_INSENSITIVE);
    private static volatile Grouping grouping;

    private Cells() {
    }

    /**
     * Whether a CSV field can be read as {@code type}: the types {@link #of} has a builder for.
     */
    static boolean holds(final DataType type) {
        return switch (type) {
            case STRING, INT8, INT16, INT32, INT64, FLOAT32, FLOAT64, BOOLEAN, DATE, TIMESTAMP, TIME, DECIMAL,
                    UUID -> true;
            default -> false;
        };
    }

    /**
     * The builder for {@code field}'s type. Throws {@link IllegalArgumentException} for a type CSV cannot hold, which
     * {@link CSVOptions#check} reports before a reader reads anything.
     */
    static Builder of(final Field field, final CSVOptions options, final Failure failure) {
        return switch (field.type()) {
            case STRING -> new Text(field, options, failure);
            case INT8, INT16, INT32, INT64 -> new Integers(field, options, failure);
            case FLOAT32, FLOAT64 -> new Doubles(field, options, failure);
            case BOOLEAN, DATE, TIMESTAMP, TIME, DECIMAL, UUID -> new Boxed(field, options, failure);
            default -> throw new IllegalArgumentException("A CSV column cannot be " + field.type());
        };
    }

    private static ErrorDetails unparsed(final String name, final String raw, final String type) {
        return new ErrorDetails(Kind.CORRUPT, "Column \"" + name + "\": cannot parse \"" + raw + "\" as " + type);
    }

    /**
     * {@code value} as a plain number for the options' locale: the thousands separator stripped, and only from digits
     * grouped in threes ({@code 1.2.3} with {@code .} as the separator is text, so empty), and the decimal separator
     * made {@code .}.
     */
    static String normalize(final String value, final CSVOptions options) {
        var text = value;
        final var separator = options.grouping();
        if (separator != null && !separator.isEmpty() && text.contains(separator)) {
            if (!grouped(separator, options.decimal()).matcher(text).matches()) {
                return "";
            }
            text = text.replace(separator, "");
        }
        if (!options.decimal().equals(".")) {
            text = text.replace(options.decimal(), ".");
        }
        return text;
    }

    /**
     * The pattern of a number grouped by {@code separator} in threes, with {@code decimal} as its point.
     */
    private static Pattern grouped(final String separator, final String decimal) {
        var found = grouping;
        if (found == null || !found.separator().equals(separator) || !found.decimal().equals(decimal)) {
            found = new Grouping(separator, decimal, Pattern.compile("[+-]?\\d{1,3}(" + Pattern.quote(separator)
                    + "\\d{3})+(" + Pattern.quote(decimal) + "\\d*)?"));
            grouping = found;
        }
        return found.pattern();
    }

    /**
     * {@code text} as a base-10 integer (an optional sign, then digits only), or null; null past a long too.
     */
    static Long integer(final String text) {
        if (text.isEmpty()) {
            return null;
        }
        final var first = text.charAt(0);
        final var start = first == '-' || first == '+' ? 1 : 0;
        if (start == text.length()) {
            return null;
        }
        for (var i = start; i < text.length(); i++) {
            final var c = text.charAt(i);
            if (c < '0' || c > '9') {
                return null;
            }
        }
        try {
            return Long.parseLong(text);
        } catch (final NumberFormatException overflow) {
            return null;
        }
    }

    /**
     * {@code text} as a double ({@link Conversions#floating}), or one of the {@link #SPECIAL} forms DuckDB reads, or
     * null.
     */
    static Double floating(final String text) {
        final var value = Conversions.floating(text);
        if (value.isPresent() || !SPECIAL.matcher(text).matches()) {
            return value.orElse(null);
        }
        final var lower = text.toLowerCase(Locale.ROOT);
        if (lower.endsWith("nan")) {
            return Double.NaN;
        }
        return lower.startsWith("-") ? Double.NEGATIVE_INFINITY : Double.POSITIVE_INFINITY;
    }

    /**
     * Whether plain decimal {@code text} has more significant digits than a double holds (15).
     */
    static boolean precise(final String text) {
        if (!PLAIN.matcher(text).matches()) {
            return false;
        }
        var count = 0;
        for (var i = 0; i < text.length(); i++) {
            final var unit = text.charAt(i);
            if (unit >= '0' && unit <= '9' && (count > 0 || unit != '0')) {
                count++;
            }
        }
        return count > 15;
    }

    /**
     * Whether {@code text} is an unsigned number with a leading zero ({@code 01}, {@code 00.5}).
     */
    static boolean padded(final String text) {
        return text.length() > 1 && text.charAt(0) == '0' && text.charAt(1) >= '0' && text.charAt(1) <= '9';
    }

    /**
     * The number {@code text} holds: a {@code Long} for a whole number, a {@link Decimal} read from the digits of
     * plain decimal text (a double would round past 2^53), or a {@code Double} for an exponent form.
     * {@code text} is normalized and already reads as a double.
     */
    static Object exact(final String text) {
        final var whole = integer(text);
        if (whole != null) {
            return whole;
        }
        if (!PLAIN.matcher(text).matches()) {
            return floating(text);
        }
        final var dot = text.indexOf('.');
        final var scale = dot < 0 ? 0 : text.length() - dot - 1;
        return new Decimal(Conversions.unscaled(text, scale).value(), scale);
    }

    /**
     * {@code value} parsed against {@code pattern}: {@code yyyy}, {@code yy}, {@code MM}, {@code M}, {@code dd},
     * {@code d}, {@code HH}, {@code mm} and {@code ss}, with any other character, and quoted text (see
     * {@link Patterns}), matched literally. A run of two or more letters reads that many digits; one letter reads
     * up to two.
     *
     * @return the UTC instant, or null when {@code value} does not match or names an impossible date or time
     */
    static Instant temporal(final String value, final String pattern) {
        int year = 1;
        int month = 1;
        int day = 1;
        int hour = 0;
        int minute = 0;
        int second = 0;
        var offset = 0;
        for (final var token : Patterns.tokens(pattern, Patterns.READ)) {
            if (token.text() != null) {
                if (!value.startsWith(token.text(), offset)) {
                    return null;
                }
                offset += token.text().length();
                continue;
            }
            final var run = token.run();
            final var count = run >= 2 ? run : 2;
            var number = 0;
            var read = 0;
            while (read < count && offset < value.length() && value.charAt(offset) >= '0'
                    && value.charAt(offset) <= '9') {
                number = number * 10 + (value.charAt(offset) - '0');
                offset++;
                read++;
            }
            if (read == 0) {
                return null;
            }
            switch (token.symbol()) {
                case 'y' -> year = run <= 2 ? 2000 + number % 100 : number;
                case 'M' -> month = number;
                case 'd' -> day = number;
                case 'H' -> hour = number;
                case 'm' -> minute = number;
                default -> second = number;
            }
        }
        if (offset != value.length() || month < 1 || month > 12 || day < 1 || day > 31 || hour > 23 || minute > 59
                || second > 59) {
            return null;
        }
        // An out-of-range day (February 31) is rejected, not rolled over.
        if (day > YearMonth.of(year, month).lengthOfMonth()) {
            return null;
        }
        return LocalDateTime.of(year, month, day, hour, minute, second).toInstant(ZoneOffset.UTC);
    }

    /**
     * A growable null bitmap, a set bit for a null row.
     */
    private static byte[] grow(final byte[] bitmap, final int rows) {
        final var needed = (rows + 7) >> 3;
        return needed <= bitmap.length ? bitmap : Arrays.copyOf(bitmap, Math.max(needed, bitmap.length * 2));
    }

    /**
     * Where the first failure of a batch's builders is kept, so the pipeline checks once per record.
     */
    static final class Failure {

        private ErrorDetails error;

        void set(final ErrorDetails value) {
            if (error == null) {
                error = value;
            }
        }

        ErrorDetails get() {
            return error;
        }
    }

    /**
     * One column's values, added a field at a time.
     */
    abstract static class Builder {

        final String name;
        final boolean nullable;
        final CSVOptions options;
        final Failure failure;

        Builder(final Field field, final CSVOptions options, final Failure failure) {
            this.name = field.name();
            this.nullable = field.nullable();
            this.options = options;
            this.failure = failure;
        }

        /**
         * Adds a field's text, already unquoted, trimmed and null-mapped; null for a null field.
         */
        abstract void add(String value);

        /**
         * Adds an unquoted field given its range in {@code line}, trimming and mapping null tokens first.
         */
        void field(final String line, final int start, final int end) {
            final var raw = line.substring(start, end);
            final var text = options.trim() ? raw.strip() : raw;
            add(options.isNull(text) ? null : text);
        }

        abstract Result<Column, ErrorDetails> build();
    }

    /**
     * A grouped number's pattern for one pair of separators, compiled once rather than for each cell.
     */
    private record Grouping(String separator, String decimal, Pattern pattern) {
    }

    /**
     * Integers in a {@code long[]}, adopted as a column of the field's width; a value past the width is CORRUPT.
     */
    static final class Integers extends Builder {

        private final DataType type;
        private final boolean numericNulls;
        private long[] values = new long[16];
        private byte[] nulls = new byte[2];
        private boolean any;
        private int size;

        Integers(final Field field, final CSVOptions options, final Failure failure) {
            super(field, options, failure);
            this.type = field.type();
            // A null token that looks numeric (-1) must be checked before the digit fast path stores it.
            this.numericNulls = options.nulls().stream().anyMatch(token -> integer(token) != null);
        }

        private void store(final long value) {
            final var fits = switch (type) {
                case INT8 -> value >= Byte.MIN_VALUE && value <= Byte.MAX_VALUE;
                case INT16 -> value >= Short.MIN_VALUE && value <= Short.MAX_VALUE;
                case INT32 -> value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE;
                default -> true;
            };
            if (!fits) {
                failure.set(new ErrorDetails(Kind.CORRUPT, "Column \"" + name + "\": value " + value
                        + " out of range for the declared " + type + " schema type"));
            }
            if (size == values.length) {
                values = Arrays.copyOf(values, size * 2);
            }
            values[size++] = value;
        }

        private void none(final String raw) {
            if (!nullable) {
                failure.set(new ErrorDetails(Kind.CORRUPT, "Column \"" + name + "\": cannot parse \"" + raw
                        + "\" as integer (non-nullable)"));
            }
            nulls = grow(nulls, size + 1);
            nulls[size >> 3] |= (byte) (1 << (size & 7));
            any = true;
            store(0);
        }

        @Override
        void add(final String value) {
            if (value == null || value.isEmpty()) {
                none(value == null ? "" : value);
                return;
            }
            final var number = integer(normalize(value, options));
            if (number == null) {
                if (options.strict()) {
                    failure.set(unparsed(name, value, "integer"));
                }
                none(value);
                return;
            }
            store(number);
        }

        @Override
        void field(final String line, final int start, final int end) {
            // Trimming or a thousands separator needs the whole text.
            if (options.trim() || options.grouping() != null || numericNulls) {
                super.field(line, start, end);
                return;
            }
            // A plain decimal integer of up to 18 digits is parsed in place; anything else falls back.
            if (end > start && end - start <= 18) {
                var i = start;
                var negative = false;
                final var first = line.charAt(i);
                if (first == '-') {
                    negative = true;
                    i++;
                } else if (first == '+') {
                    i++;
                }
                if (i < end) {
                    var value = 0L;
                    var digits = true;
                    for (; i < end; i++) {
                        final var digit = line.charAt(i) - '0';
                        if (digit < 0 || digit > 9) {
                            digits = false;
                            break;
                        }
                        value = value * 10 + digit;
                    }
                    if (digits) {
                        store(negative ? -value : value);
                        return;
                    }
                }
            }
            super.field(line, start, end);
        }

        @Override
        Result<Column, ErrorDetails> build() {
            final Object data = switch (type) {
                case INT8 -> {
                    final var narrow = new byte[size];
                    for (var i = 0; i < size; i++) {
                        narrow[i] = (byte) values[i];
                    }
                    yield narrow;
                }
                case INT16 -> {
                    final var narrow = new short[size];
                    for (var i = 0; i < size; i++) {
                        narrow[i] = (short) values[i];
                    }
                    yield narrow;
                }
                case INT32 -> {
                    final var narrow = new int[size];
                    for (var i = 0; i < size; i++) {
                        narrow[i] = (int) values[i];
                    }
                    yield narrow;
                }
                default -> Arrays.copyOf(values, size);
            };
            final var bitmap = any ? Arrays.copyOf(nulls, (size + 7) >> 3) : null;
            return Result.ok(Internals.access().integers(name, type, data, bitmap));
        }
    }

    /**
     * Doubles in a {@code double[]}, adopted as a float32 or float64 column.
     */
    static final class Doubles extends Builder {

        private final DataType type;
        private double[] values = new double[16];
        private byte[] nulls = new byte[2];
        private boolean any;
        private int size;

        Doubles(final Field field, final CSVOptions options, final Failure failure) {
            super(field, options, failure);
            this.type = field.type();
        }

        private void store(final double value) {
            if (size == values.length) {
                values = Arrays.copyOf(values, size * 2);
            }
            values[size++] = value;
        }

        private void none(final String raw) {
            if (!nullable) {
                failure.set(new ErrorDetails(Kind.CORRUPT, "Column \"" + name + "\": cannot parse \"" + raw
                        + "\" as double (non-nullable)"));
            }
            nulls = grow(nulls, size + 1);
            nulls[size >> 3] |= (byte) (1 << (size & 7));
            any = true;
            store(0);
        }

        @Override
        void add(final String value) {
            if (value == null || value.isEmpty()) {
                none(value == null ? "" : value);
                return;
            }
            final var number = floating(normalize(value, options));
            if (number == null) {
                if (options.strict()) {
                    failure.set(unparsed(name, value, "double"));
                }
                none(value);
                return;
            }
            store(number);
        }

        @Override
        Result<Column, ErrorDetails> build() {
            final Object data;
            if (type == DataType.FLOAT32) {
                final var narrow = new float[size];
                for (var i = 0; i < size; i++) {
                    narrow[i] = (float) values[i];
                }
                data = narrow;
            } else {
                data = Arrays.copyOf(values, size);
            }
            final var bitmap = any ? Arrays.copyOf(nulls, (size + 7) >> 3) : null;
            return Result.ok(Internals.access().floats(name, type, data, bitmap));
        }
    }

    /**
     * Booleans, dates, timestamps, times and decimals, boxed. An empty field is null, not garbage.
     */
    static final class Boxed extends Builder {

        private final Field field;
        private final int scale;
        private final List<Object> values = new ArrayList<>();

        Boxed(final Field field, final CSVOptions options, final Failure failure) {
            super(field, options, failure);
            this.field = field;
            this.scale = field.scale() == null ? 0 : field.scale();
        }

        @Override
        void add(final String value) {
            if (value == null) {
                values.add(null);
                return;
            }
            if (value.isEmpty()) {
                if (!nullable) {
                    failure.set(unparsed(name, "", field.type().label()));
                }
                values.add(null);
                return;
            }
            final Object parsed = switch (field.type()) {
                case BOOLEAN -> switch (value.toLowerCase(Locale.ROOT)) {
                    case "true", "t", "1" -> Boolean.TRUE;
                    case "false", "f", "0" -> Boolean.FALSE;
                    default -> null;
                };
                case TIME -> Calendar.clock(value).orElse(null);
                case UUID -> Conversions.uuid(value).orElse(null);
                case DATE, TIMESTAMP -> {
                    final var pattern = field.type() == DataType.DATE ? options.date() : options.timestamp();
                    // A value without a zone is UTC, as everywhere in the library.
                    final var at = pattern != null ? temporal(value, pattern) : Conversions.parse(value).orElse(null);
                    yield at == null || field.type() == DataType.TIMESTAMP ? at : Conversions.day(at);
                }
                default -> decimal(value);
            };
            if (parsed == null) {
                if (options.strict() || !nullable) {
                    failure.set(unparsed(name, value, field.type().label()));
                }
                values.add(null);
                return;
            }
            values.add(parsed);
        }

        /**
         * {@code value} unscaled at the column's scale, or null when it is not a number or needs more scale. Plain
         * decimal text is read from its digits, exactly; only an exponent form goes through a double.
         */
        private BigInteger decimal(final String value) {
            final var text = normalize(value, options);
            if (PLAIN.matcher(text).matches()) {
                final var digits = Conversions.unscaled(text, scale);
                return digits.ok() ? digits.value() : null;
            }
            final var real = floating(text);
            if (real == null || !Double.isFinite(real)) {
                return null;
            }
            final var parts = Conversions.parts(real);
            final var exact = new BigDecimal(parts.unscaled(), parts.scale());
            try {
                return exact.setScale(scale, RoundingMode.UNNECESSARY).unscaledValue();
            } catch (final ArithmeticException inexact) {
                // The value needs more scale than inference derived.
                return null;
            }
        }

        @Override
        Result<Column, ErrorDetails> build() {
            if (field.type() == DataType.BOOLEAN) {
                final var flags = new ArrayList<Boolean>(values.size());
                values.forEach(value -> flags.add((Boolean) value));
                return BoolColumn.of(name, flags, nullable).map(Column.class::cast);
            }
            return Columns.of(field, values);
        }
    }

    /**
     * Text: an empty unquoted field is null, and a quoted one an empty string.
     */
    static final class Text extends Builder {

        private final List<String> values = new ArrayList<>();

        Text(final Field field, final CSVOptions options, final Failure failure) {
            super(field, options, failure);
        }

        /**
         * Adds {@code value}; text holding an unpaired UTF-16 surrogate, which UTF-8 cannot represent, is CORRUPT.
         */
        @Override
        void add(final String value) {
            if (value == null && !nullable) {
                failure.set(new ErrorDetails(Kind.CORRUPT, "Column \"" + name + "\": a null in a non-nullable column"));
            } else if (value != null && Encodings.unpaired(value) >= 0) {
                failure.set(new ErrorDetails(Kind.CORRUPT, "Column \"" + name + "\" value at index " + values.size()
                        + " holds an unpaired UTF-16 surrogate, which UTF-8 cannot represent"));
            }
            values.add(value);
        }

        @Override
        Result<Column, ErrorDetails> build() {
            return StringColumn.of(name, values, nullable).map(Column.class::cast);
        }
    }
}
