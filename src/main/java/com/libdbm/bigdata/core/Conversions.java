package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Doubles;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Value conversions for temporal and decimal column types, shared by the codecs. Temporal columns hold
 * {@link Instant}; decimal columns hold an unscaled {@link BigInteger} (the scale lives on the {@link Field}); UUID
 * columns hold {@link UUID}, stored as 16 bytes.
 */
public final class Conversions {

    /**
     * The largest decimal precision a supported format declares: Arrow and Parquet 256-bit decimals.
     */
    public static final int MAX_PRECISION = 76;

    /**
     * The longest decimal text the CSV and JSON readers read exactly: a sign, 38 digits, a point and room to spare. A
     * longer one cannot be an inferred DECIMAL(38), so it is read as a double without exact arithmetic.
     */
    public static final int LONGEST = 48;

    /**
     * The widest decimal inference gives a column: DECIMAL(38), the widest Parquet, Delta, Spark and DuckDB take.
     */
    private static final int INFERRED = 38;

    private static final long MICROS = 1_000_000L;
    private static final long DAY = 86_400L;
    private static final long JULIAN = 2_440_588L;

    /**
     * ISO-8601 text in these forms: an optionally signed 4 to 6 digit year,
     * optional separators, an optional time with optional fraction, and an optional {@code Z} or numeric offset.
     */
    private static final Pattern ISO = Pattern.compile(
            "^\\s*([+-]?\\d{4,6})-?(\\d\\d)-?(\\d\\d)"
                    + "(?:[ T](\\d\\d)(?::?(\\d\\d)(?::?(\\d\\d)(?:[.,](\\d+))?)?)?"
                    + "( ?[zZ]| ?([-+])(\\d\\d)(?::?(\\d\\d))?)?)?\\s*$");

    private static final Pattern DIGITS = Pattern.compile("^[0-9]*$");

    /**
     * An optionally signed decimal or hexadecimal integer.
     */
    private static final Pattern INTEGER = Pattern.compile("[+-]?(?:\\d+|0[xX][0-9a-fA-F]+)");

    /**
     * A decimal number, {@code NaN} or {@code Infinity}: no Java-only suffixes or hexadecimal floats.
     */
    private static final Pattern NUMBER = Pattern.compile(
            "[+-]?(?:NaN|Infinity|(?:\\d+\\.?\\d*|\\.\\d+)(?:[eE][+-]?\\d+)?)");
    private static final Pattern TYPE = Pattern.compile("decimal\\((\\d+)\\s*,\\s*(\\d+)\\)");

    /**
     * A date as text infers: {@code yyyy-MM-dd}.
     */
    private static final Pattern DATE = Pattern.compile("\\d{4}-\\d{2}-\\d{2}");

    /**
     * A timestamp as text infers: a date, a space or {@code T}, {@code HH:mm:ss} with an optional fraction, and an
     * optional zone ({@code Z}, {@code +HH}, {@code +HH:mm}, {@code +HHmm}).
     */
    private static final Pattern STAMP = Pattern.compile(
            "\\d{4}-\\d{2}-\\d{2}[ T]\\d{2}:\\d{2}:\\d{2}(\\.\\d{1,9})?(Z|[+-]\\d{2}(:?\\d{2})?)?");

    private Conversions() {
    }

    /**
     * {@code date} as days since 1970-01-01 (UTC, calendar date only).
     *
     * @param date the instant whose UTC calendar day is counted; its time of day is ignored
     * @return whole days since 1970-01-01, negative before it
     */
    public static long days(final Instant date) {
        return Math.floorDiv(date.getEpochSecond(), DAY);
    }

    /**
     * The {@code date} value {@code days} after 1970-01-01.
     *
     * @param days days since 1970-01-01, negative before it
     * @return UTC midnight of that day
     */
    public static Instant date(final long days) {
        return Instant.ofEpochSecond(days * DAY);
    }

    /**
     * The {@code date} value for {@code at}: its calendar day at UTC midnight.
     *
     * @param at any instant
     * @return UTC midnight of the calendar day holding {@code at}
     */
    public static Instant day(final Instant at) {
        return date(days(at));
    }

    /**
     * {@code timestamp} as microseconds since the Unix epoch (UTC).
     *
     * @param time the instant to convert
     * @return microseconds since 1970-01-01T00:00Z, sub-microsecond digits truncated
     */
    public static long micros(final Instant time) {
        return Math.addExact(Math.multiplyExact(time.getEpochSecond(), MICROS), time.getNano() / 1_000);
    }

    /**
     * The {@code timestamp} {@code micros} microseconds after the epoch.
     *
     * @param micros microseconds since the Unix epoch, negative before it
     * @return the instant at microsecond precision
     */
    public static Instant timestamp(final long micros) {
        return Instant.ofEpochSecond(Math.floorDiv(micros, MICROS), Math.floorMod(micros, MICROS) * 1_000);
    }

    /**
     * The {@code timestamp} {@code millis} milliseconds after the epoch.
     *
     * @param millis milliseconds since the Unix epoch, negative before it
     * @return the instant at millisecond precision
     */
    public static Instant millis(final long millis) {
        return Instant.ofEpochMilli(millis);
    }

    /**
     * {@code timestamp(NANOS)}, truncated to microseconds like every other timestamp.
     *
     * @param nanos nanoseconds since the Unix epoch, negative before it
     * @return the instant, floored to the microsecond
     */
    public static Instant nanos(final long nanos) {
        return timestamp(Math.floorDiv(nanos, 1_000L));
    }

    /**
     * {@code time} as microseconds since midnight.
     *
     * @param time a time of day as the duration since midnight
     * @return microseconds since midnight, sub-microsecond digits truncated
     */
    public static long micros(final Duration time) {
        return time.toNanos() / 1_000;
    }

    /**
     * The {@code time} {@code micros} microseconds after midnight.
     *
     * @param micros microseconds since midnight
     * @return the time of day as the duration since midnight
     */
    public static Duration time(final long micros) {
        return Duration.of(micros, ChronoUnit.MICROS);
    }

    /**
     * Parquet INT96 (Impala/Spark): nanos-of-day (int64 little-endian) then the Julian day (int32 little-endian).
     *
     * @param bytes the 12-byte INT96 value
     * @return the UTC instant, floored to the microsecond
     */
    public static Instant int96(final byte[] bytes) {
        final var view = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        final var nanos = view.getLong(0);
        final var day = view.getInt(8);
        return Instant.ofEpochSecond((day - JULIAN) * DAY).plus(Math.floorDiv(nanos, 1_000L), ChronoUnit.MICROS);
    }

    /**
     * {@code text} parsed as ISO-8601 into a UTC {@link Instant}, or empty when it does not parse. Text without a
     * zone is read as UTC, keeping its wall-clock fields; text with an offset keeps its instant. A field out of
     * range (month 13, February 30, hour 24, minute 60) is empty rather than rolled over into a different date.
     * Fractional seconds are truncated to microseconds.
     *
     * @param text ISO-8601 date or date-time text; surrounding whitespace is allowed
     * @return the UTC instant, or empty when the text does not match or a field is out of range
     */
    public static Optional<Instant> parse(final String text) {
        final var match = ISO.matcher(text);
        if (!match.matches()) {
            return Optional.empty();
        }
        final var year = Integer.parseInt(match.group(1));
        final var month = Integer.parseInt(match.group(2));
        final var day = Integer.parseInt(match.group(3));
        final var hour = match.group(4) == null ? 0 : Integer.parseInt(match.group(4));
        final var minute = match.group(5) == null ? 0 : Integer.parseInt(match.group(5));
        final var second = match.group(6) == null ? 0 : Integer.parseInt(match.group(6));
        if (month < 1 || month > 12 || day < 1 || hour > 23 || minute > 59 || second > 59) {
            return Optional.empty();
        }
        if (day > YearMonth.of(year, month).lengthOfMonth()) {
            return Optional.empty();
        }
        final var fraction = match.group(7);
        var micros = 0L;
        if (fraction != null) {
            final var digits = fraction.length() > 6 ? fraction.substring(0, 6) : fraction;
            micros = Long.parseLong(digits) * (long) Math.pow(10, 6 - digits.length());
        }
        final var local = LocalDateTime.of(year, month, day, hour, minute, second);
        var seconds = local.toEpochSecond(ZoneOffset.UTC);
        if (match.group(9) != null) {
            final var sign = match.group(9).equals("-") ? -1 : 1;
            final var hours = Integer.parseInt(match.group(10));
            final var minutes = match.group(11) == null ? 0 : Integer.parseInt(match.group(11));
            seconds -= sign * (hours * 3_600L + minutes * 60L);
        }
        return Optional.of(Instant.ofEpochSecond(seconds, micros * 1_000));
    }

    /**
     * {@code text} as a 64-bit integer (surrounding whitespace ignored,
     * an optional sign, decimal or {@code 0x} hexadecimal digits), or empty when it is not one or does not fit.
     *
     * @param text the candidate integer text
     * @return the value, or empty when the text is not an integer or is outside the {@code long} range
     */
    public static Optional<Long> integral(final String text) {
        final var trimmed = text.strip();
        if (!INTEGER.matcher(trimmed).matches()) {
            return Optional.empty();
        }
        final var negative = trimmed.startsWith("-");
        final var body = negative || trimmed.startsWith("+") ? trimmed.substring(1) : trimmed;
        final var hex = body.startsWith("0x") || body.startsWith("0X");
        try {
            final var magnitude = new BigInteger(hex ? body.substring(2) : body, hex ? 16 : 10);
            final var value = negative ? magnitude.negate() : magnitude;
            return value.bitLength() < 64 ? Optional.of(value.longValue()) : Optional.empty();
        } catch (final NumberFormatException error) {
            return Optional.empty();
        }
    }

    /**
     * {@code text} as a double (surrounding whitespace ignored,
     * {@code NaN} and {@code Infinity} accepted, Java's {@code 1d}, {@code 1f} and hexadecimal floats rejected), or
     * empty when it is not one.
     *
     * @param text the candidate number text
     * @return the value, NaN and infinities included, or empty when the text is not such a number
     */
    public static Optional<Double> floating(final String text) {
        final var trimmed = text.strip();
        return NUMBER.matcher(trimmed).matches() ? Optional.of(Double.parseDouble(trimmed)) : Optional.empty();
    }

    /**
     * Format an unscaled decimal at {@code scale} as its human and Spark-readable string (unscaled 12345, scale 2 is
     * "123.45"; -99, 2 is "-0.99"; scale 0 is the integer).
     *
     * @param unscaled the decimal's digits with the point removed, signed
     * @param scale    the number of fractional digits; zero or negative prints {@code unscaled} unchanged
     * @return the plain decimal string, with a leading zero for a magnitude below one
     */
    public static String format(final BigInteger unscaled, final int scale) {
        if (scale <= 0) {
            return unscaled.toString();
        }
        final var negative = unscaled.signum() < 0;
        final var digits = pad(unscaled.abs().toString(), scale + 1);
        final var cut = digits.length() - scale;
        return (negative ? "-" : "") + digits.substring(0, cut) + "." + digits.substring(cut);
    }

    private static String pad(final String text, final int width) {
        return text.length() >= width ? text : "0".repeat(width - text.length()) + text;
    }

    /**
     * Decompose {@code value} into unscaled and scale via its shortest round-trip decimal string, so 0.5 is (5, 1)
     * and an integral value is exact. Throws {@link IllegalArgumentException} on a non-finite double.
     *
     * @param value a finite double
     * @return the unscaled digits and scale; the scale is 0 only for an integral magnitude of 1e21 or more
     */
    public static Parts parts(final double value) {
        if (!Double.isFinite(value)) {
            throw new IllegalArgumentException("Cannot represent " + value + " exactly as a decimal");
        }
        // The shortest round-trip digits, written plainly with at least one
        // fractional digit ("1.0", "100.0") from 1e-6 up to 1e21, and in exponent form outside that range.
        if (value == 0) {
            return new Parts(BigInteger.ZERO, 1);
        }
        final var exact = Doubles.shortest(value);
        final var magnitude = Math.abs(value);
        var scale = Math.max(0, exact.scale());
        if (scale == 0 && magnitude >= 1e-6 && magnitude < 1e21) {
            scale = 1;
        }
        return new Parts(exact.setScale(scale).unscaledValue(), scale);
    }

    /**
     * The parts of an integer: itself at scale 0.
     *
     * @param value any {@code long}
     * @return {@code value} as the unscaled digits, at scale 0
     */
    public static Parts parts(final long value) {
        return new Parts(BigInteger.valueOf(value), 0);
    }

    /**
     * {@code value} as an unscaled integer at {@code scale}, padding a value of smaller natural scale. Throws
     * {@link IllegalArgumentException} when {@code scale} is smaller than the value's natural scale: the caller must
     * pick a scale that covers every value.
     *
     * @param value a {@link Double} or {@link Float} is decomposed exactly; any other number is read as its
     *              {@code long} value
     * @param scale the target scale, at least the value's natural scale
     * @return the value's digits multiplied by ten to the power of the scale difference
     */
    public static BigInteger unscaled(final Number value, final int scale) {
        final var parts = value instanceof Double || value instanceof Float
                ? parts(value.doubleValue())
                : parts(value.longValue());
        final var shift = scale - parts.scale();
        if (shift < 0) {
            throw new IllegalArgumentException("Target scale " + scale + " is smaller than the natural scale "
                    + parts.scale() + " of " + value + " (would lose precision)");
        }
        return shift == 0 ? parts.unscaled() : parts.unscaled().multiply(BigInteger.TEN.pow(shift));
    }

    /**
     * Re-scale an unscaled decimal from scale {@code from} to {@code to}. Widening pads (exact); narrowing is allowed
     * only when no non-zero fractional digit is dropped, otherwise {@link Kind#INVALID}.
     *
     * @param value the unscaled decimal at scale {@code from}
     * @param from  the current scale
     * @param to    the target scale
     * @return the unscaled value at scale {@code to}, or an Err of kind INVALID when narrowing drops a non-zero digit
     */
    public static Result<BigInteger, ErrorDetails> rescale(final BigInteger value, final int from, final int to) {
        if (to >= from) {
            return Result.ok(to == from ? value : value.multiply(BigInteger.TEN.pow(to - from)));
        }
        final var division = value.divideAndRemainder(BigInteger.TEN.pow(from - to));
        if (division[1].signum() != 0) {
            return Result.fail(Kind.INVALID, "rescale from scale " + from + " to " + to
                    + " would drop non-zero fractional digits of " + format(value, from));
        }
        return Result.ok(division[0]);
    }

    /**
     * {@code precision} and {@code scale} read from an untrusted schema, checked: precision 1 to {@code max}, scale 0
     * to precision. Decimal formatting and rescaling allocate in proportion to the scale, so an unchecked one is a
     * memory hazard.
     *
     * @param precision the declared total digits, valid from 1 to {@code max}
     * @param scale     the declared fractional digits, valid from 0 to {@code precision}
     * @param max       the largest precision the format allows
     * @return the checked precision and scale, or an Err of kind CORRUPT when either is out of range
     */
    public static Result<Meta, ErrorDetails> checked(final int precision, final int scale, final int max) {
        if (precision < 1 || precision > max || scale < 0 || scale > precision) {
            return Result.fail(Kind.CORRUPT, "Invalid decimal(" + precision + "," + scale + ")");
        }
        return Result.ok(new Meta(precision, scale));
    }

    /**
     * As {@link #checked(int, int, int)} with the {@link #MAX_PRECISION} cap.
     *
     * @param precision the declared total digits, valid from 1 to {@link #MAX_PRECISION}
     * @param scale     the declared fractional digits, valid from 0 to {@code precision}
     * @return the checked precision and scale, or an Err of kind CORRUPT when either is out of range
     */
    public static Result<Meta, ErrorDetails> checked(final int precision, final int scale) {
        return checked(precision, scale, MAX_PRECISION);
    }

    /**
     * Parse a {@code "decimal(p,s)"} type string (the Spark and Iceberg form), defaulting to (38, 0) when the string
     * is not that form. Both formats cap precision at 38.
     *
     * @param type the type string, searched for a {@code decimal(p,s)} form
     * @return the precision and scale, (38, 0) when there is no such form, or an Err of kind CORRUPT when
     * precision is outside 1 to 38 or scale outside 0 to precision
     */
    public static Result<Meta, ErrorDetails> meta(final String type) {
        final var match = TYPE.matcher(type);
        if (!match.find()) {
            return Result.ok(new Meta(38, 0));
        }
        try {
            return checked(Integer.parseInt(match.group(1)), Integer.parseInt(match.group(2)), 38);
        } catch (final NumberFormatException error) {
            return Result.fail(Kind.CORRUPT, "Invalid decimal type: " + type, error);
        }
    }

    /**
     * Parse a decimal string ("123.45", "-0.99") to an unscaled integer at {@code scale}, exactly, never via a
     * double. {@link Kind#CORRUPT} on a non-decimal string or one carrying more fractional digits than
     * {@code scale} can hold.
     *
     * @param raw   plain decimal text with an optional sign and surrounding whitespace, no exponent
     * @param scale the declared scale; fewer fractional digits are padded with zeros
     * @return the unscaled value at {@code scale}, or an Err of kind CORRUPT
     */
    public static Result<BigInteger, ErrorDetails> unscaled(final String raw, final int scale) {
        final var text = raw.trim();
        final var negative = text.startsWith("-");
        final var body = negative || text.startsWith("+") ? text.substring(1) : text;
        final var dot = body.indexOf('.');
        final var whole = dot < 0 ? body : body.substring(0, dot);
        final var fraction = dot < 0 ? "" : body.substring(dot + 1);
        if ((whole.isEmpty() && fraction.isEmpty()) || !DIGITS.matcher(whole).matches()
                || !DIGITS.matcher(fraction).matches()) {
            return Result.fail(Kind.CORRUPT, "Not a decimal value: \"" + raw + "\"");
        }
        if (fraction.length() > scale) {
            return Result.fail(Kind.CORRUPT, "Decimal \"" + raw + "\" has " + fraction.length()
                    + " fractional digits, more than the declared scale " + scale
                    + " can represent without rounding");
        }
        final var digits = whole + fraction + "0".repeat(scale - fraction.length());
        final var magnitude = new BigInteger(digits.isEmpty() ? "0" : digits);
        return Result.ok(negative ? magnitude.negate() : magnitude);
    }

    /**
     * Decimal precision and scale for a column of numeric {@code values}, or empty when they cannot be a lossless
     * decimal (a non-finite double, which the caller should keep as a float) or need more than DECIMAL(38), past
     * which the caller infers a double, as DuckDB does. Nulls are ignored. Precision is never less than scale, so
     * 0.05 yields decimal(2,2).
     *
     * @param values {@link Decimal}, {@link BigInteger} or other {@link Number} values; nulls and other types are
     *               ignored
     * @return the smallest precision and scale holding every value, or empty when a value is a NaN or infinite float
     * or the precision passes 38
     */
    public static Optional<Meta> infer(final Iterable<?> values) {
        var scale = 0;
        for (final var value : values) {
            switch (value) {
                case null -> {
                }
                case Double number when !Double.isFinite(number) -> {
                    return Optional.empty();
                }
                case Float number when !Float.isFinite(number) -> {
                    return Optional.empty();
                }
                case Decimal decimal -> scale = Math.max(scale, decimal.scale());
                case Double number -> scale = Math.max(scale, parts(number).scale());
                case Float number -> scale = Math.max(scale, parts(number.doubleValue()).scale());
                default -> {
                }
            }
        }
        var precision = 1;
        final var factor = BigInteger.TEN.pow(scale);
        for (final var value : values) {
            final BigInteger unscaled = switch (value) {
                case null -> null;
                case BigInteger integer -> integer.multiply(factor);
                case Decimal decimal -> decimal.unscaled().multiply(BigInteger.TEN.pow(scale - decimal.scale()));
                case Number number -> unscaled(number, scale);
                default -> null;
            };
            if (unscaled != null) {
                precision = Math.max(precision, unscaled.abs().toString().length());
            }
        }
        final var widest = Math.max(precision, scale);
        return widest > INFERRED ? Optional.empty() : Optional.of(new Meta(widest, scale));
    }

    /**
     * Decode a two's-complement integer from {@code bytes}.
     *
     * @param bytes  the two's-complement bytes; an empty array decodes to zero
     * @param little true for little-endian byte order, false for big-endian
     * @return the decoded signed integer
     */
    public static BigInteger integer(final byte[] bytes, final boolean little) {
        if (bytes.length == 0) {
            return BigInteger.ZERO;
        }
        if (!little) {
            return new BigInteger(bytes);
        }
        final var ordered = new byte[bytes.length];
        for (var i = 0; i < bytes.length; i++) {
            ordered[i] = bytes[bytes.length - 1 - i];
        }
        return new BigInteger(ordered);
    }

    /**
     * The unscaled value of the big-endian two's-complement {@code bytes} of a DECIMAL({@code precision}) read from a
     * file, in time linear in their length. Bytes beyond what the precision needs
     * (past sign extension), and a magnitude of 10^precision or more, are {@link Kind#CORRUPT}, so a file cannot make
     * a reader build an arbitrarily large number.
     *
     * @param bytes     the two's-complement bytes
     * @param precision the declared precision
     * @return the unscaled value, or CORRUPT
     */
    public static Result<BigInteger, ErrorDetails> unscaled(final byte[] bytes, final int precision) {
        var start = 0;
        // A leading byte that only extends the sign carries no digit.
        while (start < bytes.length - 1 && (bytes[start] == 0 && (bytes[start + 1] & 0x80) == 0
                || bytes[start] == (byte) 0xFF && (bytes[start + 1] & 0x80) != 0)) {
            start++;
        }
        final var limit = BigInteger.TEN.pow(precision);
        var width = 1;
        while (BigInteger.ONE.shiftLeft(8 * width - 1).compareTo(limit) < 0) {
            width++;
        }
        if (bytes.length - start > width) {
            return Result.fail(Kind.CORRUPT, "A DECIMAL(" + precision + ") value of " + (bytes.length - start)
                    + " bytes exceeds its precision");
        }
        return unscaled(integer(start == 0 ? bytes : Arrays.copyOfRange(bytes, start, bytes.length), false),
                precision);
    }

    /**
     * {@code value}, or {@link Kind#CORRUPT} unless its magnitude is below 10^{@code precision}: a stored unscaled
     * decimal its declared precision cannot hold.
     *
     * @param value     the unscaled value
     * @param precision the declared precision
     * @return the value, or CORRUPT
     */
    public static Result<BigInteger, ErrorDetails> unscaled(final BigInteger value, final int precision) {
        if (value.abs().compareTo(BigInteger.TEN.pow(precision)) >= 0) {
            return Result.fail(Kind.CORRUPT, "A decimal value has more digits than its precision of " + precision);
        }
        return Result.ok(value);
    }

    /**
     * Encode {@code value} as a {@code width}-byte two's-complement integer, or {@link Kind#INVALID} when it does not
     * fit: an out-of-range unscaled decimal would otherwise wrap and corrupt the value on disk.
     *
     * @param value  the signed integer to encode
     * @param width  the output length in bytes
     * @param little true for little-endian byte order, false for big-endian
     * @return exactly {@code width} sign-extended bytes, or an Err of kind INVALID when the value does not fit
     */

    public static Result<byte[], ErrorDetails> bytes(final BigInteger value, final int width, final boolean little) {
        final var limit = BigInteger.ONE.shiftLeft(width * 8 - 1);
        if (value.compareTo(limit) >= 0 || value.compareTo(limit.negate()) < 0) {
            return Result.fail(Kind.INVALID,
                    "Value " + value + " does not fit in a " + width + "-byte two's-complement integer");
        }
        final var raw = value.toByteArray();
        final var out = new byte[width];
        final var fill = (byte) (value.signum() < 0 ? 0xff : 0);
        final var start = width - raw.length;
        for (var i = 0; i < width; i++) {
            out[i] = i < start ? fill : raw[i - start];
        }
        if (little) {
            for (var i = 0; i < width / 2; i++) {
                final var swap = out[i];
                out[i] = out[width - 1 - i];
                out[width - 1 - i] = swap;
            }
        }
        return Result.ok(out);
    }

    /**
     * The temporal type text {@code values} infer as, as DuckDB infers them: every one a date ({@code yyyy-MM-dd})
     * gives {@link DataType#DATE}; every one a timestamp gives {@link DataType#TIMESTAMP} (a zoned value at its UTC
     * instant); a mix of the two, anything else, or no values, empty (text). Each must name a real moment
     * ({@code 2024-02-30} does not), as {@link #parse} reads it.
     *
     * @param values the text of a column's non-null cells
     * @return the date or timestamp type, or empty when the values are text
     */
    public static Optional<DataType> temporal(final Iterable<String> values) {
        var dates = false;
        var stamps = false;
        for (final var text : values) {
            if (DATE.matcher(text).matches()) {
                dates = true;
            } else if (STAMP.matcher(text).matches()) {
                stamps = true;
            } else {
                return Optional.empty();
            }
            if (dates && stamps || parse(text).isEmpty()) {
                return Optional.empty();
            }
        }
        if (dates) {
            return Optional.of(DataType.DATE);
        }
        return stamps ? Optional.of(DataType.TIMESTAMP) : Optional.empty();
    }

    /**
     * An unscaled value and its scale.
     *
     * @param unscaled the decimal's digits with the point removed, signed
     * @param scale    the number of fractional digits
     */
    public record Parts(BigInteger unscaled, int scale) {
    }

    /**
     * A decimal's precision and scale.
     *
     * @param precision the total number of significant digits
     * @param scale     the number of fractional digits, from 0 to precision
     */
    public record Meta(int precision, int scale) {
    }

    /**
     * The UUID of the text {@code text}, or empty when it is not one: 32 hexadecimal digits, either case, in groups of
     * 8, 4, 4, 4 and 12 joined by hyphens. Stricter than {@link UUID#fromString}, which takes shorter groups.
     *
     * @param text the text
     * @return the UUID, or empty
     */
    public static Optional<UUID> uuid(final String text) {
        if (text.length() != 36) {
            return Optional.empty();
        }
        var high = 0L;
        var low = 0L;
        var at = 0;
        for (var i = 0; i < 36; i++) {
            final var c = text.charAt(i);
            if (i == 8 || i == 13 || i == 18 || i == 23) {
                if (c != '-') {
                    return Optional.empty();
                }
                continue;
            }
            final var digit = c > 'f' ? -1 : Character.digit(c, 16);
            if (digit < 0) {
                return Optional.empty();
            }
            if (at < 16) {
                high = high << 4 | digit;
            } else {
                low = low << 4 | digit;
            }
            at++;
        }
        return Optional.of(new UUID(high, low));
    }

    /**
     * The UUID of the 16 bytes {@code bytes}, most significant first. A precondition: {@code bytes} holds 16 bytes.
     *
     * @param bytes the bytes
     * @return the UUID
     */
    public static UUID uuid(final byte[] bytes) {
        final var buffer = ByteBuffer.wrap(bytes, 0, 16);
        return new UUID(buffer.getLong(), buffer.getLong());
    }

    /**
     * The 16 bytes of {@code value}, most significant first: the form every format stores a UUID in.
     *
     * @param value the UUID
     * @return its bytes
     */
    public static byte[] bytes(final UUID value) {
        return ByteBuffer.allocate(16).putLong(value.getMostSignificantBits())
                .putLong(value.getLeastSignificantBits()).array();
    }

    /**
     * The order of two UUIDs: their 16 bytes compared unsigned, which is the order of their text and the order Parquet
     * and Iceberg give UUID bounds. {@link UUID#compareTo} compares each half signed and disagrees for UUIDs whose
     * halves differ in their top bit.
     *
     * @param a the first UUID
     * @param b the second UUID
     * @return a negative number, zero or a positive number as {@code a} is before, equal to or after {@code b}
     */
    public static int compare(final UUID a, final UUID b) {
        final var high = Long.compareUnsigned(a.getMostSignificantBits(), b.getMostSignificantBits());
        return high != 0 ? high : Long.compareUnsigned(a.getLeastSignificantBits(), b.getLeastSignificantBits());
    }
}
