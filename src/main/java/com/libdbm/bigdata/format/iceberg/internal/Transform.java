package com.libdbm.bigdata.format.iceberg.internal;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.format.parquet.internal.schema.Converter;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * A partition transform of the Iceberg spec, as a partition field names it: what it accepts, the type of its
 * partition values, and how it computes one.
 *
 * <p>Values are column values in core's forms: an integer a {@link Long}, a date or timestamp a UTC {@link Instant},
 * a time a {@link Duration} since midnight, a decimal its unscaled {@link BigInteger}, and binary a {@code byte[]}.
 * A value not of its source type's form is a programming error, {@link IllegalArgumentException}.
 */
public sealed interface Transform {

    /**
     * {@code bucket[N]} and {@code truncate[W]}.
     */
    Pattern SIZED = Pattern.compile("^(bucket|truncate)\\[(\\d+)]$");

    /**
     * Microseconds in an hour.
     */
    long HOUR = 3_600_000_000L;

    /**
     * The most years from 1970 a year or month partition value spans, within {@link LocalDate}'s range.
     */
    long LIMIT = 999_000_000L;

    /**
     * The transform {@code text} names ({@code identity}, {@code bucket[16]}, {@code truncate[4]}, {@code year},
     * {@code month}, {@code day}, {@code hour} or {@code void}), or none when it is none of these.
     *
     * @param text the transform as a partition field writes it
     * @return the transform, or empty
     */
    static Optional<Transform> parse(final String text) {
        final var sized = SIZED.matcher(text);
        if (sized.matches()) {
            final int size;
            try {
                size = Integer.parseInt(sized.group(2));
            } catch (final NumberFormatException error) {
                return Optional.empty();
            }
            if (size <= 0) {
                return Optional.empty();
            }
            return Optional.of("bucket".equals(sized.group(1)) ? new Bucket(size) : new Truncate(size));
        }
        return Optional.ofNullable(switch (text) {
            case "identity" -> new Identity();
            case "year" -> new Year();
            case "month" -> new Month();
            case "day" -> new Day();
            case "hour" -> new Hour();
            case "void" -> new Null();
            default -> null;
        });
    }

    /**
     * The 32-bit Murmur3 hash (x86, seed 0) of {@code value}'s single-value form for a column of {@code type}, as
     * the Iceberg spec defines the bucket transform's input: an integer, date, time or timestamp as an 8-byte
     * little-endian long (a date as its epoch day, a time and a timestamp in microseconds), a decimal's unscaled
     * value as its minimal big-endian two's complement bytes, a string as UTF-8, and binary as is.
     *
     * @param value the value, not null
     * @param type  the column's type
     * @return the hash, signed
     */
    static int hash(final Object value, final DataType type) {
        final byte[] bytes = switch (type) {
            case INT8, INT16, INT32, INT64, DATE, TIME, TIMESTAMP -> {
                final long whole = switch (value) {
                    case Long number -> number;
                    case Duration time -> Conversions.micros(time);
                    case Instant at when type == DataType.DATE -> Conversions.days(at);
                    case Instant at -> Conversions.micros(at);
                    default -> throw new IllegalArgumentException(
                            "cannot bucket " + value + " as " + type.label());
                };
                yield ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(whole).array();
            }
            // Java's BigInteger.toByteArray is the minimal two's complement the spec names.
            case DECIMAL -> ((BigInteger) value).toByteArray();
            case STRING -> ((String) value).getBytes(StandardCharsets.UTF_8);
            case BINARY -> (byte[]) value;
            default -> throw new IllegalArgumentException("cannot bucket a " + type.label());
        };
        return Murmur.hash(bytes);
    }

    /**
     * The 16 bytes of the UUID {@code text}, most significant first: the single-value form the Iceberg spec hashes
     * a {@code uuid} column's value by. Core holds a {@code uuid} as text ({@link Schemas#parse}), so a bucket over
     * a {@code uuid} column applies to these bytes as BINARY, never to the text, as Iceberg's other engines
     * compute it.
     *
     * @param text the UUID's text, {@code 8-4-4-4-12} hexadecimal digits in either case ({@link Converter#uuid})
     * @return the bytes
     * @throws IllegalArgumentException for text that is not a UUID
     */
    static byte[] uuid(final String text) {
        final var bytes = Converter.uuid(text);
        if (bytes == null) {
            throw new IllegalArgumentException("not a UUID: " + text);
        }
        return bytes;
    }

    /**
     * The canonical lower-case text of the UUID whose 16 bytes, most significant first, are {@code bytes}: how a
     * {@code uuid} column stored in the Iceberg spec's form reads into core's STRING.
     *
     * @param bytes the 16 bytes
     * @return the text
     */
    static String uuid(final byte[] bytes) {
        final var buffer = ByteBuffer.wrap(bytes);
        return new UUID(buffer.getLong(), buffer.getLong()).toString();
    }

    /**
     * UTC midnight of {@code day}.
     */
    private static Instant midnight(final LocalDate day) {
        return day.atStartOfDay(ZoneOffset.UTC).toInstant();
    }

    /**
     * The last microsecond before {@code next}.
     */
    private static Instant before(final Instant next) {
        return next.minus(1, ChronoUnit.MICROS);
    }

    private static Optional<DataType> temporal(final DataType source) {
        return source == DataType.DATE || source == DataType.TIMESTAMP ? Optional.of(DataType.INT32)
                : Optional.empty();
    }

    private static Instant instant(final Object value) {
        if (value instanceof Instant at) {
            return at;
        }
        throw new IllegalArgumentException("not a date or timestamp: " + value);
    }

    /**
     * The name the spec writes for this transform.
     *
     * @return the name, such as {@code bucket[16]}
     */
    String name();

    /**
     * The type of this transform's values for a source column of {@code source}, or none when the transform does
     * not take that type.
     *
     * @param source the source column's type
     * @return the result type, or empty
     */
    Optional<DataType> result(DataType source);

    /**
     * {@code value}, a value of a column of {@code source}, transformed. NULL stays NULL.
     *
     * @param value  the source value, or null
     * @param source the source column's type
     * @return the partition value, or null
     */
    Object apply(Object value, DataType source);

    /**
     * The least and greatest source values whose transform is {@code part}, a partition value of this transform for
     * a column of {@code source}, or none when they are no range (a hash, a string prefix) or past what core holds:
     * the source bounds a partition value proves, which prune a filter on the source column.
     *
     * @param part   the partition value, not null
     * @param source the source column's type
     * @return the range, or empty
     */
    default Optional<Span> span(final Object part, final DataType source) {
        return Optional.empty();
    }

    /**
     * The source values a partition value covers, both ends included.
     *
     * @param low  the least
     * @param high the greatest
     */
    record Span(Object low, Object high) {
    }

    /**
     * The identity transform: the value itself.
     */
    record Identity() implements Transform {

        @Override
        public String name() {
            return "identity";
        }

        @Override
        public Optional<DataType> result(final DataType source) {
            // An interval's partition value has no form in the manifest's fixed[16].
            return source.nested() || source == DataType.INTERVAL ? Optional.empty() : Optional.of(source);
        }

        @Override
        public Object apply(final Object value, final DataType source) {
            return value;
        }

        @Override
        public Optional<Span> span(final Object part, final DataType source) {
            return Optional.of(new Span(part, part));
        }
    }

    /**
     * The {@code void} transform: every value NULL.
     */
    record Null() implements Transform {

        @Override
        public String name() {
            return "void";
        }

        @Override
        public Optional<DataType> result(final DataType source) {
            return Optional.of(source);
        }

        @Override
        public Object apply(final Object value, final DataType source) {
            return null;
        }
    }

    /**
     * The {@code bucket[N]} transform: the spec's hash, masked to positive, modulo N.
     *
     * @param count the number of buckets, above 0
     */
    record Bucket(int count) implements Transform {

        @Override
        public String name() {
            return "bucket[" + count + "]";
        }

        @Override
        public Optional<DataType> result(final DataType source) {
            return switch (source) {
                case INT8, INT16, INT32, INT64, DECIMAL, DATE, TIME, TIMESTAMP, STRING, BINARY ->
                        Optional.of(DataType.INT32);
                default -> Optional.empty();
            };
        }

        @Override
        public Object apply(final Object value, final DataType source) {
            return value == null ? null : (long) ((hash(value, source) & 0x7fffffff) % count);
        }
    }

    /**
     * The {@code truncate[W]} transform: integers and unscaled decimals rounded down to a multiple of W (also when
     * negative), the first W code points of a string, the first W bytes of binary.
     *
     * @param width the width truncated to, above 0
     */
    record Truncate(int width) implements Transform {

        @Override
        public String name() {
            return "truncate[" + width + "]";
        }

        @Override
        public Optional<DataType> result(final DataType source) {
            return switch (source) {
                case INT8, INT16, INT32, INT64, DECIMAL, STRING, BINARY -> Optional.of(source);
                default -> Optional.empty();
            };
        }

        @Override
        public Object apply(final Object value, final DataType source) {
            return switch (value) {
                case null -> null;
                // floorMod is never negative for a positive width, so this rounds down.
                case Long whole -> whole - Math.floorMod(whole, width);
                case BigInteger unscaled -> unscaled.subtract(unscaled.mod(BigInteger.valueOf(width)));
                case String text -> text.substring(0,
                        text.offsetByCodePoints(0, Math.min(width, text.codePointCount(0, text.length()))));
                case byte[] bytes -> Arrays.copyOf(bytes, Math.min(width, bytes.length));
                default -> throw new IllegalArgumentException("truncate does not take " + value);
            };
        }

        /**
         * An integer's partition value covers the next {@code width} integers; a decimal or text none.
         */
        @Override
        public Optional<Span> span(final Object part, final DataType source) {
            if (!(part instanceof Long whole) || !source.integer() || whole > Long.MAX_VALUE - width + 1) {
                return Optional.empty();
            }
            return Optional.of(new Span(whole, whole + width - 1));
        }
    }

    /**
     * The {@code year} transform: years since 1970, rounding down.
     */
    record Year() implements Transform {

        @Override
        public String name() {
            return "year";
        }

        @Override
        public Optional<DataType> result(final DataType source) {
            return temporal(source);
        }

        @Override
        public Object apply(final Object value, final DataType source) {
            return value == null ? null : (long) instant(value).atOffset(ZoneOffset.UTC).getYear() - 1970;
        }

        @Override
        public Optional<Span> span(final Object part, final DataType source) {
            if (!(part instanceof Long years) || Math.abs(years) > LIMIT) {
                return Optional.empty();
            }
            final var start = LocalDate.of((int) (1970 + years), 1, 1);
            return Optional.of(new Span(midnight(start), before(midnight(start.plusYears(1)))));
        }
    }

    /**
     * The {@code month} transform: months since 1970-01, rounding down.
     */
    record Month() implements Transform {

        @Override
        public String name() {
            return "month";
        }

        @Override
        public Optional<DataType> result(final DataType source) {
            return temporal(source);
        }

        @Override
        public Object apply(final Object value, final DataType source) {
            if (value == null) {
                return null;
            }
            final var at = instant(value).atOffset(ZoneOffset.UTC);
            return (at.getYear() - 1970L) * 12 + at.getMonthValue() - 1;
        }

        @Override
        public Optional<Span> span(final Object part, final DataType source) {
            if (!(part instanceof Long months) || Math.abs(months) > LIMIT * 12) {
                return Optional.empty();
            }
            final var start = LocalDate.of(1970, 1, 1).plusMonths(months);
            return Optional.of(new Span(midnight(start), before(midnight(start.plusMonths(1)))));
        }
    }

    /**
     * The {@code day} transform: the calendar day, a DATE, as Iceberg's Java library gives it.
     */
    record Day() implements Transform {

        @Override
        public String name() {
            return "day";
        }

        @Override
        public Optional<DataType> result(final DataType source) {
            return source == DataType.DATE || source == DataType.TIMESTAMP ? Optional.of(DataType.DATE)
                    : Optional.empty();
        }

        @Override
        public Object apply(final Object value, final DataType source) {
            return value == null ? null : Conversions.day(instant(value));
        }

        /**
         * A partition value of a date, or of its count of days, covers that day.
         */
        @Override
        public Optional<Span> span(final Object part, final DataType source) {
            final Instant day = switch (part) {
                case Instant at -> Conversions.day(at);
                case Long days when Math.abs(days) <= Integer.MAX_VALUE -> Conversions.date(days);
                default -> null;
            };
            return day == null ? Optional.empty()
                    : Optional.of(new Span(day, before(day.plus(1, ChronoUnit.DAYS))));
        }
    }

    /**
     * The {@code hour} transform: hours since 1970, rounding down.
     */
    record Hour() implements Transform {

        @Override
        public String name() {
            return "hour";
        }

        @Override
        public Optional<DataType> result(final DataType source) {
            return source == DataType.TIMESTAMP ? Optional.of(DataType.INT32) : Optional.empty();
        }

        @Override
        public Object apply(final Object value, final DataType source) {
            return value == null ? null : Math.floorDiv(Conversions.micros(instant(value)), HOUR);
        }

        @Override
        public Optional<Span> span(final Object part, final DataType source) {
            if (!(part instanceof Long hours) || Math.abs(hours) > Integer.MAX_VALUE) {
                return Optional.empty();
            }
            return Optional.of(new Span(Conversions.timestamp(hours * HOUR), Conversions.timestamp((hours + 1) * HOUR
                    - 1)));
        }
    }
}
