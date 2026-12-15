package com.libdbm.bigdata.core.internal;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Calendar rules for the SQL time functions, as pure functions over UTC {@link Instant} values and time-of-day
 * {@link Duration} values. No time zone is ever consulted. Results stay within the range of an ECMAScript
 * {@code Date} (8.64e15 milliseconds either side of 1970).
 */
public final class Calendar {

    /**
     * The format codes {@link #format} and {@link #parse} know.
     */
    public static final String CODES = "YymdejHIMSfpaAbBuwVGzZ%";
    /**
     * The parts an interval has, as DuckDB extracts them.
     */
    public static final Set<Part> SPAN = Set.of(Part.MILLENNIUM, Part.CENTURY, Part.DECADE, Part.YEAR, Part.QUARTER,
            Part.MONTH, Part.DAY, Part.HOUR, Part.MINUTE, Part.SECOND, Part.MILLISECOND, Part.MICROSECOND, Part.EPOCH);

    /**
     * The microseconds in a day.
     */
    public static final long DAY = 86_400_000_000L;

    /**
     * The most milliseconds from 1970 a result may be, either way.
     */
    private static final long RANGE = 8_640_000_000_000_000L;

    private static final Pattern WHOLE = Pattern.compile("^[+-]?\\d+$");
    private static final Pattern FRACTION = Pattern.compile("^[+-]?(\\d+\\.\\d*|\\.\\d+)$");
    private static final Pattern TIMED = Pattern.compile("^[+-]?\\d.*");
    private static final Pattern ELAPSED = Pattern.compile(
            "^(\\d{1,9}):(?:(\\d{1,2})(?::(?:(\\d{1,2})(?:\\.(\\d*))?)?)?)?$");
    private static final Pattern CLOCK = Pattern.compile("^(\\d{1,2}):(\\d{2})(?::(\\d{2})(?:\\.(\\d{1,6}))?)?$");

    private static final List<String> DAYS = List.of("Monday", "Tuesday", "Wednesday", "Thursday", "Friday",
            "Saturday", "Sunday");
    private static final List<String> MONTHS = List.of("January", "February", "March", "April", "May", "June",
            "July", "August", "September", "October", "November", "December");
    private static final List<String> ZONES = List.of("UTC", "+00:00", "+0000", "+00", "Z");

    private Calendar() {
    }

    private static LocalDateTime utc(final Instant at) {
        return LocalDateTime.ofInstant(at, ZoneOffset.UTC);
    }

    private static <T> Result<T, ErrorDetails> outside() {
        return Result.fail(Kind.INVALID, "the result is outside the supported date range");
    }

    /**
     * Whether {@code at} lies within the range of an ECMAScript {@code Date}: 8.64e15 milliseconds either side of
     * 1970.
     *
     * @param at an instant
     * @return true when it is within the range
     */
    public static boolean ranged(final Instant at) {
        return Math.abs(at.getEpochSecond()) <= RANGE / 1000;
    }

    /**
     * {@code at} with {@code months} added, then {@code days}, then {@code micros}. Adding months keeps the day of the
     * month, clamped to the last day of the target month, so January 31 plus one month is the end of February. A
     * result {@link #ranged} refuses is {@link Kind#INVALID}.
     */
    public static Result<Instant, ErrorDetails> shift(final Instant at, final long months, final long days,
            final long micros) {
        var out = at;
        // The one count with no absolute value, which the checks below would let through to wrap.
        if (months == Long.MIN_VALUE || days == Long.MIN_VALUE) {
            return outside();
        }
        if (months != 0) {
            // The range spans fewer than 550,000 years; past that, the arithmetic would wrap rather than fail.
            if (Math.abs(months) > 550_000L * 12) {
                return outside();
            }
            final var t = utc(out);
            final var total = t.getYear() * 12L + (t.getMonthValue() - 1) + months;
            final var month = Math.floorMod(total, 12) + 1;
            final var year = (int) Math.floorDiv(total, 12);
            final var day = Math.min(t.getDayOfMonth(), length(year, month));
            out = LocalDateTime.of(year, month, day, t.getHour(), t.getMinute(), t.getSecond(), t.getNano())
                    .toInstant(ZoneOffset.UTC);
            if (!ranged(out)) {
                return outside();
            }
        }
        if (days != 0) {
            if (Math.abs(days) > 2 * RANGE / 86_400_000L) {
                return outside();
            }
            final var millis = out.toEpochMilli() + days * 86_400_000L;
            if (Math.abs(millis) > RANGE) {
                return outside();
            }
            out = Instant.ofEpochMilli(millis).plus((out.getNano() / 1_000) % 1_000, ChronoUnit.MICROS);
        }
        if (micros != 0) {
            out = out.plus(micros, ChronoUnit.MICROS);
            if (!ranged(out)) {
                return outside();
            }
        }
        return Result.ok(out);
    }

    /**
     * The number of days in {@code month} of {@code year}.
     */
    public static int length(final int year, final int month) {
        return LocalDate.of(year, month, 1).lengthOfMonth();
    }

    /**
     * The calendar span from {@code from} to {@code to}, as DuckDB's {@code AGE} gives it: the difference of each
     * field, a negative one borrowed from the field above (a day from the days of the earlier month), with the sign of
     * {@code to - from}.
     */
    public static Interval age(final Instant to, final Instant from) {
        final var flipped = to.isBefore(from);
        final var a = utc(to);
        final var b = utc(from);
        final var sign = flipped ? -1 : 1;
        var years = sign * (a.getYear() - b.getYear());
        var months = sign * (a.getMonthValue() - b.getMonthValue());
        var days = sign * (a.getDayOfMonth() - b.getDayOfMonth());
        var hours = sign * (a.getHour() - b.getHour());
        var minutes = sign * (a.getMinute() - b.getMinute());
        var seconds = sign * (a.getSecond() - b.getSecond());
        var micros = sign * (a.getNano() / 1_000 - b.getNano() / 1_000);
        while (micros < 0) {
            micros += 1_000_000;
            seconds--;
        }
        while (seconds < 0) {
            seconds += 60;
            minutes--;
        }
        while (minutes < 0) {
            minutes += 60;
            hours--;
        }
        while (hours < 0) {
            hours += 24;
            days--;
        }
        final var borrowed = flipped ? a : b;
        while (days < 0) {
            days += length(borrowed.getYear(), borrowed.getMonthValue());
            months--;
        }
        while (months < 0) {
            months += 12;
            years--;
        }
        return new Interval(sign * (years * 12 + months), sign * days,
                sign * (((hours * 60L + minutes) * 60 + seconds) * 1_000_000 + micros));
    }

    /**
     * The interval from {@code from} to {@code at}: whole days and the micros left, each with the difference's sign,
     * as DuckDB subtracts one timestamp from another. Every two instants {@link #ranged} accepts are
     * fewer than 2^31 days apart, but their microseconds may differ by more than 2^63: that is INVALID, as an
     * interval past its range is.
     */
    public static Result<Interval, ErrorDetails> between(final Instant at, final Instant from) {
        return new Interval(0, 0, Conversions.micros(at)).minus(new Interval(0, 0, Conversions.micros(from)))
                .map(span -> new Interval(0, (int) (span.micros() / DAY), span.micros() % DAY));
    }

    /**
     * The last day of the month of {@code at}, at midnight.
     */
    public static Instant last(final Instant at) {
        final var t = utc(at);
        return LocalDate.of(t.getYear(), t.getMonthValue(), length(t.getYear(), t.getMonthValue())).atStartOfDay()
                .toInstant(ZoneOffset.UTC);
    }

    /**
     * {@code count} of {@code unit} (a part name, singular or plural), or empty for another unit, past 64 bits, or
     * months or days past the 32 bits an {@link Interval} holds them in.
     */
    public static Optional<Interval> span(final long count, final String unit) {
        final var part = Part.of(unit);
        if (part.isEmpty()) {
            return Optional.empty();
        }
        final long[] spec = switch (part.get()) {
            case MILLENNIUM -> new long[]{0, 12_000};
            case CENTURY -> new long[]{0, 1_200};
            case DECADE -> new long[]{0, 120};
            case YEAR -> new long[]{0, 12};
            case QUARTER -> new long[]{0, 3};
            case MONTH -> new long[]{0, 1};
            case WEEK -> new long[]{1, 7};
            case DAY -> new long[]{1, 1};
            case HOUR -> new long[]{2, 3_600_000_000L};
            case MINUTE -> new long[]{2, 60_000_000L};
            case SECOND -> new long[]{2, 1_000_000L};
            case MILLISECOND -> new long[]{2, 1_000L};
            case MICROSECOND -> new long[]{2, 1L};
            default -> null;
        };
        if (spec == null || count == Long.MIN_VALUE || Math.abs(count) > Long.MAX_VALUE / spec[1]) {
            return Optional.empty();
        }
        final var value = count * spec[1];
        if (spec[0] < 2 && (value < Integer.MIN_VALUE || value > Integer.MAX_VALUE)) {
            return Optional.empty();
        }
        return Optional.of(new Interval(spec[0] == 0 ? (int) value : 0, spec[0] == 1 ? (int) value : 0,
                spec[0] == 2 ? value : 0));
    }

    /**
     * The interval {@code text} writes, or empty when it writes none: pairs of a count and a unit ({@code 3 days},
     * {@code 1 year 2 months}, {@code 1.5 hours}, a fraction carried down as {@link Interval#times(double)} carries
     * it), and at most one signed time ({@code 1 day 02:30:00}, {@code -00:15}). A sum past the range of an
     * {@link Interval} writes none.
     */
    public static Optional<Interval> interval(final String text) {
        final var words = text.strip().split("\\s+");
        if (words[0].isEmpty()) {
            return Optional.empty();
        }
        var sum = Interval.ZERO;
        var timed = false;
        for (var i = 0; i < words.length; i++) {
            final var word = words[i];
            final Result<Interval, ErrorDetails> part;
            if (WHOLE.matcher(word).matches() && i + 1 < words.length) {
                final long count;
                try {
                    count = Long.parseLong(word);
                } catch (final NumberFormatException error) {
                    return Optional.empty();
                }
                final var found = span(count, words[++i]);
                if (found.isEmpty()) {
                    return Optional.empty();
                }
                part = Result.ok(found.get());
            } else if (FRACTION.matcher(word).matches() && i + 1 < words.length) {
                final var unit = span(1, words[++i]);
                if (unit.isEmpty()) {
                    return Optional.empty();
                }
                part = unit.get().times(Double.parseDouble(word));
            } else if (TIMED.matcher(word).matches() && !timed) {
                final var negative = word.startsWith("-");
                final var at = elapsed(word.replaceFirst("^[+-]", ""));
                if (at.isEmpty()) {
                    return Optional.empty();
                }
                timed = true;
                final var value = at.getAsLong();
                part = Result.ok(new Interval(0, 0, negative ? -value : value));
            } else {
                return Optional.empty();
            }
            final var added = part.then(sum::plus);
            if (!(added instanceof Ok<Interval, ErrorDetails>(var next))) {
                return Optional.empty();
            }
            sum = next;
        }
        return Optional.of(sum);
    }

    /**
     * The microseconds the clock part of interval text writes, if any, as DuckDB's interval reader takes it:
     * {@code H:M[:S[.f...]]} with hours of one to nine digits (any hour, where a TIME's {@link #clock(String)} stops
     * at 23), minutes and seconds of one or two digits below 60, either left off at the end ({@code 25:00},
     * {@code 01:}), and a fraction cut to six digits.
     */
    private static OptionalLong elapsed(final String text) {
        final var match = ELAPSED.matcher(text);
        if (!match.matches()) {
            return OptionalLong.empty();
        }
        final var hour = Long.parseLong(match.group(1));
        final var minute = match.group(2) == null ? 0 : Integer.parseInt(match.group(2));
        final var second = match.group(3) == null ? 0 : Integer.parseInt(match.group(3));
        if (minute > 59 || second > 59) {
            return OptionalLong.empty();
        }
        final var digits = match.group(4) == null ? "" : match.group(4);
        final var cut = digits.length() > 6 ? digits.substring(0, 6) : digits;
        final var fraction = Long.parseLong(cut + "0".repeat(6 - cut.length()));
        return OptionalLong.of(((hour * 60 + minute) * 60 + second) * 1_000_000L + fraction);
    }

    /**
     * {@code at}'s ISO 8601 week-numbering year and week: weeks start on Monday; week 1 holds the first Thursday.
     */
    public static Week week(final Instant at) {
        final var day = utc(at).toLocalDate();
        // The Thursday of this week decides its year.
        final var thursday = day.plusDays(4 - day.getDayOfWeek().getValue());
        final var first = LocalDate.of(thursday.getYear(), 1, 1);
        return new Week(thursday.getYear(), (int) (ChronoUnit.DAYS.between(first, thursday) / 7 + 1));
    }

    /**
     * The {@code part} of {@code at}: a {@link Long}, except {@link Part#EPOCH}, which is seconds as a {@link Double}
     * with a fraction, and {@link Part#JULIAN}, the Julian day number as a {@link Double} with the time of day as its
     * fraction. {@link Part#MILLISECOND} and {@link Part#MICROSECOND} include the seconds, as DuckDB counts
     * them.
     */
    public static Number extract(final Part part, final Instant at) {
        final var t = utc(at);
        final var micro = t.getNano() / 1_000;
        return switch (part) {
            case YEAR -> (long) t.getYear();
            case ISOYEAR -> (long) week(at).year();
            case QUARTER -> (long) ((t.getMonthValue() - 1) / 3 + 1);
            case MONTH -> (long) t.getMonthValue();
            case WEEK -> (long) week(at).week();
            case DAY -> (long) t.getDayOfMonth();
            case DAYOFWEEK -> (long) (t.getDayOfWeek().getValue() % 7);
            case ISODOW -> (long) t.getDayOfWeek().getValue();
            case DAYOFYEAR -> (long) t.getDayOfYear();
            // A century and a millennium count from year 1 (2000 is in the 20th).
            case DECADE -> (long) (t.getYear() / 10);
            case CENTURY -> (long) (t.getYear() > 0 ? (t.getYear() - 1) / 100 + 1 : t.getYear() / 100 - 1);
            case MILLENNIUM -> (long) (t.getYear() > 0 ? (t.getYear() - 1) / 1_000 + 1 : t.getYear() / 1_000 - 1);
            case YEARWEEK -> week(at).year() * 100L + week(at).week();
            // The Julian day number, with the time of day as its fraction.
            case JULIAN -> {
                final var days = Conversions.days(at);
                yield days + 2_440_588 + (Conversions.micros(at) - days * DAY) / (double) DAY;
            }
            case HOUR -> (long) t.getHour();
            case MINUTE -> (long) t.getMinute();
            case SECOND -> (long) t.getSecond();
            case MILLISECOND -> t.getSecond() * 1_000L + micro / 1_000;
            case MICROSECOND -> t.getSecond() * 1_000_000L + micro;
            case EPOCH -> Conversions.micros(at) / 1_000_000.0;
        };
    }

    /**
     * The {@code part} of the time of day {@code at}; {@link Kind#INVALID} for a part that is not of a time.
     */
    public static Result<Number, ErrorDetails> extract(final Part part, final Duration at) {
        final var micros = Conversions.micros(at);
        return switch (part) {
            case HOUR -> Result.ok(micros / 3_600_000_000L);
            case MINUTE -> Result.ok(micros / 60_000_000L % 60);
            case SECOND -> Result.ok(micros / 1_000_000L % 60);
            case MILLISECOND -> Result.ok(micros / 1_000L % 60_000);
            case MICROSECOND -> Result.ok(micros % 60_000_000L);
            case EPOCH -> Result.ok(micros / 1_000_000.0);
            default -> Result.fail(Kind.INVALID, part + " is not a part of a time");
        };
    }

    /**
     * The {@code part} of {@code span}, one of {@link #SPAN}, as DuckDB reads it: the year and month from its months,
     * the day from its days, and the time parts from its micros ({@code 26 hours} has hour 26 and day 0). A
     * {@link Long}, except {@link Part#EPOCH}, seconds as a {@link Double}, a year of 365.25 days and a month of 30.
     */
    public static Result<Number, ErrorDetails> extract(final Part part, final Interval span) {
        final var hour = 3_600_000_000L;
        final var minute = 60_000_000L;
        final long months = span.months();
        final long days = span.days();
        final var micros = span.micros();
        return switch (part) {
            case MILLENNIUM -> Result.ok(months / 12_000);
            case CENTURY -> Result.ok(months / 1_200);
            case DECADE -> Result.ok(months / 120);
            case YEAR -> Result.ok(months / 12);
            case QUARTER -> Result.ok(months % 12 / 3 + 1);
            case MONTH -> Result.ok(months % 12);
            case DAY -> Result.ok(days);
            case HOUR -> Result.ok(micros / hour);
            case MINUTE -> Result.ok(micros % hour / minute);
            case SECOND -> Result.ok(micros % minute / 1_000_000);
            case MILLISECOND -> Result.ok(micros % minute / 1_000);
            case MICROSECOND -> Result.ok(micros % minute);
            case EPOCH -> Result.ok((months / 12) * 365.25 * 86_400 + months % 12 * 30 * 86_400 + days * 86_400
                    + micros / 1_000_000.0);
            default -> Result.fail(Kind.INVALID, "An interval has no " + part);
        };
    }

    /**
     * {@code at} truncated to the start of its {@code part} (a week starts on Monday); {@link Part#MILLENNIUM},
     * {@link Part#CENTURY}, {@link Part#DECADE} and {@link Part#YEAR} down to {@link Part#MICROSECOND} apply, and
     * another part is {@link Kind#INVALID}.
     */
    public static Result<Instant, ErrorDetails> truncate(final Part part, final Instant at) {
        final var t = utc(at);
        final LocalDateTime out = switch (part) {
            // Toward year 0, as DuckDB truncates them (-15 to -10), rather than floored (-20).
            case MILLENNIUM -> LocalDate.of(t.getYear() - t.getYear() % 1_000, 1, 1).atStartOfDay();
            case CENTURY -> LocalDate.of(t.getYear() - t.getYear() % 100, 1, 1).atStartOfDay();
            case DECADE -> LocalDate.of(t.getYear() - t.getYear() % 10, 1, 1).atStartOfDay();
            case YEAR -> LocalDate.of(t.getYear(), 1, 1).atStartOfDay();
            case QUARTER -> LocalDate.of(t.getYear(), (t.getMonthValue() - 1) / 3 * 3 + 1, 1).atStartOfDay();
            case MONTH -> LocalDate.of(t.getYear(), t.getMonthValue(), 1).atStartOfDay();
            case WEEK -> t.toLocalDate().minusDays(t.getDayOfWeek().getValue() - 1L).atStartOfDay();
            case DAY -> t.toLocalDate().atStartOfDay();
            case HOUR -> t.truncatedTo(ChronoUnit.HOURS);
            case MINUTE -> t.truncatedTo(ChronoUnit.MINUTES);
            case SECOND -> t.truncatedTo(ChronoUnit.SECONDS);
            case MILLISECOND -> t.truncatedTo(ChronoUnit.MILLIS);
            case MICROSECOND -> t;
            default -> null;
        };
        if (out == null) {
            return Result.fail(Kind.INVALID, "cannot truncate to " + part);
        }
        return Result.ok(out.toInstant(ZoneOffset.UTC));
    }

    /**
     * The time of day {@code at} truncated to its {@code part}: {@link Part#HOUR} down to {@link Part#MICROSECOND}.
     */
    public static Result<Duration, ErrorDetails> truncate(final Part part, final Duration at) {
        final long unit = switch (part) {
            case HOUR -> 3_600_000_000L;
            case MINUTE -> 60_000_000L;
            case SECOND -> 1_000_000L;
            case MILLISECOND -> 1_000L;
            case MICROSECOND -> 1L;
            default -> 0L;
        };
        if (unit == 0) {
            return Result.fail(Kind.INVALID, "cannot truncate a time to " + part);
        }
        return Result.ok(Conversions.time(Conversions.micros(at) / unit * unit));
    }

    /**
     * How many {@code part} boundaries lie between {@code start} and {@code end}, negative when {@code end} is
     * earlier, as DuckDB's {@code date_diff} counts them: the difference of the two truncated to {@code part}. A week
     * is whole seven-day spans instead. {@link Kind#INVALID} for a day-of part.
     */
    public static Result<Long, ErrorDetails> difference(final Part part, final Instant start, final Instant end) {
        final var a = utc(start);
        final var b = utc(end);
        return switch (part) {
            // The years truncated toward 0, as DuckDB counts them, rather than floored.
            case MILLENNIUM -> Result.ok((long) (b.getYear() / 1_000) - a.getYear() / 1_000);
            case CENTURY -> Result.ok((long) (b.getYear() / 100) - a.getYear() / 100);
            case DECADE -> Result.ok((long) (b.getYear() / 10) - a.getYear() / 10);
            case YEAR -> Result.ok((long) b.getYear() - a.getYear());
            case QUARTER -> Result.ok((b.getYear() * 4L + (b.getMonthValue() - 1) / 3)
                    - (a.getYear() * 4L + (a.getMonthValue() - 1) / 3));
            case MONTH -> Result.ok((b.getYear() * 12L + b.getMonthValue()) - (a.getYear() * 12L + a.getMonthValue()));
            case WEEK -> Result.ok((Conversions.days(end) - Conversions.days(start)) / 7);
            case DAY -> Result.ok(Conversions.days(end) - Conversions.days(start));
            case HOUR -> Result.ok(floor(end, 3_600_000_000L) - floor(start, 3_600_000_000L));
            case MINUTE -> Result.ok(floor(end, 60_000_000L) - floor(start, 60_000_000L));
            case SECOND -> Result.ok(floor(end, 1_000_000L) - floor(start, 1_000_000L));
            case MILLISECOND -> Result.ok(floor(end, 1_000L) - floor(start, 1_000L));
            case MICROSECOND -> Result.ok(Conversions.micros(end) - Conversions.micros(start));
            default -> Result.fail(Kind.INVALID, "cannot count " + part + " boundaries");
        };
    }

    private static long floor(final Instant at, final long unit) {
        return Math.floorDiv(Conversions.micros(at), unit);
    }

    /**
     * The time of day {@code text} writes as {@code H:MM[:SS[.f...]]} (hours 0 to 23, up to six digits), if any.
     */
    public static Optional<Duration> clock(final String text) {
        final var match = CLOCK.matcher(text.strip());
        if (!match.matches()) {
            return Optional.empty();
        }
        final var hour = Integer.parseInt(match.group(1));
        final var minute = Integer.parseInt(match.group(2));
        final var second = match.group(3) == null ? 0 : Integer.parseInt(match.group(3));
        if (hour > 23 || minute > 59 || second > 59) {
            return Optional.empty();
        }
        final var digits = match.group(4) == null ? "" : match.group(4);
        final var fraction = Integer.parseInt(digits + "0".repeat(6 - digits.length()));
        return Optional.of(Duration.ofHours(hour).plusMinutes(minute).plusSeconds(second).plusNanos(fraction * 1_000L));
    }

    /**
     * {@code at} (a time of day) as {@code HH:MM:SS}. A fraction is written without
     * trailing zeros ({@code 10:30:00.5}); with {@code fraction} it is always six digits
     * ({@code 10:30:00.000000}).
     */
    public static String clock(final Duration at, final boolean fraction) {
        final var micros = Conversions.micros(at);
        final var text = pad(micros / 3_600_000_000L, 2, '0') + ":" + pad(micros / 60_000_000L % 60, 2, '0') + ":"
                + pad(micros / 1_000_000L % 60, 2, '0');
        final var part = micros % 1_000_000L;
        if (fraction) {
            return text + "." + pad(part, 6, '0');
        }
        if (part == 0) {
            return text;
        }
        var digits = pad(part, 6, '0');
        while (digits.endsWith("0")) {
            digits = digits.substring(0, digits.length() - 1);
        }
        return text + "." + digits;
    }

    /**
     * Whether {@code at} is a time of day: zero up to, not including, a day.
     */
    public static boolean daytime(final Duration at) {
        final var micros = Conversions.micros(at);
        return micros >= 0 && micros < DAY;
    }

    /**
     * The time of day {@code at} shifted by {@code micros}, wrapped to a day.
     */
    public static Duration wrap(final Duration at, final long micros) {
        return Conversions.time(Math.floorMod(Conversions.micros(at) + micros, DAY));
    }

    /**
     * The first code in {@code pattern} that {@link #format} and {@link #parse} do not know, if any.
     */
    public static Optional<String> unknown(final String pattern) {
        for (var i = 0; i < pattern.length(); i++) {
            if (pattern.charAt(i) != '%') {
                continue;
            }
            if (i + 1 >= pattern.length()) {
                return Optional.of("%");
            }
            if (CODES.indexOf(pattern.charAt(i + 1)) < 0) {
                return Optional.of("%" + pattern.charAt(i + 1));
            }
            i++;
        }
        return Optional.empty();
    }

    /**
     * {@code value}'s text padded on the left with {@code fill} to {@code width}.
     */
    private static String pad(final long value, final int width, final char fill) {
        final var text = Long.toString(value);
        return text.length() >= width ? text : String.valueOf(fill).repeat(width - text.length()) + text;
    }

    /**
     * {@code at} written by {@code pattern}'s strftime codes, in English and UTC: {@code %z} writes {@code +0000}
     * and {@code %Z} writes {@code UTC}. {@link Kind#INVALID} for an unknown code or a lone {@code %}.
     */
    public static Result<String, ErrorDetails> format(final Instant at, final String pattern) {
        final var t = utc(at);
        final var out = new StringBuilder();
        for (var i = 0; i < pattern.length(); i++) {
            final var c = pattern.charAt(i);
            if (c != '%') {
                out.append(c);
                continue;
            }
            if (i + 1 >= pattern.length()) {
                return Result.fail(Kind.INVALID, "A format ends with a lone %");
            }
            final var code = pattern.charAt(++i);
            final var hour = t.getHour() % 12 == 0 ? 12 : t.getHour() % 12;
            final var weekday = t.getDayOfWeek().getValue();
            final String text = switch (code) {
                case 'Y' -> pad(t.getYear(), 4, '0');
                case 'y' -> pad(Math.floorMod(t.getYear(), 100), 2, '0');
                case 'm' -> pad(t.getMonthValue(), 2, '0');
                case 'd' -> pad(t.getDayOfMonth(), 2, '0');
                case 'e' -> pad(t.getDayOfMonth(), 2, ' ');
                case 'j' -> pad(t.getDayOfYear(), 3, '0');
                case 'H' -> pad(t.getHour(), 2, '0');
                case 'I' -> pad(hour, 2, '0');
                case 'M' -> pad(t.getMinute(), 2, '0');
                case 'S' -> pad(t.getSecond(), 2, '0');
                case 'f' -> pad(t.getNano() / 1_000, 6, '0');
                case 'p' -> t.getHour() < 12 ? "AM" : "PM";
                case 'a' -> DAYS.get(weekday - 1).substring(0, 3);
                case 'A' -> DAYS.get(weekday - 1);
                case 'b' -> MONTHS.get(t.getMonthValue() - 1).substring(0, 3);
                case 'B' -> MONTHS.get(t.getMonthValue() - 1);
                case 'u' -> Integer.toString(weekday);
                case 'w' -> Integer.toString(weekday % 7);
                case 'V' -> pad(week(at).week(), 2, '0');
                case 'G' -> pad(week(at).year(), 4, '0');
                case 'z' -> "+0000";
                case 'Z' -> "UTC";
                case '%' -> "%";
                default -> null;
            };
            if (text == null) {
                return Result.fail(Kind.INVALID, "Unknown format code %" + code);
            }
            out.append(text);
        }
        return Result.ok(out.toString());
    }

    /**
     * The timestamp {@code text} holds by {@code pattern}'s strptime codes, or empty when it does not match. A field
     * the pattern lacks is taken from 1900-01-01 00:00, as DuckDB and C take it, and {@code %G}, {@code %V} and
     * {@code %u} or {@code %w} name an ISO week date. Names are English; {@code %z} and {@code %Z} accept only UTC.
     * {@link Kind#INVALID} for an unknown code or a lone {@code %}.
     */
    public static Result<Optional<Instant>, ErrorDetails> parse(final String text, final String pattern) {
        final var reader = new Reader(text);
        for (var i = 0; i < pattern.length(); i++) {
            final var c = pattern.charAt(i);
            if (c != '%') {
                if (reader.at >= text.length() || text.charAt(reader.at) != c) {
                    return Result.ok(Optional.empty());
                }
                reader.at++;
                continue;
            }
            if (i + 1 >= pattern.length()) {
                return Result.fail(Kind.INVALID, "A format ends with a lone %");
            }
            final var code = pattern.charAt(++i);
            if (CODES.indexOf(code) < 0) {
                return Result.fail(Kind.INVALID, "Unknown format code %" + code);
            }
            if (!step(reader, code)) {
                return Result.ok(Optional.empty());
            }
        }
        if (reader.at != text.length()) {
            return Result.ok(Optional.empty());
        }
        return Result.ok(build(reader, pattern.contains("%j")));
    }

    /**
     * Read one {@code code} at the reader's position; false when the text does not match.
     */
    private static boolean step(final Reader reader, final char code) {
        final var text = reader.text;
        switch (code) {
            case 'Y' -> {
                final var value = reader.number(4, 4);
                if (value == null) {
                    return false;
                }
                reader.year = value;
            }
            case 'G' -> {
                reader.iso = reader.number(4, 4);
                return reader.iso != null;
            }
            case 'y' -> {
                final var value = reader.number(1, 2);
                if (value == null) {
                    return false;
                }
                reader.year = value < 69 ? 2000 + value : 1900 + value;
            }
            case 'm' -> {
                final var value = reader.number(1, 2);
                if (value == null) {
                    return false;
                }
                reader.month = value;
            }
            case 'd', 'e' -> {
                while (code == 'e' && reader.at < text.length() && text.charAt(reader.at) == ' ') {
                    reader.at++;
                }
                final var value = reader.number(1, 2);
                if (value == null) {
                    return false;
                }
                reader.day = value;
            }
            case 'j' -> {
                final var value = reader.number(1, 3);
                if (value == null) {
                    return false;
                }
                reader.month = 1;
                reader.day = value;
            }
            case 'H' -> {
                final var value = reader.number(1, 2);
                if (value == null) {
                    return false;
                }
                reader.hour = value;
            }
            case 'I' -> {
                reader.twelve = reader.number(1, 2);
                return reader.twelve != null;
            }
            case 'M' -> {
                final var value = reader.number(1, 2);
                if (value == null) {
                    return false;
                }
                reader.minute = value;
            }
            case 'S' -> {
                final var value = reader.number(1, 2);
                if (value == null) {
                    return false;
                }
                reader.second = value;
            }
            case 'f' -> {
                final var start = reader.at;
                final var value = reader.number(1, 6);
                if (value == null) {
                    return false;
                }
                reader.micros = value * (int) Math.pow(10, 6 - (reader.at - start));
            }
            case 'p' -> {
                if (text.length() - reader.at < 2) {
                    return false;
                }
                final var mark = text.substring(reader.at, reader.at + 2).toUpperCase(Locale.ROOT);
                if (!mark.equals("AM") && !mark.equals("PM")) {
                    return false;
                }
                reader.pm = mark.equals("PM");
                reader.at += 2;
            }
            case 'a', 'A' -> {
                return reader.word(DAYS, code == 'a') >= 0;
            }
            case 'b', 'B' -> {
                final var index = reader.word(MONTHS, code == 'b');
                if (index < 0) {
                    return false;
                }
                reader.month = index + 1;
            }
            case 'V' -> {
                reader.week = reader.number(1, 2);
                return reader.week != null;
            }
            case 'u' -> {
                reader.weekday = reader.number(1, 1);
                return reader.weekday != null;
            }
            case 'w' -> {
                final var value = reader.number(1, 1);
                // 7 would read as Sunday, which 0 writes.
                if (value == null || value > 6) {
                    return false;
                }
                reader.weekday = value == 0 ? 7 : value;
            }
            case 'z', 'Z' -> {
                for (final var zone : ZONES) {
                    if (text.startsWith(zone, reader.at)) {
                        reader.at += zone.length();
                        return true;
                    }
                }
                return false;
            }
            default -> {
                if (reader.at >= text.length() || text.charAt(reader.at) != '%') {
                    return false;
                }
                reader.at++;
            }
        }
        return true;
    }

    /**
     * The timestamp the fields {@code reader} read name, or empty when they name none.
     */
    private static Optional<Instant> build(final Reader reader, final boolean ordinal) {
        var hour = reader.hour;
        if (reader.twelve != null) {
            if (reader.twelve < 1 || reader.twelve > 12) {
                return Optional.empty();
            }
            hour = reader.twelve % 12 + (Boolean.TRUE.equals(reader.pm) ? 12 : 0);
        } else if (reader.pm != null) {
            // An AM or PM marker reads the hour on a 12-hour clock, as DuckDB does: 13:30 PM names no time.
            if (hour < 1 || hour > 12) {
                return Optional.empty();
            }
            hour = hour % 12 + (reader.pm ? 12 : 0);
        }
        if (reader.month < 1 || reader.month > 12 || hour > 23 || reader.minute > 59 || reader.second > 59) {
            return Optional.empty();
        }
        final var nanos = reader.micros * 1_000;
        if (reader.week != null) {
            // Monday of ISO week 1 is the Monday on or before January 4. A weekday out of range lands in another
            // week, which the check rejects.
            final var year = reader.iso != null ? reader.iso : reader.year;
            final var january = LocalDate.of(year, 1, 4);
            final var date = january.plusDays(-(january.getDayOfWeek().getValue() - 1L) + (reader.week - 1) * 7L
                    + (reader.weekday == null ? 1 : reader.weekday) - 1L);
            final var at = date.atTime(hour, reader.minute, reader.second, nanos).toInstant(ZoneOffset.UTC);
            if (reader.week < 1 || !week(date.atStartOfDay().toInstant(ZoneOffset.UTC)).equals(new Week(year,
                    reader.week))) {
                return Optional.empty();
            }
            return Optional.of(at);
        }
        final var year = reader.iso != null ? reader.iso : reader.year;
        if (!ordinal && (reader.day < 1 || reader.day > length(year, reader.month))) {
            return Optional.empty();
        }
        if (ordinal && (reader.day < 1 || reader.day > (length(year, 2) == 29 ? 366 : 365))) {
            return Optional.empty();
        }
        return Optional.of(LocalDate.of(year, reader.month, 1).plusDays(reader.day - 1L)
                .atTime(hour, reader.minute, reader.second, nanos).toInstant(ZoneOffset.UTC));
    }

    /**
     * {@code at} as ISO-8601 UTC text: milliseconds always, microseconds
     * when there are any, and a year outside 0 to 9999 signed and six digits wide.
     *
     * @param at the instant
     * @return the text, such as {@code 2024-01-01T10:00:00.000Z}
     */
    public static String iso(final Instant at) {
        final var time = at.atOffset(ZoneOffset.UTC);
        final var year = time.getYear();
        final var out = new StringBuilder();
        if (year >= 0 && year <= 9999) {
            out.append(digits(year, 4));
        } else {
            out.append(year < 0 ? '-' : '+').append(digits(Math.abs(year), year < 0 && year >= -9999 ? 4 : 6));
        }
        final var micros = time.getNano() / 1000;
        out.append('-').append(digits(time.getMonthValue(), 2)).append('-').append(digits(time.getDayOfMonth(), 2))
                .append('T').append(digits(time.getHour(), 2)).append(':').append(digits(time.getMinute(), 2))
                .append(':').append(digits(time.getSecond(), 2)).append('.').append(digits(micros / 1000, 3));
        if (micros % 1000 != 0) {
            out.append(digits(micros % 1000, 3));
        }
        return out.append('Z').toString();
    }

    private static String digits(final long value, final int width) {
        final var text = Long.toString(value);
        return text.length() >= width ? text : "0".repeat(width - text.length()) + text;
    }

    /**
     * A field of a date, timestamp or time, as {@code EXTRACT}, {@code DATE_TRUNC} and {@code DATE_DIFF} name it.
     */
    public enum Part {
        YEAR, ISOYEAR, QUARTER, MONTH, WEEK, DAY, DAYOFWEEK, ISODOW, DAYOFYEAR, DECADE, CENTURY, MILLENNIUM, YEARWEEK,
        JULIAN, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND, EPOCH;

        /**
         * DuckDB's other names for the parts (its {@code GetDatePartSpecifier}).
         */
        private static final Map<String, Part> ALIASES = Map.ofEntries(Map.entry("y", YEAR), Map.entry("yr", YEAR),
                Map.entry("yrs", YEAR), Map.entry("mon", MONTH), Map.entry("mons", MONTH), Map.entry("d", DAY),
                Map.entry("dayofmonth", DAY), Map.entry("dec", DECADE), Map.entry("decs", DECADE),
                Map.entry("cent", CENTURY), Map.entry("centuries", CENTURY), Map.entry("c", CENTURY),
                Map.entry("mil", MILLENNIUM), Map.entry("mils", MILLENNIUM), Map.entry("millenia", MILLENNIUM),
                Map.entry("millenium", MILLENNIUM), Map.entry("us", MICROSECOND), Map.entry("usec", MICROSECOND),
                Map.entry("usecs", MICROSECOND), Map.entry("usecond", MICROSECOND),
                Map.entry("useconds", MICROSECOND), Map.entry("ms", MILLISECOND), Map.entry("msec", MILLISECOND),
                Map.entry("msecs", MILLISECOND), Map.entry("msecond", MILLISECOND),
                Map.entry("mseconds", MILLISECOND), Map.entry("sec", SECOND), Map.entry("secs", SECOND),
                Map.entry("s", SECOND), Map.entry("min", MINUTE), Map.entry("mins", MINUTE), Map.entry("m", MINUTE),
                Map.entry("hr", HOUR), Map.entry("hrs", HOUR), Map.entry("h", HOUR), Map.entry("dow", DAYOFWEEK),
                Map.entry("weekday", DAYOFWEEK), Map.entry("doy", DAYOFYEAR), Map.entry("w", WEEK),
                Map.entry("weekofyear", WEEK), Map.entry("jd", JULIAN));

        /**
         * The part {@code name} names, case-insensitively and with DuckDB's aliases ({@code y}, {@code mon},
         * {@code d}, {@code h}, {@code min}, {@code sec}, {@code ms}, {@code us}, {@code dow}, {@code doy},
         * {@code w} and the rest, and plurals such as {@code days}).
         */
        public static Optional<Part> of(final String name) {
            final var lower = name.toLowerCase(Locale.ROOT);
            final var alias = ALIASES.get(lower);
            if (alias != null) {
                return Optional.of(alias);
            }
            final var bare = lower.length() > 1 && lower.endsWith("s") ? lower.substring(0, lower.length() - 1)
                    : lower;
            final var found = ALIASES.get(bare);
            if (found != null) {
                return Optional.of(found);
            }
            for (final var part : values()) {
                if (part.toString().equals(bare)) {
                    return Optional.of(part);
                }
            }
            return Optional.empty();
        }

        /**
         * Whether the part is a field of the date, not of the time of day.
         */
        public boolean dated() {
            return ordinal() < HOUR.ordinal();
        }

        /**
         * The lower-case name, as SQL writes it.
         */
        @Override
        public String toString() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /**
     * An ISO 8601 week-numbering year and week.
     *
     * @param year the week-numbering year
     * @param week the week, from 1
     */
    public record Week(int year, int week) {
    }

    /**
     * The state of one {@link #parse}: the fields read so far and the position in the text.
     */
    private static final class Reader {

        private final String text;
        private int at;
        private int year = 1900;
        private int month = 1;
        private int day = 1;
        private int hour;
        private int minute;
        private int second;
        private int micros;
        private Integer twelve;
        private Integer iso;
        private Integer week;
        private Integer weekday;
        private Boolean pm;

        private Reader(final String text) {
            this.text = text;
        }

        /**
         * From {@code min} to {@code max} digits as a number, or null.
         */
        private Integer number(final int min, final int max) {
            var end = at;
            while (end < text.length() && end - at < max && Character.isDigit(text.charAt(end))
                    && text.charAt(end) < 0x80) {
                end++;
            }
            if (end - at < min) {
                return null;
            }
            final var value = Integer.parseInt(text.substring(at, end));
            at = end;
            return value;
        }

        /**
         * The index of the name in {@code names} the text holds here, full or its first three letters, or -1.
         */
        private int word(final List<String> names, final boolean short3) {
            for (var index = 0; index < names.size(); index++) {
                final var candidate = short3 ? names.get(index).substring(0, 3) : names.get(index);
                if (text.length() - at >= candidate.length()
                        && text.substring(at, at + candidate.length()).equalsIgnoreCase(candidate)) {
                    at += candidate.length();
                    return index;
                }
            }
            return -1;
        }
    }
}
