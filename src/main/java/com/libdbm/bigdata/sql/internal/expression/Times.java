package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.*;
import com.libdbm.bigdata.core.internal.Calendar;
import com.libdbm.bigdata.sql.internal.BinaryOperator;
import com.libdbm.bigdata.sql.internal.Kernels;
import com.libdbm.bigdata.sql.internal.Started;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.function.Function;

/**
 * The date and time functions of the {@link Functions} registry, over {@link Calendar}. Each function checks its
 * arguments when the query is planned, and a value a function cannot take (a date out of range, text that does not
 * match a format) is an Err of kind INVALID for the rows that hold it. Every function gives NULL on a row where an
 * argument is NULL.
 *
 * <p>Dates and timestamps are {@link Instant} values in UTC, and times of day are {@link Duration} values. A part
 * ({@code 'month'}) and an interval are literal arguments, which the planner checks.
 */
public final class Times {

    /**
     * The fractional-seconds digits a timestamp value holds: microseconds.
     */
    public static final int UNIT = 6;
    /**
     * The message of a date or timestamp outside the calendar's range, as overflow is reported.
     */
    static final String OVERFLOW = "date overflow: the result is outside the range of a DATE or TIMESTAMP";
    /**
     * The functions, for the registry.
     */
    static final List<Builtin> TABLE = List.of(
            shorthand("YEAR", Calendar.Part.YEAR), shorthand("QUARTER", Calendar.Part.QUARTER),
            shorthand("MONTH", Calendar.Part.MONTH), shorthand("DAY", Calendar.Part.DAY),
            shorthand("HOUR", Calendar.Part.HOUR), shorthand("MINUTE", Calendar.Part.MINUTE),
            shorthand("SECOND", Calendar.Part.SECOND), shorthand("DAYOFWEEK", Calendar.Part.DAYOFWEEK),
            shorthand("DAYOFYEAR", Calendar.Part.DAYOFYEAR), shorthand("WEEK", Calendar.Part.WEEK),
            new Builtin("DATE_PART", List.of(), 2, 2,
                    (name, arguments) -> part(name, arguments.getFirst())
                            .then(part -> fits(name, part, arguments.getLast(), false)),
                    kernel(1, call -> extract(part(call)))),
            new Builtin("DATE_TRUNC", List.of(), 2, 2,
                    (name, arguments) -> part(name, arguments.getFirst())
                            .then(part -> fits(name, part, arguments.getLast(), true)),
                    kernel(1, call -> truncate(part(call)))),
            new Builtin("DATE_DIFF", List.of("DATEDIFF"), 3, 3, Times::difference,
                    kernel(1, call -> difference(part(call)))),
            new Builtin("DATE_ADD", List.of(), 2, 2, Times::shift, Times.shift(false)),
            new Builtin("DATE_SUB", List.of(), 2, 2, Times::shift, Times.shift(true)),
            new Builtin("LAST_DAY", List.of(), 1, 1, (name, arguments) -> dated(name, arguments, DataType.DATE),
                    kernel(0, call -> values -> Result.ok(Calendar.last((Instant) values.getFirst())))),
            constructor("MAKE_DATE", 3, DataType.DATE), constructor("MAKE_TIMESTAMP", 6, DataType.TIMESTAMP),
            constructor("MAKE_TIME", 3, DataType.TIME), constructor("TO_TIMESTAMP", 1, DataType.TIMESTAMP),
            new Builtin("AGE", List.of(), 2, 2, Times::aging, kernel(0, call -> values ->
                    Result.ok(Calendar.age((Instant) values.getFirst(), (Instant) values.getLast())))),
            new Builtin("EPOCH", List.of(), 1, 1, (name, arguments) -> dated(name, arguments, DataType.FLOAT64),
                    kernel(0, call -> values -> Result.ok(Conversions.micros((Instant) values.getFirst())
                            / 1_000_000.0))),
            // Toward zero, as DuckDB counts.
            new Builtin("EPOCH_MS", List.of(), 1, 1, (name, arguments) -> dated(name, arguments, DataType.INT64),
                    kernel(0, call -> values -> Result.ok(Conversions.micros((Instant) values.getFirst()) / 1_000))),
            format("STRFTIME"), format("STRPTIME"), format("TRY_STRPTIME"),
            current("CURRENT_DATE", DataType.DATE), current("CURRENT_TIME", DataType.TIME),
            current("CURRENT_TIMESTAMP", DataType.TIMESTAMP), current("NOW", DataType.TIMESTAMP));
    /**
     * The parts of a time of day.
     */
    private static final Set<Calendar.Part> CLOCK = Set.of(Calendar.Part.HOUR, Calendar.Part.MINUTE,
            Calendar.Part.SECOND, Calendar.Part.MILLISECOND, Calendar.Part.MICROSECOND);
    /**
     * The parts {@code DATE_TRUNC} takes.
     */
    private static final Set<Calendar.Part> TRUNCATED = Set.of(Calendar.Part.MILLENNIUM, Calendar.Part.CENTURY,
            Calendar.Part.DECADE, Calendar.Part.YEAR, Calendar.Part.QUARTER,
            Calendar.Part.MONTH, Calendar.Part.WEEK, Calendar.Part.DAY, Calendar.Part.HOUR, Calendar.Part.MINUTE,
            Calendar.Part.SECOND, Calendar.Part.MILLISECOND, Calendar.Part.MICROSECOND);
    /**
     * The functions that read the statement's start.
     */
    private static final Set<String> CURRENT = Set.of("CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "NOW");
    /**
     * The names of the arithmetic operators, which the messages use.
     */
    private static final Map<BinaryOperator, String> OPERATORS = Map.of(BinaryOperator.PLUS, "add",
            BinaryOperator.MINUS, "subtract", BinaryOperator.TIMES, "multiply", BinaryOperator.DIVIDE, "divide",
            BinaryOperator.MODULO, "modulo");
    /**
     * The operators' symbols by their names, which the messages on intervals use.
     */
    private static final Map<String, String> SYMBOLS = Map.of("add", "+", "subtract", "-", "multiply", "*", "divide",
            "/", "modulo", "%");
    /**
     * Arithmetic on a date with a whole number of days, another date or a time, and arithmetic giving or taking an
     * interval. It is not registered under a name; {@link #arithmetic} calls it with the operator's name.
     */
    private static final Builtin ARITHMETIC = new Builtin("ARITHMETIC", List.of(), 2, 2, Times::arithmetic,
            kernel(0, Times::arithmetic));

    private Times() {
    }

    /**
     * Whether {@code name} is a current-time function, which reads the statement's start ({@link Started}) and so
     * is the same on every row: the planner evaluates it once, as a literal.
     *
     * @param name the function's name, upper case
     * @return true for CURRENT_DATE, CURRENT_TIME, CURRENT_TIMESTAMP and NOW
     */
    public static boolean current(final String name) {
        return CURRENT.contains(name);
    }

    /**
     * {@code left operator right} where either side is a date, timestamp, time or interval: {@code date + int},
     * {@code date - date}, {@code date + time}, {@code timestamp - timestamp}, the arithmetic of intervals and their
     * mirrors.
     *
     * @param operator an arithmetic operator
     * @param left     the left operand
     * @param right    the right operand
     * @return the expression, or an Err of kind INVALID for a combination without a meaning ({@code Cannot apply
     * multiply to date and int8}, {@code Cannot apply - to interval and date}, {@code Cannot subtract one time
     * from another: use DATE_DIFF(part, start, end)})
     */
    public static Result<PhysicalExpression, ErrorDetails> arithmetic(final BinaryOperator operator,
                                                                      final PhysicalExpression left, final PhysicalExpression right) {
        final var name = OPERATORS.get(operator);
        final var arguments = List.of(left, right);
        return ARITHMETIC.check(name, arguments)
                .map(signature -> new PhysicalFunctionExpression(name, ARITHMETIC, arguments, signature));
    }

    private static <T> Result<T, ErrorDetails> invalid(final String message) {
        return Result.fail(Kind.INVALID, message);
    }

    // The NULL literal.
    private static boolean nothing(final PhysicalExpression expression) {
        return expression instanceof PhysicalLiteralExpression(var value, var _, var _, var _) && value == null;
    }

    // A type held as an Instant.
    private static boolean dated(final DataType type) {
        return type == DataType.DATE || type == DataType.TIMESTAMP;
    }

    private static DataType extracted(final Calendar.Part part) {
        return part == Calendar.Part.EPOCH || part == Calendar.Part.JULIAN ? DataType.FLOAT64 : DataType.INT64;
    }

    /**
     * An overflow of the calendar's range, reported as an Err.
     */
    private static Result<Object, ErrorDetails> bounded(final Result<Instant, ErrorDetails> at) {
        return at.ok() ? at.map(Object.class::cast) : invalid(OVERFLOW);
    }

    /**
     * A kernel that evaluates the arguments from {@code first} on (those before are literals the plan read), then
     * the step {@code plan} gives for the call over each row's values. A row with a NULL argument is NULL.
     */
    private static Builtin.Kernel kernel(final int first, final Function<PhysicalFunctionExpression, Step> plan) {
        return kernel(first, -1, plan);
    }

    /**
     * As {@link #kernel(int, Function)}, evaluating {@code count} arguments from {@code first}; -1 for the rest.
     */
    private static Builtin.Kernel kernel(final int first, final int count,
                                         final Function<PhysicalFunctionExpression, Step> plan) {
        return (call, batch) -> {
            final var step = plan.apply(call);
            final var arguments = call.arguments().subList(first, count < 0 ? call.arguments().size()
                    : first + count);
            final var columns = new ArrayList<Column>(arguments.size());
            for (final var argument : arguments) {
                final var evaluated = argument.column(batch);
                if (!(evaluated instanceof Ok<Column, ErrorDetails>(var column))) {
                    return evaluated;
                }
                columns.add(column);
            }
            final var data = new ArrayList<Object>(batch.rows());
            rows:
            for (var i = 0; i < batch.rows(); i++) {
                final var values = new ArrayList<Object>(columns.size());
                for (final var column : columns) {
                    final var value = column.value(i);
                    if (value == null) {
                        data.add(null);
                        continue rows;
                    }
                    values.add(value);
                }
                final var applied = step.apply(values);
                if (!(applied instanceof Ok<Object, ErrorDetails>(var value))) {
                    return applied.cast();
                }
                data.add(value);
            }
            return Kernels.values("expr", call.type(), data);
        };
    }

    /**
     * {@code YEAR(x)} and the others: {@code DATE_PART} of one part.
     */
    private static Builtin shorthand(final String name, final Calendar.Part part) {
        return new Builtin(name, List.of(), 1, 1, (written, arguments) -> fits(written, part, arguments.getFirst(),
                false), kernel(0, call -> extract(part)));
    }

    // ---- parts: DATE_PART, the shorthands, DATE_TRUNC

    /**
     * The part {@code argument} names: a string literal.
     */
    private static Result<Calendar.Part, ErrorDetails> part(final String name, final PhysicalExpression argument) {
        if (!(argument instanceof PhysicalLiteralExpression(var value, var _, var _, var _))
                || !(value instanceof String text)) {
            return invalid("The part of " + name + " must be a string literal");
        }
        return Calendar.Part.of(text).<Result<Calendar.Part, ErrorDetails>>map(Result::ok)
                .orElseGet(() -> invalid("Unknown part \"" + text + "\""));
    }

    /**
     * The part of a call the plan checked.
     */
    private static Calendar.Part part(final PhysicalFunctionExpression call) {
        final var literal = (PhysicalLiteralExpression) call.arguments().getFirst();
        return Calendar.Part.of((String) literal.value()).orElseThrow();
    }

    /**
     * Whether {@code argument}'s type has {@code part}, and the result type of extracting or truncating it.
     */
    private static Result<Builtin.Signature, ErrorDetails> fits(final String name, final Calendar.Part part,
                                                                final PhysicalExpression argument, final boolean truncating) {
        if (truncating && !TRUNCATED.contains(part)) {
            return invalid("DATE_TRUNC cannot truncate to " + part);
        }
        final var type = argument.type();
        final var result = Builtin.Signature.of(truncating ? type : extracted(part));
        if (nothing(argument)) {
            return Result.ok(result);
        }
        final boolean fits;
        switch (type) {
            case DATE -> fits = part.dated() || part == Calendar.Part.EPOCH;
            case TIME -> fits = CLOCK.contains(part) || part == Calendar.Part.EPOCH;
            case TIMESTAMP -> fits = true;
            case INTERVAL -> {
                if (truncating) {
                    return invalid(name + " takes a DATE, TIMESTAMP or TIME, not " + type.label());
                }
                fits = Calendar.SPAN.contains(part);
            }
            default -> {
                return invalid(name + " takes a DATE, TIMESTAMP or TIME, not " + type.label());
            }
        }
        if (!fits) {
            return invalid(name + ": a " + type.label() + " has no " + part);
        }
        return Result.ok(result);
    }

    private static Step extract(final Calendar.Part part) {
        return values -> switch (values.getFirst()) {
            case Duration at -> Calendar.extract(part, at).map(Object.class::cast);
            case Instant at -> Result.ok(Calendar.extract(part, at));
            case Interval span -> Calendar.extract(part, span).map(Object.class::cast);
            default -> throw new IllegalStateException("DATE_PART of " + values.getFirst());
        };
    }

    private static Step truncate(final Calendar.Part part) {
        return values -> switch (values.getFirst()) {
            case Duration at -> Calendar.truncate(part, at).map(Object.class::cast);
            case Instant at -> Calendar.truncate(part, at).map(Object.class::cast);
            default -> throw new IllegalStateException("DATE_TRUNC of " + values.getFirst());
        };
    }

    /**
     * {@code DATE_DIFF(part, start, end)}: two dates or timestamps, or two times.
     */
    private static Result<Builtin.Signature, ErrorDetails> difference(final String name,
                                                                      final List<PhysicalExpression> arguments) {
        final var parted = part(name, arguments.getFirst());
        if (!(parted instanceof Ok<Calendar.Part, ErrorDetails>(var part))) {
            return parted.cast();
        }
        final var start = arguments.get(1);
        final var end = arguments.get(2);
        final var result = Builtin.Signature.of(DataType.INT64);
        if (nothing(start) || nothing(end)) {
            return Result.ok(result);
        }
        final var a = start.type();
        final var b = end.type();
        final var times = a == DataType.TIME && b == DataType.TIME;
        if (!times && !(dated(a) && dated(b))) {
            return invalid("DATE_DIFF takes two DATEs or TIMESTAMPs, or two TIMEs, not " + a.label() + " and "
                    + b.label());
        }
        if (!(times ? CLOCK : TRUNCATED).contains(part)) {
            return invalid("DATE_DIFF cannot count " + part + " boundaries");
        }
        return Result.ok(result);
    }

    // ---- DATE_DIFF

    /**
     * The {@code part} boundaries crossed; a time counts as that time on 1970-01-01.
     */
    private static Step difference(final Calendar.Part part) {
        return values -> Calendar.difference(part, instant(values.getFirst()), instant(values.getLast()))
                .map(Object.class::cast);
    }

    private static Instant instant(final Object value) {
        return value instanceof Duration time ? Instant.EPOCH.plus(time) : (Instant) value;
    }

    /**
     * {@code DATE_ADD(x, INTERVAL ...)} and {@code DATE_SUB}. The second argument is the interval literal; a date
     * shifted by hours, minutes or seconds is a timestamp.
     */
    private static Result<Builtin.Signature, ErrorDetails> shift(final String name,
                                                                 final List<PhysicalExpression> arguments) {
        if (!(arguments.getLast() instanceof PhysicalLiteralExpression(var value, var _, var _, var _))
                || !(value instanceof Interval(int months, int days, long micros))) {
            return invalid(name + " takes a DATE, TIMESTAMP or TIME and an INTERVAL literal");
        }
        final var operand = arguments.getFirst();
        final var type = operand.type();
        if (nothing(operand)) {
            return Result.ok(Builtin.Signature.of(type));
        }
        if (type == DataType.TIME && (months != 0 || days != 0)) {
            return invalid("A TIME can be shifted by hours, minutes and seconds, not by months or days");
        }
        if (!dated(type) && type != DataType.TIME) {
            return invalid("An INTERVAL shifts a DATE, TIMESTAMP or TIME, not " + type.label());
        }
        return Result.ok(Builtin.Signature.of(type == DataType.DATE && micros != 0 ? DataType.TIMESTAMP
                : type));
    }

    // ---- intervals: DATE_ADD, DATE_SUB, and + or - an INTERVAL literal

    /**
     * The shift by the call's interval, negated for {@code DATE_SUB}; a time of day wraps around midnight.
     */
    private static Builtin.Kernel shift(final boolean subtract) {
        return kernel(0, 1, call -> {
            final var interval = (Interval) ((PhysicalLiteralExpression) call.arguments().getLast()).value();
            // Negated as longs, which hold the negation of every field.
            final var sign = subtract ? -1L : 1L;
            return values -> switch (values.getFirst()) {
                case Duration at -> Result.ok(Calendar.wrap(at, sign * interval.micros()));
                case Instant at -> bounded(Calendar.shift(at, sign * interval.months(), sign * interval.days(),
                        sign * interval.micros()));
                default -> throw new IllegalStateException("DATE_ADD of " + values.getFirst());
            };
        });
    }

    private static Result<Builtin.Signature, ErrorDetails> arithmetic(final String name,
                                                                      final List<PhysicalExpression> arguments) {
        final var left = arguments.getFirst();
        final var right = arguments.getLast();
        final var lapsed = lapse(name, left, right);
        if (lapsed != null) {
            return lapsed;
        }
        final var x = left.type();
        final var y = right.type();
        if (nothing(left) || nothing(right)) {
            return Result.ok(Builtin.Signature.of(dated(x) || x == DataType.TIME ? x : y));
        }
        final var add = name.equals("add");
        final var subtract = name.equals("subtract");
        final DataType type;
        if (x == DataType.DATE && y.integer() && (add || subtract) || y == DataType.DATE && x.integer() && add) {
            type = DataType.DATE;
        } else if (x == DataType.DATE && y == DataType.DATE && subtract) {
            type = DataType.INT64;
        } else if ((x == DataType.DATE && y == DataType.TIME || x == DataType.TIME && y == DataType.DATE) && add) {
            type = DataType.TIMESTAMP;
        } else if (x == DataType.TIME && y == DataType.TIME && subtract) {
            return invalid("Cannot subtract one " + x.label() + " from another: use DATE_DIFF(part, start, end)");
        } else {
            return invalid("Cannot apply " + name + " to " + x.label() + " and " + y.label());
        }
        return Result.ok(Builtin.Signature.of(type));
    }

    // ---- date arithmetic

    /**
     * Arithmetic giving or taking an interval, as DuckDB has it, or null when neither operand is one and it is no
     * {@code timestamp - timestamp}. Intervals add and subtract, an interval is multiplied by a
     * number and divided by one, a date, timestamp or time is shifted by one (a date becoming a timestamp), and one
     * timestamp less another is the interval between. {@code 0 - interval} is how a unary minus arrives.
     */
    private static Result<Builtin.Signature, ErrorDetails> lapse(final String name, final PhysicalExpression left,
                                                                 final PhysicalExpression right) {
        final var x = left.type();
        final var y = right.type();
        final var span = DataType.INTERVAL;
        final var add = name.equals("add");
        final var subtract = name.equals("subtract");
        final var scaling = name.equals("multiply") || name.equals("divide");
        final var between = subtract && x == DataType.TIMESTAMP && y == DataType.TIMESTAMP;
        if (x != span && y != span && !between) {
            return null;
        }
        if (nothing(left) || nothing(right)) {
            return Result.ok(Builtin.Signature.of(span));
        }
        final DataType type;
        if (between || x == span && y == span && (add || subtract) || x == span && y.numeric() && scaling
                || y == span && x.numeric() && name.equals("multiply") || y == span && subtract && zero(left)) {
            type = span;
        } else if (dated(x) && y == span && (add || subtract) || x == span && dated(y) && add) {
            type = DataType.TIMESTAMP;
        } else if (x == DataType.TIME && y == span && (add || subtract) || x == span && y == DataType.TIME && add) {
            type = DataType.TIME;
        } else {
            return invalid("Cannot apply " + SYMBOLS.get(name) + " to " + x.label() + " and " + y.label());
        }
        return Result.ok(Builtin.Signature.of(type));
    }

    // The literal 0, the left side of a unary minus; 0.0 equals it too.
    private static boolean zero(final PhysicalExpression expression) {
        return expression instanceof PhysicalLiteralExpression(var value, var _, var _, var _)
                && (value instanceof Long whole && whole == 0 || value instanceof Double real && real == 0);
    }

    /**
     * Date arithmetic: the call's name is the operator's name. A decimal factor of an interval is its unscaled value
     * over its operand's power of ten, both as doubles.
     */
    private static Step arithmetic(final PhysicalFunctionExpression call) {
        final var name = call.name();
        final var subtract = name.equals("subtract");
        final var divide = name.equals("divide");
        final var spans = call.type() == DataType.INTERVAL;
        final var left = call.arguments().getFirst();
        final var right = call.arguments().getLast();
        return values -> switch (values.getFirst()) {
            case Interval a when values.getLast() instanceof Interval b -> (subtract ? a.minus(b) : a.plus(b))
                    .map(Object.class::cast);
            case Interval span when values.getLast() instanceof Instant at -> shift(at, span, 1);
            // A time of day shifts by the micros alone, as in DuckDB.
            case Interval span when values.getLast() instanceof Duration at ->
                    Result.ok(Calendar.wrap(at, span.micros()));
            case Interval span -> scaled(span, values.getLast(), right, divide);
            case Instant at when values.getLast() instanceof Interval span -> shift(at, span, subtract ? -1 : 1);
            case Duration at when values.getLast() instanceof Interval span ->
                    Result.ok(Calendar.wrap(at, (subtract ? -1 : 1) * span.micros()));
            // `0 - span` is a unary minus.
            case Object factor when values.getLast() instanceof Interval span -> subtract
                    ? span.negate().map(Object.class::cast) : scaled(span, factor, left, false);
            case Instant at when spans && values.getLast() instanceof Instant from -> Calendar.between(at, from)
                    .map(Object.class::cast);
            // Negating -2^63 leaves it, which the calendar refuses.
            case Instant at when values.getLast() instanceof Long count ->
                    bounded(Calendar.shift(at, 0, subtract ? -count : count, 0));
            case Long count when values.getLast() instanceof Instant at -> bounded(Calendar.shift(at, 0, count, 0));
            // Whole days, toward zero.
            case Instant at when values.getLast() instanceof Instant from -> Result.ok(Duration.between(from, at)
                    .toDays());
            case Instant at when values.getLast() instanceof Duration time ->
                    bounded(Calendar.shift(at, 0, 0, Conversions.micros(time)));
            case Duration time when values.getLast() instanceof Instant at ->
                    bounded(Calendar.shift(at, 0, 0, Conversions.micros(time)));
            default -> throw new IllegalStateException(name + " of " + values);
        };
    }

    /**
     * {@code at} shifted by {@code span} times {@code sign}, as overflow is reported past the calendar's range.
     */
    private static Result<Object, ErrorDetails> shift(final Instant at, final Interval span, final int sign) {
        return bounded(Calendar.shift(at, (long) sign * span.months(), (long) sign * span.days(),
                sign * span.micros()));
    }

    /**
     * {@code span} times or divided by {@code factor}, a value of {@code side}: each field times a whole number, else
     * the fraction carried down ({@link Interval#times(double)}).
     */
    private static Result<Object, ErrorDetails> scaled(final Interval span, final Object factor,
                                                       final PhysicalExpression side, final boolean divide) {
        final var real = switch (factor) {
            case BigInteger unscaled -> unscaled.doubleValue()
                    / BigInteger.TEN.pow(side.scale() == null ? 0 : side.scale()).doubleValue();
            case Number number -> number.doubleValue();
            default -> throw new IllegalStateException("An interval scaled by " + factor);
        };
        if (divide) {
            return span.divide(real).map(Object.class::cast);
        }
        return factor instanceof Long whole ? span.times(whole).map(Object.class::cast)
                : span.times(real).map(Object.class::cast);
    }

    /**
     * {@code AGE(to, from)}: the interval between two dates or timestamps.
     */
    private static Result<Builtin.Signature, ErrorDetails> aging(final String name,
                                                                 final List<PhysicalExpression> arguments) {
        for (final var argument : arguments) {
            if (!nothing(argument) && !dated(argument.type())) {
                return invalid(name + " takes a DATE or TIMESTAMP, not " + argument.type().label());
            }
        }
        return Result.ok(Builtin.Signature.of(DataType.INTERVAL));
    }

    // ---- AGE

    /**
     * A function of one date or timestamp, giving {@code type}.
     */
    private static Result<Builtin.Signature, ErrorDetails> dated(final String name,
                                                                 final List<PhysicalExpression> arguments, final DataType type) {
        final var argument = arguments.getFirst();
        if (!nothing(argument) && !dated(argument.type())) {
            return invalid(name + " takes a DATE or TIMESTAMP, not " + argument.type().label());
        }
        return Result.ok(Builtin.Signature.of(type));
    }

    // ---- LAST_DAY, EPOCH and EPOCH_MS

    /**
     * A construction from {@code count} numbers. A component out of range is an Err for the rows that hold it.
     */
    private static Builtin constructor(final String name, final int count, final DataType type) {
        return new Builtin(name, List.of(), count, count, (written, arguments) -> {
            for (final var argument : arguments) {
                final var given = argument.type();
                if (!given.numeric() && given != DataType.NULL) {
                    return invalid(written + " takes numbers, not " + given.label());
                }
            }
            return Result.ok(Builtin.Signature.of(type));
        }, kernel(0, call -> values -> {
            final var numbers = new ArrayList<Number>(values.size());
            for (var i = 0; i < values.size(); i++) {
                final var scale = call.arguments().get(i).scale();
                numbers.add(values.get(i) instanceof BigInteger unscaled
                        ? Kernels.toDouble(unscaled, scale == null ? 0 : scale) : (Number) values.get(i));
            }
            return new Maker(call.function().name(), numbers).make();
        }));
    }

    // ---- MAKE_DATE, MAKE_TIMESTAMP, MAKE_TIME and TO_TIMESTAMP

    /**
     * A format or a parse by {@link Calendar#format} and {@link Calendar#parse}. An unknown code in a literal format
     * is refused when planned; in a format from a column it is an Err for the rows that hold it. Text
     * {@code STRPTIME} cannot read is an Err, which {@code TRY_STRPTIME} gives as NULL.
     */
    private static Builtin format(final String name) {
        final var formatting = name.equals("STRFTIME");
        final var type = formatting ? DataType.STRING : DataType.TIMESTAMP;
        return new Builtin(name, List.of(), 2, 2, (written, arguments) -> {
            final var value = arguments.getFirst();
            final var pattern = arguments.getLast();
            if (nothing(value) || nothing(pattern)) {
                return Result.ok(Builtin.Signature.of(type));
            }
            final var given = value.type();
            if (formatting ? !dated(given) : given != DataType.STRING) {
                return invalid(written + " takes " + (formatting ? "a DATE or TIMESTAMP" : "a string") + " first, not "
                        + given.label());
            }
            if (pattern.type() != DataType.STRING) {
                return invalid("The format of " + written + " must be a string");
            }
            if (pattern instanceof PhysicalLiteralExpression(var literal, var _, var _, var _)
                    && literal instanceof String text) {
                final var code = Calendar.unknown(text);
                if (code.isPresent()) {
                    return invalid("Unknown format code " + code.get() + " in '" + text + "'");
                }
            }
            return Result.ok(Builtin.Signature.of(type));
        }, kernel(0, call -> values -> {
            final var pattern = (String) values.getLast();
            if (values.getFirst() instanceof Instant at) {
                return Calendar.format(at, pattern).map(Object.class::cast);
            }
            final var text = (String) values.getFirst();
            final var parsed = Calendar.parse(text, pattern);
            if (!(parsed instanceof Ok<Optional<Instant>, ErrorDetails>(var at))) {
                return parsed.cast();
            }
            if (at.isEmpty() && !name.equals("TRY_STRPTIME")) {
                return invalid("STRPTIME: '" + text + "' does not match '" + pattern + "'");
            }
            return Result.ok(at.orElse(null));
        }));
    }

    /**
     * A current-time function: the statement's start ({@link Started}), to the microsecond, or the moment it is read
     * outside a statement.
     */
    private static Builtin current(final String name, final DataType type) {
        return new Builtin(name, List.of(), 0, 0, (written, arguments) -> Result.ok(Builtin.Signature.of(type)),
                (call, batch) -> {
                    final var at = Started.current().orElseGet(Instant::now).truncatedTo(ChronoUnit.MICROS);
                    final Object value = switch (type) {
                        case DATE -> Conversions.day(at);
                        case TIME -> Duration.between(Conversions.day(at), at);
                        default -> at;
                    };
                    return Result.ok(Kernels.constant(value, type, "expr", batch.rows()));
                });
    }

    // ---- STRFTIME, STRPTIME and TRY_STRPTIME

    /**
     * One row of a function over its argument values, none of them null.
     */
    @FunctionalInterface
    private interface Step {
        Result<Object, ErrorDetails> apply(List<Object> values);
    }

    // ---- CURRENT_DATE, CURRENT_TIME, CURRENT_TIMESTAMP and NOW

    /**
     * One construction.
     *
     * @param name   the function
     * @param values its arguments, as numbers
     */
    private record Maker(String name, List<Number> values) {

        private static final double MICROS = 1_000_000.0;

        // The call as a message writes it.
        private String call() {
            final var texts = new ArrayList<String>(values.size());
            for (final var value : values) {
                texts.add(Kernels.text(value));
            }
            return name + "(" + String.join(", ", texts) + ")";
        }

        private Result<Object, ErrorDetails> make() {
            return switch (name) {
                case "MAKE_DATE" -> date().map(Object.class::cast);
                case "MAKE_TIME" -> clock(0).map(Object.class::cast);
                case "MAKE_TIMESTAMP" -> date().then(day -> clock(3)
                        .then(time -> bounded(Calendar.shift(day, 0, 0, Conversions.micros(time)))));
                default -> stamp();
            };
        }

        /**
         * {@code value} as a whole number, or an Err.
         */
        private Result<Long, ErrorDetails> whole(final Number value) {
            if (value instanceof Long whole) {
                return Result.ok(whole);
            }
            final var number = value.doubleValue();
            if (Double.isFinite(number) && Math.abs(number) < 0x1p63 && number == (double) (long) number) {
                return Result.ok((long) number);
            }
            return invalid(call() + ": " + Kernels.text(value) + " is not a whole number");
        }

        /**
         * The time of day of the three values from {@code from}.
         */
        private Result<Duration, ErrorDetails> clock(final int from) {
            final var hour = whole(values.get(from));
            if (!(hour instanceof Ok<Long, ErrorDetails>(var h))) {
                return hour.cast();
            }
            final var minute = whole(values.get(from + 1));
            if (!(minute instanceof Ok<Long, ErrorDetails>(var m))) {
                return minute.cast();
            }
            final var second = values.get(from + 2).doubleValue();
            if (h < 0 || h > 23 || m < 0 || m > 59 || second < 0 || second >= 60) {
                return invalid(call() + " is not a time of day");
            }
            final var micros = values.get(from + 2) instanceof Long whole ? whole * 1_000_000L
                    : (long) Kernels.round(second * MICROS);
            return Result.ok(Duration.ofHours(h).plusMinutes(m).plus(micros, ChronoUnit.MICROS));
        }

        /**
         * The date of the first three values.
         */
        private Result<Instant, ErrorDetails> date() {
            final var parts = new long[3];
            for (var i = 0; i < 3; i++) {
                final var part = whole(values.get(i));
                if (!(part instanceof Ok<Long, ErrorDetails>(var value))) {
                    return part.cast();
                }
                parts[i] = value;
            }
            final var year = parts[0];
            final var month = parts[1];
            final var day = parts[2];
            // A year past the calendar's range.
            if (year > 275_759 || year < -271_820) {
                return invalid("date overflow: " + call() + " is outside the range of a DATE");
            }
            if (month < 1 || month > 12 || day < 1) {
                return invalid(call() + " is not a date");
            }
            if (day > Calendar.length((int) year, (int) month)) {
                return invalid(call() + " is not a date");
            }
            final var at = LocalDate.of((int) year, (int) month, (int) day).atStartOfDay().toInstant(ZoneOffset.UTC);
            return Calendar.ranged(at) ? Result.ok(at) : invalid(OVERFLOW);
        }

        /**
         * {@code TO_TIMESTAMP}: seconds since 1970.
         */
        private Result<Object, ErrorDetails> stamp() {
            final var value = values.getFirst();
            final long micros;
            if (value instanceof Long seconds) {
                // A product past 64 bits is an overflow, never a wrapped date in range.
                if (Math.abs(seconds) > Long.MAX_VALUE / 1_000_000L) {
                    return invalid(OVERFLOW);
                }
                micros = seconds * 1_000_000L;
            } else {
                final var scaled = value.doubleValue() * MICROS;
                // A finite value rounds to the nearest int64, which the range then rejects; an infinity cannot.
                if (!Double.isFinite(scaled)) {
                    return invalid(OVERFLOW);
                }
                micros = (long) Kernels.round(scaled);
            }
            final var at = Conversions.timestamp(micros);
            return Calendar.ranged(at) ? Result.ok(at) : invalid(OVERFLOW);
        }
    }
}
