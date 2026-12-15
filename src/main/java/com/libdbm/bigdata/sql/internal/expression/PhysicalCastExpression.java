package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Calendar;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Kernels;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * {@code CAST(expression AS type)}, as standard SQL, PostgreSQL and DuckDB have it:
 *
 * <ul>
 *   <li>text that is not in the strict form of the target type is an error ({@code Could not convert 'abc' to int32:
 *       CAST takes only text in the strict form of the type});</li>
 *   <li>a value out of the target's range is an error ({@code CAST value 1e+300 is out of range for int64}): a
 *       double past int64, NaN or an infinity to an integer or a decimal, and a decimal past its precision;</li>
 *   <li>a boolean casts to a number as 1 or 0;</li>
 *   <li>a pair of types with no conversion (TIME to DATE, say) is refused when the query is planned, by
 *       {@link #of}.</li>
 * </ul>
 *
 * <p>An integer out of a narrow type's range is an error. A cast to {@code DECIMAL(p,s)} rounds extra
 * fraction digits half away from zero, as DuckDB and PostgreSQL do, and a value then needing more than
 * {@code p} digits is an error.
 *
 * <p>A decimal value is unscaled, so a cast from a decimal reads its scale from {@code expression}. A decimal
 * target always has its precision and scale: the planner reads a bare {@code DECIMAL} as {@code DECIMAL(18,3)}, as
 * DuckDB does.
 *
 * <p>A cast to {@code TIMESTAMP(p)} rounds to {@code p} fractional-seconds digits, half away from zero as DuckDB
 * and PostgreSQL do; the result carries no precision. A cast of a timestamp to text writes its shortest form, as
 * every text path does and as DuckDB and PostgreSQL write it.
 *
 * <p>Text casts to {@code BINARY} as its UTF-8 bytes, as in DuckDB; any other value is an error. A
 * TRY_CAST ({@code lenient}) gives NULL for a value that does not convert, and {@link #of} a NULL of the type for a
 * pair of types with no conversion, as DuckDB has it.
 *
 * @param expression the value cast
 * @param type       the target type
 * @param digits     the decimal precision or the digits a {@code TIMESTAMP(p)} rounds to, or null for another target
 *                   or a bare {@code TIMESTAMP}
 * @param places     the decimal scale, or null for another target
 * @param lenient    whether it is a TRY_CAST, whose value that does not convert is NULL instead of an error
 * @param children   the list element, struct members or map entry of a nested target; empty otherwise
 */
public record PhysicalCastExpression(PhysicalExpression expression, DataType type, Integer digits, Integer places,
        boolean lenient, List<Field> children) implements PhysicalExpression {

    /**
     * The strict temporal text: the date, an optional time, and the zone as group 1.
     */
    private static final Pattern ISO = Pattern.compile("[+-]?[0-9]{4,6}-[0-9]{2}-[0-9]{2}"
            + "(?:[ T][0-9]{2}:[0-9]{2}(?::[0-9]{2}(?:\\.[0-9]+)?)?)?(Z|[+-][0-9]{2}(?::?[0-9]{2})?)?");

    /**
     * Checks the components.
     *
     * @param expression the value cast
     * @param type       the target type
     * @param digits     the explicit precision, or null
     * @param places     the explicit scale, or null
     * @param lenient    whether it is a TRY_CAST
     * @param children   the nested target's shape, empty for none
     */
    public PhysicalCastExpression {
        Objects.requireNonNull(expression, "expression");
        Objects.requireNonNull(type, "type");
        children = List.copyOf(children);
    }

    /**
     * A cast to a type that is not nested.
     *
     * @param expression the value cast
     * @param type       the target type
     * @param digits     the explicit precision, or null
     * @param places     the explicit scale, or null
     * @param lenient    whether it is a TRY_CAST
     */
    public PhysicalCastExpression(final PhysicalExpression expression, final DataType type, final Integer digits,
            final Integer places, final boolean lenient) {
        this(expression, type, digits, places, lenient, List.of());
    }

    /**
     * {@code CAST(expression AS type)}, or an Err of kind INVALID ({@code Cannot CAST time to date}) when the types
     * have no conversion. Every type casts to itself and NULL to any type; numbers, booleans and text to a number or
     * a boolean; any type to text; dates, timestamps and text to a date or a timestamp; and
     * timestamps and text to a time; any type that is neither nested nor an interval to a binary value (a UUID its 16
     * bytes); text and 16-byte binary values to a UUID; and text to an interval, which converts to and from text
     * alone, as in DuckDB. A TRY_CAST of a pair with no
     * conversion is a NULL of the type.
     *
     * @param expression the value cast
     * @param type       the target type
     * @param digits     the explicit precision, or null
     * @param places     the explicit scale, or null
     * @param lenient    whether it is a TRY_CAST
     * @return the cast, or an Err of kind INVALID
     */
    public static Result<PhysicalExpression, ErrorDetails> of(final PhysicalExpression expression,
            final DataType type, final Integer digits, final Integer places, final boolean lenient) {
        return of(expression, type, digits, places, lenient, List.of());
    }

    /**
     * {@code CAST(expression AS type)} to a type of the nested shape {@code children}, as {@link #of(
     * PhysicalExpression, DataType, Integer, Integer, boolean)} casts to a type that is not nested. A nested value
     * casts to a nested type of its own shape, and NULL to any.
     *
     * @param expression the value cast
     * @param type       the target type
     * @param digits     the explicit precision, or null
     * @param places     the explicit scale, or null
     * @param lenient    whether it is a TRY_CAST
     * @param children   the nested target's shape, empty for none
     * @return the cast, or an Err of kind INVALID
     */
    public static Result<PhysicalExpression, ErrorDetails> of(final PhysicalExpression expression,
            final DataType type, final Integer digits, final Integer places, final boolean lenient,
            final List<Field> children) {
        final var from = expression.type();
        if (type.nested() && from != DataType.NULL) {
            final var check = castable(Shapes.field("expr", expression), Field.of("expr", type, true).withChildren(
                    children), lenient);
            if (!check.ok()) {
                return check.cast();
            }
            // Under TRY_CAST, another shape is a NULL of the target type, its children kept.
            return Result.ok(new PhysicalCastExpression(from == type || from == DataType.STRING ? expression
                    : new PhysicalLiteralExpression(null, DataType.NULL), type, digits, places, lenient, children));
        }
        final var defined = from == type || from == DataType.NULL || switch (type) {
            case INT8, INT16, INT32, INT64, FLOAT32, FLOAT64, DECIMAL,
                    BOOLEAN -> from.numeric() || from == DataType.BOOLEAN || from == DataType.STRING;
            case STRING -> true;
            case BINARY -> !from.nested() && from != DataType.INTERVAL;
            case INTERVAL -> from == DataType.STRING;
            case UUID -> from == DataType.STRING || from == DataType.BINARY;
            case DATE,
                    TIMESTAMP -> from == DataType.DATE || from == DataType.TIMESTAMP || from == DataType.STRING;
            case TIME -> from == DataType.TIMESTAMP || from == DataType.STRING;
            default -> false;
        };
        if (!defined) {
            return lenient ? Result.ok(new PhysicalLiteralExpression(null, type))
                    : Result.fail(Kind.INVALID, refusal(from, type));
        }
        return Result.ok(new PhysicalCastExpression(expression, type, digits, places, lenient, children));
    }

    /**
     * Ok when a value of the shape {@code from} casts to the nested shape {@code to}, as DuckDB casts one: a list's
     * elements, a map's keys and values, and a struct's members by name regardless of case (a member {@code from}
     * lacks is NULL, one {@code to} lacks is dropped, and one at least must match), each scalar as CAST casts it, and
     * text, which is read as its value ({@link Reader}). Under TRY_CAST ({@code lenient}) a part with no conversion is NULL, so only the struct members must match.
     */
    private static Result<Void, ErrorDetails> castable(final Field from, final Field to, final boolean lenient) {
        if (from.type() == DataType.NULL || lenient && (!to.type().nested() || from.type() != to.type())) {
            return Result.ok(null);
        }
        if (!to.type().nested()) {
            return of(new PhysicalLiteralExpression(null, from.type(), from.precision(), from.scale()), to.type(),
                    to.precision(), to.scale(), false, to.children()).map(value -> null);
        }
        // Text is read as a list, struct or map, as in DuckDB.
        if (from.type() == DataType.STRING) {
            return Result.ok(null);
        }
        if (from.type() != to.type()) {
            return Result.fail(Kind.INVALID, "Cannot CAST a " + Shapes.label(from) + " to " + Shapes.label(to)
                    + ": there is no conversion");
        }
        if (to.type() == DataType.STRUCT) {
            var matched = false;
            for (final var member : to.children()) {
                for (final var source : from.children()) {
                    if (source.name().equalsIgnoreCase(member.name())) {
                        final var check = castable(source, member, lenient);
                        if (!check.ok()) {
                            return check;
                        }
                        matched = true;
                    }
                }
            }
            return matched ? Result.ok(null) : Result.fail(Kind.INVALID,
                    "STRUCT to STRUCT cast must have at least one matching member");
        }
        // A list's element, or a map's entry of its key and value; an empty list's element has no type.
        if (from.children().isEmpty()) {
            return Result.ok(null);
        }
        final var sources = to.type() == DataType.MAP ? from.children().getFirst().children() : from.children();
        final var targets = to.type() == DataType.MAP ? to.children().getFirst().children() : to.children();
        for (var i = 0; i < targets.size(); i++) {
            final var check = castable(sources.get(i), targets.get(i), lenient);
            if (!check.ok()) {
                return check;
            }
        }
        return Result.ok(null);
    }

    /**
     * Why {@code from} has no conversion to {@code type}: a date or time is no number or truth value, a time of day has
     * no date, and a number or boolean has no date or time.
     */
    private static String refusal(final DataType from, final DataType type) {
        final var temporal = type == DataType.DATE || type == DataType.TIMESTAMP;
        final var dated = from == DataType.DATE || from == DataType.TIMESTAMP;
        final var pair = "Cannot CAST a " + from.label() + " to " + type.label() + ": there is no conversion";
        // The article follows the name: an interval converts to and from text alone.
        if (from == DataType.INTERVAL || type == DataType.INTERVAL) {
            return "Cannot CAST " + ("aeiou".indexOf(from.label().charAt(0)) >= 0 ? "an " : "a ") + from.label()
                    + " to " + type.label() + ": there is no conversion";
        }
        if ((dated || from == DataType.TIME) && (type.numeric() || type == DataType.BOOLEAN)
                || from == DataType.TIME && temporal) {
            return pair;
        }
        if ((temporal || type == DataType.TIME) && (from.numeric() || from == DataType.BOOLEAN)) {
            return pair + "; a date or time is made from text or by MAKE_DATE, MAKE_TIMESTAMP and TO_TIMESTAMP";
        }
        return "Cannot CAST " + from.label() + " to " + type.label();
    }

    /**
     * {@code text} read as a boolean, as DuckDB reads it: one of true/t/yes/y/1 or false/f/no/n/0, in any case.
     *
     * @param text the text
     * @return the boolean, or empty for any other text
     */
    public static Optional<Boolean> flag(final String text) {
        return Optional.ofNullable(switch (text.toLowerCase(Locale.ROOT)) {
            case "true", "t", "yes", "y", "1" -> true;
            case "false", "f", "no", "n", "0" -> false;
            default -> null;
        });
    }

    /**
     * {@code text} in the strict ISO form (an optionally signed 4 to 6 digit year, {@code YYYY-MM-DD}, then optionally
     * a space or {@code T} and {@code HH:MM[:SS[.f]]}, then {@code Z} or an offset within 18 hours, surrounding spaces
     * ignored) as an instant. Anything else, a compact {@code 20240102} included, is empty.
     * CSV cells, partition values and a string compared with a date keep {@link Conversions#parse}'s lenient forms.
     */
    private static Optional<Instant> instant(final String text) {
        final var match = ISO.matcher(text.strip());
        if (!match.matches()) {
            return Optional.empty();
        }
        final var offset = match.group(1);
        if (offset != null && !offset.equals("Z") && Integer.parseInt(offset.substring(1, 3)) > 18) {
            return Optional.empty();
        }
        return Conversions.parse(text.strip());
    }

    @Override
    public Integer precision() {
        if (type != DataType.DECIMAL) {
            return null;
        }
        return digits;
    }

    @Override
    public Integer scale() {
        if (type != DataType.DECIMAL) {
            return null;
        }
        return places;
    }

    @Override
    public List<Field> children() {
        return children;
    }

    @Override
    public Optional<Set<PhysicalColumnExpression>> references() {
        return expression.references();
    }

    @Override
    public Result<Column, ErrorDetails> column(final Batch batch) {
        final var values = Malformed.unwrap(expression.column(batch));
        final var out = new ArrayList<Object>(batch.rows());
        for (var i = 0; i < batch.rows(); i++) {
            final var cast = cast(values.value(i));
            if (cast instanceof Ok<Object, ErrorDetails>(var value)) {
                out.add(value);
            } else if (lenient && !type.nested() && cast instanceof Err<Object, ErrorDetails>(var error)
                    && error.kind() == Kind.INVALID) {
                // A value that does not convert is NULL; a nested value gives NULL part by part, so its error is
                // one that is no conversion (a repeated map key).
                out.add(null);
            } else {
                return cast.cast();
            }
        }
        return Kernels.values("expr", type, out);
    }

    private int source() {
        return expression.scale() == null ? 0 : expression.scale();
    }

    /**
     * {@code value}, a value of {@code expression}, cast to {@link #type}; {@link #of} admitted the types.
     */
    private Result<Object, ErrorDetails> cast(final Object value) {
        if (value == null) {
            return Result.ok(null);
        }
        // A decimal is unscaled: 1.5 at scale 1 arrives as 15, so its real value is resolved first.
        if (value instanceof BigInteger unscaled && expression.type() == DataType.DECIMAL
                && type != DataType.DECIMAL) {
            return decimal(unscaled, source());
        }
        // A boolean is a number for a numeric target: true is 1, false 0.
        final var number = value instanceof Boolean flag && type.numeric() ? (Object) (flag ? 1L : 0L) : value;
        return switch (type) {
            case INT8, INT16, INT32, INT64 -> integer(number);
            case FLOAT32, FLOAT64 -> number instanceof Number real ? Result.ok(real.doubleValue())
                    : parsed(number, Conversions.floating(Kernels.text(number)));
            case DECIMAL -> exact(number);
            // DuckDB's rules: a number is true when nonzero, and text one of true/t/yes/y/1 or false/f/no/n/0 in any
            // case. Other text is an error, as in DuckDB.
            case BOOLEAN -> switch (value) {
                case Boolean flag -> Result.ok(flag);
                case Number real -> Result.ok(real.doubleValue() != 0);
                default -> parsed(value, flag(Kernels.text(value).strip()));
            };
            case STRING -> Result.ok(Functions.text(value, expression));
            // Text is its UTF-8 bytes, as in DuckDB; a UUID its 16 bytes.
            case BINARY -> switch (value) {
                case byte[] bytes -> Result.ok(bytes);
                case String text -> Result.ok(text.getBytes(StandardCharsets.UTF_8));
                case UUID uuid -> Result.ok(Conversions.bytes(uuid));
                default -> unconverted(value);
            };
            case DATE -> value instanceof Instant at ? Result.ok(Conversions.day(at))
                    : parsed(value, instant(Kernels.text(value)).map(Conversions::day));
            case TIMESTAMP -> value instanceof Instant ? Result.ok(rounded(value))
                    : parsed(value, instant(Kernels.text(value)).map(this::rounded));
            // A timestamp's time of day, or text in H:MM[:SS[.f]].
            case TIME -> switch (value) {
                case Duration at -> Result.ok(at);
                case Instant at -> Result.ok(Duration.between(Conversions.day(at), at));
                default -> parsed(value, Calendar.clock(Kernels.text(value)));
            };
            case INTERVAL -> value instanceof Interval ? Result.ok(value)
                    : parsed(value, Calendar.interval(Kernels.text(value)));
            // Text in the canonical form, any case, or 16 bytes.
            case UUID -> switch (value) {
                case UUID uuid -> Result.ok(uuid);
                case byte[] bytes when bytes.length == 16 -> Result.ok(Conversions.uuid(bytes));
                case String text -> parsed(value, Conversions.uuid(text));
                default -> unconverted(value);
            };
            case LIST, MAP, STRUCT -> nested(value, Shapes.field("expr", expression), target(), lenient);
            default -> Result.ok(value);
        };
    }

    /**
     * The target as a field: its type, decimal precision and scale, and nested shape.
     */
    private Field target() {
        return Field.of("expr", type, true).withDecimal(digits, places).withChildren(children);
    }

    /**
     * {@code value}, a nested value of the shape {@code from}, as a value of the shape {@code to}, which it converts
     * to, as a CAST converts it.
     *
     * @param value the value, or null
     * @param from  its shape
     * @param to    the shape it becomes
     * @return the value, or INVALID for a part that does not convert
     */
    public static Result<Object, ErrorDetails> convert(final Object value, final Field from, final Field to) {
        return nested(value, from, to, false);
    }

    /**
     * {@code value}, of the shape {@code from}, as a value of the shape {@code to}: a list's elements, a map's keys and
     * values, and a struct's members by name regardless of case (a member the value lacks is NULL, one the target
     * lacks is dropped), each part cast as a CAST casts it. Under TRY_CAST ({@code lenient}) a part that does not
     * convert is NULL, and a map with such a key is NULL; keys that convert to one are INVALID, whatever the cast.
     */
    static Result<Object, ErrorDetails> nested(final Object value, final Field from, final Field to,
            final boolean lenient) {
        if (value == null) {
            return Result.ok(null);
        }
        if (value instanceof String text && to.type().nested()) {
            return Reader.read(text, to, lenient);
        }
        // Under TRY_CAST a part of another kind has no conversion, so it is NULL.
        if (from.type() != to.type() && to.type().nested()) {
            return lenient ? Result.ok(null) : Result.fail(Kind.INVALID, "Cannot CAST a " + Shapes.label(from)
                    + " to " + Shapes.label(to) + ": there is no conversion");
        }
        if (!to.type().nested()) {
            final var part = new PhysicalCastExpression(new PhysicalLiteralExpression(null, from.type(),
                    from.precision(), from.scale()), to.type(), to.precision(), to.scale(), lenient).cast(value);
            return lenient && part instanceof Err<Object, ErrorDetails>(var error) && error.kind() == Kind.INVALID
                    ? Result.ok(null) : part;
        }
        switch (to.type()) {
            case LIST -> {
                final var out = new ArrayList<Object>();
                for (final var element : (List<?>) value) {
                    final var cast = nested(element, from.children().getFirst(), to.children().getFirst(), lenient);
                    if (!cast.ok()) {
                        return cast;
                    }
                    out.add(cast.value());
                }
                return Result.ok(Collections.unmodifiableList(out));
            }
            case MAP -> {
                final var out = new LinkedHashMap<Object, Object>();
                final var entry = from.children().getFirst();
                final var target = to.children().getFirst();
                for (final var pair : ((Map<?, ?>) value).entrySet()) {
                    final var key = nested(pair.getKey(), entry.children().getFirst(), target.children().getFirst(),
                            lenient);
                    if (!key.ok()) {
                        return key;
                    }
                    // A key that does not convert under TRY_CAST makes the map NULL, as in DuckDB.
                    if (key.value() == null) {
                        return Result.ok(null);
                    }
                    final var item = nested(pair.getValue(), entry.children().get(1), target.children().get(1),
                            lenient);
                    if (!item.ok()) {
                        return item;
                    }
                    if (out.containsKey(key.value())) {
                        return Result.fail(Kind.INVALID, "Map keys must be unique");
                    }
                    out.put(key.value(), item.value());
                }
                return Result.ok(Collections.unmodifiableMap(out));
            }
            default -> {
                final var members = (Map<?, ?>) value;
                final var out = new LinkedHashMap<String, Object>();
                for (final var member : to.children()) {
                    final var source = from.children().stream().filter(child -> child.name().equalsIgnoreCase(
                            member.name())).findFirst();
                    if (source.isEmpty()) {
                        out.put(member.name(), null);
                        continue;
                    }
                    final var cast = nested(members.get(source.get().name()), source.get(), member, lenient);
                    if (!cast.ok()) {
                        return cast;
                    }
                    out.put(member.name(), cast.value());
                }
                return Result.ok(Collections.unmodifiableMap(out));
            }
        }
    }

    /**
     * {@code value}, a timestamp, at the {@link #digits} a {@code TIMESTAMP(p)} target names, rounded half away from
     * zero as DuckDB and PostgreSQL round (the standard leaves rounding or truncation to the implementation); a bare
     * TIMESTAMP keeps every digit.
     */
    private Object rounded(final Object value) {
        if (digits == null) {
            return value;
        }
        final var step = (long) Math.pow(10, Times.UNIT - digits);
        if (step == 1) {
            return value;
        }
        final var micros = Conversions.micros((Instant) value);
        final var whole = (Math.abs(micros) + step / 2) / step * step;
        return Conversions.timestamp(micros < 0 ? -whole : whole);
    }

    private Result<Object, ErrorDetails> integer(final Object value) {
        if (value instanceof Double number) {
            // A non-finite or out-of-int64-range value cannot be an integer.
            if (!Double.isFinite(number) || number < -9223372036854775808.0 || number >= 9223372036854775808.0) {
                return range(Kernels.text(number));
            }
            // A double rounds half to even, as DuckDB does (2.5e0 is 2); a decimal half away from zero.
            return fits((long) Math.rint(number));
        }
        if (value instanceof Number number) {
            return fits(number.longValue());
        }
        final var parsed = Conversions.integral(Kernels.text(value));
        return parsed.isEmpty() ? parsed(value, Optional.empty()) : fits(parsed.get());
    }

    /**
     * The value {@code read} from the text {@code value}, or INVALID naming the value and the type.
     */
    private Result<Object, ErrorDetails> parsed(final Object value, final Optional<?> read) {
        return read.isPresent() ? Result.ok(read.get()) : unconverted(value);
    }

    /**
     * The error for text {@code value} that does not convert to {@link #type}.
     */
    private Result<Object, ErrorDetails> unconverted(final Object value) {
        return Result.fail(Kind.INVALID, "Could not convert '" + value + "' to " + type.label()
                + ": CAST takes only text in the strict form of the type");
    }

    /**
     * An error for {@code value}, written as text, out of the target's range.
     */
    private Result<Object, ErrorDetails> range(final String value) {
        final var target = type == DataType.DECIMAL ? "decimal(" + precision() + "," + scale() + ")" : type.label();
        return Result.fail(Kind.INVALID, "CAST value " + value + " is out of range for " + target);
    }

    /**
     * {@code value} cast to {@code DECIMAL(p,s)}: its exact value, by {@link #rounded}.
     */
    private Result<Object, ErrorDetails> exact(final Object value) {
        if (value instanceof BigInteger unscaled && expression.type() == DataType.DECIMAL) {
            return rounded(unscaled, source());
        }
        if (value instanceof Long whole) {
            return rounded(BigInteger.valueOf(whole), 0);
        }
        if (value instanceof Double number) {
            // The message names no precision.
            if (!Double.isFinite(number)) {
                return Result.fail(Kind.INVALID, "CAST value " + Kernels.text(number) + " is out of range for decimal");
            }
            final var parts = Conversions.parts(number);
            return rounded(parts.unscaled(), parts.scale());
        }
        final var text = Kernels.text(value).trim();
        final var dot = text.indexOf('.');
        final var digits = dot < 0 ? 0 : text.length() - dot - 1;
        final var parsed = Conversions.unscaled(text, digits);
        // The engine's caller wrote the value, so a malformed one is INVALID rather than a corrupt file.
        if (!(parsed instanceof Ok<BigInteger, ErrorDetails>(var unscaled))) {
            return unconverted(value);
        }
        return rounded(unscaled, digits);
    }

    /**
     * {@code unscaled} at scale {@code from}, rounded half away from zero to {@link #places} and checked against
     * {@link #precision}: a value needing more digits than {@code DECIMAL(p,s)} holds is out of range.
     */
    private Result<Object, ErrorDetails> rounded(final BigInteger unscaled, final int from) {
        final var value = new BigDecimal(unscaled, from).setScale(places, RoundingMode.HALF_UP).unscaledValue();
        if (value.abs().compareTo(BigInteger.TEN.pow(precision())) >= 0) {
            return Result.fail(Kind.INVALID, "CAST value " + Conversions.format(unscaled, from)
                    + " is out of range for DECIMAL(" + precision() + "," + places + ")");
        }
        return Result.ok(value);
    }

    /**
     * {@code value} when it fits the integer {@link #type}, else an error naming the type, as in DuckDB.
     */
    private Result<Object, ErrorDetails> fits(final long value) {
        final var bits = switch (type) {
            case INT8 -> 8;
            case INT16 -> 16;
            case INT32 -> 32;
            default -> 64;
        };
        if (bits < 64 && (value << (64 - bits)) >> (64 - bits) != value) {
            return range(Long.toString(value));
        }
        return Result.ok(value);
    }

    /**
     * {@code unscaled / 10^scale} cast to {@link #type}. Formatting once and parsing the text keeps the written value
     * exact rather than dividing two doubles.
     */
    private Result<Object, ErrorDetails> decimal(final BigInteger unscaled, final int scale) {
        return switch (type) {
            case INT8, INT16, INT32, INT64 -> {
                // Round half away from zero; a result past int64 is out of range.
                final var unit = BigInteger.TEN.pow(scale);
                final var half = unit.shiftRight(1);
                final var whole = unscaled.signum() < 0 ? unscaled.negate().add(half).divide(unit).negate()
                        : unscaled.add(half).divide(unit);
                yield whole.bitLength() < 64 ? fits(whole.longValue()) : range(Conversions.format(unscaled, scale));
            }
            case BOOLEAN -> Result.ok(unscaled.signum() != 0);
            case FLOAT32, FLOAT64 -> Result.ok(Conversions.floating(Conversions.format(unscaled, scale)).orElse(null));
            case STRING -> Result.ok(Conversions.format(unscaled, scale));
            default -> Result.ok(unscaled);
        };
    }
}
