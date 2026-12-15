package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Doubles;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Text;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.BinaryOperator;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.sql.internal.Kernels;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The registry of SQL functions: one table that the physical builder checks a call against and that execution
 * evaluates it by.
 *
 * <p>Names are matched regardless of case. A call with the wrong number of arguments is an Err of kind INVALID
 * ({@code SUBSTR takes 2 to 3 arguments, not 1}), and an unknown name is INVALID {@code Unknown function: FOO}. An
 * argument read as text is in the form {@code CAST(... AS VARCHAR)} gives it: a decimal at its scale
 * ({@code 1.50}), a date {@code 2024-01-15}. A non-numeric argument to a numeric function is refused when the call
 * is planned.
 */
public final class Functions {

    /**
     * The internal aggregate of a group's only value, a second row INVALID: a correlated scalar subquery's, grouped by
     * its correlation key.
     */
    public static final String SINGLE = LogicalPlan.MARK + "SINGLE";

    /**
     * The internal aggregate of a row's grouping set: its number among the sets under grouping sets, which the
     * aggregate gives, and 0 for the one set of a plain GROUP BY.
     */
    public static final String GROUPING_SET = LogicalPlan.MARK + "GROUPING_SET";

    /**
     * The integer types, which ARRAY_LENGTH takes as a dimension.
     */
    private static final Set<DataType> INTEGERS = Set.of(DataType.INT8, DataType.INT16, DataType.INT32,
            DataType.INT64);

    private static final List<Builtin> SCALARS = List.of(
            // LENGTH, UPPER, LOWER and || over string columns run on their bytes (Texts).
            // Of a LIST, the count of its elements, as DuckDB 1.5.5 counts them.
            new Builtin("LENGTH", List.of("CHAR_LENGTH", "LEN"), 1, 1, Functions::length,
                    (call, batch) -> call.arguments().getFirst().type() == DataType.LIST ? counted(call, batch)
                            : Texts.vector(Texts::lengths, rows((row, values) -> values.getFirst() == null ? null
                                    : text(row, values, 0).codePoints().count())).evaluate(call, batch)),
            new Builtin("ARRAY_LENGTH", List.of(), 1, 2, Functions::dimensioned, Functions::counted),
            new Builtin("UPPER", List.of(), 1, 1, fixed(DataType.STRING),
                    Texts.vector((columns, rows) -> Texts.cased(columns, rows, true), rows(
                            (call, values) -> values.getFirst() == null ? null : cased(text(call, values, 0), true)))),
            new Builtin("LOWER", List.of(), 1, 1, fixed(DataType.STRING),
                    Texts.vector((columns, rows) -> Texts.cased(columns, rows, false), rows(
                            (call, values) -> values.getFirst() == null ? null : cased(text(call, values, 0), false)))),
            new Builtin("TRIM", List.of(), 1, 2, fixed(DataType.STRING),
                    rows((call, values) -> Strings.strip(call, values, true, true))),
            new Builtin("LTRIM", List.of(), 1, 2, fixed(DataType.STRING),
                    rows((call, values) -> Strings.strip(call, values, true, false))),
            new Builtin("RTRIM", List.of(), 1, 2, fixed(DataType.STRING),
                    rows((call, values) -> Strings.strip(call, values, false, true))),
            new Builtin("CONCAT", List.of(), 1, Builtin.MANY, fixed(DataType.STRING),
                    rows(Functions::concat)),
            // `a || b`, which the parser reads as this call: NULL when either side is, unlike CONCAT.
            new Builtin("||", List.of(), 2, 2, fixed(DataType.STRING),
                    Texts.vector(Texts::joins, rows((call, values) -> values.getFirst() == null
                            || values.get(1) == null ? null : text(call, values, 0) + text(call, values, 1)))),
            new Builtin("SUBSTR", List.of("SUBSTRING"), 2, 3, Functions::positions, checked(Functions::substr)),
            new Builtin("LEFT", List.of(), 2, 2, Functions::positions,
                    checked((call, values) -> side(call, values, true))),
            new Builtin("RIGHT", List.of(), 2, 2, Functions::positions,
                    checked((call, values) -> side(call, values, false))),
            new Builtin("ROUND", List.of(), 1, 2, Functions::rounding, checked(Functions::round)),
            new Builtin("FLOOR", List.of(), 1, 1, Functions::whole,
                    rows((call, values) -> bound(call, values, RoundingMode.FLOOR))),
            new Builtin("CEIL", List.of("CEILING"), 1, 1, Functions::whole,
                    rows((call, values) -> bound(call, values, RoundingMode.CEILING))),
            new Builtin("SQRT", List.of(), 1, 1, fixed(DataType.FLOAT64, 0), checked(Functions::root)),
            new Builtin("POWER", List.of("POW"), 2, 2, fixed(DataType.FLOAT64, 0, 1), checked(Functions::power)),
            new Builtin("ABS", List.of(), 1, 1, Functions::abs, checked(Functions::abs)),
            // Two arguments are lowered to `%` before planning (Converter); only a wrong count reaches this entry.
            new Builtin("MOD", List.of(), 2, 2, Functions::mod, checked(Functions::mod)),
            new Builtin("COALESCE", List.of(), 1, Builtin.MANY, Functions::coalesce, Functions::coalesce),
            // The numeric functions; NULLIF, IFNULL, IF and IIF are lowered by the Converter.
            new Builtin("GREATEST", List.of(), 1, Builtin.MANY, Functions::coalesce, Numbers::extreme),
            new Builtin("LEAST", List.of(), 1, Builtin.MANY, Functions::coalesce, Numbers::extreme),
            new Builtin("SIGN", List.of(), 1, 1, numbers(DataType.INT8), rows(Numbers::sign)),
            new Builtin("EXP", List.of(), 1, 1, numbers(DataType.FLOAT64), checked(Numbers::unary)),
            new Builtin("LN", List.of(), 1, 1, numbers(DataType.FLOAT64), checked(Numbers::unary)),
            new Builtin("LOG10", List.of(), 1, 1, numbers(DataType.FLOAT64), checked(Numbers::unary)),
            new Builtin("LOG2", List.of(), 1, 1, numbers(DataType.FLOAT64), checked(Numbers::unary)),
            new Builtin("SIN", List.of(), 1, 1, numbers(DataType.FLOAT64), checked(Numbers::unary)),
            new Builtin("COS", List.of(), 1, 1, numbers(DataType.FLOAT64), checked(Numbers::unary)),
            new Builtin("TAN", List.of(), 1, 1, numbers(DataType.FLOAT64), checked(Numbers::unary)),
            new Builtin("ASIN", List.of(), 1, 1, numbers(DataType.FLOAT64), checked(Numbers::unary)),
            new Builtin("ACOS", List.of(), 1, 1, numbers(DataType.FLOAT64), checked(Numbers::unary)),
            new Builtin("ATAN", List.of(), 1, 1, numbers(DataType.FLOAT64), checked(Numbers::unary)),
            new Builtin("CBRT", List.of(), 1, 1, numbers(DataType.FLOAT64), checked(Numbers::unary)),
            new Builtin("LOG", List.of(), 1, 2, numbers(DataType.FLOAT64), checked(Numbers::logarithm)),
            new Builtin("ATAN2", List.of(), 2, 2, numbers(DataType.FLOAT64), rows(Numbers::arctangent)),
            new Builtin("PI", List.of(), 0, 0, numbers(DataType.FLOAT64), rows((call, values) -> Math.PI)),
            new Builtin("TRUNC", List.of(), 1, 2, Functions::truncation, checked(Numbers::truncated)),
            new Builtin("GCD", List.of(), 2, 2, Functions::divisors, checked(Numbers::divisor)),
            new Builtin("LCM", List.of(), 2, 2, Functions::divisors, checked(Numbers::divisor)),
            // The bitwise operators, which the parser reads as these calls, XOR, and `//`.
            new Builtin("&", List.of(), 2, 2, Functions::integers, checked(Functions::bits)),
            new Builtin("|", List.of(), 2, 2, Functions::integers, checked(Functions::bits)),
            new Builtin("XOR", List.of(), 2, 2, Functions::integers, checked(Functions::bits)),
            new Builtin("<<", List.of(), 2, 2, Functions::integers, checked(Functions::bits)),
            new Builtin(">>", List.of(), 2, 2, Functions::integers, checked(Functions::bits)),
            new Builtin("~", List.of(), 1, 1, Functions::integers, checked(Functions::bits)),
            new Builtin("//", List.of(), 2, 2, Functions::quotient, checked(Functions::divide)),
            // The string functions; the parser reads POSITION(x IN s) as STRPOS(s, x).
            new Builtin("REPLACE", List.of(), 3, 3, fixed(DataType.STRING), rows(Strings::replace)),
            new Builtin("STRPOS", List.of("INSTR", "POSITION"), 2, 2, texts(DataType.INT64),
                    rows(Strings::position)),
            new Builtin("LPAD", List.of(), 3, 3, texts(DataType.STRING, 1),
                    checked((call, values) -> Strings.pad(call, values, true))),
            new Builtin("RPAD", List.of(), 3, 3, texts(DataType.STRING, 1),
                    checked((call, values) -> Strings.pad(call, values, false))),
            new Builtin("SPLIT_PART", List.of(), 3, 3, texts(DataType.STRING, 2), rows(Strings::field)),
            new Builtin("STARTS_WITH", List.of(), 2, 2, texts(DataType.BOOLEAN), rows(Strings::test)),
            new Builtin("CONTAINS", List.of(), 2, 2, texts(DataType.BOOLEAN), rows(Strings::test)),
            new Builtin("ENDS_WITH", List.of(), 2, 2, texts(DataType.BOOLEAN), rows(Strings::test)),
            new Builtin("REVERSE", List.of(), 1, 1, fixed(DataType.STRING), rows(Strings::reverse)),
            new Builtin("REPEAT", List.of(), 2, 2, texts(DataType.STRING, 1), checked(Strings::repeat)),
            new Builtin("CONCAT_WS", List.of(), 2, Builtin.MANY, fixed(DataType.STRING), rows(Strings::joined)),
            new Builtin("ASCII", List.of(), 1, 1, texts(DataType.INT32), rows(Strings::ascii)),
            new Builtin("CHR", List.of(), 1, 1, texts(DataType.STRING, 0), checked(Strings::character)),
            new Builtin("MD5", List.of(), 1, 1, fixed(DataType.STRING), rows(Strings::digest)),
            new Builtin("FORMAT", List.of(), 1, Builtin.MANY, fixed(DataType.STRING), checked(Formats::format)),
            new Builtin("PRINTF", List.of(), 1, Builtin.MANY, fixed(DataType.STRING), checked(Formats::printf)),
            new Builtin("STRING_SPLIT", List.of(), 2, 2, texts(DataType.LIST), rows(Strings::parts)),
            // The pattern functions, over the regular-expression engine and wildcards; the parser reads SIMILAR TO
            // as REGEXP_FULL_MATCH, LIKE ... ESCAPE as LIKE_ESCAPE, ILIKE ... ESCAPE as ILIKE_ESCAPE and GLOB as GLOB.
            new Builtin("REGEXP_MATCHES", List.of(), 2, 3, texts(DataType.BOOLEAN), checked(Patterns::matches)),
            new Builtin("REGEXP_FULL_MATCH", List.of(), 2, 3, texts(DataType.BOOLEAN), checked(Patterns::matches)),
            new Builtin("REGEXP_REPLACE", List.of(), 3, 4, texts(DataType.STRING), checked(Patterns::substitute)),
            new Builtin("REGEXP_EXTRACT", List.of(), 2, 4, texts(DataType.STRING, 2), checked(Patterns::captured)),
            new Builtin("LIKE_ESCAPE", List.of(), 3, 3, texts(DataType.BOOLEAN), checked(Patterns::escaped)),
            new Builtin("ILIKE_ESCAPE", List.of(), 3, 3, texts(DataType.BOOLEAN), checked(Patterns::escaped)),
            new Builtin("GLOB", List.of(), 2, 2, texts(DataType.BOOLEAN), rows(Patterns::globbed)),
            new Builtin("TYPEOF", List.of(), 1, 1, (name, arguments) -> Result.ok(Builtin.Signature.of(
                    DataType.STRING)), Functions::typeof),
            // The aggregates: the registry checks their arguments and gives their result types, and the hash
            // aggregate accumulates them, so they have no kernel over a batch. COUNT() reads as COUNT(*).
            new Builtin("COUNT", List.of(), 0, 1, (name, arguments) -> Result.ok(Builtin.Signature.of(DataType.INT64)),
                    Functions::grouped),
            new Builtin("SUM", List.of(), 1, 1, Functions::sum, Functions::grouped),
            new Builtin("AVG", List.of(), 1, 1, (name, arguments) -> numeric(name, arguments)
                    .map(valid -> Builtin.Signature.of(DataType.FLOAT64)), Functions::grouped),
            new Builtin("MIN", List.of(), 1, 1, Functions::extreme, Functions::grouped),
            new Builtin("MAX", List.of(), 1, 1, Functions::extreme, Functions::grouped),
            // The statistical aggregates: STDDEV and VARIANCE, sample and population, are doubles of a number;
            // MEDIAN, the quantiles and MODE hold their values.
            new Builtin("STDDEV", List.of(), 1, 1, Functions::spread, Functions::grouped),
            new Builtin("STDDEV_SAMP", List.of(), 1, 1, Functions::spread, Functions::grouped),
            new Builtin("STDDEV_POP", List.of(), 1, 1, Functions::spread, Functions::grouped),
            new Builtin("VARIANCE", List.of(), 1, 1, Functions::spread, Functions::grouped),
            new Builtin("VAR_SAMP", List.of(), 1, 1, Functions::spread, Functions::grouped),
            new Builtin("VAR_POP", List.of(), 1, 1, Functions::spread, Functions::grouped),
            new Builtin("MEDIAN", List.of(), 1, 1, (name, arguments) -> Result.ok(quantiled(arguments.getFirst(),
                    true)), Functions::grouped),
            new Builtin("QUANTILE_CONT", List.of(), 2, 2, Functions::quantile, Functions::grouped),
            new Builtin("QUANTILE_DISC", List.of(), 2, 2, Functions::quantile, Functions::grouped),
            new Builtin("QUANTILE", List.of(), 2, 2, Functions::quantile, Functions::grouped),
            new Builtin("MODE", List.of(), 1, 1, Functions::extreme, Functions::grouped),
            // The other aggregates: the text of the values joined, the first, the value at the least
            // or greatest of a second argument, the truth of booleans, a count of TRUEs, a product and an exact count
            // of the distinct values.
            new Builtin("STRING_AGG", List.of(), 1, 2, fixed(DataType.STRING), Functions::grouped),
            new Builtin("GROUP_CONCAT", List.of(), 1, 2, fixed(DataType.STRING), Functions::grouped),
            new Builtin("LISTAGG", List.of(), 1, 2, fixed(DataType.STRING), Functions::grouped),
            // A LIST of the values, NULLs kept.
            new Builtin("LIST", List.of(), 1, 1, Functions::listed, Functions::grouped),
            new Builtin("ARRAY_AGG", List.of(), 1, 1, Functions::listed, Functions::grouped),
            new Builtin("FIRST", List.of(), 1, 1, Functions::extreme, Functions::grouped),
            new Builtin("ANY_VALUE", List.of(), 1, 1, Functions::extreme, Functions::grouped),
            new Builtin("ARG_MIN", List.of(), 2, 2, Functions::extreme, Functions::grouped),
            new Builtin("ARG_MAX", List.of(), 2, 2, Functions::extreme, Functions::grouped),
            new Builtin("BOOL_AND", List.of(), 1, 1, Functions::truth, Functions::grouped),
            new Builtin("BOOL_OR", List.of(), 1, 1, Functions::truth, Functions::grouped),
            new Builtin("COUNT_IF", List.of(), 1, 1, (name, arguments) -> Result.ok(Builtin.Signature.of(
                    DataType.INT64)), Functions::grouped),
            new Builtin("PRODUCT", List.of(), 1, 1, Functions::spread, Functions::grouped),
            new Builtin("APPROX_COUNT_DISTINCT", List.of(), 1, 1, (name, arguments) -> Result.ok(
                    Builtin.Signature.of(DataType.INT64)), Functions::grouped),
            // The internal aggregate of a group's only value: a correlated scalar subquery's, grouped by its
            // correlation key.
            new Builtin(SINGLE, List.of(), 1, 1, Functions::extreme, Functions::grouped),
            // The internal aggregate of a row's grouping set.
            new Builtin(GROUPING_SET, List.of(), 0, 0, (name, arguments) -> Result.ok(Builtin.Signature.of(
                    DataType.INT64)), Functions::grouped));

    /**
     * The scalar functions and aggregates, then the date and time functions of {@link Times}, then the nested literals
     * of {@link Composites}.
     */
    private static final List<Builtin> TABLE = Stream
            .of(SCALARS, Times.TABLE, Composites.TABLE, Indexes.TABLE, Maps.TABLE)
            .flatMap(List::stream)
            .toList();

    // The aggregates; any other name is a scalar function or unknown.
    private static final Set<String> AGGREGATES = Set.of("COUNT", "SUM", "AVG", "MIN", "MAX", "STDDEV",
            "STDDEV_SAMP", "STDDEV_POP", "VARIANCE", "VAR_SAMP", "VAR_POP", "MEDIAN", "QUANTILE_CONT", "QUANTILE_DISC",
            "QUANTILE", "MODE", "STRING_AGG", "GROUP_CONCAT", "LISTAGG", "LIST", "ARRAY_AGG", "FIRST", "ANY_VALUE",
            "ARG_MIN",
            "ARG_MAX", "BOOL_AND", "BOOL_OR", "COUNT_IF", "PRODUCT", "APPROX_COUNT_DISTINCT", Functions.SINGLE,
            Functions.GROUPING_SET);

    private static final Map<String, Builtin> NAMES = names();

    private Functions() {
    }

    private static Map<String, Builtin> names() {
        final var out = new HashMap<String, Builtin>();
        for (final var function : TABLE) {
            out.put(function.name(), function);
            for (final var alias : function.aliases()) {
                out.put(alias, function);
            }
        }
        return Map.copyOf(out);
    }

    /**
     * The function called {@code name}, by its name or an alias, regardless of case.
     *
     * @param name the name a call was written with
     * @return the function, or empty when none has the name
     */
    public static Optional<Builtin> find(final String name) {
        return Optional.ofNullable(NAMES.get(name.toUpperCase(Locale.ROOT)));
    }

    /**
     * Whether {@code name} is an aggregate function, regardless of case.
     *
     * @param name the name a call was written with
     * @return true for an aggregate
     */
    public static boolean aggregate(final String name) {
        return AGGREGATES.contains(name.toUpperCase(Locale.ROOT));
    }

    /**
     * The kernel of an aggregate, which the planner never calls.
     */
    private static Result<Column, ErrorDetails> grouped(final PhysicalFunctionExpression call, final Batch batch) {
        return Result.fail(Kind.UNSUPPORTED, "Cannot evaluate aggregate in row context");
    }

    /**
     * Ok when the argument of SUM or AVG is a number or NULL, refused when the call is planned.
     */
    private static Result<Void, ErrorDetails> numeric(final String name, final List<PhysicalExpression> arguments) {
        final var type = arguments.getFirst().type();
        if (type.numeric() || type == DataType.NULL) {
            return Result.ok(null);
        }
        return Result.fail(Kind.INVALID, name + " takes a number, not " + type.label());
    }

    /**
     * SUM is exact over integers and decimals: it accumulates their unscaled values without bound and is a
     * {@code decimal(38)} at the argument's scale. A boolean counts its TRUEs, a {@code decimal(38)} at scale 0, as in
     * DuckDB. Any other number sums to a float64.
     */
    private static Result<Builtin.Signature, ErrorDetails> sum(final String name,
            final List<PhysicalExpression> arguments) {
        if (arguments.getFirst().type() == DataType.BOOLEAN) {
            return Result.ok(new Builtin.Signature(DataType.DECIMAL, 38, 0));
        }
        return numeric(name, arguments).map(valid -> {
            final var argument = arguments.getFirst();
            if (argument.type().integer() || argument.type() == DataType.DECIMAL) {
                return new Builtin.Signature(DataType.DECIMAL, 38, scale(argument));
            }
            return Builtin.Signature.of(DataType.FLOAT64);
        });
    }

    /**
     * MIN and MAX return one of their argument's values, so they keep its type, precision and scale.
     */
    private static Result<Builtin.Signature, ErrorDetails> extreme(final String name,
            final List<PhysicalExpression> arguments) {
        return Result.ok(Builtin.Signature.of(arguments.getFirst()));
    }

    /**
     * BOOL_AND and BOOL_OR: a boolean of a boolean or NULL.
     */
    private static Result<Builtin.Signature, ErrorDetails> truth(final String name,
            final List<PhysicalExpression> arguments) {
        final var type = arguments.getFirst().type();
        if (type != DataType.BOOLEAN && type != DataType.NULL) {
            return Result.fail(Kind.INVALID, name + " takes a boolean, not " + type.label());
        }
        return Result.ok(Builtin.Signature.of(DataType.BOOLEAN));
    }

    /**
     * STDDEV, VARIANCE and PRODUCT: a double of a number.
     */
    private static Result<Builtin.Signature, ErrorDetails> spread(final String name,
            final List<PhysicalExpression> arguments) {
        return numeric(name, arguments).map(valid -> Builtin.Signature.of(DataType.FLOAT64));
    }

    /**
     * QUANTILE_CONT, QUANTILE_DISC and QUANTILE: the fraction, the second argument, must be a number between 0 and 1,
     * checked here when it is an integer or float literal and otherwise when read; the type is
     * {@link #quantiled}'s, continuous for QUANTILE_CONT.
     */
    private static Result<Builtin.Signature, ErrorDetails> quantile(final String name,
            final List<PhysicalExpression> arguments) {
        final var fraction = arguments.get(1);
        if (!fraction.type().numeric()) {
            return Result.fail(Kind.INVALID, name + " takes a fraction between 0 and 1 as its second argument, not "
                    + fraction.type().label());
        }
        // A literal integer or float, not a decimal, which is checked when read.
        if (fraction instanceof PhysicalLiteralExpression(var value, var type, var _, var _)
                && value instanceof Number number
                && (type.integer() || type.floating())) {
            Malformed.unwrap(fraction(name, number.doubleValue()));
        }
        final var continuous = name.equals("QUANTILE_CONT");
        final var argument = arguments.getFirst();
        if (continuous && !argument.type().numeric() && !argument.type().temporal()
                && argument.type() != DataType.TIME && argument.type() != DataType.NULL) {
            return Result.fail(Kind.INVALID, "QUANTILE_CONT takes a number, a date, a timestamp or a time, not "
                    + argument.type().label());
        }
        return Result.ok(quantiled(argument, continuous));
    }

    /**
     * A quantile's fraction when it is between 0 and 1, else INVALID.
     *
     * @param name     the aggregate's name
     * @param fraction the fraction
     * @return the fraction, or an INVALID Err
     */
    public static Result<Double, ErrorDetails> fraction(final String name, final double fraction) {
        if (fraction >= 0 && fraction <= 1) {
            return Result.ok(fraction);
        }
        return Result.fail(Kind.INVALID, name + " takes a fraction between 0 and 1, not " + Doubles.text(fraction));
    }

    /**
     * MEDIAN's and a quantile's type: a discrete one keeps the argument's type; a continuous one of a DATE is a
     * TIMESTAMP, of a TIMESTAMP or a TIME and of a decimal its own type, of any other number a double, and of anything
     * else (MEDIAN's discrete reading) its own type.
     */
    private static Builtin.Signature quantiled(final PhysicalExpression argument, final boolean continuous) {
        final var type = argument.type();
        final var kept = new Builtin.Signature(type, argument.precision(), argument.scale());
        if (!continuous) {
            return kept;
        }
        if (type == DataType.DATE) {
            return Builtin.Signature.of(DataType.TIMESTAMP);
        }
        if (type == DataType.TIMESTAMP || type == DataType.TIME || !type.numeric() || type == DataType.DECIMAL) {
            return kept;
        }
        return Builtin.Signature.of(DataType.FLOAT64);
    }

    /**
     * A rule giving {@code type}, refusing an argument at one of {@code numeric} that is not a number or NULL, and
     * a nested argument anywhere, which has no text (its decimal children would have no scale).
     */
    private static Builtin.Rule fixed(final DataType type, final int... numeric) {
        return (name, arguments) -> {
            for (final var argument : arguments) {
                if (argument.type().nested()) {
                    return Result.fail(Kind.INVALID, name + " cannot read a " + argument.type().label() + " as text");
                }
            }
            for (final var index : numeric) {
                if (index < arguments.size()) {
                    Malformed.unwrap(number(name, arguments, index));
                }
            }
            return Result.ok(Builtin.Signature.of(type));
        };
    }

    /**
     * LENGTH's type: BIGINT, of a LIST its elements' count; a STRUCT or a MAP is no argument
     * ({@code No function matches length(struct)}), as in DuckDB 1.5.5.
     */
    private static Result<Builtin.Signature, ErrorDetails> length(final String name,
            final List<PhysicalExpression> arguments) {
        final var type = arguments.getFirst().type();
        if (type == DataType.STRUCT || type == DataType.MAP) {
            return unmatched(name, arguments, false);
        }
        return type == DataType.LIST ? Result.ok(Builtin.Signature.of(DataType.INT64))
                : fixed(DataType.INT64).type(name, arguments);
    }

    /**
     * ARRAY_LENGTH's type: BIGINT of a LIST and, when given, an integer dimension; any other argument is no match.
     */
    private static Result<Builtin.Signature, ErrorDetails> dimensioned(final String name,
            final List<PhysicalExpression> arguments) {
        final var list = arguments.getFirst().type();
        final var dimension = arguments.size() < 2 ? DataType.NULL : arguments.get(1).type();
        if (list != DataType.LIST && list != DataType.NULL || !INTEGERS.contains(dimension)
                && dimension != DataType.NULL) {
            return unmatched(name, arguments, false);
        }
        return Result.ok(Builtin.Signature.of(DataType.INT64));
    }

    /**
     * The count of each row's LIST elements, NULL of a NULL list or dimension; a dimension other than 1 is
     * UNSUPPORTED, as DuckDB 1.5.5 has it.
     */
    private static Result<Column, ErrorDetails> counted(final PhysicalFunctionExpression call, final Batch batch) {
        return rows((row, values) -> {
            if (values.size() > 1 && values.get(1) != null && ((Number) values.get(1)).longValue() != 1) {
                throw Malformed.unsupported("array_length for lists with dimensions other than 1 not implemented");
            }
            return values.getFirst() == null || values.size() > 1 && values.get(1) == null ? null
                    : (long) ((List<?>) values.getFirst()).size();
        }).evaluate(call, batch);
    }

    /**
     * {@code No function matches name(types)}, INVALID, naming the arguments' types as Dart does: each type's label
     * ({@code struct}), or with a nested type's parts ({@code list(int32)}, {@code struct(k int32)}) when
     * {@code shaped}.
     *
     * @param name      the call's name
     * @param arguments its arguments
     * @param shaped    whether a nested type is written with its parts
     * @param <T>       the result's type
     * @return the Err
     */
    static <T> Result<T, ErrorDetails> unmatched(final String name, final List<PhysicalExpression> arguments,
            final boolean shaped) {
        return Result.fail(Kind.INVALID, "No function matches " + name.toLowerCase(Locale.ROOT) + "("
                + arguments.stream().map(argument -> shaped ? described(Field.of("", argument.type(), true)
                        .withChildren(argument.children())) : argument.type().label())
                        .collect(Collectors.joining(", "))
                + ")");
    }

    /**
     * {@code field}'s type as {@link #unmatched} writes it: its label, with a nested type's parts.
     */
    private static String described(final Field field) {
        return switch (field.type()) {
            case LIST -> field.children().isEmpty() ? "list" : "list(" + described(field.children().getFirst())
                    + ")";
            case STRUCT -> field.children().isEmpty() ? "struct" : "struct(" + field.children().stream()
                    .map(child -> child.name() + " " + described(child)).collect(Collectors.joining(", ")) + ")";
            case MAP -> field.children().isEmpty() || field.children().getFirst().children().size() < 2 ? "map"
                    : "map(" + described(field.children().getFirst().children().get(0)) + ", " + described(
                            field.children().getFirst().children().get(1)) + ")";
            default -> field.type().label();
        };
    }

    /**
     * LIST's and ARRAY_AGG's type: a LIST of the argument, {@code T[]}.
     */
    private static Result<Builtin.Signature, ErrorDetails> listed(final String name,
            final List<PhysicalExpression> arguments) {
        return Result.ok(new Builtin.Signature(DataType.LIST, null, null, List.of(Shapes.field("element", arguments
                .getFirst()).withNullable(true))));
    }

    /**
     * Ok when argument {@code index} is a number or NULL; otherwise an Err of kind INVALID.
     */
    private static Result<Void, ErrorDetails> number(final String name, final List<PhysicalExpression> arguments,
            final int index) {
        final var type = arguments.get(index).type();
        if (type.numeric() || type == DataType.NULL) {
            return Result.ok(null);
        }
        return Result.fail(Kind.INVALID, name + " takes a number for argument " + (index + 1) + ", not "
                + type.label());
    }

    /**
     * A rule giving {@code type} for a function of numbers, refusing an argument that is not a number or NULL
     * ({@code SIGN takes a number for argument 1, not string}).
     */
    private static Builtin.Rule numbers(final DataType type) {
        return (name, arguments) -> {
            for (var i = 0; i < arguments.size(); i++) {
                Malformed.unwrap(number(name, arguments, i));
            }
            return Result.ok(Builtin.Signature.of(type));
        };
    }

    /**
     * TRUNC: a decimal as ROUND gives it (d places for an integer literal d, none without d), an integer of its own
     * type, else a float64.
     */
    private static Result<Builtin.Signature, ErrorDetails> truncation(final String name,
            final List<PhysicalExpression> arguments) {
        final var first = arguments.getFirst();
        if (first.type() == DataType.DECIMAL) {
            return rounding(name, arguments);
        }
        return numbers(first.type().integer() ? first.type() : DataType.FLOAT64).type(name, arguments);
    }

    /**
     * GCD and LCM: an INT64 of integers, any other argument but NULL refused as {@link #integers} refuses it.
     */
    private static Result<Builtin.Signature, ErrorDetails> divisors(final String name,
            final List<PhysicalExpression> arguments) {
        return integers(name, arguments).map(valid -> Builtin.Signature.of(DataType.INT64));
    }

    /**
     * SUBSTR, LEFT and RIGHT: text, from a value and integer positions and counts. An argument after the first that
     * is not of an integer type or NULL (a decimal, a float, even an integral one, or text) is INVALID when planned,
     * as DuckDB refuses it.
     */
    private static Result<Builtin.Signature, ErrorDetails> positions(final String name,
            final List<PhysicalExpression> arguments) {
        for (var i = 1; i < arguments.size(); i++) {
            final var type = arguments.get(i).type();
            if (!type.integer() && type != DataType.NULL) {
                return Result.fail(Kind.INVALID, name + " takes an integer for argument " + (i + 1) + ", not "
                        + type.label());
            }
        }
        return fixed(DataType.STRING).type(name, arguments);
    }

    /**
     * A rule for a function of text giving {@code type}, whose arguments at {@code integers} must be of an integer
     * type or NULL (a count, a position or a group), INVALID when planned otherwise. A nested
     * argument is refused, as {@link #fixed} refuses it.
     */
    private static Builtin.Rule texts(final DataType type, final int... integers) {
        return (name, arguments) -> {
            for (final var index : integers) {
                if (index < arguments.size()) {
                    final var argument = arguments.get(index).type();
                    if (!argument.integer() && argument != DataType.NULL) {
                        return Result.fail(Kind.INVALID, name + " takes an integer for argument " + (index + 1)
                                + ", not " + argument.label());
                    }
                }
            }
            return fixed(type).type(name, arguments);
        };
    }

    /**
     * The signature of a result of {@code type} that may come from any of {@code arguments}: a decimal settles on
     * the widest argument scale, at precision 38.
     */
    private static Builtin.Signature widest(final DataType type, final List<PhysicalExpression> arguments) {
        if (type != DataType.DECIMAL) {
            return Builtin.Signature.of(type);
        }
        var widest = 0;
        for (final var argument : arguments) {
            widest = Math.max(widest, scale(argument));
        }
        return new Builtin.Signature(type, 38, widest);
    }

    private static int scale(final PhysicalExpression expression) {
        return expression.scale() == null ? 0 : expression.scale();
    }

    private static Builtin.Kernel rows(final Plain row) {
        return checked((call, values) -> Result.ok(row.apply(call, values)));
    }

    /**
     * A kernel that evaluates each argument once over the batch, then {@code row} over each row's values. A value
     * under a float type is stored as a double, so the column's values match its type. A row that checks the
     * deadline as it runs (a regular expression) ends the batch with TIMEOUT once past it.
     */
    private static Builtin.Kernel checked(final Row row) {
        return (call, batch) -> Deadline.bounded(() -> {
            final var columns = new ArrayList<Column>(call.arguments().size());
            for (final var argument : call.arguments()) {
                final var column = Malformed.unwrap(argument.column(batch));
                columns.add(column);
            }
            final var floating = call.type().floating();
            final var data = new ArrayList<Object>(batch.rows());
            for (var i = 0; i < batch.rows(); i++) {
                final var values = new ArrayList<Object>(columns.size());
                for (final var column : columns) {
                    values.add(column.value(i));
                }
                final var value = Malformed.unwrap(row.apply(call, values));
                data.add(floating && value != null ? ((Number) value).doubleValue() : value);
            }
            return Kernels.values("expr", call.type(), data);
        });
    }

    /**
     * Argument {@code index}'s value as a plain number: a decimal holds an unscaled integer, divided back down by
     * its scale.
     *
     * @param call   the call
     * @param values the row's argument values
     * @param index  the argument, whose value is not null
     * @return the number: a double of a decimal, the value itself otherwise
     */
    static Number number(final PhysicalFunctionExpression call, final List<Object> values, final int index) {
        final var value = values.get(index);
        if (value instanceof BigInteger unscaled) {
            return Kernels.toDouble(unscaled, scale(call.arguments().get(index)));
        }
        return (Number) value;
    }

    /**
     * Argument {@code index}'s value, not null, as text: the form a CAST to VARCHAR gives.
     */
    private static String text(final PhysicalFunctionExpression call, final List<Object> values, final int index) {
        return text(values.get(index), call.arguments().get(index));
    }

    /**
     * {@code value}, a value of {@code expression}, as text: the form a CAST to VARCHAR gives, shared by that
     * CAST and the string functions.
     *
     * @param value      the value, not null
     * @param expression the expression the value is of, for its type, decimal scale and children
     * @return the text
     */
    public static String text(final Object value, final PhysicalExpression expression) {
        return Text.of(value, Field.of("expr", expression.type()).withDecimal(expression.precision(),
                expression.scale()).withChildren(expression.children()));
    }

    /**
     * TYPEOF: the name DuckDB gives the argument's type, on every row, the argument not evaluated.
     */
    private static Result<Column, ErrorDetails> typeof(final PhysicalFunctionExpression call, final Batch batch) {
        final var argument = call.arguments().getFirst();
        final var name = sql(Field.of("expr", argument.type()).withDecimal(argument.precision(), argument.scale())
                .withChildren(argument.children()));
        return Kernels.values("expr", DataType.STRING, Collections.nCopies(batch.rows(), name));
    }

    /**
     * The SQL name of {@code field}'s type, as DuckDB writes it.
     *
     * @param field the field
     * @return the name, such as {@code INTEGER}, {@code DECIMAL(5,2)} or {@code VARCHAR[]}
     */
    public static String sql(final Field field) {
        return switch (field.type()) {
            case INT8 -> "TINYINT";
            case INT16 -> "SMALLINT";
            case INT32 -> "INTEGER";
            case INT64 -> "BIGINT";
            case FLOAT32 -> "FLOAT";
            case FLOAT64 -> "DOUBLE";
            case DECIMAL -> "DECIMAL(" + (field.precision() == null ? 38 : field.precision()) + ","
                    + (field.scale() == null ? 0 : field.scale()) + ")";
            case STRING -> "VARCHAR";
            case BINARY -> "BLOB";
            case NULL -> "\"NULL\"";
            case LIST -> field.children().isEmpty() ? "LIST" : sql(field.children().getFirst()) + "[]";
            case STRUCT -> field.children().isEmpty() ? "STRUCT" : field.children().stream().map(child -> (child
                    .name().matches("[A-Za-z_][A-Za-z0-9_]*") ? child.name()
                            : "\"" + child.name().replace("\"", "\"\"") + "\"")
                    + " " + sql(child))
                    .collect(Collectors.joining(", ", "STRUCT(", ")"));
            case MAP -> field.children().isEmpty() ? "MAP" : "MAP(" + sql(field.children().getFirst().children()
                    .getFirst()) + ", " + sql(field.children().getFirst().children().get(1)) + ")";
            default -> field.type().label().toUpperCase(Locale.ROOT);
        };
    }

    /**
     * CONCAT: the text of every argument that is not NULL, joined.
     */
    private static String concat(final PhysicalFunctionExpression call, final List<Object> values) {
        final var out = new StringBuilder();
        for (var i = 0; i < values.size(); i++) {
            if (values.get(i) != null) {
                out.append(text(call, values, i));
            }
        }
        return out.toString();
    }

    /**
     * LEFT ({@code left} true) or RIGHT: the first or last {@code n} characters, as DuckDB has them, a negative
     * {@code n} dropping {@code -n} characters from the other end; NULL when either argument is. Characters are code
     * points, as in SUBSTR.
     */
    private static Result<Object, ErrorDetails> side(final PhysicalFunctionExpression call,
            final List<Object> values, final boolean left) {
        if (values.stream().anyMatch(value -> value == null)) {
            return Result.ok(null);
        }
        final var points = text(call, values, 0).codePoints().toArray();
        return whole(call, values, 1).map(n -> {
            final var count = (int) (n >= 0 ? Math.min(n, points.length) : Math.max(0, points.length + n));
            return left ? new String(points, 0, count) : new String(points, points.length - count, count);
        });
    }

    /**
     * Argument {@code index}'s value where an integer is required (ROUND digits; SUBSTR positions and LEFT and RIGHT
     * counts, whose types {@link #positions} has checked). An integral decimal or float is that integer, so
     * {@code ROUND(1.25, 1.0)} is {@code 1.30}; any other is an Err of kind INVALID naming the value.
     *
     * @param call   the call
     * @param values the row's argument values
     * @param index  the argument, whose value is not null
     * @return the integer, or an INVALID Err for a value that is not integral
     */
    static Result<Long, ErrorDetails> whole(final PhysicalFunctionExpression call, final List<Object> values,
            final int index) {
        if (call.arguments().get(index).type().integer()) {
            return Result.ok(((Number) values.get(index)).longValue());
        }
        final var value = number(call, values, index).doubleValue();
        if (Double.isFinite(value) && value == Math.rint(value) && Math.abs(value) < 0x1p63) {
            return Result.ok((long) value);
        }
        return Result.fail(Kind.INVALID, call.name().toUpperCase(Locale.ROOT) + " needs an integer for argument "
                + (index + 1) + ", not " + Kernels.text(value));
    }

    /**
     * SUBSTR with Postgres's rules: any NULL argument gives NULL, positions are 1-based and may start before the
     * string (start 0 with length 2 covers positions 0 and 1, so yields one character), and a negative length is
     * an error. Positions count code points, so a surrogate pair is never split.
     */
    private static Result<Object, ErrorDetails> substr(final PhysicalFunctionExpression call,
            final List<Object> values) {
        if (values.stream().anyMatch(value -> value == null)) {
            return Result.ok(null);
        }
        final var points = text(call, values, 0).codePoints().toArray();
        final var start = Malformed.unwrap(whole(call, values, 1));
        final long end; // 1-based, exclusive
        if (values.size() > 2) {
            final var length = Malformed.unwrap(whole(call, values, 2));
            if (length < 0) {
                return Result.fail(Kind.INVALID, "SUBSTR length must not be negative: " + length);
            }
            // A sum past int64 wraps below the start: the end of the string, as PostgreSQL gives it.
            final var sum = start + length;
            end = sum < start ? points.length + 1L : sum;
        } else {
            end = points.length + 1L;
        }
        final var from = Math.clamp(start - 1, 0, points.length);
        final var to = Math.clamp(end - 1, from, points.length);
        return Result.ok(new String(points, from, to - from));
    }

    /**
     * ROUND of a decimal is an exact decimal at the argument's precision: at scale 0 with no digit count, at the digit
     * count when it is an integer literal (none below zero, none past the argument's scale), and at the argument's
     * scale otherwise. Any other number keeps its type, as {@link #kind} gives it.
     */
    private static Result<Builtin.Signature, ErrorDetails> rounding(final String name,
            final List<PhysicalExpression> arguments) {
        for (var i = 0; i < arguments.size(); i++) {
            Malformed.unwrap(number(name, arguments, i));
        }
        final var first = arguments.getFirst();
        if (first.type() != DataType.DECIMAL) {
            return Result.ok(Builtin.Signature.of(kind(first)));
        }
        if (arguments.size() < 2) {
            return Result.ok(kept(first, 0));
        }
        final var from = scale(first);
        if (arguments.get(1) instanceof PhysicalLiteralExpression(Number digits, DataType type, var _, var _)
                && type.integer()) {
            return Result.ok(kept(first, Math.clamp(digits.longValue(), 0, from)));
        }
        return Result.ok(kept(first, from));
    }

    /**
     * The type of ROUND or ABS of a number that is not a decimal: an integer's or a float32's own, a float64 of any
     * other, and a BIGINT of NULL, as DuckDB resolves such a call of NULL.
     */
    private static DataType kind(final PhysicalExpression argument) {
        final var type = argument.type();
        if (type == DataType.NULL) {
            return DataType.INT64;
        }
        return type.integer() || type == DataType.FLOAT32 ? type : DataType.FLOAT64;
    }

    /**
     * {@code value}, the integer result of {@code name} of {@code operand}, or INVALID when it is past the signed range
     * of {@code type}.
     */
    private static Result<Object, ErrorDetails> fits(final String name, final BigInteger value, final long operand,
            final DataType type) {
        final var bits = type.size() * 8;
        if (value.bitLength() >= bits) {
            return Result.fail(Kind.INVALID, "integer overflow in \"" + name + "\" of " + operand + ": the result "
                    + "exceeds the signed " + bits + "-bit range (cast the operand to a wider/decimal type)");
        }
        return Result.ok(value.longValue());
    }

    /**
     * A decimal at {@code scale} and the precision of the decimal {@code argument}, as DuckDB keeps it for ROUND,
     * FLOOR, CEIL, TRUNC and ABS, whose results never need more digits than their argument.
     */
    private static Builtin.Signature kept(final PhysicalExpression argument, final int scale) {
        return new Builtin.Signature(DataType.DECIMAL, argument.precision() == null ? 38 : argument.precision(),
                scale);
    }

    /**
     * ROUND to an integer, or to a number of fractional digits. A decimal rounds exactly, half away from zero, as
     * DuckDB and PostgreSQL do, to an unscaled value at the call's scale. An integer rounds so too, to tens or more
     * for a negative digit count, and a result past its type overflows. A float rounding to 15 or more digits gains
     * no float64 precision, so it returns the value, as it does when scaling overflows. A NULL argument gives NULL, as
     * in standard SQL.
     */
    private static Result<Object, ErrorDetails> round(final PhysicalFunctionExpression call,
            final List<Object> values) {
        if (values.stream().anyMatch(value -> value == null)) {
            return Result.ok(null);
        }
        final var digits = Malformed
                .unwrap(values.size() > 1 ? whole(call, values, 1) : Result.<Long, ErrorDetails>ok(null));
        if (values.getFirst() instanceof BigInteger unscaled) {
            final var exact = new BigDecimal(unscaled, scale(call.arguments().getFirst()));
            // Past the argument's scale rounding changes nothing, and past its digits it gives zero.
            final var places = digits == null ? 0 : (int) Math.clamp(digits, -exact.precision() - 1L, exact.scale());
            return Result.ok(exact.setScale(places, RoundingMode.HALF_UP)
                    .setScale(call.scale(), RoundingMode.UNNECESSARY).unscaledValue());
        }
        if (call.type().integer()) {
            final var whole = number(call, values, 0).longValue();
            return fits("ROUND", digits == null || digits >= 0 ? BigInteger.valueOf(whole)
                    : BigDecimal.valueOf(whole).setScale((int) Math.max(digits, -20), RoundingMode.HALF_UP)
                            .toBigInteger(),
                    whole, call.type());
        }
        final var value = number(call, values, 0).doubleValue();
        if (digits == null) {
            return Result.ok(Kernels.round(value));
        }
        if (digits >= 15 || !Double.isFinite(value)) {
            return Result.ok(value);
        }
        final var factor = Math.pow(10, Math.max(digits, -307));
        final var scaled = value * factor;
        if (!Double.isFinite(scaled)) {
            return Result.ok(value);
        }
        return Result.ok(Kernels.round(scaled) / factor);
    }

    /**
     * FLOOR, CEIL and CEILING: a decimal at scale 0 and the argument's precision of a decimal, else a float64.
     */
    private static Result<Builtin.Signature, ErrorDetails> whole(final String name,
            final List<PhysicalExpression> arguments) {
        return number(name, arguments, 0).map(valid -> arguments.getFirst().type() == DataType.DECIMAL
                ? kept(arguments.getFirst(), 0) : Builtin.Signature.of(DataType.FLOAT64));
    }

    /**
     * FLOOR ({@code mode} FLOOR) or CEIL: a decimal exactly, as an unscaled value at scale 0.
     */
    private static Object bound(final PhysicalFunctionExpression call, final List<Object> values,
            final RoundingMode mode) {
        final var value = values.getFirst();
        if (value == null) {
            return null;
        }
        if (value instanceof BigInteger unscaled) {
            return new BigDecimal(unscaled, scale(call.arguments().getFirst())).setScale(0, mode).unscaledValue();
        }
        final var number = number(call, values, 0).doubleValue();
        return mode == RoundingMode.FLOOR ? Math.floor(number) : Math.ceil(number);
    }

    /**
     * SQRT: a negative number is INVALID, as in DuckDB and PostgreSQL; -0.0 and NaN are their own roots.
     */
    private static Result<Object, ErrorDetails> root(final PhysicalFunctionExpression call,
            final List<Object> values) {
        if (values.getFirst() == null) {
            return Result.ok(null);
        }
        final var value = number(call, values, 0).doubleValue();
        if (value < 0) {
            return Result.fail(Kind.INVALID, "SQRT cannot take the square root of a negative number");
        }
        return Result.ok(Math.sqrt(value));
    }

    /**
     * POWER on doubles as C's {@code pow} computes it: 1 to any power, and -1 to an infinite power, is 1,
     * where Java's {@link Math#pow} gives NaN. A negative base to a finite fractional exponent is INVALID, as in
     * PostgreSQL (DuckDB gives NaN).
     */
    private static Result<Object, ErrorDetails> power(final PhysicalFunctionExpression call,
            final List<Object> values) {
        if (values.getFirst() == null || values.get(1) == null) {
            return Result.ok(null);
        }
        final var base = number(call, values, 0).doubleValue();
        final var exponent = number(call, values, 1).doubleValue();
        if (base < 0 && Double.isFinite(exponent) && exponent != Math.rint(exponent)) {
            return Result.fail(Kind.INVALID, "POWER of a negative number to a fractional exponent is not real");
        }
        if (base == 1 || base == -1 && Double.isInfinite(exponent)) {
            return Result.ok(1.0);
        }
        return Result.ok(Math.pow(base, exponent));
    }

    /**
     * ABS: an exact decimal of a decimal, at the argument's precision and scale, else the argument's type, as
     * {@link #kind} gives it.
     */
    private static Result<Builtin.Signature, ErrorDetails> abs(final String name,
            final List<PhysicalExpression> arguments) {
        final var first = arguments.getFirst();
        return number(name, arguments, 0).map(valid -> first.type() == DataType.DECIMAL
                ? kept(first, scale(first)) : Builtin.Signature.of(kind(first)));
    }

    private static Result<Object, ErrorDetails> abs(final PhysicalFunctionExpression call,
            final List<Object> values) {
        if (values.getFirst() == null) {
            return Result.ok(null);
        }
        if (values.getFirst() instanceof BigInteger unscaled) {
            return Result.ok(unscaled.abs());
        }
        final var value = number(call, values, 0);
        // An integer is read as a long whatever its boxed width (a list column of INT32 holds Integers).
        // An integer keeps its type, whose minimum has no absolute value.
        if (call.type().integer()) {
            final var whole = value.longValue();
            if (whole == Long.MIN_VALUE) {
                return Result.fail(Kind.INVALID, "integer overflow in \"ABS\": |" + whole + "| exceeds the signed "
                        + "64-bit range (cast the argument to a wider/decimal type)");
            }
            return fits("ABS", BigInteger.valueOf(Math.abs(whole)), whole, call.type());
        }
        return Result.ok(Math.abs(value.doubleValue()));
    }

    /**
     * MOD is typed as {@code a % b} is: an integer for two integers, a decimal for a decimal, else a double.
     */
    private static Result<Builtin.Signature, ErrorDetails> mod(final String name,
            final List<PhysicalExpression> arguments) {
        return number(name, arguments, 0).then(first -> number(name, arguments, 1))
                .map(valid -> widest(Kernels.type(arguments.getFirst().type(), arguments.get(1).type(),
                        BinaryOperator.MODULO), arguments));
    }

    /**
     * MOD through the arithmetic kernel's twin, so a decimal operand gives an unscaled value at the scale.
     */
    private static Result<Object, ErrorDetails> mod(final PhysicalFunctionExpression call,
            final List<Object> values) {
        if (values.getFirst() == null || values.get(1) == null) {
            return Result.ok(null);
        }
        final var first = call.arguments().getFirst();
        final var second = call.arguments().get(1);
        return Kernels.scalar(values.getFirst(), first.type(), scale(first), BinaryOperator.MODULO, values.get(1),
                second.type(), scale(second), call.scale(), "MOD");
    }

    /**
     * A function of integers: INVALID {@code & takes integers, not decimal} for any other argument but NULL, else the
     * arguments' common type, or the first argument's for a shift and {@code ~}.
     */
    private static Result<Builtin.Signature, ErrorDetails> integers(final String name,
            final List<PhysicalExpression> arguments) {
        for (final var argument : arguments) {
            final var type = argument.type();
            if (!type.integer() && type != DataType.NULL) {
                return Result.fail(Kind.INVALID, name + " takes integers, not " + type.label());
            }
        }
        if (name.equals("<<") || name.equals(">>") || name.equals("~")) {
            return Result.ok(Builtin.Signature.of(arguments.getFirst().type()));
        }
        return unified(name, arguments);
    }

    /**
     * {@code a // b}: integer division of integers, as their common type, and the float quotient of any other
     * numbers, as in DuckDB.
     */
    private static Result<Builtin.Signature, ErrorDetails> quotient(final String name,
            final List<PhysicalExpression> arguments) {
        return number(name, arguments, 0).then(first -> number(name, arguments, 1)).then(valid -> arguments.stream()
                .allMatch(argument -> argument.type().integer() || argument.type() == DataType.NULL)
                        ? unified(name, arguments) : Result.ok(Builtin.Signature.of(DataType.FLOAT64)));
    }

    /**
     * The common type of integer {@code arguments}, INVALID when there is none.
     */
    private static Result<Builtin.Signature, ErrorDetails> unified(final String name,
            final List<PhysicalExpression> arguments) {
        var type = arguments.getFirst().type();
        for (final var argument : arguments.subList(1, arguments.size())) {
            final var common = DataType.common(type, argument.type());
            if (common.isEmpty()) {
                return Result.fail(Kind.INVALID, name + " has no common type for " + type.label() + " and "
                        + argument.type().label() + " branches; CAST one to the other's type");
            }
            type = common.get();
        }
        return Result.ok(Builtin.Signature.of(type));
    }

    /**
     * The bits of an integer type.
     */
    private static int width(final DataType type) {
        return switch (type) {
            case INT8 -> 8;
            case INT16 -> 16;
            case INT32 -> 32;
            default -> 64;
        };
    }

    /**
     * {@code &}, {@code |}, XOR, {@code <<}, {@code >>} and {@code ~} of integers; a shift by a negative count, by
     * the type's width or more, or out of the type's range is INVALID, as in DuckDB.
     */
    private static Result<Object, ErrorDetails> bits(final PhysicalFunctionExpression call,
            final List<Object> values) {
        if (values.contains(null)) {
            return Result.ok(null);
        }
        final var x = ((Number) values.getFirst()).longValue();
        final var name = call.name().toUpperCase(Locale.ROOT);
        if (name.equals("~")) {
            return Result.ok(~x);
        }
        final var y = ((Number) values.get(1)).longValue();
        switch (name) {
            case "&" -> {
                return Result.ok(x & y);
            }
            case "|" -> {
                return Result.ok(x | y);
            }
            case "XOR" -> {
                return Result.ok(x ^ y);
            }
            default -> {
            }
        }
        final var left = name.equals("<<");
        final var width = width(call.type());
        if (y < 0) {
            return Result.fail(Kind.INVALID, "Cannot " + (left ? "left" : "right") + "-shift by negative number " + y);
        }
        if (y >= width) {
            return Result.fail(Kind.INVALID, (left ? "Left" : "Right") + "-shift value " + y + " is out of range");
        }
        if (!left) {
            return Result.ok(x >> y);
        }
        final var shifted = x << y;
        final var most = width == 64 ? null : (Long) ((1L << (width - 1)) - 1);
        if ((shifted >> y) != x || most != null && (Math.abs(shifted) > most + 1 || shifted > most)) {
            return Result.fail(Kind.INVALID, "Overflow in left shift (" + x + " << " + y + ")");
        }
        return Result.ok(shifted);
    }

    /**
     * {@code a // b}: the integer quotient toward zero of integers, else the float quotient; by zero INVALID, as
     * {@code /} is.
     */
    private static Result<Object, ErrorDetails> divide(final PhysicalFunctionExpression call,
            final List<Object> values) {
        if (values.contains(null)) {
            return Result.ok(null);
        }
        if (call.type().integer()) {
            final var x = ((Number) values.getFirst()).longValue();
            final var y = ((Number) values.get(1)).longValue();
            if (y == 0) {
                return Result.fail(Kind.INVALID, "division by zero");
            }
            final var width = width(call.type());
            if (x == Long.MIN_VALUE && y == -1 || width < 64 && x / y > (1L << (width - 1)) - 1) {
                return Result.fail(Kind.INVALID, "Overflow in division of " + x + " // " + y);
            }
            return Result.ok(x / y);
        }
        final var y = number(call, values, 1).doubleValue();
        if (y == 0) {
            return Result.fail(Kind.INVALID, "division by zero");
        }
        return Result.ok(number(call, values, 0).doubleValue() / y);
    }

    /**
     * COALESCE is typed to the common type of its arguments, a decimal holding every argument
     * ({@link PhysicalExpression#decimal}); arguments with none, a number beside a string among them, are INVALID, as
     * in standard SQL.
     */
    private static Result<Builtin.Signature, ErrorDetails> coalesce(final String name,
            final List<PhysicalExpression> arguments) {
        var type = arguments.getFirst().type();
        for (final var argument : arguments.subList(1, arguments.size())) {
            final var common = DataType.common(type, argument.type());
            if (common.isEmpty()) {
                return Result.fail(Kind.INVALID, name + " has no common type for " + type.label() + " and "
                        + argument.type().label() + " branches; CAST one to the other's type");
            }
            type = common.get();
        }
        if (type == DataType.DECIMAL) {
            final var decimal = PhysicalExpression.decimal(arguments);
            return Result.ok(new Builtin.Signature(type, decimal.precision(), decimal.scale()));
        }
        if (type.nested()) {
            return Shapes.common("expr", arguments, name + "'s arguments").map(shape -> new Builtin.Signature(shape
                    .type(), null, null, shape.children()));
        }
        return Result.ok(widest(type, arguments));
    }

    /**
     * COALESCE, evaluating each argument only on the rows every earlier argument left NULL, as SQL requires: a later
     * argument that would fail is never evaluated on a row an earlier one settled. The winning value is coerced to
     * the result's type and scale.
     */
    private static Result<Column, ErrorDetails> coalesce(final PhysicalFunctionExpression call, final Batch batch) {
        final var rows = batch.rows();
        final var out = new ArrayList<Object>(Arrays.asList(new Object[rows]));
        var remaining = new int[rows];
        for (var i = 0; i < rows; i++) {
            remaining[i] = i;
        }
        final var scale = call.scale() == null ? 0 : call.scale();
        for (final var argument : call.arguments()) {
            if (remaining.length == 0) {
                break;
            }
            final var input = remaining.length == rows ? Result.<Batch, ErrorDetails>ok(batch)
                    : PhysicalExpression.subset(batch, remaining, argument);
            final var values = Malformed.unwrap(input.then(argument::column));
            final var next = new int[remaining.length];
            var left = 0;
            for (var j = 0; j < remaining.length; j++) {
                final var value = values.value(j);
                if (value == null) {
                    next[left++] = remaining[j];
                    continue;
                }
                final var settled = Malformed.unwrap(Kernels.coerce(value, scale(argument), call.type(), scale));
                out.set(remaining[j], settled);
            }
            remaining = Arrays.copyOf(next, left);
        }
        return Kernels.values("expr", call.type(), out);
    }

    /**
     * {@code text} with each code point mapped on its own: {@code ß} stays {@code ß}, where Java's full mapping writes
     * {@code SS}.
     */
    private static String cased(final String text, final boolean upper) {
        final var out = new StringBuilder(text.length());
        text.codePoints().forEach(point -> out.appendCodePoint(upper ? Character.toUpperCase(point)
                : Character.toLowerCase(point)));
        return out.toString();
    }

    /**
     * One row of a function over its argument values, which a kernel built by {@link #checked} may fail.
     */
    @FunctionalInterface
    private interface Row {
        Result<Object, ErrorDetails> apply(PhysicalFunctionExpression call, List<Object> values);
    }

    /**
     * One row of a function that cannot fail.
     */
    @FunctionalInterface
    private interface Plain {
        Object apply(PhysicalFunctionExpression call, List<Object> values);
    }
}
