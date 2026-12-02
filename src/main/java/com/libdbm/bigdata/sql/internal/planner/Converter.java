package com.libdbm.bigdata.sql.internal.planner;

import com.libdbm.bigdata.core.*;
import com.libdbm.bigdata.sql.internal.BinaryOperator;
import com.libdbm.bigdata.sql.internal.Bindings;
import com.libdbm.bigdata.sql.internal.expression.Functions;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.parser.Expression;
import com.libdbm.bigdata.sql.parser.Statement;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

/**
 * Converts parsed expressions to logical ones.
 *
 * <p>Conversion reads no planner state and no schema: a column becomes an unbound {@link LogicalExpression.Column}
 * (typed as string) that the physical builder binds against its input schema, which is where an unknown or ambiguous
 * column is reported. Aggregates are converted as scalar calls; the planner replaces them with column references first.
 * The planner rewrites a top-level WHERE subquery into a join first; any other subquery is handed to the planner's
 * {@code subqueries} function, and refused by a converter that has none.
 */
public final class Converter {

    /**
     * The calls lowered to CASE or COALESCE before planning.
     */
    private static final Set<String> LOWERED = Set.of("NULLIF", "IFNULL", "IF", "IIF");
    /**
     * A day, which a TIME parameter is within.
     */
    private static final Duration DAY = Duration.ofDays(1);
    /**
     * DuckDB 1.5.5's HUGEINT minimum, -2^127: the lowest negated whole literal past 38 digits kept exact.
     */
    private static final BigInteger LOWEST = BigInteger.ONE.shiftLeft(127).negate();
    private final Function<Expression, Result<LogicalExpression, ErrorDetails>> subqueries;

    /**
     * A converter that refuses every subquery.
     */
    public Converter() {
        this(null);
    }

    /**
     * A converter that converts {@code EXISTS}, {@code IN (SELECT ...)} and a scalar subquery through
     * {@code subqueries}, as standard SQL takes them wherever a value may stand.
     *
     * @param subqueries the planner's conversion of a subquery expression, or null to refuse them
     */
    public Converter(final Function<Expression, Result<LogicalExpression, ErrorDetails>> subqueries) {
        this.subqueries = subqueries;
    }

    // The message names the node by its expression class name.
    private static Result<LogicalExpression, ErrorDetails> unsupported(final String node) {
        return Result.fail(Kind.UNSUPPORTED, "Unsupported SQL expression: " + node);
    }

    /**
     * The plan's operator for the parser's.
     *
     * @param operator the parser's operator
     * @return the plan's
     */
    static BinaryOperator operator(final Expression.Binary.Operator operator) {
        return switch (operator) {
            case OR -> BinaryOperator.OR;
            case AND -> BinaryOperator.AND;
            case EQUAL -> BinaryOperator.EQUAL;
            case UNEQUAL -> BinaryOperator.UNEQUAL;
            case LESS -> BinaryOperator.LESS;
            case LESSEQUAL -> BinaryOperator.LESSEQUAL;
            case GREATER -> BinaryOperator.GREATER;
            case GREATEREQUAL -> BinaryOperator.GREATEREQUAL;
            case LIKE -> BinaryOperator.LIKE;
            case UNLIKE -> BinaryOperator.UNLIKE;
            case IS -> BinaryOperator.ISNULL;
            case ISNOT -> BinaryOperator.NOTNULL;
            case DISTINCT -> BinaryOperator.DISTINCT;
            case NOTDISTINCT -> BinaryOperator.NOTDISTINCT;
            case PLUS -> BinaryOperator.PLUS;
            case MINUS -> BinaryOperator.MINUS;
            case TIMES -> BinaryOperator.TIMES;
            case DIVIDE -> BinaryOperator.DIVIDE;
            case MODULO -> BinaryOperator.MODULO;
        };
    }

    /**
     * The type a SQL type name (optionally with parameters, {@code DECIMAL(10,2)}) names,
     * with the widths DuckDB and PostgreSQL give these names. An unknown name is a string.
     *
     * @param name the type as written
     * @return the type
     */
    public static DataType type(final String name) {
        final var base = name.toUpperCase(Locale.ROOT).replaceAll("\\s*\\(.*\\)$", "");
        return switch (base) {
            case "TINYINT", "INT1" -> DataType.INT8;
            case "SMALLINT", "INT2" -> DataType.INT16;
            case "INT", "INTEGER", "INT4" -> DataType.INT32;
            case "BIGINT", "INT8" -> DataType.INT64;
            case "DOUBLE", "FLOAT", "REAL", "FLOAT4", "FLOAT8" -> DataType.FLOAT64;
            case "BLOB", "BYTEA", "VARBINARY" -> DataType.BINARY;
            case "DECIMAL", "NUMERIC" -> DataType.DECIMAL;
            case "BOOLEAN", "BOOL" -> DataType.BOOLEAN;
            case "DATE" -> DataType.DATE;
            case "TIMESTAMP", "DATETIME" -> DataType.TIMESTAMP;
            case "TIME" -> DataType.TIME;
            case "INTERVAL" -> DataType.INTERVAL;
            case "UUID" -> DataType.UUID;
            default -> DataType.STRING;
        };
    }

    /**
     * The precision and scale of the DECIMAL {@code type} as written: {@code DECIMAL(p,s)} carries an explicit
     * precision and scale, {@code DECIMAL(p)} scale 0, as in standard SQL; a bare DECIMAL is DECIMAL(18,3), as
     * DuckDB has it. The NUMERIC synonym reads as DECIMAL. Users: CAST and a CREATE TABLE column.
     */
    private static Result<Conversions.Meta, ErrorDetails> decimal(final String type) {
        if (!type.contains("(")) {
            return Result.ok(new Conversions.Meta(18, 3));
        }
        final var written = type.toLowerCase(Locale.ROOT).replaceFirst("numeric", "decimal");
        final var meta = Conversions.meta(written.contains(",") ? written : written.replace(")", ",0)"));
        // A type the query wrote: the caller's error.
        return meta.ok() ? meta : Result.fail(Kind.INVALID, meta.error().message());
    }

    /**
     * The field a CREATE TABLE column {@code definition} declares: its type as {@link #type} names it, a decimal's
     * precision and scale as a CAST's, nullable unless {@code NOT NULL}.
     *
     * @param definition the column as written
     * @return the field, or INVALID for a decimal precision or scale no column takes
     */
    public static Result<Field, ErrorDetails> field(final Statement.Definition definition) {
        final var target = type(definition.type());
        final var field = Field.of(definition.name(), target, definition.nullable());
        return target != DataType.DECIMAL ? Result.ok(field)
                : decimal(definition.type()).map(meta -> field.withDecimal(meta.precision(), meta.scale()));
    }

    /**
     * The literal a parameter bound to {@code value} is, of the SQL type the value's type stands for. A {@link Boolean}
     * is a BOOLEAN; an {@link Integer} an INTEGER and a {@link Long} an INTEGER or BIGINT by its size; a {@link Double}
     * a DOUBLE; a {@link String} a VARCHAR; a {@link Decimal} a DECIMAL of its digits and scale; an {@link Instant} a
     * TIMESTAMP; a {@link Duration} within a day a TIME; an {@link Interval} an INTERVAL; a {@link UUID} a UUID; a
     * {@code byte[]} a BINARY; null a NULL. An instant and a duration are taken to the microsecond, as a column holds them.
     *
     * @param value the bound value, or null
     * @return the literal; or INVALID for any other value and for a decimal of more than 38 digits, the types
     * named as Java's
     */
    public static Result<LogicalExpression, ErrorDetails> parameter(final Object value) {
        return switch (value) {
            case null -> Result.ok(new LogicalExpression.Literal(null, DataType.NULL));
            case Integer whole -> Result.ok(new LogicalExpression.Literal(whole.longValue(), DataType.INT32));
            case Boolean _, Long _, Double _, String _, Interval _ ->
                    Result.ok(new LogicalExpression.Literal(value, infer(value)));
            case Decimal decimal -> {
                final var digits = decimal.unscaled().abs().toString().length();
                final var precision = digits > decimal.scale() ? digits : decimal.scale() + 1;
                if (precision > 38) {
                    yield Result.fail(Kind.INVALID, "A DECIMAL parameter has at most 38 digits, not " + precision);
                }
                yield Result.ok(Constants.literal(decimal.unscaled(), Field.of("parameter", DataType.DECIMAL, true)
                        .withDecimal(precision, decimal.scale())));
            }
            case Instant at -> Result.ok(new LogicalExpression.Literal(at.truncatedTo(ChronoUnit.MICROS),
                    DataType.TIMESTAMP));
            case Duration at when !at.isNegative() && at.compareTo(DAY) < 0 ->
                    Result.ok(new LogicalExpression.Literal(at.truncatedTo(ChronoUnit.MICROS), DataType.TIME));
            case byte[] bytes -> Result.ok(new LogicalExpression.Literal(bytes.clone(), DataType.BINARY));
            case UUID uuid -> Result.ok(new LogicalExpression.Literal(uuid, DataType.UUID));
            default -> Result.fail(Kind.INVALID, "A parameter cannot be a " + value.getClass().getSimpleName()
                    + ": bind a Boolean, Integer, Long, Double, String, Decimal, Instant, Duration within a day, "
                    + "Interval, UUID or byte[]");
        };
    }

    /**
     * The whole literal {@code value} of more than 38 digits as an exact {@code DECIMAL(p,0)} of its digits, as
     * DuckDB 1.5.5 keeps it exact.
     */
    private static LogicalExpression exact(final BigInteger value) {
        return new LogicalExpression.Cast(new LogicalExpression.Literal(value.toString(), DataType.STRING),
                DataType.DECIMAL, value.abs().toString().length(), 0, false);
    }

    /**
     * The type of a literal value. NULL has no type of its own (it takes the other side's in CASE, COALESCE and set
     * operations); an integer is an INTEGER, or a BIGINT past the INTEGER range, as in DuckDB.
     *
     * @param value the literal's value
     * @return int32 for an integer in its range, int64 past it; float64, boolean, interval or string by the value;
     * null for null
     */
    public static DataType infer(final Object value) {
        return switch (value) {
            case null -> DataType.NULL;
            case Long whole -> whole >= Integer.MIN_VALUE && whole <= Integer.MAX_VALUE ? DataType.INT32
                    : DataType.INT64;
            case Double _ -> DataType.FLOAT64;
            case Boolean _ -> DataType.BOOLEAN;
            case Interval _ -> DataType.INTERVAL;
            default -> DataType.STRING;
        };
    }

    /**
     * {@code expression} as a logical expression.
     *
     * @param expression the parsed expression
     * @return the logical expression, or an Err of kind UNSUPPORTED for a subquery (with no subquery function), a
     * star or an IS operand other than NULL, TRUE and FALSE, INVALID for a DECIMAL type outside its range, or the
     * subquery function's Err
     */
    public Result<LogicalExpression, ErrorDetails> convert(final Expression expression) {
        return switch (expression) {
            case Expression.Column(var table, var name, var _) ->
                    Result.ok(new LogicalExpression.Column(name, table, DataType.STRING, true));
            case Expression.Literal(BigInteger value) -> Result.ok(exact(value));
            case Expression.Literal(var value) -> Result.ok(new LogicalExpression.Literal(value, infer(value)));
            // A statement parameter is the literal its bound value is.
            case Expression.Parameter parameter -> Bindings.current().filter(values -> values.containsKey(parameter))
                    .map(values -> parameter(values.get(parameter)))
                    .orElseGet(() -> Result.fail(Kind.INVALID, "A parameter has no value: pass it in the "
                            + "parameters of execute"));
            case Expression.In in -> in(in);
            case Expression.Binary binary -> binary(binary);
            // Standard SQL allows FILTER on an aggregate only; the planner lifts aggregates out before conversion.
            case Expression.Call call when call.filter() != null && !Functions.aggregate(call.name()) ->
                    Result.fail(Kind.INVALID, "FILTER (WHERE ...) applies only to an aggregate function, not "
                            + call.name());
            // A window call is lifted out of the SELECT list and ORDER BY before conversion, so one here is misplaced.
            case Expression.Call call when call.window() != null -> Result.fail(Kind.INVALID, "A window function is "
                    + "not allowed here (" + call.name() + "): it may be in the SELECT list and ORDER BY");
            case Expression.Call call when !call.orders().isEmpty() && !Functions.aggregate(call.name()) ->
                    Result.fail(Kind.INVALID, "ORDER BY inside a call applies to an aggregate function, not "
                            + call.name());
            // `AGE(x)` is the span from x to today's midnight, as in DuckDB.
            case Expression.Call call when call.arguments().size() == 1 && call.name().equalsIgnoreCase("AGE") ->
                    convert(call.arguments().getFirst()).map(operand -> new LogicalExpression.Call("AGE", List.of(
                            new LogicalExpression.Call("CURRENT_DATE", List.of(), DataType.STRING), operand),
                            DataType.STRING));
            // NULLIF, IFNULL, IF and IIF are CASE and COALESCE, their types and errors too.
            case Expression.Call call when LOWERED.contains(call.name().toUpperCase(Locale.ROOT)) -> lowered(call);
            // `MOD(a, b)` is `a % b`, its types and errors too. Another count stays a call, for the
            // registry to refuse.
            case Expression.Call call when call.arguments().size() == 2 && call.name().equalsIgnoreCase("MOD") ->
                    binary(new Expression.Binary(call.arguments().getFirst(), Expression.Binary.Operator.MODULO,
                            call.arguments().get(1)));
            case Expression.Call call -> all(call.arguments())
                    .map(arguments -> new LogicalExpression.Call(call.name(), arguments, DataType.STRING));
            case Expression.Case node -> choice(node);
            case Expression.Cast cast -> cast(cast);
            case Expression.Unary unary -> unary(unary);
            // Fail closed: an unsupported node must not silently become a NULL column.
            case Expression.Exists exists -> subqueries == null ? unsupported("ExistsExpression")
                    : subqueries.apply(exists);
            case Expression.Subquery subquery -> subqueries == null ? unsupported("SubqueryExpression")
                    : subqueries.apply(subquery);
            case Expression.Quantified quantified -> subqueries == null ? Result.fail(Kind.UNSUPPORTED, "A subquery "
                    + "is supported in WHERE, HAVING and the SELECT list, not here (ORDER BY, GROUP BY, a JOIN "
                    + "condition)") : subqueries.apply(quantified);
            case Expression.Row _ ->
                    Result.fail(Kind.INVALID, "A row value is supported only on the left of IN and in its list");
            case Expression.Star _ -> unsupported("StarExpression");
            // A SELECT list expands `t.*` before conversion, so reaching here means an expression was required.
            case Expression.QualifiedStar star -> Result.fail(Kind.INVALID,
                    star.table() + ".* is only allowed as an item of a SELECT list");
            // A SELECT grouped by grouping sets is planned over the sets' keys (Groupings), so one is no value.
            case Expression.Grouping _ -> unsupported("GroupingSets");
            // GROUP BY ALL and a lone ORDER BY ALL are expanded before conversion; ALL anywhere else is no value.
            case Expression.All _ -> unsupported("AllExpression");
            // A SELECT list expands a star with modifiers and COLUMNS before conversion; one is no value elsewhere.
            case Expression.Columns _ -> unsupported("ColumnsExpression");
        };
    }

    /**
     * {@code NULLIF(a, b)}, {@code CASE WHEN a = b THEN NULL ELSE a END} as DuckDB defines it; {@code IFNULL(a, b)},
     * {@code COALESCE(a, b)}; {@code IF(c, a, b)} and {@code IIF(c, a, b)}, {@code CASE WHEN c THEN a ELSE b END}.
     * Another argument count is INVALID ({@code NULLIF takes 2 arguments, not 3}).
     */
    private Result<LogicalExpression, ErrorDetails> lowered(final Expression.Call call) {
        final var name = call.name().toUpperCase(Locale.ROOT);
        final var count = name.equals("IF") || name.equals("IIF") ? 3 : 2;
        if (call.arguments().size() != count) {
            return Result.fail(Kind.INVALID, name + " takes " + count + " arguments, not " + call.arguments().size());
        }
        return all(call.arguments()).map(values -> switch (name) {
            case "NULLIF" -> new LogicalExpression.Case(List.of(new LogicalExpression.Case.When(
                    new LogicalExpression.Binary(values.getFirst(), BinaryOperator.EQUAL, values.get(1)),
                    new LogicalExpression.Literal(null, DataType.NULL))), values.getFirst());
            case "IFNULL" -> new LogicalExpression.Call("COALESCE", values, DataType.STRING);
            default -> new LogicalExpression.Case(List.of(new LogicalExpression.Case.When(values.getFirst(),
                    values.get(1))), values.get(2));
        });
    }

    private Result<List<LogicalExpression>, ErrorDetails> all(final List<Expression> expressions) {
        final var out = new ArrayList<LogicalExpression>(expressions.size());
        for (final var expression : expressions) {
            final var converted = convert(expression);
            if (!(converted instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                return converted.cast();
            }
            out.add(value);
        }
        return Result.ok(out);
    }

    private Result<LogicalExpression, ErrorDetails> in(final Expression.In in) {
        if (in.select() != null && subqueries != null) {
            return subqueries.apply(in);
        }
        if (in.select() != null) {
            // A subquery IN is planned as a semi or anti join, but only as a top-level WHERE conjunct. Reaching here
            // means another position (a SELECT item, HAVING, inside OR or CASE), which the join cannot express.
            return Result.fail(Kind.UNSUPPORTED, "IN (SELECT …) is only supported as a top-level WHERE "
                    + "condition; elsewhere, use a JOIN or list the values explicitly");
        }
        if (in.operand() instanceof Expression.Row || in.values().stream().anyMatch(Expression.Row.class::isInstance)) {
            return rows(in);
        }
        return convert(in.operand()).then(value -> all(in.values())
                .map(list -> new LogicalExpression.In(value, list, in.negated())));
    }

    /**
     * {@code (a, b) [NOT] IN ((c, d), ...)}: the OR over the list of the AND of each position's {@code IS NOT DISTINCT
     * FROM}, as DuckDB compares row values in a list (a NULL element is NULL), and NOT IN that OR {@code = FALSE}.
     * A subquery's rows compare by three-valued equality instead.
     */
    private Result<LogicalExpression, ErrorDetails> rows(final Expression.In in) {
        if (!(in.operand() instanceof Expression.Row(var left))) {
            return Result.fail(Kind.INVALID, "IN compares a row value only with row values");
        }
        LogicalExpression any = null;
        for (final var value : in.values()) {
            final LogicalExpression part;
            if (value instanceof Expression.Literal(var literal) && literal == null) {
                // A NULL in the list compares as NULL.
                part = new LogicalExpression.Literal(null, DataType.BOOLEAN);
            } else if (!(value instanceof Expression.Row(var right)) || right.size() != left.size()) {
                return Result.fail(Kind.INVALID, "IN compares a row of " + left.size() + " values with rows of as "
                        + "many");
            } else {
                LogicalExpression every = null;
                for (var i = 0; i < left.size(); i++) {
                    // Two rows of a list are equal when each position is not distinct, as DuckDB compares them.
                    final var first = convert(left.get(i));
                    if (!(first instanceof Ok<LogicalExpression, ErrorDetails>(var a))) {
                        return first;
                    }
                    final var second = convert(right.get(i));
                    if (!(second instanceof Ok<LogicalExpression, ErrorDetails>(var b))) {
                        return second;
                    }
                    final var equal = new LogicalExpression.Binary(a, BinaryOperator.NOTDISTINCT, b);
                    every = every == null ? equal : new LogicalExpression.Binary(every, BinaryOperator.AND, equal);
                }
                part = every;
            }
            any = any == null ? part : new LogicalExpression.Binary(any, BinaryOperator.OR, part);
        }
        return Result.ok(in.negated() ? new LogicalExpression.Binary(any, BinaryOperator.EQUAL,
                new LogicalExpression.Literal(false, DataType.BOOLEAN)) : any);
    }

    private Result<LogicalExpression, ErrorDetails> binary(final Expression.Binary binary) {
        final var operator = binary.operator();
        // `x IS [NOT] TRUE/FALSE` is two-valued, unlike `IS NULL` and `= true` (NULL IS TRUE is FALSE, not NULL);
        // a NULL right operand maps to IS [NOT] NULL below.
        if ((operator == Expression.Binary.Operator.IS || operator == Expression.Binary.Operator.ISNOT)
                && !(binary.right() instanceof Expression.Literal(var value) && value == null)) {
            return is(binary);
        }
        return convert(binary.left()).then(left -> convert(binary.right())
                .map(right -> new LogicalExpression.Binary(left, operator(operator), right)));
    }

    /**
     * {@code x IS [NOT] TRUE/FALSE} in two-valued form: {@code x IS b} is {@code (x IS NOT NULL) AND (x = b)}, and
     * {@code x IS NOT b} its negation {@code (x IS NULL) OR (x = NOT b)}. Any operand but NULL, TRUE and FALSE is
     * refused: the generic IS mapping ignores its right operand, so {@code x IS 5} would silently be
     * {@code x IS NULL}.
     */
    private Result<LogicalExpression, ErrorDetails> is(final Expression.Binary binary) {
        final var positive = binary.operator() == Expression.Binary.Operator.IS;
        if (!(binary.right() instanceof Expression.Literal(var value) && value instanceof Boolean wanted)) {
            return Result.fail(Kind.UNSUPPORTED, "the operand of IS" + (positive ? "" : " NOT")
                    + " must be NULL, TRUE, or FALSE");
        }
        return convert(binary.left()).map(left -> {
            final LogicalExpression nulls = new LogicalExpression.Binary(left,
                    positive ? BinaryOperator.NOTNULL : BinaryOperator.ISNULL,
                    new LogicalExpression.Literal(null, DataType.BOOLEAN));
            final LogicalExpression compare = new LogicalExpression.Binary(left, BinaryOperator.EQUAL,
                    new LogicalExpression.Literal(positive == wanted, DataType.BOOLEAN));
            return new LogicalExpression.Binary(nulls, positive ? BinaryOperator.AND : BinaryOperator.OR, compare);
        });
    }

    private Result<LogicalExpression, ErrorDetails> choice(final Expression.Case node) {
        final var whens = new ArrayList<LogicalExpression.Case.When>(node.whens().size());
        for (final var when : node.whens()) {
            final Result<LogicalExpression, ErrorDetails> condition = node.operand() == null
                    ? convert(when.condition())
                    : convert(node.operand()).then(operand -> convert(when.condition())
                    .map(value -> new LogicalExpression.Binary(operand, BinaryOperator.EQUAL, value)));
            if (!(condition instanceof Ok<LogicalExpression, ErrorDetails>(var test))) {
                return condition;
            }
            final var result = convert(when.result());
            if (!(result instanceof Ok<LogicalExpression, ErrorDetails>(var value))) {
                return result;
            }
            whens.add(new LogicalExpression.Case.When(test, value));
        }
        if (node.otherwise() == null) {
            return Result.ok(new LogicalExpression.Case(whens, null));
        }
        return convert(node.otherwise()).map(otherwise -> new LogicalExpression.Case(whens, otherwise));
    }

    private Result<LogicalExpression, ErrorDetails> cast(final Expression.Cast cast) {
        final var target = type(cast.type());
        Integer precision = null;
        Integer scale = null;
        if (target == DataType.DECIMAL) {
            final var meta = decimal(cast.type());
            if (!(meta instanceof Ok<Conversions.Meta, ErrorDetails>(var value))) {
                return meta.cast();
            }
            precision = value.precision();
            scale = value.scale();
        }
        // `TIMESTAMP(p)` names the fractional-seconds digits the CAST rounds to; one past the 6 digits the engine
        // holds is 6, so it rounds nothing.
        if (target == DataType.TIMESTAMP && cast.type().contains("(")) {
            final var written = cast.type().replaceFirst("^[^(]*\\(", "").replaceFirst("\\)$", "");
            if (!written.matches("\\d+")) {
                return Result.fail(Kind.INVALID, "Invalid TIMESTAMP type '" + cast.type().toUpperCase(Locale.ROOT)
                        + "': it takes one precision");
            }
            // The parser writes the digits as a number, so more than one digit is past 6.
            if (written.length() == 1 && Integer.parseInt(written) < 6) {
                precision = Integer.parseInt(written);
            }
        }
        final var digits = precision;
        final var places = scale;
        return convert(cast.operand()).map(operand -> new LogicalExpression.Cast(operand, target, digits, places,
                cast.lenient()));
    }

    private Result<LogicalExpression, ErrorDetails> unary(final Expression.Unary unary) {
        return switch (unary.operator()) {
            case PLUS -> convert(unary.operand());
            case MINUS -> {
                // Fold a numeric literal, so `-5` is a value rather than `0 - 5`, typed by its value, so `-2147483648`
                // is an INTEGER. A whole literal past 38 digits stays exact down to DuckDB's HUGEINT minimum, -2^127,
                // and is a double below it, as DuckDB has it.
                if (unary.operand() instanceof Expression.Literal(BigInteger value)) {
                    final var negated = value.negate();
                    yield Result.ok(negated.compareTo(LOWEST) >= 0 ? exact(negated)
                            : new LogicalExpression.Literal(negated.doubleValue(), DataType.FLOAT64));
                }
                if (unary.operand() instanceof Expression.Literal(var value) && value instanceof Number number) {
                    final Object negated = number instanceof Long whole ? (Object) (-whole) : -number.doubleValue();
                    yield Result.ok(new LogicalExpression.Literal(negated, infer(negated)));
                }
                // `0 - x` keeps x's type, as the literal 0 takes the other side's, and its overflow is a negation's.
                yield convert(unary.operand()).map(operand -> new LogicalExpression.Binary(
                        new LogicalExpression.Literal(0L, DataType.INT64), BinaryOperator.MINUS, operand));
            }
            // Bitwise NOT is the internal function `~`.
            case COMPLEMENT -> convert(unary.operand()).map(operand -> new LogicalExpression.Call("~",
                    List.of(operand), DataType.STRING));
            // NOT x is (x = false) under the engine's boolean evaluation.
            case NOT -> convert(unary.operand()).map(operand -> new LogicalExpression.Binary(operand,
                    BinaryOperator.EQUAL, new LogicalExpression.Literal(false, DataType.BOOLEAN)));
        };
    }
}
