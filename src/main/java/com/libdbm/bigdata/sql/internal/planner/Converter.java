package com.libdbm.bigdata.sql.internal.planner;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.BinaryOperator;
import com.libdbm.bigdata.sql.internal.Bindings;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.sql.internal.expression.Functions;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.parser.Expression;
import com.libdbm.bigdata.sql.parser.Statement;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.regex.Pattern;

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
     * The forms whose rewrite reads their first argument twice: {@code x BETWEEN lo AND hi} is
     * {@code x >= lo AND x <= hi}, {@code NULLIF(a, b)} is {@code CASE WHEN a = b THEN NULL ELSE a END}, and
     * {@code x IS TRUE} is {@code x IS NOT NULL AND x = TRUE}. Of a column or a literal they are planned rewritten,
     * which scan pruning reads; of anything else as a call of the name, whose arguments are each evaluated once and
     * the rewrite run over their values (the physical builder's {@code shared}), so nesting one in another does not
     * double the plan, and its run, at every level.
     */
    public static final Map<String, Function<List<LogicalExpression>, LogicalExpression>> SHARED = Map.of(
            "BETWEEN", operands -> between(operands.get(0), operands.get(1), operands.get(2), false),
            "NOT BETWEEN", operands -> between(operands.get(0), operands.get(1), operands.get(2), true),
            "NULLIF", operands -> nullif(operands.get(0), operands.get(1)),
            "IS TRUE", operands -> is(operands.getFirst(), true, true),
            "IS NOT TRUE", operands -> is(operands.getFirst(), false, true),
            "IS FALSE", operands -> is(operands.getFirst(), true, false),
            "IS NOT FALSE", operands -> is(operands.getFirst(), false, false));
    /**
     * A day, which a TIME parameter is within.
     */
    private static final Duration DAY = Duration.ofDays(1);
    /**
     * DuckDB 1.5.5's HUGEINT minimum, -2^127: the lowest negated whole literal past 38 digits kept exact.
     */
    private static final BigInteger LOWEST = BigInteger.ONE.shiftLeft(127).negate();

    /**
     * The text of a decimal literal, which a negation folds into.
     */
    private static final Pattern DECIMAL = Pattern.compile("^-?(\\d+\\.?\\d*|\\.\\d+)$");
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
     * The refusal of {@code type} as written when it gives two numbers to a type other than DECIMAL and NUMERIC
     * ({@code VARCHAR(3,1)}), as DuckDB refuses it; null when it does not.
     */
    private static ErrorDetails numbers(final String type) {
        if (!type.contains(",") || type(type) == DataType.DECIMAL) {
            return null;
        }
        final var written = type.toUpperCase(Locale.ROOT);
        final var base = written.replaceAll("\\s*\\(.*\\)$", "");
        return new ErrorDetails(Kind.INVALID, "Invalid " + written + ": " + base + " takes one precision");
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
        return field(definition.name(), definition.type(), definition.nullable());
    }

    /**
     * The field the SQL type {@code type} names, as written: a type {@link #type} names, a DECIMAL with its precision
     * and scale, and {@code T[]}, {@code LIST(T)}, {@code STRUCT(name T, ...)} and {@code MAP(K, V)} at any nesting.
     * The children are named as the Parquet reader names them: a list's {@code element}, and a map's non-null
     * {@code key_value} entry of a non-null {@code key} and a {@code value}. A member name is matched as written, a
     * quoted one with its doubled quotes read as one.
     *
     * @param name     the field's name
     * @param type     the type as written
     * @param nullable whether the field holds NULL
     * @return the field, or INVALID for a decimal precision or scale no column takes, two numbers for a type that
     * takes one, and a STRUCT naming a member twice regardless of case
     */
    public static Result<Field, ErrorDetails> field(final String name, final String type, final boolean nullable) {
        final var text = type.strip();
        final var upper = text.toUpperCase(Locale.ROOT);
        if (text.endsWith("[]")) {
            return field("element", text.substring(0, text.length() - 2), true).map(element -> Field.nested(name,
                    DataType.LIST, List.of(element)).withNullable(nullable));
        }
        if (upper.startsWith("LIST(") && text.endsWith(")")) {
            return field(name, text.substring(5, text.length() - 1) + "[]", nullable);
        }
        if (upper.startsWith("MAP(") && text.endsWith(")")) {
            final var parts = parts(text.substring(4, text.length() - 1));
            if (parts.size() != 2) {
                return Result.fail(Kind.INVALID, "MAP takes a key type and a value type, not " + text);
            }
            return field("key", parts.getFirst(), false).then(key -> field("value", parts.get(1), true).map(
                    value -> Field.nested(name, DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT,
                            List.of(key, value)).withNullable(false))).withNullable(nullable)));
        }
        if (upper.startsWith("STRUCT(") && text.endsWith(")")) {
            final var members = new ArrayList<Field>();
            final var seen = new HashSet<String>();
            for (final var part : parts(text.substring(7, text.length() - 1))) {
                final var member = member(part);
                if (!seen.add(member.getKey().toLowerCase(Locale.ROOT))) {
                    return Result.fail(Kind.INVALID, "Duplicate struct entry name \"" + member.getKey() + "\"");
                }
                final var field = field(member.getKey(), member.getValue(), true);
                if (!field.ok()) {
                    return field;
                }
                members.add(field.value());
            }
            return Result.ok(Field.nested(name, DataType.STRUCT, members).withNullable(nullable));
        }
        final var refused = numbers(text);
        if (refused != null) {
            return Result.fail(refused.kind(), refused.message());
        }
        final var target = type(text);
        final var field = Field.of(name, target, nullable);
        return target != DataType.DECIMAL ? Result.ok(field)
                : decimal(text).map(meta -> field.withDecimal(meta.precision(), meta.scale()));
    }

    /**
     * Whether {@code type}, as written, names a LIST, STRUCT or MAP.
     *
     * @param type the type as written
     * @return true for a nested type
     */
    public static boolean nested(final String type) {
        final var upper = type.strip().toUpperCase(Locale.ROOT);
        return upper.endsWith("[]") || upper.startsWith("LIST(") || upper.startsWith("MAP(")
                || upper.startsWith("STRUCT(");
    }

    /**
     * The comma-separated parts of {@code text} outside parentheses and double quotes, each stripped.
     */
    private static List<String> parts(final String text) {
        final var parts = new ArrayList<String>();
        var depth = 0;
        var quoted = false;
        var start = 0;
        for (var i = 0; i < text.length(); i++) {
            final var c = text.charAt(i);
            if (c == '"') {
                quoted = !quoted;
            } else if (!quoted && c == '(') {
                depth++;
            } else if (!quoted && c == ')') {
                depth--;
            } else if (!quoted && depth == 0 && c == ',') {
                parts.add(text.substring(start, i).strip());
                start = i + 1;
            }
        }
        parts.add(text.substring(start).strip());
        return parts;
    }

    /**
     * A STRUCT member as written, {@code name type}: its name, unquoted, and its type.
     */
    private static Map.Entry<String, String> member(final String part) {
        if (part.startsWith("\"")) {
            var end = 1;
            final var name = new StringBuilder();
            while (end < part.length()) {
                final var c = part.charAt(end);
                if (c == '"' && end + 1 < part.length() && part.charAt(end + 1) == '"') {
                    name.append('"');
                    end += 2;
                } else if (c == '"') {
                    break;
                } else {
                    name.append(c);
                    end++;
                }
            }
            return Map.entry(name.toString(), part.substring(end + 1).strip());
        }
        final var space = part.indexOf(' ');
        return Map.entry(part.substring(0, space), part.substring(space + 1).strip());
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
            case Boolean _,Long _,Double _,String _,Interval _ -> Result
                    .ok(new LogicalExpression.Literal(value, infer(value)));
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
            case Duration at when !at.isNegative() && at.compareTo(DAY) < 0 -> Result
                    .ok(new LogicalExpression.Literal(at.truncatedTo(ChronoUnit.MICROS), DataType.TIME));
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
        final var ticked = Deadline.tick();
        if (!ticked.ok()) {
            return ticked.cast();
        }
        return switch (expression) {
            case Expression.Column(var table, var name, var _) -> Result
                    .ok(new LogicalExpression.Column(name, table, DataType.STRING, true));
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
            case Expression.Call call when call.filter() != null && !Functions.aggregate(call.name()) -> Result
                    .fail(Kind.INVALID, "FILTER (WHERE ...) applies only to an aggregate function, not "
                            + call.name());
            // A window call is lifted out of the SELECT list and ORDER BY before conversion, so one here is misplaced.
            case Expression.Call call when call.window() != null -> Result.fail(Kind.INVALID, "A window function is "
                    + "not allowed here (" + call.name() + "): it may be in the SELECT list and ORDER BY");
            // The SELECT list's unnest calls are lifted out before conversion ({@link Unnests}), so one here is
            // misplaced.
            case Expression.Call call when Unnests.unnest(call) -> Result.fail(Kind.INVALID,
                    "UNNEST not supported here");
            case Expression.Call call when !call.orders().isEmpty() && !Functions.aggregate(call.name()) -> Result
                    .fail(Kind.INVALID, "ORDER BY inside a call applies to an aggregate function, not "
                            + call.name());
            // `AGE(x)` is the span from x to today's midnight, as in DuckDB.
            case Expression.Call call when call.arguments().size() == 1
                    && call.name().equalsIgnoreCase("AGE") -> convert(call.arguments().getFirst())
                            .map(operand -> new LogicalExpression.Call("AGE", List.of(
                                    new LogicalExpression.Call("CURRENT_DATE", List.of(), DataType.STRING), operand),
                                    DataType.STRING));
            // NULLIF, IFNULL, IF and IIF are CASE and COALESCE, their types and errors too.
            case Expression.Call call when LOWERED.contains(call.name().toUpperCase(Locale.ROOT)) -> lowered(call);
            // `MOD(a, b)` is `a % b`, its types and errors too. Another count stays a call, for the
            // registry to refuse.
            case Expression.Call call when call.arguments().size() == 2
                    && call.name().equalsIgnoreCase("MOD") -> binary(
                            new Expression.Binary(call.arguments().getFirst(), Expression.Binary.Operator.MODULO,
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
            case Expression.Row _ -> Result.fail(Kind.INVALID,
                    "A row value is supported only on the left of IN and in its list");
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
            case "NULLIF" -> simple(values.getFirst()) ? nullif(values.getFirst(), values.get(1))
                    : new LogicalExpression.Call("NULLIF", values, DataType.STRING);
            case "IFNULL" -> new LogicalExpression.Call("COALESCE", values, DataType.STRING);
            default -> new LogicalExpression.Case(List.of(new LogicalExpression.Case.When(values.getFirst(),
                    values.get(1))), values.get(2));
        });
    }

    private Result<List<LogicalExpression>, ErrorDetails> all(final List<Expression> expressions) {
        final var out = new ArrayList<LogicalExpression>(expressions.size());
        for (final var expression : expressions) {
            final var value = Malformed.unwrap(convert(expression));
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
                    final var a = Malformed.unwrap(convert(left.get(i)));
                    final var b = Malformed.unwrap(convert(right.get(i)));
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
        return convert(binary.left()).map(left -> simple(left) ? is(left, positive, wanted)
                : new LogicalExpression.Call("IS " + (positive ? "" : "NOT ") + (wanted ? "TRUE" : "FALSE"),
                        List.of(left), DataType.BOOLEAN));
    }

    /**
     * Whether {@code expression} is a column or a literal: read twice by a rewrite at no cost, and seen by pruning.
     */
    private static boolean simple(final LogicalExpression expression) {
        return expression instanceof LogicalExpression.Column || expression instanceof LogicalExpression.Literal;
    }

    /**
     * {@code x IS [NOT] TRUE/FALSE}: {@code x IS NOT NULL AND x = wanted}, or, negated,
     * {@code x IS NULL OR x = NOT wanted}.
     */
    private static LogicalExpression is(final LogicalExpression left, final boolean positive, final boolean wanted) {
        final LogicalExpression nulls = new LogicalExpression.Binary(left,
                positive ? BinaryOperator.NOTNULL : BinaryOperator.ISNULL,
                new LogicalExpression.Literal(null, DataType.BOOLEAN));
        final LogicalExpression compare = new LogicalExpression.Binary(left, BinaryOperator.EQUAL,
                new LogicalExpression.Literal(positive == wanted, DataType.BOOLEAN));
        return new LogicalExpression.Binary(nulls, positive ? BinaryOperator.AND : BinaryOperator.OR, compare);
    }

    /**
     * {@code NULLIF(a, b)}: {@code CASE WHEN a = b THEN NULL ELSE a END}, as DuckDB defines it.
     */
    private static LogicalExpression nullif(final LogicalExpression first, final LogicalExpression second) {
        return new LogicalExpression.Case(List.of(new LogicalExpression.Case.When(
                new LogicalExpression.Binary(first, BinaryOperator.EQUAL, second),
                new LogicalExpression.Literal(null, DataType.NULL))), first);
    }

    /**
     * {@code x BETWEEN lo AND hi}: {@code x >= lo AND x <= hi}, or, negated, {@code x < lo OR x > hi}.
     */
    private static LogicalExpression between(final LogicalExpression operand, final LogicalExpression low,
            final LogicalExpression high, final boolean negated) {
        return negated
                ? new LogicalExpression.Binary(new LogicalExpression.Binary(operand, BinaryOperator.LESS, low),
                        BinaryOperator.OR, new LogicalExpression.Binary(operand, BinaryOperator.GREATER, high))
                : new LogicalExpression.Binary(
                        new LogicalExpression.Binary(operand, BinaryOperator.GREATEREQUAL, low), BinaryOperator.AND,
                        new LogicalExpression.Binary(operand, BinaryOperator.LESSEQUAL, high));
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
            final var value = Malformed.unwrap(convert(when.result()));
            whens.add(new LogicalExpression.Case.When(test, value));
        }
        if (node.otherwise() == null) {
            return Result.ok(new LogicalExpression.Case(whens, null));
        }
        return convert(node.otherwise()).map(otherwise -> new LogicalExpression.Case(whens, otherwise));
    }

    private Result<LogicalExpression, ErrorDetails> cast(final Expression.Cast cast) {
        if (nested(cast.type())) {
            final var shape = Malformed.unwrap(field("expr", cast.type(), true));
            return convert(cast.operand()).map(operand -> new LogicalExpression.Cast(operand, shape.type(), null, null,
                    cast.lenient(), shape.children()));
        }
        final var refused = numbers(cast.type());
        if (refused != null) {
            return Result.fail(refused.kind(), refused.message());
        }
        final var target = type(cast.type());
        Integer precision = null;
        Integer scale = null;
        if (target == DataType.DECIMAL) {
            final var value = Malformed.unwrap(decimal(cast.type()));
            precision = value.precision();
            scale = value.scale();
        }
        // `TIMESTAMP(p)` names the fractional-seconds digits the CAST rounds to; one past the 6 digits the engine
        // holds is 6, so it rounds nothing.
        if (target == DataType.TIMESTAMP && cast.type().contains("(")) {
            final var written = cast.type().replaceFirst("^[^(]*\\(", "").replaceFirst("\\)$", "");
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

    /**
     * {@code -operand}. A numeric literal folds to its negation, of the literal's own type, as DuckDB types a
     * negation: {@code -1.5} is a DECIMAL(2,1), {@code - -1} an INTEGER, and {@code -2147483648} a BIGINT, the type
     * of {@code 2147483648}. Anything else is {@code 0 - operand}, which keeps the operand's type, as the literal 0
     * takes the other side's, and whose overflow is a negation's.
     */
    private static LogicalExpression negated(final LogicalExpression operand) {
        return switch (operand) {
            case LogicalExpression.Literal(Long whole, DataType type) when whole != Long.MIN_VALUE -> new LogicalExpression.Literal(
                    -whole, type);
            case LogicalExpression.Literal(Double number, DataType type) -> new LogicalExpression.Literal(-number,
                    type);
            case LogicalExpression.Cast(LogicalExpression.Literal(String digits, var kind), DataType type, var precision, var scale, var lenient, var _) when type == DataType.DECIMAL
                    && !lenient
                    && DECIMAL.matcher(digits).matches() -> new LogicalExpression.Cast(
                            new LogicalExpression.Literal(
                                    digits.startsWith("-") ? digits.substring(1) : "-" + digits, kind),
                            type, precision, scale, false);
            default -> new LogicalExpression.Binary(new LogicalExpression.Literal(0L, DataType.INT64),
                    BinaryOperator.MINUS, operand);
        };
    }

    private Result<LogicalExpression, ErrorDetails> unary(final Expression.Unary unary) {
        return switch (unary.operator()) {
            case PLUS -> convert(unary.operand());
            case MINUS -> {
                // A whole literal past 38 digits stays exact down to DuckDB's HUGEINT minimum, -2^127, and is a
                // double below it, as DuckDB has it.
                if (unary.operand() instanceof Expression.Literal(BigInteger value)) {
                    final var negated = value.negate();
                    yield Result.ok(negated.compareTo(LOWEST) >= 0 ? exact(negated)
                            : new LogicalExpression.Literal(negated.doubleValue(), DataType.FLOAT64));
                }
                yield convert(unary.operand()).map(Converter::negated);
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
