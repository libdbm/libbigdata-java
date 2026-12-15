package com.libdbm.bigdata.sql.parser;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Calendar;
import com.libdbm.bigdata.core.internal.Doubles;
import com.libdbm.bigdata.core.internal.Text;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.sql.parser.Expression.Binary;
import com.libdbm.bigdata.sql.parser.Expression.Unary;
import com.libdbm.bigdata.sql.parser.Statement.Select;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * The SQL grammar, written as recursive descent over the characters of one text in the manner of a PetitParser
 * grammar. Each method is one production and tries its alternatives in a fixed order. On success it returns
 * the production's value and moves {@link #position} past it; on failure it returns null and leaves the position
 * where it was, as PetitParser's ordered choice never returns into an alternative that succeeded.
 *
 * <p>Tokens are matched as PetitParser matches them: a keyword ignores case and may not be followed by a letter,
 * digit or underscore, and each token skips the whitespace before and after it, except a quoted string or path.
 *
 * <p>Every failure of a primitive records its offset and message, and a later one replaces it. PetitParser reports
 * the failure of a sequence's failing part and of a choice's last alternative, which is always the failure recorded
 * last, so the place a parse fails is the place reported. A value check made during the parse, such as an invalid
 * {@code INTERVAL} literal, throws {@link Abort} here.
 */
final class Grammar {

    /**
     * The largest whole literal kept exact past 38 digits: 2^128 - 1, DuckDB's UHUGEINT maximum.
     */
    public static final BigInteger WIDEST = BigInteger.ONE.shiftLeft(128).subtract(BigInteger.ONE);
    /**
     * The words an unquoted identifier may not be.
     */
    static final Set<String> RESERVED = Set.of("SELECT", "FROM", "WHERE", "GROUP", "BY", "HAVING", "ORDER", "LIMIT",
            "OFFSET", "AS", "JOIN", "ON", "INNER", "OUTER", "FULL", "CROSS", "LATERAL", "USING", "NATURAL", "AND",
            "OR", "NOT", "IN", "EXISTS", "BETWEEN", "LIKE", "IS", "NULL", "TRUE", "FALSE", "CASE", "WHEN", "THEN",
            "ELSE", "END", "WITH", "RECURSIVE", "DISTINCT", "ALL", "UNION", "INTERSECT", "EXCEPT", "VALUES", "INSERT",
            "INTO", "CREATE", "TABLE", "VIEW", "DROP", "ALTER", "DELETE", "UPDATE", "SET", "ASC", "DESC", "NULLS");

    /**
     * The words the grammar may meet right after a table, which never stand as an alias without AS. The reserved ones
     * are excluded from every unquoted identifier; the others (SEMI, ANTI, ...) only from an alias.
     */
    static final Set<String> CLAUSE = Set.of("INNER", "LEFT", "RIGHT", "FULL", "CROSS", "NATURAL", "SEMI", "ANTI",
            "ASOF", "POSITIONAL", "LATERAL", "JOIN", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "UNION",
            "INTERSECT", "EXCEPT", "ON", "USING", "QUALIFY", "WINDOW", "TABLESAMPLE", "FETCH");

    /**
     * The alias of a derived table written without one, as DuckDB names it.
     */
    private static final String UNNAMED = "unnamed_subquery";

    /**
     * The message for a NATURAL join with ON or USING, or of type CROSS.
     */
    private static final String NATURAL = "A NATURAL join takes no ON or USING and is not CROSS";

    /**
     * The functions whose first argument is a part, which may be a bare word.
     */
    private static final Set<String> PARTED = Set.of("DATE_PART", "DATE_TRUNC", "DATE_DIFF", "DATEDIFF");

    /**
     * The interval units, each tried plural first.
     */
    private static final List<String> UNITS = List.of("YEAR", "QUARTER", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE",
            "SECOND", "MILLISECOND", "MICROSECOND");

    /**
     * The types {@code CAST} takes, in the order they are tried.
     */
    private static final List<String> TYPES = List.of("INTEGER", "INT", "INT4", "BIGINT", "INT8", "SMALLINT", "INT2",
            "TINYINT", "INT1", "STRING", "FLOAT8", "FLOAT4", "BLOB", "BYTEA", "VARBINARY", "FLOAT", "DOUBLE", "REAL",
            "DECIMAL", "NUMERIC", "VARCHAR", "TEXT", "BOOLEAN", "BOOL", "DATETIME", "DATE", "TIMESTAMP", "TIME",
            "INTERVAL", "UUID");

    /**
     * The comparison operators two of which do not chain.
     */
    private static final Set<Binary.Operator> ORDERING = Set.of(Binary.Operator.EQUAL, Binary.Operator.UNEQUAL,
            Binary.Operator.LESS, Binary.Operator.LESSEQUAL, Binary.Operator.GREATER, Binary.Operator.GREATEREQUAL);

    /**
     * The most prefix operators of one run ({@code NOT NOT}, {@code - -}).
     */
    private static final int PREFIXES = 256;

    private final String text;
    /**
     * The most expressions and tables the parse may read, {@link Long#MAX_VALUE} for no limit.
     */
    private final long budget;
    /**
     * The expressions and tables read so far, retries included.
     */
    private long work;
    /**
     * The join read at each position, so each is read once.
     */
    private final Map<Integer, Read> joins = new HashMap<>();
    /**
     * The expression read at each position, so each is read once: a keyword form that fails after its first
     * argument ({@code TRIM(x)} is no {@code TRIM(... FROM x)}) and the plain call tried next read it once between
     * them, where reading it again at each level would double the work with every level of nesting.
     */
    private final Map<Integer, Parsed> expressions = new HashMap<>();
    private int position;
    private int failed;
    private String reason = "";

    Grammar(final String text, final long budget) {
        this.text = text;
        this.budget = budget;
    }

    /**
     * A MERGE source's default qualifier: a path's basename, or a table's name.
     */
    private static String named(final Object source) {
        if (source instanceof String path) {
            return Statement.basename(path);
        }
        if (source instanceof Select select && select.from().size() == 1
                && select.from().getFirst() instanceof Relation.Named named && !named.file()) {
            return named.table();
        }
        return null;
    }

    private static Expression fold(final List<Expression> operands, final Binary.Operator operator) {
        var result = operands.getFirst();
        for (final var operand : operands.subList(1, operands.size())) {
            result = new Binary(result, operator, operand);
        }
        return result;
    }

    /**
     * Checks a run of {@code count} prefix operators ({@code NOT NOT}, {@code - -}), each of which nests the tree one
     * level, bounded by {@link #PREFIXES}.
     */
    private static void prefixes(final int count) {
        if (count > PREFIXES) {
            throw new Abort("SQL nesting too deep: " + count + " levels");
        }
    }

    private static Expression lower(final Expression expression) {
        return new Expression.Call("LOWER", List.of(expression), false, null);
    }

    /**
     * The arithmetic operator of {@code operator}'s character.
     */
    private static Binary.Operator arithmetic(final char operator) {
        return switch (operator) {
            case '+' -> Binary.Operator.PLUS;
            case '-' -> Binary.Operator.MINUS;
            case '*' -> Binary.Operator.TIMES;
            case '/' -> Binary.Operator.DIVIDE;
            default -> Binary.Operator.MODULO;
        };
    }

    /**
     * The text of an {@code E'...'} string's body.
     */
    private static String unescaped(final String body) {
        final var out = new StringBuilder();
        for (var i = 0; i < body.length(); i++) {
            final var c = body.charAt(i);
            if (c == '\'' && i + 1 < body.length() && body.charAt(i + 1) == '\'') {
                out.append('\'');
                i++;
                continue;
            }
            if (c != '\\' || i + 1 >= body.length()) {
                out.append(c);
                continue;
            }
            final var escape = body.charAt(++i);
            switch (escape) {
                case 'n' -> out.append('\n');
                case 'r' -> out.append('\r');
                case 't' -> out.append('\t');
                case 'b' -> out.append('\b');
                case 'f' -> out.append('\f');
                case 'x' -> {
                    var end = i + 1;
                    while (end < body.length() && end < i + 3 && Character.digit(body.charAt(end), 16) >= 0
                            && body.charAt(end) < 128) {
                        end++;
                    }
                    if (end == i + 1) {
                        throw new Abort("invalid \\x escape");
                    }
                    out.append((char) Integer.parseInt(body.substring(i + 1, end), 16));
                    i = end - 1;
                }
                case 'u', 'U' -> throw new Abort("\\u escapes in E strings are not supported");
                default -> {
                    var end = i;
                    while (end < body.length() && end < i + 3 && body.charAt(end) >= '0' && body.charAt(end) <= '7') {
                        end++;
                    }
                    if (end > i) {
                        out.append((char) Integer.parseInt(body.substring(i, end), 8));
                        i = end - 1;
                    } else {
                        out.append(escape);
                    }
                }
            }
        }
        return out.toString();
    }

    // ---- Statements ----

    /**
     * Whether {@code operand} is the literal 9223372036854775808, which fits an int64 only negated: a cast of that
     * text.
     */
    private static boolean lowest(final Expression operand) {
        return operand instanceof Expression.Cast(Expression.Literal(var value), var _, var _)
                && "9223372036854775808".equals(value);
    }

    /**
     * Whether {@code c} is an ASCII digit.
     */
    private static boolean digit(final char c) {
        return c >= '0' && c <= '9';
    }

    /**
     * {@code value} without the whitespace ({@link #blank}) around it.
     */
    private static String strip(final String value) {
        var start = 0;
        var end = value.length();
        while (start < end && blank(value.charAt(start))) {
            start++;
        }
        while (end > start && blank(value.charAt(end - 1))) {
            end--;
        }
        return value.substring(start, end);
    }

    /**
     * {@code value} as an integer: an optional sign, then decimal digits or {@code 0x} and
     * hexadecimal digits, within 64 bits; or null.
     */
    private static Long parse(final String value) {
        var body = value;
        var negative = false;
        if (!body.isEmpty() && (body.charAt(0) == '-' || body.charAt(0) == '+')) {
            negative = body.charAt(0) == '-';
            body = body.substring(1);
        }
        var radix = 10;
        if (body.length() > 2 && body.charAt(0) == '0' && (body.charAt(1) == 'x' || body.charAt(1) == 'X')) {
            radix = 16;
            body = body.substring(2);
        }
        final var base = radix;
        if (body.isEmpty() || !body.chars().allMatch(c -> Character.digit(c, base) >= 0 && c < 128)) {
            return null;
        }
        final var number = new BigInteger(body, base);
        final var signed = negative ? number.negate() : number;
        return signed.bitLength() > 63 ? null : signed.longValue();
    }

    /**
     * PetitParser's whitespace, which is also what {@link #strip} removes.
     *
     * @param c the character
     * @return whether it is whitespace
     */
    static boolean blank(final char c) {
        return Text.blank(c);
    }

    private static boolean letter(final char c) {
        return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
    }

    private static boolean wordy(final char c) {
        return letter(c) || (c >= '0' && c <= '9') || c == '_';
    }

    /**
     * The offset of the failure a failed parse reports.
     *
     * @return the offset
     */
    int failed() {
        return failed;
    }

    /**
     * The message of the failure a failed parse reports.
     *
     * @return the message
     */
    String reason() {
        return reason;
    }

    /**
     * The whole text as one statement.
     *
     * @return the statement; or null, with the failure recorded
     */
    Statement start() {
        final var statement = statement();
        return statement == null ? null : end(statement, true);
    }

    /**
     * The whole text as one expression.
     *
     * @return the expression; or null, with the failure recorded
     */
    Expression whole() {
        final var expression = expression();
        return expression == null ? null : end(expression, false);
    }

    /**
     * {@code value}, when only whitespace, and for a statement one {@code ;}, follow it, as standard SQL
     * takes them. Anything else that follows fails where the value ended, or after the {@code ;} and
     * its whitespace ({@code SELECT 1; SELECT 2} fails at column 11).
     */
    private <T> T end(final T value, final boolean statement) {
        final var ended = position;
        var at = ended;
        skip();
        if (statement && match(";")) {
            skip();
            at = position;
        }
        if (position < text.length()) {
            position = ended;
            return fail(at, "end of input expected");
        }
        return value;
    }

    private Statement statement() {
        return first(this::update, this::delete, this::insert, this::merge, this::create, this::drop, this::alter,
                this::explain, this::copy, this::transaction, this::query);
    }

    /**
     * {@code ALTER TABLE target action}, the target written as a DML target is, in one of six forms; {@code ALTER
     * [COLUMN] name}, changing a column, is refused once its name is read (UNSUPPORTED).
     */
    private Statement alter() {
        final var start = position;
        if (!both("ALTER", "TABLE")) {
            return null;
        }
        final var target = target();
        final Statement.AlterTable.Action action = target == null ? null : first(this::added, this::dropped,
                this::retitled, this::renamed, this::properties, this::unset, this::changed);
        if (action == null) {
            return back(start);
        }
        return new Statement.AlterTable(target.name(), target.registered(), action);
    }

    /**
     * {@code ADD [COLUMN] [IF NOT EXISTS] name type}. A nested name, and {@code NOT NULL} or {@code DEFAULT} after
     * the type, are refused once read (UNSUPPORTED): an added column is nullable, NULL in every row the table holds.
     */
    private Statement.AlterTable.Action added() {
        final var start = position;
        if (keyword("ADD") == null) {
            return null;
        }
        keyword("COLUMN");
        final var guarded = all("IF", "NOT", "EXISTS");
        final var path = separated(this::identifier, () -> symbol("."));
        final var type = path == null ? null : datatype();
        if (type == null) {
            return back(start);
        }
        String constraint = null;
        while (true) {
            if (both("NOT", "NULL")) {
                constraint = constraint == null ? "NOT NULL" : constraint;
            } else if (keyword("DEFAULT") != null && expression() != null) {
                constraint = constraint == null ? "DEFAULT" : constraint;
            } else {
                break;
            }
        }
        if (path.size() > 1) {
            throw new Abort(Kind.UNSUPPORTED, "ALTER TABLE ADD COLUMN " + String.join(".", path)
                    + ": adding a nested field is not supported");
        }
        if (constraint != null) {
            throw new Abort(Kind.UNSUPPORTED, "ALTER TABLE ADD COLUMN " + path.getFirst() + " " + constraint
                    + ": an added column takes no " + constraint + " (it is nullable, and NULL in every row the "
                    + "table holds)");
        }
        return new Statement.AlterTable.Add(new Statement.Definition(path.getFirst(), type, true), guarded);
    }

    /**
     * {@code DROP [COLUMN] [IF EXISTS] name}.
     */
    private Statement.AlterTable.Action dropped() {
        final var start = position;
        if (keyword("DROP") == null) {
            return null;
        }
        keyword("COLUMN");
        final var guarded = both("IF", "EXISTS");
        final var name = identifier();
        return name == null ? back(start) : new Statement.AlterTable.Drop(name, guarded);
    }

    /**
     * {@code RENAME TO name}: the table's new name.
     */
    private Statement.AlterTable.Action retitled() {
        final var start = position;
        if (!both("RENAME", "TO")) {
            return null;
        }
        final var name = identifier();
        return name == null ? back(start) : new Statement.AlterTable.RenameTable(name);
    }

    /**
     * {@code RENAME [COLUMN] old TO name}.
     */
    private Statement.AlterTable.Action renamed() {
        final var start = position;
        if (keyword("RENAME") == null) {
            return null;
        }
        keyword("COLUMN");
        final var old = identifier();
        if (old == null || keyword("TO") == null) {
            return back(start);
        }
        final var name = identifier();
        return name == null ? back(start) : new Statement.AlterTable.RenameColumn(old, name);
    }

    /**
     * {@code SET TBLPROPERTIES ('key' = 'value', ...)}, Spark's clause, each key and value a string literal.
     */
    private Statement.AlterTable.Action properties() {
        final var start = position;
        if (!both("SET", "TBLPROPERTIES")) {
            return null;
        }
        final var pairs = enclosed(() -> separated(() -> {
            final var at = position;
            final var key = property();
            if (key == null || symbol("=") == null) {
                return back(at);
            }
            final var value = property();
            return value == null ? back(at) : List.of(key, value);
        }, () -> symbol(",")));
        if (pairs == null) {
            return back(start);
        }
        final var properties = new LinkedHashMap<String, String>();
        pairs.forEach(pair -> properties.put(pair.getFirst(), pair.getLast()));
        return new Statement.AlterTable.Set(properties);
    }

    /**
     * {@code UNSET TBLPROPERTIES [IF EXISTS] ('key', ...)}, Spark's clause.
     */
    private Statement.AlterTable.Action unset() {
        final var start = position;
        if (!both("UNSET", "TBLPROPERTIES")) {
            return null;
        }
        final var guarded = both("IF", "EXISTS");
        final var keys = enclosed(() -> separated(this::property, () -> symbol(",")));
        return keys == null ? back(start) : new Statement.AlterTable.Unset(keys, guarded);
    }

    /**
     * {@code ALTER [COLUMN] name ...}, refused once its name is read: a column's type, default and nullability do not
     * change.
     */
    private Statement.AlterTable.Action changed() {
        final var start = position;
        if (keyword("ALTER") == null) {
            return null;
        }
        keyword("COLUMN");
        final var name = identifier();
        if (name == null) {
            return back(start);
        }
        throw new Abort(Kind.UNSUPPORTED, "ALTER TABLE ALTER COLUMN " + name + ": changing a column is not supported");
    }

    /**
     * A {@code '...'} string literal's text, trimmed around it, for a table property.
     */
    private String property() {
        return trimmed(() -> quoted('\''));
    }

    /**
     * {@code COPY (query) TO 'file' [[WITH] (options)]}, or {@code COPY target TO ...} for a registered table or a
     * path, as a DML target is written; or {@code COPY target [(columns)] FROM 'file' [[WITH] (options)]}.
     */
    private Statement copy() {
        final var start = position;
        if (keyword("COPY") == null) {
            return null;
        }
        final var query = enclosed(this::query);
        final var source = query == null ? target() : null;
        final var columns = source == null ? null : names();
        if (query == null && source == null) {
            return back(start);
        }
        final var from = keyword("FROM") != null;
        if (!from && (columns != null || keyword("TO") == null) || from && query != null) {
            return back(start);
        }
        final var verb = from ? "COPY FROM" : "COPY TO";
        final var file = named(trimmed(() -> quoted('\'')));
        if (file == null) {
            return back(start);
        }
        final var mark = position;
        keyword("WITH");
        final var options = enclosed(() -> separated(this::option, () -> symbol(",")));
        if (options == null) {
            position = mark;
        }
        final var map = new LinkedHashMap<String, Expression>();
        for (final var option : options == null ? List.<Option>of() : options) {
            if (map.putIfAbsent(option.name(), option.value()) != null) {
                throw new Abort(verb + ": the option " + option.name() + " is given twice");
            }
        }
        if (from) {
            return new Statement.CopyFrom(source.name(), source.registered(), columns == null ? List.of() : columns,
                    file, map);
        }
        return new Statement.CopyTo(query, source == null ? null : source.name(),
                source != null && source.registered(), file, map);
    }

    /**
     * {@code NAME [value]}: a COPY option, its name upper-cased, its value a literal, a parameter, a parenthesized
     * list of words, a bare word, or TRUE when none is written.
     */
    private Option option() {
        final var name = trimmed(this::word);
        if (name == null) {
            return null;
        }
        final var value = first(this::nothing, this::truth, this::numeric, this::string, this::parameter, this::words,
                () -> {
                    final var word = trimmed(this::word);
                    return word == null ? null : new Expression.Literal(word);
                });
        return new Option(name.toUpperCase(Locale.ROOT), value == null ? new Expression.Literal(true) : value);
    }

    /**
     * {@code (word, ...)}, a COPY option's list ({@code PARTITION_BY (a, b)}), as a {@code []} call of strings.
     */
    private Expression words() {
        final List<String> words = enclosed(
                () -> separated(() -> first(() -> trimmed(this::word), () -> symbol("*")), () -> symbol(",")));
        return words == null ? null
                : new Expression.Call("[]", words.stream().<Expression>map(Expression.Literal::new).toList(), false,
                        null);
    }

    /**
     * {@code BEGIN [TRANSACTION]}, {@code START TRANSACTION}, {@code COMMIT [TRANSACTION]}, {@code END [TRANSACTION]},
     * {@code ROLLBACK [TRANSACTION]} or {@code ABORT}. None of the words is reserved.
     */
    private Statement transaction() {
        if (both("START", "TRANSACTION")) {
            return new Statement.Begin();
        }
        if (keyword("ABORT") != null) {
            return new Statement.Rollback();
        }
        final Statement statement;
        if (keyword("BEGIN") != null) {
            statement = new Statement.Begin();
        } else if (keyword("COMMIT") != null || keyword("END") != null) {
            statement = new Statement.Commit();
        } else if (keyword("ROLLBACK") != null) {
            statement = new Statement.Rollback();
        } else {
            return null;
        }
        keyword("TRANSACTION");
        return statement;
    }

    /**
     * {@code EXPLAIN} before a query; a write is not explained.
     */
    private Statement explain() {
        final var start = position;
        if (keyword("EXPLAIN") == null) {
            return null;
        }
        final var query = query();
        return query == null ? back(start) : new Statement.Explain(query);
    }

    private Statement create() {
        final var start = position;
        if (keyword("CREATE") == null) {
            return null;
        }
        final var replace = both("OR", "REPLACE");
        // TEMP and TEMPORARY change nothing: every table and view is the engine's.
        if (keyword("TEMPORARY") == null) {
            keyword("TEMP");
        }
        if (keyword("TABLE") != null) {
            final var table = created(replace);
            return table == null ? back(start) : table;
        }
        if (keyword("VIEW") == null) {
            return back(start);
        }
        final var guarded = all("IF", "NOT", "EXISTS");
        final var name = identifier();
        if (name == null) {
            return back(start);
        }
        final var columns = names();
        if (keyword("AS") == null) {
            return back(start);
        }
        // The body is a query, WITH included; a parenthesized body is a query too.
        final var ctes = with();
        final var select = select();
        if (select == null) {
            return back(start);
        }
        return new Statement.CreateView(name, columns == null ? List.of() : columns,
                ctes == null ? List.of() : ctes, select, replace, guarded);
    }

    /**
     * The rest of {@code CREATE [OR REPLACE] [TEMP] TABLE}: {@code [IF NOT EXISTS] name AS query} or {@code name
     * (column type [NOT NULL], ...)}, where the name is an identifier or a {@code '...'} path. A {@code "..."} name
     * stays a delimited identifier, as it was before a path could be written here.
     */
    private Statement created(final boolean replace) {
        final var guarded = all("IF", "NOT", "EXISTS");
        final var path = trimmed(() -> quoted('\''));
        final var name = path != null ? path : identifier();
        if (name == null) {
            return null;
        }
        if (keyword("AS") != null) {
            final var query = query();
            return query == null ? null
                    : new Statement.CreateTable(name, path == null, query, List.of(), replace, guarded);
        }
        final var columns = enclosed(() -> separated(this::definition, () -> symbol(",")));
        return columns == null ? null
                : new Statement.CreateTable(name, path == null, null, columns, replace, guarded);
    }

    /**
     * {@code name type [NOT NULL]}.
     */
    private Statement.Definition definition() {
        final var start = position;
        final var name = identifier();
        final var type = name == null ? null : datatype();
        if (type == null) {
            return back(start);
        }
        return new Statement.Definition(name, type, !both("NOT", "NULL"));
    }

    private Statement drop() {
        final var start = position;
        if (keyword("DROP") == null) {
            return null;
        }
        final var table = keyword("TABLE") != null;
        if (!table && keyword("VIEW") == null) {
            return back(start);
        }
        final var guarded = both("IF", "EXISTS");
        final var name = identifier();
        if (name == null) {
            return back(start);
        }
        return table ? new Statement.DropTable(name, guarded) : new Statement.DropView(name, guarded);
    }

    private Statement update() {
        final var start = position;
        if (keyword("UPDATE") == null) {
            return null;
        }
        final var target = target();
        if (target == null) {
            return back(start);
        }
        // `UPDATE target [alias] SET ... [FROM sources] [WHERE ...]`.
        final var alias = alias();
        if (keyword("SET") == null) {
            return back(start);
        }
        final var assignments = separated(this::assignment, () -> symbol(","));
        if (assignments == null) {
            return back(start);
        }
        final var from = from();
        return new Statement.Update(target.name(), target.registered(), alias, assignments,
                from == null ? List.of() : from, where());
    }

    private Statement delete() {
        final var start = position;
        if (keyword("DELETE") == null || keyword("FROM") == null) {
            return back(start);
        }
        final var target = target();
        if (target == null) {
            return back(start);
        }
        return new Statement.Delete(target.name(), target.registered(), where());
    }

    private Statement.Assignment assignment() {
        final var start = position;
        final var column = identifier();
        if (column == null || symbol("=") == null) {
            return back(start);
        }
        final var value = expression();
        if (value == null) {
            return back(start);
        }
        return new Statement.Assignment(column, value);
    }

    private Statement insert() {
        final var start = position;
        if (keyword("INSERT") == null || keyword("INTO") == null) {
            return back(start);
        }
        final var target = target();
        if (target == null) {
            return back(start);
        }
        final var columns = names();
        final var listed = columns == null ? List.<String>of() : columns;
        // VALUES rows, or the rows of a query: `INSERT INTO target [(columns)] [WITH ...] SELECT ...`.
        final var mark = position;
        if (keyword("VALUES") != null) {
            final var rows = separated(this::row, () -> symbol(","));
            if (rows != null) {
                return new Statement.Insert(target.name(), target.registered(), listed, rows, null);
            }
        }
        position = mark;
        final var query = query();
        if (query == null) {
            return back(start);
        }
        return new Statement.Insert(target.name(), target.registered(), listed, List.of(), query);
    }

    private Statement merge() {
        final var start = position;
        if (keyword("MERGE") == null || keyword("INTO") == null) {
            return back(start);
        }
        final var written = target();
        if (written == null) {
            return back(start);
        }
        final var path = written.name();
        final var targetAlias = alias();
        if (keyword("USING") == null) {
            return back(start);
        }
        final var source = source();
        if (source == null) {
            return back(start);
        }
        final var sourceAlias = alias();
        if (keyword("ON") == null) {
            return back(start);
        }
        final var equalities = separated(this::equality, () -> keyword("AND"));
        if (equalities == null) {
            return back(start);
        }
        // A WHEN MATCHED and a WHEN NOT MATCHED clause, either or both, in either order.
        final var clauses = new ArrayList<Clause>();
        for (var clause = clause(); clause != null; clause = clause()) {
            clauses.add(clause);
        }
        if (clauses.isEmpty()) {
            return back(start);
        }
        final var matching = clauses.stream().filter(Clause::matched).toList();
        final var inserting = clauses.stream().filter(clause -> !clause.matched()).toList();
        if (matching.size() > 1 || inserting.size() > 1) {
            throw new Abort("MERGE takes at most one WHEN MATCHED and one WHEN NOT MATCHED clause");
        }
        final var matched = matching.isEmpty() ? null : matching.getFirst();
        final var inserted = inserting.isEmpty() ? null : inserting.getFirst();
        final var action = matched == null ? new Action(false, false, List.of()) : matched.action();
        final var target = targetAlias != null ? targetAlias : Statement.basename(path);
        final var named = sourceAlias != null ? sourceAlias : named(source);
        final var keys = new ArrayList<String>();
        final var sourceKeys = new ArrayList<String>();
        for (final var pair : equalities) {
            // Each pair is (target, source): one written the other way round names the source's qualifier first,
            // or the target's last.
            final var swapped = same(pair.left().qualifier(), named)
                    || (same(pair.right().qualifier(), target) && !same(pair.left().qualifier(), target));
            keys.add(swapped ? pair.right().column() : pair.left().column());
            sourceKeys.add(swapped ? pair.left().column() : pair.right().column());
        }
        final var assignments = new ArrayList<Statement.Assignment>();
        for (final var setting : action.settings()) {
            final var qualifier = setting.column().qualifier();
            if (qualifier != null && !same(qualifier, target)) {
                throw new Abort("MERGE sets " + qualifier + "." + setting.column().column()
                        + "; a SET column is a column of the target (" + target + ")");
            }
            assignments.add(new Statement.Assignment(setting.column().column(), setting.value()));
        }
        return new Statement.Merge(path, written.registered(), source instanceof String file ? file : null,
                source instanceof Select select ? select : null, keys, sourceKeys, action.all(), action.delete(),
                inserted != null, assignments, matched == null ? null : matched.condition(),
                inserted == null ? List.of() : inserted.columns(), inserted == null ? null : inserted.values(),
                target, named);
    }

    /**
     * Whether {@code qualifier} names the table {@code name}, in any case, as the catalog folds table names; two nulls
     * are the same.
     */
    private static boolean same(final String qualifier, final String name) {
        return qualifier == null || name == null ? qualifier == name : qualifier.equalsIgnoreCase(name);
    }

    /**
     * One MERGE {@code WHEN} clause: {@code WHEN NOT MATCHED [BY TARGET] THEN INSERT *} or {@code INSERT [(columns)]
     * VALUES (values)}, or {@code WHEN MATCHED [AND condition] THEN action}.
     */
    private Clause clause() {
        final var start = position;
        if (keyword("WHEN") != null && keyword("NOT") != null && keyword("MATCHED") != null) {
            final var mark = position;
            if (keyword("BY") == null || keyword("TARGET") == null) {
                position = mark;
            }
            if (keyword("THEN") != null && keyword("INSERT") != null) {
                if (symbol("*") != null) {
                    return new Clause(false, null, null, List.of(), null);
                }
                final var columns = names();
                final var values = keyword("VALUES") == null ? null : row();
                if (values != null) {
                    return new Clause(false, null, null, columns == null ? List.of() : columns, values);
                }
            }
        }
        position = start;
        if (keyword("WHEN") == null || keyword("MATCHED") == null) {
            return back(start);
        }
        final var mark = position;
        Expression condition = null;
        if (keyword("AND") != null) {
            condition = expression();
        }
        if (condition == null) {
            position = mark;
        }
        if (keyword("THEN") == null) {
            return back(start);
        }
        final var action = action();
        return action == null ? back(start) : new Clause(true, condition, action, List.of(), null);
    }

    private String alias() {
        final var start = position;
        keyword("AS");
        final var name = identifier();
        return name == null ? back(start) : name;
    }

    /**
     * A MERGE source: a {@code '...'} or {@code "..."} path, as in FROM, a parenthesized SELECT, or a table read as
     * {@code SELECT * FROM name}.
     */
    private Object source() {
        return first(this::path, () -> enclosed(this::nested), () -> {
            final var name = identifier();
            return name == null ? null : new Select(false, List.of(new Statement.Item(new Expression.Star(), null)),
                    List.of(new Relation.Named(name, null, false, List.of())), null, List.of(), null,
                    List.of(), null, null, false, List.of(), List.of(), Map.of(), null);
        });
    }

    private Equality equality() {
        final var start = position;
        final var left = qualified();
        if (left == null || first(() -> symbol("=="), () -> symbol("=")) == null) {
            return back(start);
        }
        final var right = qualified();
        return right == null ? back(start) : new Equality(left, right);
    }

    private Qualified qualified() {
        final var first = identifier();
        if (first == null) {
            return null;
        }
        final var mark = position;
        if (character('.') != null) {
            final var second = identifier();
            if (second != null) {
                return new Qualified(first, second);
            }
        }
        position = mark;
        return new Qualified(null, first);
    }

    private Action action() {
        final var start = position;
        if (keyword("UPDATE") != null && keyword("SET") != null && symbol("*") != null) {
            return new Action(true, false, List.of());
        }
        position = start;
        if (keyword("UPDATE") != null && keyword("SET") != null) {
            final var settings = separated(this::setting, () -> symbol(","));
            if (settings != null) {
                return new Action(false, false, settings);
            }
        }
        position = start;
        return keyword("DELETE") != null ? new Action(false, true, List.of()) : null;
    }

    private Setting setting() {
        final var start = position;
        final var column = qualified();
        if (column == null || symbol("=") == null) {
            return back(start);
        }
        final var value = expression();
        return value == null ? back(start) : new Setting(column, value);
    }

    private Statement query() {
        final var start = position;
        final var ctes = with();
        // VALUES first, so a failed SELECT is the error reported.
        final var select = first(this::inline, this::select);
        if (select == null) {
            return back(start);
        }
        return ctes == null ? select : new Statement.Query(ctes, select);
    }

    /**
     * {@code VALUES (...), ...} as a statement, {@code SELECT * FROM (VALUES ...)}.
     */
    private Select inline() {
        final var start = position;
        if (keyword("VALUES") == null) {
            return null;
        }
        final var rows = separated(this::row, () -> symbol(","));
        if (rows == null) {
            return back(start);
        }
        return new Select(false, List.of(new Statement.Item(new Expression.Star(), null)),
                List.of(new Relation.Values(rows, null, List.of())), null, List.of(), null, List.of(), null, null,
                false, List.of(), List.of(), Map.of(), null);
    }

    private List<Statement.CTE> with() {
        final var start = position;
        if (keyword("WITH") == null) {
            return null;
        }
        final var recursive = keyword("RECURSIVE") != null;
        final var ctes = separated(this::cte, () -> symbol(","));
        if (ctes == null) {
            return back(start);
        }
        if (!recursive) {
            return ctes;
        }
        // RECURSIVE applies to the whole WITH, so each table is marked for the engine.
        return ctes.stream().map(cte -> new Statement.CTE(cte.name(), cte.columns(), cte.select(), true)).toList();
    }

    private Statement.CTE cte() {
        final var start = position;
        final var name = identifier();
        if (name == null) {
            return null;
        }
        final var columns = names();
        if (keyword("AS") == null) {
            return back(start);
        }
        // MATERIALIZED and NOT MATERIALIZED are hints: the engine holds the result of a CTE read more than once
        // either way.
        final var hint = position;
        keyword("NOT");
        if (keyword("MATERIALIZED") == null) {
            position = hint;
        }
        final var select = enclosed(this::nested);
        if (select == null) {
            return back(start);
        }
        return new Statement.CTE(name, columns == null ? List.of() : columns, select, false);
    }

    /**
     * A query inside parentheses: a SELECT, which may start with a WITH of its own.
     */
    private Select nested() {
        final var start = position;
        final var ctes = with();
        final var select = select();
        if (select == null) {
            return back(start);
        }
        return ctes == null ? select : select.scoped(ctes);
    }

    /**
     * A SELECT core: no ORDER BY, LIMIT or set operation, the operand of a set-operation chain.
     */
    private Select core() {
        final var start = position;
        if (keyword("SELECT") == null) {
            return null;
        }
        // `ALL`, the default, `DISTINCT` or `DISTINCT ON (a, b)`.
        final var distinct = keyword("ALL") == null && keyword("DISTINCT") != null;
        final var on = distinct ? distinctOn() : null;
        final var items = items();
        if (items == null) {
            return back(start);
        }
        var from = from();
        // USING SAMPLE samples what FROM gives, before WHERE.
        final var sample = sample();
        if (sample != null) {
            if (from == null || from.size() != 1) {
                throw new Abort("USING SAMPLE takes one FROM item; join the tables first");
            }
            from = List.of(new Relation.Sampled(from.getFirst(), sample));
        }
        final var where = where();
        final var groups = groups();
        final var having = having();
        final var windows = windows();
        final var qualify = clause("QUALIFY");
        return new Select(distinct, items, from == null ? List.of() : from, where,
                groups == null ? List.of() : groups, having, List.of(), null, null, false, List.of(), List.of(),
                windows == null ? Map.of() : windows, qualify, on == null ? List.of() : on);
    }

    /**
     * The keys of {@code ON (a, b)} after DISTINCT, null when not written.
     */
    private List<Expression> distinctOn() {
        final var start = position;
        if (keyword("ON") == null || symbol("(") == null) {
            return back(start);
        }
        final var keys = separated(this::expression, () -> symbol(","));
        if (keys == null || symbol(")") == null) {
            return back(start);
        }
        return keys;
    }

    /**
     * {@code WINDOW name AS (spec), ...}, by upper-case name. A name defined twice is refused.
     */
    private Map<String, Expression.Window> windows() {
        final var start = position;
        if (keyword("WINDOW") == null) {
            return null;
        }
        final var windows = new HashMap<String, Expression.Window>();
        do {
            final var name = identifier();
            final var spec = name == null || keyword("AS") == null ? null : spec();
            if (spec == null) {
                return back(start);
            }
            final var upper = name.toUpperCase(Locale.ROOT);
            if (windows.containsKey(upper)) {
                throw new Abort("Window " + name + " is defined twice");
            }
            windows.put(upper, spec);
        } while (symbol(",") != null);
        return windows;
    }

    /**
     * A set-operation chain of operands, with an ORDER BY and LIMIT over the whole result. An operand may be a
     * parenthesized query. A parenthesized query alone is itself; a parenthesized first operand with anything after it
     * is read as {@code SELECT * FROM (query) unnamed_subquery}, so the operations after it do not regroup it:
     * {@code (A UNION B) INTERSECT C} is not {@code A UNION (B INTERSECT C)}.
     */
    Select select() {
        final var start = position;
        final var first = operand();
        if (first == null) {
            return null;
        }
        final var parenthesized = text.charAt(skipped(start)) == '(';
        // Parsed once: what follows decides how the first operand is read, and parsing it twice per level would
        // double a right-nested chain's cost at each level.
        final var operations = new ArrayList<Statement.Operation>();
        for (var operation = operation(); operation != null; operation = operation()) {
            operations.add(operation);
        }
        final var orders = orders();
        final var limits = limit();
        if (operations.isEmpty() && orders == null && limits == null) {
            return first;
        }
        final var core = parenthesized
                ? new Select(false, List.of(new Statement.Item(new Expression.Star(), null)),
                        List.of(new Relation.Derived(first, UNNAMED, List.of(), false)), null, List.of(), null,
                        List.of(),
                        null, null, false, List.of(), List.of(), Map.of(), null)
                : first;
        return new Select(core.distinct(), core.items(), core.from(), core.where(), core.groups(), core.having(),
                orders == null ? List.of() : orders, limits == null ? null : limits.limit(),
                limits == null ? null : limits.offset(), limits != null && limits.percent(), operations,
                List.of(), core.windows(), core.qualify(), core.distinctOn());
    }

    /**
     * A set operation's operand: a parenthesized query, or a SELECT core, tried last so its failure is reported.
     */
    private Select operand() {
        final var enclosed = enclosed(this::nested);
        return enclosed != null ? enclosed : core();
    }

    /**
     * The offset of the first character at or after {@code offset} that is not whitespace.
     */
    private int skipped(final int offset) {
        var at = offset;
        while (at < text.length() && blank(text.charAt(at))) {
            at++;
        }
        return at;
    }

    /**
     * The SELECT list: {@code *}, {@code q.*} and expressions in any mix, and a trailing comma, as DuckDB allows
     * ({@code SELECT a, b, FROM t}).
     */
    private List<Statement.Item> items() {
        final var items = separated(this::item, () -> symbol(","));
        if (items != null) {
            symbol(",");
        }
        return items;
    }

    private Statement.Item item() {
        // A star is a SELECT item, never an expression, tried first: `SELECT * + 1` and `SELECT t.* + 1` fail after it,
        // and a star item takes no alias. COLUMNS(...) is one too, and so is a star with EXCLUDE or REPLACE.
        final var columns = columns();
        if (columns != null) {
            return new Statement.Item(columns, null);
        }
        final var star = symbol("*") != null ? new Expression.Star() : star();
        if (star != null) {
            return new Statement.Item(modified(star), null);
        }
        final var expression = expression();
        if (expression == null) {
            return null;
        }
        // The alias may come without AS, as the standard, DuckDB and PostgreSQL take it; after AS any word is a name,
        // a keyword included (`1 AS order`).
        final var mark = position;
        final var alias = keyword("AS") != null ? first(this::identifier, () -> trimmed(this::unquoted)) : bare();
        if (alias != null) {
            return new Statement.Item(expression, alias);
        }
        position = mark;
        return new Statement.Item(expression, null);
    }

    private List<Relation> from() {
        final var start = position;
        if (keyword("FROM") == null) {
            return null;
        }
        final var relations = separated(this::relation, () -> symbol(","));
        return relations == null ? back(start) : relations;
    }

    /**
     * One table followed by any joins.
     */
    private Relation relation() {
        final var left = table();
        if (left == null) {
            return null;
        }
        final var joins = new ArrayList<Relation.Join>();
        for (var join = join(); join != null; join = join()) {
            joins.add(join);
        }
        return joins.isEmpty() ? left : new Relation.Joined(left, joins);
    }

    /**
     * A table: a path, a name, a parenthesized VALUES, a subquery, VALUES or a parenthesized join
     * tree, and a {@code TABLESAMPLE} after it.
     */
    private Relation table() {
        tick();
        final var table = first(this::file, this::lateral, this::function, this::name, this::enclosure, this::derived,
                this::values,
                () -> enclosed(this::relation));
        if (table == null) {
            return null;
        }
        final var percent = tablesample();
        return percent == null ? table : new Relation.Sampled(table, percent);
    }

    /**
     * {@code TABLESAMPLE (n PERCENT)}, {@code TABLESAMPLE n%} or {@code TABLESAMPLE n PERCENT}.
     */
    private Double tablesample() {
        final var start = position;
        if (keyword("TABLESAMPLE") == null) {
            return null;
        }
        final var percent = first(() -> enclosed(this::percentage), this::percentage);
        return percent == null ? back(start) : percent;
    }

    /**
     * {@code USING SAMPLE n%} or {@code n PERCENT}.
     */
    private Double sample() {
        final var start = position;
        if (keyword("USING") == null || keyword("SAMPLE") == null) {
            return back(start);
        }
        final var percent = percentage();
        return percent == null ? back(start) : percent;
    }

    /**
     * {@code n%} or {@code n PERCENT}, with an optional {@code (method)} after it that is read and ignored, as a
     * number from 0 to 100.
     */
    private Double percentage() {
        final var start = position;
        final var number = numeric();
        if (number == null || first(() -> symbol("%"), () -> keyword("PERCENT")) == null) {
            return back(start);
        }
        final var mark = position;
        if (symbol("(") == null || identifier() == null || symbol(")") == null) {
            position = mark;
        }
        final var value = switch (number) {
            case Expression.Literal(Number literal) -> literal.doubleValue();
            case Expression.Cast(Expression.Literal(String text), var _, var _) -> Double.parseDouble(text);
            default -> throw new Abort("a sample takes a number");
        };
        if (value < 0 || value > 100) {
            throw new Abort("A sample percentage is between 0 and 100, not " + Doubles.text(value));
        }
        return value;
    }

    /**
     * An alias after AS, or without it when it is quoted or no clause word: {@code t SEMI JOIN u} once read
     * {@code SEMI} as t's alias and ran an inner join.
     */
    private Alias suffix() {
        final var start = position;
        final var name = keyword("AS") != null ? identifier() : bare();
        if (name == null) {
            return back(start);
        }
        final var columns = names();
        return new Alias(name, columns == null ? List.of() : columns);
    }

    /**
     * An alias without AS: a name, quoted or no clause word ({@link #CLAUSE}).
     */
    private String bare() {
        final var start = position;
        skip();
        final var quoted = position < text.length() && (text.charAt(position) == '"' || text.charAt(position) == '`');
        final var at = position;
        final var name = identifier();
        if (name == null) {
            return back(start);
        }
        if (!quoted && CLAUSE.contains(name.toUpperCase(Locale.ROOT))) {
            fail(at, "unexpected \"" + name + "\"");
            return back(start);
        }
        return name;
    }

    /**
     * A {@code '...'} or {@code "..."} path: {@code "..."} is read as a path where SQL-92 reads a delimited
     * identifier. A backtick name is a table.
     */
    private Relation file() {
        final var path = path();
        if (path == null) {
            return null;
        }
        final var alias = suffix();
        return new Relation.Named(path, alias == null ? null : alias.name(), true,
                alias == null ? List.of() : alias.columns());
    }

    /**
     * A table's name. A name qualified by {@code main} or {@code memory.main}, in any case, is the table's own name,
     * the one schema DuckDB has by default; any other qualifier is a parse error.
     */
    private Relation name() {
        final var first = identifier();
        if (first == null) {
            return null;
        }
        final var parts = new ArrayList<String>(List.of(first));
        while (true) {
            final var mark = position;
            final var next = symbol(".") == null ? null : identifier();
            if (next == null) {
                position = mark;
                break;
            }
            parts.add(next);
        }
        final var prefix = String.join(".", parts.subList(0, parts.size() - 1));
        final var lower = prefix.toLowerCase(Locale.ROOT);
        if (!lower.isEmpty() && !lower.equals("main") && !lower.equals("memory.main")) {
            throw new Abort("Unknown schema " + prefix + ": tables are in main");
        }
        final var alias = suffix();
        return new Relation.Named(parts.getLast(), alias == null ? null : alias.name(), false,
                alias == null ? List.of() : alias.columns());
    }

    /**
     * {@code range(3)}: a table function, any name followed by {@code (}. Its positional arguments are expressions; a
     * named option is {@code name = value} or {@code name := value}, tried first at each position, its name any word
     * ({@code null}, {@code header}). An alias with column names may follow.
     */
    private Relation function() {
        final var start = position;
        final var name = identifier();
        if (name == null || symbol("(") == null) {
            return back(start);
        }
        final var arguments = new ArrayList<Expression>();
        final var options = new LinkedHashMap<String, Expression>();
        // Each value's text for the key: a literal or a list of them by its value, any other by its text.
        final var texts = new ArrayList<String>();
        final var named = new TreeMap<String, String>();
        if (symbol(")") == null) {
            do {
                final var mark = position;
                skip();
                final var word = word();
                final var option = word == null ? null : first(() -> symbol(":="), () -> symbol("="));
                if (option == null) {
                    position = mark;
                }
                skip();
                final var at = position;
                final var value = expression();
                if (value == null) {
                    return back(start);
                }
                final var written = keyed(value, text.substring(at, position));
                if (option == null) {
                    arguments.add(value);
                    texts.add(written);
                } else {
                    final var lower = word.toLowerCase(Locale.ROOT);
                    options.put(lower, value);
                    named.put(lower, written);
                }
            } while (symbol(",") != null);
            if (symbol(")") == null) {
                return back(start);
            }
        }
        named.forEach((option, written) -> texts.add(option + "=" + written));
        final var lower = name.toLowerCase(Locale.ROOT);
        final var key = "\u0001" + lower + "(" + String.join(", ", texts) + ")";
        final var alias = suffix();
        return new Relation.Call(lower, arguments, options, key, alias == null ? null : alias.name(),
                alias == null ? List.of() : alias.columns());
    }

    /**
     * {@code value} as a call's key writes it: a literal, or a list of literals, by its value; any other by
     * {@code written}, its text, trimmed.
     */
    private static String keyed(final Expression value, final String written) {
        final var literal = literal(value);
        return literal != null ? literal : written.trim();
    }

    private static String literal(final Expression value) {
        return switch (value) {
            case Expression.Literal(String string) -> "'" + string.replace("'", "''") + "'";
            case Expression.Literal(var other) -> String.valueOf(other);
            case Expression.Call call when call.name().equals("[]") && call.window() == null -> {
                final var texts = new ArrayList<String>();
                for (final var element : call.arguments()) {
                    final var text = literal(element);
                    if (text == null) {
                        yield null;
                    }
                    texts.add(text);
                }
                yield "[" + String.join(", ", texts) + "]";
            }
            default -> null;
        };
    }

    /**
     * {@code LATERAL (SELECT ...) alias}: a derived table that may read the columns of the FROM entries before it.
     */
    private Relation lateral() {
        final var start = position;
        if (keyword("LATERAL") == null) {
            return null;
        }
        if (!(derived() instanceof Relation.Derived derived)) {
            return back(start);
        }
        return new Relation.Derived(derived.select(), derived.alias(), derived.columns(), true);
    }

    private Relation derived() {
        final var start = position;
        final var select = enclosed(this::nested);
        if (select == null) {
            return null;
        }
        // A derived table without an alias is unnamed_subquery, as DuckDB names it.
        final var alias = suffix();
        return alias == null ? new Relation.Derived(select, UNNAMED, List.of(), false)
                : new Relation.Derived(select, alias.name(), alias.columns(), false);
    }

    private Relation values() {
        final var start = position;
        if (keyword("VALUES") == null) {
            return null;
        }
        final var rows = separated(this::row, () -> symbol(","));
        if (rows == null) {
            return back(start);
        }
        final var alias = suffix();
        return new Relation.Values(rows, alias == null ? null : alias.name(),
                alias == null ? List.of() : alias.columns());
    }

    /**
     * {@code (VALUES ...) v(a, b)}: VALUES in parentheses, its alias outside.
     */
    private Relation enclosure() {
        final var start = position;
        if (symbol("(") == null || keyword("VALUES") == null) {
            return back(start);
        }
        final var rows = separated(this::row, () -> symbol(","));
        if (rows == null || symbol(")") == null) {
            return back(start);
        }
        final var alias = suffix();
        return new Relation.Values(rows, alias == null ? null : alias.name(),
                alias == null ? List.of() : alias.columns());
    }

    /**
     * {@code (expression, ...)}.
     */
    private List<Expression> row() {
        return enclosed(() -> separated(this::expression, () -> symbol(",")));
    }

    /**
     * One join, {@code NATURAL} included, read once at each position, so a chain of CROSS JOINs takes time linear in
     * its length, where reading a join's right side's own joins again for each join before it would double the time
     * with each join.
     */
    private Relation.Join join() {
        final var start = position;
        final var known = joins.get(start);
        if (known != null) {
            position = known.end();
            return known.join();
        }
        final var join = parsed();
        joins.put(start, new Read(join, position));
        return join;
    }

    /**
     * One join. Its right side holds the joins after it when a condition of this join follows them
     * ({@code t JOIN u JOIN v ON .. ON ..}), as PostgreSQL and DuckDB read it; else the joins chain left to right.
     */
    private Relation.Join parsed() {
        final var start = position;
        final var natural = keyword("NATURAL") != null;
        final var type = type();
        if (keyword("JOIN") == null) {
            return back(start);
        }
        if (natural && type == Relation.Join.Type.CROSS) {
            throw new Abort(NATURAL);
        }
        final var table = table();
        if (table == null) {
            return back(start);
        }
        final var mark = position;
        final var nested = new ArrayList<Relation.Join>();
        for (var join = join(); join != null; join = join()) {
            nested.add(join);
        }
        var condition = nested.isEmpty() ? null : first(this::on, this::using);
        if (condition == null) {
            nested.clear();
            position = mark;
            condition = first(this::on, this::using);
        }
        final var right = nested.isEmpty() ? table : new Relation.Joined(table, nested);
        if (natural) {
            // A natural join's condition is the columns the two sides share, so it takes no other.
            if (condition != null) {
                throw new Abort(NATURAL);
            }
            return new Relation.Join(type, right, null, true);
        }
        // Only CROSS JOIN takes no condition, as in PostgreSQL and DuckDB.
        if (condition == null && type != Relation.Join.Type.CROSS) {
            throw new Abort(type.name() + " JOIN needs ON or USING (write CROSS JOIN for every pairing of rows)");
        }
        return new Relation.Join(type, right, condition, false);
    }

    /**
     * A join's type: no keyword is an inner join. ASOF and POSITIONAL are parse errors as soon as read, as the engine
     * has neither join.
     */
    private Relation.Join.Type type() {
        if (keyword("INNER") != null) {
            return Relation.Join.Type.INNER;
        }
        for (final var type : List.of(Relation.Join.Type.LEFT, Relation.Join.Type.RIGHT, Relation.Join.Type.FULL)) {
            if (keyword(type.name()) != null) {
                keyword("OUTER");
                return type;
            }
        }
        for (final var type : List.of(Relation.Join.Type.CROSS, Relation.Join.Type.SEMI, Relation.Join.Type.ANTI)) {
            if (keyword(type.name()) != null) {
                return type;
            }
        }
        for (final var word : List.of("ASOF", "POSITIONAL")) {
            if (keyword(word) != null) {
                throw new Abort(word + " JOIN is not supported");
            }
        }
        return Relation.Join.Type.INNER;
    }

    private Condition on() {
        final var start = position;
        if (keyword("ON") == null) {
            return null;
        }
        final var expression = expression();
        return expression == null ? back(start) : new Condition.On(expression);
    }

    private Condition using() {
        final var start = position;
        if (keyword("USING") == null) {
            return null;
        }
        final var columns = enclosed(() -> separated(this::identifier, () -> symbol(",")));
        return columns == null ? back(start) : new Condition.Using(columns);
    }

    private Expression where() {
        return clause("WHERE");
    }

    private Expression having() {
        return clause("HAVING");
    }

    private Expression clause(final String word) {
        final var start = position;
        if (keyword(word) == null) {
            return null;
        }
        final var expression = expression();
        return expression == null ? back(start) : expression;
    }

    private List<Expression> groups() {
        final var start = position;
        if (keyword("GROUP") == null || keyword("BY") == null) {
            return back(start);
        }
        // `GROUP BY ALL` groups by every SELECT item without an aggregate.
        if (keyword("ALL") != null) {
            return List.of(new Expression.All());
        }
        final var groups = separated(this::grouped, () -> symbol(","));
        return groups == null ? back(start) : groups;
    }

    /**
     * A GROUP BY item: {@code GROUPING SETS (...)}, {@code ROLLUP (...)} or {@code CUBE (...)} as the key lists it
     * stands for, {@code ()}, or an expression.
     */
    private Expression grouped() {
        return first(this::sets, this::rollup, this::empty, this::expression);
    }

    /**
     * {@code GROUPING SETS (set, ...)}, every set of each one in turn.
     */
    private Expression sets() {
        final var start = position;
        if (keyword("GROUPING") == null || keyword("SETS") == null) {
            return back(start);
        }
        final var each = enclosed(() -> separated(this::set, () -> symbol(",")));
        if (each == null) {
            return back(start);
        }
        final var sets = new ArrayList<List<Expression>>();
        each.forEach(grouping -> sets.addAll(grouping.sets()));
        return new Expression.Grouping(sets);
    }

    /**
     * One set of GROUPING SETS: {@code (a, b)}, {@code ()}, a bare key, or a nested ROLLUP or CUBE.
     */
    private Expression.Grouping set() {
        final var keys = keys();
        if (keys != null) {
            return new Expression.Grouping(List.of(keys));
        }
        final var item = grouped();
        if (item == null) {
            return null;
        }
        return item instanceof Expression.Grouping grouping ? grouping
                : new Expression.Grouping(List.of(List.of(item)));
    }

    /**
     * {@code ()}, the one set of no key.
     */
    private Expression empty() {
        final var start = position;
        if (symbol("(") == null || symbol(")") == null) {
            return back(start);
        }
        return new Expression.Grouping(List.of(List.of()));
    }

    /**
     * {@code (a, b)}, one or more keys.
     */
    private List<Expression> keys() {
        return enclosed(() -> separated(this::expression, () -> symbol(",")));
    }

    /**
     * {@code ROLLUP (a, b)}, each one key shorter, down to none, and {@code CUBE (a, b)}, every subset, the largest
     * first: the ROLLUP and CUBE of a GROUP BY item.
     */
    private Expression rollup() {
        final var start = position;
        final var word = first(() -> keyword("ROLLUP"), () -> keyword("CUBE"));
        if (word == null) {
            return null;
        }
        final var keys = keys();
        if (keys == null) {
            return back(start);
        }
        final var sets = new ArrayList<List<Expression>>();
        if (word.equalsIgnoreCase("ROLLUP")) {
            for (var n = keys.size(); n >= 0; n--) {
                sets.add(keys.subList(0, n));
            }
            return new Expression.Grouping(sets);
        }
        // Past the cap the planner refuses the GROUP BY whatever the sets are, so a CUBE of many keys stops there.
        final var count = keys.size() < 63 ? 1L << keys.size() : Long.MAX_VALUE;
        for (var mask = count - 1; mask >= 0 && count - mask <= Expression.Grouping.MOST + 1; mask--) {
            final var subset = new ArrayList<Expression>();
            for (var i = 0; i < keys.size(); i++) {
                if ((mask & 1L << keys.size() - 1 - i) != 0) {
                    subset.add(keys.get(i));
                }
            }
            sets.add(subset);
        }
        return new Expression.Grouping(sets);
    }

    private List<Statement.Order> orders() {
        final var start = position;
        if (keyword("ORDER") == null || keyword("BY") == null) {
            return back(start);
        }
        final var orders = separated(this::order, () -> symbol(","));
        return orders == null ? back(start) : orders;
    }

    /**
     * One ORDER BY item; {@code ORDER BY ALL} orders by every SELECT column, left to right.
     */
    private Statement.Order order() {
        final var expression = keyword("ALL") != null ? new Expression.All() : expression();
        if (expression == null) {
            return null;
        }
        final var direction = first(() -> keyword("ASC"), () -> keyword("DESC"));
        final var ascending = direction == null || direction.equalsIgnoreCase("ASC");
        final var mark = position;
        var first = false;
        if (keyword("NULLS") != null) {
            final var nulls = first(() -> keyword("FIRST"), () -> keyword("LAST"));
            if (nulls == null) {
                position = mark;
            } else {
                first = nulls.equalsIgnoreCase("FIRST");
            }
        }
        return new Statement.Order(expression, ascending, first);
    }

    /**
     * {@code LIMIT n [OFFSET m]}, {@code OFFSET m [LIMIT n | FETCH ...]} or {@code FETCH ...}.
     * Each count is a constant expression the planner reads.
     */
    private Limits limit() {
        final var start = position;
        final var limited = limitPart();
        if (limited != null) {
            return new Limits(limited.count(), offsetPart(), limited.percent());
        }
        final var offset = offsetPart();
        if (offset != null) {
            final var after = first(this::limitPart, this::fetchPart);
            return new Limits(after == null ? null : after.count(), offset, after != null && after.percent());
        }
        final var fetched = fetchPart();
        if (fetched != null) {
            return new Limits(fetched.count(), null, false);
        }
        return back(start);
    }

    /**
     * {@code LIMIT n}, {@code LIMIT n%} (a percentage), {@code LIMIT ALL} and {@code LIMIT NULL} (no limit).
     * The count is an additive expression, so {@code %} after it is the percentage.
     */
    private Count limitPart() {
        final var start = position;
        if (keyword("LIMIT") == null) {
            return null;
        }
        if (keyword("ALL") != null) {
            return new Count(null, false);
        }
        final var count = additive();
        if (count == null) {
            return back(start);
        }
        return new Count(count, symbol("%") != null);
    }

    /**
     * {@code OFFSET n [ROW | ROWS]}.
     */
    private Expression offsetPart() {
        final var start = position;
        if (keyword("OFFSET") == null) {
            return null;
        }
        final var offset = additive();
        if (offset == null) {
            return back(start);
        }
        rows();
        return offset;
    }

    /**
     * {@code FETCH FIRST | NEXT [n] ROW | ROWS ONLY}, one row without n.
     */
    private Count fetchPart() {
        final var start = position;
        if (keyword("FETCH") == null || first(() -> keyword("FIRST"), () -> keyword("NEXT")) == null) {
            return back(start);
        }
        // The count is optional: `ROW` alone is not read as a column.
        final var mark = position;
        var count = additive();
        if (count == null || rows() == null) {
            position = mark;
            count = null;
            if (rows() == null) {
                return back(start);
            }
        }
        if (keyword("ONLY") == null) {
            return back(start);
        }
        return new Count(count == null ? new Expression.Literal(1L) : count, false);
    }

    // ---- Expressions ----

    /**
     * {@code ROWS} or {@code ROW}.
     */
    private String rows() {
        return first(() -> keyword("ROWS"), () -> keyword("ROW"));
    }

    /**
     * Whether a set operator's quantifier is ALL, after reading ALL or DISTINCT if one follows.
     */
    private boolean all() {
        if (keyword("ALL") != null) {
            return true;
        }
        keyword("DISTINCT");
        return false;
    }

    private Statement.Operation operation() {
        final var start = position;
        final Statement.Operation.Type type;
        // ALL after each operator keeps duplicates; DISTINCT, as standard SQL allows, is the bare form.
        if (keyword("UNION") != null) {
            type = all() ? Statement.Operation.Type.UNION_ALL : Statement.Operation.Type.UNION;
        } else if (keyword("INTERSECT") != null) {
            type = all() ? Statement.Operation.Type.INTERSECT_ALL : Statement.Operation.Type.INTERSECT;
        } else if (keyword("EXCEPT") != null) {
            type = all() ? Statement.Operation.Type.EXCEPT_ALL : Statement.Operation.Type.EXCEPT;
        } else {
            return null;
        }
        // `UNION [ALL] BY NAME`, as in DuckDB.
        final var mark = position;
        final var byName = keyword("BY") != null && keyword("NAME") != null;
        if (!byName) {
            position = mark;
        }
        final var operand = operand();
        if (operand == null) {
            return back(start);
        }
        // Refused once the operand is read.
        if (byName && type != Statement.Operation.Type.UNION && type != Statement.Operation.Type.UNION_ALL) {
            throw new Abort("BY NAME is written after UNION or UNION ALL alone");
        }
        return new Statement.Operation(type, operand, byName);
    }

    /**
     * An expression, from {@code OR} down.
     */
    Expression expression() {
        final var start = position;
        final var known = expressions.get(start);
        if (known != null) {
            position = known.end();
            return known.expression();
        }
        final var operands = separated(this::conjunction, () -> keyword("OR"));
        final var expression = operands == null ? null : fold(operands, Binary.Operator.OR);
        expressions.put(start, new Parsed(expression, position));
        return expression;
    }

    private Expression conjunction() {
        final var operands = separated(this::negation, () -> keyword("AND"));
        return operands == null ? null : fold(operands, Binary.Operator.AND);
    }

    /**
     * {@code [NOT] x}, where a NOT directly over an IN or EXISTS is folded into it, so {@code NOT x IN (...)} is
     * {@code x NOT IN (...)}. The NOTs may repeat ({@code NOT NOT x}), each one a level of the tree, as in DuckDB, at
     * most {@link #PREFIXES} of them.
     */
    private Expression negation() {
        final var start = position;
        var count = 0;
        while (keyword("NOT") != null) {
            count++;
        }
        prefixes(count);
        var operand = comparison();
        if (operand == null) {
            return back(start);
        }
        for (var i = 0; i < count; i++) {
            operand = switch (operand) {
                case Expression.In in -> new Expression.In(in.operand(), in.values(), in.select(), !in.negated());
                case Expression.Exists exists -> new Expression.Exists(exists.select(), !exists.negated());
                default -> new Unary(Unary.Operator.NOT, operand);
            };
        }
        return operand;
    }

    /**
     * A comparison, which further comparisons may follow, {@code IS [NOT]} among them, folded left:
     * {@code age IS NULL = false} is {@code (age IS NULL) = false}, as in DuckDB. Two of {@code =}, {@code <>},
     * {@code <} and the like do not chain ({@code 1 < 2 = TRUE}), as in DuckDB and PostgreSQL.
     */
    private Expression comparison() {
        final var left = concat();
        if (left == null) {
            return null;
        }
        var result = first(() -> between(left), () -> in(left), () -> quantified(left), () -> distinct(left),
                () -> postfix(left), () -> like(left), () -> match(left));
        // A quantified comparison is one of the comparisons that do not chain.
        var ordered = result instanceof Expression.Quantified;
        if (result == null) {
            final var start = position;
            final var operator = comparator();
            if (operator == null) {
                return left;
            }
            final var right = concat();
            if (right == null) {
                position = start;
                return left;
            }
            ordered = ORDERING.contains(operator);
            result = new Binary(left, operator, right);
        }
        while (true) {
            final var mark = position;
            final var operator = comparator();
            if (operator == null) {
                return result;
            }
            final var written = text.substring(mark, position).strip();
            final var right = concat();
            if (right == null) {
                position = mark;
                return result;
            }
            if (ORDERING.contains(operator)) {
                if (ordered) {
                    throw new Abort("comparisons do not chain: parenthesize one side of "
                            + (written.equals("==") ? "=" : written));
                }
                ordered = true;
            }
            result = new Binary(result, operator, right);
        }
    }

    /**
     * {@code x IS [NOT] DISTINCT FROM y}, y a {@code concat} expression. A comparison may follow it, as after IS NULL.
     */
    private Expression distinct(final Expression left) {
        final var start = position;
        if (keyword("IS") == null) {
            return null;
        }
        final var negated = keyword("NOT") != null;
        if (keyword("DISTINCT") == null || keyword("FROM") == null) {
            return back(start);
        }
        final var right = concat();
        if (right == null) {
            return back(start);
        }
        return new Binary(left, negated ? Binary.Operator.NOTDISTINCT : Binary.Operator.DISTINCT, right);
    }

    /**
     * The postfix {@code x ISNULL} and {@code x NOTNULL}, which are {@code x IS NULL} and {@code x IS NOT NULL}, as
     * DuckDB and PostgreSQL read them; neither word is an alias without AS there. And {@code x IS [NOT] UNKNOWN}, the
     * same tests.
     */
    private Expression postfix(final Expression left) {
        final var start = position;
        if (keyword("IS") != null) {
            final var negated = keyword("NOT") != null;
            if (keyword("UNKNOWN") != null) {
                return new Binary(left, negated ? Binary.Operator.ISNOT : Binary.Operator.IS,
                        new Expression.Literal(null));
            }
            position = start;
        }
        if (keyword("ISNULL") != null) {
            return new Binary(left, Binary.Operator.IS, new Expression.Literal(null));
        }
        if (keyword("NOTNULL") != null) {
            return new Binary(left, Binary.Operator.ISNOT, new Expression.Literal(null));
        }
        return null;
    }

    /**
     * {@code x [NOT] LIKE p [ESCAPE e]}, {@code [NOT] ILIKE} and the operators {@code ~~}, {@code !~~}, {@code ~~*} and
     * {@code !~~*}. ILIKE is LIKE of the lower case of both sides. With ESCAPE the call is the function
     * {@code LIKE_ESCAPE}, or {@code ILIKE_ESCAPE} of the sides as written (which reads the escape before lowering,
     * as PostgreSQL does), under NOT when negated, as in DuckDB.
     */
    private Expression like(final Expression left) {
        final var start = position;
        final boolean negated;
        final boolean caseless;
        final var not = keyword("NOT") != null;
        if (keyword("LIKE") != null) {
            negated = not;
            caseless = false;
        } else if (keyword("ILIKE") != null) {
            negated = not;
            caseless = true;
        } else {
            position = start;
            if (symbol("!~~*") != null) {
                negated = true;
                caseless = true;
            } else if (symbol("~~*") != null) {
                negated = false;
                caseless = true;
            } else if (symbol("!~~") != null) {
                negated = true;
                caseless = false;
            } else if (symbol("~~") != null) {
                negated = false;
                caseless = false;
            } else {
                return back(start);
            }
        }
        final var pattern = concat();
        if (pattern == null) {
            return back(start);
        }
        final var mark = position;
        Expression escape = null;
        if (keyword("ESCAPE") != null) {
            escape = concat();
            if (escape == null) {
                position = mark;
            }
        }
        if (escape == null) {
            return new Binary(caseless ? lower(left) : left, negated ? Binary.Operator.UNLIKE : Binary.Operator.LIKE,
                    caseless ? lower(pattern) : pattern);
        }
        final var call = new Expression.Call(caseless ? "ILIKE_ESCAPE" : "LIKE_ESCAPE", List.of(left, pattern, escape),
                false, null);
        return negated ? new Expression.Unary(Expression.Unary.Operator.NOT, call) : call;
    }

    /**
     * {@code x [NOT] SIMILAR TO p}, the call {@code REGEXP_FULL_MATCH(x, p)}, a whole match of the regular expression
     * {@code p}, and {@code x [NOT] GLOB p}, the call {@code GLOB(x, p)}, each under NOT when
     * negated, as in DuckDB.
     */
    private Expression match(final Expression left) {
        final var start = position;
        final var negated = keyword("NOT") != null;
        final String name;
        if (both("SIMILAR", "TO")) {
            name = "REGEXP_FULL_MATCH";
        } else if (keyword("GLOB") != null) {
            name = "GLOB";
        } else {
            return back(start);
        }
        final var pattern = concat();
        if (pattern == null) {
            return back(start);
        }
        final var call = new Expression.Call(name, List.of(left, pattern), false, null);
        return negated ? new Expression.Unary(Expression.Unary.Operator.NOT, call) : call;
    }

    /**
     * {@code x [NOT] BETWEEN lo AND hi}: of a column, a literal or a parameter, rewritten as
     * {@code x >= lo AND x <= hi} (or {@code x < lo OR x > hi}), which pruning reads; of anything else, the call
     * {@code BETWEEN(x, lo, hi)} (or {@code NOT BETWEEN}), which reads x once, as a rewrite reading it twice would
     * double the tree at every level of nesting.
     */
    private Expression between(final Expression left) {
        final var start = position;
        final var negated = both("NOT", "BETWEEN");
        if (!negated && keyword("BETWEEN") == null) {
            return null;
        }
        final var low = concat();
        if (low == null || keyword("AND") == null) {
            return back(start);
        }
        final var high = concat();
        if (high == null) {
            return back(start);
        }
        if (!(left instanceof Expression.Column || left instanceof Expression.Literal
                || left instanceof Expression.Parameter)) {
            return new Expression.Call(negated ? "NOT BETWEEN" : "BETWEEN", List.of(left, low, high), false, null);
        }
        return negated
                ? new Binary(new Binary(left, Binary.Operator.LESS, low), Binary.Operator.OR,
                        new Binary(left, Binary.Operator.GREATER, high))
                : new Binary(new Binary(left, Binary.Operator.GREATEREQUAL, low), Binary.Operator.AND,
                        new Binary(left, Binary.Operator.LESSEQUAL, high));
    }

    /**
     * {@code x [NOT] IN (SELECT ...)} or {@code x [NOT] IN (v, ...)}, the subquery tried first.
     */
    private Expression in(final Expression left) {
        final var start = position;
        final var negated = both("NOT", "IN");
        if (!negated && keyword("IN") == null) {
            return null;
        }
        if (symbol("(") == null) {
            return back(start);
        }
        final var open = position;
        final var select = nested();
        if (select != null && symbol(")") != null) {
            return new Expression.In(left, List.of(), select, negated);
        }
        // A query may begin with "(", so a list whose first value is a parenthesized subquery (`a IN ((SELECT b FROM
        // u), 2)`) is read as the list it is.
        position = open;
        final var values = separated(this::expression, () -> symbol(","));
        if (values == null || symbol(")") == null) {
            return back(start);
        }
        return new Expression.In(left, values, null, negated);
    }

    /**
     * {@code x op ANY (SELECT ...)}, {@code x op SOME (...)} or {@code x op ALL (...)}, op one of the comparisons
     * that do not chain.
     */
    private Expression quantified(final Expression left) {
        final var start = position;
        final var operator = comparator();
        if (operator == null || !ORDERING.contains(operator)) {
            return back(start);
        }
        final boolean all;
        if (keyword("ANY") != null || keyword("SOME") != null) {
            all = false;
        } else if (keyword("ALL") != null) {
            all = true;
        } else {
            return back(start);
        }
        final var select = enclosed(this::nested);
        return select == null ? back(start) : new Expression.Quantified(left, operator, all, select);
    }

    /**
     * A comparison operator, without its right operand.
     */
    private Binary.Operator comparator() {
        final var start = position;
        skip();
        final Binary.Operator operator;
        if (match("<=")) {
            operator = Binary.Operator.LESSEQUAL;
        } else if (match(">=")) {
            operator = Binary.Operator.GREATEREQUAL;
        } else if (match("<>") || match("!=")) {
            operator = Binary.Operator.UNEQUAL;
        } else if (match("==")) {
            operator = Binary.Operator.EQUAL;
        } else if (match("<")) {
            operator = Binary.Operator.LESS;
        } else if (match(">")) {
            operator = Binary.Operator.GREATER;
        } else if (match("=")) {
            operator = Binary.Operator.EQUAL;
        } else {
            // The symbols' failures are never the one reported: the keywords after them fail later.
            if (both("NOT", "LIKE")) {
                operator = Binary.Operator.UNLIKE;
            } else if (keyword("LIKE") != null) {
                operator = Binary.Operator.LIKE;
            } else if (both("IS", "NOT")) {
                operator = Binary.Operator.ISNOT;
            } else if (keyword("IS") != null) {
                operator = Binary.Operator.IS;
            } else {
                return back(start);
            }
        }
        skip();
        return operator;
    }

    /**
     * {@code a || b}: text concatenation, binding below {@code +} and {@code -} as in DuckDB and PostgreSQL, and the
     * bitwise {@code &}, {@code |}, {@code <<} and {@code >>}, which bind as {@code ||} does. Each is folded left into
     * a call of the two-argument function of its symbol, a name no identifier can take.
     */
    private Expression concat() {
        var result = additive();
        if (result == null) {
            return null;
        }
        while (true) {
            final var mark = position;
            // `||` is tried before `|`, so a `|` read here is never the first of two.
            final var operator = first(() -> symbol("||"), () -> symbol("<<"), () -> symbol(">>"), () -> symbol("&"),
                    () -> symbol("|"));
            if (operator == null) {
                return result;
            }
            final var right = additive();
            if (right == null) {
                position = mark;
                return result;
            }
            result = new Expression.Call(operator, List.of(result, right), false, null);
        }
    }

    private Expression additive() {
        return chain(this::multiplicative, "+-");
    }

    /**
     * {@code *}, {@code /}, {@code %} and {@code //}, folded left. {@code //} is integer division, the internal
     * function {@code //}.
     */
    private Expression multiplicative() {
        var result = power();
        if (result == null) {
            return null;
        }
        while (true) {
            final var mark = position;
            if (symbol("//") != null) {
                final var right = power();
                if (right == null) {
                    position = mark;
                    return result;
                }
                result = new Expression.Call("//", List.of(result, right), false, null);
                continue;
            }
            final var operator = sign("*/%");
            if (operator == null) {
                return result;
            }
            final var right = power();
            if (right == null) {
                position = mark;
                return result;
            }
            result = new Binary(result, arithmetic(operator), right);
        }
    }

    /**
     * {@code a ^ b} and {@code a ** b}: POWER, binding above {@code *} and below a sign, folded left
     * ({@code 2 ^ 3 ^ 2} is 64), as in DuckDB.
     */
    private Expression power() {
        final var operands = separated(this::unary, () -> first(() -> symbol("^"), () -> symbol("**")));
        if (operands == null) {
            return null;
        }
        var result = operands.getFirst();
        for (final var operand : operands.subList(1, operands.size())) {
            result = new Expression.Call("POWER", List.of(result, operand), false, null);
        }
        return result;
    }

    /**
     * Operands separated by any of {@code operators}, folded left.
     */
    private Expression chain(final Supplier<Expression> operand, final String operators) {
        var result = operand.get();
        if (result == null) {
            return null;
        }
        while (true) {
            final var mark = position;
            final var operator = sign(operators);
            if (operator == null) {
                return result;
            }
            final var right = operand.get();
            if (right == null) {
                position = mark;
                return result;
            }
            result = new Binary(result, arithmetic(operator), right);
        }
    }

    /**
     * One of the single-character {@code operators}, trimmed.
     */
    private Character sign(final String operators) {
        final var start = position;
        skip();
        if (position < text.length() && operators.indexOf(text.charAt(position)) >= 0) {
            final var operator = text.charAt(position++);
            skip();
            return operator;
        }
        fail(position, "\"" + operators.charAt(operators.length() - 1) + "\" expected");
        position = start;
        return null;
    }

    /**
     * {@code [+|-|~]... x}: the signs may repeat ({@code - -1}, {@code -+-2}), each one a level of the tree, as in
     * DuckDB, at most {@link #PREFIXES} of them. {@code ~} is bitwise NOT.
     */
    private Expression unary() {
        final var start = position;
        final var signs = new ArrayList<Character>();
        for (var sign = sign("+-~"); sign != null; sign = sign("+-~")) {
            signs.add(sign);
        }
        prefixes(signs.size());
        var operand = casted();
        if (operand == null) {
            return back(start);
        }
        for (final var sign : signs.reversed()) {
            // `-9223372036854775808` is the int64 minimum.
            operand = sign == '-' && lowest(operand) ? new Expression.Literal(Long.MIN_VALUE)
                    : new Unary(switch (sign) {
                        case '-' -> Unary.Operator.MINUS;
                        case '~' -> Unary.Operator.COMPLEMENT;
                        default -> Unary.Operator.PLUS;
                    }, operand);
        }
        return operand;
    }

    /**
     * {@code x::TYPE}, as many times as written: a CAST binding tighter than a sign, as in DuckDB and PostgreSQL.
     */
    private Expression casted() {
        var operand = indexed();
        if (operand == null) {
            return null;
        }
        while (true) {
            final var mark = position;
            final var type = symbol("::") == null ? null : datatype();
            if (type == null) {
                position = mark;
                return operand;
            }
            operand = new Expression.Cast(operand, type, false);
        }
    }

    /**
     * A primary expression indexed as many times as written, left to right, as in DuckDB: {@code x[i]}, a call of
     * the internal {@code [i]}; {@code x[a:b]} and {@code x[a:b:s]}, either bound and the step omitted, a call of
     * {@code [:]} of the value, the bounds (an omitted one 0 or the greatest BIGINT), the step when written, and
     * whether each bound was omitted; and {@code x.k}, a call of {@code .} of the value and the name, or of
     * {@link Expression#ENCLOSED} when the value is written in parentheses, for its column's name. A slice's colons are two
     * tokens, so {@code x[::2]} (a {@code ::}) is refused, as DuckDB refuses it, and {@code x[: :2]} reads.
     */
    private Expression indexed() {
        var at = position;
        while (at < text.length() && blank(text.charAt(at))) {
            at++;
        }
        var enclosed = at < text.length() && text.charAt(at) == '(';
        var operand = primary();
        if (operand == null) {
            return null;
        }
        while (true) {
            final var mark = position;
            final var index = index(operand);
            if (index != null) {
                operand = index;
                enclosed = false;
                continue;
            }
            position = mark;
            // A number takes no member: `1.e` is the number 1. named e, as in DuckDB.
            if (!(!enclosed && operand instanceof Expression.Literal(var value) && value instanceof Number)
                    && symbol(".") != null) {
                final var name = first(this::identifier, () -> trimmed(this::unquoted));
                if (name != null) {
                    operand = new Expression.Call(enclosed ? Expression.ENCLOSED : Expression.MEMBER, List.of(operand,
                            new Expression.Literal(name)), false, null);
                    enclosed = false;
                    continue;
                }
            }
            position = mark;
            return operand;
        }
    }

    // `[i]`, `[a:b]` or `[a:b:s]` after `operand`, or null.
    private Expression index(final Expression operand) {
        if (symbol("[") == null) {
            return null;
        }
        final var begin = expression();
        if (colon() == null) {
            return begin != null && symbol("]") != null
                    ? new Expression.Call(Expression.ELEMENT, List.of(operand, begin),
                            false, null)
                    : null;
        }
        final var end = expression();
        // `[a:b:]` has no step.
        final var step = colon() == null ? null : expression();
        if (symbol("]") == null) {
            return null;
        }
        final var arguments = new ArrayList<Expression>();
        arguments.add(operand);
        arguments.add(begin == null ? new Expression.Literal(0L) : begin);
        arguments.add(end == null ? new Expression.Literal(Long.MAX_VALUE) : end);
        if (step != null) {
            arguments.add(step);
        }
        arguments.add(new Expression.Literal(begin == null));
        arguments.add(new Expression.Literal(end == null));
        return new Expression.Call(Expression.SLICE, arguments, false, null);
    }

    // A slice's `:`, never the first of a `::`.
    private String colon() {
        final var mark = position;
        skip();
        if (text.startsWith("::", position)) {
            position = mark;
            return null;
        }
        return symbol(":");
    }

    private Expression primary() {
        tick();
        // Neither `*` nor `t.*` is an expression (see item()): the column takes `t` and leaves `.*`.
        return first(this::literal, this::bracketed, this::braced, this::mapped, this::parameter, this::extract,
                this::current, this::trim, this::substring,
                this::locate, this::call, this::branches, this::cast, this::exists, this::column, this::subquery,
                this::parenthesized);
    }

    /**
     * {@code [a, b, ...]}, a LIST: a call of the internal function {@code []} of the elements, a comma allowed after
     * the last.
     */
    private Expression bracketed() {
        final var start = position;
        if (symbol("[") == null) {
            return null;
        }
        final var elements = new ArrayList<Expression>();
        while (symbol("]") == null) {
            final var element = expression();
            if (element == null) {
                return back(start);
            }
            elements.add(element);
            if (symbol(",") == null) {
                if (symbol("]") == null) {
                    return back(start);
                }
                break;
            }
        }
        return new Expression.Call("[]", elements, false, null);
    }

    /**
     * {@code {'k': v, ...}}, a STRUCT of one member at least, each key a string or a name: a call of the internal
     * function {@code {}} of each key, as a string literal, and value in turn, a comma allowed after the last.
     */
    private Expression braced() {
        final var start = position;
        if (symbol("{") == null || symbol("}") != null) {
            return back(start);
        }
        final var members = new ArrayList<Expression>();
        while (true) {
            var key = trimmed(() -> quoted('\''));
            if (key == null) {
                key = identifier();
            }
            final var value = key == null || symbol(":") == null ? null : expression();
            if (value == null) {
                return back(start);
            }
            members.add(new Expression.Literal(key));
            members.add(value);
            if (symbol(",") == null) {
                if (symbol("}") == null) {
                    return back(start);
                }
                break;
            }
            if (symbol("}") != null) {
                break;
            }
        }
        return new Expression.Call("{}", members, false, null);
    }

    /**
     * {@code MAP {k: v, ...}}, a MAP, each key any expression: a call of the internal function {@code MAP {}} of each
     * key and value in turn, a comma allowed after the last.
     */
    private Expression mapped() {
        final var start = position;
        if (keyword("MAP") == null || symbol("{") == null) {
            return back(start);
        }
        final var entries = new ArrayList<Expression>();
        while (symbol("}") == null) {
            final var key = expression();
            final var value = key == null || symbol(":") == null ? null : expression();
            if (value == null) {
                return back(start);
            }
            entries.add(key);
            entries.add(value);
            if (symbol(",") == null) {
                if (symbol("}") == null) {
                    return back(start);
                }
                break;
            }
        }
        return new Expression.Call("MAP {}", entries, false, null);
    }

    /**
     * {@code $1}, {@code $2}, ... or {@code ?}, trimmed: a parameter the statement is executed with. A {@code $0} or
     * a number past int64 ends the parse. Records no failure, as an alternative before the last.
     */
    private Expression parameter() {
        return trimmed(() -> {
            final var start = position;
            if (character('?', false)) {
                return new Expression.Parameter(null, start);
            }
            if (!character('$', false)) {
                return null;
            }
            final var from = position;
            while (position < text.length() && text.charAt(position) >= '0' && text.charAt(position) <= '9') {
                position++;
            }
            if (position == from) {
                return back(start);
            }
            final var digits = new BigInteger(text.substring(from, position));
            // A number past int64 is named in the message.
            if (digits.bitLength() > 63) {
                throw new Abort("A parameter is numbered from $1 to $" + Long.MAX_VALUE + ", not $" + digits);
            }
            if (digits.signum() == 0) {
                throw new Abort("A parameter is numbered from $1, not $0");
            }
            return new Expression.Parameter(digits.longValue(), start);
        });
    }

    /**
     * {@code (x)}, or {@code (a, b, ...)}, a row value.
     */
    private Expression parenthesized() {
        final var values = enclosed(() -> separated(this::expression, () -> symbol(",")));
        if (values == null) {
            return null;
        }
        return values.size() == 1 ? values.getFirst() : new Expression.Row(values);
    }

    private Expression exists() {
        final var start = position;
        final var negated = both("NOT", "EXISTS");
        if (!negated && keyword("EXISTS") == null) {
            return null;
        }
        final var select = enclosed(this::nested);
        return select == null ? back(start) : new Expression.Exists(select, negated);
    }

    private Expression subquery() {
        final var select = enclosed(this::nested);
        return select == null ? null : new Expression.Subquery(select);
    }

    /**
     * A column, and whether its name was quoted; the table's quoting is not kept.
     */
    private Expression column() {
        final var quoted = quoting();
        final var first = identifier();
        if (first == null) {
            return null;
        }
        final var mark = position;
        if (symbol(".") != null) {
            // After the dot any word names a column, a keyword included (`s.select`).
            final var exact = quoting();
            final var second = first(this::identifier, () -> trimmed(this::unquoted));
            if (second != null) {
                return new Expression.Column(first, second, exact);
            }
        }
        position = mark;
        return new Expression.Column(null, first, quoted);
    }

    /**
     * Whether a quoted identifier follows, after any whitespace.
     */
    private boolean quoting() {
        var at = position;
        while (at < text.length() && blank(text.charAt(at))) {
            at++;
        }
        return at < text.length() && (text.charAt(at) == '"' || text.charAt(at) == '`');
    }

    /**
     * {@code COLUMNS('pattern')} or {@code COLUMNS(*)}, a star item.
     */
    private Expression columns() {
        final var start = position;
        if (keyword("COLUMNS") == null || symbol("(") == null) {
            return back(start);
        }
        final var star = symbol("*") != null;
        final var pattern = star ? null : string();
        if (!star && pattern == null || symbol(")") == null) {
            return back(start);
        }
        return new Expression.Columns(null, pattern instanceof Expression.Literal(String value) ? value : null,
                List.of(), List.of());
    }

    /**
     * {@code star} with any {@code EXCLUDE} and {@code REPLACE} after it, as a {@link Expression.Columns} of its
     * table: the modifiers of a star item; {@code star} itself without them.
     */
    private Expression modified(final Expression star) {
        final var exclude = exclude();
        final var replace = replace();
        if (exclude == null && replace == null) {
            return star;
        }
        return new Expression.Columns(star instanceof Expression.QualifiedStar(var table) ? table : null, null,
                exclude == null ? List.of() : exclude, replace == null ? List.of() : replace);
    }

    /**
     * {@code EXCLUDE (a, b)} or {@code EXCLUDE a}.
     */
    private List<String> exclude() {
        final var start = position;
        if (keyword("EXCLUDE") == null) {
            return null;
        }
        final var names = enclosed(() -> separated(this::identifier, () -> symbol(",")));
        if (names != null) {
            return names;
        }
        final var name = identifier();
        return name == null ? back(start) : List.of(name);
    }

    /**
     * {@code REPLACE (expression AS name, ...)}.
     */
    private List<Expression.Columns.Replace> replace() {
        final var start = position;
        if (keyword("REPLACE") == null) {
            return null;
        }
        final var replaced = enclosed(() -> separated(() -> {
            final var mark = position;
            final var expression = expression();
            if (expression == null || keyword("AS") == null) {
                return back(mark);
            }
            final var name = identifier();
            return name == null ? back(mark) : new Expression.Columns.Replace(expression, name);
        }, () -> symbol(",")));
        return replaced == null ? back(start) : replaced;
    }

    /**
     * {@code t.*}: the qualified star, a SELECT item only.
     */
    private Expression star() {
        final var start = position;
        final var table = identifier();
        if (table == null || symbol(".") == null || symbol("*") == null) {
            return back(start);
        }
        return new Expression.QualifiedStar(table);
    }

    /**
     * {@code EXTRACT(part FROM x)}, which is {@code DATE_PART('part', x)}.
     */
    private Expression extract() {
        final var start = position;
        if (keyword("EXTRACT") == null || symbol("(") == null) {
            return back(start);
        }
        var part = trimmed(this::word);
        if (part == null) {
            part = trimmed(() -> quoted('\''));
        }
        if (part == null || keyword("FROM") == null) {
            return back(start);
        }
        final var operand = expression();
        if (operand == null || symbol(")") == null) {
            return back(start);
        }
        return new Expression.Call("DATE_PART", List.of(new Expression.Literal(part), operand), false, null);
    }

    /**
     * {@code TRIM([BOTH | LEADING | TRAILING] [characters] FROM text)}: the {@code Call} TRIM, LTRIM or RTRIM of the
     * text and the characters, of the text alone without them.
     */
    private Expression trim() {
        final var start = position;
        if (keyword("TRIM") == null || symbol("(") == null) {
            return back(start);
        }
        final var name = keyword("BOTH") != null ? "TRIM" : keyword("LEADING") != null ? "LTRIM"
                : keyword("TRAILING") != null ? "RTRIM" : "TRIM";
        final var characters = expression();
        if (keyword("FROM") == null) {
            return back(start);
        }
        final var operand = expression();
        if (operand == null || symbol(")") == null) {
            return back(start);
        }
        return new Expression.Call(name, characters == null ? List.of(operand) : List.of(operand, characters),
                false, null);
    }

    /**
     * {@code SUBSTRING(text FROM start [FOR length])} and {@code SUBSTRING(text FOR length)} (from 1), SUBSTR the
     * same: the {@code Call} SUBSTRING.
     */
    private Expression substring() {
        final var start = position;
        if (first(() -> keyword("SUBSTRING"), () -> keyword("SUBSTR")) == null || symbol("(") == null) {
            return back(start);
        }
        final var operand = expression();
        if (operand == null) {
            return back(start);
        }
        final var arguments = new ArrayList<Expression>(List.of(operand));
        if (keyword("FROM") != null) {
            final var from = expression();
            if (from == null) {
                return back(start);
            }
            arguments.add(from);
            final var mark = position;
            final var length = keyword("FOR") == null ? null : expression();
            if (length == null) {
                position = mark;
            } else {
                arguments.add(length);
            }
        } else {
            final var length = keyword("FOR") == null ? null : expression();
            if (length == null) {
                return back(start);
            }
            arguments.add(new Expression.Literal(1L));
            arguments.add(length);
        }
        if (symbol(")") == null) {
            return back(start);
        }
        return new Expression.Call("SUBSTRING", arguments, false, null);
    }

    /**
     * {@code POSITION(needle IN text)}: the {@code Call} {@code STRPOS(text, needle)}.
     */
    private Expression locate() {
        final var start = position;
        if (keyword("POSITION") == null || symbol("(") == null) {
            return back(start);
        }
        final var needle = concat();
        if (needle == null || keyword("IN") == null) {
            return back(start);
        }
        final var operand = expression();
        if (operand == null || symbol(")") == null) {
            return back(start);
        }
        return new Expression.Call("STRPOS", List.of(operand, needle), false, null);
    }

    /**
     * {@code CURRENT_TIMESTAMP}, {@code CURRENT_DATE} and {@code CURRENT_TIME}, calls without parentheses.
     */
    private Expression current() {
        final var name = first(() -> keyword("CURRENT_TIMESTAMP"), () -> keyword("CURRENT_DATE"),
                () -> keyword("CURRENT_TIME"));
        return name == null ? null : new Expression.Call(name.toUpperCase(Locale.ROOT), List.of(), false, null);
    }

    private Expression call() {
        final var start = position;
        final var name = identifier();
        if (name == null || symbol("(") == null) {
            return back(start);
        }
        final var mark = position;
        final var distinct = keyword("DISTINCT") != null;
        List<Argument> listed = null;
        // `COUNT(t.*)` counts rows, as `COUNT(*)`: either star is read as no argument.
        if (symbol("*") != null || star() != null) {
            listed = List.of();
        } else {
            listed = separated(this::argument, () -> symbol(","));
        }
        if (listed == null) {
            position = mark;
        } else {
            // IGNORE NULLS comes after the arguments.
            final var ignore = position;
            if (keyword("IGNORE") != null && keyword("NULLS") != null) {
                throw new Abort("IGNORE NULLS is not supported");
            }
            position = ignore;
        }
        // An aggregate's ORDER BY inside the call, before the `)`.
        final var orders = orders();
        if (symbol(")") == null) {
            return back(start);
        }
        final var filter = filter();
        final var window = over();
        final var ordering = orders == null ? List.<Statement.Order>of() : orders;
        final var upper = name.toUpperCase(Locale.ROOT);
        if (upper.equals("STRUCT_PACK")) {
            return packed(listed == null ? List.of() : listed);
        }
        // DuckDB's `list_value(...)` is the LIST literal, and `MAP()` the empty MAP literal.
        final var internal = upper.equals("LIST_VALUE") ? "[]" : upper.equals("MAP") && listed == null ? "MAP {}"
                : name;
        if (listed == null) {
            return new Expression.Call(internal, List.of(), false, filter, ordering, window);
        }
        // Another function's argument names are ignored, as in DuckDB.
        var arguments = listed.stream().map(Argument::value).toList();
        if (!arguments.isEmpty() && arguments.getFirst() instanceof Expression.Column column && column.table() == null
                && PARTED.contains(upper)) {
            final var replaced = new ArrayList<Expression>(arguments);
            replaced.set(0, new Expression.Literal(column.name()));
            arguments = replaced;
        }
        return new Expression.Call(internal, arguments, distinct, filter, ordering, window);
    }

    /**
     * A call's argument: its value, and its name when written {@code name := value}, else null.
     */
    private record Argument(String name, Expression value) {
    }

    /**
     * {@code name := value} or {@code value}; or null, with nothing read.
     */
    private Argument argument() {
        final var start = position;
        var name = identifier();
        // A keyword names an argument too (`recursive := true`), as `:=` follows it.
        skip();
        if (name == null && position < text.length() && letter(text.charAt(position))) {
            name = word();
        }
        if (name != null && symbol(":=") != null) {
            final var value = expression();
            return value == null ? back(start) : new Argument(name, value);
        }
        position = start;
        final var value = expression();
        return value == null ? null : new Argument(null, value);
    }

    /**
     * DuckDB's {@code struct_pack(a := x, ...)}: the STRUCT literal {@code {'a': x, ...}}, each argument named.
     */
    private Expression packed(final List<Argument> arguments) {
        if (arguments.isEmpty()) {
            throw new Abort("Can't pack nothing into a struct");
        }
        final var members = new ArrayList<Expression>();
        for (final var argument : arguments) {
            if (argument.name() == null) {
                throw new Abort("Need named argument for struct pack, e.g. STRUCT_PACK(a := b)");
            }
            members.add(new Expression.Literal(argument.name()));
            members.add(argument.value());
        }
        return new Expression.Call("{}", members, false, null);
    }

    /**
     * {@code OVER name} or {@code OVER (spec)}; or null, with nothing read.
     */
    private Expression.Window over() {
        final var start = position;
        if (keyword("OVER") == null) {
            return null;
        }
        final var spec = spec();
        if (spec != null) {
            return spec;
        }
        final var name = identifier();
        return name == null ? back(start) : new Expression.Window(name, List.of(), List.of(), null);
    }

    /**
     * {@code ([name] [PARTITION BY ...] [ORDER BY ...] [frame])}. A GROUPS frame is refused.
     */
    private Expression.Window spec() {
        final var start = position;
        if (symbol("(") == null) {
            return null;
        }
        // A name the spec starts with is never one of its keywords.
        final var named = position;
        var name = identifier();
        if (name != null && Set.of("PARTITION", "ROWS", "RANGE", "GROUPS").contains(name.toUpperCase(Locale.ROOT))) {
            name = null;
            position = named;
        }
        List<Expression> partitions = List.of();
        final var partition = position;
        if (keyword("PARTITION") != null && keyword("BY") != null) {
            final var keys = separated(this::expression, () -> symbol(","));
            if (keys == null) {
                position = partition;
            } else {
                partitions = keys;
            }
        } else {
            position = partition;
        }
        final var orders = orders();
        var frame = frame();
        if (frame == null) {
            final var groups = position;
            if (keyword("GROUPS") != null) {
                throw new Abort("A GROUPS window frame is not supported");
            }
            position = groups;
        }
        if (symbol(")") == null) {
            return back(start);
        }
        return new Expression.Window(name, partitions, orders == null ? List.of() : orders, frame);
    }

    /**
     * {@code ROWS|RANGE bound} or {@code ROWS|RANGE BETWEEN bound AND bound}, a single bound ending at the current
     * row. EXCLUDE is refused.
     */
    private Expression.Frame frame() {
        final var start = position;
        final var unit = first(() -> keyword("ROWS"), () -> keyword("RANGE"));
        if (unit == null) {
            return null;
        }
        Expression.Bound low = null;
        Expression.Bound high = null;
        final var between = position;
        if (keyword("BETWEEN") != null) {
            low = bound();
            high = low == null || keyword("AND") == null ? null : bound();
        }
        if (high == null) {
            position = between;
            low = bound();
            high = new Expression.Bound(Expression.Bound.Kind.CURRENT, null);
        }
        if (low == null) {
            return back(start);
        }
        final var exclude = position;
        if (keyword("EXCLUDE") != null) {
            throw new Abort("EXCLUDE in a window frame is not supported");
        }
        position = exclude;
        return new Expression.Frame(unit.equalsIgnoreCase("ROWS"), low, high);
    }

    /**
     * One frame bound; or null, with nothing read.
     */
    private Expression.Bound bound() {
        final var start = position;
        if (keyword("UNBOUNDED") != null) {
            if (keyword("PRECEDING") != null) {
                return new Expression.Bound(Expression.Bound.Kind.UNBOUNDED_PRECEDING, null);
            }
            if (keyword("FOLLOWING") != null) {
                return new Expression.Bound(Expression.Bound.Kind.UNBOUNDED_FOLLOWING, null);
            }
            position = start;
        }
        if (keyword("CURRENT") != null) {
            if (keyword("ROW") != null) {
                return new Expression.Bound(Expression.Bound.Kind.CURRENT, null);
            }
            position = start;
        }
        final var offset = additive();
        if (offset == null) {
            return back(start);
        }
        final var side = first(() -> keyword("PRECEDING"), () -> keyword("FOLLOWING"));
        if (side == null) {
            return back(start);
        }
        return new Expression.Bound(side.equalsIgnoreCase("PRECEDING") ? Expression.Bound.Kind.PRECEDING
                : Expression.Bound.Kind.FOLLOWING, offset);
    }

    /**
     * A call's {@code FILTER (WHERE condition)}; or null, with nothing read.
     */
    private Expression filter() {
        final var start = position;
        if (keyword("FILTER") == null || symbol("(") == null || keyword("WHERE") == null) {
            return back(start);
        }
        final var condition = expression();
        if (condition == null || symbol(")") == null) {
            return back(start);
        }
        return condition;
    }

    private Expression branches() {
        final var start = position;
        if (keyword("CASE") == null) {
            return null;
        }
        final var operand = expression();
        final var whens = new ArrayList<Expression.Case.When>();
        for (var when = when(); when != null; when = when()) {
            whens.add(when);
        }
        if (whens.isEmpty()) {
            return back(start);
        }
        final var otherwise = clause("ELSE");
        if (keyword("END") == null) {
            return back(start);
        }
        return new Expression.Case(operand, whens, otherwise);
    }

    private Expression.Case.When when() {
        final var start = position;
        if (keyword("WHEN") == null) {
            return null;
        }
        final var condition = expression();
        if (condition == null || keyword("THEN") == null) {
            return back(start);
        }
        final var result = expression();
        return result == null ? back(start) : new Expression.Case.When(condition, result);
    }

    /**
     * {@code CAST(x AS type)}, or {@code TRY_CAST}, giving NULL for a value that does not convert.
     */
    private Expression cast() {
        final var start = position;
        final var lenient = keyword("TRY_CAST") != null;
        if (!lenient && keyword("CAST") == null || symbol("(") == null) {
            return back(start);
        }
        final var operand = expression();
        if (operand == null || keyword("AS") == null) {
            return back(start);
        }
        final var type = datatype();
        if (type == null || symbol(")") == null) {
            return back(start);
        }
        return new Expression.Cast(operand, type, lenient);
    }

    /**
     * A {@code CAST} or column type as written: a scalar type ({@link #scalar}), {@code STRUCT(name type, ...)},
     * {@code MAP(type, type)} or {@code LIST(type)}, nested, then any number of {@code []}, each a LIST of the type
     * before it. A member name is written bare when it is a plain name, else in double quotes.
     */
    private String datatype() {
        var type = structure();
        if (type == null) {
            type = mapping();
        }
        if (type == null) {
            type = listing();
        }
        if (type == null) {
            type = scalar();
        }
        if (type == null) {
            return null;
        }
        while (true) {
            final var mark = position;
            if (symbol("[") == null || symbol("]") == null) {
                position = mark;
                return type;
            }
            type += "[]";
        }
    }

    /**
     * {@code STRUCT(name type, ...)}, one member at least.
     */
    private String structure() {
        final var start = position;
        if (keyword("STRUCT") == null || symbol("(") == null) {
            position = start;
            return null;
        }
        final var members = new ArrayList<String>();
        do {
            final var name = identifier();
            final var type = name == null ? null : datatype();
            if (type == null) {
                position = start;
                return null;
            }
            members.add((name.matches("[A-Za-z_][A-Za-z0-9_]*") ? name : "\"" + name.replace("\"", "\"\"") + "\"") + " "
                    + type);
        } while (symbol(",") != null);
        if (symbol(")") == null) {
            position = start;
            return null;
        }
        return "STRUCT(" + String.join(", ", members) + ")";
    }

    /**
     * {@code MAP(key, value)}.
     */
    private String mapping() {
        final var start = position;
        if (keyword("MAP") == null || symbol("(") == null) {
            position = start;
            return null;
        }
        final var key = datatype();
        final var value = key == null || symbol(",") == null ? null : datatype();
        if (value == null || symbol(")") == null) {
            position = start;
            return null;
        }
        return "MAP(" + key + ", " + value + ")";
    }

    /**
     * {@code LIST(type)}, which is {@code type[]}.
     */
    private String listing() {
        final var start = position;
        if (keyword("LIST") == null || symbol("(") == null) {
            position = start;
            return null;
        }
        final var element = datatype();
        if (element == null || symbol(")") == null) {
            position = start;
            return null;
        }
        return "LIST(" + element + ")";
    }

    /**
     * A scalar type with its optional {@code (p[,s])}, the name as written.
     */
    private String scalar() {
        String name = null;
        for (final var type : TYPES) {
            name = keyword(type);
            if (name != null) {
                break;
            }
        }
        if (name == null) {
            return null;
        }
        final var mark = position;
        if (symbol("(") != null) {
            final var precision = integer();
            if (precision != null) {
                final var comma = position;
                Long scale = null;
                if (symbol(",") != null) {
                    scale = integer();
                    if (scale == null) {
                        position = comma;
                    }
                }
                if (symbol(")") != null) {
                    return scale == null ? name + "(" + precision + ")" : name + "(" + precision + "," + scale + ")";
                }
            }
        }
        position = mark;
        return name;
    }

    private Expression literal() {
        return first(this::nothing, this::truth, this::interval, this::temporal, this::numeric, this::string);
    }

    // ---- Literals ----

    /**
     * A string, trimmed: an {@code E'...'} string with backslash escapes, a {@code $$...$$} or {@code $tag$...$tag$}
     * string taken as written, or {@code '...'} strings separated by whitespace holding a line break, which are one.
     */
    private Expression string() {
        final var value = first(() -> trimmed(this::escapes), () -> trimmed(this::dollars), () -> trimmed(() -> {
            final var head = quoted('\'');
            if (head == null) {
                return null;
            }
            final var out = new StringBuilder(head);
            while (true) {
                final var mark = position;
                final var next = breaking() ? quoted('\'') : null;
                if (next == null) {
                    position = mark;
                    return out.toString();
                }
                out.append(next);
            }
        }));
        return value == null ? null : new Expression.Literal(value);
    }

    /**
     * Whitespace holding a line break, consumed when it is there. Records no failure.
     */
    private boolean breaking() {
        final var start = position;
        while (position < text.length() && " \t\r".indexOf(text.charAt(position)) >= 0) {
            position++;
        }
        if (position >= text.length() || text.charAt(position) != '\n') {
            position = start;
            return false;
        }
        position++;
        skip();
        return true;
    }

    /**
     * {@code $tag$...$tag$}, the tag empty or ASCII letters and underscores, its text up to the tag again.
     * Untrimmed.
     */
    private String dollars() {
        final var start = position;
        if (character('$') == null) {
            return null;
        }
        while (position < text.length() && (letter(text.charAt(position)) || text.charAt(position) == '_')) {
            position++;
        }
        if (character('$') == null) {
            return back(start);
        }
        final var tag = text.substring(start, position);
        final var end = text.indexOf(tag, position);
        if (end < 0) {
            fail(position, tag + " closing " + tag + " expected");
            return back(start);
        }
        final var value = text.substring(position, end);
        position = end + tag.length();
        return value;
    }

    /**
     * {@code E'...'}: {@code \n \r \t \b \f}, {@code \xHH} (hex), {@code \NNN} (octal) and {@code ''}, and a
     * backslash before any other character stands for that character. Untrimmed.
     */
    private String escapes() {
        final var start = position;
        if (position >= text.length() || (text.charAt(position) != 'E' && text.charAt(position) != 'e')) {
            fail(position, "any of \"Ee\" expected");
            return null;
        }
        position++;
        if (character('\'') == null) {
            return back(start);
        }
        final var from = position;
        while (position < text.length()) {
            final var c = text.charAt(position);
            if (text.startsWith("''", position)) {
                position += 2;
            } else if (c == '\\' && position + 1 < text.length()) {
                position += 2;
            } else if (c != '\'') {
                position++;
            } else {
                break;
            }
        }
        final var body = text.substring(from, position);
        if (character('\'') == null) {
            return back(start);
        }
        return unescaped(body);
    }

    private Expression nothing() {
        return keyword("NULL") == null ? null : new Expression.Literal(null);
    }

    private Expression truth() {
        final var value = first(() -> keyword("TRUE"), () -> keyword("FALSE"));
        return value == null ? null : new Expression.Literal(value.equalsIgnoreCase("TRUE"));
    }

    /**
     * {@code INTERVAL '3 days'}, {@code INTERVAL 3 DAY} and {@code INTERVAL '3' DAY}, checked here.
     */
    private Expression interval() {
        final var start = position;
        if (keyword("INTERVAL") == null) {
            return null;
        }
        var raw = trimmed(() -> quoted('\''));
        if (raw == null) {
            raw = trimmed(this::count);
        }
        if (raw == null) {
            return back(start);
        }
        String unit = null;
        for (final var name : UNITS) {
            unit = first(() -> keyword(name + "S"), () -> keyword(name));
            if (unit != null) {
                break;
            }
        }
        final var value = strip(raw);
        final Interval interval;
        if (unit == null) {
            interval = Calendar.interval(value).orElse(null);
        } else {
            final var count = parse(value);
            interval = count == null ? null : Calendar.span(count, unit).orElse(null);
        }
        if (interval == null) {
            throw new Abort("Invalid INTERVAL literal '" + value + (unit == null ? "" : " " + unit) + "'");
        }
        return new Expression.Literal(interval);
    }

    /**
     * {@code -?digit+}, untrimmed.
     */
    private String count() {
        final var start = position;
        if (position < text.length() && text.charAt(position) == '-') {
            position++;
        }
        if (digits() == 0) {
            position = start;
            return null;
        }
        return text.substring(start, position);
    }

    /**
     * {@code DATE '...'}, {@code TIMESTAMP '...'} and {@code TIME '...'}: a cast of the text, checked here.
     */
    private Expression temporal() {
        final var start = position;
        final var type = first(() -> keyword("DATE"), () -> keyword("TIMESTAMP"), () -> keyword("TIME"));
        if (type == null) {
            return null;
        }
        final var value = trimmed(() -> quoted('\''));
        if (value == null) {
            return back(start);
        }
        final var upper = type.toUpperCase(Locale.ROOT);
        final var valid = upper.equals("TIME") ? Calendar.clock(value).isPresent()
                : Conversions.parse(value).isPresent();
        if (!valid) {
            throw new Abort("Invalid " + upper + " literal '" + value + "'");
        }
        return new Expression.Cast(new Expression.Literal(value), upper, false);
    }

    private Expression numeric() {
        final var decimal = decimal();
        if (decimal != null) {
            return decimal;
        }
        final var real = trimmed(this::floating);
        if (real != null) {
            return new Expression.Literal(Double.parseDouble(real));
        }
        return integral();
    }

    /**
     * A whole number: an int64 literal within its range; past it an exact {@code DECIMAL(p,0)} of its digits up to 38
     * digits, as DuckDB types such literals. Past 38 digits it stays exact up to {@link #WIDEST}, DuckDB 1.5.5's widest
     * integer, as a {@link BigInteger} literal, and is a double beyond, as in DuckDB. Its digits are
     * {@link #numerals()}, so {@code 1_000_000} is one number.
     */
    private Expression integral() {
        final var written = trimmed(() -> {
            final var start = position;
            return numerals() == 0 ? null : text.substring(start, position);
        });
        if (written == null) {
            return null;
        }
        final var value = written.replace("_", "");
        final var number = new BigInteger(value);
        if (number.bitLength() <= 63) {
            return new Expression.Literal(number.longValue());
        }
        final var digits = value.replaceFirst("^0+", "");
        if (digits.length() > 38) {
            return new Expression.Literal(number.compareTo(WIDEST) <= 0 ? number : Double.parseDouble(value));
        }
        return new Expression.Cast(new Expression.Literal(digits), "DECIMAL(" + digits.length() + ",0)", false);
    }

    /**
     * A number with a point and no exponent, an exact DECIMAL as in DuckDB: {@code 1.50} is {@code DECIMAL(3,2)}.
     * Past 38 digits it is a double. Its digits on either side are {@link #numerals()}.
     */
    private Expression decimal() {
        final var start = position;
        skip();
        final var at = position;
        if (numerals() > 0) {
            if (!character('.', true)) {
                // The second alternative, a point and digits, fails where the first began.
                fail(at, "\".\" expected");
                return back(start);
            }
            numerals();
        } else if (!character('.', true) || numerals() == 0) {
            return back(start);
        }
        final var value = text.substring(at, position).replace("_", "");
        if (position < text.length() && (text.charAt(position) == 'e' || text.charAt(position) == 'E')) {
            fail(position, "success not expected");
            return back(start);
        }
        skip();
        // Precision counts the digits written, leading zeros included (0.000 is DECIMAL(4,3)), as DuckDB does.
        final var point = value.indexOf('.');
        final var scale = value.length() - point - 1;
        final var precision = point + scale;
        if (precision > 38) {
            return new Expression.Literal(Double.parseDouble(value));
        }
        return new Expression.Cast(new Expression.Literal(value),
                "DECIMAL(" + Math.max(precision, 1) + "," + scale + ")", false);
    }

    /**
     * A float: a number with an exponent, its mantissa a point with digits on at least one side, or digits.
     * {@link #decimal()}, tried first, takes a point without an exponent, so {@code 1.5e}
     * reads as {@code 1} and fails at the point. Untrimmed.
     */
    private String floating() {
        final var start = position;
        var fractional = false;
        if (digits() > 0) {
            if (character('.', true)) {
                digits();
                fractional = true;
            } else {
                position = start;
            }
        }
        if (!fractional) {
            if (character('.', true) && digits() > 0) {
                fractional = true;
            } else {
                position = start;
            }
        }
        if (fractional) {
            if (!exponent()) {
                position = start;
                return null;
            }
            return text.substring(start, position);
        }
        if (digits() == 0 || !exponent()) {
            position = start;
            return null;
        }
        return text.substring(start, position);
    }

    /**
     * {@code [eE][+-]?digit+}.
     */
    private boolean exponent() {
        final var start = position;
        if (position >= text.length() || (text.charAt(position) != 'e' && text.charAt(position) != 'E')) {
            fail(position, "any of \"eE\" expected");
            return false;
        }
        position++;
        if (position < text.length() && (text.charAt(position) == '+' || text.charAt(position) == '-')) {
            position++;
        }
        if (digits() == 0) {
            position = start;
            return false;
        }
        return true;
    }

    /**
     * A trimmed run of digits as a long. One past 64 bits ends the parse.
     */
    private Long integer() {
        final var value = trimmed(() -> {
            final var start = position;
            return digits() == 0 ? null : text.substring(start, position);
        });
        if (value == null) {
            return null;
        }
        final var number = new BigInteger(value);
        if (number.bitLength() > 63) {
            throw new Abort("Positive input exceeds the limit of integer");
        }
        return number.longValue();
    }

    /**
     * The digits of a whole or decimal literal at the position, consumed, with one {@code _} allowed between two
     * digits ({@code 1_000_000}), as DuckDB reads them; records the failure when there are
     * none. A {@code _} not between two digits is left unread, so {@code 1__0} is {@code 1} and then a name.
     *
     * @return the number of characters consumed
     */
    private int numerals() {
        final var start = position;
        if (digits() == 0) {
            return 0;
        }
        while (position + 1 < text.length() && text.charAt(position) == '_' && digit(text.charAt(position + 1))) {
            position++;
            digits();
        }
        return position - start;
    }

    /**
     * The digits at the position, consumed; records the failure when there are none.
     */
    private int digits() {
        final var start = position;
        while (position < text.length() && text.charAt(position) >= '0' && text.charAt(position) <= '9') {
            position++;
        }
        if (position == start) {
            fail(position, "digit expected");
        }
        return position - start;
    }

    /**
     * An identifier: a {@code "..."} or backtick-quoted name, never empty, or an unreserved word. Trimmed.
     *
     * @return the name; or null
     */
    String identifier() {
        final var start = position;
        skip();
        var name = delimited('"');
        if (name == null) {
            name = delimited('`');
        }
        if (name == null) {
            final var at = position;
            name = unquoted();
            if (name != null && RESERVED.contains(name.toUpperCase(Locale.ROOT))) {
                fail(at, "unexpected \"" + name + "\"");
                position = at;
                name = null;
            }
        }
        if (name == null) {
            position = start;
            return null;
        }
        skip();
        return name;
    }

    /**
     * A {@code quote}-delimited identifier, untrimmed: never empty, as DuckDB reads it, since
     * the standard's delimited identifier body holds at least one character. {@code ""} is left unread.
     *
     * @param quote the quote character
     * @return the name; or null
     */
    private String delimited(final char quote) {
        final var at = position;
        final var name = quoted(quote);
        if (name != null && name.isEmpty()) {
            fail(at, "a delimited identifier is never empty");
            position = at;
            return null;
        }
        return named(name);
    }

    /**
     * An unquoted name, untrimmed: a Unicode letter or {@code _}, then letters, marks, digits and {@code _}, read by
     * code point ({@code _x}, {@code größe}).
     */
    private String unquoted() {
        final var start = position;
        if (position >= text.length() || !Text.initial(text.codePointAt(position))) {
            fail(position, "letter expected");
            return null;
        }
        position += Character.charCount(text.codePointAt(position));
        while (position < text.length() && Text.part(text.codePointAt(position))) {
            position += Character.charCount(text.codePointAt(position));
        }
        return text.substring(start, position);
    }

    /**
     * An ASCII letter followed by ASCII letters, digits and underscores, untrimmed: an EXTRACT part.
     */
    private String word() {
        final var start = position;
        if (position >= text.length() || !letter(text.charAt(position))) {
            fail(position, "letter expected");
            return null;
        }
        position++;
        while (position < text.length() && wordy(text.charAt(position))) {
            position++;
        }
        return text.substring(start, position);
    }

    /**
     * {@code (name, ...)}, the names of a column list.
     */
    private List<String> names() {
        return enclosed(() -> separated(this::identifier, () -> symbol(",")));
    }

    // ---- Tokens ----

    /**
     * A DML target: a {@code '...'} or {@code "..."} path, or the name of a table registered with the engine.
     */
    private Target target() {
        final var path = path();
        if (path != null) {
            return new Target(path, false);
        }
        final var name = identifier();
        return name == null ? null : new Target(name, true);
    }

    /**
     * A {@code '...'} or {@code "..."} path, trimmed, for a DML target.
     */
    private String path() {
        return named(trimmed(() -> {
            final var single = quoted('\'');
            return single != null ? single : quoted('"');
        }));
    }

    /**
     * {@code name}, a name a query writes (or null), refused when it holds a NUL: every name the planner makes for
     * itself starts with one, so no query can write one of them. DuckDB and PostgreSQL refuse a NUL in a query too.
     */
    private static String named(final String name) {
        if (name != null && name.indexOf('\0') >= 0) {
            throw new Abort("A name cannot hold a NUL character");
        }
        return name;
    }

    /**
     * Text between {@code quote} characters, in which a doubled quote is one quote. Untrimmed.
     *
     * @param quote the quote character
     * @return the text inside; or null
     */
    private String quoted(final char quote) {
        if (position >= text.length() || text.charAt(position) != quote) {
            fail(position, "\"" + quote + "\" expected");
            return null;
        }
        final var start = position;
        final var out = new StringBuilder();
        var i = position + 1;
        while (i < text.length()) {
            final var c = text.charAt(i);
            if (c == quote) {
                if (i + 1 < text.length() && text.charAt(i + 1) == quote) {
                    out.append(quote);
                    i += 2;
                    continue;
                }
                position = i + 1;
                return out.toString();
            }
            out.append(c);
            i++;
        }
        fail(text.length(), "\"" + quote + "\" expected");
        position = start;
        return null;
    }

    /**
     * {@code word} ignoring case, not followed by a letter, digit or underscore, and trimmed. Its value is the text
     * as written.
     *
     * @param word the keyword, in upper case
     * @return the text matched; or null
     */
    private String keyword(final String word) {
        final var start = position;
        skip();
        final var at = position;
        // PetitParser compares the two lowercased, as Java's regionMatches does not: a dotless i is no I.
        final var end = Math.min(text.length(), at + word.length());
        if (!text.substring(at, end).toLowerCase(Locale.ROOT).equals(word.toLowerCase(Locale.ROOT))) {
            fail(at, "\"" + word + "\" (case-insensitive) expected");
            position = start;
            return null;
        }
        final var after = at + word.length();
        // A keyword ends where a name would: a Unicode letter, mark or number continues it into a name.
        if (after < text.length() && Text.part(text.codePointAt(after))) {
            fail(after, "success not expected");
            position = start;
            return null;
        }
        position = after;
        skip();
        return text.substring(at, after);
    }

    /**
     * Whether both keywords follow, in order; the position moves only when they do.
     */
    private boolean both(final String first, final String second) {
        return all(first, second);
    }

    private boolean all(final String... words) {
        final var start = position;
        for (final var word : words) {
            if (keyword(word) == null) {
                position = start;
                return false;
            }
        }
        return true;
    }

    /**
     * {@code symbol} exactly, trimmed.
     *
     * @param symbol the characters
     * @return the symbol; or null
     */
    private String symbol(final String symbol) {
        final var start = position;
        skip();
        if (!match(symbol)) {
            fail(position, "\"" + symbol + "\" expected");
            position = start;
            return null;
        }
        skip();
        return symbol;
    }

    /**
     * Whether {@code symbol} is at the position, consumed when it is; records no failure.
     */
    private boolean match(final String symbol) {
        if (text.startsWith(symbol, position)) {
            position += symbol.length();
            return true;
        }
        return false;
    }

    /**
     * {@code c}, untrimmed.
     */
    private Character character(final char c) {
        return character(c, true) ? c : null;
    }

    private boolean character(final char c, final boolean record) {
        if (position < text.length() && text.charAt(position) == c) {
            position++;
            return true;
        }
        if (record) {
            fail(position, "\"" + c + "\" expected");
        }
        return false;
    }

    /**
     * {@code (value)}, the parentheses trimmed.
     */
    private <T> T enclosed(final Supplier<T> value) {
        final var start = position;
        if (symbol("(") == null) {
            return null;
        }
        final var result = value.get();
        if (result == null || symbol(")") == null) {
            return back(start);
        }
        return result;
    }

    /**
     * {@code value} with the whitespace around it skipped.
     */
    private <T> T trimmed(final Supplier<T> value) {
        final var start = position;
        skip();
        final var result = value.get();
        if (result == null) {
            position = start;
            return null;
        }
        skip();
        return result;
    }

    /**
     * One or more {@code element}s between {@code separator}s: PetitParser's {@code plusSeparated}. A separator not
     * followed by an element is left unread.
     */
    private <T> List<T> separated(final Supplier<T> element, final Supplier<?> separator) {
        final var first = element.get();
        if (first == null) {
            return null;
        }
        final var elements = new ArrayList<T>();
        elements.add(first);
        while (true) {
            final var mark = position;
            if (separator.get() == null) {
                return elements;
            }
            final var next = element.get();
            if (next == null) {
                position = mark;
                return elements;
            }
            elements.add(next);
        }
    }

    /**
     * The first alternative that succeeds, tried in order: PetitParser's ordered choice.
     */
    @SafeVarargs
    private <T> T first(final Supplier<? extends T>... alternatives) {
        for (final var alternative : alternatives) {
            final var result = alternative.get();
            if (result != null) {
                return result;
            }
        }
        return null;
    }

    /**
     * Count one expression or table read: past the budget the parse ends INVALID, and the query's deadline is
     * checked ({@link Deadline#tick}), so a parse under a deadline ends at it.
     */
    private void tick() {
        work++;
        if (work > budget) {
            throw new Abort("SQL takes too much work to parse: more than " + budget + " expressions and tables read");
        }
        if (Deadline.tick() instanceof Err<Void, ErrorDetails>(var error)) {
            throw new Stopped(error);
        }
    }

    private <T> T back(final int start) {
        position = start;
        return null;
    }

    private <T> T fail(final int at, final String message) {
        failed = at;
        reason = message;
        return null;
    }

    private void skip() {
        while (position < text.length() && blank(text.charAt(position))) {
            position++;
        }
    }

    /**
     * A failure raised from inside the grammar, which ends the parse whatever alternatives remain.
     */
    static final class Abort extends RuntimeException {

        private static final long serialVersionUID = 1L;

        private final Kind kind;

        /**
         * A parse error: INVALID.
         */
        Abort(final String message) {
            this(Kind.INVALID, message);
        }

        /**
         * A form read and refused, of {@code kind}.
         */
        Abort(final Kind kind, final String message) {
            super(message, null, false, false);
            this.kind = kind;
        }

        /**
         * The failure's kind: INVALID for a parse error.
         */
        Kind kind() {
            return kind;
        }
    }

    /**
     * The query's deadline passed, or the query was cancelled, during the parse: the parse ends with its details.
     */
    static final class Stopped extends RuntimeException {

        private static final long serialVersionUID = 1L;

        private final transient ErrorDetails details;

        Stopped(final ErrorDetails details) {
            super(details.message(), null, false, false);
            this.details = details;
        }

        ErrorDetails details() {
            return details;
        }
    }

    /**
     * A join read at a position, or null for none, and the position after it. A failure it recorded is not kept: a
     * parse that fails records another after it, which is the one reported.
     */
    private record Read(Relation.Join join, int end) {
    }

    /**
     * An expression read at a position, or null for none, and the position after it; a failure it recorded is not
     * kept, as for {@link Read}.
     */
    private record Parsed(Expression expression, int end) {
    }

    /**
     * One {@code [qualifier.]column} of a MERGE.
     */
    private record Qualified(String qualifier, String column) {
    }

    /**
     * One MERGE {@code ON} equality, both sides kept.
     */
    private record Equality(Qualified left, Qualified right) {
    }

    /**
     * One {@code [target.]column = value} of a MERGE's {@code UPDATE SET}.
     */
    private record Setting(Qualified column, Expression value) {
    }

    /**
     * A MATCHED action: {@code UPDATE SET *}, {@code DELETE}, or assignments.
     */
    private record Action(boolean all, boolean delete, List<Setting> settings) {
    }

    /**
     * One MERGE {@code WHEN} clause. A matched one has its condition (null for none) and action; an unmatched one its
     * {@code INSERT} columns and values, the values null for {@code INSERT *}.
     */
    private record Clause(boolean matched, Expression condition, Action action, List<String> columns,
            List<Expression> values) {
    }

    /**
     * A table's alias and column names.
     */
    private record Alias(String name, List<String> columns) {
    }

    /**
     * A query's limit and offset, either null, and whether the limit is a percentage.
     */
    private record Limits(Expression limit, Expression offset, boolean percent) {
    }

    /**
     * One {@code LIMIT} or {@code FETCH} part: its count, null for none, and whether it is a percentage.
     */
    private record Count(Expression count, boolean percent) {
    }

    /**
     * One COPY option: its upper-case name and its value.
     */
    private record Option(String name, Expression value) {
    }

    /**
     * The table a DML statement changes: a quoted path, or the name of a registered table.
     */
    private record Target(String name, boolean registered) {
    }
}
