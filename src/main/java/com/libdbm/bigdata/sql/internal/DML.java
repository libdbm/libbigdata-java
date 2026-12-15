package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Text;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.Reads;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.scan.internal.Pins;
import com.libdbm.bigdata.scan.internal.Rows;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.expression.PhysicalCastExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalColumnExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.internal.planner.Constants;
import com.libdbm.bigdata.sql.internal.planner.Converter;
import com.libdbm.bigdata.sql.internal.planner.PhysicalPlanBuilder;
import com.libdbm.bigdata.sql.internal.planner.Pruning;
import com.libdbm.bigdata.sql.internal.planner.QueryPlanner;
import com.libdbm.bigdata.sql.internal.planner.Subqueries;
import com.libdbm.bigdata.sql.parser.Expression;
import com.libdbm.bigdata.sql.parser.Relation;
import com.libdbm.bigdata.sql.parser.Statement;

import java.math.BigInteger;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Runs UPDATE, DELETE, INSERT and MERGE against the {@link Mutations} of their target, its SET, WHERE and VALUES
 * expressions compiled with the engine's planner. A target and a MERGE source file are resolved
 * through the engine's sandbox and read and written through its formats; a MERGE source query runs as a SELECT
 * does, under the materialization caps. One instance serves one statement.
 */
public final class DML {

    // The first character of a MERGE source column moved aside for a key.
    private static final String ASIDE = "\u0000";
    // The formats a transaction stages a write to.
    private static final Set<String> LAKES = Set.of("Delta", "Iceberg");

    private final Catalog catalog;
    private final EngineOptions options;
    private final QueryPlanner planner;
    // The answer of each subquery of the statement, run before it, by its node.
    private final Bound bound = new Bound(new IdentityHashMap<>());

    /**
     * The DML of one statement.
     *
     * @param catalog the engine's catalog, which a MERGE source query reads
     * @param options the engine's settings
     */
    public DML(final Catalog catalog, final EngineOptions options) {
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.options = Objects.requireNonNull(options, "options");
        this.planner = new QueryPlanner(catalog, options);
    }

    /**
     * {@code value}, a literal's value, as the type of {@code field} stores it. It accepts
     * a whitelist of widenings rather than every common type, so {@code 9} into a text column is refused naming the
     * column. An integer fits an integer column of its width or wider, and goes into a float or decimal column
     * exactly; a float goes into a float column, refused past a float32 column's range.
     */
    private static Result<Object, ErrorDetails> coerce(final Object value, final DataType expression,
            final Field field) {
        return fitted(value, expression, field).then(stored -> ranged(stored, field));
    }

    /**
     * {@code value} as {@link #coerce} stores it, before the float32 range check.
     */
    private static Result<Object, ErrorDetails> fitted(final Object value, final DataType expression,
            final Field field) {
        if (value == null) {
            return Result.ok(null);
        }
        final var type = field.type();
        final var kind = DataType.of(value);
        // A value of the column's own type is stored (DATE '2024-01-02' into a DATE column).
        if (kind == type || expression == type) {
            return Result.ok(value);
        }
        if (value instanceof Long whole) {
            // The narrowest type of the value: a common type equal to the field's means it fits.
            if (type.integer() && DataType.common(kind, type).filter(type::equals).isPresent()) {
                return Result.ok(value);
            }
            if (type.floating()) {
                return Result.ok(whole.doubleValue());
            }
            if (type == DataType.DECIMAL) {
                return Result.ok(Decimal.of(whole));
            }
        }
        if (value instanceof Double && type.floating()) {
            return Result.ok(value);
        }
        // A decimal goes into a float column at its value, as numeric assignment is in standard SQL.
        if (value instanceof Decimal decimal && type.floating()) {
            return Result.ok(decimal.toDouble());
        }
        return Result.fail(Kind.SCHEMA, "INSERT value " + value + " (" + kind + ") cannot be stored in column \""
                + field.name() + "\" of type " + type);
    }

    /**
     * A decimal result as a {@link Decimal} at the expression's scale, where the column holds it unscaled, so
     * {@code 1.5} is stored as {@code 1.50} in a column of scale 2, never as {@code 0.15}. Any other value as it is.
     */
    private static Object logical(final Object value, final PhysicalExpression expression) {
        return expression.type() == DataType.DECIMAL && value instanceof BigInteger unscaled
                ? new Decimal(unscaled, expression.scale() == null ? 0 : expression.scale()) : value;
    }

    /**
     * The schema a MERGE {@code statement}'s expressions over its {@code target} and {@code source} (whose keys took
     * the target's names by {@code renames}) compile over: the target's columns qualified by its name, then the
     * source's ({@link #sourced}). INVALID when the two have one name.
     */
    private static Result<Schema, ErrorDetails> paired(final Statement.Merge statement, final Schema target,
            final Schema source, final Map<String, String> renames) {
        if (statement.targetName().equals(statement.sourceName())) {
            return Result.fail(Kind.INVALID, "MERGE target and source are both named " + statement.targetName()
                    + "; alias one to tell their columns apart");
        }
        final var fields = new ArrayList<Field>();
        for (final var field : target.fields()) {
            fields.add(field.withQualifier(statement.targetName()));
        }
        fields.addAll(sourced(statement, source, renames).fields());
        return Result.ok(new Schema(fields));
    }

    /**
     * The MERGE source's {@code source} schema qualified by its name, each key under the name the source gives it (it
     * took the target's by {@code renames}).
     */
    private static Schema sourced(final Statement.Merge statement, final Schema source,
            final Map<String, String> renames) {
        final var named = new HashMap<String, String>();
        renames.forEach((from, to) -> named.put(to, from));
        return new Schema(source.fields().stream().map(field -> field.withName(named.getOrDefault(field.name(),
                field.name())).withQualifier(statement.sourceName())).toList());
    }

    /**
     * Matched target {@code rows} beside their {@code matched} source rows, as a batch of {@code schema}.
     */
    private static Batch both(final Table rows, final Schema target, final Table matched, final Schema source,
            final Schema schema) {
        final var columns = new ArrayList<>(ordered(rows, target));
        columns.addAll(ordered(matched, source));
        return new Batch(columns, schema, rows.size());
    }

    /**
     * The columns of {@code rows} in the order of {@code fields}, by name.
     */
    private static List<Column> ordered(final Table rows, final Schema fields) {
        return fields.fields().stream().map(field -> rows.column(rows.schema().index(field.name()))).toList();
    }

    /**
     * Whether {@code condition} is TRUE for each row of {@code rows}: NULL and FALSE are not.
     */
    private static Result<BoolColumn, ErrorDetails> answers(final PhysicalExpression condition, final Batch rows) {
        return condition.mask(rows).then(mask -> {
            final var values = new ArrayList<Boolean>(mask.length());
            for (var i = 0; i < mask.length(); i++) {
                values.add(mask.isTrue(i));
            }
            return BoolColumn.of("where", values, false);
        });
    }

    /**
     * Ok when a value of type {@code source} can be stored in {@code column} of type {@code target}, by the rule INSERT
     * applies. An integer goes into any number column, a decimal into a float column, a float into a float column and a
     * DATE into a TIMESTAMP; any other value of another type (a decimal or float into an integer column, text into a
     * number, a number into text) is INVALID, to be CAST explicitly, where the standard's store assignment, DuckDB and
     * PostgreSQL store it.
     */
    private static Result<Void, ErrorDetails> assignable(final DataType source, final DataType target,
            final String column) {
        if (source == target || source == DataType.NULL || source.integer() && target.numeric()
                || source == DataType.DECIMAL && target.floating() || source.floating() && target.floating()
                || source == DataType.DATE && target == DataType.TIMESTAMP) {
            return Result.ok(null);
        }
        return Result.fail(Kind.INVALID, "SET value of type " + source.label() + " cannot be stored in column \""
                + column + "\" of type " + target.label() + "; CAST it explicitly");
    }

    /**
     * {@code expression}, a value written to {@code field}, cast to the field's shape when it is a list, struct or
     * map, part by part as a CAST casts it; any other as it is.
     */
    private static Result<PhysicalExpression, ErrorDetails> shaped(final PhysicalExpression expression,
            final Field field) {
        return field.type().nested() ? PhysicalCastExpression.of(expression, field.type(), null, null, false,
                field.children()) : Result.ok(expression);
    }

    /**
     * {@code value}, refused when it is a finite number a float32 {@code field} would hold as an infinity, as DuckDB
     * refuses the CAST; an infinity or NaN stays one.
     */
    private static Result<Object, ErrorDetails> ranged(final Object value, final Field field) {
        if (field.type() == DataType.FLOAT32 && value instanceof Number number) {
            final var wide = number.doubleValue();
            if (Double.isFinite(wide) && Float.isInfinite((float) wide)) {
                return Result.fail(Kind.INVALID, "CAST value " + Text.of(wide, Field.of("value", DataType.FLOAT64,
                        true)) + " is out of range for float32");
            }
        }
        return Result.ok(value);
    }

    /**
     * A column of {@code field} from logical {@code values}. A value of a type other than a number or text must be of
     * the column's type, which the core column would hold unchecked. A decimal goes into a float column at its value,
     * as numeric assignment is in standard SQL.
     */
    private static Result<Column, ErrorDetails> store(final Field field, final List<Object> values) {
        final var type = field.type();
        final var fitted = new ArrayList<Object>(values.size());
        for (final var value : values) {
            if (type.floating() && value instanceof Decimal decimal) {
                fitted.add(Malformed.unwrap(ranged(decimal.toDouble(), field)));
                continue;
            }
            Malformed.unwrap(ranged(value, field));
            if (value != null && !type.numeric() && type != DataType.STRING && !type.nested()
                    && !type.type().isInstance(value)) {
                return Result.fail(Kind.INVALID, "Column \"" + field.name() + "\" is " + type + " but the value "
                        + value + " is a " + value.getClass().getSimpleName());
            }
            fitted.add(value);
        }
        return Columns.of(field, fitted);
    }

    /**
     * {@code rows} as the batch a compiled expression evaluates over.
     */
    private static Batch batch(final Table rows) {
        return new Batch(rows.columns(), rows.schema(), rows.size());
    }

    /**
     * The one-row {@code version} result of a DML {@code outcome}: -1 when nothing changed.
     */
    private static Result<Table, ErrorDetails> version(final Result<OptionalLong, ErrorDetails> outcome) {
        return outcome.then(committed -> IntegerColumn.of("version", DataType.INT64,
                List.of(committed.orElse(-1L)), false))
                .then(column -> Table.of("result", List.of(column),
                        new Schema(List.of(Field.of("version", DataType.INT64, false)))));
    }

    /**
     * Run {@code statement}.
     *
     * @param written an INSERT, UPDATE, DELETE or MERGE
     * @return a one-row table whose non-null int64 column {@code version} is the committed version, -1 when nothing
     * changed, or an Err: DENIED for a path outside the sandbox, UNSUPPORTED when no format can write the target,
     * INVALID or SCHEMA for a statement that cannot apply, and the writer's Err
     */
    public Result<Table, ErrorDetails> run(final Statement written) {
        if (written instanceof Statement.Update update && !update.from().isEmpty()) {
            return from(update).then(this::run);
        }
        // A MERGE's qualifiers are named as its tables are before its subqueries run, which are kept by node.
        final var statement = written instanceof Statement.Merge merge ? named(merge) : written;
        final var ran = switch (statement) {
            case Statement.Update update -> subqueries(update.assignments().stream().map(Statement.Assignment::value)
                    .toList(), update.where(), "UPDATE");
            case Statement.Delete delete -> subqueries(List.of(), delete.where(), "DELETE");
            case Statement.Insert insert -> subqueries(insert.rows().stream().flatMap(List::stream).toList(), null,
                    "INSERT");
            case Statement.Merge merge -> subqueries(Stream.of(merge.assignments().stream()
                    .map(Statement.Assignment::value), Stream.ofNullable(merge.condition()),
                    merge.values() == null ? Stream.<Expression>empty() : merge.values().stream())
                    .flatMap(Function.identity()).toList(), null, "MERGE");
            default -> throw new IllegalArgumentException("Not a DML statement: " + statement);
        };
        if (!ran.ok()) {
            return ran.cast();
        }
        return switch (statement) {
            case Statement.Update update -> update(update);
            case Statement.Delete delete -> delete(delete);
            case Statement.Insert insert -> append(insert, "INSERT", true).then(appended -> version(Result.ok(
                    appended.version())));
            case Statement.Merge merge -> merge(merge);
            default -> throw new IllegalArgumentException("Not a DML statement: " + statement);
        };
    }

    /**
     * Append to its table the rows of {@code statement}, an INSERT whose query reads a file, as {@code COPY ... FROM}
     * stands for it: as {@link #run} runs an INSERT, its refusals naming {@code COPY FROM}.
     *
     * @param statement the INSERT
     * @param blind     whether the rows were made without reading the table: false for a file inside it
     * @return the rows appended, or an Err as {@link #run} gives it
     */
    public Result<Long, ErrorDetails> copy(final Statement.Insert statement, final boolean blind) {
        return append(statement, "COPY FROM", blind).map(Appended::count);
    }

    /**
     * What an append did: the version it committed, empty when nothing changed, and the rows it appended.
     */
    private record Appended(OptionalLong version, long count) {
    }

    private Result<Table, ErrorDetails> update(final Statement.Update statement) {
        final var mutations = Malformed.unwrap(mutations("UPDATE", statement.target(), statement.registered()));
        final var fields = Malformed.unwrap(mutations.schema());
        final var filter = Malformed.unwrap(where(statement.where(), fields, "UPDATE"));
        final var set = new LinkedHashMap<String, Mutations.Setter>();
        for (final var assignment : statement.assignments()) {
            final var field = fields.field(assignment.column());
            if (field.isEmpty()) {
                return Result.fail(Kind.INVALID,
                        "UPDATE sets \"" + assignment.column() + "\", which is not a column of "
                                + statement.target());
            }
            final var compute = Malformed.unwrap(values(assignment.value(), assignment.column(), fields,
                    field.get()));
            set.put(assignment.column(), rows -> compute.apply(batch(rows)));
        }
        return version(mutations.update(filter.where(), set, filter.reads()));
    }

    private Result<Table, ErrorDetails> delete(final Statement.Delete statement) {
        final var mutations = Malformed.unwrap(mutations("DELETE", statement.target(), statement.registered()));
        // Without a condition the schema is not needed, so it is not read.
        final var schema = statement.where() == null ? Result.<Schema, ErrorDetails>ok(null) : mutations.schema();
        final var filter = Malformed.unwrap(schema.then(fields -> where(statement.where(), fields, "DELETE")));
        return version(mutations.delete(filter.where(), filter.reads()));
    }

    /**
     * Append literal rows to an existing table. The rows take the table's committed schema whole, never one inferred
     * from the literals: a Delta append compares schemas exactly, so field order, type and nullability must match.
     * With {@link EngineOptions#create}, a path no table format holds is created instead ({@link #created}).
     */
    private Result<Appended, ErrorDetails> append(final Statement.Insert statement, final String verb,
            final boolean blind) {
        if (options.create() && !statement.registered()) {
            final var target = Malformed.unwrap(Sources.resolve(statement.target(), options));
            if (!Malformed.unwrap(options.formats().table(target.storage(), target.location()))) {
                if (catalog.transactional()) {
                    return Result.fail(Kind.UNSUPPORTED, verb + " of the lake table " + statement.target()
                            + " in a transaction is not supported: create it before BEGIN");
                }
                return created(statement, target, verb);
            }
        }
        // A path is named as it resolved; a registered table by its name.
        final var path = Malformed.unwrap(statement.registered() ? Result.<String, ErrorDetails>ok(statement.target())
                : Sources.resolve(statement.target(), options).map(target -> target.location().toString()));
        final var mutations = Malformed.unwrap(mutations(verb, statement.target(), statement.registered()));
        // A Delta write creates a table where there is none, so a mistyped path would make a stray table.
        final var yes = Malformed.unwrap(mutations.exists());
        if (!yes) {
            return Result.fail(Kind.MISSING, verb + " target is not a " + mutations.format() + " table: " + path
                    + " (" + verb + " appends to an existing table; it does not create one)");
        }
        final var schema = Malformed.unwrap(mutations.schema());
        // No column list means the rows are positional over the whole schema.
        final var columns = statement.columns().isEmpty() ? schema.names() : statement.columns();
        for (final var column : columns) {
            if (schema.field(column).isEmpty()) {
                return Result.fail(Kind.SCHEMA, verb + " names column \"" + column + "\", which is not a column of "
                        + path + " (" + String.join(", ", schema.names()) + ")");
            }
        }
        if (new HashSet<>(columns).size() != columns.size()) {
            return Result.fail(Kind.SCHEMA, verb + " names a column more than once: " + columns);
        }
        // The values are constants, evaluated over one row of no columns, so a column reference is an unknown column.
        final var empty = new Schema(List.of());
        final var one = new Batch(List.of(), empty, 1);
        final var rows = new ArrayList<Map<String, Object>>();
        // `INSERT ... SELECT`: the query's rows, positional over the columns, each value stored by the rule a VALUES
        // literal is.
        // A query that opens the target in a transaction reads it, so its append is not blind.
        final var target = statement.registered() ? null : Malformed.unwrap(Sources.resolve(statement.target(),
                options)).location();
        final var pins = Pins.current().orElse(null);
        final var opened = pins == null || target == null ? 0 : pins.opened(target);
        if (statement.query() != null) {
            final var result = Malformed.unwrap(select(statement.query()));
            final var given = result.schema().fields();
            if (given.size() != columns.size()) {
                return Result.fail(Kind.SCHEMA, verb + " supplies " + given.size() + " column(s) for "
                        + columns.size());
            }
            for (var i = 0; i < result.size(); i++) {
                final var values = new HashMap<String, Object>();
                for (var k = 0; k < given.size(); k++) {
                    final var field = given.get(k);
                    final var column = schema.field(columns.get(k)).orElseThrow();
                    final var value = column.type().nested() ? Malformed.unwrap(PhysicalCastExpression.convert(result
                            .column(k).value(i), field, column)) : result.column(k).value(i);
                    final var stored = Malformed.unwrap(coerce(
                            field.type() == DataType.DECIMAL && value instanceof BigInteger unscaled
                                    ? new Decimal(unscaled, field.scale() == null ? 0 : field.scale()) : value,
                            field.type(),
                            schema.field(columns.get(k)).orElseThrow()));
                    values.put(columns.get(k), stored);
                }
                for (final var field : schema.fields()) {
                    values.putIfAbsent(field.name(), null);
                }
                rows.add(values);
            }
        }
        for (final var row : statement.rows()) {
            if (row.size() != columns.size()) {
                return Result.fail(Kind.SCHEMA, verb + " supplies " + row.size() + " value(s) for " + columns.size()
                        + " column(s)");
            }
            final var values = new HashMap<String, Object>();
            for (var i = 0; i < row.size(); i++) {
                final var field = schema.field(columns.get(i)).orElseThrow();
                final var coerced = Malformed.unwrap(planner.compileScalar(row.get(i), empty, bound)
                        .then(compiled -> shaped(compiled, field))
                        .then(expression -> expression.evaluate(one, 0).map(result -> logical(result, expression))
                                .then(result -> coerce(result, expression.type(), field))));
                values.put(field.name(), coerced);
            }
            // Columns the list leaves out are NULL, which a non-nullable field refuses below.
            for (final var field : schema.fields()) {
                values.putIfAbsent(field.name(), null);
            }
            rows.add(values);
        }
        // Building the rows against the table's schema is where a NULL meets a non-nullable column.
        final var table = Table.rows("insert", rows, schema);
        if (!(table instanceof Ok<Table, ErrorDetails>(var built))) {
            return Result.fail(Kind.SCHEMA, verb + " into " + path + ": " + table.error().message());
        }
        return mutations.insert(built, blind && (pins == null || target == null || pins.opened(target) == opened))
                .map(version -> new Appended(version, built.size()));
    }

    /**
     * The table an INSERT creates at {@code target}: its rows as the engine types a query's, a VALUES list read as
     * {@code SELECT * FROM (VALUES ...)}, the columns named by the INSERT's column list, else by the query.
     */
    private Result<Appended, ErrorDetails> created(final Statement.Insert statement, final Sources.Target target,
            final String verb) {
        final var query = statement.query() != null ? statement.query()
                : new Statement.Select(false, List.of(new Statement.Item(new Expression.Star(), null)),
                        List.of(new Relation.Values(statement.rows(), "v", statement.columns())), null, List.of(),
                        null, List.of(), null, null, false, List.of(), List.of(), Map.of(), null);
        final var result = Malformed.unwrap(select(query));
        final var names = result.schema().names();
        final var columns = statement.columns();
        if (statement.query() != null && !columns.isEmpty() && columns.size() != names.size()) {
            return Result.fail(Kind.SCHEMA, verb + " supplies " + names.size() + " column(s) for " + columns.size());
        }
        final var renames = new LinkedHashMap<String, String>();
        if (statement.query() != null && !columns.isEmpty()) {
            for (var i = 0; i < names.size(); i++) {
                renames.put(names.get(i), columns.get(i));
            }
        }
        final var rows = Malformed.unwrap(renames.isEmpty() ? Result.<Table, ErrorDetails>ok(result)
                : result.rename(renames));
        return Sources.create(target, rows, options).map(version -> new Appended(version, rows.size()));
    }

    private Result<Table, ErrorDetails> merge(final Statement.Merge statement) {
        // Qualifiers match in any case, so `t` and `T` would be one name, and the ON keys could not be paired.
        if (!statement.targetName().equals(statement.sourceName())
                && statement.targetName().equalsIgnoreCase(statement.sourceName())) {
            return Result.fail(Kind.INVALID, "MERGE target and source are both named " + statement.targetName()
                    + "; alias one to tell their columns apart");
        }
        final var table = Malformed.unwrap(source(statement));
        // ON t.id = s.key: the source's key takes the target's name, which the writer matches on.
        final var renames = new LinkedHashMap<String, String>();
        for (var i = 0; i < statement.keys().size(); i++) {
            if (!statement.sourceKeys().get(i).equals(statement.keys().get(i))) {
                renames.put(statement.sourceKeys().get(i), statement.keys().get(i));
            }
        }
        for (final var entry : List.copyOf(renames.entrySet())) {
            if (table.schema().field(entry.getKey()).isEmpty()) {
                return Result.fail(Kind.INVALID, "MERGE source has no column " + entry.getKey());
            }
            // A source column the key's new name would hide moves aside, under a name no SQL text writes; an
            // expression still reads it as s.to.
            if (table.schema().field(entry.getValue()).isPresent() && !renames.containsKey(entry.getValue())) {
                renames.put(entry.getValue(), ASIDE + entry.getValue());
            }
        }
        final var source = Malformed
                .unwrap(renames.isEmpty() ? Result.<Table, ErrorDetails>ok(table) : table.rename(renames));
        final var mutations = Malformed.unwrap(mutations("MERGE", statement.target(), statement.registered()));
        // The target's schema, read when an expression compiles over it.
        final var target = Malformed.unwrap(statement.assignments().isEmpty() && statement.condition() == null
                && statement.values() == null ? Result.<Schema, ErrorDetails>ok(null) : mutations.schema());
        Map<String, Mutations.Pair> update = null;
        if (statement.updateAll()) {
            update = new LinkedHashMap<>();
            for (final var field : source.schema().fields()) {
                final var name = field.name();
                if (name.startsWith(ASIDE)) {
                    continue;
                }
                update.put(name, (matched, rows) -> store(matched.schema().field(name).orElseThrow(),
                        Rows.values(rows, name)));
            }
        } else if (!statement.assignments().isEmpty()) {
            final var value = Malformed.unwrap(pairs(statement, target, source.schema(), renames));
            update = value;
        }
        final var holds = Malformed.unwrap(statement.condition() == null ? Result.<Mutations.Pair, ErrorDetails>ok(null)
                : condition(statement, target, source.schema(), renames));
        final var inserts = Malformed
                .unwrap(statement.values() == null ? Result.<Mutations.Inserting, ErrorDetails>ok(null)
                        : inserting(statement, target, source.schema(), renames));
        return version(mutations.merge(source, statement.keys(), update, statement.delete(), statement.insert(),
                holds, inserts));
    }

    /**
     * {@code UPDATE target SET ... FROM source WHERE ...} as the MERGE it is. Each WHERE equality of a target column
     * and a source column is a key, the rest of the WHERE the matched condition, and a bare name the target has is read
     * as the target's; names match in any case. A target row two source rows match is INVALID, as in MERGE.
     */
    private Result<Statement.Merge, ErrorDetails> from(final Statement.Update statement) {
        if (statement.from().size() != 1) {
            return Result.fail(Kind.UNSUPPORTED, "UPDATE ... FROM reads one table; join the sources in a subquery");
        }
        final var relation = statement.from().getFirst();
        final var sourceName = switch (relation) {
            case Relation.Named named when named.alias() != null -> named.alias();
            case Relation.Named named when !named.file() -> named.table();
            case Relation.Named named -> Statement.basename(named.table());
            case Relation.Derived derived -> derived.alias();
            default -> null;
        };
        if (sourceName == null) {
            return Result.fail(Kind.UNSUPPORTED, "UPDATE ... FROM reads a table, a file or a subquery");
        }
        final var targetName = statement.alias() != null ? statement.alias()
                : statement.registered() ? statement.target() : Statement.basename(statement.target());
        final var target = Malformed
                .unwrap(mutations("UPDATE", statement.target(), statement.registered()).then(Mutations::schema));
        final Predicate<Expression.Column> targets = column -> column.table() == null
                ? target.fields().stream().anyMatch(field -> field.name().equalsIgnoreCase(column.name()))
                : column.table().equalsIgnoreCase(targetName);
        final Predicate<Expression.Column> sources = column -> column.table() != null
                && column.table().equalsIgnoreCase(sourceName);
        final var qualify = new Function<Expression, Result<Expression, ErrorDetails>>() {
            @Override
            public Result<Expression, ErrorDetails> apply(final Expression expression) {
                return expression instanceof Expression.Column column && column.table() == null
                        && targets.test(column)
                                ? Result.ok(new Expression.Column(targetName, column.name(), column.quoted()))
                                : Subqueries.rebuild(expression, this);
            }
        };
        final var keys = new ArrayList<String>();
        final var sourceKeys = new ArrayList<String>();
        Expression rest = null;
        final var pending = new ArrayDeque<Expression>();
        if (statement.where() != null) {
            pending.push(statement.where());
        }
        while (!pending.isEmpty()) {
            final var node = pending.pop();
            if (node instanceof Expression.Binary(var left, var operator, var right)
                    && operator == Expression.Binary.Operator.AND) {
                pending.push(right);
                pending.push(left);
            } else if (node instanceof Expression.Binary(Expression.Column a, var operator, Expression.Column b)
                    && operator == Expression.Binary.Operator.EQUAL
                    && (targets.test(a) && sources.test(b) || sources.test(a) && targets.test(b))) {
                final var forward = targets.test(a) && sources.test(b);
                keys.add(forward ? a.name() : b.name());
                sourceKeys.add(forward ? b.name() : a.name());
            } else {
                final var value = Malformed.unwrap(qualify.apply(node));
                rest = rest == null ? value : new Expression.Binary(rest, Expression.Binary.Operator.AND, value);
            }
        }
        if (keys.isEmpty()) {
            return Result.fail(Kind.UNSUPPORTED, "UPDATE ... FROM needs a WHERE equality between a column of the "
                    + "target and a column of " + sourceName);
        }
        final var assignments = new ArrayList<Statement.Assignment>();
        for (final var assignment : statement.assignments()) {
            final var value = Malformed.unwrap(qualify.apply(assignment.value()));
            assignments.add(new Statement.Assignment(assignment.column(), value));
        }
        final var query = new Statement.Select(false, List.of(new Statement.Item(new Expression.Star(), null)),
                List.of(relation), null, List.of(), null, List.of(), null, null, false, List.of(), List.of(), Map.of(),
                null);
        return Result.ok(new Statement.Merge(statement.target(), statement.registered(), null, query, keys,
                sourceKeys, false, false, false, assignments, rest, List.of(), null, targetName, sourceName));
    }

    /**
     * {@code statement} with each column qualified by the target's or the source's name, in any case, qualified by
     * that name as written, so its expressions resolve as names do elsewhere ({@code M.k} for a target {@code m}).
     */
    private static Statement.Merge named(final Statement.Merge statement) {
        final var rename = new Function<Expression, Result<Expression, ErrorDetails>>() {
            @Override
            public Result<Expression, ErrorDetails> apply(final Expression expression) {
                if (expression instanceof Expression.Column(var table, var name, var quoted) && table != null) {
                    if (table.equalsIgnoreCase(statement.targetName())) {
                        return Result.ok(new Expression.Column(statement.targetName(), name, quoted));
                    }
                    if (table.equalsIgnoreCase(statement.sourceName())) {
                        return Result.ok(new Expression.Column(statement.sourceName(), name, quoted));
                    }
                }
                return Subqueries.rebuild(expression, this);
            }
        };
        final var assignments = statement.assignments().stream().map(assignment -> new Statement.Assignment(
                assignment.column(), Malformed.unwrap(rename.apply(assignment.value())))).toList();
        final var condition = statement.condition() == null ? null
                : Malformed.unwrap(rename.apply(statement.condition()));
        final var values = statement.values() == null ? null
                : statement.values().stream().map(value -> Malformed.unwrap(rename.apply(value))).toList();
        return new Statement.Merge(statement.target(), statement.registered(), statement.source(), statement.query(),
                statement.keys(), statement.sourceKeys(), statement.updateAll(), statement.delete(),
                statement.insert(), assignments, condition, statement.columns(), values, statement.targetName(),
                statement.sourceName());
    }

    /**
     * {@code WHEN MATCHED AND condition} of a MERGE as a {@link Mutations.Pair} giving each matched row's answer,
     * compiled over the target's and the source's columns as a SET value is. Only a definite TRUE takes the action.
     */
    private Result<Mutations.Pair, ErrorDetails> condition(final Statement.Merge statement, final Schema target,
            final Schema source, final Map<String, String> renames) {
        final var schema = Malformed.unwrap(paired(statement, target, source, renames));
        final var expression = Malformed.unwrap(planner.compileScalar(statement.condition(), schema, bound));
        final var type = expression.type();
        if (type != DataType.BOOLEAN && type != DataType.NULL) {
            return Result.fail(Kind.INVALID, "A MERGE WHEN MATCHED AND condition must be boolean, not "
                    + type.label());
        }
        return Result.ok((rows, matched) -> answers(expression, both(rows, target, matched, source, schema))
                .map(Column.class::cast));
    }

    /**
     * {@code WHEN NOT MATCHED THEN INSERT [(columns)] VALUES (values)} of a MERGE as the rows of the target each
     * unmatched source row becomes. Each value is compiled over the source's columns, as a
     * SET value is, positional over the target's columns without a column list; a column the list leaves out is
     * NULL.
     */
    private Result<Mutations.Inserting, ErrorDetails> inserting(final Statement.Merge statement,
            final Schema target, final Schema source, final Map<String, String> renames) {
        final var inserted = statement.values();
        final var columns = statement.columns().isEmpty() ? target.names() : statement.columns();
        if (columns.size() != inserted.size()) {
            return Result.fail(Kind.INVALID, "MERGE INSERT gives " + inserted.size() + " value(s) for "
                    + columns.size() + " column(s)");
        }
        final var schema = sourced(statement, source, renames);
        final var computed = new HashMap<String, Function<Batch, Result<Column, ErrorDetails>>>();
        for (var i = 0; i < columns.size(); i++) {
            final var column = columns.get(i);
            final var field = target.field(column);
            if (field.isEmpty()) {
                return Result.fail(Kind.INVALID, "MERGE inserts column \"" + column + "\", which the target lacks");
            }
            if (computed.containsKey(field.get().name())) {
                return Result.fail(Kind.INVALID, "MERGE INSERT names column \"" + column + "\" twice");
            }
            final var compute = Malformed.unwrap(values(inserted.get(i), column, schema, field.get()));
            computed.put(field.get().name(), compute);
        }
        return Result.ok((rows, into) -> {
            final var batch = new Batch(ordered(rows, source), schema, rows.size());
            final var built = new ArrayList<Column>(into.size());
            for (final var field : into.fields()) {
                final var compute = computed.get(field.name());
                final var value = Malformed.unwrap(compute != null ? compute.apply(batch)
                        : Columns.of(field, Collections.nCopies(rows.size(), null)));
                built.add(value);
            }
            return Table.of("rows", built, into);
        });
    }

    /**
     * The rows of {@code query}, a SELECT or a WITH query, run as a SELECT does under the materialization caps.
     */
    private Result<Table, ErrorDetails> select(final Statement query) {
        return new Materializer(catalog, options).held(query);
    }

    /**
     * A MERGE's source: its file read whole, or its query run, under the materialization caps either way, since the
     * writer holds the source whole in a hash.
     */
    private Result<Table, ErrorDetails> source(final Statement.Merge statement) {
        if (statement.source() != null) {
            final var caps = ScanOptions.builder().maxRows(rows()).maxBytes(bytes()).build();
            return Sources.resolve(statement.source(), options).then(target -> Sources.read(target, options, caps));
        }
        return select(statement.query());
    }

    /**
     * The {@link Mutations.Pair} of each {@code SET column = value} of a MERGE on a {@code target} table from a
     * {@code source} whose keys took the target's names by {@code renames}. Each value is
     * compiled once, over the target's columns, qualified by the target's name, and the source's, qualified by its
     * name and under the names the source gives them, and is evaluated over the matched rows and their source rows,
     * as an UPDATE value is.
     */
    private Result<Map<String, Mutations.Pair>, ErrorDetails> pairs(final Statement.Merge statement,
            final Schema target, final Schema source, final Map<String, String> renames) {
        final var schema = Malformed.unwrap(paired(statement, target, source, renames));
        final var pairs = new LinkedHashMap<String, Mutations.Pair>();
        for (final var assignment : statement.assignments()) {
            final var field = target.field(assignment.column());
            if (field.isEmpty()) {
                return Result.fail(Kind.INVALID, "MERGE sets \"" + assignment.column() + "\", which is not a column of "
                        + statement.target());
            }
            final var compute = Malformed.unwrap(values(assignment.value(), assignment.column(), schema, field.get()));
            pairs.put(assignment.column(), (rows, matched) -> compute.apply(both(rows, target, matched, source,
                    schema)));
        }
        return Result.ok(pairs);
    }

    /**
     * The {@link Mutations} of the table at {@code path}, resolved through the sandbox, or of the table registered
     * as {@code path} when {@code registered}. In a transaction, a {@code verb} of a table at a path is refused
     * (UNSUPPORTED) without a transaction log, or when the table is neither Delta nor Iceberg: its write would commit
     * at once, and a ROLLBACK could not take it back.
     */
    private Result<Mutations, ErrorDetails> mutations(final String verb, final String path,
            final boolean registered) {
        if (registered) {
            return registered(path);
        }
        if (catalog.transactional() && options.transactions() == null) {
            return Result.fail(Kind.UNSUPPORTED, verb + " of the lake table " + path + ": a transaction that writes "
                    + "a lake table or a file needs a transaction log; open the engine with one "
                    + "(EngineOptions.transactions)");
        }
        final var made = Sources.resolve(path, options).then(target -> Sources.mutations(target, options));
        if (catalog.transactional() && made instanceof Ok<Mutations, ErrorDetails>(var mutations)
                && !LAKES.contains(mutations.format())) {
            return Result.fail(Kind.UNSUPPORTED, verb + " of the lake table " + path + " in a transaction is not "
                    + "supported yet: it would commit at once, and a ROLLBACK could not take it back");
        }
        return made;
    }

    /**
     * The {@link Mutations} of the table registered as {@code name}, which UPDATE, DELETE, INSERT and MERGE change in
     * memory, registering the result in its place. A registered DataFrame or a view is no table they change, and nor
     * is a name registered from a file or a table and read through it (UNSUPPORTED), whose rows written would be
     * hidden by the file.
     */
    private Result<Mutations, ErrorDetails> registered(final String name) {
        // A name registered from a file or a table is read through its source, which would hide the rows written.
        final var source = catalog.source(name);
        if (source.isPresent()) {
            return Result.fail(Kind.UNSUPPORTED, name + " is registered from " + source.get().path()
                    + ", which DML does not change; write the table by its path instead");
        }
        final var table = catalog.table(name);
        if (table.isPresent()) {
            return Result.ok(new TableMutations(name, table.get(), rows -> catalog.register(name, rows), rows(),
                    bytes()));
        }
        if (catalog.frame(name).isPresent()) {
            return Result.fail(Kind.UNSUPPORTED, name + " is a registered DataFrame, which DML does not change; "
                    + "register a table (registerTable or CREATE TABLE AS) instead");
        }
        if (catalog.view(name).isPresent()) {
            return Result.fail(Kind.UNSUPPORTED, name + " is a view, which DML does not change");
        }
        return Result.fail(Kind.MISSING, "Table not found: " + name);
    }

    /**
     * The most rows a materialized result may hold.
     */
    private long rows() {
        return options.maxMaterializedRows() != null ? options.maxMaterializedRows() : Limits.ROWS;
    }

    /**
     * The most bytes a materialized result may hold.
     */
    private long bytes() {
        return options.maxMaterializedBytes() != null ? options.maxMaterializedBytes() : Limits.BYTES;
    }

    /**
     * Each subquery of {@code expressions} and {@code where}, in a statement {@code name}d, run before the statement,
     * reading every table as it was, and its answer bound by its node in {@link #bound}, where the expressions compile
     * from. A scalar subquery's value is NULL for no row, an EXISTS's whether it has a row,
     * an IN's its values. One that reads the target's columns fails to run alone, so it is UNSUPPORTED.
     */
    private Result<Void, ErrorDetails> subqueries(final List<Expression> expressions, final Expression where,
            final String name) {
        final var found = new ArrayList<Expression>();
        final var stack = new ArrayDeque<Expression>();
        if (where != null) {
            stack.push(where);
        }
        expressions.reversed().forEach(stack::push);
        while (!stack.isEmpty()) {
            final var node = stack.pop();
            switch (node) {
                case Expression.Subquery _,Expression.Exists _,Expression.Quantified _ -> found.add(node);
                case Expression.In in when in.select() != null -> {
                    found.add(node);
                    stack.push(in.operand());
                }
                default -> Subqueries.children(node).reversed().forEach(stack::push);
            }
        }
        for (final var node : found) {
            final var query = switch (node) {
                case Expression.Subquery(var select) -> select;
                case Expression.Exists(var select, var _) -> select;
                case Expression.In in -> in.select();
                default -> null;
            };
            if (query == null) {
                return Result.fail(Kind.UNSUPPORTED, "An ANY or ALL subquery is not supported in " + name);
            }
            final var selected = Malformed.caught(() -> select(query));
            if (!(selected instanceof Ok<Table, ErrorDetails>(var rows))) {
                // An unknown column is how a subquery that reads the target fails.
                final var error = selected.error();
                return error.kind() == Kind.INVALID || error.kind() == Kind.MISSING
                        ? Result.err(new ErrorDetails(Kind.UNSUPPORTED, "A subquery in " + name + " runs before the "
                                + "statement, so it cannot read the target's columns: " + error.message(), error))
                        : selected.cast();
            }
            final var fields = rows.schema().fields();
            if (!(node instanceof Expression.Exists) && fields.size() != 1) {
                return Result.fail(Kind.INVALID, "A subquery in " + name + " returns one column, not "
                        + fields.size());
            }
            if (node instanceof Expression.Exists(var _, var negated)) {
                bound.values().put(node, new LogicalExpression.Literal((rows.size() > 0) != negated,
                        DataType.BOOLEAN));
            } else if (node instanceof Expression.In) {
                final var literals = new ArrayList<LogicalExpression>(rows.size());
                for (var i = 0; i < rows.size(); i++) {
                    literals.add(Constants.literal(rows.column(0).value(i), fields.getFirst()));
                }
                bound.values().put(node, literals);
            } else if (rows.size() > 1) {
                return Result.fail(Kind.INVALID, "A scalar subquery in " + name + " returned more than one row");
            } else {
                bound.values().put(node, Constants.literal(rows.size() == 0 ? null : rows.column(0).value(0),
                        fields.getFirst()));
            }
        }
        return Result.ok(null);
    }

    /**
     * The filter of a WHERE {@code condition} over {@code schema}: only a definite TRUE matches; NULL and FALSE do
     * not. Without a condition every row matches. A condition that is not boolean is INVALID before any row is read.
     * Its {@link Reads} names the columns it reads and the filter it implies, so files can be skipped.
     */
    private Result<Filter, ErrorDetails> where(final Expression condition, final Schema schema,
            final String statement) {
        if (condition == null) {
            return Result.ok(new Filter(rows -> BoolColumn.of("where", Collections.nCopies(rows.size(), true), false),
                    new Reads(Set.of(), null)));
        }
        final var expression = Malformed.unwrap(planner.compileScalar(condition, schema, bound));
        final var type = expression.type();
        if (type != DataType.BOOLEAN && type != DataType.NULL) {
            return Result.fail(Kind.INVALID, "Non-boolean WHERE in " + statement + ": " + type);
        }
        final var references = expression.references();
        final Reads reads;
        if (references.isPresent()) {
            final var builder = new PhysicalPlanBuilder(catalog, options);
            final var implied = Malformed
                    .unwrap(new Converter(bound).convert(condition).map(converted -> Pruning.of(converted, builder)));
            reads = new Reads(references.get().stream().map(PhysicalColumnExpression::name)
                    .collect(Collectors.toSet()), implied.orElse(null));
        } else {
            reads = null;
        }
        return Result.ok(new Filter(rows -> answers(expression, batch(rows)), reads));
    }

    /**
     * The values of {@code SET column = value} for {@code field} (named {@code column}), over a batch of
     * {@code schema}. A value must have the column's type, as INSERT requires ({@link #assignable}). The value is
     * compiled once. NULL stays NULL. An integer must fit an integer column's width. A decimal column takes an exact
     * value at the expression's scale, rescaled to the column's; a float result has no exact fixed-scale form, so it
     * fails rather than rounding silently.
     */
    private Result<Function<Batch, Result<Column, ErrorDetails>>, ErrorDetails> values(final Expression value,
            final String column, final Schema schema, final Field field) {
        final var compiled = planner.compileScalar(value, schema, bound)
                .then(typed -> field == null ? Result.ok(typed)
                        : assignable(typed.type(), field.type(), column).then(valid -> shaped(typed, field)));
        return compiled.map(expression -> rows -> expression.column(rows).then(results -> {
            // A writer refuses a column the table lacks before it asks for values.
            Objects.requireNonNull(field, () -> "No column " + column);
            final var bits = field.type().integer() ? field.type().size() * 8 : 64;
            final var out = new ArrayList<Object>(results.size());
            for (var i = 0; i < results.size(); i++) {
                final var result = logical(results.value(i), expression);
                // An integer must fit the column's width, as INSERT checks it.
                if (bits < 64 && expression.type().integer() && result instanceof Number number
                        && number.longValue() != (number.longValue() << (64 - bits)) >> (64 - bits)) {
                    return Result.fail(Kind.INVALID, "SET value " + number + " does not fit column \"" + column
                            + "\" of type " + field.type().label());
                }
                if (field.type() == DataType.DECIMAL && result != null && !(result instanceof Decimal)) {
                    if (!(result instanceof Long whole)) {
                        return Result.fail(Kind.INVALID, "Cannot store non-exact value " + result + " ("
                                + (result instanceof Double ? "double" : result.getClass().getSimpleName())
                                + ") into decimal column \"" + column + "\": decimal division and float operands are "
                                + "not exactly representable at a fixed scale: CAST explicitly");
                    }
                    // An integer is exact: a scale-0 decimal, which the column rescales, so SET price = 20 is 20.00.
                    out.add(Decimal.of(whole));
                } else {
                    out.add(result);
                }
            }
            return store(field, out);
        }));
    }

    /**
     * The answers of a statement's subqueries, by node, as a subquery's conversion: a scalar subquery's or an
     * EXISTS's literal, and an IN's list of literals, the IN over an empty list FALSE (TRUE for NOT IN), even for a
     * NULL operand.
     */
    private record Bound(
            Map<Expression, Object> values) implements Function<Expression, Result<LogicalExpression, ErrorDetails>> {

        @Override
        public Result<LogicalExpression, ErrorDetails> apply(final Expression node) {
            final var value = values.get(node);
            if (value instanceof LogicalExpression literal) {
                return Result.ok(literal);
            }
            if (!(value instanceof List<?> list) || !(node instanceof Expression.In in)) {
                throw new IllegalStateException("A DML subquery that did not run: " + node);
            }
            if (list.isEmpty()) {
                return Result.ok(new LogicalExpression.Literal(in.negated(), DataType.BOOLEAN));
            }
            final var literals = list.stream().map(LogicalExpression.class::cast).toList();
            return new Converter(this).convert(in.operand())
                    .map(operand -> new LogicalExpression.In(operand, literals, in.negated()));
        }
    }

    /**
     * A WHERE condition compiled: the {@link Mutations.Where} and what it reads, null when that is not known.
     */
    private record Filter(Mutations.Where where, Reads reads) {
    }
}
