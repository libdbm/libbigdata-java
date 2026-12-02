package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.expression.Functions;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.internal.planner.Constants;
import com.libdbm.bigdata.sql.internal.planner.LogicalPlanBuilder;
import com.libdbm.bigdata.sql.internal.planner.Pushdown;
import com.libdbm.bigdata.sql.internal.planner.QueryPlanner;
import com.libdbm.bigdata.sql.parser.Expression;
import com.libdbm.bigdata.sql.parser.Relation;
import com.libdbm.bigdata.sql.parser.Statement;
import com.libdbm.bigdata.storage.Location;

import java.util.*;
import java.util.function.Function;

/**
 * Runs one query, its CTEs and the views it reads planned as derived tables where they are read. One instance serves
 * one statement.
 *
 * <p>A statement is planned over a copy of the engine's catalog holding the files it reads, so a registration from
 * another thread meanwhile is neither seen nor clobbered. A CTE or view that is never read is neither planned nor run,
 * as in DuckDB.
 *
 * <p>A view's body is planned in a scope of its own over the engine's catalog, with its own CTEs only, as standard
 * SQL binds a view where it is defined.
 */
public final class Materializer {

    private final Catalog catalog;
    private final EngineOptions options;

    /**
     * A materializer for one statement.
     *
     * @param catalog the engine's catalog, which is copied and never changed
     * @param options the engine's settings
     */
    public Materializer(final Catalog catalog, final EngineOptions options) {
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.options = Objects.requireNonNull(options, "options");
    }

    /**
     * Add to {@code needs} the columns the plan {@code build} gives reads from each held result of {@code keys}, null
     * when a scan reads every column. After the optimizer rules, so the narrowing {@link Pushdown#projection} gives
     * each scan is what counts.
     */
    private static Result<Void, ErrorDetails> columns(final Catalog scope, final EngineOptions options,
                                                      final Map<Object, String> shared, final Constants constants, final Set<String> keys,
                                                      final Map<String, Set<String>> needs,
                                                      final Function<LogicalPlanBuilder, Result<LogicalPlan, ErrorDetails>> build) {
        return build.apply(new LogicalPlanBuilder(scope, shared, constants)).map(plan -> {
            walk(new QueryPlanner(scope, options).optimized(plan), keys, needs);
            return null;
        });
    }

    private static void walk(final LogicalPlan node, final Set<String> keys, final Map<String, Set<String>> needs) {
        if (node instanceof LogicalPlan.Scan scan && keys.contains(scan.table())
                && !(needs.containsKey(scan.table()) && needs.get(scan.table()) == null)) {
            if (scan.projection() == null) {
                needs.put(scan.table(), null);
            } else {
                needs.computeIfAbsent(scan.table(), _ -> new HashSet<>()).addAll(scan.projection());
            }
        }
        node.children().forEach(child -> walk(child, keys, needs));
    }

    /**
     * Whether {@code definition}, a CTE or view, is planned again at each reference in place of a held result.
     * A view with a WITH is held.
     */
    private static boolean inlined(final Object definition) {
        return switch (definition) {
            case Statement.CTE cte -> inlines(cte.select());
            case Statement.CreateView view -> view.ctes().isEmpty() && inlines(view.select());
            default -> false;
        };
    }

    /**
     * Whether {@code query} is a projection or filter over one table or file, which each reference plans again in
     * place of reading a held result, as DuckDB inlines a view: no join, grouping, aggregate, DISTINCT, ORDER BY,
     * LIMIT, set operation, WITH or subquery.
     */
    private static boolean inlines(final Statement.Select query) {
        if (query.from().size() != 1 || !(query.from().getFirst() instanceof Relation.Named) || query.distinct()
                || !query.groups().isEmpty() || query.having() != null || query.qualify() != null
                || !query.windows().isEmpty() || !query.operations().isEmpty()
                || !query.orders().isEmpty() || query.limit() != null || query.offset() != null
                || !query.ctes().isEmpty()) {
            return false;
        }
        for (final var item : query.items()) {
            if (!plain(item.expression())) {
                return false;
            }
        }
        return query.where() == null || plain(query.where());
    }

    /**
     * Whether {@code expression} holds no subquery and no aggregate.
     */
    private static boolean plain(final Expression expression) {
        return switch (expression) {
            case Expression.Subquery _, Expression.Exists _, Expression.Quantified _ -> false;
            case Expression.Row row -> row.values().stream().allMatch(Materializer::plain);
            case Expression.In in -> in.select() == null && plain(in.operand()) && in.values().stream()
                    .allMatch(Materializer::plain);
            case Expression.Call call -> !Functions.aggregate(call.name()) && call.window() == null
                    && call.arguments().stream().allMatch(Materializer::plain)
                    && (call.filter() == null || plain(call.filter()));
            case Expression.Binary(var left, var _, var right) -> plain(left) && plain(right);
            case Expression.Unary(var _, var operand) -> plain(operand);
            case Expression.Cast(var operand, var _, var _) -> plain(operand);
            case Expression.Case choice -> (choice.operand() == null || plain(choice.operand()))
                    && (choice.otherwise() == null || plain(choice.otherwise()))
                    && choice.whens().stream().allMatch(when -> plain(when.condition()) && plain(when.result()));
            default -> true;
        };
    }

    /**
     * Run {@code plan} and join its batches into one table named {@code name}, stopping (and closing the operators) the
     * moment the result would pass a cap: the collector of a statement's result and of a DataFrame's. A name shared by
     * several columns is numbered from its second, {@code name_1} ({@link Kernels#number}), as a DataFrame result names
     * it.
     *
     * @param plan     the plan
     * @param name     the table's name
     * @param maxRows  the result's row cap, or null for none
     * @param maxBytes the result's byte cap, or null for none
     * @param label    what the result is called in a cap's message
     * @return the result, an empty table of the plan's schema for no batches, or an Err: LIMIT past a cap, or the
     * operators' Err
     */
    public static Result<Table, ErrorDetails> collect(final PhysicalPlan plan, final String name, final Long maxRows,
                                                      final Long maxBytes, final String label) {
        return gather(plan, name, maxRows, maxBytes, label).then(Kernels::number);
    }

    /**
     * As {@link #collect}, with the plan's names as they are; a SQL result is then {@link Kernels#number numbered}.
     *
     * @param plan     the plan
     * @param name     the table's name
     * @param maxRows  the result's row cap, or null for none
     * @param maxBytes the result's byte cap, or null for none
     * @param label    what the result is called in a cap's message
     * @return the result, an empty table of the plan's schema for no batches, or an Err: LIMIT past a cap, or the
     * operators' Err
     */
    private static Result<Table, ErrorDetails> gather(final PhysicalPlan plan, final String name, final Long maxRows,
                                                      final Long maxBytes, final String label) {
        final var batches = new ArrayList<Batch>();
        try (var cursor = Cursor.open(plan)) {
            var rows = 0L;
            var bytes = 0L;
            while (true) {
                final var pulled = cursor.next();
                if (!(pulled instanceof Ok<Optional<Batch>, ErrorDetails>(var next))) {
                    return pulled.cast();
                }
                if (next.isEmpty()) {
                    break;
                }
                final var batch = next.get();
                rows += batch.rows();
                bytes += batch.memory();
                final var capped = Limits.enforce(rows, bytes, maxRows, maxBytes, label);
                if (!capped.ok()) {
                    return capped.cast();
                }
                batches.add(batch);
            }
        }
        if (batches.isEmpty()) {
            return Result.ok(Table.empty(name, plan.schema()));
        }
        return merge(batches, name);
    }

    /**
     * The batches as one table, under the first batch's schema. Every batch must have as many columns as the schema:
     * a mismatch is a planning bug, not something to mask.
     */
    private static Result<Table, ErrorDetails> merge(final List<Batch> batches, final String name) {
        final var schema = batches.getFirst().schema();
        for (final var batch : batches) {
            if (batch.columns().size() != schema.size()) {
                throw new IllegalStateException("Result batch has " + batch.columns().size() + " columns but the "
                        + "result schema has " + schema.size() + "; the plan produced inconsistent batch shapes");
            }
        }
        return Batch.concat(batches, schema).then(batch -> Table.of(name, batch.columns(), schema));
    }

    /**
     * Plan {@code definition}'s body and the views it reads, without executing any of them, as standard SQL,
     * PostgreSQL and DuckDB check a view when it is created. The catalog is the engine's as it stands: a new view over
     * itself is {@code Table not found}, and a replacement that makes views read each other plans over the view it
     * replaces, so the cycle is found when the view is read. A file the body names is resolved and its schema read, as
     * reading the view would.
     *
     * @param definition the CREATE VIEW statement
     * @return Ok, or the Err reading the view would give: MISSING for an unknown table, INVALID for an unknown
     * column or a column list of the wrong length, DENIED for a path outside the sandbox
     */
    public Result<Void, ErrorDetails> check(final Statement.CreateView definition) {
        final var scope = catalog.copy();
        return prepare(scope, definition.ctes(), definition.select(), true)
                .then(prepared -> new LogicalPlanBuilder(scope, prepared.shared(), prepared.constants())
                        .view(definition.name(), definition))
                .then(new QueryPlanner(scope, options)::lower).then(_ -> Result.ok(null));
    }

    /**
     * The rows of {@code query}, a SELECT or a WITH query, held whole within the engine's {@code maxMaterializedRows}
     * and {@code maxMaterializedBytes} (the library's caps when unset). Users: DML (INSERT ... SELECT, a MERGE source
     * query, the subqueries run before a write) and CREATE TABLE AS.
     *
     * @param query the query
     * @return the result, or {@link #run}'s Err; LIMIT past a cap
     */
    public Result<Table, ErrorDetails> held(final Statement query) {
        final var rows = options.maxMaterializedRows() != null ? options.maxMaterializedRows() : Limits.ROWS;
        final var bytes = options.maxMaterializedBytes() != null ? options.maxMaterializedBytes() : Limits.BYTES;
        return query instanceof Statement.Query(var ctes, var body) ? run(ctes, body, rows, bytes)
                : run(List.of(), (Statement.Select) query, rows, bytes);
    }

    /**
     * Run {@code select} with {@code ctes} in scope, so a later CTE can read an earlier one.
     *
     * @param ctes   the WITH tables, empty for none
     * @param select the query
     * @param rows   the result's row cap, or null for none
     * @param bytes  the result's byte cap, or null for none
     * @return the result, its columns named as the SELECT list names them, or an Err: INVALID {@code Duplicate CTE
     * name: x}, INVALID {@code Recursive view reference: v}, INVALID for a recursive CTE the engine refuses,
     * INVALID for a column list of the wrong length, and the planner's and operators' Errs
     */
    public Result<Table, ErrorDetails> run(final List<Statement.CTE> ctes, final Statement.Select select,
                                           final Long rows, final Long bytes) {
        final var scope = catalog.copy();
        final var prepared = prepare(scope, ctes, select, false);
        if (!(prepared instanceof Ok<Prepared, ErrorDetails>(var value))) {
            return prepared.cast();
        }
        return plan(scope, ctes, select, value).then(plan -> gather(plan, "result",
                        Limits.tighter(rows, value.rows()), Limits.tighter(bytes, value.bytes()), "query result"))
                .then(Kernels::number);
    }

    /**
     * Plan {@code select} with {@code ctes} in scope and open its operators without reading a batch: the setup of
     * a stream. The plan binds its sources when built, so the operators read nothing of the
     * catalog afterwards. No result cap applies: a stream is bounded by what its reader keeps.
     *
     * @param ctes   the WITH tables, empty for none
     * @param select the query
     * @return the open operators, read and closed under the spill session and budget in force, which the caller
     * closes, or an Err as {@link #run} gives
     */
    public Result<Cursor, ErrorDetails> open(final List<Statement.CTE> ctes, final Statement.Select select) {
        final var scope = catalog.copy();
        return prepare(scope, ctes, select, false)
                .then(prepared -> plan(scope, ctes, select, prepared)).map(Cursor::open);
    }

    /**
     * The rows of {@code EXPLAIN query}: the query prepared as {@link #run} prepares it, its logical plan after the
     * optimizer rules and its physical plan, a node per row, the plans not run.
     *
     * @param query the query explained, a SELECT or a WITH query
     * @return the {@code (plan, step)} table, or an Err as {@link #run} gives before running the plan
     */
    public Result<Table, ErrorDetails> explain(final Statement query) {
        final var ctes = query instanceof Statement.Query(var list, var _) ? list : List.<Statement.CTE>of();
        final var select = query instanceof Statement.Query(var _, var body) ? body : (Statement.Select) query;
        final var scope = catalog.copy();
        return prepare(scope, ctes, select, false).then(prepared -> new LogicalPlanBuilder(scope, prepared.shared(),
                        prepared.constants()).plan(new Statement.Query(ctes, select)))
                .then(new QueryPlanner(scope, options)::explain);
    }

    /**
     * The physical plan of {@code select} with {@code ctes} in scope, over {@code scope}, as {@code prepared}.
     */
    private Result<PhysicalPlan, ErrorDetails> plan(final Catalog scope, final List<Statement.CTE> ctes,
                                                    final Statement.Select select, final Prepared prepared) {
        return new LogicalPlanBuilder(scope, prepared.shared(), prepared.constants())
                .plan(new Statement.Query(ctes, select))
                .then(new QueryPlanner(scope, options)::lower);
    }

    /**
     * Register in {@code scope} each file the statement reads, entering each CTE and view it reads, and the result of
     * each CTE and view it reads more than once, and give the caps of the registered frames it reads (the
     * tighter of each). A name resolves as the planner resolves it: a CTE in scope, else a
     * table, else a frame, else a view.
     *
     * <p>Each body is planned once: inlined at its one reference, or run here into a table its references scan, so
     * planning is linear in the references however the definitions nest. Such a table is an intermediate held in
     * memory, bounded by the materialization caps as a MERGE source is; when {@code dry}, it is an empty table of
     * the result's schema and nothing runs.
     *
     * <p>Before any is planned, each uncorrelated scalar subquery and EXISTS of the statement and the views it reads
     * runs once ({@link Constants#run}): every later plan reads its value. When {@code dry} none runs, and each is
     * planned as a join.
     */
    private Result<Prepared, ErrorDetails> prepare(final Catalog scope, final List<Statement.CTE> ctes,
                                                   final Statement.Select select, final boolean dry) {
        final var valid = LogicalPlanBuilder.checked(ctes);
        if (!valid.ok()) {
            return valid.cast();
        }
        final var reads = new Reads();
        reads.read(select, ctes);
        // Each file, keyed by the path as written (so two files sharing a basename coexist), is a table of this
        // scope alone, so nothing needs removing afterwards.
        for (final var path : reads.files) {
            final var key = Catalog.key(path);
            if (scope.table(key).isPresent()) {
                continue;
            }
            final var registered = Sources.resolve(path, options).then(target -> Sources.register(scope, key, target,
                    Location.parse(path).value().stem(), options));
            if (!registered.ok()) {
                return registered.cast();
            }
        }
        // Uncorrelated subqueries first: every later plan reads their values.
        var constants = Constants.NONE;
        if (!dry) {
            final var roots = new ArrayList<Statement.Query>();
            roots.add(new Statement.Query(ctes, select));
            for (final var read : reads.order) {
                if (read.definition() instanceof Statement.CreateView view) {
                    roots.add(new Statement.Query(view.ctes(), view.select()));
                }
            }
            final var ran = Constants.run(scope, Map.of(), options, roots);
            if (!(ran instanceof Ok<Constants, ErrorDetails>(var value))) {
                return ran.cast();
            }
            constants = value;
        }
        final var rows = options.maxMaterializedRows() != null ? options.maxMaterializedRows() : Limits.ROWS;
        final var bytes = options.maxMaterializedBytes() != null ? options.maxMaterializedBytes() : Limits.BYTES;
        final var shared = new IdentityHashMap<Object, String>();
        // A definition read more than once is held, with only the columns its readers use, unless it is a
        // projection or filter over one table or file, which each reference plans in place so its scan is narrowed
        // and filtered there. Each first gets an empty stand-in of its schema, so the statement and the
        // other definitions plan over it and show which columns they read.
        final var held = reads.order.stream()
                .filter(read -> reads.uses.get(read.definition()) >= 2 && !inlined(read.definition())).toList();
        for (final var read : held) {
            // Two NULs: never a table name or a file key.
            final var key = "\u0000\u0000" + shared.size();
            final var table = new LogicalPlanBuilder(scope, shared, constants).read(read.name(), read.ctes())
                    .then(new QueryPlanner(scope, options)::lower)
                    .then(plan -> Kernels.number(Table.empty(read.name(), plan.schema())));
            if (!(table instanceof Ok<Table, ErrorDetails>(var value))) {
                return table.cast();
            }
            scope.register(key, value);
            shared.put(read.definition(), key);
        }
        if (dry || held.isEmpty()) {
            return Result.ok(new Prepared(reads.rows, reads.bytes, shared, constants));
        }
        final var keys = Set.copyOf(shared.values());
        final var needs = new HashMap<String, Set<String>>();
        final var statement = columns(scope, options, shared, constants, keys, needs, builder -> builder.plan(
                new Statement.Query(ctes, select)));
        if (!statement.ok()) {
            return statement.cast();
        }
        for (final var read : held) {
            final var key = shared.remove(read.definition());
            final var body = columns(scope, options, shared, constants, keys, needs,
                    builder -> builder.read(read.name(), read.ctes()));
            shared.put(read.definition(), key);
            if (!body.ok()) {
                return body.cast();
            }
        }
        for (final var read : held) {
            final var key = shared.remove(read.definition());
            final var table = new LogicalPlanBuilder(scope, shared, constants).read(read.name(), read.ctes())
                    .map(plan -> QueryPlanner.narrowed(plan, needs.containsKey(key) ? needs.get(key) : null))
                    .then(new QueryPlanner(scope, options)::lower)
                    .then(plan -> gather(plan, read.name(), rows, bytes, "The result of " + read.name()
                            + ", read more than once,").then(Kernels::number));
            if (!(table instanceof Ok<Table, ErrorDetails>(var value))) {
                return table.cast();
            }
            scope.register(key, value);
            shared.put(read.definition(), key);
        }
        return Result.ok(new Prepared(reads.rows, reads.bytes, shared, constants));
    }

    /**
     * What a statement needs before it is planned: the row and byte caps of the registered frames it reads (null for
     * none), the CTEs and views it reads more than once, each held in its scope under the table name it maps to, and
     * the values of its uncorrelated subqueries.
     */
    private record Prepared(Long rows, Long bytes, Map<Object, String> shared, Constants constants) {
    }

    /**
     * A CTE or view the statement reads, by the name and with the CTEs in scope it was first read by.
     */
    private record Read(Object definition, String name, List<Statement.CTE> ctes) {
    }

    /**
     * What a statement reads, gathered by {@link #read}.
     */
    private final class Reads {

        private final Set<String> files = new LinkedHashSet<>();
        // How many times each CTE or view (its definition, by identity) is read.
        private final Map<Object, Integer> uses = new IdentityHashMap<>();
        // Each CTE or view read, after those its body reads.
        private final List<Read> order = new ArrayList<>();
        // The definitions whose bodies are being read.
        private final Set<Object> reading = Collections.newSetFromMap(new IdentityHashMap<>());
        private Long rows;
        private Long bytes;

        /**
         * Gather what {@code select} reads with {@code ctes} in scope, entering each body the first time.
         */
        void read(final Statement.Select select, final List<Statement.CTE> ctes) {
            final var references = References.of(select);
            files.addAll(references.files());
            for (final var name : references.reads()) {
                final var key = name.toLowerCase(Locale.ROOT);
                var index = -1;
                for (var i = 0; i < ctes.size() && index < 0; i++) {
                    if (ctes.get(i).name().toLowerCase(Locale.ROOT).equals(key)) {
                        index = i;
                    }
                }
                final Object definition;
                final Statement.Select body;
                final List<Statement.CTE> scope;
                if (index >= 0) {
                    definition = ctes.get(index);
                    body = ctes.get(index).select();
                    scope = ctes.subList(0, index);
                } else if (catalog.table(name).isPresent()) {
                    continue;
                } else if (catalog.frame(name).isPresent()) {
                    rows = Limits.tighter(rows, catalog.frame(name).get().maxRows());
                    bytes = Limits.tighter(bytes, catalog.frame(name).get().maxBytes());
                    continue;
                } else if (catalog.view(name).isPresent()) {
                    definition = catalog.view(name).get();
                    body = catalog.view(name).get().select();
                    scope = catalog.view(name).get().ctes();
                } else {
                    continue;
                }
                // An inlined body is planned at each reference: what it reads is read once per reference. A
                // definition reached again inside its own body is left to the planner, which reports the cycle.
                final var count = uses.merge(definition, 1, Integer::sum);
                if (count > 1 && (!inlined(definition) || reading.contains(definition))) {
                    continue;
                }
                reading.add(definition);
                read(body, scope);
                reading.remove(definition);
                if (count == 1) {
                    order.add(new Read(definition, name, index >= 0 ? ctes : List.of()));
                }
            }
        }
    }
}
