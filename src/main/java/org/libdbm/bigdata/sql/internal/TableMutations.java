package org.libdbm.bigdata.sql.internal;

import org.libdbm.bigdata.core.*;
import org.libdbm.bigdata.core.internal.Columns;
import org.libdbm.bigdata.scan.Mutations;
import org.libdbm.bigdata.scan.Reads;
import org.libdbm.bigdata.scan.internal.Keyed;
import org.libdbm.bigdata.scan.internal.Rows;

import java.util.*;
import java.util.function.Consumer;
import java.util.stream.IntStream;

/**
 * The {@link Mutations} of a table registered with the engine, in memory. Each statement computes the table's rows
 * whole and hands them to {@code commit}, which registers them in its place, so a statement that fails leaves the table
 * as it was. Every column of the table is nullable here, as a table registered from values declares no constraint. A
 * committed statement is version 0, since a registered table has no versions. It lives beside {@link Catalog}, which
 * holds the tables it changes, where the Delta and Iceberg mutations live with their formats.
 */
public final class TableMutations implements Mutations {

    private final String name;
    private final Consumer<Table> commit;
    private final Long maxRows;
    private final Long maxBytes;
    private final Schema schema;
    private final Table source;
    private Table table;

    /**
     * The mutations of {@code table}, registered as {@code name}.
     *
     * @param name     the table's name
     * @param table    the table as it is registered
     * @param commit   registers a statement's rows as the table
     * @param maxRows  the most rows a MERGE source may hold, or null for no cap
     * @param maxBytes the most bytes a MERGE source may hold, or null for no cap
     */
    public TableMutations(final String name, final Table table, final Consumer<Table> commit, final Long maxRows,
                          final Long maxBytes) {
        this.name = Objects.requireNonNull(name, "name");
        this.source = Objects.requireNonNull(table, "table");
        this.commit = Objects.requireNonNull(commit, "commit");
        this.maxRows = maxRows;
        this.maxBytes = maxBytes;
        this.schema = new Schema(table.schema().fields().stream().map(field -> field.withNullable(true)).toList());
    }

    /**
     * The rows of the table {@code where} matches.
     */
    private static Result<int[], ErrorDetails> matched(final Mutations.Where where, final Table rows) {
        return Rows.guard(() -> where.apply(rows)).map(mask -> IntStream.range(0, rows.size())
                .filter(j -> Boolean.TRUE.equals(mask.value(j))).toArray());
    }

    /**
     * The table, every column nullable: built once, when a statement first reads it.
     */
    private Result<Table, ErrorDetails> table() {
        if (table != null) {
            return Result.ok(table);
        }
        final var columns = new ArrayList<Column>(schema.size());
        for (final var field : schema.fields()) {
            final var built = Columns.of(field, Rows.values(source, field.name()));
            if (!(built instanceof Ok<Column, ErrorDetails>(var column))) {
                return built.cast();
            }
            columns.add(column);
        }
        return Table.of(name, columns, schema).map(made -> table = made);
    }

    @Override
    public String format() {
        return "Table";
    }

    @Override
    public Result<Boolean, ErrorDetails> exists() {
        return Result.ok(true);
    }

    @Override
    public Result<Schema, ErrorDetails> schema() {
        return Result.ok(schema);
    }

    /**
     * {@code rows} committed as the table, as version 0.
     */
    private Result<OptionalLong, ErrorDetails> done(final Table rows) {
        return Table.of(name, rows.columns(), schema).map(made -> {
            commit.accept(made);
            return OptionalLong.of(0);
        });
    }

    @Override
    public Result<OptionalLong, ErrorDetails> insert(final Table rows) {
        if (rows.size() == 0) {
            return Result.ok(OptionalLong.empty());
        }
        return table().then(base -> Table.of(name, rows.columns(), schema)
                .then(added -> Table.concat(List.of(base, added)))).then(this::done);
    }

    @Override
    public Result<OptionalLong, ErrorDetails> delete(final Where where, final Reads reads) {
        return table().then(base -> matched(where, base)
                .then(picks -> picks.length == 0 ? Result.ok(OptionalLong.empty()) : done(Rows.drop(base, picks))));
    }

    @Override
    public Result<OptionalLong, ErrorDetails> update(final Where where, final Map<String, Setter> set,
                                                     final Reads reads) {
        return table().then(base -> matched(where, base).then(picks -> picks.length == 0
                ? Result.ok(OptionalLong.empty()) : Rows.assign(base, picks, set).then(this::done)));
    }

    @Override
    public Result<OptionalLong, ErrorDetails> merge(final Table source, final List<String> on,
                                                    final Map<String, Pair> update, final boolean delete, final boolean insert, final Pair condition,
                                                    final Inserting inserting) {
        final var mutates = delete || update != null;
        final var keyed = Keyed.of(format(), source, on, schema, name,
                update == null ? Set.of() : update.keySet(), mutates, maxRows, maxBytes, condition, inserting);
        if (!(keyed instanceof Ok<Keyed, ErrorDetails>(var lookup))) {
            return keyed.cast();
        }
        final var read = table();
        if (!(read instanceof Ok<Table, ErrorDetails>(var base))) {
            return read.cast();
        }
        final var probed = lookup.probe(base);
        if (!(probed instanceof Ok<Keyed.Hits, ErrorDetails>(var hits))) {
            return probed.cast();
        }
        final var picks = mutates ? hits.targets() : new int[0];
        Table kept = base;
        if (picks.length > 0) {
            if (delete) {
                kept = Rows.drop(base, picks);
            } else {
                final var paired = Rows.pick(source, hits.sources());
                final var set = new HashMap<String, Setter>();
                update.forEach((column, pair) -> set.put(column, target -> pair.apply(target, paired)));
                final var assigned = Rows.assign(base, picks, set);
                if (!(assigned instanceof Ok<Table, ErrorDetails>(var value))) {
                    return assigned.cast();
                }
                kept = value;
            }
        }
        final var inserts = insert ? lookup.inserts() : Result.<Table, ErrorDetails>ok(null);
        if (!(inserts instanceof Ok<Table, ErrorDetails>(var added))) {
            return inserts.cast();
        }
        if (picks.length == 0 && added == null) {
            return Result.ok(OptionalLong.empty());
        }
        return added == null ? done(kept) : Table.concat(List.of(kept, added)).then(this::done);
    }
}
