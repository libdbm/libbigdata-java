package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Key;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.Reads;
import com.libdbm.bigdata.scan.internal.Rows;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.IntStream;

/**
 * Row-level writes over an in-memory {@link Table}, for testing the engine's DML without a table format. Each
 * operation is recorded and applied as Delta applies it: a {@link Where} is asked once for each batch of
 * {@link #CHUNK} live rows, a commit adds one to the version, and an operation that changes nothing commits nothing.
 * Not safe for use from several threads at once.
 */
final class TestMutations implements Mutations {

    /**
     * The rows in a batch given to a {@link Where}, small so that a statement sees several.
     */
    static final int CHUNK = 2;
    private final String format;
    private final boolean exists;
    private final List<Call> calls = new ArrayList<>();
    private Table table;
    private long version;

    /**
     * Writes over {@code table}, at version 0.
     *
     * @param table  the table's rows
     * @param format the format's name, as messages name it
     * @param exists whether there is a table at all, as {@link #exists} answers
     */
    TestMutations(final Table table, final String format, final boolean exists) {
        this.table = table;
        this.format = format;
        this.exists = exists;
    }

    /**
     * Writes over {@code table}, which exists, named {@code Test}.
     *
     * @param table the table's rows
     */
    TestMutations(final Table table) {
        this(table, "Test", true);
    }

    /**
     * The table as it is now.
     */
    Table table() {
        return table;
    }

    /**
     * The committed version.
     */
    long version() {
        return version;
    }

    /**
     * The calls made, in order.
     */
    List<Call> calls() {
        return List.copyOf(calls);
    }

    @Override
    public String format() {
        return format;
    }

    @Override
    public Result<Boolean, ErrorDetails> exists() {
        return Result.ok(exists);
    }

    @Override
    public Result<Schema, ErrorDetails> schema() {
        return Result.ok(table.schema());
    }

    @Override
    public Result<OptionalLong, ErrorDetails> insert(final Table rows) {
        calls.add(new Call("insert", Set.of(), null, rows, List.of(), false, false));
        if (!rows.schema().equals(table.schema())) {
            return Result.fail(Kind.SCHEMA, "the rows do not carry the table's schema");
        }
        return table.append(rows).map(this::commit);
    }

    @Override
    public Result<OptionalLong, ErrorDetails> delete(final Where where, final Reads reads) {
        calls.add(new Call("delete", Set.of(), reads, null, List.of(), false, false));
        final var matched = matches(where);
        if (!(matched instanceof Ok<boolean[], ErrorDetails>(var hits))) {
            return matched.cast();
        }
        final var kept = IntStream.range(0, hits.length).filter(i -> !hits[i]).toArray();
        return Result.ok(kept.length == hits.length ? OptionalLong.empty() : commit(table.filter(kept)));
    }

    @Override
    public Result<OptionalLong, ErrorDetails> update(final Where where, final Map<String, Setter> set,
            final Reads reads) {
        calls.add(new Call("update", Set.copyOf(set.keySet()), reads, null, List.of(), false, false));
        for (final var column : set.keySet()) {
            if (table.schema().field(column).isEmpty()) {
                return Result.fail(Kind.INVALID, "no column " + column);
            }
        }
        final var matched = matches(where);
        if (!(matched instanceof Ok<boolean[], ErrorDetails>(var hits))) {
            return matched.cast();
        }
        final var picks = IntStream.range(0, hits.length).filter(i -> hits[i]).toArray();
        if (picks.length == 0) {
            return Result.ok(OptionalLong.empty());
        }
        return Rows.assign(table, picks, set).map(this::commit);
    }

    @Override
    public Result<OptionalLong, ErrorDetails> merge(final Table source, final List<String> on,
            final Map<String, Pair> update, final boolean delete, final boolean insert, final Pair condition,
            final Inserting inserting) {
        if (condition != null || inserting != null) {
            return Result.fail(Kind.UNSUPPORTED, "no MERGE condition or INSERT VALUES here");
        }
        calls.add(new Call("merge", update == null ? Set.of() : Set.copyOf(update.keySet()), null, source, on, delete,
                insert));
        if (update != null) {
            for (final var column : update.keySet()) {
                if (table.schema().field(column).isEmpty()) {
                    return Result.fail(Kind.INVALID, "no column " + column);
                }
            }
        }
        final var sources = new HashMap<Key, Integer>();
        final var given = Rows.keys(source, on);
        for (var i = 0; i < given.size(); i++) {
            if (given.get(i) != null && sources.put(given.get(i), i) != null && (update != null || delete)) {
                return Result.fail(Kind.INVALID, "MERGE cardinality violation: two source rows match one key");
            }
        }
        final var targets = Rows.keys(table, on);
        final var matched = new ArrayList<Integer>();
        final var paired = new ArrayList<Integer>();
        final var seen = new HashSet<Integer>();
        for (var i = 0; i < targets.size(); i++) {
            final var index = targets.get(i) == null ? null : sources.get(targets.get(i));
            if (index != null) {
                matched.add(i);
                paired.add(index);
                seen.add(index);
            }
        }
        var rows = table;
        var changed = false;
        if (!matched.isEmpty() && update != null) {
            final var partners = Rows.pick(source, paired.stream().mapToInt(Integer::intValue).toArray());
            final var set = new HashMap<String, Setter>();
            update.forEach((column, pair) -> set.put(column, chosen -> pair.apply(chosen, partners)));
            final var assigned = Rows.assign(rows, matched.stream().mapToInt(Integer::intValue).toArray(),
                    set);
            if (!(assigned instanceof Ok<Table, ErrorDetails>(var value))) {
                return assigned.cast();
            }
            rows = value;
            changed = true;
        } else if (!matched.isEmpty() && delete) {
            rows = rows.filter(IntStream.range(0, rows.size()).filter(i -> !matched.contains(i)).toArray());
            changed = true;
        }
        final var unmatched = IntStream.range(0, source.size()).filter(i -> !seen.contains(i)).toArray();
        if (insert && unmatched.length > 0) {
            final var conformed = Rows.conform(Rows.pick(source, unmatched), table.schema())
                    .then(rows::append);
            if (!(conformed instanceof Ok<Table, ErrorDetails>(var value))) {
                return conformed.cast();
            }
            rows = value;
            changed = true;
        }
        return Result.ok(changed ? commit(rows) : OptionalLong.empty());
    }

    /**
     * Ask {@code where} of each chunk of live rows: whether each row of the table matches.
     */
    private Result<boolean[], ErrorDetails> matches(final Where where) {
        final var hits = new boolean[table.size()];
        for (var start = 0; start < table.size(); start += CHUNK) {
            final var chunk = table.slice(start, Math.min(start + CHUNK, table.size()));
            final var answer = where.apply(chunk);
            if (!(answer instanceof Ok<BoolColumn, ErrorDetails>(var column))) {
                return answer.cast();
            }
            if (column.size() != chunk.size()) {
                return Result.fail(Kind.INVALID, "the Where answered " + column.size() + " rows of " + chunk.size());
            }
            for (var i = 0; i < chunk.size(); i++) {
                hits[start + i] = Boolean.TRUE.equals(column.value(i));
            }
        }
        return Result.ok(hits);
    }

    private OptionalLong commit(final Table rows) {
        table = rows;
        version++;
        return OptionalLong.of(version);
    }

    /**
     * One call.
     *
     * @param operation {@code insert}, {@code delete}, {@code update} or {@code merge}
     * @param columns   the columns an update or merge sets, empty for none
     * @param reads     what a delete's or update's condition reads, null when not known
     * @param rows      the rows an insert appends or a merge's source
     * @param on        a merge's key columns
     * @param delete    whether a merge deletes matched rows
     * @param insert    whether a merge inserts unmatched source rows
     */
    record Call(String operation, Set<String> columns, Reads reads, Table rows, List<String> on, boolean delete,
            boolean insert) {
    }
}
