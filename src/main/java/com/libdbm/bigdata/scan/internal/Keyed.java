package com.libdbm.bigdata.scan.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Key;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.scan.Mutations;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;

/**
 * A MERGE source keyed by its join key, the same for every format: the source checked against
 * the target, held to its caps, and probed by batches of target rows (a decimal key by value at any scale, a composite
 * key by its parts). SQL's rules: a key with a NULL part never matches, and a target row matching two source rows is
 * a cardinality violation when a matched action is given; source rows sharing a key that no target row has are each
 * inserted. A {@code WHEN MATCHED AND} condition narrows the matched rows, and an {@link Mutations.Inserting} makes
 * the inserted rows. Its messages name the target's format. Users: the Delta, Iceberg and registered-table MERGE.
 */
public final class Keyed {

    private final String format;
    private final Table rows;
    private final List<String> on;
    private final Schema schema;
    private final boolean mutates;
    private final Mutations.Pair condition;
    private final Mutations.Inserting inserting;
    private final List<Key> sourced;
    private final Map<Key, Integer> index = new HashMap<>();
    private final Set<Key> repeated = new HashSet<>();
    private final Set<Key> found = new HashSet<>();

    private Keyed(final String format, final Table rows, final List<String> on, final Schema schema,
            final boolean mutates, final Mutations.Pair condition, final Mutations.Inserting inserting) {
        this.format = format;
        this.rows = rows;
        this.on = List.copyOf(on);
        this.schema = schema;
        this.mutates = mutates;
        this.condition = condition;
        this.inserting = inserting;
        this.sourced = Rows.keys(rows, on);
        for (var i = 0; i < sourced.size(); i++) {
            final var key = sourced.get(i);
            if (key != null && index.putIfAbsent(key, i) != null) {
                repeated.add(key);
            }
        }
    }

    /**
     * The source {@code source} of a MERGE on {@code on} into the {@code format} table {@code table} of
     * {@code schema}.
     *
     * @param format    the target's format, as messages name it
     * @param source    the source rows
     * @param on        the join key columns, of both the source and the target
     * @param schema    the target's schema
     * @param table     the target, for the messages
     * @param updates   the columns a matched row's update sets; empty for none
     * @param mutates   whether a matched row is updated or deleted
     * @param maxRows   the most source rows, or null for no cap
     * @param maxBytes  the most source bytes (with {@link Limits#OVERHEAD}), or null for no cap
     * @param condition which matched rows take the matched action; null for every one
     * @param inserting the rows unmatched source rows are inserted as; null for their columns by name
     * @return the keyed source, or an Err: INVALID "&lt;format&gt; merge requires at least one join key (on)",
     * "&lt;format&gt; merge join key "&lt;column&gt;" must be a column of both the source and the target
     * (&lt;table&gt;)" or "Merge updates "&lt;column&gt;", which is not a column of &lt;table&gt;"; LIMIT for a
     * source over a cap
     */
    public static Result<Keyed, ErrorDetails> of(final String format, final Table source, final List<String> on,
            final Schema schema, final String table, final Set<String> updates, final boolean mutates,
            final Long maxRows, final Long maxBytes, final Mutations.Pair condition,
            final Mutations.Inserting inserting) {
        // A key missing from the source would read as null, classing every source row as unmatched.
        if (on.isEmpty()) {
            return Result.fail(Kind.INVALID, format + " merge requires at least one join key (on)");
        }
        for (final var column : on) {
            if (schema.field(column).isEmpty() || source.schema().field(column).isEmpty()) {
                return Result.fail(Kind.INVALID, format + " merge join key \"" + column + "\" must be a column of "
                        + "both the source and the target (" + table + ")");
            }
        }
        for (final var column : updates) {
            if (schema.field(column).isEmpty()) {
                return Result.fail(Kind.INVALID, "Merge updates \"" + column + "\", which is not a column of "
                        + table);
            }
        }
        // The source is held whole (keyed by join key) while the target streams, so it is capped: by rows, and by
        // bytes with the overhead of the index built over it.
        final var split = "pre-aggregate or split the source";
        if (maxRows != null && source.size() > maxRows) {
            return Result.fail(Kind.LIMIT, format + " merge source has " + source.size() + " rows, over the "
                    + maxRows + " cap; " + split);
        }
        if (Limits.over(source.memory(), maxBytes)) {
            return Result.fail(Kind.LIMIT, format + " merge source is " + source.memory() + " bytes (×"
                    + Limits.OVERHEAD + " overhead for the in-memory index it builds), over the " + maxBytes
                    + " cap; " + split);
        }
        return Result.ok(new Keyed(format, source, on, schema, mutates, condition, inserting));
    }

    /**
     * The source rows.
     *
     * @return the rows
     */
    public Table rows() {
        return rows;
    }

    /**
     * The rows of {@code chunk} (target rows) whose key a source row has, and that source row for each; every key
     * found is recorded, so {@link #inserts} leaves its source rows out. A matched row the condition does not hold
     * for is left out of the hits, and its source row is still not inserted.
     *
     * @param chunk a batch of target rows
     * @return the hits, or INVALID "&lt;format&gt; MERGE cardinality violation: ..." for a target row two source rows
     * match when a matched action is given, or the condition's failure
     */
    public Result<Hits, ErrorDetails> probe(final Table chunk) {
        final var targets = new ArrayList<Integer>();
        final var matches = new ArrayList<Integer>();
        final var keys = Rows.keys(chunk, on);
        for (var j = 0; j < keys.size(); j++) {
            final var key = keys.get(j);
            final var at = key == null ? null : index.get(key);
            if (at == null) {
                continue;
            }
            if (mutates && repeated.contains(key)) {
                return Result.fail(Kind.INVALID, format + " MERGE cardinality violation: multiple source rows match "
                        + "the target row with join key "
                        + (key.parts().size() == 1 ? key.parts().getFirst() : key.parts())
                        + "; dedupe the source before merging");
            }
            found.add(key);
            targets.add(j);
            matches.add(at);
        }
        final var hits = new Hits(targets.stream().mapToInt(Integer::intValue).toArray(),
                matches.stream().mapToInt(Integer::intValue).toArray());
        if (condition == null || hits.targets().length == 0) {
            return Result.ok(hits);
        }
        final var answered = Rows.guard(() -> condition.apply(Rows.pick(chunk, hits.targets()),
                Rows.pick(rows, hits.sources())));
        if (!(answered instanceof Ok<Column, ErrorDetails>(var answers))) {
            return answered.cast();
        }
        final var kept = IntStream.range(0, hits.targets().length)
                .filter(k -> Boolean.TRUE.equals(answers.value(k))).toArray();
        return Result.ok(new Hits(IntStream.of(kept).map(k -> hits.targets()[k]).toArray(),
                IntStream.of(kept).map(k -> hits.sources()[k]).toArray()));
    }

    /**
     * The source rows no probed target row matched (a key with a NULL never does), as rows of the target's schema:
     * as the {@link Mutations.Inserting} makes them, else by {@link Rows#conform}.
     *
     * @return the rows, null when there are none, or the failure to make them
     */
    public Result<Table, ErrorDetails> inserts() {
        final var picks = IntStream.range(0, sourced.size()).filter(i -> sourced.get(i) == null
                || !found.contains(sourced.get(i))).toArray();
        if (picks.length == 0) {
            return Result.ok(null);
        }
        final var unmatched = Rows.pick(rows, picks);
        return inserting == null ? Rows.conform(unmatched, schema)
                : Rows.guard(() -> inserting.apply(unmatched, schema));
    }

    /**
     * The rows of a batch whose key a source row has, each with that source row.
     *
     * @param targets the matched target rows of the batch
     * @param sources the source row each matched, in the same order
     */
    public record Hits(int[] targets, int[] sources) {
    }
}
