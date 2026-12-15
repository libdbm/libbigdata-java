package com.libdbm.bigdata.scan.internal;

import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Backoff;
import com.libdbm.bigdata.core.internal.Binding;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Roaring;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.Reads;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * The row-level statements of the Delta and Iceberg mutations: a file decided by its partition values
 * ({@link #decide}), what a statement does to the rows it matches ({@link Change}), and the run over the files of a
 * table ({@link #drive}, with an {@link Adapter} each format gives). The statement run again when its commit loses is
 * {@link Backoff#again}, and the schema it is bound against {@link Binding}. Failures throw a {@link Malformed}.
 */
public final class Changes {

    private Changes() {
    }

    /**
     * Whether a data file can be passed over, has every row matching, or must be read, by its partition values.
     * When {@code reads} shows the predicate reads only {@code partitions}, it is evaluated
     * once, on the one row {@code row} builds over {@code schema} made nullable (the file's partition values, every
     * other column NULL, since the predicate does not read it): TRUE matches every row, FALSE or NULL passes the file
     * over.
     *
     * @param where      the predicate
     * @param reads      what it reads, or null when unknown
     * @param partitions the columns the file's partition values give
     * @param schema     the table schema
     * @param row        the one row of the file's partition values, over the schema it is given
     * @return the decision
     * @throws Malformed the predicate's own failure
     */
    public static Decision decide(final Mutations.Where where, final Reads reads, final Set<String> partitions,
            final Schema schema, final Function<Schema, Table> row) {
        if (reads == null || !partitions.containsAll(reads.columns())) {
            return Decision.READ;
        }
        final var open = new Schema(schema.fields().stream().map(field -> field.withNullable(true)).toList());
        return Boolean.TRUE.equals(Rows.matches(where, row.apply(open)).value(0)) ? Decision.ALL : Decision.PASS;
    }

    /**
     * The indexes of the rows of {@code rows} {@code where} matches.
     */
    private static int[] matched(final Mutations.Where where, final Table rows) {
        final var answers = Rows.matches(where, rows);
        return IntStream.range(0, rows.size()).filter(j -> Boolean.TRUE.equals(answers.value(j))).toArray();
    }

    /**
     * The indexes 0 to {@code count} - 1.
     */
    private static int[] first(final int count) {
        return IntStream.range(0, count).toArray();
    }

    /**
     * Runs {@code change} over the files of {@code adapter}, whose commit the caller makes when
     * this returns true. Each file {@link Adapter#decide} does not pass over:
     *
     * <ul>
     *   <li>with every row matching, a DELETE removes it unread, and an UPDATE marks every row and writes their new
     *       rows when the adapter {@link Adapter#marks} such a file, or rewrites it whole, removing it even when it
     *       has no live row left;</li>
     *   <li>else, when it marks, one pass marks the matched rows and writes their new rows;</li>
     *   <li>else a pass finds the matched rows, and a second rewrites the file, those rows changed.</li>
     * </ul>
     * <p>
     * A {@link Mutations.Where} is asked once of each live row. The rows {@link Change#rest} gives are written last.
     * On a failure the adapter is aborted and the failure thrown on.
     *
     * @param <F>     the type of a data file
     * @param adapter the files and how they are changed
     * @param change  what the statement does
     * @return whether anything changed
     */
    public static <F> boolean drive(final Adapter<F> adapter, final Change change) {
        final var changed = new boolean[1];
        try {
            for (final var file : adapter.files()) {
                final var decided = adapter.decide(file);
                if (decided == Decision.PASS) {
                    continue;
                }
                final var every = decided == Decision.ALL;
                if (every && change.deletes()) {
                    adapter.remove(file);
                    changed[0] = true;
                    continue;
                }
                final var positions = new Roaring();
                if (adapter.marks(every)) {
                    try (var live = adapter.live(file)) {
                        adapter.write(kept(live.map(batch -> {
                            final var picks = every ? first(batch.rows().size()) : change.match(batch.rows());
                            for (final var j : picks) {
                                positions.add(batch.position(j));
                            }
                            return picks.length == 0 ? null : change.moved(batch.rows(), picks);
                        }), changed));
                    }
                    if (positions.isEmpty()) {
                        continue;
                    }
                    adapter.mark(file, positions);
                    changed[0] = true;
                    continue;
                }
                if (!every) {
                    try (var live = adapter.live(file)) {
                        live.forEach(batch -> {
                            for (final var j : change.match(batch.rows())) {
                                positions.add(batch.position(j));
                            }
                        });
                    }
                    if (positions.isEmpty()) {
                        continue;
                    }
                }
                // A file with no live row left is removed too, writing nothing in its place.
                try (var live = adapter.live(file)) {
                    adapter.write(kept(live.map(batch -> {
                        final var picks = IntStream.range(0, batch.rows().size())
                                .filter(j -> every || positions.contains(batch.position(j))).toArray();
                        return change.rewrite(batch.rows(), picks);
                    }), changed));
                }
                adapter.remove(file);
                changed[0] = true;
            }
            final var rest = change.rest();
            if (rest != null) {
                adapter.write(kept(Stream.of(rest), changed));
            }
        } catch (final RuntimeException error) {
            adapter.abort();
            throw error;
        }
        return changed[0];
    }

    /**
     * {@code rows} without the null and empty tables, {@code changed} set by each one kept.
     */
    private static Stream<Table> kept(final Stream<Table> rows, final boolean[] changed) {
        return rows.filter(table -> table != null && table.size() > 0).peek(table -> changed[0] = true);
    }

    /**
     * What {@link #decide} and {@link Adapter#decide} decide of a data file.
     */
    public enum Decision {
        /**
         * No row of the file can match: it is passed over, unread.
         */
        PASS,
        /**
         * Every live row of the file matches: it is decided whole, unread.
         */
        ALL,
        /**
         * The file must be read.
         */
        READ
    }

    /**
     * What a row-level statement does to the rows it matches, as {@link #drive} runs it.
     */
    public sealed interface Change permits Deletion, Update, Lookup {

        /**
         * Whether matched rows are removed, with no row written in their place.
         *
         * @return whether they are
         */
        boolean deletes();

        /**
         * The indexes of the rows of {@code rows} the statement matches.
         *
         * @param rows live rows of a data file
         * @return the indexes, in order
         */
        int[] match(Table rows);

        /**
         * {@code rows}, the rows at {@code picks} (the matched ones) changed, as a rewrite of their file writes them.
         *
         * @param rows  live rows of a data file
         * @param picks the matched rows
         * @return the rows to write
         */
        Table rewrite(Table rows, int[] picks);

        /**
         * The new rows for the rows at {@code picks} (not empty) of {@code rows}, which are marked deleted, or null
         * for none.
         *
         * @param rows  live rows of a data file
         * @param picks the matched rows
         * @return the rows to write, or null
         */
        Table moved(Table rows, int[] picks);

        /**
         * The rows to write once every file is done: MERGE's inserts.
         *
         * @return the rows, or null for none
         */
        default Table rest() {
            return null;
        }

        /**
         * Whether {@code rows} hold a row the statement reads: one it matches, or, for a MERGE, one whose key is among
         * the source keys, whatever its actions.
         *
         * @param rows live rows of a data file
         * @return whether they do
         */
        default boolean reads(final Table rows) {
            return match(rows).length > 0;
        }
    }

    /**
     * One batch of a data file's live rows.
     */
    public interface Live {

        /**
         * The rows, in the table schema.
         *
         * @return the rows
         */
        Table rows();

        /**
         * The position in the file of row {@code row}.
         *
         * @param row the row, from 0 to {@code rows().size() - 1}
         * @return its position
         */
        long position(int row);
    }

    /**
     * One run of a row-level statement on the files of one table, as {@link #drive} runs it.
     *
     * @param <F> the type of a data file
     */
    public interface Adapter<F> {

        /**
         * The data files the statement may touch.
         *
         * @return the files
         */
        List<F> files();

        /**
         * Whether the matched rows of a file are marked deleted ({@link #mark}) and only their new rows written,
         * rather than their file rewritten (copy-on-write).
         *
         * @param every whether every row of the file matches, by its {@link #decide decision}
         * @return whether they are
         */
        boolean marks(boolean every);

        /**
         * Whether {@code file} can be passed over, has every row matching, or must be read.
         *
         * @param file the file
         * @return the decision
         */
        Decision decide(F file);

        /**
         * The live rows of {@code file}, a batch at a time, in position order. Close the stream.
         *
         * @param file the file
         * @return the batches
         */
        Stream<? extends Live> live(F file);

        /**
         * Removes {@code file} whole.
         *
         * @param file the file
         */
        void remove(F file);

        /**
         * Marks the rows at {@code positions} of {@code file} deleted.
         *
         * @param file      the file
         * @param positions the positions
         */
        void mark(F file, Roaring positions);

        /**
         * Writes {@code rows} (in the table schema) to new data files.
         *
         * @param rows the rows
         */
        void write(Stream<Table> rows);

        /**
         * Abandons every file the run is writing; the caller removes those written.
         */
        void abort();
    }

    /**
     * A DELETE of the rows {@code where} matches.
     *
     * @param where the predicate
     */
    public record Deletion(Mutations.Where where) implements Change {

        @Override
        public boolean deletes() {
            return true;
        }

        @Override
        public int[] match(final Table rows) {
            return matched(where, rows);
        }

        @Override
        public Table rewrite(final Table rows, final int[] picks) {
            return Rows.drop(rows, picks);
        }

        @Override
        public Table moved(final Table rows, final int[] picks) {
            return null;
        }
    }

    /**
     * An UPDATE of the rows {@code where} matches to the values {@code set} gives them. Each
     * setter sees only the matched rows, as they were.
     *
     * @param where the predicate
     * @param set   the new values of each changed column
     */
    public record Update(Mutations.Where where, Map<String, Mutations.Setter> set) implements Change {

        /**
         * The update, its setters copied.
         *
         * @param where the predicate
         * @param set   the new values of each changed column
         */
        public Update {
            set = Map.copyOf(set);
        }

        @Override
        public boolean deletes() {
            return false;
        }

        @Override
        public int[] match(final Table rows) {
            return matched(where, rows);
        }

        /**
         * {@inheritDoc}
         *
         * @throws Malformed INVALID for a setter giving a different number of values than rows
         */
        @Override
        public Table rewrite(final Table rows, final int[] picks) {
            return Malformed.unwrap(Rows.assign(rows, picks, set));
        }

        /**
         * {@inheritDoc}
         *
         * @throws Malformed INVALID for a setter giving a different number of values than rows
         */
        @Override
        public Table moved(final Table rows, final int[] picks) {
            return Malformed.unwrap(Rows.assign(picks.length == rows.size() ? rows : Rows.pick(rows, picks),
                    first(picks.length), set));
        }
    }

    /**
     * A MERGE, as {@link #drive} runs it: its source checked against the target, held to its
     * caps, and keyed by its join key columns for probing the target's rows (a decimal by value at any scale, a
     * composite key by its parts). SQL's rules: a key with a NULL part never matches, and, as in Delta, a target row
     * matching two source rows is a cardinality violation when a matched action is given; source rows sharing a key
     * that no target row has are each inserted. The source is held by the {@link Keyed} kernel a registered table's
     * MERGE shares.
     */
    public static final class Lookup implements Change {

        private final Keyed keyed;
        private final Map<String, Mutations.Pair> update;
        private final boolean delete;
        private final boolean insert;
        private final boolean mutates;
        private int[] sources = new int[0];

        /**
         * The source {@code source} of a MERGE on {@code on} into the table {@code table} of {@code schema}.
         *
         * @param format    the table's format, for the messages
         * @param source    the source rows
         * @param on        the join key columns, of both the source and the target
         * @param schema    the target's schema
         * @param table     the target, for the messages
         * @param update    the new values of each changed column for a matched row, or null for none
         * @param delete    whether a matched row is removed
         * @param insert    whether an unmatched source row is inserted
         * @param maxRows   the most source rows, or null for no cap
         * @param maxBytes  the most source bytes (with {@link Limits#OVERHEAD}), or null for no cap
         * @param condition which matched rows take the matched action; null for every one
         * @param inserting the rows unmatched source rows are inserted as; null for their columns by name
         * @throws Malformed INVALID "&lt;format&gt; merge requires at least one join key (on)", "&lt;format&gt; merge join
         *                   key "&lt;column&gt;" must be a column of both the source and the target (&lt;root&gt;)" or "Merge updates
         *                   "&lt;column&gt;", which is not a column of &lt;root&gt;"; LIMIT for a source over a cap
         */
        public Lookup(final String format, final Table source, final List<String> on, final Schema schema,
                final String table,
                final Map<String, Mutations.Pair> update, final boolean delete, final boolean insert,
                final Long maxRows, final Long maxBytes, final Mutations.Pair condition,
                final Mutations.Inserting inserting) {
            this.mutates = delete || update != null;
            this.keyed = Malformed.unwrap(Keyed.of(format, source, on, schema, table,
                    update == null ? Set.of() : update.keySet(), mutates, maxRows, maxBytes, condition, inserting));
            this.update = update == null ? null : Map.copyOf(update);
            this.delete = delete;
            this.insert = insert;
        }

        /**
         * The source rows.
         *
         * @return the rows
         */
        public Table rows() {
            return keyed.rows();
        }

        @Override
        public boolean deletes() {
            return false;
        }

        /**
         * The rows of a batch whose key a source row has, each with that source row.
         */
        private Keyed.Hits probe(final Table chunk) {
            return Malformed.unwrap(keyed.probe(chunk));
        }

        /**
         * {@code base} with the rows at {@code picks} taking each update's value from the source rows {@code at}.
         */
        private Table updated(final Table base, final int[] picks, final int[] at) {
            final var paired = Rows.pick(keyed.rows(), at);
            final var set = new HashMap<String, Mutations.Setter>();
            update.forEach((name, pair) -> set.put(name, target -> pair.apply(target, paired)));
            return Malformed.unwrap(Rows.assign(base, picks, set));
        }

        /**
         * {@inheritDoc} None when no matched action is given; every key found is still recorded.
         *
         * @throws Malformed INVALID for a cardinality violation
         */
        @Override
        public int[] match(final Table rows) {
            final var hits = probe(rows);
            sources = hits.sources();
            return mutates ? hits.targets() : new int[0];
        }

        @Override
        public boolean reads(final Table rows) {
            return probe(rows).targets().length > 0;
        }

        @Override
        public Table rewrite(final Table rows, final int[] picks) {
            final var hits = probe(rows);
            return delete ? Rows.drop(rows, hits.targets()) : updated(rows, hits.targets(), hits.sources());
        }

        @Override
        public Table moved(final Table rows, final int[] picks) {
            return delete ? null : updated(Rows.pick(rows, picks), first(picks.length), sources);
        }

        /**
         * {@inheritDoc} The source rows no target row matched (a key with a NULL never does), as rows of the target's
         * schema, when inserting.
         *
         * @throws Malformed INVALID for a source column the target lacks, or a value its column cannot hold
         */
        @Override
        public Table rest() {
            return insert ? Malformed.unwrap(keyed.inserts()) : null;
        }
    }
}
