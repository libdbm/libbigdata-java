package org.libdbm.bigdata.format.delta.internal;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.core.Schema;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.core.internal.Binding;
import org.libdbm.bigdata.core.internal.Limits;
import org.libdbm.bigdata.core.internal.Malformed;
import org.libdbm.bigdata.format.delta.DeltaLog;
import org.libdbm.bigdata.format.delta.DeltaLog.Action;
import org.libdbm.bigdata.format.delta.DeltaLog.Add;
import org.libdbm.bigdata.scan.Mutations;
import org.libdbm.bigdata.scan.internal.Keyed;
import org.libdbm.bigdata.scan.internal.Rows;

import java.util.*;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * A Delta MERGE. The source is held whole by the {@link Keyed} kernel: keyed by the canonical value of its join key (a
 * decimal by value at any scale, a composite key by its parts, a key with a NULL part never matching), under the row
 * and byte caps; each target batch is probed as a whole, each {@link Mutations.Pair} called once on the matched target
 * rows and their source rows as two aligned tables, and the unmatched source rows are inserted at the end with the
 * table's partitioning. Writing follows the table: by deletion vectors when it has the feature (only the matched rows
 * rewritten), else by copy-on-write (each file holding a match rewritten whole). A target file whose stats lie outside
 * the range of the source's keys is passed over unread. Failures throw a {@link Malformed}.
 */
public final class Merges {

    private final Commits commits;
    private final List<String> on;
    private final Map<String, Mutations.Pair> update;
    private final boolean delete;
    private final List<String> written;
    private final Keyed keyed;

    /**
     * A merge of the {@code keyed} source.
     */
    private Merges(final Commits commits, final List<String> on, final Map<String, Mutations.Pair> update,
                   final boolean delete, final List<String> written, final Keyed keyed) {
        this.commits = commits;
        this.on = on;
        this.update = update;
        this.delete = delete;
        this.written = written;
        this.keyed = keyed;
    }

    /**
     * Merges {@code source} into the table: a matched target row for which {@code condition} holds takes
     * {@code update}'s values or, when {@code delete}, is removed; an unmatched source row is inserted, as
     * {@code inserting} makes it, when {@code insert}. Two source rows sharing a key are a cardinality violation only
     * when a target row matches them and a matched action is given; otherwise each is inserted.
     *
     * @param commits   the table's commits
     * @param log       the table's log
     * @param source    the rows to merge
     * @param on        the key columns
     * @param update    the new values of each changed column for a matched row; null for none
     * @param delete    whether a matched row is removed
     * @param insert    whether an unmatched source row is inserted
     * @param condition which matched rows take the matched action; null for every one
     * @param inserting the rows unmatched source rows are inserted as; null for their columns by name
     * @param maxRows   the most source rows, or null for no cap
     * @param maxBytes  the most source bytes (with {@link Limits#OVERHEAD}), or null for no cap
     * @param written   the files the merge writes, relative to the root, recorded as they are written
     * @param binding   the schema the statement is bound against, which the target's is checked against
     * @return the committed version, empty when nothing changed, or the commit's failure
     * @throws Malformed INVALID for no keys, a key missing from either side, an updated column the target lacks, or a
     *                   cardinality violation; LIMIT for a source over a cap; CONFLICT when the target's schema is not the bound
     *                   one; and the failures of a mutation
     */
    public static Result<OptionalLong, ErrorDetails> merge(final Commits commits, final DeltaLog log,
                                                           final Table source, final List<String> on, final Map<String, Mutations.Pair> update, final boolean delete,
                                                           final boolean insert, final Mutations.Pair condition, final Mutations.Inserting inserting,
                                                           final Long maxRows, final Long maxBytes, final List<String> written, final Binding binding) {
        final var snapshot = Malformed.unwrap(log.snapshot(null, null));
        commits.writable(snapshot, false);
        final var physical = Schemas.fromJSON(snapshot.metadata().schema());
        final var schema = Times.logical(physical);
        final var root = commits.root();
        Malformed.unwrap(binding.check(schema, "Delta", root.toString()));
        final var keyed = Malformed.unwrap(Keyed.of("Delta", source, on, schema, root.toString(),
                update == null ? Set.of() : update.keySet(), delete || update != null, maxRows, maxBytes, condition,
                inserting));
        return new Merges(commits, on, update, delete, written, keyed).write(log, snapshot, physical, insert);
    }

    /**
     * Writes the merge into the files of {@code snapshot} and commits it.
     */
    private Result<OptionalLong, ErrorDetails> write(final DeltaLog log, final DeltaLog.Snapshot snapshot,
                                                     final Schema physical, final boolean insert) {
        final var schema = Times.logical(physical);
        final var root = commits.root();
        final var now = System.currentTimeMillis();
        final var version = Malformed.unwrap(log.versions()).getLast() + 1;
        final var parts = new Parts(commits.storage(), root, commits.options().parquet(),
                snapshot.metadata().partitions(), version, now, commits.options().maxPartitions());
        final var vectors = Commits.vectors(snapshot);
        // A target file whose stats lie outside the source's key range holds no match, so it is passed over unread.
        final var window = Files.prunable(Rows.range(keyed.rows(), on, schema).orElse(null), physical);
        final var mutates = delete || update != null;
        final var pack = commits.pack(written);
        final var actions = new ArrayList<Action>();
        try {
            for (final var add : snapshot.files()) {
                if (window != null && !Files.mayMatch(add, window, physical)) {
                    continue;
                }
                if (vectors) {
                    actions.addAll(vectored(snapshot, add, physical, parts, now, mutates, pack));
                    continue;
                }
                // Copy-on-write: a probe pass finds the matched keys (which every file contributes to, for the
                // inserts) and whether this file changes; only a changed file is rewritten.
                final var changed = new boolean[1];
                try (var live = commits.live(add, physical, commits.deleted(add))) {
                    live.forEach(part -> changed[0] |= probe(part.rows()).targets().length > 0 && mutates);
                }
                if (!changed[0]) {
                    continue;
                }
                try (var live = commits.live(add, physical, commits.deleted(add))) {
                    final var replacements = parts.write(live.map(part -> commits.checked(snapshot,
                            Parts.stored(act(part.rows(), probe(part.rows()), false), physical))));
                    actions.add(Commits.remove(add, now));
                    actions.addAll(replacements);
                }
            }
            final var inserts = insert ? Malformed.unwrap(keyed.inserts()) : null;
            if (inserts != null) {
                actions.addAll(parts.write(Stream.of(commits.checked(snapshot, Parts.stored(inserts, physical)))));
            }
        } finally {
            // Recorded even when the merge fails, so the cleanup removes the files already written.
            written.addAll(parts.written());
        }
        if (actions.isEmpty()) {
            return Result.ok(OptionalLong.empty());
        }
        return commits.mutate(log, actions, written, pack, snapshot, window, physical).map(OptionalLong::of);
    }

    /**
     * The actions that merge into {@code add} by its deletion vector, in one pass: each matched row goes into the
     * vector, and its updated row (none when deleting) to a new file. Empty when nothing matched or nothing mutates.
     */
    private List<Action> vectored(final DeltaLog.Snapshot snapshot, final Add add, final Schema physical,
                                  final Parts parts, final long now, final boolean mutates, final Vectors.Pack pack) {
        final var deleted = commits.deleted(add);
        final var hit = new boolean[1];
        final List<Add> updated;
        try (var live = commits.live(add, physical, deleted)) {
            updated = parts.write(live.map(part -> {
                final var hits = probe(part.rows());
                if (!mutates || hits.targets().length == 0) {
                    return Table.empty("delta", physical);
                }
                hit[0] = true;
                for (final var j : hits.targets()) {
                    deleted.add(part.position(j));
                }
                return commits.checked(snapshot, Parts.stored(act(part.rows(), hits, true), physical));
            }));
        }
        if (!hit[0]) {
            return List.of();
        }
        final var actions = new ArrayList<Action>();
        actions.add(Commits.remove(add, now));
        actions.add(commits.vector(add, deleted, pack));
        actions.addAll(updated);
        return actions;
    }

    /**
     * The live rows of {@code chunk} whose key is in the source and for which the condition holds, each with its
     * source row; every key found is recorded. A target row matching two source rows is INVALID when a
     * matched action is given.
     */
    private Keyed.Hits probe(final Table chunk) {
        return Malformed.unwrap(keyed.probe(chunk));
    }

    /**
     * The rows of {@code chunk} a matched action leaves to write: without the matched rows when deleting, else with
     * them updated. {@code only} keeps just the matched rows (the deletion-vector strategy).
     */
    private Table act(final Table chunk, final Keyed.Hits hits, final boolean only) {
        final var keep = only ? hits.targets() : IntStream.range(0, chunk.size()).toArray();
        if (delete) {
            final var dropped = new HashSet<Integer>();
            for (final var j : hits.targets()) {
                dropped.add(j);
            }
            final var left = IntStream.of(keep).filter(j -> !dropped.contains(j)).toArray();
            return Malformed.unwrap(Table.of("delta", chunk.columns(), chunk.schema())).filter(left);
        }
        final var base = only ? Rows.pick(chunk, hits.targets()) : chunk;
        final var picks = only ? IntStream.range(0, hits.targets().length).toArray() : hits.targets();
        final var paired = Rows.pick(keyed.rows(), hits.sources());
        final var set = new HashMap<String, Mutations.Setter>();
        update.forEach((name, pair) -> set.put(name, target -> pair.apply(target, paired)));
        return Malformed.unwrap(Rows.assign(base, picks, set));
    }
}
