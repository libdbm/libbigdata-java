package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Roaring;
import com.libdbm.bigdata.format.delta.DeltaLog;
import com.libdbm.bigdata.format.delta.DeltaLog.Action;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.scan.internal.Changes;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * One run of a Delta DELETE, UPDATE or MERGE over the files of a snapshot, as {@link Changes#drive} runs it: the
 * actions it commits, gathered as files are removed, marked in their deletion vectors and written with the table's
 * partitioning. A file every row of which matches is rewritten whole, with no deletion vector. Failures throw a
 * {@link Malformed}.
 */
public final class Run implements Changes.Adapter<Add> {

    private final Commits commits;
    private final DeltaLog.Snapshot snapshot;
    private final Schema physical;
    private final Schema mapped;
    private final boolean marks;
    private final boolean checks;
    private final Function<Add, Changes.Decision> decider;
    private final long now = System.currentTimeMillis();
    private final Parts parts;
    private final Vectors.Pack pack;
    private final List<Action> actions = new ArrayList<>();
    private final Set<String> read = new LinkedHashSet<>();
    private boolean marked;

    /**
     * A run over the files of {@code snapshot}, written as the next version of {@code log}.
     *
     * @param commits  the table's commits
     * @param log      the table's log
     * @param snapshot the snapshot the statement reads
     * @param physical the log's schema
     * @param mapped   the same schema as the data files are written ({@link Commits#written}), null for a table that
     *                 does not map its columns by name
     * @param written  the files the run writes, relative to the root: its deletion vectors as they are written, and
     *                 its data files once the caller adds {@link #written}
     * @param marks    whether matched rows go into deletion vectors, rather than their files being rewritten
     * @param checks   whether the rows written are checked against the table's invariants (a DELETE writes no new
     *                 row)
     * @param decider  whether a file can be passed over, has every row matching, or must be read
     */
    public Run(final Commits commits, final DeltaLog log, final DeltaLog.Snapshot snapshot, final Schema physical,
            final Schema mapped, final List<String> written, final boolean marks, final boolean checks,
            final Function<Add, Changes.Decision> decider) {
        this.commits = commits;
        this.snapshot = snapshot;
        this.physical = physical;
        this.mapped = mapped;
        this.marks = marks;
        this.checks = checks;
        this.decider = decider;
        final var version = Malformed.unwrap(log.versions()).getLast() + 1;
        this.parts = new Parts(commits.storage(), commits.root(), commits.options().parquet(),
                mapped == null ? snapshot.metadata().partitions() : Files.written(snapshot.metadata().partitions(),
                        physical, mapped),
                version, now, commits.options().maxPartitions());
        this.pack = commits.pack(written);
    }

    @Override
    public List<Add> files() {
        return snapshot.files();
    }

    @Override
    public boolean marks(final boolean every) {
        return marks && !every;
    }

    @Override
    public Changes.Decision decide(final Add add) {
        final var decision = decider.apply(add);
        if (decision != Changes.Decision.PASS) {
            read.add(add.path());
        }
        return decision;
    }

    /**
     * The paths of the files the run read or decided by their partition values: those it did not pass over.
     *
     * @return the paths
     */
    public Set<String> read() {
        return read;
    }

    @Override
    public Stream<Live> live(final Add add) {
        return commits.live(add, physical, mapped, commits.deleted(add));
    }

    @Override
    public void remove(final Add add) {
        actions.add(Commits.remove(add, now));
    }

    @Override
    public void mark(final Add add, final Roaring positions) {
        final var deleted = commits.deleted(add);
        positions.values().forEach(deleted::add);
        actions.add(Commits.remove(add, now));
        actions.add(commits.vector(add, deleted, pack));
        marked = true;
    }

    @Override
    public void write(final Stream<Table> rows) {
        final var stored = rows.map(table -> Parts.stored(table, physical));
        final var checked = checks ? stored.map(table -> commits.checked(snapshot, table)) : stored;
        actions.addAll(parts.write(mapped == null ? checked : checked.map(table -> Files.written(table, physical,
                mapped))));
    }

    /**
     * Nothing to abandon: each data file is whole once written, and the caller removes those {@link #written}.
     */
    @Override
    public void abort() {
    }

    /**
     * The actions to commit.
     *
     * @return the actions
     */
    public List<Action> actions() {
        return actions;
    }

    /**
     * Whether a file was marked in its deletion vector.
     *
     * @return whether one was
     */
    public boolean marked() {
        return marked;
    }

    /**
     * The pack of the run's deletion vectors.
     *
     * @return the pack
     */
    public Vectors.Pack pack() {
        return pack;
    }

    /**
     * The data files the run wrote, relative to the root.
     *
     * @return the files
     */
    public List<String> written() {
        return parts.written();
    }
}
