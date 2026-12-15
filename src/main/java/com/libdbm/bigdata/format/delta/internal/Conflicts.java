package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.delta.DeltaLog;
import com.libdbm.bigdata.format.delta.DeltaLog.Action;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.DeltaLog.Remove;
import com.libdbm.bigdata.format.delta.DeltaLog.Snapshot;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The conflict rule of a transaction's commit to a Delta table, as the Dart library's: what the transaction staged
 * over its pin, against the commits won since.
 */
public final class Conflicts {

    private Conflicts() {
    }

    /**
     * Why the commits won since {@code base} conflict with {@code actions}, made against {@code base} by statements
     * that each read what a footprint of {@code footprints} holds, or empty when they do not. One conflicts when it
     *
     * <ul>
     *   <li>holds a {@code protocol} or {@code metaData} action;</li>
     *   <li>removed a file {@code actions} removes, or a file of {@code base} a statement read;</li>
     *   <li>added a data file ({@code dataChange} true) that may hold a row a statement's predicate matches: one its
     *       statistics do not rule out by the footprint's filter, and whose live rows the footprint matches.</li>
     * </ul>
     *
     * <p>Under {@code delta.isolationLevel = WriteSerializable} the files a commit marked a blind append
     * ({@code commitInfo.isBlindAppend} true) added are not checked; under {@code Serializable}, the default, every
     * one is. A commit that does not say it is blind is not, as Delta reads it.
     *
     * @param log        the table's log, read afresh
     * @param base       the snapshot the transaction pinned
     * @param actions    the actions the transaction commits
     * @param footprints what its statements read
     * @return why they conflict, to follow "a commit", or empty; UNSUPPORTED for another isolation level, or the
     * failure reading the log or a file
     */
    public static Result<Optional<String>, ErrorDetails> check(final DeltaLog log, final Snapshot base,
            final List<Action> actions, final List<Footprint> footprints) {
        return Malformed.capture(() -> conflict(log, base, actions, footprints));
    }

    private static Optional<String> conflict(final DeltaLog log, final Snapshot base, final List<Action> actions,
            final List<Footprint> footprints) {
        log.refresh();
        final var fresh = Malformed.unwrap(log.snapshot(null, null));
        if (fresh.version() == base.version()) {
            return Optional.empty();
        }
        final var serial = !writeSerializable(log, base);
        final var blind = new HashSet<String>();
        final var directory = Malformed.unwrap(log.root().child("_delta_log"));
        for (var version = base.version() + 1; version <= fresh.version(); version++) {
            final var changed = new boolean[1];
            final var marked = new boolean[1];
            final var added = new HashSet<String>();
            Replay.commit(log.storage(), Malformed.unwrap(directory.child(Replay.name(version))), line -> {
                if (line.isBlank()) {
                    return;
                }
                final var object = Actions.object(line);
                if (object.containsKey("protocol") || object.containsKey("metaData")) {
                    changed[0] = true;
                }
                if (object.get("commitInfo") instanceof Map<?, ?> info && Boolean.TRUE.equals(info.get(
                        "isBlindAppend"))) {
                    marked[0] = true;
                }
                if (object.get("add") instanceof Map<?, ?> add && add.get("path") instanceof String path) {
                    added.add(path);
                }
            });
            if (changed[0]) {
                return Optional.of("changed the protocol or metadata");
            }
            if (!serial && marked[0]) {
                blind.addAll(added);
            }
        }
        final var live = new HashSet<String>();
        fresh.files().forEach(file -> live.add(file.key()));
        for (final var action : actions) {
            if (action instanceof Remove remove && !live.contains(remove.key())) {
                return Optional.of("removed a file this mutation removes");
            }
        }
        final var known = new HashSet<String>();
        base.files().forEach(file -> known.add(file.key()));
        for (final var footprint : footprints) {
            for (final var file : base.files()) {
                if (footprint.files().contains(file.path()) && !live.contains(file.key())) {
                    return Optional.of("removed a file this mutation read");
                }
            }
            for (final Add add : fresh.files()) {
                if (known.contains(add.key()) || !add.change() || blind.contains(add.path())) {
                    continue;
                }
                if (footprint.filter() != null && !Files.mayMatch(add, footprint.filter(), footprint.schema(),
                        footprint.mapped() == null ? footprint.schema() : footprint.mapped(), Map.of())) {
                    continue;
                }
                if (footprint.matches().test(add)) {
                    return Optional.of("added a row this mutation would have read");
                }
            }
        }
        return Optional.empty();
    }

    /**
     * Whether the table at {@code base} is written under {@code WriteSerializable}, rather than {@code Serializable}.
     *
     * @throws Malformed UNSUPPORTED for another level
     */
    private static boolean writeSerializable(final DeltaLog log, final Snapshot base) {
        final var level = base.metadata().configuration().get("delta.isolationLevel");
        if (level == null || "Serializable".equals(level)) {
            return false;
        }
        if ("WriteSerializable".equals(level)) {
            return true;
        }
        throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Delta table " + log.root()
                + " has delta.isolationLevel=" + level + "; this library writes under Serializable or "
                + "WriteSerializable"));
    }
}
