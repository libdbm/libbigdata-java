package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.delta.internal.Checkpoints;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The cost of reading the log: an append replays the log once and asOf reads each commit once, up to its target,
 * and {@code _last_checkpoint} is written and read. Operations are counted on a {@link MemoryStorage} through a
 * {@link Fault}: one listing an operation, one pointer read a fold, the snapshot memo carried past a concurrent commit
 * and dropped by a recovered one, and the checkpoint read projected to the action columns.
 */
@Timeout(60)
class LogCostTests {

    private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64)));

    private static final Location ROOT = Location.parse("mem://b/t").value();

    private static final Pattern COMMIT = Pattern.compile("^\\d{20}\\.json$");

    private static final String LOG = "_delta_log";

    /**
     * A table of {@code commits} one-row appends in memory.
     */
    static MemoryStorage build(final int commits) {
        final var storage = new MemoryStorage();
        append(storage, 0, commits);
        return storage;
    }

    /**
     * Appends one-row commits of ids {@code from} up to {@code to}.
     */
    static void append(final Storage storage, final long from, final long to) {
        for (var i = from; i < to; i++) {
            ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, ROOT, ok(Table.rows("t",
                    List.of(Map.of("id", i)), SCHEMA))));
        }
    }

    /**
     * A table of {@code commits} one-row appends in memory, with each storage operation after the build counted by
     * operation and file name.
     */
    static Counted counted(final int commits) {
        final var counts = new ConcurrentHashMap<String, AtomicLong>();
        final var on = new AtomicBoolean();
        final var storage = new MemoryStorage((operation, location) -> {
            if (on.get()) {
                counts.computeIfAbsent(operation + " " + location.name(), key -> new AtomicLong()).incrementAndGet();
            }
            return Optional.empty();
        });
        append(storage, 0, commits);
        on.set(true);
        return new Counted(storage, counts);
    }

    /**
     * The text of {@code location} in {@code storage}.
     */
    static String text(final Storage storage, final Location location) {
        try (var input = ok(storage.open(location))) {
            return new String(ok(input.read(0, (int) input.length())), StandardCharsets.UTF_8);
        }
    }

    /**
     * Deletes the commits before {@code version}, as another engine's log cleanup does.
     */
    static void clean(final Storage storage, final long version) {
        for (var v = 0L; v < version; v++) {
            ok(storage.delete(ROOT.child("_delta_log/" + Replay.name(v)).value()));
        }
    }

    /**
     * The table at {@code ROOT}, read through {@code storage}.
     */
    static Result<Table, ErrorDetails> read(final Storage storage) {
        return new DeltaReader(DeltaOptions.defaults()).read(storage, ROOT, ScanOptions.defaults());
    }

    /**
     * The Parquet columns a fold of the latest version reads, through the checkpoint at version 10.
     */
    private static long columns(final Storage storage) {
        final var counters = new Counters();
        counters.measure(() -> ok(new DeltaLog(storage, ROOT).snapshot(null, null)));
        return counters.columns.get();
    }

    @Test
    void testLastCheckpointNamesACheckpointAListingMissed() {
        final var storage = build(12);
        assertTrue(text(storage, ROOT.child("_delta_log/" + Checkpoints.POINTER).value()).contains("\"version\":10"));
        // Delete the commits the checkpoint covers, and hide the checkpoint from listings: only the pointer can lead
        // a reader to it.
        clean(storage, 10);
        final var hidden = new Unlisted(storage, ".checkpoint.parquet");
        assertEquals(12, ok(read(hidden)).size());
    }

    @Test
    void testAnAppendReplaysTheLogOnce() {
        final var counted = counted(25);
        append(counted.storage(), 99, 100);
        // The commits after the checkpoint at version 20, each opened once, and the checkpoint once.
        final var commits = counted.commits();
        assertEquals(4, commits.size(), commits.toString());
        assertTrue(commits.values().stream().allMatch(count -> count == 1), commits.toString());
        assertEquals(1, counted.count(Fault.Operation.OPEN, Checkpoints.name(20)), counted.counts().toString());
    }

    @Test
    void testAsOfReadsEachCommitOnceUpToItsTarget() {
        final var counted = counted(64);
        assertEquals(64, ok(new DeltaLog(counted.storage(), ROOT).versions()).size());
        counted.clear();
        // A moment past every commit: commits made within a millisecond are adjusted a millisecond apart, so the
        // last may be stamped past the moment the writes ended.
        final var table = ok(new DeltaReader(DeltaOptions.builder().asOf(Instant.now().plusSeconds(60)).build())
                .read(counted.storage(), ROOT, ScanOptions.defaults()));
        assertEquals(64, table.size());
        // Each commit once for its timestamp, and the replay from the checkpoint at 60 reading the last three again.
        final var read = counted.commits().values().stream().mapToLong(Long::longValue).sum();
        assertTrue(read <= 67, counted.commits().toString());
    }

    @Test
    void testAnAppendListsTheLogOnceAnOperationAndReadsThePointerOnceAFold() {
        final var counted = counted(25);
        append(counted.storage(), 99, 100);
        // The write's start and the coordinator's attempt each list the log once for whether it exists and once for
        // its commits and checkpoints together; the coordinator's build is the start's fold.
        assertEquals(4, counted.count(Fault.Operation.LIST, LOG));
        assertEquals(1, counted.count(Fault.Operation.OPEN, Checkpoints.POINTER));
        assertEquals(1, counted.count(Fault.Operation.READ, Checkpoints.name(20)));
    }

    @Test
    void testALatestReadListsTheLogOnce() {
        final var counted = counted(26);
        assertEquals(26, ok(read(counted.storage())).size());
        assertEquals(1, counted.count(Fault.Operation.LIST, LOG));
        assertEquals(1, counted.count(Fault.Operation.OPEN, Checkpoints.POINTER));
        assertEquals(5, counted.commits().size(), counted.commits().toString());
        assertEquals(1, counted.count(Fault.Operation.OPEN, Checkpoints.name(20)));
    }

    @Test
    void testAFoldCarriesOnPastAConcurrentCommit() {
        final var counted = counted(23);
        final var log = new DeltaLog(counted.storage(), ROOT);
        assertEquals(22, ok(log.snapshot(null, null)).version());
        // Another writer, through another log, commits two versions; this log sees them once it lists again.
        append(counted.storage(), 23, 25);
        counted.clear();
        assertEquals(22, ok(log.snapshot(null, null)).version());
        log.refresh();
        final var snapshot = ok(log.snapshot(null, null));
        assertEquals(24, snapshot.version());
        // Only the commits past the last fold are read: no checkpoint, no commit before them.
        assertEquals(Set.of(Replay.name(23), Replay.name(24)), counted.commits().keySet());
        assertEquals(0, counted.count(Fault.Operation.OPEN, Checkpoints.name(20)));
        assertEquals(ok(new DeltaLog(counted.storage(), ROOT).snapshot(null, null)), snapshot);
        // An earlier version is folded anew.
        assertEquals(ok(new DeltaLog(counted.storage(), ROOT).snapshot(21L, null)), ok(log.snapshot(21L, null)));
    }

    @Test
    void testAFoldPastANewerCheckpointStartsFromIt() {
        final var counted = counted(19);
        final var log = new DeltaLog(counted.storage(), ROOT);
        assertEquals(18, ok(log.snapshot(null, null)).version());
        // Version 20 is checkpointed: a fold past it starts from that checkpoint, as a fold with no memo does.
        append(counted.storage(), 19, 22);
        counted.clear();
        log.refresh();
        final var snapshot = ok(log.snapshot(null, null));
        assertEquals(1, counted.count(Fault.Operation.OPEN, Checkpoints.name(20)));
        assertEquals(Set.of(Replay.name(21)), counted.commits().keySet());
        assertEquals(ok(new DeltaLog(counted.storage(), ROOT).snapshot(null, null)), snapshot);
    }

    @Test
    void testTheCommitsAreReadEightAhead() {
        final var flight = new AtomicLong();
        final var most = new AtomicLong();
        final var on = new AtomicBoolean();
        final var storage = new MemoryStorage((operation, location) -> {
            if (on.get() && operation == Fault.Operation.OPEN && COMMIT.matcher(location.name()).matches()) {
                most.accumulateAndGet(flight.incrementAndGet(), Math::max);
                try {
                    Thread.sleep(50);
                } catch (final InterruptedException error) {
                    Thread.currentThread().interrupt();
                }
                flight.decrementAndGet();
            }
            return Optional.empty();
        });
        append(storage, 0, 10);
        on.set(true);
        assertEquals(9, ok(new DeltaLog(storage, ROOT).snapshot(null, null)).version());
        assertEquals(Replay.AHEAD, most.get());
    }

    @Test
    void testARecoveredCommitIsFoldedAgain(@TempDir final Path directory) throws IOException {
        final var path = directory.resolve("t");
        final var root = Location.file(path.toString());
        final var writer = new DeltaWriter(DeltaOptions.defaults());
        ok(writer.write(LOCAL, root, ok(Table.rows("t", List.of(Map.of("id", 0L)), SCHEMA))));
        // What a crashed writer of an earlier version leaves: an empty last commit, read as a version of no actions.
        Files.createFile(path.resolve("_delta_log").resolve(Replay.name(1)));
        final var log = new DeltaLog(LOCAL, root);
        assertEquals(1, ok(log.snapshot(null, null)).files().size());
        ok(log.recover(1));
        assertFalse(Files.exists(path.resolve("_delta_log").resolve(Replay.name(1))));
        // Version 1 is written again, with a file.
        ok(writer.write(LOCAL, root, ok(Table.rows("t", List.of(Map.of("id", 1L)), SCHEMA))));
        log.refresh();
        final var snapshot = ok(log.snapshot(null, null));
        assertEquals(1, snapshot.version());
        assertEquals(2, snapshot.files().size());
    }

    @Test
    void testACheckpointIsReadForItsActionColumnsOnly() {
        final var storage = build(11);
        final var checkpoint = ROOT.child("_delta_log/" + Checkpoints.name(10)).value();
        final var before = columns(storage);
        final var expected = ok(new DeltaLog(storage, ROOT).snapshot(null, null));
        // The checkpoint rewritten with a column of its own, as a writer keeping commitInfo in it does.
        final var original = ok(new ParquetReader(ParquetOptions.defaults()).read(storage, checkpoint,
                ScanOptions.defaults()));
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < original.size(); i++) {
            final var row = new LinkedHashMap<>(original.row(i));
            row.put("commitInfo", "written by another engine");
            rows.add(row);
        }
        final var fields = new ArrayList<>(Checkpoints.SCHEMA.fields());
        fields.add(Field.of("commitInfo", DataType.STRING));
        ok(storage.delete(checkpoint));
        ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, checkpoint, ok(Table.rows("checkpoint", rows,
                new Schema(fields)))));
        assertEquals(before, columns(storage));
        assertEquals(expected, ok(new DeltaLog(storage, ROOT).snapshot(null, null)));
    }

    /**
     * A storage and the operations counted on it.
     *
     * @param storage the storage
     * @param counts  the count of each operation, by {@code "OPERATION name"}
     */
    record Counted(MemoryStorage storage, Map<String, AtomicLong> counts) {

        /**
         * How many times {@code operation} ran on a file named {@code name}.
         */
        long count(final Fault.Operation operation, final String name) {
            final var count = counts.get(operation + " " + name);
            return count == null ? 0 : count.get();
        }

        /**
         * The commit files opened, by name, with how many times each was.
         */
        Map<String, Long> commits() {
            final var opened = new TreeMap<String, Long>();
            counts.forEach((key, value) -> {
                final var name = key.substring(key.indexOf(' ') + 1);
                if (key.startsWith(Fault.Operation.OPEN + " ") && COMMIT.matcher(name).matches()) {
                    opened.put(name, value.get());
                }
            });
            return opened;
        }

        /**
         * Forgets the counts so far.
         */
        void clear() {
            counts.clear();
        }
    }

    /**
     * {@code inner}, with the objects whose names end in {@code suffix} left out of listings, as an object store's
     * listing that has not caught up leaves them out.
     *
     * @param inner  the storage
     * @param suffix the end of the names left out
     */
    record Unlisted(Storage inner, String suffix) implements Storage {

        @Override
        public String scheme() {
            return inner.scheme();
        }

        @Override
        public Result<Input, ErrorDetails> open(final Location location) {
            return inner.open(location);
        }

        @Override
        public Result<Output, ErrorDetails> create(final Location location) {
            return inner.create(location);
        }

        @Override
        public Result<Void, ErrorDetails> publish(final Location location, final byte[] bytes) {
            return inner.publish(location, bytes);
        }

        @Override
        public Stream<Result<Entry, ErrorDetails>> list(final Location prefix, final boolean recursive) {
            return inner.list(prefix, recursive).filter(entry -> !entry.ok()
                    || !entry.value().location().name().endsWith(suffix));
        }

        @Override
        public Result<Optional<Entry>, ErrorDetails> stat(final Location location) {
            return inner.stat(location);
        }

        @Override
        public Result<Void, ErrorDetails> delete(final Location location) {
            return inner.delete(location);
        }

        @Override
        public Result<Location, ErrorDetails> confine(final Location root, final Location location) {
            return inner.confine(root, location);
        }
    }
}
