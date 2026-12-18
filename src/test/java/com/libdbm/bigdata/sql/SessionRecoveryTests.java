package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaCoordinator;
import com.libdbm.bigdata.format.delta.DeltaLog;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriteMode;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.delta.internal.DeltaParticipant;
import com.libdbm.bigdata.format.iceberg.IcebergBackend;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.format.iceberg.internal.IcebergParticipant;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.internal.Participant;
import com.libdbm.bigdata.storage.Decision;
import com.libdbm.bigdata.storage.LocalCatalog;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Logged;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Mount;
import com.libdbm.bigdata.storage.Resolution;
import com.libdbm.bigdata.storage.StorageTransactionLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Recovery of the transaction log, ported from the Dart library's {@code recovery_test.dart}: a fresh engine on the
 * same log finishes a committed transaction and undoes one that never decided, through the backend each record names.
 * A commit a process prepared and then stopped is made here in the process: its participant prepares, then frees what
 * its backend holds, as a process's exit does, and keeps its staged commit.
 */
@Timeout(60)
class SessionRecoveryTests {

    private static final Duration WAIT = Duration.ofSeconds(10);

    /**
     * A clock the tests move.
     */
    private static final class Hands extends Clock {

        private volatile Instant now = Instant.now();

        void move(final Duration amount) {
            now = now.plus(amount);
        }

        @Override
        public Instant instant() {
            return now;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(final ZoneId zone) {
            return this;
        }
    }

    @TempDir
    Path temporary;

    private Path directory;
    private Hands clock;
    private Recorder log;
    private final List<SQLEngine> engines = new ArrayList<>();

    @BeforeEach
    void setup() throws IOException {
        directory = temporary.toRealPath();
        clock = new Hands();
        log = new Recorder(new StorageTransactionLog(new MemoryStorage(), Location.parse("mem://log/transactions")
                .value(), Duration.ofMinutes(5), clock));
    }

    @AfterEach
    void teardown() {
        engines.forEach(SQLEngine::close);
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    private static Table rows(final Long... values) {
        return ok(Table.rows("t", List.of(values).stream().map(value -> Map.<String, Object>of("n", value))
                .toList()));
    }

    /**
     * A fresh engine on the log, its opening recovery waited for.
     */
    private SQLEngine fresh(final boolean readOnly, final Object... context) throws InterruptedException {
        final var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(readOnly).transactions(log).clock(clock)
                .context(Context.of(context)).mounts(List.of(new Mount(new LocalStorage(), Location.file(directory
                        .toString()))))
                .build()));
        engines.add(engine);
        engine.opened();
        return engine;
    }

    private SQLEngine fresh() throws InterruptedException {
        return fresh(false);
    }

    private List<Logged> pending() {
        return log.pending().map(Results::ok).toList();
    }

    /**
     * The records of transaction {@code id} over {@code entries}, as a coordinator leaves them: the intent, the locks,
     * the prepared record when {@code prepared}, and {@code decision}, or none when null.
     */
    private void record(final String id, final List<Map<String, Object>> entries, final boolean prepared,
            final Decision decision) {
        final var keys = entries.stream().map(entry -> (String) entry.get("key")).toList();
        final var targets = entries.stream().map(entry -> {
            final var target = new HashMap<>(entry);
            target.remove("token");
            return (Object) target;
        }).toList();
        ok(log.intend(id, Map.of("keys", keys, "targets", targets, "written", List.of())));
        ok(log.lock(id, keys));
        if (prepared) {
            ok(log.prepare(id, Map.of("participants", entries)));
        }
        if (decision != null) {
            ok(log.decide(id, decision));
        }
    }

    private LocalCatalog registry() {
        return new LocalCatalog(Location.file(directory.resolve("registry.json").toString()));
    }

    private DeltaCoordinator coordinator(final String name) {
        final var filesystem = DeltaCoordinator.filesystem(3);
        return switch (name) {
            case "filesystem" -> filesystem;
            case "locked" -> DeltaCoordinator.locked(filesystem, WAIT);
            default -> DeltaCoordinator.catalog(registry(), filesystem);
        };
    }

    private IcebergBackend backend(final String name) {
        return switch (name) {
            case "filesystem" -> IcebergBackend.filesystem();
            case "locked" -> IcebergBackend.locked(WAIT);
            default -> IcebergBackend.catalog(registry());
        };
    }

    /**
     * Appends {@code values} to the Delta table {@code name} through {@code coordinator}.
     */
    private void append(final String name, final DeltaCoordinator coordinator, final Long... values) {
        ok(new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.APPEND).coordinator(coordinator).build())
                .write(new LocalStorage(), at(name), rows(values)));
    }

    /**
     * Freed as a stopped process's are, its staged commit kept: the record entry of {@code participant}.
     */
    private static Map<String, Object> stopped(final Participant participant) {
        ok(participant.prepare());
        ok(participant.release());
        return participant.record();
    }

    /**
     * A Delta table {@code d} at version 0, and transaction {@code id}'s commit of version 1 prepared through
     * {@code coordinator} by a process that then stopped, as its record entry.
     */
    private Map<String, Object> delta(final String id, final DeltaCoordinator coordinator) {
        final var storage = new LocalStorage();
        final var root = at("d");
        append("d", coordinator, 1L);
        final var options = DeltaOptions.builder().coordinator(coordinator).build();
        final var pin = new com.libdbm.bigdata.format.delta.internal.Pin(storage, root, ok(new DeltaLog(storage, root)
                .snapshot(null, null)));
        ok(com.libdbm.bigdata.format.delta.internal.Stager.mutations(storage, root, options, pin).insert(rows(2L)));
        return stopped(DeltaParticipant.of(pin, storage, root, coordinator, id));
    }

    /**
     * An Iceberg table {@code i} written through {@code backend}, and transaction {@code id}'s next metadata version
     * prepared through it by a process that then stopped, as its record entry.
     */
    private Map<String, Object> iceberg(final String id, final IcebergBackend backend) {
        final var storage = new LocalStorage();
        final var root = at("i");
        final var options = IcebergOptions.defaults().toBuilder().backend(backend).build();
        ok(new IcebergWriter(options).write(storage, root, rows(1L)));
        final var pin = new com.libdbm.bigdata.format.iceberg.internal.Pin(ok(backend.current(storage, root, false))
                .orElseThrow());
        ok(com.libdbm.bigdata.format.iceberg.internal.Stager.mutations(storage, root, options, pin).insert(rows(
                2L)));
        return stopped(IcebergParticipant.of(pin, storage, root, backend, options, id));
    }

    /**
     * Transaction {@code id}'s staged write of {@code out.csv}, holding {@code n} and 2, as a stopped process leaves
     * it, as its record entry.
     */
    private Map<String, Object> file(final String id) {
        final var pending = ok(new LocalStorage().prepare(at("out.csv"), id, false));
        ok(pending.write("n\n2".getBytes(StandardCharsets.UTF_8)));
        final var prepared = ok(pending.stage());
        return Map.of("key", at("out.csv").toString(), "kind", "file", "token", prepared.token());
    }

    private List<Long> versions(final String name) {
        return ok(new DeltaLog(new LocalStorage(), at(name)).versions());
    }

    private long version(final IcebergBackend backend) {
        return ok(backend.current(new LocalStorage(), at("i"), false)).orElseThrow().version();
    }

    /**
     * The staged objects under the directory.
     */
    private List<Path> staged() throws IOException {
        try (Stream<Path> files = Files.walk(directory)) {
            return files.filter(file -> file.toString().endsWith(".staged")).toList();
        }
    }

    private static void permissions(final Path path, final String value) throws IOException {
        Files.setPosixFilePermissions(path, PosixFilePermissions.fromString(value));
    }

    @ParameterizedTest
    @ValueSource(strings = {"filesystem", "locked", "catalog"})
    void testADeltaCommittedRecordIsRolledForward(final String name) throws Exception {
        final var coordinator = coordinator(name);
        record("tx1", List.of(delta("tx1", coordinator)), true, Decision.COMMITTED);
        fresh();
        assertEquals(List.of(0L, 1L), versions("d"));
        assertTrue(pending().isEmpty());
        assertTrue(staged().isEmpty());
        // The table's lock, and any registry reservation, is free.
        append("d", coordinator, 2L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"filesystem", "locked", "catalog"})
    void testADeltaUndecidedRecordPastItsLeaseIsAborted(final String name) throws Exception {
        final var coordinator = coordinator(name);
        record("tx1", List.of(delta("tx1", coordinator)), true, null);
        fresh();
        // Within its lease it is left alone.
        assertEquals(1, pending().size());
        assertEquals(1, staged().size());
        clock.move(Duration.ofMinutes(10));
        ok(fresh().recover());
        assertEquals(List.of(0L), versions("d"));
        assertTrue(pending().isEmpty());
        assertTrue(staged().isEmpty());
        append("d", coordinator, 2L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"filesystem", "locked", "catalog"})
    void testADeltaIntentAloneIsUndoneByItsNames(final String name) throws Exception {
        final var coordinator = coordinator(name);
        record("tx1", List.of(delta("tx1", coordinator)), false, null);
        assertEquals(1, staged().size());
        clock.move(Duration.ofMinutes(10));
        fresh();
        assertTrue(staged().isEmpty());
        assertTrue(pending().isEmpty());
        append("d", coordinator, 2L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"filesystem", "locked", "catalog"})
    void testAnIcebergCommittedRecordIsRolledForward(final String name) throws Exception {
        final var backend = backend(name);
        final var entry = iceberg("tx1", backend);
        final var start = version(backend);
        record("tx1", List.of(entry), true, Decision.COMMITTED);
        fresh();
        assertEquals(start + 1, version(backend));
        assertTrue(pending().isEmpty());
        assertTrue(staged().isEmpty());
        ok(new IcebergWriter(IcebergOptions.defaults().toBuilder().backend(backend).build()).write(
                new LocalStorage(), at("i"), rows(2L)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"filesystem", "locked", "catalog"})
    void testAnIcebergUndecidedRecordPastItsLeaseIsAborted(final String name) throws Exception {
        final var backend = backend(name);
        final var entry = iceberg("tx1", backend);
        final var start = version(backend);
        record("tx1", List.of(entry), true, null);
        clock.move(Duration.ofMinutes(10));
        fresh();
        assertEquals(start, version(backend));
        assertTrue(pending().isEmpty());
        assertTrue(staged().isEmpty());
        ok(new IcebergWriter(IcebergOptions.defaults().toBuilder().backend(backend).build()).write(
                new LocalStorage(), at("i"), rows(2L)));
    }

    // A process that stopped holding its registry reservation, before its prepared record: recovery clears it.
    @Test
    void testAnIntentAloneClearsItsRegistryReservation() throws Exception {
        final var coordinator = coordinator("catalog");
        final var storage = new LocalStorage();
        final var root = at("d");
        append("d", coordinator, 1L);
        final var pin = new com.libdbm.bigdata.format.delta.internal.Pin(storage, root, ok(new DeltaLog(storage, root)
                .snapshot(null, null)));
        ok(com.libdbm.bigdata.format.delta.internal.Stager.mutations(storage, root, DeltaOptions.builder()
                .coordinator(coordinator).build(), pin).insert(rows(2L)));
        final var participant = DeltaParticipant.of(pin, storage, root, coordinator, "tx1");
        ok(participant.prepare());
        record("tx1", List.of(participant.record()), false, null);
        assertTrue(Files.readString(directory.resolve("registry.json")).contains("tx1"));
        clock.move(Duration.ofMinutes(10));
        fresh();
        assertTrue(pending().isEmpty());
        assertTrue(staged().isEmpty());
        assertTrue(!Files.readString(directory.resolve("registry.json")).contains("tx1"));
    }

    // A process that stopped after its commit landed, before it was recorded as applied: the commit's prepare is
    // aborted, which frees what its backend holds.
    @Test
    void testACommitTheTableHoldsIsFinished() throws Exception {
        final var entry = delta("tx1", coordinator("locked"));
        record("tx1", List.of(entry), true, Decision.COMMITTED);
        @SuppressWarnings("unchecked")
        final var token = (Map<String, Object>) entry.get("token");
        final var storage = new LocalStorage();
        ok(ok(coordinator("locked").resume(new DeltaLog(storage, at("d")), token)).commit());
        fresh();
        assertTrue(pending().isEmpty());
        assertTrue(staged().isEmpty());
        assertEquals(List.of(0L, 1L), versions("d"));
        append("d", coordinator("locked"), 2L);
    }

    @Test
    void testAnAbortThatLosesTheRaceRollsForward() throws Exception {
        record("tx1", List.of(delta("tx1", coordinator("filesystem"))), true, Decision.COMMITTED);
        clock.move(Duration.ofMinutes(10));
        // The recoverer lists the record before it prepared and decided, so its abort loses to the decision.
        log.undecided();
        fresh();
        assertEquals(List.of(0L, 1L), versions("d"));
        assertTrue(pending().isEmpty());
    }

    @Test
    void testACommittedRecordWithNoPreparedRecordIsCorrupt() throws Exception {
        final var entry = delta("tx1", coordinator("filesystem"));
        record("tx1", List.of(entry), false, Decision.COMMITTED);
        final var engine = fresh();
        assertEquals(1, pending().size());
        failsWith(engine.recovery().forward(pending().getFirst()), Kind.CORRUPT,
                "Transaction tx1 is committed with no prepared record");
    }

    @Test
    void testAReadOnlyEngineRecoversNothing() throws Exception {
        record("tx1", List.of(delta("tx1", coordinator("filesystem"))), true, Decision.COMMITTED);
        final var engine = fresh(true);
        ok(engine.recover());
        assertEquals(List.of(0L), versions("d"));
        assertEquals(1, pending().size());
        failsWith(engine.resolve("tx1", at("d").toString(), Resolution.ABANDON), Kind.DENIED,
                "A read-only engine resolves nothing");
    }

    @Test
    void testAnEngineWithNoLogResolvesNothing() {
        final var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).build()));
        engines.add(engine);
        ok(engine.recover());
        failsWith(engine.resolve("tx1", "key", Resolution.ABANDON), Kind.UNSUPPORTED,
                "This engine has no transaction log");
    }

    @Test
    void testRecoveryRunsBeforeACommitThroughALock() throws Exception {
        final var engine = fresh();
        record("tx1", List.of(delta("tx1", coordinator("filesystem"))), true, Decision.COMMITTED);
        append("e", coordinator("filesystem"), 1L);
        ok(engine.execute("INSERT INTO 'e' VALUES (2)"));
        assertEquals(List.of(0L, 1L), versions("d"));
        assertTrue(pending().isEmpty());
    }

    @Test
    void testRecoveryRunsBeforeACommitsPrepare() throws Exception {
        final var engine = fresh();
        record("tx1", List.of(delta("tx1", coordinator("filesystem"))), true, Decision.COMMITTED);
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("CREATE TABLE t AS SELECT 1 AS n"));
            ok(session.execute("COMMIT"));
            // An engine-only transaction prepares nothing: nothing recovered.
            assertEquals(1, pending().size());
            append("e", coordinator("filesystem"), 1L);
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'e' VALUES (2)"));
            ok(session.execute("COMMIT"));
        }
        assertEquals(List.of(0L, 1L), versions("d"));
        assertTrue(pending().isEmpty());
    }

    @Test
    void testABlockedTableIsUnlocked() throws Exception {
        final var entry = delta("tx1", coordinator("locked"));
        record("tx1", List.of(entry), true, Decision.COMMITTED);
        // A commit outside the log takes version 1.
        append("d", coordinator("filesystem"), 2L);
        final var engine = fresh();
        final var key = (String) entry.get("key");
        assertEquals(Set.of(key), pending().getFirst().blocked());
        append("d", coordinator("locked"), 3L);
        ok(engine.resolve("tx1", key, Resolution.ABANDON));
        assertTrue(pending().isEmpty());
    }

    @Test
    void testABlockedTableResolvedToCommitLandsOverTheOutsideCommit() throws Exception {
        final var entry = delta("tx1", coordinator("locked"));
        record("tx1", List.of(entry), true, Decision.COMMITTED);
        append("d", coordinator("filesystem"), 3L);
        final var engine = fresh();
        ok(engine.resolve("tx1", (String) entry.get("key"), Resolution.COMMIT));
        assertTrue(pending().isEmpty());
        assertEquals(List.of(0L, 1L, 2L), versions("d"));
        assertTrue(staged().isEmpty());
    }

    @Test
    void testATableWhoseCommitFailsIsUnlocked() throws Exception {
        final var entry = delta("tx1", coordinator("locked"));
        record("tx1", List.of(entry), true, Decision.COMMITTED);
        final var folder = directory.resolve("d/_delta_log");
        permissions(folder, "r-xr-xr-x");
        try {
            fresh();
            assertEquals(1, pending().size());
        } finally {
            permissions(folder, "rwxr-xr-x");
        }
        append("d", coordinator("locked"), 2L);
    }

    /**
     * Versions 1 and 2, committed outside the log.
     */
    private void outside() {
        append("d", coordinator("filesystem"), 2L);
        append("d", coordinator("filesystem"), 3L);
    }

    // Commits outside the log took versions 1 and 2, and version 2 cannot be read, so the check of whether one holds
    // the transaction fails.
    @Test
    void testATableWhoseTakenVersionCannotBeReadIsUnlocked() throws Exception {
        final var entry = delta("tx1", coordinator("locked"));
        record("tx1", List.of(entry), true, Decision.COMMITTED);
        outside();
        final var commit = directory.resolve("d/_delta_log/00000000000000000002.json");
        permissions(commit, "---------");
        try {
            fresh();
            assertTrue(pending().getFirst().blocked().isEmpty());
        } finally {
            permissions(commit, "rw-r--r--");
        }
        append("d", coordinator("locked"), 4L);
    }

    @Test
    void testATableResolvedWhileItCannotBeReadIsUnlocked() throws Exception {
        final var entry = delta("tx1", coordinator("locked"));
        record("tx1", List.of(entry), true, Decision.COMMITTED);
        outside();
        final var engine = fresh();
        final var key = (String) entry.get("key");
        assertEquals(Set.of(key), pending().getFirst().blocked());
        final var commit = directory.resolve("d/_delta_log/00000000000000000002.json");
        permissions(commit, "---------");
        try {
            assertEquals(Kind.DENIED, engine.resolve("tx1", key, Resolution.COMMIT).error().kind());
        } finally {
            permissions(commit, "rw-r--r--");
        }
        // A commit the table refuses is recorded nothing: it can still be abandoned.
        assertTrue(pending().getFirst().resolved().isEmpty());
        append("d", coordinator("locked"), 4L);
    }

    @Test
    void testATableThatAlreadyHoldsTheTransactionIsUnlocked() throws Exception {
        final var entry = delta("tx1", coordinator("locked"));
        record("tx1", List.of(entry), true, Decision.COMMITTED);
        final var key = (String) entry.get("key");
        ok(log.block("tx1", key));
        // A rebase committed it at version 1 before the process stopped.
        Files.writeString(directory.resolve("d/_delta_log/00000000000000000001.json"),
                "{\"txn\":{\"appId\":\"tx1\",\"version\":0}}\n", StandardCharsets.UTF_8);
        final var engine = fresh();
        ok(engine.resolve("tx1", key, Resolution.COMMIT));
        assertTrue(pending().isEmpty());
        append("d", coordinator("locked"), 2L);
    }

    @Test
    void testATableACommitLeftIsRolledForwardByAFreshEngine() throws Exception {
        final var first = fresh();
        append("d", coordinator("filesystem"), 1L);
        append("e", coordinator("filesystem"), 1L);
        final var folder = directory.resolve("d/_delta_log");
        try (var session = first.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            ok(session.execute("INSERT INTO 'e' VALUES (2)"));
            // The commit of `d`'s version 1 fails until the storage is mended.
            log.decided(() -> {
                try {
                    permissions(folder, "r-xr-xr-x");
                } catch (final IOException error) {
                    throw new IllegalStateException(error);
                }
            });
            try {
                ok(session.execute("COMMIT"));
            } finally {
                permissions(folder, "rwxr-xr-x");
            }
        }
        assertEquals(List.of(0L), versions("d"));
        assertEquals(List.of(0L, 1L), versions("e"));
        assertEquals(1, pending().size());
        fresh();
        assertEquals(List.of(0L, 1L), versions("d"));
        assertTrue(pending().isEmpty());
        final var rows = ok(fresh().execute("SELECT n FROM 'd' ORDER BY n")).rows();
        assertEquals(List.of(1L, 2L), rows.stream().map(row -> ((Number) row.get("n")).longValue()).toList());
    }

    @Test
    void testRecoveryLeavesANewerRegistryVersion() throws Exception {
        final var backend = IcebergBackend.catalog(registry());
        final var options = IcebergOptions.defaults().toBuilder().backend(backend).build();
        ok(new IcebergWriter(options).write(new LocalStorage(), at("reg"), rows(1L)));
        final var crashed = fresh(false, backend);
        final var writer = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).context(Context.of(backend))
                .mounts(List.of(new Mount(new LocalStorage(), Location.file(directory.toString())))).build()));
        engines.add(writer);
        try (var session = crashed.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'reg' VALUES (2)"));
            log.stopped(() -> Result.fail(Kind.IO, "process stopped"));
            ok(session.execute("COMMIT"));
        }
        ok(writer.execute("INSERT INTO 'reg' VALUES (3)"));
        final var newest = ok(backend.current(new LocalStorage(), at("reg"), false)).orElseThrow().version();
        log.stopped(null);
        ok(crashed.recover());
        assertTrue(pending().isEmpty());
        assertEquals(newest, ok(backend.current(new LocalStorage(), at("reg"), false)).orElseThrow().version());
        final var rows = ok(writer.execute("SELECT n FROM 'reg' ORDER BY n")).rows();
        assertEquals(List.of(1L, 2L, 3L), rows.stream().map(row -> ((Number) row.get("n")).longValue()).toList());
    }

    /**
     * The {@code n} values of {@code sql} on {@code engine}, in order.
     */
    private static List<Long> read(final SQLEngine engine, final String sql) {
        return ok(engine.execute(sql)).rows().stream().map(row -> ((Number) row.get("n")).longValue()).sorted()
                .toList();
    }

    /**
     * The {@code n} values a stream of {@code sql} on {@code engine} gives, in order.
     */
    private static List<Long> streamed(final SQLEngine engine, final String sql) {
        try (var stream = engine.stream(sql)) {
            return stream.map(Results::ok).flatMap(table -> table.rows().stream()).map(row -> ((Number) row.get("n"))
                    .longValue()).sorted().toList();
        }
    }

    @Test
    void testACommittedFileIsRolledForward() throws Exception {
        record("tx1", List.of(file("tx1")), true, Decision.COMMITTED);
        fresh();
        assertEquals("n\n2", Files.readString(directory.resolve("out.csv")));
        assertEquals(List.of(), staged());
        assertEquals(List.of(), pending());
    }

    @Test
    void testAnAbortedFileIsDeleted() throws Exception {
        record("tx1", List.of(file("tx1")), true, Decision.ABORTED);
        fresh();
        assertFalse(Files.exists(directory.resolve("out.csv")));
        assertEquals(List.of(), staged());
        assertEquals(List.of(), pending());
    }

    @Test
    void testAnIntentAloneDeletesTheStagedFile() throws Exception {
        record("tx1", List.of(file("tx1")), false, null);
        assertEquals(1, staged().size());
        clock.move(Duration.ofMinutes(10));
        fresh();
        assertFalse(Files.exists(directory.resolve("out.csv")));
        assertEquals(List.of(), staged());
        assertEquals(List.of(), pending());
    }

    @Test
    void testAFileLeftUnappliedReadsAsWritten() throws Exception {
        Files.writeString(directory.resolve("out.csv"), "n\n1");
        record("tx1", List.of(file("tx1")), true, Decision.COMMITTED);
        final var engine = fresh(true);
        assertEquals(List.of(2L), read(engine, "SELECT n FROM 'out.csv'"));
        assertEquals(List.of(2L), read(engine, "SELECT n FROM read_csv('out.csv')"));
        assertEquals("n\n1", Files.readString(directory.resolve("out.csv")));
        // An engine with no log reads the file as it is.
        final var plain = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(new LocalStorage(),
                Location.file(directory.toString())))).build()));
        engines.add(plain);
        assertEquals(List.of(1L), read(plain, "SELECT n FROM 'out.csv'"));
    }

    @Test
    void testAnUndecidedFileReadsAsItIs() throws Exception {
        Files.writeString(directory.resolve("out.csv"), "n\n1");
        record("tx1", List.of(file("tx1")), true, null);
        assertEquals(List.of(1L), read(fresh(true), "SELECT n FROM 'out.csv'"));
    }

    // A read-only engine recovers nothing, so its reads show what they follow.
    @Test
    void testACommitLeftUnappliedReadsAsWritten() throws Exception {
        record("tx1", List.of(delta("tx1", coordinator("filesystem"))), true, Decision.COMMITTED);
        final var engine = fresh(true);
        assertEquals(List.of(0L), versions("d"));
        assertEquals(List.of(1L, 2L), read(engine, "SELECT n FROM 'd'"));
        assertEquals(List.of(1L, 2L), streamed(engine, "SELECT n FROM 'd'"));
        // An engine with no log reads the table as it is.
        final var plain = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(new LocalStorage(),
                Location.file(directory.toString())))).build()));
        engines.add(plain);
        assertEquals(List.of(1L), read(plain, "SELECT n FROM 'd'"));
    }

    @Test
    void testAnIcebergCommitLeftUnappliedReadsAsWritten() throws Exception {
        final var backend = backend("filesystem");
        record("tx1", List.of(iceberg("tx1", backend)), true, Decision.COMMITTED);
        final var engine = fresh(true);
        assertEquals(List.of(1L, 2L), read(engine, "SELECT n FROM 'i'"));
    }

    @Test
    void testAnUndecidedWriteReadsAsBefore() throws Exception {
        final var entry = delta("tx1", coordinator("filesystem"));
        record("tx1", List.of(entry), true, null);
        final var engine = fresh(true);
        assertEquals(List.of(1L), read(engine, "SELECT n FROM 'd'"));
        // Its write lands before its decision: the transaction has not happened for a read.
        @SuppressWarnings("unchecked")
        final var token = (Map<String, Object>) entry.get("token");
        ok(ok(coordinator("filesystem").resume(new DeltaLog(new LocalStorage(), at("d")), token)).commit());
        assertEquals(List.of(0L, 1L), versions("d"));
        assertEquals(List.of(1L), read(engine, "SELECT n FROM 'd'"));
    }

    // An undecided write that has not landed reads the table as it is, a commit outside the log included.
    @Test
    void testAnUndecidedWriteNotLandedReadsTheTableAsItIs() throws Exception {
        record("tx1", List.of(delta("tx1", coordinator("filesystem"))), true, null);
        append("d", coordinator("filesystem"), 3L);
        assertEquals(List.of(1L, 3L), read(fresh(true), "SELECT n FROM 'd'"));
    }

    // An applied write and a blocked table are read as they are: later commits hold more.
    @Test
    void testAnAppliedOrBlockedWriteReadsTheTableAsItIs() throws Exception {
        final var entry = delta("tx1", coordinator("filesystem"));
        record("tx1", List.of(entry), true, Decision.COMMITTED);
        final var key = (String) entry.get("key");
        @SuppressWarnings("unchecked")
        final var token = (Map<String, Object>) entry.get("token");
        ok(ok(coordinator("filesystem").resume(new DeltaLog(new LocalStorage(), at("d")), token)).commit());
        ok(log.applied("tx1", key));
        append("d", coordinator("filesystem"), 3L);
        final var engine = fresh(true);
        assertEquals(List.of(1L, 2L, 3L), read(engine, "SELECT n FROM 'd'"));
        // Another transaction blocked on `e`, whose version 1 a commit outside the log took.
        append("e", coordinator("filesystem"), 1L);
        final var storage = new LocalStorage();
        final var pin = new com.libdbm.bigdata.format.delta.internal.Pin(storage, at("e"), ok(new DeltaLog(storage,
                at("e")).snapshot(null, null)));
        ok(com.libdbm.bigdata.format.delta.internal.Stager.mutations(storage, at("e"), DeltaOptions.defaults(), pin)
                .insert(rows(2L)));
        final var blocked = stopped(DeltaParticipant.of(pin, storage, at("e"), coordinator("filesystem"), "tx2"));
        record("tx2", List.of(blocked), true, Decision.COMMITTED);
        ok(log.block("tx2", (String) blocked.get("key")));
        append("e", coordinator("filesystem"), 3L);
        assertEquals(List.of(1L, 3L), read(engine, "SELECT n FROM 'e'"));
    }

    @Test
    void testAnUndecidedIcebergWriteReadsAsBefore() throws Exception {
        final var backend = backend("filesystem");
        final var entry = iceberg("tx1", backend);
        record("tx1", List.of(entry), true, null);
        final var engine = fresh(true);
        @SuppressWarnings("unchecked")
        final var token = (Map<String, Object>) entry.get("token");
        ok(ok(backend.resume(new LocalStorage(), at("i"), token)).commit());
        assertEquals(List.of(1L), read(engine, "SELECT n FROM 'i'"));
    }

    // Recovery started when the engine opened and still listing the log makes dispose time out; once it is released,
    // another dispose finishes, and recovery writes nothing to the log after shutdown.
    @Test
    void testDisposeTimesOutWhileRecoveryIsBlocked() throws Exception {
        ok(log.intend("one", Map.of()));
        clock.move(Duration.ofMinutes(10));
        final var listed = new CountDownLatch(1);
        final var entered = new CountDownLatch(1);
        log.listing(listed);
        log.entered(entered);
        final var recovering = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).transactions(log).clock(
                clock).mounts(List.of(new Mount(new MemoryStorage(), Location.parse("mem://lake").value()))).build()));
        final List<String> written;
        try {
            assertTrue(entered.await(10, TimeUnit.SECONDS), "recovery never started listing");
            failsWith(recovering.dispose(Duration.ofMillis(200)), Kind.TIMEOUT, "recovery");
            written = log.steps();
        } finally {
            listed.countDown();
            log.listing(null);
            log.entered(null);
        }
        ok(recovering.dispose(Duration.ofSeconds(10)));
        recovering.opened();
        assertEquals(written, log.steps());
        assertEquals(1, pending().size());
    }
}
