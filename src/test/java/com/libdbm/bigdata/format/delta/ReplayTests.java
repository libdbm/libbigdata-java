package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.DeltaLog.Snapshot;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Log replay, the snapshot and time travel ({@link DeltaLog#versions}, {@link DeltaLog#snapshot}, {@link Replay}).
 * Over hand-built logs in {@link MemoryStorage}: the fold,
 * each cap, contiguity, time travel by version and by {@link Instant}, line endings, blank lines, malformed JSON, the
 * memoized listing; and every fixture's snapshot by its JSON commits alone, against the reference snapshots
 * ({@code snapshots.txt}).
 */
class ReplayTests {

    static final String PROTOCOL = "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}";

    static final String METADATA = "{\"metaData\":{\"id\":\"t\",\"format\":{\"provider\":\"parquet\",\"options\":{}},"
            + "\"schemaString\":\"{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[]}\",\"partitionColumns\":[],"
            + "\"configuration\":{}}}";

    static final Location ROOT = Location.parse("mem://test/table").value();

    static String add(final String path) {
        return "{\"add\":{\"path\":\"" + path + "\",\"partitionValues\":{},\"size\":1,\"modificationTime\":0,"
                + "\"dataChange\":true}}";
    }

    static String remove(final String path) {
        return "{\"remove\":{\"path\":\"" + path + "\",\"dataChange\":true}}";
    }

    static String info(final long stamp) {
        return "{\"commitInfo\":{\"timestamp\":" + stamp + "}}";
    }

    /**
     * Publishes the commit file of {@code version} holding {@code text} as it is.
     */
    static void write(final MemoryStorage storage, final long version, final String text) {
        ok(storage.publish(ROOT.child("_delta_log/" + Replay.name(version)).value(),
                text.getBytes(StandardCharsets.UTF_8)));
    }

    /**
     * Publishes the commit file of {@code version} holding {@code lines}, each ended by a newline.
     */
    static void commit(final MemoryStorage storage, final long version, final String... lines) {
        write(storage, version, String.join("\n", lines) + "\n");
    }

    static List<String> paths(final Snapshot snapshot) {
        return snapshot.files().stream().map(Add::path).toList();
    }

    static Snapshot latest(final MemoryStorage storage) {
        return ok(new DeltaLog(storage, ROOT).snapshot(null, null));
    }

    /**
     * {@code snapshot} as a line of {@code snapshots.txt}.
     */
    static String show(final String name, final Snapshot snapshot) {
        final var protocol = snapshot.protocol().map(value -> value.reader() + "," + value.writer() + ","
                + value.readerFeatures() + "," + value.writerFeatures()).orElse("-");
        return name + "|" + snapshot.version() + "|" + protocol + "|" + snapshot.metadata().id() + "|"
                + snapshot.files().stream().map(Add::key).collect(Collectors.joining(","));
    }

    /**
     * The fixtures' directory.
     */
    static Path fixtures() throws URISyntaxException {
        return Path.of(Objects.requireNonNull(ReplayTests.class.getResource("README.md")).toURI()).getParent();
    }

    /**
     * The lines of {@code snapshots.txt}, the reference snapshots.
     */
    static List<String> oracle() throws IOException, URISyntaxException {
        return Files.readAllLines(fixtures().resolve("snapshots.txt")).stream().filter(line -> !line.startsWith("#"))
                .toList();
    }

    /**
     * The fixture {@code name}'s log in a fresh {@link MemoryStorage} at {@link #ROOT}, its JSON commits only.
     */
    static MemoryStorage commits(final String name) throws IOException, URISyntaxException {
        final var storage = new MemoryStorage();
        try (var files = Files.list(fixtures().resolve(name).resolve("_delta_log"))) {
            for (final var file : files.toList()) {
                if (file.getFileName().toString().matches("\\d{20}\\.json")) {
                    ok(storage.publish(ROOT.child("_delta_log/" + file.getFileName()).value(),
                            Files.readAllBytes(file)));
                }
            }
        }
        return storage;
    }

    /**
     * Appends {@code count} commits of ten rows each to a new table at {@code root}.
     */
    private static void appends(final Path root, final int count) {
        for (var c = 0; c < count; c++) {
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = c * 10; i < c * 10 + 10; i++) {
                rows.add(Map.of("id", (long) i));
            }
            ok(new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.APPEND).build()).write(LOCAL,
                    Location.file(root.toString()), ok(Table.rows("t", rows))));
        }
    }

    private static Path commit(final Path root, final long version) {
        return root.resolve("_delta_log/" + Replay.name(version));
    }

    @Test
    void testTheEarliestMalformedCommitIsReported(@TempDir final Path directory) throws IOException {
        final var root = directory.resolve("t");
        appends(root, 6);
        Files.writeString(commit(root, 2), "{\"add\": not json\n");
        Files.writeString(commit(root, 4), "also not json\n");
        failsWith(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, Location.file(root.toString()),
                ScanOptions.defaults()), Kind.CORRUPT, "00000000000000000002.json");
    }

    /**
     * One commit of many adds of the same file, as a large rewrite has: the replay keeps a path's last add.
     */
    @Test
    void testACommitOverAMegabyteIsRead(@TempDir final Path directory) throws IOException {
        final var root = directory.resolve("t");
        appends(root, 2);
        final var add = Files.readAllLines(commit(root, 1)).stream().filter(line -> line.contains("\"add\""))
                .findFirst().orElseThrow();
        final var file = (String) ((Map<?, ?>) ((Map<?, ?>) ok(JSON.parse(add))).get("add")).get("path");
        final var padding = "x".repeat(1000);
        final var lines = new ArrayList<String>();
        for (var i = 0; i < 1500; i++) {
            lines.add(add.replace("\"path\":\"" + file + "\"", "\"path\":\"" + file + "\",\"tags\":{\"p\":\"" + padding
                    + i + "\"}"));
        }
        Files.writeString(commit(root, 1), String.join("\n", lines));
        assertTrue(Files.size(commit(root, 1)) > 1 << 20);
        final var location = Location.file(root.toString());
        assertEquals(2, ok(new DeltaLog(LOCAL, location).snapshot(null, null)).files().size());
        assertEquals(20, ok(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, location, ScanOptions.defaults()))
                .size());
    }

    @Nested
    class Folding {

        @Test
        void testProtocolAndMetadataReplaceAndFilesFoldByKey() {
            final var storage = new MemoryStorage();
            final var dv = "\"deletionVector\":{\"storageType\":\"u\",\"pathOrInlineDv\":\"ab\",\"offset\":1,"
                    + "\"sizeInBytes\":4,\"cardinality\":2}";
            commit(storage, 0, PROTOCOL, METADATA, add("a"), add("b"), add("c"));
            commit(storage, 1, info(5), "{\"txn\":{\"appId\":\"x\",\"version\":1}}", "{\"cdc\":{\"path\":\"z\"}}",
                    "{\"unknown\":{}}", remove("b"),
                    "{\"add\":{\"path\":\"a\",\"partitionValues\":{},\"size\":1,\"modificationTime\":0,"
                            + "\"dataChange\":true," + dv + "}}",
                    "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":"
                            + "[\"deletionVectors\"],\"writerFeatures\":[\"deletionVectors\"]}}",
                    METADATA.replace("\"id\":\"t\"", "\"id\":\"u\""));
            final var first = ok(new DeltaLog(storage, ROOT).snapshot(0L, null));
            assertEquals(List.of("a", "b", "c"), paths(first));
            assertEquals(1, first.protocol().orElseThrow().reader());
            final var second = latest(storage);
            assertEquals(1, second.version());
            // A remove drops by key; an add with a vector is another key, after the others.
            assertEquals(List.of("a", "c", "a"), paths(second));
            assertEquals(List.of("a", "c", "a|uab@1"), second.files().stream().map(Add::key).toList());
            assertEquals(3, second.protocol().orElseThrow().reader());
            assertEquals("u", second.metadata().id());
            // Removing the path alone leaves the file with a vector live.
            commit(storage, 2, remove("a"));
            assertEquals(List.of("a|uab@1", "c").stream().sorted().toList(),
                    latest(storage).files().stream().map(Add::key).sorted().toList());
            commit(storage, 3, "{\"remove\":{\"path\":\"a\",\"dataChange\":true," + dv + "}}");
            assertEquals(List.of("c"), paths(latest(storage)));
        }

        @Test
        void testAnAddOfALiveKeyReplacesItInPlace() {
            final var storage = new MemoryStorage();
            commit(storage, 0, METADATA, add("a"), add("b"), add("a").replace("\"size\":1", "\"size\":9"));
            final var snapshot = latest(storage);
            assertEquals(List.of("a", "b"), paths(snapshot));
            assertEquals(9, snapshot.files().getFirst().size());
            assertTrue(snapshot.protocol().isEmpty());
        }

        @Test
        void testNoMetadataIsCorrupt() {
            final var storage = new MemoryStorage();
            commit(storage, 0, PROTOCOL, add("a"));
            failsWith(new DeltaLog(storage, ROOT).snapshot(null, null), Kind.CORRUPT,
                    "Delta log has no metaData up to version 0");
        }

        @Test
        void testMalformedJSONIsCorrupt() {
            final var storage = new MemoryStorage();
            commit(storage, 0, METADATA, "{\"add\":");
            failsWith(new DeltaLog(storage, ROOT).snapshot(null, null), Kind.CORRUPT);
            final var other = new MemoryStorage();
            commit(other, 0, METADATA, "[1]");
            failsWith(new DeltaLog(other, ROOT).snapshot(null, null), Kind.CORRUPT,
                    "Malformed Delta log line: not a JSON object");
        }

        @Test
        void testMalformedUTF8IsCorrupt() {
            final var storage = new MemoryStorage();
            final var bytes = (METADATA + "\n").getBytes(StandardCharsets.UTF_8);
            final var bad = new byte[bytes.length + 2];
            System.arraycopy(bytes, 0, bad, 0, bytes.length);
            bad[bytes.length] = (byte) 0xC3;
            bad[bytes.length + 1] = '\n';
            ok(storage.publish(ROOT.child("_delta_log/" + Replay.name(0)).value(), bad));
            failsWith(new DeltaLog(storage, ROOT).snapshot(null, null), Kind.CORRUPT, "Malformed UTF-8");
        }
    }

    @Nested
    class Lines {

        @Test
        void testCRLFAndLFBothEndALine() {
            final var storage = new MemoryStorage();
            write(storage, 0, METADATA + "\r\n" + add("a") + "\n" + add("b") + "\r\n");
            assertEquals(List.of("a", "b"), paths(latest(storage)));
        }

        @Test
        void testABlankLineIsSkipped() {
            final var storage = new MemoryStorage();
            write(storage, 0, "\n" + METADATA + "\n\n   \n\r\n" + add("a") + "\n");
            assertEquals(List.of("a"), paths(latest(storage)));
        }

        @Test
        void testALastLineWithoutANewlineIsRead() {
            final var storage = new MemoryStorage();
            write(storage, 0, METADATA + "\n" + add("a"));
            assertEquals(List.of("a"), paths(latest(storage)));
        }

        @Test
        void testTheLinesComeAcrossChunksInOrder() {
            final var storage = new MemoryStorage();
            final var location = ROOT.child("f").value();
            final var text = new StringBuilder();
            for (var line = 0; line < 50_000; line++) {
                text.append("line ").append(line).append(line % 2 == 0 ? "\n" : "\r\n");
            }
            ok(storage.publish(location, text.toString().getBytes(StandardCharsets.UTF_8)));
            final var lines = new ArrayList<String>();
            ok(Malformed.capture(() -> {
                Replay.lines(storage, location, lines::add);
                return null;
            }));
            assertEquals(50_000, lines.size());
            assertEquals("line 49999", lines.getLast());
        }
    }

    @Nested
    class Caps {

        private final MemoryStorage storage = new MemoryStorage();
        private final Location location = ROOT.child("f").value();

        private List<String> read(final String text, final long most, final long longest) {
            ok(storage.publish(location, text.getBytes(StandardCharsets.UTF_8)));
            final var lines = new ArrayList<String>();
            ok(Malformed.capture(() -> {
                Replay.lines(storage, location, false, most, longest, lines::add);
                return null;
            }));
            return lines;
        }

        private void fails(final String text, final long most, final long longest, final String message) {
            ok(storage.delete(location));
            ok(storage.publish(location, text.getBytes(StandardCharsets.UTF_8)));
            failsWith(Malformed.capture(() -> {
                Replay.lines(storage, location, false, most, longest, line -> true);
                return null;
            }), Kind.LIMIT, message);
        }

        @Test
        void testAFileOverItsCapIsLimit() {
            fails("ab\ncd\n", 5, 100, "Delta metadata file exceeds the 5-byte replay cap: " + location);
        }

        @Test
        void testAFileAtItsCapIsRead() {
            assertEquals(List.of("ab", "cd"), read("ab\ncd\n", 6, 100));
        }

        @Test
        void testALineOverItsCapIsLimit() {
            fails("abcdef", 100, 5, "Delta metadata line exceeds the 5-byte cap (no newline in " + location + ")");
        }

        @Test
        void testALineAtItsCapIsRead() {
            assertEquals(List.of("abcde", "fghij"), read("abcde\nfghij", 100, 5));
        }

        @Test
        void testTheCapsCountRawBytes() {
            // "é" is two bytes: three of them are six bytes, past a five-byte line cap.
            fails("ééé\n", 100, 5, "Delta metadata line exceeds the 5-byte cap");
            fails("ééé\n", 6, 100, "Delta metadata file exceeds the 6-byte replay cap");
        }

        @Test
        void testTheDefaultCaps() {
            assertEquals(256L << 20, Replay.LINE);
        }

        @Test
        void testAnEmptyCheckpointIsCorrupt() {
            ok(storage.publish(location, new byte[0]));
            failsWith(Malformed.capture(() -> {
                Replay.lines(storage, location, line -> {
                });
                return null;
            }), Kind.CORRUPT, "Delta checkpoint " + location + " is empty");
        }

        @Test
        void testAnEmptyCommitHasNoLines() {
            ok(storage.publish(location, new byte[0]));
            final var lines = new ArrayList<String>();
            ok(Malformed.capture(() -> {
                Replay.commit(storage, location, lines::add);
                return null;
            }));
            assertEquals(List.of(), lines);
        }
    }

    // Replay over tables written here.

    @Nested
    class Contiguity {

        @Test
        void testAGapIsCorrupt() {
            final var storage = new MemoryStorage();
            commit(storage, 0, METADATA, add("a"));
            commit(storage, 2, add("c"));
            final var log = new DeltaLog(storage, ROOT);
            failsWith(log.snapshot(null, null), Kind.CORRUPT, "Delta log at " + ROOT + " is non-contiguous: "
                    + "version 1 is missing between the checkpoint and version 2 (the log is corrupt or a commit was "
                    + "deleted)");
            // Below the gap, the log is whole.
            assertEquals(List.of("a"), paths(ok(log.snapshot(0L, null))));
        }

        @Test
        void testAMissingFirstVersionIsCorrupt() {
            final var storage = new MemoryStorage();
            commit(storage, 1, METADATA, add("a"));
            failsWith(new DeltaLog(storage, ROOT).snapshot(null, null), Kind.CORRUPT,
                    "version 0 is missing between the checkpoint and version 1");
        }
    }

    @Nested
    class TimeTravel {

        private final MemoryStorage storage = new MemoryStorage();

        private void build() {
            commit(storage, 0, info(1000), METADATA, add("a"));
            commit(storage, 1, info(2000), add("b"));
            commit(storage, 2, info(3000), remove("a"));
        }

        @Test
        void testByVersion() {
            build();
            final var log = new DeltaLog(storage, ROOT);
            assertEquals(List.of("a"), paths(ok(log.snapshot(0L, null))));
            assertEquals(List.of("a", "b"), paths(ok(log.snapshot(1L, null))));
            assertEquals(List.of("b"), paths(ok(log.snapshot(2L, null))));
            assertEquals(2, ok(log.snapshot(null, null)).version());
            failsWith(log.snapshot(3L, null), Kind.MISSING, "Version 3 not found in " + ROOT);
            failsWith(log.snapshot(-1L, null), Kind.MISSING, "Version -1 not found in " + ROOT);
        }

        @Test
        void testByInstant() {
            build();
            final var log = new DeltaLog(storage, ROOT);
            assertEquals(0, ok(log.snapshot(null, Instant.ofEpochMilli(1000))).version());
            assertEquals(0, ok(log.snapshot(null, Instant.ofEpochMilli(1999))).version());
            assertEquals(1, ok(log.snapshot(null, Instant.ofEpochMilli(2000))).version());
            assertEquals(1, ok(log.snapshot(null, Instant.ofEpochMilli(2000).plusNanos(999_999))).version());
            assertEquals(2, ok(log.snapshot(null, Instant.ofEpochMilli(9000))).version());
            failsWith(log.snapshot(null, Instant.ofEpochMilli(999)), Kind.MISSING,
                    "No version at or before timestamp " + Instant.ofEpochMilli(999));
        }

        @Test
        void testTheVersionWinsOverTheInstant() {
            build();
            assertEquals(2, ok(new DeltaLog(storage, ROOT).snapshot(2L, Instant.ofEpochMilli(1000))).version());
        }

        @Test
        void testWithoutCommitInfoTheModifiedTimeIsUsed() {
            final var before = Instant.now().minusSeconds(1);
            commit(storage, 0, METADATA, add("a"), info(1));
            final var log = new DeltaLog(storage, ROOT);
            failsWith(log.snapshot(null, before), Kind.MISSING);
            assertEquals(0, ok(log.snapshot(null, Instant.now().plusSeconds(1))).version());
        }

        @Test
        void testOnlyTheFirstLineIsRead() {
            // A malformed line after the first never reaches the time read.
            commit(storage, 0, info(1000), "not json");
            assertEquals(Instant.ofEpochMilli(1000), ok(Malformed.capture(() -> Replay.time(storage,
                    ROOT.child("_delta_log/" + Replay.name(0)).value()))));
        }

        @Test
        void testAMalformedFirstLineIsCorrupt() {
            commit(storage, 0, "[1]");
            failsWith(new DeltaLog(storage, ROOT).snapshot(null, Instant.now()), Kind.CORRUPT,
                    "Malformed Delta log line: not a JSON object");
            final var other = new MemoryStorage();
            commit(other, 0, "{\"commitInfo\":3}");
            failsWith(new DeltaLog(other, ROOT).snapshot(null, Instant.now()), Kind.CORRUPT,
                    "Malformed Delta commitInfo action: not a JSON object");
        }
    }

    @Nested
    class Listing {

        @Test
        void testNoLogIsMissing(@TempDir final Path dir) {
            final var log = new DeltaLog(new MemoryStorage(), ROOT);
            assertFalse(ok(log.exists()));
            failsWith(log.versions(), Kind.MISSING, "Not a Delta table (no _delta_log): " + ROOT);
            failsWith(log.snapshot(null, null), Kind.MISSING, "Not a Delta table (no _delta_log): " + ROOT);
            final var local = new DeltaLog(new LocalStorage(), Location.file(dir.toString()));
            assertFalse(ok(local.exists()));
            failsWith(local.versions(), Kind.MISSING, "Not a Delta table (no _delta_log)");
        }

        @Test
        void testAnEmptyLogDirectoryHasNoCommits(@TempDir final Path dir) throws IOException {
            Files.createDirectory(dir.resolve("_delta_log"));
            final var root = Location.file(dir.toString());
            final var log = new DeltaLog(new LocalStorage(), root);
            assertTrue(ok(log.exists()));
            assertEquals(List.of(), ok(log.versions()));
            failsWith(log.snapshot(null, null), Kind.MISSING, "Delta table has no commits: " + root);
        }

        @Test
        void testAnObjectUnderTheLogIsALog() {
            final var storage = new MemoryStorage();
            ok(storage.publish(ROOT.child("_delta_log/_last_checkpoint").value(), new byte[]{'{', '}'}));
            final var log = new DeltaLog(storage, ROOT);
            assertTrue(ok(log.exists()));
            assertEquals(List.of(), ok(log.versions()));
        }

        @Test
        void testOnlyCommitFilesAreVersionsAscending() {
            final var storage = new MemoryStorage();
            for (final var name : List.of("00000000000000000002.json", "00000000000000000000.json",
                    "00000000000000000001.json", "00000000000000000001.crc", "0000000000000000003.json",
                    "00000000000000000009.checkpoint.parquet", "00000000000000000009.checkpoint.json",
                    "_commits/00000000000000000004.json", "x00000000000000000005.json")) {
                ok(storage.publish(ROOT.child("_delta_log/" + name).value(), new byte[]{'\n'}));
            }
            assertEquals(List.of(0L, 1L, 2L), ok(new DeltaLog(storage, ROOT).versions()));
        }

        @Test
        void testAVersionPastALongIsCorrupt() {
            final var storage = new MemoryStorage();
            ok(storage.publish(ROOT.child("_delta_log/99999999999999999999.json").value(), new byte[]{'\n'}));
            failsWith(new DeltaLog(storage, ROOT).versions(), Kind.CORRUPT,
                    "Delta log version 99999999999999999999 is out of range");
        }

        @Test
        void testTheListingIsMemoizedUntilRefresh() {
            final var storage = new MemoryStorage();
            commit(storage, 0, METADATA, add("a"));
            final var log = new DeltaLog(storage, ROOT);
            assertEquals(List.of(0L), ok(log.versions()));
            commit(storage, 1, add("b"));
            assertEquals(List.of(0L), ok(log.versions()));
            assertEquals(0, ok(log.snapshot(null, null)).version());
            log.refresh();
            assertEquals(List.of(0L, 1L), ok(log.versions()));
            assertEquals(1, ok(log.snapshot(null, null)).version());
        }

        @Test
        void testTheAccessors() {
            final var storage = new MemoryStorage();
            final var log = new DeltaLog(storage, ROOT);
            assertEquals(storage, log.storage());
            assertEquals(ROOT, log.root());
        }
    }

    @Nested
    class Fixtures {

        private static HashSet<String> keys(final String line) {
            return new HashSet<>(List.of(line.substring(line.lastIndexOf('|') + 1).split(",")));
        }

        @Test
        void testEveryFixtureFoldsByItsJSONCommits() throws IOException, URISyntaxException {
            final var expected = oracle().stream().filter(line -> !line.contains("|time|"))
                    .collect(Collectors.toMap(line -> line.substring(0, line.indexOf('|', line.indexOf('|') + 1)),
                            line -> line));
            var checked = 0;
            for (final var name : List.of("libbigdata_written", "spark_written", "spark4_written", "spark4_row_groups",
                    "rs_checkpoint", "rs_multipart", "rs_nested")) {
                final var log = new DeltaLog(commits(name), ROOT);
                for (final var version : ok(log.versions())) {
                    final var found = show(name, ok(log.snapshot(version, null)));
                    final var reference = expected.get(name + "|" + version);
                    if (version < 9) {
                        assertEquals(reference, found);
                    } else {
                        // The reference folds from the Parquet checkpoint at 9, whose rows come in another order.
                        assertEquals(keys(reference), keys(found), found);
                        assertEquals(reference.substring(0, reference.lastIndexOf('|')), found.substring(0,
                                found.lastIndexOf('|')));
                    }
                    checked++;
                }
            }
            assertEquals(37, checked);
        }

        @Test
        void testEveryFixtureTravelsInTime() throws IOException, URISyntaxException {
            var checked = 0;
            for (final var line : oracle()) {
                final var parts = line.split("\\|");
                if (!parts[1].equals("time") || parts[0].equals("rs_cleaned")) {
                    continue;
                }
                final var result = new DeltaLog(commits(parts[0]), ROOT).snapshot(null,
                        Instant.ofEpochMilli(Long.parseLong(parts[2])));
                if (parts[3].equals("MISSING")) {
                    failsWith(result, Kind.MISSING, "No version at or before timestamp");
                } else {
                    assertEquals(Long.parseLong(parts[3]), ok(result).version(), line);
                }
                checked++;
            }
            assertEquals(68, checked);
        }
    }
}
