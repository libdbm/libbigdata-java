package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Tests {@link LocalStorage}: reads, writes, listings, confinement, the publish protocol, recovery and temp files.
 */
class LocalStorageTests {

    private final LocalStorage storage = new LocalStorage();
    private Path directory;
    private Location root;

    private static byte[] bytes(final String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static String read(final Location location) throws IOException {
        return Files.readString(Path.of(location.path()));
    }

    /**
     * Runs {@code body} with {@code locked} unreadable, unlocking it after.
     */
    private static void locked(final Path locked, final Body body) throws IOException {
        Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("---------"));
        try {
            body.run();
        } finally {
            Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("rwx------"));
        }
    }

    /**
     * Runs {@code command}, true when it exits 0.
     */
    private static boolean runs(final String... command) throws IOException, InterruptedException {
        return new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(Redirect.DISCARD).start()
                .waitFor() == 0;
    }

    @BeforeEach
    void setup() throws IOException {
        directory = Files.createTempDirectory("local_").toRealPath();
        root = Location.file(directory.toString());
    }

    @AfterEach
    void teardown() throws IOException {
        Directories.delete(directory);
    }

    // LocalStorage

    private Location at(final String name) {
        return root.child(name).value();
    }

    private Set<String> listed(final Location prefix, final boolean recursive) {
        try (var entries = storage.list(prefix, recursive)) {
            return entries.map(Result::value).map(entry -> root.within(entry.location()).orElseThrow())
                    .collect(Collectors.toSet());
        }
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testConfineDeniesASymlinkThatEscapesTheRoot() throws IOException {
        final var outside = Files.createTempDirectory("outside_").toRealPath();
        try {
            Files.writeString(outside.resolve("secret"), "x");
            Files.createDirectory(directory.resolve("t"));
            Files.createSymbolicLink(directory.resolve("t/link"), outside);
            assertEquals(Kind.DENIED, storage.confine(at("t"), at("t/link/secret")).error().kind());
        } finally {
            Directories.delete(outside);
        }
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testConfineReturnsTheCanonicalLocationItChecked() throws IOException {
        Files.createDirectories(directory.resolve("t/real"));
        Files.createSymbolicLink(directory.resolve("t/alias"), directory.resolve("t/real"));
        assertEquals(at("t/real/x"), storage.confine(at("t"), at("t/alias/x")).value());
    }

    @Test
    void testAnUnfinishedWriteIsNotListedAndLeavesTheTarget() throws IOException {
        Files.writeString(directory.resolve("a.bin"), "old");
        final var output = storage.create(at("a.bin")).value();
        assertTrue(output.write(bytes("new")).ok());
        assertEquals(Set.of("a.bin"), listed(root, false));
        assertEquals(Set.of("a.bin"), listed(root, true));
        output.abort();
        assertEquals(List.of("a.bin"), Directories.names(directory));
        assertEquals("old", read(at("a.bin")));
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testAPermissionFailureIsDenied() throws IOException {
        final var file = directory.resolve("locked");
        Files.writeString(file, "x");
        Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("---------"));
        assertEquals(Kind.DENIED, storage.open(at("locked")).error().kind());
    }

    /**
     * A recursive listing reports a locked directory as an Err.
     */
    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testARecursiveListingReportsALockedDirectoryAsAnErr() throws IOException {
        final var lock = Files.createDirectories(directory.resolve("in/locked"));
        Files.writeString(directory.resolve("in/a"), "a");
        locked(lock, () -> {
            try (var entries = storage.list(at("in"), true)) {
                final var errors = entries.filter(entry -> !entry.ok()).toList();
                assertEquals(1, errors.size());
                assertEquals(Kind.DENIED, errors.getFirst().error().kind());
            }
        });
    }

    /**
     * A stat of a file in a locked directory is denied.
     */
    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testStatOfAFileInALockedDirectoryIsDenied() throws IOException {
        final var lock = Files.createDirectory(directory.resolve("locked"));
        Files.writeString(lock.resolve("f"), "f");
        locked(lock, () -> assertEquals(Kind.DENIED, storage.stat(at("locked/f")).error().kind()));
        assertEquals(Optional.empty(), storage.stat(at("missing")).value());
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testStreamDrainsANamedPipeWhichCannotSeek() throws Exception {
        final var pipe = directory.resolve("pipe");
        assertEquals(0, new ProcessBuilder("mkfifo", pipe.toString()).start().waitFor());
        final var writer = Thread.ofVirtual().start(() -> {
            try {
                Thread.sleep(50);
                Files.writeString(pipe, "a,b\n1,2\n");
            } catch (final IOException error) {
                throw new UncheckedIOException(error);
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
            }
        });
        try (var input = storage.open(at("pipe")).value(); var chunks = input.stream()) {
            final var text = chunks.map(chunk -> new String(chunk.value(), StandardCharsets.UTF_8))
                    .collect(Collectors.joining());
            assertEquals("a,b\n1,2\n", text);
        }
        writer.join();
    }

    @Test
    void testAFailedFsyncReleasesTheHandleAndStaysFailed() throws Exception {
        final var target = at("out.bin");
        Files.writeString(Path.of(target.path()), "old");
        final var failing = new LocalStorage((step, location) -> {
            if (step.equals("flush")) {
                throw new UncheckedIOException(new IOException("disk full"));
            }
        });
        final var output = failing.create(target).value();
        assertTrue(output.write(bytes("new")).ok());
        assertFalse(output.commit().ok());
        assertFalse(output.commit().ok(), "a second commit must not report success");
        assertEquals("old", read(target));
        assertEquals(List.of("out.bin"), Directories.names(directory));
        final var lsof = new ProcessBuilder("sh", "-c", "command -v lsof").start();
        if (lsof.waitFor() == 0) {
            final var open = new ProcessBuilder("lsof", "-p", Long.toString(ProcessHandle.current().pid())).start();
            final var text = new String(open.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            open.waitFor();
            assertFalse(text.contains("out.bin."), "temp still open");
        }
    }

    /**
     * A file size limit, with SIGXFSZ ignored, makes the write fail with EFBIG; commit returns that failure.
     */
    @Test
    @EnabledOnOs({OS.LINUX, OS.MAC})
    void testCloseAfterAFailedWriteReturnsThatFailure() throws Exception {
        assertEquals(List.of("io", "io"), WriteLimit.run(at("big.bin")));
        assertEquals(List.of(), Directories.names(directory));
    }

    /**
     * A FAT image mounted by {@code hdiutil}: publish's hard link is refused, create's rename is not.
     */
    @Test
    @EnabledOnOs(OS.MAC)
    @Timeout(120)
    void testAFilesystemWithoutHardLinksIsUnsupported() throws Exception {
        final var image = directory.resolve("fat.dmg").toString();
        assumeTrue(runs("hdiutil", "create", "-size", "4m", "-fs", "MS-DOS", "-volname", "FAT", image),
                "hdiutil cannot make a FAT image");
        final var mount = Files.createDirectory(directory.resolve("mount"));
        assumeTrue(runs("hdiutil", "attach", image, "-mountpoint", mount.toString(), "-nobrowse"),
                "hdiutil cannot mount a FAT image");
        try {
            final var target = Location.file(mount.resolve("v1.json").toString());
            failsWith(storage.publish(target, bytes("x")), Kind.UNSUPPORTED, "hard links");
            assertFalse(Files.exists(Path.of(target.path())));
            // A create renames, which every filesystem does.
            final var output = storage.create(Location.file(mount.resolve("c.bin").toString())).value();
            assertTrue(output.write(bytes("y")).ok());
            assertTrue(output.commit().ok());
            assertEquals("y", Files.readString(mount.resolve("c.bin")));
        } finally {
            runs("hdiutil", "detach", mount.toString(), "-force");
        }
    }

    @Test
    void testAFailedRenameMakesCommitFailAndLeavesNoTemp() throws IOException {
        final var target = at("out.bin");
        Files.writeString(Path.of(target.path()), "old");
        final var output = storage.create(target).value();
        // Removing the directory under an open temp makes no write fail on POSIX, so fail the commit's rename
        // instead: a directory in the target's place cannot be replaced by a file.
        Files.delete(Path.of(target.path()));
        Files.createDirectories(Path.of(target.path(), "inner"));
        assertTrue(output.write(bytes("new")).ok());
        assertFalse(output.commit().ok());
        assertFalse(output.commit().ok());
        assertEquals(List.of("out.bin"), Directories.names(directory));
    }

    @Test
    void testStatReportsADirectory() throws IOException {
        Files.createDirectories(directory.resolve("d"));
        final var entry = storage.stat(at("d")).value().orElseThrow();
        assertTrue(entry.directory());
        assertEquals(0, entry.size());
    }

    // Opening a directory fails at the open, with the message delete gives; a link to a file still opens.
    @Test
    void testOpeningADirectoryFailsAtTheOpen() throws IOException {
        Files.createDirectories(directory.resolve("d"));
        final var opened = storage.open(at("d"));
        assertFalse(opened.ok());
        assertEquals(Kind.IO, opened.error().kind());
        assertEquals("I/O failure: " + at("d") + " (Is a directory)", opened.error().message());
        assertEquals(opened.error().message(), storage.delete(at("d")).error().message());
        Files.writeString(directory.resolve("a.bin"), "a");
        Files.createSymbolicLink(directory.resolve("link.bin"), directory.resolve("a.bin"));
        try (var input = storage.open(at("link.bin")).value()) {
            assertEquals(1, input.length());
        }
    }

    @Test
    void testListingAFileAsAPrefixListsNothing() throws IOException {
        Files.writeString(directory.resolve("a.bin"), "a");
        assertEquals(Set.of(), listed(at("a.bin"), false));
        assertEquals(Set.of(), listed(at("a.bin"), true));
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testARecursiveListingListsALinkedDirectoryOnceUnderItsLinksName() throws IOException {
        // The directory's own name sorts first, so a walk in name order reaches it before either link.
        Files.createDirectories(directory.resolve("t/a"));
        Files.writeString(directory.resolve("t/a/f.bin"), "f");
        Files.createSymbolicLink(directory.resolve("t/z"), directory.resolve("t/a"));
        Files.createSymbolicLink(directory.resolve("t/y"), directory.resolve("t/a"));
        // Under the first link in sorted order, and neither again under the other link nor under its own path.
        assertEquals(Set.of("t/y/f.bin"), listed(at("t"), true));
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testARecursiveListingEndsDeniedAtALinkLeadingOutside() throws IOException {
        final var outside = Files.createTempDirectory("outside_").toRealPath();
        try {
            Files.writeString(outside.resolve("secret"), "x");
            Files.createDirectories(directory.resolve("t"));
            Files.createSymbolicLink(directory.resolve("t/link"), outside);
            try (var entries = storage.list(at("t"), true)) {
                final var results = entries.toList();
                assertEquals(Kind.DENIED, results.getLast().error().kind());
            }
        } finally {
            Directories.delete(outside);
        }
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testARecursiveListingSkipsALinkCycleAndABrokenLink() throws IOException {
        Files.createDirectories(directory.resolve("t/d"));
        Files.writeString(directory.resolve("t/d/a.bin"), "a");
        Files.createSymbolicLink(directory.resolve("t/d/up"), directory.resolve("t"));
        Files.createSymbolicLink(directory.resolve("t/broken"), directory.resolve("t/none"));
        assertEquals(Set.of("t/d/a.bin"), listed(at("t"), true));
    }

    @Test
    void testDeleteOfADirectoryIsAnIOFailure() throws IOException {
        Files.createDirectories(directory.resolve("d"));
        assertEquals(Kind.IO, storage.delete(at("d")).error().kind());
        assertTrue(Files.isDirectory(directory.resolve("d")));
    }

    @Test
    void testCreateMakesTheParentDirectories() throws IOException {
        final var output = storage.create(at("a/b/c.bin")).value();
        assertTrue(output.write(bytes("deep")).ok());
        assertTrue(output.commit().ok());
        assertEquals("deep", read(at("a/b/c.bin")));
        assertEquals(Optional.of(4L), storage.stat(at("a/b/c.bin")).value().map(Entry::size));
    }

    @Test
    void testCreateLeavesNoTempFileWhetherCommittedOrAborted() throws IOException {
        final var target = at("out.txt");
        Files.writeString(Path.of(target.path()), "old");
        final var aborted = storage.create(target).value();
        assertTrue(aborted.write(bytes("partial")).ok());
        aborted.abort();
        assertEquals("old", read(target));
        final var output = storage.create(target).value();
        assertTrue(output.write(bytes("new")).ok());
        assertTrue(output.commit().ok());
        assertEquals("new", read(target));
        assertEquals(List.of("out.txt"), Directories.names(directory));
    }

    // LocalStorage files

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testConfineFailsClosedOnABrokenSymlink() throws IOException {
        Files.createSymbolicLink(directory.resolve("broken"), directory.resolve("does_not_exist"));
        assertEquals(Kind.DENIED, storage.confine(root, at("broken")).error().kind());
    }

    @Test
    void testPublishOntoADirectoryIsAnIOFailureNotAConflict() throws IOException {
        Files.createDirectories(directory.resolve("log/0.json"));
        assertEquals(Kind.IO, storage.publish(at("log/0.json"), bytes("{}")).error().kind());
        assertEquals(List.of("0.json"), Directories.names(directory.resolve("log")));
    }

    // LocalStorage publish: the hard-link protocol

    @Test
    void testPublishLeavesNoTempFileBehind() throws IOException {
        assertTrue(storage.publish(at("log/0.json"), bytes("{}")).ok());
        assertEquals(List.of("0.json"), Directories.names(directory.resolve("log")));
    }

    @Test
    void testPublishConflictsWithAnExistingEmptyFileAndKeepsIt() throws IOException {
        // An empty file is an object, whoever wrote it: a crashed publish of another writer can leave one.
        Files.createDirectories(directory.resolve("log"));
        Files.createFile(directory.resolve("log/0.json"));
        final var error = storage.publish(at("log/0.json"), bytes("{}")).error();
        assertEquals(Kind.CONFLICT, error.kind());
        assertTrue(error.message().contains("Already exists"), error.message());
        assertEquals(0, Files.size(directory.resolve("log/0.json")));
        assertEquals(List.of("0.json"), Directories.names(directory.resolve("log")));
    }

    @Test
    void testPublishKeepsAnEmptyObjectHoweverOldItIs() throws IOException {
        final var target = at("empty");
        assertTrue(storage.create(target).value().commit().ok());
        Files.setLastModifiedTime(Path.of(target.path()),
                FileTime.from(Instant.now().minus(Duration.ofHours(1))));
        assertEquals(Kind.CONFLICT, storage.publish(target, bytes("x")).error().kind());
        assertEquals(0, Files.size(Path.of(target.path())));
    }

    @Test
    void testAnEmptyObjectStaysUntilRecoverIsToldNothingFollowsIt() throws IOException {
        // What a crashed 2.x publish leaves, and what other engines read as an empty object: an existing object,
        // however old.
        final var target = at("log/0.json");
        Files.createDirectories(Path.of(target.path()).getParent());
        Files.createFile(Path.of(target.path()));
        Files.setLastModifiedTime(Path.of(target.path()), FileTime.from(Instant.now().minus(Duration.ofDays(1))));
        final var refused = storage.publish(target, bytes("{}")).error();
        assertEquals(Kind.CONFLICT, refused.kind());
        assertTrue(refused.message().contains("Already exists"), refused.message());
        assertTrue(storage.recover(target).ok());
        assertEquals(0, Files.size(Path.of(target.path())));
        assertTrue(storage.recover(target, true).ok());
        assertTrue(storage.publish(target, bytes("{}")).ok());
        assertEquals("{}", Files.readString(Path.of(target.path())));
        try (var names = Files.list(Path.of(target.path()).getParent())) {
            assertEquals(List.of("0.json"), names.map(file -> file.getFileName().toString()).toList());
        }
    }

    @Test
    void testANameOfTheLongestLengthIsWrittenAndRecovered() throws IOException {
        // 255 bytes, the most a file name holds: the temp name is cut to fit, and marked by the whole name.
        final var name = "x".repeat(200) + "\u00e9".repeat(27) + "a";
        assertEquals(255, name.getBytes(StandardCharsets.UTF_8).length);
        final var created = at(name);
        final var output = storage.create(created).value();
        assertTrue(output.write(bytes("one")).ok());
        assertTrue(output.commit().ok());
        assertEquals("one", read(created));
        final var published = at(name.substring(0, name.length() - 1) + "b");
        assertTrue(storage.publish(published, bytes("two")).ok());
        assertEquals("two", read(published));
        // What a crashed writer of each leaves: recovering the first removes its temp file alone, though both share
        // their first 228 bytes.
        final var first = directory.resolve(LocalStorage.temp(name, "0123456789ab"));
        final var second = directory.resolve(LocalStorage.temp(published.path().substring(directory.toString()
                .length() + 1), "0123456789ab"));
        assertNotEquals(first, second);
        Files.write(first, bytes("x"));
        Files.write(second, bytes("x"));
        assertTrue(storage.recover(created).ok());
        assertFalse(Files.exists(first));
        assertTrue(Files.exists(second));
        assertEquals(Set.of(name, published.path().substring(directory.toString().length() + 1)), listed(root,
                false));
    }

    @Test
    void testAShortNameKeepsItsTempNameWhole() {
        assertEquals("a.bin.libbigdata-0123456789ab.tmp", LocalStorage.temp("a.bin", "0123456789ab"));
    }

    @Test
    void testRecoverWithLastNeverDeletesANonEmptyObject() throws IOException {
        final var target = at("log/0.json");
        assertTrue(storage.publish(target, bytes("{}")).ok());
        assertTrue(storage.recover(target, true).ok());
        assertEquals("{}", Files.readString(Path.of(target.path())));
    }

    @Test
    void testAPublishShowsNothingUntilItLandsNeverPartialContent() {
        final var target = at("log/0.json");
        final var seen = new LinkedHashMap<String, String>();
        final var watched = new LocalStorage((step, location) -> {
            final var file = Path.of(target.path());
            try {
                seen.put(step, Files.exists(file) ? Files.readString(file) : null);
            } catch (final IOException error) {
                throw new UncheckedIOException(error);
            }
        });
        assertTrue(watched.publish(target, bytes("{}")).ok());
        final var expected = new LinkedHashMap<String, String>();
        expected.put("written", null);
        expected.put("linked", "{}");
        // The synced step, once the directory is forced.
        expected.put("synced", "{}");
        assertEquals(expected, seen);
        assertEquals(Set.of("log/0.json"), listed(at("log"), true));
    }

    @Test
    void testALostReplyAfterTheLinkLandedIsOk() throws IOException {
        final var target = at("log/0.json");
        final var lossy = new LocalStorage((step, location) -> {
            if (step.equals("linked")) {
                throw new UncheckedIOException(new IOException("connection reset"));
            }
        });
        assertTrue(lossy.publish(target, bytes("{}")).ok());
        assertEquals("{}", read(target));
        assertEquals(List.of("0.json"), Directories.names(directory.resolve("log")));
    }

    @Test
    void testAFailureBeforeTheLinkLeavesNothingBehind() throws IOException {
        final var target = at("log/0.json");
        final var failing = new LocalStorage((step, location) -> {
            if (step.equals("written")) {
                throw new UncheckedIOException(new IOException("disk full"));
            }
        });
        assertEquals(Kind.IO, failing.publish(target, bytes("{}")).error().kind());
        assertEquals(List.of(), Directories.names(directory.resolve("log")));
        assertTrue(storage.publish(target, bytes("{}")).ok());
    }

    @Test
    void testAWriterOutsideTheProtocolThatGetsThereFirstIsNeverOverwritten() throws IOException {
        final var target = at("log/0.json");
        final var external = new LocalStorage((step, location) -> {
            if (step.equals("written")) {
                // A writer that never replaces a file (such as delta-rs's no-replace rename) lands first.
                try {
                    Files.writeString(Path.of(target.path()), "external", StandardOpenOption.CREATE_NEW);
                } catch (final IOException error) {
                    throw new UncheckedIOException(error);
                }
            }
        });
        assertEquals(Kind.CONFLICT, external.publish(target, bytes("ours")).error().kind());
        assertEquals("external", read(target));
        assertEquals(List.of("0.json"), Directories.names(directory.resolve("log")));
    }

    private void crash(final String name, final String step, final String content) throws Exception {
        final var outcome = PublishCrash.run(at(name), step, content);
        assertEquals(9, outcome.status(), outcome.output());
    }

    @Test
    void testAWriterKilledAfterWrittenLeavesAnUnlistedTempAndNoTarget() throws Exception {
        crash("v1.json", "written", "x");
        final var target = at("v1.json");
        assertEquals(Optional.empty(), storage.stat(target).value());
        assertEquals(Kind.MISSING, storage.open(target).error().kind());
        assertEquals(Set.of(), listed(root, false));
        assertEquals(1, Directories.names(directory).size());
        assertTrue(storage.recover(target).ok());
        assertEquals(List.of(), Directories.names(directory));
        assertTrue(storage.publish(target, bytes("b")).ok());
        assertEquals("b", read(target));
    }

    @Test
    void testACrashedPublishLeavesItsLocationPublishable() throws Exception {
        crash("v1.json", "written", "x");
        // Nothing blocks the location: the next publish wins at once.
        assertTrue(storage.publish(at("v1.json"), bytes("a")).ok());
        assertEquals("a", read(at("v1.json")));
        assertTrue(storage.recover(at("v1.json")).ok());
        assertEquals(List.of("v1.json"), Directories.names(directory));
        assertEquals("a", read(at("v1.json")));
    }

    @Test
    void testAWriterKilledAfterLinkingLeavesPublishedContent() throws Exception {
        crash("v1.json", "linked", "landed");
        assertEquals("landed", read(at("v1.json")));
        assertEquals(Set.of("v1.json"), listed(root, false));
        assertEquals(Kind.CONFLICT, storage.publish(at("v1.json"), bytes("b")).error().kind());
        assertTrue(storage.recover(at("v1.json")).ok());
        assertEquals(List.of("v1.json"), Directories.names(directory));
        assertEquals("landed", read(at("v1.json")));
    }

    /**
     * A publish killed after its synced step blocks no writer.
     */
    @Test
    void testAPublishKilledAfterSyncedBlocksNoWriter() throws Exception {
        crash("v1.json", "synced", "crashed");
        // Only the temp file, and the target it was linked to.
        assertEquals(2, Directories.names(directory).size());
        assertEquals(Kind.CONFLICT, storage.publish(at("v1.json"), bytes("b")).error().kind());
        assertEquals("crashed", read(at("v1.json")));
        assertTrue(storage.recover(at("v1.json")).ok());
        assertEquals(List.of("v1.json"), Directories.names(directory));
    }

    @Test
    void testAWriterKilledDuringAnEmptyPublishLeavesItAbsent() throws Exception {
        crash("v1.json", "written", "");
        assertEquals(Optional.empty(), storage.stat(at("v1.json")).value());
        assertTrue(storage.recover(at("v1.json")).ok());
        assertTrue(storage.publish(at("v1.json"), new byte[0]).ok());
        assertEquals(0, Files.size(directory.resolve("v1.json")));
    }

    @Test
    void testPublishersAfterACrashedPublishNeverBothWin() throws Exception {
        crash("v1.json", "written", "x");
        final var start = new CountDownLatch(1);
        final var wins = new AtomicInteger();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (var i = 0; i < 8; i++) {
                final var content = bytes("writer " + i);
                executor.submit(() -> {
                    start.await();
                    if (storage.publish(at("v1.json"), content).ok()) {
                        wins.incrementAndGet();
                    }
                    return null;
                });
            }
            start.countDown();
        }
        assertEquals(1, wins.get());
    }

    @Test
    void testRecoverRemovesOnlyItsOwnLocationsTemps() throws IOException {
        Files.writeString(directory.resolve("v1.json.0123456789ab.tmp"), "x");
        Files.writeString(directory.resolve("v2.json.0123456789ab.tmp"), "y");
        Files.writeString(directory.resolve("v1.json.notatoken.tmp"), "z");
        assertTrue(storage.recover(at("v1.json")).ok());
        assertEquals(List.of("v1.json.notatoken.tmp", "v2.json.0123456789ab.tmp"), Directories.names(directory));
    }

    @Test
    void testRecoverRestoresABackupWhenTheTargetIsMissing() throws IOException {
        // A crash mid Windows backup-swap of another writer: the target is gone, and the only intact copy is at
        // <target>.bak-<token>.
        final var target = at("registry.json");
        Files.writeString(Path.of(target.path() + ".bak-abc123"), "{\"t\":3}");
        assertTrue(storage.recover(target).ok());
        assertEquals("{\"t\":3}", read(target));
        assertEquals(List.of("registry.json"), Directories.names(directory));
    }

    // LocalStorage files: recover and heal

    @Test
    void testRecoverDeletesAnOrphanBackupBesideAnIntactTarget() throws IOException {
        final var target = at("registry.json");
        Files.writeString(Path.of(target.path()), "current");
        Files.writeString(Path.of(target.path() + ".bak-stale"), "old");
        assertTrue(storage.recover(target).ok());
        assertEquals("current", read(target));
        assertEquals(List.of("registry.json"), Directories.names(directory));
    }

    @Test
    void testRecoverIsANoOpWhenThereIsNothingToRecover() throws IOException {
        final var target = at("registry.json");
        Files.writeString(Path.of(target.path()), "data");
        assertTrue(storage.recover(target).ok());
        assertEquals("data", read(target));
        assertTrue(storage.recover(at("none/x.json")).ok());
    }

    @Test
    void testHealRestoresABackupAndKeepsAnEmptyTarget() throws IOException {
        final var target = at("registry.json");
        Files.writeString(Path.of(target.path() + ".bak-abc123"), "saved");
        assertTrue(storage.heal(target).ok());
        assertEquals("saved", read(target));
        final var empty = at("empty.json");
        Files.createFile(Path.of(empty.path()));
        assertTrue(storage.heal(empty).ok());
        assertEquals(0, Files.size(Path.of(empty.path())));
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testAListingDeniesALinkOutOfItsPrefix() throws IOException {
        Files.createDirectories(directory.resolve("in"));
        Files.writeString(directory.resolve("secret"), "x");
        Files.writeString(directory.resolve("in/a"), "a");
        Files.createSymbolicLink(directory.resolve("in/b"), directory.resolve("secret"));
        try (var entries = storage.list(at("in"), false)) {
            final var failures = entries.filter(entry -> !entry.ok()).toList();
            assertEquals(1, failures.size());
            assertEquals(Kind.DENIED, failures.getFirst().error().kind());
        }
    }

    // Confinement to the storage's prefix

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testAFlatListingListsALinkInsideItsPrefix() throws IOException {
        Files.createDirectories(directory.resolve("in"));
        Files.writeString(directory.resolve("in/a"), "a");
        Files.createSymbolicLink(directory.resolve("in/b"), directory.resolve("in/a"));
        assertEquals(Set.of("in/a", "in/b"), listed(at("in"), false));
    }

    @Test
    void testAFileNamedLikeAnOlderTempFileIsListed() throws IOException {
        Files.writeString(directory.resolve("f.0123456789ab.tmp"), "mine");
        assertEquals(Set.of("f.0123456789ab.tmp"), listed(root, false));
    }

    /**
     * The temp form, {@code <name>.libbigdata-<12 hex digits>.tmp}: never listed, written by create and publish.
     */
    @Test
    void testTempFilesHaveAFormOfTheirOwn() throws IOException {
        Files.writeString(directory.resolve("f.libbigdata-0123456789ab.tmp"), "theirs");
        assertEquals(Set.of(), listed(root, false));
        assertEquals(Set.of(), listed(root, true));
        final var output = storage.create(at("g")).value();
        assertTrue(output.write(bytes("g")).ok());
        try (var names = Files.list(directory)) {
            assertTrue(names.map(path -> path.getFileName().toString())
                    .anyMatch(name -> name.matches("g\\.libbigdata-[0-9a-f]{12}\\.tmp")));
        }
        output.abort();
    }

    @Test
    void testRecoverRemovesEachTempFormAndTheClaimMarkerOfItsTarget() throws IOException {
        Files.writeString(directory.resolve("v1.json.libbigdata-0123456789ab.tmp"), "x");
        Files.writeString(directory.resolve("v1.json.0123456789ab.tmp"), "y");
        Files.writeString(directory.resolve(".v1.json.claim"), "");
        Files.writeString(directory.resolve(".v2.json.claim"), "");
        Files.writeString(directory.resolve("v2.json.libbigdata-0123456789ab.tmp"), "z");
        assertTrue(storage.recover(at("v1.json")).ok());
        assertEquals(List.of(".v2.json.claim", "v2.json.libbigdata-0123456789ab.tmp"), Directories.names(directory));
    }

    /**
     * A test body that may fail with an {@link IOException}.
     */
    private interface Body {

        void run() throws IOException;
    }

    // LocalStorage paths the file system refuses

    @Test
    void testAPathHoldingANULIsInvalid() {
        // A NUL reaches a location through a child name or a table's reference; the JDK refuses the path.
        final var location = at("a\0b");
        final var message = "A path cannot hold a NUL character";
        failsWith(storage.open(location), Kind.INVALID, message);
        failsWith(storage.create(location), Kind.INVALID, message);
        failsWith(storage.publish(location, bytes("x")), Kind.INVALID, message);
        failsWith(storage.stat(location), Kind.INVALID, message);
        failsWith(storage.delete(location), Kind.INVALID, message);
        failsWith(storage.recover(location), Kind.INVALID, message);
        failsWith(storage.confine(root, location), Kind.INVALID, message);
        try (var entries = storage.list(location, true)) {
            failsWith(entries.findFirst().orElseThrow(), Kind.INVALID, message);
        }
    }

    // LocalStorage listing through links

    /**
     * The files a recursive listing of the root gives, by name below the root, one element for each entry.
     */
    private List<String> files() {
        try (var entries = storage.list(root, true)) {
            return entries.map(Result::value).filter(entry -> !entry.directory())
                    .map(entry -> root.within(entry.location()).orElseThrow()).sorted().toList();
        }
    }

    @Test
    @Tag("hostile")
    @Timeout(30)
    @DisabledOnOs(OS.WINDOWS)
    void testATreeOfLinksToSharedDirectoriesIsListedInLinearTime() throws IOException {
        // n0 to n13, each holding a file and two links to the next: 2^13 routes reach n13.
        final var levels = 14;
        for (var level = 0; level < levels; level++) {
            Files.createDirectories(directory.resolve("n" + level));
            Files.writeString(directory.resolve("n" + level + "/f.txt"), "x");
        }
        for (var level = 0; level < levels - 1; level++) {
            final var next = directory.resolve("n" + (level + 1));
            Files.createSymbolicLink(directory.resolve("n" + level + "/a"), next);
            Files.createSymbolicLink(directory.resolve("n" + level + "/b"), next);
        }
        final var started = System.nanoTime();
        final var files = files();
        final var elapsed = Duration.ofNanos(System.nanoTime() - started);
        assertEquals(levels, files.size(), () -> files.size() + " files listed, such as " + files.getFirst());
        assertTrue(elapsed.compareTo(Duration.ofSeconds(5)) < 0, () -> "listed in " + elapsed);
    }

    // LocalStorage stream reads after a fault

    /**
     * The bytes a stream of {@code input} from {@code offset} gives, or the Err that ends it.
     */
    private static Result<byte[], ErrorDetails> streamed(final Input input, final long offset) {
        final var bytes = new ByteArrayOutputStream();
        try (var chunks = input.stream(offset)) {
            for (final var chunk : (Iterable<Result<byte[], ErrorDetails>>) chunks::iterator) {
                if (!chunk.ok()) {
                    return chunk;
                }
                bytes.writeBytes(chunk.value());
            }
        }
        return Result.ok(bytes.toByteArray());
    }

    @Test
    void testAFailedStreamReadLeavesNoStaleCursor() throws IOException {
        final var content = new byte[200];
        for (var i = 0; i < content.length; i++) {
            content[i] = (byte) i;
        }
        Files.write(directory.resolve("f.bin"), content);
        final var armed = new AtomicBoolean();
        final var faulty = new LocalStorage(path -> new Faulty(FileChannel.open(path, StandardOpenOption.READ), armed));
        try (var input = faulty.open(at("f.bin")).value()) {
            assertArrayEquals(content, streamed(input, 0).value());
            // The channel moves to 100, then its read fails: where it stands is unknown, not the 200 the last read
            // left.
            armed.set(true);
            assertFalse(streamed(input, 100).ok());
            assertArrayEquals(new byte[0], streamed(input, 200).value());
            assertArrayEquals(Arrays.copyOfRange(content, 10, 200), streamed(input, 10).value());
        }
    }
}
