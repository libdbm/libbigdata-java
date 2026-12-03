package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.parquet.ParquetFile;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.storage.internal.Handles;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link LocalStorage}'s handle cap: at most that many channels open besides those a read holds, an input past it
 * opening its file again at its next read, as the same file or not at all; a channel closed by an interrupt opened
 * again; and no cap keeping every channel open, as before.
 */
class HandlesTests {

    @TempDir
    private Path directory;

    private byte[] bytes;

    /**
     * A Parquet file of rows {@code base} to {@code base + 9}.
     */
    private Location parquet(final String name, final long base) {
        final var location = Location.file(directory.resolve(name).toString());
        final var rows = LongStream.range(base, base + 10).mapToObj(id -> Map.<String, Object>of("id", id)).toList();
        ok(DataFrame.of(ok(Table.rows("t", rows))).write(location, ParquetOptions.defaults()));
        return location;
    }

    private Location file(final String name) throws IOException {
        final var path = directory.resolve(name);
        Files.write(path, bytes);
        return Location.file(path.toString());
    }

    private static List<Map<String, Object>> rows(final ParquetFile file) {
        return ok(file.read(0, List.of("id"))).rows();
    }

    @BeforeEach
    void setup() {
        bytes = new byte[200_000];
        new Random(7).nextBytes(bytes);
    }

    @Test
    void testACappedStorageReadsEveryFileWithinItsCap() {
        final var storage = new LocalStorage(false, 4);
        final var files = new ArrayList<ParquetFile>();
        for (var index = 0; index < 100; index++) {
            files.add(ok(ParquetFile.open(storage, parquet("f" + index + ".parquet", index * 10L),
                    ParquetOptions.defaults())));
            assertTrue(storage.handles().count() <= 4, () -> "open: " + storage.handles().count());
        }
        for (var index = 0; index < 100; index++) {
            assertEquals(index * 10L, rows(files.get(index)).getFirst().get("id"));
            assertTrue(storage.handles().count() <= 4);
        }
        files.forEach(ParquetFile::close);
        assertEquals(0, storage.handles().count());
    }

    @Test
    void testConcurrentReadsUnderACapGiveTheSerialTables() throws Exception {
        final var storage = new LocalStorage(false, 4);
        final var files = new ArrayList<ParquetFile>();
        final var expected = new ArrayList<List<Map<String, Object>>>();
        for (var index = 0; index < 50; index++) {
            final var file = ok(ParquetFile.open(storage, parquet("c" + index + ".parquet", index * 10L),
                    ParquetOptions.defaults()));
            files.add(file);
            expected.add(rows(file));
        }
        final var tasks = new ArrayList<Callable<List<List<Map<String, Object>>>>>();
        for (var thread = 0; thread < 8; thread++) {
            tasks.add(() -> {
                final var read = new ArrayList<List<Map<String, Object>>>();
                for (var round = 0; round < 5; round++) {
                    read.clear();
                    files.forEach(file -> read.add(rows(file)));
                }
                return read;
            });
        }
        try (var executor = Executors.newFixedThreadPool(8)) {
            for (final var future : executor.invokeAll(tasks)) {
                assertEquals(expected, future.get());
            }
        }
        files.forEach(ParquetFile::close);
        assertEquals(0, storage.handles().count());
    }

    @Test
    void testWithoutACapEveryChannelStaysOpen() throws IOException {
        final var storage = new LocalStorage(false, 0);
        final var inputs = new ArrayList<Input>();
        for (var index = 0; index < 10; index++) {
            inputs.add(ok(storage.open(file("u" + index))));
        }
        assertEquals(10, storage.handles().count());
        inputs.forEach(Input::close);
        inputs.getFirst().close();
        assertEquals(0, storage.handles().count());
    }

    @Test
    void testALeasedChannelIsNeverClosed() throws IOException {
        final var handles = new Handles(1);
        file("a");
        final var first = handles.open(directory.resolve("a"));
        final var channel = handles.lease(first);
        file("b");
        final var second = handles.open(directory.resolve("b"));
        handles.lease(second);
        assertTrue(channel.isOpen());
        assertEquals(2, handles.count());
        handles.release(first);
        handles.release(second);
        assertEquals(1, handles.count());
        handles.close(first);
        handles.close(second);
        assertEquals(0, handles.count());
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testAnOpenThatWaitsHoldsUpNoOtherHandle() throws Exception {
        // a's channel is trimmed, then a named pipe takes its path: opening it again waits for a writer.
        final var handles = new Handles(1);
        file("a");
        final var first = handles.open(directory.resolve("a"));
        file("b");
        final var second = handles.open(directory.resolve("b"));
        Files.delete(directory.resolve("a"));
        assertEquals(0, new ProcessBuilder("mkfifo", directory.resolve("a").toString()).start().waitFor());
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            final var waiting = executor.submit(() -> handles.lease(first));
            try {
                Thread.sleep(200);
                // The other handle leases at once while the first open waits.
                final var leased = executor.submit(() -> handles.lease(second)).get(2, TimeUnit.SECONDS);
                assertTrue(leased.isOpen());
                handles.release(second);
            } finally {
                // A writer lets the open finish, whatever the test found: the pipe is not the file first opened.
                Files.newOutputStream(directory.resolve("a")).close();
            }
            final var error = assertThrows(ExecutionException.class, () -> waiting.get(5, TimeUnit.SECONDS));
            assertInstanceOf(Handles.Changed.class, error.getCause());
        }
        handles.close(first);
        handles.close(second);
        assertEquals(0, handles.count());
    }

    @Test
    void testLeasesRacingToOpenOneHandleKeepOneChannel() throws Exception {
        final var handles = new Handles(1);
        file("a");
        file("b");
        final var first = handles.open(directory.resolve("a"));
        final var second = handles.open(directory.resolve("b"));
        try (var executor = Executors.newFixedThreadPool(8)) {
            for (var round = 0; round < 200; round++) {
                // Leasing and releasing b trims a's channel, so every lease below opens a again.
                handles.lease(second);
                handles.release(second);
                final var ready = new CountDownLatch(8);
                final var leases = new ArrayList<Future<FileChannel>>();
                for (var thread = 0; thread < 8; thread++) {
                    leases.add(executor.submit(() -> {
                        ready.countDown();
                        ready.await();
                        return handles.lease(first);
                    }));
                }
                final var channels = new HashSet<FileChannel>();
                for (final var lease : leases) {
                    channels.add(lease.get());
                }
                assertEquals(1, channels.size(), "round " + round);
                assertTrue(channels.iterator().next().isOpen());
                // a's one channel, b's idle one trimmed to keep the cap.
                assertEquals(1, handles.count(), "round " + round);
                for (var thread = 0; thread < 8; thread++) {
                    handles.release(first);
                }
                assertEquals(1, handles.count());
            }
        }
        handles.close(first);
        handles.close(second);
        assertEquals(0, handles.count());
    }

    @Test
    void testTheDefaultCapIs256() throws IOException {
        final var storage = new LocalStorage(false);
        final var inputs = new ArrayList<Input>();
        for (var index = 0; index < 300; index++) {
            final var path = Files.write(directory.resolve("d" + index), new byte[]{1});
            inputs.add(ok(storage.open(Location.file(path.toString()))));
        }
        assertEquals(LocalStorage.HANDLES, storage.handles().count());
        assertEquals(256, LocalStorage.HANDLES);
        inputs.forEach(Input::close);
    }

    @Test
    void testANegativeCapIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> new LocalStorage(false, -1));
    }

    @Test
    void testAFileRenamedOverSinceItsChannelClosedIsConflict() throws IOException {
        final var storage = new LocalStorage(false, 1);
        final var first = file("a");
        try (var input = ok(storage.open(first)); var other = ok(storage.open(file("b")))) {
            assertEquals(1, storage.handles().count());
            Files.write(directory.resolve("c"), new byte[]{1, 2, 3});
            Files.move(directory.resolve("c"), directory.resolve("a"), StandardCopyOption.REPLACE_EXISTING,
                    StandardCopyOption.ATOMIC_MOVE);
            failsWith(input.read(0, 3), Kind.CONFLICT, "changed since it was opened");
            ok(other.read(0, 3));
        }
    }

    @Test
    void testAFileDeletedSinceItsChannelClosedIsMissing() throws IOException {
        final var storage = new LocalStorage(false, 1);
        try (var input = ok(storage.open(file("a"))); var other = ok(storage.open(file("b")))) {
            Files.delete(directory.resolve("a"));
            failsWith(input.read(0, 3), Kind.MISSING);
            ok(other.read(0, 3));
        }
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testWithoutACapADeletedFileIsStillRead() throws IOException {
        final var storage = new LocalStorage(false, 0);
        try (var input = ok(storage.open(file("a")))) {
            Files.delete(directory.resolve("a"));
            assertArrayEquals(Arrays.copyOf(bytes, 3), ok(input.read(0, 3)));
        }
    }

    @Test
    void testAReadAfterAnInterruptedOneSucceeds() throws IOException {
        final var storage = new LocalStorage(false);
        try (var input = ok(storage.open(file("a")))) {
            Thread.currentThread().interrupt();
            try {
                failsWith(input.read(0, 3), Kind.IO);
            } finally {
                Thread.interrupted();
            }
            assertArrayEquals(Arrays.copyOf(bytes, 3), ok(input.read(0, 3)));
            assertEquals(1, storage.handles().count());
        }
    }

    @Test
    void testAStreamContinuesAfterItsChannelIsOpenedAgain() throws IOException {
        final var storage = new LocalStorage(false, 1);
        try (var input = ok(storage.open(file("a"))); var other = ok(storage.open(file("b")))) {
            final var out = new ByteArrayOutputStream();
            final var iterator = input.stream(0).iterator();
            out.writeBytes(ok(iterator.next()));
            // Reading the other file closes this one's channel.
            ok(other.read(0, 3));
            assertEquals(1, storage.handles().count());
            iterator.forEachRemaining(chunk -> out.writeBytes(ok(chunk)));
            assertArrayEquals(bytes, out.toByteArray());
        }
    }
}
