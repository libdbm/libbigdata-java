package com.libdbm.bigdata.storage;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import com.libdbm.bigdata.core.Kind;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * Durable local storage: a directory that cannot be synced is indeterminate, a durable publish or close syncs its
 * directory and one not durable none, and a durable create syncs each directory it makes. The storage's test hook
 * for a directory fsync counts, or fails, each one.
 */
@DisabledOnOs(OS.WINDOWS)
class DurableTests {

    @TempDir
    private Path directory;

    private Path root;

    private static byte[] bytes(final String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static String text(final Path path) throws IOException {
        return Files.readString(path, StandardCharsets.UTF_8);
    }

    /**
     * A directory sync that works, counted in {@code count}.
     */
    private static Consumer<Path> counted(final AtomicInteger count) {
        return path -> {
            count.incrementAndGet();
            LocalStorage.fsync(path);
        };
    }

    @BeforeEach
    void setup() throws IOException {
        root = directory.toRealPath();
    }

    private Location at(final String name) {
        return Location.file(root.resolve(name).toString());
    }

    @Test
    void testADirectoryThatCannotBeSyncedIsIndeterminate() throws IOException {
        final Consumer<Path> refused = path -> {
            throw new UncheckedIOException(new IOException("Input/output error"));
        };
        final var storage = new LocalStorage(null, true, refused);
        failsWith(storage.publish(at("v1.json"), bytes("x")), Kind.INDETERMINATE);
        // The content is in place; only its durability is unknown.
        assertEquals("x", text(root.resolve("v1.json")));
        final var output = ok(storage.create(at("out.bin")));
        ok(output.write(bytes("y")));
        failsWith(output.commit(), Kind.INDETERMINATE, "is in place, but its directory could not be synced");
        // Kept: a second commit reports it again, never Ok (durable).
        failsWith(output.commit(), Kind.INDETERMINATE, "is in place, but its directory could not be synced");
        assertEquals("y", text(root.resolve("out.bin")));
    }

    @Test
    void testADurablePublishOrCloseSyncsItsDirectoryNotDurableNone() {
        for (final var durable : List.of(true, false)) {
            final var syncs = new AtomicInteger();
            final var steps = new ArrayList<String>();
            final var storage = new LocalStorage((step, location) -> steps.add(step), durable, counted(syncs));
            ok(storage.publish(at("p" + durable), bytes("x")));
            final var output = ok(storage.create(at("c" + durable)));
            ok(output.write(bytes("y")));
            ok(output.commit());
            assertEquals(durable ? 2 : 0, syncs.get());
            assertEquals(durable ? List.of("written", "linked", "synced", "flush", "synced")
                    : List.of("written", "linked", "flush"), steps);
        }
    }

    @Test
    void testADurableCreateSyncsEachDirectoryItMakes() {
        final var syncs = new AtomicInteger();
        final var storage = new LocalStorage(null, true, counted(syncs));
        final var output = ok(storage.create(at("a/b/c/f")));
        // a, b and c are made: the parent of each is synced.
        assertEquals(3, syncs.get());
        ok(output.write(new byte[]{1}));
        ok(output.commit());
        // And the file's directory once it is in place.
        assertEquals(4, syncs.get());
    }
}
