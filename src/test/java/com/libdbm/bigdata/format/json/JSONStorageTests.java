package com.libdbm.bigdata.format.json;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.Stores;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Tests reading JSON through Storage, each against a memory and a local store, and that reader failures are reported
 * as an Err.
 */
class JSONStorageTests {

    @RegisterExtension
    final Stores stores = new Stores();
    @TempDir
    private Path directory;

    private static byte[] bom(final String text) {
        final var body = text.getBytes(StandardCharsets.UTF_8);
        final var bytes = new byte[3 + body.length];
        bytes[0] = (byte) 0xEF;
        bytes[1] = (byte) 0xBB;
        bytes[2] = (byte) 0xBF;
        System.arraycopy(body, 0, bytes, 3, body.length);
        return bytes;
    }

    private Store store(final String name) {
        return new Store(stores.storage(name), stores.root(name));
    }

    // JSON through Storage

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAMissingObjectIsMissing(final String name) {
        final var store = store(name);
        final var result = new JSONReader(JSONOptions.defaults())
                .read(store.storage(), store.at("none.json"), ScanOptions.defaults());
        assertEquals(Kind.MISSING, result.error().kind());
    }

    // A leading UTF-8 byte-order mark is stripped, as RFC 8259 section 8.1 allows.

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testALeadingByteOrderMarkIsStrippedOnEveryReadPath(final String name) throws IOException {
        final var store = store(name);
        final var json = store.at("bom.json");
        final var lines = store.at("bom.jsonl");
        if (!name.equals("local")) {
            store.storage().publish(json, bom("[{\"a\":1}]")).value();
            store.storage().publish(lines, bom("{\"a\":1}\n")).value();
        } else {
            final var root = Path.of(store.root().path());
            Files.createDirectories(root);
            Files.write(root.resolve("bom.json"), bom("[{\"a\":1}]"));
            Files.write(root.resolve("bom.jsonl"), bom("{\"a\":1}\n"));
        }
        final var reader = new JSONReader(JSONOptions.defaults());
        final var capped = ScanOptions.builder().maxBytes(1L << 20).build();
        final var uncapped = ScanOptions.builder().maxBytes(null).maxRows(null).build();
        for (final var location : List.of(json, lines)) {
            for (final var options : List.of(capped, uncapped)) {
                assertEquals(List.of(Map.of("a", 1L)),
                        reader.read(store.storage(), location, options).value().rows());
            }
            try (var batches = reader.batches(store.storage(), location, 10, ScanOptions.defaults(), null)) {
                assertEquals(List.of(Map.of("a", 1L)),
                        batches.toList().getFirst().value().rows());
            }
        }
        assertEquals(List.of(Map.of("a", 1L)), reader.read(
                new ByteArrayInputStream(bom("[{\"a\":1}]")), ScanOptions.defaults()).value().rows());
    }

    @Test
    void testAMissingPathIsKindMissingForEveryReader() {
        final var none = Location.file(directory.resolve("none.json").toString());
        final var result = new JSONReader(JSONOptions.defaults()).read(new LocalStorage(), none,
                ScanOptions.defaults());
        assertEquals(Kind.MISSING, result.error().kind(), "JsonReader");
    }

    // reader boundaries report failures as Err

    @Test
    void testACorruptFileIsKindCorrupt() throws IOException {
        final var path = directory.resolve("bad.json");
        Files.writeString(path, "[{],", StandardCharsets.UTF_8);
        final var result = new JSONReader(JSONOptions.defaults()).read(new LocalStorage(),
                Location.file(path.toString()), ScanOptions.defaults());
        assertEquals(Kind.CORRUPT, result.error().kind());
    }

    private record Store(Storage storage, Location root) {

        Location at(final String name) {
            return root.child(name).value();
        }
    }
}
