package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.arrow.internal.Footer;
import com.libdbm.bigdata.format.arrow.internal.Messages.Block;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Dictionary-encoded columns read as their values, from a stream's dictionary batches and a file's footer
 * dictionaries, a delta adding to its dictionary and another batch replacing it, through every read path; an index
 * outside its dictionary, a record batch before its dictionary and a footer dictionary block holding a record batch
 * are CORRUPT. The fixtures under {@code dictionary/} are pyarrow 24's: {@code delta.arrow} and {@code .arrows} (two
 * batches, {@code id} int64 and {@code s} a dictionary of strings, the second adding {@code c} by a delta),
 * {@code replaced.arrows} (int8 indices, the second batch replacing the dictionary), {@code outside.arrows} (index 7
 * of two values), {@code types.arrow} and
 * {@code .arrows} (uint8 indices into 200 strings, int16 indices into int64 values, and a dictionary inside a
 * struct), {@code compressed.arrow} (ZSTD) and {@code undefined.arrows} (delta.arrows with its dictionary batches
 * removed). Every test has a timeout, since a read loops over the messages.
 */
@Timeout(60)
class DictionaryTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final ArrowReader READER = new ArrowReader(ArrowOptions.defaults());

    private static final List<String> VALUES = Arrays.asList("a", "b", null, "c", "a");

    @TempDir
    private Path directory;

    private static Path fixture(final String name) {
        try {
            return Path.of(Objects.requireNonNull(DictionaryTests.class.getResource("dictionary/" + name)).toURI());
        } catch (final URISyntaxException error) {
            throw new IllegalStateException(error);
        }
    }

    private static Location location(final String name) {
        return Location.file(fixture(name).toString());
    }

    private static byte[] bytes(final String name) {
        try {
            return Files.readAllBytes(fixture(name));
        } catch (final IOException error) {
            throw new IllegalStateException(error);
        }
    }

    private static Table read(final String name) {
        return ok(READER.read(LOCAL, location(name), ScanOptions.defaults()));
    }

    // The tables of batches of size rows, each Ok.
    private static List<Table> batches(final String name, final int size, final ScanOptions options) {
        final var out = new ArrayList<Table>();
        try (var batches = READER.batches(LOCAL, location(name), size, options)) {
            batches.forEach(batch -> out.add(ok(batch)));
        }
        return out;
    }

    // A footer Block struct's 24 bytes.
    private static byte[] block(final Block block) {
        return ByteBuffer.allocate(24).order(ByteOrder.LITTLE_ENDIAN).putLong(0, block.offset())
                .putInt(8, block.metadata()).putLong(16, block.body()).array();
    }

    @Test
    void testADictionaryColumnReadsAsItsValuesWithADelta() {
        for (final var name : List.of("delta.arrow", "delta.arrows")) {
            final var table = read(name);
            assertEquals(VALUES, table.column("s").value().orElseThrow().values(), name);
            assertEquals(DataType.STRING, table.schema().field("s").orElseThrow().type(), name);
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L), table.column("id").value().orElseThrow().values(), name);
            assertEquals(VALUES, ok(READER.read(bytes(name))).column("s").value().orElseThrow().values(), name);
            final var batched = batches(name, 2, ScanOptions.defaults());
            assertEquals(List.of(2, 1, 2), batched.stream().map(Table::size).toList(), name);
            assertEquals(VALUES, batched.stream().flatMap(batch -> batch.column("s").value().orElseThrow().values()
                    .stream()).toList(), name);
            assertEquals(DataType.STRING, ok(READER.schema(LOCAL, location(name), ScanOptions.defaults()))
                    .field("s").orElseThrow().type(), name);
        }
    }

    @Test
    void testAProjectionSkipsOrKeepsADictionaryColumn() {
        for (final var name : List.of("delta.arrow", "delta.arrows")) {
            final var ids = ok(READER.read(LOCAL, location(name), ScanOptions.builder().projection(List.of("id"))
                    .build()));
            assertEquals(List.of("id"), ids.schema().names(), name);
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L), ids.column("id").value().orElseThrow().values(), name);
            final var strings = batches(name, 10, ScanOptions.builder().projection(List.of("s")).build());
            assertEquals(VALUES, strings.stream().flatMap(batch -> batch.column("s").value().orElseThrow().values()
                    .stream()).toList(), name);
        }
    }

    @Test
    void testADictionaryBatchThatIsNotADeltaReplacesTheValues() {
        assertEquals(List.of("a", "b", "y", "x"), read("replaced.arrows").column("s").value().orElseThrow().values());
    }

    @Test
    void testACompressedDictionaryReads() {
        assertEquals(Arrays.asList("a", "b", null),
                read("compressed.arrow").column("s").value().orElseThrow().values());
    }

    @Test
    void testUnsignedIndicesAndNestedDictionariesRead() {
        for (final var name : List.of("types.arrow", "types.arrows")) {
            final var table = read(name);
            assertEquals(Arrays.asList("199", "0", null, "150"), table.column("u").value().orElseThrow().values(),
                    name);
            assertEquals(List.of(20L, 10L, 20L, 20L), table.column("n").value().orElseThrow().values(), name);
            assertEquals(DataType.INT64, table.schema().field("n").orElseThrow().type(), name);
            final var structs = table.column("st").value().orElseThrow().values();
            assertEquals(Map.of("k", 1L, "v", "p"), structs.getFirst(), name);
            assertEquals(Map.of("k", 2L, "v", "q"), structs.get(1), name);
            assertTrue(((Map<?, ?>) structs.get(3)).containsKey("v") && ((Map<?, ?>) structs.get(3)).get("v") == null,
                    name);
        }
    }

    @Test
    void testAnIndexOutsideItsDictionaryIsCorrupt() {
        final var message = "Arrow column s: dictionary index 7 outside its 2 values";
        failsWith(READER.read(LOCAL, location("outside.arrows"), ScanOptions.defaults()), Kind.CORRUPT, message);
        failsWith(READER.read(bytes("outside.arrows")), Kind.CORRUPT, message);
        try (var batches = READER.batches(LOCAL, location("outside.arrows"), 10, ScanOptions.defaults())) {
            failsWith(batches.findFirst().orElseThrow(), Kind.CORRUPT, message);
        }
    }

    @Test
    void testARecordBatchBeforeItsDictionaryIsCorrupt() {
        failsWith(READER.read(LOCAL, location("undefined.arrows"), ScanOptions.defaults()), Kind.CORRUPT,
                "Arrow column s uses dictionary 0, which no dictionary batch before it gave");
    }

    @Test
    void testAFooterDictionaryBlockHoldingARecordBatchIsCorrupt() throws IOException {
        // delta.arrow's footer lists its two dictionary batches, the delta second: the delta's block is made its
        // first record batch's.
        final var bytes = bytes("delta.arrow");
        final var index = Footer.of(bytes);
        assertEquals(2, index.dictionaries().size());
        final var from = block(index.dictionaries().get(1));
        final var to = block(index.blocks().getFirst());
        var found = 0;
        for (var at = 0; at + 24 <= bytes.length; at++) {
            if (Arrays.equals(bytes, at, at + 24, from, 0, 24)) {
                System.arraycopy(to, 0, bytes, at, 24);
                found++;
            }
        }
        assertEquals(1, found);
        final var file = directory.resolve("misplaced.arrow");
        Files.write(file, bytes);
        final var message = "An Arrow footer dictionary block holds a record batch";
        failsWith(READER.read(LOCAL, Location.file(file.toString()), ScanOptions.defaults()), Kind.CORRUPT, message);
        failsWith(READER.read(LOCAL, Location.file(file.toString()), ScanOptions.builder().projection(List.of("id"))
                .build()), Kind.CORRUPT, message);
        failsWith(READER.read(bytes), Kind.CORRUPT, message);
    }
}
