package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Roaring;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.DeltaLog.Vector;
import com.libdbm.bigdata.format.delta.internal.Actions;
import com.libdbm.bigdata.format.delta.internal.Vectors;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link Vectors}: deletion vector robustness, a short deletion-vector path being CORRUPT, Z85 both ways against the
 * reference output, the written bytes against the reference bytes, an inline vector, absolute paths and their
 * confinement, a bad magic, the descriptor's length, another storage type, the {@code Input} closed on failure, and
 * every fixture's vectors.
 */
class VectorTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    /**
     * The reference {@code .bin} file for the rows 1, 5 and 9.
     */
    private static final String BIN = "0100000026d1d339640100000000000000000000003a3000000100000000000200100000000100"
            + "05000900d3404de9";

    /**
     * The reference reads this inline vector (the payload above, padded to a multiple of four bytes) as 1, 5 and 9.
     */
    private static final String INLINE = "^Bg9^0rr910000000000iXQKl0rr91000625c8Xg0rro62(<@9";

    @TempDir
    Path dir;

    private static Roaring rows(final long... values) {
        final var rows = new Roaring();
        for (final var value : values) {
            rows.add(value);
        }
        return rows;
    }

    private static Result<Roaring, ErrorDetails> load(final Storage storage, final Location root,
            final Vector vector, final boolean external) {
        return Malformed.capture(() -> Vectors.load(storage, root, vector, external, null));
    }

    private Location root() {
        return Location.file(dir.toString());
    }

    private Vectors.Written write(final long... values) {
        return ok(Malformed.capture(() -> Vectors.write(LOCAL, root(), rows(values))));
    }

    /**
     * A storage counting the inputs it opens and closes.
     */
    private static final class Watched implements Storage {

        private final Storage inner;
        private final AtomicInteger opened = new AtomicInteger();
        private final AtomicInteger closed = new AtomicInteger();

        Watched(final Storage inner) {
            this.inner = inner;
        }

        @Override
        public String scheme() {
            return inner.scheme();
        }

        @Override
        public Result<Input, ErrorDetails> open(final Location location) {
            return inner.open(location).map(input -> {
                opened.incrementAndGet();
                return new Input() {
                    @Override
                    public long length() {
                        return input.length();
                    }

                    @Override
                    public Result<byte[], ErrorDetails> read(final long offset, final int count) {
                        return input.read(offset, count);
                    }

                    @Override
                    public Stream<Result<byte[], ErrorDetails>> stream(final long offset) {
                        return input.stream(offset);
                    }

                    @Override
                    public void close() {
                        closed.incrementAndGet();
                        input.close();
                    }
                };
            });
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
            return inner.list(prefix, recursive);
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

    @Nested
    class DeletionVectorRobustness {

        @Test
        void testAValidDeletionVectorRoundTrips() {
            final var written = write(1, 5, 9);
            final var loaded = ok(load(LOCAL, root(), written.vector(), false));
            assertArrayEquals(new long[]{1, 5, 9}, loaded.values().toArray());
            assertTrue(loaded.contains(5));
            assertFalse(loaded.contains(2));
            assertFalse(loaded.isEmpty());
        }

        @Test
        void testATruncatedBinFileThrowsFormatException() throws IOException {
            final var written = write(2, 4, 6);
            final var file = Path.of(written.location().path());
            final var bytes = Files.readAllBytes(file);
            Files.write(file, Arrays.copyOf(bytes, bytes.length - 6));
            failsWith(load(LOCAL, root(), written.vector(), false), Kind.CORRUPT, "truncated");
        }

        @Test
        void testACRCCorruptedDeletionVectorThrowsFormatException() throws IOException {
            final var written = write(3, 7);
            final var file = Path.of(written.location().path());
            final var bytes = Files.readAllBytes(file);
            bytes[bytes.length - 6] ^= (byte) 0xFF;
            Files.write(file, bytes);
            failsWith(load(LOCAL, root(), written.vector(), false), Kind.CORRUPT,
                    "Deletion vector CRC-32 mismatch (corrupt)");
        }

        @Test
        void testAnOversizedDeclaredLengthIsRejectedBeforeAllocation() throws IOException {
            final var bin = dir.resolve("huge.bin");
            final var huge = 1 << 30;
            Files.write(bin, ByteBuffer.allocate(4).putInt(huge).array());
            final var vector = new Vector("p", bin.toString(), 0, huge, 0);
            failsWith(load(LOCAL, root(), vector, false), Kind.CORRUPT, "over the");
        }

        @Test
        void testAMalformedZ85DescriptorThrowsFormatException() {
            final var vector = new Vector("u", "0".repeat(19) + " ", 1, 0, 0);
            failsWith(load(LOCAL, root(), vector, false), Kind.CORRUPT, "invalid Z85 character (code unit 32)");
        }
    }

    @Nested
    class LakeScanDetails {

        @Test
        void testAShortDeletionVectorPathIsCorrupt() {
            final var vector = new Vector("u", "abc", null, 1, 1);
            failsWith(Malformed.capture(() -> Vectors.locate(root(), vector)), Kind.CORRUPT,
                    "Delta deletion vector \"abc\" is shorter than its 20-character encoded UUID");
        }
    }

    @Nested
    class Z85 {

        /**
         * UUIDs and their reference Z85 text.
         */
        private static final Map<String, String> REFERENCE = Map.of(
                "S%Dhip%IO>WqRC$qs8%O", "ab08b7a6-50ce-47e3-b56f-98ea51ecd91a",
                "}wQnCSiwJgTJ8yqi45p&", "fa1b184d-a8b0-4021-acc7-1edc382765d8",
                "Y7nz^pL?:vGDTB#]^uau", "baf346f8-4f89-4bfa-8421-5801f5279813",
                "[G{!KkeZcBQ0$5^H4+Xe", "f1264878-3ec4-4c80-a1d4-1c5b85f7038d");

        @Test
        void testEachUUIDIsWritten() {
            REFERENCE.forEach((text, uuid) -> {
                final var bytes = HexFormat.of().parseHex(uuid.replace("-", ""));
                assertEquals(text, Vectors.encode(bytes));
                assertArrayEquals(bytes, ok(Malformed.capture(() -> Vectors.decode(text))));
                final var vector = new Vector("u", text, 1, 0, 0);
                assertEquals(Optional.of(Location.file(dir.resolve("deletion_vector_" + uuid + ".bin").toString())),
                        ok(Malformed.capture(() -> Vectors.locate(root(), vector))));
            });
        }

        /**
         * A group of five digits whose value is past 32 bits encodes no four bytes: CORRUPT, not truncated.
         */
        @Test
        void testAGroupPast32BitsIsCorrupt() {
            assertArrayEquals(new byte[]{-1, -1, -1, -1}, ok(Malformed.capture(() -> Vectors.decode("%nSc0"))));
            failsWith(Malformed.capture(() -> Vectors.decode("#####")), Kind.CORRUPT, "past 32 bits");
        }

        @Test
        void testTheStandardVector() {
            final var bytes = HexFormat.of().parseHex("864fd26fb559f75b");
            assertEquals("HelloWorld", Vectors.encode(bytes));
            assertArrayEquals(bytes, ok(Malformed.capture(() -> Vectors.decode("HelloWorld"))));
            assertEquals("%nSc0", Vectors.encode(new byte[]{-1, -1, -1, -1}));
            assertArrayEquals(new byte[]{-1, -1, -1, -1}, ok(Malformed.capture(() -> Vectors.decode("%nSc0"))));
        }

        @Test
        void testALengthNotAMultipleOfFive() {
            failsWith(Malformed.capture(() -> Vectors.decode("abcd")), Kind.CORRUPT,
                    "Z85 length 4 not a multiple of 5");
            failsWith(Malformed.capture(() -> Vectors.decode("abcdé")), Kind.CORRUPT,
                    "invalid Z85 character (code unit 233)");
            assertThrows(IllegalArgumentException.class, () -> Vectors.encode(new byte[3]));
        }

        @Test
        void testAPrefixedPath() {
            final var vector = new Vector("u", "ab/0000000000000000000a", 1, 0, 0);
            assertEquals(Optional.of(Location.file(dir.resolve("ab/deletion_vector_00000000-0000-0000-0000-"
                    + "00000000000a.bin").toString())), ok(Malformed.capture(() -> Vectors.locate(root(), vector))));
            assertEquals(Optional.empty(), ok(Malformed.capture(() -> Vectors.locate(root(), new Vector("i", "x",
                    null, 0, 0)))));
        }
    }

    @Nested
    class Framing {

        @Test
        void testTheWrittenBytes() throws IOException {
            final var written = write(1, 5, 9);
            assertEquals(BIN, HexFormat.of().formatHex(Files.readAllBytes(Path.of(written.location().path()))));
            assertEquals("u", written.vector().type());
            assertEquals(1, written.vector().offset());
            assertEquals(38, written.vector().size());
            assertEquals(3, written.vector().cardinality());
            assertTrue(written.location().name().matches("deletion_vector_[0-9a-f-]{36}\\.bin"));
        }

        @Test
        void testAnInlineVector() {
            final var vector = new Vector("i", INLINE, null, 40, 3);
            assertArrayEquals(new long[]{1, 5, 9}, ok(load(LOCAL, root(), vector, false)).values().toArray());
            failsWith(load(LOCAL, root(), new Vector("i", INLINE, null, 40, 4), false), Kind.CORRUPT,
                    "Roaring decoded 3 values but the descriptor declared 4");
        }

        @Test
        void testABadMagic() {
            failsWith(load(LOCAL, root(), new Vector("i", "HelloWorld", null, 8, 1), false), Kind.CORRUPT,
                    "bad deletion-vector magic: 1876053894");
            failsWith(load(LOCAL, root(), new Vector("i", "00000", null, 4, 1), false), Kind.CORRUPT,
                    "bad deletion-vector magic: 0");
            failsWith(load(LOCAL, root(), new Vector("i", "", null, 0, 0), false), Kind.CORRUPT,
                    "Deletion vector payload truncated");
        }

        @Test
        void testAnAbsolutePath() throws IOException {
            final var written = write(1, 5, 9);
            final var absolute = new Vector("p", written.location().path(), 1, 38, 3);
            assertArrayEquals(new long[]{1, 5, 9}, ok(load(LOCAL, root(), absolute, false)).values().toArray());
            final var other = Files.createDirectory(dir.resolve("other"));
            final var outside = Location.file(other.toString());
            failsWith(load(LOCAL, outside, absolute, false), Kind.DENIED, "pass allowExternalPaths");
            assertArrayEquals(new long[]{1, 5, 9}, ok(load(LOCAL, outside, absolute, true)).values().toArray());
        }

        @Test
        void testAnotherStorageType() {
            failsWith(load(LOCAL, root(), new Vector("x", "a", null, 1, 1), false), Kind.UNSUPPORTED,
                    "DV storageType \"x\"");
        }

        @Test
        void testTheDescriptorLength() {
            final var written = write(1, 5, 9);
            final var vector = written.vector();
            failsWith(load(LOCAL, root(), new Vector("u", vector.path(), 1, 37, 3), false), Kind.CORRUPT,
                    "Deletion vector length 38 disagrees with descriptor sizeInBytes 37");
            failsWith(load(LOCAL, root(), new Vector("u", vector.path(), 44, 38, 3), false), Kind.CORRUPT,
                    "Deletion vector truncated: offset 44 beyond 47 bytes");
            failsWith(load(LOCAL, root(), new Vector("u", vector.path(), 1, 38, 2), false), Kind.CORRUPT,
                    "cardinality bomb");
            failsWith(load(LOCAL, root(), new Vector("u", vector.path(), 1, 38, 4), false), Kind.CORRUPT,
                    "Roaring decoded 3 values but the descriptor declared 4");
            failsWith(load(LOCAL, root(), new Vector("u", "0".repeat(20), 1, 38, 3), false), Kind.MISSING);
        }

        @Test
        void testAPayloadOverTheCap() throws IOException {
            final var bin = dir.resolve("over.bin");
            final var over = (int) Limits.VECTOR + 1;
            Files.write(bin, ByteBuffer.allocate(5).put((byte) 1).putInt(over).array());
            failsWith(load(LOCAL, root(), new Vector("p", bin.toString(), 1, over, 0), false), Kind.CORRUPT,
                    "Deletion vector payload declares 268435457 bytes, over the 268435456-byte cap");
            final var cap = (int) Limits.VECTOR;
            Files.write(bin, ByteBuffer.allocate(5).put((byte) 1).putInt(cap).array());
            failsWith(load(LOCAL, root(), new Vector("p", bin.toString(), 1, cap, 0), false), Kind.CORRUPT,
                    "Deletion vector truncated: declared length 268435456 exceeds the 5-byte file");
        }

        @Test
        void testTheInputIsClosedOnFailure() {
            final var memory = new MemoryStorage();
            final var watched = new Watched(memory);
            final var root = Location.parse("mem://test/table").value();
            final var written = ok(Malformed.capture(() -> Vectors.write(memory, root, rows(3, 7))));
            final var bytes = ok(ok(memory.open(written.location())).read(0, 100));
            bytes[bytes.length - 6] ^= (byte) 0xFF;
            ok(memory.delete(written.location()));
            ok(memory.publish(written.location(), bytes));
            failsWith(load(watched, root, written.vector(), false), Kind.CORRUPT, "CRC-32 mismatch");
            failsWith(load(watched, root, new Vector("u", written.vector().path(), 1, 31, 2), false), Kind.CORRUPT,
                    "disagrees with descriptor");
            assertEquals(2, watched.opened.get());
            assertEquals(2, watched.closed.get());
        }
    }

    @Nested
    class Fixtures {

        @Test
        void testEveryFixtureVectorLoads() throws IOException, URISyntaxException {
            final var expected = Map.of(
                    "libbigdata_written", List.of(0L, 2L, 4L, 6L, 8L),
                    "spark_written", List.of(5L, 6L, 7L, 8L, 9L),
                    "spark4_written", List.of(5L, 6L, 7L, 8L, 9L),
                    "spark4_row_groups", List.of(5L, 6L, 7L, 8L, 9L));
            final var base = Path.of(Objects.requireNonNull(VectorTests.class.getResource("README.md")).toURI())
                    .getParent();
            for (final var entry : expected.entrySet()) {
                final var table = base.resolve(entry.getKey());
                final var found = new ArrayList<List<Long>>();
                try (var logs = Files.list(table.resolve("_delta_log"))) {
                    for (final var log : logs.filter(path -> path.toString().endsWith(".json")).sorted().toList()) {
                        for (final var line : Files.readAllLines(log)) {
                            if (ok(Malformed.capture(() -> Actions.parse(line))).orElse(null) instanceof Add add
                                    && add.vector() != null) {
                                final var loaded = ok(load(LOCAL, Location.file(table.toString()), add.vector(),
                                        false));
                                found.add(loaded.values().boxed().toList());
                            }
                        }
                    }
                }
                assertEquals(List.of(entry.getValue()), found, entry.getKey());
            }
        }
    }
}
