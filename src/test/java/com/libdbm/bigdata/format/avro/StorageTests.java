package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.avro.internal.Header;
import com.libdbm.bigdata.format.avro.internal.Sink;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.Stores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * OCF files through storage, over every store {@link Stores} gives (memory, local, any S3), and the input closed on
 * every path, the compressed-input cap, the growing header window and the streaming read's own messages.
 */
class StorageTests {

    private static final String SCHEMA = "{\"type\":\"record\",\"name\":\"r\",\"fields\":["
            + "{\"name\":\"id\",\"type\":\"long\"},{\"name\":\"path\",\"type\":\"string\"}]}";

    private static final String LONGS = "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"a\",\"type\":\"long\"}]}";

    private static final List<Map<String, Object>> RECORDS = records(20_000);

    private static final AvroReader READER = new AvroReader(AvroOptions.defaults());

    @RegisterExtension
    final Stores stores = new Stores();

    private static List<Map<String, Object>> records(final int count) {
        final var records = new ArrayList<Map<String, Object>>();
        for (var index = 0; index < count; index++) {
            records.add(Map.of("id", (long) index, "path", "data/part-" + index + ".parquet"));
        }
        return records;
    }

    private static Stream<Arguments> storagesAndCodecs() {
        return Stores.names().flatMap(name -> Arrays.stream(AvroCodec.values())
                .map(codec -> Arguments.of(name, codec)));
    }

    private static AvroWriter writer(final AvroCodec codec) {
        return new AvroWriter(AvroOptions.builder().codec(codec).build());
    }

    private static AvroReader reader(final AvroOptions.Builder builder) {
        return new AvroReader(builder.build());
    }

    private static Location stage(final Storage storage, final Location location, final byte[] bytes) {
        ok(storage.publish(location, bytes));
        return location;
    }

    // Every element of the stream, which is closed.
    private static List<Result<Map<String, Object>, ErrorDetails>> drain(
            final Stream<Result<Map<String, Object>, ErrorDetails>> stream) {
        try (stream) {
            return stream.toList();
        }
    }

    private Storage storage(final String name) {
        return stores.storage(name);
    }

    private Location at(final String name, final String file) {
        return ok(stores.root(name).child(file));
    }

    // Every codec is written and read.
    @ParameterizedTest
    @MethodSource("storagesAndCodecs")
    void testRecordsRoundTrip(final String name, final AvroCodec codec) {
        final var storage = storage(name);
        final var location = at(name, "m/manifest.avro");
        ok(writer(codec).write(storage, location, SCHEMA, RECORDS));
        final var back = ok(READER.read(storage, location));
        assertEquals(RECORDS.size(), back.size());
        assertEquals(RECORDS.getLast(), back.getLast());
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testRecordsStreamOneAtATime(final String name) {
        final var storage = storage(name);
        final var location = at(name, "m.avro");
        ok(new AvroWriter(AvroOptions.defaults()).write(storage, location, SCHEMA, RECORDS));
        final var ids = drain(READER.records(storage, location)).stream().map(record -> ok(record).get("id"))
                .toList();
        assertEquals(RECORDS.stream().map(record -> record.get("id")).toList(), ids);
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testATruncatedFileIsAFormatError(final String name) {
        final var storage = storage(name);
        final var bytes = ok(writer(AvroCodec.NULL).bytes(SCHEMA, RECORDS));
        final var location = stage(storage, at(name, "t.avro"), Arrays.copyOf(bytes, bytes.length - 100));
        failsWith(READER.read(storage, location), Kind.CORRUPT);
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAMissingFileIsMissing(final String name) {
        final var storage = storage(name);
        failsWith(READER.read(storage, at(name, "none.avro")), Kind.MISSING);
        failsWith(drain(READER.records(storage, at(name, "none.avro"))).getFirst(), Kind.MISSING);
    }

    @Test
    void testTheInputIsClosedOnEveryPath() {
        final var storage = new Watched(new MemoryStorage());
        final var good = stage(storage, at("memory", "good.avro"),
                ok(writer(AvroCodec.DEFLATE).bytes(SCHEMA, records(100))));
        final var bytes = ok(writer(AvroCodec.NULL).bytes(SCHEMA, records(100)));
        final var bad = stage(storage, at("memory", "bad.avro"), Arrays.copyOf(bytes, bytes.length - 1));
        final var header = stage(storage, at("memory", "header.avro"), Arrays.copyOf(bytes, 10));
        assertEquals(100, ok(READER.read(storage, good)).size());
        failsWith(READER.read(storage, bad), Kind.CORRUPT);
        failsWith(READER.read(storage, header), Kind.CORRUPT);
        failsWith(reader(AvroOptions.builder().records(5L)).read(storage, good), Kind.LIMIT);
        failsWith(reader(AvroOptions.builder().compressed(1L)).read(storage, good), Kind.LIMIT);
        assertEquals(100, drain(READER.records(storage, good)).size());
        failsWith(drain(READER.records(storage, bad)).getLast(), Kind.CORRUPT);
        failsWith(drain(READER.records(storage, header)).getFirst(), Kind.CORRUPT);
        // A stream closed before its end closes the file.
        try (var stream = READER.records(storage, good)) {
            ok(stream.iterator().next());
        }
        // A stream ended by its failure closes the file before it is closed.
        final var failing = READER.records(storage, bad);
        failsWith(failing.toList().getLast(), Kind.CORRUPT);
        assertEquals(storage.opened.get(), storage.closed.get());
        assertEquals(10, storage.opened.get());
    }

    @Test
    void testTheCompressedCapAppliesOnlyToStorage() {
        final var storage = new MemoryStorage();
        final var bytes = ok(writer(AvroCodec.NULL).bytes(LONGS, List.of(Map.of("a", 1L))));
        final var location = stage(storage, at("memory", "one.avro"), bytes);
        // The one block holds one byte.
        failsWith(reader(AvroOptions.builder().compressed(0L)).read(storage, location), Kind.LIMIT,
                "Avro OCF exceeds compressed=0 (compressed input); pass AvroOptions.builder().compressed(null) "
                        + "to allow it");
        failsWith(drain(reader(AvroOptions.builder().compressed(0L)).records(storage, location)).getFirst(),
                Kind.LIMIT, "compressed=0");
        assertEquals(1, ok(reader(AvroOptions.builder().compressed(1L)).read(storage, location)).size());
        assertEquals(1, ok(reader(AvroOptions.builder().compressed(null)).read(storage, location)).size());
        // A read of bytes already in memory does not apply it.
        assertEquals(1, ok(reader(AvroOptions.builder().compressed(0L)).read(bytes)).size());
    }

    @Test
    void testTheCompressedCapSpansTheBlocks() {
        final var sink = new Sink();
        final var sync = new byte[16];
        Header.write(sink, LONGS, "null", sync);
        for (var block = 0; block < 3; block++) {
            sink.writeLong(1);
            sink.writeLong(1);
            sink.writeFixed(new byte[]{2});
            sink.writeFixed(sync);
        }
        final var storage = new MemoryStorage();
        final var location = stage(storage, at("memory", "three.avro"), sink.bytes());
        assertEquals(3, ok(reader(AvroOptions.builder().compressed(3L)).read(storage, location)).size());
        failsWith(reader(AvroOptions.builder().compressed(2L)).read(storage, location), Kind.LIMIT,
                "compressed=2");
    }

    @Test
    void testAHeaderLargerThanTheFirstWindowReads() {
        final var storage = new MemoryStorage();
        // A 200 KB doc: the 64 KiB window grows to 256 KiB before the header parses.
        final var schema = "{\"type\":\"record\",\"name\":\"r\",\"doc\":\"" + "d".repeat(200_000)
                + "\",\"fields\":[{\"name\":\"a\",\"type\":\"long\"}]}";
        final var location = stage(storage, at("memory", "wide.avro"),
                ok(writer(AvroCodec.NULL).bytes(schema, List.of(Map.of("a", 7L)))));
        assertEquals(List.of(Map.of("a", 7L)), ok(READER.read(storage, location)));
        assertEquals(List.of(Map.of("a", 7L)), drain(READER.records(storage, location)).stream()
                .map(record -> ok(record)).toList());
    }

    @Test
    void testAHeaderPastFourMiBIsCorrupt() {
        final var storage = new MemoryStorage();
        final var schema = "{\"type\":\"record\",\"name\":\"r\",\"doc\":\"" + "d".repeat(5 << 20)
                + "\",\"fields\":[{\"name\":\"a\",\"type\":\"long\"}]}";
        final var bytes = ok(writer(AvroCodec.NULL).bytes(schema, List.of(Map.of("a", 7L))));
        final var location = stage(storage, at("memory", "huge.avro"), bytes);
        failsWith(READER.read(storage, location), Kind.CORRUPT, "Truncated Avro data");
        // The same file in memory has no header cap.
        assertEquals(1, ok(READER.read(bytes)).size());
    }

    @Test
    void testTheStreamingReadKeepsTheMessages() {
        final var storage = new MemoryStorage();
        final var sync = new byte[16];
        final var under = new Sink();
        Header.write(under, LONGS, "null", sync);
        under.writeLong(1);
        under.writeLong(2);
        under.writeFixed(new byte[]{2, 4});
        under.writeFixed(sync);
        failsWith(READER.read(storage, stage(storage, at("memory", "under.avro"), under.bytes())), Kind.CORRUPT,
                "Avro OCF block not fully consumed: declared record count too small");
        final var varint = new Sink();
        Header.write(varint, LONGS, "null", sync);
        varint.writeFixed(new byte[]{(byte) 0x80});
        failsWith(READER.read(storage, stage(storage, at("memory", "varint.avro"), varint.bytes())), Kind.CORRUPT,
                "Truncated Avro varint");
        final var wide = new Sink();
        Header.write(wide, LONGS, "null", sync);
        final var high = new byte[10];
        Arrays.fill(high, (byte) 0x80);
        wide.writeFixed(high);
        failsWith(READER.read(storage, stage(storage, at("memory", "wide.avro"), wide.bytes())), Kind.CORRUPT,
                "Avro varint exceeds 64 bits");
        final var size = new Sink();
        Header.write(size, LONGS, "null", sync);
        size.writeLong(1);
        size.writeLong(1000);
        failsWith(READER.read(storage, stage(storage, at("memory", "size.avro"), size.bytes())), Kind.CORRUPT,
                "Invalid Avro block size");
        final var block = new Sink();
        Header.write(block, LONGS, "null", sync);
        block.writeLong(1);
        block.writeLong(30);
        block.writeFixed(new byte[]{2});
        failsWith(READER.read(storage, stage(storage, at("memory", "block.avro"), block.bytes())), Kind.CORRUPT,
                "Truncated Avro block");
    }

    @Test
    void testTheRecordCapAppliesToReadAndNotToTheStream() {
        final var storage = new MemoryStorage();
        final var location = stage(storage, at("memory", "ten.avro"), ok(writer(AvroCodec.NULL).bytes(SCHEMA,
                records(10))));
        final var capped = reader(AvroOptions.builder().records(5L));
        failsWith(capped.read(storage, location), Kind.LIMIT,
                "Avro OCF exceeds records=5; pass AvroOptions.builder().records(null) to allow it");
        assertEquals(10, drain(capped.records(storage, location)).stream().map(record -> ok(record)).count());
    }

    @Test
    void testRecordsAreUnmodifiable() {
        final var storage = new MemoryStorage();
        final var location = stage(storage, at("memory", "one.avro"), ok(writer(AvroCodec.NULL).bytes(SCHEMA,
                records(1))));
        final var rows = ok(READER.read(storage, location));
        assertThrows(UnsupportedOperationException.class, () -> rows.add(Map.of()));
        assertThrows(UnsupportedOperationException.class, () -> rows.getFirst().put("id", 1L));
    }

    @Test
    void testANonRecordRootIsUnsupported() {
        final var storage = new MemoryStorage();
        final var sink = new Sink();
        Header.write(sink, "\"long\"", "null", new byte[16]);
        final var location = stage(storage, at("memory", "long.avro"), sink.bytes());
        failsWith(READER.read(storage, location), Kind.UNSUPPORTED, "Avro OCF schema root must be a record or a map");
    }

    @Test
    void testOptionsOutOfRangeAreInvalidBeforeTheFileIsOpened() {
        final var storage = new Watched(new MemoryStorage());
        final var reader = reader(AvroOptions.builder().bytes(-1L));
        failsWith(reader.read(storage, at("memory", "none.avro")), Kind.INVALID, "AvroOptions.bytes");
        failsWith(drain(reader.records(storage, at("memory", "none.avro"))).getFirst(), Kind.INVALID,
                "AvroOptions.bytes");
        assertEquals(0, storage.opened.get());
    }

    @Test
    void testANullArgumentThrows() {
        final var storage = new MemoryStorage();
        final var location = at("memory", "x.avro");
        assertThrows(NullPointerException.class, () -> READER.read(null, location));
        assertThrows(NullPointerException.class, () -> READER.read(storage, null));
        assertThrows(NullPointerException.class, () -> READER.records(null, location));
        assertThrows(NullPointerException.class, () -> READER.records(storage, null));
    }

    @Test
    void testAFailedWriteIsAbortedAndLeavesNoFile() {
        final var storage = new Watched(new MemoryStorage((operation, location) -> operation == Fault.Operation.COMMIT
                ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "disk gone"), false))
                : Optional.empty()));
        final var location = at("memory", "out.avro");
        failsWith(writer(AvroCodec.DEFLATE).write(storage, location, SCHEMA, records(10)), Kind.IO, "disk gone");
        assertEquals(1, storage.aborted.get());
        assertTrue(ok(storage.stat(location)).isEmpty());
    }

    /**
     * A storage that counts the inputs it opens and closes, and the outputs it aborts.
     */
    private static final class Watched implements Storage {

        private final Storage inner;
        private final AtomicInteger opened = new AtomicInteger();
        private final AtomicInteger closed = new AtomicInteger();
        private final AtomicInteger aborted = new AtomicInteger();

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
            return inner.create(location).map(output -> new Output() {
                @Override
                public Result<Void, ErrorDetails> write(final byte[] bytes) {
                    return output.write(bytes);
                }

                @Override
                public long position() {
                    return output.position();
                }

                @Override
                public Result<Void, ErrorDetails> commit() {
                    return output.commit();
                }

                @Override
                public void abort() {
                    aborted.incrementAndGet();
                    output.abort();
                }

                @Override
                public void close() {
                    output.close();
                }
            });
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
}
