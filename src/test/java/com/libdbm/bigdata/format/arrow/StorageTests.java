package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.Stores;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Arrow reads and writes through storage, over every store {@link Stores} gives (memory, local and any configured S3
 * store): the input closed on every failing path of {@code schema}, {@code read} and {@code batches} in both formats,
 * and a failed write aborted. Every test has a timeout, since a read loops over a file's blocks or a stream's
 * messages.
 */
@Timeout(60)
class StorageTests {

    private static final ArrowReader READER = new ArrowReader(ArrowOptions.defaults());

    private static final List<Integer> IDS = IntStream.range(0, 1000).boxed().toList();

    @RegisterExtension
    final Stores stores = new Stores();

    // The table of int64 ids.
    private static Table ids(final List<Integer> ids) {
        return ok(Table.of("t", List.of(ok(ListColumn.of("id", DataType.INT64,
                ids.stream().map(Integer::longValue).map(Object.class::cast).toList(), true))),
                new Schema(List.of(Field.of("id", DataType.INT64)))));
    }

    private static List<Long> longs(final List<Integer> ids) {
        return ids.stream().map(Integer::longValue).toList();
    }

    private static List<Result<Table, ErrorDetails>> drain(final Stream<Result<Table, ErrorDetails>> stream) {
        try (stream) {
            return stream.toList();
        }
    }

    private Storage storage(final String name) {
        return stores.storage(name);
    }

    private Location root(final String name) {
        return stores.root(name);
    }

    private Location at(final String name, final String file) {
        return ok(root(name).child(file));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAFileRoundTripsInSeveralBatches(final String name) {
        final var storage = storage(name);
        final var location = at(name, "a/t.arrow");
        ok(new ArrowWriter(ArrowOptions.builder().rows(300).build()).write(storage, location, ids(IDS)));
        assertEquals(longs(IDS), ok(READER.read(storage, location, ScanOptions.defaults())).column("id")
                .value().orElseThrow().values());
        assertEquals(1000, ok(READER.read(storage, location, ScanOptions.builder().maxRows(null).maxBytes(null)
                .build())).size());
        assertEquals(4, drain(READER.batches(storage, location, Integer.MAX_VALUE, ScanOptions.defaults())).size());
        assertEquals("id", ok(READER.schema(storage, location, ScanOptions.defaults())).fields().getFirst().name());
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAnIPCStreamRoundTrips(final String name) {
        final var storage = storage(name);
        final var location = at(name, "t.arrows");
        ok(new ArrowWriter(ArrowOptions.builder().stream(true).build()).write(storage, location, ids(IDS)));
        assertEquals(longs(IDS), ok(READER.read(storage, location, ScanOptions.defaults())).column("id")
                .value().orElseThrow().values());
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testASchemaOnlyFileRoundTrips(final String name) {
        final var storage = storage(name);
        final var location = at(name, "e.arrow");
        ok(new ArrowWriter(ArrowOptions.defaults()).write(storage, location, ids(List.of())));
        final var table = ok(READER.read(storage, location, ScanOptions.defaults()));
        assertEquals(0, table.size());
        assertEquals(List.of("id"), table.schema().names());
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAFailedWriteLeavesThePreviousFileIntact(final String name) throws IOException {
        final var storage = storage(name);
        final var location = at(name, "t.arrow");
        final var writer = new ArrowWriter(ArrowOptions.defaults());
        ok(writer.write(storage, location, ids(List.of(1, 2))));
        // The source throws after its first table; the thrown exception aborts and propagates.
        final var broken = Stream.of(0, 1).map(index -> {
            if (index == 1) {
                throw new IllegalStateException("source failed");
            }
            return Result.<Table, ErrorDetails>ok(ids(List.of(3, 4)));
        });
        assertThrows(IllegalStateException.class, () -> writer.write(storage, location, null, broken));
        assertEquals(List.of(1L, 2L), ok(READER.read(storage, location, ScanOptions.defaults())).column("id")
                .value().orElseThrow().values());
        try (var listed = storage.list(root(name), false)) {
            assertEquals(List.of("t.arrow"), listed.map(entry -> ok(entry)).map(Entry::location)
                    .map(Location::name).toList());
        }
        if (name.equals("local")) {
            try (var files = Files.list(Path.of(root(name).path()))) {
                assertEquals(1, files.count());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testTheInputIsClosedOnEveryFailingPath(final boolean stream) {
        final var storage = new Watched(new MemoryStorage());
        final var good = at("memory", "good");
        ok(new ArrowWriter(ArrowOptions.builder().stream(stream).rows(100).build()).write(storage, good,
                ids(IDS.subList(0, 300))));
        final var bytes = ok(storage.inner.open(good).map(input -> {
            try (input) {
                return ok(input.read(0, (int) input.length()));
            }
        }));
        // Cut inside the last batch of a stream, inside the footer of a file.
        final var bad = at("memory", "bad");
        ok(storage.publish(bad, Arrays.copyOf(bytes, bytes.length - 20)));
        // Only the start of the first message: the Schema of a stream, past the magic of a file.
        final var head = at("memory", "head");
        ok(storage.publish(head, Arrays.copyOf(bytes, 12)));
        final var unknown = ScanOptions.builder().projection(List.of("nope")).build();
        final var ghost = ScanOptions.builder().filter(RowFilter.compare("ghost", FilterOp.EQ, 1L)).build();
        failsWith(READER.read(storage, bad, ScanOptions.defaults()), Kind.CORRUPT);
        failsWith(READER.read(storage, head, ScanOptions.defaults()), Kind.CORRUPT);
        failsWith(READER.schema(storage, head, ScanOptions.defaults()), Kind.CORRUPT);
        failsWith(drain(READER.batches(storage, bad, 10, ScanOptions.defaults())).getLast(), Kind.CORRUPT);
        failsWith(drain(READER.batches(storage, head, 10, ScanOptions.defaults())).getFirst(), Kind.CORRUPT);
        failsWith(READER.read(storage, good, ScanOptions.builder().maxRows(150L).build()), Kind.LIMIT);
        failsWith(READER.read(storage, good, ScanOptions.builder().maxBytes(100L).build()), Kind.LIMIT);
        failsWith(drain(READER.batches(storage, good, 10, ScanOptions.builder().maxBytes(100L).build()))
                .getFirst(), Kind.LIMIT);
        failsWith(READER.read(storage, good, unknown), Kind.INVALID);
        failsWith(READER.schema(storage, good, unknown), Kind.INVALID);
        failsWith(drain(READER.batches(storage, good, 10, unknown)).getFirst(), Kind.INVALID);
        failsWith(READER.read(storage, good, ghost), Kind.INVALID);
        failsWith(drain(READER.batches(storage, good, 10, ghost)).getFirst(), Kind.INVALID);
        // A stream closed before its end, and a stream ended by its failure and never closed.
        try (var batches = READER.batches(storage, good, 10, ScanOptions.defaults())) {
            ok(batches.iterator().next());
        }
        final var failing = READER.batches(storage, bad, 100, ScanOptions.defaults()).toList();
        failsWith(failing.getLast(), Kind.CORRUPT);
        assertEquals(15, storage.opened.get());
        assertEquals(storage.opened.get(), storage.closed.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAReadFailureClosesTheInput(final boolean stream) {
        final var reads = new AtomicInteger();
        final var storage = new Watched(new MemoryStorage(
                (operation, location) -> operation == Fault.Operation.READ && reads.incrementAndGet() > 4
                        ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "disk gone"), false))
                        : Optional.empty()));
        final var location = at("memory", "t");
        ok(new ArrowWriter(ArrowOptions.builder().stream(stream).rows(100).build()).write(storage, location,
                ids(IDS.subList(0, 300))));
        failsWith(drain(READER.batches(storage, location, 100, ScanOptions.defaults())).getLast(), Kind.IO,
                "disk gone");
        failsWith(READER.read(storage, location, ScanOptions.defaults()), Kind.IO, "disk gone");
        failsWith(READER.schema(storage, location, ScanOptions.defaults()), Kind.IO, "disk gone");
        assertEquals(3, storage.opened.get());
        assertEquals(3, storage.closed.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAFailedWriteIsAbortedAndLeavesNoFile(final boolean stream) {
        final var storage = new Watched(new MemoryStorage((operation, location) -> operation == Fault.Operation.COMMIT
                ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "disk gone"), false))
                : Optional.empty()));
        final var location = at("memory", "out");
        failsWith(new ArrowWriter(ArrowOptions.builder().stream(stream).build()).write(storage, location, ids(IDS)),
                Kind.IO, "disk gone");
        assertEquals(1, storage.aborted.get());
        assertEquals(Optional.empty(), ok(storage.stat(location)));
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
