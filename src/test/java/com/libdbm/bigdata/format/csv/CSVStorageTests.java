package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the storage read paths' decoding, caps and resource handling.
 */
class CSVStorageTests {

    private static final byte[] BOM = {(byte) 0xEF, (byte) 0xBB, (byte) 0xBF};
    private final MemoryStorage storage = new MemoryStorage();
    private final Location file = Location.parse("mem://n/t.csv").value();

    private static List<Object> column(final Table table, final String name) {
        final var values = new ArrayList<Object>();
        for (var i = 0; i < table.size(); i++) {
            values.add(table.row(i).get(name));
        }
        return values;
    }

    private void put(final byte[] bytes) {
        assertTrue(storage.publish(file, bytes).ok());
    }

    private void put(final String text) {
        put(text.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void testAMultiByteCharacterSplitAcrossAChunkIsDecodedWhole() {
        // Storage streams 64 KB chunks; put a three-byte character across the first boundary.
        final var prefix = "a\n" + "x".repeat(65536 - 2 - 1);
        put(prefix + "€\nb\n");
        final var table = new CSVReader(CSVOptions.builder().infer(false).maxRecordBytes(1 << 20).build())
                .read(storage, file, ScanOptions.defaults()).value();
        assertEquals("x".repeat(65536 - 3) + "€", column(table, "a").getFirst());
        assertEquals("b", column(table, "a").get(1));
    }

    @Test
    void testAnotherEncodingIsDecoded() {
        put("name\ncafé\n".getBytes(StandardCharsets.ISO_8859_1));
        final var table = new CSVReader(CSVOptions.builder().encoding("latin1").build())
                .read(storage, file, ScanOptions.defaults()).value();
        assertEquals(List.of("café"), column(table, "name"));
    }

    // A leading UTF-8 byte-order mark is an encoding signature, not text, as DuckDB reads it.

    @Test
    void testBytesTheEncodingDoesNotDecodeAreCorrupt() {
        put(new byte[]{'a', '\n', (byte) 0xff, '\n'});
        assertEquals(Kind.CORRUPT, new CSVReader(CSVOptions.defaults()).read(storage, file, ScanOptions.defaults())
                .error().kind());
        try (var batches = new CSVReader(CSVOptions.defaults()).batches(storage, file, 10, ScanOptions.defaults())) {
            assertEquals(Kind.CORRUPT, batches.toList().getLast().error().kind());
        }
    }

    // text after a byte-order mark, at a file of its own.
    private Location bom(final String name, final String text) {
        final var body = text.getBytes(StandardCharsets.UTF_8);
        final var bytes = new byte[BOM.length + body.length];
        System.arraycopy(BOM, 0, bytes, 0, BOM.length);
        System.arraycopy(body, 0, bytes, BOM.length, body.length);
        final var at = Location.parse("mem://n/" + name).value();
        assertTrue(storage.publish(at, bytes).ok());
        return at;
    }

    @Test
    void testALeadingByteOrderMarkIsStrippedOnEveryReadPath() {
        final var file = bom("bom.csv", "a\n1\n");
        final var eager = new CSVReader(CSVOptions.defaults()).read(storage, file, ScanOptions.defaults()).value();
        assertEquals(List.of("a"), eager.schema().names());
        assertEquals(List.of(1L), column(eager, "a"));
        final var filtered = new CSVReader(CSVOptions.defaults()).read(storage, file,
                ScanOptions.builder().limit(1).build()).value();
        assertEquals(List.of("a"), filtered.schema().names());
        try (var batches = new CSVReader(CSVOptions.defaults()).batches(storage, file, 10, ScanOptions.defaults())) {
            final var table = batches.toList().getFirst().value();
            assertEquals(List.of("a"), table.schema().names());
            assertEquals(List.of(1L), column(table, "a"));
        }
        final var custom = new CSVReader(CSVOptions.builder().terminator("|").build())
                .read(storage, bom("term.csv", "a|1|"), ScanOptions.defaults()).value();
        assertEquals(List.of("a"), custom.schema().names());
        assertEquals(List.of(1L), column(custom, "a"));
    }

    @Test
    void testOnlyOneLeadingByteOrderMarkIsStrippedAndOneInsideACellIsKept() {
        final var table = new CSVReader(CSVOptions.defaults()).read(storage, bom("two.csv", "\uFEFFa,b\nx\uFEFFy,2\n"),
                ScanOptions.defaults()).value();
        assertEquals(List.of("\uFEFFa", "b"), table.schema().names());
        assertEquals(List.of("x\uFEFFy"), column(table, "\uFEFFa"));
        assertEquals(0, new CSVReader(CSVOptions.defaults()).read(storage, bom("only.csv", ""), ScanOptions.defaults())
                .value().size());
        // A mark that begins the second 64 KB chunk is inside a cell, and kept.
        final var at = bom("chunks.csv", "a\n" + "x".repeat(65536 - 3 - 2) + "\uFEFFy\n");
        assertEquals(List.of("x".repeat(65536 - 5) + "\uFEFFy"), column(new CSVReader(CSVOptions.builder().infer(false)
                .maxRecordBytes(1 << 20).build()).read(storage, at, ScanOptions.defaults()).value(), "a"));
        // The string read keeps it: no bytes are decoded.
        assertEquals(List.of("\uFEFFa"), new CSVReader(CSVOptions.defaults()).read("\uFEFFa\n1\n",
                ScanOptions.defaults()).value().schema().names());
    }

    @Test
    void testAFailedReadMidStreamEndsTheReadWithItsError() {
        final var lost = new ErrorDetails(Kind.IO, "connection reset");
        final var faulty = new MemoryStorage((operation, location) -> operation == Fault.Operation.READ
                ? Optional.of(new Fault.Injection(lost, false)) : Optional.empty());
        assertTrue(faulty.publish(file, "a\n1\n".getBytes(StandardCharsets.UTF_8)).ok());
        final var reader = new CSVReader(CSVOptions.defaults());
        assertEquals(lost, reader.read(faulty, file, ScanOptions.defaults()).error());
        try (var batches = reader.batches(faulty, file, 10, ScanOptions.defaults())) {
            assertEquals(lost, batches.toList().getLast().error());
        }
    }

    @Test
    void testAnUnknownEncodingIsInvalid() {
        put("a\n1\n");
        final var reader = new CSVReader(CSVOptions.builder().encoding("no-such-encoding").build());
        assertEquals(Kind.INVALID, reader.read(storage, file, ScanOptions.defaults()).error().kind());
        try (var batches = reader.batches(storage, file, 10, ScanOptions.defaults())) {
            assertEquals(Kind.INVALID, batches.toList().getFirst().error().kind());
        }
    }

    /**
     * UTF-16, though the JDK knows it, is an unknown encoding: INVALID.
     */
    @Test
    void testUTF16IsAnUnknownEncoding() {
        put("a\n1\n");
        final var reader = new CSVReader(CSVOptions.builder().encoding("utf-16").build());
        assertEquals(Kind.INVALID, reader.read(storage, file, ScanOptions.defaults()).error().kind());
        final var table = ok(new CSVReader(CSVOptions.defaults()).read(storage, file, ScanOptions.defaults()));
        assertEquals(Kind.INVALID, new CSVWriter(CSVOptions.builder().encoding("utf-16").build()).write(storage,
                Location.parse("mem://n/u.csv").value(), table).error().kind());
    }

    @Test
    void testAFilePastMaxFileBytesIsLimit() {
        put("a\n1\n2\n");
        final var error = new CSVReader(CSVOptions.builder().maxFileBytes(4L).build())
                .read(storage, file, ScanOptions.defaults()).error();
        assertEquals(Kind.LIMIT, error.kind());
        assertEquals("CSV file is 6 bytes, exceeding maxFileBytes (4); use batches for streaming", error.message());
    }

    @Test
    void testAMissingFileIsMissing() {
        assertEquals(Kind.MISSING, new CSVReader(CSVOptions.defaults()).read(storage, file, ScanOptions.defaults())
                .error().kind());
        try (var batches = new CSVReader(CSVOptions.defaults()).batches(storage, file, 10, ScanOptions.defaults())) {
            assertEquals(Kind.MISSING, batches.toList().getFirst().error().kind());
        }
    }

    // A custom terminator streams as the default does: read and batches split on it, a quoted field holding it is
    // one field, and the caps stop a read.
    @Test
    void testACustomTerminatorStreams() {
        for (final var end : List.of(";", "||")) {
            final var at = Location.parse("mem://n/" + end.length() + ".csv").value();
            assertTrue(storage.publish(at, String.join(end, "a,b", "1,\"x" + end + "y\"", "3,z", "")
                    .getBytes(StandardCharsets.UTF_8)).ok());
            final var reader = new CSVReader(CSVOptions.builder().terminator(end).build());
            final var table = reader.read(storage, at, ScanOptions.defaults()).value();
            assertEquals(List.of(1L, 3L), column(table, "a"), end);
            assertEquals(List.of("x" + end + "y", "z"), column(table, "b"), end);
            try (var batches = reader.batches(storage, at, 1, ScanOptions.defaults())) {
                final var sizes = batches.map(batch -> batch.value().size()).toList();
                assertEquals(List.of(1, 1), sizes, end);
            }
            final var filtered = ScanOptions.builder().filter(RowFilter.compare("a", FilterOp.GE, 2L))
                    .projection(List.of("b")).build();
            try (var batches = reader.batches(storage, at, 1, filtered)) {
                assertEquals(List.of(List.of("z")), batches.map(batch -> column(batch.value(), "b")).toList(), end);
            }
            assertEquals(Kind.LIMIT, reader.read(storage, at, ScanOptions.builder().maxRows(1L).build()).error()
                    .kind(), end);
        }
    }

    @Test
    void testABatchSizeBelowOneIsAnErr() {
        // Bad caller input is an Err, never thrown.
        try (var batches = new CSVReader(CSVOptions.defaults()).batches(storage, file, 0, ScanOptions.defaults())) {
            final var results = batches.toList();
            assertEquals(1, results.size());
            assertEquals(Kind.INVALID, results.getFirst().error().kind());
            assertEquals("The batch size must be at least 1: 0", results.getFirst().error().message());
        }
    }

    @Test
    void testBatchesHaveTheRequestedSizeAndOneSchema() {
        final var text = new StringBuilder("a,b\n");
        for (var i = 0; i < 25; i++) {
            text.append(i).append(',').append(i * 2).append('\n');
        }
        put(text.toString());
        try (var batches = new CSVReader(CSVOptions.defaults()).batches(storage, file, 10, ScanOptions.defaults())) {
            final var tables = batches.map(Result::value).toList();
            assertEquals(List.of(10, 10, 5), tables.stream().map(Table::size).toList());
            assertTrue(tables.stream().allMatch(table -> table.schema().equals(tables.getFirst().schema())));
        }
    }

    @Test
    void testEveryReadClosesItsInput() {
        put("a\n1\n2\n");
        final var reader = new CSVReader(CSVOptions.defaults());
        final var eager = new Watched(storage);
        assertTrue(reader.read(eager, file, ScanOptions.defaults()).ok());
        assertTrue(eager.closed.get());
        final var streamed = new Watched(storage);
        try (var batches = reader.batches(streamed, file, 1, ScanOptions.defaults())) {
            assertTrue(batches.findFirst().orElseThrow().ok());
        }
        assertTrue(streamed.closed.get());
    }

    @Test
    void testARepeatedHeaderNameIsRenamedOnEveryPath() {
        // Every read path renames it as DuckDB does.
        put("a,a\n1,2\n");
        final var reader = new CSVReader(CSVOptions.defaults());
        assertEquals(List.of("a", "a_1"), ok(reader.read(storage, file, ScanOptions.defaults())).schema().names());
        assertEquals(List.of("a", "a_1"), ok(reader.read("a,a\n1,2\n", ScanOptions.defaults())).schema().names());
        try (var batches = reader.batches(storage, file, 1, ScanOptions.defaults())) {
            assertEquals(List.of("a", "a_1"), ok(batches.findFirst().orElseThrow()).schema().names());
        }
    }

    /**
     * A storage whose inputs record that they were closed.
     */
    private static final class Watched implements Storage {

        private final MemoryStorage inner;
        private final AtomicBoolean closed = new AtomicBoolean();

        Watched(final MemoryStorage inner) {
            this.inner = inner;
        }

        @Override
        public String scheme() {
            return inner.scheme();
        }

        @Override
        public Result<Input, ErrorDetails> open(final Location location) {
            return inner.open(location).map(input -> new Input() {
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
                    closed.set(true);
                    input.close();
                }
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
}
