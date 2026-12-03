package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.avro.internal.Cursor;
import com.libdbm.bigdata.format.avro.internal.Header;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link AvroWriter.Sink} and the stream-of-tables write, as
 * arrow's {@code SinkTests} tests its writer: blocks of at most {@link AvroOptions#rows} records from every entry
 * point, read back by the record, table and batch reads under each codec; the header-only file; schema drift; the
 * life cycle of a sink; and a failure, an Err or a throw mid-stream leaving nothing published. Every test has a
 * timeout, since a write loops over its batches.
 */
@Timeout(60)
class SinkTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final AvroReader READER = new AvroReader(AvroOptions.defaults());

    private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64, false),
            Field.of("name", DataType.STRING)));

    @TempDir
    private Path directory;

    private static boolean exists(final Location location) {
        return Files.exists(Path.of(location.path()));
    }

    private static byte[] bytes(final Location location) {
        try {
            return Files.readAllBytes(Path.of(location.path()));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * The record counts of the blocks of the file {@code bytes}, in order, read from its framing.
     *
     * @param bytes the file
     * @return the count of each block
     */
    static List<Long> blocks(final byte[] bytes) {
        final var cursor = new Cursor(bytes);
        final var sync = Header.read(cursor).sync();
        final var counts = new ArrayList<Long>();
        while (!cursor.atEnd()) {
            counts.add(cursor.readLong());
            cursor.readFixed(cursor.readLong());
            assertArrayEquals(sync, cursor.readFixed(16), "the sync marker after each block");
        }
        return counts;
    }

    /**
     * {@code count} rows of ids from {@code start} and names, every seventh name null.
     */
    static Table rows(final long start, final int count) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var id = start; id < start + count; id++) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("id", id);
            row.put("name", id % 7 == 0 ? null : "n" + id);
            rows.add(row);
        }
        return ok(Table.rows("t", rows, SCHEMA));
    }

    private static AvroWriter writer(final AvroCodec codec, final int rows) {
        return new AvroWriter(AvroOptions.builder().codec(codec).rows(rows).build());
    }

    private static Stream<Result<Table, ErrorDetails>> stream(final Table... tables) {
        return Arrays.stream(tables).map(Result::ok);
    }

    /**
     * Asserts that the file at {@code location} holds the ids 0 to {@code count} - 1, by every read.
     */
    private static void holds(final Storage storage, final Location location, final int count) {
        final var expected = rows(0, count);
        final var records = ok(READER.read(storage, location));
        assertEquals(count, records.size());
        for (var row = 0; row < count; row++) {
            assertEquals(expected.column(0).value(row), records.get(row).get("id"));
            assertEquals(expected.column(1).value(row), records.get(row).get("name"));
        }
        final var table = ok(READER.read(storage, location, ScanOptions.defaults()));
        assertEquals(expected.rows(), table.rows());
        try (var batches = READER.batches(storage, location, 7, ScanOptions.defaults())) {
            final var ids = new ArrayList<Object>();
            batches.forEach(batch -> ids.addAll(ok(batch).column(0).values()));
            assertEquals(expected.column(0).values(), ids);
        }
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    private List<Path> temps() {
        try (var files = Files.list(directory)) {
            return files.filter(path -> path.toString().endsWith(".tmp")).toList();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    @ParameterizedTest
    @EnumSource(AvroCodec.class)
    void testASinkWritesEachBatchAsBlocksOfAtMostRows(final AvroCodec codec) {
        final var location = at("sink.avro");
        final var sink = ok(writer(codec, 10).open(LOCAL, location, SCHEMA));
        ok(sink.write(rows(0, 25)));
        ok(sink.write(rows(25, 0)));
        ok(sink.write(rows(25, 7)));
        ok(sink.close());
        assertEquals(List.of(10L, 10L, 5L, 7L), blocks(bytes(location)));
        assertEquals(codec.label(), Header.read(new Cursor(bytes(location))).codec());
        holds(LOCAL, location, 32);
    }

    @ParameterizedTest
    @EnumSource(AvroCodec.class)
    void testAStreamWriteWritesBlocksOfRowsAndReadsBack(final AvroCodec codec) {
        final var location = at("stream.avro");
        ok(writer(codec, 4).write(LOCAL, location, null, stream(rows(0, 9), rows(9, 0), rows(9, 3))));
        assertEquals(List.of(4L, 4L, 1L, 3L), blocks(bytes(location)));
        holds(LOCAL, location, 12);
    }

    @ParameterizedTest
    @EnumSource(AvroCodec.class)
    void testTheTableWriteAndBytesWriteBlocksOfRows(final AvroCodec codec) {
        final var location = at("table.avro");
        final var table = rows(0, 250);
        ok(writer(codec, 100).write(LOCAL, location, table));
        assertEquals(List.of(100L, 100L, 50L), blocks(bytes(location)));
        holds(LOCAL, location, 250);
        final var bytes = ok(writer(codec, 100).bytes(table));
        assertEquals(List.of(100L, 100L, 50L), blocks(bytes));
        assertEquals(table.rows(), ok(READER.read(bytes)));
    }

    @Test
    void testTheDefaultBlockHoldsUpTo10000Records() {
        assertEquals(10_000, AvroOptions.defaults().rows());
        final var location = at("default.avro");
        ok(new AvroWriter(AvroOptions.defaults()).write(LOCAL, location, rows(0, 10_001)));
        assertEquals(List.of(10_000L, 1L), blocks(bytes(location)));
    }

    @Test
    void testASinkClosedWithNoBatchWritesAHeaderOnlyFile() {
        final var location = at("empty.avro");
        ok(ok(writer(AvroCodec.DEFLATE, 10).open(LOCAL, location, SCHEMA)).close());
        assertEquals(List.of(), blocks(bytes(location)));
        final var back = ok(READER.read(LOCAL, location, ScanOptions.defaults()));
        assertEquals(0, back.size());
        assertEquals(SCHEMA.names(), back.schema().names());
    }

    @Test
    void testAnEmptyStreamWithASchemaWritesAHeaderOnlyFile() {
        final var location = at("none.avro");
        ok(writer(AvroCodec.NULL, 10).write(LOCAL, location, SCHEMA, Stream.empty()));
        assertEquals(List.of(), blocks(bytes(location)));
        assertEquals(SCHEMA.names(), ok(READER.read(LOCAL, location, ScanOptions.defaults())).schema().names());
    }

    @Test
    void testOnlyEmptyTablesWriteAHeaderOnlyFileOfTheFirst() {
        final var location = at("empties.avro");
        ok(writer(AvroCodec.NULL, 10).write(LOCAL, location, null, stream(rows(0, 0), rows(0, 0))));
        assertEquals(List.of(), blocks(bytes(location)));
        assertEquals(SCHEMA.names(), ok(READER.read(LOCAL, location, ScanOptions.defaults())).schema().names());
    }

    @Test
    void testNoBatchesAndNoSchemaIsInvalid() {
        final var location = at("nothing.avro");
        failsWith(writer(AvroCodec.NULL, 10).write(LOCAL, location, null, Stream.empty()), Kind.INVALID,
                "An Avro write needs a schema when no tables are given");
        assertFalse(exists(location));
    }

    @Test
    void testADriftedBatchIsInvalidAndAbortsTheFile() {
        final var location = at("drift.avro");
        ok(writer(AvroCodec.NULL, 10).write(LOCAL, location, rows(0, 3)));
        final var before = bytes(location);
        final var sink = ok(writer(AvroCodec.NULL, 10).open(LOCAL, location, SCHEMA));
        ok(sink.write(rows(0, 20)));
        // The same columns reordered, then a wider type: each is stored under the wrong field or narrowed.
        final var reordered = ok(Table.rows("t", List.of(Map.of("name", "x", "id", 1L)), new Schema(List.of(
                Field.of("name", DataType.STRING), Field.of("id", DataType.INT64, false)))));
        failsWith(sink.write(reordered), Kind.INVALID, "Batch schema does not match the Avro writer schema");
        // The file is abandoned without an abort from the caller.
        assertEquals(List.of(), temps());
        failsWith(sink.close(), Kind.INVALID, "The Avro sink was abandoned");
        assertArrayEquals(before, bytes(location));
        final var narrow = ok(writer(AvroCodec.NULL, 10).open(LOCAL, at("narrow.avro"), new Schema(List.of(
                Field.of("n", DataType.INT32)))));
        failsWith(narrow.write(ok(Table.rows("t", List.of(Map.of("n", 1L << 40)), new Schema(List.of(
                Field.of("n", DataType.INT64)))))), Kind.INVALID, "Batch schema does not match");
        assertFalse(exists(at("narrow.avro")));
    }

    @Test
    void testADriftedTableInAStreamWriteIsInvalidWithNothingPublished() {
        final var location = at("drifted.avro");
        final var lone = ok(Table.rows("t", List.of(Map.of("id", 1L)), new Schema(List.of(
                Field.of("id", DataType.INT64, false)))));
        failsWith(writer(AvroCodec.NULL, 2).write(LOCAL, location, null, stream(rows(0, 10), lone)), Kind.INVALID,
                "Batch schema does not match the Avro writer schema");
        assertFalse(exists(location));
        assertEquals(List.of(), temps());
    }

    @Test
    void testAWriteAfterCloseOrAbortIsInvalid() {
        final var location = at("closed.avro");
        final var sink = ok(writer(AvroCodec.NULL, 10).open(LOCAL, location, SCHEMA));
        ok(sink.write(rows(0, 3)));
        ok(sink.close());
        ok(sink.close());
        sink.abort();
        failsWith(sink.write(rows(0, 3)), Kind.INVALID, "The Avro sink is closed");
        holds(LOCAL, location, 3);
        final var abandoned = ok(writer(AvroCodec.NULL, 10).open(LOCAL, at("abandoned.avro"), SCHEMA));
        ok(abandoned.write(rows(0, 3)));
        abandoned.abort();
        abandoned.abort();
        failsWith(abandoned.write(rows(0, 3)), Kind.INVALID, "The Avro sink was abandoned");
        failsWith(abandoned.close(), Kind.INVALID, "The Avro sink was abandoned");
        assertFalse(exists(at("abandoned.avro")));
        assertEquals(List.of(), temps());
    }

    @Test
    void testAnErrMidStreamAbortsAndIsReturned() {
        final var location = at("err.avro");
        final var closed = new AtomicBoolean();
        final var batches = Stream.of(Result.<Table, ErrorDetails>ok(rows(0, 30)),
                Result.<Table>fail(Kind.IO, "upstream gone"), Result.<Table, ErrorDetails>ok(rows(30, 3)))
                .onClose(() -> closed.set(true));
        failsWith(writer(AvroCodec.DEFLATE, 10).write(LOCAL, location, null, batches), Kind.IO, "upstream gone");
        assertTrue(closed.get());
        assertFalse(exists(location));
        assertEquals(List.of(), temps());
    }

    @Test
    void testAThrowingStreamAbortsTheFileAndPropagates() {
        final var location = at("throw.avro");
        final var closed = new AtomicBoolean();
        final var batches = Stream.of(1, 2).map(index -> {
            if (index == 2) {
                throw new IllegalStateException("boom");
            }
            return Result.<Table, ErrorDetails>ok(rows(0, 30));
        }).onClose(() -> closed.set(true));
        assertThrows(IllegalStateException.class, () -> writer(AvroCodec.DEFLATE, 10).write(LOCAL, location, null,
                batches));
        assertTrue(closed.get());
        assertFalse(exists(location));
        assertEquals(List.of(), temps());
    }

    @Test
    void testAFailedWriteOrCommitAbortsTheFileWithNothingPublished() {
        final var location = Location.parse("mem://test/fault.avro").value();
        for (final var operation : List.of(Fault.Operation.CREATE, Fault.Operation.WRITE, Fault.Operation.COMMIT)) {
            final var storage = new MemoryStorage((asked, ignored) -> asked == operation
                    ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "disk gone"), false))
                    : Optional.empty());
            final var written = writer(AvroCodec.NULL, 10).write(storage, location, null, stream(rows(0, 25)));
            failsWith(written, Kind.IO, "disk gone");
            assertTrue(ok(storage.stat(location)).isEmpty(), operation.toString());
            final var sink = ok(writer(AvroCodec.NULL, 10).open(storage, location, SCHEMA));
            final var first = sink.write(rows(0, 25));
            final var result = first.ok() ? sink.close() : first;
            failsWith(result, Kind.IO, "disk gone");
            failsWith(sink.close(), Kind.INVALID, "The Avro sink was abandoned");
            assertTrue(ok(storage.stat(location)).isEmpty(), operation.toString());
        }
    }

    @Test
    void testAFailedStreamWritePreservesThePreExistingFile() {
        final var location = at("out.avro");
        ok(writer(AvroCodec.NULL, 10).write(LOCAL, location, rows(0, 3)));
        final var before = bytes(location);
        failsWith(writer(AvroCodec.NULL, 10).write(LOCAL, location, null, Stream.of(Result.ok(rows(0, 50)),
                Result.fail(Kind.IO, "gone"))), Kind.IO);
        assertArrayEquals(before, bytes(location));
        assertEquals(List.of(), temps());
    }

    @Test
    void testTheOptionsAndSchemaAreCheckedBeforeAnythingIsCreated() {
        final var location = at("x.avro");
        final var zero = writer(AvroCodec.NULL, 0);
        failsWith(AvroOptions.builder().rows(0).build().check(), Kind.INVALID,
                "AvroOptions.rows must be at least 1 (got 0)");
        failsWith(zero.open(LOCAL, location, SCHEMA), Kind.INVALID, "AvroOptions.rows must be at least 1 (got 0)");
        final var closed = new AtomicBoolean();
        failsWith(zero.write(LOCAL, location, null, stream(rows(0, 1)).onClose(() -> closed.set(true))),
                Kind.INVALID, "AvroOptions.rows must be at least 1 (got 0)");
        assertTrue(closed.get());
        failsWith(zero.write(LOCAL, location, rows(0, 1)), Kind.INVALID, "AvroOptions.rows must be at least 1");
        failsWith(zero.bytes(rows(0, 1)), Kind.INVALID, "AvroOptions.rows must be at least 1");
        failsWith(zero.write(LOCAL, location, "\"long\"", List.of()), Kind.INVALID,
                "AvroOptions.rows must be at least 1");
        final var bad = new Schema(List.of(Field.of("bad id", DataType.INT64)));
        failsWith(writer(AvroCodec.NULL, 10).open(LOCAL, location, bad), Kind.INVALID,
                "which is not an Avro name");
        failsWith(writer(AvroCodec.NULL, 10).write(LOCAL, location, bad, Stream.empty()), Kind.INVALID,
                "which is not an Avro name");
        assertFalse(exists(location));
        assertEquals(List.of(), temps());
    }

    @Test
    void testANullArgumentThrows() {
        final var location = at("n.avro");
        final var writer = writer(AvroCodec.NULL, 10);
        assertThrows(NullPointerException.class, () -> writer.open(null, location, SCHEMA));
        assertThrows(NullPointerException.class, () -> writer.open(LOCAL, null, SCHEMA));
        assertThrows(NullPointerException.class, () -> writer.open(LOCAL, location, null));
        assertThrows(NullPointerException.class, () -> writer.write(null, location, SCHEMA, Stream.empty()));
        assertThrows(NullPointerException.class, () -> writer.write(LOCAL, null, SCHEMA, Stream.empty()));
        assertThrows(NullPointerException.class, () -> writer.write(LOCAL, location, SCHEMA, null));
        final var sink = ok(writer.open(LOCAL, location, SCHEMA));
        assertThrows(NullPointerException.class, () -> sink.write(null));
        sink.abort();
    }
}
