package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.arrow.WriterTests.LOCAL;
import static com.libdbm.bigdata.format.arrow.WriterTests.READER;
import static com.libdbm.bigdata.format.arrow.WriterTests.WRITER;
import static com.libdbm.bigdata.format.arrow.WriterTests.bad;
import static com.libdbm.bigdata.format.arrow.WriterTests.blocks;
import static com.libdbm.bigdata.format.arrow.WriterTests.extended;
import static com.libdbm.bigdata.format.arrow.WriterTests.good;
import static com.libdbm.bigdata.format.arrow.WriterTests.nested;
import static com.libdbm.bigdata.format.arrow.WriterTests.sample;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link ArrowWriter.Sink} and the stream-of-tables write: round trips batch by batch, the IPC framing, the atomic
 * write of a stream, schema drift between batches, and the sink's state after close and abort. Every test has a
 * timeout, since a write loops over its batches.
 */
@Timeout(60)
class SinkTests {

    @TempDir
    private Path directory;

    private static byte[] bytes(final Location location) {
        try {
            return Files.readAllBytes(Path.of(location.path()));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static Table read(final Location location) {
        return ok(READER.read(LOCAL, location, ScanOptions.defaults()));
    }

    private static Stream<Result<Table, ErrorDetails>> stream(final Table... tables) {
        return Arrays.stream(tables).map(Result::ok);
    }

    private static Table ints(final String name, final DataType type, final long value) {
        return ok(Table.of("t", List.of(ok(IntegerColumn.of(name, type, List.of(value)))),
                new Schema(List.of(Field.of(name, type)))));
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    private boolean exists(final Location location) {
        return Files.exists(Path.of(location.path()));
    }

    private List<Path> temps() {
        try (var files = Files.list(directory)) {
            return files.filter(path -> path.toString().endsWith(".tmp")).toList();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    @Nested
    class IPC {

        @Nested
        class ExtendedTypesDateTimestampDecimalNull {

            @Test
            void testStreamingWriterRoundTripsExtendedTypes() {
                final var table = extended();
                final var location = at("ext_s.arrow");
                final var sink = ok(WRITER.open(LOCAL, location, table.schema()));
                ok(sink.write(table));
                ok(sink.close());
                final var back = read(location);
                assertEquals(table.column("dec").value().orElseThrow().values(),
                        back.column("dec").value().orElseThrow().values());
                assertEquals(table.column("d").value().orElseThrow().values(),
                        back.column("d").value().orElseThrow().values());
            }
        }

        @Nested
        class NestedTypesListStructMap {

            @Test
            void testNestedRoundTripsViaTheStreamingWriter() {
                final var table = nested();
                final var location = at("nested_s.arrow");
                final var sink = ok(WRITER.open(LOCAL, location, table.schema()));
                ok(sink.write(table));
                ok(sink.close());
                assertEquals(table.column("m").value().orElseThrow().values(),
                        read(location).column("m").value().orElseThrow()
                                .values());
            }
        }

        @Nested
        class ArrowStreamWriterIncremental {

            @Test
            void testAppendBatchByBatchRoundTripsViaArrowReader() {
                final var table = sample(1300);
                final var location = at("s.arrow");
                final var sink = ok(WRITER.open(LOCAL, location, table.schema()));
                for (var start = 0; start < table.size(); start += 500) {
                    ok(sink.write(table.slice(start, Math.min(start + 500, table.size()))));
                }
                ok(sink.close());
                final var back = read(location);
                assertEquals(1300, back.size());
                assertEquals(table.schema().names(), back.schema().names());
                for (final var name : table.schema().names()) {
                    assertEquals(table.column(name).value().orElseThrow().values(),
                            back.column(name).value().orElseThrow().values(),
                            name);
                }
            }

            @Test
            void testProducesValidIPCFraming() {
                final var location = at("f.arrow");
                final var sink = ok(WRITER.open(LOCAL, location, sample(1).schema()));
                ok(sink.write(sample(10)));
                ok(sink.close());
                final var bytes = bytes(location);
                final var magic = new byte[]{65, 82, 82, 79, 87, 49};
                assertArrayEquals(magic, Arrays.copyOfRange(bytes, 0, 6), "leading magic");
                assertArrayEquals(magic, Arrays.copyOfRange(bytes, bytes.length - 6, bytes.length),
                        "trailing magic");
                assertEquals(-1, ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getInt(8),
                        "continuation marker at byte 8");
            }

            @Test
            void testMatchesTheWholeFileWriterByteForByteSingleBatch() {
                final var table = sample(700);
                final var streamed = at("stream.arrow");
                final var whole = at("whole.arrow");
                final var sink = ok(WRITER.open(LOCAL, streamed, table.schema()));
                ok(sink.write(table));
                ok(sink.close());
                ok(WRITER.write(LOCAL, whole, table));
                assertArrayEquals(bytes(whole), bytes(streamed));
            }

            @Test
            void testNoBatchesAddedWritesASchemaOnlyFile() {
                final var schema = sample(1).schema();
                for (final var stream : List.of(false, true)) {
                    final var writer = new ArrowWriter(ArrowOptions.builder().stream(stream).build());
                    final var location = at("empty." + stream + ".arrow");
                    final var whole = at("whole." + stream + ".arrow");
                    ok(ok(writer.open(LOCAL, location, schema)).close());
                    ok(writer.write(LOCAL, whole, Table.empty("t", schema)));
                    assertArrayEquals(bytes(whole), bytes(location));
                    final var back = read(location);
                    assertEquals(0, back.size());
                    assertEquals(schema.names(), back.schema().names());
                }
            }
        }

        @Nested
        class ArrowWriterWriteBatchesStreamsNotBuffers {

            @Test
            void testAStreamOfBatchesRoundTripsInOrder() {
                final var location = at("wb.arrow");
                ok(WRITER.write(LOCAL, location, null, stream(sample(200), sample(200), sample(200), sample(200),
                        sample(200))));
                assertEquals(1000, read(location).size());
                // And readable batch by batch, one block per written batch.
                try (var batches = READER.batches(LOCAL, location, 10_000, ScanOptions.defaults())) {
                    assertEquals(5, batches.map(result -> ok(result)).count());
                }
            }

            @Test
            void testAnEmptyStreamWithAnExplicitSchemaWritesASchemaOnlyFile() {
                final var location = at("wbempty.arrow");
                final var schema = sample(1).schema();
                ok(WRITER.write(LOCAL, location, schema, Stream.empty()));
                final var back = read(location);
                assertEquals(0, back.size());
                assertEquals(schema.size(), back.schema().size());
            }

            @Test
            void testAThrowMidStreamAbortsNoPartialFileHandleReleased() {
                final var location = at("wbabort.arrow");
                // The first batch opens the file under a 7-field schema; the second has one column.
                final var lone = ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, List.of(1L),
                        false))), new Schema(List.of(Field.of("id", DataType.INT64, false)))));
                failsWith(WRITER.write(LOCAL, location, null, stream(sample(10), lone)), Kind.INVALID);
                assertFalse(exists(location));
                assertEquals(List.of(), temps());
            }
        }
    }

    @Nested
    class AtomicWrite {

        @Test
        void testAFailedWriteBatchesPreservesThePreExistingFile() {
            final var location = at("out.arrow");
            ok(WRITER.write(LOCAL, location, good()));
            final var before = bytes(location);
            failsWith(WRITER.write(LOCAL, location, null, stream(good(), bad())), Kind.INVALID);
            assertArrayEquals(before, bytes(location));
            assertEquals(3, read(location).size());
            assertEquals(List.of(), temps());
        }
    }

    @Nested
    class Contracts {

        @Nested
        class ArrowStreamingWriteRejectsSchemaDrift {

            @Test
            void testAReorderedSameTypeBatchIsRejectedNotSilentlySwapped() {
                final var location = at("drift.arrow");
                final var schema = new Schema(List.of(Field.of("a", DataType.INT64), Field.of("b", DataType.INT64)));
                final var sink = ok(WRITER.open(LOCAL, location, schema));
                ok(sink.write(ok(Table.of("t", List.of(ok(IntegerColumn.of("a", DataType.INT64, List.of(1L))),
                        ok(IntegerColumn.of("b", DataType.INT64, List.of(2L)))), schema))));
                // The second batch has its two columns reordered (b, a): the same types, the wrong order.
                final var reordered = ok(Table.of("t", List.of(ok(IntegerColumn.of("b", DataType.INT64, List.of(3L))),
                        ok(IntegerColumn.of("a", DataType.INT64, List.of(4L)))),
                        new Schema(List.of(
                                Field.of("b", DataType.INT64), Field.of("a", DataType.INT64)))));
                failsWith(sink.write(reordered), Kind.INVALID, "Batch schema does not match the Arrow writer schema");
                sink.abort();
                assertFalse(exists(location));
            }
        }
    }

    @Nested
    class StreamingWriters {

        @Test
        void testArrowInt64BatchUnderAFrozenInt32SchemaIsInvalid() {
            final var narrow = ints("n", DataType.INT32, 1L);
            final var sink = ok(WRITER.open(LOCAL, at("a.arrow"), narrow.schema()));
            ok(sink.write(narrow));
            failsWith(sink.write(ints("n", DataType.INT64, 1L << 40)), Kind.INVALID);
            sink.abort();
        }
    }

    /**
     * Schema drift and the life cycle of a sink and of a stream write.
     */
    @Nested
    class Added {

        /**
         * A drifting batch is INVALID and the sink stays usable: close then publishes the batches written around it.
         */
        @Test
        void testADriftIsInvalidAndTheSinkStaysUsable() {
            final var location = at("drift.arrow");
            final var sink = ok(WRITER.open(LOCAL, location, good().schema()));
            ok(sink.write(good()));
            failsWith(sink.write(ints("id", DataType.INT32, 1L)), Kind.INVALID);
            ok(sink.write(good()));
            ok(sink.close());
            assertEquals(6, read(location).size());
            assertEquals(List.of(), temps());
        }

        @Test
        void testAWriteAfterCloseOrAbortIsInvalid() {
            final var location = at("closed.arrow");
            final var sink = ok(WRITER.open(LOCAL, location, good().schema()));
            ok(sink.write(good()));
            ok(sink.close());
            ok(sink.close());
            sink.abort();
            failsWith(sink.write(good()), Kind.INVALID, "The Arrow sink is closed");
            assertEquals(3, read(location).size());
            final var abandoned = ok(WRITER.open(LOCAL, at("abandoned.arrow"), good().schema()));
            ok(abandoned.write(good()));
            abandoned.abort();
            abandoned.abort();
            failsWith(abandoned.write(good()), Kind.INVALID, "The Arrow sink was abandoned");
            // A close after abort does nothing.
            ok(abandoned.close());
            assertFalse(exists(at("abandoned.arrow")));
            assertEquals(List.of(), temps());
        }

        @Test
        void testASinkWritesEachBatchAsOneRecordBatch() {
            final var location = at("one.arrow");
            final var sink = ok(new ArrowWriter(ArrowOptions.builder().rows(10).build()).open(LOCAL, location,
                    sample(1).schema()));
            ok(sink.write(sample(25)));
            ok(sink.write(sample(0)));
            ok(sink.close());
            assertEquals(2, blocks(bytes(location)).size());
            assertEquals(25, read(location).size());
        }

        @Test
        void testAStreamWriteSlicesEachTableAndSkipsEmptyOnes() {
            final var location = at("sliced.arrow");
            ok(new ArrowWriter(ArrowOptions.builder().rows(10).build()).write(LOCAL, location, null,
                    stream(sample(0), sample(25), sample(0), sample(5))));
            assertEquals(4, blocks(bytes(location)).size());
            assertEquals(30, read(location).size());
        }

        @Test
        void testNoBatchesAndNoSchemaIsInvalid() {
            final var location = at("none.arrow");
            failsWith(WRITER.write(LOCAL, location, null, Stream.empty()), Kind.INVALID,
                    "writeBatches needs a schema when no tables are given");
            assertFalse(exists(location));
        }

        @Test
        void testOnlyEmptyTablesWriteASchemaOnlyFileOfTheFirst() {
            final var location = at("empties.arrow");
            ok(WRITER.write(LOCAL, location, null, stream(sample(0), sample(0))));
            assertEquals(List.of(), blocks(bytes(location)));
            assertEquals(sample(1).schema().names(), read(location).schema().names());
        }

        @Test
        void testAnErrMidStreamAbortsAndIsReturned() {
            final var location = at("err.arrow");
            final var closed = new AtomicBoolean();
            final var batches = Stream.of(Result.<Table, ErrorDetails>ok(good()),
                    Result.<Table>fail(Kind.IO, "upstream gone"), Result.<Table, ErrorDetails>ok(good()))
                    .onClose(() -> closed.set(true));
            failsWith(WRITER.write(LOCAL, location, null, batches), Kind.IO, "upstream gone");
            assertTrue(closed.get());
            assertFalse(exists(location));
            assertEquals(List.of(), temps());
        }

        @Test
        void testAThrowingStreamAbortsTheFileAndPropagates() {
            final var location = at("throw.arrow");
            final var batches = Stream.of(1, 2).map(i -> {
                if (i == 2) {
                    throw new IllegalStateException("boom");
                }
                return Result.<Table, ErrorDetails>ok(good());
            });
            assertThrows(IllegalStateException.class, () -> WRITER.write(LOCAL, location, null, batches));
            assertFalse(exists(location));
            assertEquals(List.of(), temps());
        }

        @Test
        void testTheOptionsAndSchemaAreCheckedBeforeAnythingIsCreated() {
            final var location = at("x.arrow");
            final var zero = new ArrowWriter(ArrowOptions.builder().rows(0).build());
            failsWith(zero.open(LOCAL, location, good().schema()), Kind.INVALID,
                    "ArrowOptions.rows must be at least 1 (got 0)");
            final var closed = new AtomicBoolean();
            failsWith(zero.write(LOCAL, location, null, stream(good()).onClose(() -> closed.set(true))),
                    Kind.INVALID, "ArrowOptions.rows must be at least 1 (got 0)");
            assertTrue(closed.get());
            failsWith(WRITER.open(LOCAL, location, bad().schema()), Kind.INVALID,
                    "Arrow cannot write column \"l\": a LIST has one element field, and it has 0");
            failsWith(WRITER.write(LOCAL, location, bad().schema(), Stream.empty()), Kind.INVALID,
                    "Arrow cannot write column \"l\": a LIST has one element field, and it has 0");
            assertFalse(exists(location));
            assertEquals(List.of(), temps());
        }

        @Test
        void testANullArgumentThrows() {
            final var location = at("n.arrow");
            final var schema = good().schema();
            assertThrows(NullPointerException.class, () -> WRITER.open(null, location, schema));
            assertThrows(NullPointerException.class, () -> WRITER.open(LOCAL, null, schema));
            assertThrows(NullPointerException.class, () -> WRITER.open(LOCAL, location, null));
            assertThrows(NullPointerException.class, () -> WRITER.write(null, location, schema, Stream.empty()));
            assertThrows(NullPointerException.class, () -> WRITER.write(LOCAL, null, schema, Stream.empty()));
            assertThrows(NullPointerException.class, () -> WRITER.write(LOCAL, location, schema, null));
            final var sink = ok(WRITER.open(LOCAL, location, schema));
            assertThrows(NullPointerException.class, () -> sink.write(null));
            sink.abort();
        }
    }
}
