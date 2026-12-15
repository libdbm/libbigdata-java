package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.arrow.internal.Encoder;
import com.libdbm.bigdata.format.arrow.internal.Flat;
import com.libdbm.bigdata.format.arrow.internal.Messages;
import com.libdbm.bigdata.format.arrow.internal.Messages.Slice;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.compress.zstd.ZSTDCodec;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link ArrowWriter}'s whole-file write through storage: round trips of core, extended and nested types over local
 * files, the IPC file framing, the atomic write of a table, TIME written as time64[us], and the schema-only,
 * failure, 2 GiB and argument checks. Every test has a timeout, since a write loops over its batches.
 */
@Timeout(60)
class WriterTests {

    static final LocalStorage LOCAL = new LocalStorage();

    static final ArrowReader READER = new ArrowReader(ArrowOptions.defaults());

    static final ArrowWriter WRITER = new ArrowWriter(ArrowOptions.defaults());

    static final ScanOptions NONE = ScanOptions.builder().maxRows(null).maxBytes(null).build();

    static final List<String> NAMES = List.of("id", "amount", "name", "active", "q", "score", "small");

    @TempDir
    private Path directory;

    private static byte[] bytes(final Location location) {
        try {
            return Files.readAllBytes(Path.of(location.path()));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    // Seven columns of rows rows, with nulls in name and score.
    static Table sample(final int rows) {
        final var id = new ArrayList<Long>();
        final var amount = new ArrayList<Double>();
        final var name = new ArrayList<String>();
        final var active = new ArrayList<Boolean>();
        final var q = new ArrayList<Long>();
        final var score = new ArrayList<Double>();
        final var small = new ArrayList<Long>();
        for (var i = 0; i < rows; i++) {
            id.add(5_000_000_000L + i);
            amount.add(i * 1.5);
            name.add(i % 7 == 0 ? null : "name_" + i);
            active.add(i % 2 == 0);
            q.add(1L + (i % 100));
            score.add(i % 5 == 0 ? null : i + 0.25);
            small.add((long) (i % 256 - 128));
        }
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false),
                Field.of("amount", DataType.FLOAT64, false), Field.of("name", DataType.STRING, true),
                Field.of("active", DataType.BOOLEAN, false), Field.of("q", DataType.INT32, false),
                Field.of("score", DataType.FLOAT64, true), Field.of("small", DataType.INT8, false)));
        return ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, id, false)),
                ok(FloatColumn.of("amount", DataType.FLOAT64, amount, false)),
                ok(ListColumn.of("name", DataType.STRING, name, true)),
                ok(ListColumn.of("active", DataType.BOOLEAN, active, false)),
                ok(IntegerColumn.of("q", DataType.INT32, q, false)),
                ok(FloatColumn.of("score", DataType.FLOAT64, score, true)),
                ok(IntegerColumn.of("small", DataType.INT8, small, false))), schema));
    }

    static Column column(final String name, final DataType type, final Object... values) {
        return ok(ListColumn.of(name, type, Arrays.asList(values), true));
    }

    static Map<Object, Object> map(final Object... pairs) {
        final var out = new LinkedHashMap<Object, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            out.put(pairs[i], pairs[i + 1]);
        }
        return out;
    }

    // A date, a timestamp, a decimal(10, 2) and a null column.
    static Table extended() {
        return ok(Table.of("t", List.of(
                column("d", DataType.DATE, Instant.parse("2021-01-01T00:00:00Z"), null,
                        Instant.parse("1990-06-15T00:00:00Z")),
                column("ts", DataType.TIMESTAMP, Instant.parse("2021-03-15T10:30:15.123456Z"),
                        Instant.parse("2000-01-01T00:00:00Z"), null),
                column("dec", DataType.DECIMAL, BigInteger.valueOf(12_345), BigInteger.valueOf(-99), null),
                column("nul", DataType.NULL, null, null, null)),
                new Schema(List.of(Field.of("d", DataType.DATE, true), Field.of("ts", DataType.TIMESTAMP, true),
                        Field.decimal("dec", 10, 2).withNullable(true), Field.of("nul", DataType.NULL, true)))));
    }

    // A list, a struct and a map, each with a null row.
    static Table nested() {
        final var entries = Field.nested("entries", DataType.STRUCT, List.of(Field.of("key", DataType.STRING, false),
                Field.of("value", DataType.INT64, true))).withNullable(false);
        return ok(Table.of("t", List.of(
                column("l", DataType.LIST, List.of(1L, 2L), List.of(3L), null, List.of()),
                column("s", DataType.STRUCT, map("a", 1L, "b", "x"), map("a", 2L, "b", "y"), null,
                        map("a", 4L, "b", null)),
                column("m", DataType.MAP, map("k1", 1L, "k2", 2L), map(), null, map("z", 9L))),
                new Schema(List.of(
                        Field.nested("l", DataType.LIST, List.of(Field.of("item", DataType.INT64, true))),
                        Field.nested("s", DataType.STRUCT, List.of(Field.of("a", DataType.INT64, true),
                                Field.of("b", DataType.STRING, true))),
                        Field.nested("m", DataType.MAP, List.of(entries))))));
    }

    // The footer blocks of a whole file.
    static List<Messages.Block> blocks(final byte[] bytes) {
        final var size = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getInt(bytes.length - 10);
        return Messages.footer(new Flat(bytes, bytes.length - 10 - size, size)).blocks();
    }

    // Three non-null int64 ids.
    static Table good() {
        return ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, List.of(1L, 2L, 3L), false))),
                new Schema(List.of(Field.of("id", DataType.INT64, false)))));
    }

    // A list field with no child, which Arrow cannot write.
    static Table bad() {
        return ok(Table.of("t", List.of(ok(ListColumn.of("l", DataType.LIST, List.of(List.of(1L, 2L)), false))),
                new Schema(List.of(Field.of("l", DataType.LIST, false)))));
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

    /**
     * A body that reports 2147483624 bytes more than it holds, to reach the size check without them.
     */
    private static final class Large extends ByteArrayOutputStream {

        private static final long LARGE = 2_147_483_624L;

        @Override
        public synchronized int size() {
            return (int) (super.size() + LARGE);
        }
    }

    @Nested
    class IPC {

        @Test
        void testRoundTripsCoreTypesWithNulls() {
            final var table = sample(500);
            final var location = at("d.arrow");
            ok(WRITER.write(LOCAL, location, table));
            final var back = ok(READER.read(LOCAL, location, ScanOptions.defaults()));
            assertEquals(500, back.size());
            assertEquals(table.schema().fields().stream().map(Field::type).toList(),
                    back.schema().fields().stream().map(Field::type).toList());
            for (final var name : NAMES) {
                assertEquals(table.column(name).value().orElseThrow().values(),
                        back.column(name).value().orElseThrow().values(),
                        "column " + name);
            }
        }

        @Test
        void testRoundTripsAcrossMultipleRecordBatches() {
            final var table = sample(2500);
            final var location = at("m.arrow");
            ok(new ArrowWriter(ArrowOptions.builder().rows(500).build()).write(LOCAL, location, table));
            assertEquals(5, blocks(bytes(location)).size());
            final var back = ok(READER.read(LOCAL, location, ScanOptions.defaults()));
            assertEquals(2500, back.size());
            for (final var name : List.of("id", "name", "score")) {
                assertEquals(table.column(name).value().orElseThrow().values(),
                        back.column(name).value().orElseThrow().values(),
                        name);
            }
        }

        @Test
        void testWritesValidIPCFileFraming() {
            final var location = at("f.arrow");
            ok(WRITER.write(LOCAL, location, sample(10)));
            final var bytes = bytes(location);
            final var magic = new byte[]{65, 82, 82, 79, 87, 49};
            assertArrayEquals(magic, Arrays.copyOfRange(bytes, 0, 6), "leading magic");
            assertArrayEquals(magic, Arrays.copyOfRange(bytes, bytes.length - 6, bytes.length), "trailing magic");
            assertEquals(-1, ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getInt(8),
                    "continuation marker");
        }

        @Test
        void testEmptyTableRoundTrips() {
            final var schema = new Schema(List.of(Field.of("a", DataType.INT32, false),
                    Field.of("b", DataType.STRING, true)));
            final var table = ok(Table.of("t", List.of(ok(IntegerColumn.of("a", DataType.INT32, List.of(), false)),
                    ok(ListColumn.of("b", DataType.STRING, List.of(), true))), schema));
            final var location = at("e.arrow");
            ok(WRITER.write(LOCAL, location, table));
            final var back = ok(READER.read(LOCAL, location, ScanOptions.defaults()));
            assertEquals(0, back.size());
            assertEquals(2, back.width());
        }

        @Test
        void testANestedFieldMissingItsChildRaisesAClearError() {
            final var location = at("u.arrow");
            failsWith(WRITER.write(LOCAL, location, bad()), Kind.INVALID,
                    "Arrow cannot write column \"l\": a LIST has one element field, and it has 0");
            assertFalse(Files.exists(Path.of(location.path())));
        }

        @Nested
        class ExtendedTypesDateTimestampDecimalNull {

            @Test
            void testWholeFileRoundTripPreservesValuesDecimalPrecisionScale() {
                final var table = extended();
                final var location = at("ext.arrow");
                ok(WRITER.write(LOCAL, location, table));
                final var back = ok(READER.read(LOCAL, location, ScanOptions.defaults()));
                for (final var name : List.of("d", "ts", "dec", "nul")) {
                    assertEquals(table.column(name).value().orElseThrow().values(),
                            back.column(name).value().orElseThrow().values(),
                            name);
                }
                // Microsecond precision preserved.
                assertEquals(123_456_000, ((Instant) back.column("ts").value().orElseThrow().value(0)).getNano());
                final var decimal = back.schema().field("dec").orElseThrow();
                assertEquals(10, decimal.precision());
                assertEquals(2, decimal.scale());
            }
        }

        @Nested
        class NestedTypesListStructMap {

            @Test
            void testListStructMapRoundTripWholeFile() {
                final var table = nested();
                final var location = at("nested.arrow");
                ok(WRITER.write(LOCAL, location, table));
                final var back = ok(READER.read(LOCAL, location, ScanOptions.defaults()));
                for (final var name : List.of("l", "s", "m")) {
                    assertEquals(table.column(name).value().orElseThrow().values(),
                            back.column(name).value().orElseThrow().values(),
                            name);
                }
                // Schema children preserved.
                assertEquals(List.of("a", "b"), back.schema().field("s").orElseThrow().children().stream()
                        .map(Field::name).toList());
            }
        }
    }

    @Nested
    class AtomicWrite {

        @Test
        void testAFailedWriteLeavesNoFileAndNoTmp() {
            final var location = at("out.arrow");
            failsWith(WRITER.write(LOCAL, location, bad()), Kind.INVALID);
            assertFalse(Files.exists(Path.of(location.path())));
            assertEquals(List.of(), temps());
        }

        @Test
        void testAFailedOverwritePreservesThePreExistingFile() {
            final var location = at("out.arrow");
            ok(WRITER.write(LOCAL, location, good()));
            final var before = bytes(location);
            failsWith(WRITER.write(LOCAL, location, bad()), Kind.INVALID);
            assertArrayEquals(before, bytes(location));
            assertEquals(3, ok(READER.read(LOCAL, location, ScanOptions.defaults())).size());
        }
    }

    @Nested
    class Contracts {

        @Test
        void testArrowWriteToADestinationThatIsADirectoryLeavesNoTmp() throws IOException {
            final var location = at("dest.arrow");
            Files.createDirectory(Path.of(location.path()));
            final var table = ok(Table.of("t", List.of(column("v", DataType.INT64, 1L, 2L)),
                    new Schema(List.of(Field.of("v", DataType.INT64)))));
            failsWith(WRITER.write(LOCAL, location, table), Kind.IO);
            assertEquals(List.of(), temps());
        }
    }

    @Nested
    class TimeFormat {

        @Test
        void testArrowRoundTripsTIMEAsTime64Us() {
            final var values = Arrays.asList(Duration.ZERO, Duration.ofMinutes(9 * 60 + 15), null,
                    Duration.ofHours(23).plusMinutes(59).plusSeconds(59).plusNanos(999_999_000),
                    Duration.ofHours(12).plusNanos(1_000));
            final var ids = new ArrayList<Long>();
            for (var i = 0L; i < values.size(); i++) {
                ids.add(i);
            }
            final var table = ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, ids, false)),
                    ok(ListColumn.of("t", DataType.TIME, values, true))),
                    new Schema(List.of(
                            Field.of("id", DataType.INT64, false), Field.of("t", DataType.TIME, true)))));
            final var location = at("t.arrow");
            ok(WRITER.write(LOCAL, location, table));
            final var back = ok(READER.read(LOCAL, location, ScanOptions.defaults()));
            assertEquals(DataType.TIME, back.schema().field("t").orElseThrow().type());
            assertEquals(values, back.column("t").value().orElseThrow().values());
        }
    }

    /**
     * The schema-only file, the bytes, the failures, the 2 GiB check and the arguments.
     */
    @Nested
    class Added {

        private static final Location AT = Location.parse("mem://test/t.arrow").value();

        @Test
        void testATableWithNoRowsIsASchemaOnlyFile() {
            final var storage = new MemoryStorage();
            ok(WRITER.write(storage, AT, Table.empty("t", sample(1).schema())));
            final var bytes = ok(storage.open(AT).then(input -> {
                try (input) {
                    return input.read(0, (int) input.length());
                }
            }));
            // The write through storage adds no batch for no rows; bytes writes one empty batch.
            assertEquals(List.of(), blocks(bytes));
            assertEquals(1, blocks(ok(WRITER.bytes(Table.empty("t", sample(1).schema())))).size());
            final var back = ok(READER.read(storage, AT, ScanOptions.defaults()));
            assertEquals(0, back.size());
            assertEquals(sample(1).schema().names(), back.schema().names());
        }

        @Test
        void testTheFileIsTheBytesOfTheTable() {
            final var options = ArrowOptions.builder().rows(300).build();
            final var location = at("same.arrow");
            ok(new ArrowWriter(options).write(LOCAL, location, sample(1000)));
            assertArrayEquals(ok(new ArrowWriter(options).bytes(sample(1000))), bytes(location));
        }

        @Test
        void testTheOptionsAreCheckedBeforeAnythingIsCreated() {
            final var location = at("x.arrow");
            failsWith(new ArrowWriter(ArrowOptions.builder().rows(0).build()).write(LOCAL, location, good()),
                    Kind.INVALID, "ArrowOptions.rows must be at least 1 (got 0)");
            assertFalse(Files.exists(Path.of(location.path())));
            assertEquals(List.of(), temps());
        }

        @Test
        void testAFailureInALaterBatchLeavesNoFileAndNoTmp() {
            final var location = at("late.arrow");
            ok(WRITER.write(LOCAL, location, good()));
            final var before = bytes(location);
            // The third row, in the second batch, is not a long.
            final var table = ok(Table.of("t", List.of(column("v", DataType.INT64, 1L, 2L, "three")),
                    new Schema(List.of(Field.of("v", DataType.INT64)))));
            failsWith(new ArrowWriter(ArrowOptions.builder().rows(2).build()).write(LOCAL, location, table),
                    Kind.INVALID, "Arrow column \"v\"");
            assertArrayEquals(before, bytes(location));
            assertEquals(List.of(), temps());
        }

        @Test
        void testAFailedStorageWriteOrCommitLeavesNoFile() {
            for (final var operation : List.of(Fault.Operation.WRITE, Fault.Operation.COMMIT)) {
                final var storage = new MemoryStorage((asked, location) -> asked == operation
                        ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "disk gone"), false))
                        : Optional.empty());
                failsWith(WRITER.write(storage, AT, sample(10)), Kind.IO, "disk gone");
                assertTrue(ok(storage.stat(AT)).isEmpty());
            }
        }

        @Test
        void testABinaryColumnPastThe32BitOffsetsIsALimit() {
            // 33 rows of one 64 MiB value: 2.06 GiB in one batch, more than 32-bit offsets can address.
            final var value = new byte[64 << 20];
            final var table = ok(Table.of("t", List.of(ok(ListColumn.of("b", DataType.BINARY,
                    Collections.nCopies(33, value), true))), new Schema(List.of(Field.of("b", DataType.BINARY)))));
            final var storage = new MemoryStorage();
            failsWith(WRITER.write(storage, AT, table), Kind.LIMIT,
                    "Arrow column \"b\" holds 2214592512 bytes in one record batch");
            assertTrue(ok(storage.stat(AT)).isEmpty());
            failsWith(WRITER.bytes(table), Kind.LIMIT, "past the 32-bit offsets");
        }

        @Test
        void testARecordBatchBodyPastTheLargestArrayIsALimit() {
            // The body's size once a buffer is appended and padded to 8 bytes, checked without allocating it.
            assertEquals(8, Encoder.padded(0, 3));
            assertEquals(8, Encoder.padded(8, 0));
            assertEquals(2_147_483_632L, Encoder.padded(2_147_483_624L, 8));
            failsWith(Malformed.capture(() -> Encoder.padded(2_147_483_624L, 9)), Kind.LIMIT,
                    "Arrow record batch body of 2147483640 bytes is past the largest a batch holds");
            failsWith(Malformed.capture(() -> Encoder.padded(Integer.MAX_VALUE, 1L << 32)), Kind.LIMIT);
        }

        @Test
        void testTheWriterChecksTheBodyBeforeAppendingABuffer() {
            // A body that reports 2147483624 bytes already: a buffer of 8 more fits, one of 9 (padded to 16) or a
            // compressed one (its 8-byte length first) does not, and nothing is appended.
            final var body = new Large();
            assertEquals(new Slice(2_147_483_624L, 8), Encoder.append(body, new byte[8], null));
            final var more = new Large();
            failsWith(Malformed.capture(() -> Encoder.append(more, new byte[9], null)), Kind.LIMIT,
                    "Arrow record batch body of 2147483640 bytes");
            failsWith(Malformed.capture(() -> Encoder.append(more, new byte[64], new ZSTDCodec())), Kind.LIMIT);
            assertEquals(0, more.toByteArray().length);
        }

        @Test
        void testANullArgumentThrows() {
            final var storage = new MemoryStorage();
            assertThrows(NullPointerException.class, () -> WRITER.write(null, AT, good()));
            assertThrows(NullPointerException.class, () -> WRITER.write(storage, null, good()));
            assertThrows(NullPointerException.class, () -> WRITER.write(storage, AT, null));
        }
    }
}
