package com.libdbm.bigdata.sql.internal.spill;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Batch;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link Spill}, {@link Run} and {@link CoreCodec}: writing, reading and deleting spill files, their budget,
 * and the round trip of every column type.
 */
class SpillTests {

    private static final long CAP = Long.MAX_VALUE;
    @TempDir
    Path directory;

    private static Batch ids(final long from, final int count) {
        final var column = ok(IntegerColumn.of("k", DataType.INT64, LongStream.range(from, from + count).boxed()
                .toList(), false));
        return new Batch(List.of(column), new Schema(List.of(Field.of("k", DataType.INT64, false))), count);
    }

    /**
     * Every batch of {@code run}, read to the end.
     */
    private static List<Batch> all(final Run run) {
        final var out = new ArrayList<Batch>();
        try (var reader = ok(run.read())) {
            for (var next = ok(reader.next()); next.isPresent(); next = ok(reader.next())) {
                out.add(next.get());
            }
        }
        return out;
    }

    private static List<Path> files(final Path directory) throws IOException {
        try (var paths = Files.list(directory)) {
            return paths.filter(path -> path.getFileName().toString().startsWith("spill-")).toList();
        }
    }

    private static void same(final Column expected, final Column actual) {
        assertEquals(expected.getClass(), actual.getClass(), expected.name());
        assertEquals(expected.name(), actual.name());
        assertEquals(expected.type(), actual.type(), expected.name());
        assertEquals(expected.nullable(), actual.nullable(), expected.name());
        assertEquals(expected.nulls(), actual.nulls(), expected.name());
        assertEquals(expected.size(), actual.size(), expected.name());
        for (var i = 0; i < expected.size(); i++) {
            assertEquals(expected.isNull(i), actual.isNull(i), expected.name() + " row " + i);
            if (expected.value(i) instanceof byte[] bytes) {
                assertArrayEquals(bytes, (byte[]) actual.value(i), expected.name() + " row " + i);
            } else if (expected.value(i) instanceof Interval span) {
                // An interval equals another of its normalized value: its fields must come back as written.
                assertEquals(span.toString(), String.valueOf(actual.value(i)), expected.name() + " row " + i);
            } else {
                assertEquals(expected.value(i), actual.value(i), expected.name() + " row " + i);
            }
        }
    }

    @Test
    void testEveryColumnTypeRoundTrips() {
        final var struct = new LinkedHashMap<String, Object>();
        struct.put("x", 1L);
        struct.put("y", Arrays.asList("a", null));
        final var map = new LinkedHashMap<Object, Object>();
        map.put("one", 1.5);
        map.put("two", null);
        final var columns = List.of(
                ok(IntegerColumn.of("i8", DataType.INT8, Arrays.asList(1L, null, -128L), true)),
                ok(IntegerColumn.of("i16", DataType.INT16, Arrays.asList(-1L, 32767L, null), true)),
                ok(IntegerColumn.of("i32", DataType.INT32, Arrays.asList(null, 7L, Long.valueOf(Integer.MIN_VALUE)),
                        true)),
                ok(IntegerColumn.of("i64", DataType.INT64, List.of(Long.MAX_VALUE, 0L, Long.MIN_VALUE), false)),
                ok(FloatColumn.of("f32", DataType.FLOAT32, Arrays.asList(1.5, null, -0.25), true)),
                ok(FloatColumn.of("f64", DataType.FLOAT64, Arrays.asList(Double.NaN, -0.0, null), true)),
                ok(StringColumn.of("s", Arrays.asList("apple", null, "été 🌞"), true)),
                ok(StringColumn.of("plain", List.of("", "b", "c"), false)),
                ok(StringColumn.of("open", List.of("x", "y", "z"), true)),
                ok(BoolColumn.of("b", Arrays.asList(true, null, false), true)),
                ok(BoolColumn.of("flag", List.of(false, true, true), false)),
                ok(ListColumn.of("d", DataType.DECIMAL, Arrays.asList(BigInteger.valueOf(12345), null,
                        new BigInteger("-123456789012345678901234567890")), true)),
                ok(ListColumn.of("bin", DataType.BINARY, Arrays.asList(new byte[]{1, 2, (byte) 255}, null,
                        new byte[0]), true)),
                ok(ListColumn.of("date", DataType.DATE, Arrays.asList(Instant.parse("2024-02-29T00:00:00Z"), null,
                        Instant.parse("1969-12-31T00:00:00Z")), true)),
                ok(ListColumn.of("ts", DataType.TIMESTAMP, Arrays.asList(Instant.parse("2024-01-02T03:04:05.123456Z"),
                        null, Instant.EPOCH), true)),
                ok(ListColumn.of("time", DataType.TIME, Arrays.asList(Duration.ofNanos(45_296_000_001_000L), null,
                        Duration.ZERO), true)),
                ok(ListColumn.of("span", DataType.INTERVAL, Arrays.asList(new Interval(1, -2, Long.MIN_VALUE), null,
                        new Interval(Integer.MAX_VALUE, Integer.MIN_VALUE, 3)), true)),
                ok(ListColumn.of("list", DataType.LIST, Arrays.asList(List.of(1L, 2L), null, List.of()), true)),
                ok(ListColumn.of("map", DataType.MAP, Arrays.asList(map, Map.of(), null), true)),
                ok(ListColumn.of("struct", DataType.STRUCT, Arrays.asList(null, struct, struct), true)),
                ok(ListColumn.of("none", DataType.NULL, Arrays.asList(null, null, null), true)));
        final var fields = List.of(Field.of("i8", DataType.INT8).withQualifier("t"),
                Field.of("i16", DataType.INT16), Field.of("i32", DataType.INT32),
                Field.of("i64", DataType.INT64, false).withQualifier("u").withId(4),
                Field.of("f32", DataType.FLOAT32), Field.of("f64", DataType.FLOAT64), Field.of("s", DataType.STRING),
                Field.of("plain", DataType.STRING, false), Field.of("open", DataType.STRING),
                Field.of("b", DataType.BOOLEAN), Field.of("flag", DataType.BOOLEAN, false),
                Field.decimal("d", 38, 2).withQualifier("t"), Field.of("bin", DataType.BINARY),
                Field.of("date", DataType.DATE), Field.of("ts", DataType.TIMESTAMP), Field.of("time", DataType.TIME),
                Field.of("span", DataType.INTERVAL),
                Field.nested("list", DataType.LIST, List.of(Field.of("item", DataType.INT64))),
                Field.nested("map", DataType.MAP, List.of(Field.of("key", DataType.STRING, false),
                        Field.of("value", DataType.FLOAT64))),
                Field.nested("struct", DataType.STRUCT, List.of(Field.of("x", DataType.INT64),
                        Field.nested("y", DataType.LIST, List.of(Field.of("item", DataType.STRING))))),
                Field.of("none", DataType.NULL));
        final var schema = new Schema(fields, Map.of("origin", "test"));
        final var batch = new Batch(columns, schema, 3);
        final var spill = Spill.open(directory, schema, new SpillBudget(CAP));
        ok(spill.add(batch));
        final var back = all(ok(spill.finish()));
        assertEquals(1, back.size());
        final var read = back.getFirst();
        assertEquals(3, read.rows());
        assertEquals(schema.fields().stream().map(field -> field.withNullable(true)).toList(), read.schema().fields());
        assertEquals(schema.metadata(), read.schema().metadata());
        for (var i = 0; i < columns.size(); i++) {
            same(columns.get(i), read.columns().get(i));
        }
    }

    @Test
    void testARunWidensEveryFieldToNullable() {
        // Spilled intermediates may carry nulls in any column across the stream.
        final var spill = Spill.open(directory, ids(0, 1).schema(), new SpillBudget(CAP));
        assertTrue(spill.schema().fields().getFirst().nullable());
        ok(spill.add(ids(0, 3)));
        final var run = ok(spill.finish());
        assertTrue(run.schema().fields().getFirst().nullable());
        assertTrue(all(run).getFirst().schema().fields().getFirst().nullable());
        final var open = new Schema(List.of(Field.of("k", DataType.INT64)));
        assertSame(open, Spill.open(directory, open, new SpillBudget(CAP)).schema());
    }

    /**
     * A date, timestamp, time or decimal column held as integers reads back held so, with its values and nulls.
     */
    @Test
    void testAPrimitiveColumnRoundTripsPrimitive() {
        final var access = Internals.access();
        final var columns = List.of(
                access.primitives("date", DataType.DATE, new long[]{19_783L, 0L, -1L}, new byte[]{2}),
                access.primitives("ts", DataType.TIMESTAMP, new long[]{Long.MIN_VALUE + 1, 1L, Long.MAX_VALUE - 1},
                        null),
                access.primitives("time", DataType.TIME, new long[]{0L, 86_399_999_999L, 0L}, new byte[]{5}),
                access.primitives("m", DataType.DECIMAL, new long[]{-999_999_999_999_999_999L, 7L, 0L},
                        new byte[]{0}));
        final var schema = new Schema(List.of(Field.of("date", DataType.DATE), Field.of("ts", DataType.TIMESTAMP,
                false), Field.of("time", DataType.TIME), Field.decimal("m", 18, 3)));
        final var spill = Spill.open(directory, schema, new SpillBudget(CAP));
        ok(spill.add(new Batch(columns, schema, 3)));
        final var read = all(ok(spill.finish())).getFirst();
        for (var i = 0; i < columns.size(); i++) {
            final var back = read.columns().get(i);
            assertTrue(access.primitive(back), back.name());
            same(columns.get(i), back);
            assertArrayEquals((long[]) access.buffer(columns.get(i)), (long[]) access.buffer(back), back.name());
        }
    }

    @Test
    void testSupportedTypesRoundTrip() {
        // The supported types round-trip.
        final var schema = new Schema(List.of(Field.of("k", DataType.INT64, false),
                Field.of("v", DataType.STRING, false)));
        final var batch = new Batch(List.of(ok(IntegerColumn.of("k", DataType.INT64, List.of(1L, 2L, 3L), false)),
                ok(StringColumn.of("v", List.of("a", "b", "c"), false))), schema, 3);
        final var spill = Spill.open(directory, schema, new SpillBudget(CAP));
        ok(spill.add(batch));
        final var merged = ok(Batch.concat(all(ok(spill.finish())), schema));
        assertEquals(3, merged.rows());
        assertEquals(List.of(1L, 2L, 3L), merged.columns().getFirst().values());
        assertEquals(List.of("a", "b", "c"), merged.columns().get(1).values());
    }

    @Test
    void testABatchWithRowsAndNoColumnsRoundTrips() {
        final var schema = new Schema(List.of());
        final var spill = Spill.open(directory, schema, new SpillBudget(CAP));
        ok(spill.add(new Batch(List.of(), schema, 5)));
        final var back = all(ok(spill.finish()));
        assertEquals(1, back.size());
        assertEquals(5, back.getFirst().rows());
        assertEquals(0, back.getFirst().columns().size());
    }

    @Test
    void testManyBatchesReadBackInOrder() {
        final var spill = Spill.open(directory, ids(0, 1).schema(), new SpillBudget(CAP));
        for (var i = 0; i < 200; i++) {
            ok(spill.add(ids(i * 1000L, 1000)));
        }
        final var back = all(ok(spill.finish()));
        // Eight batches of 1,000 written together, the ninth past 8,192 rows starting the next.
        assertEquals(25, back.size());
        for (var i = 0; i < 25; i++) {
            assertEquals(8000, back.get(i).rows());
            assertEquals(i * 8000L, back.get(i).columns().getFirst().value(0));
            assertEquals(i * 8000L + 7999, back.get(i).columns().getFirst().value(7999));
        }
    }

    @Test
    void testBatchesAreReadLazily() throws IOException {
        final var spill = Spill.open(directory, ids(0, 1).schema(), new SpillBudget(CAP));
        // Past 1 MiB, so the run is read a batch at a time.
        for (var i = 0; i < 1100; i++) {
            ok(spill.add(ids(i * 1000L, 1000)));
        }
        final var run = ok(spill.finish());
        try (var reader = ok(run.read())) {
            assertEquals(0L, ok(reader.next()).orElseThrow().columns().getFirst().value(0));
            // Cut the file after its first batch: a reader that had read ahead would still give the second.
            try (var file = new RandomAccessFile(run.path().toFile(), "rw")) {
                file.setLength(file.length() / 100 + 10);
            }
            failsWith(reader.next(), Kind.CORRUPT);
        }
    }

    @Test
    void testATruncatedFileIsCorrupt() throws IOException {
        final var spill = Spill.open(directory, ids(0, 1).schema(), new SpillBudget(CAP));
        // Batches of 8,192 rows, each written alone.
        for (var i = 0; i < 3; i++) {
            ok(spill.add(ids(i * 8192L, 8192)));
        }
        final var run = ok(spill.finish());
        try (var file = new RandomAccessFile(run.path().toFile(), "rw")) {
            file.setLength(file.length() - 5);
        }
        try (var reader = ok(run.read())) {
            assertTrue(ok(reader.next()).isPresent());
            assertTrue(ok(reader.next()).isPresent());
            failsWith(reader.next(), Kind.CORRUPT, "Spill file \"" + run.path() + "\" is corrupt");
        }
        try (var file = new RandomAccessFile(run.path().toFile(), "rw")) {
            file.setLength(3);
        }
        try (var reader = ok(run.read())) {
            failsWith(reader.next(), Kind.CORRUPT, "it has no spill header");
        }
    }

    @Test
    void testADamagedFileIsCorrupt() throws IOException {
        final var spill = Spill.open(directory, ids(0, 1).schema(), new SpillBudget(CAP));
        ok(spill.add(ids(0, 10)));
        final var run = ok(spill.finish());
        final var bytes = Files.readAllBytes(run.path());
        // The column's kind, after the header, the frame's length, its rows and its column count.
        bytes[8 + 4 + 4 + 4] = 99;
        Files.write(run.path(), bytes);
        try (var reader = ok(run.read())) {
            failsWith(reader.next(), Kind.CORRUPT, "a column of unknown kind 99");
        }
    }

    @Test
    void testAFileCutAtABatchBoundaryIsCorrupt() throws IOException {
        final var spill = Spill.open(directory, ids(0, 1).schema(), new SpillBudget(CAP));
        // Batches of 8,192 rows, each written alone.
        for (var i = 0; i < 3; i++) {
            ok(spill.add(ids(i * 8192L, 8192)));
        }
        final var run = ok(spill.finish());
        // The header, then three frames of one size: cut after the second, where a frame would start.
        final var frame = (Files.size(run.path()) - 8) / 3;
        try (var file = new RandomAccessFile(run.path().toFile(), "rw")) {
            file.setLength(8 + 2 * frame);
        }
        try (var reader = ok(run.read())) {
            assertTrue(ok(reader.next()).isPresent());
            assertTrue(ok(reader.next()).isPresent());
            failsWith(reader.next(), Kind.CORRUPT, "it ends after " + (8 + 2 * frame) + " of the "
                    + (8 + 3 * frame) + " bytes written");
        }
    }

    @Test
    void testAFileRunningPastItsBytesIsCorrupt() throws IOException {
        final var spill = Spill.open(directory, ids(0, 1).schema(), new SpillBudget(CAP));
        ok(spill.add(ids(0, 10)));
        final var run = ok(spill.finish());
        final var bytes = Files.readAllBytes(run.path());
        // A second copy of the frame appended: a whole frame, read as rows without the run's length.
        final var longer = Arrays.copyOf(bytes, 2 * bytes.length - 8);
        System.arraycopy(bytes, 8, longer, bytes.length, bytes.length - 8);
        Files.write(run.path(), longer);
        try (var reader = ok(run.read())) {
            assertEquals(10, ok(reader.next()).orElseThrow().rows());
            failsWith(reader.next(), Kind.CORRUPT, "it runs " + (bytes.length - 8) + " bytes past the "
                    + bytes.length + " written");
        }
    }

    @Test
    void testABatchWhoseRowsDifferFromItsColumnsIsCorrupt() throws IOException {
        for (final var rows : List.of(4, 1000)) {
            final var spill = Spill.open(directory, ids(0, 1).schema(), new SpillBudget(CAP));
            ok(spill.add(ids(0, 10)));
            final var run = ok(spill.finish());
            final var bytes = Files.readAllBytes(run.path());
            // The frame's rows, after the header and the frame's length.
            ByteBuffer.wrap(bytes).putInt(12, rows);
            Files.write(run.path(), bytes);
            try (var reader = ok(run.read())) {
                failsWith(reader.next(), Kind.CORRUPT, "a batch of " + rows + " rows has a column of 10");
            }
            ok(run.delete());
        }
    }

    @Test
    void testARunKeepsItsBytesChargedWhileItsFileCannotBeDeleted() throws IOException {
        final var budget = new SpillBudget(CAP);
        final var folder = Files.createDirectories(directory.resolve("held"));
        final var spill = Spill.open(folder, ids(0, 1).schema(), budget);
        ok(spill.add(ids(0, 100)));
        final var run = ok(spill.finish());
        final var charged = budget.used();
        assertTrue(charged > 0);
        // A directory without write permission: its files cannot be removed.
        assertTrue(folder.toFile().setWritable(false));
        try {
            failsWith(run.delete(), Kind.IO, "Failed to delete spill file");
            assertTrue(Files.exists(run.path()));
            assertEquals(charged, budget.used());
        } finally {
            assertTrue(folder.toFile().setWritable(true));
        }
        ok(run.delete());
        assertFalse(Files.exists(run.path()));
        assertEquals(0, budget.used());
        ok(run.delete());
        assertEquals(0, budget.used());
    }

    @Test
    void testBatchesOfOtherColumnTypesReadBackUnderTheirOwnTypes() {
        // The spill's schema is the first batch's; each batch keeps the types it was written with.
        final var narrow = new Schema(List.of(Field.of("k", DataType.INT32, false)));
        final var spill = Spill.open(directory, narrow, new SpillBudget(CAP));
        ok(spill.add(new Batch(List.of(ok(IntegerColumn.of("k", DataType.INT32, List.of(1L, 2L), false))), narrow,
                2)));
        ok(spill.add(ids(5, 2)));
        final var run = ok(spill.finish());
        final var batches = all(run);
        assertEquals(List.of(DataType.INT32, DataType.INT64), batches.stream()
                .map(batch -> batch.columns().getFirst().type()).toList());
        assertEquals(List.of(1L, 2L, 5L, 6L), batches.stream().flatMap(batch -> batch.columns().getFirst().values()
                .stream()).toList());
    }

    @Test
    void testSmallBatchesAreWrittenTogetherWithinTheBounds() {
        // A router's pieces: 100 batches of 10 rows, then 9,000 rows past the 8,192-row bound.
        final var spill = Spill.open(directory, ids(0, 1).schema(), new SpillBudget(CAP));
        for (var i = 0; i < 100; i++) {
            ok(spill.add(ids(i * 10L, 10)));
        }
        ok(spill.add(ids(1000, 9000)));
        final var batches = all(ok(spill.finish()));
        // The pieces together, then the large batch in slices of at most 8,192 rows.
        assertEquals(List.of(1000, 8192, 808), batches.stream().map(Batch::rows).toList());
        assertEquals(LongStream.range(0, 10_000).boxed().toList(), batches.stream()
                .flatMap(batch -> batch.columns().getFirst().values().stream()).toList());
    }

    @Test
    void testARunOfAtMost1MiBIsReadInOneRead() throws IOException {
        final var spill = Spill.open(directory, ids(0, 1).schema(), new SpillBudget(CAP));
        for (var i = 0; i < 3; i++) {
            ok(spill.add(ids(i * 8192L, 8192)));
        }
        final var run = ok(spill.finish());
        final var rows = new ArrayList<Long>();
        try (var reader = ok(run.read())) {
            rows.addAll((List<Long>) (List<?>) ok(reader.next()).orElseThrow().columns().getFirst().values());
            // Cut the file after its first batch: a reader that read the run whole still gives the rest.
            try (var file = new RandomAccessFile(run.path().toFile(), "rw")) {
                file.setLength(10);
            }
            for (var batch = ok(reader.next()); batch.isPresent(); batch = ok(reader.next())) {
                rows.addAll((List<Long>) (List<?>) batch.get().columns().getFirst().values());
            }
        }
        assertEquals(LongStream.range(0, 3 * 8192).boxed().toList(), rows);
    }

    @Test
    void testAFileIsDeletedOnClose() throws IOException {
        final var budget = new SpillBudget(CAP);
        final var spill = Spill.open(directory, ids(0, 1).schema(), budget);
        ok(spill.add(ids(0, 100)));
        assertTrue(Files.exists(spill.path()));
        assertTrue(budget.used() > 0);
        spill.close();
        assertFalse(Files.exists(spill.path()));
        assertEquals(0, budget.used());
        spill.close();
    }

    @Test
    void testAFileIsDeletedAfterAFailure() throws IOException {
        final var budget = new SpillBudget(2000);
        final var spill = Spill.open(directory, ids(0, 1).schema(), budget);
        ok(spill.add(ids(0, 100)));
        assertTrue(Files.exists(spill.path()));
        failsWith(spill.add(ids(100, 200)), Kind.LIMIT, "spill exceeded maxSpillBytes=2000");
        assertFalse(Files.exists(spill.path()));
        assertEquals(List.of(), files(directory));
        assertEquals(0, budget.used());
    }

    @Test
    void testAValueTheCodecCannotHoldIsUnsupported() throws IOException {
        final var budget = new SpillBudget(CAP);
        final var schema = new Schema(List.of(Field.of("o", DataType.STRING)));
        final var spill = Spill.open(directory, schema, budget);
        final var batch = new Batch(List.of(ok(ListColumn.of("o", DataType.STRING, List.of(new Object())))),
                schema, 1);
        // Held, then encoded when written, at the finish.
        ok(spill.add(batch));
        failsWith(Malformed.caught(spill::finish), Kind.UNSUPPORTED, "A spilled column cannot hold a value of type "
                + "java.lang.Object");
        assertEquals(List.of(), files(directory));
        assertEquals(0, budget.used());
    }

    @Test
    void testTheBudgetFollowsTheBytesOnDisk() throws IOException {
        final var budget = new SpillBudget(CAP);
        final var spill = Spill.open(directory, ids(0, 1).schema(), budget);
        ok(spill.add(ids(0, 100)));
        ok(spill.add(ids(100, 100)));
        final var run = ok(spill.finish());
        assertEquals(Files.size(run.path()), budget.used());
        ok(run.delete());
        assertFalse(Files.exists(run.path()));
        assertEquals(0, budget.used());
        ok(run.delete());
        assertEquals(0, budget.used());
    }

    @Test
    void testAFinalizedRunLargerThanItsBudgetIsDeletedAndRefunded() throws IOException {
        // A one-row file is mostly its header and framing, so it is larger than the batch's in-memory size; the
        // budget leaves no room for the difference. A batch held is encoded when it is written, here at the finish.
        final var batch = ids(1, 1);
        final var budget = new SpillBudget(batch.memory());
        final var spill = Spill.open(directory, batch.schema(), budget);
        ok(spill.add(batch));
        failsWith(Malformed.caught(spill::finish), Kind.LIMIT);
        assertFalse(Files.exists(spill.path()));
        assertEquals(0, budget.used());
    }

    @Test
    void testASpillWithNoRowsLeavesNoFile() throws IOException {
        final var budget = new SpillBudget(CAP);
        final var spill = Spill.open(directory, ids(0, 1).schema(), budget);
        ok(spill.add(ids(0, 0)));
        final var run = ok(spill.finish());
        assertFalse(run.stored());
        assertEquals(List.of(), files(directory));
        assertEquals(List.of(), all(run));
        assertEquals(0, budget.used());
    }

    @Test
    void testAFinalizedSpillRunWhoseFileVanishedFailsLoudNotEmpty() {
        final var path = directory.resolve("libbigdata-missing-spill-x.columns");
        final var run = new Run(path, new Schema(List.of(Field.of("v", DataType.INT64))), true,
                new SpillBudget(CAP), 0, Spill.CODEC);
        failsWith(run.read(), Kind.IO, "Spill run \"" + path + "\" was finalized but its file is missing; it was "
                + "deleted after finalization (results would be silently wrong). Use a per-session spill directory.");
    }

    @Test
    void testALegitimatelyEmptyRunNoFileReadsAsEmpty() {
        final var run = new Run(directory.resolve("whatever"), new Schema(List.of(Field.of("v", DataType.INT64))),
                false, new SpillBudget(CAP), 0, Spill.CODEC);
        assertEquals(List.of(), all(run));
    }
}
