package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaLog.Metadata;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.sql.SQLInvariantEvaluator;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.ids;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.format.delta.PropertyTests.invariant;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.WriterTests.actions;
import static com.libdbm.bigdata.format.delta.WriterTests.only;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The streamed write, {@code DeltaWriter.write(storage, root, schema, batches)}: a stream
 * equal to the whole-table write, partitioned and not; an Err or an exception mid-stream, or a failure after a file is
 * closed, leaving no file; a batch of another schema; the invariants checked per batch, a table declaring them refused
 * before any row without an evaluator, and the invariants changed between the start and the commit; the partition cap
 * mid-stream.
 */
@Timeout(60)
class StreamWriteTests {

    private static final Schema ZONED = new Schema(List.of(Field.of("id", DataType.INT64, false),
            Field.of("zone", DataType.STRING, true), Field.of("t", DataType.TIME, true)));

    private static final String POSITIVE = "{\"expression\":{\"expression\":\"id > 0\"}}";

    @TempDir
    Path directory;

    /**
     * {@code count} rows from {@code from}: an {@code id}, one of three zones (or null) and a {@code TIME}.
     */
    private static Table zoned(final int from, final int count) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = from; i < from + count; i++) {
            rows.add(row("id", (long) i, "zone", i % 4 == 3 ? null : "z" + i % 4, "t",
                    Duration.ofSeconds(i)));
        }
        return table(ZONED, rows);
    }

    /**
     * {@code table} cut into batches of at most {@code size} rows.
     */
    private static Stream<Result<Table, ErrorDetails>> batches(final Table table, final int size) {
        return IntStream.iterate(0, start -> start < table.size(), start -> start + size)
                .mapToObj(start -> Result.ok(table.slice(start, Math.min(start + size, table.size()))));
    }

    private static DeltaWriter writer(final List<String> partitions) {
        return new DeltaWriter(DeltaOptions.builder().partitions(partitions).parquet(ParquetOptions.builder()
                .rows(4).build()).build());
    }

    private static List<Map<String, Object>> sorted(final Table table) {
        final var rows = new ArrayList<>(table.rows());
        rows.sort(Comparator.comparing(row -> (Long) row.get("id")));
        return rows;
    }

    /**
     * Each {@code add} of version 0, its partition values to its stats.
     */
    private static Map<Object, Object> stats(final Path table) throws IOException {
        final var out = new HashMap<Object, Object>();
        for (final var action : actions(table, 0)) {
            if (action.get("add") instanceof Map<?, ?> add) {
                out.put(add.get("partitionValues"), add.get("stats"));
            }
        }
        return out;
    }

    private Path path() {
        return directory.resolve("tbl");
    }

    private long parquets(final Path table) throws IOException {
        if (!Files.exists(table)) {
            return 0;
        }
        try (var files = Files.walk(table)) {
            return files.filter(file -> file.toString().endsWith(".parquet")).count();
        }
    }

    private List<Long> versions() {
        return ok(new DeltaLog(LOCAL, location(path())).versions());
    }

    private void equal(final List<String> partitions) throws IOException {
        final var whole = directory.resolve("whole");
        final var table = zoned(0, 30);
        assertEquals(0L, ok(writer(partitions).write(LOCAL, location(whole), table)));
        assertEquals(0L, ok(writer(partitions).write(LOCAL, location(path()), ZONED, batches(table, 7))));
        assertEquals(sorted(read(whole, null)), sorted(read(path(), null)));
        assertEquals(stats(whole), stats(path()));
        assertEquals(parquets(whole), parquets(path()));
        assertEquals(ok(new DeltaReader(DeltaOptions.defaults()).schema(LOCAL, location(whole))),
                ok(new DeltaReader(DeltaOptions.defaults()).schema(LOCAL, location(path()))));
    }

    @Test
    void testAStreamEqualsTheWholeTableWrite() throws IOException {
        equal(List.of());
    }

    @Test
    void testAPartitionedStreamEqualsTheWholeTableWrite() throws IOException {
        equal(List.of("zone"));
        assertEquals(4, parquets(path()));
    }

    @Test
    void testAnAppendAndAnOverwriteStream() {
        ok(writer(List.of()).write(LOCAL, location(path()), ZONED, batches(zoned(0, 5), 2)));
        assertEquals(1L, ok(writer(List.of()).write(LOCAL, location(path()), ZONED, batches(zoned(5, 5), 2))));
        assertEquals(10, read(path(), null).size());
        final var overwrite = new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.OVERWRITE).build());
        assertEquals(2L, ok(overwrite.write(LOCAL, location(path()), ZONED, batches(zoned(20, 3), 2))));
        assertEquals(List.of(20L, 21L, 22L), ids(read(path(), null)));
        // An empty stream commits no data file: the overwrite leaves the table empty.
        assertEquals(3L, ok(overwrite.write(LOCAL, location(path()), ZONED, Stream.empty())));
        assertEquals(0, read(path(), null).size());
    }

    @Test
    void testAnErrMidStreamLeavesNoFile() throws IOException {
        final var closed = new AtomicBoolean();
        final var failing = Stream.concat(batches(zoned(0, 20), 3), Stream.of(Result.<Table>fail(Kind.IO,
                "the source failed"))).onClose(() -> closed.set(true));
        failsWith(writer(List.of("zone")).write(LOCAL, location(path()), ZONED, failing), Kind.IO,
                "the source failed");
        assertTrue(closed.get());
        assertEquals(0, parquets(path()));
        assertFalse(Files.exists(path().resolve("_delta_log")));
    }

    @Test
    void testAnExceptionMidStreamLeavesNoFile() throws IOException {
        ok(writer(List.of("zone")).write(LOCAL, location(path()), ZONED, batches(zoned(0, 4), 4)));
        final var throwing = Stream.concat(batches(zoned(10, 20), 3), Stream.<Result<Table, ErrorDetails>>generate(
                () -> {
                    throw new IllegalStateException("the source broke");
                }).limit(1));
        assertThrows(IllegalStateException.class, () -> writer(List.of("zone")).write(LOCAL, location(path()),
                ZONED, throwing));
        assertEquals(4, parquets(path()));
        assertEquals(List.of(0L), versions());
    }

    @Test
    void testAFailureAfterAFileIsClosedRemovesItAndTheRest() {
        // The second file's stat fails after the first file is closed and published: both go.
        final var root = Location.parse("mem://test/table").value();
        final var stats = new AtomicInteger();
        final Fault fault = (operation, location) -> operation == Fault.Operation.STAT
                && location.name().endsWith(".parquet") && stats.incrementAndGet() == 2
                        ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "injected"), false))
                        : Optional.empty();
        final var storage = new MemoryStorage(fault);
        failsWith(writer(List.of("zone")).write(storage, root, ZONED, batches(zoned(0, 8), 3)), Kind.IO,
                "injected");
        try (var entries = storage.list(root)) {
            assertEquals(List.of(), entries.map(Result::value).toList());
        }
    }

    @Test
    void testABatchOfAnotherSchemaIsASchemaError() throws IOException {
        final var other = Stream.concat(batches(zoned(0, 4), 2), Stream.of(Result.<Table, ErrorDetails>ok(only(9))));
        failsWith(writer(List.of()).write(LOCAL, location(path()), ZONED, other), Kind.SCHEMA, "A Delta write "
                + "batch's schema does not match the schema of the write");
        assertEquals(0, parquets(path()));
    }

    @Test
    void testAViolatingBatchLateInTheStream() throws IOException {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), only(1, 2)));
        invariant(path(), false, POSITIVE);
        final var writer = new DeltaWriter(DeltaOptions.builder().invariants(new SQLInvariantEvaluator()).build());
        final var schema = only().schema();
        failsWith(writer.write(LOCAL, location(path()), schema, Stream.of(Result.ok(only(3, 4)), Result.ok(only(5)),
                Result.ok(only(6, -1, 0)))), Kind.INVALID, "Delta invariant violated on " + location(path())
                        + ": 2 row(s) fail \"id > 0\" (declared by column \"id\"): no data was committed");
        assertEquals(1, parquets(path()));
        assertEquals(List.of(0L), versions());
        assertEquals(1L, ok(writer.write(LOCAL, location(path()), schema, Stream.of(Result.ok(only(3, 4)),
                Result.ok(only(5))))));
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L), ids(read(path(), null)));
    }

    @Test
    void testATableDeclaringInvariantsIsRefusedBeforeAnyRowWithoutAnEvaluator() throws IOException {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), only(1, 2)));
        invariant(path(), false, POSITIVE);
        final var read = new AtomicBoolean();
        failsWith(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), only().schema(),
                Stream.of(only(3)).map(batch -> {
                    read.set(true);
                    return Result.ok(batch);
                })), Kind.UNSUPPORTED, "column(s) id declare delta.invariants");
        assertFalse(read.get());
    }

    /**
     * A stream of {@code only(4)} then {@code only(5)} that commits {@code concurrent} to the log between them.
     */
    private Stream<Result<Table, ErrorDetails>> racing(final Runnable concurrent) {
        return Stream.of(4L, 5L).map(id -> {
            if (id == 5L) {
                concurrent.run();
            }
            return Result.ok(only(id));
        });
    }

    @Test
    void testTheInvariantsChangedBetweenTheStartAndTheCommit() throws IOException {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), only(1, 2)));
        invariant(path(), false, POSITIVE);
        final var log = new DeltaLog(LOCAL, location(path()));
        final var metadata = ok(log.snapshot(null, null)).metadata();
        final var stricter = new Schema(List.of(Field.of("id", DataType.INT64, false).withMetadata(Map.of(
                "delta.invariants", "{\"expression\":{\"expression\":\"id > 3\"}}"))));
        final var writer = new DeltaWriter(DeltaOptions.builder().invariants(new SQLInvariantEvaluator()).build());
        failsWith(writer.write(LOCAL, location(path()), only().schema(), racing(() -> ok(log.commit(1, List.of(
                new Metadata(metadata.id(), null, Schemas.toJSON(stricter), List.of(), Map.of(), 0L)))))),
                Kind.CONFLICT, "Delta write aborted on " + location(path()) + ": a concurrent commit changed the "
                        + "table's invariants since this write checked its rows (retry the write)");
        assertEquals(List.of(0L, 1L), versions());
        assertEquals(1, parquets(path()));
        // A concurrent commit leaving the invariants as they were does not abort the write.
        assertEquals(3L, ok(writer.write(LOCAL, location(path()), only().schema(), racing(() -> ok(
                new DeltaWriter(DeltaOptions.builder().invariants(new SQLInvariantEvaluator()).build())
                        .write(LOCAL, location(path()), only(9)))))));
        assertEquals(List.of(1L, 2L, 4L, 5L, 9L), ids(read(path(), null)));
    }

    @Test
    void testThePartitionCapMidStream() throws IOException {
        final var capped = new DeltaWriter(DeltaOptions.builder().partitions(List.of("zone")).maxPartitions(3)
                .build());
        // Three zones and the null partition: the fourth opens in the second batch.
        failsWith(capped.write(LOCAL, location(path()), ZONED, batches(zoned(0, 8), 3)), Kind.LIMIT, "this change "
                + "would write rows to more than 3 partitions of " + location(path()) + "; a high-cardinality "
                + "partition column produces many tiny files");
        assertEquals(0, parquets(path()));
        assertEquals(0L, ok(capped.write(LOCAL, location(path()), ZONED, batches(zoned(0, 3), 1))));
        assertEquals(3, parquets(path()));
    }
}
