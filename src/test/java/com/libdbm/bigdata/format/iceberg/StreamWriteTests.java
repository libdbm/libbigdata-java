package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.iceberg.internal.Manifests;
import com.libdbm.bigdata.format.iceberg.internal.Plan.DataFile;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Summary;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The streamed write, {@code IcebergWriter.write(storage, root, schema, batches)}: a stream equal to the whole-table
 * write in rows, manifests and statistics, partitioned and not; an append and an overwrite stream, and an empty one; an
 * Err or an exception mid-stream, or a failure after a file is closed, leaving no file (nor, on local storage, a temp
 * file), and a file the cleanup cannot remove reported; a batch of another schema, and an append of another schema
 * refused before any row; a NULL into a required column late in the stream, and the required columns changed between
 * the start and the commit; the partition cap mid-stream; narrow integers widened.
 */
@Timeout(60)
class StreamWriteTests {

    private static final Schema ZONED = new Schema(List.of(Field.of("id", DataType.INT64, false),
            Field.of("zone", DataType.STRING, true), Field.of("amount", DataType.FLOAT64, true)));
    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();
    private static final IcebergReader READER = new IcebergReader(DEFAULTS);
    private static final AvroOptions AVRO = AvroOptions.defaults();
    private static final Schema NULLABLE = new Schema(List.of(Field.of("id", DataType.INT64, true)));
    private MemoryStorage storage;
    private Location root;

    /**
     * {@code count} rows from {@code from}: an {@code id}, one of three zones or null, and an amount (NaN, null).
     */
    private static Table zoned(final int from, final int count) {
        final var ids = new ArrayList<Long>();
        final var zones = new ArrayList<String>();
        final var amounts = new ArrayList<Double>();
        for (var i = from; i < from + count; i++) {
            ids.add((long) i);
            zones.add(i % 4 == 3 ? null : "z" + i % 4);
            amounts.add(i % 5 == 4 ? null : i % 5 == 2 ? Double.NaN : i * 1.5);
        }
        return table(ZONED.fields(), List.of(ids, zones, amounts));
    }

    /**
     * {@code table} cut into batches of at most {@code size} rows.
     */
    private static Stream<Result<Table, ErrorDetails>> batches(final Table table, final int size) {
        return IntStream.iterate(0, start -> start < table.size(), start -> start + size)
                .mapToObj(start -> Result.ok(table.slice(start, Math.min(start + size, table.size()))));
    }

    private static IcebergWriter writer(final List<String> partitions) {
        return new IcebergWriter(DEFAULTS.toBuilder().partitions(partitions).parquet(ParquetOptions.builder().rows(4)
                .build()).build());
    }

    private static List<Map<String, Object>> rows(final Storage storage, final Location root) {
        final var rows = new ArrayList<>(ok(READER.read(storage, root, ScanOptions.defaults())).rows());
        rows.sort(Comparator.comparing(row -> (Long) row.get("id")));
        return rows;
    }

    /**
     * The data files of the current snapshot's manifests, as comparable text, in the order listed.
     */
    private static List<String> files(final Storage storage, final Location root) {
        final var json = ok(READER.metadata(storage, root)).json();
        final var snapshot = ((List<?>) json.get("snapshots")).stream().map(item -> (Map<?, ?>) item)
                .filter(item -> item.get("snapshot-id").equals(json.get("current-snapshot-id"))).findFirst()
                .orElseThrow();
        final var out = new ArrayList<String>();
        try (var manifests = Manifests.list(storage, Location.parse((String) snapshot.get("manifest-list")).value(),
                AVRO)) {
            for (final var manifest : manifests.toList()) {
                out.add("spec " + manifest.spec() + " added " + manifest.added() + " rows " + manifest.rows()
                        + " partitions " + summaries(manifest.partitions()));
                try (var entries = Manifests.entries(storage, Location.parse(manifest.path()).value(), AVRO,
                        manifest.sequence())) {
                    entries.forEach(entry -> out.add(entry.status() + " " + text(entry.file())));
                }
            }
        }
        return out;
    }

    private static String summaries(final List<Summary> summaries) {
        return summaries == null ? "none" : summaries.stream().map(summary -> summary.nulls() + "/" + summary.nans()
                + "/" + hex(summary.lower()) + "/" + hex(summary.upper())).toList().toString();
    }

    private static String text(final DataFile file) {
        return file.partition() + " " + file.records() + " " + file.values() + " " + file.nulls() + " "
                + file.nans() + " " + bounds(file.lower()) + " " + bounds(file.upper());
    }

    private static String bounds(final Map<Integer, byte[]> bounds) {
        final var out = new LinkedHashMap<Integer, String>();
        if (bounds != null) {
            bounds.forEach((id, bytes) -> out.put(id, hex(bytes)));
        }
        return out.toString();
    }

    private static String hex(final byte[] bytes) {
        return bytes == null ? "null" : HexFormat.of().formatHex(bytes);
    }

    /**
     * One-column batches of {@code ids} under a nullable {@code id}.
     */
    private static Result<Table, ErrorDetails> only(final Long... ids) {
        return Result.ok(table(List.of(Field.of("id", DataType.INT64, true)), List.of(Arrays.asList(ids))));
    }

    /**
     * A stream of {@code only(4)} then {@code only(5)} that runs {@code concurrent} between them.
     */
    private static Stream<Result<Table, ErrorDetails>> racing(final Runnable concurrent) {
        return Stream.of(4L, 5L).map(id -> {
            if (id == 5L) {
                concurrent.run();
            }
            return only(id);
        });
    }

    @BeforeEach
    void setup() {
        storage = new MemoryStorage();
        root = Location.parse("mem://test/t").value();
    }

    private List<Long> ids() {
        return rows(storage, root).stream().map(row -> (Long) row.get("id")).toList();
    }

    private long parquets() {
        try (var entries = storage.list(root, true)) {
            return entries.map(Result::value).filter(entry -> entry.location().name().endsWith(".parquet")).count();
        }
    }

    private void equal(final List<String> partitions) {
        final var whole = Location.parse("mem://test/whole").value();
        final var table = zoned(0, 30);
        assertEquals(0L, ok(writer(partitions).write(storage, whole, table)));
        assertEquals(0L, ok(writer(partitions).write(storage, root, ZONED, batches(table, 7))));
        assertEquals(rows(storage, whole), rows(storage, root));
        assertEquals(files(storage, whole), files(storage, root));
        assertEquals(ok(READER.metadata(storage, whole)).json().get("schemas"),
                ok(READER.metadata(storage, root)).json().get("schemas"));
        assertEquals(ok(READER.metadata(storage, whole)).json().get("partition-specs"),
                ok(READER.metadata(storage, root)).json().get("partition-specs"));
    }

    @Test
    void testAStreamEqualsTheWholeTableWrite() {
        equal(List.of());
        assertEquals(1, parquets());
    }

    @Test
    void testAPartitionedStreamEqualsTheWholeTableWrite() {
        equal(List.of("zone"));
        assertEquals(4, parquets());
    }

    @Test
    void testAnAppendAndAnOverwriteStream() {
        ok(writer(List.of("zone")).write(storage, root, ZONED, batches(zoned(0, 5), 2)));
        // An append without partitions writes under the table's spec.
        assertEquals(1L, ok(writer(List.of()).write(storage, root, ZONED, batches(zoned(5, 5), 2))));
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L), ids());
        assertEquals(8, parquets());
        final var overwrite = new IcebergWriter(DEFAULTS.toBuilder().mode(IcebergWriteMode.OVERWRITE).build());
        assertEquals(2L, ok(overwrite.write(storage, root, ZONED, batches(zoned(20, 3), 2))));
        assertEquals(List.of(20L, 21L, 22L), ids());
    }

    @Test
    void testAnEmptyStreamCommitsNoDataFile() {
        ok(writer(List.of()).write(storage, root, ZONED, batches(zoned(0, 3), 2)));
        final var overwrite = new IcebergWriter(DEFAULTS.toBuilder().mode(IcebergWriteMode.OVERWRITE).build());
        assertEquals(1L, ok(overwrite.write(storage, root, ZONED, Stream.of(Result.ok(zoned(0, 0))))));
        assertEquals(List.of(), ids());
        assertEquals(List.of("spec 0 added 0 rows 0 partitions none"), files(storage, root));
        assertEquals(1, parquets());
        // A new table from an empty stream has the schema and no rows.
        final var fresh = Location.parse("mem://test/fresh").value();
        assertEquals(0L, ok(writer(List.of()).write(storage, fresh, ZONED, Stream.empty())));
        assertEquals(List.of("id", "zone", "amount"), ok(READER.schema(storage, fresh)).names());
        assertEquals(List.of(), rows(storage, fresh));
    }

    @Test
    void testAnErrMidStreamLeavesNoFile() {
        final var closed = new AtomicBoolean();
        final var failing = Stream.concat(batches(zoned(0, 20), 3), Stream.of(Result.<Table>fail(Kind.IO,
                "the source failed"))).onClose(() -> closed.set(true));
        failsWith(writer(List.of("zone")).write(storage, root, ZONED, failing), Kind.IO, "the source failed");
        assertTrue(closed.get());
        try (var entries = storage.list(root, true)) {
            assertEquals(List.of(), entries.map(Result::value).toList());
        }
    }

    @Test
    void testAnErrMidStreamLeavesNoFileOnLocalStorage(@TempDir final Path directory) throws IOException {
        // Local storage stages each open file as a temp sibling, which only the sink's abort removes.
        final var local = Location.file(directory.resolve("t").toString());
        final var failing = Stream.concat(batches(zoned(0, 20), 3), Stream.of(Result.<Table>fail(Kind.IO,
                "the source failed")));
        failsWith(writer(List.of("zone")).write(new LocalStorage(), local, ZONED, failing), Kind.IO,
                "the source failed");
        try (var files = Files.walk(directory)) {
            assertEquals(List.of(), files.filter(Files::isRegularFile).toList());
        }
    }

    @Test
    void testAnExceptionMidStreamLeavesNoFile() {
        ok(writer(List.of("zone")).write(storage, root, ZONED, batches(zoned(0, 4), 4)));
        final var thrown = new IllegalStateException("the source broke");
        final var throwing = Stream.concat(batches(zoned(10, 20), 3), Stream.<Result<Table, ErrorDetails>>generate(
                () -> {
                    throw thrown;
                }).limit(1));
        assertSame(thrown, assertThrows(IllegalStateException.class, () -> writer(List.of("zone")).write(storage,
                root, ZONED, throwing)));
        assertEquals(4, parquets());
        assertEquals(0L, ok(READER.metadata(storage, root)).version());
    }

    @Test
    void testAFailureAfterAFileIsClosedRemovesItAndTheRest() {
        // The second file's stat fails after the first file is closed and published: both go.
        final var stats = new AtomicInteger();
        final Fault fault = (operation, location) -> operation == Fault.Operation.STAT
                && location.name().endsWith(".parquet") && stats.incrementAndGet() == 2
                        ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "injected"), false))
                        : Optional.empty();
        storage = new MemoryStorage(fault);
        failsWith(writer(List.of("zone")).write(storage, root, ZONED, batches(zoned(0, 8), 3)), Kind.IO,
                "injected");
        try (var entries = storage.list(root, true)) {
            assertEquals(List.of(), entries.map(Result::value).toList());
        }
    }

    @Test
    void testAFileTheCleanupCannotRemoveIsReported() {
        // Unlike Delta's best-effort cleanup, Iceberg's reports the file it could not remove, caused by the failure.
        final Fault fault = (operation, location) -> operation == Fault.Operation.DELETE
                ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "delete refused"), false))
                : Optional.empty();
        storage = new MemoryStorage(fault);
        final var failing = Stream.concat(batches(zoned(0, 4), 2), Stream.of(Result.<Table>fail(Kind.INVALID,
                "bad batch")));
        final var error = failsWith(writer(List.of()).write(storage, root, ZONED, failing), Kind.IO,
                "Iceberg commit failed (invalid: bad batch); additionally, cleanup could not remove staged files: ");
        assertEquals(Kind.INVALID, ((ErrorDetails) error.cause()).kind());
        assertTrue(error.message().contains(".parquet (io: delete refused)"), error.message());
    }

    @Test
    void testABatchOfAnotherSchemaIsASchemaError() {
        final var other = table(List.of(Field.of("id", DataType.INT64, false)), List.of(List.of(9L)));
        failsWith(writer(List.of()).write(storage, root, ZONED, Stream.concat(batches(zoned(0, 4), 2),
                Stream.of(Result.ok(other)))), Kind.SCHEMA, "An Iceberg write batch's schema does not match the "
                        + "schema of the write");
        assertEquals(0, parquets());
    }

    @Test
    void testAnAppendOfAnotherSchemaIsRefusedBeforeAnyRow() {
        ok(writer(List.of()).write(storage, root, ZONED, batches(zoned(0, 2), 2)));
        final var read = new AtomicBoolean();
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false)));
        failsWith(writer(List.of()).write(storage, root, schema, Stream.of(table(schema.fields(), List.of(List.of(
                1L)))).map(batch -> {
                    read.set(true);
                    return Result.ok(batch);
                })), Kind.SCHEMA, "Iceberg append schema mismatch on " + root);
        assertFalse(read.get());
    }

    @Test
    void testANullIntoARequiredColumnLateInTheStream() {
        // The table declares id required; the stream's schema allows NULL, the rows deciding.
        ok(new IcebergWriter(DEFAULTS).write(storage, root, table(List.of(Field.of("id", DataType.INT64, false)),
                List.of(List.of(1L, 2L)))));
        failsWith(new IcebergWriter(DEFAULTS).write(storage, root, NULLABLE, Stream.of(only(3L, 4L), only(5L),
                only(6L, null, 7L))), Kind.INVALID, "Iceberg NOT NULL constraint violated on " + root + ": 1 row(s) "
                        + "hold a null in required column \"id\": no data was committed");
        assertEquals(1, parquets());
        assertEquals(1L, ok(new IcebergWriter(DEFAULTS).write(storage, root, NULLABLE, Stream.of(only(3L, 4L),
                only(5L)))));
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L), ids());
    }

    @Test
    void testTheRequiredColumnsChangedBetweenTheStartAndTheCommit() {
        ok(new IcebergWriter(DEFAULTS).write(storage, root, ok(only(1L, 2L))));
        final var overwrite = new IcebergWriter(DEFAULTS.toBuilder().mode(IcebergWriteMode.OVERWRITE).build());
        final var required = table(List.of(Field.of("id", DataType.INT64, false)), List.of(List.of(1L, 2L)));
        // The same structure, so the append's schema check passes, but id is now required: rows checked against
        // the nullable column may hold a NULL.
        failsWith(new IcebergWriter(DEFAULTS).write(storage, root, NULLABLE, racing(() -> ok(overwrite.write(storage,
                root, required)))), Kind.CONFLICT, "Iceberg write aborted on " + root + ": a concurrent commit "
                        + "changed the table's required columns since this write checked its rows (retry the write)");
        assertEquals(1L, ok(READER.metadata(storage, root)).version());
        assertEquals(2, parquets());
        // A concurrent commit leaving the required columns as they were does not abort the write.
        assertEquals(3L, ok(new IcebergWriter(DEFAULTS).write(storage, root, NULLABLE, racing(() -> ok(
                new IcebergWriter(DEFAULTS).write(storage, root, ok(only(9L))))))));
        assertEquals(List.of(1L, 2L, 4L, 5L, 9L), ids());
    }

    @Test
    void testThePartitionCapMidStream() {
        final var capped = new IcebergWriter(DEFAULTS.toBuilder().partitions(List.of("zone")).maxPartitions(3)
                .build());
        // Three zones and the null partition: the fourth opens in the second batch.
        failsWith(capped.write(storage, root, ZONED, batches(zoned(0, 8), 3)), Kind.LIMIT, "this change would write "
                + "rows to more than 3 partitions of " + root + "; a high-cardinality partition column produces many "
                + "tiny files");
        assertEquals(0, parquets());
        assertEquals(0L, ok(capped.write(storage, root, ZONED, batches(zoned(0, 3), 1))));
        assertEquals(3, parquets());
    }

    @Test
    void testNarrowIntegersAreWidened() {
        final var narrow = new Schema(List.of(Field.of("small", DataType.INT8, true), Field.of("short",
                DataType.INT16, true)));
        final var batch = table(narrow.fields(), List.of(List.of((byte) 1, (byte) 2), List.of((short) 3,
                (short) 4)));
        ok(writer(List.of()).write(storage, root, narrow, Stream.of(Result.ok(batch), Result.ok(batch))));
        assertEquals(List.of(DataType.INT32, DataType.INT32), ok(READER.schema(storage, root)).fields().stream()
                .map(Field::type).toList());
        assertEquals(4, ok(READER.read(storage, root, ScanOptions.defaults())).size());
    }
}
