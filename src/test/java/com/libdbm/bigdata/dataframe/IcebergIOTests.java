package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.iceberg.IcebergBackend;
import com.libdbm.bigdata.format.iceberg.IcebergCatalog;
import com.libdbm.bigdata.format.iceberg.IcebergMetadata;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergReader;
import com.libdbm.bigdata.format.iceberg.IcebergWriteMode;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.physical.PhysicalFileScan;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.dataframe.DataFrameTests.row;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The Iceberg entry points of the DataFrame: the read, write and {@code batches} overloads taking
 * {@link IcebergOptions}, and partitioning on the write. The write streams the frame through
 * {@link IcebergWriter}'s streamed write, so the materialization caps do not bound it; the parity and api tests are
 * in {@link ParityTests} and {@link IOTests}.
 */
@Timeout(60)
class IcebergIOTests {

    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();
    private final LocalStorage local = new LocalStorage();
    @TempDir
    Path directory;

    /**
     * {@code count} rows of {@code id} from 0 and a text {@code name} n&lt;id&gt;.
     */
    private static Table rows(final int count) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < count; i++) {
            rows.add(row("id", (long) i, "name", "n" + i));
        }
        return ok(Table.rows("t", rows, new Schema(List.of(Field.of("id", DataType.INT64, false),
                Field.of("name", DataType.STRING)))));
    }

    private static List<Object> ids(final Table table) {
        final var ids = new ArrayList<>(table.column("id").value().orElseThrow().values());
        ids.sort(null);
        return ids;
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    private List<Object> table(final Location location) {
        return ids(ok(new IcebergReader(DEFAULTS).read(local, location, ScanOptions.defaults())));
    }

    /**
     * The current metadata of the table at {@code location}.
     */
    private IcebergMetadata metadata(final Location location) {
        return ok(IcebergCatalog.filesystem().current(local, location, false)).orElseThrow();
    }

    // The write streams, so a result past the caps commits whole.
    @Test
    void testLakeWritesTakeTheMaterializationCaps() {
        final var frame = DataFrame.of(rows(2));
        failsWith(frame.execute(ScanOptions.builder().maxRows(1L).build(), EngineOptions.defaults()), Kind.LIMIT);
        assertEquals(0L, ok(frame.write(at("iceberg"), DEFAULTS)));
        assertEquals(List.of(0L, 1L), table(at("iceberg")));
    }

    // Added: the read

    @Test
    void testTheReadIsLazyAndReadsTheFilesAtTheTerminal() throws IOException {
        ok(DataFrame.of(rows(10)).write(at("iceberg"), DEFAULTS));
        final var frame = ok(DataFrame.read(at("iceberg"), DEFAULTS));
        assertInstanceOf(PhysicalFileScan.class, ok(frame.plan()));
        assertEquals(List.of("id", "name"), frame.schema().orElseThrow().names());
        // The data files are read when a terminal runs, not before.
        try (var files = Files.list(directory.resolve("iceberg/data"))) {
            for (final var file : files.toList()) {
                Files.delete(file);
            }
        }
        failsWith(frame.execute(), Kind.MISSING);
    }

    @Test
    void testTheMetadataAndSchemaAreReadAtTheCall() {
        failsWith(DataFrame.read(at("none"), DEFAULTS), Kind.MISSING, "Not an Iceberg table (no current metadata)");
        ok(DataFrame.of(rows(3)).write(at("iceberg"), DEFAULTS));
        failsWith(DataFrame.read(local, at("iceberg"), DEFAULTS, ScanOptions.builder()
                .projection(List.of("id", "nope")).build()), Kind.INVALID, "Unknown column(s) nope in ");
        failsWith(DataFrame.read(at("iceberg"), DEFAULTS.toBuilder().snapshot(5L).build()), Kind.MISSING);
    }

    @Test
    void testOptionsThatFailTheirCheckAreInvalidBeforeTheMetadataIsRead() {
        final var bad = DEFAULTS.toBuilder().entries(0L).build();
        failsWith(DataFrame.read(at("none"), bad), Kind.INVALID);
        failsWith(DataFrame.read(at("none"), bad.toBuilder().snapshot(1L).build()), Kind.INVALID);
        try (var batches = DataFrame.batches(at("none"), bad, 2)) {
            failsWith(batches.toList().getFirst(), Kind.INVALID);
        }
        failsWith(DataFrame.of(rows(1)).write(at("none"), bad), Kind.INVALID);
        assertFalse(Files.exists(directory.resolve("none")));
    }

    @Test
    void testTheReadTakesTheSelectionAndTheCaps() {
        ok(DataFrame.of(rows(10)).write(at("iceberg"), DEFAULTS));
        final var scan = ScanOptions.builder().projection(List.of("name", "id")).limit(3).build();
        final var result = ok(ok(DataFrame.read(local, at("iceberg"), DEFAULTS, scan)).execute());
        assertEquals(List.of("id", "name"), result.schema().names(), "table order");
        assertEquals(3, result.size());
        final var capped = ok(DataFrame.read(local, at("iceberg"), DEFAULTS,
                ScanOptions.builder().maxRows(5L).build()));
        failsWith(capped.execute(), Kind.LIMIT);
        assertEquals(10L, ok(capped.count()));
    }

    @Test
    void testTheReadGoesThroughTheOptionsBackend() {
        final var backend = IcebergBackend.filesystem();
        ok(DataFrame.of(rows(2)).write(at("iceberg"), DEFAULTS));
        final var first = metadata(at("iceberg"));
        ok(DataFrame.of(rows(3)).write(at("iceberg"), DEFAULTS));
        // A backend whose current metadata is always the first commit's.
        final var fixed = new IcebergBackend() {
            @Override
            public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage,
                    final Location root, final boolean oversized) {
                return Result.ok(Optional.of(first));
            }

            @Override
            public Result<Long, ErrorDetails> commit(final Storage storage, final Location root,
                    final IcebergBackend.Build build, final boolean oversized) {
                return backend.commit(storage, root, build, oversized);
            }
        };
        assertEquals(List.of(0L, 1L), ids(ok(ok(DataFrame.read(at("iceberg"), DEFAULTS.toBuilder().backend(fixed)
                .build())).execute())));
    }

    @Test
    void testBatchesStreamARowGroupAtATimeWithTheSelection() {
        for (var i = 0; i < 3; i++) {
            ok(DataFrame.of(rows(5)).write(at("iceberg"), DEFAULTS));
        }
        try (var batches = DataFrame.batches(at("iceberg"), DEFAULTS, 2)) {
            assertEquals(List.of(2, 2, 1, 2, 2, 1, 2, 2, 1), batches.map(batch -> ok(ok(batch).execute()).size())
                    .toList());
        }
        final var scan = ScanOptions.builder().projection(List.of("id")).limit(4).build();
        try (var batches = DataFrame.batches(local, at("iceberg"), DEFAULTS, 3, scan)) {
            final var tables = batches.map(batch -> ok(ok(batch).execute())).toList();
            assertEquals(List.of(3, 1), tables.stream().map(Table::size).toList());
            assertEquals(List.of("id"), tables.getFirst().schema().names());
        }
        try (var batches = DataFrame.batches(at("iceberg"), DEFAULTS, 0)) {
            final var all = batches.toList();
            assertEquals(1, all.size());
            failsWith(all.getFirst(), Kind.INVALID);
        }
    }

    @Test
    void testBatchesSkipFilesByTheFilter() {
        ok(new IcebergWriter(DEFAULTS).write(local, at("iceberg"), rows(5)));
        ok(DataFrame.of(rows(5)).filter("id >= 3").write(at("iceberg"), DEFAULTS));
        final var scan = ScanOptions.builder().filter(RowFilter.compare("id", FilterOp.GE, 4L)).build();
        try (var batches = DataFrame.batches(local, at("iceberg"), DEFAULTS, 100, scan)) {
            // The first file's bounds cover 0 to 4 and the second's 3 to 4: neither can be skipped.
            assertEquals(2, batches.toList().size());
        }
        final var none = ScanOptions.builder().filter(RowFilter.compare("id", FilterOp.GT, 4L)).build();
        try (var batches = DataFrame.batches(local, at("iceberg"), DEFAULTS, 100, none)) {
            assertTrue(batches.toList().isEmpty());
        }
        // At a snapshot: the first commit's file alone.
        @SuppressWarnings("unchecked")
        final var snapshots = (List<Map<String, Object>>) metadata(at("iceberg")).json().get("snapshots");
        final var first = DEFAULTS.toBuilder().snapshot(((Number) snapshots.getFirst().get("snapshot-id"))
                .longValue()).build();
        try (var batches = DataFrame.batches(at("iceberg"), first, 100)) {
            assertEquals(List.of(5), batches.map(batch -> ok(ok(batch).execute()).size()).toList());
        }
    }

    // Added: the write

    @Test
    void testTheWriteStreamsEachBatchAndReturnsTheVersion() {
        final var frame = DataFrame.of(rows(10));
        assertEquals(0L, ok(frame.write(at("iceberg"), DEFAULTS)));
        assertEquals(1L, ok(frame.filter("id < 2").write(at("iceberg"), DEFAULTS)));
        assertEquals(IntStream.range(0, 12).mapToObj(i -> (long) (i < 2 ? i : i - 2)).sorted().toList(),
                table(at("iceberg")));
        // A lazy frame over the table's two files streams two batches, both written to one data file.
        assertEquals(0L, ok(ok(DataFrame.read(at("iceberg"), DEFAULTS)).write(at("copy"), DEFAULTS)));
        assertEquals(table(at("iceberg")), table(at("copy")));
        assertEquals(2L, ok(frame.filter("id = 9").write(at("iceberg"), DEFAULTS.toBuilder()
                .mode(IcebergWriteMode.OVERWRITE).build())));
        assertEquals(List.of(9L), table(at("iceberg")));
    }

    @Test
    void testTheWriteTakesThePartitioning() throws IOException {
        ok(DataFrame.of(rows(4)).write(at("iceberg"), DEFAULTS.toBuilder().partitions(List.of("name")).build()));
        @SuppressWarnings("unchecked")
        final var specs = (List<Map<String, Object>>) metadata(at("iceberg")).json().get("partition-specs");
        @SuppressWarnings("unchecked")
        final var fields = (List<Map<String, Object>>) specs.getFirst().get("fields");
        assertEquals(List.of("name"), fields.stream().map(field -> field.get("name")).toList());
        // One data file per partition.
        try (var files = Files.list(directory.resolve("iceberg/data"))) {
            assertEquals(4, files.filter(file -> file.toString().endsWith(".parquet")).count());
        }
        assertEquals(List.of(0L, 1L, 2L, 3L), table(at("iceberg")));
        // A partition filter on the read skips the other files.
        final var frame = ok(DataFrame.read(at("iceberg"), DEFAULTS));
        assertEquals(List.of(2L), ids(ok(frame.filter("name = 'n2'").execute())));
    }

    @Test
    void testAFailingFrameCommitsNothing() {
        final var frame = DataFrame.of(rows(3)).filter("nope > 1");
        failsWith(frame.write(at("iceberg"), DEFAULTS), Kind.INVALID);
        assertFalse(Files.exists(directory.resolve("iceberg/metadata")));
    }
}
