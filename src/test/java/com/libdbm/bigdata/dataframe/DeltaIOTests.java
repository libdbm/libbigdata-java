package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaCoordinator;
import com.libdbm.bigdata.format.delta.DeltaLog;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaReader;
import com.libdbm.bigdata.format.delta.DeltaWriteMode;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.sql.SQLInvariantEvaluator;
import com.libdbm.bigdata.sql.internal.physical.PhysicalFileScan;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.dataframe.DataFrameTests.row;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The Delta entry points of the DataFrame: the read, write and {@code batches} overloads taking
 * {@link DeltaOptions}. The write streams the frame through {@link DeltaWriter}'s streamed write, so the
 * materialization caps do not bound it, and forwards the coordinator it is given; the parity, api and options tests
 * are in {@link ParityTests} and {@link IOTests}.
 */
@Timeout(60)
class DeltaIOTests {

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
        return ids(ok(new DeltaReader(DeltaOptions.defaults()).read(local, location, ScanOptions.defaults())));
    }

    // A frame's write forwards the coordinator it is given.

    @Test
    void testWriteDeltaRoutesThroughThePassedCoordinator() {
        try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
            ok(engine.register("t", rows(3)));
            final var frame = ok(engine.sql("SELECT * FROM t"));
            final var used = new AtomicBoolean();
            final var inner = DeltaCoordinator.filesystem(16);
            final DeltaCoordinator spy = (log, build, label) -> {
                used.set(true);
                return inner.commit(log, build, label);
            };
            ok(frame.write(at("tbl"), DeltaOptions.builder().coordinator(spy).build()));
            assertTrue(used.get());
        }
    }

    // The write streams, so a result past the caps commits whole.
    @Test
    void testLakeWritesTakeTheMaterializationCaps() {
        final var frame = DataFrame.of(rows(2));
        failsWith(frame.execute(ScanOptions.builder().maxRows(1L).build(), EngineOptions.defaults()), Kind.LIMIT);
        assertEquals(0L, ok(frame.write(at("delta"), DeltaOptions.defaults())));
        assertEquals(List.of(0L, 1L), table(at("delta")));
    }

    // Added: the read

    @Test
    void testTheReadIsLazyAndReadsTheFilesAtTheTerminal() throws IOException {
        ok(DataFrame.of(rows(10)).write(at("delta"), DeltaOptions.defaults()));
        final var frame = ok(DataFrame.read(at("delta"), DeltaOptions.defaults()));
        assertInstanceOf(PhysicalFileScan.class, ok(frame.plan()));
        assertEquals(List.of("id", "name"), frame.schema().orElseThrow().names());
        // The data files are read when a terminal runs, not before.
        try (var files = Files.list(directory.resolve("delta"))) {
            for (final var file : files.filter(file -> file.toString().endsWith(".parquet")).toList()) {
                Files.delete(file);
            }
        }
        failsWith(frame.execute(), Kind.MISSING);
    }

    @Test
    void testTheLogAndSchemaAreReadAtTheCall() {
        failsWith(DataFrame.read(at("none"), DeltaOptions.defaults()), Kind.MISSING,
                "Not a Delta table (no _delta_log)");
        ok(DataFrame.of(rows(3)).write(at("delta"), DeltaOptions.defaults()));
        failsWith(DataFrame.read(local, at("delta"), DeltaOptions.defaults(), ScanOptions.builder()
                .projection(List.of("id", "nope")).build()), Kind.INVALID, "Unknown column(s) nope in ");
        failsWith(DataFrame.read(at("delta"), DeltaOptions.builder().version(5L).build()), Kind.MISSING);
    }

    @Test
    void testOptionsThatFailTheirCheckAreInvalidBeforeTheLogIsRead() {
        final var bad = DeltaOptions.builder().concurrency(0).build();
        failsWith(DataFrame.read(at("none"), bad), Kind.INVALID);
        try (var batches = DataFrame.batches(at("none"), bad, 2)) {
            failsWith(batches.toList().getFirst(), Kind.INVALID);
        }
        failsWith(DataFrame.of(rows(1)).write(at("none"), bad), Kind.INVALID);
        assertFalse(Files.exists(directory.resolve("none")));
    }

    @Test
    void testTheReadTakesTheSelectionAndTheCaps() {
        ok(DataFrame.of(rows(10)).write(at("delta"), DeltaOptions.defaults()));
        final var scan = ScanOptions.builder().projection(List.of("name", "id")).limit(3).build();
        final var frame = ok(DataFrame.read(local, at("delta"), DeltaOptions.defaults(), scan));
        final var result = ok(frame.execute());
        assertEquals(List.of("id", "name"), result.schema().names(), "table order");
        assertEquals(3, result.size());
        final var capped = ok(DataFrame.read(local, at("delta"), DeltaOptions.defaults(),
                ScanOptions.builder().maxRows(5L).build()));
        failsWith(capped.execute(), Kind.LIMIT);
        assertEquals(10L, ok(capped.count()));
    }

    @Test
    void testAConcurrentReadIsEagerAndKeepsFileOrder() {
        for (var i = 0; i < 4; i++) {
            ok(DataFrame.of(rows(3)).write(at("delta"), DeltaOptions.defaults()));
        }
        final var frame = ok(DataFrame.read(at("delta"), DeltaOptions.builder().concurrency(4).build()));
        assertFalse(ok(frame.plan()) instanceof PhysicalFileScan);
        assertEquals(12, ok(frame.execute()).size());
    }

    @Test
    void testBatchesStreamOneFileAtATimeWithTheSelection() {
        for (var i = 0; i < 3; i++) {
            ok(DataFrame.of(rows(5)).write(at("delta"), DeltaOptions.defaults()));
        }
        try (var batches = DataFrame.batches(at("delta"), DeltaOptions.defaults(), 2)) {
            assertEquals(List.of(2, 2, 1, 2, 2, 1, 2, 2, 1), batches.map(batch -> ok(ok(batch).execute()).size())
                    .toList());
        }
        final var scan = ScanOptions.builder().projection(List.of("id")).limit(4).build();
        try (var batches = DataFrame.batches(local, at("delta"), DeltaOptions.defaults(), 3, scan)) {
            final var tables = batches.map(batch -> ok(ok(batch).execute())).toList();
            assertEquals(List.of(3, 1), tables.stream().map(Table::size).toList());
            assertEquals(List.of("id"), tables.getFirst().schema().names());
        }
        try (var batches = DataFrame.batches(at("delta"), DeltaOptions.defaults(), 0)) {
            final var all = batches.toList();
            assertEquals(1, all.size());
            failsWith(all.getFirst(), Kind.INVALID);
        }
    }

    @Test
    void testBatchesSkipFilesByTheFilter() {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(local, at("delta"), rows(5)));
        ok(DataFrame.of(rows(5)).filter("id >= 3").write(at("delta"), DeltaOptions.defaults()));
        final var scan = ScanOptions.builder().filter(RowFilter.compare("id", FilterOp.GE, 4L)).build();
        try (var batches = DataFrame.batches(local, at("delta"), DeltaOptions.defaults(), 100, scan)) {
            // The first file's stats cover 0 to 4 and the second's 3 to 4: neither can be skipped.
            assertEquals(2, batches.toList().size());
        }
        final var none = ScanOptions.builder().filter(RowFilter.compare("id", FilterOp.GT, 4L)).build();
        try (var batches = DataFrame.batches(local, at("delta"), DeltaOptions.defaults(), 100, none)) {
            assertTrue(batches.toList().isEmpty());
        }
    }

    // Added: the write

    @Test
    void testTheWriteStreamsEachBatchAndReturnsTheVersion() {
        final var frame = DataFrame.of(rows(10));
        assertEquals(0L, ok(frame.write(at("delta"), DeltaOptions.defaults())));
        assertEquals(1L, ok(frame.filter("id < 2").write(at("delta"), DeltaOptions.defaults())));
        assertEquals(IntStream.range(0, 12).mapToObj(i -> (long) (i < 2 ? i : i - 2)).sorted().toList(),
                table(at("delta")));
        // A lazy frame over the table's two files streams two batches, both written.
        assertEquals(0L, ok(ok(DataFrame.read(at("delta"), DeltaOptions.defaults())).write(at("copy"),
                DeltaOptions.defaults())));
        assertEquals(table(at("delta")), table(at("copy")));
        assertEquals(2L, ok(frame.filter("id = 9").write(at("delta"), DeltaOptions.builder()
                .mode(DeltaWriteMode.OVERWRITE).build())));
        assertEquals(List.of(9L), table(at("delta")));
    }

    @Test
    void testTheWriteTakesThePartitioning() throws IOException {
        ok(DataFrame.of(rows(4)).write(at("delta"), DeltaOptions.builder().partitions(List.of("name")).build()));
        assertTrue(Files.isDirectory(directory.resolve("delta/name=n2")));
        assertEquals(List.of(0L, 1L, 2L, 3L), table(at("delta")));
    }

    @Test
    void testAFailingFrameCommitsNothing() {
        final var frame = DataFrame.of(rows(3)).filter("nope > 1");
        failsWith(frame.write(at("delta"), DeltaOptions.defaults()), Kind.INVALID);
        assertFalse(Files.exists(directory.resolve("delta")));
    }

    @Test
    void testTheWriteEnforcesTheTablesInvariants() {
        final var id = Field.of("id", DataType.INT64, false).withMetadata(Map.of("delta.invariants",
                "{\"expression\":{\"expression\":\"id < 100\"}}"));
        final var declared = ok(Table.rows("t", List.of(row("id", 1L)), new Schema(List.of(id))));
        final var writer = new DeltaWriter(DeltaOptions.builder()
                .invariants(new SQLInvariantEvaluator()).build());
        ok(writer.write(local, at("delta"), declared));
        // A nullable id, which the non-nullable column takes: the evaluator is wired with no options naming it.
        final var frame = DataFrame.of(ok(Table.rows("t", List.of(row("id", 2L), row("id", 200L)),
                new Schema(List.of(Field.of("id", DataType.INT64))))));
        failsWith(frame.write(at("delta"), DeltaOptions.defaults()), Kind.INVALID,
                "1 row(s) fail \"id < 100\" (declared by column \"id\")");
        assertEquals(List.of(0L), ok(new DeltaLog(local, at("delta")).versions()));
        assertEquals(1L, ok(frame.filter("id < 100").write(at("delta"), DeltaOptions.defaults())));
        assertEquals(List.of(1L, 2L), table(at("delta")));
    }
}
