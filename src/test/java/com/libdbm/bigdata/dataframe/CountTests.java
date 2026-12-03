package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriteMode;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.format.iceberg.Tables;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.err;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A file frame's {@link DataFrame#count()} from the source's metadata: a frame the SQL engine's {@code COUNT(*)} rule
 * takes (a file source under bare column projections, no filter) is counted by {@code PhysicalCount}, the column data
 * spoiled to prove none is read; a filter, a computed column, a read's own filter or limit, a table in memory and a
 * source whose metadata cannot say stream and count the batches.
 */
@Timeout(60)
class CountTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64),
            Field.of("name", DataType.STRING)));

    @TempDir
    Path directory;

    private static Table rows(final LongStream ids) {
        final var rows = new ArrayList<Map<String, Object>>();
        ids.forEach(id -> {
            final var row = new LinkedHashMap<String, Object>();
            row.put("id", id);
            row.put("name", "n" + id);
            rows.add(row);
        });
        return ok(Table.rows("t", rows, SCHEMA));
    }

    /**
     * The Parquet file at {@code at}, its column data overwritten past the magic and the footer kept.
     */
    private static void overwrite(final Location at) throws IOException {
        final var file = Path.of(at.toString());
        final var bytes = Files.readAllBytes(file);
        final var footer = ByteBuffer.wrap(bytes, bytes.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        for (var i = 4; i < bytes.length - 8 - footer; i++) {
            bytes[i] = (byte) 0xFF;
        }
        Files.write(file, bytes);
    }

    /**
     * The data files under {@code root} (not the logs), each deleted.
     */
    private static void spoil(final Path root) {
        try (Stream<Path> files = Files.walk(root)) {
            for (final var file : files.filter(Files::isRegularFile).toList()) {
                final var inside = file.toString().substring(root.toString().length());
                if (file.toString().endsWith(".parquet") && !inside.contains("_delta_log")
                        && !inside.contains("/metadata/")) {
                    Files.delete(file);
                }
            }
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * 5,000 rows in row groups of 1,000.
     */
    private Location parquet() {
        final var at = Location.file(directory.resolve("t.parquet").toString());
        ok(new ParquetWriter(ParquetOptions.builder().rows(1000).build()).write(LOCAL, at,
                rows(LongStream.range(0, 5000))));
        return at;
    }

    @Test
    void testAParquetFramesCountReadsOnlyTheFooter() throws IOException {
        final var at = parquet();
        final var frame = ok(DataFrame.read(at));
        overwrite(at);
        assertEquals(5000L, ok(frame.count()));
        assertEquals(5000L, ok(frame.select(List.of("name", "id")).count()));
        assertEquals(5000L, ok(frame.select(List.of("id")).select(List.of("id")).count()));
        // A filter or a computed column is read, and the data cannot be.
        err(frame.filter("id > 9").count());
        err(frame.withColumn("x", "id + 1").count());
    }

    @Test
    void testAFilterOrAComputedColumnIsCountedFromTheRows() {
        final var frame = ok(DataFrame.read(parquet()));
        assertEquals(4990L, ok(frame.filter("id > 9").count()));
        assertEquals(5000L, ok(frame.withColumn("x", "id + 1").count()));
        assertEquals(3L, ok(frame.limit(3).count()));
    }

    @Test
    void testAReadsOwnFilterIsCountedFromTheRowsItKeeps() {
        final var at = parquet();
        final var scan = ScanOptions.builder().filter(RowFilter.compare("id", FilterOp.LT, 1500L)).build();
        // The filter prunes row groups, each kept whole: the rows of the first two.
        assertEquals(2000L, ok(ok(DataFrame.read(LOCAL, at, ParquetOptions.defaults(), scan)).count()));
        final var limited = ScanOptions.builder().limit(7).build();
        assertEquals(7L, ok(ok(DataFrame.read(LOCAL, at, ParquetOptions.defaults(), limited)).count()));
    }

    @Test
    void testADeltaFramesCountHonorsItsLogReadingNoData() {
        final var root = directory.resolve("delta");
        final var at = Location.file(root.toString());
        final var append = new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.APPEND).build());
        for (var c = 0; c < 3; c++) {
            ok(append.write(LOCAL, at, rows(LongStream.range(c * 100L, c * 100L + 100))));
        }
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()))) {
            ok(engine.execute("DELETE FROM '" + root + "' WHERE id % 10 = 0"));
        }
        final var frame = ok(DataFrame.read(at, DeltaOptions.defaults()));
        assertEquals(270L, ok(frame.count()));
        spoil(root);
        assertEquals(270L, ok(frame.count()));
        err(frame.filter("id < 50").count());
    }

    @Test
    void testAnIcebergFrameIsCountedFromTheRowsWhenDeletesApply() {
        final var root = directory.resolve("iceberg");
        final var at = Location.file(root.toString());
        final var writer = new IcebergWriter(IcebergOptions.defaults());
        ok(writer.write(LOCAL, at, rows(LongStream.range(0, 60))));
        Tables.properties(root, Map.of("write.delete.mode", "merge-on-read"));
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()))) {
            ok(engine.execute("DELETE FROM '" + root + "' WHERE id < 5"));
        }
        assertEquals(55L, ok(ok(DataFrame.read(at, IcebergOptions.defaults())).count()));
        final var copy = directory.resolve("plain");
        ok(writer.write(LOCAL, Location.file(copy.toString()), rows(LongStream.range(0, 7))));
        final var plain = ok(DataFrame.read(Location.file(copy.toString()), IcebergOptions.defaults()));
        spoil(copy);
        assertEquals(7L, ok(plain.count()));
    }

    @Test
    void testAFrameInMemoryOrWhoseMetadataCannotSayStreams() throws IOException {
        assertEquals(3L, ok(DataFrame.of(rows(LongStream.of(1, 2, 3))).filter("id > 0").count()));
        final var csv = directory.resolve("t.csv");
        Files.writeString(csv, "id\n1\n2\n");
        assertEquals(2L, ok(ok(DataFrame.read(Location.file(csv.toString()))).count()));
    }
}
