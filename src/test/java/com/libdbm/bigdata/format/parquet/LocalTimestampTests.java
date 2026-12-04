package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.parquet.internal.reader.Footer;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimestampType;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * A timestamp column not adjusted to UTC reads back with {@link ParquetWriter#LOCAL} in its field's metadata, at the
 * top level and as a list's element, so a table read and written again keeps it local; a timestamp adjusted to UTC
 * reads back unmarked. The values are the same either way.
 */
class LocalTimestampTests {

    private static final ParquetReader READER = new ParquetReader(ParquetOptions.defaults());

    private static final LocalStorage STORAGE = new LocalStorage();

    private static final Map<String, Object> MARK = Map.of(ParquetWriter.LOCAL, true);

    private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64),
            Field.of("wall", DataType.TIMESTAMP).withMetadata(MARK), Field.of("utc", DataType.TIMESTAMP),
            Field.nested("walls", DataType.LIST, List.of(Field.of("element", DataType.TIMESTAMP)
                    .withMetadata(MARK)))));

    private static Table table() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 4; i++) {
            final var at = Instant.parse("2026-03-08T01:30:00Z").plusSeconds(i * 3600L).plusNanos(i * 1000L);
            final var row = new HashMap<String, Object>();
            row.put("id", (long) i);
            row.put("wall", i == 3 ? null : at);
            row.put("utc", at);
            row.put("walls", Arrays.asList(at, i == 2 ? null : at.plusSeconds(60)));
            rows.add(row);
        }
        return ok(Table.rows("t", rows, SCHEMA));
    }

    private static Location location(final Path file) {
        return ok(Location.parse(file.toUri().toString()));
    }

    private static Table read(final Path file) {
        return ok(READER.read(STORAGE, location(file), ScanOptions.builder().maxRows(null).build()));
    }

    /**
     * Whether each timestamp column of {@code file} is adjusted to UTC, by its dotted path.
     */
    private static Map<String, Boolean> adjusted(final Path file) {
        final var footer = ok(Footer.read(STORAGE, location(file)));
        final var out = new HashMap<String, Boolean>();
        for (final var element : footer.schema()) {
            if (element.logical() instanceof TimestampType timestamp) {
                out.put(element.name(), timestamp.utc());
            }
        }
        return out;
    }

    private static Object mark(final Field field) {
        return field.metadata().get(ParquetWriter.LOCAL);
    }

    private static boolean available(final String... command) {
        try {
            return new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(Redirect.DISCARD).start()
                    .waitFor() == 0;
        } catch (final IOException error) {
            return false;
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    @Test
    void testALocalTimestampReadsBackMarkedAndAUTCOneUnmarked(@TempDir final Path directory) {
        final var file = directory.resolve("t.parquet");
        final var table = table();
        ok(new ParquetWriter(ParquetOptions.defaults()).write(STORAGE, location(file), table));
        assertEquals(Map.of("wall", false, "utc", true, "element", false), adjusted(file));
        final var read = read(file);
        assertEquals(table.rows(), read.rows());
        final var schema = read.schema();
        assertEquals(true, mark(schema.field("wall").orElseThrow()));
        assertNull(mark(schema.field("utc").orElseThrow()));
        assertNull(mark(schema.field("id").orElseThrow()));
        assertEquals(true, mark(schema.field("walls").orElseThrow().children().getFirst()));
        // The schema alone, from the footer, is marked the same.
        final var footer = ok(READER.schema(STORAGE, location(file), ScanOptions.defaults()));
        assertEquals(true, mark(footer.field("wall").orElseThrow()));
        assertNull(mark(footer.field("utc").orElseThrow()));
    }

    @Test
    void testATableReadAndWrittenAgainKeepsItsLocalTimestamps(@TempDir final Path directory) {
        final var first = directory.resolve("a.parquet");
        final var second = directory.resolve("b.parquet");
        final var writer = new ParquetWriter(ParquetOptions.defaults());
        ok(writer.write(STORAGE, location(first), table()));
        ok(writer.write(STORAGE, location(second), read(first)));
        assertEquals(adjusted(first), adjusted(second));
        assertEquals(read(first).rows(), read(second).rows());
        assertEquals(read(first).schema(), read(second).schema());
    }

    @Test
    void testAPyarrowNaiveTimestampReadsMarked(@TempDir final Path directory) throws IOException,
            InterruptedException {
        assumeTrue(available("python3", "-I", "-c", "import pyarrow.parquet"), "pyarrow not available");
        final var file = directory.resolve("p.parquet");
        final var script = "import sys, datetime, pyarrow as pa, pyarrow.parquet as pq\n"
                + "at = datetime.datetime(2026, 3, 8, 1, 30)\n"
                + "pq.write_table(pa.table({'wall': pa.array([at], pa.timestamp('us')),"
                + " 'utc': pa.array([at], pa.timestamp('us', tz='UTC'))}), sys.argv[1])";
        final var process = new ProcessBuilder("python3", "-I", "-c", script, file.toString())
                .redirectErrorStream(true).start();
        final var out = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, process.waitFor(), out);
        final var read = read(file);
        assertEquals(true, mark(read.schema().field("wall").orElseThrow()));
        assertNull(mark(read.schema().field("utc").orElseThrow()));
        final var at = Instant.parse("2026-03-08T01:30:00Z");
        assertEquals(List.of(Map.of("wall", at, "utc", at)), read.rows());
    }
}
