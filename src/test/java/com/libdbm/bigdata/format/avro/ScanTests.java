package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The avro format's registration and {@link AvroScan}, as parquet's scan tests: the scan's columns or
 * the caller's projection reach the reader, a filter prunes nothing (Avro has no statistics) but must name the file's
 * columns, and the caps and limit apply.
 */
class ScanTests {

    static final String SCHEMA = "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"id\",\"type\":\"long\"},"
            + "{\"name\":\"name\",\"type\":\"string\"}]}";
    private static final LocalStorage LOCAL = new LocalStorage();
    @TempDir
    private Path directory;

    /**
     * 1,000 ids and names n0 to n999.
     */
    private Location path;

    /**
     * The records of {@link #SCHEMA}: ids 0 to {@code count - 1} and names n0 onwards.
     */
    static List<Map<String, Object>> records(final int count) {
        final var records = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < count; i++) {
            records.add(Map.of("id", i, "name", "n" + i));
        }
        return records;
    }

    private static List<Object> values(final Table table, final String name) {
        return table.column(name).value().orElseThrow().values();
    }

    @BeforeEach
    void setup() {
        path = Location.file(directory.resolve("d.avro").toString());
        ok(new AvroWriter(AvroOptions.defaults()).write(LOCAL, path, SCHEMA, records(1000)));
    }

    @Test
    void testTheInstalledFormatsIncludeAvro() {
        final var installed = Formats.installed();
        assertTrue(installed.names().contains("avro"), installed.names().toString());
        final var format = new AvroFormat();
        assertEquals("avro", format.name());
        assertEquals(Set.of("avro"), format.extensions());
        assertEquals(false, ok(format.holds(LOCAL, Location.file(directory.toString()))));
    }

    @Test
    void testAnAvroLocationOpensAnAvroScan() {
        final var scan = ok(Formats.installed().open(LOCAL, path, Context.empty()));
        assertInstanceOf(AvroScan.class, scan);
        assertEquals(1000, ok(scan.read(ScanOptions.defaults())).size());
        assertEquals("Avro result", scan.label());
        assertEquals(List.of("id", "name"), ok(scan.schema()).orElseThrow().names());
    }

    @Test
    void testAFilterPrunesNothing() {
        final var scan = AvroScan.builder(LOCAL, path).filter(RowFilter.compare("id", FilterOp.GE, 300L)).build();
        assertEquals(1000, ok(scan.read(ScanOptions.defaults())).size());
        try (var batches = scan.batches(300, null, RowFilter.compare("id", FilterOp.LT, 500L))) {
            assertEquals(1000, batches.mapToLong(batch -> ok(batch).size()).sum());
        }
    }

    @Test
    void testAFilterOnAColumnTheFileLacksIsInvalid() {
        final var ghost = RowFilter.compare("ghost", FilterOp.EQ, 1L);
        final var scan = AvroScan.builder(LOCAL, path).filter(ghost).build();
        failsWith(scan.read(ScanOptions.defaults()), Kind.INVALID, "Unknown column(s) in filter: ghost");
        try (var batches = scan.batches(10, null, null)) {
            failsWith(batches.toList().getFirst(), Kind.INVALID, "Unknown column(s) in filter: ghost");
        }
        // The pushed filter is checked too, its unknown columns sorted, as parquet's.
        final var both = RowFilter.and(List.of(RowFilter.compare("zed", FilterOp.EQ, 1L), ghost));
        try (var batches = AvroScan.builder(LOCAL, path).build().batches(10, null, both)) {
            failsWith(batches.toList().getFirst(), Kind.INVALID, "Unknown column(s) in filter: ghost, zed");
        }
        // With a filter of its own, the scan checks the pushed one as well.
        final var own = AvroScan.builder(LOCAL, path).filter(RowFilter.compare("id", FilterOp.GE, 1L)).build();
        try (var batches = own.batches(10, null, ghost)) {
            failsWith(batches.toList().getFirst(), Kind.INVALID, "Unknown column(s) in filter: ghost");
        }
        // A filtered column outside the projection is the file's, so it is known.
        assertEquals(List.of("name"), ok(AvroScan.builder(LOCAL, path).columns(List.of("name"))
                .filter(RowFilter.compare("id", FilterOp.EQ, 1L)).build().read(ScanOptions.defaults()))
                .schema().names());
    }

    @Test
    void testTheScansColumnsAndTheCallersProjectionReachTheReader() {
        final var scan = AvroScan.builder(LOCAL, path).columns(List.of("id")).build();
        assertEquals(List.of("id"), ok(scan.schema()).orElseThrow().names());
        assertEquals(List.of("id"), ok(scan.read(ScanOptions.defaults())).schema().names());
        try (var batches = scan.batches(1000, List.of("name"), null)) {
            assertEquals(List.of("name"), ok(batches.findFirst().orElseThrow()).schema().names());
        }
        assertEquals(List.of("name"), ok(scan.read(ScanOptions.builder().projection(List.of("name")).build()))
                .schema().names());
        failsWith(AvroScan.builder(LOCAL, path).columns(List.of("ghost")).build().schema(), Kind.INVALID,
                "Unknown column(s) in projection: ghost");
    }

    @Test
    void testAReadWithALimitStopsAtIt() {
        final var table = ok(AvroScan.builder(LOCAL, path).build().read(ScanOptions.builder().limit(150)
                .projection(List.of("id")).build()));
        assertEquals(150, table.size());
        assertEquals(149L, values(table, "id").getLast());
    }

    @Test
    void testTheReadCapsApply() {
        failsWith(AvroScan.builder(LOCAL, path).build().read(ScanOptions.builder().maxRows(10L).build()),
                Kind.LIMIT);
    }

    @Test
    void testOptionsThatFailTheirCheckAreAnErrBeforeTheFileIsRead() {
        final var missing = Location.file(directory.resolve("none.avro").toString());
        final var bad = AvroOptions.builder().records(-1L).build();
        final var scan = AvroScan.builder(LOCAL, missing).options(bad).build();
        failsWith(scan.schema(), Kind.INVALID);
        failsWith(scan.read(ScanOptions.defaults()), Kind.INVALID);
        try (var batches = scan.batches(10, null, null)) {
            failsWith(batches.findFirst().orElseThrow(), Kind.INVALID);
        }
        failsWith(AvroScan.builder(LOCAL, missing).build().schema(), Kind.MISSING);
    }
}
