package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the csv format's registration and {@link CSVScan}.
 */
class CSVFormatTests {

    private final MemoryStorage storage = new MemoryStorage();
    private final Location file = Location.parse("mem://n/t.csv").value();

    private static List<String> names(final Table table) {
        return table.schema().fields().stream().map(Field::name).toList();
    }

    private void put(final String text) {
        assertTrue(storage.publish(file, text.getBytes(StandardCharsets.UTF_8)).ok());
    }

    @Test
    void testTheInstalledFormatsIncludeCSV() {
        final var installed = Formats.installed();
        assertTrue(installed.names().contains("csv"), installed.names().toString());
        final var format = new CSVFormat();
        assertEquals("csv", format.name());
        assertEquals(Set.of("csv"), format.extensions());
    }

    @Test
    void testACSVLocationOpensACSVScan() {
        put("a,b\n1,x\n2,y\n");
        final var scan = Formats.installed().open(storage, file, Context.empty()).value();
        assertInstanceOf(CSVScan.class, scan);
        final var table = scan.read(ScanOptions.defaults()).value();
        assertEquals(2, table.size());
        assertEquals("CSV", scan.label());
    }

    @Test
    void testTheSchemaComesFromALeadingBatch() {
        put("a,b\n1,x\n2,y\n");
        final var schema = CSVScan.builder(storage, file).build().schema().value().orElseThrow();
        assertEquals(List.of("a", "b"), schema.fields().stream().map(Field::name).toList());
        assertEquals(DataType.INT64, schema.field("a").orElseThrow().type());
    }

    @Test
    void testTheSchemaOfAnEmptyFileIsEmpty() {
        put("");
        assertEquals(Optional.empty(), CSVScan.builder(storage, file).build().schema().value());
    }

    @Test
    void testTheFixedColumnsFilterAndLimitApply() {
        put("a,b,c\n1,x,p\n2,y,q\n3,z,r\n");
        final var scan = CSVScan.builder(storage, file).columns(List.of("c", "a"))
                .filter(RowFilter.compare("a", FilterOp.GE, 2L)).limit(1).build();
        final var table = scan.read(ScanOptions.defaults()).value();
        assertEquals(List.of("c", "a"), names(table));
        assertEquals(1, table.size());
        assertEquals("q", table.row(0).get("c"));
        assertEquals(List.of("c", "a"), scan.schema().value().orElseThrow().fields().stream().map(Field::name)
                .toList());
    }

    @Test
    void testTheCallersProjectionReplacesTheScansColumns() {
        put("a,b,c\n1,x,p\n");
        final var scan = CSVScan.builder(storage, file).columns(List.of("a", "b")).build();
        final var table = scan.read(ScanOptions.builder().projection(List.of("c")).build()).value();
        assertEquals(List.of("c"), names(table));
        try (var batches = scan.batches(10, List.of("b"), null)) {
            assertEquals(List.of("b"), names(batches.findFirst().orElseThrow().value()));
        }
    }

    @Test
    void testBatchesTakeTheScansSizeOverTheCallers() {
        final var text = new StringBuilder("a\n");
        for (var i = 0; i < 10; i++) {
            text.append(i).append('\n');
        }
        put(text.toString());
        try (var batches = CSVScan.builder(storage, file).size(4).build().batches(100, null, null)) {
            assertEquals(List.of(4, 4, 2), batches.map(Result::value).map(Table::size).toList());
        }
        try (var batches = CSVScan.builder(storage, file).build().batches(5, null, null)) {
            assertEquals(List.of(5, 5), batches.map(Result::value).map(Table::size).toList());
        }
    }

    @Test
    void testAPushedFilterIsLeftToThePlan() {
        put("a\n1\n2\n");
        // CSV cannot prune by statistics; only the scan's own filter is exact.
        try (var batches = CSVScan.builder(storage, file).build().batches(10, null,
                RowFilter.compare("a", FilterOp.EQ, 1L))) {
            assertEquals(2, batches.findFirst().orElseThrow().value().size());
        }
    }

    @Test
    void testTheReadCapsApply() {
        put("a\n1\n2\n3\n");
        assertTrue(CSVScan.builder(storage, file).build().read(ScanOptions.builder().maxRows(1L).build()).error()
                .message().startsWith("CSV exceeds maxRows=1"));
    }

    @Test
    void testTheOptionsAreTheScans() {
        put("a;b\n1;2\n");
        final var scan = CSVScan.builder(storage, file).options(CSVOptions.builder().delimiter(";").build()).build();
        assertEquals(List.of("a", "b"), names(scan.read(ScanOptions.defaults()).value()));
    }

    /**
     * A read keeps the rows both the scan's and the caller's filters keep, at most the smaller limit.
     */
    @Test
    void testAReadTakesTheCallersLimitAndFilter() {
        put("a,b\n1,x\n2,y\n3,z\n4,w\n");
        final var scan = CSVScan.builder(storage, file).build();
        assertEquals(1, scan.read(ScanOptions.builder().limit(1).maxRows(2L).build()).value().size());
        final var filtered = CSVScan.builder(storage, file).filter(RowFilter.compare("a", FilterOp.GE, 2L)).limit(3)
                .build().read(ScanOptions.builder().filter(RowFilter.compare("a", FilterOp.LE, 3L)).limit(5).build())
                .value();
        assertEquals(List.of(2L, 3L), filtered.column("a").value().orElseThrow().values());
    }
}
