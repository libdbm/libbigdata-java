package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A streaming {@link ParquetWriter.Sink}'s {@link ParquetWriter.Sink#flush} ends a row group early, so a caller can
 * keep each key's rows to one group and a lookup of the key keeps that group alone; and
 * {@link ParquetWriter.Sink#close(Map)} writes footer metadata known only once the rows are written.
 */
class SinkTests {

    private static final Schema SCHEMA = new Schema(List.of(Field.of("graph", DataType.INT64),
            Field.of("entity", DataType.INT64)));

    private static final ParquetOptions OPTIONS = ParquetOptions.builder().rows(2048).build();

    private final MemoryStorage storage = new MemoryStorage();

    private final Location location = ok(Location.parse("mem://b/f.parquet"));

    /**
     * {@code count} rows of {@code graph}, their entities numbered on from {@code first}.
     */
    private static Table rows(final long graph, final long first, final int count) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < count; i++) {
            final var row = new HashMap<String, Object>();
            row.put("graph", graph);
            row.put("entity", first + i);
            rows.add(row);
        }
        return ok(Table.rows("t", rows, SCHEMA));
    }

    private ParquetWriter.Sink sink() {
        return ok(new ParquetWriter(OPTIONS).open(storage, location, SCHEMA));
    }

    private ParquetFile file() {
        return ok(ParquetFile.open(storage, location, ParquetOptions.defaults()));
    }

    private List<Long> sizes() {
        try (var file = file()) {
            return file.groups().stream().map(ParquetFile.Group::rows).toList();
        }
    }

    @Test
    void testAFlushEndsARowGroupEarlyAndTheSinkWritesOn() {
        final var sink = sink();
        ok(sink.write(rows(1, 0, 1000)));
        ok(sink.flush());
        // A graph written in two batches is one group, its end flushed.
        ok(sink.write(rows(2, 1000, 700)));
        ok(sink.write(rows(2, 1700, 800)));
        ok(sink.flush());
        // Past the cap without a flush, groups are cut every 2,048 rows, as before.
        ok(sink.write(rows(3, 2500, 5000)));
        ok(sink.close());
        assertEquals(List.of(1000L, 1500L, 2048L, 2048L, 904L), sizes());
        final var all = ok(new ParquetReader(ParquetOptions.defaults()).read(storage, location,
                ScanOptions.builder().maxRows(null).build()));
        assertEquals(ok(Table.concat(List.of(rows(1, 0, 1000), rows(2, 1000, 1500), rows(3, 2500, 5000)))).rows(),
                all.rows());
    }

    @Test
    void testALookupKeepsOnlyTheGroupOfItsKey() {
        final var sink = sink();
        for (var graph = 0; graph < 4; graph++) {
            ok(sink.write(rows(graph, graph * 1000L, 600)));
            ok(sink.flush());
        }
        ok(sink.close());
        try (var file = file()) {
            assertEquals(4, file.groups().size());
            for (var graph = 0; graph < 4; graph++) {
                final var filter = RowFilter.and(List.of(RowFilter.compare("graph", FilterOp.EQ, (long) graph),
                        RowFilter.compare("entity", FilterOp.EQ, graph * 1000L + 7)));
                final var kept = ok(file.groups(filter));
                assertEquals(List.of(graph), kept.stream().map(ParquetFile.Group::index).toList());
            }
        }
    }

    @Test
    void testAFlushWithNoRowBufferedWritesNoGroup() {
        final var sink = sink();
        ok(sink.flush());
        ok(sink.write(rows(1, 0, 10)));
        ok(sink.flush());
        ok(sink.flush());
        ok(sink.close());
        assertEquals(List.of(10L), sizes());
    }

    @Test
    void testAFlushOfAClosedSinkIsInvalid() {
        final var sink = sink();
        ok(sink.close());
        failsWith(sink.flush(), Kind.INVALID, "The Parquet sink is closed");
    }

    @Test
    void testCloseWritesTheFooterMetadataKnownThen() {
        final var options = OPTIONS.toBuilder().metadata(Map.of("low", "0", "high", "unknown")).build();
        final var sink = ok(new ParquetWriter(options).open(storage, location, SCHEMA));
        ok(sink.write(rows(1, 0, 10)));
        ok(sink.close(Map.of("high", "9", "first", "1/0")));
        try (var file = file()) {
            final var metadata = file.metadata();
            assertEquals("0", metadata.get("low"));
            assertEquals("9", metadata.get("high"));
            assertEquals("1/0", metadata.get("first"));
            assertEquals("libbigdata", metadata.get("writer"));
        }
    }

    @Test
    void testCloseCannotSetAKeyTheWriterSetsAndAbandonsTheFile() {
        final var sink = sink();
        ok(sink.write(rows(1, 0, 10)));
        failsWith(sink.close(Map.of("writer", "other")), Kind.INVALID,
                "The Parquet footer metadata cannot set \"writer\", which the writer sets");
        assertTrue(ok(storage.stat(location)).isEmpty());
        failsWith(sink.close(), Kind.INVALID, "The Parquet sink was abandoned");
    }
}
