package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.delta.ReaderTests.READER;
import static com.libdbm.bigdata.format.delta.ReaderTests.add;
import static com.libdbm.bigdata.format.delta.ReaderTests.metadata;
import static com.libdbm.bigdata.format.delta.ReaderTests.parquet;
import static com.libdbm.bigdata.format.delta.ReaderTests.protocol;
import static com.libdbm.bigdata.format.delta.ReaderTests.read;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.schema;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.ReplayTests.ROOT;
import static com.libdbm.bigdata.format.delta.ReplayTests.commit;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * An INTERVAL column in a Delta table: declared {@code binary} with {@code "libbigdata.interval": true} in its field
 * metadata, its data files in the 16-byte Parquet form, and read back as INTERVAL through appends, a checkpoint, an
 * added column and a rename under column mapping.
 */
class IntervalTests {

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    private static final DeltaWriter APPENDER = new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.APPEND)
            .build());

    private static final Schema SCHEMA = schema(Field.of("id", DataType.INT64), Field.of("x", DataType.INTERVAL),
            Field.nested("s", DataType.STRUCT, List.of(Field.of("iv", DataType.INTERVAL))));

    private static Table rows(final long first, final long count) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var id = first; id < first + count; id++) {
            rows.add(row("id", id, "x", new Interval((int) id, -2, 3_000_000L * id), "s",
                    Map.of("iv", new Interval(0, (int) id, -1L))));
        }
        rows.add(row("id", first + count, "x", null, "s", null));
        return table(SCHEMA, rows);
    }

    private static List<Map<String, Object>> sorted(final Table table) {
        final var rows = new ArrayList<>(table.rows());
        rows.sort(Comparator.comparing(row -> (Long) row.get("id")));
        return rows;
    }

    /**
     * The fields of the schema the latest commit of the table at {@link ReplayTests#ROOT} declares.
     */
    private static List<?> declared(final MemoryStorage storage) {
        final var snapshot = ok(new DeltaLog(storage, ROOT).snapshot(null, null));
        return (List<?>) ((Map<?, ?>) ok(JSON.parse(snapshot.metadata().schema()))).get("fields");
    }

    private static Field mapped(final Field field, final int id, final String physical) {
        return field.withMetadata(Map.of("delta.columnMapping.id", id, Schemas.PHYSICAL, physical));
    }

    @Test
    void testAnIntervalIsBinaryMarkedInItsFieldMetadataAndReadsBackAsAnInterval() {
        final var storage = new MemoryStorage();
        ok(WRITER.write(storage, ROOT, rows(1, 2)));
        final var fields = declared(storage);
        assertEquals(Map.of("name", "x", "type", "binary", "nullable", true, "metadata",
                Map.of(Schemas.INTERVAL, true)), fields.get(1));
        final var struct = (Map<?, ?>) ((Map<?, ?>) fields.get(2)).get("type");
        assertEquals(Map.of("name", "iv", "type", "binary", "nullable", true, "metadata",
                Map.of(Schemas.INTERVAL, true)), ((List<?>) struct.get("fields")).getFirst());
        final var table = read(storage, ScanOptions.defaults());
        assertEquals(SCHEMA, table.schema());
        assertEquals(Map.of(), table.schema().get(1).metadata());
        assertEquals(sorted(rows(1, 2)), sorted(table));
        assertEquals(SCHEMA, ok(READER.schema(storage, ROOT)));
        // The data file holds the 16-byte form, its key-value metadata naming the interval columns.
        final var file = ok(new DeltaLog(storage, ROOT).snapshot(null, null)).files().getFirst().path();
        final var footer = ok(Reader.footer(storage, ROOT.child(file).value()));
        assertTrue(footer.toString().contains("libbigdata.interval"), footer::toString);
    }

    @Test
    void testAppendsReadBackAndABinaryAppendIsASchemaMismatch() {
        final var storage = new MemoryStorage();
        ok(WRITER.write(storage, ROOT, rows(1, 2)));
        ok(APPENDER.write(storage, ROOT, rows(10, 2)));
        final var expected = new ArrayList<>(sorted(rows(1, 2)));
        expected.addAll(sorted(rows(10, 2)));
        assertEquals(expected, sorted(read(storage, ScanOptions.defaults())));
        final var binary = table(schema(Field.of("id", DataType.INT64), Field.of("x", DataType.BINARY),
                Field.nested("s", DataType.STRUCT, List.of(Field.of("iv", DataType.INTERVAL)))),
                List.of(row("id", 20L, "x", new byte[16], "s", null)));
        failsWith(APPENDER.write(storage, ROOT, binary), Kind.SCHEMA, "Delta append schema mismatch");
        // A filter on an interval column reads every file: its bounds are not written.
        final var stats = ok(new DeltaLog(storage, ROOT).snapshot(null, null)).files().getFirst().stats();
        assertEquals(Map.of("id", 1L), ((Map<?, ?>) ok(JSON.parse(stats))).get("minValues"));
    }

    @Test
    void testAnOverwriteKeepsTheMarkAndTheMetadataItCarries() {
        final var storage = new MemoryStorage();
        final var comment = Map.<String, Object>of("comment", "c");
        final var overwrite = new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.OVERWRITE).build());
        // A binary column overwritten by an interval one: the old field's metadata is not carried over the mark.
        ok(WRITER.write(storage, ROOT, table(schema(Field.of("x", DataType.BINARY).withMetadata(comment)),
                List.of(row("x", new byte[]{1})))));
        final var flat = table(schema(Field.of("x", DataType.INTERVAL)), List.of(row("x", new Interval(1, 2, 3))));
        ok(overwrite.write(storage, ROOT, flat));
        assertEquals(Map.of(Schemas.INTERVAL, true), ((Map<?, ?>) declared(storage).getFirst()).get("metadata"));
        assertEquals(flat.rows(), read(storage, ScanOptions.defaults()).rows());
        // An interval column keeps what another engine attached to it, with its mark.
        ok(overwrite.write(storage, ROOT, table(schema(Field.of("x", DataType.INTERVAL).withMetadata(comment)),
                flat.rows())));
        ok(overwrite.write(storage, ROOT, flat));
        assertEquals(Map.of("comment", "c", Schemas.INTERVAL, true), ((Map<?, ?>) declared(storage).getFirst())
                .get("metadata"));
        assertEquals(flat.rows(), read(storage, ScanOptions.defaults()).rows());
    }

    @Test
    void testAnIntervalTableReadsThroughACheckpoint() {
        final var storage = new MemoryStorage();
        ok(WRITER.write(storage, ROOT, rows(0, 1)));
        final var expected = new ArrayList<>(sorted(rows(0, 1)));
        for (var version = 1L; version <= 10; version++) {
            ok(APPENDER.write(storage, ROOT, rows(version * 10, 1)));
            expected.addAll(sorted(rows(version * 10, 1)));
        }
        // The commits before the checkpoint at 10 are gone, so the snapshot comes from it.
        for (var version = 0; version < 10; version++) {
            ok(storage.delete(ROOT.child(String.format("_delta_log/%020d.json", version)).value()));
        }
        final var table = read(storage, ScanOptions.defaults());
        assertEquals(SCHEMA, table.schema());
        assertEquals(expected, sorted(table));
    }

    @Test
    void testAnAddedColumnAndARenameUnderColumnMappingKeepTheMark() {
        final var storage = new MemoryStorage();
        final var name = Map.of(Schemas.MODE, "name", "delta.columnMapping.maxColumnId", "3");
        parquet(storage, "one.parquet", table(schema(Field.of("col-a1", DataType.INT64),
                Field.of("col-x2", DataType.INTERVAL)), List.of(row("col-a1", 1L, "col-x2", new Interval(1, 2, 3)))));
        commit(storage, 0, protocol(2, 5, null, null), metadata(schema(mapped(Field.of("id", DataType.INT64), 1,
                "col-a1"), mapped(Field.of("x", DataType.INTERVAL), 2, "col-x2")), List.of(), name),
                add("one.parquet"));
        // The rename keeps the physical name and the mark; the added column reads as NULL in the earlier file.
        commit(storage, 1, metadata(schema(mapped(Field.of("id", DataType.INT64), 1, "col-a1"),
                mapped(Field.of("span", DataType.INTERVAL), 2, "col-x2"), mapped(Field.of("later",
                        DataType.INTERVAL), 3, "col-l3")),
                List.of(), name));
        final var table = read(storage, ScanOptions.defaults());
        assertEquals(List.of(DataType.INT64, DataType.INTERVAL, DataType.INTERVAL), table.schema().fields().stream()
                .map(Field::type).toList());
        assertEquals(List.of(row("id", 1L, "span", new Interval(1, 2, 3), "later", null)), table.rows());
    }

    @Test
    void testAPartitionByAnIntervalIsRefused() {
        // Its partition value would be its text, where the data files and the binary type hold its 16 bytes.
        final var flat = table(schema(Field.of("id", DataType.INT64), Field.of("x", DataType.INTERVAL)),
                List.of(row("id", 1L, "x", new Interval(1, 2, 3))));
        final var partitioned = new DeltaWriter(DeltaOptions.builder().partitions(List.of("x")).build());
        final var storage = new MemoryStorage();
        failsWith(partitioned.write(storage, ROOT, flat), Kind.UNSUPPORTED,
                "Delta cannot partition by the interval column x");
        failsWith(partitioned.write(storage, ROOT, flat.schema(), Stream.of(Result.ok(flat))), Kind.UNSUPPORTED,
                "Delta cannot partition by the interval column x");
        assertEquals(0, storage.list(ROOT, true).count());
    }

    @Test
    void testAnIntervalInAListOrMapAndADataFileOfPlainBinaryAreRefused() {
        final var list = table(schema(Field.nested("l", DataType.LIST, List.of(Field.of("element",
                DataType.INTERVAL)))), List.of(row("l", List.of(new Interval(1, 0, 0)))));
        failsWith(WRITER.write(new MemoryStorage(), ROOT, list), Kind.UNSUPPORTED,
                "Delta marks an interval only on a field, not on the element of a list or map");
        // A marked column whose data file holds other bytes (another engine's binary append) is CORRUPT.
        final var storage = new MemoryStorage();
        parquet(storage, "b.parquet", table(schema(Field.of("x", DataType.BINARY)), List.of(row("x", new byte[16]))));
        commit(storage, 0, protocol(1, 2, null, null), metadata(schema(Field.of("x", DataType.INTERVAL))),
                add("b.parquet"));
        failsWith(READER.read(storage, ROOT, ScanOptions.defaults()), Kind.CORRUPT, "x");
        // The mark on a type other than binary is metadata, not a type.
        final var marked = schema(Field.of("y", DataType.STRING).withMetadata(Map.of(Schemas.INTERVAL, true)));
        assertEquals(DataType.STRING, Schemas.fromJSON(Schemas.toJSON(marked)).fields().getFirst().type());
    }
}
