package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.iceberg.internal.Schemas;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * An INTERVAL column in an Iceberg table: declared {@code fixed[16]}, its field id listed in the table property
 * {@code libbigdata.interval}, its data files in the 16-byte Parquet form, and read back as INTERVAL at any depth,
 * through appends, a rewrite, a rename and a dropped field.
 */
@Timeout(120)
class IntervalTests {

    private static final LocalStorage STORAGE = new LocalStorage();
    private static final IcebergWriter WRITER = new IcebergWriter(IcebergOptions.defaults());
    private static final IcebergWriter APPENDER = new IcebergWriter(IcebergOptions.builder()
            .mode(IcebergWriteMode.APPEND).build());
    private static final IcebergReader READER = new IcebergReader(IcebergOptions.defaults());

    /**
     * Ids 1 to 9 depth first: id, x, s, s.iv, l, l.element, m, m.key, m.value; the intervals 2, 4, 6 and 9.
     */
    private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64), Field.of("x",
            DataType.INTERVAL), Field.nested("s", DataType.STRUCT, List.of(Field.of("iv", DataType.INTERVAL))),
            Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.INTERVAL))),
            Field.nested("m", DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT, List.of(
                    Field.of("key", DataType.STRING, false), Field.of("value", DataType.INTERVAL)))
                    .withNullable(false)))));

    @TempDir
    private Path directory;

    private static Table rows(final long... ids) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var id : ids) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("id", id);
            row.put("x", id == 0 ? null : new Interval((int) id, -2, 3_000_000L * id));
            row.put("s", Map.of("iv", new Interval(0, (int) id, -1L)));
            row.put("l", List.of(new Interval(1, 0, id)));
            row.put("m", Map.of("k", new Interval(0, 0, -id)));
            rows.add(row);
        }
        return ok(Table.rows("t", rows, SCHEMA));
    }

    private static List<Map<String, Object>> sorted(final Table table) {
        final var rows = new ArrayList<>(table.rows());
        rows.sort(Comparator.comparing(row -> (Long) row.get("id")));
        return rows;
    }

    /**
     * The fields of the current schema of the newest metadata, as mutable maps.
     */
    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> fields(final Map<String, Object> metadata) {
        final var schemas = (List<Map<String, Object>>) metadata.get("schemas");
        return (List<Map<String, Object>>) schemas.getLast().get("fields");
    }

    private Location root() {
        return Location.file(directory.resolve("t").toString());
    }

    /**
     * The newest metadata of the table.
     */
    private Map<?, ?> metadata() {
        try {
            return (Map<?, ?>) ok(JSON.parse(Files.readString(Tables.latest(directory.resolve("t"))), true));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * The table property naming the interval field ids.
     */
    private Object listed() {
        return ((Map<?, ?>) metadata().get("properties")).get(Schemas.INTERVAL);
    }

    @Test
    void testAnIntervalIsFixed16ListedByIdAtAnyDepthAndReadsBack() {
        ok(WRITER.write(STORAGE, root(), rows(0, 1, 2)));
        assertEquals("[2,4,6,9]", listed());
        final var schema = (Map<?, ?>) ((List<?>) metadata().get("schemas")).getLast();
        final var fields = (List<?>) schema.get("fields");
        assertEquals("fixed[16]", ((Map<?, ?>) fields.get(1)).get("type"));
        assertEquals("fixed[16]", ((Map<?, ?>) ((Map<?, ?>) fields.get(3)).get("type")).get("element"));
        final var table = ok(READER.read(STORAGE, root(), ScanOptions.defaults()));
        assertEquals(SCHEMA.names(), table.schema().names());
        assertEquals(DataType.INTERVAL, table.schema().get(1).type());
        assertEquals(Map.of(), table.schema().get(1).metadata());
        assertEquals(sorted(rows(0, 1, 2)), sorted(table));
        // An interval's bounds are not written: their byte order is not the interval's. Its counts are.
        final var file = DeleteTests.written(root()).getFirst();
        assertEquals(List.of(1), List.copyOf(file.lower().keySet()));
        assertEquals(1L, file.nulls().get(2));
    }

    @Test
    void testAppendsReadBackAndAFixedAppendIsAMismatchEitherWay() {
        ok(WRITER.write(STORAGE, root(), rows(1)));
        ok(APPENDER.write(STORAGE, root(), rows(2, 3)));
        assertEquals(sorted(rows(1, 2, 3)), sorted(ok(READER.read(STORAGE, root(), ScanOptions.defaults()))));
        // A fixed[16] BINARY column is not an interval column, nor the other way round.
        final var fixed = Field.of("x", DataType.BINARY).withMetadata(Map.of(ParquetWriter.FIXED, 16));
        final var flat = ok(Table.rows("t", List.of(Map.of("x", new byte[16])), new Schema(List.of(fixed))));
        final var other = Location.file(directory.resolve("f").toString());
        ok(WRITER.write(STORAGE, other, flat));
        failsWith(APPENDER.write(STORAGE, other, ok(Table.rows("t", List.of(Map.of("x", new Interval(1, 0, 0)))))),
                Kind.SCHEMA, "Iceberg append schema mismatch");
        final var intervals = Location.file(directory.resolve("i").toString());
        ok(WRITER.write(STORAGE, intervals, ok(Table.rows("t", List.of(Map.of("x", new Interval(1, 0, 0)))))));
        failsWith(APPENDER.write(STORAGE, intervals, flat), Kind.SCHEMA, "Iceberg append schema mismatch");
    }

    @Test
    void testARewriteKeepsTheIntervals() {
        final var root = root();
        ok(WRITER.write(STORAGE, root, rows(1, 2, 3)));
        ok(DeleteTests.mutations(root).delete(DeleteTests.ids(id -> id == 2), null));
        assertEquals(sorted(rows(1, 3)), sorted(ok(READER.read(STORAGE, root, ScanOptions.defaults()))));
        assertEquals("[2,4,6,9]", listed());
    }

    @Test
    void testARenameKeepsTheMarkAndADroppedFieldLeavesTheList() {
        final var path = directory.resolve("t");
        ok(WRITER.write(STORAGE, root(), rows(1)));
        // Another engine renames x and drops s: the property is the table's, keyed by id, so it is left as it was.
        Tables.patch(path, metadata -> {
            final var fields = fields(metadata);
            fields.get(1).put("name", "span");
            fields.remove(2);
        });
        final var table = ok(READER.read(STORAGE, root(), ScanOptions.defaults()));
        assertEquals(List.of("id", "span", "l", "m"), table.schema().names());
        assertEquals(DataType.INTERVAL, table.schema().get(1).type());
        assertEquals(new Interval(1, -2, 3_000_000L), table.rows().getFirst().get("span"));
        assertEquals("[2,4,6,9]", listed());
        // The next commit lists the intervals its schema holds: the dropped field's id leaves the list.
        ok(APPENDER.write(STORAGE, root(), table));
        assertEquals("[2,6,9]", listed());
        ok(new IcebergWriter(IcebergOptions.builder().mode(IcebergWriteMode.OVERWRITE).build()).write(STORAGE, root(),
                ok(Table.rows("t", List.of(Map.of("id", 1L))))));
        assertFalse(((Map<?, ?>) metadata().get("properties")).containsKey(Schemas.INTERVAL));
    }

    @Test
    void testAPartitionByAnIntervalIsRefused() {
        final var partitioned = new IcebergWriter(IcebergOptions.builder().partitions(List.of("x")).build());
        failsWith(partitioned.write(STORAGE, root(), rows(1)), Kind.UNSUPPORTED,
                "Iceberg table " + root() + " partitions by identity of x, a interval it does not take");
        assertFalse(Files.exists(directory.resolve("t")));
    }

    @Test
    void testAListedFieldOfAnotherTypeKeepsItsOwnAndAMalformedListIsCorrupt() {
        final var path = directory.resolve("t");
        ok(WRITER.write(STORAGE, root(), ok(Table.rows("t", List.of(Map.of("id", 1L))))));
        Tables.properties(path, Map.of(Schemas.INTERVAL, "[1]"));
        assertEquals(DataType.INT64, ok(READER.read(STORAGE, root(), ScanOptions.defaults())).schema().fields()
                .getFirst().type());
        Tables.properties(path, Map.of(Schemas.INTERVAL, "[\"id\"]"));
        failsWith(READER.read(STORAGE, root(), ScanOptions.defaults()), Kind.CORRUPT,
                "Iceberg property libbigdata.interval is not a JSON list of field ids");
        // A listed fixed[16] column whose data file holds plain fixed bytes (another engine's append) is CORRUPT.
        final var fixed = directory.resolve("f");
        final var field = Field.of("x", DataType.BINARY).withMetadata(Map.of(ParquetWriter.FIXED, 16));
        ok(WRITER.write(STORAGE, Location.file(fixed.toString()), ok(Table.rows("t", List.of(Map.of("x",
                new byte[16])), new Schema(List.of(field))))));
        Tables.properties(fixed, Map.of(Schemas.INTERVAL, "[1]"));
        failsWith(READER.read(STORAGE, Location.file(fixed.toString()), ScanOptions.defaults()), Kind.CORRUPT,
                "An Iceberg data file");
    }
}
