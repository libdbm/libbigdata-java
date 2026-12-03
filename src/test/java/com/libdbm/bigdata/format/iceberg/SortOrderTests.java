package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * {@link IcebergOptions#sort}: a commit records the order as the table's default, adding it with the next
 * {@code order-id} or reusing an equal one; a commit with none keeps the table's; a column it cannot sort by is
 * INVALID and nothing is committed. Rows are not reordered.
 */
@Timeout(60)
class SortOrderTests {

    private static final Field ID = Field.of("id", DataType.INT64, false);
    private static final Field NAME = Field.of("name", DataType.STRING, false);
    private static final List<SortField> FIRST = List.of(SortField.ascending("id"), new SortField("name", true, false));
    private static final List<SortField> SECOND = List.of(new SortField("name", false, false));

    private final MemoryStorage storage = new MemoryStorage();
    private final Location root = ok(Location.parse("mem://test/t"));

    private static Table rows(final long id) {
        return table(List.of(ID, NAME), List.of(List.of(id), List.of("n" + id)));
    }

    private void write(final List<SortField> sort, final Table rows) {
        ok(new IcebergWriter(IcebergOptions.builder().sort(sort).build()).write(storage, root, rows));
    }

    private Map<String, Object> json() {
        return WriterTests.current(storage, root).json();
    }

    private List<String> files() {
        return storage.list(root, true).map(entry -> ok(entry).location().toString()).sorted().toList();
    }

    private static Map<String, Object> field(final long source, final String direction, final String nulls) {
        return Map.of("transform", "identity", "source-id", source, "direction", direction, "null-order", nulls);
    }

    @Test
    void testATableIsCreatedWithItsSortOrder() {
        write(FIRST, rows(1));
        final var json = json();
        assertEquals(1L, json.get("default-sort-order-id"));
        assertEquals(List.of(Map.of("order-id", 0L, "fields", List.of()), Map.of("order-id", 1L, "fields",
                List.of(field(1, "asc", "nulls-first"), field(2, "desc", "nulls-last")))), json.get("sort-orders"));
    }

    @Test
    void testAnotherOrderIsAddedAndAnEqualOneReused() {
        write(FIRST, rows(1));
        write(SECOND, rows(2));
        assertEquals(2L, json().get("default-sort-order-id"));
        assertEquals(3, ((List<?>) json().get("sort-orders")).size());
        write(FIRST, rows(3));
        assertEquals(1L, json().get("default-sort-order-id"));
        assertEquals(3, ((List<?>) json().get("sort-orders")).size());
    }

    @Test
    void testAWriteWithNoOrderKeepsTheTables() {
        write(FIRST, rows(1));
        write(List.of(), rows(2));
        assertEquals(1L, json().get("default-sort-order-id"));
        assertEquals(2, ((List<?>) json().get("sort-orders")).size());
        assertEquals(2, WriterTests.read(storage, root).size());
    }

    @Test
    void testAnUnsortableColumnIsInvalidAndNothingIsCommitted() {
        final var point = Field.nested("point", DataType.STRUCT, List.of(Field.of("x", DataType.INT64)));
        final var span = Field.of("span", DataType.INTERVAL, true);
        final var wide = table(List.of(ID, point, span), List.of(List.of(1L), List.of(Map.of("x", 2L)),
                Arrays.asList((Object) null)));
        ok(new IcebergWriter(IcebergOptions.defaults()).write(storage, root, wide));
        final var before = json();
        final var files = files();
        for (final var column : List.of("missing", "point", "span")) {
            final var options = IcebergOptions.builder().sort(List.of(SortField.ascending(column))).build();
            failsWith(new IcebergWriter(options).write(storage, root, wide), Kind.INVALID, column);
            assertEquals(before, json(), column);
            assertEquals(files, files(), column);
        }
    }

    @Test
    void testPyicebergReadsTheSortOrder(@TempDir final Path directory) {
        assumeTrue(DMLInteropTests.available("python3", "-I", "-c", "import pyiceberg"),
                "pyiceberg is not available in python3");
        final var table = directory.resolve("t");
        ok(new IcebergWriter(IcebergOptions.builder().sort(FIRST).build()).write(new LocalStorage(),
                Location.file(table.toString()), rows(1)));
        final var lines = DMLInteropTests.python("""
                import sys
                from pyiceberg.table import StaticTable
                order = StaticTable.from_metadata(sys.argv[1]).sort_order()
                print(order.order_id)
                for field in order.fields:
                    print(field.source_id, field.transform, field.direction.value, field.null_order.value)
                """, Tables.latest(table).toString());
        assertEquals(List.of("1", "1 identity asc nulls-first", "2 identity desc nulls-last"), lines);
    }

    @Test
    void testAColumnNamedTwiceIsInvalid() {
        final var options = IcebergOptions.builder().sort(List.of(SortField.ascending("id"),
                new SortField("id", true, true))).build();
        failsWith(options.check(), Kind.INVALID, "IcebergOptions.sort names column \"id\" twice");
    }
}
