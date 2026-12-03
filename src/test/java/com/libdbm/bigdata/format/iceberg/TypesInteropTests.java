package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * An append to a pyiceberg table with {@code decimal(12, 2)}, {@code fixed[4]} and {@code uuid} columns lands
 * and pyiceberg reads every row, a value of another length is refused, and the table copied to a new one declares
 * the {@code uuid} and the {@code fixed} column, which pyiceberg reads; and pyiceberg reads an INTERVAL column
 * written here as {@code fixed[16]}. Skipped when python3 with pyiceberg and pyarrow is not found.
 */
@Tag("interop")
@Timeout(120)
class TypesInteropTests {

    private static final LocalStorage STORAGE = new LocalStorage();
    private static final IcebergWriter WRITER = new IcebergWriter(IcebergOptions.defaults());
    private static final IcebergReader READER = new IcebergReader(IcebergOptions.defaults());

    @TempDir
    private Path directory;

    /**
     * The last line {@code script} prints, as JSON.
     */
    private static Object python(final String script) {
        try {
            final var probe = new ProcessBuilder("python3", "-I", "-c", "import pyiceberg, pyarrow, sqlalchemy")
                    .redirectErrorStream(true).redirectOutput(Redirect.DISCARD).start();
            assumeTrue(probe.waitFor() == 0, "python3 with pyiceberg and pyarrow not available");
            final var process = new ProcessBuilder("python3", "-I", "-c", script).redirectErrorStream(true).start();
            process.getOutputStream().close();
            final var output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertEquals(0, process.waitFor(), output);
            final var lines = output.strip().split("\n");
            return ok(JSON.parse(lines[lines.length - 1], true));
        } catch (final IOException error) {
            assumeTrue(false, "python3 not available: " + error.getMessage());
            return null;
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(error);
        }
    }

    /**
     * pyiceberg's rows of the table at {@code table}, read from its newest metadata file.
     */
    private static Object rows(final Path table) {
        final var newest = Tables.latest(table);
        return python("""
                import json
                from pyiceberg.table import StaticTable
                t = StaticTable.from_metadata("%s")
                rows = t.scan().to_arrow().to_pylist()
                print(json.dumps(sorted([[r["id"], str(r["d"]), r["f"].hex(), str(r["u"])] for r in rows])))
                """.formatted(newest));
    }

    private static Table row(final Table existing, final long id, final long cents, final byte[] fixed,
            final String uuid) {
        return ok(Table.rows("t", List.of(Map.of("id", id, "d", new Decimal(BigInteger.valueOf(
                cents), 2), "f", fixed, "u", UUID.fromString(uuid))), existing.schema()));
    }

    @Test
    void testAnAppendToATableOfDecimalFixedAndUUIDColumns() {
        final var root = directory.toString();
        python("""
                import json, os, uuid, decimal
                import pyarrow as pa
                from pyiceberg.catalog.sql import SqlCatalog
                from pyiceberg.schema import Schema
                from pyiceberg.types import NestedField, LongType, DecimalType, FixedType, UUIDType
                os.makedirs("%1$s/wh", exist_ok=True)
                cat = SqlCatalog("d", uri="sqlite:///%1$s/cat.db", warehouse="file://%1$s/wh")
                cat.create_namespace("ns")
                t = cat.create_table("ns.t", schema=Schema(
                    NestedField(1, "id", LongType(), required=False),
                    NestedField(2, "d", DecimalType(12, 2), required=False),
                    NestedField(3, "f", FixedType(4), required=False),
                    NestedField(4, "u", UUIDType(), required=False)))
                t.append(pa.Table.from_pylist([{"id": 1, "d": decimal.Decimal("1.50"), "f": b"abcd",
                    "u": uuid.UUID("00000000-0000-0000-0000-000000000001").bytes}], schema=t.schema().as_arrow()))
                print(json.dumps({}))
                """.formatted(root));
        final var table = directory.resolve("wh/ns/t");
        final var location = Location.file(table.toString());
        final var existing = ok(READER.read(STORAGE, location, ScanOptions.defaults()));
        ok(WRITER.write(STORAGE, location, row(existing, 2, 225, new byte[]{1, 2, 3, 4},
                "00000000-0000-0000-0000-000000000002")));
        assertEquals(List.of(List.of(1L, "1.50", "61626364", "00000000-0000-0000-0000-000000000001"),
                List.of(2L, "2.25", "01020304", "00000000-0000-0000-0000-000000000002")), rows(table));
        // A value of another length is refused, not written.
        failsWith(WRITER.write(STORAGE, location, row(existing, 3, 100, new byte[]{1},
                "00000000-0000-0000-0000-000000000003")), Kind.INVALID, "fixed[4]");

        // A copy into a new table declares the uuid and the fixed column.
        final var copy = directory.resolve("copy");
        ok(WRITER.write(STORAGE, Location.file(copy.toString()), ok(READER.read(STORAGE, location,
                ScanOptions.defaults()))));
        assertEquals(2, ((List<?>) rows(copy)).size());
    }

    /**
     * pyiceberg reads an INTERVAL column written here as the {@code fixed[16]} its schema declares, each
     * value the 16 bytes of months, days and micros (little endian), at the top and as a list's element.
     */
    @Test
    void testPyicebergReadsAnIntervalColumnAsFixed16() {
        final var table = directory.resolve("intervals");
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64), Field.of("x", DataType.INTERVAL),
                Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.INTERVAL)))));
        final var rows = new ArrayList<Map<String, Object>>();
        rows.add(Map.of("id", 1L, "x", new Interval(1, -2, 3), "l", List.of(new Interval(0, 1, -1))));
        final var empty = new HashMap<String, Object>();
        empty.put("id", 2L);
        rows.add(empty);
        ok(WRITER.write(STORAGE, Location.file(table.toString()), ok(Table.rows("t", rows, schema))));
        assertEquals(List.of("fixed[16]", "list<fixed[16]>", List.of(List.of(1L, "01000000feffffff0300000000000000",
                List.of("0000000001000000ffffffffffffffff")), Arrays.asList(2L, null, null))),
                python("""
                        import json
                        from pyiceberg.table import StaticTable
                        t = StaticTable.from_metadata("%s")
                        fields = t.schema().fields
                        rows = sorted(t.scan().to_arrow().to_pylist(), key=lambda r: r["id"])
                        hexed = lambda v: None if v is None else v.hex()
                        print(json.dumps([str(fields[1].field_type), str(fields[2].field_type), [[r["id"], hexed(r["x"]),
                            None if r["l"] is None else [hexed(v) for v in r["l"]]] for r in rows]]))
                        """
                        .formatted(Tables.latest(table))));
    }
}
