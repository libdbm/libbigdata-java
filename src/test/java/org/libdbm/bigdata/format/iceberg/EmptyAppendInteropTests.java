package org.libdbm.bigdata.format.iceberg;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.libdbm.bigdata.scan.ScanOptions;
import org.libdbm.bigdata.storage.LocalStorage;
import org.libdbm.bigdata.storage.Location;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * A pyiceberg table after an empty write reads, pyiceberg 0.11 writing the manifest list of an empty first append, and
 * of an overwrite with no rows, as one Avro block of 0 records, which the Avro specification allows. Each test is
 * skipped when python3 with pyiceberg and pyarrow is not found.
 */
@Tag("interop")
@Timeout(120)
class EmptyAppendInteropTests {

    @TempDir
    private Path directory;

    // The ids of the table pyiceberg leaves after operations, each a line of Python on the table t, read here.
    private List<Object> ids(final String operations) {
        final var root = directory.toString();
        final var script = """
                import json, os
                import pyarrow as pa
                from pyiceberg.catalog.sql import SqlCatalog
                from pyiceberg.schema import Schema
                from pyiceberg.types import NestedField, LongType
                os.makedirs("%1$s/wh", exist_ok=True)
                cat = SqlCatalog("d", uri="sqlite:///%1$s/cat.db", warehouse="file://%1$s/wh")
                cat.create_namespace("ns")
                t = cat.create_table("ns.t", schema=Schema(
                    NestedField(1, "id", LongType(), required=False)))
                empty = pa.table({"id": pa.array([], pa.int64())})
                rows = pa.table({"id": pa.array([1, 2], pa.int64())})
                %2$s
                print(json.dumps({}))
                """.formatted(root, operations);
        try {
            final var probe = new ProcessBuilder("python3", "-I", "-c", "import pyiceberg, pyarrow")
                    .redirectErrorStream(true).redirectOutput(Redirect.DISCARD).start();
            assumeTrue(probe.waitFor() == 0, "python3 with pyiceberg and pyarrow not available");
            final var process = new ProcessBuilder("python3", "-I", "-c", script).redirectErrorStream(true).start();
            process.getOutputStream().close();
            final var output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertEquals(0, process.waitFor(), output);
        } catch (final IOException error) {
            assumeTrue(false, "python3 not available: " + error.getMessage());
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(error);
        }
        final var table = ok(new IcebergReader(IcebergOptions.defaults()).read(new LocalStorage(),
                Location.file(root + "/wh/ns/t"), ScanOptions.defaults()));
        final var ids = new ArrayList<Object>(table.column("id").value().orElseThrow().values());
        ids.sort(null);
        return ids;
    }

    @Test
    void testATableWhoseFirstAppendIsEmptyReads() {
        assertEquals(List.of(1L, 2L), ids("t.append(empty)\nt.append(rows)"));
    }

    @Test
    void testATableOverwrittenWithNoRowsReadsEmpty() {
        assertEquals(List.of(), ids("t.append(rows)\nt.overwrite(empty)"));
    }
}
