package org.libdbm.bigdata.format.iceberg;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.scan.ScanOptions;
import org.libdbm.bigdata.storage.LocalStorage;
import org.libdbm.bigdata.storage.Location;
import org.libdbm.bigdata.util.JSON;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * An append to a pyiceberg 0.11 table partitioned by identity on a
 * {@code timestamp} and a {@code timestamptz} column writes the partition record as pyiceberg does, the
 * {@code timestamp} field {@code "adjust-to-utc": false} and the {@code timestamptz} one {@code true}, as the Iceberg
 * spec's Avro mapping has them, and pyiceberg reads every row. Skipped when python3
 * with pyiceberg, pyarrow and fastavro is not found.
 */
@Tag("interop")
@Timeout(120)
class CommitInteropTests {

    @TempDir
    private Path directory;

    /**
     * The last line {@code script} prints, as JSON.
     */
    private static Object python(final String script) {
        try {
            final var probe = new ProcessBuilder("python3", "-I", "-c",
                    "import pyiceberg, pyarrow, sqlalchemy, fastavro").redirectErrorStream(true)
                    .redirectOutput(Redirect.DISCARD).start();
            assumeTrue(probe.waitFor() == 0, "python3 with pyiceberg, pyarrow and fastavro not available");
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

    @Test
    void testATimestampPartitionFieldIsNotAdjustedToUTC() {
        final var root = directory.toString();
        python("""
                import json, os, datetime
                import pyarrow as pa
                from pyiceberg.catalog.sql import SqlCatalog
                from pyiceberg.schema import Schema
                from pyiceberg.partitioning import PartitionSpec, PartitionField
                from pyiceberg.transforms import IdentityTransform
                from pyiceberg.types import NestedField, LongType, TimestampType, TimestamptzType
                os.makedirs("%1$s/wh", exist_ok=True)
                cat = SqlCatalog("d", uri="sqlite:///%1$s/cat.db", warehouse="file://%1$s/wh")
                cat.create_namespace("ns")
                schema = Schema(NestedField(1, "id", LongType(), required=False),
                                NestedField(2, "ts", TimestampType(), required=False),
                                NestedField(3, "tz", TimestamptzType(), required=False))
                spec = PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "ts"),
                                     PartitionField(3, 1001, IdentityTransform(), "tz"))
                t = cat.create_table("ns.t", schema=schema, partition_spec=spec)
                t.append(pa.Table.from_pylist([{"id": 1, "ts": datetime.datetime(2024, 1, 1, 12),
                    "tz": datetime.datetime(2024, 1, 1, 12, tzinfo=datetime.timezone.utc)}], schema=schema.as_arrow()))
                print(json.dumps({}))
                """.formatted(root));
        final var table = directory.resolve("wh/ns/t");
        final var location = Location.file(table.toString());
        final var storage = new LocalStorage();
        final var reader = new IcebergReader(IcebergOptions.defaults());
        final var existing = ok(reader.read(storage, location, ScanOptions.defaults()));
        final var at = Instant.parse("2024-01-02T12:00:00Z");
        ok(new IcebergWriter(IcebergOptions.defaults()).write(storage, location, ok(Table.rows("t",
                List.of(Map.<String, Object>of("id", 2L, "ts", at, "tz", at)), existing.schema()))));
        final var read = python("""
                import json, fastavro
                from pyiceberg.table import StaticTable
                t = StaticTable.from_metadata("%s")
                snapshot = t.current_snapshot()
                kinds = {}
                for manifest in snapshot.manifests(t.io):
                    if manifest.added_snapshot_id != snapshot.snapshot_id:
                        continue
                    with open(manifest.manifest_path.removeprefix("file://"), "rb") as handle:
                        for field in fastavro.reader(handle).writer_schema["fields"]:
                            if field["name"] == "data_file":
                                for inner in field["type"]["fields"]:
                                    if inner["name"] == "partition":
                                        for part in inner["type"]["fields"]:
                                            kinds[part["name"]] = part["type"][1].get("adjust-to-utc")
                rows = sorted(r["id"] for r in t.scan().to_arrow().to_pylist())
                print(json.dumps({"kinds": kinds, "rows": rows}))
                """.formatted(Tables.latest(table)));
        assertEquals(Map.of("kinds", Map.of("ts", false, "tz", true), "rows", List.of(1L, 2L)), read);
    }
}
