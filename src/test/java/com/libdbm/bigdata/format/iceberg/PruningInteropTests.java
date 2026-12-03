package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.iceberg.internal.Transform;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * This library prunes tables pyiceberg 0.11 wrote by their bucket and day partitions, which checks the bucket hash
 * and the bounds' forms against another writer's, and keeps a file whose column pyiceberg wrote no metrics for
 * (metrics mode {@code none}). Each test is skipped when python3 with pyiceberg and pyarrow is not found.
 */
@Tag("interop")
@Timeout(120)
class PruningInteropTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    @TempDir
    private Path directory;

    /**
     * Runs {@code statements}, Python on the pyiceberg catalog {@code catalog} of a warehouse here.
     */
    private void pyiceberg(final String statements) {
        final var root = directory.toString();
        final var script = """
                import os, datetime
                import pyarrow as pa
                from pyiceberg.catalog.sql import SqlCatalog
                from pyiceberg.schema import Schema
                from pyiceberg.partitioning import PartitionSpec, PartitionField
                from pyiceberg.transforms import BucketTransform, DayTransform
                from pyiceberg.types import NestedField, LongType, TimestampType
                os.makedirs("%1$s/wh", exist_ok=True)
                catalog = SqlCatalog("p", uri="sqlite:///%1$s/cat.db", warehouse="file://%1$s/wh")
                catalog.create_namespace("ns")
                %2$s
                """.formatted(root, statements);
        try {
            final var probe = new ProcessBuilder("python3", "-I", "-c", "import pyiceberg, pyarrow, sqlalchemy")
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
    }

    /**
     * The ids {@code where} selects from table {@code ns.t}, sorted, and the Parquet footers its run read.
     */
    private List<Long> ids(final String where, final long[] footers) {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
            final var before = Counters.current().footers.get();
            final var table = ok(engine.execute("SELECT id FROM '" + directory.resolve("wh/ns/t") + "' WHERE "
                    + where));
            footers[0] = Counters.current().footers.get() - before;
            final var ids = new ArrayList<Long>();
            for (final var id : table.column("id").value().orElseThrow().values()) {
                ids.add((Long) id);
            }
            ids.sort(null);
            return ids;
        }
    }

    /**
     * Ids 0 to 63 under bucket[16] of id and day of ts (four days), with no metrics for ts: id bounds overlap across
     * buckets, so only the hash rules files out, and only the day partition bounds ts.
     */
    @Test
    void testATableBucketedAndPartitionedByDayIsPruned() {
        pyiceberg("""
                schema = Schema(NestedField(1, "id", LongType(), required=False),
                                NestedField(2, "ts", TimestampType(), required=False))
                spec = PartitionSpec(PartitionField(1, 1000, BucketTransform(16), "id_bucket"),
                                     PartitionField(2, 1001, DayTransform(), "ts_day"))
                t = catalog.create_table("ns.t", schema=schema, partition_spec=spec,
                                         properties={"write.metadata.metrics.column.ts": "none"})
                start = datetime.datetime(2024, 1, 1, 12)
                t.append(pa.Table.from_pylist([{"id": i, "ts": start + datetime.timedelta(days=i % 4)}
                                               for i in range(64)], schema=schema.as_arrow()))
                """);
        final var bucket = new Transform.Bucket(16);
        final var footers = new long[1];
        assertEquals(List.of(40L), ids("id = 40", footers));
        assertEquals(1, footers[0]);
        final var last = LongStream.range(0, 64).filter(id -> id % 4 == 3).boxed().toList();
        assertEquals(last, ids("ts >= TIMESTAMP '2024-01-04 00:00:00'", footers));
        assertEquals(last.stream().map(id -> bucket.apply(id, DataType.INT64)).distinct().count(), footers[0]);
    }

    @Test
    void testAColumnWithNoMetricsIsNotPruned() {
        pyiceberg("""
                schema = Schema(NestedField(1, "id", LongType(), required=False),
                                NestedField(2, "x", LongType(), required=False))
                t = catalog.create_table("ns.t", schema=schema,
                                         properties={"write.metadata.metrics.column.x": "none"})
                t.append(pa.Table.from_pylist([{"id": 1, "x": 1}, {"id": 2, "x": 2}], schema=schema.as_arrow()))
                """);
        final var footers = new long[1];
        assertEquals(List.of(1L), ids("x = 1", footers));
        assertEquals(1, footers[0]);
    }
}
