package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.format.iceberg.internal.IcebergParticipant;
import com.libdbm.bigdata.format.iceberg.internal.Pin;
import com.libdbm.bigdata.format.iceberg.internal.Stager;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.format.iceberg.DeleteTests.ids;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.rows;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * pyiceberg 0.11 reads the metadata a transaction's Iceberg participant published, its staged snapshots rebased onto
 * a commit made since its pin: the rows, and each snapshot naming the transaction. Skipped when python3 with
 * pyiceberg and pyarrow is not found.
 */
@Tag("interop")
@Timeout(120)
class ParticipantInteropTests {

    /**
     * pyiceberg prints the sorted ids of the table whose metadata is argv[1], the transaction each snapshot names,
     * and whether each snapshot's sequence number is above its parent's.
     */
    private static final String READ = """
            import json, sys
            from pyiceberg.table import StaticTable
            t = StaticTable.from_metadata(sys.argv[1])
            snapshots = {s.snapshot_id: s for s in t.metadata.snapshots}
            ordered = all(s.parent_snapshot_id is None or s.sequence_number > snapshots[s.parent_snapshot_id]
                          .sequence_number for s in t.metadata.snapshots)
            print(json.dumps({"rows": sorted(r["id"] for r in t.scan().to_arrow().to_pylist()),
                              "transactions": [s.summary.additional_properties.get("transaction")
                                               for s in t.metadata.snapshots],
                              "ordered": ordered}))
            """;

    @TempDir
    private Path directory;

    /**
     * The last line {@code script} prints with {@code argument}, as JSON.
     */
    private static Object python(final String script, final String argument) {
        try {
            final var probe = new ProcessBuilder("python3", "-I", "-c", "import pyiceberg, pyarrow")
                    .redirectErrorStream(true).redirectOutput(Redirect.DISCARD).start();
            assumeTrue(probe.waitFor() == 0, "python3 with pyiceberg and pyarrow not available");
            final var process = new ProcessBuilder("python3", "-I", "-c", script, argument).redirectErrorStream(true)
                    .start();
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
    void testPyicebergReadsARebasedTransaction() {
        final var storage = new LocalStorage();
        final var path = directory.resolve("t");
        final var root = Location.file(path.toString());
        final var options = IcebergOptions.defaults();
        final var backend = IcebergBackend.filesystem();
        ok(new IcebergWriter(options).write(storage, root, rows(1, 2)));
        final var pin = new Pin(ok(backend.current(storage, root, false)).orElseThrow());
        final var mutations = Stager.mutations(storage, root, options, pin);
        ok(mutations.delete(ids(id -> id == 1), null));
        ok(mutations.insert(rows(3)));
        // A commit outside the transaction, disjoint from it: the staged snapshots are rebased onto it.
        ok(new IcebergWriter(options).write(storage, root, rows(4)));
        final var participant = IcebergParticipant.of(pin, storage, root, backend, options, "tx1");
        ok(participant.prepare());
        ok(participant.commit());
        // The two snapshots the writer committed name no transaction.
        final var transactions = Arrays.asList(null, null, "tx1", "tx1");
        assertEquals(Map.of("rows", List.of(2L, 3L, 4L), "transactions", transactions, "ordered", true),
                python(READ, Tables.latest(path).toString()));
    }
}
