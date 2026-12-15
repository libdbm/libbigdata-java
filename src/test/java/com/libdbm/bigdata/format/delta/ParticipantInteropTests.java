package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.format.delta.internal.DeltaParticipant;
import com.libdbm.bigdata.format.delta.internal.Pin;
import com.libdbm.bigdata.format.delta.internal.Stager;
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
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.format.delta.DeleteTests.id;
import static com.libdbm.bigdata.format.delta.MutationTests.rows;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * delta-rs ({@code deltalake} 1.6.0 in {@code python3 -I}) reads the commit a transaction's Delta participant wrote
 * over a commit made since its pin: the rows, and the transaction's {@code txn}. Skipped when python3 with deltalake
 * is not found.
 */
@Tag("interop")
@Timeout(120)
class ParticipantInteropTests {

    /**
     * delta-rs prints the sorted ids of the table argv[1] and the version of its {@code tx1} transaction; deltalake
     * 1.6.0 never exits normally after reading.
     */
    private static final String READ = """
            import json, os, sys
            from deltalake import DeltaTable
            t = DeltaTable(sys.argv[1])
            print(json.dumps({"rows": sorted(t.to_pyarrow_table().column("id").to_pylist()),
                              "txn": t.transaction_version("tx1")}), flush=True)
            os._exit(0)
            """;

    @TempDir
    private Path directory;

    /**
     * The last line {@code script} prints with {@code argument}, as JSON.
     */
    private static Object python(final String script, final String argument) {
        try {
            final var probe = new ProcessBuilder("python3", "-I", "-c", "import deltalake").redirectErrorStream(true)
                    .redirectOutput(Redirect.DISCARD).start();
            assumeTrue(probe.waitFor() == 0, "python3 with deltalake not available");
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
    void testDeltaRsReadsATransactionsCommit() {
        final var storage = new LocalStorage();
        final var root = Location.file(directory.resolve("t").toString());
        ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, root, rows(1, 2)));
        final var pin = new Pin(storage, root, ok(new DeltaLog(storage, root).snapshot(null, null)));
        final var mutations = Stager.mutations(storage, root, DeltaOptions.defaults(), pin);
        ok(mutations.delete(id(value -> value == 1), null));
        ok(mutations.insert(rows(3)));
        // A commit outside the transaction, disjoint from it.
        ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, root, rows(4)));
        final var participant = DeltaParticipant.of(pin, storage, root, DeltaCoordinator.filesystem(3), "tx1");
        ok(participant.prepare());
        ok(participant.commit());
        assertEquals(Map.of("rows", List.of(2L, 3L, 4L), "txn", 0L), python(READ, root.toString()));
    }
}
