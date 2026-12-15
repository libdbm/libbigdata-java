package com.libdbm.bigdata.cli;

import com.libdbm.bigdata.cli.Main.Terminal;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaLog;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.StorageTransactionLog;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The CLI runs its statements through one session: a script may run {@code BEGIN}, {@code COMMIT} and
 * {@code ROLLBACK}, and a transaction left open when the script ends is rolled back.
 */
@Timeout(60)
class TransactionTests {

    @TempDir
    private Path temporary;

    private Path directory;

    private record Run(int code, String output, String error) {
    }

    @BeforeEach
    void setup() throws IOException {
        directory = temporary.toRealPath();
        final var rows = Table.rows("t", List.of(Map.<String, Object>of("n", 1L))).value();
        assertTrue(new DeltaWriter(DeltaOptions.defaults()).write(new LocalStorage(), Location.file(directory
                .resolve("d").toString()), rows).ok());
    }

    private Run script(final String text) throws IOException {
        final var file = Files.writeString(directory.resolve("s.sql"), text);
        final var log = new StorageTransactionLog(new MemoryStorage(), Location.parse("mem://log/transactions")
                .value());
        final var output = new ByteArrayOutputStream();
        final var error = new ByteArrayOutputStream();
        final var code = Main.run(List.of("--root", directory.toString(), "-o", "csv", "-f", file.toString()),
                new ByteArrayInputStream(new byte[0]), output, new PrintStream(error, true, StandardCharsets.UTF_8),
                Terminal.NO, EngineOptions.builder().directory(directory.resolve("spill")).transactions(log).build());
        return new Run(code, output.toString(StandardCharsets.UTF_8), error.toString(StandardCharsets.UTF_8));
    }

    private List<Long> versions() {
        return new DeltaLog(new LocalStorage(), Location.file(directory.resolve("d").toString())).versions().value();
    }

    /**
     * The files under the table's directory, the log aside.
     */
    private long files() throws IOException {
        try (Stream<Path> found = Files.walk(directory.resolve("d"))) {
            return found.filter(Files::isRegularFile).filter(file -> !file.toString().contains("_delta_log")).count();
        }
    }

    @Test
    void testARolledBackTransactionLeavesTheTable() throws IOException {
        final var run = script("CREATE TABLE t AS SELECT 1 AS n;\nBEGIN;\nINSERT INTO t VALUES (2);\n"
                + "INSERT INTO 'd' VALUES (2);\nROLLBACK;\nSELECT n FROM t ORDER BY n;\n");
        assertEquals(0, run.code(), run.error());
        assertTrue(run.output().endsWith("n\n1\n"), run.output());
        assertEquals(List.of(0L), versions());
        assertEquals(1, files());
    }

    @Test
    void testACommittedTransactionChangesTheTable() throws IOException {
        final var run = script("CREATE TABLE t AS SELECT 1 AS n;\nBEGIN;\nINSERT INTO t VALUES (2);\n"
                + "INSERT INTO 'd' VALUES (2);\nCOMMIT;\nSELECT n FROM t ORDER BY n;\n");
        assertEquals(0, run.code(), run.error());
        assertTrue(run.output().endsWith("n\n1\n2\n"), run.output());
        assertEquals(List.of(0L, 1L), versions());
    }

    @Test
    void testATransactionOpenAtTheEndIsRolledBack() throws IOException {
        final var run = script("BEGIN;\nINSERT INTO 'd' VALUES (2);\n");
        assertEquals(0, run.code(), run.error());
        assertEquals(List.of(0L), versions());
        // What it staged is deleted.
        assertEquals(1, files());
    }
}
