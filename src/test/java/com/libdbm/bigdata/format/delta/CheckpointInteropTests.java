package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaLog.Domain;
import com.libdbm.bigdata.format.delta.DeltaLog.Protocol;
import com.libdbm.bigdata.format.delta.DeltaLog.Transaction;
import com.libdbm.bigdata.format.delta.internal.Checkpoints;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.ids;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * delta-rs ({@code deltalake} 1.6.0 in {@code python3 -I}), Spark
 * ({@code pyspark} 4.1.1 with the delta-spark 4.1 jars of the Ivy cache, under a JDK 21 or 17) and DuckDB (the
 * {@code duckdb} command with its {@code delta} extension, never installed here) read a table written here through the
 * Parquet checkpoint written every 10 commits, with the commits it covers deleted, so only the checkpoint can give
 * them the table; and delta-rs keeps its {@code txn} and its table's description through a
 * checkpoint written here. Each engine is a run of its own, skipped when its tool is not found.
 */
@Tag("interop")
@Timeout(300)
class CheckpointInteropTests {

    private static final Map<String, Boolean> AVAILABLE = new ConcurrentHashMap<>();

    /**
     * The delta-spark 4.1 jars (for Spark 4.1) this machine holds, found by glob.
     */
    private static final List<String> DELTA = List.of("~/.ivy2*/jars/io.delta_delta-spark_2.13-4.1.0.jar",
            "~/.ivy2*/jars/io.delta_delta-storage-4.1.0.jar");

    /**
     * delta-rs prints the sorted ids of the table argv[1]; deltalake 1.6.0 never exits normally after reading.
     */
    private static final String RS = """
            import json, os, sys
            from deltalake import DeltaTable
            print("RESULT " + json.dumps(sorted(DeltaTable(sys.argv[1]).to_pyarrow_table().column("id").to_pylist())),
                  flush=True)
            os._exit(0)
            """;

    /**
     * Spark prints the sorted ids of the table argv[1], under the JDK argv[2] with the jars argv[3].
     */
    private static final String SPARK = """
            import glob, json, os, sys
            os.environ["JAVA_HOME"] = sys.argv[2]
            jars = ",".join(glob.glob(os.path.expanduser(name))[0] for name in json.loads(sys.argv[3]))
            from pyspark.sql import SparkSession
            spark = (SparkSession.builder.master("local[1]").config("spark.jars", jars)
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                     .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                     .getOrCreate())
            spark.sparkContext.setLogLevel("ERROR")
            try:
                print("RESULT " + json.dumps(sorted(r["id"] for r in spark.read.format("delta").load(sys.argv[1])
                                                    .collect())), flush=True)
            finally:
                spark.stop()
            """;

    /**
     * delta-rs writes a one-row table argv[1] with a description and an application transaction.
     */
    private static final String TXN = """
            import os, sys, pyarrow as pa
            from deltalake import write_deltalake, CommitProperties, Transaction
            write_deltalake(sys.argv[1], pa.table({"id": pa.array([0], pa.int64())}), description="hello table",
                            commit_properties=CommitProperties(app_transactions=[Transaction("app1", 42)]))
            print("RESULT []", flush=True)
            os._exit(0)
            """;

    /**
     * delta-rs prints the transaction version of {@code app1}, the description and the rows of the table argv[1].
     */
    private static final String KEPT = """
            import json, os, sys
            from deltalake import DeltaTable
            t = DeltaTable(sys.argv[1])
            print("RESULT " + json.dumps({"txn": t.transaction_version("app1"), "description": t.metadata().description,
                                          "rows": t.to_pyarrow_table().num_rows}), flush=True)
            os._exit(0)
            """;

    /**
     * Loads DuckDB's extension, never installing it.
     */
    private static final String LOAD = "SET autoinstall_known_extensions = false; LOAD delta;";

    @TempDir
    Path temporary;

    private Path directory;

    /**
     * Skips the test unless {@code command} runs and exits 0.
     */
    private static void available(final String... command) {
        final var key = String.join(" ", command);
        assumeTrue(AVAILABLE.computeIfAbsent(key, ignored -> {
            try {
                final var process = new ProcessBuilder(command).redirectErrorStream(true)
                        .redirectOutput(Redirect.DISCARD).start();
                return process.waitFor() == 0;
            } catch (final IOException error) {
                return false;
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
                return false;
            }
        }), key + " not available");
    }

    /**
     * The home of a JDK Spark 4.1 runs on, 21 or 17 (its Hadoop fails on Java 25), or a skip.
     */
    private static String spark() {
        available("python3", "-I", "-c", "import pyspark");
        available("python3", "-I", "-c", "import glob, os, sys, json; sys.exit(0 if all(glob.glob(os.path"
                + ".expanduser(name)) for name in json.loads(sys.argv[1])) else 1)", JSON.write(DELTA));
        final var home = Stream.of("21", "17").map(version -> {
            final var lines = run(List.of("/usr/libexec/java_home", "-F", "-v", version), null, false);
            return lines.isEmpty() ? null : lines.getFirst().strip();
        }).filter(Objects::nonNull).findFirst();
        assumeTrue(home.isPresent(), "no Java 21 or 17 for Spark");
        return home.get();
    }

    private static String drain(final InputStream stream) {
        try (stream) {
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * The lines {@code command} prints, {@code input} written to it; when {@code checked}, after asserting that it
     * exited 0, else none when it did not.
     */
    private static List<String> run(final List<String> command, final String input, final boolean checked) {
        try {
            final var process = new ProcessBuilder(command).start();
            final var output = CompletableFuture.supplyAsync(() -> drain(process.getInputStream()));
            final var errors = CompletableFuture.supplyAsync(() -> drain(process.getErrorStream()));
            try (var stdin = process.getOutputStream()) {
                if (input != null) {
                    stdin.write(input.getBytes(StandardCharsets.UTF_8));
                }
            }
            if (!process.waitFor(240, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                throw new AssertionError(command.getFirst() + " did not finish");
            }
            if (checked) {
                assertEquals(0, process.exitValue(), () -> command.getFirst() + ": " + errors.join());
            }
            if (process.exitValue() != 0) {
                return List.of();
            }
            return output.join().lines().toList();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(error);
        }
    }

    /**
     * The JSON list a Python {@code script} prints on its line starting {@code RESULT }.
     */
    private static Object result(final String script, final String... arguments) {
        final var command = new ArrayList<>(List.of("python3", "-I", "-c", script));
        command.addAll(List.of(arguments));
        final var lines = run(command, null, true);
        final var line = lines.stream().filter(text -> text.startsWith("RESULT ")).findFirst()
                .orElseThrow(() -> new AssertionError("no result: " + lines));
        return ok(JSON.parse(line.substring(7)));
    }

    /**
     * The ids {@code engine} reads from the table at {@code root}, or a skip without the engine.
     */
    private static Object engine(final String engine, final Path root) {
        return switch (engine) {
            case "delta-rs" -> {
                available("python3", "-I", "-c", "import deltalake, pyarrow");
                yield result(RS, root.toString());
            }
            case "spark" -> result(SPARK, root.toString(), spark(), JSON.write(DELTA));
            default -> {
                available("duckdb", "-c", LOAD);
                yield run(List.of("duckdb", "-list", "-noheader"), LOAD + "\nSELECT id FROM delta_scan('" + root
                        + "') ORDER BY id;\n", true).stream().map(Long::parseLong).toList();
            }
        };
    }

    @BeforeEach
    void setup() throws IOException {
        directory = temporary.toRealPath();
    }

    @ParameterizedTest
    @ValueSource(strings = {"delta-rs", "spark", "duckdb"})
    void testEveryEngineReadsTheTableFromItsCheckpoint(final String engine) throws IOException {
        final var root = directory.resolve("t");
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64), Field.of("p", DataType.STRING)));
        final var writer = new DeltaWriter(DeltaOptions.builder().partitions(List.of("p")).build());
        for (var i = 0L; i < 12; i++) {
            ok(writer.write(LOCAL, location(root), ok(Table.rows("t", List.of(Map.of("id", i, "p", "p" + i % 3)),
                    schema))));
        }
        assertTrue(Files.exists(root.resolve("_delta_log").resolve(Checkpoints.name(10))));
        for (var v = 0L; v < 10; v++) {
            Files.delete(root.resolve("_delta_log").resolve(Replay.name(v)));
        }
        final var expected = LongStream.range(0, 12).boxed().toList();
        assertEquals(expected, ids(read(root, null)));
        assertEquals(expected, engine(engine, root), engine);
    }

    /**
     * A table of V2 checkpoints written here: twelve writes with the {@code v2}
     * option, a checkpoint at 11 with its files in sidecars of five, the commits before 11 and the checkpoint at 10
     * deleted, so an engine has only the V2 checkpoint and its sidecars. Not delta-rs: deltalake 1.6.0 refuses any
     * table declaring the {@code v2Checkpoint} reader feature, delta-spark's own included.
     */
    @ParameterizedTest
    @ValueSource(strings = {"spark", "duckdb"})
    void testEveryEngineReadsATableOfV2CheckpointsWithSidecars(final String engine) throws IOException {
        final var root = directory.resolve("v2");
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64), Field.of("p", DataType.STRING)));
        final var writer = new DeltaWriter(DeltaOptions.builder().partitions(List.of("p")).v2(true).build());
        for (var i = 0L; i < 12; i++) {
            ok(writer.write(LOCAL, location(root), ok(Table.rows("t", List.of(Map.of("id", i, "p", "p" + i % 3)),
                    schema))));
        }
        final var log = root.resolve("_delta_log");
        Checkpoints.write(LOCAL, ok(location(root).child("_delta_log")), ok(new DeltaLog(LOCAL, location(root))
                .snapshot(null, null)), 5);
        for (var v = 0L; v < 11; v++) {
            Files.delete(log.resolve(Replay.name(v)));
        }
        try (var files = Files.list(log)) {
            for (final var file : files.filter(path -> path.getFileName().toString().startsWith("%020d.checkpoint"
                    .formatted(10L))).toList()) {
                Files.delete(file);
            }
        }
        final var expected = LongStream.range(0, 12).boxed().toList();
        assertEquals(expected, ids(read(root, null)));
        assertEquals(expected, engine(engine, root), engine);
    }

    @Test
    void testDeltaRsKeepsItsTxnAndDescriptionThroughACheckpoint() {
        available("python3", "-I", "-c", "import deltalake, pyarrow");
        final var root = directory.resolve("txn");
        result(TXN, root.toString());
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64)));
        for (var i = 1L; i <= 10; i++) {
            ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(root), ok(Table.rows("t",
                    List.of(Map.of("id", i)), schema))));
        }
        assertTrue(Files.exists(root.resolve("_delta_log").resolve(Checkpoints.name(10))));
        assertEquals(Map.of("txn", 42L, "description", "hello table", "rows", 11L), result(KEPT, root.toString()));
    }

    /**
     * A table holding a {@code txn} and a {@code domainMetadata} committed here, read by Spark from its commits and
     * then from a checkpoint after a later append, with the commits before it deleted.
     */
    @Test
    void testSparkReadsATableWithATransactionAndADomain() {
        final var root = directory.resolve("domain");
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64)));
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(root), ok(Table.rows("t",
                List.of(Map.of("id", 0L)), schema))));
        final var log = new DeltaLog(LOCAL, location(root));
        ok(log.commit(1, List.of(new Protocol(1, 7, null, List.of("appendOnly", "invariants", "domainMetadata")),
                new Transaction("app", 3, 100L), new Domain("app.index", "{\"files\":[]}", false))));
        final var spark = spark();
        assertEquals(List.of(0L), result(SPARK, root.toString(), spark, JSON.write(DELTA)));
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(root), ok(Table.rows("t",
                List.of(Map.of("id", 1L)), schema))));
        ok(log.checkpoint(2));
        for (var v = 0L; v < 2; v++) {
            ok(LOCAL.delete(location(root.resolve("_delta_log").resolve(Replay.name(v)))));
        }
        assertEquals(List.of(0L, 1L), result(SPARK, root.toString(), spark, JSON.write(DELTA)));
    }
}
