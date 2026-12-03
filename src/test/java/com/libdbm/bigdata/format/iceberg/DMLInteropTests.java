package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.iceberg.DeleteTests.STORAGE;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.constant;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.data;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.ids;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.mutations;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.range;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.read;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.rows;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.text;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.write;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Three engines read the tables this library's mutations leave (48 runs): Spark (pyspark 4.1.1 with the Iceberg 1.10
 * runtime from the Ivy cache, under a JDK 21), pyiceberg 0.11.1 and the {@code duckdb} command (1.5.5, with its
 * {@code iceberg} extension loaded with autoinstall off) read the same rows as this library from the table each of 16
 * cases leaves, its three of merged manifests with the minimum count to merge set to 3. Nothing is installed: each
 * engine is skipped, saying why, when it is missing, and the two cases over a table Spark writes are skipped without
 * Spark. The tools' helpers here are shared with {@code DuckDBTests} and {@code SparkTests}.
 */
@Tag("interop")
@Timeout(600)
class DMLInteropTests {

    /**
     * The Iceberg runtime, found by glob, the one Spark 4.1 loads.
     */
    static final String JAR = "~/.ivy2*/jars/org.apache.iceberg_iceberg-spark-runtime-4.0_2.13-1.10.0.jar";

    /**
     * A Spark session with argv[1] its JDK, a Hadoop catalog {@code local} at argv[2] and times at UTC; the script
     * appended to it runs with {@code spark} in scope.
     */
    static final String SPARK = """
            import os, sys, glob, json
            os.environ["JAVA_HOME"] = sys.argv[1]
            jar = glob.glob(os.path.expanduser("%s"))[0]
            from pyspark.sql import SparkSession
            spark = (SparkSession.builder.master("local[1]").config("spark.jars", jar)
                .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                .config("spark.sql.extensions",
                        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
                .config("spark.sql.catalog.local.type", "hadoop")
                .config("spark.sql.catalog.local.warehouse", sys.argv[2]).getOrCreate())
            spark.sparkContext.setLogLevel("ERROR")
            """.formatted(JAR);
    /**
     * Loads DuckDB's extension, never installing it, and reads times at UTC.
     */
    static final String LOAD = "SET autoinstall_known_extensions = false;\nLOAD iceberg;\nSET TimeZone = 'UTC';\n";
    /**
     * Why Spark is skipped.
     */
    static final String SPARKLESS = "it needs pyspark in python3, the Iceberg runtime " + JAR + " and a JDK 21 "
            + "(Spark's Hadoop fails on Java 25)";
    /**
     * Spark writes the {@code spark_deletes} table, as each table of argv[3].
     */
    private static final String DELETES = SPARK + """
            for name in json.loads(sys.argv[3]):
                spark.sql(f\"""CREATE TABLE local.ns.{name} (id BIGINT, name STRING, p BIGINT)
                    USING iceberg PARTITIONED BY (p)
                    TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read',
                                   'write.update.mode'='merge-on-read')\""")
                spark.sql(f"INSERT INTO local.ns.{name} SELECT id, concat('n', id), id % 3 FROM range(0, 6)")
                spark.sql(f"INSERT INTO local.ns.{name} SELECT id, concat('n', id), id % 3 FROM range(6, 12)")
                spark.sql(f"DELETE FROM local.ns.{name} WHERE id IN (1, 7)")
            spark.stop()
            """;
    /**
     * Each engine's read: argv[3] the tables (each name's root and newest metadata file), argv[4] whether
     * pyiceberg reads them, Spark reading them when argv[1] is a JDK; prints each engine's rows, or its error.
     */
    private static final String READ = """
            import os, sys, json, glob
            tables = json.loads(sys.argv[3])
            def text(r):
                return f"{r['id']} {r['name']} {r['p']}"
            readers = {}
            if sys.argv[1]:
            """ + SPARK.lines().skip(1).map(line -> "    " + line + "\n").reduce("", String::concat) + """
                readers["spark"] = lambda t: sorted(text(r.asDict())
                                                    for r in spark.read.format("iceberg").load(t["root"]).collect())
            if sys.argv[4] == "pyiceberg":
                from pyiceberg.table import StaticTable
                readers["pyiceberg"] = lambda t: sorted(
                    text(r) for r in StaticTable.from_metadata(t["metadata"]).scan().to_arrow().to_pylist())
            out = {}
            for name, t in tables.items():
                out[name] = {}
                for engine, read in readers.items():
                    try:
                        out[name][engine] = read(t)
                    except Exception as error:
                        out[name][engine] = ["error: " + str(error).split("\\n")[0][:300]]
            if sys.argv[1]:
                spark.stop()
            print("RESULT " + json.dumps(out))
            """;
    private static final Map<String, Boolean> AVAILABLE = new ConcurrentHashMap<>();
    /**
     * The cases, by name: each builds its table at the root given.
     */
    private static final Map<String, Consumer<Path>> CASES = new LinkedHashMap<>();
    /**
     * The cases that start from the table Spark writes.
     */
    private static final List<String> SPARKS = new ArrayList<>();
    /**
     * The rows this library reads from each table, by case.
     */
    private static final Map<String, List<String>> OURS = new LinkedHashMap<>();

    /**
     * The rows Spark and pyiceberg read from each table, by case and engine.
     */
    private static final Map<String, Map<String, List<String>>> THEIRS = new LinkedHashMap<>();

    /**
     * Each case's root.
     */
    private static final Map<String, Path> ROOTS = new LinkedHashMap<>();
    @TempDir
    static Path temporary;

    static {
        CASES.put("appends, manifests merged", root -> {
            write(at(root), rows(0, 1));
            Tables.properties(root, Map.of("commit.manifest.min-count-to-merge", "3"));
            for (var i = 2L; i < 8; i++) {
                write(at(root), rows(i));
            }
        });
        CASES.put("appends, manifests merged, partitioned", root -> {
            write(at(root), rows(0, 1), "p");
            Tables.properties(root, Map.of("commit.manifest.min-count-to-merge", "3"));
            for (var i = 2L; i < 8; i++) {
                write(at(root), rows(i), "p");
            }
        });
        CASES.put("manifests merged after a merge-on-read delete", root -> {
            write(at(root), rows(0, 1, 2));
            Tables.properties(root, Map.of("write.delete.mode", "merge-on-read", "commit.manifest.min-count-to-merge",
                    "3"));
            ok(mutations(at(root)).delete(ids(id -> id == 1), null));
            for (var i = 3L; i < 8; i++) {
                write(at(root), rows(i));
            }
        });
        CASES.put("delete, merge-on-read", root -> {
            write(at(root), rows(range(10)));
            Tables.properties(root, Map.of("write.delete.mode", "merge-on-read"));
            ok(mutations(at(root)).delete(ids(id -> id % 2 == 1), null));
        });
        CASES.put("delete, merge-on-read, partitioned", root -> {
            write(at(root), rows(range(12)), "p");
            Tables.properties(root, Map.of("write.delete.mode", "merge-on-read"));
            ok(mutations(at(root)).delete(ids(id -> id < 5 || id == 11), null));
            // A second delete adds to the first.
            ok(mutations(at(root)).delete(ids(id -> id == 6), null));
        });
        CASES.put("delete, copy-on-write, partitioned", root -> {
            write(at(root), rows(range(12)), "p");
            write(at(root), rows(40, 41));
            ok(mutations(at(root)).delete(ids(id -> id % 4 == 1 || id == 41), null));
        });
        CASES.put("delete, copy-on-write over merge-on-read deletes", root -> {
            write(at(root), rows(0, 1, 2));
            write(at(root), rows(10, 11, 12));
            Tables.properties(root, Map.of("write.delete.mode", "merge-on-read"));
            ok(mutations(at(root)).delete(ids(id -> id == 1 || id == 11), null));
            Tables.properties(root, Map.of("write.delete.mode", "copy-on-write"));
            ok(mutations(at(root)).delete(ids(id -> id == 2), null));
        });
        CASES.put("replace, three files by one, an append since", root -> {
            for (var i = 0L; i < 3; i++) {
                write(at(root), rows(i * 3, i * 3 + 1, i * 3 + 2));
            }
            final var base = ReplaceTests.current(root);
            final var removed = List.copyOf(data(at(root)));
            write(at(root), rows(20));
            ok(new IcebergWriter(IcebergOptions.defaults()).replace(STORAGE, at(root), base, List.of(ReplaceTests.file(
                    root.resolve("data"), "compacted.parquet", ReplaceTests.identified(range(9)))), removed));
        });
        CASES.put("replace over merge-on-read deletes", root -> {
            write(at(root), rows(range(6)));
            write(at(root), rows(6, 7, 8));
            Tables.properties(root, Map.of("write.delete.mode", "merge-on-read"));
            ok(mutations(at(root)).delete(ids(id -> id == 1 || id == 7), null));
            ok(new IcebergWriter(IcebergOptions.defaults()).replace(STORAGE, at(root), ReplaceTests.current(root),
                    List.of(ReplaceTests.file(root.resolve("data"), "compacted.parquet", ReplaceTests.identified(0, 2,
                            3, 4, 5, 6, 8))),
                    List.copyOf(data(at(root)))));
        });
        for (final var mode : List.of("copy-on-write", "merge-on-read")) {
            CASES.put("update, " + mode + ", moving partitions", root -> {
                write(at(root), rows(range(12)), "p");
                Tables.properties(root, Map.of("write.update.mode", mode));
                ok(mutations(at(root)).update(ids(id -> id % 4 == 0), Map.of("p", constant("p", 9)), null));
            });
        }
        CASES.put("update, bucket spec", root -> {
            write(at(root), rows(range(12)));
            Tables.respec(root, List.of(List.of("id", "bucket[4]", "id_bucket")));
            ok(mutations(at(root)).update(ids(id -> id < 3), Map.of("id", chunk -> Columns.values("id",
                    DataType.INT64,
                    chunk.column("id").value().orElseThrow().values().stream().map(id -> (Long) id + 100)
                            .toList())),
                    null));
        });
        for (final var mode : List.of("copy-on-write", "merge-on-read")) {
            CASES.put("merge, " + mode, root -> {
                write(at(root), rows(range(12)), "p");
                Tables.properties(root, Map.of("write.merge.mode", mode));
                ok(mutations(at(root)).merge(rows(2, 5, 8, 20), List.of("id"), Map.of("p",
                        (target, source) -> constant("p", 9).apply(target)), false, true));
                ok(mutations(at(root)).merge(rows(1, 30), List.of("id"), null, true, true));
            });
        }
        for (final var mode : List.of("copy-on-write", "merge-on-read")) {
            final var name = "update over Spark position deletes, " + mode;
            SPARKS.add(name);
            CASES.put(name, root -> {
                Tables.properties(root, Map.of("write.update.mode", mode));
                ok(mutations(at(root)).update(ids(id -> id < 6 || id == 10), Map.of("name", text("name",
                        (chunk, i) -> "u")), null));
            });
        }
        CASES.put("files under two specs", root -> {
            write(at(root), rows(0, 1, 2, 3, 4, 5), "p");
            Tables.respec(root, List.of(List.of("id", "bucket[4]", "id_bucket")));
            write(at(root), rows(6, 7, 8, 9));
            Tables.properties(root, Map.of("write.delete.mode", "merge-on-read"));
            ok(mutations(at(root)).delete(ids(id -> id % 2 == 0), null));
        });
        CASES.put("SQL UPDATE, DELETE, MERGE and INSERT", root -> {
            write(at(root), rows(range(6)), "p");
            final var source = root + "-source.parquet";
            ok(new ParquetWriter(ParquetOptions.defaults()).write(DeleteTests.STORAGE, Location.file(source),
                    rows(4, 9)));
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()))) {
                ok(engine.execute("UPDATE '" + root + "' SET name = CONCAT('u', name) WHERE id < 2"));
                ok(engine.execute("DELETE FROM '" + root + "' WHERE id = 3"));
                ok(engine.execute("MERGE INTO '" + root + "' t USING '" + source + "' s ON t.id = s.id "
                        + "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"));
                ok(engine.execute("INSERT INTO '" + root + "' VALUES (20, 'v', 2)"));
            }
        });
    }

    private static Location at(final Path root) {
        return Location.file(root.toString());
    }

    @BeforeAll
    static void setup() throws IOException {
        final var directory = temporary.toRealPath();
        final var java = spark();
        if (java != null) {
            // Spark's table, here changed and read in place.
            final var names = SPARKS.stream().map(name -> "t" + List.copyOf(CASES.keySet()).indexOf(name)).toList();
            python(DELETES, java, directory.resolve("spark").toString(), JSON.write(names));
        }
        var index = 0;
        for (final var entry : CASES.entrySet()) {
            final var root = SPARKS.contains(entry.getKey())
                    ? directory.resolve("spark/ns/t" + index) : directory.resolve("t" + index);
            index++;
            if (SPARKS.contains(entry.getKey()) && java == null) {
                continue;
            }
            entry.getValue().accept(root);
            ROOTS.put(entry.getKey(), root);
            OURS.put(entry.getKey(), read(at(root)).rows().stream().map(row -> row.get("id") + " " + row.get("name")
                    + " " + row.get("p")).sorted().toList());
        }
        final var iceberg = available("python3", "-I", "-c", "import pyiceberg, pyarrow");
        if (java == null && !iceberg) {
            return;
        }
        final var listing = new LinkedHashMap<String, Object>();
        ROOTS.forEach((name, root) -> listing.put(name, Map.of("root", root.toString(), "metadata",
                Tables.latest(root).toString())));
        final var lines = python(READ, java == null ? "" : java, directory.resolve("read").toString(),
                JSON.write(listing), iceberg ? "pyiceberg" : "");
        final var result = lines.stream().filter(line -> line.startsWith("RESULT ")).findFirst().orElseThrow();
        @SuppressWarnings("unchecked")
        final var read = (Map<String, Map<String, List<String>>>) ok(JSON.parse(result.substring(7)));
        THEIRS.putAll(read);
    }

    static Stream<Arguments> cases() {
        return CASES.keySet().stream()
                .flatMap(name -> Stream.of("spark", "pyiceberg", "duckdb").map(engine -> Arguments.of(engine, name)));
    }

    /**
     * DuckDB's rows of the table at {@code root}, sorted, or the error.
     */
    private static List<String> scan(final Path root) {
        final var run = run(LOAD + "SELECT id, name, p FROM iceberg_scan('" + root + "', allow_moved_paths = true);\n",
                List.of("duckdb", "-list", "-noheader", "-separator", " "));
        return run.code() == 0 ? run.lines().stream().sorted().toList() : List.of("error: " + run.errors());
    }

    // --- The tools, shared with DuckDBTests and SparkTests -------------------------------------------------------

    /**
     * Whether {@code command} runs and exits 0, asked once.
     */
    static boolean available(final String... command) {
        return AVAILABLE.computeIfAbsent(String.join(" ", command), ignored -> {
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
        });
    }

    /**
     * The home of a JDK 21 when pyspark, the Iceberg runtime and that JDK are all present, or null.
     */
    static String spark() {
        if (!available("python3", "-I", "-c", "import pyspark")
                || !available("python3", "-I", "-c", "import glob, os, sys; sys.exit(not glob.glob(os.path."
                        + "expanduser('" + JAR + "')))")
                || !available("/usr/libexec/java_home", "-F", "-v", "21")) {
            return null;
        }
        return run("", List.of("/usr/libexec/java_home", "-F", "-v", "21")).lines().getFirst().strip();
    }

    /**
     * Skips the test unless the {@code duckdb} command loads its {@code iceberg} extension.
     */
    static void duckdb() {
        assumeTrue(available("duckdb", "-c", LOAD), "DuckDB's iceberg extension does not load in the duckdb command: "
                + "DuckDB is missing, or the extension is not in its extension directory for its version (this test "
                + "never installs it)");
    }

    /**
     * The lines {@code duckdb} prints for the statements {@code sql}, after {@link #LOAD}, asserting success.
     */
    static List<String> duckdb(final String sql) {
        final var run = run(LOAD + sql + ";\n", List.of("duckdb", "-list", "-noheader", "-separator", "\t"));
        assertEquals(0, run.code(), () -> sql + ": " + run.errors());
        return run.lines();
    }

    /**
     * The lines {@code script} prints in {@code python3 -I} with {@code arguments}, asserting success.
     */
    static List<String> python(final String script, final String... arguments) {
        final var command = new ArrayList<>(List.of("python3", "-I", "-c", script));
        command.addAll(List.of(arguments));
        final var run = run("", command);
        assertEquals(0, run.code(), run::errors);
        return run.lines();
    }

    /**
     * Runs {@code command} with {@code input} on its stdin, waiting at most 400 seconds.
     */
    static Run run(final String input, final List<String> command) {
        try {
            final var process = new ProcessBuilder(command).start();
            final var output = CompletableFuture.supplyAsync(() -> drain(process.getInputStream()));
            final var errors = CompletableFuture.supplyAsync(() -> drain(process.getErrorStream()));
            try (var stdin = process.getOutputStream()) {
                stdin.write(input.getBytes(StandardCharsets.UTF_8));
            }
            if (!process.waitFor(400, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                throw new AssertionError(command.getFirst() + " did not finish");
            }
            return new Run(process.exitValue(), output.join().lines().toList(), errors.join());
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(error);
        }
    }

    private static String drain(final InputStream stream) {
        try (stream) {
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    @ParameterizedTest(name = "{0} reads the table {1} leaves")
    @MethodSource("cases")
    void testEngineReadsTheTableNameLeaves(final String engine, final String name) {
        switch (engine) {
            case "spark" -> assumeTrue(spark() != null, "Spark is not available: " + SPARKLESS);
            case "pyiceberg" -> assumeTrue(available("python3", "-I", "-c", "import pyiceberg, pyarrow"),
                    "pyiceberg or pyarrow is not available in python3");
            default -> duckdb();
        }
        assumeTrue(ROOTS.containsKey(name), "Spark is not available to write the table: " + SPARKLESS);
        final var theirs = engine.equals("duckdb") ? scan(ROOTS.get(name)) : THEIRS.get(name).get(engine);
        assertEquals(OURS.get(name), theirs);
    }

    /**
     * A finished command: its exit code, the lines it printed and its standard error.
     */
    record Run(int code, List<String> lines, String errors) {
    }
}
