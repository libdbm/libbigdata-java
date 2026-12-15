package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.delta.internal.Checkpoints;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.ProcessBuilder.Redirect;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.delta.DeleteTests.id;
import static com.libdbm.bigdata.format.delta.DeleteTests.mutations;
import static com.libdbm.bigdata.format.delta.MergeTests.pair;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.UpdateTests.set;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Interoperability with delta-rs ({@code deltalake} 1.6.0 and pyarrow 24 in {@code python3 -I}) and Spark
 * ({@code pyspark} 4.1.1, without delta-spark, so it reads the data files only), as the parquet and avro
 * {@code InteropTests} are with their tools: delta-rs and Spark read tables written here, and this library reads a
 * partitioned table delta-rs writes. delta-rs reads every scalar type written here
 * with the file statistics (decimal bounds as JSON numbers), reads a table with a checkpoint written here
 * and reads a table
 * of this library's appends and update over one of its own; this reader reads a delta-rs table at every version
 * through its deletes, updates, merges, compaction, Parquet checkpoint and overwrite, and a delta-rs
 * {@code timestamp_ntz} table. delta-rs 1.6.0 cannot write a column-mapped table ("column mapping writes
 * are not supported for CREATE TABLE with delta.columnMapping.mode yet", and the same for SET TBLPROPERTIES), so
 * the column-mapping read has no delta-rs test. Each test is skipped when its tool is not found.
 */
@Tag("interop")
@Timeout(300)
class InteropTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    private static final Map<String, Boolean> AVAILABLE = new ConcurrentHashMap<>();

    /**
     * Prints values in the form {@link #text(Object, Field)} writes, and {@code rows} prints a table's rows.
     */
    private static final String TEXT = """
            import sys, json, struct, datetime, decimal
            def text(v):
                if v is None:
                    return 'null'
                if isinstance(v, bool):
                    return 'true' if v else 'false'
                if isinstance(v, int):
                    return str(v)
                if isinstance(v, float):
                    return 'd' + struct.pack('>d', v).hex()
                if isinstance(v, str):
                    return json.dumps(v, ensure_ascii=False)
                if isinstance(v, bytes):
                    return 'x' + v.hex()
                if isinstance(v, decimal.Decimal):
                    return 'n' + format(v, 'f')
                if isinstance(v, datetime.datetime):
                    epoch = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc if v.tzinfo else None)
                    return 't' + str((v - epoch) // datetime.timedelta(microseconds=1))
                if isinstance(v, datetime.date):
                    return 't' + str((v - datetime.date(1970, 1, 1)).days * 86400000000)
                if isinstance(v, dict):
                    return '{' + ','.join(text(k) + ':' + text(x) for k, x in v.items()) + '}'
                if isinstance(v, list):
                    if v and all(isinstance(x, tuple) for x in v):
                        return text(dict(v))
                    return '[' + ','.join(text(x) for x in v) + ']'
                return 'unknown ' + repr(v)
            def rows(table):
                for r in sorted(table.to_pylist(), key=lambda r: r['id']):
                    print(';'.join(k + '=' + text(x) for k, x in sorted(r.items())))
            """;

    /**
     * The schema and rows of the nested table argv[1], as delta-rs reads them.
     */
    private static final String NESTED = """
            import sys, json
            from deltalake import DeltaTable
            table = DeltaTable(sys.argv[1])
            rows = sorted(table.to_pyarrow_table().to_pylist(), key=lambda r: r["id"])
            for r in rows:
                r["props"] = dict(r["props"])
            print(json.dumps({"schema": json.loads(table.schema().to_json()), "rows": rows}))
            """;

    /**
     * The columns and row count of the partitioned table argv[1], as delta-rs reads them.
     */
    private static final String PARTITIONED = """
            import sys, json
            from deltalake import DeltaTable
            t = DeltaTable(sys.argv[1]).to_pyarrow_table()
            print(json.dumps({"cols": t.column_names, "rows": t.num_rows}))
            """;

    /**
     * The partition values of the table argv[1], as delta-rs reads them.
     */
    private static final String VALUES = """
            import sys, json
            from deltalake import DeltaTable
            t = DeltaTable(sys.argv[1]).to_pyarrow_table().sort_by("id")
            print(json.dumps({"region": t.column("region").to_pylist(),
                              "d": [str(x) for x in t.column("d").to_pylist()]}))
            """;

    /**
     * The rows of the partitioned table argv[1] after its mutations, as delta-rs reads them.
     */
    private static final String DML = """
            import sys, json
            from deltalake import DeltaTable
            rows = sorted(DeltaTable(sys.argv[1]).to_pyarrow_table().to_pylist(), key=lambda r: r["id"])
            print(json.dumps({"rows": [[r["id"], r["region"], r["v"]] for r in rows]}))
            """;

    /**
     * The type, field metadata and values of the {@code TIME} column of the table argv[1], as delta-rs reads them.
     */
    private static final String TIME = """
            import sys, json
            from deltalake import DeltaTable
            table = DeltaTable(sys.argv[1])
            field = next(f for f in json.loads(table.schema().to_json())["fields"] if f["name"] == "t")
            rows = sorted(table.to_pyarrow_table().to_pylist(), key=lambda r: r["id"])
            print(json.dumps({"type": field["type"], "metadata": field["metadata"], "values": [r["t"] for r in rows]}))
            """;

    /**
     * Spark reads a table's {@code TIME} column: no delta-spark here, so Spark reads the table's data files.
     */
    private static final String SPARK = """
            import sys, json, os
            os.environ["JAVA_HOME"] = sys.argv[2]
            from pyspark.sql import SparkSession
            spark = (SparkSession.builder.master("local[1]").appName("validate")
                     .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC").getOrCreate())
            try:
                df = spark.read.parquet(sys.argv[1])
                rows = sorted(df.collect(), key=lambda r: r["id"])
                print("RESULT " + json.dumps({"type": df.schema["t"].dataType.simpleString(),
                                              "values": [r["t"] for r in rows]}))
            finally:
                spark.stop()
            """;

    /**
     * The delta-spark 4.1 jars (for Spark 4.1) this machine holds, found by glob as the Iceberg runtime is.
     */
    private static final List<String> DELTA = List.of("~/.ivy2*/jars/io.delta_delta-spark_2.13-4.1.0.jar",
            "~/.ivy2*/jars/io.delta_delta-storage-4.1.0.jar");

    /**
     * delta-spark writes the table argv[3] partitioned by {@code p} with a NULL, an empty string and {@code a}, and
     * reads the table argv[1]; prints the {@code partitionValues} it logged and the rows it read.
     */
    private static final String NULLS = """
            import sys, json, os, glob
            os.environ["JAVA_HOME"] = sys.argv[2]
            jars = ",".join(glob.glob(os.path.expanduser(name))[0] for name in json.loads(sys.argv[4]))
            from pyspark.sql import SparkSession
            spark = (SparkSession.builder.master("local[1]").config("spark.jars", jars)
                     .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                     .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                     .getOrCreate())
            spark.sparkContext.setLogLevel("ERROR")
            try:
                spark.sql(f"CREATE TABLE delta.`{sys.argv[3]}` (id BIGINT, p STRING) USING delta PARTITIONED BY (p)")
                spark.sql(f"INSERT INTO delta.`{sys.argv[3]}` VALUES (1, 'a'), (2, NULL), (3, '')")
                logged = []
                for name in sorted(glob.glob(sys.argv[3] + "/_delta_log/*.json")):
                    for line in open(name):
                        action = json.loads(line)
                        if "add" in action:
                            logged.append(action["add"]["partitionValues"])
                rows = sorted(([r["id"], r["p"]] for r in spark.read.format("delta").load(sys.argv[1]).collect()),
                              key=lambda r: r[0])
                print("RESULT " + json.dumps({"logged": logged, "rows": rows}))
            finally:
                spark.stop()
            """;

    /**
     * delta-spark reads the table argv[1]; prints its rows, each {@code [id, v]}, by id.
     */
    private static final String PACKED = """
            import sys, json, os, glob
            os.environ["JAVA_HOME"] = sys.argv[2]
            jars = ",".join(glob.glob(os.path.expanduser(name))[0] for name in json.loads(sys.argv[3]))
            from pyspark.sql import SparkSession
            spark = (SparkSession.builder.master("local[1]").config("spark.jars", jars)
                     .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                     .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                     .getOrCreate())
            spark.sparkContext.setLogLevel("ERROR")
            try:
                rows = sorted(([r["id"], r["v"]] for r in spark.read.format("delta").load(sys.argv[1]).collect()),
                              key=lambda r: r[0])
                print("RESULT " + json.dumps({"rows": rows}))
            finally:
                spark.stop()
            """;

    /**
     * delta-spark reads the table argv[1]; prints its schema and its rows, each {@code [id, u]} by id, {@code u} as
     * hexadecimal.
     */
    private static final String UUIDS = """
            import sys, json, os, glob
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
                frame = spark.read.format("delta").load(sys.argv[1])
                rows = sorted(([r["id"], None if r["u"] is None else bytes(r["u"]).hex()] for r in frame.collect()),
                              key=lambda r: r[0])
                print("RESULT " + json.dumps({"schema": frame.schema.simpleString(), "rows": rows}))
            finally:
                spark.stop()
            """;

    /**
     * The type and values of the decimal column of the table argv[1], as delta-rs reads them.
     */
    private static final String DECIMAL = """
            import sys, json
            from deltalake import DeltaTable
            t = DeltaTable(sys.argv[1]).to_pyarrow_table()
            print(json.dumps({"dec_type": str(t.schema.field("dec").type),
                              "dec": [str(x) for x in t.column("dec").to_pylist()]}))
            """;

    /**
     * delta-rs writes a table partitioned by {@code region} to argv[1].
     */
    private static final String REGIONS = """
            import sys
            import pyarrow as pa
            from deltalake import write_deltalake
            table = pa.table({"id": pa.array([1, 2, 3, 4], type=pa.int64()),
                              "region": pa.array(["us", "eu", "us", "eu"])})
            write_deltalake(sys.argv[1], table, partition_by=["region"])
            """;

    /**
     * The version, the rows (sorted by {@code id}) and each file's statistics of the table argv[1] (at version argv[2]
     * when given), as delta-rs reads them.
     */
    private static final String READ = TEXT + """
            import pyarrow
            from deltalake import DeltaTable
            table = DeltaTable(sys.argv[1], version=int(sys.argv[2])) if len(sys.argv) > 2 else DeltaTable(sys.argv[1])
            print('version ' + str(table.version()))
            rows(table.to_pyarrow_table())
            for action in sorted(pyarrow.table(table.get_add_actions(flatten=True)).to_pylist(),
                                 key=lambda a: text(a.get('min.id'))):
                print('stats ' + ';'.join(k + '=' + text(v) for k, v in sorted(action.items())
                                          if k.startswith(('min.', 'max.', 'null_count.')) or k == 'num_records'))
            """;

    /**
     * delta-rs writes a table of every scalar type and nested columns to argv[1], partitioned by {@code region} (a null
     * partition among them), then appends, deletes, updates, merges, compacts, checkpoints and overwrites it,
     * printing the rows of every version.
     */
    private static final String HISTORY = TEXT + """
            import pyarrow as pa
            from deltalake import write_deltalake, DeltaTable
            D = sys.argv[1]
            UTC = datetime.timezone.utc
            schema = pa.schema([("id", pa.int64()), ("b", pa.bool_()), ("i8", pa.int8()), ("i16", pa.int16()),
                ("i32", pa.int32()), ("f32", pa.float32()), ("f64", pa.float64()), ("s", pa.string()),
                ("y", pa.binary()), ("d", pa.date32()), ("ts", pa.timestamp("us", tz="UTC")),
                ("dec", pa.decimal128(10, 2)), ("region", pa.string()), ("l", pa.list_(pa.int64())),
                ("st", pa.struct([("a", pa.int64()), ("b", pa.string())])), ("m", pa.map_(pa.string(), pa.int64()))])
            def value(i, v):
                return None if i % 5 == 4 else v
            def batch(ids):
                columns = {
                    "id": ids,
                    "b": [value(i, i % 2 == 0) for i in ids],
                    "i8": [value(i, i - 64) for i in ids],
                    "i16": [value(i, -i * 300) for i in ids],
                    "i32": [value(i, i * 70000000 - 2000000000) for i in ids],
                    "f32": [value(i, i / 8 - 1) for i in ids],
                    "f64": [value(i, -i / 3) for i in ids],
                    "s": [value(i, "s" + str(i) + " é") for i in ids],
                    "y": [value(i, bytes([i, 255 - i])) for i in ids],
                    "d": [value(i, datetime.date(1969, 12, 25) + datetime.timedelta(days=i * 40)) for i in ids],
                    "ts": [value(i, datetime.datetime(1969, 12, 31, 23, 0, 0, i, tzinfo=UTC)
                                 + datetime.timedelta(hours=i * 7)) for i in ids],
                    "dec": [value(i, decimal.Decimal(i * 12345 - 30000) / 100) for i in ids],
                    "region": [["eu", "us", None][i % 3] for i in ids],
                    "l": [value(i, list(range(i % 4 + 1))) for i in ids],
                    "st": [value(i, {"a": i, "b": None if i % 2 else "b" + str(i)}) for i in ids],
                    "m": [value(i, [("k" + str(i), i)]) for i in ids],
                }
                return pa.table(columns, schema=schema)
            write_deltalake(D, batch(list(range(10))), partition_by=["region"])
            write_deltalake(D, batch(list(range(10, 20))), mode="append")
            DeltaTable(D).delete("id < 3")
            DeltaTable(D).update(predicate="id = 5", updates={"s": "'updated'", "region": "'ap'"})
            (DeltaTable(D).merge(batch([8, 30]), predicate="t.id = s.id", source_alias="s", target_alias="t")
                .when_matched_update_all().when_not_matched_insert_all().execute())
            DeltaTable(D).optimize.compact()
            DeltaTable(D).create_checkpoint()
            write_deltalake(D, batch([40, 41]), mode="append")
            write_deltalake(D, batch([50, 51, 52]), mode="overwrite")
            last = DeltaTable(D).version()
            for version in range(last + 1):
                print('version ' + str(version))
                rows(DeltaTable(D, version=version).to_pyarrow_table())
            """;

    /**
     * delta-rs writes two rows to argv[1] partitioned by {@code region}, one with an empty list, and updates the other
     * into another partition, rewriting the first's file; prints the rows delta-rs reads, then the rewritten file's
     * rows as pyarrow reads them.
     */
    private static final String EMPTY = TEXT + """
            import pyarrow as pa, pyarrow.parquet as pq
            from deltalake import write_deltalake, DeltaTable
            D = sys.argv[1]
            schema = pa.schema([("id", pa.int64()), ("region", pa.string()), ("l", pa.list_(pa.int64()))])
            write_deltalake(D, pa.table({"id": [5, 8], "region": [None, None], "l": [[0], []]}, schema=schema),
                            partition_by=["region"])
            table = DeltaTable(D)
            table.update(predicate="id = 5", updates={"region": "'ap'"})
            rows(DeltaTable(D).to_pyarrow_table())
            for line in open(D + "/_delta_log/00000000000000000001.json"):
                action = json.loads(line).get("add")
                if action and "HIVE" in action["path"]:
                    rows(pq.ParquetFile(D + "/" + action["path"]).read())
            """;

    /**
     * delta-rs writes a {@code timestamp_ntz} column to argv[1], and prints its rows.
     */
    private static final String NTZ = TEXT + """
            import pyarrow as pa
            from deltalake import write_deltalake, DeltaTable
            write_deltalake(sys.argv[1], pa.table({"id": pa.array([1, 2, 3], pa.int64()),
                "ts": pa.array([datetime.datetime(2021, 1, 2, 3, 4, 5, 678901), None,
                                datetime.datetime(1969, 12, 31, 23, 59, 59, 999999)], pa.timestamp("us"))}))
            table = DeltaTable(sys.argv[1])
            print(json.dumps(table.protocol().min_reader_version) + ' ' + json.dumps(table.protocol().reader_features))
            rows(table.to_pyarrow_table())
            """;

    @TempDir
    Path temporary;

    private Path directory;

    /**
     * Skips the test unless {@code command} runs and exits 0.
     */
    private static void available(final String... command) {
        final var key = String.join(" ", command);
        assumeTrue(AVAILABLE.computeIfAbsent(key, ignored -> probe(command)), key + " not available");
    }

    private static boolean probe(final String... command) {
        try {
            final var process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(Redirect.DISCARD)
                    .start();
            return process.waitFor() == 0;
        } catch (final IOException error) {
            return false;
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static void deltalake() {
        available("python3", "-I", "-c", "import deltalake, pyarrow");
    }

    /**
     * The home of a JDK Spark 4.1 runs on, 21 or 17 (its Hadoop calls {@code Subject.getSubject}, which fails on the
     * Java 25 the tests run on), skipping the test when there is none or no pyspark.
     */
    private static String spark() {
        available("python3", "-I", "-c", "import pyspark");
        final var home = Stream.of("21", "17").map(InteropTests::home).filter(Objects::nonNull).findFirst();
        assumeTrue(home.isPresent(), "no Java 21 or 17 for Spark");
        return home.get();
    }

    /**
     * The home of the JDK of {@code version} macOS's {@code java_home} finds, or null.
     */
    private static String home(final String version) {
        try {
            final var process = new ProcessBuilder("/usr/libexec/java_home", "-F", "-v", version)
                    .redirectError(Redirect.DISCARD).start();
            final var output = new String(drain(process.getInputStream()), StandardCharsets.UTF_8).strip();
            return process.waitFor() == 0 && !output.isEmpty() ? output : null;
        } catch (final IOException error) {
            return null;
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    private static byte[] drain(final InputStream stream) {
        try (stream) {
            return stream.readAllBytes();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * The lines {@code script} prints with {@code arguments}, after asserting that it succeeded. The script ends with
     * {@code os._exit}: deltalake 1.6.0 with pyarrow 24 never exits normally after {@code to_pyarrow_table}.
     */
    static List<String> python(final String script, final String... arguments) {
        final var command = new ArrayList<>(List.of("python3", "-I", "-c", script
                + "\nimport os as _os, sys as _sys\n_sys.stdout.flush()\n_os._exit(0)\n"));
        command.addAll(List.of(arguments));
        try {
            final var process = new ProcessBuilder(command).start();
            process.getOutputStream().close();
            final var output = CompletableFuture.supplyAsync(() -> drain(process.getInputStream()));
            final var errors = CompletableFuture.supplyAsync(() -> drain(process.getErrorStream()));
            if (!process.waitFor(240, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                throw new AssertionError("python3 did not finish");
            }
            assertEquals(0, process.exitValue(), () -> new String(errors.join(), StandardCharsets.UTF_8));
            return new String(output.join(), StandardCharsets.UTF_8).lines().toList();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(error);
        }
    }

    /**
     * The JSON object {@code script} prints on its line starting {@code RESULT }, or on its last line.
     */
    private static Map<?, ?> json(final String script, final String... arguments) {
        final var lines = python(script, arguments);
        final var line = lines.stream().filter(text -> text.startsWith("RESULT ")).map(text -> text.substring(7))
                .findFirst().orElse(lines.getLast());
        return (Map<?, ?>) ok(JSON.parse(line));
    }

    /**
     * {@code value} of {@code field} as {@link #TEXT} prints the value delta-rs reads.
     */
    private static String text(final Object value, final Field field) {
        return switch (value) {
            case null -> "null";
            case Boolean flag -> flag.toString();
            case Long number -> number.toString();
            case Double number -> "d" + HexFormat.of().toHexDigits(Double.doubleToRawLongBits(number));
            case String string -> JSON.write(string);
            case Decimal number -> "n" + new BigDecimal(number.unscaled(), number.scale()).toPlainString();
            case Instant at -> "t" + Conversions.micros(at);
            case Duration at -> String.valueOf(Conversions.micros(at));
            case byte[] bytes -> "x" + HexFormat.of().formatHex(bytes);
            case List<?> list -> list.stream().map(item -> text(item, field.children().getFirst()))
                    .collect(Collectors.joining(",", "[", "]"));
            case Map<?, ?> map when field.type() == DataType.STRUCT -> field.children().stream()
                    .map(child -> JSON.write(child.name()) + ":" + text(map.get(child.name()), child))
                    .collect(Collectors.joining(",", "{", "}"));
            case Map<?, ?> map -> map.entrySet().stream().map(entry -> text(entry.getKey(), field.children()
                    .getFirst().children().getFirst()) + ":" + text(entry.getValue(),
                            field.children().getFirst()
                                    .children().get(1)))
                    .collect(Collectors.joining(",", "{", "}"));
            default -> "?" + value.getClass().getSimpleName();
        };
    }

    /**
     * {@code table}'s rows as {@link #TEXT}'s {@code rows} prints them: sorted by {@code id}, columns by name.
     */
    private static List<String> rows(final Table table) {
        final var fields = table.schema().fields();
        return table.rows().stream().sorted(Comparator.comparing(row -> (Long) row.get("id"))).map(row -> {
            final var sorted = new TreeMap<String, String>();
            for (final var field : fields) {
                sorted.put(field.name(), text(row.get(field.name()), field));
            }
            return sorted.entrySet().stream().map(entry -> entry.getKey() + "=" + entry.getValue())
                    .collect(Collectors.joining(";"));
        }).toList();
    }

    private static Table read(final Location root, final Long version) {
        return ok(new DeltaReader(DeltaOptions.builder().version(version).build()).read(LOCAL, root,
                ScanOptions.defaults()));
    }

    /**
     * {@code rows} as a table of {@code fields}.
     */
    private static Table table(final List<Field> fields, final List<Map<String, Object>> rows) {
        return ReaderTests.table(new Schema(fields), rows);
    }

    /**
     * A field not nullable unless said.
     */
    private static Field field(final String name, final DataType type) {
        return Field.of(name, type, false);
    }

    /**
     * The values of {@code form}'s stored {@code TIME}s.
     */
    private static List<Object> values(final TimeForm form) {
        return form == TimeForm.MICROS ? Arrays.asList(33_300_000_000L, null, 86_399_000_005L)
                : Arrays.asList("09:15:00.000000", null, "23:59:59.000005");
    }

    /**
     * Every scalar type the writer stores, with extremes, nulls, -0.0 and NaN, in two appends.
     */
    private static List<Field> scalars() {
        return List.of(field("id", DataType.INT64), Field.of("b", DataType.BOOLEAN), Field.of("i8", DataType.INT8),
                Field.of("i16", DataType.INT16), Field.of("i32", DataType.INT32), Field.of("f32", DataType.FLOAT32),
                Field.of("f64", DataType.FLOAT64), Field.of("s", DataType.STRING), Field.of("y", DataType.BINARY),
                Field.of("d", DataType.DATE), Field.of("ts", DataType.TIMESTAMP), Field.decimal("dec", 10, 2),
                Field.decimal("big", 38, 6));
    }

    @BeforeEach
    void setup() throws IOException {
        directory = temporary.toRealPath();
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    private String path(final String name) {
        return directory.resolve(name).toString();
    }

    @Test
    void testDeltaRsReadsDeltaWithStructArrayAndMapColumns() {
        deltalake();
        final var fields = List.of(field("id", DataType.INT64),
                Field.nested("tags", DataType.LIST, List.of(Field.of("element", DataType.INT64)))
                        .withNullable(false),
                Field.nested("info", DataType.STRUCT, List.of(field("a", DataType.INT64), field("b",
                        DataType.STRING))).withNullable(false),
                Field.nested("props", DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT, List.of(
                        field("key", DataType.STRING), field("value", DataType.INT64))).withNullable(false)))
                        .withNullable(false));
        ok(WRITER.write(LOCAL, at("delta_nested"), table(fields, List.of(
                row("id", 1L, "tags", List.of(1L, 2L), "info", Map.of("a", 1L, "b", "x"), "props", Map.of("k1", 1L)),
                row("id", 2L, "tags", List.of(9L), "info", Map.of("a", 2L, "b", "y"), "props", Map.of("k2", 2L))))));
        final var result = json(NESTED, path("delta_nested"));
        final var types = new LinkedHashMap<Object, Object>();
        for (final var each : (List<?>) ((Map<?, ?>) result.get("schema")).get("fields")) {
            types.put(((Map<?, ?>) each).get("name"), ((Map<?, ?>) each).get("type"));
        }
        assertEquals("array", ((Map<?, ?>) types.get("tags")).get("type"));
        assertEquals("struct", ((Map<?, ?>) types.get("info")).get("type"));
        assertEquals("map", ((Map<?, ?>) types.get("props")).get("type"));
        assertEquals(List.of(
                Map.of("id", 1L, "tags", List.of(1L, 2L), "info", Map.of("a", 1L, "b", "x"), "props", Map.of("k1", 1L)),
                Map.of("id", 2L, "tags", List.of(9L), "info", Map.of("a", 2L, "b", "y"), "props", Map.of("k2", 2L))),
                result.get("rows"));
    }

    /**
     * delta-rs reads an INTERVAL column written here as the {@code binary} its schema declares, each value
     * the 16 bytes of months, days and micros (little endian), the mark kept in its field metadata.
     */
    @Test
    void testDeltaRsReadsAnIntervalColumnAsBinary() {
        deltalake();
        ok(WRITER.write(LOCAL, at("delta_interval"), table(List.of(field("id", DataType.INT64),
                Field.of("x", DataType.INTERVAL)),
                List.of(row("id", 1L, "x", new Interval(1, -2, 3)),
                        row("id", 2L, "x", null)))));
        final var result = json("""
                import sys, json
                from deltalake import DeltaTable
                table = DeltaTable(sys.argv[1])
                schema = json.loads(table.schema().to_json())
                arrow = table.to_pyarrow_table()
                rows = sorted(arrow.to_pylist(), key=lambda r: r["id"])
                print(json.dumps({"field": schema["fields"][1], "type": str(arrow.schema.field("x").type),
                    "values": [None if r["x"] is None else r["x"].hex() for r in rows]}))
                """, path("delta_interval"));
        assertEquals(Map.of("name", "x", "type", "binary", "nullable", true, "metadata",
                Map.of("libbigdata.interval", true)), result.get("field"));
        assertEquals("binary", result.get("type"));
        assertEquals(Arrays.asList("01000000feffffff0300000000000000", null), result.get("values"));
    }

    @Test
    void testDeltaRsReadsPartitionedDelta() {
        deltalake();
        final var fields = List.of(field("id", DataType.INT64), field("region", DataType.STRING));
        ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("region")).build()).write(LOCAL,
                at("delta_part"), table(fields, List.of(row("id", 1L, "region", "us"), row("id", 2L, "region", "eu"),
                        row("id", 3L, "region", "us"), row("id", 4L, "region", "eu")))));
        final var result = json(PARTITIONED, path("delta_part"));
        assertTrue(((List<?>) result.get("cols")).contains("region"));
        assertEquals(4L, result.get("rows"));
    }

    /**
     * delta-rs reads a table after a DELETE: a DELETE on a table without deletion vectors is copy-on-write and leaves
     * the protocol at (1, 2), which delta-rs 1.6 reads; it refuses a table upgraded to (3, 7).
     */
    @Test
    void testDeltaRsReadsATableAfterADELETE() {
        deltalake();
        final var root = at("delta_deleted");
        ok(WRITER.write(LOCAL, root, table(List.of(field("id", DataType.INT64)), List.of(row("id", 0L), row("id", 1L),
                row("id", 2L), row("id", 3L)))));
        ok(new DeltaMutations(LOCAL, root, DeltaOptions.defaults()).delete(DeleteTests.id(id -> id == 1L), null));
        final var result = json("""
                import sys, json
                from deltalake import DeltaTable
                ids = sorted(DeltaTable(sys.argv[1]).to_pyarrow_table().column("id").to_pylist())
                print(json.dumps({"ids": ids}))
                """, path("delta_deleted"));
        assertEquals(List.of(0L, 2L, 3L), result.get("ids"));
    }

    @Test
    void testDeltaRsReadsNullAndDatePartitionValues() {
        deltalake();
        final var fields = List.of(field("id", DataType.INT64), Field.of("region", DataType.STRING),
                field("d", DataType.DATE));
        final var day = Instant.parse("2024-01-15T00:00:00Z");
        ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("region", "d")).build()).write(LOCAL,
                at("delta_pv"), table(fields, List.of(row("id", 1L, "region", "eu", "d", day), row("id", 2L,
                        "region", null, "d", day)))));
        final var result = json(VALUES, path("delta_pv"));
        assertEquals(Arrays.asList("eu", null), result.get("region"));
        assertEquals(List.of("2024-01-15", "2024-01-15"), result.get("d"));
    }

    @Test
    void testDeltaRsReadsAPartitionedDeltaTableAfterUPDATEAndMERGE() {
        deltalake();
        final var fields = List.of(field("id", DataType.INT64), field("region", DataType.STRING),
                field("v", DataType.INT64));
        final var root = at("delta_dml");
        ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("region")).build()).write(LOCAL, root,
                table(fields, List.of(row("id", 1L, "region", "eu", "v", 1L), row("id", 2L, "region", "eu", "v", 2L),
                        row("id", 3L, "region", "us", "v", 3L), row("id", 4L, "region", "us", "v", 4L)))));
        ok(mutations(LOCAL, root).update(id(value -> value == 1L), Map.of("region", set("region", DataType.STRING,
                ignored -> "ap"), "v", set("v", DataType.INT64, ignored -> 10L)), null));
        ok(mutations(LOCAL, root).merge(table(fields, List.of(row("id", 3L, "region", "us", "v", 30L), row("id", 5L,
                "region", "ap", "v", 5L))), List.of("id"), Map.of("v", pair("v", DataType.INT64,
                        (target, source) -> source.get("v"))),
                false, true));
        assertEquals(List.of(List.of(1L, "ap", 10L), List.of(2L, "eu", 2L), List.of(3L, "us", 30L),
                List.of(4L, "us", 4L), List.of(5L, "ap", 5L)), json(DML, path("delta_dml")).get("rows"));
    }

    /**
     * A table of three {@code TIME}s, one null, stored in {@code form}.
     */
    private Location times(final TimeForm form) {
        final var root = at("delta_time_" + form.name().toLowerCase());
        ok(new DeltaWriter(DeltaOptions.builder().time(form).build()).write(LOCAL, root, table(List.of(
                field("id", DataType.INT64), Field.of("t", DataType.TIME)),
                List.of(
                        row("id", 1L, "t", Duration.ofMinutes(9 * 60 + 15)), row("id", 2L, "t", null),
                        row("id", 3L, "t", Duration.ofSeconds(86_399).plusNanos(5_000))))));
        return root;
    }

    @ParameterizedTest
    @EnumSource(TimeForm.class)
    void testDeltaRsReadsADeltaTIMEAsType(final TimeForm form) {
        deltalake();
        final var result = json(TIME, times(form).path());
        assertEquals(form == TimeForm.MICROS ? "long" : "string", result.get("type"));
        assertEquals(Map.of("extended.type", "time"), result.get("metadata"));
        assertEquals(values(form), result.get("values"));
    }

    @ParameterizedTest
    @EnumSource(TimeForm.class)
    void testSparkReadsTheDataFilesOfADeltaTIMEAsType(final TimeForm form) {
        final var home = spark();
        final var result = json(SPARK, times(form).path(), home);
        assertEquals(form == TimeForm.MICROS ? "bigint" : "string", result.get("type"));
        assertEquals(values(form), result.get("values"));
    }

    /**
     * delta-spark, the protocol's reference writer, logs a NULL partition value
     * as JSON null (and an empty string as NULL too), so this writer logs a NULL as JSON null; delta-spark reads the
     * NULL this writer wrote.
     */
    @Test
    void testDeltaSparkWritesANULLPartitionValueAsJSONNullAndReadsOurs() throws IOException {
        final var home = spark();
        available("python3", "-I", "-c", "import glob, os, sys, json; sys.exit(0 if all(glob.glob(os.path"
                + ".expanduser(name)) for name in json.loads(sys.argv[1])) else 1)", JSON.write(DELTA));
        final var ours = at("delta_nulls");
        ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("p")).build()).write(LOCAL, ours,
                table(List.of(field("id", DataType.INT64), Field.of("p", DataType.STRING)), List.of(row("id", 1L, "p",
                        "a"), row("id", 2L, "p", null)))));
        final var result = json(NULLS, path("delta_nulls"), home, path("spark_nulls"), JSON.write(DELTA));
        final var expected = new LinkedHashMap<String, Object>();
        expected.put("p", null);
        assertTrue(((List<?>) result.get("logged")).contains(expected), String.valueOf(result.get("logged")));
        assertEquals(Arrays.asList(List.of(1L, "a"), Arrays.asList(2L, null)), result.get("rows"));
        final var logged = Files.readString(directory.resolve("delta_nulls/_delta_log/" + Replay.name(0)));
        assertTrue(logged.contains("\"partitionValues\":{\"p\":null}"), logged);
    }

    /**
     * delta-spark reads a UUID column written here, declared {@code binary} with its mark and stored as the Parquet
     * UUID logical type over 16 bytes, as binary: it reads a data file by the table's schema, so the logical type,
     * which Spark's own Parquet schema inference refuses, does not stop it.
     */
    @Test
    void testDeltaSparkReadsAUUIDColumnAsBinary() {
        final var home = spark();
        available("python3", "-I", "-c", "import glob, os, sys, json; sys.exit(0 if all(glob.glob(os.path"
                + ".expanduser(name)) for name in json.loads(sys.argv[1])) else 1)", JSON.write(DELTA));
        final var uuid = UUID.fromString("f79c3e09-677c-4bbd-a479-3f349cb785e7");
        final var schema = List.of(field("id", DataType.INT64), Field.of("u", DataType.UUID));
        ok(WRITER.write(LOCAL, at("delta_uuid"), table(schema, List.of(row("id", 1L, "u", uuid),
                row("id", 2L, "u", null)))));
        final var result = json(UUIDS, path("delta_uuid"), home, JSON.write(DELTA));
        assertEquals("struct<id:bigint,u:binary>", result.get("schema"));
        assertEquals(Arrays.asList(List.of(1L, uuid.toString().replace("-", "")), Arrays.asList(2L, null)),
                result.get("rows"));
    }

    /**
     * delta-spark reads a table whose DELETE and UPDATE each packed the vectors of the three files they
     * marked into one {@code .bin}, each at its own offset, as Spark packs its own.
     */
    @Test
    void testDeltaSparkReadsDeletionVectorsPackedAStatement() {
        final var home = spark();
        available("python3", "-I", "-c", "import glob, os, sys, json; sys.exit(0 if all(glob.glob(os.path"
                + ".expanduser(name)) for name in json.loads(sys.argv[1])) else 1)", JSON.write(DELTA));
        final var root = at("delta_packed");
        final var schema = List.of(field("id", DataType.INT64), Field.of("v", DataType.STRING));
        for (var file = 0L; file < 3; file++) {
            final var rows = new ArrayList<Map<String, Object>>();
            for (var id = file * 10; id < file * 10 + 10; id++) {
                rows.add(row("id", id, "v", "v" + id));
            }
            ok(WRITER.write(LOCAL, root, table(schema, rows)));
        }
        VectorRuleTests.vectors(LOCAL, root);
        ok(mutations(LOCAL, root).delete(id(value -> value % 10 == 3), null));
        ok(mutations(LOCAL, root).update(id(value -> value % 10 == 5), Map.of("v", set("v", DataType.STRING,
                values -> "u" + values.get("id"))), null));
        final var vectors = ok(new DeltaLog(LOCAL, root).snapshot(null, null)).files().stream()
                .map(DeltaLog.Add::vector).filter(Objects::nonNull).toList();
        assertEquals(3, vectors.size());
        assertEquals(1, vectors.stream().map(DeltaLog.Vector::path).distinct().count());
        assertEquals(3, vectors.stream().map(DeltaLog.Vector::offset).distinct().count());
        final var expected = new ArrayList<List<Object>>();
        for (var id = 0L; id < 30; id++) {
            if (id % 10 != 3) {
                expected.add(List.of(id, (id % 10 == 5 ? "u" : "v") + id));
            }
        }
        assertEquals(expected, json(PACKED, path("delta_packed"), home, JSON.write(DELTA)).get("rows"));
    }

    @Test
    void testDeltaRsReadsDeltaWithDecimal102() {
        deltalake();
        final var fields = List.of(field("id", DataType.INT64), Field.decimal("dec", 10, 2).withNullable(false));
        final var rows = new ArrayList<Map<String, Object>>();
        final var unscaled = List.of(12_345L, 200L, -50L, 9_999L);
        for (var i = 0; i < unscaled.size(); i++) {
            rows.add(row("id", i + 1L, "dec", BigInteger.valueOf(unscaled.get(i))));
        }
        ok(WRITER.write(LOCAL, at("delta_dec"), table(fields, rows)));
        final var result = json(DECIMAL, path("delta_dec"));
        assertTrue(result.get("dec_type").toString().contains("decimal128(10, 2)"));
        assertTrue(((List<?>) result.get("dec")).contains("123.45"));
    }

    /**
     * This library reads a partitioned table delta-rs writes, through the lazy DataFrame read.
     */
    @Test
    void testLibbigdataReadsDeltaRsPartitionedDelta() {
        deltalake();
        python(REGIONS, path("drs_delta"));
        final var table = ok(ok(DataFrame.read(at("drs_delta"), DeltaOptions.defaults())).execute());
        final var regions = new TreeMap<Object, Object>();
        table.rows().forEach(row -> regions.put(row.get("id"), row.get("region")));
        assertEquals(Map.of(1L, "us", 2L, "eu", 3L, "us", 4L, "eu"), regions);
    }

    @Test
    void testDeltaRsReadsEveryScalarTypeWrittenHereWithItsStatistics() {
        deltalake();
        final var root = at("scalars");
        final var big = BigInteger.TEN.pow(37).subtract(BigInteger.ONE);
        ok(WRITER.write(LOCAL, root, table(scalars(), List.of(
                row("id", 1L, "b", true, "i8", -128L, "i16", -32_768L, "i32", (long) Integer.MIN_VALUE, "f32", 1.5,
                        "f64", -0.0, "s", "héllo 😀 \"q\"", "y", new byte[]{0, 1, (byte) 0xFF},
                        "d", Instant.parse("2021-01-02T00:00:00Z"), "ts", Instant.parse("2021-01-02T03:04:05.678901Z"),
                        "dec", BigInteger.valueOf(12_345), "big", big),
                row("id", 2L, "b", null, "i8", null, "i16", null, "i32", null, "f32", null, "f64", null, "s", null,
                        "y", null, "d", null, "ts", null, "dec", null, "big", null)))));
        ok(WRITER.write(LOCAL, root, table(scalars(), List.of(
                row("id", 3L, "b", false, "i8", 127L, "i16", 32_767L, "i32", (long) Integer.MAX_VALUE,
                        "f32", (double) Float.MIN_VALUE, "f64", Double.MAX_VALUE, "s", "", "y", new byte[0],
                        "d", Instant.parse("1969-07-20T00:00:00Z"), "ts", Instant.parse("1960-01-01T00:00:00.000001Z"),
                        "dec", BigInteger.valueOf(-99_999_999), "big", big.negate()),
                row("id", 4L, "b", true, "i8", 0L, "i16", 0L, "i32", 0L, "f32", Double.NaN, "f64", Double.NaN,
                        "s", "tab\there", "y", new byte[]{42}, "d", Instant.parse("9999-12-31T00:00:00Z"),
                        "ts", Instant.parse("1970-01-01T00:00:00Z"), "dec", BigInteger.ZERO, "big", BigInteger.ONE)))));
        final var lines = python(READ, root.path());
        assertEquals("version 1", lines.getFirst());
        assertEquals(rows(read(root, null)), lines.subList(1, 5));
        // The statistics written here, each file's bounds read by delta-rs at the column's type: the decimal bounds
        // are JSON numbers; a NaN takes no part in a bound, and the writer writes no bounds for a boolean or binary
        // column.
        assertEquals(List.of("stats max.b=null;max.big=n9999999999999999999999999999999.999999;max.d=t1609545600000000;"
                + "max.dec=n123.45;max.f32=d3ff8000000000000;max.f64=d8000000000000000;max.i16=-32768;"
                + "max.i32=-2147483648;max.i8=-128;max.id=2;max.s=\"héllo 😀 \\\"q\\\"\";max.ts=t1609556645678901;"
                + "min.b=null;min.big=n9999999999999999999999999999999.999999;min.d=t1609545600000000;"
                + "min.dec=n123.45;min.f32=d3ff8000000000000;min.f64=d8000000000000000;min.i16=-32768;"
                + "min.i32=-2147483648;min.i8=-128;min.id=1;min.s=\"héllo 😀 \\\"q\\\"\";min.ts=t1609556645678901;"
                + "null_count.b=1;null_count.big=1;null_count.d=1;null_count.dec=1;null_count.f32=1;null_count.f64=1;"
                + "null_count.i16=1;null_count.i32=1;null_count.i8=1;null_count.id=0;null_count.s=1;null_count.ts=1;"
                + "null_count.y=1;num_records=2"), lines.subList(5, 6));
        assertEquals(7, lines.size(), String.join("\n", lines));
    }

    @Test
    void testDeltaRsReadsATableWithACheckpointWrittenHere() throws IOException {
        deltalake();
        final var root = at("checkpointed");
        for (var i = 0L; i < 12; i++) {
            ok(WRITER.write(LOCAL, root, WriterTests.only(i)));
        }
        assertTrue(Files.exists(directory.resolve("checkpointed/_delta_log/" + Checkpoints.name(10))));
        final var latest = python(READ, root.path());
        assertEquals("version 11", latest.getFirst());
        assertEquals(rows(read(root, null)), latest.subList(1, 13));
        final var ten = python(READ, root.path(), "10");
        assertEquals("version 10", ten.getFirst());
        assertEquals(rows(read(root, 10L)), ten.subList(1, 12));
    }

    @Test
    void testDeltaRsReadsAppendsAndAnUpdateHereToItsOwnTable() {
        deltalake();
        python(REGIONS, path("drs"));
        final var root = at("drs");
        final var fields = List.of(Field.of("id", DataType.INT64), Field.of("region", DataType.STRING));
        final var partitioned = new DeltaWriter(DeltaOptions.builder().partitions(List.of("region")).build());
        for (var i = 5L; i < 16; i++) {
            ok(partitioned.write(LOCAL, root, table(fields, List.of(row("id", i, "region",
                    i % 2 == 0 ? "eu" : null)))));
        }
        // No deletion vectors: delta-rs reads none, and the table does not enable them, so the update rewrites.
        ok(mutations(LOCAL, root).update(id(value -> value == 2L), Map.of("region", set("region", DataType.STRING,
                ignored -> "ap")), null));
        final var lines = python(READ, root.path());
        assertEquals("version 12", lines.getFirst());
        final var expected = rows(read(root, null));
        assertEquals(15, expected.size());
        assertTrue(expected.contains("id=2;region=\"ap\""), expected.toString());
        assertEquals(expected, lines.subList(1, 16));
    }

    @Test
    void testDeltaRsWritesReadHereAtEveryVersion() {
        deltalake();
        final var lines = python(HISTORY, path("history"));
        final var root = at("history");
        final var versions = new LinkedHashMap<Long, List<String>>();
        var current = new ArrayList<String>();
        for (final var line : lines) {
            if (line.startsWith("version ")) {
                current = new ArrayList<>();
                versions.put(Long.parseLong(line.substring(8)), current);
            } else {
                current.add(line);
            }
        }
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L), List.copyOf(versions.keySet()));
        assertTrue(Files.exists(directory.resolve("history/_delta_log/_last_checkpoint")));
        for (final var entry : versions.entrySet()) {
            assertEquals(entry.getValue(), rows(read(root, entry.getKey())), "version " + entry.getKey());
        }
        assertEquals(versions.get(7L), rows(read(root, null)));
        assertEquals(List.of(DataType.INT64, DataType.BOOLEAN, DataType.INT8, DataType.INT16, DataType.INT32,
                DataType.FLOAT32, DataType.FLOAT64, DataType.STRING, DataType.BINARY, DataType.DATE,
                DataType.TIMESTAMP, DataType.DECIMAL, DataType.STRING, DataType.LIST, DataType.STRUCT, DataType.MAP),
                ok(new DeltaReader(DeltaOptions.defaults()).schema(LOCAL, root)).fields().stream()
                        .map(Field::type).toList());
    }

    /**
     * A difference of delta-rs, recorded: delta-rs 1.6.0 reads as null an empty list in a file its own UPDATE rewrote,
     * though the file holds the empty list (pyarrow reads it, as delta-rs reads the same list from the file its first
     * write made); this reader reads the empty list.
     */
    @Test
    void testDeltaRsReadsAnEmptyListItsUpdateRewroteAsNull() {
        deltalake();
        final var lines = python(EMPTY, path("empty"));
        assertEquals(List.of("id=5;l=[0];region=\"ap\"", "id=8;l=null;region=null", "id=8;l=[]"), lines);
        assertEquals(List.of("id=5;l=[0];region=\"ap\"", "id=8;l=[];region=null"), rows(read(at("empty"), null)));
    }

    /**
     * A {@code timestamp_ntz} column reads as a TIMESTAMP, its wall-clock time taken at UTC.
     */
    @Test
    void testDeltaRsTimestampNtzReadsAsTimestamp() {
        deltalake();
        final var lines = python(NTZ, path("ntz"));
        assertEquals("3 [\"timestampNtz\"]", lines.getFirst());
        final var table = read(at("ntz"), null);
        assertEquals(DataType.TIMESTAMP, table.schema().field("ts").orElseThrow().type());
        assertEquals(lines.subList(1, 4), rows(table));
        assertEquals(Instant.parse("2021-01-02T03:04:05.678901Z"), table.rows().stream()
                .filter(row -> row.get("id").equals(1L)).findFirst().orElseThrow().get("ts"));
    }

    /**
     * Prints each row delta-rs 1.6.0 reads, through its query engine (it reads a table that maps its columns by name
     * only there), of the table at {@code sys.argv[1]}: id, label, info.ex and part, by id, a JSON list a line.
     */
    private static final String MAPPED = """
            import json, sys
            import pyarrow as pa
            from deltalake import DeltaTable, QueryBuilder
            table = QueryBuilder().register("t", DeltaTable(sys.argv[1])).execute(
                "select id, label, info['ex'] as ex, part from t order by id").read_all()
            for r in pa.table(table).to_pylist():
                print(json.dumps([r["id"], r["label"], r["ex"], r["part"]]))
            """;

    /**
     * The rows DuckDB 1.5.5 reads from the table at {@code root}: id, label and info.ex, by id. It reads a mapped
     * partition column as NULL, so the partition is left out.
     */
    private static List<List<Object>> duckdb(final Path root) {
        available("duckdb", "-c", "SET autoinstall_known_extensions = false; LOAD delta;");
        try {
            final var process = new ProcessBuilder("duckdb", "-json", "-c", "SET autoinstall_known_extensions = "
                    + "false; LOAD delta; SELECT id, label, info.ex AS ex FROM delta_scan('" + root + "') ORDER BY id")
                    .redirectErrorStream(true).start();
            final var out = new String(drain(process.getInputStream()), StandardCharsets.UTF_8).strip();
            assertTrue(process.waitFor(120, TimeUnit.SECONDS), "duckdb did not finish");
            assertEquals(0, process.exitValue(), out);
            return ((List<?>) ok(JSON.parse(out))).stream().map(row -> (Map<?, ?>) row).map(row -> List.<Object>of(
                    row.get("id"), row.get("label"), row.get("ex"))).toList();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(error);
        }
    }

    /**
     * Asserts that delta-rs reads {@code rows} (id, label, info.ex and part) from the table at {@code root}, and DuckDB
     * the same rows without the partition.
     */
    private static void engines(final Path root, final List<List<Object>> rows, final String after) {
        assertEquals(rows, python(MAPPED, root.toString()).stream().map(line -> (List<?>) ok(JSON.parse(line)))
                .map(List::<Object>copyOf).toList(), "delta-rs after " + after);
        assertEquals(rows.stream().map(row -> row.subList(0, 3)).toList(), duckdb(root), "DuckDB after " + after);
    }

    /**
     * delta-rs and DuckDB read a table that maps its columns by name (a copy of Spark's {@code spark_mapped}) after
     * each UPDATE, DELETE and MERGE, the last two marking rows in deletion vectors once DELETE has turned them on.
     */
    @Test
    void testEnginesReadAColumnMappedTableAfterEachMutation() throws IOException, URISyntaxException {
        deltalake();
        final var root = MappingTests.named(temporary.resolve("mapped"));
        final var steps = new LinkedHashMap<String, List<List<Object>>>();
        steps.put("UPDATE '" + root + "' SET label = 'x' WHERE id = 2", List.of(List.of(1L, "n1", 10L, "a"), List.of(
                2L, "x", 20L, "a"), List.of(3L, "n3", 30L, "b"), List.of(4L, "n4", 40L, "b")));
        steps.put("DELETE FROM '" + root + "' WHERE id = 3", List.of(List.of(1L, "n1", 10L, "a"), List.of(2L, "x",
                20L, "a"), List.of(4L, "n4", 40L, "b")));
        steps.put("MERGE INTO '" + root + "' AS t USING (SELECT 4 AS id, 'm' AS label UNION ALL SELECT 9, 'k') AS s "
                + "ON t.id = s.id WHEN MATCHED THEN UPDATE SET label = s.label WHEN NOT MATCHED THEN INSERT VALUES "
                + "(s.id, s.label, {'ex': 90, 'y': 'v9'}, NULL, 'c')",
                List.of(List.of(1L, "n1", 10L, "a"), List.of(
                        2L, "x", 20L, "a"), List.of(4L, "m", 40L, "b"), List.of(9L, "k", 90L, "c")));
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()))) {
            for (final var step : steps.entrySet()) {
                // DELETE turns deletion vectors on first, as Spark's table property does, so it and MERGE mark rows.
                if (step.getKey().startsWith("DELETE")) {
                    VectorRuleTests.vectors(root);
                }
                ok(engine.execute(step.getKey()));
                engines(root, step.getValue(), step.getKey());
            }
        }
        assertTrue(Files.readString(root.resolve("_delta_log").resolve(String.format("%020d.json", 7))).contains(
                "deletionVector"));
    }

    /**
     * delta-rs and DuckDB read a table that maps its columns by name after this library appends to it, by physical
     * name. delta-rs 1.6.0 does not write such a table ("column mapping writes are not supported").
     */
    @Test
    void testEnginesReadAColumnMappedTableThisLibraryAppendedTo() throws IOException, URISyntaxException {
        deltalake();
        final var root = MappingTests.named(temporary.resolve("mapped"));
        ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("part")).build()).write(LOCAL,
                Location.file(root.toString()),
                MappingTests.more(List.of(5L, 6L))));
        engines(root, List.of(List.of(1L, "n1", 10L, "a"), List.of(2L, "n2", 20L, "a"), List.of(3L, "n3", 30L, "b"),
                List.of(4L, "n4", 40L, "b"), List.of(5L, "n5", 50L, "c"), List.of(6L, "n6", 60L, "b")), "an append");
    }
    /**
     * delta-rs and DuckDB read a Delta table after {@code ALTER TABLE}, and Spark reads and appends to one renamed
     * and dropped from, as Dart's {@code alter_interop_test.dart} has them.
     */
    @Nested
    class Alter {

        /**
         * Prints the rows delta-rs 1.6.0 reads through its query engine with the query argv[2] over the table argv[1],
         * registered as {@code t}: a JSON list of objects.
         */
        private static final String QUERY = """
                import json, sys
                import pyarrow as pa
                from deltalake import DeltaTable, QueryBuilder
                table = QueryBuilder().register("t", DeltaTable(sys.argv[1])).execute(sys.argv[2]).read_all()
                print(json.dumps(pa.table(table).to_pylist()))
                """;

        /**
         * Spark 4.1 with delta-spark, argv[2] its JDK and argv[3] its jars, reads the table argv[1] by i and appends
         * the row (4, 'd'); prints the (i, t) pairs it read.
         */
        private static final String APPEND = """
                import glob, json, os, sys
                os.environ["JAVA_HOME"] = sys.argv[2]
                jars = ",".join(glob.glob(os.path.expanduser(name))[0] for name in json.loads(sys.argv[3]))
                from pyspark.sql import SparkSession
                spark = (SparkSession.builder.master("local[1]").config("spark.jars", jars)
                         .config("spark.ui.enabled", "false")
                         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                         .config("spark.sql.catalog.spark_catalog",
                                 "org.apache.spark.sql.delta.catalog.DeltaCatalog").getOrCreate())
                spark.sparkContext.setLogLevel("ERROR")
                root = sys.argv[1]
                seen = [[r.i, r.t] for r in spark.sql(f"SELECT * FROM delta.`{root}` ORDER BY i").collect()]
                spark.sql(f"INSERT INTO delta.`{root}` VALUES (4, 'd')")
                spark.stop()
                print("RESULT " + json.dumps(seen))
                """;

        private SQLEngine engine;

        @BeforeEach
        void setup() {
            engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()));
        }

        @AfterEach
        void teardown() {
            engine.close();
        }

        private Table sql(final String text) {
            return ok(engine.execute(text));
        }

        /**
         * A row of {@code pairs}, NULLs allowed.
         */
        private static Map<String, Object> pairs(final Object... pairs) {
            final var row = new LinkedHashMap<String, Object>();
            for (var i = 0; i < pairs.length; i += 2) {
                row.put((String) pairs[i], pairs[i + 1]);
            }
            return row;
        }

        /**
         * Asserts that delta-rs and DuckDB's {@code delta_scan} read {@code rows} with {@code query} over the table
         * at {@code root}, registered as {@code t}.
         */
        private static void engines(final Path root, final String query, final List<Map<String, Object>> rows) {
            assertEquals(rows, ok(JSON.parse(python(QUERY, root.toString(), query).getLast())), "delta-rs");
            available("duckdb", "-c", "SET autoinstall_known_extensions = false; LOAD delta;");
            try {
                final var process = new ProcessBuilder("duckdb", "-json", "-c", "SET autoinstall_known_extensions = "
                        + "false; LOAD delta; WITH t AS (SELECT * FROM delta_scan('" + root + "')) " + query)
                        .redirectErrorStream(true).start();
                final var out = new String(drain(process.getInputStream()), StandardCharsets.UTF_8).strip();
                assertTrue(process.waitFor(120, TimeUnit.SECONDS), "duckdb did not finish");
                assertEquals(0, process.exitValue(), out);
                assertEquals(rows, ok(JSON.parse(out)), "DuckDB");
            } catch (final IOException error) {
                throw new UncheckedIOException(error);
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(error);
            }
        }

        @Test
        void testEnginesReadATableThisLibraryAddedAColumnTo() {
            deltalake();
            final var root = temporary.resolve("lake");
            ok(WRITER.write(LOCAL, Location.file(root.toString()), table(List.of(field("i", DataType.INT64)), List.of(
                    row("i", 1L)))));
            sql("ALTER TABLE '" + root + "' ADD COLUMN c VARCHAR");
            sql("INSERT INTO '" + root + "' VALUES (2, 'two')");
            engines(root, "select i, c from t order by i", List.of(pairs("i", 1L, "c", null), pairs("i", 2L, "c",
                    "two")));
        }

        @Test
        void testEnginesReadAColumnMappedTableThisLibraryAddedAColumnTo() throws IOException, URISyntaxException {
            deltalake();
            final var root = MappingTests.named(temporary.resolve("mapped"));
            sql("ALTER TABLE '" + root + "' ADD COLUMN extra VARCHAR");
            sql("INSERT INTO '" + root + "' VALUES (9, 'n9', {'ex': 90, 'y': 'v9'}, TIMESTAMP '2024-01-09 00:00:00', "
                    + "'c', 'more')");
            engines(root, "select id, extra from t where id in (1, 9) order by id", List.of(pairs("id", 1L, "extra",
                    null), pairs("id", 9L, "extra", "more")));
        }

        @Test
        void testDeltaRsReadsThePropertiesAndProtocolThisLibrarySet() {
            deltalake();
            final var root = temporary.resolve("lake");
            ok(WRITER.write(LOCAL, Location.file(root.toString()), table(List.of(field("i", DataType.INT64)), List.of(
                    row("i", 1L), row("i", 2L), row("i", 3L)))));
            sql("ALTER TABLE '" + root + "' SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true', "
                    + "'delta.logRetentionDuration' = 'interval 60 days', 'delta.isolationLevel' = "
                    + "'WriteSerializable', 'owner' = 'a')");
            sql("ALTER TABLE '" + root + "' UNSET TBLPROPERTIES ('owner')");
            sql("DELETE FROM '" + root + "' WHERE i = 2");
            final var read = json("""
                    import json, sys
                    import pyarrow as pa
                    from deltalake import DeltaTable, QueryBuilder
                    table = DeltaTable(sys.argv[1])
                    protocol = table.protocol()
                    print(json.dumps({
                        "configuration": table.metadata().configuration,
                        "protocol": [protocol.min_reader_version, protocol.min_writer_version,
                            sorted(protocol.reader_features or []), sorted(protocol.writer_features or [])],
                        "rows": sorted(r["i"] for r in pa.table(QueryBuilder().register(
                            "t", table).execute("select i from t").read_all()).to_pylist()),
                    }))
                    """, root.toString());
            assertEquals(Map.of("configuration", Map.of("delta.enableDeletionVectors", "true",
                    "delta.logRetentionDuration", "interval 60 days", "delta.isolationLevel", "WriteSerializable"),
                    "protocol", List.of(3L, 7L, List.of("deletionVectors"), List.of("appendOnly", "deletionVectors",
                            "invariants")),
                    "rows", List.of(1L, 3L)), read);
        }

        @Test
        void testEnginesReadATableThisLibraryTurnedMappingOnFor() {
            deltalake();
            final var root = temporary.resolve("lake");
            ok(WRITER.write(LOCAL, Location.file(root.toString()), sql("SELECT 1::BIGINT AS i, {'ex': 10, 'y': 'a'} "
                    + "AS info")));
            sql("ALTER TABLE '" + root + "' SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')");
            sql("ALTER TABLE '" + root + "' ADD COLUMN c VARCHAR");
            sql("INSERT INTO '" + root + "' VALUES (2, {'ex': 20, 'y': 'b'}, 'two')");
            engines(root, "select i, info.ex as ex, c from t order by i", List.of(pairs("i", 1L, "ex", 10L, "c", null),
                    pairs("i", 2L, "ex", 20L, "c", "two")));
        }

        @Test
        void testEnginesReadATableAfterRenameAndDropColumn() {
            deltalake();
            final var root = temporary.resolve("lake");
            ok(WRITER.write(LOCAL, Location.file(root.toString()), sql("SELECT 1::BIGINT AS i, 'a' AS s, 10::BIGINT "
                    + "AS n")));
            sql("ALTER TABLE '" + root + "' SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')");
            sql("ALTER TABLE '" + root + "' RENAME COLUMN s TO t");
            sql("INSERT INTO '" + root + "' VALUES (2, 'b', 20)");
            engines(root, "select * from t order by i", List.of(pairs("i", 1L, "t", "a", "n", 10L), pairs("i", 2L, "t",
                    "b", "n", 20L)));
            sql("ALTER TABLE '" + root + "' DROP COLUMN n");
            sql("INSERT INTO '" + root + "' VALUES (3, 'c')");
            engines(root, "select * from t order by i", List.of(pairs("i", 1L, "t", "a"), pairs("i", 2L, "t", "b"),
                    pairs("i", 3L, "t", "c")));
            // delta-rs 1.6 does not write a table that maps its columns: Spark reads it and appends to it.
            final var home = spark();
            available("python3", "-I", "-c", "import glob, os, sys, json; sys.exit(0 if all(glob.glob(os.path"
                    + ".expanduser(name)) for name in json.loads(sys.argv[1])) else 1)", JSON.write(DELTA));
            final var lines = python(APPEND, root.toString(), home, JSON.write(DELTA));
            final var seen = lines.stream().filter(line -> line.startsWith("RESULT ")).findFirst().orElseThrow();
            assertEquals(List.of(List.of(1L, "a"), List.of(2L, "b"), List.of(3L, "c")), ok(JSON.parse(seen
                    .substring(7))));
            assertEquals(List.of(pairs("i", 1L, "t", "a"), pairs("i", 2L, "t", "b"), pairs("i", 3L, "t", "c"),
                    pairs("i", 4L, "t", "d")), sql("SELECT * FROM '" + root + "' ORDER BY i").rows());
        }
    }
}
