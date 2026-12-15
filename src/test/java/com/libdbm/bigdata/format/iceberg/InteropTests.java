package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.iceberg.internal.Transform;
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
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.ProcessBuilder.Redirect;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Interoperability with pyiceberg 0.11.1 and pyarrow 24 in {@code python3 -I} (nothing is installed), as delta's
 * {@code InteropTests} are with delta-rs: pyiceberg reads the tables this library writes; this library reads the
 * tables pyiceberg writes; each partition transform gives pyiceberg's result (31 runs, on values from a seeded
 * {@link Random}); and pyiceberg reads an append under a bucket and day spec. pyiceberg cannot read the fixtures in
 * place, since it does not re-root their absolute paths, so every table is written at test time. Also: pyiceberg
 * decodes the bounds written here and prunes files by them; reads a table partitioned by each transform; reads this
 * library's {@code timestamptz} and its appends to a {@code timestamp} column; and reads a {@code uuid} table this
 * library created, appended to and rewrote, where this library reads and appends to pyiceberg's. Each test is
 * skipped when pyiceberg is not found.
 */
@Tag("interop")
@Timeout(300)
class InteropTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final IcebergWriter WRITER = new IcebergWriter(IcebergOptions.defaults());

    private static final Map<String, Boolean> AVAILABLE = new ConcurrentHashMap<>();

    /**
     * Reads a table pyiceberg's way, from its newest metadata file, and prints values as {@link #text} does.
     */
    private static final String ICEBERG = """
            import sys, json, glob, os, struct, datetime, decimal, uuid
            from pyiceberg.table import StaticTable
            def version(path):
                name = os.path.basename(path)
                return int(name[1:].split(".")[0] if name.startswith("v") else name.split("-")[0])
            def table(root):
                return StaticTable.from_metadata(max(glob.glob(root + "/metadata/*.metadata.json"), key=version))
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
                if isinstance(v, uuid.UUID):
                    return 'u' + str(v)
                if isinstance(v, decimal.Decimal):
                    return 'n' + format(v, 'f')
                if isinstance(v, datetime.datetime):
                    epoch = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc if v.tzinfo else None)
                    return ('z' if v.tzinfo else 't') + str((v - epoch) // datetime.timedelta(microseconds=1))
                if isinstance(v, datetime.date):
                    return 't' + str((v - datetime.date(1970, 1, 1)).days * 86400000000)
                if isinstance(v, datetime.time):
                    return 'c' + str(((v.hour * 60 + v.minute) * 60 + v.second) * 1000000 + v.microsecond)
                return 'unknown ' + repr(v)
            """;

    /**
     * Creates the pyiceberg SQL catalog of the warehouse argv[1], as {@code gen_external.py} does.
     */
    private static final String CATALOG = """
            import sys, os, time, decimal, datetime, uuid
            import pyarrow as pa
            from pyiceberg.catalog.sql import SqlCatalog
            warehouse = sys.argv[1]
            os.makedirs(warehouse, exist_ok=True)
            catalog = SqlCatalog("ice", **{"uri": f"sqlite:///{warehouse}/catalog.db",
                                           "warehouse": f"file://{warehouse}"})
            catalog.create_namespace_if_not_exists("db")
            """;

    /**
     * {@code validate_all.py}'s {@code v_iceberg}.
     */
    private static final String DECIMAL = ICEBERG + """
            arr = table(sys.argv[1]).scan().to_arrow()
            print(json.dumps({"dec_type": str(arr.schema.field("dec").type), "rows": arr.num_rows}))
            """;

    /**
     * {@code validate_all.py}'s {@code v_iceberg_expired}.
     */
    private static final String EXPIRED = ICEBERG + """
            t = table(sys.argv[1])
            print(json.dumps({"nsnapshots": len(t.metadata.snapshots), "rows": t.scan().to_arrow().num_rows}))
            """;

    /**
     * {@code validate_all.py}'s {@code v_iceberg_history}.
     */
    private static final String HISTORY = ICEBERG + """
            t = table(sys.argv[1])
            snapshots = t.metadata.snapshots
            print(json.dumps({
                "metadata_log": len(t.metadata.metadata_log),
                "history": len(t.history()),
                "parents_linked": all(s.parent_snapshot_id == snapshots[i - 1].snapshot_id
                                      for i, s in enumerate(snapshots) if i > 0),
                "first_parent": snapshots[0].parent_snapshot_id,
            }))
            """;

    /**
     * {@code validate_all.py}'s {@code v_iceberg_repartitioned}.
     */
    private static final String REPARTITIONED = ICEBERG + """
            t = table(sys.argv[1])
            arr = t.scan().to_arrow()
            ids = arr.column("id").to_pylist()
            country = arr.column("country").to_pylist()
            region = arr.column("region").to_pylist()
            order = sorted(range(arr.num_rows), key=lambda i: ids[i])
            print(json.dumps({
                "nspecs": len(t.metadata.partition_specs),
                "default_spec": t.metadata.default_spec_id,
                "rows": arr.num_rows,
                "country": [country[i] for i in order],
                "region_eu": sum(1 for r in region if r == "eu"),
            }))
            """;

    /**
     * {@code validate_all.py}'s {@code v_iceberg_partitioned}.
     */
    private static final String PARTITIONED = ICEBERG + """
            t = table(sys.argv[1])
            arr = t.scan().to_arrow()
            spec = t.metadata.specs()[t.metadata.default_spec_id]
            print(json.dumps({"nparts": len(spec.fields), "rows": arr.num_rows}))
            """;

    /**
     * pyiceberg's table of a {@code decimal(5, 2)} and a {@code timestamp}, one row.
     */
    private static final String TYPED = CATALOG + """
            schema = pa.schema([("amt", pa.decimal128(5, 2)), ("ts", pa.timestamp("us"))])
            data = pa.table({"amt": pa.array([decimal.Decimal("123.45")], type=pa.decimal128(5, 2)),
                             "ts": pa.array([datetime.datetime(2021, 1, 2, 3, 4, 5)], type=pa.timestamp("us"))},
                            schema=schema)
            table = catalog.create_table("db.t", schema=schema, location=f"{warehouse}/t")
            table.append(data)
            """;

    /**
     * pyiceberg's table whose column {@code a} was dropped and added again between two appends.
     */
    private static final String READD = CATALOG + """
            from pyiceberg.types import StringType
            old = pa.table({"id": pa.array([1, 2], pa.int64()), "a": pa.array(["old1", "old2"])})
            table = catalog.create_table("db.t", schema=old.schema, location=f"{warehouse}/t")
            table.append(old)
            with table.update_schema() as update:
                update.delete_column("a")
            with table.update_schema() as update:
                update.add_column("a", StringType())
            table = catalog.load_table("db.t")
            table.append(pa.table({"id": pa.array([3], pa.int64()), "a": pa.array(["new3"])}))
            """;

    /**
     * pyiceberg's table with a file added without field ids under {@code old}, then the column renamed {@code new}.
     */
    private static final String RENAMED = """
            import sys, os
            import pyarrow as pa, pyarrow.parquet as pq
            from pyiceberg.catalog.sql import SqlCatalog
            from pyiceberg.schema import Schema
            from pyiceberg.types import NestedField, LongType, StringType
            root = sys.argv[1]
            os.makedirs(root, exist_ok=True)
            cat = SqlCatalog("d", uri="sqlite:///" + root + "/cat.db", warehouse="file://" + root + "/wh")
            cat.create_namespace("ns")
            t = cat.create_table("ns.t", schema=Schema(
                NestedField(1, "id", LongType(), required=False),
                NestedField(2, "old", StringType(), required=False)))
            os.makedirs(root + "/wh/ns/t/data", exist_ok=True)
            pq.write_table(pa.table({"id": pa.array([1, 2], pa.int64()), "old": ["x", "y"]}),
                root + "/wh/ns/t/data/plain.parquet")
            t.add_files([root + "/wh/ns/t/data/plain.parquet"])
            with t.update_schema() as update:
                update.rename_column("old", "new")
            """;

    /**
     * pyiceberg's table of a file added without field ids, then its column {@code a} renamed {@code b}.
     */
    private static final String MAPPED = CATALOG + """
            import pyarrow.parquet as pq
            os.makedirs(f"{warehouse}/raw", exist_ok=True)
            data = pa.table({"id": pa.array([1, 2], pa.int64()), "a": pa.array(["x", "y"])})
            pq.write_table(data, f"{warehouse}/raw/f.parquet")
            table = catalog.create_table("db.t", schema=data.schema, location=f"{warehouse}/t")
            table.add_files([f"{warehouse}/raw/f.parquet"])
            table = catalog.load_table("db.t")
            with table.update_schema() as update:
                update.rename_column("a", "b")
            """;

    /**
     * pyiceberg's table with a tag {@code v1} on its first snapshot, then an overwrite and an append.
     */
    private static final String TAG = CATALOG + """
            first = pa.table({"id": pa.array([1], pa.int64())})
            table = catalog.create_table("db.t", schema=first.schema, location=f"{warehouse}/t")
            table.append(first)
            tagged = table.current_snapshot().snapshot_id
            table.manage_snapshots().create_tag(tagged, "v1").commit()
            table = catalog.load_table("db.t")
            time.sleep(0.02)
            table.overwrite(pa.table({"id": pa.array([2], pa.int64())}))
            time.sleep(0.02)
            table.append(pa.table({"id": pa.array([3], pa.int64())}))
            """;

    /**
     * pyiceberg's read of the current snapshot and of the tag {@code v1}.
     */
    private static final String TAGGED = ICEBERG + """
            t = table(sys.argv[1])
            tag = t.metadata.refs["v1"].snapshot_id
            print(json.dumps({"current": sorted(t.scan().to_arrow()["id"].to_pylist()),
                              "tag": sorted(t.scan(snapshot_id=tag).to_arrow()["id"].to_pylist())}))
            """;

    /**
     * pyiceberg's transform of the values on stdin: argv[1] the source type, argv[2] the transform.
     */
    private static final String TRANSFORM = """
            import decimal, json, sys
            from pyiceberg.transforms import *
            from pyiceberg.types import *
            source = eval(sys.argv[1])
            apply = eval(sys.argv[2]).transform(source)
            def value(v):
                if isinstance(v, dict) and 'decimal' in v:
                    return decimal.Decimal(v['decimal']).scaleb(-2)
                if isinstance(v, dict) and 'hex' in v:
                    return bytes.fromhex(v['hex'])
                return v
            def plain(r):
                if isinstance(r, decimal.Decimal):
                    return str(int(r.scaleb(2)))
                if isinstance(r, bytes):
                    return r.hex()
                return r
            print(json.dumps([plain(apply(value(v))) for v in json.load(sys.stdin)]))
            """;

    /**
     * pyiceberg's read of the table under a bucket and day spec.
     */
    private static final String SPEC = ICEBERG + """
            t = table(sys.argv[1])
            rows = sorted(t.scan().to_arrow().column("id").to_pylist())
            files = t.inspect.files().to_pylist()
            parts = sorted((f["partition"]["id_bucket"], str(f["partition"]["ts_day"]))
                           for f in files if f["partition"].get("id_bucket") is not None)
            picked = sorted(t.scan(row_filter="id == 7").to_arrow().column("id").to_pylist())
            print(json.dumps({"rows": rows, "parts": parts, "picked": picked}))
            """;

    /**
     * Each data file's bounds as pyiceberg decodes them (by the file's lowest {@code id}), and the files each filter
     * of argv[2] (a JSON list of {@code [column, value]}) plans.
     */
    private static final String BOUNDS = ICEBERG + """
            from pyiceberg.expressions import EqualTo
            t = table(sys.argv[1])
            files = {}
            for f in t.inspect.files().to_pylist():
                metrics = f["readable_metrics"]
                files[text(metrics["id"]["lower_bound"])] = {
                    name: [text(m["lower_bound"]), text(m["upper_bound"])] for name, m in metrics.items()}
            planned = []
            for column, value in json.loads(sys.argv[2]):
                if isinstance(value, dict):
                    value = decimal.Decimal(value["decimal"]) if "decimal" in value else bytes.fromhex(value["hex"])
                scan = t.scan(row_filter=EqualTo(column, value))
                planned.append([len(list(scan.plan_files())), sorted(scan.to_arrow().column("id").to_pylist())])
            print(json.dumps({"files": files, "planned": planned}))
            """;

    /**
     * The schema pyiceberg reads, as each field's id, type and whether required, and the rows.
     */
    private static final String SCHEMA = ICEBERG + """
            t = table(sys.argv[1])
            arrow = t.scan().to_arrow()
            print(json.dumps({
                "fields": [[f.field_id, f.name, str(f.field_type), f.required] for f in t.schema().fields],
                "arrow": [str(f.type) for f in arrow.schema],
                "rows": [";".join(k + "=" + text(x) for k, x in sorted(r.items()))
                         for r in sorted(arrow.to_pylist(), key=lambda r: r["id"])],
            }))
            """;

    /**
     * Each data file's partition values, as text, for the files of the current spec (argv[2] its field name).
     */
    private static final String PARTS = ICEBERG + """
            t = table(sys.argv[1])
            parts = sorted(text(f["partition"].get(sys.argv[2])) for f in t.inspect.files().to_pylist()
                           if f["spec_id"] == t.metadata.default_spec_id)
            print(json.dumps({"rows": sorted(t.scan().to_arrow().column("id").to_pylist()), "parts": parts}))
            """;

    /**
     * A table of a {@code timestamp} column (Iceberg's, not adjusted to UTC), one row appended by pyiceberg.
     */
    private static final String NAIVE = CATALOG + """
            schema = pa.schema([pa.field("id", pa.int64(), nullable=False), ("ts", pa.timestamp("us"))])
            table = catalog.create_table("db.t", schema=schema, location=f"{warehouse}/t")
            table.append(pa.table({"id": pa.array([1], pa.int64()),
                                   "ts": pa.array([datetime.datetime(2021, 1, 2, 3, 4, 5)], pa.timestamp("us"))},
                                  schema=schema))
            """;

    /**
     * A table of a {@code uuid} column, two rows appended by pyiceberg.
     */
    private static final String UUID = CATALOG + """
            from pyiceberg.schema import Schema
            from pyiceberg.types import NestedField, LongType, UUIDType
            schema = Schema(NestedField(1, "id", LongType(), required=True),
                            NestedField(2, "u", UUIDType(), required=False))
            table = catalog.create_table("db.t", schema=schema, location=f"{warehouse}/t")
            table.append(pa.Table.from_pylist([{"id": i, "u": uuid.UUID(int=i).bytes} for i in (1, 2, 3)],
                                              schema=table.schema().as_arrow()))
            """;

    /**
     * The number of files pyiceberg plans for {@code u = v}, for each {@code v} of argv[2] (a JSON list).
     */
    private static final String PLANNED = ICEBERG + """
            from pyiceberg.expressions import EqualTo
            t = table(sys.argv[1])
            values = json.loads(sys.argv[2])
            print(json.dumps({"planned": [len(list(t.scan(row_filter=EqualTo("u", v)).plan_files())) for v in values]}))
            """;

    /**
     * The schema pyiceberg reads, and whether it reads the rows, or the error it reads them with.
     */
    private static final String UUIDS = ICEBERG + """
            t = table(sys.argv[1])
            fields = [[f.field_id, f.name, str(f.field_type), f.required] for f in t.schema().fields]
            try:
                values = [r["u"] for r in t.scan().to_arrow().to_pylist()]
                rows = sorted(str(uuid.UUID(bytes=v)) if isinstance(v, bytes) else str(v) for v in values)
                print(json.dumps({"fields": fields, "ok": True, "rows": rows}))
            except Exception as error:
                print(json.dumps({"fields": fields, "ok": False, "error": type(error).__name__ + ": " + str(error)}))
            """;
    /**
     * The columns of the bounds table, one of each type that has bounds.
     */
    private static final List<Field> TYPES = List.of(field("id", DataType.INT64), field("flag", DataType.BOOLEAN),
            field("small", DataType.INT32), field("single", DataType.FLOAT32), field("double", DataType.FLOAT64),
            Field.decimal("amount", 10, 2).withNullable(false), field("day", DataType.DATE), field("clock",
                    DataType.TIME),
            field("at", DataType.TIMESTAMP), field("name", DataType.STRING), field("raw",
                    DataType.BINARY));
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

    private static void pyiceberg() {
        available("python3", "-I", "-c", "import pyiceberg, pyarrow, sqlalchemy");
    }

    private static byte[] drain(final InputStream stream) {
        try (stream) {
            return stream.readAllBytes();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * The lines {@code script} prints with {@code arguments} and {@code input} on its stdin, after it succeeded.
     */
    private static List<String> python(final String input, final String script, final String... arguments) {
        final var command = new ArrayList<>(List.of("python3", "-I", "-c", script));
        command.addAll(List.of(arguments));
        try {
            final var process = new ProcessBuilder(command).start();
            try (var stdin = process.getOutputStream()) {
                stdin.write(input.getBytes(StandardCharsets.UTF_8));
            }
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
     * The JSON value {@code script} prints on its last line.
     */
    private static Object json(final String input, final String script, final String... arguments) {
        return ok(JSON.parse(python(input, script, arguments).getLast()));
    }

    /**
     * The JSON object {@code script} prints on its last line.
     */
    private static Map<?, ?> object(final String script, final String... arguments) {
        return (Map<?, ?>) json("", script, arguments);
    }

    /**
     * {@code value} as {@link #ICEBERG}'s {@code text} prints the value pyiceberg reads.
     */
    private static String text(final Object value) {
        return switch (value) {
            case null -> "null";
            case Boolean flag -> flag.toString();
            case Long number -> number.toString();
            case Integer number -> number.toString();
            case Float number -> "d" + HexFormat.of().toHexDigits(Double.doubleToRawLongBits(number));
            case Double number -> "d" + HexFormat.of().toHexDigits(Double.doubleToRawLongBits(number));
            case String string -> JSON.write(string);
            case Decimal number -> "n" + new BigDecimal(number.unscaled(), number.scale()).toPlainString();
            case Instant at -> "t" + Conversions.micros(at);
            case Duration at -> "c" + Conversions.micros(at);
            case byte[] bytes -> "x" + HexFormat.of().formatHex(bytes);
            default -> "?" + value.getClass().getSimpleName();
        };
    }

    /**
     * A table of {@code fields} from {@code rows}, each a list of values in field order.
     */
    private static Table rows(final List<Field> fields, final List<List<Object>> rows) {
        final var columns = new ArrayList<List<?>>();
        for (var i = 0; i < fields.size(); i++) {
            final var index = i;
            columns.add(rows.stream().map(row -> row.get(index)).collect(ArrayList::new, ArrayList::add,
                    ArrayList::addAll));
        }
        return table(fields, columns);
    }

    /**
     * A field not nullable.
     */
    private static Field field(final String name, final DataType type) {
        return Field.of(name, type, false);
    }

    private static Table longs(final String name, final long... values) {
        return table(List.of(field(name, DataType.INT64)), List.of(LongStream.of(values).boxed().toList()));
    }

    private static List<Source> sources() {
        final var random = new Random(3);
        final Supplier<String> text = () -> {
            final var builder = new StringBuilder();
            final var length = random.nextInt(12);
            for (var i = 0; i < length; i++) {
                // ASCII, Latin, CJK and a character outside the BMP.
                final int[] points = {0x61 + random.nextInt(26), 0xe0 + random.nextInt(20),
                        0x4e00 + random.nextInt(500), 0x1d11e};
                builder.appendCodePoint(points[random.nextInt(4)]);
            }
            return builder.toString();
        };
        final var low = Conversions.micros(Instant.parse("1900-01-01T00:00:00Z"));
        final var high = Conversions.micros(Instant.parse("2100-01-01T00:00:00Z"));
        final Supplier<Instant> instant = () -> Conversions.timestamp(low + (long) Math.floor(random.nextDouble()
                * (high - low)));
        final Function<Supplier<Object>, List<Object>> values = maker -> Stream.generate(maker).limit(200).toList();
        return List.of(
                new Source(DataType.INT32, "IntegerType()", values.apply(() -> random.nextLong(1L << 31)
                        - (1L << 30)), value -> value),
                new Source(DataType.INT64, "LongType()", values.apply(random::nextLong), value -> value),
                new Source(DataType.STRING, "StringType()", values.apply(text::get), value -> value),
                new Source(DataType.DATE, "DateType()", values.apply(() -> instant.get().truncatedTo(ChronoUnit.DAYS)),
                        value -> Conversions.days((Instant) value)),
                new Source(DataType.TIMESTAMP, "TimestampType()", values.apply(instant::get),
                        value -> Conversions.micros((Instant) value)),
                new Source(DataType.DECIMAL, "DecimalType(18, 2)", values.apply(() -> BigInteger.valueOf(random
                        .nextLong(1L << 31) - (1L << 30)).multiply(BigInteger.valueOf(random.nextInt(1000)))),
                        value -> Map.of("decimal", value.toString())),
                new Source(DataType.BINARY, "BinaryType()", values.apply(() -> {
                    final var bytes = new byte[random.nextInt(20)];
                    random.nextBytes(bytes);
                    return bytes;
                }), value -> Map.of("hex", HexFormat.of().formatHex((byte[]) value))));
    }

    static Stream<Arguments> transforms() {
        final var transforms = List.of(List.of("bucket[16]", "BucketTransform(16)"), List.of("bucket[7]",
                "BucketTransform(7)"), List.of("truncate[4]", "TruncateTransform(4)"),
                List.of("truncate[10]",
                        "TruncateTransform(10)"),
                List.of("year", "YearTransform()"), List.of("month", "MonthTransform()"),
                List.of("day", "DayTransform()"), List.of("hour", "HourTransform()"));
        final var runs = new ArrayList<Arguments>();
        for (final var source : sources()) {
            for (final var transform : transforms) {
                if (Transform.parse(transform.getFirst()).orElseThrow().result(source.type()).isPresent()) {
                    runs.add(Arguments.of(transform.getFirst(), source.type().name().toLowerCase(), source,
                            transform.get(1)));
                }
            }
        }
        return runs.stream();
    }

    // Tables this library writes, read by pyiceberg

    /**
     * A transform result as JSON compares it with pyiceberg's.
     */
    private static Object plain(final Object value) {
        return switch (value) {
            case Instant day -> Conversions.days(day);
            case BigInteger unscaled -> unscaled.toString();
            case byte[] bytes -> HexFormat.of().formatHex(bytes);
            default -> value;
        };
    }

    /**
     * Row {@code id} of the bounds table: three appends of three rows, each over a range of its own.
     */
    private static List<Object> typed(final long id) {
        return List.of(id, id >= 3, id * 10, (float) id + 0.5f, id * 1.25, BigInteger.valueOf(id * 101),
                Instant.parse("2024-01-01T00:00:00Z").plus(Duration.ofDays(id)), Duration.ofMinutes(id * 7),
                Instant.parse("2024-01-01T00:00:00Z").plus(Duration.ofHours(id * 5)), "n" + id,
                new byte[]{(byte) id, 1});
    }

    /**
     * A table partitioned by each transform: a spec field's source column, transform and the time column's form.
     */
    static Stream<Arguments> partitioned() {
        return Stream.of(Arguments.of("name", "identity"), Arguments.of("id", "bucket[8]"), Arguments.of("name",
                "truncate[2]"), Arguments.of("at", "year"), Arguments.of("at", "month"), Arguments.of("at", "day"),
                Arguments.of("at", "hour"), Arguments.of("day", "month"), Arguments.of("amount", "truncate[50]"),
                Arguments.of("raw", "bucket[3]"), Arguments.of("name", "void"));
    }

    /**
     * Each row this library reads of the table at {@code root}, as {@code <id> <u>}, sorted.
     */
    private static List<String> uuids(final Location root) {
        return ok(new IcebergReader(IcebergOptions.defaults()).read(LOCAL, root, ScanOptions.defaults())).rows()
                .stream().map(row -> row.get("id") + " " + row.get("u")).sorted().toList();
    }

    @BeforeEach
    void setup() throws IOException {
        directory = temporary.toRealPath();
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    // Tables pyiceberg writes, read here

    private String path(final String name) {
        return directory.resolve(name).toString();
    }

    @Test
    void testPyicebergReadsAnIcebergTableWhoseSnapshotsWereExpired() {
        pyiceberg();
        final var root = at("ice_expired/t");
        for (var b = 0L; b < 3; b++) {
            ok(WRITER.write(LOCAL, root, longs("id", b * 4, b * 4 + 1, b * 4 + 2, b * 4 + 3)));
        }
        ok(WRITER.expire(LOCAL, root, 1, null));
        final var read = object(EXPIRED, path("ice_expired/t"));
        // Three appends expired down to one, and every row of all three still reads.
        assertEquals(1L, read.get("nsnapshots"));
        assertEquals(12L, read.get("rows"));
    }

    @Test
    void testPyicebergReadsTheMetadataLogAndSnapshotLineage() {
        pyiceberg();
        final var root = at("ice_history/t");
        for (var b = 0L; b < 3; b++) {
            ok(WRITER.write(LOCAL, root, longs("id", b)));
        }
        final var read = object(HISTORY, path("ice_history/t"));
        // The two metadata files before the current.
        assertEquals(2L, read.get("metadata_log"));
        assertEquals(3L, read.get("history"));
        assertEquals(true, read.get("parents_linked"));
        assertNull(read.get("first_parent"));
    }

    @Test
    void testPyicebergReadsARepartitionedIcebergTable() {
        pyiceberg();
        final var root = at("ice_repart/t");
        final var rows = table(List.of(field("id", DataType.INT64), field("country", DataType.STRING),
                field("region", DataType.STRING)),
                List.of(List.of(0L, 1L, 2L), List.of("de", "fr", "ca"),
                        List.of("eu", "eu", "us")));
        ok(new IcebergWriter(IcebergOptions.builder().partitions(List.of("region")).build()).write(LOCAL, root, rows));
        ok(new IcebergWriter(IcebergOptions.builder().partitions(List.of("country")).mode(IcebergWriteMode.OVERWRITE)
                .build()).write(LOCAL, root, rows));
        final var read = object(REPARTITIONED, path("ice_repart/t"));
        assertEquals(2L, read.get("nspecs"));
        assertEquals(1L, read.get("default_spec"));
        assertEquals(3L, read.get("rows"));
        assertEquals(List.of("de", "fr", "ca"), read.get("country"));
        // A manifest mislabelled spec 0 makes pyiceberg read country's value as region and prune these away.
        assertEquals(2L, read.get("region_eu"));
    }

    @Test
    void testPyicebergReadsPartitionedIceberg() {
        pyiceberg();
        final var rows = table(List.of(field("id", DataType.INT64), field("p", DataType.STRING)),
                List.of(List.of(1L, 2L, 3L, 4L), List.of("a", "a", "b", "b")));
        ok(new IcebergWriter(IcebergOptions.builder().partitions(List.of("p")).build()).write(LOCAL,
                at("ice_part/t"), rows));
        final var read = object(PARTITIONED, path("ice_part/t"));
        assertEquals(1L, read.get("nparts"));
        assertEquals(4L, read.get("rows"));
    }

    // Partition transforms, against pyiceberg's

    @Test
    void testPyicebergReadsIcebergWithDecimal102() {
        pyiceberg();
        final var rows = table(List.of(field("id", DataType.INT64), Field.decimal("dec", 10, 2).withNullable(false)),
                List.of(List.of(1L, 2L, 3L, 4L), List.of(BigInteger.valueOf(12345), BigInteger.valueOf(200),
                        BigInteger.valueOf(-50), BigInteger.valueOf(9999))));
        ok(WRITER.write(LOCAL, at("ice_dec/t"), rows));
        final var read = object(DECIMAL, path("ice_dec/t"));
        assertEquals("decimal128(10, 2)", read.get("dec_type"));
        assertEquals(4L, read.get("rows"));
    }

    /**
     * pyiceberg scans a table partitioned by a decimal and a time: the partition values are written in the spec's
     * Avro forms.
     */
    @Test
    void testPyicebergScansATablePartitionedByADecimalAndATime() {
        pyiceberg();
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 6; i++) {
            rows.add(Map.of("id", i, "dec", BigInteger.valueOf(i % 3 * 150 - 100), "tm", Duration.ofHours(i % 2)));
        }
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false), Field.decimal("dec", 10, 2),
                Field.of("tm", DataType.TIME)));
        ok(new IcebergWriter(IcebergOptions.builder().partitions(List.of("dec", "tm")).build()).write(LOCAL, at("t"),
                ok(Table.rows("t", rows, schema))));
        assertEquals(6, ok(new IcebergReader(IcebergOptions.defaults()).read(LOCAL, at("t"),
                ScanOptions.defaults())).size());
        final var read = object("""
                import json, sys
                from pyiceberg.table import StaticTable
                t = StaticTable.from_metadata(sys.argv[1])
                a = t.scan().to_arrow()
                parts = sorted(str(f["partition"]["dec"]) + " " + str(f["partition"]["tm"])
                               for f in t.inspect.files().to_pylist())
                print(json.dumps({"ids": sorted(a.column("id").to_pylist()), "parts": parts}))
                """, Tables.latest(directory.resolve("t")).toString());
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L), read.get("ids"));
        assertEquals(List.of("-1.00 00:00:00", "-1.00 01:00:00", "0.50 00:00:00", "0.50 01:00:00", "2.00 00:00:00",
                "2.00 01:00:00"), read.get("parts"));
    }

    @Test
    void testLibbigdataReadsPyicebergTypedIcebergDecimalTimestamp() {
        pyiceberg();
        python("", TYPED, path("pyice"));
        final var table = ok(ok(DataFrame.read(at("pyice/t"), IcebergOptions.defaults())).execute());
        // 123.45, unscaled.
        assertEquals(BigInteger.valueOf(12345), table.column("amt").value().orElseThrow().values().getFirst());
        assertInstanceOf(Instant.class, table.column("ts").value().orElseThrow().values().getFirst());
    }

    @Test
    void testAColumnDroppedAndReAddedReadsNullForOlderFilesPyiceberg() {
        pyiceberg();
        python("", READD, path("pyice_readd"));
        // The old files hold a physical column a under the dropped field id; the re-added a has a new id.
        final var frame = ok(DataFrame.read(at("pyice_readd/t"), IcebergOptions.defaults()));
        final var read = new TreeMap<Long, Object>();
        for (final var row : ok(frame.execute()).rows()) {
            read.put((Long) row.get("id"), row.get("a"));
        }
        final var expected = new TreeMap<Long, Object>();
        expected.put(1L, null);
        expected.put(2L, null);
        expected.put(3L, "new3");
        assertEquals(expected, read);
        assertEquals(0, ok(frame.filter("a = 'old1'").execute()).size());
    }

    @Test
    void testAFileWithoutFieldIdsReadsThroughTheNameMapping() {
        pyiceberg();
        python("", MAPPED, path("pyice_mapped"));
        // add_files leaves the file where it was, outside the table directory.
        final var table = ok(new IcebergReader(IcebergOptions.builder().external(true).build()).read(LOCAL,
                at("pyice_mapped/t"), ScanOptions.defaults()));
        assertEquals(Map.of(1L, "x", 2L, "y"), table.rows().stream().collect(Collectors.toMap(row -> (Long) row
                .get("id"), row -> row.get("b"))));
    }

    /**
     * A rename survives an append for files without field ids: a commit merges into the name mapping, so a file
     * pyiceberg's {@code add_files} added under the old name still reads by it after a rename, here and in pyiceberg.
     */
    @Test
    void testARenameSurvivesAnAppendOfFilesWithoutFieldIds() {
        pyiceberg();
        python("", RENAMED, path("pyice_renamed"));
        final var root = at("pyice_renamed/wh/ns/t");
        ok(WRITER.write(LOCAL, root, rows(List.of(Field.of("id", DataType.INT64), Field.of("new", DataType.STRING)),
                List.of(List.of(3L, "z")))));
        final var ours = ok(new IcebergReader(IcebergOptions.defaults()).read(LOCAL, root, ScanOptions.defaults()));
        assertEquals(Map.of(1L, "x", 2L, "y", 3L, "z"), ours.rows().stream().collect(Collectors.toMap(row -> (Long) row
                .get("id"), row -> row.get("new"))));
        final var theirs = object(ICEBERG + """
                rows = table(sys.argv[1]).scan().to_arrow().to_pylist()
                print(json.dumps({str(r["id"]): r["new"] for r in rows}))
                """, path("pyice_renamed/wh/ns/t"));
        assertEquals(Map.of("1", "x", "2", "y", "3", "z"), theirs);
    }

    // Bounds, transforms, timestamps and uuids

    @Test
    void testPyicebergReadsATagAfterLibbigdataExpiresSnapshots() {
        pyiceberg();
        python("", TAG, path("pyice_tag"));
        // pyiceberg's overwrite commits two snapshots (delete, then append); those two expire, the tagged one stays.
        assertEquals(2, ok(WRITER.expire(LOCAL, at("pyice_tag/t"), 1, null)));
        final var read = object(TAGGED, path("pyice_tag/t"));
        assertEquals(List.of(2L, 3L), read.get("current"));
        assertEquals(List.of(1L), read.get("tag"));
    }

    @ParameterizedTest(name = "{0} of {1}")
    @MethodSource("transforms")
    void testNameOfTypeName(final String name, final String type, final Source source, final String python) {
        pyiceberg();
        final var transform = Transform.parse(name).orElseThrow();
        final var given = JSON.write(source.values().stream().map(source.given()).toList());
        final var read = json(given, TRANSFORM, source.python(), python);
        assertEquals(source.values().stream().map(value -> plain(transform.apply(value, source.type()))).toList(),
                read, name + " of " + type);
    }

    @Test
    void testPyicebergReadsAnAppendUnderABucketAndDaySpec() {
        pyiceberg();
        final var root = directory.resolve("t");
        final Function<List<Long>, Table> events = ids -> table(List.of(field("id", DataType.INT64),
                Field.of("ts", DataType.TIMESTAMP)),
                List.of(ids, ids.stream().map(id -> Instant.parse(
                        "2024-01-01T00:00:00Z").plus(Duration.ofDays(id % 3)).plus(Duration.ofHours(id))).toList()));
        ok(WRITER.write(LOCAL, at("t"), events.apply(List.of(0L))));
        Tables.respec(root, List.of(List.of("id", "bucket[4]", "id_bucket"), List.of("ts", "day", "ts_day")));
        ok(WRITER.write(LOCAL, at("t"), events.apply(LongStream.rangeClosed(1, 12).boxed().toList())));
        final var read = object(SPEC, root.toString());
        assertEquals(LongStream.rangeClosed(0, 12).boxed().toList(), read.get("rows"));
        assertEquals(List.of(7L), read.get("picked"));
        final var bucket = Transform.parse("bucket[4]").orElseThrow();
        final var day = Transform.parse("day").orElseThrow();
        final var expected = LongStream.rangeClosed(1, 12).mapToObj(id -> bucket.apply(id, DataType.INT64) + " "
                + day.apply(Instant.parse("2024-01-01T00:00:00Z").plus(Duration.ofDays(id % 3)).plus(Duration
                        .ofHours(id)), DataType.TIMESTAMP).toString().substring(0, 10))
                .collect(Collectors.toSet());
        assertEquals(expected, ((List<?>) read.get("parts")).stream().map(part -> ((List<?>) part).getFirst() + " "
                + ((List<?>) part).get(1)).collect(Collectors.toSet()));
    }

    @Test
    void testPyicebergDecodesTheBoundsWrittenHereAndPrunesByThem() {
        pyiceberg();
        final var root = at("bounds");
        for (var file = 0L; file < 3; file++) {
            final var rows = new ArrayList<List<Object>>();
            for (var id = file * 3; id < file * 3 + 3; id++) {
                rows.add(typed(id));
            }
            ok(WRITER.write(LOCAL, root, rows(TYPES, rows)));
        }
        // Each typed column filtered on row 4's value, which only the second file's bounds hold.
        final var row = typed(4);
        final var filters = new ArrayList<List<Object>>();
        for (var i = 0; i < TYPES.size(); i++) {
            final var field = TYPES.get(i);
            final Object value = switch (row.get(i)) {
                case BigInteger unscaled -> Map.of("decimal", new BigDecimal(unscaled, 2).toPlainString());
                case byte[] bytes -> Map.of("hex", HexFormat.of().formatHex(bytes));
                case Instant at when field.type() == DataType.DATE -> at.toString().substring(0, 10);
                case Instant at -> at.toString().replace("Z", "+00:00");
                case Duration clock -> String.format("%02d:%02d:00", clock.toHours(), clock.toMinutesPart());
                case Float single -> single.doubleValue();
                default -> row.get(i);
            };
            if (!field.name().equals("flag")) {
                filters.add(List.of(field.name(), value));
            }
        }
        final var read = object(BOUNDS, path("bounds"), JSON.write(filters));
        final var files = new LinkedHashMap<String, Object>();
        for (var file = 0L; file < 3; file++) {
            final var low = typed(file * 3);
            final var high = typed(file * 3 + 2);
            final var bounds = new LinkedHashMap<String, Object>();
            for (var i = 0; i < TYPES.size(); i++) {
                final Object lower = low.get(i) instanceof BigInteger unscaled ? new Decimal(unscaled, 2) : low.get(i);
                final Object upper = high.get(i) instanceof BigInteger unscaled ? new Decimal(unscaled, 2)
                        : high.get(i);
                // A timestamptz bound reads as an instant (z), where a date reads as a date (t).
                final var zoned = TYPES.get(i).type() == DataType.TIMESTAMP;
                bounds.put(TYPES.get(i).name(), List.of(zoned ? text(lower).replace('t', 'z') : text(lower),
                        zoned ? text(upper).replace('t', 'z') : text(upper)));
            }
            files.put(String.valueOf(file * 3), bounds);
        }
        assertEquals(files, read.get("files"));
        // Every filter plans the second file alone, and reads row 4.
        assertEquals(Stream.generate(() -> List.of(1L, List.of(4L))).limit(filters.size()).toList(),
                read.get("planned"));
    }

    @ParameterizedTest(name = "{1} of {0}")
    @MethodSource("partitioned")
    void testPyicebergReadsATablePartitionedByEachTransform(final String column, final String name) {
        pyiceberg();
        final var root = directory.resolve("t");
        ok(WRITER.write(LOCAL, at("t"), rows(TYPES, List.of(typed(0)))));
        Tables.respec(root, List.of(List.of(column, name, "part")));
        final var rows = LongStream.range(1, 9).mapToObj(InteropTests::typed).toList();
        ok(WRITER.write(LOCAL, at("t"), rows(TYPES, rows)));
        final var read = object(PARTS, root.toString(), "part");
        assertEquals(LongStream.range(0, 9).boxed().toList(), read.get("rows"));
        final var transform = Transform.parse(name).orElseThrow();
        final var index = TYPES.stream().map(Field::name).toList().indexOf(column);
        final var type = TYPES.get(index).type();
        final var expected = rows.stream().map(row -> transform.apply(row.get(index), type))
                .map(value -> text(value instanceof BigInteger unscaled ? new Decimal(unscaled, 2) : value)).distinct()
                .sorted()
                .toList();
        assertEquals(expected, read.get("parts"));
    }

    @Test
    void testPyicebergReadsTimestamptzAtUTC() {
        pyiceberg();
        final var at = Instant.parse("2021-01-02T03:04:05.000006Z");
        ok(WRITER.write(LOCAL, at("tz"), table(List.of(field("id", DataType.INT64), Field.of("ts",
                DataType.TIMESTAMP)), List.of(List.of(1L), List.of(at)))));
        final var read = object(SCHEMA, path("tz"));
        assertEquals(List.of(List.of(1L, "id", "long", true), List.of(2L, "ts", "timestamptz", false)),
                read.get("fields"));
        assertEquals(List.of("int64", "timestamp[us, tz=UTC]"), read.get("arrow"));
        assertEquals(List.of("id=1;ts=z" + Conversions.micros(at)), read.get("rows"));
    }

    @Test
    void testPyicebergReadsAnAppendToATimestampColumn() {
        pyiceberg();
        python("", NAIVE, path("naive"));
        final var at = Instant.parse("2022-03-04T05:06:07Z");
        ok(WRITER.write(LOCAL, at("naive/t"), table(List.of(field("id", DataType.INT64), Field.of("ts",
                DataType.TIMESTAMP)), List.of(List.of(2L), List.of(at)))));
        final var read = object(SCHEMA, path("naive/t"));
        assertEquals(List.of(List.of(1L, "id", "long", true), List.of(2L, "ts", "timestamp", false)),
                read.get("fields"));
        assertEquals(List.of("int64", "timestamp[us]"), read.get("arrow"));
        // The wall-clock time at UTC, the same microseconds.
        assertEquals(List.of("id=1;ts=t" + Conversions.micros(Instant.parse("2021-01-02T03:04:05Z")),
                "id=2;ts=t" + Conversions.micros(at)), read.get("rows"));
        assertEquals(List.of(Instant.parse("2021-01-02T03:04:05Z"), at), ok(new IcebergReader(IcebergOptions
                .defaults()).read(LOCAL, at("naive/t"), ScanOptions.defaults())).rows().stream()
                .sorted(Comparator.comparing(row -> (Long) row.get("id"))).map(row -> row.get("ts")).toList());
    }

    /**
     * pyiceberg's {@code uuid} column, a 16-byte {@code fixed}, reads here as its text, and a row this library appends
     * to it is one pyiceberg reads with the same value.
     */
    @Test
    void testThisLibraryReadsAndAppendsToAPyicebergUuidColumn() {
        pyiceberg();
        python("", UUID, path("uuid"));
        final var root = at("uuid/t");
        assertEquals(List.of("1 " + UUIDTests.text(1), "2 " + UUIDTests.text(2), "3 " + UUIDTests.text(3)),
                uuids(root));
        ok(WRITER.write(LOCAL, root, table(List.of(Field.of("id", DataType.INT64, false), Field.of("u",
                DataType.STRING)), List.of(List.of(4L), List.of(UUIDTests.text(4))))));
        final var read = object(UUIDS, path("uuid/t"));
        assertEquals(true, read.get("ok"), String.valueOf(read.get("error")));
        assertEquals(LongStream.rangeClosed(1, 4).mapToObj(UUIDTests::text).toList(), read.get("rows"));
        assertEquals(LongStream.rangeClosed(1, 4).mapToObj(id -> id + " " + UUIDTests.text(id)).toList(),
                uuids(root));
    }

    /**
     * A {@code uuid} table this library created, appended to and rewrote by a DELETE ({@link UUIDTests#lifecycle})
     * is one pyiceberg reads, as a {@code uuid} column, with the values this library reads.
     */
    @Test
    void testPyicebergReadsAUuidColumnThisLibraryWroteAndRewrote() {
        pyiceberg();
        final var root = UUIDTests.lifecycle(directory.resolve("strings"), false);
        assertEquals(List.of("1 " + UUIDTests.text(1), "3 " + UUIDTests.text(3), "4 " + UUIDTests.text(4)),
                uuids(root));
        final var read = object(UUIDS, root.path());
        assertEquals(List.of(List.of(1L, "id", "long", true), List.of(2L, "u", "uuid", false)), read.get("fields"));
        assertEquals(true, read.get("ok"), String.valueOf(read.get("error")));
        assertEquals(List.of(UUIDTests.text(1), UUIDTests.text(3), UUIDTests.text(4)), read.get("rows"));
        // pyiceberg plans by the 16-byte bounds: each file holds one of 3 and 4 (bounds 1 to 3, and 4), neither 9.
        // (pyiceberg 0.11 cannot list a uuid table's files or filter its rows, its own tables included.)
        final var planned = object(PLANNED, root.path(), JSON.write(List.of(UUIDTests.text(3), UUIDTests.text(4),
                UUIDTests.text(9))));
        assertEquals(List.of(1L, 1L, 0L), planned.get("planned"));
    }

    /**
     * A table this library partitioned by identity on a {@code uuid} column ({@link UUIDTests#lifecycle}), its
     * partition values the Iceberg spec's 16-byte {@code fixed}, is one pyiceberg reads. pyiceberg 0.11 decodes
     * those values as UUIDs but cannot plan by them (it compares its decoded {@code UUID} with a literal's bytes, so
     * {@code u = <uuid>} plans no file), and cannot write such a table (pyarrow cannot group by its uuid type).
     */
    @Test
    void testPyicebergReadsAUuidIdentityPartitionedTable() {
        pyiceberg();
        final var root = UUIDTests.lifecycle(directory.resolve("partitioned"), true);
        final var read = object(UUIDS, root.path());
        assertEquals(true, read.get("ok"), String.valueOf(read.get("error")));
        assertEquals(List.of(UUIDTests.text(1), UUIDTests.text(3), UUIDTests.text(4)), read.get("rows"));
    }

    /**
     * A source type: its pyiceberg type, its values, and each value as the script takes it.
     */
    private record Source(DataType type, String python, List<Object> values, Function<Object, Object> given) {
    }
    /**
     * pyiceberg, DuckDB's {@code iceberg_scan} and Spark read an Iceberg table after {@code ALTER TABLE}, as Dart's
     * {@code alter_interop_test.dart} has them. Spark is left out when it is not available.
     */
    @Nested
    class Alter {

        /**
         * Each engine's read of the tables argv[2] (each name's root and newest metadata file), Spark's when argv[1]
         * is its JDK; prints {@code RESULT} and each engine's rows by i, or its error.
         */
        private static final String READ = """
                import glob, json, os, subprocess, sys
                from pyiceberg.table import StaticTable
                tables = json.loads(sys.argv[2])
                spark = None
                if sys.argv[1]:
                    os.environ["JAVA_HOME"] = sys.argv[1]
                    from pyspark.sql import SparkSession
                    jar = glob.glob(os.path.expanduser("%s"))[0]
                    spark = (SparkSession.builder.master("local[1]").config("spark.jars", jar)
                             .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                             .getOrCreate())
                    spark.sparkContext.setLogLevel("ERROR")
                def rows(found):
                    return sorted(found, key=lambda r: r["i"])
                out = {}
                for name, t in tables.items():
                    read = {}
                    def attempt(engine, get):
                        try:
                            read[engine] = rows(get())
                        except Exception as error:
                            read[engine] = "error: " + str(error).split("\\n")[0][:300]
                    if spark:
                        attempt("spark", lambda: [r.asDict() for r in spark.read.format("iceberg").load(t["root"])
                                                  .collect()])
                    attempt("pyiceberg", lambda: StaticTable.from_metadata(t["metadata"]).scan().to_arrow()
                            .to_pylist())
                    duck = subprocess.run(["duckdb", "-json", "-c", "SET autoinstall_known_extensions = false; "
                        f"LOAD iceberg; SELECT * FROM iceberg_scan('{t['root']}', allow_moved_paths=true)"],
                        capture_output=True, text=True)
                    read["duckdb"] = (rows(json.loads(duck.stdout or "[]")) if duck.returncode == 0
                                      else "error: " + duck.stderr)
                    out[name] = read
                if spark:
                    spark.stop()
                print("RESULT " + json.dumps(out))
                """.formatted(DMLInteropTests.JAR);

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
         * A table of {@code i} and {@code s}, one row, at {@code root}.
         */
        private static void write(final Path root) {
            ok(WRITER.write(LOCAL, Location.file(root.toString()), rows(List.of(Field.of("i", DataType.INT64),
                    Field.of("s", DataType.STRING)), List.of(List.of(1L, "a")))));
        }

        @Test
        void testEnginesReadAnIcebergTableAfterEachAlter() {
            pyiceberg();
            DMLInteropTests.duckdb();
            final var changes = new LinkedHashMap<String, List<Object>>();
            changes.put("add", List.of("ADD COLUMN c INTEGER", "(2, 'b', 20)", List.of(pairs("i", 1L, "s", "a",
                    "c", null), pairs("i", 2L, "s", "b", "c", 20L))));
            changes.put("rename", List.of("RENAME COLUMN s TO t", "(2, 'b')", List.of(pairs("i", 1L, "t", "a"),
                    pairs("i", 2L, "t", "b"))));
            changes.put("drop", List.of("DROP COLUMN s", "(2)", List.of(pairs("i", 1L), pairs("i", 2L))));
            final var tables = new LinkedHashMap<String, Object>();
            for (final var change : changes.entrySet()) {
                final var root = temporary.resolve(change.getKey());
                write(root);
                sql("ALTER TABLE '" + root + "' " + change.getValue().get(0));
                sql("INSERT INTO '" + root + "' VALUES " + change.getValue().get(1));
                tables.put(change.getKey(), Map.of("root", root.toString(), "metadata", Tables.latest(root)
                        .toString()));
            }
            final var java = DMLInteropTests.spark();
            final var lines = python("", READ, java == null ? "" : java, JSON.write(tables));
            final var result = lines.stream().filter(line -> line.startsWith("RESULT ")).findFirst().orElseThrow();
            final var read = (Map<?, ?>) ok(JSON.parse(result.substring(7)));
            final var engines = java == null ? List.of("pyiceberg", "duckdb") : List.of("spark", "pyiceberg",
                    "duckdb");
            for (final var change : changes.entrySet()) {
                for (final var name : engines) {
                    assertEquals(change.getValue().get(2), ((Map<?, ?>) read.get(change.getKey())).get(name), name
                            + " " + change.getKey());
                }
            }
        }

        @Test
        void testPyicebergReadsThePropertiesThisLibrarySet() {
            pyiceberg();
            final var root = temporary.resolve("props");
            ok(WRITER.write(LOCAL, Location.file(root.toString()), longs("i", 1L)));
            sql("ALTER TABLE '" + root + "' SET TBLPROPERTIES ('write.delete.mode' = 'merge-on-read', "
                    + "'commit.manifest.min-count-to-merge' = '4', 'owner' = 'a')");
            sql("ALTER TABLE '" + root + "' UNSET TBLPROPERTIES ('owner')");
            final var read = object("""
                    import json, sys
                    from pyiceberg.table import StaticTable
                    properties = StaticTable.from_metadata(sys.argv[1]).properties
                    print(json.dumps({key: properties.get(key) for key in
                        ["write.delete.mode", "commit.manifest.min-count-to-merge", "owner"]}))
                    """, Tables.latest(root).toString());
            assertEquals(pairs("write.delete.mode", "merge-on-read", "commit.manifest.min-count-to-merge", "4",
                    "owner", null), read);
        }
    }
}
