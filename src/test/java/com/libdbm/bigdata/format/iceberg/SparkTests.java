package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.iceberg.internal.Planner;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static com.libdbm.bigdata.format.iceberg.DMLInteropTests.SPARK;
import static com.libdbm.bigdata.format.iceberg.DMLInteropTests.SPARKLESS;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Spark 4.1 with the Iceberg 1.10 runtime (from the Ivy cache, under a JDK 21; nothing installed): this library reads
 * Spark's format version 3 tables (merge-on-read DELETE, UPDATE and MERGE as deletion vectors, with row lineage;
 * nanosecond columns added through Iceberg's API, since Spark cannot write them) and its merge-on-read version 2
 * tables, and Spark reads tables written here (every type, each transform, after expiry). The type differences Spark
 * shows are asserted and listed in each test; a {@code uuid} column reads alike both ways. Each test is skipped, saying
 * why, without pyspark, the runtime jar or a JDK 21.
 */
@Tag("interop")
@Timeout(300)
class SparkTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();

    private static final IcebergWriter WRITER = new IcebergWriter(DEFAULTS);

    /**
     * Reads each table of argv[3] (a JSON list of roots) by path, printing, for each, its Spark schema (each field's
     * name and type) and its rows as {@code to_json} (timestamps to the microsecond), sorted, or the error: its first
     * Java exception's line, or its first line.
     */
    private static final String READ = SPARK + """
            out = {}
            for root in json.loads(sys.argv[3]):
                try:
                    frame = spark.read.format("iceberg").load(root)
                    text = "to_json(struct(*), map('timestampFormat', 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX'))"
                    out[root] = {"schema": [[f.name, f.dataType.simpleString()] for f in frame.schema.fields],
                                 "rows": sorted(r[0] for r in frame.selectExpr(text).collect())}
                except Exception as error:
                    lines = str(error).split("\\n")
                    causes = [line.strip() for line in lines if "Exception: " in line]
                    out[root] = {"error": (causes[0] if causes else lines[0])[:300]}
            spark.stop()
            print("RESULT " + json.dumps(out))
            """;

    /**
     * Runs each statement of argv[3] (a JSON list): a string as Spark SQL, or {@code [table, column, type]} adding a
     * column of an Iceberg type Spark has no form for through Iceberg's API (or, for the type {@code identity}, an
     * identity partition field over the column, as the SQL extensions' {@code ADD PARTITION FIELD} would); prints
     * the last query's rows, each its values joined by spaces, sorted.
     */
    private static final String WRITE = SPARK + """
            types = spark._jvm.org.apache.iceberg.types.Types
            forms = {"timestamp_ns": types.TimestampNanoType.withoutZone(),
                     "timestamptz_ns": types.TimestampNanoType.withZone(), "uuid": types.UUIDType.get()}
            catalog = spark._jsparkSession.sessionState().catalogManager().catalog("local").icebergCatalog()
            rows = []
            for statement in json.loads(sys.argv[3]):
                if isinstance(statement, list):
                    name = spark._jvm.org.apache.iceberg.catalog.TableIdentifier.parse(statement[0])
                    if statement[2] == "identity":
                        catalog.loadTable(name).updateSpec().addField(statement[1]).commit()
                    else:
                        catalog.loadTable(name).updateSchema().addColumn(statement[1], forms[statement[2]]).commit()
                    if statement[2] in ("uuid", "identity"):
                        # Spark cannot load a table with a nanosecond column, so only a uuid column is refreshed.
                        spark.sql(f"REFRESH TABLE local.{statement[0]}")
                    continue
                frame = spark.sql(statement)
                if frame.columns:
                    rows = sorted(" ".join("null" if v is None else str(v) for v in r) for r in frame.collect())
            spark.stop()
            print("RESULT " + json.dumps(rows))
            """;

    @TempDir
    Path temporary;

    private Path directory;

    private String java;

    /**
     * The rows this library reads from the table at {@code root}, as {@link #WRITE} prints Spark's.
     */
    private static List<String> lines(final Location root) {
        final var table = read(root);
        return table.rows().stream()
                .map(row -> String.join(" ",
                        table.schema().fields().stream().map(field -> String.valueOf(row.get(field.name()))).toList()))
                .sorted().toList();
    }

    private static Table read(final Location root) {
        return ok(new IcebergReader(DEFAULTS).read(LOCAL, root, ScanOptions.defaults()));
    }

    /**
     * The row {@code id}, {@link UUIDTests#text}, as Spark's {@code to_json} writes it.
     */
    private static String json(final long id) {
        return "{\"id\":" + id + ",\"u\":\"" + UUIDTests.text(id) + "\"}";
    }

    @BeforeEach
    void setup() throws IOException {
        directory = temporary.toRealPath();
        java = DMLInteropTests.spark();
        assumeTrue(java != null, "Spark is not available: " + SPARKLESS);
    }

    /**
     * Runs {@code statements} as {@link #WRITE} does, giving the last query's rows.
     */
    @SuppressWarnings("unchecked")
    private List<String> spark(final Object... statements) {
        final var lines = DMLInteropTests.python(WRITE, java, directory.resolve("warehouse").toString(),
                JSON.write(List.of(statements)));
        final var result = lines.stream().filter(line -> line.startsWith("RESULT ")).findFirst().orElseThrow();
        return (List<String>) ok(JSON.parse(result.substring(7)));
    }

    /**
     * What Spark reads from each table of {@code roots}, by root.
     */
    @SuppressWarnings("unchecked")
    private Map<String, Map<String, Object>> scan(final Location... roots) {
        final var lines = DMLInteropTests.python(READ, java, directory.resolve("warehouse").toString(),
                JSON.write(List.of(roots).stream().map(Location::path).toList()));
        final var result = lines.stream().filter(line -> line.startsWith("RESULT ")).findFirst().orElseThrow();
        return (Map<String, Map<String, Object>>) ok(JSON.parse(result.substring(7)));
    }

    private Location warehouse(final String table) {
        return Location.file(directory.resolve("warehouse/ns/" + table).toString());
    }

    @Test
    void testSparkReadsEveryTypeWrittenHere() {
        final var every = DuckDBTests.every();
        final var timed = Location.file(directory.resolve("timed").toString());
        ok(WRITER.write(LOCAL, timed, every));
        // Spark has no time type: a table with a time column is refused whole.
        final var root = Location.file(directory.resolve("every").toString());
        final var rows = every.rows().stream().map(row -> {
            final var copy = new LinkedHashMap<>(row);
            copy.remove("t");
            return (Map<String, Object>) copy;
        }).toList();
        ok(WRITER.write(LOCAL, root, ok(Table.rows("t", rows, new Schema(every.schema().fields().stream().filter(
                field -> !field.name().equals("t")).toList())))));
        final var read = scan(timed, root);
        assertEquals(Map.of("error", "Spark does not support time fields"), read.get(timed.path()));
        // Spark's types are this library's, by their Spark names: a timestamptz is Spark's (instant) timestamp.
        assertEquals(List.of(List.of("id", "bigint"), List.of("b", "boolean"), List.of("i32", "int"),
                List.of("f32", "float"), List.of("f64", "double"), List.of("s", "string"), List.of("y", "binary"),
                List.of("d", "date"), List.of("ts", "timestamp"), List.of("dec", "decimal(10,2)"),
                List.of("big", "decimal(38,6)"), List.of("l", "array<bigint>"), List.of("st",
                        "struct<a:bigint,z:string>"),
                List.of("m", "map<string,bigint>")),
                read.get(root.path()).get("schema"));
        assertEquals(List.of("{\"id\":1,\"b\":true,\"i32\":-2147483648,\"f32\":1.5,\"f64\":-0.0,"
                + "\"s\":\"héllo \\\"q\\\"\",\"y\":\"AAH/\",\"d\":\"2024-02-29\","
                + "\"ts\":\"2024-02-29 12:34:56.789012Z\",\"dec\":123.45,"
                + "\"big\":9999999999999999999999999999999.999999,\"l\":[1,2],\"st\":{\"a\":1,\"z\":\"x\"},"
                + "\"m\":{\"k\":1}}",
                "{\"id\":2}",
                "{\"id\":3,\"b\":false,\"i32\":2147483647,\"f32\":-0.25,\"f64\":\"NaN\",\"s\":\"\","
                        + "\"y\":\"\",\"d\":\"1969-12-31\",\"ts\":\"1969-12-31 23:59:59.999999Z\",\"dec\":-0.01,"
                        + "\"big\":-9999999999999999999999999999999.999999,\"l\":[],\"st\":{\"z\":\"y\"},\"m\":{}}"),
                read.get(root.path()).get("rows"));
    }

    @Test
    void testReadsASparkVersionThreeTableAfterMergeOnReadDeleteUpdateAndMerge() {
        final var spark = spark("CREATE TABLE local.ns.t (id bigint, name string) USING iceberg TBLPROPERTIES ("
                + "'format-version'='3', 'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read', "
                + "'write.merge.mode'='merge-on-read')",
                "INSERT INTO local.ns.t SELECT id, concat('n', id) FROM range(0, 10)",
                "DELETE FROM local.ns.t WHERE id = 1",
                "UPDATE local.ns.t SET name = 'u' WHERE id IN (2, 5)",
                "MERGE INTO local.ns.t t USING (SELECT 3L AS id, 'm' AS name UNION ALL SELECT 20L, 'i') s "
                        + "ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
                "SELECT id, name FROM local.ns.t");
        final var root = warehouse("t");
        assertEquals(List.of("0 n0", "2 u", "20 i", "3 m", "4 n4", "5 u", "6 n6", "7 n7", "8 n8", "9 n9"), spark);
        assertEquals(spark, lines(root));
        final var metadata = ok(new IcebergReader(DEFAULTS).metadata(LOCAL, root));
        assertEquals(3L, metadata.json().get("format-version"));
        // Row lineage: 10 rows inserted, 2 rewritten by the UPDATE and 2 written by the MERGE.
        assertEquals(14L, metadata.json().get("next-row-id"));
        final var plan = Planner.plan(LOCAL, root, metadata, DEFAULTS, null);
        // Every delete is a deletion vector.
        assertEquals(List.of("PUFFIN"), plan.positions().stream().map(delete -> delete.entry().file().format()
                .toUpperCase(Locale.ROOT)).distinct().toList());
    }

    @Test
    void testReadsASparkMergeOnReadVersionTwoTable() {
        final var spark = spark("CREATE TABLE local.ns.t (id bigint, name string, p bigint) USING iceberg "
                + "PARTITIONED BY (p) TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read', "
                + "'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read')",
                "INSERT INTO local.ns.t SELECT id, concat('n', id), id % 3 FROM range(0, 12)",
                "DELETE FROM local.ns.t WHERE id IN (1, 7)",
                "UPDATE local.ns.t SET name = 'u', p = 9 WHERE id < 4",
                "MERGE INTO local.ns.t t USING (SELECT 5L AS id, 'm' AS name, 5L AS p UNION ALL "
                        + "SELECT 30L, 'i', 0L) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * "
                        + "WHEN NOT MATCHED THEN INSERT *",
                "SELECT id, name, p FROM local.ns.t");
        final var root = warehouse("t");
        assertEquals(List.of("0 u 9", "10 n10 1", "11 n11 2", "2 u 9", "3 u 9", "30 i 0", "4 n4 1", "5 m 5",
                "6 n6 0", "8 n8 2", "9 n9 0"), spark);
        assertEquals(spark, lines(root));
        final var metadata = ok(new IcebergReader(DEFAULTS).metadata(LOCAL, root));
        final var plan = Planner.plan(LOCAL, root, metadata, DEFAULTS, null);
        assertEquals(List.of("PARQUET"), plan.positions().stream().map(delete -> delete.entry().file().format()
                .toUpperCase(Locale.ROOT)).distinct().toList());
    }

    /**
     * Spark's runtime has no form for {@code timestamp_ns} or {@code timestamptz_ns}: it neither writes nor reads
     * them. A version 3 table Spark wrote, the columns then added through Iceberg's API, reads here with the two
     * columns as TIMESTAMP, NULL for Spark's rows; Spark refuses to read it.
     */
    @Test
    void testReadsASparkVersionThreeTableWithNanosecondColumns() {
        spark("CREATE TABLE local.ns.t (id bigint) USING iceberg TBLPROPERTIES ('format-version'='3')",
                "INSERT INTO local.ns.t SELECT id FROM range(0, 3)", List.of("ns.t", "n", "timestamp_ns"),
                List.of("ns.t", "z", "timestamptz_ns"));
        final var root = warehouse("t");
        final var table = read(root);
        assertEquals(List.of(Field.of("id", DataType.INT64), Field.of("n", DataType.TIMESTAMP),
                Field.of("z", DataType.TIMESTAMP)),
                table.schema().fields().stream().map(field -> Field.of(
                        field.name(), field.type())).toList());
        assertEquals(List.of("0 null null", "1 null null", "2 null null"), lines(root));
        assertEquals(Map.of("error", "Cannot convert unsupported type to Spark: timestamp_ns"), scan(root).get(
                root.path()));
    }

    /**
     * {@code uuid} columns both ways: Spark's, a 16-byte {@code fixed}, reads here as its text, and a row this library
     * appends to it is one Spark reads with the same value; and a {@code uuid} table this library created, appended
     * to and rewrote by a DELETE ({@link UUIDTests#lifecycle}) is one Spark reads, as its string type, with the
     * values this library reads.
     */
    @Test
    void testUuidColumnsBothWays() {
        final var spark = spark("CREATE TABLE local.ns.t (id bigint) USING iceberg", List.of("ns.t", "u", "uuid"),
                "INSERT INTO local.ns.t VALUES (1, '" + UUIDTests.text(1) + "')", "SELECT id, u FROM local.ns.t");
        assertEquals(List.of("1 " + UUIDTests.text(1)), spark);
        final var table = warehouse("t");
        assertEquals(List.of("1 " + UUIDTests.text(1)), lines(table));
        ok(WRITER.write(LOCAL, table, Handmade.table(List.of(Field.of("id", DataType.INT64, false), Field.of("u",
                DataType.STRING)), List.of(List.of(2L), List.of(UUIDTests.text(2))))));
        final var root = UUIDTests.lifecycle(directory.resolve("strings"), false);
        final var read = scan(table, root);
        assertEquals(Map.of("schema", List.of(List.of("id", "bigint"), List.of("u", "string")), "rows", List.of(
                json(1), json(2))), read.get(table.path()));
        assertEquals(Map.of("schema", List.of(List.of("id", "bigint"), List.of("u", "string")), "rows", List.of(
                json(1), json(3), json(4))), read.get(root.path()));
        assertEquals(List.of("1 " + UUIDTests.text(1), "3 " + UUIDTests.text(3), "4 " + UUIDTests.text(4)),
                lines(root));
    }

    /**
     * Identity partitions over a {@code uuid} column both ways, their values the Iceberg spec's 16-byte
     * {@code fixed} in each manifest: this library reads Spark's table, its partition values as text, and pruning
     * by them; Spark reads a table this library created, appended to and rewrote under such a partition.
     */
    @Test
    void testUuidIdentityPartitionsBothWays() {
        final var spark = spark("CREATE TABLE local.ns.p (id bigint) USING iceberg", List.of("ns.p", "u", "uuid"),
                List.of("ns.p", "u", "identity"), "INSERT INTO local.ns.p VALUES (1, '"
                        + UUIDTests.text(1) + "'), (2, '" + UUIDTests.text(2) + "')",
                "SELECT id, u FROM local.ns.p");
        assertEquals(List.of("1 " + UUIDTests.text(1), "2 " + UUIDTests.text(2)), spark);
        final var table = warehouse("p");
        assertEquals(List.of("1 " + UUIDTests.text(1), "2 " + UUIDTests.text(2)), lines(table));
        final var metadata = ok(new IcebergReader(DEFAULTS).metadata(LOCAL, table));
        final var scan = Planner.plan(LOCAL, table, metadata, DEFAULTS, null);
        assertEquals(List.of(UUIDTests.text(1), UUIDTests.text(2)), scan.data().stream().map(file -> file
                .entry().file().partition().get("u").toString()).sorted().toList());
        final var filter = RowFilter.compare("u", FilterOp.EQ, UUIDTests.text(2));
        assertEquals(1, Planner.plan(LOCAL, table, metadata, DEFAULTS, filter).data().size());
        final var root = UUIDTests.lifecycle(directory.resolve("partitioned"), true);
        final var read = scan(root);
        assertEquals(Map.of("schema", List.of(List.of("id", "bigint"), List.of("u", "string")), "rows", List.of(
                json(1), json(3), json(4))), read.get(root.path()));
        assertEquals(List.of("1 " + UUIDTests.text(1), "3 " + UUIDTests.text(3), "4 " + UUIDTests.text(4)),
                lines(root));
    }

    @Test
    void testSparkReadsTablesPartitionedByEachTransformAndAfterExpiry() {
        final var transforms = List.of(List.of("name", "identity"), List.of("id", "bucket[8]"), List.of("name",
                "truncate[2]"), List.of("ts", "year"), List.of("ts", "month"), List.of("ts", "day"),
                List.of("ts",
                        "hour"),
                List.of("day", "month"), List.of("amount", "truncate[50]"), List.of("raw", "bucket[3]"),
                List.of("name", "void"));
        final var roots = new ArrayList<Location>();
        for (final var transform : transforms) {
            final var path = directory.resolve(transform.get(1).replaceAll("\\W", "") + "_" + transform.getFirst());
            final var root = Location.file(path.toString());
            ok(WRITER.write(LOCAL, root, DuckDBTests.typed(0, 1)));
            Tables.respec(path, List.of(List.of(transform.getFirst(), transform.get(1), "part")));
            ok(WRITER.write(LOCAL, root, DuckDBTests.typed(1, 9)));
            roots.add(root);
        }
        final var expired = Location.file(directory.resolve("expired").toString());
        for (var i = 0L; i < 4; i++) {
            ok(WRITER.write(LOCAL, expired, DuckDBTests.typed(i * 3, i * 3 + 3)));
        }
        assertEquals(3, ok(WRITER.expire(LOCAL, expired, 1, null)));
        roots.add(expired);
        final var read = scan(roots.toArray(Location[]::new));
        for (final var root : roots) {
            final var expected = read(root).rows().stream().map(row -> "{\"id\":" + row.get("id") + ",\"name\":\""
                    + row.get("name") + "\"").sorted().toList();
            @SuppressWarnings("unchecked")
            final var rows = (List<String>) read.get(root.path()).get("rows");
            assertEquals(expected, rows.stream().map(row -> row.substring(0, row.indexOf(",\"amount\""))).sorted()
                    .toList(), root.path());
        }
    }
}
