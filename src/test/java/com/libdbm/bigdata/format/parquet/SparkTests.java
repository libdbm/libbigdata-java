package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Version;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Spark ({@code pyspark} under a JDK 21 or 17, found as {@link InteropTests#spark()} finds it) reads Parquet files
 * written here. {@link #read} is shared with the CSV and JSON interop tests. Each test is skipped when pyspark or the
 * JDK is missing.
 */
@Tag("interop")
@Timeout(300)
public class SparkTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    /**
     * Reads argv[3] with Spark (under the JDK argv[1]) in the format argv[2] with the options of the JSON object
     * argv[4], and prints its schema and rows, a decimal, date, timestamp or binary top-level value as its text.
     */
    private static final String READ = """
            import os, sys, json, decimal, datetime
            os.environ["JAVA_HOME"] = sys.argv[1]
            from pyspark.sql import SparkSession
            spark = (SparkSession.builder.master("local[1]").appName("validate").config("spark.ui.enabled", "false")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
            def sstr(v):
                if isinstance(v, (decimal.Decimal, datetime.date, datetime.datetime, bytes)):
                    return str(v)
                return v
            try:
                frame = spark.read.options(**json.loads(sys.argv[4])).format(sys.argv[2]).load(sys.argv[3])
                rows = [{k: sstr(v) for k, v in r.asDict(recursive=True).items()} for r in frame.collect()]
                print("RESULT " + json.dumps({"schema": frame.schema.simpleString(), "rows": rows}))
            finally:
                spark.stop()
            """;

    /**
     * Spark (under the JDK argv[1]) reads the Parquet file argv[2] twice: inferring its schema, and with the schema
     * {@code id bigint, u binary}; prints each outcome, an error by its class, and the rows of the second, {@code u}
     * as hexadecimal.
     */
    private static final String UUIDS = """
            import os, sys, json
            os.environ["JAVA_HOME"] = sys.argv[1]
            from pyspark.sql import SparkSession
            spark = (SparkSession.builder.master("local[1]").appName("validate").config("spark.ui.enabled", "false")
                     .getOrCreate())
            spark.sparkContext.setLogLevel("ERROR")
            try:
                try:
                    spark.read.parquet(sys.argv[2]).collect()
                    inferred = "read"
                except Exception as error:
                    inferred = "PARQUET_TYPE_ILLEGAL" if "PARQUET_TYPE_ILLEGAL" in str(error) else str(error)[:200]
                frame = spark.read.schema("id bigint, u binary").parquet(sys.argv[2])
                rows = sorted(([r["id"], None if r["u"] is None else bytes(r["u"]).hex()] for r in frame.collect()),
                              key=lambda r: r[0])
                print("RESULT " + json.dumps({"inferred": inferred, "rows": rows}))
            finally:
                spark.stop()
            """;

    @TempDir
    private Path directory;

    /**
     * What Spark reads from the file at {@code path} in {@code format}, skipping the test when Spark cannot run.
     *
     * @param format  Spark's name of the format: {@code parquet}, {@code csv} or {@code json}
     * @param path    the file
     * @param options Spark's reader options
     * @return the schema and the rows Spark reads
     */
    @SuppressWarnings("unchecked")
    public static Read read(final String format, final String path, final Map<String, String> options) {
        final var home = InteropTests.spark();
        final var lines = InteropTests.python(READ, List.of(home, format, path, JSON.write(options)));
        final var line = lines.stream().filter(text -> text.startsWith("RESULT ")).findFirst().orElseThrow();
        final var result = (Map<String, Object>) ok(JSON.parse(line.substring(7)));
        return new Read((String) result.get("schema"), (List<Map<String, Object>>) result.get("rows"));
    }

    private static Field required(final String name, final DataType type) {
        return Field.of(name, type, false);
    }

    private static Field nested(final String name, final DataType type, final Field... children) {
        return Field.nested(name, type, List.of(children)).withNullable(false);
    }

    /**
     * A list of nullable int64 elements.
     */
    private static Field tags(final String name) {
        return nested(name, DataType.LIST, Field.of("element", DataType.INT64));
    }

    /**
     * A {@code struct<a: int64, b: string>}.
     */
    private static Field info(final String name) {
        return nested(name, DataType.STRUCT, required("a", DataType.INT64), required("b", DataType.STRING));
    }

    /**
     * Writes {@code rows} under {@code fields} (each required) to {@code name}; its path.
     */
    private String write(final String name, final List<Field> fields, final List<Map<String, Object>> rows) {
        final var path = directory.resolve(name).toString();
        final var table = ok(Table.rows("t", rows, new Schema(fields)));
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(path), table));
        return path;
    }

    @Test
    void testSparkReadsFlatParquetAllTypesInclDecimal() {
        final var path = write("flat.parquet", List.of(required("i64", DataType.INT64),
                Field.decimal("dec", 10, 2).withNullable(false), required("s", DataType.STRING)),
                List.of(
                        Map.of("i64", 10L, "dec", BigInteger.valueOf(12345), "s", "alpha"),
                        Map.of("i64", 20L, "dec", BigInteger.valueOf(-99), "s", "beta")));
        final var rows = read("parquet", path, Map.of()).by("i64");
        assertEquals("123.45", rows.get(10L).get("dec"));
        assertEquals("-0.99", rows.get(20L).get("dec"));
        assertEquals("alpha", rows.get(10L).get("s"));
    }

    @Test
    void testSparkReadsNestedParquetListStructMap() {
        final var props = nested("props", DataType.MAP, nested("key_value", DataType.STRUCT, required("key",
                DataType.STRING), required("value", DataType.INT64)));
        final var path = write("nested.parquet", List.of(tags("tags"), info("info"), props), List.of(
                Map.of("tags", List.of(1L, 2L), "info", Map.of("a", 1L, "b", "x"), "props", Map.of("k1", 1L)),
                Map.of("tags", List.of(9L), "info", Map.of("a", 2L, "b", "y"), "props", Map.of("k2", 2L))));
        final var schema = read("parquet", path, Map.of()).schema();
        assertTrue(schema.contains("array"), schema);
        assertTrue(schema.contains("struct"), schema);
        assertTrue(schema.contains("map"), schema);
    }

    /**
     * {@code matrix} an {@code array<array<bigint>>}, {@code people} an {@code array<struct<a, b>>}.
     */
    @Test
    void testSparkReadsMultiLevelNestedParquet() {
        final var path = write("deep.parquet", List.of(required("id", DataType.INT64), nested("matrix",
                DataType.LIST, nested("element", DataType.LIST, Field.of("element", DataType.INT64))),
                nested("people", DataType.LIST, info("element"))),
                List.of(
                        Map.of("id", 1L, "matrix", List.of(List.of(1L, 2L), List.of(3L)), "people", List.of(Map.of("a",
                                1L, "b", "x"))),
                        Map.of("id", 2L, "matrix", List.of(List.of(4L)), "people",
                                List.of(Map.of("a", 2L, "b", "y")))));
        final var read = read("parquet", path, Map.of());
        assertTrue(read.schema().contains("array<array<"), read.schema());
        assertEquals(List.of(List.of(1L, 2L), List.of(3L)), read.by("id").get(1L).get("matrix"));
    }

    /**
     * A struct required all the way to its leaf carries no definition levels; this reader would skip a zero-width
     * level section as the writer wrote it, so only another reader shows the bytes are right.
     */
    @Test
    void testSparkReadsAnAllRequiredNestedStruct() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 1L; i <= 8; i++) {
            rows.add(Map.of("s", Map.of("a", i * 100)));
        }
        final var path = write("required_nested.parquet", List.of(nested("s", DataType.STRUCT, required("a",
                DataType.INT64))), rows);
        final var read = read("parquet", path, Map.of());
        assertEquals(List.of(100L, 200L, 300L, 400L, 500L, 600L, 700L, 800L),
                read.rows().stream().map(row -> ((Map<?, ?>) row.get("s")).get("a")).toList());
    }

    /**
     * A UUID column written here, the Parquet UUID logical type over 16 bytes: Spark's own reader refuses the
     * annotation when it infers the file's schema, and reads the column as binary when given a schema, as Spark's
     * Delta reader does. Spark through Iceberg reads it as a uuid ({@code iceberg/SparkTests}).
     */
    @Test
    void testSparkReadsAUUIDColumnAsBinaryWhenGivenASchema() {
        final var home = InteropTests.spark();
        final var uuid = UUID.fromString("f79c3e09-677c-4bbd-a479-3f349cb785e7");
        final var rows = new ArrayList<Map<String, Object>>();
        rows.add(Map.of("id", 1L, "u", uuid));
        final var empty = new HashMap<String, Object>();
        empty.put("id", 2L);
        empty.put("u", null);
        rows.add(empty);
        final var path = write("uuid.parquet", List.of(required("id", DataType.INT64), Field.of("u", DataType.UUID)),
                rows);
        final var line = InteropTests.python(UUIDS, List.of(home, path)).stream()
                .filter(text -> text.startsWith("RESULT ")).findFirst().orElseThrow();
        final var result = (Map<?, ?>) ok(JSON.parse(line.substring(7)));
        assertEquals("PARQUET_TYPE_ILLEGAL", result.get("inferred"));
        assertEquals(Arrays.asList(List.of(1L, uuid.toString().replace("-", "")), Arrays.asList(2L, null)),
                result.get("rows"));
    }

    /**
     * Parquet-mr, as Spark runs it, parses {@code created_by} and so keeps
     * the min and max of a FIXED_LEN_BYTE_ARRAY decimal, which it drops from a writer it cannot parse; a filter
     * Spark pushes into the reader then reads the matching row.
     */
    @Test
    void testParquetMrParsesCreatedByAndKeepsTheBinaryStatistics() {
        final var home = InteropTests.spark();
        final var path = write("stats.parquet", List.of(Field.decimal("d", 30, 2).withNullable(false)), List.of(
                Map.of("d", BigInteger.valueOf(-500)), Map.of("d", BigInteger.valueOf(10000))));
        final var lines = InteropTests.python("""
                import os, sys, json
                os.environ["JAVA_HOME"] = sys.argv[1]
                from py4j.java_gateway import get_field
                from pyspark.sql import SparkSession
                spark = (SparkSession.builder.master("local[1]").appName("stats").config("spark.ui.enabled", "false")
                         .getOrCreate())
                try:
                    jvm = spark._jvm
                    conf = spark._jsc.hadoopConfiguration()
                    footer = jvm.org.apache.parquet.hadoop.ParquetFileReader.readFooter(conf,
                        jvm.org.apache.hadoop.fs.Path(sys.argv[2]))
                    created = footer.getFileMetaData().getCreatedBy()
                    parsed = jvm.org.apache.parquet.VersionParser.parse(created)
                    stats = footer.getBlocks()[0].getColumns()[0].getStatistics()
                    rows = spark.read.parquet(sys.argv[2]).filter("d > 50").collect()
                    print("RESULT " + json.dumps({"application": get_field(parsed, "application"),
                        "version": get_field(parsed, "version"),
                        "stats": stats.hasNonNullValue(), "rows": [str(r.d) for r in rows]}))
                finally:
                    spark.stop()
                """, List.of(home, path));
        final var line = lines.stream().filter(text -> text.startsWith("RESULT ")).findFirst().orElseThrow();
        final var result = (Map<?, ?>) ok(JSON.parse(line.substring(7)));
        assertEquals("libbigdata", result.get("application"));
        assertEquals(Version.VALUE, result.get("version"));
        assertEquals(true, result.get("stats"));
        assertEquals(List.of("100.00"), result.get("rows"));
    }

    /**
     * What Spark reads: the schema's simple string and the rows.
     */
    public record Read(String schema, List<Map<String, Object>> rows) {

        /**
         * The rows by the value of their column {@code key}.
         */
        Map<Object, Map<String, Object>> by(final String key) {
            final var out = new HashMap<Object, Map<String, Object>>();
            rows.forEach(row -> out.put(row.get(key), row));
            return out;
        }
    }
}
