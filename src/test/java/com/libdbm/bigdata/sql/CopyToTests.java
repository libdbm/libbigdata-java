package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactReader;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompressionCodec;
import com.libdbm.bigdata.format.parquet.internal.thrift.FileMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.RowGroup;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import com.libdbm.bigdata.storage.Stores;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code COPY ... TO}, from Dart's {@code copy_test.dart}: each format read back by this library, the format chosen
 * by {@code FORMAT} or the extension, the {@code Count} result, and the target rules.
 */
class CopyToTests {

    private static final String QUERY = "SELECT 1::BIGINT AS i, 'a' AS s, 1.5::DOUBLE AS d, true AS b, "
            + "DATE '2024-01-02' AS day UNION ALL SELECT 2, 'b', -2.25, false, DATE '2023-12-31' UNION ALL "
            + "SELECT 3, NULL, NULL, NULL, NULL";

    @RegisterExtension
    final Stores stores = new Stores();
    @TempDir
    Path directory;
    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).mounts(List.of(new Mount(
                new LocalStorage(), Location.file(directory.toAbsolutePath().toString())))).build()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Table sql(final String text) {
        return ok(engine.execute(text));
    }

    private static List<List<Object>> rows(final Table table) {
        return table.rows().stream().map(row -> (List<Object>) new ArrayList<>(row.values())).toList();
    }

    private static List<DataType> types(final Table table) {
        return table.schema().fields().stream().map(field -> field.type()).toList();
    }

    /**
     * The one {@code Count} that {@code result} holds.
     */
    private static long count(final Table result) {
        assertEquals(List.of("Count"), result.schema().names());
        assertEquals(DataType.INT64, result.schema().fields().getFirst().type());
        assertEquals(false, result.schema().fields().getFirst().nullable());
        assertEquals(1, result.size());
        return (Long) result.column(0).value(0);
    }

    private List<String> lines(final String name) throws IOException {
        return Files.readAllLines(directory.resolve(name), StandardCharsets.UTF_8);
    }

    @Test
    void testCopyAQueryToEachFormat() {
        final var expected = sql(QUERY + " ORDER BY i");
        for (final var extension : List.of("csv", "parquet", "json", "arrow", "avro")) {
            final var file = "out." + extension;
            assertEquals(3, count(sql("COPY (" + QUERY + ") TO '" + file + "'")), extension);
            final var read = sql("SELECT * FROM '" + file + "' ORDER BY i");
            assertEquals(expected.schema().names(), read.schema().names(), extension);
            assertEquals(types(expected), types(read), extension);
            assertEquals(rows(expected), rows(read), extension);
        }
    }

    @Test
    void testTheFormatFollowsFormatThenTheExtension() throws IOException {
        sql("COPY (" + QUERY + ") TO 'out.data' (FORMAT parquet)");
        assertEquals(List.of(List.of(3L)), rows(sql("SELECT count(*) AS n FROM read_parquet('out.data')")));
        // Another extension, .tsv and none write comma-delimited CSV.
        for (final var file : List.of("out.txt", "out.tsv", "plain", "parquet")) {
            sql("COPY (" + QUERY + ") TO '" + file + "'");
            assertEquals("i,s,d,b,day", lines(file).getFirst(), file);
        }
        // One object a line, as DuckDB writes JSON.
        for (final var file : List.of("out.json", "out.jsonl", "out.ndjson")) {
            sql("COPY (" + QUERY + ") TO '" + file + "'");
            assertEquals(3, lines(file).size(), file);
        }
        for (final var file : List.of("out.arrow", "out.feather", "out.ipc")) {
            sql("COPY (" + QUERY + ") TO '" + file + "'");
            assertArrayEquals("ARROW1".getBytes(StandardCharsets.US_ASCII),
                    Arrays.copyOf(Files.readAllBytes(directory.resolve(file)), 6), file);
            assertEquals(List.of(List.of(3L)), rows(sql("SELECT count(*) AS n FROM '" + file + "'")), file);
        }
        // FORMAT in any case, over the extension.
        sql("COPY (" + QUERY + ") TO 'arrow.csv' (FORMAT ARROW)");
        assertArrayEquals("ARROW1".getBytes(StandardCharsets.US_ASCII),
                Arrays.copyOf(Files.readAllBytes(directory.resolve("arrow.csv")), 6));
        sql("COPY (" + QUERY + ") TO 'avro.csv' (FORMAT avro)");
        assertArrayEquals(new byte[]{'O', 'b', 'j', 1}, Arrays.copyOf(Files.readAllBytes(directory.resolve(
                "avro.csv")), 4));
        assertEquals(List.of(List.of(3L)), rows(sql("SELECT count(*) AS n FROM read_avro('avro.csv')")));
        failsWith(engine.execute("COPY (" + QUERY + ") TO 'out.csv' (FORMAT xml)"), Kind.INVALID,
                "COPY TO writes FORMAT csv, parquet, json, arrow or avro, not xml");
    }

    @Test
    void testCopyATableTo() {
        ok(engine.register("t", sql(QUERY)));
        assertEquals(3, count(sql("COPY t TO 'table.csv'")));
        assertEquals(List.of(List.of(3L)), rows(sql("SELECT count(*) AS n FROM 'table.csv'")));
        sql("CREATE TABLE 'lake' AS " + QUERY);
        assertEquals(3, count(sql("COPY 'lake' TO 'lake.parquet'")));
        assertEquals(List.of(List.of(1L), List.of(2L), List.of(3L)),
                rows(sql("SELECT i FROM 'lake.parquet' ORDER BY i")));
    }

    @Test
    void testAnEmptyResultWritesItsColumns() {
        for (final var extension : List.of("csv", "parquet", "arrow", "avro")) {
            final var file = "none." + extension;
            assertEquals(0, count(sql("COPY (" + QUERY + " LIMIT 0) TO '" + file + "'")), extension);
            final var read = sql("SELECT * FROM '" + file + "'");
            assertEquals(0, read.size(), extension);
            assertEquals(List.of("i", "s", "d", "b", "day"), read.schema().names(), extension);
        }
    }

    @Test
    void testAnExistingFileIsReplaced() throws IOException {
        sql("COPY (SELECT 1 AS v) TO 'out.csv'");
        sql("COPY (SELECT 2 AS v UNION ALL SELECT 3) TO 'out.csv'");
        assertEquals(List.of("v", "2", "3"), lines("out.csv"));
    }

    @Test
    void testAParameterOfTheCopiedQueryIsBound() throws IOException {
        assertEquals(1, count(ok(engine.execute("COPY (SELECT ? AS v) TO 'bound.csv'", List.of(7L),
                ScanOptions.defaults(), null))));
        assertEquals(List.of("v", "7"), lines("bound.csv"));
    }

    @Test
    void testRepeatedNamesAreNumberedAsDuckDBWritesThem() throws IOException {
        sql("COPY (SELECT 1 AS a, 2 AS a) TO 'repeated.csv'");
        assertEquals(List.of("a,a_1", "1,2"), lines("repeated.csv"));
        sql("COPY (SELECT * FROM (SELECT 1 AS a) x, (SELECT 2 AS a) y) TO 'joined.csv'");
        assertEquals(List.of("a,a_1", "1,2"), lines("joined.csv"));
        sql("COPY (SELECT * FROM (SELECT 1 AS a) x, (SELECT 2 AS a) y LIMIT 0) TO 'none.csv'");
        assertEquals(List.of("a,a_1"), lines("none.csv"));
    }

    @Test
    void testADirectoryIsInvalid() throws IOException {
        Files.createDirectory(directory.resolve("folder"));
        failsWith(engine.execute("COPY (SELECT 1) TO 'folder'"), Kind.INVALID, "COPY TO writes a file; ");
        failsWith(engine.execute("COPY (SELECT 1) TO 'folder/'"), Kind.INVALID, "is a directory");
    }

    @Test
    void testATargetInALakeTableIsDenied() {
        sql("CREATE TABLE 'lake' AS " + QUERY);
        ok(new IcebergWriter(IcebergOptions.defaults()).write(new LocalStorage(), Location.file(directory.resolve(
                "ice").toAbsolutePath().toString()), sql(QUERY)));
        for (final var target : List.of("lake", "lake/out.csv", "lake/a/b/out.csv", "lake/_delta_log/out.json")) {
            final var error = failsWith(engine.execute("COPY (SELECT 1) TO '" + target + "'"), Kind.DENIED,
                    "COPY TO writes files; INSERT writes a table");
            assertTrue(error.message().contains(target.equals("lake") ? "it is a Delta table" : "it lies in a Delta "
                    + "table"), target + ": " + error.message());
        }
        for (final var target : List.of("ice", "ice/data/out.parquet", "ice/metadata")) {
            final var error = failsWith(engine.execute("COPY (SELECT 1) TO '" + target + "'"), Kind.DENIED,
                    "COPY TO writes files; INSERT writes a table");
            assertTrue(error.message().contains("Iceberg table"), target + ": " + error.message());
        }
        assertFalse(Files.exists(directory.resolve("lake/out.csv")));
        assertFalse(Files.exists(directory.resolve("lake/a")));
        // Beside a table, a file is written.
        assertEquals(1, count(sql("COPY (SELECT 1) TO 'lakeside.csv'")));
    }

    @Test
    void testNoTableIsLookedForAboveTheMountRoot() throws IOException {
        sql("CREATE TABLE 'outer' AS " + QUERY);
        final var inner = Files.createDirectory(directory.resolve("outer/inner"));
        try (var mounted = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).mounts(List.of(new Mount(
                new LocalStorage(), Location.file(inner.toAbsolutePath().toString())))).build()))) {
            assertEquals(1, count(ok(mounted.execute("COPY (SELECT 1) TO 'out.csv'"))));
        }
        assertTrue(Files.exists(inner.resolve("out.csv")));
    }

    @Test
    void testReadOnlyAndOutsideTheMountsAreDenied() {
        try (var reader = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(new LocalStorage(),
                Location.file(directory.toAbsolutePath().toString())))).build()))) {
            failsWith(reader.execute("COPY (SELECT 1) TO 'out.csv'"), Kind.DENIED,
                    "CopyStatement on a read-only engine");
            failsWith(reader.execute("COPY (SELECT 1) TO 'out.csv' (FORMAT xml)"), Kind.DENIED);
        }
        failsWith(engine.execute("COPY (SELECT 1) TO '../outside.csv'"), Kind.DENIED);
        assertFalse(Files.exists(directory.resolve("out.csv")));
        assertFalse(Files.exists(directory.getParent().resolve("outside.csv")));
    }

    @Test
    void testCopyInATransactionNeedsATransactionLog() {
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            failsWith(session.execute("COPY (SELECT 1) TO 'out.csv'"), Kind.UNSUPPORTED, "needs a transaction log");
            ok(session.execute("ROLLBACK"));
            assertEquals(1, count(ok(session.execute("COPY (SELECT 1) TO 'out.csv'"))));
        }
        assertTrue(Files.exists(directory.resolve("out.csv")));
    }

    // ---- the options ----

    private String text(final String name) throws IOException {
        return Files.readString(directory.resolve(name), StandardCharsets.UTF_8);
    }

    /**
     * The footer of the Parquet file {@code name}.
     */
    private FileMetaData footer(final String name) throws IOException {
        final var bytes = Files.readAllBytes(directory.resolve(name));
        final var length = ByteBuffer.wrap(bytes, bytes.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        final var start = bytes.length - 8 - length;
        return FileMetaData.read(new CompactReader(Arrays.copyOfRange(bytes, start, start + length)));
    }

    /**
     * The first 400 bytes of the Avro file {@code name}, its header, as Latin-1 text.
     */
    private String header(final String name) throws IOException {
        final var bytes = Files.readAllBytes(directory.resolve(name));
        return new String(bytes, 0, Math.min(400, bytes.length), StandardCharsets.ISO_8859_1);
    }

    @Test
    void testEachCsvOptionChangesTheOutput() throws IOException {
        // The CSV writer ends no line after the last row, as its documentation says; DuckDB ends each.
        final var rows = "SELECT 1 AS i, 'a,\"b' AS s, NULL AS n, DATE '2024-01-02' AS day, "
                + "TIMESTAMP '2024-01-02 03:04:05' AS at";
        final var line = "1,\"a,\"\"b\",,2024-01-02,2024-01-02 03:04:05";
        sql("COPY (" + rows + ") TO 'plain.csv'");
        assertEquals("i,s,n,day,at\n" + line, text("plain.csv"));
        final var cases = new LinkedHashMap<String, String>();
        cases.put("HEADER false", line);
        cases.put("HEADER 0", line);
        cases.put("HEADER 'false'", line);
        cases.put("HEADER", "i,s,n,day,at\n" + line);
        cases.put("DELIMITER '|'", "i|s|n|day|at\n1|\"a,\"\"b\"||2024-01-02|2024-01-02 03:04:05");
        cases.put("SEP ';', QUOTE '''', ESCAPE '\\'", "i;s;n;day;at\n1;a,\"b;;2024-01-02;2024-01-02 03:04:05");
        cases.put("QUOTE '''', ESCAPE '\\'", "i,s,n,day,at\n1,'a,\"b',,2024-01-02,2024-01-02 03:04:05");
        cases.put("NULL 'NA'", "i,s,n,day,at\n1,\"a,\"\"b\",NA,2024-01-02,2024-01-02 03:04:05");
        cases.put("NULLSTR '-'", "i,s,n,day,at\n1,\"a,\"\"b\",-,2024-01-02,2024-01-02 03:04:05");
        cases.put("NULL ''", "i,s,n,day,at\n" + line);
        cases.put("DATEFORMAT '%d/%m/%Y', TIMESTAMPFORMAT '%Y%m%d %H.%M.%S'",
                "i,s,n,day,at\n1,\"a,\"\"b\",,02/01/2024,20240102 03.04.05");
        for (final var entry : cases.entrySet()) {
            sql("COPY (" + rows + ") TO 'out.csv' (" + entry.getKey() + ")");
            assertEquals(entry.getValue(), text("out.csv"), entry.getKey());
        }
    }

    @Test
    void testEachParquetOptionChangesTheOutput() throws IOException {
        final var cases = new LinkedHashMap<String, CompressionCodec>();
        cases.put("", CompressionCodec.SNAPPY);
        cases.put("(COMPRESSION 'uncompressed')", CompressionCodec.UNCOMPRESSED);
        cases.put("(COMPRESSION gzip)", CompressionCodec.GZIP);
        cases.put("(CODEC 'ZSTD')", CompressionCodec.ZSTD);
        for (final var entry : cases.entrySet()) {
            sql("COPY (" + QUERY + ") TO 'out.parquet' " + entry.getKey());
            assertEquals(entry.getValue(), footer("out.parquet").groups().getFirst().columns().getFirst().metadata()
                    .codec(), entry.getKey());
        }
        failsWith(engine.execute("COPY (" + QUERY + ") TO 'lz4.parquet' (COMPRESSION 'lz4_raw')"),
                Kind.UNSUPPORTED, "lz4_raw is not supported; it takes uncompressed, snappy, gzip or zstd");
        sql("COPY (SELECT * FROM range(10) r(x)) TO 'groups.parquet' (ROW_GROUP_SIZE 3)");
        assertEquals(List.of(3L, 3L, 3L, 1L), footer("groups.parquet").groups().stream().map(RowGroup::rows)
                .toList());
    }

    @Test
    void testArrayWritesAJsonArray() throws IOException {
        sql("COPY (" + QUERY + ") TO 'lines.json' (ARRAY false)");
        assertEquals(3, text("lines.json").trim().split("\n").length);
        sql("COPY (" + QUERY + ") TO 'array.json' (ARRAY true)");
        assertTrue(text("array.json").stripLeading().startsWith("["));
        assertEquals(List.of(List.of(3L)), rows(sql("SELECT count(*) AS n FROM 'array.json'")));
    }

    @Test
    void testArrowCompressionChangesTheOutput() throws IOException {
        final var sizes = new LinkedHashMap<String, Long>();
        for (final var codec : List.of("uncompressed", "lz4", "zstd")) {
            sql("COPY (SELECT repeat('x', 1000) AS s FROM range(100)) TO '" + codec + ".arrow' (COMPRESSION "
                    + codec + ")");
            sizes.put(codec, Files.size(directory.resolve(codec + ".arrow")));
            assertEquals(List.of(List.of(100L)), rows(sql("SELECT count(*) AS n FROM '" + codec + ".arrow'")),
                    codec);
        }
        assertTrue(sizes.get("lz4") < sizes.get("uncompressed"), sizes::toString);
        assertTrue(sizes.get("zstd") < sizes.get("uncompressed"), sizes::toString);
        failsWith(engine.execute("COPY (" + QUERY + ") TO 'bad.arrow' (COMPRESSION gzip)"), Kind.INVALID,
                "COPY TO: COMPRESSION takes uncompressed, lz4 or zstd, not gzip");
    }

    @Test
    void testAvroOptionsChangeTheOutput() throws IOException {
        // Uncompressed by default, as DuckDB writes Avro.
        sql("COPY (" + QUERY + ") TO 'plain.avro'");
        assertTrue(header("plain.avro").contains("avro.codec\bnull"), "plain");
        final var expected = rows(sql(QUERY + " ORDER BY i"));
        for (final var codec : List.of("uncompressed", "deflate", "SNAPPY")) {
            final var written = codec.equals("uncompressed") ? "null" : codec.toLowerCase(Locale.ROOT);
            sql("COPY (" + QUERY + ") TO '" + codec + ".avro' (COMPRESSION '" + codec + "')");
            assertTrue(header(codec + ".avro").contains("avro.codec" + (char) (written.length() * 2) + written),
                    codec);
            assertEquals(expected, rows(sql("SELECT * FROM '" + codec + ".avro' ORDER BY i")), codec);
        }
        // TIMESTAMPS is checked and changes nothing: the writer has no mark for it, as read_avro's has none.
        for (final var stamps : List.of("spec", "DuckDB")) {
            assertEquals(1, count(sql("COPY (SELECT TIMESTAMP '2024-01-02 03:04:05' AS t) TO 'stamp.avro' "
                    + "(TIMESTAMPS '" + stamps + "')")), stamps);
        }
        failsWith(engine.execute("COPY (" + QUERY + ") TO 'bad.avro' (TIMESTAMPS 'utc')"), Kind.INVALID,
                "COPY TO: TIMESTAMPS takes 'spec' or 'duckdb', not utc");
        failsWith(engine.execute("COPY (" + QUERY + ") TO 'bad.avro' (COMPRESSION 'zstd')"), Kind.INVALID,
                "COPY TO: COMPRESSION takes uncompressed, deflate or snappy, not zstd");
        assertFalse(Files.exists(directory.resolve("bad.avro")));
    }

    @Test
    void testAnOptionTheFormatDoesNotTakeIsInvalid() {
        for (final var pair : List.of(List.of("out.csv", "COMPRESSION"), List.of("out.csv", "TIMESTAMPS"),
                List.of("out.avro", "HEADER"), List.of("out.avro", "CODEC"), List.of("out.csv", "ARRAY"),
                List.of("out.parquet", "HEADER"), List.of("out.json", "DELIMITER"),
                List.of("out.arrow", "ROW_GROUP_SIZE"), List.of("out.csv", "NOSUCH"))) {
            final var file = pair.getFirst();
            final var option = pair.getLast();
            failsWith(engine.execute("COPY (" + QUERY + ") TO '" + file + "' (" + option + " 1)"), Kind.INVALID,
                    "takes no option " + option + "; it takes FORMAT, ");
            assertFalse(Files.exists(directory.resolve(file)), file + " " + option);
        }
        for (final var options : List.of("COMPRESSION 'brotli'", "ROW_GROUP_SIZE 0", "ROW_GROUP_SIZE 'x'",
                "ROW_GROUP_SIZE 4294967297", "COMPRESSION 1", "COMPRESSION NULL")) {
            failsWith(engine.execute("COPY (" + QUERY + ") TO 'out.parquet' (" + options + ")"), Kind.INVALID);
        }
        for (final var options : List.of("HEADER 2", "HEADER 'yes'", "DELIMITER 1", "QUOTE 'ab'", "ARRAY 'x'")) {
            final var file = options.startsWith("ARRAY") ? "out.json" : "out.csv";
            failsWith(engine.execute("COPY (" + QUERY + ") TO '" + file + "' (" + options + ")"), Kind.INVALID);
        }
        failsWith(engine.execute("COPY (" + QUERY + ") TO 'out.csv' (DATEFORMAT '%j')"), Kind.UNSUPPORTED);
        assertFalse(Files.exists(directory.resolve("out.csv")));
    }

    @Test
    void testTheOptionsWithNoWriterAreUnsupported() {
        for (final var option : List.of("PARTITION_BY (i)", "PER_THREAD_OUTPUT true", "FILE_SIZE_BYTES '1MB'",
                "FORCE_QUOTE (s)", "ROOT_NAME 'r'")) {
            final var name = option.split(" ")[0];
            failsWith(engine.execute("COPY (" + QUERY + ") TO 'out.csv' (" + option + ")"), Kind.UNSUPPORTED,
                    "COPY TO: the option " + name + " is not supported; this library has no writer for it");
        }
        assertFalse(Files.exists(directory.resolve("out.csv")));
    }

    @Test
    void testTheOptionsAreCheckedBeforeTheQueryRuns() {
        // The query fails if it runs; the refused option is the answer.
        failsWith(engine.execute("COPY (SELECT * FROM 'missing.csv') TO 'out.csv' (NOSUCH 1)"), Kind.INVALID,
                "NOSUCH");
        failsWith(engine.execute("COPY (SELECT * FROM 'missing.csv') TO 'out.csv' (PARTITION_BY (a))"),
                Kind.UNSUPPORTED);
        failsWith(engine.execute("COPY (SELECT * FROM 'missing.csv') TO 'out.csv' (QUOTE 'ab')"), Kind.INVALID,
                "quote");
    }

    // ---- streaming and storage ----

    @Test
    void testAvroIsWrittenBatchByBatch() {
        // More rows than a batch, and than an Avro block holds.
        for (final var file : List.of("many.avro", "many.parquet", "many.csv", "many.json", "many.arrow")) {
            assertEquals(50_000, count(sql("COPY (SELECT range AS n FROM range(50000)) TO '" + file + "'")), file);
            assertEquals(List.of(List.of(50_000L, 1_249_975_000L)), rows(sql("SELECT count(*) AS c, "
                    + "sum(n)::BIGINT AS s FROM '" + file + "'")), file);
        }
    }

    @Test
    void testAFailureMidWriteLeavesTheOldFile() throws IOException {
        // The cast throws at row 40,000, after the batches before it were given to the writer.
        final var failing = "SELECT CAST(CASE WHEN range < 40000 THEN '1' ELSE 'x' END AS INTEGER) AS v "
                + "FROM range(50000)";
        for (final var file : List.of("old.csv", "old.parquet", "old.json", "old.arrow", "old.avro")) {
            sql("COPY (SELECT 7 AS v) TO '" + file + "'");
            final var before = Files.readAllBytes(directory.resolve(file));
            failsWith(engine.execute("COPY (" + failing + ") TO '" + file + "'"), Kind.INVALID);
            assertArrayEquals(before, Files.readAllBytes(directory.resolve(file)), file);
            failsWith(engine.execute("COPY (" + failing + ") TO 'new_" + file + "'"), Kind.INVALID);
            assertFalse(Files.exists(directory.resolve("new_" + file)), file);
        }
        // An operator's Err after the first batches: the series passes maxOutputRows.
        try (var capped = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).maxOutputRows(30_000L).mounts(
                List.of(new Mount(new LocalStorage(), Location.file(directory.toAbsolutePath().toString()))))
                .build()))) {
            for (final var file : List.of("old.csv", "old.parquet", "old.json", "old.arrow", "old.avro")) {
                final var before = Files.readAllBytes(directory.resolve(file));
                failsWith(capped.execute("COPY (SELECT range AS v FROM range(50000)) TO '" + file + "'"),
                        Kind.LIMIT, "maxOutputRows");
                assertArrayEquals(before, Files.readAllBytes(directory.resolve(file)), file);
            }
        }
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testCopyToAMountedStorage(final String name) {
        final var root = stores.root(name);
        try (var mounted = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).mounts(List.of(new Mount(
                stores.storage(name), root))).build()))) {
            for (final var file : List.of("out.parquet", "nested/out.csv", "out.avro")) {
                assertEquals(3, count(ok(mounted.execute("COPY (" + QUERY + ") TO '" + file + "'"))), file);
                assertEquals(List.of(List.of(1L), List.of(2L), List.of(3L)), rows(ok(mounted.execute(
                        "SELECT i FROM '" + file + "' ORDER BY i"))), file);
            }
            ok(mounted.execute("CREATE TABLE 'lake' AS " + QUERY));
            failsWith(mounted.execute("COPY (SELECT 1) TO 'lake/out.csv'"), Kind.DENIED);
        }
    }
}
