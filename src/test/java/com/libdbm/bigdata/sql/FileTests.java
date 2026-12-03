package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Files in SQL and {@link SQLEngine#register(String, Location)}: lazy file scans, Parquet queries and planner details,
 * over CSV and JSON where the data's format does not change what the test checks, and over Parquet where the test
 * counts row groups or columns; then the file tables.
 */
class FileTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    @TempDir
    Path directory;

    private SQLEngine engine;

    private static Map<String, Object> row(final Object... pairs) {
        return CTETests.row(pairs);
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).mounts(List.of(new Mount(
                new LocalStorage(), Location.file(directory.toAbsolutePath().toString())))).build()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<Map<String, Object>> rows(final String sql) {
        return ok(engine.execute(sql)).rows();
    }

    private Path write(final String name, final String text) throws IOException {
        return Files.writeString(directory.resolve(name), text).toAbsolutePath();
    }

    // n rows of id, name and v = 2 * id
    private Path csv(final int n) throws IOException {
        return write("d.csv", "id,name,v\n" + IntStream.range(0, n).mapToObj(i -> i + ",n" + i + "," + i * 2)
                .collect(Collectors.joining("\n")) + "\n");
    }

    private Path jsonl(final int n) throws IOException {
        return write("d.jsonl", IntStream.range(0, n).mapToObj(i -> "{\"id\":" + i + ",\"name\":\"n" + i
                + "\",\"v\":" + i * 2 + "}").collect(Collectors.joining("\n")));
    }

    // Lazy file scan

    @Test
    void testCSVScanWithWHEREPlusProjectionReturnsCorrectRows() throws IOException {
        try (var external = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
            final var table = ok(external.execute("SELECT id, v FROM '" + csv(2500)
                    + "' WHERE id >= 2498 ORDER BY id"));
            assertEquals(List.of("id", "v"), table.schema().names());
            assertEquals(List.of(row("id", 2498L, "v", 4996L), row("id", 2499L, "v", 4998L)), table.rows());
        }
    }

    @Test
    void testJSONLinesAggregateOverALazyScanIsCorrect() throws IOException {
        try (var external = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
            assertEquals(List.of(row("n", 2500L, "s", new Decimal(BigInteger.valueOf(6247500), 0))),
                    ok(external.execute("SELECT COUNT(*) AS n, SUM(v) AS s FROM '" + jsonl(2500) + "'")).rows());
        }
    }

    // Lazy scans, over CSV

    // 1000 rows of id and name n<id>
    private Path ids(final int n) throws IOException {
        return write("p.csv", "id,name\n" + IntStream.range(0, n).mapToObj(i -> i + ",n" + i)
                .collect(Collectors.joining("\n")) + "\n");
    }

    @Test
    void testSELECTOverAParquetFileLazyScanReturnsCorrectRows() throws IOException {
        final var table = ok(engine.execute("SELECT id, name FROM '" + ids(1000).getFileName()
                + "' WHERE id < 3 ORDER BY id"));
        assertEquals(List.of(row("id", 0L, "name", "n0"), row("id", 1L, "name", "n1"), row("id", 2L, "name", "n2")),
                table.rows());
    }

    @Test
    void testAggregateOverALazyParquetScanIsCorrectBlockingOp() throws IOException {
        assertEquals(List.of(row("c", 500L)),
                rows("SELECT count(*) AS c FROM '" + ids(1000).getFileName() + "' WHERE id < 500"));
    }

    @Test
    void testWHEREOnlyColumnsAreProjectedIntoTheScanCorrectResults() throws IOException {
        // name is selected, id only used in WHERE: the scan must still read id.
        assertEquals(List.of(row("name", "n7")),
                rows("SELECT name FROM '" + ids(100).getFileName() + "' WHERE id = 7"));
    }

    // Lazy scans that count row groups or columns, over Parquet

    // Writes n rows of a non-null id and name n<id>, in row groups of size; the file's name.
    private String parquet(final String name, final int n, final int size) {
        final var ids = IntStream.range(0, n).mapToObj(i -> (long) i).toList();
        final var table = ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, ids, false)),
                ok(StringColumn.of("name", ids.stream().map(i -> "n" + i).toList(), false))),
                new Schema(List.of(
                        Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING, false)))));
        ok(new ParquetWriter(ParquetOptions.builder().rows(size).build()).write(new LocalStorage(),
                Location.file(directory.resolve(name).toString()), table));
        return name;
    }

    @Test
    void testExecuteStreamYieldsMultipleBatchesOnePerRowGroup() {
        final var path = parquet("s.parquet", 1000, 200);
        try (var stream = engine.stream("SELECT * FROM '" + path + "'")) {
            final var batches = stream.map(Results::ok).toList();
            assertTrue(batches.size() > 1, "should stream, not one merged table");
            assertEquals(1000, batches.stream().mapToInt(Table::size).sum());
            final var ids = new ArrayList<Object>();
            batches.forEach(batch -> ids.addAll(batch.column("id").value().orElseThrow().values()));
            assertEquals(LongStream.range(0, 1000).boxed().toList(), ids);
        }
    }

    @Test
    void testWHEREPushdownPrunesRowGroupsFromSQL() {
        final var path = parquet("f.parquet", 1000, 200);
        final var pruned = Counters.current().pruned.get();
        // 800 to 999.
        assertEquals(200, ok(engine.execute("SELECT id FROM '" + path + "' WHERE id >= 800")).size());
        assertTrue(Counters.current().pruned.get() - pruned > 0,
                "pushed-down filter must prune row groups at the reader");
    }

    @Test
    void testProjectionPushdownDecodesOnlyReferencedColumns() {
        // 5 groups, 2 columns.
        final var path = parquet("proj.parquet", 1000, 200);
        final var start = Counters.current().columns.get();
        final var one = ok(engine.execute("SELECT id FROM '" + path + "'"));
        final var middle = Counters.current().columns.get();
        assertEquals(List.of("id"), one.schema().names());
        ok(engine.execute("SELECT * FROM '" + path + "'"));
        final var single = middle - start;
        final var star = Counters.current().columns.get() - middle;
        assertTrue(single < star, "SELECT id must decode fewer columns than SELECT *");
        assertEquals(5, single);
        assertEquals(10, star);
    }

    // Parquet queries

    @Test
    void testSQLEngineQueriesARegisteredParquetFile() {
        try (var local = ok(SQLEngine.open(EngineOptions.defaults()))) {
            ok(local.register("flights", Location.file(
                    "src/test/resources/com/libdbm/bigdata/format/parquet/flights-1m.parquet")));
            assertEquals(1_000_000L, ok(local.execute("SELECT COUNT(*) AS n FROM flights")).rows().getFirst()
                    .get("n"));
        }
    }

    @Test
    void testARegisteredFilePersistsAcrossQueriesNotAPerQueryTemp() throws IOException {
        // A CSV file of 1000 rows.
        ids(1000);
        ok(engine.register("flights", Location.file("p.csv")));
        ok(engine.execute("SELECT name FROM flights LIMIT 1"));
        assertEquals(List.of(row("n", 1000L)), rows("SELECT COUNT(*) AS n FROM flights"));
        assertTrue(engine.tables().contains("flights"));
    }

    /**
     * A file that cannot be read leaves what was registered under the name, a frame view included.
     */
    @Test
    void testAFailedFileRegistrationKeepsTheViewUnderTheName() throws IOException {
        ok(engine.register("v", DataFrame.of(ok(Table.rows("v", List.of(Map.of("a", 1L)))))));
        Files.write(directory.resolve("bad.parquet"), new byte[]{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12});
        failsWith(engine.register("v", Location.file("bad.parquet")), Kind.CORRUPT);
        assertEquals(1L, ok(engine.execute("SELECT COUNT(*) AS n FROM v")).column(0).value(0));
    }

    @Test
    void testSQLEngineReportsUnsupportedFileTypesClearly() throws IOException {
        write("data.xlsx", "x");
        // scan's Formats reports an extension no format reads as UNSUPPORTED.
        failsWith(engine.register("x", Location.file("data.xlsx")), Kind.UNSUPPORTED, "xlsx");
        failsWith(engine.execute("SELECT * FROM 'data.xlsx'"), Kind.UNSUPPORTED, "Unsupported file extension: .xlsx");
    }

    // Planner details, over a mount

    @Test
    void testFileTablesCorrelateByTheirDefaultQualifier() throws IOException {
        write("a.csv", "id,v\n1,10\n2,20\n");
        write("b.csv", "id,w\n1,100\n3,300\n");
        assertEquals(List.of(row("id", 1L)),
                rows("SELECT id FROM 'a.csv' WHERE EXISTS (SELECT 1 FROM 'b.csv' WHERE b.id = a.id)"));
    }

    // File tables

    @Test
    void testAFileTableIsQualifiedByItsStemOrItsAlias() throws IOException {
        write("a.csv", "id,v\n1,10\n2,20\n");
        final var self = ok(engine.execute("SELECT a.id, x.v FROM 'a.csv' JOIN 'a.csv' x ON a.id = x.id"));
        assertEquals(List.of("id", "v"), self.schema().names());
        assertEquals(List.of(row("id", 1L, "v", 10L), row("id", 2L, "v", 20L)), self.rows());
        final var renamed = ok(engine.execute("SELECT * FROM 'a.csv' t(p, q) WHERE p > 1"));
        assertEquals(List.of("p", "q"), renamed.schema().names());
        assertEquals(List.of(row("p", 2L, "q", 20L)), renamed.rows());
        assertEquals(List.of(), rows("SELECT * FROM 'a.csv' WHERE v IS NULL"));
        assertEquals(DataType.INT64, renamed.schema().fields().getFirst().type());
    }

    @Test
    void testAJSONArrayFileReads() throws IOException {
        write("arr.json", "[{\"id\":5,\"v\":1}]");
        assertEquals(List.of(row("id", 5L, "v", 1L)), rows("SELECT * FROM 'arr.json'"));
        ok(engine.register("j", Location.file("arr.json")));
        assertEquals(List.of(row("id", 5L, "v", 1L)), rows("SELECT * FROM j"));
    }

    @Test
    void testAMissingFileIsMissing() {
        failsWith(engine.execute("SELECT * FROM 'nope.csv'"), Kind.MISSING, "nope.csv");
        assertEquals("File not found: nope.csv",
                failsWith(engine.register("g", Location.file("nope.csv")), Kind.MISSING).message());
        failsWith(engine.register("i", Location.file("../x.csv")), Kind.DENIED, "resolves outside every mount root");
    }

    @Test
    void testAParquetPathIsReadByTheParquetFormat() throws IOException {
        // The installed Parquet format reads it: a file too short for its footer is CORRUPT, a missing one MISSING.
        write("p.parquet", "PAR1");
        failsWith(engine.execute("SELECT * FROM 'p.parquet'"), Kind.CORRUPT,
                "Invalid Parquet file: missing or incorrect magic bytes");
        failsWith(engine.execute("SELECT * FROM 'nope.parquet'"), Kind.MISSING, "nope.parquet");
    }

    @Test
    void testAFileIsReadAgainByEachQuery() throws IOException {
        write("a.csv", "id\n1\n");
        ok(engine.register("f", Location.file("a.csv")));
        assertEquals(List.of(row("id", 1L)), rows("SELECT * FROM f"));
        assertEquals(List.of(row("id", 1L)), rows("SELECT * FROM 'a.csv'"));
        write("a.csv", "id\n1\n2\n");
        assertEquals(List.of(row("n", 2L)), rows("SELECT COUNT(*) AS n FROM f"));
        assertEquals(List.of(row("n", 2L)), rows("SELECT COUNT(*) AS n FROM 'a.csv'"));
    }

    @Test
    void testAPathMatchesExactlyAndATableNameInAnyCase() throws IOException {
        write("a.csv", "id\n1\n");
        ok(engine.register("f", Location.file("a.csv")));
        assertEquals(List.of(row("id", 1L)), rows("SELECT * FROM F"));
        // Only where the file system tells the two names apart (not on macOS's default one).
        if (!Files.exists(directory.resolve("A.csv"))) {
            write("A.csv", "id\n2\n");
            assertEquals(List.of(row("id", 1L), row("id", 2L)),
                    rows("SELECT id FROM 'a.csv' UNION ALL SELECT id FROM 'A.csv' x"));
        }
    }

    @Test
    void testRegisteringATableReplacesARegisteredFile() throws IOException {
        // The registered table replaces the file's lazy source under the name, so the query reads the table.
        write("a.csv", "id,v\n1,10\n2,20\n");
        ok(engine.register("f", Location.file("a.csv")));
        ok(engine.register("f", ok(Table.rows("f", List.of(Map.of("id", 99L))))));
        assertEquals(List.of(row("id", 99L)), rows("SELECT * FROM f"));
        ok(engine.register("f", Location.file("a.csv")));
        assertEquals(List.of(row("id", 1L, "v", 10L), row("id", 2L, "v", 20L)), rows("SELECT * FROM f"));
    }

    // A view whose body names a file, checked when created

    @Test
    void testAViewNamingAFileIsCheckedWhenCreated() throws IOException {
        // Each of these fails when the view is created.
        failsWith(engine.execute("CREATE VIEW v AS SELECT * FROM 'nope.csv'"), Kind.MISSING, "nope.csv");
        failsWith(engine.execute("CREATE VIEW v AS SELECT * FROM '/etc/hosts'"), Kind.DENIED);
        write("a.csv", "id,v\n1,10\n2,20\n");
        failsWith(engine.execute("CREATE VIEW v AS SELECT nope FROM 'a.csv'"), Kind.INVALID, "Unknown column: nope");
        failsWith(engine.execute("SELECT * FROM v"), Kind.MISSING);
        ok(engine.execute("CREATE VIEW v AS SELECT id FROM 'a.csv' WHERE v > 10"));
        assertEquals(List.of(row("id", 2L)), rows("SELECT * FROM v"));
        // The file is read when the view is, not when it was created.
        write("a.csv", "id,v\n1,10\n2,20\n3,30\n");
        assertEquals(List.of(row("id", 2L), row("id", 3L)), rows("SELECT * FROM v"));
    }
}
