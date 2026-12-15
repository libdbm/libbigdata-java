package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.delta.DeltaLog;
import com.libdbm.bigdata.format.iceberg.IcebergCatalog;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@code COPY ... FROM}, from the {@code COPY ... FROM} group of Dart's {@code copy_test.dart}: a file's rows appended
 * to a Delta, Iceberg or registered table as the {@code INSERT ... SELECT * FROM read_<format>(...)} it stands for.
 */
class CopyFromTests {

    private static final LocalStorage LOCAL = new LocalStorage();
    private static final String ZERO = "SELECT 0::BIGINT AS i, 'z' AS s";

    @TempDir
    Path directory;
    private SQLEngine engine;

    @BeforeEach
    void setup() throws IOException {
        engine = open(false, false);
        write("in.csv", "i,s\n1,a\n2,b\n");
        write("in.tsv", "i|s\n3|c\n");
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private SQLEngine open(final boolean readOnly, final boolean create) {
        return ok(SQLEngine.open(EngineOptions.builder().readOnly(readOnly).create(create).mounts(List.of(new Mount(
                LOCAL, Location.file(directory.toAbsolutePath().toString())))).build()));
    }

    private void write(final String name, final String text) throws IOException {
        Files.writeString(directory.resolve(name), text);
    }

    private Table sql(final String text) {
        return ok(engine.execute(text));
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toAbsolutePath().toString());
    }

    /**
     * A Delta table at {@code lake} of i BIGINT and s VARCHAR, holding one row.
     */
    private void delta() {
        sql("CREATE TABLE 'lake' AS " + ZERO);
    }

    private List<List<Object>> rows(final String table) {
        return sql("SELECT i, s FROM " + table + " ORDER BY i").rows().stream()
                .map(row -> (List<Object>) new ArrayList<>(row.values())).toList();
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

    @Test
    void testCopyIntoADeltaTableAppendsOneCommit() {
        delta();
        assertEquals(List.of(0L), versions("lake"));
        assertEquals(2, count(sql("COPY 'lake' FROM 'in.csv'")));
        assertEquals(List.of(0L, 1L), versions("lake"));
        assertEquals(List.of(List.of(0L, "z"), List.of(1L, "a"), List.of(2L, "b")), rows("'lake'"));
        // Options are read_csv's named parameters.
        assertEquals(1, count(sql("COPY 'lake' FROM 'in.tsv' (DELIM '|')")));
        assertEquals(List.of(3L, "c"), rows("'lake'").getLast());
        assertEquals(List.of(0L, 1L, 2L), versions("lake"));
    }

    @Test
    void testCopyIntoAnIcebergTableAppendsOneSnapshot() {
        ok(new IcebergWriter(IcebergOptions.defaults()).write(LOCAL, at("ice"), sql(ZERO)));
        assertEquals(1, snapshots("ice").size());
        assertEquals(2, count(sql("COPY 'ice' FROM 'in.csv'")));
        final var snapshots = snapshots("ice");
        assertEquals(2, snapshots.size());
        assertEquals("append", ((Map<?, ?>) ((Map<?, ?>) snapshots.getLast()).get("summary")).get("operation"));
        assertEquals(List.of(List.of(0L, "z"), List.of(1L, "a"), List.of(2L, "b")), rows("'ice'"));
    }

    private List<Long> versions(final String name) {
        return ok(new DeltaLog(LOCAL, at(name)).versions());
    }

    private List<?> snapshots(final String name) {
        return (List<?>) ok(IcebergCatalog.filesystem().current(LOCAL, at(name), false)).orElseThrow().json()
                .get("snapshots");
    }

    @Test
    void testCopyIntoARegisteredTableAppends() {
        sql("CREATE TABLE r (i BIGINT, s VARCHAR)");
        assertEquals(2, count(sql("COPY r FROM 'in.csv'")));
        assertEquals(List.of(List.of(1L, "a"), List.of(2L, "b")), rows("r"));
    }

    @Test
    void testEachFormatIsReadAsItsTableFunctionReadsIt() {
        delta();
        sql("COPY (SELECT 4::BIGINT AS i, 'd' AS s) TO 'in.parquet'");
        sql("COPY (SELECT 5::BIGINT AS i, 'e' AS s) TO 'in.json'");
        sql("COPY (SELECT 6::BIGINT AS i, 'f' AS s) TO 'in.arrow'");
        sql("COPY (SELECT 7::BIGINT AS i, 'g' AS s) TO 'in.avro'");
        sql("COPY (SELECT 8::BIGINT AS i, 'h' AS s) TO 'parquet.data' (FORMAT parquet)");
        sql("COPY (SELECT 9::BIGINT AS i, 'k' AS s) TO 'arrow.data' (FORMAT arrow)");
        for (final var source : List.of("'in.parquet'", "'in.json'", "'in.arrow'", "'in.avro'",
                "'parquet.data' (FORMAT parquet)", "'arrow.data' (format ARROW)")) {
            assertEquals(1, count(sql("COPY 'lake' FROM " + source)), source);
        }
        assertEquals(List.of("z", "d", "e", "f", "g", "h", "k"), rows("'lake'").stream().map(List::getLast)
                .toList());
    }

    @Test
    void testAnAvroFileIsReadAsReadAvroReadsIt() {
        sql("COPY (SELECT TIMESTAMP '2020-01-01 10:00:00' AS l, TIMESTAMP '2020-01-01 10:00:00' AS u) TO "
                + "'stamps.avro'");
        sql("CREATE TABLE r (l TIMESTAMP, u TIMESTAMP)");
        assertEquals(1, count(sql("COPY r FROM 'stamps.avro' (TIMESTAMPS 'duckdb')")));
        assertEquals(1, count(sql("COPY r FROM 'stamps.avro' (FORMAT avro)")));
        final var at = sql("SELECT TIMESTAMP '2020-01-01 10:00:00' AS l").column(0).value(0);
        assertEquals(List.of(Map.of("l", at), Map.of("l", at)), sql("SELECT l FROM r").rows());
        failsWith(engine.execute("COPY r FROM 'stamps.avro' (TIMESTAMPS 'utc')"), Kind.INVALID,
                "read_avro: timestamps takes 'spec' or 'duckdb', not utc");
        failsWith(engine.execute("COPY r FROM 'stamps.avro' (NOSUCH 1)"), Kind.INVALID, "read_avro: no option nosuch");
        assertEquals(2, sql("SELECT l FROM r").size());
    }

    @Test
    void testColumnsMatchByPositionAndAreCast() throws IOException {
        delta();
        // A column list: the file's columns fill those, by position; the text '9' is cast to BIGINT as INSERT
        // casts it.
        write("swapped.csv", "a,b\nw,9\n");
        assertEquals(1, count(sql("COPY 'lake' (s, i) FROM 'swapped.csv'")));
        assertEquals(List.of(9L, "w"), rows("'lake'").getLast());
        // Without one, by position over the table's columns.
        write("named.csv", "x,y\n10,j\n");
        sql("COPY 'lake' FROM 'named.csv'");
        assertEquals(List.of(10L, "j"), rows("'lake'").getLast());
        write("wide.csv", "x,y,z\n11,k,1\n");
        failsWith(engine.execute("COPY 'lake' FROM 'wide.csv'"), Kind.SCHEMA,
                "COPY FROM supplies 3 column(s) for 2");
        failsWith(engine.execute("COPY 'lake' (i, nope) FROM 'named.csv'"), Kind.SCHEMA,
                "COPY FROM names column \"nope\"");
    }

    @Test
    void testAnUnknownOptionIsInvalid() {
        delta();
        sql("COPY (SELECT 1) TO 'in.arrow'");
        failsWith(engine.execute("COPY 'lake' FROM 'in.csv' (NOSUCH 1)"), Kind.INVALID, "read_csv");
        failsWith(engine.execute("COPY 'lake' FROM 'in.csv' (FORMAT xml)"), Kind.INVALID,
                "COPY FROM reads FORMAT csv, parquet, json, arrow or avro, not xml");
        failsWith(engine.execute("COPY 'lake' FROM 'in.arrow' (HEADER)"), Kind.INVALID,
                "read_arrow: no option header; it takes hive_partitioning, union_by_name and filename");
        failsWith(engine.execute("COPY 'lake' FROM 'in.csv' (FORMAT parquet, HEADER)"), Kind.INVALID,
                "read_parquet: no option header");
        assertEquals(List.of(List.of(0L, "z")), rows("'lake'"));
        assertEquals(List.of(0L), versions("lake"));
    }

    @Test
    void testDelimiterIsReadAsDelim() {
        delta();
        assertEquals(1, count(sql("COPY 'lake' FROM 'in.tsv' (DELIMITER '|')")));
        // What COPY TO writes with an option, COPY FROM reads back with it.
        sql("COPY (SELECT 4::BIGINT AS i, 'd' AS s) TO 'semi.csv' (DELIMITER ';')");
        assertEquals(1, count(sql("COPY 'lake' FROM 'semi.csv' (DELIMITER ';')")));
        assertEquals(List.of(List.of(0L, "z"), List.of(3L, "c"), List.of(4L, "d")), rows("'lake'"));
        failsWith(engine.execute("COPY 'lake' FROM 'in.tsv' (DELIMITER '|', DELIM '|')"), Kind.INVALID,
                "COPY FROM: DELIMITER and DELIM both give the delimiter");
    }

    @Test
    void testTheTargetMustBeATable() {
        failsWith(engine.execute("COPY 'nowhere' FROM 'in.csv'"), Kind.MISSING, "Not a Delta table");
        failsWith(engine.execute("COPY absent FROM 'in.csv'"), Kind.MISSING, "Table not found: absent");
        sql("CREATE VIEW v AS SELECT 1 AS i");
        failsWith(engine.execute("COPY v FROM 'in.csv'"), Kind.UNSUPPORTED, "v is a view");
        ok(engine.register("frame", DataFrame.of(sql(ZERO))));
        failsWith(engine.execute("COPY frame FROM 'in.csv'"), Kind.UNSUPPORTED, "frame is a registered DataFrame");
    }

    @Test
    void testReadOnlyAndOutsideTheMountsAreDenied() {
        delta();
        try (var reader = open(true, false)) {
            failsWith(reader.execute("COPY 'lake' FROM 'in.csv'"), Kind.DENIED, "CopyStatement on a read-only engine");
            failsWith(reader.execute("COPY 'lake' FROM 'in.csv' (FORMAT xml)"), Kind.DENIED);
        }
        failsWith(engine.execute("COPY 'lake' FROM '../in.csv'"), Kind.DENIED);
        failsWith(engine.execute("COPY '../lake' FROM 'in.csv'"), Kind.DENIED);
        assertEquals(List.of(List.of(0L, "z")), rows("'lake'"));
    }

    @Test
    void testAParameterInAnOptionIsBound() {
        delta();
        assertEquals(1, count(ok(engine.execute("COPY 'lake' FROM 'in.tsv' (DELIM ?)", List.of("|"),
                ScanOptions.defaults(), null))));
        assertEquals(List.of(3L, "c"), rows("'lake'").getLast());
    }

    @Test
    void testCreateMakesATableWhereNoneIs() {
        try (var creating = open(false, true)) {
            assertEquals(2, count(ok(creating.execute("COPY 'fresh' FROM 'in.csv'"))));
            assertEquals(List.of(0L), versions("fresh"));
        }
        assertEquals(List.of(List.of(1L, "a"), List.of(2L, "b")), rows("'fresh'"));
    }
}
