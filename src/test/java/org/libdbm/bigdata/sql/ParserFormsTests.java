package org.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.format.delta.DeltaOptions;
import org.libdbm.bigdata.format.delta.DeltaWriter;
import org.libdbm.bigdata.format.iceberg.IcebergOptions;
import org.libdbm.bigdata.format.iceberg.IcebergWriter;
import org.libdbm.bigdata.storage.LocalStorage;
import org.libdbm.bigdata.storage.Location;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.libdbm.bigdata.sql.Results.failsWith;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * Parenthesized set operands, set operators with DISTINCT, a view body with WITH, and MERGE with any WHEN clauses,
 * run through the engine.
 */
@Timeout(60)
class ParserFormsTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    @TempDir
    Path directory;

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()));
        ok(engine.register("t", ok(Table.rows("t", LongStream.range(0, 5).mapToObj(i -> Map.of("id", i)).toList()))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<Object> column(final String sql) {
        return ok(engine.execute(sql)).column(0).values();
    }

    @Test
    void testParenthesizedOperandsAsDuckDBReadsThem() {
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 10L, 11L, 12L, 13L, 14L),
                column("(SELECT id FROM t) UNION (SELECT id + 10 FROM t) ORDER BY 1 + id"));
        // ORDER BY and LIMIT inside an operand apply to it.
        assertEquals(List.of(4L, 3L, 0L), column("(SELECT id FROM t ORDER BY id DESC LIMIT 2) UNION ALL "
                + "(SELECT id FROM t ORDER BY id LIMIT 1)"));
        assertEquals(List.of(1L, 2L), column("((SELECT 1 AS x) UNION SELECT 2) ORDER BY x"));
        assertEquals(List.of(1L, 1L), column("(SELECT 1 AS x UNION ALL SELECT 1)"));
        assertEquals(List.of(4L, 9L), column("(SELECT id FROM t ORDER BY id DESC LIMIT 1) UNION ALL SELECT 9"));
    }

    @Test
    void testDISTINCTAfterASetOperatorIsTheDefault() {
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L),
                column("SELECT id FROM t UNION DISTINCT SELECT id FROM t ORDER BY id"));
        assertEquals(List.of(0L, 2L, 3L, 4L), column("SELECT id FROM t EXCEPT DISTINCT SELECT 1 ORDER BY id"));
        assertEquals(List.of(2L), column("SELECT id FROM t INTERSECT DISTINCT SELECT 2"));
    }

    @Test
    void testINTERSECTALLAndEXCEPTALLParse() {
        assertEquals(List.of(1L), column("SELECT id FROM t INTERSECT ALL SELECT 1"));
        assertEquals(List.of(0L, 2L, 3L, 4L), column("SELECT id FROM t EXCEPT ALL SELECT 1 ORDER BY id"));
    }

    @Test
    void testAViewBodyMayBeginWithWITH() {
        ok(engine.execute("CREATE VIEW v AS WITH c AS (SELECT id FROM t WHERE id > 2) SELECT id * 2 AS d FROM c"));
        assertEquals(List.of(6L, 8L), column("SELECT d FROM v ORDER BY d"));
    }

    @ParameterizedTest(name = "MERGE on {0} with only WHEN NOT MATCHED, or either order")
    @ValueSource(strings = {"Delta", "Iceberg"})
    void testMERGEWithOnlyWHENNOTMATCHEDOrEitherOrder(final String format) {
        final var path = directory.resolve("m").toString();
        final var row = new LinkedHashMap<String, Object>();
        row.put("id", 1L);
        row.put("s", "a");
        final var seed = ok(Table.rows("m", List.of(row)));
        if (format.equals("Delta")) {
            ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, Location.file(path), seed));
        } else {
            ok(new IcebergWriter(IcebergOptions.defaults()).write(LOCAL, Location.file(path), seed));
        }
        ok(engine.execute("MERGE INTO '" + path + "' t USING (SELECT 1 AS id, 'x' AS s UNION ALL SELECT 2, 'y') u "
                + "ON t.id = u.id WHEN NOT MATCHED THEN INSERT *"));
        assertEquals(List.of(Map.of("id", 1L, "s", "a"), Map.of("id", 2L, "s", "y")),
                ok(engine.execute("SELECT id, s FROM '" + path + "' ORDER BY id")).rows());
        ok(engine.execute("MERGE INTO '" + path + "' t USING (SELECT 2 AS id, 'z' AS s UNION ALL SELECT 3, 'w') u "
                + "ON t.id = u.id WHEN NOT MATCHED THEN INSERT * WHEN MATCHED THEN DELETE"));
        assertEquals(List.of(1L, 3L), column("SELECT id FROM '" + path + "' ORDER BY id"));
    }

    @Test
    void testTwoClausesOfOneKindAreInvalid() {
        failsWith(engine.execute("MERGE INTO '" + directory.resolve("x") + "' t USING (SELECT 1 AS id) u "
                + "ON t.id = u.id WHEN NOT MATCHED THEN INSERT * WHEN NOT MATCHED THEN INSERT *"), Kind.INVALID);
    }
}
