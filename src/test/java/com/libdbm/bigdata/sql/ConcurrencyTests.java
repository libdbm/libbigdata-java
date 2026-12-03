package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * One engine called from several threads: concurrent queries, catalog registration beside an in-flight query, the
 * catalog's keys, and concurrent queries with shadowing CTEs. Each query works on a copy of the catalog, so a
 * registration meanwhile is neither seen nor lost.
 */
@Timeout(60)
class ConcurrencyTests {

    @TempDir
    Path directory;

    private SQLEngine engine;

    // n rows of id = base + i and cat = c<(base + i) % 5>
    private static Table fact(final int base, final int n) {
        final var ids = LongStream.range(base, base + n).boxed().toList();
        return ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, ids, false)),
                ok(StringColumn.of("cat", ids.stream().map(id -> "c" + id % 5).toList(), false))),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("cat", DataType.STRING, false)))));
    }

    private static Table ints(final String name, final long... values) {
        return ok(Table.of(name, List.of(ok(IntegerColumn.of("n", DataType.INT64, LongStream.of(values).boxed()
                .toList(), false))), new Schema(List.of(Field.of("n", DataType.INT64, false)))));
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().external(true).readOnly(false).threshold(0).build()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<Object> column(final String sql, final String name) {
        return ok(engine.execute(sql)).column(name).value().orElseThrow().values();
    }

    // Concurrent queries

    @Test
    void testConcurrentCTEQueriesOnOneEngineStayConsistent() throws Exception {
        ok(engine.register("a", fact(0, 3000)));
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            final var futures = new ArrayList<Future<Result<Table, ErrorDetails>>>();
            for (var i = 0; i < 24; i++) {
                final var sql = "WITH t AS (SELECT id, cat FROM a WHERE id >= " + i * 10 + ") "
                        + "SELECT cat, COUNT(*) AS n FROM t GROUP BY cat";
                futures.add(executor.submit(() -> engine.execute(sql)));
            }
            for (var i = 0; i < futures.size(); i++) {
                final var total = ok(futures.get(i).get()).column("n").value().orElseThrow().values().stream()
                        .mapToLong(value -> (Long) value).sum();
                assertEquals(3000 - i * 10L, total, "query " + i + " row total");
            }
        }
        failsWith(engine.execute("SELECT * FROM t"), Kind.MISSING);
    }

    @Test
    void testConcurrentCREATEVIEWPlusSELECTDoNotCorruptTheCatalog() throws Exception {
        ok(engine.register("a", fact(0, 1000)));
        ok(engine.execute("CREATE VIEW v AS (SELECT id FROM a WHERE id < 500)"));
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            final var futures = new ArrayList<Future<Result<Table, ErrorDetails>>>();
            for (var i = 0; i < 16; i++) {
                futures.add(executor.submit(() -> engine.execute("SELECT COUNT(*) AS n FROM v")));
            }
            for (final var future : futures) {
                assertEquals(500L, ok(future.get()).column("n").value().orElseThrow().value(0));
            }
        }
    }

    // Catalog registration beside an in-flight query

    private Path write(final String name, final String text) throws IOException {
        return Files.writeString(directory.resolve(name), text).toAbsolutePath();
    }

    private Path big(final String name) throws IOException {
        return write(name, "m\n" + IntStream.range(0, 20000).mapToObj(Integer::toString)
                .collect(Collectors.joining("\n")) + "\n");
    }

    @Test
    void testRegisterTableDuringACTEQueryIsNotDroppedByCleanup() throws Exception {
        ok(engine.register("base", ints("base", 1, 2, 3)));
        final var csv = big("big.csv");
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            final var query = executor.submit(() -> engine.execute("WITH x AS (SELECT n FROM base) SELECT m FROM '"
                    + csv + "' LIMIT 1"));
            Thread.sleep(1);
            ok(engine.register("x", ints("x", 9)));
            ok(query.get());
        }
        assertTrue(engine.tables().contains("x"));
        assertEquals(List.of(9L), column("SELECT n FROM x", "n"));
    }

    @Test
    void testRegisterFileDuringACTEQuerySurvivesAndStaysQueryable() throws Exception {
        ok(engine.register("base", ints("base", 1, 2, 3)));
        final var csv = big("big2.csv");
        final var file = write("x.csv", "n\n7\n");
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            final var query = executor.submit(() -> engine.execute("WITH x AS (SELECT n FROM base) SELECT m FROM '"
                    + csv + "' LIMIT 1"));
            Thread.sleep(1);
            ok(engine.register("x", Location.file(file.toString())));
            ok(query.get());
        }
        assertTrue(engine.tables().contains("x"));
        // The lazy source registered with the table still resolves.
        assertEquals(List.of(7L), column("SELECT n FROM x", "n"));
    }

    @Test
    void testACTEStillShadowsAPreExistingTableAndRestoresIt() {
        ok(engine.register("base", ints("base", 1, 2, 3)));
        ok(engine.register("x", ints("x", 42)));
        assertEquals(List.of(1L, 2L, 3L), column("WITH x AS (SELECT n FROM base) SELECT n FROM x", "n"));
        assertEquals(List.of(42L), column("SELECT n FROM x", "n"));
    }

    @Test
    void testAnOrdinaryCTEIsStillTornDown() {
        ok(engine.register("base", ints("base", 1, 2, 3)));
        ok(engine.execute("WITH tmp AS (SELECT n FROM base) SELECT n FROM tmp"));
        assertFalse(engine.tables().contains("tmp"));
    }

    // The catalog's keys

    @Test
    void testFileTablesAreKeyedByExactPathTableNamesByAnyCase() {
        final var catalog = new Catalog();
        final var upper = ok(Table.rows("u", List.of(Map.of("a", 1L))));
        final var lower = ok(Table.rows("l", List.of(Map.of("a", 2L))));
        catalog.register(Catalog.key("/data/A.csv"), upper);
        catalog.register(Catalog.key("/data/a.csv"), lower);
        assertSame(upper, catalog.table(Catalog.key("/data/A.csv")).orElseThrow());
        assertSame(lower, catalog.table(Catalog.key("/data/a.csv")).orElseThrow());
        catalog.register("People", upper);
        assertSame(upper, catalog.table("PEOPLE").orElseThrow());
        assertNull(catalog.table(Catalog.key("/data/people")).orElse(null));
    }

    // Concurrent queries with shadowing CTEs

    @Test
    void testTwentyConcurrentQueriesWithShadowingCTEsAndFilePaths() throws Exception {
        final var file = write("f.csv", "id\n" + IntStream.range(0, 100).mapToObj(Integer::toString)
                .collect(Collectors.joining("\n")) + "\n");
        final var t = ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, List.of(1L, 2L, 3L), false))),
                new Schema(List.of(Field.of("id", DataType.INT64, false)))));
        ok(engine.register("t", t));
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            final var futures = new ArrayList<Future<Result<Table, ErrorDetails>>>();
            for (var i = 0; i < 20; i++) {
                final var sql = "WITH t AS (SELECT id FROM '" + file + "' WHERE id < " + i + ") "
                        + "SELECT COUNT(*) AS n FROM t x JOIN t y ON x.id = y.id";
                futures.add(executor.submit(() -> engine.execute(sql)));
            }
            for (var i = 0; i < futures.size(); i++) {
                assertEquals(List.of((long) i), ok(futures.get(i).get()).column("n").value().orElseThrow().values(),
                        "query " + i);
            }
        }
        assertEquals(List.of("t"), engine.tables());
        // The engine shows the registered table's schema, the same object.
        assertSame(t.schema(), ok(engine.schema("t")));
        assertEquals(List.of(3L), column("SELECT COUNT(*) AS n FROM t", "n"));
    }
}
