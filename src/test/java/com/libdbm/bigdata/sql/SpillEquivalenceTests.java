package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.internal.MemoryManager;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.FieldSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Every blocking operator (sort, aggregate, join, semi and anti join, the set operations
 * and TopN) gives the same rows in memory, spilled at 4 KiB, and spilled at 4 KiB under a shared 8 KiB memory
 * budget, over data with repeated keys, NULLs, NaN and -0.0; and leaves no spill file, nor any of the budget
 * reserved, after each query. Each query is one run.
 */
@Timeout(180)
class SpillEquivalenceTests {

    /**
     * One query for each blocking operator.
     */
    static final List<String> QUERIES = List.of(
            "SELECT k, s, d, n FROM a ORDER BY s NULLS FIRST, d DESC, k, n",
            "SELECT k, count(*) AS c, sum(n) AS t, count(DISTINCT s) AS u, min(d) AS lo, max(s) AS hi FROM a "
                    + "GROUP BY k ORDER BY k",
            "SELECT s, d, count(*) AS c FROM a GROUP BY s, d ORDER BY s, d",
            "SELECT count(*) AS c, sum(a.n) AS t, sum(b.n) AS u FROM a JOIN b ON a.k = b.k AND a.s = b.s",
            "SELECT count(*) AS c, count(b.k) AS m FROM a LEFT JOIN b ON a.k = b.k AND a.d = b.d",
            "SELECT count(*) AS c FROM a FULL JOIN b ON a.n = b.n",
            "SELECT count(*) AS c FROM a WHERE a.s IN (SELECT s FROM b WHERE b.k < 300)",
            "SELECT count(*) AS c FROM a WHERE a.n NOT IN (SELECT n FROM b WHERE n IS NOT NULL)",
            "SELECT count(*) AS c FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND b.s = a.s)",
            "SELECT count(*) AS c FROM (SELECT k, s, d FROM a UNION SELECT k, s, d FROM b) z",
            "SELECT count(*) AS c FROM (SELECT k, s FROM a INTERSECT SELECT k, s FROM b) z",
            "SELECT count(*) AS c FROM (SELECT k, d FROM a EXCEPT SELECT k, d FROM b) z",
            "SELECT k, s FROM a ORDER BY s DESC, k LIMIT 50");

    /**
     * Scan options with no row or byte cap.
     */
    private static final ScanOptions UNCAPPED = ScanOptions.builder().maxRows(null).maxBytes(null).build();

    @TempDir
    static Path directory;

    /**
     * In memory, spilled, and spilled under a budget.
     */
    private static List<SQLEngine> engines;

    /**
     * The budget engine's memory budget, as a query it runs sees it.
     */
    private static MemoryManager budget;

    @BeforeAll
    static void setup() throws IOException {
        final var storage = new Watched();
        Files.writeString(directory.resolve("probe.csv"), "x\n1\n");
        engines = List.of(
                ok(SQLEngine.open(EngineOptions.builder().unbounded(true).directory(directory.resolve("memory"))
                        .build())),
                ok(SQLEngine.open(EngineOptions.builder().unbounded(true).threshold(4096)
                        .directory(directory.resolve("spilled")).build())),
                ok(SQLEngine.open(EngineOptions.builder().threshold(4096).memory(8192L)
                        .directory(directory.resolve("budget")).mounts(List.of(new Mount(storage,
                                Location.file(directory.toString()))))
                        .build())));
        // A file read by the budget engine shows the budget its queries share.
        ok(engines.getLast().execute("SELECT x FROM 'probe.csv'"));
        budget = storage.seen.get();
        assertNotNull(budget);
        // Far above the 4 KiB threshold, so every blocking operator spills.
        for (final var engine : engines) {
            ok(engine.register("a", data(6000, 7)));
            ok(engine.register("b", data(4000, 13)));
        }
    }

    @AfterAll
    static void teardown() {
        engines.forEach(SQLEngine::close);
    }

    /**
     * A table of {@code n} rows with repeated keys, NULLs, NaN and -0.0.
     */
    private static Table data(final int n, final int salt) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < n; i++) {
            final var row = new HashMap<String, Object>();
            row.put("k", (long) i * salt % 997);
            row.put("s", i % 7 == 0 ? null : "v" + (i * 31 + salt) % 503);
            row.put("d", i % 11 == 0 ? -0.0 : i % 13 == 0 ? Double.NaN : i % 17 * 0.5);
            row.put("n", i % 5 == 0 ? null : (long) i);
            rows.add(row);
        }
        return ok(Table.rows("t", rows));
    }

    private static List<String> run(final SQLEngine engine, final String sql) {
        final var table = ok(engine.execute(sql, UNCAPPED));
        return table.rows().stream().map(row -> table.schema().fields().stream().map(field -> String.valueOf(
                row.get(field.name()))).collect(Collectors.joining("|"))).toList();
    }

    @ParameterizedTest
    @FieldSource("QUERIES")
    void testInMemorySpilledAndUnderABudgetAgree(final String sql) throws IOException {
        final var expected = run(engines.getFirst(), sql);
        assertFalse(expected.isEmpty());
        for (final var engine : engines.subList(1, engines.size())) {
            assertEquals(expected, run(engine, sql));
        }
        assertEquals(0, SortSpillTests.files(directory));
        assertEquals(0, budget.used());
    }

    /**
     * The local file system, noting the memory budget in force at each open.
     */
    private static final class Watched implements Storage {

        private final LocalStorage local = new LocalStorage();
        private final AtomicReference<MemoryManager> seen = new AtomicReference<>();

        @Override
        public String scheme() {
            return local.scheme();
        }

        @Override
        public Result<Input, ErrorDetails> open(final Location location) {
            MemoryManager.current().ifPresent(seen::set);
            return local.open(location);
        }

        @Override
        public Result<Output, ErrorDetails> create(final Location location) {
            return local.create(location);
        }

        @Override
        public Result<Void, ErrorDetails> publish(final Location location, final byte[] bytes) {
            return local.publish(location, bytes);
        }

        @Override
        public Stream<Result<Entry, ErrorDetails>> list(final Location prefix, final boolean recursive) {
            return local.list(prefix, recursive);
        }

        @Override
        public Result<Optional<Entry>, ErrorDetails> stat(final Location location) {
            return local.stat(location);
        }

        @Override
        public Result<Void, ErrorDetails> delete(final Location location) {
            return local.delete(location);
        }

        @Override
        public Result<Location, ErrorDetails> confine(final Location root, final Location location) {
            return local.confine(root, location);
        }
    }
}
