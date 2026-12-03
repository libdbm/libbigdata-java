package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * The queries the engine rejects fail as user errors, in plain words, over the writable correctness tables and a
 * table {@code w}.
 */
class ErrorsTests {

    /**
     * Text that would show a raw runtime error reaching the user.
     */
    private static final List<String> RAW = List.of("TypeError", "RangeError", "Bad state", "order-compare",
            "is not a subtype", "Invalid argument(s)", "NoSuchMethodError", "Null check operator");

    /**
     * The queries the engine is expected to reject, but for the ones in {@link #DEPARTURES}.
     */
    private static final List<String> REJECTED = List.of(
            // No common type.
            "SELECT TRUE = 1",
            "SELECT id FROM t WHERE id = '1'",
            "SELECT id FROM t WHERE id IN ('1', '2')",
            "SELECT id + '1' FROM t",
            "SELECT COALESCE(age, 'none') FROM t",
            "SELECT CASE WHEN id > 1 THEN id ELSE 'x' END FROM t",
            "SELECT id FROM t UNION ALL SELECT 'x'",
            "SELECT * FROM (VALUES (1), ('x')) v",
            "SELECT id FROM t WHERE name = DATE '2024-01-01'",
            "SELECT id FROM t WHERE DATE '2024-01-01' > 'not a date'",
            // Grouping.
            "SELECT * FROM t GROUP BY dept",
            "SELECT zz.dept FROM t GROUP BY dept",
            "SELECT dept FROM t GROUP BY dept HAVING age > 1",
            "SELECT name, COUNT(*) FROM t GROUP BY dept",
            // Division by zero, and the documented refusals.
            "SELECT 1 / 0",
            "SELECT 1 % 0",
            "SELECT salary / 0 FROM t",
            "SELECT CAST(1.5 AS DECIMAL(4,2)) / 0",
            "SELECT id FROM t ORDER BY 1",
            "SELECT dept FROM t GROUP BY 1",
            "SELECT id FROM t INTERSECT ALL SELECT tid FROM u",
            "SELECT id FROM t EXCEPT ALL SELECT tid FROM u",
            "SELECT * FROM t NATURAL JOIN u",
            // ASOF and POSITIONAL.
            "SELECT * FROM t ASOF JOIN u ON age >= tid",
            "SELECT * FROM t POSITIONAL JOIN u ON age >= tid",
            // CAST.
            "SELECT CAST(300 AS TINYINT)",
            "SELECT CAST(9223372036854775808 AS BIGINT)",
            "SELECT CAST(CAST('NaN' AS DOUBLE) AS INTEGER)",
            "SELECT CAST(12345 AS DECIMAL(4,0))",
            // Arguments of the wrong kind.
            "SELECT SUBSTR(name, 1.5) FROM t",
            "SELECT ROUND(salary, 1.5) FROM t",
            "SELECT LEFT('abc')",
            "SELECT SUBSTR('abc', 1, -1)",
            // Names: unknown, quoted, reserved, ambiguous.
            "SELECT \"ID\" FROM t",
            "SELECT nope FROM t",
            "SELECT x.* FROM t",
            "SELECT x.id FROM t",
            "SELECT select FROM t",
            "SELECT name n FROM t",
            "SELECT id FROM t JOIN u ON t.id = u.tid",
            "SELECT a FROM w",
            // A string key against a number key: binding rejects it.
            "SELECT 1 FROM (SELECT 'a' AS s) a JOIN (SELECT 1 AS id) b ON a.s = b.id",
            "SELECT 1 FROM (SELECT 'a' AS s) a WHERE s IN (SELECT 1 AS id)",
            // Subquery positions and forms that are refused.
            "SELECT id + 0 IN (SELECT tid FROM u) FROM t",
            "SELECT id FROM t WHERE id + 0 IN (SELECT tid FROM u)",
            "SELECT id FROM t WHERE id = 1 OR EXISTS (SELECT 1 FROM u)",
            // Parse errors and limits.
            "SELECT 1 /* a /* b */",
            "SELECT FROM WHERE",
            "SELECT 1,",
            "SELECT * FROM missing_table",
            "WITH RECURSIVE r(n) AS (SELECT n FROM r UNION ALL SELECT 1) SELECT n FROM r",
            "WITH c AS (SELECT 1 AS a), c AS (SELECT 2 AS a) SELECT * FROM c",
            "WITH c(a, b) AS (SELECT 1 AS a) SELECT * FROM c");

    /**
     * The queries of {@link #REJECTED} that the engine runs: INTERSECT ALL and EXCEPT ALL, a NATURAL join, the IN and
     * EXISTS subquery forms, a column alias without AS, and a trailing comma in the SELECT list.
     */
    private static final Set<String> DEPARTURES = Set.of("SELECT id FROM t INTERSECT ALL SELECT tid FROM u",
            "SELECT id FROM t EXCEPT ALL SELECT tid FROM u", "SELECT * FROM t NATURAL JOIN u", "SELECT name n FROM t",
            "SELECT id + 0 IN (SELECT tid FROM u) FROM t", "SELECT id FROM t WHERE id + 0 IN (SELECT tid FROM u)",
            "SELECT id FROM t WHERE id = 1 OR EXISTS (SELECT 1 FROM u)", "SELECT 1,");

    @TempDir
    Path directory;

    private SQLEngine fixture;

    /**
     * What is wrong with {@code error} for {@code sql}, or null when it is a user error in plain words.
     */
    private static String problem(final String sql, final ErrorDetails error) {
        if (!Set.of(Kind.INVALID, Kind.SCHEMA, Kind.UNSUPPORTED, Kind.MISSING).contains(error.kind())) {
            return sql + " -> " + error.kind() + ": " + error.message();
        }
        for (final var text : RAW) {
            if (error.message().contains(text)) {
                return sql + " -> " + error.message();
            }
        }
        return null;
    }

    @BeforeEach
    void setup() {
        fixture = JoinTests.correctness(EngineOptions.builder().readOnly(false).build());
        final var row = new LinkedHashMap<String, Object>();
        row.put("a", 1L);
        row.put("A", 2L);
        ok(fixture.register("w", ok(Table.rows("w", List.of(row)))));
    }

    @AfterEach
    void teardown() {
        fixture.close();
    }

    /**
     * Each query but the {@link #DEPARTURES}, which run here, fails as a user error in plain words.
     */
    @Test
    void testEveryRejectedQueryFailsAsAUserErrorInPlainWords() {
        final var problems = new ArrayList<String>();
        for (final var sql : REJECTED) {
            final var result = fixture.execute(sql);
            if (DEPARTURES.contains(sql)) {
                if (!result.ok()) {
                    problems.add(sql + " -> runs, but rejected: " + result);
                }
                continue;
            }
            switch (result) {
                case Ok<Table, ErrorDetails>(var value) -> problems.add(sql + " -> accepted: " + value.rows());
                case Err<Table, ErrorDetails>(var error) -> {
                    final var found = problem(sql, error);
                    if (found != null) {
                        problems.add(found);
                    }
                }
            }
        }
        assertEquals(List.of(), problems);
    }

    @Test
    void testAnUnknownFunctionOrAWrongArgumentCountFailsAtPlanning() {
        // No row of t passes `id > 100`, so only planning can reject FOO.
        for (final var pair : List.of(List.of("SELECT FOO(id) FROM t WHERE id > 100", "FOO"),
                List.of("SELECT UPPER('x', 2, 3)", "UPPER"), List.of("SELECT SQRT()", "SQRT"),
                // An aggregate the engine lacks is an unknown function.
                List.of("SELECT KURTOSIS(age) FROM t", "Unknown function: KURTOSIS"),
                List.of("SELECT STDDEV(age, 1) FROM t", "STDDEV takes 1 argument, not 2"),
                List.of("SELECT MOD(7)", "MOD takes 2 arguments, not 1"))) {
            final var error = failsWith(fixture.execute(pair.getFirst()), Kind.INVALID, pair.getLast());
            assertFalse(error.message().contains("Invalid argument"), pair.getFirst());
        }
    }

    @Test
    void testAFileWhoseLaterValueDoesNotFitFailsInPlainWords() throws IOException {
        final var path = directory.resolve("late.jsonl");
        Files.writeString(path, IntStream.range(0, 1100).mapToObj(id -> "{\"id\": " + id + "}")
                .collect(Collectors.joining("\n")) + "\n{\"id\": \"x\"}");
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
            switch (engine.execute("SELECT SUM(id) FROM '" + path.toAbsolutePath() + "'")) {
                case Ok<Table, ErrorDetails>(var value) -> fail("expected an error, got " + value.rows());
                case Err<Table, ErrorDetails>(var error) -> assertNull(problem("late.jsonl", error));
            }
        }
    }
}
