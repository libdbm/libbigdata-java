package com.libdbm.bigdata.sql;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * A filter above an anti join under a LEFT JOIN, from fuzz seed 104, where DuckDB 1.4.1 answers wrongly: without the
 * WHERE both engines give the six rows below, and {@code c2 IS NOT NULL} can only drop the two whose c2 is NULL;
 * DuckDB also drops the two whose c2 is 3. The data is the fuzz data in {@code sql/fuzz}.
 */
@Timeout(60)
class AntiJoinFilterTests {

    /**
     * Each row of {@code sql}'s answer, its values joined by {@code |}, sorted.
     */
    private static List<String> rows(final SQLEngine engine, final String sql) {
        return ok(engine.execute(sql)).rows().stream().map(row -> row.values().stream().map(String::valueOf)
                .collect(Collectors.joining("|"))).sorted().toList();
    }

    @Test
    void testISNOTNULLAboveAnAntiJoinKeepsEveryNonNullRow() throws URISyntaxException {
        final var data = Path.of(Objects.requireNonNull(AntiJoinFilterTests.class.getResource("fuzz/t0.parquet"))
                .toURI()).getParent();
        final var t0 = "'" + data.resolve("t0.parquet") + "'";
        final var t1 = "'" + data.resolve("t1.parquet") + "'";
        final var t2 = "'" + data.resolve("t2.parquet") + "'";
        final var sql = "SELECT x1.c1, x1.c2 FROM (SELECT COALESCE(x2.a, 100) AS c1, "
                + "LENGTH(CASE WHEN x2.g = TIMESTAMP '2023-12-31 23:59:59.5' AND "
                + "x2.e = -0.01 THEN 'abc ' ELSE x2.d END) AS c2 "
                + "FROM " + t0 + " AS x2 LEFT JOIN (SELECT CASE WHEN FALSE THEN "
                + "x5.a ELSE 10 END AS c1 FROM " + t2 + " AS x4 LEFT JOIN "
                + t1 + " AS x5 ON x4.b = x5.c AND x4.e = x5.e ANTI JOIN "
                + t1 + " AS x6 ON x5.d = x6.d) AS x3 ON x2.a = x3.c1) AS x1 "
                + "ANTI JOIN " + t1 + " AS x7 ON x1.c2 = x7.b AND x7.a >= x1.c1";
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
            assertEquals(List.of("100|null", "100|null", "2|0", "2|4", "4|3", "5|3"), rows(engine, sql));
            assertEquals(List.of("2|0", "2|4", "4|3", "5|3"), rows(engine, sql + " WHERE x1.c2 IS NOT NULL"));
        }
    }
}
