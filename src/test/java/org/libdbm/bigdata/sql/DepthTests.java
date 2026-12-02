package org.libdbm.bigdata.sql;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.libdbm.bigdata.core.Kind;

import java.util.Collections;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.libdbm.bigdata.sql.Results.failsWith;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * Expression depth: a long chain within the limit plans and runs, and every statement's expressions count toward the
 * limit, with the compliance entry STR-008.
 */
@Timeout(60)
class DepthTests {

    @Test
    void testA4000TermANDChainPlansAndRuns() {
        try (var engine = JoinTests.correctness(EngineOptions.defaults())) {
            final var condition = IntStream.range(0, 4000).mapToObj(i -> "id <> " + (-i - 1))
                    .collect(Collectors.joining(" AND "));
            assertEquals(5L, ok(engine.execute("SELECT COUNT(*) AS n FROM t WHERE " + condition)).rows().getFirst()
                    .get("n"));
        }
    }

    /**
     * 600 joined tables plan and run in a fraction of a second (about 0.2 s; 4 s when each join's schema was computed
     * again on each call, walking the joins below it).
     */
    @Test
    @Timeout(value = 2, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void testSixHundredJoinedTablesPlan() {
        try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
            final var from = IntStream.range(0, 600).mapToObj(i -> "(VALUES (1)) t" + i + "(v" + i + ")")
                    .collect(Collectors.joining(", "));
            assertEquals(1L, ok(engine.execute("SELECT COUNT(*) AS n FROM " + from)).column(0).value(0));
        }
    }

    @Test
    void testMERGESETValuesCountTowardTheDepthLimit() {
        try (var engine = JoinTests.correctness(EngineOptions.builder().readOnly(false).external(true).build())) {
            final var chain = String.join(" + ", Collections.nCopies(5000, "1"));
            failsWith(engine.execute("MERGE INTO '/nonexistent/t' x USING (SELECT 1 AS id) s ON x.id = s.id "
                    + "WHEN MATCHED THEN UPDATE SET id = " + chain), Kind.INVALID, "nests deeper");
        }
    }

    // The compliance entry STR-008, 1,000 chained NOTs, is too deep.
    @Test
    void testAThousandChainedNOTsAreTooDeep() {
        try (var engine = JoinTests.correctness(EngineOptions.defaults())) {
            assertEquals("SQL Parse Error: SQL nesting too deep: 1000 levels", failsWith(engine.execute("SELECT "
                    + "NOT ".repeat(1000) + "TRUE"), Kind.INVALID).message());
            assertEquals(Boolean.TRUE, ok(engine.execute("SELECT " + "NOT ".repeat(256) + "TRUE")).rows().getFirst()
                    .get("expr"));
        }
    }
}
