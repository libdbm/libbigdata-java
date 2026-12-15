package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A view or CTE read more than once is held with only the columns its references read, or planned again at each
 * reference when it only projects or filters one table.
 */
class SharedColumnsTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        // Spilling off, so a held result is within the materialization caps, which show the columns it holds.
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).threshold(0).maxMaterializedBytes(2L << 20)
                .build()));
        // A wide table: a key, a value and a long text column no query reads.
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 4000; i++) {
            rows.add(Map.of("k", (long) i, "v", (long) (i % 10), "pad", "x".repeat(1000)));
        }
        ok(engine.register("w", ok(Table.rows("w", rows))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Object count(final String sql) {
        return ok(engine.execute(sql)).rows().getFirst().get("n");
    }

    @Test
    void testAViewReadTwiceHoldsOnlyTheColumnsRead() {
        ok(engine.execute("CREATE VIEW wide AS SELECT * FROM w"));
        assertEquals(400L, count("SELECT COUNT(*) AS n FROM wide a JOIN wide b ON a.k = b.k WHERE a.v = 3"));
    }

    @Test
    void testACTEReadTwiceHoldsOnlyTheColumnsRead() {
        assertEquals(2000L, count("WITH c AS (SELECT * FROM w) SELECT COUNT(*) AS n FROM c a, c b WHERE a.k = b.k "
                + "AND b.v < 5"));
    }

    @Test
    void testAColumnReadThroughANestedSharedDefinitionIsKept() {
        assertEquals(400L, count("WITH c AS (SELECT * FROM w), d AS (SELECT k, v FROM c WHERE v = 1) "
                + "SELECT COUNT(*) AS n FROM d x JOIN d y ON x.k = y.k JOIN c z ON z.k = x.k"));
    }

    // A CTE with other work (ORDER BY) is held, with only the columns read, so the wide one fits the 2 MiB cap.
    @Test
    void testAHeldCTEOfOtherWorkHoldsOnlyTheColumnsRead() {
        assertEquals(400L, count("WITH c AS (SELECT * FROM w ORDER BY k) SELECT COUNT(*) AS n FROM c a JOIN c b "
                + "ON a.k = b.k WHERE a.v = 3"));
        assertEquals(4000L, count("WITH c AS (SELECT * FROM w ORDER BY k LIMIT 4000) SELECT COUNT(*) AS n FROM c a "
                + "JOIN c b ON a.k = b.k"));
        assertEquals(4000L, count("WITH c AS (SELECT DISTINCT k, v, pad FROM w) SELECT COUNT(*) AS n FROM c a "
                + "JOIN c b ON a.k = b.k"));
        // A reader of pad holds it, past the cap.
        failsWith(engine.execute("WITH c AS (SELECT * FROM w ORDER BY k) SELECT COUNT(*) AS n, MAX(a.pad) AS p "
                + "FROM c a JOIN c b ON a.k = b.k"), Kind.LIMIT, "The result of c, read more than once,");
    }
}
