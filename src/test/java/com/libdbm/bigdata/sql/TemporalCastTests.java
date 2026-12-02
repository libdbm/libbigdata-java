package com.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import com.libdbm.bigdata.core.Kind;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static com.libdbm.bigdata.sql.Results.failsWith;

/**
 * A number or a boolean has no date, time or timestamp it means, so such a CAST is rejected before execution, as DuckDB
 * rejects it.
 */
class TemporalCastTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = JoinTests.correctness(EngineOptions.defaults());
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @ParameterizedTest
    @ValueSource(strings = {"SELECT CAST(20240102.0 AS DATE) AS d", "SELECT CAST(5 AS DATE) AS d",
            "SELECT CAST(id AS TIMESTAMP) AS d FROM t WHERE id > 100", "SELECT CAST(TRUE AS DATE) AS d",
            "SELECT CAST(1.5e0 AS TIME) AS d"})
    void testANumberOrABooleanHasNoDateOrTime(final String sql) {
        failsWith(engine.execute(sql), Kind.INVALID, "there is no conversion; a date or time is made from text or by "
                + "MAKE_DATE, MAKE_TIMESTAMP and TO_TIMESTAMP");
    }

    @Test
    void testTextAndNULLStillCastToDATE() {
        assertEquals(List.of(Arrays.asList(Instant.parse("2024-01-02T00:00:00Z"), null)),
                JoinTests.values(engine, "SELECT CAST('2024-01-02' AS DATE) AS a, CAST(NULL AS DATE) AS b"));
    }
}
