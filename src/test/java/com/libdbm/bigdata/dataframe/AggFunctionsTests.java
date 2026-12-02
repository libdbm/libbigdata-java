package com.libdbm.bigdata.dataframe;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame.Aggregate;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * {@code DataFrame.agg} calls any aggregate of one column in the SQL registry, answering as SQL does, and refuses one
 * that takes more than one argument with an error, without throwing; then tests of the names it takes.
 */
class AggFunctionsTests {

    private static final List<Map<String, Object>> ROWS = List.of(Map.of("k", 1L, "v", 2L), Map.of("k", 1L, "v", 4L),
            Map.of("k", 1L, "v", 9L), Map.of("k", 2L, "v", 5L));

    private SQLEngine engine;

    private static Table table() {
        return ok(Table.rows("t", ROWS));
    }

    /**
     * The frame of {@code function} over v grouped by k, ordered by k.
     */
    private static DataFrame frame(final String function) {
        return DataFrame.of(table()).groupBy(List.of("k")).agg(Aggregate.of("v", function)).orderBy("k");
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", table()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @ParameterizedTest(name = "agg {0} answers as SQL does")
    @ValueSource(strings = {"median", "stddev", "variance", "mode", "first"})
    void testAggAnswersAsSQLDoes(final String function) {
        final var frame = ok(frame(function).execute());
        final var sql = ok(engine.execute("SELECT k, " + function + "(v) AS v FROM t GROUP BY k ORDER BY k"));
        assertEquals(sql.rows(), frame.rows());
    }

    @ParameterizedTest(name = "agg {0}, which takes two arguments, is an error")
    @ValueSource(strings = {"quantile", "quantile_cont", "arg_max"})
    void testAggWhichTakesTwoArgumentsIsAnError(final String function) {
        failsWith(frame(function).execute(), Kind.INVALID, "takes 2 arguments");
    }

    // The names agg takes.

    @Test
    void testTheNamesAggTakes() {
        failsWith(frame("arg_max").execute(), Kind.INVALID, "Aggregation function arg_max takes 2 arguments, so agg, "
                + "which passes one column, cannot call it (use SQL)");
        failsWith(frame("kurtosis").execute(), Kind.INVALID, "Unsupported aggregation function: kurtosis");
        // A scalar function is no aggregate.
        failsWith(frame("upper").execute(), Kind.INVALID, "Unsupported aggregation function: upper");
        // mean is AVG; a name is read in any case; an aggregate of one or two arguments takes one.
        assertEquals(List.of(5.0, 5.0), ok(frame("mean").execute()).rows().stream().map(row -> row.get("v"))
                .toList());
        assertEquals(List.of(5.0, 5.0), ok(frame("AvG").execute()).rows().stream().map(row -> row.get("v"))
                .toList());
        assertEquals(List.of("2,4,9", "5"), ok(frame("string_agg").execute()).rows().stream()
                .map(row -> row.get("v")).toList());
    }

    @Test
    void testAnUnknownFunctionLeavesTheColumnsUnknownWithoutThrowing() {
        final var frame = frame("kurtosis");
        assertTrue(frame.columns().isEmpty());
        failsWith(frame.count(), Kind.INVALID, "Unsupported aggregation function: kurtosis");
        failsWith(frame.rows(), Kind.INVALID, "Unsupported aggregation function: kurtosis");
    }
}
