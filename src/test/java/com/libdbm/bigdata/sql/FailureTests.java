package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.err;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * Every failure is an Err, from {@link SQLEngine#execute} and from {@link SQLEngine#stream} alike. A kernel returns
 * an integer overflow as an Err, so no exception arises.
 */
class FailureTests {

    private SQLEngine engine;

    private static Table ints(final String name, final long... values) {
        return ok(Table.of(name, List.of(ok(IntegerColumn.of("n", DataType.INT64, LongStream.of(values).boxed()
                .toList(), false))), new Schema(List.of(Field.of("n", DataType.INT64, false)))));
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().threshold(0).build()));
        ok(engine.register("t", ints("t", 1, 2)));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * {@code sql} fails with {@code kind} from execute, and as the last element of its stream.
     */
    private void fails(final String sql, final Kind kind) {
        failsWith(engine.execute(sql), kind);
        try (var batches = engine.stream(sql)) {
            failsWith(batches.reduce((first, second) -> second).orElseThrow(), kind);
        }
    }

    @Test
    void testKindInvalidSELECNFROMT() {
        fails("SELEC n FROM t", Kind.INVALID);
    }

    @Test
    void testKindDeniedSELECTStarFROMEtcHosts() {
        fails("SELECT * FROM '/etc/hosts'", Kind.DENIED);
    }

    @Test
    void testKindMissingSELECTStarFROMNowhere() {
        fails("SELECT * FROM nowhere", Kind.MISSING);
    }

    @Test
    void testKindInvalidSELECT9223372036854775807PlusNFROMT() {
        fails("SELECT 9223372036854775807 + n FROM t", Kind.INVALID);
    }

    @Test
    void testKindUnsupportedSELECTStarFROMTLATERALSELECTTNXUNIONALLSELECT1S() {
        fails("SELECT * FROM t, LATERAL (SELECT t.n x UNION ALL SELECT 1) s", Kind.UNSUPPORTED);
    }

    /**
     * A failure found as a batch is read (a pattern a row holds, compiled then) keeps its kind and text, from execute
     * and as the stream's last element.
     */
    @Test
    void testAFailureReadingABatchKeepsItsText() {
        ok(engine.register("p", ok(Table.rows("p", List.of(Map.of("s", "a", "r", "("))))));
        final var sql = "SELECT REGEXP_MATCHES(s, r) AS m FROM p";
        final var executed = err(engine.execute(sql));
        assertEquals(Kind.INVALID, executed.kind());
        assertFalse(executed.message().startsWith("internal error"), executed.message());
        try (var batches = engine.stream(sql)) {
            assertEquals(executed, err(batches.reduce((first, second) -> second).orElseThrow()));
        }
    }

    @Test
    void testAResultOverMaxRowsIsALimit() {
        failsWith(engine.execute("SELECT n FROM t", ScanOptions.builder().maxRows(1L).build()), Kind.LIMIT);
    }

    @Test
    @Timeout(10)
    void testAQueryPastItsDeadlineIsATimeout() {
        // Counted, without the join's output cap: a fast enough product of 10^9 rows reaches that cap, or the result's,
        // inside the deadline.
        try (var unbounded = ok(SQLEngine.open(EngineOptions.builder().threshold(0).unbounded(true).build()))) {
            ok(unbounded.register("a", ints("a", LongStream.range(0, 1000).toArray())));
            failsWith(unbounded.execute("SELECT COUNT(*) AS c FROM a x, a y, a z", ScanOptions.defaults(),
                    Duration.ofMillis(50)), Kind.TIMEOUT);
        }
    }
}
