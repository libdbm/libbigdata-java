package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A regular expression's work that consumes no character counts against the query's deadline, as the work that
 * consumes one does: a pattern of empty groups cannot run past its timeout holding the engine.
 */
@Tag("hostile")
@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class RegexBoundsTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().timeout(Duration.ofSeconds(1)).build()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * 1,200 empty groups repeated 40 times walk 100,000 instructions at each position without consuming a character;
     * the query ends at its 1 s deadline, and the engine is free for the next query at once.
     */
    @Test
    void testWorkThatConsumesNothingHonoursTheDeadline() {
        final var pattern = "(?:" + "()".repeat(1200) + "){40}x";
        final var rows = IntStream.range(0, 100).mapToObj(i -> "(" + i + ")").collect(Collectors.joining(", "));
        final var start = System.nanoTime();
        failsWith(engine.execute("SELECT count(*) AS n FROM (VALUES " + rows + ") t(i) WHERE "
                + "regexp_matches(repeat('a', 10000) || CAST(i AS VARCHAR), '" + pattern + "')"), Kind.TIMEOUT);
        final var timed = Duration.ofNanos(System.nanoTime() - start);
        assertTrue(timed.compareTo(Duration.ofSeconds(4)) < 0, "the query took " + timed);
        final var next = System.nanoTime();
        assertEquals(1, ok(engine.execute("SELECT 1 AS one")).size());
        final var waited = Duration.ofNanos(System.nanoTime() - next);
        assertTrue(waited.compareTo(Duration.ofSeconds(2)) < 0, "the next query waited " + waited);
    }
}
