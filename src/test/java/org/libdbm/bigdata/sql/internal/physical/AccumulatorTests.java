package org.libdbm.bigdata.sql.internal.physical;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.libdbm.bigdata.core.DataType;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.sql.internal.Deadline;
import org.libdbm.bigdata.sql.internal.expression.Builtin;
import org.libdbm.bigdata.sql.internal.expression.PhysicalAggregateExpression;
import org.libdbm.bigdata.sql.internal.expression.PhysicalColumnExpression;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.libdbm.bigdata.sql.Results.failsWith;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * The held aggregates check the deadline as their result sorts or loops over the values they hold, as
 * the engine's own sorts do. Each folds its values outside any deadline, so the fold never meets it first, and
 * then reads its result under one already past.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class AccumulatorTests {

    private static final int VALUES = 1 << 18;

    private static Deadline past() {
        final var past = new Deadline(Duration.ofMillis(1));
        LockSupport.parkNanos(Duration.ofMillis(20).toNanos());
        return past;
    }

    private static Accumulator accumulator(final String function, final DataType type,
                                           final List<PhysicalSort.Key> order) {
        final var argument = new PhysicalColumnExpression("x", type, null);
        final var aggregate = new PhysicalAggregateExpression(function, argument, false, null,
                Builtin.Signature.of(type), List.of(), order);
        return Accumulator.of(aggregate, new Accumulator.Budget(null, Long.MAX_VALUE));
    }

    @Test
    void testAMedianChecksTheDeadlineAsItSorts() {
        final var median = accumulator("MEDIAN", DataType.FLOAT64, List.of());
        for (var i = 0; i < VALUES; i++) {
            median.add((double) (i * 7919 % VALUES));
        }
        failsWith(past().run(median::result), Kind.TIMEOUT);
        assertEquals((VALUES - 1) / 2.0, ok(new Deadline(Duration.ofMinutes(1)).run(median::result)));
    }

    @Test
    void testAnOrderedStringAggChecksTheDeadlineAsItSorts() {
        final var key = new PhysicalSort.Key(new PhysicalColumnExpression("k", DataType.INT64, null), true, false);
        final var joined = accumulator("STRING_AGG", DataType.STRING, List.of(key));
        for (var i = 0; i < VALUES; i++) {
            final var k = i * 7919L % VALUES;
            joined.add(Long.toString(k), List.of(k));
        }
        failsWith(past().run(joined::result), Kind.TIMEOUT);
        final var text = (String) ok(new Deadline(Duration.ofMinutes(1)).run(joined::result));
        assertEquals("0,1,2,", text.substring(0, 6));
    }

    @Test
    void testAModeChecksTheDeadlineAsItCounts() {
        final var mode = accumulator("MODE", DataType.INT64, List.of());
        for (var i = 0; i < VALUES; i++) {
            mode.add((long) i);
        }
        mode.add(7L);
        failsWith(past().run(mode::result), Kind.TIMEOUT);
        assertEquals(7L, ok(new Deadline(Duration.ofMinutes(1)).run(mode::result)));
    }
}
