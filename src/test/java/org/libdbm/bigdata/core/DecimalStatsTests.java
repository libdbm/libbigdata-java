package org.libdbm.bigdata.core;

import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * The statistics of a decimal column held as {@code long}s divide by a power of ten where that is exact
 * and give the same bits as the text path a boxed decimal column takes.
 */
class DecimalStatsTests {

    @Test
    void testAPrimitiveDecimalsStatisticsAreTheBoxedColumns() {
        final var random = new Random(19);
        for (var scale = 0; scale <= 18; scale++) {
            final var values = new ArrayList<BigInteger>();
            for (var i = 0; i < 200; i++) {
                final var magnitude = random.nextBoolean() ? random.nextLong(1L << 53)
                        : random.nextLong(999_999_999_999_999_999L);
                values.add(BigInteger.valueOf(random.nextBoolean() ? magnitude : -magnitude));
            }
            final var field = Field.decimal("m", 18, scale);
            final var schema = new Schema(List.of(field));
            final var rows = values.stream().map(value -> Map.<String, Object>of("m", value)).toList();
            final var primitive = ok(Table.rows("t", rows, schema));
            final var boxed = ok(Table.of("t", List.of(ok(ListColumn.of("m", DataType.DECIMAL,
                    new ArrayList<Object>(values), false))), schema));
            assertEquals(boxed.stats(), primitive.stats(), "scale " + scale);
        }
    }
}
