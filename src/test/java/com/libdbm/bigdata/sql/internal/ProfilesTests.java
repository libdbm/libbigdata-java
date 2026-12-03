package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.FloatColumn;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A column's profile: its bounds and distinct count.
 */
class ProfilesTests {

    @Test
    void testANaNIsCountedButBoundsNothing() {
        final var column = ok(FloatColumn.of("x", DataType.FLOAT64, Arrays.asList(1.5, Double.NaN, -2.0, null)));
        final var profile = Profiles.of(column);
        assertEquals(-2.0, profile.low());
        assertEquals(1.5, profile.high());
        assertEquals(3, profile.distinct().orElseThrow());
    }
}
