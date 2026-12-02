package org.libdbm.bigdata.core;

import org.junit.jupiter.api.Test;
import org.libdbm.bigdata.core.internal.Seeded;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * {@link Seeded} gives a reference generator's {@code Random(seed)} values. The expectations were printed by that
 * reference: for each seed, {@code nextInt} over the bounds {@link #BOUNDS} in turn on one generator, and three
 * {@code nextDouble} on a fresh one.
 */
class SeededTests {

    // Powers of two take the fast path; the others the rejection loop, up to the 2^32 limit.
    private static final List<Long> BOUNDS = List.of(10L, 6L, 5L, 1000L, 1L << 20, 3L, 0x7fffffffL, 1L << 32);

    private static List<Long> integers(final long seed) {
        final var random = new Seeded(seed);
        final var out = new ArrayList<Long>();
        for (final var bound : BOUNDS) {
            out.add(random.next(bound));
        }
        return out;
    }

    private static List<Double> doubles(final long seed) {
        final var random = new Seeded(seed);
        return List.of(random.uniform(), random.uniform(), random.uniform());
    }

    @Test
    void testIntegersAreReproducible() {
        assertEquals(List.of(5L, 5L, 4L, 499L, 191102L, 0L, 249241694L, 410351881L), integers(0));
        assertEquals(List.of(4L, 3L, 0L, 259L, 920499L, 0L, 1270779848L, 105046169L), integers(1));
        assertEquals(List.of(0L, 5L, 3L, 549L, 547474L, 2L, 837793515L, 327445271L), integers(7));
        assertEquals(List.of(7L, 0L, 4L, 885L, 364469L, 2L, 283265935L, 3505223485L), integers(42));
        assertEquals(List.of(1L, 2L, 1L, 5L, 171301L, 0L, 1887406674L, 1925559206L), integers(-1));
        assertEquals(List.of(8L, 4L, 4L, 658L, 340239L, 2L, 928808771L, 3183162828L), integers(-123456789));
        assertEquals(List.of(5L, 0L, 1L, 800L, 180384L, 2L, 1833037757L, 1629983297L), integers(9007199254740993L));
        assertEquals(List.of(9L, 3L, 1L, 347L, 658778L, 0L, 900376831L, 2140341382L), integers(Long.MAX_VALUE));
        assertEquals(List.of(5L, 2L, 0L, 249L, 619839L, 1L, 124620848L, 2352659588L), integers(Long.MIN_VALUE));
    }

    @Test
    void testDoublesAreReproducible() {
        assertEquals(List.of(0.8255140718871702, 0.8863148172405516, 0.424722653321134), doubles(0));
        assertEquals(List.of(0.11040538936331912, 0.7314634084349075, 0.4925330073374814), doubles(7));
        assertEquals(List.of(0.15092545597797424, 0.6041479725361217, 0.6616810157870647), doubles(42));
        assertEquals(List.of(0.9887401577322679, 0.24821568271504657, 0.9894449684289274), doubles(-123456789));
        assertEquals(List.of(0.912757035943585, 0.44315741607085635, 0.7123613341111475), doubles(Long.MIN_VALUE));
    }

    @Test
    void testABoundOutOfRangeIsAPrecondition() {
        final var random = new Seeded(1);
        assertThrows(IllegalArgumentException.class, () -> random.next(0));
        assertThrows(IllegalArgumentException.class, () -> random.next((1L << 32) + 1));
    }
}
