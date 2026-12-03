package com.libdbm.bigdata.core.internal;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A sketch counts a number by its value, whatever its boxed type.
 */
class SketchTests {

    @Test
    void testANumberCountsOnceWhateverItsType() {
        final var sketch = new Sketch();
        for (final var value : List.<Object>of(2L, 2, (short) 2, (byte) 2, 2.0, 2.0f, 2.5, 2.5f)) {
            sketch.add(value);
        }
        assertEquals(2, sketch.estimate());
    }
}
