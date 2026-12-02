package com.libdbm.bigdata.core;

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The common type of two types, {@code DataType.unify}.
 */
class DataTypeTests {

    @Test
    void testWidensNumbersIntegersThenDecimalThenFloat() {
        assertEquals(Optional.of(DataType.INT64), DataType.common(DataType.INT32, DataType.INT64));
        assertEquals(Optional.of(DataType.DECIMAL), DataType.common(DataType.INT64, DataType.DECIMAL));
        assertEquals(Optional.of(DataType.FLOAT64), DataType.common(DataType.DECIMAL, DataType.FLOAT64));
        assertEquals(Optional.of(DataType.FLOAT32), DataType.common(DataType.FLOAT32, DataType.INT8));
    }

    @Test
    void testJoinsDateWithTimestampAndNULLWithAnything() {
        assertEquals(Optional.of(DataType.TIMESTAMP), DataType.common(DataType.DATE, DataType.TIMESTAMP));
        assertEquals(Optional.of(DataType.STRING), DataType.common(DataType.NULL, DataType.STRING));
        assertEquals(Optional.of(DataType.INT32), DataType.common(DataType.INT32, DataType.NULL));
        assertEquals(Optional.of(DataType.STRING), DataType.common(DataType.STRING, DataType.STRING));
    }

    @Test
    void testHasNoCommonTypeForUnrelatedFamilies() {
        assertEquals(Optional.empty(), DataType.common(DataType.INT32, DataType.STRING));
        assertEquals(Optional.empty(), DataType.common(DataType.STRING, DataType.FLOAT64));
        assertEquals(Optional.empty(), DataType.common(DataType.BOOLEAN, DataType.INT32));
        assertEquals(Optional.empty(), DataType.common(DataType.DATE, DataType.STRING));
        assertEquals(Optional.empty(), DataType.common(DataType.TIME, DataType.DATE));
    }
}
