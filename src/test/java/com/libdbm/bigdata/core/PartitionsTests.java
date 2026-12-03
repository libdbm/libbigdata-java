package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Partitions;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.time.Instant;
import java.util.List;
import java.util.TimeZone;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the Hive path escaping and the reading of partition values.
 */
class PartitionsTests {

    @Test
    void testSpecialCharactersRoundTripThroughEscapeAndUnescape() {
        for (final var value : List.of("50%", "a b", "a/b", "a=b", "ünïcode", "x%2Fy", "\"q\"")) {
            assertEquals(value, Partitions.unescape(Partitions.escape(value)), value);
        }
    }

    @Test
    void testEscapingCoversPathMetacharactersNotPlainText() {
        assertEquals("50%25", Partitions.escape("50%"));
        assertEquals("a%2Fb", Partitions.escape("a/b"));
        assertEquals("a%3Db", Partitions.escape("a=b"));
        assertEquals("plain", Partitions.escape("plain"));
        assertEquals("a b", Partitions.escape("a b"));
        assertEquals("ünïcode", Partitions.escape("ünïcode"));
        assertEquals("%01%7F", Partitions.escape("\u0001\u007f"));
    }

    /**
     * A Hive value is percent-decoded as UTF-8; the dataset module's tests read such values through a Dataset.
     * Escapes that are not UTF-8 read one character a byte.
     */
    @Test
    void testAHiveValueIsPercentDecodedAsUTF8() {
        assertEquals("é", Partitions.unescape("%C3%A9"));
        assertEquals("ké😀", Partitions.unescape("k%C3%A9😀"));
        assertEquals("\u00e9", Partitions.unescape("%E9"));
        assertEquals("a=b", Partitions.unescape("a%3Db"));
    }

    @Test
    void testUnescapeToleratesMalformedSequences() {
        assertEquals("50%", Partitions.unescape("50%"));
        assertEquals("a%zz", Partitions.unescape("a%zz"));
        assertEquals("trailing%2", Partitions.unescape("trailing%2"));
    }

    @Test
    void testEncodeEscapesAndNullKeepsTheHiveMarker() {
        assertEquals("50%25", Partitions.encode("50%"));
        assertEquals(Partitions.HIVE, Partitions.encode(null));
        assertEquals("__HIVE_DEFAULT_PARTITION__", Partitions.HIVE);
    }

    @Test
    void testADatePartitionIsItsCalendarDay() {
        assertEquals("2024-01-01", Partitions.value(Instant.parse("2024-01-01T00:00:00Z"), DataType.DATE, 0));
        assertEquals("2024-01-01", Partitions.value(Instant.parse("2024-01-01T23:59:00Z"), DataType.DATE, 0));
    }

    @Test
    void testTimestampsUseTheISOForm() {
        assertEquals("2024-01-15T10:30:00.000Z",
                Partitions.value(Instant.parse("2024-01-15T10:30:00Z"), DataType.TIMESTAMP, 0));
        assertEquals("2024-01-15T10:30:00.123456Z",
                Partitions.value(Instant.parse("2024-01-15T10:30:00.123456Z"), DataType.TIMESTAMP, 0));
        assertEquals(Instant.parse("2024-01-15T10:30:00Z"),
                Partitions.decode("2024-01-15T10:30:00.000Z", DataType.TIMESTAMP, 0, "t").value());
    }

    @Test
    void testAnUnzonedTimestampIsReadAtUTC() {
        // An unzoned timestamp is read at UTC, in any host zone.
        final var zone = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"));
        try {
            assertEquals(Instant.parse("2024-01-15T10:30:00Z"), Partitions.decode("2024-01-15 10:30:00",
                    DataType.TIMESTAMP, 0, "t").value());
        } finally {
            TimeZone.setDefault(zone);
        }
    }

    @Test
    void testBinaryAndDecimalPartitionsRoundTripAndPathsUseTheirText() {
        final var bytes = new byte[]{1, 2, (byte) 255};
        final var binary = Partitions.value(bytes, DataType.BINARY, 0);
        assertEquals("\\u0001\\u0002\\u00ff", binary);
        assertArrayEquals(bytes, (byte[]) Partitions.decode(binary, DataType.BINARY, 0, null).value());
        assertEquals(Kind.CORRUPT, Partitions.decode("\\u00zz", DataType.BINARY, 0, null).error().kind());
        assertEquals("1.50", Partitions.encode(BigInteger.valueOf(150), DataType.DECIMAL, 2));
        assertEquals("2024-01-01", Partitions.encode(Instant.parse("2024-01-01T00:00:00Z"), DataType.DATE, 0));
    }

    @Test
    void testDecodeReadsEachDeclaredTypeAndNullFromTheEmptyString() {
        assertEquals(5L, Partitions.decode("5", DataType.INT64, 0, null).value());
        assertEquals(1.5, Partitions.decode("1.5", DataType.FLOAT64, 0, null).value());
        assertEquals(true, Partitions.decode("true", DataType.BOOLEAN, 0, null).value());
        assertEquals(false, Partitions.decode("false", DataType.BOOLEAN, 0, null).value());
        assertEquals(Instant.parse("2024-01-15T00:00:00Z"), Partitions.decode("2024-01-15", DataType.DATE, 0, null)
                .value());
        assertEquals(BigInteger.valueOf(12345), Partitions.decode("123.45", DataType.DECIMAL, 2, null).value());
        assertEquals("x", Partitions.decode("x", DataType.STRING, 0, null).value());
        assertNull(Partitions.decode("", DataType.INT64, 0, null).value());
        assertNull(Partitions.decode(null, DataType.INT64, 0, null).value());
    }

    @Test
    void testMalformedValuesFailNamingColumnTypeAndValue() {
        final var cases = List.of(List.<Object>of("12x", DataType.INT64), List.<Object>of("1.2.3", DataType.FLOAT64),
                List.<Object>of("tru", DataType.BOOLEAN), List.<Object>of("TRUE", DataType.BOOLEAN),
                List.<Object>of("not-a-date", DataType.DATE), List.<Object>of("later", DataType.TIMESTAMP));
        for (final var item : cases) {
            final var raw = (String) item.getFirst();
            final var type = (DataType) item.get(1);
            final var error = Partitions.decode(raw, type, 0, "c").error();
            assertEquals(Kind.CORRUPT, error.kind(), raw);
            assertEquals("Malformed partition value \"" + raw + "\" for column \"c\" (declared type " + type + ")",
                    error.message());
        }
    }

    @Test
    void testATypeDecodeDoesNotReadIsUnsupportedNamingTheType() {
        for (final var type : List.of(DataType.INTERVAL, DataType.TIME, DataType.LIST, DataType.MAP,
                DataType.STRUCT)) {
            final var error = Partitions.decode("1 day", type, 0, "c").error();
            assertEquals(Kind.UNSUPPORTED, error.kind(), type.toString());
            assertEquals("A partition value of type " + type + " cannot be read (column \"c\")", error.message());
        }
        assertEquals("A partition value of type interval cannot be read",
                Partitions.decode("1 day", DataType.INTERVAL, 0, null).error().message());
        assertNull(Partitions.decode("", DataType.INTERVAL, 0, "c").value());
    }

    /**
     * In a path, a null, the Hive marker and {@code "null"} are NULL; in a {@code partitionValues} map only a null or
     * the empty string is NULL.
     */
    @Test
    void testNullMarkersForPathsAndValues() {
        assertTrue(Partitions.isNullPath(null));
        assertTrue(Partitions.isNullPath(Partitions.HIVE));
        assertTrue(Partitions.isNullPath("null"));
        assertFalse(Partitions.isNullPath(""));
        assertTrue(Partitions.isNullValue(null));
        assertTrue(Partitions.isNullValue(""));
        assertFalse(Partitions.isNullValue(Partitions.HIVE));
        assertFalse(Partitions.isNullValue("null"));
        assertEquals("", Partitions.value(null, DataType.STRING, 0));
    }
}
