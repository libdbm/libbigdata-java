package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Backoff;
import com.libdbm.bigdata.core.internal.Encodings;
import com.libdbm.bigdata.core.internal.Ids;
import com.libdbm.bigdata.core.internal.Limits;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the text encodings, UTF-8 validation and backoff.
 */
class HelpersTests {

    private static boolean valid(final int... values) {
        final var bytes = new byte[values.length];
        for (var i = 0; i < values.length; i++) {
            bytes[i] = (byte) values[i];
        }
        return Encodings.valid(bytes, 0, bytes.length);
    }

    @Test
    void testAnUnknownEncodingFailsLoud() {
        assertEquals(Kind.INVALID, Encodings.resolve("not-a-real-encoding").error().kind());
        assertEquals(Kind.INVALID, Encodings.resolve("bad name!").error().kind());
    }

    /**
     * Only the three supported encodings resolve, by their names and aliases, in any case; every other name the JDK
     * knows is INVALID.
     */
    @Test
    void testOnlyUTF8Latin1AndASCIIResolve() {
        assertEquals(StandardCharsets.UTF_8, Encodings.resolve("UTF-8").value());
        assertEquals(StandardCharsets.ISO_8859_1, Encodings.resolve("ISO-8859-1").value());
        assertEquals(StandardCharsets.ISO_8859_1, Encodings.resolve("l1").value());
        assertEquals(StandardCharsets.US_ASCII, Encodings.resolve("ascii").value());
        assertEquals(StandardCharsets.US_ASCII, Encodings.resolve("US-ASCII").value());
        for (final var name : List.of("utf-16", "UTF-16LE", "windows-1252", "utf8", "latin-1", " utf-8")) {
            assertEquals("Unknown character encoding: " + name, Encodings.resolve(name).error().message(), name);
        }
    }

    @Test
    void testResolveMapsNullAndKnownNames() {
        assertEquals(StandardCharsets.UTF_8, Encodings.resolve(null).value());
        assertEquals(StandardCharsets.UTF_8, Encodings.resolve("").value());
        assertEquals(StandardCharsets.UTF_8, Encodings.resolve("utf-8").value());
        assertEquals(StandardCharsets.ISO_8859_1, Encodings.resolve("latin1").value());
    }

    @Test
    void testValidUTF8AcceptsASCIIAndWellFormedSequences() {
        assertTrue(valid());
        assertTrue(Encodings.valid("plain".getBytes(StandardCharsets.US_ASCII), 0, 5));
        assertTrue(valid(0xc3, 0xa9));
        assertTrue(valid(0xe6, 0x97, 0xa5));
        assertTrue(valid(0xf0, 0x9f, 0x98, 0x80));
        assertTrue(valid(0xf4, 0x8f, 0xbf, 0xbf));
    }

    @Test
    void testValidUTF8RejectsWhatAStrictDecoderRejects() {
        assertFalse(valid(0xff));
        assertFalse(valid(0x80));
        assertFalse(valid(0xc3));
        assertFalse(valid(0xc3, 0x41));
        assertFalse(valid(0xc0, 0x80));
        assertFalse(valid(0xe0, 0x80, 0x80));
        assertFalse(valid(0xed, 0xa0, 0x80));
        assertFalse(valid(0xf4, 0x90, 0x80, 0x80));
    }

    @Test
    void testValidUTF8ChecksOnlyTheGivenRange() {
        final var bytes = new byte[]{(byte) 0xff, 0x41, 0x42, (byte) 0xff};
        assertTrue(Encodings.valid(bytes, 1, 3));
        assertFalse(Encodings.valid(bytes, 0, 3));
    }

    @Test
    void testBackoffAttemptZeroYieldsOneMillisecond() {
        final var random = new Random(1);
        for (var i = 0; i < 20; i++) {
            assertEquals(1, Backoff.delay(0, random).toMillis());
        }
    }

    @Test
    void testEveryBackoffDelayIsWithinTheCap() {
        final var random = new Random(2);
        for (var attempt = 0; attempt < 40; attempt++) {
            final var millis = Backoff.delay(attempt, random, 1, 256).toMillis();
            assertTrue(millis > 0 && millis <= 256, attempt + ": " + millis);
        }
    }

    @Test
    void testAHugeAttemptDoesNotOverflow() {
        final var millis = Backoff.delay(1_000_000, new Random(3), 1, 256).toMillis();
        assertTrue(millis >= 1 && millis <= 256);
    }

    @Test
    void testTheBackoffWindowGrowsWithTheAttemptUpToTheCap() {
        final var random = new Random(4);
        // Attempt 2 has a window of min(256, 4) = 4, so a delay in [1, 4].
        for (var i = 0; i < 50; i++) {
            final var millis = Backoff.delay(2, random, 1, 256).toMillis();
            assertTrue(millis >= 1 && millis <= 4);
        }
    }

    @Test
    void testIdsAreRandomLowercaseHexOfTheirShape() {
        assertTrue(Ids.token().matches("[0-9a-f]{12}"));
        assertTrue(Ids.token(5).matches("[0-9a-f]{5}"));
        assertTrue(Ids.uuid().matches("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"));
        final var seen = new HashSet<String>();
        for (var i = 0; i < 1000; i++) {
            assertTrue(seen.add(Ids.uuid()));
        }
        assertNotEquals(Ids.token(), Ids.token());
    }

    @Test
    void testMaterializationCaps() {
        assertTrue(Limits.enforce(10, 10, 10L, 20L, "t").ok());
        final var rows = Limits.enforce(11, 0, 10L, null, "Parquet result");
        assertEquals(Kind.LIMIT, rows.error().kind());
        assertEquals("Parquet result exceeds maxRows=10; pass ScanOptions.builder().maxRows(null) to allow it, or read "
                + "in batches (a reader's batches, SQLEngine.stream) for bounded memory", rows.error().message());
        // The overhead factor doubles the raw bytes at the comparison.
        assertEquals(Kind.LIMIT, Limits.enforce(0, 11, null, 20L, "t").error().kind());
        assertTrue(Limits.enforce(0, 10, null, 20L, "t").ok());
        assertTrue(Limits.enforce(Long.MAX_VALUE, Long.MAX_VALUE, null, null, "t").ok());
        assertEquals(5L, Limits.tighter(5L, 9L));
        assertEquals(9L, Limits.tighter(null, 9L));
        assertNull(Limits.tighter(null, null));
        assertEquals(10_000_000L, Limits.ROWS);
        assertEquals(1L << 30, Limits.BYTES);
    }
}
