package com.libdbm.bigdata.core.internal;

import com.libdbm.bigdata.core.Kind;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link Roaring}: the portable round trip, iteration across word boundaries, membership and cardinality, the
 * serialized bytes against the reference bytes, run containers, and the refusal of allocation bombs,
 * duplicate buckets, every truncation and the other malformed forms as CORRUPT.
 */
@Timeout(value = 30, unit = TimeUnit.SECONDS)
class RoaringTests {

    private static Roaring of(final long... values) {
        final var bitmap = new Roaring();
        for (final var value : values) {
            bitmap.add(value);
        }
        return bitmap;
    }

    private static Set<Long> set(final Roaring bitmap) {
        return bitmap.values().boxed().collect(Collectors.toSet());
    }

    private static Set<Long> set(final long... values) {
        return LongStream.of(values).boxed().collect(Collectors.toSet());
    }

    private static void roundTrip(final long... values) {
        final var back = ok(Roaring.deserialize(of(values).serialize()));
        assertEquals(set(values), set(back));
        assertEquals(values.length, back.cardinality());
    }

    private static long[] range(final long from, final long to) {
        return LongStream.range(from, to).toArray();
    }

    private static long[] dense(final long probe) {
        return LongStream.concat(LongStream.of(probe), LongStream.range(1000, 5200)).toArray();
    }

    private static ByteBuffer buffer(final int size) {
        return ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
    }

    @Nested
    class PortableRoundTrip {

        @Test
        void testSparseArrayContainer() {
            roundTrip(0, 5, 7, 100, 65535);
        }

        @Test
        void testDenseBitmapContainerOver4096InOneContainer() {
            roundTrip(LongStream.range(0, 5000).map(i -> i * 2).toArray());
        }

        @Test
        void testMultiContainerSpans16BitKeys() {
            roundTrip(1, 70000, 140000, 1 << 20);
        }

        @Test
        void test64BitSpanningMultipleTreemapBuckets() {
            roundTrip(5, (1L << 32) + 7, (1L << 33) + 9);
        }

        @Test
        void testEmpty() {
            roundTrip();
        }
    }

    @Nested
    class WordBoundaryIteration {

        @Test
        void testBit63IteratesAs63Not62() {
            final var bitmap = of(dense(63));
            assertTrue(bitmap.contains(63));
            assertFalse(bitmap.contains(62));
            final var values = set(bitmap);
            assertTrue(values.contains(63L));
            assertFalse(values.contains(62L));
        }

        @Test
        void testEveryBitOfAFullWordIteratesExactlyOnce() {
            final var bitmap = of(LongStream.concat(LongStream.range(0, 64), LongStream.range(1000, 5200)).toArray());
            final var values = bitmap.values().boxed().toList();
            assertEquals(values.size(), new HashSet<>(values).size(), "no duplicates");
            assertEquals(LongStream.range(0, 64).boxed().toList(), values.stream().filter(v -> v < 64).toList());
            assertEquals(bitmap.cardinality(), values.size());
        }

        @Test
        void testValuesAgreesWithContainsAcrossWordBoundaries() {
            for (final var probe : List.of(0L, 62L, 63L, 64L, 127L, 128L)) {
                assertEquals(set(dense(probe)), set(of(dense(probe))), "probe " + probe);
            }
        }

        @Test
        void testABit63DeletionVectorSurvivesSerializeDeserialize() {
            final var values = dense(63);
            assertEquals(set(values), set(ok(Roaring.deserialize(of(values).serialize()))));
        }
    }

    @Nested
    class Bitmap {

        @Test
        void testMembershipMatchesAReferenceSetOverMixedInputs() {
            final var bitmap = new Roaring();
            final var reference = new HashSet<Long>();
            final var values = LongStream.concat(LongStream.concat(LongStream.of(0, 5, 100, 65535, 65536, 70000),
                    LongStream.range(200000, 210000)), LongStream.of(1L << 32, (1L << 32) + 7, (5L << 32) + 123456));
            values.forEach(v -> {
                bitmap.add(v);
                reference.add(v);
            });
            assertEquals(reference.size(), bitmap.cardinality());
            for (final var value : reference) {
                assertTrue(bitmap.contains(value), "missing " + value);
            }
            for (final var value : List.of(1L, 4L, 99L, 199999L, 210000L, 65537L, (1L << 32) + 1, 1L << 40)) {
                assertFalse(bitmap.contains(value), "false positive " + value);
            }
        }

        @Test
        void testAddingADuplicateDoesNotGrowLength() {
            final var bitmap = of(42, 42, 4242);
            assertEquals(2, bitmap.cardinality());
            assertTrue(bitmap.contains(42));
            assertFalse(bitmap.contains(43));
        }
    }

    @Nested
    class ThinCoverageAreas {

        @Test
        void testRoaringBitmapPromotesArrayToBitmapAcrossThe4096Boundary() {
            final var bitmap = of(LongStream.range(0, 5000).map(i -> i * 2).toArray());
            assertEquals(5000, bitmap.cardinality());
            for (final var probe : List.of(0L, 4095L * 2, 4096L * 2, 4999L * 2)) {
                assertTrue(bitmap.contains(probe), () -> "" + probe);
            }
            assertFalse(bitmap.contains(1));
            assertFalse(bitmap.contains(4096 * 2 + 1));
            final var back = ok(Roaring.deserialize(bitmap.serialize()));
            assertEquals(5000, back.cardinality());
            assertTrue(back.contains(4096 * 2));
            assertFalse(back.contains(1));
        }
    }

    @Nested
    class AllocationBombs {

        @Test
        void testAnImplausibleBucketCountThrowsInsteadOfAllocating() {
            final var payload = buffer(8).putLong(0xFFFFFFFFL).array();
            failsWith(Roaring.deserialize(payload), Kind.CORRUPT, "Roaring count 4294967295 exceeds the 0 bytes "
                    + "remaining");
        }

        @Test
        void testAnImplausibleContainerCountThrowsInsteadOfAllocating() {
            final var payload = buffer(20).putLong(1).putInt(0).putInt(Roaring.PLAIN).putInt(0xFFFFFFFF).array();
            failsWith(Roaring.deserialize(payload), Kind.CORRUPT, "Roaring count 4294967295 exceeds the 0 bytes "
                    + "remaining");
        }
    }

    @Nested
    class Cardinality {

        @Test
        void testARunContainerBombIsRejectedBeforeExpansion() {
            // 1 bucket, 1 run container declaring one run [0, +65535]: 65,536 values against a declared 10.
            final var bytes = buffer(27).putLong(1).putInt(0).putInt(Roaring.RUNS).put((byte) 1).putShort((short) 0)
                    .putShort((short) 0).putShort((short) 1).putShort((short) 0).putShort((short) 65535).array();
            failsWith(Roaring.deserialize(bytes, 0, bytes.length, 10), Kind.CORRUPT,
                    "Roaring bitmap decodes to more values than allowed (cardinality bomb); the declared descriptor "
                            + "count or the safe backstop was exceeded");
        }

        @Test
        void testADecodedCountDisagreeingWithTheDescriptorThrows() {
            final var valid = of(1, 2, 3).serialize();
            failsWith(Roaring.deserialize(valid, 0, valid.length, 99), Kind.CORRUPT,
                    "Roaring decoded 3 values but the descriptor declared 99");
            assertEquals(3, ok(Roaring.deserialize(valid, 0, valid.length, 3)).cardinality());
        }
    }

    @Nested
    class DuplicateBuckets {

        @Test
        void testTwoBucketsWithTheSameHighKeyThrow() {
            final var bytes = buffer(24).putLong(2).putInt(5).putInt(Roaring.PLAIN).putInt(0).putInt(5).array();
            failsWith(Roaring.deserialize(bytes), Kind.CORRUPT,
                    "Roaring bucket keys not strictly increasing (got 5 after 5)");
        }
    }

    @Nested
    class Added {

        private static String sha(final byte[] bytes) throws NoSuchAlgorithmException {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        }

        @Test
        void testTheSerializedBytes() throws NoSuchAlgorithmException {
            final var hex = HexFormat.of();
            assertEquals("0000000000000000", hex.formatHex(of().serialize()));
            assertEquals("0100000000000000000000003a3000000100000000000400100000000000050007006400ffff",
                    hex.formatHex(of(0, 5, 7, 100, 65535).serialize()));
            assertEquals("0100000000000000000000003a30000004000000000000000100000002000000100000002800"
                    + "00002a0000002c0000002e00000001007011e0220000",
                    hex.formatHex(of(1, 70000, 140000, 1 << 20).serialize()));
            assertEquals("0300000000000000000000003a3000000100000000000000100000000500010000003a30000001"
                    + "00000000000000100000000700020000003a3000000100000000000000100000000900",
                    hex.formatHex(of(5, (1L << 32) + 7, (1L << 33) + 9).serialize()));
            // A bitmap container, and an array and a bitmap container in one bucket beside a second bucket.
            assertEquals("aa0a3ced73f11d1cecb69434f28d1af62be941ca0f0c4669998e2f1addd11a38",
                    sha(of(LongStream.range(0, 5000).map(i -> i * 2).toArray()).serialize()));
            assertEquals("519785d24cf17eb93864515290673550f3dd4e3920e28a181e32dcb10f779b37",
                    sha(of(LongStream.concat(LongStream.concat(LongStream.of(3), LongStream.range(65536, 65536 + 4097)),
                            LongStream.of((1L << 32) + 1)).toArray()).serialize()));
        }

        @Test
        void testRunContainersAreRead() {
            // Fewer than 4 containers: no offset header. A run [10, +5] and an array container of 2 values.
            final var short4 = buffer(8 + 4 + 4 + 1 + 8 + 2 + 4 + 4).putLong(1).putInt(7)
                    .putInt(Roaring.RUNS | 1 << 16).put((byte) 1)
                    .putShort((short) 0).putShort((short) 5).putShort((short) 1).putShort((short) 1)
                    .putShort((short) 1).putShort((short) 10).putShort((short) 5)
                    .putShort((short) 3).putShort((short) 9).array();
            final var high = 7L << 32;
            assertEquals(set(high + 10, high + 11, high + 12, high + 13, high + 14, high + 15, high + 65539,
                    high + 65545), set(ok(Roaring.deserialize(short4))));
            // Four containers: the offset header is skipped. Runs in containers 0 and 3, arrays in 1 and 2.
            final var four = buffer(8 + 4 + 4 + 1 + 16 + 16 + 6 + 2 + 2 + 6).putLong(1).putInt(0)
                    .putInt(Roaring.RUNS | 3 << 16).put((byte) 0b1001)
                    .putShort((short) 0).putShort((short) 1).putShort((short) 1).putShort((short) 0)
                    .putShort((short) 2).putShort((short) 0).putShort((short) 3).putShort((short) 1)
                    .putInt(0).putInt(0).putInt(0).putInt(0)
                    .putShort((short) 1).putShort((short) 65534).putShort((short) 1)
                    .putShort((short) 4)
                    .putShort((short) 6)
                    .putShort((short) 1).putShort((short) 0).putShort((short) 0).array();
            assertEquals(set(65534, 65535, 65536 + 4, 2 * 65536 + 6, 3 * 65536),
                    set(ok(Roaring.deserialize(four, 0, four.length, 5))));
        }

        @Test
        void testATruncatedPayloadIsCorruptAtEachField() {
            final var valid = of(1, 2, 3).serialize();
            for (var length = 0; length < valid.length; length++) {
                failsWith(Roaring.deserialize(valid, 0, length, 3), Kind.CORRUPT);
                failsWith(Roaring.deserialize(Arrays.copyOf(valid, length)), Kind.CORRUPT);
            }
            failsWith(Roaring.deserialize(valid, 0, 7, 3), Kind.CORRUPT,
                    "Roaring bitmap truncated: 8 bytes needed at byte 0 of 7");
            failsWith(Roaring.deserialize(valid, 0, 15, 3), Kind.CORRUPT,
                    "Roaring count 1 exceeds the 7 bytes remaining");
            failsWith(Roaring.deserialize(valid, 0, 19, 3), Kind.CORRUPT,
                    "Roaring bitmap truncated: 4 bytes needed at byte 16 of 19");
            failsWith(Roaring.deserialize(valid, 0, 23, 3), Kind.CORRUPT,
                    "Roaring count 1 exceeds the 3 bytes remaining");
            failsWith(Roaring.deserialize(valid, 0, 32, 3), Kind.CORRUPT,
                    "Roaring bitmap truncated: 6 bytes needed at byte 28 of 32");
            // A run container's run count and its runs.
            final var runs = buffer(23).putLong(1).putInt(0).putInt(Roaring.RUNS).put((byte) 1).putShort((short) 0)
                    .putShort((short) 0).putShort((short) 1).array();
            failsWith(Roaring.deserialize(runs, 0, 21, 1), Kind.CORRUPT,
                    "Roaring bitmap truncated: 2 bytes needed at byte 21 of 21");
            failsWith(Roaring.deserialize(runs), Kind.CORRUPT,
                    "Roaring bitmap truncated: 4 bytes needed at byte 23 of 23");
            // A bitmap container's words.
            final var dense = of(range(0, 5000)).serialize();
            failsWith(Roaring.deserialize(dense, 0, dense.length - 1, 5000), Kind.CORRUPT,
                    "Roaring bitmap truncated: 8192 bytes needed at byte 28 of " + (dense.length - 1));
        }

        @Test
        void testAPayloadIsReadAtItsOffset() {
            final var valid = of(4, 1L << 40).serialize();
            final var padded = new byte[valid.length + 5];
            System.arraycopy(valid, 0, padded, 3, valid.length);
            assertEquals(set(4, 1L << 40), set(ok(Roaring.deserialize(padded, 3, valid.length, 2))));
        }

        @Test
        void testAnUnknownCookieIsCorrupt() {
            final var bytes = buffer(16).putLong(1).putInt(0).putInt(12345).array();
            failsWith(Roaring.deserialize(bytes), Kind.CORRUPT, "Unknown Roaring cookie: 12345");
        }

        @Test
        void testUnorderedBucketsAreCorrupt() {
            final var bytes = buffer(32).putLong(2).putInt(9).putInt(Roaring.PLAIN).putInt(0).putInt(3)
                    .putInt(Roaring.PLAIN).putInt(0).array();
            failsWith(Roaring.deserialize(bytes), Kind.CORRUPT,
                    "Roaring bucket keys not strictly increasing (got 3 after 9)");
        }

        @Test
        void testARunPastItsContainerIsCorrupt() {
            final var bytes = buffer(27).putLong(1).putInt(0).putInt(Roaring.RUNS).put((byte) 1).putShort((short) 0)
                    .putShort((short) 0).putShort((short) 1).putShort((short) 65000).putShort((short) 1000).array();
            failsWith(Roaring.deserialize(bytes), Kind.CORRUPT,
                    "Roaring run [65000,+1000] overflows its 16-bit container");
        }

        @Test
        void testAnArrayContainerPastItsBudgetIsCorrupt() {
            final var valid = of(1, 2, 3).serialize();
            failsWith(Roaring.deserialize(valid, 0, valid.length, 2), Kind.CORRUPT, "cardinality bomb");
            final var dense = of(range(0, 5000)).serialize();
            failsWith(Roaring.deserialize(dense, 0, dense.length, 4999), Kind.CORRUPT, "cardinality bomb");
        }

        @Test
        void testValuesAscendAsUnsigned() {
            final var values = new long[]{-1, 1L << 63, 1L << 40, 70000, 3, 0, 65536 * 5 + 2, (1L << 32) - 1};
            final var bitmap = of(values);
            final var expected = new TreeSet<Long>(Long::compareUnsigned);
            for (final var value : values) {
                expected.add(value);
            }
            assertEquals(List.copyOf(expected), bitmap.values().boxed().toList());
            assertTrue(bitmap.contains(-1));
            assertFalse(bitmap.contains(-2));
        }

        @Test
        void testEmptyAndCardinality() {
            final var bitmap = new Roaring();
            assertTrue(bitmap.isEmpty());
            assertEquals(0, bitmap.values().count());
            bitmap.add(9);
            assertFalse(bitmap.isEmpty());
            assertEquals(1, bitmap.cardinality());
            assertArrayEquals(new long[]{9}, bitmap.values().toArray());
        }
    }

    /**
     * {@link Roaring#sizeInBytes}, added for Iceberg's delete budget: each container kind's estimate.
     */
    @Nested
    class Size {

        @Test
        void testAnEmptyBitmapCostsItsSlots() {
            assertEquals(32 + 16 * 4, new Roaring().sizeInBytes());
        }

        @Test
        void testAnArrayContainerCostsTwoBytesPerSlot() {
            assertEquals(96 + 32 + 2 * 4, of(7).sizeInBytes());
            assertEquals(96 + 32 + 2 * 8, of(1, 2, 3, 4, 5).sizeInBytes());
        }

        @Test
        void testABitmapContainerCostsItsWords() {
            assertEquals(96 + 32 + 8 * 1_024, of(range(0, 4_097)).sizeInBytes());
            assertEquals(96 + 32 + 8 * 1_024, of(range(0, 65_536)).sizeInBytes());
        }

        @Test
        void testEachContainerAndSlotIsCounted() {
            final var bitmap = of(0, 1L << 16, 2L << 16, 3L << 16, 1L << 40);
            assertEquals(32 + 16 * 8 + 5 * (32 + 2 * 4), bitmap.sizeInBytes());
            assertEquals(96 + 32 + 2 * 4_096, of(range(0, 4_096)).sizeInBytes());
        }
    }

    // A bitmap container is charged the values it holds, not the count it
    // declares, and the windows of one bucket must rise.
    @Nested
    class DeclaredCounts {

        @Test
        void testABitmapContainerIsChargedItsValuesNotItsDeclaredCount() {
            final var data = buffer(8 + 4 + 4 + 4 + 4 + 4 + 8 * 1024).putLong(1).putInt(0).putInt(Roaring.PLAIN)
                    .putInt(1).putShort((short) 0).putShort((short) 4096).putInt(0);
            for (var w = 0; w < 1024; w++) {
                data.putLong(-1L);
            }
            final var bytes = data.array();
            failsWith(Roaring.deserialize(bytes, 0, bytes.length, 4097), Kind.CORRUPT,
                    "Roaring bitmap decodes to more values than allowed (cardinality bomb)");
        }

        @Test
        void testWindowsThatDoNotRiseAreCorrupt() {
            final var bytes = buffer(8 + 4 + 4 + 4 + 8 + 8 + 4).putLong(1).putInt(0).putInt(Roaring.PLAIN).putInt(2)
                    .putShort((short) 5).putShort((short) 0).putShort((short) 5).putShort((short) 0)
                    .putInt(0).putInt(0).putShort((short) 1).putShort((short) 2).array();
            failsWith(Roaring.deserialize(bytes), Kind.CORRUPT,
                    "Roaring container windows not strictly increasing (got 5 after 5)");
        }

        @Test
        void testADenseBitmapContainerRoundTrips() {
            final var dense = new Roaring();
            for (var v = 0L; v < 60_000; v += 3) {
                dense.add(v);
            }
            dense.add(70_000);
            final var back = ok(Roaring.deserialize(dense.serialize()));
            assertEquals(dense.cardinality(), back.cardinality());
            assertEquals(set(dense), set(back));
            assertTrue(back.contains(59_997) && !back.contains(59_998) && back.contains(70_000));
        }
    }
}
