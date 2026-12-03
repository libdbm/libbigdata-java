package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.encoding.RLE;
import com.libdbm.bigdata.format.parquet.internal.encoding.Runs;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Flat Parquet pages are decoded a window at a time, so the RLE/bit-packed
 * stream resumes inside a run and agrees with the whole-run decoder, and a column read in batches gives what a whole
 * read gives. The crafted pages of 2^27 NULLs are read in
 * {@link HostileTests}.
 */
class WindowsTests {

    @Test
    void testBatchedReadsMatchAWholeRead() {
        final var local = new LocalStorage();
        for (final var name : List.of("dictionary_fallback.parquet", "dotted_names.parquet")) {
            final var location = Chunks.fixture(name);
            final var whole = ok(new ParquetReader(ParquetOptions.defaults()).read(local, location,
                    ScanOptions.defaults())).rows();
            for (final var size : List.of(1, 3, 1000, 1025, 4096)) {
                final var rows = new ArrayList<Map<String, Object>>();
                try (var batches = new ParquetReader(ParquetOptions.defaults()).batches(local, location, size,
                        ScanOptions.defaults())) {
                    batches.forEach(batch -> rows.addAll(ok(batch).rows()));
                }
                assertEquals(whole, rows, name + " at " + size);
            }
        }
    }

    @Nested
    class RleStream {

        private final Random random = new Random(172);

        /**
         * Long runs (RLE) and noise (bit-packed) both, about 3,000 values of {@code width} bits.
         */
        private int[] values(final int width) {
            final var out = new ArrayList<Integer>();
            while (out.size() < 3000) {
                final var value = width == 0 ? 0 : random.nextInt(1 << Math.min(width, 20));
                final var run = random.nextBoolean() ? random.nextInt(300) + 1 : 1;
                for (var i = 0; i < run; i++) {
                    out.add(value);
                }
            }
            return out.stream().mapToInt(Integer::intValue).toArray();
        }

        @ParameterizedTest
        @ValueSource(ints = {0, 1, 3, 8, 13, 20, 32})
        void testWidthReadInRandomWindows(final int width) {
            final var source = values(width);
            final var encoded = RLE.encode(source, width);
            final var whole = new int[source.length];
            assertEquals(source.length, RLE.decode(encoded, 0, encoded.length, width, source.length, whole));
            final var stream = new Runs(encoded, 0, encoded.length, width);
            final var windowed = new int[source.length];
            var at = 0;
            while (at < source.length) {
                final var size = Math.min(random.nextInt(97) + 1, source.length - at);
                final var read = stream.read(windowed, at, size);
                assertEquals(size, read);
                at += read;
            }
            assertArrayEquals(whole, windowed);
        }

        @Test
        void testARunPastItsBoundFailsWhenItsHeaderIsRead() {
            // One RLE run of 1000 zeros, bound 10.
            final var encoded = RLE.encode(new int[1000], 1);
            final var stream = new Runs(encoded, 0, encoded.length, 1, 10);
            failsWith(Malformed.capture(() -> stream.read(new int[5], 0, 5)), Kind.CORRUPT,
                    "RLE run length 1000 exceeds page value bound 10");
        }

        @Test
        void testTheEndOfTheDataEndsAReadEarly() {
            final var ones = new int[16];
            Arrays.fill(ones, 1);
            final var encoded = RLE.encode(ones, 1);
            final var stream = new Runs(encoded, 0, encoded.length, 1);
            final var into = new int[40];
            assertEquals(16, stream.read(into, 0, 40));
            assertEquals(0, stream.read(into, 0, 4));
        }

        /**
         * A tally reads past values as a read does, counting those it matches, and a bad width is CORRUPT.
         */
        @Test
        void testATallyCountsTheValuesItReadsPast() {
            final var source = values(3);
            final var encoded = RLE.encode(source, 3);
            final var stream = new Runs(encoded, 0, encoded.length, 3);
            var expected = 0;
            for (var i = 0; i < 1000; i++) {
                expected += source[i] == source[0] ? 1 : 0;
            }
            assertEquals(expected, stream.tally(1000, source[0]));
            final var rest = new int[source.length - 1000];
            assertEquals(rest.length, stream.read(rest, 0, rest.length));
            assertEquals(source[1000], rest[0]);
            assertThrows(Malformed.class, () -> new Runs(encoded, 0, encoded.length, 33));
        }
    }
}
