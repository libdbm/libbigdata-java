package com.libdbm.bigdata.format.parquet.internal.reader;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.internal.thrift.BloomHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactWriter;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompressionCodec;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.storage.Input;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A bloom filter and a page index are read within their caps, whatever length the
 * file's metadata states. The input is a 2 GiB file that holds a filter's bytes at one offset and refuses any read of
 * more than 1 MiB, recording the largest read asked of it.
 */
class CapsTests {

    /**
     * A chunk's metadata naming a bloom filter of {@code length} stated bytes at {@code offset}.
     */
    private static ColumnMetaData filtered(final long offset, final int length) {
        return new ColumnMetaData(ParquetType.INT64, List.of(), List.of("x"), CompressionCodec.UNCOMPRESSED, 0, 0, 0,
                null, 0L, null, null, null, null, offset, length);
    }

    @Test
    void testABloomFilterOfAHugeStatedLengthIsReadWithinItsCap() {
        // A 1,024-byte filter whose metadata states a length of 1 GiB.
        final var writer = new CompactWriter();
        new BloomHeader(1024, true).write(writer);
        final var header = writer.bytes();
        final var bytes = Arrays.copyOf(header, header.length + 1024);
        final var input = new Huge(1000, bytes);
        assertNotNull(Blooms.load(input, filtered(1000, 1 << 30)));
        assertTrue(input.largest <= 1024, "largest read: " + input.largest);
    }

    @Test
    void testABloomFilterPastItsCapIsNotRead() {
        // The header states 32 MiB, past the 16 MiB cap: no filter, and only the header read.
        final var writer = new CompactWriter();
        new BloomHeader(32 << 20, true).write(writer);
        final var input = new Huge(1000, writer.bytes());
        assertNull(Blooms.load(input, filtered(1000, 1 << 30)));
        assertTrue(input.largest <= 64, "largest read: " + input.largest);
    }

    @Test
    void testAPageIndexPastThePageCapIsNotRead() {
        final var input = new Huge(0, new byte[0]);
        final var cap = ParquetOptions.defaults().page();
        assertNull(Reader.bounded(input, 1000, 1 << 30, cap));
        assertEquals(0, input.largest);
        assertEquals(64, Reader.bounded(input, 1000, 64, cap).length);
    }

    /**
     * A 2 GiB file whose bytes at {@code at} are {@code held}, zero elsewhere, every read's size recorded.
     */
    private static final class Huge implements Input {

        private final long at;
        private final byte[] held;
        private long largest;

        Huge(final long at, final byte[] held) {
            this.at = at;
            this.held = held;
        }

        @Override
        public long length() {
            return 2L << 30;
        }

        @Override
        public Result<byte[], ErrorDetails> read(final long offset, final int count) {
            largest = Math.max(largest, count);
            if (count > 1 << 20) {
                return Result.fail(Kind.LIMIT, "a read of " + count + " bytes");
            }
            final var out = new byte[count];
            for (var i = 0; i < count; i++) {
                final var position = offset + i - at;
                out[i] = position >= 0 && position < held.length ? held[(int) position] : 0;
            }
            return Result.ok(out);
        }

        @Override
        public Stream<Result<byte[], ErrorDetails>> stream(final long offset) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
        }
    }
}
