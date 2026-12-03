package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.format.Bounded;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Crafted hostile Parquet files: each is read in a child JVM of {@link Bounded#HEAP}, so a reader that sizes a buffer
 * by a count the file declares runs out of memory there, and must give the expected outcome within the time bound
 * ({@link Bounded#MILLIS}). Tagged {@code hostile}. Each file is read through the other read path too, with the same
 * outcome, so neither path throws.
 */
@Tag("hostile")
class HostileTests {

    private static final String LIMIT = "limit Parquet result exceeds maxRows=10000000; pass "
            + "ScanOptions.builder().maxRows(null) to allow it, or read in batches (a reader's batches, "
            + "SQLEngine.stream) for bounded memory";

    private static final String CORRUPT = "corrupt Parquet row group lacks a required field (columns, "
            + "total_byte_size, num_rows)";

    @TempDir
    Path directory;

    private static Path hostile(final String name) {
        return Chunks.root().getParent().resolve("hostile").resolve(name);
    }

    // A Parquet file whose footer is row_groups holding size one-byte empty structs.
    private static Path footer(final Path file, final int size) throws IOException {
        final var footer = new byte[2 + 4 + size + 1];
        footer[0] = 0x49;
        footer[1] = (byte) 0xFC;
        var at = 2;
        for (var value = size;; value >>>= 7) {
            if ((value & ~0x7F) == 0) {
                footer[at++] = (byte) value;
                break;
            }
            footer[at++] = (byte) (value & 0x7F | 0x80);
        }
        final var length = at + size + 1;
        final var bytes = new byte[4 + length + 8];
        final var magic = "PAR1".getBytes(StandardCharsets.US_ASCII);
        System.arraycopy(magic, 0, bytes, 0, 4);
        System.arraycopy(footer, 0, bytes, 4, length);
        for (var i = 0; i < 4; i++) {
            bytes[4 + length + i] = (byte) (length >>> (8 * i));
        }
        System.arraycopy(magic, 0, bytes, 4 + length + 4, 4);
        return Files.write(file, bytes);
    }

    @Test
    @Timeout(60)
    void testDictBomb() {
        assertEquals("ok 10", Bounded.read("parquet-first", hostile("dict_bomb.parquet")));
    }

    /**
     * A whole read of the dictionary bomb copies no entry before it knows the column's size.
     */
    @Test
    @Timeout(60)
    void testADictionaryBombReadWholeIsUnsupported() {
        assertEquals("unsupported string column past 2 GiB",
                Bounded.read("parquet-read", hostile("dict_bomb.parquet")));
    }

    @Test
    @Timeout(60)
    void testNullBomb() {
        assertEquals("ok 10", Bounded.read("parquet-first", hostile("null_bomb.parquet")));
    }

    @Test
    @Timeout(60)
    void testNullBombWide() {
        assertEquals("ok 10", Bounded.read("parquet-first", hostile("null_bomb_wide.parquet")));
    }

    /**
     * A whole read of either null bomb is past the row cap, which it checks before decoding.
     */
    @Test
    @Timeout(60)
    void testANullBombReadWholeIsPastTheRowCap() {
        assertEquals(LIMIT, Bounded.read("parquet-read", hostile("null_bomb.parquet")));
        assertEquals(LIMIT, Bounded.read("parquet-read", hostile("null_bomb_wide.parquet")));
    }

    @Test
    @Timeout(60)
    void testNullBombMismatch() {
        final var corrupt = "corrupt Parquet column \"a\" pages hold more than the 10 values its metadata declares";
        assertEquals(corrupt, Bounded.read("parquet-read", hostile("null_bomb_mismatch.parquet")));
        assertEquals(corrupt, Bounded.read("parquet-first", hostile("null_bomb_mismatch.parquet")));
    }

    @Test
    @Timeout(60)
    void testStructBomb() {
        assertEquals("ok 10", Bounded.read("parquet-first", hostile("struct_bomb.parquet")));
    }

    /**
     * A whole read of the struct bomb is past the row cap.
     */
    @Test
    @Timeout(60)
    void testAStructBombReadWholeIsPastTheRowCap() {
        assertEquals(LIMIT, Bounded.read("parquet-read", hostile("struct_bomb.parquet")));
    }

    /**
     * A 16 MiB footer of empty row-group structs.
     */
    @Test
    @Timeout(120)
    void testFooter16() throws IOException {
        final var file = footer(directory.resolve("footer_16.parquet"), 16 << 20);
        assertEquals(CORRUPT, Bounded.read("parquet-read", file));
        assertEquals(CORRUPT, Bounded.read("parquet-first", file));
    }

    /**
     * A 100 MiB footer of empty row-group structs fails CORRUPT through both
     * paths in the small heap ({@code FooterTests} reads it whole in the test's own).
     */
    @Test
    @Timeout(120)
    void testAHundredMebibyteFooterIsCorruptOnBothPaths() throws IOException {
        final var file = footer(directory.resolve("footer_100.parquet"), 100 << 20);
        assertEquals(CORRUPT, Bounded.read("parquet-read", file));
        assertEquals(CORRUPT, Bounded.read("parquet-first", file));
    }
}
