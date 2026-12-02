package org.libdbm.bigdata.format.iceberg.internal;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Which position delete files may name a kept data file, by their {@code file_path} bounds: Iceberg orders string
 * bounds by their UTF-8 bytes, which differs from Java's UTF-16 {@code String.compareTo} for a character above U+FFFF
 * against one from U+E000 to U+FFFF.
 */
class NamesTests {

    /**
     * The field id of a position delete file's {@code file_path} column.
     */
    private static final int PATH = 2147483546;

    /**
     * A position delete file whose {@code file_path} bounds are {@code low} and {@code high}.
     */
    private static Plan.DataFile delete(final String low, final String high) {
        return new Plan.DataFile(Plan.POSITION, "d.parquet", "PARQUET", Map.of(), 2, 100, null, null, null, null,
                Map.of(PATH, low.getBytes(StandardCharsets.UTF_8)), Map.of(PATH, high.getBytes(StandardCharsets.UTF_8)),
                null, null, null, null, null, null, null, null);
    }

    @Test
    void testBoundsAreComparedAsUTF8Bytes() {
        // In UTF-8 order U+FFFD comes before U+1F600; in UTF-16 order its surrogate D83D comes first, so by
        // UTF-16 order the bounds would look empty and the delete would never be applied.
        final var low = "a/\uFFFD";
        final var high = "a/\uD83D\uDE00";
        assertTrue(Planner.names(delete(low, high), Planner.paths(List.of(low))));
        assertTrue(Planner.names(delete(low, high), Planner.paths(List.of(high))));
        assertTrue(Planner.names(delete(low, high), Planner.paths(List.of("a/\uFFFF"))));
        assertFalse(Planner.names(delete(low, high), Planner.paths(List.of("a/b", "b/\uFFFD"))));
    }

    @Test
    void testAFileOutsideOrBetweenBoundsIsFoundAmongMany() {
        final var paths = List.of("data/0001.parquet", "data/0002.parquet", "data/0003.parquet");
        assertTrue(Planner.names(delete("data/0002.parquet", "data/0002.parquet"), Planner.paths(paths)));
        assertTrue(Planner.names(delete("data/00015", "data/00025"), Planner.paths(paths)));
        assertFalse(Planner.names(delete("data/0004.parquet", "data/0009.parquet"), Planner.paths(paths)));
    }
}
