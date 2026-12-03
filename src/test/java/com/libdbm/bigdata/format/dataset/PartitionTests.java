package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.dataset.internal.Hive;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.libdbm.bigdata.format.dataset.DiscoveryTests.LOCAL;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.READER;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.ids;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.parquet;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.read;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.values;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Hive partitions: partition columns exposed from every file, null partitions, {@code key=value} directories above
 * the root, one type for a key across files, a key winning over a file column, an empty value, percent-decoding,
 * the type a value infers, and a partition field's type in every file.
 */
class PartitionTests {

    /**
     * One row of {@code v} = {@code value}, an int64.
     */
    static Table one(final long value) {
        return ok(Table.rows("t", List.of(Map.of("v", value))));
    }

    /**
     * The map of {@code key} to {@code value} over {@code table}'s rows.
     */
    static Map<Object, Object> by(final Table table, final String key, final String value) {
        final var out = new HashMap<Object, Object>();
        for (final var row : table.rows()) {
            out.put(row.get(key), row.get(value));
        }
        return out;
    }

    /**
     * The Dataset read; the decoding itself is {@code core.PartitionsTests}'.
     */
    @Test
    void testAHiveValueIsPercentDecodedAsUTF8(@TempDir final Path directory) {
        parquet(directory.resolve("d/k=%C3%A9/f.parquet"), one(1));
        assertEquals(List.of("é"), values(read(directory.resolve("d")), "k"));
    }

    /**
     * Every file's partition field is its key's type over every listed file, NULL only for a key with no value
     * anywhere, so a read whose filter keeps only the null partition has the type of the unfiltered read. An integer
     * past 64 bits is a number, and one past the double range text.
     */
    @Test
    void testAPartitionFieldHasItsKeysTypeInEveryFile() {
        final var root = Location.file("/d");
        final var hive = Hive.of(root, List.of(ok(root.child("part=5/n=__HIVE_DEFAULT_PARTITION__/f.parquet")),
                ok(root.child("part=__HIVE_DEFAULT_PARTITION__/n=null/g.parquet")),
                ok(root.child("big=9223372036854775808/h.parquet")), ok(root.child("huge=1e400/i.parquet"))));
        assertEquals(List.of(Field.of("part", DataType.INT64), Field.of("n", DataType.NULL)), hive.fields(1));
        assertEquals(List.of(Field.of("big", DataType.FLOAT64)), hive.fields(2));
        assertEquals(List.of(Field.of("huge", DataType.STRING)), hive.fields(3));
        final var table = ok(hive.columns(Table.empty("t", new Schema(List.of())), 1));
        assertEquals(List.of(Field.of("part", DataType.INT64), Field.of("n", DataType.NULL)),
                table.schema().fields());
    }

    @Nested
    class PartitionedDataset {

        @TempDir
        Path directory;

        @BeforeEach
        void setup() {
            parquet(directory.resolve("year=2024/month=01/part.parquet"), ids(0, 1, 2, 3, 4));
            parquet(directory.resolve("year=2024/month=02/part.parquet"), ids(5, 6, 7, 8, 9));
            parquet(directory.resolve("year=2023/month=01/part.parquet"), ids(10, 11, 12, 13, 14));
        }

        @Test
        void testReadsEveryFileAndExposesHivePartitionColumns() {
            final var table = read(directory);
            assertEquals(15, table.size());
            assertTrue(table.schema().names().containsAll(List.of("id", "v", "year", "month")));
            // A canonical integer is BIGINT, and 01, with its leading zero, stays text, as DuckDB has it.
            assertEquals(Set.of(2024L, 2023L), new HashSet<>(values(table, "year")));
            assertEquals(Set.of("01", "02"), new HashSet<>(values(table, "month")));
        }
    }

    @Nested
    class NullHivePartitions {

        @TempDir
        Path directory;

        private void write(final String part, final long value) {
            parquet(directory.resolve("part=" + part + "/f.parquet"), one(value));
        }

        private Map<Object, Object> parts() {
            return by(read(directory), "v", "part");
        }

        private Map<Object, Object> streamed() {
            final var out = new HashMap<Object, Object>();
            StreamingTests.batches(directory, Scan.BATCH).forEach(batch -> out.putAll(by(batch, "v", "part")));
            return out;
        }

        @Test
        void testANullPartitionReadsAlongsideAValuedOne() {
            write("5", 1);
            write("__HIVE_DEFAULT_PARTITION__", 2);
            final var expected = new HashMap<Object, Object>();
            expected.put(1L, 5L);
            expected.put(2L, null);
            assertEquals(expected, parts());
        }

        @Test
        void testOrderDoesNotMatter() {
            write("__HIVE_DEFAULT_PARTITION__", 1);
            write("9", 2);
            final var expected = new HashMap<Object, Object>();
            expected.put(1L, null);
            expected.put(2L, 9L);
            assertEquals(expected, parts());
        }

        @Test
        void testATRULYNullFirstOrderingStillReads() {
            write("__HIVE_DEFAULT_PARTITION__", 1);
            write("zz", 2);
            final var expected = new HashMap<Object, Object>();
            expected.put(1L, null);
            expected.put(2L, "zz");
            assertEquals(expected, parts());
            assertEquals(expected, streamed());
        }

        @Test
        void testAHiveEscapedPartitionSegmentUnescapes() {
            write("50%25", 1);
            write("a%2Fb", 2);
            assertEquals(Map.of(1L, "50%", 2L, "a/b"), parts());
        }

        @Test
        void testAnAllNullPartitionColumnStillReads() {
            write("__HIVE_DEFAULT_PARTITION__", 1);
            final var table = read(directory);
            assertEquals(1, table.size());
            assertNull(table.rows().getFirst().get("part"));
        }

        @Test
        void testPartitionValuesOfDifferentMagnitudesStayCompatible() {
            write("5", 1);
            write("300", 2);
            assertEquals(Map.of(1L, 5L, 2L, 300L), parts());
        }

        @Test
        void testTheStreamingPathAgreesWithTheEagerOne() {
            write("5", 1);
            write("__HIVE_DEFAULT_PARTITION__", 2);
            final var expected = new HashMap<Object, Object>();
            expected.put(1L, 5L);
            expected.put(2L, null);
            assertEquals(expected, streamed());
        }
    }

    @Nested
    class Discovery {

        /**
         * Checks a read: {@code k} FLOAT64 and {@code s} STRING.
         */
        private static void check(final Table table) {
            assertEquals(DataType.FLOAT64, table.schema().field("k").orElseThrow().type());
            assertEquals(DataType.STRING, table.schema().field("s").orElseThrow().type());
            assertEquals(1.0, by(table, "id", "k").get(1L));
            assertEquals("NaN", by(table, "id", "s").get(4L));
        }

        @Test
        void testKeyValueDirectoriesAboveTheRootAreNotPartitions(@TempDir final Path directory) {
            final var root = directory.resolve("year=2024/data");
            parquet(root.resolve("part=1/a.parquet"), ids(1));
            assertEquals(List.of("id", "v", "part"), read(root).schema().names());
            assertEquals(List.of("id", "v"), read(root.resolve("part=1/a.parquet")).schema().names());
        }

        /**
         * The default read, the one with no row cap, and the streamed read.
         */
        @Test
        void testAPartitionKeyHasOneTypeAcrossFiles(@TempDir final Path directory) {
            final var root = directory.resolve("data");
            parquet(root.resolve("k=1/a.parquet"), ids(1));
            parquet(root.resolve("k=1.5/b.parquet"), ids(2));
            parquet(root.resolve("s=x/c.parquet"), ids(3));
            parquet(root.resolve("s=NaN/d.parquet"), ids(4));
            for (final var scan : List.of(ScanOptions.defaults(), ScanOptions.builder().maxRows(null).build())) {
                check(ok(READER.read(LOCAL, Location.file(root.toString()), scan)));
            }
            check(ok(Table.concat(StreamingTests.batches(root, Scan.BATCH))));
        }
    }

    @Nested
    class ADataset {

        @TempDir
        Path directory;

        @Test
        void testLetsAPartitionKeyWinOverAFileColumn() {
            parquet(directory.resolve("d/k=a/f.parquet"), ok(Table.rows("t", List.of(Map.of("v", 1L, "k", "file")))));
            assertEquals(List.of("a"), values(read(directory.resolve("d")), "k"));
        }

        @Test
        void testKeepsTheKeyOfKAsAnEmptyValue() {
            parquet(directory.resolve("d/k=/f.parquet"), one(1));
            parquet(directory.resolve("d/k=a/f.parquet"), one(2));
            assertEquals(Map.of(1L, "", 2L, "a"), by(read(directory.resolve("d")), "v", "k"));
        }
    }

    @Nested
    class HiveInference {

        @TempDir
        Path directory;

        private Table read(final List<String> values) {
            for (final var value : values) {
                parquet(directory.resolve("z=" + value + "/f.parquet"), one(1));
            }
            return DiscoveryTests.read(directory);
        }

        @Test
        void testACanonicalIntegerInfersBIGINT() {
            final var table = read(List.of("5", "-3", "0"));
            assertEquals(DataType.INT64, table.schema().field("z").orElseThrow().type());
        }

        @ParameterizedTest
        @ValueSource(strings = {"02134", "+5", "0x10"})
        void testStaysText(final String value) {
            final var table = read(List.of(value));
            assertEquals(DataType.STRING, table.schema().field("z").orElseThrow().type());
            assertEquals(List.of(value), values(table, "z"));
        }
    }
}
