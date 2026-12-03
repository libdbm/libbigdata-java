package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.reader.Columns;
import com.libdbm.bigdata.format.parquet.internal.reader.Footer;
import com.libdbm.bigdata.format.parquet.internal.schema.Layout;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimeType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimestampType;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.Repetition;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.format.parquet.internal.thrift.TimeUnit;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.LocalStorage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.format.parquet.Chunks.columns;
import static com.libdbm.bigdata.format.parquet.Chunks.concat;
import static com.libdbm.bigdata.format.parquet.Chunks.doubles;
import static com.libdbm.bigdata.format.parquet.Chunks.first;
import static com.libdbm.bigdata.format.parquet.Chunks.read;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Reading flat column chunks into core columns ({@link Columns}): every flat column of every fixture against what the
 * reference column reader reads from the same files ({@code columns.tsv}), and codec support, Snappy
 * reading, checksums, truncation, the configurable page cap and DELTA_LENGTH_BYTE_ARRAY strings. The file cases read
 * through {@link ParquetReader} ({@link Chunks}); the truncation cases through a chunk written by hand. The writer's
 * tests of these features, and the file halves of the truncation cases, are in {@code WriterTests}.
 */
class ColumnTests {

    private static final String DATA = "parquet-testing/data/";

    @Nested
    class Codecs {

        @Nested
        class ParquetCodecSupport {

            @Test
            void testUncompressed() {
                assertEquals(8, ok(first(DATA + "alltypes_plain.parquet")).size());
            }

            @Test
            void testSnappy() {
                assertEquals(List.of(6L, 7L), ok(first(DATA + "alltypes_plain.snappy.parquet")));
            }

            @Test
            void testGzip() {
                assertEquals(200, ok(first(DATA + "byte_stream_split_extended.gzip.parquet")).size());
            }

            @Test
            void testZstd() {
                // BYTE_STREAM_SPLIT values, which match pyarrow.
                final var values = ok(first(DATA + "byte_stream_split.zstd.parquet"));
                assertEquals(300, values.size());
                assertEquals(1.764052, (Double) values.getFirst(), 1e-5);
                assertEquals(0.400157, (Double) values.get(1), 1e-5);
                assertEquals(0.978738, (Double) values.get(2), 1e-5);
            }

            @Test
            void testLz4HadoopFraming() {
                assertEquals(List.of(1593604800L, 1593604800L, 1593604801L, 1593604801L),
                        ok(first(DATA + "hadoop_lz4_compressed.parquet")));
            }

            @Test
            void testLz4NonHadoopFraming() {
                assertEquals(4, ok(first(DATA + "non_hadoop_lz4_compressed.parquet")).size());
            }

            @Test
            void testLz4Raw() {
                assertEquals(4, ok(first(DATA + "lz4_raw_compressed.parquet")).size());
            }

            @Test
            void testRejectsBrotli() {
                failsWith(first(DATA + "large_string_map.brotli.parquet"), Kind.UNSUPPORTED,
                        "Unsupported Parquet codec: brotli");
            }
        }

        /**
         * The file cases of 'Snappy reading'; the page-reader case is in {@link PageTests}.
         */
        @Nested
        class SnappyReading {

            @Test
            void testReadsAFlatDataPageV1SnappyFile() {
                final var table = ok(columns(DATA + "alltypes_plain.snappy.parquet", ParquetOptions.defaults()));
                assertEquals(11, table.size());
                final var id = table.values().iterator().next();
                assertEquals(2, id.size());
                assertEquals("id", id.name());
                assertEquals(List.of(6L, 7L), id.values());
            }

            @Test
            void testReadsADataPageV2SnappyFileWithAnEmptyDataPage() {
                final var table = ok(columns(DATA + "datapage_v2_empty_datapage.snappy.parquet",
                        ParquetOptions.defaults()));
                assertFalse(table.isEmpty());
            }
        }
    }

    @Nested
    class Integrity {

        @Nested
        class Checksums {

            @Test
            void testACorruptChecksumFixtureThrowsByDefault() {
                failsWith(columns(DATA + "datapage_v1-corrupt-checksum.parquet", ParquetOptions.defaults()),
                        Kind.CORRUPT, "Parquet page CRC mismatch at offset 10272");
            }

            @Test
            void testVerifyChecksumsFalseSkipsTheCheckDecodesAnyway() {
                final var table = ok(columns(DATA + "datapage_v1-corrupt-checksum.parquet",
                        ParquetOptions.builder().verify(false).build()));
                assertTrue(table.values().iterator().next().size() > 0);
            }
        }

        /**
         * A chunk whose metadata declares 3 more values than its pages hold, written by hand: one PLAIN page of 5
         * values.
         */
        @Nested
        class Truncation {

            private Result<Column, ErrorDetails> overstated(final String name, final ParquetType type,
                    final byte[] values, final boolean nullable, final ParquetOptions options) {
                final var element = SchemaElement.builder().type(type).name(name)
                        .repetition(nullable ? Repetition.OPTIONAL : Repetition.REQUIRED).build();
                return Chunks.read(element, values, 5, 5 + 3, options);
            }

            private Result<Column, ErrorDetails> integers(final boolean nullable,
                    final ParquetOptions options) {
                return overstated("i", ParquetType.INT64, Chunks.int64s(1, 2, 3, 4, 5), nullable, options);
            }

            private Result<Column, ErrorDetails> doubles(final boolean nullable,
                    final ParquetOptions options) {
                return overstated("d", ParquetType.DOUBLE, Chunks.doubles(1.5, 2.5, 3.5, 4.5, 5.5), nullable,
                        options);
            }

            /**
             * A short chunk fails loud by default, for a required and an optional chunk.
             */
            @ParameterizedTest
            @ValueSource(booleans = {false, true})
            void testShortChunkFailsLoudByDefault(final boolean nullable) {
                failsWith(integers(nullable, ParquetOptions.defaults()), Kind.CORRUPT,
                        "Parquet column \"i\": decoded 5 of 8 values (truncated chunk)");
                failsWith(doubles(nullable, ParquetOptions.defaults()), Kind.CORRUPT,
                        "Parquet column \"d\": decoded 5 of 8 values (truncated chunk)");
                // A binary column takes the boxed path, which checks the count too.
                failsWith(bytes(nullable, ParquetOptions.defaults()), Kind.CORRUPT,
                        "Parquet column \"b\": decoded 5 of 8 values (truncated chunk)");
            }

            private Result<Column, ErrorDetails> bytes(final boolean nullable, final ParquetOptions options) {
                final var values = concat(Chunks.int32s(1), new byte[]{1}, Chunks.int32s(0), Chunks.int32s(0),
                        Chunks.int32s(0), Chunks.int32s(2), new byte[]{2, 3});
                return overstated("b", ParquetType.BYTE_ARRAY, values, nullable, options);
            }

            /**
             * A short chunk pads with null, not zero, when tolerated.
             */
            @ParameterizedTest
            @ValueSource(booleans = {false, true})
            void testShortChunkPadsWithNullNotZeroWhenTolerated(final boolean nullable) {
                final var options = ParquetOptions.builder().tolerate(true).build();
                final var integers = ok(integers(nullable, options));
                final var doubles = ok(doubles(nullable, options));
                assertEquals(Arrays.asList(1L, 2L, 3L, 4L, 5L, null, null, null), integers.values());
                assertEquals(Arrays.asList(1.5, 2.5, 3.5, 4.5, 5.5, null, null, null), doubles.values());
                final var bytes = ok(bytes(nullable, options)).values();
                assertEquals(8, bytes.size());
                assertEquals(Arrays.asList(null, null, null), bytes.subList(5, 8));
                assertArrayEquals(new byte[]{2, 3}, (byte[]) bytes.get(4));
                // The data is authoritative: a padded column is nullable however the file declared it.
                assertTrue(integers.nullable());
                assertTrue(doubles.nullable());
            }
        }
    }

    /**
     * The logical forms no fixture holds.
     */
    @Nested
    class LogicalForms {

        @Test
        void testNanosecondTimestampsAreTruncatedTowardZero() {
            final var element = SchemaElement.builder().type(ParquetType.INT64).name("t")
                    .repetition(Repetition.REQUIRED).logical(new TimestampType(true, TimeUnit.NANOS)).build();
            final var column = ok(Chunks.read(element, Chunks.int64s(1_500, -1_500, 0, 0, 0), 5, 5,
                    ParquetOptions.defaults()));
            assertEquals(Conversions.timestamp(1), column.values().getFirst());
            // Truncated toward zero: -1 microsecond, where a floor would give -2.
            assertEquals(Conversions.timestamp(-1), column.values().get(1));
        }

        @Test
        void testATimeOutsideADayIsCorruptOrNullWhenTolerated() {
            final var element = SchemaElement.builder().type(ParquetType.INT64).name("t")
                    .repetition(Repetition.REQUIRED).logical(new TimeType(false, TimeUnit.MICROS)).build();
            final var values = Chunks.int64s(1, 86_400_000_000L, 0, 0, 0);
            failsWith(Chunks.read(element, values, 5, 5, ParquetOptions.defaults()), Kind.CORRUPT,
                    "Cannot represent time value at row 1 in column \"t\": TIME value 86400000000 is outside a day"
                            + " (set ParquetOptions.tolerate to coerce to null)");
            final var column = ok(Chunks.read(element, values, 5, 5, ParquetOptions.builder().tolerate(true).build()));
            assertEquals(Arrays.asList(Conversions.time(1), null, Conversions.time(0), Conversions.time(0),
                    Conversions.time(0)), column.values());
            assertTrue(column.nullable());
        }

        // A nanosecond time from -999 to -1 is before midnight, not midnight, and is
        // refused as any time outside a day is.
        @Test
        void testANegativeNanosecondTimeIsCorrupt() {
            final var element = SchemaElement.builder().type(ParquetType.INT64).name("t")
                    .repetition(Repetition.REQUIRED).logical(new TimeType(false, TimeUnit.NANOS)).build();
            failsWith(Chunks.read(element, Chunks.int64s(-1, 0, 0, 0, 0), 5, 5, ParquetOptions.defaults()),
                    Kind.CORRUPT, "Cannot represent time value at row 0 in column \"t\": TIME value -1 is outside a"
                            + " day (set ParquetOptions.tolerate to coerce to null)");
        }

        // Milliseconds past a day are refused before they are multiplied, so a count whose microseconds wrap a long
        // cannot land inside a day.
        @Test
        void testAMillisecondTimeThatWrapsALongIsCorrupt() {
            final var element = SchemaElement.builder().type(ParquetType.INT64).name("t")
                    .repetition(Repetition.REQUIRED).logical(new TimeType(false, TimeUnit.MILLIS)).build();
            // 18446744073709552 * 1000 wraps to 384 microseconds, inside a day.
            final var values = Chunks.int64s(18_446_744_073_709_552L, 0, 0, 0, 0);
            failsWith(Chunks.read(element, values, 5, 5, ParquetOptions.defaults()), Kind.CORRUPT,
                    "Cannot represent time value at row 0 in column \"t\": TIME value 18446744073709552 is outside a"
                            + " day (set ParquetOptions.tolerate to coerce to null)");
        }
    }

    @Nested
    class ParquetPageCapIsConfigurable7 {

        /**
         * A fixture's first page is over the tiny cap.
         */
        @Test
        void testATinyMaxPageBytesRejectsAnOverCapPage() {
            failsWith(columns(DATA + "alltypes_plain.parquet", ParquetOptions.builder().page(8).build()),
                    Kind.CORRUPT, "over the 8-byte ceiling");
        }
    }

    @Nested
    class StringColumnsReadAsStringColumn {

        /**
         * Through the UTF-8 path's DELTA_LENGTH_BYTE_ARRAY ranges.
         */
        @Test
        void testDELTALENGTHBYTEARRAYWithNullsAndNonASCIIText() {
            final var column = ok(columns("strings_v2.parquet", ParquetOptions.defaults())).get("s");
            assertInstanceOf(StringColumn.class, column);
            final var expected = new ArrayList<String>();
            for (var i = 0; i < 5000; i++) {
                expected.add(i % 6 == 0 ? null : i % 4 == 0 ? "n\u00e4me-" + i : "name-" + i * 7919);
            }
            assertEquals(expected, column.values());
        }
    }

    @Nested
    class Fixtures {

        /**
         * The chunks whose result differs from their line in {@code columns.tsv}: the reference script read the
         * declared values and passed over the rest, where this reader checks each page's values against the chunk's
         * count.
         */
        private static final Map<String, String> CURSOR = Map.of(
                "hostile/parquet_nested_short_leaf.parquet 0 1 default",
                "CORRUPT\tParquet column \"\u0000s.b\" pages hold more than the 2 values its metadata declares");

        /**
         * The text of {@code value} as the reference script that wrote {@code columns.tsv} writes it.
         */
        static String text(final Object value) {
            return switch (value) {
                case null -> "null";
                case Boolean flag -> flag.toString();
                case Long number -> number.toString();
                case Integer number -> number.toString();
                // The reference script reads the bits as a signed int, so its hex carries a sign.
                case Float number -> "d" + Long.toString(Double.doubleToRawLongBits(number), 16);
                case Double number -> "d" + Long.toString(Double.doubleToRawLongBits(number), 16);
                case String string -> json(string);
                case BigInteger number -> "n" + number;
                case Instant at -> "t" + Conversions.micros(at);
                case Duration at -> "u" + Conversions.micros(at);
                case byte[] bytes -> "x" + HexFormat.of().formatHex(bytes);
                case List<?> list -> "[" + String.join(",", list.stream().map(Fixtures::text).toList()) + "]";
                case Map<?, ?> map -> "{" + String.join(",", map.entrySet().stream()
                        .map(entry -> text(entry.getKey()) + ":" + text(entry.getValue())).toList()) + "}";
                default -> "?" + value.getClass().getSimpleName();
            };
        }

        /**
         * {@code value} as the reference script's {@code jsonEncode} writes a string.
         */
        private static String json(final String value) {
            final var out = new StringBuilder("\"");
            for (var i = 0; i < value.length(); i++) {
                final var unit = value.charAt(i);
                switch (unit) {
                    case '"' -> out.append("\\\"");
                    case '\\' -> out.append("\\\\");
                    case '\b' -> out.append("\\b");
                    case '\f' -> out.append("\\f");
                    case '\n' -> out.append("\\n");
                    case '\r' -> out.append("\\r");
                    case '\t' -> out.append("\\t");
                    default -> {
                        if (unit < 0x20 || Character.isSurrogate(unit) && !paired(value, i)) {
                            out.append(String.format("\\u%04x", (int) unit));
                        } else {
                            out.append(unit);
                        }
                    }
                }
            }
            return out.append('"').toString();
        }

        private static boolean paired(final String value, final int index) {
            final var unit = value.charAt(index);
            return Character.isHighSurrogate(unit) ? index + 1 < value.length()
                    && Character.isLowSurrogate(value.charAt(index + 1))
                    : index > 0 && Character.isHighSurrogate(value.charAt(index - 1));
        }

        /**
         * FNV-1a 64 over the UTF-8 of {@code values} joined by newlines, as the reference script hashes them.
         */
        static String hash(final List<String> values) {
            var hash = 0xcbf29ce484222325L;
            final var joined = String.join("\n", values).getBytes(StandardCharsets.UTF_8);
            for (final var unit : joined) {
                hash ^= unit & 0xFF;
                hash *= 0x100000001b3L;
            }
            return Long.toHexString(hash);
        }

        /**
         * What {@code column} reads as, in the script's form.
         */
        private static String describe(final Column column) {
            final var values = column.values().stream().map(Fixtures::text).toList();
            return String.join("\t", "OK", column.type().label(), String.valueOf(column.nullable()),
                    String.valueOf(values.size()), hash(values),
                    String.join(" ", values.subList(0, Math.min(3, values.size()))));
        }

        /**
         * The message the reference script recorded, with this library's enum names, the option
         * {@link ParquetOptions#tolerate}, and this reader's own reason for a timestamp out of range.
         */
        private static String expected(final String[] parts) {
            final var message = parts[5].replace("ParquetType.boolean", "BOOLEAN")
                    .replace("tolerateTruncatedPages", "ParquetOptions.tolerate");
            if (message.contains("RangeError")) {
                return message.substring(0, message.indexOf(": RangeError")) + ": the value is outside the range of"
                        + " a DateTime (set ParquetOptions.tolerate to coerce to null)";
            }
            return message;
        }

        @Test
        void testEveryFlatColumnReads() throws IOException {
            final var lines = Files.readAllLines(Chunks.root().resolve("columns.tsv"), StandardCharsets.UTF_8);
            final var differences = new ArrayList<String>();
            String open = null;
            Input input = null;
            try {
                for (final var line : lines) {
                    final var parts = line.split("\t", -1);
                    // DuckDB's INTERVAL column reads as intervals, where the reference script read binary;
                    // format.parquet.IntervalTests checks its values.
                    if (parts[0].equals("duckdb_interval.parquet") && parts[2].equals("1")) {
                        continue;
                    }
                    if (!parts[0].equals(open)) {
                        if (input != null) {
                            input.close();
                        }
                        open = parts[0];
                        input = ok(new LocalStorage().open(Chunks.fixture(open)));
                    }
                    final var file = input;
                    final var group = Integer.parseInt(parts[1]);
                    final var index = Integer.parseInt(parts[2]);
                    final var options = ParquetOptions.builder().tolerate(parts[3].equals("tolerate")).build();
                    final var read = Malformed.capture(() -> {
                        final var footer = Footer.read(file);
                        final var schema = footer.schema();
                        final var layout = Layout.of(schema);
                        var leaf = 0;
                        var seen = -1;
                        for (var i = 1; i < schema.size() && seen < index; i++) {
                            if (schema.get(i).children() == null || schema.get(i).children() == 0) {
                                seen++;
                                leaf = i;
                            }
                        }
                        return Columns.read(file, footer.groups().get(group).columns().get(index).metadata(),
                                schema.get(leaf), layout.levels(leaf), layout.paths().get(index), options);
                    });
                    final var wanted = String.join("\t", List.of(parts).subList(4, parts.length));
                    final String actual;
                    if (read.ok()) {
                        actual = describe(read.value());
                    } else {
                        actual = read.error().kind().name() + "\t" + read.error().message();
                    }
                    final var expected = CURSOR.getOrDefault(String.join(" ", List.of(parts).subList(0, 4)),
                            parts[4].equals("OK") ? wanted : parts[4] + "\t" + expected(parts));
                    if (!expected.equals(actual)) {
                        differences.add(String.join(" ", List.of(parts).subList(0, 4)) + "\n  expected " + expected
                                + "\n  actual   " + actual);
                    }
                }
            } finally {
                if (input != null) {
                    input.close();
                }
            }
            assertEquals(1118, lines.size());
            assertEquals("", String.join("\n", differences));
        }
    }
}
