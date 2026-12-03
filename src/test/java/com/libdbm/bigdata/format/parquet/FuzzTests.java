package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Parquet fuzzing: the hostile Parquet fixtures (the Avro ones are in {@code format.avro.FuzzTests}), and a run of
 * mutated files, which runs only when asked ({@code RUN_FUZZ=1}). Every failure of a mutant is an Err, so any thrown
 * exception fails the run, as does an Err of another kind.
 */
class FuzzTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    /**
     * Each Parquet fixture's message.
     */
    private static final Map<String, String> EXPECTED = expected();

    /**
     * The kinds of Err a mutated file may fail with.
     */
    private static final Set<Kind> ACCEPTED = Set.of(Kind.CORRUPT, Kind.UNSUPPORTED, Kind.LIMIT, Kind.INVALID);

    @TempDir
    private Path directory;

    private static Map<String, String> expected() {
        final var out = new LinkedHashMap<String, String>();
        out.put("parquet_bad_repetition_enum.parquet", "Invalid FieldRepetitionType value");
        // An unknown converted type is ignored; the footer's missing required fields are what reject it.
        out.put("parquet_bad_converted_enum.parquet", "lacks a required field");
        // Its bad PageType is in encoding_stats; its column metadata lacks the fields the format requires.
        out.put("parquet_bad_page_type.parquet", "column metadata lacks a required");
        out.put("parquet_page_without_header.parquet", "Data page without its header");
        out.put("parquet_dictionary_without_header.parquet", "Dictionary page without its header");
        // Its chunk's metadata arrives as field 6, read here as column_index_offset, so the chunk then lacks its
        // file_offset.
        out.put("parquet_chunk_without_metadata.parquet", "Parquet column chunk lacks a required field (file_offset)");
        // Its footer has no num_rows or row_groups.
        out.put("parquet_leaf_without_chunk.parquet", "lacks a required field");
        out.put("parquet_utf8_on_boolean.parquet", "a UTF8 annotation on");
        // Its leaf's pages hold 3 values where the metadata says 2, which is checked before a page is decoded.
        out.put("parquet_nested_short_leaf.parquet", "hold more than the 2 values");
        // A string page marked DELTA_BINARY_PACKED; its footer also holds more chunks than columns, which is checked
        // first, and EncodingTests covers the page check.
        out.put("parquet_delta_on_strings.parquet", "4 column chunks for 3 columns");
        return out;
    }

    static Stream<String> names() {
        return EXPECTED.keySet().stream();
    }

    private static Path hostile() {
        return Chunks.root().resolve("hostile");
    }

    private static byte[] bytes(final Path path) {
        try {
            return Files.readAllBytes(path);
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * A table of {@code rows} rows of four nullable columns.
     */
    private static Table table(final int rows) {
        final var i = IntStream.range(0, rows).mapToObj(n -> n % 7 == 0 ? null : n * 1000003L).toList();
        final var s = IntStream.range(0, rows).mapToObj(n -> n % 5 == 0 ? null : "v" + n % 13).toList();
        final var d = IntStream.range(0, rows).mapToObj(n -> n % 3 == 0 ? null : n / 7.0).toList();
        final var b = IntStream.range(0, rows).mapToObj(n -> n % 4 == 0 ? null : n % 2 == 0).toList();
        return Written.table(List.of(Written.longs("i", DataType.INT64, i, true), ok(StringColumn.of("s", s)),
                ok(FloatColumn.of("d", DataType.FLOAT64, d)), ok(BoolColumn.of("b", b))),
                Field.of("i", DataType.INT64), Field.of("s", DataType.STRING), Field.of("d", DataType.FLOAT64),
                Field.of("b", DataType.BOOLEAN));
    }

    /**
     * A mutant of {@code seed}: bit flips, an extreme byte, a truncation, or an extreme 32-bit length.
     */
    private static byte[] mutate(final byte[] seed, final Random random) {
        final var out = seed.clone();
        switch (random.nextInt(4)) {
            case 0 -> {
                final var flips = 1 + random.nextInt(8);
                for (var k = 0; k < flips; k++) {
                    out[random.nextInt(out.length)] ^= (byte) (1 << random.nextInt(8));
                }
                return out;
            }
            case 1 -> {
                out[random.nextInt(out.length)] = (byte) new int[]{0, 0x7F, 0x80, 0xFF}[random.nextInt(4)];
                return out;
            }
            case 2 -> {
                return Arrays.copyOf(out, random.nextInt(out.length));
            }
            default -> {
                final int[] extremes = {0x7FFFFFFF, 0xFFFFFFFF, 0x80000000, 0, 1, 0x10000};
                ByteBuffer.wrap(out).order(ByteOrder.LITTLE_ENDIAN).putInt(random.nextInt(out.length - 3),
                        extremes[random.nextInt(extremes.length)]);
                return out;
            }
        }
    }

    /**
     * Saves a failing input so it can become a hostile fixture; returns where.
     */
    private static Path keep(final byte[] input, final int run) throws IOException {
        return Files.write(Path.of(System.getProperty("java.io.tmpdir"), "fuzz_failure_" + run + ".parquet"), input);
    }

    @Test
    void testEveryFixtureHasAnExpectation() throws IOException {
        try (var files = Files.list(hostile())) {
            assertEquals(EXPECTED.keySet(), files.map(path -> path.getFileName().toString())
                    .collect(Collectors.toSet()));
        }
    }

    @ParameterizedTest
    @MethodSource("names")
    void testNameIsRejected(final String name) {
        failsWith(new ParquetReader(ParquetOptions.defaults()).read(LOCAL,
                Location.file(hostile().resolve(name).toString()), ScanOptions.defaults()), Kind.CORRUPT,
                EXPECTED.get(name));
    }

    /**
     * The seeds: eight parquet-testing files and this writer's output.
     */
    private List<byte[]> seeds() {
        final var out = new ArrayList<byte[]>();
        for (final var name : List.of("rle_boolean_encoding", "datapage_v2.snappy", "nested_lists.snappy",
                "alltypes_dictionary", "delta_length_byte_array", "nullable.impala", "delta_encoding_optional_column",
                "byte_stream_split.zstd")) {
            out.add(bytes(Chunks.root().resolve("parquet-testing/data/" + name + ".parquet")));
        }
        final var own = Location.file(directory.resolve("own.parquet").toString());
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, own, table(300)));
        out.add(bytes(Path.of(own.path())));
        return out;
    }

    @Test
    void testMutatedParquetFilesFailOnlyWithDomainErrors() throws IOException {
        assumeTrue("1".equals(System.getenv("RUN_FUZZ")), "set RUN_FUZZ=1 to run the mutation fuzz");
        final var seeds = seeds();
        final var random = new Random(42);
        final var target = directory.resolve("mutated.parquet");
        final var reader = new ParquetReader(ParquetOptions.defaults());
        for (var run = 0; run < 10000; run++) {
            final var input = mutate(seeds.get(run % seeds.size()), random);
            Files.write(target, input);
            final var start = System.nanoTime();
            try {
                if (reader.read(LOCAL, Location.file(target.toString()),
                        ScanOptions.defaults()) instanceof Err<Table, ErrorDetails>(ErrorDetails error)
                        && !ACCEPTED.contains(error.kind())) {
                    fail("run " + run + ": " + error + "; input saved to " + keep(input, run));
                }
            } catch (final RuntimeException error) {
                fail("run " + run + ": " + error + "; input saved to " + keep(input, run), error);
            }
            final var elapsed = (System.nanoTime() - start) / 1_000_000;
            final var number = run;
            assertTrue(elapsed < 2000, () -> "run " + number + " decoded too slowly");
        }
    }
}
