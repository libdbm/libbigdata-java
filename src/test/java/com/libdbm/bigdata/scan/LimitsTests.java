package com.libdbm.bigdata.scan;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.arrow.ArrowReader;
import com.libdbm.bigdata.format.arrow.ArrowScan;
import com.libdbm.bigdata.format.arrow.ArrowWriter;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.avro.AvroReader;
import com.libdbm.bigdata.format.avro.AvroScan;
import com.libdbm.bigdata.format.avro.AvroWriter;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVScan;
import com.libdbm.bigdata.format.csv.CSVWriter;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaReader;
import com.libdbm.bigdata.format.delta.DeltaScan;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergReader;
import com.libdbm.bigdata.format.iceberg.IcebergScan;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONScan;
import com.libdbm.bigdata.format.json.JSONWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetScan;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A limited read gives the same rows and the same columns, in the same order, through a format's direct reader and
 * its scan, for every limit, with or without a projection that permutes the columns; and a limit of 0 gives the
 * columns a limit of 1 gives.
 */
class LimitsTests {

    private static final int ROWS = 25;
    private static final List<String> FORMATS = List.of("arrow", "bytes", "avro", "parquet", "delta", "iceberg");

    private final AtomicInteger reads = new AtomicInteger();
    private final AtomicBoolean counting = new AtomicBoolean();
    private final MemoryStorage storage = new MemoryStorage((operation, location) -> {
        if (counting.get() && operation == Fault.Operation.READ) {
            reads.incrementAndGet();
        }
        return Optional.empty();
    });

    private byte[] arrow;

    private static Table rows() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < ROWS; i++) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("id", (long) i);
            row.put("n", i * 10L);
            rows.add(row);
        }
        return ok(Table.rows("t", rows));
    }

    private static Location at(final String name) {
        return ok(Location.parse("mem://limits/" + name));
    }

    @BeforeEach
    void setup() {
        // Several batches or groups each, so a limit can stop before the last.
        final var table = rows();
        final var options = ArrowOptions.builder().rows(10).build();
        ok(new ArrowWriter(options).write(storage, at("t.arrow"), table));
        arrow = ok(new ArrowWriter(options).bytes(table));
        ok(new AvroWriter(AvroOptions.builder().rows(10).build()).write(storage, at("t.avro"), table));
        ok(new ParquetWriter(ParquetOptions.builder().rows(10).build()).write(storage, at("t.parquet"), table));
        ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, at("delta"), table));
        ok(new IcebergWriter(IcebergOptions.defaults()).write(storage, at("iceberg"), table));
        ok(new CSVWriter(CSVOptions.defaults()).write(storage, at("t.csv"), table));
        ok(new JSONWriter(JSONOptions.defaults()).write(storage, at("t.json"), table));
    }

    /**
     * The direct reader of {@code format}.
     */
    private Function<ScanOptions, Result<Table, ErrorDetails>> direct(final String format) {
        return switch (format) {
            case "arrow" -> options -> new ArrowReader(ArrowOptions.defaults()).read(storage, at("t.arrow"),
                    options);
            case "bytes" -> options -> new ArrowReader(ArrowOptions.defaults()).read(arrow, options);
            case "avro" -> options -> new AvroReader(AvroOptions.defaults()).read(storage, at("t.avro"), options);
            case "parquet" -> options -> new ParquetReader(ParquetOptions.defaults()).read(storage, at(
                    "t.parquet"), options);
            case "delta" -> options -> new DeltaReader(DeltaOptions.defaults()).read(storage, at("delta"), options);
            case "iceberg" -> options -> new IcebergReader(IcebergOptions.defaults()).read(storage, at("iceberg"),
                    options);
            default -> throw new IllegalArgumentException(format);
        };
    }

    /**
     * The scan of {@code format}.
     */
    private Function<ScanOptions, Result<Table, ErrorDetails>> scan(final String format) {
        return switch (format) {
            case "arrow", "bytes" -> options -> ArrowScan.builder(storage, at("t.arrow")).build().read(options);
            case "avro" -> options -> AvroScan.builder(storage, at("t.avro")).build().read(options);
            case "parquet" -> options -> ParquetScan.builder(storage, at("t.parquet")).build().read(options);
            case "delta" -> options -> DeltaScan.builder(storage, at("delta")).build().read(options);
            case "iceberg" -> options -> IcebergScan.builder(storage, at("iceberg")).build().read(options);
            case "csv" -> options -> CSVScan.builder(storage, at("t.csv")).build().read(options);
            case "json" -> options -> JSONScan.of(storage, at("t.json"), JSONOptions.defaults()).read(options);
            default -> throw new IllegalArgumentException(format);
        };
    }

    static Stream<Arguments> cases() {
        final var limits = Arrays.asList(0, 1, ROWS, ROWS + 15, null);
        final var projections = Arrays.asList(null, List.of("n", "id"));
        final var out = new ArrayList<Arguments>();
        for (final var format : FORMATS) {
            for (final var limit : limits) {
                for (final var projection : projections) {
                    out.add(Arguments.of(format, limit, projection));
                }
            }
        }
        return out.stream();
    }

    private static ScanOptions options(final Integer limit, final List<String> projection) {
        return ScanOptions.builder().limit(limit).projection(projection).build();
    }

    /**
     * The {@code id} values of {@code table}, sorted: a lake table's files may come in any order.
     */
    private static List<Long> ids(final Table table) {
        return table.rows().stream().map(row -> ((Number) row.get("id")).longValue()).sorted().toList();
    }

    @ParameterizedTest
    @MethodSource("cases")
    void testADirectReadAgreesWithItsScan(final String format, final Integer limit, final List<String> projection) {
        final var options = options(limit, projection);
        final var read = ok(direct(format).apply(options));
        final var scanned = ok(scan(format).apply(options));
        final var expected = limit == null ? ROWS : Math.min(limit, ROWS);
        assertEquals(expected, read.size(), "rows");
        assertEquals(expected, scanned.size(), "scanned rows");
        assertEquals(scanned.schema().names(), read.schema().names(), "columns");
        if (!format.equals("delta") && !format.equals("iceberg")) {
            assertEquals(scanned.rows(), read.rows(), "values");
        } else if (limit == null || limit >= ROWS) {
            assertEquals(ids(scanned), ids(read), "values");
        }
    }

    @ParameterizedTest
    @MethodSource("projections")
    void testNoRowsHaveTheColumnsOfOne(final String format, final List<String> projection) {
        final var none = ok(direct(format).apply(options(0, projection)));
        final var one = ok(direct(format).apply(options(1, projection)));
        assertEquals(0, none.size());
        assertEquals(one.schema().names(), none.schema().names());
    }

    @ParameterizedTest
    @MethodSource("scans")
    void testAScanOfNoRowsHasTheColumnsOfOne(final String format, final List<String> projection) {
        final var none = ok(scan(format).apply(options(0, projection)));
        final var one = ok(scan(format).apply(options(1, projection)));
        assertEquals(0, none.size());
        assertEquals(one.schema().names(), none.schema().names());
    }

    static Stream<Arguments> projections() {
        return FORMATS.stream().flatMap(format -> Stream.of(Arguments.of(format, null), Arguments.of(format, List
                .of("n", "id"))));
    }

    static Stream<Arguments> scans() {
        return Stream.of("arrow", "avro", "parquet", "delta", "iceberg", "csv", "json").flatMap(format -> Stream.of(
                Arguments.of(format, null), Arguments.of(format, List.of("n", "id"))));
    }

    @ParameterizedTest
    @ValueSource(strings = {"arrow", "bytes", "avro", "parquet", "delta", "iceberg"})
    void testAnUnknownProjectedColumnIsInvalidAtEveryLimit(final String format) {
        for (final var limit : Arrays.asList(0, 1, null)) {
            failsWith(direct(format).apply(options(limit, List.of("id", "missing"))), Kind.INVALID);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"arrow", "avro", "parquet"})
    void testALimitStopsReadingEarly(final String format) {
        // Large enough that no one read takes in the whole file.
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 100_000; i++) {
            rows.add(Map.of("s", UUID.nameUUIDFromBytes(Integer.toString(i).getBytes(StandardCharsets.UTF_8))
                    .toString()));
        }
        final var table = ok(Table.rows("t", rows));
        final var location = at("large." + format);
        final Function<ScanOptions, Result<Table, ErrorDetails>> read = switch (format) {
            case "arrow" -> {
                ok(new ArrowWriter(ArrowOptions.builder().rows(10_000).build()).write(storage, location, table));
                yield options -> new ArrowReader(ArrowOptions.defaults()).read(storage, location, options);
            }
            case "avro" -> {
                ok(new AvroWriter(AvroOptions.builder().rows(10_000).build()).write(storage, location, table));
                yield options -> new AvroReader(AvroOptions.defaults()).read(storage, location, options);
            }
            default -> {
                ok(new ParquetWriter(ParquetOptions.builder().rows(10_000).build()).write(storage, location, table));
                yield options -> new ParquetReader(ParquetOptions.defaults()).read(storage, location, options);
            }
        };
        final var unlimited = ScanOptions.builder().maxRows(null).maxBytes(null).build();
        final var all = counted(() -> assertEquals(100_000, ok(read.apply(unlimited)).size()));
        final var first = counted(() -> assertEquals(1, ok(read.apply(options(1, null))).size()));
        assertTrue(first < all, first + " reads for one row against " + all + " for all");
    }

    @ParameterizedTest
    @ValueSource(strings = {"arrow", "bytes", "avro", "parquet", "delta", "iceberg"})
    void testACapBelowTheLimitIsALimit(final String format) {
        final var capped = ScanOptions.builder().limit(20).maxRows(5L).build();
        failsWith(direct(format).apply(capped), Kind.LIMIT);
        final var under = ScanOptions.builder().limit(5).maxRows(20L).build();
        assertEquals(5, ok(direct(format).apply(under)).size());
    }

    private int counted(final Runnable body) {
        reads.set(0);
        counting.set(true);
        try {
            body.run();
        } finally {
            counting.set(false);
        }
        return reads.get();
    }
}
