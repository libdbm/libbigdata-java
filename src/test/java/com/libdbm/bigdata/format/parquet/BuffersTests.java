package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A Parquet write of a table's typed columns gives the bytes the same table of boxed
 * {@link ListColumn}s gives. Java writes text, boolean and integer columns value by value whatever their class, so
 * the comparison checks the date, timestamp, time and decimal columns, which it writes from their integers.
 * The text and booleans are made from Java's random numbers.
 */
class BuffersTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final LocalDate EPOCH = LocalDate.of(1990, 1, 1);

    private static final long MILLENNIUM = LocalDate.of(2001, 1, 1).toEpochDay() * 86_400_000_000L;
    private final Random random = new Random(86);
    @TempDir
    Path directory;

    /**
     * {@code table} with each column boxed in a {@link ListColumn}, which the writer encodes value by value.
     */
    private static Table boxed(final Table table) {
        final var columns = new ArrayList<Column>();
        for (final var column : table.columns()) {
            columns.add(ok(ListColumn.of(column.name(), column.type(), column.values(), column.nullable())));
        }
        return ok(Table.of(table.name(), columns, table.schema()));
    }

    private static Object micros(final long micros) {
        return Instant.ofEpochSecond(Math.floorDiv(micros, 1_000_000L),
                Math.floorMod(micros, 1_000_000L) * 1000);
    }

    private String text(final int i) {
        return switch (i % 4) {
            case 0 -> "k" + (i % 17);
            case 1 -> "é" + random.nextInt(1 << 30) + "😀";
            case 2 -> "😀".repeat(i % 40) + "x".repeat(i % 300);
            default -> "v" + i;
        };
    }

    private Table table(final int rows, final boolean nulls) {
        final var fields = List.of(Field.of("low", DataType.STRING, nulls), Field.of("high", DataType.STRING, nulls),
                Field.of("flag", DataType.BOOLEAN, nulls), Field.of("small", DataType.INT32, nulls),
                Field.of("wide", DataType.INT64, nulls));
        final var primitives = List.of(Field.of("day", DataType.DATE, nulls),
                Field.of("at", DataType.TIMESTAMP, nulls), Field.of("clock", DataType.TIME, nulls),
                Field.decimal("cents", 9, 2).withNullable(nulls), Field.decimal("big", 18, 4).withNullable(nulls));
        // Temporal and small-decimal columns, as rows builds them.
        final var values = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < rows; i++) {
            final var row = new HashMap<String, Object>();
            row.put("day", nulls && i % 8 == 0 ? null
                    : EPOCH.plusDays((i * 37L) % 20_000 - 9000).atStartOfDay(ZoneOffset.UTC).toInstant());
            row.put("at", nulls && i % 9 == 0 ? null : micros(MILLENNIUM + i * 987_654_321L));
            row.put("clock", nulls && i % 10 == 0 ? null : Duration.ofNanos((i * 7919L) % 86_400_000_000L * 1000));
            row.put("cents", nulls && i % 11 == 0 ? null : BigInteger.valueOf((i * 7L) % 999_999_999 - 500_000_000));
            row.put("big", nulls && i % 12 == 0 ? null
                    : BigInteger.valueOf(i * 1_000_000_000_007L - 400_000_000_000_000L));
            values.add(row);
        }
        final var built = ok(Table.rows("t", values, new Schema(primitives)));
        final var low = new ArrayList<String>();
        final var high = new ArrayList<String>();
        final var flag = new ArrayList<Boolean>();
        final var small = new ArrayList<Long>();
        final var wide = new ArrayList<Long>();
        final var texts = new String[]{"a", "é", "😀", ""};
        for (var i = 0; i < rows; i++) {
            low.add(nulls && i % 9 == 0 ? null : texts[i % 4]);
        }
        for (var i = 0; i < rows; i++) {
            high.add(nulls && i % 7 == 0 ? null : text(i));
        }
        for (var i = 0; i < rows; i++) {
            flag.add(nulls && i % 5 == 0 ? null : random.nextBoolean());
        }
        for (var i = 0; i < rows; i++) {
            small.add(nulls && i % 6 == 0 ? null : (i * 7919L) % 97 - 40);
        }
        for (var i = 0; i < rows; i++) {
            wide.add(nulls && i % 4 == 0 ? null : ((i * 31L) % 50) * 1_000_000_000_007L);
        }
        final var columns = new ArrayList<Column>(List.of(ok(StringColumn.of("low", low, nulls)),
                ok(StringColumn.of("high", high, nulls)), ok(BoolColumn.of("flag", flag, nulls)),
                ok(IntegerColumn.of("small", DataType.INT32, small, nulls)),
                ok(IntegerColumn.of("wide", DataType.INT64, wide, nulls))));
        columns.addAll(built.columns());
        final var schema = new ArrayList<>(fields);
        schema.addAll(primitives);
        return ok(Table.of("t", columns, new Schema(schema)));
    }

    private byte[] written(final Table table, final ParquetCompression codec, final boolean streamed) {
        final var path = directory.resolve(String.valueOf(random.nextInt(1 << 30)));
        final var location = Location.file(path.toString());
        final var writer = new ParquetWriter(ParquetOptions.builder().compression(codec).build());
        if (streamed) {
            final var batches = new ArrayList<Result<Table, ErrorDetails>>();
            for (var start = 0; start < table.size(); start += 50_000) {
                batches.add(Result.ok(table.slice(start, Math.min(start + 50_000, table.size()))));
            }
            ok(writer.write(LOCAL, location, batches.stream()));
        } else {
            ok(writer.write(LOCAL, location, table));
        }
        try {
            return Files.readAllBytes(path);
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * A table of {@code rows} rows, with or without nulls, written from typed columns gives the boxed bytes.
     */
    @ParameterizedTest
    @CsvSource({"0, false", "0, true", "13, false", "13, true", "1000, false", "1000, true", "300003, false",
            "300003, true"})
    @Timeout(300)
    void testRowsWriteTheBoxedBytes(final int rows, final boolean nulls) {
        final var data = table(rows, nulls);
        for (final var codec : List.of(ParquetCompression.NONE, ParquetCompression.SNAPPY)) {
            for (final var streamed : rows > 0 ? List.of(false, true) : List.of(false)) {
                assertArrayEquals(written(boxed(data), codec, streamed), written(data, codec, streamed),
                        codec + (streamed ? ", streamed" : ""));
            }
        }
        if (rows > 0) {
            final var location = Location.file(directory.resolve("back.parquet").toString());
            ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, location, data));
            final var back = ok(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, location,
                    ScanOptions.defaults()));
            assertEquals(data.rows(), back.rows());
        }
    }
}
