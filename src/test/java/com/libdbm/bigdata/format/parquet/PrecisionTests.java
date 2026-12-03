package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactReader;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactWriter;
import com.libdbm.bigdata.format.parquet.internal.thrift.FileMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.DecimalType;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * A Parquet decimal past its declared precision: the writer refuses it, from a table's primitive column as from its
 * boxed copy; the reader refuses one a file holds, CORRUPT, or NULL when tolerant.
 */
class PrecisionTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    @TempDir
    Path directory;

    private static Table decimals(final int precision, final int scale, final BigInteger value) {
        final var row = new HashMap<String, Object>();
        row.put("d", value);
        return ok(Table.rows("t", List.of(row), Schema.of(List.of(Field.decimal("d", precision, scale))).value()));
    }

    /**
     * {@code bytes} with each schema element named {@code value} declared DECIMAL(3, 2).
     */
    private static byte[] narrowed(final byte[] bytes) {
        final var length = ByteBuffer.wrap(bytes, bytes.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        final var start = bytes.length - 8 - length;
        final var metadata = FileMetaData.read(new CompactReader(Arrays.copyOfRange(bytes, start, start + length)));
        final var schema = new ArrayList<SchemaElement>();
        for (final var element : metadata.schema()) {
            schema.add(!"value".equals(element.name()) ? element : new SchemaElement(element.type(),
                    element.length(), element.repetition(), element.name(), element.children(), element.converted(),
                    element.scale(), 3, element.id(), element.logical() instanceof DecimalType decimal
                            ? new DecimalType(decimal.scale(), 3) : element.logical()));
        }
        final var writer = new CompactWriter();
        new FileMetaData(metadata.version(), schema, metadata.rows(), metadata.groups(), metadata.metadata(),
                metadata.creator(), metadata.orders()).write(writer);
        final var footer = writer.bytes();
        final var out = ByteBuffer.allocate(start + footer.length + 8).order(ByteOrder.LITTLE_ENDIAN);
        out.put(bytes, 0, start).put(footer).putInt(footer.length).put("PAR1".getBytes(StandardCharsets.US_ASCII));
        return out.array();
    }

    private Location at() {
        return Location.file(directory.resolve("t.parquet").toString());
    }

    @ParameterizedTest
    @CsvSource({"5, 1234567", "9, 1000000000", "18, 10000000000000000000", "20, 1000000000000000000000"})
    void testADecimalTooWideForDECIMALIsInvalid(final int precision, final String value) {
        failsWith(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, at(),
                decimals(precision, 2, new BigInteger(value))), Kind.INVALID);
        assertFalse(Files.exists(Path.of(at().path())));
    }

    @Test
    void testADecimalThatFitsStillWritesAndReadsBack() {
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, at(), decimals(5, 2, BigInteger.valueOf(-99999))));
        final var back = ok(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, at(), ScanOptions.defaults()));
        assertEquals(BigInteger.valueOf(-99999), back.column("d").value().orElseThrow().values().getFirst());
    }

    @Test
    void testADecimalPastItsPrecisionFailsAsABoxedOneDoes() {
        final var table = decimals(4, 1, BigInteger.valueOf(123456));
        final var column = table.columns().getFirst();
        final var boxed = ok(Table.of("t", List.of(ok(ListColumn.of(column.name(), column.type(), column.values(),
                column.nullable()))), table.schema()));
        for (final var data : List.of(table, boxed)) {
            failsWith(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, at(), data), Kind.INVALID,
                    "Decimal value 123456 (unscaled) has more than 4 digits, the column's precision");
        }
    }

    @Test
    void testADecimalPastItsDeclaredPrecisionIsRefused() throws IOException {
        final var source = Chunks.root().resolve("parquet-testing/data/fixed_length_decimal_legacy.parquet");
        final var path = directory.resolve("narrow.parquet");
        // DECIMAL(13, 2) values declared DECIMAL(3, 2).
        Files.write(path, narrowed(Files.readAllBytes(source)));
        final var location = Location.file(path.toString());
        failsWith(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, location, ScanOptions.defaults()),
                Kind.CORRUPT, "precision");
        // A tolerant read takes each value past it as NULL: 10.00 is the first.
        final var tolerant = ParquetOptions.builder().tolerate(true).build();
        final var coerced = ok(new ParquetReader(tolerant).read(LOCAL, location, ScanOptions.defaults()));
        assertEquals(9, coerced.column(0).values().indexOf(null));
    }

    /**
     * An INT32 decimal past its declared precision is refused as a fixed-length one is, though its
     * integers are read straight into a column, and is NULL when tolerant.
     */
    @Test
    void testAnIntegerDecimalPastItsDeclaredPrecisionIsRefused() throws IOException {
        final var field = Field.decimal("value", 9, 2);
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var value : List.of(125L, 12_345L)) {
            final var row = new HashMap<String, Object>();
            row.put("value", BigInteger.valueOf(value));
            rows.add(row);
        }
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, at(),
                ok(Table.rows("t", rows, Schema.of(List.of(field)).value()))));
        final var path = directory.resolve("narrow.parquet");
        // DECIMAL(9, 2) values declared DECIMAL(3, 2).
        Files.write(path, narrowed(Files.readAllBytes(Path.of(at().path()))));
        final var location = Location.file(path.toString());
        failsWith(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, location, ScanOptions.defaults()),
                Kind.CORRUPT, "A decimal value has more digits than its precision of 3");
        final var tolerant = ParquetOptions.builder().tolerate(true).build();
        final var coerced = ok(new ParquetReader(tolerant).read(LOCAL, location, ScanOptions.defaults()));
        assertEquals(Arrays.asList(BigInteger.valueOf(125), null), coerced.column(0).values());
    }

    /**
     * An INT32 date past the supported date range is refused as its boxed form is, though its days are read straight
     * into a column, and is NULL when tolerant.
     */
    @Test
    void testAnIntegerDatePastTheRangeOfADateTimeIsRefused() {
        final var far = Conversions.date(200_000_000L);
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var value : List.of(Conversions.date(1L), far)) {
            final var row = new HashMap<String, Object>();
            row.put("d", value);
            rows.add(row);
        }
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, at(),
                ok(Table.rows("t", rows, Schema.of(List.of(Field.of("d", DataType.DATE))).value()))));
        failsWith(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, at(), ScanOptions.defaults()),
                Kind.CORRUPT, "the value is outside the supported date range");
        final var tolerant = ParquetOptions.builder().tolerate(true).build();
        final var coerced = ok(new ParquetReader(tolerant).read(LOCAL, at(), ScanOptions.defaults()));
        assertEquals(Arrays.asList(Conversions.date(1L), null), coerced.column(0).values());
    }

    /**
     * The batches refuse the value as the whole read does.
     */
    @Test
    void testTheBatchesRefuseItToo() throws IOException {
        final var source = Chunks.root().resolve("parquet-testing/data/fixed_length_decimal_legacy.parquet");
        final var path = directory.resolve("narrow.parquet");
        Files.write(path, narrowed(Files.readAllBytes(source)));
        try (var batches = new ParquetReader(ParquetOptions.defaults()).batches(LOCAL,
                Location.file(path.toString()), 100, ScanOptions.defaults())) {
            final var results = batches.toList();
            failsWith(results.getLast(), Kind.CORRUPT, "A decimal value has more digits than its precision of 3");
        }
    }
}
