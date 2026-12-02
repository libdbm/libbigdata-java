package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.FixedColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * UUID columns in Parquet: a UUID field, from a {@link FixedColumn} or a {@link ListColumn} of {@link UUID}, and a
 * STRING field marked {@link ParquetWriter#UUID}, are written as a 16-byte {@code FIXED_LEN_BYTE_ARRAY} of the UUID
 * logical type, and every column of that type reads back as a {@link FixedColumn} of UUIDs. Row {@code i} holds
 * {@link #uuid}{@code (i)}; the third row is null.
 */
class UUIDTests {

    private static final Location FILE = Location.parse("mem://test/uuid.parquet").value();

    private static final int ROWS = 20;

    private MemoryStorage storage;

    /**
     * A UUID whose high half's top bit is set for odd {@code row}, so signed and unsigned order differ.
     */
    private static UUID uuid(final int row) {
        return new UUID((row % 2 == 0 ? 0L : Long.MIN_VALUE) | row, row * 7L);
    }

    private static List<UUID> expected() {
        final var out = new ArrayList<UUID>();
        for (var i = 0; i < ROWS; i++) {
            out.add(i == 2 ? null : uuid(i));
        }
        return out;
    }

    /**
     * The ids as a fixed or a boxed column.
     */
    private static Column ids(final boolean fixed) {
        if (fixed) {
            final var data = new byte[ROWS * 16];
            final var bitmap = new byte[(ROWS + 7) / 8];
            for (var i = 0; i < ROWS; i++) {
                if (i == 2) {
                    bitmap[0] |= 1 << 2;
                } else {
                    System.arraycopy(Conversions.bytes(uuid(i)), 0, data, i * 16, 16);
                }
            }
            return ok(FixedColumn.uuids("id", data, bitmap));
        }
        return ok(ListColumn.of("id", DataType.UUID, new ArrayList<Object>(expected()), true));
    }

    private static Table table(final Column ids) {
        return ok(Table.of("t", List.of(ids), new Schema(List.of(Field.of("id", DataType.UUID, true)))));
    }

    private static void stored(final SchemaElement element) {
        assertEquals(ParquetType.FIXED_LEN_BYTE_ARRAY, element.type());
        assertEquals(16, element.length());
        assertEquals(LogicalType.Tag.UUID, element.logical());
    }

    private Column read(final ParquetOptions options) {
        final var read = ok(new ParquetReader(options).read(storage, FILE, ScanOptions.defaults()));
        assertEquals(DataType.UUID, read.schema().fields().getFirst().type());
        final var column = assertInstanceOf(FixedColumn.class, read.column(0));
        assertEquals(DataType.UUID, column.type());
        return column;
    }

    @BeforeEach
    void setup() {
        storage = new MemoryStorage();
    }

    @Test
    void testWritten() {
        for (final var fixed : List.of(true, false)) {
            ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, FILE, table(ids(fixed))));
            stored(ok(Reader.footer(storage, FILE)).schema().get(1));
            assertEquals(expected(), read(ParquetOptions.defaults()).values(), "fixed " + fixed);
            final var pieces = new ArrayList<Column>();
            try (var batches = new ParquetReader(ParquetOptions.defaults()).batches(storage, FILE, 3,
                    ScanOptions.defaults())) {
                batches.forEach(batch -> pieces.add(assertInstanceOf(FixedColumn.class, ok(batch).column(0))));
            }
            assertEquals(expected(), ok(Column.concat(pieces)).values(), "fixed " + fixed);
            try (var file = ok(ParquetFile.open(storage, FILE, ParquetOptions.defaults()))) {
                assertEquals(expected(), ok(file.read(0, List.of("id"))).column(0).values());
            }
        }
    }

    /**
     * The boxed decode, which a tolerant read takes, gives the same UUIDs.
     */
    @Test
    void testTolerant() {
        ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, FILE, table(ids(true))));
        final var read = ok(new ParquetReader(ParquetOptions.builder().tolerate(true).build()).read(storage, FILE,
                ScanOptions.defaults()));
        assertEquals(expected(), read.column(0).values());
    }

    /**
     * A STRING field marked {@link ParquetWriter#UUID} writes the same column, which reads back as UUIDs; text that
     * is not a UUID is INVALID.
     */
    @Test
    void testText() {
        final var field = Field.of("id", DataType.STRING).withMetadata(Map.of(ParquetWriter.UUID, true));
        final var text = uuid(7).toString().toUpperCase();
        ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, FILE, ok(Table.rows("t",
                List.of(Map.of("id", text)), new Schema(List.of(field))))));
        stored(ok(Reader.footer(storage, FILE)).schema().get(1));
        assertEquals(List.of(uuid(7)), read(ParquetOptions.defaults()).values());
        failsWith(new ParquetWriter(ParquetOptions.defaults()).write(storage, FILE, ok(Table.rows("t",
                List.of(Map.of("id", "not a uuid")), new Schema(List.of(field))))), Kind.INVALID);
    }

    /**
     * Read and written again, the column is still of the UUID logical type.
     */
    @Test
    void testRewritten() {
        ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, FILE, table(ids(true))));
        final var read = ok(new ParquetReader(ParquetOptions.defaults()).read(storage, FILE, ScanOptions.defaults()));
        final var again = Location.parse("mem://test/again.parquet").value();
        ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, again, read));
        stored(ok(Reader.footer(storage, again)).schema().get(1));
        assertEquals(expected(), ok(new ParquetReader(ParquetOptions.defaults()).read(storage, again,
                ScanOptions.defaults())).column(0).values());
    }

    /**
     * pyarrow's file, its UUIDs dictionary-encoded: each value whole, in batches and through {@link ParquetFile},
     * whose bounds are UUIDs, and a filter by a {@link UUID} or its text keeps the one row group holding it.
     */
    @Test
    void testPyarrow() {
        final var fixture = Chunks.fixture("parquet/uuid_pyarrow.parquet");
        final var local = new LocalStorage();
        final var expected = Arrays.asList(UUID.fromString("00000000-0000-0000-0000-000000000001"),
                UUID.fromString("0fffffff-ffff-ffff-ffff-ffffffffffff"),
                UUID.fromString("f79c3e09-677c-4bbd-a479-3f349cb785e7"),
                UUID.fromString("ffffffff-ffff-ffff-ffff-fffffffffffe"), null);
        final var read = ok(new ParquetReader(ParquetOptions.defaults()).read(local, fixture, ScanOptions.defaults()));
        assertEquals(expected, assertInstanceOf(FixedColumn.class, read.column(1)).values());
        final var pieces = new ArrayList<Column>();
        try (var batches = new ParquetReader(ParquetOptions.defaults()).batches(local, fixture, 3,
                ScanOptions.defaults())) {
            batches.forEach(batch -> pieces.add(ok(batch).column(1)));
        }
        assertEquals(expected, ok(Column.concat(pieces)).values());
        try (var file = ok(ParquetFile.open(local, fixture, ParquetOptions.defaults()))) {
            assertInstanceOf(UUID.class, file.groups().getFirst().bounds().get("u").min());
            for (final var value : List.<Object>of(expected.get(2), expected.get(2).toString())) {
                final var kept = ok(file.groups(RowFilter.compare("u", FilterOp.EQ, value)));
                assertEquals(List.of(1), kept.stream().map(ParquetFile.Group::index).toList(), value.toString());
            }
        }
    }

    /**
     * One 8,192-row group of six UUID columns: six {@link FixedColumn}s, each holding its values in one buffer of
     * 8,192 x 16 bytes rather than an object a value.
     */
    @Test
    void testSix() {
        final var rows = 8192;
        final var columns = new ArrayList<Column>();
        final var fields = new ArrayList<Field>();
        for (var c = 0; c < 6; c++) {
            final var data = new byte[rows * 16];
            for (var i = 0; i < data.length; i++) {
                data[i] = (byte) (i * 31 + c);
            }
            columns.add(ok(FixedColumn.uuids("u" + c, data, null)));
            fields.add(Field.of("u" + c, DataType.UUID, false));
        }
        ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, FILE, ok(Table.of("t", columns,
                new Schema(fields)))));
        final var read = ok(new ParquetReader(ParquetOptions.defaults()).read(storage, FILE, ScanOptions.defaults()));
        assertEquals(6, read.width());
        for (var c = 0; c < 6; c++) {
            final var column = assertInstanceOf(FixedColumn.class, read.column(c));
            assertEquals((long) rows * 16, column.memory(), column.name());
            assertEquals(columns.get(c).values(), column.values(), column.name());
        }
    }
}
