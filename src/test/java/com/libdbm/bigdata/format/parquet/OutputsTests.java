package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Version;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.Tag;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The Parquet writer writes only files a reader opens: a table with no columns is INVALID with no file, and a column
 * of only NULLs is written as INT32 under the UNKNOWN (Null) logical type, as pyarrow writes it, and reads back as
 * INT32 nulls. And its outputs: FIXED_LEN_BYTE_ARRAY columns get min and max in their order, every chunk lists RLE,
 * and {@code created_by} names this library's version in the form parquet-mr reads.
 */
class OutputsTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    /**
     * parquet-mr's {@code VersionParser}.
     */
    private static final Pattern PARSER = Pattern.compile(
            "^(.*?)\\s+version\\s*(?:([^(]*?)\\s*(?:\\(\\s*build\\s*([^)]*?)\\s*\\))?)?$");

    @TempDir
    Path directory;

    private static Table table(final Field field, final List<Object> values) {
        return ok(Table.of("t", List.of(ok(ListColumn.of(field.name(), field.type(), values, true))),
                ok(Schema.of(List.of(field)))));
    }

    private static ColumnMetaData chunk(final Location location) {
        return ok(Reader.footer(LOCAL, location)).groups().getFirst().columns().getFirst().metadata();
    }

    private Location write(final Table table) {
        final var location = Location.file(directory.resolve("t.parquet").toString());
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, location, table));
        return location;
    }

    @Test
    void testANULLListElementUnderARequiredElement() {
        final var field = Field.nested("s", DataType.LIST, List.of(Field.of("element", DataType.INT64, false)));
        // Refused by the table itself (core's Columns.validate walks nested children), so no writer sees it.
        failsWith(Table.of("t", List.of(ok(ListColumn.of("s", DataType.LIST, List.of(Arrays.asList(1L, null)),
                true))), new Schema(List.of(field))), Kind.INVALID,
                "Column s contains nulls but schema field s.element is declared non-nullable");
    }

    @Test
    void testATableWithNoColumns() {
        final var location = Location.file(directory.resolve("c.parquet").toString());
        failsWith(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, location,
                ok(Table.of("t", List.of(), ok(Schema.of(List.of()))))), Kind.INVALID, "at least one column");
        assertFalse(Files.exists(directory.resolve("c.parquet")));
    }

    @Test
    void testAColumnOfOnlyNullsIsInt32UnderTheNullLogicalType() {
        final var location = Location.file(directory.resolve("n.parquet").toString());
        final List<Column> columns = List.of(ok(ListColumn.of("n", DataType.NULL, Arrays.asList(null, null))),
                ok(ListColumn.of("i", DataType.INT64, List.of(1L, 2L))));
        final var table = ok(Table.of("t", columns, ok(Schema.of(List.of(Field.of("n", DataType.NULL),
                Field.of("i", DataType.INT64))))));
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, location, table));
        final var element = ok(Reader.footer(LOCAL, location)).schema().get(1);
        assertEquals(ParquetType.INT32, element.type());
        assertEquals(Tag.UNKNOWN, element.logical());
    }

    @Test
    void testAFIXEDLENBYTEARRAYDecimalHasSignedMinAndMax() {
        final var field = Field.decimal("d", 30, 2);
        final var location = write(table(field, Arrays.asList(BigInteger.valueOf(325), BigInteger.valueOf(-500),
                null, BigInteger.valueOf(10000))));
        final var chunk = chunk(location);
        assertEquals(ParquetType.FIXED_LEN_BYTE_ARRAY, chunk.type());
        final var stats = chunk.statistics();
        assertArrayEquals(ok(Conversions.bytes(BigInteger.valueOf(-500), 13, false)), stats.minValue());
        assertArrayEquals(ok(Conversions.bytes(BigInteger.valueOf(10000), 13, false)), stats.maxValue());
        assertEquals(1L, stats.nulls());
    }

    @Test
    void testAUUIDColumnHasUnsignedMinAndMax() {
        final var field = Field.of("u", DataType.STRING).withMetadata(Map.of(ParquetWriter.UUID, true));
        final var stats = chunk(write(table(field, List.of("f0000000-0000-0000-0000-000000000000",
                "10000000-0000-0000-0000-000000000000")))).statistics();
        assertEquals(0x10, stats.minValue()[0] & 0xff);
        assertEquals(0xf0, stats.maxValue()[0] & 0xff);
    }

    @Test
    void testCreatedByNamesTheVersionAsParquetMrReadsIt() {
        final var metadata = ok(Reader.footer(LOCAL, write(ok(Table.rows("t", List.of(Map.of("v", 1L)))))));
        final var parsed = PARSER.matcher(metadata.creator());
        assertTrue(parsed.matches(), metadata.creator());
        assertEquals("libbigdata", parsed.group(1));
        assertEquals(Version.VALUE, parsed.group(2));
        assertTrue(Pattern.compile("^\\d+\\.\\d+\\.\\d+").matcher(parsed.group(2)).find());
        final var keys = new HashMap<String, String>();
        metadata.metadata().forEach(entry -> keys.put(entry.key(), entry.value()));
        assertEquals(Version.VALUE, keys.get("writer.version"));
    }

    /**
     * The version written is the project version of {@code pom.xml}.
     */
    @Test
    void testTheVersionIsTheOnePomXmlNames() throws IOException {
        final var pom = Files.readString(Path.of("pom.xml"));
        final var project = Pattern.compile("<artifactId>libbigdata</artifactId>\\s*<version>([^<]+)</version>")
                .matcher(pom);
        assertTrue(project.find());
        assertEquals(project.group(1), Version.VALUE);
    }

    @Test
    void testAFIXEDLENBYTEARRAYDecimalReadsBack() {
        final var location = write(table(Field.decimal("d", 30, 2), List.of(BigInteger.valueOf(-500))));
        final var back = ok(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, location,
                ScanOptions.defaults()));
        assertEquals(List.of(BigInteger.valueOf(-500)), back.column("d").value().orElseThrow().values());
    }
}
