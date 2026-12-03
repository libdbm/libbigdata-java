package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactReader;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactWriter;
import com.libdbm.bigdata.format.parquet.internal.thrift.ConvertedType;
import com.libdbm.bigdata.format.parquet.internal.thrift.FileMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.KeyValue;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * An INTERVAL column in Parquet: written as an unannotated {@code FIXED_LEN_BYTE_ARRAY(16)} listed in the key-value
 * metadata {@code libbigdata.interval}, read back as INTERVAL, flat and nested; a 16-byte column the metadata does
 * not list stays BINARY; and Parquet's 12-byte INTERVAL converted type, as DuckDB writes it, read as intervals.
 */
class IntervalTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final ParquetReader READER = new ParquetReader(ParquetOptions.defaults());

    private static final ParquetWriter WRITER = new ParquetWriter(ParquetOptions.defaults());

    @TempDir
    private Path directory;

    private static Column column(final String name, final DataType type, final Object... values) {
        return ok(ListColumn.of(name, type, Arrays.asList(values), true));
    }

    private static Table read(final Location location) {
        return ok(READER.read(LOCAL, location, ScanOptions.defaults()));
    }

    /**
     * The footer of the Parquet file {@code bytes}, as written, before the reader marks any column.
     */
    private static FileMetaData footer(final byte[] bytes) {
        final var length = ByteBuffer.wrap(bytes, bytes.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        final var start = bytes.length - 8 - length;
        return FileMetaData.read(new CompactReader(Arrays.copyOfRange(bytes, start, start + length)));
    }

    /**
     * {@code bytes} with each schema element passed through {@code change} and the key-value {@code metadata}.
     */
    private static byte[] patched(final byte[] bytes, final UnaryOperator<SchemaElement> change,
            final List<KeyValue> metadata) {
        final var length = ByteBuffer.wrap(bytes, bytes.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        final var start = bytes.length - 8 - length;
        final var before = footer(bytes);
        final var writer = new CompactWriter();
        new FileMetaData(before.version(), before.schema().stream().map(change).toList(), before.rows(),
                before.groups(), metadata, before.creator(), before.orders()).write(writer);
        final var after = writer.bytes();
        return ByteBuffer.allocate(start + after.length + 8).order(ByteOrder.LITTLE_ENDIAN).put(bytes, 0, start)
                .put(after).putInt(after.length).put("PAR1".getBytes(StandardCharsets.US_ASCII)).array();
    }

    /**
     * A table of one BINARY column {@code b} written as {@code fixed[width]}, its values {@code values}.
     */
    private static Table fixed(final int width, final byte[]... values) {
        final var field = Field.of("b", DataType.BINARY, true).withMetadata(Map.of(ParquetWriter.FIXED, width));
        return ok(Table.of("t", List.of(column("b", DataType.BINARY, (Object[]) values)),
                new Schema(List.of(field))));
    }

    private Location file(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    @Test
    void testAnIntervalColumnIsAnUnannotatedFixed16ListedInTheMetadata() throws IOException {
        final var location = file("t.parquet");
        final var table = ok(Table.of("t", List.of(column("x", DataType.INTERVAL, new Interval(1, -2, 3), null,
                new Interval(-14, 30, -5_400_000_001L))), new Schema(
                        List.of(Field.of("x", DataType.INTERVAL,
                                true)))));
        ok(WRITER.write(LOCAL, location, table));
        final var footer = footer(Files.readAllBytes(directory.resolve("t.parquet")));
        final var element = footer.schema().get(1);
        assertEquals(ParquetType.FIXED_LEN_BYTE_ARRAY, element.type());
        assertEquals(16, element.length());
        assertNull(element.converted());
        assertNull(element.logical());
        assertEquals(new KeyValue("libbigdata.interval", "[[\"x\"]]"), footer.metadata().getLast());
        final var read = read(location).column("x").value().orElseThrow();
        assertEquals(DataType.INTERVAL, read.type());
        assertEquals(table.column(0).values(), read.values());
    }

    @Test
    void testNestedIntervalsAreListedByTheirPaths() throws IOException {
        final var fields = List.of(Field.nested("s", DataType.STRUCT, List.of(Field.of("iv", DataType.INTERVAL, true),
                Field.of("n", DataType.INT64, true))),
                Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.INTERVAL, true))),
                Field.nested("m", DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT,
                        List.of(Field.of("key", DataType.STRING, false), Field.of("value", DataType.INTERVAL, true)))
                        .withNullable(false))));
        final var day = new Interval(0, 1, 0);
        final var struct = new LinkedHashMap<String, Object>();
        struct.put("iv", day);
        struct.put("n", 1L);
        final var map = new LinkedHashMap<Object, Object>();
        map.put("k", new Interval(2, 0, 5));
        final var table = ok(Table.of("t", List.of(column("s", DataType.STRUCT, struct, null),
                column("l", DataType.LIST, Arrays.asList(day, null), List.of()),
                column("m", DataType.MAP, map, null)), new Schema(fields)));
        final var location = file("n.parquet");
        ok(WRITER.write(LOCAL, location, table));
        assertEquals("[[\"s\",\"iv\"],[\"l\",\"list\",\"element\"],[\"m\",\"key_value\",\"value\"]]",
                footer(Files.readAllBytes(directory.resolve("n.parquet"))).metadata().getLast().value());
        final var read = read(location);
        for (var i = 0; i < 3; i++) {
            assertEquals(table.column(i).values(), read.column(i).values(), fields.get(i).name());
        }
    }

    @Test
    void testASixteenByteColumnTheMetadataDoesNotListStaysBinary() throws IOException {
        final var bytes = new byte[16];
        bytes[4] = 1;
        final var location = file("b.parquet");
        ok(WRITER.write(LOCAL, location, fixed(16, bytes)));
        assertEquals(DataType.BINARY, read(location).column("b").value().orElseThrow().type());
        // Listed, but annotated: it keeps its own type.
        final var path = directory.resolve("b.parquet");
        final var listed = List.of(new KeyValue("libbigdata.interval", "[[\"b\"]]"));
        Files.write(path, patched(Files.readAllBytes(path), element -> "b".equals(element.name())
                ? element.withConverted(ConvertedType.UTF8) : element, listed));
        assertEquals(DataType.STRING, read(location).column("b").value().orElseThrow().type());
        // Annotated INTERVAL by the file at 16 bytes and not listed: not Parquet's form, so binary.
        ok(WRITER.write(LOCAL, location, fixed(16, bytes)));
        Files.write(path, patched(Files.readAllBytes(path), element -> "b".equals(element.name())
                ? element.withConverted(ConvertedType.INTERVAL) : element, List.of()));
        assertEquals(DataType.BINARY, read(location).column("b").value().orElseThrow().type());
    }

    @Test
    void testAListThatIsNotAJSONListOfPathsIsCorrupt() throws IOException {
        final var location = file("c.parquet");
        final var path = directory.resolve("c.parquet");
        for (final var value : List.of("x", "[\"b\"]", "[[1]]")) {
            ok(WRITER.write(LOCAL, location, fixed(16, new byte[16])));
            Files.write(path, patched(Files.readAllBytes(path), UnaryOperator.identity(),
                    List.of(new KeyValue("libbigdata.interval", value))));
            failsWith(READER.read(LOCAL, location, ScanOptions.defaults()), Kind.CORRUPT,
                    "Parquet metadata libbigdata.interval is not a JSON list of paths");
        }
    }

    @Test
    void testParquetsTwelveByteIntervalReadsAsAnInterval() throws IOException {
        // DuckDB's file: months, days and milliseconds 0, 1 and 2 days.
        final var duck = read(Chunks.fixture("duckdb_interval.parquet")).column("d").value().orElseThrow();
        assertEquals(DataType.INTERVAL, duck.type());
        assertEquals(List.of(new Interval(0, 0, 0), new Interval(0, 1, 0), new Interval(0, 2, 0)), duck.values());
        // Unsigned fields, and milliseconds read as micros; months past 32 bits have no interval.
        final var location = file("p.parquet");
        final var path = directory.resolve("p.parquet");
        final var value = ByteBuffer.allocate(12).order(ByteOrder.LITTLE_ENDIAN).putInt(14).putInt(3).putInt(-1)
                .array();
        ok(WRITER.write(LOCAL, location, fixed(12, value)));
        Files.write(path, patched(Files.readAllBytes(path), element -> "b".equals(element.name())
                ? element.withConverted(ConvertedType.INTERVAL) : element, List.of()));
        assertEquals(List.of(new Interval(14, 3, 4_294_967_295_000L)),
                read(location).column("b").value().orElseThrow().values());
        final var wide = ByteBuffer.allocate(12).order(ByteOrder.LITTLE_ENDIAN).putInt(-1).putInt(0).putInt(0)
                .array();
        ok(WRITER.write(LOCAL, location, fixed(12, wide)));
        Files.write(path, patched(Files.readAllBytes(path), element -> "b".equals(element.name())
                ? element.withConverted(ConvertedType.INTERVAL) : element, List.of()));
        failsWith(READER.read(LOCAL, location, ScanOptions.defaults()), Kind.CORRUPT,
                "INTERVAL of 4294967295 months and 0 days is past 32 bits");
    }

    /**
     * Interop: pyarrow reads a file written here, its interval column a 16-byte binary one.
     */
    @Test
    @Timeout(120)
    void testPyarrowReadsAnIntervalColumnAsSixteenByteBinary() throws IOException, InterruptedException {
        final var location = file("i.parquet");
        ok(WRITER.write(LOCAL, location, ok(Table.of("t", List.of(column("x", DataType.INTERVAL,
                new Interval(1, -2, 3), null)), new Schema(List.of(Field.of("x", DataType.INTERVAL, true)))))));
        final var command = new ArrayList<>(List.of("python3", "-I", "-c", """
                import sys, pyarrow.parquet as pq
                table = pq.read_table(sys.argv[1])
                print(table.schema.field('x').type)
                print([None if v is None else v.hex() for v in table.column('x').to_pylist()])
                print(pq.ParquetFile(sys.argv[1]).metadata.metadata[b'libbigdata.interval'].decode())
                """, location.path()));
        final Process process;
        try {
            final var probe = new ProcessBuilder("python3", "-I", "-c", "import pyarrow").redirectErrorStream(true)
                    .redirectOutput(Redirect.DISCARD).start();
            assumeTrue(probe.waitFor() == 0, "python3 with pyarrow not available");
            process = new ProcessBuilder(command).redirectErrorStream(true).start();
        } catch (final IOException error) {
            assumeTrue(false, "python3 not available: " + error.getMessage());
            return;
        }
        process.getOutputStream().close();
        final var output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, process.waitFor(), output);
        assertEquals(List.of("fixed_size_binary[16]", "['01000000feffffff0300000000000000', None]", "[[\"x\"]]"),
                output.lines().toList());
    }
}
