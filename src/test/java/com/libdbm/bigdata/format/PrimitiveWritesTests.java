package com.libdbm.bigdata.format;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.arrow.ArrowWriter;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.avro.AvroReader;
import com.libdbm.bigdata.format.avro.AvroWriter;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVWriter;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Each writer writes the same file from a table of primitive date,
 * timestamp, time and decimal columns as from the same table of boxed {@link ListColumn}s. A file a writer stamps
 * with a random marker, an id or the time is compared with those fields set equal. The Parquet writer's test is
 * {@code format.parquet.BuffersTests}.
 */
class PrimitiveWritesTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    @TempDir
    Path directory;

    /**
     * A date, a timestamp, a time, an INT64 decimal and an INT32 decimal, a value null one row in five.
     */
    private static Table primitive() {
        final var fields = List.of(Field.of("d", DataType.DATE), Field.of("ts", DataType.TIMESTAMP),
                Field.of("t", DataType.TIME), Field.decimal("m", 18, 3), Field.decimal("n", 9, 2));
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 300; i++) {
            final var row = new HashMap<String, Object>();
            final var empty = i % 5 == 3;
            row.put("d", empty ? null : Instant.ofEpochSecond((i - 150) * 86_400L * 37));
            row.put("ts", empty ? null : Instant.ofEpochSecond(i * 98_765L - 4_000_000L, (i % 7) * 1000L));
            row.put("t", empty ? null : Duration.ofSeconds(i * 271L).plusNanos(i * 1000L));
            row.put("m", empty ? null : BigInteger.valueOf((i - 150) * 123_456_789_012L));
            row.put("n", empty ? null : BigInteger.valueOf((i - 150) * 98_765L));
            rows.add(row);
        }
        final var table = ok(Table.rows("t", rows, new Schema(fields)));
        for (final var column : table.columns()) {
            assertTrue(Internals.access().primitive(column), column.name());
        }
        return table;
    }

    /**
     * {@code table} with each column a {@link ListColumn} of its values.
     */
    private static Table boxed(final Table table) {
        final var columns = new ArrayList<Column>();
        for (final var column : table.columns()) {
            columns.add(ok(ListColumn.of(column.name(), column.type(), column.values(), column.nullable())));
        }
        final var out = ok(Table.of(table.name(), columns, table.schema()));
        for (final var column : out.columns()) {
            assertFalse(Internals.access().primitive(column), column.name());
        }
        return out;
    }

    private static byte[] read(final Path path) {
        try {
            return Files.readAllBytes(path);
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * {@code bytes} with every occurrence of its last 16 bytes, an Avro file's sync marker, set to zeros.
     */
    private static byte[] unsynced(final byte[] bytes) {
        final var out = bytes.clone();
        final var marker = Arrays.copyOfRange(bytes, bytes.length - 16, bytes.length);
        for (var i = 0; i + 16 <= out.length; i++) {
            if (Arrays.equals(out, i, i + 16, marker, 0, 16)) {
                Arrays.fill(out, i, i + 16, (byte) 0);
            }
        }
        return out;
    }

    /**
     * Every file under {@code left} is the file at the same place under {@code right}, ids and times aside: a Parquet
     * file byte for byte, an Avro file as its rows, any other as its text, each with its ids, paths and times set
     * equal.
     */
    private static void same(final Path left, final Path right) {
        final var lefts = files(left);
        final var rights = files(right);
        assertEquals(lefts.stream().map(path -> normal(left.relativize(path).toString(), left)).toList(),
                rights.stream().map(path -> normal(right.relativize(path).toString(), right)).toList());
        assertFalse(lefts.isEmpty());
        for (var i = 0; i < lefts.size(); i++) {
            final var name = lefts.get(i).getFileName().toString();
            if (name.endsWith(".parquet")) {
                assertArrayEquals(read(rights.get(i)), read(lefts.get(i)), name);
            } else if (name.endsWith(".avro")) {
                assertEquals(normal(rows(rights.get(i)), right), normal(rows(lefts.get(i)), left), name);
            } else {
                assertEquals(normal(new String(read(rights.get(i)), StandardCharsets.UTF_8), right),
                        normal(new String(read(lefts.get(i)), StandardCharsets.UTF_8), left), name);
            }
        }
    }

    /**
     * The regular files under {@code root}, in the order of their names with ids set equal.
     */
    private static List<Path> files(final Path root) {
        try (Stream<Path> walk = Files.walk(root)) {
            return walk.filter(Files::isRegularFile)
                    .sorted((a, b) -> normal(root.relativize(a).toString(), root)
                            .compareTo(normal(root.relativize(b).toString(), root)))
                    .toList();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * The rows of the Avro file at {@code path}, a binary value as its hex.
     */
    private static String rows(final Path path) {
        final var table = ok(new AvroReader(AvroOptions.defaults()).read(LOCAL, Location.file(path.toString()),
                ScanOptions.defaults()));
        return table.rows().stream().map(PrimitiveWritesTests::text).toList().toString();
    }

    private static String text(final Object value) {
        return switch (value) {
            case byte[] bytes -> HexFormat.of().formatHex(bytes);
            case Map<?, ?> map -> map.entrySet().stream().map(entry -> entry.getKey() + "=" + text(entry.getValue()))
                    .toList().toString();
            case List<?> list -> list.stream().map(PrimitiveWritesTests::text).toList().toString();
            case null -> "null";
            default -> value.toString();
        };
    }

    /**
     * {@code text} with {@code root} as ROOT, every UUID as UUID, every number of 10 digits or more as N, and a
     * manifest's length as N, since the manifest holds the random snapshot id as a variable-length integer.
     */
    private static String normal(final String text, final Path root) {
        return text.replace(root.toUri().toString(), "ROOT/").replace(root.toString(), "ROOT")
                .replaceAll("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "UUID")
                .replaceAll("\\d{10,}", "N").replaceAll("manifest_length=\\d+", "manifest_length=N");
    }

    /**
     * The bytes {@code write} puts at a file named {@code name}, for the primitive table and the boxed one.
     */
    private List<byte[]> both(final String name, final BiConsumer<Location, Table> write) {
        final var table = primitive();
        final var out = new ArrayList<byte[]>();
        for (final var source : List.of(table, boxed(table))) {
            final var path = directory.resolve(out.size() + name);
            write.accept(Location.file(path.toString()), source);
            out.add(read(path));
        }
        return out;
    }

    @Test
    void testArrowWritesTheSameBytes() {
        final var files = both("t.arrow",
                (at, table) -> ok(new ArrowWriter(ArrowOptions.defaults()).write(LOCAL, at, table)));
        assertArrayEquals(files.getLast(), files.getFirst());
    }

    /**
     * The file's random sync marker, its last 16 bytes, is set to zeros wherever it occurs.
     */
    @Test
    void testAvroWritesTheSameBytes() {
        final var files = both("t.avro",
                (at, table) -> ok(new AvroWriter(AvroOptions.defaults()).write(LOCAL, at, table)));
        assertArrayEquals(unsynced(files.getLast()), unsynced(files.getFirst()));
    }

    @Test
    void testCSVWritesTheSameBytes() {
        final var files = both("t.csv",
                (at, table) -> ok(new CSVWriter(CSVOptions.defaults()).write(LOCAL, at, table)));
        assertArrayEquals(files.getLast(), files.getFirst());
    }

    @Test
    void testJSONWritesTheSameBytes() {
        final var files = both("t.json",
                (at, table) -> ok(new JSONWriter(JSONOptions.defaults()).write(LOCAL, at, table)));
        assertArrayEquals(files.getLast(), files.getFirst());
    }

    /**
     * The data files byte for byte; the log with its ids and times set equal.
     */
    @Test
    void testDeltaWritesTheSameFiles() {
        final var table = primitive();
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, Location.file(directory.resolve("a").toString()),
                table));
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, Location.file(directory.resolve("b").toString()),
                boxed(table)));
        same(directory.resolve("a"), directory.resolve("b"));
    }

    /**
     * The data files byte for byte; the metadata and the manifests with their ids, paths and times set equal.
     */
    @Test
    void testIcebergWritesTheSameFiles() {
        final var table = primitive();
        ok(new IcebergWriter(IcebergOptions.defaults()).write(LOCAL,
                Location.file(directory.resolve("a").toString()), table));
        ok(new IcebergWriter(IcebergOptions.defaults()).write(LOCAL,
                Location.file(directory.resolve("b").toString()), boxed(table)));
        same(directory.resolve("a"), directory.resolve("b"));
    }
}
