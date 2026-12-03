package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.iceberg.internal.Schemas;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.format.parquet.internal.reader.Footer;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimestampType;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.TimeUnit;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * Iceberg type names and the types an append and a new table take: the type names, a data file of the wrong type being
 * corrupt, naming the column, and a schema nested past 100 levels; an append to another engine's {@code decimal(12, 2)}
 * and {@code fixed[n]} columns, a value of another length refused; a copied {@code uuid} or {@code fixed[n]} column
 * declared as it was; Parquet's fixed-length marker, nested too. The interop counterpart is {@link TypesInteropTests}.
 */
@Timeout(60)
class TypesTests {

    private static final LocalStorage STORAGE = new LocalStorage();
    private static final IcebergWriter WRITER = new IcebergWriter(IcebergOptions.defaults());
    private static final IcebergReader READER = new IcebergReader(IcebergOptions.defaults());

    private Path path;
    private Location root;

    /**
     * Changes the current schema's fields of the table at {@code at} in place.
     */
    @SuppressWarnings("unchecked")
    private static void retype(final Path at, final Consumer<List<Map<String, Object>>> change) {
        Tables.patch(at, metadata -> {
            for (final var schema : (List<Map<String, Object>>) metadata.get("schemas")) {
                if (schema.get("schema-id").equals(metadata.get("current-schema-id"))) {
                    change.accept((List<Map<String, Object>>) schema.get("fields"));
                }
            }
        });
    }

    /**
     * The current schema's fields of the newest metadata of the table at {@code at}.
     */
    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> fields(final Path at) {
        try {
            final var metadata = (Map<String, Object>) ok(JSON.parse(Files.readString(Tables.latest(at)), true));
            for (final var schema : (List<Map<String, Object>>) metadata.get("schemas")) {
                if (schema.get("schema-id").equals(metadata.get("current-schema-id"))) {
                    return (List<Map<String, Object>>) schema.get("fields");
                }
            }
            throw new AssertionError("no current schema");
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    static Stream<Arguments> malformed() {
        return Stream.of(Arguments.of("a decimal without a scale", "decimal(10)", "\"decimal(10)\""),
                Arguments.of("a fixed without a length", "fixed", "\"fixed\""),
                Arguments.of("a type that is neither text nor an object", 42L, "42"),
                Arguments.of("an object of an unknown kind", Map.of("type", "blob"), "{\"type\":\"blob\"}"));
    }

    /**
     * Metadata where a key has the wrong shape is corrupt, naming the key, in seven runs.
     */
    @SuppressWarnings("unchecked")
    static Stream<Arguments> shapes() {
        return Stream.of(
                Arguments.of("schemas is a number", "schemas", (Consumer<Map<String, Object>>) json -> json.put(
                        "schemas", 5L)),
                Arguments.of("current-schema-id is text", "current-schema-id",
                        (Consumer<Map<String, Object>>) json -> json.put("current-schema-id", "x")),
                Arguments.of("properties is a list", "properties",
                        (Consumer<Map<String, Object>>) json -> json.put("properties", List.of(1L))),
                Arguments.of("snapshots holds a number", "snapshots",
                        (Consumer<Map<String, Object>>) json -> json.put("snapshots", List.of(1L))),
                Arguments.of("a field has no id", "id",
                        (Consumer<Map<String, Object>>) json -> ((List<Map<String, Object>>) ((List<Map<String, Object>>) json
                                .get("schemas")).getFirst().get("fields"))
                                .getFirst().put("id", null)),
                Arguments.of("a manifest list is a number", "manifest-list",
                        (Consumer<Map<String, Object>>) json -> ((List<Map<String, Object>>) json.get("snapshots"))
                                .getFirst().put("manifest-list", 5L)),
                Arguments.of("a partition spec id is text", "spec-id",
                        (Consumer<Map<String, Object>>) json -> ((List<Map<String, Object>>) json
                                .get("partition-specs")).getFirst().put("spec-id", "x")));
    }

    /**
     * A list nested {@code depth} levels around an int.
     */
    private static Object lists(final int depth) {
        Object type = "int";
        for (var i = depth; i > 0; i--) {
            type = Map.of("type", "list", "element-id", 1000L + i, "element-required", false, "element", type);
        }
        return type;
    }

    @BeforeEach
    void setup(@TempDir final Path temporary) {
        path = temporary.resolve("t");
        root = Location.file(path.toString());
    }

    @ParameterizedTest(name = "{0} is corrupt, naming the column")
    @MethodSource("malformed")
    void testIsCorruptNamingTheColumn(final String name, final Object type, final String written) {
        ok(WRITER.write(STORAGE, root, ok(Table.rows("t", List.of(Map.<String, Object>of("id", 1L))))));
        retype(path, fields -> fields.getFirst().put("type", type));
        failsWith(READER.read(STORAGE, root, ScanOptions.defaults()), Kind.CORRUPT,
                "Malformed Iceberg type " + written + " for column \"id\"");
    }

    /**
     * On a read and an append alike, never a Java cast's text.
     */
    @ParameterizedTest(name = "metadata where {0} is corrupt, naming the key")
    @MethodSource("shapes")
    void testMetadataWhereIsCorruptNamingTheKey(final String label, final String key,
            final Consumer<Map<String, Object>> change) {
        ok(WRITER.write(STORAGE, root, ok(Table.rows("t", List.of(Map.<String, Object>of("id", 1L, "s", "a"))))));
        Tables.patch(path, change);
        final var reference = Pattern.compile("is not a subtype|type '|Stack Overflow|Null check|_Map<|ClassCast");
        for (final var result : List.of(READER.read(STORAGE, root, ScanOptions.defaults()), WRITER.write(STORAGE,
                root, ok(Table.rows("t", List.of(Map.<String, Object>of("id", 2L, "s", "b"))))))) {
            failsWith(result, Kind.CORRUPT, "\"" + key + "\"");
            assertFalse(reference.matcher(result.error().message()).find());
        }
    }

    /**
     * A rewrite of a timestamp column keeps it at local time: a copy-on-write UPDATE writes the column as the table
     * declares it, not adjusted to UTC.
     */
    @Test
    void testARewriteOfATimestampColumnKeepsItAtLocalTime() {
        final var at = Instant.parse("2021-03-04T05:06:07Z");
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64), Field.of("at", DataType.TIMESTAMP)));
        ok(WRITER.write(STORAGE, root, ok(Table.rows("t", List.of(Map.<String, Object>of("id", 1L, "at", at)),
                schema))));
        retype(path, fields -> fields.get(1).put("type", "timestamp"));
        Tables.properties(path, Map.of("write.update.mode", "copy-on-write"));
        final var before = data();
        ok(new IcebergMutations(STORAGE, root, IcebergOptions.defaults()).update(rows -> BoolColumn.of("w",
                Collections.nCopies(rows.size(), true)), Map.of("id",
                        rows -> Columns.values("id", DataType.INT64,
                                List.of(7L))),
                null));
        final var added = data().stream().filter(file -> !before.contains(file) && !file.toString()
                .contains("deletes")).toList();
        assertEquals(1, added.size());
        final var element = ok(Footer.read(STORAGE, Location.file(added.getFirst().toString()))).schema().stream()
                .filter(column -> "at".equals(column.name())).findFirst().orElseThrow();
        assertEquals(new TimestampType(false, TimeUnit.MICROS), element.logical());
        assertEquals(List.of(Map.of("id", 7L, "at", at)), ok(READER.read(STORAGE, root, ScanOptions.defaults()))
                .rows());
    }

    @Test
    void testASchemaNestedDeeperThan100LevelsIsCorrupt() {
        final var at = Map.of("fields", List.of(Map.of("id", 1L, "name", "deep", "required", false, "type",
                lists(100))));
        assertEquals(DataType.LIST, Schemas.parse(at).fields().getFirst().type());
        final var past = Map.of("fields", List.of(Map.of("id", 1L, "name", "deep", "required", false, "type",
                lists(101))));
        failsWith(Malformed.capture(() -> Schemas.parse(past)), Kind.CORRUPT,
                "Iceberg schema nests deeper than 100 levels");
    }

    @Test
    void testADecimalTypeWrittenWithSpacesTakesAnAppend() {
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64), Field.decimal("d", 12, 2)));
        ok(WRITER.write(STORAGE, root, ok(Table.rows("t", List.of(Map.<String, Object>of("id", 1L, "d",
                new BigDecimal("1.50"))), schema))));
        retype(path, fields -> fields.get(1).put("type", "decimal( 12 , 2 )"));
        ok(WRITER.write(STORAGE, root, ok(Table.rows("t", List.of(Map.<String, Object>of("id", 2L, "d",
                new BigDecimal("2.25"))), schema))));
        assertEquals(2, ok(READER.read(STORAGE, root, ScanOptions.defaults())).size());
    }

    /**
     * A table of {@code id} and a BINARY {@code f} declared {@code fixed[4]}, as another engine writes one.
     */
    private Schema fixed() {
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64), Field.of("f", DataType.BINARY)));
        ok(WRITER.write(STORAGE, root, ok(Table.rows("t", List.of(Map.<String, Object>of("id", 1L, "f",
                new byte[]{9, 9, 9, 9})), schema))));
        retype(path, fields -> fields.get(1).put("type", "fixed[4]"));
        return schema;
    }

    @Test
    void testAFixedColumnTakesBinaryOfItsLengthWrittenFixed() {
        final var schema = fixed();
        final var before = data();
        ok(WRITER.write(STORAGE, root, ok(Table.rows("t", List.of(Map.<String, Object>of("id", 2L, "f",
                new byte[]{1, 2, 3, 4})), schema))));
        final var added = data().stream().filter(file -> !before.contains(file)).toList();
        assertEquals(1, added.size());
        final var element = ok(Footer.read(STORAGE, Location.file(added.getFirst().toString()))).schema().stream()
                .filter(column -> "f".equals(column.name())).findFirst().orElseThrow();
        assertEquals(ParquetType.FIXED_LEN_BYTE_ARRAY, element.type());
        assertEquals(4, element.length());
        final var rows = ok(READER.read(STORAGE, root, ScanOptions.defaults())).rows();
        assertArrayEquals(new byte[]{1, 2, 3, 4}, (byte[]) rows.stream().filter(row -> row.get("id").equals(2L))
                .findFirst().orElseThrow().get("f"));
        failsWith(WRITER.write(STORAGE, root, ok(Table.rows("t", List.of(Map.<String, Object>of("id", 3L, "f",
                new byte[]{1})), schema))), Kind.INVALID, "Column \"f\" is fixed[4], and a value is 1 bytes");
    }

    @Test
    void testACopiedUUIDOrFixedColumnIsDeclaredAsItWas() {
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64), Field.of("f", DataType.BINARY),
                Field.of("u", DataType.STRING)));
        ok(WRITER.write(STORAGE, root, ok(Table.rows("t", List.of(Map.<String, Object>of("id", 1L, "f",
                new byte[]{1, 2, 3, 4}, "u", "00000000-0000-0000-0000-000000000001")), schema))));
        retype(path, fields -> {
            fields.get(1).put("type", "fixed[4]");
            fields.get(2).put("type", "uuid");
        });
        final var copy = path.resolveSibling("copy");
        ok(WRITER.write(STORAGE, Location.file(copy.toString()), ok(READER.read(STORAGE, root,
                ScanOptions.defaults()))));
        assertEquals(List.of("long", "fixed[4]", "uuid"), fields(copy).stream().map(field -> field.get("type"))
                .toList());
        assertEquals(1, ok(READER.read(STORAGE, Location.file(copy.toString()), ScanOptions.defaults())).size());
    }

    /**
     * Parquet's fixed-length marker, at the top level and on a list's element.
     */
    @Test
    @SuppressWarnings("unchecked")
    void testTheParquetFixedMarkerWritesFixedLengthBytesNestedToo() {
        final var schema = new Schema(List.of(Field.of("f", DataType.BINARY).withMetadata(Map.of(ParquetWriter.FIXED,
                3)), Field.nested("l", DataType.LIST,
                        List.of(Field.of("element", DataType.BINARY).withMetadata(
                                Map.of(ParquetWriter.FIXED, 2))))));
        final var file = Location.file(path + ".parquet");
        final var writer = new ParquetWriter(ParquetOptions.defaults());
        ok(writer.write(STORAGE, file, ok(Table.rows("t", List.of(Map.of("f", new byte[]{1, 2, 3},
                "l", List.of(new byte[]{4, 5}))), schema))));
        final var elements = ok(Footer.read(STORAGE, file)).schema();
        for (final var name : List.of("f", "element")) {
            final var element = elements.stream().filter(each -> name.equals(each.name())).findFirst()
                    .orElseThrow();
            assertEquals(ParquetType.FIXED_LEN_BYTE_ARRAY, element.type(), name);
            assertEquals(name.equals("f") ? 3 : 2, element.length(), name);
        }
        final var row = ok(new ParquetReader(ParquetOptions.defaults()).read(STORAGE, file, ScanOptions.defaults()))
                .rows().getFirst();
        assertArrayEquals(new byte[]{1, 2, 3}, (byte[]) row.get("f"));
        assertArrayEquals(new byte[]{4, 5}, ((List<byte[]>) row.get("l")).getFirst());
        failsWith(writer.write(STORAGE, file, ok(Table.rows("t", List.of(Map.of("f",
                new byte[]{1, 2, 3}, "l", List.of(new byte[]{4}))), schema))), Kind.INVALID,
                "Column \"element\" is fixed[2], and a value is 1 bytes");
    }

    /**
     * The data files of the table.
     */
    private List<Path> data() {
        try (var files = Files.list(path.resolve("data"))) {
            return new ArrayList<>(files.filter(file -> file.toString().endsWith(".parquet")).toList());
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }
}
