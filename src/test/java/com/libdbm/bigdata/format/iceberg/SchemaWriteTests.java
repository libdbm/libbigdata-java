package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.iceberg.internal.Schemas;
import com.libdbm.bigdata.format.parquet.internal.reader.Footer;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimeType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimestampType;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.format.parquet.internal.thrift.TimeUnit;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The writer's field ids and type mapping as they land on disk: the field ids an overwrite assigns, narrow int
 * columns, an append reusing the table's field ids in the name mapping, TIME mapped both ways through a table,
 * TIMESTAMP written as {@code timestamptz} and both read back, and nested field ids in the Parquet files.
 */
@Timeout(60)
class SchemaWriteTests {

    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();
    private static final IcebergOptions OVERWRITE = DEFAULTS.toBuilder().mode(IcebergWriteMode.OVERWRITE).build();
    private static final IcebergWriter WRITER = new IcebergWriter(DEFAULTS);
    private static final IcebergReader READER = new IcebergReader(DEFAULTS);
    private static final ScanOptions WHOLE = ScanOptions.defaults();
    private static final LocalStorage STORAGE = new LocalStorage();

    private Path path;
    private Location root;

    /**
     * The current schema's JSON.
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> schema(final Map<String, Object> metadata) {
        return ((List<Map<String, Object>>) metadata.get("schemas")).stream()
                .filter(schema -> schema.get("schema-id").equals(metadata.get("current-schema-id"))).findFirst()
                .orElseThrow();
    }

    private static SchemaElement element(final List<SchemaElement> schema, final String name) {
        return schema.stream().filter(each -> name.equals(each.name())).findFirst().orElseThrow();
    }

    @BeforeEach
    void setup(@TempDir final Path temporary) {
        path = temporary.resolve("t");
        root = Location.file(path.toString());
    }

    /**
     * The newest metadata file's JSON.
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> metadata() {
        try {
            return (Map<String, Object>) ok(JSON.parse(Files.readString(Tables.latest(path)), true));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * Each data file's Parquet schema.
     */
    private List<List<SchemaElement>> parquets() {
        try (Stream<Path> files = Files.list(path.resolve("data"))) {
            return files.filter(each -> each.toString().endsWith(".parquet"))
                    .map(file -> ok(Footer.read(STORAGE, Location.file(file.toString()))).schema()).toList();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * The only data file's Parquet schema.
     */
    private List<SchemaElement> parquet() {
        return parquets().getFirst();
    }

    private Table read() {
        return ok(READER.read(STORAGE, root, WHOLE));
    }

    /**
     * The field ids an overwrite assigns: required columns, INT64 or STRING by {@code types}, of {@code rows}.
     */
    @Nested
    class OverwriteFieldIds {

        private static Table rows(final Map<String, DataType> types, final List<List<Object>> rows) {
            final var fields = new ArrayList<Field>();
            final var values = new ArrayList<List<?>>();
            var index = 0;
            for (final var entry : types.entrySet()) {
                final var at = index++;
                fields.add(Field.of(entry.getKey(), entry.getValue(), false));
                values.add(rows.stream().map(row -> row.get(at)).toList());
            }
            return table(fields, values);
        }

        private static Map<String, DataType> types(final String first, final DataType one, final String second,
                final DataType two) {
            final var types = new LinkedHashMap<String, DataType>();
            types.put(first, one);
            if (second != null) {
                types.put(second, two);
            }
            return types;
        }

        @Test
        void testOverwriteKeepsTheIdsOfMatchingColumns() {
            ok(WRITER.write(STORAGE, root, rows(types("a", DataType.INT64, "b", DataType.STRING),
                    List.of(List.of(1L, "x")))));
            ok(new IcebergWriter(OVERWRITE).write(STORAGE, root, rows(types("c", DataType.STRING, "a",
                    DataType.INT64), List.of(List.of("y", 2L)))));
            final var metadata = metadata();
            assertEquals(Map.of("c", 3, "a", 1), Schemas.ids(schema(metadata)));
            assertEquals(3L, metadata.get("last-column-id"));
            assertEquals(List.of(Map.of("c", "y", "a", 2L)), read().rows());
        }

        @Test
        void testAColumnWhoseTypeChangedGetsANewId() {
            ok(WRITER.write(STORAGE, root, rows(types("a", DataType.INT64, "b", DataType.INT64),
                    List.of(List.of(1L, 2L)))));
            ok(new IcebergWriter(OVERWRITE).write(STORAGE, root, rows(types("a", DataType.STRING, null, null),
                    List.of(List.of("x")))));
            final var metadata = metadata();
            assertEquals(Map.of("a", 3), Schemas.ids(schema(metadata)));
            assertEquals(3L, metadata.get("last-column-id"));
            assertEquals(List.of(Map.of("a", "x")), read().rows());
        }
    }

    /**
     * An inferred int round-trips as an Iceberg long, and INT8 and INT16 columns are stored as plain INT32.
     */
    @Nested
    class NarrowIntColumns {

        @Test
        void testAnInferredIntRoundTripsAsIcebergLong() {
            final var frame = ok(DataFrame.rows(List.of(Map.of("id", 1), Map.of("id", 2))));
            assertEquals(DataType.INT64, frame.schema().orElseThrow().field("id").orElseThrow().type());
            ok(frame.write(root, DEFAULTS));
            final var back = ok(ok(DataFrame.read(root, DEFAULTS)).execute());
            assertEquals(List.of(1L, 2L), back.column("id").value().orElseThrow().values());
            assertEquals(DataType.INT64, back.schema().field("id").orElseThrow().type());
        }

        @Test
        void testInt8AndInt16ColumnsWidenToInt32() {
            ok(WRITER.write(STORAGE, root, table(List.of(Field.of("a", DataType.INT8), Field.of("b", DataType.INT16)),
                    List.of(List.of((byte) -128, (byte) 127), List.of((short) -32768, (short) 32767)))));
            final var back = read();
            assertEquals(List.of(-128L, 127L), back.column("a").value().orElseThrow().values());
            assertEquals(List.of(-32768L, 32767L), back.column("b").value().orElseThrow().values());
            assertEquals(DataType.INT32, back.schema().field("a").orElseThrow().type());
            // On disk, plain 32-bit integers.
            final var parquet = parquet();
            for (final var name : List.of("a", "b")) {
                assertNull(element(parquet, name).logical());
                assertNull(element(parquet, name).converted());
            }
        }
    }

    /**
     * An append reuses the table's field ids in the name mapping.
     */
    @Nested
    class FieldIdPreservation {

        @Test
        @SuppressWarnings("unchecked")
        void testAppendReusesTheTableFieldIdsInTheNameMapping() {
            final var id = Field.of("id", DataType.INT64, false);
            ok(WRITER.write(STORAGE, root, table(List.of(id), List.of(List.of(1L, 2L)))));
            // Spark-style id 10, as an externally created table has, so the append must reuse it.
            Tables.patch(path, json -> ((List<Map<String, Object>>) ((List<Map<String, Object>>) json
                    .get("schemas")).getFirst().get("fields")).getFirst().put("id", 10L));
            ok(WRITER.write(STORAGE, root, table(List.of(id), List.of(List.of(3L)))));
            // The appended data file carries the reused id.
            assertEquals(Set.of(1, 10), parquets().stream().map(schema -> element(schema, "id").id())
                    .collect(Collectors.toSet()));
            final var mapping = (List<Map<String, Object>>) ok(JSON.parse((String) ((Map<String, Object>) metadata()
                    .get("properties")).get("schema.name-mapping.default"), true));
            // Reused, not regenerated to 1.
            assertEquals(10L, mapping.getFirst().get("field-id"));
        }
    }

    /**
     * TIME mapped both ways through a table: {@code id} and a nullable TIME {@code t}.
     */
    @Nested
    class TimeFormat {

        private static final List<Duration> VALUES = Arrays.asList(Duration.ZERO, Duration.ofHours(9).plusMinutes(15),
                null, Duration.ofHours(23).plusMinutes(59).plusSeconds(59).plusNanos(999_999_000L),
                Duration.ofHours(12).plusNanos(1000));

        @Test
        void testIcebergMapsTimeBothWaysAndRoundTripsATable() {
            final var parsed = ok(Malformed.capture(() -> Schemas.parse(Map.of("type", "struct", "fields",
                    List.of(Map.of("id", 1L, "name", "t", "required", false, "type", "time"))))));
            assertEquals(DataType.TIME, parsed.field("t").orElseThrow().type());
            assertEquals("time", Schemas.name(DataType.TIME, null, null));
            ok(WRITER.write(STORAGE, root, table(List.of(Field.of("id", DataType.INT64, false),
                    Field.of("t", DataType.TIME)), List.of(List.of(0L, 1L, 2L, 3L, 4L), VALUES))));
            final var sorted = new ArrayList<>(read().rows());
            sorted.sort((a, b) -> Long.compare((Long) a.get("id"), (Long) b.get("id")));
            assertEquals(VALUES, sorted.stream().map(row -> (Duration) row.get("t")).toList());
            // On disk, microseconds since midnight, not adjusted to UTC.
            assertEquals(new TimeType(false, TimeUnit.MICROS), element(parquet(), "t").logical());
        }
    }

    /**
     * TIMESTAMP written as {@code timestamptz} adjusted to UTC, and both types read at UTC.
     */
    @Nested
    class Timestamps {

        private static final List<Instant> VALUES = List.of(Instant.parse("2024-01-02T03:04:05.123456Z"),
                Instant.parse("1969-12-31T23:59:59.999999Z"));

        @Test
        @SuppressWarnings("unchecked")
        void testATimestampIsWrittenAsTimestamptzAdjustedToUTC() {
            ok(WRITER.write(STORAGE, root, table(List.of(Field.of("at", DataType.TIMESTAMP)), List.of(VALUES))));
            final var fields = (List<Map<String, Object>>) schema(metadata()).get("fields");
            assertEquals("timestamptz", fields.getFirst().get("type"));
            assertEquals(new TimestampType(true, TimeUnit.MICROS), element(parquet(), "at").logical());
            assertEquals(VALUES, read().column("at").value().orElseThrow().values());
        }

        @Test
        @SuppressWarnings("unchecked")
        void testATableDeclaringTimestampReadsAtUTC() {
            ok(WRITER.write(STORAGE, root, table(List.of(Field.of("at", DataType.TIMESTAMP)), List.of(VALUES))));
            Tables.patch(path, json -> ((List<Map<String, Object>>) ((List<Map<String, Object>>) json
                    .get("schemas")).getFirst().get("fields")).getFirst().put("type", "timestamp"));
            final var back = read();
            assertEquals(DataType.TIMESTAMP, back.schema().field("at").orElseThrow().type());
            assertEquals(VALUES, back.column("at").value().orElseThrow().values());
        }
    }

    /**
     * The ids a nested table's schema JSON gives each field are the ids its Parquet file carries.
     */
    @Nested
    class NestedIds {

        @Test
        @SuppressWarnings("unchecked")
        void testNestedFieldIdsAreCarriedIntoTheParquetFile() {
            final var tags = Field.nested("tags", DataType.LIST, List.of(Field.of("item", DataType.INT64)));
            final var info = Field.nested("info", DataType.STRUCT, List.of(Field.of("a", DataType.INT64),
                    Field.of("b", DataType.STRING)));
            ok(WRITER.write(STORAGE, root, table(List.of(Field.of("id", DataType.INT64, false), tags, info),
                    List.of(List.of(1L), List.of(List.of(10L, 20L)), List.of(Map.of("a", 5L, "b", "x"))))));
            final var metadata = metadata();
            final var fields = (List<Map<String, Object>>) schema(metadata).get("fields");
            assertEquals(List.of(1L, 2L, 4L), fields.stream().map(field -> field.get("id")).toList());
            final var list = (Map<String, Object>) fields.get(1).get("type");
            assertEquals(3L, list.get("element-id"));
            final var struct = (List<Map<String, Object>>) ((Map<String, Object>) fields.get(2).get("type"))
                    .get("fields");
            assertEquals(List.of(5L, 6L), struct.stream().map(field -> field.get("id")).toList());
            assertEquals(6L, metadata.get("last-column-id"));
            final var parquet = parquet();
            assertEquals(1, element(parquet, "id").id());
            assertEquals(2, element(parquet, "tags").id());
            assertEquals(3, element(parquet, "element").id());
            assertEquals(4, element(parquet, "info").id());
            assertEquals(5, element(parquet, "a").id());
            assertEquals(6, element(parquet, "b").id());
            // The repeated group between a list and its element carries no id.
            assertTrue(parquet.stream().filter(each -> "list".equals(each.name())).allMatch(each -> each.id() == null));
            assertFalse(read().rows().isEmpty());
        }
    }
}
