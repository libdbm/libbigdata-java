package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.WriterTests.only;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Field metadata through the writer's overwrite; its schema round trip is in {@code SchemaTests}. Each test patches
 * version 0's {@code metaData} the way another engine would have written it.
 */
class MetadataTests {

    private static final String ANNOTATED = "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\","
            + "\"nullable\":false,\"metadata\":{\"comment\":\"the key\"}}]}";

    @TempDir
    Path directory;

    /**
     * Rewrites version 0's {@code metaData} of the table at {@code table} through {@code edit}.
     */
    static void patch(final Path table, final UnaryOperator<Map<String, Object>> edit) throws IOException {
        final var file = table.resolve("_delta_log/" + "0".repeat(20) + ".json");
        final var lines = Files.readAllLines(file, StandardCharsets.UTF_8).stream().map(line -> {
            if (ok(JSON.parse(line, true)) instanceof Map<?, ?> action
                    && action.get("metaData") instanceof Map<?, ?> metadata) {
                @SuppressWarnings("unchecked")
                final var copy = new LinkedHashMap<>((Map<String, Object>) metadata);
                return JSON.write(Map.of("metaData", edit.apply(copy)));
            }
            return line;
        }).toList();
        Files.writeString(file, String.join("\n", lines) + "\n", StandardCharsets.UTF_8);
    }

    private Path path() {
        return directory.resolve("tbl");
    }

    private Schema schema() {
        return Schemas.fromJSON(ok(new DeltaLog(LOCAL, location(path())).snapshot(null, null)).metadata().schema());
    }

    private void write(final DeltaWriteMode mode, final Table table) {
        ok(new DeltaWriter(DeltaOptions.builder().mode(mode).build()).write(LOCAL, location(path()), table));
    }

    /**
     * A Delta schemaString nested past the limit is CORRUPT, at 150 levels: the JSON parser refuses nesting past
     * {@link JSON#DEPTH} before the schema is read, so a deeper nesting never reaches the schema.
     */
    @Test
    void testADeltaSchemaStringNestedPastTheLimitIsCorrupt() throws IOException {
        write(DeltaWriteMode.APPEND, only(1));
        var type = "{\"type\":\"struct\",\"fields\":[{\"name\":\"x\",\"type\":\"long\",\"nullable\":true,"
                + "\"metadata\":{}}]}";
        for (var i = 0; i < 150; i++) {
            type = "{\"type\":\"struct\",\"fields\":[{\"name\":\"a\",\"type\":" + type
                    + ",\"nullable\":true,\"metadata\":{}}]}";
        }
        final var schema = "{\"type\":\"struct\",\"fields\":[{\"name\":\"d\",\"type\":" + type
                + ",\"nullable\":true,\"metadata\":{}}]}";
        patch(path(), metadata -> {
            metadata.put("schemaString", schema);
            return metadata;
        });
        failsWith(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, location(path()), ScanOptions.defaults()),
                Kind.CORRUPT, "deeper than 100 levels");
    }

    @Nested
    class FieldMetadata {

        @Test
        void testSurvivesAnOverwriteThatChangesTheSchema() throws IOException {
            write(DeltaWriteMode.APPEND, only(0, 1));
            // Another engine annotates the column, then this library overwrites with the annotated schema: the
            // surviving column's metadata is not dropped.
            patch(path(), metadata -> {
                metadata.put("schemaString", ANNOTATED);
                return metadata;
            });
            final var annotated = schema();
            assertEquals(Map.of("comment", "the key"), annotated.fields().getFirst().metadata());
            write(DeltaWriteMode.OVERWRITE, ok(Table.rows("t", List.of(Map.of("id", 9L)), annotated)));
            assertEquals(Map.of("comment", "the key"), schema().fields().getFirst().metadata());
        }

        @Test
        void testAnOverwriteAddingAColumnKeepsTheOthersMetadata() throws IOException {
            write(DeltaWriteMode.APPEND, only(0, 1));
            patch(path(), metadata -> {
                metadata.put("schemaString", ANNOTATED);
                return metadata;
            });
            // A schema built here, without the metadata, and one column wider.
            final var wider = new Schema(List.of(Field.of("id", DataType.INT64, false),
                    Field.of("n", DataType.INT64, false)));
            write(DeltaWriteMode.OVERWRITE, ok(Table.rows("t", List.of(Map.of("id", 9L, "n", 1L)), wider)));
            final var after = schema();
            assertEquals(Map.of("comment", "the key"), after.field("id").orElseThrow().metadata());
            assertEquals(Map.of(), after.field("n").orElseThrow().metadata());
        }
    }
}
