package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The writer takes the schema the reader takes as current: an append to metadata with no {@code current-schema-id}
 * keeps the first schema's id.
 */
class SchemaLookupTests {

    private static final LocalStorage STORAGE = new LocalStorage();

    private static Table rows(final List<Long> ids) {
        return ok(Table.rows("t", ids.stream().map(id -> Map.<String, Object>of("id", id)).toList()));
    }

    @Test
    @SuppressWarnings("unchecked")
    void testAnAppendToMetadataWithNoCurrentSchemaIdKeepsTheFirstSchemasId(@TempDir final Path directory)
            throws IOException {
        final var root = directory.resolve("t");
        final var at = Location.file(root.toString());
        final var writer = new IcebergWriter(IcebergOptions.defaults());
        ok(writer.write(STORAGE, at, rows(List.of(1L, 2L))));
        // Another writer's metadata: one schema, id 5, and no current id.
        Tables.patch(root, metadata -> {
            ((List<Map<String, Object>>) metadata.get("schemas")).getFirst().put("schema-id", 5L);
            metadata.remove("current-schema-id");
            for (final var snapshot : (List<Map<String, Object>>) metadata.get("snapshots")) {
                snapshot.put("schema-id", 5L);
            }
        });
        ok(writer.write(STORAGE, at, rows(List.of(3L))));
        final var written = (Map<String, Object>) ok(JSON.parse(Files.readString(Tables.latest(root)), true));
        assertEquals(5L, written.get("current-schema-id"));
        final var ids = new ArrayList<Object>(ok(new IcebergReader(IcebergOptions.defaults()).read(STORAGE, at,
                ScanOptions.defaults())).column("id").value().orElseThrow().values());
        ids.sort(null);
        assertEquals(List.of(1L, 2L, 3L), ids);
    }
}
