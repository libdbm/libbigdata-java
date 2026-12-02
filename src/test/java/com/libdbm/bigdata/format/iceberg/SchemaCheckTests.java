package com.libdbm.bigdata.format.iceberg;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * An Iceberg data file whose column types do not match the table's schema is CORRUPT naming the column. Its Delta
 * counterpart is format.delta's {@code SchemaCheckTests}.
 */
@Timeout(60)
class SchemaCheckTests {

    @Nested
    class ALakeDataFileThatDoesNotMatchItsSchemaIsCorrupt {

        @TempDir
        Path directory;

        @Test
        @SuppressWarnings("unchecked")
        void testIceberg() {
            final var root = directory.resolve("ice");
            final var at = Location.file(root.toString());
            ok(new IcebergWriter(IcebergOptions.defaults()).write(new LocalStorage(), at, ok(Table.rows("t",
                    List.of(Map.<String, Object>of("i", 1L, "s", "x"))))));
            // The metadata declares s a double; the file holds strings.
            Tables.patch(root, metadata -> {
                for (final var schema : (List<Map<String, Object>>) metadata.get("schemas")) {
                    for (final var field : (List<Map<String, Object>>) schema.get("fields")) {
                        if ("s".equals(field.get("name"))) {
                            field.put("type", "double");
                        }
                    }
                }
            });
            failsWith(new IcebergReader(IcebergOptions.defaults()).read(new LocalStorage(), at,
                    ScanOptions.defaults()), Kind.CORRUPT, "Column s has type string but schema field declares");
        }
    }
}
