package org.libdbm.bigdata.format;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.format.delta.DeltaOptions;
import org.libdbm.bigdata.format.delta.DeltaWriter;
import org.libdbm.bigdata.storage.LocalStorage;
import org.libdbm.bigdata.storage.Location;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * Crafted hostile inputs that are not Parquet or Avro: each is read in a child JVM of {@link Bounded#HEAP}, which must
 * finish within {@link Bounded#MILLIS} with an allowed outcome. The Parquet and Avro cases are in those packages'
 * {@code HostileTests}. Tagged {@code hostile}.
 */
@Tag("hostile")
class HostileTests {

    @TempDir
    Path directory;

    /**
     * A five-commit Delta table whose {@code _last_checkpoint} declares two billion checkpoint parts reads as
     * {@code ok 5}.
     */
    @Test
    @Timeout(120)
    void testDeltaParts() throws IOException {
        final var root = directory.resolve("delta_parts");
        final var writer = new DeltaWriter(DeltaOptions.defaults());
        for (var i = 0L; i < 5; i++) {
            ok(writer.write(new LocalStorage(), Location.file(root.toString()),
                    ok(Table.rows("t", List.of(Map.of("id", i))))));
        }
        Files.writeString(root.resolve("_delta_log").resolve("_last_checkpoint"),
                "{\"version\":4,\"size\":1,\"parts\":2000000000}");
        assertEquals("ok 5", Bounded.read("delta", root));
    }

    /**
     * Two CSV lines of 3,000,000 commas fail as a {@code limit}.
     */
    @Test
    @Timeout(60)
    void testCSVWide() throws IOException {
        final var line = ",".repeat(3_000_000);
        final var file = Files.writeString(directory.resolve("csv_wide.csv"), line + "\n" + line + "\n");
        assertEquals("limit CSV record has more than the 2048 fields CSVOptions.maxColumns allows",
                Bounded.read("csv", file));
    }

    /**
     * 1,000 JSON Lines records, each an object {@code m} of 200 keys no other record has, read as one MAP column, as
     * DuckDB reads it: {@code ok 1000} or {@code limit}.
     */
    @Test
    @Timeout(60)
    void testJSONKeys() throws IOException {
        final var text = new StringBuilder();
        for (var r = 0; r < 1000; r++) {
            text.append("{\"m\":{");
            for (var k = 0; k < 200; k++) {
                text.append(k == 0 ? "" : ",").append("\"k").append(r).append('_').append(k).append("\":").append(k);
            }
            text.append("}}\n");
        }
        final var file = directory.resolve("json_keys.jsonl");
        Files.write(file, text.toString().getBytes(StandardCharsets.UTF_8));
        assertEquals("ok 1000", Bounded.read("json", file));
    }
}
