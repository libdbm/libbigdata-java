package org.libdbm.bigdata.format.json;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.libdbm.bigdata.core.DataType;
import org.libdbm.bigdata.core.Field;
import org.libdbm.bigdata.core.Schema;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.format.parquet.SparkTests;
import org.libdbm.bigdata.storage.LocalStorage;
import org.libdbm.bigdata.storage.Location;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * Spark ({@link SparkTests#read}) reads JSON Lines written here, dates included. Skipped when pyspark or a JDK 21 or
 * 17 is missing.
 */
@Tag("interop")
@Timeout(300)
class InteropTests {

    @TempDir
    private Path directory;

    /**
     * Spark reads the file, and the row count it reads is checked.
     */
    @Test
    void testSparkReadsJSONLinesNoDateTimeCrash() {
        final var path = directory.resolve("data.jsonl").toString();
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("name",
                DataType.STRING, false), Field.of("d", DataType.DATE, false)));
        final var table = ok(Table.rows("t", List.of(
                Map.of("id", 1L, "name", "a", "d", Instant.parse("2024-01-15T00:00:00Z")),
                Map.of("id", 2L, "name", "b", "d", Instant.parse("2024-02-20T00:00:00Z"))), schema));
        ok(new JSONWriter(JSONOptions.ndjson()).write(new LocalStorage(), Location.file(path), table));
        assertEquals(2, SparkTests.read("json", path, Map.of()).rows().size());
    }
}
