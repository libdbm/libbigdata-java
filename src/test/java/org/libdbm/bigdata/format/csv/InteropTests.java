package org.libdbm.bigdata.format.csv;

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

import java.math.BigInteger;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * Spark ({@link SparkTests#read}) reads a CSV file written here, with a header and no schema inferred, so each value
 * is its text. Skipped when pyspark or a JDK 21 or 17 is missing.
 */
@Tag("interop")
@Timeout(300)
class InteropTests {

    @TempDir
    private Path directory;

    @Test
    void testSparkReadsCSVWithScaledDecimals() {
        final var path = directory.resolve("data.csv").toString();
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false), Field.decimal("dec", 10, 2)
                .withNullable(false)));
        final var table = ok(Table.rows("t", List.of(Map.of("id", 1L, "dec", BigInteger.valueOf(12345)),
                Map.of("id", 2L, "dec", BigInteger.valueOf(6789))), schema));
        ok(new CSVWriter(CSVOptions.defaults()).write(new LocalStorage(), Location.file(path), table));
        final var rows = SparkTests.read("csv", path, Map.of("header", "true")).rows();
        assertTrue(rows.stream().map(row -> String.valueOf(row.get("dec"))).toList().contains("123.45"),
                rows::toString);
    }
}
