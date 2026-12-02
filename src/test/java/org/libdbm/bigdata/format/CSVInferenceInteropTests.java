package org.libdbm.bigdata.format;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.libdbm.bigdata.core.DataType;
import org.libdbm.bigdata.format.csv.CSVOptions;
import org.libdbm.bigdata.format.csv.CSVReader;
import org.libdbm.bigdata.scan.ScanOptions;
import org.libdbm.bigdata.storage.LocalStorage;
import org.libdbm.bigdata.storage.Location;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * A CSV DuckDB writes reads here with the types DuckDB reads it with:
 * text that looks like a null token, zip codes, special floats, times, {@code t}/{@code f} booleans, and a column
 * mixing dates and timestamps. DuckDB 1.5's sniffer reads a double column whose first value is {@code inf} as VARCHAR
 * and the same values in another order as DOUBLE; this library reads both as DOUBLE, so the first value here is a
 * plain number. Tagged {@code interop}; skipped when the {@code duckdb} command is missing.
 */
@Tag("interop")
@Timeout(120)
class CSVInferenceInteropTests {

    private static final Map<String, DataType> NAMES = Map.of("VARCHAR", DataType.STRING, "DOUBLE", DataType.FLOAT64,
            "TIME", DataType.TIME, "BIGINT", DataType.INT64, "BOOLEAN", DataType.BOOLEAN, "DATE", DataType.DATE,
            "TIMESTAMP", DataType.TIMESTAMP);

    @TempDir
    private Path directory;

    @Test
    void testTypesMatchDuckDBReadCsv() {
        final var path = directory.resolve("review.csv").toString();
        InferenceInteropTests.duckdb("""
                COPY (SELECT * FROM (VALUES
                  ('NA', 2.5::DOUBLE, TIME '12:30:00', '0001', '2024-01-01', 't', 1.5::DOUBLE),
                  ('US', '-inf'::DOUBLE, TIME '01:02:03.5', '0234', '2024-01-01 10:00:00', 'f', 'nan'::DOUBLE),
                  ('n/a', 'inf'::DOUBLE, TIME '23:59:59', '1234', '2024-01-02', 'T', 3::DOUBLE)
                ) v(country, f, t, zip, mix, b, d)) TO '%s' (HEADER);
                """.formatted(path));
        final var theirs = InferenceInteropTests.described("read_csv('" + path + "')", NAMES);
        final var table = ok(new CSVReader(CSVOptions.defaults()).read(new LocalStorage(), Location.file(path),
                ScanOptions.defaults()));
        final var ours = new LinkedHashMap<String, DataType>();
        table.schema().fields().forEach(field -> ours.put(field.name(), field.type()));
        assertEquals(theirs, ours);
        assertEquals(List.of("NA", "US", "n/a"), table.column("country").value().orElseThrow().values());
        assertEquals(List.of("0001", "0234", "1234"), table.column("zip").value().orElseThrow().values());
    }
}
