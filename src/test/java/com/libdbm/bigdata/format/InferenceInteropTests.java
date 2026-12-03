package com.libdbm.bigdata.format;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVReader;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONReader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The types this library infers for the temporal fixtures are DuckDB's:
 * DuckDB's TIMESTAMP WITH TIME ZONE is this library's TIMESTAMP, an instant in UTC. Tagged {@code interop}; skipped
 * when the {@code duckdb} command is missing.
 */
@Tag("interop")
@Timeout(120)
class InferenceInteropTests {

    private static final String FIXTURES = "src/test/resources/com/libdbm/bigdata/format/infer/";

    private static final Map<String, DataType> NAMES = Map.of("DATE", DataType.DATE, "TIMESTAMP", DataType.TIMESTAMP,
            "TIMESTAMP WITH TIME ZONE", DataType.TIMESTAMP, "DOUBLE", DataType.FLOAT64, "BIGINT", DataType.INT64,
            "VARCHAR", DataType.STRING, "BOOLEAN", DataType.BOOLEAN);

    /**
     * The rows {@code duckdb -json} prints for {@code sql}; the test is skipped when the command does not run.
     */
    static List<Map<String, Object>> duckdb(final String sql) {
        final Process process;
        try {
            process = new ProcessBuilder("duckdb", "-json", "-c", sql).redirectErrorStream(true).start();
        } catch (final IOException missing) {
            assumeTrue(false, "duckdb is not installed: " + missing.getMessage());
            throw new IllegalStateException(missing);
        }
        try {
            final var out = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8).strip();
            assumeTrue(process.waitFor(60, TimeUnit.SECONDS), "duckdb did not finish");
            assertEquals(0, process.exitValue(), out);
            if (out.isEmpty()) {
                return List.of();
            }
            @SuppressWarnings("unchecked")
            final var rows = (List<Map<String, Object>>) ok(JSON.parse(out));
            return rows;
        } catch (final IOException | InterruptedException error) {
            throw new IllegalStateException(error);
        }
    }

    /**
     * DuckDB's {@code DESCRIBE} of {@code source} as this library's types, column by column.
     */
    static Map<String, DataType> described(final String source, final Map<String, DataType> names) {
        final var theirs = new LinkedHashMap<String, DataType>();
        for (final var row : duckdb("SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM " + source + ")")) {
            theirs.put((String) row.get("column_name"), names.get((String) row.get("column_type")));
        }
        return theirs;
    }

    @ParameterizedTest(name = "{0} infers as DuckDB infers it")
    @ValueSource(strings = {"temporal.csv", "temporal.jsonl"})
    void testFixtureInfersAsDuckDBInfersIt(final String fixture) {
        final var path = FIXTURES + fixture;
        final var theirs = described("'" + path + "'", NAMES);
        final var location = Location.file(path);
        final var table = ok(fixture.endsWith(".csv")
                ? new CSVReader(CSVOptions.defaults()).read(new LocalStorage(), location, ScanOptions.defaults())
                : new JSONReader(JSONOptions.defaults()).read(new LocalStorage(), location, ScanOptions.defaults()));
        final var ours = new LinkedHashMap<String, DataType>();
        table.schema().fields().forEach(field -> ours.put(field.name(), field.type()));
        assertEquals(theirs, ours);
    }
}
