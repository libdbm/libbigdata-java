package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/**
 * The {@code read_json} options, DuckDB 1.5.5's names mapped onto {@code JSONOptions}; each expectation is DuckDB's
 * answer on the same file, or a difference the comment names.
 */
class ReadJSONTests {

    @TempDir
    Path directory;
    private SQLEngine engine;

    @BeforeEach
    void setup() throws IOException {
        write("array.json", "[{\"a\": 1, \"b\": \"x\"}, {\"a\": 2, \"b\": \"y\"}]");
        write("lines.json", "{\"a\": 1, \"b\": \"x\"}\n{\"a\": 2, \"b\": \"y\"}\n");
        write("pretty.json", "{\n  \"a\": 1\n}\n{\n  \"a\": 2\n}\n");
        write("mixed.json", "{\"a\": 1}\n{\"a\": 2.5}\n");
        write("bad.json", "{\"a\": 1}\n{\"a\": oops}\n{\"a\": 3}\n");
        write("big.json", "{\"a\": \"" + "x".repeat(100) + "\"}\n");
        engine = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(new LocalStorage(),
                Location.file(directory.toAbsolutePath().toString())))).build()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private void write(final String name, final String text) throws IOException {
        Files.writeString(directory.resolve(name), text);
    }

    private List<List<Object>> rows(final String sql) {
        return ok(engine.execute(sql)).rows().stream().map(row -> (List<Object>) new ArrayList<>(row.values()))
                .toList();
    }

    private DataType first(final String sql) {
        return ok(engine.execute(sql)).schema().fields().getFirst().type();
    }

    @Test
    void testFormat() {
        for (final var pair : List.of(List.of("array", "auto"), List.of("array", "array"), List.of("lines", "auto"),
                List.of("lines", "newline_delimited"), List.of("lines", "nd"))) {
            assertEquals(List.of(List.of(1L, "x"), List.of(2L, "y")), rows("SELECT a, b FROM read_json('"
                    + pair.getFirst() + ".json', format = '" + pair.getLast() + "')"), pair.toString());
        }
        assertEquals(List.of(List.of(1L), List.of(2L)), rows("SELECT a FROM read_json('pretty.json', format = "
                + "'auto')"));
    }

    @Test
    void testAContentOfTheOtherLayoutIsInvalid() {
        // DuckDB reads the array as one record of a json column.
        for (final var pair : List.of(List.of("lines", "array"), List.of("pretty", "array"), List.of("pretty",
                "newline_delimited"), List.of("array", "newline_delimited"))) {
            failsWith(engine.execute("SELECT * FROM read_json('" + pair.getFirst() + ".json', format = '"
                    + pair.getLast() + "')"), Kind.INVALID, "Expected");
        }
        failsWith(engine.execute("SELECT * FROM read_json('lines.json', format = 'nosuch')"), Kind.INVALID,
                "read_json: format takes auto, newline_delimited, nd or array, not nosuch");
        failsWith(engine.execute("SELECT * FROM read_json('lines.json', format = 'unstructured')"),
                Kind.UNSUPPORTED, "read_json: format unstructured is not supported");
    }

    @Test
    void testSampleSize() {
        assertNotEquals(DataType.INT64, first("SELECT * FROM read_json('mixed.json')"));
        assertEquals(DataType.INT64, first("SELECT * FROM read_json('lines.json', sample_size = 1)"));
        assertFalse(engine.execute("SELECT * FROM read_json('mixed.json', sample_size = 1)").ok());
        failsWith(engine.execute("SELECT * FROM read_json('lines.json', sample_size = -1)"), Kind.UNSUPPORTED,
                "read_json: sample_size = -1 (the whole file) is not supported yet");
        failsWith(engine.execute("SELECT * FROM read_json('lines.json', sample_size = 0)"), Kind.INVALID,
                "read_json: sample_size takes a count of records above 0, or -1");
    }

    @Test
    void testIgnoreErrors() {
        assertFalse(engine.execute("SELECT * FROM read_json('bad.json')").ok());
        // DuckDB reads the malformed line as a row of NULLs; strict(false) skips it.
        assertEquals(List.of(List.of(1L), List.of(3L)), rows("SELECT a FROM read_json('bad.json', "
                + "ignore_errors = true)"));
    }

    @Test
    void testMaximumObjectSize() {
        assertEquals(List.of(List.of(100L)), rows("SELECT length(a) FROM read_json('big.json', "
                + "maximum_object_size = 500)"));
        // DuckDB reads the object past the size; the reader refuses it.
        assertFalse(engine.execute("SELECT * FROM read_json('big.json', maximum_object_size = 50)").ok());
        failsWith(engine.execute("SELECT * FROM read_json('big.json', maximum_object_size = 0)"), Kind.INVALID,
                "read_json: maximum_object_size takes a size above 0");
    }

    @Test
    void testTheOptionsNotTakenAreUnsupported() {
        for (final var option : List.of("dateformat = '%Y'", "date_format = '%Y'", "timestampformat = '%Y'",
                "timestamp_format = '%Y'", "columns = {'a': 'INTEGER'}", "records = 'auto'", "maximum_depth = 2",
                "field_appearance_threshold = 0.5", "convert_strings_to_integers = true",
                "map_inference_threshold = 10", "maximum_sample_files = 2", "compression = 'gzip'",
                "auto_detect = true")) {
            failsWith(engine.execute("SELECT * FROM read_json('lines.json', " + option + ")"), Kind.UNSUPPORTED,
                    "it takes hive_partitioning");
        }
        failsWith(engine.execute("SELECT * FROM read_json('lines.json', nosuch = 1)"), Kind.INVALID,
                "no option nosuch");
    }
}
