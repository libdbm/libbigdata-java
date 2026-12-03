package com.libdbm.bigdata.format.json;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The layout of JSON input read from its content, whatever the file's name, as DuckDB's {@code format = auto} reads
 * it. Input whose first non-blank line is one whole object is JSON Lines; otherwise it is an array, or objects one
 * after another.
 */
class JSONLayoutTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final String LINES = "{\"a\":1}\n{\"a\":2}\n";
    private static final String ARRAY = "[{\"a\":1},{\"a\":2}]";
    private static final String OBJECTS = "{\n  \"a\": 1\n}\n{\n  \"a\": 2\n}\n";

    @TempDir
    private Path directory;

    private static List<Object> values(final Table table) {
        return table.column("a").value().orElseThrow().values();
    }

    private static Table read(final String text) {
        return ok(new JSONReader(JSONOptions.defaults()).read(text, ScanOptions.defaults()));
    }

    /**
     * JSON Lines found by the content read line by line, so a malformed line in a {@code .json} file
     * read with the default options is named by its line, on the whole and streamed paths.
     */
    @Test
    void testJSONLinesFoundByTheContentFailAtTheirLine() throws Exception {
        final var text = "{\"a\":1}\n{\"a\":\n{\"a\":3}\n";
        final var reader = new JSONReader(JSONOptions.defaults());
        final var whole = failsWith(reader.read(text, ScanOptions.defaults()), Kind.CORRUPT);
        assertTrue(whole.message().startsWith("Invalid JSON on line 2"), whole.message());
        final var path = directory.resolve("lines.json");
        Files.writeString(path, text, StandardCharsets.UTF_8);
        final var streamed = failsWith(reader.read(LOCAL, Location.file(path.toString()), ScanOptions.defaults()),
                Kind.CORRUPT);
        assertTrue(streamed.message().startsWith("Invalid JSON on line 2"), streamed.message());
    }

    /**
     * Each layout streams through {@code batches}, and a broken one fails at its broken record.
     */
    @Test
    void testEachLayoutStreamsThroughBatches() throws Exception {
        for (final var text : List.of(LINES, ARRAY, OBJECTS)) {
            final var path = directory.resolve("t.json");
            Files.writeString(path, text, StandardCharsets.UTF_8);
            final var values = new ArrayList<Object>();
            try (var batches = new JSONReader(JSONOptions.defaults()).batches(LOCAL, Location.file(path.toString()),
                    1, ScanOptions.defaults(), null)) {
                batches.forEach(batch -> values.addAll(values(ok(batch))));
            }
            assertEquals(List.of(1L, 2L), values, text);
        }
        for (final var broken : List.of(List.of("{\n\"a\":1\n} 5", "Unexpected content after JSON object"),
                List.of("{\n\"a\":1", "Unterminated JSON object (missing closing \"}\")"))) {
            final var path = directory.resolve("bad.json");
            Files.writeString(path, broken.getFirst(), StandardCharsets.UTF_8);
            try (var batches = new JSONReader(JSONOptions.defaults()).batches(LOCAL, Location.file(path.toString()),
                    1, ScanOptions.defaults(), null)) {
                final var results = batches.toList();
                assertEquals(broken.get(1), failsWith(results.getLast(), Kind.CORRUPT).message());
            }
        }
    }

    @Nested
    class TheLayoutIsReadFromTheContent {

        /**
         * Reads {@code text} from a file named {@code name}, batched under a cap and whole without one.
         */
        private void check(final String name, final String text) throws Exception {
            final var path = directory.resolve(name);
            Files.writeString(path, text, StandardCharsets.UTF_8);
            final var location = Location.file(path.toString());
            final var reader = new JSONReader(JSONOptions.defaults());
            final var batched = ScanOptions.builder().maxRows(10_000_000L).maxBytes(10_000_000L).build();
            final var whole = ScanOptions.builder().maxRows(null).maxBytes(null).build();
            assertEquals(List.of(1L, 2L), values(ok(reader.read(LOCAL, location, batched))), "batched");
            assertEquals(List.of(1L, 2L), values(ok(reader.read(LOCAL, location, whole))), "whole");
        }

        @Test
        void testLinesJson() throws Exception {
            check("lines.json", LINES);
        }

        @Test
        void testArrayJsonl() throws Exception {
            check("array.jsonl", ARRAY);
        }

        @Test
        void testObjectsJsonl() throws Exception {
            check("objects.jsonl", OBJECTS);
        }

        @Test
        void testObjectsJson() throws Exception {
            check("objects.json", OBJECTS);
        }

        @Test
        void testReadStringOfJSONLines() {
            assertEquals(List.of(1L, 2L), values(read(LINES)));
            assertEquals(List.of(1L, 2L), values(read(OBJECTS)));
        }

        @Test
        void testContentAfterAnObjectIsCorrupt() {
            failsWith(new JSONReader(JSONOptions.defaults()).read("{\n\"a\":1\n} 5", ScanOptions.defaults()),
                    Kind.CORRUPT);
        }
    }
}
