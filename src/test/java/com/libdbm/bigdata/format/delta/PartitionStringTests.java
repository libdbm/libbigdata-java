package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.WriterTests.actions;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * In a Delta table's {@code partitionValues}, only a null or an empty string is NULL: the texts {@code "null"} and
 * {@code "__HIVE_DEFAULT_PARTITION__"} are values, and a NULL never shares a file with them: the texts read back as
 * written and NULL as NULL, and a NULL and the Hive marker text are different files, each by a whole and a streamed
 * write; DuckDB's read is in {@link DuckDBTests}. An empty string goes under the Hive marker directory with the NULLs,
 * as Spark puts it, and a streamed write's partition cap is applied before any file opens.
 */
@Timeout(60)
class PartitionStringTests {

    private static final List<String> VALUES = Arrays.asList("null", "__HIVE_DEFAULT_PARTITION__", null, "x");

    private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64),
            Field.of("p", DataType.STRING)));

    @TempDir
    Path directory;

    private static DeltaWriter by(final String column, final Integer cap) {
        return new DeltaWriter(DeltaOptions.builder().partitions(List.of(column)).maxPartitions(cap).build());
    }

    /**
     * One row per value of {@code values}, {@code id} its index and {@code p} the value.
     */
    static Table rows(final List<String> values) {
        final var out = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < values.size(); i++) {
            out.add(row("id", (long) i, "p", values.get(i)));
        }
        return table(SCHEMA, out);
    }

    private Path root() {
        return directory.resolve("t");
    }

    /**
     * Writes {@code table} whole, or streamed in batches of one row when {@code streamed}.
     */
    private Result<Long, ErrorDetails> write(final DeltaWriter writer, final Table table, final boolean streamed) {
        if (!streamed) {
            return writer.write(LOCAL, location(root()), table);
        }
        final var batches = IntStream.range(0, table.size()).mapToObj(i -> Result.<Table, ErrorDetails>ok(table
                .slice(i, i + 1)));
        return writer.write(LOCAL, location(root()), table.schema(), batches);
    }

    private Map<Long, Object> read() {
        final var out = new HashMap<Long, Object>();
        for (final var row : FixtureTests.read(root(), null).rows()) {
            out.put((Long) row.get("id"), row.get("p"));
        }
        return out;
    }

    private List<Map<?, ?>> adds() throws IOException {
        final var out = new ArrayList<Map<?, ?>>();
        for (final var action : actions(root(), 0)) {
            if (action.get("add") instanceof Map<?, ?> add) {
                out.add(add);
            }
        }
        return out;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testTheTextsReadBackAsWrittenAndNULLAsNULL(final boolean streamed) {
        ok(write(by("p", null), rows(VALUES), streamed));
        final var expected = new HashMap<Long, Object>();
        for (var i = 0; i < VALUES.size(); i++) {
            expected.put((long) i, VALUES.get(i));
        }
        assertEquals(expected, read());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testANULLAndTheHiveMarkerTextAreDifferentFiles(final boolean streamed) throws IOException {
        ok(write(by("p", null), rows(VALUES), streamed));
        final var adds = adds();
        assertEquals(4, adds.size());
        final var partitions = adds.stream().map(add -> ((Map<?, ?>) add.get("partitionValues")).get("p"))
                .map(String::valueOf).sorted().toList();
        // A NULL is written as Spark writes it, JSON null, shown here as "null" beside the text "null".
        assertEquals(List.of("__HIVE_DEFAULT_PARTITION__", "null", "null", "x"), partitions);
        assertEquals(1, adds.stream().filter(add -> ((Map<?, ?>) add.get("partitionValues")).containsKey("p")
                && ((Map<?, ?>) add.get("partitionValues")).get("p") == null).count());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAnEmptyStringGoesUnderTheHiveMarkerWithTheNULLs(final boolean streamed) throws IOException {
        ok(write(by("p", null), rows(Arrays.asList("", null)), streamed));
        for (final var add : adds()) {
            // The logged path is URL-encoded, as the protocol has it.
            assertTrue(((String) add.get("path")).startsWith("p%3D__HIVE_DEFAULT_PARTITION__/"),
                    String.valueOf(add.get("path")));
        }
        try (Stream<Path> paths = Files.list(root())) {
            assertEquals(List.of("_delta_log", "p=__HIVE_DEFAULT_PARTITION__"), paths.map(path -> path.getFileName()
                    .toString()).sorted(Comparator.naturalOrder()).toList());
        }
        final var expected = new HashMap<Long, Object>();
        expected.put(0L, null);
        expected.put(1L, null);
        assertEquals(expected, read());
    }

    /**
     * A streamed batch past the cap fails before any of its files opens, as a whole write does.
     */
    @Test
    void testThePartitionCapIsAppliedBeforeAFileOpens() throws IOException {
        final var table = rows(List.of("a", "b", "c"));
        failsWith(by("p", 2).write(LOCAL, location(root()), table.schema(), Stream.of(Result.ok(table))),
                Kind.LIMIT, "would create more than 2 partitions");
        try (Stream<Path> paths = Files.walk(directory)) {
            assertEquals(List.of(), paths.filter(Files::isRegularFile).toList());
        }
    }
}
