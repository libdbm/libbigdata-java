package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.SQLInvariantEvaluator;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.schema;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * Delta edges: NOT NULL is walked through nested types, time travel searches adjusted commit timestamps, a partition
 * date outside years 1 to 9999 is refused, a column Delta has no type for is refused, and a nested invariant refuses
 * the write. A DELETE on a table without vectors leaving its protocol is in {@link VectorRuleTests}.
 */
@Timeout(60)
class EdgeTests {

    @TempDir
    Path directory;

    private static Field nullable(final String name) {
        return Field.of(name, DataType.INT64, true);
    }

    private static Field required(final String name) {
        return Field.of(name, DataType.INT64, false);
    }

    /**
     * A one-entry map whose value is null.
     */
    private static Map<String, Object> nulled(final String key) {
        final var map = new LinkedHashMap<String, Object>();
        map.put(key, null);
        return map;
    }

    static Stream<Arguments> walked() {
        final var entry = Field.of("key_value", DataType.STRUCT, false).withChildren(List.of(Field.of("key",
                DataType.STRING, false), required("value")));
        return Stream.of(
                Arguments.of("a STRUCT member", Field.of("s", DataType.STRUCT).withChildren(List.of(required("a"))),
                        Map.of("a", 1L), nulled("a")),
                Arguments.of("a LIST element", Field.of("s", DataType.LIST).withChildren(List.of(required("element"))),
                        List.of(1L, 2L), Arrays.asList(1L, null)),
                Arguments.of("a MAP value", Field.of("s", DataType.MAP).withChildren(List.of(entry)),
                        Map.of("k", 1L), nulled("k")));
    }

    private static Table one(final Schema schema, final Object value) {
        final var values = new LinkedHashMap<String, Object>();
        values.put("s", value);
        return table(schema, List.of(values));
    }

    private Path root() {
        return directory.resolve("t");
    }

    @ParameterizedTest(name = "NOT NULL is walked through {0}")
    @MethodSource("walked")
    void testNOTNULLIsWalkedThrough(final String name, final Field field, final Object good, final Object bad) {
        final var schema = new Schema(List.of(field));
        final var writer = new DeltaWriter(DeltaOptions.defaults());
        ok(writer.write(LOCAL, location(root()), one(schema, good)));
        // The table refuses the NULL member itself (core's Columns.validate walks nested children), so no writer
        // sees it.
        final var values = new LinkedHashMap<String, Object>();
        values.put("s", bad);
        failsWith(Table.rows("t", List.of(values), schema), Kind.INVALID, "is declared non-nullable");
        // A NULL STRUCT, LIST or MAP is not a NULL member of one.
        ok(writer.write(LOCAL, location(root()), one(schema, null)));
    }

    @Test
    void testTimeTravelSearchesAdjustedCommitTimestamps() throws IOException {
        final var ids = schema(Field.of("id", DataType.INT64));
        for (var i = 0; i < 5; i++) {
            ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(root()), table(ids,
                    List.of(row("id", (long) i)))));
        }
        // A writer whose clock ran behind: raw 1000, 3000, 1100, 1200, 1300, adjusted 1000, 3000, 3001, 3002, 3003.
        final var stamps = List.of(1000L, 3000L, 1100L, 1200L, 1300L);
        for (var version = 0; version < stamps.size(); version++) {
            final var file = root().resolve("_delta_log").resolve(Replay.name(version));
            final var lines = new ArrayList<String>();
            for (final var line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                if (line.isBlank()) {
                    continue;
                }
                final var action = (Map<?, ?>) ok(JSON.parse(line, true));
                if (action.get("commitInfo") instanceof Map<?, ?> info) {
                    final var changed = new LinkedHashMap<Object, Object>(info);
                    changed.put("timestamp", stamps.get(version));
                    lines.add(JSON.write(Map.of("commitInfo", changed)));
                } else {
                    lines.add(line);
                }
            }
            Files.writeString(file, String.join("\n", lines) + "\n", StandardCharsets.UTF_8);
        }
        assertEquals(1, read(1250).size());
        assertEquals(3, read(3001).size());
    }

    private Table read(final long asOf) {
        return ok(new DeltaReader(DeltaOptions.builder().asOf(Instant.ofEpochMilli(asOf)).build()).read(LOCAL,
                location(root()), ScanOptions.defaults()));
    }

    @Test
    void testAPartitionDateOutsideYears1To9999IsRefused() {
        final var dated = schema(Field.of("d", DataType.DATE), nullable("v"));
        final var day = LocalDate.of(-43, 3, 15).atStartOfDay(ZoneOffset.UTC).toInstant();
        failsWith(new DeltaWriter(DeltaOptions.builder().partitions(List.of("d")).build()).write(LOCAL,
                location(root()), table(dated, List.of(row("d", day, "v", 1L)))), Kind.UNSUPPORTED,
                "A partition date must lie in years 1 to 9999: -43-3-15");
        // Refused before anything is written.
        assertFalse(Files.exists(root()));
    }

    @Test
    void testAColumnDeltaHasNoTypeForIsRefused() {
        final var values = new LinkedHashMap<String, Object>();
        values.put("n", null);
        failsWith(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(root()),
                table(schema(Field.of("n", DataType.NULL)), List.of(values))), Kind.UNSUPPORTED,
                "Delta has no type for a null column");
        assertFalse(Files.exists(root().resolve("_delta_log")));
    }

    @Test
    void testANestedInvariantRefusesTheWrite() throws IOException {
        final var nested = schema(Field.of("s", DataType.STRUCT).withChildren(List.of(nullable("a"))));
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(root()), table(nested,
                List.of(row("s", Map.of("a", 1L))))));
        // Declare an invariant on s.a in the table's schema.
        final var log = root().resolve("_delta_log");
        String metadata = null;
        for (final var line : Files.readAllLines(log.resolve(Replay.name(0)), StandardCharsets.UTF_8)) {
            if (line.contains("\"metaData\"")) {
                metadata = line;
            }
        }
        final var action = (Map<?, ?>) ok(JSON.parse(metadata, true));
        final var body = new LinkedHashMap<Object, Object>((Map<?, ?>) action.get("metaData"));
        final var declared = (String) body.get("schemaString");
        final var invariant = JSON.write(Map.of("expression", Map.of("expression", "s.a > 0")));
        body.put("schemaString", declared.replace("{\"name\":\"a\",\"type\":\"long\",\"nullable\":true,"
                + "\"metadata\":{}}",
                "{\"name\":\"a\",\"type\":\"long\",\"nullable\":true,\"metadata\":"
                        + JSON.write(Map.of("delta.invariants", invariant)) + "}"));
        Files.writeString(log.resolve(Replay.name(1)), JSON.write(Map.of("metaData", body)) + "\n",
                StandardCharsets.UTF_8);
        final var batch = table(nested, List.of(row("s", Map.of("a", 2L))));
        failsWith(new DeltaWriter(DeltaOptions.builder().invariants(new SQLInvariantEvaluator()).build()).write(LOCAL,
                location(root()), batch), Kind.UNSUPPORTED, "s.a");
        failsWith(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(root()), batch), Kind.UNSUPPORTED,
                "s.a");
    }

    @Test
    void testADeletionVectorDeclaringMoreDeletesThanItsFileHasRowsIsCorrupt() throws IOException {
        // The descriptor's cardinality is checked against the file's numRecords before
        // any byte of the vector is read.
        final var ids = schema(Field.of("id", DataType.INT64));
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(root()), table(ids, List.of(row("id", 1L),
                row("id", 2L)))));
        VectorRuleTests.vectors(root());
        ok(new DeltaMutations(LOCAL, location(root()), DeltaOptions.defaults()).delete(DeleteTests.where(
                values -> Long.valueOf(1L).equals(values.get("id"))), null));
        final var log = root().resolve("_delta_log").resolve(Replay.name(2));
        final var text = Files.readString(log, StandardCharsets.UTF_8);
        Files.writeString(log, text.replace("\"cardinality\":1", "\"cardinality\":5"), StandardCharsets.UTF_8);
        failsWith(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, location(root()), ScanOptions.defaults()),
                Kind.CORRUPT,
                "Deletion vector declares 5 deleted rows, but its data file has 2");
    }
}
