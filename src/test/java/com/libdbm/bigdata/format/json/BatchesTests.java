package com.libdbm.bigdata.format.json;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A streamed JSON read decodes the sample and each later record straight into the value lists of its batch, with no
 * map a record: the schema is fixed from the sample, a key outside it fails
 * or is dropped, a skipped record leaves the batches aligned, and every message keeps its record number and text.
 */
class BatchesTests {

    private static final ScanOptions ALL = ScanOptions.builder().maxRows(null).maxBytes(null).build();

    private static final JSONOptions SAMPLED = JSONOptions.builder().sample(2).build();

    private final MemoryStorage storage = new MemoryStorage();

    private static Map<String, Object> row(final Object... pairs) {
        final var out = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            out.put((String) pairs[i], pairs[i + 1]);
        }
        return out;
    }

    private Location file(final String name, final String text) {
        final var location = ok(Location.parse("mem://batches/" + name));
        ok(storage.publish(location, text.getBytes(StandardCharsets.UTF_8)));
        return location;
    }

    // Every batch of size, or the failure that ends them, as the batches' row maps and then the failure.
    private List<Object> batches(final JSONOptions options, final Location location, final int size,
            final ScanOptions scan, final Schema schema) {
        final var out = new ArrayList<Object>();
        try (var stream = new JSONReader(options).batches(storage, location, size, scan, schema)) {
            for (final var iterator = stream.iterator(); iterator.hasNext();) {
                final Result<Table, ErrorDetails> batch = iterator.next();
                out.add(batch.ok() ? batch.value().rows()
                        : batch.error().kind().name() + ": " + batch.error().message());
            }
        }
        return out;
    }

    @Test
    @Timeout(10)
    void testAKeyOutsideTheSampleFailsWithItsMessage() {
        final var location = file("late.jsonl", "{\"a\":1}\n{\"a\":2}\n{\"a\":3}\n{\"b\":4,\"a\":5}\n");
        assertEquals(List.of(List.of(row("a", 1L), row("a", 2L)),
                "CORRUPT: JSON field \"b\" is absent from the schema inferred from the first 2 record(s); increase "
                        + "sample or use read for whole-file inference"),
                batches(SAMPLED, location, 2, ALL, null));
    }

    @Test
    @Timeout(10)
    void testAKeyOutsideTheSchemaIsDroppedUnderAProjectionOrAPinnedSchema() {
        final var location = file("drop.jsonl", "{\"a\":1,\"c\":0}\n{\"a\":2}\n{\"a\":3}\n{\"b\":4,\"a\":5}\n");
        final var projected = ScanOptions.builder().maxRows(null).maxBytes(null).projection(List.of("a")).build();
        assertEquals(List.of(List.of(row("a", 1L), row("a", 2L), row("a", 3L)), List.of(row("a", 5L))),
                batches(SAMPLED, location, 3, projected, null));
        final var pinned = new Schema(List.of(Field.of("a", DataType.INT64, true), Field.of("z", DataType.STRING,
                true)));
        assertEquals(List.of(List.of(row("a", 1L, "z", null), row("a", 2L, "z", null), row("a", 3L, "z", null)),
                List.of(row("a", 5L, "z", null))), batches(SAMPLED, location, 3, ALL, pinned));
    }

    @Test
    @Timeout(10)
    void testAMalformedRecordBetweenGoodOnesLeavesTheBatchesAligned() {
        final var location = file("lenient.jsonl", """
                {"a":1,"b":"x"}
                {"z":9,"a":2,"b":
                {"b":"y","a":3}
                {"a":4,"q":1} trailing
                {"a":5}
                """);
        final var lenient = SAMPLED.toBuilder().strict(false).build();
        assertEquals(List.of(List.of(row("a", 1L, "b", "x")), List.of(row("a", 3L, "b", "y")),
                List.of(row("a", 5L, "b", null))), batches(lenient, location, 1, ALL, null));
        assertEquals(List.of(List.of(row("a", 1L, "b", "x"), row("a", 3L, "b", "y")), List.of(row("a", 5L, "b",
                null))), batches(lenient, location, 2, ALL, null));
        assertEquals(List.of("CORRUPT: Invalid JSON on line 2: Unexpected end of input (at character 18)"),
                batches(SAMPLED, location, 2, ALL, null));
    }

    @Test
    @Timeout(10)
    void testAMalformedArrayElementIsSkippedInBatches() {
        final var location = file("lenient.json", "[{\"a\":1},{\"a\":},{\"a\":3},{\"a\":4}]");
        final var lenient = SAMPLED.toBuilder().strict(false).build();
        assertEquals(List.of(List.of(row("a", 1L), row("a", 3L)), List.of(row("a", 4L))),
                batches(lenient, location, 2, ALL, null));
        assertEquals(List.of("CORRUPT: Invalid JSON at array element 2: Unexpected character (at character 6)"),
                batches(SAMPLED, location, 2, ALL, null));
    }

    @Test
    @Timeout(10)
    void testATypeErrorNamesItsRecordAfterSeveralBatches() {
        final var location = file("kinds.jsonl", "{\"a\":1}\n{\"a\":2}\n\n{\"a\":3}\n{\"a\":4}\n{\"a\":\"x\"}\n");
        assertEquals(List.of(List.of(row("a", 1L), row("a", 2L)), List.of(row("a", 3L), row("a", 4L)),
                "SCHEMA: JSON record 5 of " + location + ": column \"a\" is int64, inferred from the first 2 "
                        + "record(s), but holds a string, \"x\"; pass an explicit schema or a larger sample"),
                batches(SAMPLED, location, 2, ALL, null));
    }

    @Test
    @Timeout(10)
    void testAPinnedSchemaRejectsAValueItContradicts() {
        final var location = file("pinned.jsonl", "{\"a\":\"x\"}\n{\"a\":5}\n");
        final var pinned = new Schema(List.of(Field.of("a", DataType.STRING, true)));
        assertEquals(List.of("INVALID: Column \"a\" is string but the value 5 is a Long"),
                batches(SAMPLED, location, 10, ALL, pinned));
    }

    @Test
    @Timeout(10)
    void testASampleReadsOnWhileAFieldIsNull() {
        final var location = file("nulls.jsonl", "{\"a\":1,\"n\":null}\n{\"a\":2}\n{\"a\":3}\n{\"a\":4,\"n\":7}\n");
        final var batches = batches(SAMPLED, location, 3, ALL, null);
        assertEquals(List.of(List.of(row("a", 1L, "n", null), row("a", 2L, "n", null), row("a", 3L, "n", null)),
                List.of(row("a", 4L, "n", 7L))), batches);
    }

    @Test
    @Timeout(10)
    void testFlattenAndItsCollisionsInBatches() {
        final var options = SAMPLED.toBuilder().flatten(true).build();
        final var location = file("flat.jsonl", "{\"u\":{\"n\":1}}\n{\"u\":{\"n\":2},\"u\":{\"n\":3}}\n"
                + "{\"u\":{\"n\":4}}\n{\"u.n\":5,\"u\":{\"n\":6}}\n");
        assertEquals(List.of(List.of(row("u.n", 1L), row("u.n", 3L), row("u.n", 4L)),
                "CORRUPT: JSON flattening produced the duplicate field \"u.n\": a literal key and a nested path "
                        + "collide on it. Read with flatten(false), or rename the field."),
                batches(options, location, 3, ALL, null));
        final var dropped = file("dropped.jsonl", "{\"a\":1}\n{\"a\":2}\n{\"x.y\":5,\"x\":{\"y\":6},\"a\":3}\n");
        final var projected = ScanOptions.builder().maxRows(null).maxBytes(null).projection(List.of("a")).build();
        assertEquals(List.of(List.of(row("a", 1L), row("a", 2L)),
                "CORRUPT: JSON flattening produced the duplicate field \"x.y\": a literal key and a nested path "
                        + "collide on it. Read with flatten(false), or rename the field."),
                batches(options, dropped, 2, projected, null));
    }

    @Test
    @Timeout(10)
    void testExpandIsStillRefused() {
        final var location = file("expand.jsonl", "{\"a\":[1]}\n");
        assertEquals(List.of("UNSUPPORTED: expand is not supported by batches"),
                batches(JSONOptions.builder().expand(true).build(), location, 2, ALL, null));
        failsWith(new JSONReader(JSONOptions.defaults()).read(storage, file("x.jsonl", "{\"a\":1}\n{\"b\":2}\n"),
                ScanOptions.builder().projection(List.of("nope")).build()), Kind.INVALID,
                "Unknown column(s) in projection: nope");
    }

    /**
     * An unknown projected column fails the same way on every read path.
     */
    @Test
    @Timeout(10)
    void testAnUnknownProjectedColumnIsReported() {
        final var location = file("p.jsonl", "{\"a\":1}\n{\"a\":2}\n");
        final var projected = List.of("a", "nope");
        final var uncapped = new ScanOptions(null, null, projected, null, null);
        final var reader = new JSONReader(JSONOptions.defaults());
        failsWith(reader.read(storage, location, uncapped), Kind.INVALID, "Unknown column(s) in projection: nope");
        failsWith(reader.read("{\"a\":1}\n", uncapped), Kind.INVALID, "Unknown column(s) in projection: nope");
        final var scan = JSONScan.of(storage, location, JSONOptions.defaults());
        failsWith(scan.read(uncapped), Kind.INVALID, "Unknown column(s) in projection: nope");
        failsWith(scan.read(ScanOptions.builder().projection(projected).build()), Kind.INVALID,
                "Unknown column(s) in projection: nope");
        ok(scan.read(new ScanOptions(null, null, List.of("a"), null, null)));
    }
}
