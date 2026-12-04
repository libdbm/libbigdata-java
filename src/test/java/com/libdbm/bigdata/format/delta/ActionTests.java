package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.delta.DeltaLog.Action;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.DeltaLog.Metadata;
import com.libdbm.bigdata.format.delta.DeltaLog.Protocol;
import com.libdbm.bigdata.format.delta.DeltaLog.Remove;
import com.libdbm.bigdata.format.delta.DeltaLog.Vector;
import com.libdbm.bigdata.format.delta.internal.Actions;
import com.libdbm.bigdata.format.delta.internal.Features;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link DeltaLog}'s actions, {@link Actions} and {@link Features}: the protocol check, each action's JSON against
 * the reference JSON, the round trip, the ignored and the malformed forms, every fixture's commit
 * lines, and the feature sets.
 */
class ActionTests {

    private static final Vector INLINE = new Vector("i", "wi5b=000010000siXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L", null,
            40, 6);

    private static final Vector RELATIVE = new Vector("u", "ab", 1, 4, 2);

    private static Optional<Action> parse(final String line) {
        return ok(Malformed.capture(() -> Actions.parse(line)));
    }

    private static void corrupt(final String line, final String message) {
        failsWith(Malformed.capture(() -> Actions.parse(line)), Kind.CORRUPT, message);
    }

    private static Protocol protocol(final int reader, final int writer, final List<String> readers,
            final List<String> writers) {
        return new Protocol(reader, writer, readers, writers);
    }

    @Test
    void testTheRecordsCopyTheirCollections() {
        final var features = new ArrayList<>(List.of("deletionVectors"));
        final var protocol = protocol(3, 7, features, null);
        features.add("x");
        assertEquals(List.of("deletionVectors"), protocol.readerFeatures());
        final var values = new HashMap<String, String>();
        values.put("a", null);
        final var add = new Add("p", values, 0, 0, true, null, null);
        values.put("b", "2");
        assertEquals(Collections.singletonMap("a", null), add.partitions());
        assertThrows(UnsupportedOperationException.class, () -> add.partitions().put("c", "3"));
        assertThrows(NullPointerException.class, () -> new Add(null, Map.of(), 0, 0, true, null, null));
        assertThrows(NullPointerException.class, () -> new Metadata("i", null, null, List.of(), Map.of(), null));
    }

    @Nested
    class LogEdgeCases {

        @Test
        void testAnUnknownReaderFeatureIsRejectedFailClosed() {
            assertTrue(Features.reader(protocol(1, 2, null, null), Map.of()).isEmpty());
            assertTrue(Features.reader(protocol(3, 7, List.of("deletionVectors"), null), Map.of()).isEmpty());
            // columnMapping is read in name mode.
            assertTrue(Features.reader(protocol(3, 7, List.of("columnMapping"), null), Map.of()).isEmpty());
            assertTrue(Features.reader(protocol(3, 7, List.of("variantType"), null), Map.of()).isPresent());
            // Reader version 2 (column mapping) is read in name mode and refused in id mode.
            assertTrue(Features.reader(protocol(2, 5, null, null), Map.of()).isEmpty());
            assertTrue(Features.reader(protocol(2, 5, null, null), Map.of(Schemas.MODE, "id")).isPresent());
        }
    }

    @Nested
    class Writing {

        @Test
        void testEachActionIsWritten() {
            assertEquals("{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}",
                    Actions.write(protocol(1, 2, null, null)));
            assertEquals("{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":"
                    + "[\"deletionVectors\"],\"writerFeatures\":[]}}",
                    Actions.write(protocol(3, 7, List.of("deletionVectors"), List.of())));
            assertEquals("{\"metaData\":{\"id\":\"i\",\"name\":\"n\",\"format\":{\"provider\":\"parquet\","
                    + "\"options\":{}},\"schemaString\":\"s\",\"partitionColumns\":[\"p\"],"
                    + "\"configuration\":{\"k\":\"v\"},"
                    + "\"createdTime\":5}}",
                    Actions.write(new Metadata("i", "n", "s", List.of("p"), Map.of("k", "v"), 5L)));
            assertEquals("{\"metaData\":{\"id\":\"i\",\"format\":{\"provider\":\"parquet\",\"options\":{}},"
                    + "\"schemaString\":\"{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[]}\",\"partitionColumns\":[],"
                    + "\"configuration\":{}}}",
                    Actions.write(new Metadata("i", null, "{\"type\":\"struct\",\"fields\":[]}", List.of(), Map.of(),
                            null)));
            assertEquals("{\"add\":{\"path\":\"x=1/part-00000-a b.parquet\",\"partitionValues\":{\"x\":\"1\"},"
                    + "\"size\":10,\"modificationTime\":1700000000000,\"dataChange\":false,\"stats\":"
                    + "\"{\\\"numRecords\\\":3,\\\"minValues\\\":{\\\"a\\\":\\\"é\\\"}}\",\"deletionVector\":"
                    + "{\"storageType\":\"i\",\"pathOrInlineDv\":"
                    + "\"wi5b=000010000siXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L\",\"sizeInBytes\":40,\"cardinality\":6}}}",
                    Actions.write(new Add("x=1/part-00000-a b.parquet", Map.of("x", "1"), 10, 1_700_000_000_000L,
                            false, "{\"numRecords\":3,\"minValues\":{\"a\":\"é\"}}", INLINE)));
            assertEquals("{\"add\":{\"path\":\"p\",\"partitionValues\":{},\"size\":0,\"modificationTime\":0,"
                    + "\"dataChange\":true}}", Actions.write(new Add("p", Map.of(), 0, 0, true, null, null)));
            assertEquals("{\"remove\":{\"path\":\"p\",\"deletionTimestamp\":3,\"dataChange\":true,\"deletionVector\":"
                    + "{\"storageType\":\"u\",\"pathOrInlineDv\":\"ab\",\"offset\":1,\"sizeInBytes\":4,"
                    + "\"cardinality\":2}}}", Actions.write(new Remove("p", 3L, true, RELATIVE)));
            assertEquals("{\"remove\":{\"path\":\"p\",\"dataChange\":true}}",
                    Actions.write(new Remove("p", null, true, null)));
        }

        @Test
        void testANullPartitionValueIsWrittenAsNull() {
            final var values = new HashMap<String, String>();
            values.put("x", null);
            // JSON null is the protocol's null partition value.
            assertEquals("{\"add\":{\"path\":\"p\",\"partitionValues\":{\"x\":null},\"size\":1,"
                    + "\"modificationTime\":2,\"dataChange\":true}}",
                    Actions.write(new Add("p", values, 1, 2, true, null, null)));
        }
    }

    @Nested
    class Reading {

        @Test
        void testEachActionRoundTrips() {
            final var nulls = new LinkedHashMap<String, String>();
            nulls.put("a", "1");
            nulls.put("b", null);
            final List<Action> actions = List.of(protocol(1, 2, null, null),
                    protocol(3, 7, List.of("deletionVectors", "columnMapping"), List.of("appendOnly")),
                    protocol(3, 7, List.of(), List.of()),
                    new Metadata("id", "name", "{}", List.of("a", "b"), Map.of("delta.appendOnly", "true"), 7L),
                    new Metadata("id", null, "{}", List.of(), Map.of(), null),
                    new Add("p", nulls, 1, 2, false, "{}", INLINE), new Add("q", Map.of(), 0, 0, true, null, RELATIVE),
                    new Remove("p", 9L, false, INLINE), new Remove("q", null, true, null));
            for (final var action : actions) {
                assertEquals(Optional.of(action), parse(Actions.write(action)), () -> Actions.write(action));
            }
        }

        @Test
        void testOmittedFieldsTakeDefaults() {
            assertEquals(new Add("p", Map.of(), 0, 0, true, null, null), parse("{\"add\":{\"path\":\"p\"}}").get());
            assertEquals(new Remove("p", null, true, null), parse("{\"remove\":{\"path\":\"p\"}}").get());
            assertEquals(new Metadata("i", null, "s", List.of(), Map.of(), null),
                    parse("{\"metaData\":{\"id\":\"i\",\"schemaString\":\"s\"}}").get());
            assertEquals(protocol(1, 1, null, null),
                    parse("{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":1}}").get());
            assertEquals(new Add("p", Map.of(), 0, 0, true, null, null), parse("{\"add\":{\"path\":\"p\","
                    + "\"partitionValues\":null,\"stats\":null,\"deletionVector\":null,\"dataChange\":null}}").get());
        }

        @Test
        void testWholeSizesAndTimesWrittenAsDoublesRead() {
            // A whole number written as a double reads; a fraction is CORRUPT.
            final var add = (Add) parse("{\"add\":{\"path\":\"p\",\"size\":10.0,\"modificationTime\":2.0}}").get();
            assertEquals(10, add.size());
            assertEquals(2, add.modified());
            assertEquals(4L, ((Remove) parse("{\"remove\":{\"path\":\"p\",\"deletionTimestamp\":4.0}}").get())
                    .deleted());
            corrupt("{\"add\":{\"path\":\"p\",\"size\":10.9}}", "\"size\" is not a non-negative integer (got 10.9)");
            corrupt("{\"remove\":{\"path\":\"p\",\"deletionTimestamp\":4.7}}",
                    "\"deletionTimestamp\" is not a non-negative integer (got 4.7)");
        }

        @Test
        void testOtherActionsAreIgnored() {
            for (final var line : List.of("{\"commitInfo\":{\"timestamp\":1}}", "{\"txn\":{\"appId\":\"a\","
                    + "\"version\":1}}", "{\"cdc\":{\"path\":\"c\"}}", "{\"domainMetadata\":{\"domain\":\"d\"}}",
                    "{\"checkpointMetadata\":{\"version\":1}}", "{}")) {
                assertEquals(Optional.empty(), parse(line), line);
            }
        }

        @Test
        void testTheFirstOfProtocolMetadataAddAndRemoveIsRead() {
            assertEquals(new Remove("r", null, true, null),
                    parse("{\"commitInfo\":{},\"remove\":{\"path\":\"r\"}}").get());
            corrupt("{\"remove\":{\"path\":\"r\"},\"add\":5}", "Malformed Delta add action: not a JSON object");
            assertEquals(protocol(1, 2, null, null), parse("{\"add\":{\"path\":\"p\"},\"protocol\":"
                    + "{\"minReaderVersion\":1,\"minWriterVersion\":2}}").get());
        }

        @Test
        void testTheKeys() {
            assertEquals("p", new Add("p", Map.of(), 0, 0, true, null, null).key());
            assertEquals("p|uab@1", new Add("p", Map.of(), 0, 0, true, null, RELATIVE).key());
            assertEquals("p|iwi5b=000010000siXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L@null",
                    new Remove("p", null, true, INLINE).key());
            final var add = new Add("p", Map.of(), 1, 2, true, "{}", null);
            assertEquals(new Add("p", Map.of(), 1, 2, true, "{}", RELATIVE), add.with(RELATIVE));
            assertNull(add.with(RELATIVE).with(null).vector());
        }

        @Test
        void testEveryFixtureCommitLineParses() throws IOException, URISyntaxException {
            final var root = Path.of(Objects.requireNonNull(ActionTests.class.getResource("README.md")).toURI())
                    .getParent();
            final var counts = new HashMap<String, Integer>();
            try (Stream<Path> paths = Files.walk(root)) {
                final var commits = paths.filter(path -> path.toString().endsWith(".json")
                        && path.getParent().getFileName().toString().equals("_delta_log")).toList();
                assertFalse(commits.isEmpty());
                for (final var commit : commits) {
                    for (final var line : Files.readAllLines(commit)) {
                        if (line.isBlank()) {
                            continue;
                        }
                        final var action = parse(line);
                        action.ifPresent(found -> counts.merge(found.getClass().getSimpleName(), 1, Integer::sum));
                        action.ifPresent(found -> assertEquals(action, parse(Actions.write(found))));
                    }
                }
            }
            assertTrue(counts.keySet().containsAll(List.of("Protocol", "Metadata", "Add", "Remove")), counts::toString);
        }
    }

    @Nested
    class MalformedForms {

        @Test
        void testMalformedJSONIsCorrupt() {
            failsWith(Malformed.capture(() -> Actions.parse("{\"add\":")), Kind.CORRUPT);
            corrupt("[1]", "Malformed Delta log line: not a JSON object");
            corrupt("\"add\"", "Malformed Delta log line: not a JSON object");
        }

        @Test
        void testAnActionThatIsNotAnObjectIsCorrupt() {
            corrupt("{\"add\":null}", "Malformed Delta add action: not a JSON object");
            corrupt("{\"protocol\":[]}", "Malformed Delta protocol action: not a JSON object");
            corrupt("{\"metaData\":\"x\"}", "Malformed Delta metaData action: not a JSON object");
            corrupt("{\"remove\":1}", "Malformed Delta remove action: not a JSON object");
        }

        @Test
        void testEachMalformedFieldIsCorrupt() {
            corrupt("{\"protocol\":{\"minWriterVersion\":2}}",
                    "Malformed Delta protocol action: \"minReaderVersion\" is not a 32-bit integer (got null)");
            corrupt("{\"protocol\":{\"minReaderVersion\":1.0,\"minWriterVersion\":2}}",
                    "Malformed Delta protocol action: \"minReaderVersion\" is not an integer (got 1.0)");
            corrupt("{\"protocol\":{\"minReaderVersion\":\"1\",\"minWriterVersion\":2}}",
                    "Malformed Delta protocol action: \"minReaderVersion\" is not an integer (got \"1\")");
            corrupt("{\"protocol\":{\"minReaderVersion\":4294967296,\"minWriterVersion\":2}}",
                    "\"minReaderVersion\" is not a 32-bit integer (got 4294967296)");
            corrupt("{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":99999999999999999999}}",
                    "\"minWriterVersion\" is not an integer (got 99999999999999999999)");
            corrupt("{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[1]}}",
                    "\"readerFeatures\" is not a list of strings");
            corrupt("{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"writerFeatures\":\"a\"}}",
                    "\"writerFeatures\" is not a list of strings");
            corrupt("{\"metaData\":{\"schemaString\":\"s\"}}",
                    "Malformed Delta metaData action: \"id\" is not a string (got null)");
            corrupt("{\"metaData\":{\"id\":\"i\"}}", "\"schemaString\" is not a string");
            corrupt("{\"metaData\":{\"id\":\"i\",\"schemaString\":\"s\",\"name\":3}}", "\"name\" is not a string");
            corrupt("{\"metaData\":{\"id\":\"i\",\"schemaString\":\"s\",\"configuration\":{\"a\":1}}}",
                    "\"configuration\" is not a map of strings");
            corrupt("{\"metaData\":{\"id\":\"i\",\"schemaString\":\"s\",\"partitionColumns\":{}}}",
                    "\"partitionColumns\" is not a list of strings");
            corrupt("{\"metaData\":{\"id\":\"i\",\"schemaString\":\"s\",\"createdTime\":\"t\"}}",
                    "\"createdTime\" is not an integer");
            corrupt("{\"add\":{}}", "Malformed Delta add action: \"path\" is not a string (got null)");
            corrupt("{\"add\":{\"path\":\"p\",\"size\":\"1\"}}", "\"size\" is not a non-negative integer");
            corrupt("{\"add\":{\"path\":\"p\",\"modificationTime\":true}}",
                    "\"modificationTime\" is not a non-negative integer");
            corrupt("{\"add\":{\"path\":\"p\",\"dataChange\":1}}", "\"dataChange\" is not a boolean");
            corrupt("{\"add\":{\"path\":\"p\",\"stats\":{}}}", "\"stats\" is not a string");
            corrupt("{\"add\":{\"path\":\"p\",\"partitionValues\":[]}}", "\"partitionValues\" is not a map of strings");
            corrupt("{\"add\":{\"path\":\"p\",\"partitionValues\":{\"a\":1}}}",
                    "\"partitionValues\" is not a map of strings");
            corrupt("{\"add\":{\"path\":\"p\",\"deletionVector\":1}}", "\"deletionVector\" is not a JSON object");
            corrupt("{\"remove\":{\"path\":7}}", "Malformed Delta remove action: \"path\" is not a string (got 7)");
            corrupt("{\"remove\":{\"path\":\"p\",\"deletionTimestamp\":\"x\"}}", "\"deletionTimestamp\" is not");
        }

        @Test
        void testEachMalformedDeletionVectorFieldIsCorrupt() {
            final var good = "\"storageType\":\"u\",\"pathOrInlineDv\":\"ab\",\"sizeInBytes\":4,\"cardinality\":2";
            corrupt("{\"add\":{\"path\":\"p\",\"deletionVector\":{" + good.replace("\"storageType\":\"u\",", "")
                    + "}}}", "Malformed Delta add deletionVector action: \"storageType\" is not a string (got null)");
            corrupt("{\"remove\":{\"path\":\"p\",\"deletionVector\":{" + good.replace("\"ab\"", "5") + "}}}",
                    "Malformed Delta remove deletionVector action: \"pathOrInlineDv\" is not a string (got 5)");
            corrupt("{\"add\":{\"path\":\"p\",\"deletionVector\":{" + good.replace("4", "4.5") + "}}}",
                    "\"sizeInBytes\" is not an integer (got 4.5)");
            corrupt("{\"add\":{\"path\":\"p\",\"deletionVector\":{" + good.replace(",\"cardinality\":2", "") + "}}}",
                    "\"cardinality\" is not an integer (got null)");
            corrupt("{\"add\":{\"path\":\"p\",\"deletionVector\":{" + good + ",\"offset\":4294967296}}}",
                    "\"offset\" is not a 32-bit integer (got 4294967296)");
            corrupt("{\"add\":{\"path\":\"p\",\"deletionVector\":{" + good + ",\"offset\":\"1\"}}}",
                    "\"offset\" is not an integer");
        }
    }

    @Nested
    class FeatureSets {

        @Test
        void testEveryReaderFeatureAndItsNeighbours() {
            for (final var feature : List.of("deletionVectors", "columnMapping", "timestampNtz", "v2Checkpoint")) {
                assertTrue(Features.reader(protocol(3, 7, List.of(feature), List.of()), Map.of()).isEmpty(), feature);
            }
            assertTrue(Features.reader(protocol(3, 7, List.of("deletionVectors", "columnMapping", "timestampNtz"),
                    null), Map.of()).isEmpty());
            assertTrue(Features.reader(protocol(3, 7, null, null), Map.of()).isEmpty());
            // v2Checkpoint is read; its neighbour v2Checkpoints is not.
            for (final var feature : List.of("timestampNTZ", "deletionVector", "v2Checkpoints", "typeWidening",
                    "variantType", "vacuumProtocolCheck", "appendOnly", "")) {
                assertEquals(Optional.of("unsupported reader feature \"" + feature + "\""),
                        Features.reader(protocol(3, 7, List.of("deletionVectors", feature), null), Map.of()), feature);
            }
            assertTrue(Features.reader(protocol(0, 2, null, null), Map.of()).isEmpty());
            assertTrue(Features.reader(protocol(1, 7, null, List.of("generatedColumns")), Map.of()).isEmpty());
            assertTrue(Features.reader(protocol(2, 5, null, null), Map.of(Schemas.MODE, "name")).isEmpty());
            assertEquals(Optional.of("unsupported column mapping mode \"id\""),
                    Features.reader(protocol(3, 7, List.of("columnMapping"), null), Map.of(Schemas.MODE, "id")));
            assertEquals(Optional.of("unsupported minReaderVersion 4"),
                    Features.reader(protocol(4, 7, List.of(), List.of()), Map.of()));
        }

        @Test
        void testEveryWriterFeatureAndItsNeighbours() {
            for (final var feature : List.of("appendOnly", "invariants", "deletionVectors", "timestampNtz",
                    "domainMetadata")) {
                assertTrue(Features.writer(protocol(3, 7, null, List.of(feature))).isEmpty(), feature);
            }
            assertTrue(Features.writer(protocol(1, 7, null, null)).isEmpty());
            for (final var feature : List.of("columnMapping", "checkConstraints", "generatedColumns",
                    "changeDataFeed", "identityColumns", "rowTracking", "inCommitTimestamp", "invariant", "")) {
                assertEquals(Optional.of("unsupported writer feature \"" + feature + "\""),
                        Features.writer(protocol(3, 7, null, List.of("appendOnly", feature))), feature);
            }
            assertTrue(Features.writer(protocol(1, 1, null, null)).isEmpty());
            assertTrue(Features.writer(protocol(3, 2, List.of("x"), null)).isEmpty());
            for (final var version : List.of(3, 4, 5, 6, 8)) {
                assertEquals(Optional.of("unsupported minWriterVersion " + version),
                        Features.writer(protocol(1, version, null, null)));
            }
        }
    }
}
