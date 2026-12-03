package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.iceberg.internal.Planner;
import com.libdbm.bigdata.format.iceberg.internal.Planner.Ref;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link Planner}'s snapshot selection, schema binding and refs, over hand-built metadata: each selection path, a
 * rollback, an expired id, {@code asOf} before the first snapshot, {@code current-snapshot-id} -1, and each schema
 * binding.
 */
class SnapshotTests {

    private static final String TABLE = "mem://test/t";

    private static final String SCHEMAS = "\"schemas\":[{\"type\":\"struct\",\"schema-id\":0,\"fields\":[{\"id\":1,"
            + "\"name\":\"a\",\"required\":false,\"type\":\"long\"}]},{\"type\":\"struct\",\"schema-id\":1,"
            + "\"fields\":[{\"id\":2,\"name\":\"b\",\"required\":false,\"type\":\"string\"}]}]";

    /**
     * Three snapshots at 1000, 2000 and 3000 ms, of schemas 0, 0 and 1, then the given members.
     */
    private static Map<String, Object> table(final String members) {
        return json("{" + SCHEMAS + ",\"current-schema-id\":1,\"snapshots\":["
                + "{\"snapshot-id\":10,\"timestamp-ms\":1000,\"schema-id\":0},"
                + "{\"snapshot-id\":20,\"timestamp-ms\":2000,\"schema-id\":0},"
                + "{\"snapshot-id\":30,\"timestamp-ms\":3000,\"schema-id\":1}]" + members + "}");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> json(final String text) {
        return (Map<String, Object>) JSON.parse(text, true).value();
    }

    private static ErrorDetails fails(final Runnable body, final Kind kind) {
        final var error = assertThrows(Malformed.class, body::run).details();
        assertEquals(kind, error.kind(), error.message());
        return error;
    }

    private static Object selected(final Map<String, Object> json, final Long id, final Instant asOf) {
        return Planner.select(json, id, asOf, TABLE).orElseThrow().get("snapshot-id");
    }

    private static Instant at(final long millis) {
        return Instant.ofEpochMilli(millis);
    }

    @Nested
    class ById {

        @Test
        void testASnapshotIsSelectedById() {
            assertEquals(20L, selected(table(",\"current-snapshot-id\":30"), 20L, null));
        }

        @Test
        void testAnUnknownIdIsMissingNamingThoseAvailable() {
            final var error = fails(() -> Planner.select(table(""), 99L, null, TABLE), Kind.MISSING);
            assertEquals("Iceberg table mem://test/t has no snapshot 99 (it may have been expired); available: "
                    + "10, 20, 30", error.message());
        }

        @Test
        void testAnExpiredIdIsMissing() {
            final var json = table(",\"snapshot-log\":[{\"snapshot-id\":5,\"timestamp-ms\":500}]");
            fails(() -> Planner.select(json, 5L, null, TABLE), Kind.MISSING);
        }

        @Test
        void testTheIdWinsOverAsOf() {
            assertEquals(10L, selected(table(""), 10L, at(5000)));
        }
    }

    @Nested
    class ByTime {

        private static final String LOG = ",\"current-snapshot-id\":10,\"snapshot-log\":["
                + "{\"snapshot-id\":10,\"timestamp-ms\":1000},{\"snapshot-id\":20,\"timestamp-ms\":2000},"
                + "{\"snapshot-id\":30,\"timestamp-ms\":3000},{\"snapshot-id\":10,\"timestamp-ms\":4000}]";

        @Test
        void testTheNewestLogEntryAtOrBeforeTheTimeIsSelected() {
            final var json = table(LOG);
            assertEquals(20L, selected(json, null, at(2000)));
            assertEquals(20L, selected(json, null, at(2999)));
            assertEquals(30L, selected(json, null, at(3000)));
        }

        @Test
        void testARollbackIsFollowed() {
            assertEquals(10L, selected(table(LOG), null, at(4500)));
        }

        @Test
        void testASubMillisecondTimeIncludesItsMillisecond() {
            assertEquals(20L, selected(table(LOG), null, at(2000).plusNanos(500_000)));
        }

        @Test
        void testOfEntriesAtOneTimeTheLaterWins() {
            final var json = table(",\"snapshot-log\":[{\"snapshot-id\":10,\"timestamp-ms\":1000},"
                    + "{\"snapshot-id\":20,\"timestamp-ms\":1000}]");
            assertEquals(20L, selected(json, null, at(1500)));
        }

        @Test
        void testWithoutALogTheSnapshotsTimestampsAreTheHistory() {
            final var json = table(",\"current-snapshot-id\":10");
            assertEquals(10L, selected(json, null, at(1999)));
            assertEquals(30L, selected(json, null, at(9000)));
        }

        @Test
        void testATimeBeforeTheFirstSnapshotIsMissing() {
            final var error = fails(() -> Planner.select(table(LOG), null, at(500), TABLE), Kind.MISSING);
            assertEquals("Iceberg table mem://test/t has no snapshot older than 1970-01-01T00:00:00.500Z",
                    error.message());
        }

        @Test
        void testAnExpiredSnapshotCurrentAtTheTimeIsMissing() {
            final var json = table(",\"snapshot-log\":[{\"snapshot-id\":5,\"timestamp-ms\":500},"
                    + "{\"snapshot-id\":10,\"timestamp-ms\":1000}]");
            final var error = fails(() -> Planner.select(json, null, at(700), TABLE), Kind.MISSING);
            assertEquals("Iceberg table mem://test/t was at snapshot 5 at 1970-01-01T00:00:00.700Z, but that "
                    + "snapshot has been expired", error.message());
        }

        @Test
        void testAStampBefore1970IsHistory() {
            final var json = json("{" + SCHEMAS + ",\"snapshots\":[{\"snapshot-id\":10,\"timestamp-ms\":-5000}]}");
            assertEquals(10L, selected(json, null, at(-1000)));
        }

        @Test
        void testAMalformedLogIsCorrupt() {
            fails(() -> Planner.select(table(",\"snapshot-log\":[{\"snapshot-id\":10}]"), null, at(1000), TABLE),
                    Kind.CORRUPT);
            fails(() -> Planner.select(table(",\"snapshot-log\":{}"), null, at(1000), TABLE), Kind.CORRUPT);
        }
    }

    @Nested
    class Current {

        @Test
        void testTheCurrentSnapshotIsSelected() {
            assertEquals(20L, selected(table(",\"current-snapshot-id\":20"), null, null));
        }

        @Test
        void testAnAbsentCurrentSnapshotIdIsTheLastSnapshot() {
            assertEquals(30L, selected(table(""), null, null));
        }

        @Test
        void testACurrentSnapshotIdOfMinusOneIsTheLastSnapshot() {
            assertEquals(30L, selected(table(",\"current-snapshot-id\":-1"), null, null));
        }

        @Test
        void testADanglingCurrentSnapshotIdIsCorrupt() {
            fails(() -> Planner.select(table(",\"current-snapshot-id\":7"), null, null, TABLE), Kind.CORRUPT);
        }

        @Test
        void testATableWithNoSnapshotIsAnEmptyPlan() {
            final var json = json("{" + SCHEMAS + ",\"current-schema-id\":0,\"snapshots\":[],"
                    + "\"current-snapshot-id\":-1}");
            assertEquals(Optional.empty(), Planner.select(json, null, null, TABLE));
            assertEquals(Optional.empty(), Planner.select(json, 5L, null, TABLE));
            assertEquals(Optional.empty(), Planner.select(json, null, at(1000), TABLE));
            final var selection = Planner.bind(json("{" + SCHEMAS + ",\"current-schema-id\":0}"), null, null,
                    TABLE);
            assertEquals(Optional.empty(), selection.snapshot());
            assertEquals("a", selection.schema().fields().getFirst().name());
        }
    }

    @Nested
    class Binding {

        @Test
        void testACurrentReadBindsTheCurrentSchema() {
            final var selection = Planner.bind(table(",\"current-snapshot-id\":20"), null, null, TABLE);
            assertEquals(20L, selection.snapshot().orElseThrow().get("snapshot-id"));
            assertEquals(1L, selection.definition().get("schema-id"));
            assertEquals(List.of("b"), selection.schema().fields().stream().map(field -> field.name()).toList());
            assertEquals(2, selection.schema().fields().getFirst().id());
        }

        @Test
        void testTimeTravelByIdBindsTheSnapshotsSchema() {
            final var selection = Planner.bind(table(""), 10L, null, TABLE);
            assertEquals(0L, selection.definition().get("schema-id"));
            assertEquals("a", selection.schema().fields().getFirst().name());
        }

        @Test
        void testTimeTravelByTimeBindsTheSnapshotsSchema() {
            assertEquals(0L, Planner.bind(table(""), null, at(2500), TABLE).definition().get("schema-id"));
            assertEquals(1L, Planner.bind(table(""), null, at(3500), TABLE).definition().get("schema-id"));
        }

        @Test
        void testASnapshotWithNoSchemaIdBindsTheCurrentSchema() {
            final var json = json("{" + SCHEMAS + ",\"current-schema-id\":1,\"snapshots\":["
                    + "{\"snapshot-id\":10,\"timestamp-ms\":1000}]}");
            assertEquals(1L, Planner.bind(json, 10L, null, TABLE).definition().get("schema-id"));
        }

        @Test
        void testADanglingSnapshotSchemaIdIsCorruptForEveryRead() {
            final var json = json("{" + SCHEMAS + ",\"current-schema-id\":1,\"snapshots\":["
                    + "{\"snapshot-id\":10,\"timestamp-ms\":1000,\"schema-id\":9}]}");
            final var error = fails(() -> Planner.bind(json, null, null, TABLE), Kind.CORRUPT);
            assertEquals("Iceberg snapshot references schema-id 9 but no schema declares it", error.message());
            fails(() -> Planner.bind(json, 10L, null, TABLE), Kind.CORRUPT);
        }

        @Test
        void testADanglingCurrentSchemaIdIsCorrupt() {
            final var json = json("{" + SCHEMAS + ",\"current-schema-id\":4,\"snapshots\":["
                    + "{\"snapshot-id\":10,\"timestamp-ms\":1000,\"schema-id\":0}]}");
            fails(() -> Planner.bind(json, null, null, TABLE), Kind.CORRUPT);
        }
    }

    @Nested
    class Refs {

        @Test
        void testRefsAreRead() {
            final var refs = Planner.refs(table(",\"current-snapshot-id\":30,\"refs\":{\"main\":{\"snapshot-id\":30,"
                    + "\"type\":\"branch\"},\"audit\":{\"snapshot-id\":20,\"type\":\"branch\","
                    + "\"min-snapshots-to-keep\":2,\"max-snapshot-age-ms\":60000},\"v1\":{\"snapshot-id\":10,"
                    + "\"type\":\"tag\",\"max-ref-age-ms\":1000}}"), TABLE);
            assertEquals(List.of("main", "audit", "v1"), List.copyOf(refs.keySet()));
            assertEquals(new Ref(30, "branch", null, null, null), refs.get("main"));
            assertEquals(new Ref(20, "branch", 2, 60000L, null), refs.get("audit"));
            assertEquals(new Ref(10, "tag", null, null, 1000L), refs.get("v1"));
        }

        @Test
        void testMainIsTheCurrentSnapshotWhenTheRefsOmitIt() {
            assertEquals(Map.of("main", new Ref(20, "branch", null, null, null)),
                    Planner.refs(table(",\"current-snapshot-id\":20"), TABLE));
            final var refs = Planner.refs(table(",\"refs\":{\"v1\":{\"snapshot-id\":10,\"type\":\"tag\"}}"), TABLE);
            assertEquals(new Ref(30, "branch", null, null, null), refs.get("main"));
        }

        @Test
        void testATableWithNoSnapshotHasNoMain() {
            assertTrue(Planner.refs(json("{\"snapshots\":[]}"), TABLE).isEmpty());
        }

        @Test
        void testMalformedRefsAreCorrupt() {
            fails(() -> Planner.refs(table(",\"refs\":[]"), TABLE), Kind.CORRUPT);
            fails(() -> Planner.refs(table(",\"refs\":{\"main\":{\"type\":\"branch\"}}"), TABLE), Kind.CORRUPT);
            fails(() -> Planner.refs(table(",\"refs\":{\"main\":{\"snapshot-id\":1}}"), TABLE), Kind.CORRUPT);
            fails(() -> Planner.refs(table(",\"refs\":{\"a\":{\"snapshot-id\":1,\"type\":\"branch\","
                    + "\"min-snapshots-to-keep\":\"2\"}}"), TABLE), Kind.CORRUPT);
        }
    }
}
