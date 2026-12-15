package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.iceberg.internal.Metadata;
import com.libdbm.bigdata.format.iceberg.internal.Schemas;
import com.libdbm.bigdata.format.iceberg.internal.Specs;
import com.libdbm.bigdata.format.iceberg.internal.Specs.Declared;
import com.libdbm.bigdata.format.iceberg.internal.Specs.Partition;
import com.libdbm.bigdata.format.iceberg.internal.Specs.Source;
import com.libdbm.bigdata.format.iceberg.internal.Specs.Spec;
import com.libdbm.bigdata.format.iceberg.internal.Transform;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link Specs}: each transform's field parsed, the version 1 form, {@code current}, reuse and registration,
 * {@code last-partition-id}, each result type's Avro schema, and both fixtures' specs.
 */
class SpecTests {

    private static final String TABLE = "mem://test/t";

    private static Map<String, Object> json(final String text) {
        @SuppressWarnings("unchecked")
        final var json = (Map<String, Object>) JSON.parse(text, true).value();
        return json;
    }

    private static ErrorDetails fails(final Runnable body, final Kind kind) {
        final var error = assertThrows(Malformed.class, body::run).details();
        assertEquals(kind, error.kind(), error.message());
        return error;
    }

    private static String field(final String name, final int source, final int id, final String transform) {
        return "{\"name\":\"" + name + "\",\"transform\":\"" + transform + "\",\"source-id\":" + source
                + ",\"field-id\":" + id + "}";
    }

    /**
     * A schema of every type a transform takes, ids 1 to 8.
     */
    private static Schema schema() {
        return new Schema(List.of(Field.of("i", DataType.INT64).withId(1), Field.of("s", DataType.STRING).withId(2),
                Field.of("d", DataType.DATE).withId(3), Field.of("ts", DataType.TIMESTAMP).withId(4),
                Field.decimal("m", 10, 2).withId(5), Field.of("b", DataType.BOOLEAN).withId(6),
                Field.of("t", DataType.TIME).withId(7), Field.of("x", DataType.BINARY).withId(8)));
    }

    private static Source source(final String name, final String column, final int id, final Transform transform,
            final DataType type) {
        return new Source(name, column, id, transform, type, null, null);
    }

    @Nested
    class Parsing {

        @Test
        void testEachTransformsFieldParses() {
            final var transforms = List.of("identity", "bucket[16]", "truncate[4]", "year", "month", "day", "hour",
                    "void");
            final var fields = new StringBuilder();
            for (var index = 0; index < transforms.size(); index++) {
                fields.append(index == 0 ? "" : ",").append(field("f" + index, index + 1, 1000 + index,
                        transforms.get(index)));
            }
            final var specs = Specs.specs(json("{\"partition-specs\":[{\"spec-id\":0,\"fields\":[]},{\"spec-id\":3,"
                    + "\"fields\":[" + fields + "]}]}"), TABLE);
            assertEquals(2, specs.size());
            assertEquals(new Spec(0, List.of()), specs.getFirst());
            final var spec = specs.get(1);
            assertEquals(3, spec.id());
            for (var index = 0; index < transforms.size(); index++) {
                final var declared = spec.fields().get(index);
                assertEquals(new Declared("f" + index, index + 1, 1000 + index, transforms.get(index)), declared);
                assertEquals(transforms.get(index), declared.parsed().orElseThrow().name());
            }
        }

        @Test
        void testAnUnknownTransformIsKeptByName() {
            final var spec = Specs.specs(json("{\"partition-specs\":[{\"spec-id\":0,\"fields\":["
                    + field("z", 1, 1000, "zorder") + "," + field("b", 2, 1001, "bucket[0]") + "]}]}"), TABLE)
                    .getFirst();
            assertEquals("zorder", spec.fields().getFirst().transform());
            assertEquals(Optional.empty(), spec.fields().getFirst().parsed());
            assertEquals(Optional.empty(), spec.fields().get(1).parsed());
        }

        @Test
        void testAVersion1PartitionSpecParses() {
            final var specs = Specs.specs(json("{\"default-spec-id\":2,\"partition-spec\":["
                    + "{\"name\":\"a\",\"transform\":\"identity\",\"source-id\":1},"
                    + "{\"name\":\"b\",\"transform\":\"day\",\"source-id\":3}]}"), TABLE);
            assertEquals(List.of(new Spec(2, List.of(new Declared("a", 1, 1000, "identity"),
                    new Declared("b", 3, 1001, "day")))), specs);
            assertEquals(List.of(new Spec(0, List.of())), Specs.specs(json("{\"partition-spec\":[]}"), TABLE));
        }

        @Test
        void testPartitionSpecsWinOverAVersion1Spec() {
            final var specs = Specs.specs(json("{\"partition-specs\":[{\"spec-id\":4,\"fields\":[]}],"
                    + "\"partition-spec\":[{\"name\":\"a\",\"transform\":\"identity\",\"source-id\":1}]}"), TABLE);
            assertEquals(List.of(new Spec(4, List.of())), specs);
        }

        @Test
        void testNoSpecsParseEmpty() {
            assertEquals(List.of(), Specs.specs(json("{}"), TABLE));
        }

        @Test
        void testAMalformedSpecIsCorrupt() {
            for (final var text : List.of("{\"partition-specs\":{}}", "{\"partition-specs\":[1]}",
                    "{\"partition-specs\":[{\"spec-id\":\"0\",\"fields\":[]}]}",
                    "{\"partition-specs\":[{\"spec-id\":0,\"fields\":{}}]}",
                    "{\"partition-specs\":[{\"spec-id\":0,\"fields\":[{\"name\":1,\"transform\":\"identity\","
                            + "\"source-id\":1,\"field-id\":1000}]}]}",
                    "{\"partition-specs\":[{\"spec-id\":0,\"fields\":[{\"name\":\"a\",\"transform\":\"identity\","
                            + "\"field-id\":1000}]}]}",
                    "{\"partition-specs\":[{\"spec-id\":0,\"fields\":[{\"name\":\"a\",\"transform\":\"identity\","
                            + "\"source-id\":4294967296,\"field-id\":1000}]}]}",
                    "{\"partition-spec\":{}}")) {
                fails(() -> Specs.specs(json(text), TABLE), Kind.CORRUPT);
            }
            assertEquals("Iceberg metadata field \"partition-specs\" is malformed (corrupt metadata) in mem://test/t",
                    fails(() -> Specs.specs(json("{\"partition-specs\":[1]}"), TABLE), Kind.CORRUPT).message());
        }
    }

    @Nested
    class Current {

        @Test
        void testTheDefaultSpecsFieldsComeFromTheSchema() {
            final var json = json("{\"default-spec-id\":1,\"partition-specs\":[{\"spec-id\":0,\"fields\":[]},"
                    + "{\"spec-id\":1,\"fields\":[" + field("i_bucket", 1, 1000, "bucket[4]") + ","
                    + field("ts_day", 4, 1001, "day") + "," + field("m", 5, 1002, "identity") + ","
                    + field("s_trunc", 2, 1003, "truncate[3]") + "]}]}");
            assertEquals(List.of(source("i_bucket", "i", 1, new Transform.Bucket(4), DataType.INT32),
                    source("ts_day", "ts", 4, new Transform.Day(), DataType.DATE),
                    new Source("m", "m", 5, new Transform.Identity(), DataType.DECIMAL, 10, 2),
                    source("s_trunc", "s", 2, new Transform.Truncate(3), DataType.STRING)),
                    Specs.current(json, schema(), TABLE, null));
            assertEquals(List.of(), Specs.current(json, schema(), TABLE, 0));
        }

        @Test
        void testWithNoDefaultSpecIdSpec0IsCurrent() {
            final var json = json("{\"partition-specs\":[{\"spec-id\":0,\"fields\":[" + field("d", 3, 1000, "year")
                    + "]},{\"spec-id\":1,\"fields\":[]}]}");
            assertEquals(List.of(source("d", "d", 3, new Transform.Year(), DataType.INT32)),
                    Specs.current(json, schema(), TABLE, null));
        }

        @Test
        void testASpecTheMetadataDoesNotDeclareHasNoFields() {
            assertEquals(List.of(), Specs.current(json("{\"default-spec-id\":5}"), schema(), TABLE, null));
        }

        @Test
        void testAnUnknownTransformIsUnsupported() {
            final var json = json("{\"partition-specs\":[{\"spec-id\":0,\"fields\":[" + field("z", 1, 1000, "zorder")
                    + "]}]}");
            assertEquals("Iceberg table mem://test/t partitions by zorder of source 1, which libbigdata cannot write",
                    fails(() -> Specs.current(json, schema(), TABLE, null), Kind.UNSUPPORTED).message());
        }

        @Test
        void testASourceTheSchemaLacksIsUnsupported() {
            final var json = json("{\"partition-specs\":[{\"spec-id\":0,\"fields\":[" + field("q", 99, 1000,
                    "identity") + "]}]}");
            assertEquals("Iceberg table mem://test/t partitions by identity of source 99, which libbigdata cannot "
                    + "write", fails(() -> Specs.current(json, schema(), TABLE, null), Kind.UNSUPPORTED).message());
        }

        @Test
        void testATransformItsSourceTypeDoesNotTakeIsUnsupported() {
            final var json = json("{\"partition-specs\":[{\"spec-id\":0,\"fields\":[" + field("b", 6, 1000,
                    "bucket[2]") + "]}]}");
            assertEquals("Iceberg table mem://test/t partitions by bucket[2] of b, a boolean it does not take",
                    fails(() -> Specs.current(json, schema(), TABLE, null), Kind.UNSUPPORTED).message());
            final var hour = json("{\"partition-specs\":[{\"spec-id\":0,\"fields\":[" + field("d", 3, 1000, "hour")
                    + "]}]}");
            assertEquals("Iceberg table mem://test/t partitions by hour of d, a date it does not take",
                    fails(() -> Specs.current(hour, schema(), TABLE, null), Kind.UNSUPPORTED).message());
        }
    }

    @Nested
    class Resolution {

        private final List<Source> region = List.of(source("region", "s", 2, new Transform.Identity(),
                DataType.STRING));

        @Test
        void testANewTableRegistersSpec0FromFieldId1000() {
            final var sources = List.of(region.getFirst(), source("i_bucket", "i", 1, new Transform.Bucket(8),
                    DataType.INT32));
            final var resolved = Specs.resolve(null, sources, TABLE);
            assertEquals(0, resolved.id());
            assertEquals(List.of(new Partition("region", 2, 1000, new Transform.Identity(), DataType.STRING, null,
                    null), new Partition("i_bucket", 1, 1001, new Transform.Bucket(8), DataType.INT32, null, null)),
                    resolved.fields());
            assertEquals(1001, resolved.last());
            assertEquals(List.of(json("{\"spec-id\":0,\"fields\":[{\"source-id\":2,\"field-id\":1000,"
                    + "\"transform\":\"identity\",\"name\":\"region\"},{\"source-id\":1,\"field-id\":1001,"
                    + "\"transform\":\"bucket[8]\",\"name\":\"i_bucket\"}]}")), resolved.specs());
        }

        @Test
        void testAnUnpartitionedNewTableIsSpec0() {
            final var resolved = Specs.resolve(null, List.of(), TABLE);
            assertEquals(0, resolved.id());
            assertEquals(List.of(), resolved.fields());
            assertEquals(999, resolved.last());
            assertEquals(List.of(json("{\"spec-id\":0,\"fields\":[]}")), resolved.specs());
        }

        @Test
        void testAMatchingSpecIsReusedWithItsOwnFieldIds() {
            final var previous = json("{\"partition-specs\":[{\"spec-id\":0,\"fields\":[]},{\"spec-id\":1,"
                    + "\"fields\":[" + field("region", 2, 1007, "identity") + "],\"extra\":true}]}");
            final var resolved = Specs.resolve(previous, region, TABLE);
            assertEquals(1, resolved.id());
            assertEquals(1007, resolved.fields().getFirst().id());
            assertEquals(1007, resolved.last());
            assertEquals(Metadata.objects(previous, "partition-specs", TABLE), resolved.specs());
            final var unpartitioned = Specs.resolve(previous, List.of(), TABLE);
            assertEquals(0, unpartitioned.id());
            assertEquals(2, unpartitioned.specs().size());
        }

        @Test
        void testANewPartitioningGetsTheNextSpecIdAndFreshFieldIds() {
            final var previous = json("{\"partition-specs\":[{\"spec-id\":0,\"fields\":[" + field("i", 1, 1000,
                    "identity") + "]},{\"spec-id\":4,\"fields\":[" + field("d", 3, 1003, "day") + "]}]}");
            final var resolved = Specs.resolve(previous, region, TABLE);
            assertEquals(5, resolved.id());
            assertEquals(1004, resolved.fields().getFirst().id());
            assertEquals(1004, resolved.last());
            assertEquals(3, resolved.specs().size());
            assertEquals(json("{\"spec-id\":5,\"fields\":[{\"source-id\":2,\"field-id\":1004,"
                    + "\"transform\":\"identity\",\"name\":\"region\"}]}"), resolved.specs().getLast());
        }

        /**
         * Field ids never go backwards: a new spec takes ids above {@code last-partition-id} when a removed spec used
         * ids above every remaining one, and a reused spec leaves {@code last-partition-id} where it was.
         */
        @Test
        void testPartitionFieldIdsNeverGoBackwards() {
            final var previous = json("{\"last-partition-id\":1005,\"partition-specs\":[{\"spec-id\":0,\"fields\":["
                    + field("i", 1, 1000, "identity") + "]},{\"spec-id\":1,\"fields\":[" + field("d", 3, 1001,
                            "day")
                    + "]}]}");
            final var resolved = Specs.resolve(previous, region, TABLE);
            assertEquals(1006, resolved.fields().getFirst().id());
            assertEquals(1006, resolved.last());
            final var reused = Specs.resolve(previous, List.of(source("i", "i", 1, new Transform.Identity(),
                    DataType.INT64)), TABLE);
            assertEquals(0, reused.id());
            assertEquals(1000, reused.fields().getFirst().id());
            assertEquals(1005, reused.last());
        }

        @Test
        void testASpecMatchesBySourceTransformAndNameInOrder() {
            final var previous = json("{\"partition-specs\":[{\"spec-id\":0,\"fields\":[" + field("region", 2, 1000,
                    "identity") + "," + field("i", 1, 1001, "identity") + "]}]}");
            final var identity = new Transform.Identity();
            final var both = List.of(region.getFirst(), source("i", "i", 1, identity, DataType.INT64));
            assertEquals(0, Specs.resolve(previous, both, TABLE).id());
            assertEquals(1, Specs.resolve(previous, both.reversed(), TABLE).id());
            assertEquals(1, Specs.resolve(previous, List.of(region.getFirst(), source("j", "i", 1, identity,
                    DataType.INT64)), TABLE).id());
            assertEquals(1, Specs.resolve(previous, List.of(region.getFirst(), source("i", "i", 1,
                    new Transform.Bucket(2), DataType.INT32)), TABLE).id());
            assertEquals(1, Specs.resolve(previous, List.of(region.getFirst(), source("i", "s", 2, identity,
                    DataType.STRING)), TABLE).id());
            assertEquals(1, Specs.resolve(previous, region, TABLE).id());
        }

        @Test
        void testFieldIdsAreComparedInOrder() {
            final var first = Specs.resolve(null, region, TABLE).fields();
            assertTrue(Specs.same(first, first));
            final var moved = List.of(new Partition("region", 2, 1001, new Transform.Identity(), DataType.STRING,
                    null, null));
            assertFalse(Specs.same(first, moved));
            assertFalse(Specs.same(first, List.of()));
            assertTrue(Specs.same(List.of(), List.of()));
        }
    }

    @Nested
    class Avro {

        @Test
        void testEachResultTypeHasItsAvroType() {
            assertEquals(List.of("null", "int"), Specs.avro(DataType.INT32, null, null, "f"));
            assertEquals(List.of("null", "int"), Specs.avro(DataType.INT8, null, null, "f"));
            assertEquals(List.of("null", "int"), Specs.avro(DataType.INT16, null, null, "f"));
            assertEquals(List.of("null", "long"), Specs.avro(DataType.INT64, null, null, "f"));
            assertEquals(List.of("null", "float"), Specs.avro(DataType.FLOAT32, null, null, "f"));
            assertEquals(List.of("null", "double"), Specs.avro(DataType.FLOAT64, null, null, "f"));
            assertEquals(List.of("null", "boolean"), Specs.avro(DataType.BOOLEAN, null, null, "f"));
            assertEquals(List.of("null", "string"), Specs.avro(DataType.STRING, null, null, "f"));
            assertEquals(List.of("null", "bytes"), Specs.avro(DataType.BINARY, null, null, "f"));
            assertEquals(List.of("null", json("{\"type\":\"int\",\"logicalType\":\"date\"}")),
                    Specs.avro(DataType.DATE, null, null, "f"));
            assertEquals(List.of("null", json("{\"type\":\"long\",\"logicalType\":\"time-micros\"}")),
                    Specs.avro(DataType.TIME, null, null, "f"));
            assertEquals(List.of("null", json("{\"type\":\"long\",\"logicalType\":\"timestamp-micros\","
                    + "\"adjust-to-utc\":true}")), Specs.avro(DataType.TIMESTAMP, null, null, "f"));
        }

        /**
         * An identity over a {@code timestamp} is not adjusted.
         */
        @Test
        void testATimestampPartitionFieldIsNotAdjustedToUTC() {
            assertEquals(List.of("null", json("{\"type\":\"long\",\"logicalType\":\"timestamp-micros\","
                    + "\"adjust-to-utc\":false}")), Specs.avro(DataType.TIMESTAMP, null, null, "f", true));
            final var spec = List.of(new Partition("ts", 2, 1000, new Transform.Identity(), DataType.TIMESTAMP, null,
                    null, false, true),
                    new Partition("tz", 3, 1001, new Transform.Identity(), DataType.TIMESTAMP,
                            null, null));
            final var fields = Specs.fields(spec);
            assertEquals(false, ((Map<?, ?>) ((List<?>) fields.getFirst().get("type")).get(1)).get("adjust-to-utc"));
            assertEquals(true, ((Map<?, ?>) ((List<?>) fields.get(1).get("type")).get(1)).get("adjust-to-utc"));
        }

        @Test
        void testADecimalCarriesItsPrecisionAndScale() {
            // The Iceberg spec's fixed of the fewest bytes that hold the precision.
            assertEquals(List.of("null", json("{\"type\":\"fixed\",\"name\":\"f\",\"size\":5,"
                    + "\"logicalType\":\"decimal\",\"precision\":10,\"scale\":2}")),
                    Specs.avro(DataType.DECIMAL, 10, 2, "f"));
            assertEquals(List.of("null", json("{\"type\":\"fixed\",\"name\":\"f\",\"size\":16,"
                    + "\"logicalType\":\"decimal\",\"precision\":38,\"scale\":0}")),
                    Specs.avro(DataType.DECIMAL, null, null, "f"));
            assertEquals(List.of("null", json("{\"type\":\"fixed\",\"name\":\"f\",\"size\":1,"
                    + "\"logicalType\":\"decimal\",\"precision\":2,\"scale\":0}")),
                    Specs.avro(DataType.DECIMAL, 2, 0, "f"));
        }

        @Test
        void testThePartitionRecordCarriesTheFieldIds() {
            final var spec = List.of(new Partition("m", 5, 1000, new Transform.Identity(), DataType.DECIMAL, 10, 2),
                    new Partition("ts_day", 4, 1001, new Transform.Day(), DataType.DATE, null, null));
            assertEquals(JSON.parse("[{\"name\":\"m\",\"field-id\":1000,\"type\":[\"null\",{\"type\":\"fixed\","
                    + "\"name\":\"decimal_1000\",\"size\":5,\"logicalType\":\"decimal\",\"precision\":10,"
                    + "\"scale\":2}],\"default\":null},"
                    + "{\"name\":\"ts_day\",\"field-id\":1001,\"type\":[\"null\",{\"type\":\"int\","
                    + "\"logicalType\":\"date\"}],\"default\":null}]").value(), Specs.fields(spec));
            assertEquals(List.of(), Specs.fields(List.of()));
        }
    }

    @Nested
    class Fixtures {

        private Map<String, Object> metadata(final String name) throws URISyntaxException {
            final var base = Path.of(Objects.requireNonNull(SpecTests.class.getResource("README.md")).toURI())
                    .getParent();
            return ok(IcebergCatalog.filesystem().current(new LocalStorage(),
                    Location.file(base.resolve(name).toString()), false)).orElseThrow().json();
        }

        @Test
        void testThePyicebergFixtureIsUnpartitioned() throws URISyntaxException {
            final var json = metadata("pyiceberg_written");
            assertEquals(List.of(new Spec(0, List.of())), Specs.specs(json, TABLE));
            final var schema = Schemas.parse(Metadata.schema(json, TABLE));
            assertEquals(List.of(), Specs.current(json, schema, TABLE, null));
            final var resolved = Specs.resolve(json, List.of(), TABLE);
            assertEquals(0, resolved.id());
            assertEquals(999, resolved.last());
        }

        @Test
        void testTheSparkFixtureIsPartitionedByIdentityOnP() throws URISyntaxException {
            final var json = metadata("spark_deletes");
            assertEquals(List.of(new Spec(0, List.of(new Declared("p", 3, 1000, "identity")))),
                    Specs.specs(json, TABLE));
            final var schema = Schemas.parse(Metadata.schema(json, TABLE));
            final var sources = Specs.current(json, schema, TABLE, null);
            assertEquals(List.of(source("p", "p", 3, new Transform.Identity(), DataType.INT64)), sources);
            final var resolved = Specs.resolve(json, sources, TABLE);
            assertEquals(0, resolved.id());
            assertEquals(List.of(new Partition("p", 3, 1000, new Transform.Identity(), DataType.INT64, null, null)),
                    resolved.fields());
            assertEquals(1000, resolved.last());
        }
    }
}
