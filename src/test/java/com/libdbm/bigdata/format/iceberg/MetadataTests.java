package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.iceberg.internal.Listing;
import com.libdbm.bigdata.format.iceberg.internal.Metadata;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPOutputStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link Listing}, {@link Metadata}, {@link IcebergMetadata} and {@link IcebergCatalog#filesystem}, over hand-built
 * {@code metadata/} directories in a {@link MemoryStorage} and over both fixtures.
 */
class MetadataTests {

    private static final String TABLE = "mem://test/t";

    private MemoryStorage storage;
    private Location root;

    private static byte[] gzip(final byte[] bytes) {
        final var out = new ByteArrayOutputStream();
        try (var zip = new GZIPOutputStream(out)) {
            zip.write(bytes);
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
        return out.toByteArray();
    }

    private static String version(final long version) {
        return "{\"format-version\":2,\"v\":" + version + "}";
    }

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

    @BeforeEach
    void setup() {
        storage = new MemoryStorage();
        root = Location.parse(TABLE).value();
    }

    private void put(final String name, final byte[] bytes) {
        ok(storage.publish(root.child("metadata/" + name).value(), bytes));
    }

    private void put(final String name, final String text) {
        put(name, text.getBytes(StandardCharsets.UTF_8));
    }

    private Result<Optional<IcebergMetadata>, ErrorDetails> current() {
        return IcebergCatalog.filesystem().current(storage, root, false);
    }

    @Nested
    class Listings {

        @Test
        void testATableWithNoMetadataHasNone() {
            assertTrue(ok(current()).isEmpty());
            put("version-hint.text", "3");
            put("snap-1-0-x.avro", "x");
            assertTrue(ok(current()).isEmpty());
        }

        @Test
        void testBothNameFormsListAndTheHighestVersionWins() {
            put("v1.metadata.json", version(1));
            put("00002-8dde982a-9ed0-4db0-9ca2-f9515bb62f64.metadata.json", version(2));
            put("v3.metadata.json", version(3));
            put("00000-a.metadata.json", version(0));
            final var metadata = ok(current()).orElseThrow();
            assertEquals(3, metadata.version());
            assertEquals(3L, metadata.json().get("v"));
            assertEquals("mem://test/t/metadata/v3.metadata.json", metadata.file());
            put("00010-b.metadata.json", version(10));
            assertEquals(10, ok(current()).orElseThrow().version());
        }

        @Test
        void testNamesOutsideThePatternAreNotListed() {
            put("v1.metadata.json", version(1));
            for (final var name : List.of("v2.metadata.json.tmp", "v3.metadata.jsonx", "x4.metadata.json",
                    "v5.json", ".v6.metadata.json.crc", "v7-a.metadata.json", "07.metadata.json", "v8.gz.gz")) {
                put(name, version(9));
            }
            assertEquals(1, ok(current()).orElseThrow().version());
        }

        @Test
        void testADirectoryNamedLikeMetadataIsNotListed() {
            put("v1.metadata.json", version(1));
            put("v5.metadata.json/inner", version(5));
            assertEquals(1, ok(current()).orElseThrow().version());
        }

        @Test
        void testGzipBeforeOrAfterTheSuffixReads() {
            put("v1.gz.metadata.json", gzip(version(1).getBytes(StandardCharsets.UTF_8)));
            assertEquals(1L, ok(current()).orElseThrow().json().get("v"));
            put("v2.metadata.json.gz", gzip(version(2).getBytes(StandardCharsets.UTF_8)));
            assertEquals(2L, ok(current()).orElseThrow().json().get("v"));
            // The magic bytes decide: a plain file under a .gz name reads as it is.
            put("v3.metadata.json.gz", version(3));
            assertEquals(3L, ok(current()).orElseThrow().json().get("v"));
        }

        @Test
        void testTwoFilesOfTheHighestVersionAreASplitBrain() {
            put("v1.metadata.json", version(1));
            put("v2.metadata.json", version(2));
            put("00002-a.metadata.json", version(2));
            final var error = failsWith(current(), Kind.CORRUPT);
            assertEquals("Iceberg split-brain: multiple metadata files share version 2 under mem://test/t/metadata "
                    + "(concurrent writers published the same version). Resolve manually, or use a catalog-backed "
                    + "IcebergBackend for fenced compare-and-swap.", error.message());
        }

        @Test
        void testTwoFilesOfAnOlderVersionAreNotASplitBrain() {
            put("v1.metadata.json", version(1));
            put("00001-a.metadata.json", version(1));
            put("v2.metadata.json", version(2));
            assertEquals(2, ok(current()).orElseThrow().version());
        }

        @Test
        void testAnEmptyNewestFileIsCorruptAndNamed() {
            put("v1.metadata.json", version(1));
            put("v2.metadata.json", new byte[0]);
            final var error = failsWith(current(), Kind.CORRUPT);
            assertEquals("Iceberg metadata mem://test/t/metadata/v2.metadata.json is empty: a crashed publish of an "
                    + "earlier version can leave one; if no writer is running, clear it with "
                    + "LocalStorage.recover(location, true)", error.message());
        }

        @Test
        void testAnEmptyOlderFileIsNotRead() {
            put("v1.metadata.json", new byte[0]);
            put("v2.metadata.json", version(2));
            assertEquals(2, ok(current()).orElseThrow().version());
        }

        @Test
        void testAVersionPastALongIsCorrupt() {
            put("v99999999999999999999.metadata.json", version(1));
            assertTrue(failsWith(current(), Kind.CORRUPT).message().contains("past a 64-bit integer"));
        }
    }

    @Nested
    class Reads {

        @Test
        @Timeout(value = 2, unit = TimeUnit.MINUTES)
        void testAFileOverTheCapIsALimitUnlessOversized() {
            final var bytes = new byte[(int) Limits.METADATA + 1];
            Arrays.fill(bytes, (byte) ' ');
            bytes[0] = '{';
            bytes[bytes.length - 1] = '}';
            put("v1.metadata.json", bytes);
            final var error = failsWith(current(), Kind.LIMIT);
            assertEquals("Iceberg metadata mem://test/t/metadata/v1.metadata.json is 134217729 bytes, over the "
                    + "134217728-byte cap (expire old snapshots)", error.message());
            assertEquals(Map.of(), ok(IcebergCatalog.filesystem().current(storage, root, true)).orElseThrow()
                    .json());
        }

        @Test
        @Timeout(value = 2, unit = TimeUnit.MINUTES)
        void testGzipInflatingPastTheCapIsALimitUnlessOversized() {
            final var bytes = new byte[(int) Limits.METADATA + 1];
            Arrays.fill(bytes, (byte) ' ');
            bytes[0] = '{';
            bytes[bytes.length - 1] = '}';
            put("v1.gz.metadata.json", gzip(bytes));
            final var error = failsWith(current(), Kind.LIMIT);
            assertEquals("Iceberg metadata mem://test/t/metadata/v1.gz.metadata.json inflates past the "
                    + "134217728-byte cap (expire old snapshots)", error.message());
            assertEquals(Map.of(), ok(IcebergCatalog.filesystem().current(storage, root, true)).orElseThrow()
                    .json());
        }

        @Test
        void testAFileAtTheCapReads() {
            final var bytes = new byte[(int) Limits.METADATA];
            Arrays.fill(bytes, (byte) ' ');
            bytes[0] = '{';
            bytes[bytes.length - 1] = '}';
            put("v1.gz.metadata.json", gzip(bytes));
            assertEquals(Map.of(), ok(current()).orElseThrow().json());
        }

        @Test
        void testOversizedReadsANormalFile() {
            put("v1.metadata.json", version(1));
            assertEquals(1L, ok(IcebergCatalog.filesystem().current(storage, root, true)).orElseThrow().json()
                    .get("v"));
        }

        @Test
        void testJSONThatIsNotAnObjectIsCorrupt() {
            put("v1.metadata.json", "[1]");
            assertEquals("Iceberg metadata mem://test/t/metadata/v1.metadata.json is not a JSON object",
                    failsWith(current(), Kind.CORRUPT).message());
        }

        @Test
        void testMalformedJSONIsCorrupt() {
            put("v1.metadata.json", "{\"format-version\":");
            failsWith(current(), Kind.CORRUPT);
        }

        @Test
        void testMalformedUTF8IsCorrupt() {
            put("v1.metadata.json", new byte[]{'{', '"', (byte) 0xff, '"', ':', '1', '}'});
            assertEquals("Malformed UTF-8 in Iceberg metadata mem://test/t/metadata/v1.metadata.json",
                    failsWith(current(), Kind.CORRUPT).message());
        }

        @Test
        void testTruncatedGzipIsCorrupt() {
            final var bytes = gzip(version(1).getBytes(StandardCharsets.UTF_8));
            put("v1.metadata.json", Arrays.copyOf(bytes, bytes.length - 6));
            assertTrue(failsWith(current(), Kind.CORRUPT).message().contains("is not valid gzip"));
        }

        @Test
        void testIntegersAreExactAndTheJSONUnmodifiable() {
            put("v1.metadata.json", "{\"id\":18446744073709551615,\"snapshots\":[{\"snapshot-id\":"
                    + "9223372036854775807}],\"extra\":{\"a\":null}}");
            final var json = ok(current()).orElseThrow().json();
            assertEquals(new BigInteger("18446744073709551615"), json.get("id"));
            final var snapshot = Metadata.objects(json, "snapshots", TABLE).getFirst();
            assertEquals(Long.MAX_VALUE, snapshot.get("snapshot-id"));
            assertThrows(UnsupportedOperationException.class, () -> json.put("x", 1));
            assertThrows(UnsupportedOperationException.class, () -> snapshot.put("x", 1));
            assertThrows(UnsupportedOperationException.class,
                    () -> ((List<?>) json.get("snapshots")).clear());
            assertTrue(((Map<?, ?>) json.get("extra")).containsKey("a"));
        }

        @Test
        void testTheRecordCopiesItsJSON() {
            final var source = new LinkedHashMap<String, Object>();
            source.put("a", 1L);
            final var metadata = new IcebergMetadata(1, "file:///t", source);
            source.put("b", 2L);
            assertEquals(Map.of("a", 1L), metadata.json());
            assertThrows(NullPointerException.class, () -> new IcebergMetadata(1, null, Map.of()));
            assertThrows(NullPointerException.class, () -> new IcebergMetadata(1, "f", null));
        }
    }

    @Nested
    class Lookups {

        @Test
        void testTheFormatVersionIsOneWhenAbsent() {
            assertEquals(1, Metadata.format(json("{}"), TABLE));
            assertEquals(2, Metadata.format(json("{\"format-version\":2}"), TABLE));
            assertEquals(3, Metadata.format(json("{\"format-version\":3}"), TABLE));
        }

        @Test
        void testAnotherFormatVersionIsUnsupported() {
            assertEquals("Iceberg format-version 4 is not supported (1, 2 and 3 are) in mem://test/t",
                    fails(() -> Metadata.format(json("{\"format-version\":4}"), TABLE), Kind.UNSUPPORTED)
                            .message());
            fails(() -> Metadata.format(json("{\"format-version\":0}"), TABLE), Kind.UNSUPPORTED);
            fails(() -> Metadata.format(json("{\"format-version\":\"2\"}"), TABLE), Kind.UNSUPPORTED);
            fails(() -> Metadata.format(json("{\"format-version\":2.0}"), TABLE), Kind.UNSUPPORTED);
        }

        @Test
        void testTheCurrentSchemaIsFoundById() {
            final var json = json("{\"current-schema-id\":1,\"schemas\":[{\"schema-id\":0},{\"schema-id\":1}]}");
            assertEquals(1L, Metadata.schema(json, TABLE).get("schema-id"));
        }

        @Test
        void testWithNoCurrentSchemaIdTheFirstSchemaIsCurrent() {
            final var json = json("{\"schemas\":[{\"schema-id\":0},{\"schema-id\":1}]}");
            assertEquals(0L, Metadata.schema(json, TABLE).get("schema-id"));
        }

        @Test
        void testAVersion1TableTakesItsSingleSchema() {
            final var json = json("{\"schema\":{\"type\":\"struct\",\"fields\":[]}}");
            assertEquals("struct", Metadata.schema(json, TABLE).get("type"));
            assertEquals("struct", Metadata.schema(json("{\"schemas\":[],\"schema\":{\"type\":\"struct\"}}"),
                    TABLE).get("type"));
        }

        @Test
        void testADanglingCurrentSchemaIdIsCorrupt() {
            final var json = json("{\"current-schema-id\":7,\"schemas\":[{\"schema-id\":0}]}");
            assertEquals("Iceberg metadata references current-schema-id 7 but no schema has that id (corrupt "
                    + "metadata) in mem://test/t", fails(() -> Metadata.schema(json, TABLE), Kind.CORRUPT).message());
        }

        @Test
        void testMalformedSchemasAreCorrupt() {
            fails(() -> Metadata.schema(json("{}"), TABLE), Kind.CORRUPT);
            fails(() -> Metadata.schema(json("{\"schemas\":{}}"), TABLE), Kind.CORRUPT);
            fails(() -> Metadata.schema(json("{\"schemas\":[1]}"), TABLE), Kind.CORRUPT);
            fails(() -> Metadata.schema(json("{\"current-schema-id\":\"0\",\"schemas\":[{\"schema-id\":0}]}"),
                    TABLE), Kind.CORRUPT);
        }

        @Test
        void testASnapshotBindsItsOwnSchema() {
            final var json = json("{\"current-schema-id\":1,\"schemas\":[{\"schema-id\":0},{\"schema-id\":1}]}");
            assertEquals(0L, Metadata.schema(json, json("{\"schema-id\":0}"), TABLE).get("schema-id"));
            assertEquals(1L, Metadata.schema(json, json("{}"), TABLE).get("schema-id"));
            assertEquals(1L, Metadata.schema(json, null, TABLE).get("schema-id"));
        }

        @Test
        void testADanglingSnapshotSchemaIdIsCorrupt() {
            final var json = json("{\"current-schema-id\":0,\"schemas\":[{\"schema-id\":0}]}");
            assertEquals("Iceberg snapshot references schema-id 5 but no schema declares it",
                    fails(() -> Metadata.schema(json, json("{\"schema-id\":5}"), TABLE), Kind.CORRUPT).message());
            fails(() -> Metadata.schema(json("{\"schema\":{}}"), json("{\"schema-id\":0}"), TABLE), Kind.CORRUPT);
        }

        @Test
        void testTheCurrentSnapshotIsFoundById() {
            final var json = json("{\"current-snapshot-id\":1,\"snapshots\":[{\"snapshot-id\":1},"
                    + "{\"snapshot-id\":2}]}");
            assertEquals(1L, Metadata.snapshot(json, TABLE).orElseThrow().get("snapshot-id"));
        }

        @Test
        void testAnAbsentOrNegativePointerTakesTheLastSnapshot() {
            final var snapshots = "\"snapshots\":[{\"snapshot-id\":1},{\"snapshot-id\":2}]";
            assertEquals(2L, Metadata.snapshot(json("{" + snapshots + "}"), TABLE).orElseThrow()
                    .get("snapshot-id"));
            assertEquals(2L, Metadata.snapshot(json("{\"current-snapshot-id\":-1," + snapshots + "}"), TABLE)
                    .orElseThrow().get("snapshot-id"));
        }

        @Test
        void testATableWithNoSnapshotHasNone() {
            assertTrue(Metadata.snapshot(json("{}"), TABLE).isEmpty());
            assertTrue(Metadata.snapshot(json("{\"current-snapshot-id\":5,\"snapshots\":[]}"), TABLE).isEmpty());
        }

        @Test
        void testADanglingCurrentSnapshotIdIsCorrupt() {
            final var json = json("{\"current-snapshot-id\":3,\"snapshots\":[{\"snapshot-id\":1}]}");
            assertEquals("Iceberg metadata references current-snapshot-id 3 but no snapshot has that id (corrupt "
                    + "metadata) in mem://test/t",
                    fails(() -> Metadata.snapshot(json, TABLE), Kind.CORRUPT)
                            .message());
            fails(() -> Metadata.snapshot(json("{\"snapshots\":[[]]}"), TABLE), Kind.CORRUPT);
        }
    }

    @Nested
    class Fixtures {

        private Location fixture(final String name) throws URISyntaxException {
            final var base = Path.of(Objects.requireNonNull(MetadataTests.class.getResource("README.md")).toURI())
                    .getParent();
            return Location.file(base.resolve(name).toString());
        }

        @Test
        void testThePyicebergFixtureIsCurrentAtVersion2() throws URISyntaxException {
            final var table = fixture("pyiceberg_written");
            final var metadata = ok(IcebergCatalog.filesystem().current(new LocalStorage(), table, false))
                    .orElseThrow();
            assertEquals(2, metadata.version());
            assertTrue(metadata.file().startsWith("file:///"));
            assertTrue(metadata.file().endsWith(
                    "/pyiceberg_written/metadata/00002-8dde982a-9ed0-4db0-9ca2-f9515bb62f64.metadata.json"));
            assertEquals(2, Metadata.format(metadata.json(), table.toString()));
            assertEquals(0L, Metadata.schema(metadata.json(), table.toString()).get("schema-id"));
            final var snapshot = Metadata.snapshot(metadata.json(), table.toString()).orElseThrow();
            assertEquals(1347770202070969767L, snapshot.get("snapshot-id"));
            assertEquals(0L, Metadata.schema(metadata.json(), snapshot, table.toString()).get("schema-id"));
        }

        @Test
        void testTheSparkFixtureIsCurrentAtVersion4() throws URISyntaxException {
            final var table = fixture("spark_deletes");
            final var metadata = ok(IcebergCatalog.filesystem().current(new LocalStorage(), table, false))
                    .orElseThrow();
            assertEquals(4, metadata.version());
            assertTrue(metadata.file().endsWith("/spark_deletes/metadata/v4.metadata.json"));
            assertEquals(2, Metadata.format(metadata.json(), table.toString()));
            final var snapshot = Metadata.snapshot(metadata.json(), table.toString()).orElseThrow();
            assertEquals(1229529252821593211L, snapshot.get("snapshot-id"));
            assertEquals(0L, Metadata.schema(metadata.json(), snapshot, table.toString()).get("schema-id"));
        }
    }
}
