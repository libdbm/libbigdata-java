package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.avro.AvroReader;
import com.libdbm.bigdata.format.iceberg.internal.Manifests;
import com.libdbm.bigdata.format.iceberg.internal.Plan;
import com.libdbm.bigdata.format.iceberg.internal.Plan.DataFile;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Entry;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Manifest;
import com.libdbm.bigdata.format.iceberg.internal.Planner;
import com.libdbm.bigdata.format.iceberg.internal.Specs;
import com.libdbm.bigdata.format.iceberg.internal.Transform;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Partitioned writes: identity specs on create and overwrite, an append under the table's spec through its transforms,
 * spec evolution and reuse, the partition cap, and the deletes that need a partitioned table: partition-scoped deletes,
 * and an unpartitioned-spec equality delete after partition evolution. Also: an append under each transform, a TIME
 * partition value, the spec CONFLICT, the bucket over a {@code uuid}, and the cap and a missing column before any file
 * is written.
 */
@Timeout(60)
class PartitionTests {

    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();
    private static final IcebergOptions OVERWRITE = DEFAULTS.toBuilder().mode(IcebergWriteMode.OVERWRITE).build();
    private static final IcebergWriter WRITER = new IcebergWriter(DEFAULTS);
    private static final IcebergReader READER = new IcebergReader(DEFAULTS);
    private static final ScanOptions WHOLE = ScanOptions.defaults();
    private static final LocalStorage STORAGE = new LocalStorage();
    private static final AvroOptions AVRO = AvroOptions.defaults();

    private static final Field ID = Field.of("id", DataType.INT64, false);

    private Path directory;
    private Path path;
    private Location root;

    /**
     * A writer of {@code options} partitioned by {@code columns}.
     */
    private static IcebergWriter by(final IcebergOptions options, final String... columns) {
        return new IcebergWriter(options.toBuilder().partitions(List.of(columns)).build());
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> list(final Map<String, Object> json, final String key) {
        return (List<Map<String, Object>>) json.get(key);
    }

    private static Location local(final String reference) {
        return Location.file(URI.create(reference).getPath());
    }

    /**
     * The manifest-list records of {@code snapshot}.
     */
    private static List<Manifest> manifests(final Map<String, Object> snapshot) {
        try (var records = Manifests.list(STORAGE, local((String) snapshot.get("manifest-list")), AVRO)) {
            return records.toList();
        }
    }

    /**
     * The entries of the manifest {@code manifest}.
     */
    private static List<Entry> entries(final Manifest manifest) {
        try (var entries = Manifests.entries(STORAGE, local(manifest.path()), AVRO, manifest.sequence())) {
            return entries.toList();
        }
    }

    @BeforeEach
    void setup(@TempDir final Path temporary) {
        directory = temporary;
        path = temporary.resolve("t");
        root = Location.file(path.toString());
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> current() {
        try {
            return new LinkedHashMap<>((Map<String, Object>) ok(JSON.parse(Files.readString(Tables.latest(path)),
                    true)));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * The manifest-list records of the current snapshot.
     */
    private List<Manifest> manifests() {
        final var json = current();
        return manifests(list(json, "snapshots").stream().filter(snapshot -> snapshot.get("snapshot-id")
                .equals(json.get("current-snapshot-id"))).findFirst().orElseThrow());
    }

    /**
     * Each row's {@code key} to its {@code value}.
     */
    private Map<Object, Object> pairs(final String key, final String value) {
        final var out = new LinkedHashMap<Object, Object>();
        ok(READER.read(STORAGE, root, WHOLE)).rows().forEach(row -> out.put(row.get(key), row.get(value)));
        return out;
    }

    private long files() {
        if (!Files.isDirectory(path.resolve("data"))) {
            return 0;
        }
        try (Stream<Path> files = Files.list(path.resolve("data"))) {
            return files.count();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * A partitioned write reads back its partition column, one data file per partition.
     */
    @Test
    void testIcebergPartitionedWriteSpecReadKeepsRegionInFile() {
        final var region = Field.of("region", DataType.STRING, false);
        ok(by(DEFAULTS, "region").write(STORAGE, root, table(List.of(ID, region), List.of(List.of(1L, 2L, 3L, 4L),
                List.of("us", "eu", "us", "eu")))));
        assertEquals(Map.of(1L, "us", 2L, "eu", 3L, "us", 4L, "eu"), pairs("id", "region"));
        // One data file per partition, each holding the region column.
        assertEquals(2, files());
    }

    /**
     * The manifest-list record summarizes each partition field over its manifest's files.
     */
    @Test
    void testTheManifestListSummarizesEachPartitionField() {
        final var region = Field.of("region", DataType.STRING);
        final var size = Field.of("size", DataType.INT64);
        ok(by(DEFAULTS, "region", "size").write(STORAGE, root, table(List.of(ID, region, size), List.of(
                List.of(1L, 2L, 3L), Arrays.asList("us", "eu", null), List.of(7L, 3L, 5L)))));
        final var partitions = manifests().getFirst().partitions();
        assertEquals(2, partitions.size());
        final var first = partitions.getFirst();
        assertTrue(first.nulls());
        assertNull(first.nans());
        assertEquals("eu", new String(first.lower(), StandardCharsets.UTF_8));
        assertEquals("us", new String(first.upper(), StandardCharsets.UTF_8));
        final var second = partitions.get(1);
        assertFalse(second.nulls());
        assertEquals(3L, ByteBuffer.wrap(second.lower()).order(ByteOrder.LITTLE_ENDIAN).getLong());
        assertEquals(7L, ByteBuffer.wrap(second.upper()).order(ByteOrder.LITTLE_ENDIAN).getLong());
    }

    /**
     * The partition cap applies while the rows are grouped.
     */
    @Test
    void testAnIcebergPartitionedWriteOverTheCapFailsLoud() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 5; i++) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("id", i);
            row.put("v", i);
            rows.add(row);
        }
        final var writer = new IcebergWriter(DEFAULTS.toBuilder().partitions(List.of("id")).maxPartitions(2)
                .build());
        failsWith(writer.write(STORAGE, Location.file(directory.resolve("i").toString()), ok(Table.rows("t", rows))),
                Kind.LIMIT);
    }

    /**
     * A TIME partition value is the spec's {@code long} microseconds.
     */
    @Test
    void testATimePartitionValueIsLongMicroseconds() {
        final var time = Field.of("t", DataType.TIME);
        ok(by(DEFAULTS, "t").write(STORAGE, root, table(List.of(ID, time), List.of(List.of(1L),
                List.of(Duration.ofSeconds(3661, 5000))))));
        final var manifest = manifests().getFirst();
        final var record = ok(new AvroReader(AVRO).read(STORAGE, local(manifest.path()))).getFirst();
        final var value = ((Map<?, ?>) ((Map<?, ?>) record.get("data_file")).get("partition")).get("t");
        // An Avro long time-micros decodes as a Duration (a string would give back text).
        assertEquals(Duration.ofSeconds(3661, 5000), value);
        assertEquals(Map.of(1L, Duration.ofSeconds(3661, 5000)), pairs("id", "t"));
    }

    /**
     * A concurrent writer registering another spec makes the write CONFLICT, its staged files removed.
     */
    @Test
    void testAWriteWhoseSpecChangedConcurrentlyConflicts() {
        final var region = Field.of("region", DataType.STRING, false);
        final var rows = table(List.of(ID, region), List.of(List.of(1L), List.of("eu")));
        final var inner = IcebergBackend.filesystem();
        // A writer creating the table partitioned by id lands between this write's resolution and its commit.
        final IcebergBackend racing = new IcebergBackend() {
            @Override
            public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage,
                    final Location location, final boolean oversized) {
                return inner.current(storage, location, oversized);
            }

            @Override
            public Result<Long, ErrorDetails> commit(final Storage storage, final Location location,
                    final IcebergBackend.Build build, final boolean oversized) {
                ok(by(DEFAULTS, "id").write(storage, location, rows));
                return inner.commit(storage, location, build, oversized);
            }
        };
        failsWith(new IcebergWriter(DEFAULTS.toBuilder().partitions(List.of("region")).backend(racing).build())
                .write(STORAGE, root, rows), Kind.CONFLICT,
                "Iceberg partition spec changed concurrently on " + root
                        + " (resolved spec 0, now 1); retry the write");
        // The racing writer's file is the only one left.
        assertEquals(1, files());
        assertEquals(1, list(current(), "partition-specs").size());
    }

    /**
     * A partition column the table lacks is INVALID, before anything is written.
     */
    @Test
    void testAPartitionColumnTheTableLacksIsInvalid() {
        failsWith(by(DEFAULTS, "nope").write(STORAGE, root, table(List.of(ID), List.of(List.of(1L)))),
                Kind.INVALID, "Column not found: nope");
        assertFalse(Files.exists(path));
    }

    /**
     * A bucket filter on a decimal no row can equal keeps no file: under one bucket a value's bucket always matches,
     * and the file's bounds (1.00, 2.00) do not exclude 1.2345, so only the bucket check can; 1.2345 has digits past
     * the column's two places, so no row equals it, where 1.2300 keeps the file.
     */
    @Test
    void testABucketFilterOnADecimalNoRowCanEqualKeepsNoFile() {
        final var field = Field.decimal("d", 10, 2);
        ok(WRITER.write(STORAGE, root, table(List.of(field), List.of(List.of(BigInteger.ONE)))));
        Tables.respec(path, List.of(List.of("d", "bucket[1]", "d_bucket")));
        ok(WRITER.write(STORAGE, root, table(List.of(field), List.of(List.of(BigInteger.valueOf(100),
                BigInteger.valueOf(200))))));
        final var planned = (Function<Decimal, Integer>) value -> Planner.plan(STORAGE, root, ok(READER.metadata(
                STORAGE, root)), DEFAULTS, RowFilter.compare("d", FilterOp.EQ, value)).data().size();
        assertEquals(0, planned.apply(new Decimal(BigInteger.valueOf(12345), 4)));
        assertEquals(1, planned.apply(new Decimal(BigInteger.valueOf(12300), 4)));
    }

    /**
     * Partition spec evolution: rows of {@code id} 0 to N-1 and a required STRING column.
     */
    @Nested
    class SpecEvolution {

        private Table rows(final String partition, final List<String> values) {
            final var ids = new ArrayList<Long>();
            for (var i = 0L; i < values.size(); i++) {
                ids.add(i);
            }
            return table(List.of(ID, Field.of(partition, DataType.STRING, false)), List.of(ids, values));
        }

        /**
         * Every manifest-list record's declared spec id, over every snapshot.
         */
        private List<Integer> declared() {
            final var out = new ArrayList<Integer>();
            for (final var snapshot : list(current(), "snapshots")) {
                manifests(snapshot).forEach(manifest -> out.add(manifest.spec()));
            }
            return out;
        }

        private void repartition() {
            ok(by(DEFAULTS, "region").write(STORAGE, root, rows("region", List.of("eu"))));
            ok(by(OVERWRITE, "country").write(STORAGE, root, rows("country", List.of("de"))));
        }

        @Test
        void testARepartitioningOverwriteRegistersASecondSpec() {
            repartition();
            final var json = current();
            assertEquals(2, list(json, "partition-specs").size());
            assertEquals(1L, json.get("default-spec-id"));
        }

        @Test
        void testEachManifestDeclaresTheSpecItWasWrittenUnder() {
            repartition();
            // The new snapshot's manifest belongs to spec 1, not a hardcoded 0.
            assertTrue(declared().contains(1), declared().toString());
        }

        @Test
        void testTheSecondSpecGetsFreshPartitionFieldIds() {
            repartition();
            final var json = current();
            final var ids = new ArrayList<Long>();
            for (final var spec : list(json, "partition-specs")) {
                list(spec, "fields").forEach(field -> ids.add((Long) field.get("field-id")));
            }
            // Reusing 1000 across specs would make one spec's value decode as the other's column.
            assertEquals(ids.size(), new HashSet<>(ids).size(), "field-ids: " + ids);
            assertEquals(ids.stream().max(Long::compare).orElseThrow(), json.get("last-partition-id"));
        }

        @Test
        void testRePartitioningBackToTheOriginalReusesItsSpec() {
            // region stays in the schema throughout, so it keeps its field id (a column dropped and added back is a
            // new column with a new id, and so a new spec).
            final var region = Field.of("region", DataType.STRING, false);
            final var country = Field.of("country", DataType.STRING, false);
            ok(by(DEFAULTS, "region").write(STORAGE, root, table(List.of(region, country), List.of(List.of("eu"),
                    List.of("fr")))));
            ok(by(OVERWRITE, "country").write(STORAGE, root, table(List.of(region, country), List.of(List.of("eu"),
                    List.of("de")))));
            ok(by(OVERWRITE, "region").write(STORAGE, root, table(List.of(region, country), List.of(List.of("us"),
                    List.of("us")))));
            final var json = current();
            // A spec is matched by (source-id, transform, name): no third spec.
            assertEquals(2, list(json, "partition-specs").size());
            assertEquals(0L, json.get("default-spec-id"));
        }

        @Test
        void testADecimalPartitionIsTypedAsAnAvroDecimalNotAString() {
            final var amount = Field.of("amount", DataType.DECIMAL, false).withDecimal(10, 2);
            // 123.45 and 6.70.
            ok(by(DEFAULTS, "amount").write(STORAGE, root, table(List.of(ID, amount), List.of(List.of(0L, 1L),
                    List.of(BigInteger.valueOf(12345), BigInteger.valueOf(670))))));
            // Iceberg types data_file.partition by the spec's result types: an Avro string would invite a reader's
            // string to bytes promotion to decode "123.45" as unscaled decimal bytes.
            final var manifest = manifests().getFirst();
            final var values = new HashSet<Object>();
            for (final var record : ok(new AvroReader(AVRO).read(STORAGE, local(manifest.path())))) {
                values.add(((Decimal) ((Map<?, ?>) ((Map<?, ?>) record.get("data_file")).get("partition"))
                        .get("amount")).unscaled());
            }
            // A decimal-typed field decodes back to its unscaled value; an Avro string would give back the text.
            assertEquals(Set.of(BigInteger.valueOf(12345), BigInteger.valueOf(670)), values);
        }

        @Test
        void testAnUnpartitionedTableStillReportsSpec0() {
            ok(WRITER.write(STORAGE, root, rows("region", List.of("eu"))));
            assertEquals(0L, current().get("default-spec-id"));
            assertEquals(List.of(0), declared());
        }

        @Test
        void testRepeatedAppendsKeepOneSpecAndReadBack() {
            ok(by(DEFAULTS, "region").write(STORAGE, root, rows("region", List.of("eu"))));
            ok(by(DEFAULTS, "region").write(STORAGE, root, rows("region", List.of("us"))));
            assertEquals(1, list(current(), "partition-specs").size());
            assertEquals(2, ok(READER.read(STORAGE, root, WHOLE)).size());
        }
    }

    /**
     * The partition-count cap: {@code k} 0 to N-1 and {@code v} twice it.
     */
    @Nested
    class PartitionCountGuard {

        private Table keyed(final int rows) {
            final var keys = new ArrayList<Long>();
            final var values = new ArrayList<Long>();
            for (var i = 0L; i < rows; i++) {
                keys.add(i);
                values.add(i * 2);
            }
            return table(List.of(Field.of("k", DataType.INT64, false), Field.of("v", DataType.INT64, false)),
                    List.of(keys, values));
        }

        private IcebergWriter capped(final Integer cap) {
            return new IcebergWriter(DEFAULTS.toBuilder().partitions(List.of("k")).maxPartitions(cap).build());
        }

        @Test
        void testTooManyPartitionsFailsLoud() {
            failsWith(capped(5).write(STORAGE, root, keyed(20)), Kind.LIMIT);
        }

        @Test
        void testTheErrorNamesThePartitionColumnAndTheCap() {
            final var error = failsWith(capped(5).write(STORAGE, root, keyed(20)), Kind.LIMIT);
            assertEquals("partitioning by k would create more than 5 partitions; a high-cardinality partition column "
                    + "(e.g. an id) produces millions of tiny files: partition by a low-cardinality column",
                    error.message());
        }

        @Test
        void testAWriteWithinTheCapSucceeds() {
            assertEquals(0L, ok(capped(5).write(STORAGE, root, keyed(3))));
            assertEquals(3, ok(READER.read(STORAGE, root, WHOLE)).size());
        }

        @Test
        void testMaxPartitionsNullOptsOut() {
            assertEquals(0L, ok(capped(null).write(STORAGE, root, keyed(12))));
            assertEquals(12, ok(READER.read(STORAGE, root, WHOLE)).size());
        }

        @Test
        void testAnUnpartitionedWriteIsUnaffected() {
            ok(new IcebergWriter(DEFAULTS.toBuilder().maxPartitions(5).build()).write(STORAGE, root, keyed(50)));
            assertEquals(50, ok(READER.read(STORAGE, root, WHOLE)).size());
        }

        /**
         * The cap is met before any data file is written, and nothing is committed.
         */
        @Test
        void testTheCapIsMetBeforeAnyFileIsWritten() {
            failsWith(capped(5).write(STORAGE, root, keyed(20)), Kind.LIMIT);
            assertEquals(0, files());
            assertFalse(Files.exists(path.resolve("metadata")));
        }
    }

    /**
     * An append writes under the table spec: {@code id} and a nullable TIMESTAMP {@code ts}.
     */
    @Nested
    class AnAppendWritesUnderTheTableSpec {

        private static final Field TS = Field.of("ts", DataType.TIMESTAMP);

        private static Instant at(final long id) {
            return LocalDateTime.of(2024, 1, 1 + (int) (id % 3), (int) (id % 24), 0).toInstant(ZoneOffset.UTC);
        }

        private static Table events(final List<Long> ids) {
            return table(List.of(ID, TS), List.of(ids, ids.stream().map(AnAppendWritesUnderTheTableSpec::at)
                    .toList()));
        }

        /**
         * The partition tuple of every data file the current snapshot lists under the default spec.
         */
        private List<Map<String, Object>> tuples() {
            final var spec = ((Long) current().get("default-spec-id")).intValue();
            final var out = new ArrayList<Map<String, Object>>();
            for (final var manifest : manifests()) {
                if (manifest.spec() == spec) {
                    entries(manifest).forEach(entry -> out.add(entry.file().partition()));
                }
            }
            return out;
        }

        @Test
        void testBucketAndDayValuesComeFromTheTransforms() {
            ok(WRITER.write(STORAGE, root, events(List.of(0L))));
            Tables.respec(path, List.of(List.of("id", "bucket[4]", "id_bucket"), List.of("ts", "day", "ts_day")));
            final var values = new ArrayList<Long>();
            for (var i = 1L; i <= 12; i++) {
                values.add(i);
            }
            ok(WRITER.write(STORAGE, root, events(values)));
            final var read = new ArrayList<>(ok(READER.read(STORAGE, root, WHOLE)).column("id").value().orElseThrow()
                    .values());
            read.sort(null);
            final var all = new ArrayList<Object>(List.of(0L));
            all.addAll(values);
            assertEquals(all, read);
            final var bucket = Transform.parse("bucket[4]").orElseThrow();
            final var day = Transform.parse("day").orElseThrow();
            final var expected = new HashSet<String>();
            for (final var id : values) {
                expected.add(bucket.apply(id, DataType.INT64) + " " + day.apply(at(id), DataType.TIMESTAMP));
            }
            final var found = new HashSet<String>();
            tuples().forEach(tuple -> found.add(tuple.get("id_bucket") + " " + tuple.get("ts_day")));
            assertEquals(expected, found);
            final var json = current();
            assertEquals(1L, json.get("default-spec-id"));
            assertEquals(2, list(json, "partition-specs").size());
        }

        @Test
        void testIdentityPartitionsOnADateAndATimestampWrite() {
            final var day = Field.of("d", DataType.DATE);
            final var first = Instant.parse("2024-01-01T00:00:00Z");
            final var second = Instant.parse("2024-01-02T00:00:00Z");
            final var ids = List.of(1L, 2L, 3L);
            ok(by(DEFAULTS, "d", "ts").write(STORAGE, root, table(List.of(ID, TS, day), List.of(ids,
                    ids.stream().map(AnAppendWritesUnderTheTableSpec::at).toList(), List.of(first, second, first)))));
            assertEquals(3, ok(READER.read(STORAGE, root, WHOLE)).size());
            final var found = new HashSet<Object>();
            tuples().forEach(tuple -> found.add(tuple.get("d")));
            assertEquals(Set.of(first, second), found);
        }

        @Test
        void testAnUnknownTransformIsUnsupportedNamingIt() {
            ok(WRITER.write(STORAGE, root, events(List.of(0L))));
            Tables.respec(path, List.of(List.of("id", "zorder", "id_z")));
            final var error = failsWith(WRITER.write(STORAGE, root, events(List.of(1L))), Kind.UNSUPPORTED);
            assertTrue(error.message().contains("zorder"), error.message());
        }
    }

    /**
     * The deletes that need a partitioned table, edited as another engine would.
     */
    @Nested
    class Deletes {

        private Table rows(final List<Long> id, final List<String> p) {
            return table(List.of(ID, Field.of("p", DataType.STRING)), List.of(id, p));
        }

        /**
         * An equality-delete file of {@code id} 7, its column carrying field id {@code id} (none when null).
         */
        private Location sevens(final Integer id) {
            final var location = Location.file(path.resolve("data/del-eq.parquet").toString());
            ok(new ParquetWriter(ParquetOptions.defaults()).write(STORAGE, location, table(List.of(ID.withId(id)),
                    List.of(List.of(7L)))));
            return location;
        }

        /**
         * An equality delete scoped to one partition removes rows of that partition only.
         */
        @Test
        @SuppressWarnings("unchecked")
        void testEqualityDeleteIsScopedToItsPartition() throws IOException {
            // Partition A holds ids 7 and 8, partition B ids 7 and 9.
            ok(by(DEFAULTS, "p").write(STORAGE, root, rows(List.of(7L, 8L, 7L, 9L), List.of("A", "A", "B", "B"))));
            final var json = current();
            final var id = ((Long) list(list(json, "schemas").getFirst(), "fields").getFirst().get("id")).intValue();
            final var data = manifests().stream().map(Manifest::path).toList();
            final var deletes = sevens(null);
            // A delete manifest scoped to partition p = A only, at a sequence number above the data files'.
            final var spec = List.of(new Specs.Partition("p", 2, 1000, new Transform.Identity(), DataType.STRING,
                    null, null));
            final var manifest = Location.file(path.resolve("metadata/del-eq-m0.avro").toString());
            Manifests.write(STORAGE, manifest, AVRO, spec, false, List.of(new Entry(Plan.ADDED, 1L, 999L, 999L,
                    new DataFile(Plan.EQUALITY, deletes.toString(), "PARQUET", Map.of("p", "A"), 1,
                            Files.size(Path.of(deletes.path())), null, null, null, null, null, null, null, null,
                            List.of(id), null, null, null, null, null))));
            // A snapshot listing every manifest inline.
            final var snapshots = new ArrayList<>(list(json, "snapshots"));
            final var next = (Long) snapshots.getLast().get("snapshot-id") + 1;
            final var sequence = (Long) json.get("last-sequence-number") + 1000;
            final var manifests = new ArrayList<>(data);
            manifests.add(manifest.toString());
            snapshots.add(Map.of("snapshot-id", next, "sequence-number", sequence, "timestamp-ms",
                    System.currentTimeMillis(), "manifests", manifests, "summary", Map.of("operation", "overwrite"),
                    "schema-id", 0L));
            json.put("snapshots", snapshots);
            json.put("current-snapshot-id", next);
            json.put("last-sequence-number", sequence);
            json.put("refs", Map.of("main", Map.of("snapshot-id", next, "type", "branch")));
            Files.writeString(Tables.next(path), JSON.write(json));
            final var ids = new ArrayList<>(ok(READER.read(STORAGE, root, WHOLE)).column("id").value().orElseThrow()
                    .values());
            ids.sort(null);
            // Id 7 is removed from A only, and survives in B (matching table-wide would give 8 and 9).
            assertEquals(List.of(7L, 8L, 9L), ids);
        }

        /**
         * An unpartitioned-spec equality delete applies after partition evolution.
         */
        @Test
        void testAnUnpartitionedSpecEqualityDeleteAppliesAfterPartitionEvolution() {
            // Spec 0, unpartitioned.
            ok(WRITER.write(STORAGE, root, rows(List.of(1L), List.of("a"))));
            // Spec 1.
            ok(by(OVERWRITE, "p").write(STORAGE, root, rows(List.of(7L, 8L, 7L), List.of("a", "a", "b"))));
            Tables.manifest(path, List.of(Tables.file(sevens(null), Plan.EQUALITY, "PARQUET", 1)), Plan.POSITION);
            assertEquals(List.of(8L),
                    ok(READER.read(STORAGE, root, WHOLE)).column("id").value().orElseThrow().values());
        }
    }

    /**
     * An append under each transform the writer computes, its values those of {@link Transform#apply}.
     */
    @Nested
    class Transforms {

        private static final Field NAME = Field.of("name", DataType.STRING);
        private static final Field TIME = Field.of("ts", DataType.TIMESTAMP);

        private Table rows() {
            final var ids = List.of(-5L, 3L, 17L, 1000L);
            return table(List.of(ID, TIME, NAME), List.of(ids, ids.stream().map(id -> Instant.ofEpochSecond(id
                    * 86_400L * 40)).toList(), List.of("alpha", "beta", "alphabet", "b")));
        }

        /**
         * A table of its own, then {@code transform} over {@code column} made its spec and the rows appended.
         */
        private void under(final String column, final String transform) {
            path = directory.resolve(column + "-" + transform.replaceAll("\\W", ""));
            root = Location.file(path.toString());
            ok(WRITER.write(STORAGE, root, rows()));
            Tables.respec(path, List.of(List.of(column, transform, "part")));
            final var table = rows();
            ok(WRITER.write(STORAGE, root, table));
            final var parsed = Transform.parse(transform).orElseThrow();
            final var source = table.column(column).value().orElseThrow();
            final var expected = new HashSet<Object>();
            source.values().forEach(value -> expected.add(String.valueOf(parsed.apply(value, source.type()))));
            final var found = new HashSet<Object>();
            final var spec = ((Long) current().get("default-spec-id")).intValue();
            for (final var manifest : manifests()) {
                if (manifest.spec() == spec) {
                    entries(manifest).forEach(entry -> found.add(String.valueOf(entry.file().partition()
                            .get("part"))));
                }
            }
            assertEquals(expected, found, transform);
            // Every row reads back, the old file's under spec 0 and the new ones under the new spec.
            assertEquals(8, ok(READER.read(STORAGE, root, WHOLE)).size());
        }

        @Test
        void testIdentity() {
            under("name", "identity");
        }

        @Test
        void testBucket() {
            under("id", "bucket[3]");
            under("name", "bucket[3]");
        }

        @Test
        void testTruncate() {
            under("id", "truncate[10]");
            under("name", "truncate[2]");
        }

        @Test
        void testYearMonthDayAndHour() {
            for (final var transform : List.of("year", "month", "day", "hour")) {
                under("ts", transform);
            }
        }

        @Test
        void testVoid() {
            under("name", "void");
        }

        @Test
        void testASourceTypeTheTransformDoesNotTakeIsUnsupportedNamingBoth() {
            ok(WRITER.write(STORAGE, root, rows()));
            Tables.respec(path, List.of(List.of("name", "year", "part")));
            failsWith(WRITER.write(STORAGE, root, rows()), Kind.UNSUPPORTED, "Iceberg table " + root
                    + " partitions by year of name, a " + DataType.STRING.label() + " it does not take");
        }
    }

    /**
     * A bucket over an Iceberg {@code uuid} column hashes the value's 16 bytes, as the Iceberg spec does: in the
     * spec's fields and split, and in an append of STRING data to a {@code uuid} column, which {@code Schemas.same}
     * takes.
     */
    @Nested
    class UUIDBucket {

        private static final String TEXT = "f79c3e09-677c-4bbd-a479-3f349cb785e7";

        private static Schema schema() {
            return new Schema(List.of(Field.of("u", DataType.STRING).withId(1), Field.of("s", DataType.STRING)
                    .withId(2)));
        }

        @SuppressWarnings("unchecked")
        private Map<String, Object> metadata() {
            return (Map<String, Object>) ok(JSON.parse("{\"current-schema-id\":0,\"schemas\":[{\"schema-id\":0,"
                    + "\"type\":\"struct\",\"fields\":[{\"id\":1,\"name\":\"u\",\"required\":false,\"type\":\"uuid\"},"
                    + "{\"id\":2,\"name\":\"s\",\"required\":false,\"type\":\"string\"}]}],\"default-spec-id\":0,"
                    + "\"partition-specs\":[{\"spec-id\":0,\"fields\":[{\"source-id\":1,\"field-id\":1000,"
                    + "\"transform\":\"bucket[16]\",\"name\":\"u_bucket\"},{\"source-id\":2,\"field-id\":1001,"
                    + "\"transform\":\"bucket[16]\",\"name\":\"s_bucket\"}]}]}", true));
        }

        @Test
        void testABucketOverAUUIDHashesItsSixteenBytes() {
            final var sources = Specs.current(metadata(), schema(), "t", null);
            assertTrue(sources.getFirst().uuid());
            assertFalse(sources.get(1).uuid());
            // The Iceberg spec's vector: this UUID hashes to 1488055340, so bucket 1488055340 % 16 = 12.
            assertEquals(1488055340L % 16, sources.getFirst().apply(TEXT, DataType.STRING));
            final var text = new Transform.Bucket(16).apply(TEXT, DataType.STRING);
            assertNotEquals(text, sources.getFirst().apply(TEXT, DataType.STRING));
            assertEquals(text, sources.get(1).apply(TEXT, DataType.STRING));
            final var parts = new ArrayList<Table.Partition>();
            Specs.split(table(schema().fields(), List.of(List.of(TEXT), List.of(TEXT))), sources, null)
                    .forEach(parts::add);
            assertEquals(Map.of("u_bucket", 12L, "s_bucket", text), parts.getFirst().values());
        }

        @Test
        void testAUUIDColumnValueThatIsNoUUIDIsInvalid() {
            final var source = Specs.current(metadata(), schema(), "t", null).getFirst();
            assertEquals(Kind.INVALID, assertThrows(Malformed.class, () -> source.apply("nope", DataType.STRING))
                    .details().kind());
        }

        @Test
        @SuppressWarnings("unchecked")
        void testAStringAppendToAUUIDColumnIsBucketedByItsSixteenBytes() {
            ok(WRITER.write(STORAGE, root, table(List.of(Field.of("u", DataType.STRING)), List.of(List.of(TEXT)))));
            Tables.patch(path, json -> ((List<Map<String, Object>>) json.get("schemas")).getFirst().put("fields",
                    List.of(Map.of("id", 1L, "name", "u", "required", false, "type", "uuid"))));
            Tables.respec(path, List.of(List.of("u", "bucket[16]", "u_bucket")));
            assertEquals(2L, ok(WRITER.write(STORAGE, root, table(List.of(Field.of("u", DataType.STRING)), List.of(
                    List.of(TEXT.toUpperCase()))))));
            final var scan = Planner.plan(STORAGE, root, ok(READER.metadata(STORAGE, root)), DEFAULTS, null);
            // The Iceberg spec's vector: this UUID hashes to 1488055340, so bucket 1488055340 % 16 = 12.
            assertEquals(List.of(12L), scan.data().stream().filter(file -> file.spec() == 1).map(file -> file.entry()
                    .file().partition().get("u_bucket")).toList());
            assertEquals(List.of(UUID.fromString(TEXT), UUID.fromString(TEXT)), ok(READER.read(STORAGE, root, WHOLE))
                    .column("u").value().orElseThrow().values());
        }
    }
}
