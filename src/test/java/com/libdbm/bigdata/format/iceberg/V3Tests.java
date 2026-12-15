package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Roaring;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.avro.AvroWriter;
import com.libdbm.bigdata.format.iceberg.internal.Manifests;
import com.libdbm.bigdata.format.iceberg.internal.Plan;
import com.libdbm.bigdata.format.iceberg.internal.Planner;
import com.libdbm.bigdata.format.iceberg.internal.Puffin;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.ProcessBuilder.Redirect;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.zip.CRC32;

import static com.libdbm.bigdata.format.iceberg.Handmade.field;
import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Version 3 reads: Puffin deletion vectors ({@code Puffin}) applied through the delete index, row lineage fields read,
 * nanosecond timestamps truncated toward zero, and a {@code variant} column UNSUPPORTED. Over hand-built version 3
 * tables: a vector, a vector beside position
 * deletes of an older sequence, each malformed Puffin form, row lineage, and nanosecond values before and after 1970
 * (the committed fixture {@code v3/nanos.parquet}, written by pyarrow 24 with field ids 1 to 3: {@code id} and the
 * nanosecond timestamps 1999, -1999, 1510871468123456789 and NULL, with and without UTC adjustment); and a table
 * Spark's Iceberg 1.10 runtime writes at test time, with deletion vectors and row lineage (skipped when pyspark or a
 * JDK 21 is missing).
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class V3Tests {

    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();

    private static final String FIELDS = "{\"id\":1,\"name\":\"id\",\"required\":false,\"type\":\"long\"}";

    private static final byte[] MAGIC = "PFA1".getBytes(StandardCharsets.US_ASCII);
    /**
     * A version 3 table Spark writes at test time: merge-on-read DELETEs as deletion vectors, with row lineage.
     */
    private static final String SPARK = """
            import os, sys, glob
            os.environ["JAVA_HOME"] = sys.argv[2]
            jar = glob.glob(os.path.expanduser(
                "~/.ivy2.5.2/jars/org.apache.iceberg_iceberg-spark-runtime-4.0_2.13-1.10.0.jar"))[0]
            from pyspark.sql import SparkSession
            spark = (SparkSession.builder.master("local[1]").appName("v3").config("spark.jars", jar)
                .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                .config("spark.sql.extensions",
                        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
                .config("spark.sql.catalog.local.type", "hadoop")
                .config("spark.sql.catalog.local.warehouse", sys.argv[1]).getOrCreate())
            spark.sql("CREATE TABLE local.ns.t (id bigint, name string) USING iceberg "
                      "TBLPROPERTIES ('format-version'='3', 'write.delete.mode'='merge-on-read')")
            spark.sql("INSERT INTO local.ns.t SELECT id, concat('n', id) FROM range(0, 10)")
            spark.sql("DELETE FROM local.ns.t WHERE id IN (1, 7)")
            spark.sql("DELETE FROM local.ns.t WHERE id = 4")
            print("RESULT", ",".join(str(r.id) for r in spark.sql("SELECT id FROM local.ns.t ORDER BY id").collect()))
            spark.stop()
            """;
    private MemoryStorage storage;
    private Location root;
    private Handmade made;
    private int count;

    // --- building version 3 tables ------------------------------------------------------------------------------

    /**
     * A {@code deletion-vector-v1} blob of {@code positions}.
     */
    private static byte[] blob(final long... positions) {
        final var bitmap = new Roaring();
        for (final var position : positions) {
            bitmap.add(position);
        }
        final var vector = bitmap.serialize();
        final var out = ByteBuffer.allocate(12 + vector.length);
        out.putInt(4 + vector.length);
        out.put(new byte[]{(byte) 0xD1, (byte) 0xD3, 0x39, 0x64});
        out.put(vector);
        final var crc = new CRC32();
        crc.update(out.array(), 4, 4 + vector.length);
        out.putInt((int) crc.getValue());
        return out.array();
    }

    /**
     * A Puffin file of one blob at offset 4, its footer listing it as {@code type}, with the footer flags given.
     */
    private static byte[] puffin(final byte[] blob, final String type, final int flags) {
        return puffin(blob, type, flags, blob.length);
    }

    /**
     * A Puffin file of one blob at offset 4, its footer listing it as {@code length} bytes.
     */
    private static byte[] puffin(final byte[] blob, final String type, final int flags, final long length) {
        final var footer = ("{\"blobs\":[{\"type\":\"" + type + "\",\"fields\":[2147483645],\"snapshot-id\":1,"
                + "\"sequence-number\":1,\"offset\":4,\"length\":" + length + "}],\"properties\":{}}")
                .getBytes(StandardCharsets.UTF_8);
        final var out = ByteBuffer.allocate(4 + blob.length + 4 + footer.length + 12).order(ByteOrder.LITTLE_ENDIAN);
        out.put(MAGIC).put(blob).put(MAGIC).put(footer).putInt(footer.length).putInt(flags).put(MAGIC);
        return out.array();
    }

    private static byte[] puffin(final byte[] blob) {
        return puffin(blob, "deletion-vector-v1", 0);
    }

    /**
     * A manifest entry's {@code data_file} record.
     */
    private static Map<String, Object> file(final int content, final Location path, final String format,
            final long records) {
        final var file = new LinkedHashMap<String, Object>();
        file.put("content", content);
        file.put("file_path", path.toString());
        file.put("file_format", format);
        file.put("partition", Map.of());
        file.put("record_count", records);
        file.put("file_size_in_bytes", 100L);
        return file;
    }

    /**
     * {@code file} with the bounds {@code low} and {@code high} of field 1, a long.
     */
    private static Map<String, Object> bounded(final Map<String, Object> file, final long low, final long high) {
        file.put("lower_bounds", List.of(Map.of("key", 1, "value", ByteBuffer.allocate(8)
                .order(ByteOrder.LITTLE_ENDIAN).putLong(low).array())));
        file.put("upper_bounds", List.of(Map.of("key", 1, "value", ByteBuffer.allocate(8)
                .order(ByteOrder.LITTLE_ENDIAN).putLong(high).array())));
        return file;
    }

    /**
     * A deletion vector's {@code data_file} record: its blob at offset 4 of {@code puffin}, for {@code target}.
     */
    private static Map<String, Object> vector(final Location puffin, final Location target, final long records,
            final long length) {
        final var file = file(Plan.POSITION, puffin, "PUFFIN", records);
        file.put("referenced_data_file", target.toString());
        file.put("content_offset", 4L);
        file.put("content_size_in_bytes", length);
        return file;
    }

    private static Map<String, Object> entry(final long sequence, final Map<String, Object> file) {
        final var entry = new LinkedHashMap<String, Object>();
        entry.put("status", Plan.ADDED);
        entry.put("snapshot_id", 1L);
        entry.put("sequence_number", sequence);
        entry.put("file_sequence_number", sequence);
        entry.put("data_file", file);
        return entry;
    }

    /**
     * {@link Manifests#schema} of an unpartitioned delete manifest, with the version 3 fields.
     */
    @SuppressWarnings("unchecked")
    private static String schema() {
        final var root = (Map<String, Object>) ok(JSON.parse(Manifests.schema(List.of(), true), true));
        final var file = ((List<Map<String, Object>>) root.get("fields")).stream()
                .filter(field -> field.get("name").equals("data_file")).findFirst().orElseThrow();
        final var fields = (List<Object>) ((Map<String, Object>) file.get("type")).get("fields");
        fields.add(optional("first_row_id", 142));
        fields.add(optional("content_offset", 144));
        fields.add(optional("content_size_in_bytes", 145));
        return JSON.write(root);
    }

    private static Map<String, Object> optional(final String name, final long id) {
        final var field = new LinkedHashMap<String, Object>();
        field.put("name", name);
        field.put("field-id", id);
        field.put("type", List.of("null", "long"));
        field.put("default", null);
        return field;
    }

    @BeforeEach
    void setup() {
        storage = new MemoryStorage();
        root = ok(Location.parse("mem://test/t"));
        made = new Handmade(storage, root);
    }

    /**
     * A data file of {@code ids} carrying field id 1.
     */
    private Location data(final List<Long> ids) {
        return made.data("d" + count++ + ".parquet", table(List.of(field("id", DataType.INT64, 1)), List.of(ids)));
    }

    private Location bytes(final String name, final byte[] bytes) {
        final var location = made.at("data/" + name);
        ok(storage.publish(location, bytes));
        return location;
    }

    /**
     * The version 3 manifest {@code metadata/m<n>.avro} of {@code entries}, listed with {@code content}.
     */
    private Plan.Manifest manifest(final int content, final List<Map<String, Object>> entries) {
        final var location = made.at("metadata/m" + count++ + ".avro");
        ok(new AvroWriter(AvroOptions.defaults()).write(storage, location, schema(), entries));
        return Handmade.listed(location, content, 0, null);
    }

    /**
     * Version 3 metadata of {@code fields} and one snapshot listing {@code manifests}, {@code lineage} added to the
     * metadata's JSON and {@code row} to the snapshot's.
     */
    private void commit(final String fields, final String lineage, final String row,
            final Plan.Manifest... manifests) {
        commit(3, fields, lineage, row, manifests);
    }

    private void commit(final String fields, final String lineage, final Plan.Manifest... manifests) {
        commit(3, fields, lineage, "", manifests);
    }

    private void commit(final int version, final String fields, final String lineage, final String row,
            final Plan.Manifest... manifests) {
        // A test may commit again: the earlier metadata and list are replaced.
        storage.delete(made.at("metadata/v1.metadata.json"));
        storage.delete(made.at("metadata/snap-1.avro"));
        final var list = made.list("snap-1.avro", Arrays.asList(manifests));
        made.metadata("{\"format-version\":" + version + ",\"table-uuid\":\"00000000-0000-0000-0000-000000000000\","
                + "\"location\":\"" + root + "\",\"last-sequence-number\":9,\"last-updated-ms\":1000,"
                + "\"last-column-id\":3,\"current-schema-id\":0,\"schemas\":[{\"type\":\"struct\",\"schema-id\":0,"
                + "\"fields\":[" + fields + "]}],\"default-spec-id\":0,\"partition-specs\":[{\"spec-id\":0,"
                + "\"fields\":[]}],\"last-partition-id\":999,\"properties\":{},\"current-snapshot-id\":1" + lineage
                + ",\"snapshots\":[{\"snapshot-id\":1,\"sequence-number\":9,\"timestamp-ms\":1000,"
                + "\"manifest-list\":\"" + list + "\",\"schema-id\":0" + row + ",\"summary\":{\"operation\":"
                + "\"overwrite\"}}]}");
    }

    /**
     * A table of ids 0 to 4 and a deletion vector over it of the Puffin file {@code bytes}, at sequence 2.
     */
    private Location vectored(final byte[] bytes, final long records, final long length) {
        final var data = data(List.of(0L, 1L, 2L, 3L, 4L));
        final var puffin = bytes("v" + count++ + ".puffin", bytes);
        commit(FIELDS, "", manifest(Plan.DATA, List.of(entry(1, file(Plan.DATA, data, "PARQUET", 5)))),
                manifest(1, List.of(entry(2, vector(puffin, data, records, length)))));
        return puffin;
    }

    private List<Object> ids() {
        final var table = ok(new IcebergReader(DEFAULTS).read(storage, root, ScanOptions.defaults()));
        return table.rows().stream().map(row -> row.get("id")).toList();
    }

    // --- deletion vectors ---------------------------------------------------------------------------------------

    private String fails(final Kind kind) {
        return failsWith(new IcebergReader(DEFAULTS).read(storage, root, ScanOptions.defaults()), kind).message();
    }

    // --- row lineage --------------------------------------------------------------------------------------------

    @Nested
    class Vectors {

        @Test
        void testADeletionVectorRemovesItsPositions() {
            final var blob = blob(1, 3);
            vectored(puffin(blob), 2, blob.length);
            assertEquals(List.of(0L, 2L, 4L), ids());
        }

        @Test
        void testADeletionVectorBesidePositionDeletesOfAnOlderSequence() {
            final var data = data(List.of(0L, 1L, 2L, 3L));
            final var positions = made.data("p.parquet", table(List.of(field("file_path", DataType.STRING,
                    2147483546), field("pos", DataType.INT64, 2147483545)), List.of(List.of(data.toString()),
                            List.of(0L))));
            final var blob = blob(2);
            final var puffin = bytes("v.puffin", puffin(blob));
            commit(FIELDS, "", manifest(Plan.DATA, List.of(entry(1, file(Plan.DATA, data, "PARQUET", 4)))),
                    manifest(1, List.of(entry(2, file(Plan.POSITION, positions, "PARQUET", 1)),
                            entry(3, vector(puffin, data, 1, blob.length)))));
            assertEquals(List.of(1L, 3L), ids());
        }

        /**
         * A vector is kept in the plan only for a data file it references.
         */
        @Test
        void testADeletionVectorIsIndexedOnlyForTheFilesRead() {
            final var first = data(List.of(0L, 1L, 2L));
            final var second = data(List.of(10L, 11L, 12L));
            final var blob = blob(1);
            final var one = bytes("v1.puffin", puffin(blob));
            final var other = bytes("v2.puffin", puffin(blob));
            commit(FIELDS, "", manifest(Plan.DATA, List.of(entry(1, bounded(file(Plan.DATA, first, "PARQUET", 3), 0,
                    2)), entry(1, bounded(file(Plan.DATA, second, "PARQUET", 3), 10, 12)))),
                    manifest(1, List.of(entry(2, vector(one, first, 1, blob.length)), entry(2, vector(other, second,
                            1, blob.length)))));
            assertEquals(List.of(0L, 2L, 10L, 12L), ids());
            final var filter = RowFilter.compare("id", FilterOp.GE, 10L);
            final var metadata = ok(new IcebergReader(DEFAULTS).metadata(storage, root));
            final var plan = Planner.plan(storage, root, metadata, DEFAULTS, filter);
            assertEquals(List.of(other.toString()), plan.positions().stream().map(file -> file.entry().file().path())
                    .toList());
            final var table = ok(new IcebergReader(DEFAULTS).read(storage, root, ScanOptions.builder().filter(filter)
                    .build()));
            assertEquals(List.of(10L, 12L), table.rows().stream().map(row -> row.get("id")).toList());
        }

        @Test
        void testADeletionVectorOfAnOlderSequenceLeavesANewerDataFile() {
            final var data = data(List.of(0L, 1L));
            final var blob = blob(0);
            final var puffin = bytes("v.puffin", puffin(blob));
            commit(FIELDS, "", manifest(Plan.DATA, List.of(entry(3, file(Plan.DATA, data, "PARQUET", 2)))),
                    manifest(1, List.of(entry(2, vector(puffin, data, 1, blob.length)))));
            assertEquals(List.of(0L, 1L), ids());
        }

        @Test
        void testABlobWithABadMagicIsCorrupt() {
            final var blob = blob(1);
            blob[4] = 0;
            final var puffin = vectored(puffin(blob), 1, blob.length);
            assertEquals("Iceberg deletion vector in " + puffin + " has a bad magic", fails(Kind.CORRUPT));
        }

        @Test
        void testAFileWithABadMagicIsCorrupt() {
            final var blob = blob(1);
            final var bytes = puffin(blob);
            bytes[0] = 'X';
            final var puffin = vectored(bytes, 1, blob.length);
            assertEquals("Iceberg Puffin file " + puffin + " does not start with its magic", fails(Kind.CORRUPT));
        }

        @Test
        void testAFooterWithABadMagicIsCorrupt() {
            final var blob = blob(1);
            final var bytes = puffin(blob);
            bytes[bytes.length - 1] = 'X';
            final var puffin = vectored(bytes, 1, blob.length);
            assertEquals("Iceberg Puffin file " + puffin + " does not end with its magic", fails(Kind.CORRUPT));
        }

        @Test
        void testABlobWithABadCRCIsCorrupt() {
            final var blob = blob(1);
            blob[blob.length - 1] ^= 1;
            final var puffin = vectored(puffin(blob), 1, blob.length);
            assertEquals("Iceberg deletion vector in " + puffin + " fails its CRC-32 check (corrupt)",
                    fails(Kind.CORRUPT));
        }

        @Test
        void testATruncatedBlobIsCorrupt() {
            final var blob = blob(1);
            final var truncated = Arrays.copyOf(blob, blob.length - 2);
            final var puffin = vectored(puffin(truncated), 1, truncated.length);
            assertEquals("Iceberg deletion vector in " + puffin + " declares " + (blob.length - 8) + " bytes but its "
                    + "blob holds " + (truncated.length - 8), fails(Kind.CORRUPT));
        }

        @Test
        void testABlobPastTheFooterIsCorrupt() {
            final var blob = blob(1);
            final var bytes = puffin(blob);
            final var puffin = bytes("v.puffin", bytes);
            final var data = data(List.of(0L));
            commit(FIELDS, "", manifest(Plan.DATA, List.of(entry(1, file(Plan.DATA, data, "PARQUET", 1)))),
                    manifest(1, List.of(entry(2, vector(puffin, data, 1, bytes.length)))));
            assertEquals("Iceberg Puffin file " + puffin + " lists no deletion-vector-v1 blob at offset 4 of "
                    + bytes.length + " bytes", fails(Kind.CORRUPT));
        }

        @Test
        void testABlobTheFooterPlacesPastTheBlobsIsCorrupt() {
            final var blob = blob(1);
            final var puffin = vectored(puffin(blob, "deletion-vector-v1", 0, 500), 1, 500);
            assertEquals("Iceberg deletion vector at offset 4 of 500 bytes lies outside the blobs of Puffin file "
                    + puffin, fails(Kind.CORRUPT));
        }

        /**
         * A footer that fits its file but is over the metadata cap is LIMIT, unread; one past its file stays CORRUPT
         * ({@link #testATruncatedFileIsCorrupt}). The file is sparse: only its magic and tail are written.
         */
        @Test
        void testAFooterOverTheCapIsALimit(@TempDir final Path temporary) throws IOException {
            final var payload = Limits.METADATA + 1;
            final var file = temporary.resolve("big.puffin");
            try (var channel = FileChannel.open(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                channel.write(ByteBuffer.wrap(MAGIC), 0);
                final var tail = ByteBuffer.allocate(12).order(ByteOrder.LITTLE_ENDIAN).putInt((int) payload).putInt(0)
                        .put(MAGIC).flip();
                channel.write(tail, 4 + 4 + payload);
            }
            final var location = Location.file(file.toString());
            final var error = assertThrows(Malformed.class,
                    () -> Puffin.vector(new LocalStorage(), location, 4, 12, 1));
            assertEquals(Kind.LIMIT, error.details().kind());
            assertEquals("Iceberg Puffin file " + location + " declares a " + payload + "-byte footer, over the "
                    + Limits.METADATA + "-byte cap", error.details().message());
        }

        @Test
        void testATruncatedFileIsCorrupt() {
            final var blob = blob(1);
            final var bytes = Arrays.copyOf(puffin(blob), 10);
            final var puffin = vectored(bytes, 1, blob.length);
            assertEquals("Iceberg Puffin file " + puffin + " does not start with its magic", fails(Kind.CORRUPT));
            final var whole = puffin(blob);
            // A footer length past the file.
            ByteBuffer.wrap(whole).order(ByteOrder.LITTLE_ENDIAN).putInt(whole.length - 12, 1 << 30);
            final var oversized = vectored(whole, 1, blob.length);
            assertEquals("Iceberg Puffin file " + oversized + " declares a " + (1 << 30) + "-byte footer that does "
                    + "not fit its " + whole.length + " bytes", fails(Kind.CORRUPT));
        }

        @Test
        void testABlobTheFooterListsAsAnotherTypeIsCorrupt() {
            final var blob = blob(1);
            final var puffin = vectored(puffin(blob, "apache-datasketches-theta-v1", 0), 1, blob.length);
            assertEquals("Iceberg Puffin file " + puffin + " lists no deletion-vector-v1 blob at offset 4 of "
                    + blob.length + " bytes", fails(Kind.CORRUPT));
        }

        @Test
        void testACompressedFooterIsUnsupported() {
            final var blob = blob(1);
            final var puffin = vectored(puffin(blob, "deletion-vector-v1", 1), 1, blob.length);
            assertEquals("Iceberg Puffin file " + puffin + " has an LZ4-compressed footer, which is not supported",
                    fails(Kind.UNSUPPORTED));
        }

        @Test
        void testAVectorOfAnotherCardinalityIsCorrupt() {
            final var blob = blob(1, 2);
            vectored(puffin(blob), 3, blob.length);
            assertEquals("Roaring decoded 2 values but the descriptor declared 3", fails(Kind.CORRUPT));
        }

        @Test
        void testADeletionVectorWithoutItsReferenceIsCorrupt() {
            final var data = data(List.of(0L));
            final var blob = blob(0);
            final var puffin = bytes("v.puffin", puffin(blob));
            final var file = vector(puffin, data, 1, blob.length);
            file.remove("referenced_data_file");
            commit(FIELDS, "", manifest(Plan.DATA, List.of(entry(1, file(Plan.DATA, data, "PARQUET", 1)))),
                    manifest(1, List.of(entry(2, file))));
            assertEquals("Iceberg deletion vector " + puffin + " lacks its referenced_data_file, content_offset or "
                    + "content_size_in_bytes (corrupt manifest)", fails(Kind.CORRUPT));
        }

        @Test
        void testAPuffinDeleteFileInAVersionTwoTableIsUnsupported() {
            final var data = data(List.of(0L));
            final var blob = blob(0);
            final var puffin = bytes("v.puffin", puffin(blob));
            commit(2, FIELDS, "", "", manifest(Plan.DATA, List.of(entry(1, file(Plan.DATA, data, "PARQUET", 1)))),
                    manifest(1, List.of(entry(2, vector(puffin, data, 1, blob.length)))));
            assertEquals("Iceberg position-delete file " + puffin + " is PUFFIN; only Parquet is supported",
                    fails(Kind.UNSUPPORTED));
        }

        @Test
        void testADeletionVectorIsChargedToTheBudget() {
            final var blob = blob(1);
            vectored(puffin(blob), 1, blob.length);
            failsWith(new IcebergReader(DEFAULTS.toBuilder().budget(100).build()).read(storage, root,
                    ScanOptions.defaults()), Kind.LIMIT);
        }
    }

    // --- types --------------------------------------------------------------------------------------------------

    @Nested
    class Lineage {

        @Test
        void testRowLineageFieldsAreReadAndCarried() {
            final var data = data(List.of(0L, 1L));
            final var file = file(Plan.DATA, data, "PARQUET", 2);
            file.put("first_row_id", 40L);
            commit(FIELDS, ",\"next-row-id\":42", manifest(Plan.DATA, List.of(entry(1, file))));
            assertEquals(List.of(0L, 1L), ids());
            final var metadata = ok(new IcebergReader(DEFAULTS).metadata(storage, root));
            assertEquals(42L, metadata.json().get("next-row-id"));
            final var plan = Planner.plan(storage, root, metadata, DEFAULTS, null);
            assertEquals(40L, plan.data().getFirst().entry().file().first());
        }

        @Test
        void testASnapshotsFirstRowIdIsRead() {
            final var data = data(List.of(0L));
            commit(FIELDS, ",\"next-row-id\":8", ",\"first-row-id\":7,\"added-rows\":1", manifest(Plan.DATA,
                    List.of(entry(1, file(Plan.DATA, data, "PARQUET", 1)))));
            final var metadata = ok(new IcebergReader(DEFAULTS).metadata(storage, root));
            final var plan = Planner.plan(storage, root, metadata, DEFAULTS, null);
            assertEquals(7L, plan.snapshot().get("first-row-id"));
            assertEquals(List.of(0L), ids());
        }

        @Test
        void testAMalformedFirstRowIdIsCorrupt() {
            final var data = data(List.of(0L));
            commit(FIELDS, "", ",\"first-row-id\":\"x\"", manifest(Plan.DATA, List.of(entry(1, file(Plan.DATA,
                    data, "PARQUET", 1)))));
            fails(Kind.CORRUPT);
            commit(FIELDS, "", ",\"added-rows\":-2", manifest(Plan.DATA, List.of(entry(1, file(Plan.DATA, data,
                    "PARQUET", 1)))));
            fails(Kind.CORRUPT);
        }

        @Test
        void testAMalformedNextRowIdIsCorrupt() {
            final var data = data(List.of(0L));
            commit(FIELDS, ",\"next-row-id\":\"x\"", manifest(Plan.DATA, List.of(entry(1, file(Plan.DATA, data,
                    "PARQUET", 1)))));
            fails(Kind.CORRUPT);
            commit(FIELDS, ",\"next-row-id\":-1", manifest(Plan.DATA, List.of(entry(1, file(Plan.DATA, data,
                    "PARQUET", 1)))));
            fails(Kind.CORRUPT);
        }
    }

    // --- Spark's Iceberg 1.10 runtime -----------------------------------------------------------------------------

    @Nested
    class Types {

        @Test
        void testNanosecondTimestampsReadTruncatedTowardZero() throws URISyntaxException, IOException {
            final var fixture = Path.of(Objects.requireNonNull(V3Tests.class.getResource("v3/nanos.parquet"))
                    .toURI());
            final var data = bytes("nanos.parquet", Files.readAllBytes(fixture));
            commit("{\"id\":1,\"name\":\"id\",\"required\":false,\"type\":\"long\"},{\"id\":2,\"name\":\"at\","
                    + "\"required\":false,\"type\":\"timestamptz_ns\"},{\"id\":3,\"name\":\"local\","
                    + "\"required\":false,\"type\":\"timestamp_ns\"}", ",\"next-row-id\":4",
                    manifest(Plan.DATA, List.of(entry(1, file(Plan.DATA, data, "PARQUET", 4)))));
            final var table = ok(new IcebergReader(DEFAULTS).read(storage, root, ScanOptions.defaults()));
            assertEquals(DataType.TIMESTAMP, table.schema().get(1).type());
            assertEquals(DataType.TIMESTAMP, table.schema().get(2).type());
            final var expected = Arrays.asList(Instant.parse("1970-01-01T00:00:00.000001Z"),
                    Instant.parse("1969-12-31T23:59:59.999999Z"), Instant.parse("2017-11-16T22:31:08.123456Z"),
                    null);
            assertEquals(expected, table.column("at").value().orElseThrow().values());
            assertEquals(expected, table.column("local").value().orElseThrow().values());
        }

        @Test
        void testAVariantColumnIsUnsupportedNamingIt() {
            final var data = data(List.of(0L));
            commit(FIELDS + ",{\"id\":2,\"name\":\"v\",\"required\":false,\"type\":\"variant\"}", "",
                    manifest(Plan.DATA, List.of(entry(1, file(Plan.DATA, data, "PARQUET", 1)))));
            assertTrue(fails(Kind.UNSUPPORTED).startsWith("Unsupported Iceberg type \"variant\" for column \"v\""));
        }

        @Test
        void testAnInitialDefaultIsUnsupportedNamingTheColumn() {
            // Older files lacking the column must read as its initial-default; reading NULL would be a wrong answer.
            final var data = data(List.of(0L));
            commit(FIELDS + ",{\"id\":2,\"name\":\"n\",\"required\":false,\"type\":\"int\",\"initial-default\":7}",
                    "", manifest(Plan.DATA, List.of(entry(1, file(Plan.DATA, data, "PARQUET", 1)))));
            assertEquals("Unsupported Iceberg initial-default for column \"n\": default values are not read",
                    fails(Kind.UNSUPPORTED));
            failsWith(new IcebergReader(DEFAULTS).schema(storage, root), Kind.UNSUPPORTED);
        }

        @Test
        void testANestedInitialDefaultIsUnsupportedNamingTheColumn() {
            final var data = data(List.of(0L));
            commit(FIELDS + ",{\"id\":2,\"name\":\"s\",\"required\":false,\"type\":{\"type\":\"struct\",\"fields\":"
                    + "[{\"id\":3,\"name\":\"x\",\"required\":false,\"type\":\"string\",\"initial-default\":\"a\"}]}}",
                    "", manifest(Plan.DATA, List.of(entry(1, file(Plan.DATA, data, "PARQUET", 1)))));
            assertEquals("Unsupported Iceberg initial-default for column \"s.x\": default values are not read",
                    fails(Kind.UNSUPPORTED));
        }

        @Test
        void testANullInitialDefaultOrAWriteDefaultAloneReads() {
            final var data = data(List.of(0L));
            commit(FIELDS + ",{\"id\":2,\"name\":\"n\",\"required\":false,\"type\":\"int\",\"initial-default\":null,"
                    + "\"write-default\":7}", "",
                    manifest(Plan.DATA, List.of(entry(1, file(Plan.DATA, data,
                            "PARQUET", 1)))));
            final var table = ok(new IcebergReader(DEFAULTS).read(storage, root, ScanOptions.defaults()));
            assertEquals(List.of(0L), table.column("id").value().orElseThrow().values());
            assertEquals(Collections.singletonList((Object) null), table.column("n").value().orElseThrow().values());
        }
    }

    @Nested
    @Tag("interop")
    @Timeout(300)
    class Spark {

        /**
         * The home of a JDK 21 for Spark, skipping the test when there is none or no pyspark.
         */
        private static String home() {
            assumeTrue(runs("python3", "-I", "-c", "import pyspark"), "pyspark not available");
            assumeTrue(runs("/usr/libexec/java_home", "-F", "-v", "21"), "no Java 21 for Spark");
            final var lines = run(List.of("/usr/libexec/java_home", "-F", "-v", "21"));
            return lines.getFirst().strip();
        }

        private static boolean runs(final String... command) {
            try {
                final var process = new ProcessBuilder(command).redirectErrorStream(true)
                        .redirectOutput(Redirect.DISCARD).start();
                return process.waitFor() == 0;
            } catch (final IOException error) {
                return false;
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
                return false;
            }
        }

        private static List<String> python(final String script, final String... arguments) {
            final var command = new ArrayList<>(List.of("python3", "-I", "-c", script));
            command.addAll(List.of(arguments));
            return run(command);
        }

        /**
         * The lines {@code command} prints, after asserting that it succeeded.
         */
        private static List<String> run(final List<String> command) {
            try {
                final var process = new ProcessBuilder(command).start();
                process.getOutputStream().close();
                final var output = CompletableFuture.supplyAsync(() -> drain(process.getInputStream()));
                final var errors = CompletableFuture.supplyAsync(() -> drain(process.getErrorStream()));
                if (!process.waitFor(240, TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                    throw new AssertionError(command.getFirst() + " did not finish");
                }
                assertEquals(0, process.exitValue(), () -> new String(errors.join(), StandardCharsets.UTF_8));
                return new String(output.join(), StandardCharsets.UTF_8).lines().toList();
            } catch (final IOException error) {
                throw new UncheckedIOException(error);
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(error);
            }
        }

        private static byte[] drain(final InputStream stream) {
            try (stream; var out = new ByteArrayOutputStream()) {
                stream.transferTo(out);
                return out.toByteArray();
            } catch (final IOException error) {
                throw new UncheckedIOException(error);
            }
        }

        @Test
        void testReadsASparkVersionThreeTableWithDeletionVectors(@TempDir final Path temporary) throws IOException {
            final var home = home();
            final var directory = temporary.toRealPath();
            final var lines = python(SPARK, directory.resolve("warehouse").toString(), home);
            final var expected = lines.stream().filter(line -> line.startsWith("RESULT ")).findFirst().orElseThrow()
                    .substring(7);
            final var table = Location.file(directory.resolve("warehouse/ns/t").toString());
            final var local = new LocalStorage();
            final var read = ok(new IcebergReader(DEFAULTS).read(local, table, ScanOptions.defaults()));
            final var ids = new ArrayList<String>();
            for (final var row : read.rows()) {
                ids.add(String.valueOf(row.get("id")));
            }
            ids.sort((a, b) -> Long.compare(Long.parseLong(a), Long.parseLong(b)));
            assertEquals("0,2,3,5,6,8,9", expected);
            assertEquals(expected, String.join(",", ids));
            final var metadata = ok(new IcebergReader(DEFAULTS).metadata(local, table));
            assertEquals(3L, metadata.json().get("format-version"));
            assertEquals(10L, metadata.json().get("next-row-id"));
            final var plan = Planner.plan(local, table, metadata, DEFAULTS, null);
            assertEquals(1, plan.positions().size());
            assertEquals("PUFFIN", plan.positions().getFirst().entry().file().format().toUpperCase(Locale.ROOT));
            assertEquals(10L, plan.snapshot().get("first-row-id"));
            // Spark leaves a data file's first_row_id to inherit from its manifest's; the reader carries what is
            // recorded and assigns none, since row ids are not needed to read the rows.
            assertNull(plan.data().getFirst().entry().file().first());
        }
    }
}
