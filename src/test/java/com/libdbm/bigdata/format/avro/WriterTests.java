package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.format.avro.internal.Cursor;
import com.libdbm.bigdata.format.avro.internal.Header;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The OCF writer over local files: round trips of each type, namespaces and time formats, and the codec, failure and
 * argument tests.
 */
class WriterTests {

    private static final String LONGS = "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"v\",\"type\":\"long\"}]}";

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final AvroReader READER = new AvroReader(AvroOptions.defaults());

    private static AvroWriter writer(final AvroCodec codec) {
        return new AvroWriter(AvroOptions.builder().codec(codec).build());
    }

    private static Map<String, Object> record(final Object... pairs) {
        final var record = new LinkedHashMap<String, Object>();
        for (var index = 0; index < pairs.length; index += 2) {
            record.put((String) pairs[index], pairs[index + 1]);
        }
        return record;
    }

    @Nested
    class OCFReadWrite {

        private static final String SCHEMA = """
                {"type":"record","name":"entry","fields":[
                  {"name":"status","type":"int"},
                  {"name":"path","type":"string"},
                  {"name":"count","type":"long"},
                  {"name":"ratio","type":"double"},
                  {"name":"opt","type":["null","string"]},
                  {"name":"tags","type":{"type":"array","items":"string"}},
                  {"name":"props","type":{"type":"map","values":"long"}},
                  {"name":"nested","type":{"type":"record","name":"sub","fields":[
                    {"name":"x","type":"double"},{"name":"flag","type":"boolean"}]}}
                ]}""";

        @TempDir
        private Path directory;

        private List<Map<String, Object>> records() {
            return List.of(
                    record("status", 1, "path", "a/b.parquet", "count", 1000L, "ratio", 1.5, "opt", "present",
                            "tags", List.of("x", "y"), "props", Map.of("k", 7L), "nested",
                            record("x", 2.5, "flag", true)),
                    record("status", 2, "path", "c/d.parquet", "count", -42L, "ratio", -0.25, "opt", null,
                            "tags", List.of(), "props", Map.of(), "nested", record("x", 0.0, "flag", false)));
        }

        private Location file(final String name) {
            return Location.file(directory.resolve(name).toString());
        }

        // Every codec is written and read.
        @ParameterizedTest
        @EnumSource(AvroCodec.class)
        void testOCFRoundTripsRecords(final AvroCodec codec) {
            final var location = file("f_" + codec.label() + ".avro");
            ok(writer(codec).write(LOCAL, location, SCHEMA, records()));
            final var back = ok(READER.read(LOCAL, location));
            assertEquals(2, back.size());
            assertEquals("a/b.parquet", back.getFirst().get("path"));
            assertEquals(1000L, back.getFirst().get("count"));
            assertEquals("present", back.getFirst().get("opt"));
            assertEquals(List.of("x", "y"), back.getFirst().get("tags"));
            assertEquals(Map.of("k", 7L), back.getFirst().get("props"));
            assertEquals(Map.of("x", 2.5, "flag", true), back.getFirst().get("nested"));
            assertNull(back.get(1).get("opt"));
            assertEquals(-42L, back.get(1).get("count"));
            assertEquals(List.of(), back.get(1).get("tags"));
            assertEquals(Map.of("x", 0.0, "flag", false), back.get(1).get("nested"));
            assertEquals(records(), back);
        }

        @Test
        void testAStreamingReadHonorsACompressedInputBudget() {
            final var location = file("budget.avro");
            ok(new AvroWriter(AvroOptions.defaults()).write(LOCAL, location, SCHEMA, records()));
            // A tiny compressed-input budget aborts before decoding the whole file.
            failsWith(new AvroReader(AvroOptions.builder().compressed(4L).build()).read(LOCAL, location), Kind.LIMIT,
                    "compressed=");
            assertEquals(2, ok(READER.read(LOCAL, location)).size());
        }

        @Test
        void testZigzagLongBoundariesSurviveARoundTrip() {
            final var values = List.of(0L, -1L, 1L, 63L, 64L, -64L, 2147483647L, -2147483648L, 1L << 50,
                    -(1L << 50));
            final var location = file("longs.avro");
            ok(writer(AvroCodec.NULL).write(LOCAL, location, LONGS,
                    values.stream().map(value -> Map.of("v", value)).toList()));
            assertEquals(values, ok(READER.read(LOCAL, location)).stream().map(row -> row.get("v")).toList());
        }

        @Nested
        class OCFIntegrity {

            @Test
            void testACorruptedBlockSyncMarkerIsRejected() throws IOException {
                final var location = file("c.avro");
                ok(writer(AvroCodec.NULL).write(LOCAL, location, LONGS, List.of(Map.of("v", 1L), Map.of("v", 2L))));
                final var bytes = Files.readAllBytes(directory.resolve("c.avro"));
                // Flip a byte in the trailing 16-byte block sync marker.
                bytes[bytes.length - 1] ^= (byte) 0xFF;
                Files.write(directory.resolve("c2.avro"), bytes);
                failsWith(READER.read(LOCAL, file("c2.avro")), Kind.CORRUPT,
                        "Avro block sync mismatch (corrupt or spliced OCF)");
            }

            @Test
            void testATruncatedFileFailsLoudFormatExceptionNotRangeError() throws IOException {
                final var location = file("t.avro");
                ok(writer(AvroCodec.NULL).write(LOCAL, location, LONGS, List.of(Map.of("v", 1L))));
                final var bytes = Files.readAllBytes(directory.resolve("t.avro"));
                // Drop the trailing sync (and some block bytes) so a read overruns.
                Files.write(directory.resolve("t2.avro"), Arrays.copyOf(bytes, bytes.length - 8));
                failsWith(READER.read(LOCAL, file("t2.avro")), Kind.CORRUPT);
            }
        }
    }

    @Nested
    class NamedTypesAndCodecs {

        @Test
        void testNamedTypesResolveByFullNameAcrossNamespaces() {
            final var schema = """
                    {"type": "record", "name": "Outer", "namespace": "a", "fields": [
                      {"name": "x", "type": {"type": "record", "name": "Item",
                        "fields": [{"name": "v", "type": "int"}]}},
                      {"name": "y", "type": {"type": "record", "name": "Item", "namespace": "b",
                        "fields": [{"name": "s", "type": "string"}]}},
                      {"name": "z", "type": "Item"},
                      {"name": "w", "type": "b.Item"},
                      {"name": "e", "type": {"type": "enum", "name": "Color", "namespace": "c",
                        "symbols": ["RED"]}},
                      {"name": "f", "type": "c.Color"}
                    ]}""";
            final var record = record("x", Map.of("v", 1), "y", Map.of("s", "p"), "z", Map.of("v", 2), "w",
                    Map.of("s", "q"), "e", "RED", "f", "RED");
            final var bytes = ok(writer(AvroCodec.NULL).bytes(schema, List.of(record)));
            assertEquals(List.of(record), ok(READER.read(bytes)));
        }
    }

    @Nested
    class TimeFormat {

        @TempDir
        private Path directory;

        @Test
        void testAvroTimeMillisAndTimeMicrosReadAsTIME() {
            final var location = Location.file(directory.resolve("t.avro").toString());
            final var schema = "{\"type\":\"record\",\"name\":\"r\",\"fields\":["
                    + "{\"name\":\"ms\",\"type\":{\"type\":\"int\",\"logicalType\":\"time-millis\"}},"
                    + "{\"name\":\"us\",\"type\":{\"type\":\"long\",\"logicalType\":\"time-micros\"}}]}";
            final var ms = Duration.ofHours(9).plusMinutes(15).plusSeconds(1).plusNanos(250_000_000);
            final var us = Duration.ofHours(23).plusMinutes(59).plusSeconds(59).plusNanos(999_999_000);
            ok(new AvroWriter(AvroOptions.defaults()).write(LOCAL, location, schema, List.of(record("ms", ms, "us",
                    us))));
            final var back = ok(READER.read(LOCAL, location));
            assertEquals(1, back.size());
            assertEquals(ms, back.getFirst().get("ms"));
            assertEquals(us, back.getFirst().get("us"));
        }
    }

    @Nested
    class Added {

        private static final Location AT = Location.parse("mem://test/out.avro").value();

        @ParameterizedTest
        @EnumSource(AvroCodec.class)
        void testEveryCodecIsNamedInTheHeaderAndReadsBack(final AvroCodec codec) {
            final var records = List.of(Map.of("v", 1L), Map.of("v", -2L));
            final var bytes = ok(writer(codec).bytes(LONGS, records));
            assertEquals(codec.label(), Header.read(new Cursor(bytes)).codec());
            assertEquals(records, ok(READER.read(bytes)));
        }

        // The records of a list in memory in blocks of rows.
        @ParameterizedTest
        @EnumSource(AvroCodec.class)
        void testTheRecordWriteSplitsTheRecordsIntoBlocksOfRows(final AvroCodec codec) {
            final var records = List.of(Map.of("v", 1L), Map.of("v", 2L), Map.of("v", 3L), Map.of("v", 4L),
                    Map.of("v", 5L));
            final var writer = new AvroWriter(AvroOptions.builder().codec(codec).rows(2).build());
            final var bytes = ok(writer.bytes(LONGS, records));
            assertEquals(List.of(2L, 2L, 1L), SinkTests.blocks(bytes));
            assertEquals(records, ok(READER.read(bytes)));
            final var storage = new MemoryStorage();
            ok(writer.write(storage, AT, LONGS, records));
            assertEquals(records, ok(READER.read(storage, AT)));
            assertEquals(5, ok(READER.read(storage, AT, ScanOptions.defaults())).size());
            try (var batches = READER.batches(storage, AT, 3, ScanOptions.defaults())) {
                assertEquals(List.of(3, 2), batches.map(batch -> ok(batch).size()).toList());
            }
        }

        @Test
        void testTheDefaultCodecIsDeflate() {
            final var bytes = ok(new AvroWriter(AvroOptions.defaults()).bytes(LONGS, List.of(Map.of("v", 1L))));
            assertEquals("deflate", Header.read(new Cursor(bytes)).codec());
        }

        @Test
        void testNoRecordsWriteNoBlock() {
            final var bytes = ok(writer(AvroCodec.DEFLATE).bytes(LONGS, List.of()));
            final var cursor = new Cursor(bytes);
            Header.read(cursor);
            assertTrue(cursor.atEnd());
            assertEquals(List.of(), ok(READER.read(bytes)));
        }

        @Test
        void testEachFileHasItsOwnSyncMarker() {
            final var first = Header.read(new Cursor(ok(writer(AvroCodec.NULL).bytes(LONGS, List.of())))).sync();
            final var second = Header.read(new Cursor(ok(writer(AvroCodec.NULL).bytes(LONGS, List.of())))).sync();
            assertEquals(16, first.length);
            assertFalse(Arrays.equals(first, second));
        }

        @Test
        void testAnInvalidRecordIsInvalidAndWritesNoFile() {
            final var storage = new MemoryStorage();
            failsWith(writer(AvroCodec.NULL).write(storage, AT, LONGS, List.of(Map.of("v", "text"))), Kind.INVALID);
            assertTrue(ok(storage.stat(AT)).isEmpty());
        }

        @Test
        void testAFailedCommitOrWriteLeavesNoFile() {
            for (final var operation : List.of(Fault.Operation.WRITE, Fault.Operation.COMMIT)) {
                final var storage = new MemoryStorage((asked, location) -> asked == operation
                        ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "disk gone"), false))
                        : Optional.empty());
                failsWith(writer(AvroCodec.DEFLATE).write(storage, AT, LONGS, List.of(Map.of("v", 1L))), Kind.IO,
                        "disk gone");
                assertTrue(ok(storage.stat(AT)).isEmpty());
            }
        }

        @Test
        void testABadSchemaIsInvalid() {
            failsWith(writer(AvroCodec.NULL).bytes("{\"type\":\"array\"}", List.of()), Kind.INVALID);
            failsWith(writer(AvroCodec.NULL).bytes("not json", List.of()), Kind.INVALID);
        }

        @Test
        void testANegativeCapIsInvalidBeforeAnythingIsWritten() {
            final var storage = new MemoryStorage();
            failsWith(new AvroWriter(AvroOptions.builder().records(-1L).build()).write(storage, AT, LONGS, List.of()),
                    Kind.INVALID, "AvroOptions.records must not be negative (got -1)");
            assertTrue(ok(storage.stat(AT)).isEmpty());
        }

        @Test
        void testANullArgumentThrows() {
            final var writer = writer(AvroCodec.NULL);
            final var storage = new MemoryStorage();
            assertThrows(NullPointerException.class, () -> new AvroWriter(null));
            assertThrows(NullPointerException.class, () -> writer.bytes(null, List.of()));
            assertThrows(NullPointerException.class, () -> writer.bytes(LONGS, null));
            assertThrows(NullPointerException.class, () -> writer.write(null, AT, LONGS, List.of()));
            assertThrows(NullPointerException.class, () -> writer.write(storage, null, LONGS, List.of()));
        }
    }
}
