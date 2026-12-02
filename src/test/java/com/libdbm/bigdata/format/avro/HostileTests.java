package com.libdbm.bigdata.format.avro;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import com.libdbm.bigdata.format.Bounded;
import com.libdbm.bigdata.format.avro.internal.Blocks;
import com.libdbm.bigdata.format.avro.internal.Sink;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.zip.Deflater;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Hostile Avro files, crafted here and read in a child JVM of {@link Bounded#HEAP}, through both read paths, within
 * the time bound {@link Bounded#MILLIS}: each must fail as {@code limit}, not exhaust memory or time. Tagged
 * {@code hostile}.
 */
@Tag("hostile")
class HostileTests {

    @TempDir
    Path directory;

    /**
     * A zero-field record whose one block declares 2^50 records in 0 bytes.
     */
    @Test
    @Timeout(60)
    void testAvroCount() throws IOException {
        final var file = directory.resolve("avro_count.avro");
        Files.write(file, BlocksTests.file("[]", List.of(Map.entry(1L << 50, new byte[0]))));
        final var limit = "limit Avro OCF block declares 1125899906842624 records that take no bytes, over the "
                + "10000000-row cap";
        assertEquals(limit, Bounded.read("avro-read", file));
        assertEquals(limit, Bounded.read("avro-first", file));
    }

    /**
     * One deflate block of 256M records of one {@code long} 0, inflating to 256 MiB.
     */
    @Test
    @Timeout(120)
    void testAvroInflate() throws IOException {
        final var records = 256L << 20;
        // Deflated a mebibyte at a time, so the test holds no 256 MiB buffer itself.
        final var deflater = new Deflater(Deflater.DEFAULT_COMPRESSION, true);
        final var compressed = new ByteArrayOutputStream();
        final var chunk = new byte[1 << 20];
        final var out = new byte[1 << 16];
        for (var i = 0; i < records / chunk.length; i++) {
            deflater.setInput(chunk);
            while (!deflater.needsInput()) {
                compressed.write(out, 0, deflater.deflate(out));
            }
        }
        deflater.finish();
        while (!deflater.finished()) {
            compressed.write(out, 0, deflater.deflate(out));
        }
        deflater.end();
        final var raw = compressed.toByteArray();
        final var head = Blocks.head("{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"a\","
                + "\"type\":\"long\"}]}", AvroCodec.DEFLATE, new byte[16]);
        final var sink = new Sink();
        sink.writeFixed(head);
        sink.writeLong(records);
        sink.writeLong(raw.length);
        sink.writeFixed(raw);
        sink.writeFixed(new byte[16]);
        final var file = directory.resolve("avro_inflate.avro");
        Files.write(file, sink.bytes());
        final var limit = "limit Avro deflate block exceeds the remaining 67108864-byte budget (possible "
                + "decompression bomb)";
        assertEquals(limit, Bounded.read("avro-read", file));
        assertEquals(limit, Bounded.read("avro-first", file));
    }
}
