package com.libdbm.bigdata.format.avro.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Malformed;

import java.util.HashMap;

/**
 * The header of an Avro object container file, as read and as written. It is the
 * magic {@code Obj\x01}, the file metadata (an Avro {@code map<string,bytes>} holding {@code avro.schema} and
 * {@code avro.codec}) and the 16-byte sync marker that ends every block.
 *
 * @param definition the parsed {@code avro.schema}
 * @param text       the {@code avro.schema} as written
 * @param codec      the {@code avro.codec}, {@code null} when absent, as written (an unknown codec fails when a block is
 *                   decompressed)
 * @param sync       the sync marker
 */
public record Header(Definition definition, String text, String codec, byte[] sync) {

    private static final byte[] MAGIC = {'O', 'b', 'j', 1};

    /**
     * The header at the start of {@code cursor}, leaving it at the first block. Bad magic, a missing
     * {@code avro.schema}, a bad schema and truncated data throw a CORRUPT {@link Malformed}.
     *
     * @param cursor the file, positioned at its start
     * @return the header
     */
    public static Header read(final Cursor cursor) {
        final var magic = cursor.readFixed(4);
        if (magic[0] != 0x4F || magic[1] != 0x62 || magic[2] != 0x6A || magic[3] != 1) {
            throw Malformed.corrupt("Not an Avro OCF (bad magic)");
        }
        final var metadata = new HashMap<String, byte[]>();
        while (true) {
            var count = cursor.readLong();
            if (count == 0) {
                break;
            }
            if (count < 0) {
                cursor.readLong();
                count = -count;
            }
            for (var index = 0L; index < count; index++) {
                final var key = cursor.readString();
                metadata.put(key, cursor.readBytes());
            }
        }
        final var sync = cursor.readFixed(16);
        final var schema = metadata.get("avro.schema");
        if (schema == null) {
            throw Malformed.corrupt("Avro OCF missing avro.schema");
        }
        final var text = Cursor.text(schema);
        final var definition = Malformed.unwrap(Parser.parse(text));
        final var codec = metadata.get("avro.codec");
        return new Header(definition, text, codec == null ? "null" : Cursor.text(codec), sync);
    }

    /**
     * Append the header the writer writes: the magic, {@code avro.schema} and {@code avro.codec} in that order,
     * and {@code sync}.
     *
     * @param sink   where the file is written
     * @param schema the schema JSON, written as given
     * @param codec  the codec's name
     * @param sync   the file's sync marker
     */
    public static void write(final Sink sink, final String schema, final String codec, final byte[] sync) {
        sink.writeFixed(MAGIC);
        sink.writeLong(2);
        sink.writeString("avro.schema");
        sink.writeString(schema);
        sink.writeString("avro.codec");
        sink.writeString(codec);
        sink.writeLong(0);
        sink.writeFixed(sync);
    }

    /**
     * Throws an UNSUPPORTED {@link Malformed} unless the schema's root is a record or a map, so that every value read
     * is a map with string keys.
     */
    public void check() {
        final var root = definition.root();
        if (!(root instanceof Type.Struct || root instanceof Type.Mapping)) {
            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Avro OCF schema root must be a record or a map"));
        }
    }
}
