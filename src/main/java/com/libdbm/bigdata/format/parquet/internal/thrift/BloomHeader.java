package com.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * A column chunk's bloom filter header (parquet-format {@code BloomFilterHeader}): the bitset's size, and whether its
 * algorithm, hash and compression are the only ones the format defines (BLOCK, XXHASH, UNCOMPRESSED).
 *
 * @param bytes the bitset's bytes, after the header
 * @param known whether the algorithm is BLOCK, the hash XXHASH and the compression UNCOMPRESSED
 */
public record BloomHeader(int bytes, boolean known) implements Struct {

    // A union of the format's one member: its field 1, an empty struct (BLOCK, XXHASH, UNCOMPRESSED).
    private static final Struct FIRST = writer -> writer.struct(1, ignored -> {
    });

    /**
     * Read the header; one without its required fields is {@code Malformed} (CORRUPT).
     *
     * @param reader the reader
     * @return the header
     */
    public static BloomHeader read(final CompactReader reader) {
        var bytes = 0;
        var known = true;
        var seen = 0L;
        reader.begin();
        for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
            seen = Required.mark(seen, field.id());
            switch (field.id()) {
                case 1 -> bytes = reader.i32();
                // Each a union whose one defined member is field 1.
                case 2, 3, 4 -> known &= union(reader);
                default -> reader.skip(field.type());
            }
        }
        reader.end();
        Required.check("bloom filter header", seen, new int[]{1, 2, 3, 4}, "numBytes", "algorithm", "hash",
                "compression");
        return new BloomHeader(bytes, known);
    }

    /**
     * Whether the union read is its member 1, the only one the format defines.
     */
    private static boolean union(final CompactReader reader) {
        var member = 0;
        reader.begin();
        for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
            member = member == 0 ? field.id() : -1;
            reader.skip(field.type());
        }
        reader.end();
        return member == 1;
    }

    @Override
    public void fields(final CompactWriter writer) {
        writer.i32(1, bytes);
        writer.struct(2, FIRST);
        writer.struct(3, FIRST);
        writer.struct(4, FIRST);
    }
}
