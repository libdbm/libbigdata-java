package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Roaring;
import com.libdbm.bigdata.format.delta.DeltaLog.Vector;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.zip.CRC32;

/**
 * Reads and writes Delta deletion vectors, the set of positionally deleted rows of a data file.
 * Reads inline ({@code i}, Z85), UUID-relative ({@code u}) and absolute ({@code p}) vectors;
 * writes the {@code .bin} framing (a version byte, a big-endian length, the little-endian magic, the portable Roaring
 * treemap, a big-endian CRC-32) and returns a {@code u} descriptor. Every failure throws a {@link Malformed}: CORRUPT
 * for a damaged vector, UNSUPPORTED for another storage type, and the storage's own failures (DENIED for a path
 * outside the root) as the storage reports them.
 */
public final class Vectors {

    /**
     * {@code ROARING_BITMAP_PORTABLE_MAGIC}, the little-endian word before the treemap.
     */
    public static final long MAGIC = 1_681_511_377L;

    private static final String ALPHABET = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";

    private static final int[] LOOKUP = lookup();

    /**
     * The length of the Z85 text of a UUID at the end of a {@code u} vector's path.
     */
    private static final int ENCODED = 20;

    private Vectors() {
    }

    /**
     * The rows {@code vector} marks deleted, held as a compressed bitmap. A path-backed vector
     * reads only its own range of its {@code .bin} file, its declared length checked against the descriptor and
     * capped at {@link Limits#VECTOR} before the payload is read. With {@code records}, the rows of the data file
     * the vector applies to, a descriptor declaring more deletes than that is CORRUPT before any byte of the vector is
     * read.
     *
     * @param storage  the table's storage
     * @param root     the table's root, which {@code u} paths are relative to
     * @param vector   the descriptor
     * @param external whether a path outside {@code root} may be read
     * @param records  the rows of the vector's data file, or null when not known
     * @return the deleted rows
     */
    public static Roaring load(final Storage storage, final Location root, final Vector vector,
            final boolean external, final Long records) {
        if (records != null && (vector.cardinality() < 0 || vector.cardinality() > records)) {
            throw Malformed.corrupt("Deletion vector declares " + vector.cardinality() + " deleted rows, but its data "
                    + "file has " + records);
        }
        if (vector.type().equals("i")) {
            final var bytes = decode(vector.path());
            return payload(bytes, 0, bytes.length, vector.cardinality());
        }
        if (!vector.type().equals("p") && !vector.type().equals("u")) {
            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "DV storageType \"" + vector.type() + "\""));
        }
        final var location = Malformed.unwrap(Storage.confined(storage, root, locate(root, vector).orElse(null),
                vector.path(), external));
        return file(storage, location, vector.offset() == null ? 1 : vector.offset(), vector.size(),
                vector.cardinality());
    }

    /**
     * A {@code .bin} vector: {@code [u32 BE length][payload][u32 BE CRC-32]} at {@code offset}.
     */
    private static Roaring file(final Storage storage, final Location location, final long offset, final int declared,
            final long cardinality) {
        final var input = Malformed.unwrap(storage.open(location));
        try {
            final var size = input.length();
            if (offset < 0 || offset + 4 > size) {
                throw Malformed.corrupt("Deletion vector truncated: offset " + offset + " beyond " + size + " bytes");
            }
            final var header = Malformed.unwrap(input.read(offset, 4));
            if (header.length < 4) {
                throw Malformed.corrupt("Deletion vector truncated: length header");
            }
            final var length = Integer.toUnsignedLong(ByteBuffer.wrap(header).getInt());
            // The on-disk length must agree with the descriptor, so a tampered header cannot drive an over-read.
            if (length != declared) {
                throw Malformed.corrupt("Deletion vector length " + length + " disagrees with descriptor sizeInBytes "
                        + declared);
            }
            // Capped before any allocation, and ahead of the file-size check, so an inflated header is refused as
            // over the cap whatever the file's length.
            if (length > Limits.VECTOR) {
                throw Malformed.corrupt("Deletion vector payload declares " + length + " bytes, over the "
                        + Limits.VECTOR + "-byte cap");
            }
            if (offset + 4 + length + 4 > size) {
                throw Malformed.corrupt("Deletion vector truncated: declared length " + length + " exceeds the "
                        + size + "-byte file");
            }
            final var count = (int) length;
            final var rest = Malformed.unwrap(input.read(offset + 4, count + 4));
            if (rest.length < count + 4) {
                throw Malformed.corrupt("Deletion vector truncated: payload");
            }
            final var want = Integer.toUnsignedLong(ByteBuffer.wrap(rest).getInt(count));
            if (want != crc(rest, 0, count)) {
                throw Malformed.corrupt("Deletion vector CRC-32 mismatch (corrupt)");
            }
            return payload(rest, 0, count, cardinality);
        } finally {
            input.close();
        }
    }

    /**
     * The bitmap of {@code bytes} from {@code start} to {@code end}: {@code [u32 LE magic][treemap]}, which must
     * decode to exactly {@code cardinality} rows (a CRC-valid but inflated payload is refused).
     */
    private static Roaring payload(final byte[] bytes, final int start, final int end, final long cardinality) {
        if (start + 4 > end || end > bytes.length) {
            throw Malformed.corrupt("Deletion vector payload truncated");
        }
        final var value = Integer.toUnsignedLong(ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getInt(start));
        if (value != MAGIC) {
            throw Malformed.corrupt("bad deletion-vector magic: " + value);
        }
        return Malformed.unwrap(Roaring.deserialize(bytes, start + 4, end - start - 4, cardinality));
    }

    /**
     * Writes {@code rows} as a single-vector {@code .bin} file under {@code root}: a {@link Pack} of one vector, at
     * offset 1.
     *
     * @param storage the table's storage
     * @param root    the table's root
     * @param rows    the deleted rows
     * @return the descriptor and the file written
     */
    public static Written write(final Storage storage, final Location root, final Roaring rows) {
        final var pack = new Pack(storage, root, new ArrayList<>(1));
        final var vector = pack.add(rows);
        return new Written(vector, pack.write());
    }

    /**
     * The {@code .bin} file a path-backed vector of the table at {@code root} names.
     *
     * @param root   the table's root
     * @param vector the descriptor
     * @return the location, or empty for an inline vector, another storage type, or a path nothing can address
     */
    public static Optional<Location> locate(final Location root, final Vector vector) {
        return switch (vector.type()) {
            case "p" -> Malformed.unwrap(root.resolve(vector.path(), true));
            case "u" -> Malformed.unwrap(root.resolve(relative(vector.path()), false));
            default -> Optional.empty();
        };
    }

    /**
     * The table-relative {@code .bin} path of a {@code u} vector: an optional prefix, then the Z85 UUID.
     */
    private static String relative(final String path) {
        if (path.length() < ENCODED) {
            throw Malformed.corrupt("Delta deletion vector \"" + path + "\" is shorter than its 20-character "
                    + "encoded UUID");
        }
        final var prefix = path.substring(0, path.length() - ENCODED);
        final var bytes = ByteBuffer.wrap(decode(path.substring(path.length() - ENCODED)));
        final var name = "deletion_vector_" + new UUID(bytes.getLong(), bytes.getLong()) + ".bin";
        return prefix.isEmpty() ? name : prefix + "/" + name;
    }

    /**
     * The Z85 text of {@code data}, four bytes to five characters.
     *
     * @param data the bytes, a multiple of four long
     * @return the text
     * @throws IllegalArgumentException when the length is not a multiple of four
     */
    public static String encode(final byte[] data) {
        if (data.length % 4 != 0) {
            throw new IllegalArgumentException("Z85 input length " + data.length + " not a multiple of 4");
        }
        final var text = new StringBuilder(data.length / 4 * 5);
        final var chars = new char[5];
        final var buffer = ByteBuffer.wrap(data);
        while (buffer.hasRemaining()) {
            var value = Integer.toUnsignedLong(buffer.getInt());
            for (var j = 4; j >= 0; j--) {
                chars[j] = ALPHABET.charAt((int) (value % 85));
                value /= 85;
            }
            text.append(chars);
        }
        return text.toString();
    }

    /**
     * The bytes the Z85 {@code text} encodes; a character outside the alphabet is refused rather than decoded to a
     * bogus path or UUID.
     *
     * @param text the text, a multiple of five long
     * @return the bytes
     */
    public static byte[] decode(final String text) {
        if (text.length() % 5 != 0) {
            throw Malformed.corrupt("Z85 length " + text.length() + " not a multiple of 5");
        }
        final var out = ByteBuffer.allocate(text.length() / 5 * 4);
        for (var i = 0; i < text.length(); i += 5) {
            var value = 0L;
            for (var j = 0; j < 5; j++) {
                final var unit = text.charAt(i + j);
                if (unit >= 128 || LOOKUP[unit] < 0) {
                    throw Malformed.corrupt("invalid Z85 character (code unit " + (int) unit + ")");
                }
                value = value * 85 + LOOKUP[unit];
            }
            // Five digits reach 85^5 - 1, past 32 bits: such a group encodes no four bytes.
            if (value > 0xFFFFFFFFL) {
                throw Malformed.corrupt("invalid Z85 group (" + value + " is past 32 bits)");
            }
            out.putInt((int) value);
        }
        return out.array();
    }

    private static int[] lookup() {
        final var lookup = new int[128];
        Arrays.fill(lookup, -1);
        for (var i = 0; i < ALPHABET.length(); i++) {
            lookup[ALPHABET.charAt(i)] = i;
        }
        return lookup;
    }

    /**
     * CRC-32/ISO-HDLC, the checksum a {@code .bin} vector carries.
     */
    private static long crc(final byte[] bytes, final int offset, final int length) {
        final var crc = new CRC32();
        crc.update(bytes, offset, length);
        return crc.getValue();
    }

    /**
     * A vector written by {@link #write}.
     *
     * @param vector   the descriptor to log
     * @param location the {@code .bin} file, to remove when the commit fails
     */
    public record Written(Vector vector, Location location) {
    }

    /**
     * The deletion vectors of one statement, packed into one {@code .bin} file as Spark packs them.
     * After the format version byte, each vector is framed as {@code [u32 BE length]
     * [payload][u32 BE CRC-32]}, the payload the little-endian magic and the portable Roaring treemap, at its own
     * offset (the length word's), and every descriptor names the one file by the Z85 text of its UUID, with the
     * UUID-relative ({@code u}) storage delta-kernel and Spark expect. Before an offset would pass the Delta
     * protocol's {@code Int}, the pack is written and another begun. A pack's file is recorded
     * in the statement's written files before it is written, so a statement that fails removes it with the others.
     */
    public static final class Pack {

        /**
         * The largest offset a descriptor may carry: the Delta protocol's {@code Int}.
         */
        static final long LIMIT = Integer.MAX_VALUE;

        private final Storage storage;
        private final Location root;
        private final List<String> written;
        private final long limit;

        /**
         * The open pack's framed vectors, after its version byte; null before its first vector.
         */
        private List<byte[]> frames;
        private UUID uuid;
        private long size;

        /**
         * A pack for a statement on the table at {@code root}.
         *
         * @param storage the table's storage
         * @param root    the table's root
         * @param written the files the statement has written, relative to the root, which each pack's file joins
         *                before it is written
         */
        public Pack(final Storage storage, final Location root, final List<String> written) {
            this(storage, root, written, LIMIT);
        }

        /**
         * A pack whose offsets stay at most {@code limit}: a small one for a test.
         */
        Pack(final Storage storage, final Location root, final List<String> written, final long limit) {
            this.storage = storage;
            this.root = root;
            this.written = written;
            this.limit = limit;
        }

        /**
         * Adds the vector of {@code rows}, writing the open pack first and beginning another when its offset would
         * pass the limit.
         *
         * @param rows the deleted rows
         * @return the vector's descriptor
         * @throws Malformed for a failure to write the open pack
         */
        public Vector add(final Roaring rows) {
            if (frames != null && size > limit) {
                write();
            }
            if (frames == null) {
                // UUID.randomUUID draws from a SecureRandom, so concurrent writers cannot collide.
                uuid = UUID.randomUUID();
                frames = new ArrayList<>();
                size = 1;
            }
            final var treemap = rows.serialize();
            final var payload = ByteBuffer.allocate(4 + treemap.length).order(ByteOrder.LITTLE_ENDIAN)
                    .putInt((int) MAGIC).put(treemap).array();
            final var frame = ByteBuffer.allocate(4 + payload.length + 4).putInt(payload.length).put(payload)
                    .putInt((int) crc(payload, 0, payload.length)).array();
            final var offset = (int) size;
            frames.add(frame);
            size += frame.length;
            final var identity = ByteBuffer.allocate(16).putLong(uuid.getMostSignificantBits())
                    .putLong(uuid.getLeastSignificantBits()).array();
            return new Vector("u", encode(identity), offset, payload.length, rows.cardinality());
        }

        /**
         * Writes the open pack, if it holds a vector, recording its file in the statement's written files first.
         *
         * @return the file written, or null when the pack holds no vector
         * @throws Malformed for a failure to write it
         */
        public Location write() {
            if (frames == null) {
                return null;
            }
            final var location = Malformed.unwrap(root.child("deletion_vector_" + uuid + ".bin"));
            final var parts = frames;
            frames = null;
            written.add(location.name());
            // An output left uncommitted, by a failure or an exception, is aborted on close.
            try (var output = Malformed.unwrap(storage.create(location))) {
                var result = output.write(new byte[]{1}); // the format version
                for (var i = 0; i < parts.size() && result.ok(); i++) {
                    result = output.write(parts.get(i));
                }
                Malformed.unwrap(result);
                Malformed.unwrap(output.commit());
            }
            return location;
        }
    }
}
