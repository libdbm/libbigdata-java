package com.libdbm.bigdata.format.parquet.internal.reader;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.Codecs;
import com.libdbm.bigdata.format.parquet.internal.schema.Converter;
import com.libdbm.bigdata.format.parquet.internal.schema.Node;
import com.libdbm.bigdata.format.parquet.internal.schema.Tree;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactReader;
import com.libdbm.bigdata.format.parquet.internal.thrift.ConvertedType;
import com.libdbm.bigdata.format.parquet.internal.thrift.FileMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.KeyValue;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;

import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * A Parquet file's footer: the magic at both ends, the footer's length, and its {@link FileMetaData}, checked
 * before anything walks it. Every failure is CORRUPT, but for a codec the reader does not decode (UNSUPPORTED) and one
 * the storage reports.
 */
public final class Footer {

    private static final byte[] MAGIC = "PAR1".getBytes(StandardCharsets.US_ASCII);

    private Footer() {
    }

    /**
     * The checked footer of the file at {@code location}. The file is closed on every path.
     *
     * @param storage  the storage holding the file
     * @param location the file
     * @return the footer, or an Err: MISSING or IO when the file cannot be opened or read, CORRUPT when it is not a
     * Parquet file or its footer is malformed
     */
    public static Result<FileMetaData, ErrorDetails> read(final Storage storage, final Location location) {
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return opened.cast();
        }
        try (input) {
            return Malformed.capture(() -> read(input));
        }
    }

    /**
     * The checked footer of the file {@code input} reads; the caller closes it. Throws {@link Malformed} for a file
     * that is not Parquet, a malformed footer, or a failed read. The last 64 KiB of the file are read first, in one
     * read ({@code Tail}): the magic, the footer's length and a footer inside them
     * cost no other read; a footer past them is a read of its own.
     *
     * @param input the open file, or a {@code Tail} of it, whose bytes are then used
     * @return the footer
     */
    public static FileMetaData read(final Input input) {
        return read(input instanceof Tail tail ? tail : Tail.of(input));
    }

    /**
     * The checked footer of the file {@code input} holds the tail of.
     */
    private static FileMetaData read(final Tail input) {
        final var length = input.length();
        if (!magic(input, length)) {
            throw Malformed.corrupt("Invalid Parquet file: missing or incorrect magic bytes");
        }
        final var tail = Malformed.unwrap(input.read(length - 8, 4));
        final var size = (tail[0] & 0xFF) | (tail[1] & 0xFF) << 8 | (tail[2] & 0xFF) << 16 | (tail[3] & 0xFF) << 24;
        if (size <= 0 || size > length - 8 || size > Limits.FOOTER) {
            throw Malformed.corrupt("Invalid footer length: " + size);
        }
        return parse(Malformed.unwrap(input.read(length - 8 - size, size)), length);
    }

    /**
     * Whether the file is long enough for a footer and ends with {@code PAR1}, and starts with it when the tail holds
     * its start. The leading magic of a larger file is not read: it would cost a request per file on an object store,
     * and the trailing magic and the footer's checks reject a file that is not Parquet, as parquet-java's and
     * Arrow's readers do.
     */
    private static boolean magic(final Tail input, final long length) {
        if (length < 8) {
            return false;
        }
        return (!input.holds(0, 4) || Arrays.equals(Malformed.unwrap(input.read(0, 4)), MAGIC))
                && Arrays.equals(Malformed.unwrap(input.read(length - 4, 4)), MAGIC);
    }

    /**
     * The footer serialized in {@code bytes}, checked against a file of {@code length} bytes, its repeated top-level
     * names renamed ({@link #rename}). Throws {@link Malformed} when it is malformed.
     *
     * @param bytes  the serialized {@link FileMetaData}
     * @param length the file's length
     * @return the footer
     */
    public static FileMetaData parse(final byte[] bytes, final long length) {
        final var metadata = FileMetaData.read(new CompactReader(bytes));
        validate(metadata, length);
        return new FileMetaData(metadata.version(), rename(intervals(metadata)), metadata.rows(),
                metadata.groups(), metadata.metadata(), metadata.creator(), metadata.orders());
    }

    /**
     * The schema of {@code metadata} with its interval columns marked: each leaf {@link Converter#INTERVALS} lists
     * that is a {@code FIXED_LEN_BYTE_ARRAY(16)} with no annotation is given the INTERVAL converted type, which
     * {@link Converter#interval(SchemaElement)} reads, and a leaf the file itself annotates INTERVAL at a length
     * other than Parquet's 12 bytes loses the annotation, reading as binary. A listed column of another form keeps
     * its own type. A value of the key that is not a JSON list of lists of names is CORRUPT.
     */
    private static List<SchemaElement> intervals(final FileMetaData metadata) {
        final var listed = listed(metadata.metadata());
        final var schema = new ArrayList<>(metadata.schema());
        mark(Tree.build(schema), List.of(), listed, schema);
        return List.copyOf(schema);
    }

    private static Set<List<String>> listed(final List<KeyValue> metadata) {
        final var out = new HashSet<List<String>>();
        for (final var entry : metadata == null ? List.<KeyValue>of() : metadata) {
            if (!Converter.INTERVALS.equals(entry.key())) {
                continue;
            }
            final var parsed = entry.value() == null ? null : JSON.parse(entry.value());
            if (parsed == null || !(parsed.ok() && parsed.value() instanceof List<?> paths)) {
                throw Malformed.corrupt("Parquet metadata " + Converter.INTERVALS + " is not a JSON list of paths");
            }
            for (final var path : paths) {
                if (!(path instanceof List<?> names) || !names.stream().allMatch(String.class::isInstance)) {
                    throw Malformed.corrupt("Parquet metadata " + Converter.INTERVALS + " is not a JSON list of "
                            + "paths");
                }
                out.add(names.stream().map(String.class::cast).toList());
            }
        }
        return out;
    }

    private static void mark(final Node node, final List<String> prefix, final Set<List<String>> listed,
            final List<SchemaElement> schema) {
        for (final var child : node.children()) {
            final var segments = Tree.segments(prefix, child);
            if (!child.leaf()) {
                mark(child, segments, listed, schema);
                continue;
            }
            final var element = child.element();
            final var fixed = element.type() == ParquetType.FIXED_LEN_BYTE_ARRAY;
            if (listed.contains(segments) && fixed && Integer.valueOf(Converter.WIDE).equals(element.length())
                    && element.converted() == null && element.logical() == null) {
                schema.set(child.index(), element.withConverted(ConvertedType.INTERVAL));
            } else if (element.converted() == ConvertedType.INTERVAL
                    && !(fixed && Integer.valueOf(Converter.NARROW).equals(element.length()))) {
                schema.set(child.index(), element.withConverted(null));
            }
        }
    }

    /**
     * {@code schema} with its repeated top-level names renamed as DuckDB renames them ({@link Schema#deduplicate},
     * {@code a, a} read as {@code a, a_1}), so every read path sees unique columns. Column
     * chunks are matched to leaves by position, so a renamed field still reads its own chunks. The schema is a
     * checked tree ({@link #tree}).
     */
    private static List<SchemaElement> rename(final List<SchemaElement> schema) {
        final var top = new ArrayList<Integer>();
        // The children still expected by each open group.
        final var pending = new ArrayDeque<int[]>();
        for (var i = 0; i < schema.size(); i++) {
            if (i > 0) {
                if (pending.size() == 1) {
                    top.add(i);
                }
                pending.peek()[0]--;
            }
            final var children = schema.get(i).children() == null ? 0 : schema.get(i).children();
            if (children > 0) {
                pending.push(new int[]{children});
            }
            while (!pending.isEmpty() && pending.peek()[0] == 0) {
                pending.pop();
            }
        }
        final var names = Schema.deduplicate(top.stream().map(index -> schema.get(index).name() == null ? ""
                : schema.get(index).name()).toList());
        final var out = new ArrayList<>(schema);
        for (var i = 0; i < top.size(); i++) {
            final var element = schema.get(top.get(i));
            if (!names.get(i).equals(element.name() == null ? "" : element.name())) {
                out.set(top.get(i), element.withName(names.get(i)));
            }
        }
        return List.copyOf(out);
    }

    /**
     * Checks a footer read from a file of {@code length} bytes: a version the reader knows; a schema with a root
     * that has children, no more than {@link Limits#FIELDS} elements, no deeper than {@link Limits#DEPTH}, whose
     * child counts cover the list exactly; row groups when there are rows; one column chunk per leaf column in each row
     * group; and every column chunk with metadata, a codec the reader decodes, and offsets and a size inside the
     * file. Throws {@link Malformed} for the first that fails: CORRUPT, or UNSUPPORTED for a codec the reader does
     * not decode.
     *
     * @param metadata the footer
     * @param length   the file's length
     */
    public static void validate(final FileMetaData metadata, final long length) {
        if (metadata.version() != 1 && metadata.version() != 2) {
            throw Malformed.corrupt("Unsupported Parquet version: " + metadata.version());
        }
        if (metadata.schema().isEmpty()) {
            throw Malformed.corrupt("Empty schema in metadata");
        }
        if (metadata.groups().isEmpty() && metadata.rows() > 0) {
            throw Malformed.corrupt("No row groups but numRows is " + metadata.rows());
        }
        final var root = metadata.schema().getFirst();
        if (root.children() == null || root.children() <= 0) {
            throw Malformed.corrupt("Invalid root schema element");
        }
        tree(metadata.schema());

        // A corrupt or hostile footer fails here rather than driving a read outside the file or a huge allocation.
        // Every row group holds one chunk per leaf column.
        final var leaves = metadata.schema().stream().filter(element -> element.type() != null).count();
        for (final var group : metadata.groups()) {
            if (group.columns().size() != leaves) {
                throw Malformed.corrupt("Parquet row group has " + group.columns().size() + " column chunks for "
                        + leaves + " columns");
            }
            for (final var column : group.columns()) {
                // Chunks stored in another file are not supported.
                final var meta = column.metadata();
                if (meta == null) {
                    throw Malformed.corrupt("Parquet column chunk without metadata");
                }
                // A codec the format defines but this library does not decode is unsupported, the file sound.
                if (!Codecs.supported(meta.codec())) {
                    throw Codecs.unsupported(meta.codec());
                }
                final var data = meta.dataOffset();
                final var dictionary = meta.dictionaryOffset();
                final var size = meta.compressed();
                if (data < 0 || data > length) {
                    throw Malformed.corrupt("Parquet column \"" + String.join(".", meta.path())
                            + "\": data page offset " + data + " outside file (length " + length + ")");
                }
                if (dictionary != null && (dictionary < 0 || dictionary > length)) {
                    throw Malformed.corrupt("Parquet column dictionary page offset " + dictionary
                            + " outside file (length " + length + ")");
                }
                final var start = dictionary != null ? dictionary : data;
                if (size < 0 || size > length - start) {
                    throw Malformed.corrupt("Parquet column chunk (offset " + start + " + size " + size
                            + ") exceeds file length " + length);
                }
            }
        }
    }

    /**
     * Walks the flattened, depth-first {@code schema} as a tree without recursion: every reader after this walks it
     * recursively, so its size and depth are bounded here, and its child counts must cover the list exactly.
     */
    private static void tree(final List<SchemaElement> schema) {
        if (schema.size() > Limits.FIELDS) {
            throw Malformed.corrupt("Parquet schema has " + schema.size() + " elements (limit " + Limits.FIELDS
                    + ")");
        }
        // The children still expected by each open group.
        final var pending = new int[Limits.DEPTH];
        var open = 0;
        for (var i = 0; i < schema.size(); i++) {
            if (i > 0) {
                if (open == 0) {
                    throw Malformed.corrupt("Parquet schema element " + i + " is outside the tree");
                }
                pending[open - 1]--;
            }
            final var children = schema.get(i).children() == null ? 0 : schema.get(i).children();
            if (children < 0) {
                throw Malformed.corrupt("Parquet schema element " + i + " has " + children + " children");
            }
            if (children > 0) {
                if (open == Limits.DEPTH) {
                    throw Malformed.corrupt("Parquet schema nesting exceeds depth " + Limits.DEPTH);
                }
                pending[open++] = children;
            }
            while (open > 0 && pending[open - 1] == 0) {
                open--;
            }
        }
        if (open > 0) {
            throw Malformed.corrupt("Parquet schema declares more children than it lists");
        }
    }
}
