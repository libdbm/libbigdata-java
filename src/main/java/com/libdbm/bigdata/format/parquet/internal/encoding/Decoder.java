package com.libdbm.bigdata.format.parquet.internal.encoding;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.thrift.Encoding;
import com.libdbm.bigdata.format.parquet.internal.thrift.PageHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Decodes the pages of one column chunk. A dictionary page sets
 * the dictionary the data pages after it index; a data page (V1 or V2) is parsed into its levels and its still-encoded
 * values ({@link #body}), whose values are then decoded boxed ({@link #decode}) or into a primitive buffer
 * ({@link #typed}). A decoder keeps state from page to page, so it serves one chunk on one thread.
 *
 * <p>Header fields are untrusted: a value count past {@link RLE#MAX_VALUES}, a level section past the page, a null
 * count the levels cannot place, levels that claim more values than the page holds, or a value encoding the format
 * defines only for other physical types, is {@link Malformed} (CORRUPT); an encoding no decoder reads is
 * UNSUPPORTED.
 */
public final class Decoder {

    /**
     * The default cap on a page, the most bytes a DELTA_BYTE_ARRAY page may decode to.
     */
    private static final long PAGE = 256L << 20;

    private final ParquetType type;
    private final SchemaElement schema;
    private final int definition;
    private final int repetition;
    private final int widthOfDefinitions;
    private final int widthOfRepetitions;
    private final boolean tolerant;
    // The bytes a dictionary may take once decoded, or null for no limit (ParquetOptions.page).
    private final Long limit;
    private Dictionary dictionary;

    /**
     * The definition levels of the current page, reused from page to page.
     */
    private byte[] levels = new byte[0];

    /**
     * A decoder for a column of {@code type}.
     *
     * @param type       the physical type
     * @param schema     the column's element, for the type length and the text annotation; may be null
     * @param definition the column's maximum definition level
     * @param repetition the column's maximum repetition level
     * @param tolerant   whether a page that holds fewer values than it declares is read best-effort, padded with
     *                   nulls, rather than CORRUPT
     */
    public Decoder(final ParquetType type, final SchemaElement schema, final int definition, final int repetition,
            final boolean tolerant) {
        this(type, schema, definition, repetition, tolerant, null);
    }

    /**
     * A decoder for a column of {@code type} whose dictionary may take at most {@code limit} bytes once decoded.
     *
     * @param type       the physical type
     * @param schema     the column's element, for the type length and the text annotation; may be null
     * @param definition the column's maximum definition level
     * @param repetition the column's maximum repetition level
     * @param tolerant   whether a page that holds fewer values than it declares is read best-effort, padded with
     *                   nulls, rather than CORRUPT
     * @param limit      the bytes a dictionary may take once decoded, or null for no limit
     */
    public Decoder(final ParquetType type, final SchemaElement schema, final int definition, final int repetition,
            final boolean tolerant, final Long limit) {
        this.limit = limit;
        this.type = type;
        this.schema = schema;
        this.definition = definition;
        this.repetition = repetition;
        this.widthOfDefinitions = RLE.width(definition);
        this.widthOfRepetitions = RLE.width(repetition);
        this.tolerant = tolerant;
    }

    /**
     * The 4-byte length of a V1 level section at {@code offset}, checked against the page.
     */
    private static int prefix(final String kind, final byte[] data, final int offset) {
        if (offset + 4 > data.length) {
            throw Malformed.corrupt("Corrupt page: no room for the " + kind + "-level length ("
                    + (data.length - offset) + " bytes left)");
        }
        final var length = (data[offset] & 0xFF) | (data[offset + 1] & 0xFF) << 8 | (data[offset + 2] & 0xFF) << 16
                | (data[offset + 3] & 0xFF) << 24;
        if (length < 0 || offset + 4L + length > data.length) {
            throw Malformed.corrupt("Corrupt page: " + kind + "-level length " + length + " exceeds the page ("
                    + (data.length - offset - 4) + " bytes left)");
        }
        return length;
    }

    /**
     * A V2 level section of {@code length} bytes at {@code offset}, checked against the page.
     */
    private static int within(final String kind, final int length, final byte[] data, final int offset) {
        if ((long) offset + length > data.length) {
            throw Malformed.corrupt("Corrupt V2 page: " + kind + "-level length " + length + " exceeds the page ("
                    + (data.length - offset) + " bytes left)");
        }
        return length;
    }

    /**
     * Rejects a declared value count that is absurd, before any buffer is sized from it.
     */
    private static void guard(final int count) {
        if (count < 0 || count > RLE.MAX_VALUES) {
            throw Malformed.corrupt("Implausible Parquet page value count: " + count);
        }
    }

    /**
     * {@code levels} cut to at most {@code count}.
     */
    private static int[] clamp(final int[] levels, final int count) {
        return levels != null && levels.length > count ? Arrays.copyOf(levels, count) : levels;
    }

    /**
     * Set the dictionary from a dictionary page of {@code count} PLAIN values.
     *
     * @param data  the page's bytes
     * @param count the number of values
     */
    public void dictionary(final byte[] data, final int count) {
        // A BYTE_ARRAY that is not text decodes each entry to an array of its own (its header, its slot in the list and
        // its bytes), so it is charged before any is made, since a page of empty entries is millions of arrays. Text
        // needs no charge: the text path holds its entries as offsets into the page.
        if (limit != null && type == ParquetType.BYTE_ARRAY && !Plain.text(schema)) {
            final var bytes = 24L * count + data.length - 4L * count;
            if (bytes > limit) {
                throw new Malformed(new ErrorDetails(Kind.LIMIT, "Parquet dictionary of " + count
                        + " entries exceeds maxPageBytes=" + limit + " once decoded; raise ParquetOptions.page"));
            }
        }
        dictionary = new Dictionary(type, schema, data, 0, data.length, count);
    }

    /**
     * Decode a page of any type: a dictionary page sets the dictionary and an index page is skipped, both holding no
     * values.
     *
     * @param header the page's header
     * @param data   the page's decompressed bytes
     * @return the page's values and levels
     */
    public Page decode(final PageHeader header, final byte[] data) {
        return switch (header.type()) {
            case DICTIONARY_PAGE -> {
                if (header.dictionary() == null) {
                    throw Malformed.corrupt("Dictionary page without its header");
                }
                guard(header.dictionary().values());
                dictionary(data, header.dictionary().values());
                yield new Page(List.of(), null, null, 0);
            }
            case DATA_PAGE, DATA_PAGE_V2 -> finish(body(header, data));
            case INDEX_PAGE -> new Page(List.of(), null, null, 0);
        };
    }

    /**
     * Parse a data page (V1 or V2) into its levels and its still-encoded values. A V1 page
     * holds each level section after a 4-byte length; a V2 page holds them unprefixed, their lengths in its header.
     *
     * @param header the page's header
     * @param data   the page's decompressed bytes
     * @return the page's body
     */
    public Body body(final PageHeader header, final byte[] data) {
        return switch (header.type()) {
            case DATA_PAGE -> first(header, data);
            case DATA_PAGE_V2 -> second(header, data);
            default -> throw Malformed.corrupt("parseBody on " + header.type());
        };
    }

    /**
     * Parse a data page (V1 or V2) as {@link #body} does, with its checks, but leave its levels encoded, as streams
     * held to the page's value count.
     *
     * @param header the page's header
     * @param data   the page's decompressed bytes
     * @return the opened page
     */
    public Open open(final PageHeader header, final byte[] data) {
        return switch (header.type()) {
            case DATA_PAGE -> {
                final var page = header.data();
                if (page == null) {
                    throw Malformed.corrupt("Data page without its header");
                }
                final var count = page.values();
                guard(count);
                require(page.encoding());
                RLE.require("repetition", widthOfRepetitions, page.repetitionEncoding());
                RLE.require("definition", widthOfDefinitions, page.definitionEncoding());
                var offset = 0;
                int[] repetitions = null;
                if (widthOfRepetitions > 0) {
                    final var length = prefix("repetition", data, offset);
                    offset += 4;
                    if (length > 0) {
                        repetitions = new int[]{offset, length, widthOfRepetitions};
                        offset += length;
                    }
                }
                int[] definitions = null;
                if (widthOfDefinitions > 0) {
                    final var length = prefix("definition", data, offset);
                    offset += 4;
                    if (length > 0) {
                        definitions = new int[]{offset, length, widthOfDefinitions};
                        offset += length;
                    }
                }
                yield new Open(data, offset, data.length - offset, page.encoding(), count, definitions, repetitions);
            }
            case DATA_PAGE_V2 -> {
                final var page = header.v2();
                if (page == null) {
                    throw Malformed.corrupt("V2 data page without its header");
                }
                final var count = page.values();
                guard(count);
                require(page.encoding());
                if (page.nulls() < 0 || page.nulls() > count || page.repetitionLength() < 0
                        || page.definitionLength() < 0 || page.nulls() > 0 && page.definitionLength() == 0) {
                    throw Malformed.corrupt("Corrupt V2 page: " + page.nulls() + " nulls of " + count
                            + " values, level lengths " + page.repetitionLength() + "/" + page.definitionLength());
                }
                var offset = 0;
                int[] repetitions = null;
                if (page.repetitionLength() > 0) {
                    final var length = within("repetition", page.repetitionLength(), data, offset);
                    // A zero width holds every level at 0, as no stream does.
                    repetitions = widthOfRepetitions > 0 ? new int[]{offset, length, widthOfRepetitions} : null;
                    offset += length;
                }
                int[] definitions = null;
                if (page.definitionLength() > 0) {
                    final var length = within("definition", page.definitionLength(), data, offset);
                    definitions = widthOfDefinitions > 0 ? new int[]{offset, length, widthOfDefinitions} : null;
                    offset += length;
                }
                yield new Open(data, offset, data.length - offset, page.encoding(), count, definitions, repetitions);
            }
            default -> throw Malformed.corrupt("open on " + header.type());
        };
    }

    /**
     * The chunk's dictionary, or null before its dictionary page.
     *
     * @return the dictionary
     */
    public Dictionary dictionary() {
        return dictionary;
    }

    /**
     * The body of a V1 page.
     */
    private Body first(final PageHeader header, final byte[] data) {
        final var page = header.data();
        if (page == null) {
            throw Malformed.corrupt("Data page without its header");
        }
        final var count = page.values();
        guard(count);
        require(page.encoding());
        // A level section this decoder cannot read must not be skipped: its bytes would be decoded as values.
        RLE.require("repetition", widthOfRepetitions, page.repetitionEncoding());
        RLE.require("definition", widthOfDefinitions, page.definitionEncoding());
        var offset = 0;
        int[] repetitions = null;
        if (widthOfRepetitions > 0) {
            final var length = prefix("repetition", data, offset);
            offset += 4;
            if (length > 0) {
                repetitions = repetitions(data, offset, length, count);
                offset += length;
            }
        }
        int[] definitions = null;
        // A value is present only when its definition level reaches the maximum.
        var present = count;
        if (widthOfDefinitions > 0) {
            final var length = prefix("definition", data, offset);
            offset += 4;
            if (length > 0) {
                definitions = definitions(data, offset, length, count);
                present = present(definitions);
                offset += length;
            }
        }
        // The hybrid decoder rounds up to whole groups, so trim the padding.
        return new Body(definitions, clamp(repetitions, count), data, offset, data.length - offset, present,
                page.encoding(), count);
    }

    /**
     * The body of a V2 page.
     */
    private Body second(final PageHeader header, final byte[] data) {
        final var page = header.v2();
        if (page == null) {
            throw Malformed.corrupt("V2 data page without its header");
        }
        final var count = page.values();
        guard(count);
        require(page.encoding());
        // A negative null count would inflate the present count into a huge buffer; nulls with no definition levels
        // cannot be placed, and the typed paths would read their slots as zeros.
        if (page.nulls() < 0 || page.nulls() > count || page.repetitionLength() < 0 || page.definitionLength() < 0
                || page.nulls() > 0 && page.definitionLength() == 0) {
            throw Malformed.corrupt("Corrupt V2 page: " + page.nulls() + " nulls of " + count
                    + " values, level lengths " + page.repetitionLength() + "/" + page.definitionLength());
        }
        var offset = 0;
        int[] repetitions = null;
        if (page.repetitionLength() > 0) {
            final var length = within("repetition", page.repetitionLength(), data, offset);
            repetitions = widthOfRepetitions > 0
                    ? repetitions(data, offset, length, count)
                    : new int[count];
            offset += length;
        }
        int[] definitions = null;
        // Counted from the levels, as in V1, so the value count agrees with the levels the reader scatters by.
        var present = count - page.nulls();
        if (page.definitionLength() > 0) {
            final var length = within("definition", page.definitionLength(), data, offset);
            definitions = widthOfDefinitions > 0
                    ? definitions(data, offset, length, count)
                    : new int[count];
            present = present(definitions);
            offset += length;
        }
        return new Body(definitions, clamp(repetitions, count), data, offset, data.length - offset, present,
                page.encoding(), count);
    }

    /**
     * At most {@code count} repetition levels of the section, as the definition levels are decoded: bytes after the
     * last level are ignored.
     */
    private int[] repetitions(final byte[] data, final int offset, final int length, final int count) {
        if (widthOfRepetitions > 8) {
            return clamp(RLE.decode(data, offset, length, widthOfRepetitions, count), count);
        }
        final var into = new byte[count];
        final var decoded = RLE.levels(data, offset, length, widthOfRepetitions, count, into, repetition);
        final var out = new int[decoded.decoded()];
        for (var i = 0; i < out.length; i++) {
            out[i] = into[i];
        }
        return out;
    }

    /**
     * At most {@code count} definition levels of the section, through the reused buffer when they fit a byte.
     */
    private int[] definitions(final byte[] data, final int offset, final int length, final int count) {
        if (widthOfDefinitions > 8) {
            return clamp(RLE.decode(data, offset, length, widthOfDefinitions, count), count);
        }
        if (levels.length < count) {
            levels = new byte[count];
        }
        final var decoded = RLE.levels(data, offset, length, widthOfDefinitions, count, levels, definition);
        final var out = new int[decoded.decoded()];
        for (var i = 0; i < out.length; i++) {
            out[i] = levels[i];
        }
        return out;
    }

    /**
     * How many of {@code definitions} reach the maximum level.
     */
    private int present(final int[] definitions) {
        var present = 0;
        for (final var level : definitions) {
            if (level == definition) {
                present++;
            }
        }
        return present;
    }

    /**
     * Rejects a value encoding the format defines only for other physical types: decoding it would give values of the
     * wrong type, such as DELTA_BINARY_PACKED integers in a string column.
     */
    private void require(final Encoding encoding) {
        final var valid = switch (encoding) {
            case RLE -> type == ParquetType.BOOLEAN;
            case DELTA_BINARY_PACKED -> type == ParquetType.INT32 || type == ParquetType.INT64;
            case DELTA_LENGTH_BYTE_ARRAY -> type == ParquetType.BYTE_ARRAY;
            case DELTA_BYTE_ARRAY -> type == ParquetType.BYTE_ARRAY || type == ParquetType.FIXED_LEN_BYTE_ARRAY;
            default -> true;
        };
        if (!valid) {
            throw Malformed.corrupt("Parquet " + type.name() + " page encoded as " + encoding.name());
        }
    }

    /**
     * The boxed values of a parsed page, with nulls in place, padded to the count when tolerant.
     */
    private Page finish(final Body body) {
        final var values = reconstruct(
                decode(body.data(), body.offset(), body.length(), body.present(), body.encoding()),
                body.definitions());
        if (tolerant) {
            while (values.size() < body.values()) {
                values.add(null);
            }
        }
        return new Page(values, body.definitions(), body.repetitions(), body.values());
    }

    /**
     * The values with a null inserted wherever the definition level is below the maximum. Levels that claim more
     * present values than were decoded are CORRUPT.
     *
     * @param present     the decoded values
     * @param definitions the definition levels, or null when every slot is present
     * @return the values with nulls in place, a new mutable list
     */
    public List<Object> reconstruct(final List<Object> present, final int[] definitions) {
        if (definitions == null) {
            return new ArrayList<>(present);
        }
        final var values = new ArrayList<Object>(definitions.length);
        var index = 0;
        for (final var level : definitions) {
            if (level == definition) {
                if (index >= present.size()) {
                    throw Malformed.corrupt("Corrupt page: definition levels claim more present values (> " + index
                            + ") than the " + present.size() + " decoded");
                }
                values.add(present.get(index++));
            } else {
                values.add(null);
            }
        }
        return values;
    }

    /**
     * Decode {@code count} values in {@code encoding}, boxed as {@link Plain#decode} boxes them. A dictionary encoding
     * uses the dictionary; PLAIN_DICTIONARY with none is CORRUPT.
     *
     * @param data     the buffer
     * @param offset   the first byte of the values
     * @param length   the number of bytes of values
     * @param count    the number of values
     * @param encoding the values' encoding
     * @return the values
     */
    public List<Object> decode(final byte[] data, final int offset, final int length, final int count,
            final Encoding encoding) {
        final var indexed = encoding == Encoding.PLAIN_DICTIONARY || encoding == Encoding.RLE_DICTIONARY;
        if (indexed && dictionary != null) {
            return dictionary.decode(data, offset, length, count);
        }
        if (encoding == Encoding.PLAIN_DICTIONARY) {
            throw Malformed.corrupt("Dictionary encoding without dictionary page");
        }
        return switch (encoding) {
            case PLAIN -> Plain.decode(type, schema, tolerant, data, offset, length, count);
            // RLE_DICTIONARY before any dictionary page: every index is out of bounds.
            case RLE_DICTIONARY -> new Dictionary(type, schema, data, 0, 0, 0).decode(data, offset, length, count);
            case RLE -> {
                final var values = new ArrayList<Object>();
                for (final var value : RLE.booleans(data, offset, length, count)) {
                    values.add(value);
                }
                yield values;
            }
            case DELTA_BINARY_PACKED -> {
                final var values = new ArrayList<Object>();
                for (final var value : Delta.decode(data, offset, length, count, type == ParquetType.INT32 ? 32 : 64)) {
                    values.add(type == ParquetType.INT32 ? (Object) (int) value : (Object) value);
                }
                yield values;
            }
            case DELTA_BYTE_ARRAY -> text(DeltaBytes.decode(data, offset, length, count, PAGE));
            case DELTA_LENGTH_BYTE_ARRAY -> text(DeltaLengths.decode(data, offset, length, count));
            case BYTE_STREAM_SPLIT -> Split.decode(type, schema, data, offset, length, count);
            // BIT_PACKED (levels only) and anything newer: reading them as PLAIN would fabricate values.
            default -> throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED,
                    "Parquet value encoding " + encoding.name() + " is not supported"));
        };
    }

    /**
     * Each of {@code values} as the column's text or bytes.
     */
    private List<Object> text(final List<byte[]> values) {
        final var out = new ArrayList<Object>(values.size());
        for (final var value : values) {
            out.add(Plain.value(value, schema));
        }
        return out;
    }

    /**
     * Decode {@code count} values of a numeric or boolean column into the primitive buffer {@code out} from
     * {@code start}, with no boxing. {@code out} is an {@code int[]} for INT32,
     * {@code long[]} for INT64, {@code float[]} for FLOAT, {@code double[]} for DOUBLE and {@code byte[]} (0 or 1 a
     * value) for BOOLEAN. PLAIN, the dictionary encodings, DELTA_BINARY_PACKED (for integers) and
     * BYTE_STREAM_SPLIT are decoded, and RLE for booleans; for any other encoding nothing is written and the caller
     * takes the boxed path.
     *
     * @param data     the buffer
     * @param offset   the first byte of the values
     * @param length   the number of bytes of values
     * @param count    the number of values
     * @param encoding the values' encoding
     * @param out      the buffer the values are written to
     * @param start    the index in {@code out} of the first value
     * @return false when the encoding has no typed decode here
     */
    public boolean typed(final byte[] data, final int offset, final int length, final int count,
            final Encoding encoding, final Object out, final int start) {
        if (type == ParquetType.BOOLEAN) {
            switch (encoding) {
                case PLAIN -> Plain.booleans(data, offset, length, count, (byte[]) out, start);
                case RLE -> RLE.booleans(data, offset, length, count, (byte[]) out, start);
                default -> {
                    return false;
                }
            }
            return true;
        }
        switch (encoding) {
            case PLAIN_DICTIONARY, RLE_DICTIONARY -> {
                if (dictionary == null) {
                    throw Malformed.corrupt("Dictionary encoding without dictionary page");
                }
                switch (type) {
                    case INT32 -> dictionary.ints(data, offset, length, count, (int[]) out, start);
                    case INT64 -> dictionary.longs(data, offset, length, count, (long[]) out, start);
                    case FLOAT -> dictionary.floats(data, offset, length, count, (float[]) out, start);
                    case DOUBLE -> dictionary.doubles(data, offset, length, count, (double[]) out, start);
                    default -> {
                        return false;
                    }
                }
            }
            case DELTA_BINARY_PACKED -> {
                switch (type) {
                    case INT32 -> Delta.ints(data, offset, length, count, (int[]) out, start);
                    case INT64 -> Delta.longs(data, offset, length, count, (long[]) out, start, 64);
                    default -> {
                        return false;
                    }
                }
            }
            case PLAIN -> {
                switch (type) {
                    case INT32 -> Plain.ints(data, offset, length, count, (int[]) out, start);
                    case INT64 -> Plain.longs(data, offset, length, count, (long[]) out, start);
                    case FLOAT -> Plain.floats(data, offset, length, count, (float[]) out, start);
                    case DOUBLE -> Plain.doubles(data, offset, length, count, (double[]) out, start);
                    default -> {
                        return false;
                    }
                }
            }
            case BYTE_STREAM_SPLIT -> {
                switch (type) {
                    case INT32 -> Split.ints(data, offset, length, count, (int[]) out, start);
                    case INT64 -> Split.longs(data, offset, length, count, (long[]) out, start);
                    case FLOAT -> Split.floats(data, offset, length, count, (float[]) out, start);
                    case DOUBLE -> Split.doubles(data, offset, length, count, (double[]) out, start);
                    default -> {
                        return false;
                    }
                }
            }
            default -> {
                return false;
            }
        }
        return true;
    }

    /**
     * A data page parsed into its levels and its still-encoded values.
     *
     * @param definitions the definition levels, or null when the page has none
     * @param repetitions the repetition levels, or null when the page has none
     * @param data        the buffer holding the values
     * @param offset      the first byte of the values
     * @param length      the number of bytes of values
     * @param present     the number of values stored (the slots whose definition level is the maximum)
     * @param encoding    the values' encoding
     * @param values      the number of slots, nulls included
     */
    public record Body(int[] definitions, int[] repetitions, byte[] data, int offset, int length, int present,
            Encoding encoding, int values) {
    }

    /**
     * A data page parsed as {@link Body} is, its levels left encoded, to be read a window at a time. Each call of
     * {@link #definitions} or {@link #repetitions} starts a new stream at the section's first level.
     *
     * @param data       the buffer holding the page
     * @param offset     the first byte of the values
     * @param length     the number of bytes of values
     * @param encoding   the values' encoding
     * @param values     the number of slots, nulls included
     * @param definition the definition levels' section, its offset, length and bit width, or null when every value
     *                   is present
     * @param repetition the repetition levels' section, or null when every one is 0
     */
    public record Open(byte[] data, int offset, int length, Encoding encoding, int values, int[] definition,
            int[] repetition) {

        /**
         * The definition levels, as a stream held to the page's value count and one group of slack.
         *
         * @return the stream, or null when the page has none
         */
        public Runs definitions() {
            return stream(definition);
        }

        /**
         * The repetition levels, as a stream held as {@link #definitions} is.
         *
         * @return the stream, or null when the page has none
         */
        public Runs repetitions() {
            return stream(repetition);
        }

        private Runs stream(final int[] section) {
            return section == null ? null
                    : new Runs(data, section[0], section[1], section[2], Math.min(values, RLE.MAX_VALUES) + 8L);
        }
    }

    /**
     * A decoded page.
     *
     * @param values      the values, null for a slot below the maximum definition level
     * @param definitions the definition levels, or null
     * @param repetitions the repetition levels, or null
     * @param count       the page's declared number of values
     */
    public record Page(List<Object> values, int[] definitions, int[] repetitions, int count) {
    }
}
