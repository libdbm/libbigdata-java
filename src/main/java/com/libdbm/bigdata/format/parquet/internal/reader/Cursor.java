package com.libdbm.bigdata.format.parquet.internal.reader;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.internal.encoding.Decoder;
import com.libdbm.bigdata.format.parquet.internal.encoding.Dictionary;
import com.libdbm.bigdata.format.parquet.internal.encoding.Plain;
import com.libdbm.bigdata.format.parquet.internal.reader.Columns.Strings;
import com.libdbm.bigdata.format.parquet.internal.reader.Columns.Text;
import com.libdbm.bigdata.format.parquet.internal.schema.Converter;
import com.libdbm.bigdata.format.parquet.internal.schema.Levels;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.Encoding;
import com.libdbm.bigdata.format.parquet.internal.thrift.PageType;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.Repetition;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.storage.Input;

import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * A page-bounded reader of one column chunk. It decodes pages on
 * demand and hands out row ranges as columns, holding only the values not yet taken (about one page and the pending
 * batch), so a batch read never holds a whole row group. It takes the same three paths as {@link Columns}: numeric
 * and boolean values into a primitive buffer, UTF-8 text as bytes, and anything else boxed; and gives each value its
 * logical form as {@link Columns} does. A repeated column keeps its levels and hands out complete records, each a
 * list. Every failure is {@link Malformed}.
 */
public final class Cursor {

    /**
     * The smallest window a batched read decodes, so a small batch does not cost a call per few rows.
     */
    private static final int LEAST = 1024;

    private final Columns owner;
    private final Pages pages;
    private final Decoder decoder;
    /**
     * Whether the column decodes into {@link #buffer}, with a null flag per value in {@link #nulls}.
     */
    private final boolean typed;
    /**
     * Set for a flat UTF-8 column outside tolerant mode: its pending values are appended to {@link #strings}.
     */
    private final Text text;
    private final Strings strings;

    /**
     * A flat fixed-length column's values end to end, when it reads as BINARY or UUID; null otherwise.
     */
    private final Fixed fixed;
    private final List<Object> values = new ArrayList<>();
    /**
     * Whether the column is repeated: its values are held with their levels and taken a record at a time.
     */
    private final boolean nested;
    private final Ints repetitions = new Ints();
    private final Ints definitions = new Ints();
    /**
     * The position in {@link #values} of each pending record's first value.
     */
    private final Ints records = new Ints();
    // The rows of the group a page index keeps, and those of the pages read, or both null for every row; the pieces
    // decoded and trimmed, their rows, and where the next decoded row falls in read and kept.
    private final Ranges kept;
    private final Ranges read;
    private final List<Column> pieces = new ArrayList<>();
    private boolean exhausted;
    private Object buffer;
    private byte[] nulls = new byte[0];
    private int end;
    /**
     * The values appended to {@link #buffer} so far.
     */
    private long appended;
    /**
     * The dictionary page, kept until a page falls back to the boxed decode, which needs it decoded as strings.
     */
    private Pages.Page dictionary;
    /**
     * The flat data page being read a window at a time, until its rows are read.
     */
    private Window open;
    /**
     * A window's definition levels and dictionary indices.
     */
    private int[] levels = new int[0];
    private int[] codes = new int[0];
    /**
     * The first pending value, in {@link #buffer}, {@link #strings} or {@link #values}.
     */
    private int start;
    private int buffered;
    private int span;
    private long offset;
    private int range;
    private long decoded;

    Cursor(final Columns owner) {
        this(owner, null, null);
    }

    /**
     * A cursor yielding only the rows of the group in {@code kept}, its chunk's pages read being those whose rows are
     * {@code read}; both null for every row.
     */
    Cursor(final Columns owner, final Ranges kept, final Ranges read) {
        this.kept = kept;
        this.read = read;
        owner.annotated();
        this.owner = owner;
        this.pages = owner.pages();
        this.decoder = owner.decoder(owner.options.tolerate());
        final var element = owner.element;
        this.nested = owner.repetition > 0;
        this.typed = !nested && Converter.unsigned(element) == null && owner.kind(element.type());
        this.buffer = typed ? owner.allocate(0) : null;
        final var textual = !nested && element.type() == ParquetType.BYTE_ARRAY && Plain.text(element)
                && !owner.options.tolerate();
        this.text = textual ? new Text(owner.definition) : null;
        this.strings = textual ? new Strings(owner.definition > 0) : null;
        final var logical = Converter.type(element);
        final var sized = !nested && element.type() == ParquetType.FIXED_LEN_BYTE_ARRAY && element.length() != null
                && element.length() > 0 && (logical == DataType.BINARY || logical == DataType.UUID)
                && !owner.options.tolerate();
        this.fixed = sized ? new Fixed(logical, element.length(), owner.definition) : null;
    }

    /**
     * A cursor over the column chunk {@code metadata} describes, in {@code input}. A repeated column hands out only
     * complete records, each a list, as {@link Columns#read} assembles them.
     *
     * @param input    the file
     * @param metadata the chunk's metadata
     * @param element  the column's schema element
     * @param levels   the column's maximum levels
     * @param name     the column's name
     * @param options  how pages are read
     * @return the cursor, before its first page
     */
    public static Cursor of(final Input input, final ColumnMetaData metadata, final SchemaElement element,
            final Levels levels, final String name, final ParquetOptions options) {
        return new Cursor(new Columns(input, metadata, element, levels, name, options, new Budget(options.page())));
    }

    /**
     * Gives back the chunk's buffer, when it was read whole and its pages are not all read: {@link Pages#close}.
     */
    void close() {
        pages.close();
    }

    /**
     * The column's name.
     *
     * @return the name
     */
    public String name() {
        return owner.name;
    }

    /**
     * The values the chunk's metadata declares.
     *
     * @return the count
     */
    public long declared() {
        return owner.declared();
    }

    /**
     * Whether the column is flat, one value a row, so its declared values are its rows.
     *
     * @return whether it is flat
     */
    public boolean flat() {
        return !nested;
    }

    /**
     * Decodes the next window of the open page, about {@code want} rows of it, or the next page, or marks the chunk
     * exhausted.
     */
    private void pull(final int want) {
        if (open != null) {
            window(open, want);
            return;
        }
        if (exhausted) {
            return;
        }
        final var page = pages.next();
        if (page == null) {
            exhausted = true;
            return;
        }
        owner.count(page.header());
        final var type = page.header().type();
        final var data = type == PageType.DATA_PAGE || type == PageType.DATA_PAGE_V2;
        if (data && (typed || text != null)) {
            final var opened = open(page);
            if (opened != null) {
                open = opened;
                window(opened, want);
                return;
            }
        }
        if (typed && data) {
            typed(page);
            return;
        }
        if (text != null) {
            text(page);
            return;
        }
        if (fixed != null && data) {
            if (start > 0 && start * 2 >= fixed.rows()) {
                fixed.drop(start);
                start = 0;
            }
            fixed.page(decoder, page);
            return;
        }
        final var decoded = decoder.decode(page.header(), page.data());
        if (type == PageType.DICTIONARY_PAGE) {
            return;
        }
        if (!nested && start > 0 && start * 2 >= values.size()) {
            values.subList(0, start).clear();
            start = 0;
        }
        final var base = values.size();
        values.addAll(decoded.values());
        if (nested) {
            final var count = decoded.values().size();
            final var levels = decoded.repetitions();
            final var length = levels == null ? count : levels.length;
            for (var i = 0; i < length; i++) {
                if (levels == null || levels[i] == 0) {
                    records.add(base + i);
                }
            }
            repetitions.add(levels, count, 0);
            definitions.add(decoded.definitions(), count, owner.definition);
        }
    }

    /**
     * The rows that can be taken now: every pending value of a flat column; the complete records of a repeated one,
     * the last record started staying pending until the next starts or the chunk ends.
     *
     * @return the number of rows ready
     */
    public int ready() {
        return kept == null ? rows() : buffered;
    }

    /**
     * The rows decoded and not yet taken, before any trimming to {@link #kept}.
     */
    private int rows() {
        if (typed) {
            return end - start;
        }
        if (strings != null) {
            return strings.rows() - start;
        }
        if (fixed != null) {
            return fixed.rows() - start;
        }
        if (!nested) {
            return values.size() - start;
        }
        if (exhausted) {
            return records.size();
        }
        return records.size() == 0 ? 0 : records.size() - 1;
    }

    /**
     * Decodes pages until {@code target} rows are ready or the chunk is exhausted.
     *
     * @param target the rows wanted
     */
    public void fill(final int target) {
        if (kept == null) {
            decode(target);
            return;
        }
        // Each piece decoded, its rows outside the kept ones dropped.
        while (buffered < target) {
            decode(Math.max(target - buffered, LEAST));
            final var count = rows();
            if (count == 0) {
                if (decoded != read.count()) {
                    throw Malformed.corrupt("Parquet column " + owner.name + " pages hold " + decoded
                            + " rows, not the " + read.count() + " its offset index places in them");
                }
                return;
            }
            decoded += count;
            final var piece = next(count);
            final var keep = trim(count);
            if (keep.length > 0) {
                pieces.add(keep.length == count ? piece : piece.filter(keep));
                buffered += keep.length;
            }
        }
    }

    /**
     * Decodes pages until {@code target} rows are decoded or the chunk is exhausted.
     */
    private void decode(final int target) {
        while (rows() < target && (open != null || !exhausted)) {
            pull(target - rows());
        }
    }

    /**
     * Of the next {@code count} rows decoded, the indices of those {@link #kept}: each row's place in the group is
     * found through {@link #read}, the rows of the pages decoded, in order.
     */
    private int[] trim(final int count) {
        final var out = new int[count];
        var n = 0;
        final var starts = read.starts();
        final var ends = read.ends();
        final var from = kept.starts();
        final var to = kept.ends();
        for (var i = 0; i < count; i++) {
            while (span < starts.length && offset >= ends[span] - starts[span]) {
                offset -= ends[span] - starts[span];
                span++;
            }
            if (span == starts.length) {
                throw Malformed.corrupt("Parquet column " + owner.name + " pages hold more rows than its offset index"
                        + " places in them");
            }
            final var row = starts[span] + offset++;
            while (range < from.length && to[range] <= row) {
                range++;
            }
            if (range < from.length && from[range] <= row) {
                out[n++] = i;
            }
        }
        return Arrays.copyOf(out, n);
    }

    /**
     * {@code page} opened to be read a window at a time ({@link #window}), or null for a page decoded whole: an
     * encoding other than PLAIN or a dictionary, a boolean, or a page the text path reads whole.
     */
    private Window open(final Pages.Page page) {
        final var body = decoder.open(page.header(), page.data());
        if (text != null) {
            return text.open(body);
        }
        final var type = owner.element.type();
        if (type == ParquetType.BOOLEAN) {
            return null;
        }
        final var encoding = body.encoding();
        if (encoding == Encoding.PLAIN_DICTIONARY || encoding == Encoding.RLE_DICTIONARY) {
            if (decoder.dictionary() == null) {
                return null;
            }
            return new Window(body, Dictionary.stream(body.data(), body.offset(), body.length()));
        }
        return encoding == Encoding.PLAIN ? new Window(body, null) : null;
    }

    /**
     * Decodes the next window of {@code page}: {@code want} rows, at least {@link #LEAST}.
     */
    private void window(final Window page, final int want) {
        final var size = (int) Math.min(page.left, Math.max(want, LEAST));
        var count = size;
        var present = size;
        int[] defined = null;
        final var stream = page.levels;
        if (stream != null) {
            if (levels.length < size) {
                levels = new int[size];
            }
            count = stream.read(levels, 0, size);
            // Levels that end early end the page.
            if (count < size) {
                page.left = count;
            }
            present = 0;
            for (var i = 0; i < count; i++) {
                if (levels[i] == owner.definition) {
                    present++;
                }
            }
            defined = levels;
        }
        page.left -= count;
        if (page.left == 0) {
            open = null;
        }
        if (typed) {
            typed(page, defined, count, present);
            return;
        }
        if (start > 0 && start * 2 >= strings.rows()) {
            strings.drop(start);
            start = 0;
        }
        text.window(page, defined, count, present, strings);
    }

    /**
     * Appends a window of {@code count} values, {@code present} of them not NULL, of {@code page} to the buffer.
     */
    private void typed(final Window page, final int[] defined, final int count, final int present) {
        reserve(count);
        final var direct = defined == null || present == count;
        final var out = direct ? buffer : owner.allocate(present);
        final var at = direct ? end : 0;
        if (page.indices != null) {
            if (codes.length < present) {
                codes = new int[present];
            }
            final var read = page.indices.read(codes, 0, present);
            if (read < present) {
                throw Malformed.corrupt("Dictionary index run shorter than declared: " + read + " < " + present);
            }
            decoder.dictionary().lookup(codes, present, out, at);
        } else {
            final var body = page.page;
            final var offset = Math.min(page.offset, body.length());
            decoder.typed(body.data(), body.offset() + offset, body.length() - offset, present, Encoding.PLAIN, out,
                    at);
            page.offset += present * (owner.element.type() == ParquetType.INT64
                    || owner.element.type() == ParquetType.DOUBLE ? 8 : 4);
        }
        if (direct) {
            Arrays.fill(nulls, end, end + count, (byte) 0);
        } else {
            var next = 0;
            for (var i = 0; i < count; i++) {
                if (defined[i] == owner.definition) {
                    System.arraycopy(out, next++, buffer, end + i, 1);
                    nulls[end + i] = 0;
                } else {
                    nulls[end + i] = 1;
                }
            }
        }
        end += count;
    }

    /**
     * Exactly {@code rows} rows: the column's remaining values first, then nulls for any shortfall. The row-group
     * cursor's tolerant tail uses it, so a column whose chunk is intact keeps its values when a sibling's chunk is
     * truncated, as the eager reader pads each column to its own length.
     *
     * @param rows the rows to take
     * @return the column of {@code rows} rows
     */
    public Column pad(final int rows) {
        final var real = rows();
        if (real >= rows) {
            return next(rows);
        }
        if (real == 0) {
            return nulls(rows);
        }
        return Malformed.unwrap(Column.concat(List.of(next(real), nulls(rows - real))));
    }

    /**
     * The next {@code rows} rows, at most {@link #ready}, as a column, dropping them from the cursor.
     *
     * @param rows the rows to take
     * @return the column of {@code rows} rows
     */
    public Column take(final int rows) {
        if (kept == null) {
            return next(rows);
        }
        final var taken = new ArrayList<Column>();
        var left = rows;
        while (left > 0) {
            final var piece = pieces.getFirst();
            if (piece.size() <= left) {
                taken.add(pieces.removeFirst());
                left -= piece.size();
            } else {
                taken.add(piece.slice(0, left));
                pieces.set(0, piece.slice(left));
                left = 0;
            }
        }
        buffered -= rows;
        return taken.size() == 1 ? taken.getFirst() : Malformed.unwrap(Column.concat(taken));
    }

    /**
     * The next {@code rows} rows decoded, untrimmed.
     */
    private Column next(final int rows) {
        if (typed) {
            return slice(rows);
        }
        if (strings != null) {
            final var column = strings.slice(start, rows, owner.name, owner.access);
            start += rows;
            return column;
        }
        if (fixed != null) {
            final var column = fixed.slice(start, rows, owner.name, owner.access, owner.definition > 0);
            start += rows;
            return column;
        }
        if (!nested) {
            final var slice = new ArrayList<>(values.subList(start, start + rows));
            start += rows;
            return flat(slice);
        }
        final var limit = rows < records.size() ? records.get(rows) : values.size();
        if (limit > values.size()) {
            throw Malformed.corrupt("Parquet levels run past the " + values.size() + " values (corrupt levels)");
        }
        final var slice = new ArrayList<>(values.subList(0, limit));
        values.subList(0, limit).clear();
        final var levels = repetitions.take(limit);
        final var defined = definitions.take(limit);
        records.take(rows);
        records.lower(limit);
        final var optional = owner.element.repetition() == Repetition.OPTIONAL;
        final var assembled = Columns.assemble(Columns.widen(slice), levels, defined, owner.definition, optional);
        return Malformed.unwrap(ListColumn.of(owner.name, Converter.type(owner.element), assembled, true));
    }

    /**
     * A column of {@code rows} nulls of the column's type, padding a truncated tolerant chunk to the row group's
     * declared row count as the eager reader does. It is nullable however the column was declared.
     */
    private Column nulls(final int rows) {
        final List<Object> padding = new ArrayList<>(Collections.nCopies(rows, null));
        if (nested) {
            return Malformed.unwrap(ListColumn.of(owner.name, Converter.type(owner.element), padding, true));
        }
        if (Converter.type(owner.element) == DataType.STRING) {
            return owner.text(padding, true);
        }
        return owner.finish(padding, true);
    }

    /**
     * Boxed values as a column in their logical form.
     */
    private Column flat(final List<Object> slice) {
        final var nullable = owner.definition > 0 || slice.contains(null);
        if (Converter.type(owner.element) == DataType.STRING) {
            return owner.text(slice, nullable);
        }
        return owner.finish(slice, nullable);
    }

    /**
     * Decodes a data page of a typed column onto the end of {@link #buffer}. An encoding the typed decode does not
     * support goes through the boxed decode instead, the fallback {@link Columns} makes per column.
     */
    private void typed(final Pages.Page page) {
        final var body = decoder.body(page.header(), page.data());
        final var levels = body.definitions();
        final var count = levels == null ? body.values() : levels.length;
        reserve(count);
        if (levels == null || body.present() == count) {
            if (decoder.typed(body.data(), body.offset(), body.length(), body.present(), body.encoding(), buffer,
                    end)) {
                Arrays.fill(nulls, end, end + count, (byte) 0);
                end += count;
                return;
            }
        } else {
            final var temp = owner.allocate(body.present());
            if (decoder.typed(body.data(), body.offset(), body.length(), body.present(), body.encoding(), temp, 0)) {
                var present = 0;
                for (var i = 0; i < count; i++) {
                    if (levels[i] == owner.definition) {
                        System.arraycopy(temp, present++, buffer, end + i, 1);
                        nulls[end + i] = 0;
                    } else {
                        nulls[end + i] = 1;
                    }
                }
                end += count;
                return;
            }
        }
        final var boxed = decoder.decode(page.header(), page.data()).values();
        reserve(boxed.size());
        for (var i = 0; i < boxed.size(); i++) {
            final var value = boxed.get(i);
            nulls[end + i] = (byte) (value == null ? 1 : 0);
            if (value != null) {
                set(end + i, value);
            }
        }
        end += boxed.size();
    }

    /**
     * Stores the boxed {@code value} at {@code index} of the buffer.
     */
    private void set(final int index, final Object value) {
        switch (buffer) {
            case byte[] bytes when value instanceof Boolean flag -> bytes[index] = (byte) (flag ? 1 : 0);
            case int[] ints when value instanceof Number number -> ints[index] = number.intValue();
            case long[] longs when value instanceof Number number -> longs[index] = number.longValue();
            case float[] floats when value instanceof Number number -> floats[index] = number.floatValue();
            case double[] doubles when value instanceof Number number -> doubles[index] = number.doubleValue();
            default -> throw owner.mismatch(value, Converter.type(owner.element));
        }
    }

    /**
     * Appends a page of a UTF-8 column to {@link #strings} as bytes, or through the boxed decode it leaves to it.
     */
    private void text(final Pages.Page page) {
        final var header = page.header();
        if (header.type() == PageType.DICTIONARY_PAGE) {
            dictionary = page;
            try {
                text.dictionary(header, page.data());
            } catch (final Columns.Fallback fallback) {
                // Its pages take the boxed decode.
            }
            return;
        }
        if (header.type() != PageType.DATA_PAGE && header.type() != PageType.DATA_PAGE_V2) {
            return;
        }
        if (start > 0 && start * 2 >= strings.rows()) {
            strings.drop(start);
            start = 0;
        }
        try {
            text.page(decoder.body(header, page.data()), strings);
        } catch (final Columns.Fallback fallback) {
            if (dictionary != null) {
                decoder.decode(dictionary.header(), dictionary.data());
                dictionary = null;
            }
            try {
                for (final var value : decoder.decode(header, page.data()).values()) {
                    if (value == null) {
                        strings.none();
                    } else {
                        strings.text((String) value);
                    }
                }
            } catch (final Columns.Fallback overflow) {
                // The boxed decode has no further fallback: the column outgrew what a string column holds, which is
                // UNSUPPORTED.
                throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "string column past 2 GiB"));
            }
        }
    }

    /**
     * Makes room for {@code count} more values after {@link #end}: first by moving the pending ones to the front, else
     * by doubling, but past the values the chunk declares are left only as far as the values in hand, so a hostile
     * count never allocates up front and a chunk read whole ends in a buffer of its size.
     */
    private void reserve(final int count) {
        appended += count;
        final var length = Array.getLength(buffer);
        if ((long) end + count <= length) {
            return;
        }
        final var pending = end - start;
        if ((long) pending + count <= length) {
            System.arraycopy(buffer, start, buffer, 0, pending);
            System.arraycopy(nulls, start, nulls, 0, pending);
        } else {
            final var needed = (long) pending + count;
            final var size = Math.max(needed, Math.min(needed * 2, needed + owner.declared() - appended));
            if (size > Columns.LONGEST) {
                throw new Malformed(new ErrorDetails(Kind.LIMIT, "Parquet column \"" + owner.name + "\" holds "
                        + size + " values, more than a column can hold"));
            }
            final var grown = owner.allocate((int) size);
            final var flags = new byte[(int) size];
            System.arraycopy(buffer, start, grown, 0, pending);
            System.arraycopy(nulls, start, flags, 0, pending);
            buffer = grown;
            nulls = flags;
        }
        start = 0;
        end = pending;
    }

    /**
     * The next {@code rows} typed values as a column in its logical form.
     */
    private Column slice(final int rows) {
        // Every value the buffer holds is handed over as it is, as a chunk read whole is.
        final var whole = start == 0 && rows == end && rows == Array.getLength(buffer);
        final var out = whole ? buffer : owner.allocate(rows);
        if (whole) {
            buffer = owner.allocate(0);
        } else {
            System.arraycopy(buffer, start, out, 0, rows);
        }
        byte[] bitmap = owner.definition > 0 ? new byte[(rows + 7) >> 3] : null;
        for (var i = 0; i < rows; i++) {
            if (nulls[start + i] != 0) {
                if (bitmap == null) {
                    bitmap = new byte[(rows + 7) >> 3];
                }
                bitmap[i >> 3] |= (byte) (1 << (i & 7));
            }
        }
        start += rows;
        return owner.finish(owner.column(out, rows, bitmap));
    }
}
