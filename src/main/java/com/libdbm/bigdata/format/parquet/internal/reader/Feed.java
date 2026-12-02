package com.libdbm.bigdata.format.parquet.internal.reader;

import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.encoding.Decoder;
import com.libdbm.bigdata.format.parquet.internal.encoding.Dictionary;
import com.libdbm.bigdata.format.parquet.internal.schema.Converter;
import com.libdbm.bigdata.format.parquet.internal.thrift.Encoding;
import com.libdbm.bigdata.format.parquet.internal.thrift.PageType;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * A nested leaf read for windowed record assembly, over a column cursor that keeps levels. {@link #pull} appends the
 * next window of its values, in their logical form, and levels to the leaf {@link Dremel} takes records from, and
 * {@link #drop} releases what it took, so a row group's leaf is never held whole. A data page's levels and dictionary
 * indices are read a window at a time; another encoding's present values are decoded once, counted from the levels
 * without keeping them, so they are bounded by the page's bytes rather than the count it declares. Every failure is
 * {@link Malformed}.
 */
final class Feed {

    /**
     * The smallest window a pull decodes.
     */
    private static final int LEAST = 1024;

    private final Columns owner;
    private final Pages pages;
    private final Decoder decoder;
    /**
     * The values and levels pulled and not yet dropped.
     */
    private final List<Object> values = new ArrayList<>();
    private final Ints repetitions = new Ints();
    private final Ints definitions = new Ints();
    private boolean exhausted;
    private Window open;
    /**
     * The records the leaf holds the start of.
     */
    private int starts;

    /**
     * The values pulled so far, held to the chunk's declared count.
     */
    private long pulled;

    /**
     * A window's levels and dictionary indices.
     */
    private int[] defined = new int[0];
    private int[] nesting = new int[0];
    private int[] codes = new int[0];

    Feed(final Columns owner) {
        owner.annotated();
        this.owner = owner;
        this.pages = owner.pages();
        this.decoder = owner.decoder(owner.options.tolerate());
    }

    /**
     * Gives back the chunk's buffer, when it was read whole and its pages are not all read: {@link Pages#close}.
     */
    void close() {
        pages.close();
    }

    /**
     * Whether every page has been read.
     */
    boolean done() {
        return open == null && exhausted;
    }

    /**
     * The records the leaf holds whole: the last may go on in the next window until every page has been read.
     */
    int whole() {
        return done() || starts == 0 ? starts : starts - 1;
    }

    /**
     * The values and levels pulled and not yet dropped, for {@link Dremel#assemble}.
     */
    Dremel.Raw leaf() {
        return new Dremel.Raw(values, repetitions.array(), definitions.array(), owner.definition, owner.repetition,
                Converter.type(owner.element));
    }

    /**
     * Appends about {@code size} more values to the leaf.
     *
     * @return false when none are left
     */
    boolean pull(final int size) {
        if (done()) {
            return false;
        }
        final var window = new ArrayList<Object>();
        final var levels = new Ints();
        final var depths = new Ints();
        step(size, window, levels, depths);
        if (window.isEmpty()) {
            return !done();
        }
        final var reps = levels.array();
        if (pulled == 0 && reps.length > 0 && reps[0] != 0) {
            throw Malformed.corrupt("Parquet column \"" + owner.name + "\" starts with repetition level " + reps[0]
                    + ": a record that never started (corrupt levels)");
        }
        pulled += window.size();
        for (final var level : reps) {
            if (level == 0) {
                starts++;
            }
        }
        values.addAll(owner.finish(window, owner.definition > 0 || window.contains(null)).values());
        repetitions.add(reps, reps.length, 0);
        definitions.add(depths.array(), window.size(), owner.definition);
        return true;
    }

    /**
     * Drops the first {@code count} values of the leaf, which hold {@code records} records.
     */
    void drop(final int count, final int records) {
        values.subList(0, count).clear();
        repetitions.take(count);
        definitions.take(count);
        starts -= records;
    }

    /**
     * Fails unless every value was read and assembled, and the values are those the chunk's metadata declares:
     * siblings are assembled in step.
     */
    void finish() {
        final var total = owner.declared();
        if (pulled != total) {
            throw Malformed.corrupt("Column " + owner.name + " holds " + pulled + " values, metadata says " + total);
        }
        if (!values.isEmpty()) {
            throw Malformed.corrupt("Parquet column " + owner.name + " holds records past its siblings");
        }
    }

    /**
     * Decodes the next window of the open page, or the next page, with levels.
     */
    private void step(final int want, final List<Object> window, final Ints levels, final Ints depths) {
        if (open != null) {
            window(open, want, window, levels, depths);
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
        if (!owner.options.tolerate() && (type == PageType.DATA_PAGE || type == PageType.DATA_PAGE_V2)) {
            open = open(page);
            window(open, want, window, levels, depths);
            return;
        }
        final var decoded = decoder.decode(page.header(), page.data());
        if (type == PageType.DICTIONARY_PAGE) {
            return;
        }
        window.addAll(decoded.values());
        levels.add(decoded.repetitions(), decoded.values().size(), 0);
        depths.add(decoded.definitions(), decoded.values().size(), owner.definition);
    }

    /**
     * {@code page} opened to be read a window at a time: a dictionary page's values are looked up a window at a time;
     * another encoding's present values are decoded once.
     */
    private Window open(final Pages.Page page) {
        final var body = decoder.open(page.header(), page.data());
        final var encoding = body.encoding();
        if (encoding == Encoding.PLAIN_DICTIONARY || encoding == Encoding.RLE_DICTIONARY) {
            if (decoder.dictionary() == null) {
                throw Malformed.corrupt("Dictionary encoding without dictionary page");
            }
            return new Window(body, Dictionary.stream(body.data(), body.offset(), body.length()));
        }
        final var counted = body.definitions();
        final var present = counted == null ? body.values() : (int) counted.tally(body.values(), owner.definition);
        return new Window(body, null, null, null, 0,
                decoder.decode(body.data(), body.offset(), body.length(), present, encoding));
    }

    /**
     * Appends the next window of {@code page}, at least {@link #LEAST} values.
     */
    private void window(final Window page, final int want, final List<Object> window, final Ints levels,
                        final Ints depths) {
        final var size = (int) Math.min(page.left, Math.max(want, LEAST));
        if (defined.length < size) {
            defined = new int[size];
            nesting = new int[size];
        }
        var count = size;
        if (page.levels != null) {
            count = page.levels.read(defined, 0, size);
        } else {
            Arrays.fill(defined, 0, size, owner.definition);
        }
        if (page.repetitions != null) {
            count = Math.min(count, page.repetitions.read(nesting, 0, size));
        } else {
            Arrays.fill(nesting, 0, size, 0);
        }
        // Levels that end early end the page.
        if (count < size) {
            page.left = count;
        }
        page.left -= count;
        if (page.left == 0) {
            open = null;
        }
        var present = 0;
        for (var i = 0; i < count; i++) {
            if (defined[i] == owner.definition) {
                present++;
            }
        }
        final List<Object> found;
        var next = 0;
        if (page.indices != null) {
            if (codes.length < present) {
                codes = new int[present];
            }
            final var read = page.indices.read(codes, 0, present);
            if (read < present) {
                throw Malformed.corrupt("Dictionary index run shorter than declared: " + read + " < " + present);
            }
            final var dictionary = decoder.dictionary();
            found = new ArrayList<>(present);
            for (var i = 0; i < present; i++) {
                found.add(dictionary.value(codes[i]));
            }
        } else {
            found = page.decoded;
            next = page.value;
            if (next + present > found.size()) {
                throw Malformed.corrupt("Corrupt page: definition levels claim more present values than the "
                        + found.size() + " decoded");
            }
            page.value = next + present;
        }
        for (var i = 0; i < count; i++) {
            window.add(defined[i] == owner.definition ? found.get(next++) : null);
            levels.add(nesting[i]);
            depths.add(defined[i]);
        }
    }
}
