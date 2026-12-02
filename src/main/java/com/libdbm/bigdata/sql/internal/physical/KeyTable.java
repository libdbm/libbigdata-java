package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.internal.Access;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.sql.internal.MemoryManager;

import java.util.Arrays;
import java.util.List;
import java.util.function.IntPredicate;

/**
 * A table of multi-column keys: each distinct key a group, numbered as first met, found by open addressing over a hash
 * of every part. Each part is a 64-bit lane ({@link Lanes}): an integer, date, timestamp, time or decimal of at most 18
 * digits by its value, a text by its number in the part's {@link Texts}. A NULL part is a value of its own. The groups'
 * keys come back as typed columns ({@link #column}). Floats, booleans, wider decimals, binary and nested values have no
 * lane ({@link #holds}).
 */
final class KeyTable {

    private static final Access ACCESS = Internals.access();

    private static final int START = 1024;

    /**
     * The span of values a direct index may cover whatever its groups: 2^17 entries, 512 KiB, measured no slower than
     * hashing up to 8 values a group.
     */
    private static final long FLOOR = 1L << 17;

    /**
     * The magnitude past which a key is not indexed, so a span and a moved low end stay inside a long.
     */
    private static final long EDGE = 1L << 61;

    /**
     * The bytes of a new group of one part, beside a text's bytes.
     */
    private static final int ONE = 64;

    private final List<Field> fields;
    private final Lanes lanes;
    // Each part's groups: its lane value, and 1 where it is NULL.
    private final long[][] values;
    private final byte[][] nulls;
    // Where the direct index's bytes are reserved.
    private final MemoryManager.Reservation reservation;
    private final Dictionary[] codes;
    // Each group's hash.
    private long[] hashes;
    // Each slot's group plus one, 0 for an empty slot.
    private int[] slots;
    // The number of groups.
    private int length;
    // For a one-part table: the group of the NULL key, -1 while none.
    private int none = -1;
    // For a one-part table of a key that is not text, while its groups are indexed directly: each value's group plus
    // one at value - low, 0 for none; null once they are hashed.
    private int[] index;
    private long low;
    // For a table of several parts, while their values pack into one lane: the fields, set by
    // the first batch; each group's packed lane and the slots over it; each text part's dictionary of codes. Once a
    // value does not fit, generic, and the groups are found by the hash of every part.
    private Packing packing;
    private boolean generic;
    private long[] packed = new long[START];
    private int[] packs;

    /**
     * An empty table of keys of {@code fields}, each of a type {@link #holds} gives a lane. A table of one part that
     * is not text starts with a direct index.
     *
     * @param fields      each part's field: its type, and a decimal's precision and scale
     * @param reservation where the direct index's bytes are reserved
     */
    KeyTable(final List<Field> fields, final MemoryManager.Reservation reservation) {
        this.fields = List.copyOf(fields);
        this.lanes = new Lanes(fields);
        this.values = new long[fields.size()][START];
        this.nulls = new byte[fields.size()][START];
        this.hashes = new long[START];
        this.reservation = reservation;
        final var direct = fields.size() == 1 && fields.getFirst().type() != DataType.STRING;
        this.index = direct ? new int[0] : null;
        this.slots = new int[direct ? 0 : 4 * START];
        final var several = fields.size() > 1;
        this.packs = new int[several ? 4 * START : 0];
        this.codes = new Dictionary[fields.size()];
        for (var k = 0; k < codes.length; k++) {
            codes[k] = several && fields.get(k).type() == DataType.STRING ? new Dictionary() : null;
        }
    }

    /**
     * Whether a key part of {@code type} (a decimal of {@code precision}) has a lane in the table.
     *
     * @param type      the part's type
     * @param precision a decimal's precision, or null when unknown
     * @return whether it has a lane
     */
    static boolean holds(final DataType type, final Integer precision) {
        return type.integer() || type == DataType.STRING || type == DataType.DATE || type == DataType.TIMESTAMP
                || type == DataType.TIME || type == DataType.DECIMAL && precision != null && precision <= 18;
    }

    /**
     * Whether a join key part of {@code type} (a decimal of {@code precision}) has a lane: {@link #holds}'s types and
     * the floats, which a join matches by value.
     *
     * @param type      the part's type
     * @param precision a decimal's precision, or null when unknown
     * @return whether it has a lane
     */
    static boolean joins(final DataType type, final Integer precision) {
        return holds(type, precision) || type.floating();
    }

    /**
     * The bytes a new group of row {@code i}'s key of one part holds.
     */
    private static int weigh(final Lanes.View view, final int i) {
        return ONE + 2 * view.length(i);
    }

    /**
     * The bytes a new group of row {@code i}'s key holds.
     */
    private static int size(final List<Lanes.View> views, final int i) {
        var size = 48;
        for (final var view : views) {
            size += 16 + 2 * view.length(i);
        }
        return size;
    }

    /**
     * The number of groups.
     *
     * @return the groups
     */
    int length() {
        return length;
    }

    /**
     * Set each of the {@code n} rows' group in {@code ids} from {@code keys}, a new key becoming a group when
     * {@code admit} gives it room for its bytes (and counts it), else -1.
     *
     * @param keys  a column per part
     * @param n     the rows
     * @param ids   each row's group, set here
     * @param admit whether a new group of the given bytes fits
     * @return false, with nothing assigned, when a key column has no lane form
     */
    boolean assign(final List<Column> keys, final int n, final int[] ids, final IntPredicate admit) {
        final var views = lanes.views(keys, true);
        if (views == null) {
            return false;
        }
        if (views.size() == 1) {
            one(views.getFirst(), n, ids, admit);
            return true;
        }
        if (!generic) {
            final var words = words(views, n);
            if (words != null) {
                packed(words, views, n, ids, admit);
                return true;
            }
        }
        final var mixed = Lanes.hash(views, n, null, null);
        for (var i = 0; i < n; i++) {
            final var h = mixed[i];
            final var mask = slots.length - 1;
            var slot = (int) (h & mask);
            var id = -1;
            while (true) {
                final var entry = slots[slot];
                if (entry == 0) {
                    if (admit.test(size(views, i))) {
                        id = add(h, views, i);
                        slots[slot] = id + 1;
                        if (length * 2 > slots.length) {
                            rehash();
                        }
                    }
                    break;
                }
                final var group = entry - 1;
                if (hashes[group] == h && equal(group, views, i)) {
                    id = group;
                    break;
                }
                slot = (slot + 1) & mask;
            }
            ids[i] = id;
        }
        return true;
    }

    /**
     * {@link #assign} for one part. While the values of a part that is not text fall within a
     * narrow span, each value's group is found at {@code index[value - low]}, no hash or probe (DuckDB's perfect hash
     * aggregate, the span taken from each batch's values); a batch past max(2^17, 8 a group), or whose index the
     * reservation refuses, moves the groups to open addressing over {@link Lanes#mix} of their lane, comparing the
     * lane alone; a text part, its lane its packed bytes or its number, is always hashed. The
     * NULL key is a group of its own outside both.
     */
    private void one(final Lanes.View view, final int n, final int[] ids, final IntPredicate admit) {
        final var lane = view.values();
        final var bitmap = view.nulls();
        var start = 0;
        // The index is grown, or given up, at the first row it does not cover.
        while (index != null) {
            start = direct(view, start, n, ids, admit);
            if (start == n) {
                return;
            }
            if (!cover(lane, bitmap, start, n)) {
                unindex();
            }
        }
        var mask = slots.length - 1;
        for (var i = start; i < n; i++) {
            if (bitmap != null && (bitmap[i >> 3] & (1 << (i & 7))) != 0) {
                ids[i] = blank(view, i, admit);
                continue;
            }
            final var value = lane[i];
            var slot = (int) (Lanes.mix(value) & mask);
            var id = -1;
            while (true) {
                final var entry = slots[slot];
                if (entry == 0) {
                    if (admit.test(weigh(view, i))) {
                        id = push(value);
                        slots[slot] = id + 1;
                        if (length * 2 > slots.length) {
                            slots = spread(slots.length * 2);
                            mask = slots.length - 1;
                        }
                    }
                    break;
                }
                if (values[0][entry - 1] == value && nulls[0][entry - 1] == 0) {
                    id = entry - 1;
                    break;
                }
                slot = (slot + 1) & mask;
            }
            ids[i] = id;
        }
    }

    /**
     * {@link #assign} of the rows from {@code start} through the direct index, up to the first row whose value it
     * does not cover: that row, or {@code n}.
     */
    private int direct(final Lanes.View view, final int start, final int n, final int[] ids,
                       final IntPredicate admit) {
        final var lane = view.values();
        final var bitmap = view.nulls();
        final var indexed = index;
        final var from = low;
        final var size = indexed.length;
        for (var i = start; i < n; i++) {
            if (bitmap != null && (bitmap[i >> 3] & (1 << (i & 7))) != 0) {
                ids[i] = blank(view, i, admit);
                continue;
            }
            // The low end is within about 2^61 of 0, so a difference that wraps falls outside the index.
            final var at = lane[i] - from;
            if (at < 0 || at >= size) {
                return i;
            }
            final var entry = indexed[(int) at];
            if (entry != 0) {
                ids[i] = entry - 1;
                continue;
            }
            if (!admit.test(ONE)) {
                ids[i] = -1;
                continue;
            }
            final var group = push(lane[i]);
            indexed[(int) at] = group + 1;
            ids[i] = group;
        }
        return n;
    }

    /**
     * The NULL key's group, made if new and admitted; -1 when refused.
     */
    private int blank(final Lanes.View view, final int i, final IntPredicate admit) {
        if (none < 0 && admit.test(weigh(view, i))) {
            none = length;
            if (length == values[0].length) {
                grow();
            }
            nulls[0][length++] = 1;
        }
        return none;
    }

    /**
     * Whether the direct index covers, or can grow within its bound to cover, every value of the batch from row
     * {@code start}, its bytes reserved; grown if so.
     */
    private boolean cover(final long[] lane, final byte[] bitmap, final int start, final int n) {
        var least = 0L;
        var most = 0L;
        var seen = false;
        for (var i = start; i < n; i++) {
            if (bitmap != null && (bitmap[i >> 3] & (1 << (i & 7))) != 0) {
                continue;
            }
            final var value = lane[i];
            if (!seen || value < least) {
                least = value;
            }
            if (!seen || value > most) {
                most = value;
            }
            seen = true;
        }
        if (!seen) {
            return true;
        }
        if (least < -EDGE || most > EDGE) {
            return false;
        }
        final var old = index;
        if (old.length > 0) {
            if (least >= low && most - low < old.length) {
                return true;
            }
            least = Math.min(least, low);
            most = Math.max(most, low + old.length - 1);
        }
        final var span = most - least + 1;
        final var bound = Math.max(FLOOR, 8L * length);
        if (span > bound) {
            return false;
        }
        final var size = (int) Math.min(Math.max(Math.max(span, 2L * old.length), 1024), bound);
        if (!reservation.within(4L * (size - old.length))) {
            return false;
        }
        // Room to spare goes the way the values moved: below when they fell.
        final var from = old.length > 0 && least < low ? most - size + 1 : least;
        final var grown = new int[size];
        if (old.length > 0) {
            System.arraycopy(old, 0, grown, (int) (low - from), old.length);
        }
        index = grown;
        low = from;
        return true;
    }

    /**
     * Move the groups from the direct index to hashed slots, and return the index's bytes.
     */
    private void unindex() {
        reservation.release(4L * index.length);
        index = null;
        slots = spread(Integer.highestOneBit(Math.max(4 * length, 64) - 1) << 1);
    }

    /**
     * Add a group of the one lane {@code value}; its index.
     */
    private int push(final long value) {
        if (length == values[0].length) {
            grow();
        }
        values[0][length] = value;
        return length++;
    }

    /**
     * Double each part's group arrays.
     */
    private void grow() {
        final var size = length * 2;
        hashes = Arrays.copyOf(hashes, size);
        if (codes.length > 1) {
            packed = Arrays.copyOf(packed, size);
        }
        for (var k = 0; k < values.length; k++) {
            values[k] = Arrays.copyOf(values[k], size);
            nulls[k] = Arrays.copyOf(nulls[k], size);
        }
    }

    /**
     * {@code size} slots (a power of two) holding every group of the one lane but the NULL key's.
     */
    private int[] spread(final int size) {
        final var out = new int[size];
        final var mask = size - 1;
        for (var group = 0; group < length; group++) {
            if (nulls[0][group] == 1) {
                continue;
            }
            var slot = (int) (Lanes.mix(values[0][group]) & mask);
            while (out[slot] != 0) {
                slot = (slot + 1) & mask;
            }
            out[slot] = group + 1;
        }
        return out;
    }

    /**
     * Each of the {@code n} rows' packed lane over {@code views}, each text part coded first; the first batch sets the
     * fields. Null, with the groups moved to the hash of every part, when a value does not fit.
     */
    private long[] words(final List<Lanes.View> views, final int n) {
        final var coded = new int[views.size()][];
        for (var k = 0; k < views.size(); k++) {
            if (codes[k] != null) {
                coded[k] = codes[k].codes(views.get(k), n);
            }
        }
        if (packing == null) {
            packing = Packing.of(views, coded, codes, n);
            if (packing == null) {
                unpack();
                return null;
            }
        }
        final var words = new long[n];
        for (var k = 0; k < views.size(); k++) {
            final var view = views.get(k);
            final var fits = coded[k] != null ? packing.codes(k, coded[k], view.nulls(), words, n)
                    : packing.values(k, view.values(), view.nulls(), words, n);
            if (!fits) {
                unpack();
                return null;
            }
        }
        return words;
    }

    /**
     * {@link #assign} by the rows' packed lanes {@code words}: open addressing over {@link Lanes#mix} of the lane, one
     * compare a probe. A new group keeps each part's lane too, and its hash over every part, for {@link #column} and
     * for a later move to that hash.
     */
    private void packed(final long[] words, final List<Lanes.View> views, final int n, final int[] ids,
                        final IntPredicate admit) {
        var mask = packs.length - 1;
        for (var i = 0; i < n; i++) {
            final var word = words[i];
            var slot = (int) (Lanes.mix(word) & mask);
            var id = -1;
            while (true) {
                final var entry = packs[slot];
                if (entry == 0) {
                    if (admit.test(size(views, i))) {
                        id = add(Lanes.row(views, i), views, i);
                        packed[id] = word;
                        packs[slot] = id + 1;
                        if (length * 2 > packs.length) {
                            packs = pack(packs.length * 2);
                            mask = packs.length - 1;
                        }
                    }
                    break;
                }
                if (packed[entry - 1] == word) {
                    id = entry - 1;
                    break;
                }
                slot = (slot + 1) & mask;
            }
            ids[i] = id;
        }
    }

    /**
     * {@code size} slots (a power of two) holding every group by its packed lane.
     */
    private int[] pack(final int size) {
        final var out = new int[size];
        final var mask = size - 1;
        for (var group = 0; group < length; group++) {
            var slot = (int) (Lanes.mix(packed[group]) & mask);
            while (out[slot] != 0) {
                slot = (slot + 1) & mask;
            }
            out[slot] = group + 1;
        }
        return out;
    }

    /**
     * Move the packed groups to the hash of every part, by the hashes they keep.
     */
    private void unpack() {
        generic = true;
        packs = new int[0];
        slots = new int[Math.max(slots.length, Integer.highestOneBit(Math.max(4 * length, 64) - 1) << 1)];
        final var mask = slots.length - 1;
        for (var group = 0; group < length; group++) {
            var slot = (int) (hashes[group] & mask);
            while (slots[slot] != 0) {
                slot = (slot + 1) & mask;
            }
            slots[slot] = group + 1;
        }
    }

    /**
     * Whether {@code group}'s key is that of row {@code i}.
     */
    private boolean equal(final int group, final List<Lanes.View> views, final int i) {
        for (var k = 0; k < views.size(); k++) {
            final var view = views.get(k);
            final var empty = view.empty(i);
            if (nulls[k][group] == 1) {
                if (!empty) {
                    return false;
                }
            } else if (empty || values[k][group] != view.values()[i]) {
                return false;
            }
        }
        return true;
    }

    /**
     * Add row {@code i}'s key, of hash {@code h}, as a group; its index.
     */
    private int add(final long h, final List<Lanes.View> views, final int i) {
        if (length == hashes.length) {
            grow();
        }
        hashes[length] = h;
        for (var k = 0; k < views.size(); k++) {
            final var view = views.get(k);
            if (view.empty(i)) {
                nulls[k][length] = 1;
            } else {
                values[k][length] = view.values()[i];
            }
        }
        return length++;
    }

    /**
     * Double the slots and place every group again.
     */
    private void rehash() {
        final var grown = new int[slots.length * 2];
        final var mask = grown.length - 1;
        for (var group = 0; group < length; group++) {
            var slot = (int) (hashes[group] & mask);
            while (grown[slot] != 0) {
                slot = (slot + 1) & mask;
            }
            grown[slot] = group + 1;
        }
        slots = grown;
    }

    /**
     * Key part {@code k} of the first {@code groups} groups, named {@code name}, as the typed column of its type:
     * nullable when a group's part is NULL, as a column of the same values boxed is.
     *
     * @param k      the part
     * @param name   the column's name
     * @param groups the groups
     * @return the column
     */
    Column column(final int k, final String name, final int groups) {
        byte[] missing = null;
        final var flags = nulls[k];
        for (var g = 0; g < groups; g++) {
            if (flags[g] == 1) {
                if (missing == null) {
                    missing = new byte[(groups + 7) >> 3];
                }
                missing[g >> 3] |= (byte) (1 << (g & 7));
            }
        }
        final var held = values[k];
        final var texts = lanes.texts(k);
        if (texts != null) {
            return texts.column(name, held, groups, missing);
        }
        final var type = fields.get(k).type();
        return switch (type) {
            case DATE, TIMESTAMP, TIME, DECIMAL -> ACCESS.primitives(name, type, Arrays.copyOf(held, groups), missing);
            case INT8 -> {
                final var out = new byte[groups];
                for (var g = 0; g < groups; g++) {
                    out[g] = (byte) held[g];
                }
                yield ACCESS.integers(name, type, out, missing);
            }
            case INT16 -> {
                final var out = new short[groups];
                for (var g = 0; g < groups; g++) {
                    out[g] = (short) held[g];
                }
                yield ACCESS.integers(name, type, out, missing);
            }
            case INT32 -> {
                final var out = new int[groups];
                for (var g = 0; g < groups; g++) {
                    out[g] = (int) held[g];
                }
                yield ACCESS.integers(name, type, out, missing);
            }
            default -> ACCESS.integers(name, type, Arrays.copyOf(held, groups), missing);
        };
    }

    /**
     * A text part's codes, its lanes numbered as first met.
     */
    private static final class Dictionary {

        private long[] values = new long[START];
        private int[] slots = new int[4 * START];
        private int length;

        /**
         * Each of the {@code n} rows' code (0 for a NULL row, which packs no code), new lanes coded as met.
         */
        int[] codes(final Lanes.View view, final int n) {
            final var lane = view.values();
            final var out = new int[n];
            var mask = slots.length - 1;
            for (var i = 0; i < n; i++) {
                if (view.empty(i)) {
                    continue;
                }
                final var value = lane[i];
                var slot = (int) (Lanes.mix(value) & mask);
                while (true) {
                    final var entry = slots[slot];
                    if (entry == 0) {
                        if (length == values.length) {
                            values = Arrays.copyOf(values, length * 2);
                        }
                        values[length] = value;
                        slots[slot] = ++length;
                        out[i] = length - 1;
                        if (length * 2 > slots.length) {
                            grow();
                            mask = slots.length - 1;
                        }
                        break;
                    }
                    if (values[entry - 1] == value) {
                        out[i] = entry - 1;
                        break;
                    }
                    slot = (slot + 1) & mask;
                }
            }
            return out;
        }

        private void grow() {
            final var grown = new int[slots.length * 2];
            final var mask = grown.length - 1;
            for (var code = 0; code < length; code++) {
                var slot = (int) (Lanes.mix(values[code]) & mask);
                while (grown[slot] != 0) {
                    slot = (slot + 1) & mask;
                }
                grown[slot] = code + 1;
            }
            slots = grown;
        }
    }

    /**
     * How the parts of a multi-part key pack into one 64-bit lane: part {@code k} a field of bits from
     * {@code shifts[k]}, 0 for a NULL and otherwise its value less {@code lows[k]} plus one (a text part's value its
     * code). The first batch sets the fields: each part's span of values there, and the bits left over shared out,
     * centred on an integer part's values; a later value outside its field ends the packing.
     *
     * @param lows   each part's least value
     * @param limits the greatest value less it a field holds
     * @param shifts each field's first bit
     */
    private record Packing(long[] lows, long[] limits, long[] shifts) {

        /**
         * The bits a packed lane uses, short of the sign.
         */
        private static final int BITS = 62;

        /**
         * The magnitude past which an integer part does not pack, so a field's low end and a value less it fit.
         */
        private static final long EDGE = 1L << 60;

        /**
         * The packing of a first batch of {@code n} rows; null when their spans need more than {@link #BITS} bits.
         */
        static Packing of(final List<Lanes.View> views, final int[][] coded, final Dictionary[] codes, final int n) {
            final var parts = views.size();
            final var mins = new long[parts];
            final var spans = new long[parts];
            var used = 0;
            for (var k = 0; k < parts; k++) {
                var low = 0L;
                var high = 0L;
                if (codes[k] != null) {
                    high = Math.max(codes[k].length - 1, 0);
                } else {
                    final var view = views.get(k);
                    final var values = view.values();
                    var seen = false;
                    for (var i = 0; i < n; i++) {
                        if (view.empty(i)) {
                            continue;
                        }
                        final var value = values[i];
                        if (!seen || value < low) {
                            low = value;
                        }
                        if (!seen || value > high) {
                            high = value;
                        }
                        seen = true;
                    }
                    if (low < -EDGE || high > EDGE) {
                        return null;
                    }
                }
                mins[k] = low;
                spans[k] = high - low;
                used += 64 - Long.numberOfLeadingZeros(spans[k] + 1);
            }
            if (used > BITS) {
                return null;
            }
            final var spare = (BITS - used) / parts;
            final var lows = new long[parts];
            final var limits = new long[parts];
            final var shifts = new long[parts];
            var shift = 0;
            for (var k = 0; k < parts; k++) {
                final var width = 64 - Long.numberOfLeadingZeros(spans[k] + 1) + spare;
                limits[k] = (1L << width) - 2;
                // A text part's codes only grow; an integer part's values may move either way.
                lows[k] = codes[k] != null ? 0 : mins[k] - (limits[k] - spans[k]) / 2;
                shifts[k] = shift;
                shift += width;
            }
            return new Packing(lows, limits, shifts);
        }

        /**
         * Add part {@code k}'s field of each of the {@code n} rows of {@code values} to {@code words}; if all fit.
         */
        boolean values(final int k, final long[] values, final byte[] nulls, final long[] words, final int n) {
            final var low = lows[k];
            final var limit = limits[k];
            final var shift = (int) shifts[k];
            if (nulls == null) {
                // With no branch per row: a value outside 0 to limit sets the sign.
                var outside = 0L;
                for (var i = 0; i < n; i++) {
                    final var at = values[i] - low;
                    outside |= at | (limit - at);
                    words[i] |= (at + 1) << shift;
                }
                return outside >= 0;
            }
            for (var i = 0; i < n; i++) {
                if ((nulls[i >> 3] & (1 << (i & 7))) != 0) {
                    continue;
                }
                // |low| is below 2^61 and limit below 2^62, so a value that wraps lands outside 0 to limit.
                final var at = values[i] - low;
                if (at < 0 || at > limit) {
                    return false;
                }
                words[i] |= (at + 1) << shift;
            }
            return true;
        }

        /**
         * {@link #values} for a text part's codes.
         */
        boolean codes(final int k, final int[] codes, final byte[] nulls, final long[] words, final int n) {
            final var limit = limits[k];
            final var shift = (int) shifts[k];
            for (var i = 0; i < n; i++) {
                if (nulls != null && (nulls[i >> 3] & (1 << (i & 7))) != 0) {
                    continue;
                }
                final long code = codes[i];
                if (code > limit) {
                    return false;
                }
                words[i] |= (code + 1) << shift;
            }
            return true;
        }
    }
}
