package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.*;
import com.libdbm.bigdata.core.internal.Access;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.sql.internal.Kernels;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.IntBinaryOperator;

/**
 * The one order of sort keys over key columns, shared by the sort, the top-N, the spilled merge and the window's
 * partitions and peer groups. A key column is read once into a {@link Part}, its typed buffers: an integer column's
 * values widened, a float column's as doubles, a date, timestamp, time or decimal column's integers (a decimal's
 * unscaled value, as its boxed {@code BigInteger} orders), a string column's UTF-8 bytes, a boolean column's bits; any
 * other column stays boxed. Two parts of one form compare on their buffers, with no value decoded or boxed; any other
 * pair compares the boxed values by {@link Kernels#compare}. A batch whose keys are all typed is sorted by a radix sort
 * of keys normalized to 64 bits. Either way the order is the boxed one: NULL placed by the key's {@code nullsFirst}
 * alone, whatever the direction; false before true; numbers by value, -0.0 equal to 0.0, NaN equal to NaN and after
 * every number; text by code point (UTF-8 byte order, never {@link String#compareTo}). A NULL row's slot is never read.
 */
final class Ordering {

    private static final Access ACCESS = Internals.access();

    /**
     * The most bits a radix pass sorts on: 16-bit digits make half the passes of 8-bit ones, and their 256 KiB of
     * counts stay in the cache.
     */
    private static final int DIGIT = 16;
    /**
     * The fewest rows of a tie run that {@link #untie} sorts by further bytes of its text rather than by comparison.
     */
    private static final int REFINED = 64;

    private Ordering() {
    }

    /**
     * {@code column} read once for comparing.
     *
     * @param column a key column
     * @return its part
     */
    static Part part(final Column column) {
        // The parts are indexed from 0: a slice's values and bitmap from its first row.
        final var nulls = ACCESS.nulls(column);
        return switch (column) {
            case IntegerColumn integers ->
                    new Longs(column, Lanes.widened(ACCESS.range(integers)), nulls, DataType.INT64);
            case FloatColumn floats -> new Doubles(column, doubles(ACCESS.range(floats)), nulls);
            case StringColumn text -> new Text(column, text, nulls);
            case BoolColumn booleans -> new Bools(column, (byte[]) ACCESS.range(booleans), nulls);
            case Column primitive when ACCESS.primitive(primitive) ->
                    new Longs(column, (long[]) ACCESS.range(primitive), nulls, primitive.type());
            default -> new Boxed(column);
        };
    }

    /**
     * Each of {@code columns} read once for comparing.
     *
     * @param columns the key columns
     * @return their parts, in order
     */
    static List<Part> parts(final List<Column> columns) {
        final var out = new ArrayList<Part>(columns.size());
        for (final var column : columns) {
            out.add(part(column));
        }
        return out;
    }

    /**
     * Why {@code parts} are not all compared typed, or null when they are: the first boxed part's type.
     *
     * @param parts the parts
     * @return the reason, or null
     */
    static String boxed(final List<Part> parts) {
        for (final var part : parts) {
            if (part instanceof Boxed(var column)) {
                return "a " + column.type() + " key is compared boxed";
            }
        }
        return null;
    }

    /**
     * Row {@code a} of {@code x} against row {@code b} of {@code y} under {@code keys}, with no tie-break: a
     * comparator made once for the pair's forms, key by key.
     *
     * @param keys the sort keys
     * @param x    the parts of the first rows
     * @param y    the parts of the second rows
     * @return the comparator: negative, zero or positive as row {@code a} sorts before, with or after row {@code b}
     */
    static IntBinaryOperator rows(final List<PhysicalSort.Key> keys, final List<Part> x, final List<Part> y) {
        final var made = new IntBinaryOperator[keys.size()];
        for (var k = 0; k < made.length; k++) {
            made[k] = key(keys.get(k), x.get(k), y.get(k));
        }
        if (made.length == 1) {
            return made[0];
        }
        if (made.length == 2) {
            final var first = made[0];
            final var second = made[1];
            return (a, b) -> {
                final var comparison = first.applyAsInt(a, b);
                return comparison != 0 ? comparison : second.applyAsInt(a, b);
            };
        }
        return (a, b) -> {
            for (final var key : made) {
                final var comparison = key.applyAsInt(a, b);
                if (comparison != 0) {
                    return comparison;
                }
            }
            return 0;
        };
    }

    /**
     * Row {@code a} of {@code x} against row {@code b} of {@code y} under {@code keys}, with no tie-break, for parts
     * that change from one comparison to the next (the spilled merge's cursors).
     *
     * @param keys the sort keys
     * @param x    the parts of the first row
     * @param a    the first row
     * @param y    the parts of the second row
     * @param b    the second row
     * @return negative, zero or positive as row {@code a} sorts before, with or after row {@code b}
     */
    static int compare(final List<PhysicalSort.Key> keys, final List<Part> x, final int a, final List<Part> y,
                       final int b) {
        for (var k = 0; k < keys.size(); k++) {
            final var key = keys.get(k);
            final var left = x.get(k);
            final var right = y.get(k);
            final var l = left.empty(a);
            final var r = right.empty(b);
            final int comparison;
            if (l || r) {
                comparison = l == r ? 0 : l == key.nullsFirst() ? -1 : 1;
            } else {
                final var order = values(left, a, right, b);
                comparison = key.ascending() ? order : -Integer.signum(order);
            }
            if (comparison != 0) {
                return comparison;
            }
        }
        return 0;
    }

    /**
     * The order of the non-null row {@code a} of {@code x} and row {@code b} of {@code y}, ascending.
     */
    private static int values(final Part x, final int a, final Part y, final int b) {
        if (x instanceof Longs l && y instanceof Longs r && l.kind == r.kind) {
            return Long.compare(l.values[a], r.values[b]);
        }
        if (x instanceof Doubles l && y instanceof Doubles r) {
            return doubles(l.values[a], r.values[b]);
        }
        if (x instanceof Text l && y instanceof Text r) {
            return l.text.compare(a, r.text, b);
        }
        if (x instanceof Bools l && y instanceof Bools r) {
            return Boolean.compare(bit(l.bits, a), bit(r.bits, b));
        }
        return Kernels.compare(x.column().value(a), y.column().value(b));
    }

    /**
     * One key's comparator for the pair {@code x}, {@code y}.
     */
    private static IntBinaryOperator key(final PhysicalSort.Key key, final Part x, final Part y) {
        final var ascending = key.ascending();
        final IntBinaryOperator values;
        if (x instanceof Longs l && y instanceof Longs r && l.kind == r.kind) {
            final var left = l.values;
            final var right = r.values;
            values = ascending ? (a, b) -> Long.compare(left[a], right[b]) : (a, b) -> Long.compare(right[b], left[a]);
        } else if (x instanceof Doubles l && y instanceof Doubles r) {
            final var left = l.values;
            final var right = r.values;
            values = ascending ? (a, b) -> doubles(left[a], right[b]) : (a, b) -> doubles(right[b], left[a]);
        } else if (x instanceof Text l && y instanceof Text r) {
            final var left = l.text;
            final var right = r.text;
            values = ascending ? (a, b) -> left.compare(a, right, b) : (a, b) -> -left.compare(a, right, b);
        } else if (x instanceof Bools l && y instanceof Bools r) {
            final var left = l.bits;
            final var right = r.bits;
            values = ascending ? (a, b) -> Boolean.compare(bit(left, a), bit(right, b))
                    : (a, b) -> Boolean.compare(bit(right, b), bit(left, a));
        } else {
            final var left = x.column();
            final var right = y.column();
            values = ascending ? (a, b) -> Kernels.compare(left.value(a), right.value(b))
                    : (a, b) -> -Integer.signum(Kernels.compare(left.value(a), right.value(b)));
        }
        if (!nullable(x) && !nullable(y)) {
            return values;
        }
        // A NULL against a value, by nullsFirst alone.
        final var low = key.nullsFirst() ? -1 : 1;
        return (a, b) -> {
            final var l = x.empty(a);
            final var r = y.empty(b);
            if (l || r) {
                return l == r ? 0 : l ? low : -low;
            }
            return values.applyAsInt(a, b);
        };
    }

    /**
     * The {@code n} rows of key columns {@code columns} in {@code keys} order, ties in row order.
     * When every key has a typed part, by {@link #radix}; else by the comparators of {@link #rows},
     * each text key compared by its ranks ({@link #ranks}). The path is noted for {@code operator}.
     *
     * @param keys     the sort keys
     * @param columns  the key columns
     * @param n        the rows
     * @param operator the operator noting its path, as {@code "sort"}
     * @return the row positions in order, or an Err of kind TIMEOUT once past the deadline
     */
    static Result<int[], ErrorDetails> sorted(final List<PhysicalSort.Key> keys, final List<Column> columns,
                                              final int n, final String operator) {
        final var parts = parts(columns);
        final var boxed = boxed(parts);
        if (boxed == null) {
            Choice.note(operator, true, "radix");
            return radix(keys, parts, n);
        }
        Choice.note(operator, false, boxed);
        for (var k = 0; k < parts.size(); k++) {
            if (parts.get(k) instanceof Text(Column column, StringColumn text1, byte[] nulls)) {
                // One column against itself: each distinct value ranked once, then rows compare by rank.
                final var ranked = ranks(text1);
                if (!(ranked instanceof Ok<long[], ErrorDetails>(var ranks))) {
                    return ranked.cast();
                }
                parts.set(k, new Longs(column, ranks, nulls, DataType.STRING));
            }
        }
        final var order = rows(keys, parts, parts);
        final var indices = new Integer[n];
        Arrays.setAll(indices, i -> i);
        // A stable sort, so equal keys keep their input order.
        final var done = Deadline.sort(indices, order::applyAsInt);
        if (!done.ok()) {
            return done.cast();
        }
        final var out = new int[n];
        Arrays.setAll(out, i -> indices[i]);
        return Result.ok(out);
    }

    /**
     * The {@code n} rows of {@code parts} in {@code keys} order, ties in row order, as the comparators sort them. Each
     * key is normalized to 64 bits ({@link #normalized}), and its null flag, when its column has a null mask, and the
     * bits of its value that vary among its non-NULL rows are packed with the other keys' into as few words as hold
     * them ({@link #packed}). Rows already in order are left as they are; else the words are sorted by the stable LSD
     * radix of {@link #carried}, the last word first, each word read once in the order the later words gave. A text key
     * is its first 8 bytes past those its rows share, so where one holds a longer text (or a NUL byte), the rows tied
     * on the words up to it are then sorted by its further bytes and the later keys ({@link #untie}). The deadline is
     * checked each pass.
     */
    private static Result<int[], ErrorDetails> radix(final List<PhysicalSort.Key> keys, final List<Part> parts,
                                                     final int n) {
        final var made = packed(keys, parts, n);
        if (!(made instanceof Ok<Packed, ErrorDetails>(var packed))) {
            return made.cast();
        }
        final var words = packed.words();
        final var tied = packed.tied();
        var order = new int[n];
        Arrays.setAll(order, i -> i);
        if (!words.isEmpty() && !presorted(words, n)) {
            final var sorted = words(words, tied >= 0, order, n);
            if (!(sorted instanceof Ok<int[], ErrorDetails>(var next))) {
                return sorted;
            }
            order = next;
        }
        if (tied >= 0) {
            final var rest = rows(keys.subList(tied, keys.size()), parts.subList(tied, parts.size()),
                    parts.subList(tied, parts.size()));
            // Ties past the keys in row order, as a stable sort keeps them.
            final IntBinaryOperator compare = (a, b) -> {
                final var comparison = rest.applyAsInt(a, b);
                return comparison != 0 ? comparison : Integer.compare(a, b);
            };
            final var text = (Text) parts.get(tied);
            final var untied = untie(words, packed.end(), order, compare, new Tie(text.text,
                    keys.get(tied).ascending(), packed.shared() + 8, tied == keys.size() - 1));
            if (!untied.ok()) {
                return untied.cast();
            }
        }
        return Result.ok(order);
    }

    /**
     * {@code order} sorted by {@code words}, the last word first: each word after the last read once in the order the
     * later words gave, into a buffer a sorted word left free, so the sort holds one array of n longs beyond the
     * words. The words are overwritten, unless {@code keep} (they are read again by {@link #untie}).
     */
    private static Result<int[], ErrorDetails> words(final List<long[]> words, final boolean keep, final int[] rows,
                                                     final int n) {
        var order = rows;
        var spare = new int[n];
        // The buffers a sorted word leaves free, so each word after the first gathers into one: one array of n longs
        // beyond the words.
        final var free = new ArrayDeque<long[]>();
        free.push(new long[n]);
        if (keep) {
            free.push(new long[n]);
        }
        for (var w = words.size() - 1; w >= 0; w--) {
            final var word = keep ? words.get(w) : words.set(w, null);
            final long[] carried;
            if (w == words.size() - 1 && !keep) {
                carried = word;
            } else {
                carried = free.pop();
                for (var i = 0; i < n; i++) {
                    carried[i] = word[order[i]];
                }
                if (!keep) {
                    free.push(word);
                }
            }
            final var target = free.pop();
            final var sorted = carried(carried, target, order, spare, n);
            if (!(sorted instanceof Ok<int[], ErrorDetails>(var next))) {
                return sorted;
            }
            free.push(carried);
            free.push(target);
            if (next != order) {
                spare = order;
                order = next;
            }
        }
        return Result.ok(order);
    }

    /**
     * The keys of {@code n} rows packed into words whose unsigned order, the first word first, is the rows' order
     * under {@code keys} (ties aside). Each key gives, from the most significant bit of the
     * first word down, a null flag when its column has a null mask (by nullsFirst alone) and then the bits of its
     * normalized value that vary between its non-NULL rows (0 for a NULL row). A field may run on into the next word.
     * Empty when no key varies. Each normalized key is dropped once packed. When no key has a null mask and the words
     * would be no fewer than the keys, the normalized keys themselves, one a word. The tie
     * information is {@link Packed}'s.
     */
    private static Result<Packed, ErrorDetails> packed(final List<PhysicalSort.Key> keys, final List<Part> parts,
                                                       final int n) {
        final var count = parts.size();
        var tied = -1;
        var skip = 0;
        final var normalized = new ArrayList<long[]>(count);
        final var lows = new int[count];
        final var widths = new int[count];
        var total = 0;
        var nullable = false;
        for (var k = 0; k < count; k++) {
            final var normal = normalized(parts.get(k), keys.get(k).ascending(), n);
            final var key = normal.key();
            if (!normal.exact() && tied < 0) {
                tied = k;
                skip = normal.shared();
            }
            final var part = parts.get(k);
            final var flagged = nullable(part);
            var all = -1L;
            var any = 0L;
            var values = 0;
            for (var i = 0; i < n; i++) {
                if (flagged && part.empty(i)) {
                    continue;
                }
                all &= key[i];
                any |= key[i];
                values++;
            }
            final var varying = values == 0 ? 0 : all ^ any;
            lows[k] = varying == 0 ? 0 : Long.numberOfTrailingZeros(varying);
            widths[k] = varying == 0 ? 0 : 64 - Long.numberOfLeadingZeros(varying) - lows[k];
            normalized.add(key);
            total += widths[k] + (flagged ? 1 : 0);
            nullable |= flagged;
        }
        // Packing saves only when the words are fewer than the keys or a key has NULLs (its flag replaces a pass
        // over the rows): else the keys sort as they are.
        if (!nullable && (total + 63) >> 6 >= count) {
            return Result.ok(new Packed(normalized, tied, (tied + 1) * 64, skip));
        }
        final var words = new ArrayList<long[]>();
        for (var w = 0; w < (total + 63) >> 6; w++) {
            words.add(new long[n]);
        }
        var bit = 0;
        var end = 0;
        for (var k = 0; k < count; k++) {
            final var part = parts.get(k);
            final var flagged = nullable(part);
            final var key = normalized.set(k, null);
            if (flagged) {
                // NULL first: a NULL row 0, a value 1; NULL last the other way.
                final var first = keys.get(k).nullsFirst();
                final var word = words.get(bit >> 6);
                final var flag = 1L << (63 - (bit & 63));
                for (var i = 0; i < n; i++) {
                    if (part.empty(i) != first) {
                        word[i] |= flag;
                    }
                }
                bit++;
            }
            final var width = widths[k];
            if (width == 0) {
                if (k == tied) {
                    end = bit;
                }
                continue;
            }
            final var low = lows[k];
            final var mask = width == 64 ? -1L : (1L << width) - 1;
            final var room = 64 - (bit & 63);
            final var word = words.get(bit >> 6);
            if (width <= room) {
                final var shift = room - width;
                for (var i = 0; i < n; i++) {
                    if (!flagged || !part.empty(i)) {
                        word[i] |= ((key[i] >>> low) & mask) << shift;
                    }
                }
            } else {
                // The field's high bits end this word, its low bits start the next.
                final var next = words.get((bit >> 6) + 1);
                final var over = width - room;
                for (var i = 0; i < n; i++) {
                    if (flagged && part.empty(i)) {
                        continue;
                    }
                    final var field = (key[i] >>> low) & mask;
                    word[i] |= field >>> over;
                    next[i] |= field << (64 - over);
                }
            }
            bit += width;
            if (k == tied) {
                end = bit;
            }
        }
        return Result.ok(new Packed(words, tied, end, skip));
    }

    /**
     * Whether the {@code n} rows of {@code words} are already in their unsigned order.
     */
    private static boolean presorted(final List<long[]> words, final int n) {
        if (words.size() == 1) {
            final var word = words.getFirst();
            for (var i = 1; i < n; i++) {
                if (Long.compareUnsigned(word[i], word[i - 1]) < 0) {
                    return false;
                }
            }
            return true;
        }
        for (var i = 1; i < n; i++) {
            for (final var word : words) {
                final var order = Long.compareUnsigned(word[i], word[i - 1]);
                if (order < 0) {
                    return false;
                }
                if (order > 0) {
                    break;
                }
            }
        }
        return true;
    }

    /**
     * {@code order} (the rows whose keys {@code keys} holds, in that order) sorted stably by the unsigned order of
     * {@code keys}: an LSD radix sort over the bits that vary, each pass moving every key with its row so a pass reads
     * its keys in sequence. A digit is at most {@link #DIGIT} bits (fewer for a small sort, whose counts would
     * otherwise outweigh its rows), the varying bits shared evenly among the passes; a digit every row shares moves no
     * row. {@code keys}, {@code buffer}, {@code order} and {@code rest} are overwritten, and the result is
     * {@code order} or {@code rest}. The deadline is checked each pass.
     */
    private static Result<int[], ErrorDetails> carried(final long[] keys, final long[] buffer, final int[] order,
                                                       final int[] rest, final int n) {
        if (n < 2) {
            return Result.ok(order);
        }
        var all = -1L;
        var any = 0L;
        for (var i = 0; i < n; i++) {
            all &= keys[i];
            any |= keys[i];
        }
        final var varying = all ^ any;
        if (varying == 0) {
            return Result.ok(order);
        }
        final var low = Long.numberOfTrailingZeros(varying);
        final var width = 64 - Long.numberOfLeadingZeros(varying) - low;
        final var most = Math.max(4, Math.min(DIGIT, (32 - Integer.numberOfLeadingZeros(n)) - 2));
        final var passes = (width + most - 1) / most;
        final var bits = (width + passes - 1) / passes;
        final var size = 1 << bits;
        final var mask = size - 1;
        final var counts = new int[size];
        var source = keys;
        var target = buffer;
        var rows = order;
        var spare = rest;
        for (var pass = 0; pass < passes; pass++) {
            final var checked = Deadline.check();
            if (!checked.ok()) {
                return checked.cast();
            }
            final var shift = low + pass * bits;
            if (pass > 0) {
                Arrays.fill(counts, 0);
            }
            for (var i = 0; i < n; i++) {
                counts[(int) (source[i] >>> shift) & mask]++;
            }
            if (counts[(int) (source[0] >>> shift) & mask] == n) {
                continue;
            }
            var total = 0;
            for (var digit = 0; digit < size; digit++) {
                final var count = counts[digit];
                counts[digit] = total;
                total += count;
            }
            for (var i = 0; i < n; i++) {
                final var key = source[i];
                final var at = counts[(int) (key >>> shift) & mask]++;
                target[at] = key;
                spare[at] = rows[i];
            }
            final var swap = source;
            source = target;
            target = swap;
            final var moved = rows;
            rows = spare;
            spare = moved;
        }
        return Result.ok(rows);
    }

    /**
     * How many leading bytes every non-NULL row of {@code column} shares.
     */
    private static int shared(final StringColumn column, final byte[] bytes, final int[] offsets, final int n) {
        var first = -1;
        var shared = 0;
        for (var i = 0; i < n; i++) {
            if (column.isNull(i)) {
                continue;
            }
            final var start = offsets[i];
            final var length = offsets[i + 1] - start;
            if (first < 0) {
                first = start;
                shared = length;
                continue;
            }
            shared = Math.min(shared, length);
            var b = 0;
            while (b < shared && bytes[start + b] == bytes[first + b]) {
                b++;
            }
            shared = b;
            if (shared == 0) {
                break;
            }
        }
        return shared;
    }

    /**
     * Sorts each run of rows of {@code order} whose words agree in their first {@code end} bits: a run of at least
     * {@link #REFINED} rows by the next bytes of the text key {@code tie} ({@link #refine}), a shorter one by
     * {@code compare}.
     *
     * @return Ok, or an Err of kind TIMEOUT once past the deadline
     */
    private static Result<Void, ErrorDetails> untie(final List<long[]> words, final int end, final int[] order,
                                                    final IntBinaryOperator compare, final Tie tie) {
        final var whole = end >> 6;
        final var rest = end & 63;
        final var mask = rest == 0 ? 0 : -1L << (64 - rest);
        final var n = order.length;
        var start = 0;
        for (var i = 1; i <= n; i++) {
            if (i < n) {
                final var a = order[start];
                final var b = order[i];
                var same = true;
                for (var w = 0; w < whole && same; w++) {
                    same = words.get(w)[a] == words.get(w)[b];
                }
                if (same && rest > 0) {
                    same = ((words.get(whole)[a] ^ words.get(whole)[b]) & mask) == 0;
                }
                if (same) {
                    continue;
                }
            }
            if (i - start >= REFINED) {
                final var refined = refine(tie, order, start, i, compare);
                if (!refined.ok()) {
                    return refined;
                }
            } else if (i - start > 1) {
                sort(order, start, i, compare);
            }
            start = i;
        }
        return Result.ok(null);
    }

    /**
     * Sorts the rows {@code from} to {@code to} of {@code order}, tied on the text key {@code tie} in its bytes before
     * its offset (and on the keys before it), as {@code compare} would: each step skips the bytes every row of a run
     * shares from there, sorts the run by its next 8 bytes, big-endian, with the stable radix of {@link #carried}, and
     * takes each run of rows tied on them that holds a longer text on to the next step, or to {@code compare} when it
     * is short. Rows of the same text, when the text is the last key, are already in row order. A run of NULL rows goes
     * to {@code compare}.
     *
     * @return Ok, or an Err of kind TIMEOUT once past the deadline
     */
    private static Result<Void, ErrorDetails> refine(final Tie tie, final int[] order, final int from, final int to,
                                                     final IntBinaryOperator compare) {
        final var column = tie.column();
        final var bytes = (byte[]) ACCESS.buffer(column);
        final var offsets = ACCESS.offsets(column);
        final var pending = new ArrayDeque<int[]>();
        pending.push(new int[]{from, to, tie.offset()});
        while (!pending.isEmpty()) {
            final var step = pending.pop();
            final var low = step[0];
            final var high = step[1];
            final var m = high - low;
            if (column.isNull(order[low])) {
                sort(order, low, high, compare);
                continue;
            }
            // The bytes past the offset the rows share.
            final var first = offsets[order[low]] + step[2];
            var shared = Math.max(0, offsets[order[low] + 1] - first);
            for (var i = low + 1; i < high && shared > 0; i++) {
                final var start = offsets[order[i]] + step[2];
                final var length = offsets[order[i] + 1] - start;
                shared = Math.min(shared, Math.max(0, length));
                var b = 0;
                while (b < shared && bytes[start + b] == bytes[first + b]) {
                    b++;
                }
                shared = b;
            }
            final var at = step[2] + shared;
            final var keys = new long[m];
            for (var i = 0; i < m; i++) {
                keys[i] = word(bytes, offsets, order[low + i], at, tie.ascending());
            }
            final var rows = Arrays.copyOfRange(order, low, high);
            final var made = carried(keys, new long[m], rows, new int[m], m);
            if (!(made instanceof Ok<int[], ErrorDetails>(var sorted))) {
                return made.cast();
            }
            System.arraycopy(sorted, 0, order, low, m);
            var start = low;
            var key = word(bytes, offsets, order[low], at, tie.ascending());
            for (var i = low + 1; i <= high; i++) {
                final var next = i < high ? word(bytes, offsets, order[i], at, tie.ascending()) : 0;
                if (i < high && next == key) {
                    continue;
                }
                if (i - start > 1) {
                    // Rows of one word hold the same text when they end within it and are as long; a zero byte and a
                    // padding byte agree otherwise.
                    final var length = offsets[order[start] + 1] - offsets[order[start]];
                    var longer = false;
                    var same = true;
                    for (var r = start; r < i; r++) {
                        final var size = offsets[order[r] + 1] - offsets[order[r]];
                        longer |= size > at + 8;
                        same &= size == length;
                    }
                    if (longer && i - start >= REFINED) {
                        pending.push(new int[]{start, i, at + 8});
                    } else if (longer || !same || !tie.last()) {
                        sort(order, start, i, compare);
                    }
                }
                start = i;
                key = next;
            }
        }
        return Result.ok(null);
    }

    /**
     * The 8 bytes of {@code row}'s text from {@code at}, big-endian, a shorter text padded with zero bytes.
     */
    private static long word(final byte[] bytes, final int[] offsets, final int row, final int at,
                             final boolean ascending) {
        final var start = offsets[row] + at;
        final var length = Math.max(0, offsets[row + 1] - start);
        final var take = Math.min(length, 8);
        var key = 0L;
        for (var b = start; b < start + take; b++) {
            key = (key << 8) | (bytes[b] & 0xFF);
        }
        key = take == 8 ? key : key << ((8 - take) << 3);
        return ascending ? key : ~key;
    }

    /**
     * The rows {@code from} to {@code to} of {@code order} sorted by {@code compare}.
     */
    private static void sort(final int[] order, final int from, final int to, final IntBinaryOperator compare) {
        final var rows = new Integer[to - from];
        for (var i = 0; i < rows.length; i++) {
            rows[i] = order[from + i];
        }
        Arrays.sort(rows, compare::applyAsInt);
        for (var i = 0; i < rows.length; i++) {
            order[from + i] = rows[i];
        }
    }

    /**
     * Each of the first {@code n} rows of {@code part} as a 64-bit key whose unsigned order is the order the
     * comparators give the values, reversed when not {@code ascending}; a NULL row's key is any value. A double's
     * -0.0 is 0.0 and NaN the largest key; an integer's sign bit flipped; a boolean 0 or 1; a text its first 8 bytes,
     * big-endian, past those every non-NULL row shares, a shorter one padded with zero bytes, not exact when two texts
     * may share a key (one is longer than that or holds a zero byte). For a part that is not
     * {@link Boxed}.
     */
    private static Normal normalized(final Part part, final boolean ascending, final int n) {
        return normalized(part, ascending, n, true);
    }

    /**
     * {@link #normalized(Part, boolean, int)}, a text's key from its first byte unless {@code local}, so the keys of
     * two batches compare.
     */
    private static Normal normalized(final Part part, final boolean ascending, final int n, final boolean local) {
        final var out = new long[n];
        var exact = true;
        var skip = 0;
        switch (part) {
            case Doubles numbers -> {
                final var values = numbers.values;
                for (var i = 0; i < n; i++) {
                    final var value = values[i];
                    if (Double.isNaN(value)) {
                        out[i] = -1; // the largest unsigned key
                        continue;
                    }
                    final var bits = Double.doubleToRawLongBits(value == 0 ? 0.0 : value);
                    // A negative double's bits order backwards: all inverted; a positive one's sit above every
                    // negative one: the sign set.
                    out[i] = bits < 0 ? ~bits : bits ^ Long.MIN_VALUE;
                }
            }
            case Longs longs -> {
                final var values = longs.values;
                for (var i = 0; i < n; i++) {
                    out[i] = values[i] ^ Long.MIN_VALUE;
                }
            }
            case Text text -> {
                final var bytes = (byte[]) ACCESS.buffer(text.text);
                final var offsets = ACCESS.offsets(text.text);
                skip = local ? shared(text.text, bytes, offsets, n) : 0;
                for (var i = 0; i < n; i++) {
                    final var start = offsets[i] + skip;
                    // A NULL row may hold fewer bytes than the shared ones.
                    final var length = Math.max(0, offsets[i + 1] - start);
                    final var take = Math.min(length, 8);
                    var key = 0L;
                    for (var b = start; b < start + take; b++) {
                        final var value = bytes[b] & 0xFF;
                        exact &= value != 0;
                        key = (key << 8) | value;
                    }
                    exact &= length <= 8;
                    out[i] = take == 8 ? key : key << ((8 - take) << 3);
                }
            }
            case Bools bools -> {
                for (var i = 0; i < n; i++) {
                    out[i] = bit(bools.bits, i) ? 1 : 0;
                }
            }
            case Boxed boxed -> throw new IllegalStateException("A boxed key has no normalized form");
        }
        if (!ascending) {
            for (var i = 0; i < n; i++) {
                out[i] = ~out[i];
            }
        }
        return new Normal(out, exact, skip);
    }

    /**
     * The first {@code n} rows of {@code parts} as words that order them under {@code keys} across batches: two a key,
     * a flag (0 for a NULL first, 2 for a NULL last, 1 for a value) and the value's normalized key with its sign
     * flipped, so a signed comparison of the words gives the keys' order; {@code exacts} says which keys' words may
     * tie where their values differ (a text past its first 8 bytes), which then compare in full. Null when a part has
     * no normalized form.
     *
     * @param keys  the sort keys
     * @param parts the key columns' parts
     * @param n     the rows
     * @return the words, or null
     */
    static Flat flat(final List<PhysicalSort.Key> keys, final List<Part> parts, final int n) {
        final var stride = keys.size() << 1;
        final var words = new long[n * stride];
        final var exacts = new boolean[keys.size()];
        final var forms = new ArrayList<Object>(keys.size());
        for (var k = 0; k < keys.size(); k++) {
            final var part = parts.get(k);
            if (part instanceof Boxed) {
                return null;
            }
            forms.add(part instanceof Longs longs ? longs.kind() : part.getClass());
            final var key = keys.get(k);
            final var normal = normalized(part, key.ascending(), n, false);
            exacts[k] = normal.exact();
            final var values = normal.key();
            final var low = key.nullsFirst() ? 0 : 2;
            for (int i = 0, at = k << 1; i < n; i++, at += stride) {
                if (part.empty(i)) {
                    words[at] = low;
                } else {
                    words[at] = 1;
                    words[at + 1] = values[i] ^ Long.MIN_VALUE;
                }
            }
        }
        return new Flat(words, exacts, List.copyOf(forms));
    }

    /**
     * The rank of each row's value among the distinct values of {@code column}, in code point order: equal values
     * share a rank, and a NULL row's rank is any value.
     *
     * @param column the text column
     * @return the ranks, or an Err of kind TIMEOUT once past the deadline
     */
    static Result<long[], ErrorDetails> ranks(final StringColumn column) {
        final var codes = ACCESS.codes(column);
        final var firsts = codes.firsts();
        final var order = new Integer[firsts.length];
        Arrays.setAll(order, i -> i);
        final var done = Deadline.sort(order, (a, b) -> {
            // The NULL code's first row holds no value: it ranks lowest, and its rank is never read.
            final var l = column.isNull(firsts[a]);
            final var r = column.isNull(firsts[b]);
            return l || r ? Boolean.compare(r, l) : column.compare(firsts[a], column, firsts[b]);
        });
        if (!done.ok()) {
            return done.cast();
        }
        final var rank = new long[firsts.length];
        for (var i = 0; i < order.length; i++) {
            rank[order[i]] = i;
        }
        final var rows = codes.codes();
        final var out = new long[rows.length];
        for (var i = 0; i < rows.length; i++) {
            out[i] = rank[rows[i]];
        }
        return Result.ok(out);
    }

    /**
     * Whether {@code part} may hold a NULL row.
     */
    private static boolean nullable(final Part part) {
        return switch (part) {
            case Longs longs -> longs.nulls != null;
            case Doubles numbers -> numbers.nulls != null;
            case Text text -> text.nulls != null;
            case Bools bools -> bools.nulls != null;
            case Boxed boxed -> boxed.column.nulls();
        };
    }

    /**
     * Two doubles, ascending: -0.0 equal to 0.0, NaN equal to NaN and after every number.
     */
    private static int doubles(final double l, final double r) {
        if (l < r) {
            return -1;
        }
        if (l > r) {
            return 1;
        }
        if (l == r) {
            return 0;
        }
        // At least one side is NaN, which sorts last ascending.
        final var nan = Double.isNaN(l);
        return nan == Double.isNaN(r) ? 0 : nan ? 1 : -1;
    }

    /**
     * A float buffer's values as doubles: the buffer itself when it already is one.
     */
    private static double[] doubles(final Object buffer) {
        return switch (buffer) {
            case double[] values -> values;
            case float[] values -> {
                final var out = new double[values.length];
                for (var i = 0; i < values.length; i++) {
                    out[i] = values[i];
                }
                yield out;
            }
            default -> throw new IllegalStateException("Not a float buffer: " + buffer.getClass());
        };
    }

    /**
     * Bit {@code i} of {@code bits}.
     */
    private static boolean bit(final byte[] bits, final int i) {
        return (bits[i >> 3] & (1 << (i & 7))) != 0;
    }

    /**
     * A key column as the comparators read it, by its storage.
     */
    sealed interface Part permits Longs, Doubles, Text, Bools, Boxed {

        /**
         * Whether row {@code i} is NULL.
         *
         * @param i the row
         * @return whether it is NULL
         */
        boolean empty(int i);

        /**
         * The column read, for the boxed comparison of a pair of two forms.
         *
         * @return the column
         */
        Column column();
    }

    /**
     * Integers: an integer column's values widened ({@code kind} {@link DataType#INT64}), or a date, timestamp, time
     * or decimal column's integers ({@code kind} its type), or a text column's ranks ({@code kind}
     * {@link DataType#STRING}). Two compare on their integers only when of one kind.
     *
     * @param column the column read
     * @param values each row's integer
     * @param nulls  the null bitmap (a set bit is NULL), or null when no row is NULL
     * @param kind   what the integers are
     */
    record Longs(Column column, long[] values, byte[] nulls, DataType kind) implements Part {

        @Override
        public boolean empty(final int i) {
            return nulls != null && (nulls[i >> 3] & (1 << (i & 7))) != 0;
        }
    }

    /**
     * A float column's values as doubles.
     *
     * @param column the column read
     * @param values each row's value
     * @param nulls  the null bitmap, or null when no row is NULL
     */
    record Doubles(Column column, double[] values, byte[] nulls) implements Part {

        @Override
        public boolean empty(final int i) {
            return nulls != null && (nulls[i >> 3] & (1 << (i & 7))) != 0;
        }
    }

    /**
     * A string column, compared on its bytes.
     *
     * @param column the column read
     * @param text   the column
     * @param nulls  the null bitmap, or null when no row is NULL
     */
    record Text(Column column, StringColumn text, byte[] nulls) implements Part {

        @Override
        public boolean empty(final int i) {
            return nulls != null && (nulls[i >> 3] & (1 << (i & 7))) != 0;
        }
    }

    /**
     * A boolean column's value bits.
     *
     * @param column the column read
     * @param bits   the value bits (a set bit is true; a NULL row's bit is meaningless)
     * @param nulls  the null bitmap, or null when no row is NULL
     */
    record Bools(Column column, byte[] bits, byte[] nulls) implements Part {

        @Override
        public boolean empty(final int i) {
            return nulls != null && (nulls[i >> 3] & (1 << (i & 7))) != 0;
        }
    }

    /**
     * A column with no typed form, compared by its boxed values.
     *
     * @param column the column
     */
    record Boxed(Column column) implements Part {

        @Override
        public boolean empty(final int i) {
            return column.isNull(i);
        }
    }

    /**
     * A key normalized to 64 bits: its {@code key} per row, whether it is {@code exact} (two different values never
     * share a key), and the bytes a text's key skips, those every non-NULL row {@code shared}.
     */
    private record Normal(long[] key, boolean exact, int shared) {
    }

    /**
     * The keys packed into {@code words}; {@code tied} the first key whose normalized values may tie where its values
     * differ (a text's prefix), or -1, {@code end} the bit its fields end at, and {@code shared} the bytes its key
     * skips before its 8.
     */
    private record Packed(List<long[]> words, int tied, int end, int shared) {
    }

    /**
     * The text key whose rows {@link #untie} sorts past their first words: its {@code column}, its direction, the
     * {@code offset} of the bytes its words did not hold, and whether it is the {@code last} key.
     */
    private record Tie(StringColumn column, boolean ascending, int offset, boolean last) {
    }

    /**
     * A batch's flattened keys ({@link #flat}): two words a key a row, which keys may tie on their words, and the
     * keys' forms, so the words of two batches compare only when their forms are one.
     *
     * @param words  the words, {@code 2 * keys} a row
     * @param exacts whether each key's words never tie where its values differ
     * @param forms  each key's form: a {@link Longs} part's kind, else the part's class
     */
    record Flat(long[] words, boolean[] exacts, List<Object> forms) {
    }
}
