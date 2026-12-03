package com.libdbm.bigdata.format.json;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.util.JSON;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The records of a JSON read as one value list a key, with no map a record: the
 * parser gives each record's members to it ({@link JSON.Sink}), each written to its list as it is read; a record
 * opened and never closed (one lenient mode skips) is taken out when the next opens ({@link #discard}), and a list
 * longer than the records is read only to their count, so every list stays aligned. The keys are in the order
 * they are first seen, and a list is null for the records that lack its key. With {@link JSONOptions#flatten} a
 * nested object's members go to the lists of their dotted keys ({@link Records#flatten(List, List, Records.Target)});
 * a collision is kept as the failure, and the records after it are counted but not added. A read that expands arrays
 * keeps each record as its map instead ({@link #records}), since expansion makes rows of records. A batch's lists have
 * fixed keys, its schema's fields: a key outside them is dropped or fails the record.
 */
final class Lists implements JSON.Sink {

    private final Records records;
    private final boolean flatten;
    private final List<Map<String, Object>> maps;

    private final Map<String, List<Object>> values = new LinkedHashMap<>();

    /**
     * The record each key is first seen in.
     */
    private final Map<String, Integer> first = new HashMap<>();

    /**
     * The members of the record open when flattening, a duplicate key kept at its first place; without flattening a
     * member goes to its list as it is read, and a record never closed is taken out again ({@link #discard}).
     */
    private final List<String> keys = new ArrayList<>();
    private final List<Object> members = new ArrayList<>();
    private final Map<String, Integer> seen = new HashMap<>();

    /**
     * Whether the keys are fixed, those of a batch's schema, and a key outside them dropped rather than failing.
     */
    private final boolean fixed;
    private final boolean drop;

    /**
     * The records the fixed keys were inferred from, for the failure a key outside them makes.
     */
    private final int sampled;

    /**
     * The keys outside the fixed ones the record open holds, and the first of them.
     */
    private final Set<String> dropped = new HashSet<>();
    /**
     * The keys the record open was the first to hold, and whether a record is open.
     */
    private final List<String> fresh = new ArrayList<>();
    private String unknown;
    private boolean pending;

    private int rows;
    private ErrorDetails failure;

    Lists(final Records records, final JSONOptions options) {
        this.records = records;
        this.flatten = options.flatten();
        this.maps = options.expand() ? new ArrayList<>() : null;
        this.fixed = false;
        this.drop = false;
        this.sampled = 0;
    }

    /**
     * Lists of the fixed {@code keys}, a batch's columns: a record's key outside them is dropped with {@code drop},
     * and otherwise fails the record, as a streamed read's sampled schema cannot be widened.
     *
     * @param records how records are flattened
     * @param options the read's options
     * @param keys    the columns, in their order
     * @param drop    whether a key outside them is dropped (a projection, or a caller's schema)
     * @param sampled the records {@code keys} were inferred from
     */
    Lists(final Records records, final JSONOptions options, final List<String> keys, final boolean drop,
            final int sampled) {
        this.records = records;
        this.flatten = options.flatten();
        this.maps = null;
        this.fixed = true;
        this.drop = drop;
        this.sampled = sampled;
        keys.forEach(key -> {
            values.put(key, new ArrayList<>());
            first.put(key, 0);
        });
    }

    /**
     * Whether each record is kept as its map, for a read that expands arrays.
     */
    boolean expands() {
        return maps != null;
    }

    @Override
    public void open() {
        discard();
        keys.clear();
        members.clear();
        seen.clear();
        dropped.clear();
        fresh.clear();
        unknown = null;
        pending = true;
    }

    /**
     * Takes out the values of a record opened and never closed, and the keys it was the first to hold.
     */
    private void discard() {
        if (!pending) {
            return;
        }
        pending = false;
        for (final var list : values.values()) {
            if (list.size() > rows) {
                list.subList(rows, list.size()).clear();
            }
        }
        for (final var key : fresh) {
            values.remove(key);
            first.remove(key);
        }
        fresh.clear();
    }

    @Override
    public void member(final String key, final Object value) {
        if (flatten) {
            // A duplicate key keeps its last value at its first place, as the record's map would, before flattening.
            final var at = seen.putIfAbsent(key, keys.size());
            if (at != null) {
                members.set(at, value);
                return;
            }
            keys.add(key);
            members.add(value);
        } else if (failure == null) {
            put(key, value);
        }
    }

    @Override
    public void close() {
        if (failure == null && flatten) {
            failure = records.flatten(keys, members, this::put);
        }
        if (failure == null && unknown != null) {
            failure = new ErrorDetails(Kind.CORRUPT, "JSON field \"" + unknown + "\" is absent from the schema "
                    + "inferred from the first " + sampled + " record(s); increase sample or use read for whole-file "
                    + "inference");
        }
        rows++;
        pending = false;
    }

    /**
     * Adds {@code record}, decoded whole, as its members would be added.
     */
    void add(final Map<String, Object> record) {
        if (maps == null) {
            open();
            record.forEach(this::member);
            close();
            return;
        }
        if (failure == null && !flatten) {
            maps.add(record);
        } else if (failure == null) {
            final var flat = records.flattened(record);
            if (flat instanceof Ok<Map<String, Object>, ErrorDetails>(var value)) {
                maps.add(value);
            } else {
                failure = flat.error();
            }
        }
        rows++;
    }

    /**
     * Puts {@code value} at {@code key} in the record open; a key it already holds is a collision when flattening,
     * one outside fixed keys as well, though it is not kept.
     */
    private ErrorDetails put(final String key, final Object value) {
        var list = values.get(key);
        if (list == null && fixed) {
            if (!dropped.add(key)) {
                return flatten ? Records.collision(key) : null;
            }
            if (unknown == null && !drop) {
                unknown = key;
            }
            return null;
        }
        if (list == null) {
            list = new ArrayList<>(Collections.nCopies(rows, null));
            values.put(key, list);
            first.put(key, rows);
            fresh.add(key);
        } else if (list.size() > rows) {
            if (flatten) {
                return Records.collision(key);
            }
            list.set(rows, value);
            return null;
        }
        while (list.size() < rows) {
            list.add(null);
        }
        list.add(value);
        return null;
    }

    /**
     * Adds row {@code row} of {@code from}, its values at these lists' keys, as a record of its own.
     *
     * @param from the lists of a sample
     * @param row  the record of {@code from}
     */
    void copy(final Lists from, final int row) {
        values.forEach((key, list) -> {
            while (list.size() < rows) {
                list.add(null);
            }
            list.add(from.value(key, row));
        });
        rows++;
    }

    /**
     * The value at {@code key} in record {@code row}.
     *
     * @param key the key
     * @param row the record, below {@link #rows}
     * @return the value, null when the record lacks the key
     */
    Object value(final String key, final int row) {
        final var list = values.get(key);
        return list == null || row >= list.size() ? null : list.get(row);
    }

    /**
     * The records added.
     *
     * @return the count, the records after a failure among them
     */
    int rows() {
        return rows;
    }

    /**
     * The first collision of a flattened record, which fails the read once its records are counted.
     *
     * @return the failure, or null
     */
    ErrorDetails failure() {
        return failure;
    }

    /**
     * The records kept as maps, for a read that expands arrays.
     *
     * @return the records, flattened when the options say so
     */
    List<Map<String, Object>> records() {
        return maps;
    }

    /**
     * The values of the first {@code count} records, a list a key: each list of {@code count} values, and only the
     * keys those records hold, in the order first seen.
     *
     * @param count the records to keep, at most {@link #rows}
     * @return the lists
     */
    Map<String, List<Object>> values(final int count) {
        final var out = new LinkedHashMap<String, List<Object>>();
        values.forEach((key, list) -> {
            if (first.get(key) >= count) {
                return;
            }
            while (list.size() < count) {
                list.add(null);
            }
            out.put(key, list.size() > count ? list.subList(0, count) : list);
        });
        return out;
    }
}
