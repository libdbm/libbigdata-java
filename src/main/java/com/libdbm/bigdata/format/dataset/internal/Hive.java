package com.libdbm.bigdata.format.dataset.internal;

import com.libdbm.bigdata.core.ColumnBounds;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.core.internal.Partitions;
import com.libdbm.bigdata.storage.Location;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The Hive partitions of a dataset's files. The {@code key=value} directories below the
 * root are columns ({@code =} past the first character, no {@code .} in the key; an ancestor of the root or the file's
 * own name is none), {@code k=} the empty value, {@code __HIVE_DEFAULT_PARTITION__} and {@code null} NULL, other
 * values percent-decoded as UTF-8. A key is typed once over every listed file: INT64 when every value is a canonical
 * integer, else FLOAT64 when every value is a finite number, else BOOLEAN when every value is {@code true} or
 * {@code false}, else STRING; no date is inferred. A file holding a null value types its field as the key does,
 * NULL only for a key with no value anywhere.
 *
 * <p>A scan may add a column of each file's path ({@link #named}), as a key whose value is the path; no file may
 * hold a column of that name.
 *
 * @param values each file's partition values, key to value (null for NULL), in its directories' order
 * @param types  each key's type
 * @param column the column of each file's path, first of the keys, or null for none
 */
public record Hive(List<Map<String, Object>> values, Map<String, DataType> types, String column) {

    /**
     * Copies the values and types.
     *
     * @param values each file's partition values
     * @param types  each key's type
     * @param column the path column, or null
     */
    public Hive {
        values = values.stream().map(map -> Collections.unmodifiableMap(new LinkedHashMap<>(map))).toList();
        types = Collections.unmodifiableMap(new LinkedHashMap<>(types));
    }

    /**
     * The partitions of {@code files} below {@code root}.
     *
     * @param root  the directory partitions are read below
     * @param files the files, each below {@code root} or {@code root} itself
     * @return the partitions, one map a file
     */
    public static Hive of(final Location root, final List<Location> files) {
        return of(Collections.nCopies(files.size(), root), files);
    }

    /**
     * The partitions of {@code files}, each below its own root, typed over them all: the files of a list of paths.
     *
     * @param roots the directory each file's partitions are read below, one a file
     * @param files the files, each below its root or the root itself
     * @return the partitions, one map a file
     */
    public static Hive of(final List<Location> roots, final List<Location> files) {
        Counters.hive();
        final var texts = new ArrayList<Map<String, String>>(files.size());
        for (var i = 0; i < files.size(); i++) {
            final var file = files.get(i);
            final var names = Listing.names(roots.get(i).within(file).orElse(""));
            final var text = new LinkedHashMap<String, String>();
            for (final var segment : names.subList(0, Math.max(names.size() - 1, 0))) {
                final var index = segment.indexOf('=');
                if (index > 0 && segment.substring(0, index).indexOf('.') < 0) {
                    final var value = segment.substring(index + 1);
                    text.put(segment.substring(0, index), Partitions.isNullPath(value) ? null
                            : Partitions.unescape(value));
                }
            }
            texts.add(text);
        }
        final var types = new LinkedHashMap<String, DataType>();
        for (final var text : texts) {
            for (final var key : text.keySet()) {
                types.computeIfAbsent(key, name -> type(texts, name));
            }
        }
        final var values = new ArrayList<Map<String, Object>>(texts.size());
        for (final var text : texts) {
            final var typed = new LinkedHashMap<String, Object>();
            text.forEach((key, value) -> typed.put(key, value == null ? null : switch (types.get(key)) {
                case INT64 -> Long.parseLong(value);
                case FLOAT64 -> Double.parseDouble(value);
                case BOOLEAN -> value.equals("true");
                default -> value;
            }));
            values.add(typed);
        }
        return new Hive(values, types, null);
    }

    /**
     * No partitions for {@code count} files: the scan reads no {@code key=value} directory as a column.
     *
     * @param count the files
     * @return the partitions, one empty map a file
     */
    public static Hive none(final int count) {
        return new Hive(Collections.nCopies(count, Map.of()), Map.of(), null);
    }

    /**
     * These partitions with the STRING column {@code column} first, holding each file's path.
     *
     * @param column the column's name
     * @param paths  each file's path, one a file
     * @return the partitions, or an Err of kind INVALID when a partition key has that name
     */
    public Result<Hive, ErrorDetails> named(final String column, final List<String> paths) {
        if (types.containsKey(column)) {
            return Result.fail(Kind.INVALID, "Option filename adds the column \"" + column + "\", but a partition "
                    + "key of that name is also in the paths; name another column: filename = '<name>'");
        }
        final var named = new LinkedHashMap<String, DataType>();
        named.put(column, DataType.STRING);
        named.putAll(types);
        final var out = new ArrayList<Map<String, Object>>(values.size());
        for (var i = 0; i < values.size(); i++) {
            final var value = new LinkedHashMap<String, Object>();
            value.put(column, paths.get(i));
            value.putAll(values.get(i));
            out.add(value);
        }
        return Result.ok(new Hive(out, named, column));
    }

    /**
     * Ok when every file's partition directories below {@code root} are well formed: a key at two depths of
     * one path with two values, and a value whose escapes are not percent-encoded UTF-8, are INVALID.
     *
     * @param root  the directory partitions are read below
     * @param files the files, each below {@code root} or {@code root} itself
     * @return Ok, or an Err of kind INVALID ({@code Partition key <k> has the values <a> and <b> in <file>}, {@code
     * Partition value <v> of key <k> is not percent-encoded UTF-8 in <file>})
     */
    public static Result<Void, ErrorDetails> check(final Location root, final List<Location> files) {
        for (final var file : files) {
            final var names = Listing.names(root.within(file).orElse(""));
            final var seen = new HashMap<String, String>();
            for (final var segment : names.subList(0, Math.max(names.size() - 1, 0))) {
                final var index = segment.indexOf('=');
                if (index <= 0 || segment.substring(0, index).indexOf('.') >= 0) {
                    continue;
                }
                final var key = segment.substring(0, index);
                final var value = segment.substring(index + 1);
                final var other = seen.putIfAbsent(key, value);
                if (other != null && !other.equals(value)) {
                    return Result.fail(Kind.INVALID, "Partition key " + key + " has the values " + other + " and "
                            + value + " in " + file);
                }
                if (!Partitions.isNullPath(value) && !Partitions.escaped(value)) {
                    return Result.fail(Kind.INVALID, "Partition value " + value + " of key " + key
                            + " is not percent-encoded UTF-8 in " + file);
                }
            }
        }
        return Result.ok(null);
    }

    /**
     * The type of {@code key} over every file's value of it, NULL when no file has one.
     */
    private static DataType type(final List<Map<String, String>> texts, final String key) {
        final var values = texts.stream().map(text -> text.get(key)).filter(value -> value != null).toList();
        if (values.isEmpty()) {
            return DataType.NULL;
        }
        if (values.stream().allMatch(Partitions::integer)) {
            return DataType.INT64;
        }
        if (values.stream().allMatch(Partitions::number)) {
            return DataType.FLOAT64;
        }
        if (values.stream().allMatch(value -> value.equals("true") || value.equals("false"))) {
            return DataType.BOOLEAN;
        }
        return DataType.STRING;
    }

    /**
     * Whether file {@code index} may hold rows {@code filter} keeps, judged by its partition values alone. Exact for a
     * filter on partition columns only, since a file holds one value a key; a term on another column keeps the file.
     *
     * @param filter the dataset's filter, or null for none
     * @param index  the file's place in the listing
     * @return false when the partition values prove the file holds no match
     */
    public boolean keep(final RowFilter filter, final int index) {
        if (filter == null) {
            return true;
        }
        final var bounds = new HashMap<String, ColumnBounds>();
        values.get(index).forEach((key, value) -> bounds.put(key, ColumnBounds.exact(value, null)));
        return filter.keep(bounds);
    }

    /**
     * The partition keys of file {@code index}.
     *
     * @param index the file's place in the listing
     * @return its keys, in its directories' order
     */
    public Set<String> keys(final int index) {
        return values.get(index).keySet();
    }

    /**
     * The fields of file {@code index}'s partition columns, each nullable and of its key's type.
     *
     * @param index the file's place in the listing
     * @return the fields, in its directories' order
     */
    public List<Field> fields(final int index) {
        return values.get(index).keySet().stream().map(key -> Field.of(key, types.get(key))).toList();
    }

    /**
     * {@code table}, the rows of file {@code index}, with its partition columns: a key replaces a file column of its
     * name, as DuckDB reads it.
     *
     * @param table the file's rows
     * @param index the file's place in the listing
     * @return the table, or the failure to build a column
     */
    public Result<Table, ErrorDetails> columns(final Table table, final int index) {
        final var parts = values.get(index);
        if (parts.isEmpty()) {
            return Result.ok(table);
        }
        final var kept = table.schema().names().stream().filter(name -> !parts.containsKey(name)).toList();
        final var selected = kept.size() == table.width() ? Result.<Table, ErrorDetails>ok(table)
                : table.select(kept);
        if (!(selected instanceof Ok<Table, ErrorDetails>(var rows))) {
            return selected;
        }
        return Partitions.constants(rows, fields(index), field -> parts.get(field.name()));
    }
}
