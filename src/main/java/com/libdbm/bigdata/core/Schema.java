package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Columns;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * The schema of a table or DataFrame: its fields in column order, and free-form metadata.
 */
public final class Schema {

    private final List<Field> fields;
    private final Map<String, Object> metadata;
    // Name to first index, so field lookups are O(1); first occurrence wins.
    private final Map<String, Integer> first;
    // Names on more than one field: a bare reference to one is ambiguous.
    private final Set<String> ambiguous;

    /**
     * A schema of {@code fields}. Throws {@link IllegalArgumentException} for a duplicate (qualifier, name) pair: a
     * precondition for code that builds schemas it knows are unique. Use {@link #of} for fields from input.
     *
     * @param fields the fields in column order, copied
     */
    public Schema(final List<Field> fields) {
        this(fields, Map.of());
    }

    /**
     * As {@link #Schema(List)}, with metadata.
     *
     * @param fields   the fields in column order, copied
     * @param metadata free-form key/value annotations, copied
     */
    public Schema(final List<Field> fields, final Map<String, Object> metadata) {
        this.fields = List.copyOf(fields);
        this.metadata = metadata.isEmpty() ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(metadata));
        final var duplicate = duplicate(this.fields);
        if (duplicate != null) {
            throw new IllegalArgumentException("Duplicate field name: " + duplicate);
        }
        final var index = new HashMap<String, Integer>();
        final var seen = new HashSet<String>();
        final var repeated = new HashSet<String>();
        for (var i = 0; i < this.fields.size(); i++) {
            final var name = this.fields.get(i).name();
            index.putIfAbsent(name, i);
            if (!seen.add(name)) {
                repeated.add(name);
            }
        }
        this.first = index;
        this.ambiguous = repeated;
    }

    /**
     * A schema of {@code fields}, or {@link Kind#INVALID} for a duplicate (qualifier, name) pair.
     *
     * @param fields the fields in column order, copied
     * @return the schema with empty metadata, or an Err of kind INVALID for a duplicate (qualifier, name) pair
     */
    public static Result<Schema, ErrorDetails> of(final List<Field> fields) {
        return of(fields, Map.of());
    }

    /**
     * As {@link #of(List)}, with metadata.
     *
     * @param fields   the fields in column order, copied
     * @param metadata free-form key/value annotations, copied
     * @return the schema, or an Err of kind INVALID for a duplicate (qualifier, name) pair
     */
    public static Result<Schema, ErrorDetails> of(final List<Field> fields, final Map<String, Object> metadata) {
        final var duplicate = duplicate(fields);
        if (duplicate != null) {
            return Result.fail(Kind.INVALID, "Duplicate field name: " + duplicate);
        }
        return Result.ok(new Schema(fields, metadata));
    }

    // Uniqueness is on the (qualifier, name) pair, so two joined inputs may each contribute a `name` column as long
    // as they carry distinct aliases.
    private static String duplicate(final List<Field> fields) {
        final var names = new HashSet<String>();
        for (final var field : fields) {
            final var key = field.qualifier() == null ? field.name() : field.qualifier() + "." + field.name();
            if (!names.add(key)) {
                return key;
            }
        }
        return null;
    }

    /**
     * {@code fields}, each qualified by {@code alias}, with a name more than one field has (a join's {@code t.id}
     * and {@code u.id}) numbered from its second occurrence on, {@code id_1}, {@code id_2}, as DuckDB names them
     * ({@link #numbered}): qualified alike, the two would otherwise collide. A departure from the standard, which
     * leaves such a column unnamed.
     *
     * @param fields the input's fields, in column order
     * @param alias  the derived table's alias
     * @return the qualified fields, in the same order
     */
    public static List<Field> scope(final List<Field> fields, final String alias) {
        final var names = numbered(fields.stream().map(Field::name).toList());
        final var out = new ArrayList<Field>(fields.size());
        for (var i = 0; i < fields.size(); i++) {
            out.add(fields.get(i).withName(names.get(i)).withQualifier(alias));
        }
        return out;
    }

    /**
     * {@code names} with each repeat numbered as DuckDB numbers a derived table's columns: the first keeps its name,
     * a later one takes the first of {@code name_1}, {@code name_2}, ... that no name before it has, so {@code x, x,
     * x_1} is {@code x, x_1, x_1_1}, and {@code x, x, x, x_1} is {@code x, x_1, x_2, x_1_1}.
     * Names are compared exactly.
     *
     * @param names the names, in column order
     * @return the numbered names, in the same order
     */
    public static List<String> numbered(final List<String> names) {
        final var used = new HashSet<String>();
        final var counts = new HashMap<String, Integer>();
        final var out = new ArrayList<String>(names.size());
        for (final var name : names) {
            if (used.add(name)) {
                out.add(name);
                continue;
            }
            var count = counts.getOrDefault(name, 0);
            String next;
            do {
                next = name + "_" + ++count;
            } while (!used.add(next));
            counts.put(name, count);
            out.add(next);
        }
        return out;
    }

    /**
     * {@code names} with each repeat renamed as DuckDB renames a file's repeated columns: the first keeps its name, a
     * later one takes {@code name_n}, counting on from how often the name has been seen while that name is taken, so
     * {@code a, a, a_1, A} is {@code a, a_1, a_1_1, A_2}. Names are compared ignoring case. The CSV, Parquet and
     * Arrow readers use it.
     *
     * @param names the names, in column order
     * @return the renamed names, in the same order
     */
    public static List<String> deduplicate(final List<String> names) {
        final var counts = new HashMap<String, Integer>();
        final var out = new ArrayList<String>(names.size());
        for (final var name : names) {
            final var key = name.toLowerCase(Locale.ROOT);
            if (!counts.containsKey(key)) {
                counts.put(key, 1);
                out.add(name);
                continue;
            }
            var candidate = name + "_" + counts.get(key);
            while (counts.containsKey(candidate.toLowerCase(Locale.ROOT))) {
                counts.merge(key, 1, Integer::sum);
                candidate = name + "_" + counts.get(key);
            }
            counts.merge(candidate.toLowerCase(Locale.ROOT), 1, Integer::sum);
            out.add(candidate);
        }
        return out;
    }

    /**
     * As {@link #infer(List, boolean, int)}, nullable, sampling 100 records.
     *
     * @param records the records as column name to value maps
     * @return the inferred schema, with every field nullable; empty for no records
     */
    public static Schema infer(final List<Map<String, Object>> records) {
        return infer(records, true, 100);
    }

    /**
     * Infer a schema from records. Types come from the first {@code sample} records; keys and nullability from all
     * of them, so a field that first appears (or is first null) beyond the sample is neither dropped nor mistyped as
     * non-null. A field seen only beyond the sample is a string. An integer field is int64 whatever its values, as
     * DuckDB infers one (a narrower width would overflow in arithmetic). A field mixing integers and floats
     * is a decimal of the exact scale and precision of all its values, or float64 when one is not finite. A list
     * field has one element field of the type the sampled lists' elements have in common, a string when they have
     * none; only a {@code byte[]} is binary.
     *
     * @param records  the records as column name to value maps
     * @param nullable true to make every field nullable, false to make a field nullable only when a record lacks it
     *                 or holds null for it
     * @param sample   the number of leading records whose values decide the types
     * @return the inferred schema, fields in first-seen key order; empty for no records
     */
    public static Schema infer(final List<Map<String, Object>> records, final boolean nullable, final int sample) {
        return infer(Columns.lists(records), nullable, sample);
    }

    /**
     * Infer a schema from records held as one list of values a field, as {@link #infer(List, boolean, int)} infers it
     * from the records those lists make: types from the first {@code sample} values of each list, nullability from
     * all of them.
     *
     * @param columns  each field's values in record order, every list of the same length, null where a record lacks
     *                 the field or holds null for it, in first-seen key order
     * @param nullable true to make every field nullable, false to make a field nullable only when a value is null
     * @param sample   the number of leading values whose types decide each field's type
     * @return the inferred schema, fields in the order of {@code columns}; empty for no columns
     */
    public static Schema infer(final Map<String, ? extends List<?>> columns, final boolean nullable,
            final int sample) {
        final var fields = new ArrayList<Field>();
        for (final var entry : columns.entrySet()) {
            final var key = entry.getKey();
            final List<?> values = entry.getValue();
            final var sampled = values.subList(0, Math.min(sample, values.size()));
            DataType type = null;
            for (final var value : sampled) {
                if (value == null) {
                    continue;
                }
                final var kind = DataType.of(value);
                final var found = kind.integer() ? DataType.INT64 : kind;
                type = type == null || type == found ? found : DataType.inferred(type, found).orElse(DataType.STRING);
            }
            var required = true;
            for (final var value : values) {
                if (value == null) {
                    required = false;
                    break;
                }
            }
            if (type == null) {
                type = DataType.STRING;
            }
            if (type == DataType.LIST) {
                // A list's element takes the type every element of every sampled list has in common, as a column of
                // them would.
                final var items = new ArrayList<Object>();
                sampled.forEach(value -> {
                    if (value instanceof List<?> list) {
                        items.addAll(list);
                    }
                });
                fields.add(Field.nested(key, type, List.of(element(items))).withNullable(nullable || !required));
                continue;
            }
            Integer precision = null;
            Integer scale = null;
            if (type == DataType.DECIMAL) {
                final var meta = Conversions.infer(values);
                if (meta.isEmpty()) {
                    type = DataType.FLOAT64;
                } else {
                    precision = meta.get().precision();
                    scale = meta.get().scale();
                }
            }
            fields.add(new Field(key, type, nullable || !required, Map.of(), null, List.of(), precision, scale,
                    null));
        }
        return new Schema(fields);
    }

    /**
     * The element field of a list inferred from {@code items}, every element of every sampled list: their common type,
     * as {@link #infer} widens a column (a list among them a nested list), a string when they have none, and nullable.
     */
    private static Field element(final List<Object> items) {
        DataType type = null;
        for (final var item : items) {
            if (item == null) {
                continue;
            }
            final var kind = DataType.of(item);
            final var found = kind.integer() ? DataType.INT64 : kind;
            type = type == null || type == found ? found : DataType.inferred(type, found).orElse(DataType.STRING);
        }
        final var resolved = type == null ? DataType.STRING : type;
        if (resolved == DataType.LIST) {
            final var inner = new ArrayList<Object>();
            items.forEach(item -> {
                if (item instanceof List<?> list) {
                    inner.addAll(list);
                }
            });
            return Field.nested("element", DataType.LIST, List.of(element(inner)));
        }
        if (resolved == DataType.DECIMAL) {
            final var meta = Conversions.infer(items);
            return meta.isEmpty() ? Field.of("element", DataType.FLOAT64)
                    : Field.decimal("element", meta.get().precision(), meta.get().scale());
        }
        return Field.of("element", resolved);
    }

    /**
     * The schema {@link #json} wrote, or {@link Kind#INVALID} for a malformed map.
     *
     * @param json the map {@link #json} produced
     * @return the parsed schema, or an Err of kind INVALID for a missing fields list, a malformed field or a
     * duplicate field name
     */
    @SuppressWarnings("unchecked")
    public static Result<Schema, ErrorDetails> parse(final Map<String, Object> json) {
        if (!(json.get("fields") instanceof List<?> list)) {
            return Result.fail(Kind.INVALID, "Schema JSON needs a fields list");
        }
        final var parsed = new ArrayList<Field>();
        for (final var item : list) {
            if (!(item instanceof Map<?, ?> map)) {
                return Result.fail(Kind.INVALID, "Schema field is not an object: " + item);
            }
            final var field = Field.parse((Map<String, Object>) map);
            if (!(field instanceof Ok<Field, ErrorDetails>(var value))) {
                return field.cast();
            }
            parsed.add(value);
        }
        final var metadata = json.get("metadata") instanceof Map<?, ?> map ? (Map<String, Object>) map
                : Map.<String, Object>of();
        return of(parsed, metadata);
    }

    /**
     * The fields, in column order.
     *
     * @return an unmodifiable list of the fields
     */
    public List<Field> fields() {
        return fields;
    }

    /**
     * Free-form key/value annotations carried with the schema.
     *
     * @return an unmodifiable map, empty when there are none
     */
    public Map<String, Object> metadata() {
        return metadata;
    }

    /**
     * The number of fields.
     *
     * @return the field count, zero for an empty schema
     */
    public int size() {
        return fields.size();
    }

    /**
     * The field at {@code index}.
     *
     * @param index the zero-based column position, below {@link #size}
     * @return the field at that position
     */
    public Field get(final int index) {
        return fields.get(index);
    }

    /**
     * The index of the field named {@code name} whose qualifier is {@code qualifier} (null for a bare reference), -1
     * when absent, or {@link Kind#INVALID} when a bare name matches more than one field.
     *
     * <p>{@code strict} controls an unknown qualifier (one no field carries). The default falls back to a bare match:
     * required at runtime, where a spilled batch re-read has lost its qualifiers, so an operator resolving a join key
     * by its original qualifier still finds it by name. {@code strict} is for the plan-time binding check, where an
     * unknown qualifier is a user error (a mistyped alias).
     *
     * @param name      the column name
     * @param qualifier the table alias the reference carries, or null for a bare reference
     * @param strict    true to return -1 for an unknown qualifier, false to fall back to a bare match
     * @return the field index or -1, or an Err of kind INVALID when a bare name is ambiguous
     */
    public Result<Integer, ErrorDetails> resolve(final String name, final String qualifier, final boolean strict) {
        if (qualifier != null) {
            var known = false;
            for (var i = 0; i < fields.size(); i++) {
                final var field = fields.get(i);
                if (qualifier.equals(field.qualifier())) {
                    known = true;
                    if (field.name().equals(name)) {
                        return Result.ok(i);
                    }
                }
            }
            return known || strict ? Result.ok(-1) : resolve(name);
        }
        return resolve(name);
    }

    /**
     * As {@link #resolve(String, String, boolean)} for a bare reference.
     *
     * @param name the column name
     * @return the index of the field or -1 when absent, or an Err of kind INVALID when more than one field has the
     * name
     */
    public Result<Integer, ErrorDetails> resolve(final String name) {
        if (ambiguous.contains(name)) {
            return Result.fail(Kind.INVALID, "Ambiguous column \"" + name + "\" (qualify it, e.g. alias." + name + ")");
        }
        return Result.ok(first.getOrDefault(name, -1));
    }

    /**
     * A copy with every field tagged with table {@code alias} as its qualifier.
     *
     * @param alias the table alias; null clears every qualifier
     * @return a schema of the qualified fields, with the same metadata
     */
    public Schema qualify(final String alias) {
        return new Schema(fields.stream().map(field -> field.withQualifier(alias)).toList(), metadata);
    }

    /**
     * A copy with every field qualified by {@code alias}, as a derived table, CTE, view or frame read under that
     * alias names its input's columns. See {@link #scope(List, String)}.
     *
     * @param alias the derived table's alias
     * @return a schema of the qualified fields, each name unique, with the same metadata
     */
    public Schema scope(final String alias) {
        return new Schema(scope(fields, alias), metadata);
    }

    /**
     * The first field named {@code name}, if any.
     *
     * @param name the column name, matched regardless of qualifier
     * @return the first such field, or empty when none has the name
     */
    public Optional<Field> field(final String name) {
        final var index = first.get(name);
        return index == null ? Optional.empty() : Optional.of(fields.get(index));
    }

    /**
     * The index of the first field named {@code name}, or -1.
     *
     * @param name the column name, matched regardless of qualifier
     * @return the zero-based index of the first such field, or -1 when none has the name
     */
    public int index(final String name) {
        return first.getOrDefault(name, -1);
    }

    /**
     * Whether a field is named {@code name}.
     *
     * @param name the column name, matched regardless of qualifier
     * @return true when at least one field has the name
     */
    public boolean has(final String name) {
        return first.containsKey(name);
    }

    /**
     * The field names, in column order.
     *
     * @return the names without qualifiers; a repeated name appears once per field
     */
    public List<String> names() {
        return fields.stream().map(Field::name).toList();
    }

    /**
     * The fields named {@code names}, in that order, or {@link Kind#INVALID} for a name not in this schema.
     *
     * @param names the column names to keep, each a bare name of one field
     * @return the projected schema with the same metadata, or an Err of kind INVALID for an unknown name, a name more
     * than one field carries ({@link #resolve(String)}), or a duplicate in {@code names}
     */
    public Result<Schema, ErrorDetails> select(final List<String> names) {
        final var selected = new ArrayList<Field>();
        for (final var name : names) {
            final var resolved = resolve(name);
            if (!(resolved instanceof Ok<Integer, ErrorDetails>(var index))) {
                return resolved.cast();
            }
            if (index < 0) {
                return Result.fail(Kind.INVALID, "Field not found: " + name);
            }
            selected.add(fields.get(index));
        }
        return of(selected, metadata);
    }

    /**
     * This schema with fields renamed by {@code renames}, or {@link Kind#INVALID} if that duplicates a name.
     *
     * @param renames old name to new name; fields not in the map keep their names
     * @return the renamed schema, or an Err of kind INVALID when the renames produce a duplicate
     */
    public Result<Schema, ErrorDetails> rename(final Map<String, String> renames) {
        final var renamed = fields.stream().map(field -> {
            final var target = renames.get(field.name());
            return target == null ? field : field.withName(target);
        }).toList();
        return of(renamed, metadata);
    }

    /**
     * This schema with {@code field} appended, or {@link Kind#INVALID} if one already has its name.
     *
     * @param field the field to add as the last column
     * @return the extended schema, or an Err of kind INVALID when a field already has that name
     */
    public Result<Schema, ErrorDetails> add(final Field field) {
        if (has(field.name())) {
            return Result.fail(Kind.INVALID, "Field already exists: " + field.name());
        }
        final var added = new ArrayList<>(fields);
        added.add(field);
        return Result.ok(new Schema(added, metadata));
    }

    /**
     * Whether every field is {@link Field#compatible} with the field at the same position of {@code other}.
     *
     * @param other the schema to combine with this one
     * @return true when both have the same number of fields and each pair is compatible
     */
    public boolean compatible(final Schema other) {
        if (fields.size() != other.fields.size()) {
            return false;
        }
        for (var i = 0; i < fields.size(); i++) {
            if (!fields.get(i).compatible(other.fields.get(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether every field {@link Field#encodes} as the field at the same position of {@code other}.
     *
     * @param other the frozen physical schema to write against
     * @return true when both have the same number of fields and each pair encodes exactly
     */
    public boolean encodes(final Schema other) {
        if (fields.size() != other.fields.size()) {
            return false;
        }
        for (var i = 0; i < fields.size(); i++) {
            if (!fields.get(i).encodes(other.fields.get(i))) {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean equals(final Object other) {
        return this == other || other instanceof Schema schema && fields.equals(schema.fields);
    }

    @Override
    public int hashCode() {
        return fields.hashCode();
    }

    @Override
    public String toString() {
        final var out = new StringBuilder("Schema(\n");
        for (final var field : fields) {
            out.append("  ").append(field).append('\n');
        }
        return out.append(')').toString();
    }

    /**
     * This schema as a JSON-shaped map; {@link #parse} reads it back.
     *
     * @return a map with a fields list of {@link Field#json} maps, plus metadata when not empty
     */
    public Map<String, Object> json() {
        final var out = new LinkedHashMap<String, Object>();
        out.put("fields", fields.stream().map(Field::json).toList());
        if (!metadata.isEmpty()) {
            out.put("metadata", metadata);
        }
        return out;
    }
}
