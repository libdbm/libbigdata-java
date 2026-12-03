package com.libdbm.bigdata.core;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * A named, typed column in a {@link Schema}.
 *
 * <p>Equality covers every attribute: name, type, nullability, metadata, qualifier, children, decimal precision and
 * scale, and field id. {@link #compatible} and {@link #encodes} check only the axes whose mismatch
 * would corrupt data.
 *
 * @param name      the column name
 * @param type      the type of the column's values
 * @param nullable  whether the column may hold nulls
 * @param metadata  free-form key/value annotations
 * @param qualifier the table qualifier (alias) that disambiguates same-named columns from different inputs in a
 *                  join, or null
 * @param children  child fields for nested types: one element field for a list, the members of a struct, the key
 *                  and value of a map; empty for scalars
 * @param precision decimal precision (total digits), or null when not a decimal
 * @param scale     decimal scale (digits after the point), or null when not a decimal
 * @param id        the column field id written into Parquet (used by Iceberg), or null
 */
public record Field(String name, DataType type, boolean nullable, Map<String, Object> metadata, String qualifier,
        List<Field> children, Integer precision, Integer scale, Integer id) {

    /**
     * Validates and copies the components. Throws {@link NullPointerException} for a null {@code name} or
     * {@code type}.
     *
     * @param name      the column name; never null
     * @param type      the type of the column's values; never null
     * @param nullable  whether the column may hold nulls
     * @param metadata  free-form key/value annotations, copied; null reads as empty
     * @param qualifier the table qualifier (alias), or null
     * @param children  child fields for nested types, copied; null reads as empty
     * @param precision decimal precision (total digits), or null when not a decimal
     * @param scale     decimal scale (digits after the point), or null when not a decimal
     * @param id        the column field id written into Parquet, or null
     */
    public Field {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(type, "type");
        metadata = metadata == null || metadata.isEmpty() ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(metadata));
        children = children == null || children.isEmpty() ? List.of() : List.copyOf(children);
    }

    /**
     * A nullable field named {@code name} of {@code type}.
     *
     * @param name the column name
     * @param type the type of the column's values
     * @return an unqualified nullable field with no metadata, children, decimal precision or id
     */
    public static Field of(final String name, final DataType type) {
        return new Field(name, type, true, Map.of(), null, List.of(), null, null, null);
    }

    /**
     * A field named {@code name} of {@code type}, nullable or not.
     *
     * @param name     the column name
     * @param type     the type of the column's values
     * @param nullable whether the column may hold nulls
     * @return an unqualified field with no metadata, children, decimal precision or id
     */
    public static Field of(final String name, final DataType type, final boolean nullable) {
        return new Field(name, type, nullable, Map.of(), null, List.of(), null, null, null);
    }

    /**
     * A nullable decimal field of {@code precision} and {@code scale}.
     *
     * @param name      the column name
     * @param precision total number of digits
     * @param scale     number of digits after the decimal point
     * @return a nullable field of type {@link DataType#DECIMAL}
     */
    public static Field decimal(final String name, final int precision, final int scale) {
        return new Field(name, DataType.DECIMAL, true, Map.of(), null, List.of(), precision, scale, null);
    }

    /**
     * A nullable nested field of {@code type} with {@code children}.
     *
     * @param name     the column name
     * @param type     the nested type, such as a list, struct or map
     * @param children the child fields: one element for a list, the members of a struct, the key and value of a map
     * @return a nullable field holding {@code children}
     */
    public static Field nested(final String name, final DataType type, final List<Field> children) {
        return new Field(name, type, true, Map.of(), null, children, null, null, null);
    }

    private static boolean concatenable(final DataType a, final DataType b) {
        return a == b || a == DataType.NULL || b == DataType.NULL || (a.integer() && b.integer())
                || (a.floating() && b.floating());
    }

    /**
     * The field {@link #json} wrote, or {@link Kind#INVALID} for a malformed map.
     *
     * @param json the map {@link #json} produced; a missing nullable reads as true
     * @return the parsed field, or an Err of kind INVALID for a missing name or type, an unknown type label or a
     * malformed child
     */
    @SuppressWarnings("unchecked")
    public static Result<Field, ErrorDetails> parse(final Map<String, Object> json) {
        if (!(json.get("name") instanceof String name) || !(json.get("type") instanceof String label)) {
            return Result.fail(Kind.INVALID, "Field JSON needs a string name and type: " + json);
        }
        final var parsed = DataType.parse(label);
        if (!(parsed instanceof Ok<DataType, ErrorDetails>(var type))) {
            return parsed.cast();
        }
        final var children = new ArrayList<Field>();
        if (json.get("children") instanceof List<?> list) {
            for (final var child : list) {
                if (!(child instanceof Map<?, ?> map)) {
                    return Result.fail(Kind.INVALID, "Field child is not an object: " + child);
                }
                final var result = parse((Map<String, Object>) map);
                if (!(result instanceof Ok<Field, ErrorDetails>(var field))) {
                    return result;
                }
                children.add(field);
            }
        }
        final var nullable = !(json.get("nullable") instanceof Boolean flag) || flag;
        final var metadata = json.get("metadata") instanceof Map<?, ?> map ? (Map<String, Object>) map
                : Map.<String, Object>of();
        final var qualifier = json.get("qualifier") instanceof String text ? text : null;
        return Result.ok(new Field(name, type, nullable, metadata, qualifier, children, integer(json.get("precision")),
                integer(json.get("scale")), integer(json.get("id"))));
    }

    private static Integer integer(final Object value) {
        return value instanceof Number number ? number.intValue() : null;
    }

    /**
     * This field renamed.
     *
     * @param value the new column name
     * @return a copy with {@code value} as its name and every other component unchanged
     */
    public Field withName(final String value) {
        return new Field(value, type, nullable, metadata, qualifier, children, precision, scale, id);
    }

    /**
     * This field with another type.
     *
     * @param value the new value type
     * @return a copy with {@code value} as its type and every other component unchanged
     */
    public Field withType(final DataType value) {
        return new Field(name, value, nullable, metadata, qualifier, children, precision, scale, id);
    }

    /**
     * This field with another nullability.
     *
     * @param value whether the column may hold nulls
     * @return a copy with {@code value} as its nullability and every other component unchanged
     */
    public Field withNullable(final boolean value) {
        return new Field(name, type, value, metadata, qualifier, children, precision, scale, id);
    }

    /**
     * This field with other metadata.
     *
     * @param value the replacement annotations; null or empty clears them
     * @return a copy with {@code value} as its metadata and every other component unchanged
     */
    public Field withMetadata(final Map<String, Object> value) {
        return new Field(name, type, nullable, value, qualifier, children, precision, scale, id);
    }

    /**
     * This field tagged with table {@code value} as its qualifier (null clears it).
     *
     * @param value the table alias, or null for none
     * @return a copy with {@code value} as its qualifier and every other component unchanged
     */
    public Field withQualifier(final String value) {
        return new Field(name, type, nullable, metadata, value, children, precision, scale, id);
    }

    /**
     * This field with other children.
     *
     * @param value the replacement child fields; null or empty clears them
     * @return a copy with {@code value} as its children and every other component unchanged
     */
    public Field withChildren(final List<Field> value) {
        return new Field(name, type, nullable, metadata, qualifier, value, precision, scale, id);
    }

    /**
     * This field with another decimal precision and scale.
     *
     * @param precision total number of digits, or null for none
     * @param scale     number of digits after the decimal point, or null for none
     * @return a copy with {@code precision} and {@code scale} and every other component unchanged
     */
    public Field withDecimal(final Integer precision, final Integer scale) {
        return new Field(name, type, nullable, metadata, qualifier, children, precision, scale, id);
    }

    /**
     * This field with another field id.
     *
     * @param value the Parquet field id, or null for none
     * @return a copy with {@code value} as its id and every other component unchanged
     */
    public Field withId(final Integer value) {
        return new Field(name, type, nullable, metadata, qualifier, children, precision, scale, value);
    }

    /**
     * Structural compatibility for append, concat and spill: same name, a type {@code Column.concat} combines
     * without a cast (the same type, one integer or one float family, or a column of nulls), matching decimal scale,
     * and recursively compatible children for nested types.
     *
     * @param other the field to combine with this one
     * @return true when the two fields can be concatenated without a cast or data corruption
     */
    public boolean compatible(final Field other) {
        if (!name.equals(other.name) || !concatenable(type, other.type)) {
            return false;
        }
        // Merging unscaled values of different decimal scales corrupts them; precision may differ.
        if (type == DataType.DECIMAL && other.type == DataType.DECIMAL && !Objects.equals(scale, other.scale)) {
            return false;
        }
        if (children.size() != other.children.size()) {
            return false;
        }
        for (var i = 0; i < children.size(); i++) {
            if (!children.get(i).compatible(other.children.get(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Exact encoding compatibility for a streaming write against an already-frozen physical schema: same name, the
     * same type (no widening), matching decimal precision and scale, and recursively exact children. Distinct from
     * {@link #compatible}, which permits width promotion.
     *
     * @param other the frozen physical field to write against
     * @return true when this field encodes exactly as {@code other}
     */
    public boolean encodes(final Field other) {
        if (!name.equals(other.name) || type != other.type) {
            return false;
        }
        if (type == DataType.DECIMAL
                && (!Objects.equals(scale, other.scale) || !Objects.equals(precision, other.precision))) {
            return false;
        }
        if (children.size() != other.children.size()) {
            return false;
        }
        for (var i = 0; i < children.size(); i++) {
            if (!children.get(i).encodes(other.children.get(i))) {
                return false;
            }
        }
        return true;
    }

    @Override
    public String toString() {
        return "Field(" + name + ": " + type.label() + (nullable ? "?" : "") + ")";
    }

    /**
     * This field as a JSON-shaped map; {@link #parse} reads it back.
     *
     * @return a map of name, type label and nullable, plus qualifier, metadata, children, precision, scale and id
     * when set
     */
    public Map<String, Object> json() {
        final var out = new LinkedHashMap<String, Object>();
        out.put("name", name);
        out.put("type", type.label());
        out.put("nullable", nullable);
        if (qualifier != null) {
            out.put("qualifier", qualifier);
        }
        if (!metadata.isEmpty()) {
            out.put("metadata", metadata);
        }
        if (!children.isEmpty()) {
            out.put("children", children.stream().map(Field::json).toList());
        }
        if (precision != null) {
            out.put("precision", precision);
        }
        if (scale != null) {
            out.put("scale", scale);
        }
        if (id != null) {
            out.put("id", id);
        }
        return out;
    }
}
