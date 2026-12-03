package com.libdbm.bigdata.format.json;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Doubles;
import com.libdbm.bigdata.util.JSON;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * What the values of one JSON field have shown, for inferring its type as DuckDB's {@code read_json} does: an object is
 * a STRUCT of its keys, or a MAP when its keys are unstable; an array is a LIST; values of different kinds (an object
 * and a number) are JSON text.
 */
final class Shape {

    /**
     * The most distinct keys an object field is a STRUCT of; past it, a MAP, as DuckDB's map_inference_threshold.
     */
    private static final int KEYS = 200;

    /**
     * The average share of a field's objects each key appears in below which the field is a MAP, as DuckDB's
     * field_appearance_threshold.
     */
    private static final double APPEARANCE = 0.1;
    /**
     * The members of the objects, by key, in the order first seen.
     */
    private final Map<String, Shape> keys = new LinkedHashMap<>();
    /**
     * The values added, NULL included: a key's appearances.
     */
    private int count;
    private int scalars;
    private int objects;
    private int arrays;
    private DataType scalar;
    /**
     * Set once the objects hold more than {@link #KEYS} distinct keys: the field is a MAP, and every member goes here,
     * so a field of many keys costs one shape, not one a key.
     */
    private Shape members;
    private Shape element;

    private static DataType common(final DataType current, final DataType found) {
        return current == null || current == found ? found : DataType.inferred(current, found).orElse(DataType.STRING);
    }

    /**
     * {@code fields} and the STRUCT members within them, counted as columns: a LIST's element and a MAP's key and
     * value are not columns of their own.
     */
    static int columns(final List<Field> fields) {
        return fields.stream().mapToInt(field -> 1 + members(field)).sum();
    }

    private static int members(final Field field) {
        return switch (field.type()) {
            case STRUCT -> columns(field.children());
            case LIST -> members(field.children().getFirst());
            case MAP -> members(field.children().getFirst().children().get(1));
            default -> 0;
        };
    }

    /**
     * {@code value}, the decoded JSON of {@code field} at {@code path}, in the form its column holds. A
     * STRUCT's members in its order, a MAP's or LIST's values each in its own form, a number
     * as its type, and an object, an array or a scalar in a text field as JSON text.
     *
     * @return the value, or an Err of kind SCHEMA for a value of another kind, or a STRUCT member the field lacks
     */
    static Result<Object, ErrorDetails> conform(final Object value, final Field field, final String path) {
        try {
            return Result.ok(conformed(value, field, path));
        } catch (final Mismatch mismatch) {
            return Result.fail(Kind.SCHEMA, mismatch.getMessage());
        }
    }

    private static Object conformed(final Object value, final Field field, final String path) {
        if (value == null) {
            return null;
        }
        // A nested field of an explicit schema may come without children: its values are kept.
        if (field.type().nested() && field.children().isEmpty()) {
            return value;
        }
        return switch (field.type()) {
            case STRUCT -> {
                if (!(value instanceof Map<?, ?> object)) {
                    throw mismatch(field, path, "not an object");
                }
                final Set<String> names = field.children().stream().map(Field::name).collect(Collectors.toSet());
                for (final var key : object.keySet()) {
                    if (!names.contains(String.valueOf(key))) {
                        throw mismatch(field, path, "an object with a member \"" + key + "\"");
                    }
                }
                final var out = new LinkedHashMap<String, Object>();
                for (final var child : field.children()) {
                    out.put(child.name(), conformed(object.get(child.name()), child, path + "." + child.name()));
                }
                yield out;
            }
            case MAP -> {
                if (!(value instanceof Map<?, ?> object)) {
                    throw mismatch(field, path, "not an object");
                }
                final var values = field.children().getFirst().children().get(1);
                final var out = new LinkedHashMap<String, Object>();
                object.forEach((key, member) -> out.put(String.valueOf(key), conformed(member, values,
                        path + "." + key)));
                yield out;
            }
            case LIST -> {
                if (!(value instanceof List<?> items)) {
                    throw mismatch(field, path, "not an array");
                }
                final var item = field.children().getFirst();
                final var out = new ArrayList<Object>(items.size());
                for (var index = 0; index < items.size(); index++) {
                    out.add(conformed(items.get(index), item, path + "[" + index + "]"));
                }
                yield out;
            }
            case STRING -> switch (value) {
                case String text -> text;
                case Map<?, ?> ignored -> JSON.write(numbers(value));
                case List<?> ignored -> JSON.write(numbers(value));
                case Double number -> Doubles.text(number);
                default -> value.toString();
            };
            case INT64 -> {
                if (value instanceof Long) {
                    yield value;
                }
                throw mismatch(field, path, "not an integer");
            }
            case FLOAT64 -> switch (value) {
                case Long number -> number.doubleValue();
                case Double number -> number;
                case BigInteger number -> number.doubleValue();
                case Decimal number -> number.toDouble();
                default -> throw mismatch(field, path, "not a number");
            };
            case BOOLEAN -> {
                if (value instanceof Boolean) {
                    yield value;
                }
                throw mismatch(field, path, "not a boolean");
            }
            default -> value;
        };
    }

    /**
     * {@code value} with each exact decimal as the JSON number of its digits, which {@link JSON#write} writes.
     */
    private static Object numbers(final Object value) {
        return switch (value) {
            case Decimal decimal -> new BigDecimal(decimal.unscaled(), decimal.scale());
            case Map<?, ?> object -> {
                final var out = new LinkedHashMap<String, Object>();
                object.forEach((key, member) -> out.put(String.valueOf(key), numbers(member)));
                yield out;
            }
            case List<?> items -> items.stream().map(Shape::numbers).toList();
            case null, default -> value;
        };
    }

    private static Mismatch mismatch(final Field field, final String path, final String found) {
        return new Mismatch("JSON value at \"" + path + "\" is " + found + ", where its column is "
                + field.type().label() + ": pass an explicit schema or a larger sample");
    }

    /**
     * Adds {@code value}, a decoded JSON value.
     */
    void add(final Object value) {
        count++;
        switch (value) {
            case null -> {
            }
            case Map<?, ?> object -> {
                objects++;
                for (final var entry : object.entrySet()) {
                    if (members != null) {
                        members.add(entry.getValue());
                        continue;
                    }
                    keys.computeIfAbsent(String.valueOf(entry.getKey()), key -> new Shape()).add(entry.getValue());
                    if (keys.size() > KEYS) {
                        members = merged();
                        keys.clear();
                    }
                }
            }
            case List<?> items -> {
                arrays++;
                if (element == null) {
                    element = new Shape();
                }
                items.forEach(element::add);
            }
            default -> {
                scalars++;
                final var kind = DataType.of(value);
                scalar = common(scalar, kind.integer() ? DataType.INT64 : kind);
            }
        }
    }

    /**
     * Whether an object appears in the field, at any depth of its arrays.
     */
    boolean nested() {
        return objects > 0 || (element != null && element.nested());
    }

    /**
     * {@code other}'s values added to these, as though each had been {@link #add}ed.
     */
    private void absorb(final Shape other) {
        count += other.count;
        scalars += other.scalars;
        objects += other.objects;
        arrays += other.arrays;
        if (other.scalar != null) {
            scalar = common(scalar, other.scalar);
        }
        if (other.members != null) {
            if (members == null) {
                members = new Shape();
            }
            members.absorb(other.members);
        }
        other.keys.forEach((key, value) -> {
            if (members != null) {
                members.absorb(value);
            } else {
                keys.computeIfAbsent(key, name -> new Shape()).absorb(value);
            }
        });
        if (other.element != null) {
            if (element == null) {
                element = new Shape();
            }
            element.absorb(other.element);
        }
    }

    /**
     * Every member of the objects as one shape: a MAP's values.
     */
    private Shape merged() {
        final var merged = new Shape();
        if (members != null) {
            merged.absorb(members);
        }
        keys.values().forEach(merged::absorb);
        return merged;
    }

    /**
     * The field named {@code name} these values infer: nullable, a DOUBLE where integers and fractions mix.
     */
    Field field(final String name) {
        final var kinds = (scalars > 0 ? 1 : 0) + (objects > 0 ? 1 : 0) + (arrays > 0 ? 1 : 0);
        if (kinds != 1) {
            return Field.of(name, DataType.STRING);
        }
        if (objects > 0) {
            final var appearances = keys.values().stream().mapToLong(key -> key.count).sum();
            if (members != null || keys.isEmpty() || appearances < APPEARANCE * keys.size() * objects) {
                final var pair = Field.nested("key_value", DataType.STRUCT, List.of(
                        Field.of("key", DataType.STRING, false), merged().field("value"))).withNullable(false);
                return Field.nested(name, DataType.MAP, List.of(pair));
            }
            final var children = new ArrayList<Field>(keys.size());
            keys.forEach((key, value) -> children.add(value.field(key)));
            return Field.nested(name, DataType.STRUCT, children);
        }
        if (arrays > 0) {
            return Field.nested(name, DataType.LIST, List.of((element == null ? new Shape() : element)
                    .field("element")));
        }
        return Field.of(name, scalar == DataType.DECIMAL ? DataType.FLOAT64 : scalar);
    }

    /**
     * A value of the wrong kind, caught in {@link #conform} and returned as a SCHEMA Err; it never leaves here.
     */
    private static final class Mismatch extends RuntimeException {

        private static final long serialVersionUID = 1L;

        Mismatch(final String message) {
            super(message, null, false, false);
        }
    }
}
