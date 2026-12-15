package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Kernels;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The functions that read a MAP, as DuckDB 1.5.5 types them: {@code map_extract(m, k)} (and {@code element_at}, its
 * other name) is a LIST of the value at the key {@code k}, empty when there is none; {@code map_contains(m, k)} whether
 * {@code m} has the key, NULL when {@code k} is; {@code map_keys(m)} and {@code map_values(m)} are LISTs of the keys
 * and the values. A key is found by value, as an index finds it ({@link Indexes}). A NULL map is NULL, and a map
 * function of NULL is a LIST of NULLs, or for {@code map_contains} a BOOLEAN.
 */
final class Maps {

    /**
     * The functions.
     */
    static final List<Builtin> TABLE = List.of(
            new Builtin("MAP_EXTRACT", List.of("ELEMENT_AT"), 2, 2, Maps::type, Maps::read),
            new Builtin("MAP_CONTAINS", List.of(), 2, 2, Maps::type, Maps::read),
            new Builtin("MAP_KEYS", List.of(), 1, 1, Maps::type, Maps::read),
            new Builtin("MAP_VALUES", List.of(), 1, 1, Maps::type, Maps::read),
            // `MAP()` is the literal `MAP {}`, read so by the grammar; one argument is no match.
            new Builtin("MAP", List.of(), 1, 2, Maps::built, Maps::build),
            new Builtin("MAP_FROM_ENTRIES", List.of(), 1, 1, Maps::built, Maps::build));

    private Maps() {
    }

    private static Result<Builtin.Signature, ErrorDetails> type(final String name,
            final List<PhysicalExpression> arguments) {
        final var value = arguments.getFirst();
        if (value.type() != DataType.MAP && value.type() != DataType.NULL) {
            return Functions.unmatched(name, arguments, true);
        }
        if (name.equals("MAP_CONTAINS")) {
            return value.type() == DataType.MAP ? Indexes.lookup(value, arguments.get(1)).map(
                    valid -> Builtin.Signature.of(DataType.BOOLEAN))
                    : Result.ok(Builtin.Signature.of(
                            DataType.BOOLEAN));
        }
        if (value.type() == DataType.NULL) {
            return Result.ok(listed(Field.of("element", DataType.NULL, true)));
        }
        final var entry = value.children().getFirst().children();
        return switch (name) {
            case "MAP_KEYS" -> Result.ok(listed(entry.getFirst()));
            case "MAP_VALUES" -> Result.ok(listed(entry.get(1)));
            default -> Indexes.lookup(value, arguments.get(1)).map(valid -> listed(Indexes.item(value)));
        };
    }

    // A LIST of `element`.
    private static Builtin.Signature listed(final Field element) {
        return new Builtin.Signature(DataType.LIST, null, null, List.of(element.withName("element").withNullable(
                true)));
    }

    private static Result<Column, ErrorDetails> read(final PhysicalFunctionExpression call, final Batch batch) {
        return Malformed.capture(() -> {
            final var columns = Indexes.columns(call, batch);
            final var name = call.function().name();
            final var out = new ArrayList<Object>(batch.rows());
            for (var row = 0; row < batch.rows(); row++) {
                if (!(columns.getFirst().value(row) instanceof Map<?, ?> entries)) {
                    out.add(null);
                    continue;
                }
                final var key = columns.size() > 1 ? columns.get(1).value(row) : null;
                out.add(switch (name) {
                    case "MAP_KEYS" -> List.copyOf(entries.keySet());
                    case "MAP_VALUES" -> new ArrayList<>(entries.values());
                    // A NULL key is in no map: NULL, as in DuckDB.
                    case "MAP_CONTAINS" -> key == null ? null : entry(entries, key).isPresent();
                    // A NULL key is in no map: an empty list, as in DuckDB.
                    default -> entry(entries, key).map(found -> {
                        final var listed = new ArrayList<>(1);
                        listed.add(found.getValue());
                        return (Object) listed;
                    }).orElse(List.of());
                });
            }
            return Malformed.unwrap(Kernels.values("expr", call.type(), out));
        });
    }

    /**
     * The type of {@code MAP(keys, values)}, a MAP of the LISTs' element types, and of {@code map_from_entries(l)}, a
     * MAP of the two members of {@code l}'s STRUCT elements, whatever their names. A NULL or empty list's element has
     * the NULL type; {@code map_from_entries(NULL)} is NULL.
     */
    private static Result<Builtin.Signature, ErrorDetails> built(final String name,
            final List<PhysicalExpression> arguments) {
        final var parts = new ArrayList<Field>(2);
        if (name.equals("MAP")) {
            for (final var argument : arguments.size() == 2 ? arguments : List.<PhysicalExpression>of()) {
                element(argument).ifPresent(parts::add);
            }
        } else {
            element(arguments.getFirst()).ifPresent(element -> parts.addAll(element.type() == DataType.NULL
                    ? List.of(element, element) : element.type() == DataType.STRUCT ? element.children() : List.of()));
        }
        if (parts.size() != 2) {
            return Functions.unmatched(name, arguments, true);
        }
        if (name.equals("MAP_FROM_ENTRIES") && arguments.getFirst().type() == DataType.NULL) {
            return Result.ok(Builtin.Signature.of(DataType.NULL));
        }
        return Result.ok(new Builtin.Signature(DataType.MAP, null, null, List.of(Field.nested("key_value",
                DataType.STRUCT, List.of(parts.getFirst().withName("key").withNullable(false), parts.get(1).withName(
                        "value").withNullable(true)))
                .withNullable(false))));
    }

    // The element of a LIST `argument`, of the NULL type for NULL; none for any other type.
    private static Optional<Field> element(final PhysicalExpression argument) {
        return switch (argument.type()) {
            case NULL -> Optional.of(Field.of("element", DataType.NULL, true));
            case LIST -> Optional.of(argument.children().getFirst());
            default -> Optional.empty();
        };
    }

    private static Result<Column, ErrorDetails> build(final PhysicalFunctionExpression call, final Batch batch) {
        return Malformed.capture(() -> {
            final var columns = Indexes.columns(call, batch);
            final var zipped = call.function().name().equals("MAP");
            final var out = new ArrayList<Object>(batch.rows());
            for (var row = 0; row < batch.rows(); row++) {
                if (!(columns.getFirst().value(row) instanceof List<?> first)) {
                    out.add(null);
                    continue;
                }
                if (zipped) {
                    if (!(columns.get(1).value(row) instanceof List<?> values)) {
                        out.add(null);
                        continue;
                    }
                    if (first.size() != values.size()) {
                        throw Malformed.invalid("The map key list does not align with the map value list");
                    }
                    out.add(keyed(first, values));
                } else {
                    // Each entry's first member is the key and its second the value; a NULL entry is a NULL key.
                    final var keys = new ArrayList<Object>(first.size());
                    final var values = new ArrayList<Object>(first.size());
                    for (final var entry : first) {
                        final var members = entry == null ? List.of() : new ArrayList<Object>(((Map<?, ?>) entry)
                                .values());
                        keys.add(members.isEmpty() ? null : members.getFirst());
                        values.add(members.isEmpty() ? null : members.get(1));
                    }
                    out.add(keyed(keys, values));
                }
            }
            return Malformed.unwrap(Kernels.values("expr", call.type(), out));
        });
    }

    // The map of `keys` to `values`; a NULL key or a key given twice is an error, as in DuckDB.
    private static Map<Object, Object> keyed(final List<?> keys, final List<?> values) {
        final var out = new LinkedHashMap<Object, Object>();
        for (var i = 0; i < keys.size(); i++) {
            final var key = keys.get(i);
            if (key == null) {
                throw Malformed.invalid("Map keys can not be NULL");
            }
            if (entry(out, key).isPresent()) {
                throw Malformed.invalid("Map keys must be unique");
            }
            out.put(key, values.get(i));
        }
        return Collections.unmodifiableMap(out);
    }

    // The entry of `entries` at the key equal to `key`, as a comparison finds it; none for a NULL key.
    private static Optional<Map.Entry<?, ?>> entry(final Map<?, ?> entries, final Object key) {
        if (key == null) {
            return Optional.empty();
        }
        for (final var entry : entries.entrySet()) {
            if (Kernels.compare(entry.getKey(), key) == 0) {
                return Optional.of(entry);
            }
        }
        return Optional.empty();
    }
}
