package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.Kernels;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * The LIST, STRUCT and MAP literals, {@code [a, b]}, {@code {'k': v}} and {@code MAP {k: v}}, as calls of three
 * internal functions, as Dart has them: {@code []} of the elements, {@code {}} of each member's name (a string literal)
 * and value in turn, and {@code MAP {}} of each key and value in turn. Elements, and a map's keys and its values, take
 * their common shape ({@link Shapes}); {@link #conform} casts each to it when the call is planned, as it casts the
 * arguments of a nested COALESCE, GREATEST or LEAST to theirs.
 */
public final class Composites {

    /**
     * The functions whose arguments share the result's shape.
     */
    private static final Set<String> SHARED = Set.of("COALESCE", "GREATEST", "LEAST");

    /**
     * {@code [a, b, ...]}.
     */
    public static final String LIST = "[]";
    /**
     * {@code {'k': v, ...}}.
     */
    public static final String STRUCT = "{}";
    /**
     * {@code MAP {k: v, ...}}.
     */
    public static final String MAP = "MAP {}";

    /**
     * The three functions.
     */
    static final List<Builtin> TABLE = List.of(
            new Builtin(LIST, List.of(), 0, Builtin.MANY, Composites::list, Composites::lists),
            new Builtin(STRUCT, List.of(), 2, Builtin.MANY, Composites::struct, Composites::structs),
            new Builtin(MAP, List.of(), 0, Builtin.MANY, Composites::map, Composites::maps));

    private Composites() {
    }

    /**
     * {@code arguments} of a call of {@code name}, each cast to the part of {@code signature} it fills when its shape
     * is not that part's: a list's elements to the element, a map's keys and values to the key and the value, and a
     * nested COALESCE's, GREATEST's or LEAST's arguments to the result. The arguments of any other call are returned
     * as they are.
     *
     * @param name      the call's name, upper case
     * @param arguments the arguments
     * @param signature the call's signature
     * @return the arguments, conformed
     */
    public static List<PhysicalExpression> conform(final String name, final List<PhysicalExpression> arguments,
            final Builtin.Signature signature) {
        if (signature.type().nested() && SHARED.contains(name)) {
            final var shape = Field.of("expr", signature.type(), true).withChildren(signature.children());
            return arguments.stream().map(argument -> Shapes.conform(argument, shape)).toList();
        }
        if (!name.equals(LIST) && !name.equals(MAP)) {
            return arguments;
        }
        final var out = new ArrayList<PhysicalExpression>(arguments.size());
        for (var i = 0; i < arguments.size(); i++) {
            final var target = name.equals(LIST) ? signature.children().getFirst()
                    : signature.children().getFirst().children().get(i % 2);
            out.add(Shapes.conform(arguments.get(i), target));
        }
        return out;
    }

    private static Result<Builtin.Signature, ErrorDetails> list(final String name,
            final List<PhysicalExpression> arguments) {
        return Shapes.common("element", arguments, "The LIST elements").map(element -> new Builtin.Signature(
                DataType.LIST, null, null, List.of(element)));
    }

    private static Result<Builtin.Signature, ErrorDetails> struct(final String name,
            final List<PhysicalExpression> arguments) {
        final var members = new ArrayList<Field>();
        final var seen = new HashSet<String>();
        for (var i = 0; i < arguments.size(); i += 2) {
            final var key = (String) ((PhysicalLiteralExpression) arguments.get(i)).value();
            if (key.isEmpty()) {
                return Result.fail(Kind.INVALID, "A STRUCT member needs a name");
            }
            if (!seen.add(key.toLowerCase(Locale.ROOT))) {
                return Result.fail(Kind.INVALID, "Duplicate struct entry name \"" + key + "\"");
            }
            members.add(Shapes.field(key, arguments.get(i + 1)));
        }
        return Result.ok(new Builtin.Signature(DataType.STRUCT, null, null, members));
    }

    private static Result<Builtin.Signature, ErrorDetails> map(final String name,
            final List<PhysicalExpression> arguments) {
        final var keys = new ArrayList<PhysicalExpression>();
        final var values = new ArrayList<PhysicalExpression>();
        for (var i = 0; i < arguments.size(); i += 2) {
            keys.add(arguments.get(i));
            values.add(arguments.get(i + 1));
        }
        return Shapes.common("key", keys, "The MAP keys").then(key -> Shapes.common("value", values,
                "The MAP values").map(
                        value -> new Builtin.Signature(DataType.MAP, null, null, List.of(Field.nested(
                                "key_value", DataType.STRUCT, List.of(key.withNullable(false), value)).withNullable(
                                        false)))));
    }

    private static List<Column> columns(final PhysicalFunctionExpression call, final Batch batch) {
        final var columns = new ArrayList<Column>(call.arguments().size());
        for (final var argument : call.arguments()) {
            columns.add(Malformed.unwrap(argument.column(batch)));
        }
        return columns;
    }

    private static Result<Column, ErrorDetails> lists(final PhysicalFunctionExpression call, final Batch batch) {
        return Malformed.capture(() -> {
            final var columns = columns(call, batch);
            final var out = new ArrayList<Object>(batch.rows());
            for (var row = 0; row < batch.rows(); row++) {
                final var list = new ArrayList<Object>(columns.size());
                for (final var column : columns) {
                    list.add(column.value(row));
                }
                out.add(Collections.unmodifiableList(list));
            }
            return Malformed.unwrap(Kernels.values("expr", DataType.LIST, out));
        });
    }

    private static Result<Column, ErrorDetails> structs(final PhysicalFunctionExpression call, final Batch batch) {
        return Malformed.capture(() -> {
            final var columns = columns(call, batch);
            final var out = new ArrayList<Object>(batch.rows());
            for (var row = 0; row < batch.rows(); row++) {
                final var struct = new LinkedHashMap<String, Object>();
                for (var i = 0; i < columns.size(); i += 2) {
                    struct.put((String) columns.get(i).value(row), columns.get(i + 1).value(row));
                }
                out.add(Collections.unmodifiableMap(struct));
            }
            return Malformed.unwrap(Kernels.values("expr", DataType.STRUCT, out));
        });
    }

    private static Result<Column, ErrorDetails> maps(final PhysicalFunctionExpression call, final Batch batch) {
        return Malformed.capture(() -> {
            final var columns = columns(call, batch);
            final var out = new ArrayList<Object>(batch.rows());
            for (var row = 0; row < batch.rows(); row++) {
                final var map = new LinkedHashMap<Object, Object>();
                for (var i = 0; i < columns.size(); i += 2) {
                    final var key = columns.get(i).value(row);
                    if (key == null) {
                        throw new Malformed(new ErrorDetails(Kind.INVALID, "Map keys can not be NULL"));
                    }
                    for (final var held : map.keySet()) {
                        if (Kernels.compare(held, key) == 0) {
                            throw new Malformed(new ErrorDetails(Kind.INVALID, "Map keys must be unique"));
                        }
                    }
                    map.put(key, columns.get(i + 1).value(row));
                }
                out.add(Collections.unmodifiableMap(map));
            }
            return Malformed.unwrap(Kernels.values("expr", DataType.MAP, out));
        });
    }
}
