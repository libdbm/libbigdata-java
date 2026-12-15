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
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Indexing, {@code x[i]}, {@code x[a:b]} or {@code x[a:b:s]} and {@code x.k}, as calls of internal functions, as
 * Dart has them: {@code [i]} of the value and the index, {@code [:]} of the value, the bounds, the step when written,
 * and whether each bound was omitted (two boolean literals the parser adds), and {@code .} (or {@code ().} for a value
 * written in parentheses) of the value and the name. A LIST is indexed by its elements and text by its characters, as
 * DuckDB 1.5.5 bounds them; a STRUCT by its members' names, regardless of case; a MAP by its keys, the keys and the
 * index compared in the type both take.
 */
public final class Indexes {

    /**
     * {@code x[i]}.
     */
    public static final String ELEMENT = "[i]";
    /**
     * {@code x[a:b]} and {@code x[a:b:s]}.
     */
    public static final String SLICE = "[:]";

    /**
     * {@code x.k}.
     */
    public static final String MEMBER = ".";
    /**
     * {@code (x).k}.
     */
    public static final String ENCLOSED = "().";

    /**
     * The functions.
     */
    static final List<Builtin> TABLE = List.of(
            new Builtin(MEMBER, List.of(ENCLOSED), 2, 2, Indexes::member, Indexes::elements),
            // Looked up by its upper-case name.
            new Builtin(ELEMENT.toUpperCase(Locale.ROOT), List.of(), 2, 2, Indexes::element, Indexes::elements),
            new Builtin(SLICE, List.of(), 5, 6, Indexes::slice, Indexes::slices),
            // DuckDB's names of an index: `list_extract(l, i)` is `l[i]` and `struct_extract(s, 'k')` is `s['k']`.
            new Builtin("LIST_EXTRACT", List.of(), 2, 2, extracting(Set.of(DataType.LIST, DataType.STRING)),
                    Indexes::elements),
            new Builtin("STRUCT_EXTRACT", List.of(), 2, 2, extracting(Set.of(DataType.STRUCT)), Indexes::elements));

    /**
     * The names whose STRUCT member or MAP key {@link #conform} reads as an index's.
     */
    private static final Set<String> KEYED = Set.of(MEMBER, ENCLOSED, ELEMENT.toUpperCase(Locale.ROOT),
            "LIST_EXTRACT", "STRUCT_EXTRACT", "MAP_EXTRACT", "ELEMENT_AT", "MAP_CONTAINS");

    // The least BIGINT, which has no negation.
    private static final long LEAST = Long.MIN_VALUE;

    private Indexes() {
    }

    /**
     * {@code arguments} of a slice, its decimal and DOUBLE bounds cast to BIGINT, as DuckDB casts them; the arguments
     * of any other call as they are.
     *
     * @param name      the call's name
     * @param arguments the arguments
     * @return the arguments, conformed
     */
    public static List<PhysicalExpression> conform(final String name, final List<PhysicalExpression> arguments) {
        final var type = arguments.isEmpty() ? DataType.NULL : arguments.getFirst().type();
        if (KEYED.contains(name) && (type == DataType.STRUCT || type == DataType.MAP)) {
            final var value = arguments.getFirst();
            final var index = arguments.get(1);
            if (type == DataType.STRUCT) {
                return index instanceof PhysicalLiteralExpression(var key, var _, var _, var _)
                        && key instanceof String text
                                ? List.of(value, new PhysicalLiteralExpression(named(value, text).name(),
                                        DataType.STRING))
                                : arguments;
            }
            final var lookup = Malformed.unwrap(lookup(value, index));
            final var field = Shapes.field("expr", value);
            final var entry = field.children().getFirst();
            final var shape = field.withChildren(List.of(entry.withChildren(List.of(lookup.key(), entry.children()
                    .get(1)))));
            return List.of(Shapes.conform(value, shape), lookup.probe().type() == DataType.NULL ? lookup.probe()
                    : Shapes.conform(lookup.probe(), lookup.key()));
        }
        if (!name.equals(SLICE)) {
            return arguments;
        }
        final var out = new ArrayList<PhysicalExpression>(arguments);
        for (var i = 1; i <= 2; i++) {
            final var bound = out.get(i);
            if (bound.type() == DataType.DECIMAL || bound.type() == DataType.FLOAT64) {
                out.set(i, Malformed.unwrap(PhysicalCastExpression.of(bound, DataType.INT64, null, null, false)));
            }
        }
        return out;
    }

    // An index: an integer, a NULL, or for a slice's bound a decimal or DOUBLE, cast to BIGINT.
    private static Result<Void, ErrorDetails> position(final PhysicalExpression bound, final boolean slice) {
        final var type = bound.type();
        if (type.integer() || type == DataType.NULL || slice && (type == DataType.DECIMAL
                || type == DataType.FLOAT64)) {
            return Result.ok(null);
        }
        return Result.fail(Kind.INVALID, "An index is an integer, not " + Shapes.label(Shapes.field("index", bound)));
    }

    /**
     * The rule of a function that is an index of a value of the types {@code takes}, or of NULL; any other value is no
     * match ({@code No function matches struct_extract(list(int32), int32)}).
     */
    private static Builtin.Rule extracting(final Set<DataType> takes) {
        return (name, arguments) -> {
            final var type = arguments.getFirst().type();
            if (type != DataType.NULL && !takes.contains(type)) {
                return Functions.unmatched(name, arguments, true);
            }
            return element(name, arguments);
        };
    }

    private static Result<Builtin.Signature, ErrorDetails> element(final String name,
            final List<PhysicalExpression> arguments) {
        final var value = arguments.getFirst();
        final var index = arguments.get(1);
        return switch (value.type()) {
            // As DuckDB binds array_extract of NULL: text, unless the key is a string (a struct's member).
            case NULL -> Result.ok(Builtin.Signature.of(index.type() == DataType.STRING ? DataType.NULL
                    : DataType.STRING));
            case STRING -> position(index, false).map(valid -> Builtin.Signature.of(DataType.STRING));
            case STRUCT -> keyed(value, index);
            case MAP -> lookup(value, index).map(valid -> Builtin.Signature.of(item(value)));
            case LIST -> position(index, false).map(valid -> Builtin.Signature.of(value.children().getFirst()));
            default -> Result.fail(Kind.INVALID, "Cannot index a value of type " + Shapes.label(Shapes.field("value",
                    value)));
        };
    }

    /**
     * {@code x.k}: a STRUCT's member, a MAP's value at the key {@code 'k'}; NULL of a NULL.
     */
    private static Result<Builtin.Signature, ErrorDetails> member(final String name,
            final List<PhysicalExpression> arguments) {
        final var value = arguments.getFirst();
        final var key = (String) ((PhysicalLiteralExpression) arguments.get(1)).value();
        return switch (value.type()) {
            case NULL -> Result.ok(Builtin.Signature.of(DataType.NULL));
            case STRUCT -> Malformed.capture(() -> Builtin.Signature.of(named(value, key)));
            case MAP -> lookup(value, arguments.get(1)).map(valid -> Builtin.Signature.of(item(value)));
            default -> Result.fail(Kind.INVALID, "Cannot extract field " + key + " from a value of type "
                    + Shapes.label(Shapes.field("value", value)) + ": it is not a struct or a map");
        };
    }

    // `s[k]`: a STRUCT's member named by a string literal; NULL of a NULL key.
    private static Result<Builtin.Signature, ErrorDetails> keyed(final PhysicalExpression value,
            final PhysicalExpression index) {
        if (index instanceof PhysicalLiteralExpression(var key, var _, var _, var _)) {
            if (key == null) {
                return Result.ok(Builtin.Signature.of(DataType.NULL));
            }
            if (key instanceof String text) {
                return Malformed.capture(() -> Builtin.Signature.of(named(value, text)));
            }
        }
        if (index.type().integer()) {
            return Result.fail(Kind.INVALID, "struct_extract with an integer key can only be used on unnamed "
                    + "structs, use a string key instead");
        }
        return Result.fail(Kind.INVALID, "Key name for struct_extract needs to be a constant string");
    }

    // The member of the STRUCT `value` named `key`, regardless of case.
    private static Field named(final PhysicalExpression value, final String key) {
        return value.children().stream().filter(member -> member.name().equalsIgnoreCase(key)).findFirst()
                .orElseThrow(() -> new Malformed(new ErrorDetails(Kind.INVALID, "Could not find key \"" + key
                        + "\" in struct")));
    }

    // The value field of the MAP `value`.
    static Field item(final PhysicalExpression value) {
        return value.children().getFirst().children().get(1);
    }

    /**
     * A MAP lookup: the keys' shape the map and the index are compared in, and the index as it is compared.
     *
     * @param key   the keys' shape
     * @param probe the index, a string literal cast to the keys' type
     */
    record Lookup(Field key, PhysicalExpression probe) {
    }

    /**
     * The lookup of {@code index} in {@code value}, a MAP, as DuckDB 1.5.5 binds it: a string literal is cast to the
     * keys' type ({@code MAP {1: 2}['1']} is 2), text that is no literal is not, and the keys and the index compared
     * in the type both take; INVALID when there is none.
     */
    static Result<Lookup, ErrorDetails> lookup(final PhysicalExpression value,
            final PhysicalExpression index) {
        final var key = value.children().getFirst().children().getFirst();
        final var cast = index instanceof PhysicalLiteralExpression(var text, var _, var _, var _)
                && text instanceof String && key.type() != DataType.STRING
                        ? PhysicalCastExpression.of(index, key
                                .type(), key.precision(), key.scale(), false, key.children())
                        : Result.<PhysicalExpression, ErrorDetails>ok(index);
        return cast.then(probe -> {
            final var common = Shapes.common(key, Shapes.field("key", probe));
            if (common == null) {
                return Result.fail(Kind.INVALID, "A MAP key of type " + Shapes.label(Shapes.field("key", probe))
                        + " has no type in common with the map's keys, " + Shapes.label(key));
            }
            return Result.ok(new Lookup(common.withName(key.name()).withNullable(false), probe));
        });
    }

    private static Result<Builtin.Signature, ErrorDetails> slice(final String name,
            final List<PhysicalExpression> arguments) {
        final var value = arguments.getFirst();
        final var type = value.type();
        if (type == DataType.NULL) {
            return Result.ok(Builtin.Signature.of(DataType.NULL));
        }
        if (type != DataType.LIST && type != DataType.STRING) {
            return Result.fail(Kind.INVALID, "Cannot slice a value of type " + Shapes.label(Shapes.field("value",
                    value)));
        }
        final var stepped = arguments.size() == 6;
        final var checked = position(arguments.get(1), true).then(valid -> position(arguments.get(2), true)).then(
                valid -> stepped ? position(arguments.get(3), false) : Result.<Void, ErrorDetails>ok(null));
        if (!checked.ok()) {
            return checked.cast();
        }
        if (stepped && type == DataType.STRING) {
            return Result.fail(Kind.INVALID, "Slice with steps has not been implemented for string types");
        }
        return Result.ok(Builtin.Signature.of(value));
    }

    static List<Column> columns(final PhysicalFunctionExpression call, final Batch batch) {
        final var columns = new ArrayList<Column>(call.arguments().size());
        for (final var argument : call.arguments()) {
            columns.add(Malformed.unwrap(argument.column(batch)));
        }
        return columns;
    }

    private static Result<Column, ErrorDetails> elements(final PhysicalFunctionExpression call, final Batch batch) {
        return Malformed.capture(() -> {
            final var columns = columns(call, batch);
            final var out = new ArrayList<Object>(batch.rows());
            for (var row = 0; row < batch.rows(); row++) {
                final var value = columns.getFirst().value(row);
                final var index = columns.get(1).value(row);
                if (value == null || index == null) {
                    out.add(null);
                    continue;
                }
                if (value instanceof Map<?, ?> members) {
                    out.add(call.arguments().getFirst().type() == DataType.STRUCT ? members.get(index)
                            : found(members, index));
                    continue;
                }
                final var at = ((Number) index).longValue();
                if (value instanceof String text) {
                    final var found = element(text.codePoints().boxed().toList(), at);
                    out.add(found == null ? "" : Character.toString(found));
                } else {
                    out.add(element((List<?>) value, at));
                }
            }
            return Malformed.unwrap(Kernels.values("expr", call.type(), out));
        });
    }

    private static Result<Column, ErrorDetails> slices(final PhysicalFunctionExpression call, final Batch batch) {
        return Malformed.capture(() -> {
            final var columns = columns(call, batch);
            final var stepped = columns.size() == 6;
            final var first = (Boolean) ((PhysicalLiteralExpression) call.arguments().get(stepped ? 4 : 3)).value();
            final var last = (Boolean) ((PhysicalLiteralExpression) call.arguments().get(stepped ? 5 : 4)).value();
            final var out = new ArrayList<Object>(batch.rows());
            for (var row = 0; row < batch.rows(); row++) {
                final var value = columns.getFirst().value(row);
                final var begin = columns.get(1).value(row);
                final var end = columns.get(2).value(row);
                final var step = stepped ? columns.get(3).value(row) : 1L;
                if (value == null || begin == null || end == null || step == null) {
                    out.add(null);
                    continue;
                }
                final var from = ((Number) begin).longValue();
                final var to = ((Number) end).longValue();
                if (value instanceof String text) {
                    final var points = text.codePoints().toArray();
                    final var bounds = clamped(points.length, from, to);
                    out.add(new String(points, bounds[0], bounds[1] - bounds[0]));
                } else if (stepped) {
                    out.add(stepped((List<?>) value, from, to, ((Number) step).longValue(), first, last));
                } else {
                    final var items = (List<?>) value;
                    final var bounds = clamped(items.size(), from, to);
                    out.add(Collections.unmodifiableList(new ArrayList<>(items.subList(bounds[0], bounds[1]))));
                }
            }
            return Malformed.unwrap(Kernels.values("expr", call.type(), out));
        });
    }

    // The value of `entries` at the key equal to `key`, as a comparison finds it, or null.
    static Object found(final Map<?, ?> entries, final Object key) {
        for (final var entry : entries.entrySet()) {
            if (Kernels.compare(entry.getKey(), key) == 0) {
                return entry.getValue();
            }
        }
        return null;
    }

    /**
     * {@code items}' element at {@code index}, from 1, from the end when negative; null when there is none (0 or past
     * either end).
     */
    private static <T> T element(final List<T> items, final long index) {
        final var count = items.size();
        if (index > 0 && index <= count) {
            return items.get((int) index - 1);
        }
        if (index < 0 && index >= -count) {
            return items.get((int) (count + index));
        }
        return null;
    }

    /**
     * The positions a slice of {@code count} elements from {@code begin} to {@code end} takes, as DuckDB 1.5.5's
     * {@code array_slice} bounds them: the first and the one past the last. From 1, both ends included, 0 the start; a
     * negative bound counts from the end (-1 the last, so {@code [:-1]} is every element); a bound past either end
     * stops there; an end before the begin is empty.
     */
    private static int[] clamped(final int count, final long begin, final long end) {
        var start = begin == 0 || begin == LEAST ? begin : begin - 1;
        // Compared, never negated: the least BIGINT has no negation.
        if (start < -count && end < -count) {
            return new int[]{0, 0};
        }
        if (start < -count) {
            start = 0;
        }
        start = start < 0 ? count + start + 1 : Math.min(start, count);
        final var stop = Math.max(start, end < 0 ? count + end + 1 : Math.min(end, count));
        return new int[]{(int) start, (int) stop};
    }

    /**
     * {@code items} from {@code begin} to {@code end} by {@code step}, as DuckDB 1.5.5's {@code array_slice} with a
     * step takes them: the bounds as {@link #clamped} reads them, every step-th element from the first, or with a
     * negative step from the last back to the first ({@code [5:1:-2]} of five is the fifth, the third and the first).
     * A negative step swaps the bounds, so an omitted begin ({@code first}) is the end and an omitted end
     * ({@code last}) the start. A zero step is INVALID when the bounds hold an element.
     */
    private static List<Object> stepped(final List<?> items, final long begin, final long end, final long step,
            final boolean first, final boolean last) {
        final var count = items.size();
        final var from = step < 0 ? last ? 0 : end : first ? 0 : begin;
        final var to = step < 0 ? first ? count : begin : last ? count : end;
        final var bounds = clamped(count, from, to);
        final var span = bounds[1] - bounds[0];
        if (span == 0) {
            return List.of();
        }
        if (step == 0) {
            throw new Malformed(new ErrorDetails(Kind.INVALID, "Slice step cannot be zero"));
        }
        // The least BIGINT's magnitude passes any span.
        final long magnitude = step == LEAST ? span : Math.abs(step);
        final var length = magnitude >= span ? 1 : (int) ((span + magnitude - 1) / magnitude);
        final var out = new ArrayList<Object>(length);
        for (var i = 0; i < length; i++) {
            out.add(step > 0 ? items.get((int) (bounds[0] + i * magnitude)) : items.get((int) (bounds[1] - 1
                    - i * magnitude)));
        }
        return Collections.unmodifiableList(out);
    }
}
