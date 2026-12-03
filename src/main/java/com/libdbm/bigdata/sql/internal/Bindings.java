package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.planner.Converter;
import com.libdbm.bigdata.sql.parser.Expression;
import com.libdbm.bigdata.sql.parser.Parts;
import com.libdbm.bigdata.sql.parser.Statement;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * The values the parameters of the statement being planned are bound to, by their node, carried as a
 * {@link ScopedValue}. The converter reads a parameter's value here, so a value is a typed
 * literal from the start and never part of the statement's text.
 */
public final class Bindings {

    private static final ScopedValue<Map<Expression.Parameter, Object>> CURRENT = ScopedValue.newInstance();

    private Bindings() {
    }

    /**
     * The current statement's values.
     *
     * @return the values by node, or empty outside a statement
     */
    public static Optional<Map<Expression.Parameter, Object>> current() {
        return CURRENT.isBound() ? Optional.of(CURRENT.get()) : Optional.empty();
    }

    /**
     * Run {@code body} with {@code values} bound.
     *
     * @param <T>    the body's result type
     * @param values the values by node, as {@link #of} gives them
     * @param body   the statement's work
     * @return what {@code body} returns
     */
    public static <T> T run(final Map<Expression.Parameter, Object> values, final Supplier<T> body) {
        return ScopedValue.where(CURRENT, values).call(body::get);
    }

    /**
     * The value of each parameter of {@code statement}, by its node, from {@code parameters}: {@code $n} takes the
     * n-th, and each {@code ?} the next in the text. The forms do not mix, the count must be
     * the statement's, a view takes none, and each value is checked whether or not the plan reads it.
     *
     * @param statement  the parsed statement
     * @param parameters the values, nulls allowed
     * @return the values by node, or INVALID with a message naming the fault
     */
    public static Result<Map<Expression.Parameter, Object>, ErrorDetails> of(final Statement statement,
            final List<?> parameters) {
        final var found = new ArrayList<Expression.Parameter>();
        // An explicit stack, as a tree may be as deep as the parser's limit.
        final var stack = new ArrayDeque<Object>();
        stack.push(statement);
        while (!stack.isEmpty()) {
            final var node = stack.pop();
            if (node instanceof Expression.Parameter parameter) {
                found.add(parameter);
            }
            Parts.of(node).forEach(stack::push);
        }
        final var numbered = found.stream().filter(node -> node.number() != null).toList();
        final var ordered = found.stream().filter(node -> node.number() == null)
                .sorted(Comparator.comparingInt(Expression.Parameter::position)).toList();
        if (!numbered.isEmpty() && !ordered.isEmpty()) {
            return Result.fail(Kind.INVALID, "A statement takes $n parameters or ? parameters, not both");
        }
        final long count = numbered.isEmpty() ? ordered.size()
                : numbered.stream().mapToLong(Expression.Parameter::number).max().orElseThrow();
        if (count != parameters.size()) {
            return Result.fail(Kind.INVALID, "The statement takes " + count + " parameter" + (count == 1 ? "" : "s")
                    + ", not " + parameters.size());
        }
        if (count > 0 && statement instanceof Statement.CreateView) {
            return Result.fail(Kind.INVALID, "A view cannot take parameters");
        }
        for (final var value : parameters) {
            Malformed.unwrap(Converter.parameter(value));
        }
        final var values = new HashMap<Expression.Parameter, Object>();
        for (final var node : numbered) {
            values.put(node, parameters.get(Math.toIntExact(node.number() - 1)));
        }
        for (var i = 0; i < ordered.size(); i++) {
            values.put(ordered.get(i), parameters.get(i));
        }
        return Result.ok(Collections.unmodifiableMap(values));
    }
}
