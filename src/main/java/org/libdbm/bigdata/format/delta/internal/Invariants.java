package org.libdbm.bigdata.format.delta.internal;

import org.libdbm.bigdata.core.Err;
import org.libdbm.bigdata.core.Field;
import org.libdbm.bigdata.core.Schema;
import org.libdbm.bigdata.core.internal.Malformed;
import org.libdbm.bigdata.scan.Invariant;
import org.libdbm.bigdata.util.JSON;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The Delta {@code delta.invariants} a schema declares. Delta stores each in its
 * field's metadata as a JSON string wrapping the expression, {@code {"expression":{"expression":"id > 0"}}}; some
 * writers nest it one level less ({@code {"expression":"id > 0"}}), so both are read. Anything else throws a CORRUPT
 * {@link Malformed}: guessing at a predicate could enforce something the table never declared.
 */
public final class Invariants {

    /**
     * The field metadata key holding an invariant.
     */
    public static final String KEY = "delta.invariants";

    private Invariants() {
    }

    /**
     * The invariants {@code schema}'s fields declare, in field order, a nested one (a STRUCT member's) under its
     * dotted path ({@code s.a}), which no evaluator can check yet.
     *
     * @param schema the log's schema
     * @return the invariants
     * @throws Malformed CORRUPT for an invariant that is not JSON, or not of the expected shape
     */
    public static List<Invariant> parse(final Schema schema) {
        final var found = new ArrayList<Invariant>();
        walk(schema.fields(), "", found);
        return found;
    }

    /**
     * Whether {@code invariant} is declared by a nested column, which cannot be evaluated yet.
     */
    public static boolean nested(final Invariant invariant) {
        return invariant.column().contains(".");
    }

    private static void walk(final List<Field> fields, final String prefix, final List<Invariant> found) {
        for (final var field : fields) {
            final var name = prefix + field.name();
            final var raw = field.metadata().get(KEY);
            if (raw != null) {
                found.add(new Invariant(name, predicate(name, raw)));
            }
            walk(field.children(), name + ".", found);
        }
    }

    private static String predicate(final String column, final Object raw) {
        var decoded = raw;
        if (raw instanceof String text) {
            final var parsed = JSON.parse(text);
            if (parsed instanceof Err) {
                throw Malformed.corrupt("Column \"" + column + "\" declares delta.invariants that is not valid JSON: "
                        + raw);
            }
            decoded = parsed.value();
        }
        if (decoded instanceof Map<?, ?> map) {
            final var expression = map.get("expression");
            if (expression instanceof String text) {
                return text;
            }
            if (expression instanceof Map<?, ?> inner && inner.get("expression") instanceof String text) {
                return text;
            }
        }
        throw Malformed.corrupt("Column \"" + column + "\" declares delta.invariants in an unrecognized shape "
                + "(expected {\"expression\":{\"expression\":\"<sql>\"}}): " + raw);
    }
}
