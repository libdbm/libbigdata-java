package com.libdbm.bigdata.core.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;

import java.util.List;
import java.util.Objects;

/**
 * The schema one Delta or Iceberg statement is bound against: the one {@code Mutations.schema} returned, or else the
 * one its first run read. Each run of the statement ({@link Backoff#again}) checks the schema it reads against it, so
 * a run never applies a predicate or setter compiled against a schema a concurrent commit replaced.
 */
public final class Binding {

    private Schema schema;

    private static boolean same(final List<Field> first, final List<Field> second) {
        if (first.size() != second.size()) {
            return false;
        }
        for (var i = 0; i < first.size(); i++) {
            final var a = first.get(i);
            final var b = second.get(i);
            if (!a.name().equals(b.name()) || a.type() != b.type() || a.nullable() != b.nullable()
                    || !Objects.equals(a.precision(), b.precision()) || !Objects.equals(a.scale(), b.scale())
                    || !Objects.equals(a.id(), b.id()) || !same(a.children(), b.children())) {
                return false;
            }
        }
        return true;
    }

    /**
     * Records {@code schema} as the one the statement is bound against.
     *
     * @param schema the schema
     * @return the schema
     */
    public synchronized Schema bind(final Schema schema) {
        this.schema = schema;
        return schema;
    }

    /**
     * Checks {@code schema}, the table's as a run read it, against the bound one, binding it when none was.
     *
     * @param schema the schema the run read
     * @param format the table's format, {@code Delta} or {@code Iceberg}, for the message
     * @param table  the table, for the message
     * @return Ok, or CONFLICT "&lt;format&gt; table &lt;table&gt;: its schema changed while the statement ran; run the
     * statement again to bind it to the new schema" when they differ in a field's name, type, nullability,
     * precision, scale, id or children
     */
    public synchronized Result<Void, ErrorDetails> check(final Schema schema, final String format,
            final String table) {
        if (this.schema == null) {
            this.schema = schema;
        } else if (!same(this.schema.fields(), schema.fields())) {
            return Result.fail(Kind.CONFLICT, format + " table " + table + ": its schema changed while the statement "
                    + "ran; run the statement again to bind it to the new schema");
        }
        return Result.ok(null);
    }
}
