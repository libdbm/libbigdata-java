package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.sql.internal.Batch;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * A call of a registered function. The planner checked the call against {@code function} and recorded the result's
 * signature; evaluation is the function's kernel.
 *
 * @param name      the name the call was written with
 * @param function  the registry's entry
 * @param arguments the arguments
 * @param signature the result's type, precision and scale
 */
public record PhysicalFunctionExpression(String name, Builtin function, List<PhysicalExpression> arguments,
        Builtin.Signature signature) implements PhysicalExpression {

    /**
     * Checks the components.
     *
     * @param name      the written name
     * @param function  the entry
     * @param arguments the arguments
     * @param signature the result's signature
     */
    public PhysicalFunctionExpression {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(function, "function");
        arguments = List.copyOf(arguments);
        Objects.requireNonNull(signature, "signature");
    }

    @Override
    public DataType type() {
        return signature.type();
    }

    @Override
    public Integer precision() {
        return signature.precision();
    }

    @Override
    public Integer scale() {
        return signature.scale();
    }

    /**
     * The nested shape of the function's result, so a list field has its element and a Parquet writer takes it.
     *
     * @return the signature's children; {@code element}, a nullable string, for STRING_SPLIT; else empty
     */
    @Override
    public List<Field> children() {
        if (!signature.children().isEmpty()) {
            return signature.children();
        }
        return function.name().equals("STRING_SPLIT") ? List.of(Field.of("element", DataType.STRING)) : List.of();
    }

    @Override
    public Optional<Set<PhysicalColumnExpression>> references() {
        return PhysicalExpression.union(arguments);
    }

    @Override
    public Result<Column, ErrorDetails> column(final Batch batch) {
        return function.kernel().evaluate(this, batch);
    }
}
