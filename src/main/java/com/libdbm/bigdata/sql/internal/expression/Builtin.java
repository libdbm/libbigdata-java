package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.sql.internal.Batch;

import java.util.List;
import java.util.Objects;

/**
 * One function of the {@link Functions} registry: its name and aliases, the number of arguments it takes, the rule
 * that checks their types and gives the result's, and the kernel that evaluates it over a batch. The physical
 * builder checks a call with {@link #check}, and execution evaluates it with {@link #kernel}, so the two cannot
 * disagree on what a function is.
 *
 * @param name    the function's name, upper case
 * @param aliases the other names it is called by, upper case
 * @param least   the fewest arguments it takes
 * @param most    the most arguments it takes, {@link #MANY} for no limit
 * @param rule    the argument checks and the result type
 * @param kernel  the evaluation
 */
public record Builtin(String name, List<String> aliases, int least, int most, Rule rule, Kernel kernel) {

    /**
     * {@link #most} of a function that takes any number of arguments.
     */
    public static final int MANY = Integer.MAX_VALUE;

    /**
     * Checks the components.
     *
     * @param name    the name
     * @param aliases the aliases
     * @param least   the fewest arguments
     * @param most    the most arguments
     * @param rule    the type rule
     * @param kernel  the kernel
     */
    public Builtin {
        Objects.requireNonNull(name, "name");
        aliases = List.copyOf(aliases);
        Objects.requireNonNull(rule, "rule");
        Objects.requireNonNull(kernel, "kernel");
        if (least < 0 || most < least) {
            throw new IllegalArgumentException("Arity " + least + " to " + most);
        }
    }

    /**
     * Checks a call: the number of its arguments, then their types by {@link #rule}.
     *
     * @param written   the name the call was written with, upper case
     * @param arguments the typed arguments
     * @return the result's signature, or an Err of kind INVALID for a wrong number of arguments
     * ({@code ROUND takes 1 to 2 arguments, not 3}) or an argument of the wrong type
     */
    public Result<Signature, ErrorDetails> check(final String written, final List<PhysicalExpression> arguments) {
        final var count = arguments.size();
        if (count < least || count > most) {
            final var span = least == most ? String.valueOf(least)
                    : most == MANY ? "at least " + least : least + " to " + most;
            final var one = least == 1 && (most == 1 || most == MANY);
            return Result.fail(Kind.INVALID, written + " takes " + span + " argument" + (one ? "" : "s") + ", not "
                    + count);
        }
        return rule.type(written, arguments);
    }

    /**
     * The argument checks and the result type of a function.
     */
    @FunctionalInterface
    public interface Rule {

        /**
         * The result of a call over {@code arguments}, whose number the registry has checked.
         *
         * @param name      the name the call was written with, upper case, for messages
         * @param arguments the typed arguments
         * @return the result's signature, or an Err of kind INVALID for an argument of a type the function refuses
         * (UNSUPPORTED for a function the engine recognises but does not implement)
         */
        Result<Signature, ErrorDetails> type(String name, List<PhysicalExpression> arguments);
    }

    /**
     * The evaluation of a function over a batch.
     */
    @FunctionalInterface
    public interface Kernel {

        /**
         * {@code call} over every row of {@code batch}.
         *
         * @param call  the call, with its arguments and signature
         * @param batch the input rows
         * @return one value per row, of the call's type, or an Err (kind INVALID for a value the function cannot take)
         */
        Result<Column, ErrorDetails> evaluate(PhysicalFunctionExpression call, Batch batch);
    }

    /**
     * The result type of a call, with its decimal precision and scale and its nested shape.
     *
     * @param type      the type
     * @param precision the decimal precision, or null when the result is not a decimal
     * @param scale     the decimal scale, or null when the result is not a decimal
     * @param children  the list element, struct members or map entry of a nested result; empty otherwise
     */
    public record Signature(DataType type, Integer precision, Integer scale, List<Field> children) {

        /**
         * Checks the type and copies the children.
         *
         * @param type      the type
         * @param precision the precision, or null
         * @param scale     the scale, or null
         * @param children  the nested shape, empty for none
         */
        public Signature {
            Objects.requireNonNull(type, "type");
            children = List.copyOf(children);
        }

        /**
         * A result that is not nested.
         *
         * @param type      the type
         * @param precision the precision, or null
         * @param scale     the scale, or null
         */
        public Signature(final DataType type, final Integer precision, final Integer scale) {
            this(type, precision, scale, List.of());
        }

        /**
         * The signature of a value of {@code expression}'s type, scale and shape.
         *
         * @param expression the expression
         * @return the signature
         */
        public static Signature of(final PhysicalExpression expression) {
            return new Signature(expression.type(), expression.precision(), expression.scale(),
                    expression.children());
        }

        /**
         * The signature of a value of {@code field}'s type, scale and shape.
         *
         * @param field the field
         * @return the signature
         */
        public static Signature of(final Field field) {
            return new Signature(field.type(), field.precision(), field.scale(), field.children());
        }

        /**
         * A result that is not a decimal.
         *
         * @param type the type
         * @return the signature
         */
        public static Signature of(final DataType type) {
            return new Signature(type, null, null);
        }
    }
}
