package org.libdbm.bigdata.sql.internal;

/**
 * The operators of a binary expression in a plan.
 */
public enum BinaryOperator {
    /**
     * {@code +}.
     */
    PLUS("+"),
    /**
     * {@code -}.
     */
    MINUS("-"),
    /**
     * {@code *}.
     */
    TIMES("*"),
    /**
     * {@code /}.
     */
    DIVIDE("/"),
    /**
     * {@code %}.
     */
    MODULO("%"),
    /**
     * {@code =}.
     */
    EQUAL("="),
    /**
     * {@code <>}.
     */
    UNEQUAL("<>"),
    /**
     * {@code <}.
     */
    LESS("<"),
    /**
     * {@code <=}.
     */
    LESSEQUAL("<="),
    /**
     * {@code >}.
     */
    GREATER(">"),
    /**
     * {@code >=}.
     */
    GREATEREQUAL(">="),
    /**
     * {@code AND}.
     */
    AND("AND"),
    /**
     * {@code OR}.
     */
    OR("OR"),
    /**
     * {@code LIKE}.
     */
    LIKE("LIKE"),
    /**
     * {@code NOT LIKE}.
     */
    UNLIKE("NOT LIKE"),
    /**
     * {@code IS NULL}; the right operand is ignored.
     */
    ISNULL("IS NULL"),
    /**
     * {@code IS NOT NULL}; the right operand is ignored.
     */
    NOTNULL("IS NOT NULL"),
    /**
     * {@code IS DISTINCT FROM}: unequal, a NULL equal only to a NULL; never NULL.
     */
    DISTINCT("IS DISTINCT FROM"),
    /**
     * {@code IS NOT DISTINCT FROM}: equal, a NULL equal only to a NULL; never NULL.
     */
    NOTDISTINCT("IS NOT DISTINCT FROM");

    private final String text;

    BinaryOperator(final String text) {
        this.text = text;
    }

    /**
     * The operator as SQL writes it.
     *
     * @return the text, such as {@code +} or {@code NOT LIKE}
     */
    public String text() {
        return text;
    }

    /**
     * Whether this operator compares two values into a boolean.
     *
     * @return true for {@code =}, {@code <>}, {@code <}, {@code <=}, {@code >} and {@code >=}
     */
    public boolean comparison() {
        return switch (this) {
            case EQUAL, UNEQUAL, LESS, LESSEQUAL, GREATER, GREATEREQUAL -> true;
            default -> false;
        };
    }

    /**
     * Whether this operator is {@code IS [NOT] DISTINCT FROM}, typed as a comparison but never NULL.
     *
     * @return true for {@code IS DISTINCT FROM} and {@code IS NOT DISTINCT FROM}
     */
    public boolean distinct() {
        return this == DISTINCT || this == NOTDISTINCT;
    }

    /**
     * Whether this operator computes a number.
     *
     * @return true for {@code +}, {@code -}, {@code *}, {@code /} and {@code %}
     */
    public boolean arithmetic() {
        return switch (this) {
            case PLUS, MINUS, TIMES, DIVIDE, MODULO -> true;
            default -> false;
        };
    }
}
