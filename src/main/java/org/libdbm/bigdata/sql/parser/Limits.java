package org.libdbm.bigdata.sql.parser;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Result;

import java.util.ArrayDeque;

/**
 * The limits a parsed tree must keep. The planner and the operators recurse over a tree, so a tree too deep for that
 * recursion is rejected here, by a walk with an explicit stack that cannot itself overflow.
 */
final class Limits {

    /**
     * The deepest expression tree a statement may hold. A long chain of binary operators ({@code 1 + 1 + ...}) parses
     * into a tree as deep as the chain is long.
     */
    static final int DEPTH = 4096;

    /**
     * The most branches one chain of {@code EXCEPT} and {@code INTERSECT} may join. Each of these operators nests the
     * plan one level; a run of {@code UNION} does not.
     */
    static final int BRANCHES = 2048;

    private Limits() {
    }

    /**
     * {@code tree} unchanged, unless it holds an expression deeper than {@link #DEPTH} or a SELECT whose
     * {@code EXCEPT} and {@code INTERSECT} join more than {@link #BRANCHES} branches.
     *
     * @param <T>  the kind of tree
     * @param tree a parsed statement or expression
     * @return {@code tree}; or INVALID naming the limit passed
     */
    static <T> Result<T, ErrorDetails> check(final T tree) {
        final var stack = new ArrayDeque<Visit>();
        stack.push(new Visit(tree, 0));
        while (!stack.isEmpty()) {
            final var visit = stack.pop();
            final var depth = visit.node() instanceof Expression ? visit.outer() + 1 : visit.outer();
            if (depth > DEPTH) {
                return Result.fail(Kind.INVALID, "SQL expression nests deeper than " + DEPTH + " levels");
            }
            if (visit.node() instanceof Statement.Select select) {
                var branches = 1;
                for (final var operation : select.operations()) {
                    if (operation.type() != Statement.Operation.Type.UNION
                            && operation.type() != Statement.Operation.Type.UNION_ALL) {
                        branches++;
                    }
                }
                if (branches > BRANCHES) {
                    return Result.fail(Kind.INVALID, "An EXCEPT/INTERSECT chain joins " + branches
                            + " branches (limit " + BRANCHES + ")");
                }
            }
            // Pushed in order, so the last child is visited first.
            final var children = Parts.of(visit.node());
            for (final var child : children) {
                stack.push(new Visit(child, depth));
            }
        }
        return Result.ok(tree);
    }

    /**
     * A node to visit and the expression depth of the node above it.
     */
    private record Visit(Object node, int outer) {
    }
}
