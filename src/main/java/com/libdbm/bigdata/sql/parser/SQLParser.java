package com.libdbm.bigdata.sql.parser;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.function.Function;

/**
 * The SQL parser. It reads a statement into its tree. A malformed statement is an Err of kind INVALID:
 * {@code SQL Parse Error at line L, column C: <reason>}, or {@code SQL Parse Error: <message>} for a value checked
 * during the parse, such as an invalid {@code INTERVAL}. Text over 1 MiB and nesting past 256 levels are INVALID before
 * parsing, and a tree deeper than 4096 expressions or an {@code EXCEPT}/{@code INTERSECT} chain of more than 2048
 * branches after it.
 *
 * <p>A parser holds no state between calls and may be shared across threads.
 */
public final class SQLParser {

    /**
     * The stack of the thread a parse moves to when the caller's is too small for the nesting the check allows.
     */
    private static final long STACK = 64L << 20;

    /**
     * A parser.
     */
    public SQLParser() {
    }

    private static <T> Result<T, ErrorDetails> run(final String sql, final Function<Grammar, T> production) {
        return run(sql, production, true);
    }

    /**
     * Parses {@code sql} on the caller's thread; when its stack overflows and {@code again}, parses it once more on
     * a thread with a {@link #STACK} stack, so nesting within the check parses whatever stack the caller has.
     */
    private static <T> Result<T, ErrorDetails> run(final String sql, final Function<Grammar, T> production,
            final boolean again) {
        return Source.prepare(sql).then(text -> {
            final var grammar = new Grammar(text);
            final T tree;
            try {
                tree = production.apply(grammar);
            } catch (final Grammar.Abort abort) {
                return Result.fail(Kind.INVALID, "SQL Parse Error: " + abort.getMessage());
            } catch (final StackOverflowError overflow) {
                if (again) {
                    return deep(sql, production);
                }
                // A backstop for nesting the scan before parsing does not model.
                return Result.fail(Kind.INVALID, "SQL nesting too deep");
            }
            if (tree == null) {
                return Result.fail(Kind.INVALID, "SQL Parse Error at " + Source.place(sql, grammar.failed()) + ": "
                        + grammar.reason() + Source.reserved(text, grammar.failed()));
            }
            return Limits.check(tree);
        });
    }

    /**
     * Parses {@code sql} on a thread of its own with a {@link #STACK} stack, and waits for it.
     */
    private static <T> Result<T, ErrorDetails> deep(final String sql, final Function<Grammar, T> production) {
        final var task = new FutureTask<>(() -> run(sql, production, false));
        Thread.ofPlatform().name("sql-parser").daemon(true).stackSize(STACK).start(task);
        try {
            return task.get();
        } catch (final InterruptedException interrupted) {
            task.cancel(true);
            Thread.currentThread().interrupt();
            return Result.fail(Kind.IO, "interrupted", interrupted);
        } catch (final ExecutionException failed) {
            throw failed.getCause() instanceof RuntimeException error ? error
                    : new IllegalStateException(failed.getCause());
        }
    }

    /**
     * Parses one statement.
     *
     * @param sql the statement's text
     * @return the statement; or INVALID
     */
    public Result<Statement, ErrorDetails> parse(final String sql) {
        return run(sql, Grammar::start);
    }

    /**
     * Parses one complete expression, such as a constraint's predicate. Nothing may follow it.
     *
     * @param text the expression's text
     * @return the expression; or INVALID
     */
    public Result<Expression, ErrorDetails> expression(final String text) {
        return run(text, Grammar::whole);
    }
}
