package com.libdbm.bigdata.sql.internal.physical;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Consumer;

/**
 * The path an operator took for its keys: typed, on the key kernel ({@link KeyTable}, {@link ChainTable}), or boxed,
 * and why. The boxed path gives the same answers, so tests watch the choices an operator makes to see that it is typed
 * exactly where it should be. An operator notes a choice when it makes one, once a table and once when it moves to the
 * boxed path, never a row; with no one watching a note costs one read. The expression kernels note theirs here too,
 * once a batch ({@code "compare"}, {@code "arithmetic"}, {@code "case"}), so the record is public within the library.
 *
 * @param operator the operator, as {@code "aggregate"}
 * @param typed    whether it took the typed path
 * @param reason   why
 */
public record Choice(String operator, boolean typed, String reason) {

    private static volatile Consumer<Choice> watcher;

    /**
     * Note a choice for whoever watches.
     *
     * @param operator the operator
     * @param typed    whether it took the typed path
     * @param reason   why
     */
    public static void note(final String operator, final boolean typed, final String reason) {
        final var seen = watcher;
        if (seen != null) {
            seen.accept(new Choice(operator, typed, reason));
        }
    }

    /**
     * The choices noted while {@code work} runs, in order.
     *
     * @param work what to watch
     * @return the choices
     */
    public static List<Choice> watch(final Runnable work) {
        final var seen = Collections.synchronizedList(new ArrayList<Choice>());
        watcher = seen::add;
        try {
            work.run();
        } finally {
            watcher = null;
        }
        return List.copyOf(seen);
    }
}
