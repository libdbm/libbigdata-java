package org.libdbm.bigdata.sql.parser;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link SQLParser} over {@code corpus.jsonl}: the SQL of the reference test files, each with the tree
 * a reference parser builds or the error it reports. Every statement the reference parser accepts must build the same
 * tree, and every statement it rejects must fail with the same message, except where {@code departures.jsonl}
 * expects otherwise.
 */
class CorpusTests {

    @Test
    void testEveryAcceptedStatementBuildsItsTree() {
        final var parser = new SQLParser();
        final var misses = new ArrayList<String>();
        var count = 0;
        for (final var entry : Corpus.read("corpus.jsonl", Corpus.STATEMENT)) {
            if (entry.tree() == null) {
                continue;
            }
            count++;
            final var result = parser.parse(entry.sql());
            final var tree = result.ok() ? Trees.text(result.value()) : "error: " + result.error().message();
            if (!tree.equals(entry.tree())) {
                misses.add(entry.sql() + "\n  expected: " + entry.tree() + "\n  actual: " + tree);
            }
        }
        assertEquals(1070, count + Corpus.read("corpus.jsonl", Corpus.STATEMENT).stream()
                .filter(entry -> entry.tree() == null).count());
        assertTrue(misses.isEmpty(), misses.size() + " differ:\n" + String.join("\n", misses.subList(0,
                Math.min(10, misses.size()))));
    }

    @Test
    void testEveryRejectedStatementFails() {
        final var parser = new SQLParser();
        final var misses = new ArrayList<String>();
        var count = 0;
        for (final var entry : Corpus.read("corpus.jsonl", Corpus.STATEMENT)) {
            if (entry.error() == null) {
                continue;
            }
            count++;
            final var result = parser.parse(entry.sql());
            final var actual = result.ok() ? Trees.text(result.value()) : result.error().message();
            if (!actual.equals(entry.error())) {
                misses.add(entry.sql() + "\n  expected: " + entry.error() + "\n  actual: " + actual);
            }
        }
        assertEquals(1070, count + Corpus.read("corpus.jsonl", Corpus.STATEMENT).stream()
                .filter(entry -> entry.tree() != null).count());
        assertTrue(misses.isEmpty(), misses.size() + " differ:\n" + String.join("\n", misses.subList(0,
                Math.min(10, misses.size()))));
    }
}
