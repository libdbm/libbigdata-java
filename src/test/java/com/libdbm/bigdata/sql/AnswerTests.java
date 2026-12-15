package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.sql.Corpora.Answer;
import com.libdbm.bigdata.sql.Corpora.Entry;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Corpora.entries;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The SQL corpora {@code sql/parser/sql_corpus.sql} and {@code sql/parser/compliance.sql}, run on the correctness
 * tables and compared with the reference answers in {@code sql_corpus.answers.jsonl} and
 * {@code compliance.answers.jsonl}. Two answers agree when both are errors of one kind, or both are the same rows of
 * canonical values, in order when the compared statement sorts. Each entry that differs is named in
 * {@link #EXPECTED} with its reason.
 */
class AnswerTests {

    private static final String SCHEMA = "departure: a set-operation or VALUES column with no common type is "
            + "INVALID, where the reference answer says SCHEMA";
    private static final String WIDTH = "departure: ABS of an INTEGER keeps its type, as DuckDB 1.5.5, so the "
            + "INTEGER minimum overflows, where the reference answer widens it to a BIGINT";
    private static final String EXACT = "departure: a whole literal of more than 38 digits is an exact decimal up to "
            + "2^128 - 1, as DuckDB 1.5.5, where the reference answer makes it a double";

    /**
     * The entries whose answer here differs from the reference answer, by reason.
     */
    private static final Map<String, List<String>> EXPECTED = Map.ofEntries(
            Map.entry(SCHEMA, List.of("SQL-31e", "ALN-R32_2", "SET-022", "VAL-006")),
            Map.entry(EXACT, List.of("LEX-018")),
            Map.entry(WIDTH, List.of("FUP-074")));

    /**
     * Each listed entry's reason.
     */
    private static final Map<String, String> REASONS = EXPECTED.entrySet().stream()
            .flatMap(entry -> entry.getValue().stream().map(id -> Map.entry(id, entry.getKey())))
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

    @TempDir
    private Path directory;

    /**
     * The reference answers in {@code resource}, by entry id.
     */
    @SuppressWarnings("unchecked")
    static Map<String, Answer> answers(final String resource) throws IOException {
        final var out = new HashMap<String, Answer>();
        try (var stream = AnswerTests.class.getResourceAsStream("parser/" + resource);
                var reader = new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8))) {
            for (var line = reader.readLine(); line != null; line = reader.readLine()) {
                if (line.isBlank()) {
                    continue;
                }
                final var json = (Map<String, Object>) ok(JSON.parse(line));
                out.put((String) json.get("id"), json.get("error") instanceof String kind
                        ? new Answer(kind + ": " + json.get("message"), List.of(), null)
                        : new Answer(null, List.of(), (List<List<Object>>) json.get("rows")));
            }
        }
        return out;
    }

    /**
     * Whether two answers agree.
     */
    static boolean same(final Answer ours, final Answer theirs, final boolean ordered) {
        if (ours.error() != null || theirs.error() != null) {
            return ours.error() != null && theirs.error() != null && kind(ours).equals(kind(theirs));
        }
        return ours.rows().size() == theirs.rows().size()
                && key(ours.rows(), ordered).equals(key(theirs.rows(), ordered));
    }

    /**
     * The kind of an error answer, the text before its first colon.
     */
    private static String kind(final Answer answer) {
        return answer.error().substring(0, answer.error().indexOf(':'));
    }

    private static String key(final List<List<Object>> rows, final boolean ordered) {
        final var texts = rows.stream().map(JSON::write);
        return (ordered ? texts : texts.sorted(Comparator.naturalOrder())).collect(Collectors.joining("\n"));
    }

    private static Stream<Arguments> cases(final String corpus) throws IOException {
        final var answers = answers(corpus.replace(".sql", ".answers.jsonl"));
        return entries(corpus).stream().map(entry -> Arguments.of(entry.id(), entry, answers.get(entry.id())));
    }

    static Stream<Arguments> corpus() throws IOException {
        return cases("sql_corpus.sql");
    }

    static Stream<Arguments> compliance() throws IOException {
        return cases("compliance.sql");
    }

    private void compare(final String id, final Entry entry, final Answer reference) throws IOException {
        final var java = Corpora.answer(entry, directory, Corpora::canonical);
        final var reason = REASONS.get(id);
        if (reason == null) {
            assertTrue(same(java, reference, entry.ordered()), () -> id + " differs: " + entry.statements().getLast()
                    + "\n  expected: " + reference + "\n  actual: " + java);
        } else {
            assertFalse(same(java, reference, entry.ordered()), () -> id + " now agrees; remove it from " + reason);
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("corpus")
    @Timeout(120)
    void testTheCorpusAnswers(final String id, final Entry entry, final Answer reference) throws IOException {
        compare(id, entry, reference);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("compliance")
    @Timeout(120)
    void testTheComplianceCorpusAnswers(final String id, final Entry entry, final Answer reference)
            throws IOException {
        compare(id, entry, reference);
    }

    @Test
    void testEveryEntryHasOneAnswer() throws IOException {
        for (final var corpus : List.of("sql_corpus.sql", "compliance.sql")) {
            final var ids = entries(corpus).stream().map(Entry::id).toList();
            assertEquals(ids.size(), new LinkedHashSet<>(ids).size(), corpus);
            assertEquals(Set.copyOf(ids), answers(corpus.replace(".sql", ".answers.jsonl")).keySet(), corpus);
        }
        assertEquals(883, entries("sql_corpus.sql").size());
        assertEquals(940, entries("compliance.sql").size());
    }

    @Test
    void testEveryExpectedDifferenceNamesAnEntry() throws IOException {
        final var ids = new LinkedHashSet<String>();
        for (final var corpus : List.of("sql_corpus.sql", "compliance.sql")) {
            entries(corpus).forEach(entry -> ids.add(entry.id()));
        }
        final var listed = EXPECTED.values().stream().flatMap(List::stream).toList();
        assertEquals(listed.size(), REASONS.size());
        assertEquals(List.of(), listed.stream().filter(id -> !ids.contains(id)).toList());
        assertNotEquals(0, ids.size());
    }
}
