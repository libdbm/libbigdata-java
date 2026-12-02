package com.libdbm.bigdata.sql.parser;

import com.libdbm.bigdata.util.JSON;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * The outputs of a reference parser kept as test resources: one JSON object per line, holding the SQL text and
 * either the tree that parser built ({@link Trees}' form) or the message of the error it raised.
 *
 * <p>{@code departures.jsonl} lists, in the same form, the inputs this parser reads otherwise by design, each with its
 * {@code mode} ({@code statement} or {@code expression}) and the {@code reason}. Where an input of a reference resource
 * is listed for its mode, the departure's result is expected in place of the reference parser's.
 */
final class Corpus {

    /**
     * The parser that reads statements.
     */
    static final String STATEMENT = "statement";

    /**
     * The parser that reads a single expression.
     */
    static final String EXPRESSION = "expression";

    private Corpus() {
    }

    /**
     * The entries of a reference resource, read by the parser of {@code mode}, with the departures for that mode in
     * place of the reference parser's results.
     *
     * @param name the resource
     * @param mode {@link #STATEMENT} or {@link #EXPRESSION}
     * @return the entries, in order
     */
    static List<Entry> read(final String name, final String mode) {
        final Map<String, Entry> departures = departures().stream().filter(entry -> entry.mode().equals(mode))
                .collect(Collectors.toMap(Entry::sql, Function.identity()));
        return lines(name).stream().map(line -> {
            final var entry = new Entry(mode, (String) line.get("sql"), (String) line.get("tree"),
                    (String) line.get("error"), null);
            return departures.getOrDefault(entry.sql(), entry);
        }).toList();
    }

    /**
     * Every departure.
     *
     * @return the entries of {@code departures.jsonl}, in order
     */
    static List<Entry> departures() {
        return lines("departures.jsonl").stream().map(line -> new Entry((String) line.get("mode"),
                (String) line.get("sql"), (String) line.get("tree"), (String) line.get("error"),
                (String) line.get("reason"))).toList();
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> lines(final String name) {
        final var lines = new ArrayList<Map<String, Object>>();
        final var stream = Corpus.class.getResourceAsStream(name);
        try (var reader = new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8))) {
            for (var line = reader.readLine(); line != null; line = reader.readLine()) {
                if (!line.isBlank()) {
                    lines.add((Map<String, Object>) JSON.parse(line).value());
                }
            }
        } catch (final IOException failure) {
            throw new UncheckedIOException(failure);
        }
        return lines;
    }

    /**
     * One input and the result expected for it.
     *
     * @param mode   which parser reads it: {@link #STATEMENT} or {@link #EXPRESSION}
     * @param sql    the text parsed
     * @param tree   the tree expected; null when the text is rejected
     * @param error  the error message expected; null when the text is accepted
     * @param reason why this parser departs from the reference parser here; null for the reference parser's own result
     */
    record Entry(String mode, String sql, String tree, String error, String reason) {

        /**
         * The result expected, as {@link Trees} writes a tree or as {@code error: <message>}.
         *
         * @return the expected text
         */
        String expected() {
            return tree != null ? tree : "error: " + error;
        }
    }
}
