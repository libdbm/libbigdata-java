package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.sql.Corpora.Answer;
import com.libdbm.bigdata.sql.Corpora.Entry;
import com.libdbm.bigdata.sql.Corpora.Lists;
import com.libdbm.bigdata.sql.Corpora.Outcome;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The SQL corpora compared with DuckDB's answers, as the Dart library's {@code tool/sql_differential.dart} compares
 * them: values, then column types, each difference explained by a corpus list or failing. The comparison's rules are
 * tested without DuckDB.
 */
class DifferentialTests {

    private static final Logger LOGGER = LoggerFactory.getLogger(DifferentialTests.class);

    /**
     * The line between a statement's result and DESCRIBE's of it.
     */
    private static final String MARKER = "@@corpus-types@@";

    /**
     * A statement DESCRIBE takes: a query.
     */
    private static final Pattern QUERY = Pattern.compile("^\\(*\\s*(SELECT|WITH|VALUES|FROM|TABLE)\\b",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern STARTS = Pattern.compile("^\\[", Pattern.MULTILINE);
    private static final Pattern TOKEN = Pattern.compile(
            "\"(?:[^\"\\\\]++|\\\\.)*+\"|-?Infinity|NaN|true|false|null|-?[0-9][0-9.eE+-]*");

    private static final Lists NONE = new Lists(Set.of(), Set.of(), Map.of(), Set.of());

    private static Answer rows(final List<String> types, final List<List<Object>> rows) {
        return new Answer(null, types, rows);
    }

    private static Answer error(final String message) {
        return new Answer(message, List.of(), null);
    }

    @Nested
    class Rules {

        @Test
        void testDuckDBTypesAreWrittenInTheEnginesForm() {
            assertEquals("int64", Corpora.typeOf("BIGINT"));
            assertEquals("decimal(18,3)", Corpora.typeOf("DECIMAL(18, 3)"));
            assertEquals("decimal(38,0)", Corpora.typeOf("HUGEINT"));
            assertEquals("list(int32)", Corpora.typeOf("INTEGER[]"));
            assertEquals("list(list(string))", Corpora.typeOf("VARCHAR[][3]"));
            assertEquals("struct(a int32, b c string)", Corpora.typeOf("STRUCT(a INTEGER, \"b c\" VARCHAR)"));
            assertEquals("map(string, decimal(10,2))", Corpora.typeOf("MAP(VARCHAR, DECIMAL(10,2))"));
            assertEquals("timestamp", Corpora.typeOf("TIMESTAMP WITH TIME ZONE"));
            assertEquals("union(a integer)", Corpora.typeOf("UNION(a INTEGER)"));
        }

        @Test
        void testTheEnginesTypesAreWrittenByName() {
            assertEquals("int64", Corpora.type(Field.of("x", DataType.INT64)));
            assertEquals("decimal(10,2)", Corpora.type(Field.decimal("m", 10, 2)));
            assertEquals("list(string)",
                    Corpora.type(Field.nested("l", DataType.LIST, List.of(Field.of("item", DataType.STRING)))));
        }

        @Test
        void testAnswersAgreeByRowsInOrderOnlyWhenSorted() {
            final var first = rows(List.of(), List.of(List.of("1"), List.of("2")));
            final var turned = rows(List.of(), List.of(List.of("2"), List.of("1")));
            assertTrue(Corpora.agree(first, turned, false));
            assertFalse(Corpora.agree(first, turned, true));
            assertFalse(Corpora.agree(first, rows(List.of(), List.of(List.of("1"))), false));
            // Errors agree whatever their kinds; an error and rows do not.
            assertTrue(Corpora.agree(error("invalid: a"), error("duckdb: b"), false));
            assertFalse(Corpora.agree(error("invalid: a"), first, false));
        }

        @Test
        void testTypesAgreeWhenUnknownAndNullAgreesWithInt32() {
            final var none = List.<List<Object>>of();
            assertTrue(Corpora.typed(rows(List.of("int64"), none), rows(List.of(), none)));
            assertTrue(Corpora.typed(rows(List.of("null"), none), rows(List.of("int32"), none)));
            assertTrue(Corpora.typed(rows(List.of("list(null)"), none), rows(List.of("list(int32)"), none)));
            assertTrue(Corpora.typed(rows(List.of("INT64"), none), rows(List.of("int64"), none)));
            assertFalse(Corpora.typed(rows(List.of("int32"), none), rows(List.of("int64"), none)));
            assertFalse(Corpora.typed(rows(List.of("int64", "string"), none), rows(List.of("int64"), none)));
        }

        @Test
        void testEachListDecidesItsOutcome() {
            final var one = List.<List<Object>>of(List.of("1"));
            final var long64 = rows(List.of("int64"), one);
            final var int32 = rows(List.of("int32"), one);
            final var other = rows(List.of("int64"), List.of(List.of("2")));
            final var failed = error("invalid: no");
            assertEquals(Outcome.MATCH, Corpora.outcome("A-1", long64, long64, false, NONE));
            assertEquals(Outcome.MISMATCH, Corpora.outcome("A-1", long64, other, false, NONE));
            assertEquals(Outcome.TYPE, Corpora.outcome("A-1", long64, int32, false, NONE));
            final var types = new Lists(Set.of(), Set.of(), Map.of(), Set.of("A-1"));
            assertEquals(Outcome.MATCH, Corpora.outcome("A-1", long64, int32, false, types));
            assertEquals(Outcome.TYPED, Corpora.outcome("A-1", long64, long64, false, types));
            final var deviations = new Lists(Set.of("A-1"), Set.of(), Map.of(), Set.of());
            assertEquals(Outcome.DEVIATION, Corpora.outcome("A-1", failed, long64, false, deviations));
            assertEquals(Outcome.MISMATCH, Corpora.outcome("A-1", other, long64, false, deviations));
            final var extensions = new Lists(Set.of(), Set.of("A-1"), Map.of(), Set.of());
            assertEquals(Outcome.EXTENSION, Corpora.outcome("A-1", long64, failed, false, extensions));
            assertEquals(Outcome.MISMATCH, Corpora.outcome("A-1", failed, long64, false, extensions));
            final var known = new Lists(Set.of(), Set.of(), Map.of("A-1", "T-9"), Set.of());
            assertEquals(Outcome.KNOWN, Corpora.outcome("A-1", long64, other, false, known));
            assertEquals(Outcome.FIXED, Corpora.outcome("A-1", long64, long64, false, known));
            assertEquals(List.of(Outcome.MISMATCH, Outcome.TYPE, Outcome.TYPED, Outcome.FIXED), List.of(
                    Outcome.values()).stream().filter(Outcome::fails).toList());
        }
    }

    /**
     * Whether the {@code duckdb} command is on the path, and its version when it is.
     */
    private static String version() {
        try {
            final var process = new ProcessBuilder("duckdb", "-version").redirectErrorStream(true).start();
            final var text = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8).strip();
            return process.waitFor() == 0 ? text : null;
        } catch (IOException exception) {
            return null;
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    /**
     * DuckDB statements that create the correctness tables, read back from the engine that holds them.
     */
    private static String prelude() {
        final var script = new StringBuilder();
        try (var engine = JoinTests.correctness(EngineOptions.defaults())) {
            for (final var name : engine.tables()) {
                final var table = ok(engine.execute("SELECT * FROM " + name));
                final var fields = table.schema().fields();
                script.append("CREATE TABLE ").append(name).append('(').append(fields.stream()
                        .map(field -> field.name() + " " + duck(field)).collect(Collectors.joining(", ")))
                        .append(");\n");
                if (table.size() == 0) {
                    continue;
                }
                final var rows = new ArrayList<String>();
                for (var row = 0; row < table.size(); row++) {
                    final var cells = new ArrayList<String>();
                    for (var column = 0; column < fields.size(); column++) {
                        cells.add(literal(table.column(column).value(row)));
                    }
                    rows.add("(" + String.join(", ", cells) + ")");
                }
                script.append("INSERT INTO ").append(name).append(" VALUES ").append(String.join(", ", rows))
                        .append(";\n");
            }
        }
        return script.toString();
    }

    private static String duck(final Field field) {
        return switch (field.type()) {
            case INT8 -> "TINYINT";
            case INT16 -> "SMALLINT";
            case INT32 -> "INTEGER";
            case INT64 -> "BIGINT";
            case FLOAT32 -> "FLOAT";
            case FLOAT64 -> "DOUBLE";
            case BOOLEAN -> "BOOLEAN";
            case STRING -> "VARCHAR";
            case DATE -> "DATE";
            case TIMESTAMP -> "TIMESTAMP";
            case DECIMAL -> "DECIMAL(" + (field.precision() == null ? 38 : field.precision()) + ","
                    + (field.scale() == null ? 0 : field.scale()) + ")";
            default -> throw new IllegalStateException("No DuckDB type for " + field.type());
        };
    }

    private static String literal(final Object value) {
        return switch (value) {
            case null -> "NULL";
            case String text -> "'" + text.replace("'", "''") + "'";
            default -> value.toString();
        };
    }

    /**
     * DuckDB's answer to {@code entry} after {@code prelude}, with its files under {@code directory}.
     */
    private static Answer duckdb(final String prelude, final Entry entry, final Path directory)
            throws IOException, InterruptedException {
        final var root = Files.createTempDirectory(directory, "duckdb");
        final var script = new StringBuilder(prelude);
        final var statements = entry.duck().isEmpty() ? entry.statements() : entry.duck();
        for (final var statement : statements) {
            final var text = Corpora.placed(statement, root);
            // The ; goes on a line of its own, past a trailing line comment.
            script.append(text.endsWith(";") ? text : text + "\n;").append('\n');
        }
        // A query's column types come from DESCRIBE of it, after a marker.
        final var last = Corpora.placed(statements.getLast(), root);
        if (QUERY.matcher(last).find()) {
            script.append(".print ").append(MARKER).append('\n').append("DESCRIBE ")
                    .append(last.endsWith(";") ? last.substring(0, last.length() - 1) : last).append("\n;\n");
        }
        final var process = new ProcessBuilder("duckdb", "-json", "-bail").start();
        final var error = CompletableFuture.supplyAsync(() -> {
            try {
                return new String(process.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
            } catch (IOException exception) {
                return exception.toString();
            }
        });
        try (var input = process.getOutputStream()) {
            input.write(script.toString().getBytes(StandardCharsets.UTF_8));
        }
        final var out = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        final var code = process.waitFor();
        final var err = error.join();
        // With -bail, the marker is written only when the compared statement ran; an error after it is DESCRIBE's,
        // which leaves the types unknown.
        final var split = out.indexOf(MARKER + "\n");
        if (split < 0 && (code != 0 || err.contains("Error"))) {
            return new Answer("duckdb: " + err.strip(), List.of(), null);
        }
        final var result = split < 0 ? out : out.substring(0, split);
        final var described = split < 0 ? "" : out.substring(split + MARKER.length() + 1).strip();
        // A compared line of two statements has two DESCRIBE results, of which the compared one is not the first:
        // its types are unknown.
        final var types = new ArrayList<String>();
        if (STARTS.matcher(described).results().count() == 1) {
            final var scanned = new Reader(described).rows();
            final var column = scanned.names().indexOf("column_type");
            scanned.rows().forEach(row -> types.add(Corpora.typeOf((String) row.get(column))));
        }
        // Each result is a JSON array, and only statements that return rows write one. The compared statement is
        // the last, so its result starts at the last line that opens an array.
        final var starts = STARTS.matcher(result).results().toList();
        if (starts.isEmpty()) {
            return new Answer(null, List.of(), List.of());
        }
        final var scanned = new Reader(result.substring(starts.getLast().start())).rows();
        return new Answer(null, types, scanned.rows().stream()
                .map(row -> row.stream().map(Corpora::untyped).toList()).toList());
    }

    /**
     * The rows of DuckDB's {@code -json} output: each row's values in column order, and the first row's names. It
     * is not read as JSON objects, since DuckDB repeats a key when two columns share a name and writes NaN and
     * Infinity as bare tokens.
     */
    private static final class Reader {

        private final String text;
        private int at;

        Reader(final String text) {
            this.text = text;
        }

        Scanned rows() {
            final var rows = new ArrayList<List<Object>>();
            final var names = new ArrayList<String>();
            expect("[");
            while (!next("]")) {
                expect("{");
                final var row = new ArrayList<Object>();
                while (!next("}")) {
                    final var name = (String) value();
                    if (rows.isEmpty()) {
                        names.add(name);
                    }
                    expect(":");
                    row.add(value());
                    next(",");
                }
                rows.add(row);
                next(",");
            }
            return new Scanned(names, rows);
        }

        private void skip() {
            while (at < text.length() && Character.isWhitespace(text.charAt(at))) {
                at++;
            }
        }

        private boolean next(final String mark) {
            skip();
            if (!text.startsWith(mark, at)) {
                return false;
            }
            at += mark.length();
            return true;
        }

        private void expect(final String mark) {
            if (!next(mark)) {
                throw new IllegalStateException("Expected " + mark + " at " + at + " in DuckDB output: " + text);
            }
        }

        private Object value() {
            if (next("[")) {
                final var items = new ArrayList<Object>();
                while (!next("]")) {
                    items.add(value());
                    next(",");
                }
                return items;
            }
            if (next("{")) {
                final var members = new LinkedHashMap<Object, Object>();
                while (!next("}")) {
                    final var key = value();
                    expect(":");
                    members.put(key, value());
                    next(",");
                }
                return members;
            }
            skip();
            final var match = TOKEN.matcher(text).region(at, text.length());
            if (!match.lookingAt()) {
                throw new IllegalStateException("Unexpected DuckDB output at " + at + ": " + text);
            }
            at = match.end();
            final var token = match.group();
            return switch (token) {
                case "NaN" -> Double.NaN;
                case "Infinity" -> Double.POSITIVE_INFINITY;
                case "-Infinity" -> Double.NEGATIVE_INFINITY;
                case "true" -> true;
                case "false" -> false;
                case "null" -> null;
                default -> token.startsWith("\"") ? ok(JSON.parse(token))
                        : token.matches("-?\\d+") ? new BigInteger(token) : Double.valueOf(token);
            };
        }
    }

    private record Scanned(List<String> names, List<List<Object>> rows) {
    }

    @Nested
    @Tag("interop")
    class Against {

        @TempDir
        private Path directory;

        @ParameterizedTest(name = "{0}")
        @ValueSource(strings = {"sql_corpus.sql", "compliance.sql"})
        @Timeout(1800)
        void testTheCorpusAgreesWithDuckDB(final String corpus) throws IOException, InterruptedException {
            final var version = version();
            assumeTrue(version != null, "duckdb is not on the path");
            final var lists = Corpora.lists(corpus);
            final var prelude = prelude();
            final var counts = new EnumMap<Outcome, Integer>(Outcome.class);
            final var failures = new ArrayList<String>();
            for (final var entry : Corpora.entries(corpus)) {
                final var ours = Corpora.answer(entry, directory, Corpora::shaped);
                final var theirs = duckdb(prelude, entry, directory);
                final var outcome = Corpora.outcome(entry.id(), ours, theirs, entry.ordered(), lists);
                counts.merge(outcome, 1, Integer::sum);
                if (outcome.fails()) {
                    failures.add(outcome + " " + entry.id() + "\n  sql:    " + entry.statements().getLast()
                            + "\n  engine: " + ours + " " + ours.types() + "\n  duckdb: " + theirs + " "
                            + theirs.types());
                }
            }
            LOGGER.info("{} against DuckDB {}: {}", corpus, version, counts);
            assertEquals(List.of(), failures, () -> failures.size() + " entries of " + corpus
                    + " differ from DuckDB " + version + ":\n" + String.join("\n", failures));
        }
    }
}
