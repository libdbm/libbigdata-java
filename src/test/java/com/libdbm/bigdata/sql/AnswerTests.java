package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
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
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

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
    private static final String EXACT = "departure: a whole literal of more than 38 digits is an exact decimal up to "
            + "2^128 - 1, as DuckDB 1.5.5, where the reference answer makes it a double";

    /**
     * The entries whose answer here differs from the reference answer, by reason.
     */
    private static final Map<String, List<String>> EXPECTED = Map.ofEntries(
            Map.entry(SCHEMA, List.of("SQL-31e", "ALN-R32_2", "SET-022", "VAL-006")),
            Map.entry(EXACT, List.of("LEX-018")));

    /**
     * Each listed entry's reason.
     */
    private static final Map<String, String> REASONS = EXPECTED.entrySet().stream()
            .flatMap(entry -> entry.getValue().stream().map(id -> Map.entry(id, entry.getKey())))
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

    private static final Pattern BLOCKS = Pattern.compile("^;;[ \\t]*$", Pattern.MULTILINE);
    private static final Pattern TAG = Pattern.compile("^--\\s*([A-Z]+-[A-Z]*\\d+\\w*):?\\s*(.*)$");
    private static final Pattern HEADER = Pattern.compile("^--\\s*(deviations|extensions|known):.*$");
    private static final Pattern DUCK = Pattern.compile("^--\\s*DUCK:\\s*(.*)$");
    private static final Pattern TABLE = Pattern.compile("^CREATE TABLE d\\((.*)\\);?$", Pattern.CASE_INSENSITIVE);
    private static final Pattern ENDS = Pattern.compile(";[ \\t]*\n");
    private static final Pattern ORDERED = Pattern.compile("\\bORDER\\s+BY\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern NUMERIC = Pattern.compile("^-?(\\d+(\\.\\d+)?|\\.\\d+)$");
    private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSSSSS")
            .withZone(ZoneOffset.UTC);
    @TempDir
    private Path directory;

    /**
     * The entries of the corpus {@code resource}.
     */
    static List<Entry> entries(final String resource) throws IOException {
        final String text;
        try (var stream = AnswerTests.class.getResourceAsStream("parser/" + resource)) {
            text = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
        final var out = new ArrayList<Entry>();
        for (final var block : BLOCKS.split(text, -1)) {
            final var lines = List.of(block.split("\n", -1));
            String id = null;
            List<Field> table = null;
            for (final var line : lines) {
                final var duck = DUCK.matcher(line);
                if (HEADER.matcher(line).matches()) {
                    continue;
                }
                if (duck.matches()) {
                    final var create = TABLE.matcher(duck.group(1).strip());
                    if (create.matches() && table == null) {
                        table = fields(create.group(1));
                    }
                    continue;
                }
                final var tag = TAG.matcher(line);
                if (id == null && tag.matches()) {
                    id = tag.group(1);
                }
            }
            var start = 0;
            while (start < lines.size() && (lines.get(start).isBlank()
                    || lines.get(start).stripLeading().startsWith("--"))) {
                start++;
            }
            if (start == lines.size()) {
                continue;
            }
            final var sql = String.join("\n", lines.subList(start, lines.size())).stripTrailing();
            final var statements = Stream.of(ENDS.split(sql, -1)).map(String::strip)
                    .filter(statement -> !statement.isEmpty()).toList();
            out.add(new Entry(id, statements, table));
        }
        return out;
    }

    private static List<Field> fields(final String columns) {
        final var out = new ArrayList<Field>();
        for (final var part : columns.split(",")) {
            final var words = part.strip().split("\\s+");
            out.add(Field.of(words[0], switch (words[1].toUpperCase()) {
                case "BIGINT" -> DataType.INT64;
                case "INTEGER" -> DataType.INT32;
                case "DOUBLE" -> DataType.FLOAT64;
                case "BOOLEAN" -> DataType.BOOLEAN;
                case "DATE" -> DataType.DATE;
                case "TIMESTAMP" -> DataType.TIMESTAMP;
                default -> DataType.STRING;
            }));
        }
        return out;
    }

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
                        ? new Answer(kind + ": " + json.get("message"), null)
                        : new Answer(null, (List<List<Object>>) json.get("rows")));
            }
        }
        return out;
    }

    /**
     * {@code value} of {@code field} in the canonical form of the answer files.
     */
    static Object canonical(final Field field, final Object value) {
        return switch (value) {
            case null -> null;
            case Boolean flag -> flag;
            case BigInteger unscaled when field.type() == DataType.DECIMAL -> number(
                    new BigDecimal(unscaled, field.scale() == null ? 0 : field.scale()).toPlainString());
            case Double number -> real(number);
            case Long number -> number.toString();
            case Instant time when field.type() == DataType.DATE -> STAMP.format(time).substring(0, 10);
            case Instant time -> trim(STAMP.format(time));
            case Duration time -> clock(time);
            case String text -> NUMERIC.matcher(text).matches() ? number(text) : text;
            default -> reference(value);
        };
    }

    /**
     * A double in canonical form: NaN and the infinities by name, integral values as integers.
     */
    private static String real(final double number) {
        if (Double.isNaN(number)) {
            return "NaN";
        }
        if (Double.isInfinite(number)) {
            return number > 0 ? "Infinity" : "-Infinity";
        }
        if (number == Math.rint(number) && Math.abs(number) < 1e21) {
            return new BigDecimal(number).toBigInteger().toString();
        }
        return number(text(number));
    }

    /**
     * A double as the reference answers write it: the shortest digits, an exponent below 1e-6 and from 1e21.
     */
    private static String text(final double number) {
        if (number == 0) {
            return 1 / number < 0 ? "-0.0" : "0.0";
        }
        final var exact = new BigDecimal(Double.toString(number)).stripTrailingZeros();
        final var magnitude = Math.abs(number);
        if (magnitude >= 1e-6 && magnitude < 1e21) {
            final var plain = exact.toPlainString();
            return plain.contains(".") ? plain : plain + ".0";
        }
        final var digits = exact.unscaledValue().abs().toString();
        final var exponent = digits.length() - 1 - exact.scale();
        return (number < 0 ? "-" : "") + digits.charAt(0) + (digits.length() > 1 ? "." + digits.substring(1) : "")
                + "e" + (exponent < 0 ? "-" : "+") + Math.abs(exponent);
    }

    /**
     * A value nested in a list, map or struct, as the answer files write it.
     */
    private static String reference(final Object value) {
        return switch (value) {
            case null -> "null";
            case Double number -> Double.isNaN(number) ? "NaN" : Double.isInfinite(number)
                    ? (number > 0 ? "Infinity" : "-Infinity") : text(number);
            case Instant time -> STAMP.format(time).substring(0, 23) + "Z";
            case Duration time -> clock(time);
            case byte[] bytes -> {
                final var parts = new ArrayList<String>();
                for (final var item : bytes) {
                    parts.add(String.valueOf(item & 0xFF));
                }
                yield "[" + String.join(", ", parts) + "]";
            }
            case List<?> list -> list.stream().map(AnswerTests::reference).collect(Collectors.joining(", ", "[", "]"));
            case Map<?, ?> map -> map.entrySet().stream().map(item -> reference(item.getKey()) + ": "
                    + reference(item.getValue())).collect(Collectors.joining(", ", "{", "}"));
            default -> value.toString();
        };
    }

    /**
     * Decimal text with no trailing fraction zeros and no negative zero.
     */
    private static String number(final String raw) {
        if (!NUMERIC.matcher(raw).matches()) {
            return raw;
        }
        final var text = raw.startsWith(".") ? "0" + raw : raw.startsWith("-.") ? "-0" + raw.substring(1) : raw;
        final var form = text.contains(".") ? text.replaceFirst("0+$", "").replaceFirst("\\.$", "") : text;
        return form.equals("-0") ? "0" : form;
    }

    /**
     * A time of day as {@code HH:MM:SS[.fraction]}.
     */
    private static String clock(final Duration time) {
        final var micros = time.toNanos() / 1000;
        return trim("%02d:%02d:%02d.%06d".formatted(micros / 3_600_000_000L, micros / 60_000_000L % 60,
                micros / 1_000_000L % 60, micros % 1_000_000L));
    }

    private static String trim(final String text) {
        return text.contains(".") ? text.replaceFirst("0+$", "").replaceFirst("\\.$", "") : text;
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

    /**
     * The answer here to {@code entry}, on a fresh writable correctness fixture.
     */
    private Answer answer(final Entry entry) throws IOException {
        final var root = Files.createTempDirectory(directory, "corpus");
        if (entry.table() != null && new DeltaWriter(DeltaOptions.defaults()).write(new LocalStorage(),
                Location.file(root.resolve("d").toString()), ok(Table.rows("d", List.of(),
                        new Schema(entry.table())))) instanceof Err<Long, ErrorDetails>(var error)) {
            return new Answer("setup: " + error, null);
        }
        try (var engine = JoinTests.correctness(EngineOptions.builder().readOnly(false).external(true)
                .timeout(Duration.ofSeconds(30)).build())) {
            Table last = null;
            for (final var statement : entry.statements()) {
                switch (engine.execute(statement.replace("@DIR", root.toString()))) {
                    case Ok<Table, ErrorDetails>(var value) -> last = value;
                    case Err<Table, ErrorDetails>(var error) -> {
                        assertFalse(error.cause() instanceof RuntimeException, () -> entry.id() + " threw: "
                                + error + " (" + error.cause() + ")");
                        return new Answer(error.kind().name().toLowerCase() + ": " + error.message(), null);
                    }
                }
            }
            final var fields = last.schema().fields();
            final var rows = new ArrayList<List<Object>>();
            for (var row = 0; row < last.size(); row++) {
                final var cells = new ArrayList<Object>();
                for (var column = 0; column < fields.size(); column++) {
                    cells.add(canonical(fields.get(column), last.column(column).value(row)));
                }
                rows.add(cells);
            }
            return new Answer(null, rows);
        }
    }

    private void compare(final String id, final Entry entry, final Answer reference) throws IOException {
        final var java = answer(entry);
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
        assertEquals(634, entries("sql_corpus.sql").size());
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

    /**
     * One corpus entry: its id, its statements and the schema of the Delta table it starts from, or null.
     */
    record Entry(String id, List<String> statements, List<Field> table) {

        /**
         * Whether row order is part of the answer: the compared statement sorts.
         */
        boolean ordered() {
            return ORDERED.matcher(statements.getLast()).find();
        }
    }

    /**
     * One side's answer: an error's kind and message, or rows of canonical values.
     */
    record Answer(String error, List<List<Object>> rows) {

        @Override
        public String toString() {
            return error != null ? "error (" + error + ")" : JSON.write(rows);
        }
    }
}
