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

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * The SQL corpora under {@code sql/parser} ({@code sql_corpus.sql}, {@code compliance.sql}): their entries, the
 * engine's answer to an entry, and its values in the canonical form the answers are compared in. A corpus is entries
 * separated by lines holding only {@code ;;}, each tagged by a {@code -- ID: description} comment; an entry's earlier
 * statements run first and only its last is compared. Shared by {@link AnswerTests} and the differential test.
 */
final class Corpora {

    private static final Pattern BLOCKS = Pattern.compile("^;;[ \\t]*$", Pattern.MULTILINE);
    private static final Pattern TAG = Pattern.compile("^--\\s*([A-Z]+-[A-Z]*\\d+\\w*):?\\s*(.*)$");
    private static final Pattern HEADER = Pattern.compile("^--\\s*(deviations|extensions|known|types):(.*)$");
    private static final Pattern DUCK = Pattern.compile("^--\\s*DUCK:\\s*(.*)$");
    private static final Pattern TABLE = Pattern.compile("^CREATE TABLE d\\((.*)\\);?$", Pattern.CASE_INSENSITIVE);
    private static final Pattern ENDS = Pattern.compile(";[ \\t]*\n");
    private static final Pattern ORDERED = Pattern.compile("\\bORDER\\s+BY\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern NESTED = Pattern.compile("(?<=[(, ])null(?=[),])");
    private static final Pattern BC = Pattern.compile("^(\\d{4})(-\\d\\d-\\d\\d) \\(BC\\)(.*)$");
    private static final Pattern STAMPED = Pattern.compile("^\\d{4}-\\d{2}-\\d{2}[ T]\\d{2}:\\d{2}:\\d{2}");
    private static final Pattern CLOCK = Pattern.compile("^\\d\\d:\\d\\d:\\d\\d(\\.\\d+)?$");
    private static final Pattern NUMERIC = Pattern.compile("^-?(\\d+(\\.\\d+)?|\\.\\d+)$");
    private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSSSSS")
            .withZone(ZoneOffset.UTC);

    private Corpora() {
    }

    /**
     * The entries of the corpus {@code resource}.
     */
    static List<Entry> entries(final String resource) throws IOException {
        final String text;
        try (var stream = Corpora.class.getResourceAsStream("parser/" + resource)) {
            text = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
        final var out = new ArrayList<Entry>();
        for (final var block : BLOCKS.split(text, -1)) {
            final var lines = List.of(block.split("\n", -1));
            String id = null;
            List<Field> table = null;
            final var duck = new ArrayList<String>();
            for (final var line : lines) {
                final var marked = DUCK.matcher(line);
                if (HEADER.matcher(line).matches()) {
                    continue;
                }
                if (marked.matches()) {
                    duck.add(marked.group(1).strip());
                    final var create = TABLE.matcher(marked.group(1).strip());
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
            out.add(new Entry(id, statements, List.copyOf(duck), table));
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
     * {@code value} of {@code field} in the form DuckDB's answers are compared in, as the Dart library's
     * differential writes it: a scalar as {@link #canonical} gives it, binary as DuckDB writes a BLOB, and a list,
     * struct or map as text of its parts in {@link #untyped} form ({@code [1, 2]}, {@code {k: v}}), each part shaped
     * by its own field first (a decimal at its scale, a date as its day).
     */
    static Object shaped(final Field field, final Object value) {
        return switch (value) {
            case null -> null;
            case byte[] bytes -> untyped(blob(bytes));
            case List<?> list -> untyped(part(field, list));
            case Map<?, ?> map -> untyped(part(field, map));
            default -> canonical(field, value);
        };
    }

    /**
     * {@code value} of {@code field} nested in a list, struct or map: a decimal as a {@link BigDecimal} at its
     * scale, a date as its day's text, and a list, struct or map with each of its parts so.
     */
    private static Object part(final Field field, final Object value) {
        final var children = field.children() == null ? List.<Field>of() : field.children();
        return switch (value) {
            case null -> null;
            case BigInteger unscaled when field.type() == DataType.DECIMAL -> new BigDecimal(unscaled,
                    field.scale() == null ? 0 : field.scale());
            case Instant day when field.type() == DataType.DATE -> canonical(field, day);
            case List<?> list when !children.isEmpty() -> list.stream().map(item -> part(children.getFirst(), item))
                    .toList();
            case Map<?, ?> map when field.type() == DataType.STRUCT -> {
                final var out = new LinkedHashMap<Object, Object>();
                children.forEach(member -> out.put(member.name(), part(member, map.get(member.name()))));
                yield out;
            }
            case Map<?, ?> map when !children.isEmpty() -> {
                // A map's children are its key and value, or one key_value struct of them.
                final var pair = children.size() == 2 ? children : children.getFirst().children();
                final var out = new LinkedHashMap<Object, Object>();
                map.forEach((key, item) -> out.put(part(pair.getFirst(), key), part(pair.getLast(), item)));
                yield out;
            }
            default -> value;
        };
    }

    /**
     * A value of no known type, as DuckDB's JSON gives one or as a part of a nested value, in the form of
     * {@link #shaped}: numbers as normalized decimal text, DuckDB's date, timestamp and time text as the engine's.
     */
    static Object untyped(final Object value) {
        return switch (value) {
            case null -> null;
            case Boolean flag -> flag;
            case Double number -> real(number);
            case Float number -> real(number);
            case BigDecimal number -> number(number.toPlainString());
            case Number number -> number(number.toString());
            case Instant time -> trim(STAMP.format(time));
            case Duration time -> clock(time);
            case String text when NUMERIC.matcher(text).matches() -> number(text);
            case String text when BC.matcher(text).matches() -> before(text);
            case String text when STAMPED.matcher(text).find() -> stamp(text);
            case String text when CLOCK.matcher(text).matches() -> trim(text);
            case byte[] bytes -> untyped(blob(bytes));
            case List<?> list -> list.stream().map(item -> String.valueOf(untyped(item)))
                    .collect(Collectors.joining(", ", "[", "]"));
            case Map<?, ?> map -> map.entrySet().stream().map(item -> untyped(item.getKey()) + ": "
                    + untyped(item.getValue())).collect(Collectors.joining(", ", "{", "}"));
            default -> value.toString();
        };
    }

    /**
     * {@code bytes} as DuckDB writes a BLOB: printable ASCII as itself, but for {@code "}, {@code '} and
     * {@code \}, and every other byte as {@code \xHH}.
     */
    private static String blob(final byte[] bytes) {
        final var out = new StringBuilder();
        for (final var item : bytes) {
            final var code = item & 0xFF;
            if (code >= 0x20 && code < 0x7F && code != '"' && code != '\'' && code != '\\') {
                out.append((char) code);
            } else {
                out.append("\\x%02X".formatted(code));
            }
        }
        return out.toString();
    }

    /**
     * A timestamp as {@code YYYY-MM-DD HH:MM:SS[.fraction]}, without a zone mark or trailing fraction zeros.
     */
    private static String stamp(final String text) {
        return trim(text.replaceFirst("T", " ").replaceFirst("Z$", ""));
    }

    /**
     * DuckDB's {@code 0001-12-31 (BC)} in astronomical years ({@code 0000-12-31}, and {@code -0200-01-01} for
     * {@code 0201-01-01 (BC)}), with a timestamp's time after the mark.
     */
    private static String before(final String text) {
        final var match = BC.matcher(text);
        if (!match.matches()) {
            return text;
        }
        final var year = 1 - Integer.parseInt(match.group(1));
        final var form = year < 0 ? "-%04d".formatted(-year) : "%04d".formatted(year);
        return stamp(form + match.group(2) + match.group(3));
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
    static String reference(final Object value) {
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
            case List<?> list -> list.stream().map(Corpora::reference).collect(Collectors.joining(", ", "[", "]"));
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

    /**
     * {@code statement} with its placeholders replaced: {@code @DIR} by the entry's scratch directory {@code root}, and
     * {@code @FIXTURES} by the directory of the CSV fixtures, {@code src/test/resources/.../sql/csv}.
     */
    static String placed(final String statement, final Path root) {
        final var fixtures = Corpora.class.getResource("csv");
        try {
            return statement.replace("@DIR", root.toString()).replace("@FIXTURES", Path.of(fixtures.toURI())
                    .toString());
        } catch (final URISyntaxException error) {
            throw new IllegalStateException(error);
        }
    }

    private static String trim(final String text) {
        return text.contains(".") ? text.replaceFirst("0+$", "").replaceFirst("\\.$", "") : text;
    }

    /**
     * The answer here to {@code entry}, on a fresh writable correctness fixture, with its files under
     * {@code directory} and each value in {@code form}: {@link #canonical} for the answer files, {@link #shaped}
     * for DuckDB's.
     */
    static Answer answer(final Entry entry, final Path directory, final BiFunction<Field, Object, Object> form)
            throws IOException {
        final var root = Files.createTempDirectory(directory, "corpus");
        if (entry.table() != null && new DeltaWriter(DeltaOptions.defaults()).write(new LocalStorage(),
                Location.file(root.resolve("d").toString()), ok(Table.rows("d", List.of(),
                        new Schema(entry.table())))) instanceof Err<Long, ErrorDetails>(var error)) {
            return new Answer("setup: " + error, List.of(), null);
        }
        try (var engine = JoinTests.correctness(EngineOptions.builder().readOnly(false).external(true)
                .timeout(Duration.ofSeconds(30)).build())) {
            Table last = null;
            for (final var statement : entry.statements()) {
                switch (engine.execute(placed(statement, root))) {
                    case Ok<Table, ErrorDetails>(var value) -> last = value;
                    case Err<Table, ErrorDetails>(var error) -> {
                        assertFalse(error.cause() instanceof RuntimeException, () -> entry.id() + " threw: "
                                + error + " (" + error.cause() + ")");
                        return new Answer(error.kind().name().toLowerCase() + ": " + error.message(), List.of(),
                                null);
                    }
                }
            }
            final var fields = last.schema().fields();
            final var rows = new ArrayList<List<Object>>();
            for (var row = 0; row < last.size(); row++) {
                final var cells = new ArrayList<Object>();
                for (var column = 0; column < fields.size(); column++) {
                    cells.add(form.apply(fields.get(column), last.column(column).value(row)));
                }
                rows.add(cells);
            }
            return new Answer(null, fields.stream().map(Corpora::type).toList(), rows);
        }
    }

    /**
     * The lists of a corpus {@code resource}: its {@code -- deviations:}, {@code -- extensions:},
     * {@code -- known: ID=TAG} and {@code -- types:} lines, wherever they are.
     */
    static Lists lists(final String resource) throws IOException {
        final String text;
        try (var stream = Corpora.class.getResourceAsStream("parser/" + resource)) {
            text = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
        final var deviations = new LinkedHashSet<String>();
        final var extensions = new LinkedHashSet<String>();
        final var known = new LinkedHashMap<String, String>();
        final var types = new LinkedHashSet<String>();
        for (final var line : text.split("\n")) {
            final var header = HEADER.matcher(line);
            if (!header.matches()) {
                continue;
            }
            final var items = Stream.of(header.group(2).split(",")).map(String::strip)
                    .filter(item -> !item.isEmpty()).toList();
            switch (header.group(1)) {
                case "deviations" -> deviations.addAll(items);
                case "extensions" -> extensions.addAll(items);
                case "types" -> types.addAll(items);
                default -> items.forEach(pair -> known.put(pair.substring(0, pair.indexOf('=')).strip(),
                        pair.substring(pair.indexOf('=') + 1).strip()));
            }
        }
        return new Lists(Set.copyOf(deviations), Set.copyOf(extensions), Map.copyOf(known), Set.copyOf(types));
    }

    /**
     * The engine's type of {@code field} as the comparison writes it: the type's name, a decimal with its precision
     * and scale, and a nested type with its children ({@code list(int64)}, {@code struct(a int32, b string)},
     * {@code map(string, int64)}).
     */
    static String type(final Field field) {
        final var children = field.children() == null ? List.<Field>of() : field.children();
        final var kind = field.type();
        if (kind == DataType.DECIMAL) {
            return "decimal(" + field.precision() + "," + field.scale() + ")";
        }
        if (kind == DataType.LIST && !children.isEmpty()) {
            return "list(" + type(children.getFirst()) + ")";
        }
        if (kind == DataType.MAP && children.size() == 2) {
            return "map(" + type(children.getFirst()) + ", " + type(children.getLast()) + ")";
        }
        if (kind == DataType.MAP && children.size() == 1) {
            // A map's children may be one key_value struct of its key and value.
            return "map(" + children.getFirst().children().stream().map(Corpora::type)
                    .collect(Collectors.joining(", ")) + ")";
        }
        if (kind == DataType.STRUCT) {
            return "struct(" + children.stream().map(child -> child.name() + " " + type(child))
                    .collect(Collectors.joining(", ")) + ")";
        }
        return kind.label();
    }

    /**
     * DuckDB's type {@code text} (as DESCRIBE writes it) in the engine's form of {@link #type}: {@code BIGINT} is
     * {@code int64}, {@code DECIMAL(18,3)} is {@code decimal(18,3)}, {@code INTEGER[]} is {@code list(int32)}. A
     * type the engine has no counterpart for is DuckDB's name in lower case.
     */
    static String typeOf(final String text) {
        final var type = text.strip();
        if (type.endsWith("]")) {
            // A list (INTEGER[]) or a fixed-size array (INTEGER[3]).
            return "list(" + typeOf(type.substring(0, type.lastIndexOf('['))) + ")";
        }
        final var open = type.indexOf('(');
        final var head = (open < 0 ? type : type.substring(0, open)).strip().toUpperCase(Locale.ROOT);
        final var inner = open < 0 ? "" : type.substring(open + 1, type.lastIndexOf(')')).strip();
        return switch (head) {
            case "DECIMAL", "NUMERIC" -> "decimal(" + parts(inner).stream().map(String::strip)
                    .collect(Collectors.joining(",")) + ")";
            case "STRUCT" -> "struct(" + parts(inner).stream().map(Corpora::member)
                    .collect(Collectors.joining(", ")) + ")";
            case "MAP" -> "map(" + parts(inner).stream().map(Corpora::typeOf).collect(Collectors.joining(", "))
                    + ")";
            case "BOOLEAN" -> "boolean";
            case "TINYINT" -> "int8";
            case "SMALLINT" -> "int16";
            case "INTEGER" -> "int32";
            case "BIGINT" -> "int64";
            // The engine has no 128-bit integer: a HUGEINT (SUM of integers) is a DECIMAL(38,0), a UHUGEINT (a whole
            // literal past HUGEINT's range) a DECIMAL(39,0).
            case "HUGEINT" -> "decimal(38,0)";
            case "UHUGEINT" -> "decimal(39,0)";
            case "FLOAT" -> "float32";
            case "DOUBLE" -> "float64";
            case "VARCHAR" -> "string";
            case "BLOB" -> "binary";
            case "DATE" -> "date";
            case "TIME" -> "time";
            // The engine's TIMESTAMP is UTC and microseconds: DuckDB's zoned and other-precision timestamps are each
            // one.
            case "TIMESTAMP", "TIMESTAMP WITH TIME ZONE", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS" -> "timestamp";
            case "INTERVAL" -> "interval";
            case "NULL" -> "null";
            default -> type.toLowerCase(Locale.ROOT);
        };
    }

    /**
     * A STRUCT member {@code name TYPE} (the name possibly quoted) as {@code name type}.
     */
    private static String member(final String text) {
        final var member = text.strip();
        if (member.startsWith("\"")) {
            final var end = member.indexOf('"', 1);
            return member.substring(1, end) + " " + typeOf(member.substring(end + 1));
        }
        final var space = member.indexOf(' ');
        return member.substring(0, space) + " " + typeOf(member.substring(space + 1));
    }

    /**
     * {@code text} split at its top-level commas: none inside parentheses or quotes.
     */
    private static List<String> parts(final String text) {
        final var out = new ArrayList<String>();
        var depth = 0;
        var quoted = false;
        var start = 0;
        for (var index = 0; index < text.length(); index++) {
            final var character = text.charAt(index);
            if (character == '"') {
                quoted = !quoted;
            }
            if (quoted) {
                continue;
            }
            if (character == '(') {
                depth++;
            } else if (character == ')') {
                depth--;
            } else if (character == ',' && depth == 0) {
                out.add(text.substring(start, index));
                start = index + 1;
            }
        }
        out.add(text.substring(start));
        return out;
    }

    /**
     * Whether two answers agree as the differential compares them: both errors, of any kind, or the same rows, in
     * order when {@code ordered}, as a multiset otherwise. Names and types are not compared.
     */
    static boolean agree(final Answer ours, final Answer theirs, final boolean ordered) {
        if (ours.error() != null || theirs.error() != null) {
            return ours.error() != null && theirs.error() != null;
        }
        return ours.rows().size() == theirs.rows().size() && key(ours.rows(), ordered).equals(key(theirs.rows(),
                ordered));
    }

    private static String key(final List<List<Object>> rows, final boolean ordered) {
        final var texts = rows.stream().map(JSON::write);
        return (ordered ? texts : texts.sorted(Comparator.naturalOrder())).collect(Collectors.joining("\n"));
    }

    /**
     * Whether two answers have the same column types. An error, or an answer whose types are unknown, agrees with
     * any. DuckDB's DESCRIBE writes a NULL-typed column ({@code SELECT NULL}) as INTEGER, at any depth, so
     * {@code null} agrees with {@code int32}.
     */
    static boolean typed(final Answer ours, final Answer theirs) {
        if (!described(ours, theirs)) {
            return true;
        }
        final var mine = ours.types();
        final var other = theirs.types();
        if (mine.size() != other.size()) {
            return false;
        }
        for (var index = 0; index < mine.size(); index++) {
            final var a = mine.get(index).toLowerCase(Locale.ROOT);
            final var b = other.get(index).toLowerCase(Locale.ROOT);
            if (!a.equals(b) && !Set.of(a, b).equals(Set.of("null", "int32")) && !integral(a).equals(integral(b))) {
                return false;
            }
        }
        return true;
    }

    private static String integral(final String type) {
        return NESTED.matcher(type).replaceAll("int32");
    }

    /**
     * Whether both answers carry column types, so {@link #typed} compares them.
     */
    static boolean described(final Answer ours, final Answer theirs) {
        return ours.error() == null && theirs.error() == null && !ours.types().isEmpty()
                && !theirs.types().isEmpty();
    }

    /**
     * What a comparison of {@code ours} with DuckDB's {@code theirs} for the entry {@code id} comes to, by the
     * corpus's {@code lists}:
     * <ul>
     *   <li>a documented deviation counts while the engine rejects the query, an extension while it answers;</li>
     *   <li>a known defect counts while it differs, and is {@link Outcome#FIXED} once it matches;</li>
     *   <li>values that agree with types that do not are {@link Outcome#TYPE}, unless listed in {@code types},
     *       where types that agree are {@link Outcome#TYPED}.</li>
     * </ul>
     */
    static Outcome outcome(final String id, final Answer ours, final Answer theirs, final boolean ordered,
            final Lists lists) {
        final var task = lists.known().get(id);
        if (agree(ours, theirs, ordered)) {
            if (task != null) {
                return Outcome.FIXED;
            }
            final var deliberate = lists.types().contains(id);
            if (described(ours, theirs) && typed(ours, theirs) == deliberate) {
                return deliberate ? Outcome.TYPED : Outcome.TYPE;
            }
            return Outcome.MATCH;
        }
        if (lists.deviations().contains(id) && ours.error() != null) {
            return Outcome.DEVIATION;
        }
        if (lists.extensions().contains(id) && ours.error() == null) {
            return Outcome.EXTENSION;
        }
        return task != null ? Outcome.KNOWN : Outcome.MISMATCH;
    }

    /**
     * One corpus entry: its id, its statements, DuckDB's statements where they differ ({@code -- DUCK:} lines, or
     * empty), and the schema of the Delta table it starts from, or null.
     */
    record Entry(String id, List<String> statements, List<String> duck, List<Field> table) {

        /**
         * Whether row order is part of the answer: the compared statement sorts.
         */
        boolean ordered() {
            return ORDERED.matcher(statements.getLast()).find();
        }
    }

    /**
     * The lists of a corpus: the entries whose difference from DuckDB is a documented deviation (the engine rejects
     * the query on purpose) or extension (it answers on purpose), the known defects with their tags, and the entries
     * whose column types differ on purpose.
     */
    record Lists(Set<String> deviations, Set<String> extensions, Map<String, String> known, Set<String> types) {
    }

    /**
     * What a comparison of an entry comes to; the last four fail it.
     */
    enum Outcome {
        /**
         * The answers agree.
         */
        MATCH,
        /**
         * A documented deviation: the engine rejects the query on purpose.
         */
        DEVIATION,
        /**
         * A documented extension: the engine answers on purpose.
         */
        EXTENSION,
        /**
         * A known defect, still differing.
         */
        KNOWN,
        /**
         * An unexplained difference.
         */
        MISMATCH,
        /**
         * Values that agree with column types that differ, not listed.
         */
        TYPE,
        /**
         * Listed as differing in type, but the types agree: the list is stale.
         */
        TYPED,
        /**
         * A known defect that now matches: the list is stale.
         */
        FIXED;

        /**
         * Whether this outcome fails the comparison.
         *
         * @return whether it does
         */
        boolean fails() {
            return compareTo(MISMATCH) >= 0;
        }
    }

    /**
     * One side's answer: an error's kind and message, or rows of canonical values, with the column types when
     * known (empty otherwise).
     */
    record Answer(String error, List<String> types, List<List<Object>> rows) {

        @Override
        public String toString() {
            return error != null ? "error (" + error + ")" : JSON.write(rows);
        }
    }
}
