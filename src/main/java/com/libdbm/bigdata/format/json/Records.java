package com.libdbm.bigdata.format.json;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Encodings;
import com.libdbm.bigdata.util.JSON;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * JSON records as the reader takes them: one rule for every read path. A record is decoded with large integers
 * kept exact, must be an object, and is flattened when the options say so; in lenient mode a malformed or non-object
 * record is skipped with a warning instead of failing the read.
 */
final class Records {

    private static final Logger LOGGER = LoggerFactory.getLogger(Records.class);

    private final JSONOptions options;

    Records(final JSONOptions options) {
        this.options = options;
    }

    /**
     * Whether {@code text} could hold an unpaired surrogate, as {@link #paired} searches it.
     */
    static boolean surrogates(final String text) {
        // A loop, since a regular expression would try a match at each character. It finds a surrogate code unit
        // not in a pair, or the escape \\u of one.
        final var length = text.length();
        for (var i = 0; i < length; i++) {
            final var c = text.charAt(i);
            if (Character.isHighSurrogate(c) && i + 1 < length && Character.isLowSurrogate(text.charAt(i + 1))) {
                // A pair is one code point, which the expression's class never matched.
                i++;
                continue;
            }
            if (Character.isSurrogate(c)) {
                return true;
            }
            if (c == '\\' && i + 3 < length && text.charAt(i + 1) == 'u') {
                final var high = text.charAt(i + 2);
                final var next = text.charAt(i + 3);
                if ((high == 'd' || high == 'D') && (next >= '8' && next <= '9' || next >= 'a' && next <= 'f'
                        || next >= 'A' && next <= 'F')) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * {@code value}, decoded from {@code text}, unless a string or key in it holds an unpaired UTF-16 surrogate (an
     * escape such as {@code "\ud800"}): that is malformed, as DuckDB and pyarrow read it, and CORRUPT.
     * Only text that could hold one is searched.
     *
     * @param text  the JSON text
     * @param value its decoded value
     * @return the value, or an Err of kind CORRUPT
     */
    static Result<Object, ErrorDetails> paired(final String text, final Object value) {
        if (!surrogates(text)) {
            return Result.ok(value);
        }
        final var found = unpaired(value);
        if (found != null) {
            return Result.fail(Kind.CORRUPT, "JSON string " + quoted(found) + " holds an unpaired UTF-16 surrogate");
        }
        return Result.ok(value);
    }

    /**
     * The first string or key in {@code value} holding an unpaired surrogate, or null.
     */
    private static String unpaired(final Object value) {
        return switch (value) {
            case String text -> Encodings.unpaired(text) >= 0 ? text : null;
            case List<?> list -> {
                for (final var element : list) {
                    final var found = unpaired(element);
                    if (found != null) {
                        yield found;
                    }
                }
                yield null;
            }
            case Map<?, ?> map -> {
                for (final var entry : map.entrySet()) {
                    final var key = unpaired(entry.getKey());
                    final var found = key != null ? key : unpaired(entry.getValue());
                    if (found != null) {
                        yield found;
                    }
                }
                yield null;
            }
            case null, default -> null;
        };
    }

    /**
     * {@code text} as a JSON string, an unpaired surrogate as a lower-case escape.
     */
    private static String quoted(final String text) {
        final var written = JSON.write(text);
        final var out = new StringBuilder(written.length());
        for (var i = 0; i < written.length(); i++) {
            final var unit = written.charAt(i);
            if (Character.isHighSurrogate(unit) && i + 1 < written.length()
                    && Character.isLowSurrogate(written.charAt(i + 1))) {
                out.append(unit).append(written.charAt(++i));
            } else if (Character.isSurrogate(unit)) {
                out.append(String.format("\\u%04x", (int) unit));
            } else {
                out.append(unit);
            }
        }
        return out.toString();
    }

    private static String kind(final Object value) {
        return switch (value) {
            case null -> "null";
            case List<?> ignored -> "an array";
            case String ignored -> "a string";
            case Boolean ignored -> "a boolean";
            default -> "a number";
        };
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> cast(final Map<?, ?> map) {
        return (Map<String, Object>) map;
    }

    /**
     * The failure of a flattening that makes {@code key} twice.
     *
     * @param key the dotted key made twice
     * @return an error of kind CORRUPT
     */
    static ErrorDetails collision(final String key) {
        return new ErrorDetails(Kind.CORRUPT, "JSON flattening produced the duplicate field \"" + key + "\": a "
                + "literal key and a nested path collide on it. Read with flatten(false), or rename the field.");
    }

    /**
     * Each record's arrays as one row per element, the longest array deciding the rows and a shorter one padded
     * with nulls, failing the moment the rows would pass {@code max}: expansion multiplies rows, so the cap is
     * checked as rows are made rather than after.
     *
     * @return the rows, or an Err of kind LIMIT
     */
    static Result<List<Map<String, Object>>, ErrorDetails> expand(final List<Map<String, Object>> records,
            final Long max) {
        final var expanded = new ArrayList<Map<String, Object>>();
        for (final var record : records) {
            final var arrays = new LinkedHashMap<String, List<?>>();
            final var scalars = new LinkedHashMap<String, Object>();
            record.forEach((key, value) -> {
                if (value instanceof List<?> array) {
                    arrays.put(key, array);
                } else {
                    scalars.put(key, value);
                }
            });
            final var count = arrays.isEmpty() ? 1 : arrays.values().stream().mapToInt(List::size).max().orElse(0);
            for (var i = 0; i < count; i++) {
                if (max != null && expanded.size() == max) {
                    return Result.fail(Kind.LIMIT, "JSON exceeds maxRows=" + max + " once expandArrays expands its "
                            + "arrays into rows; pass ScanOptions.builder().maxRows(null) to allow it");
                }
                if (arrays.isEmpty()) {
                    expanded.add(record);
                    continue;
                }
                final var row = new LinkedHashMap<String, Object>(scalars);
                final var index = i;
                arrays.forEach((key, array) -> row.put(key, index < array.size() ? array.get(index) : null));
                expanded.add(row);
            }
        }
        return Result.ok(expanded);
    }

    /**
     * A schema of every key of {@code columns}, in their order, each a nullable string: the schema of a read that does
     * not infer types.
     *
     * @param columns the records' values, a list a key, in the order the keys are first seen
     * @return the schema
     */
    static Schema strings(final Map<String, List<Object>> columns) {
        return new Schema(columns.keySet().stream().map(name -> Field.of(name, DataType.STRING)).toList());
    }

    /**
     * The failure of a projection naming a column {@code schema} lacks, for a scan or batch read.
     *
     * @param schema     the schema read
     * @param projection the columns asked for
     * @return an Err of kind INVALID naming the missing columns in the projection's order, or null when all are there
     */
    static <T> Result<T, ErrorDetails> unknown(final Schema schema, final List<String> projection) {
        final var names = schema.names();
        final var missing = projection.stream().filter(name -> !names.contains(name)).toList();
        return missing.isEmpty() ? null
                : Result.fail(Kind.INVALID, "Unknown column(s) in projection: " + String.join(", ", missing));
    }

    /**
     * The schema inferred from {@code columns}: a field holding an object, at any depth of its arrays, is a STRUCT,
     * MAP or LIST as {@link Shape} infers it; the others are as {@link Schema#infer} infers them, integers widened and
     * text that holds dates or timestamps typed as such.
     *
     * @param columns the values of every record of a whole read or a streamed read's sample, a list a key, in the
     *                order the keys are first seen, null where a record lacks the key
     * @param max     the most columns, counting STRUCT members ({@link JSONOptions#maxColumns})
     * @return the schema, or an Err of kind LIMIT past {@code max} columns
     */
    static Result<Schema, ErrorDetails> infer(final Map<String, List<Object>> columns, final int max) {
        if (columns.size() > max) {
            return wide(max);
        }
        final var flat = temporal(widened(Schema.infer(columns, true, Integer.MAX_VALUE)), columns);
        final var fields = new ArrayList<Field>(flat.size());
        for (final var field : flat.fields()) {
            final var shape = new Shape();
            columns.get(field.name()).forEach(shape::add);
            fields.add(shape.nested() ? shape.field(field.name()).withNullable(field.nullable()) : field);
        }
        if (Shape.columns(fields) > max) {
            return wide(max);
        }
        return Result.ok(new Schema(fields, flat.metadata()));
    }

    private static Result<Schema, ErrorDetails> wide(final int max) {
        return Result.fail(Kind.LIMIT, "JSON infers more than the " + max + " columns JSONOptions.maxColumns allows");
    }

    /**
     * Each value of a STRUCT, MAP or LIST field of {@code schema} in {@code columns}, and each object or array in a
     * text field, in the form its column holds ({@link Shape#conform}), in place.
     *
     * @return null, or an Err of kind SCHEMA for a value of another kind
     */
    static Result<Table, ErrorDetails> conform(final Map<String, List<Object>> columns, final Schema schema) {
        for (final var field : schema.fields()) {
            final var type = field.type();
            final var text = type == DataType.STRING;
            final var values = columns.get(field.name());
            if (values == null || !text && type != DataType.STRUCT && type != DataType.MAP && type != DataType.LIST) {
                continue;
            }
            for (var i = 0; i < values.size(); i++) {
                final var value = values.get(i);
                if (value == null || (text && !(value instanceof Map) && !(value instanceof List))) {
                    continue;
                }
                final var conformed = Shape.conform(value, field, field.name());
                if (!(conformed instanceof Ok<Object, ErrorDetails>(var form))) {
                    return conformed.cast();
                }
                values.set(i, form);
            }
        }
        return null;
    }

    /**
     * {@code schema} with each integer field widened to int64, as DuckDB reads a JSON integer: a
     * sample sees only some of the values, so a narrower width would fail on a wider value further on, and every
     * read of the same input gives the same type.
     */
    static Schema widened(final Schema schema) {
        return new Schema(schema.fields().stream()
                .map(field -> field.type().integer() ? field.withType(DataType.INT64) : field).toList());
    }

    /**
     * {@code schema} with each text field whose values in {@code columns} are all dates, or all timestamps, typed DATE
     * or TIMESTAMP, as DuckDB infers them ({@link Conversions#temporal}).
     */
    static Schema temporal(final Schema schema, final Map<String, List<Object>> columns) {
        final var fields = new ArrayList<Field>(schema.size());
        for (final var field : schema.fields()) {
            final var texts = field.type() == DataType.STRING ? texts(columns.get(field.name())) : null;
            final var type = texts == null ? null : Conversions.temporal(texts).orElse(null);
            fields.add(type == null ? field : field.withType(type));
        }
        return new Schema(fields, schema.metadata());
    }

    /**
     * The non-null {@code values} when every one is text, or null.
     */
    private static List<String> texts(final List<Object> values) {
        final var texts = new ArrayList<String>();
        for (final var value : values) {
            if (value == null) {
                continue;
            }
            if (!(value instanceof String text)) {
                return null;
            }
            texts.add(text);
        }
        return texts;
    }

    /**
     * Each integer past a {@code long} in a DECIMAL field of {@code schema} in {@code columns} as a {@link Decimal} of
     * scale 0, in place: a {@code BigInteger} in a decimal column is its unscaled value, so beside a decimal of scale 1
     * {@code 18446744073709551615} would read as {@code 1844674407370955161.5}.
     */
    private static void exact(final Map<String, List<Object>> columns, final Schema schema) {
        for (final var field : schema.fields()) {
            final var values = columns.get(field.name());
            if (field.type() != DataType.DECIMAL || values == null) {
                continue;
            }
            for (var i = 0; i < values.size(); i++) {
                if (values.get(i) instanceof BigInteger integer) {
                    values.set(i, new Decimal(integer, 0));
                }
            }
        }
    }

    /**
     * Each text value of a DATE or TIMESTAMP field of {@code schema} in {@code columns} as its moment, in place: a
     * date at its day, a zoned timestamp at its UTC instant. Text that names no moment is left for the batch check
     * to report. An integer past a {@code long} in a DECIMAL field becomes a {@link Decimal}
     * first.
     */
    static void moments(final Map<String, List<Object>> columns, final Schema schema) {
        exact(columns, schema);
        for (final var field : schema.fields()) {
            final var type = field.type();
            final var values = columns.get(field.name());
            if (type != DataType.DATE && type != DataType.TIMESTAMP || values == null) {
                continue;
            }
            for (var i = 0; i < values.size(); i++) {
                if (values.get(i) instanceof String text) {
                    final var at = Conversions.parse(text);
                    if (at.isPresent()) {
                        values.set(i, type == DataType.DATE ? Conversions.day(at.get()) : at.get());
                    }
                }
            }
        }
    }

    /**
     * The table of {@code columns} under {@code schema}, each column built from its list as a table of row maps
     * builds it ({@link Columns#of(Schema, Map, int, boolean)}); a field {@code columns} lacks is null in every row.
     *
     * @param columns the records' values, a list a key, each of {@code rows} values
     * @param rows    the records
     * @param schema  the table's schema
     * @param strict  whether a value its field contradicts is INVALID rather than coerced, as for a caller's schema
     * @return the table, empty for no records, or an Err of kind INVALID
     */
    static Result<Table, ErrorDetails> table(final Map<String, List<Object>> columns, final int rows,
            final Schema schema, final boolean strict) {
        if (rows == 0) {
            return Result.ok(Table.empty("json_data", schema));
        }
        return Columns.of(schema, columns, rows, strict).then(built -> Table.of("json_data", built, schema));
    }

    /**
     * {@code text} decoded as one record, built as a map.
     *
     * @param where the record's place for the error or warning ({@code on line 3}, {@code at array element 2})
     * @return the record, null when lenient mode skips it, or an Err of kind CORRUPT
     */
    private Result<Map<String, Object>, ErrorDetails> record(final String text, final String where) {
        final var parsed = JSON.parse(text, true, true);
        final var decoded = parsed instanceof Ok<Object, ErrorDetails>(var raw) ? paired(text, raw) : parsed;
        if (!(decoded instanceof Ok<Object, ErrorDetails>(var value))) {
            return malformed(decoded.error(), where);
        }
        return object(value, where);
    }

    /**
     * A record that failed to decode: CORRUPT, or skipped with a warning in lenient mode (an Ok of null).
     */
    private <T> Result<T, ErrorDetails> malformed(final ErrorDetails failure, final String where) {
        if (options.strict()) {
            return Result.fail(Kind.CORRUPT, "Invalid JSON " + where + ": " + failure.message());
        }
        LOGGER.warn("JSON: skipped a malformed record {}", where);
        return Result.ok(null);
    }

    /**
     * {@code text} decoded as one record into {@code into}, its members given to it as the parser reads them, with no
     * map for the record. Text that could hold an unpaired surrogate, and every record of a read that expands arrays,
     * is decoded as {@link #record} decodes it and then added, so the surrogate check sees the record whole.
     *
     * @param text  the record's text
     * @param where the record's place for the error or warning
     * @param into  the lists the record goes to
     * @return Ok of true when the record is taken, of false when lenient mode skips it, or an Err of kind CORRUPT
     */
    Result<Boolean, ErrorDetails> decode(final String text, final String where, final Lists into) {
        if (into.expands() || surrogates(text)) {
            final var record = record(text, where);
            if (!(record instanceof Ok<Map<String, Object>, ErrorDetails>(var value))) {
                return record.cast();
            }
            if (value != null) {
                into.add(value);
            }
            return Result.ok(value != null);
        }
        final var parsed = JSON.parse(text, true, true, into, false);
        if (!(parsed instanceof Ok<Object, ErrorDetails>(var value))) {
            return this.<Boolean>malformed(parsed.error(), where).map(ignored -> false);
        }
        if (value == into) {
            return Result.ok(true);
        }
        return object(value, where).map(ignored -> false);
    }

    /**
     * {@code value} as a record.
     *
     * @return the record, null when lenient mode skips a non-object, or an Err of kind CORRUPT
     */
    Result<Map<String, Object>, ErrorDetails> object(final Object value, final String where) {
        if (value instanceof Map<?, ?> map) {
            @SuppressWarnings("unchecked")
            final var record = (Map<String, Object>) map;
            return Result.ok(record);
        }
        if (options.strict()) {
            return Result.fail(Kind.CORRUPT, "Expected a JSON object " + where + ", got " + kind(value));
        }
        LOGGER.warn("JSON: skipped a non-object {}", where);
        return Result.ok(null);
    }

    /**
     * {@code record} with nested objects joined into dotted keys, down to the options' depth. Joining is not
     * one-to-one (a literal {@code a.b} and a nested {@code a}/{@code b} both make {@code a.b}), and flattening cannot
     * be undone, so a collision is rejected rather than resolved by key order.
     *
     * @return the flat record, or an Err of kind CORRUPT for a collision
     */
    Result<Map<String, Object>, ErrorDetails> flattened(final Map<String, Object> record) {
        final var result = new LinkedHashMap<String, Object>();
        final var failure = flatten(record, "", 0, (key, value) -> {
            if (result.containsKey(key)) {
                return collision(key);
            }
            result.put(key, value);
            return null;
        });
        return failure == null ? Result.ok(result) : Result.err(failure);
    }

    /**
     * The members of one record, {@code keys} and their {@code values} (no key twice), flattened into {@code into} as
     * {@link #flattened} flattens the record they make.
     *
     * @return the collision {@code into} reports, or null
     */
    ErrorDetails flatten(final List<String> keys, final List<Object> values, final Target into) {
        if (options.depth() == 0) {
            final var record = new LinkedHashMap<String, Object>();
            for (var i = 0; i < keys.size(); i++) {
                record.put(keys.get(i), values.get(i));
            }
            return flatten(record, "", 0, into);
        }
        for (var i = 0; i < keys.size(); i++) {
            final var failure = member("", keys.get(i), values.get(i), 0, into);
            if (failure != null) {
                return failure;
            }
        }
        return null;
    }

    private ErrorDetails flatten(final Map<String, Object> object, final String prefix, final int depth,
            final Target into) {
        if (depth >= options.depth()) {
            return into.put(prefix, object);
        }
        for (final var entry : object.entrySet()) {
            final var failure = member(prefix, entry.getKey(), entry.getValue(), depth, into);
            if (failure != null) {
                return failure;
            }
        }
        return null;
    }

    /**
     * One member of an object at {@code depth} under {@code prefix}, flattened into {@code into}.
     */
    private ErrorDetails member(final String prefix, final String key, final Object value, final int depth,
            final Target into) {
        final var name = prefix.isEmpty() ? key : prefix + options.separator() + key;
        return value instanceof Map<?, ?> nested ? flatten(cast(nested), name, depth + 1, into)
                : into.put(name, value);
    }

    /**
     * Where a flattened member goes.
     */
    interface Target {

        /**
         * Takes a member at its dotted key.
         *
         * @param key   the dotted key
         * @param value the member's value
         * @return the failure when the record already holds the key, or null
         */
        ErrorDetails put(String key, Object value);
    }
}
