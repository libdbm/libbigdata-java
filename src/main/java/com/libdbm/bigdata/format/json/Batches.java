package com.libdbm.bigdata.format.json;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;

import java.math.BigInteger;
import java.time.Instant;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.function.IntFunction;
import java.util.function.Predicate;

/**
 * Records as tables of up to {@code size} rows. The schema is fixed before the first batch,
 * from the caller's schema or a leading sample, and every batch has it. The sample reads on past
 * {@link JSONOptions#sample} while a field is null in every record of it, up to {@link JSONOptions#limit}. A sampled
 * schema cannot be widened for batches already handed out, so a later record with a field outside it is CORRUPT,
 * and a later value of another kind is SCHEMA naming the record and column; with a projection or a caller's schema,
 * unknown fields are dropped instead. Each record is decoded straight into the value lists of the sample or of its
 * batch ({@link Lists}), with no map a record. A failure is the last element.
 */
final class Batches implements Iterator<Result<Table, ErrorDetails>> {

    private final JSONOptions options;
    private final Location location;
    private final Records records;
    private final Iterator<Result<String, ErrorDetails>> raw;
    private final IntFunction<String> where;
    private final boolean blank;
    private final int size;
    private final List<String> projection;
    private final Schema given;
    private final Integer limit;

    private final Lists sample;
    private int number;
    private int cursor;
    private Schema schema;
    private List<String> names;
    private boolean drop;
    private boolean started;
    private boolean done;
    private long emitted;
    private Result<Table, ErrorDetails> next;

    /**
     * The batches of the records of {@code raw}.
     *
     * @param raw   each record's text, a failure the last element
     * @param where a record's place by its number, for the error or warning ({@code on line 3})
     * @param blank whether a blank record is skipped and each is stripped (JSON Lines)
     */
    Batches(final JSONOptions options, final Location location, final Records records,
            final Iterator<Result<String, ErrorDetails>> raw, final IntFunction<String> where, final boolean blank,
            final int size, final List<String> projection, final Schema given, final Integer limit) {
        this.options = options;
        this.location = location;
        this.records = records;
        this.raw = raw;
        this.where = where;
        this.blank = blank;
        this.size = size;
        this.projection = projection;
        this.given = given;
        this.limit = limit;
        this.sample = new Lists(records, options);
    }

    /**
     * The type of a decoded JSON {@code value}, for a message.
     */
    private static String kind(final Object value) {
        return switch (value) {
            case Long ignored -> "an integer";
            case BigInteger ignored -> "an integer";
            case Double ignored -> "a float64";
            case String ignored -> "a string";
            case Boolean ignored -> "a boolean";
            case List<?> ignored -> "a list";
            default -> "an object";
        };
    }

    @Override
    public boolean hasNext() {
        if (next == null && !done) {
            if (!started) {
                started = true;
                final var failure = start();
                if (failure != null || schema == null) {
                    done = true;
                    next = failure;
                    return next != null;
                }
            }
            next = batch();
            if (next == null || !next.ok()) {
                done = true;
            }
        }
        return next != null;
    }

    @Override
    public Result<Table, ErrorDetails> next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        final var batch = next;
        next = null;
        return batch;
    }

    /**
     * Decodes records into {@code into} until one is taken: a blank line is skipped (JSON Lines), and so is a record
     * lenient mode rejects.
     *
     * @return Ok of true when a record is taken, of false at the end, or the failure
     */
    private Result<Boolean, ErrorDetails> pull(final Lists into) {
        while (raw.hasNext()) {
            final var item = raw.next();
            if (!(item instanceof Ok<String, ErrorDetails>(var text))) {
                return item.cast();
            }
            number++;
            final var trimmed = blank ? text.strip() : text;
            if (blank && trimmed.isEmpty()) {
                continue;
            }
            final var taken = records.decode(trimmed, where.apply(number), into);
            if (!(taken instanceof Ok<Boolean, ErrorDetails>(var value))) {
                return taken;
            }
            if (into.failure() != null) {
                return Result.err(into.failure());
            }
            if (value) {
                return taken;
            }
        }
        return Result.ok(false);
    }

    /**
     * Reads the sample and fixes the schema; the failure, or null (with no schema when there are no records).
     */
    private Result<Table, ErrorDetails> start() {
        while (sample.rows() < options.sample()) {
            final var taken = pull(sample);
            if (!(taken instanceof Ok<Boolean, ErrorDetails>(var value))) {
                return taken.cast();
            }
            if (!value) {
                break;
            }
        }
        if (sample.rows() == 0) {
            return null;
        }
        if (given == null && options.infer()) {
            final var failure = extend();
            if (failure != null) {
                return failure;
            }
        }
        final var columns = sample.values(sample.rows());
        final var inferred = given != null ? Result.<Schema, ErrorDetails>ok(given)
                : options.infer() ? Records.infer(columns, options.maxColumns())
                        : Result.<Schema, ErrorDetails>ok(Records.strings(columns));
        if (!(inferred instanceof Ok<Schema, ErrorDetails>(var found))) {
            return inferred.cast();
        }
        var resolved = found;
        if (projection != null) {
            final Result<Table, ErrorDetails> unknown = Records.unknown(resolved, projection);
            if (unknown != null) {
                return unknown;
            }
            final var keep = Set.copyOf(projection);
            resolved = new Schema(resolved.fields().stream().filter(field -> keep.contains(field.name())).toList());
        }
        schema = resolved;
        drop = projection != null || given != null;
        names = schema.fields().stream().map(Field::name).toList();
        return null;
    }

    /**
     * Reads on past the sample while a field is null or absent in every record of it, up to the options' limit: such
     * a field would otherwise be a string, though its values further on are numbers. The records read join the
     * sample, which feeds the first batch.
     *
     * @return the failure reading a record, or null
     */
    private Result<Table, ErrorDetails> extend() {
        final var empty = new HashSet<String>();
        sample.values(sample.rows()).forEach((key, values) -> {
            if (values.stream().allMatch(Objects::isNull)) {
                empty.add(key);
            }
        });
        while (!empty.isEmpty() && sample.rows() < options.limit()) {
            final var taken = pull(sample);
            if (!(taken instanceof Ok<Boolean, ErrorDetails>(var value))) {
                return taken.cast();
            }
            if (!value) {
                break;
            }
            final var row = sample.rows() - 1;
            empty.removeIf(key -> sample.value(key, row) != null);
        }
        return null;
    }

    /**
     * Whether each value of {@code columns} is of its column's kind under the sampled schema, so a later record that
     * does not fit is named rather than failing as a conversion.
     *
     * @param columns the batch, after {@code count} records in earlier batches
     * @return an Err of kind SCHEMA naming the first value that does not fit, or null
     */
    private Result<Table, ErrorDetails> fit(final Map<String, List<Object>> columns, final long count) {
        for (final var field : schema.fields()) {
            final var type = field.type();
            final Predicate<Object> fits;
            if (type.integer()) {
                fits = value -> value instanceof Long;
            } else if (type == DataType.FLOAT32 || type == DataType.FLOAT64) {
                // A float column inferred past DECIMAL(38) holds the exact numbers it was inferred from.
                fits = value -> value instanceof Long || value instanceof Double || value instanceof BigInteger
                        || value instanceof Decimal;
            } else if (type == DataType.DECIMAL) {
                fits = value -> value instanceof Long || value instanceof Double || value instanceof BigInteger
                        || value instanceof Decimal;
            } else if (type == DataType.BOOLEAN) {
                fits = value -> value instanceof Boolean;
            } else if (type == DataType.DATE || type == DataType.TIMESTAMP) {
                fits = value -> value instanceof Instant;
            } else {
                continue;
            }
            final var values = columns.get(field.name());
            for (var index = 0; values != null && index < values.size(); index++) {
                final var value = values.get(index);
                if (value == null || fits.test(value)) {
                    continue;
                }
                return Result.fail(Kind.SCHEMA, "JSON record " + (count + index + 1) + " of " + location
                        + ": column \"" + field.name() + "\" is " + type.label() + ", inferred from the first "
                        + sample.rows() + " record(s), but holds " + kind(value) + ", "
                        + (value instanceof String text ? JSON.write(text) : value)
                        + "; pass an explicit schema or a larger sample");
            }
        }
        return null;
    }

    private Result<Table, ErrorDetails> batch() {
        final var lists = new Lists(records, options, names, drop, sample.rows());
        while (lists.rows() < size && (limit == null || emitted < limit)) {
            if (cursor < sample.rows()) {
                lists.copy(sample, cursor++);
            } else {
                final var taken = pull(lists);
                if (!(taken instanceof Ok<Boolean, ErrorDetails>(var value))) {
                    return taken.cast();
                }
                if (!value) {
                    break;
                }
            }
            emitted++;
        }
        if (lists.rows() == 0) {
            return null;
        }
        final var columns = lists.values(lists.rows());
        Records.moments(columns, schema);
        final var conformed = Records.conform(columns, schema);
        if (conformed != null) {
            return conformed;
        }
        if (given == null) {
            final var failure = fit(columns, emitted - lists.rows());
            if (failure != null) {
                return failure;
            }
        }
        // Only a caller's schema is a strict contract; a sampled one is derived from these records, so a value it
        // widens is coerced.
        return Records.table(columns, lists.rows(), schema, given != null);
    }
}
