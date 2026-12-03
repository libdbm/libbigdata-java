package com.libdbm.bigdata.format.iceberg.internal;

import com.libdbm.bigdata.core.ColumnBounds;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.iceberg.internal.Plan.DataFile;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Summary;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Data skipping. A data manifest is judged by its manifest-list partition
 * summaries, a data file by its partition values and its column bounds, each projected through its transform; both
 * are pruning hints, so missing or unreadable statistics keep the manifest or file, and the caller filters exactly.
 * Integer, float, decimal, string, boolean, date and timestamp columns are judged.
 */
public final class Pruning {

    /**
     * The first 16 characters of a UUID's text, which a truncated STRING-form bound of one holds; an upper bound's
     * last character is incremented, so may be the character after a hexadecimal digit.
     */
    private static final Pattern PREFIX = Pattern.compile("^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F][0-9a-gA-G:]$");

    /**
     * The zero UUID's text, whose tail completes a truncated bound's.
     */
    private static final String ZERO = "00000000-0000-0000-0000-000000000000";

    private Pruning() {
    }

    /**
     * Each partition spec's fields by spec id, in order.
     *
     * @param json  the metadata
     * @param names the bound schema's top-level column names by field id
     * @param table the table, for the message
     * @return the fields of each spec
     * @throws Malformed as {@link Specs#specs} fails
     */
    public static Map<Integer, List<Part>> specs(final Map<String, Object> json, final Map<Integer, String> names,
            final String table) {
        final var specs = new LinkedHashMap<Integer, List<Part>>();
        for (final var spec : Specs.specs(json, table)) {
            final var parts = new ArrayList<Part>(spec.fields().size());
            for (final var field : spec.fields()) {
                parts.add(new Part(field.name(), names.get(field.source()), field.parsed().orElse(null)));
            }
            specs.put(spec.id(), parts);
        }
        return specs;
    }

    /**
     * The ids of the top-level fields of {@code definition}, a schema's JSON, declared {@code timestamp_ns} or
     * {@code timestamptz_ns}, whose bounds count nanoseconds.
     *
     * @param definition the schema's JSON
     * @return the ids
     */
    public static Set<Integer> nanos(final Map<?, ?> definition) {
        final var ids = new HashSet<Integer>();
        if (definition.get("fields") instanceof List<?> fields) {
            for (final var field : fields) {
                if (field instanceof Map<?, ?> object && object.get("id") instanceof Long id
                        && ("timestamp_ns".equals(object.get("type")) || "timestamptz_ns".equals(object.get("type")))) {
                    ids.add(id.intValue());
                }
            }
        }
        return Set.copyOf(ids);
    }

    /**
     * Whether a data manifest might hold a row matching {@code filter}, judged from its manifest-list partition
     * {@code summaries}, one per field of its spec, in order. A summary holds
     * partition values, of the transform's result type, so the source range they cover bounds the column
     * ({@link Transform#span}), and a bucket field's range of buckets must hold the hash of one of the filter's
     * equality values. Absent summaries, or a spec the metadata does not declare, keep the manifest.
     *
     * @param summaries the manifest's partition summaries, or null
     * @param fields    the fields of its spec, or null
     * @param filter    the filter
     * @param schema    the bound schema
     * @param uuids     the ids of the bound schema's {@code uuid} fields, whose 16-byte bounds read as text
     * @param nanos     the ids of its nanosecond timestamp fields ({@link #nanos})
     * @return false only when the manifest cannot hold a matching row
     */
    public static boolean summaries(final List<Summary> summaries, final List<Part> fields, final RowFilter filter,
            final Schema schema, final Set<Integer> uuids, final Set<Integer> nanos) {
        if (summaries == null || fields == null) {
            return true;
        }
        final var bounds = new HashMap<String, ColumnBounds>();
        for (var i = 0; i < fields.size() && i < summaries.size(); i++) {
            final var part = fields.get(i);
            final var column = part.source();
            if (column == null || !filter.columns().contains(column)) {
                continue;
            }
            final var field = schema.field(column);
            final var transform = part.transform();
            if (field.isEmpty() || transform == null || !ColumnBounds.judged(field.get().type())) {
                continue;
            }
            final var kind = transform.result(field.get().type());
            if (kind.isEmpty()) {
                continue;
            }
            final var summary = summaries.get(i);
            final var values = field.get().withType(kind.get());
            final var uuid = transform instanceof Transform.Identity && uuids.contains(field.get().id());
            final var low = decode(summary.lower(), values, uuid, nanos);
            final var high = decode(summary.upper(), values, uuid, nanos);
            if (!bucketed(part, field.get(), filter, low, high, uuids)) {
                return false;
            }
            final var projected = projected(part, field.get(), low, high, 1, summary.nulls() ? null : 0L);
            if (projected == null || bounds.containsKey(column)) {
                continue;
            }
            bounds.put(column, new ColumnBounds(projected.min(), projected.max(), projected.nulls(),
                    Boolean.FALSE.equals(summary.nans()) ? 0L : null, 1, true));
        }
        return filter.keep(bounds);
    }

    /**
     * Whether data file {@code file} might hold a row matching {@code filter}, judged from its partition values and
     * its {@code lower_bounds}, {@code upper_bounds}, {@code null_value_counts} and {@code nan_value_counts}.
     * An identity partition value is the column's exact bound; a bucket value must be the hash
     * of one of the filter's equality values; a file without its column's bounds is bounded by the source range
     * another transform's value proves (a day, a truncated width), and a NULL value of one by NULL. Missing
     * statistics keep the file. The columns of {@code known} are judged by the bounds it gives them: the
     * columns the file lacks, all NULL.
     *
     * @param file   the data file
     * @param fields the fields of the spec it was written under, or null
     * @param filter the filter
     * @param schema the bound schema
     * @param known  bounds that override the file's own, by column name
     * @param uuids  the ids of the bound schema's {@code uuid} fields, whose 16-byte bounds read as text
     * @param nanos  the ids of its nanosecond timestamp fields ({@link #nanos})
     * @return false only when the file cannot hold a matching row
     */
    public static boolean file(final DataFile file, final List<Part> fields, final RowFilter filter,
            final Schema schema, final Map<String, ColumnBounds> known, final Set<Integer> uuids,
            final Set<Integer> nanos) {
        final long rows = file.records();
        final var partition = file.partition();
        final var bounds = new HashMap<String, ColumnBounds>();
        for (final var column : filter.columns()) {
            if (known.containsKey(column)) {
                bounds.put(column, known.get(column));
                continue;
            }
            final var found = schema.field(column);
            if (found.isEmpty() || !ColumnBounds.judged(found.get().type())) {
                continue;
            }
            final var field = found.get();
            final var parts = fields == null ? List.<Part>of() : fields.stream().filter(part -> column.equals(
                    part.source()) && partition.containsKey(part.name())).toList();
            for (final var part : parts) {
                final var raw = partition.get(part.name());
                if (!bucketed(part, field, filter, raw, raw, uuids)) {
                    return false;
                }
            }
            final var identity = parts.stream().filter(part -> part.transform() instanceof Transform.Identity)
                    .findFirst();
            if (identity.isPresent()) {
                final var raw = partition.get(identity.get().name());
                final var value = ColumnBounds.typed(raw, field.type(), scale(field), false);
                if (raw != null && value == null) {
                    continue;
                }
                bounds.put(column, ColumnBounds.exact(value, rows));
                continue;
            }
            final var id = field.id();
            if (id == null || get(file.lower(), id) == null) {
                ColumnBounds projected = null;
                for (final var part : parts) {
                    // A void field's value is NULL whatever the column holds, so it bounds nothing.
                    if (part.transform() instanceof Transform.Null) {
                        continue;
                    }
                    final var raw = partition.get(part.name());
                    projected = raw == null ? ColumnBounds.exact(null, rows) : projected(part, field, raw, raw, rows,
                            0L);
                    if (projected != null) {
                        break;
                    }
                }
                if (projected != null) {
                    bounds.put(column, projected);
                    continue;
                }
                if (id == null) {
                    continue;
                }
            }
            final var uuid = uuids.contains(id);
            bounds.put(column, new ColumnBounds(decode(get(file.lower(), id), field, uuid, nanos), decode(get(
                    file.upper(), id), field, uuid, nanos), get(file.nulls(), id), get(file.nans(), id), rows, true));
        }
        return filter.keep(bounds);
    }

    /**
     * The bounds of {@code field} that partition field {@code part} proves from the partition values {@code low}
     * and {@code high} (the least and greatest of a unit; equal for one file): the source range they cover, or null
     * when its transform gives none.
     */
    private static ColumnBounds projected(final Part part, final Field field, final Object low, final Object high,
            final long rows, final Long nulls) {
        final var transform = part.transform();
        if (transform == null || low == null || high == null) {
            return null;
        }
        final var from = transform.span(low, field.type());
        final var to = transform.span(high, field.type());
        if (from.isEmpty() || to.isEmpty()) {
            return null;
        }
        return new ColumnBounds(ColumnBounds.typed(from.get().low(), field.type(), scale(field), false),
                ColumnBounds.typed(to.get().high(), field.type(), scale(field), false), nulls, null, rows, true);
    }

    /**
     * Whether a bucket partition field {@code part} over {@code field}, whose units hold buckets {@code low} to
     * {@code high}, may hold a row {@code filter} matches: one of the filter's equality values on the column must hash
     * into that range. A decimal with digits past the column's scale equals no row, so it
     * names no bucket; one that fits hashes at the column's scale; a {@code uuid}, given as a UUID or its text, hashes
     * as its 16 bytes; a value the column's type does not hold keeps the unit.
     */
    private static boolean bucketed(final Part part, final Field field, final RowFilter filter, final Object low,
            final Object high, final Set<Integer> uuids) {
        if (!(part.transform() instanceof Transform.Bucket bucket) || !(low instanceof Long least)
                || !(high instanceof Long most)) {
            return true;
        }
        final var values = equalities(filter, field.name());
        if (values == null) {
            return true;
        }
        final var uuid = field.id() != null && uuids.contains(field.id());
        for (final var value : values) {
            final Object column;
            if (value instanceof Decimal decimal && field.type() == DataType.DECIMAL) {
                final var fitted = at(decimal, scale(field));
                if (fitted == null) {
                    continue;
                }
                column = fitted;
            } else if (uuid) {
                column = switch (value) {
                    case UUID literal -> Conversions.bytes(literal);
                    case String text -> Conversions.uuid(text).map(Conversions::bytes).orElse(null);
                    default -> null;
                };
                if (column == null) {
                    return true;
                }
            } else {
                column = value;
            }
            final Object hashed;
            try {
                hashed = bucket.apply(column, uuid ? DataType.BINARY : field.type());
            } catch (final IllegalArgumentException | ClassCastException error) {
                return true;
            }
            if (hashed instanceof Long number && number >= least && number <= most) {
                return true;
            }
        }
        return false;
    }

    /**
     * The values {@code column} must hold for {@code filter} to be true, or null when it may hold any: an equality
     * gives its value, an AND what its constrained parts allow in common, an OR every part's values (any
     * unconstrained part leaves it unconstrained).
     */
    private static List<Object> equalities(final RowFilter filter, final String column) {
        return switch (filter) {
            case RowFilter.Compare(var name, var operation, var value) when name.equals(column)
                    && operation == FilterOp.EQ -> List.of(value);
            case RowFilter.Compare compare -> null;
            case RowFilter.Nulls nulls -> null;
            case RowFilter.And(var parts) -> {
                List<Object> common = null;
                for (final var part : parts) {
                    final var values = equalities(part, column);
                    if (values == null) {
                        continue;
                    }
                    final var previous = common;
                    common = common == null ? values : previous.stream().filter(values::contains).toList();
                }
                yield common;
            }
            case RowFilter.Or(var parts) -> {
                final var all = new ArrayList<Object>();
                for (final var part : parts) {
                    final var values = equalities(part, column);
                    if (values == null) {
                        yield null;
                    }
                    all.addAll(values);
                }
                yield all;
            }
        };
    }

    /**
     * {@code decimal}'s unscaled value at {@code scale}, or null when it has digits past it.
     */
    private static BigInteger at(final Decimal decimal, final int scale) {
        if (decimal.scale() <= scale) {
            return decimal.unscaled().multiply(BigInteger.TEN.pow(scale - decimal.scale()));
        }
        final var parts = decimal.unscaled().divideAndRemainder(BigInteger.TEN.pow(decimal.scale() - scale));
        return parts[1].signum() == 0 ? parts[0] : null;
    }

    /**
     * The field's decimal scale, 0 when it has none.
     */
    private static int scale(final Field field) {
        return field.scale() == null ? 0 : field.scale();
    }

    /**
     * {@code map[id]}, null for an absent map.
     */
    private static <V> V get(final Map<Integer, V> map, final int id) {
        return map == null ? null : map.get(id);
    }

    /**
     * A bound of {@code field} in Iceberg's single-value binary form, or null when it cannot be read as one.
     * A date counts days, a timestamp microseconds (nanoseconds for a {@code timestamp_ns}, truncated
     * toward zero as its values are read), and a decimal is its unscaled big-endian value at the field's scale; other
     * types are the Parquet statistics form, which {@link ColumnBounds#decode} reads (a long or double column may
     * hold a 4-byte bound written before the column was widened). A {@code uuid} column's 16-byte bound, the Iceberg
     * spec's form, is the UUID it holds; a bound the text form wrote is the UUID its text holds. Since string bounds
     * are truncated to 16 code points, the text form's bound is often 16 bytes too: 16 bytes that read as the start of
     * a UUID's text are taken as text. A truncated text is the UUID it starts, zeros after: a lower bound so read is
     * at most the values it bounds, and an upper bound, whose last character the Iceberg spec increments when it
     * truncates, is above them; text that is not then a UUID is no bound.
     *
     * @param bytes the bound, or null
     * @param field the field, its type that of the bound
     * @param uuid  whether the column is declared {@code uuid}
     * @param nanos the ids of the nanosecond timestamp fields
     * @return the value, or null
     */
    public static Object decode(final byte[] bytes, final Field field, final boolean uuid, final Set<Integer> nanos) {
        if (bytes == null) {
            return null;
        }
        if (uuid) {
            if (bytes.length == 16 && !PREFIX.matcher(new String(bytes, StandardCharsets.ISO_8859_1)).matches()) {
                return Conversions.uuid(bytes);
            }
            final var text = new String(bytes, StandardCharsets.UTF_8);
            return Conversions.uuid(text.length() < ZERO.length() ? text + ZERO.substring(text.length()) : text)
                    .orElse(null);
        }
        return switch (field.type()) {
            case DATE -> ColumnBounds.decode(bytes, DataType.INT32) instanceof Long days
                    && Math.abs(days) <= Integer.MAX_VALUE ? Conversions.date(days) : null;
            case TIMESTAMP -> {
                if (!(ColumnBounds.decode(bytes, DataType.INT64) instanceof Long count)) {
                    yield null;
                }
                yield field.id() != null && nanos.contains(field.id()) ? Conversions.timestamp(count / 1000)
                        : Conversions.timestamp(count);
            }
            case DECIMAL -> bytes.length == 0 ? null : new Decimal(new BigInteger(bytes), scale(field));
            default -> ColumnBounds.decode(bytes, field.type());
        };
    }

    /**
     * {@code filter} with each column renamed as {@code names} maps it (a column it lacks kept): a filter on the
     * table's names, as a data file whose columns are matched by id names them, for its row groups to be pruned.
     *
     * @param filter the filter
     * @param names  the file's name of each column
     * @return the renamed filter
     */
    public static RowFilter rename(final RowFilter filter, final Map<String, String> names) {
        return switch (filter) {
            case RowFilter.Compare(var column, var operation, var value) -> RowFilter.compare(
                    names.getOrDefault(column, column), operation, value);
            case RowFilter.Nulls(var column, var present) -> RowFilter.nulls(names.getOrDefault(column, column),
                    present);
            case RowFilter.And(var parts) -> RowFilter.and(parts.stream().map(part -> rename(part, names)).toList());
            case RowFilter.Or(var parts) -> RowFilter.or(parts.stream().map(part -> rename(part, names)).toList());
        };
    }

    /**
     * One field of a partition spec as pruning reads it.
     *
     * @param name      the partition field's name
     * @param source    the source column's top-level name, or null when the bound schema has none of its id
     * @param transform the transform, or null when this library does not know it
     */
    public record Part(String name, String source, Transform transform) {
    }
}
