package com.libdbm.bigdata.format.iceberg.internal;

import com.libdbm.bigdata.core.*;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Malformed;

import java.math.BigInteger;
import java.util.*;
import java.util.stream.StreamSupport;

/**
 * Iceberg partition specs: their parse, the spec a write resolves, and the Avro types of partition values. A spec is
 * matched by the identity of its partitioning, (source id, transform, name) in order, never by its field ids; field ids
 * are never reused across specs, since readers project a manifest's {@code partition} record by field id.
 */
public final class Specs {

    /**
     * The highest partition field id of a table with none: a new table's fields start at 1000.
     */
    private static final int NONE = 999;

    private Specs() {
    }

    /**
     * The partition specs {@code json} declares: its {@code partition-specs}, or a version 1 table's single
     * {@code partition-spec} under {@code default-spec-id}. An absent
     * spec id is 0 and an absent field id 1000 plus the field's position, as the Iceberg spec defaults them for
     * version 1.
     *
     * @param json  the metadata
     * @param table the table, for the message
     * @return the specs, in order
     * @throws Malformed CORRUPT for a spec or field of the wrong JSON type
     */
    public static List<Spec> specs(final Map<String, Object> json, final String table) {
        if (json.get("partition-specs") == null && json.get("partition-spec") != null) {
            final var spec = new LinkedHashMap<String, Object>();
            spec.put("spec-id", json.getOrDefault("default-spec-id", 0L));
            spec.put("fields", json.get("partition-spec"));
            return List.of(spec(spec, table));
        }
        return Metadata.objects(json, "partition-specs", table).stream().map(spec -> spec(spec, table)).toList();
    }

    private static Spec spec(final Map<String, Object> spec, final String table) {
        final var objects = Metadata.objects(spec, "fields", table);
        final var fields = new ArrayList<Declared>(objects.size());
        for (final var field : objects) {
            if (!(field.get("name") instanceof String name) || !(field.get("transform") instanceof String transform)) {
                throw Metadata.malformed("partition-specs", table);
            }
            fields.add(new Declared(name, integer(field.get("source-id"), null, table),
                    integer(field.get("field-id"), NONE + 1 + fields.size(), table), transform));
        }
        return new Spec(integer(spec.get("spec-id"), 0, table), fields);
    }

    /**
     * {@code value} as a 32-bit id, {@code absent} when it is null, CORRUPT otherwise.
     */
    private static int integer(final Object value, final Integer absent, final String table) {
        if (value == null && absent != null) {
            return absent;
        }
        if (value instanceof Long number && number == number.intValue()) {
            return number.intValue();
        }
        throw Metadata.malformed("partition-specs", table);
    }

    /**
     * The fields of the spec {@code chosen} (the default spec when null) over {@code schema}, the table's current
     * schema with its field ids: what an append writes under. A spec the metadata does not
     * declare has no fields.
     *
     * @param json   the metadata
     * @param schema the current schema, each top-level field carrying its id
     * @param table  the table, for the message
     * @param chosen the spec id, or null for {@code default-spec-id} (0 when absent)
     * @return the fields, in order
     * @throws Malformed UNSUPPORTED for a transform this library cannot write or a source column the schema lacks,
     *                   or for a transform the source column's type does not take, naming both; CORRUPT as {@link #specs}
     */
    public static List<Source> current(final Map<String, Object> json, final Schema schema, final String table,
                                       final Integer chosen) {
        final int id;
        if (chosen != null) {
            id = chosen;
        } else {
            id = json.get("default-spec-id") == null ? 0 : integer(json.get("default-spec-id"), null, table);
        }
        final var spec = specs(json, table).stream().filter(found -> found.id() == id).findFirst();
        final var columns = new HashMap<Integer, Field>();
        for (final var field : schema.fields()) {
            if (field.id() != null) {
                columns.put(field.id(), field);
            }
        }
        final var sources = new ArrayList<Source>();
        for (final var field : spec.map(Spec::fields).orElse(List.of())) {
            final var transform = field.parsed();
            final var column = columns.get(field.source());
            if (transform.isEmpty() || column == null) {
                throw Malformed.unsupported("Iceberg table " + table + " partitions by " + field.transform()
                        + " of source " + field.source() + ", which libbigdata cannot write");
            }
            final var type = transform.get().result(column.type()).orElseThrow(() -> Malformed.unsupported(
                    "Iceberg table " + table + " partitions by " + transform.get().name() + " of " + column.name()
                            + ", a " + column.type().label() + " it does not take"));
            final var declared = declared(json, column.id());
            sources.add(new Source(field.name(), column.name(), column.id(), transform.get(), type,
                    column.precision(), column.scale(), "uuid".equals(declared), "timestamp".equals(declared)));
        }
        return sources;
    }

    /**
     * The Iceberg type the current schema of {@code json} declares for its top-level field {@code id}, or null when
     * it declares none (or no schema): what core's type cannot tell, a {@code uuid} held as STRING.
     */
    private static Object declared(final Map<String, Object> json, final int id) {
        if (!(json.get("schemas") instanceof List<?> schemas)) {
            return null;
        }
        final var current = json.get("current-schema-id");
        for (final var schema : schemas) {
            if (schema instanceof Map<?, ?> object && (current == null || current.equals(object.get("schema-id")))
                    && object.get("fields") instanceof List<?> fields) {
                for (final var field : fields) {
                    if (field instanceof Map<?, ?> found && Long.valueOf(id).equals(found.get("id"))) {
                        return found.get("type");
                    }
                }
                return null;
            }
        }
        return null;
    }

    /**
     * The identity fields over {@code columns} of {@code schema}, the schema a create or overwrite writes with its
     * field ids, each field named after its column: the spec {@code partitions} asks for.
     *
     * @param schema  the schema, each top-level field carrying its id
     * @param columns the partition columns, in order
     * @param table   the table, for the message
     * @return the fields, in order
     * @throws Malformed INVALID for a column the schema lacks; UNSUPPORTED for a nested column, which identity does
     *                   not take
     */
    public static List<Source> identity(final Schema schema, final List<String> columns, final String table) {
        final var sources = new ArrayList<Source>(columns.size());
        for (final var name : columns) {
            final var column = schema.field(name).orElseThrow(() -> new Malformed(new ErrorDetails(Kind.INVALID,
                    "Column not found: " + name)));
            final var transform = new Transform.Identity();
            final var type = transform.result(column.type()).orElseThrow(() -> Malformed.unsupported(
                    "Iceberg table " + table + " partitions by identity of " + name + ", a " + column.type().label()
                            + " it does not take"));
            sources.add(new Source(name, name, column.id(), transform, type, column.precision(), column.scale()));
        }
        return sources;
    }

    /**
     * {@code table} split by the partition values {@code sources} compute from it, each part's
     * rows (in {@code table}'s schema, the partition columns kept) with its values by partition field name, in order
     * of first appearance. An identity field splits on its column; any other on an extra key column of its values,
     * named after the field (so the cap's message names it) unless a column already has that name. An
     * unpartitioned spec gives the table whole.
     *
     * @param table   the rows
     * @param sources the spec's fields
     * @param max     the most partitions, or null for no cap
     * @return the parts, each built as it is iterated
     * @throws Malformed LIMIT past {@code max}, naming the key columns and the cap; INVALID as {@link Source#apply}
     */
    public static Iterable<Table.Partition> split(final Table table, final List<Source> sources, final Integer max) {
        if (sources.isEmpty()) {
            return List.of(new Table.Partition(Map.of(), table));
        }
        final var taken = new HashSet<String>();
        table.schema().fields().forEach(field -> taken.add(field.name()));
        final var keys = new ArrayList<String>(sources.size());
        final var columns = new ArrayList<>(table.columns());
        final var fields = new ArrayList<>(table.schema().fields());
        for (final var source : sources) {
            // A uuid identity is keyed by the canonical text apply gives, so one UUID in two cases is one partition.
            if (source.transform() instanceof Transform.Identity && !source.uuid()) {
                keys.add(source.column());
                continue;
            }
            var name = source.name();
            while (taken.contains(name)) {
                name = name + "_";
            }
            taken.add(name);
            keys.add(name);
            final var column = Malformed.unwrap(table.column(source.column())).orElseThrow();
            final var values = new ArrayList<Object>(column.size());
            for (final var value : column.values()) {
                values.add(source.apply(value, column.type()));
            }
            columns.add(Malformed.unwrap(Columns.values(name, source.type(), values)));
            fields.add(Field.of(name, source.type()).withDecimal(source.precision(), source.scale()));
        }
        final var keyed = Malformed.unwrap(Table.of(table.name(), columns, new Schema(fields)));
        final var width = table.columns().size();
        final var parts = Malformed.unwrap(keyed.split(keys, max));
        return () -> StreamSupport.stream(parts.spliterator(), false).map(part -> {
            final var values = new LinkedHashMap<String, Object>();
            for (var index = 0; index < sources.size(); index++) {
                values.put(sources.get(index).name(), part.values().get(keys.get(index)));
            }
            return new Table.Partition(values, Malformed.unwrap(Table.of(table.name(),
                    part.table().columns().subList(0, width), table.schema(), table.metadata())));
        }).iterator();
    }

    /**
     * The spec a write partitioned by {@code sources} commits under, resolved against {@code previous}.
     * A declared spec whose fields match {@code sources} by (source id, transform, name) in
     * order is reused whole, its own field ids included, since the manifest must describe the partition record
     * exactly as that spec declares it; otherwise the spec is registered under the next spec id (0 on a new table)
     * with fresh field ids above {@code last-partition-id}'s high-water mark over every declared field (999 when
     * there is none, so a new table's start at 1000).
     *
     * @param previous the metadata, or null for a new table
     * @param sources  the partitioning, in order
     * @param table    the table, for the message
     * @return the spec id, fields, {@code partition-specs} array and {@code last-partition-id}
     * @throws Malformed CORRUPT as {@link #specs}
     */
    public static Resolved resolve(final Map<String, Object> previous, final List<Source> sources,
                                   final String table) {
        final var specs = new ArrayList<Map<String, Object>>();
        final var declared = new ArrayList<Spec>();
        if (previous != null) {
            for (final var spec : Metadata.objects(previous, "partition-specs", table)) {
                specs.add(new LinkedHashMap<>(spec));
                declared.add(spec(spec, table));
            }
        }
        var last = NONE;
        for (final var spec : declared) {
            for (final var field : spec.fields()) {
                last = Math.max(last, field.id());
            }
        }
        for (final var spec : declared) {
            if (matches(spec.fields(), sources)) {
                final var fields = new ArrayList<Partition>(sources.size());
                for (var index = 0; index < sources.size(); index++) {
                    fields.add(partition(sources.get(index), spec.fields().get(index).id()));
                }
                return new Resolved(spec.id(), List.copyOf(fields), List.copyOf(specs), last);
            }
        }
        final var id = declared.stream().mapToInt(Spec::id).max().orElse(-1) + 1;
        final var fields = new ArrayList<Partition>(sources.size());
        final var written = new ArrayList<Map<String, Object>>(sources.size());
        for (var index = 0; index < sources.size(); index++) {
            final var field = partition(sources.get(index), last + 1 + index);
            fields.add(field);
            final var json = new LinkedHashMap<String, Object>();
            json.put("source-id", (long) field.source());
            json.put("field-id", (long) field.id());
            json.put("transform", field.transform().name());
            json.put("name", field.name());
            written.add(json);
        }
        final var spec = new LinkedHashMap<String, Object>();
        spec.put("spec-id", (long) id);
        spec.put("fields", written);
        specs.add(spec);
        return new Resolved(id, List.copyOf(fields), List.copyOf(specs), last + sources.size());
    }

    private static Partition partition(final Source source, final int id) {
        final var identity = source.transform() instanceof Transform.Identity;
        return new Partition(source.name(), source.source(), id, source.transform(), source.type(),
                source.precision(), source.scale(), source.uuid() && identity, source.local() && identity);
    }

    /**
     * Whether {@code fields} describe the partitioning {@code sources}.
     */
    private static boolean matches(final List<Declared> fields, final List<Source> sources) {
        if (fields.size() != sources.size()) {
            return false;
        }
        for (var index = 0; index < fields.size(); index++) {
            final var field = fields.get(index);
            final var source = sources.get(index);
            if (field.source() != source.source() || !field.transform().equals(source.transform().name())
                    || !field.name().equals(source.name())) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether two resolved specs assign the same partition field ids, in order, what a
     * manifest's Avro schema was written against.
     *
     * @param first  one spec's fields
     * @param second the other's
     * @return true when the ids agree
     */
    public static boolean same(final List<Partition> first, final List<Partition> second) {
        return first.stream().map(Partition::id).toList().equals(second.stream().map(Partition::id).toList());
    }

    /**
     * The Avro type of a partition value of {@code type}, a nullable union. Iceberg
     * types a manifest's {@code partition} record by the spec's result types, so a decimal carries its precision and
     * scale (38 and 0 when absent), and is the Iceberg spec's {@code fixed} of the fewest bytes that hold its
     * precision, named {@code name}. A TIME is the spec's {@code long} microseconds; a TIMESTAMP is
     * {@code timestamptz}, so it is marked adjusted to UTC.
     *
     * @param type      the partition value's type
     * @param precision the decimal precision, or null
     * @param scale     the decimal scale, or null
     * @param name      the name of a decimal's {@code fixed}, unique in the schema
     * @return the Avro type, {@code ["null", type]}
     */
    public static List<Object> avro(final DataType type, final Integer precision, final Integer scale,
                                    final String name) {
        return avro(type, precision, scale, name, false);
    }

    /**
     * As {@link #avro(DataType, Integer, Integer, String)}, a TIMESTAMP {@code "adjust-to-utc": false} when
     * {@code local}: an Iceberg {@code timestamp}'s, as the spec's Avro mapping and pyiceberg write it.
     *
     * @param type      the partition value's type
     * @param precision the decimal precision, or null
     * @param scale     the decimal scale, or null
     * @param name      the name of a decimal's {@code fixed}, unique in the schema
     * @param local     whether a TIMESTAMP is an Iceberg {@code timestamp}, not adjusted to UTC
     * @return the Avro type, {@code ["null", type]}
     */
    public static List<Object> avro(final DataType type, final Integer precision, final Integer scale,
                                    final String name, final boolean local) {
        final Object avro = switch (type) {
            case DECIMAL -> {
                final var digits = precision == null ? 38 : precision;
                final var decimal = new LinkedHashMap<String, Object>();
                decimal.put("type", "fixed");
                decimal.put("name", name);
                // The fewest bytes whose two's complement holds 10^digits - 1.
                decimal.put("size", (long) (BigInteger.TEN.pow(digits).subtract(BigInteger.ONE).bitLength() + 8) / 8);
                decimal.put("logicalType", "decimal");
                decimal.put("precision", (long) digits);
                decimal.put("scale", scale == null ? 0L : (long) scale);
                yield decimal;
            }
            case INT8, INT16, INT32 -> "int";
            case INT64 -> "long";
            case FLOAT32 -> "float";
            case FLOAT64 -> "double";
            case BOOLEAN -> "boolean";
            case DATE -> logical("int", "date");
            case TIME -> logical("long", "time-micros");
            case TIMESTAMP -> {
                final var timestamp = logical("long", "timestamp-micros");
                timestamp.put("adjust-to-utc", !local);
                yield timestamp;
            }
            case BINARY -> "bytes";
            default -> "string";
        };
        return List.of("null", avro);
    }

    /**
     * The Iceberg spec's Avro form of a {@code uuid} partition value: a 16-byte {@code fixed} named for its field.
     */
    private static Map<String, Object> uuid(final int id) {
        final var json = new LinkedHashMap<String, Object>();
        json.put("type", "fixed");
        json.put("name", "uuid_" + id);
        json.put("size", 16L);
        json.put("logicalType", "uuid");
        return json;
    }

    private static Map<String, Object> logical(final String type, final String logical) {
        final var json = new LinkedHashMap<String, Object>();
        json.put("type", type);
        json.put("logicalType", logical);
        return json;
    }

    /**
     * The fields of a manifest's {@code partition} record for {@code spec}, each with its field id, its
     * {@linkplain #avro Avro type} and a null default: the record written into the
     * manifest-entry schema.
     *
     * @param spec the spec's fields
     * @return the record's fields, in order
     */
    public static List<Map<String, Object>> fields(final List<Partition> spec) {
        final var fields = new ArrayList<Map<String, Object>>(spec.size());
        for (final var field : spec) {
            final var json = new LinkedHashMap<String, Object>();
            json.put("name", field.name());
            json.put("field-id", (long) field.id());
            json.put("type", field.uuid() ? List.of("null", uuid(field.id())) : avro(field.type(), field.precision(),
                    field.scale(), "decimal_" + field.id(), field.local()));
            json.put("default", null);
            fields.add(json);
        }
        return fields;
    }

    /**
     * One partition spec as the metadata declares it.
     *
     * @param id     the spec id
     * @param fields its fields, in order
     */
    public record Spec(int id, List<Declared> fields) {

        /**
         * The spec, its fields copied.
         *
         * @param id     the spec id
         * @param fields its fields, in order
         */
        public Spec {
            fields = List.copyOf(fields);
        }
    }

    /**
     * One field of a declared spec. The transform is kept as its text, so a read never fails on a transform this
     * library does not know.
     *
     * @param name      the partition field's name
     * @param source    the field id of the schema column it reads
     * @param id        the partition field id
     * @param transform the transform as written ({@code identity}, {@code bucket[16]}, ...)
     */
    public record Declared(String name, int source, int id, String transform) {

        /**
         * The transform, or empty when this library does not know it.
         *
         * @return the transform
         */
        public Optional<Transform> parsed() {
            return Transform.parse(transform);
        }
    }

    /**
     * A partition field before its field id is assigned.
     *
     * @param name      the partition field's name
     * @param column    the source column's name
     * @param source    the source column's field id
     * @param transform the transform
     * @param type      the type of its values (the transform's result type)
     * @param precision the source column's decimal precision, or null
     * @param scale     the source column's decimal scale, or null
     * @param uuid      whether the source column is an Iceberg {@code uuid}, which core holds as its text
     * @param local     whether the source column is an Iceberg {@code timestamp}, not adjusted to UTC
     */
    public record Source(String name, String column, int source, Transform transform, DataType type,
                         Integer precision, Integer scale, boolean uuid, boolean local) {

        /**
         * A field whose source column is neither an Iceberg {@code uuid} nor a {@code timestamp}.
         *
         * @param name      the partition field's name
         * @param column    the source column's name
         * @param source    the source column's field id
         * @param transform the transform
         * @param type      the type of its values (the transform's result type)
         * @param precision the source column's decimal precision, or null
         * @param scale     the source column's decimal scale, or null
         */
        public Source(final String name, final String column, final int source, final Transform transform,
                      final DataType type, final Integer precision, final Integer scale) {
            this(name, column, source, transform, type, precision, scale, false, false);
        }

        /**
         * This field's value for the source column's {@code value} of core type {@code type}, NULL staying NULL. A
         * bucket over an Iceberg {@code uuid} hashes the value's 16 bytes, as the Iceberg spec does (core holds a
         * uuid as text, and hashing the text would place rows in other buckets than other engines do).
         *
         * @param value the source column's value, in core's form
         * @param type  the source column's core type
         * @return the partition value, in core's form
         * @throws Malformed INVALID for a {@code uuid} column's value that is not a UUID
         */
        public Object apply(final Object value, final DataType type) {
            // An identity value is the UUID's canonical text, so one UUID in two cases is one partition.
            if (uuid && value instanceof String text && transform instanceof Transform.Identity) {
                try {
                    return Transform.uuid(Transform.uuid(text));
                } catch (final IllegalArgumentException error) {
                    throw new Malformed(new ErrorDetails(Kind.INVALID, "Iceberg uuid column " + column + " holds \""
                            + text + "\", which is not a UUID"));
                }
            }
            if (uuid && value instanceof String text && transform instanceof Transform.Bucket) {
                final byte[] bytes;
                try {
                    bytes = Transform.uuid(text);
                } catch (final IllegalArgumentException error) {
                    throw new Malformed(new ErrorDetails(Kind.INVALID, "Iceberg uuid column " + column + " holds \""
                            + text + "\", which is not a UUID"));
                }
                return transform.apply(bytes, DataType.BINARY);
            }
            return transform.apply(value, type);
        }
    }

    /**
     * One partition field with its field id.
     *
     * @param name      the partition field's name
     * @param source    the source column's field id
     * @param id        the partition field id the manifest projects it by
     * @param transform the transform
     * @param type      the type of its values (the transform's result type)
     * @param precision the source column's decimal precision, or null
     * @param scale     the source column's decimal scale, or null
     * @param uuid      whether its values are an Iceberg {@code uuid}'s (an identity over a {@code uuid} column), core's
     *                  text written in the manifest as the Iceberg spec's 16-byte {@code fixed} of logical type {@code uuid}
     * @param local     whether its values are a {@code timestamp}'s (an identity over a {@code timestamp} column), written
     *                  in the manifest {@code "adjust-to-utc": false}, as the Iceberg spec's Avro mapping has it (a
     *                  {@code timestamptz}'s are {@code true})
     */
    public record Partition(String name, int source, int id, Transform transform, DataType type, Integer precision,
                            Integer scale, boolean uuid, boolean local) {

        /**
         * A field whose values are neither a {@code uuid}'s nor a {@code timestamp}'s.
         *
         * @param name      the partition field's name
         * @param source    the source column's field id
         * @param id        the partition field id the manifest projects it by
         * @param transform the transform
         * @param type      the type of its values (the transform's result type)
         * @param precision the source column's decimal precision, or null
         * @param scale     the source column's decimal scale, or null
         */
        public Partition(final String name, final int source, final int id, final Transform transform,
                         final DataType type, final Integer precision, final Integer scale) {
            this(name, source, id, transform, type, precision, scale, false, false);
        }
    }

    /**
     * The spec a write commits under.
     *
     * @param id     the spec id its manifests declare
     * @param fields the fields with their field ids
     * @param specs  the whole {@code partition-specs} array to publish
     * @param last   the new {@code last-partition-id}
     */
    public record Resolved(int id, List<Partition> fields, List<Map<String, Object>> specs, int last) {
    }
}
