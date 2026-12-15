package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Ids;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.util.JSON;

import java.util.AbstractMap.SimpleEntry;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The mapping between core types and Delta (Spark) type names, and the Delta {@code schemaString} (a Spark
 * {@code StructType} JSON) to and from a core {@link Schema}. Field metadata is carried
 * as it is held. Every failure throws a {@link Malformed}: CORRUPT for a malformed schema or an unknown nested type,
 * and UNSUPPORTED for an unknown primitive type.
 */
public final class Schemas {

    /**
     * The table property naming the column mapping mode: {@code name}, {@code id} or {@code none}.
     */
    public static final String MODE = "delta.columnMapping.mode";

    /**
     * The field metadata key holding a column-mapped field's physical name, its column in the data files.
     */
    public static final String PHYSICAL = "delta.columnMapping.physicalName";

    /**
     * The field metadata key holding a column-mapped field's column id, its data files' field id.
     */
    public static final String ID = "delta.columnMapping.id";

    /**
     * The table property holding the highest column id a table that maps its columns has given.
     */
    public static final String MAX = "delta.columnMapping.maxColumnId";

    /**
     * The field metadata key marking a {@code binary} field an INTERVAL: its data files hold the 16-byte form this
     * library's Parquet writer uses, which another reader reads as binary.
     */
    public static final String INTERVAL = "libbigdata.interval";

    /**
     * The field metadata key marking a {@code binary} field a UUID: its data files hold a UUID's 16 bytes, of the
     * Parquet UUID logical type, which another reader reads as binary.
     */
    public static final String UUID = "libbigdata.uuid";

    private Schemas() {
    }

    /**
     * {@code schema} (the log's) as the data files of a column-mapped table name its columns: each field, and each
     * field of a struct at any depth, renamed to its {@link #PHYSICAL} name (its own name when it has none). A list's
     * element and a map's key and value keep their names, as the protocol has them.
     *
     * @param schema the logical schema
     * @return the physical schema, its fields in the same order
     */
    public static Schema physical(final Schema schema) {
        return new Schema(physical(schema.fields(), false), schema.metadata());
    }

    /**
     * {@code schema} (the log's) as a column-mapped table's data files are written: {@link #physical}, each field at
     * any depth also given its column id ({@link #ID}) as its field id, as Spark writes them.
     *
     * @param schema the logical schema
     * @return the written schema, its fields in the same order
     */
    public static Schema written(final Schema schema) {
        return new Schema(physical(schema.fields(), true), schema.metadata());
    }

    /**
     * {@code schema} (a {@code schemaString}) with {@code field} added after its last field, nullable. Every other
     * field is kept as written.
     *
     * @param schema the committed {@code schemaString}
     * @param field  the field to add
     * @return the {@code schemaString}
     */
    public static String added(final String schema, final Field field) {
        final var root = new LinkedHashMap<Object, Object>((Map<?, ?>) Malformed.unwrap(JSON.parse(schema, true)));
        final var fields = new ArrayList<Object>((List<?>) root.get("fields"));
        fields.add(((List<?>) struct(List.of(field.withNullable(true))).get("fields")).getFirst());
        root.put("fields", fields);
        return JSON.write(root);
    }

    /**
     * {@code field} as a table that maps its columns by name holds a new one: it, and each struct field within it at
     * any depth (in a list or map too), takes the next column id after {@code last} ({@link #ID}) and a
     * {@code col-<uuid>} physical name ({@link #PHYSICAL}), as Spark gives them. A list's element and a map's key and
     * value are no fields of their own, so take neither.
     *
     * @param field the field to add
     * @param last  the highest column id the table has given
     * @return the field and the last id given
     */
    public static Mapped mapped(final Field field, final int last) {
        final var next = new AtomicInteger(last);
        final var given = mapped(field, true, next);
        return new Mapped(given, next.get());
    }

    private static Field mapped(final Field field, final boolean named, final AtomicInteger next) {
        var given = field;
        if (named) {
            final var metadata = new LinkedHashMap<>(field.metadata());
            metadata.put(ID, next.incrementAndGet());
            metadata.put(PHYSICAL, "col-" + Ids.uuid());
            given = field.withMetadata(metadata);
        }
        return switch (field.type()) {
            case STRUCT -> given.withChildren(field.children().stream().map(child -> mapped(child, true, next))
                    .toList());
            case LIST -> given.withChildren(field.children().stream().map(child -> mapped(child, false, next))
                    .toList());
            case MAP -> given.withChildren(field.children().stream().map(entry -> entry.withChildren(entry.children()
                    .stream().map(child -> mapped(child, false, next)).toList())).toList());
            default -> given;
        };
    }

    /**
     * {@code schema} (a {@code schemaString}) as a table that turns name mapping on holds it: each field, struct
     * fields at every depth (in a list or map too), takes the next column id from 1 ({@link #ID}) and its own name as
     * its {@link #PHYSICAL} name, so the files already written read by it. Everything else is kept as written.
     *
     * @param schema the committed {@code schemaString}
     * @return the {@code schemaString} and the last id given
     */
    public static Identified identified(final String schema) {
        final var next = new AtomicInteger();
        final var given = identified(Malformed.unwrap(JSON.parse(schema, true)), next);
        return new Identified(JSON.write(given), next.get());
    }

    private static Object identified(final Object type, final AtomicInteger next) {
        if (!(type instanceof Map<?, ?> map)) {
            return type;
        }
        final var given = new LinkedHashMap<Object, Object>(map);
        if (map.get("fields") instanceof List<?> fields) {
            final var numbered = new ArrayList<Object>();
            for (final var field : fields) {
                final var object = new LinkedHashMap<Object, Object>((Map<?, ?>) field);
                final var metadata = new LinkedHashMap<Object, Object>(object.get("metadata") instanceof Map<?, ?> own
                        ? own : Map.of());
                metadata.put(ID, next.incrementAndGet());
                metadata.put(PHYSICAL, object.get("name"));
                object.put("metadata", metadata);
                object.put("type", identified(object.get("type"), next));
                numbered.add(object);
            }
            given.put("fields", numbered);
        }
        for (final var key : List.of("elementType", "keyType", "valueType")) {
            if (map.containsKey(key)) {
                given.put(key, identified(map.get(key), next));
            }
        }
        return given;
    }

    /**
     * A {@code schemaString} as {@link #identified} gives it, and the last column id given.
     *
     * @param schema the {@code schemaString}
     * @param last   the last column id given
     */
    public record Identified(String schema, int last) {
    }

    /**
     * A field as {@link #mapped} gives it, and the last column id given.
     *
     * @param field the field, its ids and physical names given
     * @param last  the last column id given
     */
    public record Mapped(Field field, int last) {
    }

    private static List<Field> physical(final List<Field> fields, final boolean numbered) {
        return fields.stream().map(field -> {
            var renamed = field.metadata().get(PHYSICAL) instanceof String name ? field.withName(name) : field;
            if (numbered && field.metadata().get(ID) instanceof Number id) {
                renamed = renamed.withId(id.intValue());
            }
            return switch (field.type()) {
                case STRUCT -> renamed.withChildren(physical(field.children(), numbered));
                case LIST, MAP -> renamed.withChildren(field.children().stream().map(child -> child.withChildren(
                        physical(child.children(), numbered))).toList());
                default -> renamed;
            };
        }).toList();
    }

    /**
     * The columns a {@code schemaString} declares {@code timestamp_ntz}, at any depth, by dotted path: a type
     * {@link #parse} reads as TIMESTAMP, and which the protocol allows only with the {@code timestampNtz} feature.
     *
     * @param text the {@code schemaString}
     * @return the paths, empty when there are none
     */
    public static Set<String> ntz(final String text) {
        final var found = new LinkedHashSet<String>();
        ntz(Malformed.unwrap(JSON.parse(text, true)), "", found);
        return found;
    }

    /**
     * Adds to {@code found} each field under {@code node} typed {@code timestamp_ntz}, in an element too.
     */
    private static void ntz(final Object node, final String parent, final Set<String> found) {
        if (node instanceof Map<?, ?> map) {
            final var own = !(map.get("name") instanceof String name) ? parent
                    : parent.isEmpty() ? name : parent + "." + name;
            for (final var entry : map.entrySet()) {
                if ("timestamp_ntz".equals(entry.getValue()) && entry.getKey() instanceof String key
                        && key.toLowerCase(Locale.ROOT).endsWith("type")) {
                    found.add(own);
                }
                ntz(entry.getValue(), own, found);
            }
        } else if (node instanceof List<?> list) {
            list.forEach(item -> ntz(item, parent, found));
        }
    }

    /**
     * The Delta name of a scalar {@code type}. A decimal is {@code decimal(P,S)}, 38 and 0
     * when absent. A type Delta has no name for (a {@code TIME} not in its stored form, a column of only NULLs) is
     * UNSUPPORTED: declaring it a string over another physical type writes a table no reader reads.
     *
     * @param type      the core type
     * @param precision the decimal precision, or null
     * @param scale     the decimal scale, or null
     * @return the Delta type name
     * @throws Malformed UNSUPPORTED "Delta has no type for a &lt;type&gt; column"
     */
    public static String typeName(final DataType type, final Integer precision, final Integer scale) {
        return switch (type) {
            case INT8 -> "byte";
            case INT16 -> "short";
            case INT32 -> "integer";
            case INT64 -> "long";
            case FLOAT32 -> "float";
            case FLOAT64 -> "double";
            case BOOLEAN -> "boolean";
            case STRING -> "string";
            case BINARY -> "binary";
            case DATE -> "date";
            case TIMESTAMP -> "timestamp";
            case DECIMAL -> "decimal(" + (precision == null ? 38 : precision) + "," + (scale == null ? 0 : scale)
                    + ")";
            default -> throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Delta has no type for a "
                    + type.label() + " column"));
        };
    }

    /**
     * The core type of a Delta {@code type}. An object is a struct, an array (LIST) or a
     * map (MAP); a name is a primitive, {@code decimal...} a DECIMAL.
     *
     * @param type   the JSON of the type: a name, or an object
     * @param column the column it belongs to, for the error
     * @return the core type
     * @throws Malformed CORRUPT for an object of another type, or a type that is neither a name nor an object;
     *                   UNSUPPORTED for an unknown name
     */
    public static DataType parse(final Object type, final String column) {
        if (type instanceof Map<?, ?> object) {
            final var kind = object.get("type");
            if ("struct".equals(kind)) {
                return DataType.STRUCT;
            }
            if ("array".equals(kind)) {
                return DataType.LIST;
            }
            if ("map".equals(kind)) {
                return DataType.MAP;
            }
            throw Malformed.corrupt("Unknown Delta type " + JSON.write(type));
        }
        if (!(type instanceof String name)) {
            throw Malformed.corrupt("Unknown Delta type " + JSON.write(type));
        }
        if (name.startsWith("decimal")) {
            return DataType.DECIMAL;
        }
        return switch (name) {
            case "byte", "tinyint" -> DataType.INT8;
            case "short", "smallint" -> DataType.INT16;
            case "integer", "int" -> DataType.INT32;
            case "long", "bigint" -> DataType.INT64;
            case "float" -> DataType.FLOAT32;
            case "double" -> DataType.FLOAT64;
            case "boolean" -> DataType.BOOLEAN;
            case "binary" -> DataType.BINARY;
            case "date" -> DataType.DATE;
            case "timestamp", "timestamp_ntz" -> DataType.TIMESTAMP;
            case "string" -> DataType.STRING;
            // Any other name (variant, void, interval) is refused rather than read as STRING.
            default -> throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED,
                    "Unsupported Delta type \"" + name + "\" for column \"" + column + "\""));
        };
    }

    /**
     * {@code schema} as a Delta {@code schemaString}. Each field's metadata is written as it
     * is held, so what another engine attached survives a rewrite, but for {@link ParquetWriter#LOCAL}: a TIMESTAMP
     * field it marks is written as {@code timestamp_ntz}, which says as much.
     *
     * @param schema the schema
     * @return the JSON text
     */
    public static String toJSON(final Schema schema) {
        return JSON.write(struct(schema.fields()));
    }

    private static Map<String, Object> struct(final List<Field> fields) {
        final var list = new ArrayList<Object>(fields.size());
        for (final var field : fields) {
            final var json = new LinkedHashMap<String, Object>();
            final var mark = field.type() == DataType.INTERVAL ? INTERVAL : field.type() == DataType.UUID ? UUID : null;
            final var metadata = new LinkedHashMap<String, Object>(field.metadata());
            metadata.remove(ParquetWriter.LOCAL);
            if (mark != null) {
                metadata.put(mark, true);
            }
            json.put("name", field.name());
            json.put("type", mark != null ? "binary" : type(field));
            json.put("nullable", field.nullable());
            json.put("metadata", metadata);
            list.add(json);
        }
        final var json = new LinkedHashMap<String, Object>();
        json.put("type", "struct");
        json.put("fields", list);
        return json;
    }

    /**
     * The Spark type of {@code field}: a name, or an object for a struct, an array or a map. An interval or a UUID
     * here is a list's element or a map's key or value, which has no metadata to mark it, so it is refused.
     */
    private static Object type(final Field field) {
        return switch (field.type()) {
            case INTERVAL, UUID -> throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Delta marks "
                    + (field.type() == DataType.INTERVAL ? "an interval" : "a uuid") + " only on a field, not on the "
                    + field.name() + " of a list or map"));
            case STRUCT -> struct(field.children());
            case LIST -> {
                final var element = field.children().getFirst();
                final var json = new LinkedHashMap<String, Object>();
                json.put("type", "array");
                json.put("elementType", type(element));
                json.put("containsNull", element.nullable());
                yield json;
            }
            case MAP -> {
                final var entry = field.children().getFirst().children();
                final var json = new LinkedHashMap<String, Object>();
                json.put("type", "map");
                json.put("keyType", type(entry.getFirst()));
                json.put("valueType", type(entry.get(1)));
                json.put("valueContainsNull", entry.get(1).nullable());
                yield json;
            }
            default -> local(field) ? "timestamp_ntz" : typeName(field.type(), field.precision(), field.scale());
        };
    }

    /**
     * Whether {@code field} is a TIMESTAMP marked {@link ParquetWriter#LOCAL}, a {@code timestamp_ntz}.
     */
    private static boolean local(final Field field) {
        return field.type() == DataType.TIMESTAMP && Boolean.TRUE.equals(field.metadata().get(ParquetWriter.LOCAL));
    }

    /**
     * {@code schema} with each TIMESTAMP field, at any depth, marked {@link ParquetWriter#LOCAL} as the field of
     * {@code committed} it lands on is: a {@code timestamp_ntz} column's rows are written as wall-clock times, and a
     * {@code timestamp} column's adjusted to UTC, whichever the rows were. A top-level field is matched by name, a
     * nested one by position; a field with no match is kept as it is.
     *
     * @param schema    the rows' schema
     * @param committed the table's schema, or null for a new table
     * @return the schema, its timestamps marked as the table's
     */
    public static Schema follow(final Schema schema, final Schema committed) {
        if (committed == null) {
            return schema;
        }
        final var fields = schema.fields().stream()
                .map(field -> committed.field(field.name()).map(prior -> follow(field, prior)).orElse(field)).toList();
        return new Schema(fields, schema.metadata());
    }

    private static Field follow(final Field field, final Field prior) {
        if (field.type() == DataType.TIMESTAMP && prior.type() == DataType.TIMESTAMP) {
            final var metadata = new LinkedHashMap<>(field.metadata());
            if (local(prior)) {
                metadata.put(ParquetWriter.LOCAL, true);
            } else {
                metadata.remove(ParquetWriter.LOCAL);
            }
            return field.withMetadata(metadata);
        }
        if (field.type() != prior.type() || field.children().size() != prior.children().size()) {
            return field;
        }
        final var children = new ArrayList<Field>(field.children().size());
        for (var i = 0; i < field.children().size(); i++) {
            children.add(follow(field.children().get(i), prior.children().get(i)));
        }
        return field.withChildren(children);
    }

    /**
     * The schema a Delta {@code schemaString} describes. A field's nullability defaults to
     * true and its metadata to none; a list's element is {@code element}, a map's entry {@code key_value} holding
     * {@code key} (not null) and {@code value}.
     *
     * @param text the {@code schemaString}
     * @return the schema
     */
    public static Schema fromJSON(final String text) {
        final var root = Malformed.unwrap(JSON.parse(text, true));
        if (!(root instanceof Map<?, ?> object)) {
            throw wrong("the schema is not a JSON object", root);
        }
        bounded(object.get("fields"));
        final var schema = Schema.of(fields(object.get("fields"), ""));
        if (schema instanceof Err<Schema, ErrorDetails>(var error)) {
            throw Malformed.corrupt("Malformed Delta schema: " + error.message());
        }
        return schema.value();
    }

    /**
     * Fails when a type in {@code fields} nests deeper than {@link Limits#DEPTH} (a struct, array or map a level),
     * before the recursive parse.
     */
    private static void bounded(final Object fields) {
        if (!(fields instanceof List<?> list)) {
            return;
        }
        final var pending = new ArrayDeque<Map.Entry<Object, Integer>>();
        for (final var field : list) {
            if (field instanceof Map<?, ?> object) {
                pending.push(new SimpleEntry<>(object.get("type"), 1));
            }
        }
        while (!pending.isEmpty()) {
            final var next = pending.pop();
            if (!(next.getKey() instanceof Map<?, ?> type)) {
                continue;
            }
            final int depth = next.getValue();
            if (depth > Limits.DEPTH) {
                throw Malformed.corrupt("Delta schemaString nests deeper than " + Limits.DEPTH + " levels");
            }
            final var children = new ArrayList<Object>();
            switch (type.get("type") instanceof String kind ? kind : "") {
                case "struct" -> {
                    if (type.get("fields") instanceof List<?> nested) {
                        for (final var field : nested) {
                            if (field instanceof Map<?, ?> object) {
                                children.add(object.get("type"));
                            }
                        }
                    }
                }
                case "array" -> children.add(type.get("elementType"));
                case "map" -> {
                    children.add(type.get("keyType"));
                    children.add(type.get("valueType"));
                }
                default -> {
                }
            }
            for (final var child : children) {
                pending.push(new SimpleEntry<>(child, depth + 1));
            }
        }
    }

    private static List<Field> fields(final Object json, final String parent) {
        if (!(json instanceof List<?> list)) {
            throw wrong("\"fields\" is not a list", json);
        }
        final var fields = new ArrayList<Field>(list.size());
        for (final var item : list) {
            if (!(item instanceof Map<?, ?> field)) {
                throw wrong("a field is not a JSON object", item);
            }
            if (!(field.get("name") instanceof String name)) {
                throw wrong("a field's \"name\" is not a string", field.get("name"));
            }
            fields.add(field(parent + name, name, field.get("type"), flag(field, "nullable"),
                    metadata(name, field.get("metadata"))));
        }
        return fields;
    }

    /**
     * A field, with its decimal precision and scale, or its children for a struct, an array or a map. A
     * {@code timestamp_ntz} is marked {@link ParquetWriter#LOCAL}, so its rows are written as wall-clock times.
     */
    private static Field field(final String path, final String name, final Object type, final boolean nullable,
            final Map<String, Object> metadata) {
        final var kind = parse(type, path);
        if (type instanceof Map<?, ?> object) {
            final var children = switch (kind) {
                case STRUCT -> fields(object.get("fields"), path + ".");
                case LIST -> List.of(field(path + ".element", "element", object.get("elementType"),
                        flag(object, "containsNull"), Map.of()));
                default -> List.of(new Field("key_value", DataType.STRUCT, false, Map.of(), null, List.of(
                        field(path + ".key", "key", object.get("keyType"), false, Map.of()),
                        field(path + ".value", "value", object.get("valueType"), flag(object, "valueContainsNull"),
                                Map.of())),
                        null, null, null));
            };
            return new Field(name, kind, nullable, metadata, null, children, null, null, null);
        }
        if (kind == DataType.DECIMAL) {
            final var decimal = Malformed.unwrap(Conversions.meta((String) type));
            return new Field(name, kind, nullable, metadata, null, List.of(), decimal.precision(), decimal.scale(),
                    null);
        }
        for (final var mark : List.of(INTERVAL, UUID)) {
            if (kind == DataType.BINARY && Boolean.TRUE.equals(metadata.get(mark))) {
                final var unmarked = new LinkedHashMap<>(metadata);
                unmarked.remove(mark);
                return new Field(name, mark.equals(INTERVAL) ? DataType.INTERVAL : DataType.UUID, nullable, unmarked,
                        null, List.of(), null, null, null);
            }
        }
        if ("timestamp_ntz".equals(type)) {
            final var marked = new LinkedHashMap<>(metadata);
            marked.put(ParquetWriter.LOCAL, true);
            return new Field(name, kind, nullable, marked, null, List.of(), null, null, null);
        }
        return new Field(name, kind, nullable, metadata, null, List.of(), null, null, null);
    }

    /**
     * An optional boolean, true when absent.
     */
    private static boolean flag(final Map<?, ?> json, final String key) {
        return switch (json.get(key)) {
            case null -> true;
            case Boolean value -> value;
            case Object value -> throw wrong("\"" + key + "\" is not a boolean", value);
        };
    }

    /**
     * Optional field metadata, empty when absent.
     */
    private static Map<String, Object> metadata(final String name, final Object json) {
        if (json == null) {
            return Map.of();
        }
        if (!(json instanceof Map<?, ?> map)) {
            throw wrong("the metadata of field \"" + name + "\" is not a JSON object", json);
        }
        final var metadata = new LinkedHashMap<String, Object>();
        map.forEach((key, value) -> metadata.put((String) key, value));
        return metadata;
    }

    /**
     * Whether an append of {@code incoming} fits the table of {@code committed}, comparing the parsed structure
     * rather than the JSON text, so
     * another engine's key order is no mismatch. Field names, types (a decimal's precision and scale too), nesting and
     * the types of elements, keys and values match, in order. Nullability is decided by the rows, as Delta Spark and
     * delta-rs decide it: a nullable column takes non-nullable data, and a non-nullable one takes data declared
     * nullable, {@link Commits#check} refusing a null. Field metadata (comments, invariants) is not structure.
     *
     * @param committed the table's {@code schemaString}
     * @param incoming  the {@code schemaString} of the rows
     * @return whether they match
     */
    public static boolean sameStructure(final String committed, final String incoming) {
        return fromJSON(committed).encodes(fromJSON(incoming));
    }

    /**
     * The dotted paths of {@code fields}' non-nullable fields, at any depth, in order.
     *
     * @param fields the fields
     * @param parent the path of their parent, empty at the top
     * @return the paths
     */
    public static List<String> required(final List<Field> fields, final String parent) {
        final var paths = new ArrayList<String>();
        for (final var field : fields) {
            final var path = parent + field.name();
            if (!field.nullable()) {
                paths.add(path);
            }
            paths.addAll(required(field.children(), path + "."));
        }
        return paths;
    }

    /**
     * {@code incoming} with each top-level field that has no metadata of its own taking the metadata of
     * {@code previous}'s field of the same name and structure (its type, nesting and nullability), comparing parsed
     * structure rather than JSON text. A rewrite keeps what another engine attached to a column it did not change.
     *
     * @param previous the committed {@code schemaString}
     * @param incoming the {@code schemaString} to commit
     * @return {@code incoming} with the metadata carried
     */
    public static String carry(final String previous, final String incoming) {
        final var prior = new LinkedHashMap<Object, Map<?, ?>>();
        for (final var field : objects(Malformed.unwrap(JSON.parse(previous, true)))) {
            prior.put(field.get("name"), field);
        }
        final var root = Malformed.unwrap(JSON.parse(incoming, true));
        final var fields = new ArrayList<Object>();
        for (final var field : objects(root)) {
            final var old = prior.get(field.get("name"));
            final var own = field.get("metadata");
            // An interval's or a UUID's own mark is no metadata of its own: the old field, of the same structure,
            // holds it too.
            if (old != null && (own == null || own instanceof Map<?, ?> map && (map.isEmpty()
                    || map.size() == 1 && (Boolean.TRUE.equals(map.get(INTERVAL))
                            || Boolean.TRUE.equals(map.get(UUID)))))
                    && same(parsed(old), parsed(field))) {
                final var carried = new LinkedHashMap<Object, Object>(field);
                carried.put("metadata", old.get("metadata"));
                fields.add(carried);
            } else {
                fields.add(field);
            }
        }
        final var json = new LinkedHashMap<Object, Object>((Map<?, ?>) root);
        json.put("fields", fields);
        return JSON.write(json);
    }

    /**
     * A field object of a {@code schemaString} as a field, with its metadata (an interval's mark read).
     */
    private static Field parsed(final Map<?, ?> field) {
        if (!(field.get("name") instanceof String name)) {
            throw wrong("a field's \"name\" is not a string", field.get("name"));
        }
        return field(name, name, field.get("type"), flag(field, "nullable"), metadata(name, field.get("metadata")));
    }

    /**
     * Whether two fields have the same structure and the same nullability at every depth.
     */
    private static boolean same(final Field first, final Field second) {
        if (!first.encodes(second) || first.nullable() != second.nullable()) {
            return false;
        }
        for (var i = 0; i < first.children().size(); i++) {
            if (!same(first.children().get(i), second.children().get(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * The field objects of a decoded {@code schemaString}.
     */
    private static List<Map<?, ?>> objects(final Object root) {
        if (!(root instanceof Map<?, ?> object)) {
            throw wrong("the schema is not a JSON object", root);
        }
        if (!(object.get("fields") instanceof List<?> list)) {
            throw wrong("\"fields\" is not a list", object.get("fields"));
        }
        final var fields = new ArrayList<Map<?, ?>>(list.size());
        for (final var item : list) {
            if (!(item instanceof Map<?, ?> field)) {
                throw wrong("a field is not a JSON object", item);
            }
            fields.add(field);
        }
        return fields;
    }

    private static Malformed wrong(final String what, final Object value) {
        return Malformed.corrupt("Malformed Delta schema: " + what + " (got "
                + (value instanceof String text ? "\"" + text + "\"" : String.valueOf(value)) + ")");
    }
}
