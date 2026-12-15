package com.libdbm.bigdata.format.avro.internal;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Doubles;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.util.JSON;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The Avro schema parser. Named types are registered by full name, a name defined
 * twice CORRUPT, and a name not defined before its use CORRUPT; a short reference resolves in the enclosing namespace
 * first, then as written; a record's fields live in the namespace of its full name. A logical type is kept only on
 * the physical type it annotates (on a fixed, only a decimal), and otherwise ignored, as the Avro specification has
 * it. The schema text comes from the file, so every bad shape is CORRUPT.
 *
 * <p>The message for a key of the wrong type names the value's JSON type and the expected one
 * ({@code Avro schema: "size" is string, expected integer}): {@code null}, {@code boolean}, {@code integer},
 * {@code number}, {@code string}, {@code array} or {@code object}.
 */
public final class Parser {

    private static final Set<String> PRIMITIVES = Set.of("null", "boolean", "int", "long", "float", "double",
            "bytes", "string");

    private static final String STRING = "string";

    private static final String OPTIONAL = "string?";

    private static final String INTEGER = "integer";

    private static final String NUMBER = "integer?";

    private static final String LIST = "array";

    private Parser() {
    }

    /**
     * The schema {@code json} holds.
     *
     * @param json the schema JSON
     * @return the parsed schema, or an Err of kind CORRUPT for malformed JSON, a bad shape, nesting past
     * {@link Limits#DEPTH} or a decimal whose precision or scale is out of range
     */
    public static Result<Definition, ErrorDetails> parse(final String json) {
        return switch (JSON.parse(json)) {
            case Ok<Object, ErrorDetails>(var value) -> Malformed.capture(() -> {
                final var named = new LinkedHashMap<String, Type>();
                final var root = parse(value, named, null, 0);
                return new Definition(root, named);
            });
            case Err<Object, ErrorDetails>(var error) -> Result.err(error);
        };
    }

    private static Type parse(final Object json, final Map<String, Type> named, final String namespace,
            final int depth) {
        if (depth > Limits.DEPTH) {
            throw Malformed.corrupt("Avro schema nesting exceeds depth " + Limits.DEPTH);
        }
        if (json instanceof String name) {
            if (PRIMITIVES.contains(name)) {
                return new Type.Primitive(name);
            }
            // A short name resolves in the enclosing namespace first, then as written. Avro defines a name before
            // its use (a record before its fields), so any other name is unknown.
            final var full = full(name, namespace);
            if (named.containsKey(full)) {
                return new Type.Reference(full);
            }
            if (named.containsKey(name)) {
                return new Type.Reference(name);
            }
            throw Malformed.corrupt("Avro schema: unknown type \"" + name + "\"");
        }
        if (json instanceof List<?> list) {
            final var branches = new ArrayList<Type>();
            for (final var branch : list) {
                branches.add(parse(branch, named, namespace, depth + 1));
            }
            return new Type.Union(branches);
        }
        if (!(json instanceof Map<?, ?> map)) {
            throw Malformed.corrupt("Avro schema: unexpected " + type(json));
        }
        final var type = map.get("type");
        final var declared = (String) field(map, "namespace", OPTIONAL);
        final var space = declared == null ? namespace : declared;
        final var kind = type instanceof String text ? text : null;
        return switch (kind) {
            case "record" -> {
                final var name = full((String) field(map, "name", STRING), space);
                // A placeholder holds the name's place while the fields parse, so a reference to the record from
                // inside it resolves by full name.
                define(named, name, new Type.Reference(name));
                final var dot = name.lastIndexOf('.');
                final var inner = dot >= 0 ? name.substring(0, dot) : null;
                final var fields = new ArrayList<Type.Member>();
                for (final var field : (List<?>) field(map, "fields", LIST)) {
                    if (!(field instanceof Map<?, ?> entry)) {
                        throw Malformed.corrupt("Avro schema: a field is " + type(field) + ", expected object");
                    }
                    final var label = (String) field(entry, "name", STRING);
                    fields.add(new Type.Member(label, parse(entry.get("type"), named, inner, depth + 1)));
                }
                final var record = new Type.Struct(name, fields);
                named.put(name, record);
                yield record;
            }
            case "array" -> new Type.Array(parse(map.get("items"), named, space, depth + 1));
            case "map" -> new Type.Mapping(parse(map.get("values"), named, space, depth + 1));
            case "enum" -> {
                final var symbols = new ArrayList<String>();
                for (final var symbol : (List<?>) field(map, "symbols", LIST)) {
                    if (!(symbol instanceof String text)) {
                        throw Malformed.corrupt("Avro schema: enum symbol " + text(symbol));
                    }
                    symbols.add(text);
                }
                final var enumeration = new Type.Enumeration(symbols);
                define(named, full((String) field(map, "name", STRING), space), enumeration);
                yield enumeration;
            }
            case "fixed" -> {
                final var size = (Long) field(map, "size", INTEGER);
                if (size < 0) {
                    throw Malformed.corrupt("Avro fixed " + field(map, "name", STRING) + " has size " + size);
                }
                // Of the logical types, a decimal and a uuid of 16 bytes change how a fixed decodes; any other is
                // ignored, as the specification has it.
                final var logical = field(map, "logicalType", OPTIONAL);
                final var decimal = "decimal".equals(logical);
                final var uuid = "uuid".equals(logical) && size == 16;
                final var fixed = new Type.Fixed(size, decimal ? "decimal" : uuid ? "uuid" : null,
                        decimal ? precision(map) : null, decimal ? (Long) field(map, "scale", NUMBER) : null);
                define(named, full((String) field(map, "name", STRING), space), fixed);
                yield fixed;
            }
            case null, default -> {
                // A logical type on a physical type it does not annotate is ignored, as the specification has it,
                // and the physical value read.
                final var logical = (String) field(map, "logicalType", OPTIONAL);
                if (logical != null && type instanceof String name && annotates(logical, name)) {
                    final var precision = precision(map);
                    yield new Type.Primitive(name, logical, precision, (Long) field(map, "scale", NUMBER));
                }
                yield parse(type, named, space, depth + 1);
            }
        };
    }

    /**
     * Registers {@code type} as {@code name}. A name defined twice is a malformed schema, as
     * the specification and other readers have it.
     */
    private static void define(final Map<String, Type> named, final String name, final Type type) {
        if (named.containsKey(name)) {
            throw Malformed.corrupt("Avro schema defines the named type " + name + " twice");
        }
        named.put(name, type);
    }

    /**
     * Whether {@code logical} annotates the primitive {@code type}: an unknown one annotates any primitive.
     */
    private static boolean annotates(final String logical, final String type) {
        return switch (logical) {
            case "date", "time-millis" -> type.equals("int");
            case "time-micros", "timestamp-millis", "timestamp-micros", "local-timestamp-millis",
                    "local-timestamp-micros" -> type.equals("long");
            case "decimal" -> type.equals("bytes");
            case "uuid" -> type.equals("string");
            default -> PRIMITIVES.contains(type);
        };
    }

    /**
     * The full name of a named type called {@code name} in {@code namespace}: a dotted name is already full.
     */
    private static String full(final String name, final String namespace) {
        return name.contains(".") || namespace == null || namespace.isEmpty() ? name : namespace + "." + name;
    }

    /**
     * A decimal's precision, checked with its scale (both come from the file); the raw precision otherwise.
     */
    private static Long precision(final Map<?, ?> map) {
        final var precision = (Long) field(map, "precision", NUMBER);
        if (!"decimal".equals(field(map, "logicalType", OPTIONAL))) {
            return precision;
        }
        final var scale = (Long) field(map, "scale", NUMBER);
        final long digits = precision == null ? 0 : precision;
        final long places = scale == null ? 0 : scale;
        if (digits != (int) digits || places != (int) places) {
            // Past an int, so out of range: Conversions.checked's message, with the values as written.
            throw Malformed.corrupt("Invalid decimal(" + digits + "," + places + ")");
        }
        return (long) Malformed.unwrap(Conversions.checked((int) digits, (int) places)).precision();
    }

    /**
     * {@code map}'s {@code key}, checked against {@code expected} (a type name as {@code type} gives it, {@code ?}
     * marking it nullable): the schema JSON comes from the file, so its shape is not guaranteed.
     */
    private static Object field(final Map<?, ?> map, final String key, final String expected) {
        final var value = map.get(key);
        final var nullable = expected.endsWith("?");
        final var bare = nullable ? expected.substring(0, expected.length() - 1) : expected;
        if (value == null ? !nullable : !type(value).equals(bare)) {
            throw Malformed.corrupt("Avro schema: \"" + key + "\" is " + type(value) + ", expected " + bare
                    + (nullable ? " or null" : ""));
        }
        return value;
    }

    /**
     * The type name of a JSON value, for a message.
     */
    private static String type(final Object value) {
        return switch (value) {
            case null -> "null";
            case Boolean ignored -> "boolean";
            case Long ignored -> INTEGER;
            case Double ignored -> "number";
            case String ignored -> STRING;
            case List<?> ignored -> LIST;
            case Map<?, ?> ignored -> "object";
            default -> value.getClass().getSimpleName();
        };
    }

    /**
     * A JSON value as text, for a message.
     */
    private static String text(final Object value) {
        return switch (value) {
            case null -> "null";
            case Double number -> Doubles.text(number);
            case List<?> list -> list.stream().map(Parser::text).collect(Collectors.joining(", ", "[", "]"));
            case Map<?, ?> map -> map.entrySet().stream()
                    .map(entry -> entry.getKey() + ": " + text(entry.getValue()))
                    .collect(Collectors.joining(", ", "{", "}"));
            default -> value.toString();
        };
    }
}
