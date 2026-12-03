package com.libdbm.bigdata.format.avro.internal;

import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * A parsed Avro schema, without decoding state. It is immutable, so one parse serves
 * any number of reads; the value budget and the decoding depth belong to each read's decoder.
 *
 * @param root  the schema's type
 * @param named the named types (records, enums and fixed) by full name, in declaration order
 */
public record Definition(Type root, Map<String, Type> named) {

    /**
     * A definition holding an unmodifiable copy of {@code named}, its order kept.
     *
     * @param root  the schema's type
     * @param named the named types by full name
     */
    public Definition {
        named = Collections.unmodifiableMap(new LinkedHashMap<>(named));
    }

    /**
     * The fewest bytes a root value takes, a bound on how many values a block of known size holds. It is
     * 0 when a value can take none.
     *
     * @return the bytes
     */
    public long least() {
        return least(root, Set.of());
    }

    private long least(final Type type, final Set<String> open) {
        return switch (type) {
            case Type.Primitive primitive -> switch (primitive.name()) {
                case "null" -> 0;
                case "float" -> 4;
                case "double" -> 8;
                // A boolean's byte, a varint, or a length.
                default -> 1;
            };
            case Type.Struct struct -> struct.fields().stream().mapToLong(field -> least(field.type(), open)).sum();
            // A block count, 0 when empty; an enum's index.
            case Type.Array array -> 1;
            case Type.Mapping mapping -> 1;
            case Type.Enumeration enumeration -> 1;
            case Type.Union union -> 1 + union.branches().stream().mapToLong(branch -> least(branch, open)).min()
                    .orElse(0);
            case Type.Fixed fixed -> fixed.size();
            // A type that refers to itself is counted once.
            case Type.Reference reference -> {
                final var target = named.get(reference.name());
                if (open.contains(reference.name()) || target == null) {
                    yield 0;
                }
                final var inner = new HashSet<>(open);
                inner.add(reference.name());
                yield least(target, inner);
            }
        };
    }
}
