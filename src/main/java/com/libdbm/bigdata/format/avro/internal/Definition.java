package com.libdbm.bigdata.format.avro.internal;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.IntSupplier;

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
    /**
     * The most fields a table read maps a schema to, every reference expanded.
     */
    public static final int FIELDS = 1 << 16;

    // The most least() counts: no block holds a value of more bytes, and a sum past it could wrap.
    private static final long MOST = 1L << 40;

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
        return least(root, Set.of(), new HashMap<>());
    }

    // Each named type's least by full name, so a type referred to many times is counted once; a sum is capped at MOST
    // so it cannot wrap.
    private long least(final Type type, final Set<String> open, final Map<String, Long> names) {
        return switch (type) {
            case Type.Primitive primitive -> switch (primitive.name()) {
                case "null" -> 0;
                case "float" -> 4;
                case "double" -> 8;
                // A boolean's byte, a varint, or a length.
                default -> 1;
            };
            case Type.Struct struct -> struct.fields().stream().mapToLong(field -> least(field.type(), open, names))
                    .reduce(0, (sum, least) -> Math.min(MOST, sum + least));
            // A block count, 0 when empty; an enum's index.
            case Type.Array array -> 1;
            case Type.Mapping mapping -> 1;
            case Type.Enumeration enumeration -> 1;
            case Type.Union union -> 1 + union.branches().stream().mapToLong(branch -> least(branch, open, names)).min()
                    .orElse(0);
            case Type.Fixed fixed -> fixed.size();
            // A type that refers to itself is counted once.
            case Type.Reference reference -> {
                final var target = named.get(reference.name());
                if (open.contains(reference.name()) || target == null) {
                    yield 0;
                }
                final var known = names.get(reference.name());
                if (known != null) {
                    yield known;
                }
                final var inner = new HashSet<>(open);
                inner.add(reference.name());
                final var counted = least(target, inner, names);
                names.put(reference.name(), counted);
                yield counted;
            }
        };
    }

    /**
     * How many fields a table read maps this schema to, every reference expanded, counted once a named type and
     * capped at {@link #FIELDS} + 1: a record is one and its fields, an array one and its items, a map three and its
     * values, a union its largest branch, any other type one. A type within itself counts one.
     *
     * @return the count, at most {@link #FIELDS} + 1
     */
    public int size() {
        return size(root, new HashMap<>(), Set.of());
    }

    private int size(final Type type, final Map<String, Integer> sizes, final Set<String> open) {
        final var size = switch (type) {
            case Type.Reference reference -> named(reference.name(), sizes, open, () -> {
                final var target = named.get(reference.name());
                return target == null ? 1 : size(target, sizes, open);
            });
            case Type.Struct struct -> named(struct.name(), sizes, open, () -> {
                final var within = new HashSet<>(open);
                within.add(struct.name());
                var sum = 1;
                for (final var field : struct.fields()) {
                    sum = Math.min(FIELDS + 1, sum + size(field.type(), sizes, within));
                }
                return sum;
            });
            case Type.Union union -> union.branches().stream().mapToInt(branch -> size(branch, sizes, open))
                    .reduce(1, Math::max);
            case Type.Array array -> 1 + size(array.items(), sizes, open);
            case Type.Mapping mapping -> 3 + size(mapping.values(), sizes, open);
            default -> 1;
        };
        return Math.min(size, FIELDS + 1);
    }

    // The size of the named type {@code name}, counted once; one while it is being counted.
    private static int named(final String name, final Map<String, Integer> sizes, final Set<String> open,
            final IntSupplier count) {
        if (open.contains(name)) {
            return 1;
        }
        final var known = sizes.get(name);
        if (known != null) {
            return known;
        }
        final var counted = count.getAsInt();
        sizes.put(name, counted);
        return counted;
    }
}
