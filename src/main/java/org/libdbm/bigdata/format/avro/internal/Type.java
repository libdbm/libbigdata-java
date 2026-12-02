package org.libdbm.bigdata.format.avro.internal;

import java.util.List;

/**
 * An Avro schema type, parsed by {@link Parser}. The records are immutable, so a
 * parsed {@link Definition} can be shared by any number of reads.
 *
 * <p>The names are chosen so that none collides with a type a decoder or the table mapping
 * imports: an Avro record is a {@link Struct} (not {@code Record}, which is {@code java.lang.Record}) and its fields
 * are {@link Member}s (not core's {@code Field}); an Avro map is a {@link Mapping} (not {@code java.util.Map}).
 */
public sealed interface Type {

    /**
     * A primitive ({@code null}, {@code boolean}, {@code int}, {@code long}, {@code float}, {@code double},
     * {@code bytes}, {@code string}), with its logical type when the schema gives one. With a logical type the name is
     * whatever string the schema's {@code type} holds.
     *
     * @param name      the primitive's name
     * @param logical   the logical type ({@code date}, {@code decimal}, {@code uuid}, ...), or null
     * @param precision a decimal's checked precision, the raw {@code precision} of another logical type, or null
     * @param scale     the raw {@code scale}, or null (a decimal's scale is then 0)
     */
    record Primitive(String name, String logical, Long precision, Long scale) implements Type {

        /**
         * A primitive with no logical type.
         *
         * @param name the primitive's name
         */
        public Primitive(final String name) {
            this(name, null, null, null);
        }
    }

    /**
     * An Avro record.
     *
     * @param name   the full name
     * @param fields the fields, in schema order
     */
    record Struct(String name, List<Member> fields) implements Type {

        /**
         * A record holding a copy of {@code fields}.
         *
         * @param name   the full name
         * @param fields the fields, in schema order
         */
        public Struct {
            fields = List.copyOf(fields);
        }
    }

    /**
     * A field of a {@link Struct}.
     *
     * @param name the field's name
     * @param type the field's type
     */
    record Member(String name, Type type) {
    }

    /**
     * An Avro array.
     *
     * @param items the type of the items
     */
    record Array(Type items) implements Type {
    }

    /**
     * An Avro map, its keys strings.
     *
     * @param values the type of the values
     */
    record Mapping(Type values) implements Type {
    }

    /**
     * An Avro union.
     *
     * @param branches the branches, in schema order
     */
    record Union(List<Type> branches) implements Type {

        /**
         * A union holding a copy of {@code branches}.
         *
         * @param branches the branches, in schema order
         */
        public Union {
            branches = List.copyOf(branches);
        }
    }

    /**
     * An Avro enum.
     *
     * @param symbols the symbols, in schema order
     */
    record Enumeration(List<String> symbols) implements Type {

        /**
         * An enum holding a copy of {@code symbols}.
         *
         * @param symbols the symbols, in schema order
         */
        public Enumeration {
            symbols = List.copyOf(symbols);
        }
    }

    /**
     * An Avro fixed.
     *
     * @param size      the size in bytes, unchecked (a size past the data fails when decoded)
     * @param logical   the logical type ({@code decimal}), or null
     * @param precision a decimal's checked precision, the raw {@code precision} of another logical type, or null
     * @param scale     the raw {@code scale}, or null (a decimal's scale is then 0)
     */
    record Fixed(long size, String logical, Long precision, Long scale) implements Type {
    }

    /**
     * A reference to a named type: its full name when that was declared before the reference, otherwise the name as
     * written, which must have been declared before it. A name never declared is CORRUPT when the schema is parsed.
     *
     * @param name the name to look up in {@link Definition#named()}
     */
    record Reference(String name) implements Type {
    }
}
