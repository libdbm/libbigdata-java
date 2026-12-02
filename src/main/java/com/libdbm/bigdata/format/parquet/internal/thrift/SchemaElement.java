package com.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * One node of the footer's flattened schema. Every field is optional; build one with
 * {@link #builder()}.
 *
 * @param type       the physical type of a leaf, or null for a group
 * @param length     the byte length of a {@code FIXED_LEN_BYTE_ARRAY}, or null
 * @param repetition the repetition, or null (the root has none)
 * @param name       the name, or null
 * @param children   the number of children of a group, or null
 * @param converted  the legacy annotation, or null (also for a value this reader does not know)
 * @param scale      a decimal's scale, or null
 * @param precision  a decimal's precision, or null
 * @param id         the field id, or null
 * @param logical    the logical type, or null (also for a member this reader does not know)
 */
public record SchemaElement(ParquetType type, Integer length, Repetition repetition, String name, Integer children,
                            ConvertedType converted, Integer scale, Integer precision, Integer id, LogicalType logical)
        implements Struct {

    /**
     * A builder with every field null.
     *
     * @return the builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Read the struct.
     *
     * @param reader the reader
     * @return the element
     */
    public static SchemaElement read(final CompactReader reader) {
        final var builder = new Builder();
        reader.begin();
        for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
            switch (field.id()) {
                case 1 -> builder.type(ParquetType.of(reader.i32()));
                case 2 -> builder.length(reader.i32());
                case 3 -> builder.repetition(Repetition.of(reader.i32()));
                case 4 -> builder.name(reader.string());
                case 5 -> builder.children(reader.i32());
                case 6 -> builder.converted(ConvertedType.of(reader.i32()));
                case 7 -> builder.scale(reader.i32());
                case 8 -> builder.precision(reader.i32());
                case 9 -> builder.id(reader.i32());
                case 10 -> builder.logical(LogicalType.read(reader));
                default -> reader.skip(field.type());
            }
        }
        reader.end();
        return builder.build();
    }

    /**
     * This element under another name.
     *
     * @param value the name
     * @return the renamed element
     */
    public SchemaElement withName(final String value) {
        return new SchemaElement(type, length, repetition, value, children, converted, scale, precision, id, logical);
    }

    /**
     * This element with another legacy annotation.
     *
     * @param value the annotation, or null for none
     * @return the annotated element
     */
    public SchemaElement withConverted(final ConvertedType value) {
        return new SchemaElement(type, length, repetition, name, children, value, scale, precision, id, logical);
    }

    @Override
    public void fields(final CompactWriter writer) {
        writer.i32(1, type == null ? null : type.value());
        writer.i32(2, length);
        writer.i32(3, repetition == null ? null : repetition.value());
        writer.string(4, name);
        writer.i32(5, children);
        writer.i32(6, converted == null ? null : converted.value());
        writer.i32(7, scale);
        writer.i32(8, precision);
        writer.i32(9, id);
        writer.struct(10, logical);
    }

    /**
     * Assembles a {@link SchemaElement}.
     */
    public static final class Builder {

        private ParquetType type;
        private Integer length;
        private Repetition repetition;
        private String name;
        private Integer children;
        private ConvertedType converted;
        private Integer scale;
        private Integer precision;
        private Integer id;
        private LogicalType logical;

        private Builder() {
        }

        /**
         * Set the physical type.
         *
         * @param value the type
         * @return this builder
         */
        public Builder type(final ParquetType value) {
            type = value;
            return this;
        }

        /**
         * Set the fixed byte length.
         *
         * @param value the length
         * @return this builder
         */
        public Builder length(final Integer value) {
            length = value;
            return this;
        }

        /**
         * Set the repetition.
         *
         * @param value the repetition
         * @return this builder
         */
        public Builder repetition(final Repetition value) {
            repetition = value;
            return this;
        }

        /**
         * Set the name.
         *
         * @param value the name
         * @return this builder
         */
        public Builder name(final String value) {
            name = value;
            return this;
        }

        /**
         * Set the number of children.
         *
         * @param value the count
         * @return this builder
         */
        public Builder children(final Integer value) {
            children = value;
            return this;
        }

        /**
         * Set the legacy annotation.
         *
         * @param value the annotation
         * @return this builder
         */
        public Builder converted(final ConvertedType value) {
            converted = value;
            return this;
        }

        /**
         * Set the decimal scale.
         *
         * @param value the scale
         * @return this builder
         */
        public Builder scale(final Integer value) {
            scale = value;
            return this;
        }

        /**
         * Set the decimal precision.
         *
         * @param value the precision
         * @return this builder
         */
        public Builder precision(final Integer value) {
            precision = value;
            return this;
        }

        /**
         * Set the field id.
         *
         * @param value the id
         * @return this builder
         */
        public Builder id(final Integer value) {
            id = value;
            return this;
        }

        /**
         * Set the logical type.
         *
         * @param value the logical type
         * @return this builder
         */
        public Builder logical(final LogicalType value) {
            logical = value;
            return this;
        }

        /**
         * The element.
         *
         * @return the element
         */
        public SchemaElement build() {
            return new SchemaElement(type, length, repetition, name, children, converted, scale, precision, id,
                    logical);
        }
    }
}
