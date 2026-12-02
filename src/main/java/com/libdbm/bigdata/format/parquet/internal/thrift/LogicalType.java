package com.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * A column's logical type, a Thrift union. Here a sealed interface: a member with no
 * fields is a {@link Tag}, the others are records. Its {@link #write} writes the union around the member.
 */
public sealed interface LogicalType extends Struct
        permits LogicalType.Tag, LogicalType.DecimalType, LogicalType.TimeType, LogicalType.TimestampType,
        LogicalType.IntType {

    /**
     * Read the union: the last member this reader knows, or null when there is none (an empty union, or a member
     * this reader does not know), which is treated as no logical type.
     *
     * @param reader the reader
     * @return the member, or null
     */
    static LogicalType read(final CompactReader reader) {
        LogicalType member = null;
        reader.begin();
        for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
            member = switch (field.id()) {
                case 5 -> DecimalType.read(reader);
                case 7 -> TimeType.read(reader);
                case 8 -> {
                    final var time = TimeType.read(reader);
                    yield new TimestampType(time.utc(), time.unit());
                }
                case 10 -> IntType.read(reader);
                default -> {
                    final var tag = Tag.of(field.id());
                    if (tag == null) {
                        reader.skip(field.type());
                        yield member;
                    }
                    reader.empty();
                    yield tag;
                }
            };
        }
        reader.end();
        return member;
    }

    /**
     * The member's field id in the union.
     *
     * @return the id
     */
    int id();

    /**
     * Write the member's own fields; a {@link Tag} has none.
     *
     * @param writer the writer
     */
    default void members(final CompactWriter writer) {
    }

    @Override
    default void fields(final CompactWriter writer) {
        writer.struct(id(), this::members);
    }

    /**
     * The members with no fields: {@code StringType}, {@code MapType} and the like.
     */
    enum Tag implements LogicalType {
        /**
         * Text.
         */
        STRING(1),
        /**
         * A map group.
         */
        MAP(2),
        /**
         * A list group.
         */
        LIST(3),
        /**
         * An enum, as text.
         */
        ENUM(4),
        /**
         * A date.
         */
        DATE(6),
        /**
         * Always null.
         */
        UNKNOWN(11),
        /**
         * JSON text.
         */
        JSON(12),
        /**
         * BSON bytes.
         */
        BSON(13),
        /**
         * A UUID.
         */
        UUID(14),
        /**
         * A half-precision float.
         */
        FLOAT16(15);

        private final int id;

        Tag(final int id) {
            this.id = id;
        }

        private static Tag of(final int id) {
            for (final var tag : values()) {
                if (tag.id == id) {
                    return tag;
                }
            }
            return null;
        }

        @Override
        public int id() {
            return id;
        }
    }

    /**
     * A decimal.
     *
     * @param scale     the scale, or null (written as 0)
     * @param precision the precision; null only when read from a file that omits it
     */
    record DecimalType(Integer scale, Integer precision) implements LogicalType {

        static DecimalType read(final CompactReader reader) {
            Integer scale = null;
            Integer precision = null;
            reader.begin();
            for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
                switch (field.id()) {
                    case 1 -> scale = reader.i32();
                    case 2 -> precision = reader.i32();
                    default -> reader.skip(field.type());
                }
            }
            reader.end();
            return new DecimalType(scale, precision);
        }

        @Override
        public int id() {
            return 5;
        }

        @Override
        public void members(final CompactWriter writer) {
            writer.i32(1, scale == null ? 0 : scale);
            writer.i32(2, precision);
        }
    }

    /**
     * A time of day.
     *
     * @param utc  whether it is adjusted to UTC (false when a file omits it)
     * @param unit its unit, or null when a file omits it or has one this reader does not know
     */
    record TimeType(boolean utc, TimeUnit unit) implements LogicalType {

        static TimeType read(final CompactReader reader) {
            var utc = false;
            TimeUnit unit = null;
            reader.begin();
            for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
                switch (field.id()) {
                    case 1 -> utc = reader.bool();
                    case 2 -> unit = TimeUnit.read(reader);
                    default -> reader.skip(field.type());
                }
            }
            reader.end();
            return new TimeType(utc, unit);
        }

        @Override
        public int id() {
            return 7;
        }

        @Override
        public void members(final CompactWriter writer) {
            writer.bool(1, utc);
            writer.struct(2, unit);
        }
    }

    /**
     * A timestamp.
     *
     * @param utc  whether it is adjusted to UTC (false when a file omits it)
     * @param unit its unit, or null when a file omits it or has one this reader does not know
     */
    record TimestampType(boolean utc, TimeUnit unit) implements LogicalType {

        @Override
        public int id() {
            return 8;
        }

        @Override
        public void members(final CompactWriter writer) {
            writer.bool(1, utc);
            writer.struct(2, unit);
        }
    }

    /**
     * An integer of a width and sign.
     *
     * @param width  the bit width, or null when a file omits it
     * @param signed whether it is signed, or null when a file omits it
     */
    record IntType(Integer width, Boolean signed) implements LogicalType {

        static IntType read(final CompactReader reader) {
            Integer width = null;
            Boolean signed = null;
            reader.begin();
            for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
                switch (field.id()) {
                    case 1 -> width = reader.i8();
                    case 2 -> signed = reader.bool();
                    default -> reader.skip(field.type());
                }
            }
            reader.end();
            return new IntType(width, signed);
        }

        @Override
        public int id() {
            return 10;
        }

        @Override
        public void members(final CompactWriter writer) {
            writer.i8(1, width);
            writer.bool(2, signed);
        }
    }
}
