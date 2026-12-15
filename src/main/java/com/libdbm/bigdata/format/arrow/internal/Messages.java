package com.libdbm.bigdata.format.arrow.internal;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.ParquetWriter;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Builds and parses the Arrow IPC metadata messages, FlatBuffers of Arrow's {@code Message.fbs}, {@code Schema.fbs} and
 * {@code File.fbs}. Building writes the core types; parsing reads every Arrow type core can hold, widening the types
 * core has no exact form for (see {@link Decoder}), into {@link Declared} fields, a dictionary-encoded field as its
 * values' type with its {@link Declared.Encoding}. A parse of bad metadata throws a {@link Malformed}.
 */
public final class Messages {

    /**
     * {@code MetadataVersion.V5}, the version written.
     */
    public static final int V5 = 4;
    /**
     * The {@code MessageHeader} code of a Schema.
     */
    public static final int SCHEMA = 1;
    /**
     * The {@code MessageHeader} code of a DictionaryBatch.
     */
    public static final int DICTIONARY = 2;
    /**
     * The {@code MessageHeader} code of a RecordBatch.
     */
    public static final int RECORD = 3;

    // The Precision enum.
    private static final int HALF = 0;
    private static final int SINGLE = 1;
    private static final int DOUBLE = 2;

    // Decimals above this precision do not fit in 128 bits, so they are written in 256.
    private static final int NARROW = 38;

    /**
     * The custom metadata key naming a field's extension type.
     */
    private static final String EXTENSION = "ARROW:extension:name";

    /**
     * The name of Arrow's canonical UUID extension type, over fixed_size_binary[16].
     */
    private static final String UUID = "arrow.uuid";

    private Messages() {
    }

    /**
     * A Schema message of {@code fields}.
     *
     * @param fields the core fields
     * @return the message's FlatBuffer
     * @throws Malformed INVALID for a LIST or MAP field with no child
     */
    public static byte[] schema(final List<Field> fields) {
        final var builder = new Builder();
        final var schema = schema(builder, fields);
        return builder.finish(wrap(builder, SCHEMA, schema, 0));
    }

    /**
     * A RecordBatch message.
     *
     * @param rows   the number of rows
     * @param nodes  the field nodes, depth first
     * @param slices the body buffers, depth first
     * @param body   the body's length, its buffers padded to 8 bytes
     * @param codec  the {@code BodyCompression} code of an {@code ArrowCompression}, or -1 for none
     * @return the message's FlatBuffer
     */
    public static byte[] batch(final long rows, final List<Node> nodes, final List<Slice> slices, final long body,
            final int codec) {
        final var builder = new Builder();
        final var vector = builder.structs(nodes.stream().map(node -> pair(node.length(), node.nulls())).toList(), 8);
        final var buffers = builder.structs(
                slices.stream().map(slice -> pair(slice.offset(), slice.length())).toList(), 8);
        var compression = 0;
        if (codec >= 0) {
            builder.start(2);
            builder.u8(0, codec, 0);
            // Field 1 is the method, BUFFER (0): the default, omitted.
            compression = builder.end();
        }
        builder.start(4);
        builder.i64(0, rows, 0);
        builder.offset(1, vector);
        builder.offset(2, buffers);
        builder.offset(3, compression);
        final var batch = builder.end();
        return builder.finish(wrap(builder, RECORD, batch, body));
    }

    /**
     * The file Footer of {@code fields} and the record batches' {@code blocks}.
     *
     * @param fields the core fields
     * @param blocks the blocks, in order
     * @return the footer's FlatBuffer
     * @throws Malformed INVALID for a LIST or MAP field with no child
     */
    public static byte[] footer(final List<Field> fields, final List<Block> blocks) {
        final var builder = new Builder();
        final var schema = schema(builder, fields);
        final var vector = builder.structs(blocks.stream().map(block -> ByteBuffer.allocate(24)
                .order(ByteOrder.LITTLE_ENDIAN).putLong(0, block.offset()).putInt(8, block.metadata())
                .putLong(16, block.body()).array()).toList(), 8);
        builder.start(5);
        builder.i16(0, V5, 0);
        builder.offset(1, schema);
        // Field 2 is the dictionaries, never written.
        builder.offset(3, vector);
        return builder.finish(builder.end());
    }

    // A 16-byte struct of two 64-bit integers: a FieldNode or a Buffer.
    private static byte[] pair(final long first, final long second) {
        return ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN).putLong(first).putLong(second).array();
    }

    private static int wrap(final Builder builder, final int type, final int header, final long body) {
        builder.start(5);
        builder.i16(0, V5, 0);
        builder.u8(1, type, 0);
        builder.offset(2, header);
        builder.i64(3, body, 0);
        return builder.end();
    }

    private static int schema(final Builder builder, final List<Field> fields) {
        final var vector = builder.offsets(fields.stream().mapToInt(field -> field(builder, field)).toArray());
        builder.start(4);
        // Field 0 is the endianness, Little (0) by default and omitted.
        builder.offset(1, vector);
        return builder.end();
    }

    private static int field(final Builder builder, final Field field) {
        // A list or map with no child has no Arrow form: INVALID when the schema is built.
        if ((field.type() == DataType.LIST || field.type() == DataType.MAP) && field.children().isEmpty()) {
            throw Malformed.invalid("Nested " + field.type().label() + " field \"" + field.name()
                    + "\" requires a child field describing its element");
        }
        final var name = builder.string(field.name());
        final var children = field.children().isEmpty() ? 0
                : builder.offsets(field.children().stream().mapToInt(child -> field(builder, child)).toArray());
        final var type = type(builder, field);
        final var metadata = field.type() == DataType.UUID ? extension(builder) : 0;
        builder.start(7);
        builder.offset(0, name);
        builder.bool(1, field.nullable(), false);
        builder.u8(2, type.code(), 0);
        builder.offset(3, type.tail());
        // Field 4 is the dictionary encoding, never written.
        builder.offset(5, children);
        // Field 6 is the custom metadata, written only to name a UUID's extension type.
        if (metadata != 0) {
            builder.offset(6, metadata);
        }
        return builder.end();
    }

    // The custom metadata naming the canonical arrow.uuid extension type, its metadata empty.
    private static int extension(final Builder builder) {
        final var pairs = new int[2];
        final var keys = List.of(EXTENSION, "ARROW:extension:metadata");
        final var values = List.of(UUID, "");
        for (var i = 0; i < 2; i++) {
            final var key = builder.string(keys.get(i));
            final var value = builder.string(values.get(i));
            builder.start(2);
            builder.offset(0, key);
            builder.offset(1, value);
            pairs[i] = builder.end();
        }
        return builder.offsets(pairs);
    }

    // Whether field is a local timestamp, marked ParquetWriter.LOCAL.
    private static boolean local(final Field field) {
        return Boolean.TRUE.equals(field.metadata().get(ParquetWriter.LOCAL));
    }

    // The extension type a field's custom metadata names, or null.
    private static String extension(final Flat flat, final long table) {
        for (var i = 0; i < flat.length(table, 6); i++) {
            final var pair = flat.element(table, 6, i);
            if (EXTENSION.equals(flat.string(pair, 0))) {
                return flat.string(pair, 1);
            }
        }
        return null;
    }

    // The Arrow type of field: a date is written in days, a timestamp in microseconds, zoned "UTC" unless its field is
    // marked ParquetWriter.LOCAL, a time as
    // time64[us], an interval as interval[month_day_nano], a UUID as fixed_size_binary[16], the storage of the
    // arrow.uuid extension its field's metadata names.
    private static Typed type(final Builder builder, final Field field) {
        return switch (field.type()) {
            case INT8 -> integer(builder, 8);
            case INT16 -> integer(builder, 16);
            case INT32 -> integer(builder, 32);
            case INT64 -> integer(builder, 64);
            case FLOAT32 -> floating(builder, SINGLE);
            case FLOAT64 -> floating(builder, DOUBLE);
            case BOOLEAN -> empty(builder, Declared.BOOL);
            case STRING -> empty(builder, Declared.UTF8);
            case BINARY -> empty(builder, Declared.BINARY);
            case NULL -> empty(builder, Declared.NULL);
            case UUID -> {
                builder.start(1);
                builder.i32(0, 16, 0);
                yield new Typed(Declared.FIXED_BINARY, builder.end());
            }
            case INTERVAL -> {
                // interval[month_day_nano]; the unit's default is YEAR_MONTH (0), so it is always written.
                builder.start(1);
                builder.i16(0, Declared.MONTH_DAY_NANO, 0);
                yield new Typed(Declared.INTERVAL, builder.end());
            }
            case DATE -> {
                builder.start(1);
                // A missing unit means MILLISECOND, so DAY is always written.
                builder.i16(0, Declared.DAY, Declared.MILLISECOND);
                yield new Typed(Declared.DATE, builder.end());
            }
            case TIMESTAMP -> {
                // Field 1 is the timezone: "UTC" for an instant, as DuckDB reads it a timestamp with time zone; omitted
                // for a local timestamp, which has none.
                final var zone = local(field) ? 0 : builder.string("UTC");
                builder.start(2);
                builder.i16(0, Declared.MICROSECOND, 0);
                if (zone != 0) {
                    builder.offset(1, zone);
                }
                yield new Typed(Declared.TIMESTAMP, builder.end());
            }
            case TIME -> {
                builder.start(2);
                builder.i16(0, Declared.MICROSECOND, 0);
                builder.i32(1, 64, 0);
                yield new Typed(Declared.TIME, builder.end());
            }
            case DECIMAL -> {
                final int precision = field.precision() == null ? NARROW : field.precision();
                builder.start(3);
                builder.i32(0, precision, 0);
                builder.i32(1, field.scale() == null ? 0 : field.scale(), 0);
                // A decimal is written in 128 bits (the default, omitted), which cannot hold a precision above 38;
                // those are written in 256.
                builder.i32(2, precision > NARROW ? 256 : 128, 128);
                yield new Typed(Declared.DECIMAL, builder.end());
            }
            case LIST -> empty(builder, Declared.LIST);
            case STRUCT -> empty(builder, Declared.STRUCT);
            case MAP -> {
                builder.start(1);
                // keysSorted, false: the default, omitted.
                builder.bool(0, false, false);
                yield new Typed(Declared.MAP, builder.end());
            }
        };
    }

    private static Typed integer(final Builder builder, final int bits) {
        builder.start(2);
        builder.i32(0, bits, 0);
        builder.bool(1, true, false);
        return new Typed(Declared.INT, builder.end());
    }

    private static Typed floating(final Builder builder, final int precision) {
        builder.start(1);
        builder.i16(0, precision, 0);
        return new Typed(Declared.FLOAT, builder.end());
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Build
    // ---------------------------------------------------------------------------------------------------------------

    private static Typed empty(final Builder builder, final int code) {
        builder.start(0);
        return new Typed(code, builder.end());
    }

    /**
     * The root {@code Message} of {@code flat}.
     *
     * @param flat the message's FlatBuffer
     * @return its header type and position and its body length
     * @throws Malformed CORRUPT for a read outside the message
     */
    public static Message message(final Flat flat) {
        final var table = flat.root();
        return new Message(flat.u8(table, 1, 0), flat.offset(table, 2), flat.i64(table, 3, 0));
    }

    /**
     * The fields of the {@code Schema} table at {@code table}, under the depth cap
     * ({@link Limits#DEPTH}) and the field cap ({@link Limits#FIELDS}), each checked before the field is read. A
     * repeated top-level name is renamed as DuckDB renames it ({@link Schema#deduplicate}: {@code a, a} reads as
     * {@code a, a_1}, compared ignoring case).
     *
     * @param flat  the FlatBuffer holding the table
     * @param table the Schema table's position
     * @return the parsed fields, in order
     * @throws Malformed UNSUPPORTED for big-endian data or a type core cannot hold, and CORRUPT for bad metadata,
     *                   a dictionary index width other than 8, 16, 32 or 64 bits among it
     */
    public static List<Declared> schema(final Flat flat, final long table) {
        // Field 0 is the endianness: big-endian buffers would decode as little-endian garbage.
        if (flat.i16(table, 0, 0) != 0) {
            throw unsupported("Big-endian Arrow data is not supported");
        }
        final var count = flat.length(table, 1);
        final var budget = new Budget();
        final var fields = new ArrayList<Declared>(count);
        for (var i = 0; i < count; i++) {
            fields.add(field(flat, flat.element(table, 1, i), "col" + i, budget, 1));
        }
        // Repeated top-level names are renamed as DuckDB renames them; columns are matched by position.
        final var names = Schema.deduplicate(fields.stream().map(declared -> declared.field().name()).toList());
        for (var i = 0; i < count; i++) {
            final var declared = fields.get(i);
            if (!names.get(i).equals(declared.field().name())) {
                fields.set(i, new Declared(declared.field().withName(names.get(i)), declared.code(), declared.width(),
                        declared.unit(), declared.signed(), declared.children(), declared.encoding()));
            }
        }
        return List.copyOf(fields);
    }

    /**
     * The {@code RecordBatch} table at {@code table}, with the checks that need no body: the
     * compression code and each field node.
     *
     * @param flat  the message's FlatBuffer
     * @param table the RecordBatch table's position
     * @return the parsed batch
     * @throws Malformed CORRUPT for a compression code other than 0 or 1, a node with a negative length or null
     *                   count or more nulls than values, or a read outside the message
     */
    public static Batch batch(final Flat flat, final long table) {
        final var length = flat.i64(table, 0, 0);
        final var count = flat.length(table, 1);
        final var nodes = new ArrayList<Node>(count);
        for (var i = 0; i < count; i++) {
            final var position = flat.struct(table, 1, i, 16);
            final var node = new Node(flat.i64(position), flat.i64(position + 8));
            if (node.length() < 0 || node.nulls() < 0 || node.nulls() > node.length()) {
                throw Malformed.corrupt("Invalid Arrow field node (length=" + node.length() + ", nullCount="
                        + node.nulls() + ")");
            }
            nodes.add(node);
        }
        final var total = flat.length(table, 2);
        final var slices = new ArrayList<Slice>(total);
        for (var i = 0; i < total; i++) {
            final var position = flat.struct(table, 2, i, 16);
            slices.add(new Slice(flat.i64(position), flat.i64(position + 8)));
        }
        final var compression = flat.offset(table, 3);
        // The code, LZ4_FRAME (0) by default. The method (field 1) is not read.
        final var codec = compression == 0 ? -1 : flat.u8(compression, 0, 0);
        if (codec > 1) {
            throw Malformed.corrupt("Unsupported Arrow compression code: " + codec);
        }
        return new Batch(length, nodes, slices, codec);
    }

    /**
     * The root {@code Footer} of {@code flat}: the schema, its dictionary blocks
     * (field 2) and its record batch blocks (field 3).
     *
     * @param flat the footer's FlatBuffer
     * @return the schema's fields and the dictionary and record batches' blocks
     * @throws Malformed as {@link #schema(Flat, long)}, and CORRUPT for a read outside the footer
     */
    public static Index footer(final Flat flat) {
        final var footer = flat.root();
        final var fields = schema(flat, flat.offset(footer, 1));
        return new Index(fields, blocks(flat, footer, 2), blocks(flat, footer, 3));
    }

    // The Block structs of the footer's vector at slot.
    private static List<Block> blocks(final Flat flat, final long footer, final int slot) {
        final var count = flat.length(footer, slot);
        final var blocks = new ArrayList<Block>(count);
        for (var i = 0; i < count; i++) {
            final var position = flat.struct(footer, slot, i, 24);
            blocks.add(new Block(flat.i64(position), flat.i32(position + 8), flat.i64(position + 16)));
        }
        return blocks;
    }

    /**
     * The {@code DictionaryBatch} table at {@code table}.
     *
     * @param flat  the message's FlatBuffer
     * @param table the DictionaryBatch table's position
     * @return its id, its values' RecordBatch table and whether it is a delta
     * @throws Malformed CORRUPT for a read outside the message
     */
    public static Dictionary dictionary(final Flat flat, final long table) {
        return new Dictionary(flat.i64(table, 0, 0), flat.offset(table, 1), flat.bool(table, 2, false));
    }

    /**
     * Checks that a stream message after the Schema, at byte {@code position}, is a RecordBatch or a
     * DictionaryBatch.
     *
     * @param message  the parsed message
     * @param position the message's position in the stream, for the failure
     * @throws Malformed CORRUPT for any other type
     */
    public static void record(final Message message, final long position) {
        if (message.type() != RECORD && message.type() != DICTIONARY) {
            throw Malformed.corrupt("Unexpected Arrow message type " + message.type() + " at byte " + position);
        }
    }

    // One Field table, its children parsed depth first.
    private static Declared field(final Flat flat, final long table, final String fallback, final Budget budget,
            final int depth) {
        if (depth > Limits.DEPTH) {
            throw Malformed.corrupt("Arrow schema nesting exceeds depth " + Limits.DEPTH);
        }
        if (++budget.fields > Limits.FIELDS) {
            throw Malformed.corrupt("Arrow schema declares more than " + Limits.FIELDS + " fields");
        }
        final var label = flat.string(table, 0);
        final var name = label == null ? fallback : label;
        final var nullable = flat.bool(table, 1, false);
        final var code = flat.u8(table, 2, 0);
        final var typed = flat.offset(table, 3);
        // Field 4 is the dictionary encoding: its id (0) and index type (1, an Int: its bitWidth 0 and is_signed 1).
        // Its values arrive in dictionary batches; its record batches hold the indices. A missing index type is a
        // signed int32, and a missing is_signed false, as Schema.fbs has them, so pyarrow's unsigned indices
        // read as unsigned.
        final var encoded = flat.offset(table, 4);
        final var index = encoded == 0 ? 0 : flat.offset(encoded, 1);
        final var bits = index == 0 ? 32 : flat.i32(index, 0, 32);
        if (encoded != 0 && bits != 8 && bits != 16 && bits != 32 && bits != 64) {
            throw Malformed.corrupt("Arrow column " + name + " has dictionary index width " + bits);
        }
        final var encoding = encoded == 0 ? null
                : new Declared.Encoding(flat.i64(encoded, 0, 0), bits, index == 0 || flat.bool(index, 1, false));
        final var parsed = type(flat, code, typed, name);
        final var count = flat.length(table, 5);
        final var children = new ArrayList<Declared>(count);
        for (var i = 0; i < count; i++) {
            children.add(field(flat, flat.element(table, 5, i), "child" + i, budget, depth + 1));
        }
        // The decoder indexes these children directly, so their shape is checked here.
        final var shaped = switch (parsed.type()) {
            case LIST -> children.size() == 1;
            case MAP -> children.size() == 1 && children.getFirst().children().size() == 2;
            default -> true;
        };
        if (!shaped) {
            throw Malformed.corrupt("Arrow " + parsed.type().label() + " field " + name + " has " + children.size()
                    + " children");
        }
        // A fixed_size_binary[16] of the arrow.uuid extension type is a UUID.
        final var uuid = code == Declared.FIXED_BINARY && parsed.width() == 16 && UUID.equals(extension(flat, table));
        // A timestamp with no zone is local, marked as Parquet marks one, so it is written back local.
        final var zoned = code != Declared.TIMESTAMP || typed != 0 && flat.string(typed, 1) != null;
        final var field = new Field(name, uuid ? DataType.UUID : parsed.type(), nullable,
                zoned ? null : Map.of(ParquetWriter.LOCAL, true), null,
                children.stream().map(Declared::field).toList(), parsed.precision(), parsed.scale(), null);
        return new Declared(field, code, parsed.width(), parsed.unit(), parsed.signed(), children, encoding);
    }

    // The core type of an Arrow type, widened where core has no exact form. A type table of 0 is absent: each type's
    // defaults apply.
    private static Parsed type(final Flat flat, final int code, final long table, final String name) {
        final var bare = table == 0;
        return switch (code) {
            case Declared.NULL -> Parsed.of(DataType.NULL);
            case Declared.INT -> {
                final var bits = bare ? 32 : flat.i32(table, 0, 32);
                final var signed = bare || flat.bool(table, 1, false);
                // An unsigned int widens to the next signed width, as parquet reads it; a uint64 to
                // DECIMAL(20,0), which holds every value.
                final var type = switch (bits) {
                    case 8 -> signed ? DataType.INT8 : DataType.INT16;
                    case 16 -> signed ? DataType.INT16 : DataType.INT32;
                    case 32 -> signed ? DataType.INT32 : DataType.INT64;
                    case 64 -> signed ? DataType.INT64 : DataType.DECIMAL;
                    default -> throw Malformed.corrupt("Arrow int bitWidth " + bits);
                };
                yield type == DataType.DECIMAL ? new Parsed(type, 20, 0, bits, -1, false)
                        : new Parsed(type, null, null, bits, -1, signed);
            }
            case Declared.FLOAT -> {
                final var precision = bare ? DOUBLE : flat.i16(table, 0, HALF);
                yield switch (precision) {
                    // A half float reads as FLOAT32.
                    case HALF -> Parsed.of(DataType.FLOAT32, 16);
                    case SINGLE -> Parsed.of(DataType.FLOAT32, 32);
                    case DOUBLE -> Parsed.of(DataType.FLOAT64, 64);
                    default -> throw Malformed.corrupt("Arrow float precision " + precision);
                };
            }
            case Declared.UTF8, Declared.LARGE_UTF8 -> Parsed.of(DataType.STRING);
            case Declared.BINARY, Declared.LARGE_BINARY -> Parsed.of(DataType.BINARY);
            case Declared.FIXED_BINARY -> {
                final var width = bare ? 0 : flat.i32(table, 0, 0);
                if (width < 0) {
                    throw Malformed.corrupt("Arrow fixed-size binary byteWidth " + width);
                }
                yield Parsed.of(DataType.BINARY, width);
            }
            case Declared.BOOL -> Parsed.of(DataType.BOOLEAN);
            case Declared.DATE -> {
                // The unit is kept so the decoder reads 4- or 8-byte values by the declaration. A missing unit is -1
                // here rather than the schema's MILLISECOND: some writers omit DAY, and the
                // decoder tells the two apart by the values' width.
                final var unit = bare ? -1 : flat.i16(table, 0, -1);
                yield Parsed.timed(DataType.DATE, 0, unit < 0 ? -1 : unit);
            }
            case Declared.TIME -> {
                // The unit, MILLISECOND by default, and a width that must be the unit's: 32 bits for SECOND and
                // MILLISECOND, 64 for MICROSECOND and NANOSECOND.
                final var unit = bare ? Declared.MILLISECOND : flat.i16(table, 0, Declared.MILLISECOND);
                final var bits = bare ? 32 : flat.i32(table, 1, 32);
                if (bits != (unit <= Declared.MILLISECOND ? 32 : 64)) {
                    throw Malformed.corrupt("Arrow time unit " + unit + " with bitWidth " + bits);
                }
                yield Parsed.timed(DataType.TIME, bits, unit);
            }
            case Declared.TIMESTAMP -> {
                // The unit, SECOND by default. The value is the UTC instant whatever the timezone (field 1); a
                // timestamp with none is marked local where its field is made.
                final var unit = bare ? Declared.SECOND : flat.i16(table, 0, Declared.SECOND);
                yield new Parsed(DataType.TIMESTAMP, null, null, 0, unit, false);
            }
            case Declared.INTERVAL -> {
                // Only MONTH_DAY_NANO holds months, days and micros apart, as an interval does. YEAR_MONTH (0) by
                // default.
                final var unit = bare ? 0 : flat.i16(table, 0, 0);
                if (unit != Declared.MONTH_DAY_NANO) {
                    throw unsupported("Arrow interval unit " + unit + " is not supported; MONTH_DAY_NANO is");
                }
                yield Parsed.of(DataType.INTERVAL);
            }
            case Declared.DECIMAL -> {
                final var meta = Malformed.unwrap(Conversions.checked(bare ? NARROW : flat.i32(table, 0, NARROW),
                        bare ? 0 : flat.i32(table, 1, 0)));
                // The bit width, 128 by default. Arrow allows only 32, 64, 128 and 256 bits, so any other is
                // CORRUPT.
                final var bits = bare ? 128 : flat.i32(table, 2, 128);
                if (bits != 32 && bits != 64 && bits != 128 && bits != 256) {
                    throw Malformed.corrupt("Arrow decimal field " + name + " bitWidth " + bits);
                }
                yield new Parsed(DataType.DECIMAL, meta.precision(), meta.scale(), bits, -1, false);
            }
            case Declared.LIST, Declared.LARGE_LIST -> Parsed.of(DataType.LIST);
            case Declared.FIXED_LIST -> {
                final var size = bare ? 0 : flat.i32(table, 0, 0);
                if (size < 0) {
                    throw Malformed.corrupt("Arrow fixed-size list listSize " + size);
                }
                yield Parsed.of(DataType.LIST, size);
            }
            case Declared.STRUCT -> Parsed.of(DataType.STRUCT);
            case Declared.MAP -> Parsed.of(DataType.MAP);
            default -> {
                // 1 to 26 name real Arrow types core cannot hold; anything else (0 is NONE) is not a type at all.
                if (code < 1 || code > 26) {
                    throw Malformed.corrupt("Invalid Arrow type code " + code);
                }
                throw unsupported("Arrow type code " + code + " unsupported");
            }
        };
    }

    private static Malformed unsupported(final String message) {
        return new Malformed(new ErrorDetails(Kind.UNSUPPORTED, message));
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Parse
    // ---------------------------------------------------------------------------------------------------------------

    /**
     * A parsed {@code Message}.
     *
     * @param type   the {@code MessageHeader} code, such as {@link #SCHEMA}
     * @param header the position of the header table, or 0 when absent
     * @param body   the length of the body that follows the message
     */
    public record Message(int type, long header, long body) {
    }

    /**
     * A {@code FieldNode}: one field's length and null count in a record batch.
     *
     * @param length the number of values in the field
     * @param nulls  the number of them that are null
     */
    public record Node(long length, long nulls) {
    }

    /**
     * A {@code Buffer}, a range of a record batch's body.
     *
     * @param offset where the buffer starts in the body
     * @param length the buffer's length in bytes
     */
    public record Slice(long offset, long length) {
    }

    /**
     * A footer {@code Block}, one record batch of the file.
     *
     * @param offset   where the batch's framed message starts in the file
     * @param metadata the length of the framed message: its prefix and padded metadata
     * @param body     the length of the body that follows it
     */
    public record Block(long offset, int metadata, long body) {
    }

    /**
     * A parsed {@code RecordBatch}.
     *
     * @param length the number of rows
     * @param nodes  the field nodes, depth first
     * @param slices the body buffers, depth first
     * @param codec  the {@code BodyCompression} code (0 for LZ4_FRAME, 1 for ZSTD), or -1 when uncompressed
     */
    public record Batch(long length, List<Node> nodes, List<Slice> slices, int codec) {

        /**
         * Copies the lists.
         *
         * @param length the number of rows
         * @param nodes  the field nodes, copied
         * @param slices the body buffers, copied
         * @param codec  the compression code, or -1
         */
        public Batch {
            nodes = List.copyOf(nodes);
            slices = List.copyOf(slices);
        }
    }

    /**
     * A parsed file {@code Footer}.
     *
     * @param fields       the schema's fields
     * @param dictionaries the dictionary batches' blocks, in order
     * @param blocks       the record batches' blocks, in order
     */
    public record Index(List<Declared> fields, List<Block> dictionaries, List<Block> blocks) {

        /**
         * Copies the lists.
         *
         * @param fields       the schema's fields, copied
         * @param dictionaries the dictionary blocks, copied
         * @param blocks       the blocks, copied
         */
        public Index {
            fields = List.copyOf(fields);
            dictionaries = List.copyOf(dictionaries);
            blocks = List.copyOf(blocks);
        }
    }

    /**
     * A parsed {@code DictionaryBatch}.
     *
     * @param id    the dictionary's id
     * @param data  the position of the RecordBatch table holding the dictionary's values
     * @param delta whether the values add to the dictionary's earlier ones rather than replace them
     */
    public record Dictionary(long id, long data, boolean delta) {
    }

    // A type's union code and the tail of its table.
    private record Typed(int code, int tail) {
    }

    // A parsed type, before its field is named and given children.
    private record Parsed(DataType type, Integer precision, Integer scale, int width, int unit, boolean signed) {

        static Parsed of(final DataType type) {
            return new Parsed(type, null, null, 0, -1, false);
        }

        static Parsed of(final DataType type, final int width) {
            return new Parsed(type, null, null, width, -1, false);
        }

        static Parsed timed(final DataType type, final int width, final int unit) {
            return new Parsed(type, null, null, width, unit, false);
        }
    }

    // The fields counted across one schema parse.
    private static final class Budget {
        private int fields = 0;
    }
}
