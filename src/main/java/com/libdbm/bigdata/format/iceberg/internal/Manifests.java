package com.libdbm.bigdata.format.iceberg.internal;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.avro.AvroReader;
import com.libdbm.bigdata.format.avro.AvroWriter;
import com.libdbm.bigdata.format.iceberg.internal.Plan.DataFile;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Entry;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Manifest;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Summary;
import com.libdbm.bigdata.format.parquet.internal.schema.Converter;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Iceberg manifest lists and manifests through {@code format.avro}: the canonical schemas, field ids included, the
 * schemas and records the writer and the mutations write, and the reader's record reads. Records are read one at a time
 * through {@link AvroReader#records} and brought to {@link Plan}'s records in core's forms; versions 1, 2 and 3 are
 * read. A record of the wrong shape is CORRUPT.
 */
public final class Manifests {

    /**
     * The manifest-list schema, captured from pyiceberg-written manifests.
     */
    public static final String LIST = "{\"type\":\"record\",\"fields\":[{\"name\":\"manifest_path\",\"field-id\":500,"
            + "\"type\":\"string\",\"doc\":\"Location URI with FS scheme\"},{\"name\":\"manifest_length\","
            + "\"field-id\":501,\"type\":\"long\"},{\"name\":\"partition_spec_id\",\"field-id\":502,\"type\":\"int\"},"
            + "{\"name\":\"content\",\"field-id\":517,\"type\":\"int\"},{\"name\":\"sequence_number\","
            + "\"field-id\":515,\"type\":\"long\"},{\"name\":\"min_sequence_number\",\"field-id\":516,"
            + "\"type\":\"long\"},{\"name\":\"added_snapshot_id\",\"field-id\":503,\"type\":\"long\"},"
            + "{\"name\":\"added_files_count\",\"field-id\":504,\"type\":\"int\"},{\"name\":\"existing_files_count\","
            + "\"field-id\":505,\"type\":\"int\"},{\"name\":\"deleted_files_count\",\"field-id\":506,"
            + "\"type\":\"int\"},{\"name\":\"added_rows_count\",\"field-id\":512,\"type\":\"long\"},"
            + "{\"name\":\"existing_rows_count\",\"field-id\":513,\"type\":\"long\"},{\"name\":\"deleted_rows_count\","
            + "\"field-id\":514,\"type\":\"long\"},{\"name\":\"partitions\",\"field-id\":507,\"type\":[\"null\","
            + "{\"type\":\"array\",\"element-id\":508,\"items\":{\"type\":\"record\",\"fields\":[{\"name\":"
            + "\"contains_null\",\"field-id\":509,\"type\":\"boolean\"},{\"name\":\"contains_nan\",\"field-id\":518,"
            + "\"type\":[\"null\",\"boolean\"],\"default\":null},{\"name\":\"lower_bound\",\"field-id\":510,"
            + "\"type\":[\"null\",\"bytes\"],\"default\":null},{\"name\":\"upper_bound\",\"field-id\":511,"
            + "\"type\":[\"null\",\"bytes\"],\"default\":null}],\"name\":\"r508\"}}],\"default\":null},"
            + "{\"name\":\"key_metadata\",\"field-id\":519,\"type\":[\"null\",\"bytes\"],\"default\":null}],"
            + "\"name\":\"manifest_file\"}";

    /**
     * The manifest-entry schema of an unpartitioned spec, captured from pyiceberg-written manifests.
     */
    public static final String ENTRY = "{\"type\":\"record\",\"fields\":[{\"name\":\"status\",\"field-id\":0,"
            + "\"type\":\"int\"},{\"name\":\"snapshot_id\",\"field-id\":1,\"type\":[\"null\",\"long\"],"
            + "\"default\":null},{\"name\":\"sequence_number\",\"field-id\":3,\"type\":[\"null\",\"long\"],"
            + "\"default\":null},{\"name\":\"file_sequence_number\",\"field-id\":4,\"type\":[\"null\",\"long\"],"
            + "\"default\":null},{\"name\":\"data_file\",\"field-id\":2,\"type\":{\"type\":\"record\",\"fields\":["
            + "{\"name\":\"content\",\"field-id\":134,\"type\":\"int\",\"doc\":\"File format name: avro, orc, or "
            + "parquet\"},{\"name\":\"file_path\",\"field-id\":100,\"type\":\"string\",\"doc\":\"Location URI with FS "
            + "scheme\"},{\"name\":\"file_format\",\"field-id\":101,\"type\":\"string\",\"doc\":\"File format name: "
            + "avro, orc, or parquet\"},{\"name\":\"partition\",\"field-id\":102,\"type\":{\"type\":\"record\","
            + "\"fields\":[],\"name\":\"r102\"},\"doc\":\"Partition data tuple, schema based on the partition spec\"},"
            + "{\"name\":\"record_count\",\"field-id\":103,\"type\":\"long\",\"doc\":\"Number of records in the "
            + "file\"},{\"name\":\"file_size_in_bytes\",\"field-id\":104,\"type\":\"long\",\"doc\":\"Total file size "
            + "in bytes\"}," + counts("column_sizes", 108, 117, "long", "Map of column id to total size on disk")
            + "," + counts("value_counts", 109, 119, "long", "Map of column id to total count, including null and NaN")
            + "," + counts("null_value_counts", 110, 121, "long", "Map of column id to null value count")
            + "," + counts("nan_value_counts", 137, 138, "long",
            "Map of column id to number of NaN values in the column")
            + "," + counts("lower_bounds", 125, 126, "bytes", "Map of column id to lower bound")
            + "," + counts("upper_bounds", 128, 129, "bytes", "Map of column id to upper bound")
            + ",{\"name\":\"key_metadata\",\"field-id\":131,\"type\":[\"null\",\"bytes\"],\"default\":null,"
            + "\"doc\":\"Encryption key metadata blob\"},{\"name\":\"split_offsets\",\"field-id\":132,\"type\":["
            + "\"null\",{\"type\":\"array\",\"element-id\":133,\"items\":\"long\"}],\"default\":null,\"doc\":"
            + "\"Splittable offsets\"},{\"name\":\"equality_ids\",\"field-id\":135,\"type\":[\"null\",{\"type\":"
            + "\"array\",\"element-id\":136,\"items\":\"long\"}],\"default\":null,\"doc\":\"Field ids used to "
            + "determine row equality in equality delete files.\"},{\"name\":\"sort_order_id\",\"field-id\":140,"
            + "\"type\":[\"null\",\"int\"],\"default\":null,\"doc\":\"ID representing sort order for this file\"}],"
            + "\"name\":\"r2\"}}],\"name\":\"manifest_entry\"}";

    private Manifests() {
    }

    /**
     * One map-as-array field of the entry schema, its key id {@code key} and value id {@code key + 1}.
     */
    private static String counts(final String name, final int id, final int key, final String type,
                                 final String doc) {
        return "{\"name\":\"" + name + "\",\"field-id\":" + id + ",\"type\":[\"null\",{\"type\":\"array\",\"items\":"
                + "{\"type\":\"record\",\"name\":\"k" + key + "_v" + (key + 1) + "\",\"fields\":[{\"name\":\"key\","
                + "\"type\":\"int\",\"field-id\":" + key + "},{\"name\":\"value\",\"type\":\"" + type
                + "\",\"field-id\":" + (key + 1) + "}]},\"logicalType\":\"map\"}],\"default\":null,\"doc\":\"" + doc
                + "\"}";
    }

    // --- schemas -------------------------------------------------------------------------------------------------

    /**
     * The manifest-entry schema of a manifest of {@code spec}: {@link #ENTRY} with its {@code partition} record
     * holding {@code spec}'s fields ({@link Specs#fields}), and, for a manifest of
     * position deletes, the optional {@code referenced_data_file} (field id 143).
     *
     * @param spec       the spec's fields, empty for an unpartitioned spec
     * @param referenced whether to add {@code referenced_data_file}
     * @return the schema JSON
     */
    public static String schema(final List<Specs.Partition> spec, final boolean referenced) {
        if (spec.isEmpty() && !referenced) {
            return ENTRY;
        }
        @SuppressWarnings("unchecked") final var root = (Map<String, Object>) Malformed.unwrap(JSON.parse(ENTRY, true));
        final var file = record(field(root, "data_file").get("type"));
        record(field(file, "partition").get("type")).put("fields", Specs.fields(spec));
        if (referenced) {
            final var reference = new LinkedHashMap<String, Object>();
            reference.put("name", "referenced_data_file");
            reference.put("field-id", 143L);
            reference.put("type", List.of("null", "string"));
            reference.put("default", null);
            fields(file).add(reference);
        }
        return JSON.write(root);
    }

    @SuppressWarnings("unchecked")
    private static List<Object> fields(final Map<String, Object> record) {
        return (List<Object>) record.get("fields");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> field(final Map<String, Object> record, final String name) {
        return fields(record).stream().map(field -> (Map<String, Object>) field)
                .filter(field -> name.equals(field.get("name"))).findFirst().orElseThrow();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> record(final Object type) {
        return (Map<String, Object>) type;
    }

    // --- reading -------------------------------------------------------------------------------------------------

    /**
     * The records of the manifest list at {@code location}, one at a time. The stream holds the open file until it
     * ends or is closed: close it.
     *
     * @param storage  where the list is
     * @param location the manifest list
     * @param options  the Avro read caps
     * @return the records; reading one throws {@link Malformed} with the Avro reader's failure, or CORRUPT for a
     * record of the wrong shape
     */
    public static Stream<Manifest> list(final Storage storage, final Location location, final AvroOptions options) {
        return new AvroReader(options).records(storage, location).map(Malformed::unwrap)
                .map(record -> manifest(new Fields(record, "Iceberg manifest list " + location)));
    }

    /**
     * The manifests a version 1 snapshot lists inline in its {@code manifests} array, for a snapshot with no
     * {@code manifest-list}: each of spec 0, data content and sequence number 0. Only the path is
     * known.
     *
     * @param snapshot the snapshot
     * @param table    the table, for the message
     * @return the manifests, in order
     * @throws Malformed CORRUPT when {@code manifests} is not a list of strings
     */
    public static List<Manifest> inline(final Map<String, Object> snapshot, final String table) {
        final var value = snapshot.get("manifests");
        if (value == null) {
            return List.of();
        }
        if (!(value instanceof List<?> paths)) {
            throw Metadata.malformed("manifests", table);
        }
        final var manifests = new ArrayList<Manifest>(paths.size());
        for (final var path : paths) {
            if (!(path instanceof String text)) {
                throw Metadata.malformed("manifests", table);
            }
            manifests.add(new Manifest(text, 0, 0, Plan.DATA, 0, 0, 0, null, null, null, null, null, null, null,
                    null, null));
        }
        return manifests;
    }

    /**
     * The entries of the manifest at {@code location}, one at a time, each with explicit sequence numbers: the
     * data sequence number is an entry's {@code sequence_number}, else its {@code file_sequence_number}, else the
     * manifest's ({@code inherited}); the file sequence number is the entry's own, else that data sequence number. The
     * stream holds the open file until it ends or is closed: close it.
     *
     * @param storage   where the manifest is
     * @param location  the manifest
     * @param options   the Avro read caps
     * @param inherited the sequence number of the manifest-list record that lists it (0 for version 1)
     * @return the entries; reading one throws {@link Malformed} with the Avro reader's failure, or CORRUPT for a
     * record of the wrong shape
     */
    public static Stream<Entry> entries(final Storage storage, final Location location, final AvroOptions options,
                                        final long inherited) {
        return decoded(storage, location, options, inherited).map(Decoded::entry);
    }

    /**
     * The records of the manifest at {@code location}, one at a time, each as decoded and as its entry: what a
     * rewrite that keeps each record's fields reads. The stream holds the open file until it ends or is closed: close
     * it.
     *
     * @param storage   where the manifest is
     * @param location  the manifest
     * @param options   the Avro read caps
     * @param inherited the sequence number of the manifest-list record that lists it (0 for version 1)
     * @return the records; reading one throws as {@link #entries} does
     */
    public static Stream<Decoded> decoded(final Storage storage, final Location location, final AvroOptions options,
                                          final long inherited) {
        return new AvroReader(options).records(storage, location).map(Malformed::unwrap).map(record -> new Decoded(
                record, entry(new Fields(record, "Iceberg manifest " + location), inherited)));
    }

    /**
     * The records of the manifest list of the current snapshot of {@code previous}, read whole for an append to
     * carry forward unchanged. Metadata with no snapshot has none. A present
     * snapshot whose manifest list is missing is corrupt: carrying nothing forward would build an append-only
     * snapshot that silently drops every prior data file.
     *
     * @param storage  where the table is
     * @param root     the table's root
     * @param previous the metadata the commit builds on
     * @param options  the Avro read caps
     * @param external whether paths may leave the root
     * @return the records, in order
     * @throws Malformed CORRUPT for a missing manifest list, or as {@link Metadata#snapshot},
     *                   {@link Paths#confined} and {@link #list} fail
     */
    public static List<Manifest> prior(final Storage storage, final Location root, final Map<String, Object> previous,
                                       final AvroOptions options, final boolean external) {
        final var table = root.toString();
        final var found = Metadata.snapshot(previous, table);
        if (found.isEmpty()) {
            return List.of();
        }
        final var snapshot = found.get();
        if (!(snapshot.get("manifest-list") instanceof String recorded)) {
            throw Metadata.malformed("manifest-list", table);
        }
        final var path = Paths.confined(storage, root, recorded, external);
        if (Malformed.unwrap(storage.stat(path)).isEmpty()) {
            throw Malformed.corrupt("Iceberg snapshot " + snapshot.get("snapshot-id") + " references manifest list "
                    + recorded + " but that file is missing (corrupt metadata) in " + table);
        }
        try (var records = list(storage, path, options)) {
            return records.toList();
        }
    }

    private static Manifest manifest(final Fields record) {
        // Version 1 names the file counts added_data_files_count and so on, under the same field ids.
        final var added = record.has("added_files_count") ? "added_files_count" : "added_data_files_count";
        final var existing = record.has("existing_files_count") ? "existing_files_count"
                : "existing_data_files_count";
        final var deleted = record.has("deleted_files_count") ? "deleted_files_count" : "deleted_data_files_count";
        final var sequence = record.whole("sequence_number", 0L);
        final List<Summary> partitions;
        if (record.value("partitions") == null) {
            partitions = null;
        } else {
            partitions = new ArrayList<>();
            for (final var item : record.list("partitions")) {
                final var summary = record.nested(item, "partitions");
                partitions.add(new Summary(summary.flag("contains_null"),
                        summary.optional("contains_nan", Boolean.class), summary.bytes("lower_bound"),
                        summary.bytes("upper_bound")));
            }
        }
        return new Manifest(record.text("manifest_path"), record.whole("manifest_length", null),
                record.id("partition_spec_id", 0), record.id("content", Plan.DATA), sequence,
                record.whole("min_sequence_number", sequence), record.whole("added_snapshot_id", null),
                record.count(added), record.count(existing), record.count(deleted), record.number("added_rows_count"),
                record.number("existing_rows_count"), record.number("deleted_rows_count"), partitions,
                record.bytes("key_metadata"), record.number("first_row_id"));
    }

    private static Entry entry(final Fields record, final long inherited) {
        final var file = record.nested(record.value("data_file"), "data_file");
        final var recorded = record.number("sequence_number");
        final var files = record.number("file_sequence_number");
        final long sequence;
        if (recorded != null) {
            sequence = recorded;
        } else {
            sequence = files != null ? files : inherited;
        }
        final var equality = file.value("equality_ids") == null ? null
                : file.list("equality_ids").stream().map(id -> file.narrow(id, "equality_ids")).toList();
        final var splits = file.value("split_offsets") == null ? null
                : file.list("split_offsets").stream().map(offset -> file.widen(offset, "split_offsets")).toList();
        final var data = new DataFile(file.id("content", Plan.DATA), file.text("file_path"), file.text("file_format"),
                file.partition(), file.whole("record_count", null), file.whole("file_size_in_bytes", null),
                file.longs("column_sizes"), file.longs("value_counts"), file.longs("null_value_counts"),
                file.longs("nan_value_counts"), file.bounds("lower_bounds"), file.bounds("upper_bounds"),
                file.bytes("key_metadata"), splits, equality, file.count("sort_order_id"),
                file.optional("referenced_data_file", String.class), file.number("first_row_id"),
                file.number("content_offset"), file.number("content_size_in_bytes"));
        return new Entry(record.id("status", null), record.number("snapshot_id"), sequence,
                files != null ? files : sequence, data);
    }

    /**
     * The manifest-list record of a manifest one commit adds, all of whose entries are ADDED data files.
     * The spec id is the one its partition records were written under, which readers
     * look up to project {@code data_file.partition} by that spec's field ids.
     *
     * @param path       the manifest's absolute reference
     * @param length     its length in bytes
     * @param snapshot   the committing snapshot's id
     * @param sequence   the committing snapshot's sequence number
     * @param rows       the rows of its files
     * @param files      the count of its files
     * @param spec       the id of the spec its entries were written under
     * @param partitions one summary per partition field, or null for an unpartitioned spec
     * @return the record
     */
    public static Manifest added(final String path, final long length, final long snapshot, final long sequence,
                                 final long rows, final int files, final int spec, final List<Summary> partitions) {
        return new Manifest(path, length, spec, Plan.DATA, sequence, sequence, snapshot, files, 0, 0, rows, 0L, 0L,
                partitions, null, null);
    }

    /**
     * Writes the manifest list of {@code manifests} at {@code location}, whole, under {@link #LIST}.
     *
     * @param storage   where it goes
     * @param location  the manifest list
     * @param options   the Avro codec and block size
     * @param manifests the records, in order
     * @throws Malformed the writer's failure (INVALID for a record {@link #LIST} cannot hold, such as a version 1
     *                   record without counts) or the storage's
     */
    public static void write(final Storage storage, final Location location, final AvroOptions options,
                             final List<Manifest> manifests) {
        final var records = new ArrayList<Map<String, Object>>(manifests.size());
        for (final var manifest : manifests) {
            final var record = new LinkedHashMap<String, Object>();
            record.put("manifest_path", manifest.path());
            record.put("manifest_length", manifest.length());
            record.put("partition_spec_id", manifest.spec());
            record.put("content", manifest.content());
            record.put("sequence_number", manifest.sequence());
            record.put("min_sequence_number", manifest.minimum());
            record.put("added_snapshot_id", manifest.snapshot());
            record.put("added_files_count", manifest.added());
            record.put("existing_files_count", manifest.existing());
            record.put("deleted_files_count", manifest.deleted());
            record.put("added_rows_count", manifest.rows());
            record.put("existing_rows_count", manifest.kept());
            record.put("deleted_rows_count", manifest.removed());
            record.put("partitions", manifest.partitions() == null ? null
                    : manifest.partitions().stream().map(Manifests::summary).toList());
            record.put("key_metadata", manifest.key());
            records.add(record);
        }
        Malformed.unwrap(new AvroWriter(options).write(storage, location, LIST, records));
    }

    // --- writing -------------------------------------------------------------------------------------------------

    private static Map<String, Object> summary(final Summary summary) {
        final var record = new LinkedHashMap<String, Object>();
        record.put("contains_null", summary.nulls());
        record.put("contains_nan", summary.nans());
        record.put("lower_bound", summary.lower());
        record.put("upper_bound", summary.upper());
        return record;
    }

    /**
     * Writes the manifest of {@code entries}, all under {@code spec}, at {@code location}, whole, under
     * {@link #schema}. Partition values are in core's forms; a FLOAT32 value (a core {@code Double}) is written as
     * the Avro {@code float} it is, and a {@code uuid} field's text as its 16 bytes (INVALID for text that is not a
     * UUID).
     *
     * @param storage    where it goes
     * @param location   the manifest
     * @param options    the Avro codec and block size
     * @param spec       the fields of the spec the entries were written under
     * @param referenced whether the schema carries {@code referenced_data_file} (a manifest of position deletes)
     * @param entries    the entries, in order
     * @throws Malformed the writer's failure (INVALID for a value the schema cannot hold) or the storage's
     */
    public static void write(final Storage storage, final Location location, final AvroOptions options,
                             final List<Specs.Partition> spec, final boolean referenced, final List<Entry> entries) {
        final var records = new ArrayList<Map<String, Object>>(entries.size());
        for (final var entry : entries) {
            final var record = new LinkedHashMap<String, Object>();
            record.put("status", entry.status());
            record.put("snapshot_id", entry.snapshot());
            record.put("sequence_number", entry.sequence());
            record.put("file_sequence_number", entry.files());
            record.put("data_file", file(entry.file(), spec));
            records.add(record);
        }
        Malformed.unwrap(new AvroWriter(options).write(storage, location, schema(spec, referenced), records));
    }

    private static Map<String, Object> file(final DataFile file, final List<Specs.Partition> spec) {
        final var partition = new LinkedHashMap<String, Object>();
        for (final var field : spec) {
            final var value = file.partition().get(field.name());
            if (field.uuid() && value instanceof String text) {
                // The Iceberg spec's form of a uuid partition value, its 16 bytes.
                final var bytes = Converter.uuid(text);
                if (bytes == null) {
                    throw new Malformed(new ErrorDetails(Kind.INVALID, "Iceberg uuid partition " + field.name()
                            + " holds \"" + text + "\", which is not a UUID"));
                }
                partition.put(field.name(), bytes);
                continue;
            }
            partition.put(field.name(), field.type() == DataType.FLOAT32 && value instanceof Double number
                    ? (Object) number.floatValue() : value);
        }
        final var record = new LinkedHashMap<String, Object>();
        record.put("content", file.content());
        record.put("file_path", file.path());
        record.put("file_format", file.format());
        record.put("partition", partition);
        record.put("record_count", file.records());
        record.put("file_size_in_bytes", file.size());
        record.put("column_sizes", pairs(file.sizes()));
        record.put("value_counts", pairs(file.values()));
        record.put("null_value_counts", pairs(file.nulls()));
        record.put("nan_value_counts", pairs(file.nans()));
        record.put("lower_bounds", pairs(file.lower()));
        record.put("upper_bounds", pairs(file.upper()));
        record.put("key_metadata", file.key());
        record.put("split_offsets", file.splits());
        record.put("equality_ids", file.equality() == null ? null
                : file.equality().stream().map(Integer::longValue).toList());
        record.put("sort_order_id", file.order());
        record.put("referenced_data_file", file.referenced());
        return record;
    }

    private static List<Map<String, Object>> pairs(final Map<Integer, ?> map) {
        if (map == null) {
            return null;
        }
        final var pairs = new ArrayList<Map<String, Object>>(map.size());
        map.forEach((key, value) -> {
            final var pair = new LinkedHashMap<String, Object>();
            pair.put("key", key);
            pair.put("value", value);
            pairs.add(pair);
        });
        return pairs;
    }

    /**
     * A manifest's record as the Avro reader decoded it, and its entry.
     *
     * @param record the record, in the decoder's forms
     * @param entry  its entry, as {@link #entries} reads it
     */
    public record Decoded(Map<String, Object> record, Entry entry) {
    }

    /**
     * One decoded Avro record and the file it came from, its fields read with their types checked.
     */
    private record Fields(Map<String, Object> record, String where) {

        boolean has(final String name) {
            return record.containsKey(name);
        }

        Object value(final String name) {
            return record.get(name);
        }

        Malformed wrong(final String name) {
            return Malformed.corrupt(where + " has a malformed record (field \"" + name + "\")");
        }

        Fields nested(final Object value, final String name) {
            if (!(value instanceof Map<?, ?> map)) {
                throw wrong(name);
            }
            @SuppressWarnings("unchecked") final var cast = (Map<String, Object>) map;
            return new Fields(cast, where);
        }

        String text(final String name) {
            if (!(record.get(name) instanceof String text)) {
                throw wrong(name);
            }
            return text;
        }

        <T> T optional(final String name, final Class<T> type) {
            final var value = record.get(name);
            if (value == null || type.isInstance(value)) {
                return type.cast(value);
            }
            throw wrong(name);
        }

        boolean flag(final String name) {
            if (!(record.get(name) instanceof Boolean flag)) {
                throw wrong(name);
            }
            return flag;
        }

        byte[] bytes(final String name) {
            final var value = record.get(name);
            if (value == null || value instanceof byte[]) {
                return (byte[]) value;
            }
            throw wrong(name);
        }

        List<?> list(final String name) {
            if (!(record.get(name) instanceof List<?> list)) {
                throw wrong(name);
            }
            return list;
        }

        /**
         * An integer field as a long, {@code absent} when missing (null: required).
         */
        long whole(final String name, final Long absent) {
            final var value = number(name);
            if (value == null) {
                if (absent == null) {
                    throw wrong(name);
                }
                return absent;
            }
            return value;
        }

        /**
         * An optional integer field as a long, or null.
         */
        Long number(final String name) {
            final var value = record.get(name);
            return value == null ? null : widen(value, name);
        }

        /**
         * An integer field as a 32-bit int, {@code absent} when missing (null: required).
         */
        int id(final String name, final Integer absent) {
            final var value = count(name);
            if (value == null) {
                if (absent == null) {
                    throw wrong(name);
                }
                return absent;
            }
            return value;
        }

        /**
         * An optional 32-bit integer field, or null.
         */
        Integer count(final String name) {
            final var value = record.get(name);
            return value == null ? null : narrow(value, name);
        }

        long widen(final Object value, final String name) {
            if (value instanceof Integer || value instanceof Long) {
                return ((Number) value).longValue();
            }
            throw wrong(name);
        }

        int narrow(final Object value, final String name) {
            final var number = widen(value, name);
            if (number != (int) number) {
                throw wrong(name);
            }
            return (int) number;
        }

        Map<Integer, Long> longs(final String name) {
            if (record.get(name) == null) {
                return null;
            }
            final var map = new LinkedHashMap<Integer, Long>();
            for (final var item : list(name)) {
                final var pair = nested(item, name);
                map.put(pair.id("key", null), pair.whole("value", null));
            }
            return map;
        }

        Map<Integer, byte[]> bounds(final String name) {
            if (record.get(name) == null) {
                return null;
            }
            final var map = new LinkedHashMap<Integer, byte[]>();
            for (final var item : list(name)) {
                final var pair = nested(item, name);
                final var bytes = pair.bytes("value");
                if (bytes == null) {
                    throw wrong(name);
                }
                map.put(pair.id("key", null), bytes);
            }
            return map;
        }

        /**
         * The partition record, an {@code int} as a {@code Long} and a {@code float} as a {@code Double}.
         */
        Map<String, Object> partition() {
            final var values = new LinkedHashMap<String, Object>();
            nested(record.get("partition"), "partition").record().forEach((key, value) -> values.put(key,
                    switch (value) {
                        case Integer number -> number.longValue();
                        case Float number -> number.doubleValue();
                        case null, default -> value;
                    }));
            return values;
        }
    }
}
