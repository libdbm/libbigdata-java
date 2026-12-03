package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.iceberg.internal.Manifests;
import com.libdbm.bigdata.format.iceberg.internal.Plan;
import com.libdbm.bigdata.format.iceberg.internal.Plan.DataFile;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Entry;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Manifest;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Summary;
import com.libdbm.bigdata.format.iceberg.internal.Specs;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;

/**
 * Builds Iceberg tables by hand, for the reader's tests, without the writer: Parquet data files carrying field
 * ids, manifests and a manifest list through {@link Manifests}, and a version 2 metadata file of one snapshot.
 */
final class Handmade {

    private static final AvroOptions AVRO = AvroOptions.defaults();

    private final Storage storage;
    private final Location root;

    Handmade(final Storage storage, final Location root) {
        this.storage = storage;
        this.root = root;
    }

    /**
     * A column of {@code values}, named {@code name}, carrying field id {@code id} (or none when null).
     */
    static Field field(final String name, final DataType type, final Integer id) {
        return Field.of(name, type).withId(id);
    }

    /**
     * A table of {@code fields}, its columns from {@code values} (one list per field).
     */
    static Table table(final List<Field> fields, final List<List<?>> values) {
        final var columns = new ArrayList<Column>();
        for (var i = 0; i < fields.size(); i++) {
            columns.add(ok(Columns.values(fields.get(i).name(), fields.get(i).type(), values.get(i))));
        }
        return ok(Table.of("t", columns, new Schema(fields)));
    }

    /**
     * A Parquet data file of {@code records} rows at {@code location}, no statistics.
     */
    static DataFile file(final Location location, final long records) {
        return file(Plan.DATA, location, records, Map.of(), "PARQUET", null);
    }

    /**
     * A file of {@code content} at {@code location}, of the given partition, format and equality ids.
     */
    static DataFile file(final int content, final Location location, final long records,
            final Map<String, Object> partition, final String format, final List<Integer> equality) {
        return new DataFile(content, location.toString(), format, partition, records, 100, null, null, null, null,
                null, null, null, null, equality, null, null, null, null, null);
    }

    /**
     * An ADDED entry of {@code file} at sequence number 1.
     */
    static Entry added(final DataFile file) {
        return new Entry(Plan.ADDED, 1L, 1L, 1L, file);
    }

    /**
     * A manifest-list record for the manifest at {@code location}.
     */
    static Manifest listed(final Location location, final int content, final int spec,
            final List<Summary> partitions) {
        return new Manifest(location.toString(), 100, spec, content, 1, 1, 1, 1, 0, 0, 1L, 0L, 0L, partitions, null,
                null);
    }

    Location at(final String path) {
        return ok(root.child(path));
    }

    /**
     * {@code table} written as the Parquet data file {@code data/<name>}.
     */
    Location data(final String name, final Table table) {
        return data(name, table, ParquetOptions.defaults());
    }

    /**
     * {@code table} written as the Parquet data file {@code data/<name>} with {@code options}.
     */
    Location data(final String name, final Table table, final ParquetOptions options) {
        final var location = at("data/" + name);
        ok(new ParquetWriter(options).write(storage, location, table));
        return location;
    }

    /**
     * The manifest {@code metadata/<name>} of {@code entries}, under {@code spec}.
     */
    Location manifest(final String name, final List<Specs.Partition> spec, final List<Entry> entries) {
        return manifest(name, spec, false, entries);
    }

    /**
     * The manifest {@code metadata/<name>} of {@code entries}, carrying {@code referenced_data_file} or not.
     */
    Location manifest(final String name, final List<Specs.Partition> spec, final boolean referenced,
            final List<Entry> entries) {
        final var location = at("metadata/" + name);
        Manifests.write(storage, location, AVRO, spec, referenced, entries);
        return location;
    }

    /**
     * The manifest list {@code metadata/<name>} of {@code manifests}.
     */
    Location list(final String name, final List<Manifest> manifests) {
        final var location = at("metadata/" + name);
        Manifests.write(storage, location, AVRO, manifests);
        return location;
    }

    /**
     * Writes {@code text} as {@code metadata/v1.metadata.json}.
     */
    void metadata(final String text) {
        ok(storage.publish(at("metadata/v1.metadata.json"), text.getBytes(StandardCharsets.UTF_8)));
    }

    /**
     * Writes version 2 metadata of one schema whose {@code fields} JSON is given, one spec of {@code spec} fields,
     * the {@code properties} JSON object, and one snapshot of {@code list}, or none when it is null.
     */
    void commit(final String fields, final String spec, final String properties, final Location list) {
        final var snapshots = list == null ? "" : ",\"current-snapshot-id\":1,\"snapshots\":[{\"snapshot-id\":1,"
                + "\"sequence-number\":1,\"timestamp-ms\":1000,\"manifest-list\":\"" + list + "\",\"schema-id\":0,"
                + "\"summary\":{\"operation\":\"append\"}}]";
        metadata("{\"format-version\":2,\"table-uuid\":\"00000000-0000-0000-0000-000000000000\",\"location\":\""
                + root + "\",\"last-sequence-number\":1,\"last-updated-ms\":1000,\"last-column-id\":9,"
                + "\"current-schema-id\":0,\"schemas\":[{\"type\":\"struct\",\"schema-id\":0,\"fields\":[" + fields
                + "]}],\"default-spec-id\":0,\"partition-specs\":[{\"spec-id\":0,\"fields\":[" + spec + "]}],"
                + "\"last-partition-id\":1000,\"properties\":" + properties + snapshots + "}");
    }

    /**
     * One manifest of {@code files} under an unpartitioned spec, its list, and the metadata over {@code fields}.
     */
    void commit(final String fields, final String properties, final List<DataFile> files) {
        final var manifest = manifest("m0.avro", List.of(), files.stream().map(Handmade::added).toList());
        commit(fields, "", properties, list("snap-1.avro", List.of(listed(manifest, Plan.DATA, 0, List.of()))));
    }
}
