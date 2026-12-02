package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FixedColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.Tag;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.delta.ReaderTests.READER;
import static com.libdbm.bigdata.format.delta.ReaderTests.read;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.schema;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.ReplayTests.ROOT;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A UUID column in a Delta table: declared {@code binary} with {@code "libbigdata.uuid": true} in its field metadata,
 * as an INTERVAL is, its data files the 16-byte fixed of the Parquet UUID logical type, and read back as UUID.
 */
class UUIDTests {

    private static final UUID FIRST = UUID.fromString("f79c3e09-677c-4bbd-a479-3f349cb785e7");
    private static final UUID SECOND = UUID.fromString("00000000-0000-0000-0000-000000000002");

    private static final Schema SCHEMA = schema(Field.of("id", DataType.INT64, false), Field.of("u", DataType.UUID));

    /**
     * Ids 1 to 3, {@code u} {@link #FIRST}, {@link #SECOND} and NULL, held in a {@link FixedColumn}.
     */
    private static Table rows() {
        final var data = new byte[48];
        System.arraycopy(Conversions.bytes(FIRST), 0, data, 0, 16);
        System.arraycopy(Conversions.bytes(SECOND), 0, data, 16, 16);
        return ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, List.of(1L, 2L, 3L), false)),
                ok(FixedColumn.uuids("u", data, new byte[]{4}))), SCHEMA));
    }

    @Test
    void testAUUIDIsBinaryMarkedInItsFieldMetadataAndReadsBackAsAUUID() {
        final var storage = new MemoryStorage();
        ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, ROOT, rows()));
        final var snapshot = ok(new DeltaLog(storage, ROOT).snapshot(null, null));
        final var fields = (List<?>) ((Map<?, ?>) ok(JSON.parse(snapshot.metadata().schema()))).get("fields");
        assertEquals(Map.of("name", "u", "type", "binary", "nullable", true, "metadata", Map.of(Schemas.UUID, true)),
                fields.getLast());
        // The data file holds the Parquet UUID logical type over 16 bytes.
        final var element = ok(Reader.footer(storage, ROOT.child(snapshot.files().getFirst().path()).value()))
                .schema().getLast();
        assertEquals(ParquetType.FIXED_LEN_BYTE_ARRAY, element.type());
        assertEquals(16, element.length());
        assertEquals(Tag.UUID, element.logical());
        final var table = read(storage, ScanOptions.defaults());
        assertEquals(SCHEMA, table.schema());
        assertEquals(Arrays.asList(FIRST, SECOND, null), table.column(1).values());
        assertEquals(SCHEMA, ok(READER.schema(storage, ROOT)));
        // Its bounds are not written, as Delta's binary has none.
        assertEquals(Map.of("id", 1L), ((Map<?, ?>) ok(JSON.parse(snapshot.files().getFirst().stats())))
                .get("minValues"));
    }

    @Test
    void testAPartitionByAUUIDOrAUUIDInAListIsRefused() {
        final var partitioned = new DeltaWriter(DeltaOptions.builder().partitions(List.of("u")).build());
        final var storage = new MemoryStorage();
        failsWith(partitioned.write(storage, ROOT, rows()), Kind.UNSUPPORTED,
                "Delta cannot partition by the uuid column u");
        failsWith(partitioned.write(storage, ROOT, SCHEMA, Stream.of(Result.ok(rows()))), Kind.UNSUPPORTED,
                "Delta cannot partition by the uuid column u");
        assertEquals(0, storage.list(ROOT, true).count());
        final var list = table(schema(Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.UUID)))),
                List.of(row("l", List.of(FIRST))));
        failsWith(new DeltaWriter(DeltaOptions.defaults()).write(storage, ROOT, list), Kind.UNSUPPORTED,
                "Delta marks a uuid only on a field, not on the element of a list or map");
    }
}
