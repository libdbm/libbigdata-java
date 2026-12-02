package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FixedColumn;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * A UUID column in Arrow: written as {@code fixed_size_binary[16]} of the canonical {@code arrow.uuid} extension type,
 * from a {@link FixedColumn} or a {@link ListColumn} of {@link UUID}, and read back as a {@link FixedColumn} of UUIDs,
 * in a file and in a stream. pyarrow reads it as its UUID type ({@code InteropTests}).
 */
class UUIDTests {

    private static final Location FILE = Location.parse("mem://test/uuid.arrow").value();

    private static final List<UUID> VALUES = Arrays.asList(UUID.fromString("f79c3e09-677c-4bbd-a479-3f349cb785e7"),
            null, UUID.fromString("80000000-0000-0000-0000-000000000001"));

    private static Table table(final boolean fixed) {
        final var schema = new Schema(List.of(Field.of("u", DataType.UUID)));
        if (!fixed) {
            return ok(Table.of("t", List.of(ok(ListColumn.of("u", DataType.UUID, new ArrayList<Object>(VALUES),
                    true))), schema));
        }
        final var data = new byte[VALUES.size() * 16];
        for (var i = 0; i < VALUES.size(); i++) {
            if (VALUES.get(i) != null) {
                System.arraycopy(Conversions.bytes(VALUES.get(i)), 0, data, i * 16, 16);
            }
        }
        return ok(Table.of("t", List.of(ok(FixedColumn.uuids("u", data, new byte[]{2}))), schema));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAUUIDColumnRoundTrips(final boolean stream) {
        for (final var fixed : List.of(true, false)) {
            final var storage = new MemoryStorage();
            final var options = ArrowOptions.builder().stream(stream).build();
            ok(new ArrowWriter(options).write(storage, FILE, table(fixed)));
            final var read = ok(new ArrowReader(options).read(storage, FILE, ScanOptions.defaults()));
            assertEquals(DataType.UUID, read.schema().fields().getFirst().type());
            final var column = assertInstanceOf(FixedColumn.class, read.column(0));
            assertEquals(DataType.UUID, column.type());
            assertEquals(VALUES, column.values(), "fixed " + fixed);
        }
    }
}
