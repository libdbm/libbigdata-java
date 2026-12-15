package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.format.iceberg.internal.Pin;
import com.libdbm.bigdata.format.iceberg.internal.Stager;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.format.iceberg.DeleteTests.ids;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.rows;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.text;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A transaction's staged Iceberg statements over its {@link Pin}: they publish nothing, each reads the metadata the
 * last built, and the pin keeps what each read and the files each wrote.
 */
@Timeout(60)
class PinTests {

    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();

    private final MemoryStorage storage = new MemoryStorage();
    private final Location root = Location.parse("mem://test/t").value();

    private Pin pin() {
        ok(new IcebergWriter(DEFAULTS).write(storage, root, rows(1, 2)));
        return new Pin(ok(IcebergBackend.filesystem().current(storage, root, false)).orElseThrow());
    }

    private List<Long> live(final IcebergOptions options) {
        return ok(new IcebergReader(options).read(storage, root, ScanOptions.defaults())).rows().stream()
                .map(row -> (Long) row.get("id")).sorted().toList();
    }

    private long version() {
        return ok(IcebergBackend.filesystem().current(storage, root, false)).orElseThrow().version();
    }

    @Test
    void testStagedStatementsPublishNothing() {
        final var pin = pin();
        final var start = version();
        final var mutations = Stager.mutations(storage, root, DEFAULTS, pin);
        ok(mutations.insert(rows(3)));
        ok(mutations.delete(ids(id -> id == 1), null));
        ok(mutations.update(ids(id -> id == 2), Map.of("name", text("name", (chunk, row) -> "x")), null));
        assertEquals(start, version());
        assertEquals(List.of(1L, 2L), live(DEFAULTS));
    }

    @Test
    void testEachStatementReadsWhatTheLastBuilt() {
        final var pin = pin();
        final var mutations = Stager.mutations(storage, root, DEFAULTS, pin);
        ok(mutations.insert(rows(3)));
        ok(mutations.delete(ids(id -> id == 3 || id == 1), null));
        assertEquals(List.of(2L), live(DEFAULTS.toBuilder().backend(new Stager(pin)).build()));
        // The pin itself is still what the first read saw.
        assertEquals(version(), pin.pinned().version());
        final var snapshots = (List<?>) pin.metadata().json().get("snapshots");
        assertEquals(((List<?>) pin.pinned().json().get("snapshots")).size() + 2, snapshots.size());
    }

    @Test
    void testThePinKeepsWhatEachStatementReadAndWrote() {
        final var pin = pin();
        final var mutations = Stager.mutations(storage, root, DEFAULTS, pin);
        ok(mutations.insert(rows(3)));
        assertTrue(pin.footprints().isEmpty());
        final var where = ids(id -> id == 7);
        // A statement that matches nothing still read the table.
        ok(mutations.delete(where, null));
        ok(mutations.merge(rows(1), List.of("id"), null, true, false, ScanOptions.defaults()));
        assertEquals(2, pin.footprints().size());
        assertEquals(where, pin.footprints().getFirst());
        assertNull(pin.footprints().getLast());
        assertTrue(pin.written().size() >= 2, pin.written().toString());
        for (final var file : pin.written()) {
            assertTrue(ok(storage.stat(file)).isPresent(), file.toString());
        }
    }
}
