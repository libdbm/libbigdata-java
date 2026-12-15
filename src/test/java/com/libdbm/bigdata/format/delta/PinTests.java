package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.DeltaLog.Remove;
import com.libdbm.bigdata.format.delta.internal.Pin;
import com.libdbm.bigdata.format.delta.internal.Stager;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.libdbm.bigdata.format.delta.DeleteTests.id;
import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.MutationTests.rows;
import static com.libdbm.bigdata.format.delta.UpdateTests.text;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Statements staged over a Delta table's pinned snapshot ({@link Stager}, {@link Pin}): nothing is published, each
 * statement reads what the ones before it staged, the pin holds the net actions and each statement's footprint, and
 * a file the transaction wrote and then removed is deleted.
 */
@Timeout(60)
class PinTests {

    @TempDir
    Path directory;

    private Location root;
    private Pin pin;
    private DeltaMutations mutations;
    private Set<String> base;

    @BeforeEach
    void setup() {
        root = location(directory.resolve("t"));
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, root, rows(0, 1)));
        final var snapshot = ok(new DeltaLog(LOCAL, root).snapshot(null, null));
        base = Set.copyOf(snapshot.files().stream().map(Add::path).toList());
        pin = new Pin(LOCAL, root, snapshot);
        mutations = Stager.mutations(LOCAL, root, DeltaOptions.defaults(), pin);
    }

    private List<Add> adds() {
        return pin.actions().stream().filter(Add.class::isInstance).map(Add.class::cast).toList();
    }

    private List<Remove> removes() {
        return pin.actions().stream().filter(Remove.class::isInstance).map(Remove.class::cast).toList();
    }

    private boolean exists(final String path) {
        return ok(LOCAL.stat(ok(root.child(path)))).isPresent();
    }

    @Test
    void testStagedStatementsPublishNothing() {
        ok(mutations.insert(rows(2)));
        ok(mutations.delete(id(value -> value == 0), null));
        ok(mutations.update(id(value -> value == 1), Map.of("name", text("name", "x")), null));
        assertEquals(List.of(0L), ok(new DeltaLog(LOCAL, root).versions()));
    }

    @Test
    void testThePinHoldsTheNetActions() {
        ok(mutations.insert(rows(2)));
        ok(mutations.delete(id(value -> value == 0), null));
        // The one base file is removed once, whatever replaced it; the inserted file and the rewrite are added.
        assertEquals(base, Set.copyOf(removes().stream().map(Remove::path).toList()));
        assertEquals(2, adds().size());
        assertTrue(adds().stream().noneMatch(add -> base.contains(add.path())));
        assertEquals(1, pin.footprints().size());
    }

    @Test
    void testAStatementReadsWhatEarlierOnesStaged() {
        ok(mutations.insert(rows(2)));
        final var inserted = adds().getFirst().path();
        ok(mutations.update(id(value -> value == 2), Map.of("name", text("name", "x")), null));
        // The update read the staged file, so the file it wrote replaces it.
        assertTrue(adds().stream().noneMatch(add -> add.path().equals(inserted)));
        assertEquals(1, adds().size());
        assertTrue(removes().isEmpty());
        assertFalse(exists(inserted), "a file the transaction wrote and then removed is deleted");
        assertEquals(base.size() + 1, pin.snapshot().files().size());
    }

    @Test
    void testDeletingWhatTheTransactionInsertedLeavesNothing() {
        ok(mutations.insert(rows(2)));
        final var inserted = adds().getFirst().path();
        ok(mutations.delete(id(value -> value == 2), null));
        assertTrue(pin.actions().isEmpty());
        assertTrue(pin.written().isEmpty());
        assertFalse(exists(inserted));
        assertEquals(base, Set.copyOf(pin.snapshot().files().stream().map(Add::path).toList()));
    }

    @Test
    void testAStatementThatChangesNothingStillRecordsItsFootprint() {
        ok(mutations.delete(id(value -> value == 99), null));
        assertTrue(pin.actions().isEmpty());
        assertEquals(1, pin.footprints().size());
        assertEquals(base, pin.footprints().getFirst().files());
    }

    @Test
    void testOnlyAppendsAreBlind() {
        ok(mutations.insert(rows(2)));
        assertTrue(pin.blind());
        assertTrue(pin.footprints().isEmpty());
        ok(mutations.delete(id(value -> value == 0), null));
        assertFalse(pin.blind());
    }

    @Test
    void testTheFilesWrittenAreKept() {
        ok(mutations.insert(rows(2)));
        ok(mutations.delete(id(value -> value == 0), null));
        assertEquals(Set.copyOf(adds().stream().map(add -> ok(root.child(add.path()))).toList()),
                Set.copyOf(pin.written()));
    }
}
