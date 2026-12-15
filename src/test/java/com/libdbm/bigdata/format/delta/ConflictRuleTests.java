package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.format.delta.DeltaLog.Snapshot;
import com.libdbm.bigdata.format.delta.internal.Conflicts;
import com.libdbm.bigdata.format.delta.internal.Footprint;
import com.libdbm.bigdata.format.delta.internal.Pin;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import com.libdbm.bigdata.format.delta.internal.Stager;
import com.libdbm.bigdata.scan.Reads;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.libdbm.bigdata.format.delta.DeleteTests.id;
import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.MutationTests.rows;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The Delta conflict rule ({@link Conflicts#check}), as the Dart library's: a commit made since a transaction's pin
 * conflicts with what the transaction staged when it changed the protocol or metadata, removed a file a statement
 * read or one the transaction removes, or added a file holding a row a statement's predicate matches, the files of a
 * blind append passed over under {@code WriteSerializable} only.
 */
@Timeout(60)
class ConflictRuleTests {

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    @TempDir
    Path directory;

    private Location root;

    @BeforeEach
    void setup() {
        root = location(directory.resolve("t"));
        // Two files: ids 0 and 1, then 2 and 3.
        ok(WRITER.write(LOCAL, root, rows(0, 1)));
        ok(WRITER.write(LOCAL, root, rows(2, 3)));
    }

    private Snapshot latest() {
        return ok(new DeltaLog(LOCAL, root).snapshot(null, null));
    }

    private Pin pin() {
        return new Pin(LOCAL, root, latest());
    }

    private DeltaMutations staged(final Pin pin) {
        return Stager.mutations(LOCAL, root, DeltaOptions.defaults(), pin);
    }

    private DeltaMutations concurrent() {
        return new DeltaMutations(LOCAL, root, DeltaOptions.defaults());
    }

    private Optional<String> check(final Pin pin) {
        return ok(Conflicts.check(new DeltaLog(LOCAL, root), pin.pinned(), pin.actions(), pin.footprints()));
    }

    /**
     * Sets {@code delta.isolationLevel} on the table.
     */
    private void level(final String value) {
        final var snapshot = latest();
        final var metadata = snapshot.metadata();
        final var configuration = new LinkedHashMap<>(metadata.configuration());
        configuration.put("delta.isolationLevel", value);
        ok(new DeltaLog(LOCAL, root).commit(snapshot.version() + 1, List.of(metadata.with(metadata.schema(),
                metadata.partitions(), configuration))));
    }

    /**
     * Commits {@code ids} as another writer that marks its commit a blind append, as Spark and delta-rs do.
     */
    private void blind(final long... ids) {
        final var other = pin();
        ok(staged(other).insert(rows(ids)));
        final var log = new DeltaLog(LOCAL, root);
        ok(ok(DeltaCoordinator.filesystem(3).prepare(log, latest().version() + 1, Map.of("isBlindAppend", true),
                other.actions(), "other")).commit());
    }

    @Test
    void testNoCommitSinceThePinDoesNotConflict() {
        final var pin = pin();
        ok(staged(pin).delete(id(value -> value == 0), null));
        assertEquals(Optional.empty(), check(pin));
    }

    @Test
    void testAMetadataChangeConflicts() {
        final var pin = pin();
        ok(staged(pin).insert(rows(9)));
        level("Serializable");
        assertEquals(Optional.of("changed the protocol or metadata"), check(pin));
    }

    @Test
    void testRemovingAFileThisCommitRemovesConflicts() {
        final var pin = pin();
        ok(staged(pin).delete(id(value -> value == 0), null));
        ok(concurrent().delete(id(value -> value == 1), null));
        assertEquals(Optional.of("removed a file this mutation removes"), check(pin));
    }

    @Test
    void testRemovingAFileAStatementReadConflicts() {
        final var pin = pin();
        // Reads both files, removes the first.
        ok(staged(pin).delete(id(value -> value == 0), null));
        ok(concurrent().delete(id(value -> value == 3), null));
        assertEquals(Optional.of("removed a file this mutation read"), check(pin));
    }

    @Test
    void testAddingARowAStatementWouldHaveReadConflicts() {
        final var pin = pin();
        ok(staged(pin).delete(id(value -> value == 5), null));
        ok(concurrent().insert(rows(5)));
        assertEquals(Optional.of("added a row this mutation would have read"), check(pin));
    }

    @Test
    void testAddingRowsNoStatementReadsDoesNotConflict() {
        final var pin = pin();
        ok(staged(pin).delete(id(value -> value == 5), null));
        ok(concurrent().insert(rows(6)));
        assertEquals(Optional.empty(), check(pin));
    }

    @Test
    void testAnAddedFileTheStatisticsRuleOutIsNotRead() {
        final var pin = pin();
        ok(concurrent().insert(rows(6)));
        final var schema = Schemas.fromJSON(pin.pinned().metadata().schema());
        // The predicate would match any row: only the statistics keep the file out.
        final var footprint = new Footprint(Set.of(), RowFilter.compare("id", FilterOp.EQ, 5L), schema, null,
                add -> true);
        assertEquals(Optional.empty(), ok(Conflicts.check(new DeltaLog(LOCAL, root), pin.pinned(), List.of(),
                List.of(footprint))));
    }

    @Test
    void testAStatementsFilterPrunesWhatItChecks() {
        final var pin = pin();
        ok(staged(pin).delete(id(value -> value == 5), new Reads(Set.of("id"), RowFilter.compare("id", FilterOp.EQ,
                5L))));
        ok(concurrent().insert(rows(6)));
        assertEquals(Optional.empty(), check(pin));
    }

    @Test
    void testABlindAppendIsPassedOverUnderWriteSerializable() {
        level("WriteSerializable");
        final var pin = pin();
        ok(staged(pin).delete(id(value -> value == 5), null));
        blind(5);
        assertEquals(Optional.empty(), check(pin));
    }

    @Test
    void testABlindAppendIsCheckedUnderSerializable() {
        final var pin = pin();
        ok(staged(pin).delete(id(value -> value == 5), null));
        blind(5);
        assertEquals(Optional.of("added a row this mutation would have read"), check(pin));
    }

    @Test
    void testAnAppendNotMarkedBlindIsCheckedUnderWriteSerializable() {
        level("WriteSerializable");
        final var pin = pin();
        ok(staged(pin).delete(id(value -> value == 5), null));
        ok(concurrent().insert(rows(5)));
        assertEquals(Optional.of("added a row this mutation would have read"), check(pin));
    }

    @Test
    void testAMergeReadsTheSourceKeys() {
        final var pin = pin();
        // An insert-only MERGE of key 5 still read whether 5 was there.
        ok(staged(pin).merge(rows(5), List.of("id"), null, false, true, null, null));
        ok(concurrent().insert(rows(5)));
        assertEquals(Optional.of("added a row this mutation would have read"), check(pin));
    }
}
