package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.SQLInvariantEvaluator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.ids;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.format.delta.PropertyTests.invariant;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.WriterTests.only;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Invariants enforced on write, with an {@link SQLInvariantEvaluator} in the options; an UPDATE's are in
 * {@link InvariantDMLTests}. Reads go through {@link DeltaReader}. An evaluator's own failure is returned and commits
 * nothing.
 */
class InvariantWriteTests {

    private static final String ID = "{\"expression\":{\"expression\":\"id > 0\"}}";

    @TempDir
    Path directory;

    private static DeltaWriter writer(final DeltaWriteMode mode) {
        return new DeltaWriter(DeltaOptions.builder().invariants(new SQLInvariantEvaluator()).mode(mode).build());
    }

    private static DeltaWriter writer() {
        return writer(DeltaWriteMode.APPEND);
    }

    /**
     * One nullable {@code id} column.
     */
    private static Table nullable(final Long... values) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var value : values) {
            rows.add(row("id", value));
        }
        return table(new Schema(List.of(Field.of("id", DataType.INT64, true))), rows);
    }

    private Path path() {
        return directory.resolve("tbl");
    }

    private List<Long> versions() {
        return ok(new DeltaLog(LOCAL, location(path())).versions());
    }

    @Test
    void testASatisfyingAppendCommits() throws IOException {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), only(1, 2)));
        invariant(path(), false, ID);
        ok(writer().write(LOCAL, location(path()), only(3, 4)));
        assertEquals(List.of(1L, 2L, 3L, 4L), ids(read(path(), null)));
    }

    @Test
    void testAViolatingAppendThrowsAndCommitsNothing() throws IOException {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), only(1, 2)));
        invariant(path(), false, ID);
        failsWith(writer().write(LOCAL, location(path()), only(3, -1)), Kind.INVALID, "Delta invariant violated on "
                + location(path()) + ": 1 row(s) fail \"id > 0\" (declared by column \"id\"): no data was committed");
        assertEquals(List.of(1L, 2L), ids(read(path(), null)));
        assertEquals(List.of(0L), versions());
    }

    @Test
    void testAViolatingOverwriteThrowsAndCommitsNothing() throws IOException {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), only(1, 2)));
        invariant(path(), false, ID);
        failsWith(writer(DeltaWriteMode.OVERWRITE).write(LOCAL, location(path()), only(-5)), Kind.INVALID);
        assertEquals(List.of(1L, 2L), ids(read(path(), null)));
    }

    @Test
    void testANULLDoesNotViolateSQLCHECKSemantics() throws IOException {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), nullable(1L)));
        // id > 0 is NULL for a null id: unknown is not false, so it passes.
        invariant(path(), true, ID);
        ok(writer().write(LOCAL, location(path()), nullable(2L, null)));
        assertEquals(3, read(path(), null).size());
    }

    @Test
    void testATableWithNoInvariantsIsUnaffected() {
        ok(writer().write(LOCAL, location(path()), only(1)));
        ok(writer().write(LOCAL, location(path()), only(2)));
        assertEquals(List.of(1L, 2L), ids(read(path(), null)));
    }

    @Test
    void testAnUnreadableInvariantIsRefusedNotGuessedAt() throws IOException {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), only(1)));
        invariant(path(), false, "not json at all");
        failsWith(writer().write(LOCAL, location(path()), only(2)), Kind.CORRUPT);
    }

    @Test
    void testAnEvaluatorsOwnFailureIsReturned() throws IOException {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), only(1)));
        invariant(path(), false, "{\"expression\":{\"expression\":\"nope > 0\"}}");
        failsWith(writer().write(LOCAL, location(path()), only(2)), Kind.INVALID, "Delta invariant \"nope > 0\" "
                + "cannot be evaluated: Unknown column: nope");
        final var failing = new DeltaWriter(DeltaOptions.builder().invariants((table, predicate) -> Result.fail(
                Kind.IO, "evaluator down")).build());
        failsWith(failing.write(LOCAL, location(path()), only(2)), Kind.IO, "evaluator down");
        assertEquals(List.of(0L), versions());
        assertEquals(List.of(1L), ids(read(path(), null)));
    }
}
