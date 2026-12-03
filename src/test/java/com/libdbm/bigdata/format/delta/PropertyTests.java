package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.sql.SQLInvariantEvaluator;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.format.delta.DeleteTests.mutations;
import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.format.delta.MetadataTests.patch;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.WriterTests.only;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Table properties another engine set, through the writer: {@code delta.appendOnly} (a table left untouched by a
 * refused mutation is in {@link ConflictTests}) and {@code delta.invariants} (an UPDATE's are in
 * {@link InvariantDMLTests}, and the evaluator's are the sql module's {@code InvariantTests}). Reads go through
 * {@link DeltaReader}. Each test patches version 0's {@code metaData} the way
 * Spark or delta-rs would have written it.
 */
class PropertyTests {

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    @TempDir
    Path directory;

    /**
     * Version 0's {@code id} declares {@code id > 0}.
     */
    static void invariant(final Path table, final boolean nullable, final String invariant) throws IOException {
        patch(table, metadata -> {
            // In the key order Spark writes: the structure check compares the JSON text.
            metadata.put("schemaString", JSON.write(row("type", "struct", "fields", List.of(row("name", "id", "type",
                    "long", "nullable", nullable, "metadata", Map.of("delta.invariants", invariant))))));
            return metadata;
        });
    }

    private Path path() {
        return directory.resolve("tbl");
    }

    /**
     * Version 0 declares {@code delta.appendOnly=true}.
     */
    private void appendOnly() throws IOException {
        patch(path(), metadata -> {
            metadata.put("configuration", Map.of("delta.appendOnly", "true"));
            return metadata;
        });
    }

    private void invariant() throws IOException {
        invariant(path(), false, "{\"expression\":{\"expression\":\"id > 0\"}}");
    }

    @Nested
    class DeltaAppendOnly {

        @Test
        void testAppendStillCommits() throws IOException {
            ok(WRITER.write(LOCAL, location(path()), only(0, 1, 2)));
            appendOnly();
            ok(WRITER.write(LOCAL, location(path()), only(3, 4)));
            assertEquals(5, read(path(), null).size());
        }

        @Test
        void testDeleteIsRefused() throws IOException {
            ok(WRITER.write(LOCAL, location(path()), only(0, 1, 2)));
            appendOnly();
            failsWith(mutations(LOCAL, location(path())).delete(DeleteTests.id(id -> id == 0), null), Kind.DENIED);
        }

        @Test
        void testUpdateIsRefused() throws IOException {
            ok(WRITER.write(LOCAL, location(path()), only(0, 1, 2)));
            appendOnly();
            failsWith(mutations(LOCAL, location(path())).update(DeleteTests.where(row -> true), Map.of("id",
                    UpdateTests.set("id", DataType.INT64, row -> 9L)), null), Kind.DENIED);
        }

        @Test
        void testMergeIsRefused() throws IOException {
            ok(WRITER.write(LOCAL, location(path()), only(0, 1, 2)));
            appendOnly();
            failsWith(mutations(LOCAL, location(path())).merge(only(2, 3), List.of("id"), null, false, true),
                    Kind.DENIED);
        }

        @Test
        void testOverwriteIsRefused() throws IOException {
            ok(WRITER.write(LOCAL, location(path()), only(0, 1, 2)));
            appendOnly();
            final var overwrite = new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.OVERWRITE).build());
            failsWith(overwrite.write(LOCAL, location(path()), only(9)), Kind.DENIED, "Cannot mutate Delta table "
                    + location(path()) + ": the table declares delta.appendOnly=true, which forbids removing or "
                    + "replacing data (append is still allowed)");
        }
    }

    @Nested
    class DeltaInvariants {

        @Test
        void testAppendIsRefused() throws IOException {
            ok(WRITER.write(LOCAL, location(path()), only(1, 2)));
            invariant();
            failsWith(WRITER.write(LOCAL, location(path()), only(3)), Kind.UNSUPPORTED);
        }

        @Test
        void testAnOverwriteKeepsTheInvariant() throws IOException {
            ok(WRITER.write(LOCAL, location(path()), only(1, 2)));
            invariant();
            final var evaluator = new SQLInvariantEvaluator();
            final var overwrite = new DeltaWriter(DeltaOptions.builder().invariants(evaluator)
                    .mode(DeltaWriteMode.OVERWRITE).build());
            // The incoming schema has the same structure and no metadata.
            ok(overwrite.write(LOCAL, location(path()), only(3)));
            failsWith(new DeltaWriter(DeltaOptions.builder().invariants(evaluator).build()).write(LOCAL,
                    location(path()), only(-1)), Kind.INVALID);
        }

        @Test
        void testReadingIsStillAllowed() throws IOException {
            ok(WRITER.write(LOCAL, location(path()), only(1, 2)));
            invariant();
            assertEquals(2, read(path(), null).size());
        }
    }
}
