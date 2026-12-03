package com.libdbm.bigdata.sql.internal.spill;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.sql.internal.Batch;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link Rows}: held rows spill under the types of their own columns
 * ({@code schemaOf}), with the plan's schema giving only what a column cannot carry.
 */
class RowsTests {

    @TempDir
    Path directory;

    @Test
    void testSpilledRowsAreReadBackUnderTheirColumnsTypes() {
        // The plan's schema says a nullable int64, the column is a non-null int32.
        final var template = new Schema(List.of(Field.of("v", DataType.INT64, true)));
        final var column = ok(IntegerColumn.of("v", DataType.INT32, List.of(1L, 2L, 3L), false));
        final var rows = Rows.of(template, new Session(directory, new SpillBudget(Long.MAX_VALUE)), 0);
        try {
            ok(rows.add(new Batch(List.of(column), template, 3)));
            assertTrue(rows.spilled());
            try (var reader = ok(rows.read())) {
                final var batch = ok(reader.next()).orElseThrow();
                // Nullable, as every field of a run.
                assertEquals(new Schema(List.of(Field.of("v", DataType.INT32, true))), batch.schema());
                assertEquals(List.of(1L, 2L, 3L), batch.columns().getFirst().values());
            }
        } finally {
            ok(rows.release());
        }
    }

    @Test
    void testABatchAddedAfterSpilledRowsAreReadIsRefused() {
        final var template = new Schema(List.of(Field.of("v", DataType.INT64, true)));
        final var column = ok(IntegerColumn.of("v", DataType.INT64, List.of(1L, 2L, 3L), false));
        final var rows = Rows.of(template, new Session(directory, new SpillBudget(Long.MAX_VALUE)), 0);
        try {
            ok(rows.add(new Batch(List.of(column), template, 3)));
            try (var reader = ok(rows.read())) {
                assertEquals(3, ok(reader.next()).orElseThrow().rows());
            }
            // The run is read: a batch added now would be held where no read finds it.
            assertThrows(IllegalStateException.class, () -> rows.add(new Batch(List.of(column), template, 3)));
        } finally {
            ok(rows.release());
        }
    }
}
