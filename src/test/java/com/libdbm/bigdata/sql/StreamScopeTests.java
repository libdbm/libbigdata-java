package com.libdbm.bigdata.sql;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.concurrent.TimeUnit;

import static com.libdbm.bigdata.sql.Results.ok;
import static com.libdbm.bigdata.sql.SortSpillTests.data;
import static com.libdbm.bigdata.sql.SortSpillTests.engine;
import static com.libdbm.bigdata.sql.SortSpillTests.files;
import static com.libdbm.bigdata.sql.SortSpillTests.rows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A stream of {@link SQLEngine} reads each batch and closes its operators under the spill session and memory budget
 * it was opened under, as a DataFrame's stream does, so an operator built as it is read spills there without
 * capturing them itself.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class StreamScopeTests {

    private static final int ROWS = 8000;

    @TempDir
    Path directory;

    @Test
    void testAStreamSpillsUnderTheSessionItWasOpenedUnder() throws IOException {
        // Each input of a UNION ALL is opened as the union is read, so its GROUP BY, past the threshold, spills
        // while the stream reads.
        final var sql = "SELECT id, COUNT(*) AS n FROM t WHERE id < 10 GROUP BY id "
                + "UNION ALL SELECT id, COUNT(*) AS n FROM t GROUP BY id";
        final var memory = rows(0, directory, data(ROWS), sql).stream().sorted().toList();
        assertEquals(ROWS + 10, memory.size());
        final var streamed = new ArrayList<String>();
        var spilled = false;
        try (var engine = engine(2048, directory)) {
            ok(engine.register("t", data(ROWS)));
            try (var batches = engine.stream(sql)) {
                for (final var iterator = batches.iterator(); iterator.hasNext();) {
                    ok(iterator.next()).rows().forEach(row -> streamed.add(row.toString()));
                    spilled |= files(directory) > 0;
                }
            }
        }
        assertTrue(spilled, "the GROUP BY spilled while the stream read it");
        assertEquals(memory, streamed.stream().sorted().toList());
        assertEquals(0, files(directory));
    }
}
