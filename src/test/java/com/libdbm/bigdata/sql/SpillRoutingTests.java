package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * An aggregate weighs a group by its measured size, so the unbounded engine holds GROUP BY over 1M keys without
 * spilling.
 */
@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class SpillRoutingTests {

    @TempDir
    Path directory;

    @Test
    void testTheUnboundedEngineGroups1MKeysWithoutSpilling() {
        // Any spill at all fails: the engine may write one byte to disk.
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().unbounded(true).maxSpillBytes(1L)
                .directory(directory).build()))) {
            ok(engine.register("t", ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64,
                    LongStream.range(0, 1_000_000).boxed().toList(), false))),
                    new Schema(List.of(Field.of("id", DataType.INT64, false)))))));
            final var table = ok(engine.execute("SELECT COUNT(*) AS c FROM (SELECT id, COUNT(*) AS k FROM t "
                    + "GROUP BY id) q"));
            assertEquals(List.of(Map.of("c", 1_000_000L)), table.rows());
        }
    }
}
