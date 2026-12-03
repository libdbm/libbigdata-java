package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * SELECT DISTINCT, a GROUP BY of every output column: DISTINCT over a binary column dedups equal values, and the
 * shape of its output.
 */
class DistinctTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", ok(Table.of("t", List.of(
                ok(StringColumn.of("k", List.of("a", "a", "b", "a"), false)),
                ok(IntegerColumn.of("x", DataType.INT64, List.of(1L, 1L, 2L, 3L), false))),
                new Schema(List.of(Field.of("k", DataType.STRING, false), Field.of("x", DataType.INT64, false)))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Table query(final String sql) {
        return ok(engine.execute(sql));
    }

    @Test
    void testSQLDISTINCTOverABinaryColumnDedupsEqualValues() {
        ok(engine.register("b", ok(Table.of("b", List.of(ok(ListColumn.of("k", DataType.BINARY,
                List.of(new byte[]{1, 2}, new byte[]{1, 2}, new byte[]{3, 4}), false))),
                new Schema(List.of(Field.of("k", DataType.BINARY)))))));
        assertEquals(2, query("SELECT DISTINCT k FROM b").size()); // identity equality would have kept 3
    }

    // Two maps with equal binary keys, as a Parquet map<binary,_> holds
    // them (raw byte[] keys), are one value.
    @Test
    void testSQLDISTINCTOverAMapWithBinaryKeysDedupsEqualValues() {
        final var map = Field.nested("m", DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT,
                List.of(Field.of("key", DataType.BINARY, false), Field.of("value", DataType.INT64)))
                .withNullable(false)));
        ok(engine.register("m", ok(Table.of("m", List.of(ok(ListColumn.of("m", DataType.MAP,
                List.of(Map.of(new byte[]{1, 2}, 7L), Map.of(new byte[]{1, 2}, 7L)), false))),
                new Schema(List.of(map))))));
        assertEquals(1, query("SELECT DISTINCT m FROM m").size());
    }

    @Test
    void testDISTINCTKeepsOneRowPerDistinctTuple() {
        assertEquals(new HashSet<>(List.of(Map.of("k", "a", "x", 1L), Map.of("k", "b", "x", 2L),
                Map.of("k", "a", "x", 3L))), new HashSet<>(query("SELECT DISTINCT k, x FROM t").rows()));
        assertEquals(2, query("SELECT DISTINCT k FROM t").size());
        assertEquals(3, query("SELECT DISTINCT * FROM t").size());
        assertEquals(0, query("SELECT DISTINCT x FROM t WHERE x > 100").size());
    }

    @Test
    void testDISTINCTKeepsTheOutputNamesAndMakesThemNullable() {
        final var star = query("SELECT DISTINCT * FROM t");
        assertEquals(List.of("t.k:string:true", "t.x:int64:true"), star.schema().fields().stream()
                .map(field -> field.qualifier() + "." + field.name() + ":" + field.type() + ":" + field.nullable())
                .toList());
        assertEquals(List.of("x", "x_1"), query("SELECT DISTINCT x, x FROM t").schema().names());
        assertEquals(2, query("SELECT DISTINCT x % 2 FROM t").size());
    }
}
