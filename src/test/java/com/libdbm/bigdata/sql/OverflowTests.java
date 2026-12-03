package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static com.libdbm.bigdata.sql.CTETests.row;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Integer arithmetic keeps the wider operand type and raises when the result overflows it, for every width, as
 * DuckDB does, over a one-row table {@code t} of an int8, int16, int32 and int64. Decimal overflow is tested with
 * the decimal overflow rule.
 */
class OverflowTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        final var schema = new Schema(List.of(Field.of("b", DataType.INT8), Field.of("s", DataType.INT16),
                Field.of("i", DataType.INT32), Field.of("l", DataType.INT64)));
        ok(engine.register("t", ok(Table.rows("t", List.of(row("b", 127L, "s", 32767L, "i", 2147483647L, "l",
                1L)), schema))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @ParameterizedTest
    @ValueSource(strings = {"SELECT b + b FROM t", "SELECT s * 2 FROM t", "SELECT i + 1 FROM t",
            "SELECT -i - i FROM t", "SELECT CAST(2147483647 AS INTEGER) + CAST(1 AS INTEGER)"})
    void testOverflows(final String sql) {
        failsWith(engine.execute(sql), Kind.INVALID, "overflow");
    }

    @Test
    void testTheResultHasTheWiderOperandType() {
        final var table = ok(engine.execute("SELECT b + 0 AS x, s - b AS y, i - s AS z, i + l AS w FROM t"));
        assertEquals(List.of(DataType.INT8, DataType.INT16, DataType.INT32, DataType.INT64),
                table.schema().fields().stream().map(Field::type).toList());
        assertEquals(List.of(127L, 32640L, 2147450880L, 2147483648L), new ArrayList<>(table.row(0).values()));
    }

    @Test
    void testALiteralTooWideForTheOtherSideWidensTheResult() {
        final var table = ok(engine.execute("SELECT b + 1000 AS x FROM t"));
        assertEquals(DataType.INT32, table.schema().fields().getFirst().type());
        assertEquals(1127L, table.row(0).get("x"));
    }

    @Test
    void testSUMAndAVGKeepTheirResultTypes() {
        final var table = ok(engine.execute("SELECT SUM(i) AS a, AVG(i) AS b, SUM(b) AS c FROM t"));
        assertEquals(List.of(DataType.DECIMAL, DataType.FLOAT64, DataType.DECIMAL),
                table.schema().fields().stream().map(Field::type).toList());
        // The double keeps its value, 2147483647.0.
        assertEquals(List.of("2147483647", 2147483647.0, "127"), List.of(String.valueOf(table.row(0).get("a")),
                table.row(0).get("b"), String.valueOf(table.row(0).get("c"))));
    }
}
