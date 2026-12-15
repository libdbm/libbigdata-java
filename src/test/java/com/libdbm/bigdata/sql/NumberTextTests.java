package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVWriter;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONWriter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A double as text in DuckDB's shortest form, an exponent from 1e16 with a sign and two digits
 * ({@code 1e+20}, {@code 1.5e-07}), in CAST, the string functions and the CSV writer, while the JSON writer keeps
 * its own number form, whole digits below 1e21 and an exponent from there.
 */
class NumberTextTests {

    private static final List<Double> VALUES = List.of(1e20, 1.5e-7, 1e16, 9999999999999998.0, 1e21, -1.5e21, 123.0,
            0.00001, 1.2345678901234568e17, -2.5e-10, 5e-324);

    private SQLEngine engine;

    private static Table table() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var value : VALUES) {
            rows.add(Map.of("d", value));
        }
        return ok(Table.rows("t", rows, new Schema(List.of(Field.of("d", DataType.FLOAT64)))));
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @Test
    void testACASTToVARCHARWritesAnExponentFrom1e16AndForTheSmallestValues() {
        assertEquals(List.of(List.of("1e+20", "1.5e-07", "1e+16", "-1e+16", "1.5e+21", "0.0001")),
                JoinTests.values(engine, "SELECT CAST(1e20 AS VARCHAR) AS a, CAST(1.5e-7 AS VARCHAR) AS b, "
                        + "CAST(1e16 AS VARCHAR) AS c, CAST(-1e16 AS VARCHAR) AS d, CAST(1.5e21 AS VARCHAR) AS e, "
                        + "CAST(0.0001 AS VARCHAR) AS f"));
    }

    /**
     * A double whose magnitude is below 1e-4 (and not 0) is written with an exponent, as DuckDB writes it, a FLOAT
     * with its float32 digits.
     */
    @Test
    void testACASTToVARCHARWritesAnExponentBelow1eMinus4() {
        assertEquals(List.of(List.of("1e-05", "1.2e-05", "-9.99e-05", "0.0001", "0.00011", "0.0", "1e-05")),
                JoinTests.values(engine, "SELECT CAST(CAST(0.00001 AS DOUBLE) AS VARCHAR) AS a, "
                        + "CAST(CAST(0.000012 AS DOUBLE) AS VARCHAR) AS b, CAST(CAST(-0.0000999 AS DOUBLE) AS VARCHAR) AS c, "
                        + "CAST(0.0001 AS VARCHAR) AS d, CAST(CAST(0.00011 AS DOUBLE) AS VARCHAR) AS e, "
                        + "CAST(CAST(0 AS DOUBLE) AS VARCHAR) AS f, CAST(CAST(0.00001 AS FLOAT) AS VARCHAR) AS g"));
    }

    @Test
    void testTheStringFunctionsReadTheSameText() {
        assertEquals(List.of(List.of("1e+20", "1.5e-07", "1E+17", 5L)), JoinTests.values(engine,
                "SELECT 1e20 || '' AS a, CONCAT(1.5e-7) AS b, UPPER(CAST(1e17 AS VARCHAR)) AS c, LENGTH(1e20) AS d"));
        // The text reads back as the double.
        assertEquals(List.of(List.of(1e20)), JoinTests.values(engine, "SELECT CAST(CAST(1e20 AS VARCHAR) AS DOUBLE)"));
    }

    @Test
    void testTheCSVWriterWritesTheSameText() {
        assertEquals("d\n1e+20\n1.5e-07\n1e+16\n9999999999999998.0\n1e+21\n-1.5e+21\n123.0\n1e-05\n"
                + "1.2345678901234568e+17\n-2.5e-10\n5e-324", ok(new CSVWriter(CSVOptions.defaults()).text(table())));
    }

    @Test
    void testTheJSONWriterKeepsNumberForm() {
        assertEquals("[{\"d\":100000000000000000000.0},{\"d\":1.5e-7},{\"d\":10000000000000000.0},"
                + "{\"d\":9999999999999998.0},{\"d\":1e+21},{\"d\":-1.5e+21},{\"d\":123.0},{\"d\":0.00001},"
                + "{\"d\":123456789012345680.0},{\"d\":-2.5e-10},{\"d\":5e-324}]",
                ok(new JSONWriter(JSONOptions.defaults()).text(table())));
    }
}
