package org.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.libdbm.bigdata.core.Kind;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.libdbm.bigdata.sql.Results.failsWith;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * A bare DECIMAL is DECIMAL(18,3), as in DuckDB.
 */
class BareDecimalTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @Test
    void testCASTToDECIMALIsDECIMAL183() {
        for (final var type : List.of("DECIMAL", "NUMERIC")) {
            final var table = ok(engine.execute("SELECT CAST(1.23456 AS " + type + ") AS d"));
            final var field = table.schema().fields().getFirst();
            assertEquals(List.of(18, 3), List.of(field.precision(), field.scale()), type);
            assertEquals("1.235", table.row(0).get("d").toString(), type);
        }
    }

    @Test
    void testAValuePastDECIMAL183IsInvalid() {
        failsWith(engine.execute("SELECT CAST(1000000000000000 AS DECIMAL)"), Kind.INVALID);
        final var table = ok(engine.execute("SELECT CAST(999999999999999 AS DECIMAL) AS d"));
        assertEquals("999999999999999.000", table.row(0).get("d").toString());
    }

    @Test
    void testDECIMALPAndDECIMALPSAreUnchanged() {
        final var table = ok(engine.execute("SELECT CAST(1.5 AS DECIMAL(5)) AS a, CAST(1.5 AS DECIMAL(6,2)) AS b"));
        assertEquals(List.of(List.of(5, 0), List.of(6, 2)), table.schema().fields().stream()
                .map(field -> List.of(field.precision(), field.scale())).toList());
    }
}
