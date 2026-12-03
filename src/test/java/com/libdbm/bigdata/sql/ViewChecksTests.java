package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.err;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A view is checked when it is created, and not stored when the check fails. Its name may not be a registered
 * table's, in any case and under {@code IF NOT EXISTS} or {@code OR REPLACE} alike.
 */
class ViewChecksTests {

    private SQLEngine engine;

    static Stream<Arguments> rejected() {
        return Stream.of(Arguments.of("an unknown column", "CREATE VIEW v AS SELECT nope FROM t"),
                Arguments.of("a missing table", "CREATE VIEW v AS SELECT * FROM missing"),
                Arguments.of("itself", "CREATE VIEW v AS SELECT * FROM v"),
                Arguments.of("more column names than columns", "CREATE VIEW v(a, b) AS SELECT id FROM t"),
                Arguments.of("a registered table's name", "CREATE VIEW t AS SELECT 1 AS x"));
    }

    @BeforeEach
    void setup() {
        engine = JoinTests.correctness(EngineOptions.builder().readOnly(false).build());
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @ParameterizedTest(name = "a view over {0} is rejected and not stored")
    @MethodSource("rejected")
    void testAViewOverIsRejectedAndNotStored(final String name, final String sql) {
        err(engine.execute(sql));
        // Nothing was stored: the name is free, and t is still the table.
        ok(engine.execute("CREATE VIEW v AS SELECT id FROM t"));
        assertEquals(5, ok(engine.execute("SELECT * FROM t")).schema().size());
    }

    @Test
    void testFewerColumnNamesThanColumnsRenameTheFirstOnes() {
        ok(engine.execute("CREATE VIEW w(a) AS SELECT id, name FROM t"));
        assertEquals(List.of("a", "name"), ok(engine.execute("SELECT * FROM w")).schema().names());
    }

    // The message, and the name in any case and under IF NOT EXISTS or OR REPLACE.
    @Test
    void testARegisteredTablesNameIsRefusedInEveryForm() {
        assertEquals("Table with name t already exists; a view cannot take its name",
                failsWith(engine.execute("CREATE VIEW t AS SELECT 1 AS x"), Kind.INVALID).message());
        assertEquals("Table with name T already exists; a view cannot take its name",
                failsWith(engine.execute("CREATE VIEW T AS SELECT 1 AS x"), Kind.INVALID).message());
        failsWith(engine.execute("CREATE VIEW IF NOT EXISTS t AS SELECT 1 AS x"), Kind.INVALID, "already exists");
        failsWith(engine.execute("CREATE OR REPLACE VIEW t AS SELECT 1 AS x"), Kind.INVALID, "already exists");
        assertEquals(List.of("t", "u"), engine.tables());
    }
}
