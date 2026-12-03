package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.format.delta.DeltaLog;
import com.libdbm.bigdata.format.delta.DeltaMutations;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaReader;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.delta.VectorRuleTests;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigInteger;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.DeltaSQLTests.LOCAL;
import static com.libdbm.bigdata.sql.DeltaSQLTests.by;
import static com.libdbm.bigdata.sql.DeltaSQLTests.read;
import static com.libdbm.bigdata.sql.DeltaSQLTests.row;
import static com.libdbm.bigdata.sql.DeltaSQLTests.table;
import static com.libdbm.bigdata.sql.DeltaSQLTests.writable;
import static com.libdbm.bigdata.sql.DeltaSQLTests.write;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * SQL UPDATE over decimal, integer and float Delta columns, and SQL's rows under both write strategies: SET runs only
 * on the rows WHERE selects, both strategies give the same rows, and SQL fills the reads to skip from WHERE.
 */
@Timeout(60)
class DeltaValueTests {

    @TempDir
    Path directory;

    private SQLEngine engine;

    private String table;

    /**
     * A Where answering {@code test} for each row's {@code id}.
     */
    private static Mutations.Where ids(final Predicate<Long> test) {
        return rows -> {
            final var answers = new ArrayList<Boolean>(rows.size());
            for (final var id : rows.column(rows.schema().index("id")).values()) {
                answers.add(test.test((Long) id));
            }
            return BoolColumn.of("where", answers);
        };
    }

    /**
     * Writes a table of {@code values} at {@code path}, with the {@code deletionVectors} feature when asked.
     */
    private static void prepare(final String path, final boolean vectors, final int... values) {
        final var all = vectors ? IntStream.concat(IntStream.of(values), IntStream.of(99)).toArray() : values;
        write(path, DMLTests.rows(all));
        if (vectors) {
            // Turning vectors on, then deleting an extra row, is what enables the feature.
            VectorRuleTests.vectors(LOCAL, Location.file(path));
            assertEquals(OptionalLong.of(2), ok(new DeltaMutations(LOCAL, Location.file(path), DeltaOptions.defaults())
                    .delete(ids(id -> id == 99), null)));
        }
    }

    @BeforeEach
    void setup() {
        engine = writable();
        table = directory.resolve("tbl").toString();
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @Test
    void testBothStrategiesGiveTheSameRows() {
        assertEquals(strategy("plain", false), strategy("vectors", true));
    }

    /**
     * The rows after a series of UPDATE statements, by one strategy.
     */
    private List<String> strategy(final String name, final boolean vectors) {
        final var path = directory.resolve(name).toString();
        prepare(path, vectors, IntStream.range(0, 12).toArray());
        final var statements = List.of(
                "UPDATE {t} SET name = CASE WHEN id > 5 THEN 'big' ELSE 'small' END WHERE p = 1",
                "UPDATE {t} SET name = UPPER(name) WHERE id % 2 = 0",
                "UPDATE {t} SET name = COALESCE(NULL, 'z'), p = p * 2 + id WHERE id BETWEEN 3 AND 7",
                "UPDATE {t} SET p = 0 WHERE id > 100",
                "UPDATE {t} SET p = 1 WHERE name = NULL",
                "UPDATE {t} SET p = p + 1");
        for (var index = 0; index < statements.size(); index++) {
            ok(engine.execute(statements.get(index).replace("{t}", "'" + path + "'")));
            // The first statement shows the strategy (the last, with no WHERE, rewrites files whole in both).
            if (index == 0) {
                final var snapshot = ok(new DeltaLog(LOCAL, Location.file(path)).snapshot(null, null));
                assertEquals(vectors, snapshot.files().stream().anyMatch(file -> file.vector() != null));
            }
        }
        return DMLTests.maps(read(path));
    }

    // Batch UPDATE under both write strategies

    @Nested
    class SQLUPDATEOverADecimalColumn {

        @BeforeEach
        void setup() {
            // 1.50, 2.50, 3.75 at scale 2.
            write(table, table(List.of(Field.of("id", DataType.INT64, false), Field.decimal("price", 10, 2)
                    .withNullable(false)), row(1L, BigInteger.valueOf(150)), row(2L, BigInteger.valueOf(250)),
                    row(3L, BigInteger.valueOf(375))));
        }

        private Map<Long, Object> prices() {
            return by(table, "price");
        }

        private List<Object> ids() {
            return read(table).column("id").value().orElseThrow().values().stream().sorted().map(o -> o).toList();
        }

        @Test
        void testWHEREPriceLiteralMatchesByValue() {
            ok(engine.execute("UPDATE '" + table + "' SET id = 99 WHERE price = 1.50"));
            assertEquals(List.of(2L, 3L, 99L), ids());
        }

        @Test
        void testWHEREPriceLiteralComparesByValue() {
            ok(engine.execute("UPDATE '" + table + "' SET id = 99 WHERE price < 2.00"));
            assertEquals(List.of(2L, 3L, 99L), ids());
        }

        @Test
        void testSETPricePrice1KeepsExactScale() {
            ok(engine.execute("UPDATE '" + table + "' SET price = price + 1 WHERE id = 1"));
            assertEquals(Map.of(1L, new Decimal(BigInteger.valueOf(250), 2), 2L, new Decimal(BigInteger.valueOf(250),
                    2), 3L, new Decimal(BigInteger.valueOf(375), 2)), prices());
        }

        @Test
        void testSETDecimalDivisionFailsLoudNotRoundedStorage() {
            failsWith(engine.execute("UPDATE '" + table + "' SET price = price / 3 WHERE id = 1"), Kind.INVALID);
            // Nothing was committed.
            assertEquals(new Decimal(BigInteger.valueOf(150), 2), prices().get(1L));
        }

        @Test
        void testSETDecimalIntLiteralStoresTheExactValue() {
            // An integer is exact in a decimal column; it must store, not fail loud like a lossy float division.
            ok(engine.execute("UPDATE '" + table + "' SET price = 20 WHERE id = 1"));
            assertEquals(new Decimal(BigInteger.valueOf(2000), 2), prices().get(1L));
        }

        @Test
        void testSETDecimalIntArithmeticStoresExactlyAtColumnScale() {
            ok(engine.execute("UPDATE '" + table + "' SET price = 2 + 3 WHERE id = 1"));
            assertEquals(new Decimal(BigInteger.valueOf(500), 2), prices().get(1L));
        }

        @Test
        void testINSERTAnIntIntoADecimalColumnStoresTheExactValue() {
            ok(engine.execute("INSERT INTO '" + table + "' VALUES (4, 20)"));
            assertEquals(new Decimal(BigInteger.valueOf(2000), 2), prices().get(4L));
        }
    }

    @Nested
    class SQLUPDATEOverAnIntegerOrFloatColumn {

        /**
         * An integer column's value as a {@code long}, whatever its width.
         */
        private static long number(final Object value) {
            return ((Number) value).longValue();
        }

        @BeforeEach
        void setup() {
            write(table, table(List.of(Field.of("id", DataType.INT64, false), Field.of("salary", DataType.INT16,
                    false), Field.of("score", DataType.FLOAT64, false)), row(1L, (short) 10000, 1.5),
                    row(2L, (short) 20000, 2.5)));
        }

        // A SET value must have its column's type.
        @Test
        void testADecimalResultNeedsACASTIntoAnIntegerColumn() {
            failsWith(engine.execute("UPDATE '" + table + "' SET salary = salary * 1.05 WHERE id = 1"), Kind.INVALID);
            ok(engine.execute("UPDATE '" + table + "' SET salary = CAST(salary * 1.05 AS SMALLINT) WHERE id = 1"));
            assertEquals(10500L, number(by(table, "salary").get(1L)));
        }

        @Test
        void testACASTRoundsAFractionalResultHalfAwayFromZero() {
            ok(engine.execute("UPDATE '" + table + "' SET salary = CAST(salary + 0.5 AS SMALLINT) WHERE id = 2"));
            assertEquals(20001L, number(by(table, "salary").get(2L)));
        }

        @Test
        void testADoubleResultNeedsACASTIntoAnIntegerColumn() {
            failsWith(engine.execute("UPDATE '" + table + "' SET salary = salary * 1.5e0 WHERE id = 1"), Kind.INVALID);
            ok(engine.execute("UPDATE '" + table + "' SET salary = CAST(salary * 1.5e0 AS SMALLINT) WHERE id = 1"));
            assertEquals(15000L, number(by(table, "salary").get(1L)));
        }

        @Test
        void testAnIntegerResultIsStoredInAFloatColumn() {
            ok(engine.execute("UPDATE '" + table + "' SET score = 2 WHERE id = 1"));
            assertEquals(2.0, by(table, "score").get(1L));
        }

        @Test
        void testAResultOutsideTheColumnTypeFailsAndCommitsNothing() {
            failsWith(engine.execute("UPDATE '" + table + "' SET salary = salary * 2 WHERE id = 2"), Kind.INVALID);
            assertEquals(20000L, number(by(table, "salary").get(2L)));
        }
    }

    @Nested
    class BatchUPDATE {

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        void testSQLSETRunsOnlyOnTheRowsWHERESelects(final boolean vectors) {
            prepare(table, vectors, 1, 2, 3);
            // On any row but id 1 the product overflows, which is an error.
            ok(engine.execute("UPDATE '" + table + "' SET p = id * 9223372036854775807 WHERE id = 1"));
            assertEquals(Map.of(1L, Long.MAX_VALUE, 2L, 2L, 3L, 0L), by(table, "p"));
        }
    }

    @Nested
    class Skipping {

        @Test
        void testSQLFillsTheReadsFromWHERE() {
            final Set<String> opened = ConcurrentHashMap.newKeySet();
            final Fault fault = (operation, location) -> {
                if (operation == Fault.Operation.OPEN && location.toString().endsWith(".parquet")) {
                    opened.add(location.toString());
                }
                return Optional.empty();
            };
            final var memory = new MemoryStorage(fault);
            final var lake = Location.parse("mem://lake").value();
            final var at = lake.child("t").value();
            // Three files, of ids 0 to 9, 10 to 19 and 20 to 29.
            final var writer = new DeltaWriter(DeltaOptions.defaults());
            for (final var start : List.of(0, 10, 20)) {
                ok(writer.write(memory, at, DMLTests.rows(IntStream.range(start, start + 10).toArray())));
            }
            opened.clear();
            try (var mounted = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(memory, lake)))
                    .readOnly(false).build()))) {
                ok(mounted.execute("DELETE FROM 't' WHERE id >= 25 AND name <> 'x'"));
            }
            assertEquals(1, opened.size(), opened.toString());
            final var left = ok(new DeltaReader(DeltaOptions.defaults()).read(memory, at, ScanOptions.defaults()));
            assertEquals(LongStream.range(0, 25).boxed().toList(),
                    left.column("id").value().orElseThrow().values().stream()
                            .map(Long.class::cast).sorted().toList());
        }
    }
}
