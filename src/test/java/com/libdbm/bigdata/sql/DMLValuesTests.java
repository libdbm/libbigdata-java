package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.List;

import static com.libdbm.bigdata.sql.DeltaSQLTests.LOCAL;
import static com.libdbm.bigdata.sql.DeltaSQLTests.row;
import static com.libdbm.bigdata.sql.DeltaSQLTests.table;
import static com.libdbm.bigdata.sql.DeltaSQLTests.writable;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * DML values on Delta and Iceberg. A SET value must have its column's type, as INSERT requires, so text or a decimal
 * into a BIGINT column is INVALID and writes nothing, while the numeric widening INSERT accepts is still accepted.
 * DML values are converted to the target column's type and scale, a decimal literal keeping its scale, a decimal
 * into a DOUBLE column converting and a DATE literal stored, through INSERT, UPDATE SET and MERGE.
 */
@Timeout(60)
class DMLValuesTests {

    @TempDir
    Path directory;

    private SQLEngine engine;

    private String path;

    @BeforeEach
    void setup() {
        engine = writable();
        path = directory.resolve("t").toString();
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * Creates the table: one row of a non-nullable int64 id and a NULL decimal(10,2), float64 and date.
     */
    private void create(final String format) {
        final Table seed = table(List.of(Field.of("id", DataType.INT64, false),
                Field.decimal("price", 10, 2).withNullable(true), Field.of("ratio", DataType.FLOAT64),
                Field.of("day", DataType.DATE)), row(1L, null, null, null));
        if (format.equals("Delta")) {
            ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, Location.file(path), seed));
        } else {
            ok(new IcebergWriter(IcebergOptions.defaults()).write(LOCAL, Location.file(path), seed));
        }
    }

    /**
     * Each row as {@code id price ratio day}.
     */
    private List<String> rows() {
        return JoinTests.values(engine, "SELECT id, price, ratio, day FROM '" + path + "' ORDER BY id").stream()
                .map(row -> row.getFirst() + " " + row.get(1) + " " + row.get(2) + " "
                        + (row.get(3) == null ? "null" : row.get(3).toString().substring(0, 10)))
                .toList();
    }

    @ParameterizedTest
    @ValueSource(strings = {"Delta", "Iceberg"})
    void testINSERTKeepsADecimalLiteralsScaleConvertsADecimalIntoDOUBLEAndStoresADATELiteral(final String format) {
        create(format);
        ok(engine.execute("INSERT INTO '" + path + "' VALUES (2, 1.5, 2.25, DATE '2024-01-02')"));
        assertEquals(List.of("1 null null null", "2 1.50 2.25 2024-01-02"), rows());
    }

    @ParameterizedTest
    @ValueSource(strings = {"Delta", "Iceberg"})
    void testINSERTOfADecimalNeedingMoreScaleThanTheColumnHasIsASchemaError(final String format) {
        create(format);
        failsWith(engine.execute("INSERT INTO '" + path + "' (id, price) VALUES (3, 1.234)"), Kind.SCHEMA);
    }

    @ParameterizedTest
    @ValueSource(strings = {"Delta", "Iceberg"})
    void testUPDATESETConvertsTheSameWay(final String format) {
        create(format);
        ok(engine.execute("UPDATE '" + path + "' SET price = 7.5, ratio = 0.5, day = DATE '2024-02-29' WHERE id = 1"));
        assertEquals(List.of("1 7.50 0.5 2024-02-29"), rows());
    }

    @ParameterizedTest
    @ValueSource(strings = {"Delta", "Iceberg"})
    void testMERGEUPDATESETAndINSERTConvertTheSameWay(final String format) {
        create(format);
        ok(engine.execute("MERGE INTO '" + path + "' t USING (SELECT 1 AS id, 3.5 AS price, 4.75 AS ratio, "
                + "DATE '2024-03-02' AS day UNION ALL SELECT 4, 3.5, 4.75, DATE '2024-03-02') s ON t.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET price = 2.5, ratio = 1.25, day = DATE '2024-03-01' "
                + "WHEN NOT MATCHED THEN INSERT *"));
        assertEquals(List.of("1 2.50 1.25 2024-03-01", "4 3.50 4.75 2024-03-02"), rows());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"Delta|UPDATE '@' SET id = 'x'", "Delta|UPDATE '@' SET id = 2.5",
            "Delta|MERGE INTO '@' t USING (SELECT 1 AS k) s ON t.id = s.k WHEN MATCHED THEN UPDATE SET id = 'x'",
            "Iceberg|UPDATE '@' SET id = 'x'", "Iceberg|UPDATE '@' SET id = 2.5",
            "Iceberg|MERGE INTO '@' t USING (SELECT 1 AS k) s ON t.id = s.k WHEN MATCHED THEN UPDATE SET id = 'x'"})
    void testOfTextIntoABIGINTColumnIsInvalidAndWritesNothing(final String format, final String sql) {
        create(format);
        failsWith(engine.execute(sql.replace("@", path)), Kind.INVALID);
        assertEquals(List.of("1 null null null"), rows());
    }

    @ParameterizedTest
    @ValueSource(strings = {"Delta", "Iceberg"})
    void testNumericWideningINSERTAcceptsIsStillAccepted(final String format) {
        create(format);
        ok(engine.execute("UPDATE '" + path + "' SET id = 7, ratio = 3, price = 4"));
        assertEquals(List.of("7 4.00 3.0 null"), rows());
    }
}
