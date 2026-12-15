package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@code ALTER TABLE} on an engine's tables: a registered table and one {@code CREATE TABLE} made gain, lose and
 * rename columns, and are renamed; the forms the grammar refuses; and a name registered from a file or a lake table,
 * which ALTER changes no more than DML does, but whose registration RENAME TO renames when it is a lake table's. Ported
 * from Dart 4.0.0's {@code alter_test.dart}, where a view that reads the table refuses nothing here, as DROP TABLE
 * refuses nothing.
 */
class AlterTests {

    @TempDir
    Path directory;

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Table sql(final String text) {
        return ok(engine.execute(text));
    }

    /**
     * Each field's name and type.
     */
    private static Map<String, DataType> fields(final Table table) {
        final var fields = new LinkedHashMap<String, DataType>();
        table.schema().fields().forEach(field -> fields.put(field.name(), field.type()));
        return fields;
    }

    /**
     * The rows of {@code table}, a NULL kept.
     */
    private static List<Map<String, Object>> rows(final Table table) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < table.size(); i++) {
            rows.add(new HashMap<>(table.row(i)));
        }
        return rows;
    }

    private static Map<String, Object> row(final Object... pairs) {
        final var row = new HashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    private static Table ints() {
        return ok(Table.rows("r", List.of(Map.of("i", 1L, "s", "a"), Map.of("i", 2L, "s", "b")), new Schema(List.of(
                Field.of("i", DataType.INT64), Field.of("s", DataType.STRING)))));
    }

    /**
     * The two engine tables: {@code r} registered, {@code c} made by CREATE TABLE.
     */
    private void tables() {
        ok(engine.register("r", ints()));
        sql("CREATE TABLE c (i BIGINT, s VARCHAR)");
        sql("INSERT INTO c VALUES (1, 'a'), (2, 'b')");
    }

    @Test
    void testEachFormOnARegisteredAndACreatedTable() {
        tables();
        for (final var name : List.of("r", "c")) {
            assertEquals(List.of(Map.of("result", "ALTER TABLE " + name)), rows(sql("ALTER TABLE " + name
                    + " ADD COLUMN n INTEGER")));
            var table = sql("SELECT * FROM " + name + " ORDER BY i");
            assertEquals(List.of("i", "s", "n"), table.schema().names(), name);
            assertEquals(List.of(DataType.INT64, DataType.STRING, DataType.INT32), List.copyOf(fields(table).values()),
                    name);
            assertEquals(List.of(row("i", 1L, "s", "a", "n", null), row("i", 2L, "s", "b", "n", null)), rows(table),
                    name);
            // The new column takes values as any other does.
            sql("UPDATE " + name + " SET n = i * 10");
            sql("ALTER TABLE " + name + " DROP COLUMN s");
            sql("ALTER TABLE " + name + " RENAME COLUMN i TO k");
            sql("ALTER TABLE " + name + " RENAME TO " + name + "2");
            table = sql("SELECT * FROM " + name + "2 ORDER BY k");
            assertEquals(List.of("k", "n"), table.schema().names(), name);
            // A row gives an INTEGER value as a Long, as it gives every integer.
            assertEquals(List.of(row("k", 1L, "n", 10L), row("k", 2L, "n", 20L)), rows(table), name);
            failsWith(engine.execute("SELECT * FROM " + name), Kind.MISSING);
        }
    }

    @Test
    void testTheOptionalClausesAndTheRefusals() {
        tables();
        // No change where they apply.
        sql("ALTER TABLE r ADD COLUMN IF NOT EXISTS I BIGINT");
        sql("ALTER TABLE r DROP COLUMN IF EXISTS absent");
        sql("ALTER TABLE r RENAME s TO t");
        sql("ALTER TABLE r DROP t");
        assertEquals(List.of("i"), sql("SELECT * FROM r").schema().names());
        // Names compare regardless of case.
        failsWith(engine.execute("ALTER TABLE r ADD COLUMN I VARCHAR"), Kind.INVALID,
                "ALTER TABLE r: it has a column i; I names it too");
        failsWith(engine.execute("ALTER TABLE r DROP COLUMN absent"), Kind.INVALID,
                "ALTER TABLE r: it has no column absent");
        failsWith(engine.execute("ALTER TABLE r RENAME COLUMN absent TO x"), Kind.INVALID, "it has no column absent");
        failsWith(engine.execute("ALTER TABLE c RENAME COLUMN i TO S"), Kind.INVALID, "it has a column s; S names it");
        failsWith(engine.execute("ALTER TABLE r DROP COLUMN i"), Kind.INVALID,
                "ALTER TABLE r: i is its last column; a table keeps at least one");
        failsWith(engine.execute("ALTER TABLE r RENAME TO C"), Kind.INVALID, "ALTER TABLE r RENAME TO C: C is taken");
        failsWith(engine.execute("ALTER TABLE absent ADD COLUMN x INT"), Kind.MISSING, "Table not found: absent");
        assertEquals(List.of("i"), sql("SELECT * FROM r").schema().names());
        // A column renamed to its own name in another case takes the new case.
        sql("ALTER TABLE r RENAME COLUMN i TO I");
        assertEquals(List.of("I"), sql("SELECT * FROM r").schema().names());
    }

    @Test
    void testTheGrammarsRefusals() {
        tables();
        failsWith(engine.execute("ALTER TABLE r ADD COLUMN a.b INT"), Kind.UNSUPPORTED,
                "ALTER TABLE ADD COLUMN a.b: adding a nested field is not supported");
        failsWith(engine.execute("ALTER TABLE r ADD COLUMN n INT NOT NULL"), Kind.UNSUPPORTED,
                "ALTER TABLE ADD COLUMN n NOT NULL: an added column takes no NOT NULL");
        failsWith(engine.execute("ALTER TABLE r ADD COLUMN n INT DEFAULT 1"), Kind.UNSUPPORTED,
                "ALTER TABLE ADD COLUMN n DEFAULT: an added column takes no DEFAULT");
        failsWith(engine.execute("ALTER TABLE r ALTER COLUMN i TYPE INT"), Kind.UNSUPPORTED,
                "ALTER TABLE ALTER COLUMN i: changing a column is not supported");
        failsWith(engine.execute("ALTER TABLE r"), Kind.INVALID, "SQL Parse Error");
        failsWith(engine.execute("ALTER TABLE r SET TBLPROPERTIES ()"), Kind.INVALID, "SQL Parse Error");
        assertEquals(List.of("i", "s"), sql("SELECT * FROM r").schema().names());
    }

    @Test
    void testPropertiesAViewAndADataFrameAreRefused() {
        tables();
        failsWith(engine.execute("ALTER TABLE r SET TBLPROPERTIES ('k' = 'v')"), Kind.UNSUPPORTED,
                "ALTER TABLE r: an engine table has no TBLPROPERTIES; they are a Delta and Iceberg table's");
        failsWith(engine.execute("ALTER TABLE r UNSET TBLPROPERTIES ('k')"), Kind.UNSUPPORTED, "TBLPROPERTIES");
        sql("CREATE VIEW v AS SELECT i FROM r");
        failsWith(engine.execute("ALTER TABLE v ADD COLUMN x INT"), Kind.INVALID,
                "v is a view: ALTER TABLE changes a table");
        ok(engine.register("frame", DataFrame.of(ok(Table.rows("f", List.of(Map.of("i", 1L)))))));
        failsWith(engine.execute("ALTER TABLE frame ADD COLUMN x INT"), Kind.UNSUPPORTED,
                "frame is a registered DataFrame, which ALTER TABLE does not change");
    }

    /**
     * A view reads the table by name each time it runs, so a change refuses nothing, and the view reads the table as
     * it then is: a column it names that is gone fails its read, as DROP TABLE leaves it failing.
     */
    @Test
    void testAViewReadsTheTableAsItIsWhenItRuns() {
        tables();
        sql("CREATE VIEW v AS SELECT * FROM r");
        sql("CREATE VIEW w AS SELECT i FROM v");
        sql("ALTER TABLE r ADD COLUMN n INTEGER");
        assertEquals(List.of("i", "s", "n"), sql("SELECT * FROM v").schema().names());
        sql("ALTER TABLE r DROP COLUMN s");
        assertEquals(List.of(Map.of("i", 1L), Map.of("i", 2L)), rows(sql("SELECT i FROM w ORDER BY i")));
        sql("ALTER TABLE r RENAME COLUMN i TO k");
        failsWith(engine.execute("SELECT * FROM w"), Kind.INVALID);
        sql("ALTER TABLE r RENAME TO q");
        failsWith(engine.execute("SELECT * FROM v"), Kind.MISSING);
        assertEquals(List.of(Map.of("n", 2L)), rows(sql("SELECT count(*) AS n FROM q")));
    }

    @Test
    void testAReadOnlyEngineIsDenied() {
        try (var reader = ok(SQLEngine.open(EngineOptions.builder().build()))) {
            ok(reader.register("r", ints()));
            for (final var change : List.of("ADD COLUMN n INT", "DROP COLUMN s", "RENAME COLUMN s TO t",
                    "RENAME TO q", "SET TBLPROPERTIES ('k' = 'v')", "UNSET TBLPROPERTIES ('k')")) {
                failsWith(reader.execute("ALTER TABLE r " + change), Kind.DENIED,
                        "Access denied: AlterTableStatement on a read-only engine");
            }
            assertEquals(List.of("i", "s"), ok(reader.execute("SELECT * FROM r")).schema().names());
        }
    }

    @Test
    void testInATransactionTheChangeIsTheTransactions() {
        tables();
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("ALTER TABLE c ADD COLUMN n INTEGER"));
            ok(session.execute("ALTER TABLE r RENAME TO q"));
            assertEquals(List.of("i", "s", "n"), ok(session.execute("SELECT * FROM c")).schema().names());
            // Outside the transaction nothing has changed yet.
            assertEquals(List.of("i", "s"), sql("SELECT * FROM c").schema().names());
            ok(session.execute("ROLLBACK"));
            assertEquals(List.of("i", "s"), sql("SELECT * FROM c").schema().names());
            assertEquals(2, sql("SELECT * FROM r").size());
            ok(session.execute("BEGIN"));
            ok(session.execute("ALTER TABLE c ADD COLUMN n INTEGER"));
            ok(session.execute("COMMIT"));
        }
        assertEquals(List.of("i", "s", "n"), sql("SELECT * FROM c").schema().names());
    }

    /**
     * The bytes of every file under {@code root}, by path.
     */
    private static Map<String, byte[]> contents(final Path root) throws IOException {
        final var contents = new TreeMap<String, byte[]>();
        try (var files = Files.walk(root)) {
            for (final var file : files.filter(Files::isRegularFile).toList()) {
                contents.put(file.toString(), Files.readAllBytes(file));
            }
        }
        return contents;
    }

    /**
     * A name registered from a CSV file, read through it: no form changes it, RENAME TO included, as DML does not
     * change it.
     */
    @Test
    void testANameRegisteredFromAFileIsNotChanged() throws IOException {
        final var file = directory.resolve("f.csv");
        Files.writeString(file, "i,s\n1,a\n");
        ok(engine.register("f", Location.file(file.toString())));
        for (final var change : List.of("ADD COLUMN c INTEGER", "RENAME COLUMN s TO t", "DROP COLUMN s",
                "RENAME TO other")) {
            failsWith(engine.execute("ALTER TABLE f " + change), Kind.UNSUPPORTED, "f is registered from " + file
                    + ", which ALTER TABLE does not change; write the table by its path instead");
        }
        assertEquals("i,s\n1,a\n", Files.readString(file));
        assertEquals(List.of("i", "s"), sql("SELECT * FROM f").schema().names());
    }

    /**
     * A name registered from a Delta table: RENAME TO renames the registration, its files as they were, and any other
     * form is refused, naming the path to write instead (open question 1).
     */
    @Test
    void testRenameToRenamesALakeTablesRegistrationOnly() throws IOException {
        final var root = directory.resolve("delta");
        ok(new DeltaWriter(DeltaOptions.defaults()).write(new LocalStorage(), Location.file(root.toString()),
                ok(Table.rows("t", List.of(Map.of("i", 1L, "s", "a")), ints().schema()))));
        ok(engine.register("lake", Location.file(root.toString())));
        failsWith(engine.execute("ALTER TABLE lake ADD COLUMN c INTEGER"), Kind.UNSUPPORTED, "lake is registered from "
                + root + ", which ALTER TABLE does not change; write the table by its path instead");
        final var before = contents(root);
        assertEquals(List.of(Map.of("result", "ALTER TABLE lake")), rows(sql("ALTER TABLE lake RENAME TO renamed")));
        assertEquals(before.keySet(), contents(root).keySet());
        assertEquals(List.of(Map.of("i", 1L, "s", "a")), rows(sql("SELECT * FROM renamed")));
        failsWith(engine.execute("SELECT * FROM lake"), Kind.MISSING);
        // In a transaction the registration does not change, as DROP TABLE leaves it.
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            failsWith(session.execute("ALTER TABLE renamed RENAME TO again"), Kind.UNSUPPORTED,
                    "ALTER TABLE renamed RENAME TO in a transaction: renamed is attached from a table, and the "
                            + "engine's attachments change outside a transaction only");
        }
    }

    @Test
    void testALakeTableByPathIsNotAlteredInATransaction() throws IOException {
        final var root = directory.resolve("delta");
        ok(new DeltaWriter(DeltaOptions.defaults()).write(new LocalStorage(), Location.file(root.toString()),
                ok(Table.rows("t", List.of(Map.of("i", 1L, "s", "a")), ints().schema()))));
        final var before = contents(root);
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            failsWith(session.execute("ALTER TABLE '" + root + "' ADD COLUMN c INTEGER"), Kind.UNSUPPORTED,
                    "ALTER TABLE of the lake table " + root + " in a transaction is not supported: a schema change "
                            + "beside writes staged against the old schema is left for later");
            ok(session.execute("ROLLBACK"));
        }
        assertEquals(before.keySet(), contents(root).keySet());
        assertEquals(List.of(Map.of("version", 1L)), rows(sql("ALTER TABLE '" + root + "' ADD COLUMN c INTEGER")));
    }
}
