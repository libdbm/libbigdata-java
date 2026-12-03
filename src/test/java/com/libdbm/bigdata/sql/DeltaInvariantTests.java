package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaLog;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.InvariantEvaluator;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static com.libdbm.bigdata.sql.DeltaSQLTests.LOCAL;
import static com.libdbm.bigdata.sql.DeltaSQLTests.by;
import static com.libdbm.bigdata.sql.DeltaSQLTests.row;
import static com.libdbm.bigdata.sql.DeltaSQLTests.table;
import static com.libdbm.bigdata.sql.DeltaSQLTests.version;
import static com.libdbm.bigdata.sql.DeltaSQLTests.writable;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The engine passes its {@link SQLInvariantEvaluator} in the {@code Context}, so SQL INSERT, UPDATE and MERGE on a
 * Delta table declaring {@code delta.invariants} check every row they write before the commit, a violation INVALID
 * with nothing committed. Each table's {@code id} declares {@code id > 0}.
 */
@Timeout(60)
class DeltaInvariantTests {

    @TempDir
    Path directory;

    private SQLEngine engine;

    private String table;

    /**
     * The rows of {@code id} 1 and 2, with {@code name}, {@code id > 0} declared on {@code id}.
     */
    @BeforeEach
    void setup() {
        engine = writable();
        table = directory.resolve("tbl").toString();
        final var id = Field.of("id", DataType.INT64, false).withMetadata(Map.of("delta.invariants",
                "{\"expression\":{\"expression\":\"id > 0\"}}"));
        final var rows = table(List.of(id, Field.of("name", DataType.STRING, false)), row(1L, "a"), row(2L, "b"));
        ok(new DeltaWriter(DeltaOptions.builder().invariants(new SQLInvariantEvaluator()).build()).write(LOCAL,
                Location.file(table), rows));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * The INVALID message for {@code count} rows failing {@code id > 0}.
     */
    private String violated(final long count) {
        return "Delta invariant violated on " + Location.file(table) + ": " + count + " row(s) fail \"id > 0\" "
                + "(declared by column \"id\"): no data was committed";
    }

    private Map<Long, Object> names() {
        return by(table, "name");
    }

    private int versions() {
        return ok(new DeltaLog(LOCAL, Location.file(table)).versions()).size();
    }

    /**
     * A Parquet file of {@code rows} beside the table, as a MERGE source.
     */
    private String source(final Table rows) {
        final var path = directory.resolve("source.parquet").toString();
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(path), rows));
        return path;
    }

    @Test
    void testASatisfyingINSERTCommits() {
        assertEquals(1, version(ok(engine.execute("INSERT INTO '" + table + "' VALUES (3, 'c')"))));
        assertEquals(Map.of(1L, "a", 2L, "b", 3L, "c"), names());
    }

    @Test
    void testAViolatingINSERTIsInvalidAndCommitsNothing() {
        final var error = failsWith(engine.execute("INSERT INTO '" + table + "' VALUES (3, 'c'), (0, 'z')"),
                Kind.INVALID);
        assertEquals(violated(1), error.message());
        assertEquals(1, versions());
    }

    @Test
    void testASatisfyingUPDATECommits() {
        ok(engine.execute("UPDATE '" + table + "' SET id = id + 10 WHERE id = 1"));
        assertEquals(Map.of(11L, "a", 2L, "b"), names());
    }

    @Test
    void testAViolatingUPDATEIsInvalidAndCommitsNothing() {
        final var error = failsWith(engine.execute("UPDATE '" + table + "' SET id = id - 2"), Kind.INVALID);
        assertEquals(violated(2), error.message());
        assertEquals(1, versions());
        assertEquals(Map.of(1L, "a", 2L, "b"), names());
    }

    @Test
    void testAViolatingMERGEUpdateIsInvalidAndCommitsNothing() {
        final var path = source(table(List.of(Field.of("id", DataType.INT64, false), Field.of("name",
                DataType.STRING, false)), row(1L, "x")));
        final var error = failsWith(engine.execute("MERGE INTO '" + table + "' t USING '" + path + "' s "
                + "ON t.id = s.id WHEN MATCHED THEN UPDATE SET id = 0"), Kind.INVALID);
        assertEquals(violated(1), error.message());
        assertEquals(1, versions());
    }

    @Test
    void testAViolatingMERGEInsertIsInvalidAndCommitsNothing() {
        final var path = source(table(List.of(Field.of("id", DataType.INT64, false), Field.of("name",
                DataType.STRING, false)), row(-1L, "x")));
        final var error = failsWith(engine.execute("MERGE INTO '" + table + "' t USING '" + path + "' s "
                + "ON t.id = s.id WHEN NOT MATCHED THEN INSERT *"), Kind.INVALID);
        assertEquals(violated(1), error.message());
        assertEquals(1, versions());
    }

    @Test
    void testASatisfyingMERGECommits() {
        final var path = source(table(List.of(Field.of("id", DataType.INT64, false), Field.of("name",
                DataType.STRING, false)), row(2L, "y"), row(3L, "z")));
        ok(engine.execute("MERGE INTO '" + table + "' t USING '" + path + "' s ON t.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"));
        assertEquals(Map.of(1L, "a", 2L, "y", 3L, "z"), names());
    }

    @Test
    void testAnEvaluatorInTheEngineContextIsUsedInsteadOfTheEngines() {
        final var calls = new AtomicInteger();
        final InvariantEvaluator counting = (rows, predicate) -> {
            calls.incrementAndGet();
            return Result.ok(0L);
        };
        try (var own = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true)
                .context(Context.of(counting)).build()))) {
            ok(own.execute("INSERT INTO '" + table + "' VALUES (0, 'z')"));
        }
        assertEquals(1, calls.get());
        assertEquals(Map.of(0L, "z", 1L, "a", 2L, "b"), names());
    }
}
