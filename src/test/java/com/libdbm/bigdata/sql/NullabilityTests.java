package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Which results may be NULL, as {@code LogicalExpression.nullable} and the join and spill schemas decide it,
 * and the answers that rest on it: a TRY_CAST and a CASE whose THEN is NULL, read through VALUES (whose columns take
 * their nullability from the expressions'), an aggregate, an outer join's padded side, and a STRING_SPLIT list
 * written to Parquet. A spilled run's nullable fields are {@code SpillTests}' and {@code WindowSpillTests}'.
 */
class NullabilityTests {

    private SQLEngine engine;

    private static LogicalExpression.Column column(final String name) {
        return new LogicalExpression.Column(name, null, DataType.INT64, false);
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
    void testATryCastThatFailsInValuesIsNull() {
        // A TRY_CAST that fails is NULL, which VALUES takes, as DuckDB answers.
        final var table = ok(engine.execute("SELECT * FROM (VALUES (TRY_CAST('x' AS DATE))) v(d)"));
        assertEquals(Collections.singletonList((Object) null), table.column("d").value().orElseThrow().values());
        assertTrue(table.schema().fields().getFirst().nullable());
    }

    @Test
    void testACaseWhoseThenIsNullInValuesIsNull() {
        final var table = ok(engine.execute("SELECT * FROM (VALUES (CASE WHEN 1 = 1 THEN NULL ELSE 5 END)) v(d)"));
        assertEquals(Collections.singletonList((Object) null), table.column("d").value().orElseThrow().values());
    }

    @Test
    void testATryCastIsNullableOverANonNullOperand() {
        final var cast = new LogicalExpression.Cast(column("a"), DataType.DATE, null, null, true);
        assertTrue(cast.nullable());
        assertFalse(new LogicalExpression.Cast(column("a"), DataType.DATE, null, null, false).nullable());
    }

    @Test
    void testACaseIsNullableWhenAThenIs() {
        final var when = new LogicalExpression.Case.When(column("a"), new LogicalExpression.Literal(null,
                DataType.INT64));
        assertTrue(new LogicalExpression.Case(List.of(when), column("b")).nullable());
        final var plain = new LogicalExpression.Case.When(column("a"), column("c"));
        assertFalse(new LogicalExpression.Case(List.of(plain), column("b")).nullable());
    }

    @Test
    void testEveryAggregateButCOUNTIsNullable() {
        final var max = new LogicalExpression.Aggregate.Function("MAX", DataType.INT64);
        final var count = new LogicalExpression.Aggregate.Function("COUNT", DataType.INT64);
        assertTrue(new LogicalExpression.Aggregate(max, column("a"), false, null).nullable());
        assertFalse(new LogicalExpression.Aggregate(count, column("a"), false, null).nullable());
    }

    @Test
    void testAnOuterJoinMarksItsPaddedSideNullable() {
        final var left = new LogicalPlan.Scan("l", null, new Schema(List.of(Field.of("a", DataType.INT64, false))));
        final var right = new LogicalPlan.Scan("r", null, new Schema(List.of(Field.of("b", DataType.INT64, false))));
        final var cases = Map.of(LogicalPlan.Join.Type.INNER, List.of(false, false), LogicalPlan.Join.Type.CROSS,
                List.of(false, false), LogicalPlan.Join.Type.LEFT, List.of(false, true), LogicalPlan.Join.Type.RIGHT,
                List.of(true, false), LogicalPlan.Join.Type.FULL, List.of(true, true));
        for (final var entry : cases.entrySet()) {
            final var schema = new LogicalPlan.Join(left, right, entry.getKey(), null, null, null).schema();
            assertEquals(entry.getValue(), schema.fields().stream().map(Field::nullable).toList(),
                    entry.getKey()::toString);
        }
    }

    @Test
    void testAStringSplitListWritesToParquetAndReadsBack(@TempDir final Path directory) {
        final var table = ok(engine.execute("SELECT STRING_SPLIT('a,b', ',') s"));
        assertEquals(List.of(Field.of("element", DataType.STRING)), table.schema().fields().getFirst().children());
        final var path = CTETests.parquet(directory.resolve("split.parquet"), table);
        final var back = ok(new ParquetReader(ParquetOptions.defaults()).read(new LocalStorage(), Location.file(path),
                ScanOptions.defaults()));
        assertEquals(List.of(List.of("a", "b")), back.column("s").value().orElseThrow().values());
    }
}
