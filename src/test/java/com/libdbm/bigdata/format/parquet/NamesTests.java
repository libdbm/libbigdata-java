package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A Parquet schema that repeats a top-level name reads it renamed as DuckDB renames it, compared ignoring case
 * ({@code Schema.deduplicate}), on every read path. {@code parquet/duplicate_names.parquet} is pyarrow's: columns
 * {@code a} (int64), {@code a} (string) and {@code A} (double).
 */
class NamesTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final String FIXTURE = "parquet/duplicate_names.parquet";

    private static Map<String, Object> row(final Object... pairs) {
        final var out = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            out.put((String) pairs[i], pairs[i + 1]);
        }
        return out;
    }

    @Test
    void testAParquetFileWithARepeatedNameReadsRenamed() {
        final var location = Chunks.fixture(FIXTURE);
        final var table = ok(ok(DataFrame.read(LOCAL, location, ParquetOptions.defaults(), ScanOptions.defaults()))
                .execute());
        assertEquals(List.of(row("a", 1L, "a_1", "x", "A_2", 3.5), row("a", 2L, "a_1", "y", "A_2", 4.5)),
                table.rows());
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
            final var result = ok(engine.execute("SELECT a_1 FROM '" + location.path() + "' ORDER BY a"));
            assertEquals(List.of("x", "y"), result.column("a_1").value().orElseThrow().values());
        }
    }

    /**
     * The schema, a batched read, a projection and a filter see the renamed columns.
     */
    @Test
    void testTheRenamedNamesHoldOnEveryReadPath() {
        final var location = Chunks.fixture(FIXTURE);
        final var reader = new ParquetReader(ParquetOptions.defaults());
        final var names = List.of("a", "a_1", "A_2");
        assertEquals(names, ok(reader.schema(LOCAL, location, ScanOptions.defaults())).fields().stream()
                .map(Field::name).toList());
        final var batched = new ArrayList<Object>();
        try (var batches = reader.batches(LOCAL, location, 1, ScanOptions.defaults())) {
            batches.forEach(batch -> {
                final Table table = ok(batch);
                assertEquals(names, table.schema().names());
                batched.addAll(table.column("A_2").value().orElseThrow().values());
            });
        }
        assertEquals(List.of(3.5, 4.5), batched);
        final var projected = ok(reader.read(LOCAL, location, ScanOptions.builder().projection(List.of("A_2", "a_1"))
                .filter(RowFilter.compare("a_1", FilterOp.EQ, "y")).build()));
        assertEquals(List.of("a_1", "A_2"), projected.schema().names());
    }
}
