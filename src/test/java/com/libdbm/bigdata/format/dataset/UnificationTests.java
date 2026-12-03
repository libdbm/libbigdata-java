package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.arrow.ArrowWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static com.libdbm.bigdata.format.dataset.DiscoveryTests.LOCAL;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.READER;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.parquet;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.read;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.values;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Schema unification across files: a union of fields with null-fill, a type conflict, decimals of other scales,
 * nested Parquet columns, integer widening, files with no rows, other type conflicts, and a NULL field yielding to a
 * concrete type.
 */
class UnificationTests {

    /**
     * One column {@code name} of {@code field}'s type holding {@code values}.
     */
    static Table column(final Field field, final Object... values) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var value : values) {
            final var row = new HashMap<String, Object>();
            row.put(field.name(), value);
            rows.add(row);
        }
        return ok(Table.rows("t", rows, new Schema(List.of(field))));
    }

    /**
     * A dataset whose files hold no rows is an empty table of the unified schema, partition columns included.
     */
    @Test
    void testADatasetOfFilesWithNoRowsReadsAsItsUnifiedSchema(@TempDir final Path directory) {
        parquet(directory.resolve("k=1/a.parquet"), column(Field.of("a", DataType.INT64)));
        parquet(directory.resolve("k=2/b.parquet"), column(Field.of("b", DataType.STRING)));
        final var table = read(directory);
        assertEquals(0, table.size());
        assertEquals(List.of(Field.of("a", DataType.INT64), Field.of("k", DataType.INT64),
                Field.of("b", DataType.STRING)), table.schema().fields());
    }

    /**
     * An integer and a float across files conflict (DuckDB widens to DOUBLE), and so do nested fields of other
     * shapes.
     */
    @Test
    void testOtherTypeDifferencesConflict(@TempDir final Path directory) {
        parquet(directory.resolve("n/a.parquet"), column(Field.of("x", DataType.INT64), 1L));
        parquet(directory.resolve("n/b.parquet"), column(Field.of("x", DataType.FLOAT64), 1.5));
        failsWith(READER.read(LOCAL, Location.file(directory.resolve("n").toString()), ScanOptions.defaults()),
                Kind.SCHEMA, "Incompatible types for column \"x\" across dataset files: int64 vs float64");
        parquet(directory.resolve("s/a.parquet"), column(Field.nested("s", DataType.STRUCT,
                List.of(Field.of("a", DataType.INT64))), Map.of("a", 1L)));
        parquet(directory.resolve("s/b.parquet"), column(Field.nested("s", DataType.STRUCT,
                List.of(Field.of("b", DataType.STRING))), Map.of("b", "x")));
        failsWith(READER.read(LOCAL, Location.file(directory.resolve("s").toString()), ScanOptions.defaults()),
                Kind.SCHEMA, "Incompatible struct shapes for column \"s\" across dataset files (nested children "
                        + "differ)");
    }

    /**
     * A NULL field yields to the first concrete type, so a file whose column is
     * of the NULL type, sorted first, reads under a later file's int64.
     */
    @Test
    void testANullFieldYieldsToTheFirstConcreteType(@TempDir final Path directory) {
        final var writer = new ArrowWriter(ArrowOptions.defaults());
        ok(writer.write(LOCAL, Location.file(directory.resolve("a.arrow").toString()),
                column(Field.of("x", DataType.NULL), (Object) null)));
        ok(writer.write(LOCAL, Location.file(directory.resolve("b.arrow").toString()),
                column(Field.of("x", DataType.INT64), 7L)));
        final var table = read(directory);
        assertEquals(List.of(Field.of("x", DataType.INT64)), table.schema().fields());
        assertEquals(Arrays.asList(null, 7L), values(table, "x"));
    }

    @Nested
    class SchemaUnificationAcrossHeterogeneousFiles {

        @Test
        void testUnionOfFieldsWithNullFill(@TempDir final Path directory) {
            parquet(directory.resolve("u/a.parquet"), column(Field.of("a", DataType.INT64, false), 1L, 2L));
            parquet(directory.resolve("u/b.parquet"), column(Field.of("b", DataType.STRING, false), "x", "y"));
            final var table = read(directory.resolve("u"));
            assertEquals(4, table.size());
            assertEquals(List.of("a", "b"), table.schema().names());
            // a.parquet sorts before b.parquet, so its rows come first.
            assertEquals(Arrays.asList(1L, 2L, null, null), values(table, "a"));
            assertEquals(Arrays.asList(null, null, "x", "y"), values(table, "b"));
        }
    }

    @Nested
    class SchemaUnificationRejectsTypeConflicts {

        @Test
        void testSameNamedColumnWithADifferentTypeAcrossFilesThrows(@TempDir final Path directory)
                throws IOException {
            Files.writeString(directory.resolve("a.csv"), "n\n1\n2\n");
            Files.writeString(directory.resolve("b.csv"), "n\nhello\nworld\n");
            failsWith(READER.read(LOCAL, Location.file(directory.toString()), ScanOptions.defaults()), Kind.SCHEMA,
                    "Incompatible types for column \"n\" across dataset files: int64 vs string");
        }
    }

    @Nested
    class DatasetUnionEdgeCases {

        /**
         * A table of {@code amt} decimal(10, {@code scale}) holding {@code unscaled}.
         */
        private static Table decimal(final int scale, final long unscaled) {
            return column(Field.decimal("amt", 10, scale).withNullable(false),
                    new Decimal(BigInteger.valueOf(unscaled), scale));
        }

        /**
         * Each row's tags and info by its id.
         */
        private static Map<Object, Object> by(final List<Map<String, Object>> rows) {
            final var out = new HashMap<Object, Object>();
            for (final var row : rows) {
                out.put(row.get("id"), Map.of("tags", row.get("tags"), "info", row.get("info")));
            }
            return out;
        }

        private static List<String> shape(final Schema schema) {
            return schema.fields().stream().map(field -> field.name() + ":" + field.type()).toList();
        }

        @Test
        void testCrossScaleDecimalPartitionsRescaleNotReinterpret(@TempDir final Path directory) {
            parquet(directory.resolve("f1.parquet"), decimal(2, 150));
            parquet(directory.resolve("f2.parquet"), decimal(3, 1500));
            final var table = read(directory);
            assertEquals(3, table.schema().field("amt").orElseThrow().scale());
            assertEquals(Set.of("1.500"), table.rows().stream().map(row -> row.get("amt").toString())
                    .collect(Collectors.toSet()));
            assertEquals(Set.of("1.500"), StreamingTests.batches(directory, Scan.BATCH).stream()
                    .flatMap(batch -> batch.rows().stream()).map(row -> row.get("amt").toString())
                    .collect(Collectors.toSet()));
        }

        @Test
        void testNestedParquetRoundTripsThroughDatasetWasNullFilled(@TempDir final Path directory) {
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false),
                    Field.nested("tags", DataType.LIST, List.of(Field.of("element", DataType.INT64))),
                    Field.nested("info", DataType.STRUCT, List.of(Field.of("a", DataType.INT64),
                            Field.of("b", DataType.STRING)))));
            final var first = Map.of("id", 1L, "tags", List.of(1L, 2L), "info",
                    Map.of("a", 1L, "b", "x"));
            final var second = Map.of("id", 2L, "tags", List.of(3L), "info",
                    Map.of("a", 2L, "b", "y"));
            final var file = directory.resolve("nested.parquet");
            parquet(file, ok(Table.rows("t", List.of(first, second), schema)));
            final var location = Location.file(file.toString());
            // The metadata schema equals the streamed batch's schema.
            final var meta = ok(ok(Formats.installed().open(LOCAL, location, Context.empty())).schema())
                    .orElseThrow();
            final var batch = ok(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, location,
                    ScanOptions.defaults()));
            assertEquals(shape(batch.schema()), shape(meta));
            final var expected = Map.of(1L, Map.of("tags", first.get("tags"), "info", first.get("info")),
                    2L, Map.of("tags", second.get("tags"), "info", second.get("info")));
            assertEquals(expected, by(read(directory).rows()));
            assertEquals(expected, by(StreamingTests.batches(directory, Scan.BATCH).stream()
                    .flatMap(table -> table.rows().stream()).toList()));
        }
    }

    @Nested
    class ADataset {

        @TempDir
        Path directory;

        @Test
        void testWidensInt32AndInt64AcrossFiles() {
            parquet(directory.resolve("d/a.parquet"), column(Field.of("v", DataType.INT32), 1));
            parquet(directory.resolve("d/b.parquet"), column(Field.of("v", DataType.INT64), 1L << 40));
            final var table = read(directory.resolve("d"));
            assertEquals(DataType.INT64, table.schema().field("v").orElseThrow().type());
            assertEquals(List.of(1L, 1L << 40), values(table, "v").stream().sorted().toList());
        }

        @Test
        void testUnionsItsFilesDecimals() {
            parquet(directory.resolve("a.parquet"), column(Field.decimal("d", 5, 2), new Decimal(BigInteger.ONE, 2)));
            parquet(directory.resolve("b.parquet"), column(Field.decimal("d", 10, 0), new Decimal(BigInteger.ONE, 0)));
            final var field = read(directory).schema().field("d").orElseThrow();
            assertEquals(List.of(12, 2), List.of(field.precision(), field.scale()));
        }
    }
}
