package org.libdbm.bigdata;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The layer rules, checked over the source tree: a format sits below the SQL layer, core below every other layer,
 * and the execution kernels ({@code sql/internal/Kernels.java} and {@code sql/internal/BinaryOperator.java}) below
 * the planner. Core's higher layers are {@code storage}, {@code scan}, {@code format}, {@code sql} and
 * {@code dataframe}.
 */
class LayerTests {

    private static final Path ROOT = Path.of("src/main/java/org/libdbm/bigdata");

    private static final Pattern IMPORT = Pattern.compile("^\\s*import\\s+(?:static\\s+)?org\\.libdbm\\.bigdata\\."
            + "([\\w.]+)\\s*;", Pattern.MULTILINE);

    /**
     * Each layer, by its path below {@link #ROOT}, and the packages it must not import. The dataset reaches the table
     * formats only through the {@code scan} registry; {@code scan} names no format, so its
     * {@code Source} and {@code Sink} are not sealed, and {@code DataFrame} reaches the formats only through those
     * options and its internal readers and writers.
     */
    private static final Map<String, List<String>> LAYERS = Map.of(
            "core/", List.of("storage", "scan", "format", "sql", "dataframe"),
            "scan/", List.of("format", "sql", "dataframe"),
            "dataframe/DataFrame.java", List.of("format"),
            "format/dataset/", List.of("format.delta", "format.iceberg"),
            "sql/internal/Kernels.java", List.of("sql.internal.planner"),
            "sql/internal/BinaryOperator.java", List.of("sql.internal.planner"));

    /**
     * The imports a layer rule allows all the same, by file: {@code DataFrame} names the two text formats' options
     * for its {@code csv(text, options)} and {@code json(text, options)} reads, and no reader or writer.
     */
    private static final Map<String, List<String>> ALLOWED = Map.of(
            "dataframe/DataFrame.java", List.of("format.csv.CSVOptions", "format.json.JSONOptions"));

    /**
     * Every Java file of the library, by its path below {@link #ROOT}.
     *
     * @return the paths, each with its source text
     */
    private static Map<String, String> library() {
        try (var paths = Files.walk(ROOT)) {
            final var sources = new TreeMap<String, String>();
            for (final var path : paths.filter(path -> path.toString().endsWith(".java")).toList()) {
                sources.put(ROOT.relativize(path).toString().replace('\\', '/'), Files.readString(path));
            }
            return sources;
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * Whether the imported name {@code target} is the package {@code layer} or within it.
     *
     * @param target the imported name, below {@code org.libdbm.bigdata}
     * @param layer  the package, below {@code org.libdbm.bigdata}
     * @return whether it is
     */
    private static boolean within(final String target, final String layer) {
        return target.equals(layer) || target.startsWith(layer + ".");
    }

    /**
     * The format files of {@code sources} that import the SQL layer.
     *
     * @param sources the files, by path
     * @return their paths
     */
    private static List<String> offenders(final Map<String, String> sources) {
        return sources.entrySet().stream().filter(entry -> entry.getKey().startsWith("format/"))
                .filter(entry -> IMPORT.matcher(entry.getValue()).results()
                        .anyMatch(match -> within(match.group(1), "sql")))
                .map(Map.Entry::getKey).toList();
    }

    /**
     * The {@code file -> import} pairs of {@code sources} that import a layer above their own.
     *
     * @param sources the files, by path
     * @return the pairs
     */
    private static List<String> layers(final Map<String, String> sources) {
        return sources.entrySet().stream().flatMap(entry -> LAYERS.entrySet().stream()
                        .filter(layer -> entry.getKey().startsWith(layer.getKey()))
                        .flatMap(layer -> IMPORT.matcher(entry.getValue()).results().map(match -> match.group(1))
                                .filter(target -> layer.getValue().stream().anyMatch(above -> within(target, above)))
                                .filter(target -> !ALLOWED.getOrDefault(entry.getKey(), List.of()).contains(target))
                                .map(target -> entry.getKey() + " -> " + target)))
                .toList();
    }

    @Test
    void testNoFormatFileImportsTheSQLLayer() {
        assertEquals(List.of(), offenders(library()));
    }

    @Test
    void testCoreImportsNoHigherLayerAndKernelsImportNoPlanner() {
        assertEquals(List.of(), layers(library()));
    }

    @Test
    void testAHigherLayerImportInCoreOrTheKernelsIsCaught() {
        final var sources = Map.of(
                "core/A.java", "import org.libdbm.bigdata.storage.Storage;",
                "core/internal/B.java", "import static org.libdbm.bigdata.scan.Formats.find;",
                "core/C.java", "import org.libdbm.bigdata.core.Schema;\nimport java.io.File;",
                "sql/internal/Kernels.java", "import org.libdbm.bigdata.sql.internal.planner.Converter;",
                "format/csv/D.java", "import org.libdbm.bigdata.sql.SQLEngine;",
                "scan/E.java", "import org.libdbm.bigdata.format.csv.CSVOptions;",
                "dataframe/DataFrame.java", "import org.libdbm.bigdata.format.csv.CSVOptions;\n"
                        + "import org.libdbm.bigdata.format.parquet.ParquetOptions;");
        assertEquals(List.of("core/A.java -> storage.Storage", "core/internal/B.java -> scan.Formats.find",
                        "dataframe/DataFrame.java -> format.parquet.ParquetOptions",
                        "scan/E.java -> format.csv.CSVOptions",
                        "sql/internal/Kernels.java -> sql.internal.planner.Converter"),
                layers(new TreeMap<>(sources)));
        assertEquals(List.of("format/csv/D.java"), offenders(new TreeMap<>(sources)));
    }

    @Test
    void testADatasetImportOfATableFormatIsCaught() {
        final var sources = Map.of(
                "format/dataset/A.java", "import org.libdbm.bigdata.format.delta.DeltaLog;",
                "format/dataset/internal/B.java", "import org.libdbm.bigdata.format.iceberg.internal.Listing;",
                "format/dataset/C.java", "import org.libdbm.bigdata.format.parquet.ParquetScan;");
        assertEquals(List.of("format/dataset/A.java -> format.delta.DeltaLog",
                "format/dataset/internal/B.java -> format.iceberg.internal.Listing"), layers(new TreeMap<>(sources)));
    }
}
