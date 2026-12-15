package com.libdbm.bigdata.scan;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the {@link Formats} registry with test formats on a {@link MemoryStorage}.
 */
class FormatsTests {

    private final MemoryStorage storage = new MemoryStorage();
    private final Directory delta = new Directory("delta", "_delta_log/0.json");
    private final Directory iceberg = new Directory("iceberg", "metadata/v1.metadata.json");
    private final Formats formats = Formats.of(List.of(delta, iceberg, new File("csv", Set.of("csv")),
            new File("json", Set.of("json", "jsonl", "ndjson"))));

    private static Location parsed(final String text) {
        return Location.parse(text).value();
    }

    private void put(final String text) {
        assertTrue(storage.publish(parsed(text), new byte[]{1}).ok());
    }

    private String opened(final String text) {
        return ((Opened) formats.open(storage, parsed(text), Context.empty()).value()).format();
    }

    @Test
    void testAFileIsOpenedByItsExtension() {
        put("mem://n/a.csv");
        put("mem://n/b.ndjson");
        assertEquals("csv", opened("mem://n/a.csv"));
        assertEquals("json", opened("mem://n/b.ndjson"));
    }

    @Test
    void testTheExtensionIsTheTextAfterTheLastDot() {
        put("mem://n/sales.2024.csv");
        put("mem://n/sales.csv.gz");
        assertEquals("csv", opened("mem://n/sales.2024.csv"));
        final var error = formats.open(storage, parsed("mem://n/sales.csv.gz"), Context.empty()).error();
        assertEquals(Kind.UNSUPPORTED, error.kind());
        assertTrue(error.message().contains(".gz"), error.message());
    }

    @Test
    void testTheExtensionIsMatchedWithoutCase() {
        put("mem://n/A.CSV");
        assertEquals("csv", opened("mem://n/A.CSV"));
    }

    @Test
    void testAnAbsentFileIsStillOpenedByItsExtension() {
        // A location that is not an object is probed as a table first, then dispatched by its extension.
        assertEquals("csv", opened("mem://n/later.csv"));
        assertEquals(List.of(parsed("mem://n/later.csv")), delta.probes);
    }

    @Test
    void testADirectoryIsAskedOfTheTableFormatsInOrder() {
        put("mem://n/t/_delta_log/0.json");
        put("mem://n/t/metadata/v1.metadata.json");
        assertEquals("delta", opened("mem://n/t"));
        put("mem://n/u/metadata/v1.metadata.json");
        assertEquals("iceberg", opened("mem://n/u"));
        assertEquals(List.of(parsed("mem://n/t"), parsed("mem://n/u")), delta.probes);
        assertEquals(List.of(parsed("mem://n/u")), iceberg.probes);
    }

    @Test
    void testAFileIsNeverProbedAsATable() {
        put("mem://n/a.csv");
        put("mem://n/a.csv/_delta_log/0.json");
        assertEquals("csv", opened("mem://n/a.csv"));
        assertEquals(List.of(), delta.probes);
    }

    @Test
    void testAnUnknownExtensionIsUnsupported() {
        put("mem://n/a.xlsx");
        put("mem://n/README");
        final var error = formats.open(storage, parsed("mem://n/a.xlsx"), Context.empty()).error();
        assertEquals(Kind.UNSUPPORTED, error.kind());
        assertTrue(error.message().contains(".xlsx"), error.message());
        assertEquals(Kind.UNSUPPORTED, formats.open(storage, parsed("mem://n/README"), Context.empty()).error()
                .kind());
        assertEquals(Kind.UNSUPPORTED, formats.open(storage, parsed("mem://n/empty"), Context.empty()).error()
                .kind());
    }

    /**
     * A name without a dot has no extension, so it is no format's, whatever its text.
     */
    @Test
    void testADotlessNameHasNoExtension() {
        put("mem://n/csv");
        put("mem://n/data/parquet");
        for (final var each : List.of(formats.open(storage, parsed("mem://n/csv"), Context.empty()),
                Formats.installed().open(storage, parsed("mem://n/data/parquet"), Context.empty()))) {
            assertEquals(Kind.UNSUPPORTED, each.error().kind());
            assertTrue(each.error().message().startsWith("Unsupported file extension: none ("),
                    each.error().message());
        }
    }

    @Test
    void testAFailedProbeIsReturned() {
        final var registry = Formats.of(List.of(new Broken(), new File("csv", Set.of("csv"))));
        assertEquals(Kind.IO, registry.open(storage, parsed("mem://n/t"), Context.empty()).error().kind());
        assertEquals(Kind.IO, registry.table(storage, parsed("mem://n/t")).error().kind());
    }

    @Test
    void testAFailedStatIsReturned() {
        assertEquals(Kind.INVALID, formats.open(storage, parsed("s3://n/a.csv"), Context.empty()).error().kind());
    }

    @Test
    void testTheContextReachesTheFormat() {
        put("mem://n/a.csv");
        final var context = Context.of("catalog");
        final var scan = (Opened) formats.open(storage, parsed("mem://n/a.csv"), context).value();
        assertSame(context, scan.context());
    }

    @Test
    void testTableIsWhetherATableFormatHoldsTheLocation() {
        put("mem://n/t/metadata/v1.metadata.json");
        assertTrue(formats.table(storage, parsed("mem://n/t")).value());
        assertFalse(formats.table(storage, parsed("mem://n/u")).value());
    }

    @Test
    void testMutationsGoToTheTableFormatThatHoldsTheLocation() {
        put("mem://n/t/metadata/v1.metadata.json");
        assertEquals("iceberg", formats.mutations(storage, parsed("mem://n/t"), Context.empty()).value().format());
        // Neither holds an empty location, so the default writer creates a Delta table there.
        assertEquals("delta", formats.mutations(storage, parsed("mem://n/new"), Context.empty()).value().format());
    }

    @Test
    void testTheDefaultWriterIsFoundByName() {
        final var registry = Formats.of(List.of(new File("csv", Set.of("csv")), iceberg, delta));
        assertEquals("delta", registry.mutations(storage, parsed("mem://n/new"), Context.empty()).value().format());
    }

    @Test
    void testMutationsWithoutADefaultWriterAreUnsupported() {
        final var registry = Formats.of(List.of(new File("csv", Set.of("csv"))));
        assertEquals(Kind.UNSUPPORTED, registry.mutations(storage, parsed("mem://n/t"), Context.empty()).error()
                .kind());
    }

    @Test
    void testARegistryRejectsDuplicateNamesAndExtensions() {
        assertThrows(IllegalArgumentException.class,
                () -> Formats.of(List.of(new File("csv", Set.of("csv")), new File("csv", Set.of("tsv")))));
        assertThrows(IllegalArgumentException.class,
                () -> Formats.of(List.of(new File("csv", Set.of("csv")), new File("text", Set.of("csv")))));
        assertThrows(IllegalArgumentException.class, () -> Formats.of(List.of(new File("csv", Set.of("CSV")))));
    }

    @Test
    void testWithPutsAFormatInPlaceOfTheOneOfItsName() {
        put("mem://n/a.csv");
        put("mem://n/b.tsv");
        final var replaced = formats.with(new File("csv", Set.of("csv", "tsv")));
        assertEquals(List.of("delta", "iceberg", "csv", "json"), replaced.names());
        assertEquals("csv", ((Opened) replaced.open(storage, parsed("mem://n/b.tsv"), Context.empty()).value())
                .format());
        // The registry it came from is unchanged.
        assertEquals("Unsupported file extension: .tsv (mem://n/b.tsv)", formats.open(storage,
                parsed("mem://n/b.tsv"), Context.empty()).error().message());
        // A format of no name there is added last.
        assertEquals(List.of("delta", "iceberg", "csv", "json", "text"), formats.with(new File("text",
                Set.of("txt"))).names());
        assertThrows(IllegalArgumentException.class, () -> formats.with(new File("text", Set.of("csv"))));
    }

    @Test
    void testTheInstalledFormatsLoad() {
        final var installed = Formats.installed();
        assertEquals(installed.names(), Formats.installed().names());
        // A UniForm Delta table carries Iceberg metadata too, and is read as Delta.
        assertTrue(installed.names().indexOf("delta") < installed.names().indexOf("iceberg"), installed.names()
                .toString());
        assertEquals(List.of("delta", "iceberg", "csv", "json"), formats.names());
    }

    /**
     * A scan that names the format and location it was opened for.
     */
    record Opened(String format, Location location, Context context) implements Scan {

        @Override
        public Result<Optional<Schema>, ErrorDetails> schema() {
            return Result.ok(Optional.empty());
        }

        @Override
        public Stream<Result<Table, ErrorDetails>> batches(final int size, final List<String> projection,
                final RowFilter filter) {
            return Stream.empty();
        }
    }

    /**
     * Mutations that name the format and location they were made for.
     */
    record Writes(String format, Location location) implements Mutations {

        @Override
        public Result<Boolean, ErrorDetails> exists() {
            return Result.ok(true);
        }

        @Override
        public Result<Schema, ErrorDetails> schema() {
            return Result.fail(Kind.MISSING, "no table");
        }

        @Override
        public Result<OptionalLong, ErrorDetails> insert(final Table rows) {
            return Result.ok(OptionalLong.empty());
        }

        @Override
        public Result<OptionalLong, ErrorDetails> delete(final Where where, final Reads reads) {
            return Result.ok(OptionalLong.empty());
        }

        @Override
        public Result<OptionalLong, ErrorDetails> update(final Where where, final Map<String, Setter> set,
                final Reads reads) {
            return Result.ok(OptionalLong.empty());
        }

        @Override
        public Result<OptionalLong, ErrorDetails> merge(final Table source, final List<String> on,
                final Map<String, Pair> update, final boolean delete, final boolean insert, final Pair condition,
                final Inserting inserting) {
            return Result.ok(OptionalLong.empty());
        }
    }

    /**
     * A file format, by extension.
     */
    record File(String name, Set<String> extensions) implements Format {

        @Override
        public Result<Scan, ErrorDetails> open(final Storage storage, final Location location,
                final Context context) {
            return Result.ok(new Opened(name, location, context));
        }
    }

    /**
     * A table format that holds a location when its marker object exists, and records every probe.
     */
    static final class Directory implements Format {

        private final String name;
        private final String marker;
        private final List<Location> probes = new ArrayList<>();

        Directory(final String name, final String marker) {
            this.name = name;
            this.marker = marker;
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public Set<String> extensions() {
            return Set.of();
        }

        @Override
        public Result<Boolean, ErrorDetails> holds(final Storage storage, final Location location) {
            probes.add(location);
            return storage.stat(location.child(marker).value()).map(Optional::isPresent);
        }

        @Override
        public Result<Scan, ErrorDetails> open(final Storage storage, final Location location,
                final Context context) {
            return Result.ok(new Opened(name, location, context));
        }

        @Override
        public Optional<Mutations> mutations(final Storage storage, final Location location,
                final Context context) {
            return Optional.of(new Writes(name, location));
        }
    }

    /**
     * A table format whose probe fails.
     */
    record Broken() implements Format {

        @Override
        public String name() {
            return "broken";
        }

        @Override
        public Set<String> extensions() {
            return Set.of();
        }

        @Override
        public Result<Boolean, ErrorDetails> holds(final Storage storage, final Location location) {
            return Result.fail(Kind.IO, "cannot list");
        }

        @Override
        public Result<Scan, ErrorDetails> open(final Storage storage, final Location location,
                final Context context) {
            return Result.fail(Kind.IO, "never opened");
        }
    }
}
