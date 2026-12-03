package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONReader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.physical.PhysicalFileScan;
import com.libdbm.bigdata.sql.internal.physical.PhysicalFilter;
import com.libdbm.bigdata.sql.internal.physical.PhysicalLimit;
import com.libdbm.bigdata.sql.internal.physical.PhysicalProjection;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.dataframe.DataFrameTests.row;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * The JSON entry points keep the selection of their {@link ScanOptions}, as the CSV ones do: exactly the rows the
 * filter matches, the projected columns in that order, and the first {@code limit} rows after the filter.
 */
class JSONSelectionTests {

    private static final String MISSING = "Unknown column(s) in selection: nope";
    private final LocalStorage local = new LocalStorage();
    private final ScanOptions selection = ScanOptions.builder().projection(List.of("name", "id"))
            .filter(RowFilter.compare("id", FilterOp.GT, 15L)).limit(2).build();
    private final List<Map<String, Object>> expected = List.of(row("name", "item_16", "id", 16L),
            row("name", "item_17", "id", 17L));
    @TempDir
    private Path directory;

    private static String record(final int id) {
        return "{\"id\":" + id + ",\"name\":\"item_" + id + "\",\"n\":" + id + "}";
    }

    private static String lines(final int count) {
        return IntStream.range(0, count).mapToObj(JSONSelectionTests::record).collect(Collectors.joining("\n"))
                + "\n";
    }

    private static JSONOptions options(final String name) {
        return name.endsWith(".jsonl") ? JSONOptions.ndjson() : JSONOptions.defaults();
    }

    private static ScanOptions uncapped(final ScanOptions scan) {
        return new ScanOptions(null, null, scan.projection(), scan.filter(), scan.limit());
    }

    /**
     * The streaming file scan at the bottom of a chain of projections, filters and limits, or null.
     */
    private static PhysicalFileScan scan(final PhysicalPlan plan) {
        return switch (plan) {
            case PhysicalFileScan found -> found;
            case PhysicalProjection projection -> scan(projection.input());
            case PhysicalFilter filter -> scan(filter.input());
            case PhysicalLimit limit -> scan(limit.input());
            default -> null;
        };
    }

    private static List<Map<String, Object>> collect(final Stream<Result<DataFrame, ErrorDetails>> frames) {
        try (frames) {
            final var rows = new ArrayList<Map<String, Object>>();
            frames.forEach(frame -> rows.addAll(ok(ok(frame).execute()).rows()));
            return rows;
        }
    }

    /**
     * Twenty records, as a JSON array ({@code .json}) or JSON Lines ({@code .jsonl}).
     */
    private Location file(final String name) throws IOException {
        final var text = name.endsWith(".jsonl") ? lines(20) : "[" + IntStream.range(0, 20)
                .mapToObj(JSONSelectionTests::record).collect(Collectors.joining(",")) + "]";
        Files.writeString(directory.resolve(name), text);
        return Location.file(directory.resolve(name).toString());
    }

    @ParameterizedTest
    @ValueSource(strings = {"t.json", "t.jsonl"})
    void testALazyReadKeepsTheFilterProjectionAndLimit(final String name) throws IOException {
        final var frame = ok(DataFrame.read(local, file(name), options(name), selection));
        assertNotNull(scan(ok(frame.plan())), "lazy");
        assertEquals(List.of("name", "id"), frame.schema().orElseThrow().names());
        assertEquals(expected, ok(frame.execute()).rows());
        // A later operation narrows the selection further.
        assertEquals(List.of(row("id", 17L)), ok(frame.filter("id > 16").select(List.of("id")).execute()).rows());
    }

    @ParameterizedTest
    @ValueSource(strings = {"t.json", "t.jsonl"})
    void testAnEagerReadKeepsTheFilterProjectionAndLimit(final String name) throws IOException {
        final var frame = ok(DataFrame.read(local, file(name), options(name), uncapped(selection)));
        assertFalse(ok(frame.plan()) instanceof PhysicalFileScan, "read when called");
        assertEquals(List.of("name", "id"), frame.schema().orElseThrow().names());
        assertEquals(expected, ok(frame.execute()).rows());
    }

    @Test
    void testAnExpandedReadKeepsTheSelection() throws IOException {
        Files.writeString(directory.resolve("a.json"), "[{\"id\":1,\"v\":[1,2,3]},{\"id\":2,\"v\":[4]}]");
        final var frame = ok(DataFrame.read(local, Location.file(directory.resolve("a.json").toString()),
                JSONOptions.builder().expand(true).build(), new ScanOptions(null, null, List.of("v"),
                        RowFilter.compare("v", FilterOp.GE, 2L), 2)));
        assertEquals(List.of(row("v", 2L), row("v", 3L)), ok(frame.execute()).rows());
    }

    @ParameterizedTest
    @ValueSource(strings = {"t.json", "t.jsonl"})
    void testBatchesKeepTheFilterProjectionAndLimit(final String name) throws IOException {
        assertEquals(expected, collect(DataFrame.batches(local, file(name), options(name), 1, selection)));
        assertEquals(20, collect(DataFrame.batches(local, file(name), options(name), 3, ScanOptions.defaults()))
                .size());
    }

    @ParameterizedTest
    @ValueSource(strings = {"t.json", "t.jsonl"})
    void testParseKeepsTheFilterProjectionAndLimit(final String name) throws IOException {
        file(name);
        final var text = Files.readString(directory.resolve(name));
        final var frame = ok(new JSONReader(options(name)).read(text, selection).map(DataFrame::of));
        assertEquals(List.of("name", "id"), frame.schema().orElseThrow().names());
        assertEquals(expected, ok(frame.execute()).rows());
    }

    @ParameterizedTest
    @ValueSource(strings = {"t.json", "t.jsonl"})
    void testAMissingProjectedColumnIsInvalid(final String name) throws IOException {
        final var missing = ScanOptions.builder().projection(List.of("id", "nope")).build();
        failsWith(DataFrame.read(local, file(name), options(name), missing), Kind.INVALID, MISSING);
        failsWith(DataFrame.read(local, file(name), options(name), uncapped(missing)), Kind.INVALID, MISSING);
        try (var batches = DataFrame.batches(local, file(name), options(name), 5, missing)) {
            final var all = batches.toList();
            assertEquals(1, all.size());
            failsWith(all.getFirst(), Kind.INVALID, MISSING);
        }
        final var text = Files.readString(directory.resolve(name));
        // A string read is the reader's, which names the projection.
        failsWith(new JSONReader(options(name)).read(text, missing), Kind.INVALID,
                "Unknown column(s) in projection: nope");
    }

    @Test
    void testAFilterOnAnUnknownColumnIsInvalid() throws IOException {
        final var unknown = ScanOptions.builder().filter(RowFilter.compare("nope", FilterOp.EQ, 1L)).build();
        failsWith(DataFrame.read(local, file("t.jsonl"), JSONOptions.ndjson(), unknown), Kind.INVALID,
                "JSON filter references unknown column \"nope\"");
        failsWith(DataFrame.read(local, file("t.jsonl"), JSONOptions.ndjson(), uncapped(unknown)), Kind.INVALID,
                "JSON filter references unknown column \"nope\"");
    }

    @Test
    void testALazyReadWithALimitStopsEarly() throws IOException {
        // A malformed record past the first batches: reading it is CORRUPT, so success shows the read stopped.
        Files.writeString(directory.resolve("big.jsonl"), lines(30_000) + "{not json\n");
        final var path = Location.file(directory.resolve("big.jsonl").toString());
        failsWith(ok(DataFrame.read(local, path, JSONOptions.ndjson(), ScanOptions.defaults())).execute(),
                Kind.CORRUPT);
        final var limited = ok(DataFrame.read(local, path, JSONOptions.ndjson(), ScanOptions.builder().limit(3)
                .build()));
        assertEquals(3, ok(limited.execute()).size());
        final var filtered = ok(DataFrame.read(local, path, JSONOptions.ndjson(), ScanOptions.builder()
                .filter(RowFilter.compare("id", FilterOp.GE, 10L)).limit(3).build()));
        assertEquals(List.of(10L, 11L, 12L), ok(filtered.execute()).column("id").value().orElseThrow().values());
        final var later = ok(DataFrame.read(local, path, JSONOptions.ndjson(), ScanOptions.builder()
                .filter(RowFilter.compare("id", FilterOp.GE, 10L)).build())).filter("id < 100").head(2);
        assertEquals(List.of(10L, 11L), ok(later).column("id").value().orElseThrow().values());
    }
}
