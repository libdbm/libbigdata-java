package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.DeltaLog.Vector;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.delta.DeleteTests.id;
import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Deletion vectors packed and pruned. One statement's vectors go
 * to one {@code .bin} file, each at its own offset, as Spark writes them; and a file with a vector has its row groups
 * pruned by a filter, each batch read against its rows' places in the file. An UPDATE and a
 * MERGE write one pack too, vacuum keeps a pack a live file still names, and a statement that fails, or loses its
 * commit and runs again, leaves no pack of its own behind.
 */
@Timeout(60)
class VectorPackTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64),
            Field.of("v", DataType.STRING)));

    @TempDir
    Path directory;

    private static Table rows(final LongStream ids) {
        final var out = new ArrayList<Map<String, Object>>();
        ids.forEach(id -> out.add(row("id", id, "v", "v" + id)));
        return table(SCHEMA, out);
    }

    private static List<Long> ids(final Table table) {
        return table.column("id").value().orElseThrow().values().stream().map(Long.class::cast).sorted().toList();
    }

    /**
     * The names of the deletion-vector files under {@code root}.
     */
    private static List<String> vectors(final MemoryStorage storage, final Location root) {
        try (var entries = storage.list(root, true)) {
            return entries.map(entry -> ok(entry).location().name()).filter(name -> name.startsWith("deletion_vector_"))
                    .toList();
        }
    }

    private Location root() {
        return location(directory.resolve("t"));
    }

    /**
     * The {@code .bin} files in the table's root.
     */
    private List<Path> bins() throws IOException {
        try (Stream<Path> files = Files.list(directory.resolve("t"))) {
            return files.filter(file -> file.getFileName().toString().endsWith(".bin")).toList();
        }
    }

    /**
     * The live files' deletion vectors.
     */
    private List<Vector> descriptors() {
        return ok(new DeltaLog(LOCAL, root()).snapshot(null, null)).files().stream().map(Add::vector)
                .filter(Objects::nonNull).toList();
    }

    private List<Long> ids() {
        return ids(ok(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, root(), ScanOptions.defaults())));
    }

    /**
     * Three appends of ten rows, ids 0 to 29, with deletion vectors turned on.
     */
    private void three() {
        for (var file = 0L; file < 3; file++) {
            ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, root(), rows(LongStream.range(file * 10,
                    file * 10 + 10))));
        }
        VectorRuleTests.vectors(LOCAL, root());
    }

    /**
     * Checks that the three live files' vectors name one pack, each at its own offset.
     */
    private void packed() {
        final var descriptors = descriptors();
        assertEquals(3, descriptors.size());
        assertEquals(1, descriptors.stream().map(Vector::path).distinct().count());
        assertEquals(3, descriptors.stream().map(Vector::offset).distinct().count());
    }

    @Test
    void testOneDeleteOverThreeFilesWritesOneVectorFile() throws IOException {
        three();
        ok(DeleteTests.mutations(LOCAL, root()).delete(id(value -> value % 10 == 3), null));
        assertEquals(1, bins().size());
        packed();
        assertEquals(LongStream.range(0, 30).filter(i -> i % 10 != 3).boxed().toList(), ids());
        // A second statement extends each file's vector, in a file of its own.
        ok(DeleteTests.mutations(LOCAL, root()).delete(id(value -> value % 10 == 7), null));
        assertEquals(2, bins().size());
        assertEquals(LongStream.range(0, 30).filter(i -> i % 10 != 3 && i % 10 != 7).boxed().toList(), ids());
    }

    @Test
    void testAnUpdateOverThreeFilesWritesOneVectorFile() throws IOException {
        three();
        // The first DELETE gives the table the feature, which an UPDATE needs to mark rows.
        ok(DeleteTests.mutations(LOCAL, root()).delete(id(value -> value == 0), null));
        ok(DeleteTests.mutations(LOCAL, root()).update(id(value -> value % 10 == 5), Map.of("v",
                UpdateTests.set("v", DataType.STRING, row -> "u" + row.get("id"))), null));
        assertEquals(2, bins().size());
        // The three files the UPDATE marked name its one pack, at three offsets; each updated row is in a new file.
        packed();
        assertEquals(LongStream.range(1, 30).boxed().toList(), ids());
        final var values = ok(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, root(), ScanOptions.defaults()));
        for (var i = 0; i < values.size(); i++) {
            final var row = values.row(i);
            final var id = (Long) row.get("id");
            assertEquals((id % 10 == 5 ? "u" : "v") + id, row.get("v"));
        }
    }

    @Test
    void testAMergeOverThreeFilesWritesOneVectorFile() throws IOException {
        three();
        ok(DeleteTests.mutations(LOCAL, root()).delete(id(value -> value == 0), null));
        ok(DeleteTests.mutations(LOCAL, root()).merge(rows(LongStream.of(4, 14, 24, 40)), List.of("id"), Map.of("v",
                MergeTests.pair("v", DataType.STRING, (target, source) -> "m" + source.get("id"))), false, true));
        assertEquals(2, bins().size());
        packed();
        assertEquals(LongStream.concat(LongStream.range(1, 30), LongStream.of(40)).boxed().toList(), ids());
    }

    @Test
    void testVacuumKeepsAPackALiveFileStillNames() throws IOException {
        three();
        ok(DeleteTests.mutations(LOCAL, root()).delete(id(value -> value % 10 == 3), null));
        // File 0 moves to a pack of its own; files 1 and 2 still name the first.
        ok(DeleteTests.mutations(LOCAL, root()).delete(id(value -> value == 4), null));
        assertEquals(2, descriptors().stream().map(Vector::path).distinct().count());
        new DeltaLog(LOCAL, root()).vacuum(Duration.ZERO);
        assertEquals(2, bins().size());
        assertEquals(LongStream.range(0, 30).filter(i -> i % 10 != 3 && i != 4).boxed().toList(), ids());
    }

    @Test
    void testAFailedStatementLeavesNoPack() {
        final var storage = new MemoryStorage((operation, location) -> operation == Fault.Operation.PUBLISH
                && location.name().equals(Replay.name(4))
                        ? Optional.of(new Fault.Injection(new ErrorDetails(
                                Kind.IO, "down"), false))
                        : Optional.empty());
        final var root = Location.parse("mem://b/t").value();
        for (var file = 0L; file < 3; file++) {
            ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, root, rows(LongStream.range(file * 10,
                    file * 10 + 10))));
        }
        VectorRuleTests.vectors(storage, root);
        failsWith(DeleteTests.mutations(storage, root).delete(id(value -> value % 10 == 3), null), Kind.IO);
        assertEquals(List.of(), vectors(storage, root));
        assertEquals(LongStream.range(0, 30).boxed().toList(), ids(ok(new DeltaReader(DeltaOptions.defaults())
                .read(storage, root, ScanOptions.defaults()))));
    }

    @Test
    void testAStatementRunAgainLeavesOnePack() {
        final var raced = new AtomicBoolean();
        final var holder = new AtomicReference<MemoryStorage>();
        final var storage = new MemoryStorage((operation, location) -> {
            if (operation == Fault.Operation.PUBLISH && location.name().equals(Replay.name(4))
                    && !raced.getAndSet(true)) {
                // A concurrent writer lands version 4 (an empty commit) first, so the DELETE runs again.
                ok(holder.get().publish(location, "{\"commitInfo\":{}}\n".getBytes(StandardCharsets.UTF_8)));
            }
            return Optional.empty();
        });
        holder.set(storage);
        final var root = Location.parse("mem://b/t").value();
        for (var file = 0L; file < 3; file++) {
            ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, root, rows(LongStream.range(file * 10,
                    file * 10 + 10))));
        }
        VectorRuleTests.vectors(storage, root);
        ok(DeleteTests.mutations(storage, root).delete(id(value -> value % 10 == 3), null));
        assertTrue(raced.get());
        final var vectors = vectors(storage, root);
        assertEquals(1, vectors.size(), vectors.toString());
        final var named = ok(new DeltaLog(storage, root).snapshot(null, null)).files().stream().map(Add::vector)
                .map(Vector::path).distinct().toList();
        assertEquals(1, named.size());
        assertEquals(LongStream.range(0, 30).filter(i -> i % 10 != 3).boxed().toList(), ids(ok(new DeltaReader(
                DeltaOptions.defaults()).read(storage, root, ScanOptions.defaults()))));
    }

    @Test
    void testAFileWithAVectorHasItsRowGroupsPruned() {
        final var options = DeltaOptions.builder().parquet(ParquetOptions.builder().rows(100).build()).build();
        ok(new DeltaWriter(options).write(LOCAL, root(), rows(LongStream.range(0, 1000))));
        VectorRuleTests.vectors(LOCAL, root());
        final var deleted = Set.of(5L, 950L, 951L, 999L);
        ok(DeleteTests.mutations(LOCAL, root()).delete(id(deleted::contains), null));
        final var before = Counters.current().pruned.get();
        final List<Long> ids;
        try (var batches = new DeltaReader(DeltaOptions.defaults()).batches(LOCAL, root(), 30,
                ScanOptions.builder().filter(RowFilter.compare("id", FilterOp.GE, 900L)).build())) {
            ids = batches.flatMap(batch -> ok(batch).column("id").value().orElseThrow().values().stream())
                    .map(Long.class::cast).toList();
        }
        assertEquals(9, Counters.current().pruned.get() - before);
        // The filter prunes; the caller filters the rows exactly.
        assertEquals(LongStream.range(900, 1000).filter(i -> !deleted.contains(i)).boxed().toList(), ids);
    }
}
