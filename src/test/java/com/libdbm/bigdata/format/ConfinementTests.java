package com.libdbm.bigdata.format;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaReader;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergReader;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * A Delta log or Iceberg metadata file linked out of its table is denied, as a data file that links out of the table
 * is, and the same through a linked log or metadata directory, which lists, so each file is confined where it is
 * opened.
 */
@DisabledOnOs(OS.WINDOWS)
class ConfinementTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    @TempDir
    Path temporary;

    private Path directory;

    private static Table rows(final long id) {
        return ok(Table.rows("t", List.of(Map.of("id", id))));
    }

    /**
     * Moves {@code file} out of the table to {@code outside} and leaves a link to it in its place.
     */
    private static void linkOut(final Path file, final Path outside) throws IOException {
        Files.copy(file, outside);
        Files.delete(file);
        Files.createSymbolicLink(file, outside);
    }

    /**
     * Moves the directory {@code inside} out of the table to {@code outside} and leaves a link to it in its place.
     */
    private static void linkOutDirectory(final Path inside, final Path outside) throws IOException {
        Files.move(inside, outside);
        Files.createSymbolicLink(inside, outside);
    }

    @BeforeEach
    void setup() throws IOException {
        directory = temporary.toRealPath();
    }

    @Test
    void testADeltaCommit() throws IOException {
        final var root = directory.resolve("t");
        final var writer = new DeltaWriter(DeltaOptions.defaults());
        for (var i = 0L; i < 2; i++) {
            ok(writer.write(LOCAL, Location.file(root.toString()), rows(i)));
        }
        linkOut(root.resolve("_delta_log/00000000000000000001.json"), directory.resolve("commit.json"));
        failsWith(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, Location.file(root.toString()),
                ScanOptions.defaults()), Kind.DENIED);
    }

    @Test
    void testAnIcebergMetadataFile() throws IOException {
        final var root = directory.resolve("t");
        ok(new IcebergWriter(IcebergOptions.defaults()).write(LOCAL, Location.file(root.toString()), rows(1)));
        final Path metadata;
        try (Stream<Path> files = Files.list(root.resolve("metadata"))) {
            metadata = files.filter(file -> file.getFileName().toString().endsWith(".metadata.json")).findFirst()
                    .orElseThrow();
        }
        linkOut(metadata, directory.resolve("metadata.json"));
        failsWith(new IcebergReader(IcebergOptions.defaults()).read(LOCAL, Location.file(root.toString()),
                ScanOptions.defaults()), Kind.DENIED);
    }

    /**
     * A log directory linked out of the table lists, but each file opened from it is confined and DENIED.
     */
    @Test
    void testADeltaLogDirectoryLinkedOutOfItsTableIsDenied() throws IOException {
        final var root = directory.resolve("t");
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, Location.file(root.toString()), rows(1)));
        linkOutDirectory(root.resolve("_delta_log"), directory.resolve("log"));
        failsWith(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, Location.file(root.toString()),
                ScanOptions.defaults()), Kind.DENIED, "00000000000000000000.json");
    }

    /**
     * As for Delta, the metadata file is denied before any manifest it names is reached.
     */
    @Test
    void testAnIcebergMetadataDirectoryLinkedOutOfItsTableIsDenied() throws IOException {
        final var root = directory.resolve("t");
        ok(new IcebergWriter(IcebergOptions.defaults()).write(LOCAL, Location.file(root.toString()), rows(1)));
        linkOutDirectory(root.resolve("metadata"), directory.resolve("metadata"));
        failsWith(new IcebergReader(IcebergOptions.defaults()).read(LOCAL, Location.file(root.toString()),
                ScanOptions.defaults()), Kind.DENIED, ".metadata.json");
    }

    /**
     * An Iceberg data file that links out of the table fails the read.
     */
    @Test
    void testADataFileThatLinksOutOfTheTableFailsTheRead() throws IOException {
        final var root = directory.resolve("t");
        ok(new IcebergWriter(IcebergOptions.defaults()).write(LOCAL, Location.file(root.toString()), rows(1)));
        final Path data;
        try (Stream<Path> files = Files.walk(root.resolve("data"))) {
            data = files.filter(file -> file.getFileName().toString().endsWith(".parquet")).findFirst().orElseThrow();
        }
        linkOut(data, directory.resolve("outside.parquet"));
        failsWith(new IcebergReader(IcebergOptions.defaults()).read(LOCAL, Location.file(root.toString()),
                ScanOptions.defaults()), Kind.DENIED);
    }
}
