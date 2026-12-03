package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.ids;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Tables delta-spark 4.1 wrote with {@code delta.checkpointPolicy=v2},
 * partitioned by {@code p}, a checkpoint every three commits: V2 checkpoints at versions 3 and 6, UUID-named, their
 * file actions in sidecar files, the top-level file Parquet in one table and JSON in the other. Five inserts, a delete,
 * an update and an insert; Spark reads the ids below. Each reads as Spark reads it, at the latest version and at the
 * checkpoints', and with the commits a checkpoint covers deleted, so only the checkpoint and its sidecars give the
 * table; a sidecar missing is CORRUPT.
 */
class V2CheckpointTests {

    private static final List<Long> LATEST = List.of(0L, 1L, 10L, 20L, 21L, 22L, 30L, 31L, 32L, 40L, 41L, 42L, 99L,
            1002L, 1012L);

    @TempDir
    Path directory;

    /**
     * A copy of the fixture {@code name}, to change freely.
     */
    private Path copy(final String name) throws IOException, URISyntaxException {
        final var source = Path.of(Objects.requireNonNull(V2CheckpointTests.class.getResource(name)).toURI());
        final var target = directory.resolve(name);
        try (Stream<Path> paths = Files.walk(source)) {
            for (final var path : paths.toList()) {
                Files.copy(path, target.resolve(source.relativize(path).toString()));
            }
        }
        return target;
    }

    @ParameterizedTest
    @ValueSource(strings = {"spark_v2_parquet", "spark_v2_json"})
    void testAV2CheckpointedTableReadsAsSparkReadsIt(final String name) throws IOException, URISyntaxException {
        final var table = copy(name);
        assertEquals(LATEST, ids(read(table, null)));
        assertEquals(List.of(0L, 1L, 2L, 10L, 11L, 12L, 20L, 21L, 22L), ids(read(table, 3L)));
        assertEquals(List.of(0L, 1L, 2L, 10L, 12L, 20L, 21L, 22L, 30L, 31L, 32L, 40L, 41L, 42L), ids(read(table,
                6L)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"spark_v2_parquet", "spark_v2_json"})
    void testOnlyTheCheckpointAndItsSidecarsGiveTheTable(final String name) throws IOException, URISyntaxException {
        final var table = copy(name);
        for (var version = 0; version <= 6; version++) {
            Files.delete(table.resolve("_delta_log/%020d.json".formatted(version)));
        }
        assertEquals(LATEST, ids(read(table, null)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"spark_v2_parquet", "spark_v2_json"})
    void testAMissingSidecarIsCorrupt(final String name) throws IOException, URISyntaxException {
        final var table = copy(name);
        try (Stream<Path> sidecars = Files.list(table.resolve("_delta_log/_sidecars"))) {
            for (final var sidecar : sidecars.filter(path -> path.getFileName().toString().startsWith("000000000"
                    + "00000000006")).toList()) {
                Files.delete(sidecar);
            }
        }
        failsWith(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, location(table), ScanOptions.defaults()),
                Kind.CORRUPT);
    }
}
