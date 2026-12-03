package com.libdbm.bigdata.storage.s3;

import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/**
 * The README's object storage example on the first
 * live store: an {@code S3Storage} built from its options, a Delta write committing version 0, and an SQL engine
 * reaching the table only through a mount. The example's {@code s3://lake/events} is {@code events} under a fresh
 * root of the store's bucket, and the mount is that root, so the query names the table by its path within it.
 */
@Tag("s3")
@Timeout(120)
class ExampleTests {

    private LiveStores.Live store;
    private Location lake;

    @AfterEach
    void teardown() {
        if (lake != null) {
            LiveStores.empty(store.storage(), lake);
        }
    }

    @Test
    void testTheREADMEsObjectStorageExampleRuns() {
        final var names = LiveStores.names();
        assumeFalse(names.isEmpty(), LiveStores.HELP);
        store = LiveStores.store(names.getFirst());
        lake = store.fresh();
        final var s3 = new S3Storage(S3Options.builder().region(store.region()).credentials(store.credentials())
                .endpoint(store.endpoint()).path(store.path()).build());
        final var table = ok(Table.rows("t", List.of(Map.of("id", 1L), Map.of("id", 2L))));
        final var version = new DeltaWriter(DeltaOptions.defaults()).write(s3, ok(lake.child("events")), table);
        assertEquals(0L, ok(version));
        // Untrusted SQL reaches only what is mounted.
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(s3, lake))).build()))) {
            assertEquals(2L, ok(engine.execute("SELECT COUNT(*) AS n FROM 'events'")).rows().getFirst().get("n"));
        }
    }
}
