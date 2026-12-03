package com.libdbm.bigdata.storage.s3;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Arrays;

import static com.libdbm.bigdata.storage.s3.FakeS3.at;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The live store harness ({@link LiveStores}) on the in-process {@link FakeS3}: the harness rejects a store that
 * ignores If-None-Match.
 */
@Timeout(60)
class LiveStoresTests {

    @Test
    void testTheHarnessRejectsAStoreThatIgnoresIfNoneMatch() {
        final var fake = new FakeS3(2, true);
        final var storage = fake.storage("http://store.test:9000", true, 2);
        // Like Garage: every put succeeds, so two writers both win.
        fake.fault(request -> {
            if (!"PUT".equals(request.method())) {
                return null;
            }
            final var path = request.uri().getRawPath();
            fake.put(path.substring(path.indexOf('/', 1) + 1), Arrays.copyOfRange(request.body(), request.offset(),
                    request.offset() + request.count()));
            return FakeS3.reply(200, "");
        });
        final var error = assertThrows(IllegalStateException.class,
                () -> LiveStores.conditional(storage, at("probe"), "fake"));
        assertTrue(error.getMessage().contains("ignores If-None-Match"), error.getMessage());
        fake.fault(null);
        LiveStores.conditional(storage, at("probe2"), "fake");
    }
}
