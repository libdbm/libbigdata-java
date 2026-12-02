package org.libdbm.bigdata.storage;

import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.libdbm.bigdata.storage.s3.LiveStores;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Stream;

/**
 * The storages every storage-generic test runs against, each with a fresh, empty root a test, released after it.
 * The stores are {@code memory},
 * {@code local} and one {@code s3-<name>} for each store {@link LiveStores#names} finds; with none, only the first
 * two, so a storage-generic test runs on S3 by configuration alone.
 *
 * <p>A test class registers one as an instance field, {@code @RegisterExtension final Stores stores = new Stores();},
 * and its parameterized tests take a store's name from {@code @MethodSource(Stores.NAMES)}. Within one test,
 * {@link #storage} and {@link #root} give the same storage and root for a name; after it, a local root's directory is
 * deleted and an S3 root emptied.
 */
public final class Stores implements AfterEachCallback {

    /**
     * The {@code @MethodSource} of the store names: {@link #names}.
     */
    public static final String NAMES = "org.libdbm.bigdata.storage.Stores#names";

    /**
     * The {@code @MethodSource} of the store names but {@code local}: {@link #nonlocal}, for a test that does not
     * apply to local storage.
     */
    public static final String NONLOCAL = "org.libdbm.bigdata.storage.Stores#nonlocal";

    /**
     * The prefix of an S3 store's name.
     */
    private static final String S3 = "s3-";

    private final Map<String, Store> made = new HashMap<>();

    /**
     * The store names: {@code memory}, {@code local}, then {@code s3-<name>} for each configured S3 store.
     *
     * @return the names
     */
    public static Stream<String> names() {
        return Stream.concat(Stream.of("memory", "local"), LiveStores.names().stream().map(name -> S3 + name));
    }

    /**
     * The store names but {@code local}: {@code memory}, then {@code s3-<name>} for each configured S3 store.
     *
     * @return the names
     */
    public static Stream<String> nonlocal() {
        return names().filter(name -> !name.equals("local"));
    }

    /**
     * Whether {@code name} is an S3 store's.
     *
     * @param name a store name
     * @return true for {@code s3-<name>}
     */
    public static boolean s3(final String name) {
        return name.startsWith(S3);
    }

    private static Store make(final String name) {
        if (name.equals("memory")) {
            return new Store(new MemoryStorage(), Location.parse("mem://test/root").value(), null);
        }
        if (name.equals("local")) {
            try {
                final var directory = Files.createTempDirectory("storage_").toRealPath();
                return new Store(new LocalStorage(), Location.file(directory.resolve("root").toString()), directory);
            } catch (final IOException error) {
                throw new UncheckedIOException(error);
            }
        }
        final var live = LiveStores.store(name.substring(S3.length()));
        return new Store(live.storage(), live.fresh(), null);
    }

    /**
     * The storage of the store called {@code name}, for this test.
     *
     * @param name one of {@link #names}
     * @return the storage
     */
    public Storage storage(final String name) {
        return store(name).storage();
    }

    /**
     * A fresh, empty root in the store called {@code name}, the same through this test: {@code mem://test/root}, a
     * new temporary directory's {@code root} (its real path), or {@code s3://<bucket>/<token>/root}.
     *
     * @param name one of {@link #names}
     * @return the root
     */
    public Location root(final String name) {
        return store(name).root();
    }

    private synchronized Store store(final String name) {
        return made.computeIfAbsent(name, Stores::make);
    }

    @Override
    public void afterEach(final ExtensionContext context) throws IOException {
        final Map<String, Store> stores;
        synchronized (this) {
            stores = Map.copyOf(made);
            made.clear();
        }
        for (final var entry : stores.entrySet()) {
            final var store = entry.getValue();
            if (store.directory() != null) {
                Directories.delete(store.directory());
            } else if (s3(entry.getKey())) {
                LiveStores.empty(store.storage(), store.root());
            }
        }
    }

    /**
     * A storage under test and a fresh, empty root in it.
     *
     * @param storage   the storage
     * @param root      the root
     * @param directory the local directory to delete after the test, or null
     */
    private record Store(Storage storage, Location root, Path directory) {
    }
}
