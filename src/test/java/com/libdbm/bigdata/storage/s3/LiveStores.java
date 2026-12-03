package com.libdbm.bigdata.storage.s3;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Ids;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.s3.internal.HTTPTransport;
import com.libdbm.bigdata.storage.s3.internal.Request;
import com.libdbm.bigdata.storage.s3.internal.Signer;
import com.libdbm.bigdata.util.JSON;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * The S3-compatible stores the S3 runs use.
 *
 * <ul>
 *   <li>With {@code S3_ENDPOINT} set (and {@code S3_REGION}, {@code S3_ACCESS}, {@code S3_SECRET}, {@code S3_BUCKET},
 *       and {@code S3_PATH=false} for virtual-hosted addressing), that one store, {@code env}, is used.</li>
 *   <li>Otherwise, when {@code docker info} succeeds, each store of the {@code stores.json} test resource (its image
 *       and version, port, the throwaway container's credentials and files) whose image is present or can be pulled
 *       is started in a container once a JVM, on a port docker chooses, and removed by a shutdown hook. A JVM killed
 *       before its hook runs leaves its container, which is named and labelled with that JVM's process id: the next
 *       run removes every such container whose JVM has gone.</li>
 *   <li>Otherwise there are none, and the S3 runs are skipped with {@link #HELP}.</li>
 * </ul>
 *
 * <p>A store must refuse a second {@code If-None-Match: *} {@code PUT} of one key before it is used
 * ({@link #conditional}); one that does not is unsafe for {@code publish}, and the run fails rather than skipping it.
 * {@code -DexcludedGroups=s3}, which leaves out the {@code s3}-tagged test classes, also leaves out every store here,
 * so no S3 run of a storage-generic test runs either.
 */
public final class LiveStores {

    /**
     * How to enable the S3 runs, for the message when none can run.
     */
    public static final String HELP = "No S3-compatible store: set S3_ENDPOINT, S3_REGION, S3_ACCESS, S3_SECRET and "
            + "S3_BUCKET, or install Docker to start the stores in src/test/resources/com/libdbm/bigdata/storage/s3/"
            + "stores.json";
    private static final Logger LOGGER = LoggerFactory.getLogger(LiveStores.class);
    /**
     * The label, and the name prefix, of every container a run starts.
     */
    private static final String LABEL = "libbigdata-java-test";

    private static final Duration PAUSE = Duration.ofMillis(500);

    private static final Map<String, Object> CONFIG = config();

    private static final Map<String, Started> READY = new ConcurrentHashMap<>();

    private static volatile List<String> names;

    private LiveStores() {
    }

    /**
     * The names of the stores this run can use, decided once: {@code env}, or the stores of the resource whose image
     * docker has, or none.
     *
     * @return the names
     */
    public static List<String> names() {
        var found = names;
        if (found == null) {
            synchronized (LiveStores.class) {
                found = names;
                if (found == null) {
                    found = discover();
                    names = found;
                    if (found.isEmpty()) {
                        LOGGER.info("S3 runs skipped. {}", HELP);
                    }
                }
            }
        }
        return found;
    }

    private static List<String> discover() {
        final var excluded = System.getProperty("excludedGroups", "");
        if (List.of(excluded.split("\\s*,\\s*")).contains("s3")) {
            return List.of();
        }
        if (System.getenv("S3_ENDPOINT") != null) {
            return List.of("env");
        }
        if (docker("info", "--format", "{{.ServerVersion}}").isEmpty()) {
            return List.of();
        }
        final var found = new ArrayList<String>();
        for (final var store : stores()) {
            if (image((String) store.get("image"))) {
                found.add((String) store.get("name"));
            }
        }
        return List.copyOf(found);
    }

    /**
     * Whether {@code image} is present, pulling it if it is not.
     */
    private static boolean image(final String image) {
        if (docker("image", "inspect", image).isPresent() || docker("pull", "-q", image).isPresent()) {
            return true;
        }
        LOGGER.warn("S3 runs: image {} is not available; skipping it", image);
        return false;
    }

    /**
     * The store called {@code name}, started and checked on first use.
     *
     * @param name one of {@link #names}
     * @return the store
     * @throws IllegalStateException when it could not be started or is unsafe, on every call
     */
    public static Live store(final String name) {
        final var started = READY.computeIfAbsent(name, key -> {
            try {
                return new Started(start(key), null);
            } catch (final RuntimeException error) {
                return new Started(null, error);
            }
        });
        if (started.error() != null) {
            throw new IllegalStateException(started.error().getMessage(), started.error());
        }
        return started.live();
    }

    private static Live start(final String name) {
        final Live store;
        if ("env".equals(name)) {
            final var endpoint = URI.create(System.getenv("S3_ENDPOINT"));
            final var region = environment("S3_REGION", "us-east-1");
            final var credentials = new Credentials(environment("S3_ACCESS", ""), environment("S3_SECRET", ""));
            final var path = !"false".equals(System.getenv("S3_PATH"));
            final var bucket = environment("S3_BUCKET", (String) CONFIG.get("bucket"));
            store = new Live(name, endpoint, region, credentials, bucket, path, storage(endpoint, region, credentials,
                    path));
        } else {
            final var config = stores().stream().filter(each -> name.equals(each.get("name"))).findFirst()
                    .orElseThrow();
            final var endpoint = container(config);
            final var region = (String) CONFIG.get("region");
            final var credentials = new Credentials((String) config.get("access"), (String) config.get("secret"));
            store = new Live(name, endpoint, region, credentials, (String) CONFIG.get("bucket"), true,
                    storage(endpoint, region, credentials, true));
            bucket(store);
        }
        conditional(store.storage(), store.fresh(), store.name());
        return store;
    }

    private static String environment(final String name, final String otherwise) {
        final var value = System.getenv(name);
        return value == null ? otherwise : value;
    }

    private static S3Storage storage(final URI endpoint, final String region, final Credentials credentials,
            final boolean path) {
        return new S3Storage(S3Options.builder().region(region).credentials(credentials).endpoint(endpoint).path(path)
                .build());
    }

    /**
     * Starts the container for {@code config} and returns its endpoint once it answers. A container a killed JVM left
     * is removed first.
     */
    private static URI container(final Map<String, Object> config) {
        stale();
        final var pid = ProcessHandle.current().pid();
        final var name = LABEL + "-" + config.get("name") + "-" + pid;
        final var port = ((Number) config.get("port")).intValue();
        final Path directory;
        try {
            directory = Files.createTempDirectory("s3_store_");
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
        final var command = new ArrayList<>(List.of("run", "-d", "--rm", "--name", name, "--label", LABEL + "=" + pid,
                "-p", "127.0.0.1::" + port));
        @SuppressWarnings("unchecked")
        final var files = (Map<String, Object>) config.get("files");
        for (final var file : files.entrySet()) {
            final var local = directory.resolve(file.getKey().substring(file.getKey().lastIndexOf('/') + 1));
            try {
                Files.writeString(local, JSON.write(file.getValue()));
            } catch (final IOException error) {
                throw new UncheckedIOException(error);
            }
            command.addAll(List.of("-v", local + ":" + file.getKey() + ":ro"));
        }
        @SuppressWarnings("unchecked")
        final var variables = (Map<String, Object>) config.get("env");
        variables.forEach((key, value) -> command.addAll(List.of("-e", key + "=" + value)));
        command.add((String) config.get("image"));
        @SuppressWarnings("unchecked")
        final var arguments = (List<Object>) config.get("args");
        arguments.forEach(argument -> command.add((String) argument));
        if (docker(command.toArray(String[]::new)).isEmpty()) {
            throw new IllegalStateException("S3 store " + name + " did not start");
        }
        Runtime.getRuntime().addShutdownHook(Thread.ofPlatform().unstarted(() -> {
            docker("rm", "-f", name);
            try (var paths = Files.list(directory)) {
                for (final var path : paths.toList()) {
                    Files.delete(path);
                }
                Files.delete(directory);
            } catch (final IOException error) {
                LOGGER.warn("S3 store {}: could not delete {}", name, directory, error);
            }
        }));
        Optional<String> address = Optional.empty();
        for (var attempt = 0; attempt < 100 && address.isEmpty(); attempt++) {
            address = docker("port", name, Integer.toString(port)).map(text -> text.split("\n")[0]);
            if (address.isEmpty()) {
                pause();
            }
        }
        final var endpoint = URI.create("http://" + address.orElseThrow(() -> new IllegalStateException(
                "S3 store " + name + " did not start")));
        try (var client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()) {
            for (var attempt = 0; attempt < 120; attempt++) {
                try {
                    client.send(HttpRequest.newBuilder(endpoint).timeout(Duration.ofSeconds(2)).build(),
                            HttpResponse.BodyHandlers.discarding());
                    return endpoint;
                } catch (final IOException ignored) {
                    pause();
                } catch (final InterruptedException error) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(error);
                }
            }
        }
        throw new IllegalStateException("S3 store " + name + " at " + endpoint + " did not answer");
    }

    /**
     * Removes every container of this harness whose JVM has gone, so a killed run leaves none behind for long.
     */
    private static void stale() {
        final var listed = docker("ps", "-a", "--filter", "label=" + LABEL, "--format",
                "{{.Names}} {{.Label \"" + LABEL + "\"}}");
        for (final var line : listed.orElse("").split("\n")) {
            final var parts = line.trim().split(" ");
            if (parts.length == 2 && ProcessHandle.of(Long.parseLong(parts[1])).isEmpty()) {
                LOGGER.info("S3 runs: removing {}, left by a run that has gone", parts[0]);
                docker("rm", "-f", parts[0]);
            }
        }
    }

    /**
     * Creates {@code store}'s bucket, when it does not exist, by a signed {@code PUT}.
     */
    private static void bucket(final Live store) {
        final var transport = new HTTPTransport();
        final var authority = store.endpoint().getRawAuthority();
        for (var attempt = 0;; attempt++) {
            final var headers = new HashMap<>(new Signer(store.credentials(), store.region()).sign("PUT",
                    "/" + store.bucket(), Map.of(), Map.of("host", authority), Signer.hash(new byte[0], 0, 0),
                    Instant.now()));
            headers.remove("host");
            final var sent = transport.send(new Request("PUT", store.endpoint().resolve("/" + store.bucket()), headers,
                    new byte[0], 0, 0, Request.XML), Duration.ofSeconds(10));
            final var reply = sent.ok() ? sent.value() : null;
            final var text = reply == null ? sent.error().message()
                    : new String(reply.body(), StandardCharsets.UTF_8);
            if (reply != null && (reply.status() == 200 || text.contains("BucketAlreadyOwnedByYou")
                    || text.contains("BucketAlreadyExists"))) {
                return;
            }
            // A store can answer before it can create buckets.
            if (attempt >= 40) {
                throw new IllegalStateException("S3 store " + store.name() + " refused to create bucket "
                        + store.bucket() + ": " + (reply == null ? "" : reply.status() + " ") + text);
            }
            pause();
        }
    }

    /**
     * Fails unless {@code storage} (the store called {@code name}) refuses a second create-only {@code PUT} of one
     * key, written under {@code root}.
     *
     * @param storage the store's storage
     * @param root    where the probe is written
     * @param name    the store's name, for the message
     * @throws IllegalStateException when the store cannot publish, or publishes twice
     */
    public static void conditional(final Storage storage, final Location root, final String name) {
        final var location = root.child("conditional").value();
        final var first = storage.publish(location, new byte[]{1});
        if (first instanceof Err<Void, ErrorDetails>(var error)) {
            throw new IllegalStateException("S3 store " + name + " cannot publish: " + error);
        }
        final var second = storage.publish(location, new byte[]{2});
        if (second.ok() || second.error().kind() != Kind.CONFLICT) {
            throw new IllegalStateException("S3 store " + name + " ignores If-None-Match: a second create-only PUT "
                    + "returned " + second + ", so publish is unsafe on it");
        }
        storage.delete(location);
    }

    /**
     * Deletes everything under {@code root}, so a shared bucket does not fill.
     *
     * @param storage the store's storage
     * @param root    a test's root
     */
    public static void empty(final Storage storage, final Location root) {
        final List<Location> found;
        try (var entries = storage.list(root, true)) {
            found = entries.filter(entry -> entry.ok()).map(entry -> entry.value().location()).toList();
        }
        for (final var location : found) {
            storage.delete(location);
        }
    }

    /**
     * The output of {@code docker arguments}, or empty when it fails.
     */
    private static Optional<String> docker(final String... arguments) {
        final var command = new ArrayList<String>();
        command.add("docker");
        command.addAll(List.of(arguments));
        try {
            final var process = new ProcessBuilder(command)
                    .redirectError(ProcessBuilder.Redirect.DISCARD).start();
            final String out;
            try (InputStream stream = process.getInputStream()) {
                out = new String(stream.readAllBytes(), StandardCharsets.UTF_8).trim();
            }
            if (!process.waitFor(5, TimeUnit.MINUTES)) {
                process.destroyForcibly();
                return Optional.empty();
            }
            return process.exitValue() == 0 ? Optional.of(out) : Optional.empty();
        } catch (final IOException error) {
            return Optional.empty();
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            return Optional.empty();
        }
    }

    private static void pause() {
        try {
            Thread.sleep(PAUSE);
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(error);
        }
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> stores() {
        return (List<Map<String, Object>>) CONFIG.get("stores");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> config() {
        try (var stream = LiveStores.class.getResourceAsStream("stores.json")) {
            return (Map<String, Object>) JSON.parse(new String(stream.readAllBytes(), StandardCharsets.UTF_8))
                    .value();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * One store, ready for tests.
     *
     * @param name        its name
     * @param endpoint    its address
     * @param region      the region its requests are signed for
     * @param credentials its keys
     * @param bucket      the bucket the tests write in
     * @param path        whether its addressing is path-style
     * @param storage     the storage reaching it, shared by every test
     */
    public record Live(String name, URI endpoint, String region, Credentials credentials, String bucket, boolean path,
            S3Storage storage) {

        /**
         * A fresh, empty prefix in the bucket: {@code s3://<bucket>/<token>/root}.
         *
         * @return the location
         */
        public Location fresh() {
            return Location.parse("s3://" + bucket + "/" + Ids.token() + "/root").value();
        }
    }

    /**
     * A store's start, once a JVM: the store, or why it could not be used, so a later test fails the same way rather
     * than starting it again.
     *
     * @param live  the store, or null
     * @param error why it could not be used, or null
     */
    private record Started(Live live, RuntimeException error) {
    }
}
