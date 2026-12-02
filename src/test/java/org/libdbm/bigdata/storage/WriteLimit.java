package org.libdbm.bigdata.storage;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Ok;
import org.libdbm.bigdata.core.Result;
import org.slf4j.Logger;

import java.io.File;
import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * A child process for the failed-write test: run under a file size limit
 * with SIGXFSZ ignored, so a write past the limit fails with EFBIG. Writes 1 MiB to {@code args[0]} through
 * {@link LocalStorage#create} and prints the result of {@code write}, then of {@code commit}, one per line: {@code ok}
 * or the kind of the Err.
 */
public final class WriteLimit {

    private WriteLimit() {
    }

    /**
     * Runs the write.
     *
     * @param args the target path
     */
    static void main(final String[] args) {
        final var output = new LocalStorage().create(Location.file(args[0])).value();
        for (final var result : List.of(output.write(new byte[1 << 20]), output.commit())) {
            System.out.println(text(result));
        }
        System.exit(0);
    }

    private static String text(final Result<Void, ErrorDetails> result) {
        return result instanceof Ok<Void, ErrorDetails> ? "ok" : result.error().kind().name().toLowerCase(Locale.ROOT);
    }

    /**
     * Runs a child JVM that writes {@code target} under a file size limit of 100 blocks, SIGXFSZ ignored.
     *
     * @param target the location to write
     * @return the lines the child printed to its standard output
     * @throws IOException          when the child cannot be started
     * @throws InterruptedException when the wait is interrupted
     */
    static List<String> run(final Location target) throws IOException, InterruptedException {
        final var java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        final var path = new ArrayList<String>();
        for (final var type : List.of(WriteLimit.class, LocalStorage.class, Logger.class)) {
            path.add(Path.of(type.getProtectionDomain().getCodeSource().getLocation().getPath()).toString());
        }
        final var process = new ProcessBuilder("sh", "-c", "trap '' XFSZ; ulimit -f 100; exec \"$0\" \"$@\"", java,
                "-XX:-UsePerfData", "-cp", String.join(File.pathSeparator, path), WriteLimit.class.getName(),
                target.path()).redirectError(Redirect.DISCARD).start();
        final var output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        process.waitFor();
        return output.lines().toList();
    }
}
