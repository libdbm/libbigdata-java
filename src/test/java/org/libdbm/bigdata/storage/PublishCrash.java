package org.libdbm.bigdata.storage;

import org.slf4j.Logger;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * A child process for the publish crash tests: publishes {@code args[0]} holding {@code args[2]} and halts the JVM
 * with status 9 at the step {@code args[1]}, before the publish finishes. {@code Runtime.halt} runs no
 * {@code finally} block and no shutdown hook, so what it leaves behind is what a writer killed at that point leaves.
 */
public final class PublishCrash {

    private PublishCrash() {
    }

    /**
     * Runs the publish.
     *
     * @param args the target path, the step to halt at, and the content
     */
    static void main(final String[] args) {
        final var storage = new LocalStorage((step, location) -> {
            if (step.equals(args[1])) {
                Runtime.getRuntime().halt(9);
            }
        });
        storage.publish(Location.file(args[0]), args[2].getBytes(StandardCharsets.UTF_8));
        // The step was never reached.
        System.exit(0);
    }

    /**
     * Runs a child JVM that publishes {@code target} holding {@code content} and halts at {@code step}.
     *
     * @param target  the location to publish
     * @param step    the step to halt at
     * @param content the content to publish
     * @return the child's exit status (9 when it halted at the step) and its output
     * @throws IOException          when the child cannot be started
     * @throws InterruptedException when the wait is interrupted
     */
    static Outcome run(final Location target, final String step, final String content)
            throws IOException, InterruptedException {
        final var java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        final var path = new ArrayList<String>();
        for (final var type : List.of(PublishCrash.class, LocalStorage.class, Logger.class)) {
            path.add(Path.of(type.getProtectionDomain().getCodeSource().getLocation().getPath()).toString());
        }
        final var process = new ProcessBuilder(java, "-cp", String.join(File.pathSeparator, path),
                PublishCrash.class.getName(), target.path(), step, content).redirectErrorStream(true).start();
        final var output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        return new Outcome(process.waitFor(), output);
    }

    /**
     * How a child ended.
     *
     * @param status its exit status
     * @param output what it wrote to standard output and standard error
     */
    record Outcome(int status, String output) {
    }
}
