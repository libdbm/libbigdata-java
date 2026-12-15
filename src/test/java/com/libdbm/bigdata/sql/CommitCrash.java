package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import com.libdbm.bigdata.storage.StorageTransactionLog;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

/**
 * A child process for the crashed transaction tests, as the Dart library's {@code crash_child.dart}: in the directory
 * {@code args[0]}, with the transaction log at {@code <args[0]>/log}, a transaction inserts {@code 2} into the tables
 * {@code d1}, {@code ice} and {@code d2}, copies it to the file {@code out.csv}, and commits, and the JVM halts with status 9 once the step {@code args[1]}
 * ({@code prepare} or {@code decide}) is written, holding every lock. {@code Runtime.halt} runs no {@code finally}
 * block and no shutdown hook, so what it leaves is what a process killed there leaves.
 */
public final class CommitCrash {

    private CommitCrash() {
    }

    /**
     * Runs the transaction.
     *
     * @param args the directory and the step to halt at
     */
    static void main(final String[] args) {
        final var root = Location.file(args[0]);
        final var log = new Recorder(new StorageTransactionLog(new LocalStorage(), Location.file(Path.of(args[0],
                "log").toString())));
        log.halt(args[1]);
        final var engine = SQLEngine.open(EngineOptions.builder().readOnly(false).transactions(log).mounts(List.of(
                new Mount(new LocalStorage(), root))).build()).value();
        final var session = engine.session();
        for (final var sql : List.of("BEGIN", "INSERT INTO 'd1' VALUES (2)", "INSERT INTO 'ice' VALUES (2)",
                "INSERT INTO 'd2' VALUES (2)", "COPY (SELECT 2 AS n) TO 'out.csv'", "COMMIT")) {
            final var result = session.execute(sql);
            if (!result.ok()) {
                throw new IllegalStateException(sql + ": " + result.error());
            }
        }
        // The step was never reached.
        System.exit(0);
    }

    /**
     * Runs a child JVM that commits in {@code directory} and halts once {@code step} is written.
     *
     * @param directory the tables' directory
     * @param step      the step to halt at
     * @return the child's exit status: 9 when it halted at the step
     * @throws IOException          when the child cannot be started
     * @throws InterruptedException when the wait is interrupted
     */
    static int run(final Path directory, final String step) throws IOException, InterruptedException {
        final var java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        final var path = String.join(File.pathSeparator, Stream.of(System.getProperty("java.class.path"), System
                .getProperty("jdk.module.path")).filter(part -> part != null && !part.isEmpty()).toList());
        final var process = new ProcessBuilder(java, "-cp", path, CommitCrash.class.getName(), directory.toString(),
                step).redirectErrorStream(true).start();
        final var output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        final var status = process.waitFor();
        if (status != 9) {
            throw new IllegalStateException("The child ended with " + status + ": " + output);
        }
        return status;
    }
}
