package com.libdbm.bigdata.storage;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

/**
 * Temporary directories for the local storage tests.
 */
final class Directories {

    private Directories() {
    }

    /**
     * Deletes {@code directory} and everything below it, without following links, restoring permissions a test took
     * away.
     *
     * @param directory the directory to delete
     * @throws IOException when something cannot be deleted
     */
    static void delete(final Path directory) throws IOException {
        if (!Files.exists(directory, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(directory)) {
            for (final var path : walk.sorted(Comparator.reverseOrder()).toList()) {
                if (!Files.isSymbolicLink(path)) {
                    Files.setPosixFilePermissions(path, PosixFilePermissions.fromString("rwx------"));
                }
                Files.delete(path);
            }
        }
    }

    /**
     * The names in {@code directory}, hidden ones included, sorted.
     *
     * @param directory the directory to list
     * @return the names
     * @throws IOException when it cannot be listed
     */
    static List<String> names(final Path directory) throws IOException {
        try (Stream<Path> list = Files.list(directory)) {
            return list.map(path -> path.getFileName().toString()).sorted().toList();
        }
    }
}
