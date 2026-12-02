package org.libdbm.bigdata.storage.s3;

import org.libdbm.bigdata.storage.Location;
import org.slf4j.Logger;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.ProcessBuilder.Redirect;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * A child process for the ranged read memory test: serves an object of {@code args[0]} bytes from a loopback socket
 * and reads all of it before its tail with one ranged read, through the real transport. It exits 0 when the read
 * gives every byte, 1 when it fails, and with the JVM's status when the heap runs out.
 */
public final class RangedRead {

    /**
     * The tail the open reads.
     */
    private static final int TAIL = 64 << 10;

    private RangedRead() {
    }

    /**
     * Runs the read.
     *
     * @param args the object's size in bytes
     * @throws IOException when the server cannot be started
     */
    static void main(final String[] args) throws IOException {
        final var size = Integer.parseInt(args[0]);
        try (var server = new ServerSocket(0, 8, InetAddress.getLoopbackAddress())) {
            Thread.ofPlatform().daemon().start(() -> accept(server, size));
            final var storage = new S3Storage(S3Options.builder().region("us-east-1")
                    .credentials(new Credentials("AKID", "TOPSECRET"))
                    .endpoint(URI.create("http://127.0.0.1:" + server.getLocalPort())).path(true).retries(0).build());
            final var input = storage.open(Location.parse("s3://bucket/k").value()).value();
            final var read = input.read(0, size - TAIL);
            System.exit(read.ok() && read.value().length == size - TAIL ? 0 : 1);
        }
    }

    private static void accept(final ServerSocket server, final int size) {
        while (!server.isClosed()) {
            try {
                final var socket = server.accept();
                Thread.ofPlatform().daemon().start(() -> serve(socket, size));
            } catch (final IOException closed) {
                return;
            }
        }
    }

    /**
     * The open's suffix range, then any other range's bytes in 64 KiB writes.
     */
    private static void serve(final Socket socket, final int size) {
        try (socket; var in = socket.getInputStream(); var out = socket.getOutputStream()) {
            for (var head = head(in); head != null; head = head(in)) {
                final var suffix = head.contains("range: bytes=-");
                final var count = suffix ? TAIL : size - TAIL;
                final var range = suffix ? (size - TAIL) + "-" + (size - 1) : "0-" + (size - TAIL - 1);
                out.write(("HTTP/1.1 206 Partial Content\r\nContent-Length: " + count + "\r\nContent-Range: bytes "
                        + range + "/" + size + "\r\nETag: \"t\"\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                final var chunk = new byte[TAIL];
                for (var sent = 0; sent < count; sent += chunk.length) {
                    out.write(chunk, 0, Math.min(chunk.length, count - sent));
                }
                out.flush();
            }
        } catch (final IOException gone) {
            // the client went
        }
    }

    private static String head(final InputStream in) throws IOException {
        final var text = new StringBuilder();
        for (int code = in.read(); code >= 0; code = in.read()) {
            text.append((char) code);
            if (text.length() >= 4 && text.substring(text.length() - 4).equals("\r\n\r\n")) {
                return text.toString().toLowerCase(Locale.ROOT);
            }
        }
        return null;
    }

    /**
     * Runs a child JVM with a heap of {@code heap} that reads an object of {@code size} bytes.
     *
     * @param heap the {@code -Xmx} value
     * @param size the object's size
     * @return the child's exit status
     * @throws IOException          when the child cannot be started
     * @throws InterruptedException when the wait is interrupted
     */
    static int run(final String heap, final int size) throws IOException, InterruptedException {
        final var java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        final var path = new ArrayList<String>();
        for (final var type : List.of(RangedRead.class, S3Storage.class, Logger.class)) {
            path.add(Path.of(type.getProtectionDomain().getCodeSource().getLocation().getPath()).toString());
        }
        final var process = new ProcessBuilder(java, "-Xmx" + heap, "-cp", String.join(File.pathSeparator, path),
                RangedRead.class.getName(), Integer.toString(size)).redirectErrorStream(true)
                .redirectOutput(Redirect.DISCARD).start();
        return process.waitFor();
    }
}
