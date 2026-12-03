package com.libdbm.bigdata.cli.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;

/**
 * The script of {@code -f}, read a line at a time as it runs: 64 KiB at a time through a UTF-8 decoder that
 * reports malformed input, so a script of any length is read once and never held whole. A line ends at {@code \n}
 * alone, as {@link Statements#split} splits a text, so a {@code \r} stays in it. The file is read from the working
 * directory, not confined to the engine's mounts, and a failure is a {@code Cannot open file: <path> (<reason>)}
 * message under its kind.
 */
public final class Script implements AutoCloseable {

    /**
     * The longest line, in characters: four times the parser's limit, as a line of comments before a statement is
     * not part of it and may pass the limit; the splitter refuses a statement past it.
     */
    static final int LINE = 4 * Splitter.LIMIT;
    private static final int CHUNK = 1 << 16;
    private final String path;
    private final InputStream input;
    private final CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder()
            .onMalformedInput(CodingErrorAction.REPORT).onUnmappableCharacter(CodingErrorAction.REPORT);
    private final ByteBuffer bytes = ByteBuffer.allocate(CHUNK).limit(0);
    private final CharBuffer chars = CharBuffer.allocate(CHUNK).limit(0);
    private final StringBuilder line = new StringBuilder();
    // The bytes the decoder has read: the offset in the file of the first byte of bytes not yet decoded.
    private long offset;
    // Whether the input is decoded to its end, and whether its last line has been given.
    private boolean end;
    private boolean last;
    // Malformed input past the last chunk's good text, given once that text has been read.
    private ErrorDetails malformed;
    // The lines given.
    private long number;

    private Script(final String path, final InputStream input) {
        this.path = path;
        this.input = input;
    }

    /**
     * Open the script at {@code path}.
     *
     * @param path the file, relative to the working directory
     * @return the script, or an Err: MISSING, DENIED or IO {@code Cannot open file: <path> (<reason>)}
     */
    public static Result<Script, ErrorDetails> open(final String path) {
        try {
            return Result.ok(new Script(path, Files.newInputStream(Path.of(path))));
        } catch (final InvalidPathException missing) {
            return Result.fail(Kind.MISSING, "Cannot open file: " + path + " (No such file or directory)", missing);
        } catch (final IOException failed) {
            return Result.err(failure(path, failed));
        }
    }

    /**
     * The number of statements of the script at {@code path}, read through once as {@link Shell#script} reads it,
     * for {@code --verbose}'s {@code Executing statement <i>/<n>}.
     *
     * @param path the file
     * @return the count, or an Err as {@link #open} and {@link #next} give
     */
    public static Result<Integer, ErrorDetails> count(final String path) {
        final var opened = open(path);
        if (!opened.ok()) {
            return opened.cast();
        }
        try (final var script = opened.value()) {
            final var splitter = new Splitter();
            var count = 0;
            while (true) {
                final var next = script.next();
                if (!next.ok()) {
                    return next.cast();
                }
                if (next.value() == null) {
                    return Result.ok(count + splitter.statements().list().size());
                }
                final var added = splitter.add(next.value());
                count += splitter.take().size();
                if (!added.ok()) {
                    return added.cast();
                }
            }
        }
    }

    /**
     * A failure to open or read the file at {@code path}: {@code Cannot open file: <path> (<reason>)}, by kind.
     */
    private static ErrorDetails failure(final String path, final IOException failed) {
        if (failed instanceof NoSuchFileException) {
            return new ErrorDetails(Kind.MISSING, "Cannot open file: " + path + " (No such file or directory)", failed);
        }
        if (failed instanceof AccessDeniedException) {
            return new ErrorDetails(Kind.DENIED, "Cannot open file: " + path + " (Permission denied)", failed);
        }
        final var reason = failed instanceof FileSystemException system && system.getReason() != null
                ? system.getReason() : failed.getMessage();
        return new ErrorDetails(Kind.IO, "Cannot open file: " + path + " (" + reason + ")", failed);
    }

    /**
     * The next line, without its {@code \n}; after the last {@code \n}, the text after it, empty or not, as
     * {@link Statements#split} reads a text.
     *
     * @return the line, null once every line has been given, or an Err: CORRUPT {@code Failed to decode data using
     * encoding 'utf-8': <path> (at byte offset <n>)} at malformed input, its offset in the file counted from 0,
     * LIMIT {@code Line <n> of <path> is longer than 4194304 characters} past {@link #LINE}, or IO as
     * {@link #open} words it when the file cannot be read
     */
    public Result<String, ErrorDetails> next() {
        while (true) {
            final var array = chars.array();
            final var from = chars.position();
            final var to = chars.limit();
            for (var i = from; i < to; i++) {
                if (array[i] == '\n') {
                    line.append(array, from, i - from);
                    chars.position(i + 1);
                    return line.length() > LINE ? longer() : Result.ok(take());
                }
            }
            line.append(array, from, to - from);
            chars.position(to);
            if (line.length() > LINE) {
                return longer();
            }
            if (end) {
                if (last) {
                    return Result.ok(null);
                }
                last = true;
                return Result.ok(take());
            }
            if (malformed != null) {
                return Result.err(malformed);
            }
            final var filled = fill();
            if (!filled.ok()) {
                return filled.cast();
            }
        }
    }

    @Override
    public void close() {
        try {
            input.close();
        } catch (final IOException ignored) {
            // Nothing was written, and every line read has been given: a failed close loses nothing.
        }
    }

    /**
     * The line being read is past {@link #LINE}: an Err, its text dropped.
     */
    private Result<String, ErrorDetails> longer() {
        line.setLength(0);
        return Result.fail(Kind.LIMIT, "Line " + (number + 1) + " of " + path + " is longer than " + LINE
                + " characters");
    }

    private String take() {
        number++;
        final var text = line.toString();
        line.setLength(0);
        return text;
    }

    /**
     * Read and decode the next chunk into {@code chars}, which every caller has read to its end; at malformed input,
     * the text before it, and the error kept for when that is read.
     */
    private Result<Void, ErrorDetails> fill() {
        final int read;
        try {
            bytes.compact();
            read = input.read(bytes.array(), bytes.position(), bytes.remaining());
        } catch (final IOException failed) {
            return Result.err(failure(path, failed));
        }
        if (read > 0) {
            bytes.position(bytes.position() + read);
        }
        bytes.flip();
        chars.clear();
        final var start = bytes.position();
        final var decoded = decoder.decode(bytes, chars, read < 0);
        offset += bytes.position() - start;
        if (decoded.isError()) {
            malformed = new ErrorDetails(Kind.CORRUPT, "Failed to decode data using encoding 'utf-8': " + path
                    + " (at byte offset " + offset + ")");
        }
        if (malformed == null && read < 0 && decoded.isUnderflow()) {
            decoder.flush(chars);
            end = true;
        }
        chars.flip();
        return Result.ok(null);
    }
}
