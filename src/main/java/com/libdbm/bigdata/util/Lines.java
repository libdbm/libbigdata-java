package com.libdbm.bigdata.util;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;

import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Line splitting over decoded text chunks, bounded so one huge line cannot exhaust memory.
 */
public final class Lines {

    private Lines() {
    }

    /**
     * {@code chunks} split into lines on {@code \n}, {@code \r\n} or a lone {@code \r} (classic Mac and Excel "CSV
     * (Macintosh)" files), each with its terminator. A line in progress past {@code max} characters ends the stream
     * with {@link Kind#CORRUPT}, before the whole line is buffered. {@code label} names the record kind in the error.
     * Lazy: closing the returned stream closes {@code chunks}.
     */
    public static Stream<Result<Line, ErrorDetails>> split(final Stream<String> chunks, final int max,
            final String label) {
        final var splitter = new Splitter(chunks.iterator(), max, label);
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(splitter, Spliterator.ORDERED), false)
                .onClose(chunks::close);
    }

    /**
     * {@code chunks} split into lines on {@code end}: on {@code \n}, {@code \r\n} or a lone {@code \r} as
     * {@link #split(Stream, int, String)} splits for {@code \n}, and otherwise on {@code end} alone, which may span
     * chunks. A terminator closes the line before it, so text ending with one has no empty last line. Bounded and lazy
     * as that method is.
     */
    public static Stream<Result<Line, ErrorDetails>> split(final Stream<String> chunks, final int max,
            final String label, final String end) {
        if (end.equals("\n")) {
            return split(chunks, max, label);
        }
        final var splitter = new Terminated(chunks.iterator(), max, label, end);
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(splitter, Spliterator.ORDERED), false)
                .onClose(chunks::close);
    }

    /**
     * As {@link #split}, without the terminators.
     */
    public static Stream<Result<String, ErrorDetails>> capped(final Stream<String> chunks, final int max,
            final String label) {
        return split(chunks, max, label).map(line -> line instanceof Ok<Line, ErrorDetails>(var value)
                ? Result.ok(value.text()) : line.cast());
    }

    /**
     * A line of text and the terminator that ended it.
     *
     * @param text the line, without its terminator
     * @param end  {@code \n}, {@code \r\n}, {@code \r}, or empty for a last line with none
     */
    public record Line(String text, String end) {
    }

    /**
     * Turns chunks into lines ended by a custom terminator, a chunk at a time, queuing the lines each chunk completes.
     */
    private static final class Terminated implements Iterator<Result<Line, ErrorDetails>> {

        private final Iterator<String> chunks;
        private final int max;
        private final String label;
        private final String end;
        private final ArrayDeque<Result<Line, ErrorDetails>> ready = new ArrayDeque<>();
        // The line in progress: text no terminator has closed yet.
        private final StringBuilder rest = new StringBuilder();
        private boolean done;

        private Terminated(final Iterator<String> chunks, final int max, final String label, final String end) {
            this.chunks = chunks;
            this.max = max;
            this.label = label;
            this.end = end;
        }

        @Override
        public boolean hasNext() {
            while (ready.isEmpty() && !done) {
                fill();
            }
            return !ready.isEmpty();
        }

        @Override
        public Result<Line, ErrorDetails> next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return ready.poll();
        }

        private void fill() {
            if (!chunks.hasNext()) {
                if (!rest.isEmpty()) {
                    ready.add(Result.ok(new Line(rest.toString(), "")));
                    rest.setLength(0);
                }
                done = true;
                return;
            }
            // The line in progress holds no whole terminator, so one ends at most its length less one back.
            final var from = Math.max(0, rest.length() - end.length() + 1);
            rest.append(chunks.next());
            var start = 0;
            for (var at = rest.indexOf(end, from); at >= 0; at = rest.indexOf(end, start)) {
                if (at - start > max) {
                    break;
                }
                ready.add(Result.ok(new Line(rest.substring(start, at), end)));
                start = at + end.length();
            }
            rest.delete(0, start);
            if (rest.length() > max) {
                ready.add(Result.fail(Kind.CORRUPT, label + " exceeds maxRecordBytes (" + max + ")"));
                done = true;
            }
        }
    }

    /**
     * Turns chunks into lines a chunk at a time, queuing the lines each chunk completes.
     */
    private static final class Splitter implements Iterator<Result<Line, ErrorDetails>> {

        private final Iterator<String> chunks;
        private final int max;
        private final String label;
        private final ArrayDeque<Result<Line, ErrorDetails>> ready = new ArrayDeque<>();
        private final StringBuilder rest = new StringBuilder();
        // A line a \r ended at the end of a chunk: the next chunk shows whether a \n follows it.
        private String held;
        private boolean done;

        private Splitter(final Iterator<String> chunks, final int max, final String label) {
            this.chunks = chunks;
            this.max = max;
            this.label = label;
        }

        @Override
        public boolean hasNext() {
            while (ready.isEmpty() && !done) {
                fill();
            }
            return !ready.isEmpty();
        }

        @Override
        public Result<Line, ErrorDetails> next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return ready.poll();
        }

        /**
         * Whether the line in progress is past the cap; if so, queue the error and stop.
         */
        private boolean over() {
            if (rest.length() > max) {
                ready.add(Result.fail(Kind.CORRUPT, label + " exceeds maxRecordBytes (" + max + ")"));
                done = true;
                return true;
            }
            return false;
        }

        private void fill() {
            if (!chunks.hasNext()) {
                if (held != null) {
                    ready.add(Result.ok(new Line(held, "\r")));
                    held = null;
                }
                if (!rest.isEmpty()) {
                    ready.add(Result.ok(new Line(rest.toString(), "")));
                    rest.setLength(0);
                }
                done = true;
                return;
            }
            final var chunk = chunks.next();
            var start = 0;
            if (held != null) {
                final var crlf = chunk.startsWith("\n");
                ready.add(Result.ok(new Line(held, crlf ? "\r\n" : "\r")));
                held = null;
                if (crlf) {
                    start = 1;
                }
            }
            // The next \n and \r at or after start, each searched only once it has been passed.
            var feed = chunk.indexOf('\n', start);
            var carriage = chunk.indexOf('\r', start);
            while (feed >= 0 || carriage >= 0) {
                final var at = carriage < 0 || (feed >= 0 && feed < carriage) ? feed : carriage;
                rest.append(chunk, start, at);
                if (over()) {
                    return;
                }
                final var text = rest.toString();
                rest.setLength(0);
                if (at == feed) {
                    ready.add(Result.ok(new Line(text, "\n")));
                    start = at + 1;
                } else if (at + 1 == chunk.length()) {
                    held = text;
                    start = at + 1;
                } else if (chunk.charAt(at + 1) == '\n') {
                    ready.add(Result.ok(new Line(text, "\r\n")));
                    start = at + 2;
                } else {
                    ready.add(Result.ok(new Line(text, "\r")));
                    start = at + 1;
                }
                if (feed >= 0 && feed < start) {
                    feed = chunk.indexOf('\n', start);
                }
                if (carriage >= 0 && carriage < start) {
                    carriage = chunk.indexOf('\r', start);
                }
            }
            if (start < chunk.length()) {
                rest.append(chunk, start, chunk.length());
                over();
            }
        }
    }
}
