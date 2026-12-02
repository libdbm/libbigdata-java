package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.util.Lines.Line;

import java.util.Iterator;
import java.util.NoSuchElementException;

/**
 * Logical records from physical lines: a quoted field that spans lines (RFC 4180, section 2.6) is joined, keeping
 * the line break inside it as written. An unclosed quote fails once the record passes {@code maxRecordBytes}, rather
 * than buffer the rest of the file, and at the end of the input otherwise. A failure is the last element.
 */
final class Records implements Iterator<Result<String, ErrorDetails>> {

    private final Iterator<Result<Line, ErrorDetails>> lines;
    private final Parser parser;
    private final int max;
    private final StringBuilder buffer = new StringBuilder();
    private Result<String, ErrorDetails> next;
    private boolean done;
    private int number;

    Records(final Iterator<Result<Line, ErrorDetails>> lines, final Parser parser, final int max) {
        this.lines = lines;
        this.parser = parser;
        this.max = max;
    }

    @Override
    public boolean hasNext() {
        if (next == null && !done) {
            next = advance();
            if (next == null || !next.ok()) {
                done = true;
            }
        }
        return next != null;
    }

    @Override
    public Result<String, ErrorDetails> next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        final var record = next;
        next = null;
        return record;
    }

    private Result<String, ErrorDetails> advance() {
        var open = false;
        var end = "";
        var start = 0;
        buffer.setLength(0);
        while (lines.hasNext()) {
            final var read = lines.next();
            if (!(read instanceof Ok<Line, ErrorDetails>(var line))) {
                return read.cast();
            }
            number++;
            final var text = line.text();
            if (!open && text.indexOf(parser.quote()) < 0) {
                return Result.ok(text);
            }
            final var unclosed = parser.opens(text, open);
            if (!open && !unclosed) {
                return Result.ok(text);
            }
            if (open) {
                buffer.append(end.isEmpty() ? "\n" : end);
            } else {
                start = number;
            }
            buffer.append(text);
            end = line.end();
            open = unclosed;
            if (!open) {
                return Result.ok(buffer.toString());
            }
            if (buffer.length() > max) {
                return Result.fail(Kind.CORRUPT, "Unterminated quoted field starting at line " + start
                        + " exceeds maxRecordBytes (" + max + ")");
            }
        }
        if (open) {
            return Result.fail(Kind.CORRUPT, "Unterminated quoted field starting at line " + start);
        }
        return null;
    }
}
