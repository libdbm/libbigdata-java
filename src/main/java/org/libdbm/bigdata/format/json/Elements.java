package org.libdbm.bigdata.format.json;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Result;

import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.NoSuchElementException;

/**
 * The elements of one top-level JSON array, or the objects of input that holds top-level objects one after another,
 * as raw JSON text, read a chunk of characters at a time so a large array is never held whole.
 * A depth-tracking scan that honours strings and escapes finds each element's end, and each element
 * is capped at {@code max} characters. A leading, trailing or double comma, content after the closing {@code ]}, a
 * stray {@code }}, a missing or unterminated array, content after an object other than another object, and an
 * unterminated object are CORRUPT. A failure is the last element.
 */
final class Elements implements Iterator<Result<String, ErrorDetails>> {

    private final Iterator<String> chunks;
    private final int max;
    private final ArrayDeque<Result<String, ErrorDetails>> ready = new ArrayDeque<>();
    private final StringBuilder element = new StringBuilder();
    private boolean started;
    private boolean closed;
    private boolean active;
    private boolean expecting;
    private boolean single;
    private boolean quoted;
    private boolean escaped;
    private boolean done;
    private int depth;

    Elements(final Iterator<String> chunks, final int max) {
        this.chunks = chunks;
        this.max = max;
    }

    @Override
    public boolean hasNext() {
        while (ready.isEmpty() && !done) {
            if (!chunks.hasNext()) {
                done = true;
                // Empty or blank input holds no records, as the whole-text read gives.
                if (single && active) {
                    ready.add(Result.fail(Kind.CORRUPT, "Unterminated JSON object (missing closing \"}\")"));
                } else if (started && !single && !closed) {
                    ready.add(Result.fail(Kind.CORRUPT, "Unterminated JSON array (missing closing \"]\")"));
                }
                break;
            }
            scan(chunks.next());
        }
        return !ready.isEmpty();
    }

    @Override
    public Result<String, ErrorDetails> next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        return ready.poll();
    }

    private void fail(final String message) {
        ready.add(Result.fail(Kind.CORRUPT, message));
        done = true;
    }

    private void scan(final String chunk) {
        for (var i = 0; i < chunk.length() && !done; i++) {
            final var c = chunk.charAt(i);
            final var blank = Character.isWhitespace(c);
            // Once the array closes, only whitespace may follow: "[{}] garbage" is rejected, not truncated.
            if (closed) {
                if (!blank) {
                    fail("Unexpected content after JSON array");
                }
                continue;
            }
            if (!started) {
                if (blank) {
                    continue;
                }
                if (c == '{') {
                    // Top-level objects: each an element, closed by its own brace.
                    started = true;
                    single = true;
                    active = true;
                } else if (c != '[') {
                    fail("Expected a top-level JSON array");
                    continue;
                } else {
                    started = true;
                    continue;
                }
            }
            if (!active && single) {
                // Between top-level objects only whitespace or another object.
                if (blank) {
                    continue;
                }
                if (c != '{') {
                    fail("Unexpected content after JSON object");
                    continue;
                }
                active = true;
            }
            if (!active) {
                if (blank) {
                    continue;
                }
                if (c == ']') {
                    if (expecting) {
                        fail("Trailing comma in JSON array");
                        continue;
                    }
                    closed = true;
                    continue;
                }
                if (c == ',') {
                    // A separator is consumed below; one here is a leading or a double comma.
                    fail("Unexpected comma in JSON array");
                    continue;
                }
                active = true;
                expecting = false;
            }
            element.append(c);
            if (element.length() > max) {
                fail("JSON array element exceeds maxRecordBytes (" + max + ")");
                continue;
            }
            if (quoted) {
                if (escaped) {
                    escaped = false;
                } else if (c == '\\') {
                    escaped = true;
                } else if (c == '"') {
                    quoted = false;
                }
                continue;
            }
            if (c == '"') {
                quoted = true;
            } else if (c == '{' || c == '[') {
                depth++;
            } else if (c == '}' || c == ']') {
                depth--;
                if (single && depth == 0) {
                    // A top-level object closed.
                    emit(element.toString());
                } else if (depth < 0) {
                    // Only the array's ']' closes it; a stray '}' is malformed.
                    if (c != ']') {
                        fail("Unexpected \"}\" in JSON array");
                        continue;
                    }
                    emit(element.substring(0, element.length() - 1));
                    closed = true;
                }
            } else if (c == ',' && depth == 0 && !single) {
                emit(element.substring(0, element.length() - 1));
                expecting = true;
            }
        }
    }

    private void emit(final String text) {
        ready.add(Result.ok(text));
        element.setLength(0);
        active = false;
    }
}
