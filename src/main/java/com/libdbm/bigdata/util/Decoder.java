package com.libdbm.bigdata.util;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.NoSuchElementException;

/**
 * Byte chunks decoded to text, keeping a character split across two chunks whole. A failed chunk, or bytes the
 * charset does not decode, ends the text and is kept, so the lines built on it end with that failure (see
 * {@link #lines}) rather than with a record cut short. One leading U+FEFF of UTF-8 text is dropped: a byte-order mark
 * is an encoding signature, not text, as DuckDB reads it.
 */
public final class Decoder implements Iterator<String> {

    private final Iterator<Result<byte[], ErrorDetails>> chunks;
    private final CharsetDecoder decoder;
    private ByteBuffer pending = ByteBuffer.allocate(0);
    private ErrorDetails failure;
    private String next;
    private boolean done;
    private boolean started;

    /**
     * A decoder of {@code chunks} with {@code charset}, which reports bytes it does not decode.
     *
     * @param chunks  the bytes, in order
     * @param charset their encoding
     */
    public Decoder(final Iterator<Result<byte[], ErrorDetails>> chunks, final Charset charset) {
        this.chunks = chunks;
        this.decoder = charset.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT);
    }

    @Override
    public boolean hasNext() {
        while (next == null && !done) {
            if (!chunks.hasNext()) {
                done = true;
                next = flush();
                break;
            }
            final var chunk = chunks.next();
            if (!(chunk instanceof Ok<byte[], ErrorDetails>(var bytes))) {
                failure = chunk.error();
                done = true;
                break;
            }
            final var input = ByteBuffer.allocate(pending.remaining() + bytes.length).put(pending).put(bytes).flip();
            final var output = CharBuffer.allocate((int) (input.remaining() * (double) decoder.maxCharsPerByte()) + 1);
            final var result = decoder.decode(input, output, false);
            if (result.isError()) {
                fail();
                break;
            }
            pending = input.slice();
            final var text = signed(output.flip().toString());
            if (!text.isEmpty()) {
                next = text;
            }
        }
        return next != null;
    }

    private String flush() {
        final var output = CharBuffer.allocate(pending.remaining() * 2 + 16);
        if (decoder.decode(pending, output, true).isError() || decoder.flush(output).isError()) {
            fail();
            return null;
        }
        final var text = signed(output.flip().toString());
        return text.isEmpty() ? null : text;
    }

    /**
     * {@code text} without the byte-order mark that may begin UTF-8 text, when it is the first text decoded.
     */
    private String signed(final String text) {
        if (started || text.isEmpty()) {
            return text;
        }
        started = true;
        return decoder.charset().equals(StandardCharsets.UTF_8) && text.charAt(0) == '\uFEFF' ? text.substring(1)
                : text;
    }

    private void fail() {
        failure = new ErrorDetails(Kind.CORRUPT, "The text is not valid " + decoder.charset().name(),
                new CharacterCodingException());
        done = true;
    }

    @Override
    public String next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        final var text = next;
        next = null;
        return text;
    }

    /**
     * {@code lines}, followed by this decoder's failure, if it had one, once they end.
     *
     * @param lines the lines split from this decoder's text
     * @param <T>   the element type
     * @return the lines, then the failure
     */
    public <T> Iterator<Result<T, ErrorDetails>> lines(final Iterator<Result<T, ErrorDetails>> lines) {
        return new Iterator<>() {
            private boolean reported;

            @Override
            public boolean hasNext() {
                return lines.hasNext() || (failure != null && !reported);
            }

            @Override
            public Result<T, ErrorDetails> next() {
                if (lines.hasNext()) {
                    return lines.next();
                }
                if (failure != null && !reported) {
                    reported = true;
                    return Result.err(failure);
                }
                throw new NoSuchElementException();
            }
        };
    }
}
