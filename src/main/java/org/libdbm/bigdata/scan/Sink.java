package org.libdbm.bigdata.scan;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Result;

/**
 * The options of a format that can be written: the record names the format, so a frame's {@code write} takes one of
 * these and writes the way its format writes. Every writer option record of the library implements it: the file
 * formats ({@code CSVOptions}, {@code JSONOptions}, {@code ParquetOptions}, {@code AvroOptions} and
 * {@code ArrowOptions}) as {@code Sink<Void>}, and the table formats ({@code DeltaOptions} and {@code IcebergOptions})
 * as {@code Sink<Long>}, the committed version. It is not sealed, so this package names no format; another
 * implementation is written as UNSUPPORTED.
 *
 * @param <T> what a write gives once it succeeds
 */
public interface Sink<T> {

    /**
     * Whether these options can be written with: every write checks them before it reads what it writes.
     *
     * @return Ok, or INVALID naming the first option out of range
     */
    Result<Void, ErrorDetails> check();
}
