package com.libdbm.bigdata.scan;

/**
 * The options of a format that can be read: the record names the format, so a frame's {@code read} and
 * {@code batches} take one of these and read the file the way its format reads. Every reader option record of the
 * library implements it ({@code CSVOptions}, {@code JSONOptions}, {@code ParquetOptions}, {@code AvroOptions},
 * {@code ArrowOptions}, {@code DeltaOptions}, {@code IcebergOptions} and {@code DatasetOptions}). It is not sealed, so
 * this package names no format; another implementation is read as UNSUPPORTED.
 */
public interface Source {
}
