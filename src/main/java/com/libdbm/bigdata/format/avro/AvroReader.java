package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Ending;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.avro.internal.Blocks;
import com.libdbm.bigdata.format.avro.internal.Container;
import com.libdbm.bigdata.format.avro.internal.Cursor;
import com.libdbm.bigdata.format.avro.internal.Decoder;
import com.libdbm.bigdata.format.avro.internal.Header;
import com.libdbm.bigdata.format.avro.internal.Tables;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Reads Avro object container files into records: the header (magic, metadata
 * and sync marker), then each block (its record count, its size, its data under the file's codec and its sync
 * marker). Every block must hold exactly the records it declares. One decoder reads the whole file, so the value
 * budget of its arrays and maps spans the file.
 *
 * <p>Records are unmodifiable maps in the schema's field order, with the value forms of the decoder: {@code Integer}
 * for int, {@code Float} for float, {@code byte[]} for bytes and fixed, {@code Instant} for dates and timestamps,
 * {@code Duration} for times and core {@code Decimal} for decimals.
 *
 * <p>A file in a {@link Storage} is read by range: the header in a window that grows from 64 KiB to 4 MiB, then each
 * block through a buffered cursor, charged against the compressed-input cap before it is read.
 *
 * <p>A file whose root is a record reads as a core {@link Table}, its fields the columns, mapped after
 * DuckDB's {@code read_avro}: whole, in batches, or only its schema, from its header. A table read decodes each
 * record's fields straight into the value lists of their columns, with no map made for a
 * record.
 *
 * <p>A failure is an Err, never thrown: INVALID for options that fail {@link AvroOptions#check}; MISSING or IO when
 * a file cannot be opened or read; CORRUPT for a
 * malformed file; LIMIT past a cap; UNSUPPORTED for an unknown codec,
 * or a schema whose root is neither a record nor a map, and for a table read a root other than a record or a field
 * with no core form.
 */
public final class AvroReader {

    /**
     * The name of the reader in the caps' messages.
     */
    private static final String LABEL = "Avro result";

    /**
     * The records decoded into columns at a time by a table read, its byte cap checked after each.
     */
    private static final int CHUNK = 4096;

    private final AvroOptions options;

    /**
     * A reader with {@code options}, which each entry point checks with {@link AvroOptions#check}.
     *
     * @param options the caps of a read
     */
    public AvroReader(final AvroOptions options) {
        this.options = Objects.requireNonNull(options, "options");
    }

    // The root is a record or a map, so the decoder gives a map with string keys.
    @SuppressWarnings("unchecked")
    private static Map<String, Object> record(final Object value) {
        return (Map<String, Object>) value;
    }

    /**
     * The records of the file at {@code location}, read by range through {@link Storage#open} under every cap of the
     * options. The file is closed on every path.
     *
     * @param storage  where the file is
     * @param location the file
     * @return the records, or the failure: MISSING or IO when the file cannot be opened or read
     */
    public Result<List<Map<String, Object>>, ErrorDetails> read(final Storage storage, final Location location) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return opened.cast();
        }
        try (input) {
            return Malformed.capture(() -> {
                final var container = new Container(input, options.bytes(), options.compressed());
                container.header().check();
                final var records = new ArrayList<Map<String, Object>>();
                for (var record = container.next(); record != null; record = container.next()) {
                    records.add(record);
                    count(records.size());
                }
                return Collections.unmodifiableList(records);
            });
        }
    }

    /**
     * The records of the file at {@code location}, one at a time. The decompressed and
     * compressed caps of the options apply and the record cap does not: a stream is bounded by what its consumer
     * keeps. The stream holds the open file until it ends or is closed: close it, as {@code Files.lines} is closed.
     *
     * @param storage  where the file is
     * @param location the file
     * @return the records; a failure ends the stream with an Err, and options that fail {@link AvroOptions#check}
     * (INVALID) or a file that cannot be opened are its only element
     */
    public Stream<Result<Map<String, Object>, ErrorDetails>> records(final Storage storage, final Location location) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        final var checked = options.check();
        if (!checked.ok()) {
            return Stream.of(checked.cast());
        }
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return Stream.of(opened.cast());
        }
        final var container = Malformed.capture(() -> {
            final var made = new Container(input, options.bytes(), options.compressed());
            made.header().check();
            return made;
        });
        if (!(container instanceof Ok<Container, ErrorDetails>(var file))) {
            input.close();
            return Stream.of(container.cast());
        }
        final var records = Ending.of(file::next, input::close);
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(records, Spliterator.ORDERED), false)
                .onClose(records::release);
    }

    /**
     * The schema of the file at {@code location}, reading only its header: the fields of its root record, or the
     * projected ones in file order, mapped as {@link #read(Storage, Location, ScanOptions)} maps them.
     *
     * @param storage  where the file is
     * @param location the file
     * @param options  the projection
     * @return the schema, or the failure: INVALID for an unknown projected column, UNSUPPORTED for a root other than
     * a record or a selected field with no core form
     */
    public Result<Schema, ErrorDetails> schema(final Storage storage, final Location location,
            final ScanOptions options) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(options, "options");
        final var checked = this.options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return opened.cast();
        }
        try (input) {
            return Malformed.capture(() -> Tables.of(container(input).header().definition(), options.projection())
                    .schema());
        }
    }

    /**
     * The schema JSON the file at {@code location} was written with, as written, from its header alone, so a
     * file rewritten from it keeps its exact writer schema.
     *
     * @param storage  where the file is
     * @param location the file
     * @return the schema JSON, or the failure: MISSING or IO when the file cannot be opened or read, CORRUPT for a
     * malformed header
     */
    public Result<String, ErrorDetails> text(final Storage storage, final Location location) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return opened.cast();
        }
        try (input) {
            return Malformed.capture(() -> container(input).header().text());
        }
    }

    /**
     * The table in the file at {@code location}: the fields of its root record as columns, after DuckDB's
     * {@code read_avro} (a union of null and one type is that type, nullable). Materialization stops with LIMIT once
     * it would pass the {@code maxRows} or {@code maxBytes} of {@code options} (null for no cap), checked every
     * {@value #CHUNK} records; the record cap of the reader's options does not apply, its decompressed and compressed
     * caps do. {@link #batches} reads in bounded memory instead.
     *
     * @param storage  where the file is
     * @param location the file
     * @param options  the projection and caps; a filter prunes nothing, Avro having no statistics
     * @return the table, or the failure: as {@link #schema(Storage, Location, ScanOptions)} fails, INVALID for a
     * filtered column the file lacks, or as {@link #read(Storage, Location)} fails
     */
    public Result<Table, ErrorDetails> read(final Storage storage, final Location location,
            final ScanOptions options) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(options, "options");
        if (options.limit() != null) {
            return AvroScan.builder(storage, location).options(this.options).build().read(options);
        }
        final var checked = this.options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return opened.cast();
        }
        try (input) {
            return Malformed.capture(() -> {
                final var container = container(input);
                final var tables = Tables.of(container.header().definition(), options.projection());
                tables.known(options.filter());
                final var pieces = new ArrayList<Table>();
                var places = tables.places();
                var count = 0;
                var rows = 0L;
                var bytes = 0L;
                var more = container.next(places);
                while (more) {
                    rows++;
                    count++;
                    // The record after a full chunk is decoded, into fresh places, before the chunk's caps are
                    // checked, so a failure there is reported first.
                    final var next = count == CHUNK ? tables.places() : places;
                    more = container.next(next);
                    if (next != places || !more) {
                        final var piece = tables.table(places);
                        pieces.add(piece);
                        bytes += piece.memory();
                        Malformed.unwrap(Limits.enforce(rows, bytes, options.maxRows(), options.maxBytes(), LABEL));
                        count = 0;
                    }
                    places = next;
                }
                return tables.join(pieces);
            });
        }
    }

    /**
     * The file at {@code location} as tables of at most {@code size} records, each with the schema
     * {@link #schema(Storage, Location, ScanOptions)} gives; the last may hold fewer. The caps of {@code options} and
     * the reader's record cap are not applied: a stream is bounded by what its consumer keeps; the decompressed and
     * compressed caps are. The stream holds the open file until it ends or is closed: close it, as
     * {@code Files.lines} is closed.
     *
     * @param storage  where the file is
     * @param location the file
     * @param size     the most records in a batch
     * @param options  the projection; a filter prunes nothing, Avro having no statistics
     * @return the batches, none for a file with no records; a failure ends the stream with an Err, and options that
     * fail {@link AvroOptions#check}, a size below 1 or a filtered column the file lacks (INVALID), or a file
     * that cannot be opened or mapped, are its only element
     */
    public Stream<Result<Table, ErrorDetails>> batches(final Storage storage, final Location location,
            final int size, final ScanOptions options) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(options, "options");
        final var checked = this.options.check();
        if (!checked.ok()) {
            return Stream.of(checked.cast());
        }
        final var sized = Limits.batch(size);
        if (!sized.ok()) {
            return Stream.of(sized.cast());
        }
        final var opened = storage.open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return Stream.of(opened.cast());
        }
        final var started = Malformed.capture(() -> {
            final var container = container(input);
            final var tables = Tables.of(container.header().definition(), options.projection());
            tables.known(options.filter());
            return Ending.<Table>of(() -> {
                final var places = tables.places();
                var count = 0;
                while (count < size && container.next(places)) {
                    count++;
                }
                return count == 0 ? null : tables.table(places);
            }, input::close);
        });
        if (!(started instanceof Ok<Ending<Table>, ErrorDetails>(var batches))) {
            input.close();
            return Stream.of(started.cast());
        }
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(batches, Spliterator.ORDERED), false)
                .onClose(batches::release);
    }

    private Container container(final Input input) {
        return new Container(input, options.bytes(), options.compressed());
    }

    /**
     * The records of the file held in {@code bytes}, under the record and decompressed-byte caps of the options;
     * the compressed-input cap is not applied, since the whole file is already in memory.
     *
     * @param bytes the whole file
     * @return the records, or the failure
     */
    public Result<List<Map<String, Object>>, ErrorDetails> read(final byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        return Malformed.capture(() -> records(new Cursor(bytes)));
    }

    private List<Map<String, Object>> records(final Cursor cursor) {
        final var header = Header.read(cursor);
        header.check();
        final var decoder = new Decoder(header.definition());
        final var blocks = new Blocks(options.bytes(), null);
        final var least = header.definition().least();
        final var records = new ArrayList<Map<String, Object>>();
        while (!cursor.atEnd()) {
            final var count = cursor.readLong();
            final var size = cursor.readLong();
            Blocks.count(count);
            final var block = blocks.inflate(header.codec(), cursor.readFixed(size));
            if (!Arrays.equals(cursor.readFixed(16), header.sync())) {
                throw Malformed.corrupt("Avro block sync mismatch (corrupt or spliced OCF)");
            }
            Blocks.holds(count, block.length, least);
            final var data = new Cursor(block);
            for (var index = 0L; index < count; index++) {
                records.add(record(decoder.decode(data)));
                count(records.size());
            }
            // Leftover bytes mean the declared count under-reads, which would lose records silently.
            if (!data.atEnd()) {
                throw Malformed.corrupt("Avro OCF block not fully consumed: declared record count is too small");
            }
        }
        return Collections.unmodifiableList(records);
    }

    // LIMIT once size records pass the record cap.
    private void count(final int size) {
        if (options.records() != null && size > options.records()) {
            throw new Malformed(new ErrorDetails(Kind.LIMIT, "Avro OCF exceeds records=" + options.records()
                    + "; pass AvroOptions.builder().records(null) to allow it"));
        }
    }
}
