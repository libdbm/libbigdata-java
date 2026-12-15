package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVScan;
import com.libdbm.bigdata.format.csv.Dialect;
import com.libdbm.bigdata.format.csv.internal.Sniffer;
import com.libdbm.bigdata.format.dataset.internal.Listing;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Format;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.Locale;
import java.util.Set;
import java.util.function.Supplier;

/**
 * The CSV format SQL reads with: one file is sniffed for its dialect and header, under the statement's deadline, and
 * every file it opens reads with that result, so the files of a glob, a directory or a list read alike. The file
 * sniffed is the first CSV file of the source's listing, as DuckDB samples it, whichever file a parallel read opens
 * first; a plain file is itself. One is made for each open of a source, so a file that changes is sniffed again.
 */
final class Sniffing implements Format {

    private static final String NAME = "csv";

    private final CSVOptions options;
    private final Dialect hints;
    private final Supplier<Result<Location, ErrorDetails>> first;
    private CSVOptions found;

    /**
     * A sniffing format.
     *
     * @param options the options to read with, kept but for those sniffed
     * @param hints   the parts of the dialect kept as given
     * @param first   the file to sniff, as {@link #first} finds it; null to sniff the file opened
     */
    Sniffing(final CSVOptions options, final Dialect hints, final Supplier<Result<Location, ErrorDetails>> first) {
        this.options = options;
        this.hints = hints;
        this.first = first;
    }

    /**
     * {@code formats} with a sniffing CSV format in place of its CSV format, or as they are when they read no CSV.
     */
    static Formats of(final Formats formats, final Supplier<Result<Location, ErrorDetails>> first) {
        return formats.names().contains(NAME) ? formats.with(new Sniffing(CSVOptions.defaults(), Dialect.none(),
                first)) : formats;
    }

    /**
     * This format, sniffing the file {@code first} finds.
     */
    Sniffing listed(final Supplier<Result<Location, ErrorDetails>> first) {
        return new Sniffing(options, hints, first);
    }

    /**
     * The first CSV file of the listing of {@code location}, a glob or a directory, as the dataset reader lists it;
     * null when it holds none.
     */
    static Supplier<Result<Location, ErrorDetails>> first(final Storage storage, final Location location,
            final Formats formats, final Location root) {
        return () -> Listing.of(storage, location, formats, root).map(listing -> listing.files().stream()
                .filter(file -> file.name().toLowerCase(Locale.ROOT).endsWith(".csv")).findFirst().orElse(null));
    }

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public Set<String> extensions() {
        return Set.of("csv");
    }

    @Override
    public synchronized Result<Scan, ErrorDetails> open(final Storage storage, final Location location,
            final Context context) {
        if (found == null) {
            final var listed = first == null ? Result.<Location, ErrorDetails>ok(null) : first.get();
            if (!(listed instanceof Ok<Location, ErrorDetails>(var file))) {
                return listed.cast();
            }
            final var detected = Sniffer.detect(storage, file == null ? location : file, options, hints,
                    Deadline::check);
            if (!(detected instanceof Ok<CSVOptions, ErrorDetails>(var value))) {
                return detected.cast();
            }
            found = value;
        }
        return Result.ok(CSVScan.builder(storage, location).options(found).build());
    }
}
