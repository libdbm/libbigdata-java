package com.libdbm.bigdata.scan;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

/**
 * One file or table format, as the {@link Formats} registry knows it. A file format names its extensions; a table
 * format (Delta, Iceberg) recognizes its own directories with {@link #holds}. Each format module provides one through
 * {@code module-info.java} ({@code provides com.libdbm.bigdata.scan.Format with ...}).
 */
public interface Format {

    /**
     * The format's name.
     *
     * @return a unique lower-case name, such as {@code parquet} or {@code delta}
     */
    String name();

    /**
     * The file extensions this format reads.
     *
     * @return lower-case extensions without the dot; empty for a table format
     */
    Set<String> extensions();

    /**
     * Whether {@code location} is a table of this format: a Delta table holds a {@code _delta_log}, an Iceberg table
     * a {@code metadata/} directory holding a metadata file. Asked only of a directory, or of a location that is not
     * an object.
     *
     * @param storage  where the location is
     * @param location the candidate table root
     * @return whether this format holds it (false by default), or the failure to look
     */
    default Result<Boolean, ErrorDetails> holds(final Storage storage, final Location location) {
        return Result.ok(false);
    }

    /**
     * Where a listed object lies inside a table of this format, from its names alone: how many of its leading
     * {@code names} form the table's root. A listing holds objects only, so a table shows as an object under its
     * {@code _delta_log} (Delta) or a metadata file under its {@code metadata} (Iceberg). Asked of every object a
     * dataset lists, so it reads no storage.
     *
     * @param names the object's names below a directory, in order, its own name last
     * @return how many leading names are the table's root (0 for the directory itself), or empty for an object this
     * format places in no table (the default)
     */
    default OptionalInt depth(final List<String> names) {
        return OptionalInt.empty();
    }

    /**
     * The name of the child that a directory holding a table of this format shows in a listing of its own level:
     * Delta's {@code _delta_log}, Iceberg's {@code metadata}. A directory whose level listing shows no format's marker
     * is not asked {@link #holds}, which reads storage, so a glob's level walk does not probe every matched
     * directory. {@link #depth} cannot serve, since it places an object by its names, and a level listing
     * shows a marker as a directory, not the objects below it.
     *
     * @return the marker's name, or empty for a format whose tables have none (the default)
     */
    default Optional<String> marker() {
        return Optional.empty();
    }

    /**
     * A scan of the file or table at {@code location}.
     *
     * @param storage  where the location is
     * @param location the file or table root
     * @param context  what the caller passed for particular formats, such as an Iceberg catalog
     * @return the scan, or the failure to open it
     */
    Result<Scan, ErrorDetails> open(Storage storage, Location location, Context context);

    /**
     * The row-level writes of the table at {@code location}, for a format that can write them.
     *
     * @param storage  where the location is
     * @param location the table root
     * @param context  what the caller passed for particular formats, such as an Iceberg backend
     * @return the mutations, or empty for a format that cannot write rows (the default)
     */
    default Optional<Mutations> mutations(final Storage storage, final Location location, final Context context) {
        return Optional.empty();
    }
}
