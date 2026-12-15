package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Ids;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.delta.DeltaLog.Snapshot;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * The checkpoints of a log. Two forms are read, found by
 * listing the log: the Delta-standard Parquet checkpoint, in one file or in parts
 * ({@code NN.checkpoint.PPPPPPPPPP.TTTTTTTTTT.parquet}), complete only with every part, and a JSON form
 * ({@code NN.checkpoint.json}, JSON action lines as a commit holds). The
 * {@code _last_checkpoint} pointer adds the checkpoint a short listing missed. The Parquet form is written, with the
 * pointer, as Spark and delta-rs write them. Every failure throws a {@link Malformed}.
 */
public final class Checkpoints {

    /**
     * The pointer every Delta engine reads and writes beside the newest checkpoint.
     */
    public static final String POINTER = "_last_checkpoint";
    /**
     * The Delta checkpoint schema of the actions written, a row one of them and the others null.
     */
    public static final Schema SCHEMA = new Schema(List.of(
            Field.nested("protocol", DataType.STRUCT, List.of(Field.of("minReaderVersion", DataType.INT32),
                    Field.of("minWriterVersion", DataType.INT32), texts("readerFeatures"),
                    texts("writerFeatures"))),
            Field.nested("metaData", DataType.STRUCT, List.of(Field.of("id", DataType.STRING),
                    Field.of("name", DataType.STRING), Field.of("description", DataType.STRING),
                    Field.nested("format", DataType.STRUCT, List.of(Field.of("provider", DataType.STRING),
                            strings("options"))),
                    Field.of("schemaString", DataType.STRING), texts("partitionColumns"), strings("configuration"),
                    Field.of("createdTime", DataType.INT64))),
            Field.nested("add", DataType.STRUCT, List.of(Field.of("path", DataType.STRING), strings("partitionValues"),
                    Field.of("size", DataType.INT64), Field.of("modificationTime", DataType.INT64),
                    Field.of("dataChange", DataType.BOOLEAN), Field.of("stats", DataType.STRING), vector(),
                    strings("tags"))),
            Field.nested("remove", DataType.STRUCT, List.of(Field.of("path", DataType.STRING),
                    Field.of("deletionTimestamp", DataType.INT64), Field.of("dataChange", DataType.BOOLEAN),
                    Field.of("extendedFileMetadata", DataType.BOOLEAN), strings("partitionValues"),
                    Field.of("size", DataType.INT64), vector())),
            Field.nested("txn", DataType.STRUCT, List.of(Field.of("appId", DataType.STRING),
                    Field.of("version", DataType.INT64), Field.of("lastUpdated", DataType.INT64))),
            Field.nested("domainMetadata", DataType.STRUCT, List.of(Field.of("domain", DataType.STRING),
                    Field.of("configuration", DataType.STRING), Field.of("removed", DataType.BOOLEAN)))));
    /**
     * The file actions a V2 checkpoint holds itself, and each sidecar past them.
     */
    public static final int SIDECAR = 50_000;
    private static final Pattern OWN = Pattern.compile("^(\\d{20})\\.checkpoint\\.json$");
    private static final Pattern STANDARD = Pattern.compile("^(\\d{20})\\.checkpoint(?:\\.(\\d{10})\\.(\\d{10}))?"
            + "\\.parquet$");
    /**
     * A V2 checkpoint's UUID-named top-level file, JSON or Parquet.
     */
    private static final Pattern UNIQUE = Pattern.compile("^(\\d{20})\\.checkpoint\\.[0-9a-fA-F-]{36}"
            + "\\.(?:json|parquet)$");
    /**
     * The directory of the log V2 checkpoints keep their sidecar files in.
     */
    private static final String SIDECARS = "_sidecars";
    /**
     * The actions a Parquet checkpoint row is read for, the first present taken.
     */
    private static final List<String> KEYS = List.of("add", "remove", "metaData", "protocol", "txn",
            "domainMetadata");
    /**
     * The columns of a Parquet checkpoint replay reads.
     */
    private static final List<String> COLUMNS = List.of("add", "remove", "metaData", "protocol", "txn",
            "domainMetadata", "sidecar");
    /**
     * The rows of a Parquet checkpoint read or written at once.
     */
    private static final int BATCH = 1024;
    /**
     * The most parts a pointer is followed to: 10,000 (Spark writes a part per million or so actions).
     */
    private static final long PARTS = 10_000;
    /**
     * The form of {@code delta.deletedFileRetentionDuration}: {@code interval N unit}.
     */
    private static final Pattern RETENTION = Pattern.compile("^\\s*interval\\s+(\\d+)\\s+(\\w+?)s?\\s*$",
            Pattern.CASE_INSENSITIVE);
    /**
     * Delta's default tombstone retention.
     */
    private static final Duration WEEK = Duration.ofDays(7);
    /**
     * The largest pointer read: it is a hint, so a larger one is ignored rather than read.
     */
    private static final int HINT = 1 << 20;
    /**
     * A V2 checkpoint's schema: {@link #SCHEMA}, then its {@code checkpointMetadata} and {@code sidecar} actions.
     */
    private static final Schema UNIQUE_SCHEMA = new Schema(Stream.concat(SCHEMA.fields().stream(), Stream.of(
            Field.nested("checkpointMetadata", DataType.STRUCT, List.of(Field.of("version", DataType.INT64))),
            Field.nested("sidecar", DataType.STRUCT, List.of(Field.of("path", DataType.STRING),
                    Field.of("sizeInBytes", DataType.INT64), Field.of("modificationTime", DataType.INT64)))))
            .toList());

    private Checkpoints() {
    }

    /**
     * A map of strings, as {@code partitionValues} and {@code configuration}.
     */
    private static Field strings(final String name) {
        return Field.nested(name, DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT,
                List.of(Field.of("key", DataType.STRING, false), Field.of("value", DataType.STRING)))
                .withNullable(false)));
    }

    /**
     * A list of strings, as the protocol's features.
     */
    private static Field texts(final String name) {
        return Field.nested(name, DataType.LIST, List.of(Field.of("element", DataType.STRING)));
    }

    /**
     * A deletion vector descriptor, as {@code add} and {@code remove} carry it.
     */
    private static Field vector() {
        return Field.nested("deletionVector", DataType.STRUCT, List.of(Field.of("storageType", DataType.STRING),
                Field.of("pathOrInlineDv", DataType.STRING), Field.of("offset", DataType.INT32),
                Field.of("sizeInBytes", DataType.INT32), Field.of("cardinality", DataType.INT64)));
    }

    /**
     * The name of the single-file Parquet checkpoint at {@code version}, the form written.
     *
     * @param version the version
     * @return {@code NNNNNNNNNNNNNNNNNNNN.checkpoint.parquet}
     */
    public static String name(final long version) {
        return String.format("%020d.checkpoint.parquet", version);
    }

    /**
     * Every complete checkpoint in the log of the table at {@code root}, ascending by version, found by listing the
     * log ({@link #of}), with the one {@code _last_checkpoint} names ({@link #find(Storage, Location, List)}).
     *
     * @param storage where the log is
     * @param root    the table's root, to confine the pointer to
     * @return the checkpoints
     */
    public static List<Checkpoint> find(final Storage storage, final Location root) {
        final var log = Malformed.unwrap(root.child("_delta_log"));
        final var names = new ArrayList<Location>();
        try (var entries = storage.list(log)) {
            final var iterator = entries.iterator();
            while (iterator.hasNext()) {
                final var entry = Malformed.unwrap(iterator.next());
                if (!entry.directory()) {
                    names.add(entry.location());
                }
            }
        }
        return find(storage, root, of(log, names));
    }

    /**
     * The complete checkpoints among {@code names}, the files a listing of the log found, ascending by version.
     * At one version the JSON form sorts after a Parquet one, so it is the one a fold picks.
     *
     * @param log   the {@code _delta_log} location
     * @param names the log's files
     * @return the checkpoints
     */
    public static List<Checkpoint> of(final Location log, final List<Location> names) {
        final var found = new ArrayList<Checkpoint>();
        // The parts present of each multi-part checkpoint, by version and total.
        final var parts = new HashMap<List<Long>, Set<Long>>();
        for (final var location : names) {
            final var name = location.name();
            final var own = OWN.matcher(name);
            final var standard = STANDARD.matcher(name);
            final var unique = UNIQUE.matcher(name);
            if (own.matches()) {
                found.add(new Checkpoint(number(own.group(1)), List.of(location), true));
            } else if (unique.matches()) {
                found.add(new Checkpoint(number(unique.group(1)), List.of(location), false));
            } else if (standard.matches()) {
                final var version = number(standard.group(1));
                if (standard.group(2) == null) {
                    found.add(new Checkpoint(version, List.of(location), false));
                } else {
                    parts.computeIfAbsent(List.of(version, number(standard.group(3))), key -> new HashSet<>())
                            .add(number(standard.group(2)));
                }
            }
        }
        for (final var entry : parts.entrySet()) {
            final long version = entry.getKey().getFirst();
            final long total = entry.getKey().getLast();
            var complete = total >= 1;
            for (var part = 1L; complete && part <= total; part++) {
                complete = entry.getValue().contains(part);
            }
            if (complete) {
                found.add(new Checkpoint(version, parquet(log, version, total), false));
            }
        }
        found.sort(Comparator.comparingLong(Checkpoint::version).thenComparing(Checkpoint::json));
        return List.copyOf(found);
    }

    /**
     * {@code listed}, the checkpoints a listing found ({@link #of}), with the one the {@code _last_checkpoint} pointer
     * names when the listing found none at or past its version: it names the newest even where a listing (an object
     * store's, say) has not caught up. The pointer is read once a call. It is a hint: one
     * that cannot be read, a version that is not a non-negative integer, a part count below 1 or past 10,000, or a
     * part that does not exist is ignored, before any part location is built.
     *
     * @param storage where the log is
     * @param root    the table's root, to confine the pointer to
     * @param listed  the checkpoints the listing found
     * @return the checkpoints
     */
    public static List<Checkpoint> find(final Storage storage, final Location root, final List<Checkpoint> listed) {
        final var log = Malformed.unwrap(root.child("_delta_log"));
        final var hint = hint(storage, root, log);
        if (hint.isEmpty() || listed.stream().anyMatch(checkpoint -> checkpoint.version() >= hint.get().version())) {
            return listed;
        }
        final var version = hint.get().version();
        final var count = hint.get().parts();
        if (count != null && (count < 1 || count > PARTS)) {
            return listed;
        }
        final var named = hint.get().name();
        if (named != null && !UNIQUE.matcher(named).matches()) {
            return listed;
        }
        final var files = named != null ? List.of(log.child(named).value())
                : count == null ? List.of(log.child(name(version)).value()) : parquet(log, version, count);
        for (final var file : files) {
            if (Malformed.unwrap(storage.stat(file)).isEmpty()) {
                return listed;
            }
        }
        final var found = new ArrayList<>(listed);
        found.add(new Checkpoint(version, files, false));
        return found;
    }

    /**
     * The checkpoint {@code _last_checkpoint} names, or empty when it names none this reader can use: absent,
     * unreadable, past 1 MiB, not a JSON object, or without a non-negative integer {@code version}.
     */
    private static Optional<Hint> hint(final Storage storage, final Location root, final Location log) {
        final var pointer = log.child(POINTER).value();
        try {
            // Confined to the table through any symlink, as every log file is.
            Malformed.unwrap(storage.confine(root, pointer));
            try (var input = Malformed.unwrap(storage.open(pointer))) {
                if (input.length() > HINT) {
                    return Optional.empty();
                }
                final var bytes = Malformed.unwrap(input.read(0, (int) input.length()));
                final var text = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
                if (!(JSON.parse(text.strip(), true) instanceof Ok<Object, ErrorDetails>(var value))
                        || !(value instanceof Map<?, ?> map) || !(map.get("version") instanceof Long version)
                        || version < 0) {
                    return Optional.empty();
                }
                final var unique = map.get("v2Checkpoint") instanceof Map<?, ?> v2
                        && v2.get("path") instanceof String path ? path : null;
                return Optional.of(new Hint(version, map.get("parts") instanceof Long parts ? parts : null, unique));
            }
        } catch (final Malformed | CharacterCodingException error) {
            // Absent or unreadable: a hint, never required.
            return Optional.empty();
        }
    }

    /**
     * A version or part number of a listed name; one past a {@code long} is CORRUPT.
     */
    private static long number(final String digits) {
        try {
            return Long.parseLong(digits);
        } catch (final NumberFormatException error) {
            throw Malformed.corrupt("Delta log version " + digits + " is out of range");
        }
    }

    /**
     * The parts of the {@code total}-part Parquet checkpoint at {@code version}.
     */
    private static List<Location> parquet(final Location log, final long version, final long total) {
        final var files = new ArrayList<Location>();
        for (var part = 1L; part <= total; part++) {
            files.add(log.child(String.format("%020d.checkpoint.%010d.%010d.parquet", version, part, total)).value());
        }
        return files;
    }

    /**
     * Folds {@code checkpoint} into {@code fold}. A Parquet checkpoint's {@code remove} rows are kept as tombstones,
     * never applied to the live set ({@link Replay.Fold#row}).
     *
     * @param storage    where the log is
     * @param root       the table's root, for messages and to confine the checkpoint's files to
     * @param checkpoint the checkpoint
     * @param fold       the fold to apply its actions to
     */
    public static void fold(final Storage storage, final Location root, final Checkpoint checkpoint,
            final Replay.Fold fold) {
        if (checkpoint.json()) {
            final var file = checkpoint.files().getFirst();
            // Confined to the table through any symlink, as every log file is; opened as named, for its messages.
            Malformed.unwrap(storage.confine(root, file));
            Replay.lines(storage, file, fold::line);
            return;
        }
        actions(storage, root, checkpoint, fold::row);
    }

    /**
     * Each action of a V2 checkpoint's JSON top-level file, then of the sidecar files it names, as checkpoint rows.
     */
    private static void lines(final Storage storage, final Location root, final Checkpoint checkpoint,
            final Consumer<Map<String, Object>> action) {
        final var file = checkpoint.files().getFirst();
        Malformed.unwrap(storage.confine(root, file));
        final var sidecars = new ArrayList<String>();
        Replay.lines(storage, file, line -> {
            if (!line.isBlank()) {
                final var object = Actions.object(line);
                if (object.get("sidecar") instanceof Map<?, ?> sidecar) {
                    sidecars.add(path(sidecar, checkpoint, root));
                } else if (!object.containsKey("checkpointMetadata")) {
                    @SuppressWarnings("unchecked")
                    final var value = (Map<String, Object>) object;
                    action.accept(value);
                }
            }
        });
        sidecars(storage, root, checkpoint, sidecars, action);
    }

    /**
     * The file a {@code sidecar} action names, relative to the sidecar directory; CORRUPT without one.
     */
    private static String path(final Map<?, ?> sidecar, final Checkpoint checkpoint, final Location root) {
        if (!(sidecar.get("path") instanceof String path) || path.isEmpty()) {
            throw Malformed.corrupt("Delta V2 checkpoint at version " + checkpoint.version() + " in " + root
                    + " has a sidecar without a path");
        }
        return path;
    }

    /**
     * The actions of each sidecar file {@code paths} names, in the log's sidecar directory, as checkpoint rows. A
     * sidecar missing is CORRUPT: the checkpoint's files are in it, and reading without it would lose them.
     */
    private static void sidecars(final Storage storage, final Location root, final Checkpoint checkpoint,
            final List<String> paths, final Consumer<Map<String, Object>> action) {
        if (paths.isEmpty()) {
            return;
        }
        final var directory = Malformed.unwrap(Malformed.unwrap(root.child("_delta_log")).child(SIDECARS));
        final var files = new ArrayList<Location>();
        for (final var path : paths) {
            final var file = Malformed.unwrap(directory.child(path.substring(path.lastIndexOf('/') + 1)));
            // Confined before it is stat'd, so a link out of the table is refused without its target looked at.
            Malformed.unwrap(storage.confine(root, file));
            if (Malformed.unwrap(storage.stat(file)).isEmpty()) {
                throw Malformed.corrupt("Delta V2 checkpoint at version " + checkpoint.version() + " in " + root
                        + " names the sidecar " + path + ", which is missing");
            }
            files.add(file);
        }
        rows(storage, root, new Checkpoint(checkpoint.version(), files, false), action, null);
    }

    /**
     * The actions of the Parquet {@code checkpoint}, one per row across its parts, each in the form of a decoded
     * commit line ({@code {"add": {...}}}), read a batch of rows at a time: {@code add}, {@code remove},
     * {@code metaData}, {@code protocol}, {@code txn} and {@code domainMetadata}, only those columns and
     * {@code sidecar} read, whichever of them the file has. A field that is null in its struct
     * is left out, as a commit line leaves an absent field out, so an action reads the same from either. A V2
     * checkpoint's {@code sidecar} rows name the files that hold its file actions, read after it from the log's
     * {@code _sidecars} directory; its JSON top-level file is read as lines of the same rows.
     *
     * @param storage    where the log is
     * @param root       the table's root, for messages and to confine the checkpoint's files to
     * @param checkpoint a Parquet checkpoint
     * @param action     what to do with each action
     */
    public static void actions(final Storage storage, final Location root, final Checkpoint checkpoint,
            final Consumer<Map<String, Object>> action) {
        if (checkpoint.files().getFirst().name().endsWith(".json")) {
            lines(storage, root, checkpoint, action);
            return;
        }
        final var sidecars = new ArrayList<String>();
        rows(storage, root, checkpoint, action, sidecars);
        sidecars(storage, root, checkpoint, sidecars, action);
    }

    /**
     * The rows of the Parquet files of {@code checkpoint} as actions, each {@code sidecar} row's path added to
     * {@code sidecars}; a sidecar row where {@code sidecars} is null (in a sidecar file) is CORRUPT.
     */
    private static void rows(final Storage storage, final Location root, final Checkpoint checkpoint,
            final Consumer<Map<String, Object>> action, final List<String> sidecars) {
        // Only the action columns replay reads: a checkpoint may also hold commitInfo,
        // cdc or checkpointMetadata, and one without a column of them is read without it.
        final var reader = new ParquetReader(ParquetOptions.builder().optional(true).build());
        final var scan = ScanOptions.builder().projection(COLUMNS).build();
        for (final var file : checkpoint.files()) {
            // Confined to the table through any symlink, as every log file is.
            Malformed.unwrap(storage.confine(root, file));
            try (var batches = reader.batches(storage, file, BATCH, scan)) {
                final var iterator = batches.iterator();
                while (iterator.hasNext()) {
                    final var batch = Malformed.unwrap(iterator.next());
                    for (var row = 0; row < batch.size(); row++) {
                        final var values = batch.row(row);
                        if (values.get("sidecar") instanceof Map<?, ?> sidecar) {
                            if (sidecars == null) {
                                throw Malformed.corrupt("Delta V2 checkpoint sidecar at version "
                                        + checkpoint.version() + " in " + root + " names another sidecar");
                            }
                            sidecars.add(path(sidecar, checkpoint, root));
                            continue;
                        }
                        for (final var key : KEYS) {
                            if (values.get(key) instanceof Map<?, ?> value) {
                                action.accept(Map.of(key, present(value, batch.schema().field(key).orElseThrow())));
                                break;
                            }
                        }
                    }
                }
            }
        }
    }

    /**
     * {@code value}, a struct of {@code field} as a Parquet row holds it, without its null fields, at every level of
     * a struct (a map's null values, a null partition value, are kept).
     */
    private static Map<String, Object> present(final Map<?, ?> value, final Field field) {
        final var kept = new LinkedHashMap<String, Object>();
        for (final var entry : value.entrySet()) {
            if (entry.getValue() == null) {
                continue;
            }
            final var name = String.valueOf(entry.getKey());
            final var child = field.children().stream().filter(item -> item.name().equals(name)).findFirst();
            kept.put(name, entry.getValue() instanceof Map<?, ?> map && child.isPresent()
                    && child.get().type() == DataType.STRUCT ? present(map, child.get()) : entry.getValue());
        }
        return kept;
    }

    /**
     * Writes the Delta-standard checkpoint of {@code snapshot}: one Parquet file ({@link #name}) of a row per action,
     * its protocol, its metadata, the latest {@code txn} of each application, its live {@code domainMetadata}, one
     * {@code add} per live file and the {@code remove} tombstones still within the table's retention
     * ({@code delta.deletedFileRetentionDuration}, a week by default), so a reader of the checkpoint knows a file it
     * may still find is gone; each with only the fields of {@link #SCHEMA}, as Spark and delta-rs read and write it.
     * Then points {@code _last_checkpoint} at it ({@code {"version":N,"size":rows}}). Both writes are atomic, and the
     * pointer follows the checkpoint. The rows are handed to the Parquet writer a batch at a time.
     *
     * @param storage  where the log is
     * @param log      the {@code _delta_log} location
     * @param snapshot the table at the checkpoint's version
     */
    public static void write(final Storage storage, final Location log, final Snapshot snapshot) {
        write(storage, log, snapshot, SIDECAR);
    }

    /**
     * As {@link #write(Storage, Location, Snapshot)}, a V2 checkpoint's file actions in sidecars past {@code limit}
     * (tests write sidecars without 50,000 files).
     *
     * @param storage  where the log is
     * @param log      the {@code _delta_log} location
     * @param snapshot the table at the checkpoint's version
     * @param limit    the most file actions a V2 checkpoint holds itself, and each sidecar holds
     */
    public static void write(final Storage storage, final Location log, final Snapshot snapshot, final int limit) {
        if ("v2".equals(snapshot.metadata().configuration().get("delta.checkpointPolicy"))) {
            unique(storage, log, snapshot, limit);
            return;
        }
        final var retained = System.currentTimeMillis() - retention(snapshot.metadata().configuration()).toMillis();
        final Stream<Map<String, Object>> actions = Stream.of(
                snapshot.protocol().stream().map(Actions::json),
                Stream.of(Actions.json(snapshot.metadata())),
                snapshot.transactions().values().stream().map(Actions::json),
                snapshot.domains().values().stream().map(domain -> Map.<String, Object>of("domainMetadata", domain)),
                snapshot.files().stream().map(Actions::json),
                snapshot.tombstones().stream().filter(tombstone -> (tombstone.deleted() == null ? 0
                        : tombstone.deleted()) >= retained).map(Actions::json))
                .flatMap(stream -> stream);
        final var rows = actions.map(action -> fit(action, SCHEMA.fields())).iterator();
        final var count = new long[1];
        final var batches = Stream.generate(() -> {
            final var batch = new ArrayList<Map<String, Object>>(BATCH);
            while (batch.size() < BATCH && rows.hasNext()) {
                batch.add(rows.next());
            }
            count[0] += batch.size();
            return batch.isEmpty() ? null : Table.rows("checkpoint", batch, SCHEMA);
        }).takeWhile(Objects::nonNull);
        Malformed.unwrap(new ParquetWriter(ParquetOptions.defaults()).write(storage,
                log.child(name(snapshot.version())).value(), batches));
        final var pointer = new LinkedHashMap<String, Object>();
        pointer.put("version", snapshot.version());
        pointer.put("size", count[0]);
        pointer(storage, log, pointer);
    }

    /**
     * Writes the V2 checkpoint of {@code snapshot}, a table whose {@code delta.checkpointPolicy} is {@code v2}:
     * a UUID-named Parquet file ({@code NN.checkpoint.<uuid>.parquet}) of the rows
     * {@link #write} gives a classic one and a {@code checkpointMetadata} row; past {@code limit} file actions
     * ({@code add} and retained {@code remove}), those go in sidecar files of up to {@code limit} each in
     * {@code _delta_log/_sidecars}, written first and named by {@code sidecar} rows. Then {@code _last_checkpoint}
     * names it ({@code v2Checkpoint.path}).
     */
    private static void unique(final Storage storage, final Location log, final Snapshot snapshot, final int limit) {
        final var retained = System.currentTimeMillis() - retention(snapshot.metadata().configuration()).toMillis();
        final var others = Stream.of(snapshot.protocol().stream().map(Actions::json),
                Stream.of(Actions.json(snapshot.metadata())),
                snapshot.transactions().values().stream().map(Actions::json),
                snapshot.domains().values().stream().map(domain -> Map.<String, Object>of("domainMetadata", domain)))
                .flatMap(stream -> stream).toList();
        final var files = Stream.concat(snapshot.files().stream().map(Actions::json), snapshot.tombstones().stream()
                .filter(tombstone -> (tombstone.deleted() == null ? 0 : tombstone.deleted()) >= retained)
                .map(Actions::json)).toList();
        final var rows = new ArrayList<Map<String, Object>>(others);
        rows.add(Map.of("checkpointMetadata", Map.of("version", snapshot.version())));
        if (files.size() <= limit) {
            rows.addAll(files);
        } else {
            final var directory = Malformed.unwrap(log.child(SIDECARS));
            for (var from = 0; from < files.size(); from += limit) {
                final var name = Ids.uuid() + ".parquet";
                final var file = Malformed.unwrap(directory.child(name));
                parquet(storage, file, files.subList(from, Math.min(files.size(), from + limit)), SCHEMA);
                final var entry = Malformed.unwrap(storage.stat(file)).orElseThrow(() -> Malformed.corrupt(
                        "Delta sidecar " + file + " is missing after it was written"));
                final var sidecar = new LinkedHashMap<String, Object>();
                sidecar.put("path", name);
                sidecar.put("sizeInBytes", entry.size());
                sidecar.put("modificationTime", entry.modified() == null ? System.currentTimeMillis()
                        : entry.modified().toEpochMilli());
                rows.add(Map.of("sidecar", sidecar));
            }
        }
        final var name = String.format("%020d.checkpoint.%s.parquet", snapshot.version(), Ids.uuid());
        parquet(storage, Malformed.unwrap(log.child(name)), rows, UNIQUE_SCHEMA);
        final var pointer = new LinkedHashMap<String, Object>();
        pointer.put("version", snapshot.version());
        pointer.put("size", (long) rows.size());
        pointer.put("v2Checkpoint", Map.of("path", name));
        pointer(storage, log, pointer);
    }

    /**
     * Writes the {@code _last_checkpoint} file of the log at {@code log}; an output left uncommitted, by a failure or
     * an exception, is aborted on close. The pointer only moves forward: one that names this version or a later one
     * is left, and one that cannot be read ({@link #hint}) is overwritten. A writer racing this one can still move
     * it back on storage with no conditional overwrite; a reader follows it only as a hint, so never depends on it.
     */
    private static void pointer(final Storage storage, final Location log, final Map<String, Object> pointer) {
        final var current = hint(storage, log.parent(), log);
        if (current.isPresent() && current.get().version() >= (long) pointer.get("version")) {
            return;
        }
        try (Output output = Malformed.unwrap(storage.create(log.child(POINTER).value()))) {
            Malformed.unwrap(output.write((JSON.write(pointer) + "\n").getBytes(StandardCharsets.UTF_8)));
            Malformed.unwrap(output.commit());
        }
    }

    /**
     * Writes {@code actions} to the Parquet file {@code file} under {@code schema}, a batch at a time.
     */
    private static void parquet(final Storage storage, final Location file, final List<Map<String, Object>> actions,
            final Schema schema) {
        final var rows = actions.stream().map(action -> fit(action, schema.fields())).iterator();
        final var batches = Stream.generate(() -> {
            final var batch = new ArrayList<Map<String, Object>>(BATCH);
            while (batch.size() < BATCH && rows.hasNext()) {
                batch.add(rows.next());
            }
            return batch.isEmpty() ? null : Table.rows("checkpoint", batch, schema);
        }).takeWhile(Objects::nonNull);
        Malformed.unwrap(new ParquetWriter(ParquetOptions.defaults()).write(storage, file, batches));
    }

    /**
     * The table's tombstone retention, {@code delta.deletedFileRetentionDuration} ({@code interval N unit}).
     * A week when it is not set or not read, a count past what a {@code long} of milliseconds
     * holds included.
     */
    private static Duration retention(final Map<String, String> configuration) {
        final var interval = interval(configuration.get("delta.deletedFileRetentionDuration"));
        return interval == null ? WEEK : interval;
    }

    /**
     * The duration {@code text} writes as a Delta retention property does, {@code interval N unit}, the unit a
     * week, day, hour, minute or second (or their plurals).
     *
     * @param text the property's value, or null
     * @return the duration, or null for a value not of the form, of another unit, or past what a {@code long} of
     * milliseconds holds
     */
    public static Duration interval(final String text) {
        final var match = text == null ? null : RETENTION.matcher(text);
        if (match == null || !match.matches()) {
            return null;
        }
        try {
            final var count = Long.parseLong(match.group(1));
            return switch (match.group(2).toLowerCase(Locale.ROOT)) {
                case "week" -> Duration.ofMillis(Math.multiplyExact(count, WEEK.toMillis()));
                case "day" -> Duration.ofMillis(Math.multiplyExact(count, 86_400_000L));
                case "hour" -> Duration.ofMillis(Math.multiplyExact(count, 3_600_000L));
                case "minute" -> Duration.ofMillis(Math.multiplyExact(count, 60_000L));
                case "second" -> Duration.ofMillis(Math.multiplyExact(count, 1_000L));
                default -> null;
            };
        } catch (final NumberFormatException | ArithmeticException error) {
            return null;
        }
    }

    /**
     * {@code value} with only the fields {@code fields} has, at every level of a struct, so a field the checkpoint
     * does not hold cannot fail the write.
     */
    private static Map<String, Object> fit(final Map<?, ?> value, final List<Field> fields) {
        final var fitted = new LinkedHashMap<String, Object>();
        for (final var field : fields) {
            if (value.containsKey(field.name())) {
                final var item = value.get(field.name());
                fitted.put(field.name(), item instanceof Map<?, ?> map && field.type() == DataType.STRUCT
                        ? fit(map, field.children()) : item);
            }
        }
        return fitted;
    }

    /**
     * A complete checkpoint.
     *
     * @param version the version it holds the table at
     * @param files   its files: one for the JSON form and a single-file Parquet one, else one per part, in order
     * @param json    whether it is the library's earlier JSON form
     */
    public record Checkpoint(long version, List<Location> files, boolean json) {

        /**
         * Copies the files.
         *
         * @param version the version
         * @param files   the files
         * @param json    whether it is the JSON form
         */
        public Checkpoint {
            files = List.copyOf(files);
        }
    }

    /**
     * What {@code _last_checkpoint} names: a version, and a part count or null for a single file, or the name of a V2
     * checkpoint's top-level file.
     */
    private record Hint(long version, Long parts, String name) {
    }
}
