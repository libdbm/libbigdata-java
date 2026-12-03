package com.libdbm.bigdata.format;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.avro.AvroCodec;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.avro.AvroReader;
import com.libdbm.bigdata.format.avro.AvroWriter;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONReader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The tables every Avro and JSON input reads, recorded so a change to how they are decoded is seen:
 * every Avro and JSON fixture under {@code src/test/resources} but the SQL parser's corpora, and
 * generated inputs, each read whole and in batches of 1, 2 and 1000. Each table is compared, column by column (name,
 * type, nullability, field, class and values), with the resource {@code decoded.tsv}; a read that fails is compared by
 * its kind and message. The resource is written by this test when it is absent: delete it to record it again.
 */
class DecodedTablesTests {

    private static final Logger LOGGER = LoggerFactory.getLogger(DecodedTablesTests.class);

    private static final Path RESOURCES = Path.of("src/test/resources");

    /**
     * The resources of the library's package, which the inputs are named under.
     */
    private static final Path PACKAGE = RESOURCES.resolve("com/libdbm/bigdata");

    private static final Path RECORDED = PACKAGE.resolve("format/decoded.tsv");

    private static final List<Integer> SIZES = List.of(1, 2, 1000);

    private static final ScanOptions WHOLE = ScanOptions.builder().maxRows(null).maxBytes(null).build();

    private static final JSONOptions DEFAULTS = JSONOptions.defaults();

    /**
     * The longest values text recorded as it is.
     */
    private static final int LONG = 2000;
    private static final String TYPES = """
            {"type":"record","name":"r","fields":[
              {"name":"b","type":"boolean"},
              {"name":"i","type":"int"},
              {"name":"l","type":"long"},
              {"name":"f","type":"float"},
              {"name":"d","type":"double"},
              {"name":"by","type":"bytes"},
              {"name":"fx","type":{"type":"fixed","name":"four","size":4}},
              {"name":"s","type":"string"},
              {"name":"e","type":{"type":"enum","name":"colour","symbols":["RED","GREEN","BLUE"]}},
              {"name":"u","type":{"type":"string","logicalType":"uuid"}},
              {"name":"dt","type":{"type":"int","logicalType":"date"}},
              {"name":"tsm","type":{"type":"long","logicalType":"timestamp-millis"}},
              {"name":"tsu","type":{"type":"long","logicalType":"timestamp-micros"}},
              {"name":"ltm","type":{"type":"long","logicalType":"local-timestamp-millis"}},
              {"name":"ltu","type":{"type":"long","logicalType":"local-timestamp-micros"}},
              {"name":"tm","type":{"type":"int","logicalType":"time-millis"}},
              {"name":"tu","type":{"type":"long","logicalType":"time-micros"}},
              {"name":"dec","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}},
              {"name":"decf","type":{"type":"fixed","name":"wide","size":9,"logicalType":"decimal",
                "precision":20,"scale":4}},
              {"name":"arr","type":{"type":"array","items":"int"}},
              {"name":"m","type":{"type":"map","values":"float"}},
              {"name":"rec","type":{"type":"record","name":"inner","fields":[
                {"name":"x","type":"int"},{"name":"y","type":["null","string"]}]}},
              {"name":"again","type":"inner"},
              {"name":"n","type":"null"},
              {"name":"ni","type":["null","int"]},
              {"name":"in","type":["int","null"]},
              {"name":"one","type":["long"]},
              {"name":"nn","type":["null"]},
              {"name":"nd","type":["null",{"type":"bytes","logicalType":"decimal","precision":5,"scale":1}]},
              {"name":"na","type":["null",{"type":"array","items":["null","int"]}]},
              {"name":"ne","type":["null","colour"]},
              {"name":"nrec","type":["null","inner"]},
              {"name":"nm","type":["null",{"type":"map","values":["null","long"]}]},
              {"name":"recs","type":{"type":"array","items":{"type":"record","name":"item","fields":[
                {"name":"k","type":"string"},{"name":"v","type":["null","double"]}]}}},
              {"name":"mrec","type":{"type":"map","values":"inner"}},
              {"name":"outer","type":{"type":"record","name":"outer","fields":[
                {"name":"deep","type":{"type":"record","name":"deep","fields":[
                  {"name":"z","type":{"type":"array","items":"long"}},
                  {"name":"w","type":["null","item"]}]}}]}},
              {"name":"nts","type":["null",{"type":"long","logicalType":"timestamp-micros"}]},
              {"name":"ndt","type":["null",{"type":"int","logicalType":"date"}]},
              {"name":"ntm","type":["null",{"type":"long","logicalType":"time-micros"}]},
              {"name":"nb","type":["null","bytes"]},
              {"name":"nf","type":["null","float"]},
              {"name":"nbo","type":["null","boolean"]},
              {"name":"ns","type":["null","string"]},
              {"name":"nl","type":["null","long"]},
              {"name":"ndo","type":["null","double"]}
            ]}""";
    private static final Instant DAY = Instant.parse("2024-03-01T00:00:00Z");
    private static final Instant MOMENT = Instant.parse("2024-03-01T12:34:56.789Z");
    private static final Instant MICROS = Instant.parse("2024-03-01T12:34:56.789012Z");
    private static final String UNION = """
            {"type":"record","name":"r","fields":[
              {"name":"a","type":"long"},
              {"name":"u","type":["int","string"]},
              {"name":"z","type":{"type":"array","items":{"type":"map","values":"string"}}},
              {"name":"c","type":["null","string"]}
            ]}""";

    private static void record(final Map<String, List<String>> actual) {
        final var lines = actual.values().stream().flatMap(List::stream).toList();
        try {
            Files.write(RECORDED, lines, StandardCharsets.UTF_8);
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
        LOGGER.info("recorded {} lines in {}", lines.size(), RECORDED);
    }

    // The recorded lines by their input and read, the first two fields of each.
    private static Map<String, List<String>> recorded() {
        final var out = new LinkedHashMap<String, List<String>>();
        try {
            for (final var line : Files.readAllLines(RECORDED, StandardCharsets.UTF_8)) {
                final var parts = line.split("\t", 3);
                out.computeIfAbsent(parts[0] + "\t" + parts[1], key -> new ArrayList<>()).add(line);
            }
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
        return out;
    }

    // Each read of input: whole, with the default caps for JSON (its batched path), and in batches.
    private static void reads(final Input input, final Map<String, List<String>> out) {
        final var scan = ScanOptions.builder().maxRows(null).maxBytes(null).projection(input.projection()).build();
        if (input.json() == null) {
            final var reader = new AvroReader(AvroOptions.defaults());
            lines(input.name(), "whole", Stream.of(reader.read(input.storage(), input.location(), scan)), out);
            for (final var size : SIZES) {
                try (var batches = reader.batches(input.storage(), input.location(), size, scan)) {
                    lines(input.name(), "batches " + size, batches, out);
                }
            }
            return;
        }
        final var reader = new JSONReader(input.json());
        lines(input.name(), "whole", Stream.of(reader.read(input.storage(), input.location(), scan)), out);
        final var capped = ScanOptions.builder().projection(input.projection()).build();
        lines(input.name(), "capped", Stream.of(reader.read(input.storage(), input.location(), capped)), out);
        for (final var size : SIZES) {
            try (var batches = reader.batches(input.storage(), input.location(), size, scan, input.schema())) {
                lines(input.name(), "batches " + size, batches, out);
            }
        }
    }

    // The lines of each table of a read, the read ending at its first failure.
    private static void lines(final String input, final String read, final Stream<Result<Table, ErrorDetails>> tables,
            final Map<String, List<String>> out) {
        final var prefix = input + "\t" + read + "\t";
        final var lines = out.computeIfAbsent(input + "\t" + read, key -> new ArrayList<>());
        var batch = 0;
        for (final var iterator = tables.iterator(); iterator.hasNext(); batch++) {
            final var result = iterator.next();
            if (result instanceof Err<Table, ErrorDetails>(var error)) {
                lines.add(prefix + batch + "\terr\t" + error.kind() + "\t" + escape(error.message()));
                return;
            }
            final var table = result.value();
            lines.add(prefix + batch + "\ttable\t" + table.name() + "\t" + table.size());
            final var fields = table.schema().fields();
            for (var index = 0; index < fields.size(); index++) {
                final var field = fields.get(index);
                final var column = table.column(index);
                final var values = new ArrayList<String>(column.size());
                for (var row = 0; row < column.size(); row++) {
                    values.add(text(column.value(row)));
                }
                lines.add(prefix + batch + "\tcolumn\t" + index + "\t" + escape(field.name()) + "\t" + field.type()
                        + "\t" + field.nullable() + "\t" + column.getClass().getSimpleName() + "\t" + shape(field)
                        + "\t" + digest("[" + String.join(", ", values) + "]"));
            }
        }
        lines.add(prefix + batch + "\tend");
    }

    // A field beyond its name, type and nullability (its children, precision, scale, metadata), or "-" for none.
    private static String shape(final Field field) {
        return field.equals(Field.of(field.name(), field.type(), field.nullable())) ? "-"
                : escape(JSON.write(field.json()));
    }

    // Values past LONG characters as their length and SHA-256, so a large file keeps the resource small.
    private static String digest(final String values) {
        if (values.length() <= LONG) {
            return values;
        }
        try {
            final var hash = MessageDigest.getInstance("SHA-256").digest(values.getBytes(StandardCharsets.UTF_8));
            return "sha256 " + HexFormat.of().formatHex(hash) + " of " + values.length();
        } catch (final NoSuchAlgorithmException error) {
            throw new IllegalStateException(error);
        }
    }

    // A value in a stable text form: a string quoted, a Long and a Boolean as written, any other leaf with its class.
    private static String text(final Object value) {
        return switch (value) {
            case null -> "null";
            case String string -> "\"" + escape(string) + "\"";
            case Long number -> number.toString();
            case Boolean flag -> flag.toString();
            case byte[] bytes -> "bytes(" + HexFormat.of().formatHex(bytes) + ")";
            case List<?> list -> "[" + String.join(", ", list.stream().map(DecodedTablesTests::text).toList()) + "]";
            case Map<?, ?> map -> {
                final var entries = new ArrayList<String>();
                map.forEach((key, item) -> entries.add(text(key) + ": " + text(item)));
                yield "{" + String.join(", ", entries) + "}";
            }
            default -> value.getClass().getSimpleName() + "(" + escape(value.toString()) + ")";
        };
    }

    // Text with a backslash, a quote and every character outside printable ASCII escaped, so a line holds no tab.
    private static String escape(final String text) {
        final var out = new StringBuilder(text.length());
        for (var index = 0; index < text.length(); index++) {
            final var c = text.charAt(index);
            if (c == '\\' || c == '"') {
                out.append('\\').append(c);
            } else if (c < 0x20 || c > 0x7E) {
                out.append(String.format("\\u%04x", (int) c));
            } else {
                out.append(c);
            }
        }
        return out.toString();
    }

    private static List<Input> inputs() {
        final var out = new ArrayList<Input>();
        fixtures(out);
        avro(out);
        json(out);
        return out;
    }

    // Every Avro and JSON fixture, the SQL parser's corpora and the S3 test stores' configuration aside, by its path
    // under the package's resources.
    private static void fixtures(final List<Input> out) {
        final List<Path> files;
        try (var walk = Files.walk(RESOURCES)) {
            files = walk.filter(Files::isRegularFile).filter(path -> {
                final var name = path.getFileName().toString();
                return name.endsWith(".avro") || name.endsWith(".json") || name.endsWith(".jsonl");
            }).filter(path -> !path.toString().contains("/sql/parser/"))
                    .filter(path -> !path.toString().contains("/storage/s3/")).sorted().toList();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
        final var storage = new LocalStorage();
        for (final var file : files) {
            final var name = PACKAGE.relativize(file).toString();
            final var location = Location.file(file.toAbsolutePath().toString());
            out.add(new Input(name, storage, location, null, name.endsWith(".avro") ? null : DEFAULTS, null));
        }
    }

    // The record index of the generated Avro file, its values varying with the index and null on odd ones.
    private static Map<String, Object> typed(final int index) {
        final var odd = index % 2 == 1;
        final var out = new LinkedHashMap<String, Object>();
        out.put("b", odd);
        out.put("i", index * 7 - 10);
        out.put("l", (1L << 40) + index);
        out.put("f", 1.5f * index);
        out.put("d", -2.25 * index);
        out.put("by", new byte[]{(byte) index, 2});
        out.put("fx", new byte[]{9, 8, 7, (byte) index});
        out.put("s", "text " + index + (index == 2 ? " café 😀" : ""));
        out.put("e", List.of("RED", "GREEN", "BLUE").get(index % 3));
        out.put("u", "00000000-0000-0000-0000-00000000000" + index);
        out.put("dt", DAY.plus(Duration.ofDays(index * 400L - 800)));
        out.put("tsm", MOMENT.plusMillis(index));
        out.put("tsu", MICROS.plusNanos(index * 1000L));
        out.put("ltm", MOMENT.minusSeconds(index));
        out.put("ltu", MICROS.minusSeconds(index * 86_400L));
        out.put("tm", Duration.ofMillis(45_296_789 + index));
        out.put("tu", Duration.ofNanos(45_296_789_012_000L + index * 1000L));
        out.put("dec", new Decimal(BigInteger.valueOf(-12_345 + index), 2));
        out.put("decf", new Decimal(new BigInteger("1234567890123456789" + index), 4));
        out.put("arr", List.of(1, 2, 3).subList(0, index % 4 == 3 ? 0 : 1 + index % 3));
        final var floats = new LinkedHashMap<String, Object>();
        for (var key = 0; key < index % 3; key++) {
            floats.put("k" + key, 0.5f + key);
        }
        out.put("m", floats);
        out.put("rec", inner(index, odd));
        out.put("again", inner(index + 1, !odd));
        out.put("n", null);
        out.put("ni", odd ? null : index);
        out.put("in", odd ? index : null);
        out.put("one", 8L * index);
        out.put("nn", null);
        out.put("nd", odd ? null : new Decimal(BigInteger.valueOf(123L * index), 1));
        final var items = new ArrayList<Integer>();
        items.add(index);
        items.add(null);
        out.put("na", odd ? null : items);
        out.put("ne", odd ? null : "BLUE");
        out.put("nrec", odd ? inner(index, false) : null);
        final var longs = new LinkedHashMap<String, Object>();
        longs.put("a", (long) index);
        longs.put("b", null);
        out.put("nm", index == 0 ? null : longs);
        out.put("recs", index == 4 ? List.of() : List.of(item(index, false), item(index + 1, true)));
        out.put("mrec", Map.of("only", inner(index * 2, odd)));
        out.put("outer", Map.of("deep", deep(index)));
        out.put("nts", odd ? null : MICROS.plusSeconds(index));
        out.put("ndt", odd ? DAY : null);
        out.put("ntm", odd ? null : Duration.ofSeconds(index));
        out.put("nb", odd ? new byte[0] : null);
        out.put("nf", odd ? null : -0.25f * index);
        out.put("nbo", odd ? Boolean.FALSE : null);
        out.put("ns", odd ? null : "");
        out.put("nl", odd ? Long.MIN_VALUE : Long.MAX_VALUE);
        out.put("ndo", odd ? null : Double.NaN);
        return out;
    }

    private static Map<String, Object> inner(final int x, final boolean nulled) {
        final var out = new LinkedHashMap<String, Object>();
        out.put("x", x);
        out.put("y", nulled ? null : "why " + x);
        return out;
    }

    private static Map<String, Object> item(final int index, final boolean nulled) {
        final var out = new LinkedHashMap<String, Object>();
        out.put("k", "k" + index);
        out.put("v", nulled ? null : index + 0.5);
        return out;
    }

    private static Map<String, Object> deep(final int index) {
        final var out = new LinkedHashMap<String, Object>();
        out.put("z", List.of((long) index, -1L));
        out.put("w", index % 2 == 0 ? item(index, index == 2) : null);
        return out;
    }

    private static void avro(final List<Input> out) {
        final var storage = new MemoryStorage();
        final var records = new ArrayList<Map<String, Object>>();
        for (var index = 0; index < 5; index++) {
            records.add(typed(index));
        }
        for (final var codec : AvroCodec.values()) {
            final var name = "types-" + codec.label() + ".avro";
            final var options = AvroOptions.builder().codec(codec).rows(2).build();
            out.add(new Input(name, storage, avro(storage, name, options, TYPES, records), null, null, null));
        }
        final var types = out.getLast().location();
        out.add(new Input("types.avro projected", storage, types,
                List.of("ns", "arr", "i", "na", "rec", "m", "outer", "ne"), null, null));
        out.add(new Input("types.avro one column", storage, types, List.of("mrec"), null, null));
        out.add(new Input("types.avro no columns", storage, types, List.of(), null, null));
        out.add(new Input("empty.avro", storage, avro(storage, "empty.avro", AvroOptions.defaults(), TYPES,
                List.of()), null, null, null));
        final var unions = new ArrayList<Map<String, Object>>();
        for (var index = 0; index < 4; index++) {
            final var record = new LinkedHashMap<String, Object>();
            record.put("a", (long) index);
            record.put("u", index % 2 == 0 ? (Object) index : "s" + index);
            record.put("z", List.of(Map.of("k", "v" + index)));
            record.put("c", index == 1 ? null : "c" + index);
            unions.add(record);
        }
        final var union = avro(storage, "union.avro", AvroOptions.builder().rows(3).build(), UNION, unions);
        out.add(new Input("union.avro", storage, union, null, null, null));
        out.add(new Input("union.avro projected", storage, union, List.of("c", "a", "z"), null, null));
        out.add(new Input("union.avro unknown column", storage, union, List.of("a", "nope"), null, null));
    }

    private static Location avro(final Storage storage, final String name, final AvroOptions options,
            final String schema, final List<? extends Map<String, ?>> records) {
        final var location = ok(Location.parse("mem://decoded/" + name));
        ok(new AvroWriter(options).write(storage, location, schema, records));
        return location;
    }

    private static void json(final List<Input> out) {
        final var storage = new MemoryStorage();
        final var sampled = DEFAULTS.toBuilder().sample(2).build();
        final var orders = """
                {"a":1,"b":"x","c":1.5}
                {"c":2.5,"a":2,"b":"y"}
                {"b":"z"}
                {"a":4,"c":null}
                {"c":3,"b":null,"a":5}
                """;
        json(out, storage, "orders.jsonl", orders, DEFAULTS, null, null);
        json(out, storage, "orders.jsonl projected", orders, DEFAULTS, List.of("c", "a"), null);
        json(out, storage, "orders.jsonl sampled", orders, sampled, null, null);
        final var late = """
                {"id":1,"name":"a"}
                {"id":2,"name":"b"}
                {"id":3,"name":"c"}
                {"id":4,"name":"d","extra":true}
                {"id":5,"name":"e"}
                """;
        json(out, storage, "late.jsonl", late, DEFAULTS, null, null);
        json(out, storage, "late.jsonl sampled", late, sampled, null, null);
        json(out, storage, "late.jsonl sampled projected", late, sampled, List.of("name", "id"), null);
        final var pinned = new Schema(List.of(Field.of("id", DataType.INT64, true),
                Field.of("name", DataType.STRING, true)));
        json(out, storage, "late.jsonl sampled pinned", late, sampled, null, pinned);
        json(out, storage, "late.jsonl sampled pinned projected", late, sampled, List.of("name"), pinned);
        final var nested = """
                {"id":1,"user":{"name":"a","address":{"city":"x","zip":"1"}},"tags":["p","q"],"n":{"o":{"p":{"q":1}}}}
                {"id":2,"user":{"name":"b","address":{"city":"y"}},"tags":[],"n":{"o":{"p":{"q":2,"r":"s"}}}}
                {"id":3,"user":{"name":"c","age":30},"n":{"o":null}}
                {"id":4,"user":null,"tags":["r"],"n":{"o":{"p":null}}}
                """;
        json(out, storage, "nested.jsonl", nested, DEFAULTS, null, null);
        json(out, storage, "nested.jsonl flattened", nested, DEFAULTS.toBuilder().flatten(true).build(), null, null);
        json(out, storage, "nested.jsonl flattened shallow", nested,
                DEFAULTS.toBuilder().flatten(true).depth(1).separator("_").build(), null, null);
        json(out, storage, "nested.jsonl flattened projected", nested, DEFAULTS.toBuilder().flatten(true).build(),
                List.of("user.address.city", "id"), null);
        json(out, storage, "collision.jsonl flattened", """
                {"a.b":1,"a":{"b":2}}
                """, DEFAULTS.toBuilder().flatten(true).build(), null, null);
        final var shapes = """
                {"id":1,"s":{"x":1,"y":"a"},"m":{"k1":1},"arr":[1,2,3],"objs":[{"p":1},{"p":2,"q":"z"}],"mixed":1}
                {"id":2,"s":{"x":2,"y":"b"},"m":{"k2":2,"k3":3},"arr":[],"objs":[],"mixed":"text"}
                {"id":3,"s":{"x":3},"m":{},"arr":null,"objs":[{"q":"w"}],"mixed":[1,{"a":2}]}
                {"id":4,"s":null,"m":{"k4":4},"arr":[4.5,5],"mixed":true,"deep":[[1,2],[3]]}
                """;
        json(out, storage, "shapes.jsonl", shapes, DEFAULTS, null, null);
        json(out, storage, "shapes.jsonl projected", shapes, DEFAULTS, List.of("objs", "id", "deep"), null);
        json(out, storage, "shapes.jsonl unknown column", shapes, DEFAULTS, List.of("id", "nope"), null);
        json(out, storage, "shapes.jsonl not inferred", shapes, DEFAULTS.toBuilder().infer(false).build(), null, null);
        json(out, storage, "temporal.jsonl", """
                {"d":"2024-01-02","ts":"2024-01-02T03:04:05Z","tsl":"2024-01-02 03:04:05.123456","t":"12:34:56","s":"x"}
                {"d":"2024-02-29","ts":"2024-03-01T00:00:00.5+02:00","tsl":"2024-01-02 03:04:05","t":"00:00:01","s":"1"}
                {"d":null,"ts":null,"tsl":null,"t":null,"s":"2024-01-01"}
                {"d":"2024-12-31","ts":"1969-12-31T23:59:59.999999Z","tsl":"0001-01-01 00:00:00","t":"23:59:59.5"}
                """, DEFAULTS, null, null);
        json(out, storage, "moments.jsonl sampled", """
                {"d":"2024-01-02","ts":"2024-01-02T03:04:05Z"}
                {"d":"2024-01-03","ts":"2024-01-02T03:04:06Z"}
                {"d":"2024-01-04","ts":"2024-01-02T03:04:07Z"}
                {"d":"not a date","ts":"2024-01-02T03:04:08Z"}
                """, sampled, null, null);
        final var conform = """
                {"a":1,"b":"x","z":0}
                {"b":"y"}
                {"a":3,"b":"w","d":"2024-01-02"}
                """;
        final var typed = new Schema(List.of(Field.of("a", DataType.INT64, true), Field.of("b", DataType.STRING, true),
                Field.of("d", DataType.DATE, true)));
        json(out, storage, "conform.jsonl pinned", conform, DEFAULTS, null, typed);
        json(out, storage, "conform.jsonl pinned projected", conform, DEFAULTS, List.of("d", "a"), typed);
        json(out, storage, "coerce.jsonl pinned", """
                {"a":"3","b":4}
                {"a":2.5,"b":true}
                """, DEFAULTS, null, typed);
        final var lenient = """
                {"a":1,"b":"x"}
                {"a":2,"b":"y","c":
                {"a":3,"b":"z"}
                [1,2]
                {"a":4,"b":"w","c":true
                {"a":5,"b":"v"}
                """;
        json(out, storage, "malformed.jsonl lenient", lenient, DEFAULTS.toBuilder().strict(false).build(), null, null);
        json(out, storage, "malformed.jsonl lenient sampled", lenient,
                DEFAULTS.toBuilder().strict(false).sample(1).build(), null, null);
        json(out, storage, "malformed.jsonl strict", lenient, DEFAULTS, null, null);
        final var types = """
                {"n":1,"f":1.5}
                {"n":2,"f":2}
                {"n":3,"f":3.5}
                {"n":4,"f":"four"}
                {"n":"five","f":5}
                """;
        json(out, storage, "types.jsonl", types, DEFAULTS, null, null);
        json(out, storage, "types.jsonl sampled", types, sampled, null, null);
        json(out, storage, "types.jsonl sampled projected", types, sampled, List.of("n"), null);
        json(out, storage, "array.json", """
                [{"a":1},{"a":2,"b":[1]},
                 {"b":[],"a":3}]
                """, DEFAULTS, null, null);
        json(out, storage, "concatenated.json", """
                {"a":1} {"a":2}
                {"a":3}
                """, DEFAULTS, null, null);
        json(out, storage, "objects.json", """
                {
                  "a": 3,
                  "b": {"c": [true, null]}
                } {"a":1} {"a":2}
                {"b":{"c":[]}}
                """, DEFAULTS, null, null);
        json(out, storage, "expand.jsonl", """
                {"id":1,"xs":[1,2]}
                {"id":2,"xs":[]}
                {"id":3,"xs":[3]}
                """, DEFAULTS.toBuilder().expand(true).build(), null, null);
        json(out, storage, "text.jsonl", """
                {"s":"caf\\u00e9 \\ud83d\\ude00 \\"q\\" \\\\ \\n \\t","k\\u00e9y":1}
                {"s":"plain","k\\u00e9y":2}
                """, DEFAULTS, null, null);
        json(out, storage, "surrogate.jsonl", """
                {"s":"\\ud800"}
                """, DEFAULTS, null, null);
        json(out, storage, "numbers.jsonl", """
                {"n":9223372036854775807,"big":9223372036854775808,"f":1e300,"d":0.1,"e":1E2,"z":-0,"m":-0.0}
                {"n":-9223372036854775808,"big":1,"f":-1.5e-300,"d":10,"e":2,"z":0,"m":1}
                """, DEFAULTS, null, null);
        json(out, storage, "empty.jsonl", "", DEFAULTS, null, null);
        json(out, storage, "blank.jsonl", "  \n\n ", DEFAULTS, null, null);
        json(out, storage, "objectless.jsonl", "{}\n{}\n", DEFAULTS, null, null);
        json(out, storage, "duplicate.jsonl", """
                {"a":1,"a":2}
                {"a":3}
                """, DEFAULTS, null, null);
        json(out, storage, "nulls.jsonl sampled", """
                {"v":null}
                {"v":null}
                {"v":null}
                {"v":7}
                """, DEFAULTS.toBuilder().sample(1).limit(3).build(), null, null);
    }

    private static void json(final List<Input> out, final MemoryStorage storage, final String name, final String text,
            final JSONOptions options, final List<String> projection, final Schema schema) {
        final var file = name.split(" ")[0];
        final var location = ok(Location.parse("mem://decoded/" + file));
        if (ok(storage.stat(location)).isEmpty()) {
            ok(storage.publish(location, text.getBytes(StandardCharsets.UTF_8)));
        }
        out.add(new Input(name, storage, location, projection, options, schema));
    }

    @Test
    @Timeout(120)
    void testEveryInputReadsTheTablesRecorded() {
        final var actual = new LinkedHashMap<String, List<String>>();
        for (final var input : inputs()) {
            reads(input, actual);
        }
        if (!Files.exists(RECORDED)) {
            record(actual);
            return;
        }
        final var expected = recorded();
        assertEquals(List.copyOf(expected.keySet()), List.copyOf(actual.keySet()));
        for (final var entry : expected.entrySet()) {
            assertEquals(entry.getValue(), actual.get(entry.getKey()), entry.getKey());
        }
    }

    /**
     * A read's input: an Avro file when {@code json} is null, else a JSON file read with those options.
     */
    private record Input(String name, Storage storage, Location location, List<String> projection, JSONOptions json,
            Schema schema) {
    }
}
