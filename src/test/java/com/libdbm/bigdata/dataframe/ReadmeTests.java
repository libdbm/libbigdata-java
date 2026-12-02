package com.libdbm.bigdata.dataframe;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame.Aggregate;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.Location;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * Quick-start examples, run over the same data as a CSV file and as a JSON file. The data is this class's, and the
 * expected rows and types are the reference answers over the same files.
 */
class ReadmeTests {

    private static final String PEOPLE = """
            name,age,city
            Alice,34,Paris
            Bob,17,London
            Carol,41,Paris
            Dan,29,Berlin
            Eve,52,London
            Frank,23,Berlin
            Grace,38,Paris
            Heidi,15,London
            Ivan,61,Berlin
            Judy,27,Paris
            Ken,45,London
            Liam,19,Berlin
            Mia,33,Rome
            """;

    private static final String ORDERS = """
            order_id,customer_id,price,quantity
            1,1,2.5,4
            2,2,10.0,1
            3,1,4.25,2
            4,3,1.5,10
            5,9,7.0,3
            """;

    private static final String CUSTOMERS = """
            customer_id,name
            1,Ada
            2,Ben
            3,Cy
            4,Dee
            """;

    /**
     * A directory under the working directory, the shared engine's mount root, named relative to it.
     */
    private Path directory;

    /**
     * The names and types of {@code table}, {@code name: type} joined by commas.
     */
    private static String shape(final Table table) {
        return String.join(", ", table.schema().fields().stream().map(f -> f.name() + ": " + f.type()).toList());
    }

    /**
     * The rows of {@code table}, cells joined by {@code " | "}.
     */
    private static List<String> lines(final Table table) {
        final var lines = new ArrayList<String>(table.size());
        for (var row = 0; row < table.size(); row++) {
            final var cells = new ArrayList<String>();
            for (final var column : table.columns()) {
                cells.add(String.valueOf(column.value(row)));
            }
            lines.add(String.join(" | ", cells));
        }
        return lines;
    }

    @BeforeEach
    void setup() throws IOException {
        Files.createDirectories(Path.of("target"));
        directory = Files.createTempDirectory(Path.of("target"), "readme");
        write("people", PEOPLE);
        write("orders", ORDERS);
        write("customers", CUSTOMERS);
    }

    @AfterEach
    void teardown() throws IOException {
        try (var files = Files.list(directory)) {
            for (final var file : files.toList()) {
                Files.delete(file);
            }
        }
        Files.delete(directory);
    }

    /**
     * Write {@code csv} as {@code name.csv}, and as {@code name.json}, an array of objects with typed values.
     */
    private void write(final String name, final String csv) throws IOException {
        Files.writeString(directory.resolve(name + ".csv"), csv);
        final var lines = csv.strip().split("\n");
        final var header = lines[0].split(",");
        final var records = new ArrayList<String>();
        for (var i = 1; i < lines.length; i++) {
            final var cells = lines[i].split(",");
            final var members = new ArrayList<String>();
            for (var j = 0; j < header.length; j++) {
                final var cell = cells[j];
                final var number = cell.matches("-?[0-9.]+");
                members.add("\"" + header[j] + "\": " + (number ? cell : "\"" + cell + "\""));
            }
            records.add("{" + String.join(", ", members) + "}");
        }
        Files.writeString(directory.resolve(name + ".json"), "[" + String.join(", ", records) + "]");
    }

    private String path(final String name, final String format) {
        return directory.resolve(name + "." + format).toString();
    }

    /**
     * A frame reading the CSV or JSON file {@code name}.
     */
    private DataFrame read(final String name, final String format) {
        final var location = Location.file(path(name, format));
        return ok("csv".equals(format) ? DataFrame.read(location, CSVOptions.defaults())
                : DataFrame.read(location, JSONOptions.defaults()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"csv", "json"})
    void testDataFrameAPI(final String format) {
        final var df = read("people", format);
        final var adults = ok(df.filter("age >= 18").select(List.of("name", "age", "city")).orderBy("age", false)
                .limit(10).execute());
        // A JSON integer is INT64, as a CSV one is.
        assertEquals("name: string, age: int64, city: string", shape(adults));
        assertEquals(List.of("Ivan | 61 | Berlin", "Eve | 52 | London", "Ken | 45 | London", "Carol | 41 | Paris",
                "Grace | 38 | Paris", "Alice | 34 | Paris", "Mia | 33 | Rome", "Dan | 29 | Berlin",
                "Judy | 27 | Paris", "Frank | 23 | Berlin"), lines(adults));
        // The Err branch: a file that cannot be read.
        failsWith(DataFrame.read(Location.file(directory.resolve("nope.csv").toString()), CSVOptions.defaults()),
                Kind.MISSING);
    }

    @ParameterizedTest
    @ValueSource(strings = {"csv", "json"})
    void testGroupingJoinsDerivedColumns(final String format) {
        final var df = read("people", format);
        final var city = ok(df.groupBy(List.of("city")).agg(Aggregate.of("age", "AVG"), Aggregate.of("name", "COUNT"))
                .execute());
        assertEquals("city: string, age: float64, name: int64", shape(city));
        assertEquals(List.of("Paris | 35.0 | 4", "London | 32.25 | 4", "Berlin | 33.0 | 4", "Rome | 33.0 | 1"),
                lines(city));

        final var orders = read("orders", format);
        final var customers = read("customers", format);
        final var joined = ok(orders.join(customers, "customer_id", DataFrame.Join.LEFT)
                .withColumn("total", "price * quantity").execute());
        // The key comes first, as SELECT * over a USING join gives it.
        assertEquals("customer_id: int64, order_id: int64, price: float64, quantity: int64, name: string, "
                + "total: float64", shape(joined));
        final var rows = new ArrayList<>(lines(joined));
        rows.sort(null);
        assertEquals(List.of("1 | 1 | 2.5 | 4 | Ada | 10.0", "1 | 3 | 4.25 | 2 | Ada | 8.5",
                "2 | 2 | 10.0 | 1 | Ben | 10.0", "3 | 4 | 1.5 | 10 | Cy | 15.0",
                "9 | 5 | 7.0 | 3 | null | 21.0"), rows);
    }

    @ParameterizedTest
    @ValueSource(strings = {"csv", "json"})
    void testSQL(final String format) {
        // Query a file directly, on the shared engine.
        final var shared = ok(SQLEngine.shared());
        final var file = path("people", format);
        final var cities = ok(shared.execute("SELECT city, count(*) FROM '" + file + "' GROUP BY city"));
        assertEquals("city: string, count: int64", shape(cities));
        assertEquals(List.of("Paris | 4", "London | 4", "Berlin | 4", "Rome | 1"), lines(cities));
        failsWith(shared.execute("SELEC city FROM '" + file + "'"), Kind.INVALID);

        // Or open an engine of its own, register a DataFrame and query it.
        final var df = read("people", format);
        try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
            ok(engine.register("people", df));
            final var top = ok(ok(engine.sql("SELECT name FROM people WHERE age > 30")).execute());
            assertEquals("name: string", shape(top));
            assertEquals(List.of("Alice", "Carol", "Eve", "Grace", "Ivan", "Ken", "Mia"), lines(top));
        }
    }
}
