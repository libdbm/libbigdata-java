# libbigdata-java

A pure-Java library for analytical data work: a DataFrame API, an embedded SQL engine, and readers and writers for
CSV, JSON, Parquet, Arrow, Avro, Delta Lake and Apache Iceberg, over local files, memory and S3. One JPMS module on
JDK 25, with no native code. [CAPABILITIES.md](CAPABILITIES.md) describes what it does, and
[BENCHMARKS.md](BENCHMARKS.md) how fast it is.

## The command-line tool

`libbigdata` runs one statement, a script or an interactive session over CSV, Parquet and the other formats the engine
reads.

Build the jar (JDK 25; the library jar is built beside it, unchanged):

```sh
mvn -o clean package -DskipTests
# target/libbigdata-1.0.3-cli.jar: the library, picocli, slf4j-api and libcompress in one jar
```

Run it:

```sh
java -jar target/libbigdata-1.0.3-cli.jar --help
java -jar target/libbigdata-1.0.3-cli.jar -e "SELECT 1 AS one"
java -jar target/libbigdata-1.0.3-cli.jar -c people:people.csv -e "SELECT COUNT(*) FROM people"
java -jar target/libbigdata-1.0.3-cli.jar -o json -f queries.sql
java -jar target/libbigdata-1.0.3-cli.jar --root /data -p sales:/data/sales.parquet    # the REPL
```

Without `--root`, SQL and loaded files read relative paths under the current directory only. The REPL has no line
editing or history; `rlwrap java -jar ...` gives both.

### Start-up and the AOT cache

A one-shot run spends most of its time starting a cold JVM: loading the engine's classes and running its code in the
interpreter. A JDK 25 AOT cache, trained once, removes much of that:

```sh
JAR=target/libbigdata-1.0.3-cli.jar
java -XX:AOTCacheOutput=libbigdata.aot -jar $JAR -f queries.sql > /dev/null   # train once, on typical queries
java -XX:AOTCache=libbigdata.aot -jar $JAR -e "SELECT 1"                        # every later run
```

The cache belongs to that jar and that JDK; train it again after rebuilding either. Medians of 10 runs on an Apple
M5 Max, in milliseconds (BENCHMARKS.md has the rest):

| Run | `java -jar` | `java -jar`, AOT cache |
|---|--:|--:|
| `-e "SELECT 1"` | 125 | 71 |
| GROUP BY over 1M Parquet rows | 255 | 135 |
| `-c` load of a 1M-row CSV and a query | 604 | 478 |
| `SELECT *` of 1M rows as a table | 616 | 518 |
| a REPL session of 20 statements | 796 | 560 |

`-XX:TieredStopAtLevel=1` makes long runs slower and is not recommended.
