package com.libdbm.bigdata.cli.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import picocli.CommandLine;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Model.OptionSpec;
import picocli.CommandLine.Model.PositionalParamSpec;
import picocli.CommandLine.ParameterException;
import picocli.CommandLine.TypeConversionException;

import java.util.List;

/**
 * The CLI's command line, parsed by picocli with its model built in code (no annotations, so no reflection).
 *
 * @param help        {@code -h}, {@code --help}: print the help
 * @param version     {@code -v}, {@code --version}: print the version
 * @param interactive {@code -i}, {@code --interactive}: open the REPL
 * @param file        {@code -f}, {@code --file}: the SQL script to run, or null
 * @param execute     {@code -e}, {@code --execute}: the statement to run, or null
 * @param csv         {@code -c}, {@code --csv}: the CSV files to load, each {@code name:path}, in order
 * @param parquet     {@code -p}, {@code --parquet}: the Parquet files to load, each {@code name:path}, in order
 * @param dataset     {@code -d}, {@code --dataset}: the directories, globs or files to load, each as one table,
 *                    each {@code name:path}, in order
 * @param files       {@code --files}: the directories whose files and subdirectories each register as a table, in
 *                    order
 * @param root        {@code --root}: the directory SQL and loaded files may read from, or null for the default mount
 * @param output      {@code -o}, {@code --output}: {@code table}, {@code json} or {@code csv}
 * @param timing      {@code -t}, {@code --timing}: print each statement's execution time
 * @param verbose     {@code --verbose}: print each statement and load as it runs
 * @param create      {@code --create}: let an INSERT create a table at an empty or missing path
 * @param rest        the arguments that are not options, joined as one statement when nothing else gives SQL
 */
public record Options(boolean help, boolean version, boolean interactive, String file, String execute,
        List<String> csv, List<String> parquet, List<String> dataset, List<String> files, String root, String output,
        boolean timing,
        boolean verbose, boolean create,
        List<String> rest) {

    /**
     * The output formats {@code -o} and the REPL's {@code .output} take.
     */
    public static final List<String> FORMATS = List.of("table", "json", "csv");

    /**
     * The REPL's commands, as {@code .help} prints them and the end of {@code --help} lists them: one list for both,
     * with {@code .exit}.
     */
    public static final String COMMANDS = """
            Interactive Mode Commands:
              .help              Show this help
              .tables            List loaded tables
              .schema TABLE      Show schema of a table
              .load csv NAME:PATH    Load CSV file as table
              .load parquet NAME:PATH Load Parquet file as table
              .load dataset NAME:PATH Load a directory, glob or file as one table
              .files PATH        Register each file and subdirectory of a directory as a table
              .output FORMAT     Set output format (table, json, csv)
              .timing on/off     Toggle query timing
              .verbose on/off    Toggle verbose output
              .quit, .exit       Exit
            """;

    /**
     * The {@code --help} text, ending with the one command list.
     */
    public static final String HELP = """
            BigData SQL CLI - A pure Java SQL engine for data analysis

            Usage: libbigdata [options] [SQL statement]

            Options:
            -h, --[no-]help           Show this help message
            -v, --[no-]version        Show version information
            -i, --[no-]interactive    Start interactive REPL mode
            -f, --file                Execute SQL from file
            -e, --execute             Execute SQL statement directly
            -c, --csv                 Load CSV file as table (format: name:path); repeatable
            -p, --parquet             Load Parquet file as table (format: name:path); repeatable
            -d, --dataset             Load a directory, glob or file as one table (format: name:path); repeatable
                --files               Register each file and subdirectory of a directory as a table; repeatable
                --root                Directory SQL and loaded files may read from, by absolute or relative path \
            (default: the current directory, relative paths only)
            -o, --output              Output format
                                      [table (default), json, csv]
            -t, --[no-]timing         Show query execution time
                --[no-]verbose        Show each statement and load as it runs
                --[no-]create         Let INSERT create a Delta table at an empty or missing path

            Examples:
              # Execute a single query
              libbigdata -e "SELECT * FROM employees WHERE age > 30"
            \s\s
              # Load CSV and query it
              libbigdata -c employees:data.csv -e "SELECT COUNT(*) FROM employees"
            \s\s
              # Load Parquet file
              libbigdata -p sales:sales.parquet -e "SELECT SUM(amount) FROM sales"

              # Load a directory of files as one table
              libbigdata -d events:events/ -e "SELECT COUNT(*) FROM events"

              # Read files under /data by absolute path
              libbigdata --root /data -e "SELECT COUNT(*) FROM '/data/sales.parquet'"
            \s\s
              # Execute SQL script
              libbigdata -f queries.sql
            \s\s
              # Interactive mode
              libbigdata -i
            \s\s
              # With timing and verbose output
              libbigdata -t --verbose -e "SELECT * FROM employees ORDER BY salary DESC"
            \s\s
              # Output as JSON
              libbigdata -o json -e "SELECT * FROM employees"

            """ + COMMANDS;

    /**
     * Parse {@code arguments}: options anywhere, a single option's last value winning,
     * a repeatable one's values kept in order, {@code --} ending the options, and no {@code @file} expansion.
     *
     * @param arguments the command line
     * @return the options, or an Err of kind INVALID with picocli's message for an argument it refuses
     */
    public static Result<Options, ErrorDetails> parse(final List<String> arguments) {
        final var spec = CommandSpec.create();
        spec.addOption(flag("-h", "--help"));
        spec.addOption(flag("-v", "--version"));
        spec.addOption(flag("-i", "--interactive"));
        spec.addOption(single("FILE", "-f", "--file"));
        spec.addOption(single("SQL", "-e", "--execute"));
        spec.addOption(multiple("-c", "--csv"));
        spec.addOption(multiple("-p", "--parquet"));
        spec.addOption(multiple("-d", "--dataset"));
        spec.addOption(OptionSpec.builder("--files").type(List.class).auxiliaryTypes(String.class).arity("1")
                .paramLabel("PATH").build());
        spec.addOption(single("DIRECTORY", "--root"));
        spec.addOption(OptionSpec.builder("-o", "--output").type(String.class).arity("1").paramLabel("FORMAT")
                .defaultValue("table").converters(Options::format).build());
        spec.addOption(flag("-t", "--timing"));
        spec.addOption(flag("--verbose"));
        spec.addOption(flag("--create"));
        spec.addPositional(PositionalParamSpec.builder().index("0..*").type(List.class)
                .auxiliaryTypes(String.class).paramLabel("SQL").build());
        spec.parser().expandAtFiles(false).overwrittenOptionsAllowed(true);
        try {
            new CommandLine(spec).parseArgs(arguments.toArray(String[]::new));
        } catch (final ParameterException error) {
            return Result.fail(Kind.INVALID, error.getMessage());
        }
        return Result.ok(new Options(spec.findOption("help").getValue(), spec.findOption("version").getValue(),
                spec.findOption("interactive").getValue(), spec.findOption("file").getValue(),
                spec.findOption("execute").getValue(), strings(spec.findOption("csv").getValue()),
                strings(spec.findOption("parquet").getValue()), strings(spec.findOption("dataset").getValue()),
                strings(spec.findOption("files").getValue()),
                spec.findOption("root").getValue(), spec.findOption("output").getValue(),
                spec.findOption("timing").getValue(), spec.findOption("verbose").getValue(),
                spec.findOption("create").getValue(), strings(spec.positionalParameters().getFirst().getValue())));
    }

    private static OptionSpec flag(final String... names) {
        return OptionSpec.builder(names).type(boolean.class).negatable(true).defaultValue("false").build();
    }

    private static OptionSpec single(final String label, final String... names) {
        return OptionSpec.builder(names).type(String.class).arity("1").paramLabel(label).build();
    }

    private static OptionSpec multiple(final String... names) {
        return OptionSpec.builder(names).type(List.class).auxiliaryTypes(String.class).arity("1")
                .paramLabel("NAME:PATH").build();
    }

    private static String format(final String value) {
        if (!FORMATS.contains(value)) {
            throw new TypeConversionException("expected one of " + FORMATS + " (case-sensitive) but was '" + value
                    + "'");
        }
        return value;
    }

    private static List<String> strings(final List<String> values) {
        return values == null ? List.of() : List.copyOf(values);
    }
}
