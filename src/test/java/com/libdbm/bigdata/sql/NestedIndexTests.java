package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Indexing a LIST and text: {@code l[i]}, {@code l[a:b]} and {@code l[a:b:s]}, with DuckDB 1.5.5's bounds, and the
 * names DuckDB gives an unaliased index. Each answer is DuckDB's, for the IDX entries of Dart's
 * {@code tool/sql_corpus.sql}.
 */
class NestedIndexTests {

    @TempDir
    private Path directory;

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    // An engine over the temporary directory.
    private SQLEngine mounted(final boolean readOnly) {
        return ok(SQLEngine.open(EngineOptions.builder().readOnly(readOnly).mounts(List.of(new Mount(
                new LocalStorage(), Location.file(directory.toAbsolutePath().toString())))).build()));
    }

    private List<Object> row(final String sql) {
        return new ArrayList<>(ok(engine.execute(sql)).rows().getFirst().values());
    }

    private List<List<Object>> rows(final String sql) {
        return ok(engine.execute(sql)).rows().stream().map(row -> (List<Object>) new ArrayList<>(row.values()))
                .toList();
    }

    @Test
    void testAnElementFromOneFromTheEndOutOfRangeAndAtNULL() {
        assertEquals(Arrays.asList(1L, 3L, null, null, 1L, null, null, 2L), row("SELECT [1, 2, 3][1] AS a, "
                + "[1, 2, 3][-1] AS b, [1, 2, 3][4] AS c, [1, 2, 3][0] AS d, [1, 2, 3][-3] AS e, [1, 2, 3][-4] AS f, "
                + "[1, 2, 3][NULL] AS g, [1, 2, 3][1 + 1] AS h"));
    }

    @Test
    void testTheElementsType() {
        assertEquals(
                Arrays.asList(new Decimal(BigInteger.valueOf(20), 1), List.of(1L, 2L), 2L, Map.of("k", 1L), "y", null,
                        null,
                        1L),
                row("SELECT [1.5, 2][2] AS a, [[1, 2], [3]][1] AS b, [[1, 2], [3]][1][2] AS c, "
                        + "[{'k': 1}][1] AS d, ['x', 'y'][2] AS e, [NULL][1] AS f, [][1] AS g, [1::TINYINT][1] AS h"));
        assertEquals(List.of("INTEGER", "INTEGER[]", "VARCHAR"), row("SELECT TYPEOF([1, 2][1]), "
                + "TYPEOF([1, 2][1:2]), TYPEOF('abc'[1])"));
    }

    @Test
    void testSlicesBothBoundsEitherOmittedNegativePastTheEndsReversed() {
        assertEquals(List.of(List.of(2L, 3L), List.of(1L, 2L), List.of(2L, 3L), List.of(2L, 3L), List.of(1L),
                List.of(), List.of(1L, 2L, 3L), List.of(1L, 2L), List.of(1L, 2L, 3L), List.of(2L, 3L), List.of(1L,
                        2L, 3L),
                List.of()),
                row("SELECT [1, 2, 3][2:3] AS a, [1, 2, 3][:2] AS b, "
                        + "[1, 2, 3][2:] AS c, [1, 2, 3][-2:] AS d, [1, 2, 3][0:1] AS e, [1, 2, 3][3:1] AS f, "
                        + "[1, 2, 3][1:10] AS g, [1, 2, 3][-10:2] AS h, [1, 2, 3][:-1] AS i, "
                        + "[1, 2, 3][-2:-1] AS j, [1, 2, 3][:] AS k, [1, 2, 3][-5:-4] AS l"));
    }

    @Test
    void testSliceBoundsOfNULLDecimalAndDOUBLE() {
        assertEquals(Arrays.asList(null, null, List.of(2L), List.of(3L), List.of(2L), List.of(1L, 2L), 1L), row(
                "SELECT [1, 2, 3][NULL:2] AS a, [1, 2, 3][2:NULL] AS b, [1, 2, 3][1.7:2.2] AS c, "
                        + "[1, 2, 3][2.5:3] AS d, [1, 2, 3][1.5::DOUBLE:2] AS e, [1, 2, 3][1:2.5::DOUBLE] AS f, "
                        + "[1, 2, 3][:2][1] AS g"));
    }

    @Test
    void testTextIndexedAndSlicedAsAListOfItsCharacters() {
        assertEquals(Arrays.asList("é", "él", "", "", "", null, "c", "bc"), row("SELECT 'héllo'[2] AS a, "
                + "'héllo'[2:3] AS b, 'abc'[0] AS c, 'abc'[5] AS d, ''[1] AS e, 'abc'[NULL] AS f, 'abc'[-1] AS g, "
                + "'abc'[-2:] AS h"));
        // A character past the BMP is one character.
        assertEquals(List.of("a", "\uD834\uDD1Ea"), row("SELECT '\uD834\uDD1Eab'[2], '\uD834\uDD1Eab'[1:2]"));
    }

    @Test
    void testAPositiveStep() {
        assertEquals(List.of(List.of(1L, 3L), List.of(1L, 3L, 5L), List.of(1L, 4L), List.of(2L, 4L), List.of(1L,
                4L), List.of(2L, 4L), List.of(2L), List.of(1L), List.of(List.of(1L), List.of(3L)),
                List.of(1L, 2L,
                        3L)),
                row("SELECT [1,2,3,4,5][1:3:2] AS a, [1,2,3,4,5][1:5:2] AS b, [1,2,3,4,5][:4:3] AS c, "
                        + "[1,2,3,4,5][2: :2] AS d, [1,2,3,4,5][0:10:3] AS e, [1,2,3,4,5][-4:-2:2] AS f, "
                        + "[1,2,3,4,5][2:4:3] AS g, [1,2,3][1:3:9223372036854775807] AS h, "
                        + "[[1],[2],[3]][1:3:2] AS i, [1,2,3][1:3:] AS j"));
    }

    @Test
    void testANegativeStepWalksBack() {
        assertEquals(List.of(List.of(5L, 4L, 3L, 2L, 1L), List.of(5L, 3L, 1L), List.of(), List.of(5L, 4L, 3L, 2L,
                1L), List.of(5L), List.of(5L, 4L, 3L, 2L, 1L), List.of(3L, 2L, 1L), List.of(5L, 4L, 3L),
                List.of(5L,
                        3L, 1L),
                List.of(3L), List.of()),
                row("SELECT [1,2,3,4,5][5:1:-1] AS a, "
                        + "[1,2,3,4,5][5:1:-2] AS b, [1,2,3,4,5][1:5:-1] AS c, [1,2,3,4,5][: :-1] AS d, "
                        + "[1,2,3,4,5][:-1:-1] AS e, [1,2,3,4,5][-1: :-1] AS f, [1,2,3,4,5][3: :-1] AS g, "
                        + "[1,2,3,4,5][:3:-1] AS h, [1,2,3,4,5][10:0:-2] AS i, "
                        + "[1,2,3][3:1:-9223372036854775808] AS j, [1,2,3,4,5][0:5:-1] AS k"));
    }

    @Test
    void testAStepPerRowNULLAndTheNamesDuckDBWrites() {
        final var sql = "SELECT l[a:b:s] AS r, l[1:3:2], l[:3:2], l[2: :2], l[: :-1], [l[1]][3:1:0] AS z FROM "
                + "(VALUES ([1,2,3,4,5], 1, 5, 2), ([1,2,3,4,5], 5, 1, -2), ([1,2,3], 1, 3, NULL), (NULL, 1, 2, 1)) "
                + "v(l, a, b, s)";
        final var five = List.of(1L, 3L);
        assertEquals(List.of(List.of(List.of(1L, 3L, 5L), five, five, List.of(2L, 4L), List.of(5L, 4L, 3L, 2L, 1L),
                List.of()),
                List.of(List.of(5L, 3L, 1L), five, five, List.of(2L, 4L), List.of(5L, 4L, 3L, 2L, 1L),
                        List.of()),
                Arrays.asList(null, five, five, List.of(2L), List.of(3L, 2L, 1L), List.of()),
                Arrays.asList(null, null, null, null, null, List.of())), rows(sql));
        assertEquals(List.of("r", "l[1:3:2]", "l[:3:2]", "l[2:-:2]", "l[:-:-1]", "z"), ok(engine.execute(sql))
                .schema().names());
        // A column is named in lower case, as Java names a column read bare (DuckDB keeps `L[1:2]` as written).
        assertEquals(List.of("l[1]", "l[1:2]", "t.l[1]", "upper(v)[1]", "main.list_value(1, 2)[1]"), ok(engine
                .execute("SELECT l[1], L[1:2], t.l[1], upper(v)[1], [1,2][1] FROM (SELECT [1, 2] AS l, 'ab' AS v) t"))
                .schema().names());
    }

    @Test
    void testTheErrorsDuckDBGives() {
        failsWith(engine.execute("SELECT [1, 2][1.5]"), Kind.INVALID, "An index is an integer, not decimal");
        failsWith(engine.execute("SELECT [a, b][1:2:0] FROM (VALUES (1, 2)) t(a, b)"), Kind.INVALID,
                "Slice step cannot be zero");
        failsWith(engine.execute("SELECT n[1:3:2] FROM (VALUES ('abc')) t(n)"), Kind.INVALID,
                "Slice with steps has not been implemented for string types");
        failsWith(engine.execute("SELECT [1, 2][::2]"), Kind.INVALID, "");
        failsWith(engine.execute("SELECT (1)[1]"), Kind.INVALID, "Cannot index a value of type int32");
        failsWith(engine.execute("SELECT (1)[1:2]"), Kind.INVALID, "Cannot slice a value of type int32");
    }

    @Test
    void testStructMembersByDotAndByKeyRegardlessOfCase() {
        assertEquals(Arrays.asList(1L, "x", 1L, 1L, 5L, 2L, new Decimal(BigInteger.valueOf(150), 2), 1L, 1L), row(
                "SELECT ({'a': 1, 'b': 'x'}).a AS a, ({'a': 1, 'b': 'x'})['b'] AS b, ({'a': 1}).A AS c, "
                        + "({'a': 1})['A'] AS d, ({'a': {'b': 5}}).a.b AS e, ({'k': [1, 2]}).k[2] AS f, "
                        + "({'k': 1.50}).k AS g, {'a': 1}.a AS h, [{'a': 1}][1].a AS i"));
        failsWith(engine.execute("SELECT ({'a': 1}).z"), Kind.INVALID, "Could not find key \"z\" in struct");
        failsWith(engine.execute("SELECT ({'a': 1})[1]"), Kind.INVALID,
                "struct_extract with an integer key can only be used on unnamed structs, use a string key instead");
        failsWith(engine.execute("SELECT (1).k"), Kind.INVALID,
                "Cannot extract field k from a value of type int32: it is not a struct or a map");
    }

    @Test
    void testMapValuesByKey() {
        assertEquals(Arrays.asList(1L, null, null, 1L, 2L, List.of(1L, 2L)), row("SELECT MAP {'a': 1, 'b': 2}['a'] "
                + "AS a, MAP {'a': 1}['z'] AS b, MAP {'a': 1}[NULL] AS c, (MAP {'k': 1}).k AS d, "
                + "MAP {'a': [1, 2]}['a'][2] AS e, MAP {'a': [1, 2]}['a'] AS f"));
        // The keys and the index compared in the type both take.
        assertEquals(Arrays.asList("x", "y", null, "x", null), row("SELECT MAP {1: 'x'}[1::BIGINT] AS a, "
                + "MAP {1::BIGINT: 'y'}[1] AS b, MAP {1: 'x'}[1.5] AS c, MAP {1.5: 'x'}[1.5::DOUBLE] AS d, "
                + "MAP {1: 'x'}[2] AS e"));
        assertEquals(List.of("DECIMAL(2,1)", "INTEGER[]"), row("SELECT TYPEOF(({'a': 1.5}).a), "
                + "TYPEOF(MAP {'a': [1]}['a'])"));
        failsWith(engine.execute("SELECT MAP {'a': 1}[1]"), Kind.INVALID,
                "A MAP key of type int32 has no type in common with the map's keys, string");
    }

    @Test
    void testAStringLiteralKeyIsCastToTheKeyType() {
        assertEquals(Arrays.asList(2L, null, null, 2L, 1L, 1L, "INTEGER", 2L), row("SELECT MAP {1: 2}['1'] AS a, "
                + "MAP {1: 2}['3'] AS c, MAP {1::BIGINT: 'x'}['-0'] AS e, MAP {1.5: 2}['1.5'] AS f, "
                + "MAP {2.5::DOUBLE: 1}['2.5'] AS g, MAP {true: 1}['t'] AS k, TYPEOF(MAP {1: 2}['1']) AS l, "
                + "MAP {1: 2}['  1 '] AS n"));
        failsWith(engine.execute("SELECT MAP {1: 2}['x']"), Kind.INVALID, "x");
        failsWith(engine.execute("SELECT MAP {1::TINYINT: 2}['300']"), Kind.INVALID, "300");
        failsWith(engine.execute("SELECT MAP {1: 2}[n] FROM (VALUES ('1')) t(n)"), Kind.INVALID,
                "A MAP key of type string has no type in common with the map's keys, int32");
    }

    @Test
    void testIndexingColumns() {
        assertEquals(List.of(List.of(1L, 10L, List.of(10L, 20L), 1L, 1L, 5L), Arrays.asList(2L, null, List.of(), 2L,
                2L, null), Arrays.asList(3L, null, null, null, null, null)), rows(
                        "SELECT i, l[i] AS a, l[i:] AS b, "
                                + "s.k AS c, s['k'] AS d, m['x'] AS e FROM (SELECT 1 AS i, [10, 20] AS l, {'k': 1} AS s, "
                                + "MAP {'x': 5} AS m UNION ALL SELECT 2, [30], {'k': 2}, MAP {'y': 6} UNION ALL "
                                + "SELECT 3, NULL, NULL, NULL) r ORDER BY i"));
    }

    @Test
    void testATablesColumnComesFirstElseAMember() {
        assertEquals(List.of(1L, 1L), row("SELECT s.k AS a, s.s.k AS b FROM (SELECT {'k': 1} AS s) s"));
        assertEquals(List.of(1L, 2L), row("SELECT t.k AS a, t.t.k AS b FROM (SELECT 1 AS k, {'k': 2} AS t) t"));
        assertEquals(List.of(5L), row("SELECT s.k AS a FROM (SELECT {'k': 1} AS s) t, (SELECT 5 AS k) s"));
        assertEquals(List.of(Map.of("j", 3L), 3L, 3L), row("SELECT r.s.k AS a, s.k.j AS b, S.K.J AS c FROM "
                + "(SELECT {'k': {'j': 3}} AS s) r"));
        failsWith(engine.execute("SELECT s.k FROM (SELECT {'k': 1} AS s) t, (SELECT {'k': 2} AS s) u"),
                Kind.INVALID, "mbiguous");
    }

    @Test
    void testAMemberOfAParenthesizedValueIsNamedWithTheParentheses() {
        final var sql = "SELECT (s).k, (s.z).q, (s).z.q, (t.s).k, s.k, s.z.q FROM (SELECT {'k': 1, 'z': {'q': 2}} "
                + "AS s) t";
        assertEquals(List.of(1L, 2L, 2L, 1L, 1L, 2L), row(sql));
        assertEquals(List.of("(s).k", "(s.z).q", "((s).z).q", "(t.s).k", "k", "q"), ok(engine.execute(sql)).schema()
                .names());
    }

    @Test
    void testMembersInAJoinAndEveryClause() {
        // A correlated subquery relates bare columns alone, in an `inner = outer` WHERE, so DuckDB's
        // `WHERE c.n <= a.s.k` and an outer member in a subquery's select list are left out.
        assertEquals(List.of(List.of(1L, "x"), List.of(2L, "y")), rows("SELECT a.s.k AS k, b.v AS v FROM "
                + "(SELECT {'k': 1} AS s UNION ALL SELECT {'k': 2}) a JOIN (SELECT 1 AS k, 'x' AS v UNION ALL "
                + "SELECT 2, 'y') b ON a.s.k = b.k ORDER BY k"));
        assertEquals(List.of(List.of(0L, 1L, new Decimal(BigInteger.valueOf(9), 0), 9L), List.of(1L, 2L, new Decimal(
                BigInteger.valueOf(130), 0), 100L)), rows("SELECT s.g AS g, COUNT(*) AS n, SUM(s.v) AS total, "
                        + "MAX(l[1]) AS top FROM (SELECT {'g': id % 2, 'v': age} AS s, [age, id] AS l FROM "
                        + "(VALUES (1, 30), (2, 9), (3, 100), (4, NULL), (10, 29)) t(id, age)) r WHERE s.v IS NOT NULL "
                        + "AND l[2] < 10 GROUP BY s.g HAVING SUM(s.v) > 0 ORDER BY s.g"));
    }

    // An UPDATE's and a DELETE's expressions name the table's columns bare, so `s.a` is the member a of s there too.
    @Test
    void testMembersInAnUpdateAndADelete() {
        engine.close();
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).build()));
        ok(engine.execute("CREATE TABLE p (k INTEGER, s STRUCT(a BIGINT))"));
        ok(engine.execute("INSERT INTO p VALUES (1, {'a': 2}), (2, {'a': 5})"));
        ok(engine.execute("UPDATE p SET s = {'a': s.a + 1} WHERE s.a = 2"));
        ok(engine.execute("DELETE FROM p WHERE S.A = 5"));
        assertEquals(List.of(List.of(1L, 3L)), rows("SELECT k, s.a AS a FROM p ORDER BY k"));
    }

    // DuckDB's functions over a Parquet file's columns, the file written by COPY TO.
    @Test
    void testTheNestedFunctionsAnswerPerRowOverAFile() {
        final var path = directory.resolve("n.parquet").toString().replace("'", "''");
        engine.close();
        engine = mounted(false);
        ok(engine.execute("COPY (SELECT 1 AS i, [10, 20] AS l, {'k': 1, 'v': 'x'} AS s, MAP {'a': 1, 'b': -1} AS m "
                + "UNION ALL SELECT 2, NULL, {'k': 2, 'v': 'y'}, NULL UNION ALL SELECT 3, [], NULL, MAP {'a': 3}) "
                + "TO '" + path + "'"));
        assertEquals(List.of(List.of(1L, 10L, "x", List.of(1L), List.of("a", "b"), List.of(1L, -1L)), Arrays.asList(
                2L, null, "y", null, null, null),
                Arrays.asList(3L, null, null, List.of(3L), List.of("a"), List.of(
                        3L))),
                rows("SELECT i, list_extract(l, 1), struct_extract(s, 'V'), map_extract(m, 'a'), "
                        + "map_keys(m), map_values(m) FROM '" + path + "' ORDER BY i"));
    }

    @Test
    void testStructExtractReadsAJSONObjectsMember() throws IOException {
        final var path = directory.resolve("n.json");
        engine.close();
        engine = mounted(true);
        Files.writeString(path, "{\"id\": 1, \"info\": {\"a\": 1, \"b\": \"x\"}}\n"
                + "{\"id\": 2, \"info\": {\"a\": 2, \"b\": \"y\"}}\n");
        assertEquals(List.of(List.of(1L, "x", 1L), List.of(2L, "y", 2L)), rows("SELECT id, struct_extract(info, 'b'), "
                + "info.a FROM '" + path.toString().replace("'", "''") + "' ORDER BY id"));
    }

    @Test
    void testTheExtractFunctionsAreTheIndexes() {
        assertEquals(Arrays.asList(3L, null, null, "b", null, "DECIMAL(2,1)", List.of(1L, 2L), "x", 1L, null), row(
                "SELECT list_extract([1, 2, 3], -1), list_extract([1, 2], 5), list_extract([1, 2], NULL), "
                        + "list_extract('abc', 2), list_extract(NULL, 1), TYPEOF(list_extract([1.5], 1)), "
                        + "list_extract([[1, 2]], 1), struct_extract({'a': 1, 'b': 'x'}, 'b'), "
                        + "struct_extract({'a': 1}, 'A'), struct_extract(NULL, 'a')"));
        failsWith(engine.execute("SELECT struct_extract({'a': 1}, 'z')"), Kind.INVALID,
                "Could not find key \"z\" in struct");
        failsWith(engine.execute("SELECT struct_extract({'a': 1}, 1 + 1)"), Kind.INVALID,
                "struct_extract with an integer key can only be used on unnamed structs, use a string key instead");
        failsWith(engine.execute("SELECT list_extract([1, 2], 1.0)"), Kind.INVALID,
                "An index is an integer, not decimal");
        failsWith(engine.execute("SELECT struct_extract([1], 1)"), Kind.INVALID,
                "No function matches struct_extract(list(int32), int32)");
        failsWith(engine.execute("SELECT list_extract({'a': 1}, 'a')"), Kind.INVALID,
                "No function matches list_extract(struct(a int32), string)");
    }
}
