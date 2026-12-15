package com.libdbm.bigdata.sql.parser;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.sql.parser.Expression.Binary;
import com.libdbm.bigdata.sql.parser.Expression.Column;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link SQLParser#expression} and the expression grammar, operator associativity among it.
 * {@code expressions.jsonl} holds, for each expression production and its edge cases, the tree or error the reference
 * parser gives, and each must come out the same here.
 */
class ExpressionTests {

    private static Expression expression(final String sql) {
        final var statement = (Statement.Select) new SQLParser().parse("SELECT " + sql + " AS v FROM t").value();
        return statement.items().getFirst().expression();
    }

    /**
     * {@code sql} nests left with {@code operator} outermost: {@code (a OP b) OP c}.
     */
    private static void nestsLeft(final String sql, final String operator) {
        final var root = assertInstanceOf(Binary.class, expression(sql));
        assertEquals(operator, root.operator().text(), sql + ": outermost operator");
        assertInstanceOf(Binary.class, root.left(), sql + ": must nest left");
        assertInstanceOf(Column.class, root.right(), sql + ": the right branch is the trailing leaf");
    }

    private static String tree(final String sql) {
        return Trees.text(new SQLParser().expression(sql).value());
    }

    private static List<String> aliases(final String sql) {
        final var select = (Statement.Select) new SQLParser().parse(sql).value();
        return select.items().stream().map(Statement.Item::alias).filter(alias -> alias != null).toList();
    }

    private static Expression first(final String sql) {
        return ((Statement.Select) new SQLParser().parse(sql).value()).items().getFirst().expression();
    }

    private static Expression where(final String condition) {
        return ((Statement.Select) new SQLParser().parse("SELECT id FROM t WHERE " + condition).value()).where();
    }

    @Test
    void testChainedMinusNestsLeft() {
        nestsLeft("a - b - c", "-");
    }

    @Test
    void testChainedDivideNestsLeft() {
        nestsLeft("a / b / c", "/");
    }

    @Test
    void testChainedModuloNestsLeft() {
        nestsLeft("a % b % c", "%");
    }

    @Test
    void testChainedPlusNestsLeft() {
        nestsLeft("a + b + c", "+");
    }

    @Test
    void testChainedTimesNestsLeft() {
        nestsLeft("a * b * c", "*");
    }

    @Test
    void testAFourOperandChainNestsLeftTheWholeWayDown() {
        final var root = assertInstanceOf(Binary.class, expression("a - b - c - d"));
        final var first = assertInstanceOf(Binary.class, root.left());
        final var second = assertInstanceOf(Binary.class, first.left());
        assertInstanceOf(Column.class, second.left());
        for (final var leaf : List.of(root.right(), first.right(), second.right())) {
            assertInstanceOf(Column.class, leaf);
        }
    }

    @Test
    void testMixedPlusAndMinusFoldLeftInSourceOrder() {
        final var root = assertInstanceOf(Binary.class, expression("a + b - c"));
        assertEquals(Binary.Operator.MINUS, root.operator());
        assertEquals(Binary.Operator.PLUS, assertInstanceOf(Binary.class, root.left()).operator());
    }

    @Test
    void testTimesBindsTighterThanPlus() {
        final var root = assertInstanceOf(Binary.class, expression("a + b * c"));
        assertEquals(Binary.Operator.PLUS, root.operator());
        assertInstanceOf(Column.class, root.left());
        assertEquals(Binary.Operator.TIMES, assertInstanceOf(Binary.class, root.right()).operator());
    }

    @Test
    void testASingleOperandYieldsNoBinaryExpressionAtAll() {
        assertInstanceOf(Column.class, expression("a"));
    }

    @Test
    void testConcatenationIsTheTwoArgumentCallBelowPlusAndMinus() {
        // A left fold of the internal function `||`, between the comparisons and the additive operators.
        assertEquals("(call \"||\" [(literal \"x\") (binary \"+\" (literal int:1) (literal int:2))] false _)",
                tree("'x' || 1 + 2"));
        assertEquals("(call \"||\" [(call \"||\" [(column _ \"a\") (column _ \"b\")] false _) "
                + "(column _ \"c\")] false _)", tree("a || b || c"));
        assertEquals("(binary \"=\" (call \"||\" [(column _ \"a\") (literal \"x\")] false _) "
                + "(literal \"Bobx\"))", tree("a || 'x' = 'Bobx'"));
        assertEquals("(binary \"=\" (literal \"Bobx\") (call \"||\" [(column _ \"a\") (literal \"x\")] false "
                + "_))", tree("'Bobx' = a || 'x'"));
        assertEquals("(binary \"AND\" (binary \">=\" (column _ \"a\") (call \"||\" [(column _ \"b\") "
                + "(column _ \"c\")] false _)) (binary \"<=\" (column _ \"a\") (column _ \"d\")))",
                tree("a BETWEEN b || c AND d"));
    }

    @Test
    void testAnUnquotedNameIsReadByCodePoint() {
        // A Unicode letter or `_`, then letters, marks, numbers and `_`.
        assertEquals("(column _ \"_x\")", tree("_x"));
        assertEquals("(column _ \"größe\")", tree("größe"));
        assertEquals("(column _ \"x\u0303\")", tree("x\u0303"));
        assertEquals("(column _ \"\uD835\uDD18\u00B2\")", tree("\uD835\uDD18\u00B2"));
        assertEquals("(column \"t\" \"_ä1\")", tree("t._ä1"));
        assertEquals("(column _ \"first\")", tree("first"));
        assertEquals("(column _ \"LAST\")", tree("LAST"));
        assertEquals("SQL Parse Error at line 1, column 1: \"(\" expected",
                new SQLParser().expression("\u0303x").error().message());
    }

    /**
     * A keyword ends where a name would: a Unicode letter, mark or number after it continues the name, so
     * {@code noté} is a column, and {@code NOT é} with a space is still {@code NOT} of {@code é}.
     */
    @Test
    void testAKeywordContinuesIntoANonASCIILetter() {
        assertEquals("(column _ \"noté\")", tree("noté"));
        assertEquals("(column _ \"isé\")", tree("isé"));
        assertEquals("(column _ \"nullé\")", tree("nullé"));
        assertEquals("(column _ \"not\u0303\")", tree("not\u0303"));
        assertEquals("(unary \"NOT\" (column _ \"é\"))", tree("NOT é"));
        assertEquals("noté", assertInstanceOf(Column.class, first("SELECT noté FROM (SELECT 1 AS noté) q")).name());
        assertEquals(List.of("noté"), aliases("SELECT 1 AS noté"));
    }

    // DuckDB's builders are the literals they name; another function's argument names are ignored.
    @Test
    void testTheBuildersAreTheLiteralsAndNamedArguments() {
        assertEquals(tree("{'a': 1, 'B': x}"), tree("struct_pack(a := 1, B := x)"));
        assertEquals(tree("[1, 2]"), tree("list_value(1, 2)"));
        assertEquals(tree("[]"), tree("LIST_VALUE()"));
        assertEquals(tree("MAP {}"), tree("MAP()"));
        assertEquals("(call \"MAP\" [(column _ \"k\") (column _ \"v\")] false _)", tree("MAP(k, v)"));
        assertEquals(tree("upper('x')"), tree("upper(a := 'x')"));
        assertEquals("SQL Parse Error: Need named argument for struct pack, e.g. STRUCT_PACK(a := b)",
                new SQLParser().expression("struct_pack(a := 1, 2)").error().message());
        assertEquals("SQL Parse Error: Can't pack nothing into a struct", new SQLParser().expression("struct_pack()")
                .error().message());
    }

    @Test
    void testLEFTAndRIGHTNameFunctionsAndColumns() {
        // Neither word is reserved.
        assertEquals("(call \"left\" [(column _ \"s\") (literal int:2)] false _)", tree("left(s, 2)"));
        assertEquals("(call \"RIGHT\" [(column _ \"s\") (literal int:2)] false _)", tree("RIGHT(s, 2)"));
        assertEquals("(column _ \"left\")", tree("\"left\""));
        assertEquals("(column \"left\" \"x\")", tree("left.x"));
        assertEquals("(select false [(item (column _ \"left\") _) (item (column _ \"right\") _)] "
                + "[(named _ \"t\" _ false [])] _ [] _ [] _ _ [])",
                Trees.text(new SQLParser().parse("SELECT left, right FROM t").value()));
        // As clause words, neither is a table alias without AS: `t left JOIN u` is a LEFT JOIN.
        assertEquals("SQL Parse Error at line 1, column 17: end of input expected",
                new SQLParser().parse("SELECT * FROM t left").error().message());
    }

    @Test
    void testAReservedWordIsNamedOnlyWhereANameGoes() {
        // The reserved-word hint, after SELECT, DISTINCT, AS, BY, a comma or a dot.
        assertEquals("SQL Parse Error at line 1, column 17: \"(\" expected (reserved word FROM; to use it as a "
                + "name, quote it: \"from\")", new SQLParser().parse("SELECT DISTINCT from FROM t").error().message());
        // After a dot any word is a column, a keyword included; this one fails before the word, so no hint.
        assertEquals("(column \"t\" \"select\")", tree("t.select"));
        assertEquals("SQL Parse Error at line 1, column 10: end of input expected",
                new SQLParser().parse("SELECT * FROM (").error().message());
    }

    @Test
    void testAWholeNumberPastInt64IsADecimalThenADouble() {
        // A whole literal is an int64 while it fits, the lowest included, then a decimal, then a double.
        assertEquals("(literal int:-9223372036854775808)", tree("-9223372036854775808"));
        assertEquals("(literal int:-9223372036854775808)", tree("- (9223372036854775808)"));
        assertEquals("(literal int:9223372036854775807)", tree("00009223372036854775807"));
        assertEquals("(unary \"-\" (cast (literal \"9223372036854775809\") \"DECIMAL(19,0)\"))",
                tree("-9223372036854775809"));
        assertEquals("(cast (literal \"99999999999999999999999999999999999999\") \"DECIMAL(38,0)\")",
                tree("0099999999999999999999999999999999999999"));
        assertEquals("(literal double:1e+39)", tree("999999999999999999999999999999999999999"));
        // A type's precision is an int64; a LIMIT is an expression, so a whole literal there too.
        assertEquals("(select false [(item (literal int:1) _)] [] _ [] _ [] (cast (literal \"9223372036854775808\") "
                + "\"DECIMAL(19,0)\") _ [])",
                Trees.text(new SQLParser().parse("SELECT 1 LIMIT 9223372036854775808")
                        .value()));
    }

    @Test
    void testAnUnderscoreBetweenTwoDigitsSeparatesThem() {
        // `1_000_000` is one number, never 1 named _000_000.
        assertEquals("(literal int:1000000)", tree("1_000_000"));
        assertEquals("(cast (literal \"10.5\") \"DECIMAL(3,1)\")", tree("1_0.5"));
        assertEquals("(cast (literal \"1.0005\") \"DECIMAL(5,4)\")", tree("1.000_5"));
        assertEquals("(cast (literal \"999999999999999999999\") \"DECIMAL(21,0)\")",
                tree("99999999999999999999_9"));
        // Only one, and only between two digits: the rest is a name.
        assertEquals(List.of("__0"), aliases("SELECT 1__0"));
        assertEquals(List.of("_"), aliases("SELECT 1_"));
        assertEquals(List.of("e3"), aliases("SELECT 1_0e3"));
        assertEquals("(literal int:10)", Trees.text(first("SELECT 1_0e3")));
    }

    @Test
    void testADelimitedIdentifierIsNeverEmpty() {
        // `""` is refused, as DuckDB refuses it; a doubled quote inside still names one.
        assertEquals("SQL Parse Error at line 1, column 10: end of input expected",
                new SQLParser().parse("SELECT 1 AS \"\"").error().message());
        assertEquals("SQL Parse Error at line 1, column 10: end of input expected",
                new SQLParser().parse("SELECT 1 AS ``").error().message());
        assertEquals("SQL Parse Error at line 1, column 17: end of input expected",
                new SQLParser().parse("SELECT * FROM t AS \"\"").error().message());
        assertEquals(List.of("\""), aliases("SELECT 1 AS \"\"\"\""));
    }

    @Test
    void testPostfixISNULLAndNOTNULLAreNullTests() {
        // ISNULL and NOTNULL after an operand.
        assertEquals("(binary \"IS\" (column _ \"a\") (literal _))", tree("a ISNULL"));
        assertEquals("(binary \"IS NOT\" (column _ \"a\") (literal _))", tree("a notnull"));
        assertEquals("(binary \"IS\" (binary \"+\" (column _ \"a\") (literal int:1)) (literal _))",
                tree("a + 1 ISNULL"));
        assertEquals("(binary \"IS\" (binary \"IS\" (column _ \"a\") (literal _)) (literal true))",
                tree("a ISNULL IS TRUE"));
        assertEquals("(unary \"NOT\" (binary \"IS NOT\" (column _ \"a\") (literal _)))", tree("NOT a NOTNULL"));
        assertEquals(List.of("x"), aliases("SELECT a ISNULL x FROM t"));
        assertEquals("(column _ \"isnull\")", tree("isnull"));
    }

    @Test
    void testNOTFoldsIntoTheINOrEXISTSBeneathIt() {
        assertTrue(assertInstanceOf(Expression.In.class, where("NOT id IN (SELECT tid FROM u)")).negated());
        assertFalse(assertInstanceOf(Expression.In.class, where("NOT NOT id IN (1, 2)")).negated());
        assertTrue(assertInstanceOf(Expression.Exists.class, where("NOT EXISTS (SELECT 1)")).negated());
    }

    @Test
    void testEveryExpressionBuildsItsTreeOrFails() {
        final var parser = new SQLParser();
        final var misses = new ArrayList<String>();
        final var entries = Corpus.read("expressions.jsonl", Corpus.EXPRESSION);
        for (final var entry : entries) {
            final var result = parser.expression(entry.sql());
            final String actual;
            if (result.ok()) {
                actual = Trees.text(result.value());
            } else {
                assertEquals(Kind.INVALID, result.error().kind());
                actual = "error: " + result.error().message();
            }
            final var expected = entry.expected();
            if (!actual.equals(expected)) {
                misses.add(entry.sql() + "\n  expected: " + expected + "\n  actual: " + actual);
            }
        }
        assertEquals(332, entries.size());
        assertTrue(misses.isEmpty(), misses.size() + " differ:\n" + String.join("\n", misses));
    }

    /**
     * The nesting the check allows parses on a caller's thread whose stack is too small for it.
     */
    @Test
    void testTheDeepestNestingParsesOnASmallStack() throws InterruptedException {
        final var parsed = new AtomicReference<Result<Expression, ErrorDetails>>();
        final var thread = Thread.ofPlatform().stackSize(256L << 10).start(() -> parsed.set(new SQLParser()
                .expression("(".repeat(256) + "1" + ")".repeat(256))));
        thread.join();
        assertEquals("(literal int:1)", Trees.text(parsed.get().value()));
    }

    @Test
    void testTheDeepestNestingTheCheckAllowsParses() {
        final var parser = new SQLParser();
        final var parentheses = parser.expression("(".repeat(256) + "1" + ")".repeat(256));
        assertEquals("(literal int:1)", Trees.text(parentheses.value()));
        final var cases = parser.expression("CASE WHEN a THEN ".repeat(256) + "1" + " END".repeat(256));
        assertTrue(cases.ok());
        final var calls = parser.expression("f(".repeat(256) + "1" + ")".repeat(256));
        assertTrue(calls.ok());
    }
}
