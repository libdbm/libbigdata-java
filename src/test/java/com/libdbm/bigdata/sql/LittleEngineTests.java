package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end SQL cases taken from another query engine's planner tests: SQL with expected rows over CSV fixtures,
 * registered here as CSV files. Each case keeps its name and its expectation.
 *
 * <p>The {@code IS NULL query tests} over {@code users} read an in-memory table holding NULLs.
 *
 * <p>Left out: {@code testOuterJoin} and {@code testFunctionCall} (a bare {@code OUTER JOIN}, which standard SQL
 * does not have; the latter also expects {@code CONCAT} with a NULL to be NULL, where PostgreSQL and DuckDB skip the
 * NULL); the two {@code Performance tests} (timings over five rows); and {@code testFullOuterHashPath} (that
 * engine's planner internals).
 */
class LittleEngineTests {

    @TempDir
    Path directory;

    private SQLEngine engine;

    private static ListColumn text(final String name, final String... values) {
        return ok(ListColumn.of(name, DataType.STRING, Arrays.asList(values), true));
    }

    private static Object column(final List<Map<String, Object>> rows, final int index, final String name) {
        return rows.get(index).get(name);
    }

    private static List<Object> column(final List<Map<String, Object>> rows, final String name) {
        return rows.stream().map(row -> row.get(name)).toList();
    }

    /**
     * A number of any of the engine's types, as a double.
     */
    private static double number(final Object value) {
        return value instanceof Decimal decimal ? decimal.toDouble() : ((Number) value).doubleValue();
    }

    /**
     * The row whose {@code key} column holds {@code value}.
     */
    private static Map<String, Object> find(final List<Map<String, Object>> rows, final String key,
            final Object value) {
        return rows.stream().filter(row -> value.equals(row.get(key))).findFirst().orElseThrow();
    }

    @BeforeEach
    void setup() throws IOException {
        engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
        csv("employees", """
                id,name,age,department,salary
                1,Alice,28,Engineering,75000
                2,Bob,35,Sales,65000
                3,Charlie,42,Engineering,95000
                4,Diana,55,HR,70000
                5,Eve,23,Sales,45000
                6,Frank,67,Management,120000
                """);
        csv("status", """
                order_id,customer_id,amount,status,priority
                1,101,150.00,pending,1
                2,102,75.50,shipped,2
                3,103,250.00,delivered,1
                4,104,50.00,cancelled,3
                5,105,500.00,pending,1
                6,106,125.00,shipped,2
                """);
        csv("grades", """
                student_id,subject,grade,score
                1,Math,A,95
                2,Math,B,85
                3,Math,C,75
                4,Science,A,92
                5,Science,F,45
                6,English,B,88
                """);
        csv("people", """
                id,name,age,salary
                1,John,25,50000
                2,Jane,30,60000
                3,Bob,35,70000
                4,Alice,28,55000
                5,Charlie,40,80000
                """);
        csv("orders", """
                order_id,customer_id,product_id,quantity
                101,1,201,2
                102,2,202,1
                103,1,203,3
                104,3,201,1
                105,4,202,2
                """);
        csv("products", """
                product_id,name,price,category
                201,Laptop,1000,Electronics
                202,Mouse,25,Electronics
                203,Keyboard,75,Electronics
                1,Laptop,999.99,Electronics
                2,Book,,Books
                3,Phone,599.99,Electronics
                4,Notebook,5.99,Stationery
                5,Tablet,,Electronics
                6,Pen,1.99,Stationery
                """);
        ok(engine.register("users", ok(Table.of("users", List.of(
                ok(IntegerColumn.of("id", DataType.INT64, List.of(1L, 2L, 3L, 4L, 5L, 6L), false)),
                text("name", "Alice", "Bob", "Charlie", "Diana", "Eve", "Frank"),
                text("email", "alice@example.com", null, "charlie@example.com", "diana@example.com", null,
                        "frank@example.com"),
                text("phone", "555-1234", "555-5678", null, "555-9012", null, "555-3456"),
                text("city", "New York", "Boston", "San Francisco", null, null, "Chicago")),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING),
                        Field.of("email", DataType.STRING), Field.of("phone", DataType.STRING),
                        Field.of("city", DataType.STRING)))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private void csv(final String name, final String text) throws IOException {
        final var path = Files.writeString(directory.resolve(name + ".csv"), text).toAbsolutePath();
        ok(engine.register(name, Location.file(path.toString())));
    }

    private List<Map<String, Object>> rows(final String sql) {
        return ok(engine.execute(sql)).rows();
    }

    private List<String> names(final String sql) {
        return ok(engine.execute(sql)).schema().fields().stream().map(Field::name).toList();
    }

    // GROUP BY tests

    @Test
    void testGroupByWithCount() {
        assertFalse(rows("SELECT age, COUNT(*) FROM people GROUP BY age").isEmpty());
    }

    @Test
    void testGroupByWithSum() {
        assertFalse(rows("SELECT age, SUM(salary) FROM people GROUP BY age").isEmpty());
    }

    @Test
    void testGroupByWithAvg() {
        final var rows = rows("SELECT age, AVG(salary) AS avg_salary FROM people GROUP BY age ORDER BY age ASC");
        assertEquals(25L, column(rows, 0, "age"));
        assertEquals(50000.0, number(column(rows, 0, "avg_salary")), 0.01);
    }

    @Test
    void testGroupByWithMin() {
        assertFalse(rows("SELECT age, MIN(salary) FROM people GROUP BY age").isEmpty());
    }

    @Test
    void testGroupByWithMax() {
        assertFalse(rows("SELECT age, MAX(salary) FROM people GROUP BY age").isEmpty());
    }

    @Test
    void testGlobalAggregateCount() {
        assertEquals(List.of(Map.of("total", 5L)), rows("SELECT COUNT(*) as total FROM people"));
    }

    @Test
    void testGlobalAggregateSum() {
        final var rows = rows("SELECT SUM(salary) as total_salary FROM people");
        assertEquals(1, rows.size());
        assertEquals(315000.0, number(column(rows, 0, "total_salary")), 0.01);
    }

    @Test
    void testGlobalAggregateAvg() {
        final var rows = rows("SELECT AVG(age) as avg_age FROM people");
        assertEquals(1, rows.size());
        assertEquals(31.6, number(column(rows, 0, "avg_age")), 0.01);
    }

    @Test
    void testAggregateInArithmeticProjection() {
        final var rows = rows("SELECT department, SUM(salary) + 1000 AS adjusted_salary FROM employees "
                + "GROUP BY department");
        assertEquals(171000.0, number(find(rows, "department", "Engineering").get("adjusted_salary")), 0.01);
        assertEquals(111000.0, number(find(rows, "department", "Sales").get("adjusted_salary")), 0.01);
        assertEquals(71000.0, number(find(rows, "department", "HR").get("adjusted_salary")), 0.01);
    }

    @Test
    void testAggregateInCaseProjection() {
        final var rows = rows("SELECT department, CASE WHEN SUM(salary) > 100000 THEN 'over' ELSE 'under' END "
                + "AS salary_band FROM employees GROUP BY department");
        assertEquals(Map.of("Engineering", "over", "Sales", "over", "HR", "under", "Management", "over"),
                rows.stream().collect(Collectors.toMap(row -> row.get("department"), row -> row.get("salary_band"))));
    }

    @Test
    void testHavingWithoutProjection() {
        final var rows = rows("SELECT department FROM employees GROUP BY department HAVING COUNT(*) > 1");
        assertEquals(List.of("Engineering", "Sales"), column(rows, "department").stream().sorted().toList());
    }

    @Test
    void testGroupByColumnOrder() {
        assertEquals(List.of("total", "department"),
                names("SELECT SUM(salary) as total, department FROM employees GROUP BY department"));
    }

    @Test
    void testMultipleAggregatesColumnOrder() {
        assertEquals(List.of("max_sal", "department", "min_sal", "cnt"), names("SELECT MAX(salary) as max_sal, "
                + "department, MIN(salary) as min_sal, COUNT(*) as cnt FROM employees GROUP BY department"));
    }

    // JOIN tests

    @Test
    void testInnerJoin() {
        assertEquals(5, rows("SELECT p.name, o.order_id FROM people p INNER JOIN orders o ON p.id = o.customer_id")
                .size());
    }

    @Test
    void testJoinResidualPredicateIsApplied() {
        // people.id 5 matches employees.id 5, but 40 < 23 is false.
        final var rows = rows("SELECT p.id FROM people p JOIN employees e ON p.id = e.id AND p.age < e.age");
        assertEquals(List.of(1L, 2L, 3L, 4L), column(rows, "id"));
    }

    @Test
    void testLeftJoin() {
        // Charlie has no order.
        assertEquals(6, rows("SELECT p.name, o.order_id FROM people p LEFT JOIN orders o ON p.id = o.customer_id")
                .size());
    }

    @Test
    void testRightJoin() {
        assertEquals(5, rows("SELECT p.name, o.order_id FROM people p RIGHT JOIN orders o ON p.id = o.customer_id")
                .size());
    }

    @Test
    void testThreeTableJoin() {
        final var sql = "SELECT p.name as person_name, o.order_id, pr.name as product_name, pr.price FROM people p "
                + "INNER JOIN orders o ON p.id = o.customer_id INNER JOIN products pr ON o.product_id = pr.product_id";
        assertEquals(List.of("person_name", "order_id", "product_name", "price"), names(sql));
        final var rows = rows(sql);
        assertEquals(5, rows.size());
        assertEquals(List.of("John", 101L, "Laptop", new Decimal(BigInteger.valueOf(100000), 2)),
                List.copyOf(rows.getFirst().values()));
    }

    @Test
    void testThreeTableJoinWithFilters() {
        final var rows = rows("SELECT p.name as person_name, o.order_id, o.quantity, pr.product_id FROM people p "
                + "INNER JOIN orders o ON p.id = o.customer_id INNER JOIN products pr ON o.product_id = pr.product_id "
                + "WHERE p.age > 25 AND o.quantity > 1 AND pr.product_id < 203");
        assertEquals(List.of(Map.of("person_name", "Alice", "order_id", 105L, "quantity", 2L, "product_id", 202L)),
                rows);
    }

    // Complex query tests

    @Test
    void testComplexQueryWithJoinWhereOrderBy() {
        final var rows = rows("SELECT p.name, o.order_id, o.quantity FROM people p INNER JOIN orders o "
                + "ON p.id = o.customer_id WHERE p.age > 25 ORDER BY o.quantity DESC");
        assertEquals(List.of(2L, 1L, 1L), column(rows, "quantity"));
    }

    @Test
    void testComplexQueryWithGroupByHaving() {
        assertEquals(List.of(Map.of("customer_id", 1L, "order_count", 2L)), rows("SELECT customer_id, COUNT(*) as "
                + "order_count FROM orders GROUP BY customer_id HAVING COUNT(*) > 1"));
    }

    @Test
    void testComplexQueryWithAllClauses() {
        final var rows = rows("SELECT p.name, COUNT(o.order_id) as order_count FROM people p LEFT JOIN orders o "
                + "ON p.id = o.customer_id WHERE p.age >= 25 GROUP BY p.id, p.name HAVING COUNT(o.order_id) >= 1 "
                + "ORDER BY order_count DESC LIMIT 3");
        assertEquals(3, rows.size());
        assertEquals(Map.of("name", "John", "order_count", 2L), rows.getFirst());
    }

    // Edge cases

    @Test
    void testEmptyResultSet() {
        assertEquals(0, rows("SELECT * FROM people WHERE age > 100").size());
    }

    @Test
    void testLimitZero() {
        assertEquals(0, rows("SELECT * FROM people LIMIT 0").size());
    }

    @Test
    void testLimitGreaterThanRowCount() {
        assertEquals(5, rows("SELECT * FROM people LIMIT 100").size());
    }

    @Test
    void testAliasedTableAccess() {
        assertEquals(List.of("Jane", "Bob", "Alice", "Charlie"),
                column(rows("SELECT p.name, p.age FROM people p WHERE p.salary > 50000"), "name"));
    }

    @Test
    void testWildcardWithTableAlias() {
        // p.* in a select list.
        final var sql = "SELECT p.*, o.order_id FROM people p JOIN orders o ON p.id = o.customer_id";
        assertEquals(List.of("id", "name", "age", "salary", "order_id"), names(sql));
        assertEquals(5, rows(sql).size());
    }

    private void large() throws IOException {
        csv("large_table", "id,value\n" + IntStream.rangeClosed(1, 200).mapToObj(i -> i + ",value_" + i)
                .collect(Collectors.joining("\n")) + "\n");
    }

    @Test
    void testLargeResultSetWithoutLimit() throws IOException {
        large();
        final var rows = rows("SELECT * FROM large_table");
        assertEquals(200, rows.size());
        assertEquals(1L, column(rows, 0, "id"));
        assertEquals(200L, column(rows, 199, "id"));
    }

    @Test
    void testLargeResultSetWithLimit() throws IOException {
        large();
        assertEquals(150, rows("SELECT * FROM large_table LIMIT 150").size());
    }

    // Error handling tests

    @Test
    void testInvalidColumnName() {
        failsWith(engine.execute("SELECT invalid_column FROM people"), Kind.INVALID,
                "Unknown column: invalid_column");
    }

    @Test
    void testInvalidTableName() {
        failsWith(engine.execute("SELECT * FROM invalid_table"), Kind.MISSING, "Table not found: invalid_table");
    }

    // Basic SELECT statements

    @Test
    void testSimpleSelectAll() {
        final var rows = rows("SELECT * FROM people");
        assertEquals(5, rows.size());
        assertEquals(Map.of("id", 1L, "name", "John", "age", 25L, "salary", 50000L), rows.getFirst());
    }

    @Test
    void testSelectAllWithLimit() {
        assertEquals(3, rows("SELECT * FROM people LIMIT 3").size());
    }

    @Test
    void testSelectAllWithOffset() {
        // OFFSET alone.
        final var rows = rows("SELECT * FROM people OFFSET 2");
        assertEquals(3, rows.size());
        assertEquals(3L, rows.getFirst().get("id"));
    }

    @Test
    void testOffsetGreaterThanRowCount() {
        // OFFSET alone.
        assertEquals(0, rows("SELECT * FROM people OFFSET 100").size());
    }

    @Test
    void testSelectAllWithLimitAndOffset() {
        assertEquals(List.of(2L, 3L), column(rows("SELECT * FROM people LIMIT 2 OFFSET 1"), "id"));
    }

    // Column projection statements

    @Test
    void testSelectSpecificColumns() {
        final var rows = rows("SELECT name, age FROM people");
        assertEquals(5, rows.size());
        assertEquals(Map.of("name", "John", "age", 25L), rows.getFirst());
    }

    @Test
    void testSelectColumnWithAlias() {
        final var rows = rows("SELECT name AS full_name, age AS years FROM people");
        assertEquals(5, rows.size());
        assertEquals(Map.of("full_name", "John", "years", 25L), rows.getFirst());
    }

    // WHERE clause tests

    private List<Object> people(final String where) {
        return column(rows("SELECT * FROM people WHERE " + where), "name");
    }

    @Test
    void testWhereEquals() {
        assertEquals(List.of("John"), people("age = 25"));
    }

    @Test
    void testWhereGreaterThan() {
        assertEquals(List.of("Bob", "Charlie"), people("age > 30"));
    }

    @Test
    void testWhereLessThan() {
        assertEquals(List.of("John", "Alice"), people("salary < 60000"));
    }

    @Test
    void testWhereGreaterThanOrEqual() {
        assertEquals(List.of("Jane", "Bob", "Charlie"), people("age >= 30"));
    }

    @Test
    void testWhereLessThanOrEqual() {
        final var rows = rows("SELECT * FROM people WHERE age <= 30");
        assertEquals(List.of(1L, 2L, 4L), column(rows, "id"));
        assertEquals(List.of(25L, 30L, 28L), column(rows, "age"));
    }

    @Test
    void testWhereNotEquals() {
        assertEquals(4, people("age <> 25").size());
    }

    @Test
    void testWhereLikePrefix() {
        assertEquals(List.of("John", "Jane"), people("name LIKE 'J%'"));
    }

    @Test
    void testWhereLikeSuffix() {
        assertEquals(List.of("Jane", "Alice", "Charlie"), people("name LIKE '%e'"));
    }

    @Test
    void testWhereLikeContains() {
        assertEquals(List.of("Alice", "Charlie"), people("name LIKE '%li%'"));
    }

    @Test
    void testWhereLikeSingleChar() {
        assertEquals(List.of("John", "Jane"), people("name LIKE 'J___'"));
    }

    @Test
    void testWhereInStrings() {
        assertEquals(List.of("John", "Jane"), people("name IN ('John', 'Jane', 'Mike')"));
    }

    @Test
    void testWhereInNumbers() {
        assertEquals(List.of("John", "Jane", "Bob"), people("age IN (25, 30, 35)"));
    }

    @Test
    void testWhereInEmpty() {
        // An empty IN () list is a syntax error in SQL.
        failsWith(engine.execute("SELECT * FROM people WHERE age IN ()"), Kind.INVALID);
    }

    @Test
    void testWhereComplexWithLikeAndIn() {
        assertEquals(List.of("John", "Jane"), people("name LIKE 'J%' AND age IN (25, 30, 35)"));
    }

    // ORDER BY tests

    @Test
    void testOrderByAscending() {
        assertEquals(List.of(25L, 28L, 30L, 35L, 40L), column(rows("SELECT * FROM people ORDER BY age ASC"), "age"));
    }

    @Test
    void testOrderByDescending() {
        assertEquals(List.of(40L, 35L, 30L, 28L, 25L), column(rows("SELECT * FROM people ORDER BY age DESC"), "age"));
    }

    @Test
    void testOrderByMultipleColumns() {
        final var rows = rows("SELECT * FROM people ORDER BY age ASC, salary DESC");
        assertEquals(5, rows.size());
        assertEquals(25L, column(rows, 0, "age"));
    }

    @Test
    void testDistinctRemovesDuplicates() {
        assertEquals(4, rows("SELECT DISTINCT department FROM employees").size());
    }

    @Test
    void testDistinctMultiColumn() {
        // Every (department, age) pair is distinct.
        assertEquals(6, rows("SELECT DISTINCT department, age FROM employees").size());
    }

    @Test
    void testNoDistinctKeepsDuplicates() {
        assertEquals(6, rows("SELECT department FROM employees").size());
    }

    @Test
    void testWhereEqualsNullReturnsZero() {
        // '= NULL' is UNKNOWN in three-valued logic, so it matches no row.
        assertEquals(0, rows("SELECT id FROM users WHERE email = NULL").size());
    }

    @Test
    void testUnqualifiedColumnWithAlias() {
        assertEquals(5, rows("SELECT name FROM people p").size());
    }

    @Test
    void testOrderByAggregateNotInSelect() {
        final var rows = rows("SELECT department FROM employees GROUP BY department ORDER BY COUNT(*) DESC");
        assertEquals(4, rows.size());
        // Engineering and Sales tie at 2, HR and Management at 1.
        assertEquals(List.of("Engineering", "Sales"),
                column(rows, "department").subList(0, 2).stream().sorted().toList());
    }

    // CASE Expression Tests

    @Test
    void testSimpleCaseExpression() {
        final var rows = rows("SELECT name, CASE department WHEN 'Engineering' THEN 'Tech' WHEN 'Sales' THEN "
                + "'Business' ELSE 'Other' END AS dept_category FROM employees");
        assertEquals(List.of("Tech", "Business", "Tech", "Other", "Business", "Other"),
                column(rows, "dept_category"));
    }

    @Test
    void testSearchedCaseWithNumericComparisons() {
        final var rows = rows("SELECT name, age, CASE WHEN age < 30 THEN 'Young' WHEN age >= 30 AND age < 50 THEN "
                + "'Middle' WHEN age >= 50 THEN 'Senior' END AS age_group FROM employees");
        assertEquals(List.of("Young", "Middle", "Middle", "Senior", "Young", "Senior"), column(rows, "age_group"));
    }

    @Test
    void testCaseWithNumericResults() {
        final var rows = rows("SELECT name, salary, CASE department WHEN 'Engineering' THEN salary * 1.1 WHEN "
                + "'Sales' THEN salary * 1.05 ELSE salary END AS adjusted_salary FROM employees");
        assertEquals(75000L, column(rows, 0, "salary"));
        assertEquals(82500.0, number(column(rows, 0, "adjusted_salary")), 0.01);
        assertEquals(65000L, column(rows, 1, "salary"));
        assertEquals(68250.0, number(column(rows, 1, "adjusted_salary")), 0.01);
    }

    @Test
    void testCaseInWhereClause() {
        final var rows = rows("SELECT name, department FROM employees WHERE CASE WHEN department = 'Engineering' "
                + "THEN salary > 80000 WHEN department = 'Sales' THEN salary > 50000 ELSE salary > 100000 END");
        assertEquals(List.of("Bob", "Charlie", "Frank"), column(rows, "name"));
    }

    @Test
    void testCaseWithNullHandling() throws IOException {
        csv("null_data", """
                id,value,category
                1,100,A
                2,,B
                3,200,
                4,,
                """);
        final var rows = rows("SELECT id, CASE WHEN value IS NULL THEN 'No value' ELSE 'Has value' END AS "
                + "value_status, CASE category WHEN NULL THEN 'NULL category' ELSE category END AS cat_status "
                + "FROM null_data");
        assertEquals(List.of("Has value", "No value", "Has value", "No value"), column(rows, "value_status"));
    }

    @Test
    void testNestedCaseExpressions() {
        final var rows = rows("SELECT order_id, amount, status, CASE status WHEN 'pending' THEN CASE WHEN amount > "
                + "200 THEN 'High Priority Pending' ELSE 'Normal Pending' END WHEN 'shipped' THEN 'In Transit' ELSE "
                + "'Completed' END AS detailed_status FROM status ORDER BY order_id ASC");
        assertEquals(List.of("Normal Pending", "In Transit", "Completed", "Completed", "High Priority Pending",
                "In Transit"), column(rows, "detailed_status"));
    }

    @Test
    void testCaseGradeConversion() {
        final var rows = rows("SELECT student_id, subject, grade, CASE grade WHEN 'A' THEN 4.0 WHEN 'B' THEN 3.0 "
                + "WHEN 'C' THEN 2.0 WHEN 'D' THEN 1.0 ELSE 0.0 END AS gpa_points FROM grades");
        assertEquals(List.of(4.0, 3.0, 2.0, 4.0, 0.0, 3.0),
                column(rows, "gpa_points").stream().map(LittleEngineTests::number).toList());
    }

    @Test
    void testCaseInOrderBy() {
        final var rows = rows("SELECT name, department FROM employees ORDER BY CASE department WHEN 'Management' "
                + "THEN 1 WHEN 'Engineering' THEN 2 WHEN 'Sales' THEN 3 ELSE 4 END ASC");
        assertEquals(List.of("Frank", "Alice", "Charlie", "Bob", "Eve", "Diana"), column(rows, "name"));
    }

    @Test
    void testCaseWithStringOperations() {
        final var rows = rows("SELECT name, CASE WHEN name LIKE 'A%' THEN 'Starts with A' WHEN name LIKE '%e' THEN "
                + "'Ends with e' ELSE 'Other' END AS name_pattern FROM employees");
        assertEquals(List.of("Starts with A", "Other", "Ends with e"), column(rows, "name_pattern").subList(0, 3));
    }

    @Test
    void testCaseWithAggregation() {
        final var rows = rows("SELECT department, COUNT(CASE WHEN age < 30 THEN 1 END) AS young_count, "
                + "COUNT(CASE WHEN age >= 30 AND age < 50 THEN 1 END) AS middle_count, "
                + "COUNT(CASE WHEN age >= 50 THEN 1 END) AS senior_count FROM employees GROUP BY department");
        assertEquals(Map.of("department", "Engineering", "young_count", 1L, "middle_count", 1L, "senior_count", 0L),
                find(rows, "department", "Engineering"));
    }

    // IS NULL query tests, over the in-memory users table

    @Test
    void testIsNullBasicFiltering() {
        final var rows = rows("SELECT id, name, email FROM users WHERE email IS NULL");
        assertEquals(List.of(2L, 5L), column(rows, "id"));
        assertEquals(List.of("Bob", "Eve"), column(rows, "name"));
        assertNull(column(rows, 0, "email"));
        assertNull(column(rows, 1, "email"));
    }

    @Test
    void testIsNotNullFiltering() {
        final var rows = rows("SELECT id, name, phone FROM users WHERE phone IS NOT NULL");
        assertEquals(List.of("Alice", "Bob", "Diana", "Frank"), column(rows, "name"));
        assertTrue(rows.stream().allMatch(row -> row.get("phone") != null));
    }

    @Test
    void testMultipleIsNullConditions() {
        // Only Eve has neither an email nor a city.
        assertEquals(List.of("Eve"), column(rows("SELECT id, name FROM users WHERE email IS NULL AND city IS NULL"),
                "name"));
    }

    @Test
    void testIsNullWithOr() {
        assertEquals(List.of("Bob", "Charlie", "Eve"),
                column(rows("SELECT id, name FROM users WHERE email IS NULL OR phone IS NULL"), "name"));
    }

    @Test
    void testCountWithNullValues() {
        final var rows = rows("SELECT 'all' as grp, COUNT(*) AS total_count, COUNT(email) AS email_count, "
                + "COUNT(phone) AS phone_count, COUNT(city) AS city_count FROM users GROUP BY 'all'");
        // COUNT(*) counts every row, COUNT(column) the non-null values.
        assertEquals(List.of(Map.of("grp", "all", "total_count", 6L, "email_count", 4L, "phone_count", 4L,
                "city_count", 4L)), rows);
    }

    @Test
    void testCountGroupByWithNulls() {
        final var rows = rows("SELECT category, COUNT(*) AS total_products, COUNT(price) AS priced_products "
                + "FROM products GROUP BY category");
        final var electronics = find(rows, "category", "Electronics");
        assertEquals(6L, electronics.get("total_products"));
        assertEquals(5L, electronics.get("priced_products"));
    }

    @Test
    void testIsNullInCase() {
        final var rows = rows("SELECT name, CASE WHEN price IS NULL THEN 'Price not set' ELSE "
                + "CONCAT('Priced at $', price) END AS price_status FROM products");
        assertEquals(9, rows.size());
        for (final var row : rows) {
            final var status = (String) row.get("price_status");
            if (List.of("Book", "Tablet").contains(row.get("name"))) {
                assertEquals("Price not set", status);
            } else {
                assertTrue(status.startsWith("Priced at $"), status);
            }
        }
        // A decimal reads as text at its scale.
        assertEquals("Priced at $999.99", column(rows, 3, "price_status"));
    }

    @Test
    void testIsNullInSelectExpressions() {
        final var rows = rows("SELECT name, email IS NULL AS no_email, phone IS NOT NULL AS has_phone FROM users");
        assertEquals(List.of(false, true, false, false, true, false), column(rows, "no_email"));
        assertEquals(List.of(true, true, false, true, false, true), column(rows, "has_phone"));
    }

    // Aggregate discovery and FULL OUTER planning

    @Test
    void testAggregateInArithmetic() {
        final var rows = rows("SELECT SUM(quantity) + 1 AS total FROM orders");
        assertEquals(1, rows.size());
        assertEquals(10.0, number(column(rows, 0, "total")), 0.001);
    }

    @Test
    void testAggregateInHavingIn() {
        assertEquals(List.of("Electronics", "Stationery"), column(rows("SELECT category, COUNT(*) AS c FROM products "
                + "GROUP BY category HAVING COUNT(*) IN (2, 6)"), "category"));
    }

    @Test
    void testCountEmptyTable() {
        ok(engine.register("empty", ok(Table.of("empty", List.of(ok(IntegerColumn.of("id", DataType.INT64,
                List.of(), false))), new Schema(List.of(Field.of("id", DataType.INT64, false)))))));
        assertEquals(List.of(Map.of("c", 0L)), rows("SELECT COUNT(*) AS c FROM empty"));
    }

    @Test
    void testFullOuterEquiJoin() {
        final var rows = rows("SELECT p.name, o.order_id FROM people p FULL OUTER JOIN orders o "
                + "ON p.id = o.customer_id");
        // Five matched orders, and one person with none.
        assertEquals(6, rows.size());
        assertEquals(1, rows.stream().filter(row -> row.get("order_id") == null).count());
    }

    // Common table expression tests

    @Test
    void testQualifiedColumn() {
        assertEquals(List.of("Jane", "Bob", "Charlie"), column(rows("WITH adults AS (SELECT id, name FROM people "
                + "WHERE age >= 30) SELECT adults.name FROM adults"), "name"));
    }

    @Test
    void testRenamedSelfJoin() {
        assertEquals(5, rows("WITH p (pid, pname) AS (SELECT id, name FROM people) SELECT a.pname FROM p a "
                + "JOIN p b ON a.pid = b.pid").size());
    }

    @Test
    void testColumnList() {
        final var rows = rows("WITH cheap (n, p) AS (SELECT name, price FROM products WHERE price < 10) "
                + "SELECT cheap.n, cheap.p FROM cheap");
        assertEquals(List.of("Notebook", "Pen"), column(rows, "n"));
    }
}
