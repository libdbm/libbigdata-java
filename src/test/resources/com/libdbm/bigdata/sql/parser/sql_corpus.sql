-- Differential corpus of SQL correctness cases. Tables: `t` and `u` of the correctness
-- tests. Entries are separated by `;;` lines and tagged `-- SQL-nn[letter]: description`,
-- with optional `-- known:` and `-- extensions:` header lines. `CTL-nn` entries are
-- controls: they show that the comparison reports agreement, not only differences. Repros that need files (SQL-02,
-- SQL-15, SQL-25, SQL-26, SQL-28) are covered by the format tests instead.
--
-- Deliberate deviations: the engine answers differently from DuckDB on purpose.
--   SQL-04b, SQL-04c, SQL-04e: D3/D4, no implicit bool/number or string-column coercion
--   SQL-06c: D10, ASOF JOIN is not supported, and fails to parse
--   SQL-31e: D3, int UNION ALL string is rejected (Postgres), DuckDB gives VARCHAR
--   SQL-46c: D1, a quoted identifier matches exactly
--   SQL-48a to SQL-48d: D9, division and modulo by zero raise an error (Postgres)
-- deviations: SQL-04b, SQL-04c, SQL-04e, SQL-06c, SQL-31e, SQL-46c, SQL-48a, SQL-48b, SQL-48c, SQL-48d
--   R-68h, R-68i: SET and UNSET TBLPROPERTIES (Spark's clauses, which DuckDB 1.5.5 does not parse) are
--   UNSUPPORTED on an in-memory table; they change a Delta or Iceberg table's properties
--   R-68l: DEFAULT on an added column is UNSUPPORTED, as Dart refuses it; DuckDB 1.5.5 fills the rows with it
-- deviations: R-68h, R-68i, R-68l
;;
-- CTL-01: a filter on a column outside the projection
SELECT name
FROM t
WHERE age > 25
ORDER BY id
;;
-- CTL-02: three-valued logic with NULL
SELECT id, age > 25 AND salary > 1000, age > 25 OR dept = 'HR', NOT (age > 25)
FROM t
ORDER BY id
;;
-- CTL-03: NOT IN over a subquery holding NULL matches nothing
SELECT id
FROM t
WHERE id NOT IN (SELECT tid FROM u)
ORDER BY id
;;
-- CTL-04: aggregates skip NULLs; the global aggregate of no rows is one row
SELECT COUNT(*), COUNT(age), SUM(age), MIN(name), MAX(salary)
FROM t
WHERE id < 100
;;
-- CTL-05: GROUP BY treats NULL as one group
SELECT dept, COUNT(*)
FROM t
GROUP BY dept
ORDER BY dept NULLS FIRST
;;
-- CTL-06: LEFT JOIN pads unmatched rows, NULL keys never match
SELECT t.id, u.amount
FROM t
         LEFT JOIN u ON t.id = u.tid
ORDER BY t.id, u.amount
;;
-- CTL-07: integer division and modulo
SELECT 7 / 2, -7 % 3, 7.0 / 2
;;
-- CTL-08: LIKE with regex metacharacters in the data
SELECT id
FROM t
WHERE name LIKE '_o%'
ORDER BY id
;;
-- CTL-09: an empty global aggregate
SELECT COUNT(*), SUM(age)
FROM t
WHERE id > 100
;;
-- CTL-10: UNION removes duplicates, NULLs compare equal
SELECT dept
FROM t
UNION
SELECT dept
FROM t
;;
-- SQL-01a: COALESCE mixing a number and a string is rejected
SELECT id
FROM t
WHERE COALESCE(age, 'none') > '25'
ORDER BY id
;;
-- SQL-01b: CASE mixing a number and a string is rejected
SELECT id
FROM t
WHERE CASE WHEN age > 0 THEN age ELSE 'n' END > '25'
ORDER BY id
;;
-- SQL-03: mixed DISTINCT and plain aggregates over a derived table
SELECT COUNT(DISTINCT x), SUM(y)
FROM (SELECT age AS x, salary AS y FROM t) s
;;
-- SQL-04a: a string literal against a boolean is read as a boolean
SELECT 'true' = TRUE
;;
-- SQL-04b: boolean against integer
SELECT TRUE = 1
;;
-- SQL-04c: boolean expression against integer in WHERE
SELECT id
FROM t
WHERE (age > 25) = 1
ORDER BY id
;;
-- SQL-04d: date against integer
SELECT DATE '2024-01-01' = 1
;;
-- SQL-04e: string column against a DATE literal
WITH s AS (SELECT '2024-01-05' AS v)
SELECT v
FROM s
WHERE v = DATE '2024-01-05'
;;
-- SQL-05: NOT of a number
SELECT id
FROM t
WHERE NOT (age - 30)
ORDER BY id
;;
-- SQL-06a: ANTI JOIN keeps the left rows with no match
SELECT id
FROM t ANTI
         JOIN u ON age > tid
ORDER BY id
;;
-- SQL-06b: SEMI JOIN keeps the left rows with a match, left columns only
SELECT *
FROM t SEMI
         JOIN u ON age > tid
ORDER BY id
;;
-- SQL-06d: an equality ANTI JOIN keeps a NULL key, as NOT EXISTS does
SELECT id, name
FROM t ANTI
         JOIN u ON t.id = u.tid
ORDER BY id, name
;;
-- SQL-06e: SEMI JOIN USING, with a filter above it
SELECT id
FROM t SEMI
         JOIN u USING (id)
WHERE age > 20
ORDER BY id
;;
-- SQL-06c: ASOF JOIN must not run as an inner join
SELECT name, tid
FROM t ASOF
         JOIN u ON age >= tid
ORDER BY name, tid
;;
-- SQL-07: ORDER BY a qualified column selected under an alias
SELECT a.age, b.age AS q
FROM t a
         JOIN t b ON a.id = b.id + 1
ORDER BY b.age
;;
-- SQL-08: ORDER BY a qualified group key
SELECT a.dept, b.dept
FROM t a
         JOIN t b ON a.id = b.id + 1
GROUP BY a.dept, b.dept
ORDER BY b.dept DESC, a.dept
;;
-- SQL-09a: unknown qualifier in a grouped query
SELECT zz.dept
FROM t
GROUP BY dept
;;
-- SQL-09b: unknown qualifier in a DISTINCT ORDER BY
SELECT DISTINCT dept
FROM t
ORDER BY zz.dept
;;
-- SQL-10: a SELECT alias inside an ORDER BY expression means the input column
SELECT age AS id, name
FROM t
ORDER BY id + 0
;;
-- SQL-11: USING join keeps the key when the key types differ
SELECT id, tag
FROM t
         RIGHT JOIN u USING (id)
ORDER BY id
;;
-- SQL-12a: a qualified USING column keeps its own side's values
SELECT v.id
FROM (SELECT tid AS id FROM u) v
         FULL JOIN t USING (id)
ORDER BY v.id
;;
-- SQL-12b: the preserved side's qualified USING column
SELECT t.id AS a
FROM t
         RIGHT JOIN (SELECT tid AS id FROM u) x USING (id)
ORDER BY a
;;
-- SQL-12c: the right side's qualified USING column
SELECT a.id, b.id
FROM t a
         LEFT JOIN t b USING (id)
ORDER BY a.id
;;
-- SQL-12d: a later table's column with the USING key's name is listed
SELECT *
FROM (SELECT 1 AS id) a
         JOIN (SELECT 1 AS id) b USING (id)
         CROSS JOIN (SELECT 9 AS id) c
;;
-- SQL-12e: USING keys whose names differ in case are one column
SELECT *
FROM (SELECT 1 AS id) a
         JOIN (SELECT 1 AS ID) b USING (id)
;;
-- SQL-13a: a CTE column list keeps DECIMAL scale
WITH c(a) AS (SELECT CAST(salary AS DECIMAL(10, 2)) FROM t WHERE id = 3)
SELECT a
FROM c
;;
-- SQL-13b: a filter over the relabelled DECIMAL column
WITH c(a) AS (SELECT CAST(salary AS DECIMAL(10, 2)) FROM t)
SELECT COUNT(*)
FROM c
WHERE a > 1000
;;
-- SQL-14: an outer CTE does not leak into a view body
CREATE VIEW v AS
SELECT id
FROM t
WHERE id < 3;
WITH t AS (SELECT 999 AS id)
SELECT *
FROM v
ORDER BY id
;;
-- SQL-16a: a hash join on NaN keys
SELECT COUNT(*)
FROM t a
         JOIN t b ON CAST('NaN' AS DOUBLE) * a.id = CAST('NaN' AS DOUBLE) * b.id
;;
-- SQL-16b: IN with NaN
SELECT COUNT(*)
FROM (SELECT CAST('NaN' AS DOUBLE) * id AS y FROM t) a
WHERE y IN (SELECT CAST('NaN' AS DOUBLE) * id AS z FROM t WHERE id = 1)
;;
-- SQL-16c: NOT IN with NaN
SELECT COUNT(*)
FROM (SELECT CAST('NaN' AS DOUBLE) * id AS y FROM t WHERE id < 3) a
WHERE y NOT IN (SELECT CAST('NaN' AS DOUBLE) * id AS z FROM t WHERE id = 1)
;;
-- SQL-17: -0.0 and 0.0 tie in ORDER BY
WITH v AS (SELECT CAST('0.0' AS DOUBLE) AS y, 1 AS i
           UNION ALL
           SELECT CAST('-0.0' AS DOUBLE), 2
           UNION ALL
           SELECT CAST('0.0' AS DOUBLE), 3)
SELECT i
FROM v
ORDER BY y, i
;;
-- SQL-18a: strings sort by code point
WITH v AS (SELECT 'ｱ' AS k UNION ALL SELECT '𝄞' UNION ALL SELECT 'a')
SELECT k
FROM v
ORDER BY k
;;
-- SQL-18b: MAX by code point
WITH v AS (SELECT 'ｱ' AS k UNION ALL SELECT '𝄞' UNION ALL SELECT 'a')
SELECT MAX(k)
FROM v
;;
-- SQL-18c: > by code point
WITH v AS (SELECT 'ｱ' AS k UNION ALL SELECT '𝄞' UNION ALL SELECT 'a')
SELECT k
FROM v
WHERE k > 'ｱ'
;;
-- SQL-19a: boolean to number
SELECT CAST(TRUE AS BIGINT), CAST(FALSE AS DOUBLE)
;;
-- SQL-19b: counting matches with SUM(CAST(cond AS INTEGER))
SELECT SUM(CAST(age > 25 AS INTEGER))
FROM t
;;
-- SQL-19c: boolean to DECIMAL
SELECT CAST(TRUE AS DECIMAL(3, 0))
;;
-- SQL-20a: date to VARCHAR
SELECT CAST(DATE '2024-01-15' AS VARCHAR)
;;
-- SQL-20b: CONCAT with a date
SELECT CONCAT('d', DATE '2024-01-15')
;;
-- SQL-20c: timestamp to VARCHAR
SELECT CAST(TIMESTAMP '2024-01-15 10:30:00' AS VARCHAR)
;;
-- SQL-21a: CONCAT with a DECIMAL literal
SELECT CONCAT('v', 1.5)
;;
-- SQL-21b: CONCAT with a DECIMAL column
SELECT CONCAT('x', CAST(salary AS DECIMAL(10, 2)))
FROM t
WHERE id = 3
;;
-- SQL-22a: exact ROUND of a DECIMAL
SELECT ROUND(1.005, 2)
;;
-- SQL-22b: exact ROUND of a long DECIMAL
SELECT ROUND(1234567890123456.785, 2)
;;
-- SQL-22c: exact ABS of a DECIMAL
SELECT ABS(-12345678901234567.25)
;;
-- SQL-22d: exact FLOOR of a DECIMAL
SELECT FLOOR(12345678901234567890.5)
;;
-- SQL-23: out-of-range CAST to BIGINT is an error
SELECT CAST(1e19 AS BIGINT)
;;
-- SQL-24a: CAST to DECIMAL rounds
SELECT CAST(1.239 AS DECIMAL(4, 2))
;;
-- SQL-24b: CAST of a DOUBLE column to DECIMAL(10,0) rounds
SELECT CAST(salary AS DECIMAL(10, 0))
FROM t
WHERE id = 3
;;
-- SQL-24c: CAST to DECIMAL checks the precision
SELECT CAST(12345 AS DECIMAL(4, 0))
;;
-- SQL-27: SELECT * with GROUP BY is rejected
SELECT *
FROM t
GROUP BY dept
;;
-- SQL-29a: bare GROUP BY over a join
SELECT dept, COUNT(*)
FROM t
         JOIN u ON t.id = u.tid
GROUP BY dept
ORDER BY dept
;;
-- SQL-29b: mixed DISTINCT and plain aggregates over a join
SELECT COUNT(DISTINCT tag), COUNT(*)
FROM t
         JOIN u ON t.id = u.tid
;;
-- SQL-30a: ORDER BY a qualified column selected under an alias
SELECT t.id AS x
FROM t
ORDER BY t.id
;;
-- SQL-30b: ORDER BY a qualified column after a join renamed it
SELECT t.id, u.id
FROM t
         JOIN u ON t.id = u.tid
ORDER BY u.id
;;
-- SQL-31a: DOUBLE UNION ALL DECIMAL literal
SELECT salary AS x
FROM t
UNION ALL
SELECT 0.1
;;
-- SQL-31b: DOUBLE aggregate UNION ALL DECIMAL aggregate
SELECT SUM(salary) AS s
FROM t
UNION ALL
SELECT SUM(age) AS s
FROM t
;;
-- SQL-31c: DATE UNION ALL TIMESTAMP
SELECT DATE '2024-01-01' AS d
UNION ALL
SELECT TIMESTAMP '2024-01-01 10:00:00'
;;
-- SQL-31d: CASE mixing a DOUBLE and a DECIMAL literal
SELECT CASE WHEN id = 1 THEN salary * 1e308 ELSE 0.1 END
FROM t
ORDER BY id
;;
-- SQL-31e: integer UNION ALL string
SELECT id AS k
FROM t
UNION ALL
SELECT 'x' AS k
;;
-- SQL-31f: a VALUES column keeps the scale of computed decimal cells
SELECT *
FROM VALUES(1.1 + 0.2), (2.3 + 0.4) v
;;
-- SQL-32: a comment after a final string literal
SELECT id
FROM t
WHERE name = 'Bob' -- c
;;
-- SQL-33: a trailing semicolon
SELECT 1;
;;
-- SQL-34a: a qualified star
SELECT t.*
FROM t
WHERE id = 1
;;
-- SQL-34b: a star followed by a column
SELECT *, id
FROM t
WHERE id = 1
;;
-- SQL-34c: a column followed by a star
SELECT t.id, *
FROM t
WHERE id = 1
;;
-- SQL-35: NOT before an IN subquery
SELECT id
FROM t
WHERE NOT id IN (SELECT tid FROM u WHERE tid IS NOT NULL)
ORDER BY id
;;
-- SQL-36a: an identifier starting with an underscore
SELECT _x
FROM (SELECT 1 AS "_x") s
;;
-- SQL-36b: a non-ASCII identifier
SELECT größe
FROM (SELECT 1 AS "größe") s
;;
-- SQL-36c: LEFT as a function name
SELECT left ('abc', 2)
;;
-- SQL-37: || concatenation
SELECT 'a' || 'b'
;;
-- SQL-38a: repeated sign [SQL:DA-26]
SELECT - -1
;;
-- SQL-38b: repeated NOT [SQL:DA-26]
SELECT id
FROM t
WHERE NOT NOT age > 20
ORDER BY id
;;
-- SQL-38c: IS NULL followed by a comparison [SQL:DA-26]
SELECT age IS NULL = false
FROM t
WHERE id = 1
;;
-- SQL-39a: OFFSET without LIMIT
SELECT id
FROM t
ORDER BY id
OFFSET 3
;;
-- SQL-39b: OFFSET before LIMIT
SELECT id
FROM t
ORDER BY id
OFFSET 1 LIMIT 2
;;
-- SQL-40: nested block comments
SELECT 10 /* a /* b */ * 2 */
;;
-- SQL-41a: the int64 minimum literal
SELECT -9223372036854775808
;;
-- SQL-41b: a literal beyond int64
SELECT 9223372036854775808
;;
-- SQL-42: a repeated GROUP BY item
SELECT dept
FROM t
GROUP BY dept, dept
ORDER BY dept
;;
-- SQL-43: a bare outer column in a correlated subquery
SELECT id
FROM t
WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id AND amount < age)
ORDER BY id
;;
-- SQL-44: a CTE column list shorter than the column count [SQL:DA-25]
WITH c(a) AS (SELECT id, name FROM t)
SELECT a, name
FROM c
ORDER BY a
;;
-- SQL-45: SELECT * over a derived join with shared column names
SELECT *
FROM (SELECT *
      FROM t
               JOIN u ON t.id = u.tid) s
WHERE amount > 6
;;
-- SQL-46a: unquoted identifiers ignore case
SELECT ID
FROM t
WHERE Id = 1
;;
-- SQL-46b: an unquoted qualifier ignores case
SELECT T.id
FROM t
WHERE id = 1
;;
-- SQL-46c: a quoted identifier matches exactly
SELECT "ID"
FROM t
WHERE id = 1
;;
-- SQL-47: a column alias without AS
SELECT name n
FROM t
WHERE id = 1
;;
-- SQL-48a: integer division by zero
SELECT 7 / 0
;;
-- SQL-48b: integer modulo by zero
SELECT 7 % 0
;;
-- SQL-48c: decimal division by zero
SELECT 7.5 / 0
;;
-- SQL-48d: float division by zero
SELECT CAST(7 AS DOUBLE) / 0
;;
-- SQL-48e: a NULL divisor still gives NULL
SELECT 7 / NULL
;;
-- SIMP-02: an IN list over a group key
SELECT (id % 2) IN (0) AS e, COUNT(*) AS c
FROM t
GROUP BY id % 2
ORDER BY e
;;
-- SIMP-03: a set-operation branch over a join keeps its qualifiers
SELECT 1 AS x, 2 AS y
UNION ALL
SELECT *
FROM (SELECT 1 AS id) c
         JOIN (SELECT 1 AS id) d ON c.id = d.id
;;
-- SIMP-04: a DISTINCT aggregate over a join keeps its qualifiers
SELECT a.dept, COUNT(DISTINCT b.age) AS d, COUNT(*) AS c
FROM t a
         JOIN t b ON a.id = b.id
GROUP BY a.dept
ORDER BY a.dept NULLS LAST
;;
-- SIMP-06: a decimal set operation with NULL keeps its scale
SELECT CAST('12.34' AS DECIMAL(10, 2)) AS d
UNION ALL
SELECT NULL
;;
-- SIMP-07: a correlated subquery's inner column inside an IN list
SELECT id
FROM t
WHERE id IN (SELECT tid FROM u WHERE u.amount IN (t.age, 5.0))
ORDER BY id
;;
-- SIMP-08: an IN expression as both select item and group key (A-02)
SELECT (age) IN (-1) AS x
FROM t
GROUP BY (age) IN (-1)
ORDER BY x NULLS LAST
;;
-- SIMP-09: ORDER BY an IN over a group key
SELECT COUNT(*) AS c
FROM t
GROUP BY dept
ORDER BY dept IN ('Eng'), c
;;
-- SIMP-10a: an unknown function is rejected at planning, with no row to evaluate (A-07)
SELECT FOO(id)
FROM t
WHERE id > 100
;;
-- SIMP-10b: too many arguments are rejected (A-07)
SELECT UPPER('x', 2, 3)
;;
-- SIMP-10c: too few arguments are rejected (A-07)
SELECT SQRT()
;;
-- SIMP-11a: MOD is % over integers, negatives, floats and NULL
SELECT MOD(id, 3), MOD(-id, 3), MOD(id, -3), MOD(salary, 7), MOD(age, NULL)
FROM t
ORDER BY id
;;
-- SIMP-11b: MOD over a decimal stays exact
SELECT MOD(7.25, 2), MOD(-7.5, 2.25)
;;
-- SIMP-12a: a comma join with a derived table's qualifier
SELECT s.id, u.tid
FROM (SELECT id FROM t) s,
     u
WHERE s.id = u.tid
ORDER BY s.id, u.tid
;;
-- SIMP-12b: a comma join with unquoted names in another case
SELECT T.ID
FROM t,
     u
WHERE T.ID = U.TID
ORDER BY T.ID
;;
-- SIMP-13a: an unreferenced CTE is never run (A-05)
WITH x AS (SELECT 1 / 0 AS z)
SELECT 1 AS one
;;
-- SIMP-13b: a filter and LIMIT on a single-use CTE
WITH c AS (SELECT id, name FROM t)
SELECT name
FROM c
WHERE id > 1
ORDER BY id LIMIT 2
;;
-- SIMP-13c: a CTE referenced twice
WITH c AS (SELECT id FROM t WHERE id < 4)
SELECT x.id, y.id
FROM c x
         JOIN c y ON x.id = y.id
ORDER BY x.id
;;
-- SIMP-14a: a CTE read twice from inside another CTE
WITH c AS (SELECT id FROM t WHERE id < 4),
     d AS (SELECT x.id
           FROM c x
                    JOIN c y ON x.id = y.id)
SELECT id
FROM d
ORDER BY id
;;
-- SIMP-14b: a CTE named as a table, read twice
WITH t AS (SELECT id FROM u WHERE id > 101)
SELECT x.id, y.id
FROM t x,
     t y
WHERE x.id <= y.id
ORDER BY x.id, y.id
;;
-- Alignment entries (ALN-): SQL probes, one entry per compared statement.
-- deviations: SQL-05, ALN-E07, ALN-E07b, ALN-E11c, ALN-R40
-- deviations: ALN-T05_1, ALN-T05_3, ALN-V05_3, ALN-V05_5
-- extensions: ALN-E21_2
-- extensions: ALN-R52_1
-- deviations: ALN-E06, ALN-E11, ALN-E11d, ALN-E11e, ALN-E14b, ALN-E19b, ALN-E40_1, ALN-E40_2
-- deviations: ALN-E40_3, ALN-E40_4, ALN-E40_5, ALN-E40_6, ALN-E41_1, ALN-E41_2, ALN-P05, ALN-R07_2
-- deviations: ALN-R07b_1, ALN-R14_3, ALN-R14_4, ALN-R22_2, ALN-R31_4, ALN-R32_2, ALN-R38_1, ALN-R47
-- deviations: ALN-R50_1, ALN-T03_7, ALN-T18_3, ALN-T19_2, ALN-T10_1, ALN-T10_4
-- extensions: ALN-E03, ALN-R07b_2, ALN-R29_1, ALN-R33, ALN-R53_1, ALN-T03_4, ALN-T04_5, ALN-T11_2
-- extensions: ALN-T17_1, ALN-T17_2, ALN-T17_3
-- Documented type differences: the values agree and the column types differ from DuckDB's on purpose.
--   COUNT_IF is BIGINT, DuckDB's HUGEINT
-- types: ALN-R41_3
--   a whole literal past BIGINT is DECIMAL(n,0) of its digits, DuckDB's HUGEINT
-- types: SQL-41b, ALN-R18_1
--   decimal arithmetic (+, -, *, /, %, MOD) and negation are DECIMAL(38,s)
-- types: SQL-31f, SIMP-11b, ALN-R02_2, ALN-R34_1, ALN-R43_1, ALN-R43_2
--   a USING or NATURAL join key takes the unified type of both sides
-- types: ALN-P07b, ALN-E21_1
--   DuckDB folds 'a' || NULL and ROUND(x, NULL) to a NULL-typed constant (DESCRIBE writes INTEGER); the engine
--   keeps the operator's type
-- types: ALN-R15, ALN-E04
;;
-- ALN-P01: trailing whitespace after string
SELECT id
FROM t
WHERE dept = 'HR'
;;
-- ALN-P02: trailing semicolon
SELECT 1 AS a
;;
-- ALN-P03: t.*
SELECT t.*
FROM t
WHERE id = 1
;;
-- ALN-P04: FROM s.t
SELECT id
FROM main.t
WHERE id = 1
;;
-- ALN-P05: double-quoted table name
SELECT id
FROM "t"
WHERE id = 1
;;
-- ALN-P06: FILTER
SELECT COUNT(*) FILTER (WHERE age > 20) AS c, SUM(age) FILTER (WHERE dept = 'Eng') AS s
FROM t
;;
-- ALN-P07: NATURAL JOIN
SELECT COUNT(*) AS c
FROM t
         NATURAL JOIN u
;;
-- ALN-P07b: NATURAL LEFT JOIN star
SELECT *
FROM (SELECT id, name FROM t) a
         NATURAL LEFT JOIN (SELECT id, tag FROM u) b
ORDER BY id
;;
-- ALN-P08: parenthesized set operand with order/limit
SELECT 1 AS x
UNION ALL
(SELECT id FROM t ORDER BY id DESC LIMIT 1)
;;
-- ALN-P09: parenthesized first operand
    (SELECT 1 AS x UNION SELECT 2)
    INTERSECT
    SELECT 2
;;
-- ALN-P09b: whole statement in parens
    (SELECT 1 AS x)
;;
-- ALN-P10_2: CREATE VIEW with WITH
CREATE VIEW v AS
WITH c AS (SELECT id FROM t WHERE id < 3)
SELECT *
FROM c;
SELECT *
FROM v
ORDER BY id
;;
-- ALN-P11: INTERSECT ALL / EXCEPT ALL
SELECT x
FROM (VALUES (1), (1), (1), (2)) a(x)
EXCEPT ALL
SELECT x
FROM (VALUES (1), (2)) b(x)
ORDER BY x
;;
-- ALN-P11b: INTERSECT ALL
SELECT x
FROM (VALUES (1), (1), (1), (2)) a(x)
INTERSECT ALL
SELECT x
FROM (VALUES (1), (1), (3)) b(x)
ORDER BY x
;;
-- ALN-P12: UNION DISTINCT
SELECT 1 AS x
UNION
DISTINCT
SELECT 1
;;
-- ALN-P13: OFFSET alone
SELECT id
FROM t
ORDER BY id
OFFSET 3
;;
-- ALN-P13b: OFFSET before LIMIT
SELECT id
FROM t
ORDER BY id
OFFSET 1 LIMIT 2
;;
-- ALN-E01: binary equality
SELECT CAST('ab' AS BLOB) = CAST('ab' AS BLOB) AS e, CAST('ab' AS BLOB) < CAST('b' AS BLOB) AS l
;;
-- ALN-E02: unknown function
SELECT FOO(id)
FROM t
WHERE id > 100
;;
-- ALN-E02b: wrong arity
SELECT SUBSTR('abc') AS s
;;
-- ALN-E02c: wrong arg type
SELECT UPPER(1, 2) AS s
;;
-- ALN-E02d: SQRT of string
SELECT SQRT('x') AS s
;;
-- ALN-E03: decimal as text
SELECT UPPER(1.50) AS a, CONCAT(1.50, 'x') AS b, LENGTH(1.50) AS c
;;
-- ALN-E04: ROUND(x, NULL)
SELECT ROUND(1.2345, NULL) AS r
;;
-- ALN-E05_1: CONCAT() COALESCE()
SELECT CONCAT() AS c
;;
-- ALN-E05_2: CONCAT() COALESCE()
SELECT COALESCE() AS c
;;
-- ALN-E06: CASE no common type
SELECT CASE WHEN id = 1 THEN 1 ELSE TRUE END AS c
FROM t
;;
-- ALN-E06b: COALESCE mixed
SELECT COALESCE(age, 'none') AS c
FROM t
;;
-- ALN-E07: non-boolean WHEN
SELECT CASE WHEN id THEN 'y' ELSE 'n' END AS c
FROM t
ORDER BY id
;;
-- ALN-E07b: non-boolean WHERE
SELECT id
FROM t
WHERE age
ORDER BY id
;;
-- ALN-E08: CAST text unparsable
SELECT CAST('abc' AS INT) AS c
;;
-- ALN-E08b: CAST out of range
SELECT CAST(1e300 AS BIGINT) AS c
;;
-- ALN-E08c: CAST decimal precision overflow
SELECT CAST(12345.6 AS DECIMAL(3, 1)) AS c
;;
-- ALN-E08d: CAST NaN to int
SELECT CAST(CAST('NaN' AS DOUBLE) AS INT) AS c
;;
-- ALN-E08e: CAST string to int32 out of range
SELECT CAST('99999999999' AS INT) AS c
;;
-- ALN-E08f: TRY_CAST
SELECT TRY_CAST('abc' AS INT) AS c
;;
-- ALN-E09: CAST true AS INT
SELECT CAST(TRUE AS INT) AS a, CAST(FALSE AS BIGINT) AS b
;;
-- ALN-E10: CAST with no conversion
SELECT CAST(TIME '01:02:03' AS DATE) AS c
;;
-- ALN-E10b: date to boolean
SELECT CAST(DATE '2024-01-01' AS BOOLEAN) AS c
;;
-- ALN-E11: boolean vs number
SELECT id
FROM t
WHERE (id = 1) = 1
;;
-- ALN-E11b: 
SELECT TRUE + 1 AS c
;;
-- ALN-E11c: NOT on number
SELECT NOT id AS c
FROM t
WHERE id = 1
;;
-- ALN-E11d: IS TRUE on a number
SELECT id IS TRUE AS c
FROM t
WHERE id = 1
;;
-- ALN-E11e: 1 IN (true)
SELECT 1 IN (TRUE) AS c
;;
-- ALN-E12: SUM of string
SELECT SUM(name) AS s
FROM t
;;
-- ALN-E12b: AVG of string
SELECT AVG(dept) AS s
FROM t
;;
-- ALN-E13: nested aggregate
SELECT SUM(SUM(age)) AS s
FROM t
;;
-- ALN-E13b: aggregate in VALUES
SELECT *
FROM (VALUES (SUM(1))) v(x)
;;
-- ALN-E13c: aggregate in WHERE
SELECT id
FROM t
WHERE SUM(age) > 1
;;
-- ALN-E14: grouped expression reused
SELECT id % 2 AS k, COUNT(*) AS c
FROM t
GROUP BY id % 2
HAVING id % 2 = 1
;;
-- ALN-E14b: 
SELECT (id % 2) + 1 AS k
FROM t
GROUP BY id % 2
ORDER BY 1
;;
-- ALN-E15: COUNT(DISTINCT *)
SELECT COUNT(DISTINCT *) AS c
FROM t
;;
-- ALN-E16: ORDER BY unknown qualifier
SELECT *
FROM t
ORDER BY zz.id
;;
-- ALN-E17: aggregate inside IN in ORDER BY
SELECT dept
FROM t
GROUP BY dept
ORDER BY SUM(age) IN (39, 100), dept
;;
-- ALN-E18: USING column missing
SELECT *
FROM t
         JOIN u USING (nope)
;;
-- ALN-E19: join key text vs number
SELECT COUNT(*) AS c
FROM t
         JOIN u ON t.name = u.tid
;;
-- ALN-E19b: join key bool vs number
SELECT COUNT(*) AS c
FROM t
         JOIN u ON (t.id = 1) = u.tid
;;
-- ALN-E20: comma-FROM with join sharing names
SELECT COUNT(*) AS c
FROM t
         JOIN u ON t.id = u.tid,
     t v
WHERE v.id = t.id
;;
-- ALN-E21_1: SELECT * over USING
SELECT *
FROM (SELECT id, name FROM t) a
         JOIN (SELECT tag, id FROM u) b USING (id)
;;
-- ALN-E21_2: SELECT * over USING
SELECT *
FROM (SELECT name, id FROM t WHERE id = 1) a
         JOIN (SELECT tag, tid AS id FROM u) b USING (id)
ORDER BY tag
;;
-- ALN-E22: GROUP BY bare ambiguous
SELECT id
FROM t
         JOIN u ON t.id = u.tid
GROUP BY id
;;
-- ALN-E22b: GROUP BY name only one side
SELECT name, COUNT(*) AS c
FROM t
         JOIN u ON t.id = u.tid
GROUP BY name
ORDER BY name
;;
-- ALN-E23: uncorrelated EXISTS
SELECT id
FROM t
WHERE EXISTS (SELECT 1 FROM u WHERE amount > 6)
ORDER BY id
;;
-- ALN-E24: EXISTS in select list
SELECT id, EXISTS (SELECT 1 FROM u WHERE u.tid = t.id) AS e
FROM t
ORDER BY id
;;
-- ALN-E24b: IN subquery under OR
SELECT id
FROM t
WHERE id IN (SELECT tid FROM u)
   OR age = 29
ORDER BY id
;;
-- ALN-E24c: IN subquery in select
SELECT id, id IN (SELECT tid FROM u) AS e
FROM t
ORDER BY id
;;
-- ALN-E24d: IN subquery in HAVING
SELECT dept
FROM t
GROUP BY dept
HAVING MAX(id) IN (SELECT tid FROM u)
ORDER BY dept
;;
-- ALN-E24e: NOT EXISTS under NOT
SELECT id
FROM t
WHERE NOT (EXISTS (SELECT 1 FROM u WHERE u.tid = t.id) AND age > 20)
ORDER BY id
;;
-- ALN-E24f: probe not a column
SELECT id
FROM t
WHERE id + 0 IN (SELECT tid FROM u)
ORDER BY id
;;
-- ALN-E25: correlated NOT IN
SELECT id
FROM t
WHERE id NOT IN (SELECT tid FROM u WHERE u.amount > t.age - 100)
ORDER BY id
;;
-- ALN-E25b: correlated NOT IN equality
SELECT id
FROM t
WHERE age NOT IN (SELECT tid FROM u WHERE u.tid = t.id)
ORDER BY id
;;
-- ALN-E26: scalar subquery uncorrelated
SELECT id, (SELECT MAX(amount) FROM u) AS m
FROM t
WHERE id = 1
;;
-- ALN-E26b: scalar subquery correlated
SELECT id, (SELECT SUM(amount) FROM u WHERE u.tid = t.id) AS m
FROM t
ORDER BY id
;;
-- ALN-E26c: scalar subquery in WHERE
SELECT id
FROM t
WHERE age > (SELECT AVG(age) FROM t)
ORDER BY id
;;
-- ALN-E26d: scalar subquery too many rows
SELECT (SELECT id FROM t) AS x
;;
-- ALN-E26e: scalar subquery correlated count
SELECT id, (SELECT COUNT(*) FROM u WHERE u.tid = t.id) AS m
FROM t
ORDER BY id
;;
-- ALN-E27: NULL beside decimal in UNION
SELECT NULL AS x
UNION ALL
SELECT 1.5
;;
-- ALN-E28: several DISTINCT aggregates over decimal
SELECT SUM(DISTINCT d) AS s, COUNT(DISTINCT e) AS c
FROM (VALUES (7.0, 1.5), (7.0, 2.5)) v(d, e)
;;
-- ALN-E29: DISTINCT aggs over join sharing names
SELECT t.id, COUNT(DISTINCT u.tag) AS a, COUNT(DISTINCT u.amount) AS b, COUNT(*) AS c
FROM t
         JOIN u ON t.id = u.tid
GROUP BY t.id
ORDER BY t.id
;;
-- ALN-E31_1: DOUBLE beside DECIMAL
SELECT CAST(1.5 AS DOUBLE) AS f
UNION ALL
SELECT 2.25
;;
-- ALN-E31_2: DOUBLE beside DECIMAL
SELECT COALESCE(salary, 1.5) AS c
FROM t
WHERE id = 4
;;
-- ALN-E33_2: view body vs CTE of the reading query
CREATE VIEW v AS
SELECT id
FROM t;
WITH t AS (SELECT 99 AS id)
SELECT *
FROM v
ORDER BY id LIMIT 1
;;
-- ALN-E34: CTE column list over decimal
WITH x(p) AS (SELECT 1.50)
SELECT p
FROM x
;;
-- ALN-E35_4: CREATE VIEW checked at creation
CREATE VIEW v AS
SELECT nope
FROM t;
CREATE VIEW w AS
SELECT *
FROM missing;
CREATE VIEW r AS
SELECT *
FROM r;
CREATE VIEW k(a, b, c) AS
SELECT id
FROM t
;;
-- ALN-E36_1: ORDER BY qualified column under another output name
SELECT u.id, t.id
FROM t
         JOIN u ON t.id = u.tid
ORDER BY t.id DESC, u.id
;;
-- ALN-E36_2: ORDER BY qualified column under another output name
SELECT t.id AS x, u.id
FROM t
         JOIN u ON t.id = u.tid
ORDER BY t.id DESC, u.id
;;
-- ALN-E37_1: date overflow
SELECT DATE '2024-01-01' - (-9223372036854775807 - 1) AS d
;;
-- ALN-E37_2: date overflow
SELECT MAKE_DATE(9223372036854775807, 1, 1) AS d
;;
-- ALN-E37_3: date overflow
SELECT TO_TIMESTAMP(100000000000000) AS d
;;
-- ALN-E40_1: division by zero
SELECT 7 / 0 AS a
;;
-- ALN-E40_2: division by zero
SELECT 7.5 % 0 AS a
;;
-- ALN-E40_3: division by zero
SELECT CAST(7 AS DOUBLE) / 0 AS a
;;
-- ALN-E40_4: division by zero
SELECT MOD(7, 0) AS a
;;
-- ALN-E40_5: division by zero
SELECT CAST(7 AS DOUBLE) / CAST('-0.0' AS DOUBLE) AS a
;;
-- ALN-E40_6: division by zero
SELECT CAST('NaN' AS DOUBLE) / 0 AS a
;;
-- ALN-E40_7: division by zero
SELECT 7 / NULL AS a, NULL % 0 AS b
;;
-- ALN-E41_1: ORDER BY ordinal / GROUP BY ordinal
SELECT id
FROM t
ORDER BY 1 DESC LIMIT 1
;;
-- ALN-E41_2: ORDER BY ordinal / GROUP BY ordinal
SELECT dept, COUNT(*) AS c
FROM t
GROUP BY 1
ORDER BY 1
;;
-- ALN-E42: WITH RECURSIVE
WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3)
SELECT *
FROM r
;;
-- ALN-E43: MERGE forms parse only (no target)
SELECT 1 AS placeholder
;;
-- ALN-R00a: EXCEPT ALL
SELECT x
FROM VALUES(1), (1),
                (1),
                (2) AS a(x)
EXCEPT ALL
SELECT x
FROM VALUES(1), (2) AS b(x)
ORDER BY x
;;
-- ALN-R00b: INTERSECT ALL
SELECT x
FROM VALUES(1), (1),
                (1),
                (2) AS a(x)
INTERSECT ALL
SELECT x
FROM VALUES(1), (1),
                (3) AS b(x)
ORDER BY x
;;
-- ALN-R00c: several DISTINCT aggs over decimal
SELECT SUM(DISTINCT d) AS s, COUNT(DISTINCT e) AS c
FROM VALUES(7.0, 1.5), (7.0, 2.5) AS v(d, e)
;;
-- ALN-R00d_1: derived VALUES with column alias in parens
SELECT x
FROM (VALUES (1), (2)) AS a(x)
ORDER BY x
;;
-- ALN-R00d_2: derived VALUES with column alias in parens
SELECT x
FROM (VALUES (1), (2)) a(x)
ORDER BY x
;;
-- ALN-R01_1: STDDEV/VARIANCE
SELECT STDDEV(age) AS s
FROM t
;;
-- ALN-R01_2: STDDEV/VARIANCE
SELECT VARIANCE(age) AS s
FROM t
;;
-- ALN-R01_3: STDDEV/VARIANCE
SELECT MEDIAN(age) AS s
FROM t
;;
-- ALN-R02_1: MOD string
SELECT MOD('a', 2) AS m
;;
-- ALN-R02_2: MOD string
SELECT MOD(7, 3) AS a, MOD(7.5, 2) AS b, MOD(-7, 3) AS c
;;
-- ALN-R03: unused CTE never run
WITH x AS (SELECT 1 / 0 AS z)
SELECT 1 AS one
;;
-- ALN-R03b: unused CTE with missing table [SQL:DA-08]
WITH x AS (SELECT * FROM missing)
SELECT 1 AS one
;;
-- ALN-R04_1: IN list as group key
SELECT age IN (-1) AS x, COUNT(*) AS c
FROM t
GROUP BY age IN (-1)
ORDER BY c
;;
-- ALN-R04_2: IN list as group key
SELECT (id % 2) IN (0) AS x, COUNT(*) AS c
FROM t
GROUP BY id % 2
ORDER BY c
;;
-- ALN-R05: ORDER BY IN over group key
SELECT dept
FROM t
GROUP BY dept
ORDER BY dept IN ('Eng'), dept
;;
-- ALN-R06: correlated subquery with inner column in IN list
SELECT id
FROM t
WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id AND u.amount IN (t.age, 5.0))
ORDER BY id
;;
-- ALN-R07_1: case-insensitive identifiers
SELECT ID, Name
FROM T
WHERE AGE > 29
ORDER BY iD
;;
-- ALN-R07_2: case-insensitive identifiers
SELECT "ID"
FROM t
;;
-- ALN-R07_3: case-insensitive identifiers
SELECT t.ID
FROM t AS T
WHERE T.id = 1
;;
-- ALN-R07b_1: case-differing columns ambiguous
SELECT a
FROM (SELECT 1 AS a, 2 AS "A") s
;;
-- ALN-R07b_2: case-differing columns ambiguous
SELECT "A"
FROM (SELECT 1 AS a, 2 AS "A") s
;;
-- ALN-R08: B-13 correlated case
SELECT id
FROM (SELECT 1 AS id, 2 AS x) t
WHERE EXISTS (SELECT 1 FROM (SELECT 9 AS X) u WHERE x = 9 AND u.X = t.id + 8)
;;
-- ALN-R09_1: B-01 group key CAST precision
SELECT CAST(salary AS DECIMAL(10, 2)) AS k, COUNT(*) AS c
FROM t
GROUP BY CAST(salary AS DECIMAL(5, 1))
;;
-- ALN-R09_2: B-01 group key CAST precision
SELECT CAST(salary AS DECIMAL(10, 0)) AS k
FROM t
GROUP BY CAST(salary AS DECIMAL(10, 2))
ORDER BY k
;;
-- ALN-R10: B-02 bare outer column in left operand of nested IN subquery
SELECT id
FROM t
WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id AND age IN (SELECT 30 AS q))
ORDER BY id
;;
-- ALN-R11_1: NaN ordering and equality
SELECT x
FROM VALUES(CAST('NaN' AS DOUBLE)), (1.0e0),
                                    (CAST('Infinity' AS DOUBLE)),
                                    (NULL) AS v(x)
ORDER BY x
;;
-- ALN-R11_2: NaN ordering and equality
SELECT CAST('NaN' AS DOUBLE) = CAST('NaN' AS DOUBLE) AS e, CAST('NaN' AS DOUBLE) > 1e300 AS g
;;
-- ALN-R11_3: NaN ordering and equality
SELECT MAX(x) AS m, MIN(x) AS n
FROM VALUES(CAST('NaN' AS DOUBLE)), (1.0e0) AS v(x)
;;
-- ALN-R11_4: NaN ordering and equality
SELECT a.x
FROM VALUES(CAST('NaN' AS DOUBLE)) AS a(x)
         JOIN VALUES(CAST('NaN' AS DOUBLE)) AS b(x) ON a.x = b.x
;;
-- ALN-R11_5: NaN ordering and equality
SELECT x
FROM VALUES(CAST('NaN' AS DOUBLE)), (1.0e0) AS v(x)
WHERE x IN (SELECT y FROM VALUES(CAST('NaN' AS DOUBLE)) AS w(y))
;;
-- ALN-R12: -0.0 ordering
SELECT x, k
FROM VALUES(0.0e0, 2), (CAST('-0.0' AS DOUBLE), 1) AS v(x, k)
ORDER BY x, k DESC
;;
-- ALN-R13_1: SELECT * GROUP BY
SELECT *
FROM t
GROUP BY dept
;;
-- ALN-R13_2: SELECT * GROUP BY
SELECT *
FROM (SELECT dept FROM t) s
GROUP BY dept
ORDER BY dept
;;
-- ALN-R14_1: SEMI / ANTI JOIN
SELECT *
FROM t SEMI
         JOIN u ON t.id = u.tid
ORDER BY id
;;
-- ALN-R14_2: SEMI / ANTI JOIN
SELECT t.id
FROM t ANTI
         JOIN u ON t.id = u.tid
ORDER BY id
;;
-- ALN-R14_3: SEMI / ANTI JOIN
SELECT *
FROM t ASOF
         JOIN u ON t.id >= u.tid
;;
-- ALN-R14_4: SEMI / ANTI JOIN
SELECT *
FROM t POSITIONAL
         JOIN u
;;
-- ALN-R15: || concat
SELECT 'a' || 'b' || NULL AS x, 'a' || 1 + 2 AS y, name || '!' AS z
FROM t
WHERE id = 1
;;
-- ALN-R16_1: LEFT / RIGHT functions, unreserved words
SELECT LEFT ('hello', 2) AS l, RIGHT ('hello', 2) AS r, LEFT ('hello', -1) AS n
;;
-- ALN-R16_2: LEFT / RIGHT functions, unreserved words
SELECT 1 AS first, 2 AS last
;;
-- ALN-R17: nested block comments
SELECT 1 /* a /* b */ c */ AS x
;;
-- ALN-R18_1: integer literal past int64
SELECT 9223372036854775808 AS a, -9223372036854775808 AS b
;;
-- ALN-R18_2: integer literal past int64
SELECT 123456789012345678901234567890123456789012 AS c
;;
-- ALN-R19: identifiers with underscore / unicode
SELECT 1 AS _x, 2 AS größe
;;
-- ALN-R20_1: NOT NOT, - -1, NOT x IN, IS NULL chain [SQL:DA-26]
SELECT NOT NOT TRUE AS a, - -1 AS b
;;
-- ALN-R20_2: NOT NOT, - -1, NOT x IN, IS NULL chain
SELECT id
FROM t
WHERE NOT id IN (SELECT tid FROM u WHERE tid IS NOT NULL)
ORDER BY id
;;
-- ALN-R20_3: NOT NOT, - -1, NOT x IN, IS NULL chain [SQL:DA-26]
SELECT id, age IS NULL = FALSE AS x
FROM t
ORDER BY id
;;
-- ALN-R21: unicode ordering
SELECT x
FROM VALUES('😀'), ('') AS v(x)
ORDER BY x
;;
-- ALN-R22_1: CTE column list shorter / longer [SQL:DA-25]
WITH c(a) AS (SELECT id, name FROM t WHERE id = 1)
SELECT *
FROM c
;;
-- ALN-R22_2: CTE column list shorter / longer
WITH c(a, b, d) AS (SELECT id, name FROM t WHERE id = 1)
SELECT *
FROM c
;;
-- ALN-R23_1: USING join keeps each side's key
SELECT t.id, s.id, id
FROM t
         LEFT JOIN (SELECT tid AS id, tag FROM u) s USING (id)
ORDER BY t.id, tag
;;
-- ALN-R23_2: USING join keeps each side's key
SELECT t.id AS a, s.id AS b, id
FROM t
         RIGHT JOIN (SELECT tid AS id, tag FROM u) s USING (id)
ORDER BY tag
;;
-- ALN-R23_3: USING join keeps each side's key
SELECT t.id AS a, s.id AS b, id
FROM t
         FULL JOIN (SELECT tid AS id, tag FROM u) s USING (id)
ORDER BY id, tag
;;
-- ALN-R23_4: USING join keeps each side's key
SELECT id
FROM t
         FULL JOIN (SELECT CAST(tid AS BIGINT) AS id, tag FROM u) s USING (id)
ORDER BY id
;;
-- ALN-R24: unknown qualifier in grouped query
SELECT zz.dept
FROM t
GROUP BY dept
;;
-- ALN-R25_1: ORDER BY expression: input column beats alias
SELECT age AS id
FROM t
ORDER BY id + 0
;;
-- ALN-R25_2: ORDER BY expression: input column beats alias
SELECT age AS id
FROM t
ORDER BY id
;;
-- ALN-R26: HAVING on ungrouped column
SELECT dept
FROM t
GROUP BY dept
HAVING age > 1
;;
-- ALN-R27_1: repeated GROUP BY key
SELECT dept, COUNT(*) AS c
FROM t
GROUP BY dept, dept
ORDER BY dept
;;
-- ALN-R27_2: repeated GROUP BY key
SELECT dept, COUNT(*) AS c
FROM t
GROUP BY t.dept, dept
ORDER BY dept
;;
-- ALN-R28_1: unqualified correlated column
SELECT id
FROM t
WHERE EXISTS (SELECT 1 FROM u WHERE tid = age)
ORDER BY id
;;
-- ALN-R28_2: unqualified correlated column
SELECT id
FROM t
WHERE id IN (SELECT tid FROM u WHERE amount < age)
ORDER BY id
;;
-- ALN-R29_1: CAST DECIMAL(p), rounding
SELECT CAST(12.5 AS DECIMAL(5))       AS a,
       CAST(2.345 AS DECIMAL(5, 2))   AS b,
       CAST(-2.345 AS DECIMAL(5, 2))  AS c,
       CAST(1.005e0 AS DECIMAL(5, 2)) AS d
;;
-- ALN-R29_2: CAST DECIMAL(p), rounding
SELECT CAST('12.345' AS DECIMAL(5, 2)) AS e
;;
-- ALN-R30: ROUND/FLOOR/CEIL/ABS of DECIMAL
SELECT ROUND(2.345, 2) AS a, FLOOR(2.5) AS b, CEIL(2.5) AS c, ABS(-2.50) AS d, ROUND(2.5) AS e, ROUND(-2.5) AS f
;;
-- ALN-R31_1: string literal vs boolean; string col vs date
SELECT (id = 1) = 'true' AS x
FROM t
WHERE id = 1
;;
-- ALN-R31_2: string literal vs boolean; string col vs date
SELECT id
FROM t
WHERE name > DATE '2024-01-01'
;;
-- ALN-R31_3: string literal vs boolean; string col vs date
SELECT id
FROM t
WHERE name = 1
;;
-- ALN-R31_4: string literal vs boolean; string col vs date
SELECT id
FROM t
WHERE id = '1'
;;
-- ALN-R31_5: string literal vs boolean; string col vs date
SELECT id
FROM t
WHERE id BETWEEN '1' AND 'x'
;;
-- ALN-R32_1: DATE with TIMESTAMP common type
SELECT DATE '2024-01-02' AS d
UNION ALL
SELECT TIMESTAMP '2024-01-02 03:04:05'
;;
-- ALN-R32_2: DATE with TIMESTAMP common type
SELECT id AS x
FROM t
WHERE id = 1
UNION ALL
SELECT 'x'
;;
-- ALN-R33: date/timestamp/time as text
SELECT CAST(DATE '2024-01-15' AS VARCHAR)                 AS a,
       CAST(TIMESTAMP '2024-01-15 01:02:03.5' AS VARCHAR) AS b,
       CONCAT(DATE '2024-01-15', '')                      AS c,
       CAST(TIME '01:02:03.004' AS VARCHAR)               AS d,
       LENGTH(DATE '2024-01-15')                          AS e
;;
-- ALN-R34_1: VALUES decimal scale
SELECT *
FROM VALUES(1.1 + 0.2), (2.3 + 0.4) AS v(x)
;;
-- ALN-R34_2: VALUES decimal scale
SELECT *
FROM VALUES(1), (2.5),
                (NULL) AS v(x)
;;
-- ALN-R35_1: star mixes
SELECT *, id
FROM t
WHERE id = 1
;;
-- ALN-R35_2: star mixes
SELECT t.id, *
FROM t
WHERE id = 1
;;
-- ALN-R36: USING then CROSS JOIN star
SELECT *
FROM (SELECT id FROM t WHERE id = 1) a
         JOIN (SELECT tid AS id FROM u WHERE tid = 1 AND amount = 5) b USING (id)
         CROSS JOIN (SELECT 7 AS id) c
;;
-- ALN-R37: DISTINCT + other aggregate over derived table/union
SELECT COUNT(DISTINCT x) AS a, SUM(x) AS b
FROM (SELECT id AS x FROM t UNION ALL SELECT tid FROM u) s
;;
-- ALN-R38_1: duplicate names in derived star
SELECT *
FROM (SELECT *
      FROM t
               JOIN u ON t.id = u.tid) s
ORDER BY 1
;;
-- ALN-R38_2: duplicate names in derived star
SELECT s.id_1
FROM (SELECT *
      FROM t
               JOIN u ON t.id = u.tid) s
ORDER BY id_1
;;
-- ALN-R39_1: alias without AS for select items; table alias reserved words
SELECT id x
FROM t
WHERE id = 1
;;
-- ALN-R39_2: alias without AS for select items; table alias reserved words
SELECT *
FROM t WINDOW
;;
-- ALN-R40: NOT of number
SELECT NOT 0 AS a, NOT 5 AS b
;;
-- ALN-R41_1: DISTINCT aggregates, STRING_AGG etc
SELECT COUNT(DISTINCT dept) AS a, SUM(DISTINCT age) AS b, AVG(DISTINCT age) AS c, MIN(DISTINCT age) AS d
FROM t
;;
-- ALN-R41_2: DISTINCT aggregates, STRING_AGG etc
SELECT STRING_AGG(name, ',') AS s
FROM t
;;
-- ALN-R41_3: DISTINCT aggregates, STRING_AGG etc
SELECT FIRST(name) AS f, ANY_VALUE(dept) AS a, BOOL_AND(age > 5) AS b, COUNT_IF(age > 20) AS c
FROM t
;;
-- ALN-R42: set operation star over join
SELECT *
FROM t
         JOIN u ON t.id = u.tid
WHERE t.id = 3
UNION ALL
SELECT *
FROM t
         JOIN u ON t.id = u.tid
WHERE t.id = 3
;;
-- ALN-R43_1: decimal typing
SELECT 1.5 + 2.25 AS a, 1.5 * 2.25 AS b, 1.5 / 2 AS c, 7 / 2 AS d, 1.10 - 1 AS e, SUM(x) AS s, AVG(x) AS v
FROM VALUES(1.25), (2.50) AS q(x)
;;
-- ALN-R43_2: decimal typing
SELECT 0.1 + 0.2 = 0.3 AS e, 10 % 3.5 AS m, -7 % 3 AS n, 7.0 / 2 AS o, 1 / 3.0 AS p
;;
-- ALN-R44_1: integer overflow
SELECT 9223372036854775807 + 1 AS a
;;
-- ALN-R44_2: integer overflow
SELECT CAST(2147483647 AS INT) + CAST(1 AS INT) AS b
;;
-- ALN-R44_3: integer overflow
SELECT SUM(x) AS s
FROM VALUES(9223372036854775807), (1) AS v(x)
;;
-- ALN-R44_4: integer overflow
SELECT -(-9223372036854775807 - 1) AS n
;;
-- ALN-R44_5: integer overflow
SELECT ABS(-9223372036854775807 - 1) AS n
;;
-- ALN-R45: type of integer arithmetic and aggregates
SELECT id + 1 AS a, id * id AS b, SUM(id) AS s, AVG(id) AS v, COUNT(id) AS c, MIN(id) AS m, id / 2 AS d
FROM t
GROUP BY id
ORDER BY id LIMIT 1
;;
-- ALN-R46_1: LIKE / ILIKE / escape
SELECT name
FROM t
WHERE name LIKE 'a%'
;;
-- ALN-R46_2: LIKE / ILIKE / escape
SELECT name
FROM t
WHERE name ILIKE 'a%'
;;
-- ALN-R46_3: LIKE / ILIKE / escape
SELECT 'a_c' LIKE 'a\_c' ESCAPE '\' AS e
;;
-- ALN-R47: SELECT without FROM in subquery, derived filters
SELECT s.id
FROM (SELECT id, age FROM t) s
WHERE s.age > 29
ORDER BY 1
;;
-- ALN-R48_1: LIMIT forms
SELECT id
FROM t
ORDER BY id LIMIT 0
;;
-- ALN-R48_2: LIMIT forms
SELECT id
FROM t
ORDER BY id LIMIT -1
;;
-- ALN-R48_3: LIMIT forms
SELECT id
FROM t
ORDER BY id LIMIT 1 + 1
;;
-- ALN-R48_4: LIMIT forms
SELECT id
FROM t
ORDER BY id NULLS LAST LIMIT 2
OFFSET 4
;;
-- ALN-R49_1: NULL ordering defaults
SELECT age
FROM t
ORDER BY age
;;
-- ALN-R49_2: NULL ordering defaults
SELECT age
FROM t
ORDER BY age DESC
;;
-- ALN-R50_1: DISTINCT and ORDER BY non-selected
SELECT DISTINCT dept
FROM t
ORDER BY age
;;
-- ALN-R50_2: DISTINCT and ORDER BY non-selected
SELECT dept
FROM t
ORDER BY age DESC NULLS LAST
;;
-- ALN-R51_1: BETWEEN, IN with NULL, IS DISTINCT FROM
SELECT id
FROM t
WHERE age NOT IN (9, NULL)
;;
-- ALN-R51_2: BETWEEN, IN with NULL, IS DISTINCT FROM
SELECT 1 IS DISTINCT
FROM NULL AS a, NULL IS NOT DISTINCT
FROM NULL AS b
;;
-- ALN-R51_3: BETWEEN, IN with NULL, IS DISTINCT FROM
SELECT id
FROM t
WHERE age BETWEEN 9 AND 30
ORDER BY id
;;
-- ALN-R52_1: functions sample
SELECT SUBSTR('hello', 0, 2)    AS a,
       SUBSTR('hello', -2)      AS b,
       SUBSTRING('hello', 2, 3) AS c,
       TRIM('  x ')             AS d,
       REPLACE('aaa', 'a', 'b') AS e,
       LENGTH('😀')              AS f,
       UPPER('ß')               AS g
;;
-- ALN-R52_2: functions sample
SELECT ROUND(2.5e0)       AS a,
       ROUND(-2.5e0)      AS b,
       ROUND(1.2345e0, 2) AS c,
       FLOOR(-1.5e0)      AS d,
       SQRT(-1)           AS e,
       POWER(2, 10)       AS f,
       LN(0)              AS g
;;
-- ALN-R52_3: functions sample
SELECT NULLIF(1, 1) AS a, GREATEST(1, 2.5) AS b, LEAST('a', 'b') AS c, IFNULL(NULL, 2) AS d, IF(TRUE, 1, 2) AS e
;;
-- ALN-R53_1: date functions
SELECT DATE '2024-01-31' + INTERVAL '1' MONTH               AS a,
       DATE '2024-03-01' - DATE '2024-02-01'                AS b,
       EXTRACT(YEAR FROM DATE '2024-03-01')                 AS c,
       DATE_TRUNC('month', TIMESTAMP '2024-03-15 10:00:00') AS d,
       DATE '2024-01-01' + 5                                AS e
;;
-- ALN-R53_2: date functions
SELECT DATE '2024-02-30' AS bad
;;
-- ALN-R53_3: date functions
SELECT CAST('2024-01-15' AS DATE) < TIMESTAMP '2024-01-15 00:00:01' AS x, DATE '2024-01-15' = '2024-01-15' AS y
;;
-- ALN-T01_1: negative zero equality / grouping / join
SELECT CAST('-0.0' AS DOUBLE) = 0.0e0 AS e, CAST('-0.0' AS DOUBLE) < 0.0e0 AS l
;;
-- ALN-T01_2: negative zero equality / grouping / join
SELECT COUNT(*) AS c
FROM VALUES(0.0e0), (CAST('-0.0' AS DOUBLE)) AS v(x)
GROUP BY x
;;
-- ALN-T01_3: negative zero equality / grouping / join
SELECT COUNT(*) AS c
FROM VALUES(0.0e0) AS a(x)
         JOIN VALUES(CAST('-0.0' AS DOUBLE)) AS b(y) ON a.x = b.y
;;
-- ALN-T01_4: negative zero equality / grouping / join
SELECT COUNT(DISTINCT x) AS c
FROM VALUES(0.0e0), (CAST('-0.0' AS DOUBLE)) AS v(x)
;;
-- ALN-T01_5: negative zero equality / grouping / join
SELECT x
FROM VALUES(0.0e0), (CAST('-0.0' AS DOUBLE)) AS v(x)
UNION
SELECT 0.0e0
;;
-- ALN-T02_1: SEMI as alias silently
SELECT COUNT(*) AS c
FROM t SEMI
         JOIN u ON age = tid
;;
-- ALN-T02_2: SEMI as alias silently
SELECT COUNT(*) AS c
FROM t ANTI
         JOIN u ON age = tid
;;
-- ALN-T03_1: type mismatch found at planning even with no rows
SELECT id
FROM t
WHERE id > 100
  AND name > DATE '2024-01-01'
;;
-- ALN-T03_2: type mismatch found at planning even with no rows
SELECT id
FROM t
WHERE id > 100
  AND SQRT(name) > 1
;;
-- ALN-T03_3: type mismatch found at planning even with no rows
SELECT id
FROM t
WHERE id > 100
  AND name + 1 > 1
;;
-- ALN-T03_4: type mismatch found at planning even with no rows
SELECT id
FROM t
WHERE id > 100
  AND UPPER(id) = 'X'
;;
-- ALN-T03_5: type mismatch found at planning even with no rows
SELECT id
FROM t
WHERE id > 100
  AND ABS(name) = 1
;;
-- ALN-T03_6: type mismatch found at planning even with no rows
SELECT id
FROM t
WHERE id > 100 AND YEAR (name) = 1
;;
-- ALN-T03_7: type mismatch found at planning even with no rows
SELECT id
FROM t
WHERE id > 100
  AND SUBSTR(name, 'a') = 'x'
;;
-- ALN-T03_8: type mismatch found at planning even with no rows
SELECT id
FROM t
WHERE id > 100
  AND name LIKE 5
;;
-- ALN-T03_9: type mismatch found at planning even with no rows
SELECT id
FROM t
WHERE id > 100
  AND -name = 1
;;
-- ALN-T04_1: arg types evaluated on rows
SELECT ABS(name) AS a
FROM t
;;
-- ALN-T04_2: arg types evaluated on rows
SELECT POWER('a', 2) AS p
;;
-- ALN-T04_3: arg types evaluated on rows
SELECT ROUND('a') AS p
;;
-- ALN-T04_4: arg types evaluated on rows
SELECT SUBSTR(name, 'a') AS s
FROM t
;;
-- ALN-T04_5: arg types evaluated on rows
SELECT UPPER(id) AS u, LENGTH(id) AS l, CONCAT(id, age) AS c
FROM t
WHERE id = 10
;;
-- ALN-T04_6: arg types evaluated on rows
SELECT -name AS n
FROM t
;;
-- ALN-T04_7: arg types evaluated on rows
SELECT id LIKE '1%' AS l
FROM t
WHERE id = 10
;;
-- ALN-T05_1: CAST rounding to integers
SELECT CAST(2.5 AS INT)    AS a,
       CAST(-2.5 AS INT)   AS b,
       CAST(2.5e0 AS INT)  AS c,
       CAST(3.5e0 AS INT)  AS d,
       CAST('1.5' AS INT)  AS e,
       CAST(1.4 AS BIGINT) AS f
;;
-- ALN-T05_2: CAST rounding to integers
SELECT CAST(300 AS TINYINT) AS t
;;
-- ALN-T05_3: CAST rounding to integers
SELECT CAST('  12 ' AS INT) AS a, CAST('1e2' AS INT) AS b, CAST('0x10' AS INT) AS c
;;
-- ALN-T05_4: CAST rounding to integers
SELECT CAST('abc' AS DOUBLE) AS a
;;
-- ALN-T05_5: CAST rounding to integers
SELECT CAST('abc' AS DATE) AS a
;;
-- ALN-T05_6: CAST rounding to integers
SELECT CAST('yes' AS BOOLEAN) AS a, CAST('t' AS BOOLEAN) AS b, CAST(2 AS BOOLEAN) AS c, CAST('abc' AS BOOLEAN) AS d
;;
-- ALN-T05_7: CAST rounding to integers
SELECT CAST('abc' AS DECIMAL(5, 2)) AS a
;;
-- ALN-T05_8: CAST rounding to integers
SELECT CAST(name AS INT) AS a
FROM t
WHERE id = 1
;;
-- ALN-T05_9: CAST rounding to integers
SELECT CAST(1.5 AS VARCHAR)     AS a,
       CAST(1.5e0 AS VARCHAR)   AS b,
       CAST(1e20 AS VARCHAR)    AS c,
       CAST(TRUE AS VARCHAR)    AS d,
       CAST(100.0e0 AS VARCHAR) AS e
;;
-- ALN-T06_1: decimals: overflow and division
SELECT 99999999999999999999.9 * 99999999999999999999.9 AS m
;;
-- ALN-T06_2: decimals: overflow and division
SELECT 1.5 / 0.5 AS d, 1.0 / 3 AS e, CAST(1 AS DECIMAL(10, 2)) / CAST(3 AS DECIMAL(10, 2)) AS f
;;
-- ALN-T06_3: decimals: overflow and division
SELECT CAST(1 AS DECIMAL(38, 0)) + 99999999999999999999999999999999999999 AS o
;;
-- ALN-T06_4: decimals: overflow and division
SELECT 1.5 = 1.50 AS a, 1.5 < 2 AS b, 1.5 = 1.5e0 AS c, CAST(0.1 AS DOUBLE) + 0.2 AS d
;;
-- ALN-T07_1: HAVING without GROUP BY, aggregates in ORDER BY
SELECT COUNT(*) AS c
FROM t
HAVING COUNT(*) > 3
;;
-- ALN-T07_2: HAVING without GROUP BY, aggregates in ORDER BY
SELECT dept
FROM t
GROUP BY dept
ORDER BY COUNT(*) DESC, dept
;;
-- ALN-T07_3: HAVING without GROUP BY, aggregates in ORDER BY
SELECT dept, SUM(age) AS s
FROM t
GROUP BY dept
HAVING s > 30
ORDER BY dept
;;
-- ALN-T07_4: HAVING without GROUP BY, aggregates in ORDER BY
SELECT dept AS d, COUNT(*) AS c
FROM t
GROUP BY d
ORDER BY d
;;
-- ALN-T07_5: HAVING without GROUP BY, aggregates in ORDER BY
SELECT UPPER(dept) AS d
FROM t
GROUP BY dept
ORDER BY d
;;
-- ALN-T07_6: HAVING without GROUP BY, aggregates in ORDER BY
SELECT dept, COUNT(*) AS c
FROM t
WHERE c > 1
GROUP BY dept
;;
-- ALN-T08_1: CTE: multi use, chain, shadowing, forward reference
WITH a AS (SELECT id FROM t WHERE id < 3),
     b AS (SELECT id FROM a WHERE id > 1)
SELECT x.id, y.id
FROM a x
         JOIN b y ON x.id >= y.id
ORDER BY x.id
;;
-- ALN-T08_2: CTE: multi use, chain, shadowing, forward reference
WITH b AS (SELECT id FROM a),
     a AS (SELECT 1 AS id)
SELECT *
FROM b
;;
-- ALN-T08_3: CTE: multi use, chain, shadowing, forward reference
WITH t AS (SELECT 99 AS id)
SELECT id
FROM t
;;
-- ALN-T08_4: CTE: multi use, chain, shadowing, forward reference
WITH a AS (SELECT 1 AS id),
     a AS (SELECT 2 AS id)
SELECT *
FROM a
;;
-- ALN-T08_5: CTE: multi use, chain, shadowing, forward reference
SELECT *
FROM (WITH a AS (SELECT 1 AS id) SELECT * FROM a) s
;;
-- ALN-T09_1: derived table filter/limit semantics
SELECT s.id
FROM (SELECT id FROM t ORDER BY id LIMIT 2) s
WHERE s.id > 1
;;
-- ALN-T09_2: derived table filter/limit semantics
SELECT s.k, s.c
FROM (SELECT dept AS k, COUNT(*) AS c FROM t GROUP BY dept) s
WHERE s.k = 'Eng'
;;
-- ALN-T09_3: derived table filter/limit semantics
SELECT id
FROM (SELECT id, age FROM t UNION ALL SELECT id, tid FROM u) s
WHERE age = 1
ORDER BY id
;;
-- ALN-T09_4: derived table filter/limit semantics
SELECT id
FROM (SELECT DISTINCT id, name FROM t) s
WHERE id < 3
ORDER BY id
;;
-- ALN-T10_1: MERGE forms (parse reach)
MERGE INTO t AS x USING u AS s ON x.id = s.tid WHEN MATCHED THEN UPDATE SET age = 1
;;
-- ALN-T10_2: MERGE forms (parse reach)
MERGE INTO t AS x USING u AS s ON x.id = s.tid WHEN NOT MATCHED THEN INSERT *
;;
-- ALN-T10_3: MERGE forms (parse reach)
MERGE INTO t AS x USING u AS s ON x.id = s.tid WHEN NOT MATCHED THEN INSERT * WHEN MATCHED THEN UPDATE SET age = 1
;;
-- ALN-T10_4: MERGE forms (parse reach)
MERGE INTO t AS x USING u AS s ON x.id = s.tid WHEN MATCHED THEN DELETE
;;
-- ALN-T11_1: identifiers and quoting
SELECT "id"
FROM t
WHERE "id" = 1
;;
-- ALN-T11_2: identifiers and quoting
SELECT `id`
FROM t
WHERE id = 1
;;
-- ALN-T11_3: identifiers and quoting
SELECT t."id"
FROM t
WHERE id = 1
;;
-- ALN-T11_4: identifiers and quoting
SELECT id AS "My Col"
FROM t
WHERE id = 1
;;
-- ALN-T11_5: identifiers and quoting
SELECT 'it''s' AS s, "name"
FROM t
WHERE id = 1
;;
-- ALN-T11_6: identifiers and quoting
SELECT id
FROM t AS "T"
WHERE "T".id = 1
;;
-- ALN-T12_1: string comparisons and LIKE
SELECT 'a' < 'B'          AS a,
       'abc' LIKE 'ABC'   AS b,
       'a%b' LIKE 'a\%b'  AS c,
       'abc' LIKE '_b_'   AS d,
       NULL LIKE 'a'      AS e,
       'ab' NOT LIKE 'a%' AS f
;;
-- ALN-T12_2: string comparisons and LIKE
SELECT name
FROM t
WHERE name BETWEEN 'A' AND 'C'
ORDER BY name
;;
-- ALN-T13_1: aggregates over empty / null
SELECT SUM(age) AS s, AVG(age) AS a, MIN(age) AS m, COUNT(age) AS c, COUNT(*) AS n
FROM t
WHERE id > 100
;;
-- ALN-T13_2: aggregates over empty / null
SELECT dept, SUM(age) AS s
FROM t
WHERE id > 100
GROUP BY dept
;;
-- ALN-T13_3: aggregates over empty / null
SELECT SUM(salary) AS s, AVG(salary) AS a, MAX(name) AS m, MIN(dept) AS d
FROM t
;;
-- ALN-T13_4: aggregates over empty / null
SELECT COUNT(DISTINCT age) AS c, COUNT(DISTINCT dept, age) AS d
FROM t
;;
-- ALN-T14_1: set operations: typing, order, columns
SELECT id
FROM t
UNION
SELECT tid
FROM u
ORDER BY id
;;
-- ALN-T14_2: set operations: typing, order, columns
SELECT id, name
FROM t
UNION
SELECT id
FROM u
;;
-- ALN-T14_3: set operations: typing, order, columns
SELECT id
FROM t
INTERSECT
SELECT tid
FROM u
ORDER BY id
;;
-- ALN-T14_4: set operations: typing, order, columns
SELECT tid
FROM u
EXCEPT
SELECT id
FROM t
ORDER BY tid
;;
-- ALN-T14_5: set operations: typing, order, columns
SELECT 1 AS x
UNION
SELECT 2
UNION ALL
SELECT 2
ORDER BY x
;;
-- ALN-T14_6: set operations: typing, order, columns
SELECT 1 AS x
UNION ALL
SELECT 2
INTERSECT
SELECT 2
;;
-- ALN-T14_7: set operations: typing, order, columns
SELECT id AS x
FROM t
UNION ALL
SELECT 1.5
ORDER BY x LIMIT 2
;;
-- ALN-T14_8: set operations: typing, order, columns
SELECT 1 AS x
UNION ALL
SELECT 2 LIMIT 1
;;
-- ALN-T15_1: joins: outer with residual, non-equi, cross
SELECT t.id, u.id
FROM t
         LEFT JOIN u ON t.id = u.tid AND u.amount > 5
ORDER BY t.id, u.id
;;
-- ALN-T15_2: joins: outer with residual, non-equi, cross
SELECT t.id, u.id
FROM t
         JOIN u ON t.id < u.tid
ORDER BY t.id, u.id LIMIT 3
;;
-- ALN-T15_3: joins: outer with residual, non-equi, cross
SELECT COUNT(*) AS c
FROM t
         CROSS JOIN u
;;
-- ALN-T15_4: joins: outer with residual, non-equi, cross
SELECT COUNT(*) AS c
FROM t,
     u
;;
-- ALN-T15_5: joins: outer with residual, non-equi, cross
SELECT t.id, u.id
FROM t
         FULL JOIN u ON t.id = u.tid
ORDER BY t.id, u.id
;;
-- ALN-T15_6: joins: outer with residual, non-equi, cross
SELECT COUNT(*) AS c
FROM t
         JOIN u ON TRUE
;;
-- ALN-T15_7: joins: outer with residual, non-equi, cross
SELECT COUNT(*) AS c
FROM t
         JOIN u
;;
-- ALN-T15_8: joins: outer with residual, non-equi, cross
SELECT COUNT(*) AS c
FROM t a
         JOIN t b ON a.id = b.id
         JOIN u ON u.tid = b.id
;;
-- ALN-T15_9: joins: outer with residual, non-equi, cross
SELECT COUNT(*) AS c
FROM t
         JOIN u ON t.id = u.tid OR t.age = u.tid
;;
-- ALN-T15_10: joins: outer with residual, non-equi, cross
SELECT COUNT(*) AS c
FROM t
         JOIN u ON CAST(t.id AS BIGINT) = u.id - 99
;;
-- ALN-T16_1: subquery forms supported by both
SELECT id
FROM t
WHERE id IN (SELECT tid FROM u)
ORDER BY id
;;
-- ALN-T16_2: subquery forms supported by both
SELECT id
FROM t
WHERE id NOT IN (SELECT tid FROM u WHERE tid IS NOT NULL)
ORDER BY id
;;
-- ALN-T16_3: subquery forms supported by both
SELECT id
FROM t
WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id AND u.amount > 5)
ORDER BY id
;;
-- ALN-T16_4: subquery forms supported by both
SELECT id
FROM t
WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.tid = t.id)
ORDER BY id
;;
-- ALN-T16_5: subquery forms supported by both
SELECT id
FROM t
WHERE EXISTS (SELECT 1 FROM u WHERE u.tid < t.id)
ORDER BY id
;;
-- ALN-T16_6: subquery forms supported by both
SELECT id
FROM t
WHERE (id, age) IN (SELECT tid, 30 FROM u)
;;
-- ALN-T16_7: subquery forms supported by both
SELECT id
FROM t
WHERE id IN (SELECT tid FROM u WHERE u.amount > t.age - 30)
ORDER BY id
;;
-- ALN-T16_8: subquery forms supported by both
SELECT id
FROM t
WHERE id IN (SELECT tid, id FROM u)
;;
-- ALN-T17_1: time values as text / time functions
SELECT UPPER(TIME '01:02:03.004')                       AS a,
       CAST(TIMESTAMP '2024-01-15 01:02:03' AS VARCHAR) AS b,
       CAST(TIMESTAMP '2024-01-15 00:00:00' AS DATE)    AS c,
       CAST(DATE '2024-01-15' AS TIMESTAMP)             AS d
;;
-- ALN-T17_2: time values as text / time functions
SELECT STRFTIME(DATE '2024-01-15', '%Y/%m/%d')                AS s,
       DATE_DIFF('day', DATE '2024-01-01', DATE '2024-03-01') AS d,
       DATE_ADD(DATE '2024-01-31', INTERVAL '1' MONTH)        AS a
;;
-- ALN-T17_3: time values as text / time functions
SELECT TIMESTAMP '2024-01-15 01:02:03' - TIMESTAMP '2024-01-14 00:00:00' AS i,
       DATE '2024-01-15' + INTERVAL '1' DAY                              AS p,
       DAYOFWEEK(DATE '2024-01-15')                                      AS w,
       WEEK(DATE '2024-01-01')                                           AS k
;;
-- ALN-T18_1: literals
SELECT 1e3 AS a, .5 AS b, 1. AS c, 0x10 AS d
;;
-- ALN-T18_2: literals
SELECT TRUE AND NULL AS a, FALSE AND NULL AS b, TRUE OR NULL AS c, NOT NULL AS d, NULL = NULL AS e, NULL IS NULL AS f
;;
-- ALN-T18_3: literals
SELECT 5 % 0.0e0 AS m
;;
-- ALN-T18_4: literals
SELECT 1 = 1.0                                             AS a,
       1 = 1.0e0                                           AS b,
       2147483648 = CAST(2147483648 AS DOUBLE)             AS c,
       9007199254740993 = CAST(9007199254740992 AS DOUBLE) AS d
;;
-- ALN-T19_1: ORDER BY alias expression and select alias in WHERE/GROUP
SELECT id * 2 AS d
FROM t
ORDER BY d DESC LIMIT 1
;;
-- ALN-T19_2: ORDER BY alias expression and select alias in WHERE/GROUP
SELECT id * 2 AS d
FROM t
WHERE d > 5
;;
-- ALN-T19_3: ORDER BY alias expression and select alias in WHERE/GROUP
SELECT id, age
FROM t
ORDER BY age DESC NULLS FIRST, id LIMIT 2
;;
-- ALN-T19_4: ORDER BY alias expression and select alias in WHERE/GROUP
SELECT DISTINCT dept
FROM t
ORDER BY dept DESC
;;
-- ALN-T19_5: ORDER BY alias expression and select alias in WHERE/GROUP
SELECT dept, COUNT(*)
FROM t
GROUP BY dept
ORDER BY dept
;;
-- ALN-T19_6: ORDER BY alias expression and select alias in WHERE/GROUP
SELECT COUNT(*), SUM(age), id + 1, 1, 'x', UPPER(name)
FROM t
GROUP BY id, name
ORDER BY id LIMIT 1
;;
-- ALN-T20_1: CASE forms
SELECT CASE id WHEN 1 THEN 'a' WHEN 2 THEN 'b' END AS c,
       CASE WHEN age > 20 THEN 1 ELSE 2.5 END      AS d,
       CASE WHEN FALSE THEN 1 END                  AS e
FROM t
ORDER BY id LIMIT 2
;;
-- ALN-T20_2: CASE forms
SELECT CASE WHEN id = 1 THEN 1 ELSE 'x' END AS c
FROM t
;;
-- ALN-T20_3: CASE forms
SELECT CASE WHEN id = 1 THEN DATE '2024-01-01' ELSE NULL END AS c
FROM t
WHERE id = 1
;;
-- ALN-T20_4: CASE forms
SELECT CASE NULL WHEN NULL THEN 1 ELSE 2 END AS c
;;
-- ALN-T20_5: CASE forms
SELECT COALESCE(NULL, NULL) AS a, COALESCE(NULL, 1, 2.5) AS b, COALESCE(age, 0) AS c
FROM t
WHERE id = 4
;;
-- ALN-T21_2: view lifecycle
CREATE VIEW v AS
SELECT id, age
FROM t
WHERE age > 20;
SELECT COUNT(*) AS c
FROM v a
         JOIN v b ON a.id = b.id
;;
-- ALN-T21_6: view lifecycle
CREATE VIEW v AS
SELECT id, age
FROM t
WHERE age > 20;
CREATE VIEW v AS
SELECT 1 AS x;
CREATE
OR REPLACE VIEW v AS
SELECT 1 AS x;
CREATE VIEW IF NOT EXISTS v AS SELECT 2 AS x;
SELECT *
FROM v
;;
-- ALN-T21_12: view lifecycle
CREATE VIEW v AS
SELECT id, age
FROM t
WHERE age > 20;
CREATE VIEW v AS
SELECT 1 AS x;
CREATE
OR REPLACE VIEW v AS
SELECT 1 AS x;
CREATE VIEW IF NOT EXISTS v AS SELECT 2 AS x;
DROP VIEW v;
DROP VIEW v;
DROP VIEW IF EXISTS v;
CREATE VIEW t AS
SELECT 1 AS x;
CREATE VIEW w(a) AS
SELECT id, name
FROM t
WHERE id = 1;
SELECT *
FROM w
;;
-- ALN-V01_1: grouped expression reuse
SELECT (id % 2) + 1 AS k
FROM t
GROUP BY id % 2
ORDER BY k
;;
-- ALN-V01_2: grouped expression reuse
SELECT COUNT(*) AS c
FROM t
GROUP BY id % 2
HAVING id % 2 = 1
;;
-- ALN-V01_3: grouped expression reuse
SELECT COUNT(*) AS c
FROM t
GROUP BY id % 2
ORDER BY id % 2
;;
-- ALN-V01_4: grouped expression reuse
SELECT UPPER(dept) AS d, COUNT(*) AS c
FROM t
GROUP BY UPPER(dept)
HAVING UPPER(dept) = 'ENG'
;;
-- ALN-V01_5: grouped expression reuse
SELECT dept, COUNT(*) AS c
FROM t
GROUP BY dept
HAVING dept = 'Eng'
;;
-- ALN-V01_6: grouped expression reuse
SELECT CASE WHEN age > 20 THEN 'o' ELSE 'y' END AS b, COUNT(*) AS c
FROM t
GROUP BY CASE WHEN age > 20 THEN 'o' ELSE 'y' END
ORDER BY b
;;
-- ALN-V02_1: table name case, alias case
SELECT id
FROM T
WHERE id = 1
;;
-- ALN-V02_2: table name case, alias case
SELECT x.id
FROM t AS X
WHERE x.id = 1
;;
-- ALN-V02_3: table name case, alias case
SELECT T.id
FROM t
WHERE id = 1
;;
-- ALN-V03_1: qualified star forms
SELECT u.*, t.id
FROM t
         JOIN u ON t.id = u.tid
WHERE t.id = 3
;;
-- ALN-V03_2: qualified star forms
SELECT COUNT(t.*) AS c
FROM t
;;
-- ALN-V03_3: qualified star forms
SELECT zz.*
FROM t
;;
-- ALN-V04: ROUND with NULL / negative digits / ints
SELECT ROUND(1234.5678, -2) AS a, ROUND(15, -1) AS b, ROUND(2.5e0, NULL) AS c, ROUND(NULL, 1) AS d, ROUND(7) AS e
;;
-- ALN-V05_1: CAST double->int rounding alone
SELECT CAST(2.5e0 AS INT) AS c, CAST(3.5e0 AS INT) AS d, CAST(-2.5e0 AS INT) AS e, CAST(2.5 AS INT) AS f
;;
-- ALN-V05_2: CAST double->int rounding alone
SELECT CAST('12' AS INT) AS a, CAST(' 12 ' AS INT) AS b
;;
-- ALN-V05_3: CAST double->int rounding alone
SELECT CAST('1.5' AS INT) AS a
;;
-- ALN-V05_4: CAST double->int rounding alone
SELECT CAST('t' AS BOOLEAN) AS b, CAST('yes' AS BOOLEAN) AS c, CAST(2 AS BOOLEAN) AS d
;;
-- ALN-V05_5: CAST double->int rounding alone
SELECT CAST('2024-1-5' AS DATE) AS a
;;
-- ALN-V05_6: CAST double->int rounding alone
SELECT CAST('1.5' AS DOUBLE)         AS a,
       CAST('1e2' AS DOUBLE)         AS b,
       CAST('1.50' AS DECIMAL(5, 2)) AS c,
       CAST(1.5e0 AS DECIMAL(5, 2))  AS d
;;
-- ALN-V06_1: select-list IN subquery result NULL semantics and EXISTS with LIMIT/aggregate
SELECT id
FROM t
WHERE EXISTS (SELECT COUNT(*) FROM u WHERE u.tid = t.id)
ORDER BY id
;;
-- ALN-V06_2: select-list IN subquery result NULL semantics and EXISTS with LIMIT/aggregate
SELECT id
FROM t
WHERE id IN (SELECT tid FROM u ORDER BY tid LIMIT 1)
;;
-- ALN-V06_3: select-list IN subquery result NULL semantics and EXISTS with LIMIT/aggregate
SELECT id
FROM t
WHERE id IN (SELECT MAX(tid) FROM u WHERE tid < 50)
;;
-- ALN-V06_4: select-list IN subquery result NULL semantics and EXISTS with LIMIT/aggregate
SELECT id
FROM t
WHERE id IN (SELECT tid FROM u GROUP BY tid HAVING COUNT(*) > 1)
;;
-- ALN-V06_5: select-list IN subquery result NULL semantics and EXISTS with LIMIT/aggregate
SELECT id
FROM t
WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id LIMIT 0)
;;
-- ALN-V07_1: GROUP BY alias vs column precedence, DISTINCT + ORDER BY expr
SELECT age AS dept, COUNT(*) AS c
FROM t
GROUP BY dept
ORDER BY c DESC LIMIT 1
;;
-- ALN-V07_2: GROUP BY alias vs column precedence, DISTINCT + ORDER BY expr
SELECT DISTINCT id % 2 AS k
FROM t
ORDER BY k
;;
-- ALN-V07_3: GROUP BY alias vs column precedence, DISTINCT + ORDER BY expr
SELECT id
FROM t
ORDER BY -id LIMIT 1
;;
-- ALN-V07_4: GROUP BY alias vs column precedence, DISTINCT + ORDER BY expr
SELECT name
FROM t
ORDER BY LENGTH(name) DESC NULLS LAST, name LIMIT 1
;;
-- ALN-V08_1: sample / other syntax
SELECT COUNT(*) AS c
FROM t TABLESAMPLE (100 PERCENT)
;;
-- ALN-V08_2: sample / other syntax
SELECT COUNT(*) AS c
FROM t USING SAMPLE 100%
;;
-- ALN-V08_3: sample / other syntax
SELECT id
FROM t LIMIT 2
OFFSET 0
;;
-- ALN-V08_4: sample / other syntax
SELECT id
FROM t FETCH FIRST 2 ROWS ONLY
;;
-- ALN-V08_5: sample / other syntax
SELECT id BETWEEN 1 AND 2 AS b, id NOT BETWEEN 1 AND 2 AS n
FROM t
WHERE id = 1
;;
-- ALN-V08_6: sample / other syntax
SELECT 7 // 2 AS a
;;
-- ALN-V08_7: sample / other syntax
SELECT 2 ^ 3 AS p
;;
-- ALN-V08_8: sample / other syntax
SELECT id::BIGINT AS c
FROM t
WHERE id = 1
;;
-- ALN-V08_9: sample / other syntax
SELECT * EXCLUDE (name)
FROM t
WHERE id = 1
;;
-- ALN-V08_10: sample / other syntax
SELECT id
FROM t
WHERE name IS NOT NULL
  AND name <> 'Bob'
  AND NOT (age > 50)
ORDER BY id
;;
-- ALN-E35_1: CREATE VIEW checked at creation
CREATE VIEW v AS
SELECT nope
FROM t
;;
-- ALN-E35_2: CREATE VIEW checked at creation
CREATE VIEW w AS
SELECT *
FROM missing
;;
-- ALN-E35_3: CREATE VIEW checked at creation
CREATE VIEW r AS
SELECT *
FROM r
;;
-- ALN-T21_10: CREATE VIEW over a registered table name
CREATE VIEW t AS
SELECT 1 AS x
;;
-- SQL engine entries (SE-): engine cases on the correctness tables.
;;
-- SE-SC9a: a nullable THEN branch in a UNION ALL
SELECT CASE WHEN id = 4 THEN name ELSE 'x' END AS c
FROM t
UNION ALL
SELECT 'y'
;;
-- SE-SC9b: MAX over no rows in a UNION ALL
SELECT MAX(age) AS m
FROM t
WHERE id > 100
UNION ALL
SELECT 1
;;
-- SE-SC9c: a NULL-padded join column in a UNION ALL
SELECT y.k
FROM t x
         LEFT JOIN (SELECT 1 AS k) y ON x.id = y.k
UNION ALL
SELECT 2
;;
-- SE-SC3: a bare name over a derived table with a dotted and an aliased column of that name
SELECT id
FROM (SELECT x.id, y.id AS id
      FROM t x
               JOIN u y ON x.id = y.tid) s
;;
-- SE-SC13: qualified duplicate names over a derived table
SELECT s.id
FROM (SELECT t.id, u.id
      FROM t
               JOIN u ON t.id = u.tid) s
;;
-- SE-SC14: two select items of one name inside a derived table
SELECT id
FROM (SELECT id, age AS id FROM t) s
;;
-- SE-SC12: a quoted column under a differently-cased qualifier
SELECT X."id"
FROM t x
;;
-- SE-SC2: an inner alias in another case inside EXISTS
SELECT Q.id
FROM t Q
WHERE EXISTS (SELECT 1 FROM u q WHERE q.tid = Q.id)
;;
-- SE-SC11: a FULL JOIN USING key under GROUP BY
SELECT id, COUNT(*) AS n
FROM (SELECT id FROM t) x
         FULL JOIN (SELECT tid AS id FROM u) y USING (id)
GROUP BY id
;;
-- SE-SC10: ORDER BY a select-item expression under DISTINCT
SELECT DISTINCT id % 3 AS k
FROM t
ORDER BY id % 3
;;
-- SE-SC4: a decimal cast to DATE
SELECT CAST(20240102.0 AS DATE) AS d
;;
-- SE-SC5: an integer in compact date form cast to DATE
SELECT CAST(20240102 AS DATE) AS d
;;
-- SE-SC6: LIKE over a decimal
SELECT 1.50 LIKE '15%' AS l
;;
-- SE-SC8: UPDATE SET of text into a BIGINT column
-- DUCK: CREATE TABLE d(id BIGINT, v VARCHAR);
-- DUCK: INSERT INTO d VALUES (1, 'a');
-- DUCK: UPDATE d SET id = 'x';
INSERT INTO '@DIR/d'
VALUES (1, 'a');
UPDATE '@DIR/d'
SET id = 'x'
;;
-- SE-SC20a: a zero-length identifier
SELECT 1 AS ""
;;
-- SE-SC20b: a comparison chain
SELECT 1 < 2 = TRUE AS c
;;
-- extensions: SE-B13q
;;
-- SE-SC2b: an inner alias written in another case in a correlation
SELECT x.id
FROM t x
WHERE EXISTS (SELECT 1 FROM u y WHERE Y.tid = x.id)
ORDER BY x.id
;;
-- SE-B13q: a quoted name binds exactly: "x" is the outer x, not the inner X (D1)
SELECT id
FROM (SELECT 1 AS id, 2 AS x) t
WHERE EXISTS (SELECT 1 FROM (SELECT 9 AS X) u WHERE "x" = 2 AND u.X = t.id + 8)
;;
-- Probes that differ from DuckDB, and correlated shapes that stay unsupported (deviations).
-- deviations: REV-CAL25, REV-FRK006, REV-FRK008, REV-FRC001, REV-FRC003, REV-FRC004, REV-FRC005, REV-FRC007, REV-FRN067
-- deviations: REV-LMP001, REV-ROW001
;;
-- REV-FRK003: QUALIFY, WINDOW or WITH in a decorrelated subquery
SELECT id
FROM t
WHERE id IN (WITH c AS (SELECT tid FROM u) SELECT tid FROM c WHERE t.age > 20)
ORDER BY id
;;
-- REV-FRK004: QUALIFY, WINDOW or WITH in a decorrelated subquery
SELECT id
FROM t
WHERE id IN (SELECT tid FROM u WHERE t.age > 20 QUALIFY row_number() OVER (ORDER BY u.id) = 1)
ORDER BY id
;;
-- REV-FRK005: QUALIFY, WINDOW or WITH in a decorrelated subquery
SELECT id
FROM t
WHERE id IN (SELECT tid FROM u WHERE t.age > 20 WINDOW w AS (ORDER BY u.id) QUALIFY row_number() OVER w = 2)
ORDER BY id
;;
-- REV-FRK006: a correlated body with QUALIFY is unsupported
SELECT id
FROM t
WHERE EXISTS (SELECT 1 FROM u WHERE t.age > 20 QUALIFY row_number() OVER(ORDER BY u.id) > 10)
ORDER BY id
;;
-- REV-FRK007: QUALIFY, WINDOW or WITH in a decorrelated subquery
SELECT id
FROM t
WHERE EXISTS (WITH c AS (SELECT * FROM u) SELECT 1 FROM c WHERE t.age > 20)
ORDER BY id
;;
-- REV-FRK008: a correlated body with QUALIFY is unsupported
SELECT id
FROM t
WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id QUALIFY row_number() OVER(ORDER BY u.id) > 10)
ORDER BY id
;;
-- REV-FRQ001: DISTINCT ON after QUALIFY and windows
SELECT DISTINCT
ON (dept) dept, id, row_number() OVER (ORDER BY id) r
FROM t
ORDER BY dept, id
;;
-- REV-FRQ002: DISTINCT ON after QUALIFY and windows
SELECT DISTINCT
ON (dept) dept, id
FROM t QUALIFY row_number() OVER (ORDER BY id) > 1
ORDER BY dept, id
;;
-- REV-FRQ003: DISTINCT ON after QUALIFY and windows
SELECT DISTINCT
ON (dept) dept, id
FROM t
WHERE id > 1
ORDER BY dept, age DESC
;;
-- REV-FRQ008: DISTINCT ON after QUALIFY and windows
SELECT DISTINCT
ON (dept) dept, name || '!' n
FROM t
ORDER BY dept, id
;;
-- REV-FRQ010: DISTINCT ON after QUALIFY and windows
SELECT DISTINCT
ON (t.dept) t.id, u.id
FROM t LEFT JOIN u
ON t.id = u.tid
ORDER BY t.dept, u.id DESC NULLS LAST
;;
-- REV-FRG001: grouping sets keep DISTINCT, windows, QUALIFY and ORDER BY
SELECT DISTINCT count(*) c
FROM t
GROUP BY GROUPING SETS ((dept), (name))
ORDER BY c
;;
-- REV-FRG002: grouping sets keep DISTINCT, windows, QUALIFY and ORDER BY
SELECT DISTINCT dept
FROM t
GROUP BY GROUPING SETS ((dept), (dept, name))
ORDER BY dept
;;
-- REV-FRG003: grouping sets keep DISTINCT, windows, QUALIFY and ORDER BY
SELECT dept, count(*) c
FROM t
GROUP BY ROLLUP (dept)
ORDER BY count(*) DESC, dept
;;
-- REV-FRG004: grouping sets keep DISTINCT, windows, QUALIFY and ORDER BY
SELECT count(*) c
FROM t
GROUP BY ROLLUP (dept)
ORDER BY dept, c
;;
-- REV-FRG005: grouping sets keep DISTINCT, windows, QUALIFY and ORDER BY
SELECT dept, count(*) c, row_number() OVER (ORDER BY dept NULLS LAST, count(*)) r
FROM t
GROUP BY ROLLUP (dept)
ORDER BY r
;;
-- REV-FRG006: grouping sets keep DISTINCT, windows, QUALIFY and ORDER BY
SELECT dept, count(*) c, sum(count(*)) OVER () s
FROM t
GROUP BY ROLLUP (dept)
ORDER BY dept, c
;;
-- REV-FRG007: grouping sets keep DISTINCT, windows, QUALIFY and ORDER BY
SELECT dept, count(*) c
FROM t
GROUP BY ROLLUP (dept) QUALIFY row_number() OVER (ORDER BY count(*) DESC) = 1
;;
-- REV-FRG008: grouping sets keep DISTINCT, windows, QUALIFY and ORDER BY
SELECT dept, count(*) c, rank() OVER w r
FROM t
GROUP BY ROLLUP (dept)
WINDOW w AS (ORDER BY count(*) DESC)
ORDER BY dept, c
;;
-- REV-FRN017: ORDER BY ALL, HAVING on an alias, QUALIFY without a window [RC-4, RC-5, RC-12]
SELECT 1.5
UNION
SELECT 1
ORDER BY ALL
;;
-- REV-FRS036: ORDER BY ALL, HAVING on an alias, QUALIFY without a window [RC-4, RC-5, RC-12]
SELECT 1
UNION
SELECT 1.5::DOUBLE
ORDER BY ALL
;;
-- REV-FRN028: ORDER BY ALL, HAVING on an alias, QUALIFY without a window [RC-4, RC-5, RC-12]
SELECT dept AS d
FROM t
GROUP BY d
HAVING d IS NOT NULL
ORDER BY d
;;
-- REV-FRK009: ORDER BY ALL, HAVING on an alias, QUALIFY without a window [RC-4, RC-5, RC-12]
SELECT id, (SELECT max(u.id) FROM u WHERE u.tid = t.id QUALIFY false) m
FROM t
ORDER BY id
;;
-- REV-FRT023: the types of STRING_AGG and of LIST as an aggregate
SELECT typeof(string_agg(name, ',')) a, typeof(list(id)) b
FROM t
;;
-- REV-CAL01: interval normalization and date-part aliases [RC-9, RC-14]
SELECT INTERVAL '29 days' + INTERVAL '24 hours' = INTERVAL '1 month'
;;
-- REV-IVL01: interval normalization and date-part aliases [RC-9, RC-14]
SELECT INTERVAL '29 days 25 hours' > INTERVAL '1 month'
;;
-- REV-IVL02: interval normalization and date-part aliases [RC-9, RC-14]
SELECT COUNT(DISTINCT x)
FROM (VALUES (INTERVAL '29 days' + INTERVAL '24 hours'), (INTERVAL '1 month')) v(x)
;;
-- REV-IVL03: interval normalization and date-part aliases [RC-9, RC-14]
SELECT COUNT(*)
FROM (VALUES (INTERVAL '59 days' + INTERVAL '24 hours'), (INTERVAL '2 months')) v(x)
GROUP BY x
;;
-- REV-CAL21: interval normalization and date-part aliases [RC-9, RC-14]
SELECT strptime('12:30 AM', '%I:%M %p'), strptime('13:30 PM', '%H:%M %p')
;;
-- REV-CAL25: TIME 24:00:00 is not a time of day here (a TIME is under 24 hours)
SELECT CAST('24:00:00' AS TIME)
;;
-- REV-PRT91: interval normalization and date-part aliases [RC-9, RC-14]
SELECT CAST('3 mins 2 secs' AS INTERVAL)
;;
-- REV-CAL26: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('ms', TIMESTAMP '2024-01-01 00:00:01.5'), date_part('min', TIMESTAMP '2024-01-01 00:07:00')
;;
-- REV-PRT00: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('ms', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT01: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('msec', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT03: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('us', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT04: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('usec', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT05: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('min', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT06: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('mins', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT07: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('sec', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT08: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('secs', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT09: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('s', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT10: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('h', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT11: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('hr', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT12: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('hrs', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT13: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('y', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT14: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('yr', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT15: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('yrs', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT16: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('mon', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT17: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('mons', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT18: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('d', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT19: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('dayofmonth', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT20: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('weekday', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT21: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('decade', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT22: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('century', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT23: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('millennium', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT24: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('yearweek', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT25: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('julian', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT29: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('w', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-PRT30: interval normalization and date-part aliases [RC-9, RC-14]
SELECT date_part('m', TIMESTAMP '2024-05-06 07:08:09.5')
;;
-- REV-FRX043: parenthesized joins and FETCH without a count
SELECT id
FROM t
ORDER BY id FETCH FIRST ROW ONLY
;;
-- REV-FRX057: parenthesized joins and FETCH without a count
SELECT count(*)
FROM (t JOIN u ON t.id = u.tid)
;;
-- REV-FRX058: parenthesized joins and FETCH without a count
SELECT count(*)
FROM t
         JOIN (u JOIN t t2 ON u.tid = t2.id) ON t.id = u.tid
;;
-- REV-FRX059: parenthesized joins and FETCH without a count
SELECT count(*)
FROM t
         JOIN u
         JOIN t t2 ON u.tid = t2.id ON t.id = u.tid
;;
-- REV-FRC001: a correlated shape the decorrelator does not handle (unsupported)
SELECT id
FROM t
WHERE EXISTS (SELECT 1 FROM u WHERE EXISTS (SELECT 1 FROM u u2 WHERE u2.tid = t.id))
ORDER BY id
;;
-- REV-FRC003: a correlated shape the decorrelator does not handle (unsupported)
SELECT id
FROM t
WHERE id IN (SELECT tid FROM u WHERE tid IN (SELECT id FROM t t2 WHERE t2.age > t.age))
ORDER BY id
;;
-- REV-FRC004: a correlated shape the decorrelator does not handle (unsupported)
SELECT id
FROM t
WHERE EXISTS (SELECT 1
              FROM u
                       JOIN t t2 ON t2.id = u.tid AND t2.age < t.age)
ORDER BY id
;;
-- REV-FRC005: a correlated shape the decorrelator does not handle (unsupported)
SELECT id
FROM t
WHERE EXISTS (SELECT 1
              FROM u
                       JOIN t t2 ON t2.id = t.id)
ORDER BY id
;;
-- REV-FRC007: a correlated shape the decorrelator does not handle (unsupported)
SELECT id
FROM t
WHERE EXISTS (SELECT 1 FROM (SELECT tid FROM u WHERE u.tid = t.id) s)
ORDER BY id
;;
-- REV-FRN067: a correlated shape the decorrelator does not handle (unsupported)
SELECT id, (SELECT sum(x) FROM (SELECT amount x FROM u WHERE u.tid = t.id) s)
FROM t
ORDER BY id
;;
-- REV-LMP001: LIMIT n PERCENT is not supported (LIMIT n% is): a parse error
SELECT id
FROM t
ORDER BY id LIMIT 50 PERCENT
;;
-- REV-ROW001: a row value is supported only on the left of IN and in its list
SELECT (1, 2) = (1, 2)
;;
-- WIN-NT001: NTILE calls in one window each use their own bucket count
SELECT x, NTILE(2) OVER (ORDER BY x) AS a, NTILE(3) OVER (ORDER BY x) AS b, NTILE(4) OVER (ORDER BY x) AS c
FROM (VALUES (1), (2), (3), (4), (5), (6)) v(x)
ORDER BY x
;;
-- WIN-NT002: NTILE with different counts partitioned
SELECT id, NTILE(2) OVER (PARTITION BY dept ORDER BY id) AS a, NTILE(3) OVER (PARTITION BY dept ORDER BY id) AS b
FROM t
ORDER BY id
;;
-- WIN-RG001: RANGE bounds in the key type [W-2, W-3]
SELECT x, COUNT(*) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS c
FROM (VALUES (9007199254740992), (9007199254740993), (9007199254740994)) v(x)
ORDER BY x
;;
-- WIN-RG002: RANGE bounds in the key type [W-2, W-3]
SELECT x, COUNT(*) OVER (ORDER BY x RANGE BETWEEN 0.01 PRECEDING AND CURRENT ROW) AS c
FROM (VALUES (CAST('1.00000000000000000001' AS DECIMAL(38, 20))),
             (CAST('1.01000000000000000001' AS DECIMAL(38, 20))),
             (CAST('1.01000000000000000002' AS DECIMAL(38, 20)))) v(x)
ORDER BY x
;;
-- WIN-RG003: RANGE bounds in the key type [W-2, W-3]
SELECT x, COUNT(*) OVER (ORDER BY x DESC RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS c
FROM (VALUES (9007199254740992), (9007199254740993), (9007199254740995), (9007199254740996)) v(x)
ORDER BY x
;;
-- WIN-RG004: RANGE bounds in the key type [W-2, W-3]
SELECT x, SUM(x) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS c
FROM (VALUES (1), (NULL), (2), (2), (4), (NULL)) v(x)
ORDER BY x NULLS LAST, c
;;
-- WIN-RG005: RANGE bounds in the key type [W-2, W-3]
SELECT x, COUNT(*) OVER (ORDER BY x RANGE BETWEEN 3 FOLLOWING AND 5 FOLLOWING) AS c
FROM (VALUES (1), (2), (4), (8), (9)) v(x)
ORDER BY x
;;
-- WIN-RG006: RANGE bounds in the key type [W-2, W-3]
SELECT x, COUNT(*) OVER (ORDER BY x RANGE BETWEEN 5 PRECEDING AND 3 PRECEDING) AS c
FROM (VALUES (1), (2), (4), (8), (9)) v(x)
ORDER BY x
;;
-- WIN-RG007: RANGE bounds in the key type [W-2, W-3]
SELECT x, COUNT(*) OVER (ORDER BY x DESC RANGE BETWEEN 5 PRECEDING AND 3 PRECEDING) AS c
FROM (VALUES (1), (2), (4), (8), (9)) v(x)
ORDER BY x
;;
-- WIN-RG008: RANGE bounds in the key type [W-2, W-3]
SELECT x, COUNT(*) OVER (ORDER BY x RANGE BETWEEN 0.5 PRECEDING AND CURRENT ROW) AS c
FROM (VALUES (CAST(1.0 AS DOUBLE)),
             (CAST(1.5 AS DOUBLE)),
             (CAST('NaN' AS DOUBLE)),
             (CAST('Infinity' AS DOUBLE)),
             (CAST(-1.0 AS DOUBLE))) v(x)
ORDER BY x
;;
-- WIN-RG009: RANGE bounds in the key type [W-2, W-3]
SELECT x, COUNT(*) OVER (ORDER BY x RANGE BETWEEN 1.5 PRECEDING AND CURRENT ROW) AS c
FROM (VALUES (1), (2), (3), (4)) v(x)
ORDER BY x
;;
-- WIN-RG010: RANGE bounds in the key type [W-2, W-3]
SELECT x, COUNT(*) OVER (ORDER BY x RANGE BETWEEN 0.5 PRECEDING AND CURRENT ROW) AS c
FROM (VALUES (1), (2), (3)) v(x)
ORDER BY x
;;
-- WIN-RG011: RANGE bounds in the key type [W-2, W-3]
SELECT x, COUNT(*) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND 0.5 FOLLOWING) AS c
FROM (VALUES (1), (2), (3)) v(x)
ORDER BY x
;;
-- WIN-RG012: RANGE bounds in the key type [W-2, W-3]
SELECT x, COUNT(*) OVER (ORDER BY x RANGE BETWEEN 0.05 PRECEDING AND CURRENT ROW) AS c
FROM (VALUES (CAST(1.1 AS DECIMAL(5, 1))), (CAST(1.2 AS DECIMAL(5, 1)))) v(x)
ORDER BY x
;;
-- WIN-RG013: RANGE bounds in the key type [W-2, W-3]
SELECT g, x, COUNT(*) OVER (PARTITION BY g ORDER BY x RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) AS c
FROM (VALUES (1, 1), (1, 3), (1, 4), (2, 3), (2, 10)) v(g, x)
ORDER BY g, x
;;
-- WIN-RG014: RANGE bounds in the key type [W-2, W-3]
SELECT x, COUNT(*) OVER (ORDER BY x RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING) AS c
FROM (VALUES (CAST(9223372036854775807 AS BIGINT)), (CAST(9223372036854775806 AS BIGINT))) v(x)
ORDER BY x
;;
-- WIN-RG015: RANGE bounds in the key type [W-2, W-3]
SELECT x, COUNT(*) OVER (ORDER BY x RANGE BETWEEN -1 PRECEDING AND CURRENT ROW) AS c
FROM (VALUES (1), (2)) v(x)
;;
-- WIN-RG016: RANGE bounds in the key type [W-2, W-3]
SELECT id, COUNT(*) OVER (ORDER BY age RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING) AS c
FROM t
ORDER BY id
;;
-- WIN-RG017: RANGE bounds in the key type [W-2, W-3]
SELECT id, SUM(salary) OVER (ORDER BY salary DESC RANGE BETWEEN 1000 PRECEDING AND CURRENT ROW) AS c
FROM t
ORDER BY id
;;
-- WIN-RT001: RANGE offsets over dates and times
SELECT d, COUNT(*) OVER (ORDER BY d RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS c
FROM (VALUES (DATE '2024-01-01'), (DATE '2024-01-02'), (DATE '2024-01-04')) v(d)
ORDER BY d
;;
-- WIN-RT002: RANGE offsets over dates and times
SELECT d, COUNT(*) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) AS c
FROM (VALUES (DATE '2024-01-01'), (DATE '2024-01-02'), (DATE '2024-01-04')) v(d)
ORDER BY d
;;
-- WIN-RT003: RANGE offsets over dates and times
SELECT d, COUNT(*) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW) AS c
FROM (VALUES (TIMESTAMP '2024-01-01 00:00:00'),
             (TIMESTAMP '2024-01-01 00:30:00'),
             (TIMESTAMP '2024-01-01 02:00:00')) v(d)
ORDER BY d
;;
-- WIN-RT004: RANGE offsets over dates and times
SELECT d, COUNT(*) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW) AS c
FROM (VALUES (DATE '2024-01-01'), (DATE '2024-01-02')) v(d)
ORDER BY d
;;
-- WIN-RT005: RANGE offsets over dates and times
SELECT d, COUNT(*) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND INTERVAL 1 HOUR FOLLOWING) AS c
FROM (VALUES (DATE '2024-01-01'), (DATE '2024-01-02')) v(d)
ORDER BY d
;;
-- WIN-RT006: RANGE offsets over dates and times
SELECT d, COUNT(*) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW) AS c
FROM (VALUES (DATE '2024-01-31'), (DATE '2024-02-29'), (DATE '2024-03-31'), (DATE '2024-03-01')) v(d)
ORDER BY d
;;
-- WIN-RT007: RANGE offsets over dates and times
SELECT d, COUNT(*) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW) AS c
FROM (VALUES (TIMESTAMP '2024-01-31 10:00:00'),
             (TIMESTAMP '2024-02-29 10:00:00'),
             (TIMESTAMP '2024-02-29 09:00:00')) v(d)
ORDER BY d
;;
-- WIN-RT008: RANGE offsets over dates and times
SELECT d, COUNT(*) OVER (ORDER BY d DESC RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 DAY FOLLOWING) AS c
FROM (VALUES (DATE '2024-01-01'), (DATE '2024-01-02'), (DATE '2024-01-04')) v(d)
ORDER BY d
;;
-- WIN-RT009: RANGE offsets over dates and times
SELECT d, COUNT(*) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW) AS c
FROM (VALUES (TIME '00:30:00'), (TIME '01:00:00'), (TIME '23:30:00')) v(d)
ORDER BY d
;;
-- WIN-RT010: RANGE offsets over dates and times
SELECT d, COUNT(*) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND INTERVAL 1 HOUR FOLLOWING) AS c
FROM (VALUES (TIME '00:30:00'), (TIME '23:30:00')) v(d)
ORDER BY d
;;
-- WIN-RT011: RANGE offsets over dates and times
SELECT d, COUNT(*) OVER (ORDER BY d RANGE BETWEEN INTERVAL 2 DAY PRECEDING AND CURRENT ROW) AS c
FROM (VALUES (DATE '2024-01-01'), (NULL), (DATE '2024-01-03'), (NULL)) v(d)
ORDER BY d NULLS LAST
;;
-- WIN-RT012: RANGE offsets over dates and times
SELECT d, COUNT(*) OVER (ORDER BY d RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS c
FROM (VALUES (TIMESTAMP '2024-01-01 00:00:00'), (TIMESTAMP '2024-01-02 00:00:00')) v(d)
ORDER BY d
;;
-- WIN-RT013: RANGE offsets over dates and times
SELECT x, COUNT(*) OVER (ORDER BY x RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) AS c
FROM (VALUES (1), (2)) v(x)
;;
-- WIN-RT014: RANGE offsets over dates and times
SELECT d, COUNT(*) OVER (ORDER BY d RANGE BETWEEN INTERVAL '1 month -40 days' PRECEDING AND CURRENT ROW) AS c
FROM (VALUES (DATE '2024-01-01'), (DATE '2024-01-02')) v(d)
;;
-- WIN-SM001: double SUM over a one-row frame after a huge value
SELECT i, SUM(x) OVER (ORDER BY i ROWS BETWEEN CURRENT ROW AND CURRENT ROW) AS s
FROM (VALUES (1, CAST(1e16 AS DOUBLE)), (2, CAST(1.0 AS DOUBLE)), (3, CAST(1.0 AS DOUBLE))) v(i, x)
ORDER BY i
;;
-- WIN-SM002: a NaN leaves the frame
SELECT i, SUM(x) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s
FROM (VALUES (1, CAST('NaN' AS DOUBLE)), (2, CAST(1.0 AS DOUBLE)), (3, CAST(1.0 AS DOUBLE))) v(i, x)
ORDER BY i
;;
-- WIN-SM003: an infinity leaves an AVG frame
SELECT i, AVG(x) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s
FROM (VALUES (1, CAST('Infinity' AS DOUBLE)), (2, CAST(1.0 AS DOUBLE)), (3, CAST(3.0 AS DOUBLE))) v(i, x)
ORDER BY i
;;
-- WIN-SM004: a frame after the row
SELECT i, SUM(x) OVER (ORDER BY i ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING) AS s
FROM (VALUES (1, CAST(1e16 AS DOUBLE)), (2, CAST(1.0 AS DOUBLE)), (3, CAST(1.0 AS DOUBLE))) v(i, x)
ORDER BY i
;;
-- WIN-SM005: a moving double frame over the fixture
SELECT id,
       SUM(salary) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS s, AVG(salary) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS a
FROM t
ORDER BY id
;;
-- DEC-SC001: a decimal of scale 19 or more, or TRUNC past the int range
SELECT AVG(x) AS v
FROM (VALUES (CAST('1.5' AS DECIMAL(38, 20))), (CAST('2.5' AS DECIMAL(38, 20)))) t(x)
;;
-- DEC-SC002: a decimal of scale 19 or more, or TRUNC past the int range
SELECT k, AVG(x) AS v
FROM (VALUES (1, CAST('1.5' AS DECIMAL(38, 19))),
             (1, CAST('2.5' AS DECIMAL(38, 19))),
             (2, CAST('4' AS DECIMAL(38, 19)))) t(k, x)
GROUP BY k
ORDER BY k
;;
-- DEC-SC003: a decimal of scale 19 or more, or TRUNC past the int range
SELECT i, AVG(x) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS v
FROM (VALUES (0, CAST('1.5' AS DECIMAL(38, 20))), (1, CAST('2.5' AS DECIMAL(38, 20)))) t(i, x)
ORDER BY i
;;
-- DEC-SC004: a decimal of scale 19 or more, or TRUNC past the int range
SELECT QUANTILE_CONT(x, 0.5) AS v
FROM (VALUES (CAST('1.5' AS DECIMAL(38, 20))), (CAST('2.5' AS DECIMAL(38, 20))), (CAST('3' AS DECIMAL(38, 20)))) t(x)
;;
-- DEC-SC005: a decimal of scale 19 or more, or TRUNC past the int range
SELECT MEDIAN(x) AS v
FROM (VALUES (CAST('1.5' AS DECIMAL(38, 20))), (CAST('2.5' AS DECIMAL(38, 20)))) t(x)
;;
-- DEC-SC006: a decimal of scale 19 or more, or TRUNC past the int range
SELECT COUNT(*) AS v
FROM (VALUES (CAST(1.25 AS DOUBLE)), (CAST(2.5 AS DOUBLE))) t(x)
WHERE x < CAST('1.5' AS DECIMAL(38, 20))
;;
-- DEC-SC007: a decimal of scale 19 or more, or TRUNC past the int range
SELECT COUNT(*) AS v
FROM (VALUES (CAST(1.25 AS DOUBLE)), (CAST(2.5 AS DOUBLE))) t(x)
WHERE x > CAST('2.0000000000000000001' AS DECIMAL(38, 19))
;;
-- DEC-SC008: a decimal of scale 19 or more, or TRUNC past the int range
SELECT CAST(CAST('1.5' AS DECIMAL(38, 20)) AS DOUBLE) + 1 AS v
;;
-- DEC-SC009: a decimal of scale 19 or more, or TRUNC past the int range
SELECT TRUNC(CAST(1.23456789 AS DOUBLE), 20) AS v
;;
-- DEC-SC010: a decimal of scale 19 or more, or TRUNC past the int range
SELECT TRUNC(123456789, -20) AS v
;;
-- DEC-SC011: a decimal of scale 19 or more, or TRUNC past the int range
SELECT TRUNC(CAST(9000000000000000000 AS BIGINT), -20) AS a, TRUNC(CAST(9000000000000000000 AS BIGINT), -18) AS b
;;
-- DEC-SC012: the spread aggregates of a decimal of scale 20
SELECT STDDEV_SAMP(x) AS a, VAR_POP(x) AS b
FROM (VALUES (CAST('1.5' AS DECIMAL(38, 20))), (CAST('2.5' AS DECIMAL(38, 20))), (CAST('3' AS DECIMAL(38, 20)))) t(x)
;;
-- Nested literals (B-66). The engine has no implicit coercion of a string
-- or a boolean to a number (D3, D4), so a LIST of a string or a boolean with
-- a number, and lists compared with no common element type, are errors,
-- where DuckDB casts the string or the boolean.
-- deviations: NST-B66w, NST-B66x, NST-B66zj
-- Known: an outer column inside a correlated subquery, beyond an `inner = outer` WHERE, is refused
-- (correlated-subquery); text cast to BLOB takes its UTF-8 bytes, where DuckDB refuses a byte past ASCII
-- (blob-text). The entries of Dart's corpus that call the map functions (in the IDX-B77 and MAP-B103 groups)
-- follow the nested functions' (FUN-B19) entries.
-- known: NST-B66zd=correlated-subquery, IDX-B69u=correlated-subquery, IDX-B69v=correlated-subquery
-- known: TYP-B78b=blob-text
-- NST-B66a: LIST literals of integers of mixed widths [B-66]
SELECT [1, 2] AS a, [1::TINYINT, 2::BIGINT] AS b, [1::TINYINT, 2] AS c, [1::TINYINT, 300] AS d, [1, 3000000000] AS e
;;
-- NST-B66b: an integer with a decimal and with a double [B-66]
SELECT [1, 2.5] AS a, [1::BIGINT, 1.5] AS b, [1.5, 22.123] AS c, [1, 2.5::DOUBLE] AS d, [1.5::DOUBLE, 2::DECIMAL(10,2)] AS e, [1::DECIMAL(4,2), 100] AS f
;;
-- NST-B66c: NULL elements, an empty list and a list of NULL [B-66]
SELECT [1, NULL, 3] AS a, [NULL] AS b, [] AS c, ['a', NULL] AS d
;;
-- NST-B66d: nested lists [B-66]
SELECT [[1, 2], [3]] AS a, [[1], [2.5]] AS b, [[], [1]] AS c, [NULL, [1]] AS d, [[1], NULL, []] AS e
;;
-- NST-B66e: STRUCT literals, a quoted, a bare and a double-quoted key [B-66]
SELECT {'a': 1, 'b': 'x'} AS a, {a: 1} AS b, {"a": [1.5]} AS c, {'x': NULL} AS d, {'a': {'b': {'c': 2}}} AS e
;;
-- NST-B66f: structs in a list, members unified, a missing member NULL [B-66]
SELECT [{'a': 1}, {'a': 2.5}] AS a, [{'a': 1}, NULL] AS b, [{'a': 1}, {'b': 'x'}] AS c, [{'a': 1, 'b': 2}, {'b': 3, 'a': 4}] AS d, [{'a': 1}, {'A': 2}] AS e
;;
-- NST-B66g: MAP literals, a NULL value, an empty map, nested values [B-66]
SELECT MAP {'k': 1, 'j': NULL} AS a, MAP {1: 'a', 2: NULL} AS b, MAP {} AS c, MAP {'a': 1, 'b': 2.5} AS d, MAP {'x': [1]} AS e, [MAP {'a': 1}, MAP {'b': 2.5}] AS f
;;
-- NST-B66h: a trailing comma, and an expression as a map key [B-66]
SELECT [1, 2,] AS a, {'a': 1,} AS b, MAP {'a': 1,} AS c, MAP {1 + 1: 'a'} AS d
;;
-- NST-B66i: incompatible element types [B-66]
SELECT [[1], 'a']
;;
-- NST-B66j: structs whose members have no common type [B-66]
SELECT [{'a': 1}, {'a': [1]}]
;;
-- NST-B66k: a duplicate STRUCT key, regardless of case [B-66]
SELECT {'a': 1, 'A': 2}
;;
-- NST-B66l: a NULL MAP key [B-66]
SELECT MAP {NULL: 1}
;;
-- NST-B66m: a MAP key written twice [B-66]
SELECT MAP {'a': 1, 'a': 2}
;;
-- NST-B66n: literals over columns in the SELECT list and WHERE [B-66]
SELECT id, [id, age] AS l, {'n': name, 'a': age} AS s, MAP {name: salary} AS m FROM t WHERE [id, age] > [2, 0] ORDER BY id
;;
-- NST-B66o: comparison element-wise (RQ-1), across element types [B-66]
SELECT [1, 2] < [1, 3] AS a, [1, 2] = [1, 2.0] AS b, [1, NULL] = [1, NULL] AS c, [1] < [1, 0] AS d, {'a': 1, 'b': 2} < {'a': 1, 'b': 3} AS e, MAP {'a': 1} = MAP {'a': 1} AS f, [[1, 2], [3]] = [[1, 2], [3]] AS g, MAP {'b': 1, 'a': 2} = MAP {'a': 2, 'b': 1} AS h
;;
-- NST-B66p: ORDER BY a list, NULL elements after values [B-66]
SELECT x FROM (VALUES ([2, 1]), ([1, 2, 3]), ([1]), (NULL), ([NULL])) v(x) ORDER BY x
;;
-- NST-B66q: GROUP BY and DISTINCT on a struct [B-66]
SELECT x, COUNT(*) AS n FROM (VALUES ({'a': 1}), ({'a': 1}), ({'a': 2})) v(x) GROUP BY x ORDER BY x
;;
-- NST-B66r: MIN and MAX of lists [B-66]
SELECT MIN(x) AS lo, MAX(x) AS hi FROM (VALUES ([2, 1]), ([1, 2, 3])) v(x)
;;
-- NST-B66s: a list in IN, HAVING and a join condition [B-66]
SELECT t.id FROM t JOIN u ON [t.id] = [u.tid] WHERE [t.id] IN ([1], [3]) GROUP BY t.id HAVING [COUNT(*)] >= [1] ORDER BY t.id
;;
-- NST-B66t: a list column through a subquery and a CTE [B-66]
WITH c AS (SELECT id, [id, 2.5] AS l FROM t) SELECT l, TYPEOF(l) AS ty FROM (SELECT * FROM c) s WHERE id <= 2 ORDER BY l
;;
-- NST-B66u: TYPEOF of each form [B-66]
SELECT TYPEOF([1, 2.5]) AS a, TYPEOF({'a': 1, 'my key': 'x'}) AS b, TYPEOF(MAP {'k': [1]}) AS c, TYPEOF([]) AS d, TYPEOF([[1], [2]]) AS e
;;
-- NST-B66v: DISTINCT and a window partitioned by a list [B-66]
SELECT DISTINCT [age > 30] AS a, COUNT(*) OVER (PARTITION BY [age > 30]) AS n FROM t ORDER BY a
;;
-- NST-B66w: a string element with a number [B-66]
SELECT [1, '2']
;;
-- NST-B66x: lists compared with no common type [B-66]
SELECT [1] = ['a']
;;
-- NST-B66y: UNION ALL of lists [B-66]
SELECT [1] AS l UNION ALL SELECT [2] ORDER BY l
;;
-- NST-B66z: CASE of lists [B-66]
SELECT CASE WHEN id = 1 THEN [id] ELSE [2] END AS l FROM t ORDER BY id
;;
-- NST-B66za: CASE and COALESCE of lists of two element types [B-66]
SELECT CASE WHEN id = 1 THEN [id] ELSE [2.5] END AS l, COALESCE(NULL, [1], [2.5]) AS c FROM t ORDER BY id
;;
-- NST-B66zb: UNION ALL of lists of two element types [B-66]
SELECT [1] AS l UNION ALL SELECT [2.5] ORDER BY l
;;
-- NST-B66zc: VALUES of lists of two element types, and of structs of two shapes [B-66]
SELECT * FROM (VALUES ([1], {'a': 1}), ([2.5], {'b': 'x'})) v(l, s) ORDER BY l
;;
-- NST-B66zd: a struct and a map in ORDER BY, and a nested literal in a subquery [B-66]
SELECT id, (SELECT [t.id, 1]) AS l FROM t ORDER BY {'k': -id}, MAP {'a': id} LIMIT 3
;;
-- NST-B66ze: COUNT(DISTINCT) of lists, and a list in GROUP BY over a column [B-66]
SELECT [dept] AS d, COUNT(DISTINCT [age]) AS n FROM t GROUP BY [dept] ORDER BY d
;;
-- NST-B66zf: INTERSECT and EXCEPT of lists of two element types [B-66]
SELECT * FROM (SELECT [1] AS l INTERSECT SELECT [1.0]) a UNION ALL SELECT * FROM (SELECT [2] EXCEPT SELECT [3.5]) b ORDER BY l
;;
-- NST-B66zg: a struct compared with a column, sorted descending with NULLs [B-66]
SELECT id, {'a': age} AS s FROM t WHERE {'a': age} <> {'a': 30} ORDER BY s DESC NULLS LAST, id
;;
-- NST-B66zh: a NULL branch with a list [B-66]
SELECT NULL AS l UNION ALL SELECT [1] ORDER BY l NULLS FIRST
;;
-- NST-B66zi: lists of dates and timestamps, and of strings [B-66]
SELECT [DATE '2020-01-01', TIMESTAMP '2020-01-01 10:00'] AS a, ['x', 'y''z'] AS b, [DATE '2021-02-03'] AS c
;;
-- NST-B66zj: a boolean with an integer element [B-66]
SELECT [true, 1]
;;
-- NST-B66zk: CREATE TABLE AS of nested literals [B-66]
CREATE TABLE n AS SELECT 1 AS id, [1, 2.5] AS l, {'a': 1, 'b': 'x'} AS s, MAP {'k': [1]} AS m;
SELECT * FROM n ORDER BY id
;;
-- Indexing nested values: `l[i]` from 1, negative from
-- the end, NULL out of range; `l[a:b]` with DuckDB 1.5.5's bounds; `s.k`
-- and `s['k']` on a STRUCT (a member by name regardless of case); `m['k']`
-- and `m.k` on a MAP, NULL when absent. A qualified name is a table's
-- column first, then a struct member of a column.
-- IDX-B69a: a LIST element from 1, from the end, out of range and at NULL [B-69]
SELECT [1, 2, 3][1] AS a, [1, 2, 3][-1] AS b, [1, 2, 3][4] AS c, [1, 2, 3][0] AS d, [1, 2, 3][-3] AS e, [1, 2, 3][-4] AS f, [1, 2, 3][NULL] AS g, [1, 2, 3][1 + 1] AS h
;;
-- IDX-B69b: the element's type: a decimal, a list, a struct, text, a NULL, an empty list [B-69]
SELECT [1.5, 2][2] AS a, [[1, 2], [3]][1] AS b, [[1, 2], [3]][1][2] AS c, [{'k': 1}][1] AS d, ['x', 'y'][2] AS e, [NULL][1] AS f, [][1] AS g, [1::TINYINT][1] AS h
;;
-- IDX-B69c: slices: both bounds, either omitted, negative, past the ends, reversed [B-69]
SELECT [1, 2, 3][2:3] AS a, [1, 2, 3][:2] AS b, [1, 2, 3][2:] AS c, [1, 2, 3][-2:] AS d, [1, 2, 3][0:1] AS e, [1, 2, 3][3:1] AS f, [1, 2, 3][1:10] AS g, [1, 2, 3][-10:2] AS h, [1, 2, 3][:-1] AS i, [1, 2, 3][-2:-1] AS j, [1, 2, 3][:] AS k, [1, 2, 3][-5:-4] AS l
;;
-- IDX-B69d: slice bounds of NULL, decimal and DOUBLE are NULL or rounded as CAST to BIGINT rounds [B-69]
SELECT [1, 2, 3][NULL:2] AS a, [1, 2, 3][2:NULL] AS b, [1, 2, 3][1.7:2.2] AS c, [1, 2, 3][2.5:3] AS d, [1, 2, 3][1.5::DOUBLE:2] AS e, [1, 2, 3][1:2.5::DOUBLE] AS f, [1, 2, 3][:2][1] AS g
;;
-- IDX-B69e: every slice of a three-element list from -5 to 5 [B-69]
SELECT b, e, [1, 2, 3][b:e] AS s FROM (VALUES (-5), (-4), (-3), (-2), (-1), (0), (1), (2), (3), (4), (5)) x(b), (VALUES (-5), (-4), (-3), (-2), (-1), (0), (1), (2), (3), (4), (5)) y(e) ORDER BY b, e
;;
-- IDX-B69f: text indexed and sliced as a list of its characters, out of range empty [B-69]
SELECT 'héllo'[2] AS a, 'héllo'[2:3] AS b, 'abc'[0] AS c, 'abc'[5] AS d, ''[1] AS e, 'abc'[NULL] AS f, 'abc'[-1] AS g, 'abc'[-2:] AS h
;;
-- IDX-B69g: an index that is not an integer is an error [B-69]
SELECT [1, 2][1.5]
;;
-- IDX-B69h: STRUCT members by `.` and by `['k']`, regardless of case, nested, of their types [B-69]
SELECT ({'a': 1, 'b': 'x'}).a AS a, ({'a': 1, 'b': 'x'})['b'] AS b, ({'a': 1}).A AS c, ({'a': 1})['A'] AS d, ({'a': {'b': 5}}).a.b AS e, ({'k': [1, 2]}).k[2] AS f, ({'k': 1.50}).k AS g, {'a': 1}.a AS h, [{'a': 1}][1].a AS i
;;
-- IDX-B69i: a STRUCT member no member names is an error [B-69]
SELECT ({'a': 1}).z
;;
-- IDX-B69j: a STRUCT key that is not a string is an error [B-69]
SELECT ({'a': 1})[1]
;;
-- IDX-B69k: MAP values by key: present, absent, a NULL key, by `.`, a list value indexed [B-69]
SELECT MAP {'a': 1, 'b': 2}['a'] AS a, MAP {'a': 1}['z'] AS b, MAP {'a': 1}[NULL] AS c, (MAP {'k': 1}).k AS d, MAP {'a': [1, 2]}['a'][2] AS e, MAP {'a': [1, 2]}['a'] AS f
;;
-- IDX-B69l: MAP keys compared in the type both take: an integer key by a BIGINT, a decimal and a DOUBLE [B-69]
SELECT MAP {1: 'x'}[1::BIGINT] AS a, MAP {1::BIGINT: 'y'}[1] AS b, MAP {1: 'x'}[1.5] AS c, MAP {1.5: 'x'}[1.5::DOUBLE] AS d, MAP {1: 'x'}[2] AS e
;;
-- IDX-B69m: a MAP key with no type in common with the map's keys is an error [B-69]
SELECT MAP {'a': 1}[1]
;;
-- IDX-B69n: indexing columns: a list by a column, a struct member, a map value, NULL values [B-69]
SELECT i, l[i] AS a, l[i:] AS b, s.k AS c, s['k'] AS d, m['x'] AS e FROM (SELECT 1 AS i, [10, 20] AS l, {'k': 1} AS s, MAP {'x': 5} AS m UNION ALL SELECT 2, [30], {'k': 2}, MAP {'y': 6} UNION ALL SELECT 3, NULL, NULL, NULL) r ORDER BY i
;;
-- IDX-B69o: a table alias that shadows the struct column: the alias has no column k, so `s.k` is the member [B-69]
SELECT s.k AS a, s.s.k AS b FROM (SELECT {'k': 1} AS s) s
;;
-- IDX-B69p: a table's column comes first: `t.k` is the column k of t, not the member k of the struct t [B-69]
SELECT t.k AS a, t.t.k AS b FROM (SELECT 1 AS k, {'k': 2} AS t) t
;;
-- IDX-B69q: `s.k` names table s's column k when a table s has one [B-69]
SELECT s.k AS a FROM (SELECT {'k': 1} AS s) t, (SELECT 5 AS k) s
;;
-- IDX-B69r: three parts: table, struct column, member; and struct, member, member [B-69]
SELECT r.s.k AS a, s.k.j AS b, S.K.J AS c FROM (SELECT {'k': {'j': 3}} AS s) r
;;
-- IDX-B69s: a struct column two tables have is ambiguous [B-69]
SELECT s.k FROM (SELECT {'k': 1} AS s) t, (SELECT {'k': 2} AS s) u
;;
-- IDX-B69t: struct members and list elements in WHERE, GROUP BY, HAVING, ORDER BY and an aggregate [B-69]
SELECT s.g AS g, COUNT(*) AS n, SUM(s.v) AS total, MAX(l[1]) AS top FROM (SELECT {'g': id % 2, 'v': age} AS s, [age, id] AS l FROM t) r WHERE s.v IS NOT NULL AND l[2] < 10 GROUP BY s.g HAVING SUM(s.v) > 0 ORDER BY s.g
;;
-- IDX-B69u: struct members in a join's ON and in a correlated subquery [B-69]
SELECT a.s.k AS k, b.v AS v, (SELECT MAX(c.n) FROM (SELECT 1 AS n UNION ALL SELECT 2) c WHERE c.n <= a.s.k) AS m FROM (SELECT {'k': 1} AS s UNION ALL SELECT {'k': 2}) a JOIN (SELECT 1 AS k, 'x' AS v UNION ALL SELECT 2, 'y') b ON a.s.k = b.k ORDER BY k
;;
-- IDX-B69v: a struct member of a column used bare in a subquery's own FROM, and a member of an outer row [B-69]
SELECT (SELECT s.k) AS a, (SELECT r.s.k + x.n FROM (SELECT 10 AS n) x) AS b FROM (SELECT {'k': 1} AS s) r
;;
-- IDX-B69w: TYPEOF of each form [B-69]
SELECT TYPEOF([1, 2][1]) AS a, TYPEOF([1, 2][1:2]) AS b, TYPEOF(({'a': 1.5}).a) AS c, TYPEOF(MAP {'a': [1]}['a']) AS d, TYPEOF('abc'[1]) AS e
;;
-- IDX-B69x: indexing a number is an error [B-69]
SELECT (1).k
;;
-- Nested types (B-70): CREATE TABLE and CAST take `T[]`,
-- `STRUCT(name T, ...)` and `MAP(K, V)`, nested, as DuckDB 1.5.5 writes
-- them, and text is read as a LIST, STRUCT or MAP as DuckDB parses it.
-- The engine also takes `LIST(T)` for `T[]`, which DuckDB 1.5.5 refuses
-- ("Expected a constant as type modifier"): TYP-B70r gives DuckDB `T[]`.
-- TRY_CAST to one gives NULL for each part that does not convert, as
-- DuckDB does (B-78, TYP-B78a to TYP-B78h).
-- TYP-B70a: CREATE TABLE of nested column types, INSERT and the types [B-70]
CREATE TABLE p (k INTEGER, l INTEGER[], v VARCHAR[], s STRUCT(a INTEGER, b VARCHAR), m MAP(VARCHAR, INTEGER), n STRUCT(x DECIMAL(4,1)[], y MAP(VARCHAR, STRUCT(z DATE)))[], g INTEGER[][]);
INSERT INTO p VALUES (1, [1, 2], ['x'], {'a': 1, 'b': 'x'}, MAP {'k': 1}, [{'x': [1.5, 2], 'y': MAP {'q': {'z': DATE '2024-01-01'}}}], [[1], []]), (2, NULL, [], {'b': 'y'}, MAP {}, NULL, [NULL]);
SELECT k, l, v, s, m, n, g, TYPEOF(l) AS tl, TYPEOF(v) AS tv, TYPEOF(s) AS ts, TYPEOF(m) AS tm, TYPEOF(n) AS tn, TYPEOF(g) AS tg FROM p ORDER BY k
;;
-- TYP-B70b: a nested column takes assignment casts on INSERT and UPDATE, and is indexed [B-70]
CREATE TABLE p (k INTEGER, l DECIMAL(5,1)[], s STRUCT(a BIGINT, b DOUBLE));
INSERT INTO p VALUES (1, [1, 2.25], {'b': 1, 'a': 2}), (2, [3], {'a': 4.5});
UPDATE p SET l = [k * 1.5], s = {'a': s.a + 1, 'b': k} WHERE k = 2;
SELECT k, l, s, l[1] AS f, s.a AS a, TYPEOF(l[1]) AS t FROM p ORDER BY k
;;
-- TYP-B70c: CAST of nested values to nested types, `::` and CAST, a NULL of each [B-70]
SELECT [1, 2]::DOUBLE[] AS a, CAST([1] AS VARCHAR[]) AS b, {'a': 1}::STRUCT(a BIGINT, b VARCHAR) AS c, MAP {'k': 1}::MAP(VARCHAR, DECIMAL(4,1)) AS d, CAST(NULL AS INTEGER[]) AS e, NULL::STRUCT(a INTEGER) AS f, TYPEOF(CAST(NULL AS MAP(INTEGER, VARCHAR))) AS g, TYPEOF([[1]]::BIGINT[][]) AS h
;;
-- TYP-B70d: text read as a LIST: whitespace, NULL, an empty list, nested, decimals and dates [B-70]
SELECT '[1,2]'::INTEGER[] AS a, ' [ 1 , 2 ] '::INTEGER[] AS b, '[]'::INTEGER[] AS c, '[NULL, null, 3]'::INTEGER[] AS d, '[[1],[2,3],[]]'::INTEGER[][] AS e, '[1.5, 2]'::DECIMAL(4,1)[] AS f, '[2020-01-01]'::DATE[] AS g, '[ ]'::INTEGER[] AS h, '[true, false]'::BOOLEAN[] AS i
;;
-- TYP-B70e: text read as a LIST of VARCHAR: quotes hold commas and spaces, a quoted NULL is text [B-70]
SELECT '[a, "b c", ''d'', NULL, "NULL", '' x '']'::VARCHAR[] AS a, '["a,b"]'::VARCHAR[] AS b, '[{a}]'::VARCHAR[] AS c, '[[a]]'::VARCHAR[] AS d, '[a,]'::VARCHAR[] AS e, '["a""b"]'::VARCHAR[] AS f, '[ab cd]'::VARCHAR[] AS g
;;
-- TYP-B70f: text read as a STRUCT: unquoted and quoted keys, a member not written NULL, a repeated key the last, nested [B-70]
SELECT '{a: 1, b: x}'::STRUCT(a INTEGER, b VARCHAR) AS a, '{''a'': 1}'::STRUCT(a INTEGER, b VARCHAR) AS b, '{"a": 2}'::STRUCT(a INTEGER) AS c, '{}'::STRUCT(a INTEGER) AS d, '{a: NULL}'::STRUCT(a INTEGER) AS e, '{a: "x, y"}'::STRUCT(a VARCHAR) AS f, '{a: 1, a: 2}'::STRUCT(a INTEGER) AS g, '{a: [1, 2]}'::STRUCT(a INTEGER[]) AS h, '[{a: 1}, {a: 2}]'::STRUCT(a INTEGER)[] AS i, '{a: 1}'::STRUCT(a INTEGER, b STRUCT(c INTEGER)) AS j
;;
-- TYP-B70g: text read as a MAP [B-70]
SELECT '{a=1, b=2}'::MAP(VARCHAR, INTEGER) AS a, '{}'::MAP(VARCHAR, INTEGER) AS b, '{a=[1,2], b=NULL}'::MAP(VARCHAR, INTEGER[]) AS c, '{ k = v }'::MAP(VARCHAR, VARCHAR) AS d, '{1=x}'::MAP(INTEGER, VARCHAR) AS e
;;
-- TYP-B70h: text that is no LIST is an error [B-70]
SELECT '1,2'::INTEGER[]
;;
-- TYP-B70i: an element that does not convert is an error [B-70]
SELECT '[1,x]'::INTEGER[]
;;
-- TYP-B70j: text that does not close is an error [B-70]
SELECT '[1,2'::INTEGER[]
;;
-- TYP-B70k: a STRUCT key that names no member, or in another case, is an error [B-70]
SELECT '{A: 2}'::STRUCT(a INTEGER)
;;
-- TYP-B70l: a MAP key written twice is an error [B-70]
SELECT '{a=1, a=2}'::MAP(VARCHAR, INTEGER)
;;
-- TYP-B70m: a NULL MAP key is an error [B-70]
SELECT '{NULL=1}'::MAP(VARCHAR, INTEGER)
;;
-- TYP-B70n: TRY_CAST to a LIST gives NULL for each element that does not convert [B-70, B-78]
SELECT TRY_CAST('[x]' AS INTEGER[])
;;
-- TYP-B70o: text inserted into nested columns is read as their types [B-70]
CREATE TABLE p (k INTEGER, l INTEGER[], s STRUCT(a INTEGER), m MAP(VARCHAR, DATE));
INSERT INTO p VALUES (1, '[1, 2]', '{a: 3}', '{d=2024-01-02}');
SELECT k, l, s, m FROM p
;;
-- TYP-B70p: a duplicate STRUCT member name is an error [B-70]
CREATE TABLE p (s STRUCT(a INTEGER, A VARCHAR))
;;
-- TYP-B70q: a nested value cast to text and back [B-70]
SELECT CAST(CAST([1, 2] AS VARCHAR) AS INTEGER[]) AS a, CAST(CAST({'a': 1, 'b': 'x y'} AS VARCHAR) AS STRUCT(a INTEGER, b VARCHAR)) AS b, CAST(CAST(MAP {'k': 1} AS VARCHAR) AS MAP(VARCHAR, INTEGER)) AS c
;;
-- TYP-B70r: `LIST(T)` is `T[]`, in CREATE TABLE and CAST, nested [B-70]
-- DUCK: CREATE TABLE p (l INTEGER[], n VARCHAR[][]);
-- DUCK: INSERT INTO p VALUES ([1], [['x']]);
-- DUCK: SELECT l, n, CAST([1] AS VARCHAR[]) AS c, TYPEOF(n) AS t FROM p;
CREATE TABLE p (l LIST(INTEGER), n LIST(LIST(VARCHAR)));
INSERT INTO p VALUES ([1], [['x']]);
SELECT l, n, CAST([1] AS LIST(VARCHAR)) AS c, TYPEOF(n) AS t FROM p
;;
-- TYP-B79a: `LIST(T)` as a type, which DuckDB refuses ("Expected a constant as type modifier") [B-79]
-- extensions: TYP-B79a
SELECT CAST([1, 2] AS LIST(INTEGER)) AS a, CAST('[x]' AS LIST(VARCHAR)) AS b
;;
-- Text inside a nested value (B-74): CAST to VARCHAR quotes a string, or the
-- text of any other type that is not nested, that is empty, starts or ends
-- with whitespace, is NULL in any case, or holds one of " ' ( ) , : = [ ] { },
-- with a ' or \ inside written \' and \; a STRUCT key is always quoted. The
-- text reads back: in quotes \ takes the next character as it is.
-- NST-B74a: strings inside a LIST that the text reader would split, and plain ones [B-74]
SELECT CAST(['a:b', 'd,e', '', 'NULL', 'null', ' a', 'a ', 'a b', 'a\b', 'it''s', 'x"y', '[a]', '{a}', '(a)', 'a=b', 'é', NULL] AS VARCHAR) AS a, CAST([chr(9) || 'a', 'a' || chr(10), 'a' || chr(9) || 'b', 'NULLx', 'it''s\x'] AS VARCHAR) AS b
;;
-- NST-B74b: a timestamp, time and interval inside a nested value are quoted, a date and a number are not [B-74]
SELECT CAST([[TIMESTAMP '2024-01-02 03:04:05.5']] AS VARCHAR) AS a, CAST([INTERVAL 25 HOUR, INTERVAL 1 DAY, INTERVAL '1 day 2 hours'] AS VARCHAR) AS b, CAST([TIME '01:02:03'] AS VARCHAR) AS c, CAST([DATE '2024-01-02'] AS VARCHAR) AS d, CAST([-1.5, 2] AS VARCHAR) AS e, CAST([true] AS VARCHAR) AS f
;;
-- NST-B74c: STRUCT keys are always quoted, MAP keys and values as list elements [B-74]
SELECT CAST({'k': 'a,b', 'a b': 'y', 'it''s': 'z', 'q': {'z': 'a b', 'w': ''}} AS VARCHAR) AS a, CAST(MAP {'a,b': 'c:d', 'x': '', 'NULL': 'NULL', 'k=v': 'v=k', 'a b': ' '} AS VARCHAR) AS b, CAST(MAP {[1]: 'x'} AS VARCHAR) AS c, CAST([{'k': 'a:b'}] AS VARCHAR) AS d
;;
-- NST-B74d: awkward strings cast to text and back [B-74]
SELECT CAST(CAST(['it''s', 'a\b', 'a\\b', '', 'NULL', ' a', 'a:b', 'x"y', '[a]', chr(9) || 'a'] AS VARCHAR) AS VARCHAR[]) = ['it''s', 'a\b', 'a\\b', '', 'NULL', ' a', 'a:b', 'x"y', '[a]', chr(9) || 'a'] AS a, CAST(CAST({'it''s': 'a,b', 'k': ''} AS VARCHAR) AS STRUCT("it's" VARCHAR, k VARCHAR)) AS b, CAST(CAST(MAP {'a=b': 'c\d', 'NULL': ' '} AS VARCHAR) AS MAP(VARCHAR, VARCHAR)) AS c, CAST(CAST([[TIMESTAMP '2024-01-02 03:04:05.5']] AS VARCHAR) AS TIMESTAMP[][]) AS d, CAST(CAST([INTERVAL '1 day 2 hours', INTERVAL 90 MINUTE] AS VARCHAR) AS INTERVAL[]) AS e
;;
-- NST-B74e: in quotes \ takes the next character as it is; outside it is kept [B-74]
SELECT CAST('[''it\''s'', ''a\\b'', a\b, ''\x'', "q\"r", ''a''''b'']' AS VARCHAR[]) AS a, CAST('{''it\''s'': 1}' AS STRUCT("it's" INTEGER)) AS b, CAST('{''a\=b''=1}' AS MAP(VARCHAR, INTEGER)) AS c
;;
-- IDX-B75a: a member of a parenthesized value answers as the member [B-75]
SELECT (s).k, ((s)).k, (s.z).q, (s).z.q, (t.s).k, (S).K FROM (SELECT {'k': 1, 'z': {'q': 2}} AS s) t
;;
-- IDX-B76a: an index of a column written in another case answers as the column's [B-76]
SELECT L[1], L[1:2], T.L[1], S['K'], ST.a['b'] FROM (SELECT [1, 2] AS l, {'k': 1} AS s, {'a': {'b': 2}} AS st) t
;;
-- IDX-B81a: a slice with a positive step, omitted bounds and bounds past either end [B-81]
SELECT [1,2,3,4,5][1:3:2] AS a, [1,2,3,4,5][1:5:2] AS b, [1,2,3,4,5][:4:3] AS c, [1,2,3,4,5][2: :2] AS d, [1,2,3,4,5][0:10:3] AS e, [1,2,3,4,5][-4:-2:2] AS f, [1,2,3,4,5][2:4:3] AS g, [1,2,3][1:3:9223372036854775807] AS h, [[1],[2],[3]][1:3:2] AS i, [1,2,3][1:3:] AS j
;;
-- IDX-B81b: a slice with a negative step walks back, an omitted begin the end and an omitted end the start [B-81]
SELECT [1,2,3,4,5][5:1:-1] AS a, [1,2,3,4,5][5:1:-2] AS b, [1,2,3,4,5][1:5:-1] AS c, [1,2,3,4,5][: :-1] AS d, [1,2,3,4,5][:-1:-1] AS e, [1,2,3,4,5][-1: :-1] AS f, [1,2,3,4,5][3: :-1] AS g, [1,2,3,4,5][:3:-1] AS h, [1,2,3,4,5][10:0:-2] AS i, [1,2,3][3:1:-9223372036854775808] AS j, [1,2,3,4,5][0:5:-1] AS k
;;
-- IDX-B81c: a step per row, NULL, a zero step over no element, and the names DuckDB writes [B-81]
SELECT l[a:b:s] AS r, l[1:3:2], l[:3:2], l[2: :2], l[: :-1], [l[1]][3:1:0] AS z FROM (VALUES ([1,2,3,4,5], 1, 5, 2), ([1,2,3,4,5], 5, 1, -2), ([1,2,3], 1, 3, NULL), (NULL, 1, 2, 1)) v(l, a, b, s)
;;
-- IDX-B81d: a zero step over an element is refused [B-81]
SELECT [id, age][1:2:0] FROM t
;;
-- IDX-B81e: a step over text is refused [B-81]
SELECT name[1:3:2] FROM t
;;
-- A string literal key into a MAP of another key type is cast to the key
-- type, as DuckDB 1.5.5 casts a string literal (B-77); text that does not
-- convert is an error, and a VARCHAR value that is no literal is refused
-- in both.
-- IDX-B77c: a string literal key that does not convert to the key type is an error [B-77]
SELECT MAP {1: 2}['x']
;;
-- IDX-B77e: a string literal key past the key type's range is an error [B-77]
SELECT MAP {1::TINYINT: 2}['300']
;;
-- IDX-B77f: a string literal key that is no LIST of the key's elements is an error [B-77]
SELECT MAP {[1]: 2}['[x]']
;;
-- IDX-B77g: a VARCHAR value that is no literal is refused as a key of another type [B-77]
SELECT MAP {1: 2}[name] FROM t
;;
-- TRY_CAST to a LIST, STRUCT or MAP (B-78) casts each part as TRY_CAST
-- does, NULL where a part does not convert, at any depth, as DuckDB 1.5.5
-- does; text that does not read as the shape is NULL at the level it fails.
-- DuckDB gives a MAP whose key does not convert a NULL key (`{1=NULL,
-- invalid}`, which its JSON output drops), a MAP no other path can make;
-- the engine gives the map NULL, as both read text whose key does not
-- convert (TYP-B78f).
-- extensions: TYP-B78f
-- TYP-B78a: TRY_CAST of nested values: a LIST, a STRUCT, a MAP's values, nested within nested, out of range, a bad date, NULL elements, the types [B-78]
SELECT TRY_CAST(['1', 'x'] AS INTEGER[]) AS a, TRY_CAST({'a': '1', 'b': 'x'} AS STRUCT(a INTEGER, b INTEGER)) AS b, TRY_CAST(MAP {'1': 'x', '2': '3'} AS MAP(INTEGER, INTEGER)) AS c, TRY_CAST([['1', 'x'], ['2']] AS INTEGER[][]) AS d, TRY_CAST([{'a': 'x'}] AS STRUCT(a INTEGER)[]) AS e, TRY_CAST({'l': ['1', 'q']} AS STRUCT(l INTEGER[])) AS f, TRY_CAST([300, 1] AS TINYINT[]) AS g, TRY_CAST(['2020-13-01', '2020-01-02'] AS DATE[]) AS h, TRY_CAST(['1', NULL] AS INTEGER[]) AS i, TRY_CAST(MAP {'a': ['1', 'x']} AS MAP(VARCHAR, INTEGER[])) AS j, TRY_CAST({'a': {'b': 'x', 'c': '1'}} AS STRUCT(a STRUCT(b INTEGER, c INTEGER))) AS k, TRY_CAST([MAP {'1': 'x'}] AS MAP(INTEGER, INTEGER)[]) AS l, TRY_CAST([1.5, 1e300] AS INTEGER[]) AS m, TYPEOF(TRY_CAST(['1'] AS INTEGER[])) AS n, TRY_CAST(NULL AS INTEGER[]) AS o, TRY_CAST([1, 2] AS INTEGER[]) AS p
;;
-- TYP-B78b: TRY_CAST of text: a part that does not convert is NULL there, text that is no LIST, STRUCT or MAP NULL at its level [B-78]
SELECT TRY_CAST('[1, x]' AS INTEGER[]) AS a, TRY_CAST('[[1,x],[2]]' AS INTEGER[][]) AS b, TRY_CAST('[1, 2' AS INTEGER[]) AS c, TRY_CAST('{a: x}' AS STRUCT(a INTEGER)) AS d, TRY_CAST('{b: 1}' AS STRUCT(a INTEGER)) AS e, TRY_CAST('[{a: x}, {b: 1}]' AS STRUCT(a INTEGER)[]) AS f, TRY_CAST('{x=1}' AS MAP(INTEGER, INTEGER)) AS g, TRY_CAST('{1=y, 2=3}' AS MAP(INTEGER, INTEGER)) AS h, TRY_CAST('[{x=1}, {1=2}]' AS MAP(INTEGER, INTEGER)[]) AS i, TRY_CAST(' x ' AS INTEGER[]) AS j, TRY_CAST('{NULL=1}' AS MAP(INTEGER, INTEGER)) AS k, TRY_CAST('[[1], x]' AS INTEGER[][]) AS l, TRY_CAST('[1, [2]]' AS INTEGER[]) AS m, TRY_CAST('{a: [1, 2}' AS STRUCT(a INTEGER[])) AS n, TRY_CAST('{1=[x]}' AS MAP(INTEGER, INTEGER[])) AS o, TRY_CAST('[1,é]' AS BLOB[]) AS p
;;
-- TYP-B78c: TRY_CAST with no conversion of the shape or of a part is NULL there [B-78]
SELECT TRY_CAST(1 AS INTEGER[]) AS a, TRY_CAST([1] AS STRUCT(a INTEGER)) AS b, TRY_CAST(MAP {1: 2} AS INTEGER[]) AS c, TRY_CAST([DATE '2020-01-01'] AS INTEGER[]) AS d, TRY_CAST([true] AS DATE[]) AS e, TRY_CAST({'a': 1} AS INTEGER[]) AS f, TRY_CAST([1] AS MAP(INTEGER, INTEGER)) AS g, TRY_CAST({'a': 1, 'b': 'x'} AS STRUCT(a INTEGER, c INTEGER)) AS h
;;
-- TYP-B78d: under TRY_CAST, a MAP key read twice from text is still an error [B-78]
SELECT TRY_CAST('{1=2, 01=3}' AS MAP(INTEGER, INTEGER))
;;
-- TYP-B78e: under TRY_CAST, a STRUCT with no member in common is still an error [B-78]
SELECT TRY_CAST({'a': 1} AS STRUCT(b INTEGER))
;;
-- TYP-B78f: a MAP key that does not convert makes the map NULL, where DuckDB gives a NULL key [B-78]
SELECT TRY_CAST(MAP {'1': 'x', 'y': '2'} AS MAP(INTEGER, INTEGER)) AS a, TRY_CAST(MAP {'1': '2'} AS MAP(INTEGER, INTEGER)) AS b
;;
-- TYP-B78g: TRY_CAST over a table's columns [B-78]
SELECT id, TRY_CAST([name, CAST(age AS VARCHAR)] AS INTEGER[]) AS a, TRY_CAST({'n': name, 'a': CAST(age AS VARCHAR)} AS STRUCT(n INTEGER, a INTEGER)) AS b, TRY_CAST(MAP {'k': name} AS MAP(VARCHAR, DATE)) AS c FROM t ORDER BY id
;;
-- TYP-B78h: TRY_CAST in a WHERE and a GROUP BY [B-78]
SELECT TRY_CAST([v] AS INTEGER[]) AS l, count(*) AS n FROM (VALUES ('1'), ('x'), ('1'), (NULL)) q(v) WHERE TRY_CAST([v] AS INTEGER[]) IS NOT NULL GROUP BY l ORDER BY l
;;
-- MAP keys that are LISTs, STRUCTs or BLOBs (B-103) are found and kept
-- apart by value, as DuckDB 1.5.5 finds them: an index, map_extract, a
-- key read twice, a cast, DISTINCT, GROUP BY and a join over such maps.
-- MAP-B103a: an index finds a LIST, STRUCT or BLOB key by value: a LIST, a STRUCT, a STRUCT holding a LIST, a LIST holding NULL, a BLOB, a LIST of LISTs, absent, the second key, the types [B-103]
SELECT MAP {[1, 2]: 'l'}[[1, 2]] AS a, MAP {{'a': 1}: 's'}[{'a': 1}] AS b, MAP {{'a': [1]}: 1}[{'a': [1]}] AS c, MAP {[1, NULL]: 1}[[1, NULL]] AS d, MAP {CAST('\x01' AS BLOB): 1}[CAST('\x01' AS BLOB)] AS e, MAP {[[1]]: 'n'}[[[1]]] AS f, MAP {[1, 2]: 'l'}[[1, 3]] AS g, MAP {[1]: 'a', [2]: 'b'}[[2]] AS h, TYPEOF(MAP {[1, 2]: 'l'}[[1, 2]]) AS i, TYPEOF(MAP {CAST('\x01' AS BLOB): 1}) AS j
;;
-- MAP-B103d: a map of a VALUES row looked up by a LIST key [B-103]
SELECT m[[1]] AS a, m[[2]] AS b FROM (VALUES (MAP {[1]: 'a', [2]: 'b'}), (MAP {[2]: 'c'})) q(m) ORDER BY b
;;
-- MAP-B103e: a LIST key written twice is an error [B-103]
SELECT MAP {[1]: 'a', [1]: 'b'}
;;
-- MAP-B103f: a STRUCT key written twice is an error [B-103]
SELECT MAP {{'a': 1}: 'a', {'a': 1}: 'b'}
;;
-- MAP-B103h: a LIST key read twice from text is an error [B-103]
SELECT CAST('{[1]=a, [1]=b}' AS MAP(INTEGER[], VARCHAR))
;;
-- MAP-B103i: a MAP cast to LIST keys of another type, looked up by value [B-103]
SELECT CAST(MAP {['1']: 'a', ['2']: 'b'} AS MAP(INTEGER[], VARCHAR))[[2]] AS a, TRY_CAST(MAP {['1']: 'a'} AS MAP(INTEGER[], VARCHAR))[[1]] AS b
;;
-- MAP-B103j: maps with LIST keys compared, counted DISTINCT, grouped and joined by value [B-103]
SELECT MAP {[1]: 'a'} = MAP {[1]: 'a'} AS a, MAP {[1]: 'a'} = MAP {[2]: 'a'} AS b, (SELECT count(DISTINCT m) FROM (VALUES (MAP {[1]: 'a'}), (MAP {[1]: 'a'}), (MAP {[2]: 'a'})) q(m)) AS c, (SELECT count(*) FROM (VALUES (MAP {[1]: 'a'})) x(m) JOIN (VALUES (MAP {[1]: 'a'})) y(m) ON x.m = y.m) AS d
;;
-- MAP-B110a: MAPs of the same entries in another order are two values for DISTINCT and GROUP BY, as DuckDB compares them in order
SELECT count(DISTINCT m) AS a, (SELECT count(*) FROM (SELECT m FROM (VALUES (MAP {1: 'a', 2: 'b'}), (MAP {2: 'b', 1: 'a'})) r(m) GROUP BY m)) AS b FROM (VALUES (MAP {1: 'a', 2: 'b'}), (MAP {2: 'b', 1: 'a'})) q(m)
;;
-- The table functions range and generate_series, as DuckDB 1.5.5 makes them: BIGINT, TIMESTAMP and lateral.
-- TF-01: range(stop) counts up from 0, the stop left out
SELECT * FROM range(5)
;;
-- TF-02: range(start, stop, step)
SELECT * FROM range(1, 10, 3)
;;
-- TF-03: generate_series keeps the stop
SELECT * FROM generate_series(1, 10, 3)
;;
-- TF-04: a negative step counts down
SELECT * FROM range(5, 0, -2)
;;
-- TF-05: an empty series
SELECT count(*) AS n FROM range(0)
;;
-- TF-06: a TIMESTAMP series by a month, each value the previous shifted
SELECT * FROM generate_series(TIMESTAMP '2024-01-31', TIMESTAMP '2024-05-31', INTERVAL 1 MONTH)
;;
-- TF-07: a series of an earlier entry's column, lateral
SELECT v, r FROM (VALUES (1), (3)) q(v), range(v) s(r) ORDER BY v, r
;;
-- TF-08: two series joined, each under its alias and column name
SELECT r, x FROM range(3) s(r) JOIN range(2) u(x) ON r = x ORDER BY r
;;
-- TF-09: a NULL argument gives no rows
SELECT * FROM range(NULL)
;;
-- TF-10: a series past one batch, counted and its largest value
SELECT count(*) AS n, max(range) AS m FROM range(1000000)
;;
-- TF-11: a filter on the series' column
SELECT g FROM generate_series(1, 3) AS t(g) WHERE g > 1 ORDER BY g
;;
-- TF-12: a zero step is an error
SELECT * FROM range(1, 5, 0)
;;
-- CSV-01: a ; file is sniffed: its delimiter and header; each entry selects its columns by name, so a
-- header detected wrongly is an error
SELECT id, name, score FROM '@FIXTURES/semicolon.csv' ORDER BY id
;;
-- CSV-02: a | file is sniffed
SELECT id, name FROM '@FIXTURES/pipe.csv' ORDER BY id
;;
-- CSV-03: a tab file is sniffed
SELECT id, name FROM '@FIXTURES/tab.csv' ORDER BY id
;;
-- CSV-04: a file quoting with ' is sniffed
SELECT id, name FROM '@FIXTURES/single.csv' ORDER BY id
;;
-- CSV-05: a file escaping with \ is sniffed
SELECT id, name FROM '@FIXTURES/escaped.csv' ORDER BY id
;;
-- CSV-06: a file of numbers has no header
SELECT column0, column1 FROM '@FIXTURES/numbers.csv' ORDER BY column0
;;
-- CSV-07: a file of text alone takes its first line as a header
SELECT ann, x FROM '@FIXTURES/text.csv'
;;
-- CSV-08: a text column over a number column has no header
SELECT column0, column1 FROM '@FIXTURES/headless.csv' ORDER BY column0
;;
-- CSV-09: read_csv keeps a fixed header and still sniffs the delimiter
SELECT column0, column1, column2 FROM read_csv('@FIXTURES/semicolon.csv', header = false) ORDER BY column0
;;
-- LENGTH, LEN and ARRAY_LENGTH of a LIST count its elements (B-112), as
-- DuckDB 1.5.5 answers them; text LENGTH is unchanged; ARRAY_LENGTH's
-- dimension other than 1 is DuckDB's Not implemented error; a STRUCT or a
-- MAP is no argument of any of them.
-- LEN-B112a: the element counts of a LIST: two, empty, nested, a NULL element, a NULL list, the dimension 1 and NULL, CHAR_LENGTH, the types [B-112]
SELECT length([1, 2]) AS a, len([1, 2]) AS b, array_length([1, 2]) AS c, char_length([1, 2]) AS d, length([]) AS e, length([[1, 2], [3]]) AS f, array_length([[1, 2], [3]], 1) AS g, length([NULL]) AS h, length(CAST(NULL AS INTEGER[])) AS i, array_length([1, 2], NULL) AS j, array_length(CAST(NULL AS INTEGER[]), 1) AS k, array_length([], 1) AS l, TYPEOF(length([1])) AS m, TYPEOF(array_length([1], 1)) AS n
;;
-- LEN-B112b: the counts of a LIST column, a NULL row and an empty one [B-112]
SELECT id, length(l) AS a, len(l) AS b, array_length(l) AS c, array_length(l, 1) AS d FROM (VALUES (1, [1, 2, 3]), (2, []), (3, NULL), (4, [NULL, NULL])) q(id, l) ORDER BY id
;;
-- LEN-B112c: text LENGTH and LEN count characters as before; NULL is a BIGINT NULL [B-112]
SELECT id, length(name) AS a, len(name) AS b, length('héllo') AS c, len('abc') AS d, length(NULL) AS e, len(NULL) AS f, array_length(NULL) AS g, TYPEOF(len('abc')) AS h FROM t ORDER BY id
;;
-- LEN-B112d: a dimension other than 1 is an error [B-112]
SELECT array_length([[1, 2], [3]], 2)
;;
-- LEN-B112e: a dimension of 0 is an error [B-112]
SELECT array_length([1, 2], 0)
;;
-- LEN-B112f: a dimension of a column is checked on each row [B-112]
SELECT array_length([1, 2], d) FROM (VALUES (1), (2)) q(d)
;;
-- LEN-B112g: a NULL dimension of a column is NULL [B-112]
SELECT d, array_length([1, 2], d) AS a FROM (VALUES (1), (NULL)) q(d) ORDER BY d
;;
-- LEN-B112h: a decimal dimension is an error [B-112]
SELECT array_length([1, 2], 1.5)
;;
-- LEN-B112i: LENGTH of a STRUCT is an error [B-112]
SELECT length({'a': 1})
;;
-- LEN-B112j: LENGTH of a MAP is an error [B-112]
SELECT length(MAP {1: 2})
;;
-- LEN-B112k: LEN of a STRUCT is an error [B-112]
SELECT len({'a': 1})
;;
-- LEN-B112l: ARRAY_LENGTH of a MAP is an error [B-112]
SELECT array_length(MAP {1: 2})
;;
-- LEN-B112m: ARRAY_LENGTH of text is an error [B-112]
SELECT array_length('abc')
;;
-- LEN-B112n: LENGTH takes one argument [B-112]
SELECT length([1, 2], 1)
;;
-- Nested functions (B-19): DuckDB 1.5.5's struct_extract, map_extract,
-- map_keys, map_values and list_extract, and the map functions of the IDX-B77
-- and MAP-B103 groups. map_extract is a LIST of the value (1.5.5), empty when
-- there is none.
-- FUN-B19a: struct_extract: a member by name regardless of case, of NULL, nested, its type [B-19]
SELECT struct_extract({'a': 1, 'b': 'x'}, 'b') AS a, struct_extract({'a': 1}, 'A') AS b, struct_extract(NULL, 'a') AS c, struct_extract({'k': {'z': 2}}, 'k') AS d, TYPEOF(struct_extract({'a': 1.5}, 'a')) AS e
;;
-- FUN-B19b: struct_extract of a missing member is an error [B-19]
SELECT struct_extract({'a': 1}, 'z')
;;
-- FUN-B19c: struct_extract of a LIST is an error [B-19]
SELECT struct_extract([1], 1)
;;
-- FUN-B19d: struct_extract with an integer key of a named struct is an error [B-19]
SELECT struct_extract({'a': 1}, 1 + 1)
;;
-- FUN-B19i: map_extract: a LIST of the value, empty when absent or the key NULL, of a NULL value, its type [B-19]
SELECT map_extract(MAP {'a': 1}, 'a') AS a, map_extract(MAP {'a': 1}, 'z') AS b, map_extract(MAP {'a': 1}, NULL) AS c, map_extract(MAP {'a': NULL::INTEGER}, 'a') AS d, map_extract(NULL::MAP(INTEGER, INTEGER), 1) AS e, map_extract(MAP {1: 2}, 1.5) AS f, TYPEOF(map_extract(MAP {'a': 1}, 'a')) AS g, map_extract(MAP {1: 2}, 1::BIGINT) AS h
;;
-- FUN-B19j: map_keys and map_values: LISTs of the keys and the values, of an empty and a NULL map, their types [B-19]
SELECT map_keys(MAP {'a': 1, 'b': 2}) AS a, map_values(MAP {'a': 1, 'b': 2}) AS b, map_keys(MAP {}) AS c, TYPEOF(map_keys(MAP {})) AS d, map_keys(NULL::MAP(INTEGER, INTEGER)) AS e, map_values(MAP {'a': [1]}) AS f, TYPEOF(map_values(MAP {'a': [1]})) AS g, TYPEOF(map_keys(MAP {1.5: 'x'})) AS h
;;
-- FUN-B19k: map_keys of a LIST is an error [B-19]
SELECT map_keys([1])
;;
-- FUN-B19l: map_extract with one argument is an error [B-19]
SELECT map_extract(MAP {'a': 1})
;;
-- FUN-B19m: list_extract: from 1, from the end, out of range, at NULL, of text and NULL, its type [B-19]
SELECT list_extract([1, 2, 3], -1) AS a, list_extract([1, 2], 5) AS b, list_extract([1, 2], NULL) AS c, list_extract('abc', 2) AS d, list_extract(NULL, 1) AS e, TYPEOF(list_extract([1.5], 1)) AS f, list_extract([[1, 2]], 1) AS g
;;
-- FUN-B19n: list_extract with a decimal index is an error [B-19]
SELECT list_extract([1, 2], 1.0)
;;
-- FUN-B19o: list_extract of a STRUCT is an error [B-19]
SELECT list_extract({'a': 1}, 'a')
;;
-- FUN-B19s: the types of each function and index of NULL: text for an integer index, a LIST of NULLs for a map function [B-19]
SELECT TYPEOF((NULL)[1]) AS a, TYPEOF(list_extract(NULL, 1)) AS b, TYPEOF(struct_extract(NULL, 'a')) AS c, TYPEOF(map_keys(NULL)) AS d, TYPEOF(map_extract(NULL, 1)) AS e, TYPEOF(map_values(NULL)) AS f, TYPEOF((NULL)['a']) AS g, TYPEOF((NULL)[1:2]) AS h, TYPEOF((NULL).a) AS i, TYPEOF((NULL)[NULL]) AS j, map_keys(NULL) AS k
;;
-- IDX-B77a: a string literal key read as the map's key type: integers, decimals, a DOUBLE, a timestamp, a boolean, absent, the types [B-77]
SELECT MAP {1: 2}['1'] AS a, map_extract(MAP {1: 2}, '1') AS b, MAP {1: 2}['3'] AS c, map_extract(MAP {1: 2}, '3') AS d, MAP {1::BIGINT: 'x'}['-0'] AS e, MAP {1.5: 2}['1.5'] AS f, MAP {2.5::DOUBLE: 1}['2.5'] AS g, MAP {TIMESTAMP '2020-01-01 10:00:00': 1}['2020-01-01 10:00:00'] AS j, MAP {true: 1}['t'] AS k, TYPEOF(MAP {1: 2}['1']) AS l, TYPEOF(map_extract(MAP {1: 2}, '1')) AS m, MAP {1: 2}['  1 '] AS n, map_extract(MAP {1: 'a', 2: 'b'}, '2') AS o
;;
-- IDX-B77b: a string literal key into a map of a table's column [B-77]
SELECT id, MAP {id: name}['2'] AS a, map_extract(MAP {id: age}, '3') AS b FROM t ORDER BY id
;;
-- IDX-B77d: map_extract of a string literal key that does not convert is an error [B-77]
SELECT map_extract(MAP {1: 2}, 'x')
;;
-- IDX-B77h: text made by an expression is no literal, and is refused [B-77]
SELECT map_extract(MAP {1: 2}, '1' || '')
;;
-- MAP-B103b: map_extract finds a LIST, STRUCT or BLOB key by value, an empty list when absent [B-103]
SELECT map_extract(MAP {[1, 2]: 'l'}, [1, 2]) AS a, map_extract(MAP {{'a': 1, 'b': 'x'}: 2}, {'a': 1, 'b': 'x'}) AS b, map_extract(MAP {CAST('ab' AS BLOB): 3}, CAST('ab' AS BLOB)) AS c, map_extract(MAP {[1]: 'a'}, [2]) AS d, map_keys(MAP {[[1]]: 1}) AS e, map_values(MAP {[1]: 'a', [2]: 'b'}) AS f
;;
-- MAP-B103c: LIST keys of a table's columns, and a map from VALUES [B-103]
SELECT id, MAP {[id]: name}[[id]] AS a, map_extract(MAP {[id, 1]: age}, [id, 1]) AS b, MAP {{'k': id}: name}[{'k': id}] AS c FROM t ORDER BY id
;;
-- MAP-B103g: text read as a MAP of LIST keys, looked up by value [B-103]
SELECT CAST('{[1]=a, [2]=b}' AS MAP(INTEGER[], VARCHAR))[[2]] AS a, map_extract(CAST('{[1, 2]=x}' AS MAP(INTEGER[], VARCHAR)), [1, 2]) AS b
;;
-- MAP-B103k: maps with STRUCT keys grouped by value [B-103]
SELECT map_keys(m) AS k, count(*) AS n FROM (VALUES (MAP {{'a': 1}: 'x'}), (MAP {{'a': 1}: 'x'}), (MAP {{'a': 2}: 'x'})) q(m) GROUP BY m ORDER BY n
;;
-- MAP-B103l: a LIST or STRUCT key of another element type is converted to the keys' type [B-103]
SELECT MAP {[1::BIGINT]: 'a'}[[1]] AS a, map_extract(MAP {[1::BIGINT]: 'a'}, [1]) AS b, MAP {{'a': 1::BIGINT}: 'x'}[{'a': 1}] AS c, MAP {[1]: 'a'}[[1::BIGINT]] AS d, MAP {[1.5]: 'a'}[[1.5::DOUBLE]] AS e, TYPEOF(MAP {[1::BIGINT]: 'a'}[[1]]) AS f
;;
-- map_contains and element_at (B-111), as DuckDB 1.5.5 answers them.
-- MAP-B111a: map_contains: present, absent, a NULL key, a NULL map, an empty map, a LIST key, a text literal key, a decimal key, the type [B-111]
SELECT map_contains(MAP {1: 2}, 1) AS a, map_contains(MAP {1: 2}, 3) AS b, map_contains(MAP {1: 2}, NULL) AS c, map_contains(NULL, 1) AS d, map_contains(MAP {}, 1) AS e, map_contains(MAP {[1]: 2}, [1]) AS f, map_contains(MAP {1: 2}, '1') AS g, map_contains(MAP {1: 2}, 1.5) AS h, TYPEOF(map_contains(MAP {1: 2}, 1)) AS i
;;
-- MAP-B111b: map_contains of a column key, NULL on a NULL key [B-111]
SELECT x, map_contains(MAP {1: 'a'}, x) AS a FROM (VALUES (1), (NULL), (5)) q(x) ORDER BY x
;;
-- MAP-B111c: map_contains of a text literal that does not convert is an error [B-111]
SELECT map_contains(MAP {1: 2}, 'x')
;;
-- MAP-B111d: map_contains of a LIST is an error [B-111]
SELECT map_contains([1], 1)
;;
-- MAP-B111e: map_contains takes two arguments [B-111]
SELECT map_contains(MAP {1: 2})
;;
-- MAP-B111f: element_at is map_extract: present, absent, a NULL key, a NULL map, a text literal key, a LIST key, the type [B-111]
SELECT element_at(MAP {1: 2}, 1) AS a, element_at(MAP {1: 2}, 3) AS b, element_at(MAP {1: 2}, NULL) AS c, element_at(NULL, 1) AS d, element_at(MAP {1: 2}, '1') AS e, element_at(MAP {[1, 2]: 'l'}, [1, 2]) AS f, TYPEOF(element_at(MAP {1: 2}, 1)) AS g
;;
-- MAP-B111g: element_at of a LIST is an error [B-111]
SELECT element_at([1, 2], 1)
;;
-- The builders (B-19, B-111): struct_pack, list_value, MAP(keys, values) and
-- map_from_entries, as DuckDB 1.5.5 answers them, with its errors for lists of
-- other lengths, NULL keys and repeated keys. A row value is refused outside
-- IN, where DuckDB reads it as an unnamed STRUCT (MAP-B111zb).
-- deviations: MAP-B111zb
-- FUN-B19e: struct_pack: named members, NULL, nested, the types, a member of it [B-19]
SELECT struct_pack(k := 1, v := 'x') AS a, struct_pack(a := NULL) AS b, TYPEOF(struct_pack(k := 1, v := 'x')) AS c, TYPEOF(struct_pack(a := NULL)) AS d, struct_pack(a := [1, 2], b := struct_pack(c := 1.5)) AS e, struct_pack(a := 1).a AS f
;;
-- FUN-B19f: struct_pack of an unnamed argument is an error [B-19]
SELECT struct_pack(1)
;;
-- FUN-B19g: struct_pack of a name twice regardless of case is an error [B-19]
SELECT struct_pack(a := 1, A := 2)
;;
-- FUN-B19h: struct_pack of nothing is an error [B-19]
SELECT struct_pack()
;;
-- FUN-B19p: list_value: the elements' common type, of nothing, nested, indexed [B-19]
SELECT list_value(1, 2.5, NULL) AS a, list_value() AS b, TYPEOF(list_value()) AS c, list_value([1], [2.5]) AS d, TYPEOF(list_value(1, 2.5)) AS e, list_value(1)[1] AS f, list_value('x', NULL) AS g
;;
-- FUN-B19q: the functions over a table's columns [B-19]
SELECT id, list_extract(list_value(id, age), 2) AS a, struct_extract(struct_pack(n := name, d := dept), 'n') AS b, map_extract(MAP {'x': id}, 'x') AS c, map_keys(MAP {name: age}) AS d, map_values(MAP {name: age}) AS e FROM t WHERE name IS NOT NULL ORDER BY id
;;
-- MAP-B111h: MAP(keys, values): a map, empty, of no arguments, a NULL list, a NULL value, LIST keys, keys differing in case, looked up, compared, the types [B-111]
SELECT MAP([1, 2], ['a', 'b']) AS a, MAP([], []) AS b, MAP() AS c, MAP(NULL, ['a']) AS d, MAP([1], NULL) AS e, MAP([1, 2], [NULL, 3]) AS f, MAP([[1]], [2])[[1]] AS g, MAP(['a', 'A'], [1, 2]) AS h, MAP([1, 2], [3, 4])[2] AS i, MAP(['a'], [1]) = MAP {'a': 1} AS j, TYPEOF(MAP([1, 2], ['a', 'b'])) AS k, TYPEOF(MAP([1, 2], [1.5, 2])) AS l, TYPEOF(MAP()) AS m, TYPEOF(MAP(NULL, ['a'])) AS n, TYPEOF(MAP([], ['a'])) AS o
;;
-- MAP-B111i: MAP(keys, values) of columns, NULL where a list is [B-111]
SELECT id, MAP(k, v) AS m FROM (VALUES (1, [1, 2], ['a', 'b']), (2, NULL, ['e']), (3, [3], NULL)) q(id, k, v) ORDER BY id
;;
-- MAP-B111j: MAP of lists of other lengths is an error [B-111]
SELECT MAP([1, 2], ['a'])
;;
-- MAP-B111k: MAP of lists of other lengths in a column is an error [B-111]
SELECT MAP(k, v) FROM (VALUES ([1, 2], ['a', 'b']), ([3], ['c', 'd'])) q(k, v)
;;
-- MAP-B111l: MAP with a key written twice is an error [B-111]
SELECT MAP([1, 1], ['a', 'b'])
;;
-- MAP-B111m: MAP with a LIST key written twice is an error [B-111]
SELECT MAP([[1], [1]], [1, 2])
;;
-- MAP-B111n: MAP with a NULL key is an error [B-111]
SELECT MAP([1, NULL], ['a', 'b'])
;;
-- MAP-B111o: MAP of one argument is an error [B-111]
SELECT MAP([1])
;;
-- MAP-B111p: MAP of two scalars is an error [B-111]
SELECT MAP(1, 2)
;;
-- MAP-B111q: MAP of a STRUCT and a LIST is an error [B-111]
SELECT MAP({'a': 1}, [1])
;;
-- MAP-B111r: map_from_entries of a LIST of two-member STRUCTs, whatever their names: a map, a NULL value, empty, looked up, the types [B-111]
SELECT map_from_entries([{'k': 1, 'v': 'a'}, {'k': 2, 'v': 'b'}]) AS a, map_from_entries([{'x': 1, 'y': 'a'}]) AS b, map_from_entries([{'k': 1, 'v': 'a'}, {'k': 2, 'v': NULL}]) AS c, map_from_entries([]) AS d, map_from_entries([{'k': 1, 'v': 'a'}])[1] AS e, map_from_entries(NULL) AS f, TYPEOF(map_from_entries([{'k': 1, 'v': 'a'}])) AS g, TYPEOF(map_from_entries([])) AS h, TYPEOF(map_from_entries([{'k': CAST(1 AS BIGINT), 'v': 'a'}, {'k': 2, 'v': 'b'}])) AS i
;;
-- MAP-B111s: map_from_entries of a column, NULL where the list is [B-111]
SELECT id, map_from_entries(e) AS m FROM (VALUES (1, [{'k': 1, 'v': 2}]), (2, NULL)) q(id, e) ORDER BY id
;;
-- MAP-B111t: map_from_entries with a key written twice is an error [B-111]
SELECT map_from_entries([{'k': 1, 'v': 'a'}, {'k': 1, 'v': 'b'}])
;;
-- MAP-B111u: map_from_entries with a LIST key written twice is an error [B-111]
SELECT map_from_entries([{'k': [1], 'v': 'a'}, {'k': [1], 'v': 'b'}])
;;
-- MAP-B111v: map_from_entries with a NULL key is an error [B-111]
SELECT map_from_entries([{'k': NULL, 'v': 'a'}])
;;
-- MAP-B111w: map_from_entries with a NULL entry is an error [B-111]
SELECT map_from_entries([{'k': 1, 'v': 'a'}, NULL])
;;
-- MAP-B111x: map_from_entries of three-member STRUCTs is an error [B-111]
SELECT map_from_entries([{'a': 1, 'b': 'a', 'c': 3}])
;;
-- MAP-B111y: map_from_entries of a one-member STRUCT is an error [B-111]
SELECT map_from_entries([{'k': 1}])
;;
-- MAP-B111z: map_from_entries of a LIST of scalars is an error [B-111]
SELECT map_from_entries([1])
;;
-- MAP-B111za: map_from_entries of a STRUCT is an error [B-111]
SELECT map_from_entries({'k': 1, 'v': 2})
;;
-- MAP-B111zb: map_from_entries of row values: DuckDB's unnamed STRUCT, a row value this engine refuses outside IN (doc/SQL.md) [B-111]
SELECT map_from_entries([(1, 'a'), (2, 'b')])
;;
-- The LIST and ARRAY_AGG aggregates (B-94), as DuckDB 1.5.5 answers them: a
-- group's values, NULLs kept, in input order or by an ORDER BY inside the
-- call, typed T[], and NULL of no rows.
-- LST-B94a: LIST and ARRAY_AGG keep NULLs in input order, typed T[] [B-94]
SELECT LIST(age) AS a, ARRAY_AGG(name) AS b, LIST(salary) AS c, TYPEOF(LIST(age)) AS d, TYPEOF(ARRAY_AGG(name)) AS e, LIST(NULL) AS f, TYPEOF(LIST(NULL)) AS g FROM t
;;
-- LST-B94b: LIST by group, in input order and by an ORDER BY inside the call [B-94]
SELECT dept, LIST(id) AS a, ARRAY_AGG(name ORDER BY name DESC) AS b, LIST(age ORDER BY salary) AS c FROM t GROUP BY dept ORDER BY dept NULLS FIRST
;;
-- LST-B94c: LIST of no rows is NULL, globally and in a group FILTER leaves empty [B-94]
SELECT LIST(id) AS a, ARRAY_AGG(id) FILTER (WHERE id > 100) AS b, COUNT(*) AS c FROM t WHERE id > 100
;;
-- LST-B94d: ORDER BY inside the call: DESC, NULLS FIRST and LAST, two keys, ties in input order [B-94]
SELECT LIST(age ORDER BY age) AS a, LIST(age ORDER BY age DESC) AS b, LIST(age ORDER BY age NULLS FIRST) AS c, LIST(age ORDER BY age DESC NULLS LAST) AS d, LIST(name ORDER BY dept, id DESC) AS e, LIST(id ORDER BY dept DESC NULLS FIRST) AS f FROM t
;;
-- LST-B94e: DISTINCT with an ORDER BY inside the call, NULL kept once [B-94]
SELECT LIST(DISTINCT dept ORDER BY dept) AS a, LIST(DISTINCT tag ORDER BY tag DESC) AS b, ARRAY_AGG(DISTINCT tid ORDER BY tid NULLS FIRST) AS c FROM t, u WHERE t.id = 1
;;
-- LST-B94f: FILTER, by group, with an ORDER BY and with DISTINCT [B-94]
SELECT dept, LIST(id) FILTER (WHERE age > 20) AS a, LIST(name ORDER BY id DESC) FILTER (WHERE id < 10) AS b, LIST(DISTINCT dept ORDER BY dept) FILTER (WHERE id > 1) AS c FROM t GROUP BY dept ORDER BY dept NULLS FIRST
;;
-- LST-B94g: LIST under grouping sets and ROLLUP [B-94]
SELECT tid, tag, LIST(id ORDER BY id) AS a, LIST(amount ORDER BY id DESC) AS b FROM u GROUP BY GROUPING SETS ((tid), (tag), ()) ORDER BY tid NULLS FIRST, tag NULLS FIRST, a
;;
-- LST-B94h: LIST under ROLLUP and HAVING, and a query ordered by a LIST [B-94]
SELECT dept, LIST(id ORDER BY id) AS a FROM t GROUP BY ROLLUP (dept) HAVING COUNT(*) > 0 ORDER BY a
;;
-- LST-B94l: LIST of nested values: lists, structs, a list of lists of structs [B-94]
SELECT LIST([id, age]) AS a, LIST({'n': name, 'd': dept}) AS b, LIST([{'k': id}]) AS c, TYPEOF(LIST([id, age])) AS d, TYPEOF(LIST({'n': name, 'd': dept})) AS e, TYPEOF(LIST([{'k': id}])) AS f FROM t
;;
-- LST-B94m: LIST of a LIST and of a STRUCT column, by group [B-94]
SELECT k, LIST(l ORDER BY l) AS a, LIST(s) AS b, TYPEOF(LIST(l)) AS c FROM (SELECT id % 2 AS k, [id, id * 2] AS l, {'a': name} AS s FROM t) q GROUP BY k ORDER BY k
;;
-- LST-B94n: LIST of decimals, dates, booleans and expressions [B-94]
SELECT LIST(CAST(salary AS DECIMAL(10,2)) ORDER BY id) AS a, LIST(DATE '2024-01-01' + id ORDER BY id) AS b, LIST(age > 20 ORDER BY id) AS c, LIST(UPPER(name) ORDER BY id) AS d, TYPEOF(LIST(CAST(salary AS DECIMAL(10,2)))) AS e FROM t
;;
-- LST-B94o: LIST beside COUNT(DISTINCT) and SUM(DISTINCT), by group [B-94]
SELECT dept, LIST(age ORDER BY id) AS a, COUNT(DISTINCT age) AS b, SUM(DISTINCT id) AS c FROM t GROUP BY dept ORDER BY dept NULLS FIRST
;;
-- LST-B94p: a LIST indexed, over a join, and stored by CREATE TABLE AS [B-94]
CREATE TABLE p AS SELECT t.id, LIST(u.amount ORDER BY u.id) AS l FROM t LEFT JOIN u ON t.id = u.tid GROUP BY t.id;
SELECT id, l, l[1], TYPEOF(l) FROM p ORDER BY id
;;
-- LST-B94q: LIST of one group's values when every value is NULL, and of a DISTINCT over NULLs [B-94]
SELECT dept, LIST(age) AS a, LIST(DISTINCT age) AS b FROM t WHERE dept IS NULL OR id = 1 GROUP BY dept ORDER BY dept NULLS FIRST
;;
-- LIST as a window function (B-94): its partition and its frames.
-- LST-B94i: LIST under DISTINCT ON [B-94]
SELECT DISTINCT ON (tid) tid, LIST(amount ORDER BY amount NULLS FIRST) OVER (PARTITION BY tid) AS a FROM u ORDER BY tid NULLS FIRST
;;
-- LST-B94j: LIST as a window function: the partition, a running frame and sliding ROWS frames [B-94]
SELECT id, LIST(age) OVER (PARTITION BY dept) AS a, LIST(id) OVER (ORDER BY id) AS b, LIST(name) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS c, LIST(age) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING) AS d, LIST(id) OVER () AS e FROM t ORDER BY id
;;
-- LST-B94k: a running LIST over peers by RANGE (peers of one value, as DuckDB orders peers in no set order) and over partitions ordered by a column with NULLs [B-94]
SELECT id, tid, LIST(id) OVER (PARTITION BY tag ORDER BY tid) AS a, LIST(tid) OVER (ORDER BY tid NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS b FROM u ORDER BY id
;;
-- unnest (R-63), as DuckDB 1.5.5 answers it: in FROM a row per element of one
-- LIST, also over an earlier entry's list; in the SELECT list a row per element
-- beside the row's other columns, two calls zipped, placed above the windows and
-- below DISTINCT, ORDER BY and LIMIT.
-- R-63w: unnest of a list with a NULL [R-63]
SELECT * FROM unnest([1, 2, NULL])
;;
-- R-63x: unnest of an empty list and of a NULL list [R-63]
SELECT (SELECT count(*) FROM unnest([])) AS a, (SELECT count(*) FROM unnest(CAST(NULL AS INT[]))) AS b
;;
-- R-63y: unnest of a list of lists unnests one level [R-63]
SELECT * FROM unnest([[1, 2], [3]])
;;
-- R-63z: unnest of a value that is not a list [R-63]
SELECT * FROM unnest(3)
;;
-- R-63aa: unnest aliased with a column name [R-63]
SELECT u.x FROM unnest(['a', 'b']) AS u(x)
;;
-- R-63ad: unnest of an earlier entry's list, by a comma [R-63]
SELECT t.n, u.x FROM (VALUES (1, [10, 20]), (2, []), (3, NULL), (0, [30])) t(n, l), unnest(t.l) AS u(x) ORDER BY n, x
;;
-- R-63af: unnest by CROSS JOIN [R-63]
SELECT t.n, u.x FROM (VALUES (1, [10, 20]), (0, [30])) t(n, l) CROSS JOIN unnest(t.l) AS u(x) ORDER BY n, x
;;
-- R-63ag: unnest by JOIN ON a condition [R-63]
SELECT t.n, u.x FROM (VALUES (1, [10, 20]), (0, [30])) t(n, l) JOIN unnest(t.l) AS u(x) ON u.x > 10 ORDER BY n, x
;;
-- R-63ah: an entry after a lateral call joins as usual [R-63]
SELECT t.n, u.x, v.y FROM (VALUES (1, [10, 20]), (2, [])) t(n, l), unnest(t.l) AS u(x), (VALUES (1), (2)) v(y) WHERE v.y = t.n ORDER BY n, x, y
;;
-- R-63ai: a lateral call keeps its input's columns first [R-63]
SELECT * FROM (VALUES (1, [10, 20]), (0, [30])) t(n, l), unnest(t.l) ORDER BY n, unnest
;;
-- R-63ak: unnest in the SELECT list beside a column [R-63]
SELECT unnest(l) AS x, n FROM (VALUES (1, [10, 20]), (2, [])) t(n, l) ORDER BY x
;;
-- R-63al: two unnest calls zip and pad the shorter with NULL [R-63]
SELECT unnest([1, 2]) AS a, unnest([1, 2, 3]) AS b
;;
-- R-63am: unnest beside a window function [R-63]
SELECT n, unnest(l) AS x, row_number() OVER (ORDER BY n) AS r FROM (VALUES (1, [10, 20]), (2, [30])) t(n, l) ORDER BY n, x
;;
-- R-63an: unnest under DISTINCT [R-63]
SELECT DISTINCT unnest(l) AS x FROM (VALUES (1, [10, 20]), (2, [10])) t(n, l) ORDER BY x
;;
-- R-63ao: unnest under ORDER BY and LIMIT [R-63]
SELECT unnest(l) AS x FROM (VALUES (1, [10, 20]), (2, [30])) t(n, l) ORDER BY x DESC LIMIT 2
;;
-- R-63ap: unnest of an aggregate [R-63]
SELECT n, unnest(list(n)) AS x FROM (VALUES (1), (2)) t(n) GROUP BY n ORDER BY n
;;
-- R-63aq: unnest in WHERE is refused [R-63]
SELECT n FROM (VALUES (1, [10, 20])) t(n, l) WHERE unnest(l) > 1
;;
-- ALTER TABLE (R-68) of an in-memory table, as DuckDB 1.5.5 answers it.
-- R-68a: ALTER TABLE ADD COLUMN gives every row a NULL [R-68]
CREATE TABLE d AS SELECT id, name FROM t;
ALTER TABLE d ADD COLUMN n INTEGER;
SELECT * FROM d ORDER BY id
;;
-- R-68b: ADD COLUMN IF NOT EXISTS of a column there is a no-op [R-68]
CREATE TABLE d AS SELECT id, name FROM t;
ALTER TABLE d ADD COLUMN IF NOT EXISTS name INTEGER;
SELECT * FROM d ORDER BY id
;;
-- R-68c: ALTER TABLE DROP COLUMN, and DROP IF EXISTS of an absent one [R-68]
CREATE TABLE d AS SELECT id, name, age FROM t;
ALTER TABLE d DROP COLUMN name;
ALTER TABLE d DROP COLUMN IF EXISTS absent;
SELECT * FROM d ORDER BY id
;;
-- R-68d: ALTER TABLE RENAME COLUMN, with and without COLUMN [R-68]
CREATE TABLE d AS SELECT id, name, age FROM t;
ALTER TABLE d RENAME COLUMN name TO who;
ALTER TABLE d RENAME age TO years;
SELECT * FROM d ORDER BY id
;;
-- R-68e: ALTER TABLE RENAME TO [R-68]
CREATE TABLE d AS SELECT id, name FROM t;
ALTER TABLE d RENAME TO e;
SELECT * FROM e ORDER BY id
;;
-- R-68f: an added column takes values as the others do [R-68]
CREATE TABLE d AS SELECT id FROM t;
ALTER TABLE d ADD n DOUBLE;
UPDATE d SET n = id / 2;
SELECT id, n FROM d ORDER BY id
;;
-- R-68g: dropping a table's last column is refused [R-68]
CREATE TABLE d AS SELECT id FROM t;
ALTER TABLE d DROP COLUMN id
;;
-- R-68h: SET TBLPROPERTIES on an in-memory table is refused; DuckDB 1.5.5 does not parse it [R-68]
CREATE TABLE d AS SELECT id FROM t;
ALTER TABLE d SET TBLPROPERTIES ('k' = 'v')
;;
-- R-68i: UNSET TBLPROPERTIES on an in-memory table is refused; DuckDB 1.5.5 does not parse it [R-68]
CREATE TABLE d AS SELECT id FROM t;
ALTER TABLE d UNSET TBLPROPERTIES IF EXISTS ('k')
;;
-- R-68k: ALTER TABLE on a view is refused [R-68]
CREATE VIEW dv AS SELECT id FROM t;
ALTER TABLE dv ADD COLUMN n INTEGER
;;
-- R-68l: DEFAULT on an added column is refused; DuckDB 1.5.5 fills the rows with it [R-68]
CREATE TABLE d AS SELECT id FROM t;
ALTER TABLE d ADD COLUMN n INTEGER DEFAULT 1;
SELECT * FROM d ORDER BY id
;;
-- R-68m: ADD COLUMN of a name the table has is refused [R-68]
CREATE TABLE d AS SELECT id, name FROM t;
ALTER TABLE d ADD COLUMN name INTEGER
;;
-- R-68n: RENAME COLUMN of a column the table lacks is refused [R-68]
CREATE TABLE d AS SELECT id, name FROM t;
ALTER TABLE d RENAME COLUMN absent TO other
;;
