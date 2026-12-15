-- SQL compliance corpus (DuckDB 1.5.5 reference), in the format of sql_corpus.sql.
-- Tables t and u of the correctness tests. @DIR is a fresh empty directory per entry;
-- "-- DUCK:" lines replace the statements for DuckDB (DML on native tables).
-- Expected outcomes. Untagged entries match DuckDB; deviations and extensions are listed below.
-- deviations: CTE-007, DML-011, DML-031, DML-033, DML-034, DTM-008, FUN-019, FUN-048, FUN-051
-- deviations: GRP-003, JOI-036, JOI-037, MSC-004, MSC-008, MSC-009, MSC-014
-- deviations: MSC-015, MSC-016, MSC-018, MSC-019, MSC-027, ORD-003, ORD-012, ORD-019
-- deviations: ORD-027, SET-022, STR-003, STR-007
-- extensions: DTM-013, DTM-023, DTM-024, DTM-031, DTM-041, DTM-049, DTM-050, DTM-051
-- extensions: DTM-052, DTM-062, DTM-063, FUN-002, FUN-003, FUN-005, FUN-017, FUN-018
-- extensions: FUP-028, FUP-064, FUP-081, LEX-018, LEX-025, LEX-039, ORD-018, STR-011
-- extensions: TYP-021, TYP-031, TYP-044, VAL-002
-- extensions: FUP-082, MSC-001
-- deviations: FUP-002, FUP-003, FUP-004, FUP-006
-- Documented type differences (the format of sql_corpus.sql): a whole literal past BIGINT is DECIMAL(n,0) of its
-- digits; decimal arithmetic is DECIMAL(38,s); DuckDB folds 'a' || NULL and ROUND(x, NULL) to a NULL-typed
-- constant, which DESCRIBE writes as INTEGER.
-- types: LEX-018
-- types: LEX-010, LEX-011, OPS-012, OPS-022, TYP-060, FUN-050
-- types: OPS-066, NUL-040, FUN-038
;;
-- LEX-001: unquoted names match case-insensitively, table name too
SELECT ID, NAME
FROM T
WHERE Id = 1
;;
-- LEX-002: quoted alias keeps its case
SELECT 1 AS "Mixed Case"
;;
-- LEX-003: doubled single quote in a string
SELECT 'it''s', length('it''s')
;;
-- LEX-004: backslash is not an escape in a plain string
SELECT length('a\nb'), 'a\nb'
;;
-- LEX-005: E-string escapes
SELECT E'a\nb', length(E'a\tb')
;;
-- LEX-006: adjacent string literals separated by a newline concatenate (standard)
SELECT 'a'
           'b'
;;
-- LEX-007: line comment at end of statement
SELECT 1 -- trailing comment
;;
-- LEX-008: block comment inside select list
SELECT /* c */ 1 /* d */ + /* e */ 2
;;
-- LEX-009: nested block comment
SELECT /* a /* b */ c */ 3
;;
-- LEX-010: leading-dot decimal literal
SELECT .5, .5 + 1
;;
-- LEX-011: trailing-dot decimal literal
SELECT 5., 5. * 2
;;
-- LEX-012: exponent literals are DOUBLE
SELECT 1e3, 1E-2, 2.5e+1
;;
-- LEX-013: hexadecimal integer literal
SELECT 0x1F
;;
-- LEX-014: underscore digit separators
SELECT 1_000_000
;;
-- LEX-015: int64 bounds as literals
SELECT 9223372036854775807, -9223372036854775808
;;
-- LEX-016: one past int64 max is an exact decimal (HUGEINT in DuckDB)
SELECT 9223372036854775808 + 1
;;
-- LEX-017: 38-digit integer literal
SELECT 12345678901234567890123456789012345678
;;
-- LEX-018: 39-digit integer literal
SELECT 123456789012345678901234567890123456789
;;
-- LEX-019: literal past double range
SELECT 1e400
;;
-- LEX-020: keyword as quoted alias
SELECT 1 AS "select", 2 AS "from"
;;
-- LEX-021: non-reserved keywords as aliases with AS
SELECT 1 AS year, 2 AS value, 3 AS key, 4 AS type, 5 AS first
;;
-- LEX-022: keyword left as an alias
SELECT 1 AS left
;;
-- LEX-023: Unicode letters in an unquoted identifier
SELECT 1 AS größe, 2 AS 名前
;;
-- LEX-024: escaped double quote inside a quoted identifier
SELECT "a""b"
FROM (SELECT 1 AS "a""b") s
;;
-- LEX-025: backtick identifier
SELECT `id`
FROM t
WHERE id = 1
;;
-- LEX-026: empty quoted identifier is an error
SELECT 1 AS ""
;;
-- LEX-027: trailing semicolon
SELECT 1;
;;
-- LEX-028: mixed-case keywords
select ID
from t
WhErE id = 2 LiMiT 1
;;
-- LEX-029: tabs and newlines as whitespace
SELECT id
FROM t
WHERE id = 3
;;
-- LEX-030: duplicate output names
SELECT 1 AS a, 2 AS A
;;
-- LEX-031: dollar-quoted string
SELECT $$it's$$
;;
-- LEX-032: DATE literal
SELECT DATE '2024-01-02'
;;
-- LEX-033: TIME literal without seconds
SELECT TIME '10:30'
;;
-- LEX-034: TIMESTAMP literal with microseconds
SELECT TIMESTAMP '2024-01-02 03:04:05.123456'
;;
-- LEX-035: TIMESTAMP literal of a date alone
SELECT TIMESTAMP '2024-01-02'
;;
-- LEX-036: TIMESTAMP literal with T separator
SELECT TIMESTAMP '2024-01-02T03:04:05'
;;
-- LEX-037: DATE literal out of range is an error
SELECT DATE '2024-02-30'
;;
-- LEX-038: boolean and null literals
SELECT TRUE, FALSE, NULL
;;
-- LEX-039: typed literal of an interval added to a date
SELECT DATE '2024-01-02' + INTERVAL '1 day'
;;
-- LEX-040: string with non-ASCII characters
SELECT '日本', length('日本'), '𝄞'
;;
-- LEX-041: 0.1 + 0.2 is exactly 0.3 for decimal literals
SELECT 0.1 + 0.2 = 0.3, 0.1e0 + 0.2e0 = 0.3e0
;;
-- LEX-042: INTEGER literal boundary types
SELECT 2147483647, 2147483648, -2147483648
;;
-- LEX-043: decimal literal keeps its scale
SELECT 1.50, 0.000, 100.0
;;
-- LEX-044: reserved word as unquoted alias without AS fails or parses
SELECT 1 AS order
;;
-- LEX-045: column named as a keyword after a dot
SELECT s.select FROM (SELECT 1 AS "select") s
;;
-- LEX-046: trailing comma in select list (DuckDB extension)
SELECT 1, 2, FROM t WHERE id = 1
;;
-- LEX-047: string literal containing a double dash
SELECT '-- not a comment', '/* nor this */'
;;
-- LEX-048: unicode escape string U&
SELECT U&'\0041'
;;
-- OPS-001: arithmetic precedence
SELECT 2 + 3 * 4, (2 + 3) * 4, 10 - 2 - 3, 100 / 10 / 5
;;
-- OPS-002: modulo precedence equal to multiplication
SELECT 2 * 3 % 4, 2 + 7 % 3
;;
-- OPS-003: NOT binds tighter than AND
SELECT NOT TRUE AND FALSE, NOT (TRUE AND FALSE)
;;
-- OPS-004: AND binds tighter than OR
SELECT TRUE OR FALSE AND FALSE, (TRUE OR FALSE) AND FALSE
;;
-- OPS-005: NOT over a comparison
SELECT NOT 1 = 2, NOT 1 > 2 OR TRUE
;;
-- OPS-006: unary minus and plus
SELECT -(-1), +1, -age
FROM t
WHERE id = 1
;;
-- OPS-007: double unary minus
SELECT - -1, -(-(-2))
;;
-- OPS-008: unary minus versus multiplication
SELECT -2 * 3, - 2 * - 3
;;
-- OPS-009: integer division operator //
SELECT 7 // 2, -7 // 2
;;
-- OPS-010: slash over two integers
SELECT 7 / 2, -7 / 2, 1 / 3
;;
-- OPS-011: modulo signs follow the dividend
SELECT -7 % 3, 7 % -3, -7 % -3
;;
-- OPS-012: decimal modulo
SELECT 7.5 % 2, -7.5 % 2
;;
-- OPS-013: power operator ^
SELECT 2 ^ 10
;;
-- OPS-014: power operator **
SELECT 2 ** 3
;;
-- OPS-015: bitwise operators
SELECT 5 & 3, 5 | 3, 5 << 1, 5 >> 1, ~5
;;
-- OPS-016: xor function
SELECT xor(5, 3)
;;
-- OPS-017: integer overflow on addition
SELECT 9223372036854775807 + 1
;;
-- OPS-018: int32 column arithmetic overflow widens
SELECT age * 100000000
FROM t
WHERE id = 3
;;
-- OPS-019: bigint overflow on multiplication
SELECT 9223372036854775807 * 2
;;
-- OPS-020: bigint overflow on negation
SELECT -(-9223372036854775807 - 1)
;;
-- OPS-021: subtraction underflow
SELECT -9223372036854775807 - 2
;;
-- OPS-022: decimal addition scale
SELECT 1.10 + 2.205, 1.5 * 2.25, 10.0 / 4
;;
-- OPS-023: decimal division result
SELECT 1.0 / 3, 2.00 / 3
;;
-- OPS-024: decimal times double
SELECT 1.5 * 2e0, 1.5 + 0.5e0
;;
-- OPS-025: double overflow to infinity
SELECT 1e308 * 10
;;
-- OPS-026: comparison operators
SELECT 1 <> 2, 1 != 2, 1 == 1, 2 >= 2, 3 <= 2
;;
-- OPS-027: string comparison is by code point
SELECT 'B' < 'a', 'abc' < 'abd', '' < 'a', 'é' > 'z', 'a' < 'ab'
;;
-- OPS-028: mixed integer and decimal equality
SELECT 1.0 = 1, 1 = 1e0, 1.5 = 1.50
;;
-- OPS-029: chained comparison is an error or boolean
SELECT 1 < 2 = TRUE
;;
-- OPS-030: BETWEEN basic
SELECT 5 BETWEEN 1 AND 10, 5 BETWEEN 10 AND 1, 5 NOT BETWEEN 1 AND 4
;;
-- OPS-031: BETWEEN with NULL bounds
SELECT 5 BETWEEN NULL AND 10, 5 BETWEEN 6 AND NULL, NULL BETWEEN 1 AND 2
;;
-- OPS-032: BETWEEN bound is inclusive
SELECT id
FROM t
WHERE age BETWEEN 9 AND 30
ORDER BY id
;;
-- OPS-033: BETWEEN SYMMETRIC
SELECT 5 BETWEEN SYMMETRIC 10 AND 1
;;
-- OPS-034: BETWEEN inside AND
SELECT id
FROM t
WHERE id BETWEEN 1 AND 3
  AND age > 10
ORDER BY id
;;
-- OPS-035: BETWEEN on strings
SELECT id
FROM t
WHERE name BETWEEN 'B' AND 'D'
ORDER BY id
;;
-- OPS-036: BETWEEN on dates
SELECT DATE '2024-01-05' BETWEEN DATE '2024-01-01' AND DATE '2024-01-31'
;;
-- OPS-037: LIKE prefix and case sensitivity
SELECT 'abc' LIKE 'a%', 'abc' LIKE 'A%', 'abc' LIKE '%', '' LIKE '%', '' LIKE '_'
;;
-- OPS-038: LIKE with NULL operands
SELECT NULL LIKE 'a', 'abc' LIKE NULL
;;
-- OPS-039: NOT LIKE
SELECT id
FROM t
WHERE name NOT LIKE '%e%'
ORDER BY id
;;
-- OPS-040: LIKE with ESCAPE
SELECT 'a_c' LIKE 'a\_c' ESCAPE '\', 'abc' LIKE 'a\_c' ESCAPE '\'
;;
-- OPS-041: LIKE default backslash escape
SELECT 'a%' LIKE 'a\%', 'ab' LIKE 'a\%'
;;
-- OPS-042: LIKE treats regex metacharacters literally
SELECT 'a.c' LIKE 'a.c', 'axc' LIKE 'a.c', 'a[b' LIKE 'a[b', 'a+b' LIKE 'a+b', 'a(b' LIKE 'a(%'
;;
-- OPS-043: LIKE percent matches newline
SELECT E'a\nb' LIKE 'a%b', E'a\nb' LIKE 'a_b'
;;
-- OPS-044: LIKE underscore is one code point
SELECT '日本語' LIKE '日_語', '𝄞' LIKE '_', 'é' LIKE '_'
;;
-- OPS-045: ILIKE
SELECT 'ABC' ILIKE 'a%', 'abc' NOT ILIKE 'A%'
;;
-- OPS-046: ~~ LIKE operator
SELECT 'abc' ~~ 'a%'
;;
-- OPS-047: SIMILAR TO
SELECT 'abc' SIMILAR TO 'a.c'
;;
-- OPS-048: GLOB
SELECT 'abc' GLOB 'a*'
;;
-- OPS-049: LIKE on a non-text column
SELECT id
FROM t
WHERE age LIKE '3%'
;;
-- OPS-050: IN list basic
SELECT 1 IN (1, 2), 3 IN (1, 2), 3 NOT IN (1, 2)
;;
-- OPS-051: IN list with NULLs
SELECT NULL IN (1, 2), 1 IN (2, NULL), 1 IN (1, NULL), 1 NOT IN (2, NULL), 1 NOT IN (1, NULL)
;;
-- OPS-052: IN list mixing integer and decimal
SELECT 1 IN (1.0, 2), 1.5 IN (1, 2)
;;
-- OPS-053: IN list on column
SELECT id
FROM t
WHERE dept IN ('Eng', 'HR')
ORDER BY id
;;
-- OPS-054: NOT IN on column with NULL in the column
SELECT id
FROM t
WHERE age NOT IN (9, 30)
ORDER BY id
;;
-- OPS-055: empty IN list
SELECT 1 IN ()
;;
-- OPS-056: IN with one element
SELECT id
FROM t
WHERE id IN (3)
;;
-- OPS-057: IN list with expressions
SELECT id
FROM t
WHERE id IN (1 + 1, age - 27)
ORDER BY id
;;
-- OPS-058: row-value IN
SELECT (1, 2) IN ((1, 2))
;;
-- OPS-059: IS NULL and IS NOT NULL
SELECT id, name IS NULL, name IS NOT NULL
FROM t
ORDER BY id
;;
-- OPS-060: IS TRUE and IS FALSE
SELECT TRUE IS TRUE, NULL IS TRUE, NULL IS FALSE, FALSE IS FALSE
;;
-- OPS-061: IS NOT TRUE and IS NOT FALSE
SELECT NULL IS NOT TRUE, NULL IS NOT FALSE, FALSE IS NOT TRUE
;;
-- OPS-062: IS UNKNOWN
SELECT NULL IS UNKNOWN, TRUE IS NOT UNKNOWN
;;
-- OPS-063: IS TRUE over a predicate on a column
SELECT id
FROM t
WHERE (age > 25) IS NOT TRUE
ORDER BY id
;;
-- OPS-064: IS DISTINCT FROM
SELECT 1 IS DISTINCT
FROM NULL, NULL IS DISTINCT
FROM NULL, 1 IS NOT DISTINCT
FROM 1
;;
-- OPS-065: ISNULL and NOTNULL postfix
SELECT id
FROM t
WHERE name ISNULL
;;
-- OPS-066: string concatenation
SELECT 'a' || 'b', 'a' || NULL, 'a' || 'b' || 'c'
;;
-- OPS-067: concatenation of non-text values
SELECT 1 || 2, 'a' || 1.50, 'x' || DATE '2024-01-02', TRUE || 'x'
;;
-- OPS-068: concatenation of a column
SELECT name || '-' || dept
FROM t
ORDER BY id
;;
-- OPS-069: concatenation binds below arithmetic
SELECT 'x' || 1 + 2
;;
-- OPS-070: NOT of a NULL
SELECT NOT NULL
;;
-- OPS-071: negation of a string is an error
SELECT -'a'
;;
-- OPS-072: comparison of different types number and string
SELECT 1 < 'a'
;;
-- TYP-001: CAST integer to text
SELECT CAST(1 AS VARCHAR), CAST(-42 AS TEXT)
;;
-- TYP-002: CAST decimal to text keeps scale
SELECT CAST(1.50 AS VARCHAR), CAST(0.000 AS VARCHAR)
;;
-- TYP-003: CAST double to text
SELECT CAST(1.5e0 AS VARCHAR), CAST(0.1e0 AS VARCHAR), CAST(1e0 AS VARCHAR)
;;
-- TYP-004: CAST large double to text
SELECT CAST(1e20 AS VARCHAR), CAST(1.5e-7 AS VARCHAR)
;;
-- TYP-005: CAST boolean to text
SELECT CAST(TRUE AS VARCHAR), CAST(FALSE AS VARCHAR)
;;
-- TYP-006: CAST date and timestamp to text
SELECT CAST(DATE '2024-01-02' AS VARCHAR),
       CAST(TIMESTAMP '2024-01-02 03:04:05.5' AS VARCHAR),
       CAST(TIMESTAMP '2024-01-02 00:00:00' AS VARCHAR)
;;
-- TYP-007: CAST time to text
SELECT CAST(TIME '01:02:03' AS VARCHAR), CAST(TIME '01:02:03.25' AS VARCHAR)
;;
-- TYP-008: CAST NULL to each type
SELECT CAST(NULL AS INT), CAST(NULL AS VARCHAR), CAST(NULL AS DATE)
;;
-- TYP-009: CAST decimal to integer rounds half away from zero
SELECT CAST(2.5 AS INT), CAST(-2.5 AS INT), CAST(2.4 AS INT)
;;
-- TYP-010: CAST out of range to INTEGER
SELECT CAST(3000000000 AS INT)
;;
-- TYP-011: CAST to TINYINT bounds
SELECT CAST(127 AS TINYINT), CAST(-128 AS TINYINT)
;;
-- TYP-012: CAST to TINYINT overflow
SELECT CAST(128 AS TINYINT)
;;
-- TYP-013: CAST to SMALLINT overflow
SELECT CAST(32768 AS SMALLINT)
;;
-- TYP-014: CAST boolean to integer
SELECT CAST(TRUE AS INT), CAST(FALSE AS BIGINT)
;;
-- TYP-015: CAST text with spaces to integer
SELECT CAST(' 12 ' AS INT)
;;
-- TYP-016: CAST text with sign to integer
SELECT CAST('+5' AS INT), CAST('-5' AS INT)
;;
-- TYP-017: CAST date to integer is an error
SELECT CAST(DATE '2024-01-02' AS INT)
;;
-- TYP-018: CAST to DECIMAL rounds
SELECT CAST(1.239 AS DECIMAL(4, 2)), CAST(-1.235 AS DECIMAL(4, 2))
;;
-- TYP-019: CAST to DECIMAL overflow
SELECT CAST(12345 AS DECIMAL(4, 0))
;;
-- TYP-020: CAST text to DECIMAL rounds half away
SELECT CAST('1.005' AS DECIMAL(4, 2))
;;
-- TYP-021: CAST double to DECIMAL
SELECT CAST(1.005e0 AS DECIMAL(4, 2)), CAST(0.1e0 AS DECIMAL(10, 5))
;;
-- TYP-022: DECIMAL without precision defaults
SELECT CAST(1.23456 AS DECIMAL), CAST(5 AS NUMERIC)
;;
-- TYP-023: DECIMAL with precision only
SELECT CAST(123.7 AS DECIMAL(5))
;;
-- TYP-024: DECIMAL precision 38
SELECT CAST(1 AS DECIMAL(38, 10))
;;
-- TYP-025: DECIMAL precision 39 is an error
SELECT CAST(1 AS DECIMAL(39, 0))
;;
-- TYP-026: DECIMAL scale greater than precision is an error
SELECT CAST(1 AS DECIMAL(5, 6))
;;
-- TYP-027: CAST text to DOUBLE
SELECT CAST('1e3' AS DOUBLE), CAST('  2.5 ' AS DOUBLE), CAST('-0' AS DOUBLE)
;;
-- TYP-028: CAST decimal to DOUBLE
SELECT CAST(1.50 AS DOUBLE)
;;
-- TYP-029: CAST text NaN and Infinity to DOUBLE
SELECT CAST('NaN' AS DOUBLE), CAST('Infinity' AS DOUBLE), CAST('-Infinity' AS DOUBLE)
;;
-- TYP-030: CAST date to DOUBLE is an error
SELECT CAST(DATE '2024-01-02' AS DOUBLE)
;;
-- TYP-031: CAST to FLOAT and REAL
SELECT CAST(0.1 AS FLOAT), CAST(0.1 AS REAL)
;;
-- TYP-032: CAST numbers to BOOLEAN
SELECT CAST(0 AS BOOLEAN), CAST(2 AS BOOLEAN), CAST(-1 AS BOOLEAN)
;;
-- TYP-033: CAST decimal and double to BOOLEAN
SELECT CAST(1.5 AS BOOLEAN), CAST(0.0e0 AS BOOLEAN)
;;
-- TYP-034: CAST text to BOOLEAN
SELECT CAST('true' AS BOOLEAN), CAST('F' AS BOOLEAN), CAST('1' AS BOOLEAN), CAST('0' AS BOOLEAN)
;;
-- TYP-035: CAST yes and no to BOOLEAN
SELECT CAST('yes' AS BOOLEAN), CAST('no' AS BOOLEAN)
;;
-- TYP-036: CAST text to DATE
SELECT CAST('2024-01-02' AS DATE)
;;
-- TYP-037: CAST timestamp to DATE
SELECT CAST(TIMESTAMP '2024-01-02 23:59:59' AS DATE)
;;
-- TYP-038: CAST text with time to DATE
SELECT CAST('2024-01-02 10:00:00' AS DATE)
;;
-- TYP-039: CAST text with spaces to DATE
SELECT CAST(' 2024-01-02 ' AS DATE)
;;
-- TYP-040: CAST compact date text
SELECT CAST('20240102' AS DATE)
;;
-- TYP-041: CAST year one and year 9999 to DATE
SELECT CAST('0001-01-01' AS DATE), CAST('9999-12-31' AS DATE)
;;
-- TYP-042: CAST date to TIMESTAMP
SELECT CAST(DATE '2024-01-02' AS TIMESTAMP)
;;
-- TYP-043: CAST zulu text to TIMESTAMP
SELECT CAST('2024-01-02T03:04:05Z' AS TIMESTAMP)
;;
-- TYP-044: CAST offset text to TIMESTAMP
SELECT CAST('2024-01-01T10:30:00+02:00' AS TIMESTAMP)
;;
-- TYP-045: CAST seven fractional digits to TIMESTAMP
SELECT CAST('2024-01-02 03:04:05.1234567' AS TIMESTAMP)
;;
-- TYP-046: CAST time to TIMESTAMP is an error
SELECT CAST(TIME '10:00' AS TIMESTAMP)
;;
-- TYP-047: CAST text 25:00 to TIME
SELECT CAST('25:00' AS TIME)
;;
-- TYP-048: CAST timestamp to TIME
SELECT CAST(TIMESTAMP '2024-01-02 03:04:05.5' AS TIME)
;;
-- TYP-049: CAST text with fraction to TIME
SELECT CAST('10:30:00.123' AS TIME)
;;
-- TYP-050: CAST of a column to text and back
SELECT id, CAST(CAST(age AS VARCHAR) AS INT)
FROM t
ORDER BY id
;;
-- TYP-051: double colon cast
SELECT 1::VARCHAR
;;
-- TYP-052: TRY_CAST
SELECT TRY_CAST('x' AS INT)
;;
-- TYP-053: CAST to a type with no such name
SELECT CAST(1 AS FOO)
;;
-- TYP-054: CAST to INT64 synonym
SELECT CAST(1 AS INT8), CAST(1 AS INT4), CAST(1 AS INT2)
;;
-- TYP-055: CAST to STRING synonym
SELECT CAST(1 AS STRING)
;;
-- TYP-056: CAST to BIGINT of a large decimal
SELECT CAST(9223372036854775807.4 AS BIGINT)
;;
-- TYP-057: CAST huge double to BIGINT is an error
SELECT CAST(1e19 AS BIGINT)
;;
-- TYP-058: CAST NaN to integer is an error
SELECT CAST(CAST('NaN' AS DOUBLE) AS INT)
;;
-- TYP-059: int plus double type
SELECT 1 + 1.5e0, age + salary
FROM t
WHERE id = 1
;;
-- TYP-060: int plus decimal type
SELECT 1 + 1.5, age + 0.5
FROM t
WHERE id = 1
;;
-- TYP-061: int32 plus int64 column
SELECT t.id + u.id
FROM t
         JOIN u ON t.id = u.tid
ORDER BY t.id + u.id
;;
-- TYP-062: CASE branches int and decimal unify
SELECT CASE WHEN TRUE THEN 1 ELSE 2.5 END
;;
-- TYP-063: CASE branches int and double unify
SELECT CASE WHEN FALSE THEN 1 ELSE 2.5e0 END
;;
-- TYP-064: COALESCE int and double
SELECT COALESCE(NULL, 1, 2.5e0)
;;
-- TYP-065: DATE equals TIMESTAMP at midnight
SELECT DATE '2024-01-02' = TIMESTAMP '2024-01-02 00:00:00', DATE '2024-01-02' < TIMESTAMP '2024-01-02 00:00:01'
;;
-- TYP-066: integer column against a decimal literal
SELECT id
FROM t
WHERE age = 30.0
   OR age = 9.5
ORDER BY id
;;
-- TYP-067: double column against an integer literal
SELECT id
FROM t
WHERE salary = 70000
ORDER BY id
;;
-- TYP-068: integer column against a double literal
SELECT id
FROM t
WHERE id = 1e0
;;
-- TYP-069: DATE literal against a string literal
SELECT DATE '2024-01-02' = '2024-01-02', DATE '2024-01-02' > '2024-01-01'
;;
-- TYP-070: DATE against a bad string literal
SELECT DATE '2024-01-02' = 'nope'
;;
-- TYP-071: TIMESTAMP against a date-only string
SELECT TIMESTAMP '2024-06-01 10:00' > '2024-06-01'
;;
-- TYP-072: UNION of integer and decimal
SELECT 1 AS x
UNION ALL
SELECT 2.5
ORDER BY x
;;
-- TYP-073: UNION of integer and double
SELECT 1 AS x
UNION ALL
SELECT 2.5e0
ORDER BY x
;;
-- TYP-074: UNION of DATE and TIMESTAMP
SELECT DATE '2024-01-02' AS x
UNION ALL
SELECT TIMESTAMP '2024-01-02 10:00:00'
ORDER BY x
;;
-- TYP-075: UNION of NULL and integer
SELECT NULL AS x
UNION ALL
SELECT 1
ORDER BY x
;;
-- TYP-076: type of a bare NULL
SELECT NULL AS x
;;
-- TYP-077: VALUES column type unification
SELECT *
FROM (VALUES (1), (2.5)) v(x)
ORDER BY x
;;
-- TYP-078: CAST boolean to DOUBLE
SELECT CAST(TRUE AS DOUBLE)
;;
-- TYP-079: CAST DECIMAL to VARCHAR then length
SELECT length(CAST(123.450 AS VARCHAR))
;;
-- TYP-080: CAST negative zero double to text
SELECT CAST(-0.0e0 AS VARCHAR)
;;
-- TYP-081: CAST integer to DATE is an error
SELECT CAST(20240102 AS DATE)
;;
-- NUL-001: three-valued AND
SELECT NULL AND FALSE, NULL AND TRUE, NULL AND NULL
;;
-- NUL-002: three-valued OR
SELECT NULL OR TRUE, NULL OR FALSE, NULL OR NULL
;;
-- NUL-003: WHERE NULL keeps no row
SELECT id
FROM t
WHERE NULL
;;
-- NUL-004: NOT over NULL comparison drops the row
SELECT id
FROM t
WHERE NOT (age > 25)
ORDER BY id
;;
-- NUL-005: searched CASE with a NULL condition goes to ELSE
SELECT CASE WHEN NULL THEN 1 ELSE 2 END
;;
-- NUL-006: simple CASE does not match NULL
SELECT CASE NULL WHEN NULL THEN 1 ELSE 2 END
;;
-- NUL-007: simple CASE over a column with NULL
SELECT id, CASE dept WHEN 'Eng' THEN 1 WHEN NULL THEN 2 ELSE 3 END
FROM t
ORDER BY id
;;
-- NUL-008: CASE without ELSE yields NULL
SELECT id, CASE WHEN age > 50 THEN 'old' END
FROM t
ORDER BY id
;;
-- NUL-009: NULL arithmetic
SELECT NULL + 1, 1 - NULL, NULL * NULL, NULL / 2
;;
-- NUL-010: NULL comparisons
SELECT NULL = NULL, NULL <> NULL, NULL < 1
;;
-- NUL-011: COALESCE of NULLs
SELECT COALESCE(NULL, NULL), COALESCE(NULL, 1), COALESCE(NULL, NULL, 'z')
;;
-- NUL-012: COALESCE with no arguments
SELECT COALESCE()
;;
-- NUL-013: COALESCE over columns
SELECT id, COALESCE(name, dept, 'none')
FROM t
ORDER BY id
;;
-- NUL-014: ORDER BY ascending puts NULL last by default
SELECT age
FROM t
ORDER BY age
;;
-- NUL-015: ORDER BY descending puts NULL last by default
SELECT age
FROM t
ORDER BY age DESC
;;
-- NUL-016: NULLS FIRST ascending
SELECT age
FROM t
ORDER BY age NULLS FIRST
;;
-- NUL-017: NULLS FIRST descending
SELECT age
FROM t
ORDER BY age DESC NULLS FIRST
;;
-- NUL-018: NULLS LAST descending
SELECT age
FROM t
ORDER BY age DESC NULLS LAST
;;
-- NUL-019: two keys with NULLs
SELECT tag, amount
FROM u
ORDER BY tag NULLS FIRST, amount DESC
;;
-- NUL-020: SUM over all NULLs is NULL
SELECT SUM(age), AVG(age), MIN(age), MAX(age), COUNT(age)
FROM t
WHERE id = 4
;;
-- NUL-021: COUNT of NULL literal
SELECT COUNT(NULL), COUNT(*)
FROM t
;;
-- NUL-022: aggregates skip NULL
SELECT COUNT(name), MIN(name), MAX(name)
FROM t
;;
-- NUL-023: GROUP BY makes one NULL group
SELECT tag, COUNT(*)
FROM u
GROUP BY tag
ORDER BY tag NULLS FIRST
;;
-- NUL-024: DISTINCT keeps one NULL
SELECT DISTINCT tag
FROM u
ORDER BY tag
;;
-- NUL-025: UNION treats NULLs as equal
SELECT tag
FROM u
UNION
SELECT NULL
ORDER BY tag
;;
-- NUL-026: INTERSECT matches NULLs
SELECT tag
FROM u
INTERSECT
SELECT NULL
;;
-- NUL-027: EXCEPT removes NULL
SELECT tag
FROM u
EXCEPT
SELECT NULL
ORDER BY tag
;;
-- NUL-028: INNER JOIN never matches NULL keys
SELECT COUNT(*)
FROM u a
         JOIN u b ON a.tag = b.tag
;;
-- NUL-029: FULL JOIN with NULL keys keeps both sides
SELECT a.id, b.id
FROM u a
         FULL JOIN u b ON a.tid = b.tid AND a.id <> b.id
ORDER BY a.id NULLS LAST, b.id NULLS LAST
;;
-- NUL-030: LEFT JOIN with NULL in ON condition
SELECT t.id, u.id
FROM t
         LEFT JOIN u ON t.id = u.tid AND u.tag = 'x'
ORDER BY t.id, u.id
;;
-- NUL-031: USING with NULL key
SELECT tid, COUNT(*)
FROM u a
         JOIN u b USING (tid)
GROUP BY tid
ORDER BY tid
;;
-- NUL-032: HAVING with NULL aggregate drops the group
SELECT dept
FROM t
GROUP BY dept
HAVING SUM(age) > 0
ORDER BY dept
;;
-- NUL-033: MIN and MAX of an empty input
SELECT MIN(id), MAX(name)
FROM t
WHERE FALSE
;;
-- NUL-034: NULLIF
SELECT NULLIF(1, 1), NULLIF(1, 2)
;;
-- NUL-035: IFNULL
SELECT IFNULL(NULL, 3)
;;
-- NUL-036: NULL IN subquery with NULL
SELECT id
FROM t
WHERE age IN (SELECT NULL)
ORDER BY id
;;
-- NUL-037: NOT IN list with column NULLs and literal NULL
SELECT id
FROM t
WHERE id NOT IN (1, NULL)
;;
-- NUL-038: COUNT DISTINCT ignores NULL
SELECT COUNT(DISTINCT tag)
FROM u
;;
-- NUL-039: NULL in CASE result unifies type
SELECT CASE WHEN TRUE THEN NULL ELSE 1 END
;;
-- NUL-040: NULL concatenation in CONCAT and ||
SELECT CONCAT('a', NULL), 'a' || NULL
;;
-- NUL-041: NULL ordering inside GROUP BY result with ORDER BY DESC
SELECT dept, COUNT(*)
FROM t
GROUP BY dept
ORDER BY dept DESC
;;
-- FUN-001: UPPER and LOWER basic and NULL
SELECT UPPER('abc'), LOWER('ABC'), UPPER(NULL), UPPER('')
;;
-- FUN-002: UPPER of non-ASCII
SELECT UPPER('éa'), LOWER('ÀB'), UPPER('straße')
;;
-- FUN-003: UPPER of a number
SELECT UPPER(1)
;;
-- FUN-004: LENGTH of empty, NULL and astral characters
SELECT LENGTH(''), LENGTH(NULL), LENGTH('𝄞'), CHAR_LENGTH('日本')
;;
-- FUN-005: LENGTH of a number
SELECT LENGTH(123)
;;
-- FUN-006: TRIM removes spaces only
SELECT TRIM('  a  '), length(TRIM(E'\ta ')), TRIM('')
;;
-- FUN-007: TRIM with two arguments
SELECT TRIM('xxaxx', 'x')
;;
-- FUN-008: TRIM BOTH FROM
SELECT TRIM(BOTH 'x' FROM 'xax')
;;
-- FUN-009: TRIM LEADING FROM
SELECT TRIM(LEADING 'x' FROM 'xxa')
;;
-- FUN-010: LTRIM and RTRIM
SELECT LTRIM('  a '), RTRIM(' a  ')
;;
-- FUN-011: CONCAT skips NULLs
SELECT CONCAT('a', NULL, 'b'), CONCAT('a')
;;
-- FUN-012: CONCAT of non-text values
SELECT CONCAT(1, 2.50, TRUE, DATE '2024-01-02')
;;
-- FUN-013: CONCAT with no arguments
SELECT CONCAT()
;;
-- FUN-014: CONCAT over columns
SELECT CONCAT(name, age)
FROM t
ORDER BY id
;;
-- FUN-015: SUBSTR basic
SELECT SUBSTR('hello', 2, 3), SUBSTRING('hello', 2), SUBSTR('hello', 10)
;;
-- FUN-016: SUBSTR with start 0
SELECT SUBSTR('hello', 0, 2)
;;
-- FUN-017: SUBSTR with negative start
SELECT SUBSTR('hello', -1, 3)
;;
-- FUN-018: SUBSTR with negative start and no length
SELECT SUBSTR('hello', -2)
;;
-- FUN-019: SUBSTR with negative length
SELECT SUBSTR('hello', 2, -1)
;;
-- FUN-020: SUBSTR with zero length
SELECT SUBSTR('hello', 2, 0)
;;
-- FUN-021: SUBSTR of non-ASCII
SELECT SUBSTR('héllo', 2, 2), SUBSTR('a𝄞b', 2, 1)
;;
-- FUN-022: SUBSTR with NULL arguments
SELECT SUBSTR(NULL, 1, 1), SUBSTR('abc', NULL, 1), SUBSTR('abc', 1, NULL)
;;
-- FUN-023: SUBSTRING FROM FOR
SELECT SUBSTRING('hello' FROM 2 FOR 3)
;;
-- FUN-024: SUBSTR with a decimal position
SELECT SUBSTR('hello', 2.0, 2)
;;
-- FUN-025: LEFT and RIGHT
SELECT LEFT ('abc', 2), RIGHT ('abc', 2), LEFT ('abc', 10), RIGHT ('abc', 0)
;;
-- FUN-026: LEFT and RIGHT with negative count
SELECT LEFT ('abcd', -1), RIGHT ('abcd', -1)
;;
-- FUN-027: LEFT of astral character
SELECT LEFT ('𝄞b', 1)
;;
-- FUN-028: LEFT with NULLs
SELECT LEFT (NULL, 1), LEFT ('abc', NULL)
;;
-- FUN-029: ABS of integers and decimals
SELECT ABS(-5), ABS(-1.50), ABS(0), ABS(NULL)
;;
-- FUN-030: ABS of negative zero double
SELECT ABS(-0.0e0)
;;
-- FUN-031: ABS of int64 minimum
SELECT ABS(-9223372036854775808)
;;
-- FUN-032: ABS of int32 column
SELECT ABS(-age)
FROM t
ORDER BY id
;;
-- FUN-033: ROUND half away from zero for decimals
SELECT ROUND(2.5), ROUND(-2.5), ROUND(1.005, 2), ROUND(0.5)
;;
-- FUN-034: ROUND of a double
SELECT ROUND(2.5e0), ROUND(-2.5e0), ROUND(0.125e0, 2)
;;
-- FUN-035: ROUND with negative digits
SELECT ROUND(1234.5, -2), ROUND(1250, -2)
;;
-- FUN-036: ROUND with a fractional digit count
SELECT ROUND(1.234, 1.5)
;;
-- FUN-037: ROUND of an integer with digits
SELECT ROUND(5, 2), ROUND(15, -1)
;;
-- FUN-038: ROUND with NULL digits
SELECT ROUND(1.5, NULL)
;;
-- FUN-039: ROUND with many digits
SELECT ROUND(1.23456789, 3), ROUND(1.5, 50)
;;
-- FUN-040: ROUND of a column
SELECT id, ROUND(salary, -3)
FROM t
ORDER BY id
;;
-- FUN-041: FLOOR and CEIL of decimals
SELECT FLOOR(-1.5), CEIL(-1.5), FLOOR(1.5), CEILING(1.2)
;;
-- FUN-042: FLOOR and CEIL of doubles
SELECT FLOOR(1.5e0), CEIL(-0.5e0)
;;
-- FUN-043: FLOOR of an integer
SELECT FLOOR(5), CEIL(5)
;;
-- FUN-044: SQRT basic
SELECT SQRT(4), SQRT(2.25), SQRT(0)
;;
-- FUN-045: SQRT of a negative number
SELECT SQRT(-1)
;;
-- FUN-046: SQRT of NULL
SELECT SQRT(NULL)
;;
-- FUN-047: POWER basic
SELECT POWER(2, 10), POW(2, -1), POWER(0, 0), POWER(2, 0.5)
;;
-- FUN-048: POWER of a negative base to a fraction
SELECT POWER(-8, 0.5)
;;
-- FUN-049: POWER overflow
SELECT POWER(10, 400)
;;
-- FUN-050: MOD signs
SELECT MOD(7, 3), MOD(-7, 3), MOD(7, -3), MOD(7.5, 2)
;;
-- FUN-051: MOD by zero
SELECT MOD(7, 0)
;;
-- FUN-052: MOD with NULL
SELECT MOD(NULL, 1), MOD(1, NULL)
;;
-- FUN-053: COALESCE type is the common type
SELECT COALESCE(age, 0.5)
FROM t
ORDER BY id
;;
-- FUN-054: COALESCE of date and timestamp
SELECT COALESCE(NULL, DATE '2024-01-02', TIMESTAMP '2024-01-02 10:00:00')
;;
-- FUN-055: function name case-insensitive
SELECT upper('a'), Upper('b'), uPpEr('c')
;;
-- FUN-056: unknown function
SELECT NO_SUCH_FUNCTION(1)
;;
-- FUN-057: wrong argument count
SELECT UPPER('a', 'b')
;;
-- FUN-058: SQRT of text is an error
SELECT SQRT('x')
;;
-- FUN-059: ABS of a text column is an error
SELECT ABS(name)
FROM t
;;
-- FUN-060: REPLACE
SELECT REPLACE('abcabc', 'b', 'X')
;;
-- FUN-061: POSITION and STRPOS
SELECT POSITION('c' IN 'abc'), STRPOS('abc', 'c')
;;
-- FUN-062: INSTR
SELECT INSTR('abc', 'b')
;;
-- FUN-063: LPAD and RPAD
SELECT LPAD('5', 3, '0'), RPAD('5', 3, '0')
;;
-- FUN-064: REVERSE
SELECT REVERSE('abc')
;;
-- FUN-065: REPEAT
SELECT REPEAT('ab', 3)
;;
-- FUN-066: SPLIT_PART
SELECT SPLIT_PART('a,b,c', ',', 2)
;;
-- FUN-067: STARTS_WITH and CONTAINS
SELECT STARTS_WITH('abc', 'a'), CONTAINS('abc', 'bc')
;;
-- FUN-068: REGEXP_MATCHES
SELECT REGEXP_MATCHES('abc', 'b.')
;;
-- FUN-069: REGEXP_REPLACE
SELECT REGEXP_REPLACE('abc', 'b', 'X')
;;
-- FUN-070: CONCAT_WS
SELECT CONCAT_WS('-', 'a', NULL, 'b')
;;
-- FUN-071: ASCII and CHR
SELECT ASCII('A'), CHR(66)
;;
-- FUN-072: OCTET_LENGTH
SELECT OCTET_LENGTH('é')
;;
-- FUN-073: GREATEST and LEAST
SELECT GREATEST(1, 3, 2), LEAST(1, 3, 2)
;;
-- FUN-074: SIGN
SELECT SIGN(-5), SIGN(0), SIGN(2.5)
;;
-- FUN-075: EXP and LN
SELECT EXP(0), LN(1)
;;
-- FUN-076: LOG10 and LOG2
SELECT LOG10(100), LOG2(8)
;;
-- FUN-077: LOG with one argument
SELECT LOG(100)
;;
-- FUN-078: TRUNC
SELECT TRUNC(1.75), TRUNC(-1.75)
;;
-- FUN-079: PI
SELECT PI()
;;
-- FUN-080: SIN and COS
SELECT SIN(0), COS(0)
;;
-- FUN-081: CBRT
SELECT CBRT(27)
;;
-- FUN-082: GCD and LCM
SELECT GCD(12, 18), LCM(4, 6)
;;
-- FUN-083: IF and IIF
SELECT IF(TRUE, 1, 2)
;;
-- FUN-084: TYPEOF
SELECT TYPEOF(1)
;;
-- FUN-085: MD5
SELECT MD5('a')
;;
-- FUN-086: INITCAP
SELECT INITCAP('hello world')
;;
-- FUN-087: FORMAT and PRINTF
SELECT FORMAT('{}-{}', 1, 2)
;;
-- FUN-088: STRING_SPLIT
SELECT STRING_SPLIT('a,b', ',')
;;
-- FUN-089: UPPER in WHERE over a column
SELECT id
FROM t
WHERE UPPER(name) = 'ALICE'
;;
-- FUN-090: nested function calls
SELECT UPPER(SUBSTR(TRIM('  hello  '), 1, 3))
;;
-- FUN-091: LENGTH of a column with NULL
SELECT id, LENGTH(name)
FROM t
ORDER BY id
;;
-- AGG-001: COUNT forms
SELECT COUNT(*), COUNT(1), COUNT(name), COUNT(DISTINCT dept)
FROM t
;;
-- AGG-002: COUNT over an empty input
SELECT COUNT(*), COUNT(name)
FROM t
WHERE FALSE
;;
-- AGG-003: COUNT DISTINCT with two arguments
SELECT COUNT(DISTINCT dept, name)
FROM t
;;
-- AGG-004: COUNT DISTINCT star
SELECT COUNT(DISTINCT *)
FROM t
;;
-- AGG-005: SUM of an int32 column type
SELECT SUM(age)
FROM t
;;
-- AGG-006: SUM of a double column
SELECT SUM(salary)
FROM t
;;
-- AGG-007: SUM DISTINCT
SELECT SUM(DISTINCT tid)
FROM u
;;
-- AGG-008: AVG of an integer column
SELECT AVG(age)
FROM t
;;
-- AGG-009: AVG of a decimal
SELECT AVG(x)
FROM (SELECT 1.50 AS x UNION ALL SELECT 2.25) v
;;
-- AGG-010: SUM of a decimal keeps scale
SELECT SUM(x)
FROM (SELECT 1.50 AS x UNION ALL SELECT 2.25) v
;;
-- AGG-011: SUM of bigint past int64
SELECT SUM(x)
FROM (SELECT 9223372036854775807 AS x UNION ALL SELECT 9223372036854775807) v
;;
-- AGG-012: AVG of bigint near int64 max
SELECT AVG(x)
FROM (SELECT 9223372036854775807 AS x UNION ALL SELECT 9223372036854775807) v
;;
-- AGG-013: AVG DISTINCT
SELECT AVG(DISTINCT tid)
FROM u
;;
-- AGG-014: MIN and MAX of strings
SELECT MIN(name), MAX(name)
FROM t
;;
-- AGG-015: MIN and MAX of dates
SELECT MIN(d), MAX(d)
FROM (SELECT DATE '2024-01-02' AS d UNION ALL SELECT DATE '2023-05-06') v
;;
-- AGG-016: MIN and MAX of timestamps
SELECT MIN(d), MAX(d)
FROM (SELECT TIMESTAMP '2024-01-02 10:00' AS d UNION ALL SELECT TIMESTAMP '2024-01-02 09:00') v
;;
-- AGG-017: MIN and MAX of booleans
SELECT MIN(b), MAX(b)
FROM (SELECT TRUE AS b UNION ALL SELECT FALSE) v
;;
-- AGG-018: MIN and MAX of decimals
SELECT MIN(x), MAX(x)
FROM (SELECT 1.50 AS x UNION ALL SELECT -2.25) v
;;
-- AGG-019: MIN and MAX of doubles with NaN
SELECT MIN(x), MAX(x)
FROM (SELECT 1e0 AS x UNION ALL SELECT CAST('NaN' AS DOUBLE)) v
;;
-- AGG-020: MIN and MAX of times
SELECT MIN(x), MAX(x)
FROM (SELECT TIME '10:00' AS x UNION ALL SELECT TIME '09:30') v
;;
-- AGG-021: SUM of booleans
SELECT SUM(b)
FROM (SELECT TRUE AS b UNION ALL SELECT TRUE UNION ALL SELECT FALSE) v
;;
-- AGG-022: AVG of a string is an error
SELECT AVG(name)
FROM t
;;
-- AGG-023: aggregate over an expression
SELECT SUM(age * 2), SUM(CASE WHEN age > 20 THEN 1 ELSE 0 END)
FROM t
;;
-- AGG-024: arithmetic over aggregates
SELECT COUNT(*) + 1, SUM(age) / COUNT(age)
FROM t
;;
-- AGG-025: nested aggregate is an error
SELECT SUM(MAX(age))
FROM t
;;
-- AGG-026: aggregate in WHERE is an error
SELECT id
FROM t
WHERE SUM(age) > 1
;;
-- AGG-027: FILTER clause
SELECT COUNT(*) FILTER (WHERE age > 20)
FROM t
;;
-- AGG-028: STRING_AGG
SELECT STRING_AGG(name, ',')
FROM t
;;
-- AGG-029: LISTAGG and GROUP_CONCAT
SELECT GROUP_CONCAT(name)
FROM t
;;
-- AGG-030: BOOL_AND and BOOL_OR
SELECT BOOL_AND(age > 5), BOOL_OR(age > 50)
FROM t
;;
-- AGG-031: ANY_VALUE
SELECT ANY_VALUE(dept)
FROM t
WHERE id = 1
;;
-- AGG-032: FIRST
SELECT FIRST(name)
FROM t
WHERE id = 1
;;
-- AGG-033: ARG_MAX
SELECT ARG_MAX(name, age)
FROM t
;;
-- AGG-034: MEDIAN
SELECT MEDIAN(age)
FROM t
;;
-- AGG-035: QUANTILE_CONT
SELECT QUANTILE_CONT(age, 0.5)
FROM t
;;
-- AGG-036: MODE
SELECT MODE(dept)
FROM t
;;
-- AGG-037: STDDEV and VARIANCE
SELECT STDDEV(age), VARIANCE(age)
FROM t
;;
-- AGG-038: PRODUCT
SELECT PRODUCT(age)
FROM t
;;
-- AGG-039: APPROX_COUNT_DISTINCT
SELECT APPROX_COUNT_DISTINCT(dept)
FROM t
;;
-- AGG-040: COUNT DISTINCT with GROUP BY
SELECT dept, COUNT(DISTINCT age)
FROM t
GROUP BY dept
ORDER BY dept
;;
-- AGG-041: global aggregate over an empty table is one row
SELECT SUM(age), COUNT(*)
FROM t
WHERE id > 100
;;
-- AGG-042: SUM of integer literal
SELECT SUM(1)
FROM t
;;
-- AGG-043: SUM of decimal literal type
SELECT SUM(1.5)
FROM t
;;
-- AGG-044: aggregate of a constant with no FROM
SELECT COUNT(*), SUM(5)
;;
-- AGG-045: MIN of mixed NULL group
SELECT dept, MIN(age)
FROM t
GROUP BY dept
ORDER BY dept
;;
-- AGG-046: aggregate ORDER BY inside call
SELECT STRING_AGG(name, ',' ORDER BY name)
FROM t
;;
-- AGG-047: COUNT DISTINCT of a double with -0.0 and 0.0
SELECT COUNT(DISTINCT x)
FROM (SELECT 0.0e0 AS x UNION ALL SELECT -0.0e0) v
;;
-- AGG-048: SUM of double including NaN
SELECT SUM(x)
FROM (SELECT 1e0 AS x UNION ALL SELECT CAST('NaN' AS DOUBLE)) v
;;
-- AGG-049: SUM of floats is double
SELECT SUM(x)
FROM (SELECT 0.1e0 AS x UNION ALL SELECT 0.2e0) v
;;
-- GRP-001: GROUP BY an expression
SELECT id % 2, COUNT(*)
FROM t
GROUP BY id % 2
ORDER BY id % 2
;;
-- GRP-002: GROUP BY a select alias
SELECT id % 2 AS parity, COUNT(*)
FROM t
GROUP BY parity
ORDER BY parity
;;
-- GRP-003: GROUP BY position
SELECT dept, COUNT(*)
FROM t
GROUP BY 1
ORDER BY dept
;;
-- GRP-004: GROUP BY two columns
SELECT dept, name IS NULL, COUNT(*)
FROM t
GROUP BY dept, name IS NULL
ORDER BY dept
;;
-- GRP-005: HAVING with a select alias
SELECT dept, COUNT(*) AS c
FROM t
GROUP BY dept
HAVING c > 1
;;
-- GRP-006: HAVING without GROUP BY
SELECT COUNT(*)
FROM t
HAVING COUNT(*) > 3
;;
-- GRP-007: HAVING false without GROUP BY
SELECT COUNT(*)
FROM t
HAVING COUNT(*) > 30
;;
-- GRP-008: HAVING on an aggregate not selected
SELECT dept
FROM t
GROUP BY dept
HAVING MAX(age) > 50
;;
-- GRP-009: HAVING on an ungrouped column is an error
SELECT dept
FROM t
GROUP BY dept
HAVING age > 1
;;
-- GRP-010: expression over a grouped column
SELECT dept || 'x', COUNT(*)
FROM t
GROUP BY dept
ORDER BY dept || 'x'
;;
-- GRP-011: GROUP BY a function, select the same function
SELECT UPPER(dept), COUNT(*)
FROM t
GROUP BY UPPER(dept)
ORDER BY UPPER(dept)
;;
-- GRP-012: select the bare column grouped by a function is an error
SELECT dept
FROM t
GROUP BY UPPER(dept)
;;
-- GRP-013: GROUPING SETS
SELECT dept, COUNT(*) AS n
FROM t
GROUP BY GROUPING SETS ((dept), ())
ORDER BY dept, n
;;
-- GRP-014: ROLLUP
SELECT dept, COUNT(*) AS n
FROM t
GROUP BY ROLLUP (dept)
ORDER BY dept, n
;;
-- GRP-015: CUBE
SELECT dept, tag, COUNT(*) AS n
FROM t
         JOIN u ON t.id = u.tid
GROUP BY CUBE (dept, tag)
ORDER BY dept, tag, n
;;
-- GRP-016: GROUPING function
SELECT dept, GROUPING(dept) AS g
FROM t
GROUP BY ROLLUP (dept)
ORDER BY dept, g
;;
-- GRP-017: GROUP BY ALL
SELECT dept, COUNT(*)
FROM t
GROUP BY ALL
ORDER BY dept
;;
-- GRP-018: GROUP BY empty parentheses
SELECT COUNT(*)
FROM t
GROUP BY ()
;;
-- GRP-019: GROUP BY a constant expression
SELECT COUNT(*)
FROM t
GROUP BY 'x'
;;
-- GRP-020: GROUP BY over a join
SELECT t.dept, SUM(u.amount)
FROM t
         JOIN u ON t.id = u.tid
GROUP BY t.dept
ORDER BY t.dept
;;
-- GRP-021: GROUP BY qualified, select bare
SELECT dept, COUNT(*)
FROM t
GROUP BY t.dept
ORDER BY dept
;;
-- GRP-022: ORDER BY an aggregate
SELECT dept
FROM t
GROUP BY dept
ORDER BY COUNT(*) DESC, dept
;;
-- GRP-023: ORDER BY an ungrouped column is an error
SELECT dept
FROM t
GROUP BY dept
ORDER BY age
;;
-- GRP-024: ungrouped column beside an aggregate is an error
SELECT dept, COUNT(*)
FROM t
;;
-- GRP-025: GROUP BY with WHERE and HAVING
SELECT dept, COUNT(*)
FROM t
WHERE age > 5
GROUP BY dept
HAVING COUNT(*) >= 1
ORDER BY dept
;;
-- GRP-026: GROUP BY a CASE expression
SELECT CASE WHEN age > 25 THEN 'a' ELSE 'b' END AS g, COUNT(*)
FROM t
GROUP BY g
ORDER BY g
;;
-- GRP-027: GROUP BY alias that shadows a column
SELECT age % 2 AS age, COUNT(*)
FROM t
GROUP BY age
ORDER BY age
;;
-- GRP-028: GROUP BY expression used inside HAVING
SELECT id % 2 AS p
FROM t
GROUP BY id % 2
HAVING id % 2 = 1
;;
-- GRP-029: aggregate in GROUP BY is an error
SELECT COUNT(*)
FROM t
GROUP BY COUNT(*)
;;
-- GRP-030: GROUP BY a date part
SELECT EXTRACT(year FROM d), COUNT(*)
FROM (SELECT DATE '2024-01-02' AS d UNION ALL SELECT DATE '2024-05-06' UNION ALL SELECT DATE '2023-01-01') v
GROUP BY EXTRACT(year FROM d)
ORDER BY EXTRACT(year FROM d)
;;
-- ORD-001: ORDER BY an expression
SELECT id
FROM t
ORDER BY -id
;;
-- ORD-002: ORDER BY a select alias
SELECT id * 2 AS d
FROM t
ORDER BY d DESC
;;
-- ORD-003: ORDER BY position
SELECT id, name
FROM t
ORDER BY 2
;;
-- ORD-004: ORDER BY a column not selected
SELECT name
FROM t
ORDER BY age NULLS FIRST, id
;;
-- ORD-005: ORDER BY an expression over an alias
SELECT id AS k
FROM t
ORDER BY k + 0 DESC
;;
-- ORD-006: ORDER BY mixed directions
SELECT dept, id
FROM t
ORDER BY dept DESC NULLS LAST, id ASC
;;
-- ORD-007: ORDER BY strings in code point order
SELECT x
FROM (SELECT 'b' AS x
      UNION ALL
      SELECT 'B'
      UNION ALL
      SELECT 'a'
      UNION ALL
      SELECT 'é'
      UNION ALL
      SELECT 'Z'
      UNION ALL
      SELECT '') v
ORDER BY x
;;
-- ORD-008: ORDER BY booleans
SELECT b
FROM (SELECT TRUE AS b UNION ALL SELECT FALSE UNION ALL SELECT NULL) v
ORDER BY b
;;
-- ORD-009: ORDER BY doubles with NaN and infinities
SELECT x
FROM (SELECT 1e0 AS x
      UNION ALL
      SELECT CAST('NaN' AS DOUBLE)
      UNION ALL
      SELECT CAST('-Infinity' AS DOUBLE)
      UNION ALL
      SELECT CAST('Infinity' AS DOUBLE)) v
ORDER BY x
;;
-- ORD-010: ORDER BY dates descending
SELECT d
FROM (SELECT DATE '2024-01-02' AS d UNION ALL SELECT DATE '2023-05-06' UNION ALL SELECT NULL) v
ORDER BY d DESC
;;
-- ORD-011: ORDER BY qualified name
SELECT t.id
FROM t
ORDER BY t.id DESC
;;
-- ORD-012: SELECT DISTINCT with ORDER BY a column not selected
SELECT DISTINCT dept
FROM t
ORDER BY age
;;
-- ORD-013: SELECT DISTINCT with ORDER BY a selected expression
SELECT DISTINCT dept
FROM t
ORDER BY dept NULLS FIRST
;;
-- ORD-014: ORDER BY a CASE
SELECT id
FROM t
ORDER BY CASE WHEN dept = 'Eng' THEN 0 ELSE 1 END, id
;;
-- ORD-015: ORDER BY ALL
SELECT dept, id
FROM t
ORDER BY ALL
;;
-- ORD-016: ORDER BY inside a derived table then LIMIT outside
SELECT id
FROM (SELECT id FROM t ORDER BY id DESC LIMIT 2) s
ORDER BY id
;;
-- ORD-017: ORDER BY a column name on a UNION
SELECT id
FROM t
UNION
SELECT id
FROM u
ORDER BY id DESC LIMIT 3
;;
-- ORD-018: ORDER BY an expression on a UNION
SELECT id
FROM t
UNION
SELECT id
FROM u
ORDER BY id + 1 LIMIT 2
;;
-- ORD-019: ORDER BY a second-branch name on a UNION
SELECT id AS a
FROM t
UNION
SELECT tid AS b
FROM u
ORDER BY b
;;
-- ORD-020: ORDER BY alias versus input column of the same name
SELECT -id AS id
FROM t
ORDER BY id
;;
-- ORD-021: ORDER BY a select alias that shadows a column used in an expression
SELECT -id AS id
FROM t
ORDER BY id + 0
;;
-- ORD-022: ORDER BY negative zero and zero are ties
SELECT x, k
FROM (SELECT 0.0e0 AS x, 1 AS k UNION ALL SELECT -0.0e0, 2 UNION ALL SELECT 0.0e0, 3) v
ORDER BY x, k
;;
-- ORD-023: ORDER BY a decimal column
SELECT x
FROM (SELECT 1.50 AS x UNION ALL SELECT -2.25 UNION ALL SELECT 1.5) v
ORDER BY x
;;
-- ORD-024: ORDER BY two columns with NULLS FIRST on second
SELECT dept, name
FROM t
ORDER BY dept NULLS LAST, name NULLS FIRST
;;
-- ORD-025: ORDER BY a string with ties broken by second key
SELECT dept, id
FROM t
ORDER BY dept, id DESC
;;
-- ORD-026: ORDER BY an aggregate alias
SELECT dept, COUNT(*) AS c
FROM t
GROUP BY dept
ORDER BY c DESC, dept
;;
-- ORD-027: ORDER BY an aggregate with DISTINCT
SELECT DISTINCT dept, COUNT(*)
FROM t
GROUP BY dept
ORDER BY COUNT(*), dept
;;
-- ORD-028: ORDER BY a position out of range
SELECT id
FROM t
ORDER BY 5
;;
-- LIM-001: LIMIT
SELECT id
FROM t
ORDER BY id LIMIT 2
;;
-- LIM-002: LIMIT 0
SELECT id
FROM t LIMIT 0
;;
-- LIM-003: OFFSET
SELECT id
FROM t
ORDER BY id LIMIT 2
OFFSET 2
;;
-- LIM-004: OFFSET before LIMIT
SELECT id
FROM t
ORDER BY id
OFFSET 1 LIMIT 2
;;
-- LIM-005: OFFSET without LIMIT
SELECT id
FROM t
ORDER BY id
OFFSET 3
;;
-- LIM-006: OFFSET past the end
SELECT id
FROM t
ORDER BY id LIMIT 2
OFFSET 10
;;
-- LIM-007: LIMIT ALL
SELECT id
FROM t
ORDER BY id LIMIT ALL
;;
-- LIM-008: LIMIT NULL
SELECT id
FROM t
ORDER BY id LIMIT NULL
;;
-- LIM-009: LIMIT negative
SELECT id
FROM t LIMIT -1
;;
-- LIM-010: LIMIT an expression
SELECT id
FROM t
ORDER BY id LIMIT 1 + 1
;;
-- LIM-011: LIMIT a decimal
SELECT id
FROM t
ORDER BY id LIMIT 2.5
;;
-- LIM-012: LIMIT a percentage
SELECT id
FROM t
ORDER BY id LIMIT 40%
;;
-- LIM-013: LIMIT a huge number
SELECT id
FROM t
ORDER BY id LIMIT 9223372036854775807
;;
-- LIM-014: FETCH FIRST
SELECT id
FROM t
ORDER BY id FETCH FIRST 2 ROWS ONLY
;;
-- LIM-015: LIMIT inside a derived table
SELECT COUNT(*)
FROM (SELECT id FROM t LIMIT 3) s
;;
-- LIM-016: LIMIT a scalar subquery
SELECT id
FROM t
ORDER BY id LIMIT (SELECT 2)
;;
-- DST-001: DISTINCT on two columns
SELECT DISTINCT dept, age > 20
FROM t
ORDER BY dept, age > 20
;;
-- DST-002: DISTINCT star
SELECT DISTINCT *
FROM (SELECT 1 AS a, 'a' AS b UNION ALL SELECT 1, 'a' UNION ALL SELECT 2, NULL UNION ALL SELECT 2, NULL) v
ORDER BY a
;;
-- DST-003: DISTINCT ON
SELECT DISTINCT
ON (dept) dept, name
FROM t
ORDER BY dept, name
;;
-- DST-004: DISTINCT of -0.0 and 0.0
SELECT COUNT(*)
FROM (SELECT DISTINCT x FROM (SELECT 0.0e0 AS x UNION ALL SELECT -0.0e0) v) s
;;
-- DST-005: DISTINCT of NaN
SELECT COUNT(*)
FROM (SELECT DISTINCT x FROM (SELECT CAST('NaN' AS DOUBLE) AS x UNION ALL SELECT CAST('NaN' AS DOUBLE)) v) s
;;
-- DST-006: SELECT ALL
SELECT ALL dept
FROM t
ORDER BY id
;;
-- DST-007: DISTINCT with LIMIT
SELECT DISTINCT dept
FROM t
ORDER BY dept LIMIT 2
;;
-- DST-008: DISTINCT of decimals with different scale
SELECT DISTINCT x
FROM (SELECT 1.5 AS x UNION ALL SELECT 1.50) v
;;
-- DST-009: DISTINCT over an expression
SELECT DISTINCT id % 3
FROM t
ORDER BY id % 3
;;
-- JOI-001: INNER JOIN ON
SELECT t.id, u.id
FROM t
         JOIN u ON t.id = u.tid
ORDER BY u.id
;;
-- JOI-002: LEFT JOIN
SELECT t.id, u.id
FROM t
         LEFT JOIN u ON t.id = u.tid
ORDER BY t.id, u.id
;;
-- JOI-003: RIGHT JOIN
SELECT t.id, u.id
FROM t
         RIGHT JOIN u ON t.id = u.tid
ORDER BY u.id
;;
-- JOI-004: FULL JOIN
SELECT t.id, u.id
FROM t
         FULL JOIN u ON t.id = u.tid
ORDER BY t.id NULLS LAST, u.id NULLS LAST
;;
-- JOI-005: CROSS JOIN
SELECT COUNT(*)
FROM t
         CROSS JOIN u
;;
-- JOI-006: comma join with WHERE
SELECT t.id, u.id
FROM t,
     u
WHERE t.id = u.tid
ORDER BY u.id
;;
-- JOI-007: USING single column
SELECT tid, a.id, b.id
FROM u a
         JOIN u b USING (tid)
WHERE a.id < b.id
;;
-- JOI-008: USING two columns
SELECT COUNT(*)
FROM u a
         JOIN u b USING (tid, tag)
;;
-- JOI-009: FULL JOIN USING coalesces the key
SELECT tid
FROM (SELECT tid FROM u WHERE id < 102) a
         FULL JOIN (SELECT tid FROM u WHERE id >= 102) b USING (tid)
ORDER BY tid NULLS LAST
;;
-- JOI-010: NATURAL JOIN
SELECT COUNT(*)
FROM t
         NATURAL JOIN (SELECT id, 'z' AS other FROM u) s
;;
-- JOI-011: LATERAL derived table
SELECT t.id, s.x
FROM t,
     LATERAL (SELECT t.id * 2 AS x) s
ORDER BY t.id
;;
-- JOI-012: LATERAL join with correlation to another table
SELECT t.id, s.c
FROM t
         CROSS JOIN LATERAL (SELECT COUNT(*) AS c FROM u WHERE u.tid = t.id) s
ORDER BY t.id
;;
-- LAT-001: LEFT JOIN LATERAL keeps rows without a match
SELECT t.id, s.amount
FROM t
         LEFT JOIN LATERAL (SELECT amount FROM u WHERE u.tid = t.id) s ON TRUE
ORDER BY t.id, s.amount
;;
-- LAT-002: implicit LATERAL from a correlation
SELECT t.id, s.x
FROM t,
     (SELECT t.age + 1 AS x) s
ORDER BY t.id
;;
-- LAT-003: top-1 per row with ORDER BY and LIMIT
SELECT t.id, s.amount
FROM t,
     LATERAL (SELECT amount FROM u WHERE u.tid = t.id ORDER BY amount DESC LIMIT 1) s
ORDER BY t.id
;;
-- LAT-004: LIMIT with OFFSET per row
SELECT t.id, s.id AS uid
FROM t,
     LATERAL (SELECT id FROM u WHERE u.tid <= t.id ORDER BY id LIMIT 2
OFFSET 1) s
ORDER BY t.id, uid
;;
-- LAT-005: GROUP BY inside per row
SELECT t.id, s.tag, s.n
FROM t,
     LATERAL (SELECT tag, COUNT(*) AS n FROM u WHERE u.tid < t.id GROUP BY tag) s
ORDER BY t.id, s.tag NULLS FIRST
;;
-- LAT-006: aggregate over no rows, and an outer column in the select list
SELECT t.id, s.total
FROM t,
     LATERAL (SELECT COALESCE(SUM(amount), 0) + t.id AS total FROM u WHERE u.tid = t.id) s
ORDER BY t.id
;;
-- LAT-007: DISTINCT inside
SELECT t.id, s.tag
FROM t,
     LATERAL (SELECT DISTINCT tag FROM u WHERE u.tid = t.id OR u.tid IS NULL) s
ORDER BY t.id, s.tag NULLS FIRST
;;
-- LAT-008: column aliases on the LATERAL
SELECT t.id, s.a, s.b
FROM t,
     LATERAL (SELECT t.id * 2, t.id * 3) s(a, b)
ORDER BY t.id
;;
-- LAT-009: scalar subquery inside reading the outer row
SELECT t.id, s.m
FROM t,
     LATERAL (SELECT (SELECT MAX(amount) FROM u WHERE u.tid = t.id) AS m) s
ORDER BY t.id
;;
-- LAT-010: join inside, its ON reading the outer row
SELECT t.id, s.n
FROM t,
     LATERAL (SELECT COUNT(*) AS n
              FROM u a
                       JOIN u b ON a.id = b.id AND a.tid = t.id) s
ORDER BY t.id
;;
-- LAT-011: chained LATERALs
SELECT t.id, a.x, b.y
FROM t,
     LATERAL (SELECT t.id + 1 AS x) a,
     LATERAL (SELECT a.x * t.id AS y) b
ORDER BY t.id
;;
-- LAT-012: star over a LATERAL
SELECT *
FROM t,
     LATERAL (SELECT tag FROM u WHERE u.tid = t.id) s
ORDER BY t.id, s.tag
;;
-- LAT-013: a WHERE over the LATERAL's column, and a later plain table
SELECT t.id, s.amount, v.id AS vid
FROM t,
     LATERAL (SELECT amount FROM u WHERE u.tid = t.id) s,
     u v
WHERE s.amount > 4
  AND v.id = 100
ORDER BY t.id, s.amount
;;
-- LAT-014: two outer columns
SELECT t.id, s.n
FROM t,
     LATERAL (SELECT COUNT(*) AS n FROM u WHERE u.tid = t.id AND u.amount < t.age) s
ORDER BY t.id
;;
-- JOI-013: self join
SELECT a.id, b.id
FROM t a
         JOIN t b ON a.age < b.age AND a.dept = b.dept
ORDER BY a.id, b.id
;;
-- JOI-014: non-equi join
SELECT t.id, u.id
FROM t
         JOIN u ON t.age > u.amount * 10
ORDER BY t.id, u.id
;;
-- JOI-015: join with OR condition
SELECT t.id, u.id
FROM t
         JOIN u ON t.id = u.tid OR t.id + 100 = u.id
ORDER BY t.id, u.id
;;
-- JOI-016: LEFT join with OR condition
SELECT t.id, u.id
FROM t
         LEFT JOIN u ON t.id = u.tid OR u.tag = 'z'
ORDER BY t.id, u.id
;;
-- JOI-017: ON TRUE
SELECT COUNT(*)
FROM t
         JOIN u ON TRUE
;;
-- JOI-018: ON FALSE in LEFT JOIN
SELECT t.id, u.id
FROM t
         LEFT JOIN u ON FALSE
ORDER BY t.id
;;
-- JOI-019: LEFT JOIN filter in ON versus WHERE
SELECT t.id, u.id
FROM t
         LEFT JOIN u ON t.id = u.tid AND u.amount > 5
ORDER BY t.id, u.id
;;
-- JOI-020: LEFT JOIN filter in WHERE
SELECT t.id, u.id
FROM t
         LEFT JOIN u ON t.id = u.tid
WHERE u.amount > 5
ORDER BY t.id
;;
-- JOI-021: LEFT JOIN with IS NULL anti pattern
SELECT t.id
FROM t
         LEFT JOIN u ON t.id = u.tid
WHERE u.id IS NULL
ORDER BY t.id
;;
-- JOI-022: three-way join
SELECT a.id, b.id, c.id
FROM t a
         JOIN u b ON a.id = b.tid
         JOIN t c ON c.id = b.tid
ORDER BY b.id
;;
-- JOI-023: join on an expression
SELECT t.id, u.id
FROM t
         JOIN u ON t.id + 99 = u.id
ORDER BY t.id
;;
-- JOI-024: join on int32 and int64
SELECT t.id
FROM t
         JOIN u ON t.id = u.id - 99
ORDER BY t.id
;;
-- JOI-025: join on string against integer is an error
SELECT COUNT(*)
FROM t
         JOIN u ON t.name = u.id
;;
-- JOI-026: SEMI JOIN
SELECT id
FROM t SEMI
         JOIN u ON t.id = u.tid
ORDER BY id
;;
-- JOI-027: ANTI JOIN
SELECT id
FROM t ANTI
         JOIN u ON t.id = u.tid
ORDER BY id
;;
-- JOI-028: CROSS JOIN with an empty side
SELECT COUNT(*)
FROM t
         CROSS JOIN (SELECT * FROM u WHERE FALSE) s
;;
-- JOI-029: join to a derived table
SELECT t.id, s.n
FROM t
         JOIN (SELECT tid, COUNT(*) AS n FROM u GROUP BY tid) s ON s.tid = t.id
ORDER BY t.id
;;
-- JOI-030: join to VALUES
SELECT t.id, v.label
FROM t
         JOIN (VALUES (1, 'one'), (3, 'three')) v(k, label) ON v.k = t.id
ORDER BY t.id
;;
-- JOI-031: ambiguous column is an error
SELECT id
FROM t
         JOIN u ON t.id = u.tid
;;
-- JOI-032: USING key qualified reference
SELECT a.tid, b.tid
FROM u a
         JOIN u b USING (tid)
WHERE a.id = 100
ORDER BY b.id
;;
-- JOI-033: SELECT star over USING
SELECT *
FROM (SELECT 1 AS k, 'a' AS x) a
         JOIN (SELECT 1 AS k, 'b' AS y) b USING (k)
;;
-- JOI-034: ON referencing an unknown column
SELECT COUNT(*)
FROM t
         JOIN u ON t.id = u.nope
;;
-- JOI-035: ON with an uncorrelated subquery
SELECT t.id
FROM t
         JOIN u ON t.id = u.tid AND u.amount > (SELECT 4)
ORDER BY t.id
;;
-- JOI-036: POSITIONAL JOIN
SELECT COUNT(*)
FROM t POSITIONAL
         JOIN u
;;
-- JOI-037: ASOF JOIN
SELECT COUNT(*)
FROM t ASOF
         JOIN u ON t.id >= u.tid
;;
-- JOI-038: join condition uses a function
SELECT t.id, u.id
FROM t
         JOIN u ON UPPER(t.name) = UPPER('alice') AND u.tid = t.id
ORDER BY u.id
;;
-- JOI-039: join with IS NOT DISTINCT FROM
SELECT COUNT(*)
FROM u a
         JOIN u b ON a.tid IS NOT DISTINCT
FROM b.tid
;;
-- JOI-040: RIGHT JOIN with a filter on the left
SELECT t.id, u.id
FROM t
         RIGHT JOIN u ON t.id = u.tid AND t.age > 20
ORDER BY u.id
;;
-- JOI-041: join chain mixing LEFT and INNER
SELECT a.id, b.id, c.id
FROM t a
         LEFT JOIN u b ON a.id = b.tid
         JOIN t c ON c.id = a.id
ORDER BY a.id, b.id
;;
-- JOI-042: join with USING and a WHERE on the key
SELECT tid
FROM u a
         JOIN u b USING (tid)
WHERE tid = 1
ORDER BY tid
;;
-- JOI-043: table alias with column aliases
SELECT x.a, x.b
FROM t AS x(a, b)
WHERE x.a = 1
;;
-- SET-001: UNION
SELECT dept
FROM t
UNION
SELECT tag
FROM u
ORDER BY dept
;;
-- SET-002: UNION ALL
SELECT id
FROM t
UNION ALL
SELECT tid
FROM u
ORDER BY id
;;
-- SET-003: INTERSECT
SELECT id
FROM t
INTERSECT
SELECT tid
FROM u
ORDER BY id
;;
-- SET-004: EXCEPT
SELECT id
FROM t
EXCEPT
SELECT tid
FROM u
ORDER BY id
;;
-- SET-005: INTERSECT binds tighter than UNION
SELECT 1 AS x
UNION
SELECT 2
INTERSECT
SELECT 2
ORDER BY x
;;
-- SET-006: INTERSECT binds tighter than EXCEPT
SELECT 1 AS x
EXCEPT
SELECT 1
INTERSECT
SELECT 3
ORDER BY x
;;
-- SET-007: EXCEPT then UNION are left-associative
SELECT 1 AS x
EXCEPT
SELECT 1
UNION
SELECT 1
;;
-- SET-008: UNION then EXCEPT are left-associative
SELECT 1 AS x
UNION
SELECT 2
EXCEPT
SELECT 1
;;
-- SET-009: UNION ALL then UNION removes all duplicates
SELECT 1 AS x
UNION ALL
SELECT 1
UNION
SELECT 2
ORDER BY x
;;
-- SET-010: UNION then UNION ALL keeps later duplicates
SELECT 1 AS x
UNION
SELECT 1
UNION ALL
SELECT 1
ORDER BY x
;;
-- SET-011: column names come from the first branch
SELECT 1 AS a
UNION
SELECT 2 AS b
;;
-- SET-012: column count mismatch is an error
SELECT 1, 2
UNION
SELECT 3
;;
-- SET-013: LIMIT applies to the whole set operation
SELECT id
FROM t
UNION ALL
SELECT id
FROM u
ORDER BY id LIMIT 3
;;
-- SET-014: INTERSECT ALL
SELECT tag
FROM u
INTERSECT ALL
SELECT tag
FROM u
;;
-- SET-015: EXCEPT ALL
SELECT tag
FROM u
EXCEPT ALL
SELECT 'x'
;;
-- SET-016: UNION DISTINCT
SELECT 1
UNION
DISTINCT
SELECT 1
;;
-- SET-017: UNION BY NAME
SELECT 1 AS a, 2 AS b
UNION
BY
NAME
SELECT 3 AS b, 4 AS a
;;
-- SET-018: parenthesized set operands
    (SELECT 1 AS x)
    UNION
    (SELECT 2)
    ORDER BY x
;;
-- SET-019: set operation in a derived table
SELECT COUNT(*)
FROM (SELECT id FROM t UNION SELECT tid FROM u) s
;;
-- SET-020: set operation in a CTE
WITH s AS (SELECT id FROM t EXCEPT SELECT tid FROM u)
SELECT id
FROM s
ORDER BY id
;;
-- SET-021: ORDER BY inside a branch without parentheses is an error
SELECT id
FROM t
ORDER BY id UNION
SELECT 1
;;
-- SET-022: UNION of string and integer
SELECT 'a'
UNION
SELECT 1
;;
-- SET-023: UNION of booleans
SELECT TRUE AS b
UNION
SELECT FALSE
ORDER BY b
;;
-- SET-024: UNION ALL of a constant and a table
SELECT 0 AS id
UNION ALL
SELECT id
FROM t
ORDER BY id LIMIT 2
;;
-- SET-025: INTERSECT of two columns
SELECT id, name
FROM t
INTERSECT
SELECT id, name
FROM t
WHERE id < 3
ORDER BY id
;;
-- SET-026: EXCEPT with NULL rows on both sides
SELECT age
FROM t
EXCEPT
SELECT NULL
ORDER BY age
;;
-- SET-027: UNION ALL of 3 branches with types int, bigint, double
SELECT CAST(1 AS INT) AS x
UNION ALL
SELECT CAST(2 AS BIGINT)
UNION ALL
SELECT 3.5e0
ORDER BY x
;;
-- SUB-001: scalar subquery in the select list
SELECT (SELECT MAX(age) FROM t)
;;
-- SUB-002: scalar subquery in WHERE
SELECT id
FROM t
WHERE age > (SELECT AVG(age) FROM t)
ORDER BY id
;;
-- SUB-003: correlated scalar subquery
SELECT id, (SELECT COUNT(*) FROM u WHERE u.tid = t.id)
FROM t
ORDER BY id
;;
-- SUB-004: scalar subquery returning more than one row
SELECT (SELECT id FROM t)
;;
-- SUB-005: IN subquery
SELECT id
FROM t
WHERE id IN (SELECT tid FROM u)
ORDER BY id
;;
-- SUB-006: NOT IN subquery with no NULL
SELECT id
FROM t
WHERE id NOT IN (SELECT tid FROM u WHERE tid IS NOT NULL)
ORDER BY id
;;
-- SUB-007: correlated EXISTS
SELECT id
FROM t
WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id)
ORDER BY id
;;
-- SUB-008: correlated NOT EXISTS
SELECT id
FROM t
WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.tid = t.id)
ORDER BY id
;;
-- SUB-009: uncorrelated EXISTS
SELECT COUNT(*)
FROM t
WHERE EXISTS (SELECT 1 FROM u WHERE tag = 'z')
;;
-- SUB-010: correlated IN
SELECT id
FROM t
WHERE 'x' IN (SELECT tag FROM u WHERE u.tid = t.id)
ORDER BY id
;;
-- SUB-011: correlated EXISTS with non-equality
SELECT id
FROM t
WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id AND u.amount > t.id * 5)
ORDER BY id
;;
-- SUB-012: nested derived tables
SELECT x
FROM (SELECT x FROM (SELECT id AS x FROM t) a WHERE x > 1) b
ORDER BY x
;;
-- SUB-013: derived table without alias
SELECT COUNT(*)
FROM (SELECT * FROM t)
;;
-- SUB-014: derived table column aliases
SELECT s.a, s.b
FROM (SELECT 1, 2) s(a, b)
;;
-- SUB-015: IN subquery in HAVING
SELECT dept
FROM t
GROUP BY dept
HAVING MAX(id) IN (SELECT tid FROM u)
ORDER BY dept
;;
-- SUB-016: EXISTS under OR
SELECT id
FROM t
WHERE id = 10
   OR EXISTS (SELECT 1 FROM u WHERE u.tid = t.id)
ORDER BY id
;;
-- SUB-017: IN subquery in the select list
SELECT id, id IN (SELECT tid FROM u)
FROM t
ORDER BY id
;;
-- SUB-018: ANY over a subquery
SELECT id
FROM t
WHERE age > ANY (SELECT amount FROM u)
ORDER BY id
;;
-- SUB-019: ALL over a subquery
SELECT id
FROM t
WHERE age > ALL (SELECT amount * 4 FROM u WHERE amount IS NOT NULL)
ORDER BY id
;;
-- SUB-020: subquery with two columns in IN is an error
SELECT id
FROM t
WHERE id IN (SELECT id, tid FROM u)
;;
-- SUB-021: subquery in ORDER BY
SELECT id
FROM t
ORDER BY (SELECT 1), id
;;
-- SUB-022: subquery inside CASE
SELECT id, CASE WHEN id IN (SELECT tid FROM u) THEN 'y' ELSE 'n' END
FROM t
ORDER BY id
;;
-- SUB-023: IN subquery with LIMIT
SELECT id
FROM t
WHERE id IN (SELECT tid FROM u ORDER BY tid LIMIT 1)
ORDER BY id
;;
-- SUB-024: IN subquery with a set operation
SELECT id
FROM t
WHERE id IN (SELECT 1 UNION SELECT 3)
ORDER BY id
;;
-- SUB-025: correlated subquery with an aggregate
SELECT id
FROM t
WHERE 10 < (SELECT SUM(amount) FROM u WHERE u.tid = t.id)
ORDER BY id
;;
-- SUB-026: IN subquery against a derived table
SELECT x
FROM (SELECT id AS x FROM t) s
WHERE x IN (SELECT tid FROM u)
ORDER BY x
;;
-- SUB-027: three levels of IN
SELECT id
FROM t
WHERE id IN (SELECT tid FROM u WHERE id IN (SELECT id + 0 FROM u WHERE tag = 'x'))
ORDER BY id
;;
-- SUB-028: subquery reading a CTE
WITH c AS (SELECT tid FROM u)
SELECT id
FROM t
WHERE id IN (SELECT tid FROM c)
ORDER BY id
;;
-- SUB-029: NOT IN subquery that is empty
SELECT COUNT(*)
FROM t
WHERE id NOT IN (SELECT tid FROM u WHERE FALSE)
;;
-- SUB-030: IN subquery with NULL on the left
SELECT COUNT(*)
FROM t
WHERE age IN (SELECT 30)
;;
-- CTE-001: single CTE
WITH c AS (SELECT id FROM t WHERE id < 3)
SELECT id
FROM c
ORDER BY id
;;
-- CTE-002: two CTEs, the second reading the first
WITH a AS (SELECT id FROM t),
     b AS (SELECT id FROM a WHERE id > 2)
SELECT id
FROM b
ORDER BY id
;;
-- CTE-003: CTE read twice
WITH c AS (SELECT id FROM t)
SELECT COUNT(*)
FROM c x
         JOIN c y ON x.id = y.id
;;
-- CTE-004: CTE shadows a table
WITH t AS (SELECT 1 AS id)
SELECT id
FROM t
;;
-- CTE-005: CTE name case-insensitive
WITH Cte AS (SELECT 1 AS x)
SELECT x
FROM CTE
;;
-- CTE-006: CTE column list
WITH c(a, b) AS (SELECT id, name FROM t)
SELECT a, b
FROM c
WHERE a = 1
;;
-- CTE-007: CTE column list longer than the columns is an error
WITH c(a, b, z) AS (SELECT 1, 2)
SELECT *
FROM c
;;
-- CTE-008: nested WITH in a CTE body
WITH a AS (WITH b AS (SELECT 1 AS x) SELECT x FROM b)
SELECT x
FROM a
;;
-- CTE-009: WITH in a derived table
SELECT x
FROM (WITH b AS (SELECT 2 AS x) SELECT x FROM b) s
;;
-- CTE-010: WITH RECURSIVE
WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5)
SELECT SUM(n)
FROM r
;;
-- CTE-011: unused CTE with an error inside
WITH bad AS (SELECT nope FROM t)
SELECT 1
;;
-- CTE-012: CTE referencing a later CTE is an error
WITH a AS (SELECT x FROM b),
     b AS (SELECT 1 AS x)
SELECT x
FROM a
;;
-- CTE-013: duplicate CTE name is an error
WITH a AS (SELECT 1),
     a AS (SELECT 2)
SELECT *
FROM a
;;
-- CTE-014: CTE MATERIALIZED
WITH c AS MATERIALIZED (SELECT 1 AS x)
SELECT x
FROM c
;;
-- CTE-015: CTE with a UNION body
WITH c AS (SELECT 1 AS x UNION ALL SELECT 2)
SELECT SUM(x)
FROM c
;;
-- CTE-016: CTE with aggregates joined back
WITH s AS (SELECT dept, AVG(salary) AS a FROM t GROUP BY dept)
SELECT t.id
FROM t
         JOIN s ON t.dept = s.dept
WHERE t.salary > s.a - 1
ORDER BY t.id
;;
-- CTE-017: CTE in a subquery of WHERE
WITH c AS (SELECT tid FROM u WHERE tag = 'x')
SELECT id
FROM t
WHERE id IN (SELECT tid FROM c)
ORDER BY id
;;
-- CTE-018: CTE inner WITH shadows outer CTE
WITH a AS (SELECT 1 AS x)
SELECT x
FROM (WITH a AS (SELECT 2 AS x) SELECT x FROM a) s
;;
-- CTE-019: inner CTE reading its own name reads the outer one
WITH a AS (SELECT 1 AS x)
SELECT x
FROM (WITH a AS (SELECT x + 1 AS x FROM a) SELECT x FROM a) s
;;
-- CTE-020: WITH in a scalar subquery
SELECT (WITH c AS (SELECT MAX(id) AS m FROM t) SELECT m FROM c) AS v
;;
-- CTE-021: uncorrelated scalar subquery reads a CTE shadowing a table
WITH t AS (SELECT 1 AS id)
SELECT (SELECT MAX(id) FROM t) AS v
;;
-- CTE-022: EXISTS over a CTE shadowing a table
WITH t AS (SELECT 1 AS id)
SELECT COUNT(*)
FROM t
WHERE EXISTS (SELECT 1 FROM t WHERE id = 4)
;;
-- CTE-023: WITH in an IN subquery
SELECT id
FROM t
WHERE id IN (WITH c AS (SELECT 2 AS k UNION ALL SELECT 3) SELECT k FROM c)
ORDER BY id
;;
-- CTE-024: NOT MATERIALIZED, and an outer CTE read inside a nested WITH
WITH a AS NOT MATERIALIZED (SELECT id FROM t)
SELECT n
FROM (WITH b AS (SELECT COUNT (*) AS n FROM a) SELECT n FROM b) s
;;
-- REC-001: UNION ALL recursion over a table
WITH RECURSIVE r(id, depth) AS (SELECT id, 0
                                FROM t
                                WHERE id = 1
                                UNION ALL
                                SELECT r.id + 1, depth + 1
                                FROM r
                                         JOIN t ON t.id = r.id + 1)
SELECT id, depth
FROM r
ORDER BY id
;;
-- REC-002: UNION recursion stops at a cycle
WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT n % 4 + 1
FROM r)
SELECT n
FROM r
ORDER BY n
;;
-- REC-003: the step cast to the anchor's type
WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 0.6 FROM r WHERE n < 4)
SELECT n
FROM r
ORDER BY n
;;
-- REC-004: two columns, a string growing
WITH RECURSIVE r(n, s) AS (SELECT 1, 'x' UNION ALL SELECT n + 1, s || '-' || CAST(n AS VARCHAR) FROM r WHERE n < 4)
SELECT n, s
FROM r
ORDER BY n
;;
-- REC-005: the working table read twice
WITH RECURSIVE r(n) AS (SELECT 1
                        UNION ALL
                        SELECT a.n + b.n
                        FROM r a,
                             r b
                        WHERE a.n < 8)
SELECT n
FROM r
ORDER BY n
;;
-- REC-006: a recursive CTE read twice and joined
WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 4)
SELECT a.n, b.n
FROM r a
         JOIN r b ON b.n = a.n + 1
ORDER BY a.n
;;
-- REC-007: anchor of two branches
WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT 10 UNION ALL SELECT n + 1 FROM r WHERE n < 3 OR (n >= 10 AND n < 12))
SELECT n
FROM r
ORDER BY n
;;
-- REC-008: recursion over NULL values with UNION
WITH RECURSIVE r(n) AS (SELECT CAST(NULL AS INTEGER)
                        UNION
                        SELECT age
                        FROM t
                        WHERE age > 25 AND EXISTS (SELECT 1 FROM r))
SELECT n
FROM r
ORDER BY n NULLS FIRST
;;
-- REC-009: a RECURSIVE CTE that does not recurse, beside one that does
WITH RECURSIVE a AS (SELECT 2 AS x),
               r(n) AS (SELECT x FROM a UNION ALL SELECT n * 2 FROM r WHERE n < 32)
SELECT SUM(n)
FROM r
;;
-- REC-010: WITH RECURSIVE in a derived table
SELECT MAX(n)
FROM (WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 2 FROM r WHERE n < 9) SELECT n FROM r) s
;;
-- REC-011: reading itself in the first query is an error
WITH RECURSIVE r(n) AS (SELECT n FROM r UNION ALL SELECT 1)
SELECT n
FROM r
;;
-- REC-012: LIMIT in the recursive query is an error
WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3 LIMIT 2)
SELECT n
FROM r
;;
-- REC-013: a step with another column count is an error
WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n, n FROM r)
SELECT n
FROM r
;;
-- REC-014: an endless step stopped by an outer LIMIT
WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r)
SELECT n
FROM r LIMIT 4
;;
-- VAL-001: top-level VALUES
VALUES (1, 'a'),
       (2, 'b')
;;
-- VAL-002: FROM VALUES without parentheses
SELECT *
FROM VALUES(1, 'a'), (2, 'b')
;;
-- VAL-003: VALUES column names
SELECT *
FROM (VALUES (1, 'a')) v
;;
-- VAL-004: VALUES with aliases
SELECT a, b
FROM (VALUES (1, 'a'), (2, NULL)) v(a, b)
ORDER BY a
;;
-- VAL-005: VALUES with different row lengths is an error
SELECT *
FROM (VALUES (1), (1, 2)) v(a)
;;
-- VAL-006: VALUES of mixed number and string is an error
SELECT *
FROM (VALUES (1), ('a')) v(a)
;;
-- VAL-007: VALUES with expressions
SELECT *
FROM (VALUES (1 + 1, UPPER('a'))) v(a, b)
;;
-- VAL-008: VALUES with a column reference is an error
SELECT *
FROM (VALUES (id)) v(a)
;;
-- VAL-009: VALUES with a NULL-only column
SELECT a
FROM (VALUES (NULL), (NULL)) v(a)
;;
-- VAL-010: VALUES with decimals of different scale
SELECT a
FROM (VALUES (1.5), (2.25)) v(a)
ORDER BY a
;;
-- WIN-001: ROW_NUMBER
SELECT id, ROW_NUMBER() OVER (ORDER BY id)
FROM t
ORDER BY id
;;
-- WIN-002: RANK and DENSE_RANK
SELECT id, RANK() OVER (ORDER BY dept), DENSE_RANK() OVER (ORDER BY dept)
FROM t
ORDER BY id
;;
-- WIN-003: SUM over a partition
SELECT id, SUM(age) OVER (PARTITION BY dept)
FROM t
ORDER BY id
;;
-- WIN-004: running sum
SELECT id, SUM(id) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
FROM t
ORDER BY id
;;
-- WIN-005: LAG and LEAD
SELECT id, LAG(id) OVER (ORDER BY id), LEAD(id, 1, 0) OVER (ORDER BY id)
FROM t
ORDER BY id
;;
-- WIN-006: FIRST_VALUE
SELECT id, FIRST_VALUE(name) OVER (PARTITION BY dept ORDER BY id)
FROM t
ORDER BY id
;;
-- WIN-007: NTILE
SELECT id, NTILE(2) OVER (ORDER BY id)
FROM t
ORDER BY id
;;
-- WIN-008: COUNT over everything
SELECT id, COUNT(*) OVER ()
FROM t
ORDER BY id
;;
-- WIN-009: QUALIFY
SELECT id
FROM t QUALIFY ROW_NUMBER() OVER (ORDER BY id DESC) = 1
;;
-- WIN-010: named WINDOW clause
SELECT id, SUM(id) OVER w
FROM t WINDOW w AS (ORDER BY id)
ORDER BY id
;;
-- WIN-011: ROWS bounded sum
SELECT id, SUM(id) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS s
FROM t
ORDER BY id
;;
-- WIN-012: ROWS 2 PRECEDING
SELECT id, SUM(age) OVER (ORDER BY id ROWS 2 PRECEDING) AS s
FROM t
ORDER BY id
;;
-- WIN-013: ROWS following only
SELECT id, COUNT(*) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS c
FROM t
ORDER BY id
;;
-- WIN-014: ROWS current to unbounded following
SELECT id, SUM(id) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS s
FROM t
ORDER BY id
;;
-- WIN-015: RANGE offsets
SELECT id, SUM(id) OVER (ORDER BY id RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING) AS s
FROM t
ORDER BY id
;;
-- WIN-016: RANGE offsets descending
SELECT id, SUM(id) OVER (ORDER BY id DESC RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS s
FROM t
ORDER BY id
;;
-- WIN-017: RANGE offset with NULL keys
SELECT id, COUNT(*) OVER (ORDER BY age RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS c
FROM t
ORDER BY id
;;
-- WIN-018: RANGE current to unbounded following
SELECT id, MIN(age) OVER (ORDER BY dept RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS m
FROM t
ORDER BY id
;;
-- WIN-019: MIN and MAX over sliding rows
SELECT id,
       MIN(age) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS a, MAX(age) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS b
FROM t
ORDER BY id
;;
-- WIN-020: AVG over sliding rows
SELECT id, AVG(id) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS a
FROM t
ORDER BY id
;;
-- WIN-021: STRING_AGG over sliding rows
SELECT id, STRING_AGG(name, ',') OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS a
FROM t
ORDER BY id
;;
-- WIN-022: LAG with offset and default
SELECT id, LAG(id, 2, -1) OVER (ORDER BY id) AS l, LEAD(name) OVER (ORDER BY id) AS n
FROM t
ORDER BY id
;;
-- WIN-023: LAG per partition
SELECT id, LAG(id) OVER (PARTITION BY dept ORDER BY id) AS l
FROM t
ORDER BY id
;;
-- WIN-024: LAST_VALUE default frame
SELECT id, LAST_VALUE(id) OVER (ORDER BY dept) AS l
FROM t
ORDER BY id
;;
-- WIN-025: LAST_VALUE whole frame
SELECT id, LAST_VALUE(id) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS l
FROM t
ORDER BY id
;;
-- WIN-026: NTH_VALUE
SELECT id, NTH_VALUE(id, 2) OVER (ORDER BY id) AS n
FROM t
ORDER BY id
;;
-- WIN-027: FIRST_VALUE sliding
SELECT id, FIRST_VALUE(name) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS f
FROM t
ORDER BY id
;;
-- WIN-028: QUALIFY on an alias
SELECT dept, id, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY id DESC) AS rn
FROM t QUALIFY rn = 1
ORDER BY dept
;;
-- WIN-029: QUALIFY without the window in the select list
SELECT id
FROM t QUALIFY RANK() OVER (ORDER BY age DESC) <= 2
ORDER BY id
;;
-- WIN-030: named window with added ORDER BY
SELECT id, SUM(id) OVER (w ORDER BY id) AS s
FROM t WINDOW w AS (PARTITION BY dept)
ORDER BY id
;;
-- WIN-031: two named windows
SELECT id, ROW_NUMBER() OVER w1 AS a, SUM(id) OVER w2 AS b
FROM t WINDOW w1 AS (ORDER BY id), w2 AS (PARTITION BY dept)
ORDER BY id
;;
-- WIN-032: COUNT(*) sliding
SELECT id, COUNT(age) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS c
FROM t
ORDER BY id
;;
-- WIN-033: window over aggregate with QUALIFY
SELECT dept, SUM(age) AS s
FROM t
GROUP BY dept QUALIFY RANK() OVER (ORDER BY SUM(age) DESC NULLS LAST) = 1
;;
-- WIN-034: frame from 1 FOLLOWING to UNBOUNDED FOLLOWING
SELECT id, MAX(id) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING) AS m
FROM t
ORDER BY id
;;
-- WIN-035: LEAD of a decimal with an integer default
SELECT id, LEAD(salary, 1, 0) OVER (ORDER BY id) AS s
FROM t
ORDER BY id
;;
-- DTM-001: EXTRACT year of a leap day
SELECT EXTRACT(year FROM DATE '2024-02-29'),
       EXTRACT(month FROM DATE '2024-02-29'),
       EXTRACT(day FROM DATE '2024-02-29')
;;
-- DTM-002: EXTRACT dow and isodow of a Sunday
SELECT EXTRACT(dow FROM DATE '2024-01-07'), EXTRACT(isodow FROM DATE '2024-01-07')
;;
-- DTM-003: EXTRACT ISO week and isoyear at year end
SELECT EXTRACT(week FROM DATE '2024-12-30'), EXTRACT(isoyear FROM DATE '2024-12-30')
;;
-- DTM-004: EXTRACT doy and quarter
SELECT EXTRACT(doy FROM DATE '2024-12-31'), EXTRACT(quarter FROM DATE '2024-11-15')
;;
-- DTM-005: EXTRACT epoch of a timestamp
SELECT EXTRACT(epoch FROM TIMESTAMP '1970-01-02 00:00:01')
;;
-- DTM-006: EXTRACT millisecond and microsecond
SELECT EXTRACT(millisecond FROM TIMESTAMP '2024-01-02 03:04:05.678'),
       EXTRACT(microsecond FROM TIMESTAMP '2024-01-02 03:04:05.678')
;;
-- DTM-007: EXTRACT second of a timestamp with a fraction
SELECT EXTRACT(second FROM TIMESTAMP '2024-01-02 03:04:05.678')
;;
-- DTM-008: EXTRACT hour of a DATE
SELECT EXTRACT(hour FROM DATE '2024-01-02')
;;
-- DTM-009: EXTRACT of a TIME
SELECT EXTRACT(minute FROM TIME '10:30:15')
;;
-- DTM-010: EXTRACT with a string part
SELECT EXTRACT('year' FROM DATE '2024-01-02')
;;
-- DTM-011: DATE_PART
SELECT DATE_PART('month', TIMESTAMP '2024-03-04 05:06:07'), DATE_PART('year', DATE '1999-12-31')
;;
-- DTM-012: DATE_PART with an unknown part
SELECT DATE_PART('fortnight', DATE '2024-01-02')
;;
-- DTM-013: DATE_TRUNC month of a DATE
SELECT DATE_TRUNC('month', DATE '2024-03-15')
;;
-- DTM-014: DATE_TRUNC week starts on Monday
SELECT DATE_TRUNC('week', TIMESTAMP '2024-01-07 10:00:00')
;;
-- DTM-015: DATE_TRUNC quarter of a timestamp
SELECT DATE_TRUNC('quarter', TIMESTAMP '2024-05-15 10:11:12')
;;
-- DTM-016: DATE_TRUNC hour of a timestamp
SELECT DATE_TRUNC('hour', TIMESTAMP '2024-05-15 10:11:12.5')
;;
-- DTM-017: DATE_DIFF in days
SELECT DATE_DIFF('day', DATE '2024-01-01', DATE '2024-03-01')
;;
-- DTM-018: DATE_DIFF month boundary
SELECT DATE_DIFF('month', DATE '2024-01-31', DATE '2024-02-01')
;;
-- DTM-019: DATE_DIFF year boundary
SELECT DATE_DIFF('year', DATE '2024-12-31', DATE '2025-01-01')
;;
-- DTM-020: DATE_DIFF weeks
SELECT DATE_DIFF('week', DATE '2024-01-01', DATE '2024-01-14')
;;
-- DTM-021: DATE_DIFF negative
SELECT DATE_DIFF('day', DATE '2024-03-01', DATE '2024-01-01')
;;
-- DTM-022: DATEDIFF in hours
SELECT DATEDIFF('hour', TIMESTAMP '2024-01-01 10:59:00', TIMESTAMP '2024-01-01 11:00:00')
;;
-- DTM-023: DATE_ADD with an interval
SELECT DATE_ADD(DATE '2024-01-31', INTERVAL 1 MONTH)
;;
-- DTM-024: DATE_SUB with an interval
SELECT DATE_SUB(TIMESTAMP '2024-03-31 10:00:00', INTERVAL 1 MONTH)
;;
-- DTM-025: LAST_DAY
SELECT LAST_DAY(DATE '2024-02-10'), LAST_DAY(DATE '2023-02-10'), LAST_DAY(TIMESTAMP '2024-12-05 10:00:00')
;;
-- DTM-026: MAKE_DATE
SELECT MAKE_DATE(2024, 2, 29)
;;
-- DTM-027: MAKE_DATE invalid day
SELECT MAKE_DATE(2023, 2, 29)
;;
-- DTM-028: MAKE_TIMESTAMP with a fractional second
SELECT MAKE_TIMESTAMP(2024, 1, 2, 3, 4, 5.5)
;;
-- DTM-029: MAKE_TIME
SELECT MAKE_TIME(1, 2, 3.5)
;;
-- DTM-030: EPOCH and EPOCH_MS
SELECT EPOCH(TIMESTAMP '1970-01-02 00:00:00'), EPOCH_MS(TIMESTAMP '1970-01-01 00:00:01.5')
;;
-- DTM-031: TO_TIMESTAMP
SELECT TO_TIMESTAMP(0), TO_TIMESTAMP(86400.5)
;;
-- DTM-032: STRFTIME of a date
SELECT STRFTIME(DATE '2024-01-02', '%Y/%m/%d')
;;
-- DTM-033: STRFTIME with fraction
SELECT STRFTIME(TIMESTAMP '2024-01-02 03:04:05.123456', '%H:%M:%S.%f')
;;
-- DTM-034: STRFTIME with names
SELECT STRFTIME(DATE '2024-01-02', '%a %A %b %B %j')
;;
-- DTM-035: STRPTIME
SELECT STRPTIME('2024-01-02', '%Y-%m-%d')
;;
-- DTM-036: STRPTIME with text that does not match
SELECT STRPTIME('bad', '%Y')
;;
-- DTM-037: TRY_STRPTIME
SELECT TRY_STRPTIME('bad', '%Y')
;;
-- DTM-038: YEAR MONTH DAY functions
SELECT YEAR (DATE '2024-05-06'), MONTH (DATE '2024-05-06'), DAY (DATE '2024-05-06')
;;
-- DTM-039: DAYOFWEEK DAYOFYEAR WEEK QUARTER
SELECT DAYOFWEEK(DATE '2024-05-06'),
       DAYOFYEAR(DATE '2024-05-06'),
       WEEK(DATE '2024-05-06'),
       QUARTER(DATE '2024-05-06')
;;
-- DTM-040: HOUR MINUTE SECOND
SELECT HOUR (TIMESTAMP '2024-01-02 03:04:05.9'), MINUTE (TIMESTAMP '2024-01-02 03:04:05.9'), SECOND (TIMESTAMP '2024-01-02 03:04:05.9')
;;
-- DTM-041: DATE plus a month clamps
SELECT DATE '2024-01-31' + INTERVAL 1 MONTH
;;
-- DTM-042: DATE plus and minus integer
SELECT DATE '2024-02-28' + 1, DATE '2024-03-01' - 1, 1 + DATE '2024-01-01'
;;
-- DTM-043: century leap rules
SELECT DATE '1900-02-28' + 1, DATE '2000-02-28' + 1
;;
-- DTM-044: DATE minus DATE
SELECT DATE '2024-03-01' - DATE '2024-01-01'
;;
-- DTM-045: TIMESTAMP plus a compound interval
SELECT TIMESTAMP '2024-01-31 23:00:00' + INTERVAL '1 day 02:30:00'
;;
-- DTM-046: TIMESTAMP minus TIMESTAMP
SELECT TIMESTAMP '2024-01-02 00:00:00' - TIMESTAMP '2024-01-01 12:00:00'
;;
-- DTM-047: TIME plus an interval wraps
SELECT TIME '23:30' + INTERVAL 1 HOUR
;;
-- DTM-048: DATE plus TIME
SELECT DATE '2024-01-02' + TIME '10:30'
;;
-- DTM-049: interval with years and months
SELECT DATE '2024-01-15' + INTERVAL '1 year 2 months'
;;
-- DTM-050: interval with a number and unit
SELECT DATE '2024-01-15' + INTERVAL 3 DAY, DATE '2024-01-15' + INTERVAL '3' DAYS
;;
-- DTM-051: negative interval
SELECT DATE '2024-01-15' + INTERVAL '-1 day'
;;
-- DTM-052: interval in weeks
SELECT DATE '2024-01-15' + INTERVAL 1 WEEK
;;
-- DTM-053: interval as a value
SELECT INTERVAL '1 day'
;;
-- DTM-054: fractional interval
SELECT TIMESTAMP '2024-01-01 00:00:00' + INTERVAL '1.5 hours'
;;
-- DTM-055: CURRENT_DATE is a DATE
SELECT CURRENT_DATE = CAST(CURRENT_TIMESTAMP AS DATE)
;;
-- DTM-056: NOW is after 2020
SELECT NOW() > TIMESTAMP '2020-01-01 00:00:00'
;;
-- DTM-057: dates before 1970
SELECT EXTRACT(year FROM DATE '1969-12-31'), DATE '1969-12-31' + 1
;;
-- DTM-058: date before year 1
SELECT DATE '0001-01-01' - 1
;;
-- DTM-059: date comparison with a string in WHERE
SELECT d
FROM (SELECT DATE '2024-01-02' AS d UNION ALL SELECT DATE '2024-06-01') v
WHERE d >= '2024-03-01'
;;
-- DTM-060: timestamp equality across fractional forms
SELECT TIMESTAMP '2024-01-02 03:04:05.500' = TIMESTAMP '2024-01-02 03:04:05.5'
;;
-- DTM-061: AGE function
SELECT AGE(TIMESTAMP '2024-01-02', TIMESTAMP '2023-01-01')
;;
-- DTM-062: TIMESTAMP literal with an offset
SELECT TIMESTAMP '2024-01-01 10:30:00+02:00'
;;
-- DTM-063: DATE_TRUNC of a TIME
SELECT DATE_TRUNC('hour', TIME '10:30:00')
;;
-- DTM-064: date_part of an interval literal
SELECT EXTRACT(day FROM INTERVAL '3 days')
;;
-- IVL-001: intervals written as DuckDB writes them
SELECT INTERVAL '1 day 02:30:00', INTERVAL '14 months', INTERVAL '-90 minutes', INTERVAL '25 hours', INTERVAL '0 days', INTERVAL '1.5 seconds'
;;
-- IVL-002: interval arithmetic
SELECT INTERVAL '1 day' + INTERVAL '2 hours', INTERVAL '1 day' - INTERVAL '25 hours', INTERVAL '1 day' * 3, - INTERVAL '1 day', INTERVAL '3 days' / 2
;;
-- IVL-003: fractions carried down
SELECT INTERVAL '1 month' * 1.5, INTERVAL '1 month 1 day' * 0.5, INTERVAL '1 day' / 4, INTERVAL '3 days' / 2.5, INTERVAL '1.5 months'
;;
-- IVL-004: normalized equality and grouping
SELECT x, COUNT(*)
FROM (VALUES (INTERVAL '1 month'), (INTERVAL '30 days'), (INTERVAL '1 day'), (INTERVAL '24 hours')) v(x)
GROUP BY x
ORDER BY x
;;
-- IVL-005: sorting by normalized value
SELECT x
FROM (VALUES (INTERVAL '31 days'),
             (INTERVAL '29 days'),
             (INTERVAL '-1 day'),
             (INTERVAL '1 month 1 day'),
             (INTERVAL '23 hours')) v(x)
ORDER BY x
;;
-- IVL-006: timestamp difference over a table
SELECT id, TIMESTAMP '2024-03-01 12:00:00' - CAST(DATE '2024-01-01' + id AS TIMESTAMP)
FROM t
ORDER BY id
;;
-- IVL-007: AGE
SELECT AGE(TIMESTAMP '2024-01-31', TIMESTAMP '2024-03-01'),
       AGE(TIMESTAMP '2024-03-31', TIMESTAMP '2024-02-29'),
       AGE(DATE '2024-03-01', DATE '2023-01-30')
;;
-- IVL-008: EXTRACT from an interval
SELECT EXTRACT(minute FROM INTERVAL '90 minutes'),
       EXTRACT(hour FROM INTERVAL '26 hours'),
       EXTRACT(year FROM INTERVAL '30 months'),
       EXTRACT(epoch FROM INTERVAL '1 day 02:30:00')
;;
-- IVL-009: CAST to and from text
SELECT CAST('2 hours' AS INTERVAL), CAST(INTERVAL '1 day 2 hours' AS VARCHAR), TRY_CAST('abc' AS INTERVAL)
;;
-- IVL-010: a timestamp shifted by a computed interval
SELECT id, TIMESTAMP '2024-01-01' + INTERVAL '1 day' * id
FROM t
ORDER BY id
;;
-- IVL-011: an interval compared with text
SELECT COUNT(*)
FROM (VALUES (INTERVAL '1 day'), (INTERVAL '2 days')) v(x)
WHERE x > '30 hours'
;;
-- IVL-012: an interval to an integer is an error
SELECT CAST(INTERVAL '1 day' AS BIGINT)
;;
-- DML-001: INSERT creates a table at an empty location and reads it back
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a'), (2, 'b');
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a'), (2, 'b');
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-002: INSERT with a reordered column list
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a');
-- DUCK: INSERT INTO d (s, id) VALUES ('c', 3);
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
INSERT INTO '@DIR/d' (s, id)
VALUES ('c', 3);
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-003: INSERT with fewer columns fills NULL
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a');
-- DUCK: INSERT INTO d (id) VALUES (2);
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
INSERT INTO '@DIR/d' (id)
VALUES (2);
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-004: INSERT without a column list
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a');
-- DUCK: INSERT INTO d VALUES (2, 'b');
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
INSERT INTO '@DIR/d'
VALUES (2, 'b');
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-005: INSERT with expression values
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1 + 1, UPPER('x'));
-- DUCK: SELECT id, s FROM d
INSERT INTO '@DIR/d' (id, s)
VALUES (1 + 1, UPPER ('x'));
SELECT id, s
FROM '@DIR/d'
;;
-- DML-006: INSERT of a NULL value
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a');
-- DUCK: INSERT INTO d (id, s) VALUES (2, NULL);
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
INSERT INTO '@DIR/d' (id, s)
VALUES (2, NULL);
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-007: INSERT ... SELECT
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a');
-- DUCK: INSERT INTO d SELECT id, name FROM t WHERE id = 2;
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
INSERT INTO '@DIR/d'
SELECT id, name
FROM t
WHERE id = 2;
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-008: INSERT with too many values is an error
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id) VALUES (2, 'b')
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
INSERT INTO '@DIR/d' (id)
VALUES (2, 'b')
;;
-- DML-009: INSERT into an unknown column is an error
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, nope) VALUES (2, 'b')
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
INSERT INTO '@DIR/d' (id, nope)
VALUES (2, 'b')
;;
-- DML-010: INSERT of text into an integer column is an error
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES ('abc', 'b')
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
INSERT INTO '@DIR/d' (id, s)
VALUES ('abc', 'b')
;;
-- DML-011: INSERT of an integer into a text column
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a');
-- DUCK: INSERT INTO d (id, s) VALUES (2, 5);
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
INSERT INTO '@DIR/d' (id, s)
VALUES (2, 5);
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-012: INSERT of a double into a double column
-- DUCK: CREATE TABLE d(id BIGINT, f DOUBLE);
-- DUCK: INSERT INTO d (id, f) VALUES (1, 1.5e0);
-- DUCK: INSERT INTO d (id, f) VALUES (2, 2);
-- DUCK: SELECT id, f FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, f)
VALUES (1, 1.5e0);
INSERT INTO '@DIR/d' (id, f)
VALUES (2, 2);
SELECT id, f
FROM '@DIR/d'
ORDER BY id
;;
-- DML-013: INSERT of an int64 value too large for the column
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (9223372036854775808, 'b')
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
INSERT INTO '@DIR/d' (id, s)
VALUES (9223372036854775808, 'b')
;;
-- DML-014: UPDATE with WHERE
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a'), (2, 'b'), (3, 'c');
-- DUCK: UPDATE d SET s = 'z' WHERE id >= 2;
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a'), (2, 'b'), (3, 'c');
UPDATE '@DIR/d'
SET s = 'z'
WHERE id >= 2;
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-015: UPDATE every row with an expression
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a'), (2, 'b');
-- DUCK: UPDATE d SET id = id * 10;
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a'), (2, 'b');
UPDATE '@DIR/d'
SET id = id * 10;
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-016: UPDATE SET reads the old values
-- DUCK: CREATE TABLE d(a BIGINT, b BIGINT);
-- DUCK: INSERT INTO d (a, b) VALUES (1, 2);
-- DUCK: UPDATE d SET a = b, b = a;
-- DUCK: SELECT a, b FROM d
INSERT INTO '@DIR/d' (a, b)
VALUES (1, 2);
UPDATE '@DIR/d'
SET a = b, b = a;
SELECT a, b
FROM '@DIR/d'
;;
-- DML-017: UPDATE to NULL
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a');
-- DUCK: UPDATE d SET s = NULL;
-- DUCK: SELECT id, s FROM d
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
UPDATE '@DIR/d'
SET s = NULL;
SELECT id, s
FROM '@DIR/d'
;;
-- DML-018: UPDATE with an IN subquery
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a'), (2, 'b');
-- DUCK: UPDATE d SET s = 'z' WHERE id IN (SELECT 2);
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a'), (2, 'b');
UPDATE '@DIR/d'
SET s = 'z'
WHERE id IN (SELECT 2);
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-019: UPDATE ... FROM
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a'), (2, 'b');
-- DUCK: UPDATE d SET s = t.name FROM t WHERE t.id = d.id;
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a'), (2, 'b');
UPDATE '@DIR/d'
SET s = t.name
FROM t
WHERE t.id = id;
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-020: UPDATE with a type mismatch is an error
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a');
-- DUCK: UPDATE d SET id = 'x'
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
UPDATE '@DIR/d'
SET id = 'x'
;;
-- DML-021: UPDATE of an unknown column is an error
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: UPDATE d SET nope = 1
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
UPDATE '@DIR/d'
SET nope = 1
;;
-- DML-022: DELETE with WHERE
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a'), (2, 'b'), (3, NULL);
-- DUCK: DELETE FROM d WHERE s = 'a';
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a'), (2, 'b'), (3, NULL);
DELETE
FROM '@DIR/d'
WHERE s = 'a';
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-023: DELETE with WHERE NOT keeps NULL rows
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a'), (2, 'b'), (3, NULL);
-- DUCK: DELETE FROM d WHERE NOT (s = 'a');
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a'), (2, 'b'), (3, NULL);
DELETE
FROM '@DIR/d'
WHERE NOT (s = 'a');
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-024: DELETE everything
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a'), (2, 'b');
-- DUCK: DELETE FROM d;
-- DUCK: SELECT COUNT(*) FROM d
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a'), (2, 'b');
DELETE
FROM '@DIR/d';
SELECT COUNT(*)
FROM '@DIR/d'
;;
-- DML-025: DELETE with an IN subquery
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a'), (2, 'b');
-- DUCK: DELETE FROM d WHERE id IN (SELECT tid FROM u);
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a'), (2, 'b');
DELETE
FROM '@DIR/d'
WHERE id IN (SELECT tid FROM u);
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-026: MERGE update and insert
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a'), (2, 'b');
-- DUCK: MERGE INTO d x USING (SELECT 2 AS id, 'B' AS s UNION ALL SELECT 3, 'C') y ON x.id = y.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a'), (2, 'b');
MERGE INTO '@DIR/d' x USING (SELECT 2 AS id, 'B' AS s UNION ALL SELECT 3, 'C') y ON x.id = y.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-027: MERGE delete
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a'), (2, 'b');
-- DUCK: MERGE INTO d x USING (SELECT 2 AS id) y ON x.id = y.id WHEN MATCHED THEN DELETE;
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a'), (2, 'b');
MERGE INTO '@DIR/d' x USING (SELECT 2 AS id) y ON x.id = y.id WHEN MATCHED THEN DELETE;
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-028: MERGE update with a SET expression
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a'), (2, 'b');
-- DUCK: MERGE INTO d x USING (SELECT 2 AS id, '!' AS e) y ON x.id = y.id WHEN MATCHED THEN UPDATE SET s = x.s || y.e;
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a'), (2, 'b');
MERGE INTO '@DIR/d' x USING (SELECT 2 AS id, '!' AS e) y ON x.id = y.id WHEN MATCHED THEN UPDATE SET s = x.s || y.e;
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-029: MERGE with a matched condition
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a'), (2, 'b');
-- DUCK: MERGE INTO d x USING (SELECT id, 'z' AS s FROM t) y ON x.id = y.id WHEN MATCHED AND x.id = 1 THEN UPDATE SET s = y.s;
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a'), (2, 'b');
MERGE INTO '@DIR/d' x USING (SELECT id, 'z' AS s FROM t) y ON x.id = y.id WHEN MATCHED AND x.id = 1 THEN UPDATE SET s = y.s;
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-030: MERGE with only WHEN NOT MATCHED
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a');
-- DUCK: MERGE INTO d x USING (SELECT 5 AS id, 'e' AS s) y ON x.id = y.id WHEN NOT MATCHED THEN INSERT *;
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
MERGE INTO '@DIR/d' x USING (SELECT 5 AS id, 'e' AS s) y ON x.id = y.id WHEN NOT MATCHED THEN INSERT *;
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-031: MERGE where two source rows match one target row is an error
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a');
-- DUCK: MERGE INTO d x USING (SELECT 1 AS id, 'p' AS s UNION ALL SELECT 1, 'q') y ON x.id = y.id WHEN MATCHED THEN UPDATE SET *
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
MERGE INTO '@DIR/d' x USING (SELECT 1 AS id, 'p' AS s UNION ALL SELECT 1, 'q') y ON x.id = y.id WHEN MATCHED THEN UPDATE SET *
;;
-- DML-032: MERGE with INSERT column list
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a');
-- DUCK: MERGE INTO d x USING (SELECT 7 AS k) y ON x.id = y.k WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (id, s) VALUES (y.k, 'n');
-- DUCK: SELECT id, s FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
MERGE INTO '@DIR/d' x USING (SELECT 7 AS k) y ON x.id = y.k WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (id, s) VALUES (y.k, 'n');
SELECT id, s
FROM '@DIR/d'
ORDER BY id
;;
-- DML-033: INSERT ... RETURNING
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a') RETURNING id
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a') RETURNING id
;;
-- DML-034: INSERT ... ON CONFLICT DO NOTHING
-- DUCK: CREATE TABLE d(id BIGINT PRIMARY KEY, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a');
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'b') ON CONFLICT DO NOTHING;
-- DUCK: SELECT id, s FROM d
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'b')
ON CONFLICT DO NOTHING
;;
-- DML-035: INSERT into a registered table
INSERT INTO t (id)
VALUES (99);
SELECT COUNT(*)
FROM t
;;
-- DML-036: DELETE from a registered table
DELETE
FROM t
WHERE id = 1;
SELECT COUNT(*)
FROM t
;;
-- DML-037: UPDATE a registered table
UPDATE t
SET age = 0
WHERE id = 1;
SELECT age
FROM t
WHERE id = 1
;;
-- DML-038: INSERT a DATE literal into a date column
-- DUCK: CREATE TABLE d(id BIGINT, d DATE);
-- DUCK: INSERT INTO d (id, d) VALUES (1, DATE '2024-01-02');
-- DUCK: SELECT id, d FROM d
INSERT INTO '@DIR/d' (id, d)
VALUES (1, DATE '2024-01-02');
SELECT id, d
FROM '@DIR/d'
;;
-- DML-039: INSERT a boolean
-- DUCK: CREATE TABLE d(id BIGINT, b BOOLEAN);
-- DUCK: INSERT INTO d (id, b) VALUES (1, TRUE), (2, FALSE);
-- DUCK: SELECT id, b FROM d ORDER BY id
INSERT INTO '@DIR/d' (id, b)
VALUES (1, TRUE), (2, FALSE);
SELECT id, b
FROM '@DIR/d'
ORDER BY id
;;
-- DML-040: INSERT the created table's types
INSERT INTO '@DIR/d' (i, s, f, b)
VALUES (1, 'a', 1.5e0, TRUE);
SELECT typeof(i), typeof(s), typeof(f), typeof(b)
FROM '@DIR/d'
;;
-- DDL-001: CREATE VIEW and read it
CREATE VIEW v AS
SELECT id, name
FROM t
WHERE id < 3;
SELECT id, name
FROM v
ORDER BY id
;;
-- DDL-002: CREATE OR REPLACE VIEW
CREATE VIEW v AS
SELECT 1 AS x;
CREATE
OR REPLACE VIEW v AS
SELECT 2 AS x;
SELECT x
FROM v
;;
-- DDL-003: CREATE VIEW IF NOT EXISTS keeps the first
CREATE VIEW v AS
SELECT 1 AS x;
CREATE VIEW IF NOT EXISTS v AS SELECT 2 AS x;
SELECT x
FROM v
;;
-- DDL-004: CREATE VIEW over an existing view name is an error
CREATE VIEW v AS
SELECT 1 AS x;
CREATE VIEW v AS
SELECT 2 AS x
;;
-- DDL-005: CREATE VIEW named as a registered table
CREATE VIEW t AS
SELECT 1 AS x;
SELECT *
FROM t
;;
-- DDL-006: DROP VIEW then reading it is an error
CREATE VIEW v AS
SELECT 1 AS x;
DROP VIEW v;
SELECT x
FROM v
;;
-- DDL-007: DROP VIEW IF EXISTS on a missing view
DROP VIEW IF EXISTS nope;
SELECT 1
;;
-- DDL-008: DROP VIEW on a missing view is an error
DROP VIEW nope
;;
-- DDL-009: CREATE VIEW with a column list
CREATE VIEW v(a, b) AS
SELECT id, name
FROM t;
SELECT a, b
FROM v
WHERE a = 1
;;
-- DDL-010: view over a view
CREATE VIEW v1 AS
SELECT id
FROM t;
CREATE VIEW v2 AS
SELECT id * 2 AS d
FROM v1;
SELECT d
FROM v2
ORDER BY d
;;
-- DDL-011: view with ORDER BY and LIMIT
CREATE VIEW v AS
SELECT id
FROM t
ORDER BY id DESC LIMIT 2;
SELECT id
FROM v
ORDER BY id
;;
-- DDL-012: CREATE VIEW AS WITH
CREATE VIEW v AS
WITH c AS (SELECT 1 AS x)
SELECT x
FROM c;
SELECT x
FROM v
;;
-- DDL-013: CREATE TEMP VIEW
CREATE
TEMP VIEW v AS
SELECT 1 AS x;
SELECT x
FROM v
;;
-- DDL-014: CREATE TABLE AS
CREATE TABLE c AS
SELECT id
FROM t;
SELECT COUNT(*)
FROM c
;;
-- DDL-015: CREATE TABLE with columns
CREATE TABLE c
(
    a INTEGER,
    b VARCHAR
);
SELECT COUNT(*)
FROM c
;;
-- DDL-016: DROP TABLE
DROP TABLE t;
SELECT 1
;;
-- DDL-017: view reading a CTE name shadowed in the query
CREATE VIEW v AS
SELECT id
FROM t;
WITH t AS (SELECT 99 AS id)
SELECT COUNT(*)
FROM v
;;
-- MSC-001: EXPLAIN
EXPLAIN
SELECT 1
;;
-- MSC-002: positional parameter
SELECT $1
;;
-- MSC-003: question mark parameter
SELECT ?
;;
-- MSC-004: PREPARE and EXECUTE
PREPARE p AS SELECT 1;
EXECUTE p
;;
-- MSC-005: SELECT star EXCLUDE
SELECT * EXCLUDE (salary, dept)
FROM t
WHERE id = 1
;;
-- MSC-006: SELECT star REPLACE
SELECT * REPLACE (id * 2 AS id)
FROM t
WHERE id = 1
;;
-- MSC-007: COLUMNS expression
SELECT COLUMNS('^a')
FROM t
WHERE id = 1
;;
-- STA-001: EXCLUDE over a join
SELECT * EXCLUDE (tag, amount)
FROM t
         JOIN u ON t.id = u.tid
ORDER BY t.id, u.id
;;
-- STA-002: qualified star with REPLACE
SELECT u.* REPLACE (amount * 10 AS amount)
FROM u
ORDER BY id
;;
-- STA-003: EXCLUDE a merged USING key
SELECT * EXCLUDE (id)
FROM t
         JOIN (SELECT tid AS id, tag FROM u) s USING (id)
ORDER BY name, tag
;;
-- STA-004: COLUMNS with a pattern beside other items
SELECT id, COLUMNS('a')
FROM t
ORDER BY id
;;
-- STA-005: COLUMNS(*)
SELECT COLUMNS(*)
FROM u
ORDER BY id
;;
-- STA-006: UNION ALL BY NAME with a column on one side only
SELECT id, name
FROM t
WHERE id < 3
UNION ALL
BY
NAME
SELECT tag AS name, tid AS other
FROM u
ORDER BY name NULLS FIRST, id
;;
-- STA-007: UNION BY NAME removes duplicates
SELECT 1 AS a, 2 AS b
UNION
BY
NAME
SELECT 2 AS b, 1 AS a
UNION
BY
NAME
SELECT 3 AS b, 1 AS a
ORDER BY b
;;
-- STA-008: EXCLUDE of an unknown column is an error
SELECT * EXCLUDE (nope)
FROM t
;;
-- MSC-008: FROM-first syntax
FROM t
SELECT id WHERE id = 1
;;
-- MSC-009: bare FROM
FROM u WHERE id = 100
;;
-- MSC-010: SELECT without FROM but with WHERE
SELECT 1 WHERE FALSE
;;
-- MSC-011: SELECT a constant from a table
SELECT 1
FROM t
;;
-- MSC-012: qualified star
SELECT t.*
FROM t
WHERE id = 1
;;
-- MSC-013: qualified star of a table not in FROM is an error
SELECT u.*
FROM t
;;
-- MSC-014: TABLE statement
TABLE u
;;
-- MSC-015: DESCRIBE
DESCRIBE t
;;
-- MSC-016: SHOW TABLES
SHOW
TABLES
;;
-- MSC-017: main schema qualifier
SELECT COUNT(*)
FROM main.t
;;
-- MSC-018: alias in WHERE
SELECT id * 2 AS d
FROM t
WHERE d > 4
ORDER BY d
;;
-- MSC-019: alias used later in the select list
SELECT id + 1 AS a, a * 2 AS b
FROM t
WHERE id = 1
;;
-- MSC-020: alias hides the table name
SELECT t.id
FROM t x
WHERE x.id = 1
;;
-- MSC-021: star with an expression after it
SELECT *, id * 2 AS twice
FROM t
WHERE id = 1
;;
-- MSC-022: qualified star of an alias in a join
SELECT a.*, b.tag
FROM t a
         JOIN u b ON a.id = b.tid
WHERE b.id = 100
;;
-- MSC-023: SELECT with an unknown column
SELECT nope
FROM t
;;
-- MSC-024: SELECT unknown table
SELECT *
FROM nope
;;
-- MSC-025: TABLESAMPLE
SELECT COUNT(*)
FROM t TABLESAMPLE 100%
;;
-- MSC-026: USING SAMPLE
SELECT COUNT(*)
FROM t USING SAMPLE 100%
;;
-- MSC-027: two statements in one string
SELECT 1; SELECT 2
;;
-- MSC-028: column named with a reserved word in a VALUES alias
SELECT "order"
FROM (SELECT 1 AS "order") v
;;
-- MSC-029: select a string with an apostrophe column alias
SELECT 1 AS "it's"
;;
-- MSC-030: qualified column with a schema-like prefix
SELECT t.id
FROM t AS t
WHERE t.id = 1
;;
-- MSC-031: column reference qualified with a wrong alias
SELECT z.id
FROM t
;;
-- STR-001: pathological LIKE pattern
SELECT 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' LIKE '%a%a%a%a%a%a%a%a%a%a%a%a%a%a%b'
;;
-- STR-002: 200 nested parentheses
SELECT ((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((1))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))
;;
-- STR-003: 300 nested parentheses exceeds the limit
SELECT ((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((1))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))
;;
-- STR-004: 3000-term OR chain
SELECT COUNT(*)
FROM t
WHERE id = 0
   OR id = 1
   OR id = 2
   OR id = 3
   OR id = 4
   OR id = 5
   OR id = 6
   OR id = 7
   OR id = 8
   OR id = 9
   OR id = 10
   OR id = 11
   OR id = 12
   OR id = 13
   OR id = 14
   OR id = 15
   OR id = 16
   OR id = 17
   OR id = 18
   OR id = 19
   OR id = 20
   OR id = 21
   OR id = 22
   OR id = 23
   OR id = 24
   OR id = 25
   OR id = 26
   OR id = 27
   OR id = 28
   OR id = 29
   OR id = 30
   OR id = 31
   OR id = 32
   OR id = 33
   OR id = 34
   OR id = 35
   OR id = 36
   OR id = 37
   OR id = 38
   OR id = 39
   OR id = 40
   OR id = 41
   OR id = 42
   OR id = 43
   OR id = 44
   OR id = 45
   OR id = 46
   OR id = 47
   OR id = 48
   OR id = 49
   OR id = 50
   OR id = 51
   OR id = 52
   OR id = 53
   OR id = 54
   OR id = 55
   OR id = 56
   OR id = 57
   OR id = 58
   OR id = 59
   OR id = 60
   OR id = 61
   OR id = 62
   OR id = 63
   OR id = 64
   OR id = 65
   OR id = 66
   OR id = 67
   OR id = 68
   OR id = 69
   OR id = 70
   OR id = 71
   OR id = 72
   OR id = 73
   OR id = 74
   OR id = 75
   OR id = 76
   OR id = 77
   OR id = 78
   OR id = 79
   OR id = 80
   OR id = 81
   OR id = 82
   OR id = 83
   OR id = 84
   OR id = 85
   OR id = 86
   OR id = 87
   OR id = 88
   OR id = 89
   OR id = 90
   OR id = 91
   OR id = 92
   OR id = 93
   OR id = 94
   OR id = 95
   OR id = 96
   OR id = 97
   OR id = 98
   OR id = 99
   OR id = 100
   OR id = 101
   OR id = 102
   OR id = 103
   OR id = 104
   OR id = 105
   OR id = 106
   OR id = 107
   OR id = 108
   OR id = 109
   OR id = 110
   OR id = 111
   OR id = 112
   OR id = 113
   OR id = 114
   OR id = 115
   OR id = 116
   OR id = 117
   OR id = 118
   OR id = 119
   OR id = 120
   OR id = 121
   OR id = 122
   OR id = 123
   OR id = 124
   OR id = 125
   OR id = 126
   OR id = 127
   OR id = 128
   OR id = 129
   OR id = 130
   OR id = 131
   OR id = 132
   OR id = 133
   OR id = 134
   OR id = 135
   OR id = 136
   OR id = 137
   OR id = 138
   OR id = 139
   OR id = 140
   OR id = 141
   OR id = 142
   OR id = 143
   OR id = 144
   OR id = 145
   OR id = 146
   OR id = 147
   OR id = 148
   OR id = 149
   OR id = 150
   OR id = 151
   OR id = 152
   OR id = 153
   OR id = 154
   OR id = 155
   OR id = 156
   OR id = 157
   OR id = 158
   OR id = 159
   OR id = 160
   OR id = 161
   OR id = 162
   OR id = 163
   OR id = 164
   OR id = 165
   OR id = 166
   OR id = 167
   OR id = 168
   OR id = 169
   OR id = 170
   OR id = 171
   OR id = 172
   OR id = 173
   OR id = 174
   OR id = 175
   OR id = 176
   OR id = 177
   OR id = 178
   OR id = 179
   OR id = 180
   OR id = 181
   OR id = 182
   OR id = 183
   OR id = 184
   OR id = 185
   OR id = 186
   OR id = 187
   OR id = 188
   OR id = 189
   OR id = 190
   OR id = 191
   OR id = 192
   OR id = 193
   OR id = 194
   OR id = 195
   OR id = 196
   OR id = 197
   OR id = 198
   OR id = 199
   OR id = 200
   OR id = 201
   OR id = 202
   OR id = 203
   OR id = 204
   OR id = 205
   OR id = 206
   OR id = 207
   OR id = 208
   OR id = 209
   OR id = 210
   OR id = 211
   OR id = 212
   OR id = 213
   OR id = 214
   OR id = 215
   OR id = 216
   OR id = 217
   OR id = 218
   OR id = 219
   OR id = 220
   OR id = 221
   OR id = 222
   OR id = 223
   OR id = 224
   OR id = 225
   OR id = 226
   OR id = 227
   OR id = 228
   OR id = 229
   OR id = 230
   OR id = 231
   OR id = 232
   OR id = 233
   OR id = 234
   OR id = 235
   OR id = 236
   OR id = 237
   OR id = 238
   OR id = 239
   OR id = 240
   OR id = 241
   OR id = 242
   OR id = 243
   OR id = 244
   OR id = 245
   OR id = 246
   OR id = 247
   OR id = 248
   OR id = 249
   OR id = 250
   OR id = 251
   OR id = 252
   OR id = 253
   OR id = 254
   OR id = 255
   OR id = 256
   OR id = 257
   OR id = 258
   OR id = 259
   OR id = 260
   OR id = 261
   OR id = 262
   OR id = 263
   OR id = 264
   OR id = 265
   OR id = 266
   OR id = 267
   OR id = 268
   OR id = 269
   OR id = 270
   OR id = 271
   OR id = 272
   OR id = 273
   OR id = 274
   OR id = 275
   OR id = 276
   OR id = 277
   OR id = 278
   OR id = 279
   OR id = 280
   OR id = 281
   OR id = 282
   OR id = 283
   OR id = 284
   OR id = 285
   OR id = 286
   OR id = 287
   OR id = 288
   OR id = 289
   OR id = 290
   OR id = 291
   OR id = 292
   OR id = 293
   OR id = 294
   OR id = 295
   OR id = 296
   OR id = 297
   OR id = 298
   OR id = 299
   OR id = 300
   OR id = 301
   OR id = 302
   OR id = 303
   OR id = 304
   OR id = 305
   OR id = 306
   OR id = 307
   OR id = 308
   OR id = 309
   OR id = 310
   OR id = 311
   OR id = 312
   OR id = 313
   OR id = 314
   OR id = 315
   OR id = 316
   OR id = 317
   OR id = 318
   OR id = 319
   OR id = 320
   OR id = 321
   OR id = 322
   OR id = 323
   OR id = 324
   OR id = 325
   OR id = 326
   OR id = 327
   OR id = 328
   OR id = 329
   OR id = 330
   OR id = 331
   OR id = 332
   OR id = 333
   OR id = 334
   OR id = 335
   OR id = 336
   OR id = 337
   OR id = 338
   OR id = 339
   OR id = 340
   OR id = 341
   OR id = 342
   OR id = 343
   OR id = 344
   OR id = 345
   OR id = 346
   OR id = 347
   OR id = 348
   OR id = 349
   OR id = 350
   OR id = 351
   OR id = 352
   OR id = 353
   OR id = 354
   OR id = 355
   OR id = 356
   OR id = 357
   OR id = 358
   OR id = 359
   OR id = 360
   OR id = 361
   OR id = 362
   OR id = 363
   OR id = 364
   OR id = 365
   OR id = 366
   OR id = 367
   OR id = 368
   OR id = 369
   OR id = 370
   OR id = 371
   OR id = 372
   OR id = 373
   OR id = 374
   OR id = 375
   OR id = 376
   OR id = 377
   OR id = 378
   OR id = 379
   OR id = 380
   OR id = 381
   OR id = 382
   OR id = 383
   OR id = 384
   OR id = 385
   OR id = 386
   OR id = 387
   OR id = 388
   OR id = 389
   OR id = 390
   OR id = 391
   OR id = 392
   OR id = 393
   OR id = 394
   OR id = 395
   OR id = 396
   OR id = 397
   OR id = 398
   OR id = 399
   OR id = 400
   OR id = 401
   OR id = 402
   OR id = 403
   OR id = 404
   OR id = 405
   OR id = 406
   OR id = 407
   OR id = 408
   OR id = 409
   OR id = 410
   OR id = 411
   OR id = 412
   OR id = 413
   OR id = 414
   OR id = 415
   OR id = 416
   OR id = 417
   OR id = 418
   OR id = 419
   OR id = 420
   OR id = 421
   OR id = 422
   OR id = 423
   OR id = 424
   OR id = 425
   OR id = 426
   OR id = 427
   OR id = 428
   OR id = 429
   OR id = 430
   OR id = 431
   OR id = 432
   OR id = 433
   OR id = 434
   OR id = 435
   OR id = 436
   OR id = 437
   OR id = 438
   OR id = 439
   OR id = 440
   OR id = 441
   OR id = 442
   OR id = 443
   OR id = 444
   OR id = 445
   OR id = 446
   OR id = 447
   OR id = 448
   OR id = 449
   OR id = 450
   OR id = 451
   OR id = 452
   OR id = 453
   OR id = 454
   OR id = 455
   OR id = 456
   OR id = 457
   OR id = 458
   OR id = 459
   OR id = 460
   OR id = 461
   OR id = 462
   OR id = 463
   OR id = 464
   OR id = 465
   OR id = 466
   OR id = 467
   OR id = 468
   OR id = 469
   OR id = 470
   OR id = 471
   OR id = 472
   OR id = 473
   OR id = 474
   OR id = 475
   OR id = 476
   OR id = 477
   OR id = 478
   OR id = 479
   OR id = 480
   OR id = 481
   OR id = 482
   OR id = 483
   OR id = 484
   OR id = 485
   OR id = 486
   OR id = 487
   OR id = 488
   OR id = 489
   OR id = 490
   OR id = 491
   OR id = 492
   OR id = 493
   OR id = 494
   OR id = 495
   OR id = 496
   OR id = 497
   OR id = 498
   OR id = 499
   OR id = 500
   OR id = 501
   OR id = 502
   OR id = 503
   OR id = 504
   OR id = 505
   OR id = 506
   OR id = 507
   OR id = 508
   OR id = 509
   OR id = 510
   OR id = 511
   OR id = 512
   OR id = 513
   OR id = 514
   OR id = 515
   OR id = 516
   OR id = 517
   OR id = 518
   OR id = 519
   OR id = 520
   OR id = 521
   OR id = 522
   OR id = 523
   OR id = 524
   OR id = 525
   OR id = 526
   OR id = 527
   OR id = 528
   OR id = 529
   OR id = 530
   OR id = 531
   OR id = 532
   OR id = 533
   OR id = 534
   OR id = 535
   OR id = 536
   OR id = 537
   OR id = 538
   OR id = 539
   OR id = 540
   OR id = 541
   OR id = 542
   OR id = 543
   OR id = 544
   OR id = 545
   OR id = 546
   OR id = 547
   OR id = 548
   OR id = 549
   OR id = 550
   OR id = 551
   OR id = 552
   OR id = 553
   OR id = 554
   OR id = 555
   OR id = 556
   OR id = 557
   OR id = 558
   OR id = 559
   OR id = 560
   OR id = 561
   OR id = 562
   OR id = 563
   OR id = 564
   OR id = 565
   OR id = 566
   OR id = 567
   OR id = 568
   OR id = 569
   OR id = 570
   OR id = 571
   OR id = 572
   OR id = 573
   OR id = 574
   OR id = 575
   OR id = 576
   OR id = 577
   OR id = 578
   OR id = 579
   OR id = 580
   OR id = 581
   OR id = 582
   OR id = 583
   OR id = 584
   OR id = 585
   OR id = 586
   OR id = 587
   OR id = 588
   OR id = 589
   OR id = 590
   OR id = 591
   OR id = 592
   OR id = 593
   OR id = 594
   OR id = 595
   OR id = 596
   OR id = 597
   OR id = 598
   OR id = 599
   OR id = 600
   OR id = 601
   OR id = 602
   OR id = 603
   OR id = 604
   OR id = 605
   OR id = 606
   OR id = 607
   OR id = 608
   OR id = 609
   OR id = 610
   OR id = 611
   OR id = 612
   OR id = 613
   OR id = 614
   OR id = 615
   OR id = 616
   OR id = 617
   OR id = 618
   OR id = 619
   OR id = 620
   OR id = 621
   OR id = 622
   OR id = 623
   OR id = 624
   OR id = 625
   OR id = 626
   OR id = 627
   OR id = 628
   OR id = 629
   OR id = 630
   OR id = 631
   OR id = 632
   OR id = 633
   OR id = 634
   OR id = 635
   OR id = 636
   OR id = 637
   OR id = 638
   OR id = 639
   OR id = 640
   OR id = 641
   OR id = 642
   OR id = 643
   OR id = 644
   OR id = 645
   OR id = 646
   OR id = 647
   OR id = 648
   OR id = 649
   OR id = 650
   OR id = 651
   OR id = 652
   OR id = 653
   OR id = 654
   OR id = 655
   OR id = 656
   OR id = 657
   OR id = 658
   OR id = 659
   OR id = 660
   OR id = 661
   OR id = 662
   OR id = 663
   OR id = 664
   OR id = 665
   OR id = 666
   OR id = 667
   OR id = 668
   OR id = 669
   OR id = 670
   OR id = 671
   OR id = 672
   OR id = 673
   OR id = 674
   OR id = 675
   OR id = 676
   OR id = 677
   OR id = 678
   OR id = 679
   OR id = 680
   OR id = 681
   OR id = 682
   OR id = 683
   OR id = 684
   OR id = 685
   OR id = 686
   OR id = 687
   OR id = 688
   OR id = 689
   OR id = 690
   OR id = 691
   OR id = 692
   OR id = 693
   OR id = 694
   OR id = 695
   OR id = 696
   OR id = 697
   OR id = 698
   OR id = 699
   OR id = 700
   OR id = 701
   OR id = 702
   OR id = 703
   OR id = 704
   OR id = 705
   OR id = 706
   OR id = 707
   OR id = 708
   OR id = 709
   OR id = 710
   OR id = 711
   OR id = 712
   OR id = 713
   OR id = 714
   OR id = 715
   OR id = 716
   OR id = 717
   OR id = 718
   OR id = 719
   OR id = 720
   OR id = 721
   OR id = 722
   OR id = 723
   OR id = 724
   OR id = 725
   OR id = 726
   OR id = 727
   OR id = 728
   OR id = 729
   OR id = 730
   OR id = 731
   OR id = 732
   OR id = 733
   OR id = 734
   OR id = 735
   OR id = 736
   OR id = 737
   OR id = 738
   OR id = 739
   OR id = 740
   OR id = 741
   OR id = 742
   OR id = 743
   OR id = 744
   OR id = 745
   OR id = 746
   OR id = 747
   OR id = 748
   OR id = 749
   OR id = 750
   OR id = 751
   OR id = 752
   OR id = 753
   OR id = 754
   OR id = 755
   OR id = 756
   OR id = 757
   OR id = 758
   OR id = 759
   OR id = 760
   OR id = 761
   OR id = 762
   OR id = 763
   OR id = 764
   OR id = 765
   OR id = 766
   OR id = 767
   OR id = 768
   OR id = 769
   OR id = 770
   OR id = 771
   OR id = 772
   OR id = 773
   OR id = 774
   OR id = 775
   OR id = 776
   OR id = 777
   OR id = 778
   OR id = 779
   OR id = 780
   OR id = 781
   OR id = 782
   OR id = 783
   OR id = 784
   OR id = 785
   OR id = 786
   OR id = 787
   OR id = 788
   OR id = 789
   OR id = 790
   OR id = 791
   OR id = 792
   OR id = 793
   OR id = 794
   OR id = 795
   OR id = 796
   OR id = 797
   OR id = 798
   OR id = 799
   OR id = 800
   OR id = 801
   OR id = 802
   OR id = 803
   OR id = 804
   OR id = 805
   OR id = 806
   OR id = 807
   OR id = 808
   OR id = 809
   OR id = 810
   OR id = 811
   OR id = 812
   OR id = 813
   OR id = 814
   OR id = 815
   OR id = 816
   OR id = 817
   OR id = 818
   OR id = 819
   OR id = 820
   OR id = 821
   OR id = 822
   OR id = 823
   OR id = 824
   OR id = 825
   OR id = 826
   OR id = 827
   OR id = 828
   OR id = 829
   OR id = 830
   OR id = 831
   OR id = 832
   OR id = 833
   OR id = 834
   OR id = 835
   OR id = 836
   OR id = 837
   OR id = 838
   OR id = 839
   OR id = 840
   OR id = 841
   OR id = 842
   OR id = 843
   OR id = 844
   OR id = 845
   OR id = 846
   OR id = 847
   OR id = 848
   OR id = 849
   OR id = 850
   OR id = 851
   OR id = 852
   OR id = 853
   OR id = 854
   OR id = 855
   OR id = 856
   OR id = 857
   OR id = 858
   OR id = 859
   OR id = 860
   OR id = 861
   OR id = 862
   OR id = 863
   OR id = 864
   OR id = 865
   OR id = 866
   OR id = 867
   OR id = 868
   OR id = 869
   OR id = 870
   OR id = 871
   OR id = 872
   OR id = 873
   OR id = 874
   OR id = 875
   OR id = 876
   OR id = 877
   OR id = 878
   OR id = 879
   OR id = 880
   OR id = 881
   OR id = 882
   OR id = 883
   OR id = 884
   OR id = 885
   OR id = 886
   OR id = 887
   OR id = 888
   OR id = 889
   OR id = 890
   OR id = 891
   OR id = 892
   OR id = 893
   OR id = 894
   OR id = 895
   OR id = 896
   OR id = 897
   OR id = 898
   OR id = 899
   OR id = 900
   OR id = 901
   OR id = 902
   OR id = 903
   OR id = 904
   OR id = 905
   OR id = 906
   OR id = 907
   OR id = 908
   OR id = 909
   OR id = 910
   OR id = 911
   OR id = 912
   OR id = 913
   OR id = 914
   OR id = 915
   OR id = 916
   OR id = 917
   OR id = 918
   OR id = 919
   OR id = 920
   OR id = 921
   OR id = 922
   OR id = 923
   OR id = 924
   OR id = 925
   OR id = 926
   OR id = 927
   OR id = 928
   OR id = 929
   OR id = 930
   OR id = 931
   OR id = 932
   OR id = 933
   OR id = 934
   OR id = 935
   OR id = 936
   OR id = 937
   OR id = 938
   OR id = 939
   OR id = 940
   OR id = 941
   OR id = 942
   OR id = 943
   OR id = 944
   OR id = 945
   OR id = 946
   OR id = 947
   OR id = 948
   OR id = 949
   OR id = 950
   OR id = 951
   OR id = 952
   OR id = 953
   OR id = 954
   OR id = 955
   OR id = 956
   OR id = 957
   OR id = 958
   OR id = 959
   OR id = 960
   OR id = 961
   OR id = 962
   OR id = 963
   OR id = 964
   OR id = 965
   OR id = 966
   OR id = 967
   OR id = 968
   OR id = 969
   OR id = 970
   OR id = 971
   OR id = 972
   OR id = 973
   OR id = 974
   OR id = 975
   OR id = 976
   OR id = 977
   OR id = 978
   OR id = 979
   OR id = 980
   OR id = 981
   OR id = 982
   OR id = 983
   OR id = 984
   OR id = 985
   OR id = 986
   OR id = 987
   OR id = 988
   OR id = 989
   OR id = 990
   OR id = 991
   OR id = 992
   OR id = 993
   OR id = 994
   OR id = 995
   OR id = 996
   OR id = 997
   OR id = 998
   OR id = 999
   OR id = 1000
   OR id = 1001
   OR id = 1002
   OR id = 1003
   OR id = 1004
   OR id = 1005
   OR id = 1006
   OR id = 1007
   OR id = 1008
   OR id = 1009
   OR id = 1010
   OR id = 1011
   OR id = 1012
   OR id = 1013
   OR id = 1014
   OR id = 1015
   OR id = 1016
   OR id = 1017
   OR id = 1018
   OR id = 1019
   OR id = 1020
   OR id = 1021
   OR id = 1022
   OR id = 1023
   OR id = 1024
   OR id = 1025
   OR id = 1026
   OR id = 1027
   OR id = 1028
   OR id = 1029
   OR id = 1030
   OR id = 1031
   OR id = 1032
   OR id = 1033
   OR id = 1034
   OR id = 1035
   OR id = 1036
   OR id = 1037
   OR id = 1038
   OR id = 1039
   OR id = 1040
   OR id = 1041
   OR id = 1042
   OR id = 1043
   OR id = 1044
   OR id = 1045
   OR id = 1046
   OR id = 1047
   OR id = 1048
   OR id = 1049
   OR id = 1050
   OR id = 1051
   OR id = 1052
   OR id = 1053
   OR id = 1054
   OR id = 1055
   OR id = 1056
   OR id = 1057
   OR id = 1058
   OR id = 1059
   OR id = 1060
   OR id = 1061
   OR id = 1062
   OR id = 1063
   OR id = 1064
   OR id = 1065
   OR id = 1066
   OR id = 1067
   OR id = 1068
   OR id = 1069
   OR id = 1070
   OR id = 1071
   OR id = 1072
   OR id = 1073
   OR id = 1074
   OR id = 1075
   OR id = 1076
   OR id = 1077
   OR id = 1078
   OR id = 1079
   OR id = 1080
   OR id = 1081
   OR id = 1082
   OR id = 1083
   OR id = 1084
   OR id = 1085
   OR id = 1086
   OR id = 1087
   OR id = 1088
   OR id = 1089
   OR id = 1090
   OR id = 1091
   OR id = 1092
   OR id = 1093
   OR id = 1094
   OR id = 1095
   OR id = 1096
   OR id = 1097
   OR id = 1098
   OR id = 1099
   OR id = 1100
   OR id = 1101
   OR id = 1102
   OR id = 1103
   OR id = 1104
   OR id = 1105
   OR id = 1106
   OR id = 1107
   OR id = 1108
   OR id = 1109
   OR id = 1110
   OR id = 1111
   OR id = 1112
   OR id = 1113
   OR id = 1114
   OR id = 1115
   OR id = 1116
   OR id = 1117
   OR id = 1118
   OR id = 1119
   OR id = 1120
   OR id = 1121
   OR id = 1122
   OR id = 1123
   OR id = 1124
   OR id = 1125
   OR id = 1126
   OR id = 1127
   OR id = 1128
   OR id = 1129
   OR id = 1130
   OR id = 1131
   OR id = 1132
   OR id = 1133
   OR id = 1134
   OR id = 1135
   OR id = 1136
   OR id = 1137
   OR id = 1138
   OR id = 1139
   OR id = 1140
   OR id = 1141
   OR id = 1142
   OR id = 1143
   OR id = 1144
   OR id = 1145
   OR id = 1146
   OR id = 1147
   OR id = 1148
   OR id = 1149
   OR id = 1150
   OR id = 1151
   OR id = 1152
   OR id = 1153
   OR id = 1154
   OR id = 1155
   OR id = 1156
   OR id = 1157
   OR id = 1158
   OR id = 1159
   OR id = 1160
   OR id = 1161
   OR id = 1162
   OR id = 1163
   OR id = 1164
   OR id = 1165
   OR id = 1166
   OR id = 1167
   OR id = 1168
   OR id = 1169
   OR id = 1170
   OR id = 1171
   OR id = 1172
   OR id = 1173
   OR id = 1174
   OR id = 1175
   OR id = 1176
   OR id = 1177
   OR id = 1178
   OR id = 1179
   OR id = 1180
   OR id = 1181
   OR id = 1182
   OR id = 1183
   OR id = 1184
   OR id = 1185
   OR id = 1186
   OR id = 1187
   OR id = 1188
   OR id = 1189
   OR id = 1190
   OR id = 1191
   OR id = 1192
   OR id = 1193
   OR id = 1194
   OR id = 1195
   OR id = 1196
   OR id = 1197
   OR id = 1198
   OR id = 1199
   OR id = 1200
   OR id = 1201
   OR id = 1202
   OR id = 1203
   OR id = 1204
   OR id = 1205
   OR id = 1206
   OR id = 1207
   OR id = 1208
   OR id = 1209
   OR id = 1210
   OR id = 1211
   OR id = 1212
   OR id = 1213
   OR id = 1214
   OR id = 1215
   OR id = 1216
   OR id = 1217
   OR id = 1218
   OR id = 1219
   OR id = 1220
   OR id = 1221
   OR id = 1222
   OR id = 1223
   OR id = 1224
   OR id = 1225
   OR id = 1226
   OR id = 1227
   OR id = 1228
   OR id = 1229
   OR id = 1230
   OR id = 1231
   OR id = 1232
   OR id = 1233
   OR id = 1234
   OR id = 1235
   OR id = 1236
   OR id = 1237
   OR id = 1238
   OR id = 1239
   OR id = 1240
   OR id = 1241
   OR id = 1242
   OR id = 1243
   OR id = 1244
   OR id = 1245
   OR id = 1246
   OR id = 1247
   OR id = 1248
   OR id = 1249
   OR id = 1250
   OR id = 1251
   OR id = 1252
   OR id = 1253
   OR id = 1254
   OR id = 1255
   OR id = 1256
   OR id = 1257
   OR id = 1258
   OR id = 1259
   OR id = 1260
   OR id = 1261
   OR id = 1262
   OR id = 1263
   OR id = 1264
   OR id = 1265
   OR id = 1266
   OR id = 1267
   OR id = 1268
   OR id = 1269
   OR id = 1270
   OR id = 1271
   OR id = 1272
   OR id = 1273
   OR id = 1274
   OR id = 1275
   OR id = 1276
   OR id = 1277
   OR id = 1278
   OR id = 1279
   OR id = 1280
   OR id = 1281
   OR id = 1282
   OR id = 1283
   OR id = 1284
   OR id = 1285
   OR id = 1286
   OR id = 1287
   OR id = 1288
   OR id = 1289
   OR id = 1290
   OR id = 1291
   OR id = 1292
   OR id = 1293
   OR id = 1294
   OR id = 1295
   OR id = 1296
   OR id = 1297
   OR id = 1298
   OR id = 1299
   OR id = 1300
   OR id = 1301
   OR id = 1302
   OR id = 1303
   OR id = 1304
   OR id = 1305
   OR id = 1306
   OR id = 1307
   OR id = 1308
   OR id = 1309
   OR id = 1310
   OR id = 1311
   OR id = 1312
   OR id = 1313
   OR id = 1314
   OR id = 1315
   OR id = 1316
   OR id = 1317
   OR id = 1318
   OR id = 1319
   OR id = 1320
   OR id = 1321
   OR id = 1322
   OR id = 1323
   OR id = 1324
   OR id = 1325
   OR id = 1326
   OR id = 1327
   OR id = 1328
   OR id = 1329
   OR id = 1330
   OR id = 1331
   OR id = 1332
   OR id = 1333
   OR id = 1334
   OR id = 1335
   OR id = 1336
   OR id = 1337
   OR id = 1338
   OR id = 1339
   OR id = 1340
   OR id = 1341
   OR id = 1342
   OR id = 1343
   OR id = 1344
   OR id = 1345
   OR id = 1346
   OR id = 1347
   OR id = 1348
   OR id = 1349
   OR id = 1350
   OR id = 1351
   OR id = 1352
   OR id = 1353
   OR id = 1354
   OR id = 1355
   OR id = 1356
   OR id = 1357
   OR id = 1358
   OR id = 1359
   OR id = 1360
   OR id = 1361
   OR id = 1362
   OR id = 1363
   OR id = 1364
   OR id = 1365
   OR id = 1366
   OR id = 1367
   OR id = 1368
   OR id = 1369
   OR id = 1370
   OR id = 1371
   OR id = 1372
   OR id = 1373
   OR id = 1374
   OR id = 1375
   OR id = 1376
   OR id = 1377
   OR id = 1378
   OR id = 1379
   OR id = 1380
   OR id = 1381
   OR id = 1382
   OR id = 1383
   OR id = 1384
   OR id = 1385
   OR id = 1386
   OR id = 1387
   OR id = 1388
   OR id = 1389
   OR id = 1390
   OR id = 1391
   OR id = 1392
   OR id = 1393
   OR id = 1394
   OR id = 1395
   OR id = 1396
   OR id = 1397
   OR id = 1398
   OR id = 1399
   OR id = 1400
   OR id = 1401
   OR id = 1402
   OR id = 1403
   OR id = 1404
   OR id = 1405
   OR id = 1406
   OR id = 1407
   OR id = 1408
   OR id = 1409
   OR id = 1410
   OR id = 1411
   OR id = 1412
   OR id = 1413
   OR id = 1414
   OR id = 1415
   OR id = 1416
   OR id = 1417
   OR id = 1418
   OR id = 1419
   OR id = 1420
   OR id = 1421
   OR id = 1422
   OR id = 1423
   OR id = 1424
   OR id = 1425
   OR id = 1426
   OR id = 1427
   OR id = 1428
   OR id = 1429
   OR id = 1430
   OR id = 1431
   OR id = 1432
   OR id = 1433
   OR id = 1434
   OR id = 1435
   OR id = 1436
   OR id = 1437
   OR id = 1438
   OR id = 1439
   OR id = 1440
   OR id = 1441
   OR id = 1442
   OR id = 1443
   OR id = 1444
   OR id = 1445
   OR id = 1446
   OR id = 1447
   OR id = 1448
   OR id = 1449
   OR id = 1450
   OR id = 1451
   OR id = 1452
   OR id = 1453
   OR id = 1454
   OR id = 1455
   OR id = 1456
   OR id = 1457
   OR id = 1458
   OR id = 1459
   OR id = 1460
   OR id = 1461
   OR id = 1462
   OR id = 1463
   OR id = 1464
   OR id = 1465
   OR id = 1466
   OR id = 1467
   OR id = 1468
   OR id = 1469
   OR id = 1470
   OR id = 1471
   OR id = 1472
   OR id = 1473
   OR id = 1474
   OR id = 1475
   OR id = 1476
   OR id = 1477
   OR id = 1478
   OR id = 1479
   OR id = 1480
   OR id = 1481
   OR id = 1482
   OR id = 1483
   OR id = 1484
   OR id = 1485
   OR id = 1486
   OR id = 1487
   OR id = 1488
   OR id = 1489
   OR id = 1490
   OR id = 1491
   OR id = 1492
   OR id = 1493
   OR id = 1494
   OR id = 1495
   OR id = 1496
   OR id = 1497
   OR id = 1498
   OR id = 1499
   OR id = 1500
   OR id = 1501
   OR id = 1502
   OR id = 1503
   OR id = 1504
   OR id = 1505
   OR id = 1506
   OR id = 1507
   OR id = 1508
   OR id = 1509
   OR id = 1510
   OR id = 1511
   OR id = 1512
   OR id = 1513
   OR id = 1514
   OR id = 1515
   OR id = 1516
   OR id = 1517
   OR id = 1518
   OR id = 1519
   OR id = 1520
   OR id = 1521
   OR id = 1522
   OR id = 1523
   OR id = 1524
   OR id = 1525
   OR id = 1526
   OR id = 1527
   OR id = 1528
   OR id = 1529
   OR id = 1530
   OR id = 1531
   OR id = 1532
   OR id = 1533
   OR id = 1534
   OR id = 1535
   OR id = 1536
   OR id = 1537
   OR id = 1538
   OR id = 1539
   OR id = 1540
   OR id = 1541
   OR id = 1542
   OR id = 1543
   OR id = 1544
   OR id = 1545
   OR id = 1546
   OR id = 1547
   OR id = 1548
   OR id = 1549
   OR id = 1550
   OR id = 1551
   OR id = 1552
   OR id = 1553
   OR id = 1554
   OR id = 1555
   OR id = 1556
   OR id = 1557
   OR id = 1558
   OR id = 1559
   OR id = 1560
   OR id = 1561
   OR id = 1562
   OR id = 1563
   OR id = 1564
   OR id = 1565
   OR id = 1566
   OR id = 1567
   OR id = 1568
   OR id = 1569
   OR id = 1570
   OR id = 1571
   OR id = 1572
   OR id = 1573
   OR id = 1574
   OR id = 1575
   OR id = 1576
   OR id = 1577
   OR id = 1578
   OR id = 1579
   OR id = 1580
   OR id = 1581
   OR id = 1582
   OR id = 1583
   OR id = 1584
   OR id = 1585
   OR id = 1586
   OR id = 1587
   OR id = 1588
   OR id = 1589
   OR id = 1590
   OR id = 1591
   OR id = 1592
   OR id = 1593
   OR id = 1594
   OR id = 1595
   OR id = 1596
   OR id = 1597
   OR id = 1598
   OR id = 1599
   OR id = 1600
   OR id = 1601
   OR id = 1602
   OR id = 1603
   OR id = 1604
   OR id = 1605
   OR id = 1606
   OR id = 1607
   OR id = 1608
   OR id = 1609
   OR id = 1610
   OR id = 1611
   OR id = 1612
   OR id = 1613
   OR id = 1614
   OR id = 1615
   OR id = 1616
   OR id = 1617
   OR id = 1618
   OR id = 1619
   OR id = 1620
   OR id = 1621
   OR id = 1622
   OR id = 1623
   OR id = 1624
   OR id = 1625
   OR id = 1626
   OR id = 1627
   OR id = 1628
   OR id = 1629
   OR id = 1630
   OR id = 1631
   OR id = 1632
   OR id = 1633
   OR id = 1634
   OR id = 1635
   OR id = 1636
   OR id = 1637
   OR id = 1638
   OR id = 1639
   OR id = 1640
   OR id = 1641
   OR id = 1642
   OR id = 1643
   OR id = 1644
   OR id = 1645
   OR id = 1646
   OR id = 1647
   OR id = 1648
   OR id = 1649
   OR id = 1650
   OR id = 1651
   OR id = 1652
   OR id = 1653
   OR id = 1654
   OR id = 1655
   OR id = 1656
   OR id = 1657
   OR id = 1658
   OR id = 1659
   OR id = 1660
   OR id = 1661
   OR id = 1662
   OR id = 1663
   OR id = 1664
   OR id = 1665
   OR id = 1666
   OR id = 1667
   OR id = 1668
   OR id = 1669
   OR id = 1670
   OR id = 1671
   OR id = 1672
   OR id = 1673
   OR id = 1674
   OR id = 1675
   OR id = 1676
   OR id = 1677
   OR id = 1678
   OR id = 1679
   OR id = 1680
   OR id = 1681
   OR id = 1682
   OR id = 1683
   OR id = 1684
   OR id = 1685
   OR id = 1686
   OR id = 1687
   OR id = 1688
   OR id = 1689
   OR id = 1690
   OR id = 1691
   OR id = 1692
   OR id = 1693
   OR id = 1694
   OR id = 1695
   OR id = 1696
   OR id = 1697
   OR id = 1698
   OR id = 1699
   OR id = 1700
   OR id = 1701
   OR id = 1702
   OR id = 1703
   OR id = 1704
   OR id = 1705
   OR id = 1706
   OR id = 1707
   OR id = 1708
   OR id = 1709
   OR id = 1710
   OR id = 1711
   OR id = 1712
   OR id = 1713
   OR id = 1714
   OR id = 1715
   OR id = 1716
   OR id = 1717
   OR id = 1718
   OR id = 1719
   OR id = 1720
   OR id = 1721
   OR id = 1722
   OR id = 1723
   OR id = 1724
   OR id = 1725
   OR id = 1726
   OR id = 1727
   OR id = 1728
   OR id = 1729
   OR id = 1730
   OR id = 1731
   OR id = 1732
   OR id = 1733
   OR id = 1734
   OR id = 1735
   OR id = 1736
   OR id = 1737
   OR id = 1738
   OR id = 1739
   OR id = 1740
   OR id = 1741
   OR id = 1742
   OR id = 1743
   OR id = 1744
   OR id = 1745
   OR id = 1746
   OR id = 1747
   OR id = 1748
   OR id = 1749
   OR id = 1750
   OR id = 1751
   OR id = 1752
   OR id = 1753
   OR id = 1754
   OR id = 1755
   OR id = 1756
   OR id = 1757
   OR id = 1758
   OR id = 1759
   OR id = 1760
   OR id = 1761
   OR id = 1762
   OR id = 1763
   OR id = 1764
   OR id = 1765
   OR id = 1766
   OR id = 1767
   OR id = 1768
   OR id = 1769
   OR id = 1770
   OR id = 1771
   OR id = 1772
   OR id = 1773
   OR id = 1774
   OR id = 1775
   OR id = 1776
   OR id = 1777
   OR id = 1778
   OR id = 1779
   OR id = 1780
   OR id = 1781
   OR id = 1782
   OR id = 1783
   OR id = 1784
   OR id = 1785
   OR id = 1786
   OR id = 1787
   OR id = 1788
   OR id = 1789
   OR id = 1790
   OR id = 1791
   OR id = 1792
   OR id = 1793
   OR id = 1794
   OR id = 1795
   OR id = 1796
   OR id = 1797
   OR id = 1798
   OR id = 1799
   OR id = 1800
   OR id = 1801
   OR id = 1802
   OR id = 1803
   OR id = 1804
   OR id = 1805
   OR id = 1806
   OR id = 1807
   OR id = 1808
   OR id = 1809
   OR id = 1810
   OR id = 1811
   OR id = 1812
   OR id = 1813
   OR id = 1814
   OR id = 1815
   OR id = 1816
   OR id = 1817
   OR id = 1818
   OR id = 1819
   OR id = 1820
   OR id = 1821
   OR id = 1822
   OR id = 1823
   OR id = 1824
   OR id = 1825
   OR id = 1826
   OR id = 1827
   OR id = 1828
   OR id = 1829
   OR id = 1830
   OR id = 1831
   OR id = 1832
   OR id = 1833
   OR id = 1834
   OR id = 1835
   OR id = 1836
   OR id = 1837
   OR id = 1838
   OR id = 1839
   OR id = 1840
   OR id = 1841
   OR id = 1842
   OR id = 1843
   OR id = 1844
   OR id = 1845
   OR id = 1846
   OR id = 1847
   OR id = 1848
   OR id = 1849
   OR id = 1850
   OR id = 1851
   OR id = 1852
   OR id = 1853
   OR id = 1854
   OR id = 1855
   OR id = 1856
   OR id = 1857
   OR id = 1858
   OR id = 1859
   OR id = 1860
   OR id = 1861
   OR id = 1862
   OR id = 1863
   OR id = 1864
   OR id = 1865
   OR id = 1866
   OR id = 1867
   OR id = 1868
   OR id = 1869
   OR id = 1870
   OR id = 1871
   OR id = 1872
   OR id = 1873
   OR id = 1874
   OR id = 1875
   OR id = 1876
   OR id = 1877
   OR id = 1878
   OR id = 1879
   OR id = 1880
   OR id = 1881
   OR id = 1882
   OR id = 1883
   OR id = 1884
   OR id = 1885
   OR id = 1886
   OR id = 1887
   OR id = 1888
   OR id = 1889
   OR id = 1890
   OR id = 1891
   OR id = 1892
   OR id = 1893
   OR id = 1894
   OR id = 1895
   OR id = 1896
   OR id = 1897
   OR id = 1898
   OR id = 1899
   OR id = 1900
   OR id = 1901
   OR id = 1902
   OR id = 1903
   OR id = 1904
   OR id = 1905
   OR id = 1906
   OR id = 1907
   OR id = 1908
   OR id = 1909
   OR id = 1910
   OR id = 1911
   OR id = 1912
   OR id = 1913
   OR id = 1914
   OR id = 1915
   OR id = 1916
   OR id = 1917
   OR id = 1918
   OR id = 1919
   OR id = 1920
   OR id = 1921
   OR id = 1922
   OR id = 1923
   OR id = 1924
   OR id = 1925
   OR id = 1926
   OR id = 1927
   OR id = 1928
   OR id = 1929
   OR id = 1930
   OR id = 1931
   OR id = 1932
   OR id = 1933
   OR id = 1934
   OR id = 1935
   OR id = 1936
   OR id = 1937
   OR id = 1938
   OR id = 1939
   OR id = 1940
   OR id = 1941
   OR id = 1942
   OR id = 1943
   OR id = 1944
   OR id = 1945
   OR id = 1946
   OR id = 1947
   OR id = 1948
   OR id = 1949
   OR id = 1950
   OR id = 1951
   OR id = 1952
   OR id = 1953
   OR id = 1954
   OR id = 1955
   OR id = 1956
   OR id = 1957
   OR id = 1958
   OR id = 1959
   OR id = 1960
   OR id = 1961
   OR id = 1962
   OR id = 1963
   OR id = 1964
   OR id = 1965
   OR id = 1966
   OR id = 1967
   OR id = 1968
   OR id = 1969
   OR id = 1970
   OR id = 1971
   OR id = 1972
   OR id = 1973
   OR id = 1974
   OR id = 1975
   OR id = 1976
   OR id = 1977
   OR id = 1978
   OR id = 1979
   OR id = 1980
   OR id = 1981
   OR id = 1982
   OR id = 1983
   OR id = 1984
   OR id = 1985
   OR id = 1986
   OR id = 1987
   OR id = 1988
   OR id = 1989
   OR id = 1990
   OR id = 1991
   OR id = 1992
   OR id = 1993
   OR id = 1994
   OR id = 1995
   OR id = 1996
   OR id = 1997
   OR id = 1998
   OR id = 1999
   OR id = 2000
   OR id = 2001
   OR id = 2002
   OR id = 2003
   OR id = 2004
   OR id = 2005
   OR id = 2006
   OR id = 2007
   OR id = 2008
   OR id = 2009
   OR id = 2010
   OR id = 2011
   OR id = 2012
   OR id = 2013
   OR id = 2014
   OR id = 2015
   OR id = 2016
   OR id = 2017
   OR id = 2018
   OR id = 2019
   OR id = 2020
   OR id = 2021
   OR id = 2022
   OR id = 2023
   OR id = 2024
   OR id = 2025
   OR id = 2026
   OR id = 2027
   OR id = 2028
   OR id = 2029
   OR id = 2030
   OR id = 2031
   OR id = 2032
   OR id = 2033
   OR id = 2034
   OR id = 2035
   OR id = 2036
   OR id = 2037
   OR id = 2038
   OR id = 2039
   OR id = 2040
   OR id = 2041
   OR id = 2042
   OR id = 2043
   OR id = 2044
   OR id = 2045
   OR id = 2046
   OR id = 2047
   OR id = 2048
   OR id = 2049
   OR id = 2050
   OR id = 2051
   OR id = 2052
   OR id = 2053
   OR id = 2054
   OR id = 2055
   OR id = 2056
   OR id = 2057
   OR id = 2058
   OR id = 2059
   OR id = 2060
   OR id = 2061
   OR id = 2062
   OR id = 2063
   OR id = 2064
   OR id = 2065
   OR id = 2066
   OR id = 2067
   OR id = 2068
   OR id = 2069
   OR id = 2070
   OR id = 2071
   OR id = 2072
   OR id = 2073
   OR id = 2074
   OR id = 2075
   OR id = 2076
   OR id = 2077
   OR id = 2078
   OR id = 2079
   OR id = 2080
   OR id = 2081
   OR id = 2082
   OR id = 2083
   OR id = 2084
   OR id = 2085
   OR id = 2086
   OR id = 2087
   OR id = 2088
   OR id = 2089
   OR id = 2090
   OR id = 2091
   OR id = 2092
   OR id = 2093
   OR id = 2094
   OR id = 2095
   OR id = 2096
   OR id = 2097
   OR id = 2098
   OR id = 2099
   OR id = 2100
   OR id = 2101
   OR id = 2102
   OR id = 2103
   OR id = 2104
   OR id = 2105
   OR id = 2106
   OR id = 2107
   OR id = 2108
   OR id = 2109
   OR id = 2110
   OR id = 2111
   OR id = 2112
   OR id = 2113
   OR id = 2114
   OR id = 2115
   OR id = 2116
   OR id = 2117
   OR id = 2118
   OR id = 2119
   OR id = 2120
   OR id = 2121
   OR id = 2122
   OR id = 2123
   OR id = 2124
   OR id = 2125
   OR id = 2126
   OR id = 2127
   OR id = 2128
   OR id = 2129
   OR id = 2130
   OR id = 2131
   OR id = 2132
   OR id = 2133
   OR id = 2134
   OR id = 2135
   OR id = 2136
   OR id = 2137
   OR id = 2138
   OR id = 2139
   OR id = 2140
   OR id = 2141
   OR id = 2142
   OR id = 2143
   OR id = 2144
   OR id = 2145
   OR id = 2146
   OR id = 2147
   OR id = 2148
   OR id = 2149
   OR id = 2150
   OR id = 2151
   OR id = 2152
   OR id = 2153
   OR id = 2154
   OR id = 2155
   OR id = 2156
   OR id = 2157
   OR id = 2158
   OR id = 2159
   OR id = 2160
   OR id = 2161
   OR id = 2162
   OR id = 2163
   OR id = 2164
   OR id = 2165
   OR id = 2166
   OR id = 2167
   OR id = 2168
   OR id = 2169
   OR id = 2170
   OR id = 2171
   OR id = 2172
   OR id = 2173
   OR id = 2174
   OR id = 2175
   OR id = 2176
   OR id = 2177
   OR id = 2178
   OR id = 2179
   OR id = 2180
   OR id = 2181
   OR id = 2182
   OR id = 2183
   OR id = 2184
   OR id = 2185
   OR id = 2186
   OR id = 2187
   OR id = 2188
   OR id = 2189
   OR id = 2190
   OR id = 2191
   OR id = 2192
   OR id = 2193
   OR id = 2194
   OR id = 2195
   OR id = 2196
   OR id = 2197
   OR id = 2198
   OR id = 2199
   OR id = 2200
   OR id = 2201
   OR id = 2202
   OR id = 2203
   OR id = 2204
   OR id = 2205
   OR id = 2206
   OR id = 2207
   OR id = 2208
   OR id = 2209
   OR id = 2210
   OR id = 2211
   OR id = 2212
   OR id = 2213
   OR id = 2214
   OR id = 2215
   OR id = 2216
   OR id = 2217
   OR id = 2218
   OR id = 2219
   OR id = 2220
   OR id = 2221
   OR id = 2222
   OR id = 2223
   OR id = 2224
   OR id = 2225
   OR id = 2226
   OR id = 2227
   OR id = 2228
   OR id = 2229
   OR id = 2230
   OR id = 2231
   OR id = 2232
   OR id = 2233
   OR id = 2234
   OR id = 2235
   OR id = 2236
   OR id = 2237
   OR id = 2238
   OR id = 2239
   OR id = 2240
   OR id = 2241
   OR id = 2242
   OR id = 2243
   OR id = 2244
   OR id = 2245
   OR id = 2246
   OR id = 2247
   OR id = 2248
   OR id = 2249
   OR id = 2250
   OR id = 2251
   OR id = 2252
   OR id = 2253
   OR id = 2254
   OR id = 2255
   OR id = 2256
   OR id = 2257
   OR id = 2258
   OR id = 2259
   OR id = 2260
   OR id = 2261
   OR id = 2262
   OR id = 2263
   OR id = 2264
   OR id = 2265
   OR id = 2266
   OR id = 2267
   OR id = 2268
   OR id = 2269
   OR id = 2270
   OR id = 2271
   OR id = 2272
   OR id = 2273
   OR id = 2274
   OR id = 2275
   OR id = 2276
   OR id = 2277
   OR id = 2278
   OR id = 2279
   OR id = 2280
   OR id = 2281
   OR id = 2282
   OR id = 2283
   OR id = 2284
   OR id = 2285
   OR id = 2286
   OR id = 2287
   OR id = 2288
   OR id = 2289
   OR id = 2290
   OR id = 2291
   OR id = 2292
   OR id = 2293
   OR id = 2294
   OR id = 2295
   OR id = 2296
   OR id = 2297
   OR id = 2298
   OR id = 2299
   OR id = 2300
   OR id = 2301
   OR id = 2302
   OR id = 2303
   OR id = 2304
   OR id = 2305
   OR id = 2306
   OR id = 2307
   OR id = 2308
   OR id = 2309
   OR id = 2310
   OR id = 2311
   OR id = 2312
   OR id = 2313
   OR id = 2314
   OR id = 2315
   OR id = 2316
   OR id = 2317
   OR id = 2318
   OR id = 2319
   OR id = 2320
   OR id = 2321
   OR id = 2322
   OR id = 2323
   OR id = 2324
   OR id = 2325
   OR id = 2326
   OR id = 2327
   OR id = 2328
   OR id = 2329
   OR id = 2330
   OR id = 2331
   OR id = 2332
   OR id = 2333
   OR id = 2334
   OR id = 2335
   OR id = 2336
   OR id = 2337
   OR id = 2338
   OR id = 2339
   OR id = 2340
   OR id = 2341
   OR id = 2342
   OR id = 2343
   OR id = 2344
   OR id = 2345
   OR id = 2346
   OR id = 2347
   OR id = 2348
   OR id = 2349
   OR id = 2350
   OR id = 2351
   OR id = 2352
   OR id = 2353
   OR id = 2354
   OR id = 2355
   OR id = 2356
   OR id = 2357
   OR id = 2358
   OR id = 2359
   OR id = 2360
   OR id = 2361
   OR id = 2362
   OR id = 2363
   OR id = 2364
   OR id = 2365
   OR id = 2366
   OR id = 2367
   OR id = 2368
   OR id = 2369
   OR id = 2370
   OR id = 2371
   OR id = 2372
   OR id = 2373
   OR id = 2374
   OR id = 2375
   OR id = 2376
   OR id = 2377
   OR id = 2378
   OR id = 2379
   OR id = 2380
   OR id = 2381
   OR id = 2382
   OR id = 2383
   OR id = 2384
   OR id = 2385
   OR id = 2386
   OR id = 2387
   OR id = 2388
   OR id = 2389
   OR id = 2390
   OR id = 2391
   OR id = 2392
   OR id = 2393
   OR id = 2394
   OR id = 2395
   OR id = 2396
   OR id = 2397
   OR id = 2398
   OR id = 2399
   OR id = 2400
   OR id = 2401
   OR id = 2402
   OR id = 2403
   OR id = 2404
   OR id = 2405
   OR id = 2406
   OR id = 2407
   OR id = 2408
   OR id = 2409
   OR id = 2410
   OR id = 2411
   OR id = 2412
   OR id = 2413
   OR id = 2414
   OR id = 2415
   OR id = 2416
   OR id = 2417
   OR id = 2418
   OR id = 2419
   OR id = 2420
   OR id = 2421
   OR id = 2422
   OR id = 2423
   OR id = 2424
   OR id = 2425
   OR id = 2426
   OR id = 2427
   OR id = 2428
   OR id = 2429
   OR id = 2430
   OR id = 2431
   OR id = 2432
   OR id = 2433
   OR id = 2434
   OR id = 2435
   OR id = 2436
   OR id = 2437
   OR id = 2438
   OR id = 2439
   OR id = 2440
   OR id = 2441
   OR id = 2442
   OR id = 2443
   OR id = 2444
   OR id = 2445
   OR id = 2446
   OR id = 2447
   OR id = 2448
   OR id = 2449
   OR id = 2450
   OR id = 2451
   OR id = 2452
   OR id = 2453
   OR id = 2454
   OR id = 2455
   OR id = 2456
   OR id = 2457
   OR id = 2458
   OR id = 2459
   OR id = 2460
   OR id = 2461
   OR id = 2462
   OR id = 2463
   OR id = 2464
   OR id = 2465
   OR id = 2466
   OR id = 2467
   OR id = 2468
   OR id = 2469
   OR id = 2470
   OR id = 2471
   OR id = 2472
   OR id = 2473
   OR id = 2474
   OR id = 2475
   OR id = 2476
   OR id = 2477
   OR id = 2478
   OR id = 2479
   OR id = 2480
   OR id = 2481
   OR id = 2482
   OR id = 2483
   OR id = 2484
   OR id = 2485
   OR id = 2486
   OR id = 2487
   OR id = 2488
   OR id = 2489
   OR id = 2490
   OR id = 2491
   OR id = 2492
   OR id = 2493
   OR id = 2494
   OR id = 2495
   OR id = 2496
   OR id = 2497
   OR id = 2498
   OR id = 2499
   OR id = 2500
   OR id = 2501
   OR id = 2502
   OR id = 2503
   OR id = 2504
   OR id = 2505
   OR id = 2506
   OR id = 2507
   OR id = 2508
   OR id = 2509
   OR id = 2510
   OR id = 2511
   OR id = 2512
   OR id = 2513
   OR id = 2514
   OR id = 2515
   OR id = 2516
   OR id = 2517
   OR id = 2518
   OR id = 2519
   OR id = 2520
   OR id = 2521
   OR id = 2522
   OR id = 2523
   OR id = 2524
   OR id = 2525
   OR id = 2526
   OR id = 2527
   OR id = 2528
   OR id = 2529
   OR id = 2530
   OR id = 2531
   OR id = 2532
   OR id = 2533
   OR id = 2534
   OR id = 2535
   OR id = 2536
   OR id = 2537
   OR id = 2538
   OR id = 2539
   OR id = 2540
   OR id = 2541
   OR id = 2542
   OR id = 2543
   OR id = 2544
   OR id = 2545
   OR id = 2546
   OR id = 2547
   OR id = 2548
   OR id = 2549
   OR id = 2550
   OR id = 2551
   OR id = 2552
   OR id = 2553
   OR id = 2554
   OR id = 2555
   OR id = 2556
   OR id = 2557
   OR id = 2558
   OR id = 2559
   OR id = 2560
   OR id = 2561
   OR id = 2562
   OR id = 2563
   OR id = 2564
   OR id = 2565
   OR id = 2566
   OR id = 2567
   OR id = 2568
   OR id = 2569
   OR id = 2570
   OR id = 2571
   OR id = 2572
   OR id = 2573
   OR id = 2574
   OR id = 2575
   OR id = 2576
   OR id = 2577
   OR id = 2578
   OR id = 2579
   OR id = 2580
   OR id = 2581
   OR id = 2582
   OR id = 2583
   OR id = 2584
   OR id = 2585
   OR id = 2586
   OR id = 2587
   OR id = 2588
   OR id = 2589
   OR id = 2590
   OR id = 2591
   OR id = 2592
   OR id = 2593
   OR id = 2594
   OR id = 2595
   OR id = 2596
   OR id = 2597
   OR id = 2598
   OR id = 2599
   OR id = 2600
   OR id = 2601
   OR id = 2602
   OR id = 2603
   OR id = 2604
   OR id = 2605
   OR id = 2606
   OR id = 2607
   OR id = 2608
   OR id = 2609
   OR id = 2610
   OR id = 2611
   OR id = 2612
   OR id = 2613
   OR id = 2614
   OR id = 2615
   OR id = 2616
   OR id = 2617
   OR id = 2618
   OR id = 2619
   OR id = 2620
   OR id = 2621
   OR id = 2622
   OR id = 2623
   OR id = 2624
   OR id = 2625
   OR id = 2626
   OR id = 2627
   OR id = 2628
   OR id = 2629
   OR id = 2630
   OR id = 2631
   OR id = 2632
   OR id = 2633
   OR id = 2634
   OR id = 2635
   OR id = 2636
   OR id = 2637
   OR id = 2638
   OR id = 2639
   OR id = 2640
   OR id = 2641
   OR id = 2642
   OR id = 2643
   OR id = 2644
   OR id = 2645
   OR id = 2646
   OR id = 2647
   OR id = 2648
   OR id = 2649
   OR id = 2650
   OR id = 2651
   OR id = 2652
   OR id = 2653
   OR id = 2654
   OR id = 2655
   OR id = 2656
   OR id = 2657
   OR id = 2658
   OR id = 2659
   OR id = 2660
   OR id = 2661
   OR id = 2662
   OR id = 2663
   OR id = 2664
   OR id = 2665
   OR id = 2666
   OR id = 2667
   OR id = 2668
   OR id = 2669
   OR id = 2670
   OR id = 2671
   OR id = 2672
   OR id = 2673
   OR id = 2674
   OR id = 2675
   OR id = 2676
   OR id = 2677
   OR id = 2678
   OR id = 2679
   OR id = 2680
   OR id = 2681
   OR id = 2682
   OR id = 2683
   OR id = 2684
   OR id = 2685
   OR id = 2686
   OR id = 2687
   OR id = 2688
   OR id = 2689
   OR id = 2690
   OR id = 2691
   OR id = 2692
   OR id = 2693
   OR id = 2694
   OR id = 2695
   OR id = 2696
   OR id = 2697
   OR id = 2698
   OR id = 2699
   OR id = 2700
   OR id = 2701
   OR id = 2702
   OR id = 2703
   OR id = 2704
   OR id = 2705
   OR id = 2706
   OR id = 2707
   OR id = 2708
   OR id = 2709
   OR id = 2710
   OR id = 2711
   OR id = 2712
   OR id = 2713
   OR id = 2714
   OR id = 2715
   OR id = 2716
   OR id = 2717
   OR id = 2718
   OR id = 2719
   OR id = 2720
   OR id = 2721
   OR id = 2722
   OR id = 2723
   OR id = 2724
   OR id = 2725
   OR id = 2726
   OR id = 2727
   OR id = 2728
   OR id = 2729
   OR id = 2730
   OR id = 2731
   OR id = 2732
   OR id = 2733
   OR id = 2734
   OR id = 2735
   OR id = 2736
   OR id = 2737
   OR id = 2738
   OR id = 2739
   OR id = 2740
   OR id = 2741
   OR id = 2742
   OR id = 2743
   OR id = 2744
   OR id = 2745
   OR id = 2746
   OR id = 2747
   OR id = 2748
   OR id = 2749
   OR id = 2750
   OR id = 2751
   OR id = 2752
   OR id = 2753
   OR id = 2754
   OR id = 2755
   OR id = 2756
   OR id = 2757
   OR id = 2758
   OR id = 2759
   OR id = 2760
   OR id = 2761
   OR id = 2762
   OR id = 2763
   OR id = 2764
   OR id = 2765
   OR id = 2766
   OR id = 2767
   OR id = 2768
   OR id = 2769
   OR id = 2770
   OR id = 2771
   OR id = 2772
   OR id = 2773
   OR id = 2774
   OR id = 2775
   OR id = 2776
   OR id = 2777
   OR id = 2778
   OR id = 2779
   OR id = 2780
   OR id = 2781
   OR id = 2782
   OR id = 2783
   OR id = 2784
   OR id = 2785
   OR id = 2786
   OR id = 2787
   OR id = 2788
   OR id = 2789
   OR id = 2790
   OR id = 2791
   OR id = 2792
   OR id = 2793
   OR id = 2794
   OR id = 2795
   OR id = 2796
   OR id = 2797
   OR id = 2798
   OR id = 2799
   OR id = 2800
   OR id = 2801
   OR id = 2802
   OR id = 2803
   OR id = 2804
   OR id = 2805
   OR id = 2806
   OR id = 2807
   OR id = 2808
   OR id = 2809
   OR id = 2810
   OR id = 2811
   OR id = 2812
   OR id = 2813
   OR id = 2814
   OR id = 2815
   OR id = 2816
   OR id = 2817
   OR id = 2818
   OR id = 2819
   OR id = 2820
   OR id = 2821
   OR id = 2822
   OR id = 2823
   OR id = 2824
   OR id = 2825
   OR id = 2826
   OR id = 2827
   OR id = 2828
   OR id = 2829
   OR id = 2830
   OR id = 2831
   OR id = 2832
   OR id = 2833
   OR id = 2834
   OR id = 2835
   OR id = 2836
   OR id = 2837
   OR id = 2838
   OR id = 2839
   OR id = 2840
   OR id = 2841
   OR id = 2842
   OR id = 2843
   OR id = 2844
   OR id = 2845
   OR id = 2846
   OR id = 2847
   OR id = 2848
   OR id = 2849
   OR id = 2850
   OR id = 2851
   OR id = 2852
   OR id = 2853
   OR id = 2854
   OR id = 2855
   OR id = 2856
   OR id = 2857
   OR id = 2858
   OR id = 2859
   OR id = 2860
   OR id = 2861
   OR id = 2862
   OR id = 2863
   OR id = 2864
   OR id = 2865
   OR id = 2866
   OR id = 2867
   OR id = 2868
   OR id = 2869
   OR id = 2870
   OR id = 2871
   OR id = 2872
   OR id = 2873
   OR id = 2874
   OR id = 2875
   OR id = 2876
   OR id = 2877
   OR id = 2878
   OR id = 2879
   OR id = 2880
   OR id = 2881
   OR id = 2882
   OR id = 2883
   OR id = 2884
   OR id = 2885
   OR id = 2886
   OR id = 2887
   OR id = 2888
   OR id = 2889
   OR id = 2890
   OR id = 2891
   OR id = 2892
   OR id = 2893
   OR id = 2894
   OR id = 2895
   OR id = 2896
   OR id = 2897
   OR id = 2898
   OR id = 2899
   OR id = 2900
   OR id = 2901
   OR id = 2902
   OR id = 2903
   OR id = 2904
   OR id = 2905
   OR id = 2906
   OR id = 2907
   OR id = 2908
   OR id = 2909
   OR id = 2910
   OR id = 2911
   OR id = 2912
   OR id = 2913
   OR id = 2914
   OR id = 2915
   OR id = 2916
   OR id = 2917
   OR id = 2918
   OR id = 2919
   OR id = 2920
   OR id = 2921
   OR id = 2922
   OR id = 2923
   OR id = 2924
   OR id = 2925
   OR id = 2926
   OR id = 2927
   OR id = 2928
   OR id = 2929
   OR id = 2930
   OR id = 2931
   OR id = 2932
   OR id = 2933
   OR id = 2934
   OR id = 2935
   OR id = 2936
   OR id = 2937
   OR id = 2938
   OR id = 2939
   OR id = 2940
   OR id = 2941
   OR id = 2942
   OR id = 2943
   OR id = 2944
   OR id = 2945
   OR id = 2946
   OR id = 2947
   OR id = 2948
   OR id = 2949
   OR id = 2950
   OR id = 2951
   OR id = 2952
   OR id = 2953
   OR id = 2954
   OR id = 2955
   OR id = 2956
   OR id = 2957
   OR id = 2958
   OR id = 2959
   OR id = 2960
   OR id = 2961
   OR id = 2962
   OR id = 2963
   OR id = 2964
   OR id = 2965
   OR id = 2966
   OR id = 2967
   OR id = 2968
   OR id = 2969
   OR id = 2970
   OR id = 2971
   OR id = 2972
   OR id = 2973
   OR id = 2974
   OR id = 2975
   OR id = 2976
   OR id = 2977
   OR id = 2978
   OR id = 2979
   OR id = 2980
   OR id = 2981
   OR id = 2982
   OR id = 2983
   OR id = 2984
   OR id = 2985
   OR id = 2986
   OR id = 2987
   OR id = 2988
   OR id = 2989
   OR id = 2990
   OR id = 2991
   OR id = 2992
   OR id = 2993
   OR id = 2994
   OR id = 2995
   OR id = 2996
   OR id = 2997
   OR id = 2998
   OR id = 2999
;;
-- STR-005: 10000-element IN list
SELECT COUNT(*)
FROM t
WHERE id IN
      (0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30,
       31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58,
       59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80, 81, 82, 83, 84, 85, 86,
       87, 88, 89, 90, 91, 92, 93, 94, 95, 96, 97, 98, 99, 100, 101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111,
       112, 113, 114, 115, 116, 117, 118, 119, 120, 121, 122, 123, 124, 125, 126, 127, 128, 129, 130, 131, 132, 133,
       134, 135, 136, 137, 138, 139, 140, 141, 142, 143, 144, 145, 146, 147, 148, 149, 150, 151, 152, 153, 154, 155,
       156, 157, 158, 159, 160, 161, 162, 163, 164, 165, 166, 167, 168, 169, 170, 171, 172, 173, 174, 175, 176, 177,
       178, 179, 180, 181, 182, 183, 184, 185, 186, 187, 188, 189, 190, 191, 192, 193, 194, 195, 196, 197, 198, 199,
       200, 201, 202, 203, 204, 205, 206, 207, 208, 209, 210, 211, 212, 213, 214, 215, 216, 217, 218, 219, 220, 221,
       222, 223, 224, 225, 226, 227, 228, 229, 230, 231, 232, 233, 234, 235, 236, 237, 238, 239, 240, 241, 242, 243,
       244, 245, 246, 247, 248, 249, 250, 251, 252, 253, 254, 255, 256, 257, 258, 259, 260, 261, 262, 263, 264, 265,
       266, 267, 268, 269, 270, 271, 272, 273, 274, 275, 276, 277, 278, 279, 280, 281, 282, 283, 284, 285, 286, 287,
       288, 289, 290, 291, 292, 293, 294, 295, 296, 297, 298, 299, 300, 301, 302, 303, 304, 305, 306, 307, 308, 309,
       310, 311, 312, 313, 314, 315, 316, 317, 318, 319, 320, 321, 322, 323, 324, 325, 326, 327, 328, 329, 330, 331,
       332, 333, 334, 335, 336, 337, 338, 339, 340, 341, 342, 343, 344, 345, 346, 347, 348, 349, 350, 351, 352, 353,
       354, 355, 356, 357, 358, 359, 360, 361, 362, 363, 364, 365, 366, 367, 368, 369, 370, 371, 372, 373, 374, 375,
       376, 377, 378, 379, 380, 381, 382, 383, 384, 385, 386, 387, 388, 389, 390, 391, 392, 393, 394, 395, 396, 397,
       398, 399, 400, 401, 402, 403, 404, 405, 406, 407, 408, 409, 410, 411, 412, 413, 414, 415, 416, 417, 418, 419,
       420, 421, 422, 423, 424, 425, 426, 427, 428, 429, 430, 431, 432, 433, 434, 435, 436, 437, 438, 439, 440, 441,
       442, 443, 444, 445, 446, 447, 448, 449, 450, 451, 452, 453, 454, 455, 456, 457, 458, 459, 460, 461, 462, 463,
       464, 465, 466, 467, 468, 469, 470, 471, 472, 473, 474, 475, 476, 477, 478, 479, 480, 481, 482, 483, 484, 485,
       486, 487, 488, 489, 490, 491, 492, 493, 494, 495, 496, 497, 498, 499, 500, 501, 502, 503, 504, 505, 506, 507,
       508, 509, 510, 511, 512, 513, 514, 515, 516, 517, 518, 519, 520, 521, 522, 523, 524, 525, 526, 527, 528, 529,
       530, 531, 532, 533, 534, 535, 536, 537, 538, 539, 540, 541, 542, 543, 544, 545, 546, 547, 548, 549, 550, 551,
       552, 553, 554, 555, 556, 557, 558, 559, 560, 561, 562, 563, 564, 565, 566, 567, 568, 569, 570, 571, 572, 573,
       574, 575, 576, 577, 578, 579, 580, 581, 582, 583, 584, 585, 586, 587, 588, 589, 590, 591, 592, 593, 594, 595,
       596, 597, 598, 599, 600, 601, 602, 603, 604, 605, 606, 607, 608, 609, 610, 611, 612, 613, 614, 615, 616, 617,
       618, 619, 620, 621, 622, 623, 624, 625, 626, 627, 628, 629, 630, 631, 632, 633, 634, 635, 636, 637, 638, 639,
       640, 641, 642, 643, 644, 645, 646, 647, 648, 649, 650, 651, 652, 653, 654, 655, 656, 657, 658, 659, 660, 661,
       662, 663, 664, 665, 666, 667, 668, 669, 670, 671, 672, 673, 674, 675, 676, 677, 678, 679, 680, 681, 682, 683,
       684, 685, 686, 687, 688, 689, 690, 691, 692, 693, 694, 695, 696, 697, 698, 699, 700, 701, 702, 703, 704, 705,
       706, 707, 708, 709, 710, 711, 712, 713, 714, 715, 716, 717, 718, 719, 720, 721, 722, 723, 724, 725, 726, 727,
       728, 729, 730, 731, 732, 733, 734, 735, 736, 737, 738, 739, 740, 741, 742, 743, 744, 745, 746, 747, 748, 749,
       750, 751, 752, 753, 754, 755, 756, 757, 758, 759, 760, 761, 762, 763, 764, 765, 766, 767, 768, 769, 770, 771,
       772, 773, 774, 775, 776, 777, 778, 779, 780, 781, 782, 783, 784, 785, 786, 787, 788, 789, 790, 791, 792, 793,
       794, 795, 796, 797, 798, 799, 800, 801, 802, 803, 804, 805, 806, 807, 808, 809, 810, 811, 812, 813, 814, 815,
       816, 817, 818, 819, 820, 821, 822, 823, 824, 825, 826, 827, 828, 829, 830, 831, 832, 833, 834, 835, 836, 837,
       838, 839, 840, 841, 842, 843, 844, 845, 846, 847, 848, 849, 850, 851, 852, 853, 854, 855, 856, 857, 858, 859,
       860, 861, 862, 863, 864, 865, 866, 867, 868, 869, 870, 871, 872, 873, 874, 875, 876, 877, 878, 879, 880, 881,
       882, 883, 884, 885, 886, 887, 888, 889, 890, 891, 892, 893, 894, 895, 896, 897, 898, 899, 900, 901, 902, 903,
       904, 905, 906, 907, 908, 909, 910, 911, 912, 913, 914, 915, 916, 917, 918, 919, 920, 921, 922, 923, 924, 925,
       926, 927, 928, 929, 930, 931, 932, 933, 934, 935, 936, 937, 938, 939, 940, 941, 942, 943, 944, 945, 946, 947,
       948, 949, 950, 951, 952, 953, 954, 955, 956, 957, 958, 959, 960, 961, 962, 963, 964, 965, 966, 967, 968, 969,
       970, 971, 972, 973, 974, 975, 976, 977, 978, 979, 980, 981, 982, 983, 984, 985, 986, 987, 988, 989, 990, 991,
       992, 993, 994, 995, 996, 997, 998, 999, 1000, 1001, 1002, 1003, 1004, 1005, 1006, 1007, 1008, 1009, 1010, 1011,
       1012, 1013, 1014, 1015, 1016, 1017, 1018, 1019, 1020, 1021, 1022, 1023, 1024, 1025, 1026, 1027, 1028, 1029, 1030,
       1031, 1032, 1033, 1034, 1035, 1036, 1037, 1038, 1039, 1040, 1041, 1042, 1043, 1044, 1045, 1046, 1047, 1048, 1049,
       1050, 1051, 1052, 1053, 1054, 1055, 1056, 1057, 1058, 1059, 1060, 1061, 1062, 1063, 1064, 1065, 1066, 1067, 1068,
       1069, 1070, 1071, 1072, 1073, 1074, 1075, 1076, 1077, 1078, 1079, 1080, 1081, 1082, 1083, 1084, 1085, 1086, 1087,
       1088, 1089, 1090, 1091, 1092, 1093, 1094, 1095, 1096, 1097, 1098, 1099, 1100, 1101, 1102, 1103, 1104, 1105, 1106,
       1107, 1108, 1109, 1110, 1111, 1112, 1113, 1114, 1115, 1116, 1117, 1118, 1119, 1120, 1121, 1122, 1123, 1124, 1125,
       1126, 1127, 1128, 1129, 1130, 1131, 1132, 1133, 1134, 1135, 1136, 1137, 1138, 1139, 1140, 1141, 1142, 1143, 1144,
       1145, 1146, 1147, 1148, 1149, 1150, 1151, 1152, 1153, 1154, 1155, 1156, 1157, 1158, 1159, 1160, 1161, 1162, 1163,
       1164, 1165, 1166, 1167, 1168, 1169, 1170, 1171, 1172, 1173, 1174, 1175, 1176, 1177, 1178, 1179, 1180, 1181, 1182,
       1183, 1184, 1185, 1186, 1187, 1188, 1189, 1190, 1191, 1192, 1193, 1194, 1195, 1196, 1197, 1198, 1199, 1200, 1201,
       1202, 1203, 1204, 1205, 1206, 1207, 1208, 1209, 1210, 1211, 1212, 1213, 1214, 1215, 1216, 1217, 1218, 1219, 1220,
       1221, 1222, 1223, 1224, 1225, 1226, 1227, 1228, 1229, 1230, 1231, 1232, 1233, 1234, 1235, 1236, 1237, 1238, 1239,
       1240, 1241, 1242, 1243, 1244, 1245, 1246, 1247, 1248, 1249, 1250, 1251, 1252, 1253, 1254, 1255, 1256, 1257, 1258,
       1259, 1260, 1261, 1262, 1263, 1264, 1265, 1266, 1267, 1268, 1269, 1270, 1271, 1272, 1273, 1274, 1275, 1276, 1277,
       1278, 1279, 1280, 1281, 1282, 1283, 1284, 1285, 1286, 1287, 1288, 1289, 1290, 1291, 1292, 1293, 1294, 1295, 1296,
       1297, 1298, 1299, 1300, 1301, 1302, 1303, 1304, 1305, 1306, 1307, 1308, 1309, 1310, 1311, 1312, 1313, 1314, 1315,
       1316, 1317, 1318, 1319, 1320, 1321, 1322, 1323, 1324, 1325, 1326, 1327, 1328, 1329, 1330, 1331, 1332, 1333, 1334,
       1335, 1336, 1337, 1338, 1339, 1340, 1341, 1342, 1343, 1344, 1345, 1346, 1347, 1348, 1349, 1350, 1351, 1352, 1353,
       1354, 1355, 1356, 1357, 1358, 1359, 1360, 1361, 1362, 1363, 1364, 1365, 1366, 1367, 1368, 1369, 1370, 1371, 1372,
       1373, 1374, 1375, 1376, 1377, 1378, 1379, 1380, 1381, 1382, 1383, 1384, 1385, 1386, 1387, 1388, 1389, 1390, 1391,
       1392, 1393, 1394, 1395, 1396, 1397, 1398, 1399, 1400, 1401, 1402, 1403, 1404, 1405, 1406, 1407, 1408, 1409, 1410,
       1411, 1412, 1413, 1414, 1415, 1416, 1417, 1418, 1419, 1420, 1421, 1422, 1423, 1424, 1425, 1426, 1427, 1428, 1429,
       1430, 1431, 1432, 1433, 1434, 1435, 1436, 1437, 1438, 1439, 1440, 1441, 1442, 1443, 1444, 1445, 1446, 1447, 1448,
       1449, 1450, 1451, 1452, 1453, 1454, 1455, 1456, 1457, 1458, 1459, 1460, 1461, 1462, 1463, 1464, 1465, 1466, 1467,
       1468, 1469, 1470, 1471, 1472, 1473, 1474, 1475, 1476, 1477, 1478, 1479, 1480, 1481, 1482, 1483, 1484, 1485, 1486,
       1487, 1488, 1489, 1490, 1491, 1492, 1493, 1494, 1495, 1496, 1497, 1498, 1499, 1500, 1501, 1502, 1503, 1504, 1505,
       1506, 1507, 1508, 1509, 1510, 1511, 1512, 1513, 1514, 1515, 1516, 1517, 1518, 1519, 1520, 1521, 1522, 1523, 1524,
       1525, 1526, 1527, 1528, 1529, 1530, 1531, 1532, 1533, 1534, 1535, 1536, 1537, 1538, 1539, 1540, 1541, 1542, 1543,
       1544, 1545, 1546, 1547, 1548, 1549, 1550, 1551, 1552, 1553, 1554, 1555, 1556, 1557, 1558, 1559, 1560, 1561, 1562,
       1563, 1564, 1565, 1566, 1567, 1568, 1569, 1570, 1571, 1572, 1573, 1574, 1575, 1576, 1577, 1578, 1579, 1580, 1581,
       1582, 1583, 1584, 1585, 1586, 1587, 1588, 1589, 1590, 1591, 1592, 1593, 1594, 1595, 1596, 1597, 1598, 1599, 1600,
       1601, 1602, 1603, 1604, 1605, 1606, 1607, 1608, 1609, 1610, 1611, 1612, 1613, 1614, 1615, 1616, 1617, 1618, 1619,
       1620, 1621, 1622, 1623, 1624, 1625, 1626, 1627, 1628, 1629, 1630, 1631, 1632, 1633, 1634, 1635, 1636, 1637, 1638,
       1639, 1640, 1641, 1642, 1643, 1644, 1645, 1646, 1647, 1648, 1649, 1650, 1651, 1652, 1653, 1654, 1655, 1656, 1657,
       1658, 1659, 1660, 1661, 1662, 1663, 1664, 1665, 1666, 1667, 1668, 1669, 1670, 1671, 1672, 1673, 1674, 1675, 1676,
       1677, 1678, 1679, 1680, 1681, 1682, 1683, 1684, 1685, 1686, 1687, 1688, 1689, 1690, 1691, 1692, 1693, 1694, 1695,
       1696, 1697, 1698, 1699, 1700, 1701, 1702, 1703, 1704, 1705, 1706, 1707, 1708, 1709, 1710, 1711, 1712, 1713, 1714,
       1715, 1716, 1717, 1718, 1719, 1720, 1721, 1722, 1723, 1724, 1725, 1726, 1727, 1728, 1729, 1730, 1731, 1732, 1733,
       1734, 1735, 1736, 1737, 1738, 1739, 1740, 1741, 1742, 1743, 1744, 1745, 1746, 1747, 1748, 1749, 1750, 1751, 1752,
       1753, 1754, 1755, 1756, 1757, 1758, 1759, 1760, 1761, 1762, 1763, 1764, 1765, 1766, 1767, 1768, 1769, 1770, 1771,
       1772, 1773, 1774, 1775, 1776, 1777, 1778, 1779, 1780, 1781, 1782, 1783, 1784, 1785, 1786, 1787, 1788, 1789, 1790,
       1791, 1792, 1793, 1794, 1795, 1796, 1797, 1798, 1799, 1800, 1801, 1802, 1803, 1804, 1805, 1806, 1807, 1808, 1809,
       1810, 1811, 1812, 1813, 1814, 1815, 1816, 1817, 1818, 1819, 1820, 1821, 1822, 1823, 1824, 1825, 1826, 1827, 1828,
       1829, 1830, 1831, 1832, 1833, 1834, 1835, 1836, 1837, 1838, 1839, 1840, 1841, 1842, 1843, 1844, 1845, 1846, 1847,
       1848, 1849, 1850, 1851, 1852, 1853, 1854, 1855, 1856, 1857, 1858, 1859, 1860, 1861, 1862, 1863, 1864, 1865, 1866,
       1867, 1868, 1869, 1870, 1871, 1872, 1873, 1874, 1875, 1876, 1877, 1878, 1879, 1880, 1881, 1882, 1883, 1884, 1885,
       1886, 1887, 1888, 1889, 1890, 1891, 1892, 1893, 1894, 1895, 1896, 1897, 1898, 1899, 1900, 1901, 1902, 1903, 1904,
       1905, 1906, 1907, 1908, 1909, 1910, 1911, 1912, 1913, 1914, 1915, 1916, 1917, 1918, 1919, 1920, 1921, 1922, 1923,
       1924, 1925, 1926, 1927, 1928, 1929, 1930, 1931, 1932, 1933, 1934, 1935, 1936, 1937, 1938, 1939, 1940, 1941, 1942,
       1943, 1944, 1945, 1946, 1947, 1948, 1949, 1950, 1951, 1952, 1953, 1954, 1955, 1956, 1957, 1958, 1959, 1960, 1961,
       1962, 1963, 1964, 1965, 1966, 1967, 1968, 1969, 1970, 1971, 1972, 1973, 1974, 1975, 1976, 1977, 1978, 1979, 1980,
       1981, 1982, 1983, 1984, 1985, 1986, 1987, 1988, 1989, 1990, 1991, 1992, 1993, 1994, 1995, 1996, 1997, 1998, 1999,
       2000, 2001, 2002, 2003, 2004, 2005, 2006, 2007, 2008, 2009, 2010, 2011, 2012, 2013, 2014, 2015, 2016, 2017, 2018,
       2019, 2020, 2021, 2022, 2023, 2024, 2025, 2026, 2027, 2028, 2029, 2030, 2031, 2032, 2033, 2034, 2035, 2036, 2037,
       2038, 2039, 2040, 2041, 2042, 2043, 2044, 2045, 2046, 2047, 2048, 2049, 2050, 2051, 2052, 2053, 2054, 2055, 2056,
       2057, 2058, 2059, 2060, 2061, 2062, 2063, 2064, 2065, 2066, 2067, 2068, 2069, 2070, 2071, 2072, 2073, 2074, 2075,
       2076, 2077, 2078, 2079, 2080, 2081, 2082, 2083, 2084, 2085, 2086, 2087, 2088, 2089, 2090, 2091, 2092, 2093, 2094,
       2095, 2096, 2097, 2098, 2099, 2100, 2101, 2102, 2103, 2104, 2105, 2106, 2107, 2108, 2109, 2110, 2111, 2112, 2113,
       2114, 2115, 2116, 2117, 2118, 2119, 2120, 2121, 2122, 2123, 2124, 2125, 2126, 2127, 2128, 2129, 2130, 2131, 2132,
       2133, 2134, 2135, 2136, 2137, 2138, 2139, 2140, 2141, 2142, 2143, 2144, 2145, 2146, 2147, 2148, 2149, 2150, 2151,
       2152, 2153, 2154, 2155, 2156, 2157, 2158, 2159, 2160, 2161, 2162, 2163, 2164, 2165, 2166, 2167, 2168, 2169, 2170,
       2171, 2172, 2173, 2174, 2175, 2176, 2177, 2178, 2179, 2180, 2181, 2182, 2183, 2184, 2185, 2186, 2187, 2188, 2189,
       2190, 2191, 2192, 2193, 2194, 2195, 2196, 2197, 2198, 2199, 2200, 2201, 2202, 2203, 2204, 2205, 2206, 2207, 2208,
       2209, 2210, 2211, 2212, 2213, 2214, 2215, 2216, 2217, 2218, 2219, 2220, 2221, 2222, 2223, 2224, 2225, 2226, 2227,
       2228, 2229, 2230, 2231, 2232, 2233, 2234, 2235, 2236, 2237, 2238, 2239, 2240, 2241, 2242, 2243, 2244, 2245, 2246,
       2247, 2248, 2249, 2250, 2251, 2252, 2253, 2254, 2255, 2256, 2257, 2258, 2259, 2260, 2261, 2262, 2263, 2264, 2265,
       2266, 2267, 2268, 2269, 2270, 2271, 2272, 2273, 2274, 2275, 2276, 2277, 2278, 2279, 2280, 2281, 2282, 2283, 2284,
       2285, 2286, 2287, 2288, 2289, 2290, 2291, 2292, 2293, 2294, 2295, 2296, 2297, 2298, 2299, 2300, 2301, 2302, 2303,
       2304, 2305, 2306, 2307, 2308, 2309, 2310, 2311, 2312, 2313, 2314, 2315, 2316, 2317, 2318, 2319, 2320, 2321, 2322,
       2323, 2324, 2325, 2326, 2327, 2328, 2329, 2330, 2331, 2332, 2333, 2334, 2335, 2336, 2337, 2338, 2339, 2340, 2341,
       2342, 2343, 2344, 2345, 2346, 2347, 2348, 2349, 2350, 2351, 2352, 2353, 2354, 2355, 2356, 2357, 2358, 2359, 2360,
       2361, 2362, 2363, 2364, 2365, 2366, 2367, 2368, 2369, 2370, 2371, 2372, 2373, 2374, 2375, 2376, 2377, 2378, 2379,
       2380, 2381, 2382, 2383, 2384, 2385, 2386, 2387, 2388, 2389, 2390, 2391, 2392, 2393, 2394, 2395, 2396, 2397, 2398,
       2399, 2400, 2401, 2402, 2403, 2404, 2405, 2406, 2407, 2408, 2409, 2410, 2411, 2412, 2413, 2414, 2415, 2416, 2417,
       2418, 2419, 2420, 2421, 2422, 2423, 2424, 2425, 2426, 2427, 2428, 2429, 2430, 2431, 2432, 2433, 2434, 2435, 2436,
       2437, 2438, 2439, 2440, 2441, 2442, 2443, 2444, 2445, 2446, 2447, 2448, 2449, 2450, 2451, 2452, 2453, 2454, 2455,
       2456, 2457, 2458, 2459, 2460, 2461, 2462, 2463, 2464, 2465, 2466, 2467, 2468, 2469, 2470, 2471, 2472, 2473, 2474,
       2475, 2476, 2477, 2478, 2479, 2480, 2481, 2482, 2483, 2484, 2485, 2486, 2487, 2488, 2489, 2490, 2491, 2492, 2493,
       2494, 2495, 2496, 2497, 2498, 2499, 2500, 2501, 2502, 2503, 2504, 2505, 2506, 2507, 2508, 2509, 2510, 2511, 2512,
       2513, 2514, 2515, 2516, 2517, 2518, 2519, 2520, 2521, 2522, 2523, 2524, 2525, 2526, 2527, 2528, 2529, 2530, 2531,
       2532, 2533, 2534, 2535, 2536, 2537, 2538, 2539, 2540, 2541, 2542, 2543, 2544, 2545, 2546, 2547, 2548, 2549, 2550,
       2551, 2552, 2553, 2554, 2555, 2556, 2557, 2558, 2559, 2560, 2561, 2562, 2563, 2564, 2565, 2566, 2567, 2568, 2569,
       2570, 2571, 2572, 2573, 2574, 2575, 2576, 2577, 2578, 2579, 2580, 2581, 2582, 2583, 2584, 2585, 2586, 2587, 2588,
       2589, 2590, 2591, 2592, 2593, 2594, 2595, 2596, 2597, 2598, 2599, 2600, 2601, 2602, 2603, 2604, 2605, 2606, 2607,
       2608, 2609, 2610, 2611, 2612, 2613, 2614, 2615, 2616, 2617, 2618, 2619, 2620, 2621, 2622, 2623, 2624, 2625, 2626,
       2627, 2628, 2629, 2630, 2631, 2632, 2633, 2634, 2635, 2636, 2637, 2638, 2639, 2640, 2641, 2642, 2643, 2644, 2645,
       2646, 2647, 2648, 2649, 2650, 2651, 2652, 2653, 2654, 2655, 2656, 2657, 2658, 2659, 2660, 2661, 2662, 2663, 2664,
       2665, 2666, 2667, 2668, 2669, 2670, 2671, 2672, 2673, 2674, 2675, 2676, 2677, 2678, 2679, 2680, 2681, 2682, 2683,
       2684, 2685, 2686, 2687, 2688, 2689, 2690, 2691, 2692, 2693, 2694, 2695, 2696, 2697, 2698, 2699, 2700, 2701, 2702,
       2703, 2704, 2705, 2706, 2707, 2708, 2709, 2710, 2711, 2712, 2713, 2714, 2715, 2716, 2717, 2718, 2719, 2720, 2721,
       2722, 2723, 2724, 2725, 2726, 2727, 2728, 2729, 2730, 2731, 2732, 2733, 2734, 2735, 2736, 2737, 2738, 2739, 2740,
       2741, 2742, 2743, 2744, 2745, 2746, 2747, 2748, 2749, 2750, 2751, 2752, 2753, 2754, 2755, 2756, 2757, 2758, 2759,
       2760, 2761, 2762, 2763, 2764, 2765, 2766, 2767, 2768, 2769, 2770, 2771, 2772, 2773, 2774, 2775, 2776, 2777, 2778,
       2779, 2780, 2781, 2782, 2783, 2784, 2785, 2786, 2787, 2788, 2789, 2790, 2791, 2792, 2793, 2794, 2795, 2796, 2797,
       2798, 2799, 2800, 2801, 2802, 2803, 2804, 2805, 2806, 2807, 2808, 2809, 2810, 2811, 2812, 2813, 2814, 2815, 2816,
       2817, 2818, 2819, 2820, 2821, 2822, 2823, 2824, 2825, 2826, 2827, 2828, 2829, 2830, 2831, 2832, 2833, 2834, 2835,
       2836, 2837, 2838, 2839, 2840, 2841, 2842, 2843, 2844, 2845, 2846, 2847, 2848, 2849, 2850, 2851, 2852, 2853, 2854,
       2855, 2856, 2857, 2858, 2859, 2860, 2861, 2862, 2863, 2864, 2865, 2866, 2867, 2868, 2869, 2870, 2871, 2872, 2873,
       2874, 2875, 2876, 2877, 2878, 2879, 2880, 2881, 2882, 2883, 2884, 2885, 2886, 2887, 2888, 2889, 2890, 2891, 2892,
       2893, 2894, 2895, 2896, 2897, 2898, 2899, 2900, 2901, 2902, 2903, 2904, 2905, 2906, 2907, 2908, 2909, 2910, 2911,
       2912, 2913, 2914, 2915, 2916, 2917, 2918, 2919, 2920, 2921, 2922, 2923, 2924, 2925, 2926, 2927, 2928, 2929, 2930,
       2931, 2932, 2933, 2934, 2935, 2936, 2937, 2938, 2939, 2940, 2941, 2942, 2943, 2944, 2945, 2946, 2947, 2948, 2949,
       2950, 2951, 2952, 2953, 2954, 2955, 2956, 2957, 2958, 2959, 2960, 2961, 2962, 2963, 2964, 2965, 2966, 2967, 2968,
       2969, 2970, 2971, 2972, 2973, 2974, 2975, 2976, 2977, 2978, 2979, 2980, 2981, 2982, 2983, 2984, 2985, 2986, 2987,
       2988, 2989, 2990, 2991, 2992, 2993, 2994, 2995, 2996, 2997, 2998, 2999, 3000, 3001, 3002, 3003, 3004, 3005, 3006,
       3007, 3008, 3009, 3010, 3011, 3012, 3013, 3014, 3015, 3016, 3017, 3018, 3019, 3020, 3021, 3022, 3023, 3024, 3025,
       3026, 3027, 3028, 3029, 3030, 3031, 3032, 3033, 3034, 3035, 3036, 3037, 3038, 3039, 3040, 3041, 3042, 3043, 3044,
       3045, 3046, 3047, 3048, 3049, 3050, 3051, 3052, 3053, 3054, 3055, 3056, 3057, 3058, 3059, 3060, 3061, 3062, 3063,
       3064, 3065, 3066, 3067, 3068, 3069, 3070, 3071, 3072, 3073, 3074, 3075, 3076, 3077, 3078, 3079, 3080, 3081, 3082,
       3083, 3084, 3085, 3086, 3087, 3088, 3089, 3090, 3091, 3092, 3093, 3094, 3095, 3096, 3097, 3098, 3099, 3100, 3101,
       3102, 3103, 3104, 3105, 3106, 3107, 3108, 3109, 3110, 3111, 3112, 3113, 3114, 3115, 3116, 3117, 3118, 3119, 3120,
       3121, 3122, 3123, 3124, 3125, 3126, 3127, 3128, 3129, 3130, 3131, 3132, 3133, 3134, 3135, 3136, 3137, 3138, 3139,
       3140, 3141, 3142, 3143, 3144, 3145, 3146, 3147, 3148, 3149, 3150, 3151, 3152, 3153, 3154, 3155, 3156, 3157, 3158,
       3159, 3160, 3161, 3162, 3163, 3164, 3165, 3166, 3167, 3168, 3169, 3170, 3171, 3172, 3173, 3174, 3175, 3176, 3177,
       3178, 3179, 3180, 3181, 3182, 3183, 3184, 3185, 3186, 3187, 3188, 3189, 3190, 3191, 3192, 3193, 3194, 3195, 3196,
       3197, 3198, 3199, 3200, 3201, 3202, 3203, 3204, 3205, 3206, 3207, 3208, 3209, 3210, 3211, 3212, 3213, 3214, 3215,
       3216, 3217, 3218, 3219, 3220, 3221, 3222, 3223, 3224, 3225, 3226, 3227, 3228, 3229, 3230, 3231, 3232, 3233, 3234,
       3235, 3236, 3237, 3238, 3239, 3240, 3241, 3242, 3243, 3244, 3245, 3246, 3247, 3248, 3249, 3250, 3251, 3252, 3253,
       3254, 3255, 3256, 3257, 3258, 3259, 3260, 3261, 3262, 3263, 3264, 3265, 3266, 3267, 3268, 3269, 3270, 3271, 3272,
       3273, 3274, 3275, 3276, 3277, 3278, 3279, 3280, 3281, 3282, 3283, 3284, 3285, 3286, 3287, 3288, 3289, 3290, 3291,
       3292, 3293, 3294, 3295, 3296, 3297, 3298, 3299, 3300, 3301, 3302, 3303, 3304, 3305, 3306, 3307, 3308, 3309, 3310,
       3311, 3312, 3313, 3314, 3315, 3316, 3317, 3318, 3319, 3320, 3321, 3322, 3323, 3324, 3325, 3326, 3327, 3328, 3329,
       3330, 3331, 3332, 3333, 3334, 3335, 3336, 3337, 3338, 3339, 3340, 3341, 3342, 3343, 3344, 3345, 3346, 3347, 3348,
       3349, 3350, 3351, 3352, 3353, 3354, 3355, 3356, 3357, 3358, 3359, 3360, 3361, 3362, 3363, 3364, 3365, 3366, 3367,
       3368, 3369, 3370, 3371, 3372, 3373, 3374, 3375, 3376, 3377, 3378, 3379, 3380, 3381, 3382, 3383, 3384, 3385, 3386,
       3387, 3388, 3389, 3390, 3391, 3392, 3393, 3394, 3395, 3396, 3397, 3398, 3399, 3400, 3401, 3402, 3403, 3404, 3405,
       3406, 3407, 3408, 3409, 3410, 3411, 3412, 3413, 3414, 3415, 3416, 3417, 3418, 3419, 3420, 3421, 3422, 3423, 3424,
       3425, 3426, 3427, 3428, 3429, 3430, 3431, 3432, 3433, 3434, 3435, 3436, 3437, 3438, 3439, 3440, 3441, 3442, 3443,
       3444, 3445, 3446, 3447, 3448, 3449, 3450, 3451, 3452, 3453, 3454, 3455, 3456, 3457, 3458, 3459, 3460, 3461, 3462,
       3463, 3464, 3465, 3466, 3467, 3468, 3469, 3470, 3471, 3472, 3473, 3474, 3475, 3476, 3477, 3478, 3479, 3480, 3481,
       3482, 3483, 3484, 3485, 3486, 3487, 3488, 3489, 3490, 3491, 3492, 3493, 3494, 3495, 3496, 3497, 3498, 3499, 3500,
       3501, 3502, 3503, 3504, 3505, 3506, 3507, 3508, 3509, 3510, 3511, 3512, 3513, 3514, 3515, 3516, 3517, 3518, 3519,
       3520, 3521, 3522, 3523, 3524, 3525, 3526, 3527, 3528, 3529, 3530, 3531, 3532, 3533, 3534, 3535, 3536, 3537, 3538,
       3539, 3540, 3541, 3542, 3543, 3544, 3545, 3546, 3547, 3548, 3549, 3550, 3551, 3552, 3553, 3554, 3555, 3556, 3557,
       3558, 3559, 3560, 3561, 3562, 3563, 3564, 3565, 3566, 3567, 3568, 3569, 3570, 3571, 3572, 3573, 3574, 3575, 3576,
       3577, 3578, 3579, 3580, 3581, 3582, 3583, 3584, 3585, 3586, 3587, 3588, 3589, 3590, 3591, 3592, 3593, 3594, 3595,
       3596, 3597, 3598, 3599, 3600, 3601, 3602, 3603, 3604, 3605, 3606, 3607, 3608, 3609, 3610, 3611, 3612, 3613, 3614,
       3615, 3616, 3617, 3618, 3619, 3620, 3621, 3622, 3623, 3624, 3625, 3626, 3627, 3628, 3629, 3630, 3631, 3632, 3633,
       3634, 3635, 3636, 3637, 3638, 3639, 3640, 3641, 3642, 3643, 3644, 3645, 3646, 3647, 3648, 3649, 3650, 3651, 3652,
       3653, 3654, 3655, 3656, 3657, 3658, 3659, 3660, 3661, 3662, 3663, 3664, 3665, 3666, 3667, 3668, 3669, 3670, 3671,
       3672, 3673, 3674, 3675, 3676, 3677, 3678, 3679, 3680, 3681, 3682, 3683, 3684, 3685, 3686, 3687, 3688, 3689, 3690,
       3691, 3692, 3693, 3694, 3695, 3696, 3697, 3698, 3699, 3700, 3701, 3702, 3703, 3704, 3705, 3706, 3707, 3708, 3709,
       3710, 3711, 3712, 3713, 3714, 3715, 3716, 3717, 3718, 3719, 3720, 3721, 3722, 3723, 3724, 3725, 3726, 3727, 3728,
       3729, 3730, 3731, 3732, 3733, 3734, 3735, 3736, 3737, 3738, 3739, 3740, 3741, 3742, 3743, 3744, 3745, 3746, 3747,
       3748, 3749, 3750, 3751, 3752, 3753, 3754, 3755, 3756, 3757, 3758, 3759, 3760, 3761, 3762, 3763, 3764, 3765, 3766,
       3767, 3768, 3769, 3770, 3771, 3772, 3773, 3774, 3775, 3776, 3777, 3778, 3779, 3780, 3781, 3782, 3783, 3784, 3785,
       3786, 3787, 3788, 3789, 3790, 3791, 3792, 3793, 3794, 3795, 3796, 3797, 3798, 3799, 3800, 3801, 3802, 3803, 3804,
       3805, 3806, 3807, 3808, 3809, 3810, 3811, 3812, 3813, 3814, 3815, 3816, 3817, 3818, 3819, 3820, 3821, 3822, 3823,
       3824, 3825, 3826, 3827, 3828, 3829, 3830, 3831, 3832, 3833, 3834, 3835, 3836, 3837, 3838, 3839, 3840, 3841, 3842,
       3843, 3844, 3845, 3846, 3847, 3848, 3849, 3850, 3851, 3852, 3853, 3854, 3855, 3856, 3857, 3858, 3859, 3860, 3861,
       3862, 3863, 3864, 3865, 3866, 3867, 3868, 3869, 3870, 3871, 3872, 3873, 3874, 3875, 3876, 3877, 3878, 3879, 3880,
       3881, 3882, 3883, 3884, 3885, 3886, 3887, 3888, 3889, 3890, 3891, 3892, 3893, 3894, 3895, 3896, 3897, 3898, 3899,
       3900, 3901, 3902, 3903, 3904, 3905, 3906, 3907, 3908, 3909, 3910, 3911, 3912, 3913, 3914, 3915, 3916, 3917, 3918,
       3919, 3920, 3921, 3922, 3923, 3924, 3925, 3926, 3927, 3928, 3929, 3930, 3931, 3932, 3933, 3934, 3935, 3936, 3937,
       3938, 3939, 3940, 3941, 3942, 3943, 3944, 3945, 3946, 3947, 3948, 3949, 3950, 3951, 3952, 3953, 3954, 3955, 3956,
       3957, 3958, 3959, 3960, 3961, 3962, 3963, 3964, 3965, 3966, 3967, 3968, 3969, 3970, 3971, 3972, 3973, 3974, 3975,
       3976, 3977, 3978, 3979, 3980, 3981, 3982, 3983, 3984, 3985, 3986, 3987, 3988, 3989, 3990, 3991, 3992, 3993, 3994,
       3995, 3996, 3997, 3998, 3999, 4000, 4001, 4002, 4003, 4004, 4005, 4006, 4007, 4008, 4009, 4010, 4011, 4012, 4013,
       4014, 4015, 4016, 4017, 4018, 4019, 4020, 4021, 4022, 4023, 4024, 4025, 4026, 4027, 4028, 4029, 4030, 4031, 4032,
       4033, 4034, 4035, 4036, 4037, 4038, 4039, 4040, 4041, 4042, 4043, 4044, 4045, 4046, 4047, 4048, 4049, 4050, 4051,
       4052, 4053, 4054, 4055, 4056, 4057, 4058, 4059, 4060, 4061, 4062, 4063, 4064, 4065, 4066, 4067, 4068, 4069, 4070,
       4071, 4072, 4073, 4074, 4075, 4076, 4077, 4078, 4079, 4080, 4081, 4082, 4083, 4084, 4085, 4086, 4087, 4088, 4089,
       4090, 4091, 4092, 4093, 4094, 4095, 4096, 4097, 4098, 4099, 4100, 4101, 4102, 4103, 4104, 4105, 4106, 4107, 4108,
       4109, 4110, 4111, 4112, 4113, 4114, 4115, 4116, 4117, 4118, 4119, 4120, 4121, 4122, 4123, 4124, 4125, 4126, 4127,
       4128, 4129, 4130, 4131, 4132, 4133, 4134, 4135, 4136, 4137, 4138, 4139, 4140, 4141, 4142, 4143, 4144, 4145, 4146,
       4147, 4148, 4149, 4150, 4151, 4152, 4153, 4154, 4155, 4156, 4157, 4158, 4159, 4160, 4161, 4162, 4163, 4164, 4165,
       4166, 4167, 4168, 4169, 4170, 4171, 4172, 4173, 4174, 4175, 4176, 4177, 4178, 4179, 4180, 4181, 4182, 4183, 4184,
       4185, 4186, 4187, 4188, 4189, 4190, 4191, 4192, 4193, 4194, 4195, 4196, 4197, 4198, 4199, 4200, 4201, 4202, 4203,
       4204, 4205, 4206, 4207, 4208, 4209, 4210, 4211, 4212, 4213, 4214, 4215, 4216, 4217, 4218, 4219, 4220, 4221, 4222,
       4223, 4224, 4225, 4226, 4227, 4228, 4229, 4230, 4231, 4232, 4233, 4234, 4235, 4236, 4237, 4238, 4239, 4240, 4241,
       4242, 4243, 4244, 4245, 4246, 4247, 4248, 4249, 4250, 4251, 4252, 4253, 4254, 4255, 4256, 4257, 4258, 4259, 4260,
       4261, 4262, 4263, 4264, 4265, 4266, 4267, 4268, 4269, 4270, 4271, 4272, 4273, 4274, 4275, 4276, 4277, 4278, 4279,
       4280, 4281, 4282, 4283, 4284, 4285, 4286, 4287, 4288, 4289, 4290, 4291, 4292, 4293, 4294, 4295, 4296, 4297, 4298,
       4299, 4300, 4301, 4302, 4303, 4304, 4305, 4306, 4307, 4308, 4309, 4310, 4311, 4312, 4313, 4314, 4315, 4316, 4317,
       4318, 4319, 4320, 4321, 4322, 4323, 4324, 4325, 4326, 4327, 4328, 4329, 4330, 4331, 4332, 4333, 4334, 4335, 4336,
       4337, 4338, 4339, 4340, 4341, 4342, 4343, 4344, 4345, 4346, 4347, 4348, 4349, 4350, 4351, 4352, 4353, 4354, 4355,
       4356, 4357, 4358, 4359, 4360, 4361, 4362, 4363, 4364, 4365, 4366, 4367, 4368, 4369, 4370, 4371, 4372, 4373, 4374,
       4375, 4376, 4377, 4378, 4379, 4380, 4381, 4382, 4383, 4384, 4385, 4386, 4387, 4388, 4389, 4390, 4391, 4392, 4393,
       4394, 4395, 4396, 4397, 4398, 4399, 4400, 4401, 4402, 4403, 4404, 4405, 4406, 4407, 4408, 4409, 4410, 4411, 4412,
       4413, 4414, 4415, 4416, 4417, 4418, 4419, 4420, 4421, 4422, 4423, 4424, 4425, 4426, 4427, 4428, 4429, 4430, 4431,
       4432, 4433, 4434, 4435, 4436, 4437, 4438, 4439, 4440, 4441, 4442, 4443, 4444, 4445, 4446, 4447, 4448, 4449, 4450,
       4451, 4452, 4453, 4454, 4455, 4456, 4457, 4458, 4459, 4460, 4461, 4462, 4463, 4464, 4465, 4466, 4467, 4468, 4469,
       4470, 4471, 4472, 4473, 4474, 4475, 4476, 4477, 4478, 4479, 4480, 4481, 4482, 4483, 4484, 4485, 4486, 4487, 4488,
       4489, 4490, 4491, 4492, 4493, 4494, 4495, 4496, 4497, 4498, 4499, 4500, 4501, 4502, 4503, 4504, 4505, 4506, 4507,
       4508, 4509, 4510, 4511, 4512, 4513, 4514, 4515, 4516, 4517, 4518, 4519, 4520, 4521, 4522, 4523, 4524, 4525, 4526,
       4527, 4528, 4529, 4530, 4531, 4532, 4533, 4534, 4535, 4536, 4537, 4538, 4539, 4540, 4541, 4542, 4543, 4544, 4545,
       4546, 4547, 4548, 4549, 4550, 4551, 4552, 4553, 4554, 4555, 4556, 4557, 4558, 4559, 4560, 4561, 4562, 4563, 4564,
       4565, 4566, 4567, 4568, 4569, 4570, 4571, 4572, 4573, 4574, 4575, 4576, 4577, 4578, 4579, 4580, 4581, 4582, 4583,
       4584, 4585, 4586, 4587, 4588, 4589, 4590, 4591, 4592, 4593, 4594, 4595, 4596, 4597, 4598, 4599, 4600, 4601, 4602,
       4603, 4604, 4605, 4606, 4607, 4608, 4609, 4610, 4611, 4612, 4613, 4614, 4615, 4616, 4617, 4618, 4619, 4620, 4621,
       4622, 4623, 4624, 4625, 4626, 4627, 4628, 4629, 4630, 4631, 4632, 4633, 4634, 4635, 4636, 4637, 4638, 4639, 4640,
       4641, 4642, 4643, 4644, 4645, 4646, 4647, 4648, 4649, 4650, 4651, 4652, 4653, 4654, 4655, 4656, 4657, 4658, 4659,
       4660, 4661, 4662, 4663, 4664, 4665, 4666, 4667, 4668, 4669, 4670, 4671, 4672, 4673, 4674, 4675, 4676, 4677, 4678,
       4679, 4680, 4681, 4682, 4683, 4684, 4685, 4686, 4687, 4688, 4689, 4690, 4691, 4692, 4693, 4694, 4695, 4696, 4697,
       4698, 4699, 4700, 4701, 4702, 4703, 4704, 4705, 4706, 4707, 4708, 4709, 4710, 4711, 4712, 4713, 4714, 4715, 4716,
       4717, 4718, 4719, 4720, 4721, 4722, 4723, 4724, 4725, 4726, 4727, 4728, 4729, 4730, 4731, 4732, 4733, 4734, 4735,
       4736, 4737, 4738, 4739, 4740, 4741, 4742, 4743, 4744, 4745, 4746, 4747, 4748, 4749, 4750, 4751, 4752, 4753, 4754,
       4755, 4756, 4757, 4758, 4759, 4760, 4761, 4762, 4763, 4764, 4765, 4766, 4767, 4768, 4769, 4770, 4771, 4772, 4773,
       4774, 4775, 4776, 4777, 4778, 4779, 4780, 4781, 4782, 4783, 4784, 4785, 4786, 4787, 4788, 4789, 4790, 4791, 4792,
       4793, 4794, 4795, 4796, 4797, 4798, 4799, 4800, 4801, 4802, 4803, 4804, 4805, 4806, 4807, 4808, 4809, 4810, 4811,
       4812, 4813, 4814, 4815, 4816, 4817, 4818, 4819, 4820, 4821, 4822, 4823, 4824, 4825, 4826, 4827, 4828, 4829, 4830,
       4831, 4832, 4833, 4834, 4835, 4836, 4837, 4838, 4839, 4840, 4841, 4842, 4843, 4844, 4845, 4846, 4847, 4848, 4849,
       4850, 4851, 4852, 4853, 4854, 4855, 4856, 4857, 4858, 4859, 4860, 4861, 4862, 4863, 4864, 4865, 4866, 4867, 4868,
       4869, 4870, 4871, 4872, 4873, 4874, 4875, 4876, 4877, 4878, 4879, 4880, 4881, 4882, 4883, 4884, 4885, 4886, 4887,
       4888, 4889, 4890, 4891, 4892, 4893, 4894, 4895, 4896, 4897, 4898, 4899, 4900, 4901, 4902, 4903, 4904, 4905, 4906,
       4907, 4908, 4909, 4910, 4911, 4912, 4913, 4914, 4915, 4916, 4917, 4918, 4919, 4920, 4921, 4922, 4923, 4924, 4925,
       4926, 4927, 4928, 4929, 4930, 4931, 4932, 4933, 4934, 4935, 4936, 4937, 4938, 4939, 4940, 4941, 4942, 4943, 4944,
       4945, 4946, 4947, 4948, 4949, 4950, 4951, 4952, 4953, 4954, 4955, 4956, 4957, 4958, 4959, 4960, 4961, 4962, 4963,
       4964, 4965, 4966, 4967, 4968, 4969, 4970, 4971, 4972, 4973, 4974, 4975, 4976, 4977, 4978, 4979, 4980, 4981, 4982,
       4983, 4984, 4985, 4986, 4987, 4988, 4989, 4990, 4991, 4992, 4993, 4994, 4995, 4996, 4997, 4998, 4999, 5000, 5001,
       5002, 5003, 5004, 5005, 5006, 5007, 5008, 5009, 5010, 5011, 5012, 5013, 5014, 5015, 5016, 5017, 5018, 5019, 5020,
       5021, 5022, 5023, 5024, 5025, 5026, 5027, 5028, 5029, 5030, 5031, 5032, 5033, 5034, 5035, 5036, 5037, 5038, 5039,
       5040, 5041, 5042, 5043, 5044, 5045, 5046, 5047, 5048, 5049, 5050, 5051, 5052, 5053, 5054, 5055, 5056, 5057, 5058,
       5059, 5060, 5061, 5062, 5063, 5064, 5065, 5066, 5067, 5068, 5069, 5070, 5071, 5072, 5073, 5074, 5075, 5076, 5077,
       5078, 5079, 5080, 5081, 5082, 5083, 5084, 5085, 5086, 5087, 5088, 5089, 5090, 5091, 5092, 5093, 5094, 5095, 5096,
       5097, 5098, 5099, 5100, 5101, 5102, 5103, 5104, 5105, 5106, 5107, 5108, 5109, 5110, 5111, 5112, 5113, 5114, 5115,
       5116, 5117, 5118, 5119, 5120, 5121, 5122, 5123, 5124, 5125, 5126, 5127, 5128, 5129, 5130, 5131, 5132, 5133, 5134,
       5135, 5136, 5137, 5138, 5139, 5140, 5141, 5142, 5143, 5144, 5145, 5146, 5147, 5148, 5149, 5150, 5151, 5152, 5153,
       5154, 5155, 5156, 5157, 5158, 5159, 5160, 5161, 5162, 5163, 5164, 5165, 5166, 5167, 5168, 5169, 5170, 5171, 5172,
       5173, 5174, 5175, 5176, 5177, 5178, 5179, 5180, 5181, 5182, 5183, 5184, 5185, 5186, 5187, 5188, 5189, 5190, 5191,
       5192, 5193, 5194, 5195, 5196, 5197, 5198, 5199, 5200, 5201, 5202, 5203, 5204, 5205, 5206, 5207, 5208, 5209, 5210,
       5211, 5212, 5213, 5214, 5215, 5216, 5217, 5218, 5219, 5220, 5221, 5222, 5223, 5224, 5225, 5226, 5227, 5228, 5229,
       5230, 5231, 5232, 5233, 5234, 5235, 5236, 5237, 5238, 5239, 5240, 5241, 5242, 5243, 5244, 5245, 5246, 5247, 5248,
       5249, 5250, 5251, 5252, 5253, 5254, 5255, 5256, 5257, 5258, 5259, 5260, 5261, 5262, 5263, 5264, 5265, 5266, 5267,
       5268, 5269, 5270, 5271, 5272, 5273, 5274, 5275, 5276, 5277, 5278, 5279, 5280, 5281, 5282, 5283, 5284, 5285, 5286,
       5287, 5288, 5289, 5290, 5291, 5292, 5293, 5294, 5295, 5296, 5297, 5298, 5299, 5300, 5301, 5302, 5303, 5304, 5305,
       5306, 5307, 5308, 5309, 5310, 5311, 5312, 5313, 5314, 5315, 5316, 5317, 5318, 5319, 5320, 5321, 5322, 5323, 5324,
       5325, 5326, 5327, 5328, 5329, 5330, 5331, 5332, 5333, 5334, 5335, 5336, 5337, 5338, 5339, 5340, 5341, 5342, 5343,
       5344, 5345, 5346, 5347, 5348, 5349, 5350, 5351, 5352, 5353, 5354, 5355, 5356, 5357, 5358, 5359, 5360, 5361, 5362,
       5363, 5364, 5365, 5366, 5367, 5368, 5369, 5370, 5371, 5372, 5373, 5374, 5375, 5376, 5377, 5378, 5379, 5380, 5381,
       5382, 5383, 5384, 5385, 5386, 5387, 5388, 5389, 5390, 5391, 5392, 5393, 5394, 5395, 5396, 5397, 5398, 5399, 5400,
       5401, 5402, 5403, 5404, 5405, 5406, 5407, 5408, 5409, 5410, 5411, 5412, 5413, 5414, 5415, 5416, 5417, 5418, 5419,
       5420, 5421, 5422, 5423, 5424, 5425, 5426, 5427, 5428, 5429, 5430, 5431, 5432, 5433, 5434, 5435, 5436, 5437, 5438,
       5439, 5440, 5441, 5442, 5443, 5444, 5445, 5446, 5447, 5448, 5449, 5450, 5451, 5452, 5453, 5454, 5455, 5456, 5457,
       5458, 5459, 5460, 5461, 5462, 5463, 5464, 5465, 5466, 5467, 5468, 5469, 5470, 5471, 5472, 5473, 5474, 5475, 5476,
       5477, 5478, 5479, 5480, 5481, 5482, 5483, 5484, 5485, 5486, 5487, 5488, 5489, 5490, 5491, 5492, 5493, 5494, 5495,
       5496, 5497, 5498, 5499, 5500, 5501, 5502, 5503, 5504, 5505, 5506, 5507, 5508, 5509, 5510, 5511, 5512, 5513, 5514,
       5515, 5516, 5517, 5518, 5519, 5520, 5521, 5522, 5523, 5524, 5525, 5526, 5527, 5528, 5529, 5530, 5531, 5532, 5533,
       5534, 5535, 5536, 5537, 5538, 5539, 5540, 5541, 5542, 5543, 5544, 5545, 5546, 5547, 5548, 5549, 5550, 5551, 5552,
       5553, 5554, 5555, 5556, 5557, 5558, 5559, 5560, 5561, 5562, 5563, 5564, 5565, 5566, 5567, 5568, 5569, 5570, 5571,
       5572, 5573, 5574, 5575, 5576, 5577, 5578, 5579, 5580, 5581, 5582, 5583, 5584, 5585, 5586, 5587, 5588, 5589, 5590,
       5591, 5592, 5593, 5594, 5595, 5596, 5597, 5598, 5599, 5600, 5601, 5602, 5603, 5604, 5605, 5606, 5607, 5608, 5609,
       5610, 5611, 5612, 5613, 5614, 5615, 5616, 5617, 5618, 5619, 5620, 5621, 5622, 5623, 5624, 5625, 5626, 5627, 5628,
       5629, 5630, 5631, 5632, 5633, 5634, 5635, 5636, 5637, 5638, 5639, 5640, 5641, 5642, 5643, 5644, 5645, 5646, 5647,
       5648, 5649, 5650, 5651, 5652, 5653, 5654, 5655, 5656, 5657, 5658, 5659, 5660, 5661, 5662, 5663, 5664, 5665, 5666,
       5667, 5668, 5669, 5670, 5671, 5672, 5673, 5674, 5675, 5676, 5677, 5678, 5679, 5680, 5681, 5682, 5683, 5684, 5685,
       5686, 5687, 5688, 5689, 5690, 5691, 5692, 5693, 5694, 5695, 5696, 5697, 5698, 5699, 5700, 5701, 5702, 5703, 5704,
       5705, 5706, 5707, 5708, 5709, 5710, 5711, 5712, 5713, 5714, 5715, 5716, 5717, 5718, 5719, 5720, 5721, 5722, 5723,
       5724, 5725, 5726, 5727, 5728, 5729, 5730, 5731, 5732, 5733, 5734, 5735, 5736, 5737, 5738, 5739, 5740, 5741, 5742,
       5743, 5744, 5745, 5746, 5747, 5748, 5749, 5750, 5751, 5752, 5753, 5754, 5755, 5756, 5757, 5758, 5759, 5760, 5761,
       5762, 5763, 5764, 5765, 5766, 5767, 5768, 5769, 5770, 5771, 5772, 5773, 5774, 5775, 5776, 5777, 5778, 5779, 5780,
       5781, 5782, 5783, 5784, 5785, 5786, 5787, 5788, 5789, 5790, 5791, 5792, 5793, 5794, 5795, 5796, 5797, 5798, 5799,
       5800, 5801, 5802, 5803, 5804, 5805, 5806, 5807, 5808, 5809, 5810, 5811, 5812, 5813, 5814, 5815, 5816, 5817, 5818,
       5819, 5820, 5821, 5822, 5823, 5824, 5825, 5826, 5827, 5828, 5829, 5830, 5831, 5832, 5833, 5834, 5835, 5836, 5837,
       5838, 5839, 5840, 5841, 5842, 5843, 5844, 5845, 5846, 5847, 5848, 5849, 5850, 5851, 5852, 5853, 5854, 5855, 5856,
       5857, 5858, 5859, 5860, 5861, 5862, 5863, 5864, 5865, 5866, 5867, 5868, 5869, 5870, 5871, 5872, 5873, 5874, 5875,
       5876, 5877, 5878, 5879, 5880, 5881, 5882, 5883, 5884, 5885, 5886, 5887, 5888, 5889, 5890, 5891, 5892, 5893, 5894,
       5895, 5896, 5897, 5898, 5899, 5900, 5901, 5902, 5903, 5904, 5905, 5906, 5907, 5908, 5909, 5910, 5911, 5912, 5913,
       5914, 5915, 5916, 5917, 5918, 5919, 5920, 5921, 5922, 5923, 5924, 5925, 5926, 5927, 5928, 5929, 5930, 5931, 5932,
       5933, 5934, 5935, 5936, 5937, 5938, 5939, 5940, 5941, 5942, 5943, 5944, 5945, 5946, 5947, 5948, 5949, 5950, 5951,
       5952, 5953, 5954, 5955, 5956, 5957, 5958, 5959, 5960, 5961, 5962, 5963, 5964, 5965, 5966, 5967, 5968, 5969, 5970,
       5971, 5972, 5973, 5974, 5975, 5976, 5977, 5978, 5979, 5980, 5981, 5982, 5983, 5984, 5985, 5986, 5987, 5988, 5989,
       5990, 5991, 5992, 5993, 5994, 5995, 5996, 5997, 5998, 5999, 6000, 6001, 6002, 6003, 6004, 6005, 6006, 6007, 6008,
       6009, 6010, 6011, 6012, 6013, 6014, 6015, 6016, 6017, 6018, 6019, 6020, 6021, 6022, 6023, 6024, 6025, 6026, 6027,
       6028, 6029, 6030, 6031, 6032, 6033, 6034, 6035, 6036, 6037, 6038, 6039, 6040, 6041, 6042, 6043, 6044, 6045, 6046,
       6047, 6048, 6049, 6050, 6051, 6052, 6053, 6054, 6055, 6056, 6057, 6058, 6059, 6060, 6061, 6062, 6063, 6064, 6065,
       6066, 6067, 6068, 6069, 6070, 6071, 6072, 6073, 6074, 6075, 6076, 6077, 6078, 6079, 6080, 6081, 6082, 6083, 6084,
       6085, 6086, 6087, 6088, 6089, 6090, 6091, 6092, 6093, 6094, 6095, 6096, 6097, 6098, 6099, 6100, 6101, 6102, 6103,
       6104, 6105, 6106, 6107, 6108, 6109, 6110, 6111, 6112, 6113, 6114, 6115, 6116, 6117, 6118, 6119, 6120, 6121, 6122,
       6123, 6124, 6125, 6126, 6127, 6128, 6129, 6130, 6131, 6132, 6133, 6134, 6135, 6136, 6137, 6138, 6139, 6140, 6141,
       6142, 6143, 6144, 6145, 6146, 6147, 6148, 6149, 6150, 6151, 6152, 6153, 6154, 6155, 6156, 6157, 6158, 6159, 6160,
       6161, 6162, 6163, 6164, 6165, 6166, 6167, 6168, 6169, 6170, 6171, 6172, 6173, 6174, 6175, 6176, 6177, 6178, 6179,
       6180, 6181, 6182, 6183, 6184, 6185, 6186, 6187, 6188, 6189, 6190, 6191, 6192, 6193, 6194, 6195, 6196, 6197, 6198,
       6199, 6200, 6201, 6202, 6203, 6204, 6205, 6206, 6207, 6208, 6209, 6210, 6211, 6212, 6213, 6214, 6215, 6216, 6217,
       6218, 6219, 6220, 6221, 6222, 6223, 6224, 6225, 6226, 6227, 6228, 6229, 6230, 6231, 6232, 6233, 6234, 6235, 6236,
       6237, 6238, 6239, 6240, 6241, 6242, 6243, 6244, 6245, 6246, 6247, 6248, 6249, 6250, 6251, 6252, 6253, 6254, 6255,
       6256, 6257, 6258, 6259, 6260, 6261, 6262, 6263, 6264, 6265, 6266, 6267, 6268, 6269, 6270, 6271, 6272, 6273, 6274,
       6275, 6276, 6277, 6278, 6279, 6280, 6281, 6282, 6283, 6284, 6285, 6286, 6287, 6288, 6289, 6290, 6291, 6292, 6293,
       6294, 6295, 6296, 6297, 6298, 6299, 6300, 6301, 6302, 6303, 6304, 6305, 6306, 6307, 6308, 6309, 6310, 6311, 6312,
       6313, 6314, 6315, 6316, 6317, 6318, 6319, 6320, 6321, 6322, 6323, 6324, 6325, 6326, 6327, 6328, 6329, 6330, 6331,
       6332, 6333, 6334, 6335, 6336, 6337, 6338, 6339, 6340, 6341, 6342, 6343, 6344, 6345, 6346, 6347, 6348, 6349, 6350,
       6351, 6352, 6353, 6354, 6355, 6356, 6357, 6358, 6359, 6360, 6361, 6362, 6363, 6364, 6365, 6366, 6367, 6368, 6369,
       6370, 6371, 6372, 6373, 6374, 6375, 6376, 6377, 6378, 6379, 6380, 6381, 6382, 6383, 6384, 6385, 6386, 6387, 6388,
       6389, 6390, 6391, 6392, 6393, 6394, 6395, 6396, 6397, 6398, 6399, 6400, 6401, 6402, 6403, 6404, 6405, 6406, 6407,
       6408, 6409, 6410, 6411, 6412, 6413, 6414, 6415, 6416, 6417, 6418, 6419, 6420, 6421, 6422, 6423, 6424, 6425, 6426,
       6427, 6428, 6429, 6430, 6431, 6432, 6433, 6434, 6435, 6436, 6437, 6438, 6439, 6440, 6441, 6442, 6443, 6444, 6445,
       6446, 6447, 6448, 6449, 6450, 6451, 6452, 6453, 6454, 6455, 6456, 6457, 6458, 6459, 6460, 6461, 6462, 6463, 6464,
       6465, 6466, 6467, 6468, 6469, 6470, 6471, 6472, 6473, 6474, 6475, 6476, 6477, 6478, 6479, 6480, 6481, 6482, 6483,
       6484, 6485, 6486, 6487, 6488, 6489, 6490, 6491, 6492, 6493, 6494, 6495, 6496, 6497, 6498, 6499, 6500, 6501, 6502,
       6503, 6504, 6505, 6506, 6507, 6508, 6509, 6510, 6511, 6512, 6513, 6514, 6515, 6516, 6517, 6518, 6519, 6520, 6521,
       6522, 6523, 6524, 6525, 6526, 6527, 6528, 6529, 6530, 6531, 6532, 6533, 6534, 6535, 6536, 6537, 6538, 6539, 6540,
       6541, 6542, 6543, 6544, 6545, 6546, 6547, 6548, 6549, 6550, 6551, 6552, 6553, 6554, 6555, 6556, 6557, 6558, 6559,
       6560, 6561, 6562, 6563, 6564, 6565, 6566, 6567, 6568, 6569, 6570, 6571, 6572, 6573, 6574, 6575, 6576, 6577, 6578,
       6579, 6580, 6581, 6582, 6583, 6584, 6585, 6586, 6587, 6588, 6589, 6590, 6591, 6592, 6593, 6594, 6595, 6596, 6597,
       6598, 6599, 6600, 6601, 6602, 6603, 6604, 6605, 6606, 6607, 6608, 6609, 6610, 6611, 6612, 6613, 6614, 6615, 6616,
       6617, 6618, 6619, 6620, 6621, 6622, 6623, 6624, 6625, 6626, 6627, 6628, 6629, 6630, 6631, 6632, 6633, 6634, 6635,
       6636, 6637, 6638, 6639, 6640, 6641, 6642, 6643, 6644, 6645, 6646, 6647, 6648, 6649, 6650, 6651, 6652, 6653, 6654,
       6655, 6656, 6657, 6658, 6659, 6660, 6661, 6662, 6663, 6664, 6665, 6666, 6667, 6668, 6669, 6670, 6671, 6672, 6673,
       6674, 6675, 6676, 6677, 6678, 6679, 6680, 6681, 6682, 6683, 6684, 6685, 6686, 6687, 6688, 6689, 6690, 6691, 6692,
       6693, 6694, 6695, 6696, 6697, 6698, 6699, 6700, 6701, 6702, 6703, 6704, 6705, 6706, 6707, 6708, 6709, 6710, 6711,
       6712, 6713, 6714, 6715, 6716, 6717, 6718, 6719, 6720, 6721, 6722, 6723, 6724, 6725, 6726, 6727, 6728, 6729, 6730,
       6731, 6732, 6733, 6734, 6735, 6736, 6737, 6738, 6739, 6740, 6741, 6742, 6743, 6744, 6745, 6746, 6747, 6748, 6749,
       6750, 6751, 6752, 6753, 6754, 6755, 6756, 6757, 6758, 6759, 6760, 6761, 6762, 6763, 6764, 6765, 6766, 6767, 6768,
       6769, 6770, 6771, 6772, 6773, 6774, 6775, 6776, 6777, 6778, 6779, 6780, 6781, 6782, 6783, 6784, 6785, 6786, 6787,
       6788, 6789, 6790, 6791, 6792, 6793, 6794, 6795, 6796, 6797, 6798, 6799, 6800, 6801, 6802, 6803, 6804, 6805, 6806,
       6807, 6808, 6809, 6810, 6811, 6812, 6813, 6814, 6815, 6816, 6817, 6818, 6819, 6820, 6821, 6822, 6823, 6824, 6825,
       6826, 6827, 6828, 6829, 6830, 6831, 6832, 6833, 6834, 6835, 6836, 6837, 6838, 6839, 6840, 6841, 6842, 6843, 6844,
       6845, 6846, 6847, 6848, 6849, 6850, 6851, 6852, 6853, 6854, 6855, 6856, 6857, 6858, 6859, 6860, 6861, 6862, 6863,
       6864, 6865, 6866, 6867, 6868, 6869, 6870, 6871, 6872, 6873, 6874, 6875, 6876, 6877, 6878, 6879, 6880, 6881, 6882,
       6883, 6884, 6885, 6886, 6887, 6888, 6889, 6890, 6891, 6892, 6893, 6894, 6895, 6896, 6897, 6898, 6899, 6900, 6901,
       6902, 6903, 6904, 6905, 6906, 6907, 6908, 6909, 6910, 6911, 6912, 6913, 6914, 6915, 6916, 6917, 6918, 6919, 6920,
       6921, 6922, 6923, 6924, 6925, 6926, 6927, 6928, 6929, 6930, 6931, 6932, 6933, 6934, 6935, 6936, 6937, 6938, 6939,
       6940, 6941, 6942, 6943, 6944, 6945, 6946, 6947, 6948, 6949, 6950, 6951, 6952, 6953, 6954, 6955, 6956, 6957, 6958,
       6959, 6960, 6961, 6962, 6963, 6964, 6965, 6966, 6967, 6968, 6969, 6970, 6971, 6972, 6973, 6974, 6975, 6976, 6977,
       6978, 6979, 6980, 6981, 6982, 6983, 6984, 6985, 6986, 6987, 6988, 6989, 6990, 6991, 6992, 6993, 6994, 6995, 6996,
       6997, 6998, 6999, 7000, 7001, 7002, 7003, 7004, 7005, 7006, 7007, 7008, 7009, 7010, 7011, 7012, 7013, 7014, 7015,
       7016, 7017, 7018, 7019, 7020, 7021, 7022, 7023, 7024, 7025, 7026, 7027, 7028, 7029, 7030, 7031, 7032, 7033, 7034,
       7035, 7036, 7037, 7038, 7039, 7040, 7041, 7042, 7043, 7044, 7045, 7046, 7047, 7048, 7049, 7050, 7051, 7052, 7053,
       7054, 7055, 7056, 7057, 7058, 7059, 7060, 7061, 7062, 7063, 7064, 7065, 7066, 7067, 7068, 7069, 7070, 7071, 7072,
       7073, 7074, 7075, 7076, 7077, 7078, 7079, 7080, 7081, 7082, 7083, 7084, 7085, 7086, 7087, 7088, 7089, 7090, 7091,
       7092, 7093, 7094, 7095, 7096, 7097, 7098, 7099, 7100, 7101, 7102, 7103, 7104, 7105, 7106, 7107, 7108, 7109, 7110,
       7111, 7112, 7113, 7114, 7115, 7116, 7117, 7118, 7119, 7120, 7121, 7122, 7123, 7124, 7125, 7126, 7127, 7128, 7129,
       7130, 7131, 7132, 7133, 7134, 7135, 7136, 7137, 7138, 7139, 7140, 7141, 7142, 7143, 7144, 7145, 7146, 7147, 7148,
       7149, 7150, 7151, 7152, 7153, 7154, 7155, 7156, 7157, 7158, 7159, 7160, 7161, 7162, 7163, 7164, 7165, 7166, 7167,
       7168, 7169, 7170, 7171, 7172, 7173, 7174, 7175, 7176, 7177, 7178, 7179, 7180, 7181, 7182, 7183, 7184, 7185, 7186,
       7187, 7188, 7189, 7190, 7191, 7192, 7193, 7194, 7195, 7196, 7197, 7198, 7199, 7200, 7201, 7202, 7203, 7204, 7205,
       7206, 7207, 7208, 7209, 7210, 7211, 7212, 7213, 7214, 7215, 7216, 7217, 7218, 7219, 7220, 7221, 7222, 7223, 7224,
       7225, 7226, 7227, 7228, 7229, 7230, 7231, 7232, 7233, 7234, 7235, 7236, 7237, 7238, 7239, 7240, 7241, 7242, 7243,
       7244, 7245, 7246, 7247, 7248, 7249, 7250, 7251, 7252, 7253, 7254, 7255, 7256, 7257, 7258, 7259, 7260, 7261, 7262,
       7263, 7264, 7265, 7266, 7267, 7268, 7269, 7270, 7271, 7272, 7273, 7274, 7275, 7276, 7277, 7278, 7279, 7280, 7281,
       7282, 7283, 7284, 7285, 7286, 7287, 7288, 7289, 7290, 7291, 7292, 7293, 7294, 7295, 7296, 7297, 7298, 7299, 7300,
       7301, 7302, 7303, 7304, 7305, 7306, 7307, 7308, 7309, 7310, 7311, 7312, 7313, 7314, 7315, 7316, 7317, 7318, 7319,
       7320, 7321, 7322, 7323, 7324, 7325, 7326, 7327, 7328, 7329, 7330, 7331, 7332, 7333, 7334, 7335, 7336, 7337, 7338,
       7339, 7340, 7341, 7342, 7343, 7344, 7345, 7346, 7347, 7348, 7349, 7350, 7351, 7352, 7353, 7354, 7355, 7356, 7357,
       7358, 7359, 7360, 7361, 7362, 7363, 7364, 7365, 7366, 7367, 7368, 7369, 7370, 7371, 7372, 7373, 7374, 7375, 7376,
       7377, 7378, 7379, 7380, 7381, 7382, 7383, 7384, 7385, 7386, 7387, 7388, 7389, 7390, 7391, 7392, 7393, 7394, 7395,
       7396, 7397, 7398, 7399, 7400, 7401, 7402, 7403, 7404, 7405, 7406, 7407, 7408, 7409, 7410, 7411, 7412, 7413, 7414,
       7415, 7416, 7417, 7418, 7419, 7420, 7421, 7422, 7423, 7424, 7425, 7426, 7427, 7428, 7429, 7430, 7431, 7432, 7433,
       7434, 7435, 7436, 7437, 7438, 7439, 7440, 7441, 7442, 7443, 7444, 7445, 7446, 7447, 7448, 7449, 7450, 7451, 7452,
       7453, 7454, 7455, 7456, 7457, 7458, 7459, 7460, 7461, 7462, 7463, 7464, 7465, 7466, 7467, 7468, 7469, 7470, 7471,
       7472, 7473, 7474, 7475, 7476, 7477, 7478, 7479, 7480, 7481, 7482, 7483, 7484, 7485, 7486, 7487, 7488, 7489, 7490,
       7491, 7492, 7493, 7494, 7495, 7496, 7497, 7498, 7499, 7500, 7501, 7502, 7503, 7504, 7505, 7506, 7507, 7508, 7509,
       7510, 7511, 7512, 7513, 7514, 7515, 7516, 7517, 7518, 7519, 7520, 7521, 7522, 7523, 7524, 7525, 7526, 7527, 7528,
       7529, 7530, 7531, 7532, 7533, 7534, 7535, 7536, 7537, 7538, 7539, 7540, 7541, 7542, 7543, 7544, 7545, 7546, 7547,
       7548, 7549, 7550, 7551, 7552, 7553, 7554, 7555, 7556, 7557, 7558, 7559, 7560, 7561, 7562, 7563, 7564, 7565, 7566,
       7567, 7568, 7569, 7570, 7571, 7572, 7573, 7574, 7575, 7576, 7577, 7578, 7579, 7580, 7581, 7582, 7583, 7584, 7585,
       7586, 7587, 7588, 7589, 7590, 7591, 7592, 7593, 7594, 7595, 7596, 7597, 7598, 7599, 7600, 7601, 7602, 7603, 7604,
       7605, 7606, 7607, 7608, 7609, 7610, 7611, 7612, 7613, 7614, 7615, 7616, 7617, 7618, 7619, 7620, 7621, 7622, 7623,
       7624, 7625, 7626, 7627, 7628, 7629, 7630, 7631, 7632, 7633, 7634, 7635, 7636, 7637, 7638, 7639, 7640, 7641, 7642,
       7643, 7644, 7645, 7646, 7647, 7648, 7649, 7650, 7651, 7652, 7653, 7654, 7655, 7656, 7657, 7658, 7659, 7660, 7661,
       7662, 7663, 7664, 7665, 7666, 7667, 7668, 7669, 7670, 7671, 7672, 7673, 7674, 7675, 7676, 7677, 7678, 7679, 7680,
       7681, 7682, 7683, 7684, 7685, 7686, 7687, 7688, 7689, 7690, 7691, 7692, 7693, 7694, 7695, 7696, 7697, 7698, 7699,
       7700, 7701, 7702, 7703, 7704, 7705, 7706, 7707, 7708, 7709, 7710, 7711, 7712, 7713, 7714, 7715, 7716, 7717, 7718,
       7719, 7720, 7721, 7722, 7723, 7724, 7725, 7726, 7727, 7728, 7729, 7730, 7731, 7732, 7733, 7734, 7735, 7736, 7737,
       7738, 7739, 7740, 7741, 7742, 7743, 7744, 7745, 7746, 7747, 7748, 7749, 7750, 7751, 7752, 7753, 7754, 7755, 7756,
       7757, 7758, 7759, 7760, 7761, 7762, 7763, 7764, 7765, 7766, 7767, 7768, 7769, 7770, 7771, 7772, 7773, 7774, 7775,
       7776, 7777, 7778, 7779, 7780, 7781, 7782, 7783, 7784, 7785, 7786, 7787, 7788, 7789, 7790, 7791, 7792, 7793, 7794,
       7795, 7796, 7797, 7798, 7799, 7800, 7801, 7802, 7803, 7804, 7805, 7806, 7807, 7808, 7809, 7810, 7811, 7812, 7813,
       7814, 7815, 7816, 7817, 7818, 7819, 7820, 7821, 7822, 7823, 7824, 7825, 7826, 7827, 7828, 7829, 7830, 7831, 7832,
       7833, 7834, 7835, 7836, 7837, 7838, 7839, 7840, 7841, 7842, 7843, 7844, 7845, 7846, 7847, 7848, 7849, 7850, 7851,
       7852, 7853, 7854, 7855, 7856, 7857, 7858, 7859, 7860, 7861, 7862, 7863, 7864, 7865, 7866, 7867, 7868, 7869, 7870,
       7871, 7872, 7873, 7874, 7875, 7876, 7877, 7878, 7879, 7880, 7881, 7882, 7883, 7884, 7885, 7886, 7887, 7888, 7889,
       7890, 7891, 7892, 7893, 7894, 7895, 7896, 7897, 7898, 7899, 7900, 7901, 7902, 7903, 7904, 7905, 7906, 7907, 7908,
       7909, 7910, 7911, 7912, 7913, 7914, 7915, 7916, 7917, 7918, 7919, 7920, 7921, 7922, 7923, 7924, 7925, 7926, 7927,
       7928, 7929, 7930, 7931, 7932, 7933, 7934, 7935, 7936, 7937, 7938, 7939, 7940, 7941, 7942, 7943, 7944, 7945, 7946,
       7947, 7948, 7949, 7950, 7951, 7952, 7953, 7954, 7955, 7956, 7957, 7958, 7959, 7960, 7961, 7962, 7963, 7964, 7965,
       7966, 7967, 7968, 7969, 7970, 7971, 7972, 7973, 7974, 7975, 7976, 7977, 7978, 7979, 7980, 7981, 7982, 7983, 7984,
       7985, 7986, 7987, 7988, 7989, 7990, 7991, 7992, 7993, 7994, 7995, 7996, 7997, 7998, 7999, 8000, 8001, 8002, 8003,
       8004, 8005, 8006, 8007, 8008, 8009, 8010, 8011, 8012, 8013, 8014, 8015, 8016, 8017, 8018, 8019, 8020, 8021, 8022,
       8023, 8024, 8025, 8026, 8027, 8028, 8029, 8030, 8031, 8032, 8033, 8034, 8035, 8036, 8037, 8038, 8039, 8040, 8041,
       8042, 8043, 8044, 8045, 8046, 8047, 8048, 8049, 8050, 8051, 8052, 8053, 8054, 8055, 8056, 8057, 8058, 8059, 8060,
       8061, 8062, 8063, 8064, 8065, 8066, 8067, 8068, 8069, 8070, 8071, 8072, 8073, 8074, 8075, 8076, 8077, 8078, 8079,
       8080, 8081, 8082, 8083, 8084, 8085, 8086, 8087, 8088, 8089, 8090, 8091, 8092, 8093, 8094, 8095, 8096, 8097, 8098,
       8099, 8100, 8101, 8102, 8103, 8104, 8105, 8106, 8107, 8108, 8109, 8110, 8111, 8112, 8113, 8114, 8115, 8116, 8117,
       8118, 8119, 8120, 8121, 8122, 8123, 8124, 8125, 8126, 8127, 8128, 8129, 8130, 8131, 8132, 8133, 8134, 8135, 8136,
       8137, 8138, 8139, 8140, 8141, 8142, 8143, 8144, 8145, 8146, 8147, 8148, 8149, 8150, 8151, 8152, 8153, 8154, 8155,
       8156, 8157, 8158, 8159, 8160, 8161, 8162, 8163, 8164, 8165, 8166, 8167, 8168, 8169, 8170, 8171, 8172, 8173, 8174,
       8175, 8176, 8177, 8178, 8179, 8180, 8181, 8182, 8183, 8184, 8185, 8186, 8187, 8188, 8189, 8190, 8191, 8192, 8193,
       8194, 8195, 8196, 8197, 8198, 8199, 8200, 8201, 8202, 8203, 8204, 8205, 8206, 8207, 8208, 8209, 8210, 8211, 8212,
       8213, 8214, 8215, 8216, 8217, 8218, 8219, 8220, 8221, 8222, 8223, 8224, 8225, 8226, 8227, 8228, 8229, 8230, 8231,
       8232, 8233, 8234, 8235, 8236, 8237, 8238, 8239, 8240, 8241, 8242, 8243, 8244, 8245, 8246, 8247, 8248, 8249, 8250,
       8251, 8252, 8253, 8254, 8255, 8256, 8257, 8258, 8259, 8260, 8261, 8262, 8263, 8264, 8265, 8266, 8267, 8268, 8269,
       8270, 8271, 8272, 8273, 8274, 8275, 8276, 8277, 8278, 8279, 8280, 8281, 8282, 8283, 8284, 8285, 8286, 8287, 8288,
       8289, 8290, 8291, 8292, 8293, 8294, 8295, 8296, 8297, 8298, 8299, 8300, 8301, 8302, 8303, 8304, 8305, 8306, 8307,
       8308, 8309, 8310, 8311, 8312, 8313, 8314, 8315, 8316, 8317, 8318, 8319, 8320, 8321, 8322, 8323, 8324, 8325, 8326,
       8327, 8328, 8329, 8330, 8331, 8332, 8333, 8334, 8335, 8336, 8337, 8338, 8339, 8340, 8341, 8342, 8343, 8344, 8345,
       8346, 8347, 8348, 8349, 8350, 8351, 8352, 8353, 8354, 8355, 8356, 8357, 8358, 8359, 8360, 8361, 8362, 8363, 8364,
       8365, 8366, 8367, 8368, 8369, 8370, 8371, 8372, 8373, 8374, 8375, 8376, 8377, 8378, 8379, 8380, 8381, 8382, 8383,
       8384, 8385, 8386, 8387, 8388, 8389, 8390, 8391, 8392, 8393, 8394, 8395, 8396, 8397, 8398, 8399, 8400, 8401, 8402,
       8403, 8404, 8405, 8406, 8407, 8408, 8409, 8410, 8411, 8412, 8413, 8414, 8415, 8416, 8417, 8418, 8419, 8420, 8421,
       8422, 8423, 8424, 8425, 8426, 8427, 8428, 8429, 8430, 8431, 8432, 8433, 8434, 8435, 8436, 8437, 8438, 8439, 8440,
       8441, 8442, 8443, 8444, 8445, 8446, 8447, 8448, 8449, 8450, 8451, 8452, 8453, 8454, 8455, 8456, 8457, 8458, 8459,
       8460, 8461, 8462, 8463, 8464, 8465, 8466, 8467, 8468, 8469, 8470, 8471, 8472, 8473, 8474, 8475, 8476, 8477, 8478,
       8479, 8480, 8481, 8482, 8483, 8484, 8485, 8486, 8487, 8488, 8489, 8490, 8491, 8492, 8493, 8494, 8495, 8496, 8497,
       8498, 8499, 8500, 8501, 8502, 8503, 8504, 8505, 8506, 8507, 8508, 8509, 8510, 8511, 8512, 8513, 8514, 8515, 8516,
       8517, 8518, 8519, 8520, 8521, 8522, 8523, 8524, 8525, 8526, 8527, 8528, 8529, 8530, 8531, 8532, 8533, 8534, 8535,
       8536, 8537, 8538, 8539, 8540, 8541, 8542, 8543, 8544, 8545, 8546, 8547, 8548, 8549, 8550, 8551, 8552, 8553, 8554,
       8555, 8556, 8557, 8558, 8559, 8560, 8561, 8562, 8563, 8564, 8565, 8566, 8567, 8568, 8569, 8570, 8571, 8572, 8573,
       8574, 8575, 8576, 8577, 8578, 8579, 8580, 8581, 8582, 8583, 8584, 8585, 8586, 8587, 8588, 8589, 8590, 8591, 8592,
       8593, 8594, 8595, 8596, 8597, 8598, 8599, 8600, 8601, 8602, 8603, 8604, 8605, 8606, 8607, 8608, 8609, 8610, 8611,
       8612, 8613, 8614, 8615, 8616, 8617, 8618, 8619, 8620, 8621, 8622, 8623, 8624, 8625, 8626, 8627, 8628, 8629, 8630,
       8631, 8632, 8633, 8634, 8635, 8636, 8637, 8638, 8639, 8640, 8641, 8642, 8643, 8644, 8645, 8646, 8647, 8648, 8649,
       8650, 8651, 8652, 8653, 8654, 8655, 8656, 8657, 8658, 8659, 8660, 8661, 8662, 8663, 8664, 8665, 8666, 8667, 8668,
       8669, 8670, 8671, 8672, 8673, 8674, 8675, 8676, 8677, 8678, 8679, 8680, 8681, 8682, 8683, 8684, 8685, 8686, 8687,
       8688, 8689, 8690, 8691, 8692, 8693, 8694, 8695, 8696, 8697, 8698, 8699, 8700, 8701, 8702, 8703, 8704, 8705, 8706,
       8707, 8708, 8709, 8710, 8711, 8712, 8713, 8714, 8715, 8716, 8717, 8718, 8719, 8720, 8721, 8722, 8723, 8724, 8725,
       8726, 8727, 8728, 8729, 8730, 8731, 8732, 8733, 8734, 8735, 8736, 8737, 8738, 8739, 8740, 8741, 8742, 8743, 8744,
       8745, 8746, 8747, 8748, 8749, 8750, 8751, 8752, 8753, 8754, 8755, 8756, 8757, 8758, 8759, 8760, 8761, 8762, 8763,
       8764, 8765, 8766, 8767, 8768, 8769, 8770, 8771, 8772, 8773, 8774, 8775, 8776, 8777, 8778, 8779, 8780, 8781, 8782,
       8783, 8784, 8785, 8786, 8787, 8788, 8789, 8790, 8791, 8792, 8793, 8794, 8795, 8796, 8797, 8798, 8799, 8800, 8801,
       8802, 8803, 8804, 8805, 8806, 8807, 8808, 8809, 8810, 8811, 8812, 8813, 8814, 8815, 8816, 8817, 8818, 8819, 8820,
       8821, 8822, 8823, 8824, 8825, 8826, 8827, 8828, 8829, 8830, 8831, 8832, 8833, 8834, 8835, 8836, 8837, 8838, 8839,
       8840, 8841, 8842, 8843, 8844, 8845, 8846, 8847, 8848, 8849, 8850, 8851, 8852, 8853, 8854, 8855, 8856, 8857, 8858,
       8859, 8860, 8861, 8862, 8863, 8864, 8865, 8866, 8867, 8868, 8869, 8870, 8871, 8872, 8873, 8874, 8875, 8876, 8877,
       8878, 8879, 8880, 8881, 8882, 8883, 8884, 8885, 8886, 8887, 8888, 8889, 8890, 8891, 8892, 8893, 8894, 8895, 8896,
       8897, 8898, 8899, 8900, 8901, 8902, 8903, 8904, 8905, 8906, 8907, 8908, 8909, 8910, 8911, 8912, 8913, 8914, 8915,
       8916, 8917, 8918, 8919, 8920, 8921, 8922, 8923, 8924, 8925, 8926, 8927, 8928, 8929, 8930, 8931, 8932, 8933, 8934,
       8935, 8936, 8937, 8938, 8939, 8940, 8941, 8942, 8943, 8944, 8945, 8946, 8947, 8948, 8949, 8950, 8951, 8952, 8953,
       8954, 8955, 8956, 8957, 8958, 8959, 8960, 8961, 8962, 8963, 8964, 8965, 8966, 8967, 8968, 8969, 8970, 8971, 8972,
       8973, 8974, 8975, 8976, 8977, 8978, 8979, 8980, 8981, 8982, 8983, 8984, 8985, 8986, 8987, 8988, 8989, 8990, 8991,
       8992, 8993, 8994, 8995, 8996, 8997, 8998, 8999, 9000, 9001, 9002, 9003, 9004, 9005, 9006, 9007, 9008, 9009, 9010,
       9011, 9012, 9013, 9014, 9015, 9016, 9017, 9018, 9019, 9020, 9021, 9022, 9023, 9024, 9025, 9026, 9027, 9028, 9029,
       9030, 9031, 9032, 9033, 9034, 9035, 9036, 9037, 9038, 9039, 9040, 9041, 9042, 9043, 9044, 9045, 9046, 9047, 9048,
       9049, 9050, 9051, 9052, 9053, 9054, 9055, 9056, 9057, 9058, 9059, 9060, 9061, 9062, 9063, 9064, 9065, 9066, 9067,
       9068, 9069, 9070, 9071, 9072, 9073, 9074, 9075, 9076, 9077, 9078, 9079, 9080, 9081, 9082, 9083, 9084, 9085, 9086,
       9087, 9088, 9089, 9090, 9091, 9092, 9093, 9094, 9095, 9096, 9097, 9098, 9099, 9100, 9101, 9102, 9103, 9104, 9105,
       9106, 9107, 9108, 9109, 9110, 9111, 9112, 9113, 9114, 9115, 9116, 9117, 9118, 9119, 9120, 9121, 9122, 9123, 9124,
       9125, 9126, 9127, 9128, 9129, 9130, 9131, 9132, 9133, 9134, 9135, 9136, 9137, 9138, 9139, 9140, 9141, 9142, 9143,
       9144, 9145, 9146, 9147, 9148, 9149, 9150, 9151, 9152, 9153, 9154, 9155, 9156, 9157, 9158, 9159, 9160, 9161, 9162,
       9163, 9164, 9165, 9166, 9167, 9168, 9169, 9170, 9171, 9172, 9173, 9174, 9175, 9176, 9177, 9178, 9179, 9180, 9181,
       9182, 9183, 9184, 9185, 9186, 9187, 9188, 9189, 9190, 9191, 9192, 9193, 9194, 9195, 9196, 9197, 9198, 9199, 9200,
       9201, 9202, 9203, 9204, 9205, 9206, 9207, 9208, 9209, 9210, 9211, 9212, 9213, 9214, 9215, 9216, 9217, 9218, 9219,
       9220, 9221, 9222, 9223, 9224, 9225, 9226, 9227, 9228, 9229, 9230, 9231, 9232, 9233, 9234, 9235, 9236, 9237, 9238,
       9239, 9240, 9241, 9242, 9243, 9244, 9245, 9246, 9247, 9248, 9249, 9250, 9251, 9252, 9253, 9254, 9255, 9256, 9257,
       9258, 9259, 9260, 9261, 9262, 9263, 9264, 9265, 9266, 9267, 9268, 9269, 9270, 9271, 9272, 9273, 9274, 9275, 9276,
       9277, 9278, 9279, 9280, 9281, 9282, 9283, 9284, 9285, 9286, 9287, 9288, 9289, 9290, 9291, 9292, 9293, 9294, 9295,
       9296, 9297, 9298, 9299, 9300, 9301, 9302, 9303, 9304, 9305, 9306, 9307, 9308, 9309, 9310, 9311, 9312, 9313, 9314,
       9315, 9316, 9317, 9318, 9319, 9320, 9321, 9322, 9323, 9324, 9325, 9326, 9327, 9328, 9329, 9330, 9331, 9332, 9333,
       9334, 9335, 9336, 9337, 9338, 9339, 9340, 9341, 9342, 9343, 9344, 9345, 9346, 9347, 9348, 9349, 9350, 9351, 9352,
       9353, 9354, 9355, 9356, 9357, 9358, 9359, 9360, 9361, 9362, 9363, 9364, 9365, 9366, 9367, 9368, 9369, 9370, 9371,
       9372, 9373, 9374, 9375, 9376, 9377, 9378, 9379, 9380, 9381, 9382, 9383, 9384, 9385, 9386, 9387, 9388, 9389, 9390,
       9391, 9392, 9393, 9394, 9395, 9396, 9397, 9398, 9399, 9400, 9401, 9402, 9403, 9404, 9405, 9406, 9407, 9408, 9409,
       9410, 9411, 9412, 9413, 9414, 9415, 9416, 9417, 9418, 9419, 9420, 9421, 9422, 9423, 9424, 9425, 9426, 9427, 9428,
       9429, 9430, 9431, 9432, 9433, 9434, 9435, 9436, 9437, 9438, 9439, 9440, 9441, 9442, 9443, 9444, 9445, 9446, 9447,
       9448, 9449, 9450, 9451, 9452, 9453, 9454, 9455, 9456, 9457, 9458, 9459, 9460, 9461, 9462, 9463, 9464, 9465, 9466,
       9467, 9468, 9469, 9470, 9471, 9472, 9473, 9474, 9475, 9476, 9477, 9478, 9479, 9480, 9481, 9482, 9483, 9484, 9485,
       9486, 9487, 9488, 9489, 9490, 9491, 9492, 9493, 9494, 9495, 9496, 9497, 9498, 9499, 9500, 9501, 9502, 9503, 9504,
       9505, 9506, 9507, 9508, 9509, 9510, 9511, 9512, 9513, 9514, 9515, 9516, 9517, 9518, 9519, 9520, 9521, 9522, 9523,
       9524, 9525, 9526, 9527, 9528, 9529, 9530, 9531, 9532, 9533, 9534, 9535, 9536, 9537, 9538, 9539, 9540, 9541, 9542,
       9543, 9544, 9545, 9546, 9547, 9548, 9549, 9550, 9551, 9552, 9553, 9554, 9555, 9556, 9557, 9558, 9559, 9560, 9561,
       9562, 9563, 9564, 9565, 9566, 9567, 9568, 9569, 9570, 9571, 9572, 9573, 9574, 9575, 9576, 9577, 9578, 9579, 9580,
       9581, 9582, 9583, 9584, 9585, 9586, 9587, 9588, 9589, 9590, 9591, 9592, 9593, 9594, 9595, 9596, 9597, 9598, 9599,
       9600, 9601, 9602, 9603, 9604, 9605, 9606, 9607, 9608, 9609, 9610, 9611, 9612, 9613, 9614, 9615, 9616, 9617, 9618,
       9619, 9620, 9621, 9622, 9623, 9624, 9625, 9626, 9627, 9628, 9629, 9630, 9631, 9632, 9633, 9634, 9635, 9636, 9637,
       9638, 9639, 9640, 9641, 9642, 9643, 9644, 9645, 9646, 9647, 9648, 9649, 9650, 9651, 9652, 9653, 9654, 9655, 9656,
       9657, 9658, 9659, 9660, 9661, 9662, 9663, 9664, 9665, 9666, 9667, 9668, 9669, 9670, 9671, 9672, 9673, 9674, 9675,
       9676, 9677, 9678, 9679, 9680, 9681, 9682, 9683, 9684, 9685, 9686, 9687, 9688, 9689, 9690, 9691, 9692, 9693, 9694,
       9695, 9696, 9697, 9698, 9699, 9700, 9701, 9702, 9703, 9704, 9705, 9706, 9707, 9708, 9709, 9710, 9711, 9712, 9713,
       9714, 9715, 9716, 9717, 9718, 9719, 9720, 9721, 9722, 9723, 9724, 9725, 9726, 9727, 9728, 9729, 9730, 9731, 9732,
       9733, 9734, 9735, 9736, 9737, 9738, 9739, 9740, 9741, 9742, 9743, 9744, 9745, 9746, 9747, 9748, 9749, 9750, 9751,
       9752, 9753, 9754, 9755, 9756, 9757, 9758, 9759, 9760, 9761, 9762, 9763, 9764, 9765, 9766, 9767, 9768, 9769, 9770,
       9771, 9772, 9773, 9774, 9775, 9776, 9777, 9778, 9779, 9780, 9781, 9782, 9783, 9784, 9785, 9786, 9787, 9788, 9789,
       9790, 9791, 9792, 9793, 9794, 9795, 9796, 9797, 9798, 9799, 9800, 9801, 9802, 9803, 9804, 9805, 9806, 9807, 9808,
       9809, 9810, 9811, 9812, 9813, 9814, 9815, 9816, 9817, 9818, 9819, 9820, 9821, 9822, 9823, 9824, 9825, 9826, 9827,
       9828, 9829, 9830, 9831, 9832, 9833, 9834, 9835, 9836, 9837, 9838, 9839, 9840, 9841, 9842, 9843, 9844, 9845, 9846,
       9847, 9848, 9849, 9850, 9851, 9852, 9853, 9854, 9855, 9856, 9857, 9858, 9859, 9860, 9861, 9862, 9863, 9864, 9865,
       9866, 9867, 9868, 9869, 9870, 9871, 9872, 9873, 9874, 9875, 9876, 9877, 9878, 9879, 9880, 9881, 9882, 9883, 9884,
       9885, 9886, 9887, 9888, 9889, 9890, 9891, 9892, 9893, 9894, 9895, 9896, 9897, 9898, 9899, 9900, 9901, 9902, 9903,
       9904, 9905, 9906, 9907, 9908, 9909, 9910, 9911, 9912, 9913, 9914, 9915, 9916, 9917, 9918, 9919, 9920, 9921, 9922,
       9923, 9924, 9925, 9926, 9927, 9928, 9929, 9930, 9931, 9932, 9933, 9934, 9935, 9936, 9937, 9938, 9939, 9940, 9941,
       9942, 9943, 9944, 9945, 9946, 9947, 9948, 9949, 9950, 9951, 9952, 9953, 9954, 9955, 9956, 9957, 9958, 9959, 9960,
       9961, 9962, 9963, 9964, 9965, 9966, 9967, 9968, 9969, 9970, 9971, 9972, 9973, 9974, 9975, 9976, 9977, 9978, 9979,
       9980, 9981, 9982, 9983, 9984, 9985, 9986, 9987, 9988, 9989, 9990, 9991, 9992, 9993, 9994, 9995, 9996, 9997, 9998,
       9999)
;;
-- STR-006: 2000-branch UNION ALL
SELECT COUNT(*)
FROM (SELECT 0 AS x
      UNION ALL
      SELECT 1 AS x
      UNION ALL
      SELECT 2 AS x
      UNION ALL
      SELECT 3 AS x
      UNION ALL
      SELECT 4 AS x
      UNION ALL
      SELECT 5 AS x
      UNION ALL
      SELECT 6 AS x
      UNION ALL
      SELECT 7 AS x
      UNION ALL
      SELECT 8 AS x
      UNION ALL
      SELECT 9 AS x
      UNION ALL
      SELECT 10 AS x
      UNION ALL
      SELECT 11 AS x
      UNION ALL
      SELECT 12 AS x
      UNION ALL
      SELECT 13 AS x
      UNION ALL
      SELECT 14 AS x
      UNION ALL
      SELECT 15 AS x
      UNION ALL
      SELECT 16 AS x
      UNION ALL
      SELECT 17 AS x
      UNION ALL
      SELECT 18 AS x
      UNION ALL
      SELECT 19 AS x
      UNION ALL
      SELECT 20 AS x
      UNION ALL
      SELECT 21 AS x
      UNION ALL
      SELECT 22 AS x
      UNION ALL
      SELECT 23 AS x
      UNION ALL
      SELECT 24 AS x
      UNION ALL
      SELECT 25 AS x
      UNION ALL
      SELECT 26 AS x
      UNION ALL
      SELECT 27 AS x
      UNION ALL
      SELECT 28 AS x
      UNION ALL
      SELECT 29 AS x
      UNION ALL
      SELECT 30 AS x
      UNION ALL
      SELECT 31 AS x
      UNION ALL
      SELECT 32 AS x
      UNION ALL
      SELECT 33 AS x
      UNION ALL
      SELECT 34 AS x
      UNION ALL
      SELECT 35 AS x
      UNION ALL
      SELECT 36 AS x
      UNION ALL
      SELECT 37 AS x
      UNION ALL
      SELECT 38 AS x
      UNION ALL
      SELECT 39 AS x
      UNION ALL
      SELECT 40 AS x
      UNION ALL
      SELECT 41 AS x
      UNION ALL
      SELECT 42 AS x
      UNION ALL
      SELECT 43 AS x
      UNION ALL
      SELECT 44 AS x
      UNION ALL
      SELECT 45 AS x
      UNION ALL
      SELECT 46 AS x
      UNION ALL
      SELECT 47 AS x
      UNION ALL
      SELECT 48 AS x
      UNION ALL
      SELECT 49 AS x
      UNION ALL
      SELECT 50 AS x
      UNION ALL
      SELECT 51 AS x
      UNION ALL
      SELECT 52 AS x
      UNION ALL
      SELECT 53 AS x
      UNION ALL
      SELECT 54 AS x
      UNION ALL
      SELECT 55 AS x
      UNION ALL
      SELECT 56 AS x
      UNION ALL
      SELECT 57 AS x
      UNION ALL
      SELECT 58 AS x
      UNION ALL
      SELECT 59 AS x
      UNION ALL
      SELECT 60 AS x
      UNION ALL
      SELECT 61 AS x
      UNION ALL
      SELECT 62 AS x
      UNION ALL
      SELECT 63 AS x
      UNION ALL
      SELECT 64 AS x
      UNION ALL
      SELECT 65 AS x
      UNION ALL
      SELECT 66 AS x
      UNION ALL
      SELECT 67 AS x
      UNION ALL
      SELECT 68 AS x
      UNION ALL
      SELECT 69 AS x
      UNION ALL
      SELECT 70 AS x
      UNION ALL
      SELECT 71 AS x
      UNION ALL
      SELECT 72 AS x
      UNION ALL
      SELECT 73 AS x
      UNION ALL
      SELECT 74 AS x
      UNION ALL
      SELECT 75 AS x
      UNION ALL
      SELECT 76 AS x
      UNION ALL
      SELECT 77 AS x
      UNION ALL
      SELECT 78 AS x
      UNION ALL
      SELECT 79 AS x
      UNION ALL
      SELECT 80 AS x
      UNION ALL
      SELECT 81 AS x
      UNION ALL
      SELECT 82 AS x
      UNION ALL
      SELECT 83 AS x
      UNION ALL
      SELECT 84 AS x
      UNION ALL
      SELECT 85 AS x
      UNION ALL
      SELECT 86 AS x
      UNION ALL
      SELECT 87 AS x
      UNION ALL
      SELECT 88 AS x
      UNION ALL
      SELECT 89 AS x
      UNION ALL
      SELECT 90 AS x
      UNION ALL
      SELECT 91 AS x
      UNION ALL
      SELECT 92 AS x
      UNION ALL
      SELECT 93 AS x
      UNION ALL
      SELECT 94 AS x
      UNION ALL
      SELECT 95 AS x
      UNION ALL
      SELECT 96 AS x
      UNION ALL
      SELECT 97 AS x
      UNION ALL
      SELECT 98 AS x
      UNION ALL
      SELECT 99 AS x
      UNION ALL
      SELECT 100 AS x
      UNION ALL
      SELECT 101 AS x
      UNION ALL
      SELECT 102 AS x
      UNION ALL
      SELECT 103 AS x
      UNION ALL
      SELECT 104 AS x
      UNION ALL
      SELECT 105 AS x
      UNION ALL
      SELECT 106 AS x
      UNION ALL
      SELECT 107 AS x
      UNION ALL
      SELECT 108 AS x
      UNION ALL
      SELECT 109 AS x
      UNION ALL
      SELECT 110 AS x
      UNION ALL
      SELECT 111 AS x
      UNION ALL
      SELECT 112 AS x
      UNION ALL
      SELECT 113 AS x
      UNION ALL
      SELECT 114 AS x
      UNION ALL
      SELECT 115 AS x
      UNION ALL
      SELECT 116 AS x
      UNION ALL
      SELECT 117 AS x
      UNION ALL
      SELECT 118 AS x
      UNION ALL
      SELECT 119 AS x
      UNION ALL
      SELECT 120 AS x
      UNION ALL
      SELECT 121 AS x
      UNION ALL
      SELECT 122 AS x
      UNION ALL
      SELECT 123 AS x
      UNION ALL
      SELECT 124 AS x
      UNION ALL
      SELECT 125 AS x
      UNION ALL
      SELECT 126 AS x
      UNION ALL
      SELECT 127 AS x
      UNION ALL
      SELECT 128 AS x
      UNION ALL
      SELECT 129 AS x
      UNION ALL
      SELECT 130 AS x
      UNION ALL
      SELECT 131 AS x
      UNION ALL
      SELECT 132 AS x
      UNION ALL
      SELECT 133 AS x
      UNION ALL
      SELECT 134 AS x
      UNION ALL
      SELECT 135 AS x
      UNION ALL
      SELECT 136 AS x
      UNION ALL
      SELECT 137 AS x
      UNION ALL
      SELECT 138 AS x
      UNION ALL
      SELECT 139 AS x
      UNION ALL
      SELECT 140 AS x
      UNION ALL
      SELECT 141 AS x
      UNION ALL
      SELECT 142 AS x
      UNION ALL
      SELECT 143 AS x
      UNION ALL
      SELECT 144 AS x
      UNION ALL
      SELECT 145 AS x
      UNION ALL
      SELECT 146 AS x
      UNION ALL
      SELECT 147 AS x
      UNION ALL
      SELECT 148 AS x
      UNION ALL
      SELECT 149 AS x
      UNION ALL
      SELECT 150 AS x
      UNION ALL
      SELECT 151 AS x
      UNION ALL
      SELECT 152 AS x
      UNION ALL
      SELECT 153 AS x
      UNION ALL
      SELECT 154 AS x
      UNION ALL
      SELECT 155 AS x
      UNION ALL
      SELECT 156 AS x
      UNION ALL
      SELECT 157 AS x
      UNION ALL
      SELECT 158 AS x
      UNION ALL
      SELECT 159 AS x
      UNION ALL
      SELECT 160 AS x
      UNION ALL
      SELECT 161 AS x
      UNION ALL
      SELECT 162 AS x
      UNION ALL
      SELECT 163 AS x
      UNION ALL
      SELECT 164 AS x
      UNION ALL
      SELECT 165 AS x
      UNION ALL
      SELECT 166 AS x
      UNION ALL
      SELECT 167 AS x
      UNION ALL
      SELECT 168 AS x
      UNION ALL
      SELECT 169 AS x
      UNION ALL
      SELECT 170 AS x
      UNION ALL
      SELECT 171 AS x
      UNION ALL
      SELECT 172 AS x
      UNION ALL
      SELECT 173 AS x
      UNION ALL
      SELECT 174 AS x
      UNION ALL
      SELECT 175 AS x
      UNION ALL
      SELECT 176 AS x
      UNION ALL
      SELECT 177 AS x
      UNION ALL
      SELECT 178 AS x
      UNION ALL
      SELECT 179 AS x
      UNION ALL
      SELECT 180 AS x
      UNION ALL
      SELECT 181 AS x
      UNION ALL
      SELECT 182 AS x
      UNION ALL
      SELECT 183 AS x
      UNION ALL
      SELECT 184 AS x
      UNION ALL
      SELECT 185 AS x
      UNION ALL
      SELECT 186 AS x
      UNION ALL
      SELECT 187 AS x
      UNION ALL
      SELECT 188 AS x
      UNION ALL
      SELECT 189 AS x
      UNION ALL
      SELECT 190 AS x
      UNION ALL
      SELECT 191 AS x
      UNION ALL
      SELECT 192 AS x
      UNION ALL
      SELECT 193 AS x
      UNION ALL
      SELECT 194 AS x
      UNION ALL
      SELECT 195 AS x
      UNION ALL
      SELECT 196 AS x
      UNION ALL
      SELECT 197 AS x
      UNION ALL
      SELECT 198 AS x
      UNION ALL
      SELECT 199 AS x
      UNION ALL
      SELECT 200 AS x
      UNION ALL
      SELECT 201 AS x
      UNION ALL
      SELECT 202 AS x
      UNION ALL
      SELECT 203 AS x
      UNION ALL
      SELECT 204 AS x
      UNION ALL
      SELECT 205 AS x
      UNION ALL
      SELECT 206 AS x
      UNION ALL
      SELECT 207 AS x
      UNION ALL
      SELECT 208 AS x
      UNION ALL
      SELECT 209 AS x
      UNION ALL
      SELECT 210 AS x
      UNION ALL
      SELECT 211 AS x
      UNION ALL
      SELECT 212 AS x
      UNION ALL
      SELECT 213 AS x
      UNION ALL
      SELECT 214 AS x
      UNION ALL
      SELECT 215 AS x
      UNION ALL
      SELECT 216 AS x
      UNION ALL
      SELECT 217 AS x
      UNION ALL
      SELECT 218 AS x
      UNION ALL
      SELECT 219 AS x
      UNION ALL
      SELECT 220 AS x
      UNION ALL
      SELECT 221 AS x
      UNION ALL
      SELECT 222 AS x
      UNION ALL
      SELECT 223 AS x
      UNION ALL
      SELECT 224 AS x
      UNION ALL
      SELECT 225 AS x
      UNION ALL
      SELECT 226 AS x
      UNION ALL
      SELECT 227 AS x
      UNION ALL
      SELECT 228 AS x
      UNION ALL
      SELECT 229 AS x
      UNION ALL
      SELECT 230 AS x
      UNION ALL
      SELECT 231 AS x
      UNION ALL
      SELECT 232 AS x
      UNION ALL
      SELECT 233 AS x
      UNION ALL
      SELECT 234 AS x
      UNION ALL
      SELECT 235 AS x
      UNION ALL
      SELECT 236 AS x
      UNION ALL
      SELECT 237 AS x
      UNION ALL
      SELECT 238 AS x
      UNION ALL
      SELECT 239 AS x
      UNION ALL
      SELECT 240 AS x
      UNION ALL
      SELECT 241 AS x
      UNION ALL
      SELECT 242 AS x
      UNION ALL
      SELECT 243 AS x
      UNION ALL
      SELECT 244 AS x
      UNION ALL
      SELECT 245 AS x
      UNION ALL
      SELECT 246 AS x
      UNION ALL
      SELECT 247 AS x
      UNION ALL
      SELECT 248 AS x
      UNION ALL
      SELECT 249 AS x
      UNION ALL
      SELECT 250 AS x
      UNION ALL
      SELECT 251 AS x
      UNION ALL
      SELECT 252 AS x
      UNION ALL
      SELECT 253 AS x
      UNION ALL
      SELECT 254 AS x
      UNION ALL
      SELECT 255 AS x
      UNION ALL
      SELECT 256 AS x
      UNION ALL
      SELECT 257 AS x
      UNION ALL
      SELECT 258 AS x
      UNION ALL
      SELECT 259 AS x
      UNION ALL
      SELECT 260 AS x
      UNION ALL
      SELECT 261 AS x
      UNION ALL
      SELECT 262 AS x
      UNION ALL
      SELECT 263 AS x
      UNION ALL
      SELECT 264 AS x
      UNION ALL
      SELECT 265 AS x
      UNION ALL
      SELECT 266 AS x
      UNION ALL
      SELECT 267 AS x
      UNION ALL
      SELECT 268 AS x
      UNION ALL
      SELECT 269 AS x
      UNION ALL
      SELECT 270 AS x
      UNION ALL
      SELECT 271 AS x
      UNION ALL
      SELECT 272 AS x
      UNION ALL
      SELECT 273 AS x
      UNION ALL
      SELECT 274 AS x
      UNION ALL
      SELECT 275 AS x
      UNION ALL
      SELECT 276 AS x
      UNION ALL
      SELECT 277 AS x
      UNION ALL
      SELECT 278 AS x
      UNION ALL
      SELECT 279 AS x
      UNION ALL
      SELECT 280 AS x
      UNION ALL
      SELECT 281 AS x
      UNION ALL
      SELECT 282 AS x
      UNION ALL
      SELECT 283 AS x
      UNION ALL
      SELECT 284 AS x
      UNION ALL
      SELECT 285 AS x
      UNION ALL
      SELECT 286 AS x
      UNION ALL
      SELECT 287 AS x
      UNION ALL
      SELECT 288 AS x
      UNION ALL
      SELECT 289 AS x
      UNION ALL
      SELECT 290 AS x
      UNION ALL
      SELECT 291 AS x
      UNION ALL
      SELECT 292 AS x
      UNION ALL
      SELECT 293 AS x
      UNION ALL
      SELECT 294 AS x
      UNION ALL
      SELECT 295 AS x
      UNION ALL
      SELECT 296 AS x
      UNION ALL
      SELECT 297 AS x
      UNION ALL
      SELECT 298 AS x
      UNION ALL
      SELECT 299 AS x
      UNION ALL
      SELECT 300 AS x
      UNION ALL
      SELECT 301 AS x
      UNION ALL
      SELECT 302 AS x
      UNION ALL
      SELECT 303 AS x
      UNION ALL
      SELECT 304 AS x
      UNION ALL
      SELECT 305 AS x
      UNION ALL
      SELECT 306 AS x
      UNION ALL
      SELECT 307 AS x
      UNION ALL
      SELECT 308 AS x
      UNION ALL
      SELECT 309 AS x
      UNION ALL
      SELECT 310 AS x
      UNION ALL
      SELECT 311 AS x
      UNION ALL
      SELECT 312 AS x
      UNION ALL
      SELECT 313 AS x
      UNION ALL
      SELECT 314 AS x
      UNION ALL
      SELECT 315 AS x
      UNION ALL
      SELECT 316 AS x
      UNION ALL
      SELECT 317 AS x
      UNION ALL
      SELECT 318 AS x
      UNION ALL
      SELECT 319 AS x
      UNION ALL
      SELECT 320 AS x
      UNION ALL
      SELECT 321 AS x
      UNION ALL
      SELECT 322 AS x
      UNION ALL
      SELECT 323 AS x
      UNION ALL
      SELECT 324 AS x
      UNION ALL
      SELECT 325 AS x
      UNION ALL
      SELECT 326 AS x
      UNION ALL
      SELECT 327 AS x
      UNION ALL
      SELECT 328 AS x
      UNION ALL
      SELECT 329 AS x
      UNION ALL
      SELECT 330 AS x
      UNION ALL
      SELECT 331 AS x
      UNION ALL
      SELECT 332 AS x
      UNION ALL
      SELECT 333 AS x
      UNION ALL
      SELECT 334 AS x
      UNION ALL
      SELECT 335 AS x
      UNION ALL
      SELECT 336 AS x
      UNION ALL
      SELECT 337 AS x
      UNION ALL
      SELECT 338 AS x
      UNION ALL
      SELECT 339 AS x
      UNION ALL
      SELECT 340 AS x
      UNION ALL
      SELECT 341 AS x
      UNION ALL
      SELECT 342 AS x
      UNION ALL
      SELECT 343 AS x
      UNION ALL
      SELECT 344 AS x
      UNION ALL
      SELECT 345 AS x
      UNION ALL
      SELECT 346 AS x
      UNION ALL
      SELECT 347 AS x
      UNION ALL
      SELECT 348 AS x
      UNION ALL
      SELECT 349 AS x
      UNION ALL
      SELECT 350 AS x
      UNION ALL
      SELECT 351 AS x
      UNION ALL
      SELECT 352 AS x
      UNION ALL
      SELECT 353 AS x
      UNION ALL
      SELECT 354 AS x
      UNION ALL
      SELECT 355 AS x
      UNION ALL
      SELECT 356 AS x
      UNION ALL
      SELECT 357 AS x
      UNION ALL
      SELECT 358 AS x
      UNION ALL
      SELECT 359 AS x
      UNION ALL
      SELECT 360 AS x
      UNION ALL
      SELECT 361 AS x
      UNION ALL
      SELECT 362 AS x
      UNION ALL
      SELECT 363 AS x
      UNION ALL
      SELECT 364 AS x
      UNION ALL
      SELECT 365 AS x
      UNION ALL
      SELECT 366 AS x
      UNION ALL
      SELECT 367 AS x
      UNION ALL
      SELECT 368 AS x
      UNION ALL
      SELECT 369 AS x
      UNION ALL
      SELECT 370 AS x
      UNION ALL
      SELECT 371 AS x
      UNION ALL
      SELECT 372 AS x
      UNION ALL
      SELECT 373 AS x
      UNION ALL
      SELECT 374 AS x
      UNION ALL
      SELECT 375 AS x
      UNION ALL
      SELECT 376 AS x
      UNION ALL
      SELECT 377 AS x
      UNION ALL
      SELECT 378 AS x
      UNION ALL
      SELECT 379 AS x
      UNION ALL
      SELECT 380 AS x
      UNION ALL
      SELECT 381 AS x
      UNION ALL
      SELECT 382 AS x
      UNION ALL
      SELECT 383 AS x
      UNION ALL
      SELECT 384 AS x
      UNION ALL
      SELECT 385 AS x
      UNION ALL
      SELECT 386 AS x
      UNION ALL
      SELECT 387 AS x
      UNION ALL
      SELECT 388 AS x
      UNION ALL
      SELECT 389 AS x
      UNION ALL
      SELECT 390 AS x
      UNION ALL
      SELECT 391 AS x
      UNION ALL
      SELECT 392 AS x
      UNION ALL
      SELECT 393 AS x
      UNION ALL
      SELECT 394 AS x
      UNION ALL
      SELECT 395 AS x
      UNION ALL
      SELECT 396 AS x
      UNION ALL
      SELECT 397 AS x
      UNION ALL
      SELECT 398 AS x
      UNION ALL
      SELECT 399 AS x
      UNION ALL
      SELECT 400 AS x
      UNION ALL
      SELECT 401 AS x
      UNION ALL
      SELECT 402 AS x
      UNION ALL
      SELECT 403 AS x
      UNION ALL
      SELECT 404 AS x
      UNION ALL
      SELECT 405 AS x
      UNION ALL
      SELECT 406 AS x
      UNION ALL
      SELECT 407 AS x
      UNION ALL
      SELECT 408 AS x
      UNION ALL
      SELECT 409 AS x
      UNION ALL
      SELECT 410 AS x
      UNION ALL
      SELECT 411 AS x
      UNION ALL
      SELECT 412 AS x
      UNION ALL
      SELECT 413 AS x
      UNION ALL
      SELECT 414 AS x
      UNION ALL
      SELECT 415 AS x
      UNION ALL
      SELECT 416 AS x
      UNION ALL
      SELECT 417 AS x
      UNION ALL
      SELECT 418 AS x
      UNION ALL
      SELECT 419 AS x
      UNION ALL
      SELECT 420 AS x
      UNION ALL
      SELECT 421 AS x
      UNION ALL
      SELECT 422 AS x
      UNION ALL
      SELECT 423 AS x
      UNION ALL
      SELECT 424 AS x
      UNION ALL
      SELECT 425 AS x
      UNION ALL
      SELECT 426 AS x
      UNION ALL
      SELECT 427 AS x
      UNION ALL
      SELECT 428 AS x
      UNION ALL
      SELECT 429 AS x
      UNION ALL
      SELECT 430 AS x
      UNION ALL
      SELECT 431 AS x
      UNION ALL
      SELECT 432 AS x
      UNION ALL
      SELECT 433 AS x
      UNION ALL
      SELECT 434 AS x
      UNION ALL
      SELECT 435 AS x
      UNION ALL
      SELECT 436 AS x
      UNION ALL
      SELECT 437 AS x
      UNION ALL
      SELECT 438 AS x
      UNION ALL
      SELECT 439 AS x
      UNION ALL
      SELECT 440 AS x
      UNION ALL
      SELECT 441 AS x
      UNION ALL
      SELECT 442 AS x
      UNION ALL
      SELECT 443 AS x
      UNION ALL
      SELECT 444 AS x
      UNION ALL
      SELECT 445 AS x
      UNION ALL
      SELECT 446 AS x
      UNION ALL
      SELECT 447 AS x
      UNION ALL
      SELECT 448 AS x
      UNION ALL
      SELECT 449 AS x
      UNION ALL
      SELECT 450 AS x
      UNION ALL
      SELECT 451 AS x
      UNION ALL
      SELECT 452 AS x
      UNION ALL
      SELECT 453 AS x
      UNION ALL
      SELECT 454 AS x
      UNION ALL
      SELECT 455 AS x
      UNION ALL
      SELECT 456 AS x
      UNION ALL
      SELECT 457 AS x
      UNION ALL
      SELECT 458 AS x
      UNION ALL
      SELECT 459 AS x
      UNION ALL
      SELECT 460 AS x
      UNION ALL
      SELECT 461 AS x
      UNION ALL
      SELECT 462 AS x
      UNION ALL
      SELECT 463 AS x
      UNION ALL
      SELECT 464 AS x
      UNION ALL
      SELECT 465 AS x
      UNION ALL
      SELECT 466 AS x
      UNION ALL
      SELECT 467 AS x
      UNION ALL
      SELECT 468 AS x
      UNION ALL
      SELECT 469 AS x
      UNION ALL
      SELECT 470 AS x
      UNION ALL
      SELECT 471 AS x
      UNION ALL
      SELECT 472 AS x
      UNION ALL
      SELECT 473 AS x
      UNION ALL
      SELECT 474 AS x
      UNION ALL
      SELECT 475 AS x
      UNION ALL
      SELECT 476 AS x
      UNION ALL
      SELECT 477 AS x
      UNION ALL
      SELECT 478 AS x
      UNION ALL
      SELECT 479 AS x
      UNION ALL
      SELECT 480 AS x
      UNION ALL
      SELECT 481 AS x
      UNION ALL
      SELECT 482 AS x
      UNION ALL
      SELECT 483 AS x
      UNION ALL
      SELECT 484 AS x
      UNION ALL
      SELECT 485 AS x
      UNION ALL
      SELECT 486 AS x
      UNION ALL
      SELECT 487 AS x
      UNION ALL
      SELECT 488 AS x
      UNION ALL
      SELECT 489 AS x
      UNION ALL
      SELECT 490 AS x
      UNION ALL
      SELECT 491 AS x
      UNION ALL
      SELECT 492 AS x
      UNION ALL
      SELECT 493 AS x
      UNION ALL
      SELECT 494 AS x
      UNION ALL
      SELECT 495 AS x
      UNION ALL
      SELECT 496 AS x
      UNION ALL
      SELECT 497 AS x
      UNION ALL
      SELECT 498 AS x
      UNION ALL
      SELECT 499 AS x
      UNION ALL
      SELECT 500 AS x
      UNION ALL
      SELECT 501 AS x
      UNION ALL
      SELECT 502 AS x
      UNION ALL
      SELECT 503 AS x
      UNION ALL
      SELECT 504 AS x
      UNION ALL
      SELECT 505 AS x
      UNION ALL
      SELECT 506 AS x
      UNION ALL
      SELECT 507 AS x
      UNION ALL
      SELECT 508 AS x
      UNION ALL
      SELECT 509 AS x
      UNION ALL
      SELECT 510 AS x
      UNION ALL
      SELECT 511 AS x
      UNION ALL
      SELECT 512 AS x
      UNION ALL
      SELECT 513 AS x
      UNION ALL
      SELECT 514 AS x
      UNION ALL
      SELECT 515 AS x
      UNION ALL
      SELECT 516 AS x
      UNION ALL
      SELECT 517 AS x
      UNION ALL
      SELECT 518 AS x
      UNION ALL
      SELECT 519 AS x
      UNION ALL
      SELECT 520 AS x
      UNION ALL
      SELECT 521 AS x
      UNION ALL
      SELECT 522 AS x
      UNION ALL
      SELECT 523 AS x
      UNION ALL
      SELECT 524 AS x
      UNION ALL
      SELECT 525 AS x
      UNION ALL
      SELECT 526 AS x
      UNION ALL
      SELECT 527 AS x
      UNION ALL
      SELECT 528 AS x
      UNION ALL
      SELECT 529 AS x
      UNION ALL
      SELECT 530 AS x
      UNION ALL
      SELECT 531 AS x
      UNION ALL
      SELECT 532 AS x
      UNION ALL
      SELECT 533 AS x
      UNION ALL
      SELECT 534 AS x
      UNION ALL
      SELECT 535 AS x
      UNION ALL
      SELECT 536 AS x
      UNION ALL
      SELECT 537 AS x
      UNION ALL
      SELECT 538 AS x
      UNION ALL
      SELECT 539 AS x
      UNION ALL
      SELECT 540 AS x
      UNION ALL
      SELECT 541 AS x
      UNION ALL
      SELECT 542 AS x
      UNION ALL
      SELECT 543 AS x
      UNION ALL
      SELECT 544 AS x
      UNION ALL
      SELECT 545 AS x
      UNION ALL
      SELECT 546 AS x
      UNION ALL
      SELECT 547 AS x
      UNION ALL
      SELECT 548 AS x
      UNION ALL
      SELECT 549 AS x
      UNION ALL
      SELECT 550 AS x
      UNION ALL
      SELECT 551 AS x
      UNION ALL
      SELECT 552 AS x
      UNION ALL
      SELECT 553 AS x
      UNION ALL
      SELECT 554 AS x
      UNION ALL
      SELECT 555 AS x
      UNION ALL
      SELECT 556 AS x
      UNION ALL
      SELECT 557 AS x
      UNION ALL
      SELECT 558 AS x
      UNION ALL
      SELECT 559 AS x
      UNION ALL
      SELECT 560 AS x
      UNION ALL
      SELECT 561 AS x
      UNION ALL
      SELECT 562 AS x
      UNION ALL
      SELECT 563 AS x
      UNION ALL
      SELECT 564 AS x
      UNION ALL
      SELECT 565 AS x
      UNION ALL
      SELECT 566 AS x
      UNION ALL
      SELECT 567 AS x
      UNION ALL
      SELECT 568 AS x
      UNION ALL
      SELECT 569 AS x
      UNION ALL
      SELECT 570 AS x
      UNION ALL
      SELECT 571 AS x
      UNION ALL
      SELECT 572 AS x
      UNION ALL
      SELECT 573 AS x
      UNION ALL
      SELECT 574 AS x
      UNION ALL
      SELECT 575 AS x
      UNION ALL
      SELECT 576 AS x
      UNION ALL
      SELECT 577 AS x
      UNION ALL
      SELECT 578 AS x
      UNION ALL
      SELECT 579 AS x
      UNION ALL
      SELECT 580 AS x
      UNION ALL
      SELECT 581 AS x
      UNION ALL
      SELECT 582 AS x
      UNION ALL
      SELECT 583 AS x
      UNION ALL
      SELECT 584 AS x
      UNION ALL
      SELECT 585 AS x
      UNION ALL
      SELECT 586 AS x
      UNION ALL
      SELECT 587 AS x
      UNION ALL
      SELECT 588 AS x
      UNION ALL
      SELECT 589 AS x
      UNION ALL
      SELECT 590 AS x
      UNION ALL
      SELECT 591 AS x
      UNION ALL
      SELECT 592 AS x
      UNION ALL
      SELECT 593 AS x
      UNION ALL
      SELECT 594 AS x
      UNION ALL
      SELECT 595 AS x
      UNION ALL
      SELECT 596 AS x
      UNION ALL
      SELECT 597 AS x
      UNION ALL
      SELECT 598 AS x
      UNION ALL
      SELECT 599 AS x
      UNION ALL
      SELECT 600 AS x
      UNION ALL
      SELECT 601 AS x
      UNION ALL
      SELECT 602 AS x
      UNION ALL
      SELECT 603 AS x
      UNION ALL
      SELECT 604 AS x
      UNION ALL
      SELECT 605 AS x
      UNION ALL
      SELECT 606 AS x
      UNION ALL
      SELECT 607 AS x
      UNION ALL
      SELECT 608 AS x
      UNION ALL
      SELECT 609 AS x
      UNION ALL
      SELECT 610 AS x
      UNION ALL
      SELECT 611 AS x
      UNION ALL
      SELECT 612 AS x
      UNION ALL
      SELECT 613 AS x
      UNION ALL
      SELECT 614 AS x
      UNION ALL
      SELECT 615 AS x
      UNION ALL
      SELECT 616 AS x
      UNION ALL
      SELECT 617 AS x
      UNION ALL
      SELECT 618 AS x
      UNION ALL
      SELECT 619 AS x
      UNION ALL
      SELECT 620 AS x
      UNION ALL
      SELECT 621 AS x
      UNION ALL
      SELECT 622 AS x
      UNION ALL
      SELECT 623 AS x
      UNION ALL
      SELECT 624 AS x
      UNION ALL
      SELECT 625 AS x
      UNION ALL
      SELECT 626 AS x
      UNION ALL
      SELECT 627 AS x
      UNION ALL
      SELECT 628 AS x
      UNION ALL
      SELECT 629 AS x
      UNION ALL
      SELECT 630 AS x
      UNION ALL
      SELECT 631 AS x
      UNION ALL
      SELECT 632 AS x
      UNION ALL
      SELECT 633 AS x
      UNION ALL
      SELECT 634 AS x
      UNION ALL
      SELECT 635 AS x
      UNION ALL
      SELECT 636 AS x
      UNION ALL
      SELECT 637 AS x
      UNION ALL
      SELECT 638 AS x
      UNION ALL
      SELECT 639 AS x
      UNION ALL
      SELECT 640 AS x
      UNION ALL
      SELECT 641 AS x
      UNION ALL
      SELECT 642 AS x
      UNION ALL
      SELECT 643 AS x
      UNION ALL
      SELECT 644 AS x
      UNION ALL
      SELECT 645 AS x
      UNION ALL
      SELECT 646 AS x
      UNION ALL
      SELECT 647 AS x
      UNION ALL
      SELECT 648 AS x
      UNION ALL
      SELECT 649 AS x
      UNION ALL
      SELECT 650 AS x
      UNION ALL
      SELECT 651 AS x
      UNION ALL
      SELECT 652 AS x
      UNION ALL
      SELECT 653 AS x
      UNION ALL
      SELECT 654 AS x
      UNION ALL
      SELECT 655 AS x
      UNION ALL
      SELECT 656 AS x
      UNION ALL
      SELECT 657 AS x
      UNION ALL
      SELECT 658 AS x
      UNION ALL
      SELECT 659 AS x
      UNION ALL
      SELECT 660 AS x
      UNION ALL
      SELECT 661 AS x
      UNION ALL
      SELECT 662 AS x
      UNION ALL
      SELECT 663 AS x
      UNION ALL
      SELECT 664 AS x
      UNION ALL
      SELECT 665 AS x
      UNION ALL
      SELECT 666 AS x
      UNION ALL
      SELECT 667 AS x
      UNION ALL
      SELECT 668 AS x
      UNION ALL
      SELECT 669 AS x
      UNION ALL
      SELECT 670 AS x
      UNION ALL
      SELECT 671 AS x
      UNION ALL
      SELECT 672 AS x
      UNION ALL
      SELECT 673 AS x
      UNION ALL
      SELECT 674 AS x
      UNION ALL
      SELECT 675 AS x
      UNION ALL
      SELECT 676 AS x
      UNION ALL
      SELECT 677 AS x
      UNION ALL
      SELECT 678 AS x
      UNION ALL
      SELECT 679 AS x
      UNION ALL
      SELECT 680 AS x
      UNION ALL
      SELECT 681 AS x
      UNION ALL
      SELECT 682 AS x
      UNION ALL
      SELECT 683 AS x
      UNION ALL
      SELECT 684 AS x
      UNION ALL
      SELECT 685 AS x
      UNION ALL
      SELECT 686 AS x
      UNION ALL
      SELECT 687 AS x
      UNION ALL
      SELECT 688 AS x
      UNION ALL
      SELECT 689 AS x
      UNION ALL
      SELECT 690 AS x
      UNION ALL
      SELECT 691 AS x
      UNION ALL
      SELECT 692 AS x
      UNION ALL
      SELECT 693 AS x
      UNION ALL
      SELECT 694 AS x
      UNION ALL
      SELECT 695 AS x
      UNION ALL
      SELECT 696 AS x
      UNION ALL
      SELECT 697 AS x
      UNION ALL
      SELECT 698 AS x
      UNION ALL
      SELECT 699 AS x
      UNION ALL
      SELECT 700 AS x
      UNION ALL
      SELECT 701 AS x
      UNION ALL
      SELECT 702 AS x
      UNION ALL
      SELECT 703 AS x
      UNION ALL
      SELECT 704 AS x
      UNION ALL
      SELECT 705 AS x
      UNION ALL
      SELECT 706 AS x
      UNION ALL
      SELECT 707 AS x
      UNION ALL
      SELECT 708 AS x
      UNION ALL
      SELECT 709 AS x
      UNION ALL
      SELECT 710 AS x
      UNION ALL
      SELECT 711 AS x
      UNION ALL
      SELECT 712 AS x
      UNION ALL
      SELECT 713 AS x
      UNION ALL
      SELECT 714 AS x
      UNION ALL
      SELECT 715 AS x
      UNION ALL
      SELECT 716 AS x
      UNION ALL
      SELECT 717 AS x
      UNION ALL
      SELECT 718 AS x
      UNION ALL
      SELECT 719 AS x
      UNION ALL
      SELECT 720 AS x
      UNION ALL
      SELECT 721 AS x
      UNION ALL
      SELECT 722 AS x
      UNION ALL
      SELECT 723 AS x
      UNION ALL
      SELECT 724 AS x
      UNION ALL
      SELECT 725 AS x
      UNION ALL
      SELECT 726 AS x
      UNION ALL
      SELECT 727 AS x
      UNION ALL
      SELECT 728 AS x
      UNION ALL
      SELECT 729 AS x
      UNION ALL
      SELECT 730 AS x
      UNION ALL
      SELECT 731 AS x
      UNION ALL
      SELECT 732 AS x
      UNION ALL
      SELECT 733 AS x
      UNION ALL
      SELECT 734 AS x
      UNION ALL
      SELECT 735 AS x
      UNION ALL
      SELECT 736 AS x
      UNION ALL
      SELECT 737 AS x
      UNION ALL
      SELECT 738 AS x
      UNION ALL
      SELECT 739 AS x
      UNION ALL
      SELECT 740 AS x
      UNION ALL
      SELECT 741 AS x
      UNION ALL
      SELECT 742 AS x
      UNION ALL
      SELECT 743 AS x
      UNION ALL
      SELECT 744 AS x
      UNION ALL
      SELECT 745 AS x
      UNION ALL
      SELECT 746 AS x
      UNION ALL
      SELECT 747 AS x
      UNION ALL
      SELECT 748 AS x
      UNION ALL
      SELECT 749 AS x
      UNION ALL
      SELECT 750 AS x
      UNION ALL
      SELECT 751 AS x
      UNION ALL
      SELECT 752 AS x
      UNION ALL
      SELECT 753 AS x
      UNION ALL
      SELECT 754 AS x
      UNION ALL
      SELECT 755 AS x
      UNION ALL
      SELECT 756 AS x
      UNION ALL
      SELECT 757 AS x
      UNION ALL
      SELECT 758 AS x
      UNION ALL
      SELECT 759 AS x
      UNION ALL
      SELECT 760 AS x
      UNION ALL
      SELECT 761 AS x
      UNION ALL
      SELECT 762 AS x
      UNION ALL
      SELECT 763 AS x
      UNION ALL
      SELECT 764 AS x
      UNION ALL
      SELECT 765 AS x
      UNION ALL
      SELECT 766 AS x
      UNION ALL
      SELECT 767 AS x
      UNION ALL
      SELECT 768 AS x
      UNION ALL
      SELECT 769 AS x
      UNION ALL
      SELECT 770 AS x
      UNION ALL
      SELECT 771 AS x
      UNION ALL
      SELECT 772 AS x
      UNION ALL
      SELECT 773 AS x
      UNION ALL
      SELECT 774 AS x
      UNION ALL
      SELECT 775 AS x
      UNION ALL
      SELECT 776 AS x
      UNION ALL
      SELECT 777 AS x
      UNION ALL
      SELECT 778 AS x
      UNION ALL
      SELECT 779 AS x
      UNION ALL
      SELECT 780 AS x
      UNION ALL
      SELECT 781 AS x
      UNION ALL
      SELECT 782 AS x
      UNION ALL
      SELECT 783 AS x
      UNION ALL
      SELECT 784 AS x
      UNION ALL
      SELECT 785 AS x
      UNION ALL
      SELECT 786 AS x
      UNION ALL
      SELECT 787 AS x
      UNION ALL
      SELECT 788 AS x
      UNION ALL
      SELECT 789 AS x
      UNION ALL
      SELECT 790 AS x
      UNION ALL
      SELECT 791 AS x
      UNION ALL
      SELECT 792 AS x
      UNION ALL
      SELECT 793 AS x
      UNION ALL
      SELECT 794 AS x
      UNION ALL
      SELECT 795 AS x
      UNION ALL
      SELECT 796 AS x
      UNION ALL
      SELECT 797 AS x
      UNION ALL
      SELECT 798 AS x
      UNION ALL
      SELECT 799 AS x
      UNION ALL
      SELECT 800 AS x
      UNION ALL
      SELECT 801 AS x
      UNION ALL
      SELECT 802 AS x
      UNION ALL
      SELECT 803 AS x
      UNION ALL
      SELECT 804 AS x
      UNION ALL
      SELECT 805 AS x
      UNION ALL
      SELECT 806 AS x
      UNION ALL
      SELECT 807 AS x
      UNION ALL
      SELECT 808 AS x
      UNION ALL
      SELECT 809 AS x
      UNION ALL
      SELECT 810 AS x
      UNION ALL
      SELECT 811 AS x
      UNION ALL
      SELECT 812 AS x
      UNION ALL
      SELECT 813 AS x
      UNION ALL
      SELECT 814 AS x
      UNION ALL
      SELECT 815 AS x
      UNION ALL
      SELECT 816 AS x
      UNION ALL
      SELECT 817 AS x
      UNION ALL
      SELECT 818 AS x
      UNION ALL
      SELECT 819 AS x
      UNION ALL
      SELECT 820 AS x
      UNION ALL
      SELECT 821 AS x
      UNION ALL
      SELECT 822 AS x
      UNION ALL
      SELECT 823 AS x
      UNION ALL
      SELECT 824 AS x
      UNION ALL
      SELECT 825 AS x
      UNION ALL
      SELECT 826 AS x
      UNION ALL
      SELECT 827 AS x
      UNION ALL
      SELECT 828 AS x
      UNION ALL
      SELECT 829 AS x
      UNION ALL
      SELECT 830 AS x
      UNION ALL
      SELECT 831 AS x
      UNION ALL
      SELECT 832 AS x
      UNION ALL
      SELECT 833 AS x
      UNION ALL
      SELECT 834 AS x
      UNION ALL
      SELECT 835 AS x
      UNION ALL
      SELECT 836 AS x
      UNION ALL
      SELECT 837 AS x
      UNION ALL
      SELECT 838 AS x
      UNION ALL
      SELECT 839 AS x
      UNION ALL
      SELECT 840 AS x
      UNION ALL
      SELECT 841 AS x
      UNION ALL
      SELECT 842 AS x
      UNION ALL
      SELECT 843 AS x
      UNION ALL
      SELECT 844 AS x
      UNION ALL
      SELECT 845 AS x
      UNION ALL
      SELECT 846 AS x
      UNION ALL
      SELECT 847 AS x
      UNION ALL
      SELECT 848 AS x
      UNION ALL
      SELECT 849 AS x
      UNION ALL
      SELECT 850 AS x
      UNION ALL
      SELECT 851 AS x
      UNION ALL
      SELECT 852 AS x
      UNION ALL
      SELECT 853 AS x
      UNION ALL
      SELECT 854 AS x
      UNION ALL
      SELECT 855 AS x
      UNION ALL
      SELECT 856 AS x
      UNION ALL
      SELECT 857 AS x
      UNION ALL
      SELECT 858 AS x
      UNION ALL
      SELECT 859 AS x
      UNION ALL
      SELECT 860 AS x
      UNION ALL
      SELECT 861 AS x
      UNION ALL
      SELECT 862 AS x
      UNION ALL
      SELECT 863 AS x
      UNION ALL
      SELECT 864 AS x
      UNION ALL
      SELECT 865 AS x
      UNION ALL
      SELECT 866 AS x
      UNION ALL
      SELECT 867 AS x
      UNION ALL
      SELECT 868 AS x
      UNION ALL
      SELECT 869 AS x
      UNION ALL
      SELECT 870 AS x
      UNION ALL
      SELECT 871 AS x
      UNION ALL
      SELECT 872 AS x
      UNION ALL
      SELECT 873 AS x
      UNION ALL
      SELECT 874 AS x
      UNION ALL
      SELECT 875 AS x
      UNION ALL
      SELECT 876 AS x
      UNION ALL
      SELECT 877 AS x
      UNION ALL
      SELECT 878 AS x
      UNION ALL
      SELECT 879 AS x
      UNION ALL
      SELECT 880 AS x
      UNION ALL
      SELECT 881 AS x
      UNION ALL
      SELECT 882 AS x
      UNION ALL
      SELECT 883 AS x
      UNION ALL
      SELECT 884 AS x
      UNION ALL
      SELECT 885 AS x
      UNION ALL
      SELECT 886 AS x
      UNION ALL
      SELECT 887 AS x
      UNION ALL
      SELECT 888 AS x
      UNION ALL
      SELECT 889 AS x
      UNION ALL
      SELECT 890 AS x
      UNION ALL
      SELECT 891 AS x
      UNION ALL
      SELECT 892 AS x
      UNION ALL
      SELECT 893 AS x
      UNION ALL
      SELECT 894 AS x
      UNION ALL
      SELECT 895 AS x
      UNION ALL
      SELECT 896 AS x
      UNION ALL
      SELECT 897 AS x
      UNION ALL
      SELECT 898 AS x
      UNION ALL
      SELECT 899 AS x
      UNION ALL
      SELECT 900 AS x
      UNION ALL
      SELECT 901 AS x
      UNION ALL
      SELECT 902 AS x
      UNION ALL
      SELECT 903 AS x
      UNION ALL
      SELECT 904 AS x
      UNION ALL
      SELECT 905 AS x
      UNION ALL
      SELECT 906 AS x
      UNION ALL
      SELECT 907 AS x
      UNION ALL
      SELECT 908 AS x
      UNION ALL
      SELECT 909 AS x
      UNION ALL
      SELECT 910 AS x
      UNION ALL
      SELECT 911 AS x
      UNION ALL
      SELECT 912 AS x
      UNION ALL
      SELECT 913 AS x
      UNION ALL
      SELECT 914 AS x
      UNION ALL
      SELECT 915 AS x
      UNION ALL
      SELECT 916 AS x
      UNION ALL
      SELECT 917 AS x
      UNION ALL
      SELECT 918 AS x
      UNION ALL
      SELECT 919 AS x
      UNION ALL
      SELECT 920 AS x
      UNION ALL
      SELECT 921 AS x
      UNION ALL
      SELECT 922 AS x
      UNION ALL
      SELECT 923 AS x
      UNION ALL
      SELECT 924 AS x
      UNION ALL
      SELECT 925 AS x
      UNION ALL
      SELECT 926 AS x
      UNION ALL
      SELECT 927 AS x
      UNION ALL
      SELECT 928 AS x
      UNION ALL
      SELECT 929 AS x
      UNION ALL
      SELECT 930 AS x
      UNION ALL
      SELECT 931 AS x
      UNION ALL
      SELECT 932 AS x
      UNION ALL
      SELECT 933 AS x
      UNION ALL
      SELECT 934 AS x
      UNION ALL
      SELECT 935 AS x
      UNION ALL
      SELECT 936 AS x
      UNION ALL
      SELECT 937 AS x
      UNION ALL
      SELECT 938 AS x
      UNION ALL
      SELECT 939 AS x
      UNION ALL
      SELECT 940 AS x
      UNION ALL
      SELECT 941 AS x
      UNION ALL
      SELECT 942 AS x
      UNION ALL
      SELECT 943 AS x
      UNION ALL
      SELECT 944 AS x
      UNION ALL
      SELECT 945 AS x
      UNION ALL
      SELECT 946 AS x
      UNION ALL
      SELECT 947 AS x
      UNION ALL
      SELECT 948 AS x
      UNION ALL
      SELECT 949 AS x
      UNION ALL
      SELECT 950 AS x
      UNION ALL
      SELECT 951 AS x
      UNION ALL
      SELECT 952 AS x
      UNION ALL
      SELECT 953 AS x
      UNION ALL
      SELECT 954 AS x
      UNION ALL
      SELECT 955 AS x
      UNION ALL
      SELECT 956 AS x
      UNION ALL
      SELECT 957 AS x
      UNION ALL
      SELECT 958 AS x
      UNION ALL
      SELECT 959 AS x
      UNION ALL
      SELECT 960 AS x
      UNION ALL
      SELECT 961 AS x
      UNION ALL
      SELECT 962 AS x
      UNION ALL
      SELECT 963 AS x
      UNION ALL
      SELECT 964 AS x
      UNION ALL
      SELECT 965 AS x
      UNION ALL
      SELECT 966 AS x
      UNION ALL
      SELECT 967 AS x
      UNION ALL
      SELECT 968 AS x
      UNION ALL
      SELECT 969 AS x
      UNION ALL
      SELECT 970 AS x
      UNION ALL
      SELECT 971 AS x
      UNION ALL
      SELECT 972 AS x
      UNION ALL
      SELECT 973 AS x
      UNION ALL
      SELECT 974 AS x
      UNION ALL
      SELECT 975 AS x
      UNION ALL
      SELECT 976 AS x
      UNION ALL
      SELECT 977 AS x
      UNION ALL
      SELECT 978 AS x
      UNION ALL
      SELECT 979 AS x
      UNION ALL
      SELECT 980 AS x
      UNION ALL
      SELECT 981 AS x
      UNION ALL
      SELECT 982 AS x
      UNION ALL
      SELECT 983 AS x
      UNION ALL
      SELECT 984 AS x
      UNION ALL
      SELECT 985 AS x
      UNION ALL
      SELECT 986 AS x
      UNION ALL
      SELECT 987 AS x
      UNION ALL
      SELECT 988 AS x
      UNION ALL
      SELECT 989 AS x
      UNION ALL
      SELECT 990 AS x
      UNION ALL
      SELECT 991 AS x
      UNION ALL
      SELECT 992 AS x
      UNION ALL
      SELECT 993 AS x
      UNION ALL
      SELECT 994 AS x
      UNION ALL
      SELECT 995 AS x
      UNION ALL
      SELECT 996 AS x
      UNION ALL
      SELECT 997 AS x
      UNION ALL
      SELECT 998 AS x
      UNION ALL
      SELECT 999 AS x
      UNION ALL
      SELECT 1000 AS x
      UNION ALL
      SELECT 1001 AS x
      UNION ALL
      SELECT 1002 AS x
      UNION ALL
      SELECT 1003 AS x
      UNION ALL
      SELECT 1004 AS x
      UNION ALL
      SELECT 1005 AS x
      UNION ALL
      SELECT 1006 AS x
      UNION ALL
      SELECT 1007 AS x
      UNION ALL
      SELECT 1008 AS x
      UNION ALL
      SELECT 1009 AS x
      UNION ALL
      SELECT 1010 AS x
      UNION ALL
      SELECT 1011 AS x
      UNION ALL
      SELECT 1012 AS x
      UNION ALL
      SELECT 1013 AS x
      UNION ALL
      SELECT 1014 AS x
      UNION ALL
      SELECT 1015 AS x
      UNION ALL
      SELECT 1016 AS x
      UNION ALL
      SELECT 1017 AS x
      UNION ALL
      SELECT 1018 AS x
      UNION ALL
      SELECT 1019 AS x
      UNION ALL
      SELECT 1020 AS x
      UNION ALL
      SELECT 1021 AS x
      UNION ALL
      SELECT 1022 AS x
      UNION ALL
      SELECT 1023 AS x
      UNION ALL
      SELECT 1024 AS x
      UNION ALL
      SELECT 1025 AS x
      UNION ALL
      SELECT 1026 AS x
      UNION ALL
      SELECT 1027 AS x
      UNION ALL
      SELECT 1028 AS x
      UNION ALL
      SELECT 1029 AS x
      UNION ALL
      SELECT 1030 AS x
      UNION ALL
      SELECT 1031 AS x
      UNION ALL
      SELECT 1032 AS x
      UNION ALL
      SELECT 1033 AS x
      UNION ALL
      SELECT 1034 AS x
      UNION ALL
      SELECT 1035 AS x
      UNION ALL
      SELECT 1036 AS x
      UNION ALL
      SELECT 1037 AS x
      UNION ALL
      SELECT 1038 AS x
      UNION ALL
      SELECT 1039 AS x
      UNION ALL
      SELECT 1040 AS x
      UNION ALL
      SELECT 1041 AS x
      UNION ALL
      SELECT 1042 AS x
      UNION ALL
      SELECT 1043 AS x
      UNION ALL
      SELECT 1044 AS x
      UNION ALL
      SELECT 1045 AS x
      UNION ALL
      SELECT 1046 AS x
      UNION ALL
      SELECT 1047 AS x
      UNION ALL
      SELECT 1048 AS x
      UNION ALL
      SELECT 1049 AS x
      UNION ALL
      SELECT 1050 AS x
      UNION ALL
      SELECT 1051 AS x
      UNION ALL
      SELECT 1052 AS x
      UNION ALL
      SELECT 1053 AS x
      UNION ALL
      SELECT 1054 AS x
      UNION ALL
      SELECT 1055 AS x
      UNION ALL
      SELECT 1056 AS x
      UNION ALL
      SELECT 1057 AS x
      UNION ALL
      SELECT 1058 AS x
      UNION ALL
      SELECT 1059 AS x
      UNION ALL
      SELECT 1060 AS x
      UNION ALL
      SELECT 1061 AS x
      UNION ALL
      SELECT 1062 AS x
      UNION ALL
      SELECT 1063 AS x
      UNION ALL
      SELECT 1064 AS x
      UNION ALL
      SELECT 1065 AS x
      UNION ALL
      SELECT 1066 AS x
      UNION ALL
      SELECT 1067 AS x
      UNION ALL
      SELECT 1068 AS x
      UNION ALL
      SELECT 1069 AS x
      UNION ALL
      SELECT 1070 AS x
      UNION ALL
      SELECT 1071 AS x
      UNION ALL
      SELECT 1072 AS x
      UNION ALL
      SELECT 1073 AS x
      UNION ALL
      SELECT 1074 AS x
      UNION ALL
      SELECT 1075 AS x
      UNION ALL
      SELECT 1076 AS x
      UNION ALL
      SELECT 1077 AS x
      UNION ALL
      SELECT 1078 AS x
      UNION ALL
      SELECT 1079 AS x
      UNION ALL
      SELECT 1080 AS x
      UNION ALL
      SELECT 1081 AS x
      UNION ALL
      SELECT 1082 AS x
      UNION ALL
      SELECT 1083 AS x
      UNION ALL
      SELECT 1084 AS x
      UNION ALL
      SELECT 1085 AS x
      UNION ALL
      SELECT 1086 AS x
      UNION ALL
      SELECT 1087 AS x
      UNION ALL
      SELECT 1088 AS x
      UNION ALL
      SELECT 1089 AS x
      UNION ALL
      SELECT 1090 AS x
      UNION ALL
      SELECT 1091 AS x
      UNION ALL
      SELECT 1092 AS x
      UNION ALL
      SELECT 1093 AS x
      UNION ALL
      SELECT 1094 AS x
      UNION ALL
      SELECT 1095 AS x
      UNION ALL
      SELECT 1096 AS x
      UNION ALL
      SELECT 1097 AS x
      UNION ALL
      SELECT 1098 AS x
      UNION ALL
      SELECT 1099 AS x
      UNION ALL
      SELECT 1100 AS x
      UNION ALL
      SELECT 1101 AS x
      UNION ALL
      SELECT 1102 AS x
      UNION ALL
      SELECT 1103 AS x
      UNION ALL
      SELECT 1104 AS x
      UNION ALL
      SELECT 1105 AS x
      UNION ALL
      SELECT 1106 AS x
      UNION ALL
      SELECT 1107 AS x
      UNION ALL
      SELECT 1108 AS x
      UNION ALL
      SELECT 1109 AS x
      UNION ALL
      SELECT 1110 AS x
      UNION ALL
      SELECT 1111 AS x
      UNION ALL
      SELECT 1112 AS x
      UNION ALL
      SELECT 1113 AS x
      UNION ALL
      SELECT 1114 AS x
      UNION ALL
      SELECT 1115 AS x
      UNION ALL
      SELECT 1116 AS x
      UNION ALL
      SELECT 1117 AS x
      UNION ALL
      SELECT 1118 AS x
      UNION ALL
      SELECT 1119 AS x
      UNION ALL
      SELECT 1120 AS x
      UNION ALL
      SELECT 1121 AS x
      UNION ALL
      SELECT 1122 AS x
      UNION ALL
      SELECT 1123 AS x
      UNION ALL
      SELECT 1124 AS x
      UNION ALL
      SELECT 1125 AS x
      UNION ALL
      SELECT 1126 AS x
      UNION ALL
      SELECT 1127 AS x
      UNION ALL
      SELECT 1128 AS x
      UNION ALL
      SELECT 1129 AS x
      UNION ALL
      SELECT 1130 AS x
      UNION ALL
      SELECT 1131 AS x
      UNION ALL
      SELECT 1132 AS x
      UNION ALL
      SELECT 1133 AS x
      UNION ALL
      SELECT 1134 AS x
      UNION ALL
      SELECT 1135 AS x
      UNION ALL
      SELECT 1136 AS x
      UNION ALL
      SELECT 1137 AS x
      UNION ALL
      SELECT 1138 AS x
      UNION ALL
      SELECT 1139 AS x
      UNION ALL
      SELECT 1140 AS x
      UNION ALL
      SELECT 1141 AS x
      UNION ALL
      SELECT 1142 AS x
      UNION ALL
      SELECT 1143 AS x
      UNION ALL
      SELECT 1144 AS x
      UNION ALL
      SELECT 1145 AS x
      UNION ALL
      SELECT 1146 AS x
      UNION ALL
      SELECT 1147 AS x
      UNION ALL
      SELECT 1148 AS x
      UNION ALL
      SELECT 1149 AS x
      UNION ALL
      SELECT 1150 AS x
      UNION ALL
      SELECT 1151 AS x
      UNION ALL
      SELECT 1152 AS x
      UNION ALL
      SELECT 1153 AS x
      UNION ALL
      SELECT 1154 AS x
      UNION ALL
      SELECT 1155 AS x
      UNION ALL
      SELECT 1156 AS x
      UNION ALL
      SELECT 1157 AS x
      UNION ALL
      SELECT 1158 AS x
      UNION ALL
      SELECT 1159 AS x
      UNION ALL
      SELECT 1160 AS x
      UNION ALL
      SELECT 1161 AS x
      UNION ALL
      SELECT 1162 AS x
      UNION ALL
      SELECT 1163 AS x
      UNION ALL
      SELECT 1164 AS x
      UNION ALL
      SELECT 1165 AS x
      UNION ALL
      SELECT 1166 AS x
      UNION ALL
      SELECT 1167 AS x
      UNION ALL
      SELECT 1168 AS x
      UNION ALL
      SELECT 1169 AS x
      UNION ALL
      SELECT 1170 AS x
      UNION ALL
      SELECT 1171 AS x
      UNION ALL
      SELECT 1172 AS x
      UNION ALL
      SELECT 1173 AS x
      UNION ALL
      SELECT 1174 AS x
      UNION ALL
      SELECT 1175 AS x
      UNION ALL
      SELECT 1176 AS x
      UNION ALL
      SELECT 1177 AS x
      UNION ALL
      SELECT 1178 AS x
      UNION ALL
      SELECT 1179 AS x
      UNION ALL
      SELECT 1180 AS x
      UNION ALL
      SELECT 1181 AS x
      UNION ALL
      SELECT 1182 AS x
      UNION ALL
      SELECT 1183 AS x
      UNION ALL
      SELECT 1184 AS x
      UNION ALL
      SELECT 1185 AS x
      UNION ALL
      SELECT 1186 AS x
      UNION ALL
      SELECT 1187 AS x
      UNION ALL
      SELECT 1188 AS x
      UNION ALL
      SELECT 1189 AS x
      UNION ALL
      SELECT 1190 AS x
      UNION ALL
      SELECT 1191 AS x
      UNION ALL
      SELECT 1192 AS x
      UNION ALL
      SELECT 1193 AS x
      UNION ALL
      SELECT 1194 AS x
      UNION ALL
      SELECT 1195 AS x
      UNION ALL
      SELECT 1196 AS x
      UNION ALL
      SELECT 1197 AS x
      UNION ALL
      SELECT 1198 AS x
      UNION ALL
      SELECT 1199 AS x
      UNION ALL
      SELECT 1200 AS x
      UNION ALL
      SELECT 1201 AS x
      UNION ALL
      SELECT 1202 AS x
      UNION ALL
      SELECT 1203 AS x
      UNION ALL
      SELECT 1204 AS x
      UNION ALL
      SELECT 1205 AS x
      UNION ALL
      SELECT 1206 AS x
      UNION ALL
      SELECT 1207 AS x
      UNION ALL
      SELECT 1208 AS x
      UNION ALL
      SELECT 1209 AS x
      UNION ALL
      SELECT 1210 AS x
      UNION ALL
      SELECT 1211 AS x
      UNION ALL
      SELECT 1212 AS x
      UNION ALL
      SELECT 1213 AS x
      UNION ALL
      SELECT 1214 AS x
      UNION ALL
      SELECT 1215 AS x
      UNION ALL
      SELECT 1216 AS x
      UNION ALL
      SELECT 1217 AS x
      UNION ALL
      SELECT 1218 AS x
      UNION ALL
      SELECT 1219 AS x
      UNION ALL
      SELECT 1220 AS x
      UNION ALL
      SELECT 1221 AS x
      UNION ALL
      SELECT 1222 AS x
      UNION ALL
      SELECT 1223 AS x
      UNION ALL
      SELECT 1224 AS x
      UNION ALL
      SELECT 1225 AS x
      UNION ALL
      SELECT 1226 AS x
      UNION ALL
      SELECT 1227 AS x
      UNION ALL
      SELECT 1228 AS x
      UNION ALL
      SELECT 1229 AS x
      UNION ALL
      SELECT 1230 AS x
      UNION ALL
      SELECT 1231 AS x
      UNION ALL
      SELECT 1232 AS x
      UNION ALL
      SELECT 1233 AS x
      UNION ALL
      SELECT 1234 AS x
      UNION ALL
      SELECT 1235 AS x
      UNION ALL
      SELECT 1236 AS x
      UNION ALL
      SELECT 1237 AS x
      UNION ALL
      SELECT 1238 AS x
      UNION ALL
      SELECT 1239 AS x
      UNION ALL
      SELECT 1240 AS x
      UNION ALL
      SELECT 1241 AS x
      UNION ALL
      SELECT 1242 AS x
      UNION ALL
      SELECT 1243 AS x
      UNION ALL
      SELECT 1244 AS x
      UNION ALL
      SELECT 1245 AS x
      UNION ALL
      SELECT 1246 AS x
      UNION ALL
      SELECT 1247 AS x
      UNION ALL
      SELECT 1248 AS x
      UNION ALL
      SELECT 1249 AS x
      UNION ALL
      SELECT 1250 AS x
      UNION ALL
      SELECT 1251 AS x
      UNION ALL
      SELECT 1252 AS x
      UNION ALL
      SELECT 1253 AS x
      UNION ALL
      SELECT 1254 AS x
      UNION ALL
      SELECT 1255 AS x
      UNION ALL
      SELECT 1256 AS x
      UNION ALL
      SELECT 1257 AS x
      UNION ALL
      SELECT 1258 AS x
      UNION ALL
      SELECT 1259 AS x
      UNION ALL
      SELECT 1260 AS x
      UNION ALL
      SELECT 1261 AS x
      UNION ALL
      SELECT 1262 AS x
      UNION ALL
      SELECT 1263 AS x
      UNION ALL
      SELECT 1264 AS x
      UNION ALL
      SELECT 1265 AS x
      UNION ALL
      SELECT 1266 AS x
      UNION ALL
      SELECT 1267 AS x
      UNION ALL
      SELECT 1268 AS x
      UNION ALL
      SELECT 1269 AS x
      UNION ALL
      SELECT 1270 AS x
      UNION ALL
      SELECT 1271 AS x
      UNION ALL
      SELECT 1272 AS x
      UNION ALL
      SELECT 1273 AS x
      UNION ALL
      SELECT 1274 AS x
      UNION ALL
      SELECT 1275 AS x
      UNION ALL
      SELECT 1276 AS x
      UNION ALL
      SELECT 1277 AS x
      UNION ALL
      SELECT 1278 AS x
      UNION ALL
      SELECT 1279 AS x
      UNION ALL
      SELECT 1280 AS x
      UNION ALL
      SELECT 1281 AS x
      UNION ALL
      SELECT 1282 AS x
      UNION ALL
      SELECT 1283 AS x
      UNION ALL
      SELECT 1284 AS x
      UNION ALL
      SELECT 1285 AS x
      UNION ALL
      SELECT 1286 AS x
      UNION ALL
      SELECT 1287 AS x
      UNION ALL
      SELECT 1288 AS x
      UNION ALL
      SELECT 1289 AS x
      UNION ALL
      SELECT 1290 AS x
      UNION ALL
      SELECT 1291 AS x
      UNION ALL
      SELECT 1292 AS x
      UNION ALL
      SELECT 1293 AS x
      UNION ALL
      SELECT 1294 AS x
      UNION ALL
      SELECT 1295 AS x
      UNION ALL
      SELECT 1296 AS x
      UNION ALL
      SELECT 1297 AS x
      UNION ALL
      SELECT 1298 AS x
      UNION ALL
      SELECT 1299 AS x
      UNION ALL
      SELECT 1300 AS x
      UNION ALL
      SELECT 1301 AS x
      UNION ALL
      SELECT 1302 AS x
      UNION ALL
      SELECT 1303 AS x
      UNION ALL
      SELECT 1304 AS x
      UNION ALL
      SELECT 1305 AS x
      UNION ALL
      SELECT 1306 AS x
      UNION ALL
      SELECT 1307 AS x
      UNION ALL
      SELECT 1308 AS x
      UNION ALL
      SELECT 1309 AS x
      UNION ALL
      SELECT 1310 AS x
      UNION ALL
      SELECT 1311 AS x
      UNION ALL
      SELECT 1312 AS x
      UNION ALL
      SELECT 1313 AS x
      UNION ALL
      SELECT 1314 AS x
      UNION ALL
      SELECT 1315 AS x
      UNION ALL
      SELECT 1316 AS x
      UNION ALL
      SELECT 1317 AS x
      UNION ALL
      SELECT 1318 AS x
      UNION ALL
      SELECT 1319 AS x
      UNION ALL
      SELECT 1320 AS x
      UNION ALL
      SELECT 1321 AS x
      UNION ALL
      SELECT 1322 AS x
      UNION ALL
      SELECT 1323 AS x
      UNION ALL
      SELECT 1324 AS x
      UNION ALL
      SELECT 1325 AS x
      UNION ALL
      SELECT 1326 AS x
      UNION ALL
      SELECT 1327 AS x
      UNION ALL
      SELECT 1328 AS x
      UNION ALL
      SELECT 1329 AS x
      UNION ALL
      SELECT 1330 AS x
      UNION ALL
      SELECT 1331 AS x
      UNION ALL
      SELECT 1332 AS x
      UNION ALL
      SELECT 1333 AS x
      UNION ALL
      SELECT 1334 AS x
      UNION ALL
      SELECT 1335 AS x
      UNION ALL
      SELECT 1336 AS x
      UNION ALL
      SELECT 1337 AS x
      UNION ALL
      SELECT 1338 AS x
      UNION ALL
      SELECT 1339 AS x
      UNION ALL
      SELECT 1340 AS x
      UNION ALL
      SELECT 1341 AS x
      UNION ALL
      SELECT 1342 AS x
      UNION ALL
      SELECT 1343 AS x
      UNION ALL
      SELECT 1344 AS x
      UNION ALL
      SELECT 1345 AS x
      UNION ALL
      SELECT 1346 AS x
      UNION ALL
      SELECT 1347 AS x
      UNION ALL
      SELECT 1348 AS x
      UNION ALL
      SELECT 1349 AS x
      UNION ALL
      SELECT 1350 AS x
      UNION ALL
      SELECT 1351 AS x
      UNION ALL
      SELECT 1352 AS x
      UNION ALL
      SELECT 1353 AS x
      UNION ALL
      SELECT 1354 AS x
      UNION ALL
      SELECT 1355 AS x
      UNION ALL
      SELECT 1356 AS x
      UNION ALL
      SELECT 1357 AS x
      UNION ALL
      SELECT 1358 AS x
      UNION ALL
      SELECT 1359 AS x
      UNION ALL
      SELECT 1360 AS x
      UNION ALL
      SELECT 1361 AS x
      UNION ALL
      SELECT 1362 AS x
      UNION ALL
      SELECT 1363 AS x
      UNION ALL
      SELECT 1364 AS x
      UNION ALL
      SELECT 1365 AS x
      UNION ALL
      SELECT 1366 AS x
      UNION ALL
      SELECT 1367 AS x
      UNION ALL
      SELECT 1368 AS x
      UNION ALL
      SELECT 1369 AS x
      UNION ALL
      SELECT 1370 AS x
      UNION ALL
      SELECT 1371 AS x
      UNION ALL
      SELECT 1372 AS x
      UNION ALL
      SELECT 1373 AS x
      UNION ALL
      SELECT 1374 AS x
      UNION ALL
      SELECT 1375 AS x
      UNION ALL
      SELECT 1376 AS x
      UNION ALL
      SELECT 1377 AS x
      UNION ALL
      SELECT 1378 AS x
      UNION ALL
      SELECT 1379 AS x
      UNION ALL
      SELECT 1380 AS x
      UNION ALL
      SELECT 1381 AS x
      UNION ALL
      SELECT 1382 AS x
      UNION ALL
      SELECT 1383 AS x
      UNION ALL
      SELECT 1384 AS x
      UNION ALL
      SELECT 1385 AS x
      UNION ALL
      SELECT 1386 AS x
      UNION ALL
      SELECT 1387 AS x
      UNION ALL
      SELECT 1388 AS x
      UNION ALL
      SELECT 1389 AS x
      UNION ALL
      SELECT 1390 AS x
      UNION ALL
      SELECT 1391 AS x
      UNION ALL
      SELECT 1392 AS x
      UNION ALL
      SELECT 1393 AS x
      UNION ALL
      SELECT 1394 AS x
      UNION ALL
      SELECT 1395 AS x
      UNION ALL
      SELECT 1396 AS x
      UNION ALL
      SELECT 1397 AS x
      UNION ALL
      SELECT 1398 AS x
      UNION ALL
      SELECT 1399 AS x
      UNION ALL
      SELECT 1400 AS x
      UNION ALL
      SELECT 1401 AS x
      UNION ALL
      SELECT 1402 AS x
      UNION ALL
      SELECT 1403 AS x
      UNION ALL
      SELECT 1404 AS x
      UNION ALL
      SELECT 1405 AS x
      UNION ALL
      SELECT 1406 AS x
      UNION ALL
      SELECT 1407 AS x
      UNION ALL
      SELECT 1408 AS x
      UNION ALL
      SELECT 1409 AS x
      UNION ALL
      SELECT 1410 AS x
      UNION ALL
      SELECT 1411 AS x
      UNION ALL
      SELECT 1412 AS x
      UNION ALL
      SELECT 1413 AS x
      UNION ALL
      SELECT 1414 AS x
      UNION ALL
      SELECT 1415 AS x
      UNION ALL
      SELECT 1416 AS x
      UNION ALL
      SELECT 1417 AS x
      UNION ALL
      SELECT 1418 AS x
      UNION ALL
      SELECT 1419 AS x
      UNION ALL
      SELECT 1420 AS x
      UNION ALL
      SELECT 1421 AS x
      UNION ALL
      SELECT 1422 AS x
      UNION ALL
      SELECT 1423 AS x
      UNION ALL
      SELECT 1424 AS x
      UNION ALL
      SELECT 1425 AS x
      UNION ALL
      SELECT 1426 AS x
      UNION ALL
      SELECT 1427 AS x
      UNION ALL
      SELECT 1428 AS x
      UNION ALL
      SELECT 1429 AS x
      UNION ALL
      SELECT 1430 AS x
      UNION ALL
      SELECT 1431 AS x
      UNION ALL
      SELECT 1432 AS x
      UNION ALL
      SELECT 1433 AS x
      UNION ALL
      SELECT 1434 AS x
      UNION ALL
      SELECT 1435 AS x
      UNION ALL
      SELECT 1436 AS x
      UNION ALL
      SELECT 1437 AS x
      UNION ALL
      SELECT 1438 AS x
      UNION ALL
      SELECT 1439 AS x
      UNION ALL
      SELECT 1440 AS x
      UNION ALL
      SELECT 1441 AS x
      UNION ALL
      SELECT 1442 AS x
      UNION ALL
      SELECT 1443 AS x
      UNION ALL
      SELECT 1444 AS x
      UNION ALL
      SELECT 1445 AS x
      UNION ALL
      SELECT 1446 AS x
      UNION ALL
      SELECT 1447 AS x
      UNION ALL
      SELECT 1448 AS x
      UNION ALL
      SELECT 1449 AS x
      UNION ALL
      SELECT 1450 AS x
      UNION ALL
      SELECT 1451 AS x
      UNION ALL
      SELECT 1452 AS x
      UNION ALL
      SELECT 1453 AS x
      UNION ALL
      SELECT 1454 AS x
      UNION ALL
      SELECT 1455 AS x
      UNION ALL
      SELECT 1456 AS x
      UNION ALL
      SELECT 1457 AS x
      UNION ALL
      SELECT 1458 AS x
      UNION ALL
      SELECT 1459 AS x
      UNION ALL
      SELECT 1460 AS x
      UNION ALL
      SELECT 1461 AS x
      UNION ALL
      SELECT 1462 AS x
      UNION ALL
      SELECT 1463 AS x
      UNION ALL
      SELECT 1464 AS x
      UNION ALL
      SELECT 1465 AS x
      UNION ALL
      SELECT 1466 AS x
      UNION ALL
      SELECT 1467 AS x
      UNION ALL
      SELECT 1468 AS x
      UNION ALL
      SELECT 1469 AS x
      UNION ALL
      SELECT 1470 AS x
      UNION ALL
      SELECT 1471 AS x
      UNION ALL
      SELECT 1472 AS x
      UNION ALL
      SELECT 1473 AS x
      UNION ALL
      SELECT 1474 AS x
      UNION ALL
      SELECT 1475 AS x
      UNION ALL
      SELECT 1476 AS x
      UNION ALL
      SELECT 1477 AS x
      UNION ALL
      SELECT 1478 AS x
      UNION ALL
      SELECT 1479 AS x
      UNION ALL
      SELECT 1480 AS x
      UNION ALL
      SELECT 1481 AS x
      UNION ALL
      SELECT 1482 AS x
      UNION ALL
      SELECT 1483 AS x
      UNION ALL
      SELECT 1484 AS x
      UNION ALL
      SELECT 1485 AS x
      UNION ALL
      SELECT 1486 AS x
      UNION ALL
      SELECT 1487 AS x
      UNION ALL
      SELECT 1488 AS x
      UNION ALL
      SELECT 1489 AS x
      UNION ALL
      SELECT 1490 AS x
      UNION ALL
      SELECT 1491 AS x
      UNION ALL
      SELECT 1492 AS x
      UNION ALL
      SELECT 1493 AS x
      UNION ALL
      SELECT 1494 AS x
      UNION ALL
      SELECT 1495 AS x
      UNION ALL
      SELECT 1496 AS x
      UNION ALL
      SELECT 1497 AS x
      UNION ALL
      SELECT 1498 AS x
      UNION ALL
      SELECT 1499 AS x
      UNION ALL
      SELECT 1500 AS x
      UNION ALL
      SELECT 1501 AS x
      UNION ALL
      SELECT 1502 AS x
      UNION ALL
      SELECT 1503 AS x
      UNION ALL
      SELECT 1504 AS x
      UNION ALL
      SELECT 1505 AS x
      UNION ALL
      SELECT 1506 AS x
      UNION ALL
      SELECT 1507 AS x
      UNION ALL
      SELECT 1508 AS x
      UNION ALL
      SELECT 1509 AS x
      UNION ALL
      SELECT 1510 AS x
      UNION ALL
      SELECT 1511 AS x
      UNION ALL
      SELECT 1512 AS x
      UNION ALL
      SELECT 1513 AS x
      UNION ALL
      SELECT 1514 AS x
      UNION ALL
      SELECT 1515 AS x
      UNION ALL
      SELECT 1516 AS x
      UNION ALL
      SELECT 1517 AS x
      UNION ALL
      SELECT 1518 AS x
      UNION ALL
      SELECT 1519 AS x
      UNION ALL
      SELECT 1520 AS x
      UNION ALL
      SELECT 1521 AS x
      UNION ALL
      SELECT 1522 AS x
      UNION ALL
      SELECT 1523 AS x
      UNION ALL
      SELECT 1524 AS x
      UNION ALL
      SELECT 1525 AS x
      UNION ALL
      SELECT 1526 AS x
      UNION ALL
      SELECT 1527 AS x
      UNION ALL
      SELECT 1528 AS x
      UNION ALL
      SELECT 1529 AS x
      UNION ALL
      SELECT 1530 AS x
      UNION ALL
      SELECT 1531 AS x
      UNION ALL
      SELECT 1532 AS x
      UNION ALL
      SELECT 1533 AS x
      UNION ALL
      SELECT 1534 AS x
      UNION ALL
      SELECT 1535 AS x
      UNION ALL
      SELECT 1536 AS x
      UNION ALL
      SELECT 1537 AS x
      UNION ALL
      SELECT 1538 AS x
      UNION ALL
      SELECT 1539 AS x
      UNION ALL
      SELECT 1540 AS x
      UNION ALL
      SELECT 1541 AS x
      UNION ALL
      SELECT 1542 AS x
      UNION ALL
      SELECT 1543 AS x
      UNION ALL
      SELECT 1544 AS x
      UNION ALL
      SELECT 1545 AS x
      UNION ALL
      SELECT 1546 AS x
      UNION ALL
      SELECT 1547 AS x
      UNION ALL
      SELECT 1548 AS x
      UNION ALL
      SELECT 1549 AS x
      UNION ALL
      SELECT 1550 AS x
      UNION ALL
      SELECT 1551 AS x
      UNION ALL
      SELECT 1552 AS x
      UNION ALL
      SELECT 1553 AS x
      UNION ALL
      SELECT 1554 AS x
      UNION ALL
      SELECT 1555 AS x
      UNION ALL
      SELECT 1556 AS x
      UNION ALL
      SELECT 1557 AS x
      UNION ALL
      SELECT 1558 AS x
      UNION ALL
      SELECT 1559 AS x
      UNION ALL
      SELECT 1560 AS x
      UNION ALL
      SELECT 1561 AS x
      UNION ALL
      SELECT 1562 AS x
      UNION ALL
      SELECT 1563 AS x
      UNION ALL
      SELECT 1564 AS x
      UNION ALL
      SELECT 1565 AS x
      UNION ALL
      SELECT 1566 AS x
      UNION ALL
      SELECT 1567 AS x
      UNION ALL
      SELECT 1568 AS x
      UNION ALL
      SELECT 1569 AS x
      UNION ALL
      SELECT 1570 AS x
      UNION ALL
      SELECT 1571 AS x
      UNION ALL
      SELECT 1572 AS x
      UNION ALL
      SELECT 1573 AS x
      UNION ALL
      SELECT 1574 AS x
      UNION ALL
      SELECT 1575 AS x
      UNION ALL
      SELECT 1576 AS x
      UNION ALL
      SELECT 1577 AS x
      UNION ALL
      SELECT 1578 AS x
      UNION ALL
      SELECT 1579 AS x
      UNION ALL
      SELECT 1580 AS x
      UNION ALL
      SELECT 1581 AS x
      UNION ALL
      SELECT 1582 AS x
      UNION ALL
      SELECT 1583 AS x
      UNION ALL
      SELECT 1584 AS x
      UNION ALL
      SELECT 1585 AS x
      UNION ALL
      SELECT 1586 AS x
      UNION ALL
      SELECT 1587 AS x
      UNION ALL
      SELECT 1588 AS x
      UNION ALL
      SELECT 1589 AS x
      UNION ALL
      SELECT 1590 AS x
      UNION ALL
      SELECT 1591 AS x
      UNION ALL
      SELECT 1592 AS x
      UNION ALL
      SELECT 1593 AS x
      UNION ALL
      SELECT 1594 AS x
      UNION ALL
      SELECT 1595 AS x
      UNION ALL
      SELECT 1596 AS x
      UNION ALL
      SELECT 1597 AS x
      UNION ALL
      SELECT 1598 AS x
      UNION ALL
      SELECT 1599 AS x
      UNION ALL
      SELECT 1600 AS x
      UNION ALL
      SELECT 1601 AS x
      UNION ALL
      SELECT 1602 AS x
      UNION ALL
      SELECT 1603 AS x
      UNION ALL
      SELECT 1604 AS x
      UNION ALL
      SELECT 1605 AS x
      UNION ALL
      SELECT 1606 AS x
      UNION ALL
      SELECT 1607 AS x
      UNION ALL
      SELECT 1608 AS x
      UNION ALL
      SELECT 1609 AS x
      UNION ALL
      SELECT 1610 AS x
      UNION ALL
      SELECT 1611 AS x
      UNION ALL
      SELECT 1612 AS x
      UNION ALL
      SELECT 1613 AS x
      UNION ALL
      SELECT 1614 AS x
      UNION ALL
      SELECT 1615 AS x
      UNION ALL
      SELECT 1616 AS x
      UNION ALL
      SELECT 1617 AS x
      UNION ALL
      SELECT 1618 AS x
      UNION ALL
      SELECT 1619 AS x
      UNION ALL
      SELECT 1620 AS x
      UNION ALL
      SELECT 1621 AS x
      UNION ALL
      SELECT 1622 AS x
      UNION ALL
      SELECT 1623 AS x
      UNION ALL
      SELECT 1624 AS x
      UNION ALL
      SELECT 1625 AS x
      UNION ALL
      SELECT 1626 AS x
      UNION ALL
      SELECT 1627 AS x
      UNION ALL
      SELECT 1628 AS x
      UNION ALL
      SELECT 1629 AS x
      UNION ALL
      SELECT 1630 AS x
      UNION ALL
      SELECT 1631 AS x
      UNION ALL
      SELECT 1632 AS x
      UNION ALL
      SELECT 1633 AS x
      UNION ALL
      SELECT 1634 AS x
      UNION ALL
      SELECT 1635 AS x
      UNION ALL
      SELECT 1636 AS x
      UNION ALL
      SELECT 1637 AS x
      UNION ALL
      SELECT 1638 AS x
      UNION ALL
      SELECT 1639 AS x
      UNION ALL
      SELECT 1640 AS x
      UNION ALL
      SELECT 1641 AS x
      UNION ALL
      SELECT 1642 AS x
      UNION ALL
      SELECT 1643 AS x
      UNION ALL
      SELECT 1644 AS x
      UNION ALL
      SELECT 1645 AS x
      UNION ALL
      SELECT 1646 AS x
      UNION ALL
      SELECT 1647 AS x
      UNION ALL
      SELECT 1648 AS x
      UNION ALL
      SELECT 1649 AS x
      UNION ALL
      SELECT 1650 AS x
      UNION ALL
      SELECT 1651 AS x
      UNION ALL
      SELECT 1652 AS x
      UNION ALL
      SELECT 1653 AS x
      UNION ALL
      SELECT 1654 AS x
      UNION ALL
      SELECT 1655 AS x
      UNION ALL
      SELECT 1656 AS x
      UNION ALL
      SELECT 1657 AS x
      UNION ALL
      SELECT 1658 AS x
      UNION ALL
      SELECT 1659 AS x
      UNION ALL
      SELECT 1660 AS x
      UNION ALL
      SELECT 1661 AS x
      UNION ALL
      SELECT 1662 AS x
      UNION ALL
      SELECT 1663 AS x
      UNION ALL
      SELECT 1664 AS x
      UNION ALL
      SELECT 1665 AS x
      UNION ALL
      SELECT 1666 AS x
      UNION ALL
      SELECT 1667 AS x
      UNION ALL
      SELECT 1668 AS x
      UNION ALL
      SELECT 1669 AS x
      UNION ALL
      SELECT 1670 AS x
      UNION ALL
      SELECT 1671 AS x
      UNION ALL
      SELECT 1672 AS x
      UNION ALL
      SELECT 1673 AS x
      UNION ALL
      SELECT 1674 AS x
      UNION ALL
      SELECT 1675 AS x
      UNION ALL
      SELECT 1676 AS x
      UNION ALL
      SELECT 1677 AS x
      UNION ALL
      SELECT 1678 AS x
      UNION ALL
      SELECT 1679 AS x
      UNION ALL
      SELECT 1680 AS x
      UNION ALL
      SELECT 1681 AS x
      UNION ALL
      SELECT 1682 AS x
      UNION ALL
      SELECT 1683 AS x
      UNION ALL
      SELECT 1684 AS x
      UNION ALL
      SELECT 1685 AS x
      UNION ALL
      SELECT 1686 AS x
      UNION ALL
      SELECT 1687 AS x
      UNION ALL
      SELECT 1688 AS x
      UNION ALL
      SELECT 1689 AS x
      UNION ALL
      SELECT 1690 AS x
      UNION ALL
      SELECT 1691 AS x
      UNION ALL
      SELECT 1692 AS x
      UNION ALL
      SELECT 1693 AS x
      UNION ALL
      SELECT 1694 AS x
      UNION ALL
      SELECT 1695 AS x
      UNION ALL
      SELECT 1696 AS x
      UNION ALL
      SELECT 1697 AS x
      UNION ALL
      SELECT 1698 AS x
      UNION ALL
      SELECT 1699 AS x
      UNION ALL
      SELECT 1700 AS x
      UNION ALL
      SELECT 1701 AS x
      UNION ALL
      SELECT 1702 AS x
      UNION ALL
      SELECT 1703 AS x
      UNION ALL
      SELECT 1704 AS x
      UNION ALL
      SELECT 1705 AS x
      UNION ALL
      SELECT 1706 AS x
      UNION ALL
      SELECT 1707 AS x
      UNION ALL
      SELECT 1708 AS x
      UNION ALL
      SELECT 1709 AS x
      UNION ALL
      SELECT 1710 AS x
      UNION ALL
      SELECT 1711 AS x
      UNION ALL
      SELECT 1712 AS x
      UNION ALL
      SELECT 1713 AS x
      UNION ALL
      SELECT 1714 AS x
      UNION ALL
      SELECT 1715 AS x
      UNION ALL
      SELECT 1716 AS x
      UNION ALL
      SELECT 1717 AS x
      UNION ALL
      SELECT 1718 AS x
      UNION ALL
      SELECT 1719 AS x
      UNION ALL
      SELECT 1720 AS x
      UNION ALL
      SELECT 1721 AS x
      UNION ALL
      SELECT 1722 AS x
      UNION ALL
      SELECT 1723 AS x
      UNION ALL
      SELECT 1724 AS x
      UNION ALL
      SELECT 1725 AS x
      UNION ALL
      SELECT 1726 AS x
      UNION ALL
      SELECT 1727 AS x
      UNION ALL
      SELECT 1728 AS x
      UNION ALL
      SELECT 1729 AS x
      UNION ALL
      SELECT 1730 AS x
      UNION ALL
      SELECT 1731 AS x
      UNION ALL
      SELECT 1732 AS x
      UNION ALL
      SELECT 1733 AS x
      UNION ALL
      SELECT 1734 AS x
      UNION ALL
      SELECT 1735 AS x
      UNION ALL
      SELECT 1736 AS x
      UNION ALL
      SELECT 1737 AS x
      UNION ALL
      SELECT 1738 AS x
      UNION ALL
      SELECT 1739 AS x
      UNION ALL
      SELECT 1740 AS x
      UNION ALL
      SELECT 1741 AS x
      UNION ALL
      SELECT 1742 AS x
      UNION ALL
      SELECT 1743 AS x
      UNION ALL
      SELECT 1744 AS x
      UNION ALL
      SELECT 1745 AS x
      UNION ALL
      SELECT 1746 AS x
      UNION ALL
      SELECT 1747 AS x
      UNION ALL
      SELECT 1748 AS x
      UNION ALL
      SELECT 1749 AS x
      UNION ALL
      SELECT 1750 AS x
      UNION ALL
      SELECT 1751 AS x
      UNION ALL
      SELECT 1752 AS x
      UNION ALL
      SELECT 1753 AS x
      UNION ALL
      SELECT 1754 AS x
      UNION ALL
      SELECT 1755 AS x
      UNION ALL
      SELECT 1756 AS x
      UNION ALL
      SELECT 1757 AS x
      UNION ALL
      SELECT 1758 AS x
      UNION ALL
      SELECT 1759 AS x
      UNION ALL
      SELECT 1760 AS x
      UNION ALL
      SELECT 1761 AS x
      UNION ALL
      SELECT 1762 AS x
      UNION ALL
      SELECT 1763 AS x
      UNION ALL
      SELECT 1764 AS x
      UNION ALL
      SELECT 1765 AS x
      UNION ALL
      SELECT 1766 AS x
      UNION ALL
      SELECT 1767 AS x
      UNION ALL
      SELECT 1768 AS x
      UNION ALL
      SELECT 1769 AS x
      UNION ALL
      SELECT 1770 AS x
      UNION ALL
      SELECT 1771 AS x
      UNION ALL
      SELECT 1772 AS x
      UNION ALL
      SELECT 1773 AS x
      UNION ALL
      SELECT 1774 AS x
      UNION ALL
      SELECT 1775 AS x
      UNION ALL
      SELECT 1776 AS x
      UNION ALL
      SELECT 1777 AS x
      UNION ALL
      SELECT 1778 AS x
      UNION ALL
      SELECT 1779 AS x
      UNION ALL
      SELECT 1780 AS x
      UNION ALL
      SELECT 1781 AS x
      UNION ALL
      SELECT 1782 AS x
      UNION ALL
      SELECT 1783 AS x
      UNION ALL
      SELECT 1784 AS x
      UNION ALL
      SELECT 1785 AS x
      UNION ALL
      SELECT 1786 AS x
      UNION ALL
      SELECT 1787 AS x
      UNION ALL
      SELECT 1788 AS x
      UNION ALL
      SELECT 1789 AS x
      UNION ALL
      SELECT 1790 AS x
      UNION ALL
      SELECT 1791 AS x
      UNION ALL
      SELECT 1792 AS x
      UNION ALL
      SELECT 1793 AS x
      UNION ALL
      SELECT 1794 AS x
      UNION ALL
      SELECT 1795 AS x
      UNION ALL
      SELECT 1796 AS x
      UNION ALL
      SELECT 1797 AS x
      UNION ALL
      SELECT 1798 AS x
      UNION ALL
      SELECT 1799 AS x
      UNION ALL
      SELECT 1800 AS x
      UNION ALL
      SELECT 1801 AS x
      UNION ALL
      SELECT 1802 AS x
      UNION ALL
      SELECT 1803 AS x
      UNION ALL
      SELECT 1804 AS x
      UNION ALL
      SELECT 1805 AS x
      UNION ALL
      SELECT 1806 AS x
      UNION ALL
      SELECT 1807 AS x
      UNION ALL
      SELECT 1808 AS x
      UNION ALL
      SELECT 1809 AS x
      UNION ALL
      SELECT 1810 AS x
      UNION ALL
      SELECT 1811 AS x
      UNION ALL
      SELECT 1812 AS x
      UNION ALL
      SELECT 1813 AS x
      UNION ALL
      SELECT 1814 AS x
      UNION ALL
      SELECT 1815 AS x
      UNION ALL
      SELECT 1816 AS x
      UNION ALL
      SELECT 1817 AS x
      UNION ALL
      SELECT 1818 AS x
      UNION ALL
      SELECT 1819 AS x
      UNION ALL
      SELECT 1820 AS x
      UNION ALL
      SELECT 1821 AS x
      UNION ALL
      SELECT 1822 AS x
      UNION ALL
      SELECT 1823 AS x
      UNION ALL
      SELECT 1824 AS x
      UNION ALL
      SELECT 1825 AS x
      UNION ALL
      SELECT 1826 AS x
      UNION ALL
      SELECT 1827 AS x
      UNION ALL
      SELECT 1828 AS x
      UNION ALL
      SELECT 1829 AS x
      UNION ALL
      SELECT 1830 AS x
      UNION ALL
      SELECT 1831 AS x
      UNION ALL
      SELECT 1832 AS x
      UNION ALL
      SELECT 1833 AS x
      UNION ALL
      SELECT 1834 AS x
      UNION ALL
      SELECT 1835 AS x
      UNION ALL
      SELECT 1836 AS x
      UNION ALL
      SELECT 1837 AS x
      UNION ALL
      SELECT 1838 AS x
      UNION ALL
      SELECT 1839 AS x
      UNION ALL
      SELECT 1840 AS x
      UNION ALL
      SELECT 1841 AS x
      UNION ALL
      SELECT 1842 AS x
      UNION ALL
      SELECT 1843 AS x
      UNION ALL
      SELECT 1844 AS x
      UNION ALL
      SELECT 1845 AS x
      UNION ALL
      SELECT 1846 AS x
      UNION ALL
      SELECT 1847 AS x
      UNION ALL
      SELECT 1848 AS x
      UNION ALL
      SELECT 1849 AS x
      UNION ALL
      SELECT 1850 AS x
      UNION ALL
      SELECT 1851 AS x
      UNION ALL
      SELECT 1852 AS x
      UNION ALL
      SELECT 1853 AS x
      UNION ALL
      SELECT 1854 AS x
      UNION ALL
      SELECT 1855 AS x
      UNION ALL
      SELECT 1856 AS x
      UNION ALL
      SELECT 1857 AS x
      UNION ALL
      SELECT 1858 AS x
      UNION ALL
      SELECT 1859 AS x
      UNION ALL
      SELECT 1860 AS x
      UNION ALL
      SELECT 1861 AS x
      UNION ALL
      SELECT 1862 AS x
      UNION ALL
      SELECT 1863 AS x
      UNION ALL
      SELECT 1864 AS x
      UNION ALL
      SELECT 1865 AS x
      UNION ALL
      SELECT 1866 AS x
      UNION ALL
      SELECT 1867 AS x
      UNION ALL
      SELECT 1868 AS x
      UNION ALL
      SELECT 1869 AS x
      UNION ALL
      SELECT 1870 AS x
      UNION ALL
      SELECT 1871 AS x
      UNION ALL
      SELECT 1872 AS x
      UNION ALL
      SELECT 1873 AS x
      UNION ALL
      SELECT 1874 AS x
      UNION ALL
      SELECT 1875 AS x
      UNION ALL
      SELECT 1876 AS x
      UNION ALL
      SELECT 1877 AS x
      UNION ALL
      SELECT 1878 AS x
      UNION ALL
      SELECT 1879 AS x
      UNION ALL
      SELECT 1880 AS x
      UNION ALL
      SELECT 1881 AS x
      UNION ALL
      SELECT 1882 AS x
      UNION ALL
      SELECT 1883 AS x
      UNION ALL
      SELECT 1884 AS x
      UNION ALL
      SELECT 1885 AS x
      UNION ALL
      SELECT 1886 AS x
      UNION ALL
      SELECT 1887 AS x
      UNION ALL
      SELECT 1888 AS x
      UNION ALL
      SELECT 1889 AS x
      UNION ALL
      SELECT 1890 AS x
      UNION ALL
      SELECT 1891 AS x
      UNION ALL
      SELECT 1892 AS x
      UNION ALL
      SELECT 1893 AS x
      UNION ALL
      SELECT 1894 AS x
      UNION ALL
      SELECT 1895 AS x
      UNION ALL
      SELECT 1896 AS x
      UNION ALL
      SELECT 1897 AS x
      UNION ALL
      SELECT 1898 AS x
      UNION ALL
      SELECT 1899 AS x
      UNION ALL
      SELECT 1900 AS x
      UNION ALL
      SELECT 1901 AS x
      UNION ALL
      SELECT 1902 AS x
      UNION ALL
      SELECT 1903 AS x
      UNION ALL
      SELECT 1904 AS x
      UNION ALL
      SELECT 1905 AS x
      UNION ALL
      SELECT 1906 AS x
      UNION ALL
      SELECT 1907 AS x
      UNION ALL
      SELECT 1908 AS x
      UNION ALL
      SELECT 1909 AS x
      UNION ALL
      SELECT 1910 AS x
      UNION ALL
      SELECT 1911 AS x
      UNION ALL
      SELECT 1912 AS x
      UNION ALL
      SELECT 1913 AS x
      UNION ALL
      SELECT 1914 AS x
      UNION ALL
      SELECT 1915 AS x
      UNION ALL
      SELECT 1916 AS x
      UNION ALL
      SELECT 1917 AS x
      UNION ALL
      SELECT 1918 AS x
      UNION ALL
      SELECT 1919 AS x
      UNION ALL
      SELECT 1920 AS x
      UNION ALL
      SELECT 1921 AS x
      UNION ALL
      SELECT 1922 AS x
      UNION ALL
      SELECT 1923 AS x
      UNION ALL
      SELECT 1924 AS x
      UNION ALL
      SELECT 1925 AS x
      UNION ALL
      SELECT 1926 AS x
      UNION ALL
      SELECT 1927 AS x
      UNION ALL
      SELECT 1928 AS x
      UNION ALL
      SELECT 1929 AS x
      UNION ALL
      SELECT 1930 AS x
      UNION ALL
      SELECT 1931 AS x
      UNION ALL
      SELECT 1932 AS x
      UNION ALL
      SELECT 1933 AS x
      UNION ALL
      SELECT 1934 AS x
      UNION ALL
      SELECT 1935 AS x
      UNION ALL
      SELECT 1936 AS x
      UNION ALL
      SELECT 1937 AS x
      UNION ALL
      SELECT 1938 AS x
      UNION ALL
      SELECT 1939 AS x
      UNION ALL
      SELECT 1940 AS x
      UNION ALL
      SELECT 1941 AS x
      UNION ALL
      SELECT 1942 AS x
      UNION ALL
      SELECT 1943 AS x
      UNION ALL
      SELECT 1944 AS x
      UNION ALL
      SELECT 1945 AS x
      UNION ALL
      SELECT 1946 AS x
      UNION ALL
      SELECT 1947 AS x
      UNION ALL
      SELECT 1948 AS x
      UNION ALL
      SELECT 1949 AS x
      UNION ALL
      SELECT 1950 AS x
      UNION ALL
      SELECT 1951 AS x
      UNION ALL
      SELECT 1952 AS x
      UNION ALL
      SELECT 1953 AS x
      UNION ALL
      SELECT 1954 AS x
      UNION ALL
      SELECT 1955 AS x
      UNION ALL
      SELECT 1956 AS x
      UNION ALL
      SELECT 1957 AS x
      UNION ALL
      SELECT 1958 AS x
      UNION ALL
      SELECT 1959 AS x
      UNION ALL
      SELECT 1960 AS x
      UNION ALL
      SELECT 1961 AS x
      UNION ALL
      SELECT 1962 AS x
      UNION ALL
      SELECT 1963 AS x
      UNION ALL
      SELECT 1964 AS x
      UNION ALL
      SELECT 1965 AS x
      UNION ALL
      SELECT 1966 AS x
      UNION ALL
      SELECT 1967 AS x
      UNION ALL
      SELECT 1968 AS x
      UNION ALL
      SELECT 1969 AS x
      UNION ALL
      SELECT 1970 AS x
      UNION ALL
      SELECT 1971 AS x
      UNION ALL
      SELECT 1972 AS x
      UNION ALL
      SELECT 1973 AS x
      UNION ALL
      SELECT 1974 AS x
      UNION ALL
      SELECT 1975 AS x
      UNION ALL
      SELECT 1976 AS x
      UNION ALL
      SELECT 1977 AS x
      UNION ALL
      SELECT 1978 AS x
      UNION ALL
      SELECT 1979 AS x
      UNION ALL
      SELECT 1980 AS x
      UNION ALL
      SELECT 1981 AS x
      UNION ALL
      SELECT 1982 AS x
      UNION ALL
      SELECT 1983 AS x
      UNION ALL
      SELECT 1984 AS x
      UNION ALL
      SELECT 1985 AS x
      UNION ALL
      SELECT 1986 AS x
      UNION ALL
      SELECT 1987 AS x
      UNION ALL
      SELECT 1988 AS x
      UNION ALL
      SELECT 1989 AS x
      UNION ALL
      SELECT 1990 AS x
      UNION ALL
      SELECT 1991 AS x
      UNION ALL
      SELECT 1992 AS x
      UNION ALL
      SELECT 1993 AS x
      UNION ALL
      SELECT 1994 AS x
      UNION ALL
      SELECT 1995 AS x
      UNION ALL
      SELECT 1996 AS x
      UNION ALL
      SELECT 1997 AS x
      UNION ALL
      SELECT 1998 AS x
      UNION ALL
      SELECT 1999 AS x) s
;;
-- STR-007: 500 nested function calls
SELECT LENGTH(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER(UPPER('a')))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))))
;;
-- STR-008: 1000 chained NOT
SELECT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT NOT TRUE
;;
-- STR-009: 200 nested CASE
SELECT CASE
           WHEN TRUE THEN CASE
                              WHEN TRUE THEN CASE
                                                 WHEN TRUE THEN CASE
                                                                    WHEN TRUE THEN CASE
                                                                                       WHEN TRUE THEN CASE
                                                                                                          WHEN TRUE
                                                                                                              THEN CASE
                                                                                                                       WHEN TRUE
                                                                                                                           THEN CASE
                                                                                                                                    WHEN TRUE
                                                                                                                                        THEN CASE
                                                                                                                                                 WHEN TRUE
                                                                                                                                                     THEN CASE
                                                                                                                                                              WHEN TRUE
                                                                                                                                                                  THEN CASE
                                                                                                                                                                           WHEN TRUE
                                                                                                                                                                               THEN CASE
                                                                                                                                                                                        WHEN TRUE
                                                                                                                                                                                            THEN CASE
                                                                                                                                                                                                     WHEN TRUE
                                                                                                                                                                                                         THEN CASE
                                                                                                                                                                                                                  WHEN TRUE
                                                                                                                                                                                                                      THEN CASE
                                                                                                                                                                                                                               WHEN TRUE
                                                                                                                                                                                                                                   THEN CASE
                                                                                                                                                                                                                                            WHEN TRUE
                                                                                                                                                                                                                                                THEN CASE
                                                                                                                                                                                                                                                         WHEN TRUE
                                                                                                                                                                                                                                                             THEN CASE
                                                                                                                                                                                                                                                                      WHEN TRUE
                                                                                                                                                                                                                                                                          THEN CASE
                                                                                                                                                                                                                                                                                   WHEN TRUE
                                                                                                                                                                                                                                                                                       THEN CASE
                                                                                                                                                                                                                                                                                                WHEN TRUE
                                                                                                                                                                                                                                                                                                    THEN CASE
                                                                                                                                                                                                                                                                                                             WHEN TRUE
                                                                                                                                                                                                                                                                                                                 THEN CASE
                                                                                                                                                                                                                                                                                                                          WHEN TRUE
                                                                                                                                                                                                                                                                                                                              THEN CASE
                                                                                                                                                                                                                                                                                                                                       WHEN TRUE
                                                                                                                                                                                                                                                                                                                                           THEN CASE
                                                                                                                                                                                                                                                                                                                                                    WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                        THEN CASE
                                                                                                                                                                                                                                                                                                                                                                 WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                     THEN CASE
                                                                                                                                                                                                                                                                                                                                                                              WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                  THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                           WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                               THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                        WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                            THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                     WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                         THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                  WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                      THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                               WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                   THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                            WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                         WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                             THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              THEN CASE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       WHEN TRUE
                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN CASE WHEN TRUE THEN 1 END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END END
;;
-- STR-010: 60 nested derived tables
SELECT x
FROM (SELECT x
      FROM (SELECT x
            FROM (SELECT x
                  FROM (SELECT x
                        FROM (SELECT x
                              FROM (SELECT x
                                    FROM (SELECT x
                                          FROM (SELECT x
                                                FROM (SELECT x
                                                      FROM (SELECT x
                                                            FROM (SELECT x
                                                                  FROM (SELECT x
                                                                        FROM (SELECT x
                                                                              FROM (SELECT x
                                                                                    FROM (SELECT x
                                                                                          FROM (SELECT x
                                                                                                FROM (SELECT x
                                                                                                      FROM (SELECT x
                                                                                                            FROM (SELECT x
                                                                                                                  FROM (SELECT x
                                                                                                                        FROM (SELECT x
                                                                                                                              FROM (SELECT x
                                                                                                                                    FROM (SELECT x
                                                                                                                                          FROM (SELECT x
                                                                                                                                                FROM (SELECT x
                                                                                                                                                      FROM (SELECT x
                                                                                                                                                            FROM (SELECT x
                                                                                                                                                                  FROM (SELECT x
                                                                                                                                                                        FROM (SELECT x
                                                                                                                                                                              FROM (SELECT x
                                                                                                                                                                                    FROM (SELECT x
                                                                                                                                                                                          FROM (SELECT x
                                                                                                                                                                                                FROM (SELECT x
                                                                                                                                                                                                      FROM (SELECT x
                                                                                                                                                                                                            FROM (SELECT x
                                                                                                                                                                                                                  FROM (SELECT x
                                                                                                                                                                                                                        FROM (SELECT x
                                                                                                                                                                                                                              FROM (SELECT x
                                                                                                                                                                                                                                    FROM (SELECT x
                                                                                                                                                                                                                                          FROM (SELECT x
                                                                                                                                                                                                                                                FROM (SELECT x
                                                                                                                                                                                                                                                      FROM (SELECT x
                                                                                                                                                                                                                                                            FROM (SELECT x
                                                                                                                                                                                                                                                                  FROM (SELECT x
                                                                                                                                                                                                                                                                        FROM (SELECT x
                                                                                                                                                                                                                                                                              FROM (SELECT x
                                                                                                                                                                                                                                                                                    FROM (SELECT x
                                                                                                                                                                                                                                                                                          FROM (SELECT x
                                                                                                                                                                                                                                                                                                FROM (SELECT x
                                                                                                                                                                                                                                                                                                      FROM (SELECT x
                                                                                                                                                                                                                                                                                                            FROM (SELECT x
                                                                                                                                                                                                                                                                                                                  FROM (SELECT x
                                                                                                                                                                                                                                                                                                                        FROM (SELECT x
                                                                                                                                                                                                                                                                                                                              FROM (SELECT x
                                                                                                                                                                                                                                                                                                                                    FROM (SELECT x
                                                                                                                                                                                                                                                                                                                                          FROM (SELECT x
                                                                                                                                                                                                                                                                                                                                                FROM (SELECT x FROM (SELECT x FROM (SELECT x FROM (SELECT 1 AS x) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s) s
;;
-- STR-011: 3000-term addition chain
SELECT
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 +
    1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1
;;
-- FUP-001: UPDATE with a text value for a BIGINT column, read back
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a');
-- DUCK: UPDATE d SET id = 'x';
-- DUCK: SELECT id, s FROM d
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
UPDATE '@DIR/d'
SET id = 'x';
SELECT id, s
FROM '@DIR/d'
;;
-- FUP-002: UPDATE with a numeric text value for a BIGINT column, read back
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a');
-- DUCK: UPDATE d SET id = '42';
-- DUCK: SELECT id, s FROM d
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
UPDATE '@DIR/d'
SET id = '42';
SELECT id, s
FROM '@DIR/d'
;;
-- FUP-003: UPDATE with a decimal value for a BIGINT column, read back
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a');
-- DUCK: UPDATE d SET id = 2.5;
-- DUCK: SELECT id, s FROM d
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
UPDATE '@DIR/d'
SET id = 2.5;
SELECT id, s
FROM '@DIR/d'
;;
-- FUP-004: UPDATE with an integer value for a text column, read back
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a');
-- DUCK: UPDATE d SET s = 5;
-- DUCK: SELECT id, s FROM d
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
UPDATE '@DIR/d'
SET s = 5;
SELECT id, s
FROM '@DIR/d'
;;
-- FUP-005: UPDATE with a value past int64 for a BIGINT column
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a');
-- DUCK: UPDATE d SET id = 9223372036854775808;
-- DUCK: SELECT id, s FROM d
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
UPDATE '@DIR/d'
SET id = 9223372036854775808;
SELECT id, s
FROM '@DIR/d'
;;
-- FUP-006: UPDATE with a boolean value for a BIGINT column
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a');
-- DUCK: UPDATE d SET id = TRUE;
-- DUCK: SELECT id, s FROM d
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
UPDATE '@DIR/d'
SET id = TRUE;
SELECT id, s
FROM '@DIR/d'
;;
-- FUP-007: MERGE SET with a text value for a BIGINT column
-- DUCK: CREATE TABLE d(id BIGINT, s VARCHAR);
-- DUCK: INSERT INTO d (id, s) VALUES (1, 'a');
-- DUCK: MERGE INTO d x USING (SELECT 1 AS k) y ON x.id = y.k WHEN MATCHED THEN UPDATE SET id = 'x';
-- DUCK: SELECT id, s FROM d
INSERT INTO '@DIR/d' (id, s)
VALUES (1, 'a');
MERGE INTO '@DIR/d' x USING (SELECT 1 AS k) y ON x.id = y.k WHEN MATCHED THEN UPDATE SET id = 'x';
SELECT id, s
FROM '@DIR/d'
;;
-- FUP-008: DISTINCT with ORDER BY a select alias
SELECT DISTINCT dept AS d
FROM t
ORDER BY d NULLS FIRST
;;
-- FUP-009: DISTINCT with ORDER BY an expression that is a select item
SELECT DISTINCT UPPER(dept)
FROM t
ORDER BY UPPER(dept)
;;
-- FUP-010: DISTINCT with ORDER BY a qualified selected column
SELECT DISTINCT t.dept
FROM t
ORDER BY t.dept
;;
-- FUP-011: CAST of small integers to DATE
SELECT CAST(5 AS DATE), CAST(2024 AS DATE)
;;
-- FUP-012: CAST of a bigint column to DATE
SELECT id, CAST(id AS DATE)
FROM t
ORDER BY id
;;
-- FUP-013: CAST of a boolean to DATE
SELECT CAST(TRUE AS DATE)
;;
-- FUP-014: CAST of a decimal to DATE
SELECT CAST(20240102.0 AS DATE)
;;
-- FUP-015: CAST of a double to TIMESTAMP
SELECT CAST(1.5e0 AS TIMESTAMP)
;;
-- FUP-016: CAST of an integer to TIME
SELECT CAST(103000 AS TIME)
;;
-- FUP-017: LIKE on a double column
SELECT id
FROM t
WHERE salary LIKE '7%'
ORDER BY id
;;
-- FUP-018: LIKE on a date
SELECT DATE '2024-01-02' LIKE '2024%'
;;
-- FUP-019: ILIKE-free case-insensitive match with LOWER
SELECT id
FROM t
WHERE LOWER(name) LIKE 'a%'
;;
-- FUP-020: equality of an integer column with a string column is rejected
SELECT COUNT(*)
FROM t
WHERE CAST(id AS VARCHAR) = name
;;
-- FUP-021: COALESCE does not evaluate later arguments
SELECT COALESCE(1, 1 / 0)
;;
-- FUP-022: CASE does not evaluate an untaken branch
SELECT CASE WHEN TRUE THEN 1 ELSE 1 / 0 END
;;
-- FUP-023: trailing spaces are significant in comparison
SELECT 'a' = 'a ', 'a' < 'a '
;;
-- FUP-024: BETWEEN with mixed integer and decimal bounds
SELECT id
FROM t
WHERE age BETWEEN 9.5 AND 30
ORDER BY id
;;
-- FUP-025: IN list of strings against a NULL column value
SELECT id, name IN ('Bob', NULL)
FROM t
ORDER BY id
;;
-- FUP-026: CREATE VIEW over a table name, then DROP VIEW
CREATE VIEW t AS
SELECT 1 AS x;
DROP VIEW t;
SELECT COUNT(*)
FROM t
;;
-- FUP-027: CREATE VIEW named u read through a join
CREATE VIEW u AS
SELECT 1 AS tid;
SELECT COUNT(*)
FROM t
         JOIN u ON t.id = u.tid
;;
-- FUP-028: ORDER BY expression on UNION not in the select list
SELECT id
FROM t
UNION ALL
SELECT id
FROM u
ORDER BY -id LIMIT 2
;;
-- FUP-029: ORDER BY a column of the first branch that is not selected
SELECT id
FROM t
UNION
SELECT tid
FROM u
ORDER BY age
;;
-- FUP-030: set operation ORDER BY with a qualified name
SELECT t.id
FROM t
UNION
SELECT u.tid
FROM u
ORDER BY t.id LIMIT 2
;;
-- FUP-031: GROUP BY a column and ORDER BY an aggregate expression not selected
SELECT dept
FROM t
GROUP BY dept
ORDER BY SUM(age) DESC NULLS LAST, dept
;;
-- FUP-032: HAVING with an aggregate over an expression
SELECT dept
FROM t
GROUP BY dept
HAVING SUM(age * 2) > 70
ORDER BY dept
;;
-- FUP-033: count of a USING join with NULL keys on both sides
SELECT COUNT(*)
FROM u a
         FULL JOIN u b USING (tid)
;;
-- FUP-034: LEFT JOIN USING then WHERE on the merged key IS NULL
SELECT a.id
FROM u a
         LEFT JOIN t b ON a.tid = b.id
WHERE b.id IS NULL
ORDER BY a.id
;;
-- FUP-035: two-key ORDER BY with LIMIT and ties
SELECT dept, id
FROM t
ORDER BY dept NULLS LAST LIMIT 2
;;
-- FUP-036: LIMIT and OFFSET over a GROUP BY
SELECT dept, COUNT(*)
FROM t
GROUP BY dept
ORDER BY dept NULLS FIRST LIMIT 2
OFFSET 1
;;
-- FUP-037: LENGTH of a string with combining characters
SELECT LENGTH('é'), LENGTH(E'é')
;;
-- FUP-038: UPPER of a NULL column in a group
SELECT UPPER(dept), COUNT(*)
FROM t
GROUP BY UPPER(dept)
ORDER BY UPPER(dept) NULLS FIRST
;;
-- FUP-039: nested set operation in a derived table with ORDER BY outside
SELECT x
FROM (SELECT 1 AS x UNION SELECT 2 INTERSECT SELECT 2) s
ORDER BY x
;;
-- FUP-040: INTERSECT then UNION associativity
SELECT 2 AS x
INTERSECT
SELECT 2
UNION
SELECT 1
ORDER BY x
;;
-- FUP-041: EXCEPT then INTERSECT precedence
SELECT 1 AS x
UNION
SELECT 3
EXCEPT
SELECT 3
INTERSECT
SELECT 3
ORDER BY x
;;
-- FUP-042: NOT IN with an empty subquery and a NULL probe
SELECT COUNT(*)
FROM t
WHERE age NOT IN (SELECT tid FROM u WHERE FALSE)
;;
-- FUP-043: IN subquery returning NULL only
SELECT COUNT(*)
FROM t
WHERE id NOT IN (SELECT CAST(NULL AS INT))
;;
-- FUP-044: correlated EXISTS with OR inside the subquery
SELECT id
FROM t
WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id OR u.id = t.id + 99)
ORDER BY id
;;
-- FUP-045: correlated EXISTS with the correlation in a non-equality only
SELECT id
FROM t
WHERE EXISTS (SELECT 1 FROM u WHERE u.amount > t.id)
ORDER BY id
;;
-- FUP-046: correlated NOT EXISTS with NULL keys
SELECT id
FROM u a
WHERE NOT EXISTS (SELECT 1 FROM u b WHERE b.tid = a.tid AND b.id <> a.id)
ORDER BY id
;;
-- FUP-047: IN subquery whose left side is an expression
SELECT id
FROM t
WHERE id + 0 IN (SELECT tid FROM u)
ORDER BY id
;;
-- FUP-048: subquery in FROM with ORDER BY and LIMIT then aggregate
SELECT SUM(id)
FROM (SELECT id FROM t ORDER BY id DESC LIMIT 2) s
;;
-- FUP-049: CTE referenced from inside another CTE and the main query
WITH a AS (SELECT id FROM t),
     b AS (SELECT COUNT(*) AS n FROM a)
SELECT a.id, b.n
FROM a,
     b
ORDER BY a.id
;;
-- FUP-050: CTE with the same name as a view
CREATE VIEW c AS
SELECT 1 AS x;
WITH c AS (SELECT 2 AS x)
SELECT x
FROM c
;;
-- FUP-051: SUM of an int32 column that overflows int64 is exact
SELECT SUM(x)
FROM (SELECT 9223372036854775807 AS x UNION ALL SELECT 1) s
;;
-- FUP-052: AVG of integers is double
SELECT AVG(x)
FROM (SELECT 1 AS x UNION ALL SELECT 2) s
;;
-- FUP-053: MIN of strings by code point
SELECT MIN(x), MAX(x)
FROM (SELECT 'b' AS x UNION ALL SELECT 'B' UNION ALL SELECT 'é') s
;;
-- FUP-054: COUNT DISTINCT of decimals with different scale
SELECT COUNT(DISTINCT x)
FROM (SELECT 1.5 AS x UNION ALL SELECT 1.50) s
;;
-- FUP-055: GROUP BY a double with NaN and -0.0
SELECT x, COUNT(*)
FROM (SELECT CAST('NaN' AS DOUBLE) AS x
      UNION ALL
      SELECT CAST('NaN' AS DOUBLE)
      UNION ALL
      SELECT 0.0e0
      UNION ALL
      SELECT -0.0e0) s
GROUP BY x
ORDER BY x
;;
-- FUP-056: JOIN on -0.0 and 0.0
SELECT COUNT(*)
FROM (SELECT 0.0e0 AS x) a
         JOIN (SELECT -0.0e0 AS x) b ON a.x = b.x
;;
-- FUP-057: DATE_DIFF in months across month ends
SELECT DATE_DIFF('month', DATE '2024-01-31', DATE '2024-02-29'),
       DATE_DIFF('month', DATE '2024-02-29', DATE '2024-03-30')
;;
-- FUP-058: DATE_DIFF in quarters
SELECT DATE_DIFF('quarter', DATE '2024-03-31', DATE '2024-04-01')
;;
-- FUP-059: DATE_TRUNC year of a timestamp
SELECT DATE_TRUNC('year', TIMESTAMP '2024-05-15 10:11:12')
;;
-- FUP-060: EXTRACT week of 1 January in a week-53 year
SELECT EXTRACT(week FROM DATE '2021-01-01'), EXTRACT(isoyear FROM DATE '2021-01-01')
;;
-- FUP-061: STRFTIME of a timestamp with %j and %U-free codes
SELECT STRFTIME(TIMESTAMP '2024-12-31 23:59:59', '%Y-%j %H:%M')
;;
-- FUP-062: STRPTIME with a time and fraction
SELECT STRPTIME('2024-01-02 03:04:05.250000', '%Y-%m-%d %H:%M:%S.%f')
;;
-- FUP-063: timestamp plus a month at a leap day
SELECT TIMESTAMP '2024-02-29 12:00:00' + INTERVAL 1 YEAR
;;
-- FUP-064: date minus an interval of months
SELECT DATE '2024-03-31' - INTERVAL 1 MONTH
;;
-- FUP-065: date between with timestamps
SELECT DATE '2024-01-02' BETWEEN TIMESTAMP '2024-01-01 12:00' AND TIMESTAMP '2024-01-02 00:00'
;;
-- FUP-066: ORDER BY a timestamp and a date mixed by UNION
SELECT x
FROM (SELECT DATE '2024-01-02' AS x UNION ALL SELECT TIMESTAMP '2024-01-01 23:00:00') s
ORDER BY x
;;
-- FUP-067: ROUND of a negative decimal at half
SELECT ROUND(-1.005, 2), ROUND(-0.5)
;;
-- FUP-068: ROUND of a double at a tie in binary
SELECT ROUND(2.675e0, 2), ROUND(0.285e0, 2)
;;
-- FUP-069: FLOOR of a negative integer-valued decimal
SELECT FLOOR(-2.0), CEIL(-2.0)
;;
-- FUP-070: modulo of a double
SELECT 5.5e0 % 2, -5.5e0 % 2
;;
-- FUP-071: integer division by a negative divisor
SELECT -7 // -2, 7 // -2
;;
-- FUP-072: POWER with integer result type
SELECT POWER(2, 3) = 8
;;
-- FUP-073: SQRT of a large integer
SELECT SQRT(9223372036854775807)
;;
-- FUP-074: ABS of an int32 minimum column value
SELECT ABS(x)
FROM (SELECT CAST(-2147483648 AS INT) AS x) s
;;
-- FUP-075: negation of an int32 minimum
SELECT -x
FROM (SELECT CAST(-2147483648 AS INT) AS x) s
;;
-- FUP-076: int32 column plus int32 column overflow
SELECT x + x
FROM (SELECT CAST(2147483647 AS INT) AS x) s
;;
-- FUP-077: TINYINT arithmetic overflow
SELECT x * x
FROM (SELECT CAST(100 AS TINYINT) AS x) s
;;
-- FUP-078: SMALLINT sum
SELECT SUM(x)
FROM (SELECT CAST(30000 AS SMALLINT) AS x UNION ALL SELECT CAST(30000 AS SMALLINT)) s
;;
-- FUP-079: string concatenation with a number column
SELECT name || age
FROM t
WHERE id = 1
;;
-- FUP-080: LEFT and RIGHT with a count past the length and negative past the length
SELECT LEFT ('ab', -5), RIGHT ('ab', -5)
;;
-- FUP-081: SUBSTR with start before the string and a length reaching into it
SELECT SUBSTR('hello', -1, 4)
;;
-- FUP-082: SUBSTR with a huge length
SELECT SUBSTR('hello', 2, 9223372036854775807)
;;
-- FUP-083: TRIM of a NULL
SELECT TRIM(NULL)
;;
-- FUP-084: CONCAT of only NULLs
SELECT CONCAT(NULL, NULL)
;;
-- FUP-085: COUNT star over a cross join of an empty table
SELECT COUNT(*)
FROM t,
     (SELECT 1 AS z WHERE FALSE) s
;;
-- FUP-086: SELECT a column twice with the same name
SELECT id, id
FROM t
WHERE id = 1
;;
-- FUP-087: derived table with duplicate column names
SELECT *
FROM (SELECT t.id, u.id
      FROM t
               JOIN u ON t.id = u.tid) s
;;
-- FUP-088: SELECT star of a derived table with duplicate names, by name
SELECT s.id
FROM (SELECT t.id, u.id
      FROM t
               JOIN u ON t.id = u.tid) s
ORDER BY s.id
;;
-- FUP-089: USING key referenced bare after a FULL JOIN with differing types
SELECT k
FROM (SELECT CAST(1 AS INT) AS k) a
         FULL JOIN (SELECT CAST(2 AS BIGINT) AS k) b USING (k)
ORDER BY k
;;
-- FUP-090: NULL ordering in a DESC NULLS FIRST LIMIT
SELECT age
FROM t
ORDER BY age DESC NULLS FIRST LIMIT 2
;;
-- FUP-091: WHERE on a boolean expression compared with TRUE
SELECT id
FROM t
WHERE (age > 25) = TRUE
ORDER BY id
;;
-- FUP-092: boolean column comparison with NULL in WHERE
SELECT COUNT(*)
FROM t
WHERE (age > 25) IS NULL
;;
-- FUP-093: CASE with ELSE NULL and a type from THEN
SELECT CASE WHEN id = 1 THEN 1.5 ELSE NULL END
FROM t
ORDER BY id
;;
-- FUP-094: simple CASE with expressions in WHEN
SELECT CASE id WHEN 1 + 1 THEN 'two' WHEN age THEN 'age' ELSE 'other' END
FROM t
ORDER BY id
;;
-- FUP-095: searched CASE short-circuits division by zero
SELECT CASE WHEN id = 4 THEN 0 ELSE 10 / (id - 4) END
FROM t
ORDER BY id
;;
