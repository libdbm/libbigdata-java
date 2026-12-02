-- The spilled set operations and sort of bench/run.sh, run with --spill 4096.
SELECT COUNT(*) AS c FROM (SELECT h FROM small UNION SELECT id FROM small) q;
SELECT COUNT(*) AS c FROM (SELECT id FROM small EXCEPT SELECT h FROM small) q;
SELECT COUNT(*) AS c FROM (SELECT id FROM small INTERSECT SELECT h FROM small) q;
SELECT id FROM small ORDER BY h, id;
