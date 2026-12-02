# Iceberg regression fixtures

`pyiceberg_written/` is an Apache Iceberg table (format-version 2) authored by **pyiceberg** (two appends → ids a..e),
read by the Iceberg tests to guard
read compatibility with another implementation's on-disk format (metadata.json,
Avro manifest list + manifests, Parquet data) without needing Python/Docker in CI.

It is read via path **re-rooting**: the manifest/metadata embed absolute
`file://` paths, so the reader (`IcebergTable._resolve`) re-bases them under the
fixture directory.

## Regenerating / cross-validating

This library's `IcebergWriter` output was cross-validated both directions:

- **pyiceberg** and **DuckDB** read a libbigdata-written table correctly.
- libbigdata reads pyiceberg's table (this fixture).

```python
# generate (pyiceberg, no Spark/JVM needed)
from pyiceberg.catalog.sql import SqlCatalog
import pyarrow as pa
cat = SqlCatalog("d", uri="sqlite:///cat.db", warehouse="file:///tmp/wh")
cat.create_namespace("ns")
data = pa.table({"id": pa.array([1,2,3], pa.int64()), "name": pa.array(["a","b","c"])})
t = cat.create_table("ns.t", schema=data.schema); t.append(data)
t.append(pa.table({"id": pa.array([4,5], pa.int64()), "name": pa.array(["d","e"])}))
```

```sql
-- DuckDB reads a libbigdata-written table:
LOAD iceberg; SELECT * FROM iceberg_scan('<table>/metadata/<latest>.metadata.json');
```

Note: libbigdata's data files carry Iceberg field-ids, and the writer also
declares `schema.name-mapping.default` in table properties so a reader can map
columns of files without ids. Tables may be unpartitioned or partitioned by
identity transforms (`partitionBy`).

## spark_deletes

`spark_deletes/` is an Iceberg table (format-version 2) written by **Spark**
with the Iceberg 1.10 runtime: partitioned by `p` (identity), ids 0 to 11 in two
inserts, and ids 1 and 7 removed by a `DELETE` in merge-on-read mode, which
Spark writes as one position delete file per data file (with
`referenced_data_file` unset, as format version 2 allows). The DML tests
copy it, add an equality delete, and run `UPDATE` on it in both strategies.
