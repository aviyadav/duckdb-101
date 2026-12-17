# DuckDB 2 `VARIANT`: querying, shredding, and Parquet export

This project stores simulated network flow logs in a single `VARIANT` column, `flow_bench.log_event`. Every event contains `src_ip`, `dst_port`, and `action`; only some contain `debug_trace`, `geo_asn`, or `policy_id`. The `status` field can be a number, string, or nested object.

The examples show how to:

- inspect and safely query heterogeneous `VARIANT` values;
- compare shredded and unshredded storage in DuckDB;
- export the same 50,000-row dataset with automatic and explicit Parquet shredding;
- verify that the exports are logically equivalent but physically different; and
- benchmark shared-field, rare-field, and polymorphic-field queries.

## Prerequisites

Install [uv](https://docs.astral.sh/uv/) and the [DuckDB CLI](https://duckdb.org/) (version 2.0.1 or later). Run every command from this project directory.

The Python scripts declare Python 3.11+ and pin DuckDB 2.0.1 in inline script metadata, so `uv run` installs the correct Python dependencies without a separate `uv sync`. The optional project environment in [pyproject.toml](pyproject.toml) has its own Python requirement.

## Run the complete workflow

```sh
# Optional: start with the four-row querying example.
uv run flow_bench.py

# Required for the storage, export, and benchmark examples.
uv run flow_bench_shredding.py
duckdb shredded.duckdb < sqls.sql
duckdb shredded.duckdb < export_data.SQL
uv run bench_parquet.py
```

**Run [flow_bench_shredding.py](flow_bench_shredding.py) before exporting.** Both Python scripts create or replace `flow_bench` in `shredded.duckdb`: the first creates four rows, while the second creates the 50,000 rows expected by the later steps. The export command replaces the two Parquet files in the current directory.

## 1. Query four events

[flow_bench.py](flow_bench.py) demonstrates field extraction, existence checks, and runtime type inspection:

```sh
uv run flow_bench.py
```

The query checks `variant_type(log_event, 'status')` before casting. It keeps numeric codes in `status_code_num`, returns strings as `status_detail`, and extracts `reason` from nested objects. Expect these values in the relevant output columns:

| `row_id` | `status_category` | `status_code_num` | `status_detail` |
| ---: | --- | ---: | --- |
| 1 | `UINT64` | 200 | `NULL` |
| 2 | `VARCHAR` | `NULL` | `403_FORBIDDEN` |
| 3 | `UINT64` | 204 | `NULL` |
| 4 | `OBJECT` | `NULL` | `ok` |

## 2. Compare native DuckDB storage

Shredding lets DuckDB store frequently occurring fields of a `VARIANT` as separate columns. [flow_bench_shredding.py](flow_bench_shredding.py) generates 50,000 events, above the default 30,000-row shredding threshold, and runs `CHECKPOINT`:

```sh
uv run flow_bench_shredding.py
```

The script prints a summary followed by four sample events. Verify the summary:

| `total_rows` | `numeric_status_rows` | `string_status_rows` | `object_status_rows` |
| ---: | ---: | ---: | ---: |
| 50,000 | 25,000 | 12,500 | 12,500 |

Next, run [sqls.sql](sqls.sql):

```sh
duckdb shredded.duckdb < sqls.sql
```

The SQL inspects event types and keys, groups rows by `status` type, and runs `EXPLAIN ANALYZE` for port `8443`. It then creates two copies of `flow_bench`, checkpointing each with a different `variant_minimum_shredding_size`:

| Table | Setting | Effect |
| --- | ---: | --- |
| `flow_bench_unshredded` | `-1` | Disables shredding |
| `flow_bench_shredded` | `30000` | Enables shredding at the default threshold |

The final two queries filter on `log_event.dst_port::INTEGER = 443`; both must return **25,000**. Compare their query profiles as well as their counts. Timings can vary on this small dataset. If either count is `2`, rerun `flow_bench_shredding.py` before rerunning the SQL.

## 3. Export with two shredding strategies

[export_data.SQL](export_data.SQL) exports the same `flow_bench` table twice:

```sh
duckdb shredded.duckdb < export_data.SQL
```

| File | Export strategy |
| --- | --- |
| `flow_bench_auto.parquet` | Lets DuckDB choose the `VARIANT` shredding layout |
| `flow_bench_explicit.parquet` | Declares `src_ip`, `dst_port`, and `action` as the typed `STRUCT` fields |

The explicit schema controls which shared fields receive typed columns; it does not discard other event data. Fields outside that schema remain available through the `VARIANT` fallback representation.

## 4. Verify the Parquet exports

These checks use the DuckDB CLI in memory and do not modify `shredded.duckdb`.

### Check row counts and status types

```sh
duckdb <<'SQL'
SELECT
    'auto' AS export,
    COUNT(*) AS total_rows,
    COUNT(*) FILTER (WHERE variant_type(log_event, 'status') IN ('INT32', 'INT64', 'UINT64', 'INTEGER')) AS numeric_status,
    COUNT(*) FILTER (WHERE variant_type(log_event, 'status') = 'VARCHAR') AS string_status,
    COUNT(*) FILTER (WHERE variant_type(log_event, 'status') = 'OBJECT') AS object_status
FROM 'flow_bench_auto.parquet'
UNION ALL
SELECT
    'explicit',
    COUNT(*),
    COUNT(*) FILTER (WHERE variant_type(log_event, 'status') IN ('INT32', 'INT64', 'UINT64', 'INTEGER')),
    COUNT(*) FILTER (WHERE variant_type(log_event, 'status') = 'VARCHAR'),
    COUNT(*) FILTER (WHERE variant_type(log_event, 'status') = 'OBJECT')
FROM 'flow_bench_explicit.parquet';
SQL
```

Both exports must contain 50,000 rows: 25,000 numeric statuses, 12,500 strings, and 12,500 objects.

### Check logical equivalence

Compare rows in both directions so that duplicates are included in the check:

```sh
duckdb <<'SQL'
WITH differences AS (
    (
        SELECT * FROM 'flow_bench_auto.parquet'
        EXCEPT ALL
        SELECT * FROM 'flow_bench_explicit.parquet'
    )
    UNION ALL
    (
        SELECT * FROM 'flow_bench_explicit.parquet'
        EXCEPT ALL
        SELECT * FROM 'flow_bench_auto.parquet'
    )
)
SELECT COUNT(*) AS differing_rows FROM differences;
SQL
```

The expected result is **`differing_rows = 0`**. The files use different physical layouts, but they must contain the same logical `row_id` and `log_event` values.

You can also confirm that both files expose the same logical columns and support the same `VARIANT` queries:

```sql
DESCRIBE SELECT * FROM 'flow_bench_auto.parquet';
DESCRIBE SELECT * FROM 'flow_bench_explicit.parquet';

SELECT
    row_id,
    log_event.src_ip::VARCHAR AS src_ip,
    log_event.dst_port::INTEGER AS dst_port,
    variant_type(log_event, 'status') AS status_category
FROM 'flow_bench_auto.parquet'
WHERE row_id <= 4
ORDER BY row_id;
```

The sample query returns the same four status categories shown in section 1. Repeat it against `flow_bench_explicit.parquet` to compare the results.

### Inspect the physical layout

Use `parquet_metadata` to compare typed paths and their storage sizes:

```sh
duckdb <<'SQL'
WITH metadata AS (
    SELECT 'auto' AS export, *
    FROM parquet_metadata('flow_bench_auto.parquet')
    UNION ALL
    SELECT 'explicit' AS export, *
    FROM parquet_metadata('flow_bench_explicit.parquet')
)
SELECT
    export,
    path_in_schema,
    type,
    SUM(num_values) AS total_values,
    SUM(total_compressed_size) AS compressed_bytes,
    SUM(total_uncompressed_size) AS uncompressed_bytes
FROM metadata
GROUP BY ALL
ORDER BY path_in_schema, export;
SQL
```

The important differences are:

- Automatic shredding creates typed paths for shared, rare, and polymorphic fields, including `debug_trace`, `geo_asn`, `policy_id`, and `status`.
- Explicit shredding creates typed paths only for `src_ip`, `dst_port`, and `action`; other fields contribute to the larger `log_event, value` fallback path.
- The explicitly declared `dst_port INTEGER` is stored as physical `INT32`, while the automatically inferred field is `INT64` in this dataset.

Thus, the exports are **logically equivalent, not structurally identical**.

## 5. Benchmark the Parquet files

After generating and verifying both exports, run [bench_parquet.py](bench_parquet.py):

```sh
uv run bench_parquet.py
```

The script runs one warm-up followed by ten timed executions of each query and reports file size, minimum time, and average time:

| Query | Access pattern |
| --- | --- |
| `filtered_shared_fields` | Filter `dst_port = 443` and group by `src_ip` |
| `rare_field_filter` | Find rows containing `geo_asn` |
| `polymorphic_status` | Group by the runtime `status` type and handle each shape safely |

Expect six result rows: three queries for each export. Compare `auto` and `explicit` within each query, and rerun the benchmark before drawing performance conclusions. Results depend on the machine, DuckDB version, cache state, and dataset.

For this dataset, explicit shredding is not necessarily smaller or faster: fields omitted from the explicit schema still need fallback storage. In one local DuckDB 2.0.1 run, the automatic export was 262,466 bytes and the explicit export was 306,962 bytes. Treat these sizes and all timings as observed results, not universal performance guarantees.

## `VARIANT` reference

| Expression | Purpose |
| --- | --- |
| `'...'::JSON::VARIANT` | Parse JSON text and convert it to a `VARIANT` |
| `log_event.dst_port::INTEGER` | Access a field with dot notation and cast it to an integer |
| `variant_extract(v, key)` | Extract a field as a `VARIANT` for further inspection |
| `variant_extract_string(v, key)` | Read a field as `VARCHAR`, returning `NULL` if absent |
| `variant_exists(v, key)` | Check whether a key is present |
| `variant_type(v[, key])` | Get the runtime type category, such as `UINT64`, `VARCHAR`, or `OBJECT` |
| `variant_typeof(v)` | Get the detailed runtime type description |
| `variant_keys(v[, key])` | List the keys of an object |
