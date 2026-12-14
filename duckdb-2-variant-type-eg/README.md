# DuckDB 2 `VARIANT` examples

These examples store simulated network flow logs in a single `VARIANT` column, `flow_bench.log_event`. Every event has `src_ip`, `dst_port`, and `action`, but only some include `debug_trace`, `geo_asn`, or `policy_id`. Even the type of `status` varies from row to row.

## Query four events

From the project directory, run [flow_bench.py](flow_bench.py) with [uv](https://docs.astral.sh/uv/):

```sh
uv run flow_bench.py
```

Both scripts declare Python 3.11+ and pin DuckDB 2.0.1 inline. `uv run` handles those dependencies without `uv sync`. If you use the project environment instead, [pyproject.toml](pyproject.toml) requires Python 3.15+ and DuckDB 2.0.1 or later.

**Both scripts create or replace `flow_bench` in `shredded.duckdb` in the current directory.** The last script you run determines which rows the SQL queries use.

The query checks `variant_type(log_event, 'status')` before casting. It keeps numeric codes in `status_code_num`, returns strings as `status_detail`, and extracts `reason` from nested objects. Here are the relevant output columns:

| `row_id` | `status_category` | `status_code_num` | `status_detail` |
| ---: | --- | ---: | --- |
| 1 | `UINT64` | 200 | `NULL` |
| 2 | `VARCHAR` | `NULL` | `403_FORBIDDEN` |
| 3 | `UINT64` | 204 | `NULL` |
| 4 | `OBJECT` | `NULL` | `ok` |

## Compare storage with and without shredding

Shredding lets DuckDB store frequently occurring fields of a `VARIANT` as separate columns. To try it, run [flow_bench_shredding.py](flow_bench_shredding.py). It generates 50,000 events, above the default 30,000-row threshold, and runs `CHECKPOINT`.

```sh
uv run flow_bench_shredding.py
```

The script prints a summary followed by four sample events. Expect **25,000 numeric**, **12,500 string**, and **12,500 object** statuses.

Next, run [sqls.sql](sqls.sql) with the [DuckDB CLI](https://duckdb.org/) from the same directory:

```sh
duckdb shredded.duckdb < sqls.sql
```

The SQL inspects event types and keys, groups rows by `status` type, and runs `EXPLAIN ANALYZE` for port `8443`. It then creates or replaces two copies of `flow_bench`, checkpointing each with a different `variant_minimum_shredding_size`:

| Table | Setting | Effect |
| --- | ---: | --- |
| `flow_bench_unshredded` | `-1` | Disables shredding |
| `flow_bench_shredded` | `30000` | Allows shredding at the default threshold |

The final two queries filter on `log_event.dst_port::INTEGER = 443`. Both should count **25,000 rows**. Compare the table scans in the two query profiles, not just the counts. Timings can vary on this small dataset. If both counts are `2`, rerun the 50,000-row script before running the SQL again.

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
