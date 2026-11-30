# GPU-accelerated DuckDB analytics with Sirius

This project adapts NVIDIA’s [Sirius getting-started guide](https://developer.nvidia.com/blog/get-started-with-gpu-accelerated-duckdb-analytics-using-the-sirius-core-extension/) into a Python example. The guide queries a file-backed DuckDB table; [`example.py`](example.py) runs the same aggregation against a local Parquet file using an in-memory DuckDB connection.

Sirius is a GPU-native SQL engine distributed as a DuckDB core extension. DuckDB parses and optimizes the SQL, then Sirius executes supported query plans on an NVIDIA GPU. Unsupported queries fall back to DuckDB’s CPU engine without changing the SQL. Correct results alone do not prove the query ran on the GPU.

## Requirements

- Python 3.15 or newer and [uv](https://docs.astral.sh/uv/). The project uses DuckDB 2.0.1 or newer.
- An NVIDIA GPU with a compatible driver for GPU execution.
- Internet access for the first extension download. Sirius selects the CUDA backend for your driver; NVIDIA estimates the download at about 700 MB.
- The DuckDB CLI (2.0 or newer) only if you want to regenerate the sample data or follow the SQL walkthrough.

## Run the Python example

From the project directory, with `data/lineitem.parquet` present:

```sh
uv run example.py
```

The script creates a view over `data/lineitem.parquet`, installs Sirius from DuckDB’s core extension repository, and loads it into the current connection. No local Sirius build is needed. On the first run, loading the extension may trigger a CUDA backend download; give it a few minutes to finish.

The query groups TPC-H line items by return flag and sums their quantities. For the sample at scale factor `0.01`, the expected totals are:

| Return flag | Total quantity |
| --- | ---: |
| A | 380456.00 |
| N | 774222.00 |
| R | 381449.00 |

## Generate the sample data or run the SQL walkthrough

If the Parquet files are missing, generate them from a new file-backed database. Run these commands from the project directory:

```sh
mkdir -p data
duckdb getting_started.duckdb
```

In the DuckDB shell, generate the TPC-H tables and checkpoint so Sirius can read the native tables:

```sql
INSTALL AND LOAD tpch;
CALL dbgen(sf = 0.01);
CHECKPOINT;
```

To try the native-table version from NVIDIA’s guide, run this in the same shell:

```sql
INSTALL AAND LOAD sirius;

SELECT l_returnflag, SUM(l_quantity) AS total_quantity
FROM lineitem
GROUP BY l_returnflag
ORDER BY l_returnflag;
```

To regenerate the Python input, export `lineitem` to Parquet. The other exports are optional; `example.py` only reads `lineitem.parquet`.

```sql
COPY lineitem TO 'data/lineitem.parquet' (FORMAT PARQUET);
COPY customer TO 'data/customer.parquet' (FORMAT PARQUET);
COPY nation TO 'data/nation.parquet' (FORMAT PARQUET);
COPY orders TO 'data/order.parquet' (FORMAT PARQUET);
COPY part TO 'data/part.parquet' (FORMAT PARQUET);
COPY partsupp TO 'data/partsupp.parquet' (FORMAT PARQUET);
COPY region TO 'data/region.parquet' (FORMAT PARQUET);
COPY supplier TO 'data/supplier.parquet' (FORMAT PARQUET);
```

## Performance context

The small dataset is for checking setup, not measuring speedup. NVIDIA’s guide reports 3.25× to 5.50× speedups for tuned two-GPU configurations over the best tested CPU configurations on its TPC-H-derived workloads, with about 79% lower query-time compute cost at 10 TB. Those results used pinned development builds and different result-output handling for CPU and GPU runs; this project does not reproduce those benchmarks.
