# /// script
# requires-python = ">=3.11"
# dependencies = [
#     "duckdb==2.0.1",
# ]
# ///

from pathlib import Path
import time
import duckdb

FILES = {
    "auto": Path("flow_bench_auto.parquet"),
    "explicit": Path("flow_bench_explicit.parquet"),
}

QUERIES = {
    "filtered_shared_fields": """
        SELECT
            log_event.src_ip::VARCHAR AS src_ip,            COUNT(*) AS cnt
        FROM '{path}'
        WHERE log_event.dst_port::INTEGER = 443
        GROUP BY 1
        ORDER BY 1
    """,
    "rare_field_filter": """
        SELECT
            COUNT(*) AS geo_rows,
            MIN(log_event.geo_asn::VARCHAR) AS sample_asn
        FROM '{path}'
        WHERE variant_exists(log_event, 'geo_asn')
    """,
    "polymorphic_status": """
        SELECT
            variant_type(log_event, 'status') AS status_cat,
            COUNT(*) AS rows,
            COUNT(
                CASE
                    WHEN variant_type(log_event, 'status') IN ('INT32', 'INT64', 'UINT64', 'INTEGER')
                        THEN log_event.status::INTEGER
                END
            ) AS num_count,
            COUNT(
                CASE
                    WHEN variant_type(log_event, 'status') = 'VARCHAR'
                        THEN variant_extract_string(log_event, 'status')
                    WHEN variant_type(log_event, 'status') = 'OBJECT'
                        THEN variant_extract_string(variant_extract(log_event, 'status'), 'reason')
                END
            ) AS detail_count
        FROM '{path}'
        GROUP BY 1
        ORDER BY 1
    """,
}
def run_bench(con: duckdb.DuckDBPyConnection, sql_template: str, path: Path, runs: int = 10) -> tuple[float, float]:
    sql = sql_template.format(path=path.as_posix())
    # Warm-up run
    con.sql(sql).fetchall()

    times_ms: list[float] = []
    for _ in range(runs):
        t0 = time.perf_counter()
        con.sql(sql).fetchall()
        times_ms.append((time.perf_counter() - t0) * 1000.0)

    return min(times_ms), sum(times_ms) / len(times_ms)


def main() -> None:
    con = duckdb.connect()
    results: list[tuple[str, str, int, float, float]] = []

    for label, path in FILES.items():
        size_bytes = path.stat().st_size
        for q_name, q_sql in QUERIES.items():
            best_ms, avg_ms = run_bench(con, q_sql, path, runs=10)
            results.append((label, q_name, size_bytes, round(best_ms, 2), round(avg_ms, 2)))

    con.execute(
        "CREATE TEMP TABLE bench_results (mode VARCHAR, query_name VARCHAR, file_bytes BIGINT, min_ms DOUBLE, avg_ms DOUBLE)"
    )
    con.executemany("INSERT INTO bench_results VALUES (?, ?, ?, ?, ?)", results)
    con.sql("SELECT * FROM bench_results ORDER BY query_name, mode").show()


if __name__ == "__main__":
    main()
