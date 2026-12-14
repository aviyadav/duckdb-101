# /// script
# requires-python = ">=3.11"
# dependencies = [
#     "duckdb==2.0.1",
# ]
# ///

from pathlib import Path
import duckdb

DB_PATH = Path("shredded.duckdb")

SETUP_SQL = """
CREATE OR REPLACE TABLE flow_bench (
    row_id INTEGER,
    log_event VARIANT
);


INSERT INTO flow_bench VALUES
    -- 1. Shared fields (src_ip, dst_port, action) + numeric status + rare debug field
    (1, '{"src_ip": "10.0.1.12", "dst_port": 443, "action": "ACCEPT", "status": 200, "debug_trace": "tx-991"}'::JSON::VARIANT),
    -- 2. Shared fields + string status (mixed type) + rare geo field
    (2, '{"src_ip": "10.0.1.15", "dst_port": 8443, "action": "REJECT", "status": "403_FORBIDDEN", "geo_asn": 15169}'::JSON::VARIANT),
    -- 3. Shared fields + numeric status + rare policy field
    (3, '{"src_ip": "10.0.2.8",  "dst_port": 443, "action": "ACCEPT", "status": 204, "policy_id": "pol-alpha"}'::JSON::VARIANT),
    -- 4. Shared fields + string/object status + nested object in a mixed-shape field
    (4, '{"src_ip": "10.0.3.21", "dst_port": 53,  "action": "ACCEPT", "status": {"code": 0, "reason": "ok"}}'::JSON::VARIANT);

"""

QUERY_SQL = """

SELECT
    row_id,
    -- Shared fields
    variant_extract_string(log_event, 'src_ip') AS src_ip,
    log_event.dst_port::INTEGER AS dst_port,

    -- Rare / optional fields (NULL when absent in a row)
    variant_extract_string(log_event, 'debug_trace') AS debug_trace,
    variant_extract_string(log_event, 'geo_asn') AS geo_asn,
    variant_exists(log_event, 'policy_id') AS has_policy_id,

    -- Inspect runtime type of log_event.status
    variant_typeof(log_event.status) AS status_typeof,
    variant_type(log_event, 'status') AS status_category,
    CASE
        WHEN variant_type(log_event, 'status') IN ('INT32', 'INT64', 'UINT64', 'INTEGER')
            THEN log_event.status::INTEGER
        ELSE NULL
    END AS status_code_num,
    CASE
        WHEN variant_type(log_event, 'status') = 'VARCHAR'
            THEN variant_extract_string(log_event, 'status')
        WHEN variant_type(log_event, 'status') = 'OBJECT'
            THEN variant_extract_string(variant_extract(log_event, 'status'), 'reason')
        ELSE NULL
    END AS status_detail
FROM flow_bench
ORDER BY row_id;

"""

def main() -> None:
    with duckdb.connect(str(DB_PATH)) as con:
        con.execute(SETUP_SQL)
        con.sql(QUERY_SQL).show()

if __name__ == "__main__":
    main()
