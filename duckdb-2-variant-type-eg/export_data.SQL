-- Option A: Auto-shredding on export
COPY flow_bench TO 'flow_bench_auto.parquet' (FORMAT parquet);

-- Option B: Explicit shredding schema for shared fields
COPY flow_bench TO 'flow_bench_explicit.parquet' (
    FORMAT parquet,
    SHREDDING {
        'log_event': 'STRUCT(src_ip VARCHAR, dst_port INTEGER, action VARCHAR)'
    }
);
