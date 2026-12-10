# ClickBench 1M smoke — 2026-12-10

First 1,000,000 rows of the official ClickBench `hits` TSV, loaded into a single-node PostgreSQL endpoint with the default `vortex-compact` format. This is a smoke test, not a ClickBench score.

## Environment

- Commit: `e7236b0a4dc4` (`main`, DataFusion 56 / Arrow 60)
- Binary: `lakesoul pg_endpoint`, release build
- Endpoint: local `127.0.0.1:55434`, one coordinator, no worker
- `--worker-threads 8`, `--memory-limit 16Gi`, `DATAFUSION_EXECUTION_TARGET_PARTITIONS=8`
- Warehouse: local filesystem `file:///tmp/opencode/clickbench-smoke/warehouse`
- Table: `hits`, 105 columns, append-only, no primary key, `vortex-compact`

## Load

- Rows: 1,000,000
- `COPY` wall time: 20.15 s
- Peak server RSS during load: 442,292 KiB (~432 MiB)
- Warehouse size: 60,763,556 bytes (~58 MiB), one Vortex file
- Reference PostgreSQL 14 load of the same TSV: 10.92 s (row store)

## Query run

- Runner: `uv run --with psycopg[binary] python run_queries.py`
- Protocol: extended query with `binary=False` (text results), autocommit, 120 s statement timeout
- 1 warmup pass, 3 measured passes; each statement fully drained
- 43/43 queries succeeded in every pass
- Total measured time across 129 executions: 6.334 s
- Sum of per-query best times: 1.955 s; sum of per-query medians: 2.105 s
- Same 43 queries on a local PostgreSQL 14 with the same 1M rows: 25.86 s total, all 43 succeeded; row counts matched the endpoint for every query

## Per-query

`best`/`median` are over 3 measured passes. `ref` is the first PostgreSQL 14 pass. Row counts are from the endpoint.

| Query | Rows | Best (s) | Median (s) | Ref PG (s) |
|---|---:|---:|---:|---:|
| q01 | 1 | 0.004 | 0.004 | 3.263 |
| q02 | 1 | 0.005 | 0.005 | 0.140 |
| q03 | 1 | 0.004 | 0.005 | 0.122 |
| q04 | 1 | 0.004 | 0.004 | 0.071 |
| q05 | 1 | 0.011 | 0.012 | 0.259 |
| q06 | 1 | 0.015 | 0.015 | 0.467 |
| q07 | 1 | 0.004 | 0.004 | 0.070 |
| q08 | 5 | 0.005 | 0.005 | 0.107 |
| q09 | 10 | 0.018 | 0.020 | 0.422 |
| q10 | 10 | 0.025 | 0.028 | 0.556 |
| q11 | 10 | 0.010 | 0.011 | 0.216 |
| q12 | 10 | 0.010 | 0.011 | 0.217 |
| q13 | 10 | 0.013 | 0.013 | 0.145 |
| q14 | 10 | 0.016 | 0.017 | 0.361 |
| q15 | 10 | 0.016 | 0.017 | 0.245 |
| q16 | 10 | 0.014 | 0.015 | 0.122 |
| q17 | 10 | 0.033 | 0.035 | 0.379 |
| q18 | 10 | 0.031 | 0.034 | 0.165 |
| q19 | 10 | 0.062 | 0.064 | 0.672 |
| q20 | 0 | 0.005 | 0.005 | 0.067 |
| q21 | 1 | 0.024 | 0.025 | 0.121 |
| q22 | 1 | 0.024 | 0.026 | 0.159 |
| q23 | 10 | 0.054 | 0.059 | 0.174 |
| q24 | 10 | 0.188 | 0.228 | 0.122 |
| q25 | 10 | 0.012 | 0.012 | 0.124 |
| q26 | 10 | 0.010 | 0.011 | 0.124 |
| q27 | 10 | 0.010 | 0.010 | 0.121 |
| q28 | 2 | 0.047 | 0.047 | 0.159 |
| q29 | 2 | 0.291 | 0.292 | 1.753 |
| q30 | 1 | 0.344 | 0.377 | 0.378 |
| q31 | 10 | 0.013 | 0.014 | 0.251 |
| q32 | 10 | 0.016 | 0.017 | 0.289 |
| q33 | 10 | 0.041 | 0.044 | 1.802 |
| q34 | 10 | 0.136 | 0.149 | 1.639 |
| q35 | 10 | 0.133 | 0.141 | 1.949 |
| q36 | 10 | 0.013 | 0.015 | 0.167 |
| q37 | 10 | 0.066 | 0.075 | 2.996 |
| q38 | 10 | 0.024 | 0.025 | 1.061 |
| q39 | 10 | 0.015 | 0.018 | 0.330 |
| q40 | 10 | 0.151 | 0.156 | 3.393 |
| q41 | 10 | 0.013 | 0.015 | 0.244 |
| q42 | 0 | 0.012 | 0.014 | 0.237 |
| q43 | 10 | 0.013 | 0.013 | 0.200 |

## Caveats

- 1M rows are the first rows of the dataset, not a uniform sample; cardinalities differ from the 100M run.
- Local filesystem and a single Vortex file; no S3/RustFS, worker, or distributed scan overhead.
- No cold-cache protocol; results are warm/loopback numbers.
- Query result values were not compared; only status, row count, and latency. The row-count comparison against PostgreSQL is a smoke check, not a correctness certification.
