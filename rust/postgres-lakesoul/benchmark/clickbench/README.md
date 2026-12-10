# ClickBench 1M smoke

A local, single-coordinator smoke test for the PostgreSQL endpoint. It loads
the first 1,000,000 rows of ClickBench's `hits` TSV into a LakeSoul table with
the default `vortex-compact` format and runs the 43 PostgreSQL ClickBench
queries sequentially.

This is not a ClickBench score: the subset is 1% of the published dataset, the
coordinator runs without a worker, and the run does not implement ClickBench's
cold-cache protocol. It is a compatibility and latency sanity check before a
full 100M-row run.

## Data

The official dataset is published as
`https://datasets.clickhouse.com/hits_compatible/hits.tsv.gz` (about 16.3 GB
compressed, 100M rows, 105 columns). Extract the first million rows without
downloading and storing the whole file:

```sh
curl -sL https://datasets.clickhouse.com/hits_compatible/hits.tsv.gz \
  | gzip -dc \
  | head -n 1000000 \
  > /tmp/clickbench/hits_1m.tsv
```

The 1M TSV is about 740 MiB. The first million rows are not a uniform sample of
the full dataset; use this run only for SQL/format and rough latency checks.

## Create the endpoint

Build the merged binary and start one local coordinator. The metadata
PostgreSQL and warehouse locations are local; no S3 service is required.

```sh
nix develop -c cargo -q build --release -p lakesoul

export LAKESOUL_PG_URL='jdbc:postgresql://127.0.0.1:5432/lakesoul_test?stringtype=unspecified'
export LAKESOUL_PG_USERNAME='lakesoul_test'
export LAKESOUL_PG_PASSWORD='lakesoul_test'

rust/target/release/lakesoul pg_endpoint \
  --bind 127.0.0.1 --port 55434 \
  --warehouse-prefix file:///tmp/clickbench/warehouse \
  --worker-threads 8 \
  --memory-limit 16Gi \
  --metrics-addr 127.0.0.1:19094
```

Create a namespace/database and the 105-column append-only table:

```sh
psql -h 127.0.0.1 -p 55434 -U lakesoul_test -d default \
  -c 'CREATE DATABASE clickbench_smoke;'
psql -h 127.0.0.1 -p 55434 -U lakesoul_test -d clickbench_smoke \
  -v ON_ERROR_STOP=1 -f create.sql
```

`create.sql` is the ClickBench PostgreSQL schema with
`WITH (append_only = true, file_format = 'vortex-compact')`. The table has no
primary key because the benchmark table has none.

## Load and run

Single-node sessions use one execution partition unless the environment asks
for more; the smoke run uses eight:

```sh
export DATAFUSION_EXECUTION_TARGET_PARTITIONS=8

/usr/bin/time -f 'load elapsed=%e s' \
  psql -h 127.0.0.1 -p 55434 -U lakesoul_test -d clickbench_smoke \
    -v ON_ERROR_STOP=1 \
    -c "\\copy hits FROM '/tmp/clickbench/hits_1m.tsv'"

psql -h 127.0.0.1 -p 55434 -U lakesoul_test -d clickbench_smoke \
  -c 'SELECT count(*) FROM hits;'

uv run --with 'psycopg[binary]' python run_queries.py \
  --dsn 'host=127.0.0.1 port=55434 dbname=clickbench_smoke user=lakesoul_test' \
  --warmup 1 --iterations 1 \
  --out results/20261210-1m-vortex/queries.jsonl
```

`run_queries.py` executes each statement through the extended protocol,
fetches every row, records client-observed latency, and writes one JSONL
record per query plus a `.summary.json`. Errors are recorded and do not abort
the remaining queries.

## Results

The checked-in summary for this smoke run is
[`report-20261210-1m-vortex.md`](report-20261210-1m-vortex.md). Raw JSONL and
per-query records are written under `results/`, which is git-ignored.

## Queries

`queries.sql` is copied from
[`postgresql/queries.sql`](https://github.com/ClickHouse/ClickBench/blob/main/postgresql/queries.sql)
and is Apache-2.0. It contains the 43 standard PostgreSQL queries, one per
line. The file is unmodified except for its header.

## Scope

- Coordinator only; no `lakesoul worker`, no distributed execution.
- Local filesystem warehouse; no S3/RustFS latency.
- One warmup pass and one measured pass, not ClickBench's three runs and not a
  true cold-cache run.
- The 1M subset has different cardinalities from the 100M dataset; only use it
  to catch SQL/type/codec problems and to estimate full-run cost.
