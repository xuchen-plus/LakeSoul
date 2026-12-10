#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
"""Run the 43 ClickBench PostgreSQL queries sequentially against one endpoint.

The dataset is expected to be loaded already. Each statement is executed in
autocommit mode and fully drained; the measured time is the client-observed
time from execute to the last fetched row.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import psycopg


def load_queries(path: Path) -> list[tuple[str, str]]:
    lines = [line.strip() for line in path.read_text().splitlines()]
    statements = [line for line in lines if line and not line.startswith("--")]
    if len(statements) != 43:
        raise SystemExit(f"expected 43 queries in {path}, found {len(statements)}")
    return [(f"q{i:02}", sql) for i, sql in enumerate(statements, 1)]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dsn", required=True)
    parser.add_argument("--queries", type=Path, default=Path("queries.sql"))
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--warmup", type=int, default=0)
    parser.add_argument("--iterations", type=int, default=1)
    parser.add_argument("--timeout-seconds", type=float, default=120.0)
    args = parser.parse_args()

    queries = load_queries(args.queries)
    records: list[dict] = []
    failures = 0
    measured_seconds = 0.0
    args.out.parent.mkdir(parents=True, exist_ok=True)

    with args.out.open("w", encoding="utf-8") as out:
        connection = psycopg.connect(
            args.dsn, autocommit=True, connect_timeout=10
        )
        connection.execute(f"SET statement_timeout = '{int(args.timeout_seconds * 1000)}ms'")
        print(
            f"connected; queries={len(queries)} warmup={args.warmup} "
            f"iterations={args.iterations} timeout={args.timeout_seconds:g}s",
            file=sys.stderr,
            flush=True,
        )

        for iteration in range(-args.warmup, args.iterations):
            for query_id, sql in queries:
                started = time.perf_counter()
                try:
                    with connection.cursor(binary=False) as cursor:
                        cursor.execute(sql)
                        rows = cursor.fetchall()
                    status = "ok"
                    row_count = len(rows)
                    error = None
                except Exception as exc:  # psycopg errors and timeouts
                    status = "error"
                    row_count = None
                    error = str(exc)
                    failures += 1
                    try:
                        connection.rollback()
                    except Exception:
                        pass
                elapsed = time.perf_counter() - started
                record = {
                    "query": query_id,
                    "iteration": iteration,
                    "status": status,
                    "rows": row_count,
                    "seconds": round(elapsed, 6),
                    "error": error,
                }
                records.append(record)
                out.write(json.dumps(record, ensure_ascii=False) + "\n")
                out.flush()
                if iteration >= 0:
                    measured_seconds += elapsed
                marker = "warmup" if iteration < 0 else f"iter={iteration}"
                print(
                    f"{query_id} {marker} {status} {elapsed:.3f}s"
                    + (f" rows={row_count}" if row_count is not None else "")
                    + (f" error={error}" if error else ""),
                    file=sys.stderr,
                    flush=True,
                )

        connection.close()

    measured = [r for r in records if r["iteration"] >= 0]
    summary = {
        "queries": len(queries),
        "warmup": args.warmup,
        "iterations": args.iterations,
        "measured_queries": len(measured),
        "failures": failures,
        "measured_seconds": round(measured_seconds, 6),
        "records": records,
    }
    args.out.with_suffix(".summary.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False) + "\n"
    )
    print(
        f"done: measured={len(measured)} failures={failures} "
        f"total={measured_seconds:.3f}s",
        file=sys.stderr,
        flush=True,
    )
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
