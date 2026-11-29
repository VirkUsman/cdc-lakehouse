"""Throughput on a generated event stream.

    python bench/bench.py --events 1000000

Steps, each timed:
  1. generate the events (deterministic, seed 42)
  2. ingest into bronze in 100k-event batches
  3. dbt run on the first 90% of the data (initial build)
  4. ingest the last 10%, dbt run incrementally
  5. dbt run --full-refresh on 100% of the data
  6. check that the incremental and full-refresh results are identical
  7. dbt test on the full result
"""

import argparse
import json
import os
import platform
import shutil
import subprocess
import sys
import time
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from cdc_lakehouse.dbt_runner import run_dbt  # noqa: E402
from cdc_lakehouse.generator import GenConfig, generate  # noqa: E402
from cdc_lakehouse.ingest import ingest  # noqa: E402


def du(path):
    return sum(f.stat().st_size for f in Path(path).rglob("*") if f.is_file())


def count_lines(files):
    n = 0
    for f in files:
        with open(f, "rb") as fh:
            n += sum(1 for _ in fh)
    return n


def compare(root):
    """Diff the incremental copy against the full-refresh warehouse, both directions."""
    root = Path(root)
    con = duckdb.connect(":memory:")
    con.execute(f"attach '{root / 'incremental.duckdb'}' as inc (read_only)")
    con.execute(f"attach '{root / 'warehouse.duckdb'}' as full_ (read_only)")
    result = {}
    for tbl, drop in [
        ("silver_orders", "_batch_seq"),
        ("silver_customers", "_batch_seq"),
        ("gold_daily_revenue", None),
        ("gold_customer_value", None),
    ]:
        cols = [r[0] for r in con.execute(f"describe inc.{tbl}").fetchall() if r[0] != drop]
        sel = ", ".join(f'"{c}"' for c in cols)
        d1 = con.execute(
            f"select count(*) from (select {sel} from inc.{tbl} except "
            f"select {sel} from full_.{tbl})"
        ).fetchall()[0][0]
        d2 = con.execute(
            f"select count(*) from (select {sel} from full_.{tbl} except "
            f"select {sel} from inc.{tbl})"
        ).fetchall()[0][0]
        n = con.execute(f"select count(*) from full_.{tbl}").fetchall()[0][0]
        result[tbl] = {"rows": n, "diff_rows": d1 + d2}
    print(json.dumps(result))


def main():
    if len(sys.argv) == 3 and sys.argv[1] == "--compare":
        return compare(sys.argv[2])
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", type=int, default=1_000_000)
    ap.add_argument("--root", default=str(Path(__file__).resolve().parents[1] / "data" / "bench"))
    ap.add_argument("--keep", action="store_true")
    ap.add_argument("--out", default=str(Path(__file__).parent / "results" / "latest.json"))
    args = ap.parse_args()
    root = Path(args.root)
    shutil.rmtree(root, ignore_errors=True)
    out = {}

    t = time.perf_counter()
    st = generate(root, GenConfig(n_events=args.events, batch_events=100_000, seed=42))
    gen_s = time.perf_counter() - t
    orders = sorted((root / "events" / "orders").glob("*.jsonl"))
    customers = sorted((root / "events" / "customers").glob("*.jsonl"))
    out["generate"] = {
        "events": st.events,
        "lines": st.lines,
        "seconds": gen_s,
        "events_per_sec": st.events / gen_s,
        "jsonl_mb": du(root / "events") / 1e6,
    }
    print(f"generate: {st.events} events ({st.lines} lines) in {gen_s:.1f}s")

    def ingest_files(table, files):
        rows, secs = 0, 0.0
        for f in files:
            r = ingest(root, table, [f])
            rows += r.rows
            secs += r.seconds
        return rows, secs

    head, tail = orders[:-1], orders[-1:]
    r1, s1 = ingest_files("customers", customers)
    r2, s2 = ingest_files("orders", head)
    out["ingest_initial"] = {
        "lines": r1 + r2,
        "seconds": s1 + s2,
        "lines_per_sec": (r1 + r2) / (s1 + s2),
    }
    print(
        f"ingest initial: {r1 + r2} lines in {s1 + s2:.1f}s = {(r1 + r2) / (s1 + s2):,.0f} lines/s"
    )

    run_dbt(root, "parse")  # warm the manifest cache so every timed run starts equal
    res = run_dbt(root, "run")
    assert res.success
    out["dbt_initial_run_s"] = res.seconds
    print(f"dbt run, initial build on first 90%: {res.seconds:.1f}s")

    r3, s3 = ingest_files("orders", tail)
    out["ingest_last_batch"] = {"lines": r3, "seconds": s3, "lines_per_sec": r3 / s3}
    print(f"ingest last batch: {r3} lines in {s3:.2f}s = {r3 / s3:,.0f} lines/s")

    res = run_dbt(root, "run")
    assert res.success
    out["dbt_incremental_run_s"] = res.seconds
    print(f"dbt run, incremental on last batch ({r3} lines): {res.seconds:.1f}s")
    # dbt's adapter keeps the file open in this process, so snapshot the WAL with it
    shutil.copy(root / "warehouse.duckdb", root / "incremental.duckdb")
    if (root / "warehouse.duckdb.wal").exists():
        shutil.copy(root / "warehouse.duckdb.wal", root / "incremental.duckdb.wal")

    res = run_dbt(root, "run", "--full-refresh")
    assert res.success
    out["dbt_full_refresh_run_s"] = res.seconds
    print(f"dbt run --full-refresh on 100%: {res.seconds:.1f}s")
    out["speedup_incremental_vs_full"] = (
        out["dbt_full_refresh_run_s"] / out["dbt_incremental_run_s"]
    )

    identical = json.loads(
        subprocess.run(
            [sys.executable, __file__, "--compare", str(root)],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
    )
    out["incremental_equals_full_refresh"] = identical
    print("incremental vs full refresh:", json.dumps(identical))
    assert all(v["diff_rows"] == 0 for v in identical.values())

    res = run_dbt(root, "test")
    out["dbt_test_s"] = res.seconds
    out["dbt_tests"] = {
        "total": len(res.node_results),
        "passed": sum(v == "pass" for v in res.node_results.values()),
        "not_passed": {k: v for k, v in res.node_results.items() if v != "pass"},
    }
    print(f"dbt test: {out['dbt_tests']} in {res.seconds:.1f}s")

    out["sizes_mb"] = {
        "events_jsonl": du(root / "events") / 1e6,
        "bronze_parquet": du(root / "bronze") / 1e6,
        "warehouse_duckdb": (root / "warehouse.duckdb").stat().st_size / 1e6,
    }
    out["rows"] = {t: v["rows"] for t, v in identical.items()}
    out["meta"] = {
        "machine": platform.platform(),
        "cpus": os.cpu_count(),
        "python": platform.python_version(),
        "duckdb": duckdb.__version__,
    }
    Path(args.out).parent.mkdir(exist_ok=True)
    Path(args.out).write_text(json.dumps(out, indent=2))
    if not args.keep:
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
