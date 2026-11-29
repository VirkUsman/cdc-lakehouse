from __future__ import annotations

import argparse
import sys
from pathlib import Path

from . import schema as sch
from .dbt_runner import run_dbt
from .generator import GenConfig, generate
from .ingest import ingest


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="cdc-lakehouse")
    sub = ap.add_subparsers(dest="cmd", required=True)

    g = sub.add_parser("generate", help="write deterministic CDC events as JSONL")
    g.add_argument("root")
    g.add_argument("--events", type=int, default=100_000)
    g.add_argument("--seed", type=int, default=42)
    g.add_argument("--batch-events", type=int, default=100_000)
    g.add_argument("--ooo", type=float, default=0.05, help="fraction delivered out of order")
    g.add_argument("--dups", type=float, default=0.02, help="fraction delivered twice")

    i = sub.add_parser("ingest", help="append event files for one table to bronze")
    i.add_argument("root")
    i.add_argument("table")
    i.add_argument("files", nargs="+")
    i.add_argument("--allow-breaking", action="store_true")

    d = sub.add_parser("dbt", help="run dbt against the lake root: dbt <root> build ...")
    d.add_argument("root")
    d.add_argument("dbt_args", nargs=argparse.REMAINDER)

    a = ap.parse_args(argv)
    if a.cmd == "generate":
        cfg = GenConfig(a.events, a.seed, a.batch_events, a.ooo, 400, a.dups)
        st = generate(a.root, cfg)
        print(f"{st.events} events, {st.lines} lines (with duplicates), {len(st.files)} files")
        return 0
    if a.cmd == "ingest":
        try:
            r = ingest(a.root, a.table, a.files, allow_breaking=a.allow_breaking)
        except sch.SchemaViolation as exc:
            print(f"schema check failed, nothing written: {exc}", file=sys.stderr)
            return 3
        print(
            f"{r.rows} rows -> batch {r.batch_seq} in {r.seconds:.2f}s (schema v{r.schema_version})"
        )
        for issue in r.issues:
            print("  " + issue.describe())
        return 0
    res = run_dbt(Path(a.root), *(a.dbt_args or ["build"]), quiet=False)
    return 0 if res.success else 1


if __name__ == "__main__":
    sys.exit(main())
