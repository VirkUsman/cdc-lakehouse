"""Run the dbt project in-process against a lake root."""

from __future__ import annotations

import os
import time
from dataclasses import dataclass
from pathlib import Path

DBT_DIR = Path(os.environ.get("CDC_DBT_DIR", Path(__file__).resolve().parents[2] / "dbt"))


@dataclass
class DbtResult:
    success: bool
    seconds: float
    node_results: dict[str, str]


def warehouse_path(root: Path) -> Path:
    return Path(root) / "warehouse.duckdb"


def run_dbt(root: str | Path, *args: str, quiet: bool = True) -> DbtResult:
    """`run_dbt(root, "build", "--full-refresh")`. Paths are passed by environment
    so the project itself stays free of machine-specific settings."""
    from dbt.cli.main import dbtRunner

    root = Path(root).resolve()
    os.environ["CDC_WAREHOUSE"] = str(warehouse_path(root))
    os.environ["CDC_BRONZE"] = str(root / "bronze")
    os.environ.setdefault("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
    cmd = [
        *args,
        "--project-dir",
        str(DBT_DIR),
        "--profiles-dir",
        str(DBT_DIR),
        "--target-path",
        str(root / "_dbt" / "target"),
        "--log-path",
        str(root / "_dbt" / "logs"),
    ]
    if quiet:
        cmd += ["--quiet"]
    t0 = time.perf_counter()
    res = dbtRunner().invoke(cmd)
    seconds = time.perf_counter() - t0
    # dbt keeps its adapter, and so the DuckDB file handle, alive after a run.
    # Release it so the warehouse can be opened by the caller.
    from dbt.adapters.factory import reset_adapters

    reset_adapters()
    nodes: dict[str, str] = {}
    if res.result is not None and hasattr(res.result, "__iter__"):
        for r in res.result:
            nodes[r.node.name] = str(r.status)
    if res.exception is not None:
        raise RuntimeError(f"dbt failed to start: {res.exception}") from res.exception
    return DbtResult(res.success, seconds, nodes)
