import glob
import json
from pathlib import Path

import duckdb

from cdc_lakehouse.dbt_runner import warehouse_path


def event(table, op, lsn, row, before=None, ts=1_767_225_600_000):
    key = {"orders": "order_id", "customers": "customer_id"}[table]
    assert row is None or key in row
    return {
        "op": op,
        "ts_ms": ts + lsn,
        "source": {"db": "shop", "table": table, "lsn": lsn},
        "before": before,
        "after": None if op == "d" else row,
    }


def write_events(path, events):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(json.dumps(e) for e in events) + "\n")
    return path


def order(oid, status="new", amount=1000, customer=1, country="US", day="2026-01-01", **extra):
    return {
        "order_id": oid,
        "customer_id": customer,
        "status": status,
        "amount_cents": amount,
        "country": country,
        "order_date": day,
        "updated_at_ms": 1,
        **extra,
    }


def customer(cid, tier="free", country="US"):
    return {
        "customer_id": cid,
        "name": f"c{cid}",
        "country": country,
        "tier": tier,
        "updated_at_ms": 1,
    }


def event_files(root, table):
    return sorted(glob.glob(f"{root}/events/{table}/*.jsonl"))


def oracle_latest(files, key):
    """Reference implementation: apply every event in LSN order, last one wins."""
    best = {}
    for f in files:
        for line in open(f):
            e = json.loads(line)
            row = e["before"] if e["op"] == "d" else e["after"]
            k = row[key]
            if k not in best or e["source"]["lsn"] > best[k][0]:
                best[k] = (e["source"]["lsn"], e["op"] == "d", row)
    return best


def wh(root):
    return duckdb.connect(str(warehouse_path(Path(root))))


def tables_equal(root_a, root_b, table, exclude=()):
    cols = None
    with wh(root_a) as a:
        cols = [r[0] for r in a.execute(f"describe {table}").fetchall() if r[0] not in exclude]
        sel = ", ".join(f'"{c}"' for c in cols)
        left = a.execute(f"select {sel} from {table} order by 1").fetchall()
    with wh(root_b) as b:
        right = b.execute(f"select {sel} from {table} order by 1").fetchall()
    return left == right, len(left), len(right)
