"""Deterministic Debezium-style event generator.

Events carry a monotonically increasing source LSN. The stream that is written to
disk is then disturbed on purpose: a fraction of events is delayed (out of order,
sometimes across file boundaries) and a fraction is delivered twice. The LSN
stays the truth about order, so a consumer that sorts by LSN gets the real history.

Layout written:  <root>/events/<table>/batch-0001.jsonl, ...
"""

from __future__ import annotations

import heapq
import json
import random
from dataclasses import dataclass, field
from pathlib import Path

from .tables import COUNTRIES, TIERS

BASE_TS_MS = 1_767_225_600_000  # 2026-01-01T00:00:00Z
DAY_MS = 86_400_000


@dataclass
class GenConfig:
    n_events: int = 100_000
    seed: int = 42
    batch_events: int = 100_000  # lines per file, per table
    ooo_fraction: float = 0.05  # events delivered late
    ooo_window: int = 400  # max delay in positions
    dup_fraction: float = 0.02  # events delivered twice
    # schema evolution for `orders`: {"kind": add_column|drop_column|change_type, "at": 0.5}
    evolve: dict | None = field(default=None)


@dataclass
class GenStats:
    events: int = 0
    lines: int = 0
    per_table: dict = field(default_factory=dict)
    files: list = field(default_factory=list)


class _TableWriter:
    """Writes a table's stream in batch files, delaying and duplicating on the way."""

    def __init__(self, directory: Path, cfg: GenConfig, rng: random.Random):
        self.dir = directory
        self.dir.mkdir(parents=True, exist_ok=True)
        self.cfg = cfg
        self.rng = rng
        self.pos = 0
        self.heap: list[tuple[int, int, str]] = []
        self.tie = 0
        self.lines_in_file = 0
        self.file_no = 0
        self.fh = None
        self.files: list[Path] = []
        self.lines = 0

    def _emit(self, line: str) -> None:
        if self.fh is None or self.lines_in_file >= self.cfg.batch_events:
            self._rotate()
        self.fh.write(line)
        self.fh.write("\n")
        self.lines_in_file += 1
        self.lines += 1

    def _rotate(self) -> None:
        if self.fh:
            self.fh.close()
        self.file_no += 1
        path = self.dir / f"batch-{self.file_no:04d}.jsonl"
        self.files.append(path)
        self.fh = open(path, "w", encoding="utf-8")
        self.lines_in_file = 0

    def add(self, line: str) -> None:
        cfg, rng = self.cfg, self.rng
        self.pos += 1
        if rng.random() < cfg.dup_fraction:
            self.tie += 1
            heapq.heappush(self.heap, (self.pos + rng.randint(1, cfg.ooo_window), self.tie, line))
        if rng.random() < cfg.ooo_fraction:
            self.tie += 1
            heapq.heappush(self.heap, (self.pos + rng.randint(1, cfg.ooo_window), self.tie, line))
        else:
            self._emit(line)
        while self.heap and self.heap[0][0] <= self.pos:
            self._emit(heapq.heappop(self.heap)[2])

    def close(self) -> None:
        while self.heap:
            self._emit(heapq.heappop(self.heap)[2])
        if self.fh:
            self.fh.close()


def _iso_date(ts_ms: int) -> str:
    days = (ts_ms - BASE_TS_MS) // DAY_MS
    # 2026-01-01 plus N days, without importing datetime per event
    return _DATES[days] if days < len(_DATES) else _date_slow(days)


def _date_slow(days: int) -> str:
    import datetime as dt

    return (dt.date(2026, 1, 1) + dt.timedelta(days=int(days))).isoformat()


_DATES = [_date_slow(d) for d in range(0, 4000)]


def generate(root: str | Path, cfg: GenConfig | None = None) -> GenStats:
    cfg = cfg or GenConfig()
    root = Path(root)
    rng = random.Random(cfg.seed)
    writers = {t: _TableWriter(root / "events" / t, cfg, rng) for t in ("customers", "orders")}
    evolve = cfg.evolve
    evolve_at = int(cfg.n_events * evolve["at"]) if evolve else None

    lsn = 0
    ts = BASE_TS_MS
    n_customers = max(50, cfg.n_events // 200)
    customers: list[list] = []  # [name, country, tier]
    orders: dict[int, list] = {}  # id -> [customer_id, status, amount, country, order_date, upd]
    live: list[int] = []
    pos_in_live: dict[int, int] = {}
    next_order = 1
    stats = GenStats()

    def emit(table, op, before, after):
        nonlocal lsn, ts
        lsn += 1
        ts += rng.randint(100, 700)
        evolved = evolve_at is not None and stats.events >= evolve_at and table == "orders"
        if evolved:
            before, after = (
                _evolve_image(evolve["kind"], before),
                _evolve_image(evolve["kind"], after),
            )
        event = {
            "op": op,
            "ts_ms": ts,
            "source": {"db": "shop", "table": table, "lsn": lsn},
            "before": before,
            "after": after,
        }
        writers[table].add(json.dumps(event, separators=(",", ":")))
        stats.events += 1

    def cust_row(cid):
        n, c, t = customers[cid - 1]
        return {"customer_id": cid, "name": n, "country": c, "tier": t, "updated_at_ms": ts}

    def order_row(oid):
        c, s, a, ctry, od, upd = orders[oid]
        return {
            "order_id": oid,
            "customer_id": c,
            "status": s,
            "amount_cents": a,
            "country": ctry,
            "order_date": od,
            "updated_at_ms": upd,
        }

    # initial snapshot of customers (op "r")
    for cid in range(1, n_customers + 1):
        customers.append([f"customer-{cid}", rng.choice(COUNTRIES), "free"])
        emit("customers", "r", None, cust_row(cid))

    while stats.events < cfg.n_events:
        roll = rng.random()
        if roll < 0.04:  # customer change
            if rng.random() < 0.05:
                customers.append([f"customer-{len(customers) + 1}", rng.choice(COUNTRIES), "free"])
                emit("customers", "c", None, cust_row(len(customers)))
            else:
                cid = rng.randint(1, len(customers))
                before = cust_row(cid)
                c = customers[cid - 1]
                if rng.random() < 0.7:
                    c[2] = rng.choice(TIERS)
                else:
                    c[1] = rng.choice(COUNTRIES)
                emit("customers", "u", before, cust_row(cid))
            continue
        if roll < 0.04 + 0.32 or not live:  # new order
            oid = next_order
            next_order += 1
            amount = rng.randint(500, 50_000)
            orders[oid] = [
                rng.randint(1, len(customers)),
                "new",
                amount,
                rng.choice(COUNTRIES),
                _iso_date(ts),
                ts,
            ]
            pos_in_live[oid] = len(live)
            live.append(oid)
            emit("orders", "c", None, order_row(oid))
        elif roll < 0.04 + 0.32 + 0.62:  # update
            oid = live[rng.randrange(len(live))]
            before = order_row(oid)
            o = orders[oid]
            status = o[1]
            if status == "new":
                o[1] = "cancelled" if rng.random() < 0.1 else "paid"
            elif status == "paid":
                o[1] = "cancelled" if rng.random() < 0.08 else "shipped"
            elif status == "shipped":
                o[1] = "delivered"
            else:
                o[2] = max(0, o[2] - rng.randint(0, 500))  # small adjustment on a closed order
            if status in ("new", "paid") and rng.random() < 0.2:
                o[2] = rng.randint(500, 50_000)
            o[5] = ts
            emit("orders", "u", before, order_row(oid))
        else:  # delete
            oid = live[rng.randrange(len(live))]
            before = order_row(oid)
            i = pos_in_live.pop(oid)
            last = live.pop()
            if last != oid:
                live[i] = last
                pos_in_live[last] = i
            del orders[oid]
            emit("orders", "d", before, None)

    for w in writers.values():
        w.close()
    for t, w in writers.items():
        stats.per_table[t] = w.lines
        stats.files += [str(p) for p in w.files]
    stats.lines = sum(stats.per_table.values())
    return stats


def _evolve_image(kind: str, row: dict | None) -> dict | None:
    if row is None:
        return None
    row = dict(row)
    if kind == "add_column":
        row["coupon_code"] = "SAVE10" if row["order_id"] % 5 == 0 else None
    elif kind == "drop_column":
        row.pop("country", None)
    elif kind == "change_type":
        row["amount_cents"] = str(row["amount_cents"])
    else:
        raise ValueError(kind)
    return row
