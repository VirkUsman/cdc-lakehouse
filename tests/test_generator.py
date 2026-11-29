import hashlib
import json
from pathlib import Path

from cdc_lakehouse.generator import GenConfig, generate


def digest(root):
    h = hashlib.sha256()
    for p in sorted(Path(root).rglob("*.jsonl")):
        h.update(p.name.encode())
        h.update(p.read_bytes())
    return h.hexdigest()


def read(root, table):
    out = []
    for p in sorted((Path(root) / "events" / table).glob("*.jsonl")):
        out += [json.loads(line) for line in p.read_text().splitlines()]
    return out


def test_same_seed_is_byte_identical(tmp_path):
    cfg = GenConfig(n_events=8000, batch_events=3000, seed=5)
    generate(tmp_path / "a", cfg)
    generate(tmp_path / "b", cfg)
    generate(tmp_path / "c", GenConfig(n_events=8000, batch_events=3000, seed=6))
    assert digest(tmp_path / "a") == digest(tmp_path / "b")
    assert digest(tmp_path / "a") != digest(tmp_path / "c")


def test_clean_stream_is_ordered_and_unique(tmp_path):
    st = generate(tmp_path, GenConfig(n_events=5000, ooo_fraction=0, dup_fraction=0))
    assert st.lines == st.events == 5000
    for table in ("orders", "customers"):
        lsns = [e["source"]["lsn"] for e in read(tmp_path, table)]
        assert lsns == sorted(set(lsns))


def test_disorder_and_duplicates_match_config(tmp_path):
    n = 40_000
    st = generate(tmp_path, GenConfig(n_events=n, ooo_fraction=0.05, dup_fraction=0.02, seed=3))
    events = read(tmp_path, "orders")
    lsns = [e["source"]["lsn"] for e in events]
    distinct = len(set(lsns))
    dup_rate = (len(lsns) - distinct) / distinct
    assert abs(dup_rate - 0.02) < 0.006, dup_rate
    # an out-of-order delivery is any event whose LSN is below one already seen
    top = late = 0
    for x in lsns:
        if x < top:
            late += 1
        top = max(top, x)
    assert late > 0.04 * distinct, late  # delayed events plus delayed duplicates
    assert st.events == n


def test_event_shape(tmp_path):
    generate(tmp_path, GenConfig(n_events=6000))
    ops = set()
    for e in read(tmp_path, "orders"):
        ops.add(e["op"])
        assert e["source"]["table"] == "orders"
        if e["op"] == "c":
            assert e["before"] is None and e["after"]["status"] == "new"
        if e["op"] == "u":
            assert e["before"]["order_id"] == e["after"]["order_id"]
        if e["op"] == "d":
            assert e["after"] is None and e["before"]["order_id"]
    assert ops == {"c", "u", "d"}
    assert {e["op"] for e in read(tmp_path, "customers")} >= {"r", "u"}


def test_batches_split_by_size(tmp_path):
    st = generate(tmp_path, GenConfig(n_events=9000, batch_events=2000))
    orders_files = [f for f in st.files if "/orders/" in f]
    assert len(orders_files) == -(-st.per_table["orders"] // 2000)


def test_evolution_starts_at_the_requested_point(tmp_path):
    cfg = GenConfig(
        n_events=10_000, evolve={"kind": "add_column", "at": 0.5}, ooo_fraction=0, dup_fraction=0
    )
    generate(tmp_path, cfg)
    events = read(tmp_path, "orders")
    flags = [("coupon_code" in (e["after"] or e["before"])) for e in events]
    first = flags.index(True)
    assert all(flags[first:]) and not any(flags[:first])
    assert 0.3 < first / len(flags) < 0.6
