"""End to end: events -> bronze -> dbt silver and gold, checked against a plain
Python reference that applies every event in LSN order."""

import duckdb
import pytest
from helpers import (
    customer,
    event,
    event_files,
    oracle_latest,
    order,
    tables_equal,
    wh,
    write_events,
)

from cdc_lakehouse import schema as sch
from cdc_lakehouse.dbt_runner import run_dbt
from cdc_lakehouse.generator import GenConfig, generate
from cdc_lakehouse.ingest import ingest

pytestmark = pytest.mark.slow


def build(root, *extra):
    res = run_dbt(root, "build", *extra)
    failed = {k: v for k, v in res.node_results.items() if v not in ("success", "pass")}
    assert res.success, failed
    return res


def silver_state(root, table, key):
    with wh(root) as con:
        cols = [r[0] for r in con.execute(f"describe {table}").fetchall()]
        rows = con.execute(f"select * from {table}").fetchall()
    out = {}
    for r in rows:
        d = dict(zip(cols, r, strict=True))
        out[d[key]] = d
    return out


def assert_matches_oracle(root, files, table, key, image_cols):
    expected = oracle_latest(files, key)
    got = silver_state(root, f"silver_{table}", key)
    assert set(got) == set(expected)
    for k, (lsn, deleted, row) in expected.items():
        g = got[k]
        assert g["_lsn"] == lsn, k
        assert g["_is_deleted"] == deleted, k
        for c in image_cols:
            assert g[c] == row[c], (k, c)


ORDER_COLS = ["customer_id", "status", "amount_cents", "country", "order_date"]


@pytest.fixture(scope="module")
def generated(tmp_path_factory):
    root = tmp_path_factory.mktemp("lake")
    generate(root, GenConfig(n_events=40_000, batch_events=10_000, seed=11))
    return root


def test_incremental_batches_equal_oracle_and_full_refresh(generated, tmp_path):
    inc = tmp_path / "incremental"
    full = tmp_path / "full"
    orders, customers = event_files(generated, "orders"), event_files(generated, "customers")
    assert len(orders) >= 3
    # incremental: one file per run, dbt run after each
    for i, f in enumerate(orders):
        ingest(inc, "orders", [f])
        if i == 0:
            ingest(inc, "customers", customers)
        build(inc)
    # full: everything in one batch, one run
    ingest(full, "orders", orders)
    ingest(full, "customers", customers)
    build(full)

    assert_matches_oracle(inc, orders, "orders", "order_id", ORDER_COLS)
    assert_matches_oracle(inc, customers, "customers", "customer_id", ["tier", "country"])
    for table, exclude in [
        ("silver_orders", ("_batch_seq",)),
        ("silver_customers", ("_batch_seq",)),
        ("gold_daily_revenue", ()),
        ("gold_customer_value", ()),
    ]:
        same, n_a, n_b = tables_equal(inc, full, table, exclude)
        assert same and n_a == n_b > 0, table


def test_dbt_tests_pass_and_have_teeth(generated, tmp_path):
    root = tmp_path / "lake"
    ingest(root, "orders", event_files(generated, "orders")[:2])
    ingest(root, "customers", event_files(generated, "customers"))
    build(root)
    # now damage silver the way a bad merge would: an older state replaces a newer one
    with duckdb.connect(str(root / "warehouse.duckdb")) as con:
        con.execute("update silver_orders set _lsn = _lsn - 1 where order_id = 5")
        con.execute("delete from silver_orders where order_id = 6")
    res = run_dbt(root, "test")
    assert not res.success
    failed = {k for k, v in res.node_results.items() if v in ("fail", "error")}
    assert "silver_orders_is_latest_event" in failed
    assert "silver_has_every_bronze_key" in failed


def seed_micro(tmp_path):
    root = tmp_path / "micro"
    ingest(
        root,
        "customers",
        [
            write_events(
                root / "e/c1.jsonl",
                [event("customers", "r", 1, customer(1)), event("customers", "r", 2, customer(2))],
            )
        ],
    )
    return root


def test_out_of_order_duplicate_and_delete_handling(tmp_path):
    root = seed_micro(tmp_path)
    o = lambda **kw: order(1, **kw)  # noqa: E731
    # batch 1: create (lsn 10), and the update at lsn 30 arrives BEFORE the one at lsn 20
    b1 = [
        event("orders", "c", 10, o()),
        event("orders", "u", 30, o(status="shipped", amount=3000), before=o(status="paid")),
        event("orders", "c", 11, order(2, amount=500)),
    ]
    ingest(root, "orders", [write_events(root / "e/o1.jsonl", b1)])
    build(root)
    s = silver_state(root, "silver_orders", "order_id")
    assert s[1]["status"] == "shipped" and s[1]["_lsn"] == 30

    # batch 2: the older update (lsn 20) arrives late, plus a duplicate of lsn 30
    b2 = [
        event("orders", "u", 20, o(status="paid", amount=2000), before=o()),
        event("orders", "u", 30, o(status="shipped", amount=3000), before=o(status="paid")),
        event("orders", "d", 40, None, before=order(2, amount=500)),
    ]
    ingest(root, "orders", [write_events(root / "e/o2.jsonl", b2)])
    build(root)
    s = silver_state(root, "silver_orders", "order_id")
    assert s[1]["status"] == "shipped" and s[1]["_lsn"] == 30, "late older update must lose"
    assert s[2]["_is_deleted"] and s[2]["_lsn"] == 40

    # batch 3: an update to the deleted order that is older than the delete must not resurrect it
    b3 = [event("orders", "u", 35, order(2, status="paid", amount=900), before=order(2))]
    ingest(root, "orders", [write_events(root / "e/o3.jsonl", b3)])
    build(root)
    s = silver_state(root, "silver_orders", "order_id")
    assert s[2]["_is_deleted"] and s[2]["_lsn"] == 40
    with wh(root) as con:
        gold = con.execute(
            "select orders, revenue_cents from gold_daily_revenue "
            "where order_date = date '2026-01-01' and country = 'US'"
        ).fetchall()
    assert gold == [(1, 3000)]  # only order 1, shipped at 3000; order 2 is deleted


def test_group_with_every_order_deleted_stays_as_zero_row(tmp_path):
    root = seed_micro(tmp_path)
    b1 = [event("orders", "c", 10, order(1, status="paid", amount=700, country="DE"))]
    ingest(root, "orders", [write_events(root / "e/o1.jsonl", b1)])
    build(root)
    b2 = [event("orders", "d", 20, None, before=order(1, status="paid", amount=700, country="DE"))]
    ingest(root, "orders", [write_events(root / "e/o2.jsonl", b2)])
    build(root)
    with wh(root) as con:
        rows = con.execute(
            "select orders, revenue_cents from gold_daily_revenue where country = 'DE'"
        ).fetchall()
    assert rows == [(0, 0)]


def test_added_column_flows_into_silver(tmp_path):
    root = seed_micro(tmp_path)
    b1 = [event("orders", "c", 10, order(1)), event("orders", "c", 11, order(2))]
    ingest(root, "orders", [write_events(root / "e/o1.jsonl", b1)])
    build(root)
    b2 = [event("orders", "u", 20, order(2, status="paid", coupon_code="SAVE10"), before=order(2))]
    res = ingest(root, "orders", [write_events(root / "e/o2.jsonl", b2)])
    assert [i.kind for i in res.issues] == ["added_column"]
    build(root)
    s = silver_state(root, "silver_orders", "order_id")
    assert s[2]["coupon_code"] == "SAVE10" and s[1]["coupon_code"] is None


def test_breaking_change_is_stopped_before_it_reaches_silver(tmp_path):
    root = seed_micro(tmp_path)
    ingest(
        root, "orders", [write_events(root / "e/o1.jsonl", [event("orders", "c", 10, order(1))])]
    )
    build(root)
    bad = [event("orders", "u", 20, order(1, amount="oops"), before=order(1))]
    with pytest.raises(sch.SchemaViolation):
        ingest(root, "orders", [write_events(root / "e/o2.jsonl", bad)])
    build(root)  # nothing new arrived, the run is a clean no-op
    s = silver_state(root, "silver_orders", "order_id")
    assert s[1]["amount_cents"] == 1000


def test_rerun_without_new_data_changes_nothing(generated, tmp_path):
    root = tmp_path / "lake"
    ingest(root, "orders", event_files(generated, "orders")[:2])
    ingest(root, "customers", event_files(generated, "customers"))
    build(root)
    with wh(root) as con:
        first = con.execute("select * from silver_orders order by order_id").fetchall()
    build(root)
    with wh(root) as con:
        second = con.execute("select * from silver_orders order by order_id").fetchall()
    assert first == second
