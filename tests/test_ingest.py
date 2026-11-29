import json
from pathlib import Path

import duckdb
import pytest
from helpers import customer, event, event_files, order, write_events

from cdc_lakehouse import schema as sch
from cdc_lakehouse.generator import GenConfig, generate
from cdc_lakehouse.ingest import ingest


def bronze(root, table):
    return duckdb.sql(
        f"select * from read_parquet('{root}/bronze/{table}/*/*.parquet', "
        "hive_partitioning=true, union_by_name=true)"
    )


def parquet_files(root, table):
    return sorted(Path(root).glob(f"bronze/{table}/*/*.parquet"))


def test_rows_partitions_and_types(tmp_path):
    generate(tmp_path, GenConfig(n_events=20_000, batch_events=7000, seed=2))
    files = event_files(tmp_path, "orders")
    lines = sum(len(open(f).readlines()) for f in files)
    res = ingest(tmp_path, "orders", files)
    assert res.rows == lines and res.batch_seq == 1
    assert bronze(tmp_path, "orders").count("*").fetchall()[0][0] == lines
    # one directory per event_date, and every row sits in the partition of its timestamp
    parts = {p.parent.name for p in parquet_files(tmp_path, "orders")}
    assert parts and all(p.startswith("event_date=") for p in parts)
    bad = duckdb.sql(
        f"""select count(*) from read_parquet('{tmp_path}/bronze/orders/*/*.parquet',
            hive_partitioning=true)
            where event_date <> cast(make_timestamp(_ts_ms * 1000) as date)"""
    ).fetchall()[0][0]
    assert bad == 0
    desc = duckdb.sql(
        f"describe select * from read_parquet('{tmp_path}/bronze/orders/*/*.parquet', "
        "hive_partitioning=true)"
    ).fetchall()
    types = {r[0]: r[1] for r in desc}
    assert types["amount_cents"] == "BIGINT" and types["event_date"] == "DATE"
    assert types["_lsn"] == "BIGINT" and types["status"] == "VARCHAR"


def test_deletes_keep_the_before_image(tmp_path):
    f = write_events(
        tmp_path / "e/1.jsonl",
        [
            event("orders", "c", 1, order(7)),
            event("orders", "d", 2, None, before=order(7, status="paid", amount=999)),
        ],
    )
    ingest(tmp_path, "orders", [f])
    rows = bronze(tmp_path, "orders").order("_lsn").fetchall()
    cols = [c[0] for c in bronze(tmp_path, "orders").description]
    d = dict(zip(cols, rows[1], strict=True))
    assert d["_op"] == "d" and d["order_id"] == 7 and d["amount_cents"] == 999


def test_batch_seq_increments_and_registry_persists(tmp_path):
    f1 = write_events(tmp_path / "e/1.jsonl", [event("customers", "r", 1, customer(1))])
    f2 = write_events(
        tmp_path / "e/2.jsonl", [event("customers", "u", 2, customer(1, "pro"), before=customer(1))]
    )
    assert ingest(tmp_path, "customers", [f1]).batch_seq == 1
    assert ingest(tmp_path, "customers", [f2]).batch_seq == 2
    meta = json.loads((tmp_path / "_meta" / "customers.json").read_text())
    assert meta["batch_seq"] == 2 and meta["version"] == 1
    seqs = sorted(r[0] for r in bronze(tmp_path, "customers").select("_batch_seq").fetchall())
    assert seqs == [1, 2]


def two_batches(tmp_path, second_row, op_before=None):
    f1 = write_events(tmp_path / "e/1.jsonl", [event("orders", "c", 1, order(1))])
    ingest(tmp_path, "orders", [f1])
    f2 = write_events(
        tmp_path / "e/2.jsonl", [event("orders", "u", 2, second_row, before=op_before or order(1))]
    )
    return f2


def test_added_column_is_accepted_and_versioned(tmp_path):
    f2 = two_batches(tmp_path, order(1, coupon_code="X1"))
    res = ingest(tmp_path, "orders", [f2])
    assert [i.kind for i in res.issues] == ["added_column"] and res.schema_version == 2
    cols = [c[0] for c in bronze(tmp_path, "orders").description]
    assert "coupon_code" in cols
    rows = bronze(tmp_path, "orders").order("_lsn").select("coupon_code").fetchall()
    assert rows == [(None,), ("X1",)]  # old file reads back as null for the new column


def test_dropped_column_is_flagged_and_nothing_is_written(tmp_path):
    row = order(1)
    del row["country"]
    f2 = two_batches(tmp_path, row, op_before=row)
    before_files = parquet_files(tmp_path, "orders")
    with pytest.raises(sch.SchemaViolation) as exc:
        ingest(tmp_path, "orders", [f2])
    assert [(i.kind, i.column) for i in exc.value.issues] == [("dropped_column", "country")]
    assert parquet_files(tmp_path, "orders") == before_files
    meta = json.loads((tmp_path / "_meta" / "orders.json").read_text())
    assert meta["batch_seq"] == 1 and meta["version"] == 1


def test_type_change_is_flagged(tmp_path):
    f2 = two_batches(tmp_path, order(1, amount="12.50 USD"))
    with pytest.raises(sch.SchemaViolation, match="type change on amount_cents: BIGINT -> VARCHAR"):
        ingest(tmp_path, "orders", [f2])


def test_allow_breaking_writes_and_records_the_change(tmp_path):
    row = order(1)
    del row["country"]
    f2 = two_batches(tmp_path, row, op_before=row)
    res = ingest(tmp_path, "orders", [f2], allow_breaking=True)
    assert res.rows == 1 and res.batch_seq == 2
    meta = json.loads((tmp_path / "_meta" / "orders.json").read_text())
    assert meta["dropped"] == ["country"]
    assert "dropped column country" in meta["history"][-1]["changes"][0]
    # accepted once, so the next batch without the column is not flagged again
    f3 = write_events(tmp_path / "e/3.jsonl", [event("orders", "u", 3, row, before=row)])
    assert ingest(tmp_path, "orders", [f3]).issues == []


def test_missing_primary_key_is_rejected(tmp_path):
    f = write_events(
        tmp_path / "e/1.jsonl",
        [
            {
                "op": "c",
                "ts_ms": 1,
                "before": None,
                "source": {"db": "s", "table": "orders", "lsn": 1},
                "after": {"status": "new"},
            }
        ],
    )
    with pytest.raises(sch.SchemaViolation):
        ingest(tmp_path, "orders", [f])


def test_delete_only_batch(tmp_path):
    f1 = write_events(tmp_path / "e/1.jsonl", [event("orders", "c", 1, order(1))])
    ingest(tmp_path, "orders", [f1])
    f2 = write_events(tmp_path / "e/2.jsonl", [event("orders", "d", 2, None, before=order(1))])
    res = ingest(tmp_path, "orders", [f2])
    assert res.rows == 1 and res.issues == []


def test_events_land_in_the_partition_of_their_own_day(tmp_path):
    day = 86_400_000
    evs = [
        event("orders", "c", i + 1, order(i + 1), ts=1_767_225_600_000 + i * day) for i in range(4)
    ]
    f = write_events(tmp_path / "e/1.jsonl", evs)
    ingest(tmp_path, "orders", [f])
    parts = sorted(p.parent.name for p in parquet_files(tmp_path, "orders"))
    assert parts == [f"event_date=2026-01-0{d}" for d in (1, 2, 3, 4)]
