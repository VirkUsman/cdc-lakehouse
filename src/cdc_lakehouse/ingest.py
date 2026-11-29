"""Ingest Debezium-style JSONL into partitioned Parquet (the bronze layer).

Bronze keeps every event, flattened: the row image (`after`, or `before` for a
delete) becomes top-level typed columns, next to the change metadata:

    _op, _lsn, _ts_ms, _batch_seq        partition: event_date=YYYY-MM-DD
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from pathlib import Path

import duckdb

from . import schema as sch
from .tables import PRIMARY_KEYS


@dataclass
class IngestResult:
    table: str
    batch_seq: int
    rows: int
    seconds: float
    issues: list[sch.Issue] = field(default_factory=list)
    schema_version: int = 0


def _q(path: str | Path) -> str:
    return "'" + str(path).replace("'", "''") + "'"


def _file_list(files) -> str:
    return "[" + ", ".join(_q(f) for f in files) + "]"


def detect_structure(con, files, field_name: str) -> dict[str, str | None]:
    row = con.execute(
        f"SELECT json_group_structure(json_extract(json, '$.{field_name}')) "
        f"FROM read_json_objects({_file_list(files)}, format='newline_delimited')"
    ).fetchone()
    return sch.parse_structure(row[0]) if row and row[0] else {}


def ingest(
    root: str | Path,
    table: str,
    files: list[str | Path],
    allow_breaking: bool = False,
    threads: int | None = None,
) -> IngestResult:
    """Append one batch of event files for `table` to bronze.

    Raises SchemaViolation, and writes nothing, when the batch drops a column or
    changes a type, unless `allow_breaking` is set.
    """
    t0 = time.perf_counter()
    root = Path(root)
    files = [str(f) for f in files]
    pk = PRIMARY_KEYS[table]
    con = duckdb.connect(":memory:")
    if threads:
        con.execute(f"SET threads = {int(threads)}")

    # The row image lives in `after`, except for deletes where only `before` has it.
    seen = detect_structure(con, files, "after")
    for col, t in detect_structure(con, files, "before").items():
        if col not in seen or seen[col] is None:
            seen[col] = t
    if pk not in seen:
        raise sch.SchemaViolation(table, [sch.Issue("dropped_column", pk, "key", None)])

    reg = sch.Registry.load(root, table)
    issues = sch.diff(reg, seen)
    breaking = [i for i in issues if i.breaking]
    if breaking and not allow_breaking:
        raise sch.SchemaViolation(table, breaking)

    batch_seq = reg.batch_seq + 1
    batch_id = f"{batch_seq:06d}"
    # Column types come from the registry merged with this batch, so an old
    # column that is all-null today keeps its type.
    types = dict(reg.columns)
    for col, t in seen.items():
        if t is not None:
            types[col] = t
    image_cols = [c for c in types if c not in reg.dropped or c in seen]
    ddl = ", ".join(f'"{c}" {types[c] if types[c] != "JSON" else "JSON"}' for c in image_cols)
    columns = (
        "{'op': 'VARCHAR', 'ts_ms': 'BIGINT', "
        "'source': 'STRUCT(db VARCHAR, \"table\" VARCHAR, lsn BIGINT)', "
        f"'before': {_q('STRUCT(' + ddl + ')')}, 'after': {_q('STRUCT(' + ddl + ')')}}}"
    )
    out = root / "bronze" / table
    out.mkdir(parents=True, exist_ok=True)
    cols_sql = ", ".join(f'img."{c}"' for c in image_cols)
    sql = f"""
        COPY (
            SELECT {cols_sql},
                   op AS _op, source.lsn AS _lsn, ts_ms AS _ts_ms,
                   {batch_seq}::BIGINT AS _batch_seq,
                   CAST(make_timestamp(ts_ms * 1000) AS DATE) AS event_date
            FROM (
                SELECT op, ts_ms, source,
                       CASE WHEN op = 'd' THEN before ELSE after END AS img
                FROM read_json({_file_list(files)}, format='newline_delimited',
                               columns={columns})
            )
        ) TO {_q(out)} (FORMAT PARQUET, PARTITION_BY (event_date), COMPRESSION zstd,
                        APPEND, FILENAME_PATTERN 'batch{batch_id}_{{uuid}}')
    """
    rows = con.execute(sql).fetchone()[0]
    con.close()

    sch.apply(reg, seen, issues, batch_id)
    reg.batch_seq = batch_seq
    reg.save(root)
    return IngestResult(table, batch_seq, rows, time.perf_counter() - t0, issues, reg.version)
