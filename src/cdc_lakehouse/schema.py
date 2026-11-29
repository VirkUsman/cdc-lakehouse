"""Schema registry and evolution checks.

Each table has a registry file: `<root>/_meta/<table>.json`. Before a batch is
written to bronze, the column types seen in the batch are compared with the
registry:

* a column that appears for the first time is an addition and is accepted,
* a column the registry knows that is missing from the whole batch is a drop and is flagged,
* a column whose type changed is flagged. The one exception is a column registered as
  DOUBLE that arrives as integers, because every integer fits in a DOUBLE.

A column whose values are all null in the batch has no type information and is skipped.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

INT_TYPES = {"BIGINT", "UBIGINT", "INTEGER", "UINTEGER", "SMALLINT", "TINYINT", "HUGEINT"}


class SchemaViolation(Exception):
    def __init__(self, table: str, issues: list[Issue]):
        self.table = table
        self.issues = issues
        super().__init__(f"{table}: " + "; ".join(i.describe() for i in issues))


@dataclass(frozen=True)
class Issue:
    kind: str  # added_column | dropped_column | type_change
    column: str
    old: str | None = None
    new: str | None = None

    @property
    def breaking(self) -> bool:
        return self.kind in ("dropped_column", "type_change")

    def describe(self) -> str:
        if self.kind == "added_column":
            return f"added column {self.column} ({self.new})"
        if self.kind == "dropped_column":
            return f"dropped column {self.column} (was {self.old})"
        return f"type change on {self.column}: {self.old} -> {self.new}"


@dataclass
class Registry:
    table: str
    version: int = 0
    columns: dict[str, str] = field(default_factory=dict)
    dropped: list[str] = field(default_factory=list)
    batch_seq: int = 0
    history: list[dict] = field(default_factory=list)

    @staticmethod
    def path(root: Path, table: str) -> Path:
        return root / "_meta" / f"{table}.json"

    @classmethod
    def load(cls, root: Path, table: str) -> Registry:
        p = cls.path(root, table)
        if not p.exists():
            return cls(table)
        return cls(**(json.loads(p.read_text()) | {"table": table}))

    def save(self, root: Path) -> None:
        p = self.path(root, self.table)
        p.parent.mkdir(parents=True, exist_ok=True)
        data = {k: v for k, v in self.__dict__.items() if k != "table"}
        tmp = p.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, indent=2, sort_keys=True))
        tmp.replace(p)


def normalise(duck_type: str) -> str | None:
    """Collapse DuckDB's inferred types to the few the pipeline distinguishes.
    Returns None when the type carries no information (all nulls)."""
    t = duck_type.strip('"').upper()
    if t in ("NULL", ""):
        return None
    if t in INT_TYPES:
        return "BIGINT"
    if t in ("DOUBLE", "FLOAT", "DECIMAL") or t.startswith("DECIMAL"):
        return "DOUBLE"
    if t in ("VARCHAR", "BOOLEAN", "DATE", "TIMESTAMP"):
        return t
    return "JSON"


def parse_structure(structure_json: str) -> dict[str, str | None]:
    raw = json.loads(structure_json)
    if not isinstance(raw, dict):  # every row was null, as in a batch of only deletes
        return {}
    return {col: normalise(t if isinstance(t, str) else "JSON") for col, t in raw.items()}


def diff(registry: Registry, seen: dict[str, str | None]) -> list[Issue]:
    issues: list[Issue] = []
    for col, new in seen.items():
        if new is None:
            continue
        old = registry.columns.get(col)
        if old is None:
            issues.append(Issue("added_column", col, None, new))
        elif old != new and not (old == "DOUBLE" and new == "BIGINT"):
            issues.append(Issue("type_change", col, old, new))
    if registry.version:  # first batch defines the schema, nothing to drop yet
        for col, old in registry.columns.items():
            if col not in seen and col not in registry.dropped:
                issues.append(Issue("dropped_column", col, old, None))
    return issues


def apply(registry: Registry, seen: dict[str, str | None], issues: list[Issue], batch_id: str):
    """Fold accepted changes into the registry and record them in its history."""
    changed = False
    for i in issues:
        changed = True
        if i.kind == "added_column":
            registry.columns[i.column] = i.new
            if i.column in registry.dropped:
                registry.dropped.remove(i.column)
        elif i.kind == "type_change":
            registry.columns[i.column] = i.new
        elif i.kind == "dropped_column":
            registry.dropped.append(i.column)
    if changed or registry.version == 0:
        registry.version += 1
        registry.history.append(
            {
                "version": registry.version,
                "batch": batch_id,
                "changes": [i.describe() for i in issues] or ["initial schema"],
            }
        )
