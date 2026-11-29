from cdc_lakehouse import schema as sch


def reg(columns, version=1, dropped=()):
    return sch.Registry("t", version=version, columns=dict(columns), dropped=list(dropped))


def kinds(issues):
    return sorted((i.kind, i.column) for i in issues)


def test_normalise():
    assert sch.normalise("UBIGINT") == "BIGINT"
    assert sch.normalise("DOUBLE") == "DOUBLE"
    assert sch.normalise("NULL") is None
    assert sch.normalise('"NULL"') is None
    assert sch.normalise("STRUCT(a INTEGER)") == "JSON"


def test_first_batch_defines_schema_without_drops():
    issues = sch.diff(sch.Registry("t"), {"id": "BIGINT", "x": "VARCHAR"})
    assert kinds(issues) == [("added_column", "id"), ("added_column", "x")]
    assert not any(i.breaking for i in issues)


def test_added_column_is_not_breaking():
    issues = sch.diff(reg({"id": "BIGINT"}), {"id": "BIGINT", "new": "VARCHAR"})
    assert kinds(issues) == [("added_column", "new")] and not issues[0].breaking


def test_dropped_column_and_type_change_are_breaking():
    issues = sch.diff(
        reg({"id": "BIGINT", "a": "VARCHAR", "b": "BIGINT"}), {"id": "BIGINT", "b": "VARCHAR"}
    )
    assert kinds(issues) == [("dropped_column", "a"), ("type_change", "b")]
    assert all(i.breaking for i in issues)


def test_ints_into_a_double_column_are_fine_but_not_the_reverse():
    assert sch.diff(reg({"id": "BIGINT", "x": "DOUBLE"}), {"id": "BIGINT", "x": "BIGINT"}) == []
    issues = sch.diff(reg({"id": "BIGINT", "x": "BIGINT"}), {"id": "BIGINT", "x": "DOUBLE"})
    assert kinds(issues) == [("type_change", "x")]


def test_all_null_column_carries_no_information():
    assert sch.diff(reg({"id": "BIGINT", "x": "VARCHAR"}), {"id": "BIGINT", "x": None}) == []


def test_accepted_drop_is_not_reported_twice():
    r = reg({"id": "BIGINT", "a": "VARCHAR"}, dropped=["a"])
    assert sch.diff(r, {"id": "BIGINT"}) == []


def test_apply_records_history_and_bumps_version():
    r = reg({"id": "BIGINT"})
    issues = sch.diff(r, {"id": "BIGINT", "n": "BIGINT"})
    sch.apply(r, {"id": "BIGINT", "n": "BIGINT"}, issues, "000002")
    assert r.version == 2 and r.columns["n"] == "BIGINT"
    assert r.history[-1]["changes"] == ["added column n (BIGINT)"]
    sch.apply(r, {}, [], "000003")
    assert r.version == 2
