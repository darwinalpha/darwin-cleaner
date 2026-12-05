"""Engine end-to-end tests: forks, error handling, parquet input and fingerprints."""

import pandas as pd
import pytest

from darwin_cleaner import (
    CleanOptions,
    CleanRequest,
    CleaningEngine,
    Contract,
    FieldSpec,
    MiddlewareOverride,
    MiddlewareRegistryImpl,
    RowForkSpec,
    Rules,
    SortSpec,
    TypeSpec,
)


def make_contract(name="t", **overrides):
    base = dict(
        name=name,
        fields={
            "symbol": FieldSpec(name="symbol", type="str"),
            "trade_date": FieldSpec(name="trade_date", type="str"),
            "close": FieldSpec(name="close", type="float"),
        },
        types={"float": TypeSpec(name="float", converter="numeric", min=0)},
        output=("symbol", "trade_date", "close"),
        sort=(SortSpec("symbol"),),
    )
    base.update(overrides)
    return Contract(**base)


def make_engine():
    r = MiddlewareRegistryImpl()
    r.builtins()
    return CleaningEngine(r)


def sample_df():
    return pd.DataFrame(
        {
            "raw_symbol": ["sh.600000", "sz.000001", "sh.600000"],
            "trade_date": ["2026-01-03", "2026-01-02", "2026-01-03"],
            "close": ["10.5", "20.3", "10.5"],
        }
    )


def test_end_to_end_with_mapping_and_dedupe():
    opts = CleanOptions(
        middleware_overrides={
            "dedupe": MiddlewareOverride(enabled=True, params={"strategy": "last", "warn": True})
        }
    )
    result = make_engine().clean(
        CleanRequest(
            input=sample_df(),
            contracts={"t": make_contract(keys=("symbol", "trade_date"))},
            rules=Rules(mapping={"raw_symbol": "symbol"}),
            options=opts,
        )
    )
    assert result.status == "success"
    assert result.success
    assert len(result.outputs) == 1
    out = result.outputs[0]
    assert out.status == "success"
    assert len(out.data) == 2
    assert out.meta.stats.duplicates_removed == 1
    assert out.meta.rows == 2
    assert out.meta.data_hash.startswith("sha256:")
    assert out.meta.rule_signature
    assert any("dedupe" in w for w in out.report.warnings)


def test_row_fork_and_column_fork():
    """One input is row-forked into two groups, each producing two different column sets."""
    df = pd.DataFrame(
        {
            "code": ["600000", "000001", "510300"],
            "name": ["Pudong", "Ping An", "ETF"],
            "close": ["10", "20", "3"],
        }
    )
    c1 = Contract(
        name="stock",
        fields={
            "code": FieldSpec(name="code", type="str"),
            "close": FieldSpec(name="close", type="float"),
        },
        types={"float": TypeSpec(name="float", converter="numeric")},
        output=("code", "close"),
    )
    c2 = Contract(
        name="meta",
        fields={
            "code": FieldSpec(name="code", type="str"),
            "name": FieldSpec(name="name", type="str"),
        },
        output=("code", "name"),
    )
    rules = Rules(
        filters={
            "stk": RowForkSpec(key="stk", field="code", regex="^(60|00)", outputs=("stock", "meta")),
            "etf": RowForkSpec(key="etf", field="code", regex="^51", outputs=("stock", "meta")),
        }
    )
    result = make_engine().clean(
        CleanRequest(input=df, contracts={"stock": c1, "meta": c2}, rules=rules)
    )
    assert result.status == "success"
    assert len(result.outputs) == 4
    keys = [(o.output_key, len(o.data)) for o in result.outputs]
    assert keys == [("stock", 2), ("meta", 2), ("stock", 1), ("meta", 1)]


def test_zero_row_output_fails():
    c = make_contract()
    # Row forks run before field mapping, so the raw column name is used here.
    rules = Rules(
        mapping={"raw_symbol": "symbol"},
        filters={"none": RowForkSpec(key="none", field="raw_symbol", regex="^ZZZ", outputs=("t",))},
    )
    result = make_engine().clean(CleanRequest(input=sample_df(), contracts={"t": c}, rules=rules))
    assert result.status == "success"
    assert result.outputs[0].status == "failed"
    assert any("0 rows" in e for e in result.outputs[0].report.errors)


def test_required_missing_column_fails():
    c = make_contract(keys=("symbol",))
    df = sample_df().drop(columns=["raw_symbol"])
    result = make_engine().clean(
        CleanRequest(input=df, contracts={"t": c}, rules=Rules())
    )
    assert result.outputs[0].status == "failed"
    assert any("required" in e or "missing" in e.lower() for e in result.outputs[0].report.errors)


def test_empty_input_returns_failed_result():
    empty = pd.DataFrame({"a": []})
    result = make_engine().clean(
        CleanRequest(input=empty, contracts={"t": make_contract()}, rules=Rules())
    )
    assert result.status == "failed"
    assert result.outputs == ()
    assert any("0 rows" in e for e in result.errors)


def test_allow_empty_keeps_zero_row_output_as_success():
    """allow_empty=True: a 0-row output is a success carrying an empty frame."""
    c = make_contract()
    rules = Rules(
        mapping={"raw_symbol": "symbol"},
        filters={"none": RowForkSpec(key="none", field="raw_symbol", regex="^ZZZ", outputs=("t",))},
    )
    result = make_engine().clean(
        CleanRequest(
            input=sample_df(),
            contracts={"t": c},
            rules=rules,
            options=CleanOptions(allow_empty=True),
        )
    )
    assert result.status == "success"
    assert len(result.outputs) == 1
    out = result.outputs[0]
    assert out.status == "success"
    assert out.data.empty
    assert out.meta.rows == 0
    assert out.meta.rule_signature  # still fingerprinted like any other output


def test_parquet_input(tmp_path):
    path = tmp_path / "raw.parquet"
    sample_df().to_parquet(path, index=False)
    result = make_engine().clean(
        CleanRequest(
            input=path,
            contracts={"t": make_contract(keys=("symbol", "trade_date"))},
            rules=Rules(mapping={"raw_symbol": "symbol"}),
        )
    )
    assert result.status == "success"
    assert len(result.outputs[0].data) == 3


def test_signature_changes_with_overrides():
    engine = make_engine()
    mapping = Rules(mapping={"raw_symbol": "symbol"})
    req = CleanRequest(input=sample_df(), contracts={"t": make_contract()}, rules=mapping)
    s1 = engine.clean(req).outputs[0].meta.rule_signature
    req2 = CleanRequest(
        input=sample_df(),
        contracts={"t": make_contract()},
        rules=mapping,
        options=CleanOptions(middleware_overrides={"output": MiddlewareOverride(enabled=False)}),
    )
    s2 = engine.clean(req2).outputs[0].meta.rule_signature
    assert s1 != s2


def test_build_plan_is_side_effect_free():
    engine = make_engine()
    req = CleanRequest(input=sample_df(), contracts={"t": make_contract()}, rules=Rules())
    plan = engine.build_plan(req)
    assert len(plan) == 1
    assert [s.name for s in plan[0].steps][-1] == "sort"


def test_read_options_control_parquet_pruning(tmp_path):
    """A column no contract/rule names is dropped by default, kept on request."""
    from darwin_cleaner import ReadOptions, middleware

    @middleware(order=16, version="1")
    def add_extra(df, ctx, params):
        # runs at order=16, i.e. before type_conversion turns ``close`` numeric
        if "extra_col" in df.columns and "close" in df.columns:
            df["close"] = pd.to_numeric(df["close"]) + df["extra_col"]
        return df

    frame = sample_df()
    frame["extra_col"] = 1.0
    path = tmp_path / "raw.parquet"
    frame.to_parquet(path, index=False)

    registry = MiddlewareRegistryImpl()
    registry.builtins()
    registry.register(add_extra)
    engine = CleaningEngine(registry)

    def run(read):
        return engine.clean(
            CleanRequest(
                input=path,
                contracts={"t": make_contract()},
                rules=Rules(mapping={"raw_symbol": "symbol"}),
                options=CleanOptions(read=read),
            )
        ).outputs[0].data["close"].tolist()

    pruned = run(ReadOptions())
    with_extra = run(ReadOptions(extra_columns=("extra_col",)))
    full = run(ReadOptions(derive_columns=False))

    # rows come back sorted by symbol (sh.600000 twice, then sz.000001)
    assert pruned == pytest.approx([10.5, 10.5, 20.3])       # extra_col not read
    assert with_extra == pytest.approx([11.5, 11.5, 21.3])   # read via extra_columns
    assert full == with_extra                                # no pruning reads it too


def test_fingerprint_is_public_and_matches_meta():
    engine = make_engine()
    req = CleanRequest(
        input=sample_df(),
        contracts={"t": make_contract()},
        rules=Rules(mapping={"raw_symbol": "symbol"}),
    )
    # computable before any run (freshness gate on the application side)
    assert engine.fingerprint(req) == engine.clean(req).outputs[0].meta.rule_signature

