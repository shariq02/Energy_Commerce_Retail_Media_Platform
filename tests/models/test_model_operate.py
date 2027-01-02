"""Unit tests for the operate libraries in `databricks/models/_model_lib.py` and for the
foundation model upload command.

The reference profile, the comparison of a window, the performance check, the
triggers and the findings text are plain Python and pandas; each test builds its
rows by hand. The window functions are tested with small stand-ins for the
evaluator and the stored model. The upload command makes no network call: the Hub
session and the Files API are small fakes."""

import datetime as dt
import json
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from scripts.models import foundation_model_upload as up
from tests._notebook_loader import load_model_libs

pytestmark = [pytest.mark.schema, pytest.mark.unit]

NOW = dt.datetime(2026, 10, 5, 12, 0, tzinfo=dt.UTC)
SPEC = {
    "psi_warning": 0.10,
    "psi_flag": 0.25,
    "null_rate_increase_pp": 5.0,
    "reference_bins": 10,
    "max_window_rows": 1000,
    "max_categories": 3,
}


@pytest.fixture(scope="module")
def lib():
    return load_model_libs()


def _columns(ddl: str) -> list:
    return [part.split()[0] for part in ddl.split(", ")]


def _normal(n=5000, shift=0.0, seed=1):
    return pd.Series(np.random.default_rng(seed).normal(shift, 1.0, n))


def test_psi_is_zero_for_equal_shares_and_grows_with_the_shift(lib):
    same = [0.25, 0.25, 0.25, 0.25]
    assert lib["psi"](same, same) == pytest.approx(0.0)
    assert lib["psi"](same, [0.4, 0.3, 0.2, 0.1]) > 0.1


def test_psi_does_not_fail_on_an_empty_bin(lib):
    assert np.isfinite(lib["psi"]([0.5, 0.5, 0.0], [0.4, 0.4, 0.2]))


@pytest.mark.parametrize(
    ("value", "level"),
    [
        (0.0999, "ok"),
        (0.10, "warning"),
        (0.2499, "warning"),
        (0.25, "flag"),
        (None, "not_applicable"),
        (float("nan"), "not_applicable"),
    ],
)
def test_psi_level_at_the_boundaries(lib, value, level):
    assert lib["psi_level"](value, SPEC) == level


@pytest.mark.parametrize(
    ("rise", "level"),
    [(4.99, "ok"), (5.0, "flag"), (-3.0, "ok"), (None, "not_applicable")],
)
def test_null_level_at_the_boundary(lib, rise, level):
    assert lib["null_level"](rise, SPEC) == level


def test_missing_settings_stop_the_run(lib):
    rows = [{"parameter": "psi_warning", "parameter_value": "0.1"}]
    with pytest.raises(RuntimeError, match="not recorded"):
        lib["operate_spec_from_rows"](rows)


def test_the_defaults_load_as_typed_settings(lib):
    rows = [
        {"parameter": p, "parameter_value": v} for p, v, _d in lib["OPERATE_DEFAULTS"]
    ]
    spec = lib["operate_spec_from_rows"](rows)
    assert spec["psi_flag"] == 0.25 and spec["max_window_rows"] == 100_000


def test_a_numeric_profile_has_shares_that_sum_to_one(lib):
    row = lib["profile_series"]("x", pd.Series(range(1, 101)), SPEC)
    shares = json.loads(row["bin_shares"])
    assert row["value_kind"] == "numeric" and row["n_rows"] == 100
    assert sum(shares) == pytest.approx(1.0) and len(shares) == 10
    assert (row["min_value"], row["max_value"]) == (1.0, 100.0)


def test_a_constant_column_has_one_edge(lib):
    row = lib["profile_series"]("x", pd.Series([1.0, 1.0, 1.0]), SPEC)
    assert json.loads(row["bin_edges"]) == [1.0]
    assert json.loads(row["bin_shares"]) == [1.0, 0.0]


def test_a_numeric_profile_counts_nulls(lib):
    row = lib["profile_series"]("x", pd.Series([1.0, None, 3.0, None]), SPEC)
    assert row["null_rate"] == pytest.approx(0.5)


def test_a_categorical_profile_keeps_the_top_levels_and_the_rest(lib):
    series = pd.Series(["a"] * 50 + ["b"] * 30 + ["c"] * 15 + ["d"] * 5)
    row = lib["profile_series"]("x", series, SPEC)
    assert row["value_kind"] == "categorical"
    assert json.loads(row["bin_edges"]) == ["a", "b", "c"]
    assert json.loads(row["bin_shares"]) == pytest.approx([0.5, 0.3, 0.15, 0.05])


def test_booleans_and_dates_are_numeric(lib):
    flags = lib["profile_series"]("f", pd.Series([True, False, True]), SPEC)
    days = lib["profile_series"](
        "d", pd.Series([dt.date(2020, 1, 1), dt.date(2020, 1, 2)]), SPEC
    )
    assert flags["value_kind"] == days["value_kind"] == "numeric"
    assert days["min_value"] == 18262.0


def test_text_that_does_not_parse_as_dates_stays_numbers(lib):
    mixed = pd.Series(["2", "3", "4", "5", "X"] * 20, dtype=object)
    values = lib["numeric_array"](mixed)
    assert np.isfinite(values).sum() == 80
    assert np.nanmax(values) == 5.0


def test_text_that_parses_as_dates_is_read_as_days(lib):
    dates = pd.Series(["2020-01-01", "2020-01-02"], dtype=object)
    assert lib["numeric_array"](dates).tolist() == [18262.0, 18263.0]


def test_the_same_distribution_stays_ok(lib):
    ref = lib["profile_series"]("x", _normal(seed=1), SPEC)
    out = {
        r["check_kind"]: r
        for r in lib["compare_series"](ref, "x", _normal(seed=2), SPEC)
    }
    assert out["feature_drift"]["level"] == "ok"
    assert out["null_rate"]["level"] == "ok"
    assert set(out) == {"feature_drift", "null_rate", "out_of_range"}


def test_a_shifted_distribution_is_flagged_with_the_recorded_thresholds(lib):
    ref = lib["profile_series"]("x", _normal(seed=1), SPEC)
    out = lib["compare_series"](ref, "x", _normal(shift=2.0, seed=2), SPEC)
    drift = next(r for r in out if r["check_kind"] == "feature_drift")
    assert drift["level"] == "flag" and drift["value"] >= 0.25
    assert (drift["warning_threshold"], drift["flag_threshold"]) == (0.10, 0.25)
    assert drift["n_reference"] == 5000 and drift["n_window"] == 5000


@pytest.mark.parametrize(
    ("subject", "level"),
    [
        ("year", "info"),
        ("month", "info"),
        ("trend_years", "info"),
        ("day_of_year", "info"),
        ("iso_week", "info"),
        ("price", "flag"),
    ],
)
def test_calendar_feature_drift_is_informational_only(lib, subject, level):
    ref = lib["profile_series"](subject, _normal(seed=1), SPEC)
    out = lib["compare_series"](ref, subject, _normal(shift=2.0, seed=2), SPEC)
    drift = next(r for r in out if r["check_kind"] == "feature_drift")
    assert drift["level"] == level and drift["value"] >= 0.25


def test_a_calendar_name_is_not_informational_for_the_prediction(lib):
    ref = lib["profile_series"]("year", _normal(seed=1), SPEC)
    out = lib["compare_series"](
        ref, "year", _normal(shift=2.0, seed=2), SPEC, "prediction_"
    )
    drift = next(r for r in out if r["check_kind"] == "prediction_drift")
    assert drift["level"] == "flag"


def test_a_rise_of_the_null_rate_is_flagged(lib):
    ref = lib["profile_series"]("x", _normal(seed=1), SPEC)
    window = _normal(seed=2)
    window[:600] = np.nan
    out = lib["compare_series"](ref, "x", window, SPEC)
    nulls = next(r for r in out if r["check_kind"] == "null_rate")
    assert nulls["level"] == "flag" and nulls["value"] == pytest.approx(12.0)
    assert nulls["flag_threshold"] == 5.0


def test_values_outside_the_reference_range_are_reported_not_flagged(lib):
    ref = lib["profile_series"]("x", pd.Series(range(100)), SPEC)
    out = lib["compare_series"](ref, "x", pd.Series([5, 50, 500, 600]), SPEC)
    extra = next(r for r in out if r["check_kind"] == "out_of_range")
    assert extra["value"] == 0.5 and extra["level"] == "info"


def test_unseen_levels_are_reported_for_a_categorical_column(lib):
    ref = lib["profile_series"]("x", pd.Series(["a"] * 6 + ["b"] * 4), SPEC)
    out = lib["compare_series"](ref, "x", pd.Series(["a", "b", "z", "z"]), SPEC)
    extra = next(r for r in out if r["check_kind"] == "unseen_category")
    assert extra["value"] == 0.5 and extra["level"] == "info"


def test_prediction_checks_carry_the_prediction_kinds(lib):
    ref = lib["profile_series"]("__prediction__", _normal(seed=1), SPEC)
    out = lib["compare_series"](
        ref, "__prediction__", _normal(seed=2), SPEC, "prediction_"
    )
    assert {r["check_kind"] for r in out} == {
        "prediction_drift",
        "prediction_null_rate",
        "prediction_out_of_range",
    }


def test_a_window_without_feature_columns_says_so(lib):
    ref = {"__prediction__": lib["profile_series"]("p", _normal(seed=1), SPEC)}
    out = lib["compare_window"](ref, pd.DataFrame(), _normal(seed=2), SPEC)
    none = next(r for r in out if r["subject"] == "__none__")
    assert none["level"] == "not_applicable"
    assert any(r["check_kind"] == "prediction_drift" for r in out)


def test_a_column_without_a_reference_is_not_applicable(lib):
    features = pd.DataFrame({"new_column": [1.0, 2.0]})
    out = lib["compare_window"]({}, features, pd.Series([1.0, 2.0]), SPEC)
    assert [(r["subject"], r["level"]) for r in out] == [
        ("new_column", "not_applicable")
    ]


@pytest.mark.parametrize(
    ("held", "valid", "higher", "expected"),
    [
        (125.0, 100.0, False, 0.25),
        (80.0, 100.0, False, -0.2),
        (0.4, 0.5, True, 0.2),
        (None, 1.0, True, None),
        (1.0, 0.0, False, None),
        (float("nan"), 1.0, False, None),
    ],
)
def test_relative_degradation(lib, held, valid, higher, expected):
    got = lib["relative_degradation"](held, valid, higher)
    if expected is None:
        assert got is None
    else:
        assert got == pytest.approx(expected)


def _approval(lib, higher, valid, held, rules=None):
    tid = next(t["task_id"] for t in lib["TASKS"] if t["higher_is_better"] == higher)
    return {
        "task_id": tid,
        "model_name": "m",
        "primary_metric": "metric",
        "validation_value": valid,
        "evaluated_value": held,
        "frozen_delta_version": 3,
        "rules": json.dumps(rules or []),
    }


def test_the_performance_limit_is_exclusive(lib):
    at = lib["performance_result"](_approval(lib, False, 100.0, 120.0), 0.2)
    over = lib["performance_result"](_approval(lib, False, 100.0, 121.0), 0.2)
    assert at["level"] == "ok" and over["level"] == "flag"
    assert over["flag_threshold"] == 0.2 and over["check_kind"] == "performance"


def test_a_missing_recorded_value_is_not_applicable(lib):
    out = lib["performance_result"](_approval(lib, True, None, 0.4), 0.2)
    assert out["level"] == "not_applicable" and out["value"] is None


def _flagged(kind, value=0.4, level="flag", window="held_out"):
    return {
        "task_id": "t",
        "model_name": "m",
        "window_id": window,
        "check_kind": kind,
        "subject": "s",
        "value": value,
        "flag_threshold": 0.25,
        "level": level,
        "detail": "detail text",
    }


def test_a_performance_flag_makes_a_trigger_with_the_recorded_condition(lib):
    rules = [{"rule": "R04", "outcome": "conditional", "detail": "revalidate"}]
    approval = _approval(lib, False, 100.0, 130.0, rules)
    perf = lib["performance_result"](approval, 0.2) | {"window_id": "held_out"}
    out = lib["build_triggers"](approval, [perf], 3, 0.2)
    assert [t["trigger_kind"] for t in out] == ["performance_degradation"]
    assert out[0]["condition"] == "revalidate" and out[0]["source"] == "R04"


def test_a_drift_flag_makes_a_trigger_and_a_warning_does_not(lib):
    approval = _approval(lib, False, 100.0, 100.0)
    flag = [_flagged("feature_drift", 0.5)]
    warn = [_flagged("feature_drift", 0.15, "warning")]
    assert [
        t["trigger_kind"] for t in lib["build_triggers"](approval, flag, 3, 0.2)
    ] == ["drift_flag"]
    assert lib["build_triggers"](approval, warn, 3, 0.2) == []


def test_a_new_frozen_version_makes_a_trigger(lib):
    rules = [{"rule": "R12", "outcome": "conditional", "detail": "new version"}]
    approval = _approval(lib, False, 100.0, 100.0, rules)
    out = lib["build_triggers"](approval, [], 4, 0.2)
    assert [t["trigger_kind"] for t in out] == ["new_frozen_dataset_version"]
    assert out[0]["condition"] == "new version"
    assert lib["build_triggers"](approval, [], 3, 0.2) == []


def _entry():
    return {
        "task_id": "t",
        "model_name": "m",
        "version": 2,
        "dataset_id": "d",
        "frozen_delta_version": 3,
    }


def test_result_rows_have_exactly_the_result_columns(lib):
    found = lib["compare_series"](
        lib["profile_series"]("x", _normal(), SPEC), "x", _normal(seed=2), SPEC
    )
    rows = lib["result_rows"](found, _entry(), "validation", "rid", NOW)
    assert set(rows[0]) == set(_columns(lib["MODEL_DDL"]["monitoring_results"]))
    assert {r["registry_version"] for r in rows} == {2}


def test_reference_rows_have_exactly_the_reference_columns(lib):
    profile = [lib["profile_series"]("x", _normal(), SPEC)]
    rows = lib["reference_rows"](profile, _entry(), "rid", NOW)
    assert set(rows[0]) == set(_columns(lib["MODEL_DDL"]["reference_profile"]))
    assert rows[0]["frozen_delta_version"] == 3 and rows[0]["dataset_id"] == "d"


def test_flag_rows_have_exactly_the_flag_columns_and_only_levels_above_ok(lib):
    results = [
        {
            **_flagged("feature_drift", 0.5),
            "registry_version": 2,
            "warning_threshold": 0.1,
        },
        {
            **_flagged("feature_drift", 0.15, "warning"),
            "registry_version": 2,
            "warning_threshold": 0.1,
        },
        {
            **_flagged("feature_drift", 0.01, "ok"),
            "registry_version": 2,
            "warning_threshold": 0.1,
        },
    ]
    rows = lib["flag_rows"](results, "rid", NOW)
    assert [r["level"] for r in rows] == ["flag", "warning"]
    assert [r["threshold"] for r in rows] == [0.25, 0.1]
    assert set(rows[0]) == set(_columns(lib["MODEL_DDL"]["monitoring_flags"]))


def test_trigger_rows_have_exactly_the_trigger_columns(lib):
    trigger = lib["build_triggers"](_approval(lib, False, 100.0, 100.0), [], 4, 0.2)
    rows = lib["trigger_rows"](trigger, _entry(), "rid", NOW)
    assert set(rows[0]) == set(_columns(lib["MODEL_DDL"]["monitoring_triggers"]))


def test_table_tuples_follow_the_table_order(lib):
    ddl = "a string, b int, c double"
    assert lib["table_tuples"]([{"c": 1.5, "a": "x"}], ddl) == [("x", None, 1.5)]


def _findings_data(lib):
    ref = lib["profile_series"]("x", _normal(), SPEC)
    found = lib["compare_series"](ref, "x", _normal(shift=2.0, seed=2), SPEC)
    results = lib["result_rows"](found, _entry(), "held_out", "rid", NOW)
    return {
        "spec": [
            {
                "parameter": "psi_flag",
                "parameter_value": "0.25",
                "description": "flag",
                "recorded_at": NOW,
            }
        ],
        "reference": [
            {
                "task_id": "t",
                "model_name": "m",
                "registry_version": 2,
                "frozen_delta_version": 3,
                "subject": "x",
                "n_rows": 5000,
            }
        ],
        "predictions": [
            {"task_id": "t", "model_name": "m", "window_id": "held_out", "rows": 10}
        ],
        "results": results,
        "triggers": [
            {
                "task_id": "t",
                "model_name": "m",
                "registry_version": 2,
                "trigger_kind": "drift_flag",
                "source": "monitoring",
                "condition": "a drift check reached the flag level",
                "detail": "/Users/someone@example.com/notebook",
                "value": 0.5,
                "threshold": 0.25,
            }
        ],
        "checks": [
            {
                "component": "models/operate/gate/01_operate_guards",
                "metric_name": "every_registered_model_scored_in_every_window",
                "status": "PASS",
                "error_detail": "",
                "recorded_at": NOW,
            }
        ],
    }


def test_the_findings_carry_every_section_and_no_private_text(lib):
    text = lib["render_monitoring_findings"]("energy", _findings_data(lib), "stamp")
    for part in (
        "## summary",
        "## settings",
        "## reference profiles",
        "## stored predictions",
        "## monitoring by model and window",
        "## warnings and flags",
        "## performance against the recorded values",
        "## retraining triggers",
        "## check results",
        "no held-out target is scored",
    ):
        assert part in text
    assert "someone@example.com" not in text and "/Users/someone" not in text


def test_the_flag_table_is_capped(lib):
    data = _findings_data(lib)
    flag = {**data["results"][0], "level": "flag", "value": 1.0}
    data["results"] = [flag] * (lib["MAX_FINDING_ROWS"] + 5)
    text = lib["render_monitoring_findings"]("commerce", data, "stamp")
    assert f"{lib['MAX_FINDING_ROWS'] + 5} row(s); the first" in text


def test_window_ids_map_to_partitions(lib):
    assert lib["window_partition"]("train") == "train"
    assert lib["window_partition"]("validation") == "validation"
    assert lib["window_partition"]("held_out") == lib["TEST_PARTITION"]
    with pytest.raises(KeyError):
        lib["window_partition"]("unknown")


def test_sampling_is_stable_and_within_the_cap(lib):
    assert list(lib["sample_positions"](5, 10)) == [0, 1, 2, 3, 4]
    first = lib["sample_positions"](1000, 100)
    assert len(first) == 100 and list(first) == sorted(first)
    assert list(first) == list(lib["sample_positions"](1000, 100))


def test_the_window_cap_follows_the_width_only_when_memory_binds(lib, monkeypatch):
    cap = lib["SPARK_CAP_FACTOR"] * SPEC["max_window_rows"]
    monkeypatch.setitem(
        lib, "driver_row_capacity", lambda n, ceiling: min(ceiling, 5_000_000 // n)
    )
    unknown = SimpleNamespace(read_columns=lambda df: None)
    narrow = SimpleNamespace(read_columns=lambda df: ["a"] * 5)
    wide = SimpleNamespace(read_columns=lambda df: ["a"] * 700)
    assert lib["window_row_cap"](unknown, None, SPEC) == cap
    assert lib["window_row_cap"](narrow, None, SPEC) == cap
    # 700 columns and the score column: 5,000,000 // 701 rows fit, less a tenth
    fits = 5_000_000 // 701
    assert lib["window_row_cap"](wide, None, SPEC, 1) == int(
        lib["WINDOW_MEMORY_SHARE"] * fits
    )
    assert lib["window_row_cap"](wide, None, SPEC, 1) < cap


def test_an_evaluator_that_does_not_name_its_columns_keeps_the_plain_cap(lib):
    assert lib["Evaluator"].read_columns(None, None) is None


def test_a_tabular_evaluator_reads_the_scores_computed_on_spark(lib):
    ev = object.__new__(lib["TabularEvaluator"])
    ev.cfg = {"blocks": {"col": "g"}}
    ev.score_columns = ["__score__m", "absent"]
    df = SimpleNamespace(columns=["g", "__score__m", "x"])
    assert ev.extra_columns(df) == ["g", "__score__m"]


def test_a_failed_window_step_is_kept_with_its_seconds(lib):
    steps = lib["WINDOW_STEPS"]
    steps.clear()
    with lib["window_step"]("one"):
        pass
    with pytest.raises(ValueError, match="boom"), lib["window_step"]("two"):
        raise ValueError("boom")
    assert [(label, state) for label, _s, state in steps] == [
        ("one", "done"),
        ("two", "failed"),
    ]
    steps.clear()


_WINDOW_SEEN: dict = {}


class _WindowEvaluator:
    """Stands in for the tabular evaluator: the width, the load and the frame."""

    def __init__(self, ctx, cfg):
        self.spec = cfg["spec"]
        self.frames = {"eval": None, "validation": None}
        self.score_columns: list = []
        self.sampler = None
        _WINDOW_SEEN["evaluator"] = self

    def read_columns(self, df):
        return ["c"] * 10

    def load(self, df, _validation, _fraction):
        _WINDOW_SEEN["loaded"] = df
        self.frames["eval"] = pd.DataFrame(
            {
                "k": [1, 2, 3],
                "f": [1.0, 2.0, 3.0],
                _WINDOW_SEEN["score"]: [0.1, 0.2, 0.3],
            }
        )


def _patch_the_window(lib, monkeypatch):
    seen = _WINDOW_SEEN
    seen.clear()
    cfg = {"kind": "tabular", "spec": {"key_cols": ["k"]}}
    monkeypatch.setitem(lib["EVAL_TASKS"], "t.x", cfg)
    monkeypatch.setitem(lib["EVALUATOR_NAMES"], "tabular", "_WindowEvaluator")
    monkeypatch.setitem(lib, "_WindowEvaluator", _WindowEvaluator)
    monkeypatch.setitem(
        lib,
        "MonitorContext",
        lambda task_id, rid, window_id: SimpleNamespace(
            frozen_version=5, partition="train"
        ),
    )
    monkeypatch.setitem(lib, "task_frame", lambda ctx, partition: "raw")

    def capped(df, key_cols, cap):
        seen["cap"], seen["capped_keys"] = cap, key_cols
        return "capped"

    def capacity(n, ceiling):
        seen["width"] = n
        return 500

    monkeypatch.setitem(lib, "capped_frame", capped)
    monkeypatch.setitem(lib, "driver_row_capacity", capacity)
    monkeypatch.setitem(lib, "monitored_columns", lambda *args: ["f"])
    monkeypatch.setitem(lib, "_take_notes", lambda: None)
    return {"task_id": "t.x", "frozen_delta_version": 5}


def test_a_spark_model_is_scored_on_spark_before_the_rows_go_to_pandas(
    lib, monkeypatch
):
    entry = _patch_the_window(lib, monkeypatch)
    bundle = lib["SparkTabularBundle"]("m", "classification", ["f"], {}, "path")
    scored = []
    bundle.scored = lambda df: scored.append(df) or "scored"
    _WINDOW_SEEN["score"] = bundle.score_column()
    out = lib["collect_window"](entry, "train", bundle, "r1", SPEC)
    seen = _WINDOW_SEEN
    # 10 columns and the score column fit 500 rows at most; the sample keeps a tenth back
    assert seen["width"] == 11 and seen["cap"] == 450
    assert seen["capped_keys"] == ["k"]
    assert scored == ["capped"] and seen["loaded"] == "scored"
    assert seen["evaluator"].score_columns == [bundle.score_column()]
    assert list(out["values"]) == [0.1, 0.2, 0.3] and out["n_rows"] == 3
    assert list(out["features"].columns) == ["f"] and out["keys"] == ["1", "2", "3"]
    assert [label for label, _s, _t in lib["WINDOW_STEPS"]] == [
        "read and sample the Spark frame",
        "score on Spark and read into pandas",
        "predictions",
    ]


def test_another_model_is_scored_on_the_pandas_frame(lib, monkeypatch):
    entry = _patch_the_window(lib, monkeypatch)
    _WINDOW_SEEN["score"] = "unused"
    bundle = _Bundle(predict=lambda f: f.f * 2)
    out = lib["collect_window"](entry, "train", bundle, "r1", SPEC)
    seen = _WINDOW_SEEN
    assert seen["width"] == 10 and seen["loaded"] == "capped"
    assert seen["evaluator"].score_columns == []
    assert list(out["values"]) == [2.0, 4.0, 6.0]


def test_the_debug_run_prints_the_traceback_and_goes_on_to_the_next_window(
    lib, monkeypatch, capsys
):
    task = next(t["task_id"] for t in lib["TASKS"] if t["ecosystem"] == "energy")
    entry = {"task_id": task, "model_name": "m", "mlflow_run_id": "r"}
    windows = []

    def collect(entry, window_id, bundle, rid, spec):
        windows.append((window_id, spec["max_window_rows"]))
        if window_id == lib["REFERENCE_WINDOW"]:
            raise AssertionError
        return {
            "n_rows": 7,
            "features": pd.DataFrame({"f": [1.0]}),
            "values": np.array([1.0]),
            "labels": None,
            "keys": ["a"],
        }

    monkeypatch.setitem(lib, "operate_entries", lambda eco: [entry])
    monkeypatch.setitem(
        lib, "read_model", lambda table, ecosystem: SimpleNamespace(collect=list)
    )
    monkeypatch.setitem(
        lib, "operate_spec_from_rows", lambda rows: {"max_window_rows": 100}
    )
    monkeypatch.setitem(lib, "load_bundle", lambda model: object())
    monkeypatch.setitem(lib, "collect_window", collect)
    monkeypatch.setitem(lib, "profile_window", lambda f, p, s: [])
    lib["debug_task_windows"](task, "r1", 50_000)
    out = capsys.readouterr().out
    assert "FAILED" in out and "Traceback" in out and "AssertionError" in out
    assert "7 row(s) read, 1 kept" in out
    assert [w for w, _n in windows] == ["train", "validation", "held_out"]
    assert {n for _w, n in windows} == {5000}
    monkeypatch.setitem(lib, "operate_entries", lambda eco: [])
    with pytest.raises(ValueError, match="no registered model"):
        lib["debug_task_windows"](task, "r1", 50_000)


def test_row_keys_join_the_key_columns_or_fall_back_to_the_row_number(lib):
    frame = pd.DataFrame({"a": [1, 2], "b": ["x", "y"]})
    cfg = {"spec": {"key_cols": ["a", "b"]}}
    assert lib["row_keys"](cfg, frame) == ["1|x", "2|y"]
    assert lib["row_keys"]({"spec": {"key_cols": ["zz"]}}, frame) == ["0", "1"]
    cfg = {"spec": {"session_col": "a", "step_col": "b"}}
    assert lib["row_keys"](cfg, frame) == ["1|x", "2|y"]


class _Evaluator:
    def __init__(self, frame, spec=None, classification=False):
        self.frames = {"eval": frame}
        self.spec = spec or {}
        self.classification = classification


class _Bundle:
    def __init__(self, **calls):
        for name, fn in calls.items():
            setattr(self, name, fn)


def test_tabular_predictions_use_the_median_of_a_quantile_bundle(lib):
    frame = pd.DataFrame({"x": [1.0, 2.0]})
    quantile = _Bundle(
        task="quantile", predict=lambda f: {0.1: f.x - 1, 0.5: f.x, 0.9: f.x + 1}
    )
    point = _Bundle(predict=lambda f: f.x * 2)
    ev = _Evaluator(frame)
    values, labels, keys = lib["predict_window"]("tabular", ev, quantile)
    assert list(values) == [1.0, 2.0] and labels is None and keys is None
    assert list(lib["predict_window"]("tabular", ev, point)[0]) == [2.0, 4.0]


def test_survival_anomaly_and_numeric_policy_predictions(lib):
    ev = _Evaluator(pd.DataFrame({"x": [1.0, 2.0]}))
    for kind, name in (
        ("survival", "risk"),
        ("anomaly", "score"),
        ("pumped", "action"),
    ):
        bundle = _Bundle(**{name: lambda f: f.x + 1})
        values, labels, _keys = lib["predict_window"](kind, ev, bundle)
        assert list(values) == [2.0, 3.0] and labels is None


def test_survival_risk_is_scored_in_chunks_in_row_order(lib):
    sizes = []

    def risk(f):
        sizes.append(len(f))
        return f.x * 2

    n = lib["SURVIVAL_CHUNK_ROWS"] * 2 + 5
    ev = _Evaluator(pd.DataFrame({"x": np.arange(n, dtype="float64")}))
    values, labels, keys = lib["predict_window"]("survival", ev, _Bundle(risk=risk))
    assert sizes == [lib["SURVIVAL_CHUNK_ROWS"], lib["SURVIVAL_CHUNK_ROWS"], 5]
    assert (
        list(values) == [2.0 * i for i in range(n)] and labels is None and keys is None
    )


def test_models_without_an_entry_are_the_stored_models_nobody_registers(lib):
    entries = [
        {"task_id": "t1", "model_name": "a"},
        {"task_id": "t2", "model_name": "b"},
    ]
    stored = {("t1", "a"), ("t1", "old"), ("t2", "b"), ("t3", "c")}
    assert lib["models_without_entry"](stored, entries) == [("t1", "old"), ("t3", "c")]
    assert lib["models_without_entry"]({("t1", "a")}, entries) == []


def test_every_record_table_is_an_operate_table_with_task_and_model_columns(lib):
    for table in lib["RECORD_TABLES"]:
        ddl = lib["MODEL_DDL"][table]
        assert "task_id string" in ddl and "model_name string" in ddl, table


def test_a_request_without_a_task_or_with_another_kind_is_refused(lib):
    with pytest.raises(ValueError, match="not a task that this request can score"):
        lib["check_request"]("", {}, "", "")
    with pytest.raises(ValueError, match="not a task that this request can score"):
        lib["check_request"]("survival.unit_lifetime", {}, "", "")


def test_a_request_needs_keys_or_a_window_unless_it_is_the_default(lib):
    with pytest.raises(ValueError, match="give keys or a window"):
        lib["check_request"]("price_daily.price", {}, "", "")
    _cfg, time_col, start, end = lib["check_request"](
        "price_daily.price", {}, "", "", latest_days=31
    )
    assert time_col == "local_date" and start is None and end is None


def test_a_request_checks_its_keys_and_its_window(lib):
    with pytest.raises(ValueError, match="keys must be key columns"):
        lib["check_request"]("price_daily.price", {"carrier": "x"}, "", "")
    with pytest.raises(ValueError, match="no time column"):
        lib["check_request"]("ccpp.output", {}, "2025-01-01", "")
    _cfg, _col, start, end = lib["check_request"](
        "price_daily.price", {"market_area_code": "de_lu"}, "2025-01-01", "2025-01-31"
    )
    assert (start.isoformat(), end.isoformat()) == ("2025-01-01", "2025-01-31")


def test_the_default_request_is_small_and_has_a_short_worst_case(lib):
    assert lib["DEFAULT_WINDOW_DAYS"] == 1 and lib["DEFAULT_ROW_LIMIT"] == 100
    assert 15 * lib["REQUEST_LIMIT_SECONDS"] <= 90 * 60
    assert lib["REQUEST_STACK_SECONDS"] < lib["REQUEST_LIMIT_SECONDS"]


def test_request_positions_keep_the_window_and_the_newest_rows(lib):
    import datetime

    frame = pd.DataFrame(
        {"local_date": pd.date_range("2025-01-01", periods=10, freq="D")}
    ).sample(frac=1, random_state=3)
    frame = frame.reset_index(drop=True)
    keys = [str(i) for i in range(len(frame))]
    start, end = datetime.date(2025, 1, 3), datetime.date(2025, 1, 8)
    inside = lib["request_positions"](frame, keys, "local_date", start, end, None)
    days = sorted(frame.loc[inside, "local_date"].dt.day)
    assert days == [3, 4, 5, 6, 7, 8]
    newest = lib["request_positions"](frame, keys, "local_date", start, end, 2)
    assert sorted(frame.loc[newest, "local_date"].dt.day) == [7, 8]


def test_request_positions_without_a_time_column_keep_the_last_keys(lib):
    frame = pd.DataFrame({"x": range(5)})
    keys = ["e", "a", "d", "b", "c"]
    picked = lib["request_positions"](frame, keys, None, None, None, 2)
    assert sorted(keys[i] for i in picked) == ["d", "e"]
    assert len(lib["request_positions"](frame, keys, None, None, None, None)) == 5


def test_a_categorical_policy_gives_text_labels(lib):
    ev = _Evaluator(pd.DataFrame({"x": [1, 2]}))
    values, labels, keys = lib["predict_window"](
        "action", ev, _Bundle(action=lambda f: np.array([3, 4]))
    )
    assert values is None and list(labels) == ["3", "4"] and keys is None


def test_an_unknown_kind_is_refused(lib):
    with pytest.raises(ValueError, match="no monitoring prediction"):
        lib["predict_window"]("matching", _Evaluator(pd.DataFrame()), _Bundle())


def test_monitored_columns_by_kind(lib):
    frame = pd.DataFrame({"a": [1], "b": [2], "item": [3]})
    pumped = _Evaluator(frame, {"state_cols": ["a", "zz"]})
    ranking = _Evaluator(frame, {"src_col": "item"})
    assert lib["monitored_columns"]("pumped", None, pumped, frame) == ["a"]
    assert lib["monitored_columns"]("ranking", None, ranking, frame) == ["item"]
    assert lib["monitored_columns"]("weak", None, _Evaluator(frame), frame) == []
    assert (
        lib["monitored_columns"]("reconstruction", None, _Evaluator(frame), frame) == []
    )


def test_the_prediction_series_holds_numbers_or_labels(lib):
    nums = lib["prediction_series"]({"values": np.array([1.0, 2.0]), "labels": None})
    text = lib["prediction_series"](
        {"values": None, "labels": np.array(["a", "b"], dtype=object)}
    )
    assert nums.dtype == "float64" and text.dtype == object


# --- the foundation model upload command -------------------------------------------


class _Response:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


class _Session:
    def __init__(self, shas):
        self.shas = shas
        self.urls = []

    def get(self, url, **_):
        self.urls.append(url)
        for repo, sha in self.shas.items():
            if f"/models/{repo}/revision/" in url:
                return _Response({"sha": sha})
        raise AssertionError(url)


def test_the_committed_configuration_is_complete_and_unpinned_models_are_found():
    models = up.load_config()
    assert {m["key"] for m in models} >= {"chronos2", "timesfm25", "ttm_r2"}
    for m in models:
        assert m["licence"] and m["include"] and m["ref"]


def test_a_model_key_may_appear_once(tmp_path):
    path = tmp_path / "models.yml"
    row = "- {key: a, repo_id: r, ref: main, licence: mit, include: ['*.json']}\n"
    path.write_text("models:\n" + row + row, encoding="utf-8")
    with pytest.raises(ValueError, match="twice"):
        up.load_config(path)


def test_files_are_chosen_by_pattern_and_sorted():
    tree = [
        {"type": "file", "path": "model.safetensors", "size": 5},
        {"type": "file", "path": "config.json", "size": 1},
        {"type": "file", "path": "notes.md", "size": 2},
        {"type": "directory", "path": "onnx"},
    ]
    chosen = up.select_files(tree, ["*.json", "*.safetensors"])
    assert [f["path"] for f in chosen] == ["config.json", "model.safetensors"]


def test_the_manifest_keeps_the_other_models_and_records_the_hashes():
    model = {"key": "a", "repo_id": "o/a", "licence": "mit"}
    first = up.merge_manifest(None, up.manifest_entry(model, "r1", {"f": "h1"}))
    second = up.merge_manifest(
        first,
        up.manifest_entry({**model, "key": "b"}, "r2", {"g": "h2"}),
    )
    assert sorted(second["models"]) == ["a", "b"]
    assert second["models"]["a"]["revision"] == "r1"
    assert second["models"]["b"]["files"] == {"g": "h2"}
    assert second["models"]["a"]["licence_restriction"] == "none"


def test_a_model_without_a_revision_gets_the_latest_of_its_ref():
    session = _Session({"o/a": "sha-a"})
    models = [
        {"key": "a", "repo_id": "o/a", "ref": "main", "revision": None},
        {"key": "b", "repo_id": "o/b", "ref": "main", "revision": "pinned"},
    ]
    found = up.pin_revisions(session, models)
    assert [(m["key"], m["latest"]) for m in found] == [("a", "sha-a")]


def test_a_file_is_sent_to_the_folder_of_its_model_and_revision():
    assert up.remote_dir("chronos2", "abc").endswith("/foundation_models/chronos2/abc")


FETCHED_MODEL = {
    "key": "m",
    "repo_id": "o/m",
    "ref": "main",
    "licence": "mit",
    "include": ["*.json", "*.safetensors"],
    "fetch": "databricks",
    "revision": "r1",
}


def test_a_model_is_fetched_into_the_volume_folder_and_recorded(tmp_path, monkeypatch):
    tree = [
        {"type": "file", "path": "config.json", "size": 2},
        {"type": "file", "path": "model.safetensors", "size": 3},
    ]
    monkeypatch.setattr(up, "list_tree", lambda *args, **kwargs: tree)

    def fake_download(session, repo, revision, file, folder, source="hub"):
        target = folder / file["path"]
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"x" * file["size"])
        return target

    monkeypatch.setattr(up, "download", fake_download)
    folder = up.fetch_into_volume(FETCHED_MODEL, root=tmp_path, session=object())
    assert folder == str(tmp_path / "m" / "r1")
    entry = json.loads((tmp_path / up.MANIFEST_NAME).read_text())["models"]["m"]
    assert entry["revision"] == "r1"
    assert sorted(entry["files"]) == ["config.json", "model.safetensors"]


def test_an_unpinned_model_is_not_fetched(tmp_path):
    with pytest.raises(ValueError, match="no pinned revision"):
        up.fetch_into_volume({**FETCHED_MODEL, "revision": None}, root=tmp_path)


def test_the_fetch_place_must_be_laptop_or_databricks(tmp_path):
    path = tmp_path / "models.yml"
    path.write_text(
        "models:\n- {key: a, repo_id: o/a, ref: main, licence: mit, "
        "include: ['*.json'], fetch: cloud}\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="fetch must be"):
        up.load_config(path)


def test_the_upload_command_leaves_a_databricks_fetched_model_to_the_notebook(capsys):
    assert up.model_config("smollm3_3b")["fetch"] == up.FETCH_DATABRICKS
    code = up.main(
        ["--dry-run", "--model", "smollm3_3b"], session=object(), api=object()
    )
    assert code == 0
    assert "Fetched by the Databricks notebook: smollm3_3b" in capsys.readouterr().out
