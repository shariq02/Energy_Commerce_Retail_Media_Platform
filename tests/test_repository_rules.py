"""Unit tests for the repository rules: the pure (non-Spark-API) parts of the shared
notebook libraries, the static rules of the notebook sources, and the schema, mapping
and contract rules.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: November 2026

The ML library (`_ml_lib.py`, with its label-proxy check), the
Silver libraries with their genomics part, the Gold library, the EDA library, and the
registry rows that the generator builds from the Silver structures. The libraries are loaded through `tests/_notebook_loader.py`, which
reproduces the notebooks' own `%run` chain. Only functions that do not call a live
Spark API are exercised: those need a real cluster, which this suite does not have.

The layer rules that `lint.py` and CI do not check: a notebook that writes a table
calls the hard-fail gate, `toPandas` stays in the files that may use it, the build
code never reads the test partition, shared tables are reached through the helpers,
and the findings call of every model notebook is complete. The header, the cell limit
and the document references are checked by `lint.py`, not here.

The source contracts and their mappings (energy and weather), the Bronze merge rules,
the source-to-ecosystem map, the cross-ecosystem join rules and the static structure
of the shared_conformed setup notebook. The Bronze data lives in Databricks, so no test
validates rows. All tests write only to a temporary folder.
"""

from __future__ import annotations

import ast
import contextlib
import copy
import datetime as dt
import json
import math
import re
import subprocess
import unicodedata
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
import yaml

from src.schemas._generate_field_classes import (
    _genomics_namespace,
    _semantic_namespace,
    assert_registry_complete,
    build_rows,
)
from src.schemas._silver_notebook_scan import (
    all_read_silver_tables,
    silver_notebooks,
    write_silver_targets,
)
from src.schemas.reference.cross_ecosystem_join_rules import (
    CONFORMED_DIMENSIONS,
    ENERGY_LOCAL_DIMENSIONS,
    JoinMechanism,
    JoinRequest,
    validate_cross_ecosystem_join,
)
from tests._notebook_loader import (
    REPO_ROOT,
    genomics_bronze_sources,
    load_eda_common,
    load_genomics_common,
    load_gold_common,
    load_ml_common,
    load_ml_inspect,
    load_model_common,
    load_model_libs,
    load_silver_common,
)

pytestmark = [pytest.mark.unit, pytest.mark.schema]

_SILVER = REPO_ROOT / "databricks" / "silver"
_GOLD = REPO_ROOT / "databricks" / "gold"


CALENDARS = [
    "energy_daily",
    "quarter_hour",
    "redispatch",
    "honda",
    "clinvar_snapshot",
    "clinvar_snapshot_annual",
    "trial_start",
    "faers_quarter",
    "cross_border",
    "energy_daily_week",
    "buildout_month",
    "unit_year",
    "retail_month",
    "olist_purchase",
    "train_delay",
    "state_day",
    "goods_flow_week",
    "border_trade_month",
    "accident_date",
    "waybill_date",
    "publication_year",
]


@pytest.fixture(scope="module")
def ml():
    return load_ml_common()


def _d(s):
    return dt.date.fromisoformat(s)


@pytest.mark.parametrize("key", CALENDARS)
def test_split_calendars_are_ordered_and_do_not_overlap(ml, key):
    cal = ml["SPLIT_CALENDARS"][key]
    assert _d(cal["train"][0]) < _d(cal["train"][1]) < _d(cal["validation"][0])
    assert _d(cal["validation"][1]) < _d(cal["test"][0])


@pytest.mark.parametrize("key", CALENDARS)
def test_every_calendar_has_an_embargo_and_rolling_blocks_inside_train(ml, key):
    cal = ml["SPLIT_CALENDARS"][key]
    assert ml["EMBARGO_DAYS"][key] >= 1
    for a, b in ml["ROLLING_BLOCKS"][key]:
        assert _d(cal["train"][0]) <= _d(a) <= _d(b) <= _d(cal["train"][1])


def test_the_train_stops_start_with_the_wider_station_set_from_the_calendar(ml):
    assert ml["SPLIT_CALENDARS"]["train_delay"]["train"][0] == "2025-11-03"
    notebook = _read(_ML / "logistics" / "01_logistics_datasets.py")
    assert 'SPLIT_CALENDARS["train_delay"]["train"][0]' in notebook
    assert "2025-11-03" not in notebook


def test_every_calendar_of_the_spec_is_tested(ml):
    assert set(CALENDARS) == set(ml["SPLIT_CALENDARS"])


@pytest.mark.parametrize(
    ("calendar", "first_test_day"),
    [
        ("train_delay", "2026-06-01"),
        ("state_day", "2026-05-01"),
        ("goods_flow_week", "2025-01-01"),
        ("border_trade_month", "2024-01-01"),
        ("accident_date", "2023-01-01"),
        ("waybill_date", "2023-01-01"),
        ("olist_purchase", "2018-07-01"),
        ("buildout_month", "2025-08-01"),
    ],
)
def test_the_logistics_test_periods_start_on_the_agreed_day(
    ml, calendar, first_test_day
):
    assert ml["partition_for_date_py"](first_test_day, calendar) == "test"
    day_before = _d(first_test_day) - dt.timedelta(days=1)
    assert ml["partition_for_date_py"](day_before.isoformat(), calendar) == "embargo"


def test_a_vessel_and_a_courier_stay_in_one_partition(ml):
    datasets = ml["ML_SPEC"]["datasets"]
    for name, group in (
        ("vessel_next_position", "vessel_id"),
        ("parcel_duration", "courier_id"),
        ("parcel_late_completion", "courier_id"),
    ):
        assert datasets[name]["split"]["rule"] == "hash_group"
        assert datasets[name]["split"]["group_cols"] == [group]
        assert datasets[name]["group_col"] == group


def _notebook_cell(path: Path, title: str) -> str:
    """The text of the notebook cell with this title."""
    cells = _read(path).split("# COMMAND ----------")
    return next(cell for cell in cells if f"# DBTITLE 1,{title}" in cell)


def _code_lines(cell: str) -> str:
    return "\n".join(x for x in cell.splitlines() if not x.lstrip().startswith("#"))


_VARIANT_DATASETS = (
    "variant_pathogenicity",
    "variant_high_impact",
    "variant_carrier_screening",
    "variant_actionable_rare",
)


def test_a_variant_without_a_gene_is_its_own_split_group(ml):
    datasets = ml["ML_SPEC"]["datasets"]
    path = _ML / "genomics" / "01_genomics_datasets.py"
    cells = _read(path).split("# COMMAND ----------")
    cell = _code_lines(next(x for x in cells if 'FRAMES["variant_pathogenicity"]' in x))
    assert 'F.coalesce(F.col("gene_key"), F.col("variant_key"))' in cell
    for name in _VARIANT_DATASETS:
        spec = datasets[name]
        assert spec["split"]["rule"] == "hash_group", name
        assert spec["split"]["rule_id"] == "hash:gene_key_else_variant_key", name
        assert spec["split"]["group_cols"] == ["split_group"], name
        assert spec["group_col"] == "split_group", name
        # the gene stays out of the features; the split group is the group column
        assert spec["contract"]["overrides"]["gene_key"][0] == "flag", name
        assert spec["contract"]["overrides"]["split_group"][0] == "group", name
        frame = cell.split(f'FRAMES["{name}"]')[1].split("FRAMES[")[0]
        assert '.withColumn("split_group", _split_group)' in frame, name


def test_the_accident_features_hold_nothing_that_follows_from_the_accident(ml):
    spec = ml["ML_SPEC"]["datasets"]["rail_accident_severity"]
    cell = _code_lines(
        _notebook_cell(_ML / "logistics" / "01_logistics_datasets.py", "Rail accidents")
    )
    used = set(re.findall(r'"([a-z_]+)"', cell))
    after = {
        name
        for name in used
        if ml["is_label_derived"](
            name, spec["label_derived"], spec["label_derived_like"]
        )
    }
    # the two columns that make the target
    assert after == {"total_killed", "total_injured"}
    assert 'groupBy("incident_type", "incident_id")' in cell
    assert spec["grain"] == ["incident_type", "incident_id"]


def test_the_previous_stop_is_an_earlier_stop_of_the_same_ride():
    cell = _notebook_cell(
        _ML / "logistics" / "01_logistics_datasets.py",
        "Train arrival delay -- the delay at the stop before",
    )
    assert 'Window.partitionBy("_ride")' in cell
    assert '.orderBy("stop_number_on_ride")' in cell
    assert "rowsBetween(Window.unboundedPreceding, -1)" in cell
    pattern = re.search(r'regexp_extract\("train_stop_id", "([^"]+)", 1\)', cell)[1]
    assert re.match(pattern, "123-2605010830-7")[1] == "123-2605010830"
    assert re.match(pattern, "-123-2605010830-12")[1] == "-123-2605010830"


def test_the_measured_weather_of_the_day_is_declared_as_a_stand_in(ml):
    columns = [f"same_day_{name}" for name in ml["SAME_DAY_WEATHER"]]
    for name in ("train_arrival_delay", "train_cancellation", "germany_state_day"):
        contract = ml["ML_SPEC"]["datasets"][name]["contract"]
        assert set(columns) <= set(contract["perfect_prognosis"]), name


def test_a_left_out_feature_that_does_not_exist_is_reported(ml):
    spec = yaml.safe_load(
        (REPO_ROOT / "src" / "schemas" / "mappings" / "model_tasks.yml").read_text(
            encoding="utf-8"
        )
    )
    left_out = spec["tasks"]["train_arrival_delay.delay"]["fit"]["drop"]
    problems = ml["dropped_feature_problems"]
    assert problems({"train_arrival_delay": left_out}) == []
    found = problems({"train_arrival_delay": left_out[1:]})
    assert len(found) == 1
    assert left_out[0] in found[0]


def test_the_border_trade_is_added_up_from_one_of_its_three_tables():
    cell = _notebook_cell(
        _ML / "logistics" / "02_cross_ecosystem_datasets.py", "Border trade per month"
    )
    assert 'F.col("commodity_code").isNotNull()' in cell
    assert 'F.col("state_code").isNull()' in cell


@pytest.mark.parametrize(
    ("date", "expected"),
    [
        ("2018-09-30", "excluded"),
        ("2018-10-01", "train"),
        ("2025-06-28", "train"),
        ("2025-06-29", "embargo"),
        ("2025-06-30", "embargo"),
        ("2025-07-01", "validation"),
        ("2025-12-29", "validation"),
        ("2025-12-30", "embargo"),
        ("2026-01-01", "test"),
        ("2026-09-01", "test"),
    ],
)
def test_energy_daily_partition_boundaries(ml, date, expected):
    assert ml["partition_for_date_py"](date, "energy_daily") == expected


def test_redispatch_test_partition_closes_with_the_old_regime(ml):
    f = ml["partition_for_date_py"]
    assert f("2020-12-31", "redispatch") == "test"
    assert f("2021-01-01", "redispatch") == "excluded"


def test_partition_dates_never_reappear_after_the_embargo(ml):
    # walking the calendar day by day must move train -> embargo -> validation
    # -> embargo -> test and never go backwards
    order = {"excluded": 0, "train": 1, "embargo": 2, "validation": 3, "test": 4}
    day = _d("2018-09-25")
    last = "excluded"
    seen_test = False
    while day < _d("2026-03-01"):
        p = ml["partition_for_date_py"](day.isoformat(), "energy_daily")
        if p == "embargo":
            day += dt.timedelta(days=1)
            continue
        assert order[p] >= order[last]
        last = p
        seen_test = seen_test or p == "test"
        day += dt.timedelta(days=1)
    assert seen_test


@pytest.mark.parametrize(
    ("year", "easter"),
    [(2024, "2024-03-31"), (2025, "2025-04-20"), (2026, "2026-04-05")],
)
def test_easter_sunday(ml, year, easter):
    assert ml["easter_sunday"](year).isoformat() == easter


def test_german_holidays_include_the_movable_and_fixed_dates(ml):
    days = {d.isoformat() for d in ml["holiday_dates"]("DE", 2025)}
    assert {
        "2025-04-18",
        "2025-04-21",
        "2025-05-29",
        "2025-06-09",
        "2025-10-03",
    } <= days


def test_every_market_area_country_has_holiday_rules(ml):
    assert set(ml["MARKET_AREA_COUNTRY"].values()) <= set(ml["HOLIDAY_RULES"])


def test_gap_caps_and_never_filled_are_disjoint_and_non_negative(ml):
    caps = ml["GAP_LIMIT_CAPS_HOURS"]
    assert all(v >= 0 for v in caps.values())
    assert not set(caps) & set(ml["NEVER_FILLED"])
    assert caps["wind_direction"] == 1


def test_realised_lags_below_two_days_are_refused_before_any_spark_call(ml):
    with pytest.raises(ValueError):
        ml["add_date_lags"](None, keys=[], date_col="d", cols=["x"], lags=[1])
    with pytest.raises(ValueError):
        ml["add_timestamp_lags"](None, keys=[], ts_col="t", cols=["x"], lag_days=[0])


def test_derive_contract_classifies_columns_by_clock(ml):
    contract, classes, defaulted = ml["derive_contract"](
        [
            "market_area_code",
            "local_date",
            "target_price",
            "price_lag2",
            "forecast_total_mwh",
            "day_of_week",
            "capacity_net_mw",
            "mystery",
            "hub_height_is_missing",
            "prefix_view_count",
            "user_hist_session_count",
        ],
        keys=["market_area_code"],
        time_col="local_date",
        registry=("capacity_net_mw",),
    )
    by = {c[0]: c for c in contract}
    assert by["market_area_code"][1] == "key"
    assert by["local_date"][1] == "time"
    assert by["target_price"][1] == "target"
    assert by["price_lag2"][1:4] == ("feature", "observation_realised", 2)
    assert by["forecast_total_mwh"][2] == "publication_before_day"
    assert by["day_of_week"][2] == "calendar"
    assert by["capacity_net_mw"][2] == "registry_effective"
    assert by["hub_height_is_missing"][1] == "flag"
    assert by["prefix_view_count"][2] == "session_prefix"
    assert by["user_hist_session_count"][2] == "user_history_before_session"
    assert defaulted == ["mystery"]
    assert {c[0]: c[1] for c in classes}["target_price"] == "F"


def test_derive_contract_skips_provenance_columns(ml):
    contract, _, _ = ml["derive_contract"](
        ["dataset_id", "_ml_run_id", "x"], keys=[], time_col=None
    )
    assert [c[0] for c in contract] == ["x"]


def test_derive_contract_marks_a_declared_label_derived_column(ml):
    contract, classes, _ = ml["derive_contract"](
        ["variant_key", "target_flag", "leaky_score", "plain_score"],
        keys=["variant_key"],
        time_col=None,
        label_derived=("leaky_score",),
        default_clock="static_annotation",
    )
    by = {c[0]: c for c in contract}
    assert by["leaky_score"][1] == "label_derived"
    assert by["plain_score"][1:3] == ("feature", "static_annotation")
    assert "leaky_score" not in {c[0] for c in classes}


def test_derive_contract_marks_the_columns_named_by_a_part_of_their_name(ml):
    contract, _, _ = ml["derive_contract"](
        [
            "variant_key",
            "target_is_rare",
            "gnomad_eur_allele_frequency",
            "is_rare_variant",
            "plain_score",
        ],
        keys=["variant_key"],
        time_col=None,
        label_derived_like=("allele_frequency", "is_rare"),
        default_clock="static_annotation",
    )
    by = {c[0]: c[1] for c in contract}
    assert by["gnomad_eur_allele_frequency"] == "label_derived"
    assert by["is_rare_variant"] == "label_derived"
    assert by["plain_score"] == "feature"
    # a target is a target even when a part of its name is declared
    assert by["target_is_rare"] == "target"


def test_a_biological_target_class_column_is_no_target(ml):
    contract, classes, _ = ml["derive_contract"](
        ["gene_key", "target_class_count", "target_class_enzyme", "target_is_rare"],
        keys=["gene_key"],
        time_col=None,
        default_clock="static_annotation",
    )
    by = {c[0]: c[1] for c in contract}
    assert by["target_class_count"] == "feature"
    assert by["target_class_enzyme"] == "feature"
    assert by["target_is_rare"] == "target"
    assert [c[0] for c in classes if c[1] == "F"] == ["target_is_rare"]


def test_is_label_derived_reads_names_and_parts_of_names(ml):
    f = ml["is_label_derived"]
    assert f("a", ("a",), ())
    assert f("x_allele_count", (), ("allele_count",))
    assert not f("x_score", ("a",), ("allele_count",))


def test_the_benchmark_datasets_do_not_read_the_frequency_or_the_coordinates(ml):
    frequency = {
        "allele_count",
        "allele_number",
        "allele_frequency",
        "minor_allele_frequency",
        "minor_allele_count",
    }
    for name, dataset in ml["ML_SPEC"]["datasets"].items():
        if dataset.get("benchmark_set") is None:
            continue
        assert frequency <= set(dataset["label_derived"]), name
        # a variant in several sets is mostly a pathogenic one: the count follows the label
        assert {"benchmark_set_count", "is_in_several_benchmark_sets"} <= set(
            dataset["label_derived"]
        ), name
        overrides = dataset["contract"]["overrides"]
        for column in ("variant_key", "contig", "position", "reference_allele"):
            assert overrides[column][0] == "key", name


def test_every_label_derived_like_entry_is_a_non_empty_text(ml):
    for name, dataset in ml["ML_SPEC"]["datasets"].items():
        for part in dataset.get("label_derived_like", []):
            assert isinstance(part, str) and part, name


def test_the_scores_that_hold_the_label_are_declared_label_derived(ml):
    datasets = ml["ML_SPEC"]["datasets"]
    assert {"enhanced_druggability_score", "gene_average_druggability"} <= set(
        datasets["gene_pharmacogene"]["label_derived"]
    )
    assert "dependent_cell_line_share" in set(
        datasets["depmap_essentiality"]["label_derived"]
    )


def test_the_inputs_of_the_cancer_role_rule_are_declared_label_derived(ml):
    """The role is a rule on the truncating and missense counts and the sample count."""
    declared = set(ml["ML_SPEC"]["datasets"]["gene_cancer_role"]["label_derived"])
    assert {
        "is_oncogene_candidate",
        "is_tumor_suppressor_candidate",
        "truncating_mutations",
        "missense_mutations",
        "unique_samples_affected",
        "cancer_priority_score",
    } <= declared


def test_the_assay_type_of_the_mhc_binding_rows_is_declared_label_derived(ml):
    """The mass-spectrometry rows have no non-binders: the assay type holds the label."""
    declared = set(ml["ML_SPEC"]["datasets"]["mhc_binding"]["label_derived"])
    assert {"assay_response_measured", "assay_method"} <= declared


def test_the_fill_check_reads_flag_columns_only():
    """A number named `_filled` (the imputed hub height) has no gap column."""
    text = (_ML / "gate" / "01_ml_gates.py").read_text(encoding="utf-8")
    cell = text.split("# DBTITLE 1,Null handling")[1].split("# COMMAND")[0]
    assert 'c.endswith("_filled") and c in flags' in cell
    assert '== "boolean"' in cell


def test_no_dataset_declares_a_trend_year_feature(ml):
    for name, dataset in ml["ML_SPEC"]["datasets"].items():
        overrides = dataset.get("contract", {}).get("overrides", {})
        assert "trend_years" not in overrides, name


def test_the_energy_builders_use_the_fixed_targets_and_no_year_feature():
    energy = REPO_ROOT / "databricks" / "ml" / "energy"
    market = (energy / "01_market_datasets.py").read_text(encoding="utf-8")
    units = (energy / "02_unit_and_site_datasets.py").read_text(encoding="utf-8")
    zones = (energy / "03_zone_and_weather_datasets.py").read_text(encoding="utf-8")
    assert re.search(r'"target_ended",\s*F\.coalesce\(', units)
    assert "rangeBetween(-SPIKE_WINDOW_DAYS, -1)" in market
    assert "SPIKE_WINDOW_DAYS = 90" in market and "SPIKE_RATIO = 1.5" in market
    assert "SPIKE_THRESHOLD" not in market
    assert 'percentile_approx("target_price_eur_per_mwh", 0.95)' not in market
    assert not re.search(r'"iso_week",\s*"year"', market)
    assert '.alias("year")' not in units and '"year": F.year' not in units
    assert "trend_years" not in zones


# Columns the listed leakage check showed at a low error share against the label; each
# one is built from the label or from one of its inputs (checked in the Silver rules).
_LABEL_INPUT_COLUMNS = {
    "variant_high_impact": [
        "is_highly_conserved_region",
        "drug_response_priority_score",
    ],
    "variant_actionable_rare": [
        "clinical_impact_priority",
        "cancer_variant_priority",
        "drug_response_impact",
        "polygenic_risk_contribution",
        "drug_response_significance_points",
        "clinical_significance_label__matched_text",
    ],
    "variant_carrier_screening": ["clinical_significance_frequency_score"],
}


@pytest.mark.parametrize("dataset", sorted(_LABEL_INPUT_COLUMNS))
def test_the_columns_built_from_the_label_are_declared_label_derived(ml, dataset):
    spec = ml["ML_SPEC"]["datasets"][dataset]
    missing = [
        c
        for c in _LABEL_INPUT_COLUMNS[dataset]
        if not ml["is_label_derived"](
            c, spec.get("label_derived", ()), spec.get("label_derived_like", ())
        )
    ]
    assert not missing, f"{dataset}: {missing}"


class _Appends:
    """A stand-in for `spark`: records every Delta append as (table, rows)."""

    def __init__(self):
        self.appends = []

    def createDataFrame(self, rows, ddl):
        return _Frame(self, rows)


class _Frame:
    def __init__(self, owner, rows):
        self.owner, self.rows = owner, rows
        self.write = self

    def format(self, _name):
        return self

    def mode(self, _name):
        return self

    def saveAsTable(self, table):
        self.owner.appends.append((table, self.rows))


@pytest.fixture
def appends(ml, monkeypatch):
    fake = _Appends()
    monkeypatch.setitem(ml, "spark", fake)
    return fake


def test_audit_and_watermark_rows_are_one_commit_each_inside_a_batch(ml, appends):
    ml["record_check"]("c", "s", "m1", True, rid="ml-r")
    assert len(appends.appends) == 1
    appends.appends.clear()
    with ml["batched_logs"]():
        for name in ("a", "b", "c"):
            ml["record_check"]("c", "s", name, True, rid="ml-r")
        ml["log_watermark"]("ml-r", "s", "c", 5, ml["now_utc"]())
        assert appends.appends == []
    tables = {table: len(rows) for table, rows in appends.appends}
    assert tables == {ml["AUDIT_TABLE"]: 3, ml["WATERMARK_TABLE"]: 1}


def test_a_failed_check_inside_a_batch_is_still_stored(ml, appends):
    with pytest.raises(RuntimeError, match="ML GATE FAILED"), ml["batched_logs"]():
        ml["check"]("c", "s", "bad", False, detail="x", rid="ml-r")
    ((table, rows),) = appends.appends
    assert table == ml["AUDIT_TABLE"] and rows[0][8] == "FAIL"


def test_a_gold_check_waits_for_the_flush_and_names_its_stage(ml, appends):
    ml["record_check"]("c", "s", "good", True, rid="gold-r")
    assert appends.appends == []
    with pytest.raises(RuntimeError, match="^GOLD GATE FAILED"):
        ml["check"]("c", "s", "bad", False, detail="x", rid="gold-r")
    ((table, rows),) = appends.appends
    assert table == ml["AUDIT_TABLE"] and len(rows) == 2


def test_a_long_batch_is_flushed_by_size_and_stopped_at_the_end(ml, appends):
    ml["start_log_batch"]()
    for i in range(3):
        ml["record_check"]("c", "s", f"m{i}", True, rid="ml-r")
    ml["flush_log_batch"](5)
    assert appends.appends == []
    for i in range(3, 5):
        ml["record_check"]("c", "s", f"m{i}", True, rid="ml-r")
    ml["flush_log_batch"](5)
    assert [len(rows) for _table, rows in appends.appends] == [5]
    ml["record_check"]("c", "s", "last", True, rid="ml-r")
    ml["stop_log_batch"]()
    assert [len(rows) for _table, rows in appends.appends] == [5, 1]
    ml["record_check"]("c", "s", "after", True, rid="ml-r")
    assert [len(rows) for _table, rows in appends.appends] == [5, 1, 1]


def test_the_gate_stores_its_audit_rows_in_batches_and_before_it_can_fail():
    text = (_ML / "gate" / "01_ml_gates.py").read_text(encoding="utf-8")
    assert text.index("start_log_batch()") < text.index("def audit_dataset(")
    assert "flush_log_batch(AUDIT_BATCH_ROWS)" in text
    cell = text.split("# DBTITLE 1,Write the gate results and fail on any FAIL")[1]
    assert cell.index("stop_log_batch()") < cell.index("raise RuntimeError(")


def test_the_null_rates_go_into_the_same_write_as_the_null_classes(
    ml, appends, monkeypatch
):
    written = []
    monkeypatch.setitem(ml, "replace_rows", lambda df, *a, **k: written.append(df.rows))
    ml["register_null_classes"](
        "d",
        "energy",
        [("a", "C", "m", None), ("b", "A", "m", None)],
        {"a": (0.25, "keep")},
    )
    (rows,) = written
    by_column = {r[1]: r for r in rows}
    assert by_column["a"][6:8] == (0.25, "keep") and by_column["a"][8] is not None
    assert by_column["b"][6:8] == (None, None)


def test_every_fold_of_a_dataset_is_one_imputer_write(ml, monkeypatch):
    calls = []
    monkeypatch.setitem(
        ml,
        "replace_rows",
        lambda df, table, **k: calls.append((table, len(df.rows), k["predicate"])),
    )
    monkeypatch.setitem(ml, "spark", _Appends())
    folds = [(-1, [("c", "m", {})], 10), (0, [("c", "m", {})], 8), (1, [], 6)]
    ml["record_imputers"]("d", "energy", folds)
    ((table, count, predicate),) = calls
    assert table == "imputer_parameters" and count == 2
    assert "fold_id IN (-1, 0)" in predicate


def test_the_fit_keeps_the_used_rows_instead_of_a_second_grain_scan():
    """The fit drops the embargo and excluded rows, so the fitted rows are compared
    with the assembled rows of the used partitions, never with all assembled rows."""
    text = (_ML / "_ml_lib.py").read_text(encoding="utf-8")
    body = text[text.index("def build_dataset(") : text.index("def build_datasets(")]
    assert body.count("assert_unique_grain(") == 1
    assert 'partition_col="partition"' in body
    assert "used_rows = assert_unique_grain(" in body
    assert '"fit_keeps_the_used_rows"' in body
    assert "fitted_rows == used_rows" in body
    assert "fitted_rows == assembled_rows" not in body
    assert "with batched_logs():" in text
    common = (REPO_ROOT / "databricks" / "_common.py").read_text(encoding="utf-8")
    grain = common[common.index("def assert_unique_grain(") :]
    assert "isin(*USED_PARTITIONS)" in grain[: grain.index("\ndef ")]


def test_a_build_writes_each_registry_table_once_and_updates_the_status_once():
    """The contract, the null classes and the manifest status of a dataset come from
    memory, not from a read of the table the build wrote a moment before; the null
    classes are written once, by the fit; the statuses of a run are one update."""
    text = (_ML / "_ml_lib.py").read_text(encoding="utf-8")
    build = text[text.index("def build_dataset(") : text.index("def build_datasets(")]
    declare = text[
        text.index("def declare_dataset(") : text.index("def build_dataset(")
    ]
    assert "register_null_classes(" not in declare
    assert text.count("register_null_classes(") == 2  # its definition and the merge
    assert "fitted.append(" in build
    assert "set_dataset_status(" not in text
    assert "contract_columns(" not in text
    assert "write_diagnostic_partitions(" not in text
    assert text.count("write_partition_manifests(") == 2  # definition and the one call
    runs = text[
        text.index("def build_datasets(") : text.index("def print_dataset_status(")
    ]
    assert (
        "finally:\n        set_dataset_statuses(fitted, fingerprints=current)" in runs
    )
    assert (
        'read_ml("null_class_registry"' not in text[text.index("def fit_transform(") :]
    )


def test_the_registry_columns_and_the_delta_version_are_read_once_per_use():
    text = (_ML / "_ml_lib.py").read_text(encoding="utf-8")
    assert text.count("spark.table(full).columns") == 1  # inside registry_columns
    # the written rows; the version comes from `delta_version_or_none` of `_common`
    assert text.count("DESCRIBE HISTORY") == 1
    assert "def delta_version_or_none(" not in text


def test_the_gate_reads_each_dataset_once_for_its_counts():
    """One cached profile gives the rows, the filled rows, the undated rows and the
    label coverage of a dataset; the manifest and the contract are read once."""
    text = (_ML / "gate" / "01_ml_gates.py").read_text(encoding="utf-8")
    assert text.count("def dataset_profile(") == 1
    assert "if eco not in _manifest_rows:" in text
    assert "if ds not in _contracts:" in text
    assert "train.count()" not in text
    assert '.filter(F.col("partition") == "train").count()' not in text
    assert "null_rates(read_dataset(ds)" not in text


def test_the_gate_reports_an_empty_column_of_the_contract():
    """A filter on `dataset_columns` holds filled columns only, so it finds nothing."""
    text = (_ML / "gate" / "01_ml_gates.py").read_text(encoding="utf-8")
    cell = text.split("# DBTITLE 1,Null handling")[1].split("# COMMAND")[0]
    assert "for c in wanted & set(dataset_profile(ds)" in cell
    assert "if filled_rows(ds, c) == 0" not in cell
    assert 'methods.get(c) != "dropped_at_null_threshold"' in cell


def test_a_dataset_without_imputation_still_drops_its_empty_columns():
    """The benchmark sets use `impute: false`; the gate fails a feature with no value."""
    text = (_ML / "_ml_lib.py").read_text(encoding="utf-8")
    branch = text.split("    if not impute:")[1].split("    train = df.filter")[0]
    assert "columns_to_drop(rates, threshold=1.0" in branch
    assert '"dropped_at_null_threshold", {"threshold": 1.0}' in branch
    assert "return df.drop(*empty)" in branch


def test_the_register_dates_are_read_as_local_days():
    """A register date is local midnight in UTC: `to_date` alone gives the day before."""
    paths = [
        _DB / "analytics" / "energy" / "02_asset_site_weather_marts.py",
        _ML / "energy" / "02_unit_and_site_datasets.py",
        _ML / "energy" / "03_zone_and_weather_datasets.py",
    ]
    late = re.compile(r'to_date\(\s*"(?:final_de)?commissioning_date|to_date\(column')
    for path in paths:
        text = path.read_text(encoding="utf-8")
        assert "with_register_days(" in text, path.name
        assert not late.search(text), path.name
        assert 'to_date("registration_date")' not in text, path.name
    common = (_DB / "_common.py").read_text(encoding="utf-8")
    for name in ("home_energy_units", "last_complete_register_day"):
        body = common.split(f"def {name}(")[1].split("\n\n\n")[0]
        assert "with_register_days(units" in body, name


def test_the_energy_and_revenue_targets_use_the_same_rows_as_their_features():
    units = (_ML / "energy" / "02_unit_and_site_datasets.py").read_text("utf-8")
    capacity = units.split("target_capacity = (")[1].split("_asset_events")[0]
    assert 'F.col("commissioning_month") <= F.lit(str(_last_month))' in capacity
    assert units.count("_last_month = (") == 1
    market = (_ML / "energy" / "01_market_datasets.py").read_text("utf-8")
    assert market.count("_event_is_valid = (") == 1
    assert "_grid.join(_tso_events" in market.split("target_redispatch = (")[1]
    sessions = (_ML / "commerce" / "01_session_and_lapse_datasets.py").read_text(
        "utf-8"
    )
    revenue = sessions.split("target_revenue = (")[1].split("provenance_tier")[0]
    assert "target_purchase_ga4.select" in revenue and "prefix_ga4" not in revenue


def test_black_friday_is_the_day_after_the_fourth_thursday_of_november(ml):
    for year, day in ((2017, "2017-11-24"), (2018, "2018-11-23"), (2025, "2025-11-28")):
        assert ml["black_friday"](year).isoformat() == day


def test_the_brazil_calendar_follows_easter_and_leaves_corpus_christi_out(ml):
    holidays = {d.isoformat() for d in ml["holiday_dates"]("BR", 2018)}
    assert "2018-03-30" in holidays  # Good Friday, two days before Easter on 1 April
    assert "2018-09-07" in holidays  # a fixed national day
    assert "2018-05-31" not in holidays  # Corpus Christi
    easter = ml["easter_sunday"](2018)
    assert easter.isoformat() == "2018-04-01"
    carnival = {
        (easter + dt.timedelta(days=o)).isoformat()
        for o in ml["CARNIVAL_EASTER_OFFSETS"]["BR"]
    }
    assert carnival == {"2018-02-12", "2018-02-13"}  # the Monday and the Tuesday


def test_the_registry_tables_that_every_ecosystem_shares_live_once(ml):
    for name in ml["ML_SHARED_TABLES"]:
        energy, commerce = ml["ml_fqn"](name, "energy"), ml["ml_fqn"](name, "commerce")
        assert energy == commerce
        assert energy.endswith(f".ml_datasets_shared.{name}")
    assert ".energy_ml_datasets." in ml["ml_fqn"]("dataset_unit", "energy")
    assert ".commerce_ml_datasets." in ml["ml_fqn"]("dataset_lapse", "commerce")
    assert ".genomics_ml_datasets." in ml["ml_fqn"]("dataset_variant", "genomics")
    assert ".logistics_ml_datasets." in ml["ml_fqn"]("dataset_logistics", "logistics")
    assert ".literature_ml_datasets." in ml["ml_fqn"]("dataset_citation", "literature")


def test_only_registry_tables_are_shared_and_there_are_seven(ml):
    assert set(ml["ML_SHARED_TABLES"]) <= set(ml["REGISTRY_DDL"])
    assert len(ml["ML_SHARED_TABLES"]) == len(ml["REGISTRY_DDL"]) == 7
    for merged in ("split_specification", "null_rate_profile", "gap_limits"):
        assert merged not in ml["REGISTRY_DDL"]


def test_the_merged_registry_tables_carry_the_columns_they_took_over(ml):
    manifest = ml["REGISTRY_DDL"]["dataset_manifest"]
    for column in ("family string", "split_rule string", "embargo_days int"):
        assert column in manifest
    classes = ml["REGISTRY_DDL"]["null_class_registry"]
    assert "null_rate_train double" in classes
    assert "decision string" in classes


def test_every_dataset_belongs_to_a_family_of_its_ecosystem(ml):
    spec = ml["ML_SPEC"]
    for name, dataset in spec["datasets"].items():
        if dataset.get("registered_only"):
            continue
        family = spec["families"][dataset["family"]]
        assert family["ecosystem"] == dataset["ecosystem"], name
        assert ml["dataset_table"](name) == f"dataset_{dataset['family']}"
        assert ml["dataset_table"](name) in ml["family_tables"](dataset["ecosystem"])


def test_every_built_dataset_declares_a_split_a_fit_and_a_known_calendar(ml):
    spec = ml["ML_SPEC"]
    for ecosystem in ml["ML_SCHEMAS"]:
        for name in ml["built_datasets"](ecosystem):
            dataset = spec["datasets"][name]
            assert {"grain", "split", "fit", "target_name"} <= set(dataset), name
            split = dataset["split"]
            for key in ("calendar", "default_calendar", "honda_calendar"):
                if key in split:
                    assert split[key] in ml["SPLIT_CALENDARS"], name
            assert dataset["fit"]["fold_mode"] in ("rolling", "grouped", "none")


def test_every_built_dataset_declares_every_fit_key(ml):
    for ecosystem in ml["ML_SCHEMAS"]:
        for name in ml["built_datasets"](ecosystem):
            fit = ml["ML_SPEC"]["datasets"][name]["fit"]
            assert set(ml["FIT_KEYS"]) <= set(fit), name


def test_spec_problems_is_empty_for_a_dataset_whose_frame_has_its_columns(ml):
    datasets = ml["ML_SPEC"]["datasets"]
    columns = {*datasets["price_daily"]["grain"], "local_date", "market_area_code"}
    assert ml["spec_problems"]("price_daily", columns) == []


def _probe_problems(ml, base, columns, **changes):
    """spec_problems of a copy of the dataset `base` with `changes`, named `_probe`."""
    datasets = ml["ML_SPEC"]["datasets"]
    datasets["_probe"] = {**datasets[base], **changes}
    try:
        return ml["spec_problems"]("_probe", columns)
    finally:
        del datasets["_probe"]


def _price_daily_columns(ml):
    base = ml["ML_SPEC"]["datasets"]["price_daily"]
    return {*base["grain"], "local_date", "market_area_code"}


def test_spec_problems_names_a_missing_fit_key_and_a_missing_column(ml):
    base = ml["ML_SPEC"]["datasets"]["price_daily"]
    fit = {k: v for k, v in base["fit"].items() if k != "date_col"}
    problems = _probe_problems(ml, "price_daily", {"market_area_code"}, fit=fit)
    assert "_probe: no fit key date_col" in problems
    assert "_probe: split column local_date is not in the frame" in problems
    assert "_probe: grain column local_date is not in the frame" in problems


@pytest.mark.parametrize("key", ["min_labelled_rows"])
@pytest.mark.parametrize("bad", [0, -5, 1.5, "10", True])
def test_spec_problems_rejects_a_bad_row_limit(ml, key, bad):
    problems = _probe_problems(
        ml, "price_daily", _price_daily_columns(ml), **{key: bad}
    )
    assert f"_probe: {key} must be a positive whole number" in problems


def test_spec_problems_accepts_a_positive_row_limit(ml):
    problems = _probe_problems(
        ml, "price_daily", _price_daily_columns(ml), min_labelled_rows=10
    )
    assert problems == []


def test_no_dataset_keeps_only_part_of_its_rows(ml):
    spec = ml["ML_SPEC"]["datasets"]
    assert [k for k, v in spec.items() if "max_rows" in v] == []
    assert "cap_rows" not in ml


def test_the_monthly_retail_dataset_declares_its_own_label_floor(ml):
    spec = ml["ML_SPEC"]["datasets"]
    assert spec["retail_demand_monthly"]["min_labelled_rows"] == 10
    others = [k for k, v in spec.items() if "min_labelled_rows" in v]
    assert others == ["retail_demand_monthly"]


def test_spec_problems_reports_a_dataset_that_is_not_in_the_spec(ml):
    assert ml["spec_problems"]("_unknown", set()) == ["_unknown: not in the spec file"]


def test_a_label_derived_column_is_never_the_target_or_a_key(ml):
    for name, dataset in ml["ML_SPEC"]["datasets"].items():
        derived = set(dataset.get("label_derived", []))
        assert not derived & set(dataset.get("grain", [])), name
        assert dataset.get("target_name") not in derived, name


def test_the_manifest_row_carries_the_split_specification(ml):
    columns = ml["split_columns"]("price_daily")
    assert columns[0] == ml["SPLIT_VERSION"]
    assert columns[1] == "calendar"
    assert columns[2] == "calendar:energy_daily"
    assert columns[3:9] == (
        *ml["SPLIT_CALENDARS"]["energy_daily"]["train"],
        *ml["SPLIT_CALENDARS"]["energy_daily"]["validation"],
        *ml["SPLIT_CALENDARS"]["energy_daily"]["test"],
    )
    assert columns[9] == ml["EMBARGO_DAYS"]["energy_daily"]
    assert len(ml["split_columns"]("survival")) == 13


def test_zone_codes_in_the_spec_are_four_distinct_market_areas(ml):
    rows = ml["ML_SPEC"]["zone_code_map"]
    assert len({r[0] for r in rows}) == len({r[1] for r in rows}) == 4


def test_ecosystem_helpers_scope_a_shared_table(ml):
    assert ml["ddl_with_ecosystem"]("a string") == "a string, ecosystem string"
    assert ml["ddl_with_ecosystem"]("a string, ecosystem string") == (
        "a string, ecosystem string"
    )
    assert ml["ecosystem_predicate"]("energy", "dataset_id = 'x'") == (
        "ecosystem = 'energy' AND (dataset_id = 'x')"
    )


def test_columns_to_drop_uses_the_threshold_and_the_exemptions(ml):
    rates = {"a": 0.5, "b": 0.95, "c": 1.0, "d": 0.99, "e": 0.0}
    assert ml["columns_to_drop"](rates, exempt={"d"}) == ["b", "c"]


def test_static_imputation_scores_three_methods_on_masked_values(ml):
    rng = np.random.default_rng(0)
    n = 400
    cap = rng.uniform(500, 6000, n)
    df = pd.DataFrame(
        {
            "capacity": cap,
            "year": rng.integers(2005, 2024, n),
            "hub": 60 + cap / 60 + rng.normal(0, 2, n),
        }
    )
    scores = ml["static_impute_scores"](df, "hub", ["capacity", "year"], ["year"])
    assert set(scores) == {"group_median", "knn", "regression"}
    assert scores["regression"] < scores["group_median"]
    pred = ml["static_impute_predict"](
        df.iloc[:300],
        df.iloc[300:],
        "hub",
        ["capacity", "year"],
        "regression",
        ["year"],
    )
    assert len(pred) == 100


def test_a_source_split_with_train_rows_also_gives_a_validation_partition(ml):
    """Training and evaluation need train and validation rows; a source split gives
    only train and test, so every trained source-split dataset declares a share."""
    root = REPO_ROOT / "src" / "schemas" / "mappings"
    tasks = yaml.safe_load((root / "model_tasks.yml").read_text(encoding="utf-8"))
    trained = {t["dataset_id"] for t in tasks["tasks"].values()}
    for name in trained:
        split = ml["ML_SPEC"]["datasets"][name]["split"]
        if split["rule"] == "source_defined":
            assert split.get("validation_percent"), name
            assert split.get("group_cols"), name


def test_spec_problems_names_a_validation_group_column_the_frame_lacks(ml):
    datasets = ml["ML_SPEC"]["datasets"]
    name = "benchmark_maps"
    columns = {*datasets[name]["grain"], "split", "protein_id"}
    assert ml["spec_problems"](name, columns) == []
    split = {**datasets[name]["split"], "group_cols": ["missing_column"]}
    problems = _probe_problems(ml, name, columns, split=split)
    assert "_probe: split column missing_column is not in the frame" in problems


def test_the_new_calendars_close_each_partition_on_their_own_dates(ml):
    f = ml["partition_for_date_py"]
    assert f("2022-01-01", "clinvar_snapshot") == "train"
    assert f("2023-01-01", "clinvar_snapshot") == "validation"
    assert f("2026-10-26", "clinvar_snapshot") == "test"
    assert f("2021-12-31", "unit_year") == "embargo"
    assert f("2022-01-01", "unit_year") == "validation"
    assert f("2025-12-31", "unit_year") == "test"
    assert f("2026-01-01", "unit_year") == "excluded"
    assert f("2018-09-30", "cross_border") == "excluded"
    assert f("2018-10-01", "cross_border") == "train"
    assert f("2025-09-01", "cross_border") == "validation"
    assert f("2024-12-01", "buildout_month") == "embargo"
    assert f("2025-01-01", "buildout_month") == "validation"


def test_the_annual_clinvar_calendar_ends_the_test_before_the_short_snapshot(ml):
    f = ml["partition_for_date_py"]
    assert f("2023-01-01", "clinvar_snapshot_annual") == "train"
    assert f("2024-01-01", "clinvar_snapshot_annual") == "validation"
    assert f("2025-01-01", "clinvar_snapshot_annual") == "test"
    assert f("2026-01-01", "clinvar_snapshot_annual") == "test"
    assert f("2026-10-26", "clinvar_snapshot_annual") == "excluded"
    spec = ml["ML_SPEC"]["datasets"]["variant_reclassification"]
    assert spec["split"]["calendar"] == "clinvar_snapshot_annual"
    assert spec["fit"]["calendar_key"] == "clinvar_snapshot_annual"


def test_no_calendar_is_defined_in_both_calendar_blocks(ml):
    shared = set(ml["ML_SPEC"]["calendars"])
    assert not shared & set(ml["ML_SPEC"]["dataset_calendars"])


def test_a_dataset_calendar_changes_the_fingerprint_of_its_dataset_only(
    ml, monkeypatch
):
    fingerprint = ml["build_fingerprint"]
    owner = "variant_reclassification"
    others = ("price_daily", "next_item_rees46", "benchmark_maps", "citation_class")
    before = {name: fingerprint(name) for name in (owner, *others)}
    calendar = ml["_DATASET_CALENDARS"]["clinvar_snapshot_annual"]
    monkeypatch.setitem(calendar, "embargo_days", calendar["embargo_days"] + 1)
    assert fingerprint(owner) != before[owner]
    assert all(fingerprint(name) == before[name] for name in others)


def test_a_source_split_carves_its_validation_by_gene_or_protein_group(ml):
    datasets = ml["ML_SPEC"]["datasets"]
    expected = {
        "benchmark_causal_eqtl": ["split_group"],
        "benchmark_maps": ["protein_id"],
        "benchmark_pathogenic_coding": ["split_group"],
    }
    for name, columns in expected.items():
        assert datasets[name]["split"]["validation_group_cols"] == columns, name


def test_spec_problems_names_a_validation_group_column_by_its_name(ml):
    datasets = ml["ML_SPEC"]["datasets"]
    name = "benchmark_maps"
    problems = ml["spec_problems"](name, {*datasets[name]["grain"], "split"})
    assert f"{name}: split column protein_id is not in the frame" in problems


def test_reclassification_reads_the_label_derived_list_of_the_variant_label(ml):
    datasets = ml["ML_SPEC"]["datasets"]
    assert (
        datasets["variant_reclassification"]["label_derived"]
        == datasets["variant_pathogenicity"]["label_derived"]
    )


def test_the_second_wave_datasets_are_declared_in_the_families_of_their_tables(ml):
    spec = ml["ML_SPEC"]
    second_wave = {
        "variant_reclassification": "reclassification",
        "trial_termination": "trial",
        "faers_outcome": "faers",
        "depmap_essentiality": "dependency",
        "gtex_expression": "expression",
        "gene_disease_progression": "association",
        "clingen_validity": "association",
        "dms_effect": "assay",
        "mhc_binding": "assay",
        "allele_frequency": "frequency",
        "cancer_type": "tumor",
        "haploinsufficiency": "gene",
        "cross_border_spread": "cross_border",
        "price_volatility": "market_daily",
        "price_spike": "market_daily",
        "solar_storage_buildout": "buildout",
        "unit_decommissioning": "unit",
        "cart_abandonment": "session_purchase",
        "session_revenue": "session_purchase",
        "retail_demand_monthly": "demand_monthly",
    }
    for name, family in second_wave.items():
        assert spec["datasets"][name]["family"] == family, name
        assert spec["datasets"][name]["target_name"].startswith("target_"), name


# --- the label-proxy check of the ML inspect library -------------------------

ROWS = 6000


@pytest.fixture(scope="module")
def proxy_check():
    return load_ml_inspect()["label_proxy_columns"]


def _frame(**columns):
    return pd.DataFrame(columns)


def test_a_column_that_is_null_exactly_for_one_class_gives_the_label_away(proxy_check):
    rng = np.random.default_rng(0)
    y = rng.integers(0, 2, ROWS)
    frequency = np.where(y == 1, np.nan, rng.uniform(0.0, 1.0, ROWS))
    noise = rng.normal(size=ROWS)
    found = proxy_check(
        _frame(y=y, frequency=frequency, noise=noise), "y", ["frequency", "noise"]
    )
    assert ("frequency", "one column") in found
    assert "noise" not in {c for c, _how in found}


def test_two_columns_that_make_the_rule_are_found_by_the_tree(proxy_check):
    rng = np.random.default_rng(1)
    a = rng.uniform(0.0, 1.0, ROWS)
    b = rng.integers(0, 2, ROWS)
    y = ((a < 0.3) & (b == 1)).astype(int)
    noise = rng.normal(size=ROWS)
    frame = _frame(y=y, a=a, b=b, noise=noise)
    found = dict(proxy_check(frame, "y", ["a", "b", "noise"]))
    assert {"a", "b"} <= set(found)
    assert "noise" not in found


def test_columns_that_do_not_know_the_label_are_not_flagged(proxy_check):
    rng = np.random.default_rng(2)
    y = rng.integers(0, 2, ROWS)
    frame = _frame(y=y, x=rng.normal(size=ROWS), z=rng.integers(0, 5, ROWS))
    assert proxy_check(frame, "y", ["x", "z"]) == []


def test_a_strong_but_honest_column_is_not_flagged(proxy_check):
    rng = np.random.default_rng(3)
    x = rng.normal(size=ROWS)
    y = (x + rng.normal(scale=1.0, size=ROWS) > 0).astype(int)
    assert proxy_check(_frame(y=y, x=x), "y", ["x"]) == []


def test_a_unique_identifier_is_pure_by_size_and_is_not_flagged(proxy_check):
    rng = np.random.default_rng(4)
    y = rng.integers(0, 2, ROWS)
    frame = _frame(y=y, record_id=[f"id{i}" for i in range(ROWS)])
    assert proxy_check(frame, "y", ["record_id"]) == []


def test_a_label_that_is_not_binary_or_has_one_class_returns_nothing(proxy_check):
    rng = np.random.default_rng(5)
    x = rng.normal(size=ROWS)
    assert proxy_check(_frame(y=x, x=x), "y", ["x"]) == []
    assert proxy_check(_frame(y=np.zeros(ROWS, dtype=int), x=x), "y", ["x"]) == []


def test_a_boolean_label_and_a_text_column_work(proxy_check):
    rng = np.random.default_rng(6)
    y = rng.integers(0, 2, ROWS).astype(bool)
    origin = np.where(y, "germline", "somatic")
    found = proxy_check(_frame(y=y, origin=origin), "y", ["origin"])
    assert ("origin", "one column") in found


@pytest.fixture(scope="module")
def listed_check():
    return load_ml_inspect()["single_column_proxies"]


def test_a_column_that_halves_the_errors_is_listed_and_no_proxy(
    proxy_check, listed_check
):
    rng = np.random.default_rng(7)
    y = rng.integers(0, 2, ROWS)
    frame = _frame(
        y=y, score=y + rng.normal(scale=0.35, size=ROWS), noise=rng.normal(size=ROWS)
    )
    listed = listed_check(frame, "y", ["score", "noise"], 0.5)
    assert [c for c, _error in listed] == ["score"]
    assert proxy_check(frame, "y", ["score", "noise"]) == []


def test_a_null_pattern_that_follows_the_label_is_listed(listed_check):
    rng = np.random.default_rng(8)
    y = (rng.uniform(size=ROWS) < 0.11).astype(int)
    kept = (y == 1) & (rng.uniform(size=ROWS) > 0.23)
    # a few levels, so that every group holds the minimum number of rows
    average = np.where(kept, rng.integers(1, 5, ROWS).astype(float), np.nan)
    listed = listed_check(_frame(y=y, average=average), "y", ["average"], 0.5)
    assert [c for c, _error in listed] == ["average"]


@pytest.fixture(scope="module")
def tree_tools():
    inspect = load_ml_inspect()
    return inspect["label_kind"], inspect["tree_error_share"]


def test_the_label_kind_is_read_from_the_labelled_rows(tree_tools):
    kind, _share = tree_tools
    rng = np.random.default_rng(9)
    assert kind(_frame(y=[0, 1, None, 1]), "y") == "binary"
    assert kind(_frame(y=list("abca")), "y") == "multiclass"
    assert kind(_frame(y=rng.normal(size=ROWS)), "y") == "regression"
    # a decimal column arrives as text that is all numbers
    assert kind(_frame(y=[str(v) for v in rng.normal(size=ROWS)]), "y") == "regression"
    assert kind(_frame(y=[1, 1, None]), "y") is None


def test_a_tree_finds_a_multiclass_label_that_two_columns_give_away(tree_tools):
    _kind, share = tree_tools
    rng = np.random.default_rng(10)
    a, b = rng.uniform(size=ROWS), rng.integers(0, 2, ROWS)
    y = np.where(a < 0.33, "x", np.where(b == 1, "y", "z"))
    noise = rng.normal(size=ROWS)
    error, used = share(_frame(y=y, a=a, b=b, noise=noise), "y", ["a", "b", "noise"])
    assert error <= 0.02
    assert {"a", "b"} <= set(used) and "noise" not in used


def test_a_tree_finds_a_number_that_two_columns_give_away(tree_tools):
    _kind, share = tree_tools
    rng = np.random.default_rng(11)
    a, b = rng.uniform(size=ROWS), rng.normal(size=ROWS)
    y = np.where(a < 0.5, 10.0, 0.0) + np.where(b > 0, 5.0, 0.0)
    y = y + rng.normal(scale=0.01, size=ROWS)
    error, used = share(_frame(y=y, a=a, b=b), "y", ["a", "b"])
    assert error <= 0.02 and set(used) == {"a", "b"}


def test_columns_that_do_not_know_a_multiclass_or_number_label_keep_the_share_high(
    tree_tools,
):
    _kind, share = tree_tools
    rng = np.random.default_rng(12)
    noise = {f"c{i}": rng.normal(size=ROWS) for i in range(16)}
    classes = rng.integers(0, 3, ROWS)
    assert share(_frame(y=classes, **noise), "y", list(noise))[0] > 0.9
    assert share(_frame(y=rng.normal(size=ROWS), **noise), "y", list(noise))[0] > 0.9


def test_a_block_with_one_noisy_copy_of_the_label_has_a_low_share_and_nulls_are_left_out(
    tree_tools,
):
    _kind, share = tree_tools
    rng = np.random.default_rng(13)
    y = rng.integers(0, 2, ROWS).astype(float)
    block = {f"c{i}": rng.normal(size=ROWS) for i in range(15)}
    block["copy"] = y + rng.normal(scale=0.3, size=ROWS)
    y[: ROWS // 10] = np.nan
    error, used = share(_frame(y=y, **block), "y", list(block))
    assert error < 0.5 and used[0] == "copy"
    assert share(_frame(y=y), "y", [])[0] is None


# --- the Silver library -------------------------------------------------------


@pytest.fixture(scope="module")
def silver():
    return load_silver_common()


def test_repo_root_resolves_to_the_actual_repo(silver):
    root = silver["repo_root"]()
    assert Path(root) == REPO_ROOT


def test_strict_faults_name_repeated_keys_and_a_wrong_row_count(silver):
    faults = silver["strict_faults"]
    assert faults({"duplicate_keys": 0, "rows": 5}, 5) == []
    assert faults({"duplicate_keys": 0, "rows": 5}) == []
    assert len(faults({"duplicate_keys": 2, "rows": 4}, 5)) == 2


def test_quarantine_filter_names_the_table_and_its_rules(silver):
    assert silver["quarantine_filter"]("t", ("a", "b")) == (
        "bronze_table = 't' AND rule_id IN ('a', 'b')"
    )


def test_only_two_weather_families_have_a_stuck_reading_flag(silver):
    names = silver["weather_flag_names"]
    assert "stuck_reading" in names("temperature")
    assert "stuck_reading" in names("solar_radiation")
    assert "stuck_reading" not in names("precipitation")


def test_a_failed_check_stops_the_run(silver):
    results = silver["CHECK_RESULTS"]
    before = list(results)
    try:
        results[:] = [("a", "PASS", ""), ("b", "INFO", "")]
        silver["stop_on_failed_checks"]()
        results.append(("c", "FAIL", "2 rows"))
        with pytest.raises(RuntimeError, match=r"c \(2 rows\)"):
            silver["stop_on_failed_checks"]()
    finally:
        results[:] = before


def test_connected_labels_give_the_smallest_member_of_each_group(genomics):
    labels = genomics["connected_labels"]([("c", "b"), ("b", "a"), ("x", "y")])
    assert labels == {"a": "a", "b": "a", "c": "a", "x": "x", "y": "x"}


def test_the_reference_day_is_the_rules_value_or_the_run_day(genomics):
    day = genomics["as_of_text"]
    assert day({"as_of_date": ""}, "silver-20261222T101112") == "20261222"
    assert day({"as_of_date": "2026-11-30"}, "silver-20261222T101112") == "20261130"


def test_keep_newest_files_keeps_the_newest_and_the_protected(silver, tmp_path):
    for n in range(1, 7):
        (tmp_path / f"x_schema_v{n:03d}.md").write_text("a", encoding="utf-8")
    (tmp_path / "other_v001.md").write_text("a", encoding="utf-8")
    removed = silver["keep_newest_files"](
        str(tmp_path), "x_schema_v", 3, ("x_schema_v002.md",)
    )
    assert removed == ["x_schema_v001.md", "x_schema_v003.md"]
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        "other_v001.md",
        "x_schema_v002.md",
        "x_schema_v004.md",
        "x_schema_v005.md",
        "x_schema_v006.md",
    ]


def test_the_snapshot_a_test_reads_by_name_is_protected_from_the_clean_up():
    text = (REPO_ROOT / "databricks/schema_registry/01_snapshot_schema.py").read_text(
        encoding="utf-8"
    )
    assert f'PINNED_SNAPSHOTS = ("{_SNAPSHOT.name}",)' in text


def test_load_yaml_reads_a_real_file(silver):
    doc = silver["load_yaml"]("src/schemas/reference/source_ecosystem_map.yml")
    assert doc["version"] == 1
    assert "mappings" in doc


def test_load_contract_and_load_mapping_resolve_the_conventional_path(silver):
    contract = silver["load_contract"]("dwd")
    mapping = silver["load_mapping"]("dwd")
    assert isinstance(contract, dict) and contract
    assert isinstance(mapping, dict) and mapping


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("smard", "energy"),
        ("dwd", "energy"),
        ("mastr", "energy"),
        ("honda_iot", "energy"),
        ("rees46", "commerce"),
        ("ga4", "commerce"),
        ("clinvar", "genomics"),
        ("gencode", "genomics"),
    ],
)
def test_ecosystem_for_matches_the_governed_map(silver, source, expected):
    assert silver["ecosystem_for"](source) == expected


def test_ecosystem_for_strict_raises_on_an_unknown_source(silver):
    with pytest.raises(ValueError, match="source_ecosystem_map"):
        silver["ecosystem_for"]("a_source_that_does_not_exist", strict=True)


def test_ecosystem_for_strict_accepts_a_mapped_source(silver):
    assert silver["ecosystem_for"]("clinvar", strict=True) == "genomics"


def test_ecosystem_for_unknown_source_falls_back_to_the_documented_default(silver):
    # _DEFAULT_ECOSYSTEM in _common.py -- asserted by value, not by
    # re-reading the constant, so this catches an accidental default change.
    assert silver["ecosystem_for"]("a_source_that_does_not_exist") == "energy"


def test_contract_tables_accepts_the_multi_table_form(silver):
    contract = {
        "tables": [
            {"name": "a", "columns": [{"name": "x"}]},
            {"name": "b", "columns": [{"name": "y"}]},
            {"name": "c_no_columns"},
        ]
    }
    tables = silver["contract_tables"](contract)
    assert set(tables) == {"a", "b"}
    assert tables["a"]["columns"] == [{"name": "x"}]


def test_contract_tables_accepts_the_legacy_single_table_form(silver):
    contract = {
        "source": "dwd",
        "bronze_table": "bronze.dwd_hourly_air_temperature",
        "columns": [{"name": "mess_datum"}],
    }
    tables = silver["contract_tables"](contract)
    assert set(tables) == {"dwd_hourly_air_temperature"}


def test_contract_tables_returns_empty_for_neither_form(silver):
    assert silver["contract_tables"]({"unrelated": True}) == {}


def test_flatten_business_names_is_a_real_dwd_mapping(silver):
    mapping = silver["load_mapping"]("dwd")
    business_names = silver["flatten_business_names"](mapping, "dwd")
    assert isinstance(business_names, dict) and business_names
    assert all(isinstance(v, str) for v in business_names.values())


def test_coded_columns_returns_the_dwd_decode_maps(silver):
    mapping = silver["load_mapping"]("dwd")
    coded = silver["coded_columns"](mapping, "dwd")
    assert isinstance(coded, dict) and coded
    # WW is a real DWD coded column with no map (present-quantity code table
    # too large to enumerate) -- confirms the None-passthrough case, not just
    # the populated-map case
    assert "WW" in coded
    assert coded["WW"] is None


def test_coded_columns_mastr_uses_the_named_category_binding_shape(silver):
    mapping = silver["load_mapping"]("mastr")
    coded = silver["coded_columns"](mapping, "mastr")
    assert isinstance(coded, dict)


def test_untranslated_source_columns_flags_source_names_only(silver):
    # a MaStR `_nv` flag is decoded before this check, so one left over is flagged
    found = silver["untranslated_source_columns"](
        ["unit_id", "Strasse", "MastrNummer", "Fax_nv", "capacity_gross_kw"]
    )
    assert found == ["Strasse", "MastrNummer", "Fax_nv"]


def test_mastr_not_available_name_uses_the_english_field(silver):
    name = silver["mastr_not_available_name"]
    assert name("Hausnummer_nv", {"Hausnummer": "house_number"}) == (
        "house_number_not_available"
    )


def test_a_not_available_flag_is_no_mastr_date(silver):
    is_date = silver["_is_mastr_date"]
    assert not is_date("water_rights_expiry_date_not_available")
    assert is_date("water_rights_expiry_date")
    assert is_date("authorisation_deadline")


def test_biomethane_first_use_is_a_mastr_date(silver):
    assert silver["_is_mastr_date"]("biomethane_first_use")


class _Writer:
    def __init__(self, spark_stub):
        self.spark_stub = spark_stub

    def format(self, _name):
        return self

    def mode(self, _name):
        return self

    def saveAsTable(self, table):
        self.spark_stub.inserts.append((table, len(self.spark_stub.frame_rows)))


class _SparkStub:
    """Records one insert per `flush_logs` table; no Spark behaviour."""

    def __init__(self):
        self.inserts = []
        self.frame_rows = []

    def createDataFrame(self, rows, _ddl):
        self.frame_rows = list(rows)
        return type("Frame", (), {"write": _Writer(self)})()


def test_log_rows_wait_for_one_insert_per_log_table(silver, monkeypatch):
    stub = _SparkStub()
    monkeypatch.setitem(silver, "spark", stub)
    silver["_AUDIT_ROWS"].clear()
    silver["_WATERMARK_ROWS"].clear()
    started = silver["now_utc"]()
    for name in ("a", "b", "c"):
        silver["audit"]("comp", "src", name, 1.0, rid="run")
    silver["watermark"]("comp", "src", 5, "COMPLETE", "run", started)
    assert stub.inserts == []
    silver["flush_logs"]()
    tables = [table for table, _ in stub.inserts]
    assert tables == [silver["AUDIT_TABLE"], silver["WATERMARK_TABLE"]]
    assert silver["_AUDIT_ROWS"] == [] and silver["_WATERMARK_ROWS"] == []
    silver["flush_logs"]()
    assert len(stub.inserts) == 2


def test_audit_row_matches_the_log_table_columns(silver):
    silver["_AUDIT_ROWS"].clear()
    silver["audit"]("comp", "src", "rows_written", 7, status="PASS", rid="run")
    row = silver["_AUDIT_ROWS"].pop()
    assert len(row) == len(silver["_AUDIT_DDL"].split(","))
    assert (row[0], row[2], row[4], row[5], row[6], row[8]) == (
        "run",
        "src",
        "comp",
        "rows_written",
        7.0,
        "PASS",
    )


class _HistoryStub:
    def __init__(self, rows):
        self.rows = rows

    def sql(self, _statement):
        return self

    def select(self, *_columns):
        return self

    def collect(self):
        return self.rows


def test_delta_write_result_reads_rows_and_the_version_before(silver, monkeypatch):
    history = [
        {"version": 4, "operationMetrics": {"numOutputRows": "120"}},
        {"version": 3, "operationMetrics": {}},
    ]
    monkeypatch.setitem(silver, "spark", _HistoryStub(history))
    assert silver["delta_write_result"]("t") == (120, 3)


def test_delta_write_result_of_a_new_table_has_no_version_before(silver, monkeypatch):
    history = [{"version": 0, "operationMetrics": {"numOutputRows": "9"}}]
    monkeypatch.setitem(silver, "spark", _HistoryStub(history))
    assert silver["delta_write_result"]("t") == (9, None)


# --- the genomics Silver library ----------------------------------------------

_GOVERNANCE = {
    "source_system",
    "source_record_id",
    "ecosystem",
    "_silver_loaded_at",
    "_silver_run_id",
}
# Silver is flat: no array, struct or map type.
_SPARK_TYPES = re.compile(r"^(string|int|bigint|double|boolean|date|timestamp)$")


@pytest.fixture(scope="module")
def genomics():
    return load_genomics_common()


@pytest.fixture(scope="module")
def rules(genomics):
    return genomics["load_genomics_rules"]()


def test_the_two_schemas_hold_twelve_and_thirty_tables(genomics):
    reference = genomics["GENOMICS_REFERENCE_TABLES"]
    main = genomics["GENOMICS_MAIN_TABLES"]
    assert len(reference) == 12
    assert len(main) == 30
    assert reference.isdisjoint(main)


def test_the_batch_four_tables_are_declared_in_the_main_schema(genomics):
    for table in (
        "clinical_trial",
        "protein_residue_score",
        "gene_dependency",
        "regulatory_element_gene_link",
        "epitope",
        "epitope_mhc_assay",
        "gene_disease_score_year",
    ):
        assert table in genomics["GENOMICS_STRUCTURES"], table
        assert genomics["genomics_target_schema"](table) == "genomics_silver"


def test_clinvar_tables_carry_the_snapshot_run(genomics):
    for table in (
        "entity_claim",
        "variant_hgvs",
        "variant_condition",
        "variant_classification",
    ):
        columns = dict(genomics["GENOMICS_STRUCTURES"][table])
        assert columns["first_source_snapshot"] == "string", table
        assert columns["last_source_snapshot"] == "string", table
        assert "source_snapshot" not in columns, table


def test_cell_lines_carry_the_depmap_model_columns(genomics):
    columns = {name for name, _ in genomics["GENOMICS_STRUCTURES"]["cell_line"]}
    assert {"in_tahoe", "in_depmap", "oncotree_lineage", "cosmic_id"} <= columns


def test_tumor_samples_carry_the_cohort_of_their_site(genomics):
    columns = dict(genomics["GENOMICS_STRUCTURES"]["tumor_sample"])
    assert columns["cohort"] == "string"
    assert "tissue_source_site" in columns


def test_every_table_has_a_grain_and_no_stray_table_has_one(genomics):
    tables = genomics["GENOMICS_REFERENCE_TABLES"] | genomics["GENOMICS_MAIN_TABLES"]
    assert set(genomics["GENOMICS_TABLE_GRAIN"]) == tables


def test_target_schema_follows_the_table_sets(genomics):
    assert (
        genomics["genomics_target_schema"]("entity_master")
        == "genomics_silver_reference"
    )
    assert genomics["genomics_target_schema"]("variant") == "genomics_silver"
    with pytest.raises(KeyError):
        genomics["genomics_target_schema"]("not_a_genomics_table")


def test_declared_columns_are_lower_snake_case_with_known_types(genomics):
    tables = genomics["GENOMICS_REFERENCE_TABLES"] | genomics["GENOMICS_MAIN_TABLES"]
    for table, columns in genomics["GENOMICS_STRUCTURES"].items():
        assert table in tables, table
        names = [name for name, _ in columns]
        assert len(names) == len(set(names)), f"duplicate column in {table}"
        assert not _GOVERNANCE & set(names), f"{table} repeats a governance column"
        for name, spark_type in columns:
            assert re.fullmatch(r"[a-z][a-z0-9_]*", name), (table, name)
            assert _SPARK_TYPES.match(spark_type), (table, name, spark_type)


def test_a_window_reads_the_bases_around_a_variant(genomics):
    # the chunk starts at position 11 and the flank is 2: the sequence starts at 9
    out = genomics["window_features"]("TTACGTAAC", 11, 2, 11, "A", "G")
    assert out["sequence_window"] == "TTACG"
    assert out["reference_base"] == "A"
    assert out["reference_matches_genome"] is True
    assert out["is_transition"] is True


def test_a_window_flags_a_cpg_site_and_a_homopolymer(genomics):
    out = genomics["window_features"]("AACGAA", 3, 1, 4, "C", "T")
    assert out["is_cpg_site"] is True
    run = genomics["window_features"]("AAAAAAA", 4, 3, 4, "A", "T")
    assert run["homopolymer_length"] == 7
    assert run["is_transition"] is False


def test_a_window_beyond_the_chunk_is_none(genomics):
    assert genomics["window_features"]("ACG", 3, 5, 3, "A", "G") is None


def _substitutions(genomics, rules):
    claim = rules["claim_attributes"]
    acids = claim["amino_acids"]
    blosum = {(a, b): 0 for a in acids for b in acids}
    rows = genomics["substitution_rows"](acids, claim["grantham"], blosum)
    return {(r["from_amino_acid"], r["to_amino_acid"]): r for r in rows}


def test_the_substitution_table_has_every_ordered_pair(genomics, rules):
    rows = _substitutions(genomics, rules)
    assert len(rows) == 400
    assert rows[("L", "L")]["grantham_distance"] == 0


@pytest.mark.parametrize(
    ("pair", "distance"),
    [(("L", "I"), 5), (("C", "W"), 215), (("S", "R"), 110), (("A", "G"), 60)],
)
def test_grantham_distances_match_the_published_values(genomics, rules, pair, distance):
    rows = _substitutions(genomics, rules)
    assert abs(rows[pair]["grantham_distance"] - distance) <= 1
    reverse = rows[pair[::-1]]["grantham_distance"]
    assert reverse == pytest.approx(rows[pair]["grantham_distance"])


def test_the_claim_attribute_rules_are_declared(rules):
    claim = rules["claim_attributes"]
    for key in (
        "therapeutic_area_minimum_diseases",
        "drug_stage_order",
        "locus_block_bases",
        "sequence_window_flank",
        "allele_fraction_low_below",
        "tumor_mutational_burden_high_from",
    ):
        assert key in claim, key
    assert len(claim["amino_acids"]) == 20


def test_the_protein_master_carries_the_amino_acid_sequence(genomics):
    assert "amino_acid_sequence" in genomics["PROTEIN_FIELDS"]


def test_the_real_rules_file_is_sound(genomics, rules):
    assert genomics["validate_genomics_rules"](rules, genomics_bronze_sources()) == []


def _problems_of(genomics, rules, change):
    """validate_genomics_rules of a copy of the rules that `change` has altered."""
    broken = copy.deepcopy(rules)
    change(broken)
    return genomics["validate_genomics_rules"](broken, genomics_bronze_sources())


def test_a_missing_section_is_reported(genomics, rules):
    problems = _problems_of(genomics, rules, lambda r: r.pop("precedence"))
    assert problems == ["missing section 'precedence'"]


def test_an_unknown_source_in_a_precedence_list_is_reported(genomics, rules):
    problems = _problems_of(
        genomics,
        rules,
        lambda r: r["precedence"]["gene"]["symbol"].append("nosuchsource.table.column"),
    )
    assert any("nosuchsource.table.column" in p for p in problems)


def test_review_stars_outside_the_scale_are_reported(genomics, rules):
    problems = _problems_of(
        genomics,
        rules,
        lambda r: r["clinvar_review_stars"].update({"practice guideline": 9}),
    )
    assert any("practice guideline" in p for p in problems)


def test_a_repeated_crosswalk_method_is_reported(genomics, rules):
    problems = _problems_of(
        genomics, rules, lambda r: r["crosswalk_method_precedence"].append("exact_id")
    )
    assert any("crosswalk_method_precedence" in p for p in problems)


def test_a_rising_feature_band_is_reported(genomics, rules):
    problems = _problems_of(
        genomics, rules, lambda r: r["clinical_features"]["mutation_burden"].reverse()
    )
    assert any("clinical_features.mutation_burden" in p for p in problems)


def test_unordered_band_limits_are_reported(genomics, rules):
    bands = [{"label": "a", "below": 0.05}, {"label": "b", "below": 0.01}]
    problems = _problems_of(
        genomics, rules, lambda r: r.update({"frequency_bands": bands})
    )
    assert any("frequency_bands" in problem for problem in problems)


def test_a_rising_from_list_is_reported(genomics, rules):
    tiers = [{"from": 1, "label": "Low Quality"}, {"from": 3, "label": "High Quality"}]
    problems = _problems_of(
        genomics, rules, lambda r: r.update({"review_quality_tiers": tiers})
    )
    assert any("review_quality_tiers" in problem for problem in problems)


def test_an_unknown_flag_in_the_gene_category_rules_is_reported(genomics, rules):
    problems = _problems_of(
        genomics,
        rules,
        lambda r: r["primary_gene_category"][0]["any"].append(
            {"flag": "has_no_such_flag"}
        ),
    )
    assert any("has_no_such_flag" in problem for problem in problems)


def test_the_crosswalk_precedence_starts_with_the_exact_id(rules):
    assert rules["crosswalk_method_precedence"][0] == "exact_id"


def test_the_clinvar_snapshot_rule_names_a_snapshot(rules):
    assert rules["clinvar_current_snapshot"] == "current"
    assert "current" in rules["clinvar_snapshot_dates"]


def test_every_dbvar_study_has_an_assembly(rules):
    assert set(rules["dbvar_assembly_by_study"].values()) == {"GRCh38"}


def test_orthologue_species_name_every_depth_level(rules):
    depth = rules["orthologue_depth"]
    named = {entry["level"] for entry in depth["species"].values()}
    assert named == set(depth["levels"])
    assert len(depth["consensus_classes"]) == 8


def test_plddt_bands_follow_alphafold(rules):
    bands = rules["plddt_bands"]
    assert [b["from"] for b in bands["bands"]] == [90, 70, 50]
    assert bands["band_default"] == "very_low"


def test_the_dose_record_number_is_declared(genomics):
    columns = dict(genomics["GENOMICS_STRUCTURES"]["faers_case_drug"])
    assert columns["dose_record_number"] == "int"


def test_conflicting_classifications_get_one_star(rules):
    stars = rules["clinvar_review_stars"]
    assert stars["criteria provided, conflicting classifications"] == 1
    assert stars["criteria provided, multiple submitters, no conflicts"] == 2


def test_precedence_rank_is_the_one_based_place_in_the_list(genomics, rules):
    rank = genomics["precedence_rank"]
    assert rank(rules, "gene", "symbol", "ncbi_gene.gene_info", "Symbol") == 2
    assert rank(rules, "gene", "hgnc_id", "gencode.annotation", "attributes") == 3
    assert rank(rules, "gene", "symbol", "ncbi_gene.gene_info", "dbXrefs") is None
    assert rank(rules, "no_such_entity", "symbol", "x.y", "z") is None
    assert rank(rules, "coordinate", "symbol", "x.y", "z") is None


def test_the_gene_coordinate_order_lists_gencode_first(rules):
    assert rules["precedence"]["coordinate"][0] == "gencode.annotation"
    assert "tcga.mc3_somatic_mutations" not in rules["precedence"]["coordinate"]


def test_tcga_is_not_a_source_of_the_variant_coordinate(rules):
    order = rules["precedence"]["variant"]["coordinate"]
    assert not any(entry.startswith("tcga.") for entry in order)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("chr1", "1"),
        ("chrX", "X"),
        ("chrx", "X"),
        ("M", "MT"),
        ("chrM", "MT"),
        ("MT", "MT"),
        ("22", "22"),
        ("KI270706.1", "KI270706.1"),
        ("chrUn_GL000220v1", "Un_GL000220v1"),
        (" 7 ", "7"),
        ("", None),
        (None, None),
    ],
)
def test_normalise_chromosome(genomics, value, expected):
    assert genomics["normalise_chromosome"](value) == expected


def test_variant_key_joins_the_five_parts(genomics):
    assert genomics["variant_key"]("GRCh38", "chr1", "976215", "a", "g") == (
        "GRCh38:1:976215:A:G"
    )
    assert genomics["variant_key"]("GRCh38", "chrM", 5, "A", "G") == "GRCh38:MT:5:A:G"


@pytest.mark.parametrize(
    "args",
    [
        ("GRCh38", "1", None, "A", "G"),
        ("GRCh38", "1", "12x", "A", "G"),
        ("GRCh38", "1", "100", "", "G"),
        ("GRCh38", None, "100", "A", "G"),
        (None, "1", "100", "A", "G"),
    ],
)
def test_variant_key_is_none_when_a_part_is_missing(genomics, args):
    assert genomics["variant_key"](*args) is None


def test_bed_start_becomes_one_based(genomics):
    assert genomics["bed_to_closed"](0, 10) == (1, 10)


@pytest.mark.parametrize(
    ("accession", "expected"),
    [
        ("ENSG00000135596.20", ("ENSG00000135596", "20")),
        ("NC_000019.10", ("NC_000019", "10")),
        ("ENSG00000135596", ("ENSG00000135596", None)),
        (None, (None, None)),
        ("", (None, None)),
    ],
)
def test_strip_version(genomics, accession, expected):
    assert genomics["strip_version"](accession) == expected


def test_split_values_can_keep_the_empty_positions(genomics):
    text = "a|b||d|"
    assert genomics["split_values"](text) == ["a", "b", "d"]
    assert genomics["split_values"](text, keep_empty=True) == ["a", "b", "", "d", ""]
    assert genomics["split_values"](None) == []


def test_gtf_attributes_keep_a_repeated_key_in_order(genomics):
    text = (
        'gene_id "ENSG00000135596.20"; transcript_id "ENST00000856847.2"; '
        'gene_type "protein_coding"; gene_name "MICAL1"; level 2; '
        'protein_id "ENSP00000526906.1"; hgnc_id "HGNC:20619"; tag "basic"; '
        'tag "TAGENE"; havana_gene "OTTHUMG00000015350.9";'
    )
    found = genomics["parse_gtf_attributes"](text)
    assert found["gene_id"] == ["ENSG00000135596.20"]
    assert found["hgnc_id"] == ["HGNC:20619"]
    assert found["level"] == ["2"]
    assert found["tag"] == ["basic", "TAGENE"]
    assert genomics["parse_gtf_attributes"](None) == {}


def test_gtf_attributes_of_a_refseq_row(genomics):
    text = 'gene_id "TRNP"; transcript_id "rna-TRNP";  gene_name "TRNP";'
    assert genomics["parse_gtf_attributes"](text) == {
        "gene_id": ["TRNP"],
        "transcript_id": ["rna-TRNP"],
        "gene_name": ["TRNP"],
    }


def test_assembly_label_uses_the_rules(genomics, rules):
    label = genomics["assembly_label"]
    assert label("Reference GRCh38.p14 Primary Assembly", rules) == "GRCh38"
    assert label("Alternate T2T-CHM13v2.0", rules) == "T2T-CHM13v2.0"
    assert label("GRCh38.p14 PATCHES", rules) is None
    assert label(None, rules) is None


def test_clinvar_conditions_keep_the_empty_group_and_pair_by_position(genomics):
    rows = genomics["parse_clinvar_conditions"](
        "MONDO:MONDO:0013342,MedGen:C3150901,OMIM:613647,Orphanet:306511"
        "||MedGen:C3661900",
        "Hereditary spastic paraplegia 48|Macular dystrophy with or without "
        "extraocular features|not provided",
        "RCV000000012|RCV005255549|RCV004998069",
    )
    assert [r["position"] for r in rows] == [1, 2, 3]
    assert rows[0]["ids"] == [
        "MONDO:MONDO:0013342",
        "MedGen:C3150901",
        "OMIM:613647",
        "Orphanet:306511",
    ]
    assert rows[1]["ids"] == []
    assert rows[1]["name"] == "Macular dystrophy with or without extraocular features"
    assert rows[2]["accession"] == "RCV004998069"
    assert {r["pairing_status"] for r in rows} == {"paired"}


def test_clinvar_conditions_with_a_trailing_empty_group(genomics):
    rows = genomics["parse_clinvar_conditions"](
        "MedGen:C1|MedGen:C2|MedGen:C3|",
        "a|b|c|FOXRED1-related disorder",
        "RCV1|RCV2|RCV3|RCV4",
    )
    assert len(rows) == 4
    assert rows[3]["ids"] == []
    assert rows[3]["name"] == "FOXRED1-related disorder"


def test_clinvar_conditions_with_unequal_lists_are_marked(genomics):
    rows = genomics["parse_clinvar_conditions"]("MedGen:C1|MedGen:C2", "a", "RCV1|RCV2")
    assert len(rows) == 2
    assert {r["pairing_status"] for r in rows} == {"count_mismatch"}
    assert rows[1]["name"] is None


def test_hgvs_name_delins(genomics):
    out = genomics["parse_hgvs_name"](
        "NM_014855.3(AP5Z1):c.80_83delinsTGCTGTAAACTGTAACTGTAAA "
        "(p.Arg27_Ile28delinsLeuLeuTer)"
    )
    assert out["parse_status"] == "ok"
    assert (out["transcript_accession"], out["transcript_version"]) == (
        "NM_014855",
        3,
    )
    assert out["gene_symbol"] == "AP5Z1"
    assert (out["c_start"], out["c_end"], out["c_edit_type"]) == (80, 83, "delins")
    assert out["c_inserted"] == "TGCTGTAAACTGTAACTGTAAA"
    assert (out["p_reference"], out["p_position"]) == ("R", 27)
    assert (out["p_end_reference"], out["p_end_position"]) == ("I", 28)
    assert (out["p_edit_type"], out["p_inserted"]) == ("delins", "LeuLeuTer")


def test_hgvs_name_frameshift_and_deletion(genomics):
    out = genomics["parse_hgvs_name"]("NM_014855.3(AP5Z1):c.1413_1426del (p.Leu473fs)")
    assert out["c_edit_type"] == "deletion"
    assert (out["p_edit_type"], out["p_position"], out["p_alternate"]) == (
        "frameshift",
        473,
        None,
    )


def test_hgvs_name_missense_and_nonsense(genomics):
    missense = genomics["parse_hgvs_name"](
        "NM_014630.3(ZNF592):c.3136G>A (p.Gly1046Arg)"
    )
    assert missense["c_edit_type"] == "substitution"
    assert (missense["c_reference"], missense["c_alternate"]) == ("G", "A")
    assert (missense["p_edit_type"], missense["p_alternate"]) == ("missense", "R")
    nonsense = genomics["parse_hgvs_name"](
        "NM_017547.4(FOXRED1):c.694C>T (p.Gln232Ter)"
    )
    assert (nonsense["p_edit_type"], nonsense["p_alternate"]) == ("nonsense", "*")


def test_hgvs_name_without_a_protein_part_is_ok(genomics):
    out = genomics["parse_hgvs_name"]("NM_000546.6(TP53):c.-30+1G>A")
    assert out["parse_status"] == "ok"
    assert out["p_notation"] is None
    assert out["c_start"] == -30
    assert out["c_start_offset"] == 1
    assert out["c_region"] == "intronic"


def test_hgvs_name_with_an_unreadable_protein_part_is_partial(genomics):
    out = genomics["parse_hgvs_name"]("NM_000001.1(GENE1):c.5A>G (p.?)")
    assert out["parse_status"] == "partial"
    assert out["c_edit_type"] == "substitution"


def test_hgvs_name_of_a_copy_number_variant_is_unparsed(genomics):
    out = genomics["parse_hgvs_name"]("GRCh38/hg38 1p36.33(chr1:1-100)x3")
    assert out["parse_status"] == "unparsed"
    assert out["c_notation"] is None


@pytest.mark.parametrize(
    ("name", "edit"),
    [
        ("NM_000145.4(FSHR):c.1A>G (p.Met1Val)", "missense"),  # a symbol with fs
        ("NM_000207.3(INS):c.188G>A (p.Gly63Asp)", "missense"),  # a symbol with ins
    ],
)
def test_a_gene_symbol_that_looks_like_an_edit_does_not_change_the_edit(
    genomics, name, edit
):
    assert genomics["parse_hgvs_name"](name)["p_edit_type"] == edit


@pytest.mark.parametrize(
    ("text", "region", "start", "offset"),
    [
        ("c.-71C>A", "five_prime_utr", -71, None),
        ("c.*45G>A", "three_prime_utr", 45, None),
        ("c.123+5G>A", "intronic", 123, 5),
        ("c.123-2A>G", "intronic", 123, -2),
        ("c.100C>T", "coding", 100, None),
    ],
)
def test_hgvs_coding_regions(genomics, text, region, start, offset):
    out = genomics["parse_hgvs_coding"](text)
    assert (out["c_region"], out["c_start"], out["c_start_offset"]) == (
        region,
        start,
        offset,
    )


def test_hgvs_coding_of_a_dot_or_empty_text_is_all_none(genomics):
    assert set(genomics["parse_hgvs_coding"](".").values()) == {None}
    assert set(genomics["parse_hgvs_coding"](None).values()) == {None}


@pytest.mark.parametrize(
    ("text", "edit", "reference", "position", "alternate"),
    [
        ("p.R835W", "missense", "R", 835, "W"),
        ("p.R100*", "nonsense", "R", 100, "*"),
        ("p.Leu10=", "synonymous", "L", 10, "L"),
        ("p.Met1?", "unknown", "M", 1, None),
        ("p.Lys2del", "deletion", "K", 2, None),
        ("p.Lys2_Gly4dup", "duplication", "K", 2, None),
        ("p.Arg123Profs*45", "frameshift", "R", 123, "P"),
        ("p.Ter100Glnext*?", "extension", "*", 100, None),
        ("p.(Arg27Gly)", "missense", "R", 27, "G"),
    ],
)
def test_hgvs_protein_edit_types(genomics, text, edit, reference, position, alternate):
    out = genomics["parse_hgvs_protein"](text)
    assert (
        out["p_edit_type"],
        out["p_reference"],
        out["p_position"],
        out["p_alternate"],
    ) == (edit, reference, position, alternate)


def test_hgvs_protein_that_is_not_notation_is_all_none(genomics):
    assert set(genomics["parse_hgvs_protein"](".").values()) == {None}


def test_one_letter_amino_acid(genomics):
    code = genomics["one_letter_amino_acid"]
    assert (code("Arg"), code("Ter"), code("R"), code("*")) == ("R", "*", "R", "*")
    assert code(None) is None
    assert code("Xyz") is None


def test_tcga_barcode(genomics):
    out = genomics["parse_tcga_barcode"]("TCGA-NH-A5IV-01A-42D-A36X-10")
    assert out["parse_status"] == "ok"
    assert out["participant_barcode"] == "TCGA-NH-A5IV"
    assert out["sample_barcode"] == "TCGA-NH-A5IV-01A"
    assert (out["sample_type_code"], out["vial"]) == ("01", "A")
    assert (out["portion"], out["analyte"]) == ("42", "D")
    assert (out["plate"], out["center"]) == ("A36X", "10")


def test_a_short_tcga_barcode_is_partial_and_a_foreign_one_is_unparsed(genomics):
    short = genomics["parse_tcga_barcode"]("TCGA-NH-A5IV-01A")
    assert short["parse_status"] == "partial"
    assert short["portion"] is None
    assert genomics["parse_tcga_barcode"]("XYZ-1-2-3")["parse_status"] == "unparsed"
    assert genomics["parse_tcga_barcode"](None)["parse_status"] == "unparsed"


def test_bronze_table_name(genomics):
    assert genomics["bronze_table_name"]("ncbi_gene.gene_info") == "ncbi_gene_gene_info"


def test_xref_pairs_keep_later_colons_in_the_value(genomics):
    pairs = genomics["parse_xref_pairs"](
        "MIM:138670|HGNC:HGNC:5|Ensembl:ENSG00000121410|AllianceGenome:HGNC:5"
    )
    assert pairs == [
        ("MIM", "138670"),
        ("HGNC", "HGNC:5"),
        ("Ensembl", "ENSG00000121410"),
        ("AllianceGenome", "HGNC:5"),
    ]


def test_xref_pairs_of_a_comma_list_and_of_bad_input(genomics):
    pairs = genomics["parse_xref_pairs"](
        "Comparative Toxicogenomics Database:1, NCBI Gene:1, no colon, :x, y:",
        ",",
    )
    assert pairs == [("Comparative Toxicogenomics Database", "1"), ("NCBI Gene", "1")]
    assert genomics["parse_xref_pairs"](None) == []


@pytest.mark.parametrize(
    ("label", "expected"),
    [
        ("NCBI Gene", "ncbi_gene"),
        ("MIM", "omim"),
        ("OMIM", "omim"),
        ("RefSeq RNA", "refseq_rna"),
        ("UniProtKB", "uniprot"),
        ("Alliance-Genome", "alliance_genome"),
        ("", None),
        (None, None),
    ],
)
def test_normalise_id_type_uses_the_rule_aliases(genomics, rules, label, expected):
    assert genomics["normalise_id_type"](label, rules["id_type_aliases"]) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("5", "HGNC:5"),
        ("HGNC:5", "HGNC:5"),
        ("HGNC:HGNC:5", "HGNC:5"),
        (" HGNC:20619 ", "HGNC:20619"),
        ("not an id", "not an id"),
        (None, None),
    ],
)
def test_normalise_hgnc(genomics, value, expected):
    assert genomics["normalise_hgnc"](value) == expected


def test_a_json_empty_list_is_a_placeholder(rules):
    assert "[]" in rules["placeholders"]["general"]


def test_the_entity_master_declares_each_field_of_all_five_types(genomics):
    columns = {name for name, _ in genomics["GENOMICS_STRUCTURES"]["entity_master"]}
    for fields in genomics["MASTER_FIELDS"].values():
        for field in fields:
            assert {field, f"{field}_source", f"{field}_method"} <= columns
    assert set(genomics["MASTER_FIELDS"]) == {
        "gene",
        "transcript",
        "protein",
        "disease",
        "drug",
    }
    assert {
        "entity_type",
        "entity_key",
        "key_source",
        "grch38_contig",
        "cytoband_arm",
    } <= columns


def test_the_flat_relation_table_names_its_kinds_and_publications(genomics):
    columns = {name for name, _ in genomics["GENOMICS_STRUCTURES"]["entity_relation"]}
    assert {"relation_kind", "relation_subkind", "pubmed_id"} <= columns
    assert {f"channel_{c}_score" for c in genomics["STRING_CHANNELS"]} <= columns
    assert {"subject_id", "member_id", "member_key", "variation_interpreted"} <= columns


def test_every_variant_source_has_a_flag_column(genomics):
    columns = {name for name, _ in genomics["GENOMICS_STRUCTURES"]["variant"]}
    assert set(genomics["VARIANT_SOURCE_FLAGS"].values()) <= columns


def test_every_gene_field_has_a_precedence_list_or_is_unranked(genomics, rules):
    ranked = set(rules["precedence"]["gene"])
    unranked = {"chromosome", "map_location"}
    assert set(genomics["GENE_FIELDS"]) == ranked | unranked


def test_all_genomics_tables_have_a_declared_structure(genomics):
    declared = set(genomics["GENOMICS_STRUCTURES"])
    tables = genomics["GENOMICS_REFERENCE_TABLES"] | genomics["GENOMICS_MAIN_TABLES"]
    assert declared == tables


def test_the_variant_master_declares_each_field_with_source_and_method(genomics):
    columns = {name for name, _ in genomics["GENOMICS_STRUCTURES"]["variant"]}
    for field in genomics["VARIANT_FIELDS"]:
        assert {field, f"{field}_source", f"{field}_method"} <= columns
    assert {"variant_key", "key_source", "assembly", "position"} <= columns


def test_every_ranked_variant_field_is_a_declared_variant_field(genomics, rules):
    ranked = set(rules["precedence"]["variant"]) - {"coordinate"}
    assert ranked <= set(genomics["VARIANT_FIELDS"])


def test_the_frequency_bands_rise_and_end_in_common(rules):
    limits = [band["below"] for band in rules["frequency_bands"]]
    assert limits == sorted(limits)
    assert [band["label"] for band in rules["frequency_bands"]] == [
        "ultra_rare",
        "rare",
        "low_frequency",
    ]
    assert rules["frequency_band_default"] == "common"


def test_clinvar_writes_minus_one_for_no_dbsnp_id_and_no_gene(rules):
    by_column = rules["placeholders"]["by_column"]
    assert by_column["clinvar.variant_summary.RS_dbSNP"] == ["-1"]
    assert by_column["clinvar.variant_summary.GeneID"] == ["-1"]


@pytest.mark.parametrize(
    "column",
    [
        "dbvar.variants.QUAL",
        "dbvar.variants.SVLEN",
        "thousand_genomes.variants.QUAL",
        "gencode.annotation.score",
        "refseq.annotation.score",
    ],
)
def test_the_vcf_and_gff_missing_value_is_a_placeholder(rules, column):
    assert rules["placeholders"]["by_column"][column] == ["."]


def test_the_gene_ages_none_text_is_a_placeholder(rules):
    by_column = rules["placeholders"]["by_column"]
    assert by_column["gene_ages.consensus.NodeError"] == ["None"]


def test_proteingym_clinical_labels_map_to_one_and_zero(rules):
    labels = rules["proteingym_clinical_label_numbers"]
    assert labels == {"Pathogenic": 1, "Benign": 0}


@pytest.mark.parametrize(
    ("text", "is_number"),
    [
        ("12", True),
        ("-1.5", True),
        (".5", True),
        ("5.", True),
        ("1e-05", True),
        ("1,013.39", False),
        (".", False),
        ("NaN", False),
    ],
)
def test_the_number_text_pattern(genomics, text, is_number):
    assert bool(re.fullmatch(genomics["NUMBER_TEXT"], text)) is is_number


def test_alphamissense_genome_names_map_to_assembly_labels(rules):
    assert rules["ucsc_assembly_names"] == {"hg38": "GRCh38", "hg19": "GRCh37"}


def test_the_frequency_bands_keep_the_old_cutoffs(rules):
    assert [(band["label"], band["below"]) for band in rules["frequency_bands"]] == [
        ("ultra_rare", 0.001),
        ("rare", 0.01),
        ("low_frequency", 0.05),
    ]


def test_the_conservation_cutoffs_are_the_old_ones(rules):
    assert rules["conservation"] == {
        "phylop_conserved_above": 2.7,
        "gerp_constrained_above": 4.0,
        "cadd_deleterious_above": 20.0,
        "allele_frequency_common_above": 0.01,
        "allele_frequency_rare_below": 0.001,
    }


def test_the_old_gene_importance_weights_are_in_the_rules(rules):
    importance = rules["gene_importance"]
    assert [(e["from"], e["points"]) for e in importance["disease_count_points"]] == [
        (50, 10),
        (20, 8),
        (10, 5),
        (5, 3),
        (1, 2),
    ]
    assert importance["function_keyword_points"] == 2
    assert importance["cancer_points"] == 3
    assert [e["label"] for e in rules["gene_annotation_quality"]] == [
        "Excellent",
        "Good",
        "Moderate",
    ]


def test_relations_carry_the_source_detail_columns(genomics):
    columns = {name for name, _ in genomics["GENOMICS_STRUCTURES"]["entity_relation"]}
    assert {
        "standard_operating_procedure",
        "novelty_score",
        "clinpgx_level",
        "phenotype_name",
        "official_symbol_a",
        "refseq_accessions_b",
    } <= columns


def test_ontology_relations_carry_the_medgen_ids(genomics):
    columns = {name for name, _ in genomics["GENOMICS_STRUCTURES"]["ontology_relation"]}
    assert {"relation_id", "parent_atom_id", "child_atom_id"} <= columns


# --- the registry rows that the generator builds from the Silver structures ----

_SHORTHAND = {"ags", "eeg", "kwk", "chp", "tso", "pv", "sme", "nuts2", "ts", "alt"}
_SHORTHAND |= {"src", "ord", "elec", "hg"}


@pytest.fixture(scope="module")
def registry_rows():
    return build_rows()


def test_every_semantic_structure_is_classified_column_for_column(
    registry_rows,
) -> None:
    """SEMANTIC_STRUCTURES is the declared inventory; the registry must carry
    exactly its columns, in the schema allocated to each structure."""
    ns = _semantic_namespace()
    for table, columns in ns["SEMANTIC_STRUCTURES"].items():
        mine = [r for r in registry_rows if r["table_name"] == table]
        assert {r["column_name"] for r in mine} == {c for c, _ in columns}, table
        expected = ns["semantic_target_schema"](table)
        assert {r["target_schema"] for r in mine} == {expected}, table


@pytest.mark.parametrize("layer", ["semantic", "genomics"])
def test_no_declared_column_is_an_array_struct_or_map(layer, genomics) -> None:
    """Silver is flat: a closed list of values is columns, a many-side is rows."""
    structures = (
        _semantic_namespace()["SEMANTIC_STRUCTURES"]
        if layer == "semantic"
        else genomics["GENOMICS_STRUCTURES"]
    )
    nested = {
        f"{table}.{column}": kind
        for table, columns in structures.items()
        for column, kind in columns
        if kind.startswith(("array", "struct", "map"))
    }
    assert not nested, nested


def test_the_semantic_tables_number_54() -> None:
    ns = _semantic_namespace()
    tables = set(ns["SEMANTIC_STRUCTURES"]) | set(ns["SEMANTIC_MEMBER_STRUCTURES"])
    assert len(tables) == 54
    schemas = [ns["semantic_target_schema"](t) for t in tables]
    assert schemas.count("literature_silver") == 2
    assert schemas.count("logistics_silver") == 13


def test_no_semantic_structure_is_wider_than_140_columns_or_repeats_one() -> None:
    for table, columns in _semantic_namespace()["SEMANTIC_STRUCTURES"].items():
        names = [name for name, _ in columns]
        assert len(names) == len(set(names)), table
        if table in ("rail_incident", "logistics_place", "freight_statistic"):
            assert len(names) <= 140, table


def test_every_waybill_label_has_its_code_column_and_code_list() -> None:
    ns = _semantic_namespace()
    lists = yaml.safe_load(
        (_SCHEMAS / "reference" / "rail_waybill_codes.yml").read_text(encoding="utf-8")
    )
    codes = {column for column, _ in ns["WAYBILL_COLUMNS"].values()}
    for label, (code, code_list) in ns["WAYBILL_LABELS"].items():
        assert code in codes, label
        assert lists[code_list], label
    for name, entries in lists.items():
        assert all(isinstance(k, str) and v for k, v in entries.items()), name
    assert all(len(code) == 5 for code in lists["commodity"])
    assert {code[:2] for code in lists["commodity"]} <= set(lists["commodity_group"])


def test_the_literature_themes_are_the_phrases_of_the_search() -> None:
    config = yaml.safe_load(
        (REPO_ROOT / "scripts" / "download" / "sources.yml").read_text(encoding="utf-8")
    )
    search = config["vars"]["openalex_search"].lower()
    themes = _semantic_namespace()["LITERATURE_SEARCH_THEMES"]
    assert len(themes) == 15
    for theme, groups in themes.items():
        assert all(term in search for terms in groups for term in terms), theme


def test_every_silver_notebook_stores_its_held_log_rows() -> None:
    """A notebook that holds the log rows appends them before it can stop the run,
    and drops the temporary tables that it writes."""
    for nb in silver_notebooks(_SILVER):
        text = nb.read_text(encoding="utf-8")
        if "start_log_batch()" not in text:
            continue
        end = text.rindex("stop_log_batch()")
        assert text.index("start_log_batch()") < end, nb.name
        if "stop_on_failed_checks()" in text:
            assert end < text.rindex("stop_on_failed_checks()"), nb.name
        if "store_temporary(" in text or "store_clinvar_frame(" in text:
            assert "drop_temporary_tables()" in text, nb.name


def test_a_failed_table_write_stores_the_held_log_rows(silver, monkeypatch) -> None:
    class _Writer:
        def saveAsTable(self, table):
            raise RuntimeError("write failed")

    flushed = []
    monkeypatch.setitem(silver, "flush_log_batch", lambda: flushed.append(True))
    with pytest.raises(RuntimeError, match="write failed"):
        silver["save_table"](_Writer(), "a.b.c")
    assert flushed == [True]


def test_no_silver_notebook_writes_a_quarantine_without_its_table() -> None:
    """`write_quarantine` replaces the rows of one table: the name is required."""
    calls = 0
    for nb in silver_notebooks(_SILVER):
        for node in ast.walk(ast.parse(nb.read_text(encoding="utf-8"))):
            if (
                isinstance(node, ast.Call)
                and getattr(node.func, "id", "") == "write_quarantine"
            ):
                calls += 1
                assert len(node.args) >= 3, f"{nb.name}:{node.lineno}"
    assert calls > 10


def test_the_newest_smard_staging_wins() -> None:
    """A later staging repeats weeks with changed values."""
    text = (_SILVER / "energy" / "03_energy_observation.py").read_text(encoding="utf-8")
    pattern = re.search(r'_staged_at = F\.regexp_extract\([^,]+, r"([^"]+)"', text)
    found = re.search(pattern[1], "x/smard_chunk_00001_202612011530.parquet")
    assert found[1] == "202612011530"
    assert 'filter(F.col("_staged_at") == F.col("_newest"))' in text


def test_every_member_structure_carries_its_members_and_discriminators(
    registry_rows,
) -> None:
    ns = _semantic_namespace()
    by_table: dict[str, set[str]] = {}
    for r in registry_rows:
        by_table.setdefault(r["table_name"], set()).add(r["column_name"])
    for table, (members, discriminators) in ns["SEMANTIC_MEMBER_STRUCTURES"].items():
        member_cols = set().union(*(by_table[m] for m in members)) - {"ecosystem"}
        assert by_table[table] == member_cols | {*discriminators, "source_dataset"}


def test_generator_build_rows_covers_every_written_table(registry_rows) -> None:
    """The live mechanism 00_silver_setup.py actually runs. This is what makes
    a newly added Silver notebook self-registering: no seed file exists."""
    produced = {r["table_name"] for r in registry_rows}
    missing: dict[str, set[str]] = {}
    for nb in silver_notebooks(_SILVER):
        targets = write_silver_targets(ast.parse(nb.read_text(encoding="utf-8")))
        gap = targets - produced
        if gap:
            missing[nb.name] = gap
    assert not missing, f"Silver tables build_rows() does not produce: {missing}"


def test_assert_registry_complete_fails_on_a_missing_table(registry_rows) -> None:
    """Proves the fail-early mechanism itself, not just today's repo state --
    an incomplete registry must raise, never be silently accepted."""
    incomplete_rows = [
        r for r in registry_rows if r["table_name"] != "reference_code_list"
    ]
    with pytest.raises(RuntimeError, match="reference_code_list"):
        assert_registry_complete(incomplete_rows)


def test_assert_registry_complete_passes_on_the_real_repo(registry_rows) -> None:
    assert_registry_complete(registry_rows)


def test_silver_columns_are_english_and_spelled_out(registry_rows) -> None:
    """Source-style (uppercase) names and abbreviations must not reach a Silver
    structure; a MaStR `_nv` flag arrives as `<English field>_not_available`."""
    ns = _semantic_namespace()
    tables = set(ns["SEMANTIC_STRUCTURES"]) | set(ns["SEMANTIC_MEMBER_STRUCTURES"])
    untranslated: dict[str, list[str]] = {}
    for r in registry_rows:
        col = r["column_name"]
        if r["table_name"] not in tables:
            continue
        german = col != col.lower()
        if german or _SHORTHAND & set(col.split("_")):
            untranslated.setdefault(r["table_name"], []).append(col)
    assert not untranslated, untranslated


def test_mastr_not_available_flags_get_english_names(registry_rows) -> None:
    columns = {r["column_name"] for r in registry_rows}
    assert "house_number_not_available" in columns
    assert not any(c.endswith("_nv") for c in columns)


def test_every_genomics_table_is_classified_in_its_own_schema(registry_rows):
    ns = _genomics_namespace()
    tables = ns["GENOMICS_REFERENCE_TABLES"] | ns["GENOMICS_MAIN_TABLES"]
    for table in tables:
        mine = [r for r in registry_rows if r["table_name"] == table]
        columns = {r["column_name"] for r in mine}
        declared = {c for c, _ in ns["GENOMICS_STRUCTURES"].get(table, [])}
        assert columns == declared | _GOVERNANCE, table
        expected = ns["genomics_target_schema"](table)
        assert {r["target_schema"] for r in mine} == {expected}, table


def test_the_registry_places_twelve_and_thirty_genomics_tables(registry_rows):
    per_schema: dict[str, set[str]] = {}
    for r in registry_rows:
        per_schema.setdefault(r["target_schema"], set()).add(r["table_name"])
    assert len(per_schema["genomics_silver_reference"]) == 12
    assert len(per_schema["genomics_silver"]) == 30
    assert "commerce_silver_reference" not in per_schema


def test_every_gold_read_silver_target_is_registered(registry_rows) -> None:
    """Static emulation of 00_gold_setup.py's preflight -- every table a Gold
    notebook's read_silver() names must be produced by the field-class
    generator, or the real preflight would (correctly) hard-fail before any
    Gold processing starts."""
    produced = {r["table_name"] for r in registry_rows}
    required = all_read_silver_tables(_GOLD)
    missing = sorted(required - produced)
    assert not missing, f"Gold reads unregistered Silver table(s): {missing}"


def test_gold_preflight_would_reject_an_unregistered_dependency(registry_rows) -> None:
    """Proves the preflight's own comparison logic, not just today's repo
    state -- an unregistered Gold dependency must be detectable as a gap."""
    produced = {r["table_name"] for r in registry_rows}
    required = all_read_silver_tables(_GOLD) | {"a_table_nobody_registered"}
    missing = sorted(required - produced)
    assert missing == ["a_table_nobody_registered"]


# --- the Gold library -----------------------------------------------------------

_SILVER_08 = _SILVER / "genomics" / "08_derived_attributes.py"


@pytest.fixture(scope="module")
def gold():
    return load_gold_common()


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("smard", "energy_gold"),
        ("dwd", "energy_gold"),
        ("rees46", "commerce_gold"),
        ("ga4", "commerce_gold"),
        ("clinvar", "genomics_gold"),
    ],
)
def test_gold_schema_for_matches_the_governed_ecosystem_map(gold, source, expected):
    assert gold["gold_schema_for"](source) == expected


def _silver_rules() -> dict[str, set[str]]:
    """Entity type -> the rule names that genomics Silver `08` writes with a
    literal entity type and rule name (row helpers, `derived_rows` and keyword
    groups)."""
    positions = {"number_rows": 5, "text_rows": 5, "flag_rows": 5, "attribute_rows": 3}
    tree = ast.parse(_SILVER_08.read_text(encoding="utf-8"))
    rules: dict[str, set[str]] = {}
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Name):
            continue
        keywords = {k.arg: k.value for k in node.keywords}
        if node.func.id in positions and len(node.args) > positions[node.func.id]:
            entity, rule = node.args[1], node.args[positions[node.func.id]]
        elif node.func.id in (*positions, "derived_rows"):
            entity, rule = keywords.get("entity_type"), keywords.get("rule_name")
        elif node.func.id in ("keyword_rows", "captured_rows"):
            entity, rule = keywords.get("entity_type"), keywords.get("group")
        else:
            continue
        if isinstance(entity, ast.Constant) and isinstance(rule, ast.Constant):
            rules.setdefault(entity.value, set()).add(rule.value)
    return rules


def test_every_structural_rule_is_a_rule_that_silver_writes(gold):
    # A rule name that Silver does not write keeps nothing out of variant_profile.
    unknown = set(gold["STRUCTURAL_RULES"]) - _silver_rules()["variant"]
    assert not unknown, f"rules Silver 08 does not write: {sorted(unknown)}"


@pytest.mark.parametrize(
    ("dtypes", "expected"),
    [
        ([[("a", "int"), ("b", "string")], [("a", "int")]], set()),
        ([[("a", "int")], [("a", "string"), ("b", "int")]], {"a"}),
        ([], set()),
    ],
)
def test_mixed_columns_names_a_column_with_two_types(gold, dtypes, expected):
    assert gold["mixed_columns"](dtypes) == expected


def test_unfed_tables_lists_the_silver_tables_no_gold_table_uses(gold):
    feeds = {"gene_profile": ("entity_master",), "benchmark": ("variant",)}
    catalog = {"entity_master", "variant", "locus_score"}
    assert gold["unfed_tables"](feeds, catalog) == ["locus_score"]


def test_the_typed_table_width_is_the_owner_ceiling(gold):
    assert gold["MAX_TYPED_COLUMNS"] == 140


@pytest.mark.parametrize(
    ("columns", "attribute", "rule", "expected"),
    [
        (["gene_key", "is_pharmacogene"], "is_pharmacogene", None, "is_pharmacogene"),
        (
            ["pharmacogene__is_pharmacogene", "other_rule__is_pharmacogene"],
            "is_pharmacogene",
            "pharmacogene",
            "pharmacogene__is_pharmacogene",
        ),
        (
            ["review_quality__quality_tier"],
            "quality_tier",
            None,
            "review_quality__quality_tier",
        ),
    ],
)
def test_pick_column_finds_the_pivoted_attribute(
    gold, columns, attribute, rule, expected
):
    frame = SimpleNamespace(columns=columns)
    assert gold["pick_column"](frame, attribute, rule) == expected


@pytest.mark.parametrize("columns", [[], ["a__score", "b__score"]])
def test_pick_column_raises_on_no_or_two_matches(gold, columns):
    with pytest.raises(RuntimeError):
        gold["pick_column"](SimpleNamespace(columns=columns), "score")


def test_findings_keep_counts_and_drop_data_values(gold):
    header = "| check | metric |\n|---|---|"
    blocks = [
        ("numeric", f"{header}\n| min:price | min |\n| zero_count:price | count |"),
        ("dq", f"{header}\n| value_counts:overall_status | count |"),
    ]
    kept = gold["without_values"](blocks)
    assert kept == [("numeric", f"{header}\n| zero_count:price | count |")]


def test_gold_run_ids_tell_the_stage_apart_and_never_look_like_a_silver_run_id(gold):
    # gold_run_id() and the Silver run_id() layered in underneath it must never
    # collide in prefix, or a run_id alone stops telling you which stage made it.
    rid = gold["gold_run_id"]()
    assert re.match(r"^gold-\d{8}T\d{6}Z$", rid)
    assert gold["stage_of"](rid) == "gold"
    assert gold["stage_of"](gold["analytics_run_id"]()) == "analytics"
    # a model run logs its checks with the ML stage
    assert gold["stage_of"]("ml-20260101T000000Z") == "ml"
    assert gold["stage_of"]("model-20260101T000000Z") == "ml"
    assert rid.split("-", 1)[0] != gold["run_id"]().split("-", 1)[0]


# --- the EDA library -------------------------------------------------------------


@pytest.fixture(scope="module")
def eda():
    return load_eda_common()


@pytest.mark.parametrize(
    ("dtype", "low", "high", "distinct", "kind"),
    [
        ("boolean", None, None, None, "binary"),
        ("string", None, None, None, "text"),
        ("int", 0, 1, 2, "binary"),
        ("double", 0.0, 1.0, 2, "binary"),
        ("double", 0.0, 1.0, 500, "numeric"),
        ("bigint", -3, 9, 2, "numeric"),
        ("double", None, None, 0, "numeric"),
        ("array<string>", None, None, None, "other"),
    ],
)
def test_the_ml_target_kind_follows_the_type_and_the_values(
    eda, dtype, low, high, distinct, kind
):
    assert eda["ml_target_kind"](dtype, low, high, distinct) == kind


def _days(*offsets):
    return [dt.date(2024, 1, 1) + dt.timedelta(days=o) for o in offsets]


def test_date_gaps_count_the_missing_steps_the_longest_gap_and_the_own_step(eda):
    found = eda["date_gaps"](
        {
            "train": _days(0, 1, 2, 5, 6),
            "test": _days(0, 1, 2, 3),
            "single": _days(0),
            "yearly": [dt.date(y, 1, 1) for y in (2019, 2020, 2021, 2023)],
        }
    )
    assert found["train"] == {"dates": 5, "step": 1, "missing": 2, "longest": 3}
    assert (found["test"]["missing"], found["test"]["longest"]) == (0, 1)
    assert found["single"] == {"dates": 1, "step": None, "missing": 0, "longest": 0}
    assert found["yearly"]["missing"] == 1


def test_the_ml_eda_blocks_hold_the_tables_of_the_results(eda):
    assert eda["batches"](range(5), 2) == [[0, 1], [2, 3], [4]]
    rows = [("a", "feature"), ("t", "target"), ("b", "feature")]
    assert eda["ml_roles"](rows) == {"feature": ["a", "b"], "target": ["t"]}
    base = {"target": "t", "kind": "binary", "features": 2, "numbers": 2}
    base.update({"dominant": {}, "pairs": [], "checked": 2})
    result = {
        **base,
        "partitions": {
            "train": {"rows": 10, "labelled": 9, "mean": 0.5, "std": 0.1, "zero": 0.5}
        },
        "shift": {"a": {"test": (1.5, 0.2)}, "b": {}},
        "association": [("a", 0.95)],
        "above_limit": 1,
        "gaps": {"train": {"dates": 3, "step": 1, "missing": 1, "longest": 2}},
        "wikipedia": {
            "columns": 16,
            "partitions": {"train": (10, 0.5), "test": (4, 0.25)},
            "correlation": ("wikipedia_lead_component_03", -0.3),
            "shift": 0.8,
        },
    }
    blocks = dict(
        eda["ml_eda_blocks"](
            {"demo": result, "bare": {**base, "target": None, "kind": None}}
        )
    )
    assert "| demo | binary | train | 10 | 9 |" in blocks["Target by partition"]
    shift = blocks["Feature shift from train (ten largest per dataset)"]
    assert "`a` | test | 1.5 | 0.2" in shift
    rows = blocks["Wikipedia lead components: rows with a lead"]
    assert "| demo | test | 4 | 0.25" in rows
    effect = blocks["Wikipedia lead components: correlation and shift"]
    assert "| demo | 16 | `wikipedia_lead_component_03` | -0.3" in effect
    evidence = blocks["ML-Readiness Evidence"]
    assert "demo: 1" in evidence
    assert "['demo']" in evidence
    assert (
        "**Class / label instability:** the target mean moves by: nothing" in evidence
    )
    assert "**Label availability lag:** the lag itself is not measured" in evidence
    assert "or more from train, per dataset: demo: 1; bare: 0" in evidence
    assert blocks["Datasets without a readable target"] == "bare"


def test_the_standard_readiness_entries_read_the_profile_of_the_group(eda):
    kinds = {"demo": {"text": ["title"], "numeric": ["load_kw", "load_mw", "delay"]}}
    profiles = {
        "demo": {
            "rows": 100,
            "distinct": {
                "event_key": 40,
                "sparse_key": 10,
                "title": 95,
                "changed_time": 40,
                "valid_from": 3,
                "quality_code": 2,
                "load_kw": 7,
                "load_mw": 7,
                "delay": 9,
            },
            "null_rate": {
                "event_key": 0.0,
                "sparse_key": 0.9,
                "title": 0.0,
                "changed_time": 0.1,
                "valid_from": 0.0,
                "quality_code": 0.0,
                "load_kw": 0.0,
                "load_mw": 0.0,
                "delay": 0.0,
            },
        }
    }
    numerics = {"demo": {"delay": {"negative": 4, "zero": 0}}}
    covered = {
        "demo": {
            "ga4": {"rows": 60, "columns": {"delay": {"null_rate": 0.0}}},
            "rees46": {"rows": 40, "columns": {"delay": {"null_rate": 0.9}}},
        }
    }
    found = dict(eda["profile_readiness"](kinds, profiles, numerics, covered))
    repeats = found["Join multiplication (1:N / M:N expansion)"]
    assert "`event_key` 2.5" in repeats
    assert "sparse_key" not in repeats
    assert "2 columns" in found["Temporal / post-event leakage"]
    assert "`changed_time`, `delay`" in found["Temporal / post-event leakage"]
    assert "1 near-unique text columns" in found["Proxy leakage"]
    assert "`valid_from`" in found["Historical-reference (point-in-time) leakage"]
    assert "`quality_code`" in found["Data-generation-process leakage"]
    units = found["Unit / sign / circular-feature leakage"]
    assert "load_kw/load_mw" in units
    assert "1 numeric columns hold negative values" in units
    assert "`delay`" in found["Missingness leakage"]
    assert "ga4 60" in found["Source / version / regime change"]
    assert "one value of `event_key`" in found["Split / entity leakage"]
    assert found["Target contamination"] == eda["NO_LABEL_HERE"]


def test_a_mark_counts_only_at_the_start_of_a_word_of_the_name(eda):
    names = ["latest_version", "conversion_rate", "disclosed_value", "closed_date"]
    assert eda["marked_columns"](names, ("version", "closed")) == [
        "latest_version",
        "closed_date",
    ]


def test_the_combined_profile_query_gives_the_rates_of_the_separate_checks(eda):
    row = {"t0": 6, "f0": 3, "t1": None, "f1": None}
    row.update({"n0": 8, "p0": 8, "lo0": -1.0, "hi0": 4.0, "mu0": 1.0, "sd0": 0.5})
    row.update({"z0": 2, "ng0": 1})
    assert eda["boolean_result"](["is_late", "is_empty"], row, 10) == {
        "is_late": {"true": 0.6, "false": 0.3, "null": 0.1},
        "is_empty": {"true": 0.0, "false": 0.0, "null": 1.0},
    }
    number = eda["numeric_result"](["delay"], row)["delay"]
    assert (number["is_numeric"], number["zero"], number["negative"]) == (True, 2, 1)


class _OneSourceTable:
    columns = ("source_system", "delay")

    def select(self, _name):
        return self

    def first(self):
        return ("demo_source",)


def test_a_table_with_one_source_is_not_read_again_for_the_source_groups(eda):
    prof = {
        "rows": 10,
        "constant": ["source_system"],
        "missing": {"source_system": 0, "delay": 4},
        "null_rate": {"source_system": 0.0, "delay": 0.4},
        "distinct": {"source_system": 1, "delay": 5},
    }
    assert eda["coverage_by_source"](_OneSourceTable(), prof) == {
        "demo_source": {
            "rows": 10,
            "columns": {"delay": {"null_rate": 0.4, "distinct": 5}},
        }
    }


def test_an_untested_key_never_shows_a_duplicate_count_of_zero(eda):
    keys = {
        "large": {"key": None, "tested": []},
        "small": {"key": "a_key", "unique": True, "ratio": 1.0, "nulls": 0},
    }
    text = eda["key_block"](keys)
    assert "| large | - | not tested | - | - | - | - |" in text
    assert "| small | a_key | yes | 1.0 | 0 | 0 | 0 |" in text


_DB = REPO_ROOT / "databricks"
_ML = _DB / "ml"
_MODELS = _DB / "models"
_ANALYTICS = _DB / "analytics"


def _read(path):
    return path.read_text(encoding="utf-8")


def _py(root):
    return sorted(root.rglob("*.py"))


def _notebooks(root):
    return [p for p in _py(root) if not p.name.startswith("_")]


def _rel(root):
    return lambda p: p.relative_to(root).as_posix()


def _calls(tree):
    return {
        n.func.id
        for n in ast.walk(tree)
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
    }


def _first_call_line(tree, name):
    lines = [
        n.lineno
        for n in ast.walk(tree)
        if isinstance(n, ast.Call)
        and isinstance(n.func, ast.Name)
        and n.func.id == name
    ]
    return min(lines) if lines else None


def _name(path):
    return path.relative_to(_DB).as_posix()


# --- a notebook that writes a table calls the hard-fail gate -----------------

_WRITE_AND_GATE = {
    "ml": {
        "files": _notebooks(_ML),
        "write": {
            "write_ml",
            "write_dataset_rows",
            "write_stored_table",
            "build_datasets",
        },
        "gate": {
            "check",
            "assert_unique_grain",
            "record_check",
            "assert_values_present",
            "assert_no_forbidden_columns",
            # these library functions call the gates themselves
            "build_datasets",
            "write_stored_table",
        },
    },
    # the analytics notebooks write with the same library and the same gate
    "gold": {
        "files": [*_notebooks(_GOLD), *_notebooks(_ANALYTICS)],
        "write": {"write_tables"},
        "gate": {"check", "assert_unique_grain", "gate_tables"},
    },
}
_WRITERS = [
    (layer, path)
    for layer, rule in _WRITE_AND_GATE.items()
    for path in rule["files"]
    if _calls(ast.parse(_read(path))) & rule["write"]
]
_GOLD_WRITERS = [p for layer, p in _WRITERS if layer == "gold"]


@pytest.mark.parametrize(
    ("layer", "path"), _WRITERS, ids=[f"{layer}:{_name(p)}" for layer, p in _WRITERS]
)
def test_writing_notebooks_call_the_hard_fail_gate(layer, path):
    calls = _calls(ast.parse(_read(path)))
    assert calls & _WRITE_AND_GATE[layer]["gate"], (
        f"{_name(path)} writes without a gate"
    )


@pytest.mark.parametrize("path", _GOLD_WRITERS, ids=_name)
def test_the_grain_gate_runs_on_the_written_tables(path):
    """`gate_tables` checks the written tables and restores a failing one, so
    it must come after `write_tables` (the first gate call of the notebook)."""
    tree = ast.parse(_read(path))
    gate = _first_call_line(tree, "gate_tables")
    write = _first_call_line(tree, "write_tables")
    assert gate is not None and write is not None and write < gate


def test_no_gold_notebook_creates_a_view() -> None:
    """Every Gold object is a table."""
    creators = [
        p.name
        for p in _WRITE_AND_GATE["gold"]["files"]
        if "write_gold_view" in _calls(ast.parse(_read(p)))
        or "CREATE OR REPLACE VIEW" in _read(p).upper()
    ]
    assert not creators, f"Gold notebooks that create a view: {creators}"


# --- toPandas stays in the files that may use it ------------------------------

_TO_PANDAS = [
    # (folder, text that marks a call, files of that folder that may call it)
    (
        _ML,
        ".toPandas()",
        {
            "energy/02_unit_and_site_datasets.py",
            "energy/03_zone_and_weather_datasets.py",
            "gate/01_ml_gates.py",
        },
    ),
    (_MODELS, ".toPandas(", {"_model_lib.py"}),
]
_TO_PANDAS_FILES = [
    (root, needle, ok, p) for root, needle, ok in _TO_PANDAS for p in _py(root)
]


@pytest.mark.parametrize(
    ("root", "needle", "allowed", "path"),
    _TO_PANDAS_FILES,
    ids=[_name(p) for *_, p in _TO_PANDAS_FILES],
)
def test_to_pandas_is_limited_to_the_files_that_may_use_it(root, needle, allowed, path):
    if needle in _read(path):
        assert _rel(root)(path) in allowed, f"{_name(path)} calls toPandas"


# --- ML build code ------------------------------------------------------------


def test_the_spec_references_only_defined_calendars():
    calendars = set(load_ml_common()["SPLIT_CALENDARS"])
    pat = re.compile(r"(?:calendar_partition|rolling_fold)\([^,]+,\s*\"(\w+)\"")
    for p in _py(_ML):
        for key in pat.findall(_read(p)):
            assert key in calendars, f"{_name(p)} uses unknown calendar {key}"


def test_build_code_never_reads_the_test_partition():
    pat = re.compile(r"""(==|!=)\s*['"]test['"]|isin\([^)]*['"]test['"]""")
    for p in (*_ML.glob("*/0*.py"), _ML / "_ml_lib.py"):
        if p.parent.name == "gate":
            continue
        assert not pat.search(_read(p)), _name(p)


def test_registry_tables_are_defined_and_used():
    ddl = set(load_ml_common()["REGISTRY_DDL"])
    used = set()
    for p in _py(_ML):
        used |= set(re.findall(r"read_ml\(\"([a-z_]+)\"", _read(p)))
    registry = {
        "dataset_manifest",
        "partition_manifest",
        "null_class_registry",
        "imputer_parameters",
        "mask_specification",
        "feature_contract",
        "gate_results",
    }
    assert registry == ddl
    assert used & registry


class _Columns:
    """A frame that holds only the column names and types the fingerprint reads."""

    def __init__(self, dtypes=()):
        self.dtypes = list(dtypes)
        self.columns = [name for name, _ in self.dtypes]


def test_the_build_fingerprint_follows_the_spec_the_constants_and_the_frame(
    ml, monkeypatch
):
    fingerprint = ml["build_fingerprint"]
    base = fingerprint("benchmark_maps")
    assert base == fingerprint("benchmark_maps") and len(base) == 16
    assert base != fingerprint("benchmark_spectralbio")
    spec = ml["ML_SPEC"]["datasets"]["benchmark_maps"]
    monkeypatch.setitem(spec, "notes", "another text")
    assert fingerprint("benchmark_maps") == base  # the notes are text only
    monkeypatch.setitem(spec, "capability", "another capability")
    assert fingerprint("benchmark_maps") != base
    monkeypatch.undo()
    monkeypatch.setitem(ml, "BUILD_LOGIC_VERSION", ml["BUILD_LOGIC_VERSION"] + 1)
    assert fingerprint("benchmark_maps") != base
    monkeypatch.undo()
    two = _Columns([("a", "string"), ("b", "int")])
    swapped = _Columns([("b", "int"), ("a", "string")])
    framed = fingerprint("benchmark_maps", two)
    assert framed.split(".")[0] == base  # the gate compares this part
    assert framed == fingerprint("benchmark_maps", swapped)
    fewer = _Columns([("a", "string")])
    retyped = _Columns([("a", "string"), ("b", "double")])
    assert framed != fingerprint("benchmark_maps", fewer)
    assert framed != fingerprint("benchmark_maps", retyped)


def test_the_build_revision_of_a_dataset_changes_its_fingerprint(ml, monkeypatch):
    """A notebook change that alters only values is seen through this key."""
    spec = ml["ML_SPEC"]["datasets"]["price_daily"]
    before = ml["build_fingerprint"]("price_daily")
    monkeypatch.setitem(spec, "build_revision", spec["build_revision"] + 1)
    assert ml["build_fingerprint"]("price_daily") != before


def test_a_split_with_an_embargo_names_its_date_column(ml):
    """The gate measures the embargo on this column."""
    for ecosystem in ml["ML_SCHEMAS"]:
        for name in ml["built_datasets"](ecosystem):
            embargo = ml["split_columns"](name)[9]
            split = ml["ML_SPEC"]["datasets"][name]["split"]
            assert not embargo or split.get("date_col"), name


def test_a_dataset_is_stale_with_another_or_no_stored_fingerprint(ml, monkeypatch):
    class _Rows:
        def __init__(self, rows):
            self.rows = rows

        def select(self, *columns):
            return self

        def collect(self):
            return self.rows

    stored = {
        "genomics": [
            {"dataset_id": "benchmark_maps", "build_fingerprint": "aa"},
            {"dataset_id": "gene_pharmacogene", "build_fingerprint": None},
        ],
        "energy": [{"dataset_id": "price_daily", "build_fingerprint": "cc"}],
    }
    monkeypatch.setitem(
        ml, "read_ml", lambda table, *, ecosystem: _Rows(stored[ecosystem])
    )
    current = {
        "benchmark_maps": "aa",
        "gene_pharmacogene": "bb",
        "price_daily": "dd",
        "gene_cancer_role": "ee",
    }
    assert ml["stale_datasets"](current) == [
        "gene_pharmacogene",
        "price_daily",
        "gene_cancer_role",
    ]


def test_the_rebuild_tuple_selects_by_name_or_all_or_leaves_it_to_the_build(ml):
    select = ml["selected_by_rebuild"]
    assert select("a", ()) and select("a", (ml["REBUILD_ALL"],))
    assert select("a", ("a", "b")) and not select("a", ("b",))


def _run_build_datasets(ml, monkeypatch, *, stale, rebuild):
    """`build_datasets` over three datasets with the Spark steps replaced; returns the
    datasets built, the families reopened and the status updates."""
    built, reopened, updates = [], [], []

    def build_one(dataset_id, frame, *, rid, source, fitted, blocks):
        built.append(dataset_id)
        fitted.append((dataset_id, "genomics", "fitted"))

    steps = {
        "ensure_registry_columns": lambda: None,
        "stale_datasets": lambda current: [d for d in current if d in stale],
        "spec_problems": lambda name, columns: [],
        "reopen_family": reopened.append,
        "batched_logs": contextlib.nullcontext,
        "build_dataset": build_one,
        "set_dataset_statuses": lambda changes, fingerprints=None: updates.append(
            (changes, fingerprints)
        ),
    }
    for name, step in steps.items():
        monkeypatch.setitem(ml, name, step)
    ids = ("benchmark_maps", "benchmark_spectralbio", "gene_pharmacogene")
    frames = {d: _Columns([("a", "string")]) for d in ids}
    ml["build_datasets"](frames, rid="r", source="s", rebuild=rebuild)
    return built, reopened, updates


def test_a_run_builds_only_the_stale_datasets_and_stores_the_fingerprints(
    ml, monkeypatch
):
    built, reopened, updates = _run_build_datasets(
        ml, monkeypatch, stale={"benchmark_spectralbio"}, rebuild=()
    )
    assert built == ["benchmark_spectralbio"]
    assert reopened == ["benchmark_spectralbio"]
    ((changes, fingerprints),) = updates
    assert changes == [("benchmark_spectralbio", "genomics", "fitted")]
    frame = _Columns([("a", "string")])
    expected = ml["build_fingerprint"]("benchmark_spectralbio", frame)
    assert fingerprints["benchmark_spectralbio"] == expected


def test_a_run_with_nothing_stale_writes_and_reopens_nothing(ml, monkeypatch):
    assert _run_build_datasets(ml, monkeypatch, stale=set(), rebuild=()) == ([], [], [])


def test_the_rebuild_override_builds_the_named_datasets_or_all(ml, monkeypatch):
    named, *_ = _run_build_datasets(
        ml, monkeypatch, stale=set(), rebuild=("gene_pharmacogene",)
    )
    assert named == ["gene_pharmacogene"]
    monkeypatch.undo()
    everything, *_ = _run_build_datasets(
        ml, monkeypatch, stale=set(), rebuild=(ml["REBUILD_ALL"],)
    )
    assert everything == [
        "benchmark_maps",
        "benchmark_spectralbio",
        "gene_pharmacogene",
    ]
    monkeypatch.undo()
    with pytest.raises(RuntimeError, match="does not build"):
        _run_build_datasets(ml, monkeypatch, stale=set(), rebuild=("no_such_dataset",))


def test_the_manifest_row_has_one_value_for_each_ddl_column(ml):
    ddl = ml["REGISTRY_DDL"]["dataset_manifest"]
    names = [part.split(" ", 1)[0] for part in ddl.split(", ")]
    assert names[-1] == "build_fingerprint"
    # register_dataset: 14 values of identity, the split values, then the fingerprint
    assert len(names) == 14 + len(ml["split_columns"]("benchmark_maps")) + 1


def test_a_registry_table_without_the_fingerprint_column_gets_it(ml, monkeypatch):
    ddl = ml["REGISTRY_DDL"]["dataset_manifest"]
    everything = [part.split(" ", 1)[0] for part in ddl.split(", ")]

    def run(columns):
        statements = []

        class _Table:
            pass

        _Table.columns = columns

        class _Spark:
            def sql(self, text):
                statements.append(text)

            def table(self, name):
                return _Table

        monkeypatch.setitem(ml, "spark", _Spark())
        monkeypatch.setitem(ml, "_REGISTRY_COLUMNS", {})
        full = ml["create_ml_registry_table"]("dataset_manifest", ddl, "energy")
        return full, [s for s in statements if s.startswith("ALTER TABLE")]

    old = [c for c in everything if c != "build_fingerprint"]
    full, alters = run(old)
    assert alters == [f"ALTER TABLE {full} ADD COLUMNS (build_fingerprint string)"]
    assert run(everything)[1] == []


_BUILD_LOGIC_FUNCTIONS = (
    "add_ml_provenance",
    "apply_category_levels",
    "apply_group_medians",
    "build_dataset",
    "columns_to_drop",
    "declare_dataset",
    "derive_contract",
    "fit_levels",
    "fit_medians",
    "fit_memberships",
    "fit_transform",
    "load_partitioned",
    "merge_null_classes",
    "null_rates",
    "partition_frame",
    "write_dataset_partitions",
    "_fitted_null_classes",
    "_null_rate_decisions",
)


def _build_logic_dumps(text):
    """The tree of each function that decides what a build writes, without its
    docstring, so a comment, a docstring or a line break changes nothing."""
    dumps = {}
    functions = [n for n in ast.parse(text).body if isinstance(n, ast.FunctionDef)]
    for node in functions:
        if node.name in _BUILD_LOGIC_FUNCTIONS or node.name.startswith("_partition_"):
            first = node.body[0]
            if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant):
                node.body = node.body[1:] or [ast.Pass()]
            dumps[node.name] = ast.dump(node)
    return dumps


def test_a_change_of_the_build_code_raises_the_build_logic_version():
    """The stored fingerprints hold `BUILD_LOGIC_VERSION`; a function that decides what
    a build writes cannot change against the last commit without a higher number."""
    path = "databricks/ml/_ml_lib.py"
    try:
        shown = subprocess.run(
            ["git", "show", f"HEAD:{path}"],
            capture_output=True,
            check=True,
            cwd=REPO_ROOT,
        )
    except (OSError, subprocess.CalledProcessError):
        pytest.skip("no committed copy of the library to compare with")
    committed_text = shown.stdout.decode("utf-8")
    now_text = _read(_ML / "_ml_lib.py")
    before, after = _build_logic_dumps(committed_text), _build_logic_dumps(now_text)
    changed = sorted(n for n in {*before, *after} if before.get(n) != after.get(n))

    def version(text):
        found = re.search(r"^BUILD_LOGIC_VERSION = (\d+)", text, re.MULTILINE)
        return int(found.group(1)) if found else 0

    raised = version(now_text) > version(committed_text)
    assert not changed or raised, f"raise BUILD_LOGIC_VERSION; changed: {changed}"


def test_the_gate_audits_the_build_currency_and_the_freeze_requires_it():
    text = _read(_ML / "gate" / "01_ml_gates.py")
    assert '"build_is_current"' in text
    assert text.count("(CURRENCY, LEAKAGE, NULLS)") == 2  # the write and the freeze
    assert "ensure_registry_columns()" in text


@pytest.mark.parametrize(
    "path",
    [p for p in _notebooks(_ML) if "build_datasets(" in _read(p)],
    ids=lambda p: _name(p),
)
def test_a_build_notebook_hands_its_rebuild_override_to_the_build(path):
    text = _read(path)
    assert re.search(r"^REBUILD = \(\)$", text, re.MULTILINE), _name(path)
    assert "rebuild=REBUILD)" in text, _name(path)


def test_the_ml_folder_stays_under_the_file_target():
    """Fewer than 15 files: the notebooks, the libraries and the spec file."""
    spec = REPO_ROOT / "src" / "schemas" / "mappings" / "ml_datasets.yml"
    assert spec.exists()
    assert len(_py(_ML)) + 1 < 15, f"{len(_py(_ML))} files in databricks/ml"


_SHARED_NAME_ALLOWED = {"_ml_lib.py", "00_ml_setup.py", "01_ml_gates.py"}


@pytest.mark.parametrize("path", _py(_ML), ids=_rel(_ML))
def test_shared_registry_tables_are_reached_through_the_helpers(path):
    """Both ecosystems share these tables, so a read goes through `read_ml` and a
    write through `replace_rows`; only the setup, the freeze gate and the library
    name the full table."""
    if path.name in _SHARED_NAME_ALLOWED:
        return
    text = _read(path)
    for name in load_ml_common()["ML_SHARED_TABLES"]:
        assert f'ml_fqn("{name}"' not in text, f"{_name(path)}: {name}"
        assert f"ml_fqn('{name}'" not in text, f"{_name(path)}: {name}"


# Each row: file, start of the scope, end of the scope, what comes first, what later.
_ORDER = [
    ("_ml_lib.py", "def write_ml(", None, "_frozen_guard(", ".saveAsTable("),
    (
        "_ml_lib.py",
        "def write_dataset_rows(",
        None,
        "_frozen_guard(",
        ".saveAsTable(",
    ),
    ("_ml_lib.py", "def build_datasets(", "\ndef ", "reopen_family(", "build_dataset("),
    (
        "gate/01_ml_gates.py",
        None,
        None,
        "error = protect_and_read(full, version)",
        "SET status = 'frozen'",
    ),
    (
        "gate/01_ml_gates.py",
        None,
        None,
        "if waiting or failed:",
        "error = protect_and_read(full, version)",
    ),
]
# Each row: file, texts that must be in it, texts that must not be in it.
_MARKERS = [
    (
        "gate/01_ml_gates.py",
        ['dataset_spec(ds).get("min_labelled_rows", MIN_LABELLED_ROWS)'],
        ["< MIN_LABELLED_ROWS"],
    ),
    (
        # a date column in the grain has the role `key`, so the split names the column
        "gate/01_ml_gates.py",
        ['F.col(split_rule["date_col"]).cast("date")', "if not need:"],
        ["no time axis or no embargo required", 'r["role"] == "time"'],
    ),
    (
        "energy/01_market_datasets.py",
        ["_generation_rows.unionByName(_nuclear_zero)", "daily_generation.filter("],
        ["_realised_carrier"],
    ),
    (
        "energy/03_zone_and_weather_datasets.py",
        ['"photovoltaic": "solar"', "lit_map(_CAP_CARRIER)"],
        [],
    ),
    (
        "gate/01_ml_gates.py",
        [
            "delta.deletedFileRetentionDuration",
            "delta.logRetentionDuration",
            'format("noop")',
            "waiting = [d for d in built",
            "if waiting or failed:",
        ],
        [],
    ),
]


@pytest.mark.parametrize(("name", "start", "end", "first", "later"), _ORDER)
def test_the_ml_code_keeps_the_order_of_its_steps(name, start, end, first, later):
    """A frozen dataset is refused before any write, a rerun after a freeze reopens
    the families before the first write, and a family is frozen only when every
    dataset of it passed."""
    text = _read(_ML / name)
    body = text[text.index(start) :] if start else text
    if end:
        body = body[: body.index(end)]
    assert body.index(first) < body.index(later), f"{name}: {first} after {later}"


@pytest.mark.parametrize(("name", "present", "absent"), _MARKERS)
def test_the_ml_code_keeps_its_markers(name, present, absent):
    text = _read(_ML / name)
    for marker in present:
        assert marker in text, f"{name}: {marker}"
    for marker in absent:
        assert marker not in text, f"{name}: {marker}"


def test_only_the_library_reopens_the_families():
    """A rerun after a freeze must work in every ML build notebook."""
    for path in (_ML / "genomics").glob("01_*.py"):
        assert "reopen_family(" not in _read(path)


def test_the_partition_frame_returns_the_fold_as_an_int():
    """The family table and the manifest keep `fold_id` as int; a grouped fold is
    a bigint hash, and Delta refuses to merge the two types."""
    text = _read(_ML / "_ml_lib.py")
    body = text[text.index("def partition_frame(") :]
    body = body[: body.index("\ndef ")]
    assert 'F.col("fold_id").cast("int")' in body.rsplit("return", 1)[1]


# --- model notebooks ----------------------------------------------------------

_MODEL_FILES = _py(_MODELS)
_MODEL_NOTEBOOKS = _notebooks(_MODELS)
_mrel = _rel(_MODELS)
_RETIRED_NAMES = re.compile(
    r"foundation_(?:ts|tab|anomaly|survival|rank|rl|stack)|weak_supervision|"
    r"redispatch_matching|self_supervised_other|chronos|tabpfn|tabicl|momentfm|"
    r"timesfm|granite_tsfm|task_registry|evaluation_split_manifest"
)
_MAY_NAME_THE_TEST_PARTITION = {
    "_model_lib.py",
    "evaluate.py",
}
_MODEL_TABLE_ACCESS = [
    r"saveAsTable\(model_fqn\(",
    r"CREATE TABLE IF NOT EXISTS \{model_fqn\(",
    r"spark\.table\(model_fqn\(",
]
_MODEL_FILE_LIST = {
    "setup/01_model_libraries.py",
    "setup/02_model_setup.py",
    "train.py",
    "evaluate.py",
    "approve/01_recommend.py",
    "approve/02_record_decisions.py",
    "approve/03_model_cards.py",
    "register_models.py",
    "operate/01_reference_and_monitor.py",
    "operate/03_score_request.py",
    "_model_lib.py",
}
# a stage with one notebook has no folder; its check rows and findings keep the
# numbered name of the earlier layout
_ROOT_NOTEBOOK_KEYS = {
    "train.py": "train__01_train",
    "evaluate.py": "evaluate__01_evaluate",
    "register_models.py": "register__01_register_models",
}
_APPROVAL = [p for p in _MODEL_NOTEBOOKS if _mrel(p).startswith("approve/")]
_OPERATE = [p for p in _MODEL_NOTEBOOKS if _mrel(p).startswith("operate/")]
_REPRODUCIBILITY = _MODELS / "register_models.py"
# a gate is a cell group of the notebook it audits; a smoke run ends before it
_GATE_MARK = "# DBTITLE 1,The gate reads the full record"


@pytest.mark.parametrize("path", _MODEL_FILES, ids=_mrel)
def test_no_code_of_a_removed_model_family_remains(path):
    hits = _RETIRED_NAMES.findall(_read(path))
    assert not hits, f"{_mrel(path)} names removed code: {hits}"


@pytest.mark.parametrize("path", _MODEL_FILES, ids=_mrel)
def test_model_code_never_names_the_test_partition(path):
    # The shared library assigns the partition and the evaluation code reads it; the
    # other libraries and the notebooks only ever read train and validation.
    if _mrel(path) in _MAY_NAME_THE_TEST_PARTITION:
        return
    assert not re.search(r"""['"]test['"]""", _read(path)), _mrel(path)


def test_a_stage_with_several_notebooks_has_a_folder_and_a_stage_with_one_has_none():
    folders = {}
    for p in _MODEL_NOTEBOOKS:
        if p.parent == _MODELS:
            assert _mrel(p) in _ROOT_NOTEBOOK_KEYS, _mrel(p)
        else:
            assert re.match(r"\d\d_", p.name), _mrel(p)
            folders.setdefault(p.parent.name, []).append(p)
    assert set(folders) == {"setup", "approve", "operate"}
    assert all(len(files) > 1 for files in folders.values())


def test_the_task_notebooks_hold_no_task_id_of_their_own():
    task_ids = set(load_model_common()["TASK_BY_ID"])
    for p in _MODEL_NOTEBOOKS:
        text = _read(p)
        assert not [t for t in task_ids if f'"{t}"' in text], _mrel(p)


def test_training_and_evaluation_run_every_task_through_the_task_file():
    for name, entry in (
        ("train.py", "run_task("),
        ("evaluate.py", "evaluate_by_id("),
    ):
        text = _read(_MODELS / name)
        assert entry in text, name
        # the gate cells after the mark read the record tables; the task cells do not
        tasks_part = text.split(_GATE_MARK)[0]
        assert "spark.table(" not in tasks_part and "spark.read" not in tasks_part, name
        assert "SMOKE = False" in text, name


_LONG_NOTEBOOKS = {
    "train.py": "RETRAIN",
    "evaluate.py": "REEVALUATE",
    "register_models.py": "RECHECK",
    "operate/01_reference_and_monitor.py": "RERUN",
}


@pytest.mark.parametrize(("name", "setting"), _LONG_NOTEBOOKS.items())
def test_a_long_notebook_has_an_empty_override_list_and_shows_its_run_times(
    name, setting
):
    """The committed list is empty, its names are checked before the first read, and
    every cell with a loop, a read, a write or a check is timed."""
    text = _read(_MODELS / name)
    assert re.search(rf"^{setting} = \(\)$", text, re.MULTILINE)
    names_checked = text.index(f'check_redo_names("{setting}", {setting}, ')
    assert names_checked < text.index("require_spark_session(")
    assert text.count("last=True") == 1
    untimed = re.findall(
        r"^(?:for |guard\(|write_model_findings\(|\w+ = \[$)", text, re.MULTILINE
    )
    assert not untimed, f"{name}: work outside a timed cell: {untimed}"


def test_the_operate_notebook_commits_the_debug_task_switched_off():
    """The debug cell runs before the gate and only when a task is named."""
    text = _read(_MODELS / "operate" / "01_reference_and_monitor.py")
    assert re.search(r"^DEBUG_TASK = None$", text, re.MULTILINE)
    assert text.index("debug_task_windows(") < text.index(
        '"every_registered_model_profiled:'
    )
    assert "DEBUG_TASK not in TASK_BY_ID" in text


@pytest.mark.parametrize("path", _MODEL_NOTEBOOKS, ids=_mrel)
def test_every_model_notebook_checks_the_spark_session_first(path):
    text = _read(path)
    check = text.find('require_spark_session("the first read")')
    assert check >= 0, _mrel(path)
    first_use = re.search(r"^(rid = model_run_id\(|spark\.)", text, re.MULTILINE)
    assert first_use and check < first_use.start(), _mrel(path)


@pytest.mark.parametrize("path", _MODEL_FILES, ids=_mrel)
def test_no_model_file_reads_a_widget(path):
    assert "dbutils.widgets" not in _read(path), _mrel(path)


def test_only_the_volume_schema_keeps_an_ecosystem_name():
    for p in _MODEL_FILES:
        names = set(re.findall(r"\b(\w+_ml_models)\b", _read(p)))
        assert names <= {"energy_ml_models"}, _mrel(p)


@pytest.mark.parametrize("path", _MODEL_FILES, ids=_mrel)
def test_model_tables_are_reached_only_through_the_shared_helpers(path):
    """The ecosystems share each model table, so every read, create and append goes
    through `read_model`, `create_model_table` and `append_model_rows`."""
    if path.name == "_model_lib.py":
        return
    text = _read(path)
    for pattern in _MODEL_TABLE_ACCESS:
        assert not re.search(pattern, text), f"{_mrel(path)}: {pattern}"


@pytest.mark.parametrize("path", _MODEL_FILES, ids=_mrel)
def test_a_delete_on_a_model_table_names_the_ecosystem(path):
    text = _read(path)
    if "DELETE FROM {model_fqn(" in text:
        assert "ecosystem_predicate(" in text, _mrel(path)


def test_the_expected_files_exist():
    for rel in _MODEL_FILE_LIST:
        assert (_MODELS / rel).exists(), rel
    assert {_mrel(p) for p in _MODEL_FILES} == _MODEL_FILE_LIST
    assert (_DB / "schema_registry" / "01_snapshot_schema.py").exists()


@pytest.mark.parametrize("path", _APPROVAL, ids=_mrel)
def test_approval_notebooks_read_recorded_results_only(path):
    text = _read(path)
    assert ".toPandas(" not in text
    assert "evaluate_by_id(" not in text and "load_bundle(" not in text
    assert "%run ../_model_lib" in text


def _model_parts() -> dict:
    """The parts of the one model library, cut at the first cell of each: the fit part
    (baselines and candidates), the evaluation part, the governance part and the
    operate part. The plumbing part (common) comes before the fit part."""
    text = _read(_MODELS / "_model_lib.py")
    fit = text.index("# DBTITLE 1,Baselines")
    evaluate = text.rindex(
        "# COMMAND ----------", 0, text.index('TEST_PARTITION = "test"')
    )
    govern = text.index("# DBTITLE 1,Decisions and the rule table")
    operate = text.index("# DBTITLE 1,Default request settings")
    return {
        "common": text[:fit],
        "fit": text[fit:evaluate],
        "evaluate": text[evaluate:govern],
        "govern": text[govern:operate],
        "operate": text[operate:],
    }


def test_register_notebook_uses_the_check_functions_and_scores_no_test_data():
    text = _read(_REPRODUCIBILITY)
    assert "%run ./_model_lib" in text
    assert "reproduce_ecosystem(" in text
    assert "evaluate_by_id(" not in text and "load_bundle(" not in text
    parts = _model_parts()
    assert "record_checks(ecosystem, found)" in parts["govern"]
    assert "class ReproContext(EvalContext)" in parts["evaluate"]
    assert (
        "ALLOWED_PARTITIONS" in parts["evaluate"]
        and 'self.partition = "validation"' in parts["evaluate"]
    )
    assert "class ReproContext" not in parts["govern"]
    assert "evaluate_task(" not in parts["govern"]
    assert "run_candidate(" not in parts["govern"]


def test_the_fit_governance_and_operate_parts_never_name_the_test_partition():
    parts = _model_parts()
    for name in ("fit", "govern", "operate"):
        assert not re.search(r"""['"]test['"]""", parts[name]), name


@pytest.mark.parametrize("path", _OPERATE, ids=_mrel)
def test_operate_notebooks_never_change_a_decision_or_a_registry_row(path):
    text = _read(path)
    pattern = r"""(?:replace_table_rows|replace_model_rows)\([^)]*['"]model_(?:registry|approval)"""
    assert not re.search(pattern, text), _mrel(path)
    assert 'saveAsTable(model_fqn("model_registry"' not in text, _mrel(path)
    assert 'saveAsTable(model_fqn("model_approval"' not in text, _mrel(path)


def test_the_score_request_takes_keys_and_a_window_and_no_feature_values():
    text = _read(_MODELS / "operate" / "03_score_request.py")
    settings = ("TASK_ID", "REQUEST_ECOSYSTEMS", "KEYS", "WINDOW_START", "WINDOW_END")
    for setting in settings:
        assert f"{setting} = " in text
    assert "evaluate_by_id(" not in text and "widgets" not in text
    assert "key_columns(cfg)" in _model_parts()["operate"]


def test_operate_window_library_scores_no_target():
    text = _model_parts()["operate"]
    assert ".score(" not in text.replace("bundle.score(", "")
    assert "evaluate_task(" not in text and "record_evaluation(" not in text
    assert "window_partition(" in text and "TEST_PARTITION" in text


def test_genomics_texts_hold_no_identifier():
    """Findings and cards of the genomics ecosystem go to the repository as counts,
    rates and metrics only: no variant, gene, rsID or genomic position."""
    gate = _read(_MODELS / "approve" / "03_model_cards.py")
    assert "genomics_texts_hold_no_identifier" in gate
    assert "GENOMICS_IDENTIFIER.search(" in gate


def test_literature_texts_hold_no_identifier():
    """Findings and cards of the literature ecosystem hold counts, rates and metrics
    only: no DOI, work id, author id or ORCID."""
    gate = _read(_MODELS / "approve" / "03_model_cards.py")
    assert "literature_texts_hold_no_identifier" in gate
    assert "LITERATURE_IDENTIFIER.search(" in gate


# --- the findings call of the model notebooks ---------------------------------

_FINDING_FILES = sorted(_MODEL_NOTEBOOKS)
# a gate writes the findings files itself and ends with the merge
_GATES = [p for p in _FINDING_FILES if "FINDINGS_DIR" in _read(p)]
_FINDING_NOTEBOOKS = [
    p for p in _FINDING_FILES if p not in _GATES and p.name != "01_model_libraries.py"
]


def _findings_call(path):
    """The call of `write_model_findings` in a notebook, in any cell."""
    for node in ast.walk(ast.parse(_read(path))):
        if isinstance(node, ast.Call) and getattr(node.func, "id", "") == (
            "write_model_findings"
        ):
            return node
    return None


@pytest.fixture(scope="module")
def lib():
    return load_model_libs()


@pytest.mark.parametrize("path", _FINDING_NOTEBOOKS, ids=_mrel)
def test_notebook_writes_its_findings(path):
    assert _findings_call(path) is not None


@pytest.mark.parametrize("path", _FINDING_NOTEBOOKS, ids=_mrel)
def test_findings_call_names_known_tables_and_tasks(path, lib):
    call = _findings_call(path)
    tables = call.args[3]
    if not isinstance(tables, ast.List):
        return
    known = set(lib["MODEL_DDL"])
    named = {e.value for e in tables.elts if isinstance(e, ast.Constant)}
    assert named <= known, named - known
    keywords = {k.arg: k.value for k in call.keywords}
    if "task_ids" in keywords:
        wanted = {t["task_id"] for t in lib["TASKS"]} | set(lib["CHECK_ONLY"])
        listed = getattr(keywords["task_ids"], "elts", [])  # a computed list is skipped
        named = {e.value for e in listed if isinstance(e, ast.Constant)}
        assert named <= wanted


def test_the_findings_key_is_the_notebook_path():
    keys = set()
    for path in _FINDING_NOTEBOOKS:
        key = ast.literal_eval(_findings_call(path).args[1])
        want = _ROOT_NOTEBOOK_KEYS.get(_mrel(path), _mrel(path)[:-3].replace("/", "__"))
        assert key == want
        keys.add(key)
    assert len(keys) == len(_FINDING_NOTEBOOKS)


def test_every_gate_that_writes_findings_is_listed():
    assert {_mrel(p) for p in _GATES} == {
        "train.py",
        "evaluate.py",
        "approve/03_model_cards.py",
        "register_models.py",
        "operate/01_reference_and_monitor.py",
    }


def test_the_gates_are_cell_groups_of_the_notebooks_they_audit():
    assert not list(_MODELS.rglob("*_gate.py"))
    for name in ("train.py", "evaluate.py"):
        text = _read(_MODELS / name)
        end = "if SMOKE:\n    print_run_times()\n    dbutils.notebook.exit("
        assert end in text, name
        assert text.index(_GATE_MARK) < text.index("merge_notebook_findings()"), name
    for p in _MODEL_NOTEBOOKS:
        assert len(_read(p).split("# COMMAND ----------")) <= 45, _mrel(p)


@pytest.mark.parametrize("gate", _GATES, ids=lambda p: p.name)
def test_findings_gates_end_with_the_merge(gate):
    last = _read(gate).split("# COMMAND ----------")
    assert last[-1].strip().endswith("merge_notebook_findings()")


def test_notebook_findings_group_splits_prefix_smoke_and_key(lib):
    group = lib["notebook_findings_group"]
    assert group("energy__split__01_x.md") == ("energy", False, "energy__split__01_x")
    assert group("commerce__evaluate__01_evaluate_smoke.md") == (
        "commerce",
        True,
        "commerce__evaluate__01_evaluate",
    )


def test_merge_replaces_a_section_and_keeps_the_others(lib):
    import datetime as dt

    now = dt.datetime(2026, 10, 23, tzinfo=dt.UTC)
    one = "# H\n\n_x_\n\n## A\n\n### t\n\nrow\n"
    sections = {"energy__a": lib["section_of_findings_file"](one)}
    sections["energy__b"] = "## B\n\nold"
    text = lib["merged_findings_text"]("energy", sections, False, now)
    again = lib["read_merged_sections"](text)
    assert again == sections
    again["energy__b"] = "## B\n\nnew"
    text = lib["merged_findings_text"]("energy", again, False, now)
    result = lib["read_merged_sections"](text)
    assert result["energy__b"] == "## B\n\nnew"
    assert result["energy__a"].startswith("## A")


# --- Silver notebooks ---------------------------------------------------------

_SILVER_NOTEBOOKS = silver_notebooks(_SILVER)
# forbidden as real code use (quoted column name / function call), not prose
_FORBIDDEN = ('"canonical_id"', "'canonical_id'", "F.monotonically_increasing_id")


def _code_lines(text: str) -> str:
    """Drop comment / MAGIC lines so prose mentions do not trip token checks."""
    return "\n".join(ln for ln in text.splitlines() if not ln.lstrip().startswith("#"))


@pytest.mark.parametrize("nb", _SILVER_NOTEBOOKS, ids=_rel(_SILVER))
def test_silver_notebook_carries_the_author_the_date_and_the_project_name(nb):
    text = _read(nb)
    assert "# MAGIC **Author:** Sharique Mohammad" in text
    assert "# MAGIC **Date:**" in text
    assert "ECRMAP" in text


@pytest.mark.parametrize("nb", _SILVER_NOTEBOOKS, ids=_rel(_SILVER))
def test_no_forbidden_silver_boundary_tokens(nb) -> None:
    code = _code_lines(_read(nb))
    for token in _FORBIDDEN:
        assert token not in code, f"{nb.name} references forbidden `{token}`"


def test_shared_library_has_no_forbidden_tokens() -> None:
    code = _code_lines(_read(_SILVER.parent / "_common.py"))
    for token in _FORBIDDEN:
        assert token not in code


def test_silver_reads_the_clean_dwd_station_coordinate_columns() -> None:
    """Bronze replaces a dot in a column name with an underscore."""
    code = _code_lines(_read(_SILVER / "energy" / "01_weather_reference.py"))
    assert "Geogr_Breite" in code
    assert "Geogr_Laenge" in code
    assert "Geogr." not in code


_SCHEMAS = REPO_ROOT / "src" / "schemas"
_CONTRACTS = _SCHEMAS / "contracts"
_MAPPINGS = _SCHEMAS / "mappings"
_GENERATED = _CONTRACTS / "generated"
_REGISTRY_DIR = _SCHEMAS / "bronze_registry"
_MERGES = _MAPPINGS / "bronze_merges.yml"
_SNAPSHOT = _REGISTRY_DIR / "bronze_schema_v005.md"
_MAP_PATH = _SCHEMAS / "reference" / "source_ecosystem_map.yml"
_ENERGY_LOADER = REPO_ROOT / "databricks" / "bronze" / "01_load_bronze.py"
_SHARED_CONFORMED = REPO_ROOT / "databricks" / "setup" / "02_create_shared_conformed.py"

ENERGY_WEATHER_SOURCES = ("dwd", "smard", "power_plant_list", "redispatch", "mastr")
# Sources whose logical datasets are stored, in Bronze, as slices of a shared table.
BRONZE_LAYOUT_SOURCES = ("dwd", "honda_iot", "mastr")
# bronze: block keys of a shared table, outer pair first.
DISCRIMINATOR_KEYS = (
    ("discriminator", "value"),
    ("inner_discriminator", "inner_value"),
)
_DWD_NON_VALUE = re.compile(r"^(STATIONS_ID|city|MESS_DATUM|QN_\d+|eor)$")
_CONFORMED_TABLES = (
    "dim_date",
    "dim_time",
    "dim_geography",
    "geo_plz_gemeinde_xref",
    "dim_weather_context",
)


def _latest_registry() -> Path:
    return max(_REGISTRY_DIR.glob("bronze_schema_v*.md"))


def _registry() -> dict[str, list[str]]:
    """table name -> ordered column list of the schema `bronze`, parsed from the
    latest Bronze snapshot. Two row formats: `| table | # | column |` (to v004) and
    `| schema | table | # | column |` (from v005, `bronze` and `genomics_bronze`)."""
    with_schema = re.compile(
        r"\|\s*([a-z0-9_]+)\s*\|\s*([a-z0-9_]+)\s*\|\s*(\d+)\s*\|\s*([^\s|]+)\s*\|"
    )
    plain = re.compile(r"\|\s*([a-z0-9_]+)\s*\|\s*(\d+)\s*\|\s*([^\s|]+)\s*\|")
    acc: dict[str, list[tuple[int, str]]] = {}
    for line in _latest_registry().read_text(encoding="utf-8").splitlines():
        m = with_schema.match(line)
        if m:
            if m.group(1) != "bronze":
                continue
            table, position, column = m.group(2), m.group(3), m.group(4)
        else:
            m = plain.match(line)
            if not m:
                continue
            table, position, column = m.groups()
        acc.setdefault(table, []).append((int(position), column))
    return {t: [c for _, c in sorted(v)] for t, v in acc.items()}


def _contract(source: str) -> dict:
    return yaml.safe_load((_CONTRACTS / f"{source}.yml").read_text(encoding="utf-8"))


def _contract_tables(contract: dict) -> list[dict]:
    if "tables" in contract:
        return [t for t in contract["tables"] if "columns" in t]
    if "columns" in contract:
        name = contract.get("bronze_table", contract["source"]).split(".")[-1]
        return [{"name": name, "columns": contract["columns"]}]
    return []


def _physical(table: dict) -> tuple[str, list[str], tuple]:
    """(Bronze table, its leading discriminator columns, the values of this
    dataset) a contract table is stored in."""
    bronze = table.get("bronze", {})
    pairs = [
        (bronze[column], bronze[value])
        for column, value in DISCRIMINATOR_KEYS
        if bronze.get(column)
    ]
    return (
        bronze.get("table", table["name"]),
        [column for column, _ in pairs],
        tuple(value for _, value in pairs),
    )


def _genomics_sources() -> set[str]:
    """The source folders of genomics_bronze, read from the Bronze config."""
    return set(genomics_bronze_sources())


def _staged_tables() -> set[str]:
    sources = genomics_bronze_sources()
    return {f"{s}_{d}" for s, datasets in sources.items() for d in datasets}


def _energy_loaded_tables() -> set[str]:
    """`mastr_<dataset>` for every MaStR dataset the energy loader writes."""
    tree = ast.parse(_ENERGY_LOADER.read_text(encoding="utf-8"))
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            getattr(t, "id", None) == "MASTR_DATASETS" for t in node.targets
        ):
            return {f"mastr_{d}" for d in ast.literal_eval(node.value)}
    message = "MASTR_DATASETS not found in the energy Bronze loader"
    raise AssertionError(message)


@pytest.fixture(scope="module")
def registry() -> dict[str, list[str]]:
    return _registry()


@pytest.fixture(scope="module")
def merges() -> list[dict]:
    return yaml.safe_load(_MERGES.read_text(encoding="utf-8"))["merges"]


@pytest.fixture(scope="module")
def snapshot() -> dict[tuple[str, str], list[str]]:
    """(schema, table) -> columns in order, from the Bronze snapshot."""
    tables: dict[tuple[str, str], list[str]] = {}
    for line in _SNAPSHOT.read_text(encoding="utf-8").splitlines():
        cells = [c.strip() for c in line.strip("|").split("|")]
        if len(cells) == 6 and cells[0] in {"bronze", "genomics_bronze"}:
            tables.setdefault((cells[0], cells[1]), []).append(cells[3])
    return tables


@pytest.fixture(scope="module")
def doc() -> dict:
    return yaml.safe_load(_MAP_PATH.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def notebook_text() -> str:
    return _SHARED_CONFORMED.read_text(encoding="utf-8")


# --- energy and weather source contracts ------------------------------------


@pytest.mark.parametrize("source", ENERGY_WEATHER_SOURCES)
def test_contract_parses_and_names_the_source(source):
    contract = _contract(source)
    assert contract["source"] == source
    assert contract["source_system"] == source
    assert contract.get("localisation", {}).get("required") is True


@pytest.mark.parametrize("source", ENERGY_WEATHER_SOURCES)
def test_contract_tables_exist_in_bronze_registry(source, registry):
    for table in _contract_tables(_contract(source)):
        physical, _, _ = _physical(table)
        assert physical in registry, f"{physical} not in the Bronze snapshot"


@pytest.mark.parametrize("source", ENERGY_WEATHER_SOURCES)
def test_contract_columns_match_bronze_registry_order(source, registry):
    """An own table matches the snapshot column for column; a dataset of a
    shared table has its columns in that table (which holds the columns of
    every dataset, ordered by the first dataset that has each)."""
    for table in _contract_tables(_contract(source)):
        physical, discriminators, _ = _physical(table)
        got = [c["name"] for c in table["columns"]]
        stored = registry[physical]
        if discriminators:
            assert stored[: len(discriminators)] == discriminators, (
                f"{physical}: {discriminators} are not the first Bronze columns"
            )
            missing = sorted(set(got) - set(stored[len(discriminators) :]))
            assert not missing, f"{table['name']}: not in {physical}: {missing}"
            continue
        assert got == stored, (
            f"{table['name']}: contract columns diverge from the Bronze snapshot"
        )


@pytest.mark.parametrize("source", BRONZE_LAYOUT_SOURCES)
def test_shared_bronze_tables_have_one_value_per_dataset(source, registry):
    """Every logical dataset stored in a shared Bronze table has its own value."""
    seen: dict[str, dict[tuple, str]] = {}
    for table in _contract_tables(_contract(source)):
        physical, discriminators, value = _physical(table)
        assert physical in registry, f"{physical} not in the Bronze snapshot"
        if not discriminators:
            continue
        values = seen.setdefault(physical, {})
        assert value not in values, f"{physical}: value {value!r} used twice"
        values[value] = table["name"]
        assert registry[physical][: len(discriminators)] == discriminators
    assert seen, f"{source} declares no shared Bronze table"


@pytest.mark.parametrize("source", BRONZE_LAYOUT_SOURCES)
def test_shared_bronze_datasets_have_identical_columns(source):
    """Datasets told apart only by the inner discriminator (one part of a merged
    table, such as the P and W data of a Honda meter) have the same columns."""
    by_part: dict[tuple, list[list[str]]] = {}
    for table in _contract_tables(_contract(source)):
        physical, discriminators, value = _physical(table)
        if len(discriminators) > 1:
            by_part.setdefault((physical, value[0]), []).append(
                [c["name"] for c in table["columns"]]
            )
    for part, column_lists in by_part.items():
        assert all(cols == column_lists[0] for cols in column_lists), (
            f"{part}: datasets stored together have different columns"
        )


@pytest.mark.parametrize("source", ENERGY_WEATHER_SOURCES)
def test_every_column_has_a_logical_type(source):
    allowed = {
        "string",
        "integer",
        "int",
        "long",
        "double",
        "float",
        "decimal",
        "boolean",
        "date",
        "timestamp",
    }
    for table in _contract_tables(_contract(source)):
        for col in table["columns"]:
            assert col["type"] in allowed, (
                f"{table['name']}.{col['name']}: {col['type']}"
            )


@pytest.mark.parametrize("source", ENERGY_WEATHER_SOURCES)
def test_generated_schema_present_and_valid(source):
    jsonschema = pytest.importorskip("jsonschema")
    for table in _contract_tables(_contract(source)):
        path = _GENERATED / f"{table['name']}.schema.json"
        assert path.exists(), (
            f"missing generated schema for {table['name']} -- run "
            f"src/schemas/_generate_jsonschema.py"
        )
        schema = json.loads(path.read_text(encoding="utf-8"))
        jsonschema.Draft202012Validator.check_schema(schema)
        assert set(schema["properties"]) == {c["name"] for c in table["columns"]}


def test_generator_check_is_clean():
    pytest.importorskip("jsonschema")
    from src.schemas import _generate_jsonschema

    if not any(_GENERATED.glob("*.schema.json")):
        pytest.skip("generated schemas not built yet -- run _generate_jsonschema.py")
    assert _generate_jsonschema.generate(None, check=True) == 0, (
        "a generated schema is stale -- run src/schemas/_generate_jsonschema.py"
    )


@pytest.mark.parametrize("source", ENERGY_WEATHER_SOURCES)
def test_mapping_references_only_contract_tables(source):
    mapping = yaml.safe_load((_MAPPINGS / f"{source}.yml").read_text(encoding="utf-8"))
    assert mapping["source"] == source
    assert mapping["ecosystem"] == "energy"
    contract_tables = {t["name"] for t in _contract_tables(_contract(source))}
    for target in mapping.get("targets", []):
        for table in target.get("from_tables", []):
            assert table in contract_tables, (
                f"{source} mapping references {table}, absent from the contract"
            )


@pytest.mark.parametrize("source", ENERGY_WEATHER_SOURCES)
def test_mapping_has_business_name_layer(source):
    """The source -> business-meaning layer must be explicit in the mapping."""
    mapping = yaml.safe_load((_MAPPINGS / f"{source}.yml").read_text(encoding="utf-8"))
    assert "business_names" in mapping, f"{source} mapping lacks a business_names block"
    assert mapping.get("localisation", {}).get("required") is True


# --- bronze_merges.yml ------------------------------------------------------


def test_every_merge_names_a_schema_a_table_and_parts(merges):
    for merge in merges:
        assert merge["schema"] in {"bronze", "genomics_bronze"}, merge
        assert merge["table"], merge
        assert "discriminator" in merge, merge
        assert merge["parts"], merge
        if merge.get("append"):
            assert merge["kept"], merge


def test_a_table_and_a_part_appear_once(merges):
    tables = [(m["schema"], m["table"]) for m in merges]
    parts = [(m["schema"], p) for m in merges for p in m["parts"].values()]
    assert len(tables) == len(set(tables))
    assert len(parts) == len(set(parts))
    assert not set(parts) & {t for t, m in zip(tables, merges) if not m.get("append")}


def test_parts_are_loaded_or_staged_tables(merges, snapshot):
    staged = _staged_tables()
    loaded = _energy_loaded_tables()
    for merge in merges:
        for part in merge["parts"].values():
            if merge.get("at_load"):
                assert part in staged, part
            else:
                # a table of the snapshot, or one that the loader of its schema writes
                written = loaded if merge["schema"] == "bronze" else staged
                assert (merge["schema"], part) in snapshot or part in written, part


def test_an_appended_merge_lists_its_kept_values_as_parts(merges):
    for merge in merges:
        if merge.get("append") and merge["table"] != "mastr_code_lookup":
            assert set(merge["kept"]) <= set(merge["parts"]), merge["table"]


def test_a_replaced_value_is_a_part_of_an_appended_merge_and_not_kept(merges):
    for merge in merges:
        replaced = set(merge.get("replace", []))
        if replaced:
            assert merge.get("append"), merge["table"]
            assert replaced <= set(merge["parts"]), merge["table"]
            assert not replaced & set(merge["kept"]), merge["table"]


def test_a_merge_without_a_discriminator_is_built_at_load(merges):
    for merge in merges:
        if not merge["discriminator"]:
            assert merge.get("at_load"), merge


def test_dwd_values_are_the_own_value_columns_of_each_table(snapshot):
    tables = _semantic_namespace()["DWD_TABLES"]
    for table, meta in tables.items():
        own = [c for c in snapshot[("bronze", table)] if not _DWD_NON_VALUE.match(c)]
        assert sorted(meta["values"]) == sorted(own), table


# --- source_ecosystem_map.yml -----------------------------------------------


def test_file_exists_and_parses(doc):
    assert doc["version"] == 1
    assert "governance" in doc


def test_allowed_ecosystems_is_closed_vocabulary(doc):
    allowed = doc["allowed_ecosystems"]
    assert allowed == [
        "energy",
        "commerce",
        "genomics",
        "literature",
        "logistics",
    ], (
        "allowed_ecosystems must only grow via a governed change -- if this "
        "fails because a new value was added, confirm an architecture "
        "decision backs it."
    )


def test_every_mapping_uses_an_allowed_ecosystem(doc):
    allowed = set(doc["allowed_ecosystems"])
    for entry in doc["mappings"]:
        assert entry["ecosystem"] in allowed, entry


def test_every_source_maps_to_exactly_one_ecosystem(doc):
    sources = [entry["source_system"] for entry in doc["mappings"]]
    assert len(sources) == len(set(sources)), "duplicate source_system entries"


def test_expected_current_scope_sources_present(doc):
    sources = {entry["source_system"] for entry in doc["mappings"]}
    expected = {
        "smard",
        "dwd",
        "mastr",
        "power_plant_list",
        "redispatch",
        "honda_iot",
        "energy_charts",
        "era5",
        "entsoe_observatory",
        "rees46",
        "ga4",
        "eurostat",
        "vg250",
        "hillstrom",
        "asos_experiments",
        "openalex",
        "lade",
        "olist",
        "deutsche_bahn",
        "db_stations",
        "ais_inland_vessels",
        "freight_rail",
        "supply_chain",
        "inland_freight_hubs",
    } | _genomics_sources()
    assert sources == expected


def test_every_genomics_bronze_source_maps_to_genomics(doc):
    mapped = {
        e["source_system"]: e["ecosystem"]
        for e in doc["mappings"]
        if e["source_system"] in _genomics_sources()
    }
    assert set(mapped) == _genomics_sources()
    assert set(mapped.values()) == {"genomics"}


def test_current_scope_sources_map_to_the_expected_ecosystem(doc):
    expected_ecosystem = {
        "smard": "energy",
        "dwd": "energy",
        "mastr": "energy",
        "power_plant_list": "energy",
        "redispatch": "energy",
        "honda_iot": "energy",
        "energy_charts": "energy",
        "era5": "energy",
        "entsoe_observatory": "energy",
        "rees46": "commerce",
        "ga4": "commerce",
        "eurostat": "commerce",
        "vg250": "energy",
        "hillstrom": "commerce",
        "asos_experiments": "commerce",
        "openalex": "literature",
        **dict.fromkeys(
            (
                "lade",
                "olist",
                "deutsche_bahn",
                "db_stations",
                "ais_inland_vessels",
                "freight_rail",
                "supply_chain",
                "inland_freight_hubs",
            ),
            "logistics",
        ),
        **dict.fromkeys(_genomics_sources(), "genomics"),
    }
    for entry in doc["mappings"]:
        assert entry["ecosystem"] == expected_ecosystem[entry["source_system"]], entry


def test_historical_out_of_scope_sources_are_not_in_mappings(doc):
    historical = {e["source_system"] for e in doc["historical_out_of_scope"]}
    current = {e["source_system"] for e in doc["mappings"]}
    assert historical == {"ipinyou", "criteo_attribution", "kddcup2012_track2"}
    assert historical.isdisjoint(current), (
        "a historically out-of-scope source must not also appear in the live mappings"
    )


# --- cross-ecosystem join rules ---------------------------------------------


def test_conformed_and_energy_local_sets_are_disjoint():
    assert CONFORMED_DIMENSIONS.isdisjoint(ENERGY_LOCAL_DIMENSIONS)


def test_conformed_set_is_the_expected_closed_set():
    assert CONFORMED_DIMENSIONS == {
        "dim_date",
        "dim_time",
        "dim_geography",
        "dim_weather_context",
    }


def _join(mechanism, basis, *, right="mobility", left="energy", description=""):
    return validate_cross_ecosystem_join(
        JoinRequest(
            left_ecosystem=left,
            right_ecosystem=right,
            mechanism=mechanism,
            basis=basis,
            description=description,
        )
    )


def test_same_ecosystem_join_is_rejected_as_not_applicable():
    result = _join(JoinMechanism.CONFORMED_DIMENSION, "dim_date", right="energy")
    assert not result.allowed


def test_legitimate_conformed_dimension_join_is_allowed():
    assert _join(JoinMechanism.CONFORMED_DIMENSION, "dim_geography").allowed


def test_energy_local_dimension_is_not_a_legitimate_conformed_basis():
    assert not _join(JoinMechanism.CONFORMED_DIMENSION, "dim_customer").allowed


@pytest.mark.parametrize(
    "description",
    [
        "patient <-> energy customer by matching name and postcode",
        "vehicle owner <-> energy customer",
        "farm operator <-> retail customer",
        "hospital <-> advertiser",
        "charging-session user <-> commerce user",
        "assume it's the same person across both datasets",
        "same household inferred from shared address",
    ],
)
def test_named_identity_join_anti_patterns_are_rejected(description):
    result = _join(
        JoinMechanism.SHARED_AUTHORITATIVE_IDENTIFIER,
        "looks-like-a-match",
        right="healthcare",
        description=description,
    )
    assert not result.allowed


def test_shared_authoritative_identifier_join_is_allowed_when_named():
    basis = "AGS (official German administrative code)"
    assert _join(JoinMechanism.SHARED_AUTHORITATIVE_IDENTIFIER, basis).allowed


def test_unnamed_shared_authoritative_identifier_is_rejected():
    assert not _join(JoinMechanism.SHARED_AUTHORITATIVE_IDENTIFIER, "   ").allowed


def test_real_infrastructure_relationship_join_is_allowed_when_named():
    basis = (
        "grid connection point present in both an energy-asset register and a "
        "charging-point register"
    )
    assert _join(JoinMechanism.REAL_INFRASTRUCTURE_RELATIONSHIP, basis).allowed


# --- shared_conformed setup notebook ----------------------------------------


def test_notebook_creates_the_schema(notebook_text):
    assert "CREATE SCHEMA IF NOT EXISTS {FQ}" in notebook_text
    assert 'SCHEMA = "shared_conformed"' in notebook_text


@pytest.mark.parametrize("table", _CONFORMED_TABLES)
def test_notebook_defines_each_table(notebook_text, table):
    assert f"CREATE TABLE IF NOT EXISTS {{FQ}}.{table} (" in notebook_text


def test_structure_only_tables_are_not_populated(notebook_text):
    for table in ("geo_plz_gemeinde_xref", "dim_weather_context"):
        assert f'saveAsTable(f"{{FQ}}.{table}")' not in notebook_text


def _module_consts() -> dict:
    ns: dict = {}
    for node in ast.walk(ast.parse(_SHARED_CONFORMED.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
            name = node.targets[0].id
            if name in {"DATE_RANGE_START", "DATE_RANGE_END", "_BUNDESLAENDER"}:
                try:
                    ns[name] = ast.literal_eval(node.value)
                except ValueError:
                    if name in {"DATE_RANGE_START", "DATE_RANGE_END"}:
                        # datetime.date(y, m, d) call
                        args = [ast.literal_eval(a) for a in node.value.args]
                        ns[name] = dt.date(*args)
    return ns


def test_dim_date_range_covers_every_wave_history_window() -> None:
    consts = _module_consts()
    start, end = consts["DATE_RANGE_START"], consts["DATE_RANGE_END"]
    # First-wave and energy/weather-wave histories both start well after 2016.
    assert start <= dt.date(2016, 1, 1)
    assert end >= dt.date(2031, 12, 31)
    assert (end - start).days + 1 > 5000


def test_dim_geography_seed_is_nation_plus_sixteen_states() -> None:
    consts = _module_consts()
    bl = consts["_BUNDESLAENDER"]
    assert len(bl) == 16
    codes = [c for c, _, _ in bl]
    assert codes == [f"{i:02d}" for i in range(1, 17)]
    regions = {nuts for _, _, nuts in bl}
    assert len(regions) == 16
    assert all(re.fullmatch(r"DE[0-9A-G]", nuts) for nuts in regions)


# --- the Gold and analytics additions --------------------------------------------

# DWD station id -> the station name in the description file of the weather service
_DWD_STATION_NAMES = {
    "433": "Berlin-Tempelhof",
    "662": "Braunschweig",
    "691": "Bremen",
    "880": "Cottbus",
    "1048": "Dresden-Klotzsche",
    "1262": "München-Flughafen",
    "1270": "Erfurt-Weimar",
    "1303": "Essen-Bredeney",
    "1346": "Feldberg/Schwarzwald",
    "1420": "Frankfurt/Main",
    "1550": "Garmisch-Partenkirchen",
    "1684": "Görlitz",
    "1975": "Hamburg-Fuhlsbüttel",
    "2014": "Hannover",
    "2290": "Hohenpeißenberg",
    "2564": "Kiel-Holtenau",
    "2667": "Köln/Bonn",
    "2928": "Leipzig-Holzhausen",
    "3032": "List auf Sylt",
    "3126": "Magdeburg",
    "3631": "Norderney",
    "3668": "Nürnberg",
    "3987": "Potsdam",
    "4271": "Rostock-Warnemünde",
    "4336": "Saarbrücken-Ensheim",
    "4928": "Stuttgart (Schnarrenberg)",
    "5100": "Trier-Petrisberg",
    "5792": "Zugspitze",
}


def _analytics_rules() -> dict:
    path = REPO_ROOT / "src" / "schemas" / "mappings" / "analytics_rules.yml"
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def test_every_dwd_station_id_stands_beside_its_own_city() -> None:
    """The contract pairs ids and cities by position; the download list knows which
    station name belongs to a city."""
    stations = _contract("dwd")["conventions"]["station_set"]
    sources = yaml.safe_load(
        (REPO_ROOT / "scripts" / "download" / "sources.yml").read_text(encoding="utf-8")
    )
    name_of_city = next(
        block["dwd_stations"]
        for block in [sources, *[b for b in sources.values() if isinstance(b, dict)]]
        if "dwd_stations" in block
    )
    pairs = dict(zip(map(str, stations["ids"]), stations["cities"], strict=True))
    assert pairs.keys() == _DWD_STATION_NAMES.keys()
    for station_id, city in pairs.items():
        name = unicodedata.normalize("NFKD", _DWD_STATION_NAMES[station_id])
        name = name.encode("ascii", "ignore").decode()
        assert name.startswith(name_of_city[city].strip()), (station_id, city)


def test_the_p_value_coefficients_match_the_error_function(gold) -> None:
    coefficients = gold["ERFC_COEFFICIENTS"]
    for z_score in (0.0, 0.5, 1.96, 3.0, 6.0, 10.0):
        x = z_score / math.sqrt(2)
        t = 1 / (1 + x / 2)
        series = coefficients[-1]
        for coefficient in reversed(coefficients[:-1]):
            series = coefficient + t * series
        assert t * math.exp(series - x * x) == pytest.approx(math.erfc(x), rel=1e-6)


def test_every_ecosystem_has_an_analytics_schema(gold) -> None:
    text = _read(_GOLD / "00_gold_setup.py")
    for ecosystem, schema in gold["ANALYTICS_SCHEMAS"].items():
        assert schema == f"{ecosystem}_analytics"
        assert f"{ecosystem}_gold" in text or ecosystem == "genomics"


def test_the_rees46_funnel_has_no_cart_step() -> None:
    steps = _analytics_rules()["funnel_steps"]
    assert "cart" not in steps["rees46"]
    assert "cart" in steps["ga4"]


def test_the_solar_size_classes_rise_and_end_without_a_limit() -> None:
    limits = [entry["limit"] for entry in _analytics_rules()["solar_size_classes"]]
    assert limits[-1] is None
    assert limits[:-1] == sorted(limits[:-1])


def test_every_stress_kind_names_a_station_day_column() -> None:
    text = _read(_DB / "_common.py")
    for rule in _analytics_rules()["stress_kinds"].values():
        for column in (rule["value"], rule.get("complete", rule["value"])):
            name = re.sub(r"^(mean|min|max)(?=_air_)", "{statistic}", column)
            assert f'"{name}"' in text, column


def test_the_transport_and_trial_limits_are_plausible() -> None:
    rules = _analytics_rules()
    least, greatest = rules["train_plausible_delay_minutes"]
    assert least < 0 < rules["train_late_minutes"] < greatest
    assert rules["train_short_notice_minutes"] > 0
    assert rules["rail_minimum_month_carloads"] > 0
    assert 0 < rules["clinical_trial_significance_level"] < 1


def test_the_cross_ecosystem_values_are_plausible() -> None:
    rules = _analytics_rules()
    start, before = rules["state_day_start"], rules["state_day_station_before"]
    assert start < before
    assert 0.5 < rules["state_stress_percentile"] < 1
    assert rules["home_unit_maximum_kw"] == 30
    assert rules["register_late_months"] > 0
    least, greatest = rules["accident_plausible_temperature_fahrenheit"]
    assert least < 32 < greatest
    first, last = rules["olist_order_days"]
    assert first < last


def test_the_us_goods_flow_rules_count_a_carload_once() -> None:
    rules = _analytics_rules()["us_goods_flow"]
    assert rules["rail"]["traffic_type"] == "Originated"
    for name, rule in rules["monthly"].items():
        assert re.fullmatch(r"[a-z_]+", name)
        assert set(rule) == {"metric", "segment"}


def test_the_state_marts_use_only_stations_that_are_there_from_the_start() -> None:
    text = _read(_ANALYTICS / "logistics" / "02_cross_ecosystem_marts.py")
    assert 'F.min("local_date").alias("_first_day")' in text
    assert 'RULES["state_day_station_before"]' in text


def test_every_rail_cause_letter_has_its_own_group() -> None:
    path = _ANALYTICS / "logistics" / "01_transport_and_literature_marts.py"
    groups = next(
        ast.literal_eval(node.value)
        for node in ast.parse(_read(path)).body
        if isinstance(node, ast.Assign)
        and getattr(node.targets[0], "id", "") == "RAIL_CAUSE_GROUPS"
    )
    assert set(groups) == set("EHMST")
    assert len(set(groups.values())) == len(groups)


def test_every_brazilian_state_has_a_weather_city() -> None:
    tree = ast.parse(_read(_GOLD / "logistics" / "01_logistics.py"))
    cities = next(
        ast.literal_eval(node.value)
        for node in tree.body
        if isinstance(node, ast.Assign) and node.targets[0].id == "STATE_WEATHER_CITIES"
    )
    assert len(cities) == len(set(cities.values())) == 27


def test_every_policy_event_has_a_date_and_a_source() -> None:
    path = REPO_ROOT / "src" / "schemas" / "reference" / "policy_events.yml"
    events = yaml.safe_load(path.read_text(encoding="utf-8"))["events"]
    assert len({event["event_key"] for event in events}) == len(events)
    for event in events:
        assert isinstance(event["effective_date"], dt.date)
        assert event["source_url"].startswith("https://")


# --- one name and one import in the shared libraries ---------------------------------

_LIBRARIES = (_DB / "_common.py", _ML / "_ml_lib.py", _MODELS / "_model_lib.py")
_LIBRARY_RUN = re.compile(
    r"^# MAGIC %run \S*(_common|_ml_lib|_model_lib)\s*$", re.MULTILINE
)
_IMPORT_NOTEBOOKS = [p for p in _notebooks(_DB) if _LIBRARY_RUN.search(_read(p))]


def _top_level_names(tree):
    """The functions, classes and constants that a file defines at its top level."""
    names = set()
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            names.add(node.name)
        elif isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            names |= {
                n.id
                for t in targets
                for n in ast.walk(t)
                if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)
            }
    return names


def _import_nodes(nodes):
    return [n for n in nodes if isinstance(n, (ast.Import, ast.ImportFrom))]


def _imported(nodes):
    """(imported thing, name it gets) of each import."""
    found = []
    for node in _import_nodes(nodes):
        source = f"{node.module}." if isinstance(node, ast.ImportFrom) else ""
        found += [(source + a.name, a.asname or a.name) for a in node.names]
    return found


def _library_chain(name):
    """The libraries that a notebook gets when it runs the library `name`."""
    stems = [p.stem for p in _LIBRARIES]
    return _LIBRARIES[: stems.index(name) + 1]


def test_no_two_shared_libraries_define_the_same_name():
    """All libraries share one namespace: the later definition would replace the
    earlier one for every caller."""
    owner, repeated = {}, []
    for path in _LIBRARIES:
        for name in sorted(_top_level_names(ast.parse(_read(path)))):
            if name in owner:
                repeated.append(f"{name}: {owner[name]} and {path.name}")
            owner[name] = path.name
    assert not repeated, repeated


def test_the_shared_libraries_import_once_and_at_the_top():
    things, names = [], []
    for path in _LIBRARIES:
        tree = ast.parse(_read(path))
        top = _import_nodes(tree.body)
        inner = [n.lineno for n in _import_nodes(ast.walk(tree)) if n not in top]
        assert not inner, f"{path.name}: import inside a function, lines {inner}"
        first = min(
            n.lineno
            for n in tree.body
            if isinstance(n, (ast.FunctionDef, ast.ClassDef))
        )
        late = [n.lineno for n in top if n.lineno > first]
        assert not late, f"{path.name}: import after a definition, lines {late}"
        for thing, name in _imported(top):
            things.append(thing)
            names.append(name)
    assert len(things) == len(set(things)), sorted(things)
    assert len(names) == len(set(names)), sorted(names)


@pytest.mark.parametrize("path", _IMPORT_NOTEBOOKS, ids=_name)
def test_a_notebook_imports_once_in_its_first_cell_and_repeats_no_library(path):
    """The imports stand in the first code cell after the `%run` of the library, and
    none of them is already there from the library."""
    text = _read(path)
    run = list(_LIBRARY_RUN.finditer(text))[-1]
    cells = [ast.parse(c) for c in text[run.end() :].split("# COMMAND ----------")]
    code = [c for c in cells if c.body]
    late = [n.lineno for c in code[1:] for n in _import_nodes(ast.walk(c))]
    assert not late, f"{len(late)} import(s) after the first code cell"
    own = _imported(code[0].body) if code else []
    held = [
        pair
        for library in _library_chain(run.group(1))
        for pair in _imported(ast.parse(_read(library)).body)
    ]
    things, names = {t for t, _ in held}, {n for _, n in held}
    repeated = [f"{t} as {n}" for t, n in own if t in things or n in names]
    assert not repeated, repeated


def test_the_earth_radius_is_written_once():
    holders = [p.name for p in _py(_DB) if re.search(r"\b637\d(\.\d+)?\b", _read(p))]
    assert holders == ["_common.py"]
    assert "EARTH_RADIUS_KM = 6371.0088" in _read(_DB / "_common.py")
