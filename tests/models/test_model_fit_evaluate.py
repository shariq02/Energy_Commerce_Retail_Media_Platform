"""Unit tests for the fit and evaluation libraries in `databricks/models/_model_lib.py`.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: November 2026

Loaded through `tests/_notebook_loader.py`. The shared library (tasks, tables, folds,
findings text and flags, skip rule), the known-answer metrics, the baselines and the
other fit helpers, the candidate guard (time limit, stack print and the recorded
outcome of a slow candidate, with fake record functions), the evaluation (resampling,
scoring per paradigm, flag rules, findings text, partition integrity), the all-rows
path (the size rule, the Spark settings, the encoder figures, the structure of the Spark
runner) and the long notebooks (a lost session, a continued task, the override lists, the
run times; the session is a small fake). No Spark session and no stored model is used.
"""

from __future__ import annotations

import datetime as dt
import math
import os
import re
import signal
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from tests._notebook_loader import load_model_common, load_model_libs

pytestmark = [pytest.mark.unit]


@pytest.fixture(scope="module")
def lib():
    return load_model_libs()


@pytest.fixture(scope="module")
def c():
    return load_model_common()


class _FakeSession:
    """A Spark session that answers until it is closed."""

    def __init__(self):
        self.open = True
        self.settings = {}
        self.conf = SimpleNamespace(set=self.settings.__setitem__)

    def sql(self, _query):
        if not self.open:
            raise ConnectionError("closed")
        return SimpleNamespace(collect=list)

    def stop(self):
        self.open = False


@pytest.fixture
def recorded(lib, monkeypatch):
    rows = []
    monkeypatch.setitem(lib, "spark", _FakeSession())
    monkeypatch.setitem(lib, "missing_libraries", lambda requires: [])
    monkeypatch.setitem(lib, "record_result", lambda *args: rows.append(args))
    monkeypatch.setitem(lib, "log_candidate_to_mlflow", lambda *args: ("run-1", "ok"))
    return rows


def _candidate_context():
    return SimpleNamespace(task_id="task.one", fingerprint=lambda: "fp")


# --- limit by family --------------------------------------------------------------


def test_other_families_get_the_default_limit(lib):
    assert lib["candidate_limit"]("tabular") == 1200
    assert lib["candidate_limit"]("sequence") == 1200


# --- the guard --------------------------------------------------------------------


def test_a_wait_over_the_limit_raises_a_timeout_with_the_label(lib):
    started = time.time()
    with (
        pytest.raises(TimeoutError, match="slow one: timeout after 1 s"),
        lib["candidate_guard"]("slow one", 1, stack_seconds=0),
    ):
        time.sleep(10)
    assert time.time() - started < 5


def test_a_fast_candidate_passes_and_leaves_no_alarm_behind(lib):
    has_alarm = hasattr(signal, "SIGALRM")
    before = signal.getsignal(signal.SIGALRM) if has_alarm else None
    with lib["candidate_guard"]("fast one", 5, stack_seconds=0):
        value = 1 + 1
    assert value == 2
    if has_alarm:
        assert signal.alarm(0) == 0
        assert signal.getsignal(signal.SIGALRM) == before
    else:
        assert not [t for t in threading.enumerate() if isinstance(t, threading.Timer)]


def test_the_stack_of_a_waiting_candidate_is_printed(lib, capsys):
    with lib["candidate_guard"]("waiting one", 5, stack_seconds=0.2):
        time.sleep(0.8)
    out = capsys.readouterr().out
    assert "STACK waiting one after" in out
    assert "sleep" in out


# --- the Spark session check --------------------------------------------------------


def _closed_session(query):
    raise ConnectionError("closed")


def test_an_open_session_passes_the_check(lib, monkeypatch):
    queries = []

    def sql(query):
        queries.append(query)
        return SimpleNamespace(collect=list)

    monkeypatch.setitem(lib, "spark", SimpleNamespace(sql=sql))
    lib["require_spark_session"]("task.one")
    assert queries == ["SELECT 1"]


def test_a_closed_session_stops_the_task_loop_before_the_first_task(lib, monkeypatch):
    started = []
    monkeypatch.setitem(lib, "spark", SimpleNamespace(sql=_closed_session))
    monkeypatch.setitem(
        lib, "default_task_ids", lambda ecosystems=(): ["task.one", "task.two"]
    )
    monkeypatch.setitem(
        lib, "score_default_request", lambda task_id, rid: started.append(task_id)
    )
    with pytest.raises(RuntimeError, match=r"before task\.one \(ConnectionError\)"):
        lib["score_default_requests"]("run-1")
    assert started == []


def test_no_ecosystem_given_covers_all_ecosystems(lib):
    assert lib["request_ecosystems"]() == tuple(lib["ECOSYSTEMS"])
    assert lib["request_ecosystems"](()) == tuple(lib["ECOSYSTEMS"])


def test_a_given_ecosystem_is_the_only_one_and_a_wrong_name_stops(lib):
    assert lib["request_ecosystems"](("energy",)) == ("energy",)
    with pytest.raises(ValueError, match=r"unknown ecosystem \['energi'\]"):
        lib["request_ecosystems"](("energy", "energi"))


def test_the_default_task_ids_follow_the_ecosystems_given(lib, monkeypatch):
    asked = []

    def entries(eco):
        asked.append(eco)
        return [{"task_id": f"{eco}.task"}]

    monkeypatch.setitem(lib, "operate_entries", entries)
    monkeypatch.setitem(
        lib, "EVAL_TASKS", {f"{e}.task": {"kind": "tabular"} for e in lib["ECOSYSTEMS"]}
    )
    assert lib["default_task_ids"](("commerce",)) == ["commerce.task"]
    assert asked == ["commerce"]
    asked.clear()
    assert len(lib["default_task_ids"]()) == len(lib["ECOSYSTEMS"])
    assert asked == list(lib["ECOSYSTEMS"])


def test_score_request_findings_show_no_row_key_for_three_ecosystems(lib):
    assert lib["FINDINGS_COUNT_ONLY"] == {
        "scoring_requests": ("commerce", "genomics", "literature")
    }
    assert "row_key" not in lib["FINDINGS_COUNT_COLUMNS"]


# --- stage times ------------------------------------------------------------------


def test_a_stage_prints_its_start_and_its_time(lib, capsys):
    with lib["timed_stage"]("load weights"):
        pass
    out = capsys.readouterr().out
    assert ".. load weights\n" in out
    assert ".. load weights: done in" in out


def test_a_failing_stage_prints_that_it_failed(lib, capsys):
    with (
        pytest.raises(ValueError, match="boom"),
        lib["timed_stage"]("fit rows"),
    ):
        raise ValueError("boom")
    assert ".. fit rows: failed after" in capsys.readouterr().out


# --- the runner records a timeout and goes on ---------------------------------------


def test_a_candidate_over_the_limit_is_recorded_as_failed_with_the_timeout(
    lib, recorded, capsys
):
    def slow():
        time.sleep(10)

    result = lib["run_candidate"](
        _candidate_context(), "slow_model", "tabular", slow, limit_seconds=1
    )
    assert result is None
    assert len(recorded) == 1
    row = recorded[0]
    assert row[1] == "slow_model" and row[4] == "failed"
    assert "TimeoutError" in row[7] and "timeout after 1 s" in row[7]
    out = capsys.readouterr().out
    assert "START slow_model [tabular] task=task.one limit=1 s" in out
    assert "FAIL slow_model" in out


def test_a_candidate_inside_the_limit_is_recorded_as_ok(lib, recorded):
    def fast():
        return object(), {"pr_auc": 0.5}, 7

    metrics = lib["run_candidate"](
        _candidate_context(), "fast_model", "tabular", fast, limit_seconds=5
    )
    assert metrics == {"pr_auc": 0.5}
    assert [row[4] for row in recorded] == ["ok"]
    assert "fingerprint=fp" in recorded[0][7]


# --- the long notebooks: a lost session and a continued task --------------------------


@pytest.fixture
def long_run(lib, monkeypatch):
    """The result rows, the fits and the new sessions of a notebook run on fakes."""
    run = SimpleNamespace(rows=[], fits=[], opened=[], flushed=[], replaceable=True)

    def new_session():
        session = _FakeSession()
        session.open = run.replaceable
        run.opened.append(session)
        return session

    def record(ctx, name, family, stage, status, metrics, n_rows, detail, *rest):
        run.rows.append(
            {
                "model_name": name,
                "stage": stage,
                "status": status,
                "artifact_status": rest[1],
                "frozen_delta_version": ctx.frozen_version,
                "detail": detail,
                "metric": "mae",
                "value": metrics.get("mae"),
            }
        )
        ctx.summary.append((name, stage, status, metrics.get("mae")))

    def interrupted(ctx, table):
        names = lib["_SESSION"]["saved"] if ctx.redo else None
        kept = lib["reusable_models"](
            run.rows, ctx.frozen_version, ctx.fingerprint(), names
        )
        run.rows[:] = [r for r in run.rows if r["model_name"] in kept]
        return kept

    counts = {"replaced": 0, "at_task": 0, "at_attempt": 0, "finished": 0}
    monkeypatch.setitem(lib, "_SESSION", {**counts, "saved": set()})
    monkeypatch.setitem(lib, "RUN_TIMES", [])
    monkeypatch.setitem(lib, "KEPT_MODELS", [])
    monkeypatch.setitem(lib, "spark", _FakeSession())
    monkeypatch.setitem(lib, "_new_spark_session", new_session)
    monkeypatch.setitem(lib, "flush_log_batch", lambda: run.flushed.append(True))
    monkeypatch.setitem(lib, "record_result", record)
    monkeypatch.setitem(lib, "interrupted_models", interrupted)
    monkeypatch.setitem(lib, "record_task_context", lambda *args, **kw: None)
    monkeypatch.setitem(lib, "check", lambda *args, **kw: None)
    monkeypatch.setitem(lib, "log_candidate_to_mlflow", lambda *args: ("run-1", "ok"))
    return run


def _training(lib, run, models, lost=(), outlived=(), fingerprint="fp", redo=False):
    """A task with a baseline and these models. The session ends in the fit of a model
    of `lost`, once per entry; a model of `outlived` is fitted all the same."""
    lost = list(lost)

    def one():
        ctx = SimpleNamespace(
            task_id="task.one",
            ecosystem="energy",
            smoke=False,
            frozen_version=1,
            primary_metric="mae",
            summary=[],
            redo=redo,
            component="c",
            rid="r",
            fingerprint=lambda: fingerprint,
        )

        def fit(name):
            run.fits.append(name)
            if name in outlived:
                lib["spark"].open = False
            if name in lost:
                lost.remove(name)
                lib["spark"].open = False
                raise ConnectionError("cluster terminated")
            return object(), {"mae": 1.0}, 5

        lib["start_task"](ctx)
        for name in ("base", *models):
            stage = "baseline" if name == "base" else "candidate"
            lib["run_candidate"](
                ctx, name, "tabular", lambda name=name: fit(name), stage=stage
            )
        lib["finish_task"](ctx)
        return "trained"

    return one


def _stored(run):
    return sorted((r["model_name"], r["status"]) for r in run.rows)


def test_a_task_continues_with_its_missing_models_in_a_new_session(lib, long_run):
    one = _training(lib, long_run, ("a", "b", "c"), lost=("b",))
    assert lib["run_saved"]("task.one", one) is None
    assert long_run.fits == ["base", "a", "b", "base", "b", "c"]
    assert _stored(long_run) == [(n, "ok") for n in ("a", "b", "base", "c")]
    assert len(long_run.opened) == 1
    assert lib["spark"] is long_run.opened[0]
    assert lib["spark"].settings == {"spark.sql.session.timeZone": "UTC"}
    assert lib["KEPT_MODELS"] == ["task.one (a)"]
    assert long_run.flushed == [True]


def test_a_fit_that_outlives_the_session_is_stored_without_a_new_fit(lib, long_run):
    one = _training(lib, long_run, ("a", "b"), outlived=("a",))
    assert lib["run_saved"]("task.one", one) is None
    assert long_run.fits == ["base", "a", "b"]
    assert _stored(long_run) == [(n, "ok") for n in ("a", "b", "base")]
    assert len(long_run.opened) == 1


def test_an_open_session_is_not_replaced(lib, long_run):
    assert lib["run_saved"]("task.one", _training(lib, long_run, ("a",))) is None
    assert long_run.opened == []


def test_the_second_loss_in_one_task_fails_it_and_the_next_task_runs(lib, long_run):
    one = _training(lib, long_run, ("a",), lost=("a", "a"))
    error = lib["run_saved"]("task.one", one)
    assert "ended twice" in error and "cluster terminated" in error
    assert ("a", "failed") not in _stored(long_run)
    assert lib["run_saved"]("task.two", lambda: "trained") is None
    assert len(long_run.opened) == 2


def test_without_a_new_session_the_notebook_stops_and_a_later_run_continues(
    lib, long_run
):
    assert lib["run_saved"]("task.zero", lambda: "trained") is None
    long_run.replaceable = False
    one = _training(lib, long_run, ("a", "b"), lost=("b",))
    with pytest.raises(lib["SparkSessionStop"], match=r"1 task\(s\).*with task\.one"):
        lib["run_saved"]("task.one", one)
    assert len(long_run.opened) == 2
    assert _stored(long_run) == [("a", "ok"), ("base", "ok")]
    lib["spark"] = _FakeSession()
    long_run.fits.clear()
    assert lib["run_saved"]("task.one", one) is None
    assert long_run.fits == ["base", "b"]


def test_an_ended_session_that_the_builder_returns_is_closed_first(
    lib, long_run, monkeypatch
):
    ended = lib["spark"]
    ended.open = False
    ended.stopped = False

    def stop():
        ended.stopped = True

    ended.stop = stop
    monkeypatch.setitem(
        lib,
        "_new_spark_session",
        lambda: _FakeSession() if ended.stopped else ended,
    )
    lib["ensure_spark_session"]("task.one")
    assert lib["spark"] is not ended
    assert lib["_SESSION"]["replaced"] == 1


def test_changed_settings_train_every_model_again(lib, long_run):
    lib["run_saved"]("task.one", _training(lib, long_run, ("a", "b")))
    long_run.fits.clear()
    changed = _training(lib, long_run, ("a", "b"), fingerprint="new")
    assert lib["run_saved"]("task.one", changed) is None
    assert long_run.fits == ["base", "a", "b"]


def test_a_named_task_trains_from_the_beginning_and_keeps_its_own_models(lib, long_run):
    lib["run_saved"]("task.one", _training(lib, long_run, ("a", "b")))
    long_run.fits.clear()
    one = _training(lib, long_run, ("a", "b"), lost=("b",), redo=True)
    assert lib["run_saved"]("task.one", one) is None
    assert long_run.fits == ["base", "a", "b", "base", "b"]


@pytest.mark.parametrize(
    "change",
    [
        {"stage": "baseline"},
        {"status": "failed"},
        {"artifact_status": "none"},
        {"frozen_delta_version": 2},
        {"detail": "seconds=1.0"},
        {"detail": None},
    ],
)
def test_only_a_complete_model_with_the_same_inputs_is_kept(c, change):
    row = {
        "model_name": "a",
        "stage": "candidate",
        "status": "ok",
        "artifact_status": "ok",
        "frozen_delta_version": 1,
        "detail": "seconds=1.0; fingerprint=fp",
        "metric": "mae",
        "value": 1.0,
    }
    assert c["reusable_models"]([row], 1, "fp") == {"a": {"mae": 1.0}}
    assert c["reusable_models"]([row], 1, "fp", names=set()) == {}
    assert c["reusable_models"]([{**row, **change}], 1, "fp") == {}


def _registered(task_id, version=1):
    return {
        "task_id": task_id,
        "model_name": "m",
        "role": "selected",
        "version": version,
        "lifecycle_status": "registered",
        "validation_value": 1.0,
    }


def _checked(entry, processor="cpu", status="passed"):
    return {
        "task_id": entry["task_id"],
        "model_name": entry["model_name"],
        "role": entry["role"],
        "registry_version": entry["version"],
        "processor_type": processor,
        "reload_status": "ok",
        "rescore_status": "matched",
        "gap_relative": 0.0,
        "status": status,
    }


@pytest.fixture
def registry(lib, long_run, monkeypatch):
    """Two registered models, their stored checks and the checks that ran."""
    ids = [t["task_id"] for t in lib["TASKS"] if t["ecosystem"] == "energy"][:2]
    reg = SimpleNamespace(
        ids=ids,
        entries=[_registered(i) for i in ids],
        checks=[],
        calls=[],
        lost=[],
        deleted=[],
    )

    def reproduce(task_id, entries, rid):
        reg.calls.append(task_id)
        if task_id in reg.lost:
            reg.lost.remove(task_id)
            lib["spark"].open = False
            raise ConnectionError("cluster terminated")
        return [_checked(e) for e in entries]

    env = {"processor_type": "cpu", "python_version": "3", "library_versions": "{}"}
    monkeypatch.setitem(lib, "registry_rows", lambda eco: reg.entries)
    monkeypatch.setitem(lib, "check_rows", lambda eco: list(reg.checks))
    monkeypatch.setitem(lib, "environment_record", lambda: env)
    monkeypatch.setitem(lib, "reproduce_task", reproduce)
    monkeypatch.setitem(lib, "record_checks", lambda eco, rows: reg.checks.extend(rows))
    monkeypatch.setitem(
        lib, "delete_model_rows", lambda table, eco, where: reg.deleted.append(where)
    )
    return reg


def test_the_checks_of_a_task_are_stored_before_the_next_task(lib, registry, long_run):
    first, second = registry.ids
    registry.lost = [second]
    long_run.replaceable = False
    with pytest.raises(lib["SparkSessionStop"]):
        lib["reproduce_ecosystem"]("energy", "r1")
    assert [c["task_id"] for c in registry.checks] == [first]
    lib["spark"] = _FakeSession()
    registry.calls.clear()
    rows = lib["reproduce_ecosystem"]("energy", "r2")
    assert registry.calls == [second]
    assert [r["task_id"] for r in rows] == [first, second]


def test_a_check_continues_after_a_lost_session(lib, registry):
    first, second = registry.ids
    registry.lost = [second]
    rows = lib["reproduce_ecosystem"]("energy", "r1")
    assert registry.calls == [first, second, second]
    assert {r["status"] for r in rows} == {"passed"}


def test_a_passed_check_runs_again_when_it_is_named_or_its_version_changed(
    lib, registry
):
    first, second = registry.ids
    registry.checks = [_checked(e) for e in registry.entries]
    assert len(lib["reproduce_ecosystem"]("energy", "r1")) == 2
    assert registry.calls == []
    lib["reproduce_ecosystem"]("energy", "r2", (first,))
    assert registry.calls == [first]
    registry.calls.clear()
    registry.entries = [_registered(first), _registered(second, version=2)]
    lib["reproduce_ecosystem"]("energy", "r3")
    assert registry.calls == [second]


def test_a_failed_or_other_processor_check_is_not_kept(lib, registry):
    one, two = registry.entries
    registry.checks = [_checked(one, status="failed"), _checked(two, processor="arm")]
    lib["reproduce_ecosystem"]("energy", "r1")
    assert registry.calls == registry.ids
    assert registry.deleted == []


def test_the_checks_of_an_entry_that_is_not_registered_are_removed(lib, registry):
    registry.checks = [_checked(_registered("gone.task"))]
    lib["reproduce_ecosystem"]("energy", "r1")
    entry = "(task_id = 'gone.task' AND model_name = 'm' AND role = 'selected')"
    assert registry.deleted == [f"processor_type = 'cpu' AND ({entry})"]


def test_the_operate_step_continues_and_reads_the_override_list(
    lib, long_run, monkeypatch
):
    ids = [t["task_id"] for t in lib["TASKS"] if t["ecosystem"] == "energy"][:3]
    lost, calls = [ids[1]], []

    def profile(entry, rid, spec, redo):
        calls.append((entry["task_id"], redo))
        if entry["task_id"] in lost:
            lost.remove(entry["task_id"])
            lib["spark"].open = False
            raise ConnectionError("cluster terminated")
        if entry["task_id"] == ids[2]:
            raise ValueError("bad frame")
        return {"rows": 1}

    empty = SimpleNamespace(collect=list)
    entries = [{"task_id": i, "model_name": "m"} for i in ids]
    monkeypatch.setitem(lib, "read_model", lambda table, ecosystem: empty)
    monkeypatch.setitem(lib, "operate_spec_from_rows", lambda rows: {})
    monkeypatch.setitem(lib, "operate_entries", lambda eco: entries)
    monkeypatch.setitem(lib, "profile_entry", profile)
    failed = lib["operate_ecosystem"]("energy", "r1", "profile", (ids[0],))
    assert failed == [(ids[2], "ValueError: bad frame")]
    assert sorted(calls) == sorted(
        [(ids[0], True), (ids[1], False), (ids[1], False), (ids[2], False)]
    )


# --- the long notebooks: override lists and run times ----------------------------------


def test_an_override_list_names_a_dataset_a_task_or_everything(c):
    task = "train_arrival_delay.minutes"
    other = "train_arrival_delay.delay"
    assert not c["redo_task"](task, ())
    assert c["redo_task"](task, ("train_arrival_delay",))
    assert c["redo_task"](other, ("train_arrival_delay",))
    assert c["redo_task"](task, (task,)) and not c["redo_task"](other, (task,))
    assert c["redo_task"](task, ("all",))
    for names in ((), ("train_arrival_delay",), (task,), ("all",)):
        c["check_redo_names"]("RETRAIN", names, c["TASKS"])


def test_a_wrong_override_list_stops_the_notebook_and_shows_the_name(c):
    with pytest.raises(RuntimeError, match=r"RETRAIN names no known .*'train_arival'"):
        c["check_redo_names"]("RETRAIN", ("train_arival",), c["TASKS"])
    with pytest.raises(TypeError, match="RETRAIN must be a tuple"):
        c["check_redo_names"]("RETRAIN", "train_arrival_delay", c["TASKS"])


def test_the_run_times_name_the_cells_their_tasks_and_the_total(lib, long_run, capsys):
    assert lib["run_time_text"](3725) == "1:02:05"
    with lib["timed_cell"]("Survival tasks"):
        lib["run_saved"]("task.one", lambda: "trained")
        lib["run_saved"]("task.two", lambda: "skipped")
    assert "RUN TIME" not in capsys.readouterr().out
    with lib["timed_cell"]("Merge", last=True):
        pass
    out = capsys.readouterr().out.splitlines()
    first = out.index("RUN TIME (h:mm:ss)") + 1
    shown = [line.split("  ")[-1] for line in out[first:]]
    assert shown == [
        "Survival tasks (done)",
        "task.one (trained)",
        "task.two (skipped)",
        "Merge (done)",
        "TOTAL since the start of the model library",
    ]


def test_a_failed_cell_prints_the_run_times(lib, long_run, capsys):
    with pytest.raises(ValueError, match="boom"), lib["timed_cell"]("Guards"):
        raise ValueError("boom")
    out = capsys.readouterr().out
    assert "Guards (failed)" in out
    assert "TOTAL since the start" in out


def test_combined_notes_keep_the_lines_of_every_note(c):
    notes = c["combined_notes"]({"energy": ["a"]}, {"energy": ["b"], "commerce": ["c"]})
    assert notes == {"energy": ["a", "b"], "commerce": ["c"]}


# --- the shared library -----------------------------------------------------------


def test_select_features_prefers_the_fitted_replacement(c):
    roles = {"a": "feature", "b": "feature", "k": "key", "t": "target", "f": "flag"}
    cols = ["a", "a_imputed", "a_is_missing", "b", "k", "t", "f", "ident"]
    out = c["select_features"](roles, cols)
    assert out == ["a_imputed", "a_is_missing", "b"]
    assert c["select_features"](roles, cols, id_features=["ident"])[-1] == "ident"
    assert "b" not in c["select_features"](roles, cols, drop=["b"])


def test_select_features_ignores_contract_columns_the_frame_lacks(c):
    assert c["select_features"]({"x": "feature"}, ["y"]) == []


def test_feature_encoder_handles_numbers_bools_text_and_dates(c):
    frame = pd.DataFrame(
        {
            "x": [1.0, 2.0, None, 4.0],
            "b": [True, False, True, False],
            "c": ["u", "v", "u", "w"],
            "d": [dt.date(1970, 1, 2)] * 4,
        }
    )
    enc = c["FeatureEncoder"](["x", "b", "c", "d"]).fit(frame)
    mat = enc.transform(frame)
    assert mat.shape == (4, 4)
    assert list(mat[:, 1]) == [1.0, 0.0, 1.0, 0.0]
    assert list(mat[:, 3]) == [1.0] * 4
    assert mat[0, 2] == mat[2, 2] == 0.0
    assert np.isnan(mat[2, 0])
    assert not np.isnan(enc.transform(frame, fill=True)).any()
    unseen = enc.transform(
        pd.DataFrame({"x": [1], "b": [True], "c": ["zzz"], "d": [dt.date(1970, 1, 2)]})
    )
    assert np.isnan(unseen[0, 2])


def test_rolling_folds_train_on_earlier_rows_only(c):
    frame = pd.DataFrame(
        {
            "partition": ["train"] * 6 + ["validation"],
            "fold_id": [np.nan, np.nan, 0, 0, 1, 1, np.nan],
        }
    )
    folds = c["fold_splits"](frame, "rolling")
    assert len(folds) == 2
    tr0, va0 = folds[0]
    assert tr0.tolist() == [True, True, False, False, False, False, False]
    assert va0.tolist() == [False, False, True, True, False, False, False]
    tr1, _ = folds[1]
    assert tr1.tolist() == [True, True, True, True, False, False, False]


def test_grouped_folds_train_on_the_other_folds(c):
    frame = pd.DataFrame({"partition": ["train"] * 6, "fold_id": [0, 0, 1, 1, 2, 2]})
    folds = c["fold_splits"](frame, "grouped")
    tr, va = folds[0]
    assert va.tolist() == [True, True, False, False, False, False]
    assert tr.tolist() == [False, False, True, True, True, True]


def test_no_folds_when_the_mode_is_none(c):
    frame = pd.DataFrame({"partition": ["train"], "fold_id": [0]})
    assert c["fold_splits"](frame, "none") == []


def test_pick_params_follows_the_mean_fold_score(c):
    grid = [{"a": 1}, {"a": 2}]
    folds = [(None, None)]

    def score(params, tr, va):
        return float(params["a"])

    assert c["pick_params"](grid, folds, score) == {"a": 1}
    assert c["pick_params"](grid, folds, score, lower_is_better=False) == {"a": 2}
    assert c["pick_params"](grid, [], score) == {"a": 1}


def test_only_train_and_validation_may_be_read(c):
    c["assert_no_test_partition"](("train", "validation"))
    with pytest.raises(RuntimeError):
        c["assert_no_test_partition"](("train", "test"))


def test_task_file_is_complete(c):
    tasks = c["TASKS"]
    assert len(tasks) == 84
    assert len({t["task_id"] for t in tasks}) == 84
    by_ecosystem = {e: sum(t["ecosystem"] == e for t in tasks) for e in c["ECOSYSTEMS"]}
    assert by_ecosystem == {
        "energy": 21,
        "commerce": 11,
        "genomics": 25,
        "logistics": 26,
        "literature": 1,
    }
    runners = load_model_libs()["RUNNERS"]
    for t in tasks:
        assert t["ecosystem"] in c["MODEL_SCHEMAS"]
        assert t["runner"] in runners, t["task_id"]


# tasks that share a dataset with another task, or learn a policy from logged rows: their
# target is not the target of the dataset
_OWN_TARGET = {
    "price_quarter_hour.negative_price",
    "train_arrival_delay.minutes",
    "vessel_next_position.north",
    "germany_state_day.home_units",
    "germany_state_day.home_units_own_data",
    "germany_state_day.stress_day",
    "germany_state_day.stress_day_own_data",
    "brazil_state_day.late_share",
    "brazil_state_day.late_share_own_data",
    "honda_anomaly.anomaly",
    "redispatch.event_energy",
    "rl_pumped_storage.policy",
    "rl_redispatch.policy",
    "rl_session_sequences.policy",
}


def test_every_task_names_a_dataset_of_the_spec_with_its_target_and_keys(c):
    datasets = c["ML_SPEC"]["datasets"]
    problems = []
    for task in c["TASKS"]:
        spec = datasets.get(task["dataset_id"])
        if spec is None:
            problems.append((task["task_id"], "no dataset in the spec"))
            continue
        if task["ecosystem"] != spec["ecosystem"]:
            problems.append((task["task_id"], "ecosystem"))
        keys = task["fit"].get("key_cols")
        if keys is not None and list(keys) != list(spec["grain"]):
            problems.append((task["task_id"], "key columns differ from the grain"))
        own = task["task_id"] in _OWN_TARGET
        if not own and task.get("target") != spec["target_name"]:
            problems.append((task["task_id"], "target differs from the spec"))
    assert not problems, problems


def test_check_only_sets_are_scored_by_a_trained_task(c):
    assert set(c["CHECK_ONLY"]) == {
        "benchmark_pathogenic_non_coding",
        "benchmark_spectralbio",
    }
    for entry in c["CHECK_ONLY"].values():
        assert entry["scored_by"] in c["TASK_BY_ID"]


def test_the_evaluation_spec_is_the_fit_spec_without_the_fit_only_keys(c):
    for t in c["TASKS"]:
        wanted = {k: v for k, v in t["fit"].items() if k not in c["FIT_ONLY_KEYS"]}
        assert set(wanted) <= set(c["eval_spec"](t["task_id"])), t["task_id"]


def test_both_ecosystems_share_one_model_schema(c):
    assert c["MODEL_SCHEMAS"] == dict.fromkeys(c["ECOSYSTEMS"], "ml_models")
    assert c["MODEL_SCHEMA"] == "ml_models"
    assert c["VOLUME_SCHEMA"] == "energy_ml_models"
    assert c["model_schema_for"]("commerce") == "ml_models"


def test_ddl_with_ecosystem_adds_the_column_once(c):
    ddl = c["MODEL_DDL"]
    for name, text in ddl.items():
        names = [n for n, _ in c["ddl_columns"](c["ddl_with_ecosystem"](text))]
        assert names.count("ecosystem") == 1, name
        assert names[-1] == "ecosystem", name
    plain = c["ddl_with_ecosystem"]("a string, b int")
    assert plain == "a string, b int, ecosystem string"


def test_ecosystem_predicate_scopes_every_row_predicate(c):
    assert c["ecosystem_predicate"]("energy") == "ecosystem = 'energy'"
    assert (
        c["ecosystem_predicate"]("commerce", "task_id = 'x' OR smoke")
        == "ecosystem = 'commerce' AND (task_id = 'x' OR smoke)"
    )


def test_eight_logical_tables_share_three_physical_tables_so_there_are_14(c):
    physical = {c["physical_table"](t) for t in c["MODEL_DDL"]}
    assert len(physical) == 14
    shared = {c["physical_table"](t) for t in c["SHARED_KINDS"]}
    assert shared == {"run_context", "model_spec", "flags"}
    assert len(set(c["SHARED_KINDS"].values())) == len(c["SHARED_KINDS"]) == 8
    for table in c["SHARED_KINDS"]:
        names = [
            n
            for n, _t in c["ddl_columns"](c["physical_ddl"](c["physical_table"](table)))
        ]
        assert names[0] == c["KIND_COLUMN"]
        wanted = [n for n, _t in c["ddl_columns"](c["MODEL_DDL"][table])]
        assert set(wanted) <= set(names), table


def test_a_shared_column_has_one_type_in_every_kind(c):
    for physical in {c["physical_table"](t) for t in c["SHARED_KINDS"]}:
        seen = {}
        for logical in (
            t for t in c["SHARED_KINDS"] if c["physical_table"](t) == physical
        ):
            for name, kind in c["ddl_columns"](c["MODEL_DDL"][logical]):
                assert seen.setdefault(name, kind) == kind, (physical, name)


def test_a_logical_table_adds_its_kind_to_a_predicate_and_a_plain_table_does_not(c):
    assert (
        c["kind_predicate"]("monitoring_flags", "task_id = 'x'")
        == "kind = 'monitoring' AND (task_id = 'x')"
    )
    assert c["kind_predicate"]("model_registry", "task_id = 'x'") == "task_id = 'x'"
    assert c["table_kind"]("model_registry") is None
    assert c["physical_table"]("monitoring_triggers") == "flags"


def test_model_ddl_holds_the_agreed_tables(c):
    assert set(c["MODEL_DDL"]) == {
        "evaluation_spec",
        "candidate_results",
        "candidate_selection",
        "library_availability",
        "task_run_context",
        "evaluation_run_context",
        "evaluation_results",
        "evaluation_flags",
        "approval_spec",
        "model_approval",
        "model_registry",
        "registry_check",
        "monitoring_spec",
        "reference_profile",
        "model_predictions",
        "monitoring_results",
        "monitoring_flags",
        "monitoring_triggers",
        "scoring_requests",
    }


def _row(
    task, model, stage, status, metric=None, value=None, artifact="ok", detail=None
):
    return {
        "task_id": task,
        "model_name": model,
        "stage": stage,
        "status": status,
        "metric": metric,
        "value": value,
        "n_rows": 10,
        "detail": detail,
        "frozen_delta_version": 2,
        "artifact_status": artifact,
        "run_id": "r1",
    }


def test_findings_table_escapes_pipes_and_newlines_and_cuts_a_long_cell(c):
    out = c["findings_table"](["a", "b"], [("x|y", "line1\nline2"), ("z", "w" * 500)])
    assert out.splitlines()[0] == "| a | b |"
    assert out.splitlines()[2] == "| x/y | line1 line2 |"
    assert len(out.splitlines()[3]) < 200


def test_findings_list_baseline_candidates_failures_and_selection(c):
    task = "load.load"
    results = [
        _row(task, "seasonal_mean", "baseline", "ok", "mae", 10.0),
        _row(task, "seasonal_mean", "baseline", "ok", "rmse", 12.0),
        _row(task, "ridge", "candidate", "ok", "mae", 8.0),
        _row(task, "ridge", "candidate", "ok", "rmse", 9.5),
        _row(
            task,
            "gbt_lightgbm",
            "candidate",
            "skipped_library_unavailable",
            detail="missing: lightgbm",
        ),
        _row(
            task, "gbt_sklearn", "candidate", "failed", detail="ValueError: bad | shape"
        ),
    ]
    selection = [
        {"task_id": task, "model_name": "ridge", "rank": 1, "primary_value": 8.0}
    ]
    text = c["render_findings"]("energy", results, selection, smoke=False, stamp="t")
    assert "# ENERGY MODEL FINDINGS" in text
    assert "## load.load" in text
    assert "| gbt_lightgbm | candidate | skipped_library_unavailable |" in text
    assert "ValueError: bad / shape" in text
    assert "| mae | 10 | 8 |" in text
    assert "### forwarded for test evaluation" in text
    summary = next(
        line for line in text.splitlines() if line.startswith("| load.load |")
    )
    assert summary == "| load.load | yes | 1 | 1 | 1 |"


def test_findings_mark_tasks_without_results_and_hide_selection_for_smoke(c):
    text = c["render_findings"]("commerce", [], [], smoke=True, stamp="t")
    assert "# COMMERCE SMOKE RUN FINDINGS" in text
    assert "_no results recorded_" in text
    assert "forwarded" not in text


def _flag_task(primary="pr_auc", higher=True):
    return {"task_id": "t.x", "primary_metric": primary, "higher_is_better": higher}


def test_flags_raise_for_perfect_score_single_class_and_train_gap(c):
    results = [
        _row("t.x", "base", "baseline", "ok", "pr_auc", 0.5),
        _row("t.x", "m1", "candidate", "ok", "pr_auc", 1.0),
        _row("t.x", "m1", "candidate", "ok", "train_pr_auc", 1.0),
        _row("t.x", "m1", "candidate", "ok", "pred_positive_share", 1.0),
        _row("t.x", "m2", "candidate", "ok", "pr_auc", 0.2),
        _row("t.x", "m2", "candidate", "ok", "train_pr_auc", 0.9),
    ]
    found = {(m, f) for _, m, f, _ in c["findings_flags"]([_flag_task()], results)}
    assert ("m1", "near-perfect score") in found
    assert ("m1", "a single class is predicted") in found
    assert ("m2", "validation score far below training score") in found


def test_flags_skip_baselines_for_constant_predictions_and_unbounded_metrics(c):
    results = [
        _row("t.x", "base", "baseline", "ok", "reward_timing", 5e4),
        _row("t.x", "base", "baseline", "ok", "pred_positive_share", 0.0),
        _row("t.x", "base", "baseline", "ok", "pred_std_ratio", 0.0),
        _row("t.x", "m1", "candidate", "ok", "reward_timing", 6e4),
    ]
    flags = c["findings_flags"]([_flag_task("reward_timing")], results)
    assert not [f for f in flags if f[2] != "no candidate beats the baseline"]


def test_flags_report_single_class_and_single_tier_evaluations(c):
    results = [
        _row("t.x", "base", "baseline", "ok", "balanced_accuracy", 1.0),
        _row("t.x", "base", "baseline", "ok", "estimable__a", 1.0),
        _row("t.x", "base", "baseline", "ok", "estimable__b", 0.0),
        _row("t.x", "base", "baseline", "ok", "base_rate", 1.0),
    ]
    task = _flag_task("balanced_accuracy")
    found = {f for _, _, f, _ in c["findings_flags"]([task], results)}
    assert "fewer than two classes estimable in the evaluation" in found
    assert "single-class evaluation target" in found


def test_flags_report_a_sampled_model_frame_and_no_skill_over_a_diagnostic(c):
    results = [
        _row("t.x", "base", "baseline", "ok", "mae", 5.0),
        _row("t.x", "m1", "candidate", "ok", "mae", 4.0),
        _row("t.x", "m1", "candidate", "ok", "skill_mae_vs_scope_mean", -0.1),
    ]
    notes = '[{"rows": 10, "sample_fraction": 0.65}]'
    context = {"t.x": [{"status": "data_ready", "data_notes": notes}]}
    task = _flag_task("mae", False)
    found = {f for _, _, f, _ in c["findings_flags"]([task], results, context)}
    assert "model frame is a sample of the dataset" in found
    assert "no skill over the scope_mean diagnostic" in found


def test_flags_report_failures_bias_and_baseline_not_beaten(c):
    results = [
        _row("t.x", "base", "baseline", "ok", "mae", 5.0),
        _row("t.x", "m1", "candidate", "ok", "mae", 6.0),
        _row("t.x", "m1", "candidate", "ok", "mean_error_relative", 0.4),
        _row("t.x", "m2", "candidate", "failed", detail="ValueError: x"),
    ]
    found = {
        (m, f)
        for _, m, f, _ in c["findings_flags"]([_flag_task("mae", False)], results)
    }
    assert ("m1", "biased predictions") in found
    assert ("m2", "failed") in found
    assert ("base", "no candidate beats the baseline") in found


def test_findings_show_run_context_flags_and_the_other_mode(c):
    ctx = [
        {
            "task_id": "load.load",
            "smoke": True,
            "run_id": "r1",
            "status": s,
            "notebook_path": "/x/03_load",
            "job_id": "7",
            "job_run_id": "9",
            "library_versions": '{"torch": "2.1"}',
            "data_notes": None,
            "recorded_at": f"2026-10-01 0{i}:00:00",
        }
        for i, s in enumerate(["started", "data_ready"])
    ]
    text = c["render_findings"](
        "energy",
        [],
        [],
        smoke=True,
        stamp="t",
        context=ctx,
        other_mode={"load.load": (14, "2026-10-01T20:00:00")},
    )
    assert "## run context" in text
    assert "| load.load | r1 | started > data_ready | true | 7 | 9 |" in text
    assert "libraries: torch 2.1" in text
    assert "run did not finish" in text
    assert "the other run mode holds 14 result row(s)" in text


def test_findings_keep_user_folders_and_emails_out(c):
    ctx = [
        {
            "task_id": "load.load",
            "smoke": True,
            "run_id": "r1",
            "status": "finished",
            "notebook_path": "/Users/someone@example.com/Repo/databricks/models/energy/03_load",
            "job_id": "7",
            "job_run_id": "9",
            "library_versions": None,
            "data_notes": None,
            "recorded_at": "2026-10-01 01:00:00",
        }
    ]
    results = [
        _row(
            "load.load",
            "m",
            "candidate",
            "failed",
            detail="/Workspace/Users/someone@example.com/x.py failed",
        )
    ]
    text = c["render_findings"](
        "energy", results, [], smoke=True, stamp="t", context=ctx
    )
    assert "someone@example.com" not in text
    assert "/Users/someone" not in text
    assert "databricks/models/energy/03_load" in text
    assert "/Users/<user>/" in text


def test_the_front_library_folder_goes_first_and_the_main_folder_last(c, tmp_path):
    import sys

    main = tmp_path / "libs"
    front = tmp_path / "libs_front"
    main.mkdir()
    front.mkdir()
    saved = list(sys.path)
    original = c["library_folder"]
    try:
        c["library_folder"] = lambda: str(main)
        c["use_model_libraries"]()
        assert sys.path[0] == str(front)
        assert sys.path[-1] == str(main)
        assert c["front_library_folder"]() == str(front)
    finally:
        c["library_folder"] = original
        sys.path[:] = saved


def _context_row(status, minute, version=7, detail=None):
    return {
        "status": status,
        "frozen_delta_version": version,
        "detail": detail,
        "recorded_at": dt.datetime(2026, 11, 22, 10, minute, tzinfo=dt.UTC),
    }


def test_the_fingerprint_follows_the_settings_and_ignores_key_order(c):
    one = c["settings_fingerprint"]({"a": 1, "b": [2, 3]}, "x")
    assert one == c["settings_fingerprint"]({"b": [2, 3], "a": 1}, "x")
    assert one != c["settings_fingerprint"]({"a": 1, "b": [2, 4]}, "x")
    assert len(one) == 12


def test_a_finished_run_at_the_same_version_and_settings_is_skipped(c):
    detail = c["finished_detail"](True, "abc")
    rows = [_context_row("started", 1), _context_row("finished", 5, detail=detail)]
    assert c["run_is_current"](rows, 7, "abc")


@pytest.mark.parametrize(
    "version, fingerprint",
    [(8, "abc"), (7, "other")],
)
def test_other_data_or_other_settings_train_again(c, version, fingerprint):
    detail = c["finished_detail"](True, "abc")
    rows = [_context_row("finished", 5, detail=detail)]
    assert not c["run_is_current"](rows, version, fingerprint)


def test_a_later_unfinished_run_or_a_failed_baseline_trains_again(c):
    detail = c["finished_detail"](True, "abc")
    later = [
        _context_row("finished", 5, detail=detail),
        _context_row("data_ready", 9),
    ]
    assert not c["run_is_current"](later, 7, "abc")
    no_baseline = [
        _context_row("finished", 5, detail=c["finished_detail"](False, "abc"))
    ]
    assert not c["run_is_current"](no_baseline, 7, "abc")
    assert not c["run_is_current"]([], 7, "abc")


def _evaluation_current(c, monkeypatch, failed):
    """`_evaluation_is_current` of a finished task with a working baseline."""
    ctx = SimpleNamespace(
        ecosystem="energy",
        task_id="d.t",
        smoke=False,
        frozen_version=7,
        fingerprint=lambda: "abc",
    )
    rows = [_context_row("finished", 5, detail=c["finished_detail"](True, "abc"))]
    monkeypatch.setitem(c, "context_rows", lambda *_a: rows)
    monkeypatch.setitem(c, "has_ok_baseline", lambda *_a: True)
    monkeypatch.setitem(c, "has_failed_model", lambda *_a: failed)
    return c["_evaluation_is_current"](ctx)


def test_an_evaluated_task_is_skipped_only_when_no_model_of_it_failed(c, monkeypatch):
    assert _evaluation_current(c, monkeypatch, failed=False)
    assert not _evaluation_current(c, monkeypatch, failed=True)


def test_skip_notes_group_the_skipped_tasks_by_ecosystem(c):
    first = c["TASKS"][0]
    notes = c["skip_notes"]([first["task_id"], f"{first['task_id']} (profile)"], "kept")
    assert list(notes) == [first["ecosystem"]]
    assert "Skipped, kept:" in notes[first["ecosystem"]][0]
    assert c["skip_notes"]([], "kept") == {}


def test_a_library_installed_under_another_distribution_name_has_a_version(
    c, monkeypatch
):
    from importlib import metadata

    def fake(name):
        if name == "mlflow-skinny":
            return "3.1.0"
        raise metadata.PackageNotFoundError(name)

    monkeypatch.setattr(c["_importlib_metadata"], "version", fake)
    assert c["library_version"]("mlflow") == "3.1.0"
    assert c["library_version"]("lifelines") is None


def _check(component, name, stamp, status="PASS"):
    return {
        "component": component,
        "metric_name": name,
        "status": status,
        "error_detail": "",
        "recorded_at": stamp,
    }


def test_current_check_rows_keep_the_latest_row_of_a_current_component(c):
    task = next(iter(c["TASK_BY_ID"]))
    rows = [
        _check("models/approve/03_model_cards", "x", 1, "FAIL"),
        _check("models/approve/03_model_cards", "x", 2, "PASS"),
        _check(f"models/evaluate/{task}", "baseline_evaluated", 3),
        _check("models/approve/gate/01_approval_guards", "x", 4),
        _check("models/evaluate/weak_supervision.labels", "x", 5),
        _check("models/approve/00_approval_setup", "x", 6),
    ]
    out = c["current_check_rows"](rows, {"03_model_cards"})
    assert [(r["component"], r["status"]) for r in out] == [
        ("models/approve/03_model_cards", "PASS"),
        (f"models/evaluate/{task}", "PASS"),
    ]


def test_a_check_only_task_is_a_current_component(c):
    entry = next(iter(c["CHECK_ONLY"].values()))
    rows = [_check(f"models/evaluate/{entry['task_id']}", "baseline_evaluated", 1)]
    assert len(c["current_check_rows"](rows, set())) == 1


def test_notebook_stems_name_the_notebooks_of_the_stage_folders(c):
    stems = c["notebook_stems"](("approve",))
    assert {"01_recommend", "03_model_cards"} == {
        s for s in stems if s != "02_record_decisions"
    }
    assert "01_train" not in stems and "04_approval_gate" not in stems


def test_near_perfect_is_one_rule_for_the_train_flag_and_the_evaluation_flag(c, lib):
    assert c["NEAR_PERFECT"] == 0.995
    flags = c["findings_flags"](
        [{"task_id": "t", "primary_metric": "pr_auc", "higher_is_better": True}],
        [
            {
                "task_id": "t",
                "model_name": "m",
                "stage": "candidate",
                "status": "ok",
                "detail": None,
                "metric": "pr_auc",
                "value": 1.0,
            }
        ],
    )
    assert ("t", "m", "near-perfect score", "pr_auc = 1") in flags
    rows = [
        _result("m", "candidate", "pr_auc", 1.0),
        _result("b", "baseline", "pr_auc", 0.999),
    ]
    flags = lib["evaluation_flag_rows"](rows, _THRESHOLDS)
    assert [(f[1], f[3]) for f in flags] == [("m", "near-perfect score")]
    assert flags[0][4] == "pr_auc = 1"


# --- the known-answer metrics -----------------------------------------------------


def test_regression_errors_and_skill(lib):
    assert lib["mae"]([1, 2, 3], [1, 2, 5]) == pytest.approx(2 / 3)
    assert lib["rmse"]([1, 2, 3], [1, 2, 5]) == pytest.approx(math.sqrt(4 / 3))
    assert lib["skill"](1.0, 2.0) == pytest.approx(0.5)
    assert math.isnan(lib["skill"](1.0, 0.0))


def test_nan_pairs_are_dropped(lib):
    assert lib["mae"]([1, np.nan, 3], [2, 5, 3]) == pytest.approx(0.5)


def test_pinball_penalises_the_right_side(lib):
    assert lib["pinball"]([10], [8], 0.9) == pytest.approx(1.8)
    assert lib["pinball"]([8], [10], 0.9) == pytest.approx(0.2)


def test_quantile_metrics_report_each_level_and_coverage(lib):
    y = np.arange(100, dtype=float)
    out = lib["quantile_metrics"](y, {0.1: y - 5, 0.5: y, 0.9: y + 5})
    assert out["pinball_q50"] == pytest.approx(0.0)
    assert out["interval_coverage_80"] == pytest.approx(1.0)


def test_average_precision(lib):
    average_precision = lib["average_precision"]
    assert average_precision([1, 1, 0, 0], [0.9, 0.8, 0.3, 0.1]) == pytest.approx(1.0)
    assert average_precision([1, 0, 1, 0], [0.9, 0.8, 0.7, 0.1]) == pytest.approx(
        (1 + 2 / 3) / 2
    )


def test_constant_scores_give_the_base_rate(lib):
    assert lib["average_precision"]([1, 0, 0, 0], [0.5] * 4) == pytest.approx(0.25)


def test_log_loss_and_calibration(lib):
    assert lib["log_loss"]([1, 0], [0.9, 0.1]) == pytest.approx(-math.log(0.9))
    assert lib["calibration_error"]([1, 1, 0, 0], [1, 1, 0, 0]) == pytest.approx(0.0)
    assert lib["calibration_error"]([1, 1, 1, 1], [0.0] * 4) == pytest.approx(1.0)


def test_classification_metrics_bundle(lib):
    out = lib["classification_metrics"]([1, 0, 1, 0], [0.9, 0.2, 0.8, 0.1])
    assert out["pr_auc"] == pytest.approx(1.0)
    assert out["base_rate"] == pytest.approx(0.5)


def test_concordance_index(lib):
    d, e = [1, 2, 3, 4], [1, 1, 1, 1]
    assert lib["concordance_index"](d, e, [4, 3, 2, 1]) == pytest.approx(1.0)
    assert lib["concordance_index"](d, e, [1, 2, 3, 4]) == pytest.approx(0.0)
    assert lib["concordance_index"](d, e, [1, 1, 1, 1]) == pytest.approx(0.5)


def test_kaplan_meier_curve_and_lookup(lib):
    times, surv = lib["kaplan_meier"]([1, 2, 3], [1, 1, 1])
    assert list(times) == [1, 2, 3]
    assert list(surv) == pytest.approx([2 / 3, 1 / 3, 0.0])
    at = lib["km_at"](times, surv, [0.5, 1, 2.5])
    assert list(at) == pytest.approx([1.0, 2 / 3, 1 / 3])


def test_kaplan_meier_handles_censoring(lib):
    _, surv = lib["kaplan_meier"]([1, 2, 3], [1, 0, 1])
    assert list(surv) == pytest.approx([2 / 3, 0.0])


def test_brier_and_calibration_gap(lib):
    assert lib["brier_at"]([1, 5], [1, 1], [0.0, 1.0], 3) == pytest.approx(0.0)
    assert lib["brier_at"]([1, 5], [1, 1], [0.5, 0.5], 3) == pytest.approx(0.25)
    gap = lib["survival_calibration_gap"]([1, 2, 3], [1, 1, 1], [1 / 3] * 3, 2)
    assert gap == pytest.approx(0.0)


def test_ranking_metrics(lib):
    out = lib["ranking_metrics"]([1, 2, math.inf], ks=(1, 2))
    assert out["recall_at_1"] == pytest.approx(1 / 3)
    assert out["recall_at_2"] == pytest.approx(2 / 3)
    assert out["ndcg_at_2"] == pytest.approx((1 + 1 / math.log2(3)) / 3)
    assert out["mrr"] == pytest.approx(0.5)


def test_detection_metrics(lib):
    out = lib["detection_metrics"]([1, 1, 0, 0], [1, 0, 1, 0], 0.02)
    assert out["precision"] == pytest.approx(0.5)
    assert out["recall"] == pytest.approx(0.5)
    assert out["flag_rate"] == pytest.approx(0.02)


def test_agreement_metrics(lib):
    out = lib["agreement_metrics"](["a", "b", "a"], ["a", "a", "a"], [1, 2, 3])
    assert out["action_agreement"] == pytest.approx(2 / 3)
    assert out["reward_when_agree"] == pytest.approx(2.0)
    assert out["reward_when_disagree"] == pytest.approx(2.0)
    assert out["reward_weighted_agreement"] == pytest.approx(4 / 6)


def test_per_class_precision_recall_marks_thin_classes(lib):
    y_true = ["a"] * 12 + ["b"] * 2
    y_pred = ["a"] * 12 + ["a", "b"]
    out = lib["per_class_precision_recall"](y_true, y_pred, ["a", "b"], min_rows=10)
    p, r, n, ok = out["a"]
    assert (p, r, n, ok) == (pytest.approx(12 / 13), pytest.approx(1.0), 12, True)
    assert out["b"][3] is False
    assert math.isnan(out["b"][0])


def test_bias_metrics_report_signed_error_and_spread(lib):
    out = lib["bias_metrics"]([1, 2, 3, 4], [2, 3, 4, 5])
    assert out["mean_error"] == pytest.approx(1.0)
    assert out["mean_error_relative"] == pytest.approx(0.4)
    assert out["pred_std_ratio"] == pytest.approx(1.0)
    constant = lib["bias_metrics"]([1, 2, 3, 4], [2.5] * 4)
    assert constant["pred_std_ratio"] == pytest.approx(0.0)


# --- baselines, injection, survival, rankers and policies ---------------------------


def test_group_mean_baseline_falls_back_to_the_overall_mean(lib):
    train = pd.DataFrame({"g": ["a", "a", "b"], "y": [1.0, 3.0, 10.0]})
    base = lib["fit_baseline"](train, "y", {"kind": "group_mean", "cols": ["g"]})
    pred = base.predict(pd.DataFrame({"g": ["a", "b", "c"]}))
    assert list(pred[:2]) == pytest.approx([2.0, 10.0])
    assert pred[2] == pytest.approx(14 / 3)


def test_column_baseline_fills_missing_inputs_with_the_train_median(lib):
    train = pd.DataFrame({"lag": [1.0, 2.0, 3.0], "y": [5.0, 7.0, 9.0]})
    base = lib["fit_baseline"](train, "y", {"kind": "column", "column": "lag"})
    pred = base.predict(pd.DataFrame({"lag": [4.0, np.nan]}))
    assert list(pred) == pytest.approx([4.0, 7.0])


def test_ratio_baseline_scales_with_the_denominator(lib):
    train = pd.DataFrame({"g": ["a", "a"], "cap": [10.0, 20.0], "y": [5.0, 20.0]})
    base = lib["fit_baseline"](
        train, "y", {"kind": "group_ratio", "cols": ["g"], "denominator": "cap"}
    )
    assert base.predict(pd.DataFrame({"g": ["a"], "cap": [40.0]}))[0] == pytest.approx(
        30.0
    )


def test_ratio_baseline_prefers_the_imputed_denominator(lib):
    train = pd.DataFrame(
        {"g": ["a"], "cap": [np.nan], "cap_imputed": [10.0], "y": [5.0]}
    )
    base = lib["fit_baseline"](
        train, "y", {"kind": "group_ratio", "cols": ["g"], "denominator": "cap"}
    )
    frame = pd.DataFrame({"g": ["a"], "cap": [np.nan], "cap_imputed": [20.0]})
    assert base.predict(frame)[0] == pytest.approx(10.0)


def test_constant_baselines(lib):
    train = pd.DataFrame({"y": [1.0, 3.0]})
    assert (
        lib["fit_baseline"](train, "y", {"kind": "train_mean"}).predict(train)[0] == 2.0
    )
    assert lib["fit_baseline"](train, "y", {"kind": "zero"}).predict(train)[0] == 0.0
    assert (
        lib["fit_baseline"](train, "y", {"kind": "base_rate"}).predict(train)[0] == 2.0
    )


def test_quantile_baseline_orders_the_levels(lib):
    train = pd.DataFrame({"y": np.arange(1.0, 101.0)})
    base = lib["fit_quantile_baseline"](train, "y", (0.1, 0.5, 0.9), [])
    pred = base.predict(train.head(3))
    assert pred[0.1][0] < pred[0.5][0] < pred[0.9][0]


def test_injection_changes_only_the_injected_windows(lib):
    values = np.zeros(200)
    groups = np.zeros(200, dtype=int)
    out, injected = lib["inject_anomalies"](
        values, groups, np.array([1.0]), [3], [1.0], ["spike"], [3.0, 3.0], 0.1, 1
    )
    assert injected.sum() > 0
    assert injected.sum() % 3 == 0
    assert set(out[injected]) == {3.0}
    assert set(out[~injected]) == {0.0}


def test_flatline_injection_holds_the_window_start_value(lib):
    values = np.arange(300, dtype=float)
    groups = np.zeros(300, dtype=int)
    out, injected = lib["inject_anomalies"](
        values, groups, np.array([1.0]), [5], [1.0], ["flatline"], [3.0, 3.0], 0.1, 2
    )
    starts = np.flatnonzero(injected & ~np.roll(injected, 1))
    assert len(starts) > 0
    for s in starts:
        assert len(set(out[s : s + 5])) == 1


def test_injection_is_repeatable(lib):
    args = (
        np.zeros(100),
        np.zeros(100, dtype=int),
        np.array([1.0]),
        [2],
        [1.0],
        ["drop"],
        [3, 5],
        0.1,
        7,
    )
    a, ia = lib["inject_anomalies"](*args)
    b, ib = lib["inject_anomalies"](*args)
    assert np.array_equal(a, b)
    assert np.array_equal(ia, ib)


def test_breslow_survival_matches_the_hand_computed_hazard(lib):
    times, cum = lib["breslow_baseline"]([1, 2, 3], [1, 1, 1], [1, 1, 1])
    assert list(cum) == pytest.approx([1 / 3, 1 / 3 + 1 / 2, 1 / 3 + 1 / 2 + 1])
    surv = lib["survival_at"](times, cum, np.array([1.0]), [2])
    assert surv[0, 0] == pytest.approx(math.exp(-(1 / 3 + 1 / 2)))


def test_higher_risk_lowers_survival(lib):
    times, cum = lib["breslow_baseline"]([1, 2, 3], [1, 1, 1], [1, 1, 1])
    surv = lib["survival_at"](times, cum, np.array([0.5, 2.0]), [2])
    assert surv[0, 0] > surv[1, 0]


def test_kaplan_meier_baseline_returns_valid_curves_per_group(lib):
    frame = pd.DataFrame({"g": [0, 0, 1, 1], "d": [1, 2, 1, 2], "e": [1, 1, 1, 0]})
    km = lib["KaplanMeierBaseline"]("g").fit(frame, "d", "e")
    surv = km.survival(frame)
    assert surv.shape == (4, len(lib["SURVIVAL_HORIZONS_YEARS"]))
    assert ((surv >= 0) & (surv <= 1)).all()
    assert km.risk(frame).shape == (4,)


def test_session_histories_stop_at_the_session_and_pad_with_zeros(lib):
    session = pd.Series(["s1", "s1", "s1", "s2"])
    history = lib["SessionHistory"](session, [1, 2, 3, 1], [1, 2, 3, 1], 3)
    hist = history.batch(np.arange(4))
    assert hist.tolist() == [[0, 0, 1], [0, 1, 2], [1, 2, 3], [0, 0, 1]]
    assert history.batch([2]).tolist() == [[1, 2, 3]]


def test_a_session_history_sorts_the_rows_and_gives_values_back_in_frame_order(lib):
    session = pd.Series(["s1", "s2", "s1"])
    history = lib["SessionHistory"](session, [2, 1, 1], [20, 30, 10], 2)
    assert history.batch(np.arange(3)).tolist() == [[0, 10], [10, 20], [0, 30]]
    assert history.restore(np.array([10, 20, 30])).tolist() == [20, 30, 10]
    assert len(lib["SessionHistory"](session.iloc[:0], [], [], 2)) == 0


def test_the_ranks_of_a_sequence_model_follow_the_frame_order(lib, monkeypatch):
    seen = {}

    def ranks(net, history, truth):
        seen["truth"] = truth.tolist()
        return truth.astype("float64")

    monkeypatch.setitem(lib, "sequence_ranks", ranks)
    ranker = lib["SequenceRanker"]("gru", None, {"a": 1, "b": 2}, "s", "n", "i", "t")
    frame = pd.DataFrame(
        {"s": ["x", "x"], "n": [2, 1], "i": ["b", "a"], "t": ["a", "b"]}
    )
    assert ranker.ranks(frame).tolist() == [1.0, 2.0]
    assert seen["truth"] == [2, 1]


def test_the_drawn_items_stay_in_the_vocabulary_and_prefer_popular_items(lib):
    drawn = lib["drawn_items"](np.random.default_rng(0), 50_000, 1000)
    assert drawn.min() >= 1 and drawn.max() <= 1000
    rates = np.exp(lib["draw_log_rates"](50_000, 1000)[1:].astype("float64"))
    assert rates.sum() == pytest.approx(50_000, rel=1e-3)
    assert (drawn == 1).sum() == pytest.approx(rates[0], rel=0.05)
    assert (np.diff(rates) < 0).all()


def test_shuffled_batches_hold_every_row_once_per_epoch(lib):
    batches = list(lib["shuffled_batches"](np.arange(10), 4, 2, "x"))
    assert [len(b) for b in batches] == [4, 4, 2, 4, 4, 2]
    for part in (batches[:3], batches[3:]):
        assert sorted(np.concatenate(part)) == list(range(10))


def test_the_compact_text_codes_grow_over_the_parts(lib):
    levels = {}
    first = lib["compact_values"](pd.Series(["b", None, "a"]), "text", levels)
    second = lib["compact_values"](pd.Series(["c", "a"]), "text", levels)
    assert first.tolist() == [0, -1, 1] and second.tolist() == [2, 1]
    assert list(levels) == ["b", "a", "c"]
    days = lib["compact_values"](pd.Series([1.0, np.nan]), "date", {})
    assert days[0] == np.datetime64("1970-01-02") and np.isnat(days[1])
    kinds = [lib["compact_kind"](t) for t in ("string", "date", "bigint", "boolean")]
    assert kinds == ["text", "date", "long", "number"]


def test_the_encoder_gives_a_category_column_the_values_of_its_text(lib):
    text = pd.DataFrame(
        {"c": ["u", "v", "u", None], "n": ["10", "20", "30", None], "x": [1.0, 2, 3, 4]}
    )
    category = text.astype({"c": "category", "n": "category"})
    plain = lib["FeatureEncoder"](["c", "n", "x"]).fit(text)
    small = lib["FeatureEncoder"](["c", "n", "x"], dtype="float32").fit(category)
    assert small.kinds == plain.kinds == {"c": "cat", "n": "num", "x": "num"}
    assert small.transform(category).dtype == np.float32
    np.testing.assert_allclose(small.transform(category), plain.transform(text))
    np.testing.assert_allclose(small.medians, plain.medians)


def test_the_item_rankers_give_the_same_ranks_for_category_columns(lib):
    train = pd.DataFrame(
        {"src": ["a", "a", "a", "b", "b"], "t": ["x", "x", "y", "z", "x"]}
    )
    valid = pd.DataFrame({"src": ["a", "b", "q"], "t": ["y", "z", "x"]})
    out = []
    for kind in (object, "category"):
        pop = lib["fit_popularity"](train.astype(kind), "t")
        cooc = lib["fit_cooccurrence"](train.astype(kind), "src", "t", pop, top=5)
        out.append(cooc.ranks(valid.astype(kind)).tolist())
    assert out[0] == out[1] == [2.0, 2.0, 6.0]


def test_the_markov_policy_falls_back_for_an_unknown_or_missing_event(lib):
    policy = lib["MarkovPolicy"]({"view": "cart"}, "view", "p")
    for kind in (object, "category"):
        frame = pd.DataFrame({"p": ["view", None, "other"]}).astype(kind)
        assert policy.action(frame).tolist() == ["cart", "view", "view"]


def test_a_class_policy_names_the_predicted_positions(lib, monkeypatch):
    monkeypatch.setitem(lib, "POLICY_CHUNK_ROWS", 2)
    model = SimpleNamespace(predict=lambda x: x[:, 0].astype("int64"))
    encoder = lib["FeatureEncoder"](["x"])
    frame = pd.DataFrame({"x": [0.0, 1.0, 1.0]})
    policy = lib["ClassPolicy"](encoder.fit(frame), model, False, ["cart", "view"])
    assert policy.action(frame).tolist() == ["cart", "view", "view"]


def test_no_model_is_fitted_on_a_sample():
    text = _MODEL_LIB.read_text(encoding="utf-8")
    tasks = (_MODEL_LIB.parents[2] / "src" / "schemas" / "mappings") / "model_tasks.yml"
    assert "sample_users" not in text
    assert "sample_users" not in tasks.read_text(encoding="utf-8")
    for name in ("_anomaly_isolation", "_anomaly_autoencoder", "_train_sequence"):
        assert ".sample(" not in _function_text(name), name
        assert ".choice(" not in _function_text(name), name


def test_only_a_session_task_gets_the_long_evaluation_limit(lib):
    assert lib["evaluation_limit"]({"target": "y"}) == 1800
    assert lib["evaluation_limit"]({"session_col": "session_key"}) == 7200


def test_popularity_ranker_ranks_by_train_frequency(lib):
    pop = lib["fit_popularity"](pd.DataFrame({"t": ["x", "x", "y"]}), "t")
    ranks = pop.ranks(pd.DataFrame({"t": ["x", "y", "z"]}))
    assert ranks[0] == 1 and ranks[1] == 2 and math.isinf(ranks[2])


def test_cooccurrence_ranker_lists_followers_then_falls_back(lib):
    train = pd.DataFrame({"src": ["a", "a", "a", "b"], "t": ["x", "x", "y", "z"]})
    pop = lib["fit_popularity"](train, "t")
    cooc = lib["fit_cooccurrence"](train, "src", "t", pop, top=2)
    ranks = cooc.ranks(pd.DataFrame({"src": ["a", "a", "a"], "t": ["x", "y", "z"]}))
    assert ranks[0] == 1 and ranks[1] == 2
    assert ranks[2] >= 3


def test_events_stay_inside_their_series(lib):
    rng = np.random.default_rng(0)
    events = lib["sample_events"](rng, [2, 5], [1, 1], [50, 60], np.arange(2), 30)
    assert len(events) == 30
    for i, start, length in events:
        assert start >= 1
        assert start + length <= [50, 60][i]


def _series_set(lib, n=100):
    arr = np.arange(n, dtype=float).reshape(n, 1)
    cal = (np.zeros(n, dtype=int), np.zeros(n, dtype=int), np.ones(n, dtype=int))
    return lib["SeriesSet"]("s", ["x"], [arr], [cal], ["v"], 24)


def test_event_features_use_only_data_before_the_block(lib):
    sset = _series_set(lib)
    x, y = lib["event_features"](sset, 0, 0, 30, 5)
    assert x[:, 0].tolist() == [29.0] * 5
    assert x[:, 1].tolist() == [6.0, 7.0, 8.0, 9.0, 10.0]
    assert x[:, 2].tolist() == [1.0, 2.0, 3.0, 4.0, 5.0]
    assert y.tolist() == [30.0, 31.0, 32.0, 33.0, 34.0]


def test_circular_error_wraps_around_north(lib):
    err = lib["masked_abs_error"]("wind_direction", {"wind_direction"}, [350.0], [10.0])
    assert err[0] == pytest.approx(20.0)
    plain = lib["masked_abs_error"]("wind_speed", {"wind_direction"}, [350.0], [10.0])
    assert plain[0] == pytest.approx(340.0)


def test_causal_baseline_picks_the_seasonal_value_when_asked(lib):
    x = np.array([[5.0, 7.0], [5.0, np.nan]])
    carry = lib["BaselineReconstructor"]("carry_forward", {0: 0.0}).predict(0, x)
    seasonal = lib["BaselineReconstructor"]("seasonal_carry", {0: 0.0}).predict(0, x)
    assert carry.tolist() == [5.0, 5.0]
    assert seasonal.tolist() == [7.0, 5.0]


def test_reward_weights_are_positive_and_grow_with_reward(lib):
    w = lib["reward_weights"](np.array([-5.0, 0.0, 5.0]))
    assert (w > 0).all()
    assert w[0] < w[1] < w[2]


def test_action_bins_cover_the_range(lib):
    actions = np.linspace(-1, 1, 200)
    edges, centres = lib["action_bins"](actions)
    assert len(centres) == lib["ACTION_BINS"]
    assert list(centres) == sorted(centres)
    idx = lib["bin_index"](actions, edges)
    assert idx.min() == 0 and idx.max() == lib["ACTION_BINS"] - 1


def test_rule_policy_discharges_at_high_prices(lib):
    policy = lib["RulePolicy"]("price", 50.0, 10.0)
    out = policy.action(pd.DataFrame({"price": [40.0, 50.0, 60.0]}))
    assert out.tolist() == [-10.0, 10.0, 10.0]


def test_event_histories_exclude_the_current_event(lib):
    frame = pd.DataFrame(
        {
            "s": ["a", "a", "a"],
            "step": [1, 2, 3],
            "seq_event_type": ["view", "cart", "purchase"],
        }
    )
    ids = {"view": 1, "cart": 2, "purchase": 3}
    history = lib["event_history"](frame, ids, "s", "step")
    assert history.batch(np.arange(3))[:, -2:].tolist() == [[0, 0], [0, 1], [1, 2]]


def test_pumped_metrics_clip_actions_and_score_timing_at_the_logged_size(lib):
    valid = pd.DataFrame(
        {
            "episode_id": ["d1", "d1", "d1", "d1"],
            "action_net_mwh": [10.0, -10.0, 10.0, -10.0],
            "state_price_eur_per_mwh": [100.0, 20.0, 80.0, 40.0],
            "reward_eur": [1000.0, -200.0, 800.0, -400.0],
        }
    )
    spec = {
        "action_col": "action_net_mwh",
        "price_col": "state_price_eur_per_mwh",
        "reward_col": "reward_eur",
        "key_cols": ["episode_id", "step"],
        "action_bounds": (-10.0, 10.0),
    }
    out = lib["pumped_metrics"](valid, np.array([500.0, -500.0, 500.0, -500.0]), spec)
    assert out["action_mae"] == pytest.approx(0.0)
    assert out["reward_policy"] == pytest.approx(out["reward_logged"])
    greedy = lib["pumped_metrics"](valid, np.array([1.0, 1.0, 1.0, -1.0]), spec)
    assert greedy["reward_timing"] == pytest.approx((1000 + 200 + 800 - 400) / 4)
    assert greedy["reward_timing_gain"] == pytest.approx(greedy["reward_timing"] - 300)


def test_group_diagnostic_reports_skill_over_the_group_mean_and_error_per_group(lib):
    frame = pd.DataFrame({"scope": ["a", "a", "b", "b"]})
    diag = {"name": "scope_mean", "group_col": "scope"}
    y = np.array([1.0, 1.0, 5.0, 5.0])
    out = lib["_diagnostic_metrics"](y, y + 1.0, frame, diag, y + 2.0)
    assert out["skill_mae_vs_scope_mean"] == pytest.approx(0.5)
    assert out["mae__scope__a"] == pytest.approx(1.0)
    assert "skill_mae_vs_scope_mean" not in lib["_diagnostic_metrics"](
        y, y, frame, diag, y, skill=False
    )


def test_item_diagnostics_count_targets_already_seen_in_the_session(lib):
    valid = pd.DataFrame(
        {
            "s": ["a", "a", "a"],
            "step": [0, 1, 2],
            "item": ["x", "y", "x"],
            "next": ["y", "x", "z"],
        }
    )
    train = pd.DataFrame({"item": ["x", "y"], "next": ["y", "x"]})
    out = lib["item_diagnostics"](train, valid, "s", "step", "item", "next")
    assert out["item_vocabulary_train"] == 2
    assert out["target_seen_earlier_in_session"] == pytest.approx(1 / 3)
    assert out["target_in_train_vocabulary"] == pytest.approx(2 / 3)


# --- the evaluation: resampling, scoring, flags, findings ---------------------------


def _ctx(task_id="price_daily.price", higher=False, primary="mae"):
    return SimpleNamespace(
        task_id=task_id,
        higher_is_better=higher,
        primary_metric=primary,
        partition="test",
        thresholds={
            "bootstrap_resamples": 50,
            "bootstrap_seed": 7,
            "min_segment_rows": 2,
            "injection_seed": 8,
            "reconstruction_event_seed": 9,
        },
    )


def _evaluator(lib, name, ctx, spec=None, blocks=None):
    cfg = {"spec": spec or {}, "blocks": blocks or {"by": "row"}}
    return lib[name](ctx, cfg)


class _Echo:
    """A stored model whose prediction is one column of the frame."""

    def __init__(self, column):
        self.column = column

    def predict(self, pdf):
        return pdf[self.column].to_numpy(dtype="float64")


def test_block_sampler_draws_whole_blocks(lib):
    labels = np.array(["a", "a", "b", "c", "c", "c"], dtype=object)
    sampler = lib["BlockSampler"](labels, 1000, 1)
    rng = np.random.default_rng(0)
    sizes = {"a": 2, "b": 1, "c": 3}
    for _ in range(20):
        drawn = labels[sampler.draw(rng)]
        for block, size in sizes.items():
            assert (drawn == block).sum() % size == 0


def test_block_sampler_uses_a_subset_of_blocks_above_the_row_cap(lib):
    labels = np.arange(1000).astype(str).astype(object)
    sampler = lib["BlockSampler"](labels, 100, 1)
    assert 2 <= sampler.n_blocks < 1000
    assert sampler.rows_used == sampler.n_blocks
    assert sampler.rows_total == 1000


def test_bootstrap_interval_brackets_the_statistic(lib):
    low, high, n = lib["bootstrap_interval"](
        lambda rng: 0.5 + rng.normal(0, 0.01), 200, 3
    )
    assert low < 0.5 < high
    assert n == 200


def test_bootstrap_interval_is_not_estimable_without_valid_resamples(lib):
    low, high, n = lib["bootstrap_interval"](lambda rng: float("nan"), 50, 3)
    assert math.isnan(low) and math.isnan(high)
    assert n == 0


def test_skill_is_oriented_so_that_positive_means_better(lib):
    assert lib["orient_skill"](8.0, 10.0, False) == pytest.approx(0.2)
    assert lib["orient_skill"](0.8, 0.6, True) == pytest.approx(0.2)
    assert math.isnan(lib["orient_skill"](None, 1.0, False))
    assert math.isnan(lib["orient_skill"](1.0, 0.0, False))


def test_degradation_is_positive_when_the_heldout_score_is_worse(lib):
    assert lib["degradation"](12.0, 10.0, False) == pytest.approx(0.2)
    assert lib["degradation"](0.6, 0.8, True) == pytest.approx(0.25)
    assert lib["degradation"](8.0, 10.0, False) == pytest.approx(-0.2)
    assert math.isnan(lib["degradation"](1.0, 0.0, False))
    assert math.isnan(lib["degradation"](None, 1.0, False))


def test_interval_favours_a_model_with_smaller_errors(lib):
    ev = _evaluator(lib, "Evaluator", _ctx())
    ev.frames["eval"] = pd.DataFrame({"x": range(200)})
    err_model = np.random.default_rng(1).uniform(0, 1, 200)
    err_base = err_model + 1.0
    model = lib["Scored"]({}, 200, lambda idx: float(err_model[idx].mean()))
    base = lib["Scored"]({}, 200, lambda idx: float(err_base[idx].mean()))
    low, high, _n, blocks, rows = ev.interval(model, base)
    assert 0 < low < high < 1
    assert blocks == 200 and rows == 200


def test_prediction_sanity_counts_missing_and_out_of_range_values(lib):
    out = lib["prediction_sanity"]([1.0, 2.0, np.nan, 100.0], [0.0, 10.0])
    assert out["pred_finite_share"] == pytest.approx(0.75)
    assert out["pred_outside_range_share"] == pytest.approx(1 / 3)
    assert lib["prediction_sanity"](None, None) == {}


def test_breakdown_drops_levels_with_too_few_rows(lib):
    frame = pd.DataFrame(
        {"g": ["a", "a", "b"], "d": ["2025-01-03", "2025-01-20", "2025-02-01"]}
    )
    out = lib["breakdown"](frame, lambda idx: float(len(idx)), "mae", ["g"], "d", 2)
    assert out == {"mae__g__a": 2.0, "mae__month__2025-01": 2.0}


def test_block_labels_use_the_month_the_group_or_the_row(lib):
    frame = pd.DataFrame({"d": ["2025-01-03", "2025-02-01"], "g": ["u", "v"]})
    assert list(lib["block_labels"](frame, {"by": "month", "col": "d"})) == [
        "2025-01",
        "2025-02",
    ]
    assert list(lib["block_labels"](frame, {"by": "group", "col": "g"})) == ["u", "v"]
    assert len(set(lib["block_labels"](frame, {"by": "row"}))) == 2


def test_tabular_regression_scores_known_answers(lib):
    ev = _evaluator(lib, "TabularEvaluator", _ctx(), {"target": "y", "price": True})
    ev.frames["eval"] = pd.DataFrame(
        {"y": [1.0, 2.0, 3.0, 4.0], "p": [1.0, 2.0, 3.0, 5.0]}
    )
    ev.base_name = "baseline"
    bundles = {
        "baseline": lib["BaselineModel"]("constant", value=2.5),
        "model": _Echo("p"),
    }
    base = ev.score(bundles["baseline"], "eval", bundles)
    model = ev.score(bundles["model"], "eval", bundles)
    assert base.metrics["mae"] == pytest.approx(1.0)
    assert "skill_mae" not in base.metrics
    assert model.metrics["mae"] == pytest.approx(0.25)
    assert model.metrics["skill_mae"] == pytest.approx(0.75)
    assert "pinball_q50" in model.metrics
    assert model.row_stat(np.array([0, 3])) == pytest.approx(0.5)


def test_tabular_classification_scores_known_answers(lib):
    ev = _evaluator(
        lib,
        "TabularEvaluator",
        _ctx("lapse_ga4.return", True, "pr_auc"),
        {"target": "y"},
    )
    ev.frames["eval"] = pd.DataFrame(
        {"y": [0.0, 0.0, 1.0, 1.0], "p": [0.1, 0.2, 0.8, 0.9]}
    )
    ev.base_name = "baseline"
    bundles = {
        "baseline": lib["BaselineModel"]("constant", value=0.5),
        "model": _Echo("p"),
    }
    base = ev.score(bundles["baseline"], "eval", bundles)
    model = ev.score(bundles["model"], "eval", bundles)
    assert model.metrics["pr_auc"] == pytest.approx(1.0)
    assert base.metrics["pr_auc"] == pytest.approx(0.5)
    assert model.row_stat(np.arange(4)) == pytest.approx(1.0)


def test_survival_scores_concordance_brier_and_calibration(lib):
    frame = pd.DataFrame(
        {
            "d": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
            "e": [1, 1, 0, 1, 0, 1],
            "g": ["a", "a", "a", "b", "b", "b"],
        }
    )
    km = lib["KaplanMeierBaseline"]("g").fit(frame, "d", "e")
    spec = {"duration_col": "d", "event_col": "e", "group_col": "g"}
    ev = _evaluator(lib, "SurvivalEvaluator", _ctx("survival.unit_lifetime"), spec)
    ev.frames["eval"] = frame
    sc = ev.score(km, "eval", {})
    assert {"concordance", "brier_1y", "calibration_gap_5y"} <= set(sc.metrics)
    assert sc.row_stat(np.arange(6)) == pytest.approx(sc.metrics["concordance"])


def test_ranking_scores_the_rank_of_the_true_item(lib):
    pop = lib["PopularityRanker"]({"a": 1, "b": 2, "c": 3}, "y")
    ev = _evaluator(lib, "RankingEvaluator", _ctx("next_item_ga4.next_item"))
    ev.frames["eval"] = pd.DataFrame({"y": ["a", "b", "c", "a"]})
    sc = ev.score(pop, "eval", {})
    assert sc.metrics["recall_at_5"] == pytest.approx(1.0)
    gain = (1.0 + 1 / math.log2(3) + 0.5 + 1.0) / 4
    assert sc.metrics["ndcg_at_10"] == pytest.approx(gain)
    assert sc.row_stat(np.arange(4)) == pytest.approx(gain)


def test_anomaly_scores_flags_at_the_recorded_threshold(lib):
    frame = pd.DataFrame({"g": ["a"] * 6, "y": [0.1, 0.2, 0.1, 0.0, 0.2, 0.1]})
    injected_frame = frame.copy()
    injected_frame.loc[2, "y"] = 9.0
    ev = _evaluator(lib, "AnomalyEvaluator", _ctx("honda_anomaly.anomaly"))
    ev.frames["eval"] = frame
    ev.injected_frame = injected_frame
    ev.injected = np.array([False, False, True, False, False, False])
    ev.recorded = {"z": {"threshold": 3.0}}
    table = pd.DataFrame({"g": ["a"], "mean": [0.1], "sd": [0.1]})
    z = lib["ZScoreModel"](["g"], table, 0.1, 0.1, "y")
    sc = ev.score(z, "eval", {"z": z})
    assert sc.metrics["precision"] == pytest.approx(1.0)
    assert sc.metrics["recall"] == pytest.approx(1.0)
    assert sc.metrics["flag_rate"] == pytest.approx(0.0)
    assert sc.metrics["pr_auc"] == pytest.approx(1.0)


def test_reconstruction_error_keeps_missing_values_and_wraps_angles(lib):
    err = lib["abs_error_full"]("wind_direction", ["wind_direction"], [350.0], [10.0])
    assert err[0] == pytest.approx(20.0)
    plain = lib["abs_error_full"]("x", [], [350.0, np.nan], [10.0, 1.0])
    assert plain[0] == pytest.approx(340.0) and math.isnan(plain[1])


def test_reconstruction_interval_resamples_whole_series(lib):
    ev = _evaluator(lib, "ReconstructionEvaluator", _ctx(), {"sets": []})
    sc = lib["Scored"]({}, 4)
    sc.parts = {("w", 0): (np.ones(4), 2 * np.ones(4), np.array([0, 0, 1, 1]))}
    assert ev.can_interval(sc)
    low, high, _n, blocks, rows = ev.interval(sc, sc)
    assert low == pytest.approx(0.5) and high == pytest.approx(0.5)
    assert blocks == 2 and rows == 4


def test_pumped_policy_reward_uses_clipped_actions_and_the_logged_size(lib):
    spec = {
        "state_cols": [],
        "action_col": "a",
        "reward_col": "r",
        "price_col": "p",
        "key_cols": ["ep", "step"],
        "action_bounds": (-1.0, 1.0),
    }
    ev = _evaluator(lib, "PumpedEvaluator", _ctx("rl_pumped_storage.policy"), spec)
    ev.frames["eval"] = pd.DataFrame(
        {
            "ep": [1, 1, 2, 2],
            "a": [1.0, -1.0, 1.0, -1.0],
            "p": [10.0, 2.0, 10.0, 2.0],
            "r": [10.0, -2.0, 10.0, -2.0],
        }
    )

    class Policy:
        def action(self, pdf):
            return np.array([5.0, -5.0, 5.0, -5.0])

    sc = ev.score(Policy(), "eval", {})
    assert sc.metrics["reward_timing"] == pytest.approx(4.0)
    assert sc.metrics["action_mae"] == pytest.approx(0.0)
    assert sc.row_stat(np.array([0, 1])) == pytest.approx(4.0)


def test_action_policy_scores_agreement_with_the_logged_action(lib):
    spec = {"action_col": "a", "reward_col": "r", "key_cols": ["ep", "step"]}
    ev = _evaluator(lib, "ActionEvaluator", _ctx("rl_redispatch.policy"), spec)
    ev.frames["eval"] = pd.DataFrame(
        {"a": ["up", "down", "up", "up"], "r": [1.0, 2.0, 3.0, 4.0]}
    )

    class Policy:
        def action(self, pdf):
            return np.array(["up", "up", "up", "down"])

    sc = ev.score(Policy(), "eval", {})
    assert sc.metrics["action_agreement"] == pytest.approx(0.5)
    assert sc.row_stat(np.array([0, 2])) == pytest.approx(1.0)


_THRESHOLDS = {
    "degradation_flag_relative": 0.2,
    "min_bootstrap_blocks": 5,
    "prediction_range_share_flag": 0.1,
    "reproduction_tolerance_relative": 1e-6,
}


def _result(model, stage, metric, value, status="ok", detail=None):
    return {
        "task_id": "t",
        "model_name": model,
        "stage": stage,
        "status": status,
        "detail": detail,
        "metric": metric,
        "value": value,
    }


def test_flags_cover_the_declared_rules(lib):
    metrics = {
        "primary_change_relative": 0.3,
        "skill_primary": 0.1,
        "skill_primary_ci_low": -0.05,
        "skill_primary_ci_high": 0.2,
        "bootstrap_blocks": 3.0,
        "pred_finite_share": 0.9,
        "pred_std": 0.0,
        "pred_outside_range_share": 0.5,
        "reproduction_gap_relative": 1e-3,
    }
    rows = [_result("m", "candidate", k, v) for k, v in metrics.items()]
    names = {f[3] for f in lib["evaluation_flag_rows"](rows, _THRESHOLDS)}
    assert names == {
        "validation-to-test degradation above the threshold",
        "skill interval includes zero",
        "few resampling blocks",
        "non-finite predictions",
        "constant predictions",
        "predictions outside the target range",
        "stored model does not reproduce its validation result",
    }


def test_clean_results_and_baselines_raise_no_skill_flags(lib):
    clean = {
        "primary_change_relative": 0.05,
        "skill_primary": 0.2,
        "skill_primary_ci_low": 0.1,
        "skill_primary_ci_high": 0.3,
        "bootstrap_blocks": 12.0,
        "pred_finite_share": 1.0,
        "reproduction_gap_relative": 0.0,
    }
    rows = [_result("m", "candidate", k, v) for k, v in clean.items()]
    rows += [_result("b", "baseline", "primary_change_relative", 0.0)]
    rows += [_result("b", "baseline", "pred_std", 0.0)]
    assert lib["evaluation_flag_rows"](rows, _THRESHOLDS) == []


def test_a_model_that_failed_to_evaluate_is_flagged(lib):
    rows = [_result("m", "candidate", None, None, "failed", "KeyError: x")]
    flags = lib["evaluation_flag_rows"](rows, _THRESHOLDS)
    assert [f[3] for f in flags] == ["model not evaluated"]


def test_flag_dicts_name_the_fields(lib):
    rows = [("t", "m", "candidate", "flag", "detail", 1.0, 0.5)]
    assert lib["flag_dicts"](rows) == [
        {
            "task_id": "t",
            "model_name": "m",
            "stage": "candidate",
            "flag": "flag",
            "detail": "detail",
            "value": 1.0,
            "threshold": 0.5,
        }
    ]


def test_findings_text_has_its_sections_and_scrubs_private_values(lib):
    task = lib["TASKS"][0]
    base = {
        "task_id": task["task_id"],
        "model_name": "m",
        "family": "tabular",
        "stage": "candidate",
        "partition": "test",
        "frozen_delta_version": 3,
        "smoke": False,
        "n_rows": 10,
        "detail": None,
        "status": "ok",
    }
    primary = {"metric": task["primary_metric"], "value": 1.0, "validation_value": 0.9}
    failed = {
        "model_name": "m2",
        "status": "failed",
        "detail": "failed for me@example.com",
        "metric": None,
        "value": None,
        "validation_value": None,
    }
    results = [
        {**base, **primary},
        {**base, "metric": "skill_primary", "value": 0.2, "validation_value": None},
        {**base, **failed},
    ]
    context = [
        {
            "task_id": task["task_id"],
            "run_id": "r1",
            "status": "data_ready",
            "smoke": False,
            "notebook_path": "/Workspace/Users/me@example.com/x/databricks/models/n",
            "recorded_at": "2026-10-02 10:00:00",
            "data_notes": '[{"read": {"partition": "test", "rows": 10}}]',
        }
    ]
    spec = [{"spec_key": "k", "spec_value": "v", "recorded_at": "2026-10-02"}]
    text = lib["render_evaluation_findings"](
        task["ecosystem"], results, [], context, [], spec, smoke=False, stamp="now"
    )
    for heading in ("## settings", "## summary", "## flags", f"## {task['task_id']}"):
        assert heading in text
    assert "_no flags raised_" in text
    assert "rows 10" in text
    assert "me@example.com" not in text and "/Users/me" not in text


def _integrity(lib, monkeypatch, held, earlier, cfg, smoke=False):
    calls = []

    def fake_check(component, source, name, ok, **kwargs):
        calls.append((name, ok))

    monkeypatch.setitem(lib, "check", fake_check)
    ctx = SimpleNamespace(smoke=smoke, component="c", rid="r")
    ev = lib["Evaluator"](ctx, {"spec": {}, **cfg})
    ev.frames["eval"], ev.frames["validation"] = held, earlier
    lib["check_partition_integrity"](ctx, ev)
    return calls


def test_integrity_requires_the_evaluated_period_to_follow_validation(lib, monkeypatch):
    cfg = {"blocks": {"by": "row"}, "time_col": "d"}
    held = pd.DataFrame({"d": ["2025-03-01", "2025-03-05"]})
    early = pd.DataFrame({"d": ["2024-12-30", "2025-01-02"]})
    forward = _integrity(lib, monkeypatch, held, early, cfg)
    backward = _integrity(lib, monkeypatch, early, held, cfg)
    assert forward == [("evaluated_partition_after_validation", True)]
    assert backward == [("evaluated_partition_after_validation", False)]


def test_integrity_requires_disjoint_groups_and_skips_smoke_runs(lib, monkeypatch):
    cfg = {"blocks": {"by": "group", "col": "group_key"}}
    held = pd.DataFrame({"group_key": ["u1", "u2"]})
    early = pd.DataFrame({"group_key": ["u2", "u3"]})
    found = _integrity(lib, monkeypatch, held, early, cfg)
    assert found == [("evaluated_partition_shares_no_group", False)]
    assert _integrity(lib, monkeypatch, held, early, cfg, smoke=True) == []


def test_every_task_has_a_specification_and_an_evaluator(lib):
    assert set(lib["EVAL_TASKS"]) == {t["task_id"] for t in lib["TASKS"]}
    for cfg in lib["EVAL_TASKS"].values():
        assert lib["EVALUATOR_NAMES"][cfg["kind"]] in lib
        assert cfg["blocks"]["by"] in ("month", "group", "row")


def test_row_fraction_is_read_from_the_recorded_parameters(lib):
    models = [{"params": "{'row_fraction': 0.7}"}, {"params": None}]
    assert lib["row_fraction_of"](models) == pytest.approx(0.7)
    assert lib["row_fraction_of"]([{"params": "{}"}]) == pytest.approx(1.0)


def test_recorded_settings_are_numbers_where_they_are_used_as_numbers(lib):
    d = lib["EVAL_SPEC_DEFAULTS"]
    assert int(d["bootstrap_resamples"]) == 200
    assert float(d["degradation_flag_relative"]) == pytest.approx(0.2)
    assert int(d["min_bootstrap_blocks"]) >= 2
    assert re.fullmatch(r"\d+", d["bootstrap_seed"])


# --- fewer statements: held rows, manifest read once, summary in memory --------------


class _FakeWriter:
    def __init__(self, frame):
        self.frame = frame

    def format(self, _name):
        return self

    def mode(self, _name):
        return self

    def saveAsTable(self, full):
        self.frame.sink.append((full, self.frame.count))


class _FakeFrame:
    def __init__(self, count, sink):
        self.count = count
        self.sink = sink
        self.write = _FakeWriter(self)

    def unionByName(self, other):
        return _FakeFrame(self.count + other.count, self.sink)


@pytest.fixture
def fake_table_writes(lib, monkeypatch):
    sink = []
    monkeypatch.setitem(lib, "_as_table_rows", lambda df, table, full, eco: df)
    return sink


def test_rows_inside_a_buffered_block_are_appended_once_at_its_end(
    lib, fake_table_writes
):
    sink = fake_table_writes
    with lib["buffered_model_rows"]():
        lib["append_model_rows"](
            _FakeFrame(1, sink), "candidate_results", ecosystem="energy"
        )
        lib["append_model_rows"](
            _FakeFrame(2, sink), "candidate_results", ecosystem="energy"
        )
        assert sink == []
    assert [count for _full, count in sink] == [3]


def test_rows_of_a_failed_block_are_still_appended(lib, fake_table_writes):
    sink = fake_table_writes
    with (
        pytest.raises(RuntimeError, match="boom"),
        lib["buffered_model_rows"](),
    ):
        lib["append_model_rows"](
            _FakeFrame(2, sink), "candidate_results", ecosystem="energy"
        )
        raise RuntimeError("boom")
    assert [count for _full, count in sink] == [2]
    assert lib["_ROW_BUFFER"]["open"] is False


def test_an_immediate_row_is_appended_inside_a_buffered_block(lib, fake_table_writes):
    sink = fake_table_writes
    with lib["buffered_model_rows"]():
        lib["append_model_rows"](
            _FakeFrame(1, sink),
            "task_run_context",
            ecosystem="energy",
            immediate=True,
        )
        assert len(sink) == 1


def test_the_manifest_of_an_ecosystem_is_read_once(lib, monkeypatch):
    reads = []

    class Manifest:
        def select(self, *_columns):
            return self

        def collect(self):
            reads.append(1)
            return [
                {
                    "dataset_id": "a",
                    "freeze_status": "frozen",
                    "frozen_delta_version": 7,
                },
                {"dataset_id": "b", "freeze_status": "open", "frozen_delta_version": 3},
            ]

    monkeypatch.setitem(lib, "_MANIFESTS", {})
    monkeypatch.setitem(lib, "read_ml", lambda table, ecosystem: Manifest())
    assert lib["frozen_version"]("a", "energy") == 7
    assert lib["frozen_version"]("a", "energy") == 7
    with pytest.raises(RuntimeError, match="not frozen"):
        lib["frozen_version"]("b", "energy")
    assert len(reads) == 1


def _registry_reads(lib, monkeypatch, rows_by_table, dataset_id="d"):
    """Replace the registry reader with one that returns the given column names of
    one dataset."""

    class Column:
        def __eq__(self, _other):
            return self

        def __and__(self, _other):
            return self

    class Registry:
        def __init__(self, names):
            self.names = names

        def filter(self, _condition):
            return self

        def select(self, *_columns):
            return self

        def collect(self):
            return [{"dataset_id": dataset_id, "column_name": n} for n in self.names]

    monkeypatch.setitem(lib, "_SKIP_READS", {})
    monkeypatch.setitem(lib, "F", SimpleNamespace(col=lambda _name: Column()))
    monkeypatch.setitem(
        lib, "read_ml", lambda table, ecosystem: Registry(rows_by_table.get(table, []))
    )


def test_a_replacement_column_stays_only_for_a_column_the_imputer_fitted(
    lib, monkeypatch
):
    _registry_reads(
        lib,
        monkeypatch,
        {
            "feature_contract": ["capacity_net_mw", "wind"],
            "imputer_parameters": ["wind"],
        },
        "zone_generation",
    )
    family = [
        "dataset_id",
        "partition",
        "capacity_net_mw",
        "capacity_net_mw_imputed",
        "capacity_net_mw_is_missing",
        "wind",
        "wind_imputed",
        "wind_is_missing",
        "other_dataset_column",
    ]
    ctx = SimpleNamespace(dataset_id="zone_generation", ecosystem="energy")
    assert lib["own_columns"](ctx, family) == [
        "partition",
        "capacity_net_mw",
        "wind",
        "wind_imputed",
        "wind_is_missing",
    ]


def test_a_column_named_by_the_task_file_keeps_its_replacement_when_fitted(
    lib, monkeypatch
):
    _registry_reads(lib, monkeypatch, {"imputer_parameters": ["lag7"]})
    ctx = SimpleNamespace(dataset_id="d", ecosystem="energy")
    columns = ["lag7", "lag7_imputed", "lag7_is_missing", "lag14_imputed"]
    assert lib["own_columns"](ctx, columns, {"baseline": {"column": "lag7"}}) == [
        "lag7",
        "lag7_imputed",
        "lag7_is_missing",
    ]


def test_only_the_replacement_of_a_kept_column_counts_as_dropped(lib):
    have = ["a", "a_imputed", "a_is_missing", "b_imputed", "hub_was_imputed", "hub"]
    kept = ["a", "hub", "hub_was_imputed"]
    assert lib["dropped_replacements"](have, kept) == {"a_imputed", "a_is_missing"}


def test_a_bundle_names_the_columns_it_reads_by_its_encoder_or_its_own_list(lib):
    tabular = SimpleNamespace(encoder=SimpleNamespace(features=["a", "b_imputed"]))
    spark_kind = SimpleNamespace(features=["c"])
    assert lib["bundle_features"](tabular) == {"a", "b_imputed"}
    assert lib["bundle_features"](spark_kind) == {"c"}
    assert lib["bundle_features"](object()) == set()


class _Cond:
    def __and__(self, _other):
        return self


class _Col:
    def __eq__(self, _other):
        return _Cond()

    def __ne__(self, _other):
        return _Cond()


class _Row(tuple):
    """A Spark `Row`: read by name, `asDict()`, and no `.get`."""

    def __new__(cls, **fields):
        row = super().__new__(cls, fields.values())
        row.fields = dict(fields)
        return row

    def __getitem__(self, key):
        return self.fields[key] if isinstance(key, str) else super().__getitem__(key)

    def asDict(self):
        return dict(self.fields)


class _Models:
    def __init__(self, names):
        self.names = names

    def filter(self, _condition):
        return self

    def select(self, *_columns):
        return self

    def distinct(self):
        return self

    def collect(self):
        return [_Row(model_name=n, mlflow_run_id=f"run_{n}") for n in self.names]


def _stale_check(lib, monkeypatch, family, kept, bundles):
    """Run the check with fake reads; `bundles` maps model name to a bundle or error."""
    loads = []

    def load(model):
        assert isinstance(model, dict)  # `load_bundle` calls `model.get`
        loads.append(model["model_name"])
        found = bundles[model["model_name"]]
        if isinstance(found, Exception):
            raise found
        return found

    task = SimpleNamespace(
        dataset_id="d", ecosystem="energy", frozen_version=3, task_id="d.t"
    )
    monkeypatch.setitem(lib, "_SKIP_READS", {})
    monkeypatch.setitem(lib, "TaskContext", lambda *_a, **_k: task)
    monkeypatch.setitem(lib, "TASK_BY_ID", {"d.t": {"fit": {}}})
    monkeypatch.setitem(lib, "ml_fqn", lambda *_a: "cat.schema.d")
    monkeypatch.setitem(lib, "dataset_table", lambda _d: "d")
    monkeypatch.setitem(
        lib,
        "spark",
        SimpleNamespace(sql=lambda _q: SimpleNamespace(columns=family)),
    )
    monkeypatch.setitem(lib, "own_columns", lambda _ctx, _cols, _spec: kept)
    monkeypatch.setitem(lib, "F", SimpleNamespace(col=lambda _n: _Col()))
    monkeypatch.setitem(lib, "read_model", lambda _t, ecosystem: _Models(list(bundles)))
    monkeypatch.setitem(lib, "load_bundle", load)
    return lib["models_read_dropped_columns"]("d.t", False), loads


def test_a_task_without_dropped_columns_loads_no_model(lib, monkeypatch):
    got, loads = _stale_check(
        lib, monkeypatch, ["a", "a_imputed"], ["a", "a_imputed"], {}
    )
    assert got is False
    assert loads == []


def test_a_model_that_reads_a_dropped_column_makes_the_task_train_again(
    lib, monkeypatch
):
    old = SimpleNamespace(encoder=SimpleNamespace(features=["a_imputed"]))
    new = SimpleNamespace(encoder=SimpleNamespace(features=["a"]))
    got, _loads = _stale_check(
        lib, monkeypatch, ["a", "a_imputed"], ["a"], {"ridge": new, "gbt": old}
    )
    assert got is True


def test_models_of_the_current_column_rule_leave_the_task_as_it_is(lib, monkeypatch):
    new = SimpleNamespace(encoder=SimpleNamespace(features=["a"]))
    got, loads = _stale_check(
        lib, monkeypatch, ["a", "a_imputed"], ["a"], {"ridge": new, "gbt": new}
    )
    assert got is False
    assert sorted(loads) == ["gbt", "ridge"]


def test_a_model_that_cannot_be_read_does_not_stop_the_check(lib, monkeypatch, capsys):
    old = SimpleNamespace(encoder=SimpleNamespace(features=["a_imputed"]))
    got, _loads = _stale_check(
        lib,
        monkeypatch,
        ["a", "a_imputed"],
        ["a"],
        {"broken": RuntimeError("no file"), "gbt": old},
    )
    assert got is True
    assert "broken: not read (RuntimeError)" in capsys.readouterr().out


def test_the_training_notebook_checks_the_stored_models_before_it_skips_a_task():
    text = _function_text("train_reason")
    assert text.index("models_read_dropped_columns(") < text.index(
        "train_stale_reason("
    )
    notebook = (Path(__file__).parents[2] / "databricks/models/train.py").read_text(
        encoding="utf-8"
    )
    assert "train_reason(task_id, rid, SMOKE, RETRAIN)" in notebook
    assert "train_is_current" not in notebook


class _FailedRows(_Models):
    def collect(self):
        return [_Row(task_id=n) for n in self.names]


def test_a_task_with_a_failed_result_row_is_found_in_the_result_table(c, monkeypatch):
    spark = SimpleNamespace(catalog=SimpleNamespace(tableExists=lambda _t: True))
    monkeypatch.setitem(c, "_SKIP_READS", {})
    monkeypatch.setitem(c, "spark", spark)
    monkeypatch.setitem(c, "model_fqn", lambda *_a: "cat.schema.evaluation_results")
    monkeypatch.setitem(c, "F", SimpleNamespace(col=lambda _n: _Col()))
    monkeypatch.setitem(c, "read_model", lambda _t, ecosystem: _FailedRows(["a.x"]))
    assert c["has_failed_model"]("evaluation_results", "energy", "a.x", False)
    assert not c["has_failed_model"]("evaluation_results", "energy", "b.y", False)


class _FailedDetails(_Models):
    """Failed rows as (task id, detail) pairs."""

    def collect(self):
        return [_Row(task_id=t, detail=d) for t, d in self.names]


@pytest.mark.parametrize(
    ("detail", "version"),
    [
        ("fit_version=2; TimeoutError: x", 2),
        ("fit_version=12; ValueError: x", 12),
        ("TimeoutError: gbt_spark t: timeout after 7200 s", 0),
        ("fit_version=; KeyError: x", 0),
        (None, 0),
    ],
)
def test_the_fit_version_of_a_failed_row_is_read_from_its_detail(c, detail, version):
    assert c["failed_fit_version"](detail) == version


def test_only_a_failure_of_an_older_fit_version_makes_a_task_retry(c, monkeypatch):
    now = c["MODEL_FIT_VERSION"]
    rows = [
        ("old.none", "TimeoutError: timeout after 7200 s"),
        ("old.one", f"fit_version={now - 1}; ValueError: x"),
        ("new.one", f"fit_version={now}; BoostingTooSlow: estimated 9070 s"),
    ]
    spark = SimpleNamespace(catalog=SimpleNamespace(tableExists=lambda _t: True))
    monkeypatch.setitem(c, "_SKIP_READS", {})
    monkeypatch.setitem(c, "spark", spark)
    monkeypatch.setitem(c, "model_fqn", lambda *_a: "cat.schema.candidate_results")
    monkeypatch.setitem(c, "F", SimpleNamespace(col=lambda _n: _Col()))
    monkeypatch.setitem(c, "read_model", lambda _t, ecosystem: _FailedDetails(rows))
    retry = c["has_retryable_failure"]
    assert retry("candidate_results", "energy", "old.none", False)
    assert retry("candidate_results", "energy", "old.one", False)
    assert not retry("candidate_results", "energy", "new.one", False)
    assert not retry("candidate_results", "energy", "other.task", False)


def test_a_task_without_a_result_table_has_nothing_to_retry(c, monkeypatch):
    spark = SimpleNamespace(catalog=SimpleNamespace(tableExists=lambda _t: False))
    monkeypatch.setitem(c, "_SKIP_READS", {})
    monkeypatch.setitem(c, "spark", spark)
    monkeypatch.setitem(c, "model_fqn", lambda *_a: "cat.schema.candidate_results")
    assert not c["has_retryable_failure"]("candidate_results", "energy", "a.x", False)


def test_the_training_skip_rule_asks_for_a_failure_of_an_older_fit_version():
    text = _function_text("train_stale_reason")
    assert "has_retryable_failure(" in text
    assert "has_failed_model" not in text


_FINISHED_AT_FP = "baseline_ok=True; fingerprint=fp"
_STOPPED_WITHOUT_ROW = (
    "the last run stopped at '{}' without an error row "
    "(cancelled, lost session or compute ended)"
)


@pytest.mark.parametrize(
    ("rows", "reason"),
    [
        ([], "never trained"),
        ([_context_row("data_ready", 5)], _STOPPED_WITHOUT_ROW.format("data_ready")),
        (
            [_context_row("failed", 5, detail="step=x; ValueError: bad; at a.py:1 f")],
            "the last run failed: step=x; ValueError: bad; at a.py:1 f",
        ),
        (
            [_context_row("interrupted", 5, detail="step=x; KeyboardInterrupt; at a")],
            "the last run was interrupted: step=x; KeyboardInterrupt; at a",
        ),
        (
            [_context_row("finished", 5, version=4, detail=_FINISHED_AT_FP)],
            "frozen version 4 -> 7",
        ),
        (
            [_context_row("finished", 5, detail="baseline_ok=True; fingerprint=old")],
            "the task file entry changed",
        ),
        (
            [_context_row("finished", 5, detail="baseline_ok=False; fingerprint=fp")],
            "the baseline of the last run failed",
        ),
    ],
)
def test_a_task_that_is_not_current_names_its_reason(c, rows, reason):
    assert c["run_stale_reason"](rows, 7, "fp") == reason
    assert not c["run_is_current"](rows, 7, "fp")


def test_the_latest_context_row_decides_the_reason(c):
    rows = [
        _context_row("finished", 5, detail=_FINISHED_AT_FP),
        _context_row("started", 9),
    ]
    assert c["run_stale_reason"](rows, 7, "fp") == _STOPPED_WITHOUT_ROW.format(
        "started"
    )


def test_a_task_trains_for_the_first_reason_found_and_keeps_its_models_otherwise(
    c, monkeypatch
):
    calls = []
    monkeypatch.setitem(c, "redo_task", lambda task_id, retrain: "t" in retrain)
    monkeypatch.setitem(
        c, "models_read_dropped_columns", lambda *_a: calls.append("dropped") or False
    )
    monkeypatch.setitem(c, "train_stale_reason", lambda *_a: "frozen version 4 -> 5")
    assert c["train_reason"]("t", "r", False, ("t",)) == (True, "named in RETRAIN")
    assert calls == []
    assert c["train_reason"]("t", "r", False, ()) == (False, "frozen version 4 -> 5")
    monkeypatch.setitem(c, "models_read_dropped_columns", lambda *_a: True)
    assert c["train_reason"]("t", "r", False, ()) == (
        True,
        "a stored model reads a dropped column",
    )
    monkeypatch.setitem(c, "models_read_dropped_columns", lambda *_a: False)
    monkeypatch.setitem(c, "train_stale_reason", lambda *_a: None)
    assert c["train_reason"]("t", "r", False, ()) == (False, None)


def test_the_preview_cell_comes_before_the_tabular_cell_and_trains_nothing():
    text = (Path(__file__).parents[2] / "databricks/models/train.py").read_text(
        encoding="utf-8"
    )
    cell = text.split("# DBTITLE 1,Preview of the tasks that train")[1]
    cell = cell.split("# COMMAND ----------")[0]
    assert text.index("Preview of the tasks that train") < text.index("Tabular tasks")
    assert "train_reason(" in cell
    assert "run_task(" not in cell and "run_saved(" not in cell
    assert "skipped.append(" not in cell


def _notebook_text(name: str) -> str:
    return (Path(__file__).parents[2] / "databricks/models" / name).read_text(
        encoding="utf-8"
    )


def test_the_preview_prints_one_line_for_each_task_as_it_is_decided():
    cell = _notebook_text("train.py").split("# DBTITLE 1,Preview of the tasks")[1]
    loop = cell.split("# COMMAND ----------")[0].split("enumerate(TASKS, 1)")[1]
    assert 'print(f"TRAIN {_n} of' in loop
    assert 'print(f"SKIP  {_n} of' in loop
    assert "forget_skip_reads(" not in cell


def test_a_notebook_drops_the_stored_reads_after_a_task_ran_and_not_before():
    train = _notebook_text("train.py")
    assert train.index("run_task(task_id") < train.index("forget_skip_reads(task_id)")
    assert train.index("forget_task_outcome(") < train.index("run_saved(t[")
    evaluate = _notebook_text("evaluate.py")
    assert evaluate.index("evaluate()") < evaluate.index("forget_skip_reads(task_id)")
    assert evaluate.index("forget_task_outcome(") < evaluate.index("run_saved(task_id")


@pytest.mark.parametrize("name", ["profile_entry", "monitor_entry"])
def test_an_operate_step_that_wrote_drops_the_stored_key_reads(name):
    assert "forget_skip_reads(entry[" in _function_text(name)


def test_the_column_tables_are_read_once_for_all_datasets_of_an_ecosystem(
    lib, monkeypatch
):
    reads = []

    class Table:
        def __init__(self, name):
            self.name = name

        def filter(self, _condition):
            return self

        def select(self, *_columns):
            return self

        def collect(self):
            reads.append(self.name)
            if self.name != "feature_contract":
                return []
            return [
                {"dataset_id": "a", "column_name": "x"},
                {"dataset_id": "b", "column_name": "y"},
            ]

    monkeypatch.setitem(lib, "_SKIP_READS", {})
    monkeypatch.setitem(lib, "F", SimpleNamespace(col=lambda _name: _Col()))
    monkeypatch.setitem(lib, "read_ml", lambda table, ecosystem: Table(table))
    one = SimpleNamespace(dataset_id="a", ecosystem="energy")
    two = SimpleNamespace(dataset_id="b", ecosystem="energy")
    columns = ["x", "y", "partition"]
    assert lib["own_columns"](one, columns) == ["x", "partition"]
    assert lib["own_columns"](two, columns) == ["y", "partition"]
    assert reads == ["feature_contract", "null_class_registry", "imputer_parameters"]


def test_a_task_that_ran_drops_the_stored_reads_of_its_ecosystem_only(lib, monkeypatch):
    kept = {
        ("context", "task_run_context", "weather", False),
        ("dropped", "energy", "t.b"),
        ("own_tables", "energy"),
        ("rows", "candidate_results", "energy"),
    }
    store = dict.fromkeys(
        [
            *kept,
            ("context", "task_run_context", "energy", False),
            ("baseline", "candidate_results", "energy", False),
            ("failed", "evaluation_results", "energy", False),
            ("retry", "candidate_results", "energy", False),
            ("keys", "model_predictions", "energy", ("a",)),
            ("dropped", "energy", "t.a"),
        ],
        1,
    )
    monkeypatch.setitem(lib, "_SKIP_READS", store)
    monkeypatch.setitem(lib, "TASKS", [{"task_id": "t.a", "ecosystem": "energy"}])
    monkeypatch.setitem(lib, "CHECK_TASKS", [])
    lib["forget_skip_reads"]("t.a")
    assert set(store) == kept


def test_a_second_check_of_a_task_reads_what_the_first_run_stored(lib, monkeypatch):
    stored = []

    class Frame:
        def filter(self, _condition):
            return self

        def select(self, *_columns):
            return self

        def collect(self):
            return [_Row(**r) for r in stored]

    monkeypatch.setitem(lib, "_SKIP_READS", {})
    monkeypatch.setitem(lib, "TASKS", [{"task_id": "t.a", "ecosystem": "energy"}])
    monkeypatch.setitem(lib, "CHECK_TASKS", [])
    monkeypatch.setitem(lib, "F", SimpleNamespace(col=lambda _name: _Col()))
    catalog = SimpleNamespace(tableExists=lambda _table: True)
    monkeypatch.setitem(lib, "spark", SimpleNamespace(catalog=catalog))
    monkeypatch.setitem(lib, "model_fqn", lambda *_args: "table")
    monkeypatch.setitem(lib, "read_model", lambda _table, ecosystem: Frame())
    assert lib["context_rows"]("energy", "t.a", False) == []
    stored.append(
        {
            "task_id": "t.a",
            "status": "finished",
            "frozen_delta_version": 7,
            "detail": None,
            "recorded_at": 1,
        }
    )
    assert lib["context_rows"]("energy", "t.a", False) == []
    lib["forget_skip_reads"]("t.a")
    assert [r["status"] for r in lib["context_rows"]("energy", "t.a", False)] == [
        "finished"
    ]


def test_a_task_that_runs_again_leaves_the_outcome_lists_of_the_earlier_try(lib):
    failed = [("t.a", "boom"), ("t.b", "late")]
    skipped = ["t.a", "t.c"]
    lib["forget_task_outcome"]("t.a", failed, skipped)
    assert failed == [("t.b", "late")]
    assert skipped == ["t.c"]


def _raised(exc):
    try:
        raise exc
    except BaseException as caught:
        return caught


def test_a_stop_detail_names_the_step_the_error_and_the_last_frame(lib):
    detail = lib["task_stop_detail"](
        "reading the frozen data", _raised(ValueError("bad"))
    )
    assert detail.startswith(
        "step=reading the frozen data; ValueError: bad; at test_model_fit_evaluate.py:"
    )
    assert detail.endswith(" _raised")


@pytest.mark.parametrize(
    ("exc", "status"),
    [(ValueError("bad"), "failed"), (KeyboardInterrupt(), "interrupted")],
)
def test_a_stop_is_recorded_as_failed_or_as_interrupted(lib, monkeypatch, exc, status):
    rows = []
    monkeypatch.setitem(lib, "session_was_lost", lambda: False)
    monkeypatch.setitem(
        lib, "record_task_context", lambda _ctx, st, **kw: rows.append((st, kw))
    )
    lib["record_task_stop"](SimpleNamespace(), "a step", _raised(exc))
    assert [row[0] for row in rows] == [status]
    assert rows[0][1]["detail"].startswith("step=a step; ")


def test_a_stop_after_a_lost_session_writes_no_row(lib, monkeypatch):
    rows = []
    monkeypatch.setitem(lib, "session_was_lost", lambda: True)
    monkeypatch.setitem(lib, "record_task_context", lambda *a, **k: rows.append(a))
    lib["record_task_stop"](SimpleNamespace(), "a step", _raised(ValueError("bad")))
    assert rows == []


def _run_task_with(lib, monkeypatch, read=None, runner=None):
    """`run_task` with fake steps; the list gets (step, error type) of each stop."""
    stops = []
    ctx = SimpleNamespace(redo=False)
    monkeypatch.setitem(lib, "TaskContext", lambda *_args: ctx)
    monkeypatch.setitem(lib, "TASK_BY_ID", {"t": {"runner": "r", "fit": {}}})
    monkeypatch.setitem(lib, "RUNNERS", {"r": "fake_runner"})
    monkeypatch.setitem(lib, "read_frozen", read or (lambda _ctx: "frame"))
    monkeypatch.setitem(lib, "prepare_frame", lambda _task, df, _ctx: df)
    monkeypatch.setitem(lib, "fake_runner", runner or (lambda *_args: None))
    monkeypatch.setitem(
        lib,
        "record_task_stop",
        lambda _ctx, step, exc, **_kw: stops.append((step, type(exc))),
    )
    return stops


def test_a_task_that_cannot_read_its_data_records_the_step_and_raises(lib, monkeypatch):
    def read(_ctx):
        raise ValueError("no data")

    stops = _run_task_with(lib, monkeypatch, read=read)
    with pytest.raises(ValueError, match="no data"):
        lib["run_task"]("t", "rid", False)
    assert stops == [("reading the frozen data", ValueError)]


def test_a_cancel_inside_the_runner_is_recorded_and_raised_again(lib, monkeypatch):
    def runner(*_args):
        raise KeyboardInterrupt

    stops = _run_task_with(lib, monkeypatch, runner=runner)
    with pytest.raises(KeyboardInterrupt):
        lib["run_task"]("t", "rid", False)
    assert stops == [("running the r runner", KeyboardInterrupt)]


def test_a_task_that_ends_well_records_no_stop(lib, monkeypatch):
    stops = _run_task_with(lib, monkeypatch)
    lib["run_task"]("t", "rid", False)
    assert stops == []


def test_an_evaluation_that_fails_is_recorded_in_the_evaluation_context(
    lib, monkeypatch
):
    stops = []

    def broken(_ctx):
        raise ValueError("bad")

    monkeypatch.setitem(lib, "_run_evaluator", broken)
    monkeypatch.setitem(
        lib,
        "record_task_stop",
        lambda _ctx, step, _exc, table=None: stops.append((step, table)),
    )
    with pytest.raises(ValueError, match="bad"):
        lib["run_evaluator"](SimpleNamespace())
    assert stops == [("evaluation", lib["EVAL_CONTEXT_TABLE"])]


def test_a_failed_candidate_carries_the_fit_version_in_its_detail(lib, recorded):
    def broken():
        raise ValueError("bad shape")

    assert lib["run_candidate"](_candidate_context(), "m", "tabular", broken) is None
    detail = recorded[0][7]
    assert detail == f"fit_version={lib['MODEL_FIT_VERSION']}; ValueError: bad shape"
    assert lib["failed_fit_version"](detail) == lib["MODEL_FIT_VERSION"]


def test_a_stored_model_downloads_without_a_progress_bar(lib, monkeypatch):
    name = "MLFLOW_ENABLE_ARTIFACTS_PROGRESS_BAR"
    monkeypatch.setenv(name, "true")
    monkeypatch.delenv(name)
    got = {}

    def download(artifact_uri, **_kwargs):
        got.update(uri=artifact_uri, bar=os.environ.get(name))
        return "local"

    fake = SimpleNamespace(artifacts=SimpleNamespace(download_artifacts=download))
    monkeypatch.setitem(sys.modules, "mlflow", fake)
    assert lib["bundle_file"]({"mlflow_run_id": "r1"}) == "local"
    assert got == {"uri": "runs:/r1/candidate/candidate.pkl", "bar": "false"}


@pytest.mark.parametrize("name", ["spark_level_errors", "spark_level_bins"])
def test_a_row_without_a_level_forms_the_level_nan_on_spark(name):
    assert 'spark_text(level).alias("lv")' in _function_text(name)


_OLD_FORM_SOURCE = """
class Session:
    def __reduce__(self):
        return (_expired, ("Expected session ID does not match active session ID",))


def _expired(message):
    raise AssertionError(message)


spark = STALE


class SparkTabularBundle:
    def __init__(self, name, task, features, stats, model_path):
        self.name = name
        self.task = task
        self.features = list(features)
        self.stats = stats
        self.model_path = model_path

    def __getstate__(self):
        return dict(self.__dict__)

    def predict(self, pdf):
        return spark


class Other:
    def use(self):
        return spark


class BaselineModel:
    def __init__(self, kind, **state):
        self.kind = kind
        self.state = state
"""


def _old_form_pickle(tmp_path, monkeypatch, name, stale, build):
    """Store an object of a class that is held by value, as the training notebook did.
    `stale` is the text of the global that the methods name."""
    import importlib
    import sys

    import cloudpickle

    source = _OLD_FORM_SOURCE.replace("STALE", stale)
    (tmp_path / f"{name}.py").write_text(source, encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()
    module = importlib.import_module(name)
    cloudpickle.register_pickle_by_value(module)
    try:
        blob = cloudpickle.dumps(build(module))
    finally:
        cloudpickle.unregister_pickle_by_value(module)
        sys.modules.pop(name, None)
    path = tmp_path / f"{name}.pkl"
    path.write_bytes(blob)
    return path


def _old_bundle(module, stats=None):
    stats = {"a": [1.0, 2.0]} if stats is None else stats
    return module.SparkTabularBundle("ridge_spark", "regression", ["a"], stats, "/v/m")


def test_an_old_spark_pickle_that_fails_to_load_is_read_as_plain_data(
    lib, monkeypatch, tmp_path, capsys
):
    import cloudpickle

    path = _old_form_pickle(
        tmp_path, monkeypatch, "old_form_a", "Session()", _old_bundle
    )
    with pytest.raises(AssertionError, match="session ID"):
        cloudpickle.loads(path.read_bytes())
    monkeypatch.setitem(lib, "bundle_file", lambda _model: str(path))
    bundle = lib["load_bundle"]({"mlflow_run_id": "run", "model_name": "ridge_spark"})
    assert type(bundle) is lib["SparkTabularBundle"]
    assert (bundle.name, bundle.task, bundle.features) == (
        "ridge_spark",
        "regression",
        ["a"],
    )
    assert (bundle.stats, bundle.model_path) == ({"a": [1.0, 2.0]}, "/v/m")
    assert "old Spark pickle read as plain data" in capsys.readouterr().out


def test_an_old_spark_pickle_that_loads_is_built_again_with_the_running_class(
    lib, monkeypatch, tmp_path
):
    import cloudpickle

    path = _old_form_pickle(tmp_path, monkeypatch, "old_form_b", '"old"', _old_bundle)
    loaded = cloudpickle.loads(path.read_bytes())
    assert type(loaded) is not lib["SparkTabularBundle"]
    monkeypatch.setitem(lib, "bundle_file", lambda _model: str(path))
    bundle = lib["load_bundle"]({"mlflow_run_id": "run"})
    assert type(bundle) is lib["SparkTabularBundle"]
    assert (bundle.features, bundle.model_path) == (["a"], "/v/m")


def test_a_baseline_stored_by_value_is_built_again_with_the_running_class(
    lib, monkeypatch, tmp_path
):
    import cloudpickle

    path = _old_form_pickle(
        tmp_path,
        monkeypatch,
        "old_form_e",
        '"old"',
        lambda module: module.BaselineModel("column", column="c", fallback=2.0),
    )
    loaded = cloudpickle.loads(path.read_bytes())
    assert not isinstance(loaded, lib["BaselineModel"])
    monkeypatch.setitem(lib, "bundle_file", lambda _model: str(path))
    bundle = lib["load_bundle"]({"mlflow_run_id": "run"})
    assert isinstance(bundle, lib["BaselineModel"])
    assert (bundle.kind, bundle.state) == ("column", {"column": "c", "fallback": 2.0})


def test_a_baseline_of_the_running_class_is_returned_as_it_is(lib):
    baseline = lib["BaselineModel"]("constant", value=0.5)
    assert lib["bundle_from_pickle"](baseline) is baseline


def test_a_pickle_that_is_not_a_spark_bundle_keeps_its_load_error(
    lib, monkeypatch, tmp_path
):
    path = _old_form_pickle(
        tmp_path, monkeypatch, "old_form_c", "Session()", lambda module: module.Other()
    )
    monkeypatch.setitem(lib, "bundle_file", lambda _model: str(path))
    with pytest.raises(AssertionError, match="session ID"):
        lib["load_bundle"]({"mlflow_run_id": "run"})


def test_an_old_spark_state_with_a_value_that_is_not_plain_data_is_refused(
    lib, monkeypatch, tmp_path
):
    path = _old_form_pickle(
        tmp_path,
        monkeypatch,
        "old_form_d",
        '"old"',
        lambda module: _old_bundle(module, stats={"a": module.Session()}),
    )
    monkeypatch.setitem(lib, "bundle_file", lambda _model: str(path))
    with pytest.raises(AssertionError, match="session ID"):
        lib["load_bundle"]({"mlflow_run_id": "run"})
    assert lib["old_spark_bundle"](str(path)) is None


def test_a_stub_is_found_inside_nested_values_and_a_missing_field_is_refused(lib):
    stub = lib["OldPickleStub"]()
    assert lib["holds_stub"]({"a": [1, (2, stub)]}) is True
    assert lib["holds_stub"]({"a": [1, (2, {3})]}) is False
    state = {
        "name": "n",
        "task": "t",
        "features": ["a"],
        "stats": {},
        "model_path": "p",
    }
    assert lib["spark_bundle_from_state"]({**state, "stats": stub}) is None
    assert (
        lib["spark_bundle_from_state"]({k: v for k, v in state.items() if k != "task"})
        is None
    )
    assert lib["spark_bundle_from_state"](state).model_path == "p"


def _finishing_context(summary):
    return SimpleNamespace(
        summary=summary,
        primary_metric="mae",
        task_id="task.one",
        rid="r",
        component="models/train/task.one",
        fingerprint=lambda: "fp",
    )


@pytest.mark.parametrize(
    ("summary", "expected"),
    [
        ([("naive", "baseline", "ok", 3.0), ("m", "candidate", "ok", 2.0)], True),
        ([("naive", "baseline", "failed", None), ("m", "candidate", "ok", 2.0)], False),
        ([("m", "candidate", "ok", 2.0)], False),
    ],
)
def test_the_baseline_check_reads_the_results_held_in_memory(
    lib, monkeypatch, capsys, summary, expected
):
    contexts, checks = [], []
    monkeypatch.setitem(
        lib,
        "record_task_context",
        lambda ctx, status, **kw: contexts.append((status, kw)),
    )
    monkeypatch.setitem(lib, "check", lambda *args, **kw: checks.append(args[3]))
    lib["finish_task"](_finishing_context(summary))
    assert checks == [expected]
    assert contexts[0][0] == "finished"
    assert f"baseline_ok={expected}" in contexts[0][1]["detail"]
    assert "mae=" in capsys.readouterr().out


# --- the all-rows path on Spark --------------------------------------------------


_MODEL_LIB = (
    Path(__file__).resolve().parents[2] / "databricks" / "models" / "_model_lib.py"
)

# the datasets that were capped at the build or fitted on a fraction of their rows
_LARGE_DATASETS = (
    "variant_reclassification",
    "faers_outcome",
    "depmap_essentiality",
    "gtex_expression",
    "gene_disease_progression",
    "mhc_binding",
    "allele_frequency",
    "unit_decommissioning",
    "train_arrival_delay",
    "train_cancellation",
    "parcel_late_completion",
    "parcel_duration",
    "rail_waybill_revenue",
    "vessel_next_position",
    "variant_pathogenicity",
    "variant_high_impact",
    "variant_carrier_screening",
    "variant_actionable_rare",
    "benchmark_gnomad_balanced",
)


class _Type:
    def __init__(self, name):
        self.name = name

    def simpleString(self):
        return self.name


class _Frame:
    """A stand-in for a Spark frame: `limit(n).toPandas()` returns n rows at most."""

    def __init__(self, rows, taken=None):
        self.rows, self.taken = rows, taken

    def select(self, *columns):
        return self

    def limit(self, n):
        return _Frame(min(self.rows, n))

    def toPandas(self):
        return pd.DataFrame({"partition": ["train"] * self.rows, "x": range(self.rows)})


def _function_text(name: str) -> str:
    text = _MODEL_LIB.read_text(encoding="utf-8")
    start = text.index(f"def {name}(")
    return text[start : text.index("\n\n\n", start)]


# --- the size rule: no row is ever sampled -------------------------------------


def test_a_frame_above_the_cap_raises_and_is_never_sampled(lib, monkeypatch):
    monkeypatch.setitem(lib, "training_row_cap", lambda n_columns: 5)
    with pytest.raises(lib["TooManyRows"], match="do not fit in driver memory") as hit:
        lib["to_training_frame"](_Frame(8), key_cols=["x"], columns=["partition", "x"])
    assert hit.value.cap == 5
    assert isinstance(hit.value, RuntimeError)


def test_a_frame_within_the_cap_is_loaded_whole_with_the_fraction_one(lib, monkeypatch):
    monkeypatch.setitem(lib, "training_row_cap", lambda n_columns: 5)
    pdf, fraction = lib["to_training_frame"](
        _Frame(4), key_cols=["x"], columns=["partition", "x"]
    )
    assert len(pdf) == 4
    assert fraction == 1.0


def test_the_loader_has_no_hash_sample_left():
    text = _function_text("to_training_frame")
    assert "xxhash64" not in text
    assert "bucket" not in text


def test_the_capacity_follows_the_memory_with_a_floor_and_a_ceiling(lib, monkeypatch):
    monkeypatch.setitem(lib, "library_available", lambda name: False)
    assert lib["driver_row_capacity"](30, 6_000_000) == 6_000_000
    assert lib["driver_row_capacity"](30, 500) == 10_000


# --- the settings of the Spark models ------------------------------------------


def test_the_logistic_penalty_matches_the_sklearn_setting(lib):
    # sklearn: C * summed loss + half the squared weights; Spark: mean loss +
    # regParam / 2 * squared weights, so regParam = 1 / (C * rows)
    assert lib["spark_logistic_penalty"](0.1, 1_000_000) == pytest.approx(1e-5)
    assert lib["spark_logistic_penalty"](10.0, 100) == pytest.approx(1e-3)


def test_the_ridge_penalty_matches_the_sklearn_setting(lib):
    assert lib["spark_ridge_penalty"](1.0, 1_000_000) == pytest.approx(1e-6)
    assert lib["spark_ridge_penalty"](100.0, 200) == pytest.approx(0.5)


def test_the_boosting_settings_follow_the_lightgbm_grid(lib):
    first = lib["spark_boosting_settings"](lib["GBT_GRID"][0])
    assert first == {
        "maxIter": 300,
        "stepSize": 0.05,
        "maxDepth": 5,
        "minInstancesPerNode": 20,
        "maxBins": 255,
        "seed": lib["MODEL_SEED"],
    }
    second = lib["spark_boosting_settings"](lib["GBT_GRID"][1])
    assert second["maxDepth"] == 4
    assert second["minInstancesPerNode"] == 50


def test_the_boosting_time_is_a_fixed_part_plus_a_part_for_each_tree(lib):
    estimate = lib["spark_boosting_estimate"]
    # 1 tree 60 s and 3 trees 100 s: 20 s for each tree, 40 s fixed
    assert estimate(60.0, 100.0, 300) == pytest.approx(6040.0)
    # a noisy probe where more trees ran faster gives no negative tree time
    assert estimate(50.0, 40.0, 300) == pytest.approx(50.0)


def _probe(lib, monkeypatch, fit_seconds):
    """Runs the probe; each fit moves the clock by the next number of seconds."""
    clock = [0.0]
    queue = list(fit_seconds)

    class _Estimator:
        def fit(self, frame):
            clock[0] += queue.pop(0)

    monkeypatch.setitem(lib, "_time", SimpleNamespace(time=lambda: clock[0]))
    monkeypatch.setitem(lib, "spark_estimator", lambda *args: _Estimator())
    lib["probe_boosting"](
        SimpleNamespace(task_id="task.one"),
        "classification",
        "gbt_spark",
        lib["GBT_GRID"][0],
        1000,
        "frame",
    )
    assert queue == []


def test_a_fit_that_ends_inside_the_limit_goes_on_after_the_probe(lib, monkeypatch):
    # estimate 6,040 s plus the probe 160 s is under 7,200 s
    _probe(lib, monkeypatch, [60.0, 100.0])


def test_a_fit_that_cannot_end_inside_the_limit_stops_after_the_probe(lib, monkeypatch):
    # 1 tree 100 s and 3 trees 160 s: 30 s for each tree, 9,070 s for 300 trees
    with pytest.raises(lib["BoostingTooSlow"], match="estimated 9070 s for 300 trees"):
        _probe(lib, monkeypatch, [100.0, 160.0])


def test_only_the_boosting_model_reads_the_validation_flag_for_early_stopping():
    estimator = _function_text("spark_estimator")
    assert estimator.count("validationIndicatorCol=SPARK_VALIDATION_FLAG") == 1
    assert estimator.index("validationIndicatorCol") > estimator.index("GBTRegressor")
    fit = _function_text("_spark_fit")
    assert 'if name == "gbt_spark":' in fit
    frame_at = fit.index("spark_boosting_frame(train, valid)")
    assert frame_at < fit.index("probe_boosting(") < fit.index(".fit(frame)")


def test_each_model_takes_the_first_grid_entry_as_the_tuning_rule_above_the_limit(lib):
    assert lib["spark_settings"]("logistic") == lib["LOGISTIC_GRID"][0]
    assert lib["spark_settings"]("ridge") == lib["RIDGE_GRID"][0]
    assert lib["spark_settings"]("gbt_lightgbm") == lib["GBT_GRID"][0]


# --- the encoder figures ---------------------------------------------------------


@pytest.mark.parametrize(
    ("type_name", "kind"),
    [
        ("boolean", "num"),
        ("int", "num"),
        ("double", "num"),
        ("decimal(10,2)", "num"),
        ("date", "date"),
        ("timestamp", "datetime"),
        ("timestamp_ntz", "datetime"),
        ("string", "text"),
    ],
)
def test_the_kind_of_a_column_follows_its_type(lib, type_name, kind):
    assert lib["spark_kind"](_Type(type_name)) == kind


def test_a_nested_column_has_no_encoding(lib):
    with pytest.raises(RuntimeError, match="no encoding on the all-rows path"):
        lib["spark_kind"](_Type("array<int>"))


def test_the_moments_count_the_missing_values_as_the_median(lib):
    # the column 1, 2, 3 and one missing value, which takes the median 2
    median, mean, std = lib["filled_moments"](4, 3, 6.0, 14.0, 2.0)
    filled = np.array([1.0, 2.0, 3.0, 2.0])
    assert median == 2.0
    assert mean == pytest.approx(filled.mean())
    assert std == pytest.approx(filled.std())


def test_a_column_without_spread_keeps_the_scale_one(lib):
    assert lib["filled_moments"](5, 5, 15.0, 45.0, 3.0) == (3.0, 3.0, 1.0)


def test_a_column_without_any_value_is_zero_with_the_scale_one(lib):
    assert lib["filled_moments"](5, 0, None, None, None) == (0.0, 0.0, 1.0)


# --- the models of a task ----------------------------------------------------------


def _context(task_id="demo.task"):
    return SimpleNamespace(task_id=task_id, ecosystem="logistics", rid="run1")


def test_the_models_of_a_classification_task_get_their_spark_names(lib):
    spec = {"models": ["logistic", "gbt_lightgbm"]}
    pairs = lib["spark_model_pairs"](_context(), spec, "classification")
    assert pairs == [("logistic", "logistic_spark"), ("gbt_lightgbm", "gbt_spark")]


def test_a_regression_task_needs_a_baseline_with_an_all_rows_form(lib):
    spec = {"models": ["ridge"], "baseline": {"kind": "train_mean"}}
    pairs = lib["spark_model_pairs"](_context(), spec, "regression")
    assert pairs == [("ridge", "ridge_spark")]
    with pytest.raises(RuntimeError, match="no all-rows path"):
        lib["spark_model_pairs"](_context(), {"models": ["ridge"]}, "regression")
    with pytest.raises(RuntimeError, match="no all-rows path"):
        lib["spark_model_pairs"](
            _context(),
            {"models": ["ridge"], "baseline": {"kind": "group_mean"}},
            "regression",
        )


@pytest.mark.parametrize(
    "spec",
    [
        {"models": ["logistic", "gbt_sklearn"]},
        {"models": ["logistic"], "quantile": ["quantile_gbt_lightgbm"]},
        {"models": ["logistic"], "diagnostic": {"name": "x"}},
        {"models": ["logistic"], "price": True},
    ],
)
def test_a_task_with_no_all_rows_form_stops_before_any_data_is_read(lib, spec):
    with pytest.raises(RuntimeError, match="demo.task: no all-rows path"):
        lib["spark_model_pairs"](_context(), spec, "classification")


def test_every_task_on_a_large_dataset_has_an_all_rows_path(lib):
    tasks = [t for t in lib["TASKS"] if t["dataset_id"] in _LARGE_DATASETS]
    assert {t["dataset_id"] for t in tasks} == set(_LARGE_DATASETS)
    for task in tasks:
        assert task["runner"] in ("classification", "regression")
        pairs = lib["spark_model_pairs"](
            _context(task["task_id"]), task["fit"], task["runner"]
        )
        assert pairs


def test_a_column_baseline_has_an_all_rows_form(lib):
    spec = {"models": ["ridge"], "baseline": {"kind": "column", "column": "x"}}
    pairs = lib["spark_model_pairs"](_context(), spec, "regression")
    assert pairs == [("ridge", "ridge_spark")]


@pytest.mark.parametrize(
    ("baseline", "expected"), [({"kind": "zero"}, 0.0), ({"kind": "train_mean"}, 4.0)]
)
def test_a_constant_baseline_on_spark_keeps_its_value(
    lib, monkeypatch, baseline, expected
):
    monkeypatch.setitem(lib, "F", SimpleNamespace(lit=lambda value: value))
    stats = {"label_mean": 4.0, "label_median": 3.0}
    value, model = lib["spark_baseline"]({"baseline": baseline}, stats, ["x"])
    assert value == expected
    assert list(model.predict(pd.DataFrame({"x": [1.0, 2.0]}))) == [expected] * 2


def test_the_column_baseline_on_spark_equals_the_one_on_pandas(lib, monkeypatch):
    class _Value:
        def cast(self, _):
            return self

        def otherwise(self, fallback):
            return fallback

    fake = SimpleNamespace(
        col=lambda name: _Value(), when=lambda *a: _Value(), lit=lambda value: value
    )
    monkeypatch.setitem(lib, "F", fake)
    monkeypatch.setitem(lib, "spark_finite", lambda name: name)
    train = pd.DataFrame({"x": [1.0, 2.0, 3.0], "y": [5.0, 7.0, 30.0]})
    spec = {"kind": "column", "column": "x"}
    fallback, model = lib["spark_baseline"](
        {"baseline": spec}, {"label_mean": 14.0, "label_median": 7.0}, ["x"]
    )
    assert fallback == 7.0
    frame = pd.DataFrame({"x": [4.0, np.nan]})
    assert list(model.predict(frame)) == [4.0, 7.0]
    same = lib["fit_baseline"](train, "y", spec)
    assert list(same.predict(frame)) == [4.0, 7.0]


def test_the_stored_table_holds_the_column_of_the_baseline():
    text = _MODEL_LIB.read_text(encoding="utf-8")
    start = text.index("def _spark_partition(")
    body = text[start : text.index("def _block_column(", start)]
    assert 'get("baseline") or {}).get("column")' in body
    assert "alias(EV_BASE)" in body


# --- the tasks that join the ecosystems -----------------------------------------------

_OWN_DATA = "_own_data"


def test_every_own_data_task_differs_from_its_task_only_by_the_left_out_features(lib):
    tasks = lib["TASK_BY_ID"]
    twins = [name for name in tasks if name.endswith(_OWN_DATA)]
    assert len(twins) == 8
    for name in twins:
        own, full = tasks[name], tasks[name.removesuffix(_OWN_DATA)]
        assert own["fit"]["drop"], name
        assert "drop" not in full["fit"], name
        assert {k: v for k, v in own["fit"].items() if k != "drop"} == full["fit"]
        same = [k for k in own if k not in ("task_id", "fit")]
        assert {k: own[k] for k in same} == {k: full[k] for k in same}


def test_only_the_minutes_task_reads_the_previous_stop(lib):
    context = lib["ML_SPEC"]["datasets"]["train_arrival_delay"]["contract"]["context"]
    assert context
    assert all(name.startswith("previous_stop_") for name in context)
    tasks = lib["TASK_BY_ID"]
    assert tasks["train_arrival_delay.delay"]["fit"]["drop"] == context
    assert "drop" not in tasks["train_arrival_delay.minutes"]["fit"]


def test_every_baseline_column_stays_in_the_own_data_task(lib):
    for task in lib["TASKS"]:
        baseline = task["fit"].get("baseline")
        if isinstance(baseline, dict) and task["task_id"].endswith(_OWN_DATA):
            assert baseline.get("column") not in task["fit"]["drop"], task["task_id"]


def test_the_spark_names_do_not_meet_the_names_of_the_pandas_models(lib):
    taken = set(lib["CLASSIFIERS"]) | set(lib["REGRESSORS"])
    assert not taken & set(lib["SPARK_MODEL_NAMES"])
    assert set(lib["SPARK_MODELS"]) <= taken


def test_the_forwarded_models_on_spark_are_found_by_name(lib):
    models = [
        {"model_name": "base_rate"},
        {"model_name": "logistic_spark"},
        {"model_name": "gbt_lightgbm"},
        {"model_name": "gbt_spark"},
    ]
    found = lib["spark_models_of"](models)
    assert [m["model_name"] for m in found] == ["logistic_spark", "gbt_spark"]


# --- the bundle and the model folder ----------------------------------------------


def test_the_model_folder_names_the_ecosystem_the_task_and_the_run(lib):
    ctx = _context("train_arrival_delay.delay")
    path = lib["spark_model_path"](ctx, "gbt_spark")
    assert path.endswith("/logistics/train_arrival_delay_delay/run1/gbt_spark")
    assert path.startswith("/Volumes/")


def _bundle(lib):
    return lib["SparkTabularBundle"](
        "gbt_spark", "classification", ["a", "b"], {"rows": 3}, "/Volumes/x/y/z"
    )


def test_a_frame_with_the_score_column_is_not_scored_again(lib):
    bundle = _bundle(lib)
    column = bundle.score_column()
    assert column == "__score__gbt_spark"
    frame = pd.DataFrame({column: np.array([0.25, 0.5], dtype="float32")})
    got = bundle.predict(frame)
    assert got.dtype == np.float64
    assert list(got) == [0.25, 0.5]


def test_the_loaded_model_is_not_pickled_with_the_bundle(lib):
    bundle = _bundle(lib)
    bundle._loaded = object()
    state = bundle.__getstate__()
    assert "_loaded" not in state
    assert state["model_path"] == "/Volumes/x/y/z"


def test_a_stored_spark_bundle_holds_plain_data_and_no_code(lib):
    import pickle

    bundle = _bundle(lib)
    bundle._loaded = object()
    stored = pickle.loads(pickle.dumps(bundle))
    assert type(stored) is dict
    assert stored[lib["SPARK_BUNDLE_MARK"]] is True
    assert stored["model_path"] == "/Volumes/x/y/z"
    assert b"createDataFrame" not in pickle.dumps(bundle)


def test_a_stored_spark_bundle_is_built_again_with_the_running_class(lib):
    bundle = _bundle(lib)
    import pickle

    rebuilt = lib["bundle_from_pickle"](pickle.loads(pickle.dumps(bundle)))
    assert type(rebuilt) is lib["SparkTabularBundle"]
    assert rebuilt.__dict__ == bundle.__dict__
    other = {"kind": "sklearn"}
    assert lib["bundle_from_pickle"](other) is other


def test_the_pickle_report_shows_a_session_id_and_a_plain_bundle(lib):
    import pickle

    session = "045b9cf3-ef15-4f1a-8ddb-1b522d6c80b9"
    old = pickle.dumps({"client": {"session_id": session}, "call": "createDataFrame"})
    report = lib["pickle_report"](old)
    assert report["uuids"] == [session]
    assert set(report["words"]) == {"session_id", "createDataFrame"}
    assert report["read"] == "complete"
    assert report["plain_bundle"] is False
    new = lib["pickle_report"](pickle.dumps(_bundle(lib)))
    assert new["plain_bundle"] is True
    assert new["uuids"] == [] and new["words"] == {}


def test_the_pickle_report_names_a_damaged_pickle_and_goes_on(lib):
    report = lib["pickle_report"](b"\x80\x05not a pickle")
    assert report["read"].startswith("stopped: ")


def test_the_pickle_cell_is_timed_and_reads_through_the_library():
    text = (Path(__file__).parents[2] / "databricks/models/evaluate.py").read_text(
        encoding="utf-8"
    )
    assert 'with timed_cell("Stored Spark pickles"):' in text
    assert "inspect_spark_bundles(ECOSYSTEMS)" in text
    assert text.index("inspect_spark_bundles(") < text.index("evaluate_tasks(tasks_of(")


# --- the structure of the Spark runner --------------------------------------------


def test_the_encoded_rows_are_written_once_and_every_fit_reads_them():
    text = _function_text("run_spark_tabular")
    assert text.count("store_temporary(") == 1
    assert "drop_temporary_tables()" in text
    fit = _function_text("_spark_fit")
    assert fit.count(".fit(frame)") == 1
    assert "store_temporary" not in fit
    assert fit.count("toPandas()") == 1


def test_the_statistics_come_from_aggregations_over_every_train_row(lib):
    text = _function_text("spark_statistics")
    # the text share, the row count and the label, and one pass for each column group
    assert len(re.findall(r"\.first\(\)", text)) == 3
    assert text.count(".agg(") == 3
    assert ".count()" in text
    assert "batches(list(enumerate(feats)), SPARK_STATISTICS_COLUMNS)" in text
    assert "sample" not in text


def test_one_statistics_statement_holds_at_most_two_hundred_expressions(lib):
    # four expressions for each column: the median sketch, the count and two sums
    assert 4 * lib["SPARK_STATISTICS_COLUMNS"] <= 200


def test_a_frame_without_train_rows_returns_before_any_column_pass():
    text = _function_text("spark_statistics")
    assert text.index('if not stats["rows"]:') < text.index("SPARK_STATISTICS_COLUMNS)")


def test_the_runners_take_the_spark_path_only_for_a_frame_that_does_not_fit():
    for name, task in (
        ("run_classification", "classification"),
        ("run_regression", "regression"),
    ):
        text = _function_text(name)
        assert "except TooManyRows" in text
        assert f'run_spark_tabular(ctx, df, spec, "{task}")' in text


# --- the group check, the list of failed tasks, and the scoring on Spark -----------


def test_a_calendar_split_without_group_keys_compares_the_block_dates(lib, monkeypatch):
    cfg = {"blocks": {"by": "group", "col": "d"}, "time_col": "d"}
    empty = [None, None]
    held = pd.DataFrame({"d": ["2026-05-01", "2026-05-02"], "group_key": empty})
    early = pd.DataFrame({"d": ["2026-04-29", "2026-04-30"], "group_key": empty})
    apart = _integrity(lib, monkeypatch, held, early, cfg)
    assert apart == [
        ("evaluated_partition_after_validation", True),
        ("evaluated_partition_shares_no_group", True),
    ]
    early = early.assign(d=["2026-04-30", "2026-05-01"])
    overlap = _integrity(lib, monkeypatch, held, early, cfg)
    assert ("evaluated_partition_shares_no_group", False) in overlap


def test_a_filled_group_key_is_still_the_group_of_the_check(lib, monkeypatch):
    cfg = {"blocks": {"by": "group", "col": "d"}}
    held = pd.DataFrame({"d": ["2026-05-01", "2026-05-02"], "group_key": ["u1", "u2"]})
    early = pd.DataFrame({"d": ["2026-04-01", "2026-04-02"], "group_key": ["u2", "u3"]})
    found = _integrity(lib, monkeypatch, held, early, cfg)
    assert found == [("evaluated_partition_shares_no_group", False)]


def test_no_group_check_runs_when_no_column_names_a_group(lib, monkeypatch):
    cfg = {"blocks": {"by": "group", "col": "group_key"}}
    empty = pd.DataFrame({"group_key": [None, None]})
    assert _integrity(lib, monkeypatch, empty, empty, cfg) == []


def test_the_guard_names_every_offender_up_to_its_limit(lib, monkeypatch):
    seen = []
    monkeypatch.setitem(lib, "check", lambda *args, **kwargs: seen.append(kwargs))
    lib["guard"]("c", "r", "n", [f"t{i}" for i in range(14)], "failed")
    assert all(f"'t{i}'" in seen[0]["detail"] for i in range(14))
    assert seen[0]["metric_value"] == 14.0
    limit = lib["GUARD_SHOWN_OFFENDERS"]
    lib["guard"]("c", "r", "n", [f"t{i}" for i in range(limit + 7)], "failed")
    assert seen[1]["detail"].endswith("and 7 more")
    assert seen[1]["metric_value"] == float(limit + 7)


def test_average_precision_from_groups_matches_the_row_version(lib):
    rng = np.random.default_rng(3)
    y, s = rng.integers(0, 2, 300), rng.random(300)
    order = np.argsort(-s)
    got = lib["ap_from_ordered_groups"](y[order], np.ones(300))
    assert got == pytest.approx(lib["average_precision"](y, s))


def test_rows_with_the_same_score_are_one_step_of_the_curve(lib):
    ap = lib["ap_from_ordered_groups"]
    assert ap([1, 0], [2, 2]) == pytest.approx(0.5)
    assert math.isnan(ap([0, 0], [2, 2]))


def test_levels_of_a_breakdown_are_the_most_frequent_in_label_order(lib):
    counts = {"b": 5, "a": 5, "c": 1, "d": 9}
    assert lib["level_keys"](counts, 3) == ["a", "b", "d"]


def test_the_bin_matrix_lists_the_bins_from_the_highest_score_down(lib):
    frame = pd.DataFrame(
        {
            "lv": ["x", "x", "y"],
            "b": [0.0, 2.0, 1.0],
            "pos": [1, 2, 3],
            "cnt": [4, 5, 6],
        }
    )
    pos, cnt = lib["bin_matrix"](frame, ["x", "y"], 3)
    assert pos.tolist() == [[2, 0, 1], [0, 3, 0]]
    assert cnt.tolist() == [[5, 0, 4], [0, 6, 0]]


def _spark_scored_task(lib, monkeypatch, classification: bool):
    """A tabular evaluator whose Spark queries are answered from a pandas frame, so
    that the driver code of the Spark path is compared with the driver path."""
    rng = np.random.default_rng(11)
    n = 90
    months = np.repeat(["2025-01", "2025-02", "2025-03"], n // 3)
    data = pd.DataFrame(
        {
            "d": pd.to_datetime(months + "-10"),
            "g": rng.choice(["a", "b"], n),
        }
    )
    data["month"], data["seg"] = months, data["g"]
    if classification:
        data["y"] = rng.integers(0, 2, n).astype(float)
        data["m"], data["b"] = rng.random(n), np.full(n, 0.4)
    else:
        data["y"] = rng.normal(10, 3, n)
        data["m"] = data["y"] + rng.normal(0, 1, n)
        data["b"] = data["y"] + rng.normal(0, 3, n)
    ev_month, ev_seg = lib["EV_MONTH"], lib["EV_SEGMENT"] + "g"

    def level_of(level):
        return data["month"] if level == ev_month else data["seg"]

    def level_errors(table, values, level):
        out = pd.DataFrame({"lv": sorted(level_of(level).unique())})
        grouped = data.groupby(level_of(level))
        out["rows"] = grouped.size().to_numpy(dtype=float)
        for name, column in values.items():
            err = (data[column] - data["y"]).abs()
            out[f"n_{name}"] = grouped[column].count().to_numpy(dtype=float)
            out[f"s_{name}"] = err.groupby(level_of(level)).sum().to_numpy()
        return out

    def edges(table, column):
        values = np.unique(data[column])
        return [float(v) for v in values[1:]]

    def level_bins(table, column, cuts, level):
        cell = np.searchsorted(np.asarray(cuts), data[column].to_numpy(), side="right")
        frame = pd.DataFrame(
            {"lv": level_of(level).to_numpy(), "b": cell.astype(float)}
        )
        frame["pos"], frame["cnt"] = (data["y"] > 0).astype(int).to_numpy(), 1
        out = frame.groupby(["lv", "b"], as_index=False)[["pos", "cnt"]].sum()
        return out

    monkeypatch.setitem(lib, "spark_level_errors", level_errors)
    monkeypatch.setitem(lib, "spark_score_edges", edges)
    monkeypatch.setitem(lib, "spark_level_bins", level_bins)
    if classification:
        ctx = _ctx("train_cancellation.canceled", True, "pr_auc")
    else:
        ctx = _ctx()
    cfg = {
        "spec": {"target": "y"},
        "blocks": {"by": "month", "col": "d"},
        "time_col": "d",
        "segments": ["g"],
    }
    spark = lib["TabularEvaluator"](ctx, cfg)
    table = SimpleNamespace(columns=[ev_month, ev_seg])
    spark.spark_parts = {
        "eval": SimpleNamespace(table=table, block=ev_month, rows=n),
    }
    # the expression of a model is the name of its column in the pandas frame
    scored = {
        k: lib["SparkScored"]({}, n, k, "eval", expr)
        for k, expr in (("model", "m"), ("base", "b"))
    }
    return data, spark, scored


def test_the_spark_breakdown_of_a_regression_equals_the_driver_breakdown(
    lib, monkeypatch
):
    data, spark, scored = _spark_scored_task(lib, monkeypatch, False)
    got = spark.segments(scored["model"])
    err = (data["m"] - data["y"]).abs().to_numpy()
    want = lib["breakdown"](
        data, lambda idx: float(err[idx].mean()), "mae", ["g"], "d", 2
    )
    assert got.keys() == want.keys()
    assert all(got[k] == pytest.approx(want[k]) for k in want)


def test_the_spark_interval_of_a_regression_equals_the_driver_interval(
    lib, monkeypatch
):
    data, spark, scored = _spark_scored_task(lib, monkeypatch, False)
    got = spark.interval(scored["model"], scored["base"])
    driver = _evaluator(
        lib, "TabularEvaluator", spark.ctx, blocks={"by": "month", "col": "d"}
    )
    driver.cfg["blocks"] = {"by": "month", "col": "d"}
    driver.frames["eval"] = data
    err_m = (data["m"] - data["y"]).abs().to_numpy()
    err_b = (data["b"] - data["y"]).abs().to_numpy()
    model = lib["Scored"]({}, len(data), lambda idx: float(err_m[idx].mean()))
    base = lib["Scored"]({}, len(data), lambda idx: float(err_b[idx].mean()))
    want = driver.interval(model, base)
    assert got[2] == want[2] and got[3] == want[3] and got[4] == want[4]
    assert got[0] == pytest.approx(want[0]) and got[1] == pytest.approx(want[1])


def test_the_spark_figures_of_a_classification_equal_the_driver_figures(
    lib, monkeypatch
):
    data, spark, scored = _spark_scored_task(lib, monkeypatch, True)
    assert spark.classification
    y, p = data["y"].to_numpy(), data["m"].to_numpy()
    got = spark.segments(scored["model"])
    want = lib["breakdown"](
        data,
        lambda idx: lib["average_precision"](y[idx], p[idx]),
        "pr_auc",
        ["g"],
        "d",
        2,
    )
    assert got.keys() == want.keys()
    assert all(got[k] == pytest.approx(want[k]) for k in want)
    low, high, n, blocks, rows = spark.interval(scored["model"], scored["base"])
    parts = [data[data["month"] == m] for m in sorted(data["month"].unique())]

    def tied_ap(frame, column):
        # a block drawn twice repeats its scores: equal scores are one step
        groups = frame.groupby(column)["y"].agg(["sum", "count"]).sort_index()
        return lib["ap_from_ordered_groups"](
            groups["sum"][::-1].to_numpy(), groups["count"][::-1].to_numpy()
        )

    def stat(rng):
        pick = rng.integers(0, len(parts), len(parts))
        pooled = pd.concat([parts[i] for i in pick])
        return lib["orient_skill"](tied_ap(pooled, "m"), tied_ap(pooled, "b"), True)

    thresholds = spark.ctx.thresholds
    want = lib["bootstrap_interval"](
        stat, thresholds["bootstrap_resamples"], thresholds["bootstrap_seed"]
    )
    assert (n, blocks, rows) == (want[2], len(parts), float(len(data)))
    assert low == pytest.approx(want[0]) and high == pytest.approx(want[1])
