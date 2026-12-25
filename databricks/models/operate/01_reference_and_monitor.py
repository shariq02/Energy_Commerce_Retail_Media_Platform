# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # REFERENCE PROFILES, MONITORING AND OPERATE GATE
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** November 2026
# MAGIC
# MAGIC **Purpose:** profile the train partition of each registered model of every ecosystem
# MAGIC at its frozen version (the reference profile of each model column and of the
# MAGIC predictions, and the predictions of the train window), then replay the validation
# MAGIC and held-out partitions: batch scoring into the prediction table and the comparison
# MAGIC of each window with the recorded reference (feature drift, input quality, prediction
# MAGIC drift). The references of all ecosystems are recorded before any other window is
# MAGIC read. No target value is scored. A breach is a record, never a status change. A
# MAGIC profile or a window already stored at the registered and frozen version is kept
# MAGIC (RERUN names what is done again). A Spark session that ends is replaced. Then record
# MAGIC the performance check and the
# MAGIC retraining triggers of each registered model: the check compares the recorded held-
# MAGIC out value with the recorded validation value against the recorded degradation limit;
# MAGIC a trigger is a record and never changes a decision, a status or a model. The operate
# MAGIC gate then checks the reference, prediction and monitoring record and writes the
# MAGIC monitoring record of each ecosystem to the repository as markdown. Hard failures of
# MAGIC the gate: a registered model without a reference profile at its registered version,
# MAGIC a reference recorded after a window was scored, a model without predictions in every
# MAGIC window, a prediction at another registry or frozen version, a row in any operate
# MAGIC table for a model that is not a registered, not retired selected model, more stored
# MAGIC rows than the limit, a registered model without results in both windows or without a
# MAGIC performance result, a result level that is not valid, a threshold that differs from
# MAGIC the recorded setting, flag rows that do not match the results, and a flag without
# MAGIC its trigger. The number of flags is reported; a flag never fails a guard.

# COMMAND ----------

# DBTITLE 1,Model library
# MAGIC %run ../_model_lib

# COMMAND ----------

# DBTITLE 1,Configuration
COMPONENT = "models/operate/01_reference_and_monitor"
# (): a profile or a window stored at the registered and frozen version is kept.
# ("dataset",) or ("dataset.task",): these are done again. ("all",): everything.
RERUN = ()
PERFORMANCE_WINDOW = "held_out"

# COMMAND ----------

# DBTITLE 1,Run identity
check_redo_names("RERUN", RERUN, TASKS)
require_spark_session("the first read")
rid = model_run_id()
start_log_batch()  # the check rows are appended before the findings read them

# COMMAND ----------

# DBTITLE 1,Environment of this compute
print(environment_record())

# COMMAND ----------

# DBTITLE 1,Remove the rows of models that are not registered
# the registration can retire a model after the setup notebook ran
with timed_cell("Remove unregistered rows"):
    for eco in ECOSYSTEMS:
        removed = remove_rows_without_entry(eco)
        print(f"{eco}: rows of {len(removed)} model(s) removed")

# COMMAND ----------

# DBTITLE 1,Profile every registered model (reference windows)
with timed_cell("Profile every registered model"):
    profile_failed = {
        eco: operate_ecosystem(eco, rid, "profile", RERUN) for eco in ECOSYSTEMS
    }

# COMMAND ----------

# DBTITLE 1,Every registered model was profiled
with timed_cell("Every model was profiled"):
    for eco, failed in profile_failed.items():
        guard(
            COMPONENT,
            rid,
            f"every_registered_model_profiled:{eco}",
            failed,
            "failed",
        )

# COMMAND ----------

# DBTITLE 1,Monitor every registered model (validation and held-out windows)
with timed_cell("Monitor every registered model"):
    monitor_failed = {
        eco: operate_ecosystem(eco, rid, "monitor", RERUN) for eco in ECOSYSTEMS
    }

# COMMAND ----------

# DBTITLE 1,Every registered model was monitored
with timed_cell("Every model was monitored"):
    for eco, failed in monitor_failed.items():
        guard(
            COMPONENT,
            rid,
            f"every_registered_model_monitored:{eco}",
            failed,
            "failed",
        )

# COMMAND ----------

# DBTITLE 1,Write the findings of this notebook
with timed_cell("Findings of the monitoring"):
    write_model_findings(
        ECOSYSTEMS,
        "operate__01_reference_and_monitor",
        "Reference Profiles And Monitoring",
        [
            "reference_profile",
            "monitoring_results",
            "monitoring_flags",
            "model_predictions",
        ],
        rid,
        notes=skip_notes(
            OPERATE_SKIPPED, "stored at the registered and frozen version"
        ),
    )

# COMMAND ----------

# DBTITLE 1,Read the registry, the decisions, the limit and the results
with timed_cell("Read the registry and the results"):
    evidence = {}
    for eco in ECOSYSTEMS:
        approvals = {
            (r["task_id"], r["model_name"]): r.asDict()
            for r in read_model("model_approval", ecosystem=eco).collect()
            if r["role"] == "selected"
        }
        limit = None
        for r in read_model("approval_spec", ecosystem=eco).collect():
            if r["parameter"] == "degradation_relative":
                limit = float(r["parameter_value"])
        results = [
            r.asDict()
            for r in read_model("monitoring_results", ecosystem=eco)
            .filter(F.col("check_kind") != "performance")
            .collect()
        ]
        evidence[eco] = (operate_entries(eco), approvals, limit, results)
        print(
            f"{eco}: {len(evidence[eco][0])} registered model(s), "
            f"{len(results)} result(s)"
        )

# COMMAND ----------

# DBTITLE 1,The degradation limit is recorded
with timed_cell("Degradation limit"):
    guard(
        COMPONENT,
        rid,
        "degradation_limit_recorded",
        [eco for eco, (_e, _a, limit, _r) in evidence.items() if limit is None],
        "no degradation limit in approval_spec",
    )

# COMMAND ----------

# DBTITLE 1,Check the performance and build the triggers
with timed_cell("Performance and triggers"):
    now = now_utc()
    checked = {}
    for eco, (entries, approvals, limit, results) in evidence.items():
        performance, triggers, flags = [], [], []
        for entry in entries:
            approval = approvals[(entry["task_id"], entry["model_name"])]
            found = performance_result(approval, limit)
            rows = result_rows([found], entry, PERFORMANCE_WINDOW, rid, now)
            mine = [
                r
                for r in results
                if (r["task_id"], r["model_name"])
                == (entry["task_id"], entry["model_name"])
            ]
            current = frozen_version(entry["dataset_id"], eco)
            built = build_triggers(approval, [*mine, *rows], current, limit)
            performance.append((entry, rows))
            flags += flag_rows(rows, rid, now)
            triggers.append((entry, trigger_rows(built, entry, rid, now)))
        checked[eco] = (performance, triggers, flags)
        print(
            f"{eco}: {len(performance)} performance result(s), "
            f"{sum(len(t) for _e, t in triggers)} trigger(s)"
        )

# COMMAND ----------

# DBTITLE 1,Write the performance results, the flags and the triggers
with timed_cell("Write the performance and the triggers"):
    for eco, (performance, triggers, flags) in checked.items():
        for entry, rows in performance:
            where = entry_predicate(entry, " AND check_kind = 'performance'")
            replace_table_rows(rows, "monitoring_results", eco, where)
            replace_table_rows(
                [f for f in flags if f["task_id"] == entry["task_id"]],
                "monitoring_flags",
                eco,
                where,
            )
        for entry, rows in triggers:
            replace_table_rows(rows, "monitoring_triggers", eco, entry_predicate(entry))

# COMMAND ----------

# DBTITLE 1,Every registered model has a performance result
with timed_cell("Performance result of every model"):
    guard(
        COMPONENT,
        rid,
        "performance_result_written_for_every_registered_model",
        [
            (eco, entry["task_id"])
            for eco, (performance, _t, _f) in checked.items()
            for entry, rows in performance
            if not rows
        ],
        "no performance result",
    )

# COMMAND ----------

# DBTITLE 1,Write the findings of this notebook
with timed_cell("Findings of the performance"):
    write_model_findings(
        ECOSYSTEMS,
        "operate__02_performance_and_triggers",
        "Performance And Triggers",
        ["monitoring_results", "monitoring_flags", "monitoring_triggers"],
        rid,
    )

# COMMAND ----------

# DBTITLE 1,Imports
import os as _os

# COMMAND ----------

# DBTITLE 1,Configuration
ALL_WINDOWS = (REFERENCE_WINDOW, *MONITOR_WINDOWS)
TRIGGER_KINDS = (
    "performance_degradation",
    "drift_flag",
    "new_frozen_dataset_version",
)
FINDINGS_DIR = _findings_dir()
_os.makedirs(FINDINGS_DIR, exist_ok=True)

# COMMAND ----------

# DBTITLE 1,Read the registry, the references, the predictions and the monitoring record
with timed_cell("Read the monitoring record"):
    record = {}
    for eco in ECOSYSTEMS:
        spec_rows = read_model("monitoring_spec", ecosystem=eco).collect()
        predictions = [
            r.asDict()
            for r in read_model("model_predictions", ecosystem=eco)
            .groupBy(
                "task_id",
                "model_name",
                "registry_version",
                "window_id",
                "frozen_delta_version",
            )
            .agg(F.count("*").alias("rows"), F.min("scored_at").alias("first_scored"))
            .collect()
        ]
        record[eco] = {
            "entries": operate_entries(eco),
            "reference": [
                r.asDict()
                for r in read_model("reference_profile", ecosystem=eco).collect()
            ],
            "predictions": predictions,
            "spec_rows": [r.asDict() for r in spec_rows],
            "spec": operate_spec_from_rows([r.asDict() for r in spec_rows]),
            "spec_at": min((r["recorded_at"] for r in spec_rows), default=None),
            "results": [
                r.asDict()
                for r in read_model("monitoring_results", ecosystem=eco).collect()
            ],
            "flags": [
                r.asDict()
                for r in read_model("monitoring_flags", ecosystem=eco).collect()
            ],
            "triggers": [
                r.asDict()
                for r in read_model("monitoring_triggers", ecosystem=eco).collect()
            ],
        }
        print(
            f"{eco}: {len(record[eco]['entries'])} registered model(s), "
            f"{len(record[eco]['reference'])} reference row(s)"
        )

# COMMAND ----------

# DBTITLE 1,Every registered model has a reference profile at its registered version
with timed_cell("Reference profile of every model"):
    _none = []
    for eco, rec in record.items():
        for e in rec["entries"]:
            mine = [
                r
                for r in rec["reference"]
                if (r["task_id"], r["model_name"], r["registry_version"])
                == (e["task_id"], e["model_name"], e["version"])
                and r["frozen_delta_version"] == e["frozen_delta_version"]
            ]
            if PREDICTION_SUBJECT not in {r["subject"] for r in mine}:
                _none.append((eco, e["task_id"]))
    guard(
        COMPONENT,
        rid,
        "every_registered_model_has_a_reference_profile",
        _none,
        "no profile",
    )

# COMMAND ----------

# DBTITLE 1,Settings and reference were recorded before any window was scored
with timed_cell("Reference before any window"):
    _late = []
    for eco, rec in record.items():
        first_reference = min(
            (r["recorded_at"] for r in rec["reference"]), default=None
        )
        if rec["spec_at"] is None or (
            first_reference is not None and rec["spec_at"] > first_reference
        ):
            _late.append((eco, "settings after the reference"))
        for e in rec["entries"]:
            key = (e["task_id"], e["model_name"])
            recorded = max(
                (
                    r["recorded_at"]
                    for r in rec["reference"]
                    if (r["task_id"], r["model_name"]) == key
                ),
                default=None,
            )
            scored = [
                p["first_scored"]
                for p in rec["predictions"]
                if (p["task_id"], p["model_name"]) == key
                and p["window_id"] in MONITOR_WINDOWS
            ]
            if recorded is not None and scored and recorded > min(scored):
                _late.append((eco, e["task_id"], "reference after a window"))
    guard(
        COMPONENT, rid, "reference_recorded_before_any_window_was_scored", _late, "late"
    )

# COMMAND ----------

# DBTITLE 1,Predictions: every window, the registered version, no stray rows, the limit
with timed_cell("Stored predictions"):
    _gaps, _moved, _stray, _over = [], [], [], []
    for eco, rec in record.items():
        current = {(e["task_id"], e["model_name"]): e for e in rec["entries"]}
        for key, e in current.items():
            have = {
                p["window_id"]
                for p in rec["predictions"]
                if (p["task_id"], p["model_name"]) == key and p["rows"] > 0
            }
            missing = [w for w in ALL_WINDOWS if w not in have]
            if missing:
                _gaps.append((eco, key[0], missing))
        for p in rec["predictions"]:
            e = current.get((p["task_id"], p["model_name"]))
            if e is not None and (p["registry_version"], p["frozen_delta_version"]) != (
                e["version"],
                e["frozen_delta_version"],
            ):
                _moved.append((eco, p["task_id"], p["window_id"]))
            if p["rows"] > rec["spec"]["max_window_rows"]:
                _over.append((eco, p["task_id"], p["window_id"], p["rows"]))
        _stray += [
            (eco, *k) for k in models_without_entry(stored_models(eco), rec["entries"])
        ]
    guard(
        COMPONENT,
        rid,
        "every_registered_model_scored_in_every_window",
        _gaps,
        "task, windows",
    )
    guard(
        COMPONENT,
        rid,
        "predictions_at_the_registered_and_frozen_version",
        _moved,
        "task, window",
    )
    guard(
        COMPONENT,
        rid,
        "nothing_stored_for_an_unregistered_model",
        _stray,
        "eco, task, model",
    )
    guard(
        COMPONENT, rid, "no_window_over_the_row_limit", _over, "eco, task, window, rows"
    )

# COMMAND ----------

# DBTITLE 1,Every registered model has results in both windows and a performance result
with timed_cell("Results of every model"):
    _gaps, _none = [], []
    for eco, rec in record.items():
        done = {
            (r["task_id"], r["model_name"])
            for r in rec["results"]
            if r["check_kind"] == "performance"
        }
        for e in rec["entries"]:
            have = {
                r["window_id"]
                for r in rec["results"]
                if (r["task_id"], r["model_name"]) == (e["task_id"], e["model_name"])
                and r["check_kind"] != "performance"
            }
            missing = [w for w in MONITOR_WINDOWS if w not in have]
            if missing:
                _gaps.append((eco, e["task_id"], missing))
            if (e["task_id"], e["model_name"]) not in done:
                _none.append((eco, e["task_id"]))
    guard(
        COMPONENT,
        rid,
        "every_registered_model_monitored_in_both_windows",
        _gaps,
        "task, missing windows",
    )
    guard(
        COMPONENT,
        rid,
        "every_registered_model_has_a_performance_result",
        _none,
        "no performance result",
    )

# COMMAND ----------

# DBTITLE 1,Result levels, thresholds and flag rows
with timed_cell("Levels, thresholds and flags"):
    _bad, _off, _mismatch = [], [], []
    for eco, rec in record.items():
        spec = rec["spec"]
        for r in rec["results"]:
            if r["level"] not in LEVELS:
                _bad.append((eco, r["task_id"], r["check_kind"], r["level"]))
            if r["check_kind"].endswith("drift"):
                want = (spec["psi_warning"], spec["psi_flag"])
                got = (r["warning_threshold"], r["flag_threshold"])
            elif r["check_kind"].endswith("null_rate"):
                want = (None, spec["null_rate_increase_pp"])
                got = (None, r["flag_threshold"])
            else:
                continue
            if got != want and r["level"] != "not_applicable":
                _off.append((eco, r["task_id"], r["check_kind"], got))
        want_flags = sum(1 for r in rec["results"] if r["level"] in ("warning", "flag"))
        if want_flags != len(rec["flags"]):
            _mismatch.append((eco, want_flags, len(rec["flags"])))
    guard(COMPONENT, rid, "result_levels_valid", _bad, "invalid levels")
    guard(
        COMPONENT,
        rid,
        "thresholds_equal_the_recorded_settings",
        _off,
        "eco, task, check, thresholds",
    )
    guard(
        COMPONENT,
        rid,
        "flag_rows_match_the_results",
        _mismatch,
        "eco, results with a level, flag rows",
    )

# COMMAND ----------

# DBTITLE 1,A flag has its trigger and a trigger is of a known kind
with timed_cell("Triggers of the flags"):
    _open = []
    for eco, rec in record.items():
        kinds = {}
        for t in rec["triggers"]:
            kinds.setdefault((t["task_id"], t["model_name"]), set()).add(
                t["trigger_kind"]
            )
        for e in rec["entries"]:
            key = (e["task_id"], e["model_name"])
            mine = [r for r in rec["results"] if (r["task_id"], r["model_name"]) == key]
            have = kinds.get(key, set())
            slow = any(
                r["check_kind"] == "performance" and r["level"] == "flag" for r in mine
            )
            if slow and "performance_degradation" not in have:
                _open.append((eco, e["task_id"], "performance_degradation"))
            drift = [
                r
                for r in mine
                if r["level"] == "flag" and r["check_kind"] in DRIFT_KINDS
            ]
            if drift and "drift_flag" not in have:
                _open.append((eco, e["task_id"], "drift_flag"))
        _open += [
            (eco, t["task_id"], t["trigger_kind"])
            for t in rec["triggers"]
            if t["trigger_kind"] not in TRIGGER_KINDS
        ]
    guard(COMPONENT, rid, "every_flag_has_its_trigger", _open, "eco, task, trigger")
    for eco, rec in record.items():
        levels = {
            lv: sum(1 for r in rec["results"] if r["level"] == lv) for lv in LEVELS
        }
        print(eco, levels, f"{len(rec['triggers'])} trigger(s)")

# COMMAND ----------

# DBTITLE 1,Write the monitoring findings


def _rows_per_window(predictions: list) -> list:
    """Stored rows per task, model and window, from the counts read once above."""
    total: dict = {}
    for p in predictions:
        key = (p["task_id"], p["model_name"], p["window_id"])
        total[key] = total.get(key, 0) + p["rows"]
    return [
        {"task_id": t, "model_name": m, "window_id": w, "rows": n}
        for (t, m, w), n in total.items()
    ]


with timed_cell("Write the monitoring findings"):
    stop_log_batch()  # the held check rows are appended before they are read
    checks = [
        r.asDict()
        for r in spark.table(AUDIT_TABLE)
        .filter(
            (F.col("stage") == ML_STAGE) & F.col("component").like("models/operate/%")
        )
        .select("component", "metric_name", "status", "error_detail", "recorded_at")
        .collect()
    ]
    checks = current_check_rows(checks, notebook_stems(("operate",)))
    stamp = now_utc().strftime("%Y-%m-%dT%H:%MZ")
    for eco, rec in record.items():
        data = {
            "spec": rec["spec_rows"],
            "reference": [
                {
                    k: r[k]
                    for k in (
                        "task_id",
                        "model_name",
                        "registry_version",
                        "frozen_delta_version",
                        "subject",
                        "n_rows",
                    )
                }
                for r in rec["reference"]
            ],
            "predictions": _rows_per_window(rec["predictions"]),
            "results": rec["results"],
            "triggers": rec["triggers"],
            "checks": checks,
        }
        text = render_monitoring_findings(eco, data, stamp)
        with open(
            _os.path.join(FINDINGS_DIR, f"{eco}_monitoring.md"), "w", encoding="utf-8"
        ) as fh:
            fh.write(text + "\n")
        print(f"OK  {eco}_monitoring.md")

# COMMAND ----------

# DBTITLE 1,Merge the findings of the notebooks
with timed_cell("Merge the findings", last=True):
    merge_notebook_findings()
