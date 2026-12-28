# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # MODEL TRAINING AND CANDIDATE GATE
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** November 2026
# MAGIC
# MAGIC **Purpose:** baseline and candidates of every task of the task file on the frozen
# MAGIC datasets (train and validation partitions only), one cell per paradigm. A task that
# MAGIC fails does not stop the others; the cell after the training fails the run when any
# MAGIC task failed. Each model is stored when it ends. A task that finished earlier with
# MAGIC the same frozen data and the same task file entry is skipped, and an interrupted task
# MAGIC continues with its missing models (RETRAIN names what trains again). A Spark session
# MAGIC that ends is replaced. The findings of each ecosystem are written after the
# MAGIC training. The candidate gate then checks the
# MAGIC candidate record, chooses per task the models forwarded for evaluation on the test
# MAGIC partition (the best candidates by the primary validation metric whose fitted
# MAGIC artifact was stored, plus the baseline) and writes the candidate record of each
# MAGIC ecosystem to the repository as markdown. Hard failures of the gate: a task without a
# MAGIC baseline, results at a version other than the frozen one, a task without a
# MAGIC candidate, a regression candidate without skill, a forwarded candidate without a
# MAGIC stored artifact. Failed and skipped candidates are reported, not failed. A smoke run
# MAGIC ends before the gate, because the gate reads the full record.

# COMMAND ----------

# DBTITLE 1,Model library
# MAGIC %run ./_model_lib

# COMMAND ----------

# DBTITLE 1,Run settings (SMOKE = short test on a small sample; RETRAIN = what trains again)
SMOKE = False
# (): only what is missing or out of date trains. ("dataset",) or ("dataset.task",):
# these train from the beginning at each start of the notebook. ("all",): everything.
RETRAIN = ()

# COMMAND ----------

# DBTITLE 1,Run identity
COMPONENT = "models/train/01_train"
check_redo_names("RETRAIN", RETRAIN, TASKS)
require_spark_session("the first read")
rid = model_run_id()
failed = []
skipped = []
start_log_batch()  # the check rows of a task are appended once, when the task ends


def run_tasks(tasks):
    """Run each task; a failure is recorded and the next task still runs. A task
    that finished earlier with the same data and settings is skipped."""
    for t in tasks:

        def one(task_id=t["task_id"]):
            # a stored model that reads a dropped replacement column is fitted again
            redo = redo_task(task_id, RETRAIN) or models_read_dropped_columns(
                task_id, SMOKE
            )
            if not redo and train_is_current(task_id, rid, SMOKE):
                skipped.append(task_id)
                return "skipped"
            run_task(task_id, rid, SMOKE, redo)
            return "trained"

        error = run_saved(t["task_id"], one)
        if error is not None:
            failed.append((t["task_id"], error))


# COMMAND ----------

# DBTITLE 1,Tabular tasks (regression, classification, multi-class)
with timed_cell("Tabular tasks"):
    run_tasks(tasks_of(("regression", "classification", "multiclass")))

# COMMAND ----------

# DBTITLE 1,Survival tasks
with timed_cell("Survival tasks"):
    run_tasks(tasks_of("survival"))

# COMMAND ----------

# DBTITLE 1,Anomaly tasks
with timed_cell("Anomaly tasks"):
    run_tasks(tasks_of("anomaly"))

# COMMAND ----------

# DBTITLE 1,Reconstruction tasks
with timed_cell("Reconstruction tasks"):
    run_tasks(tasks_of("reconstruction"))

# COMMAND ----------

# DBTITLE 1,Offline policy tasks
with timed_cell("Offline policy tasks"):
    run_tasks(tasks_of(("pumped_storage", "action_policy", "session_policy")))

# COMMAND ----------

# DBTITLE 1,Ranking tasks
with timed_cell("Ranking tasks"):
    run_tasks(tasks_of("ranking"))

# COMMAND ----------

# DBTITLE 1,Write the findings of this notebook
with timed_cell("Findings of the training"):
    for eco in ECOSYSTEMS:
        write_model_findings(
            (eco,),
            "train__01_train",
            "Model Training",
            ["candidate_results", "task_run_context"],
            rid,
            task_ids=[t["task_id"] for t in TASKS if t["ecosystem"] == eco],
            smoke=SMOKE,
            notes=combined_notes(
                skip_notes(skipped, "finished earlier with the same data and settings"),
                skip_notes(KEPT_MODELS, "stored before the task was interrupted"),
            ),
        )

# COMMAND ----------

# DBTITLE 1,Every task ran
with timed_cell("Every task ran"):
    guard(COMPONENT, rid, "all_tasks_ran", failed, "tasks that failed")

# COMMAND ----------

# DBTITLE 1,The gate reads the full record (a smoke run ends here)
stop_log_batch()  # the held check rows are appended; the gate checks write at once
if SMOKE:
    print_run_times()
    dbutils.notebook.exit(
        "smoke run: the gate checks the full record and runs in a full run only"
    )

# COMMAND ----------

# DBTITLE 1,Imports
import os as _os

# COMMAND ----------

# DBTITLE 1,Configuration
SKILL_TASK_TYPES = ("regression", "regression_price", "regression_count")
RESULT_FIELDS = (
    "task_id",
    "model_name",
    "stage",
    "status",
    "metric",
    "value",
    "n_rows",
    "detail",
    "frozen_delta_version",
    "artifact_status",
    "run_id",
    "run_at",
)
SELECTION_FIELDS = ("task_id", "model_name", "rank", "primary_value")
FINDINGS_DIR = _findings_dir()
_os.makedirs(FINDINGS_DIR, exist_ok=True)

# COMMAND ----------

# DBTITLE 1,Read the full candidate record
with timed_cell("Read the candidate record"):
    rows = [
        r.asDict()
        for eco in ECOSYSTEMS
        for r in read_model("candidate_results", ecosystem=eco)
        .filter(~F.col("smoke"))
        .select(
            "task_id",
            "model_name",
            "family",
            "stage",
            "status",
            "metric",
            "value",
            "mlflow_run_id",
            "artifact_status",
            "frozen_delta_version",
        )
        .collect()
    ]
    _by_task = {}
    for r in rows:
        _by_task.setdefault(r["task_id"], []).append(r)
    print(f"{len(rows)} candidate result row(s)")

# COMMAND ----------

# DBTITLE 1,Every task has a baseline that ran and a candidate row
with timed_cell("Baseline and candidate rows"):
    guard(
        COMPONENT,
        rid,
        "every_task_has_a_baseline",
        [
            t["task_id"]
            for t in TASKS
            if not any(
                x["stage"] == "baseline" and x["status"] == "ok"
                for x in _by_task.get(t["task_id"], [])
            )
        ],
        "no baseline",
    )
    guard(
        COMPONENT,
        rid,
        "every_task_has_a_candidate_row",
        [
            t["task_id"]
            for t in TASKS
            if not any(
                x["stage"] == "candidate" for x in _by_task.get(t["task_id"], [])
            )
        ],
        "no candidate rows",
    )

# COMMAND ----------

# DBTITLE 1,Results were produced at the frozen version
with timed_cell("Results at the frozen version"):
    _mismatch = []
    for t in TASKS:
        want = frozen_version(t["dataset_id"], t["ecosystem"])
        got = {x["frozen_delta_version"] for x in _by_task.get(t["task_id"], [])}
        if got and got != {want}:
            _mismatch.append((t["task_id"], sorted(got), want))
    guard(COMPONENT, rid, "results_at_frozen_version", _mismatch, "version mismatch")

# COMMAND ----------

# DBTITLE 1,Regression candidates carry skill against their baseline
with timed_cell("Skill of the regression candidates"):
    _no_skill = []
    for t in TASKS:
        if t["task_type"] not in SKILL_TASK_TYPES:
            continue
        mine = _by_task.get(t["task_id"], [])
        ok_models = {
            x["model_name"]
            for x in mine
            if x["stage"] == "candidate" and x["status"] == "ok"
        }
        with_skill = {
            x["model_name"]
            for x in mine
            if x["metric"] in ("skill_mae", "skill_pinball_q50")
        }
        _no_skill += [(t["task_id"], m) for m in sorted(ok_models - with_skill)]
    guard(
        COMPONENT,
        rid,
        "regression_candidates_carry_skill",
        _no_skill,
        "no skill metric",
    )

# COMMAND ----------

# DBTITLE 1,Status summary per task (failed and skipped candidates are reported)
with timed_cell("Status summary"):
    for t in TASKS:
        counts, seen = {}, set()
        for x in _by_task.get(t["task_id"], []):
            key = (x["model_name"], x["status"])
            if key not in seen:
                seen.add(key)
                counts[x["status"]] = counts.get(x["status"], 0) + 1
        print(f"{t['task_id']:45s} {counts}")

# COMMAND ----------

# DBTITLE 1,Primary metric per candidate from the full (non-smoke) record
with timed_cell("Primary metric per candidate"):
    _records = {
        t["task_id"]: [
            x
            for x in _by_task.get(t["task_id"], [])
            if x["status"] == "ok" and x["metric"] == t["primary_metric"]
        ]
        for t in TASKS
    }
    print({k: len(v) for k, v in _records.items()})

# COMMAND ----------

# DBTITLE 1,Rank the candidates and keep the top ones plus the baseline
with timed_cell("Rank the candidates"):
    _selected = []
    for t in TASKS:
        recs = [r for r in _records[t["task_id"]] if r["value"] is not None]
        cands = [
            r
            for r in recs
            if r["stage"] == "candidate" and r["artifact_status"] == "ok"
        ]
        cands.sort(key=lambda r: r["value"], reverse=bool(t["higher_is_better"]))
        chosen = [(i + 1, r) for i, r in enumerate(cands[:FORWARD_TOP_N])]
        chosen += [(0, r) for r in recs if r["stage"] == "baseline"]
        for rank, r in chosen:
            _selected.append(
                (
                    t["task_id"],
                    t["dataset_id"],
                    r["model_name"],
                    r["family"],
                    rank,
                    t["primary_metric"],
                    float(r["value"]),
                    r["stage"] == "baseline",
                    r["mlflow_run_id"],
                    int(r["frozen_delta_version"]),
                    rid,
                    now_utc(),
                )
            )
    print(f"{len(_selected)} selection row(s) for {len(TASKS)} task(s)")

# COMMAND ----------

# DBTITLE 1,Every task forwards its baseline and at least one candidate
with timed_cell("Forwarded models"):
    guard(
        COMPONENT,
        rid,
        "every_task_forwards_its_baseline",
        [
            t["task_id"]
            for t in TASKS
            if not any(s[0] == t["task_id"] and s[7] for s in _selected)
        ],
        "no baseline selected",
    )
    guard(
        COMPONENT,
        rid,
        "every_task_forwards_a_candidate",
        [
            t["task_id"]
            for t in TASKS
            if not any(s[0] == t["task_id"] and not s[7] for s in _selected)
        ],
        "no candidate with a stored artifact",
    )

# COMMAND ----------

# DBTITLE 1,Write the selection
with timed_cell("Write the selection"):
    for eco in ECOSYSTEMS:
        selected = [s for s in _selected if TASK_BY_ID[s[0]]["ecosystem"] == eco]
        replace_model_rows(
            spark.createDataFrame(selected, MODEL_DDL["candidate_selection"]),
            "candidate_selection",
            ecosystem=eco,
            predicate="task_id IS NOT NULL",
        )
        print(f"OK  {len(selected)} row(s) for {eco}")

# COMMAND ----------

# DBTITLE 1,Read the check results of the model notebooks
with timed_cell("Read the check results"):
    checks = [
        r.asDict()
        for r in spark.table(AUDIT_TABLE)
        .filter(
            (F.col("stage") == ML_STAGE)
            & (
                F.col("component").like("models/setup/%")
                | F.col("component").like("models/train/%")
            )
        )
        .select("component", "metric_name", "status", "error_detail", "recorded_at")
        .collect()
    ]
    checks = current_check_rows(checks, notebook_stems(("setup", "train")))
    print(f"{len(checks)} check row(s)")

# COMMAND ----------

# DBTITLE 1,Write the full-run and smoke-run findings files
with timed_cell("Write the findings files"):
    stamp = now_utc().strftime("%Y-%m-%dT%H:%MZ")
    for eco in ECOSYSTEMS:
        all_rows = [
            {**r.asDict(), "smoke": bool(r["smoke"])}
            for r in read_model("candidate_results", ecosystem=eco)
            .select(*RESULT_FIELDS, "smoke")
            .collect()
        ]
        selection = [
            r.asDict()
            for r in read_model("candidate_selection", ecosystem=eco)
            .select(*SELECTION_FIELDS)
            .collect()
        ]
        context = [
            r.asDict() for r in read_model("task_run_context", ecosystem=eco).collect()
        ]
        for smoke in (False, True):
            mine = [r for r in all_rows if r["smoke"] == smoke]
            if smoke and not mine:
                continue
            other_mode = {}
            for r in all_rows:
                if r["smoke"] != smoke:
                    n, last = other_mode.get(r["task_id"], (0, ""))
                    other_mode[r["task_id"]] = (n + 1, max(last, str(r["run_at"])[:19]))
            text = render_findings(
                eco,
                mine,
                selection,
                smoke=smoke,
                stamp=stamp,
                context=context,
                other_mode=other_mode,
                checks=checks,
            )
            name = f"{eco}_smoke.md" if smoke else f"{eco}.md"
            with open(_os.path.join(FINDINGS_DIR, name), "w", encoding="utf-8") as fh:
                fh.write(text + "\n")
            print(f"OK  {name}: {len(mine)} row(s)")

# COMMAND ----------

# DBTITLE 1,Merge the findings of the notebooks
with timed_cell("Merge the findings", last=True):
    merge_notebook_findings()
