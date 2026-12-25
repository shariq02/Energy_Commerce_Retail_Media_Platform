# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # MODEL EVALUATION AND EVALUATION GATE
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** November 2026
# MAGIC
# MAGIC **Purpose:** score the stored models forwarded by the candidate gate on the held-out
# MAGIC partition, exactly as stored, one cell per paradigm, and score the check-only
# MAGIC datasets (no train rows) with the model of the task that scores them. A task that
# MAGIC fails does not stop the others; the cell after the evaluation fails the run when any
# MAGIC task failed. A task evaluated earlier with the same frozen data, forwarded models
# MAGIC and settings is skipped (REEVALUATE = True scores every task again). The evaluation
# MAGIC gate then checks the record, raises the diagnostic flags and writes the evaluation
# MAGIC record of each ecosystem to the repository as markdown. Hard failures of the gate: a
# MAGIC forwarded model without an evaluation, a task without an evaluation, a result
# MAGIC recorded twice, a result at another frozen version or on another partition, and
# MAGIC settings recorded after the first read. A flag never rejects a model; the approval
# MAGIC decides. The number of held-out reads per task is reported. A smoke run ends before
# MAGIC the gate, because the gate checks the full record.

# COMMAND ----------

# DBTITLE 1,Model library
# MAGIC %run ./_model_lib

# COMMAND ----------

# DBTITLE 1,Run settings (SMOKE = short test on a small sample; REEVALUATE = ignore earlier runs)
SMOKE = False
# False: a task that was evaluated earlier with the same frozen data, the same forwarded
# models and the same settings is skipped. True: every task is evaluated again (the
# held-out partition is read again).
REEVALUATE = False

# COMMAND ----------

# DBTITLE 1,Run identity
COMPONENT = "models/evaluate/01_evaluate"
require_spark_session("the first read")
rid = model_run_id()
failed = []
skipped = []
start_log_batch()  # the check rows of the tasks are appended once, before the gate


def evaluate_tasks(tasks):
    """Evaluate each task; a failure is recorded and the next task still runs. A task
    that was evaluated earlier with the same inputs is skipped. A lost Spark session
    stops the notebook."""
    for t in tasks:
        task_id = t["task_id"]
        require_spark_session(task_id)
        try:
            if not REEVALUATE and evaluation_is_current(task_id, rid, SMOKE):
                skipped.append(task_id)
                print(f"SKIP {task_id}: evaluated earlier, same inputs")
                continue
            evaluate_by_id(task_id, rid, SMOKE)
        except Exception as exc:
            failed.append((task_id, f"{type(exc).__name__}: {str(exc)[:300]}"))
            print(f"FAIL {task_id}: {failed[-1][1]}")


# COMMAND ----------

# DBTITLE 1,Tabular tasks (regression, classification, multi-class)
evaluate_tasks(tasks_of(("regression", "classification", "multiclass")))

# COMMAND ----------

# DBTITLE 1,Check-only datasets, scored by the model of another task
for _name, _entry in CHECK_ONLY.items():
    require_spark_session(_entry["task_id"])
    try:
        if not REEVALUATE and check_only_is_current(_name, rid, SMOKE):
            skipped.append(_entry["task_id"])
            print(f"SKIP {_entry['task_id']}: evaluated earlier, same inputs")
            continue
        evaluate_check_only(_name, rid, SMOKE)
    except Exception as exc:
        failed.append((_entry["task_id"], f"{type(exc).__name__}: {str(exc)[:300]}"))
        print(f"FAIL {_entry['task_id']}: {failed[-1][1]}")

# COMMAND ----------

# DBTITLE 1,Survival tasks
evaluate_tasks(tasks_of("survival"))

# COMMAND ----------

# DBTITLE 1,Anomaly tasks
evaluate_tasks(tasks_of("anomaly"))

# COMMAND ----------

# DBTITLE 1,Reconstruction tasks
evaluate_tasks(tasks_of("reconstruction"))

# COMMAND ----------

# DBTITLE 1,Offline policy tasks
evaluate_tasks(tasks_of(("pumped_storage", "action_policy", "session_policy")))

# COMMAND ----------

# DBTITLE 1,Ranking tasks
evaluate_tasks(tasks_of("ranking"))

# COMMAND ----------

# DBTITLE 1,Write the findings of this notebook
for eco in ECOSYSTEMS:
    write_model_findings(
        (eco,),
        "evaluate__01_evaluate",
        "Model Evaluation",
        ["evaluation_results", "evaluation_flags", EVAL_CONTEXT_TABLE],
        rid,
        task_ids=[
            *(t["task_id"] for t in TASKS if t["ecosystem"] == eco),
            *(c["task_id"] for c in CHECK_ONLY.values() if c["ecosystem"] == eco),
        ],
        smoke=SMOKE,
        notes=skip_notes(skipped, "evaluated earlier with the same inputs"),
    )

# COMMAND ----------

# DBTITLE 1,Every task was evaluated
guard(COMPONENT, rid, "all_tasks_evaluated", failed, "tasks that failed")

# COMMAND ----------

# DBTITLE 1,The gate reads the full record (a smoke run ends here)
stop_log_batch()  # the held check rows are appended; the gate checks write at once
if SMOKE:
    dbutils.notebook.exit(
        "smoke run: the gate checks the full record and runs in a full run only"
    )

# COMMAND ----------

# DBTITLE 1,Imports
import os as _os

# COMMAND ----------

# DBTITLE 1,Configuration
RESULT_FIELDS = (
    "task_id",
    "model_name",
    "family",
    "stage",
    "partition",
    "metric",
    "value",
    "validation_value",
    "n_rows",
    "status",
    "detail",
    "frozen_delta_version",
    "smoke",
    "run_id",
    "run_at",
)
FINDINGS_DIR = _findings_dir()
_os.makedirs(FINDINGS_DIR, exist_ok=True)

# COMMAND ----------

# DBTITLE 1,Read the evaluation record
record = {}
for eco in ECOSYSTEMS:
    results = [
        r.asDict()
        for r in read_model("evaluation_results", ecosystem=eco)
        .select(*RESULT_FIELDS)
        .collect()
    ]
    selection = read_model("candidate_selection", ecosystem=eco).collect()
    context = [
        r.asDict() for r in read_model(EVAL_CONTEXT_TABLE, ecosystem=eco).collect()
    ]
    spec = [
        r.asDict()
        for r in read_model("evaluation_spec", ecosystem=eco)
        .filter(F.col("dataset_id") == EVAL_SPEC_DATASET)
        .collect()
    ]
    record[eco] = (results, selection, context, spec)
    print(f"{eco}: {len(results)} result row(s), {len(selection)} selected model(s)")
_full = {eco: [r for r in rec[0] if not r["smoke"]] for eco, rec in record.items()}

# COMMAND ----------

# DBTITLE 1,Every forwarded model and every task was evaluated
_missing = []
for eco, (_results, selection, _context, _spec) in record.items():
    done = {(r["task_id"], r["model_name"]) for r in _full[eco] if r["status"] == "ok"}
    other = {(r["task_id"], r["model_name"]): r for r in _full[eco]}
    for s in selection:
        key = (s["task_id"], s["model_name"])
        if key not in done:
            row = other.get(key)
            why = f"{row['status']}: {row['detail']}" if row else "no result row"
            _missing.append((*key, why[:300]))
guard(COMPONENT, rid, "every_forwarded_model_evaluated", _missing, "not evaluated")
_seen = {r["task_id"] for rows in _full.values() for r in rows}
guard(
    COMPONENT,
    rid,
    "every_task_evaluated",
    [t["task_id"] for t in (*TASKS, *CHECK_TASKS) if t["task_id"] not in _seen],
    "no evaluation",
)

# COMMAND ----------

# DBTITLE 1,Each result is recorded once
_twice = []
for rows in _full.values():
    counts = {}
    for r in rows:
        key = (r["task_id"], r["model_name"], r["metric"])
        counts[key] = counts.get(key, 0) + 1
    _twice += [k for k, n in counts.items() if n > 1]
guard(COMPONENT, rid, "results_recorded_once", _twice, "recorded more than once")

# COMMAND ----------

# DBTITLE 1,Results are at the frozen version and on the held-out partition
_frozen = {t["task_id"]: frozen_version(t["dataset_id"], t["ecosystem"]) for t in TASKS}
_frozen |= {
    t["task_id"]: frozen_version(t["dataset_id"], t["ecosystem"]) for t in CHECK_TASKS
}
_wrong_version, _wrong_partition = [], []
for rows in _full.values():
    for r in rows:
        want = _frozen[r["task_id"]]
        if r["frozen_delta_version"] != want:
            _wrong_version.append((r["task_id"], r["frozen_delta_version"], want))
        if r["partition"] != TEST_PARTITION:
            _wrong_partition.append((r["task_id"], r["partition"]))
guard(
    COMPONENT,
    rid,
    "results_at_frozen_version",
    sorted(set(_wrong_version)),
    "version mismatch",
)
guard(
    COMPONENT,
    rid,
    "results_on_held_out_partition",
    sorted(set(_wrong_partition)),
    "other partition",
)

# COMMAND ----------

# DBTITLE 1,Settings were recorded before the first read
_late = []
for eco, (_results, _selection, context, spec) in record.items():
    reads = [
        c["recorded_at"] for c in context if c["status"] == "started" and not c["smoke"]
    ]
    if reads and spec and min(s["recorded_at"] for s in spec) > min(reads):
        _late.append(eco)
guard(COMPONENT, rid, "settings_recorded_before_first_read", _late, "recorded late")

# COMMAND ----------

# DBTITLE 1,Held-out reads per task (reported, not a hard failure)
_reads = {}
for eco, (_results, _selection, context, _spec) in record.items():
    for c in context:
        if c["status"] == "data_ready" and not c["smoke"]:
            _reads.setdefault(c["task_id"], set()).add(c["run_id"])
_repeated = {t: len(r) for t, r in _reads.items() if len(r) > 1}
record_check(
    COMPONENT,
    MODEL_STAGE,
    "one_held_out_read_per_task",
    not _repeated,
    detail=f"tasks read more than once: {_repeated}",
    metric_value=float(len(_repeated)),
    rid=rid,
)
print("tasks read more than once:", _repeated or "none")

# COMMAND ----------

# DBTITLE 1,Raise the flags and store them
flags = {}
for eco in ECOSYSTEMS:
    flags[eco] = evaluation_flag_rows(_full[eco], read_thresholds(eco))
    kinds = {}
    for row in flags[eco]:
        kinds[row[3]] = kinds.get(row[3], 0) + 1
    print(eco, kinds or "no flags")
    stamped = [(*row, rid, now_utc()) for row in flags[eco]]
    replace_model_rows(
        spark.createDataFrame(stamped, MODEL_DDL["evaluation_flags"]),
        "evaluation_flags",
        ecosystem=eco,
        predicate="task_id IS NOT NULL",
    )

# COMMAND ----------

# DBTITLE 1,Read the check results of the evaluation notebooks
checks = [
    r.asDict()
    for r in spark.table(AUDIT_TABLE)
    .filter((F.col("stage") == ML_STAGE) & F.col("component").like("models/evaluate/%"))
    .select("component", "metric_name", "status", "error_detail", "recorded_at")
    .collect()
]
checks = current_check_rows(checks, notebook_stems(("evaluate",)))
print(f"{len(checks)} check row(s)")

# COMMAND ----------

# DBTITLE 1,Write the full-run and smoke-run files
stamp = now_utc().strftime("%Y-%m-%dT%H:%MZ")
for eco, (results, _selection, context, spec) in record.items():
    stored = [
        r.asDict() for r in read_model("evaluation_flags", ecosystem=eco).collect()
    ]
    for smoke in (False, True):
        rows = [r for r in results if r["smoke"] == smoke]
        if smoke and not rows:
            continue
        shown_flags = stored
        if smoke:
            shown_flags = flag_dicts(evaluation_flag_rows(rows, read_thresholds(eco)))
        text = render_evaluation_findings(
            eco, rows, shown_flags, context, checks, spec, smoke=smoke, stamp=stamp
        )
        name = f"{eco}_test_smoke.md" if smoke else f"{eco}_test.md"
        with open(_os.path.join(FINDINGS_DIR, name), "w", encoding="utf-8") as fh:
            fh.write(text + "\n")
        print(f"OK  {name}")

# COMMAND ----------

# DBTITLE 1,Merge the findings of the notebooks
merge_notebook_findings()
