# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # MODEL REGISTRATION, REPRODUCIBILITY AND REGISTRY GATE
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** November 2026
# MAGIC
# MAGIC **Purpose:** register the approved model of each task and the baseline fallback of
# MAGIC that task, linked to the approval row, the run, the frozen dataset version and the
# MAGIC model card. A change creates a new version row, and the entries of a task that the
# MAGIC owner does not approve any more are retired. The registration reads recorded
# MAGIC results only; no model is loaded, refitted or scored. Then reload each registered
# MAGIC model of every ecosystem from its stored run, score it on the validation rows again
# MAGIC and compare with the recorded validation value; the processor type, the Python
# MAGIC version and the library versions of this compute are recorded (run the notebook once
# MAGIC on each processor type in use). The check rows are stored after each task, and a
# MAGIC model that passed at the same version on the same processor type is not checked again
# MAGIC (RECHECK names what is checked again). A Spark session that ends is replaced. The
# MAGIC registry gate then checks the registry record
# MAGIC and the reproducibility checks and writes both of each ecosystem to the repository
# MAGIC as markdown. Hard failures of the gate: an approved task without its registered
# MAGIC model and fallback, an entry for a task that is not approved, an entry that differs
# MAGIC from its approval row, an entry without a run, at another frozen version or without
# MAGIC a card, version numbers with a gap, a row that holds only some of the code, data,
# MAGIC file and task versions, a recorded version that no longer matches, a registered
# MAGIC entry without a check of its current version, a failed check, and a check row
# MAGIC without its environment.

# COMMAND ----------

# DBTITLE 1,Model library
# MAGIC %run ./_model_lib

# COMMAND ----------

# DBTITLE 1,Imports
import os as _os

# COMMAND ----------

# DBTITLE 1,Configuration
COMPONENT = "models/register/01_register_models"
# (): a model that passed at the same version on this processor type is not checked
# again. ("dataset",) or ("dataset.task",): these are checked again. ("all",): all.
RECHECK = ()
# {(task_id, model_name, role): {"status": "deprecated" | "retired", "reason": "..."}}
LIFECYCLE_CHANGES = {}
FINDINGS_DIR = _findings_dir()
_os.makedirs(FINDINGS_DIR, exist_ok=True)
# the findings folder is src/findings/model_findings: three levels below the root
REPO_ROOT = _os.path.dirname(_os.path.dirname(_os.path.dirname(FINDINGS_DIR)))
print(f"OK  repository root: {REPO_ROOT}")

# COMMAND ----------

# DBTITLE 1,Run identity
check_redo_names("RECHECK", RECHECK, TASKS)
require_spark_session("the first read")
rid = model_run_id()
start_log_batch()  # the check rows are appended before the findings read them

# COMMAND ----------

# DBTITLE 1,Read the decisions, the fit environment and the registry so far
with timed_cell("Read the decisions and the registry"):
    evidence = {}
    for eco in ECOSYSTEMS:
        approvals = [
            r.asDict() for r in read_model("model_approval", ecosystem=eco).collect()
        ]
        fit_rows = (
            read_model("task_run_context", ecosystem=eco)
            .filter(~F.col("smoke") & (F.col("status") == "finished"))
            .select("task_id", "library_versions", "recorded_at")
            .collect()
        )
        fit_versions = {}
        for r in sorted(fit_rows, key=lambda r: str(r["recorded_at"])):
            fit_versions[r["task_id"]] = r["library_versions"]
        existing = registry_rows(eco)
        evidence[eco] = (approvals, fit_versions, existing)
        print(
            f"{eco}: {len(approvals)} decision row(s), {len(existing)} registry row(s)"
        )

# COMMAND ----------

# DBTITLE 1,Plan the new version rows
with timed_cell("Plan the new version rows"):
    now = now_utc()
    planned = {}
    for eco, (approvals, fit_versions, existing) in evidence.items():
        wanted = registry_entries(approvals, fit_versions)
        changes = {
            **withdrawn_changes(existing, approvals),
            **{
                k: v
                for k, v in LIFECYCLE_CHANGES.items()
                if TASK_BY_ID[k[0]]["ecosystem"] == eco
            },
        }
        planned[eco] = plan_versions(existing, wanted, changes, rid, now)
        print(
            f"{eco}: {len(wanted)} entry(ies) allowed, {len(planned[eco])} new row(s)"
        )

# COMMAND ----------

# DBTITLE 1,New version rows
with timed_cell("New version rows"):
    for eco, rows in planned.items():
        for r in rows:
            print(
                eco,
                r["task_id"],
                r["model_name"],
                r["role"],
                f"v{r['version']}",
                r["lifecycle_status"],
                r["reason"],
            )

# COMMAND ----------

# DBTITLE 1,The version fields of the new entries
# A new registered version records its code, data, file and task definition. Old
# versions keep NULL (not recorded); a retired or deprecated row keeps what it had.
with timed_cell("Version fields of the new entries"):
    for eco, rows in planned.items():
        for r in rows:
            if r["lifecycle_status"] == "registered" and not r.get("data_fingerprint"):
                r.update(version_fields_of(r))

# COMMAND ----------

# DBTITLE 1,The planned registry passes the guards
with timed_cell("Guards of the planned registry"):
    _problems = [
        (eco, *problem)
        for eco, (approvals, _fit, existing) in evidence.items()
        for problem in planned_registry_problems(existing, planned[eco], approvals)
    ]
    guard(
        COMPONENT,
        rid,
        "planned_registry_is_consistent",
        _problems,
        "ecosystem, task, problem, model",
    )

# COMMAND ----------

# DBTITLE 1,Write the new version rows
with timed_cell("Write the new version rows"):
    for eco, rows in planned.items():
        if not rows:
            print(f"OK  {eco}: registry unchanged")
            continue
        cols = row_columns("model_registry", ecosystem=eco)
        tuples = [tuple(r.get(c) for c in cols) for r in rows]
        append_model_rows(
            spark.createDataFrame(tuples, MODEL_DDL["model_registry"]),
            "model_registry",
            ecosystem=eco,
        )
        print(f"OK  {eco}: {len(rows)} row(s) appended")

# COMMAND ----------

# DBTITLE 1,Every entry has an artifact and a card
with timed_cell("Artifact and card of every entry"):
    _unlinked = []
    for eco in evidence:
        latest = latest_versions(registry_rows(eco))
        _unlinked += [key for key, r in latest.items() if not r["mlflow_run_id"]]
        _unlinked += entries_without_card(latest.values(), REPO_ROOT)
    guard(
        COMPONENT,
        rid,
        "every_entry_has_a_run_and_a_card",
        _unlinked,
        "entries without a run or a card",
    )

# COMMAND ----------

# DBTITLE 1,Write the findings of this notebook
with timed_cell("Findings of the registration"):
    write_model_findings(
        ECOSYSTEMS,
        "register__01_register_models",
        "Register Models",
        ["model_registry"],
        rid,
    )

# COMMAND ----------

# DBTITLE 1,Environment of this compute
print(environment_record())

# COMMAND ----------

# DBTITLE 1,Check every registered model (the rows are stored after each task)
with timed_cell("Check every registered model"):
    checked = {eco: reproduce_ecosystem(eco, rid, RECHECK) for eco in ECOSYSTEMS}

# COMMAND ----------

# DBTITLE 1,Every registered model was checked and every check passed
with timed_cell("Every check passed"):
    for eco, rows in checked.items():
        registered = {
            _entry_key(r)
            for r in latest_versions(registry_rows(eco)).values()
            if r["lifecycle_status"] != "retired"
        }
        guard(
            COMPONENT,
            rid,
            f"every_registered_model_checked:{eco}",
            sorted(registered - {_entry_key(r) for r in rows}),
            "not checked",
        )
        guard(
            COMPONENT,
            rid,
            f"reproducibility_checks_passed:{eco}",
            [
                (r["task_id"], r["model_name"], r["rescore_status"], r["detail"])
                for r in rows
                if r["status"] != CHECK_PASSED
            ],
            "failed",
        )

# COMMAND ----------

# DBTITLE 1,Write the findings of this notebook
with timed_cell("Findings of the checks"):
    write_model_findings(
        ECOSYSTEMS,
        "register__02_reproducibility",
        "Reproducibility Check",
        ["registry_check"],
        rid,
        notes=skip_notes(
            [
                f"{r['task_id']} ({r['model_name']})"
                for rows in checked.values()
                for r in rows
                if r["run_id"] != rid
            ],
            "passed earlier at the same version on this processor type",
        ),
    )

# COMMAND ----------

# DBTITLE 1,Read the registry, the decisions and the checks
with timed_cell("Read the registry and the checks"):
    record = {}
    for eco in ECOSYSTEMS:
        registry = registry_rows(eco)
        approvals = [
            r.asDict() for r in read_model("model_approval", ecosystem=eco).collect()
        ]
        checks = check_rows(eco)
        record[eco] = (registry, approvals, checks)
        print(f"{eco}: {len(registry)} registry row(s), {len(checks)} check row(s)")

# COMMAND ----------

# DBTITLE 1,Every approved task is registered once with its fallback, and only those
with timed_cell("Approved tasks and entries"):
    _wrong, _extra = [], []
    for registry, approvals, _checks in record.values():
        counts = {}
        for r in latest_versions(registry).values():
            if r["lifecycle_status"] != "retired":
                key = (r["task_id"], r["role"])
                counts[key] = counts.get(key, 0) + 1
        approved = {
            a["task_id"]
            for a in approvals
            if a["role"] == "selected" and a["decision"] in APPROVED
        }
        for task_id in approved:
            for role in REGISTRY_ROLES:
                n = counts.get((task_id, role))
                if n != 1:
                    _wrong.append((task_id, role, n))
        for r in latest_versions(registry).values():
            if r["lifecycle_status"] == "registered" and r["task_id"] not in approved:
                _extra.append((r["task_id"], r["model_name"], r["role"]))
    guard(
        COMPONENT,
        rid,
        "every_approved_task_registered_once_with_fallback",
        _wrong,
        "task, role, entries",
    )
    guard(
        COMPONENT,
        rid,
        "no_registered_entry_for_an_unapproved_task",
        _extra,
        "registered although not approved",
    )

# COMMAND ----------

# DBTITLE 1,Each registered entry equals its approval row
with timed_cell("Entries equal their approval rows"):
    _differs = []
    for registry, approvals, _checks in record.values():
        wanted = {_entry_key(w): w for w in registry_entries(approvals, {})}
        for key, r in latest_versions(registry).items():
            w = wanted.get(key)
            if r["lifecycle_status"] != "registered":
                continue
            diff = [f for f in LINK_FIELDS if w is None or r[f] != w[f]]
            if diff:
                _differs.append((*key, diff))
    guard(
        COMPONENT,
        rid,
        "registered_entry_equals_its_approval_row",
        _differs,
        "registry behind the approval record",
    )

# COMMAND ----------

# DBTITLE 1,Each entry has a run, an artifact address, the frozen version and a card
with timed_cell("Run, artifact, version and card"):
    _latest = [
        r
        for registry, _a, _c in record.values()
        for r in latest_versions(registry).values()
    ]
    guard(
        COMPONENT,
        rid,
        "every_entry_has_a_run_and_an_artifact",
        [
            (r["task_id"], r["model_name"])
            for r in _latest
            if not r["mlflow_run_id"] or not r["artifact_uri"]
        ],
        "entries without a run or an artifact",
    )
    _frozen = {
        t["task_id"]: frozen_version(t["dataset_id"], t["ecosystem"]) for t in TASKS
    }
    guard(
        COMPONENT,
        rid,
        "entry_at_the_frozen_dataset_version",
        [
            (
                r["task_id"],
                r["model_name"],
                r["frozen_delta_version"],
                _frozen[r["task_id"]],
            )
            for r in _latest
            if r["lifecycle_status"] == "registered"
            and r["frozen_delta_version"] != _frozen[r["task_id"]]
        ],
        "task, model, entry version, frozen version",
    )
    guard(
        COMPONENT,
        rid,
        "every_entry_has_a_card",
        entries_without_card(_latest, REPO_ROOT),
        "entries without a card file",
    )

# COMMAND ----------

# DBTITLE 1,Version numbers and version fields
with timed_cell("Version numbers and fields"):
    _gaps = []
    for registry, _a, _c in record.values():
        seen = {}
        for r in registry:
            seen.setdefault(_entry_key(r), []).append(r["version"])
        for key, versions in seen.items():
            if sorted(versions) != list(range(1, len(versions) + 1)):
                _gaps.append((*key, sorted(versions)))
    guard(
        COMPONENT,
        rid,
        "version_numbers_have_no_gap_or_repeat",
        _gaps,
        "entry, versions",
    )
    print(
        "version rows without recorded versions: "
        f"{sum(versions_not_recorded(registry) for registry, _a, _c in record.values())}"
    )
    guard(
        COMPONENT,
        rid,
        "version_fields_are_complete_or_absent",
        [
            problem
            for registry, _a, _c in record.values()
            for problem in version_field_problems(registry)
        ],
        "task, model, role, version, lacking",
    )
    _changed = []
    for registry, _a, _c in record.values():
        live = [
            r
            for r in latest_versions(registry).values()
            if r["lifecycle_status"] != "retired"
        ]
        _changed += version_field_mismatches(live)
    guard(
        COMPONENT,
        rid,
        "recorded_version_fields_match",
        _changed,
        "task, model, version, field",
    )

# COMMAND ----------

# DBTITLE 1,Every registered entry has a passed check of its current version
with timed_cell("Checks of the current versions"):
    _unchecked, _failed, _bare = [], [], []
    for registry, _a, checks in record.values():
        done = {(*_entry_key(c), c["registry_version"]) for c in checks}
        current = {k: r["version"] for k, r in latest_versions(registry).items()}
        for key, r in latest_versions(registry).items():
            if r["lifecycle_status"] != "retired" and (*key, r["version"]) not in done:
                _unchecked.append((*key, r["version"]))
        for c in latest_checks(checks).values():
            is_current = c["registry_version"] == current.get(_entry_key(c))
            if is_current and c["status"] != CHECK_PASSED:
                _failed.append(
                    (
                        *_entry_key(c),
                        c["processor_type"],
                        c["rescore_status"],
                        c["detail"],
                    )
                )
        _bare += [
            (*_entry_key(c), c["processor_type"])
            for c in checks
            if not c["processor_type"]
            or not c["python_version"]
            or not c["library_versions"]
        ]
    guard(
        COMPONENT, rid, "every_registered_entry_checked", _unchecked, "entry, version"
    )
    guard(
        COMPONENT,
        rid,
        "every_reproducibility_check_passed",
        _failed,
        "entry, processor, re-score, detail",
    )
    guard(
        COMPONENT,
        rid,
        "every_check_records_its_environment",
        _bare,
        "check rows without processor type, Python version or libraries",
    )
    for eco, (_r, _a, checks) in record.items():
        print(
            eco,
            "processor types checked:",
            sorted({c["processor_type"] for c in checks}),
        )

# COMMAND ----------

# DBTITLE 1,Write the registry findings
with timed_cell("Write the registry findings"):
    stop_log_batch()  # the held check rows are appended before they are read
    results = [
        r.asDict()
        for r in spark.table(AUDIT_TABLE)
        .filter(
            (F.col("stage") == ML_STAGE) & F.col("component").like("models/register/%")
        )
        .select("component", "metric_name", "status", "error_detail", "recorded_at")
        .collect()
    ]
    results = current_check_rows(results, notebook_stems(("register",)))
    stamp = now_utc().strftime("%Y-%m-%dT%H:%MZ")
    for eco in ECOSYSTEMS:
        registry, _approvals, checks = record[eco]
        text = render_registry_findings(eco, registry, checks, results, stamp)
        with open(
            _os.path.join(FINDINGS_DIR, f"{eco}_registry.md"), "w", encoding="utf-8"
        ) as fh:
            fh.write(text + "\n")
        print(f"OK  {eco}_registry.md")

# COMMAND ----------

# DBTITLE 1,Merge the findings of the notebooks
with timed_cell("Merge the findings", last=True):
    merge_notebook_findings()
