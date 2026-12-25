# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # MODEL CARDS AND APPROVAL GATE
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** November 2026
# MAGIC
# MAGIC **Purpose:** write one model card per approved task to the repository
# MAGIC (`src/model_cards/`), from the recorded decisions, evaluation results, flags and run
# MAGIC context. The cards are committed, so private paths and e-mail addresses are removed.
# MAGIC The approval gate then fails the run when a task has no decision, a decision is not
# MAGIC the owner's, an override has no reason, a blocking rule is passed without an
# MAGIC override, an approved model lacks its evaluation at the frozen version or its stored
# MAGIC artifact, an approved task has no model card, a card holds a private path, an e-mail
# MAGIC address or a planning reference, or a genomics card or findings text holds an
# MAGIC identifier. Then it writes the decision record of each ecosystem to the repository
# MAGIC as markdown.

# COMMAND ----------

# DBTITLE 1,Model library
# MAGIC %run ../_model_lib

# COMMAND ----------

# DBTITLE 1,Imports
import os as _os
import re as _re_card

# COMMAND ----------

# DBTITLE 1,Configuration
# the cards sit next to the findings: src/model_cards beside src/findings
CARDS_DIR = _os.path.join(
    _os.path.dirname(_os.path.dirname(_findings_dir())), "model_cards"
)
print(f"OK  cards directory: {CARDS_DIR}")
RESULT_FIELDS = (
    "task_id",
    "model_name",
    "metric",
    "value",
    "validation_value",
    "n_rows",
)
CONTEXT_FIELDS = (
    "task_id",
    "status",
    "run_id",
    "data_notes",
    "library_versions",
    "recorded_at",
)

# COMMAND ----------

# DBTITLE 1,Run identity
require_spark_session("the first read")
rid = model_run_id()
start_log_batch()  # the check rows are appended once, before the findings read them

# COMMAND ----------

# DBTITLE 1,Event counts of the survival dataset, train and validation only


def survival_event_lines(task_id: str) -> list:
    ctx = TaskContext(task_id, rid, record=False)
    counts = (
        read_frozen(ctx, apply_smoke=False)
        .groupBy("partition")
        .agg(
            F.count("*").alias("rows"),
            F.sum(F.col("target_event").cast("int")).alias("events"),
        )
        .collect()
    )
    lines = [
        f"- events in the frozen data, {r['partition']}: {r['events']} of "
        f"{r['rows']} rows"
        for r in sorted(counts, key=lambda r: r["partition"])
    ]
    return [*lines, "- events in the held-out partition: not recorded"]


EXTRA_FACTS = {t["task_id"]: survival_event_lines for t in tasks_of("survival")}

# COMMAND ----------

# DBTITLE 1,Read the decisions and the evidence
evidence = {}
for eco in ECOSYSTEMS:
    spec = spec_from_rows(read_model("approval_spec", ecosystem=eco).collect())
    approvals = [
        r.asDict() for r in read_model("model_approval", ecosystem=eco).collect()
    ]
    results = [
        r.asDict()
        for r in read_model("evaluation_results", ecosystem=eco)
        .filter(~F.col("smoke") & (F.col("status") == "ok"))
        .select(*RESULT_FIELDS)
        .collect()
    ]
    flags = [
        r.asDict() for r in read_model("evaluation_flags", ecosystem=eco).collect()
    ]
    eval_context = [
        r.asDict()
        for r in read_model(APPROVAL_CONTEXT_TABLE, ecosystem=eco)
        .filter(~F.col("smoke"))
        .select(*CONTEXT_FIELDS)
        .collect()
    ]
    fit_context = [
        r.asDict()
        for r in read_model("task_run_context", ecosystem=eco)
        .filter(~F.col("smoke") & (F.col("status") == "finished"))
        .select(*CONTEXT_FIELDS)
        .collect()
    ]
    params = {
        (r["task_id"], r["model_name"]): r["params"]
        for r in read_model("candidate_results", ecosystem=eco)
        .filter(~F.col("smoke") & (F.col("status") == "ok"))
        .select("task_id", "model_name", "params")
        .distinct()
        .collect()
    }
    evidence[eco] = (spec, approvals, results, flags, eval_context, fit_context, params)
    print(f"{eco}: {len(approvals)} decision row(s)")

# COMMAND ----------

# DBTITLE 1,Build the cards of the approved tasks
cards = {}
stamp = now_utc().strftime("%Y-%m-%dT%H:%MZ")
for eco, (
    spec,
    approvals,
    results,
    flags,
    eval_ctx,
    fit_ctx,
    params,
) in evidence.items():
    cards[eco] = {}
    for sel in (a for a in approvals if a["role"] == "selected"):
        if sel["decision"] not in APPROVED or sel["decided_by"] != DECIDER_OWNER:
            continue
        tid = sel["task_id"]
        base = next(
            a
            for a in approvals
            if a["task_id"] == tid and a["role"] == "baseline_fallback"
        )
        facts = {
            "results": [r for r in results if r["task_id"] == tid],
            "flags": [
                f
                for f in flags
                if f["task_id"] == tid and f["model_name"] == sel["model_name"]
            ],
            "eval_context": [c for c in eval_ctx if c["task_id"] == tid],
            "fit_context": [c for c in fit_ctx if c["task_id"] == tid],
            "params": params.get((tid, sel["model_name"])),
            "extra": EXTRA_FACTS[tid](tid) if tid in EXTRA_FACTS else [],
        }
        cards[eco][tid] = render_model_card(
            TASK_BY_ID[tid], sel, base, facts, spec, stamp
        )
print({eco: len(v) for eco, v in cards.items()})

# COMMAND ----------

# DBTITLE 1,Write the cards and remove cards of tasks no longer approved
for eco, items in cards.items():
    folder = _os.path.join(CARDS_DIR, eco)
    _os.makedirs(folder, exist_ok=True)
    for name in sorted(_os.listdir(folder)):
        if name.endswith(".md") and name.removesuffix(".md") not in items:
            _os.remove(_os.path.join(folder, name))
            print(f"removed {eco}/{name}")
    for tid, text in items.items():
        with open(_os.path.join(folder, f"{tid}.md"), "w", encoding="utf-8") as fh:
            fh.write(text + "\n")
        print(f"OK  {eco}/{tid}.md")

# COMMAND ----------

# DBTITLE 1,Write the findings of this notebook
write_model_findings(
    ECOSYSTEMS,
    "approve__03_model_cards",
    "Model Cards",
    [],
    rid,
    notes={
        eco: [f"{len(items)} card(s) written to src/model_cards/{eco}"]
        for eco, items in cards.items()
    },
)

# COMMAND ----------

# DBTITLE 1,Configuration
COMPONENT = "models/approve/03_model_cards"
FINDINGS_DIR = _findings_dir()
PRIVATE = _re_card.compile(r"/Users/(?!<user>)|[\w.+-]+@[\w-]+\.[\w.]+")
DOC_REFERENCE = _re_card.compile(r"doc[s]/|ADR-\d|UC-\d|\bPhase \d|\bEntry \d{3}")
# a genomics text states counts, rates and metrics only: no variant, gene or sample id
GENOMICS_IDENTIFIER = _re_card.compile(
    r"\brs\d{3,}\b|\bENS[GTP]\d{6,}|\bchr[0-9XYM]+[:_-]\d+|\b[NX][MPR]_\d{5,}|\bTCGA-"
)
# a literature text states counts, rates and metrics only: no DOI, work or author id
LITERATURE_IDENTIFIER = _re_card.compile(
    r"\b10\.\d{4,9}/\S+|\b[WAI]\d{8,}\b|\b\d{4}-\d{4}-\d{4}-\d{3}[\dX]\b"
)

# COMMAND ----------

# DBTITLE 1,Read the decisions and the evaluation record
record = {}
for eco in ECOSYSTEMS:
    approvals = [
        r.asDict() for r in read_model("model_approval", ecosystem=eco).collect()
    ]
    evaluated = {
        (r["task_id"], r["model_name"]): r["frozen_delta_version"]
        for r in read_model("evaluation_results", ecosystem=eco)
        .filter(~F.col("smoke") & (F.col("status") == "ok"))
        .select("task_id", "model_name", "frozen_delta_version")
        .distinct()
        .collect()
    }
    spec = (
        read_model("approval_spec", ecosystem=eco).agg(F.min("recorded_at")).first()[0]
    )
    record[eco] = (approvals, evaluated, spec)
    print(f"{eco}: {len(approvals)} decision row(s)")

# COMMAND ----------

# DBTITLE 1,Every task has a selected model and a baseline fallback
_none = []
for t in TASKS:
    rows = record[t["ecosystem"]][0]
    roles = {r["role"] for r in rows if r["task_id"] == t["task_id"]}
    if not {"selected", "baseline_fallback"} <= roles:
        _none.append(t["task_id"])
guard(COMPONENT, rid, "every_task_has_a_decision", _none, "no decision")

# COMMAND ----------

# DBTITLE 1,Decision values are valid and every decision is the owner's
_rows = [r for approvals, _e, _s in record.values() for r in approvals]
guard(
    COMPONENT,
    rid,
    "decision_values_valid",
    [
        (r["task_id"], r["model_name"], r["decision"], r["restriction"])
        for r in _rows
        if r["decision"] not in DECISIONS
        or r["role"] not in ROLES
        or r["restriction"] not in (None, *RESTRICTIONS)
    ],
    "invalid values",
)
guard(
    COMPONENT,
    rid,
    "every_decision_is_the_owners",
    [
        (r["task_id"], r["model_name"])
        for r in _rows
        if r["decided_by"] != DECIDER_OWNER
    ],
    "decided by the rule engine only",
)

# COMMAND ----------

# DBTITLE 1,An override carries a reason and a blocking rule is passed only by one
guard(
    COMPONENT,
    rid,
    "override_has_a_reason",
    [
        (r["task_id"], r["model_name"])
        for r in _rows
        if r["overridden"] and not (r["override_reason"] or "").strip()
    ],
    "override without a reason",
)
_passed = []
for r in _rows:
    rules = _json.loads(r["rules"] or "[]")
    blocked = any(
        x["rule"] in BLOCKING_RULES and x["outcome"] == "blocking" for x in rules
    )
    justified = r["overridden"] and (r["override_reason"] or "").strip()
    approved = r["role"] == "selected" and r["decision"] in APPROVED
    if approved and blocked and not justified:
        _passed.append((r["task_id"], r["model_name"]))
guard(
    COMPONENT, rid, "blocking_rule_passed_only_by_override", _passed, "approved against"
)

# COMMAND ----------

# DBTITLE 1,An approved model has an evaluation at the frozen version and an artifact
_frozen = {t["task_id"]: frozen_version(t["dataset_id"], t["ecosystem"]) for t in TASKS}
_unsupported = []
for approvals, evaluated, _s in record.values():
    for r in approvals:
        if r["role"] != "selected" or r["decision"] not in APPROVED:
            continue
        key = (r["task_id"], r["model_name"])
        if not (evaluated.get(key) == _frozen[r["task_id"]] and r["mlflow_run_id"]):
            _unsupported.append(key)
guard(
    COMPONENT,
    rid,
    "approved_model_evaluated_at_frozen_version_with_artifact",
    _unsupported,
    "approved without evaluation or artifact",
)

# COMMAND ----------

# DBTITLE 1,Rules were recorded before the first recommendation
_late = []
for eco, (approvals, _e, recorded) in record.items():
    first = min((r["recommended_at"] for r in approvals), default=None)
    if recorded is None or (first is not None and recorded > first):
        _late.append(eco)
guard(COMPONENT, rid, "rules_recorded_before_first_recommendation", _late, "late")

# COMMAND ----------

# DBTITLE 1,Read the approved models and the cards on disk
approved = {}
cards = {}
for eco in ECOSYSTEMS:
    approved[eco] = {
        r["task_id"]: r["model_name"]
        for r in record[eco][0]
        if r["role"] == "selected" and r["decision"] in APPROVED
    }
    folder = _os.path.join(CARDS_DIR, eco)
    cards[eco] = {}
    if _os.path.isdir(folder):
        for name in _os.listdir(folder):
            if name.endswith(".md"):
                with open(_os.path.join(folder, name), encoding="utf-8") as fh:
                    cards[eco][name.removesuffix(".md")] = fh.read()
    print(f"{eco}: {len(approved[eco])} approved task(s), {len(cards[eco])} card(s)")

# COMMAND ----------

# DBTITLE 1,Cards: one per approved task, the approved model, no private text
guard(
    COMPONENT,
    rid,
    "every_approved_task_has_a_card",
    [(eco, t) for eco, tasks in approved.items() for t in tasks if t not in cards[eco]]
    + [
        (eco, t)
        for eco, found in cards.items()
        for t in found
        if t not in approved[eco]
    ],
    "missing or not approved",
)
guard(
    COMPONENT,
    rid,
    "card_names_the_approved_model",
    [
        (eco, t)
        for eco, found in cards.items()
        for t, text in found.items()
        if t in approved[eco] and f"model `{approved[eco][t]}`" not in text
    ],
    "card names another model",
)
guard(
    COMPONENT,
    rid,
    "cards_hold_no_private_or_planning_text",
    [
        (eco, t)
        for eco, found in cards.items()
        for t, text in found.items()
        if PRIVATE.search(text) or DOC_REFERENCE.search(text)
    ],
    "cards with private or planning text",
)

# COMMAND ----------

# DBTITLE 1,Genomics texts hold no variant, gene or sample identifier
_texts = {f"card {t}": text for t, text in cards.get("genomics", {}).items()}
for _name in sorted(_os.listdir(FINDINGS_DIR)) if _os.path.isdir(FINDINGS_DIR) else []:
    if _name.startswith("genomics") and _name.endswith(".md"):
        with open(_os.path.join(FINDINGS_DIR, _name), encoding="utf-8") as fh:
            _texts[f"findings {_name}"] = fh.read()
guard(
    COMPONENT,
    rid,
    "genomics_texts_hold_no_identifier",
    [name for name, text in _texts.items() if GENOMICS_IDENTIFIER.search(text)],
    "texts with an identifier",
)

# COMMAND ----------

# DBTITLE 1,Literature texts hold no DOI, work or author identifier
_literature_texts = {
    f"card {t}": text for t, text in cards.get("literature", {}).items()
}
for _name in sorted(_os.listdir(FINDINGS_DIR)) if _os.path.isdir(FINDINGS_DIR) else []:
    if _name.startswith("literature") and _name.endswith(".md"):
        with open(_os.path.join(FINDINGS_DIR, _name), encoding="utf-8") as fh:
            _literature_texts[f"findings {_name}"] = fh.read()
guard(
    COMPONENT,
    rid,
    "literature_texts_hold_no_identifier",
    [
        name
        for name, text in _literature_texts.items()
        if LITERATURE_IDENTIFIER.search(text)
    ],
    "texts with an identifier",
)

# COMMAND ----------

# DBTITLE 1,Write the approval findings
_os.makedirs(FINDINGS_DIR, exist_ok=True)
stop_log_batch()  # the held check rows are appended before they are read
checks = [
    r.asDict()
    for r in spark.table(AUDIT_TABLE)
    .filter((F.col("stage") == ML_STAGE) & F.col("component").like("models/approve/%"))
    .select("component", "metric_name", "status", "error_detail", "recorded_at")
    .collect()
]
checks = current_check_rows(checks, notebook_stems(("approve",)))
stamp = now_utc().strftime("%Y-%m-%dT%H:%MZ")
for eco in ECOSYSTEMS:
    rows = [r.asDict() for r in read_model("model_approval", ecosystem=eco).collect()]
    spec = [r.asDict() for r in read_model("approval_spec", ecosystem=eco).collect()]
    text = render_approval_findings(eco, rows, spec, checks, stamp)
    with open(
        _os.path.join(FINDINGS_DIR, f"{eco}_approval.md"), "w", encoding="utf-8"
    ) as fh:
        fh.write(text + "\n")
    print(f"OK  {eco}_approval.md")

# COMMAND ----------

# DBTITLE 1,Merge the findings of the notebooks
merge_notebook_findings()
