# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # INFERENCE -- HOSTED MODELS, TOOL CHOICE, CPU BACKENDS AND THE MODEL CHOICE
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** December 2026
# MAGIC
# MAGIC **Purpose:** every language model check in one run, on serverless CPU.
# MAGIC `hosted` sends one tool question to each candidate endpoint of
# MAGIC `ai/inference.yml`. `tool choice` asks every question of
# MAGIC `ai/inference_quality/questions.yml` to each endpoint that answered, with the
# MAGIC tools of the contract lock, and judges the holdout questions with the gate of
# MAGIC the knowledge search. `vllm` installs its server into an environment of its
# MAGIC own, serves the open-weight model of the `foundation_models` volume on the
# MAGIC CPU and answers the holdout questions. A backend that fails gets the status
# MAGIC `failed` and the run goes on. The choice of
# MAGIC the main and the fallback model goes to `ai/inference_quality/choice.json`;
# MAGIC it is provisional while a question waits for approval. The open-weight model
# MAGIC is downloaded from the Hub into the volume here (`fetch: databricks`); its
# MAGIC revision is pinned with `python -m scripts.models.foundation_model_upload`.
# MAGIC Findings go to
# MAGIC `src/findings/inference_findings/inference.md`.

# COMMAND ----------

# DBTITLE 1,Gold library (audit, findings helpers, repo root)
# MAGIC %run ./gold/_gold_common

# COMMAND ----------

# DBTITLE 1,Imports and the inference library of the repository
import datetime as _dt
import platform
import sys
import tempfile
from pathlib import Path

from databricks.sdk import WorkspaceClient

sys.path.insert(0, repo_root())
from ai import inference as inf
from ai.knowledge import corpus as kc
from ai.knowledge import quality as ql
from ai.mcp_servers import contracts
from scripts.models import foundation_model_upload as fu

# COMMAND ----------

# DBTITLE 1,Configuration
STAGE = "inference"
COMPONENT = "inference"
RID = _dt.datetime.now(_dt.UTC).strftime("inference-%Y%m%dT%H%M%SZ")
CONFIG = inf.load_config()
LIMITS = CONFIG["limits"]
LOCK = contracts.read_lock()
TOOLS = inf.tool_specs(LOCK)
QUESTION_SET = inf.tool_questions(lock=LOCK)
ASKED, BASIS = inf.questions_to_ask(QUESTION_SET)
HOLDOUT = [q for q in ASKED if q.split == ql.HOLDOUT]
WORKSPACE = WorkspaceClient()
SETTINGS = inf.Settings(
    host=WORKSPACE.config.host, headers=WORKSPACE.config.authenticate
)
WORK_DIR = Path(tempfile.gettempdir()) / "ecrmap_inference"
RUNS, HOLDOUT_RUNS, SUMMARIES, GATES, LOCAL_ROWS = [], [], [], {}, []
print(
    f"{RID}: {len(TOOLS)} tools, {len(ASKED)} questions ({len(HOLDOUT)} holdout), "
    f"basis {BASIS}, {len(CONFIG['candidates'])} hosted candidates"
)

# COMMAND ----------

# DBTITLE 1,Library -- records, gate and audit row of one evaluated model


def finish_model(ref, found):
    """Store the run records of one model, judge its holdout and log the result."""
    outcomes, rows, stopped = found
    run = inf.tool_run_record(ref, "all", outcomes, rows, QUESTION_SET, BASIS, stopped)
    holdout = inf.of_split(run, ql.HOLDOUT)
    checks = inf.gate(holdout, inf.latest_run(ref.backend, ref.name, ql.HOLDOUT))
    for record in (run, holdout):
        inf.save_run(record)
    found_summary = inf.summary(holdout, checks)
    RUNS.append(run)
    HOLDOUT_RUNS.append(holdout)
    GATES[f"{ref.backend}:{ref.name}"] = checks
    SUMMARIES.append(found_summary)
    audit(
        COMPONENT,
        f"{ref.backend}:{ref.name}",
        "holdout_right_first_tool",
        float(found_summary["right_first_tool"]),
        status="PASS" if found_summary["gate_passed"] else "WARN",
        error="; ".join(c["detail"] for c in checks if c["passed"] is False) or None,
        rid=RID,
        stage=STAGE,
    )
    print(f"{ref.backend}:{ref.name}: {found_summary}")


# COMMAND ----------

# DBTITLE 1,Hosted -- one tool question to each candidate endpoint
HOSTED_ROWS = []
probe = [
    {"role": "system", "content": CONFIG["tool_prompt"]},
    {"role": "user", "content": ASKED[0].text},
]
for name in CONFIG["candidates"]:
    reply = inf.chat_with_retry(
        CONFIG, inf.ModelRef("candidate", "hosted", name), probe, SETTINGS, tools=TOOLS
    )[-1]
    HOSTED_ROWS.append(
        {
            "model": name,
            "status": reply.status,
            "latency_ms": reply.latency_ms,
            "tool_call": bool(reply.tool_calls),
            "error": reply.error,
        }
    )
    audit(
        COMPONENT,
        f"hosted:{name}",
        "endpoint_answers",
        float(reply.status == inf.OK),
        status="PASS" if reply.status == inf.OK else "WARN",
        error=reply.error or None,
        rid=RID,
        stage=STAGE,
    )
    print(
        f"{name}: {reply.status}, {reply.latency_ms} ms, tool call {bool(reply.tool_calls)}"
    )

# COMMAND ----------

# DBTITLE 1,Tool choice -- every question to each hosted endpoint that answered
for row in HOSTED_ROWS:
    if row["status"] != inf.OK:
        print(f"{row['model']}: skipped, the check failed")
        continue
    ref = inf.ModelRef("candidate", "hosted", row["model"])
    finish_model(
        ref,
        inf.evaluate_tools(
            CONFIG, ref, ASKED, TOOLS, SETTINGS, seconds=LIMITS["evaluation_seconds"]
        ),
    )

# COMMAND ----------

# DBTITLE 1,Local backends -- fetch the open-weight model from the Hub into the volume
try:
    MODEL_PATH = fu.fetch_into_volume(fu.model_config(CONFIG["local_model"]))
    MODEL_PROBLEM = ""
except Exception as error:
    MODEL_PATH, MODEL_PROBLEM = (
        None,
        "model fetch failed: " + inf.safe_error(f"{type(error).__name__}: {error}"),
    )
print(f"local model: {MODEL_PATH or MODEL_PROBLEM}")

# COMMAND ----------

# DBTITLE 1,Local backends -- each on the CPU (install, serve, holdout, stop)
for name in [n for n, b in CONFIG["backends"].items() if b["kind"] == inf.LOCAL]:
    if MODEL_PATH is None:
        row, found = (
            {"backend": name, "status": inf.FAILED, "detail": MODEL_PROBLEM},
            None,
        )
    else:
        print(f"{name}: install, start and evaluate")
        row, found = inf.evaluate_local(
            CONFIG, name, MODEL_PATH, HOLDOUT, TOOLS, WORK_DIR
        )
    LOCAL_ROWS.append(row)
    audit(
        COMPONENT,
        f"local:{name}",
        "backend_runs",
        float(row["status"] == inf.OK),
        status="PASS" if row["status"] == inf.OK else "WARN",
        error=row.get("detail") or None,
        rid=RID,
        stage=STAGE,
    )
    print(f"{name}: {row}")
    if found is not None:
        finish_model(inf.ModelRef("local", name, CONFIG["local_model"]), found)

# COMMAND ----------

# DBTITLE 1,Model choice -- main and fallback among the hosted models
CHOICE = {**inf.choose_models(SUMMARIES, BASIS), "run_id": RID, "created": kc.today()}
kc.write_json(inf.CHOICE_FILE, CHOICE)
audit(
    COMPONENT,
    "choice",
    "main_passed_gate",
    float(CHOICE["main_passed_gate"]),
    status="PASS" if CHOICE["main_passed_gate"] else "WARN",
    error=f"main {CHOICE['main']}, fallback {CHOICE['fallback']}, basis {BASIS}",
    rid=RID,
    stage=STAGE,
)
print(CHOICE)

# COMMAND ----------

# DBTITLE 1,Findings -- write inference.md
configured = ", ".join(f"{role}={ref['name']}" for role, ref in CONFIG["roles"].items())
FINDINGS = {
    "run_id": RID,
    "created": _dt.datetime.now(_dt.UTC).isoformat(timespec="seconds"),
    "question_set": (
        f"version {QUESTION_SET.version}, {len(ASKED)} questions, "
        f"hash {QUESTION_SET.set_hash[:12]}"
    ),
    "basis": BASIS,
    "environment": f"{platform.machine()}, Python {platform.python_version()}",
    "hosted": HOSTED_ROWS,
    "summaries": SUMMARIES,
    "runs": RUNS,
    "holdout_runs": HOLDOUT_RUNS,
    "gates": GATES,
    "local": LOCAL_ROWS,
    "choice": CHOICE,
    "configured": configured,
}
kc.write_text(inf.FINDINGS_FILE, inf.render_findings(FINDINGS))
print(f"written: {inf.FINDINGS_FILE}")

# COMMAND ----------

# DBTITLE 1,Write the buffered audit rows
flush_logs()
