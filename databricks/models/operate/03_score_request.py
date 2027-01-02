# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # SCORE REQUEST
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** November 2026
# MAGIC
# MAGIC **Purpose:** score stored rows of one task with its registered model and write them
# MAGIC to `scoring_requests`. The default request scores the newest day (at most 100
# MAGIC rows). Run on the compute type of the registered model.

# COMMAND ----------

# DBTITLE 1,Model library
# MAGIC %run ../_model_lib

# COMMAND ----------

# DBTITLE 1,Configuration
COMPONENT = "models/operate/03_score_request"

# COMMAND ----------

# DBTITLE 1,Request settings
# All settings are optional. Empty values give the default request.
TASK_ID = ""  # a task id; empty scores every tabular task
REQUEST_ECOSYSTEMS = ()  # for example ("energy",); empty covers all; TASK_ID wins
KEYS = {}  # key columns and values, for example {"unit_id": "A1"}
WINDOW_START = ""  # a date, only for a task with a time column
WINDOW_END = ""  # a date, only for a task with a time column
REQUEST_ID = ""  # empty gives a new request id

# COMMAND ----------

# DBTITLE 1,Run identity
require_spark_session("the first read")
rid = model_run_id()

# COMMAND ----------

# DBTITLE 1,Score the request
if TASK_ID and (KEYS or WINDOW_START or WINDOW_END):
    results = [score_request(TASK_ID, KEYS, WINDOW_START, WINDOW_END, REQUEST_ID, rid)]
    failed = []
elif TASK_ID:
    results = [score_default_request(TASK_ID, rid, REQUEST_ID)]
    failed = []
else:
    results, failed = score_default_requests(rid, REQUEST_ECOSYSTEMS)

# COMMAND ----------

# DBTITLE 1,Every request produced rows and the id is new
guard(
    COMPONENT,
    rid,
    "score_request_wrote_rows",
    [
        (r["task_id"], r["rows"], r["stored"])
        for r in results
        if r["rows"] == 0 or r["stored"] != r["rows"]
    ]
    + list(failed),
    "task, rows, stored; failed",
)

# COMMAND ----------

# DBTITLE 1,Write the findings of this notebook
write_model_findings(
    tuple(sorted({r["ecosystem"] for r in results}))
    or request_ecosystems(REQUEST_ECOSYSTEMS),
    "operate__03_score_request",
    "Score Request",
    ["scoring_requests"],
    rid,
    task_ids=[r["task_id"] for r in results],
)
