# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # EDA -- ML DATASETS
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** November 2026
# MAGIC
# MAGIC **Purpose:** explore the fitted and frozen ML datasets after the ML gate: target,
# MAGIC feature shift, correlation, gaps and group sizes. The findings go to
# MAGIC `src/schemas/profiling/ml.md`.

# COMMAND ----------

# MAGIC %run ../_common

# COMMAND ----------

# MAGIC %md
# MAGIC ## EDA -- ML DATASETS OF ENERGY
# MAGIC
# MAGIC **Purpose:** Profile every fitted or frozen energy dataset. Counts, rates and
# MAGIC column names only.

# COMMAND ----------

# DBTITLE 1,Energy datasets
ENERGY = run_ml_eda("energy")

# COMMAND ----------

# MAGIC %md
# MAGIC ## EDA -- ML DATASETS OF COMMERCE
# MAGIC
# MAGIC **Purpose:** Profile every fitted or frozen commerce dataset. Counts, rates
# MAGIC and column names only.

# COMMAND ----------

# DBTITLE 1,Commerce datasets
COMMERCE = run_ml_eda("commerce")

# COMMAND ----------

# MAGIC %md
# MAGIC ## EDA -- ML DATASETS OF GENOMICS
# MAGIC
# MAGIC **Purpose:** Profile every fitted or frozen genomics dataset. Counts, rates
# MAGIC and column names only; no minimum, maximum or percentile value of any column
# MAGIC is written.

# COMMAND ----------

# DBTITLE 1,Genomics datasets
GENOMICS = run_ml_eda("genomics")

# COMMAND ----------

# MAGIC %md
# MAGIC ## EDA -- ML DATASETS OF LOGISTICS
# MAGIC
# MAGIC **Purpose:** Profile every fitted or frozen logistics dataset. Counts, rates
# MAGIC and column names only.

# COMMAND ----------

# DBTITLE 1,Logistics datasets
LOGISTICS = run_ml_eda("logistics")

# COMMAND ----------

# MAGIC %md
# MAGIC ## EDA -- ML DATASETS OF LITERATURE
# MAGIC
# MAGIC **Purpose:** Profile every fitted or frozen literature dataset. Counts, rates
# MAGIC and column names only; no title, abstract or author is written.

# COMMAND ----------

# DBTITLE 1,Literature datasets
LITERATURE = run_ml_eda("literature")
