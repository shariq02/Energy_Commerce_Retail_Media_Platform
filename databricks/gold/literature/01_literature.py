# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # GOLD LITERATURE -- WORKS AND LINKS
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** December 2026
# MAGIC
# MAGIC **Purpose:** `literature_gold.literature_record`: every work and every link of a
# MAGIC work (author, topic, search theme, referenced work) in one table; `record_kind`
# MAGIC names the Silver table of a row. The last cells check that no Silver row and no
# MAGIC Silver table is left out.

# COMMAND ----------

# DBTITLE 1,Common library
# MAGIC %run ../../_common

# COMMAND ----------

# DBTITLE 1,Configuration
SOURCE = "openalex"
COMPONENT = "gold/literature/01_literature"
RID = gold_run_id()
GATE = {"source": SOURCE, "component": COMPONENT, "rid": RID}
COMMON = {**GATE, "schema": gold_schema_for(SOURCE)}
# Silver table -> the columns that make one row of it unique
MEMBERS = {
    "literature_work": ["work_id"],
    "literature_work_link": ["work_id", "link_type", "link_ordinal"],
}
# Gold table -> the Silver tables it is built from
GOLD_FEEDS = {"literature_record": tuple(MEMBERS)}
TABLES = {}

# COMMAND ----------

# DBTITLE 1,Read Silver
silver = {name: from_silver(read_silver(name)) for name in MEMBERS}

# COMMAND ----------

# DBTITLE 1,Transform -- literature_record (works and their links)
records, grain = typed_table({name: (silver[name], MEMBERS[name]) for name in MEMBERS})
TABLES["literature_record"] = (add_provenance(records, SOURCE, RID), grain)

# COMMAND ----------

# DBTITLE 1,Write -- every table
write_tables(TABLES, **COMMON)

# COMMAND ----------

# DBTITLE 1,Grain gate -- every written table
gate_tables(TABLES, **COMMON)

# COMMAND ----------

# DBTITLE 1,Inspect and export -- every table
inspect_tables(TABLES, findings="literature", **COMMON)

# COMMAND ----------

# DBTITLE 1,Validation -- tables have rows, every Silver row and table is used
validate_tables(TABLES, **COMMON)
check_row_counts({"literature_record": list(silver.values())}, **COMMON)
check_every_table_feeds(GOLD_FEEDS, LITERATURE_SILVER_SCHEMAS, **GATE)
