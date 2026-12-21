# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # CREATE THE BRONZE VOLUMES
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** December 2026
# MAGIC
# MAGIC **Purpose:** create the two Bronze Volumes: the landing Volume that holds the
# MAGIC staged files of one source at a time (`<source>/` folder), and the Bronze Volume
# MAGIC `datasets` that holds the Bronze data as Parquet folders
# MAGIC (`<ecosystem>/<table>/<part>/`). Structure only, no Bronze table. Safe to run
# MAGIC again: `IF NOT EXISTS`, never drops.

# COMMAND ----------

# DBTITLE 1,Common library
# MAGIC %run ../_common

# COMMAND ----------

# DBTITLE 1,Create the Volumes
for volume in (LANDING_VOLUME, BRONZE_VOLUME):
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{LANDING_SCHEMA}.{volume}")
    print(f"OK  volume ready: {CATALOG}.{LANDING_SCHEMA}.{volume}")

# COMMAND ----------

# DBTITLE 1,Verify the Volumes
found_volumes = {
    row.volume_name
    for row in spark.sql(f"SHOW VOLUMES IN {CATALOG}.{LANDING_SCHEMA}").collect()
}
for volume in (LANDING_VOLUME, BRONZE_VOLUME):
    if volume not in found_volumes:
        raise RuntimeError(f"FAIL  missing volume after creation: {volume}")
dbutils.fs.ls(landing_root())
dbutils.fs.ls(bronze_root())
print(f"OK  volumes present and accessible: {landing_root()}, {bronze_root()}")
