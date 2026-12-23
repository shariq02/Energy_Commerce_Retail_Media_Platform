# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # TOOL SERVER PRINCIPALS -- GRANTS
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** October 2026
# MAGIC
# MAGIC **Purpose:** give the service principal of each tool server
# MAGIC (`ecrmap_tools_energy`, `_commerce`, `_genomics`, `_ml`, `_dq`) `SELECT` on its
# MAGIC own schemas and single tables and nothing else.
# MAGIC
# MAGIC The principals and their token and warehouse permissions are set by hand. The
# MAGIC notebook finds each Application ID by name. It reads the grants from the scope
# MAGIC lists in `ai/mcp_servers/servers.yml`.
# MAGIC
# MAGIC Writes are off in the configuration cell (`APPLY`). Run with `APPLY = False` to
# MAGIC read the plan, then with `True`. A repeated `GRANT` changes nothing.

# COMMAND ----------

# DBTITLE 1,Configuration
from pathlib import Path

import yaml

SCOPE_FILE = "ai/mcp_servers/servers.yml"
repo_root = next(
    (p for p in (Path.cwd(), *Path.cwd().parents) if (p / SCOPE_FILE).exists()), None
)
if repo_root is None:
    raise FileNotFoundError(f"{SCOPE_FILE} is not above {Path.cwd()}")
scope_data = yaml.safe_load((repo_root / SCOPE_FILE).read_text(encoding="utf-8"))
CATALOG = scope_data["catalog"]
# A server without schemas reads no Databricks and has no principal.
GRANTS = {
    server.removesuffix("_tools"): {
        "schemas": item["schemas"],
        "tables": item["extra_tables"],
    }
    for server, item in scope_data["servers"].items()
    if item["schemas"]
}
APPLY = False  # True

print(f"Catalog: {CATALOG}")
print(f"Principals: {list(GRANTS)}")
print(f"Apply: {APPLY}")

# COMMAND ----------

# DBTITLE 1,Find the Application IDs by name
from databricks.sdk import WorkspaceClient

client = WorkspaceClient()
application_ids = {}
for name in GRANTS:
    display_name = f"ecrmap_tools_{name}"
    found = list(
        client.service_principals.list(filter=f'displayName eq "{display_name}"')
    )
    if len(found) != 1:
        raise ValueError(
            f"{display_name}: found {len(found)} service principals, expected 1"
        )
    application_ids[name] = found[0].application_id
    print(f"OK  {display_name}: {application_ids[name]}")
print(f"OK  {len(application_ids)} of {len(GRANTS)} Application IDs found")

# COMMAND ----------

# DBTITLE 1,The statements
statements = {}
for name, app_id in application_ids.items():
    wanted = [f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `{app_id}`"]
    for schema in GRANTS[name]["schemas"]:
        wanted.append(f"GRANT USE SCHEMA ON SCHEMA {CATALOG}.{schema} TO `{app_id}`")
        wanted.append(f"GRANT SELECT ON SCHEMA {CATALOG}.{schema} TO `{app_id}`")
    for table in GRANTS[name]["tables"]:
        schema = table.split(".")[0]
        wanted.append(f"GRANT USE SCHEMA ON SCHEMA {CATALOG}.{schema} TO `{app_id}`")
        wanted.append(f"GRANT SELECT ON TABLE {CATALOG}.{table} TO `{app_id}`")
    statements[name] = wanted
    print(f"{name}: {len(wanted)} statement(s)")
    for text in wanted:
        print("   ", text)

# COMMAND ----------

# DBTITLE 1,Run the statements
for name, wanted in statements.items():
    for text in wanted:
        if not APPLY:
            print(f"SKIP  {text}: APPLY is False")
            continue
        spark.sql(text)
        print(f"OK  {text}")

# COMMAND ----------

# DBTITLE 1,What each principal may read now
for name, app_id in application_ids.items():
    for schema in GRANTS[name]["schemas"]:
        print(f"== {name}: {CATALOG}.{schema}")
        display(spark.sql(f"SHOW GRANTS `{app_id}` ON SCHEMA {CATALOG}.{schema}"))
    for table in GRANTS[name]["tables"]:
        print(f"== {name}: {CATALOG}.{table}")
        display(spark.sql(f"SHOW GRANTS `{app_id}` ON TABLE {CATALOG}.{table}"))

# COMMAND ----------

# DBTITLE 1,Summary
print("=" * 70)
print("TOOL SERVER PRINCIPALS SUMMARY")
print("=" * 70)
print(f"Principals with an Application ID : {sorted(application_ids)}")
print(f"Statements applied                : {APPLY}")
print("Not set here: the permission to use tokens and the SQL warehouse (workspace UI)")
print("=" * 70)
