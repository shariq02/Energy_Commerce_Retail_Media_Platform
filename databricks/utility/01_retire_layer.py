# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # LAYER RETIREMENT -- DROP A LAYER AFTER ITS SUCCESSOR IS CHECKED
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** November 2026
# MAGIC
# MAGIC **Purpose:** One notebook retires old layers from the catalog. The
# MAGIC `RETIREMENTS` list in the configuration names, for each layer, the schemas to
# MAGIC drop and the schemas that must hold its data first (the successor). A layer is
# MAGIC dropped only when every successor schema exists, holds tables, and none of them
# MAGIC is empty. A schema that does not exist is skipped, so the list may name layers
# MAGIC that are not built yet.
# MAGIC
# MAGIC The `MODE` switch picks the list: `export_bronze` (copy every table of the schemas
# MAGIC `bronze` and `genomics_bronze` to the Bronze Volume as zstd Parquet folders,
# MAGIC compare rows and columns with the table, and drop a table only when its folder
# MAGIC matches; a merged table gets one folder per value; the earlier `current` ClinVar
# MAGIC rows get their release tag), `fresh` (drop the tables of the Silver schemas,
# MAGIC keep the schemas, before a rebuild from Bronze; the Bronze Volume must hold
# MAGIC tables) or `fresh_gold` (the same for the Gold schemas before a rebuild from
# MAGIC Silver). `stale_tables` drops, in the Gold and analytics schemas, only the tables
# MAGIC that carry a provenance column and were last written before `CUTOFF` (found from
# MAGIC the latest write when `CUTOFF` is `None`).
# MAGIC
# MAGIC The default is a dry run: the notebook lists what it would export and drop and
# MAGIC writes the findings file. The four switches (export and the three drops) stay off
# MAGIC until you have read the plan. The Bronze Volumes are never dropped in
# MAGIC `export_bronze` mode. Safe to re-run. The staged source files stay on the
# MAGIC external disk.

# COMMAND ----------

# DBTITLE 1,Imports
import os
from datetime import UTC, datetime, timedelta

from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Configuration
CATALOG = "energy_commerce_retail_media"
FINDINGS_SUBDIR = "src/inventory"

# "export_bronze": copy the Bronze tables to the Bronze Volume, drop the tables whose
# folder matches (the schema `genomics_bronze` goes with DROP_SCHEMAS).
# "fresh": drop the tables of the Silver schemas (the schemas stay) before a
# rebuild from Bronze; the Bronze Volume must hold tables first.
# "fresh_gold": drop the tables of the Gold schemas before a rebuild from Silver.
# "stale_tables": drop the Gold and analytics tables written before CUTOFF.
MODE = "export_bronze"  # "fresh", "fresh_gold", "stale_tables"
EXPORT_BRONZE = False  # True: write the folders (the compare runs in both cases)

# export_bronze: a table of `bronze` is commerce when its name starts with one of
# these, else energy; a table of `genomics_bronze` is genomics.
COMMERCE_TABLE_PREFIXES = ("rees46_", "ga4_", "eurostat_")
# A table that gets one folder per value of a column, without a merge entry.
EXPORT_PART_COLUMNS = {"clinvar_variant_summary": "snapshot"}
# Earlier `current` ClinVar rows get the release tag of 2026-10-26, as the old genomics
# loader did once; skipped when a row with the tag exists already.
EXPORT_RETAGS = {"clinvar_variant_summary": ("snapshot", "current", "2026-10-26")}

# stale_tables: a table is old when it has a provenance column and its last write is
# before the cutoff; other tables stay. None finds the cutoff itself: the newest write
# of any table with a provenance column, minus RUN_WINDOW_HOURS (one build writes all
# its tables inside that window). A text such as "2026-11-19T21:00:00Z" sets it by hand.
CUTOFF = None
RUN_WINDOW_HOURS = 24
PROVENANCE_COLUMNS = ("_gold_loaded_at", "_analytics_loaded_at")
# Table history operations that write data (OPTIMIZE, COMPUTE STATS are not writes).
WRITE_OPERATIONS = "^(CREATE|REPLACE|WRITE|MERGE|COPY INTO|UPDATE|DELETE)"

# name -> schemas to drop, and the schemas that must hold the data before the drop
RETIREMENTS_BY_MODE = {
    # The tables of `bronze` go to the Bronze Volume (the schema stays: it holds the
    # Volumes); the schema `genomics_bronze` goes after its tables. The export cell
    # sets the pass of each layer; no Silver successor is needed (Silver reads the
    # folders).
    "export_bronze": {
        "bronze (energy and commerce)": {
            "drop": ["bronze"],
            "successor": [],
            "keep_schema": True,
        },
        "genomics bronze": {"drop": ["genomics_bronze"], "successor": []},
    },
    # `successor` holds the schemas the rebuild reads; `keep_schema` drops the tables
    # only. The Bronze Volume is checked in its own cell.
    "fresh": {
        "silver (fresh rebuild)": {
            "drop": [
                "energy_silver",
                "energy_silver_reference",
                "commerce_silver",
                "genomics_silver",
                "genomics_silver_reference",
                "literature_silver",
                "logistics_silver",
            ],
            "successor": [],
            "keep_schema": True,
        },
    },
    "fresh_gold": {
        "gold (fresh rebuild)": {
            "drop": [
                "energy_gold",
                "commerce_gold",
                "genomics_gold",
                "literature_gold",
                "logistics_gold",
                "shared_conformed",
            ],
            "successor": [
                "energy_silver",
                "energy_silver_reference",
                "commerce_silver",
                "genomics_silver",
                "genomics_silver_reference",
                "literature_silver",
                "logistics_silver",
            ],
            "keep_schema": True,
        },
    },
    # tables only; the cell "Pick the old tables" keeps what is written after CUTOFF
    "stale_tables": {
        "gold and analytics (old tables)": {
            "drop": [
                "energy_gold",
                "commerce_gold",
                "genomics_gold",
                "literature_gold",
                "logistics_gold",
                "shared_conformed",
                "energy_analytics",
                "commerce_analytics",
                "genomics_analytics",
                "literature_analytics",
                "logistics_analytics",
            ],
            "successor": [
                "energy_silver",
                "energy_silver_reference",
                "commerce_silver",
                "genomics_silver",
                "genomics_silver_reference",
                "literature_silver",
                "logistics_silver",
            ],
            "keep_schema": True,
        },
    },
}
RETIREMENTS = RETIREMENTS_BY_MODE[MODE]

# successor tables that may be empty without blocking the drop, as "schema.table"
ALLOW_EMPTY = set()

# Destructive steps stay off until the plan has been read.
DROP_TABLES = False  # True
DROP_VOLUMES = False  # True
DROP_SCHEMAS = False  # True

print(f"Catalog : {CATALOG}")
print(f"Mode : {MODE}")
print(f"Export Bronze folders : {EXPORT_BRONZE}")
print(f"Drop tables and views : {DROP_TABLES}")
print(f"Drop Volumes : {DROP_VOLUMES}")
print(f"Drop schemas : {DROP_SCHEMAS}")

# COMMAND ----------

# DBTITLE 1,Common library
# MAGIC %run ../_common

# COMMAND ----------

# DBTITLE 1,Find the findings directory
FINDINGS_DIR = os.path.join(find_repo_root(), FINDINGS_SUBDIR)
os.makedirs(FINDINGS_DIR, exist_ok=True)
print(f"Findings directory: {FINDINGS_DIR}")


# COMMAND ----------

# DBTITLE 1,Find the schemas of the catalog
existing_schemas = {
    r["databaseName"] for r in spark.sql(f"SHOW SCHEMAS IN {CATALOG}").collect()
}
print(f"Schemas in the catalog: {len(existing_schemas)}")

# COMMAND ----------

# DBTITLE 1,List what each layer holds (tables, views, Volumes)
inventory = {}  # schema -> {"tables": [...], "views": [...], "volumes": [...]}
for name, spec in RETIREMENTS.items():
    for schema in spec["drop"]:
        if schema not in existing_schemas:
            print(f"SKIP  {name}: schema {schema} does not exist")
            continue
        kinds = {
            r["table_name"]: r["table_type"]
            for r in spark.sql(
                f"SELECT table_name, table_type FROM {CATALOG}.information_schema.tables "
                f"WHERE table_schema = '{schema}'"
            ).collect()
        }
        inventory[schema] = {
            "tables": sorted(t for t, k in kinds.items() if k != "VIEW"),
            "views": sorted(t for t, k in kinds.items() if k == "VIEW"),
            "volumes": sorted(
                r["volume_name"]
                for r in spark.sql(f"SHOW VOLUMES IN {CATALOG}.{schema}").collect()
            ),
        }
        held = inventory[schema]
        print(
            f"{name}: {schema} holds {len(held['tables'])} tables, "
            f"{len(held['views'])} views, {len(held['volumes'])} Volumes"
        )

# COMMAND ----------

# DBTITLE 1,Pick the old tables (MODE stale_tables)
stale_rows = []  # (schema, table, last write, provenance column, decision)
cutoff_text = CUTOFF
if MODE == "stale_tables":
    last_write = {}  # (schema, table) -> last write of a table with a provenance column
    for schema, held in inventory.items():
        with_column = {
            r["table_name"]
            for r in spark.sql(
                f"SELECT DISTINCT table_name FROM {CATALOG}.information_schema.columns "
                f"WHERE table_schema = '{schema}' "
                f"AND column_name IN {PROVENANCE_COLUMNS}"
            ).collect()
        }
        for table in held["tables"]:
            if table in with_column:
                last_write[schema, table] = (
                    spark.sql(f"DESCRIBE HISTORY {CATALOG}.{schema}.{table}")
                    .where(F.col("operation").rlike(WRITE_OPERATIONS))
                    .agg(F.max("timestamp"))
                    .first()[0]
                )
    written = [at for at in last_write.values() if at is not None]
    if CUTOFF:
        cutoff = spark.sql(f"SELECT CAST('{CUTOFF}' AS TIMESTAMP)").first()[0]
    elif written:
        cutoff = max(written) - timedelta(hours=RUN_WINDOW_HOURS)
    else:
        raise ValueError("No table with a provenance column was written; no cutoff")
    cutoff_text = f"{cutoff:%Y-%m-%d %H:%M}" + (" (found)" if not CUTOFF else "")
    print(f"Cutoff: {cutoff_text}")
    for schema, held in inventory.items():
        old = []
        for table in held["tables"]:
            if (schema, table) not in last_write:
                stale_rows.append((schema, table, None, "no", "keep (no column)"))
                continue
            at = last_write[schema, table]
            if at is None:  # no write in the history: the age is unknown
                decision = "keep (no write in the history)"
            elif at < cutoff:
                old.append(table)
                decision = "old"
            else:
                decision = "keep (written after the cutoff)"
            shown = f"{at:%Y-%m-%d %H:%M}" if at else None
            stale_rows.append((schema, table, shown, "yes", decision))
            print(f"{decision.upper()}  {schema}.{table}  last write {shown}")
        if held["tables"] and len(old) == len(held["tables"]):
            raise ValueError(f"{schema}: cutoff {cutoff_text} would drop every table")
        inventory[schema] = {"tables": old, "views": [], "volumes": []}

# COMMAND ----------

# DBTITLE 1,Check the successor schemas of each layer
checks = []  # (layer, successor schema, tables, empty tables, passes)
layer_passes = {}
for name, spec in RETIREMENTS.items():
    if not any(schema in inventory for schema in spec["drop"]):
        continue
    ok = True
    for schema in spec["successor"]:
        if schema not in existing_schemas:
            checks.append((name, schema, 0, "schema missing", False))
            ok = False
            continue
        tables = sorted(
            r["tableName"]
            for r in spark.sql(f"SHOW TABLES IN {CATALOG}.{schema}").collect()
        )
        empty = [
            t
            for t in tables
            if f"{schema}.{t}" not in ALLOW_EMPTY
            and spark.table(f"{CATALOG}.{schema}.{t}").isEmpty()
        ]
        passes = bool(tables) and not empty
        ok = ok and passes
        detail = ", ".join(empty) if empty else ("no tables" if not tables else "")
        checks.append((name, schema, len(tables), detail, passes))
    layer_passes[name] = ok
    print(f"{'PASS' if ok else 'BLOCKED'}  {name}")
for name, schema, n, detail, passes in checks:
    print(f"  {schema}: {n} tables  {'ok' if passes else 'NOT ok: ' + detail}")

# COMMAND ----------

# DBTITLE 1,Check the Bronze Volume (MODE fresh)
if MODE == "fresh" and not bronze_tables():
    raise RuntimeError(
        f"FAIL  no table folder in {bronze_root()}; run the export first"
    )

# COMMAND ----------

# DBTITLE 1,Export the Bronze tables to the Bronze Volume (MODE export_bronze)
export_rows = []  # (schema, table, ecosystem, table rows, folder rows, decision)


def export_ecosystem(schema: str, table: str) -> str:
    if schema == "genomics_bronze":
        return "genomics"
    return "commerce" if table.startswith(COMMERCE_TABLE_PREFIXES) else "energy"


def retag(df, table: str):
    """Give the earlier `current` rows their release tag, once."""
    column, old, new = EXPORT_RETAGS[table]
    if df.filter(F.col(column) == new).limit(1).count():
        return df
    return df.withColumn(
        column, F.when(F.col(column) == old, F.lit(new)).otherwise(F.col(column))
    )


def export_folders(df, ecosystem: str, table: str, column: str | None) -> None:
    """Write the frame as one folder, or one folder per value of `column`."""
    if not column:
        write_bronze(df, ecosystem, table, None, df.count())
        return
    values = sorted(r[0] for r in df.select(column).distinct().collect() if r[0])
    for value in values:
        part = df.filter(F.col(column) == value)
        write_bronze(part, ecosystem, table, str(value), part.count())


def folder_rows(ecosystem: str, table: str, wanted: set) -> tuple[int | None, bool]:
    """Rows of the table folder and whether its columns equal `wanted`."""
    if table not in bronze_tables():
        return None, False
    back = read_bronze_folder(bronze_folder(ecosystem, table))
    names = {(f.name, f.dataType.simpleString()) for f in back.schema.fields}
    return back.count(), names == wanted


if MODE == "export_bronze":
    dbutils.fs.ls(bronze_root())  # fails when the Bronze Volume is not created
    merged_columns = {
        m["table"]: m["discriminator"] for m in load_merges() if m["discriminator"]
    }
    for name, spec in RETIREMENTS.items():
        layer_passes[name] = True
        for schema in spec["drop"]:
            if schema not in inventory:
                continue
            inventory[schema]["volumes"] = []  # the Bronze Volumes stay
            for table in inventory[schema]["tables"]:
                ecosystem = export_ecosystem(schema, table)
                df = spark.table(f"{CATALOG}.{schema}.{table}")
                wanted = {(f.name, f.dataType.simpleString()) for f in df.schema.fields}
                table_rows = df.count()
                column = merged_columns.get(table) or EXPORT_PART_COLUMNS.get(table)
                rows, same = folder_rows(ecosystem, table, wanted)
                if rows != table_rows or not same:
                    if bronze_files(ecosystem, table):
                        # the loader added rows: never write the old table over
                        decision = "kept, written by the loader"
                    elif EXPORT_BRONZE:
                        if table in EXPORT_RETAGS:
                            df = retag(df, table)
                        export_folders(df, ecosystem, table, column)
                        rows, same = folder_rows(ecosystem, table, wanted)
                        decision = "exported"
                    else:
                        decision = "would export"
                else:
                    decision = "already exported"
                if rows != table_rows or not same:
                    layer_passes[name] = False
                    decision = f"{decision} (not matching: {rows} of {table_rows} rows)"
                export_rows.append(
                    (schema, table, ecosystem, table_rows, rows, decision)
                )
                print(f"{decision.upper()}  {schema}.{table} -> {ecosystem}")
    for name in RETIREMENTS:
        print(f"{'PASS' if layer_passes[name] else 'BLOCKED'}  {name}")

# COMMAND ----------

# DBTITLE 1,Write the findings file
generated_at = datetime.now(UTC)
plan_rows = [
    (
        name,
        schema,
        len(inventory[schema]["tables"]),
        len(inventory[schema]["views"]),
        len(inventory[schema]["volumes"]),
        "drop" if layer_passes.get(name) else "keep (successor not ready)",
    )
    for name, spec in RETIREMENTS.items()
    for schema in spec["drop"]
    if schema in inventory
]
findings_text = "\n".join(
    [
        "# Layer retirement plan",
        "",
        f"_Generated: {generated_at.strftime('%Y-%m-%dT%H:%MZ')}_",
        "",
        (
            f"Switches: tables and views {DROP_TABLES}, Volumes {DROP_VOLUMES}, "
            f"schemas {DROP_SCHEMAS}"
        ),
        "",
        "## Schemas to drop",
        "",
        markdown_table(
            ["layer", "schema", "tables", "views", "volumes", "decision"], plan_rows
        ),
        "",
        "## Successor check",
        "",
        markdown_table(
            ["layer", "successor schema", "tables", "problem", "passes"], checks
        ),
        "",
    ]
)
findings_path = os.path.join(
    FINDINGS_DIR, f"retirement_{generated_at.strftime('%Y%m%d')}.md"
)
with open(findings_path, "w", encoding="utf-8") as fh:
    fh.write(findings_text)
print(f"Written: {findings_path}")
keep_newest_files(FINDINGS_DIR, "retirement_", keep=3)

# COMMAND ----------

# DBTITLE 1,Add the table list to the findings file (MODE stale_tables)
if MODE == "stale_tables":
    columns = ["schema", "table", "last write", "provenance column", "decision"]
    with open(findings_path, "a", encoding="utf-8") as fh:
        fh.write(
            f"\n## Tables by last write (cutoff {cutoff_text})\n\n"
            + markdown_table(columns, stale_rows)
            + "\n"
        )

# COMMAND ----------

# DBTITLE 1,Add the export list to the findings file (MODE export_bronze)
if MODE == "export_bronze":
    columns = ["schema", "table", "ecosystem", "table rows", "folder rows", "decision"]
    with open(findings_path, "a", encoding="utf-8") as fh:
        fh.write(
            "\n## Bronze tables and their folders\n\n"
            + markdown_table(columns, export_rows)
            + "\n"
        )

# COMMAND ----------

# DBTITLE 1,Drop the tables and views of the layers that pass
for name, spec in RETIREMENTS.items():
    if not layer_passes.get(name):
        continue
    for schema in spec["drop"]:
        if schema not in inventory:
            continue
        for kind, sql_kind in (("views", "VIEW"), ("tables", "TABLE")):
            for obj in inventory[schema][kind]:
                if DROP_TABLES:
                    spark.sql(f"DROP {sql_kind} IF EXISTS {CATALOG}.{schema}.{obj}")
                    print(f"DROP  {sql_kind.lower()} {schema}.{obj}")
                else:
                    print(f"WOULD DROP  {sql_kind.lower()} {schema}.{obj}")

# COMMAND ----------

# DBTITLE 1,Drop the Volumes of the layers that pass
for name, spec in RETIREMENTS.items():
    if not layer_passes.get(name):
        continue
    for schema in spec["drop"]:
        if schema not in inventory:
            continue
        for volume in inventory[schema]["volumes"]:
            if DROP_VOLUMES:
                spark.sql(f"DROP VOLUME IF EXISTS {CATALOG}.{schema}.{volume}")
                print(f"DROP  volume {schema}.{volume}")
            else:
                print(f"WOULD DROP  volume {schema}.{volume}")

# COMMAND ----------

# DBTITLE 1,Drop the schemas of the layers that pass
for name, spec in RETIREMENTS.items():
    if not layer_passes.get(name):
        continue
    for schema in spec["drop"]:
        if schema not in inventory:
            continue
        if spec.get("keep_schema"):
            print(f"KEEP  schema {schema} (tables only)")
            continue
        if not DROP_SCHEMAS:
            print(f"WOULD DROP  schema {schema}")
            continue
        try:
            spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{schema}")
            print(f"DROP  schema {schema}")
        except Exception as exc:
            print(f"KEEP  schema {schema}: {str(exc)[:200]}")

# COMMAND ----------

# DBTITLE 1,Result
schemas_now = {
    r["databaseName"] for r in spark.sql(f"SHOW SCHEMAS IN {CATALOG}").collect()
}
for schema in inventory:
    if schema not in schemas_now:
        print(f"{schema}: dropped")
        continue
    left = len(spark.sql(f"SHOW TABLES IN {CATALOG}.{schema}").collect())
    volumes_left = len(spark.sql(f"SHOW VOLUMES IN {CATALOG}.{schema}").collect())
    print(f"{schema}: {left} tables and {volumes_left} Volumes left")

# COMMAND ----------

# MAGIC %md
# MAGIC After a real drop, run `databricks/utility/02_catalog_inventory.py` for the new
# MAGIC object and Volume counts, and `databricks/schema_registry/01_snapshot_schema.py`
# MAGIC for the schema snapshot.
