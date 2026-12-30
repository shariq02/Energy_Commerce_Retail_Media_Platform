# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # BRONZE TABLE MERGE
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** December 2026
# MAGIC
# MAGIC **Purpose:** build each merged Bronze table of `bronze_merges.yml` (not `at_load`)
# MAGIC from its part tables, one folder per value (`<table>/<value>/`), and check the
# MAGIC rows. Safe to run again; no folder is removed and a `kept` value is not touched.

# COMMAND ----------

# DBTITLE 1,Common library
# MAGIC %run ../_common

# COMMAND ----------

# DBTITLE 1,Configuration
RUN_TABLES = []  # empty = every merge (not built at load)
FINDINGS = "src/findings/consolidation_findings/bronze_merge.md"


def merge_ecosystem(merge: dict) -> str:
    """The ecosystem folder of a merge: the one of its merged table or a part."""
    known = bronze_tables()
    for name in [merge["table"], *merge["parts"].values()]:
        if name in known:
            return known[name]
    raise RuntimeError(f"FAIL  no folder for the merge {merge['table']}")


merges = [m for m in load_merges() if not m.get("at_load") and m["discriminator"]]
if RUN_TABLES:
    merges = [m for m in merges if m["table"] in RUN_TABLES]
if not merges:
    raise RuntimeError(f"FAIL  no merge selected: {RUN_TABLES}")
print(f"Merges selected: {[m['table'] for m in merges]}")

# COMMAND ----------

# DBTITLE 1,Build each value folder of the merged tables
build_results: list[dict] = []
for merge in merges:
    ecosystem = merge_ecosystem(merge)
    column = merge["discriminator"]
    kept = merge.get("kept", [])
    known = bronze_tables()
    result = {"merge": merge, "ecosystem": ecosystem, "error": None, "written": []}
    try:
        present = (
            set(sub_folders(bronze_folder(ecosystem, merge["table"])))
            if merge["table"] in known
            else set()
        )
        lacking = sorted(set(kept) - present)
        if lacking:
            raise RuntimeError(f"{column} lacks {lacking}")
        loaded_kept = sorted(v for v in kept if merge["parts"].get(v) in known)
        if loaded_kept:  # an upload that Silver would never read
            raise RuntimeError(
                f"{column} {loaded_kept}: a kept value has a part folder (an upload); "
                "a merge never rebuilds a kept value"
            )
        for value, part in merge["parts"].items():
            if value in kept or part not in known:
                continue  # a kept value stays; a part with no folder was merged before
            # a rebuild would put older rows over those of the loader
            if bronze_files(ecosystem, merge["table"], value):
                print(f"KEEP  {merge['table']}.{value}: written by the loader")
                continue
            df = read_bronze_folder(bronze_folder(known[part], part))
            columns = [c for c in df.columns if c != column]
            df = df.select(F.lit(value).alias(column), *columns)
            rows = df.count()
            write_bronze(df, ecosystem, merge["table"], value, rows)
            result["written"].append(value)
        print(f"OK    {merge['table']}: written {result['written'] or 'nothing'}")
    except Exception as exc:
        result["error"] = str(exc)
        print(f"FAIL  {merge['table']}: {exc}")
    build_results.append(result)

# COMMAND ----------

# DBTITLE 1,Check rows and columns of every part
check_rows: list[tuple] = []
for result in build_results:
    merge, ecosystem = result["merge"], result["ecosystem"]
    if result["error"]:
        failure = (merge["table"], "", "", None, None, "FAIL", result["error"])
        check_rows.append(failure)
        continue
    known = bronze_tables()
    for value, part_name in merge["parts"].items():
        if value in merge.get("kept", []) or part_name not in known:
            continue
        if bronze_files(ecosystem, merge["table"], value):
            continue
        part = read_bronze_folder(bronze_folder(known[part_name], part_name))
        merged = read_bronze_folder(bronze_folder(ecosystem, merge["table"], value))
        part_rows, merged_rows = part.count(), merged.count()
        lost = sorted(set(part.columns) - set(merged.columns))
        problems = []
        if merged_rows != part_rows:
            problems.append(f"rows {merged_rows} != {part_rows}")
        if lost:
            problems.append(f"columns missing {lost}")
        status = "FAIL" if problems else "PASS"
        row = (merge["table"], value, part_name, part_rows, merged_rows, status)
        note = "; ".join(problems)
        check_rows.append((*row, note))
        print(f"{status}  {merge['table']}.{value}: {part_rows} rows {note}")

# COMMAND ----------

# DBTITLE 1,Write the findings


def cell(value):
    return f"{value:,}" if isinstance(value, int) else value


header = ["merged table", "value", "part table", "part rows", "merged rows", "check"]
header += ["note"]
findings_dir = _os.path.join(repo_root(), _os.path.dirname(FINDINGS))
findings_name = _os.path.splitext(_os.path.basename(FINDINGS))[0]
for table in dict.fromkeys(row[0] for row in check_rows):
    lines = [
        f"**Run:** {_dt.datetime.now(_dt.UTC):%Y-%m-%d %H:%M} UTC",
        "",
        markdown_table(
            header, [[cell(v) for v in row] for row in check_rows if row[0] == table]
        ),
    ]
    merge_findings_file(
        findings_dir,
        findings_name,
        table,
        table,
        [("Check", "\n".join(lines))],
        title="Bronze table merge",
        intro=(
            "One section per merged table. A run replaces the sections of the "
            "tables it checked; the other sections stay."
        ),
        stamp=False,
        label="Findings written",
    )

# COMMAND ----------

# DBTITLE 1,Summary
failed = [row for row in check_rows if row[5] == "FAIL"]
print(f"Parts checked: {len(check_rows)}, failed: {len(failed)}")
if failed:
    raise RuntimeError("FAIL  at least one part did not merge; see the lines above")
