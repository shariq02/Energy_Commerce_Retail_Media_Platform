# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # COMMON LIBRARY
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** December 2026
# MAGIC
# MAGIC **Purpose:** the one shared library of the Bronze, Silver, Gold, analytics, EDA
# MAGIC and knowledge notebooks, pulled in with `%run` (`../_common`, one `../` per folder
# MAGIC level). Its cell groups, in order: core (repo root, run id, load columns, table
# MAGIC text, findings merge), Silver, energy and commerce Silver, genomics Silver,
# MAGIC Gold and analytics, EDA, Bronze. The ML and model libraries load it first.
# MAGIC Definitions only -- no side effects at import; the caller owns `spark` /
# MAGIC `dbutils`.

# COMMAND ----------

# DBTITLE 1,Imports
import concurrent.futures as _futures
import contextlib as _contextlib
import datetime as _dt
import os
import os as _os
import re
import re as _re
from functools import reduce as _reduce
from urllib.parse import unquote

import yaml
import yaml as _yaml
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# DBTITLE 1,Core -- Repo root


def find_repo_root() -> str:
    """Locate the repo root from the working dir or the notebook path."""
    p = _os.path.abspath(_os.getcwd())
    for _ in range(12):
        if _os.path.isdir(_os.path.join(p, "src", "schemas")) and _os.path.isdir(
            _os.path.join(p, "databricks")
        ):
            return p
        if _os.path.dirname(p) == p:
            break
        p = _os.path.dirname(p)
    try:
        wp = (
            dbutils.notebook.entry_point.getDbutils()
            .notebook()
            .getContext()
            .notebookPath()
            .get()
        )
    except Exception as exc:
        raise RuntimeError(
            "repo root not found -- run from inside the repo's Databricks Git folder"
        ) from exc
    i = wp.rfind("/databricks/")
    if i > 0:
        for cand in (wp[:i], "/Workspace" + wp[:i]):
            if _os.path.isdir(_os.path.join(cand, "src", "schemas")):
                return cand
    raise RuntimeError(
        "repo root not found -- run from inside the repo's Databricks Git folder"
    )


# COMMAND ----------

# DBTITLE 1,Core -- Run identity and load columns of a stage


def stage_run_id(stage: str) -> str:
    """`<stage>-<UTC time stamp>`; the prefix tells which stage made a run."""
    return _dt.datetime.now(_dt.UTC).strftime(f"{stage}-%Y%m%dT%H%M%SZ")


def add_stage_load_columns(df, stage: str, rid: str):
    """The two load columns of a stage: `_<stage>_loaded_at` and `_<stage>_run_id`."""
    from pyspark.sql import functions as F

    return df.withColumn(f"_{stage}_loaded_at", F.current_timestamp()).withColumn(
        f"_{stage}_run_id", F.lit(rid)
    )


# COMMAND ----------

# DBTITLE 1,Core -- Markdown table


def table_text(headers, rows, width: int | None = None) -> str:
    """A markdown table. A cell is text with `|` as `/` and one line; None is empty;
    `width` cuts a cell to that many characters."""

    def cell(value) -> str:
        text = "" if value is None else " ".join(str(value).replace("|", "/").split())
        return text if width is None else text[:width]

    lines = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    lines += ["| " + " | ".join(cell(v) for v in row) + " |" for row in rows]
    return "\n".join(lines)


def markdown_table(headers, rows) -> str:
    return table_text(headers, rows)


# COMMAND ----------

# DBTITLE 1,Core -- Findings file: one marker section per notebook
STALE_AFTER_HOURS = 24
_GEN_PAT = _re.compile(r"_Generated: (\d{4}-\d\d-\d\dT\d\d:\d\dZ)_")


def mark_stale(block: str, now) -> str:
    """Label a preserved block STALE when it is unstamped or older than
    STALE_AFTER_HOURS; a re-run of its notebook replaces it with a fresh one."""
    if "> STALE" in block:
        return block
    m = _GEN_PAT.search(block)
    if m:
        gen = _dt.datetime.strptime(m.group(1), "%Y-%m-%dT%H:%MZ").replace(
            tzinfo=_dt.UTC
        )
        if now - gen <= _dt.timedelta(hours=STALE_AFTER_HOURS):
            return block
    head, _, rest = block.partition("\n## ")
    title, _, tail = rest.partition("\n")
    return f"{head}\n## {title}\n\n> STALE: not rewritten in the last {STALE_AFTER_HOURS}h\n{tail}"


def merge_findings_file(
    directory: str,
    source: str,
    notebook_key: str,
    section_title: str,
    blocks: list,
    *,
    title: str,
    intro: str,
    stamp: bool = True,
    label: str = "findings export",
) -> None:
    """Write `<directory>/<source>.md`. A notebook owns one marker-delimited
    `## ` section; a re-run replaces its own, the others stay, in key order.
    With `stamp`, a section carries its time and the older ones are marked STALE."""
    _os.makedirs(directory, exist_ok=True)
    md = _os.path.join(directory, source + ".md")
    now = _dt.datetime.now(tz=_dt.UTC)
    lines = [f"<!-- BEGIN {source}:{notebook_key} -->", f"## {section_title}", ""]
    if stamp:
        lines += [f"_Generated: {now.strftime('%Y-%m-%dT%H:%MZ')}_", ""]
    for heading, body in blocks:
        if body is None or str(body).strip() == "":
            continue
        lines += [f"### {heading}", "", str(body).rstrip(), ""]
    lines.append(f"<!-- END {source}:{notebook_key} -->")
    block = "\n".join(lines)
    existing = ""
    if _os.path.exists(md):
        with open(md, encoding="utf-8") as fh:
            existing = fh.read()
    pat = _re.compile(
        r"<!-- BEGIN "
        + _re.escape(source)
        + r":([\w.\-]+) -->.*?<!-- END "
        + _re.escape(source)
        + r":\1 -->",
        _re.DOTALL,
    )
    kept = {
        mm.group(1): mark_stale(mm.group(0), now) if stamp else mm.group(0)
        for mm in pat.finditer(existing)
    }
    kept[notebook_key] = block
    body_out = "\n\n".join(kept[k] for k in sorted(kept))
    tmp = md + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(f"# {title}\n\n{intro}\n\n{body_out}\n")
    _os.replace(tmp, md)
    print(f"{label} -> {md}  ('{notebook_key}', {len(kept)} section(s))")


# COMMAND ----------

# DBTITLE 1,Core -- Keep the newest files of a series


def keep_newest_files(
    folder: str, prefix: str, keep: int = 3, protect: tuple = ()
) -> list[str]:
    """Delete the older `.md` files of one series, `<prefix>*.md` in `folder`: the
    `keep` newest by name (a version `v012` or a date `20261209` sorts by time) and
    every name in `protect` stay. The names are printed before the delete. Returns the
    deleted names."""
    if not _os.path.isdir(folder):
        return []
    names = sorted(
        n for n in _os.listdir(folder) if n.startswith(prefix) and n.endswith(".md")
    )
    old = [n for n in names[: max(len(names) - keep, 0)] if n not in protect]
    for name in old:
        print(f"REMOVE older file of the series {prefix}: {name}")
    for name in old:
        _os.remove(_os.path.join(folder, name))
    return old


# COMMAND ----------

# DBTITLE 1,Silver -- Configuration constants
CATALOG = "energy_commerce_retail_media"
BRONZE_SCHEMA = "bronze"
QUALITY_SCHEMA = "quality"

# Silver data lives in two schemas per ecosystem ({eco}_silver and
# {eco}_silver_reference); which one a given TABLE belongs to is resolved from the seeded
# field_class_registry's own target_schema column (src/schemas/_generate_
# field_classes.py), not re-derived here -- a source can own both a primary
# and a reference table (e.g. dwd), so ecosystem-per-source alone can't
# express this, only a per-table lookup can. quarantine and
# field_class_registry themselves are shared across every ecosystem, same as
# quality_audit_log / pipeline_watermarks.
_DEFAULT_ECOSYSTEM = "energy"

QUARANTINE_TABLE = f"{CATALOG}.{QUALITY_SCHEMA}.quarantine"
FIELD_CLASS_TABLE = f"{CATALOG}.{QUALITY_SCHEMA}.field_class_registry"
AUDIT_TABLE = f"{CATALOG}.{QUALITY_SCHEMA}.quality_audit_log"
WATERMARK_TABLE = f"{CATALOG}.{QUALITY_SCHEMA}.pipeline_watermarks"

STAGE = "silver"

# Value strings that mean "missing" in DWD measurement columns. Stripped to
# NULL before any cast. Kept here (not per-notebook) so the list is one place.
DWD_SENTINELS = ("-999", "-999.0", "-99.9", "")

# Germany bounding box (lat_min, lat_max, lon_min, lon_max) -- a generous
# envelope including the North/Baltic Sea stations and the Zugspitze.
DE_BBOX = (47.0, 55.2, 5.7, 15.1)

# Ordered Europe/Berlin + ISO timestamp formats. First format that parses a
# row wins.
GERMAN_TS_FORMATS = (
    "yyyy-MM-dd'T'HH:mm:ss",
    "yyyy-MM-dd HH:mm:ss",
    "yyyy-MM-dd HH:mm",
    "yyyy-MM-dd",
    "dd.MM.yyyy HH:mm:ss",
    "dd.MM.yyyy HH:mm",
    "dd.MM.yyyy-HH:mm",
    "dd.MM.yyyy",
    "yyyyMMddHHmm",
    "yyyyMMddHH",
    "yyyyMMdd",
)

# The 16 German Bundesland AGS codes (2 digits), keyed by the short name the
# DWD download uses for its station folders. This is the only geography spine
# resolution achievable now -- dim_geography carries no polygon geometry, so
# DWD lat/lon is retained unchanged and attribution is a curated city lookup.
BUNDESLAND_AGS = {
    "schleswig_holstein": "01",
    "hamburg": "02",
    "niedersachsen": "03",
    "bremen": "04",
    "nordrhein_westfalen": "05",
    "hessen": "06",
    "rheinland_pfalz": "07",
    "baden_wuerttemberg": "08",
    "bayern": "09",
    "saarland": "10",
    "berlin": "11",
    "brandenburg": "12",
    "mecklenburg_vorpommern": "13",
    "sachsen": "14",
    "sachsen_anhalt": "15",
    "thueringen": "16",
}

# COMMAND ----------

# DBTITLE 1,Silver -- Run identity + repo-root discovery


def run_id() -> str:
    """A single deterministic-per-execution run id, timestamp-based."""
    return stage_run_id(STAGE)


def now_utc() -> _dt.datetime:
    return _dt.datetime.now(_dt.UTC)


def repo_root() -> str:
    """Locate the repo root from the working dir or the notebook path."""
    return find_repo_root()


def load_yaml(relpath: str) -> dict:
    """Read a YAML file under the repo root."""
    with open(_os.path.join(repo_root(), relpath), encoding="utf-8") as fh:
        return _yaml.safe_load(fh)


def load_contract(source: str) -> dict:
    return load_yaml(f"src/schemas/contracts/{source}.yml")


def load_mapping(source: str) -> dict:
    return load_yaml(f"src/schemas/mappings/{source}.yml")


_ecosystem_by_source: dict[str, str] | None = None  # cached after first load


def ecosystem_for(source: str, *, strict: bool = False) -> str:
    """source_system -> ecosystem, from the governed source_ecosystem_map.yml
    (loaded once per session). An unmapped source gets the default ecosystem;
    `strict` raises instead."""
    global _ecosystem_by_source
    if _ecosystem_by_source is None:
        doc = load_yaml("src/schemas/reference/source_ecosystem_map.yml")
        _ecosystem_by_source = {
            m["source_system"]: m["ecosystem"] for m in doc["mappings"]
        }
    if strict and source not in _ecosystem_by_source:
        message = f"source {source!r} is not in source_ecosystem_map.yml"
        raise ValueError(message)
    return _ecosystem_by_source.get(source, _DEFAULT_ECOSYSTEM)


_target_schema_by_table: dict[str, str] | None = None  # cached after first load


def target_schema_for(silver_table: str, *, source: str | None = None) -> str:
    """silver_table (short name) -> its schema. Prefers the seeded
    field_class_registry's own target_schema column (authoritative once a table
    is classified -- a source can own both a primary and a reference table,
    e.g. dwd, which ecosystem-per-source alone can't express).

    A brand-new Silver table with no registry entry yet is NOT blocked: pass
    `source=` and it falls back to that source's ecosystem default schema
    (`{ecosystem}_silver`), prints a NEW TABLE notice, and lets the write
    proceed. Classification happens after inspecting the actual Silver output
    (see inspect_table below), never as a precondition for writing it."""
    global _target_schema_by_table
    if _target_schema_by_table is None:
        try:
            rows = (
                spark.table(FIELD_CLASS_TABLE)
                .select("table_name", "target_schema")
                .distinct()
                .collect()
            )
        except Exception as exc:
            raise RuntimeError(
                f"{FIELD_CLASS_TABLE} missing -- run databricks/silver/00_silver_setup"
            ) from exc
        _target_schema_by_table = {r["table_name"]: r["target_schema"] for r in rows}
    schema = _target_schema_by_table.get(silver_table)
    if schema is not None:
        return schema
    if source is None:
        raise RuntimeError(
            f"{silver_table} has no field_class_registry entry and no source= "
            "was given to derive a default -- pass source= to write_silver for a "
            "new table, or register it in the seed"
        )
    schema = f"{ecosystem_for(source)}_silver"
    print(
        f"NEW TABLE  {silver_table} has no field_class_registry entry -- "
        f"defaulting to {schema} (ecosystem default for source={source!r}); "
        "this write is NOT blocked, but read_silver() falls back only for "
        "semantic structures -- declare it in the field-class generator and "
        "re-run 00_silver_setup before any other notebook reads this table."
    )
    return schema


def contract_tables(contract: dict) -> dict:
    """name -> table entry, accepting the legacy single-table contract form."""
    if "tables" in contract:
        return {t["name"]: t for t in contract["tables"] if "columns" in t}
    if "columns" in contract:
        name = contract.get("bronze_table", contract["source"]).split(".")[-1]
        return {name: {"name": name, "columns": contract["columns"]}}
    return {}


# COMMAND ----------

# DBTITLE 1,Silver -- Bronze read + typed casts


BRONZE_MERGES_PATH = "src/schemas/mappings/bronze_merges.yml"
_bronze_parts: dict | None = None  # cached after first load


def bronze_parts() -> dict:
    """(schema, table name a part had) -> (merged table, discriminator, values,
    keep the discriminator), from bronze_merges.yml. An appended table reads
    only its `kept` rows."""
    global _bronze_parts
    if _bronze_parts is None:
        _bronze_parts = {}
        for merge in load_yaml(BRONZE_MERGES_PATH)["merges"]:
            column = merge["discriminator"]
            if not column:
                continue
            for value, part in merge["parts"].items():
                key = (merge["schema"], part)
                _bronze_parts[key] = (merge["table"], column, [value], False)
            if merge.get("append"):
                key = (merge["schema"], merge["table"])
                _bronze_parts[key] = (merge["table"], column, merge["kept"], True)
    return _bronze_parts


def read_bronze(table: str, schema: str | None = None) -> DataFrame:
    """A Bronze table by the name Silver knows, read from its Parquet folders in the
    Bronze volume. `schema` is the group name of `bronze_merges.yml` (`bronze` or
    `genomics_bronze`). A merged part is read from its value folder of the merged
    table; the discriminator column is dropped unless the merge keeps it."""
    schema = schema or BRONZE_SCHEMA
    merged = bronze_parts().get((schema, table))
    if merged is None:
        return read_bronze_folder(bronze_folder(bronze_ecosystem(table), table))
    name, column, values, keep = merged
    ecosystem = bronze_ecosystem(name)
    df = read_bronze_folder(*[bronze_folder(ecosystem, name, v) for v in values])
    return df if keep else df.drop(column)


def strip_sentinels(df: DataFrame, cols, sentinels=DWD_SENTINELS) -> DataFrame:
    """Replace sentinel strings with NULL in the named columns, before any cast."""
    for c in cols:
        df = df.withColumn(
            c,
            F.when(F.trim(F.col(c)).isin(list(sentinels)), F.lit(None)).otherwise(
                F.col(c)
            ),
        )
    return df


def german_decimal(colname: str):
    """Column expr: parse a German-comma decimal string to double.

    "1.234,56" -> 1234.56 ; "12,5" -> 12.5 ; "" / null -> NULL.
    Non-numeric leftovers become NULL (the caller quarantines those).
    """
    cleaned = F.regexp_replace(
        F.regexp_replace(F.trim(F.col(colname)), r"\.", ""), r",", "."
    )
    return F.when(cleaned.rlike(r"^-?\d+(\.\d+)?$"), cleaned.cast("double")).otherwise(
        F.lit(None).cast("double")
    )


# COMMAND ----------

# DBTITLE 1,Silver -- Timestamp / MESS_DATUM parsing (Europe/Berlin -> UTC)


def parse_ts(colname, formats=GERMAN_TS_FORMATS, src_tz: str = "Europe/Berlin"):
    """Column expr: parse a wall-clock string under the ordered formats, treat
    it as `src_tz`, return a UTC timestamp. The first format that parses wins.
    `colname` is a column name (str) or an already-built Column expression
    (e.g. `F.concat_ws(...)`). Tolerates a trailing `.0` from a column staged
    through pandas with no dtype=str -- any all-digit column with a blank
    somewhere in it (e.g. an open-ended Bis_Datum) gets float-inferred and
    re-serialized with the suffix; a clean value never legitimately ends in
    `.0`, so stripping it is a no-op everywhere else. Same tolerance
    parse_mess_datum already applies for MESS_DATUM."""
    src_col = F.col(colname) if isinstance(colname, str) else colname
    stripped = F.regexp_replace(F.trim(src_col), r"\.0$", "")
    # Drop fractional seconds (any digit count) after HH:mm:ss
    stripped = F.regexp_replace(stripped, r"(\d{2}:\d{2}:\d{2})\.\d+$", "$1")
    parsed = F.lit(None).cast("timestamp")
    for fmt in formats:
        parsed = F.coalesce(parsed, F.try_to_timestamp(stripped, F.lit(fmt)))
    if src_tz.upper() == "UTC":
        return parsed
    return F.to_utc_timestamp(parsed, src_tz)


def parse_mess_datum(colname: str, src_tz: str = "UTC"):
    """DWD hourly MESS_DATUM: `yyyyMMddHH`, tolerate a trailing `.0` from a
    double-inferred column. DWD's hourly-historical reference time is UTC."""
    base = F.regexp_replace(F.trim(F.col(colname)), r"\.0$", "")
    parsed = F.try_to_timestamp(base, F.lit("yyyyMMddHH"))
    return parsed if src_tz.upper() == "UTC" else F.to_utc_timestamp(parsed, src_tz)


def parse_mess_datum_10min(colname: str, src_tz: str = "UTC"):
    """DWD solar MESS_DATUM: `yyyyMMddHH:mm` (hourly sums over true-solar-time
    hours, so the UTC minute varies). Tolerates a trailing `.0`."""
    base = F.regexp_replace(F.trim(F.col(colname)), r"\.0$", "")
    base = F.regexp_replace(base, ":", "")
    parsed = F.try_to_timestamp(base, F.lit("yyyyMMddHHmm"))
    return parsed if src_tz.upper() == "UTC" else F.to_utc_timestamp(parsed, src_tz)


# COMMAND ----------

# DBTITLE 1,Silver -- Rejected values of lenient parsers (findings check)
# A lenient parser returns null for a text it cannot read. Each such read is
# registered; the check counts rows with a source text but no parsed value.
LENIENT_READS: list = []


def register_lenient(label: str, source, text, parsed, column: str | None = None):
    """Register a lenient read: `source` is the frame or a table name, `text` the
    source text, `parsed` the parsed value, `column` the source column if known."""
    LENIENT_READS.append((label, source, text, parsed, column))


def _example(value, count) -> str:
    return f"`{str(value)[:40].replace('|', '/')}` ({count})"


def _rejected_values(source, reads: dict, open_table, examples: int) -> tuple:
    """(findings lines, messages) of the registered reads of one source."""
    lines, messages = [], []
    try:
        frame = open_table(source) if isinstance(source, str) else source
        columns = frame.columns  # resolves the table now
    except Exception as exc:  # a table that cannot be read is a failed check
        reason = (str(exc).splitlines() or [""])[0][:80].replace("|", "/")
        messages.append(f"FAIL  rejected values  {source}: {reason}")
        return [f"| {label} | | {reason} | FAIL |" for label in reads], messages
    checks = {}
    for label, (text, parsed, column) in reads.items():
        if column is not None and column not in columns:
            messages.append(f"SKIP  rejected values  {label}: column not in {source}")
            lines.append(f"| {label} | | column not in `{source}` | SKIP |")
            continue
        present = F.trim(text.cast("string"))
        cond = present.isNotNull() & (present != "") & parsed.isNull()
        checks[label] = (present, cond)
    if not checks:
        return lines, messages
    counts = frame.agg(*[F.sum(c.cast("int")) for _, c in checks.values()]).first()
    for position, (label, (present, cond)) in enumerate(checks.items()):
        rejected = counts[position] or 0
        shown = ""
        if rejected:
            top = (
                frame.filter(cond)
                .groupBy(present.alias("value"))
                .count()
                .orderBy(F.desc("count"))
                .limit(examples)
                .collect()
            )
            shown = ", ".join(_example(r["value"], r["count"]) for r in top)
            messages.append(f"FAIL  rejected values  {label}: {rejected} rows  {shown}")
        status = "FAIL" if rejected else "PASS"
        lines.append(f"| {label} | {rejected} | {shown} | {status} |")
    return lines, messages


def rejected_values_blocks(reader=None, examples: int = 5, parallel: int = 4) -> list:
    """Findings block of every registered read: rejected rows and up to `examples`
    rejected texts; FAIL when a read rejects a row. `reader` opens a table name;
    `parallel` sources are checked at the same time, the order of the lines stays."""
    open_table = reader or read_bronze
    groups: dict = {}
    for label, source, text, parsed, column in LENIENT_READS:
        key = source if isinstance(source, str) else id(source)
        groups.setdefault(key, (source, {}))[1][label] = (text, parsed, column)
    lines = ["| read | rejected rows | examples | status |", "|---|---|---|---|"]
    with _futures.ThreadPoolExecutor(max_workers=parallel) as pool:
        results = pool.map(
            lambda group: _rejected_values(*group, open_table, examples),
            groups.values(),
        )
        for found, messages in results:
            lines += found
            for message in messages:
                print(message)
    if len(lines) == 2:
        lines.append("| (no lenient read) | | | PASS |")
    return [("rejected values", "\n".join(lines))]


def export_rejected_values(
    findings: str, component: str, reader=None, parallel: int = 4
) -> None:
    """Write the rejected-values check of a notebook to its findings file."""
    name = component.split("/")[-1]
    blocks = rejected_values_blocks(reader, parallel=parallel)
    write_silver_findings(
        findings, f"{name}__rejected_values", f"{name} -- rejected values", blocks
    )


# COMMAND ----------

# DBTITLE 1,Silver -- Deterministic keys + within-group ordinal


def strip_float_suffix(col):
    """Trim and drop a trailing `.0` (a numeric id or code staged as double)."""
    c = F.col(col) if isinstance(col, str) else col
    return F.regexp_replace(F.trim(c), r"\.0$", "")


def sha_key(*cols):
    """Column expr: a deterministic, reproducible key from the given columns
    (each a column name or a Column). Every layer uses this one mechanism --
    never monotonically_increasing_id()."""
    parts = [
        F.coalesce(
            (c if isinstance(c, Column) else F.col(c)).cast("string"), F.lit("∅")
        )
        for c in cols
    ]
    return F.sha2(F.concat_ws("¦", *parts), 256)


def within_group_ordinal(df: DataFrame, key_cols: list[str], content_cols: list[str]):
    """Add `_source_id_ordinal` (1-based, deterministic by a content hash) and
    `_source_id_disambiguated` (ord > 1). Used only where a source has no unique
    key -- makes the composite `source_record_id` unique and reproducible."""
    content_hash = F.sha2(
        F.concat_ws(
            "¦", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in content_cols]
        ),
        256,
    )
    w = Window.partitionBy(*key_cols).orderBy(content_hash)
    return df.withColumn("_source_id_ordinal", F.row_number().over(w)).withColumn(
        "_source_id_disambiguated", F.col("_source_id_ordinal") > 1
    )


# COMMAND ----------

# DBTITLE 1,Silver -- Provenance + field-class validation


def add_silver_provenance(
    df: DataFrame, source_system: str, sr_id_col: str, rid: str
) -> DataFrame:
    """Attach the fixed Silver identity/provenance columns. No `canonical_id`."""
    df = (
        df.withColumnRenamed(sr_id_col, "source_record_id")
        if sr_id_col != "source_record_id"
        else df
    )
    return add_stage_load_columns(
        df.withColumn("source_system", F.lit(source_system)).withColumn(
            "ecosystem", F.lit(ecosystem_for(source_system))
        ),
        STAGE,
        rid,
    )


def validate_field_classes(df: DataFrame, silver_table: str) -> list[str]:
    """Detect output columns not yet classified in the central registry and
    report them -- does NOT block the write. A legitimate new Silver column (or
    a brand-new table, see target_schema_for) is allowed to exist before it is
    registered; classification is a post-hoc reconciliation step against the
    actual Silver output (see inspect_table below), not a pre-run whitelist.
    Notebooks never write the registry itself -- it is a seeded build artifact,
    reconciled separately. Returns the sorted list of unclassified column names
    (empty if none)."""
    short = silver_table.split(".")[-1]
    try:
        reg = spark.table(FIELD_CLASS_TABLE).filter(F.col("table_name") == short)
    except Exception as exc:
        raise RuntimeError(
            f"{FIELD_CLASS_TABLE} missing -- run databricks/silver/00_silver_setup"
        ) from exc
    classified = {r["column_name"] for r in reg.select("column_name").collect()}
    missing = sorted(set(df.columns) - classified)
    if missing:
        print(
            f"UNCLASSIFIED  {short}.{{{', '.join(missing)}}} -- not yet in "
            "field_class_registry; write proceeds. Classify in the field-class "
            "generator and re-run 00_silver_setup when convenient."
        )
    return missing


# COMMAND ----------

# DBTITLE 1,Silver -- Code decoding (source code + German label + English business label)


def decode_via_ref(
    df: DataFrame,
    code_col: str,
    ref_df: DataFrame,
    ref_code_col: str,
    ref_label_col: str,
    out_prefix: str,
    english_map: dict | None = None,
    multi_code: bool = False,
) -> DataFrame:
    """Add `<out_prefix>_code` (source code, verbatim), `<out_prefix>_label_de`
    (German label from the reference table) and `<out_prefix>` (English business
    label from `english_map`, else the German label lowered). Broadcast join.
    `multi_code` also decodes comma-separated code lists; a list with any
    unmatched code keeps a NULL label."""
    r = (
        ref_df.select(
            F.col(ref_code_col).cast("string").alias("_rc"),
            F.col(ref_label_col).cast("string").alias("_rl"),
        )
        .groupBy("_rc")
        .agg(F.min("_rl").alias("_rl"))
    )
    out = (
        df.withColumn(f"{out_prefix}_code", F.col(code_col).cast("string"))
        .join(F.broadcast(r), F.col(f"{out_prefix}_code") == F.col("_rc"), "left")
        .withColumnRenamed("_rl", f"{out_prefix}_label_de")
        .drop("_rc")
    )
    if english_map:
        m = F.create_map([F.lit(x) for kv in english_map.items() for x in kv])
        out = out.withColumn(f"{out_prefix}", m[F.col(f"{out_prefix}_code")])
    else:
        out = out.withColumn(
            f"{out_prefix}",
            F.lower(F.regexp_replace(F.col(f"{out_prefix}_label_de"), r"\s+", "_")),
        )
    if not multi_code:
        return out
    lookup = r.agg(
        F.map_from_entries(F.collect_list(F.struct("_rc", "_rl"))).alias("_lk")
    )
    labels = F.transform(
        F.split(F.trim(F.col(f"{out_prefix}_code")), r"\s*,\s*"),
        lambda c: F.col("_lk")[c],
    )
    is_list = F.col(f"{out_prefix}_code").contains(",") & F.forall(
        labels, lambda x: x.isNotNull()
    )
    return (
        out.crossJoin(F.broadcast(lookup))
        .withColumn(
            f"{out_prefix}_label_de",
            F.when(is_list, F.concat_ws(", ", labels)).otherwise(
                F.col(f"{out_prefix}_label_de")
            ),
        )
        .withColumn(
            out_prefix,
            F.when(
                is_list,
                F.concat_ws(
                    ",",
                    F.transform(
                        labels, lambda x: F.lower(F.regexp_replace(x, r"\s+", "_"))
                    ),
                ),
            ).otherwise(F.col(out_prefix)),
        )
        .drop("_lk")
    )


# COMMAND ----------

# DBTITLE 1,Silver -- Geography helpers


def bbox_outside_de(lat_col: str, lon_col: str):
    """Column bool: coordinate present and outside the Germany bounding box."""
    lat, lon = F.col(lat_col), F.col(lon_col)
    return (
        lat.isNotNull()
        & lon.isNotNull()
        & (
            (lat < DE_BBOX[0])
            | (lat > DE_BBOX[1])
            | (lon < DE_BBOX[2])
            | (lon > DE_BBOX[3])
        )
    )


def ags_from_gemeindeschluessel(colname: str):
    """Column expr: the 2-digit Bundesland AGS prefix of an 8-digit AGS
    (Gemeindeschluessel). NULL when the value is not a plausible AGS."""
    v = F.regexp_replace(F.trim(F.col(colname)), r"\D", "")
    return F.when(F.length(v) >= 2, F.lpad(F.substring(v, 1, 2), 2, "0")).otherwise(
        F.lit(None).cast("string")
    )


# COMMAND ----------

# DBTITLE 1,Silver -- Conflict resolution (byte-identical / revision / contradiction)


QUARANTINE_VALUE_LENGTH = 1000


def resolve_conflicts(
    df: DataFrame,
    key_cols: list[str],
    content_cols: list[str],
    *,
    qn_col: str | None = None,
    valid_qn=("1", "2", "3", "5", "7", "9", "10"),
    bronze_table: str = "",
    rule_id: str = "unresolved_key_conflict",
):
    """Return (kept_df, row_quarantine_df).

    1. byte-identical rows on a key -> collapse to one (with `qn_col`: rows
       differing only in QN collapse deterministically and are flagged);
    2. exactly one row with a valid QN and the rest invalid -> keep the valid one,
       quarantine the invalid (validity distinction, not a quality ranking);
    3. more than one distinct valid-QN row -> quarantine the whole group
       (no documented DWD authoritative rule is assumed here).

    No first() / dropDuplicates() with an arbitrary winner.
    """
    content_hash = F.sha2(
        F.concat_ws(
            "¦", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in content_cols]
        ),
        256,
    )
    d = df.withColumn("_ch", content_hash)

    # 1. collapse byte-identical
    if qn_col is None:
        d = d.dropDuplicates([*key_cols, "_ch"])
    else:
        # identical data, differing QN: valid QN first, then lowest code wins;
        # `_qn_only_dropped` = rows lost where the QN differed
        qn = F.trim(F.col(qn_col))
        same = Window.partitionBy(*key_cols, "_ch")
        ranked = same.orderBy(qn.isin(list(valid_qn)).desc(), qn.asc_nulls_last())
        d = (
            d.withColumn("_rn", F.row_number().over(ranked))
            .withColumn("_same_n", F.count(F.lit(1)).over(same))
            .withColumn(
                "_qn_n", F.size(F.collect_set(F.coalesce(qn, F.lit(""))).over(same))
            )
            .filter(F.col("_rn") == 1)
            .withColumn(
                "_qn_only_dropped",
                F.when(F.col("_qn_n") > 1, F.col("_same_n") - 1).otherwise(0),
            )
            .drop("_rn", "_same_n", "_qn_n")
        )

    grp = Window.partitionBy(*key_cols)
    d = d.withColumn("_grp_n", F.count(F.lit(1)).over(grp))
    singles = d.filter(F.col("_grp_n") == 1).drop("_ch", "_grp_n")
    multi = d.filter(F.col("_grp_n") > 1)

    if qn_col is not None:
        # an empty quality level is not a valid one (a null test would drop the row)
        valid = F.coalesce(F.trim(F.col(qn_col)).isin(list(valid_qn)), F.lit(False))
        multi = multi.withColumn("_qn_valid", valid)
        multi = multi.withColumn(
            "_valid_n", F.sum(F.col("_qn_valid").cast("int")).over(grp)
        )
        # step 2: exactly one valid QN, rest invalid -> keep the valid row
        pick_valid = multi.filter((F.col("_valid_n") == 1) & F.col("_qn_valid")).drop(
            "_ch", "_grp_n", "_qn_valid", "_valid_n"
        )
        drop_invalid = multi.filter((F.col("_valid_n") == 1) & ~F.col("_qn_valid"))
        # step 3: >1 distinct valid-QN row -> quarantine the whole group
        contradiction = multi.filter(F.col("_valid_n") != 1)
        kept = singles.withColumn(
            "_had_key_conflict", F.col("_qn_only_dropped") > 0
        ).unionByName(pick_valid.withColumn("_had_key_conflict", F.lit(True)))
        quarantined = drop_invalid.drop("_qn_valid", "_valid_n").unionByName(
            contradiction.drop("_qn_valid", "_valid_n")
        )
        reasons = F.when(
            valid,
            F.lit("unresolved_key_conflict"),
        ).otherwise(F.lit("invalid_qn_flag"))
    else:
        kept = singles.withColumn("_had_key_conflict", F.lit(False))
        quarantined = multi
        reasons = F.lit(rule_id)

    content = F.concat_ws(
        "¦", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in content_cols]
    )
    q = quarantined.drop("_grp_n").select(
        F.lit("").alias("source_system"),
        F.lit(bronze_table).alias("bronze_table"),
        F.concat_ws("¦", *[F.col(c).cast("string") for c in key_cols]).alias(
            "source_record_id"
        ),
        reasons.alias("rule_id"),
        reasons.alias("reason"),
        F.lit(",".join(content_cols)).alias("field_name"),
        F.substring(content, 1, QUARANTINE_VALUE_LENGTH).alias("offending_value"),
    )
    return kept, q


# COMMAND ----------

# DBTITLE 1,Silver -- Quarantine writers (slim -- never a whole-row JSON dump)

_Q_COLS = [
    "source_system",
    "bronze_table",
    "source_record_id",
    "rule_id",
    "reason",
    "field_name",
    "offending_value",
    "run_id",
    "quarantined_at",
]


def row_quarantine(
    df: DataFrame,
    predicate,
    *,
    rule_id: str,
    reason: str,
    field_name: str,
    value_col: str,
    sr_id_col: str,
    source_system: str,
    bronze_table: str,
):
    """Split `df` on `predicate`: return (kept_df, quarantine_rows). The offending
    rows are excluded from the primary Silver table; recoverable from Bronze."""
    bad = df.filter(predicate)
    kept = df.filter(~predicate | predicate.isNull())
    q = _q_rows(
        bad,
        rule_id,
        reason,
        field_name,
        value_col,
        sr_id_col,
        source_system,
        bronze_table,
    )
    return kept, q


def value_quarantine(
    df: DataFrame,
    predicate,
    *,
    flag_col: str,
    rule_id: str,
    reason: str,
    field_name: str,
    value_col: str,
    sr_id_col: str,
    source_system: str,
    bronze_table: str,
):
    """Row stays in Silver; add `flag_col` (bool) marking the offending rows and
    record them slim in quarantine. Use for a bad value on an otherwise-valid row."""
    flagged = df.withColumn(flag_col, F.coalesce(predicate, F.lit(False)))
    q = _q_rows(
        df.filter(predicate),
        rule_id,
        reason,
        field_name,
        value_col,
        sr_id_col,
        source_system,
        bronze_table,
    )
    return flagged, q


def _q_rows(
    bad, rule_id, reason, field_name, value_col, sr_id_col, source_system, bronze_table
):
    return bad.select(
        F.lit(source_system).alias("source_system"),
        F.lit(bronze_table).alias("bronze_table"),
        F.col(sr_id_col).cast("string").alias("source_record_id"),
        F.lit(rule_id).alias("rule_id"),
        F.lit(reason).alias("reason"),
        F.lit(field_name).alias("field_name"),
        F.col(value_col).cast("string").alias("offending_value"),
    )


# The two rules of `resolve_conflicts`.
CONFLICT_RULES = ("unresolved_key_conflict", "invalid_qn_flag")


def quarantine_filter(bronze_table: str, rules=CONFLICT_RULES) -> str:
    """The quarantine rows of one table and its rules, as a SQL condition."""
    names = ", ".join(f"'{rule}'" for rule in rules)
    return f"bronze_table = '{bronze_table}' AND rule_id IN ({names})"


def write_quarantine(
    q: DataFrame, rid: str, bronze_table: str, rules=CONFLICT_RULES
) -> None:
    """Replace the quarantine rows of `bronze_table` and `rules` in one commit, also
    with zero rows: a rerun does not add the same rows again. Call it once per run
    for a table and its rules."""
    if q is None:
        return
    out = q.withColumn("run_id", F.lit(rid)).withColumn(
        "quarantined_at", F.current_timestamp()
    )
    out.select(*_Q_COLS).write.format("delta").mode("overwrite").option(
        "replaceWhere", quarantine_filter(bronze_table, rules)
    ).saveAsTable(QUARANTINE_TABLE)


# COMMAND ----------

# DBTITLE 1,Silver -- Audit + watermark + Silver write


def audit(
    component: str,
    source: str,
    metric_name: str,
    metric_value: float | None,
    *,
    threshold: float | None = None,
    status: str = "PASS",
    error: str | None = None,
    rid: str,
    stage: str = STAGE,
) -> None:
    """One quality_audit_log row, buffered until `flush_logs`; `stage` is
    `silver` unless a later layer (Gold, analytics) passes its own."""
    _AUDIT_ROWS.append(
        (
            rid,
            _dt.datetime.now(_dt.UTC).date(),
            source,
            stage,
            component,
            metric_name,
            None if metric_value is None else float(metric_value),
            threshold,
            status,
            error,
            _dt.datetime.now(_dt.UTC),
        )
    )


_AUDIT_ROWS = []
_WATERMARK_ROWS = []
_AUDIT_DDL = (
    "run_id string, run_date date, source string, stage string, component string, "
    "metric_name string, metric_value double, threshold double, status string, "
    "error_detail string, recorded_at timestamp"
)
_WATERMARK_DDL = (
    "run_id string, source string, stage string, component string, "
    "last_processed_ts timestamp, last_processed_row bigint, rows_written bigint, "
    "status string, started_at timestamp, completed_at timestamp"
)


def flush_logs() -> None:
    """Write the buffered audit and watermark rows: one insert per log table."""
    for rows, ddl, table in (
        (_AUDIT_ROWS, _AUDIT_DDL, AUDIT_TABLE),
        (_WATERMARK_ROWS, _WATERMARK_DDL, WATERMARK_TABLE),
    ):
        if rows:
            frame = spark.createDataFrame(list(rows), ddl)
            frame.write.format("delta").mode("append").saveAsTable(table)
            rows.clear()


# Each append of log rows is a commit. Inside `batched_logs()`, or between
# `start_log_batch()` and `stop_log_batch()`, the rows wait in the buffers above and
# one `flush_logs` appends them at the end.
_LOG_BATCH = {"open": False}


def log_now() -> None:
    """Write the buffered rows at once, unless a batch holds them."""
    if not _LOG_BATCH["open"]:
        flush_logs()


def start_log_batch() -> None:
    """Hold the audit and watermark rows from now on, until `flush_log_batch` or
    `stop_log_batch` appends them."""
    _LOG_BATCH["open"] = True


def flush_log_batch(min_rows: int = 0) -> None:
    """Append the held rows (one commit per table) when at least `min_rows` rows are
    held; the batch stays open."""
    held = len(_AUDIT_ROWS) + len(_WATERMARK_ROWS)
    if held and held >= min_rows:
        flush_logs()


def stop_log_batch() -> None:
    """Append every held row and write each later row at once again."""
    _LOG_BATCH["open"] = False
    flush_log_batch()


@_contextlib.contextmanager
def batched_logs():
    """Hold the audit and watermark rows of the block and append them once at its
    end, also when the block fails, so a failed check is still stored."""
    if _LOG_BATCH["open"]:
        yield
        return
    start_log_batch()
    try:
        yield
    finally:
        stop_log_batch()


def save_table(writer, table: str) -> None:
    """Save a prepared Delta write; a failed write stores the held log rows first."""
    try:
        writer.saveAsTable(table)
    except Exception:
        flush_log_batch()
        raise


_TEMPORARY_TABLES = []


def store_temporary(df: DataFrame, name: str) -> DataFrame:
    """Write a frame that several steps read to a temporary table and return the
    table: serverless has no cache. `drop_temporary_tables` ends the notebook."""
    table = f"{CATALOG}.{QUALITY_SCHEMA}.temporary_{name}"
    writer = df.write.format("delta").mode("overwrite")
    save_table(writer.option("overwriteSchema", "true"), table)
    if table not in _TEMPORARY_TABLES:
        _TEMPORARY_TABLES.append(table)
    print(f"TEMPORARY  {table}")
    return spark.table(table)


def drop_temporary_tables() -> None:
    """Drop every table that `store_temporary` wrote in this session."""
    while _TEMPORARY_TABLES:
        spark.sql(f"DROP TABLE IF EXISTS {_TEMPORARY_TABLES.pop()}")


def delta_write_result(table: str) -> tuple[int | None, int | None]:
    """(rows written by the last write, version before it) from one DESCRIBE
    HISTORY; the version is None for a table the write created."""
    try:
        last, *earlier = (
            spark.sql(f"DESCRIBE HISTORY {table} LIMIT 2")
            .select("version", "operationMetrics")
            .collect()
        )
    except Exception:
        return None, None
    metrics = last["operationMetrics"] or {}
    rows = int(metrics["numOutputRows"]) if "numOutputRows" in metrics else None
    return rows, (earlier[0]["version"] if earlier else None)


def print_rollback(table: str, previous: int | None) -> None:
    if previous is not None:
        print(f"ROLLBACK IF NEEDED: RESTORE TABLE {table} TO VERSION AS OF {previous}")


def watermark(
    component: str,
    source: str,
    rows: int | None,
    status: str,
    rid: str,
    started: _dt.datetime,
    stage: str = STAGE,
) -> None:
    """One pipeline_watermarks row, buffered until `flush_logs`; `stage` as in
    `audit`."""
    _WATERMARK_ROWS.append(
        (
            rid,
            source,
            stage,
            component,
            None,
            None,
            None if rows is None else int(rows),
            status,
            started,
            _dt.datetime.now(_dt.UTC),
        )
    )


def write_silver(
    df: DataFrame,
    silver_table: str,
    *,
    source: str,
    component: str,
    rid: str,
    replace_where: str | None = None,
) -> int | None:
    """Deterministic full overwrite, or with `replace_where` (same schema) only
    the matching rows of an existing table. Detects unclassified columns
    (non-blocking -- see validate_field_classes), prints the Delta rollback
    line, records rows_written from Delta metrics (no pre-write count), writes
    a watermark row and stores the log rows (`log_now`). A brand-new table (no
    field_class_registry entry at all) defaults to its ecosystem's schema via
    `source` rather than failing -- see target_schema_for."""
    started = now_utc()
    full = f"{CATALOG}.{target_schema_for(silver_table, source=source)}.{silver_table}"
    unclassified = validate_field_classes(df, full)
    exists = spark.catalog.tableExists(full)
    writer = df.write.format("delta").mode("overwrite")
    if replace_where and exists:
        writer = writer.option("replaceWhere", replace_where)
    else:
        writer = writer.option("overwriteSchema", "true")
    save_table(writer, full)
    n, previous = delta_write_result(full)
    print_rollback(full, previous)
    watermark(component, source, n, "COMPLETE", rid, started)
    audit(component, source, "rows_written", n, status="PASS", rid=rid)
    if unclassified:
        audit(
            component,
            source,
            "unclassified_columns",
            float(len(unclassified)),
            status="WARN",
            error=",".join(unclassified),
            rid=rid,
        )
    log_now()
    print(f"OK  {full}: {n if n is not None else '?'} rows")
    return n


# COMMAND ----------

# DBTITLE 1,Silver -- Mapping-driven renames + coded-column discovery + decode
# The three helpers below mirror src/schemas/_generate_field_classes.py exactly
# so the columns a notebook emits stay aligned with the field-class registry.


def flatten_business_names(mapping: dict, source: str) -> dict:
    """Bronze column -> English business name, per the mapping's own structure."""
    bn = mapping.get("business_names", {}) or {}
    out: dict = {}
    if source == "dwd":
        for code, spec in (bn.get("parameters") or {}).items():
            out[code] = spec["business_name"] if isinstance(spec, dict) else spec
        out.update(bn.get("metadata_fields") or {})
    elif source == "smard":
        out.update(bn.get("columns") or {})
    elif source == "mastr":
        out.update(bn.get("identifiers") or {})
        out.update(bn.get("common_fields") or {})
    else:
        out.update(bn.get("fields") or {})
    return out


def coded_columns(mapping: dict, source: str) -> dict:
    """Bronze column -> decode hint. For MaStR the hint is the katalog category
    name; for the map-based sources it is the code -> English label dict."""
    labels = mapping.get("coded_value_labels", {}) or {}
    if source == "mastr":
        return dict(labels.get("named_category_bindings", {}) or {})
    out: dict = {}
    for spec in labels.values():
        if isinstance(spec, dict) and "scope" in spec:
            col = spec["scope"].split(" -- ")[0].split(".")[-1].strip()
            out[col] = spec.get("map")
    return out


def apply_renames(df: DataFrame, name_map: dict, skip=()) -> DataFrame:
    """Rename every present Bronze column to its English business name. Skips a
    target that already exists (a decode already produced it) and `skip` names.
    Two source columns with one name (parts of a merged table) are combined."""
    renamed = set()
    for src, tgt in name_map.items():
        if src in skip or src == tgt or src not in df.columns:
            continue
        if tgt in renamed:
            df = df.withColumn(tgt, F.coalesce(F.col(tgt), F.col(src))).drop(src)
        elif tgt not in df.columns:
            df = df.withColumnRenamed(src, tgt)
            renamed.add(tgt)
    return df


# DWD hourly-historical quality level -> English label (mappings/dwd.yml).
DWD_QN_LABELS = {
    "1": "only_formal_check",
    "2": "checked_against_individual_criteria",
    "3": "automatic_check_and_correction",
    "5": "historic_subjective_check",
    "7": "second_check_before_correction",
    "9": "not_all_parameters_corrected",
    "10": "quality_check_and_correction_complete",
}


def decode_via_labeled_map(
    df: DataFrame, src_col: str, out_prefix: str, en_map: dict | None
) -> DataFrame:
    """Map-based decode triple where the source value is itself the German label
    (power_plant_list / redispatch) or a small numeric code (DWD WRTR): adds
    `<p>_code` (source), `<p>_label_de` (= source text) and `<p>` (English)."""
    code = F.regexp_replace(F.trim(F.col(src_col).cast("string")), r"\.0$", "")
    df = df.withColumn(f"{out_prefix}_code", code).withColumn(
        f"{out_prefix}_label_de", code
    )
    if en_map:
        pairs = [(k, v) for k, v in en_map.items() if k is not None and v is not None]
        m = F.create_map([F.lit(x) for kv in pairs for x in kv])
        return df.withColumn(out_prefix, m[code])
    return df.withColumn(out_prefix, F.lit(None).cast("string"))


# COMMAND ----------

# DBTITLE 1,Silver -- Silver reads + geography attribution


def read_silver(table: str) -> DataFrame:
    """Read a Silver table through the field-class registry. A semantic table
    (declared in SEMANTIC_STRUCTURES) that the registry does not list yet falls back to
    semantic_target_schema(); run 00_silver_setup to register it."""
    try:
        schema = target_schema_for(table)
    except RuntimeError:
        structures = globals().get("SEMANTIC_STRUCTURES")
        if not structures or table not in structures:
            raise
        schema = globals()["semantic_target_schema"](table)
        print(
            f"NOT REGISTERED  {table} is not in {FIELD_CLASS_TABLE} -- reading "
            f"{schema} (semantic structure); re-run 00_silver_setup"
        )
    return spark.table(f"{CATALOG}.{schema}.{table}")


def attach_ags_prefix(df: DataFrame, ags_source_col: str) -> DataFrame:
    """AGS attribution from an 8-digit Gemeindeschluessel: keep the 2-digit
    Bundesland prefix. Level = 'bundesland', method = 'municipality_key_prefix'."""
    return (
        df.withColumn(
            "official_municipality_key", ags_from_gemeindeschluessel(ags_source_col)
        )
        .withColumn("official_municipality_key_level", F.lit("bundesland"))
        .withColumn(
            "official_municipality_key_method", F.lit("municipality_key_prefix")
        )
    )


def bundesland_ags(name_col):
    """Bundesland name -> 2-digit AGS code. Case, hyphens, spaces and the
    u-umlaut spelling are normalised, so "Nordrhein-Westfalen",
    "NordrheinWestfalen" and "Thueringen" all resolve; NULL otherwise."""
    c = F.col(name_col) if isinstance(name_col, str) else name_col
    key = F.regexp_replace(
        F.regexp_replace(F.lower(F.trim(c)), "\u00fc", "ue"), "[^a-z]", ""
    )
    m = F.create_map(
        [F.lit(x) for k, v in BUNDESLAND_AGS.items() for x in (k.replace("_", ""), v)]
    )
    return m[key]


_MASTR_NUM_SUFFIX = ("_kw", "_m", "_km")
_MASTR_NUM_EXACT = {"capacity_increase", "usable_storage_capacity_kwh"}
_MASTR_FLAG_COLS = ("FernsteuerbarkeitNb", "FernsteuerbarkeitDv")
# Date columns whose English name has no date word.
_MASTR_DATE_EXACT = {"biomethane_first_use"}


def _is_mastr_date(col: str) -> bool:
    if col.endswith("_not_available"):
        return False
    return (
        "_date" in col or col.endswith(("_at", "_deadline")) or col in _MASTR_DATE_EXACT
    )


def untranslated_source_columns(columns) -> list:
    """Columns still carrying a source-style (uppercase) name."""
    return [c for c in columns if c != c.lower()]


MASTR_NOT_AVAILABLE_SUFFIX = "_nv"


def mastr_not_available_name(column: str, name_map: dict) -> str:
    """`Hausnummer_nv` -> `house_number_not_available` (the English name of the
    base field plus `_not_available`)."""
    base = column[: -len(MASTR_NOT_AVAILABLE_SUFFIX)]
    return f"{name_map.get(base, base)}_not_available"


def mastr_not_available(df: DataFrame, name_map: dict) -> DataFrame:
    """MaStR "nicht vorhanden" flags: for a required field the registrant can state
    that the information does not exist; the export then adds `<field>_nv`. When
    it is true, a value in the base field is to be ignored (MaStR export
    documentation, section Nicht-Vorhanden Felder). Each flag becomes a boolean
    `<english field>_not_available`, and the base value is null where it is true."""
    for column in [c for c in df.columns if c.endswith(MASTR_NOT_AVAILABLE_SUFFIX)]:
        text = F.lower(F.trim(F.col(column).cast("string")))
        flag = F.when(text.isin("true", "1"), F.lit(True)).when(
            text.isin("false", "0"), F.lit(False)
        )
        base = column[: -len(MASTR_NOT_AVAILABLE_SUFFIX)]
        if base in df.columns:
            df = df.withColumn(
                base,
                F.when(F.coalesce(flag, F.lit(False)), F.lit(None)).otherwise(
                    F.col(base)
                ),
            )
        df = df.withColumn(mastr_not_available_name(column, name_map), flag).drop(
            column
        )
    return df


def mastr_standardise(
    df: DataFrame,
    name_map: dict,
    coded_map: dict,
    *,
    source: str = "mastr",
    table: str | None = None,
) -> DataFrame:
    """Decode every present coded column against its katalog category, apply the
    English business renames, then type the date / capacity / geometry /
    coordinate columns. Column names come out aligned with the registry.
    `table` names the Bronze table in the rejected-values check."""
    df = mastr_not_available(df, name_map)
    undecoded = apply_renames(df.drop(*coded_map), name_map)
    decoded = []
    for raw, category in coded_map.items():
        if raw not in df.columns:
            continue
        if raw in _MASTR_FLAG_COLS:
            v = strip_float_suffix(raw)
            df = df.withColumn(
                raw,
                F.when(v == "1", F.lit(True))
                .when(v == "0", F.lit(False))
                .otherwise(F.lit(None).cast("boolean")),
            )
            continue
        pref = name_map.get(raw, raw)
        df = decode_via_ref(
            df,
            raw,
            mastr_catalog_ref(category, fallback_global=True),
            "cat_id",
            "cat_wert",
            pref,
            multi_code=True,
        )
        decoded.append(pref)
        if raw != pref:
            df = df.drop(raw)
    df = df.withColumn(
        "_unmatched_code_columns",
        F.nullif(
            F.concat_ws(
                ",",
                *[
                    F.when(
                        F.col(f"{p}_code").isNotNull()
                        & F.col(f"{p}_label_de").isNull(),
                        F.lit(p),
                    )
                    for p in decoded
                ],
            ),
            F.lit(""),
        ),
    )
    df = apply_renames(df, name_map)
    dates = [c for c in df.columns if _is_mastr_date(c)]
    # The date checks read the frame without the code lookups: a short plan.
    for c in dates:
        parsed = parse_ts(c, GERMAN_TS_FORMATS, "Europe/Berlin")
        frame = undecoded if c in undecoded.columns else df
        register_lenient(f"{table or source}.{c}", frame, F.col(c), parsed)
    for c in df.columns:
        if c in dates:
            df = df.withColumn(c, parse_ts(c, GERMAN_TS_FORMATS, "Europe/Berlin"))
        elif c.endswith(_MASTR_NUM_SUFFIX) or c in _MASTR_NUM_EXACT:
            df = df.withColumn(c, F.col(c).cast("double"))
    for c in ("latitude", "longitude"):
        if c in df.columns:
            df = df.withColumn(c, F.col(c).cast("double"))
    if untranslated := untranslated_source_columns(df.columns):
        message = f"source columns without an English name: {untranslated}"
        raise ValueError(message)
    return df


def link_pairs(df: DataFrame, parent_col: str, link_col: str, sep=r"[,;\s]+"):
    """Distinct (parent_id, linked_id) pairs from a delimited link column."""
    return (
        df.select(
            F.col(parent_col).cast("string").alias("parent_id"),
            F.explode(F.split(F.trim(F.col(link_col)), sep)).alias("linked_id"),
        )
        .filter((F.col("linked_id") != "") & F.col("linked_id").isNotNull())
        .dropDuplicates(["parent_id", "linked_id"])
    )


def explode_link_bridge(
    df: DataFrame,
    parent_col: str,
    link_col: str,
    silver_table: str,
    *,
    source: str,
    component: str,
    bronze_table: str,
    rid: str,
    sep: str = r"[,;\s]+",
) -> DataFrame:
    """Explode a delimited link array to an additive `(parent_id, linked_id)`
    bridge -- one row per pair, deterministic `source_record_id`. The bridge
    never replaces the owning source table. Returns the written DataFrame so
    the caller can run inspect_table() on it without re-deriving it."""
    b = link_pairs(df, parent_col, link_col, sep).withColumn(
        "_srid", sha_key("parent_id", "linked_id")
    )
    b = add_silver_provenance(b, source, "_srid", rid)
    write_silver(b, silver_table, source=source, component=component, rid=rid)
    return b


def mastr_catalog_ref(category_name: str, fallback_global: bool = False) -> DataFrame:
    """The MaStR katalog values of one named category, as (cat_id, cat_wert)
    -- the decode reference for a coded column bound to that category.
    `fallback_global` adds every other katalog value id (ids are unique across
    categories), so a binding to an absent category name still decodes."""
    codes = read_silver("reference_code_list")
    cat = codes.filter(
        (F.col("catalog_kind") == "katalogkategorien")
        & (F.col("label") == category_name)
    ).select(F.col("code_id").alias("_cid"))
    values = codes.filter(F.col("catalog_kind") == "katalogwerte")
    scoped = values.join(
        F.broadcast(cat), F.col("parent_id") == F.col("_cid"), "inner"
    ).select(F.col("code_id").alias("cat_id"), F.col("label").alias("cat_wert"))
    if not fallback_global:
        return scoped
    rest = values.select(
        F.col("code_id").alias("cat_id"), F.col("label").alias("cat_wert")
    ).join(
        scoped.select(F.col("cat_id").alias("_sid")),
        F.col("cat_id") == F.col("_sid"),
        "left_anti",
    )
    return scoped.unionByName(rest)


# COMMAND ----------

# DBTITLE 1,Silver -- Inspection configuration
# Columns skipped for approx_count_distinct -- expected-high-cardinality /
# free-text fields where a distinct count is not diagnostic and only adds cost.
HIGH_CARDINALITY_SKIP = {
    "source_record_id",
    "url",
    "page_location",
    "page_title",
    "search_term",
    "unique_search_term",
    "plant_name",
    "station_name",
    "offending_value",
}

# Boolean/status columns this framework recognises as DQ/trust flags by name.
_FLAG_COL_PATTERN = _re.compile(
    r"^_.*_(flag|violated|violation|outlier|suspected|ambiguous|out_of_set|conflict)$"
    r"|^is_[a-z_]+$"
    r"|_status$"
    r"|^currency_unknown$"
)

# COMMAND ----------

# DBTITLE 1,Silver -- Findings export (src/findings/silver_findings/<source>.md)
# A repo file, not a table: one `## ` section per notebook and table, a re-run
# replaces its own section. The file name is the ecosystem (energy, commerce,
# genomics).


def _findings_dir():
    d = _os.path.join(repo_root(), "src", "findings", "silver_findings")
    _os.makedirs(d, exist_ok=True)
    return d


def write_silver_findings(
    source: str,
    notebook_key: str,
    section_title: str,
    blocks: list,
    *,
    stage: str = STAGE,
) -> None:
    """`stage` picks the folder and title (`gold` writes `gold_findings`)."""
    # the knowledge stage is one notebook, not a folder
    code = "databricks/knowledge.py" if stage == "knowledge" else f"databricks/{stage}/"
    name = {"ml": "ML"}.get(stage, stage.capitalize())
    intro = (
        f"_Auto-generated by the {name} notebooks "
        f"(`{code}`). One "
        "`## ` section per (notebook, table); re-running a notebook replaces "
        "its own sections, other sections are preserved and marked STALE once older "
        "than 24h._"
    )
    merge_findings_file(
        _os.path.join(repo_root(), "src", "findings", f"{stage}_findings"),
        source,
        notebook_key,
        section_title,
        blocks,
        title=f"{source.upper()} {stage.upper()} FINDINGS",
        intro=intro,
    )


def _findings_markdown(rows: list[tuple]) -> list:
    return check_blocks(
        [(r[5], r[6], r[7], r[8], r[9], r[10], r[11], r[12]) for r in rows]
    )


def check_blocks(items: list[tuple]) -> list:
    """One findings block per category from (category, check, metric, observed,
    expected, status, severity, details) rows."""
    by_cat: dict[str, list] = {}
    for cat, name, metric, obs, exp, status, sev, details in items:
        by_cat.setdefault(cat, []).append(
            (name, metric, obs, exp, status, sev, details)
        )
    blocks = []
    for cat in sorted(by_cat):
        table = [
            "| check | metric | observed | expected | status | severity | details |",
            "|---|---|---|---|---|---|---|",
        ]
        for name, metric, obs, exp, status, sev, details in by_cat[cat]:
            table.append(
                f"| {name} | {metric} | {obs if obs is not None else ''} | "
                f"{exp if exp is not None else ''} | {status} | {sev} | {details} |"
            )
        blocks.append((cat, "\n".join(table)))
    return blocks


# COMMAND ----------

# DBTITLE 1,Silver -- Common inspection


def repeated_keys(df: DataFrame, key_cols: list[str]) -> int:
    """Number of keys with more than one row. The first pass groups a 64-bit hash;
    the full keys are grouped only when a hash repeats."""

    def repeated(frame, *keys):
        return frame.groupBy(*keys).count().filter(F.col("count") > 1).count()

    if not repeated(df.select(F.xxhash64(*key_cols).alias("key_hash")), "key_hash"):
        return 0
    return repeated(df, *key_cols)


def status_value_counts(df: DataFrame, columns: list[str]) -> dict:
    """{column: [(value, rows)]} of several text columns from one grouped pass."""
    counts: dict = {column: {} for column in columns}
    if not columns:
        return {}
    for row in df.groupBy(*columns).agg(F.count(F.lit(1)).alias("_rows")).collect():
        for column in columns:
            found = counts[column]
            found[row[column]] = found.get(row[column], 0) + row["_rows"]
    return {
        column: sorted(found.items(), key=lambda item: -item[1])
        for column, found in counts.items()
    }


def inspect_table(
    df_after: DataFrame,
    silver_table: str,
    *,
    source: str,
    component: str,
    rid: str,
    key_cols: list[str] | None = None,
    df_before: DataFrame | None = None,
    extra_checks: dict | None = None,
    full_name: str | None = None,
    skip_distinct: frozenset | None = None,
    totals: dict | None = None,
) -> list:
    """Run the common post-Silver checks on `df_after` and RETURN the findings
    as `blocks` ready for `write_silver_findings()` -- does not write anything
    itself (`write_inspect_export` does both steps).

    `key_cols` -- the table's business grain key (not `_srid`) -- enables the
    duplicate/grain check; omit where no single business key applies.
    `df_before` -- the Bronze (or pre-transformation) read -- enables the
    input/output row-count reconciliation check; omit where not meaningful
    (e.g. a derived reference table with no 1:1 Bronze counterpart).
    `extra_checks` -- {check_name: value} for source-specific findings the
    caller already computed -- passed through as `transformation_specific`
    rows, never invented by this function.
    `full_name` -- the table's full name when it is not a Silver table (Gold).
    `skip_distinct` -- more column names without a distinct count (free text,
    vectors) than `HIGH_CARDINALITY_SKIP`.
    `totals` -- a dict that takes the row count and the repeated key count.
    """
    ts = now_utc()
    rows: list[tuple] = []
    full = (
        full_name
        or f"{CATALOG}.{target_schema_for(silver_table, source=source)}.{silver_table}"
    )
    cols = df_after.columns
    dtypes = dict(df_after.dtypes)

    def add(category, name, metric, observed, expected, status, severity, details=""):
        rows.append(
            (
                ts,
                rid,
                source,
                component,
                full,
                category,
                name,
                metric,
                None if observed is None else float(observed),
                None if expected is None else float(expected),
                status,
                severity,
                details,
            )
        )

    # Schema
    add("schema", "table_exists", "exists", 1.0, 1.0, "PASS", "INFO")
    add("schema", "column_count", "count", float(len(cols)), None, "INFO", "INFO")

    # One aggregation pass: rows, nulls, cardinality, numeric behaviour, flags
    skipped = HIGH_CARDINALITY_SKIP | (skip_distinct or frozenset())
    card_cols = [c for c in cols if c not in skipped]
    numeric_types = {"double", "float", "int", "bigint", "smallint", "decimal"}
    numeric_cols = [c for c in cols if dtypes.get(c) in numeric_types]
    flag_cols = [c for c in cols if _FLAG_COL_PATTERN.search(c)]
    bool_flag_cols = [c for c in cols if dtypes.get(c) == "boolean"]
    exprs = [F.count(F.lit(1)).alias("_rows")]
    exprs += [
        F.sum(F.col(c).isNull().cast("int")).alias(f"_null_{i}")
        for i, c in enumerate(cols)
    ]
    exprs += [
        F.approx_count_distinct(F.col(c)).alias(f"_distinct_{i}")
        for i, c in enumerate(card_cols)
    ]
    for i, c in enumerate(numeric_cols):
        exprs += [
            F.sum((F.col(c) == 0).cast("int")).alias(f"_zero_{i}"),
            F.sum((F.col(c) < 0).cast("int")).alias(f"_negative_{i}"),
        ]
    exprs += [
        F.sum(F.col(c).cast("int")).alias(f"_flag_{i}")
        for i, c in enumerate(bool_flag_cols)
    ]
    stats = df_after.agg(*exprs).first()

    # Volume
    n_after = stats["_rows"]
    add("volume", "row_count", "rows", float(n_after), None, "INFO", "INFO")
    if totals is not None:
        totals["rows"] = n_after
    if df_before is not None:
        n_before = df_before.count()
        delta = n_after - n_before
        ratio = (n_after / n_before) if n_before else None
        vol_status = (
            "WARN" if (ratio is not None and (ratio < 0.5 or ratio > 2.0)) else "PASS"
        )
        add(
            "volume",
            "input_output_reconciliation",
            "row_delta",
            float(delta),
            float(n_before),
            vol_status,
            "WARN" if vol_status == "WARN" else "INFO",
            f"before={n_before} after={n_after}",
        )

    # Completeness
    if n_after:
        for i, c in enumerate(cols):
            nulls = stats[f"_null_{i}"] or 0
            # a column that is empty in all rows is a gap in the source or in the code
            severity = "WARN" if nulls == n_after else "INFO"
            add(
                "completeness",
                f"null_rate:{c}",
                "null_rate",
                nulls / n_after,
                None,
                severity,
                severity,
                "empty in all rows" if nulls == n_after else "",
            )

    # Cardinality (known-high-cardinality columns skipped)
    for i, c in enumerate(card_cols):
        add(
            "cardinality",
            f"distinct:{c}",
            "approx_distinct",
            float(stats[f"_distinct_{i}"]),
            None,
            "INFO",
            "INFO",
        )

    # Grain / duplicate-key check
    if key_cols:
        dup_n = repeated_keys(df_after, key_cols)
        if totals is not None:
            totals["duplicate_keys"] = dup_n
        grain_status = "WARN" if dup_n else "PASS"
        add(
            "grain",
            "duplicate_keys",
            "count",
            float(dup_n),
            0.0,
            grain_status,
            "WARN" if dup_n else "INFO",
            f"key_cols={key_cols}",
        )

    # Numeric behaviour
    for i, c in enumerate(numeric_cols):
        add(
            "numeric",
            f"zero_count:{c}",
            "count",
            float(stats[f"_zero_{i}"] or 0),
            None,
            "INFO",
            "INFO",
        )
        add(
            "numeric",
            f"negative_count:{c}",
            "count",
            float(stats[f"_negative_{i}"] or 0),
            None,
            "INFO",
            "INFO",
        )

    # Every boolean column with its count of true, and the text status columns
    for i, c in enumerate(bool_flag_cols):
        add(
            "dq",
            f"flag_true_count:{c}",
            "count",
            float(stats[f"_flag_{i}"] or 0),
            None,
            "INFO",
            "INFO",
        )
    status_cols = [c for c in flag_cols if dtypes.get(c) == "string"]
    for c, counts in status_value_counts(df_after, status_cols).items():
        details = ", ".join(f"{value}={count}" for value, count in counts)
        add("dq", f"value_counts:{c}", "count", None, None, "INFO", "INFO", details)

    # Source-specific checks the caller already computed -- never invented here
    if extra_checks:
        for name, value in extra_checks.items():
            numeric_value = (
                value
                if isinstance(value, (int, float)) and not isinstance(value, bool)
                else None
            )
            add(
                "transformation_specific",
                name,
                "value",
                numeric_value,
                None,
                "INFO",
                "INFO",
                str(value),
            )

    print(f"INSPECTED {full}: {len(rows)} check(s)")
    return _findings_markdown(rows)


# COMMAND ----------

# DBTITLE 1,Silver -- Write, inspect and export one table


def strict_faults(totals: dict, expected_rows: int | None = None) -> list[str]:
    """What is wrong with a written table: repeated keys, or a row count that is not
    the expected one."""
    faults = []
    if totals.get("duplicate_keys"):
        faults.append(f"{totals['duplicate_keys']} repeated key(s)")
    if expected_rows is not None and totals.get("rows") != expected_rows:
        faults.append(f"{totals.get('rows')} rows, expected {expected_rows}")
    return faults


def write_inspect_export(
    df: DataFrame,
    table: str,
    *,
    source: str,
    component: str,
    rid: str,
    findings: str,
    key_cols: list[str] | None = None,
    df_before: DataFrame | None = None,
    extra_checks=None,
    extra_blocks: list | None = None,
    writer=None,
    replace_where: str | None = None,
    link_method_counts: bool = False,
    section: str | None = None,
    skip_distinct: frozenset | None = None,
    strict: bool = False,
    expected_rows: int | None = None,
) -> DataFrame:
    """Write `df` as Silver table `table`, inspect what was written and export
    the findings section; returns the written table. One call replaces the
    write, inspect and export steps of a table.

    `writer` is `write_silver` (default) or `write_semantic`; `replace_where`
    needs `write_semantic`. `extra_checks` is a dict (a value may be a function
    of the written table) or a function of the written table that returns one. `link_method_counts` adds the counts of every
    `*_link_method` column. `findings` is the findings file (the ecosystem);
    `extra_blocks` are findings blocks the caller already built. `skip_distinct`
    names free-text and id columns without a distinct count. `strict` stops the run
    after the export when a key repeats or the table does not hold `expected_rows`."""
    write = writer or write_silver
    options = {"replace_where": replace_where} if replace_where else {}
    write(df, table, source=source, component=component, rid=rid, **options)
    full = f"{CATALOG}.{target_schema_for(table, source=source)}.{table}"
    written = spark.table(full)
    if replace_where:
        written = written.filter(replace_where)
    extra = extra_checks(written) if callable(extra_checks) else (extra_checks or {})
    checks = {
        name: (value(written) if callable(value) else value)
        for name, value in extra.items()
    }
    if link_method_counts:
        for column in written.columns:
            if column.endswith("_link_method"):
                counts = written.groupBy(column).count().collect()
                checks[f"{column}_counts"] = str(
                    {row[column]: row["count"] for row in counts}
                )
    totals: dict = {}
    blocks = inspect_table(
        written,
        table,
        source=findings,
        component=component,
        rid=rid,
        key_cols=key_cols,
        df_before=df_before,
        extra_checks=checks,
        skip_distinct=SEMANTIC_HIGH_CARDINALITY | (skip_distinct or frozenset()),
        totals=totals,
    )
    write_silver_findings(
        findings,
        f"{component.split('/')[-1]}__{table}",
        section or table,
        [*blocks, *(extra_blocks or [])],
    )
    if strict:
        faults = strict_faults(totals, expected_rows)
        if faults:
            flush_log_batch()  # the held rows are stored before the stop
            message = f"{full}: {'; '.join(faults)}"
            raise RuntimeError(message)
    return written


# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Configuration constants
# Registered target schema of every semantic structure (see the generator).
SEMANTIC_SCHEMA = "energy_silver"
PROJECT_TZ = "Europe/Berlin"

# Provenance columns shared by every semantic structure.
_PROVENANCE_HEAD = [("source_system", "string"), ("source_dataset", "string")]
_PROVENANCE_TAIL = [
    ("source_record_id", "string"),
    ("_silver_loaded_at", "timestamp"),
    ("_silver_run_id", "string"),
]

# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Source constants (weather, Honda, DWD products)
# DWD: per-table read metadata (quality column, native time window, own value
# columns). The tables share one merged Bronze table, so a part carries the empty
# value columns of the others; `values` names its own.
_CLOUD_LAYERS = [
    f"V_S{n}_{kind}" for n in range(1, 5) for kind in ("CS", "CSA", "HHS", "NS")
]
_MOISTURE = ["ABSF_STD", "VP_STD", "TF_STD", "P_STD", "TT_STD", "RF_STD", "TD_STD"]
_SOIL = ["V_TE002", "V_TE005", "V_TE010", "V_TE020", "V_TE050", "V_TE100"]
DWD_TABLES = {
    "dwd_air_temperature": {
        "qn": "QN_9",
        "time": "hourly",
        "values": ["TT_TU", "RF_TU"],
    },
    "dwd_moisture": {"qn": "QN_8", "time": "hourly", "values": _MOISTURE},
    "dwd_dew_point": {"qn": "QN_8", "time": "hourly", "values": ["TT", "TD"]},
    "dwd_pressure": {"qn": "QN_8", "time": "hourly", "values": ["P", "P0"]},
    "dwd_precipitation": {
        "qn": "QN_8",
        "time": "hourly",
        "values": ["R1", "RS_IND", "WRTR"],
    },
    "dwd_sun": {"qn": "QN_7", "time": "hourly", "values": ["SD_SO"]},
    "dwd_wind": {"qn": "QN_3", "time": "hourly", "values": ["F", "D"]},
    "dwd_wind_synop": {"qn": "QN_8", "time": "hourly", "values": ["FF", "DD"]},
    "dwd_extreme_wind": {"qn": "QN_8", "time": "hourly", "values": ["FX_911"]},
    "dwd_visibility": {"qn": "QN_8", "time": "hourly", "values": ["V_VV_I", "V_VV"]},
    "dwd_cloudiness": {"qn": "QN_8", "time": "hourly", "values": ["V_N_I", "V_N"]},
    "dwd_cloud_type": {
        "qn": "QN_8",
        "time": "hourly",
        "values": ["V_N", "V_N_I", *_CLOUD_LAYERS],
    },
    "dwd_weather_phenomena": {
        "qn": "QN_8",
        "time": "hourly",
        "values": ["WW", "WW_Text"],
    },
    "dwd_soil_temperature": {"qn": "QN_2", "time": "hourly", "values": _SOIL},
    "dwd_solar": {
        "qn": "QN_592",
        "time": "hourly_true_solar",
        "values": [
            "ATMO_LBERG",
            "FD_LBERG",
            "FG_LBERG",
            "SD_LBERG",
            "ZENIT",
            "MESS_DATUM_WOZ",
        ],
    },
}
METHOD_LABELS = {"P": "human_observation", "I": "instrument"}
HONDA_INTERVAL_SECONDS = {"1min": 60, "15min": 900, "1h": 3600}
EIGHTHS_TO_PERCENT = 12.5  # eighths (okta) -> percent
J_CM2_TO_W_M2 = 10000.0  # J/cm2 summed over an interval -> mean W/m2, / seconds

# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Structure parts shared by the time-series structures
# Place/time scaffolding shared by the observation structures. Grain =
# (source_system, place, observation_timestamp_utc, interval_seconds,
# interval_reference).
_PLACE_HEAD = [
    ("observation_key", "string"),
    ("location_key", "string"),
    ("source_location_id", "string"),
]
_TIME_COLUMNS = [
    ("observation_timestamp_native", "string"),
    ("time_basis", "string"),
    ("utc_offset_hours", "double"),
    ("observation_timestamp_utc", "timestamp"),
    ("observation_timestamp_project", "timestamp"),
    ("local_date", "date"),
    ("interval_seconds", "int"),
    ("interval_reference", "string"),
]
_TAIL = [("measurement_basis", "string"), *_PROVENANCE_HEAD, *_PROVENANCE_TAIL]


def _doubles(*names):
    return [(name, "double") for name in names]


def _texts(*names):
    return [(name, "string") for name in names]


def _booleans(*names):
    return [(name, "boolean") for name in names]


# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Structure -- weather_observation (wide: one row per station, instant, interval)
# One column group per weather family. Flags and quality columns carry the
# family name; every list of values is columns (alternate readings by source,
# cloud layers 1 to 4, wind statistics), never an array.
_CLOUD_LAYER_FIELDS = (
    ("genus_code", "string"),
    ("genus_text", "string"),
    ("base_height_m", "double"),
    ("cover_percent", "double"),
    ("cover_native_value", "double"),
    ("cover_native_unit", "string"),
)
WEATHER_FAMILY_MEASUREMENTS = {
    "temperature": [
        *_doubles(
            "air_temperature_degc",
            "dew_point_temperature_degc",
            "wet_bulb_temperature_degc",
            "air_temperature_moisture_degc",
        ),
        *_texts("air_temperature_moisture_quality_code"),
        *_doubles("air_temperature_dew_point_degc"),
        *_texts("air_temperature_dew_point_quality_code"),
        *_doubles("dew_point_temperature_moisture_degc"),
        *_texts("dew_point_temperature_moisture_quality_code"),
        *_booleans("dew_point_above_air_temperature"),
    ],
    "humidity": [
        *_doubles(
            "relative_humidity_percent",
            "absolute_humidity_g_per_m3",
            "vapour_pressure_hpa",
            "relative_humidity_moisture_percent",
        ),
        *_texts("relative_humidity_moisture_quality_code"),
        *_booleans("relative_humidity_above_100"),
    ],
    "pressure": [
        *_doubles("pressure_station_hpa", "pressure_station_native_value"),
        *_texts("pressure_station_native_unit"),
        *_doubles("pressure_station_moisture_hpa"),
        *_texts("pressure_station_moisture_quality_code"),
        *_doubles("pressure_sea_level_hpa", "pressure_sea_level_native_value"),
        *_texts("pressure_sea_level_native_unit"),
    ],
    "wind": [
        *_doubles(
            "wind_mean_speed_m_per_s",
            "wind_mean_direction_degrees",
        ),
        *_booleans("wind_mean_direction_variable"),
        *_doubles(
            "wind_instant_speed_m_per_s",
            "wind_instant_direction_degrees",
            "wind_max_gust_m_per_s",
            "wind_unspecified_speed_m_per_s",
            "wind_unspecified_direction_degrees",
            "wind_unspecified_gust_m_per_s",
        ),
    ],
    "precipitation": [
        *_doubles("precipitation_mm"),
        *_booleans("precipitation_occurred"),
        *_texts("precipitation_form_code", "precipitation_form_text"),
    ],
    "cloud": [
        *_doubles("cloud_cover_total_percent", "cloud_cover_total_native_value"),
        *_texts("cloud_cover_total_native_unit"),
        *_doubles(
            "cloud_cover_total_cloud_type_percent",
            "cloud_cover_total_cloud_type_native_value",
        ),
        *_texts(
            "cloud_cover_total_cloud_type_native_unit",
            "cloud_cover_total_cloud_type_quality_code",
        ),
        *_doubles("cloud_base_height_m"),
        *_texts("cloud_observation_method"),
        *[
            (f"cloud_layer_{number}_{field}", kind)
            for number in (1, 2, 3, 4)
            for field, kind in _CLOUD_LAYER_FIELDS
        ],
    ],
    "visibility": [
        *_doubles("visibility_m", "visibility_native_value"),
        *_texts("visibility_native_unit", "visibility_observation_method"),
    ],
    "present_weather": [*_texts("present_weather_code", "present_weather_text")],
    "soil_temperature": [
        *_doubles(
            *[f"soil_temperature_{depth}cm_degc" for depth in (2, 5, 10, 20, 50, 100)]
        )
    ],
    "solar_radiation": [
        *_doubles("global_radiation_w_per_m2", "global_radiation_native_value"),
        *_texts("global_radiation_native_unit"),
        *_doubles("diffuse_radiation_w_per_m2", "diffuse_radiation_native_value"),
        *_texts("diffuse_radiation_native_unit"),
    ],
    "longwave_radiation": [
        *_doubles(
            "longwave_downward_radiation_w_per_m2",
            "longwave_downward_radiation_native_value",
        ),
        *_texts("longwave_downward_radiation_native_unit"),
    ],
    "sunshine_duration": [*_doubles("sunshine_duration_minutes")],
    "solar_geometry": [*_doubles("solar_zenith_angle_degrees")],
    "uv_index": [*_doubles("uv_index")],
}
WEATHER_FAMILIES = list(WEATHER_FAMILY_MEASUREMENTS)
# Data-quality flags of every family; a flag a source does not check stays NULL.
WEATHER_FLAG_NAMES = ("key_conflict_resolved", "qn_missing")
# The families with a stuck-reading check (the Honda site sensors).
STUCK_READING_FAMILIES = ("temperature", "solar_radiation")


def weather_flag_names(family: str) -> tuple:
    """The flag names of one family, without the family prefix."""
    checked = family in STUCK_READING_FAMILIES
    return (*WEATHER_FLAG_NAMES, "stuck_reading") if checked else WEATHER_FLAG_NAMES


def _weather_family_block(family: str) -> list:
    return [
        *WEATHER_FAMILY_MEASUREMENTS[family],
        (f"{family}_quality_code", "string"),
        (f"{family}_quality_label", "string"),
        (f"{family}_source_dataset", "string"),
        *[(f"{family}_{flag}", "boolean") for flag in weather_flag_names(family)],
    ]


WEATHER_OBSERVATION_CONTEXT = [
    *_PLACE_HEAD,
    *_TIME_COLUMNS,
    ("true_solar_time_native", "string"),
    ("measurement_basis", "string"),
    ("source_system", "string"),
]
WEATHER_OBSERVATION_COLUMNS = [
    *WEATHER_OBSERVATION_CONTEXT,
    *[
        column
        for family in WEATHER_FAMILIES
        for column in _weather_family_block(family)
    ],
    *_PROVENANCE_TAIL,
]

WEATHER_GRAIN = [
    "source_system",
    "location_key",
    "observation_timestamp_utc",
    "interval_seconds",
    "interval_reference",
]

# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Structures -- weather daily, location, station periods, gaps
WEATHER_DAILY_COLUMNS = [
    ("daily_key", "string"),
    ("location_key", "string"),
    ("source_location_id", "string"),
    ("local_date", "date"),
    ("variable", "string"),
    ("statistic", "string"),
    ("level", "string"),
    ("is_primary", "boolean"),
    ("date_native", "string"),
    ("time_basis", "string"),
    ("value_native", "double"),
    ("unit_native", "string"),
    ("value", "double"),
    ("unit", "string"),
    ("value_origin", "string"),
    ("derivation_rule", "string"),
    # hours of the local day with a value, and the hours that the day has
    ("observation_count", "int"),
    ("expected_observation_count", "int"),
    ("is_incomplete_day", "boolean"),
    ("measurement_basis", "string"),
    *_PROVENANCE_HEAD,
    ("source_column", "string"),
    *_PROVENANCE_TAIL,
]

WEATHER_LOCATION_COLUMNS = [
    ("location_key", "string"),
    ("source_location_id", "string"),
    ("location_role", "string"),
    ("name", "string"),
    ("latitude", "double"),
    ("longitude", "double"),
    ("elevation_m", "double"),
    ("continent", "string"),
    ("country_code", "string"),
    ("region", "string"),
    ("city", "string"),
    ("official_municipality_key", "string"),
    ("official_municipality_key_level", "string"),
    ("geography_basis", "string"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]

# One row per station period. `period_kind`: location (coordinates), name (name
# history), instrument, parameter (parameter period). Several rows can share a
# start date (relocations), so record_ordinal keeps them apart; every row keeps
# its own validity window.
WEATHER_STATION_PERIOD_COLUMNS = [
    ("period_kind", "string"),
    ("location_key", "string"),
    ("source_location_id", "string"),
    ("valid_from", "date"),
    ("valid_to", "date"),
    ("record_ordinal", "int"),
    ("name", "string"),
    ("latitude", "double"),
    ("longitude", "double"),
    ("elevation_m", "double"),
    ("coordinate_outside_germany_bounding_box", "boolean"),
    *_texts("parameter_category"),
    *_doubles("sensor_height_m"),
    *_texts(
        "device_type",
        "measurement_method",
        "parameter_source_code",
        "parameter_description_de",
        "parameter_unit",
        "parameter_data_source",
        "parameter_extra_info",
        "parameter_special_notes",
        "parameter_reference",
    ),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]
WEATHER_MISSING_VALUE_PERIOD_COLUMNS = [
    ("location_key", "string"),
    ("source_location_id", "string"),
    ("name", "string"),
    ("parameter_source_code", "string"),
    ("gap_start_timestamp", "timestamp"),
    ("gap_end_timestamp", "timestamp"),
    ("record_ordinal", "int"),
    ("missing_value_count", "bigint"),
    ("gap_description", "string"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]
WEATHER_MISSINGNESS_RECONCILIATION_COLUMNS = [
    ("location_key", "string"),
    ("source_location_id", "string"),
    ("parameter_source_code", "string"),
    ("reconciliation_status", "string"),
    ("observed_count", "bigint"),
    ("time_span_start_utc", "timestamp"),
    ("time_span_end_utc", "timestamp"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]

# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Structures -- code lists and register links
# MaStR code lists and the DWD parameter catalog in one structure, keyed by
# (catalog_kind, code_id); katalog values point at their category through
# parent_id. The unit, description and vintage columns are filled for the DWD
# parameter rows only.
REFERENCE_CODE_LIST_COLUMNS = [
    ("catalog_kind", "string"),
    ("code_id", "string"),
    ("parent_id", "string"),
    ("label", "string"),
    ("unit", "string"),
    ("description_de", "string"),
    ("catalog_vintage", "string"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]

# Every MaStR link as one typed relationship structure; the two flags say
# whether the parent and the linked id exist in their own structure.
REGISTER_LINK_COLUMNS = [
    ("relationship_type", "string"),
    ("parent_type", "string"),
    ("parent_id", "string"),
    ("linked_type", "string"),
    ("linked_id", "string"),
    *_booleans("parent_resolved", "linked_resolved"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]
# Structure -> the column that register_link ids refer to.
REGISTER_LINK_ID_COLUMN = {
    "generation_unit": "unit_id",
    "support_registration": "support_registration_id",
    "unit_authorisation": "source_record_id",
    "unit_repowering": "source_record_id",
    "grid_location": "source_record_id",
    "grid_connection_point": "source_record_id",
    "market_actor": "source_record_id",
    "storage_plant": "source_record_id",
    "reference_code_list": "code_id",
}

# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Structure -- commerce events (REES46 and GA4 in one grain: one row per event)
_EVENT_TIME = [
    ("event_timestamp_native", "string"),
    ("event_timestamp_utc", "timestamp"),
    ("event_timestamp_project", "timestamp"),
    # the Europe/Berlin day and the UTC day of the event
    ("local_date", "date"),
    ("utc_date", "date"),
]
# GA4 event context besides the country (REES46 has none of it); a session or user
# takes the first value of its events.
GA4_CONTEXT = (
    "geo_region",
    "geo_city",
    "platform",
    "device_category",
    "device_operating_system",
    "device_browser",
    "traffic_source",
    "traffic_medium",
    "traffic_campaign",
)
COMMERCE_EVENT_COLUMNS = [
    ("event_key", "string"),
    ("event_date_native", "string"),
    *_EVENT_TIME,
    *_texts("event_type", "event_name", "user_id", "user_session", "product_id"),
    *_texts("category_id", "category_code", "category_l1", "category_l2"),
    *_texts("category_l3", "brand"),
    *_doubles("price"),
    *_booleans("currency_unknown"),
    *_texts("user_pseudo_id"),
    ("session_id", "bigint"),
    ("session_number", "bigint"),
    *_texts(
        "page_location",
        "page_title",
        "search_term",
        "unique_search_term",
        "geo_country",
        "transaction_id",
    ),
    *_texts(*GA4_CONTEXT),
    *_doubles("purchase_revenue", "tax_value", "shipping_value", "refund_value"),
    ("unique_items", "bigint"),
    ("total_item_quantity", "bigint"),
    *_booleans(
        "key_conflict_resolved", "bot_burst_suspected", "category_code_ambiguous"
    ),
    ("measurement_basis", "string"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]
# item_id is a campaign id on promotion events, a product id otherwise.
GA4_EVENT_ITEM_COLUMNS = [
    ("event_key", "string"),
    ("item_ordinal", "int"),
    ("event_name", "string"),
    ("event_timestamp_utc", "timestamp"),
    ("user_pseudo_id", "string"),
    ("item_context", "string"),
    ("item_id", "string"),
    ("item_name", "string"),
    ("item_category", "string"),
    ("price", "double"),
    ("quantity", "bigint"),
    ("item_revenue", "double"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]

# REES46 event types and GA4 event names (the closed vocabulary of the two
# sources): one count column per name in the session, user and product tables.
COMMERCE_EVENT_NAMES = (
    "view",
    "cart",
    "purchase",
    "view_item",
    "view_promotion",
    "add_to_cart",
    "begin_checkout",
    "select_item",
    "view_search_results",
    "add_shipping_info",
    "add_payment_info",
    "select_promotion",
    "view_item_list",
)
_EVENT_NAME_COUNTS = [
    (f"{name}_event_count", "bigint") for name in COMMERCE_EVENT_NAMES
]
_FIRST_LAST = [("first_event_utc", "timestamp"), ("last_event_utc", "timestamp")]
COMMERCE_SESSION_COLUMNS = [
    ("session_key", "string"),
    ("user_key", "string"),
    ("source_user_id", "string"),
    ("source_session_id", "string"),
    ("session_number", "bigint"),
    *_FIRST_LAST,
    ("local_date", "date"),
    ("utc_date", "date"),
    ("event_count", "bigint"),
    *_EVENT_NAME_COUNTS,
    ("distinct_product_count", "bigint"),
    ("distinct_category_count", "bigint"),
    ("distinct_price_count", "bigint"),
    ("transaction_count", "bigint"),
    ("revenue", "double"),
    ("duration_seconds", "double"),
    ("start_hour", "int"),
    ("start_weekday", "int"),
    ("seconds_to_first_cart", "double"),
    ("mean_event_gap_seconds", "double"),
    *_booleans("currency_unknown", "bot_burst_suspected"),
    ("geo_country", "string"),
    *_texts(*GA4_CONTEXT),
    ("measurement_basis", "string"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]
COMMERCE_USER_COLUMNS = [
    ("user_key", "string"),
    ("source_user_id", "string"),
    *_FIRST_LAST,
    ("session_count", "bigint"),
    ("event_count", "bigint"),
    *_EVENT_NAME_COUNTS,
    ("distinct_product_count", "bigint"),
    ("transaction_count", "bigint"),
    ("revenue", "double"),
    ("days_active", "bigint"),
    ("mean_session_gap_hours", "double"),
    ("days_before_data_end", "double"),
    *_booleans("currency_unknown"),
    ("geo_country", "string"),
    *_texts(*GA4_CONTEXT),
    ("measurement_basis", "string"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]
# REES46 products from the events; GA4 products from the event items.
COMMERCE_PRODUCT_COLUMNS = [
    ("product_key", "string"),
    ("source_product_id", "string"),
    *_texts("category_id", "category_code", "category_l1", "category_l2"),
    *_texts("category_l3", "brand", "item_name", "item_category"),
    *_FIRST_LAST,
    ("event_count", "bigint"),
    *_EVENT_NAME_COUNTS,
    ("distinct_user_count", "bigint"),
    *_doubles("minimum_price", "maximum_price", "mean_price"),
    ("total_quantity", "bigint"),
    ("revenue", "double"),
    *_doubles(
        "view_to_cart_rate",
        "cart_to_purchase_rate",
        "price_relative_to_category_median",
    ),
    *_booleans("currency_unknown"),
    ("measurement_basis", "string"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]
# Eurostat retail trade volume index: one row per month and series.
RETAIL_TRADE_INDEX_COLUMNS = [
    ("observation_month", "date"),
    *_texts("indicator_code", "activity_code", "adjustment_code", "unit_code"),
    ("country_code", "string"),
    ("index_value", "double"),
    ("observation_flag", "string"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]

# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Structures -- energy observation (wide) and energy component (rows)
# Energy: a place is a site (location_key) or a market area (market_area_code,
# never a geography). Sign is always native.
_ENERGY_HEAD = [*_PLACE_HEAD, ("market_area_code", "string")]
ENERGY_GRAIN = [*WEATHER_GRAIN[:2], "market_area_code", *WEATHER_GRAIN[2:]]

# Market-area vocabulary (SMARD region, redispatch TSO).
MARKET_AREA_CODES = {
    "DE-LU": "de_lu",
    "50Hertz": "fifty_hertz",
    "Amprion": "amprion",
    "TenneT": "tennet_de",
    "TenneT DE": "tennet_de",
    "TransnetBW": "transnetbw",
    "PSE": "pse_poland",
}
MARKET_AREA_VALUES = tuple(dict.fromkeys(MARKET_AREA_CODES.values()))
# Day-ahead prices of the neighbour zones (SMARD filters 252 to 262, 4170, 4996,
# 4997, 5078): metric -> market area of the price.
NEIGHBOUR_PRICES = {
    "price_denmark_1": "dk1",
    "price_denmark_2": "dk2",
    "price_france": "fr",
    "price_italy_north": "it_north",
    "price_netherlands": "nl",
    "price_poland": "pl",
    "price_zone_258": "smard_zone_258",
    "price_switzerland": "ch",
    "price_slovenia": "si",
    "price_czechia": "cz",
    "price_hungary": "hu",
    "price_austria": "at",
    "price_belgium": "be",
    "price_norway_2": "no2",
    "price_neighbours_average": "neighbours_average",
}

# Cumulative register state (kWh) plus its derived forward increment.
HONDA_METER_CHANNELS = {
    "electricity_total": ("electricity", "total"),
    "electricity_solar_photovoltaic": ("electricity", "PV"),
    "electricity_combined_heat_and_power": ("electricity", "CHP"),
    "heating_total": ("heating", "total"),
    "heating_combined_heat_and_power_heat": ("heating", "CHP_heat"),
    "heating_combined_heat_and_power_electricity": ("heating", "CHP_elec"),
    "cooling_total": ("cooling", "total"),
    "cooling_electricity": ("cooling", "cool_elec"),
}
THERMAL_COLUMNS = (
    "heating_total_w",
    "heating_combined_heat_and_power_heat_w",
    "cooling_total_w",
)
PRICE_COLUMN = "price_eur_per_mwh"
METER_COLUMNS = [f"{channel}_kwh" for channel in HONDA_METER_CHANNELS]
# Flag columns of energy_observation: five-sigma outlier and stuck reading per
# thermal channel, outlier for the price, four checks per meter register. The
# five-sigma column of a cumulative register stays NULL (no such check).
ENERGY_FLAG_COLUMNS = [
    f"{PRICE_COLUMN}_outlier_five_sigma",
    *[
        f"{column}_{check}"
        for column in THERMAL_COLUMNS
        for check in ("outlier_five_sigma", "stuck_reading")
    ],
    *[
        name
        for channel in HONDA_METER_CHANNELS
        for name in (
            f"{channel}_kwh_outlier_five_sigma",
            f"{channel}_kwh_stuck_reading",
            f"{channel}_kwh_magnitude_decrease",
            f"{channel}_increment_kwh_spans_gap",
        )
    ],
]
ENERGY_OBSERVATION_COLUMNS = [
    *_ENERGY_HEAD,
    *_TIME_COLUMNS,
    *_doubles(PRICE_COLUMN, *THERMAL_COLUMNS),
    # the SMARD balancing energy price of the quarter-hour
    ("balancing_price_eur_per_mwh", "double"),
    *[
        column
        for channel in HONDA_METER_CHANNELS
        for column in (
            (f"{channel}_kwh", "double"),
            (f"{channel}_increment_kwh", "double"),
        )
    ],
    ("increment_derivation_rule", "string"),
    ("sign_convention", "string"),
    *_booleans(*ENERGY_FLAG_COLUMNS),
    *_TAIL,
]

# One row per component of an energy balance or forecast at a place and window.
ENERGY_COMPONENT_COLUMNS = [
    *_ENERGY_HEAD,
    *_TIME_COLUMNS,
    *_texts("component_group", "component_kind", "forecast_scope", "carrier_code"),
    *_texts("carrier_key", "native_label"),
    *_doubles("energy_mwh", "power_w"),
    *_texts("semantic_status", "semantic_issue_ref", "source_series"),
    *_texts("source_filter_id"),
    # the neighbour of a cross-border exchange, and the licence text a source gives
    *_texts("counterpart_area_code", "source_license"),
    *_booleans("is_outlier_five_sigma", "is_stuck_reading"),
    ("sign_convention", "string"),
    *_TAIL,
]

# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Structures -- grid events, plant sample, device snapshot
# One row per measure: an event with a start and an end, not a window grain.
GRID_INTERVENTION_EVENT_COLUMNS = [
    ("event_key", "string"),
    ("event_start_native", "string"),
    ("event_end_native", "string"),
    ("time_basis", "string"),
    ("event_start_utc", "timestamp"),
    ("event_end_utc", "timestamp"),
    ("event_start_project", "timestamp"),
    ("event_end_project", "timestamp"),
    ("duration_hours", "double"),
    ("reason_native", "string"),
    ("reason", "string"),
    ("direction_native", "string"),
    ("direction", "string"),
    ("mean_power_mw", "double"),
    ("max_power_mw", "double"),
    ("energy_mwh", "double"),
    ("instructing_transmission_system_operator_native", "string"),
    ("instructing_market_area_code", "string"),
    ("requesting_transmission_system_operator_native", "string"),
    *[(f"requested_by_{area}", "boolean") for area in MARKET_AREA_VALUES],
    ("affected_asset_text", "string"),
    ("affected_unit_match_name", "string"),
    ("affected_unit_match_confidence", "string"),
    ("primary_energy_type_native", "string"),
    ("primary_energy_type", "string"),
    ("carrier_key", "string"),
    *_booleans(
        "negative_duration",
        "mean_power_above_maximum_power",
        "energy_differs_from_power_times_duration",
    ),
    ("measurement_basis", "string"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]

# No time, no key: one row per documented source row.
PLANT_OPERATING_SAMPLE_COLUMNS = [
    ("sample_key", "string"),
    ("ambient_temperature_degc", "double"),
    ("exhaust_vacuum_cm_of_mercury", "double"),
    ("ambient_pressure_mbar", "double"),
    ("relative_humidity_percent", "double"),
    ("net_electrical_output_mw", "double"),
    ("repeat_index", "int"),
    *_booleans("exact_repeat", "relative_humidity_above_100"),
    ("measurement_basis", "string"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]

DEVICE_TELEMETRY_SNAPSHOT_COLUMNS = [
    ("device_key", "string"),
    ("source_device_id", "string"),
    ("device_name", "string"),
    # a hash of the source address, never the address
    ("ip_address_hash", "string"),
    ("latitude", "double"),
    ("longitude", "double"),
    ("country_code", "string"),
    ("country_code_alpha3", "string"),
    ("country_name", "string"),
    ("observation_timestamp_native", "string"),
    ("observation_timestamp_utc", "timestamp"),
    ("temperature_degc", "double"),
    ("humidity_percent", "double"),
    ("co2_level", "double"),
    ("battery_level", "double"),
    ("lcd_label", "string"),
    ("data_origin", "string"),
    ("measurement_basis", "string"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]

# Every carrier value of the energy tables with its carrier key; `match_basis`
# is `authored` for a listed synonym, else `exact`.
ENERGY_CARRIER_MAP_COLUMNS = [
    *_texts("source_vocabulary", "source_value", "carrier_key", "match_basis"),
    ("row_count", "bigint"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]
# The nearest DWD weather station of a generation unit (one row per unit).
UNIT_WEATHER_STATION_LINK_COLUMNS = [
    *_texts("unit_type", "unit_id", "weather_station_key", "link_basis"),
    ("distance_km", "double"),
    *_booleans("station_is_far", "station_without_observations"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]
# The day-ahead price of one market zone and local day: the mean of the hourly
# prices and the share of the day that the prices cover.
MARKET_ZONE_PRICE_DAILY_COLUMNS = [
    *_texts("zone_price_key", "market_area_code", "source_zone_key"),
    ("local_date", "date"),
    ("interval_reference", "string"),
    ("price_eur_per_mwh", "double"),
    ("price_coverage", "double"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]

# COMMAND ----------

# DBTITLE 1,Commerce Silver -- Structures -- experiments and region statistics
# One row per customer of the e-mail experiment (the source has no customer id).
EMAIL_EXPERIMENT_CUSTOMER_COLUMNS = [
    ("customer_key", "string"),
    ("customer_ordinal", "int"),
    ("months_since_last_purchase", "int"),
    ("past_year_spend_segment", "string"),
    ("past_year_spend_usd", "double"),
    *_booleans("bought_mens_merchandise", "bought_womens_merchandise"),
    *_texts("area_type_native", "area_type"),
    *_booleans("is_new_customer"),
    *_texts("purchase_channel", "email_segment", "treatment_group"),
    *_booleans("visited_after_email", "purchased_after_email"),
    ("spend_after_email_usd", "double"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]
# One row per experiment, variant, metric and time since the start.
PRODUCT_EXPERIMENT_RESULT_COLUMNS = [
    *_texts("experiment_id", "variant_id", "metric_id"),
    ("time_since_start_days", "double"),
    *_doubles(
        "control_count",
        "treatment_count",
        "control_mean",
        "treatment_mean",
        "control_variance",
        "treatment_variance",
        "mean_difference",
        "relative_mean_difference",
        "standardized_effect_size",
        "difference_standard_error",
        "difference_confidence_lower",
        "difference_confidence_upper",
    ),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]
# One row per region, year, indicator and unit (Eurostat regional accounts).
REGION_STATISTIC_COLUMNS = [
    *_texts("indicator", "region_code", "region_level", "country_code"),
    ("year", "int"),
    ("unit_code", "string"),
    ("value", "double"),
    ("observation_flag", "string"),
    ("is_provisional", "boolean"),
    ("source_updated_native", "string"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]

# COMMAND ----------

# DBTITLE 1,Literature Silver -- Structures -- works and their links
# The themes of the OpenAlex search of `sources.yml`: theme -> groups of terms. A work
# has the theme when its title or abstract holds a term of every group. The words are
# stems, as in the search (`pric` finds price, prices and pricing).
LITERATURE_SEARCH_THEMES = {
    "electricity_price": [["electricity pric"]],
    "day_ahead_electricity_market": [["day-ahead electricity market"]],
    "rooftop_solar_adoption": [["rooftop solar adopt"]],
    "residential_photovoltaic": [["residential photovolta"]],
    "home_battery_storage": [["home battery storage"]],
    "uplift_modeling": [["uplift model"]],
    "online_controlled_experiments": [["online controlled experiment"]],
    "last_mile_delivery": [["last-mile deliver"]],
    "adverse_event_disproportionality": [["faers disproportional"]],
    "weather_and_retail_demand": [["weather"], ["retail"], ["demand"]],
    "loss_aversion_and_price": [["loss avers"], ["pric"]],
    "delivery_delay_and_weather": [["deliver"], ["delay"], ["weather"]],
    "customer_journey_in_online_shopping": [
        ["customer journey"],
        ["ecommerce", "online shopping", "e-commerce"],
    ],
    "household_solar_adoption": [["solar"], ["adopt"], ["household"]],
    "electricity_price_and_demand_response": [
        ["electricity pric"],
        ["demand respon"],
    ],
}
LITERATURE_STRUCTURES = {
    "literature_work": [
        *_texts("work_id", "doi", "title", "abstract", "language", "journal_name"),
        ("publication_year", "int"),
        ("cited_by_count", "bigint"),
        ("author_count", "int"),
        ("topic_count", "int"),
        ("reference_count", "int"),
        ("search_theme_count", "int"),
        ("citations_per_year", "double"),
        ("citations_from_collection_count", "bigint"),
        ("abstract_length", "int"),
        *_PROVENANCE_HEAD,
        *_PROVENANCE_TAIL,
    ],
    # one row per author, topic, referenced work or search theme of a work
    "literature_work_link": [
        *_texts("work_id", "link_type"),
        ("link_ordinal", "int"),
        *_texts("linked_id", "linked_name"),
        ("linked_work_is_in_collection", "boolean"),
        *_PROVENANCE_HEAD,
        *_PROVENANCE_TAIL,
    ],
}

# COMMAND ----------

# DBTITLE 1,Logistics Silver -- Structures -- marketplace orders
MARKETPLACE_ORDER_COLUMNS = [
    *_texts("order_id", "customer_id", "customer_unique_id"),
    *_texts("customer_postal_code_prefix", "customer_city", "customer_state_code"),
    ("order_status", "string"),
    # the source gives local wall-clock times without a time zone
    *[
        (f"{event}_timestamp_local", "timestamp")
        for event in (
            "purchase",
            "payment_approved",
            "handed_to_carrier",
            "delivered_to_customer",
        )
    ],
    ("estimated_delivery_date", "date"),
    ("purchase_to_delivery_days", "double"),
    ("is_delivered_late", "boolean"),
    ("purchase_to_approval_hours", "double"),
    *_doubles("approval_to_handover_days", "handover_to_delivery_days"),
    # negative: delivered before the estimated date
    ("days_after_estimated_delivery", "int"),
    # sums over the items, payments and reviews of the order
    ("item_count", "int"),
    *_doubles("item_price_total", "item_freight_total", "order_value"),
    *_doubles("freight_share", "payment_value_total"),
    ("currency_code", "string"),
    ("mean_review_score", "double"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]
# `detail_type`: item (with its product and seller), payment or review.
MARKETPLACE_ORDER_DETAIL_COLUMNS = [
    *_texts("detail_key", "order_id", "detail_type", "detail_id"),
    *_texts("product_id", "product_category_native", "product_category"),
    ("product_name_length", "int"),
    ("product_description_length", "int"),
    ("product_photo_count", "int"),
    *_doubles(
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
        "product_volume_cubic_cm",
    ),
    *_texts("seller_id", "seller_postal_code_prefix", "seller_city"),
    ("seller_state_code", "string"),
    ("shipping_limit_timestamp_local", "timestamp"),
    *_doubles("item_price", "item_freight_value", "item_freight_share"),
    # between the median points of the two postal code prefixes
    ("seller_to_customer_distance_km", "double"),
    ("payment_type", "string"),
    ("payment_installment_count", "int"),
    ("payment_value", "double"),
    ("currency_code", "string"),
    ("review_score", "int"),
    *_texts("review_comment_title", "review_comment_message"),
    ("review_creation_date", "date"),
    ("review_answer_timestamp_local", "timestamp"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]

# COMMAND ----------

# DBTITLE 1,Logistics Silver -- Structures -- places, roads, parcel tasks, positions
WEEKDAYS = (
    "monday",
    "tuesday",
    "wednesday",
    "thursday",
    "friday",
    "saturday",
    "sunday",
)
# StaDa flag -> Silver column (the source writes True and False).
STATION_FLAGS = {
    "hasParking": "has_parking",
    "hasBicycleParking": "has_bicycle_parking",
    "hasLocalPublicTransport": "has_local_public_transport",
    "hasPublicFacilities": "has_public_facilities",
    "hasLockerSystem": "has_locker_system",
    "hasTaxiRank": "has_taxi_rank",
    "hasTravelNecessities": "has_travel_necessities",
    "hasWiFi": "has_wireless_network",
    "hasTravelCenter": "has_travel_center",
    "hasRailwayMission": "has_railway_mission",
    "hasDBLounge": "has_lounge",
    "hasLostAndFound": "has_lost_and_found",
    "hasCarRental": "has_car_rental",
    "eva_is_main": "is_main_railway_station_number",
    "mobilityServiceStaff_staffOnSite": "mobility_staff_is_on_site",
    "mobilityServiceStaff_serviceOnBehalf": "mobility_service_is_on_behalf",
}
# StaDa text -> Silver column.
STATION_TEXTS = {
    "number": "station_number",
    "ifopt": "stop_point_identifier",
    "category": "station_category",
    "priceCategory": "station_price_category",
    "hasSteplessAccess": "stepless_access",
    "hasMobilityService": "mobility_service",
    "federalStateCode": "region_code",
    "regionalbereich_number": "regional_division_number",
    "regionalbereich_name": "regional_division_name",
    "regionalbereich_shortName": "regional_division_short_name",
    "aufgabentraeger_shortName": "transport_authority_short_name",
    "aufgabentraeger_name": "transport_authority_name",
    "mobilityServiceStaff_meetingPoint": "mobility_staff_meeting_point",
    "timeTableOffice_email": "timetable_office_email",
    "timeTableOffice_name": "timetable_office_name",
    "szentrale_number": "service_center_number",
    "szentrale_publicPhoneNumber": "service_center_phone_number",
    "szentrale_name": "service_center_name",
    "stationManagement_number": "station_management_number",
    "stationManagement_name": "station_management_name",
    "productLine_productLine": "station_product_line",
    "productLine_segment": "station_product_segment",
    "DBinformation_floorType": "information_desk_floor",
    "DBinformation_location": "information_desk_location",
    "localizedNames_dsb": "name_lower_sorbian",
    "localizedNames_hsb": "name_upper_sorbian",
    "localizedNames_frr": "name_north_frisian",
    "localizedNames_dan": "name_danish",
    "localizedNames_nds": "name_low_german",
    "wirelessLan_product": "wireless_network_product",
}
# Opening hours: Silver prefix -> (StaDa prefix, StaDa day suffix, days). A cell holds
# one window, `06:00-22:00`.
STATION_HOURS = {
    "local_staff_hours": (
        "localServiceStaff_availability",
        "",
        (*WEEKDAYS, "holiday"),
    ),
    "mobility_staff_first_hours": (
        "mobilityServiceStaff_availability",
        "1",
        WEEKDAYS,
    ),
    "mobility_staff_second_hours": (
        "mobilityServiceStaff_availability",
        "2",
        WEEKDAYS,
    ),
    "information_desk_hours": (
        "DBinformation_availability",
        "",
        (*WEEKDAYS, "holiday"),
    ),
}
# `place_type`: railway_station, inland_freight_hub or postal_code_area.
LOGISTICS_PLACE_COLUMNS = [
    *_texts("place_key", "place_type", "source_place_id", "name"),
    *_doubles("latitude", "longitude"),
    *_texts("country_code", "country_name", "continent_name"),
    *_texts("region_name", "city", "postal_code", "street_address"),
    ("official_municipality_key", "string"),
    # inland freight hubs
    ("hub_rank", "int"),
    ("un_location_code", "string"),
    ("annual_container_volume_teu", "double"),
    ("annual_growth_percent", "double"),
    *_texts("operator_name", "website"),
    # postal code areas: the source points behind the median coordinate
    ("source_point_count", "bigint"),
    # railway stations
    ("railway_station_number", "string"),
    ("operating_point_code", "string"),
    ("primary_location_code", "string"),
    ("operating_point_count", "int"),
    *_texts(*STATION_TEXTS.values()),
    *_booleans(*STATION_FLAGS.values()),
    *_doubles("information_desk_latitude", "information_desk_longitude"),
    ("wireless_access_point_count", "int"),
    ("wireless_network_installation_date", "date"),
    *[
        (f"{prefix}_{day}", "string")
        for prefix, (_, _, days) in STATION_HOURS.items()
        for day in days
    ],
    # open hours from Monday to Sunday, without the holiday window
    *_doubles(*[f"{prefix}_per_week" for prefix in STATION_HOURS]),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]
ROAD_SEGMENT_COLUMNS = [
    *_texts("road_segment_id", "road_class_code", "road_class", "name"),
    *_texts("road_reference", "direction_code"),
    ("maximum_speed_km_per_h", "double"),
    ("layer", "int"),
    *_booleans("is_bridge", "is_tunnel"),
    *_texts("city", "city_native"),
    # a line in Web Mercator metres; the start point also in degrees
    *_texts("geometry_wkt", "coordinate_reference_system"),
    ("point_count", "int"),
    ("length_m", "double"),
    *_doubles("start_latitude", "start_longitude"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]
# `task_type`: delivery or pickup. The source gives month, day and time without a
# year, so the times stay text. The five-city files give projected coordinates of an
# undocumented system (`projected_*`), the city files give degrees.
_TASK_POINTS = ("task", "acceptance", "completion")
# distance name -> its two points; `_km` from degrees, `_projected` in source units
TASK_DISTANCES = {
    "acceptance_to_task_distance": ("acceptance", "task"),
    "acceptance_to_completion_distance": ("acceptance", "completion"),
    "completion_to_task_distance": ("completion", "task"),
}
PARCEL_TASK_COLUMNS = [
    *_texts("task_key", "task_type", "order_id", "city", "city_native"),
    *_texts("region_id", "depot_id", "courier_id"),
    *_texts("area_of_interest_id", "area_of_interest_type"),
    *_texts("month_day_native", "accept_time_native", "accept_position_time_native"),
    *_texts("window_start_time_native", "window_end_time_native"),
    *_texts("completion_time_native", "completion_position_time_native"),
    ("accept_to_completion_minutes", "double"),
    ("is_completed_after_window", "boolean"),
    ("accept_hour", "int"),
    ("window_length_minutes", "double"),
    # negative: completed before the end of the window
    ("minutes_after_window_end", "double"),
    *_doubles(*[f"{name}_km" for name in TASK_DISTANCES]),
    *_doubles(*[f"{name}_projected" for name in TASK_DISTANCES]),
    *[
        (f"{point}_{axis}", "double")
        for point in _TASK_POINTS
        for axis in ("latitude", "longitude")
    ],
    *[
        (f"{point}_projected_{axis}", "double")
        for point in _TASK_POINTS
        for axis in ("x", "y")
    ],
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]
# `track_type`: courier or inland_vessel. Coordinates are metres of a projected or
# relative system of the source, never degrees.
TRACKED_POSITION_COLUMNS = [
    *_texts("position_key", "track_type", "tracked_object_id", "track_id"),
    *_texts("record_role", "position_time_native"),
    ("position_timestamp_utc", "timestamp"),
    ("month_day_native", "string"),
    *_doubles("projected_x", "projected_y"),
    *_doubles("speed_over_ground_native", "course_over_ground_degrees"),
    *_doubles("rate_of_turn_native", "seconds_to_source_message"),
    # from the previous position of the same track, in units of the source system
    *_doubles("seconds_since_previous_position"),
    *_doubles("distance_since_previous_position", "speed_since_previous_position"),
    ("has_gap_before", "boolean"),
    *_texts("water_area_type", "measurement_site", "data_split"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]

# COMMAND ----------

# DBTITLE 1,Logistics Silver -- Structures -- train stops and their messages
# The source times are German local time; `has_repeated_hour_time` marks a row with a
# time of the repeated autumn hour (its first instant is stored).
TRAIN_STOP_COLUMNS = [
    *_texts("train_stop_id", "railway_station_number", "station_name"),
    *_texts("station_name_native", "train_type", "train_number", "line_number"),
    ("final_destination_station_name", "string"),
    ("train_ride_id", "string"),
    ("stop_number_on_ride", "int"),
    ("event_timestamp_utc", "timestamp"),
    ("local_date", "date"),
    ("arrival_planned_timestamp_utc", "timestamp"),
    ("arrival_changed_timestamp_utc", "timestamp"),
    ("departure_planned_timestamp_utc", "timestamp"),
    ("departure_changed_timestamp_utc", "timestamp"),
    ("delay_minutes", "int"),
    # changed minus planned time; the change is the departure minus the arrival delay
    *_doubles("arrival_delay_minutes", "departure_delay_minutes"),
    ("delay_change_minutes", "double"),
    *_doubles("planned_stop_minutes", "changed_stop_minutes"),
    # German local time of the planned event; weekday 1 = Monday
    ("planned_hour", "int"),
    ("planned_weekday", "int"),
    # the place of the station in `logistics_place`
    ("place_key", "string"),
    *_booleans(
        "arrival_is_canceled",
        "departure_is_canceled",
        "is_additional_stop",
        "is_replacement_train",
        "has_plan_record",
        "has_repeated_hour_time",
    ),
    *_texts("replaced_train_type", "replaced_train_number"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]


def _stop_event_columns(event: str) -> list:
    """The columns of one side (arrival or departure) of a train message. A path is
    its first and last station and its station count."""
    return [
        (f"{event}_planned_timestamp_utc", "timestamp"),
        (f"{event}_changed_timestamp_utc", "timestamp"),
        (f"{event}_cancellation_timestamp_utc", "timestamp"),
        *[
            column
            for state in ("planned", "changed")
            for column in (
                (f"{event}_{state}_path_first_station", "string"),
                (f"{event}_{state}_path_last_station", "string"),
                (f"{event}_{state}_path_station_count", "int"),
            )
        ],
        *_texts(
            f"{event}_planned_platform",
            f"{event}_changed_platform",
            f"{event}_planned_status",
            f"{event}_changed_status",
            f"{event}_line_number",
            f"{event}_planned_distant_endpoint",
            f"{event}_transition",
            f"{event}_coupled_train_id",
        ),
        (f"{event}_coupled_train_count", "int"),
        # filled when the message itself gives both values
        (f"{event}_announced_delay_minutes", "double"),
        (f"{event}_minutes_before_planned_time", "double"),
        (f"{event}_platform_is_changed", "boolean"),
        (f"{event}_path_station_count_change", "int"),
    ]


# `message_type`: plan or change.
TRAIN_STOP_MESSAGE_COLUMNS = [
    *_texts("message_type", "train_stop_id", "railway_station_number"),
    *_texts("station_name", "station_name_native"),
    ("snapshot_timestamp_utc", "timestamp"),
    *_texts("train_type", "train_number", "train_label_type", "train_owner_code"),
    ("train_filter_flags", "string"),
    *_stop_event_columns("arrival"),
    *_stop_event_columns("departure"),
    *_texts("replaced_train_type", "replaced_train_number"),
    *_texts("replaced_train_label_type", "replaced_train_owner_code"),
    ("replaced_train_filter_flags", "string"),
    ("has_repeated_hour_time", "boolean"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]

# COMMAND ----------

# DBTITLE 1,Logistics Silver -- Structures -- freight statistics, waybill sample, carriers, company relations
# One row per published number: `series` is the source table (and its series), `metric`
# the measured quantity. The other columns are the dimensions a series gives.
FREIGHT_STATISTIC_COLUMNS = [
    *_texts("series", "metric"),
    ("value", "double"),
    ("unit", "string"),
    ("period_date", "date"),
    ("year", "int"),
    ("quarter", "int"),
    ("month", "int"),
    ("week_number", "int"),
    *_texts("region", "country_code", "country_name", "state_code", "location"),
    *_texts("origin", "destination", "origin_state_code", "destination_state_code"),
    *_texts("railroad_code", "entity_type", "entity_name"),
    *_texts("commodity", "commodity_code"),
    *_texts("grain_class", "grain_subclass", "grain_grade"),
    *_texts("traffic_type", "trade_direction", "transport_mode"),
    *_texts("transport_mode_code", "container_type", "train_type"),
    ("is_containerized", "boolean"),
    *_texts("segment", "sub_segment"),
    *_texts("carrier_name", "carrier_type", "shipment_type", "field_office"),
    *_texts("inspection_region", "marketing_region"),
    *_texts("source_record_label", "underlying_source"),
    ("distance_miles", "double"),
    # border trade: the weight and the charges beside the value of the goods
    *_doubles("ship_weight_kg", "freight_charges_usd", "import_charges_usd"),
    ("aggregated_record_count", "bigint"),
    *_texts("district_port_code", "canadian_province_code", "mexican_state_code"),
    *_texts("mexican_region_code", "united_states_region_code"),
    *_texts("district_group_code", "distribution_code", "tariff_treatment_code"),
    *_texts("container_code", "table_emphasis", "source_table", "source_file"),
    *_booleans("is_revision", "is_supplement"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]
# Waybill sample (Surface Transportation Board): source column -> (column, type).
# Codes and expansion factors stay as published.
WAYBILL_COLUMNS = {
    "snapshot_date": ("waybill_date", "date"),
    "accounting_period": ("accounting_period", "string"),
    "carloads": ("carload_count", "bigint"),
    "car_ownership": ("car_ownership_code", "string"),
    "aar_equipment_type": ("equipment_type_code", "string"),
    "aar_mechanical_designation": ("mechanical_designation_code", "string"),
    "stb_car_type": ("car_type_code", "string"),
    "tofc_cofc_service_code": ("trailer_container_service_code", "string"),
    "tofc_cofc_units": ("trailer_container_count", "double"),
    "tcu_ownership": ("trailer_container_ownership_code", "string"),
    "tcu_type": ("trailer_container_type_code", "string"),
    "hazardous_boxcar_flag": ("hazardous_boxcar_code", "string"),
    "stcc": ("commodity_code", "string"),
    "billed_tons": ("billed_tons", "double"),
    "actual_tons": ("actual_tons", "double"),
    "freight_revenue": ("freight_revenue_usd", "double"),
    "transit_charges": ("transit_charges_usd", "double"),
    "miscellaneous_charges": ("miscellaneous_charges_usd", "double"),
    "inter_intra_state_code": ("interstate_code", "string"),
    "type_of_move": ("move_type_code", "string"),
    "all_rail_intermodal_code": ("all_rail_intermodal_code", "string"),
    "type_of_move_via_water": ("water_move_type_code", "string"),
    "transit_code": ("transit_code", "string"),
    "substituted_truck_for_rail": ("truck_for_rail_code", "string"),
    "rebill_code": ("rebill_code", "string"),
    "estimated_shortline_miles": ("estimated_short_line_miles", "bigint"),
    "stratum_id": ("stratum_id", "bigint"),
    "subsample_id": ("subsample_id", "bigint"),
    "exact_expansion_factor": ("exact_expansion_factor", "double"),
    "theoretical_expansion_factor": ("theoretical_expansion_factor", "bigint"),
    "num_interchanges": ("interchange_count", "bigint"),
    "origin_bea_area": ("origin_economic_area_code", "bigint"),
    "origin_freight_territory": ("origin_freight_territory_code", "string"),
    "interchange_states": ("interchange_states", "string"),
    "termination_bea_area": ("termination_economic_area_code", "bigint"),
    "termination_freight_territory": ("termination_freight_territory_code", "string"),
    "reporting_period_length": ("reporting_period_length_code", "string"),
    "car_capacity": ("car_capacity", "double"),
    "nominal_car_capacity": ("nominal_car_capacity", "double"),
    "tare_weight": ("tare_weight", "double"),
    "outside_length": ("outside_length", "double"),
    "outside_width": ("outside_width", "double"),
    "outside_height": ("outside_height", "double"),
    "extreme_outside_height": ("extreme_outside_height", "double"),
    "wheel_bearings_type": ("wheel_bearing_type_code", "string"),
    "num_axles": ("axle_count", "double"),
    "draft_gear": ("draft_gear_code", "string"),
    "num_articulated_units": ("articulated_unit_count", "bigint"),
    "aar_error_codes": ("error_codes", "string"),
    "routing_error_flag": ("routing_error_code", "string"),
    "expanded_carloads": ("expanded_carload_count", "bigint"),
    "expanded_tons": ("expanded_tons", "bigint"),
    "expanded_freight_revenue": ("expanded_freight_revenue_usd", "double"),
    "expanded_trailer_container_count": (
        "expanded_trailer_container_count",
        "bigint",
    ),
}
# Label column -> (code column, code list of rail_waybill_codes.yml).
WAYBILL_LABELS = {
    "car_ownership": ("car_ownership_code", "car_ownership"),
    "car_type": ("car_type_code", "car_type"),
    "trailer_container_ownership": (
        "trailer_container_ownership_code",
        "trailer_container_ownership",
    ),
    "trailer_container_type": (
        "trailer_container_type_code",
        "trailer_container_type",
    ),
    "hazardous_boxcar": ("hazardous_boxcar_code", "hazardous_boxcar"),
    "commodity": ("commodity_code", "commodity"),
    "interstate_type": ("interstate_code", "interstate"),
    "move_type": ("move_type_code", "move_type"),
    "all_rail_intermodal": ("all_rail_intermodal_code", "all_rail_intermodal"),
    "water_move_type": ("water_move_type_code", "water_move_type"),
    "transit_type": ("transit_code", "transit"),
    "truck_for_rail": ("truck_for_rail_code", "truck_for_rail"),
    "rebill_type": ("rebill_code", "rebill"),
    "stratum": ("stratum_id", "stratum"),
    "origin_economic_area": ("origin_economic_area_code", "economic_area"),
    "termination_economic_area": ("termination_economic_area_code", "economic_area"),
    "origin_freight_territory": (
        "origin_freight_territory_code",
        "freight_territory",
    ),
    "termination_freight_territory": (
        "termination_freight_territory_code",
        "freight_territory",
    ),
    "reporting_period_length": (
        "reporting_period_length_code",
        "reporting_period_length",
    ),
    "wheel_bearing_type": ("wheel_bearing_type_code", "wheel_bearing_type"),
}
RAIL_WAYBILL_SAMPLE_COLUMNS = [
    *WAYBILL_COLUMNS.values(),
    *_texts(*WAYBILL_LABELS, "commodity_group"),
    # the service code has two positions: termination, then origination
    *_texts("termination_service", "origination_service"),
    *_doubles("revenue_per_ton_usd", "revenue_per_carload_usd"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]
MOTOR_CARRIER_COLUMNS = [
    ("carrier_number", "string"),
    ("snapshot_date", "date"),
    *_texts("operation_code", "operation", "state_code"),
    *_doubles("power_unit_count", "driver_count"),
    ("annual_mileage", "bigint"),
    ("mileage_year", "int"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]
COMPANY_RELATION_COLUMNS = [
    ("snapshot_date", "date"),
    *_texts("company_register_id", "company_ticker", "company_name"),
    *_texts("relation_type", "related_company_name", "related_company_ticker"),
    ("filing_date", "date"),
    ("filing_accession_number", "string"),
    ("collected_timestamp_utc", "timestamp"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]

# COMMAND ----------

# DBTITLE 1,Logistics Silver -- Structure -- rail incidents (accidents and crossing collisions)
# Silver column -> (type, key of an accident record, key of a crossing record). Not
# taken: codes that repeat a label, date parts, railroad names and groupings beside
# the codes, the record address and fields with almost no value.
RAIL_INCIDENT_FIELDS = {
    "incident_number": ("string", "accidentnumber", "incidentnumber"),
    "local_time_native": ("string", "time", "time"),
    "station_name": ("string", "station", "neareststation"),
    "subdivision": ("string", "subdivision", "subdivision"),
    "grade_crossing_id": ("string", "gxid", "gradecrossingid"),
    "other_railroad_code": ("string", "otherrailroadcode", "otherrailroadcode"),
    "maintenance_railroad_code": (
        "string",
        "maintenancerailroadcode",
        "maintenancerailroadcode",
    ),
    "parent_railroad_code": (
        "string",
        "reporting_parent_railroad_code",
        "reporting_parent_railroad_code",
    ),
    "railroad_class": (
        "string",
        "reporting_railroad_class",
        "reporting_railroad_class",
    ),
    "temperature_fahrenheit": ("double", "temperature", "temperature"),
    "visibility": ("string", "visibility", "visibility"),
    "weather_condition": ("string", "weathercondition", "weathercondition"),
    "track_type": ("string", "tracktype", "tracktype"),
    "track_name": ("string", "trackname", "trackname"),
    "track_class": ("string", "trackclass", "trackclass"),
    "train_direction": ("string", "traindirection", "traindirection"),
    "train_speed_miles_per_hour": ("double", "trainspeed", "trainspeed"),
    "train_speed_basis": (
        "string",
        "recordedestimatedspeed",
        "estimatedrecordedspeedcode",
    ),
    "equipment_type": ("string", "equipmenttype", "equipmenttype"),
    "passengers_killed": ("int", "passengerskilled", "passengerskilled"),
    "passengers_injured": ("int", "passengersinjured", "passengersinjured"),
    "employees_killed": ("int", "railroademployeeskilled", "employeeskilled"),
    "employees_injured": ("int", "railroademployeesinjured", "employeesinjured"),
    # accident records
    "milepost": ("string", "milepost", None),
    "accident_cause_code": ("string", "accidentcausecode", None),
    "accident_cause": ("string", "accidentcause", None),
    "contributing_accident_cause": ("string", "contributingaccidentcause", None),
    "hazardous_material_cars": ("int", "hazmatcars", None),
    "hazardous_material_cars_damaged": ("int", "hazmatcarsdamaged", None),
    "hazardous_material_cars_released": ("int", "hazmatreleasedcars", None),
    "persons_evacuated": ("int", "personsevacuated", None),
    "track_density_million_gross_tons": ("double", "trackdensity", None),
    "equipment_attended": ("string", "equipmentattended", None),
    "train_symbol": ("string", "trainnumber", None),
    "maximum_speed_miles_per_hour": ("double", "maximumspeed", None),
    "gross_tonnage": ("double", "grosstonnage", None),
    "signalization": ("string", "signalization", None),
    "method_of_operation": ("string", "methodofoperation", None),
    "operation_adjunct_1": ("string", "adjunctname1", None),
    "operation_adjunct_2": ("string", "adjunctname2", None),
    "remote_control_locomotive": ("string", "remotecontrollocomotive", None),
    "first_car_initials": ("string", "firstcarinitials", None),
    "first_car_number": ("string", "firstcarnumber", None),
    "first_car_position": ("int", "firstcarposition", None),
    "first_car_loaded": ("string", "firstcarloaded", None),
    "causing_car_initials": ("string", "causingcarinitials", None),
    "causing_car_number": ("string", "causingcarnumber", None),
    "causing_car_position": ("int", "causingcarposition", None),
    "causing_car_loaded": ("string", "causingcarloaded", None),
    "passengers_transported": ("string", "passengerstransported", None),
    "positive_alcohol_tests": ("int", "positivealcoholtests", None),
    "positive_drug_tests": ("int", "positivedrugtests", None),
    "head_end_locomotives": ("int", "headendlocomotives", None),
    "mid_train_manual_locomotives": ("int", "midtrainmanuallocomotives", None),
    "mid_train_remote_locomotives": ("int", "midtrainremotelocomotives", None),
    "rear_end_manual_locomotives": ("int", "rearendmanuallocomotives", None),
    "rear_end_remote_locomotives": ("int", "rearendremotelocomotives", None),
    "derailed_head_end_locomotives": ("int", "derailedheadendlocomotives", None),
    "derailed_mid_train_manual_locomotives": (
        "int",
        "derailedmidtrainmanuallo",
        None,
    ),
    "derailed_mid_train_remote_locomotives": (
        "int",
        "derailedmidtrainremotelo",
        None,
    ),
    "derailed_rear_end_manual_locomotives": (
        "int",
        "derailedrearendmanualloc",
        None,
    ),
    "derailed_rear_end_remote_locomotives": (
        "int",
        "derailedrearendremoteloc",
        None,
    ),
    "loaded_freight_cars": ("int", "loadedfreightcars", None),
    "loaded_passenger_cars": ("int", "loadedpassengercars", None),
    "empty_freight_cars": ("int", "emptyfreightcars", None),
    "empty_passenger_cars": ("int", "emptypassengercars", None),
    "cabooses": ("int", "cabooses", None),
    "derailed_loaded_freight_cars": ("int", "derailedloadedfreightcars", None),
    "derailed_loaded_passenger_cars": ("int", "derailedloadedpassengercars", None),
    "derailed_empty_freight_cars": ("int", "derailedemptyfreightcars", None),
    "derailed_empty_passenger_cars": ("int", "derailedemptypassengercars", None),
    "derailed_cabooses": ("int", "derailedcabooses", None),
    "equipment_damage_cost_usd": ("double", "equipmentdamagecost", None),
    "track_damage_cost_usd": ("double", "trackdamagecost", None),
    "engineers_on_duty": ("int", "engineersonduty", None),
    "firemen_on_duty": ("int", "firemenonduty", None),
    "conductors_on_duty": ("int", "conductorsonduty", None),
    "brakemen_on_duty": ("int", "brakemenonduty", None),
    "others_killed": ("int", "otherskilled", None),
    "others_injured": ("int", "othersinjured", None),
    # crossing records
    "city": ("string", None, "cityname"),
    "highway_name": ("string", None, "highwayname"),
    "crossing_ownership": ("string", None, "publicprivate"),
    "highway_user": ("string", None, "highwayuser"),
    "highway_user_action": ("string", None, "highwayuseraction"),
    "highway_user_position": ("string", None, "highwayuserposition"),
    "vehicle_speed_miles_per_hour": ("double", None, "estimatedvehiclespeed"),
    "vehicle_direction": ("string", None, "vehicledirection"),
    "equipment_struck": ("string", None, "equipmentstruck"),
    "hazardous_material_involvement": ("string", None, "hazmatinvolvement"),
    "hazardous_material_released_by": ("string", None, "hazmatreleasedby"),
    "locomotive_unit_count": ("int", None, "numberoflocomotiveunits"),
    "car_count": ("int", None, "numberofcars"),
    **{
        f"crossing_warning_{number}": (
            "string",
            None,
            f"crossingwarningexpanded{number}",
        )
        for number in range(1, 7)
    },
    "crossing_warning_location": ("string", None, "crossingwarninglocation"),
    "warning_connected_to_signal": ("string", None, "warningconnectedtosignal"),
    "crossing_illuminated": ("string", None, "crossingilluminated"),
    "roadway_condition": ("string", None, "roadwaycondition"),
    "view_obstruction": ("string", None, "viewobstruction"),
    "driver_condition": ("string", None, "drivercondition"),
    "whistle_ban": ("string", None, "whistleban"),
    "driver_in_vehicle": ("string", None, "driverinvehicle"),
    "driver_passed_vehicle": ("string", None, "driverpassedvehicle"),
    "driver_age": ("int", None, "userage"),
    "driver_gender": ("string", None, "usergender"),
    "crossing_users_killed": ("int", None, "crossinguserskilled"),
    "crossing_users_injured": ("int", None, "crossingusersinjured"),
    "vehicle_occupant_count": ("int", None, "numbervehicleoccupants"),
    "people_on_train_count": ("int", None, "numberpeopleontrain"),
}
# Highest speed (miles per hour) of a freight and a passenger train by federal track
# class (49 CFR 213.9 and 213.307); X is excepted track, freight only.
TRACK_CLASS_SPEEDS = {
    "X": (10, None),
    "1": (10, 15),
    "2": (25, 30),
    "3": (40, 60),
    "4": (60, 80),
    "5": (80, 90),
    "6": (110, 110),
    "7": (125, 125),
    "8": (160, 160),
    "9": (220, 220),
}
RAIL_INCIDENT_COLUMNS = [
    *_texts("incident_type", "incident_id"),
    ("incident_ordinal", "int"),
    ("incident_date", "date"),
    *_texts("railroad_code", "railroad_name", "state_name", "county_name"),
    ("incident_category", "string"),
    ("total_killed", "int"),
    ("total_injured", "int"),
    ("damage_cost_usd", "double"),
    *_doubles("latitude", "longitude"),
    *[(name, kind) for name, (kind, _, _) in RAIL_INCIDENT_FIELDS.items()],
    ("engineer_minutes_on_duty", "int"),
    ("conductor_minutes_on_duty", "int"),
    ("incident_hour", "int"),
    ("severity_class", "string"),
    ("derailed_car_count", "int"),
    ("train_speed_is_above_track_limit", "boolean"),
    ("narrative", "string"),
    *_PROVENANCE_HEAD,
    *_PROVENANCE_TAIL,
]
LOGISTICS_STRUCTURES = {
    "marketplace_order": MARKETPLACE_ORDER_COLUMNS,
    "marketplace_order_detail": MARKETPLACE_ORDER_DETAIL_COLUMNS,
    "logistics_place": LOGISTICS_PLACE_COLUMNS,
    "road_segment": ROAD_SEGMENT_COLUMNS,
    "parcel_task": PARCEL_TASK_COLUMNS,
    "tracked_position": TRACKED_POSITION_COLUMNS,
    "train_stop": TRAIN_STOP_COLUMNS,
    "train_stop_message": TRAIN_STOP_MESSAGE_COLUMNS,
    "freight_statistic": FREIGHT_STATISTIC_COLUMNS,
    "rail_waybill_sample": RAIL_WAYBILL_SAMPLE_COLUMNS,
    "rail_incident": RAIL_INCIDENT_COLUMNS,
    "motor_carrier": MOTOR_CARRIER_COLUMNS,
    "company_relation": COMPANY_RELATION_COLUMNS,
}

# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Structure registry (the declared inventory)
# Every semantic Silver table and its columns. The field-class generator
# registers exactly these (energy_silver); notebooks conform to them.
SEMANTIC_STRUCTURES = {
    "weather_observation": WEATHER_OBSERVATION_COLUMNS,
    "weather_daily": WEATHER_DAILY_COLUMNS,
    "weather_location": WEATHER_LOCATION_COLUMNS,
    "weather_station_period": WEATHER_STATION_PERIOD_COLUMNS,
    "weather_missing_value_period": WEATHER_MISSING_VALUE_PERIOD_COLUMNS,
    "weather_missingness_reconciliation": WEATHER_MISSINGNESS_RECONCILIATION_COLUMNS,
    "reference_code_list": REFERENCE_CODE_LIST_COLUMNS,
    "register_link": REGISTER_LINK_COLUMNS,
    "energy_observation": ENERGY_OBSERVATION_COLUMNS,
    "energy_component": ENERGY_COMPONENT_COLUMNS,
    "grid_intervention_event": GRID_INTERVENTION_EVENT_COLUMNS,
    "plant_operating_sample": PLANT_OPERATING_SAMPLE_COLUMNS,
    "device_telemetry_snapshot": DEVICE_TELEMETRY_SNAPSHOT_COLUMNS,
    "commerce_event": COMMERCE_EVENT_COLUMNS,
    "ga4_event_item": GA4_EVENT_ITEM_COLUMNS,
    "commerce_session": COMMERCE_SESSION_COLUMNS,
    "commerce_user": COMMERCE_USER_COLUMNS,
    "commerce_product": COMMERCE_PRODUCT_COLUMNS,
    "retail_trade_index": RETAIL_TRADE_INDEX_COLUMNS,
    "energy_carrier_map": ENERGY_CARRIER_MAP_COLUMNS,
    "unit_weather_station_link": UNIT_WEATHER_STATION_LINK_COLUMNS,
    "market_zone_price_daily": MARKET_ZONE_PRICE_DAILY_COLUMNS,
    "email_experiment_customer": EMAIL_EXPERIMENT_CUSTOMER_COLUMNS,
    "product_experiment_result": PRODUCT_EXPERIMENT_RESULT_COLUMNS,
    "region_statistic": REGION_STATISTIC_COLUMNS,
    **LITERATURE_STRUCTURES,
    **LOGISTICS_STRUCTURES,
}

# Register structures whose wide column set comes from the MaStR / plant-list
# contracts and mappings: registered as the union of their member tables'
# registry rows (minus `ecosystem`) plus the listed discriminators.
# MaStR Bronze table -> English name for its own key column (the same source
# name means a different entity per table, so it cannot sit in the flat mapping).
MASTR_KEY_NAMES = {
    "mastr_ertuechtigungen": {"Id": "repowering_id"},
    "mastr_bilanzierungsgebiete": {"Id": "balancing_area_id"},
    "mastr_marktakteure": {"MastrNummer": "market_actor_id"},
    "mastr_marktakteure_und_rollen": {"MastrNummer": "market_actor_role_id"},
    "mastr_lokationen": {"MastrNummer": "location_id"},
    "mastr_netze": {"MastrNummer": "grid_id"},
    "mastr_anlagen_stromspeicher": {"MaStRNummer": "storage_plant_id"},
    "mastr_anlagen_gasspeicher": {"MaStRNummer": "storage_plant_id"},
}

SEMANTIC_MEMBER_STRUCTURES = {
    "generation_unit": (
        [
            "mastr_einheiten_wind",
            "mastr_einheiten_biomasse",
            "mastr_einheiten_wasser",
            "mastr_einheiten_verbrennung",
            "mastr_einheiten_kernkraft",
            "mastr_einheiten_geothermie_gsgk",
            "mastr_einheiten_solar",
            "mastr_einheiten_stromspeicher",
            "mastr_einheiten_gaserzeuger",
            "mastr_einheiten_gasspeicher",
            "mastr_einheiten_gasverbraucher",
        ],
        [
            "unit_type",
            "carrier_key",
            "lifecycle_state",
            "operator_person_type",
            "nuts_region_code",
            "support_registration_count",
            "authorisation_count",
            "repowering_count",
        ],
    ),
    "support_registration": (
        [
            "mastr_anlagen_eeg_wind",
            "mastr_anlagen_eeg_biomasse",
            "mastr_anlagen_eeg_wasser",
            "mastr_anlagen_eeg_geothermie_gsgk",
            "mastr_anlagen_eeg_solar",
            "mastr_anlagen_eeg_speicher",
            "mastr_anlagen_kwk",
        ],
        ["support_scheme", "unit_type", "support_registration_id"],
    ),
    "storage_plant": (
        ["mastr_anlagen_stromspeicher", "mastr_anlagen_gasspeicher"],
        [],
    ),
    "unit_authorisation": (["mastr_einheiten_genehmigung"], []),
    "unit_repowering": (["mastr_ertuechtigungen"], []),
    "market_actor": (
        ["mastr_marktakteure"],
        ["operated_unit_count", "market_role_count"],
    ),
    "market_actor_role": (["mastr_marktakteure_und_rollen"], []),
    "grid_location": (
        ["mastr_lokationen"],
        [
            "distinct_coordinate_count",
            "coordinate_conflict",
            "unit_count",
            "connection_point_count",
        ],
    ),
    "grid_connection_point": (["mastr_netzanschlusspunkte"], []),
    "grid_network": (["mastr_netze"], ["connection_point_count", "location_count"]),
    "balancing_area": (["mastr_bilanzierungsgebiete"], ["connection_point_count"]),
    "register_change_event": (
        [
            "mastr_unit_deletion_events",
            "mastr_actor_deletion_events",
            "mastr_grid_operator_change_events",
        ],
        ["event_kind"],
    ),
    "power_plant_register": (["power_plant_list"], ["carrier_key", "unit_resolved"]),
    "power_plant_capacity_plan": (["power_plant_capacity_additions"], ["carrier_key"]),
}

# Schema per structure (per-schema table quota): reference and master data
# in energy_silver_reference; commerce, literature and logistics each in their own
# schema; the rest in SEMANTIC_SCHEMA.
REFERENCE_STRUCTURES = {
    "weather_location",
    "weather_station_period",
    "weather_missing_value_period",
    "weather_missingness_reconciliation",
    "reference_code_list",
    "market_actor",
    "market_actor_role",
    "grid_location",
    "grid_connection_point",
    "grid_network",
    "balancing_area",
    "energy_carrier_map",
}
COMMERCE_STRUCTURES = {
    "commerce_event",
    "ga4_event_item",
    "commerce_session",
    "commerce_user",
    "commerce_product",
    "retail_trade_index",
    "email_experiment_customer",
    "product_experiment_result",
    "region_statistic",
}


def semantic_target_schema(table: str) -> str:
    if table in REFERENCE_STRUCTURES:
        return f"{SEMANTIC_SCHEMA}_reference"
    if table in COMMERCE_STRUCTURES:
        return "commerce_silver"
    if table in LITERATURE_STRUCTURES:
        return "literature_silver"
    if table in LOGISTICS_STRUCTURES:
        return "logistics_silver"
    return SEMANTIC_SCHEMA


# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Continent lookup
# Continent by ISO 3166-1 alpha-2 (UN geoscheme; Russia -> Europe, Turkey and
# Cyprus -> Asia).
_CONTINENT_CODES = {
    "AF": (
        "DZ AO BJ BW BF BI CV CM CF TD KM CG CD CI DJ EG GQ ER SZ ET GA GM GH GN GW "
        "KE LS LR LY MG MW ML MR MU YT MA MZ NA NE NG RE RW SH ST SN SC SL SO ZA SS "
        "SD TZ TG TN UG EH ZM ZW"
    ),
    "AS": (
        "AF AM AZ BH BD BT BN KH CN CY GE HK IN ID IR IQ IL JP JO KZ KW KG LA LB MO "
        "MY MV MN MM NP KP OM PK PS PH QA SA SG KR LK SY TW TJ TH TL TR TM AE UZ VN "
        "YE"
    ),
    "EU": (
        "AL AD AT BY BE BA BG HR CZ DK EE FO FI FR DE GI GR GG VA HU IS IE IM IT JE "
        "XK LV LI LT LU MT MD MC ME NL MK NO PL PT RO RU SM RS SK SI ES SJ SE CH UA "
        "GB AX"
    ),
    "NA": (
        "AG BS BB BZ CA CR CU DM DO SV GD GT HT HN JM MX NI PA KN LC VC TT US AI AW "
        "BM BQ VG KY CW GL GP MQ MS PR BL MF PM SX TC VI"
    ),
    "SA": "AR BO BR CL CO EC FK GF GY PY PE SR UY VE",
    "OC": (
        "AU FJ KI MH FM NR NZ PW PG WS SB TO TV VU CK PF GU NC NU NF MP PN TK WF AS"
    ),
    "AN": "AQ",
}
CONTINENT_BY_ISO2 = {
    iso: cont for cont, codes in _CONTINENT_CODES.items() for iso in codes.split()
}

# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Helper -- semantic table name and session time zone


def semantic_table(name: str) -> str:
    """Full name via the field-class registry, like read_silver()."""
    return f"{CATALOG}.{target_schema_for(name)}.{name}"


def ensure_utc_session() -> None:
    """Timestamps are handled as UTC wall-clock; pin the session zone once."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")


# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Helper -- time columns and place keys


def add_project_time(df, utc_col: str = "observation_timestamp_utc"):
    """Project-time timestamp (Europe/Berlin wall clock) and local date from a
    UTC instant. NULL where the source has no instant."""
    local = F.from_utc_timestamp(F.col(utc_col), PROJECT_TZ)
    return df.withColumn("observation_timestamp_project", local).withColumn(
        "local_date", F.to_date(local)
    )


def with_register_days(frame, columns) -> DataFrame:
    """The register dates in `columns` as local days. The register holds local
    midnight as a UTC time, so the UTC date is one day early. Call it once, on the
    frame as read: a day must not be shifted again."""
    return frame.withColumns(
        {c: F.to_date(F.from_utc_timestamp(F.col(c), PROJECT_TZ)) for c in columns}
    )


def nanoseconds_to_timestamp(column):
    """A timestamp from whole nanoseconds since 1970 (a wall clock stays one)."""
    source = F.col(column) if isinstance(column, str) else column
    return F.timestamp_micros(F.floor(source.cast("decimal(20,0)") / 1000).cast("long"))


def local_to_utc(local, zone: str = PROJECT_TZ):
    """(UTC instant, is_repeated_hour) of a local wall-clock timestamp Column. A time
    of the repeated autumn hour gets its first instant; the second is one hour
    later."""
    hour = F.expr("INTERVAL 1 HOUR")
    instant = F.to_utc_timestamp(local, zone)
    before = instant - hour
    first = F.when(F.from_utc_timestamp(before, zone) == local, before).otherwise(
        instant
    )
    repeated = F.from_utc_timestamp(first + hour, zone) == local
    return first, F.coalesce(repeated, F.lit(False))


def hours_of_local_day(local_date, zone: str = PROJECT_TZ):
    """23, 24 or 25: the hours of a local day (a date Column)."""
    start = F.to_utc_timestamp(local_date.cast("timestamp"), zone)
    end = F.to_utc_timestamp(F.date_add(local_date, 1).cast("timestamp"), zone)
    return ((F.unix_timestamp(end) - F.unix_timestamp(start)) / 3600).cast("int")


def local_time_to_utc(local_ts_col: str, offset_hours_col: str):
    """UTC instant from a local wall-clock timestamp and its GMT offset (hours)."""
    return (
        F.col(local_ts_col).cast("timestamp").cast("long")
        - (F.col(offset_hours_col) * 3600).cast("long")
    ).cast("timestamp")


def great_circle_km(latitude, longitude, other_latitude, other_longitude):
    """Haversine distance of two points in degrees (Earth radius 6371.0088 km)."""
    half_sines = F.pow(F.sin(F.radians(other_latitude - latitude) / 2), 2) + F.cos(
        F.radians(latitude)
    ) * F.cos(F.radians(other_latitude)) * F.pow(
        F.sin(F.radians(other_longitude - longitude) / 2), 2
    )
    return 2 * 6371.0088 * F.asin(F.sqrt(half_sines))


def location_key(source_system: str, source_location_id):
    """Deterministic place key; `source_location_id` is a column name or Column."""
    return sha_key(F.lit(source_system), source_location_id)


def era5_cell_id(latitude: str, longitude: str):
    """Source location id of an ERA5 grid cell: its latitude and longitude as text
    (the arguments are column names)."""
    return F.concat_ws(
        "_",
        F.col(latitude).cast("double").cast("string"),
        F.col(longitude).cast("double").cast("string"),
    )


def continent_of(country_code_col: str):
    m = F.create_map([F.lit(x) for kv in CONTINENT_BY_ISO2.items() for x in kv])
    return m[F.upper(F.col(country_code_col))]


def finish_observation(df, *, source: str, grain: list):
    """The place key (when the frame has a `source_location_id`), the project
    time and local date, and the observation key and record id built from the
    `grain` columns. The source notebook has set the native and UTC time, the
    interval and the basis before."""
    if "source_location_id" in df.columns:
        df = df.withColumn("location_key", location_key(source, "source_location_id"))
    df = add_project_time(df)
    return df.withColumn("observation_key", sha_key(*grain)).withColumn(
        "source_record_id", F.col("observation_key")
    )


# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Helper -- columns from a spec, rows with a value, boolean flags


def lit_map(d: dict):
    """Literal dict as a Spark map column; index it with a Column."""
    return F.create_map([F.lit(x) for kv in d.items() for x in kv])


def any_present(df, cols: list):
    """Filter to rows where at least one of `cols` is non-NULL, so a source
    row that populates none of a family's fields doesn't produce a junk row."""
    cond = F.lit(False)
    for c in cols:
        cond = cond | F.col(c).isNotNull()
    return df.filter(cond)


def flag(condition):
    """A boolean flag column: true where the condition holds, else false."""
    return F.coalesce(condition, F.lit(False))


# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Helper -- provenance and column conformance


def add_semantic_provenance(
    df, source_system: str, source_dataset, rid: str, sr_id_col=None
):
    """Provenance columns; `sr_id_col`, when given, becomes source_record_id.
    `source_dataset=None` keeps a per-row source_dataset already on the frame."""
    if sr_id_col and sr_id_col != "source_record_id":
        df = df.withColumnRenamed(sr_id_col, "source_record_id")
    if source_dataset is not None:
        df = df.withColumn("source_dataset", F.lit(source_dataset))
    return add_stage_load_columns(
        df.withColumn("source_system", F.lit(source_system)), STAGE, rid
    )


def conform(df, columns: list):
    """Select every structure column in order, casting; absent ones become NULL,
    so rows from different sources union cleanly."""
    return df.select(
        *[
            (F.col(n) if n in df.columns else F.lit(None)).cast(t).alias(n)
            for n, t in columns
        ]
    )


def mastr_structure(
    df, bronze_table: str, id_col: str, *, name_map: dict, coded_map: dict, rid: str
):
    """One MaStR Bronze table as a Silver structure: decoded, renamed and typed
    by `mastr_standardise`, with the record id taken from `id_col`."""
    names = {**name_map, **MASTR_KEY_NAMES.get(bronze_table, {})}
    out = mastr_standardise(df, names, coded_map, table=bronze_table)
    out = out.withColumn("_srid", F.col(names.get(id_col, id_col)).cast("string"))
    return add_semantic_provenance(out, "mastr", bronze_table, rid, "_srid")


def register_link_ids(frames: dict):
    """(entity_type, id) of every register entity a register_link row can name;
    `frames` maps each structure of REGISTER_LINK_ID_COLUMN to its frame."""
    ids = None
    for name, column in REGISTER_LINK_ID_COLUMN.items():
        df = frames[name]
        if name == "reference_code_list":
            df = df.filter(
                (F.col("source_system") == "mastr")
                & (F.col("catalog_kind") == "marktrollen")
            )
        part = df.select(
            F.lit(name).alias("entity_type"), F.col(column).cast("string").alias("id")
        )
        ids = part if ids is None else ids.unionByName(part)
    return ids.dropna().distinct()


ENERGY_CARRIER_SYNONYMS = "src/schemas/mappings/energy_carrier_synonyms.yml"


def _carrier_token(col):
    token = F.regexp_replace(F.lower(F.trim(col)), r"[^a-z0-9]+", "_")
    return F.nullif(F.regexp_replace(token, r"(^_+|_+$)", ""), F.lit(""))


def _carrier_synonyms():
    pairs = load_yaml(ENERGY_CARRIER_SYNONYMS)["synonyms"]
    return F.create_map(*[F.lit(value) for pair in pairs.items() for value in pair])


def energy_carrier_key(col):
    """The carrier key of a source carrier value: its token (lower case, every
    run of other characters one underscore) or the listed synonym of it."""
    token = _carrier_token(col)
    return F.coalesce(_carrier_synonyms()[token], token)


def energy_carrier_match_basis(col):
    """`authored` when a listed synonym gives the carrier key, else `exact`."""
    authored = _carrier_synonyms()[_carrier_token(col)].isNotNull()
    return F.when(_carrier_token(col).isNull(), F.lit(None)).otherwise(
        F.when(authored, F.lit("authored")).otherwise(F.lit("exact"))
    )


# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Helper -- one wide row per grain from several frames


def join_on_grain(frames: dict, grain: list, context: list):
    """One row per `grain`: the `context` columns of every frame (identical for
    a grain; one row wins) and the other columns of each frame, left-joined on
    the grain (NULL-safe). Each frame must hold one row per grain."""
    spread = None
    for frame in frames.values():
        part = frame.select(*context)
        spread = part if spread is None else spread.unionByName(part)
    wide = spread.dropDuplicates(grain)
    for frame in frames.values():
        values = [c for c in frame.columns if c not in context]
        right = frame.select(
            *[F.col(c).alias(f"_g_{c}") for c in grain],
            *values,
        )
        condition = F.lit(True)
        for c in grain:
            condition = condition & wide[c].eqNullSafe(right[f"_g_{c}"])
        wide = wide.join(right, condition, "left").drop(*[f"_g_{c}" for c in grain])
    return wide


# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Helper -- write (full overwrite or replace one source's rows)


def _schema_signature(schema) -> set:
    """(name, type) pairs, ignoring field order and nullability -- the things
    that make a replaceWhere genuinely incompatible with the existing table."""
    return {(f.name, f.dataType.simpleString()) for f in schema.fields}


def _migrate_schema(existing_df, columns: list):
    """Like conform(), for carrying pre-existing rows onto a changed schema."""
    return existing_df.select(
        *[
            (F.col(n) if n in existing_df.columns else F.lit(None)).cast(t).alias(n)
            for n, t in columns
        ]
    )


def write_semantic(
    df, table: str, *, source: str, component: str, rid: str, replace_where=None
) -> int | None:
    """Overwrite the table, or with `replace_where` replace only those rows.
    On a schema change, rows `replace_where` would leave untouched are
    conformed onto the new schema and committed with the incoming rows in
    one atomic write (Delta forbids combining `replaceWhere` with a schema
    change)."""
    started = now_utc()
    full = f"{CATALOG}.{target_schema_for(table, source=source)}.{table}"
    unclassified = validate_field_classes(df, full)
    exists = spark.catalog.tableExists(full)

    if exists and replace_where:
        existing_schema = spark.table(full).schema
        if _schema_signature(existing_schema) != _schema_signature(df.schema):
            target_columns = [
                (f.name, f.dataType.simpleString()) for f in df.schema.fields
            ]
            kept = _migrate_schema(
                spark.table(full).filter(f"NOT ({replace_where})"), target_columns
            )
            df = kept.unionByName(df)
            replace_where = None
            print(
                f"SCHEMA MIGRATION  {full}: pre-existing rows carried forward onto the new schema"
            )

    writer = df.write.format("delta").mode("overwrite")
    if replace_where and exists:
        writer = writer.option("replaceWhere", replace_where)
    else:
        writer = writer.option("overwriteSchema", "true")
    save_table(writer, full)
    n, previous = delta_write_result(full)
    print_rollback(full, previous)
    watermark(component, source, n, "COMPLETE", rid, started)
    audit(component, source, "rows_written", n, status="PASS", rid=rid)
    if unclassified:
        audit(
            component,
            source,
            "unclassified_columns",
            float(len(unclassified)),
            status="WARN",
            error=",".join(unclassified),
            rid=rid,
        )
    log_now()
    print(f"OK  {full}: {n if n is not None else '?'} rows written")
    return n


# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Configuration -- inspection additions
# Row identifiers and native strings: a distinct count is not diagnostic.
SEMANTIC_HIGH_CARDINALITY = {
    "observation_key",
    "daily_key",
    "location_key",
    "source_location_id",
    "observation_timestamp_native",
    "date_native",
    "event_key",
    "sample_key",
    "device_key",
    "source_device_id",
    "device_name",
    "ip_address_hash",
}

# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Helper -- structure-specific checks for the findings export


def structure_extra_checks(df) -> dict:
    """`extra_checks` for `inspect_table`: row counts by the semantic columns the
    frame carries, plus the time span. One grouped pass and one aggregate."""
    group_cols = [
        c
        for c in (
            "source_system",
            "location_role",
            "continent",
            "country_code",
            "source_dataset",
            "statistic",
            "market_area_code",
            "time_basis",
            "interval_reference",
            "measurement_basis",
            "period_kind",
            "component_group",
            "event_kind",
            "catalog_kind",
        )
        if c in df.columns
    ]
    counts = df.groupBy(*group_cols).count().collect()
    out = {}
    for c in group_cols:
        agg = {}
        for r in counts:
            agg[r[c]] = agg.get(r[c], 0) + r["count"]
        out[f"rows_by_{c}"] = dict(sorted(agg.items(), key=lambda kv: str(kv[0])))
    span_col = next(
        (c for c in ("observation_timestamp_utc", "local_date") if c in df.columns),
        None,
    )
    if span_col:
        span = df.agg(F.min(span_col).alias("lo"), F.max(span_col).alias("hi")).first()
        out[f"{span_col}_span"] = f"{span['lo']} .. {span['hi']}"
    return out


# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Helper -- DataFrame to markdown table


def rows_to_markdown(df, limit: int = 200) -> str:
    rows = df.limit(limit).collect()
    header = "| " + " | ".join(df.columns) + " |"
    rule = "|" + "|".join("---" for _ in df.columns) + "|"
    body = [
        "| " + " | ".join("" if v is None else str(v) for v in r) + " |" for r in rows
    ]
    return "\n".join([header, rule, *body])


def dict_to_markdown_row(stats: dict) -> str:
    """A single-row markdown table from a plain dict -- for a small numeric
    summary that doesn't need a Spark round-trip."""
    header = "| " + " | ".join(stats.keys()) + " |"
    rule = "|" + "|".join("---" for _ in stats) + "|"
    row = "| " + " | ".join(str(v) for v in stats.values()) + " |"
    return f"{header}\n{rule}\n{row}"


# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Helper -- dedup/conflict reconciliation proof


def reconciliation_stats(
    source_df, kept_df, quarantine_df, *, raw_bronze_df=None
) -> dict:
    """Proof of the collapse-identical / quarantine-conflicting rule: Bronze
    -> duplicates collapsed -> conflicts quarantined -> kept.
    Pass `raw_bronze_df` when `source_df` (resolve_conflicts' input) is already
    filtered, so `bronze_rows` reflects the true Bronze count. `qn_only_collapsed`
    appears when kept_df carries `_qn_only_dropped`. All counts come from one
    statement (serverless has no cache)."""
    has_qn = "_qn_only_dropped" in kept_df.columns
    no_qn = F.lit(0).cast("bigint")
    frames = {
        "input": (source_df, no_qn),
        "quarantined": (quarantine_df, no_qn),
        "kept": (
            kept_df,
            F.col("_qn_only_dropped").cast("bigint") if has_qn else no_qn,
        ),
    }
    if raw_bronze_df is not None:
        frames["bronze"] = (raw_bronze_df, no_qn)
    union = None
    for name, (frame, qn) in frames.items():
        part = frame.select(F.lit(name).alias("_part"), qn.alias("_qn"))
        union = part if union is None else union.unionByName(part)
    counts = {
        row["_part"]: (row["n"], int(row["qn"] or 0))
        for row in union.groupBy("_part")
        .agg(F.count(F.lit(1)).alias("n"), F.sum("_qn").alias("qn"))
        .collect()
    }

    def rows_of(name):
        return counts.get(name, (0, 0))[0]

    dedup_input_rows = rows_of("input")
    quarantined_rows = rows_of("quarantined")
    kept_rows = rows_of("kept")
    qn_only = counts.get("kept", (0, 0))[1] if has_qn else None
    out = {
        "bronze_rows": rows_of("bronze")
        if raw_bronze_df is not None
        else dedup_input_rows,
        "dedup_input_rows": dedup_input_rows,
        "exact_duplicates_collapsed": dedup_input_rows
        - kept_rows
        - quarantined_rows
        - (qn_only or 0),
    }
    if qn_only is not None:
        out["qn_only_collapsed"] = qn_only
    out["conflicts_quarantined"] = quarantined_rows
    out["kept_rows"] = kept_rows
    return out


# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Helper -- validation check log (shared by the validation notebook)
CHECK_RESULTS = []
FINDINGS_BLOCKS = []


def report(name: str, ok: bool, detail: str = "", status: str | None = None) -> None:
    status = status or ("PASS" if ok else "FAIL")
    CHECK_RESULTS.append((name, status, detail))
    print(f"{status}  {name}  {detail}")


def keep(heading: str, df) -> None:
    """Show a result table and queue it for the findings export."""
    display(df)
    FINDINGS_BLOCKS.append((heading, rows_to_markdown(df)))


def stop_on_failed_checks() -> None:
    """Stop the run when a `report` check failed; call it after the findings."""
    failed = [f"{n} ({d})" for n, s, d in CHECK_RESULTS if s == "FAIL"]
    if failed:
        message = f"{len(failed)} checks failed: {'; '.join(failed)}"
        raise RuntimeError(message)


def checks_blocks() -> list:
    """The check table followed by every kept result table."""
    table = "\n".join(
        [
            "| check | status | detail |",
            "|---|---|---|",
            *[f"| {n} | {s} | {d} |" for n, s, d in CHECK_RESULTS],
        ]
    )
    return [("checks", table), *FINDINGS_BLOCKS]


# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Helper -- DWD reference notebooks (station filter, metadata renames)
# References `SOURCE`, `RID`, `STATION_IDS`, `TABLES` and `META_FIELDS` from the
# caller's configuration cell (resolved at call time, not at import time).


def clean_station_id(id_col):
    return F.regexp_replace(F.trim(F.col(id_col)), r"\.0$", "")


def keep_real_stations(df, id_col, bronze_table):
    """Row-quarantine parser-trailer / spurious-header rows (id not a curated
    numeric station id). The kept frame has `station_id` normalised."""
    df = df.withColumn("station_id", clean_station_id(id_col))
    kept, q = row_quarantine(
        df,
        ~F.col("station_id").isin(STATION_IDS),
        rule_id="metadata_trailer_row",
        reason="id column not a curated numeric station id (trailer/header row)",
        field_name=id_col,
        value_col="station_id",
        sr_id_col="station_id",
        source_system=SOURCE,
        bronze_table=bronze_table,
    )
    write_quarantine(q, RID, bronze_table, ("metadata_trailer_row",))
    return kept.drop(id_col)


def rename_meta(df, bronze_table):
    for col in TABLES[bronze_table]["columns"]:
        n = col["name"]
        tgt = META_FIELDS.get(n)
        if tgt and tgt != n and n in df.columns:
            df = df.withColumnRenamed(n, tgt)
    return df


# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Helper -- MaStR generation units (structural constants, bounding-box quarantine)
# References `NAME_MAP`, `SOURCE`, `RID` and `STRUCTURAL_CONSTANT_COLS` from the
# caller's configuration cell (resolved at call time, not at import time).


def _drop_structural_constants(df):
    """Drop STRUCTURAL_CONSTANT_COLS by whichever name (raw or business-
    renamed) is actually present -- mastr_standardise may have already
    renamed them. Silently no-ops for a column that isn't present."""
    for raw in STRUCTURAL_CONSTANT_COLS:
        target = NAME_MAP.get(raw, raw)
        if target in df.columns:
            df = df.drop(target)
        elif raw in df.columns:
            df = df.drop(raw)
    return df


def quarantine_out_of_bbox(df, bronze_table: str) -> None:
    """Record (not drop) units whose coordinate falls outside the Germany
    bounding box -- `df` keeps every row."""
    bad = df.filter(bbox_outside_de("latitude", "longitude"))
    write_quarantine(
        _q_rows(
            bad,
            "coord_outside_de_bbox",
            "unit coordinate outside the Germany bounding box",
            "latitude,longitude",
            "latitude",
            "unit_id",
            SOURCE,
            bronze_table,
        ),
        RID,
        bronze_table,
        ("coord_outside_de_bbox",),
    )


# COMMAND ----------

# DBTITLE 1,Energy and commerce Silver -- Helper -- data-quality flags (five-sigma outlier, stuck reading)


def five_sigma_flags(df, flags: dict, by: str | None = None):
    """Add one boolean column per item of `flags` (value column -> flag column): the
    value is more than five standard deviations from the mean of its series. `by`
    names the series column; without it the frame is one series. Not for a
    cumulative register: its mean says nothing about one reading."""
    if not flags:
        return df
    stats = []
    for i, c in enumerate(flags):
        stats += [F.mean(c).alias(f"_mean_{i}"), F.stddev(c).alias(f"_sd_{i}")]
    if by is None:
        df = df.crossJoin(F.broadcast(df.agg(*stats)))
    else:
        df = df.join(F.broadcast(df.groupBy(by).agg(*stats)), by)
    for i, (c, name) in enumerate(flags.items()):
        sd = F.col(f"_sd_{i}")
        far = F.abs(F.col(c) - F.col(f"_mean_{i}")) > 5 * sd
        df = df.withColumn(name, F.coalesce((sd > 0) & far, F.lit(False)))
    return df.drop(
        *[f"_{kind}_{i}" for i in range(len(flags)) for kind in ("mean", "sd")]
    )


def add_stuck_reading_flags(df, value_cols, lookback_by_freq, w):
    """Add `_{c}_stuck_reading_flag` per value column -- not zero (no sun, no
    demand) and flat for the window
    `lookback_by_freq` names per frequency (matching profiling's "value ==
    value N steps back" definition, scaled to the same ~10h window per
    frequency). `w` is the caller's own `Window.partitionBy("frequency").
    orderBy("datetime_utc")` -- passed in (not built here) so a caller can
    reuse the same window for its monotonicity-violation flags."""
    for c in value_cols:
        stuck_expr = F.lit(False)
        for freq, lag_n in lookback_by_freq.items():
            lag1 = F.lag(F.col(c), 1).over(w)
            lagN = F.lag(F.col(c), lag_n).over(w)
            cond = (
                (F.col("frequency") == freq)
                & F.col(c).isNotNull()
                & (F.col(c) != 0)
                & (F.col(c) == lag1)
                & (F.col(c) == lagN)
            )
            stuck_expr = F.when(cond, F.lit(True)).otherwise(stuck_expr)
        df = df.withColumn(f"_{c}_stuck_reading_flag", stuck_expr)
    return df


# COMMAND ----------

# DBTITLE 1,Genomics Silver -- Configuration constants
GENOMICS_ECOSYSTEM = "genomics"
GENOMICS_BRONZE_SCHEMA = "genomics_bronze"
GENOMICS_SCHEMA = "genomics_silver"
GENOMICS_REFERENCE_SCHEMA = "genomics_silver_reference"
GENOMICS_RULES_PATH = "src/schemas/mappings/genomics_rules.yml"

# Entities, shared plumbing and reference tables.
GENOMICS_REFERENCE_TABLES = {
    "entity_id_crosswalk",
    "entity_claim",
    "entity_name",
    "entity_derived_attribute",
    "ontology_relation",
    "entity_coordinate",
    "entity_master",
    "protein_gene_link",
    "protein_feature",
    "cell_line",
    "genetic_test",
    "amino_acid_substitution",
}

# Variants, relations and facts.
GENOMICS_MAIN_TABLES = {
    "variant",
    "variant_hgvs",
    "variant_condition",
    "variant_classification",
    "locus_score",
    "variant_sequence_window",
    "variant_population_frequency",
    "variant_feature_overlap",
    "benchmark_variant",
    "embedding_split",
    "entity_relation",
    "gene_expression_median",
    "tumor_sample",
    "somatic_mutation",
    "dms_assay",
    "dms_assay_mutant",
    "perturbation_sample",
    "perturbation_expression",
    "faers_case",
    "faers_case_drug",
    "faers_case_item",
    "clinical_trial",
    "clinical_trial_outcome",
    "clinical_trial_outcome_analysis",
    "protein_residue_score",
    "gene_dependency",
    "regulatory_element_gene_link",
    "epitope",
    "epitope_mhc_assay",
    "gene_disease_score_year",
}

# One row per ...
GENOMICS_TABLE_GRAIN = {
    "entity_id_crosswalk": "entity, id type, id value, source column",
    "entity_claim": "entity, field, source column, value, snapshot run",
    "entity_name": "entity, term, term type",
    "entity_derived_attribute": "entity, attribute, rule",
    "ontology_relation": "ontology, parent, child, relation",
    "entity_coordinate": "entity, source, assembly, contig, interval",
    "entity_master": "entity type, entity",
    "protein_gene_link": "protein, gene, source",
    "protein_feature": "protein, feature record, reference",
    "cell_line": "cell line, driver",
    "genetic_test": "test, link",
    "amino_acid_substitution": "from amino acid, to amino acid",
    "variant_sequence_window": "variant",
    "variant": "variant",
    "variant_hgvs": "variant, transcript, snapshot run",
    "variant_condition": "variant, condition position, condition id, snapshot run",
    "variant_classification": (
        "variant, classification type, term, submission, snapshot run"
    ),
    "locus_score": "variant or position, score name, source",
    "variant_population_frequency": "variant, population, source",
    "variant_feature_overlap": "variant, feature kind, feature",
    "benchmark_variant": "benchmark set, record",
    "embedding_split": "split file",
    "entity_relation": "relation kind, record, publication",
    "gene_expression_median": "gene, tissue, source",
    "tumor_sample": "sample barcode",
    "somatic_mutation": "sample, mutation record",
    "dms_assay": "assay",
    "dms_assay_mutant": "assay, mutant",
    "perturbation_sample": "sample",
    "perturbation_expression": "gene, drug, cell line, concentration, plate",
    "faers_case": "case version",
    "faers_case_drug": "case version, drug sequence, dose record",
    "faers_case_item": "case version, drug sequence, item kind, item",
    "clinical_trial": "study",
    "clinical_trial_outcome": "outcome",
    "clinical_trial_outcome_analysis": "analysis of an outcome",
    "protein_residue_score": "protein, fragment, residue, score name",
    "gene_dependency": "cell line, gene",
    "regulatory_element_gene_link": "element, target gene, biosample, cell type, score",
    "epitope": "epitope",
    "epitope_mhc_assay": "assay",
    "gene_disease_score_year": "gene, disease, association level, datasource, year",
}

# Domain columns (name, Spark type) per table; the generator adds the governance
# columns. A table without an entry has none declared yet.
GENOMICS_STRUCTURES = {
    "entity_id_crosswalk": [
        ("entity_type", "string"),
        ("entity_key", "string"),
        ("id_type", "string"),
        ("id_value", "string"),
        ("source_dataset", "string"),
        ("source_field", "string"),
        ("match_method", "string"),
        ("entities_sharing_id", "int"),
    ],
    "entity_claim": [
        ("entity_type", "string"),
        ("entity_key", "string"),
        ("field", "string"),
        ("value_text", "string"),
        ("value_number", "double"),
        ("value_date", "date"),
        ("value_type", "string"),
        ("source_dataset", "string"),
        ("source_field", "string"),
        ("source_rank", "int"),
        ("source_type", "string"),
        # the unbroken run of ClinVar snapshots of a ClinVar claim (null for others)
        ("first_source_snapshot", "string"),
        ("last_source_snapshot", "string"),
    ],
    "entity_name": [
        ("entity_type", "string"),
        ("entity_key", "string"),
        ("term", "string"),
        ("term_type", "string"),
        ("source_dataset", "string"),
        ("source_field", "string"),
        ("entities_sharing_term", "int"),
    ],
    "entity_derived_attribute": [
        ("entity_type", "string"),
        ("entity_key", "string"),
        ("attribute", "string"),
        ("value_text", "string"),
        ("value_number", "double"),
        ("value_boolean", "boolean"),
        ("value_type", "string"),
        ("method", "string"),
        ("matched_text", "string"),
        ("text_source", "string"),
        ("rule_name", "string"),
        ("rule_version", "string"),
        ("as_of_date", "date"),
    ],
    "ontology_relation": [
        ("ontology", "string"),
        ("parent_key", "string"),
        ("child_key", "string"),
        ("relation", "string"),
        ("source_dataset", "string"),
        ("source_field", "string"),
    ],
    "entity_coordinate": [
        ("entity_type", "string"),
        ("entity_key", "string"),
        ("feature_level", "string"),
        ("source_dataset", "string"),
        ("assembly", "string"),
        ("contig", "string"),
        ("start_position", "bigint"),
        ("end_position", "bigint"),
        ("interval_length", "bigint"),
        ("strand", "string"),
        ("coordinate_system", "string"),
        ("coordinate_conversion", "string"),
        ("is_primary", "boolean"),
        # the GenBank gi of the genomic contig (gene2refseq)
        ("contig_genbank_gi", "string"),
    ],
}

# Resolved fields of the gene master; each has `<field>_source` and `_method`.
GENE_FIELDS = (
    "symbol",
    "full_name",
    "gene_type",
    "ensembl_id",
    "hgnc_id",
    "description",
    "chromosome",
    "map_location",
)
TRANSCRIPT_FIELDS = (
    "gene_key",
    "protein_key",
    "transcript_type",
    "transcript_name",
    "version",
    "level",
)
PROTEIN_FIELDS = (
    "name",
    "length",
    "amino_acid_sequence",
    "description",
    "gene_symbol",
    "entry_name",
    "target_type",
    "tax_id",
)
DISEASE_FIELDS = ("name", "description", "ontology_prefix", "therapeutic_areas")
DRUG_FIELDS = (
    "name",
    "type",
    "smiles",
    "inchi",
    "inchi_key",
    "max_clinical_stage",
    "description",
    "parent_chembl_id",
)


def _resolved(fields):
    """Columns of resolved fields: the value, its source and its method."""
    return [
        column
        for field in fields
        for column in (
            (field, "string"),
            (f"{field}_source", "string"),
            (f"{field}_method", "string"),
        )
    ]


_GRCH38 = [
    ("grch38_contig", "string"),
    ("grch38_start_position", "bigint"),
    ("grch38_end_position", "bigint"),
    ("grch38_strand", "string"),
    ("grch38_source", "string"),
]
# The five masters (gene, transcript, protein, disease, drug) are one table:
# the resolved fields of every type side by side (a field two types share, such
# as `name` or `description`, is one column), the cytoband parts of genes and
# the GRCh38 interval of genes and transcripts.
MASTER_FIELDS = {
    "gene": GENE_FIELDS,
    "transcript": TRANSCRIPT_FIELDS,
    "protein": PROTEIN_FIELDS,
    "disease": DISEASE_FIELDS,
    "drug": DRUG_FIELDS,
}
ALL_MASTER_FIELDS = tuple(
    dict.fromkeys(field for fields in MASTER_FIELDS.values() for field in fields)
)
CYTOBAND_COLUMNS = ("cytoband_arm", "cytoband_band", "cytoband_sub_band")
# DepMap model columns of `cell_line` (source column -> Silver column); the model id
# is `cell_line_key`, the RRID is `cellosaur_id` and the cell line name `cell_name`.
DEPMAP_MODEL_COLUMNS = {
    "PatientID": "patient_id",
    "StrippedCellLineName": "stripped_cell_line_name",
    "CCLEName": "ccle_name",
    "DepmapModelType": "depmap_model_type",
    "ModelType": "model_type",
    "PediatricModelType": "pediatric_model_type",
    "OncotreeLineage": "oncotree_lineage",
    "OncotreePrimaryDisease": "oncotree_primary_disease",
    "OncotreeSubtype": "oncotree_subtype",
    "OncotreeCode": "oncotree_code",
    "Age": "age",
    "AgeCategory": "age_category",
    "Sex": "sex",
    "PatientRace": "patient_race",
    "PrimaryOrMetastasis": "primary_or_metastasis",
    "SourceType": "source_type",
    "SourceDetail": "source_detail",
    "CatalogNumber": "catalog_number",
    "SampleCollectionSite": "sample_collection_site",
    "ModelSubtypeFeatures": "model_subtype_features",
    "PatientSubtypeFeatures": "patient_subtype_features",
    "TissueOrigin": "tissue_origin",
    "ModelDerivationMaterial": "model_derivation_material",
    "ModelTreatment": "model_treatment",
    "PatientTreatmentStatus": "patient_treatment_status",
    "PatientTreatmentType": "patient_treatment_type",
    "PatientTreatmentDetails": "patient_treatment_details",
    "Stage": "stage",
    "StagingSystem": "staging_system",
    "PatientTumorGrade": "patient_tumor_grade",
    "PatientTreatmentResponse": "patient_treatment_response",
    "GrowthPattern": "growth_pattern",
    "OnboardedMedia": "onboarded_media",
    "FormulationID": "formulation_id",
    "SerumFreeMedia": "serum_free_media",
    "PlateCoating": "plate_coating",
    "EngineeredModel": "engineered_model",
    "EngineeredModelDetails": "engineered_model_details",
    "CulturedResistanceDrug": "cultured_resistance_drug",
    "PublicComments": "public_comments",
    "ModelIDAlias": "model_id_alias",
    "HCMIID": "hcmi_id",
    "SangerModelID": "sanger_model_id",
    "WTSIMasterCellID": "wtsi_master_cell_id",
    "COSMICID": "cosmic_id",
}
GENOMICS_STRUCTURES.update(
    {
        "entity_master": [
            ("entity_type", "string"),
            ("entity_key", "string"),
            ("key_source", "string"),
            *_resolved(ALL_MASTER_FIELDS),
            *[(name, "string") for name in CYTOBAND_COLUMNS],
            *_GRCH38,
        ],
        "protein_gene_link": [
            ("protein_key", "string"),
            ("gene_key", "string"),
            ("link_method", "string"),
            ("genes_sharing_symbol", "int"),
            ("source_dataset", "string"),
            ("source_field", "string"),
        ],
        # One row per feature and reference: `feature_id` names the feature,
        # `reference_kind` is evidence_code, pubmed_id or dbsnp_id; a feature
        # without a reference keeps one row with no reference.
        "protein_feature": [
            ("protein_key", "string"),
            ("feature_id", "string"),
            ("feature_type", "string"),
            ("location_raw", "string"),
            ("start_position", "int"),
            ("end_position", "int"),
            ("note", "string"),
            ("qualifiers", "string"),
            ("reference_kind", "string"),
            ("reference_value", "string"),
        ],
        # One row per cell line and driver (a cell line without a driver keeps one
        # row): the Tahoe lines with their drivers and every DepMap model.
        "cell_line": [
            ("cell_line_key", "string"),
            ("cell_name", "string"),
            ("cellosaur_id", "string"),
            ("organ", "string"),
            ("driver_gene_symbol", "string"),
            ("driver_variant_zygosity", "string"),
            ("driver_variant_type", "string"),
            ("driver_effect", "string"),
            ("driver_mechanism", "string"),
            ("driver_gene_type", "string"),
            ("in_tahoe", "boolean"),
            ("in_depmap", "boolean"),
            *[(name, "string") for name in DEPMAP_MODEL_COLUMNS.values()],
        ],
        # One row per test and link; `link_kind` is gene or condition.
        "genetic_test": [
            ("test_key", "string"),
            ("latest_version", "string"),
            ("versions", "int"),
            ("test_type", "string"),
            ("link_kind", "string"),
            ("gene_key", "string"),
            ("gene_symbol", "string"),
            ("disease_key", "string"),
            ("condition_name", "string"),
            ("mim_number", "string"),
            ("snomed_ct_id", "string"),
        ],
        "ontology_relation": [
            ("ontology", "string"),
            ("parent_key", "string"),
            ("child_key", "string"),
            ("relation", "string"),
            ("direction", "string"),
            ("source_dataset", "string"),
            ("source_field", "string"),
            # MedGen relation id, atom ids and the source type of the first atom
            *[
                (name, "string")
                for name in (
                    "relation_id",
                    "parent_atom_id",
                    "child_atom_id",
                    "parent_source_type",
                )
            ],
        ],
    }
)

VARIANT_FIELDS = ("variant_type", "rsid", "gene_key", "origin", "name")
# The seven STRING evidence channels, in the order of the source columns.
STRING_CHANNELS = (
    "neighborhood",
    "fusion",
    "cooccurence",
    "coexpression",
    "experimental",
    "database",
    "textmining",
)
# The source datasets that hold a variant: one boolean column per dataset.
VARIANT_SOURCE_FLAGS = {
    "clinvar.variant_summary": "in_clinvar",
    "gnomad.variants": "in_gnomad",
    "alphamissense.variant_scores": "in_alphamissense",
    "cadd.scores": "in_cadd",
    "dbvar.variants": "in_dbvar",
    "pharmgkb.variants": "in_pharmgkb",
    "long_range_benchmark.pathogenic_coding": "in_long_range_pathogenic_coding",
    "long_range_benchmark.pathogenic_non_coding": (
        "in_long_range_pathogenic_non_coding"
    ),
    "long_range_benchmark.causal_eqtl": "in_long_range_causal_eqtl",
    "clinvar_vs_benign.variants": "in_clinvar_vs_benign",
    "gnomad_balanced.variants": "in_gnomad_balanced",
    "gnomad_mtdna.variants": "in_gnomad_mtdna",
    "thousand_genomes.variants": "in_thousand_genomes",
}


def _text(*names):
    return [(name, "string") for name in names]


def _number(kind, *names):
    return [(name, kind) for name in names]


GENOMICS_STRUCTURES.update(
    {
        "variant": [
            ("variant_key", "string"),
            ("key_source", "string"),
            *_text("assembly", "contig"),
            ("position", "bigint"),
            *_text("reference_allele", "alternate_allele"),
            ("end_position", "bigint"),
            *[(flag, "boolean") for flag in VARIANT_SOURCE_FLAGS.values()],
            *_resolved(VARIANT_FIELDS),
        ],
        "variant_hgvs": [
            *_text("variant_key", "transcript_accession"),
            ("transcript_version", "int"),
            *_text("transcript_key", "gene_symbol", "coding_notation", "coding_region"),
            *_number(
                "int",
                "coding_start",
                "coding_start_offset",
                "coding_end",
                "coding_end_offset",
            ),
            *_text(
                "coding_edit_type",
                "coding_reference_base",
                "coding_alternate_base",
                "coding_inserted_bases",
            ),
            *_text("protein_notation", "protein_reference_amino_acid"),
            ("protein_position", "int"),
            ("protein_end_reference_amino_acid", "string"),
            ("protein_end_position", "int"),
            *_text(
                "protein_edit_type",
                "protein_alternate_amino_acid",
                "protein_inserted_amino_acids",
                "parse_status",
            ),
            *_text("source_dataset", "source_field"),
            *_text("first_source_snapshot", "last_source_snapshot"),
        ],
        "variant_condition": [
            ("variant_key", "string"),
            ("condition_position", "int"),
            *_text("condition_name", "clinvar_condition_accession", "condition_id"),
            *_text("disease_key", "disease_link_method"),
            ("is_generic_label", "boolean"),
            *_text("pairing_status", "source_dataset"),
            *_text("first_source_snapshot", "last_source_snapshot"),
        ],
        "variant_classification": [
            *_text("variant_key", "classification_type", "term", "review_status"),
            ("review_stars", "int"),
            ("last_evaluated", "date"),
            ("number_submitters", "int"),
            ("clinical_significance_simple", "string"),
            ("submission_accession", "string"),
            ("source_dataset", "string"),
            ("first_source_snapshot", "string"),
            ("last_source_snapshot", "string"),
        ],
        # A score of a variant (variant_key set) or of a genome position
        # (assembly, contig, position set).
        "locus_score": [
            ("variant_key", "string"),
            *_text("assembly", "contig"),
            ("position", "bigint"),
            ("score_name", "string"),
            ("score_value", "double"),
            *_text("score_label", "context", "source_dataset", "source_field"),
        ],
        # The reference bases around a variant (the GRCh38 window) and the flags and
        # shares that follow from them.
        "variant_sequence_window": [
            *_text("variant_key", "contig"),
            ("position", "bigint"),
            *_text("reference_base", "sequence_window"),
            ("reference_matches_genome", "boolean"),
            ("guanine_cytosine_share", "double"),
            ("is_cpg_site", "boolean"),
            ("homopolymer_length", "int"),
            ("is_transition", "boolean"),
            ("source_dataset", "string"),
        ],
        # One row per pair of amino acids (one letter codes): the BLOSUM62 score
        # and the property changes from the first to the second amino acid.
        "amino_acid_substitution": [
            *_text("from_amino_acid", "to_amino_acid"),
            ("blosum62_score", "int"),
            *_number(
                "double",
                "grantham_distance",
                "polarity_change",
                "hydropathy_change",
                "residue_volume_change",
            ),
            ("charge_change", "int"),
            ("source_dataset", "string"),
        ],
        "variant_population_frequency": [
            *_text("variant_key", "population", "measure"),
            ("allele_frequency", "double"),
            *_number("bigint", "allele_count", "allele_number", "homozygote_count"),
            *_text("filter_status", "source_dataset"),
        ],
        "variant_feature_overlap": [
            *_text(
                "variant_key",
                "feature_kind",
                "feature_key",
                "feature_type",
                "overlap_method",
                "source_dataset",
            ),
        ],
        "benchmark_variant": [
            *_text(
                "benchmark_set",
                "genomic_mutation_id",
                "variant_key",
                "assembly_basis",
                "contig",
            ),
            ("position", "bigint"),
            *_text("reference_allele", "alternate_allele", "label"),
            ("label_integer", "int"),
            *_text(
                "split",
                "source_label",
                "consequence",
                "review_status",
                "record_id",
                "gene",
                "omim",
                "pubmed_id",
            ),
            *_number("bigint", "sample_count", "total_sample_count"),
            *_number(
                "double",
                "frequency",
                "allele_count",
                "allele_number",
                "allele_frequency",
                "minor_allele_frequency",
                "minor_allele_count",
            ),
            ("tissue", "string"),
            *_number(
                "double",
                "distance_to_nearest_transcription_start_site",
                "gpn_star_v100",
                "gpn_star_p243",
                "gpn_star_m447",
            ),
            *_text("protein_id", "mutant"),
            ("protein_position", "int"),
            *_text("wild_type_aa", "mutant_aa"),
            ("sequence_length", "int"),
            ("stars", "int"),
            *_text("cluster", "shuffle_rank", "split_file", "source_dataset"),
            # the benchmark sets that hold the variant key of the record
            ("benchmark_set_count", "int"),
            ("is_in_several_benchmark_sets", "boolean"),
        ],
        "embedding_split": [
            ("split_file", "string"),
            ("matrix_rows", "int"),
            ("matrix_columns", "int"),
            *_text("index_values", "mean_embedding"),
            ("variant_rows", "bigint"),
            *_number("int", "distinct_index_values", "distinct_mean_embedding_values"),
        ],
        # The flat typed union of the gene-disease, drug-gene, pharmacogenomic,
        # phenotype, pathway-member, protein-interaction and ClinVar
        # variation-member records; a row
        # fills the columns of its own `relation_kind` and leaves the others
        # null. A name two kinds would share with a different meaning (score,
        # relation type, evidence) carries the kind. One row per publication
        # where a record names publications.
        "entity_relation": [
            *_text("relation_kind", "relation_subkind", "source_dataset"),
            # gene-disease
            *_text("gene_key", "disease_key", "source_gene_id", "source_disease_id"),
            *_text("gene_link_method", "disease_link_method"),
            ("gene_disease_score", "double"),
            *_number("bigint", "evidence_count", "supporting_count"),
            *_text(
                "gene_disease_relation_type",
                "classification",
                "mode_of_inheritance",
                "evaluation_date",
                "study_id",
                "aggregation_value",
                "report_url",
                "comment",
            ),
            # drug-gene
            *_text("drug_key", "source_drug_id", "drug_link_method"),
            *_text("drug_gene_relation_type", "relation_detail", "evidence_level"),
            *_text("labeling_sections", "therapeutic_area", "pubmed_id"),
            # pharmacogenomic association and phenotype annotation (a subject
            # and an object, or a subject and a phenotype)
            *_text("subject_type", "subject_id", "subject_name", "subject_key"),
            *_text("subject_source_id", "subject_link_method"),
            *_text("object_type", "object_id", "object_name", "object_key"),
            *_text("pharmacogenomic_evidence", "association"),
            *_text("pharmacokinetic", "pharmacodynamic"),
            *_text("phenotype_key"),
            ("is_negated", "boolean"),
            *_text("frequency", "onset", "sex", "modifier", "aspect"),
            *_text("phenotype_evidence", "reference", "biocuration"),
            # pathway member
            *_text("member_type", "member_key", "member_id_type", "member_id"),
            *_text("member_link_method", "pathway_key", "pathway_evidence", "species"),
            # protein interaction
            *_text("interaction_id", "interactor_a_id", "interactor_b_id"),
            *_text("interactor_a_protein_id", "interactor_b_protein_id"),
            *_text("protein_a_key", "protein_b_key", "gene_a_key", "gene_b_key"),
            *_text("experimental_system", "experimental_system_type", "throughput"),
            ("interaction_score", "double"),
            *[(f"channel_{name}_score", "int") for name in STRING_CHANNELS],
            ("combined_score", "int"),
            *_text(
                "author",
                "publication_source",
                "modification",
                "qualifications",
                "tags",
                "source_database",
                "organism_a",
                "organism_b",
                "ontology_term_ids",
                "ontology_term_names",
                "ontology_term_categories",
                "ontology_term_qualifier_ids",
                "ontology_term_qualifier_names",
                "ontology_term_types",
            ),
            # ClinVar variation member (a complex variation and one of its alleles)
            ("variation_interpreted", "boolean"),
            # the link of an object (trial condition or intervention, drug B of a
            # drug interaction)
            ("object_link_method", "string"),
            # homology (Ensembl Compara): identity of gene A to gene B and back
            *_number("double", "percent_identity", "homology_percent_identity"),
            *_number(
                "double",
                "gene_order_conservation_score",
                "whole_genome_alignment_coverage",
            ),
            ("is_high_confidence", "boolean"),
            # source labels of a gene-disease record (ClinGen) and the gene region
            *_text("source_gene_symbol", "source_disease_name"),
            *_text("standard_operating_procedure", "cytogenetic_band"),
            ("genomic_location", "string"),
            # Open Targets: association novelty, GWAS evidence fields, mechanism target
            ("novelty_score", "double"),
            *_text("target_from_source_id", "disease_from_source_mapped_id"),
            *_text("datatype_id", "curation_date", "publication_date"),
            ("resource_score", "double"),
            *_text("quality_controls", "target_name", "target_type"),
            # CPIC pair attributes
            *_text("clinpgx_level", "pharmacogenomic_testing"),
            *_number("boolean", "used_for_recommendation", "is_provisional"),
            # HPO phenotype name of a gene annotation
            ("phenotype_name", "string"),
            # BioGRID interactor details (A and B)
            *[
                (f"{name}_{side}", "string")
                for name in (
                    "source_gene",
                    "systematic_name",
                    "official_symbol",
                    "synonyms",
                    "swiss_prot_accessions",
                    "trembl_accessions",
                    "refseq_accessions",
                )
                for side in ("a", "b")
            ],
        ],
        "gene_expression_median": [
            *_text("gene_key", "gene_ensembl_id", "gene_symbol", "tissue_key"),
            ("median_transcripts_per_million", "double"),
            *_text("gene_link_method", "source_dataset"),
        ],
        "tumor_sample": [
            *_text(
                "sample_barcode",
                "participant_barcode",
                "project",
                "tissue_source_site",
                "cohort",
                "sample_type_code",
                "vial",
                "portion",
                "analyte",
                "plate",
                "center",
                "parse_status",
            ),
            ("mutation_records", "bigint"),
            ("source_dataset", "string"),
        ],
        "somatic_mutation": [
            *_text("sample_barcode", "gene_symbol", "gene_key", "gene_link_method"),
            *_text("ensembl_gene_id", "assembly", "contig"),
            *_number("bigint", "start_position", "end_position"),
            *_text("strand", "variant_classification", "variant_type"),
            *_text("reference_allele", "tumor_allele1", "tumor_allele2", "rsid"),
            *_text(
                "coding_change_notation",
                "protein_change_short_notation",
                "protein_reference_amino_acid",
            ),
            ("protein_position", "int"),
            *_text(
                "protein_alternate_amino_acid",
                "protein_edit_type",
                "transcript_key",
                "transcript_source_id",
            ),
            ("exon_number", "string"),
            *_number("int", "exon_index", "exon_count"),
            *_number("int", "tumor_depth", "tumor_ref_count", "tumor_alt_count"),
            *_text(
                "impact",
                "filter_status",
                "variant_key",
                "variant_link_method",
                "source_dataset",
            ),
        ],
        "dms_assay": [
            *_text("assay_set", "assay_id", "assay_index"),
            *_text("assay_filename", "uniprot_id", "protein_key", "taxon"),
            *_text("source_organism", "target_sequence"),
            ("sequence_length", "int"),
            ("includes_multiple_mutants", "boolean"),
            *_number("int", "total_mutants", "single_mutants", "multiple_mutants"),
            ("binarization_cutoff", "double"),
            *_text("binarization_method", "first_author", "title"),
            ("publication_year", "int"),
            *_text(
                "journal",
                "region_mutated",
                "molecule_name",
                "selection_assay",
                "selection_type",
                "coarse_selection_type",
                "alignment_filename",
            ),
            *_number("int", "alignment_start", "alignment_end", "alignment_length"),
            *_number("double", "alignment_bit_score", "alignment_theta"),
            ("alignment_sequence_count", "int"),
            ("alignment_percent_coverage", "double"),
            ("alignment_coverage_count", "int"),
            ("alignment_effective_sequences", "double"),
            ("alignment_effective_sequences_per_length", "double"),
            ("alignment_effective_sequences_per_length_category", "string"),
            ("alignment_significant_count", "int"),
            ("alignment_significant_per_length", "double"),
            *_text(
                "raw_scan_filename",
                "raw_scan_phenotype_name",
                "raw_scan_directionality",
                "raw_scan_mutant_column",
                "weight_file_name",
                "protein_structure_file",
                "protein_structure_range",
                "proteingym_version",
            ),
            ("raw_mutation_offset", "int"),
            ("eve_model_path", "string"),
            ("file_length", "int"),
            *_text("alignment_source", "source_dataset"),
        ],
        "dms_assay_mutant": [
            *_text("assay_set", "assay_id", "mutant"),
            ("mutation_count", "int"),
            ("wild_type_aa", "string"),
            ("position", "int"),
            ("mutant_aa", "string"),
            ("scan_score", "double"),
            ("scan_score_binarized", "int"),
            ("source_dataset", "string"),
        ],
        "perturbation_sample": [
            *_text("sample_id", "plate"),
            *_number(
                "double",
                "mean_gene_count",
                "mean_tscp_count",
                "mean_mread_count",
                "mean_pcnt_mito",
            ),
            *_text("drug_name", "drug_key", "drug_link_method", "drugname_drugconc"),
        ],
        "perturbation_expression": [
            *_text("gene_symbol", "gene_key", "gene_link_method"),
            *_number(
                "double",
                "base_mean",
                "log2_fold_change",
                "log2_fold_change_standard_error",
                "statistic",
            ),
            *_number("double", "p_value", "adjusted_p_value"),
            ("plate", "string"),
            *_number("int", "n_cells_treated", "n_cells_control"),
            *_text("cell_line_key", "cellosaur_id", "cell_name_vevo"),
            *_text("drug_name", "drug_key", "drug_link_method"),
            ("concentration", "double"),
            ("concentration_unit", "string"),
        ],
        "faers_case": [
            *_text(
                "quarter",
                "primary_id",
                "case_id",
                "case_version",
                "initial_or_followup",
            ),
            *_text(
                "event_date_raw",
                "manufacturer_date_raw",
                "initial_fda_date_raw",
                "fda_date_raw",
                "report_date_raw",
            ),
            ("event_date", "date"),
            ("manufacturer_date", "date"),
            ("initial_fda_date", "date"),
            ("fda_date", "date"),
            ("report_date", "date"),
            *_text("report_code", "manufacturer_number", "manufacturer_sender"),
            ("age", "double"),
            *_text("age_unit", "age_group", "sex", "electronic_submission"),
            ("weight", "double"),
            *_text(
                "weight_unit",
                "occupation_code",
                "reporter_country",
                "occurrence_country",
            ),
            *_text(
                "authority_number",
                "literature_reference",
                "sent_to_manufacturer",
            ),
        ],
        "faers_case_drug": [
            *_text(
                "quarter",
                "primary_id",
                "case_id",
                "drug_sequence",
                "role_code",
                "drug_name",
            ),
            ("dose_record_number", "int"),
            *_text(
                "active_ingredient",
                "drug_name_validation_code",
                "route",
                "dose_verbatim_text",
            ),
            ("cumulative_dose", "double"),
            *_text("cumulative_dose_unit", "dechallenge", "rechallenge", "lot_number"),
            *_text("expiry_date_raw", "new_drug_application_number"),
            ("dose_amount", "double"),
            *_text(
                "dose_unit",
                "dose_form",
                "dose_frequency",
                "drug_key",
                "drug_link_method",
            ),
        ],
        # The reactions, outcomes and report sources of a case, and the
        # indications and therapies of a drug sequence, as rows; `item_kind`
        # names the list. Case items carry no drug sequence.
        "faers_case_item": [
            *_text("quarter", "primary_id", "case_id", "drug_sequence"),
            *_text("item_kind", "item_value", "drug_recurrence_action"),
            *_text(
                "therapy_start_date_raw",
                "therapy_end_date_raw",
                "therapy_duration",
                "therapy_duration_unit",
            ),
        ],
    }
)

# Clinical trial columns (AACT studies and the 1:1 eligibilities): source column ->
# Silver column; an abbreviation of the source is spelled out.
TRIAL_STUDY_COLUMNS = {
    "nlm_download_date_description": "nlm_download_date_description",
    "study_first_submitted_date": "study_first_submitted_date",
    "results_first_submitted_date": "results_first_submitted_date",
    "disposition_first_submitted_date": "disposition_first_submitted_date",
    "last_update_submitted_date": "last_update_submitted_date",
    "study_first_submitted_qc_date": "study_first_submitted_quality_check_date",
    "study_first_posted_date": "study_first_posted_date",
    "study_first_posted_date_type": "study_first_posted_date_type",
    "results_first_submitted_qc_date": "results_first_submitted_quality_check_date",
    "results_first_posted_date": "results_first_posted_date",
    "results_first_posted_date_type": "results_first_posted_date_type",
    "disposition_first_submitted_qc_date": (
        "disposition_first_submitted_quality_check_date"
    ),
    "disposition_first_posted_date": "disposition_first_posted_date",
    "disposition_first_posted_date_type": "disposition_first_posted_date_type",
    "last_update_submitted_qc_date": "last_update_submitted_quality_check_date",
    "last_update_posted_date": "last_update_posted_date",
    "last_update_posted_date_type": "last_update_posted_date_type",
    "start_month_year": "start_month_year",
    "start_date_type": "start_date_type",
    "start_date": "start_date",
    "verification_month_year": "verification_month_year",
    "verification_date": "verification_date",
    "completion_month_year": "completion_month_year",
    "completion_date_type": "completion_date_type",
    "completion_date": "completion_date",
    "primary_completion_month_year": "primary_completion_month_year",
    "primary_completion_date_type": "primary_completion_date_type",
    "primary_completion_date": "primary_completion_date",
    "target_duration": "target_duration",
    "study_type": "study_type",
    "acronym": "acronym",
    "baseline_population": "baseline_population",
    "brief_title": "brief_title",
    "official_title": "official_title",
    "overall_status": "overall_status",
    "last_known_status": "last_known_status",
    "phase": "phase",
    "enrollment": "enrollment",
    "enrollment_type": "enrollment_type",
    "source": "sponsor_source",
    "limitations_and_caveats": "limitations_and_caveats",
    "number_of_arms": "number_of_arms",
    "number_of_groups": "number_of_groups",
    "why_stopped": "why_stopped",
    "has_expanded_access": "has_expanded_access",
    "expanded_access_type_individual": "expanded_access_type_individual",
    "expanded_access_type_intermediate": "expanded_access_type_intermediate",
    "expanded_access_type_treatment": "expanded_access_type_treatment",
    "has_dmc": "has_data_monitoring_committee",
    "is_fda_regulated_drug": "is_fda_regulated_drug",
    "is_fda_regulated_device": "is_fda_regulated_device",
    "is_unapproved_device": "is_unapproved_device",
    "is_ppsd": "is_pediatric_postmarket_surveillance_device",
    "is_us_export": "is_us_export",
    "biospec_retention": "biospecimen_retention",
    "biospec_description": "biospecimen_description",
    "ipd_time_frame": "individual_participant_data_time_frame",
    "ipd_access_criteria": "individual_participant_data_access_criteria",
    "ipd_url": "individual_participant_data_url",
    "plan_to_share_ipd": "plan_to_share_individual_participant_data",
    "plan_to_share_ipd_description": (
        "plan_to_share_individual_participant_data_description"
    ),
    "created_at": "registry_created_at",
    "updated_at": "registry_updated_at",
    "source_class": "sponsor_source_class",
    "delayed_posting": "delayed_posting",
    "expanded_access_nctid": "expanded_access_nct_id",
    "expanded_access_status_for_nctid": "expanded_access_status_for_nct_id",
    "fdaaa801_violation": "fda_amendments_act_801_violation",
    "baseline_type_units_analyzed": "baseline_type_units_analyzed",
    "patient_registry": "patient_registry",
}
TRIAL_ELIGIBILITY_COLUMNS = {
    "sampling_method": "sampling_method",
    "gender": "eligible_gender",
    "minimum_age": "minimum_age",
    "maximum_age": "maximum_age",
    "healthy_volunteers": "healthy_volunteers",
    "population": "eligible_population",
    "criteria": "eligibility_criteria",
    "gender_description": "gender_description",
    "gender_based": "gender_based",
    "adult": "accepts_adults",
    "child": "accepts_children",
    "older_adult": "accepts_older_adults",
}
# IEDB columns (source column -> Silver column) of the epitope export and of the
# MHC ligand assays.
IEDB_EPITOPE_COLUMNS = {
    "Epitope_Object_Type": "epitope_object_type",
    "Epitope_Name": "epitope_name",
    "Epitope_Modified_Residue_s": "epitope_modified_residues",
    "Epitope_Modifications": "epitope_modifications",
    "Epitope_Starting_Position": "epitope_starting_position",
    "Epitope_Ending_Position": "epitope_ending_position",
    "Epitope_IRI": "epitope_iri",
    "Epitope_Synonyms": "epitope_synonyms",
    "Epitope_Source_Molecule": "source_molecule",
    "Epitope_Source_Molecule_IRI": "source_molecule_iri",
    "Epitope_Molecule_Parent": "molecule_parent",
    "Epitope_Molecule_Parent_IRI": "molecule_parent_iri",
    "Epitope_Source_Organism": "source_organism",
    "Epitope_Source_Organism_IRI": "source_organism_iri",
    "Epitope_Species": "species",
    "Epitope_Species_IRI": "species_iri",
    "Related_Object_Epitope_Relation": "related_object_epitope_relation",
    "Related_Object_Object_Type": "related_object_type",
    "Related_Object_Name": "related_object_name",
    "Related_Object_Starting_Position": "related_object_starting_position",
    "Related_Object_Ending_Position": "related_object_ending_position",
    "Related_Object_IRI": "related_object_iri",
    "Related_Object_Synonyms": "related_object_synonyms",
    "Related_Object_Source_Molecule": "related_object_source_molecule",
    "Related_Object_Source_Molecule_IRI": "related_object_source_molecule_iri",
    "Related_Object_Molecule_Parent": "related_object_molecule_parent",
    "Related_Object_Molecule_Parent_IRI": "related_object_molecule_parent_iri",
    "Related_Object_Source_Organism": "related_object_source_organism",
    "Related_Object_Source_Organism_IRI": "related_object_source_organism_iri",
    "Related_Object_Species": "related_object_species",
    "Related_Object_Species_IRI": "related_object_species_iri",
}
IEDB_ASSAY_COLUMNS = {
    "Reference_PMID": "reference_pubmed_id",
    "Reference_Date": "reference_date",
    "Epitope_Object_Type": "epitope_object_type",
    "Epitope_Name": "epitope_name",
    "Epitope_Reference_Name": "epitope_reference_name",
    "Epitope_Modified_residues": "epitope_modified_residues",
    "Epitope_Modifications": "epitope_modifications",
    "Epitope_Starting_Position": "epitope_starting_position",
    "Epitope_Ending_Position": "epitope_ending_position",
    "Epitope_Source_Molecule": "source_molecule",
    "Epitope_Source_Molecule_IRI": "source_molecule_iri",
    "Epitope_Molecule_Parent": "molecule_parent",
    "Epitope_Molecule_Parent_IRI": "molecule_parent_iri",
    "Epitope_Source_Organism": "source_organism",
    "Epitope_Species": "species",
    "Epitope_Species_IRI": "species_iri",
    "Related_Object_Epitope_Relation": "related_object_epitope_relation",
    "Related_Object_Name": "related_object_name",
    "Host_Name": "host_name",
    "Host_IRI": "host_iri",
    "in_vivo_Process_Process_Type": "in_vivo_process_type",
    "in_vivo_Process_Disease": "in_vivo_process_disease",
    "in_vivo_Process_Disease_IRI": "in_vivo_process_disease_iri",
    "Assay_Method": "assay_method",
    "Assay_Response_measured": "assay_response_measured",
    "Assay_Qualitative_Measurement": "assay_qualitative_measurement",
    "Assay_Measurement_Inequality": "assay_measurement_inequality",
    "Assay_Quantitative_measurement": "assay_quantitative_measurement",
    "Assay_Units": "assay_units",
    "Antigen_Presenting_Cell_Name": "antigen_presenting_cell_name",
    "MHC_Restriction_Name": "mhc_restriction_name",
    "MHC_Restriction_Class": "mhc_restriction_class",
    "MHC_Restriction_Evidence_Code": "mhc_restriction_evidence_code",
}
# The 1:1 study design (AACT designs).
TRIAL_DESIGN_COLUMNS = {
    "allocation": ("allocation", "string"),
    "intervention_model": ("intervention_model", "string"),
    "observational_model": ("observational_model", "string"),
    "primary_purpose": ("primary_purpose", "string"),
    "time_perspective": ("time_perspective", "string"),
    "masking": ("masking", "string"),
    "masking_description": ("masking_description", "string"),
    "intervention_model_description": ("intervention_model_description", "string"),
    "subject_masked": ("is_subject_masked", "boolean"),
    "caregiver_masked": ("is_caregiver_masked", "boolean"),
    "investigator_masked": ("is_investigator_masked", "boolean"),
    "outcomes_assessor_masked": ("is_outcomes_assessor_masked", "boolean"),
}
TRIAL_OUTCOME_COLUMNS = {
    "outcome_type": ("outcome_type", "string"),
    "title": ("title", "string"),
    "description": ("description", "string"),
    "time_frame": ("time_frame", "string"),
    "population": ("analysis_population", "string"),
    "anticipated_posting_date": ("anticipated_posting_date", "string"),
    "anticipated_posting_month_year": ("anticipated_posting_month_year", "string"),
    "units": ("unit", "string"),
    "units_analyzed": ("units_analyzed", "string"),
    "dispersion_type": ("dispersion_type", "string"),
    "param_type": ("parameter_type", "string"),
}
TRIAL_OUTCOME_ANALYSIS_COLUMNS = {
    "outcome_id": ("outcome_id", "string"),
    "non_inferiority_type": ("non_inferiority_type", "string"),
    "non_inferiority_description": ("non_inferiority_description", "string"),
    "param_type": ("parameter_type", "string"),
    "param_value": ("parameter_value", "double"),
    "dispersion_type": ("dispersion_type", "string"),
    "dispersion_value": ("dispersion_value", "double"),
    "p_value_modifier": ("p_value_modifier", "string"),
    "p_value": ("p_value", "double"),
    "p_value_raw": ("p_value_native", "string"),
    "p_value_description": ("p_value_description", "string"),
    "ci_n_sides": ("confidence_interval_sides", "string"),
    "ci_percent": ("confidence_interval_percent", "double"),
    "ci_lower_limit": ("confidence_interval_lower_limit", "double"),
    "ci_lower_limit_raw": ("confidence_interval_lower_limit_native", "string"),
    "ci_upper_limit": ("confidence_interval_upper_limit", "double"),
    "ci_upper_limit_raw": ("confidence_interval_upper_limit_native", "string"),
    "ci_upper_limit_na_comment": (
        "confidence_interval_upper_limit_missing_comment",
        "string",
    ),
    "method": ("method", "string"),
    "method_description": ("method_description", "string"),
    "estimate_description": ("estimate_description", "string"),
    "groups_description": ("groups_description", "string"),
    "other_analysis_description": ("other_analysis_description", "string"),
}
GENOMICS_STRUCTURES.update(
    {
        # One wide row per registered study, with its eligibility and its design.
        "clinical_trial": [
            ("nct_id", "string"),
            *[(name, "string") for name in TRIAL_STUDY_COLUMNS.values()],
            *[(name, "string") for name in TRIAL_ELIGIBILITY_COLUMNS.values()],
            *TRIAL_DESIGN_COLUMNS.values(),
            ("source_dataset", "string"),
        ],
        "clinical_trial_outcome": [
            *_text("outcome_id", "nct_id"),
            *TRIAL_OUTCOME_COLUMNS.values(),
            ("source_dataset", "string"),
        ],
        "clinical_trial_outcome_analysis": [
            *_text("analysis_id", "nct_id"),
            *TRIAL_OUTCOME_ANALYSIS_COLUMNS.values(),
            ("source_dataset", "string"),
        ],
        # A per-residue score of a protein model (AlphaFold pLDDT and its band).
        "protein_residue_score": [
            *_text("protein_key", "uniprot_accession", "protein_link_method"),
            ("fragment", "string"),
            ("residue_number", "int"),
            *_text("residue", "score_name"),
            ("score_value", "double"),
            *_text("score_band", "source_dataset"),
        ],
        # The CRISPR gene effect of a gene in a cell line (DepMap Chronos score).
        "gene_dependency": [
            *_text("cell_line_key", "gene_key", "gene_symbol", "ncbi_gene_id"),
            ("gene_link_method", "string"),
            ("gene_effect", "double"),
            ("source_dataset", "string"),
        ],
        # A predicted enhancer-gene link of one biosample (ENCODE-rE2G).
        "regulatory_element_gene_link": [
            *_text("element_key", "contig"),
            *_number("bigint", "start_position", "end_position"),
            *_text("element_class", "gene_key", "gene_link_method"),
            *_text("target_gene_symbol", "target_gene_ensembl_id"),
            ("target_gene_transcription_start_site", "bigint"),
            ("is_self_promoter", "boolean"),
            *_text("biosample", "cell_type"),
            ("score", "double"),
            ("source_dataset", "string"),
        ],
        "epitope": [
            ("epitope_id", "string"),
            *[(name, "string") for name in IEDB_EPITOPE_COLUMNS.values()],
            *_text("protein_key", "protein_link_method", "source_dataset"),
        ],
        # The yearly Open Targets association score of a gene and a disease; the
        # keys and link methods are on the `entity_relation` row of the association.
        # A row per change of a value (first, last, after a gap): a year in between
        # repeats the row before it.
        "gene_disease_score_year": [
            *_text("source_gene_id", "source_disease_id"),
            *_text("association_level", "datasource_id"),
            ("year", "int"),
            *_number("double", "association_score", "novelty", "yearly_evidence_count"),
            ("source_dataset", "string"),
        ],
        "epitope_mhc_assay": [
            *_text("assay_id", "epitope_id"),
            *[(name, "string") for name in IEDB_ASSAY_COLUMNS.values()],
            *_text("protein_key", "protein_link_method", "source_dataset"),
        ],
    }
)

# Tables whose domain columns are all computed in Silver.
GENOMICS_DERIVED_TABLES = {"entity_derived_attribute"}
# Computed columns of the other declared tables (and every `_source`/`_method`).
GENOMICS_DERIVED_COLUMNS = {
    "entities_sharing_id",
    "entities_sharing_term",
    "source_rank",
    "interval_length",
    "is_primary",
    "key_source",
    "cytoband_arm",
    "cytoband_band",
    "cytoband_sub_band",
    "grch38_contig",
    "grch38_start_position",
    "grch38_end_position",
    "grch38_strand",
    "versions",
    "latest_version",
    "link_method",
    "genes_sharing_symbol",
    "feature_id",
    "reference_kind",
    "link_kind",
    "item_kind",
    "relation_kind",
    "relation_subkind",
    "disease_link_method",
    "gene_link_method",
    "drug_link_method",
    "member_link_method",
    "subject_link_method",
    "variant_link_method",
    "object_link_method",
    "protein_link_method",
    "score_band",
    "in_tahoe",
    "in_depmap",
    "is_generic_label",
    "pairing_status",
    "parse_status",
    "review_stars",
    "is_negated",
    "variant_rows",
    "distinct_index_values",
    "distinct_mean_embedding_values",
    "mutation_records",
    "benchmark_set_count",
    "is_in_several_benchmark_sets",
    *VARIANT_SOURCE_FLAGS.values(),
}


def genomics_target_schema(table: str) -> str:
    if table in GENOMICS_REFERENCE_TABLES:
        return GENOMICS_REFERENCE_SCHEMA
    if table in GENOMICS_MAIN_TABLES:
        return GENOMICS_SCHEMA
    message = f"{table!r} is not a declared genomics Silver table"
    raise KeyError(message)


# COMMAND ----------

# DBTITLE 1,Genomics Silver -- Source check (strict)


def read_genomics_bronze(table: str):
    return read_bronze(table, schema=GENOMICS_BRONZE_SCHEMA)


def bronze_table_name(source_dataset: str) -> str:
    """`ncbi_gene.gene_info` -> `ncbi_gene_gene_info`."""
    return source_dataset.replace(".", "_")


# COMMAND ----------

# DBTITLE 1,Genomics Silver -- Rules file: load, check, precedence

_RULE_SECTIONS = (
    "version",
    "clinvar_current_snapshot",
    "crosswalk_method_precedence",
    "placeholders",
    "assembly_labels",
    "ucsc_assembly_names",
    "clinvar_review_stars",
    "id_type_aliases",
    "string_alias_id_types",
    "text_rules",
    "cytoband_limits",
    "primary_function",
    "druggability",
    "precedence",
    "generic_condition_labels",
    "pathogenic_terms",
    "frequency_bands",
    "frequency_band_default",
    "truthy_values",
    "gene_database_id_types",
    "gene_well_annotated_minimum",
    "condition_database_id_types",
    "variant_well_annotated_minimum",
    "function_keyword_flags",
    "well_characterized_minimum",
    "detailed_description_length",
    "gene_importance",
    "gene_annotation_quality",
    "gene_annotation_quality_default",
    "primary_gene_category",
    "primary_gene_category_default",
    "clinical_significance_labels",
    "clinical_significance_label_default",
    "pathogenic_labels",
    "benign_labels",
    "vus_labels",
    "origin_flags",
    "variant_type_flags",
    "review_quality_tiers",
    "review_quality_tier_default",
    "recent_evaluation_days",
    "conservation",
    "frequency_flags",
    "mutation_severity",
    "loss_of_function_edit_types",
    "splice_affecting_regions",
    "protein_impact_categories",
    "predicted_pathogenicity_with_conservation",
    "predicted_pathogenicity_without_conservation",
    "predicted_pathogenicity_default",
    "high_impact_from",
    "very_high_impact_from",
    "tissue_specificity",
    "tissue_specificity_default",
    "cancer_mutation",
    "frequently_mutated_minimum",
    "frequently_tested_minimum",
    "pharmacogene",
    "clinvar_snapshot_dates",
    "dbvar_assembly_by_study",
    "clinical_features",
    "disease_features",
    "pharmacogene_features",
    "variant_impact_features",
    "structural_variant_features",
    "pharmacogene_gene_features",
    "drug_response_features",
    "expression_features",
    "protein_family_features",
    "genetic_test_features",
    "cancer_features",
    "population_features",
    "orthologue_depth",
    "gene_essentiality",
    "plddt_bands",
)

# Band lists of the feature rules: `from` falls (first match wins).
_FEATURE_BANDS = (
    ("clinical_features", "expression_context"),
    ("clinical_features", "mutation_burden"),
    ("disease_features", "disease_count_category"),
    ("disease_features", "association_strength"),
    ("disease_features", "disease_complexity"),
    ("disease_features", "disease_complexity_score"),
    ("disease_features", "priority_tier"),
    ("disease_features", "annotation_priority"),
    ("pharmacogene_features", "burden"),
    ("pharmacogene_features", "priority"),
    ("pharmacogene_features", "expression_breadth"),
    ("variant_impact_features", "impact_tier"),
    ("variant_impact_features", "disease_impact_category"),
    ("variant_impact_features", "gene_impact_burden"),
    ("variant_impact_features", "lof_tolerance"),
    ("structural_variant_features", "disruption"),
    ("structural_variant_features", "gene_count_points"),
    ("structural_variant_features", "pharmacogene_points"),
    ("structural_variant_features", "omim_gene_points"),
    ("structural_variant_features", "size_points"),
    ("pharmacogene_gene_features", "variant_impact_burden"),
    ("pharmacogene_gene_features", "cancer_mutation_burden"),
    ("pharmacogene_gene_features", "priority"),
    ("drug_response_features", "priority"),
    ("expression_features", "level_category"),
    ("expression_features", "significance_points"),
    ("genetic_test_features", "availability_category"),
    ("genetic_test_features", "disease_test_correlation"),
    ("genetic_test_features", "variant_test_coverage_level"),
    ("genetic_test_features", "population_test_priority"),
    ("genetic_test_features", "test_recommendation_tier"),
    ("cancer_features", "mutation_frequency_category"),
    ("population_features", "disease_allele_frequency"),
    ("population_features", "expression_frequency_correlation"),
    ("gene_essentiality", "classes"),
    ("plddt_bands", "bands"),
)


def load_genomics_rules() -> dict:
    return load_yaml(GENOMICS_RULES_PATH)


def genomics_rule_version(rules: dict) -> str:
    return str(rules["version"])


def as_of_text(rules: dict, rid: str) -> str:
    """The reference day (`yyyyMMdd`) of ages and date distances: `as_of_date` of the
    rules file, or the day of the run id when it is empty. One value for all
    notebooks, so a rerun on a later day can give the same result."""
    day = str(rules.get("as_of_date") or rid.split("-")[1][:8])
    return _dt.date.fromisoformat(day).strftime("%Y%m%d")


def _source_dataset_known(text: str, bronze_sources: dict, parts: int) -> bool:
    pieces = text.split(".")
    if len(pieces) != parts:
        return False
    source, dataset = pieces[0], pieces[1]
    return dataset in bronze_sources.get(source, [])


def validate_genomics_rules(rules: dict, bronze_sources: dict) -> list:
    """Problems in the rules file (empty = sound); `bronze_sources` is the
    Bronze SOURCES dict."""
    problems = [f"missing section {s!r}" for s in _RULE_SECTIONS if s not in rules]
    if problems:
        return problems
    if not isinstance(rules["version"], int):
        problems.append("version must be an integer")
    order = rules["crosswalk_method_precedence"]
    if not order or len(set(order)) != len(order):
        problems.append(f"crosswalk_method_precedence must be unique: {order}")
    for key in rules["placeholders"].get("by_column", {}):
        if not _source_dataset_known(key, bronze_sources, 3):
            problems.append(f"placeholder column {key!r} is not a Bronze column")
    for entry in rules["assembly_labels"]:
        try:
            _re.compile(entry["pattern"])
        except (_re.error, KeyError) as exc:
            problems.append(f"bad assembly label rule {entry!r}: {exc}")
    for status, stars in rules["clinvar_review_stars"].items():
        if not isinstance(stars, int) or not 0 <= stars <= 4:
            problems.append(f"review status {status!r} has stars {stars!r}")
    for label, canonical in rules["id_type_aliases"].items():
        if not isinstance(canonical, str) or label != label.lower() or " " in label:
            problems.append(f"bad id type alias {label!r}: {canonical!r}")
    patterns = [
        (f"text rule {group}.{name}", pattern)
        for group, group_rules in rules["text_rules"].items()
        for name, pattern in group_rules.items()
    ] + [
        ("string alias rule", entry.get("pattern", ""))
        for entry in rules["string_alias_id_types"]
    ]
    for label, pattern in patterns:
        try:
            _re.compile(pattern)
        except _re.error as exc:
            problems.append(f"{label}: {exc}")
    flags = set(rules["text_rules"].get("gene_function", {})) | set(
        rules["text_rules"].get("gene_location", {})
    )
    for table in ("primary_function", "druggability"):
        for entry in rules[table]:
            unknown = (set(entry.get("all", [])) | set(entry.get("none", []))) - flags
            if unknown:
                problems.append(f"{table}: unknown flag(s) {sorted(unknown)}")
    for table in ("frequency_bands",):
        limits = [entry.get("below") for entry in rules[table]]
        if not limits or limits != sorted(limits) or len(set(limits)) != len(limits):
            problems.append(f"{table}: limits must rise: {limits}")
    for group in ("origin_flags", "variant_type_flags"):
        for name, pattern in rules[group].items():
            try:
                _re.compile(pattern)
            except _re.error as exc:
                problems.append(f"{group}.{name}: {exc}")
    keywords = set(rules["text_rules"].get("gene_description_keywords", {}))
    missing = set(rules["function_keyword_flags"]) - keywords
    if missing:
        problems.append(f"function_keyword_flags: unknown flag(s) {sorted(missing)}")
    for entry in rules["primary_gene_category"]:
        for test in entry.get("any", []):
            if "flag" in test and test["flag"] not in keywords:
                problems.append(f"primary_gene_category: unknown flag {test['flag']!r}")
            if (
                "text" in test
                and test["text"] not in rules["text_rules"]["gene_category_text"]
            ):
                problems.append(
                    f"primary_gene_category: unknown text rule {test['text']!r}"
                )
            if (
                "disease" in test
                and test["disease"] not in rules["text_rules"]["disease_category"]
            ):
                problems.append(
                    f"primary_gene_category: unknown disease category {test['disease']!r}"
                )
    for name, entries in (
        ("gene_annotation_quality", rules["gene_annotation_quality"]),
        ("review_quality_tiers", rules["review_quality_tiers"]),
        (
            "predicted_pathogenicity_with_conservation",
            rules["predicted_pathogenicity_with_conservation"],
        ),
        (
            "predicted_pathogenicity_without_conservation",
            rules["predicted_pathogenicity_without_conservation"],
        ),
        (
            "gene_importance.disease_count_points",
            rules["gene_importance"]["disease_count_points"],
        ),
    ):
        starts = [entry["from"] for entry in entries]
        if starts != sorted(starts, reverse=True):
            problems.append(f"{name}: `from` values must fall: {starts}")
    for section, name in _FEATURE_BANDS:
        starts = [entry["from"] for entry in rules[section][name]]
        if starts != sorted(starts, reverse=True):
            problems.append(f"{section}.{name}: `from` values must fall: {starts}")
    ranks = [entry["rank"] for entry in rules["orthologue_depth"]["species"].values()]
    if len(set(ranks)) != len(rules["orthologue_depth"]["levels"]):
        problems.append(
            f"orthologue_depth: species ranks must name each level: {ranks}"
        )
    if set(rules["mutation_severity"]) != {
        "loss_of_function",
        "splice",
        "missense",
        "other",
    }:
        problems.append(
            "mutation_severity needs loss_of_function, splice, missense and other"
        )
    for entity, body in rules["precedence"].items():
        if isinstance(body, list):
            # a source order of whole datasets (`<source>.<dataset>`)
            for entry in body:
                if not _source_dataset_known(entry, bronze_sources, 2):
                    problems.append(f"{entity}: unknown source {entry!r}")
            continue
        for field, order in body.items():
            if not isinstance(order, list) or not order:
                problems.append(f"{entity}.{field}: empty precedence list")
                continue
            for entry in order:
                if not _source_dataset_known(entry, bronze_sources, 3):
                    problems.append(f"{entity}.{field}: unknown source {entry!r}")
    return problems


def precedence_rank(
    rules: dict,
    entity_type: str,
    field: str,
    source_dataset: str,
    source_field: str,
):
    """1-based place of the column in the field's precedence list; None if absent."""
    body = rules["precedence"].get(entity_type, {})
    order = body.get(field, []) if isinstance(body, dict) else []
    key = f"{source_dataset}.{source_field}"
    return order.index(key) + 1 if key in order else None


# COMMAND ----------

# DBTITLE 1,Genomics Silver -- Pure parsers: chromosome, keys, versions, lists

_AMINO_ACIDS = {
    "Ala": "A",
    "Arg": "R",
    "Asn": "N",
    "Asp": "D",
    "Cys": "C",
    "Gln": "Q",
    "Glu": "E",
    "Gly": "G",
    "His": "H",
    "Ile": "I",
    "Leu": "L",
    "Lys": "K",
    "Met": "M",
    "Phe": "F",
    "Pro": "P",
    "Ser": "S",
    "Thr": "T",
    "Trp": "W",
    "Tyr": "Y",
    "Val": "V",
    "Sec": "U",
    "Pyl": "O",
    "Ter": "*",
}


def one_letter_amino_acid(code):
    """`Arg` -> `R`, `Ter` -> `*`; a one-letter code is returned as it is."""
    if code is None:
        return None
    if code in _AMINO_ACIDS:
        return _AMINO_ACIDS[code]
    if len(code) == 1 and (code.isalpha() or code == "*"):
        return code.upper()
    return None


def normalise_chromosome(value):
    """`chr1` -> `1`, `M` -> `MT`; a long contig name keeps its case."""
    if value is None:
        return None
    text = str(value).strip()
    if text.lower().startswith("chr"):
        text = text[3:]
    if not text:
        return None
    if len(text) <= 2:
        text = text.upper()
    return "MT" if text == "M" else text


def variant_key(assembly, chromosome, position, reference, alternate):
    """`GRCh38:1:100:A:T`; None when a part is missing or the position is bad."""
    chrom = normalise_chromosome(chromosome)
    pos = None if position is None else str(position).strip()
    if pos is None or not _re.fullmatch(r"\d+", pos):
        return None
    parts = [assembly, chrom, pos, reference, alternate]
    if any(p is None or not str(p).strip() for p in parts):
        return None
    cleaned = [str(p).strip() for p in parts]
    cleaned[3] = cleaned[3].upper()
    cleaned[4] = cleaned[4].upper()
    return ":".join(cleaned)


def bed_to_closed(start, end):
    """0-based half-open interval (BED) -> 1-based closed interval."""
    return start + 1, end


def strip_version(accession):
    """`ENSG00000135596.20` -> (`ENSG00000135596`, `20`); no version -> None."""
    if accession is None:
        return None, None
    text = str(accession).strip()
    found = _re.fullmatch(r"(.+?)\.(\d+)", text)
    if found:
        return found.group(1), found.group(2)
    return (text or None), None


def split_values(text, separator="|", keep_empty=False):
    """Trimmed parts of a delimited text; `keep_empty` keeps list positions."""
    if text is None:
        return []
    parts = [p.strip() for p in str(text).split(separator)]
    return parts if keep_empty else [p for p in parts if p]


def parse_id_list(text, separators=",;|") -> list:
    """Trimmed ids of a list column delimited by any of the separators."""
    if text is None:
        return []
    parts = _re.split("[" + _re.escape(separators) + "]", str(text))
    return [p.strip() for p in parts if p.strip()]


def parse_xref_pairs(text, separator="|") -> list:
    """`DB:id` list -> [(label, value)]; the value keeps later colons (`HGNC:HGNC:5`)."""
    pairs = []
    for part in split_values(text, separator):
        label, colon, value = part.partition(":")
        if colon and label.strip() and value.strip():
            pairs.append((label.strip(), value.strip()))
    return pairs


def normalise_id_type(label, aliases: dict):
    """Lower-case id type, `_` for spaces and hyphens, then the alias map."""
    if label is None:
        return None
    text = _re.sub(r"[\s\-]+", "_", label.strip().lower())
    return aliases.get(text, text) if text else None


def normalise_hgnc(value):
    """`5`, `HGNC:5` and `HGNC:HGNC:5` -> `HGNC:5`; other text is kept."""
    if value is None:
        return None
    text = value.strip()
    found = _re.fullmatch(r"(?:HGNC:)*(\d+)", text)
    return f"HGNC:{found.group(1)}" if found else text


def assembly_label(raw, rules: dict):
    """Short assembly label from the rules; None when no rule matches."""
    if raw is None:
        return None
    for rule in rules["assembly_labels"]:
        if _re.search(rule["pattern"], raw):
            return rule["label"]
    return None


_GTF_PAIR = _re.compile(r'\s*([A-Za-z_]\w*)\s+(?:"([^"]*)"|([^;\s]+))\s*;?')


def parse_gtf_attributes(text) -> dict:
    """GTF `attributes` -> {key: [values]}; a repeated key (`tag`) keeps all."""
    found: dict = {}
    if not text:
        return found
    for pair in _GTF_PAIR.finditer(text):
        value = pair.group(2) if pair.group(2) is not None else pair.group(3)
        found.setdefault(pair.group(1), []).append(value)
    return found


# COMMAND ----------

# DBTITLE 1,Genomics Silver -- Pure parsers: ClinVar conditions, HGVS, TCGA barcode


def parse_clinvar_conditions(ids_text, names_text, accessions_text) -> list:
    """Pair the parallel ClinVar condition lists by position (`|` between
    conditions, `,` between ids); unequal lists give `count_mismatch`."""
    ids = split_values(ids_text, "|", keep_empty=True)
    names = split_values(names_text, "|", keep_empty=True)
    accessions = split_values(accessions_text, "|", keep_empty=True)
    paired = len(ids) == len(names) == len(accessions)
    rows = []
    for index in range(max(len(ids), len(names), len(accessions))):
        group = ids[index] if index < len(ids) else ""
        name = names[index] if index < len(names) else ""
        accession = accessions[index] if index < len(accessions) else ""
        rows.append(
            {
                "position": index + 1,
                "ids": [i.strip() for i in group.split(",") if i.strip()],
                "name": name or None,
                "accession": accession or None,
                "pairing_status": "paired" if paired else "count_mismatch",
            }
        )
    return rows


_POSITION = r"(?:[-*]?\d+(?:[+-]\d+)?)"
_CODING = _re.compile(
    rf"^c\.(?P<start>{_POSITION})(?:_(?P<end>{_POSITION}))?(?P<edit>.*)$"
)
_CODING_POSITION = _re.compile(r"^(?P<utr>[-*])?(?P<number>\d+)(?P<offset>[+-]\d+)?$")
_AMINO = r"(?:[A-Z][a-z]{2}|[A-Z*])"
_PROTEIN = _re.compile(
    rf"^p\.\(?(?P<ref1>{_AMINO})(?P<pos1>\d+)"
    rf"(?:_(?P<ref2>{_AMINO})(?P<pos2>\d+))?(?P<rest>.*?)\)?$"
)
_FRAMESHIFT = _re.compile(rf"^(?P<alt>{_AMINO})?fs")
_NAME = _re.compile(
    r"^(?P<transcript>[A-Za-z]{2}_\d+\.\d+)(?:\((?P<gene>[^)]+)\))?:"
    r"(?P<coding>c\.\S+)(?:\s+\((?P<protein>p\.[^)]*)\))?\s*$"
)

_CODING_KEYS = (
    "c_notation",
    "c_region",
    "c_start",
    "c_start_offset",
    "c_end",
    "c_end_offset",
    "c_edit_type",
    "c_reference",
    "c_alternate",
    "c_inserted",
)
_PROTEIN_KEYS = (
    "p_notation",
    "p_reference",
    "p_position",
    "p_end_reference",
    "p_end_position",
    "p_edit_type",
    "p_alternate",
    "p_inserted",
)


def _coding_position(text):
    found = _CODING_POSITION.match(text)
    if not found:
        return None, None, None
    number = int(found.group("number"))
    offset = int(found.group("offset")) if found.group("offset") else None
    if found.group("utr") == "-":
        number, region = -number, "five_prime_utr"
    elif found.group("utr") == "*":
        region = "three_prime_utr"
    else:
        region = "coding"
    return number, offset, ("intronic" if offset is not None else region)


def parse_hgvs_coding(text) -> dict:
    """`c.` notation -> position and edit parts; every key is present."""
    out = dict.fromkeys(_CODING_KEYS)
    found = _CODING.match(text.strip()) if text else None
    if not found:
        return out
    out["c_notation"] = text.strip()
    out["c_start"], out["c_start_offset"], out["c_region"] = _coding_position(
        found.group("start")
    )
    if found.group("end"):
        out["c_end"], out["c_end_offset"], _ = _coding_position(found.group("end"))
    edit = found.group("edit")
    substitution = _re.fullmatch(r"([ACGT])>([ACGT])", edit)
    if substitution:
        out["c_edit_type"] = "substitution"
        out["c_reference"], out["c_alternate"] = substitution.groups()
    elif edit.startswith("delins"):
        out["c_edit_type"], out["c_inserted"] = "delins", edit[6:] or None
    elif edit.startswith("del"):
        out["c_edit_type"] = "deletion"
    elif edit.startswith("dup"):
        out["c_edit_type"] = "duplication"
    elif edit.startswith("ins"):
        out["c_edit_type"], out["c_inserted"] = "insertion", edit[3:] or None
    elif edit.startswith("inv"):
        out["c_edit_type"] = "inversion"
    elif edit == "=":
        out["c_edit_type"] = "no_change"
    else:
        out["c_edit_type"] = "other"
    return out


def parse_hgvs_protein(text) -> dict:
    """`p.` notation (three- or one-letter codes) -> reference, position, edit."""
    out = dict.fromkeys(_PROTEIN_KEYS)
    found = _PROTEIN.match(text.strip()) if text else None
    if not found:
        return out
    out["p_notation"] = text.strip()
    out["p_reference"] = one_letter_amino_acid(found.group("ref1"))
    out["p_position"] = int(found.group("pos1"))
    if found.group("ref2"):
        out["p_end_reference"] = one_letter_amino_acid(found.group("ref2"))
        out["p_end_position"] = int(found.group("pos2"))
    rest = found.group("rest")
    frameshift = _FRAMESHIFT.match(rest)
    if rest == "=":
        out["p_edit_type"], out["p_alternate"] = "synonymous", out["p_reference"]
    elif rest == "?":
        out["p_edit_type"] = "unknown"
    elif rest.startswith("delins"):
        out["p_edit_type"], out["p_inserted"] = "delins", rest[6:] or None
    elif rest.startswith("del"):
        out["p_edit_type"] = "deletion"
    elif rest.startswith("dup"):
        out["p_edit_type"] = "duplication"
    elif rest.startswith("ins"):
        out["p_edit_type"], out["p_inserted"] = "insertion", rest[3:] or None
    elif "ext" in rest:
        out["p_edit_type"] = "extension"
    elif frameshift:
        out["p_edit_type"] = "frameshift"
        out["p_alternate"] = one_letter_amino_acid(frameshift.group("alt"))
    elif _re.fullmatch(_AMINO, rest):
        alternate = one_letter_amino_acid(rest)
        out["p_alternate"] = alternate
        out["p_edit_type"] = "nonsense" if alternate == "*" else "missense"
    else:
        out["p_edit_type"] = "other"
    return out


def parse_hgvs_name(text) -> dict:
    """A ClinVar name, `NM_014855.3(AP5Z1):c.80_83delinsTG (p.Arg27_...)`;
    `parse_status` is `ok`, `partial` (protein part unread) or `unparsed`."""
    out = {
        "transcript_accession": None,
        "transcript_version": None,
        "gene_symbol": None,
        **dict.fromkeys(_CODING_KEYS),
        **dict.fromkeys(_PROTEIN_KEYS),
        "parse_status": "unparsed",
    }
    found = _NAME.match(text.strip()) if text else None
    if not found:
        return out
    accession, version = strip_version(found.group("transcript"))
    out["transcript_accession"] = accession
    out["transcript_version"] = int(version) if version else None
    out["gene_symbol"] = found.group("gene")
    out.update(parse_hgvs_coding(found.group("coding")))
    if out["c_notation"] is None:
        return out
    out["parse_status"] = "ok"
    if found.group("protein"):
        out.update(parse_hgvs_protein(found.group("protein")))
        if out["p_notation"] is None:
            out["parse_status"] = "partial"
    return out


_TCGA_KEYS = (
    "project",
    "tissue_source_site",
    "participant_barcode",
    "sample_barcode",
    "sample_type_code",
    "vial",
    "portion",
    "analyte",
    "plate",
    "center",
)


def parse_tcga_barcode(barcode) -> dict:
    """`TCGA-NH-A5IV-01A-42D-A36X-10` -> its parts; `parse_status` is `ok`,
    `partial` (short barcode) or `unparsed`."""
    out = dict.fromkeys(_TCGA_KEYS)
    out["parse_status"] = "unparsed"
    parts = barcode.strip().split("-") if barcode else []
    if len(parts) < 4 or parts[0] != "TCGA":
        return out
    sample = _re.fullmatch(r"(\d{2})([A-Z])", parts[3])
    if not sample:
        return out
    out["project"], out["tissue_source_site"] = parts[0], parts[1]
    out["participant_barcode"] = "-".join(parts[:3])
    out["sample_barcode"] = "-".join(parts[:4])
    out["sample_type_code"], out["vial"] = sample.groups()
    if len(parts) > 4:
        portion = _re.fullmatch(r"(\d{2})([A-Z])", parts[4])
        if portion:
            out["portion"], out["analyte"] = portion.groups()
    if len(parts) > 5:
        out["plate"] = parts[5]
    if len(parts) > 6:
        out["center"] = parts[6]
    out["parse_status"] = "ok" if len(parts) == 7 else "partial"
    return out


# COMMAND ----------

# DBTITLE 1,Genomics Silver -- Claims and resolved masters (Spark)


def clean_placeholders(column, rules: dict, qualified: str | None = None):
    """Trimmed text, null for a placeholder; `qualified` adds the column's own."""
    values = set(rules["placeholders"]["general"])
    if qualified:
        values |= set(rules["placeholders"].get("by_column", {}).get(qualified, []))
    text = F.trim(F.col(column) if isinstance(column, str) else column)
    return F.when(text.isin(sorted(values)), F.lit(None).cast("string")).otherwise(text)


def register_bronze_read(qualified: str, text, parsed) -> None:
    """Register a lenient read of `<source>.<dataset>.<column>` (Bronze table
    `<source>_<dataset>`) for the rejected-values check."""
    dataset, column = qualified.rsplit(".", 1)
    register_lenient(qualified, bronze_table_name(dataset), text, parsed, column)


NUMBER_TEXT = r"^[-+]?(\d+(\.\d*)?|\.\d+)([eE][-+]?\d+)?$"


def typed_number(column, spark_type: str, rules: dict, qualified: str | None = None):
    """A cleaned text column as a number (`int`, `bigint` or `double`); null when
    the text is no number. The cast goes through double, so `12.0` and `.5` are
    read."""
    text = clean_placeholders(column, rules, qualified)
    number = text.rlike(NUMBER_TEXT)
    value = text.cast("double")
    if spark_type == "double":
        parsed = F.when(number, value)
    else:
        target = {"int": "int", "bigint": "long"}[spark_type]
        parsed = F.when(number, value.cast(target))
    if qualified:
        register_bronze_read(qualified, text, parsed)
    return parsed


def label_number(column, labels: dict, rules: dict, qualified: str):
    """An integer from a text label by the `labels` map; null for another label
    (counted by the rejected-values check)."""
    text = clean_placeholders(column, rules, qualified)
    parsed = F.lit(None).cast("int")
    for label, number in labels.items():
        parsed = F.when(text == label, F.lit(int(number))).otherwise(parsed)
    register_bronze_read(qualified, text, parsed)
    return parsed


# (entity type, field, source dataset) of every claim field that the code builds.
EXPECTED_CLAIMS = set()


def claim_fields_without_rows(claims) -> str:
    """The fields of `EXPECTED_CLAIMS` that have no row in the written claims."""
    found = {
        tuple(row)
        for row in claims.select("entity_type", "field", "source_dataset")
        .distinct()
        .collect()
    }
    return str(sorted(EXPECTED_CLAIMS - found))


def claims_frame(
    df,
    *,
    entity_type: str,
    key_col: str,
    fields: dict,
    source_dataset: str,
    rules: dict,
    numeric_fields=(),
    source_type: str = "source",
    snapshot_col: str | None = None,
):
    """One claim row per entity, field and value; `fields` maps a field to its
    source column (a dict, or a list of pairs when a field has several columns).
    A null or placeholder gives no row. `snapshot_col` names the ClinVar snapshot
    column of the frame (`source_snapshot` is null without it)."""
    snapshot = F.col(snapshot_col) if snapshot_col else F.lit(None).cast("string")
    parts = []
    for field, column in fields.items() if isinstance(fields, dict) else fields:
        EXPECTED_CLAIMS.add((entity_type, field, source_dataset))
        value = clean_placeholders(column, rules, f"{source_dataset}.{column}")
        numeric = field in numeric_fields
        rank = precedence_rank(rules, entity_type, field, source_dataset, column)
        parts.append(
            df.select(
                F.lit(entity_type).alias("entity_type"),
                F.col(key_col).cast("string").alias("entity_key"),
                F.lit(field).alias("field"),
                value.alias("value_text"),
                (value.cast("double") if numeric else F.lit(None).cast("double")).alias(
                    "value_number"
                ),
                F.lit(None).cast("date").alias("value_date"),
                F.lit("number" if numeric else "text").alias("value_type"),
                F.lit(source_dataset).alias("source_dataset"),
                F.lit(column).alias("source_field"),
                F.lit(rank).cast("int").alias("source_rank"),
                F.lit(source_type).alias("source_type"),
                snapshot.alias("source_snapshot"),
            ).filter(F.col("entity_key").isNotNull() & F.col("value_text").isNotNull())
        )
    return _reduce(lambda left, right: left.unionByName(right), parts)


def resolve_master(claims, *, entity_type: str, fields):
    """(masters, conflicts) from a claims frame. A master row has each field, its
    `<field>_source` and `<field>_method` (`primary`, `filled` or `unranked`);
    left-join it onto the entity list. `conflicts` lists fields whose sources
    gave more than one value. Among claims of one rank the claim whose snapshot
    run ends newest wins; the older runs stay as claims."""
    fields = list(fields)
    scoped = claims.filter(
        (F.col("entity_type") == entity_type) & F.col("field").isin(fields)
    )
    snapshot = (
        F.col("last_source_snapshot")
        if "last_source_snapshot" in claims.columns
        else F.lit(None).cast("string")
    )
    pair = Window.partitionBy("entity_key", "field")
    ranked = scoped.withColumn(
        "_distinct_values", F.size(F.collect_set("value_text").over(pair))
    ).withColumn(
        "_order",
        F.row_number().over(
            pair.orderBy(
                F.col("source_rank").asc_nulls_last(),
                F.when(snapshot == "current", F.lit("9999"))
                .otherwise(snapshot)
                .desc_nulls_last(),
                F.col("source_dataset").asc(),
                F.col("source_field").asc(),
                F.col("value_text").asc(),
            )
        ),
    )
    picked = ranked.filter(F.col("_order") == 1)
    method = (
        F.when(F.col("source_rank") == 1, F.lit("primary"))
        .when(F.col("source_rank").isNull(), F.lit("unranked"))
        .otherwise(F.lit("filled"))
    )
    columns = []
    for field in fields:
        mine = F.col("field") == field
        columns += [
            F.max(F.when(mine, F.col("value_text"))).alias(field),
            F.max(
                F.when(
                    mine,
                    F.concat_ws(".", F.col("source_dataset"), F.col("source_field")),
                )
            ).alias(f"{field}_source"),
            F.max(F.when(mine, method)).alias(f"{field}_method"),
        ]
    masters = picked.groupBy("entity_key").agg(*columns)
    conflicts = picked.filter(F.col("_distinct_values") > 1).select(
        "entity_key",
        "field",
        F.col("value_text").alias("chosen_value"),
        F.col("_distinct_values").alias("distinct_values"),
        "source_dataset",
        "source_field",
    )
    return masters, conflicts


def chromosome_expr(column):
    """Column expr of `normalise_chromosome`."""
    text = F.col(column) if isinstance(column, str) else column
    stripped = F.regexp_replace(F.trim(text), r"(?i)^chr", "")
    upper = F.when(F.length(stripped) <= 2, F.upper(stripped)).otherwise(stripped)
    return F.when(upper == "M", F.lit("MT")).otherwise(upper)


def variant_key_expr(assembly, chromosome, position, reference, alternate):
    """Column expr of `variant_key`; `assembly` is a text or a Column, the other
    arguments are names or Columns."""

    def column(value):
        return F.col(value) if isinstance(value, str) else value

    contig = chromosome_expr(column(chromosome))
    pos = F.trim(column(position))
    parts = [
        F.lit(assembly) if isinstance(assembly, str) else assembly,
        contig,
        F.when(pos.rlike(r"^\d+$"), pos),
        F.upper(F.trim(column(reference))),
        F.upper(F.trim(column(alternate))),
    ]
    valid = F.lit(True)
    for part in parts:
        valid = valid & part.isNotNull() & (part != "")
    return F.when(valid, F.concat_ws(":", *parts))


# COMMAND ----------

# DBTITLE 1,Genomics Silver -- Entity helpers: tables, provenance, ids, keys, names


def genomics_table(name: str) -> str:
    return f"{CATALOG}.{genomics_target_schema(name)}.{name}"


def add_genomics_provenance(df, sr_id_col: str, rid: str):
    """Fixed identity and provenance columns of an integrated genomics record."""
    out = (
        df
        if sr_id_col == "source_record_id"
        else df.withColumnRenamed(sr_id_col, "source_record_id")
    )
    return add_stage_load_columns(
        out.withColumn("source_system", F.lit("genomics")).withColumn(
            "ecosystem", F.lit(GENOMICS_ECOSYSTEM)
        ),
        STAGE,
        rid,
    )


def hgnc_expr(column):
    """`5`, `HGNC:5` and `HGNC:HGNC:5` -> `HGNC:5`; other text is kept."""
    text = F.trim(F.col(column) if isinstance(column, str) else column)
    digits = F.regexp_extract(text, r"(\d+)$", 1)
    return F.when(
        text.rlike(r"^(HGNC:)*\d+$"), F.concat(F.lit("HGNC:"), digits)
    ).otherwise(text)


def rank_expr(rules: dict, entity_type: str, field: str):
    """Column expr: place of (`source_dataset`, `source_field`) in the field's
    precedence list; null when the column is not listed."""
    order = rules["precedence"].get(entity_type, {}).get(field, [])
    expr = F.lit(None).cast("int")
    for position, entry in enumerate(order, start=1):
        dataset, _, column = entry.rpartition(".")
        expr = F.when(
            (F.col("source_dataset") == dataset) & (F.col("source_field") == column),
            F.lit(position),
        ).otherwise(expr)
    return expr


def dataset_rank_expr(rules: dict, column: str = "source_dataset"):
    """Column expr: place of a dataset in the coordinate source order."""
    expr = F.lit(None).cast("int")
    for position, dataset in enumerate(rules["precedence"]["coordinate"], start=1):
        expr = F.when(F.col(column) == dataset, F.lit(position)).otherwise(expr)
    return expr


def assembly_expr(column, rules: dict):
    """Short assembly label by the rules; else the cleaned text; else `unspecified`."""
    text = clean_placeholders(column, rules)
    label = F.lit(None).cast("string")
    for rule in reversed(rules["assembly_labels"]):
        label = F.when(text.rlike(rule["pattern"]), F.lit(rule["label"])).otherwise(
            label
        )
    return F.coalesce(label, text, F.lit("unspecified"))


def id_type_expr(label, rules: dict):
    """Column expr of `normalise_id_type` with the rule aliases."""
    aliases = F.create_map(
        [F.lit(x) for kv in rules["id_type_aliases"].items() for x in kv]
    )
    norm = F.regexp_replace(F.lower(F.trim(label)), r"[\s\-]+", "_")
    return F.coalesce(F.try_element_at(aliases, norm), norm)


def id_value_expr(id_type, value):
    """Normalise an id value by its type (a Column each): HGNC, MONDO and HPO
    get their prefix, OMIM and Orphanet keep the digits."""
    text = F.trim(value)
    digits = F.regexp_extract(text, r"(\d+)$", 1)
    return (
        F.when(id_type == "hgnc", hgnc_expr(text))
        .when(
            (id_type == "mondo") & text.rlike(r"^(MONDO:)*\d+$"),
            F.concat(F.lit("MONDO:"), digits),
        )
        .when(
            (id_type == "hpo") & text.rlike(r"^(HP:)*\d+$"),
            F.concat(F.lit("HP:"), digits),
        )
        .when(
            id_type.isin("omim", "orphanet")
            & text.rlike(r"^(OMIM:|Orphanet:|ORPHA:|ORDO:)*\d+$"),
            digits,
        )
        .otherwise(text)
    )


def curie_expr(column):
    """`http://.../HP_0000001` and `MONDO_0005148` -> `HP:0000001`, `MONDO:0005148`."""
    text = F.trim(F.col(column) if isinstance(column, str) else column)
    last = F.regexp_extract(text, r"([^/]+)$", 1)
    return F.regexp_replace(last, r"^([A-Za-z]+)_(\d+)$", "$1:$2")


def ensembl_unversioned_expr(column):
    """`ENSG1.20` -> `ENSG1`; the `_PAR_Y` suffix of a chromosome Y copy is kept."""
    return F.regexp_replace(column, r"\.\d+(?=(_PAR_Y)?$)", "")


def accession_unversioned_expr(column, rules: dict, qualified: str):
    """`NM_130786.4` -> `NM_130786`; a placeholder gives null."""
    return F.regexp_replace(clean_placeholders(column, rules, qualified), r"\.\d+$", "")


def link_by_ids(pairs, id_map):
    """(own, entity_key) of the own ids whose ids all lead to exactly one entity
    of `id_map` (id_type, id_value, entity_key; unique ids only). `pairs` has
    own, id_type and id_value."""
    return (
        pairs.join(id_map, ["id_type", "id_value"], "inner")
        .groupBy("own")
        .agg(
            F.countDistinct("entity_key").alias("candidates"),
            F.min("entity_key").alias("entity_key"),
        )
        .filter(F.col("candidates") == 1)
        .select("own", "entity_key")
    )


def unique_id_map(crosswalk, id_types=None):
    """(id_type, id_value, entity_key) of the ids (of `id_types`, or all) that
    one entity holds; the input is a finished crosswalk."""
    unique = crosswalk.filter(F.col("entities_sharing_id") == 1)
    if id_types is not None:
        unique = unique.filter(F.col("id_type").isin(list(id_types)))
    return unique.select("id_type", "id_value", "entity_key").distinct()


def typed_pairs(pairs, rules: dict):
    """(own, id_type, id_value) from a (entity_key, label, value, ...) frame, the
    label and the value normalised as in the crosswalk."""
    id_type = id_type_expr(F.col("label"), rules)
    return pairs.select(
        F.col("entity_key").alias("own"),
        id_type.alias("id_type"),
        id_value_expr(id_type, F.col("value")).alias("id_value"),
    )


def array_claims(df, *, entity_type, key_col, field, array, dataset, source_field):
    """Claim rows from an array column (a Column): one row per element."""
    EXPECTED_CLAIMS.add((entity_type, field, dataset))
    return df.select(
        F.lit(entity_type).alias("entity_type"),
        F.col(key_col).cast("string").alias("entity_key"),
        F.lit(field).alias("field"),
        F.explode(array).alias("value_text"),
    ).select(
        "entity_type",
        "entity_key",
        "field",
        "value_text",
        F.lit(None).cast("double").alias("value_number"),
        F.lit(None).cast("date").alias("value_date"),
        F.lit("text").alias("value_type"),
        F.lit(dataset).alias("source_dataset"),
        F.lit(source_field).alias("source_field"),
        F.lit(None).cast("int").alias("source_rank"),
        F.lit("source").alias("source_type"),
        F.lit(None).cast("string").alias("source_snapshot"),
    )


def coordinate_rows(
    df,
    *,
    entity_type,
    key,
    level,
    dataset,
    assembly,
    contig,
    start,
    end,
    strand,
    system,
    conversion=None,
    contig_gi=None,
):
    """A frame in the column order of `entity_coordinate` (before the computed
    columns); `key` is a column name, the others are Columns; `contig_gi` is the
    GenBank gi of the contig where the source gives one."""
    return df.select(
        F.lit(entity_type).alias("entity_type"),
        F.col(key).cast("string").alias("entity_key"),
        F.lit(level).alias("feature_level"),
        F.lit(dataset).alias("source_dataset"),
        assembly.alias("assembly"),
        contig.alias("contig"),
        start.cast("long").alias("start_position"),
        end.cast("long").alias("end_position"),
        strand.alias("strand"),
        F.lit(system).alias("coordinate_system"),
        F.lit(conversion).cast("string").alias("coordinate_conversion"),
        (contig_gi if contig_gi is not None else F.lit(None))
        .cast("string")
        .alias("contig_genbank_gi"),
    )


def id_list_pairs(
    df, own_col: str, id_type: str, column: str, rules: dict, dataset: str
):
    """(own, id_type, id_value) from a list column (`,`, `;` or `|`)."""
    parse = F.udf(lambda text: parse_id_list(text), "array<string>")
    cleaned = clean_placeholders(column, rules, f"{dataset}.{column}")
    return df.select(
        F.col(own_col).alias("own"),
        F.lit(id_type).alias("id_type"),
        F.explode(parse(cleaned)).alias("id_value"),
    )


_XREF_TYPE = "array<struct<label:string,value:string>>"


def xref_pairs_frame(
    df, key_col: str, text_col: str, separator: str = "|", method=None
):
    """(entity_key, label, value, method) from a `label:id` list column."""
    parse = F.udf(lambda text: parse_xref_pairs(text, separator), _XREF_TYPE)
    pairs = df.select(
        F.col(key_col).cast("string").alias("entity_key"),
        F.explode(parse(F.col(text_col))).alias("pair"),
        (F.lit("exact_id") if method is None else method).alias("method"),
    )
    return pairs.select(
        "entity_key",
        F.col("pair.label").alias("label"),
        F.col("pair.value").alias("value"),
        "method",
    )


def crosswalk_frame(pairs, *, entity_type: str, dataset: str, field: str, rules: dict):
    """Crosswalk rows from a (entity_key, label, value, method) frame: the label
    becomes the id type (lower case, aliases applied) and the value is
    normalised by its type."""
    id_type = id_type_expr(F.col("label"), rules)
    value = id_value_expr(id_type, F.col("value"))
    return pairs.select(
        F.lit(entity_type).alias("entity_type"),
        "entity_key",
        id_type.alias("id_type"),
        value.alias("id_value"),
        F.lit(dataset).alias("source_dataset"),
        F.lit(field).alias("source_field"),
        F.col("method").alias("match_method"),
    )


def single_id_frame(
    df,
    *,
    key,
    value,
    id_type: str,
    entity_type: str,
    dataset: str,
    field: str,
    rules: dict,
    method="exact_id",
):
    """Crosswalk rows of one id column (a name or a Column); a placeholder or a
    null gives no row."""
    key_col = F.col(key) if isinstance(key, str) else key
    cleaned = clean_placeholders(value, rules, f"{dataset}.{field}")
    how = F.lit(method) if isinstance(method, str) else method
    return df.select(
        F.lit(entity_type).alias("entity_type"),
        key_col.cast("string").alias("entity_key"),
        F.lit(id_type).alias("id_type"),
        cleaned.alias("id_value"),
        F.lit(dataset).alias("source_dataset"),
        F.lit(field).alias("source_field"),
        how.alias("match_method"),
    ).filter(F.col("entity_key").isNotNull() & F.col("id_value").isNotNull())


def finish_crosswalk(frame):
    """Distinct rows plus `entities_sharing_id` (entities holding the same id),
    counted by an aggregation with a partial count per task and joined back."""
    keys = ["entity_type", "id_type", "id_value"]
    rows = frame.filter(
        F.col("id_value").isNotNull() & (F.col("id_value") != "")
    ).distinct()
    sharing = rows.groupBy(*keys).agg(
        F.countDistinct("entity_key").cast("int").alias("entities_sharing_id")
    )
    sharing = sharing.select(
        *[F.col(k).alias(f"_s_{k}") for k in keys], "entities_sharing_id"
    )
    same = [F.col(k).eqNullSafe(F.col(f"_s_{k}")) for k in keys]
    return rows.join(sharing, same).drop(*[f"_s_{k}" for k in keys])


def keep_best_match_method(frame, rules):
    """One row per entity, id and source column: the row whose match method is
    first in `crosswalk_method_precedence` (a method not in the list comes last,
    then by name)."""
    order = rules["crosswalk_method_precedence"]
    position = F.array_position(
        F.array(*[F.lit(method) for method in order]), F.col("match_method")
    )
    rank = F.when(position == 0, F.lit(len(order) + 1)).otherwise(position)
    best = Window.partitionBy(
        "entity_type",
        "entity_key",
        "id_type",
        "id_value",
        "source_dataset",
        "source_field",
    ).orderBy(rank, F.col("match_method"))
    return (
        frame.withColumn("_method_order", F.row_number().over(best))
        .filter(F.col("_method_order") == 1)
        .drop("_method_order")
    )


def resolve_gene_key(
    df, id_map, *, geneid=None, ensembl=None, hgnc=None, accession=None
):
    """Add `gene_key` and `key_method`. The NCBI GeneID when the source has it;
    else through an exact Ensembl or HGNC id of an NCBI gene (`id_map`: id_type,
    id_value, entity_key of unique ids); else the Ensembl id or the source
    accession as an own key. Arguments are Columns."""
    none = F.lit(None).cast("string")
    ens_map = id_map.filter(F.col("id_type") == "ensembl").select(
        F.col("id_value").alias("_rk_ens_id"), F.col("entity_key").alias("_rk_ens_key")
    )
    hgnc_map = id_map.filter(F.col("id_type") == "hgnc").select(
        F.col("id_value").alias("_rk_hgnc_id"),
        F.col("entity_key").alias("_rk_hgnc_key"),
    )
    out = (
        df.withColumn("_rk_geneid", none if geneid is None else geneid)
        .withColumn("_rk_ensembl", none if ensembl is None else ensembl)
        .withColumn("_rk_hgnc", none if hgnc is None else hgnc)
        .withColumn("_rk_accession", none if accession is None else accession)
    )
    out = out.join(
        F.broadcast(ens_map), F.col("_rk_ensembl") == F.col("_rk_ens_id"), "left"
    )
    out = out.join(
        F.broadcast(hgnc_map), F.col("_rk_hgnc") == F.col("_rk_hgnc_id"), "left"
    )
    key = F.coalesce(
        F.col("_rk_geneid"),
        F.col("_rk_ens_key"),
        F.col("_rk_hgnc_key"),
        F.col("_rk_ensembl"),
        F.col("_rk_accession"),
    )
    method = (
        F.when(F.col("_rk_geneid").isNotNull(), F.lit("ncbi_gene_id"))
        .when(F.col("_rk_ens_key").isNotNull(), F.lit("ensembl_via_ncbi"))
        .when(F.col("_rk_hgnc_key").isNotNull(), F.lit("hgnc_via_ncbi"))
        .when(F.col("_rk_ensembl").isNotNull(), F.lit("own_ensembl_id"))
        .when(F.col("_rk_accession").isNotNull(), F.lit("own_source_id"))
    )
    return (
        out.withColumn("gene_key", key)
        .withColumn("key_method", method)
        .drop(*[c for c in out.columns if c.startswith("_rk_")])
    )


def with_entity_key(df, column: str, xwalk, dataset: str, id_type: str):
    """Add `entity_key` from the crosswalk rows of one source and id type; rows
    without a crosswalk id are dropped."""
    keys = (
        xwalk.filter(
            (F.col("source_dataset") == dataset) & (F.col("id_type") == id_type)
        )
        .select(F.col("id_value").alias("_xk_id"), F.col("entity_key"))
        .distinct()
    )
    return df.join(keys, df[column] == keys["_xk_id"], "inner").drop("_xk_id")


def xwalk_claims(xwalk, rules: dict, entity_type: str, mapping: dict):
    """Claim rows from crosswalk rows: `mapping` is {claim field: id type}."""
    parts = [
        xwalk.filter(F.col("id_type") == id_type).select(
            F.lit(entity_type).alias("entity_type"),
            "entity_key",
            F.lit(field).alias("field"),
            F.col("id_value").alias("value_text"),
            F.lit(None).cast("double").alias("value_number"),
            F.lit(None).cast("date").alias("value_date"),
            F.lit("text").alias("value_type"),
            "source_dataset",
            "source_field",
            rank_expr(rules, entity_type, field).alias("source_rank"),
            F.lit("source").alias("source_type"),
            F.lit(None).cast("string").alias("source_snapshot"),
        )
        for field, id_type in mapping.items()
    ]
    return _reduce(lambda left, right: left.unionByName(right), parts)


def names_frame(
    df, *, entity_type: str, key_col: str, dataset: str, specs, rules: dict
):
    """Name rows. `specs` lists (column, term type, kind[, suffix column]); the
    term type is a text or a Column. Kind `text` is one name, `pipe` and `comma`
    a delimited list, `json` a JSON list of {label, source} (the source goes
    into `source_field`), `jsonstr` a JSON list of texts, `jsonmix` either
    JSON form. A suffix column is appended to `source_field` after a colon."""
    label_type = "array<struct<label:string,source:string>>"
    parts = []
    for spec in specs:
        column, term_type, kind = spec[:3]
        key = F.col(key_col).cast("string").alias("entity_key")
        kept = [
            (F.lit(term_type) if isinstance(term_type, str) else term_type).alias(
                "term_type"
            ),
            (F.col(spec[3]) if len(spec) > 3 else F.lit(None).cast("string")).alias(
                "suffix"
            ),
        ]
        field = F.lit(column)
        if kind == "json":
            frame = df.select(
                key,
                F.explode(F.from_json(F.col(column), label_type)).alias("item"),
                *kept,
            )
            frame = frame.withColumn("term", F.col("item.label"))
            field = F.concat_ws(":", F.lit(column), F.col("item.source"))
        elif kind == "jsonmix":
            labelled = F.from_json(F.col(column), label_type)
            items = F.when(
                F.size(F.filter(labelled, lambda x: x["label"].isNotNull())) > 0,
                F.transform(labelled, lambda x: x["label"]),
            ).otherwise(F.from_json(F.col(column), "array<string>"))
            frame = df.select(key, F.explode(items).alias("term"), *kept)
        elif kind == "jsonstr":
            terms = F.from_json(F.col(column), "array<string>")
            frame = df.select(key, F.explode(terms).alias("term"), *kept)
        else:
            cleaned = clean_placeholders(column, rules, f"{dataset}.{column}")
            separator = {"pipe": r"\|", "comma": ","}.get(kind)
            terms = (
                F.array(cleaned) if separator is None else F.split(cleaned, separator)
            )
            frame = df.select(key, F.explode(terms).alias("term"), *kept)
        parts.append(
            frame.select(
                F.lit(entity_type).alias("entity_type"),
                "entity_key",
                F.trim(F.col("term")).alias("term"),
                "term_type",
                F.lit(dataset).alias("source_dataset"),
                F.concat_ws(":", field, F.col("suffix")).alias("source_field"),
            )
        )
    union = _reduce(lambda left, right: left.unionByName(right), parts)
    return union.filter(
        F.col("entity_key").isNotNull()
        & F.col("term").isNotNull()
        & (F.col("term") != "")
    )


def finish_names(frame):
    """Distinct rows plus `entities_sharing_term` (entities with the same term,
    case ignored)."""
    same = Window.partitionBy("entity_type", F.upper(F.col("term")))
    return frame.distinct().withColumn(
        "entities_sharing_term", F.size(F.collect_set("entity_key").over(same))
    )


GOVERNANCE_COLUMNS = [
    "source_system",
    "source_record_id",
    "ecosystem",
    "_silver_loaded_at",
    "_silver_run_id",
]


def conform_genomics(df, table: str):
    """Select the declared columns of a table, then the governance columns; a
    missing column fails here."""
    columns = [name for name, _ in GENOMICS_STRUCTURES[table]]
    return df.select(*columns, *GOVERNANCE_COLUMNS)


def conform_union(df, table: str):
    """Like `conform_genomics`, for a table that unites several kinds of rows:
    a declared column the frame does not have becomes null."""
    return df.select(
        *[
            (F.col(name) if name in df.columns else F.lit(None)).cast(kind).alias(name)
            for name, kind in GENOMICS_STRUCTURES[table]
        ],
        *GOVERNANCE_COLUMNS,
    )


# COMMAND ----------

# DBTITLE 1,Genomics Silver -- Entity builders: Bronze reads and unions


def _bronze(table):
    return read_genomics_bronze(table)


def _union(frames):
    return _reduce(lambda left, right: left.unionByName(right), frames)


def genetic_test(rules=None):
    """GTR rows with `test_key` (the accession without its version)."""
    return _bronze("gtr_test_condition_gene").withColumn(
        "test_key", F.regexp_replace(F.trim(F.col("accession_version")), r"\.\d+$", "")
    )


# COMMAND ----------

# DBTITLE 1,Genomics Silver -- Entity builders: derived attribute rows


def derived_rows(
    df,
    *,
    entity_type,
    key,
    attribute,
    rule_name,
    method,
    version,
    as_of,
    value_text=None,
    value_number=None,
    value_boolean=None,
    matched=None,
    text_source=None,
):
    """Rows in the column order of `entity_derived_attribute`; `attribute`,
    `value_*` and `matched` are Columns or texts, `key` is a column name."""

    def column(value, kind):
        return (
            (F.lit(value) if isinstance(value, str) else value)
            if value is not None
            else F.lit(None).cast(kind)
        )

    if value_boolean is not None:
        value_type = "boolean"
    elif value_number is not None:
        value_type = "number"
    else:
        value_type = "text"
    return df.select(
        F.lit(entity_type).alias("entity_type"),
        F.col(key).cast("string").alias("entity_key"),
        column(attribute, "string").alias("attribute"),
        column(value_text, "string").alias("value_text"),
        column(value_number, "double").cast("double").alias("value_number"),
        column(value_boolean, "boolean").alias("value_boolean"),
        F.lit(value_type).alias("value_type"),
        F.lit(method).alias("method"),
        column(matched, "string").alias("matched_text"),
        F.lit(text_source).cast("string").alias("text_source"),
        F.lit(rule_name).alias("rule_name"),
        F.lit(version).alias("rule_version"),
        as_of.alias("as_of_date"),
    )


def keyword_rows(
    df,
    *,
    entity_type,
    key,
    text,
    group,
    rules,
    text_source,
    version,
    as_of,
    patterns=None,
    suffix=None,
):
    """One true-flag row per entity and keyword rule that matches the text column;
    the first match is kept in `matched_text`. The rules are `patterns` (a dict) or
    the text rules of `group`; a `suffix` text is added to each attribute name."""
    parts = []
    for attribute, pattern in (patterns or rules["text_rules"][group]).items():
        hit = df.filter(F.col(text).rlike("(?i)" + pattern))
        parts.append(
            derived_rows(
                hit,
                entity_type=entity_type,
                key=key,
                attribute=attribute + (suffix or ""),
                rule_name=group,
                method="keyword",
                version=version,
                as_of=as_of,
                value_boolean=F.lit(True),
                matched=F.regexp_extract(F.col(text), "(?i)(" + pattern + ")", 1),
                text_source=text_source,
            )
        )
    return _union(parts)


def captured_rows(
    df, *, entity_type, key, text, group, rules, text_source, version, as_of, numbers=()
):
    """One row per entity and capture rule of `group`: the first capture group
    of the first match, as text or (for `numbers`) as a number."""
    parts = []
    for attribute, pattern in rules["text_rules"][group].items():
        regex = "(?i)" + pattern
        value = F.nullif(F.regexp_extract(F.col(text), regex, 1), F.lit(""))
        hit = df.filter(F.col(text).rlike(regex)).withColumn("_captured", value)
        hit = hit.filter(F.col("_captured").isNotNull())
        extra = (
            {"value_number": F.col("_captured").cast("double")}
            if attribute in numbers
            else {"value_text": F.col("_captured")}
        )
        parts.append(
            derived_rows(
                hit,
                entity_type=entity_type,
                key=key,
                attribute=attribute,
                rule_name=group,
                method="keyword",
                version=version,
                as_of=as_of,
                matched=F.regexp_extract(F.col(text), regex, 0),
                text_source=text_source,
                **extra,
            )
        )
    return _union(parts)


def first_match_expr(entries, flags, value_key, default):
    """Column expr: the `value_key` of the first rule whose `all` flags are in
    the array column `flags` and whose `none` flags are not; else `default`.
    (`flags` is an intermediate list of flag names inside one expression, not a
    column of a Silver table.)"""
    expr = F.lit(default)
    for entry in reversed(entries):
        condition = F.lit(True)
        for name in entry.get("all", []):
            condition = condition & F.array_contains(flags, name)
        for name in entry.get("none", []):
            condition = condition & ~F.array_contains(flags, name)
        expr = F.when(condition, F.lit(entry[value_key])).otherwise(expr)
    return expr


# COMMAND ----------

# DBTITLE 1,Genomics Silver -- Entity builders: variant datasets
CLINVAR = "clinvar.variant_summary"
GNOMAD = "gnomad.variants"
ALPHAMISSENSE = "alphamissense.variant_scores"
CADD = "cadd.scores"
DBVAR = "dbvar.variants"
PHARMGKB_VARIANTS = "pharmgkb.variants"
LR_CODING = "long_range_benchmark.pathogenic_coding"
LR_NON_CODING = "long_range_benchmark.pathogenic_non_coding"
LR_EQTL = "long_range_benchmark.causal_eqtl"
CLINVAR_BENIGN = "clinvar_vs_benign.variants"
GNOMAD_BALANCED = "gnomad_balanced.variants"
GNOMAD_MTDNA = "gnomad_mtdna.variants"
THOUSAND_GENOMES = "thousand_genomes.variants"

# COMMAND ----------

# DBTITLE 1,Genomics Silver -- Entity builders: one frame per variant source, with its key and ids

ID_ARRAY = "array<struct<id_type:string,id_value:string,source_field:string>>"


def _clean(name, rules, dataset):
    return clean_placeholders(name, rules, f"{dataset}.{name}")


def _id_item(id_type, value, field):
    return F.struct(
        F.lit(id_type).alias("id_type"),
        value.cast("string").alias("id_value"),
        F.lit(field).alias("source_field"),
    )


def _variant_frame(
    df, *, dataset, assembly, chrom, pos, ref, alt, end, ids, method, own=None
):
    """Add the common variant columns to a source frame; the source columns stay.
    `own` is the key of a row without usable alleles (else the key stays null).
    `v_ids` is an intermediate list of ids that the crosswalk explodes; it is not
    a column of a Silver table."""
    ids_column = F.array(*ids) if ids else F.array().cast(ID_ARRAY)
    key = variant_key_expr(assembly, chrom, pos, ref, alt)
    how = F.lit(method)
    if own is not None:
        how = F.when(key.isNotNull(), how).otherwise(F.lit("own_source_id"))
        key = F.coalesce(key, own)
    return (
        df.withColumn("variant_key", key)
        .withColumn("key_method", how)
        .withColumn(
            "v_assembly", assembly if not isinstance(assembly, str) else F.lit(assembly)
        )
        .withColumn("v_contig", chromosome_expr(chrom))
        .withColumn("v_position", pos)
        .withColumn("v_reference", F.upper(F.trim(ref)))
        .withColumn("v_alternate", F.upper(F.trim(alt)))
        .withColumn("v_end", end)
        .withColumn("v_source", F.lit(dataset))
        .withColumn(
            "v_ids", F.filter(ids_column, lambda item: item["id_value"].isNotNull())
        )
        .filter(F.col("variant_key").isNotNull())
    )


def _rsid(column, rules, dataset):
    digits = _clean(column, rules, dataset)
    return F.when(digits.rlike(r"^\d+$"), F.concat(F.lit("rs"), digits))


# The stored ClinVar frame of the running notebook (`store_clinvar_frame`).
_CLINVAR_STORE = {}


def store_clinvar_frame(rules):
    """Build the ClinVar frame once; every later `clinvar_frame` call of the session
    reads the temporary table."""
    _CLINVAR_STORE.clear()
    _CLINVAR_STORE["frame"] = store_temporary(
        clinvar_frame(rules), "clinvar_variant_rows"
    )


def clinvar_frame(rules):
    """The ClinVar rows with their variant key, from the stored table if there is
    one."""
    if "frame" in _CLINVAR_STORE:
        return _CLINVAR_STORE["frame"]
    return _built_clinvar_frame(rules)


def _built_clinvar_frame(rules):
    """ClinVar rows with their variant key. A row without VCF alleles (the 2019
    and 2020 snapshots) takes the real key of the newest snapshot that has one
    for the same allele, assembly and contig; the fallback key stays only when
    no snapshot has VCF alleles."""
    d = CLINVAR
    assembly = F.coalesce(_clean("Assembly", rules, d), F.lit("unspecified"))
    frame = _bronze("clinvar_variant_summary")
    built = _clinvar_keyed(frame, rules, d, assembly)
    real = built.filter(F.col("key_method") == "vcf_alleles")
    dates = rules["clinvar_snapshot_dates"]
    date_of = F.create_map(*[F.lit(part) for pair in dates.items() for part in pair])
    newest = real.groupBy("AlleleID", "v_assembly", "v_contig").agg(
        F.max(
            F.struct(
                F.coalesce(date_of[F.col("snapshot")], F.col("snapshot")).alias("date"),
                F.col("variant_key").alias("key"),
            )
        )["key"].alias("newest_key")
    )
    found = F.col("newest_key").isNotNull()
    fallback = (
        built.filter(F.col("key_method") != "vcf_alleles")
        .join(newest, ["AlleleID", "v_assembly", "v_contig"], "left")
        .withColumn("variant_key", F.coalesce("newest_key", "variant_key"))
        .withColumn(
            "key_method",
            F.when(found, F.lit("vcf_alleles")).otherwise(F.col("key_method")),
        )
    )
    # a filled row has no coordinates of its own; the real rows give them
    for column in ("v_position", "v_reference", "v_alternate", "v_end"):
        fallback = fallback.withColumn(
            column, F.when(found, F.lit(None).cast("string")).otherwise(F.col(column))
        )
    return real.unionByName(fallback.drop("newest_key"))


def _clinvar_keyed(frame, rules, d, assembly):
    return _variant_frame(
        frame.withColumn("RS_dbSNP", _rsid("RS_dbSNP", rules, d)).withColumn(
            "GeneID",
            F.when(
                _clean("GeneID", rules, d).rlike(r"^\d+$"), _clean("GeneID", rules, d)
            ),
        ),
        dataset=d,
        assembly=assembly,
        chrom=_clean("Chromosome", rules, d),
        pos=F.coalesce(_clean("PositionVCF", rules, d), _clean("Start", rules, d)),
        ref=_clean("ReferenceAlleleVCF", rules, d),
        alt=_clean("AlternateAlleleVCF", rules, d),
        end=_clean("Stop", rules, d),
        ids=[
            _id_item("clinvar_allele", F.col("AlleleID"), "AlleleID"),
            _id_item("clinvar_variation", F.col("VariationID"), "VariationID"),
            _id_item("rsid", F.col("RS_dbSNP"), "RS_dbSNP"),
            _id_item("dbvar", _clean("nsv_esv_dbVar", rules, d), "nsv_esv_dbVar"),
        ],
        method="vcf_alleles",
        own=F.concat(F.lit("clinvar_allele:"), F.col("AlleleID"), F.lit(":"), assembly),
    )


def _vcf_frame(
    table,
    dataset,
    rules,
    *,
    chrom,
    pos,
    ref,
    alt,
    assembly="GRCh38",
    method="vcf_alleles_assumed_grch38",
    ids=(),
):
    return _variant_frame(
        _bronze(table),
        dataset=dataset,
        assembly=assembly,
        chrom=_clean(chrom, rules, dataset),
        pos=_clean(pos, rules, dataset),
        ref=_clean(ref, rules, dataset),
        alt=_clean(alt, rules, dataset),
        end=F.lit(None).cast("string"),
        ids=list(ids),
        method=method,
    )


def alphamissense_frame(rules):
    d = ALPHAMISSENSE
    names = rules["ucsc_assembly_names"]
    mapped = F.lit(None).cast("string")
    for label, canonical in names.items():
        mapped = F.when(
            F.lower(F.trim(F.col("genome"))) == label, F.lit(canonical)
        ).otherwise(mapped)
    assembly = F.coalesce(mapped, _clean("genome", rules, d), F.lit("unspecified"))
    return _variant_frame(
        _bronze("alphamissense_variant_scores"),
        dataset=d,
        assembly=assembly,
        chrom=_clean("CHROM", rules, d),
        pos=_clean("POS", rules, d),
        ref=_clean("REF", rules, d),
        alt=_clean("ALT", rules, d),
        end=F.lit(None).cast("string"),
        ids=[],
        method="vcf_alleles",
    )


def info_value(column, key):
    """One value of a VCF `INFO` text (`KEY=value;...`), without quotes and percent
    codes; NULL without the key."""
    text = F.regexp_extract(column, rf"(?:^|;){key}=([^;]*)", 1)
    decoded = F.url_decode(F.regexp_replace(text, r'^"|"$', ""))
    return F.nullif(F.trim(decoded), F.lit(""))


# Claim field of a dbVar variant -> key of the `INFO` text.
DBVAR_INFO_FIELDS = {
    "clinical_significance": "CLNSIG",
    "phenotype_ids": "PHENO",
    "clinvar_accession": "CLNACC",
    "origin": "ORIGIN",
    "description": "DESC",
    "start_position_uncertainty": "CIPOS",
    "end_position_uncertainty": "CIEND",
}


def dbvar_info_claims(dbvar, **base):
    """Claims of the dbVar `INFO` text: its values, the imprecise flag and one row
    per PubMed link."""
    is_imprecise = F.col("INFO").rlike(r"(^|;)IMPRECISE(;|$)")
    frame = dbvar.withColumns(
        {f"INFO_{key}": info_value("INFO", key) for key in DBVAR_INFO_FIELDS.values()}
    ).withColumn("INFO_IMPRECISE", F.when(is_imprecise, F.lit("true")))
    fields = {field: f"INFO_{key}" for field, key in DBVAR_INFO_FIELDS.items()}
    fields["position_is_imprecise"] = "INFO_IMPRECISE"
    links = F.regexp_extract_all(info_value("INFO", "LINKS"), F.lit(r"PubMed:(\d+)"), 1)
    return [
        claims_frame(frame, fields=fields, source_dataset=DBVAR, **base),
        array_claims(
            dbvar,
            entity_type=base["entity_type"],
            key_col=base["key_col"],
            field="pubmed_id",
            array=F.array_distinct(links),
            dataset=DBVAR,
            source_field="INFO_LINKS",
        ),
    ]


def dbvar_frame(rules):
    """dbVar structural variants; the assembly comes from the study (the staged
    file names carry it), the interval end from `END`."""
    d = DBVAR
    own = F.concat(F.lit("dbvar:"), F.col("study"), F.lit(":"), F.col("ID"))
    by_study = rules["dbvar_assembly_by_study"]
    pairs = [F.lit(part) for item in by_study.items() for part in item]
    assembly = F.coalesce(F.create_map(*pairs)[F.col("study")], F.lit("unspecified"))
    return _variant_frame(
        _bronze("dbvar_variants"),
        dataset=d,
        assembly=assembly,
        chrom=_clean("CHROM", rules, d),
        pos=_clean("POS", rules, d),
        ref=F.lit(None).cast("string"),
        alt=F.lit(None).cast("string"),
        end=_clean("END", rules, d),
        ids=[_id_item("dbvar", _clean("ID", rules, d), "ID")],
        method="vcf_alleles",
        own=own,
    )


def current_snapshot(df, rules):
    """The rows whose snapshot run reaches the current ClinVar snapshot and the
    rows of sources without one."""
    return df.filter(
        F.col("last_source_snapshot").isNull()
        | (F.col("last_source_snapshot") == rules["clinvar_current_snapshot"])
    )


def clinvar_snapshot_order(rules):
    """The ClinVar snapshot labels in Bronze, oldest first (a label that is no
    date sorts by its date in `clinvar_snapshot_dates`)."""
    dates = rules["clinvar_snapshot_dates"]
    labels = [
        row["snapshot"]
        for row in read_genomics_bronze("clinvar_variant_summary")
        .select("snapshot")
        .distinct()
        .collect()
        if row["snapshot"]
    ]
    return sorted(labels, key=lambda label: dates.get(label, label))


def snapshot_runs(df, order):
    """`df` with `source_snapshot` replaced by `first_source_snapshot` and
    `last_source_snapshot`: one row per value and unbroken run of snapshots in
    `order`; a value missing from a snapshot starts a new run. Rows without a
    snapshot keep both null."""
    values = [c for c in df.columns if c != "source_snapshot"]
    rank = F.create_map(
        *[F.lit(part) for i, label in enumerate(order, 1) for part in (label, i)]
    )
    labels = F.array(*[F.lit(label) for label in order])
    plain = (
        df.filter(F.col("source_snapshot").isNull())
        .drop("source_snapshot")
        .distinct()
        .withColumn("first_source_snapshot", F.lit(None).cast("string"))
        .withColumn("last_source_snapshot", F.lit(None).cast("string"))
    )
    ranked = (
        df.filter(F.col("source_snapshot").isNotNull())
        .withColumn("_rank", rank[F.col("source_snapshot")])
        .drop("source_snapshot")
        .distinct()
    )
    runs = (
        ranked.withColumn(
            "_run",
            F.col("_rank")
            - F.row_number().over(Window.partitionBy(*values).orderBy("_rank")),
        )
        .groupBy(*values, "_run")
        .agg(F.min("_rank").alias("_first"), F.max("_rank").alias("_last"))
        .select(
            *values,
            F.element_at(labels, F.col("_first")).alias("first_source_snapshot"),
            F.element_at(labels, F.col("_last")).alias("last_source_snapshot"),
        )
    )
    return runs.unionByName(plain)


def expand_snapshot_runs(df, order):
    """One row per snapshot of each run, in `source_snapshot` (rows without a
    snapshot are dropped)."""
    rank = F.create_map(
        *[F.lit(part) for i, label in enumerate(order, 1) for part in (label, i)]
    )
    labels = F.array(*[F.lit(label) for label in order])
    return df.filter(F.col("first_source_snapshot").isNotNull()).withColumn(
        "source_snapshot",
        F.explode(
            F.slice(
                labels,
                rank[F.col("first_source_snapshot")],
                rank[F.col("last_source_snapshot")]
                - rank[F.col("first_source_snapshot")]
                + 1,
            )
        ),
    )


def interval_overlap_counts(spans, features, column: str):
    """(variant_key, `column`): the number of feature intervals that overlap each
    variant span, from running counts per contig, so no variant x feature row is
    built. `spans`: variant_key, contig, start_position, end_position; `features`:
    contig, f_start, f_end (one row per interval). Only counts above 0."""

    def running(feature_position, variant_position, feature_first):
        events = features.select(
            "contig",
            F.col(feature_position).alias("_position"),
            F.lit(1).alias("_feature"),
            F.lit(None).cast("string").alias("variant_key"),
        ).unionByName(
            spans.select(
                "contig",
                F.col(variant_position).alias("_position"),
                F.lit(0).alias("_feature"),
                "variant_key",
            )
        )
        tie = F.col("_feature").desc() if feature_first else F.col("_feature").asc()
        order = (
            Window.partitionBy("contig")
            .orderBy("_position", tie)
            .rowsBetween(Window.unboundedPreceding, Window.currentRow)
        )
        return (
            events.withColumn("_count", F.sum("_feature").over(order))
            .filter(F.col("_feature") == 0)
            .select("variant_key", "_count")
        )

    # started: f_start <= variant end; ended: f_end < variant start
    started = running("f_start", "end_position", True)
    ended = running("f_end", "start_position", False)
    return (
        started.withColumnRenamed("_count", "_started")
        .join(ended.withColumnRenamed("_count", "_ended"), "variant_key")
        .select("variant_key", (F.col("_started") - F.col("_ended")).alias(column))
        .filter(F.col(column) > 0)
    )


def variant_spans(variants):
    """(variant_key, contig, start_position, end_position) of the GRCh38 variants
    that have a position. A structural variant spans to its END; a small
    variant spans its allele."""
    return variants.filter(
        (F.col("assembly") == "GRCh38")
        & F.col("position").isNotNull()
        & F.col("contig").isNotNull()
    ).select(
        "variant_key",
        "contig",
        F.col("position").alias("start_position"),
        F.greatest(
            F.coalesce(F.col("end_position"), F.col("position")),
            F.col("position") + F.greatest(F.length("reference_allele"), F.lit(1)) - 1,
        ).alias("end_position"),
    )


def interval_single_overlap(spans, features):
    """(variant_key, feature_key): the variant spans that overlap exactly one
    feature interval, from running counts and running id sums per contig (a
    count of 1 makes the id sum the id of that feature). `spans`: variant_key,
    contig, start_position, end_position; `features`: feature_key, contig,
    f_start, f_end (one row per interval)."""
    ids = (
        features.select("feature_key")
        .distinct()
        .withColumn(
            "_feature_id",
            F.row_number().over(Window.orderBy("feature_key")).cast("long"),
        )
    )
    keyed = features.join(ids, "feature_key")

    def running(feature_position, variant_position, feature_first):
        events = keyed.select(
            "contig",
            F.col(feature_position).alias("_position"),
            F.lit(1).alias("_feature"),
            F.col("_feature_id").alias("_id"),
            F.lit(None).cast("string").alias("variant_key"),
        ).unionByName(
            spans.select(
                "contig",
                F.col(variant_position).alias("_position"),
                F.lit(0).alias("_feature"),
                F.lit(0).cast("long").alias("_id"),
                "variant_key",
            )
        )
        tie = F.col("_feature").desc() if feature_first else F.col("_feature").asc()
        order = (
            Window.partitionBy("contig")
            .orderBy("_position", tie)
            .rowsBetween(Window.unboundedPreceding, Window.currentRow)
        )
        return (
            events.withColumn("_count", F.sum("_feature").over(order))
            .withColumn("_id_sum", F.sum("_id").over(order))
            .filter(F.col("_feature") == 0)
            .select("variant_key", "_count", "_id_sum")
        )

    # started: f_start <= variant end; ended: f_end < variant start
    started = running("f_start", "end_position", True)
    ended = running("f_end", "start_position", False)
    both = started.join(
        ended.withColumnRenamed("_count", "_ended_count").withColumnRenamed(
            "_id_sum", "_ended_id_sum"
        ),
        "variant_key",
    )
    return (
        both.filter(F.col("_count") - F.col("_ended_count") == 1)
        .select(
            "variant_key",
            (F.col("_id_sum") - F.col("_ended_id_sum")).alias("_feature_id"),
        )
        .join(ids, "_feature_id")
        .select("variant_key", "feature_key")
    )


def variant_frames(rules):
    """(dataset, frame) of every source that has genomic coordinates."""
    return [
        (CLINVAR, clinvar_frame(rules)),
        (
            GNOMAD,
            _vcf_frame(
                "gnomad_variants",
                GNOMAD,
                rules,
                chrom="chr",
                pos="pos",
                ref="ref",
                alt="alt",
                method="vcf_alleles",
                ids=[_id_item("gnomad_variant", F.col("variant_id"), "variant_id")],
            ),
        ),
        (ALPHAMISSENSE, alphamissense_frame(rules)),
        (
            CADD,
            _vcf_frame(
                "cadd_scores",
                CADD,
                rules,
                chrom="chrom",
                pos="pos",
                ref="ref",
                alt="alt",
            ),
        ),
        (DBVAR, dbvar_frame(rules)),
        (
            LR_CODING,
            _vcf_frame(
                "long_range_benchmark_pathogenic_coding",
                LR_CODING,
                rules,
                chrom="CHROM",
                pos="POS",
                ref="REF",
                alt="ALT",
            ),
        ),
        (
            LR_NON_CODING,
            _vcf_frame(
                "long_range_benchmark_pathogenic_non_coding",
                LR_NON_CODING,
                rules,
                chrom="CHROM",
                pos="POS",
                ref="REF",
                alt="ALT",
            ),
        ),
        (
            LR_EQTL,
            _vcf_frame(
                "long_range_benchmark_causal_eqtl",
                LR_EQTL,
                rules,
                chrom="CHROM",
                pos="POS",
                ref="REF",
                alt="ALT",
            ),
        ),
        (
            CLINVAR_BENIGN,
            _vcf_frame(
                "clinvar_vs_benign_variants",
                CLINVAR_BENIGN,
                rules,
                chrom="chrom",
                pos="pos",
                ref="ref",
                alt="alt",
            ),
        ),
        (
            GNOMAD_BALANCED,
            _vcf_frame(
                "gnomad_balanced_variants",
                GNOMAD_BALANCED,
                rules,
                chrom="chrom",
                pos="pos",
                ref="ref",
                alt="alt",
            ),
        ),
        # gnomAD v3.1 mitochondrial variants and 1000 Genomes sites are GRCh38 files.
        (
            GNOMAD_MTDNA,
            _vcf_frame(
                "gnomad_mtdna_variants",
                GNOMAD_MTDNA,
                rules,
                chrom="chromosome",
                pos="position",
                ref="ref",
                alt="alt",
                method="vcf_alleles",
            ),
        ),
        (
            THOUSAND_GENOMES,
            _vcf_frame(
                "thousand_genomes_variants",
                THOUSAND_GENOMES,
                rules,
                chrom="CHROM",
                pos="POS",
                ref="REF",
                alt="ALT",
                method="vcf_alleles",
                ids=[
                    _id_item(
                        "rsid",
                        F.when(F.col("ID").rlike(r"^rs\d+$"), F.col("ID")),
                        "ID",
                    )
                ],
            ),
        ),
    ]


def _variant_id_rows(frame, dataset):
    rows = frame.select(
        F.col("variant_key").alias("entity_key"),
        F.explode("v_ids").alias("item"),
        F.col("key_method").alias("match_method"),
    )
    return rows.select(
        F.lit("variant").alias("entity_type"),
        "entity_key",
        F.col("item.id_type").alias("id_type"),
        F.col("item.id_value").alias("id_value"),
        F.lit(dataset).alias("source_dataset"),
        F.col("item.source_field").alias("source_field"),
        "match_method",
    )


def pharmgkb_variant_frame(rules, id_map):
    """PharmGKB variants keyed by an exact, unique rsID of another source, else
    by their own accession (`id_map`: unique rsID rows of the other sources)."""
    d = PHARMGKB_VARIANTS
    frame = _bronze("pharmgkb_variants").withColumn(
        "rsid_text",
        F.when(
            _clean("Variant_Name", rules, d).rlike(r"^rs\d+$"),
            _clean("Variant_Name", rules, d),
        ),
    )
    pairs = frame.select(
        F.col("Variant_ID").alias("own"),
        F.lit("rsid").alias("id_type"),
        F.col("rsid_text").alias("id_value"),
    ).filter(F.col("id_value").isNotNull())
    links = link_by_ids(pairs, id_map)
    frame = frame.join(links, frame["Variant_ID"] == links["own"], "left")
    own = F.concat(F.lit("pharmgkb_variant:"), F.col("Variant_ID"))
    return (
        frame.withColumn("variant_key", F.coalesce(F.col("entity_key"), own))
        .withColumn(
            "key_method",
            F.when(
                F.col("entity_key").isNotNull(), F.lit("rsid_via_other_source")
            ).otherwise(F.lit("own_source_id")),
        )
        .withColumn("v_source", F.lit(d))
        .withColumn(
            "v_ids",
            F.filter(
                F.array(
                    _id_item("pharmgkb_variant", F.col("Variant_ID"), "Variant_ID"),
                    _id_item("rsid", F.col("rsid_text"), "Variant_Name"),
                ),
                lambda item: item["id_value"].isNotNull(),
            ),
        )
        .filter(F.col("variant_key").isNotNull())
    )


def clinvar_other_ids(rules):
    """Crosswalk rows of the ClinVar `OtherIDs` list (`ClinGen:CA123,OMIM:...`): one
    row per listed id, the label in lower case as the id type."""
    item = F.explode(F.split(_clean("OtherIDs", rules, CLINVAR), r"\s*,\s*"))
    rows = (
        clinvar_frame(rules)
        .select("variant_key", "key_method", item.alias("item"))
        .withColumn("label", F.lower(F.regexp_extract("item", r"^([^:]+):", 1)))
        .withColumn("value", F.regexp_extract("item", r"^[^:]+:(.+)$", 1))
        .filter((F.col("label") != "") & (F.col("value") != ""))
    )
    return rows.select(
        F.lit("variant").alias("entity_type"),
        F.col("variant_key").alias("entity_key"),
        F.col("label").alias("id_type"),
        F.col("value").alias("id_value"),
        F.lit(CLINVAR).alias("source_dataset"),
        F.lit("OtherIDs").alias("source_field"),
        F.col("key_method").alias("match_method"),
    ).distinct()


def variant_crosswalk(rules):
    """Variant id rows (with the ClinVar `OtherIDs`); PharmGKB variants link through
    rsIDs that one variant of the other sources holds."""
    frames = variant_frames(rules)
    rows = _union([_variant_id_rows(frame, dataset) for dataset, frame in frames])
    # read twice: for the rsID map and for the result
    rows = store_temporary(
        rows.unionByName(clinvar_other_ids(rules)), "crosswalk_variant_rows"
    )
    id_map = unique_id_map(finish_crosswalk(rows), ["rsid"])
    pharmgkb = pharmgkb_variant_frame(rules, id_map)
    return rows.unionByName(_variant_id_rows(pharmgkb, PHARMGKB_VARIANTS))


def variant_id_map(xwalk):
    """The unique rsID rows of the variant crosswalk, without the PharmGKB rows
    (the map the PharmGKB link was made with)."""
    rows = xwalk.filter(
        (F.col("entity_type") == "variant")
        & (F.col("source_dataset") != PHARMGKB_VARIANTS)
    ).select(
        "entity_type",
        "entity_key",
        "id_type",
        "id_value",
        "source_dataset",
        "source_field",
        "match_method",
    )
    return unique_id_map(finish_crosswalk(rows), ["rsid"])


# COMMAND ----------

# DBTITLE 1,Genomics Silver -- Entity builders: variant names and claims


def variant_names(rules, id_map):
    keyed = {"key_col": "entity_key", "rules": rules, "entity_type": "variant"}
    clinvar = clinvar_frame(rules).withColumn("entity_key", F.col("variant_key"))
    gnomad = variant_frames(rules)[1][1].withColumn("entity_key", F.col("variant_key"))
    pharmgkb = pharmgkb_variant_frame(rules, id_map).withColumn(
        "entity_key", F.col("variant_key")
    )
    return _union(
        [
            names_frame(
                clinvar, dataset=CLINVAR, specs=[("Name", "hgvs_name", "text")], **keyed
            ),
            names_frame(
                gnomad,
                dataset=GNOMAD,
                specs=[("variant_id", "gnomad_variant_id", "text")],
                **keyed,
            ),
            names_frame(
                pharmgkb,
                dataset=PHARMGKB_VARIANTS,
                specs=[
                    ("Variant_Name", "name", "text"),
                    ("Synonyms", "synonym", "comma"),
                ],
                **keyed,
            ),
        ]
    )


def pharmgkb_variant_genes(rules, id_map, gene_map):
    """(entity_key, pharmgkb_gene_key, gene_link_method): the genes of a PharmGKB
    variant by its PharmGKB gene ids (`Gene_IDs`), else by its gene symbols
    (`Gene_Symbols`, position by position). `gene_map` holds the unique
    (id_type, id_value, entity_key) rows of the genes (`pharmgkb` and `symbol`)."""
    frame = pharmgkb_variant_frame(rules, id_map).withColumn(
        "entity_key", F.col("variant_key")
    )
    ids = F.split(_clean("Gene_IDs", rules, PHARMGKB_VARIANTS), r"\s*,\s*")
    symbols = F.split(_clean("Gene_Symbols", rules, PHARMGKB_VARIANTS), r"\s*,\s*")
    pairs = frame.select(
        "entity_key",
        F.posexplode_outer(ids).alias("position", "gene_id"),
        symbols.alias("symbols"),
    )
    symbol = F.element_at("symbols", F.col("position") + 1)
    pairs = pairs.withColumn("gene_symbol", F.upper(F.trim(symbol)))
    linked = link_entities(
        pairs.filter(F.col("gene_id").isNotNull() | F.col("gene_symbol").isNotNull()),
        [(F.trim(F.col("gene_id")), "pharmgkb"), (F.col("gene_symbol"), "symbol")],
        gene_map,
        "pharmgkb_gene_key",
        "gene_link_method",
    )
    return linked.select("entity_key", "pharmgkb_gene_key", "gene_link_method")


def variant_claims(rules, id_map, transcript_genes, gene_map):
    """Claims of the variant fields. `transcript_genes` (transcript_key,
    gene_key) turns the AlphaMissense transcript into a gene claim; `gene_map`
    links the PharmGKB variant genes. ClinVar claims carry their snapshot."""
    base = {"entity_type": "variant", "key_col": "entity_key", "rules": rules}
    clinvar = (
        clinvar_frame(rules)
        .withColumn("entity_key", F.col("variant_key"))
        .withColumnRenamed("snapshot", "source_snapshot")
    )
    alpha = (
        alphamissense_frame(rules)
        .withColumn("entity_key", F.col("variant_key"))
        .withColumn("tx_key", ensembl_unversioned_expr(F.col("transcript_id")))
        .join(
            F.broadcast(transcript_genes),
            F.col("tx_key") == F.col("transcript_key"),
            "inner",
        )
        .withColumn("transcript_id", F.col("gene_key"))
    )
    dbvar = dbvar_frame(rules).withColumn("entity_key", F.col("variant_key"))
    pharmgkb = pharmgkb_variant_frame(rules, id_map).withColumn(
        "entity_key", F.col("variant_key")
    )
    return _union(
        [
            claims_frame(
                clinvar,
                fields=[
                    ("variant_type", "Type"),
                    ("origin", "OriginSimple"),
                    ("rsid", "RS_dbSNP"),
                    ("gene_key", "GeneID"),
                    ("name", "Name"),
                    ("gene_symbol", "GeneSymbol"),
                    ("origin_detail", "Origin"),
                    ("chromosome_accession", "ChromosomeAccession"),
                    ("reference_allele_text", "ReferenceAllele"),
                    ("alternate_allele_text", "AlternateAllele"),
                    ("cytogenetic_location", "Cytogenetic"),
                    ("guidelines", "Guidelines"),
                    ("tested_in_genetic_testing_registry", "TestedInGTR"),
                    ("other_ids", "OtherIDs"),
                    ("submitter_categories", "SubmitterCategories"),
                ],
                source_dataset=CLINVAR,
                snapshot_col="source_snapshot",
                **base,
            ),
            claims_frame(
                alpha,
                fields=[("gene_key", "transcript_id")],
                source_dataset=ALPHAMISSENSE,
                **base,
            ),
            claims_frame(
                dbvar,
                fields=[
                    ("variant_type", "SVTYPE"),
                    ("name", "ID"),
                    ("structural_variant_length", "SVLEN"),
                    ("quality", "QUAL"),
                    ("source_file_type", "file_type"),
                ],
                numeric_fields=("structural_variant_length", "quality"),
                source_dataset=DBVAR,
                **base,
            ),
            *dbvar_info_claims(dbvar, **base),
            claims_frame(
                pharmgkb,
                fields=[
                    ("name", "Variant_Name"),
                    ("genomic_location", "Location"),
                    ("variant_annotation_count", "Variant_Annotation_count"),
                    ("clinical_annotation_count", "Clinical_Annotation_count"),
                    (
                        "level_1_2_clinical_annotation_count",
                        "Level_1_2_Clinical_Annotation_count",
                    ),
                    ("guideline_annotation_count", "Guideline_Annotation_count"),
                    ("label_annotation_count", "Label_Annotation_count"),
                ],
                numeric_fields=(
                    "variant_annotation_count",
                    "clinical_annotation_count",
                    "level_1_2_clinical_annotation_count",
                    "guideline_annotation_count",
                    "label_annotation_count",
                ),
                source_dataset=PHARMGKB_VARIANTS,
                **base,
            ),
            claims_frame(
                variant_frames(rules)[-1][1].withColumn(
                    "entity_key", F.col("variant_key")
                ),
                fields=[("quality", "QUAL"), ("filter_status", "FILTER")],
                numeric_fields=("quality",),
                source_dataset=THOUSAND_GENOMES,
                **base,
            ),
            claims_frame(
                pharmgkb_variant_genes(rules, id_map, gene_map).filter(
                    F.col("pharmgkb_gene_key").isNotNull()
                ),
                fields=[("gene_key", "pharmgkb_gene_key")],
                source_dataset=PHARMGKB_VARIANTS,
                **base,
            ),
        ]
    )


# COMMAND ----------

# DBTITLE 1,Genomics Silver -- Entity builders: id maps, symbol maps, links


def entity_id_map(xwalk, entity_type):
    """(id_type, id_value, entity_key) of the unique ids of one entity type."""
    return unique_id_map(xwalk.filter(F.col("entity_type") == entity_type))


def term_map(names, entity_type, term_types, id_type):
    """(id_type, id_value, entity_key) of the upper-case terms (of `term_types`)
    that exactly one entity of the type holds."""
    terms = (
        names.filter(
            (F.col("entity_type") == entity_type) & F.col("term_type").isin(*term_types)
        )
        .select(F.upper(F.col("term")).alias("id_value"), F.col("entity_key"))
        .distinct()
    )
    return (
        terms.groupBy("id_value")
        .agg(
            F.countDistinct("entity_key").alias("holders"),
            F.min("entity_key").alias("entity_key"),
        )
        .filter(F.col("holders") == 1)
        .select(F.lit(id_type).alias("id_type"), "id_value", "entity_key")
    )


def link_entities(df, specs, id_map, key_out, method_out):
    """Add `key_out` (the entity key of the first spec that finds one) and
    `method_out` (its id type, `unlinked` or `no_id`). A spec is (value Column,
    id type text or Column); `id_map` holds unique ids only, so no row is copied."""
    out = df
    keys, methods, values = [], [], []
    for index, (value, id_type) in enumerate(specs):
        tmp_value, tmp_key = f"_le_value_{index}", f"_le_key_{index}"
        tmp_id, tmp_type = f"_le_id_{index}", f"_le_type_{index}"
        out = out.withColumn(tmp_value, value)
        if isinstance(id_type, str):
            lookup = id_map.filter(F.col("id_type") == id_type).select(
                F.col("id_value").alias(tmp_id), F.col("entity_key").alias(tmp_key)
            )
            condition = F.col(tmp_value) == F.col(tmp_id)
            label = F.lit(id_type)
        else:
            out = out.withColumn(tmp_type, id_type)
            lookup = id_map.select(
                F.col("id_value").alias(tmp_id),
                F.col("id_type").alias(f"_le_maptype_{index}"),
                F.col("entity_key").alias(tmp_key),
            )
            condition = (F.col(tmp_value) == F.col(tmp_id)) & (
                F.col(tmp_type) == F.col(f"_le_maptype_{index}")
            )
            label = F.col(tmp_type)
        out = out.join(lookup, condition, "left")
        keys.append(F.col(tmp_key))
        methods.append(F.when(F.col(tmp_key).isNotNull(), label))
        values.append(F.col(tmp_value).isNotNull())
    out = out.withColumn(key_out, F.coalesce(*keys)).withColumn(
        method_out,
        F.coalesce(
            *methods,
            F.when(_reduce(lambda a, b: a | b, values), F.lit("unlinked")),
            F.lit("no_id"),
        ),
    )
    return out.drop(*[c for c in out.columns if c.startswith("_le_")])


def connected_labels(pairs) -> dict:
    """Member -> the smallest member of its group, for (first, second) pairs that
    connect their two members."""
    parent: dict = {}

    def root(member):
        while parent.setdefault(member, member) != member:
            parent[member] = parent[parent[member]]
            member = parent[member]
        return member

    for first, second in pairs:
        low, high = sorted((root(first), root(second)))
        parent[high] = low
    return {member: root(member) for member in list(parent)}


def split_curie(column, rules):
    """(id_type, id_value) Columns of a `LABEL:value` text; `OMIM:123` -> omim, 123."""
    text = F.col(column) if isinstance(column, str) else column
    label = F.regexp_extract(text, r"^([^:]+):", 1)
    value = F.regexp_extract(text, r"^[^:]+:(.*)$", 1)
    id_type = id_type_expr(label, rules)
    return id_type, id_value_expr(id_type, value)


def band_expr(entries, value, default):
    """Column expr: the label of the first band whose `below` is above `value`."""
    expr = F.lit(default)
    for entry in reversed(entries):
        expr = F.when(
            value < F.lit(float(entry["below"])), F.lit(entry["label"])
        ).otherwise(expr)
    return F.when(value.isNotNull(), expr)


def split_list(column, separators=r"[;|,]"):
    """Array of the trimmed, non-empty parts of a list text; null for no part.
    The array is an intermediate value: a notebook explodes it into rows."""
    text = F.col(column) if isinstance(column, str) else column
    parts = F.filter(
        F.transform(F.split(text, separators), lambda x: F.trim(x)), lambda x: x != ""
    )
    return F.when(F.size(parts) > 0, parts)


# COMMAND ----------

# DBTITLE 1,Genomics Silver -- Entity builders: parser UDFs (small text parsers over Spark rows)

HGVS_NAME_FIELDS = [
    ("transcript_accession", "string"),
    ("transcript_version", "int"),
    ("gene_symbol", "string"),
    ("coding_notation", "string"),
    ("coding_region", "string"),
    ("coding_start", "int"),
    ("coding_start_offset", "int"),
    ("coding_end", "int"),
    ("coding_end_offset", "int"),
    ("coding_edit_type", "string"),
    ("coding_reference_base", "string"),
    ("coding_alternate_base", "string"),
    ("coding_inserted_bases", "string"),
    ("protein_notation", "string"),
    ("protein_reference_amino_acid", "string"),
    ("protein_position", "int"),
    ("protein_end_reference_amino_acid", "string"),
    ("protein_end_position", "int"),
    ("protein_edit_type", "string"),
    ("protein_alternate_amino_acid", "string"),
    ("protein_inserted_amino_acids", "string"),
    ("parse_status", "string"),
]
HGVS_PROTEIN_FIELDS = [
    ("protein_notation", "string"),
    ("protein_reference_amino_acid", "string"),
    ("protein_position", "int"),
    ("protein_end_reference_amino_acid", "string"),
    ("protein_end_position", "int"),
    ("protein_edit_type", "string"),
    ("protein_alternate_amino_acid", "string"),
    ("protein_inserted_amino_acids", "string"),
]
TCGA_FIELDS = [
    ("project", "string"),
    ("tissue_source_site", "string"),
    ("participant_barcode", "string"),
    ("sample_barcode", "string"),
    ("sample_type_code", "string"),
    ("vial", "string"),
    ("portion", "string"),
    ("analyte", "string"),
    ("plate", "string"),
    ("center", "string"),
    ("parse_status", "string"),
]
PARSER_KEY = {
    "coding_notation": "c_notation",
    "coding_region": "c_region",
    "coding_start_offset": "c_start_offset",
    "coding_start": "c_start",
    "coding_end_offset": "c_end_offset",
    "coding_end": "c_end",
    "coding_edit_type": "c_edit_type",
    "coding_reference_base": "c_reference",
    "coding_alternate_base": "c_alternate",
    "coding_inserted_bases": "c_inserted",
    "protein_notation": "p_notation",
    "protein_reference_amino_acid": "p_reference",
    "protein_position": "p_position",
    "protein_end_reference_amino_acid": "p_end_reference",
    "protein_end_position": "p_end_position",
    "protein_edit_type": "p_edit_type",
    "protein_alternate_amino_acid": "p_alternate",
    "protein_inserted_amino_acids": "p_inserted",
}

# The parsed conditions are an intermediate list: a notebook explodes it into rows.
CONDITION_DDL = "array<struct<position:int,ids:array<string>,name:string,accession:string,pairing_status:string>>"


def _ddl(fields):
    return "struct<" + ",".join(f"{name}:{kind}" for name, kind in fields) + ">"


def hgvs_name_udf():
    names = [name for name, _ in HGVS_NAME_FIELDS]
    return F.udf(
        lambda text: tuple(parse_hgvs_name(text)[PARSER_KEY.get(n, n)] for n in names),
        _ddl(HGVS_NAME_FIELDS),
    )


def hgvs_protein_udf():
    names = [name for name, _ in HGVS_PROTEIN_FIELDS]
    return F.udf(
        lambda text: tuple(
            parse_hgvs_protein(text)[PARSER_KEY.get(n, n)] for n in names
        ),
        _ddl(HGVS_PROTEIN_FIELDS),
    )


def tcga_barcode_udf():
    names = [name for name, _ in TCGA_FIELDS]
    return F.udf(
        lambda text: tuple(parse_tcga_barcode(text)[n] for n in names),
        _ddl(TCGA_FIELDS),
    )


def clinvar_conditions_udf():
    keys = ("position", "ids", "name", "accession", "pairing_status")

    def parse(ids, names, accessions):
        return [
            tuple(row[k] for k in keys)
            for row in parse_clinvar_conditions(ids, names, accessions)
        ]

    return F.udf(parse, CONDITION_DDL)


def parse_distinct(df, inputs, parser, output: str):
    """`df` with `output` = `parser(*inputs)`; the parser runs once per distinct
    input and the result joins back null-safe."""
    keys = [f"_input_{i}" for i in range(len(inputs))]
    parsed = (
        df.select(*[F.col(c).alias(k) for c, k in zip(inputs, keys, strict=True)])
        .distinct()
        .withColumn(output, parser(*[F.col(k) for k in keys]))
    )
    matched = _reduce(
        lambda left, right: left & right,
        [F.col(c).eqNullSafe(F.col(k)) for c, k in zip(inputs, keys, strict=True)],
    )
    return df.join(parsed, matched, "left").drop(*keys)


def faers_date(column):
    """A FAERS `yyyymmdd` text as a date; null for a partial date."""
    text = F.col(column)
    return F.when(
        text.rlike(r"^\d{8}$"),
        F.expr(f"cast(try_to_timestamp({column}, 'yyyyMMdd') as date)"),
    )


# COMMAND ----------

# DBTITLE 1,Genomics Silver -- Entity builders: band helpers for the old cutoffs and weights


def from_band_expr(entries, value, default):
    """Column expr: the label of the first entry (list falling by `from`) whose
    `from` the value reaches; `default` when none."""
    expr = F.lit(default)
    for entry in reversed(entries):
        expr = F.when(value >= F.lit(entry["from"]), F.lit(entry["label"])).otherwise(
            expr
        )
    return F.when(value.isNotNull(), expr)


def points_expr(entries, value):
    """Column expr: the points of the first entry (list falling by `from`) whose
    `from` the value reaches; 0 when none."""
    expr = F.lit(0)
    for entry in reversed(entries):
        expr = F.when(value >= F.lit(entry["from"]), F.lit(entry["points"])).otherwise(
            expr
        )
    return F.coalesce(expr, F.lit(0))


def any_match_expr(entries, flags, test_names, default):
    """Column expr: the label of the first entry with any test whose flag name
    is in the array column `flags`; `test_names` turns a test into a flag name."""
    expr = F.lit(default)
    for entry in reversed(entries):
        condition = F.lit(False)
        for test in entry["any"]:
            condition = condition | F.array_contains(flags, test_names(test))
        expr = F.when(condition, F.lit(entry["label"])).otherwise(expr)
    return expr


# COMMAND ----------

# DBTITLE 1,Genomics Silver -- Entity builders: source columns and row shaping (use the notebook's RULES)


def source_text(column, dataset):
    """Trimmed text of a Bronze column; null for a placeholder."""
    return clean_placeholders(column, RULES, f"{dataset}.{column}")


def source_number(column, kind, dataset):
    """A Bronze column as a number (`int`, `bigint` or `double`)."""
    return typed_number(column, kind, RULES, f"{dataset}.{column}")


def source_double(column, dataset):
    return source_number(column, "double", dataset)


def source_typed(source, kind, dataset):
    """A Bronze column as the declared Spark type (text, number or boolean)."""
    text = source_text(source, dataset)
    if kind == "boolean":
        return F.when(text.isNotNull(), F.lower(text) == "true")
    if kind in ("int", "bigint", "double"):
        return source_number(source, kind, dataset)
    return text


def text_for(dataset):
    """`text(column)` of one dataset."""
    return lambda column: source_text(column, dataset)


def number_for(dataset, default_kind="double"):
    """`number(column, kind)` of one dataset."""
    return lambda column, kind=default_kind: source_number(column, kind, dataset)


def shape_rows(df, columns, dataset, fixed=None, from_source=False, **given):
    """The frame in the declared columns of a table: `fixed` literals, `given`
    Columns, else the same-named column of `df` (when `from_source`), else null."""
    fixed = fixed or {}
    values = []
    for name, kind in columns:
        if name == "source_dataset":
            value = F.lit(dataset)
        elif name in fixed:
            value = F.lit(fixed[name])
        elif name in given:
            value = given[name]
        elif from_source and name in df.columns:
            value = F.col(name)
        else:
            value = F.lit(None)
        values.append(value.cast(kind).alias(name))
    return df.select(*values)


def rows_factory(columns, label_column=None, from_source=False):
    """`rows(df, [label,] dataset, **given)` of one table."""

    def rows(df, *args, **given):
        if label_column is None:
            (dataset,) = args
            fixed = {}
        else:
            label, dataset = args
            fixed = {label_column: label}
        return shape_rows(df, columns, dataset, fixed, from_source, **given)

    return rows


def mapped_rows_factory(columns, label_column):
    """`rows(df, label, dataset, mapping)`: `mapping` gives the source column of a target column."""

    def rows(df, label, dataset, mapping):
        values = []
        for name, kind in columns:
            if name == label_column:
                value = F.lit(label)
            elif name == "source_dataset":
                value = F.lit(dataset)
            elif name in mapping:
                value = source_typed(mapping[name], kind, dataset)
            elif name in df.columns:
                value = F.col(name)
            else:
                value = F.lit(None)
            values.append(value.cast(kind).alias(name))
        return df.select(*values)

    return rows


def pair_linker(first_map, first_name, second_map, second_name):
    """`linked(df, first_specs, second_specs)`: two entity links, each with its key
    and its link method column."""

    def linked(df, first_specs, second_specs):
        df = link_entities(
            df, first_specs, first_map, f"{first_name}_key", f"{first_name}_link_method"
        )
        return link_entities(
            df,
            second_specs,
            second_map,
            f"{second_name}_key",
            f"{second_name}_link_method",
        )

    return linked


# COMMAND ----------

# DBTITLE 1,Genomics Silver -- Entity master builder (gene, transcript, protein, disease, drug)
# The key flags and the key-source rule of each entity type: the id types the
# crosswalk holds decide which kind of key the master has.


def _master_key_flags(entity_type: str) -> list:
    return {
        "gene": [
            (
                "in_ncbi",
                (F.col("source_dataset") == "ncbi_gene.gene_info")
                & (F.col("id_type") == "ncbi_gene"),
            )
        ],
        "transcript": [
            ("has_ensembl", F.col("id_type") == "ensembl_transcript"),
            ("has_refseq", F.col("id_type") == "refseq_rna"),
        ],
        "protein": [
            ("has_uniprot", F.col("id_type") == "uniprot"),
            ("has_own_ensembl", F.col("match_method") == "own_ensembl_protein"),
        ],
        "disease": [("has_medgen", F.col("id_type") == "medgen")],
        "drug": [
            ("has_chembl", F.col("id_type") == "chembl"),
            ("has_pharmgkb", F.col("id_type") == "pharmgkb"),
        ],
    }[entity_type]


def _master_key_source(entity_type: str):
    return {
        "gene": F.when(F.col("in_ncbi"), F.lit("ncbi_gene_id")).otherwise("own_id"),
        "transcript": F.when(F.col("has_ensembl"), "ensembl_transcript")
        .when(F.col("has_refseq"), "refseq_rna")
        .otherwise("own_refseq_annotation_name"),
        "protein": F.when(F.col("has_uniprot"), "uniprot_accession")
        .when(F.col("has_own_ensembl"), "own_ensembl_protein")
        .otherwise("own_refseq_protein"),
        "disease": F.when(F.col("has_medgen"), "medgen_cui").otherwise(
            "own_opentargets_id"
        ),
        "drug": F.when(F.col("has_chembl"), "chembl_id")
        .when(F.col("has_pharmgkb"), "pharmgkb_accession")
        .otherwise("own_tahoe_name"),
    }[entity_type]


CYTOBAND_PATTERNS = (
    ("cytoband_arm", r"([pq])"),
    ("cytoband_band", r"[pq](\d+)"),
    ("cytoband_sub_band", r"[pq]\d+\.(\d+)"),
)


def cytoband_parts(location):
    """(column name, Column) of the arm, band and sub-band of a cytoband text such as
    `19q13.43`; null when the text has no such part."""
    chromosome = r"^(?:[0-9]+|X|Y|MT)"
    return [
        (name, F.nullif(F.regexp_extract(location, chromosome + pattern, 1), F.lit("")))
        for name, pattern in CYTOBAND_PATTERNS
    ]


def build_master(entity_type: str, claims, xwalk, coordinates=None):
    """(rows, conflicts): the master rows of one entity type, shaped for
    `conform_union(..., "entity_master")` after `add_genomics_provenance`.
    `xwalk` is the whole crosswalk; `coordinates` (GRCh38, primary) is given for
    the types that carry an interval (gene, transcript)."""
    type_xwalk = xwalk.filter(F.col("entity_type") == entity_type)
    masters, conflicts = resolve_master(
        claims, entity_type=entity_type, fields=MASTER_FIELDS[entity_type]
    )
    keys = type_xwalk.groupBy("entity_key").agg(
        *[
            F.max(F.when(condition, F.lit(True))).alias(name)
            for name, condition in _master_key_flags(entity_type)
        ]
    )
    rows = keys.join(masters, "entity_key", "left")
    if coordinates is not None:
        rows = rows.join(
            coordinates.filter(F.col("entity_type") == entity_type).select(
                "entity_key",
                F.col("contig").alias("grch38_contig"),
                F.col("start_position").alias("grch38_start_position"),
                F.col("end_position").alias("grch38_end_position"),
                F.col("strand").alias("grch38_strand"),
                F.col("source_dataset").alias("grch38_source"),
            ),
            "entity_key",
            "left",
        )
    rows = rows.withColumn("entity_type", F.lit(entity_type)).withColumn(
        "key_source", _master_key_source(entity_type)
    )
    if entity_type == "gene":
        for name, part in cytoband_parts(F.col("map_location")):
            rows = rows.withColumn(name, part)
    rows = rows.withColumn("_srid", sha_key("entity_type", "entity_key"))
    return rows, conflicts


# COMMAND ----------

# DBTITLE 1,Genomics Silver -- Sequence windows and amino acid substitution rows (plain Python)
import math as _math

DNA_BASES = "ACGT"
PURINE_BASES = {"A", "G"}


def _run_length(sequence: str, start: int, base: str, step: int) -> int:
    """How many `base` follow `start` in a row, going by `step` (the start is not
    counted)."""
    count, at = 0, start + step
    while 0 <= at < len(sequence) and sequence[at] == base:
        count += 1
        at += step
    return count


def window_features(sequence, chunk_start, flank, position, reference, alternate):
    """The window of a variant in a staged genome chunk, and what follows from it.

    `sequence` holds the bases of the chunk with `flank` bases on each side, so its
    first base lies at position `chunk_start - flank`. Returns None when the window
    is incomplete (the position lies beyond the contig)."""
    centre = flank + position - chunk_start
    window = sequence[centre - flank : centre + flank + 1] if centre >= flank else ""
    if len(window) != 2 * flank + 1:
        return None
    base = window[flank]
    ref = (reference or "").upper()
    alt = (alternate or "").upper()
    known = sum(window.count(b) for b in DNA_BASES)
    snv = len(ref) == 1 and len(alt) == 1 and ref in DNA_BASES and alt in DNA_BASES
    return {
        "reference_base": base,
        "sequence_window": window,
        "reference_matches_genome": (
            window[flank : flank + len(ref)] == ref if ref.isalpha() else None
        ),
        "guanine_cytosine_share": (
            (window.count("G") + window.count("C")) / known if known else None
        ),
        "is_cpg_site": (base == "C" and window[flank + 1] == "G")
        or (base == "G" and window[flank - 1] == "C"),
        "homopolymer_length": (
            1
            + _run_length(window, flank, base, -1)
            + _run_length(window, flank, base, 1)
            if base in DNA_BASES
            else None
        ),
        "is_transition": (
            (ref in PURINE_BASES) == (alt in PURINE_BASES)
            if snv and ref != alt
            else None
        ),
    }


def substitution_rows(acids: dict, grantham: dict, blosum: dict) -> list[dict]:
    """One row per ordered pair of the amino acids: the BLOSUM62 score of the pair and
    the Grantham distance and the property changes from the first to the second."""
    rows = []
    for first, a in acids.items():
        for second, b in acids.items():
            distance = grantham["scale"] * _math.sqrt(
                grantham["alpha"] * (a["composition"] - b["composition"]) ** 2
                + grantham["beta"] * (a["polarity"] - b["polarity"]) ** 2
                + grantham["gamma"] * (a["volume"] - b["volume"]) ** 2
            )
            rows.append(
                {
                    "from_amino_acid": first,
                    "to_amino_acid": second,
                    "blosum62_score": blosum.get((first, second)),
                    "grantham_distance": distance,
                    "polarity_change": b["polarity"] - a["polarity"],
                    "hydropathy_change": b["hydropathy"] - a["hydropathy"],
                    "residue_volume_change": b["residue_volume"] - a["residue_volume"],
                    "charge_change": b["charge"] - a["charge"],
                }
            )
    return rows


# COMMAND ----------

# DBTITLE 1,Gold -- Configuration constants
GOLD_STAGE = "gold"
ANALYTICS_STAGE = "analytics"
KNOWLEDGE_STAGE = "knowledge"
SHARED_CONFORMED_SCHEMA = "shared_conformed"
GENOMICS_GOLD_SCHEMA = "genomics_gold"
ANALYTICS_SCHEMAS = {
    "energy": "energy_analytics",
    "commerce": "commerce_analytics",
    "genomics": "genomics_analytics",
    "literature": "literature_analytics",
    "logistics": "logistics_analytics",
}
SILVER_TECHNICAL = ("_silver_loaded_at", "_silver_run_id")
# Columns a parent join does not copy: the child keeps its own provenance.
PARENT_SKIP = (
    *SILVER_TECHNICAL,
    "source_system",
    "source_dataset",
    "source_record_id",
    "ecosystem",
)


def gold_schema_for(source: str) -> str:
    """source_system -> its `{ecosystem}_gold` schema."""
    return f"{ecosystem_for(source)}_gold"


# COMMAND ----------

# DBTITLE 1,Gold -- Run identity and provenance


def stage_of(rid: str) -> str:
    """`analytics` or `knowledge` for a run id of that stage, else `gold`."""
    for stage in (ANALYTICS_STAGE, KNOWLEDGE_STAGE):
        if rid.startswith(f"{stage}-"):
            return stage
    return GOLD_STAGE


def gold_run_id() -> str:
    return stage_run_id(GOLD_STAGE)


def analytics_run_id() -> str:
    return stage_run_id(ANALYTICS_STAGE)


def add_provenance(
    df: DataFrame, source_system: str, rid: str, ecosystem: str | None = None
) -> DataFrame:
    """The load columns of the stage (`_gold_*` or `_analytics_*`). A row keeps
    its own `source_system` and `ecosystem`; the arguments fill missing ones."""
    if "source_system" not in df.columns:
        df = df.withColumn("source_system", F.lit(source_system))
    if "ecosystem" not in df.columns:
        df = df.withColumn(
            "ecosystem", F.lit(ecosystem or ecosystem_for(source_system))
        )
    return add_stage_load_columns(df, stage_of(rid), rid)


def from_silver(df: DataFrame) -> DataFrame:
    """A Silver frame without its Silver load columns."""
    return df.drop(*[c for c in SILVER_TECHNICAL if c in df.columns])


def from_gold(df: DataFrame) -> DataFrame:
    """A Gold frame without its Gold load columns."""
    return df.drop(*[c for c in ("_gold_loaded_at", "_gold_run_id") if c in df.columns])


# COMMAND ----------

# DBTITLE 1,Gold -- Hard-fail gate


def check(
    component: str,
    source: str,
    metric_name: str,
    condition: bool,
    *,
    detail: str = "",
    metric_value: float | None = None,
    rid: str,
) -> None:
    """Logs the result (Silver `audit`, stage from the run id) and RAISES when
    `condition` is False: a failed check stops the notebook."""
    audit(
        component,
        source,
        metric_name,
        metric_value,
        status="PASS" if condition else "FAIL",
        error=detail or None,
        rid=rid,
        stage=stage_of(rid),
    )
    if not condition:
        flush_logs()
        raise RuntimeError(
            f"{stage_of(rid).upper()} GATE FAILED: {component}.{metric_name} -- "
            f"{detail or 'no detail given'}"
        )


def assert_unique_grain(
    df: DataFrame, key_cols: list[str], *, component: str, source: str, rid: str
) -> None:
    """Raises via check() when a key_cols group has more than one row."""
    dup_n = df.groupBy(*key_cols).count().filter(F.col("count") > 1).count()
    check(
        component,
        source,
        "grain_duplicate_keys",
        dup_n == 0,
        detail=f"key_cols={key_cols} duplicate_groups={dup_n}",
        metric_value=float(dup_n),
        rid=rid,
    )


# COMMAND ----------

# DBTITLE 1,Gold


# DBTITLE 1,Read
def read_gold(table: str, *, source: str, schema: str | None = None) -> DataFrame:
    return spark.table(f"{CATALOG}.{schema or gold_schema_for(source)}.{table}")


def read_shared_conformed(table: str) -> DataFrame:
    return spark.table(f"{CATALOG}.{SHARED_CONFORMED_SCHEMA}.{table}")


# COMMAND ----------

# DBTITLE 1,Gold -- Gate, write, inspect and validate every table of a notebook
# `tables` maps a table name to (frame, grain columns); `schema` is the target.


_PREVIOUS_VERSION = {}


def write_tables(
    tables: dict, *, schema: str, source: str, component: str, rid: str
) -> None:
    """Full overwrite of each table; prints the rollback line, writes a
    watermark row (Silver `watermark`, stage from the run id) and keeps the
    version before the write for `gate_tables`."""
    for table, (frame, _) in tables.items():
        started = now_utc()
        full = f"{CATALOG}.{schema}.{table}"
        frame.write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).saveAsTable(full)
        n, previous = delta_write_result(full)
        _PREVIOUS_VERSION[full] = previous
        print_rollback(full, previous)
        watermark(component, source, n, "COMPLETE", rid, started, stage=stage_of(rid))
        print(f"OK  {full}: {n if n is not None else '?'} rows")
    flush_logs()


def gate_tables(
    tables: dict, *, schema: str, source: str, component: str, rid: str
) -> None:
    """Hard-fail grain gate on the written tables. A table with a duplicate key
    goes back to its version before the write (a new table is dropped); the
    notebook then stops once, after every table was checked."""
    failed = []
    for table, (_, grain) in tables.items():
        full = f"{CATALOG}.{schema}.{table}"
        dup_n = repeated_keys(spark.table(full), grain)
        detail = f"{table} key_cols={grain} duplicate_groups={dup_n}"
        audit(
            component,
            source,
            "grain_duplicate_keys",
            float(dup_n),
            status="PASS" if dup_n == 0 else "FAIL",
            error=detail,
            rid=rid,
            stage=stage_of(rid),
        )
        if dup_n:
            previous = _PREVIOUS_VERSION.get(full, "unknown")
            if previous == "unknown":
                detail += " (no restore point: write_tables did not run here)"
            elif previous is None:
                spark.sql(f"DROP TABLE IF EXISTS {full}")
                detail += " (new table dropped)"
            else:
                spark.sql(f"RESTORE TABLE {full} TO VERSION AS OF {previous}")
                detail += " (restored to the version before the write)"
            failed.append(detail)
    flush_logs()
    if failed:
        raise RuntimeError(
            f"{stage_of(rid).upper()} GATE FAILED: {component}.grain_duplicate_keys "
            f"-- {'; '.join(failed)}"
        )


# Findings rows that would show a data value (a minimum, a maximum, the values
# of a category column); they are left out of the Gold and analytics findings.
VALUE_CHECKS = tuple(f"| {prefix}" for prefix in ("min:", "max:", "value_counts:"))


def without_values(blocks: list) -> list:
    """The findings blocks without the rows of VALUE_CHECKS; an emptied block
    (header lines only) is dropped."""
    kept = []
    for category, table in blocks:
        lines = [
            line for line in table.splitlines() if not line.startswith(VALUE_CHECKS)
        ]
        if len(lines) > 2:
            kept.append((category, "\n".join(lines)))
    return kept


def inspect_tables(
    tables: dict,
    *,
    schema: str,
    findings: str,
    source: str,
    component: str,
    rid: str,
    counted: dict | None = None,
) -> None:
    """Silver `inspect_table` on each written table, without data values; the
    section goes to `src/findings/<stage>_findings/<findings>.md` (kept local).
    The grain was checked by `gate_tables` on the same written table. `counted`
    (table -> column names) limits the distinct counts of a very large table."""
    for table in tables:
        full = f"{CATALOG}.{schema}.{table}"
        frame = spark.table(full)
        kept = (counted or {}).get(table)
        blocks = inspect_table(
            frame,
            table,
            source=findings,
            component=component,
            rid=rid,
            extra_checks={"duplicate_key_groups_at_gate": 0},
            full_name=full,
            skip_distinct=(
                None if kept is None else frozenset(set(frame.columns) - set(kept))
            ),
        )
        write_silver_findings(
            findings,
            f"{component.split('/')[-1]}__{table}",
            table,
            without_values(blocks),
            stage=stage_of(rid),
        )


def validate_tables(
    tables, *, schema: str, source: str, component: str, rid: str
) -> None:
    """The last cell of a notebook: every table exists and has rows."""
    for table in tables:
        full = f"{CATALOG}.{schema}.{table}"
        rows = spark.table(full).count() if spark.catalog.tableExists(full) else 0
        check(
            component,
            source,
            f"{table}_has_rows",
            rows > 0,
            detail=full,
            metric_value=float(rows),
            rid=rid,
        )
        print(f"OK  {full}: {rows} rows")
    flush_logs()


# COMMAND ----------

# DBTITLE 1,Gold -- Column helpers


def ratio(numerator, denominator):
    """numerator / denominator; null when the denominator is 0."""
    num = F.col(numerator) if isinstance(numerator, str) else numerator
    den = F.col(denominator) if isinstance(denominator, str) else denominator
    return num / F.nullif(den, F.lit(0))


def sorted_values(column: str):
    """The distinct values of a group as one `|`-separated sorted text."""
    return F.concat_ws("|", F.array_sort(F.collect_set(column)))


def one_resolution(df: DataFrame, keys: list[str], column: str, *, largest: bool):
    """The rows whose `column` is the largest (or smallest) of their `keys`."""
    window = Window.partitionBy(*keys)
    pick = F.max(column) if largest else F.min(column)
    return (
        df.withColumn("_pick", pick.over(window))
        .filter(F.col(column) == F.col("_pick"))
        .drop("_pick")
    )


def columns_to_rows(df: DataFrame, keep: list[str], rows: list) -> DataFrame:
    """One output row per struct of `rows` (same fields), with the `keep` columns."""
    return df.select(*keep, F.explode(F.array(*rows)).alias("_row")).select(
        *keep, "_row.*"
    )


# COMMAND ----------

# DBTITLE 1,Gold -- Row counts and Silver coverage of a notebook


def check_row_counts(expected: dict, *, schema: str, source, component, rid) -> None:
    """Hard-fail check: each written table holds the rows of its Silver frames
    (table -> list of frames)."""
    for table, frames in expected.items():
        gold_rows = spark.table(f"{CATALOG}.{schema}.{table}").count()
        silver_rows = sum(frame.count() for frame in frames)
        check(
            component,
            source,
            f"every_silver_row_in_{table}",
            gold_rows == silver_rows,
            detail=f"gold={gold_rows} silver={silver_rows}",
            metric_value=float(gold_rows - silver_rows),
            rid=rid,
        )


def check_every_table_feeds(feeds: dict, schemas, *, source, component, rid) -> None:
    """Hard-fail check: every table of the Silver `schemas` is in `feeds`."""
    unfed = unfed_tables(feeds, silver_tables(schemas))
    check(
        component,
        source,
        "every_silver_table_feeds_a_gold_table",
        not unfed,
        detail=", ".join(unfed),
        metric_value=float(len(unfed)),
        rid=rid,
    )
    flush_logs()


# COMMAND ----------

# DBTITLE 1,Analytics -- Station day values
# One station and one local day.
STATION_DAY = ["location_key", "local_date"]


def station_days(weather_daily, weather_observation, rules: dict) -> DataFrame:
    """One row per DWD station and local day. A rain or sunshine sum of a day with
    fewer hourly values than `station_day_minimum_hours` is NULL; the two
    `*_day_is_complete` flags say it for the temperature and the gust."""
    minimum = rules["station_day_minimum_hours"]
    is_source = F.col("source_system") == rules["station_weather_source"]
    hourly = is_source & (
        F.col("interval_seconds") == rules["station_weather_interval_seconds"]
    )
    radiation_rows = is_source & (
        F.col("interval_seconds") == rules["station_radiation_interval_seconds"]
    )
    air = (
        weather_daily.filter(is_source & (F.col("variable") == "air_temperature"))
        .groupBy(*STATION_DAY)
        .agg(
            *[
                F.max(F.when(F.col("statistic") == statistic, F.col("value"))).alias(
                    f"{statistic}_air_temperature_degc"
                )
                for statistic in ("mean", "min", "max")
            ],
            (~F.max(F.coalesce("is_incomplete_day", F.lit(False)))).alias(
                "temperature_day_is_complete"
            ),
        )
    )
    gust, rain = F.col("wind_max_gust_m_per_s"), F.col("precipitation_mm")
    speed = F.col("wind_mean_speed_m_per_s")
    wind = (
        weather_observation.filter(
            hourly & (speed.isNotNull() | gust.isNotNull() | rain.isNotNull())
        )
        .groupBy(*STATION_DAY)
        .agg(
            F.avg(speed).alias("mean_wind_speed_m_per_s"),
            F.max(gust).alias("max_wind_gust_m_per_s"),
            (F.count(gust) >= minimum["wind_gust"]).alias("wind_gust_day_is_complete"),
            F.when(F.count(rain) >= minimum["precipitation"], F.sum(rain)).alias(
                "precipitation_mm"
            ),
        )
    )
    radiation = (
        weather_observation.filter(
            radiation_rows & F.col("global_radiation_w_per_m2").isNotNull()
        )
        .groupBy(*STATION_DAY)
        .agg(F.avg("global_radiation_w_per_m2").alias("mean_global_radiation_w_per_m2"))
    )
    minutes = F.col("sunshine_duration_minutes")
    sunshine = (
        weather_observation.filter(
            hourly & (F.col("interval_reference") == "clock") & minutes.isNotNull()
        )
        .groupBy(*STATION_DAY)
        .agg(
            F.when(F.count(minutes) >= minimum["sunshine"], F.sum(minutes)).alias(
                "sunshine_duration_minutes"
            )
        )
    )
    days = air
    for part in (wind, radiation, sunshine):
        days = days.join(part, STATION_DAY, "full")
    return days


# COMMAND ----------

# DBTITLE 1,Analytics -- Home energy units of the German unit register
HOME_SOLAR_PRODUCTS = {
    "rooftop solar": "rooftop_solar",
    "plug-in solar": "plug_in_solar",
}
HOME_ENERGY_PRODUCTS = (*HOME_SOLAR_PRODUCTS.values(), "battery_storage")


def home_energy_units(units, rules: dict) -> DataFrame:
    """One row per rooftop solar, plug-in solar and battery unit of home size
    (`home_unit_maximum_kw`), with the local day it started; `units` as read."""
    battery = F.col("unit_type") == "electricity_storage"
    product = F.when(battery, F.lit("battery_storage")).when(
        F.col("unit_type") == "solar",
        lit_map(HOME_SOLAR_PRODUCTS)[F.col("solar_plant_type_label_en")],
    )
    return (
        with_register_days(units, ["commissioning_date"])
        .withColumn("home_energy_product", product)
        .filter(
            F.col("home_energy_product").isNotNull()
            & (F.col("capacity_gross_kw") <= rules["home_unit_maximum_kw"])
            & F.col("commissioning_date").isNotNull()
        )
        .select(
            "home_energy_product",
            F.lower("federal_state").alias("federal_state"),
            "nuts_region_code",
            F.col("commissioning_date").alias("commissioning_day"),
        )
    )


def last_complete_register_day(units, rules: dict):
    """The last day of the last month that the unit register covers well: units are
    registered late, so the newest months are left out; `units` as read."""
    newest = (
        with_register_days(units, ["registration_date"])
        .filter(F.col("unit_type").isin("solar", "electricity_storage"))
        .agg(F.max("registration_date").alias("_newest"))
    )
    late = -int(rules["register_late_months"])
    return newest.select(F.last_day(F.add_months("_newest", late))).first()[0]


# COMMAND ----------

# DBTITLE 1,Analytics -- Experiment statistics (two independent groups)
# Two-sided 95 percent interval of the normal distribution.
NORMAL_QUANTILE = 1.959964
# Chebyshev coefficients of the complementary error function (Numerical Recipes,
# `erfcc`); the relative error is below 1.2e-7 for every argument.
ERFC_COEFFICIENTS = (
    -1.26551223,
    1.00002368,
    0.37409196,
    0.09678418,
    -0.18628806,
    0.27886807,
    -1.13520398,
    1.48851587,
    -0.82215223,
    0.17087277,
)


def two_sided_p_value(z_score):
    """Two-sided p-value of a z-score (a Column) under the normal distribution."""
    x = F.abs(z_score) / _math.sqrt(2)
    t = 1 / (1 + x / 2)
    series = F.lit(ERFC_COEFFICIENTS[-1])
    for coefficient in reversed(ERFC_COEFFICIENTS[:-1]):
        series = F.lit(coefficient) + t * series
    return F.least(F.lit(1.0), t * F.exp(series - x * x))


def with_experiment_statistics(df: DataFrame) -> DataFrame:
    """Difference, 95 percent interval, effect size and p-value of a treatment
    against a control group. Reads `control_` and `treatment_` `count`, `mean` and
    `variance`; unequal variances (Welch), normal distribution (large groups)."""
    difference = F.col("treatment_mean") - F.col("control_mean")
    error = F.sqrt(
        ratio("control_variance", "control_count")
        + ratio("treatment_variance", "treatment_count")
    )
    deviation = F.sqrt((F.col("control_variance") + F.col("treatment_variance")) / 2)
    return df.withColumns(
        {
            "mean_difference": difference,
            "relative_mean_difference": ratio(difference, F.abs("control_mean")),
            "standardized_effect_size": ratio(difference, deviation),
            "difference_standard_error": error,
            "difference_confidence_lower": difference - NORMAL_QUANTILE * error,
            "difference_confidence_upper": difference + NORMAL_QUANTILE * error,
            "p_value": two_sided_p_value(ratio(difference, error)),
        }
    )


def with_adjusted_p_value(df: DataFrame, family: list[str]) -> DataFrame:
    """`p_value_adjusted`: the Benjamini-Hochberg value inside each `family`; a row
    without a p-value stays NULL and does not count."""
    by_rank = Window.partitionBy(*family).orderBy(F.col("p_value").asc_nulls_last())
    from_here = by_rank.rowsBetween(Window.currentRow, Window.unboundedFollowing)
    scaled = (
        F.col("p_value")
        * F.count("p_value").over(Window.partitionBy(*family))
        / F.row_number().over(by_rank)
    )
    return (
        df.withColumn("_scaled", scaled)
        .withColumn(
            "p_value_adjusted",
            F.when(
                F.col("p_value").isNotNull(),
                F.least(F.lit(1.0), F.min("_scaled").over(from_here)),
            ),
        )
        .drop("_scaled")
    )


# COMMAND ----------

# DBTITLE 1,Gold -- Joins of parent attributes


def with_parent(
    df: DataFrame,
    parent: DataFrame,
    *,
    on: str,
    prefix: str,
    parent_key: str | None = None,
) -> DataFrame:
    """Left join of every parent column (provenance excluded), renamed
    `<prefix><column>`; `parent_key` defaults to `on`."""
    key = parent_key or on
    columns = [c for c in parent.columns if c != key and c not in PARENT_SKIP]
    slim = parent.select(
        F.col(key).alias("_parent_key"), *[F.col(c).alias(prefix + c) for c in columns]
    )
    return df.join(slim, F.col(on) == F.col("_parent_key"), "left").drop("_parent_key")


SUBSTITUTION_COLUMNS = (
    "blosum62_score",
    "grantham_distance",
    "polarity_change",
    "hydropathy_change",
    "residue_volume_change",
    "charge_change",
)


def with_substitution(
    df: DataFrame, substitution: DataFrame, reference: str, alternate: str
) -> DataFrame:
    """`df` with the BLOSUM62 score and the property changes of its amino acid pair
    (a left join on the two one letter code columns `reference` and `alternate`)."""
    pairs = substitution.select(
        F.col("from_amino_acid").alias(reference),
        F.col("to_amino_acid").alias(alternate),
        *SUBSTITUTION_COLUMNS,
    )
    return df.join(F.broadcast(pairs), [reference, alternate], "left")


def drop_empty_columns(df: DataFrame) -> DataFrame:
    """`df` without the columns that are null in every row (one aggregation)."""
    counts = df.agg(*[F.count(F.col(c)).alias(c) for c in df.columns]).first()
    return df.select(*[c for c in df.columns if counts[c]])


def master_rows(master: DataFrame, entity_type: str, key: str) -> DataFrame:
    """The `entity_master` rows of one entity type, keyed by `key`, without the
    columns that no entity of the type fills."""
    rows = from_silver(master).filter(F.col("entity_type") == entity_type)
    return drop_empty_columns(rows.drop(key).withColumnRenamed("entity_key", key))


# COMMAND ----------

# DBTITLE 1,Gold -- Genomics profile rules and typed tables
# Variant rules kept out of `variant_profile`: `structural_variant_profile` holds
# their attributes (variant rows and variant x gene rows).
STRUCTURAL_RULES = ("structural_variant_features",)
# The widest typed table (owner, 2026-11): record kinds that would pass it stay apart.
MAX_TYPED_COLUMNS = 140
GENOMICS_SILVER_SCHEMAS = ("genomics_silver", "genomics_silver_reference")
ENERGY_SILVER_SCHEMAS = ("energy_silver", "energy_silver_reference")
COMMERCE_SILVER_SCHEMAS = ("commerce_silver",)
LITERATURE_SILVER_SCHEMAS = ("literature_silver",)
LOGISTICS_SILVER_SCHEMAS = ("logistics_silver",)


def mixed_columns(dtypes: list) -> set:
    """The column names that have more than one type in the (name, type) lists."""
    seen: dict[str, set] = {}
    for listing in dtypes:
        for name, dtype in listing:
            seen.setdefault(name, set()).add(dtype)
    return {name for name, kinds in seen.items() if len(kinds) > 1}


def typed_table(parts: dict) -> tuple:
    """One table from `parts`, kind -> (frame, key columns). The columns are the
    union of the parts; `record_kind` names the part and `record_key` is the hash
    of the kind and the part's key columns. A name with two types becomes text in
    every part. Returns (frame, grain); raises when the table is wider than
    MAX_TYPED_COLUMNS (two Gold load columns are added after this call)."""
    mixed = mixed_columns([frame.dtypes for frame, _ in parts.values()])
    out = None
    for kind, (frame, keys) in parts.items():
        for name in mixed & set(frame.columns):
            frame = frame.withColumn(name, F.col(name).cast("string"))
        part = frame.withColumn("record_kind", F.lit(kind)).withColumn(
            "record_key", sha_key("record_kind", *keys)
        )
        out = part if out is None else out.unionByName(part, allowMissingColumns=True)
    first = ["record_kind", "record_key"]
    out = out.select(*first, *[c for c in out.columns if c not in first])
    if len(out.columns) + 2 > MAX_TYPED_COLUMNS:
        raise RuntimeError(
            f"typed table of {sorted(parts)} has {len(out.columns) + 2} columns, "
            f"more than {MAX_TYPED_COLUMNS}"
        )
    return out, first


def unfed_tables(feeds: dict, catalog: set) -> list:
    """The Silver tables of `catalog` that no Gold table of `feeds` (Gold table ->
    its Silver tables) is built from."""
    fed = {name for names in feeds.values() for name in names}
    return sorted(catalog - fed)


def silver_tables(schemas) -> set:
    """The table names of the given Silver schemas."""
    return {
        row["tableName"]
        for schema in schemas
        for row in spark.sql(f"SHOW TABLES IN {CATALOG}.{schema}").collect()
    }


def pick_column(df: DataFrame, attribute: str, rule: str | None = None) -> str:
    """The column of a profile table that holds a pivoted Silver attribute: the
    attribute name, else `<rule>__<attribute>` (the pivot name when two rules
    share the attribute), else its one `<any rule>__<attribute>` name. Raises
    when no column or more than one column matches."""
    if attribute in df.columns:
        return attribute
    if rule and f"{rule}__{attribute}" in df.columns:
        return f"{rule}__{attribute}"
    found = [c for c in df.columns if c.endswith(f"__{attribute}")]
    if len(found) != 1:
        raise RuntimeError(f"attribute {attribute!r}: matching columns {found}")
    return found[0]


# COMMAND ----------

# DBTITLE 1,Gold -- Pivot of Silver attributes (entity_derived_attribute)
VALUE_COLUMNS = {
    "text": "value_text",
    "number": "value_number",
    "boolean": "value_boolean",
}
# One profile cell: an entity, a rule, an attribute and a value type.
VALUE_GROUP = ("entity_type", "entity_key", "rule_name", "attribute", "value_type")
MULTI_VALUE_COLUMNS = (
    *VALUE_GROUP,
    *VALUE_COLUMNS.values(),
    "method",
    "matched_text",
    "text_source",
    "source_record_id",
)


def multi_value_attributes(attributes: DataFrame) -> DataFrame:
    """The attribute rows of a cell with more than one value; the profiles
    leave such a cell empty. The cells are counted on the key columns only and
    joined back, so no full row is shuffled."""
    cells = (
        attributes.groupBy(*VALUE_GROUP)
        .count()
        .filter(F.col("count") > 1)
        .select(*[F.col(c).alias(f"_cell_{c}") for c in VALUE_GROUP])
    )
    same_cell = [F.col(c).eqNullSafe(F.col(f"_cell_{c}")) for c in VALUE_GROUP]
    return attributes.join(cells, same_cell, "left_semi").select(*MULTI_VALUE_COLUMNS)


def attribute_columns(attributes: DataFrame, entity_type: str) -> dict:
    """(rule, attribute, value type) -> Gold column name for one entity type.
    A name used by two rules becomes `<rule>__<attribute>`; a name with two
    value types gets `__<type>`."""
    names = (
        attributes.filter(F.col("entity_type") == entity_type)
        .select("rule_name", "attribute", "value_type")
        .distinct()
        .collect()
    )
    rules_of: dict[str, set] = {}
    types_of: dict[tuple, set] = {}
    for r in names:
        rules_of.setdefault(r["attribute"], set()).add(r["rule_name"])
        types_of.setdefault((r["rule_name"], r["attribute"]), set()).add(
            r["value_type"]
        )
    columns = {}
    for r in names:
        rule, attribute, kind = r["rule_name"], r["attribute"], r["value_type"]
        name = attribute if len(rules_of[attribute]) == 1 else f"{rule}__{attribute}"
        if len(types_of[(rule, attribute)]) > 1:
            name = f"{name}__{kind}"
        columns[(rule, attribute, kind)] = name
    return columns


def pivot_attributes(
    attributes: DataFrame,
    entity_type: str,
    columns: dict,
    *,
    key: str,
    component: str,
    source: str,
    rid: str,
    rules=None,
    exclude=(),
) -> DataFrame:
    """One row per entity, one column per attribute of the chosen rules (all
    rules but `exclude` when `rules` is None); a keyword match adds
    `<column>__matched_text`. A cell with more than one value stays empty (its
    rows are in `multi_value_attribute`); raises when two attributes share a
    column. A cell is counted once, by an aggregation on (entity, column)."""
    chosen = {
        k: name
        for k, name in columns.items()
        if (k[0] in rules if rules is not None else k[0] not in exclude)
    }
    if len(set(chosen.values())) != len(chosen):
        raise ValueError(f"{component}: two attributes share a {entity_type} column")
    names = spark.createDataFrame(
        [(*k, name) for k, name in chosen.items()],
        "rule_name string, attribute string, value_type string, _column string",
    )
    cells = (
        attributes.filter(F.col("entity_type") == entity_type)
        .join(F.broadcast(names), ["rule_name", "attribute", "value_type"])
        .groupBy("entity_key", "_column", "value_type")
        .agg(
            F.count(F.lit(1)).alias("_values"),
            *[F.first(column).alias(column) for column in VALUE_COLUMNS.values()],
            F.first("matched_text").alias("matched_text"),
        )
    )
    single = F.col("_values") == 1
    parts = []
    for kind, value in VALUE_COLUMNS.items():
        values = sorted({n for k, n in chosen.items() if k[2] == kind})
        if values:
            parts.append(
                cells.filter(F.col("value_type") == kind)
                .groupBy("entity_key")
                .pivot("_column", values)
                .agg(F.first(F.when(single, F.col(value))))
            )
    matched = cells.filter(single & F.col("matched_text").isNotNull())
    matched_names = [
        r["_column"] for r in matched.select("_column").distinct().collect()
    ]
    if matched_names:
        parts.append(
            matched.withColumn("_column", F.concat("_column", F.lit("__matched_text")))
            .groupBy("entity_key")
            .pivot("_column", sorted(f"{n}__matched_text" for n in matched_names))
            .agg(F.first("matched_text"))
        )
    if not parts:
        return cells.select(F.col("entity_key").alias(key)).limit(0)
    out = parts[0]
    for part in parts[1:]:
        out = out.join(part, "entity_key", "full")
    return out.withColumnRenamed("entity_key", key)


def join_profile(
    base: DataFrame,
    pivot: DataFrame,
    key: str,
    how: str = "full",
    suffix: str = "__attribute",
) -> DataFrame:
    """`base` joined with pivoted columns; a column named like a base column gets
    `suffix`, so no column name repeats."""
    for column in pivot.columns:
        if column != key and column in base.columns:
            pivot = pivot.withColumnRenamed(column, f"{column}{suffix}")
    return base.join(pivot, key, how)


def full_profile(
    base: DataFrame,
    attributes: DataFrame,
    entity_type: str,
    *,
    key: str,
    component: str,
    source: str,
    rid: str,
    exclude=(),
    columns: dict | None = None,
) -> DataFrame:
    """`base` (one row per entity) and every attribute of the entity type but the
    `exclude` rules; an entity in only one of the two keeps its row. `columns`
    (from `attribute_columns`) is read once per entity type when not given."""
    pivot = pivot_attributes(
        attributes,
        entity_type,
        columns or attribute_columns(attributes, entity_type),
        key=key,
        exclude=exclude,
        component=component,
        source=source,
        rid=rid,
    )
    return add_provenance(
        join_profile(base, pivot, key), source, rid, ecosystem="genomics"
    )


# COMMAND ----------

# DBTITLE 1,EDA -- Imports
import contextlib
import datetime as _dt
import itertools as _it
import math

import matplotlib.pyplot as plt

# Do NOT force a backend here -- Databricks installs its own inline backend and
# forcing "Agg" makes plt.show() a no-op, so figures stop rendering in the
# notebook (the PNGs still save, but the cell shows nothing).

# A figure axis stays readable to about this many categorical bars; beyond it
# the label band is unreadable, so the helpers cap and say how many were hidden.
MAX_XTICKS = 40
# Truncate a single category label to this width in a figure (full text stays
# in the exported markdown tables/lists).
LABEL_CLIP = 28

# (GERMAN_TS_FORMATS and DE_BBOX are defined once, in the Silver cells.)

# The layered modelling-risk checklist every EDA notebook answers, in a fixed
# order so a reader can confirm each was considered. A notebook supplies one
# entry per category -- an explicit "not applicable -- <why>" still counts.
LEAKAGE_CATEGORIES = (
    "Grain / grain drift",
    "Join multiplication (1:N / M:N expansion)",
    "Target contamination",
    "Temporal / post-event leakage",
    "Proxy leakage",
    "Split / entity leakage",
    "Historical-reference (point-in-time) leakage",
    "Survivorship / coverage bias",
    "Missingness leakage",
    "Duplicate-event leakage",
    "Target / feature temporal misalignment",
    "Unit / sign / circular-feature leakage",
    "Data-generation-process leakage",
    "Class / label instability",
    "Label availability lag",
    "Source / version / regime change",
    "Sample-vs-full divergence",
)

# Sources read in place from the Databricks Samples Volume.
SAMPLES_VOLUME_ROOT = "/Volumes/samples/databricks/datasets"
SUPPORT_HINTS = ("readme", "license", "licence", "description", "citation", "notice")
DELIMITERS = {"\t": "tab", ";": "semicolon", ",": "comma", "|": "pipe"}
SEP_CHOICES = ("\t", ";", ",", "|")

# Article text and link-graph sources.
# Words per section above which a section probably exceeds a 256-token chunk.
WORDS_PER_CHUNK_PROXY = 190
QUANTILE_PROBS = (0.01, 0.25, 0.5, 0.75, 0.95, 0.99)
# An inline section heading such as "== History ==" inside one-line text.
HEADING_PATTERN = r"\s={2,}[^=\n]{1,100}?={2,}\s"
CLEAN_STEPS = (
    (r"(?s)<ref[^>/]*>.*?</ref>", ""),
    (r"<ref[^>]*/>", ""),
    (r"\{\{[^{}]*\}\}", ""),
    (r"\{\{[^{}]*\}\}", ""),
    (r"\{\{[^{}]*\}\}", ""),
    (r"\[\[(?:[^\]|]*\|)?([^\]]*)\]\]", "$1"),
    (r"\[https?://[^\s\]]+\s?([^\]]*)\]", "$1"),
    (r"<[^>]+>", ""),
    (r"https?://\S+", ""),
    (r"'{2,5}", ""),
    (r"\s+", " "),
)
MARKUP_PATTERNS = {
    "newline": r"\n",
    "inline_heading": HEADING_PATTERN,
    "wiki_link": r"\[\[",
    "template_brace": r"\{\{",
    "html_tag": r"<[a-zA-Z/][^>]*>",
    "url": r"https?://",
    "redirect": r"(?i)^\s*#redirect",
}

# Genomics Gold tables.
PROVENANCE_COLUMNS = ("source_system", "ecosystem", "_gold_loaded_at", "_gold_run_id")
NUMERIC_DTYPES = ("int", "bigint", "smallint", "tinyint", "double", "float")
KEY_SUFFIXES = ("_key", "_id")
KEY_CANDIDATES = 4
HIGH_NULL_RATE = 0.5
FLAG_SEPARATION = 0.9
LEAK_CORRELATION = 0.9
PAIR_COLUMNS = 30
MISSING_GAP = 0.2
TEXT_ENUM_MAX = 20
NEAR_UNIQUE = 0.9
LIST_LIMIT = 15
PROFILE_COLUMN_BATCH = 100  # columns of one profile query
REPEATED_KEY_ROWS = 1.2  # above the error of the approximate distinct count
GROUP_EDGES = ((1, "1"), (2, "2"), (3, "3 to 5"), (6, "6 or more"))

# COMMAND ----------

# DBTITLE 1,EDA -- Repo-root discovery + profiling export path


def _repo_root():
    p = _os.path.abspath(_os.getcwd())
    for _ in range(12):
        if _os.path.isdir(_os.path.join(p, "src", "schemas")) and _os.path.isdir(
            _os.path.join(p, "databricks", "eda")
        ):
            return p
        if _os.path.dirname(p) == p:
            break
        p = _os.path.dirname(p)
    with contextlib.suppress(Exception):
        wp = (
            dbutils.notebook.entry_point.getDbutils()
            .notebook()
            .getContext()
            .notebookPath()
            .get()
        )
        i = wp.rfind("/databricks/eda/")
        if i > 0:
            for cand in (wp[:i], "/Workspace" + wp[:i]):
                if _os.path.isdir(_os.path.join(cand, "src", "schemas")):
                    return cand
    raise RuntimeError(
        "repo root not found -- run from <repo>/databricks/eda/<folder>/"
    )


def _profiling_dir():
    d = _os.path.join(_repo_root(), "src", "schemas", "profiling")
    _os.makedirs(d, exist_ok=True)
    return d


# COMMAND ----------

# DBTITLE 1,EDA -- Small formatting + column helpers


def qcol(name):
    # Column reference that survives names with dots / spaces / hyphens -- German
    # government CSV headers carry them (e.g. dwd_station_geography."Geogr.Breite",
    # dwd_parameter_unit."Zusatz-Info"). A bare F.col("a.b") is read as struct
    # access and fails to resolve.
    return F.col("`" + str(name).replace("`", "``") + "`")


def _de_number(s):
    # Normalise a possibly German-formatted number WITHOUT regex lookaround --
    # Photon's regex engine (RE2) has no lookahead/lookbehind, and a lookaround
    # pattern de-photonises the whole operator (a 40x slowdown on a large agg).
    # Rule: if the value contains a comma, '.' is a thousands separator and ','
    # is the decimal point; otherwise leave it (already dot-decimal / integer).
    has_comma = F.instr(s, ",") > 0
    de = F.regexp_replace(F.regexp_replace(s, r"\.", ""), ",", ".")
    return F.when(has_comma, de).otherwise(s)


def safe_num(colname):
    # ANSI-safe, NULL-safe string -> double. A bare `.cast("double")` THROWS
    # CAST_INVALID_INPUT under ANSI mode (the default on this runtime) whenever a
    # row holds a blank or non-numeric string -- Bronze is all-string, so that is
    # a real hazard. `when(rlike, ...)` short-circuits so the cast only runs on
    # values that are already valid numbers.
    s = _de_number(F.trim(qcol(colname).cast("string")))
    return F.when(s.rlike(r"^-?\d+(\.\d+)?$"), s.cast("double"))


def dup_key_composition(df, key_cols, hash_cols=None, conflict_cols=None):
    # For rows that share `key_cols`: dup_groups (keys with >1 row), and of those
    # how many are byte-identical repeats vs carry a differing value.
    #
    # Uses one row-hash column + approx_count_distinct (a mergeable HLL sketch,
    # single pass). Exact `countDistinct(hash(*cols))` INSIDE a groupBy triggers
    # an Expand + double aggregation -- two full-table shuffles on a
    # high-cardinality key, the slowest pattern in these notebooks. HLL is exact
    # for the tiny cardinalities that matter here (1 vs >1).
    hash_cols = hash_cols or df.columns
    conflict_cols = conflict_cols or hash_cols
    sel = [
        *[qcol(c) for c in key_cols],
        F.xxhash64(*[qcol(c) for c in hash_cols]).alias("__h"),
    ]
    if conflict_cols != hash_cols:
        sel.append(F.xxhash64(*[qcol(c) for c in conflict_cols]).alias("__c"))
    h = df.select(*sel)
    _cv = "__c" if conflict_cols != hash_cols else "__h"
    per_key = h.groupBy(*[qcol(c) for c in key_cols]).agg(
        F.count(F.lit(1)).alias("n"),
        F.approx_count_distinct("__h").alias("row_variants"),
        F.approx_count_distinct(_cv).alias("conflict_variants"),
    )
    r = (
        per_key.agg(
            F.count(F.lit(1)).alias("distinct_keys"),
            F.sum((F.col("n") > 1).cast("long")).alias("dup_groups"),
            F.sum(((F.col("n") > 1) & (F.col("row_variants") <= 1)).cast("long")).alias(
                "identical"
            ),
            F.sum(
                ((F.col("n") > 1) & (F.col("conflict_variants") > 1)).cast("long")
            ).alias("conflicting"),
        )
        .first()
        .asDict()
    )
    return {
        k: (r[k] or 0)
        for k in ("distinct_keys", "dup_groups", "identical", "conflicting")
    }


def fmt_pairs(pairs, n=25):
    # Render (label, value) pairs as markdown list lines, capped at n with a
    # "... (N more)" tail so the profiling .md never carries a 1000-row dump.
    items = list(pairs)
    out = [f"- {lbl}: {val}" for lbl, val in items[:n]]
    if len(items) > n:
        out.append(f"- ... ({len(items) - n} more)")
    return "\n".join(out)


def para(*parts):
    # Join sentence fragments into one string. Lets the notebooks keep prose as
    # short, comma-separated single-line literals -- no implicit string
    # concatenation inside a list/tuple (ISC004) and nothing to re-wrap by hand.
    return " ".join(str(p).strip() for p in parts if p is not None and str(p).strip())


def _clip(s, n=LABEL_CLIP):
    s = str(s)
    return s if len(s) <= n else s[: n - 1] + "…"


def _gini(values):
    xs = sorted(float(v) for v in values)
    n = len(xs)
    s = sum(xs)
    if n == 0 or s == 0:
        return 0.0
    cum = sum((i + 1) * x for i, x in enumerate(xs))
    return round((2 * cum) / (n * s) - (n + 1) / n, 4)


# COMMAND ----------

# DBTITLE 1,EDA -- Figure helpers -- never write a blank / overlong-label figure


def _apply_xlabels(ax, labels, rot):
    ax.set_xticks(range(len(labels)))
    ax.set_xticklabels(
        [_clip(x) for x in labels],
        rotation=rot,
        ha="right" if rot else "center",
        fontsize=7,
    )


def _save_and_show(fig, filename=None):
    # Render the figure inline and close it; a figure is never written to a file,
    # so no data reaches the repository (`filename` is accepted and ignored). Prefer Databricks' display() -- it
    # serialises the figure to PNG itself, so it renders regardless of the
    # matplotlib backend (plt.show() is a silent no-op if the session's backend is
    # non-interactive, e.g. left on "Agg" by an earlier run in the same session).
    try:
        display(fig)
    except NameError:
        plt.show()
    plt.close(fig)


def barplot(
    pairs,
    title,
    xlabel,
    ylabel="count",
    rot=0,
    figsize=(10, 4),
    logy=False,
    filename=None,
):
    # Returns True only if a figure with data was shown. `filename` only labels the
    # "no data" message: a figure is shown in the notebook and never stored.
    pairs = [p for p in pairs if p is not None]
    if not pairs:
        print(f"  barplot: no data -> {filename} (figure not written)")
        return False
    hidden = 0
    if len(pairs) > MAX_XTICKS:
        hidden = len(pairs) - MAX_XTICKS
        pairs = pairs[:MAX_XTICKS]
    fig, ax = plt.subplots(figsize=figsize)
    ax.bar(range(len(pairs)), [p[1] for p in pairs])
    if logy:
        ax.set_yscale("log")
    _apply_xlabels(ax, [p[0] for p in pairs], rot)
    ax.set_title(title + (f"  (+{hidden} more not shown)" if hidden else ""))
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    fig.tight_layout()
    _save_and_show(fig)
    return True


def _facet_grid(items, suptitle, filename, ncols=3, panel=(4.6, 3.2)):
    items = [(str(k), draw) for k, draw in items if draw is not None]
    if not items:
        print(f"  _facet_grid: no data -> {filename} (figure not written)")
        return False
    ncols = min(ncols, len(items))
    nrows = -(-len(items) // ncols)
    fig, axes = plt.subplots(
        nrows, ncols, figsize=(panel[0] * ncols, panel[1] * nrows), squeeze=False
    )
    flat = list(axes.flatten())
    for ax, (title, draw) in zip(flat, items):
        draw(ax)
        ax.set_title(title, fontsize=9)
        ax.tick_params(labelsize=7)
    for ax in flat[len(items) :]:
        ax.set_visible(False)
    fig.suptitle(suptitle)
    fig.tight_layout()
    _save_and_show(fig)
    return True


def facet_bars(groups, suptitle, filename, rot=45, ncols=3, logy=False):
    def _mk(pairs):
        pairs = [p for p in pairs if p is not None]
        if not pairs:
            return None
        hidden = max(0, len(pairs) - MAX_XTICKS)
        pairs = pairs[:MAX_XTICKS]

        def draw(ax):
            ax.bar(range(len(pairs)), [p[1] for p in pairs])
            _apply_xlabels(ax, [p[0] for p in pairs], rot)
            if logy:
                ax.set_yscale("log")
            if hidden:
                ax.set_xlabel(f"+{hidden} more not shown", fontsize=7)

        return draw

    src = groups.items() if hasattr(groups, "items") else groups
    return _facet_grid([(k, _mk(list(v))) for k, v in src], suptitle, filename, ncols)


# COMMAND ----------

# DBTITLE 1,EDA -- Profiling-export writer (src/schemas/profiling/<source>.md)


def write_profiling(source, notebook_key, section_title, blocks, figures=None):
    # One <source>.md per source; each notebook owns one marker-delimited
    # `## ` section, re-run replaces its own, others preserved, order by key.
    # `figures` is accepted and ignored: figures are shown in the notebook only.
    d = _profiling_dir()
    md = _os.path.join(d, source + ".md")
    lines = [f"<!-- BEGIN {source}:{notebook_key} -->", f"## {section_title}", ""]
    for heading, body in blocks:
        if body is None or str(body).strip() == "":
            continue
        lines += [f"### {heading}", "", str(body).rstrip(), ""]
    lines.append(f"<!-- END {source}:{notebook_key} -->")
    block = "\n".join(lines)
    existing = ""
    if _os.path.exists(md):
        with open(md, encoding="utf-8") as fh:
            existing = fh.read()
    pat = _re.compile(
        r"<!-- BEGIN "
        + _re.escape(source)
        + r":([\w.\-]+) -->.*?<!-- END "
        + _re.escape(source)
        + r":\1 -->",
        _re.DOTALL,
    )
    kept = {mm.group(1): mm.group(0) for mm in pat.finditer(existing)}
    kept[notebook_key] = block
    intro = (
        "_Auto-generated by the EDA notebooks (`databricks/eda/`). One "
        "`## ` section per notebook; re-running a notebook replaces its own section, "
        "other sections are preserved._"
    )
    header = f"# {source.upper()} EDA PROFILE\n\n{intro}\n\n"
    body = "\n\n".join(kept[k] for k in sorted(kept))
    out = header + body + "\n"
    tmp = md + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(out)
    _os.replace(tmp, md)
    print(f"profiling export -> {md}  ('{notebook_key}', {len(kept)} section(s))")


def ml_readiness_block(entries):
    # entries: list of (category, text). Renders one bullet per category in
    # LEAKAGE_CATEGORIES order so every notebook's coverage of the checklist is
    # auditable; a category with no entry is shown as an explicit gap.
    by_cat = {}
    for cat, text in entries:
        by_cat.setdefault(cat, []).append(text)
    out = []
    for cat in LEAKAGE_CATEGORIES:
        for t in by_cat.get(cat, []):
            out.append(f"- **{cat}:** {t}")
        if cat not in by_cat:
            out.append(f"- **{cat}:** not evaluated in this notebook.")
    for cat, texts in by_cat.items():
        if cat not in LEAKAGE_CATEGORIES:
            for t in texts:
                out.append(f"- **{cat}:** {t}")
    return "\n".join(out)


# COMMAND ----------

# DBTITLE 1,EDA -- Key / uniqueness -- exact, not HLL estimate


def exact_uniqueness(df, cols):
    # Exact distinct count, null count and distinct/row ratio for a handful of
    # key-candidate columns in ONE pass. approx_count_distinct is an HLL
    # estimate that routinely lands a few percent either side of the true value
    # (and above the row count), so it cannot decide primary-key uniqueness.
    cols = [c for c in cols if c in df.columns]
    if not cols:
        return {}
    aggs = [F.count(F.lit(1)).alias("__n")]
    for c in cols:
        aggs += [
            F.countDistinct(qcol(c)).alias(c + "__d"),
            F.sum(qcol(c).isNull().cast("long")).alias(c + "__nulls"),
        ]
    r = df.agg(*aggs).first().asDict()
    n = r["__n"] or 0
    return {
        c: {
            "rows": n,
            "distinct": r[c + "__d"],
            "nulls": r[c + "__nulls"],
            "ratio": round(r[c + "__d"] / n, 6) if n else 0.0,
            "unique": bool(n) and r[c + "__d"] == n and r[c + "__nulls"] == 0,
        }
        for c in cols
    }


def pick_entity_key(uniq, candidates, prefer=()):
    # Given exact_uniqueness() output, choose the own-entity key: highest
    # distinct/row ratio, then `prefer` name order, then shortest name.
    cand = [c for c in candidates if c in uniq]
    if not cand:
        return None, None
    order = {name.lower(): i for i, name in enumerate(prefer)}
    ranked = sorted(
        cand,
        key=lambda c: (-uniq[c]["ratio"], order.get(c.lower(), len(prefer)), len(c)),
    )
    return ranked[0], uniq[ranked[0]]


# COMMAND ----------

# DBTITLE 1,EDA -- Referential integrity + interpretation

# COMMAND ----------

# DBTITLE 1,EDA -- Timestamp / timezone / granularity semantics


def parse_ts_multi(colname, formats=GERMAN_TS_FORMATS):
    s = qcol(colname).cast("string")
    expr = F.try_to_timestamp(s)
    for fmt in formats:
        expr = F.coalesce(expr, F.try_to_timestamp(s, F.lit(fmt)))
    return expr


def timestamp_semantics(
    df, colname, formats=GERMAN_TS_FORMATS, valid_from="1990-01-01", tz="unspecified"
):
    # Multi-format parse + evidence: parse yield, per-format contribution,
    # observed range, implausible (pre-`valid_from` / future) rows, sub-day
    # granularity, and a timezone/DST note. One aggregation pass for the
    # summary + one for the per-format counts + a tiny sample of unparsed text.
    s = qcol(colname).cast("string")
    present = s.isNotNull() & (F.trim(s) != "")
    parsed = parse_ts_multi(colname, formats)
    lo = F.lit(valid_from).cast("timestamp")
    future = F.col("__p") > F.expr("current_timestamp() + INTERVAL 2 DAYS")
    summ = (
        df.select(
            present.cast("long").alias("__present"),
            parsed.alias("__p"),
        )
        .agg(
            F.sum("__present").alias("present"),
            F.sum(F.col("__p").isNotNull().cast("long")).alias("parsed"),
            F.min("__p").alias("min_ts"),
            F.max("__p").alias("max_ts"),
            F.sum((F.col("__p") < lo).cast("long")).alias("before_valid"),
            F.sum(future.cast("long")).alias("future"),
            F.sum(
                (
                    (F.hour("__p") != 0)
                    | (F.minute("__p") != 0)
                    | (F.second("__p") != 0)
                ).cast("long")
            ).alias("has_time"),
            F.countDistinct(F.date_format("__p", "HH:mm:ss")).alias("distinct_tod"),
        )
        .first()
        .asDict()
    )
    fmt_aggs = [
        F.sum(F.try_to_timestamp(s, F.lit(fmt)).isNotNull().cast("long")).alias(f"f{i}")
        for i, fmt in enumerate(formats)
    ]
    fr = df.agg(*fmt_aggs).first().asDict()
    per_format = {formats[i]: fr[f"f{i}"] for i in range(len(formats)) if fr[f"f{i}"]}
    unparsed_sample = [
        r[0] for r in df.where(present & parsed.isNull()).select(s).limit(8).collect()
    ]
    p = summ["present"] or 0
    parsed_n = summ["parsed"] or 0
    yield_ = parsed_n / p if p else 0.0
    lines = []
    lines.append(
        f"`{colname}`: parsed {parsed_n}/{p} non-empty values ({yield_:.1%}); "
        f"formats matched: { {k: v for k, v in per_format.items()} }."
    )
    if unparsed_sample:
        lines.append(f"unparsed samples: {unparsed_sample}")
    lines.append(
        f"observed range {summ['min_ts']} .. {summ['max_ts']}; "
        f"rows before {valid_from}: {summ['before_valid']}; future-dated (> now+2d): "
        f"{summ['future']}."
    )
    gran = (
        f"sub-daily ({summ['distinct_tod']} distinct times of day)"
        if summ["has_time"]
        else "date-only (no time-of-day component)"
    )
    lines.append(f"granularity: {gran}; source timezone: {tz}.")
    if summ["has_time"] and tz not in ("UTC", "unspecified"):
        lines.append(
            f"timezone `{tz}` is a wall-clock zone with DST -- the spring/autumn transition "
            "hours are ambiguous/missing; convert to UTC on a documented rule before any "
            "hourly join or resampling."
        )
    return {
        "yield": round(yield_, 4),
        "parsed": parsed_n,
        "present": p,
        "per_format": per_format,
        "min_ts": str(summ["min_ts"]),
        "max_ts": str(summ["max_ts"]),
        "before_valid": summ["before_valid"],
        "future": summ["future"],
        "has_time": bool(summ["has_time"]),
        "distinct_tod": summ["distinct_tod"],
        "unparsed_sample": unparsed_sample,
        "lines": lines,
    }


# COMMAND ----------

# DBTITLE 1,EDA -- Numeric parseability -- stricter than "looks numeric"

# COMMAND ----------

# DBTITLE 1,EDA -- Value plausibility + sign / mirror-column checks

# COMMAND ----------

# DBTITLE 1,EDA -- Fixed-step continuity from an independent calendar


_STEP_SECONDS = {
    "1min": 60,
    "5min": 300,
    "15min": 900,
    "quarterhour": 900,
    "30min": 1800,
    "1h": 3600,
    "hour": 3600,
    "day": 86400,
}


def _step_seconds(step):
    return _STEP_SECONDS.get(step, step if isinstance(step, int) else None)


def continuity_grid(df, ts_col, step, entity_col=None, grid_start=None, grid_end=None):
    # Coverage of a fixed-step series measured against an INDEPENDENT expected
    # grid: expected = floor((max_ts - min_ts) / step) + 1, NOT the observed
    # distinct-timestamp count (which makes coverage tautologically 100%).
    # `step` is a label / seconds int, OR a {entity_value: label|seconds} dict
    # when one call covers several fixed steps (e.g. a table holding 1min +
    # 15min + 1h partitions). grid_start/grid_end (ISO strings) measure against
    # a known collection window instead of the series' own first/last row.
    if isinstance(step, dict):
        if entity_col is None:
            raise ValueError("a per-entity step dict needs entity_col")
        step_map = {str(k): _step_seconds(v) for k, v in step.items()}
        step_s_col = F.lit(None).cast("long")
        for k, v in step_map.items():
            step_s_col = F.when(F.col("k") == F.lit(k), F.lit(v)).otherwise(step_s_col)
    else:
        s = _step_seconds(step)
        if s is None:
            raise ValueError(f"unknown step: {step!r}")
        step_map = None
        step_s_col = F.lit(s)
    t = (
        parse_ts_multi(ts_col)
        if dict(df.dtypes).get(ts_col) == "string"
        else qcol(ts_col)
    )
    epoch = F.unix_timestamp(t.cast("timestamp"))
    base = df.select(
        epoch.alias("e"), *([qcol(entity_col).alias("k")] if entity_col else [])
    )
    base = base.where(F.col("e").isNotNull())
    gkeys = ["k"] if entity_col else []
    start_e = (
        F.lit(int(_dt.datetime.fromisoformat(grid_start).timestamp()))
        if grid_start
        else None
    )
    end_e = (
        F.lit(int(_dt.datetime.fromisoformat(grid_end).timestamp()))
        if grid_end
        else None
    )
    # Gap profile from consecutive DISTINCT timestamps (one window pass): the
    # largest gap in steps, and the share of intervals that are exactly one step.
    from pyspark.sql import Window as _W

    win = _W.partitionBy(*gkeys).orderBy("e") if gkeys else _W.orderBy("e")
    # Every figure comes from the distinct timestamps, so the series is read once.
    dist = base.select(*gkeys, "e").distinct().withColumn("ss", step_s_col)
    dist = dist.withColumn("d", F.col("e") - F.lag("e").over(win))
    if gkeys:  # rows without an entity are no series: no expected grid, no gaps
        named = F.col("k").isNotNull()
        dist = dist.withColumn("ss", F.when(named, F.col("ss")))
        dist = dist.withColumn("d", F.when(named, F.col("d")))
    g = dist.groupBy(*gkeys).agg(
        F.min("e").alias("mn"),
        F.max("e").alias("mx"),
        F.count(F.lit(1)).alias("obs"),
        F.first("ss").alias("ss"),
        F.max(F.when(F.col("d") > F.col("ss"), (F.col("d") / F.col("ss")) - 1)).alias(
            "gap_steps"
        ),
        F.sum((F.col("d") == F.col("ss")).cast("long")).alias("on_step"),
        F.sum(F.col("d").isNotNull().cast("long")).alias("intervals"),
    )
    lo = start_e if start_e is not None else F.col("mn")
    hi = end_e if end_e is not None else F.col("mx")
    g = g.withColumn("expected", F.floor((hi - lo) / F.col("ss")) + F.lit(1))
    g = g.withColumn(
        "coverage_pct",
        F.round(F.least(F.col("obs") / F.col("expected"), F.lit(1.0)) * 100, 2),
    )
    g = g.withColumn("missing", F.greatest(F.col("expected") - F.col("obs"), F.lit(0)))
    rows = g.collect()
    per_entity = {
        (r["k"] if entity_col else "__all"): {
            "observed": r["obs"],
            "expected": int(r["expected"]) if r["expected"] is not None else None,
            "coverage_pct": r["coverage_pct"],
            "missing": int(r["missing"]) if r["missing"] is not None else None,
            "longest_gap_steps": (
                round(r["gap_steps"], 1) if r["gap_steps"] is not None else 0.0
            ),
            "on_step_pct": (
                round(r["on_step"] / r["intervals"] * 100, 2)
                if r["intervals"]
                else None
            ),
        }
        for r in rows
    }
    covs = [
        v["coverage_pct"] for v in per_entity.values() if v["coverage_pct"] is not None
    ]
    return {
        "step_seconds": step_map if step_map is not None else _step_seconds(step),
        "grid_start": grid_start,
        "grid_end": grid_end,
        "per_entity": per_entity,
        "coverage_min": min(covs) if covs else None,
        "coverage_max": max(covs) if covs else None,
    }


# COMMAND ----------

# DBTITLE 1,EDA -- Spatial validity + categorical domain + coverage bias


def spatial_validity(df, lat_col, lon_col, bbox=DE_BBOX, name="coords"):
    lat, lon = safe_num(lat_col), safe_num(lon_col)
    lo_la, hi_la, lo_lo, hi_lo = bbox
    present = lat.isNotNull() & lon.isNotNull()
    r = (
        df.agg(
            F.sum(present.cast("long")).alias("present"),
            F.sum((~present).cast("long")).alias("missing"),
            F.sum((present & (lat == 0) & (lon == 0)).cast("long")).alias(
                "null_island"
            ),
            F.sum(
                (
                    present
                    & ~((lat.between(lo_la, hi_la)) & (lon.between(lo_lo, hi_lo)))
                ).cast("long")
            ).alias("outside_bbox"),
            F.sum(
                (
                    present & (lon.between(lo_la, hi_la)) & (lat.between(lo_lo, hi_lo))
                ).cast("long")
            ).alias("looks_swapped"),
        )
        .first()
        .asDict()
    )
    r["name"] = name
    r["bbox"] = bbox
    return r


def coverage_bias(counts):
    # counts: {entity: n}. Concentration + zero-coverage summary for a coverage
    # / survivorship-bias read.
    vals = sorted((float(v) for v in counts.values()), reverse=True)
    if not vals:
        return {"entities": 0}
    tot = sum(vals) or 1.0
    k = max(1, len(vals) // 10)
    nz = [v for v in vals if v > 0]
    return {
        "entities": len(vals),
        "zero_coverage": sum(1 for v in vals if v == 0),
        "top10pct_share": round(sum(vals[:k]) / tot, 4),
        "max_min_ratio": round(vals[0] / nz[-1], 2) if nz else None,
        "gini": _gini(vals),
    }


# COMMAND ----------

# DBTITLE 1,EDA -- Cross-source temporal overlap


def regime_population_shift(df, date_col, cols, cut_iso, formats=GERMAN_TS_FORMATS):
    # Split rows on a documented date cut (e.g. the 2019 MaStR migration bulk
    # load) and measure, per column, the null-rate and distinct-value count on
    # each side -- so a "the 2019 records are structurally different" claim is
    # backed by numbers, not narrative. `flipped` lists columns whose null-rate
    # moves by >= 50 points across the cut.
    d = parse_ts_multi(date_col, formats)
    cut = F.lit(cut_iso).cast("timestamp")
    side = F.when(d.isNull(), "undated").when(d < cut, "pre").otherwise("post")
    cols = [c for c in cols if c in df.columns and c != date_col]
    aggs = [F.count(F.lit(1)).alias("n")]
    for c in cols:
        miss = qcol(c).isNull() | (F.trim(qcol(c).cast("string")) == "")
        aggs += [
            F.sum(miss.cast("long")).alias(c + "__m"),
            # approx (HLL) -- exact countDistinct per column here means an Expand
            # union of the whole table once per column (crippling on 10^8 rows);
            # the distinct count is only used to characterise the two cohorts.
            F.approx_count_distinct(qcol(c)).alias(c + "__d"),
        ]
    rows = {
        r["__s"]: r.asDict()
        for r in df.withColumn("__s", side).groupBy("__s").agg(*aggs).collect()
    }
    pre, post = rows.get("pre"), rows.get("post")

    def _rate(row, c):
        return round(row[c + "__m"] / row["n"], 4) if row and row["n"] else None

    per_column = {
        c: {
            "pre_null_rate": _rate(pre, c),
            "post_null_rate": _rate(post, c),
            "pre_distinct": pre[c + "__d"] if pre else None,
            "post_distinct": post[c + "__d"] if post else None,
        }
        for c in cols
    }
    flipped = [
        c
        for c, v in per_column.items()
        if v["pre_null_rate"] is not None
        and v["post_null_rate"] is not None
        and abs(v["pre_null_rate"] - v["post_null_rate"]) >= 0.5
    ]
    return {
        "cut": cut_iso,
        "pre_rows": (pre or {}).get("n", 0),
        "post_rows": (post or {}).get("n", 0),
        "undated_rows": (rows.get("undated") or {}).get("n", 0),
        "per_column": per_column,
        "flipped": flipped,
    }


def group_attribute_spread(df, group_col, value_col, transform=None):
    # For each distinct `group_col`, how many distinct `value_col` (optionally
    # transformed) does it carry -- an internal geographic / attribute
    # consistency probe that needs no external reference. `inconsistent_groups`
    # is the count with more than one, i.e. a contradiction within the entity.
    g = qcol(group_col).cast("string")
    v = qcol(value_col).cast("string")
    if transform == "prefix2":
        v = F.substring(F.regexp_replace(v, r"\s", ""), 1, 2)
    valid = g.isNotNull() & (F.trim(g) != "") & v.isNotNull() & (F.trim(v) != "")
    per = df.where(valid).groupBy(g.alias("g")).agg(F.countDistinct(v).alias("nd"))
    r = (
        per.agg(
            F.count(F.lit(1)).alias("groups"),
            F.sum((F.col("nd") > 1).cast("long")).alias("bad"),
            F.max("nd").alias("mx"),
        )
        .first()
        .asDict()
    )
    return {
        "group_col": group_col,
        "value_col": value_col,
        "transform": transform,
        "groups": int(r["groups"] or 0),
        "inconsistent_groups": int(r["bad"] or 0),
        "max_distinct_values_in_a_group": int(r["mx"] or 0),
    }


def numeric_order_check(df, smaller_col, larger_col):
    # Count rows where a value that must not exceed another one does. Both cast to
    # double; only rows where BOTH parse are comparable.
    a = safe_num(smaller_col)
    b = safe_num(larger_col)
    both = a.isNotNull() & b.isNotNull()
    r = (
        df.agg(
            F.sum(both.cast("long")).alias("comparable"),
            F.sum((both & (a > b)).cast("long")).alias("bad"),
        )
        .first()
        .asDict()
    )
    comp = r["comparable"] or 0
    bad = r["bad"] or 0
    return {
        "label": f"{smaller_col} <= {larger_col}",
        "smaller": smaller_col,
        "larger": larger_col,
        "comparable_rows": comp,
        "violations": bad,
        "violation_pct": round(bad / comp * 100, 4) if comp else None,
    }


def population_by_group(df, group_col, cols):
    # Per distinct `group_col`: row count and, per column, null-rate + distinct
    # count. The categorical-cut analogue of regime_population_shift -- use it
    # when the regime boundary is a label (archive vintage, month, record type),
    # not a date.
    cols = [c for c in cols if c in df.columns and c != group_col]
    aggs = [F.count(F.lit(1)).alias("__n")]
    for c in cols:
        miss = qcol(c).isNull() | (F.trim(qcol(c).cast("string")) == "")
        aggs += [
            F.sum(miss.cast("long")).alias(c + "__m"),
            # approx (HLL): exact per-column countDistinct here is an Expand
            # union of the full table once per column.
            F.approx_count_distinct(qcol(c)).alias(c + "__d"),
        ]
    rows = (
        df.withColumn("__g", qcol(group_col).cast("string"))
        .groupBy("__g")
        .agg(*aggs)
        .collect()
    )
    out = {}
    for r in rows:
        d = r.asDict()
        n = d["__n"] or 0
        out[d["__g"]] = {
            "rows": n,
            "columns": {
                c: {
                    "null_rate": round(d[c + "__m"] / n, 4) if n else None,
                    "distinct": d[c + "__d"],
                }
                for c in cols
            },
        }
    return out


def parse_ts_py(x):
    # Best-effort Python parse of an ISO-ish timestamp string (a Spark
    # F.min/F.max on a Bronze string column returns a STRING, not a datetime).
    # Tolerates a space or 'T' separator, a trailing 'Z', and date-only input.
    if x is None:
        return None
    if isinstance(x, _dt.datetime):
        return x if x.tzinfo else x.replace(tzinfo=_dt.UTC)
    if isinstance(x, _dt.date):
        return _dt.datetime(x.year, x.month, x.day, tzinfo=_dt.UTC)
    s = str(x).strip().replace("T", " ").replace("Z", "").split(".")[0]
    for fmt in (
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%d",
        "%Y%m%d%H",
        "%Y%m%d",
    ):
        try:
            return _dt.datetime.strptime(s, fmt).replace(tzinfo=_dt.UTC)
        except ValueError:
            continue
    return None


def cross_source_overlap(spans):
    # spans: {source: (min_iso, max_iso)}. Returns the common window shared by
    # ALL sources (empty if any pair is disjoint) plus each pairwise overlap in
    # days -- the ceiling on any study that joins these sources on time.
    def _d(x):
        p = parse_ts_py(x)
        return p.date() if p else None

    parsed = {
        k: (_d(a), _d(b))
        for k, (a, b) in spans.items()
        if _d(a) is not None and _d(b) is not None
    }
    if not parsed:
        return {"common_window": None, "pairwise_days": {}}
    common_lo = max(v[0] for v in parsed.values())
    common_hi = min(v[1] for v in parsed.values())
    pair = {}
    keys = list(parsed)
    for i, a in enumerate(keys):
        for b in keys[i + 1 :]:
            lo = max(parsed[a][0], parsed[b][0])
            hi = min(parsed[a][1], parsed[b][1])
            pair[f"{a} x {b}"] = max(0, (hi - lo).days)
    return {
        "common_window": (
            (str(common_lo), str(common_hi)) if common_lo <= common_hi else None
        ),
        "pairwise_days": pair,
    }


# COMMAND ----------

# DBTITLE 1,EDA -- Observations by area
AREAS = (
    "Domain understanding",
    "Structure and engineering",
    "Temporal",
    "Spatial",
    "Data quality",
    "Statistical patterns",
    "Relationships",
    "Analytics use",
    "ML use",
    "AI / knowledge use",
)


def area_block(evidence):
    # One line per area. Each entry lists only what the data showed; an area
    # with nothing to report says so instead of being left out or assumed.
    lines = []
    for a in AREAS:
        items = [str(e) for e in evidence.get(a, []) if e]
        lines.append(
            f"- **{a}:** "
            + (
                "; ".join(items)
                if items
                else "no supporting evidence in the data read here."
            )
        )
    return "\n".join(lines)


# COMMAND ----------

# DBTITLE 1,EDA -- Samples Volume -- file listing, delimiter sniffing and reads


def list_tree(root, max_depth=3, cap=400):
    # Recursive dbutils.fs.ls, depth- and count-capped so an unexpectedly large
    # Volume directory cannot flood the notebook.
    out = []
    stack = [(root.rstrip("/"), 0)]
    while stack and len(out) < cap:
        path, depth = stack.pop()
        for fi in dbutils.fs.ls(path):
            if fi.name.endswith("/"):
                if depth + 1 <= max_depth:
                    stack.append((fi.path.rstrip("/"), depth + 1))
                continue
            out.append({"path": fi.path, "name": fi.name, "size": fi.size})
            if len(out) >= cap:
                break
    return sorted(out, key=lambda x: x["path"])


def file_kind(name):
    n = name.lower()
    n = n.removesuffix(".gz")
    if any(h in n for h in SUPPORT_HINTS) or n.endswith((".md", ".rst")):
        return "support"
    ext = n.rsplit(".", 1)[-1] if "." in n else ""
    if ext in ("csv", "tsv", "txt", "dat", "data", "tab"):
        return "delimited"
    if ext in ("json", "jsonl", "ndjson"):
        return "json"
    if ext == "parquet":
        return "parquet"
    return "other"


def classify_files(entries):
    kinds = {}
    for e in entries:
        kinds.setdefault(file_kind(e["name"]), []).append(e)
    return kinds


def head_lines(path, n=3):
    return [r[0] for r in spark.read.text(path).limit(n).collect()]


def sniff_sep(line):
    counts = {s: line.count(s) for s in SEP_CHOICES}
    best = max(counts, key=counts.get)
    return best if counts[best] > 0 else ","


def group_delimited(entries):
    # One group per distinct header line, so files with different columns are
    # never read through a single header.
    groups = {}
    for e in entries:
        lines = head_lines(e["path"], 1)
        first = lines[0] if lines else ""
        groups.setdefault(first, []).append(e["path"])
    return groups


def read_delimited(paths, sep):
    df = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("sep", sep)
        .csv(paths)
    )
    return with_file_name(df)


def read_json_any(paths):
    df = spark.read.json(paths)
    if df.columns == ["_corrupt_record"]:
        df = spark.read.option("multiLine", True).json(paths)
    return with_file_name(df)


def read_parquet_any(paths):
    df = spark.read.parquet(*paths)
    return with_file_name(df)


def looks_delimited(path):
    lines = head_lines(path, 1)
    return bool(lines) and any(sep in lines[0] for sep in SEP_CHOICES)


def load_volume_frames(root, max_depth=3, cap=400):
    # Lists a Volume directory and returns (entries, kinds, frames). One frame
    # per distinct delimited header (or per JSON / Parquet file set), each with
    # a `__file` column so multi-file datasets stay separable. When no file has
    # a recognised extension, extensionless / unknown files whose first line
    # holds a separator are read as delimited text.
    entries = list_tree(root, max_depth, cap)
    kinds = classify_files(entries)
    delim = kinds.get("delimited", [])
    js = [e["path"] for e in kinds.get("json", [])]
    pq = [e["path"] for e in kinds.get("parquet", [])]
    if not (delim or js or pq):
        delim = [e for e in kinds.get("other", []) if looks_delimited(e["path"])]
        if delim:
            kinds["delimited"] = delim
    frames = {}
    for i, (first, paths) in enumerate(group_delimited(delim).items(), start=1):
        sep = sniff_sep(first)
        frames[f"delimited_{i}"] = {
            "df": read_delimited(paths, sep),
            "paths": paths,
            "sep": DELIMITERS.get(sep, sep),
        }
    if js:
        frames["json"] = {"df": read_json_any(js), "paths": js, "sep": None}
    if pq:
        frames["parquet"] = {"df": read_parquet_any(pq), "paths": pq, "sep": None}
    return entries, kinds, frames


def require_frames(frames, root, kinds):
    # Fail fast with the file-kind counts instead of letting every later loop
    # run over nothing.
    if not frames:
        counts = {k: len(v) for k, v in kinds.items()}
        raise RuntimeError(
            f"No readable data file under {root}; file kinds found: {counts}"
        )


def read_support_text(kinds, n=80):
    # First lines of each support file (README / licence) -- provenance evidence.
    out = {}
    for e in kinds.get("support", []):
        out[e["name"]] = head_lines(e["path"], n)
    return out


# COMMAND ----------

# DBTITLE 1,EDA -- Single-pass profile, numeric scan, epoch timestamps, markdown helpers


def as_str(name):
    return qcol(name).cast("string")


def is_missing(name):
    return qcol(name).isNull() | (F.trim(as_str(name)) == "")


def to_double(name):
    return F.expr(
        "try_cast(trim(cast(`"
        + str(name).replace("`", "``")
        + "` as string)) as double)"
    )


def profile_frame(df, extra=None):
    # Rows, per-column missingness and approx distinct in ONE aggregation. extra
    # maps a name to a further aggregate expression of the same pass.
    cols = df.columns
    exprs = [F.count(F.lit(1)).alias("__rows")]
    for i, c in enumerate(cols):
        exprs += [
            F.sum(is_missing(c).cast("long")).alias(f"m{i}"),
            F.approx_count_distinct(as_str(c)).alias(f"d{i}"),
        ]
    exprs += [e.alias(f"x_{n}") for n, e in (extra or {}).items()]
    r = df.agg(*exprs).first().asDict()
    out = {
        "cols": cols,
        "total": r["__rows"],
        "miss": {c: r[f"m{i}"] or 0 for i, c in enumerate(cols)},
        "acd": {c: r[f"d{i}"] for i, c in enumerate(cols)},
    }
    if extra:
        out["extra"] = {n: r[f"x_{n}"] for n in extra}
    return out


def numeric_scan(df, cols):
    # Per-column numeric parse yield and moments in ONE aggregation.
    if not cols:
        return {}
    exprs = [e.alias(name) for name, e in numeric_exprs(cols).items()]
    return numeric_result(cols, df.agg(*exprs).first().asDict())


def numeric_exprs(cols):
    # {name: aggregate} of numeric_result, to run in the pass of another check.
    out = {}
    for i, c in enumerate(cols):
        v = to_double(c)
        out[f"n{i}"] = F.sum((~is_missing(c)).cast("long"))
        out[f"p{i}"] = F.sum(v.isNotNull().cast("long"))
        out[f"lo{i}"] = F.min(v)
        out[f"hi{i}"] = F.max(v)
        out[f"mu{i}"] = F.avg(v)
        out[f"sd{i}"] = F.stddev(v)
        out[f"z{i}"] = F.sum((v == 0).cast("long"))
        out[f"ng{i}"] = F.sum((v < 0).cast("long"))
    return out


def numeric_result(cols, r):
    # A column is numeric only if ~all non-empty values parse (>= 95%).
    out = {}
    for i, c in enumerate(cols):
        nn = r[f"n{i}"] or 0
        yld = (r[f"p{i}"] or 0) / nn if nn else 0.0
        out[c] = {
            "non_null": nn,
            "yield": round(yld, 4),
            "is_numeric": nn > 0 and yld >= 0.95,
            "min": r[f"lo{i}"],
            "max": r[f"hi{i}"],
            "mean": r[f"mu{i}"],
            "sd": r[f"sd{i}"],
            "zero": r[f"z{i}"],
            "negative": r[f"ng{i}"],
        }
    return out


def constant_exprs(cols):
    # {name: aggregate}: true when a column has at most one value. The smallest and
    # the largest value are equal then; no exact distinct count is needed.
    return {
        f"same{i}": F.min(qcol(c)).eqNullSafe(F.max(qcol(c)))
        for i, c in enumerate(cols)
    }


def constant_column_names(df, prof):
    # Exact check of the columns that approx_count_distinct shows with one value.
    cands = [c for c in prof["cols"] if prof["acd"][c] <= 1]
    if not cands:
        return []
    r = df.agg(*[e.alias(name) for name, e in constant_exprs(cands).items()])
    r = r.first().asDict()
    return sorted(c for i, c in enumerate(cands) if r[f"same{i}"])


def quantiles(df, name, probs=(0.01, 0.25, 0.5, 0.75, 0.99)):
    v = to_double(name)
    q = df.select(v.alias("__v")).where(F.col("__v").isNotNull())
    return dict(zip(probs, q.approxQuantile("__v", list(probs), 0.001), strict=False))


def md_table(header, rows):
    out = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    for row in rows:
        out.append("| " + " | ".join(str(x) for x in row) + " |")
    return "\n".join(out)


def fmt_num(x, nd=4):
    if x is None:
        return "-"
    if isinstance(x, float):
        return f"{x:.{nd}g}"
    return str(x)


# COMMAND ----------

# DBTITLE 1,EDA -- Article text and link graph -- length, markup, titles, key overlap, degrees


def resolve_roles(columns, hints):
    # First column whose lower-case name equals one of the hints, per role.
    return {
        role: next((c for h in names for c in columns if c.lower() == h), None)
        for role, names in hints.items()
    }


def longest_text_col(df, cols, n=500):
    # Fallback when no name hint matches: the string column with the longest
    # average value in the first n rows.
    str_cols = [c for c in cols if dict(df.dtypes).get(c) == "string"]
    if not str_cols:
        return None
    r = (
        df.limit(n)
        .agg(*[F.avg(F.length(qcol(c))).alias(f"a{i}") for i, c in enumerate(str_cols)])
        .first()
        .asDict()
    )
    best = max(range(len(str_cols)), key=lambda i: r[f"a{i}"] or 0)
    return str_cols[best]


def title_norm(col):
    return F.lower(F.trim(F.regexp_replace(as_str(col), "_", " ")))


def word_count(text_col):
    # Whitespace-separated words; an empty or blank string has zero words.
    t = F.trim(text_col)
    return F.when(F.length(t) == 0, F.lit(0)).otherwise(F.size(F.split(t, r"\s+")))


def text_stats(df, col):
    txt = as_str(col)
    base = df.select(F.length(txt).alias("__chars"), word_count(txt).alias("__words"))
    probs = ",".join(str(p) for p in QUANTILE_PROBS)
    r = (
        base.agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum((F.col("__words") == 0).cast("long")).alias("empty"),
            F.sum((F.col("__chars") < 200).cast("long")).alias("under_200_chars"),
            F.sum((F.col("__words") > WORDS_PER_CHUNK_PROXY).cast("long")).alias(
                "over_proxy_words"
            ),
            F.sum("__words").alias("total_words"),
            F.max("__chars").alias("max_chars"),
            F.expr(f"percentile_approx(__chars, array({probs}))").alias("chars_q"),
            F.expr(f"percentile_approx(__words, array({probs}))").alias("words_q"),
        )
        .first()
        .asDict()
    )
    r["chars_q"] = dict(zip(QUANTILE_PROBS, r["chars_q"], strict=True))
    r["words_q"] = dict(zip(QUANTILE_PROBS, r["words_q"], strict=True))
    return r


def section_stats(df, col, fraction=1.0, seed=7):
    # Sections are the pieces between inline heading markers. Computed on a row
    # sample when fraction < 1.
    src = df.select(as_str(col).alias("__t"))
    if fraction < 1.0:
        src = src.sample(fraction=fraction, seed=seed)
    parts = src.select(F.split(F.col("__t"), HEADING_PATTERN).alias("__p"))
    per_article = (
        parts.agg(
            F.count(F.lit(1)).alias("articles"),
            F.sum((F.size("__p") > 1).cast("long")).alias("with_marker"),
            F.expr("percentile_approx(size(__p), array(0.5, 0.95))").alias("per_q"),
            F.max(F.size("__p")).alias("per_max"),
        )
        .first()
        .asDict()
    )
    flat = (
        parts.select(F.explode("__p").alias("__x"))
        .where(F.trim(F.col("__x")) != "")
        .select(word_count(F.col("__x")).alias("__w"))
    )
    probs = ",".join(str(p) for p in QUANTILE_PROBS)
    r = (
        flat.agg(
            F.count(F.lit(1)).alias("sections"),
            F.sum((F.col("__w") > WORDS_PER_CHUNK_PROXY).cast("long")).alias(
                "over_proxy"
            ),
            F.max("__w").alias("max_words"),
            F.expr(f"percentile_approx(__w, array({probs}))").alias("words_q"),
        )
        .first()
        .asDict()
    )
    r["words_q"] = dict(zip(QUANTILE_PROBS, r["words_q"], strict=True))
    r["sample_fraction"] = fraction
    r["sampled_articles"] = per_article["articles"]
    r["with_marker"] = per_article["with_marker"]
    r["per_article_p50_p95"] = per_article["per_q"]
    r["per_article_max"] = per_article["per_max"]
    return r


def clean_text(text_col):
    # Approximate wikitext stripping by regular expressions.
    out = text_col
    for pattern, repl in CLEAN_STEPS:
        out = F.regexp_replace(out, pattern, repl)
    return out


def cleaned_length_stats(df, col, fraction=1.0, seed=7):
    src = df.select(as_str(col).alias("__t"))
    if fraction < 1.0:
        src = src.sample(fraction=fraction, seed=seed)
    w = src.select(
        word_count(F.col("__t")).alias("__raw"),
        word_count(clean_text(F.col("__t"))).alias("__clean"),
    )
    probs = ",".join(str(p) for p in QUANTILE_PROBS)
    r = (
        w.agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum("__raw").alias("raw_words"),
            F.sum("__clean").alias("clean_words"),
            F.sum((F.col("__clean") < 50).cast("long")).alias("under_50"),
            F.sum((F.col("__clean") > WORDS_PER_CHUNK_PROXY).cast("long")).alias(
                "over_proxy"
            ),
            F.expr(f"percentile_approx(__clean, array({probs}))").alias("words_q"),
        )
        .first()
        .asDict()
    )
    r["words_q"] = dict(zip(QUANTILE_PROBS, r["words_q"], strict=True))
    r["kept_share"] = (
        round(r["clean_words"] / r["raw_words"], 4) if r["raw_words"] else None
    )
    r["sample_fraction"] = fraction
    return r


def key_duplicate_profile(df, key_col, vary):
    # vary: name -> Column expression. For each repeated key, whether the rows
    # differ in that expression (HLL distinct count, exact for 1 versus more).
    per = df.groupBy(as_str(key_col).alias("__k")).agg(
        F.count(F.lit(1)).alias("__n"),
        *[F.approx_count_distinct(e).alias(f"__v_{n}") for n, e in vary.items()],
    )
    exprs = [
        F.count(F.lit(1)).alias("keys"),
        F.sum((F.col("__n") > 1).cast("long")).alias("dup_keys"),
        F.sum(F.when(F.col("__n") > 1, F.col("__n")).otherwise(0)).alias(
            "rows_in_dup_keys"
        ),
        F.max("__n").alias("max_rows_per_key"),
    ]
    exprs += [
        F.sum(((F.col("__n") > 1) & (F.col(f"__v_{n}") > 1)).cast("long")).alias(
            f"varies_{n}"
        )
        for n in vary
    ]
    return per.agg(*exprs).first().asDict()


def timestamp_profile(df, col, top=12):
    ts = qcol(col)
    r = (
        df.agg(
            F.min(ts).alias("lo"),
            F.max(ts).alias("hi"),
            F.sum(ts.isNull().cast("long")).alias("nulls"),
        )
        .first()
        .asDict()
    )
    by_year = (
        df.select(F.year(ts).alias("__y"))
        .groupBy("__y")
        .count()
        .orderBy("__y")
        .collect()
    )
    by_month = (
        df.select(F.date_format(ts, "yyyy-MM").alias("__m"))
        .groupBy("__m")
        .count()
        .orderBy(F.desc("count"))
        .limit(top)
        .collect()
    )
    r["years"] = [(x["__y"], x["count"]) for x in by_year]
    r["top_months"] = [(x["__m"], x["count"]) for x in by_month]
    return r


def log2_histogram(df, value_col):
    # Counts per power-of-two bucket of a numeric Column expression.
    b = F.floor(F.log2(value_col + 1)).cast("int")
    rows = (
        df.select(b.alias("__b"))
        .where(F.col("__b").isNotNull())
        .groupBy("__b")
        .count()
        .orderBy("__b")
        .collect()
    )
    return [(f"2^{r['__b']}", r["count"]) for r in rows]


def markup_indicators(df, col, patterns=None):
    # Rows containing each markup pattern at least once.
    patterns = patterns or MARKUP_PATTERNS
    txt = as_str(col)
    exprs = [F.count(F.lit(1)).alias("rows")]
    exprs += [F.sum(txt.rlike(p).cast("long")).alias(n) for n, p in patterns.items()]
    return df.agg(*exprs).first().asDict()


def char_issues(df, col):
    txt = as_str(col)
    non_ascii = F.length(txt) - F.length(F.regexp_replace(txt, r"[^\x00-\x7F]", ""))
    r = (
        df.agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum(txt.rlike("�").cast("long")).alias("replacement_char_rows"),
            F.sum(txt.rlike(r"[\x00-\x08\x0B\x0C\x0E-\x1F]").cast("long")).alias(
                "control_char_rows"
            ),
            F.sum(txt.rlike(r"[^\x00-\x7F]").cast("long")).alias("non_ascii_rows"),
            F.sum(non_ascii).alias("non_ascii_chars"),
            F.sum(F.length(txt)).alias("chars"),
        )
        .first()
        .asDict()
    )
    r["non_ascii_char_share"] = (
        round(r["non_ascii_chars"] / r["chars"], 6) if r["chars"] else None
    )
    return r


def text_duplicates(df, col):
    # Exact duplicate texts through one 64-bit hash per row.
    per = df.select(F.xxhash64(as_str(col)).alias("__h")).groupBy("__h").count()
    return (
        per.agg(
            F.sum("count").alias("rows"),
            F.count(F.lit(1)).alias("distinct_texts"),
            F.sum((F.col("count") > 1).cast("long")).alias("dup_groups"),
            F.sum(F.when(F.col("count") > 1, F.col("count")).otherwise(0)).alias(
                "rows_in_dup_groups"
            ),
        )
        .first()
        .asDict()
    )


def title_forms(df, col):
    t = as_str(col)
    r = (
        df.agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum(is_missing(col).cast("long")).alias("empty"),
            F.sum(t.contains("_").cast("long")).alias("with_underscore"),
            F.sum((t != F.trim(t)).cast("long")).alias("edge_space"),
            F.sum(t.contains(":").cast("long")).alias("with_colon"),
            F.sum(t.rlike(r"(?i)\(disambiguation\)").cast("long")).alias(
                "disambiguation"
            ),
            F.sum(t.rlike(r"(?i)^list[ _]of").cast("long")).alias("list_titles"),
            F.sum(t.rlike(r"^\d+$").cast("long")).alias("digits_only"),
            F.sum(t.rlike(r"^[a-z]").cast("long")).alias("starts_lowercase"),
        )
        .first()
        .asDict()
    )
    coll = (
        df.select(title_norm(col).alias("__n"))
        .groupBy("__n")
        .count()
        .agg(
            F.sum((F.col("count") > 1).cast("long")).alias("collision_groups"),
            F.sum(F.when(F.col("count") > 1, F.col("count")).otherwise(0)).alias(
                "collision_rows"
            ),
        )
        .first()
        .asDict()
    )
    return {**r, **coll}


def domain_term_hits(df, col, terms_by_domain, fraction=1.0, seed=7):
    # Rows matching any term of each domain (whole words, case-insensitive).
    src = df.select(as_str(col).alias("__t"))
    if fraction < 1.0:
        src = src.sample(fraction=fraction, seed=seed)
    exprs = [F.count(F.lit(1)).alias("rows")]
    for name, terms in terms_by_domain.items():
        pat = r"(?i)\b(" + "|".join(terms) + r")\b"
        exprs.append(F.sum(F.col("__t").rlike(pat).cast("long")).alias(name))
    r = src.agg(*exprs).first().asDict()
    r["sample_fraction"] = fraction
    return r


def title_term_mass(df, title_col, weight_col, terms_by_domain):
    # Total weight and weight on titles matching each domain's terms.
    t = as_str(title_col)
    w = to_double(weight_col)
    exprs = [F.sum(w).alias("weight")]
    for name, terms in terms_by_domain.items():
        pat = r"(?i)\b(" + "|".join(terms) + r")\b"
        exprs.append(F.sum(F.when(t.rlike(pat), w).otherwise(0.0)).alias(name))
    return df.agg(*exprs).first().asDict()


def key_overlap(a, col_a, b, col_b, normalise=True):
    # Distinct keys in a, in b and in both, from one tagged union.
    def key(col):
        return title_norm(col) if normalise else as_str(col)

    ka = a.select(key(col_a).alias("__k")).where(F.col("__k") != "").distinct()
    kb = b.select(key(col_b).alias("__k")).where(F.col("__k") != "").distinct()
    tagged = ka.select("__k", F.lit(1).alias("__a"), F.lit(0).alias("__b")).unionByName(
        kb.select("__k", F.lit(0).alias("__a"), F.lit(1).alias("__b"))
    )
    r = (
        tagged.groupBy("__k")
        .agg(F.max("__a").alias("a"), F.max("__b").alias("b"))
        .agg(
            F.sum("a").alias("a_distinct"),
            F.sum("b").alias("b_distinct"),
            F.sum(((F.col("a") + F.col("b")) == 2).cast("long")).alias("both"),
        )
        .first()
        .asDict()
    )
    r["a_not_in_b"] = (r["a_distinct"] or 0) - (r["both"] or 0)
    r["a_share_in_b"] = (
        round(r["both"] / r["a_distinct"], 4) if r["a_distinct"] else None
    )
    r["b_share_in_a"] = (
        round(r["both"] / r["b_distinct"], 4) if r["b_distinct"] else None
    )
    return r


def weighted_coverage(edges, title_col, weight_col, known, known_col):
    # Share of edges and of edge weight whose title is a known (article) title.
    ref = (
        known.select(title_norm(known_col).alias("__k"))
        .distinct()
        .withColumn("__known", F.lit(1))
    )
    e = edges.select(
        title_norm(title_col).alias("__k"), to_double(weight_col).alias("__w")
    )
    hit = F.col("__known").isNotNull()
    r = (
        e.join(ref, "__k", "left")
        .agg(
            F.count(F.lit(1)).alias("edges"),
            F.sum(hit.cast("long")).alias("edges_matched"),
            F.sum("__w").alias("weight"),
            F.sum(F.when(hit, F.col("__w")).otherwise(0.0)).alias("weight_matched"),
        )
        .first()
        .asDict()
    )
    r["edge_share"] = round(r["edges_matched"] / r["edges"], 4) if r["edges"] else None
    r["weight_share"] = (
        round(r["weight_matched"] / r["weight"], 4) if r["weight"] else None
    )
    return r


def degree_table(edges, key_col, weight_col):
    # One row per node: edge count and total weight.
    return edges.groupBy(as_str(key_col).alias("__k")).agg(
        F.count(F.lit(1)).alias("edges"), F.sum(to_double(weight_col)).alias("clicks")
    )


def degree_summary(tbl, top=10):
    r = (
        tbl.agg(
            F.count(F.lit(1)).alias("nodes"),
            F.expr("percentile_approx(edges, array(0.5, 0.9, 0.99))").alias("edges_q"),
            F.max("edges").alias("edges_max"),
            F.expr("percentile_approx(clicks, array(0.5, 0.9, 0.99))").alias(
                "clicks_q"
            ),
            F.max("clicks").alias("clicks_max"),
            F.sum("clicks").alias("clicks_total"),
            F.expr("percentile_approx(clicks, 0.99)").alias("clicks_p99"),
        )
        .first()
        .asDict()
    )
    top_mass = (
        tbl.where(F.col("clicks") >= F.lit(r["clicks_p99"]))
        .agg(F.sum("clicks").alias("m"))
        .first()["m"]
    )
    r["top1pct_click_share"] = (
        round(top_mass / r["clicks_total"], 4) if r["clicks_total"] else None
    )
    r["top"] = [
        (row["__k"], row["clicks"], row["edges"])
        for row in tbl.orderBy(F.desc("clicks")).limit(top).collect()
    ]
    return r


# COMMAND ----------

# DBTITLE 1,EDA -- Genomics Gold tables -- profile, label association, links, findings blocks


def read_tables(catalog, schema, names):
    return {name: spark.table(f"{catalog}.{schema}.{name}") for name in names}


def column_kinds(df):
    kinds = {
        "boolean": [],
        "numeric": [],
        "text": [],
        "timestamp": [],
        "provenance": [],
        "other": [],
    }
    for name, dtype in df.dtypes:
        if name in PROVENANCE_COLUMNS:
            kind = "provenance"
        elif dtype == "boolean":
            kind = "boolean"
        elif dtype in NUMERIC_DTYPES or dtype.startswith("decimal"):
            kind = "numeric"
        elif dtype == "string":
            kind = "text"
        elif dtype == "date" or dtype.startswith("timestamp"):
            kind = "timestamp"
        else:
            kind = "other"
        kinds[kind].append(name)
    return kinds


def table_profile(df):
    """The profile, the boolean rates and the numeric scan of a table. One query does
    every check of a column; a wide table takes one query per PROFILE_COLUMN_BATCH
    columns, so each column is read once."""
    kinds = column_kinds(df)
    total, missing, distinct, same = 0, {}, {}, []
    booleans, numerics = {}, {}
    for group in batches(df.columns, PROFILE_COLUMN_BATCH):
        flags = [c for c in group if c in kinds["boolean"]]
        numbers = [c for c in group if c in kinds["numeric"]]
        part = profile_frame(
            df.select(*[qcol(c) for c in group]),
            extra={
                **constant_exprs(group),
                **boolean_exprs(flags),
                **numeric_exprs(numbers),
            },
        )
        total, found = part["total"], part["extra"]
        missing.update(part["miss"])
        distinct.update(part["acd"])
        same += [c for i, c in enumerate(group) if found[f"same{i}"]]
        booleans.update(boolean_result(flags, found, total))
        numerics.update(numeric_result(numbers, found))
    empty = [c for c in df.columns if total and missing[c] == total]
    profile = {
        "rows": total,
        "columns": len(df.columns),
        "kinds": {k: len(v) for k, v in kinds.items()},
        "empty": empty,
        "constant": sorted(c for c in same if c not in empty),
        "missing": missing,
        "null_rate": {
            c: round(missing[c] / total, 4) if total else None for c in df.columns
        },
        "distinct": distinct,
    }
    return profile, booleans, numerics


def table_key_report(df, preferred=("source_record_id",)):
    # The key is chosen by the exact distinct count, as in the source EDA notebooks.
    candidates = [c for c in preferred if c in df.columns]
    candidates += [
        c for c in df.columns if c.endswith(KEY_SUFFIXES) and c not in candidates
    ]
    candidates = candidates[:KEY_CANDIDATES]
    uniq = exact_uniqueness(df, candidates)
    key, info = pick_entity_key(uniq, candidates, prefer=preferred)
    if key is None:
        return {"key": None, "tested": candidates}
    out = {
        "key": key,
        "ratio": info["ratio"],
        "unique": info["unique"],
        "nulls": info["nulls"],
        "tested": candidates,
    }
    if not info["unique"]:
        out["duplicates"] = dup_key_composition(df, [key])
    return out


def boolean_exprs(cols):
    # {name: aggregate} of boolean_result, to run in the pass of another check.
    out = {}
    for i, c in enumerate(cols):
        out[f"t{i}"] = F.sum(F.when(qcol(c), 1).otherwise(0))
        out[f"f{i}"] = F.sum(F.when(~qcol(c), 1).otherwise(0))
    return out


def boolean_result(cols, r, n):
    # Per flag the share of the n rows that is true, false and null.
    out = {}
    for i, c in enumerate(cols):
        t, f = r[f"t{i}"] or 0, r[f"f{i}"] or 0
        out[c] = {
            "true": round(t / n, 4) if n else None,
            "false": round(f / n, 4) if n else None,
            "null": round((n - t - f) / n, 4) if n else None,
        }
    return out


def value_counts(df, col, limit=30):
    # (value, rows, share) of one column, a missing value shown as "(missing)".
    rows = df.groupBy(qcol(col).cast("string").alias("v")).count().collect()
    total = sum(r["count"] for r in rows)
    rows = sorted(rows, key=lambda r: -r["count"])[:limit]
    return [
        (r["v"] if r["v"] is not None else "(missing)", r["count"], r["count"] / total)
        for r in rows
    ]


def group_size_shares(df, key_cols):
    # Share of groups by their row count: 1, 2, 3 to 5, 6 or more.
    sizes = df.groupBy(*[qcol(c) for c in key_cols]).count()
    exprs = [F.count(F.lit(1)).alias("__groups")]
    for i, (low, _label) in enumerate(GROUP_EDGES):
        high = GROUP_EDGES[i + 1][0] if i + 1 < len(GROUP_EDGES) else None
        cond = F.col("count") >= low
        if high is not None:
            cond = cond & (F.col("count") < high)
        exprs.append(F.sum(F.when(cond, 1).otherwise(0)).alias(f"s{i}"))
    r = sizes.agg(*exprs).first().asDict()
    groups = r["__groups"] or 0
    return {
        "groups": groups,
        **{
            label: round((r[f"s{i}"] or 0) / groups, 4) if groups else None
            for i, (_low, label) in enumerate(GROUP_EDGES)
        },
    }


def with_target(df, positive_col, negative_col):
    # Rows with a known class; __pos is 1.0 for the positive class, else 0.0.
    known = qcol(positive_col) | qcol(negative_col)
    return df.filter(known).withColumn(
        "__pos", F.when(qcol(positive_col), 1.0).otherwise(0.0)
    )


def flag_vs_label(df, flag_cols):
    # df has __pos. Per flag: how often the flag is true, how often the positive
    # class holds when it is true and when it is not (rates only).
    if not flag_cols:
        return {}
    pos = F.col("__pos")
    exprs = [F.count(F.lit(1)).alias("__n"), F.sum(pos).alias("__p")]
    for i, c in enumerate(flag_cols):
        on = qcol(c)
        exprs += [
            F.sum(F.when(on, 1).otherwise(0)).alias(f"n{i}"),
            F.sum(F.when(on, pos).otherwise(0.0)).alias(f"p{i}"),
        ]
    r = df.agg(*exprs).first().asDict()
    n, p = r["__n"] or 0, r["__p"] or 0.0
    out = {}
    for i, c in enumerate(flag_cols):
        on_n, on_p = r[f"n{i}"] or 0, r[f"p{i}"] or 0.0
        off_n, off_p = n - on_n, p - on_p
        when_true = on_p / on_n if on_n else None
        when_false = off_p / off_n if off_n else None
        gap = (
            abs(when_true - when_false)
            if when_true is not None and when_false is not None
            else None
        )
        out[c] = {
            "coverage": round(on_n / n, 4) if n else None,
            "positive_when_true": round(when_true, 4) if on_n else None,
            "positive_when_false": round(when_false, 4) if off_n else None,
            "separation": round(gap, 4) if gap is not None else None,
        }
    return out


def score_vs_label(df, num_cols):
    # df has __pos. Per numeric column: correlation with the class and the
    # difference between the missing rate in each class.
    if not num_cols:
        return {}
    pos = F.col("__pos")
    exprs = [
        F.sum(pos).alias("__p"),
        F.sum(1.0 - pos).alias("__q"),
    ]
    for i, c in enumerate(num_cols):
        v = qcol(c).cast("double")
        exprs += [
            F.corr(v, pos).alias(f"c{i}"),
            F.sum(F.when(v.isNull(), pos).otherwise(0.0)).alias(f"mp{i}"),
            F.sum(F.when(v.isNull(), 1.0 - pos).otherwise(0.0)).alias(f"mq{i}"),
        ]
    r = df.agg(*exprs).first().asDict()
    p, q = r["__p"] or 0.0, r["__q"] or 0.0
    out = {}
    for i, c in enumerate(num_cols):
        corr = r[f"c{i}"]
        if corr is not None and math.isnan(corr):
            corr = None
        miss_pos = (r[f"mp{i}"] or 0.0) / p if p else None
        miss_neg = (r[f"mq{i}"] or 0.0) / q if q else None
        out[c] = {
            "correlation": round(corr, 4) if corr is not None else None,
            "missing_positive": round(miss_pos, 4) if miss_pos is not None else None,
            "missing_negative": round(miss_neg, 4) if miss_neg is not None else None,
            "missing_gap": (
                round(abs(miss_pos - miss_neg), 4)
                if miss_pos is not None and miss_neg is not None
                else None
            ),
        }
    return out


def pair_correlations(df, num_cols, threshold=LEAK_CORRELATION):
    # Pairs of numeric columns above the threshold, computed in one aggregation.
    cols = num_cols[:PAIR_COLUMNS]
    pairs = [(a, b) for i, a in enumerate(cols) for b in cols[i + 1 :]]
    if not pairs:
        return []
    exprs = [
        F.corr(qcol(a).cast("double"), qcol(b).cast("double")).alias(f"r{i}")
        for i, (a, b) in enumerate(pairs)
    ]
    r = df.agg(*exprs).first().asDict()
    found = [
        (a, b, round(r[f"r{i}"], 4))
        for i, (a, b) in enumerate(pairs)
        if r[f"r{i}"] is not None
        and not math.isnan(r[f"r{i}"])
        and abs(r[f"r{i}"]) >= threshold
    ]
    return sorted(found, key=lambda t: -abs(t[2]))


def top_by(table, field, limit=LIST_LIMIT):
    # Rows of a {column: {field: value}} table ranked by the absolute field value.
    ranked = [(c, v[field]) for c, v in table.items() if v.get(field) is not None]
    return sorted(ranked, key=lambda t: -abs(t[1]))[:limit]


def coverage_by_source(df, prof, group_col="source_system", limit=40):
    # Null rate and distinct count of the columns that are partly filled, per
    # group; a group with one value only gives one row.
    if group_col not in df.columns:
        return {}
    partly = [
        c
        for c, rate in prof["null_rate"].items()
        if rate is not None and 0.01 <= rate <= 0.99 and c != group_col
    ]
    if not partly:
        return {}
    if group_col in prof["constant"] and not prof["missing"][group_col]:
        # one source: its rates are the rates of the table, no second read
        return {
            str(df.select(group_col).first()[0]): {
                "rows": prof["rows"],
                "columns": {
                    c: {
                        "null_rate": prof["null_rate"][c],
                        "distinct": prof["distinct"][c],
                    }
                    for c in partly[:limit]
                },
            }
        }
    return population_by_group(df, group_col, partly[:limit])


def coverage_block(coverage):
    # Per table: source groups and the columns whose null rate differs between
    # the groups by the missing gap or more.
    lines = []
    for name, groups in coverage.items():
        columns = next(iter(groups.values()))["columns"] if groups else {}
        spread = {}
        for c in columns:
            rates = [g["columns"][c]["null_rate"] for g in groups.values()]
            rates = [r for r in rates if r is not None]
            if len(rates) > 1:
                spread[c] = round(max(rates) - min(rates), 4)
        wide = sorted(
            ((c, s) for c, s in spread.items() if s >= MISSING_GAP),
            key=lambda t: -t[1],
        )
        lines.append(
            para(
                f"- {name}: source groups {len(groups)};",
                f"partly filled columns compared {len(columns)};",
                f"null rate differs by {MISSING_GAP} or more between groups in",
                f"{len(wide)} columns",
                f"({', '.join(c for c, _ in wide[:10])}).",
            )
        )
    return "\n".join(lines)


def link_fill(profiles):
    # Null rate of every column ending in _key, per table.
    return {
        name: {
            c: r
            for c, r in p["null_rate"].items()
            if c.endswith("_key") and r is not None
        }
        for name, p in profiles.items()
    }


def fill_lines(fill):
    # {table: {column: null rate}} as markdown lines.
    lines = []
    for name, cols in fill.items():
        lines.append(f"**{name}** ({len(cols)} columns)")
        lines.append(fmt_pairs([(c, pct(r)) for c, r in cols.items()]) or "- none")
    return "\n".join(lines)


def share_in_several_groups(df, key_col, group_col):
    # Keys that appear in more than one group (for example a split), as a count
    # and as a share of the distinct keys.
    per_key = (
        df.where(qcol(key_col).isNotNull())
        .groupBy(qcol(key_col))
        .agg(F.countDistinct(qcol(group_col)).alias("g"))
    )
    r = per_key.agg(
        F.count(F.lit(1)).alias("keys"),
        F.sum(F.when(F.col("g") > 1, 1).otherwise(0)).alias("several"),
    ).first()
    keys, several = r["keys"] or 0, r["several"] or 0
    return {
        "keys": keys,
        "in_several": several,
        "share": round(several / keys, 4) if keys else None,
    }


def pct(x):
    return "-" if x is None else f"{100 * x:.2f}%"


def profile_block(profiles):
    rows = [
        (
            name,
            f"{p['rows']:,}",
            p["columns"],
            p["kinds"]["numeric"],
            p["kinds"]["boolean"],
            p["kinds"]["text"],
            len(p["empty"]),
            len(p["constant"]),
        )
        for name, p in profiles.items()
    ]
    header = (
        "table",
        "rows",
        "columns",
        "numeric",
        "boolean",
        "text",
        "empty",
        "const",
    )
    return md_table(header, rows)


def quality_block(profiles):
    lines = []
    for name, p in profiles.items():
        high = [
            (c, pct(r))
            for c, r in sorted(p["null_rate"].items(), key=lambda t: -(t[1] or 0))
            if r is not None and HIGH_NULL_RATE <= r < 1.0
        ]
        empty = ", ".join(p["empty"][:25])
        constant = ", ".join(p["constant"][:25])
        lines.append(f"**{name}**")
        lines.append(f"- empty columns ({len(p['empty'])}): {empty}")
        lines.append(f"- constant columns ({len(p['constant'])}): {constant}")
        lines.append(
            f"- null rate of {pct(HIGH_NULL_RATE)} or more, not empty ({len(high)}):"
        )
        lines.append(fmt_pairs(high, LIST_LIMIT))
    return "\n".join(lines)


def key_block(keys):
    rows = []
    for name, k in keys.items():
        unique = k.get("unique")
        # an untested key has no duplicate count: "-", never 0
        dup = k.get("duplicates") or {}
        none_found = "-" if unique is None else 0
        rows.append(
            (
                name,
                k["key"] or "-",
                "not tested" if unique is None else ("yes" if unique else "no"),
                k.get("ratio", "-"),
                k.get("nulls", "-"),
                dup.get("dup_groups", none_found),
                dup.get("conflicting", none_found),
            )
        )
    header = ("table", "key", "unique", "distinct/rows", "nulls", "dups", "conflicting")
    return md_table(header, rows)


def shape_lists(profile, kinds):
    # Text columns with few values (enumerations) and near-unique text columns.
    rows = profile["rows"] or 0
    text = kinds["text"]
    few = [c for c in text if 0 < profile["distinct"][c] <= TEXT_ENUM_MAX]
    unique = [c for c in text if rows and profile["distinct"][c] >= NEAR_UNIQUE * rows]
    return {"enumeration": few, "near_unique": unique}


def distribution_block(profiles, kinds, booleans, scans):
    # scans: numeric_scan result per table (counts of zero and negative values).
    lines = []
    for name, p in profiles.items():
        rows = p["rows"] or 0
        shape = shape_lists(p, kinds[name])
        always = [c for c, v in booleans[name].items() if (v["true"] or 0) >= 0.99]
        never = [c for c, v in booleans[name].items() if (v["true"] or 0) <= 0.01]
        mostly_null = [c for c, v in booleans[name].items() if (v["null"] or 0) >= 0.99]
        zeros = [
            c for c, v in scans[name].items() if rows and (v["zero"] or 0) / rows >= 0.5
        ]
        negatives = [c for c, v in scans[name].items() if (v["negative"] or 0) > 0]
        lines += [
            f"**{name}**",
            para(
                f"- boolean columns: {len(booleans[name])};",
                f"true on 99% or more of rows: {len(always)};",
                f"true on 1% or less: {len(never)};",
                f"null on 99% or more: {len(mostly_null)}",
            ),
            para(
                f"- numeric columns: {len(scans[name])};",
                f"zero on half the rows or more: {len(zeros)};",
                f"with negative values: {len(negatives)}",
            ),
            para(
                f"- text columns with at most {TEXT_ENUM_MAX} values:",
                f"{len(shape['enumeration'])};",
                f"near-unique text columns: {len(shape['near_unique'])}",
            ),
        ]
    return "\n".join(lines)


def table_findings_lines(profiles, keys):
    rows = sum(p["rows"] or 0 for p in profiles.values())
    repeated = [n for n, k in keys.items() if k.get("unique") is False]
    untested = [n for n, k in keys.items() if k.get("unique") is None]
    with_empty = {n: len(p["empty"]) for n, p in profiles.items() if p["empty"]}
    lines = [
        f"- {len(profiles)} tables, {rows:,} rows in total.",
        f"- tables whose best key is not unique: {', '.join(repeated) or 'none'}.",
        f"- tables whose key is not tested here: {', '.join(untested) or 'none'}.",
        "- tables with fully empty columns: "
        + (", ".join(f"{n} ({c})" for n, c in with_empty.items()) or "none")
        + ".",
    ]
    return "\n".join(lines)


def association_lines(label, flags, scores):
    # Ranked names and rates only (no data values).
    lines = [f"**{label}**"]
    lines.append("- flags by separation (coverage in brackets):")
    lines.append(
        fmt_pairs(
            [
                (c, f"{v} ({pct(flags[c]['coverage'])})")
                for c, v in top_by(flags, "separation")
            ],
            LIST_LIMIT,
        )
    )
    lines.append("- numeric columns by correlation with the class:")
    lines.append(fmt_pairs(top_by(scores, "correlation"), LIST_LIMIT))
    lines.append("- numeric columns by gap between the missing rate of the classes:")
    lines.append(fmt_pairs(top_by(scores, "missing_gap"), LIST_LIMIT))
    return "\n".join(lines)


# (table, Delta version) -> the profile and the key report of this session, so a table
# that two sections of a notebook use is read once.
_PROFILED = {}


def profile_standard(frames, tables, coverage=True, skip_keys=(), versions=None):
    """The standard profile of a table group: column kinds, profiles, keys, boolean
    and numeric rates and, when asked, coverage by source. One line per table. A table
    in `skip_keys` gets no key report: the exact distinct count of its key candidates
    reads a table of hundreds of millions of rows again, and the grain gate of the
    layer has already proved its key. `versions` (table -> name and Delta version)
    lets a later section use the profile of an earlier one again."""
    kinds = {name: column_kinds(frame) for name, frame in frames.items()}
    profiles, keys, booleans, numerics = {}, {}, {}, {}
    for name, frame in frames.items():
        known = _PROFILED.setdefault((versions or {}).get(name, name), {})
        if versions is None:
            known.clear()
        if "profile" not in known:
            known["profile"] = table_profile(frame)
        profiles[name], booleans[name], numerics[name] = known["profile"]
        p = profiles[name]
        print(
            f"{name}: rows={p['rows']:,} columns={p['columns']} "
            f"empty={len(p['empty'])} constant={len(p['constant'])}"
        )
        if name in skip_keys:
            keys[name] = {"key": None, "tested": []}
            continue
        if "key" not in known:
            known["key"] = table_key_report(frame)
        keys[name] = known["key"]
    for name, key in keys.items():
        print(name, key)
    for name in tables:
        print(
            name,
            "boolean columns:",
            len(booleans[name]),
            "numeric:",
            len(numerics[name]),
        )
    covered = {}
    if coverage:
        covered = {
            name: coverage_by_source(frame, profiles[name])
            for name, frame in frames.items()
        }
        for name, groups in covered.items():
            print(
                name,
                "source groups:",
                len(groups),
                {g: v["rows"] for g, v in groups.items()},
            )
    return kinds, profiles, keys, booleans, numerics, covered


def table_version(full):
    """The name and the current Delta version of a table."""
    return full, spark.sql(f"DESCRIBE HISTORY {full} LIMIT 1").first()["version"]


def open_group(catalog, schema, tables, coverage=True, skip_keys=()):
    """Read a table group and run the standard profile. Returns the frames and the six
    profile results (kinds, profiles, keys, booleans, numerics, coverage)."""
    versions = {name: table_version(f"{catalog}.{schema}.{name}") for name in tables}
    frames = read_tables(catalog, schema, tables)
    return (
        frames,
        *profile_standard(
            frames, tables, coverage=coverage, skip_keys=skip_keys, versions=versions
        ),
    )


def leaking_columns(flags, scores):
    """The flags, numeric columns and missing-rate gaps that reach the leak limits."""
    return {
        "flags": [c for c, v in top_by(flags, "separation") if v >= FLAG_SEPARATION],
        "scores": [
            c for c, v in top_by(scores, "correlation") if abs(v) >= LEAK_CORRELATION
        ],
        "gap": [c for c, v in top_by(scores, "missing_gap") if v >= MISSING_GAP],
    }


def class_association(frames, tables, kinds, key_col, label, skip=()):
    """Flag and numeric association with a class slice (`label` holds `key_col` and
    `__pos`) for every table whose unique key is `key_col`; the columns in `skip` are
    left out. Returns the association and the leaking columns per table."""
    assoc = {}
    for name in tables:
        check = exact_uniqueness(frames[name], [key_col]).get(key_col)
        if not check or not check["unique"]:
            print(f"{name}: {key_col} is not unique, no association")
            continue
        joined = frames[name].join(label, key_col)
        flags = [c for c in kinds[name]["boolean"] if c not in skip]
        scores = [c for c in kinds[name]["numeric"] if c not in skip]
        flag_assoc = flag_vs_label(joined, flags)
        score_assoc = score_vs_label(joined, scores)
        ranked = [c for c, _ in top_by(score_assoc, "correlation", PAIR_COLUMNS)]
        assoc[name] = {
            "rows": joined.count(),
            "flags": flag_assoc,
            "scores": score_assoc,
            "pairs": pair_correlations(joined, ranked),
        }
        print(name, "labelled rows:", assoc[name]["rows"])
    leaking = {
        name: leaking_columns(a["flags"], a["scores"]) for name, a in assoc.items()
    }
    for name, found in leaking.items():
        print(name, {k: len(v) for k, v in found.items()})
    return assoc, leaking


def association_block(assoc, unit, list_pairs=False):
    """The association text of every table; the pair list only when asked."""
    parts = []
    for name, a in assoc.items():
        text = association_lines(
            f"{name} ({a['rows']:,} labelled {unit})", a["flags"], a["scores"]
        )
        text += f"\n- numeric pairs at or above the limit: {len(a['pairs'])}"
        if list_pairs:
            pairs = fmt_pairs([(f"{x} / {y}", r) for x, y, r in a["pairs"]], LIST_LIMIT)
            text += "\n" + pairs
        parts.append(text)
    return "\n".join(parts)


def leak_entries(leaking, prefix="", noun=""):
    """The target, proxy and missingness readiness entries of an association."""
    target = "; ".join(
        f"{n}: {len(v['flags'])} flags, {len(v['scores'])} numeric columns"
        for n, v in leaking.items()
    )
    proxy = "; ".join(
        f"{n}: " + ", ".join((v["flags"] + v["scores"])[:10])
        for n, v in leaking.items()
        if v["flags"] or v["scores"]
    )
    return [
        ("Target contamination", para(prefix, target) if prefix else target),
        (
            "Proxy leakage",
            proxy or f"no {noun}flag or numeric column reaches the limits.",
        ),
        (
            "Missingness leakage",
            "; ".join(f"{n}: {len(v['gap'])} columns" for n, v in leaking.items()),
        ),
    ]


# Marks in a column name that the standard readiness entries below read; a mark counts
# only at the start of a word of the name. A column named after a later event cannot be
# known when the first event happens; a point-in-time column states which version of a
# row holds; a process column records a decision of the pipeline, not a measured value;
# a unit suffix tells the same measure twice.
LATER_EVENT_WORDS = (
    "changed",
    "delay",
    "delivered",
    "to_delivery",
    "completion",
    "completed",
    "updated",
    "answer",
    "approved",
    "approval",
    "handed",
    "handover",
    "closed",
    "cancel",
    "after",
)
POINT_IN_TIME_WORDS = (
    "valid_from",
    "valid_to",
    "snapshot",
    "is_current",
    "version",
    "as_of",
)
PROCESS_WORDS = (
    "quality",
    "qn",
    "resolved",
    "conflict",
    "imputed",
    "estimated",
    "provisional",
    "suspected",
    "assumed",
    "stuck",
    "outlier",
    "unmatched",
)
UNIT_SUFFIXES = (
    "_kw",
    "_mw",
    "_w",
    "_kwh",
    "_mwh",
    "_km",
    "_m",
    "_cm",
    "_kg",
    "_g",
    "_minutes",
    "_hours",
    "_days",
    "_degc",
    "_native",
)
# A Gold table group holds no model label, so these categories are measured later.
NO_LABEL_HERE = (
    "not measured here: a Gold table group carries no model label; the ML gate and the "
    "ML EDA check it on the built datasets."
)


def marked_columns(columns, words):
    """The columns with one of the words at the start of a word of the name, so
    `version` marks `latest_version` and not `conversion`."""
    return [c for c in columns if any(f"_{w}" in f"_{c.lower()}" for w in words)]


def profile_readiness(kinds, profiles, numerics, covered):
    """The readiness entries of the standard profile. Measured: how often a key value
    repeats, near-unique text, negative values, null rates per source group. Read from
    the column names only: later-event, point-in-time, process and unit columns. One
    entry per category; a section's own entry of the same name replaces it."""

    def _names(found):
        return ", ".join(f"`{c}`" for c in sorted(found)[:LIST_LIMIT]) or "none"

    repeats, split, proxy, later, history = [], [], [], [], []
    process, units, missing, regime = [], [], [], []
    for name, p in profiles.items():
        rows = p["rows"] or 0
        distinct = p["distinct"]
        columns = [c for c in p["null_rate"] if c not in PROVENANCE_COLUMNS]
        key_cols = [c for c in columns if c.endswith(KEY_SUFFIXES)]
        # rows with a value per distinct value; an empty key repeats nothing
        per_value = {
            c: rows * (1 - p["null_rate"][c]) / distinct[c]
            for c in key_cols
            if rows and distinct.get(c)
        }
        many = {c: n for c, n in per_value.items() if n >= REPEATED_KEY_ROWS}
        shown = sorted(many.items(), key=lambda t: -t[1])[:LIST_LIMIT]
        repeats.append(
            para(
                f"{name}: {len(many)} key columns repeat a value, rows per value",
                "(approximate distinct count):",
                ", ".join(f"`{c}` {n:,.1f}" for c, n in shown) or "none",
            )
        )
        split.append(
            f"{name}: a split by row divides the rows of one value of "
            f"{', '.join(f'`{c}`' for c, _n in shown)}; split by group instead"
            if many
            else f"{name}: no column ending in _key or _id repeats a value"
        )
        shape = shape_lists(p, kinds[name])
        proxy.append(
            para(
                f"{name}: {len(key_cols)} identifier columns,",
                f"{len(shape['near_unique'])} near-unique text columns",
                f"({_names(shape['near_unique'])})",
            )
        )
        after = marked_columns(columns, LATER_EVENT_WORDS)
        later.append(
            f"{name}: {len(after)} columns named after a later event ({_names(after)})"
        )
        versioned = marked_columns(columns, POINT_IN_TIME_WORDS)
        history.append(
            para(
                f"{name}: {len(versioned)} columns named after a version or a validity",
                f"time ({_names(versioned)})",
            )
        )
        marked = marked_columns(columns, PROCESS_WORDS)
        process.append(
            para(
                f"{name}: {len(marked)} columns named after a pipeline or quality",
                f"decision ({_names(marked)})",
            )
        )
        bases = {}
        for c in kinds[name]["numeric"]:
            for suffix in UNIT_SUFFIXES:
                if c.endswith(suffix):
                    bases.setdefault(c[: -len(suffix)], []).append(c)
                    break
        pairs = ["/".join(sorted(v)) for v in bases.values() if len(v) > 1]
        negative = [c for c, v in numerics[name].items() if (v["negative"] or 0) > 0]
        units.append(
            para(
                f"{name}: {len(pairs)} measures with names in two units",
                f"({'; '.join(sorted(pairs)[:5]) or 'none'});",
                f"{len(negative)} numeric columns hold negative values",
            )
        )
        groups = (covered or {}).get(name) or {}
        if groups:
            compared = next(iter(groups.values()))["columns"]
            spread = {}
            for c in compared:
                rates = [g["columns"][c]["null_rate"] for g in groups.values()]
                rates = [r for r in rates if r is not None]
                if len(rates) > 1:
                    spread[c] = max(rates) - min(rates)
            wide = sorted(
                (c for c, s in spread.items() if s >= MISSING_GAP),
                key=lambda c: -spread[c],
            )
            missing.append(
                para(
                    f"{name}: {len(wide)} of {len(compared)} partly filled columns have",
                    f"a null rate that differs by {MISSING_GAP} or more between the",
                    f"source groups ({_names(wide)}); an is-missing feature carries the",
                    "source",
                )
            )
            regime.append(
                para(
                    f"{name}: source groups {len(groups)}, rows per group",
                    ", ".join(f"{g} {v['rows']:,}" for g, v in groups.items()),
                )
            )
        else:
            missing.append(f"{name}: no source groups to compare")
            regime.append(f"{name}: no source group to compare")
    return [
        ("Join multiplication (1:N / M:N expansion)", "; ".join(repeats)),
        ("Temporal / post-event leakage", "; ".join(later)),
        ("Proxy leakage", "; ".join(proxy)),
        ("Split / entity leakage", "; ".join(split)),
        ("Historical-reference (point-in-time) leakage", "; ".join(history)),
        ("Missingness leakage", "; ".join(missing)),
        ("Unit / sign / circular-feature leakage", "; ".join(units)),
        ("Data-generation-process leakage", "; ".join(process)),
        ("Source / version / regime change", "; ".join(regime)),
        ("Target contamination", NO_LABEL_HERE),
        ("Target / feature temporal misalignment", NO_LABEL_HERE),
        ("Class / label instability", NO_LABEL_HERE),
        ("Label availability lag", NO_LABEL_HERE),
    ]


def export_group(
    source,
    nb_key,
    section_title,
    std,
    extra_blocks=(),
    readiness=(),
    evidence=None,
    quality_extra="",
    coverage_extra="",
    findings=None,
    figures=None,
    links=True,
):
    """The findings export of a table group: the standard blocks, the readiness and
    area evidence of the profile, and the extra blocks, readiness entries and evidence
    a section adds (an extra entry of the same name replaces the standard one).
    `std` is the profile result of `open_group`."""
    kinds, profiles, keys, booleans, numerics, covered = std
    fills = link_fill(profiles) if links else {}
    for name, fill in fills.items():
        print(name, fill)
    date_columns = {}
    for name, p in profiles.items():
        names = kinds[name]["timestamp"] + [
            c for c in kinds[name]["text"] if "date" in c.lower()
        ]
        names = [c for c in names if c not in PROVENANCE_COLUMNS]
        date_columns[name] = {c: p["null_rate"][c] for c in names}
        print(name, len(names), "date-like columns")
    if figures is None:
        figures = rows_per_table_figure(profiles, f"{source}_{nb_key[:2]}_rows.png")
    ready = {
        "Grain / grain drift": "; ".join(
            f"`{n}` key not tested here"
            if k.get("unique") is None
            else f"`{n}` key `{k['key']}` unique: {k['unique']}"
            for n, k in keys.items()
        ),
        "Duplicate-event leakage": "; ".join(
            f"{n} not tested here"
            if k.get("unique") is None
            else para(
                f"{n} dup groups {(k.get('duplicates') or {}).get('dup_groups', 0)},",
                f"conflicting {(k.get('duplicates') or {}).get('conflicting', 0)}",
            )
            for n, k in keys.items()
        ),
        "Survivorship / coverage bias": "; ".join(
            para(
                f"{n}: {sum((r or 0) >= HIGH_NULL_RATE for r in p['null_rate'].values())}",
                f"columns with a null rate of {pct(HIGH_NULL_RATE)} or more",
            )
            for n, p in profiles.items()
        ),
    }
    ready.update(dict(profile_readiness(kinds, profiles, numerics, covered)))
    ready.update(dict(readiness))
    ready["Sample-vs-full divergence"] = (
        "every count and rate is read from the whole table; no sample is used."
    )
    notes = {
        "Data quality": [
            f"{n}: {len(p['empty'])} empty, {len(p['constant'])} constant columns"
            for n, p in profiles.items()
        ],
        "Structure and engineering": [
            f"{n}: {len(shape_lists(p, kinds[n])['near_unique'])} near-unique text columns"
            for n, p in profiles.items()
        ],
        "Temporal": [
            f"{n}: {len(c)} date-like columns" for n, c in date_columns.items()
        ],
    }
    if links:
        notes["Relationships"] = [
            f"{n}: {len(f)} link columns" for n, f in fills.items()
        ]
    notes.update(evidence or {})
    blocks = [
        ("Profile", profile_block(profiles)),
        (
            "Data Quality",
            quality_block(profiles) + (f"\n\n{quality_extra}" if quality_extra else ""),
        ),
        ("Entities / Keys", key_block(keys)),
    ]
    if covered:
        blocks.append(
            (
                "Coverage & Sampling Bias",
                coverage_block(covered)
                + (f"\n{coverage_extra}" if coverage_extra else ""),
            )
        )
    if links:
        blocks.append(("Relationships", fill_lines(fills)))
    blocks += list(extra_blocks)
    blocks += [
        ("Temporal Semantics", fill_lines(date_columns)),
        ("Distributions", distribution_block(profiles, kinds, booleans, numerics)),
        ("EDA Findings", findings or table_findings_lines(profiles, keys)),
        ("ML-Readiness Evidence", ml_readiness_block(list(ready.items()))),
        ("Observations by Area", area_block(notes)),
    ]
    write_profiling(source, nb_key, section_title, blocks, figures)
    return profiles


def run_groups(catalog, source, sections):
    """The standard EDA of every plain table group of a notebook: read, profile and
    export. A section is a dict with `schema`, `nb_key`, `title` and `tables`, and may
    set `coverage`, `links` and `skip_keys`."""
    for s in sections:
        print("=" * 90, f"\n{s['nb_key']}: {s['title']}")
        _, *std = open_group(
            catalog,
            s["schema"],
            s["tables"],
            coverage=s.get("coverage", True),
            skip_keys=s.get("skip_keys", ()),
        )
        export_group(source, s["nb_key"], s["title"], std, links=s.get("links", True))


def link_bias_blocks(catalog, links, bias, links_title, bias_title):
    """Run the link checks and the spread of rows per key; return the two findings
    blocks. `bias` is a list of (label, schema, table, key column)."""
    link_results = link_checks(catalog, links)
    print(links_block(link_results))
    spread = {
        label: coverage_bias(
            rows_per_key(spark.table(f"{catalog}.{schema}.{table}"), column)
        )
        for label, schema, table, column in bias
    }
    print(bias_block(spread))
    return [
        (links_title, links_block(link_results)),
        (bias_title, bias_block(spread)),
    ]


def frame_intake(
    root, hints, preferred, cap=None, text_fallback=False, raw_lines=0, profile=True
):
    """Read a Samples Volume directory as one frame: file inventory, README texts,
    the first raw lines, the preferred frame, its column roles and nesting and, when
    asked, the missingness profile and the constant columns."""
    entries, kinds, frames = (
        load_volume_frames(root, cap=cap) if cap else load_volume_frames(root)
    )
    require_frames(frames, root, kinds)
    print(f"{root}: {len(entries)} files, {sum(e['size'] for e in entries)} bytes")
    if cap and len(entries) >= cap:
        print(f"WARNING: the listing reached the cap of {cap}; files may be missing")
    for e in entries[:12]:
        print(f"  {file_kind(e['name']):<10} {e['size']:>12}  {e['path']}")
    print({k: len(v) for k, v in kinds.items()})
    support = print_support_files(kinds)
    first_lines = []
    if raw_lines and kinds.get(preferred):
        first_lines = head_lines(kinds[preferred][0]["path"], raw_lines)
    for ln in first_lines:
        print(ln[:300])
    frame, df, data_cols = select_frame(frames, preferred)
    role = resolve_roles(data_cols, hints)
    if text_fallback and role.get("text") is None:
        role["text"] = longest_text_col(df, data_cols)
        print("text column chosen by average length:", role["text"])
    print(role)
    nested, struct = structural_check(df, data_cols)
    d0 = df.drop("__file")
    info = {
        "entries": entries,
        "kinds": kinds,
        "frames": frames,
        "support": support,
        "raw_lines": first_lines,
        "frame": frame,
        "data_cols": data_cols,
        "role": role,
        "nested": nested,
        "struct": struct,
        "d0": d0,
    }
    if profile:
        prof = profile_frame(d0)
        print(f"rows={prof['total']}  cols={len(prof['cols'])}")
        for c in prof["cols"]:
            rate = prof["miss"][c] / prof["total"] if prof["total"] else 0
            print(
                f"  {c[:40]:<40} missing={prof['miss'][c]:>9} rate={rate:.4f} "
                f"approx_distinct={prof['acd'][c]}"
            )
        prof["constant"] = constant_column_names(d0, prof)
        print(f"constant={prof['constant']}")
        info["prof"] = prof
    return info


def intake_blocks(info, root, unit):
    """The profile, provenance and structure blocks of a frame read by `frame_intake`,
    and the missingness line of its data quality block."""
    prof, nested, struct = info["prof"], info["nested"], info["struct"]
    entries, kinds, support = info["entries"], info["kinds"], info["support"]
    paths = len(info["frames"][info["frame"]]["paths"])
    profile = [
        f"| frame | source files | {unit} | cols | constant columns | nested columns |",
        "|---|---|---|---|---|---|",
        para(
            f"| {info['frame']} | {paths} | {prof['total']} | {len(prof['cols'])} |",
            f"{', '.join(prof['constant']) or '-'} | {', '.join(nested) or '-'} |",
        ),
    ]
    provenance = [
        para(
            "The dataset is read in place from the Databricks Samples Volume;",
            "there is no Bronze table and no ECRMAP acquisition step.",
        ),
        (
            f"Files under `{root}`: {len(entries)}, "
            f"{sum(e['size'] for e in entries)} bytes "
            f"({ {k: len(v) for k, v in kinds.items()} })."
        ),
    ]
    if info["raw_lines"]:
        provenance += [
            "First raw lines:",
            *[f"  > {ln[:200]}" for ln in info["raw_lines"]],
        ]
    for name, lines in support.items():
        provenance.append(f"README-type file `{name}` (first lines):")
        provenance += [f"  > {ln[:160]}" for ln in lines[:25] if ln.strip()]
    if not support:
        provenance.append(
            "- No README / licence file in the directory: provenance and licence are "
            "not documented here (LIMITATION)."
        )
    structure = [
        f"- schema: `{struct['schema']}`",
        (
            f"- corrupt-record column present: {struct['corrupt_record']}; "
            f"nested columns: {nested or 'none'}."
        ),
        f"- column roles resolved: { {k: v for k, v in info['role'].items() if v} }.",
    ]
    missing = "Missingness (rate per column): " + ", ".join(
        f"{c}={prof['miss'][c] / prof['total'] if prof['total'] else 0:.4f}"
        for c in prof["cols"]
    )
    blocks = [
        ("Profile", "\n".join(profile)),
        ("Provenance / Source Evidence", "\n".join(provenance)),
        ("Structural Integrity", "\n".join(structure)),
    ]
    return blocks, missing


def print_support_files(kinds):
    """Print the README and licence texts found next to the data files; return them."""
    support = read_support_text(kinds)
    for name, lines in support.items():
        print("=" * 90, f"\n{name}")
        for ln in lines[:40]:
            print("  " + ln[:160])
    if not support:
        print("no README / licence file in the directory")
    return support


def select_frame(frames, preferred):
    """The preferred frame (or the first one), its data columns, and its schema."""
    frame = preferred if preferred in frames else next(iter(frames))
    df = frames[frame]["df"]
    data_cols = [c for c in df.columns if c != "__file"]
    print(f"frame={frame}  files={len(frames[frame]['paths'])}  columns={data_cols}")
    df.printSchema()
    return frame, df, data_cols


def structural_check(df, data_cols):
    """Nested columns and the corrupt-record column of a frame; (nested, summary)."""
    nested = [
        f.name
        for f in df.schema.fields
        if f.dataType.simpleString().startswith(("struct", "array", "map"))
    ]
    struct = {
        "corrupt_record": "_corrupt_record" in data_cols,
        "nested": nested,
        "schema": df.schema.simpleString(),
    }
    print(struct)
    return nested, struct


def rows_per_table_figure(profiles, filename):
    """The rows-per-table bar plot; the figure list for the findings export."""
    drawn = barplot(
        [(n, p["rows"]) for n, p in profiles.items()],
        "Rows per table",
        "table",
        ylabel="rows",
        rot=20,
        logy=True,
        filename=filename,
    )
    return [("Rows per table", filename)] if drawn else []


def link_integrity(child_df, child_col, parent_df, parent_col, child, parent):
    """Link check by joins, with no key set on the driver: child keys without a parent
    key and the rows they hold, parent keys never referenced, and the child rows per
    parent key."""
    ckey = qcol(child_col).cast("string")
    pkey = qcol(parent_col).cast("string")
    per_key = (
        child_df.where(ckey.isNotNull() & (F.trim(ckey) != ""))
        .groupBy(ckey.alias("k"))
        .count()
    )
    parents = (
        parent_df.where(pkey.isNotNull() & (F.trim(pkey) != ""))
        .select(pkey.alias("k"))
        .distinct()
        .withColumn("hit", F.lit(1))
    )
    joined = per_key.join(parents, "k", "left")
    orphan = F.col("hit").isNull()
    s = (
        joined.agg(
            F.count(F.lit(1)).alias("keys"),
            F.sum("count").alias("rows"),
            F.sum(F.when(orphan, 1).otherwise(0)).alias("orphan_keys"),
            F.sum(F.when(orphan, F.col("count")).otherwise(0)).alias("orphan_rows"),
            F.expr("percentile_approx(count, 0.5)").alias("p50"),
            F.expr("percentile_approx(count, 0.9)").alias("p90"),
            F.expr("percentile_approx(count, 0.99)").alias("p99"),
            F.max("count").alias("mx"),
        )
        .first()
        .asDict()
    )
    parent_keys = parents.count()
    referenced = int(s["keys"] or 0) - int(s["orphan_keys"] or 0)
    return {
        "child": child,
        "parent": parent,
        "child_rows": int(s["rows"] or 0),
        "child_keys": int(s["keys"] or 0),
        "orphan_keys": int(s["orphan_keys"] or 0),
        "orphan_rows": int(s["orphan_rows"] or 0),
        "parent_keys": parent_keys,
        "parent_keys_referenced_pct": (
            round(referenced / parent_keys * 100, 3) if parent_keys else None
        ),
        "rows_per_parent_p50": int(s["p50"] or 0),
        "rows_per_parent_p90": int(s["p90"] or 0),
        "rows_per_parent_p99": int(s["p99"] or 0),
        "max_fanout": int(s["mx"] or 0),
    }


def series_continuity(df, table, ts_col, entity_col="location_key"):
    """continuity_grid of a Gold series table for each source system and step (the
    `interval_seconds` column); label -> result."""
    results = {}
    pairs = df.select("source_system", "interval_seconds").distinct().collect()
    for pair in pairs:
        source, step = pair["source_system"], pair["interval_seconds"]
        if source is None or step is None:
            continue
        part = df.where(
            (F.col("source_system") == source) & (F.col("interval_seconds") == step)
        )
        results[f"{table} / {source} / {step} s"] = continuity_grid(
            part, ts_col, step, entity_col=entity_col
        )
    return results


def link_checks(catalog, checks):
    """link_integrity for each (child schema, child table, child column, parent schema,
    parent table, parent column); the list of results."""
    results = []
    for c_schema, c_table, c_col, p_schema, p_table, p_col in checks:
        results.append(
            link_integrity(
                spark.table(f"{catalog}.{c_schema}.{c_table}"),
                c_col,
                spark.table(f"{catalog}.{p_schema}.{p_table}"),
                p_col,
                f"{c_table}.{c_col}",
                f"{p_table}.{p_col}",
            )
        )
    return results


def rows_per_key(df, key_col):
    """Rows per value of a key column, for coverage_bias; null keys are left out."""
    grouped = df.where(F.col(key_col).isNotNull()).groupBy(key_col).count()
    return {row[key_col]: row["count"] for row in grouped.collect()}


def _table(header, rows):
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(str(c) for c in row) + " |" for row in rows]
    return "\n".join(lines)


def continuity_block(results):
    """Markdown of continuity_grid results: counts and rates only, no series key."""
    rows = []
    for label, r in results.items():
        per = list(r["per_entity"].values())
        below = sum(1 for v in per if (v["coverage_pct"] or 0) < 95)
        gap = max((v["longest_gap_steps"] for v in per), default=0)
        rows.append((label, len(per), r["coverage_min"], r["coverage_max"], below, gap))
    header = ("series", "series count", "coverage min %", "coverage max %")
    return _table(header + ("series below 95 %", "longest gap (steps)"), rows)


def spatial_block(results):
    """Markdown of spatial_validity results."""
    header = (
        "table",
        "with coordinates",
        "without",
        "at 0/0",
        "outside box",
        "swapped",
    )
    rows = [
        (
            label,
            r["present"],
            r["missing"],
            r["null_island"],
            r["outside_bbox"],
            r["looks_swapped"],
        )
        for label, r in results.items()
    ]
    return _table(header, rows)


def order_block(results):
    """Markdown of numeric_order_check results."""
    header = ("rule", "comparable rows", "violations", "violation %")
    rows = [
        (r["label"], r["comparable_rows"], r["violations"], r["violation_pct"])
        for r in results
    ]
    return _table(header, rows)


def overlap_block(results):
    """Markdown of cross_source_overlap results: lengths in days, no dates."""
    lines = []
    for label, r in results.items():
        window = r["common_window"]
        days = (
            (_dt.date.fromisoformat(window[1]) - _dt.date.fromisoformat(window[0])).days
            if window
            else None
        )
        lines.append(f"- {label}: common window {days} days")
        lines += [
            f"  - {pair}: {days} days" for pair, days in r["pairwise_days"].items()
        ]
    return "\n".join(lines)


def bias_block(results):
    """Markdown of coverage_bias results."""
    header = ("rows per", "groups", "empty", "top 10 % share", "max/min", "gini")
    rows = [
        (
            label,
            r.get("entities"),
            r.get("zero_coverage"),
            r.get("top10pct_share"),
            r.get("max_min_ratio"),
            r.get("gini"),
        )
        for label, r in results.items()
    ]
    return _table(header, rows)


def links_block(results):
    """Markdown of link_integrity results."""
    header = ("child", "parent", "child rows", "child keys", "orphan keys")
    header += ("orphan rows", "parent keys referenced %", "rows per parent p50/p90/p99")
    rows = [
        (
            f"`{r['child']}`",
            f"`{r['parent']}`",
            r["child_rows"],
            r["child_keys"],
            r["orphan_keys"],
            r["orphan_rows"],
            r["parent_keys_referenced_pct"],
            (
                f"{r['rows_per_parent_p50']}/{r['rows_per_parent_p90']}/"
                f"{r['rows_per_parent_p99']} (max {r['max_fanout']})"
            ),
        )
        for r in results
    ]
    return _table(header, rows)


# COMMAND ----------

# DBTITLE 1,EDA -- ML datasets -- limits and pure helpers
ML_CATALOG = "energy_commerce_retail_media"
ML_SHARED = "ml_datasets_shared"
ML_FIT_STATES = ("fitted", "frozen")
ML_COLUMN_BATCH = 100
ML_NEAR_CONSTANT = 0.999
ML_EDGE_PROBS = [0.01, 0.99]
ML_SHOWN = 10
ML_STEP_FACTOR = 1.5
ML_WIKIPEDIA_PREFIX = "wikipedia_lead_component_"


def batches(items, size=ML_COLUMN_BATCH):
    # Lists of at most `size` items: one wide aggregation per list, so that no
    # single query carries hundreds of expressions.
    items = list(items)
    return [items[i : i + size] for i in range(0, len(items), size)]


def is_number_type(dtype):
    return dtype == "boolean" or dtype in NUMERIC_DTYPES or dtype.startswith("decimal")


def ml_roles(rows):
    """{role: [columns]} of (column name, role) rows, in the order given."""
    roles = {}
    for name, role in rows:
        roles.setdefault(role, []).append(name)
    return roles


def ml_target_kind(dtype, low, high, distinct):
    """binary, numeric, text or other: from the column type and, for a number, its
    smallest and largest value and the number of distinct values."""
    if dtype == "boolean":
        return "binary"
    if dtype == "string":
        return "text"
    if not is_number_type(dtype):
        return "other"
    flag = low is not None and low >= 0 and high <= 1 and distinct <= 2
    return "binary" if flag else "numeric"


def date_gaps(dates):
    """For {partition: dates}: the number of dates, the usual step in days (the most
    frequent one), the steps missing (every gap wider than ML_STEP_FACTOR steps) and
    the longest gap in days."""
    out = {}
    for part, values in dates.items():
        days = sorted(set(values))
        diffs = [(b - a).days for a, b in _it.pairwise(days)]
        if not diffs:
            out[part] = {"dates": len(days), "step": None, "missing": 0, "longest": 0}
            continue
        counts = {}
        for d in diffs:
            counts[d] = counts.get(d, 0) + 1
        step = min(d for d, n in counts.items() if n == max(counts.values()))
        wide = [d for d in diffs if d > ML_STEP_FACTOR * step]
        out[part] = {
            "dates": len(days),
            "step": step,
            "missing": sum(round(d / step) - 1 for d in wide),
            "longest": max(diffs),
        }
    return out


# COMMAND ----------

# DBTITLE 1,EDA -- ML datasets -- target, shift, constant columns, association, gaps, groups


def ml_number(name):
    # A column as a double; a text that is not a number becomes null.
    return F.expr(f"try_cast(`{name}` AS DOUBLE)")


def _finite(x):
    return x is not None and not math.isnan(x)


def ml_target_stats(frame, target, kind):
    """Per partition: rows, labelled rows, mean (the positive rate of a flag),
    standard deviation and share of zero; the number of levels of a text target."""
    value = ml_number(target)
    if kind == "text":
        extra = [F.countDistinct(qcol(target)).alias("levels")]
        labelled = F.count(qcol(target))
    else:
        extra = [
            F.avg(value).alias("mean"),
            F.stddev_samp(value).alias("std"),
            F.avg((value == 0).cast("double")).alias("zero"),
        ]
        labelled = F.count(value)
    rows = (
        frame.groupBy("partition")
        .agg(F.count(F.lit(1)).alias("rows"), labelled.alias("labelled"), *extra)
        .collect()
    )
    return {r["partition"]: r.asDict() for r in rows}


def ml_text_levels(frame, target):
    """Text target: the share of the top level in train, and for validation and test
    the share of labelled rows whose level train does not have."""
    train = frame.where((F.col("partition") == "train") & qcol(target).isNotNull())
    levels = train.groupBy(qcol(target).alias("__level")).count()
    top = levels.agg(F.max("count"), F.sum("count")).first()
    out = {"top_share": round(top[0] / top[1], 4) if top[1] else None}
    for part in ("validation", "test"):
        rows = frame.where((F.col("partition") == part) & qcol(target).isNotNull())
        total = rows.count()
        unseen = rows.join(levels, qcol(target) == F.col("__level"), "left_anti")
        out[part] = round(unseen.count() / total, 4) if total else None
    return out


def ml_fold_balance(frame, target):
    """{fold: (rows, mean of the target)} of the train rows that have a fold."""
    rows = (
        frame.where((F.col("partition") == "train") & F.col("fold_id").isNotNull())
        .groupBy("fold_id")
        .agg(F.count(F.lit(1)).alias("rows"), F.avg(ml_number(target)).alias("mean"))
        .collect()
    )
    return {r["fold_id"]: (r["rows"], r["mean"]) for r in rows}


def ml_value_shares(train, cols):
    """{column: share of the most frequent value among the non-null train rows}."""
    out = {}
    for group in batches(cols):
        modes = train.agg(*[F.mode(qcol(c)).alias(c) for c in group]).first().asDict()
        known = {c: v for c, v in modes.items() if v is not None}
        if not known:
            continue
        shares = (
            train.agg(
                *[
                    F.avg((qcol(c) == F.lit(v)).cast("double")).alias(c)
                    for c, v in known.items()
                ]
            )
            .first()
            .asDict()
        )
        out.update({c: s for c, s in shares.items() if s is not None})
    return out


def ml_train_edges(train, cols):
    """{column: mean, standard deviation, 1st and 99th percentile} of the train rows."""
    out = {}
    for group in batches(cols):
        exprs = []
        for i, c in enumerate(group):
            v = qcol(c).cast("double")
            exprs += [
                F.avg(v).alias(f"m{i}"),
                F.stddev_samp(v).alias(f"s{i}"),
                F.percentile_approx(v, ML_EDGE_PROBS).alias(f"p{i}"),
            ]
        r = train.agg(*exprs).first().asDict()
        for i, c in enumerate(group):
            p = r[f"p{i}"] or [None, None]
            out[c] = {"mean": r[f"m{i}"], "std": r[f"s{i}"], "low": p[0], "high": p[1]}
    return out


def ml_feature_shift(frame, edges):
    """{column: {partition: (mean difference to train in train standard deviations,
    share of rows outside the train 1st to 99th percentile range)}} for validation
    and test."""
    later = frame.where(F.col("partition").isin("validation", "test"))
    usable = [
        c
        for c, e in edges.items()
        if _finite(e["std"]) and e["std"] > 0 and e["low"] is not None
    ]
    out = {c: {} for c in edges}
    for group in batches(usable):
        exprs = []
        for i, c in enumerate(group):
            v = qcol(c).cast("double")
            outside = ((v < edges[c]["low"]) | (v > edges[c]["high"])).cast("double")
            exprs += [
                F.avg(v).alias(f"m{i}"),
                F.avg(F.when(v.isNotNull(), outside)).alias(f"o{i}"),
            ]
        for r in later.groupBy("partition").agg(*exprs).collect():
            for i, c in enumerate(group):
                if r[f"m{i}"] is None or r[f"o{i}"] is None:
                    continue
                shift = (r[f"m{i}"] - edges[c]["mean"]) / edges[c]["std"]
                out[c][r["partition"]] = (round(shift, 3), round(r[f"o{i}"], 4))
    return out


def ml_target_association(train, cols, target):
    """{column: correlation with the target} of the train rows."""
    out = {}
    goal = ml_number(target)
    for group in batches(cols):
        exprs = [
            F.corr(qcol(c).cast("double"), goal).alias(f"c{i}")
            for i, c in enumerate(group)
        ]
        r = train.agg(*exprs).first().asDict()
        for i, c in enumerate(group):
            if _finite(r[f"c{i}"]):
                out[c] = round(r[f"c{i}"], 4)
    return out


def ml_date_gaps(frame, time_col):
    """date_gaps of the days that each partition holds."""
    rows = (
        frame.select("partition", F.to_date(qcol(time_col)).alias("d"))
        .where(F.col("d").isNotNull())
        .distinct()
        .collect()
    )
    dates = {}
    for r in rows:
        dates.setdefault(r["partition"], []).append(r["d"])
    return date_gaps(dates)


def ml_group_sizes(frame):
    """Per partition: groups, rows, rows per group (median, 99th percentile, largest)
    and the share of the rows that the largest group holds."""
    sizes = (
        frame.where(F.col("group_key").isNotNull())
        .groupBy("partition", "group_key")
        .count()
    )
    rows = (
        sizes.groupBy("partition")
        .agg(
            F.count(F.lit(1)).alias("groups"),
            F.sum("count").alias("rows"),
            F.max("count").alias("largest"),
            F.percentile_approx("count", [0.5, 0.99]).alias("p"),
        )
        .collect()
    )
    return {
        r["partition"]: {
            "groups": r["groups"],
            "rows": r["rows"],
            "median": r["p"][0],
            "p99": r["p"][1],
            "largest": r["largest"],
            "top_share": round(r["largest"] / r["rows"], 4),
        }
        for r in rows
    }


def ml_wikipedia_profile(frame, cols, target, kind):
    """The Wikipedia lead columns of a gene dataset: per partition the rows and the
    share of rows with a lead, the train column with the highest correlation with
    the target, and the largest mean shift of any column from train."""
    lead = F.expr(" OR ".join(f"`{c}` IS NOT NULL" for c in cols))
    rows = (
        frame.groupBy("partition")
        .agg(
            F.count(F.lit(1)).alias("rows"),
            F.avg(lead.cast("double")).alias("lead"),
        )
        .collect()
    )
    train = frame.where(F.col("partition") == "train")
    shifts = ml_feature_shift(frame, ml_train_edges(train, cols))
    largest = [abs(s) for parts in shifts.values() for s, _outside in parts.values()]
    out = {
        "columns": len(cols),
        "partitions": {r["partition"]: (r["rows"], r["lead"]) for r in rows},
        "shift": max(largest) if largest else None,
        "correlation": None,
    }
    if target and kind in ("binary", "numeric"):
        found = ml_target_association(train, cols, target)
        if found:
            out["correlation"] = max(found.items(), key=lambda kv: abs(kv[1]))
    return out


# COMMAND ----------

# DBTITLE 1,EDA -- ML datasets -- the profile of one dataset


def ml_profile_dataset(frame, roles):
    """The ML EDA results of one dataset frame: target by partition and fold, train
    columns with one dominant value, shift of the numeric features, correlation with
    the target, redundant feature pairs, gaps of the time axis and group sizes.
    `roles` is {role: [columns]} of the feature contract."""
    dtypes = dict(frame.dtypes)
    targets = [c for c in roles.get("target", []) if c in dtypes]
    target = targets[0] if targets else None
    features = [c for c in roles.get("feature", []) if c in dtypes]
    numbers = [c for c in features if is_number_type(dtypes[c])]
    train = frame.where(F.col("partition") == "train")
    out = {"target": target, "kind": None, "features": len(features)}
    out["numbers"] = len(numbers)
    if target:
        low = high = distinct = None
        if is_number_type(dtypes[target]) and dtypes[target] != "boolean":
            value = ml_number(target)
            low, high, distinct = train.agg(
                F.min(value), F.max(value), F.approx_count_distinct(value)
            ).first()
        kind = ml_target_kind(dtypes[target], low, high, distinct)
        out["kind"] = kind
        if kind != "other":
            out["partitions"] = ml_target_stats(frame, target, kind)
        if kind == "text":
            out["levels"] = ml_text_levels(frame, target)
        if kind in ("binary", "numeric"):
            out["folds"] = ml_fold_balance(frame, target)
    if features:
        shares = ml_value_shares(train, features)
        out["dominant"] = {c: s for c, s in shares.items() if s >= ML_NEAR_CONSTANT}
    if numbers:
        edges = ml_train_edges(train, numbers)
        out["shift"] = ml_feature_shift(frame, edges)
    checked = numbers[:PAIR_COLUMNS]
    if numbers and out["kind"] in ("binary", "numeric"):
        found = ml_target_association(train, numbers, target)
        ranked = sorted(found.items(), key=lambda kv: -abs(kv[1]))
        out["association"] = ranked[:ML_SHOWN]
        out["above_limit"] = sum(1 for _c, r in ranked if abs(r) >= LEAK_CORRELATION)
        checked = [c for c, _r in ranked[:PAIR_COLUMNS]]
    out["checked"] = len(checked)
    out["pairs"] = pair_correlations(train, checked) if checked else []
    times = sorted(c for c in roles.get("time", []) if c in dtypes)
    time_type = dtypes[times[0]] if times else ""
    if time_type in ("date", "string") or time_type.startswith("timestamp"):
        out["gaps"] = ml_date_gaps(frame, times[0])
    if "group_key" in dtypes:
        out["groups"] = ml_group_sizes(frame)
    lead_cols = [
        c
        for c in dtypes
        if c.startswith(ML_WIKIPEDIA_PREFIX)
        and c[len(ML_WIKIPEDIA_PREFIX) :].isdigit()
        and is_number_type(dtypes[c])
    ]
    if lead_cols:
        out["wikipedia"] = ml_wikipedia_profile(frame, lead_cols, target, out["kind"])
    return out


# COMMAND ----------

# DBTITLE 1,EDA -- ML datasets -- findings blocks and the run of one ecosystem


def _worst_shifts(shift):
    # Per column the partition with the largest shift, then the columns with the
    # largest shifts.
    worst = {
        c: max(parts.items(), key=lambda kv: abs(kv[1][0]))
        for c, parts in shift.items()
        if parts
    }
    ranked = sorted(worst.items(), key=lambda kv: -abs(kv[1][1][0]))
    return [(c, part, s, o) for c, (part, (s, o)) in ranked[:ML_SHOWN]]


def ml_eda_blocks(results):
    """The findings blocks of {dataset: ml_profile_dataset result}: counts, rates
    and column names only."""
    rows = {k: [] for k in ("target", "text", "folds", "shift", "dominant")}
    rows.update({k: [] for k in ("association", "pairs", "gaps", "groups")})
    rows.update({k: [] for k in ("lead_rows", "lead_effect")})
    skipped = []
    for ds, r in results.items():
        if r["target"] is None or r["kind"] == "other":
            skipped.append(ds)
        for part, p in sorted(r.get("partitions", {}).items()):
            rows["target"].append(
                (ds, r["kind"], part, p["rows"], p["labelled"])
                + tuple(fmt_num(p.get(k)) for k in ("mean", "std", "zero", "levels"))
            )
        if "levels" in r:
            lv = r["levels"]
            rows["text"].append((ds, lv["top_share"], lv["validation"], lv["test"]))
        folds = r.get("folds", {})
        if folds:
            counts = [n for n, _m in folds.values()]
            means = [m for _n, m in folds.values() if m is not None]
            lowest = fmt_num(min(means)) if means else "-"
            highest = fmt_num(max(means)) if means else "-"
            rows["folds"].append(
                (ds, len(folds), min(counts), max(counts), lowest, highest)
            )
        for c, part, s, o in _worst_shifts(r.get("shift", {})):
            rows["shift"].append((ds, f"`{c}`", part, s, o))
        dom = r.get("dominant", {})
        names = ", ".join(f"`{c}`" for c in sorted(dom)[:ML_SHOWN])
        rows["dominant"].append((ds, r["features"], len(dom), names))
        if "association" in r:
            top = ", ".join(f"`{c}` {x}" for c, x in r["association"])
            rows["association"].append((ds, r["numbers"], r["above_limit"], top))
        pairs = ", ".join(f"`{a}` / `{b}` {x}" for a, b, x in r["pairs"][:3])
        rows["pairs"].append((ds, r["checked"], len(r["pairs"]), pairs))
        for part, g in sorted(r.get("gaps", {}).items()):
            rows["gaps"].append(
                (ds, part, g["dates"], g["step"], g["missing"], g["longest"])
            )
        for part, g in sorted(r.get("groups", {}).items()):
            rows["groups"].append(
                (ds, part, g["groups"], g["rows"], g["median"], g["p99"])
                + (g["largest"], g["top_share"])
            )
        lead = r.get("wikipedia")
        if lead:
            for part, (n, share) in sorted(lead["partitions"].items()):
                rows["lead_rows"].append((ds, part, n, fmt_num(share)))
            top = lead["correlation"]
            name, value = (f"`{top[0]}`", top[1]) if top else ("-", None)
            rows["lead_effect"].append(
                (ds, lead["columns"], name, fmt_num(value), fmt_num(lead["shift"]))
            )
    headers = {
        "target": ("dataset", "target kind", "partition", "rows", "labelled")
        + ("mean or positive rate", "standard deviation", "share zero", "levels"),
        "text": ("dataset", "top level share in train")
        + ("validation rows with a new level", "test rows with a new level"),
        "folds": ("dataset", "train folds", "rows per fold min", "rows per fold max")
        + ("target mean min", "target mean max"),
        "shift": ("dataset", "feature", "partition", "mean shift in train deviations")
        + ("share outside the train 1 to 99 percent range",),
        "dominant": ("dataset", "features", "with a value in 99.9 percent of rows")
        + ("first columns",),
        "association": (
            "dataset",
            "numeric features",
            f"at or above {LEAK_CORRELATION}",
        )
        + ("ten highest correlations with the target",),
        "pairs": ("dataset", "columns checked", f"pairs at or above {LEAK_CORRELATION}")
        + ("first pairs",),
        "gaps": ("dataset", "partition", "days", "usual step in days")
        + ("steps missing", "longest gap in days"),
        "groups": ("dataset", "partition", "groups", "rows", "rows per group median")
        + ("rows per group 99th percentile", "largest group", "largest group share"),
        "lead_rows": ("dataset", "partition", "rows", "share of rows with a lead"),
        "lead_effect": ("dataset", "lead columns", "highest correlation (train)")
        + ("correlation", "largest mean shift in train deviations"),
    }
    titles = {
        "target": "Target by partition",
        "text": "Text targets: levels",
        "folds": "Target by train fold",
        "shift": "Feature shift from train (ten largest per dataset)",
        "dominant": "Features with one dominant value in train",
        "association": "Correlation of numeric features with the target (train)",
        "pairs": "Redundant feature pairs (train)",
        "gaps": "Gaps of the time axis inside each partition (day level)",
        "groups": "Group sizes per partition",
        "lead_rows": "Wikipedia lead components: rows with a lead",
        "lead_effect": "Wikipedia lead components: correlation and shift",
    }
    blocks = [(titles[k], md_table(headers[k], rows[k])) for k in titles if rows[k]]
    contaminated = [f"{r[0]}: {r[2]}" for r in rows["association"] if r[2]]
    gapped = sorted({r[0] for r in rows["gaps"] if r[4]})
    unstable, lagged, misaligned = [], [], []
    for ds, r in results.items():
        means = [
            p["mean"]
            for p in r.get("partitions", {}).values()
            if p.get("mean") is not None
        ]
        fold_means = [m for _n, m in r.get("folds", {}).values() if m is not None]
        spread = max(means) - min(means) if len(means) > 1 else None
        fold_spread = max(fold_means) - min(fold_means) if len(fold_means) > 1 else None
        if spread or fold_spread:
            unstable.append(
                f"{ds}: between partitions {fmt_num(spread)},"
                f" between train folds {fmt_num(fold_spread)}"
            )
        target = r.get("target")
        if target and marked_columns([target], LATER_EVENT_WORDS):
            lagged.append(f"{ds}: `{target}`")
        moved = sum(
            1
            for by_partition in r.get("shift", {}).values()
            for shift, _outside in by_partition.values()
            if shift is not None and abs(shift) >= 1
        )
        misaligned.append(f"{ds}: {moved}")
    ready = [
        (
            "Class / label instability",
            "the target mean moves by: " + ("; ".join(unstable) or "nothing"),
        ),
        (
            "Label availability lag",
            "the lag itself is not measured here; targets named after a later event: "
            + ("; ".join(lagged) or "none"),
        ),
        (
            "Target / feature temporal misalignment",
            "feature and partition pairs whose mean moves by one train deviation or "
            "more from train, per dataset: " + ("; ".join(misaligned) or "none"),
        ),
        (
            "Target contamination",
            f"numeric features at or above {LEAK_CORRELATION} with the target (train): "
            + ("; ".join(contaminated) or "none"),
        ),
        (
            "Temporal / post-event leakage",
            f"datasets with missing steps inside a partition: {gapped or 'none'}",
        ),
        (
            "Sample-vs-full divergence",
            "every count and rate is read from the whole dataset; no sample is used.",
        ),
    ]
    blocks.append(("ML-Readiness Evidence", ml_readiness_block(ready)))
    if skipped:
        blocks.append(("Datasets without a readable target", ", ".join(skipped)))
    return blocks


def run_ml_eda(eco):
    """The ML EDA of every fitted dataset of one ecosystem, written to
    `src/schemas/profiling/ml.md` under the key of the ecosystem."""
    manifest = (
        spark.table(f"{ML_CATALOG}.{ML_SHARED}.dataset_manifest")
        .where((F.col("ecosystem") == eco) & F.col("status").isin(*ML_FIT_STATES))
        .collect()
    )
    contract = {}
    for r in (
        spark.table(f"{ML_CATALOG}.{ML_SHARED}.feature_contract")
        .where(F.col("ecosystem") == eco)
        .select("dataset_id", "column_name", "role")
        .collect()
    ):
        contract.setdefault(r["dataset_id"], []).append((r["column_name"], r["role"]))
    results = {}
    for row in sorted(manifest, key=lambda r: r["dataset_id"]):
        ds = row["dataset_id"]
        frame = spark.table(f"{ML_CATALOG}.{eco}_ml_datasets.dataset_{row['family']}")
        frame = frame.where(F.col("dataset_id") == ds)
        results[ds] = ml_profile_dataset(frame, ml_roles(sorted(contract.get(ds, []))))
        r = results[ds]
        print(
            f"{eco}/{ds}: target={r['target']} kind={r['kind']} "
            f"features={r['features']} dominant={len(r.get('dominant', {}))} "
            f"pairs={len(r['pairs'])}"
        )
    write_profiling("ml", eco, f"ML datasets -- {eco}", ml_eda_blocks(results))
    return results


# COMMAND ----------

# DBTITLE 1,Bronze -- Configuration
LANDING_SCHEMA = "bronze"
LANDING_VOLUME = "landing"
BRONZE_VOLUME = "datasets"  # Bronze = zstd Parquet folders: <ecosystem>/<table>/<part>/
BRONZE_ECOSYSTEMS = ("energy", "commerce", "genomics", "literature", "logistics")
MERGES_PATH = "src/schemas/mappings/bronze_merges.yml"

# The standard gate reports duplicate rows only up to this many rows.
GATE_DUPLICATE_ROW_LIMIT = 50_000_000
GATE_DATE_COLUMN = re.compile(
    r"(^|_)(date|datum|time|timestamp|year|day|month|snapshot)($|_)", re.IGNORECASE
)
GATE_DATE_TYPES = ("string", "date", "timestamp", "int", "bigint")

# Characters Delta rejects in a column name.
ILLEGAL_COLUMN_CHARS = re.compile(r"[ ,;{}()\[\]\n\t=.]")

# COMMAND ----------

# DBTITLE 1,Bronze -- Landing Volume helpers


def landing_root() -> str:
    return f"/Volumes/{CATALOG}/{LANDING_SCHEMA}/{LANDING_VOLUME}"


def list_files(path: str) -> list[str]:
    """Every file under a folder, sub-folders included."""
    found: list[str] = []
    for item in dbutils.fs.ls(path):
        if item.isDir():
            found.extend(list_files(item.path))
        else:
            found.append(item.path)
    return found


def remove_files(paths: list[str]) -> None:
    for path in paths:
        dbutils.fs.rm(path)


def landing_files() -> list[str]:
    """Every file under the landing root, in any folder. A file name that
    appears twice stops the run (the copy would load twice)."""
    paths = list_files(landing_root())
    names: dict[str, list[str]] = {}
    for path in paths:
        names.setdefault(path.rsplit("/", 1)[-1], []).append(path)
    repeated = {name: found for name, found in names.items() if len(found) > 1}
    if repeated:
        raise RuntimeError(f"FAIL  a file name is in several folders: {repeated}")
    return paths


def claim_files(plan: dict[str, dict[str, list[str]]], seen: set[str]) -> None:
    """Fail when one file matches two sources; report how many landing files
    match no dataset of this notebook."""
    owners: dict[str, list[str]] = {}
    for source, datasets in plan.items():
        for path in {p for files in datasets.values() for p in files}:
            owners.setdefault(path, []).append(source)
    shared = {path: sources for path, sources in owners.items() if len(sources) > 1}
    if shared:
        raise RuntimeError(f"FAIL  a file matches several sources: {shared}")
    unclaimed = sorted(path for path in seen if path not in owners)
    if unclaimed:
        print(f"WARN  {len(unclaimed)} landing file(s) this notebook does not load")


def remove_empty_folders(path: str | None = None) -> None:
    """Remove every folder under the landing root that holds no file."""
    is_root = path is None
    path = path or landing_root()
    for item in dbutils.fs.ls(path):
        if item.isDir():
            remove_empty_folders(item.path)
    if not is_root and not dbutils.fs.ls(path):
        dbutils.fs.rm(path, recurse=True)
        print(f"REMOVED    empty folder {path}")


def remove_loaded(paths: list[str]) -> None:
    """Remove the loaded files, then the folders left empty."""
    remove_files(paths)
    remove_empty_folders()


# COMMAND ----------

# DBTITLE 1,Bronze -- Volume folders and reads
_bronze_tables: dict[str, str] | None = None  # table -> ecosystem, listed once


def bronze_root() -> str:
    return f"/Volumes/{CATALOG}/{LANDING_SCHEMA}/{BRONZE_VOLUME}"


def bronze_folder(
    ecosystem: str, table: str, part: str | None = None, staging: bool = False
) -> str:
    """Folder of a table, or of one part of it (a month, a city, a snapshot)."""
    root = f"{bronze_root()}/_staging" if staging else bronze_root()
    path = f"{root}/{ecosystem}/{table}"
    return f"{path}/{part}" if part else path


def sub_folders(path: str) -> dict[str, str]:
    """name -> path of every folder directly under `path`."""
    return {
        item.name.rstrip("/"): item.path for item in dbutils.fs.ls(path) if item.isDir()
    }


def bronze_tables() -> dict[str, str]:
    """Every table folder of the Bronze volume with its ecosystem."""
    global _bronze_tables
    if _bronze_tables is None:
        _bronze_tables = {}
        present = sub_folders(bronze_root())
        for ecosystem in BRONZE_ECOSYSTEMS:
            if ecosystem in present:
                for table in sub_folders(present[ecosystem]):
                    _bronze_tables[table] = ecosystem
    return _bronze_tables


def bronze_ecosystem(table: str) -> str:
    ecosystem = bronze_tables().get(table)
    if ecosystem is None:
        raise KeyError(f"{table!r} has no folder in {bronze_root()}")
    return ecosystem


def read_bronze_folder(*paths: str) -> DataFrame:
    """Every Parquet file under the folders. Part folders are plain folders: a file
    in one is read like a file in the table folder, and no type is taken from a
    folder name."""
    return (
        spark.read.option("recursiveFileLookup", "true")
        .option("mergeSchema", "true")
        .parquet(*paths)
    )


# COMMAND ----------

# DBTITLE 1,Bronze -- Merge list


def load_merges() -> list[dict]:
    """The merged Bronze tables of `bronze_merges.yml`."""
    with open(os.path.join(repo_root(), MERGES_PATH), encoding="utf-8") as fh:
        return yaml.safe_load(fh)["merges"]


def load_groups(schema: str) -> dict[str, tuple[str, str | None, str]]:
    """Staged dataset table -> (merged table, discriminator, value) for the
    merges that a loader builds from the landing files."""
    return {
        part: (m["table"], m["discriminator"], value)
        for m in load_merges()
        if m["schema"] == schema and m.get("at_load")
        for value, part in m["parts"].items()
    }


# COMMAND ----------

# DBTITLE 1,Bronze -- Table helpers


def sanitize_columns(df):
    """Replace the characters Delta rejects in a column name; values stay."""
    renames: dict[str, str] = {}
    for name in df.columns:
        clean = re.sub(r"_+", "_", ILLEGAL_COLUMN_CHARS.sub("_", name)).strip("_")
        if clean != name:
            renames[name] = clean
    final = [renames.get(name, name) for name in df.columns]
    if len(set(final)) != len(final):
        raise RuntimeError(f"column sanitization would collide: {final}")
    for old, new in renames.items():
        df = df.withColumnRenamed(old, new)
    return df, renames


def stage_parquet(df, staged: str, final: str, expected_rows, keys=()) -> int:
    """Write the frame as zstd Parquet to the staging folder and return its rows;
    fail when they are not `expected_rows`."""
    dbutils.fs.rm(staged, True)
    writer = df.write.mode("overwrite").option("compression", "zstd")
    (writer.partitionBy(*keys) if keys else writer).parquet(staged)
    rows = read_bronze_folder(staged).count()
    if expected_rows is not None and rows != expected_rows:
        message = f"{rows} rows written, {expected_rows} read; {final} unchanged"
        raise RuntimeError(message)
    return rows


def write_bronze(
    df,
    ecosystem: str,
    table: str,
    part: str | None = None,
    expected_rows: int | None = None,
) -> int:
    """Write the frame as zstd Parquet to the folder of a table, or of one part of it,
    and return the row count. The files go to a staging folder first. The folder of
    the table (or part) is replaced only when the staged rows are above zero and
    equal `expected_rows`; a repeat load replaces the same folder, never adds."""
    final = bronze_folder(ecosystem, table, part)
    staged = bronze_folder(ecosystem, table, part, staging=True)
    rows = stage_parquet(df, staged, final, expected_rows)
    if not rows:
        raise RuntimeError(f"{table}: zero rows written; {final} is unchanged")
    dbutils.fs.rm(final, True)
    dbutils.fs.mkdirs(final.rsplit("/", 1)[0])
    dbutils.fs.mv(staged, final, True)
    if _bronze_tables is not None:
        _bronze_tables[table] = ecosystem
    return rows


def loaded_files(folder: str) -> dict[str, list[str]]:
    """Source file name -> the folders that hold its rows, under an existing folder
    (`.../load_file=<name>/`, written by `write_bronze_files`)."""
    found: dict[str, list[str]] = {}
    for item in dbutils.fs.ls(folder):
        if not item.isDir():
            continue
        name = item.name.rstrip("/")
        if name.startswith("load_file="):
            found.setdefault(unquote(name.partition("=")[2]), []).append(item.path)
        else:
            for file_name, paths in loaded_files(item.path).items():
                found.setdefault(file_name, []).extend(paths)
    return found


def bronze_files(ecosystem: str, table: str, part: str | None = None) -> dict:
    """`loaded_files` of a table or one part of it; empty when there is no folder.
    A folder with an entry was written by the loader."""
    if table not in bronze_tables():
        return {}
    if part and part not in sub_folders(bronze_folder(ecosystem, table)):
        return {}
    return loaded_files(bronze_folder(ecosystem, table, part))


def with_file_name(df, name: str = "__file"):
    """Add the name of the file of each row."""
    return df.select("*", F.col("_metadata.file_name").alias(name))


def write_bronze_files(
    df,
    ecosystem: str,
    table: str,
    expected_rows: int,
    stale: frozenset = frozenset(),
) -> list[tuple[str, int]]:
    """Add or replace by source file name. `df` has the column `load_file` and, for
    a table with part folders, `part_dir`. The rows of each file go to their own
    folder `<table>[/<part>]/load_file=<name>/`: a new name is added, a known name
    is replaced, other names stay, `stale` names are removed. Loose files in a
    written folder (the earlier layout) are removed, so no row is there twice.
    Returns (folder, rows now in it)."""
    final = bronze_folder(ecosystem, table)
    staged = bronze_folder(ecosystem, table, staging=True)
    keys = [c for c in ("part_dir", "load_file") if c in df.columns]
    stage_parquet(df, staged, final, expected_rows, keys)

    def folders(path: str, prefix: str) -> list[tuple[str, str]]:
        return [
            (unquote(name.partition("=")[2]), found)
            for name, found in sub_folders(path).items()
            if name.startswith(prefix)
        ]

    parts = folders(staged, "part_dir=") if "part_dir" in keys else [(None, staged)]
    moves = [
        (part, name, path)
        for part, part_path in parts
        for name, path in folders(part_path, "load_file=")
    ]
    old = bronze_files(ecosystem, table)
    for name in {name for _, name, _ in moves} | set(stale):
        for path in old.get(name, []):
            dbutils.fs.rm(path, True)
    written = []
    for part in dict.fromkeys(part for part, _, _ in moves):
        target = bronze_folder(ecosystem, table, part)
        dbutils.fs.mkdirs(target)
        for item in dbutils.fs.ls(target):
            if not item.isDir():
                dbutils.fs.rm(item.path)
        written.append(target)
    for part, name, path in moves:
        target = bronze_folder(ecosystem, table, part)
        dbutils.fs.mv(path, f"{target}/load_file={name}", True)
    dbutils.fs.rm(staged, True)
    if _bronze_tables is not None:
        _bronze_tables[table] = ecosystem
    if len(written) < 2:
        return [(folder, read_bronze_folder(folder).count()) for folder in written]
    # many part folders: one job counts the files of all, not one job per folder
    per_file = (
        read_bronze_folder(*written)
        .groupBy(F.col("_metadata.file_path").alias("file"))
        .count()
        .collect()
    )
    files = [(unquote(row["file"]), row["count"]) for row in per_file]
    return [
        (folder, sum(n for name, n in files if f"{folder}/" in name))
        for folder in written
    ]


def bronze_gate(path: str, source_rows: int | None = None) -> dict:
    """The standard gate over one written folder, whole folder and no sample: row
    count against the source count, date range, null rate per column, duplicate rows
    (up to GATE_DUPLICATE_ROW_LIMIT rows). `error` is set for zero rows, a row count
    that differs from the source, or a `_corrupt_record` value."""
    df = read_bronze_folder(path)
    columns = df.columns
    dates = [
        f.name
        for f in df.schema.fields
        if GATE_DATE_COLUMN.search(f.name)
        and f.dataType.simpleString() in GATE_DATE_TYPES
    ][:3]
    aggregates = [F.count(F.lit(1))]
    aggregates += [F.sum(F.col(f"`{c}`").isNull().cast("long")) for c in columns]
    for c in dates:
        aggregates += [F.min(F.col(f"`{c}`")), F.max(F.col(f"`{c}`"))]
    row = df.agg(*aggregates).first()
    rows = row[0]
    nulls = {
        c: (row[1 + i] or 0) / rows if rows else None for i, c in enumerate(columns)
    }
    start = 1 + len(columns)
    ranges = {
        c: (row[start + 2 * i], row[start + 2 * i + 1]) for i, c in enumerate(dates)
    }
    duplicates = None
    if rows and rows <= GATE_DUPLICATE_ROW_LIMIT:
        duplicates = rows - df.distinct().count()
    error = None
    if not rows:
        error = "zero rows"
    elif source_rows is not None and rows != source_rows:
        error = f"{rows} rows in the folder, {source_rows} in the source"
    elif "_corrupt_record" in columns and nulls["_corrupt_record"] < 1:
        error = "malformed records in `_corrupt_record`"
    return {
        "rows": rows,
        "nulls": nulls,
        "dates": ranges,
        "duplicates": duplicates,
        "error": error,
    }


def gate_line(gate: dict) -> str:
    """One line for the log: rows, duplicate rows, date ranges, all-null columns."""
    empty = [c for c, rate in gate["nulls"].items() if rate == 1]
    dates = ", ".join(f"{c} {lo} to {hi}" for c, (lo, hi) in gate["dates"].items())
    return (
        f"{gate['rows']} rows, duplicate rows {gate['duplicates']}, "
        f"dates [{dates or 'none'}], {len(empty)} all-null column(s)"
    )


def print_summary(title: str, results: list[dict]) -> None:
    passed = sum(1 for r in results if r["validated"])
    print("=" * 70)
    print(title)
    print("=" * 70)
    for r in results:
        print(
            f"{r['table']:<60} files={r['files']:<4} rows={r['rows']!s:<11} "
            f"{'PASS' if r['validated'] else 'FAIL'}"
        )
        if r["error"]:
            print(f"    {r['error']}")
    print("-" * 70)
    print(f"Tables loaded and validated: {passed}/{len(results)}")
    print("=" * 70)
