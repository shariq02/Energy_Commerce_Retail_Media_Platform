# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # ML LIBRARY
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** September 2026
# MAGIC
# MAGIC **Purpose:** the reusable ML-dataset plumbing, the build of a dataset, the post-
# MAGIC build inspection and the zone-weather computations, pulled into every ML notebook
# MAGIC with `%run ../_ml_lib` (the path follows the folder of the notebook). Definitions
# MAGIC only; the one read at import is the dataset spec file. The caller owns `spark`.
# MAGIC
# MAGIC Covers the spec file, family dataset tables, date lags, causal gap fill, fitted
# MAGIC imputers, split rules, registry tables and the hard-fail gate. The build of a
# MAGIC dataset: check the spec against the frames, write the assembled rows with their
# MAGIC partition columns once, declare the contract, store the partition manifest, drop
# MAGIC columns by the null rule, fit the imputers of the final fit and of every fold on the
# MAGIC training rows only, apply the final fit, record the fitted parameters and write the
# MAGIC final rows. A run builds only the datasets that are out of date: the manifest holds
# MAGIC the build fingerprint of each dataset (`build_fingerprint`, `stale_datasets`).
# MAGIC The inspection of a built table (`inspect_ml_table`,
# MAGIC `write_ml_findings`) with the label-proxy checks. The cell, unit-weight and zone-day
# MAGIC computations of the zone weather (ERA5 wind cells and DWD radiation stations). Gold
# MAGIC is read, never changed.

# COMMAND ----------

# DBTITLE 1,Common library
# MAGIC %run ../_common

# COMMAND ----------

# DBTITLE 1,Imports
import copy as _copy
import datetime as _dt
import hashlib as _hashlib
import json as _json
import re as _re

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# DBTITLE 1,Spec defaults


def apply_defaults(
    entries: dict,
    defaults: dict,
    *,
    merged_keys: tuple = (),
    skip: str | None = None,
) -> None:
    """Put the default keys under each entry of a spec file; the entry's own value wins.
    A key in `merged_keys` holds a dict that merges one level. An entry with a true
    value under the key `skip` gets nothing."""
    for entry in entries.values():
        if skip and entry.get(skip):
            continue
        for key, value in defaults.items():
            if key in merged_keys and key in entry:
                entry[key] = {**value, **entry[key]}
            else:
                entry.setdefault(key, _copy.deepcopy(value))


# COMMAND ----------

# DBTITLE 1,Configuration constants
ML_STAGE = "ml"
ML_SCHEMAS = {
    "energy": "energy_ml_datasets",
    "commerce": "commerce_ml_datasets",
    "genomics": "genomics_ml_datasets",
    "logistics": "logistics_ml_datasets",
    "literature": "literature_ml_datasets",
}
ML_SHARED_SCHEMA = "ml_datasets_shared"
ML_SHARED_TABLES = (
    "dataset_manifest",
    "partition_manifest",
    "null_class_registry",
    "imputer_parameters",
    "mask_specification",
    "feature_contract",
    "gate_results",
)
ML_SPEC = load_yaml("src/schemas/mappings/ml_datasets.yml")
_SPEC_DEFAULTS = ML_SPEC.pop("defaults")
apply_defaults(ML_SPEC["datasets"], _SPEC_DEFAULTS["dataset"])
apply_defaults(
    ML_SPEC["datasets"],
    _SPEC_DEFAULTS["built_dataset"],
    merged_keys=("fit",),
    skip="registered_only",
)
ECOSYSTEM_COLUMN = "ecosystem"
SCHEMA_OBJECT_QUOTA = 100
SCHEMA_OBJECT_WARN = 80
SCHEMA_OBJECT_STOP = 95
DATASET_VERSION = "v1"
# Raise it in the change that alters what the build writes into a dataset (the fit,
# the null rule, the split, the contract). Every build fingerprint holds it, so the
# next run builds all datasets again; a test names the functions that decide it.
BUILD_LOGIC_VERSION = 1
# `REBUILD = (REBUILD_ALL,)` in a build notebook builds all of its datasets
REBUILD_ALL = "all"
SPLIT_VERSION = "s1"
NULL_DROP_THRESHOLD = 0.95
CATEGORY_MIN_COUNT = 20
CATEGORY_MAX_LEVELS = 2000
PARTITION_COLUMNS = ("partition", "fold_id", "group_key", "diagnostic_group")
FIT_KEYS = ("group_cols", "fold_mode", "calendar_key", "date_col", "impute")
MIN_REALISED_LAG_DAYS = 2
PROJECT_TIMEZONE = "Europe/Berlin"

# Null classes: structural, declared gap, missing static attribute, absent by
# definition, pipeline defect, target or label.
NULL_CLASSES = ("A", "B", "C", "D", "E", "F")

# Columns that are entirely null in Gold (pipeline defects); never an input.
CLASS_E_COLUMNS = (
    "realised_value",
    "realised_window_coverage",
    "forecast_issue_timestamp",
)

# Upper bound in hours for a causal gap fill; the final limits come from the gap
# limit evaluation and are stored as rows of imputer_parameters (dataset gap_limits).
GAP_LIMIT_CAPS_HOURS = {
    "air_temperature": 3,
    "dew_point_temperature": 3,
    "relative_humidity": 3,
    "pressure_station": 3,
    "pressure_sea_level": 3,
    "wind_speed": 2,
    "wind_direction": 1,
    "cloud_cover": 2,
    "visibility": 2,
    "soil_temperature": 6,
    "smard_quarter_hour": 1,
}
# Never filled: precipitation, radiation, sunshine duration, gusts, present
# weather codes and Honda increments.
NEVER_FILLED = (
    "precipitation",
    "global_radiation",
    "diffuse_radiation",
    "longwave_radiation",
    "sunshine_duration",
    "wind_gust",
    "present_weather",
    "honda_increment",
)

# Split calendars: (start, end) per partition; end None means open. All values come
# from the spec file. `dataset_calendars` holds calendars that one dataset owns: only
# that dataset hashes them into its build fingerprint (`build_fingerprint`), so a
# change there rebuilds no other dataset. The block `calendars` is hashed by all.
_DATASET_CALENDARS = ML_SPEC.get("dataset_calendars", {})
_ALL_CALENDARS = {**ML_SPEC["calendars"], **_DATASET_CALENDARS}
SPLIT_CALENDARS = {
    key: {part: tuple(cal[part]) for part in ("train", "validation", "test")}
    for key, cal in _ALL_CALENDARS.items()
}
# Embargo in days between partitions: label horizon plus the realised lag.
EMBARGO_DAYS = {key: cal["embargo_days"] for key, cal in _ALL_CALENDARS.items()}
# Rolling-origin validation blocks inside the training partition.
ROLLING_BLOCKS = {
    key: [tuple(block) for block in cal["blocks"]]
    for key, cal in _ALL_CALENDARS.items()
}
_CUTOFFS = ML_SPEC["cutoffs"]
USER_SPLIT_PERCENT = tuple(_CUTOFFS["user_split_percent"])
USER_HASH_SEED = _CUTOFFS["user_hash_seed"]
GROUPED_FOLDS = _CUTOFFS["grouped_folds"]
REES46_EVALUATION_START = _CUTOFFS["rees46_evaluation_start"]
GA4_LAPSE_TRAIN_CUTOFF = _CUTOFFS["ga4_lapse_train_cutoff"]
GA4_LAPSE_EVALUATION_CUTOFF = _CUTOFFS["ga4_lapse_evaluation_cutoff"]
GA4_DIAGNOSTIC_DATE = _CUTOFFS["ga4_diagnostic_date"]
SURVIVAL_WINDOW_START = _CUTOFFS["survival_window_start"]
SURVIVAL_CENSOR_DATE = _CUTOFFS["survival_censor_date"]
SURVIVAL_CHECK_FIT_THROUGH = _CUTOFFS["survival_check_fit_through"]
SURVIVAL_DIAGNOSTIC_DATE = _CUTOFFS["survival_diagnostic_date"]

# COMMAND ----------

# DBTITLE 1,Schema and table naming


def ml_schema_for(ecosystem: str) -> str:
    return ML_SCHEMAS[ecosystem]


def ml_fqn(table: str, ecosystem: str) -> str:
    """A registry table that both ecosystems share lives once in the shared schema."""
    schema = ML_SHARED_SCHEMA if table in ML_SHARED_TABLES else ml_schema_for(ecosystem)
    return f"{CATALOG}.{schema}.{table}"


def dataset_spec(dataset_id: str) -> dict:
    """The declaration of one dataset in the spec file."""
    return ML_SPEC["datasets"][dataset_id]


def dataset_family(dataset_id: str) -> str:
    return dataset_spec(dataset_id)["family"]


def dataset_table(dataset_id: str) -> str:
    """The family table that holds the rows of a dataset."""
    return f"dataset_{dataset_family(dataset_id)}"


def family_tables(ecosystem: str) -> list[str]:
    """The family dataset tables of one ecosystem."""
    return [
        f"dataset_{name}"
        for name, family in ML_SPEC["families"].items()
        if family["ecosystem"] == ecosystem
    ]


def built_datasets(ecosystem: str) -> list[str]:
    """The datasets of one ecosystem that are built (not only registered)."""
    return [
        name
        for name, spec in ML_SPEC["datasets"].items()
        if spec["ecosystem"] == ecosystem and not spec.get("registered_only")
    ]


def ddl_with_ecosystem(ddl: str) -> str:
    """The table DDL plus the ecosystem column at the end, unless the DDL has it."""
    if ECOSYSTEM_COLUMN in {part.split(" ", 1)[0] for part in ddl.split(", ")}:
        return ddl
    return f"{ddl}, {ECOSYSTEM_COLUMN} string"


def ecosystem_predicate(ecosystem: str, predicate: str | None = None) -> str:
    """A row predicate that reaches only the rows of one ecosystem."""
    own = f"{ECOSYSTEM_COLUMN} = '{ecosystem}'"
    return own if not predicate else f"{own} AND ({predicate})"


def with_ecosystem(df: DataFrame, ecosystem: str) -> DataFrame:
    """The rows with the ecosystem column; a column that exists is kept."""
    if ECOSYSTEM_COLUMN in df.columns:
        return df
    return df.withColumn(ECOSYSTEM_COLUMN, F.lit(ecosystem))


def create_ml_registry_table(name: str, ddl: str, ecosystem: str) -> str:
    """Create a registry table if it is missing and add the columns of its DDL that
    the stored table lacks (a column added to `REGISTRY_DDL` reaches the tables of
    earlier runs here); returns its full name."""
    full = ml_fqn(name, ecosystem)
    table_ddl = ddl_with_ecosystem(ddl) if name in ML_SHARED_TABLES else ddl
    spark.sql(f"CREATE TABLE IF NOT EXISTS {full} ({table_ddl}) USING delta")
    have = set(registry_columns(full))
    missing = [
        part for part in table_ddl.split(", ") if part.split(" ", 1)[0] not in have
    ]
    if missing:
        spark.sql(f"ALTER TABLE {full} ADD COLUMNS ({', '.join(missing)})")
        _REGISTRY_COLUMNS.pop(full, None)
        added = [part.split(" ", 1)[0] for part in missing]
        print(f"OK  {full}: columns added {added}")
    return full


def ensure_registry_columns() -> None:
    """The registry tables exist with every column of `REGISTRY_DDL`; the build and the
    gate call it first, so no run of the setup notebook is needed after a new column."""
    for name, ddl in REGISTRY_DDL.items():
        create_ml_registry_table(name, ddl, "energy")


def ml_run_id() -> str:
    return stage_run_id(ML_STAGE)


# COMMAND ----------

# DBTITLE 1,Registry table definitions (created by 00_ml_setup)
REGISTRY_DDL = {
    # one row per dataset: the identity, the family table, the freeze and the split
    # specification (split_family, split_rule, the calendar and the fold scheme) and
    # the fingerprint of the build that wrote its rows (empty until the build ends)
    "dataset_manifest": (
        "dataset_id string, dataset_version string, ecosystem string, "
        "family string, capability string, grain_key array<string>, "
        "dependency_group int, target_name string, provenance_tier string, "
        "status string, freeze_status string, frozen_delta_version bigint, "
        "notes string, updated_at timestamp, split_version string, "
        "split_family string, split_rule string, train_start string, "
        "train_end string, validation_start string, validation_end string, "
        "test_start string, test_end string, embargo_days int, "
        "hash_seed string, fold_scheme string, split_notes string, "
        "build_fingerprint string"
    ),
    "partition_manifest": (
        "dataset_id string, split_version string, grain_key string, "
        "partition string, fold_id int, group_key string, rule_id string, "
        "diagnostic_group string"
    ),
    # one row per dataset column: the null class and the null rate of the training rows
    "null_class_registry": (
        "dataset_id string, column_name string, null_class string, "
        "method string, parameters string, decided_at timestamp, "
        "null_rate_train double, decision string, evaluated_at timestamp"
    ),
    "imputer_parameters": (
        "dataset_id string, split_version string, fold_id int, "
        "column_name string, method string, parameters string, "
        "fit_partition string, fit_rows bigint, fitted_at timestamp"
    ),
    "mask_specification": (
        "dataset_id string, split_version string, seed int, "
        "mask_length_hours int, weight double, block_start string, "
        "block_end string, held_out_units string"
    ),
    "feature_contract": (
        "dataset_id string, column_name string, role string, clock string, "
        "lag_days int, source_table string, notes string"
    ),
    "gate_results": (
        "dataset_id string, gate string, check_name string, status string, "
        "detail string, run_id string, run_at timestamp"
    ),
}
# Column roles and the clocks a feature may declare. A load clock is never a
# feature; realised observations need lag_days >= MIN_REALISED_LAG_DAYS.
CONTRACT_ROLES = (
    "key",
    "time",
    "target",
    "label_input",
    "label_derived",
    "feature",
    "flag",
    "group",
)
FEATURE_CLOCKS = tuple(ML_SPEC["feature_clocks"])
# The clock a column gets when no rule names one, by ecosystem.
DEFAULT_CLOCK = {
    "energy": "derived_from_earlier",
    "commerce": "derived_from_earlier",
    "genomics": "static_annotation",
    "logistics": "derived_from_earlier",
    "literature": "static_annotation",
}

# COMMAND ----------

# DBTITLE 1,ML provenance


def add_ml_provenance(
    df: DataFrame,
    dataset_id: str,
    ecosystem: str,
    rid: str,
    version: str = DATASET_VERSION,
) -> DataFrame:
    return add_stage_load_columns(
        df.withColumn("dataset_id", F.lit(dataset_id))
        .withColumn("dataset_version", F.lit(version))
        .withColumn("ecosystem", F.lit(ecosystem)),
        ML_STAGE,
        rid,
    )


def grain_key(*cols: str):
    return F.concat_ws("|", *[F.col(c).cast("string") for c in cols])


# COMMAND ----------

# DBTITLE 1,Hard-fail gate


# The audit and watermark rows go through the Silver buffers: one commit each, or one
# per table inside `batched_logs()` (`start_log_batch`, `flush_log_batch`,
# `stop_log_batch` and `batched_logs` are in the Silver library). The Silver writers
# are kept under their own names here: the gate notebook defines its own `audit`.
_silver_audit = audit
_silver_watermark = watermark


def log_watermark(
    rid: str, source: str, component: str, rows_written: int | None, started
) -> None:
    """One COMPLETE row for a finished write."""
    _silver_watermark(
        component, source, rows_written, "COMPLETE", rid, started, stage=ML_STAGE
    )
    log_now()


def record_check(
    component: str,
    source: str,
    metric_name: str,
    condition: bool,
    *,
    detail: str = "",
    metric_value: float | None = None,
    rid: str,
) -> str:
    """Log a check to the audit table with stage='ml' without raising."""
    status = "PASS" if condition else "FAIL"
    _silver_audit(
        component,
        source,
        metric_name,
        metric_value,
        status=status,
        error=detail or None,
        rid=rid,
        stage=ML_STAGE,
    )
    log_now()
    return status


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
    """Same mechanism as Gold's check(), logged with stage='ml'."""
    record_check(
        component,
        source,
        metric_name,
        condition,
        detail=detail,
        metric_value=metric_value,
        rid=rid,
    )
    if not condition:
        flush_log_batch()  # the held rows are stored before the failure stops the run
        raise RuntimeError(
            f"ML GATE FAILED: {component}.{metric_name} -- {detail or 'no detail given'}"
        )


def assert_unique_grain(
    df: DataFrame,
    key_cols: list[str],
    *,
    component: str,
    source: str,
    rid: str,
    partition_col: str | None = None,
) -> int | None:
    """Fail on a repeated grain key. With `partition_col` the same pass also counts
    the rows of the used partitions and returns that count."""
    per_key_aggs = [F.count("*").alias("_rows")]
    total_aggs = [F.sum((F.col("_rows") > 1).cast("int")).alias("dup")]
    if partition_col:
        used = F.col(partition_col).isin(*USED_PARTITIONS).cast("int")
        per_key_aggs.append(F.sum(used).alias("_used"))
        total_aggs.append(F.sum("_used").alias("used"))
    total = df.groupBy(*key_cols).agg(*per_key_aggs).agg(*total_aggs).first()
    dup_n = int(total["dup"] or 0)
    check(
        component,
        source,
        "grain_duplicate_keys",
        dup_n == 0,
        detail=f"key_cols={key_cols} duplicate_groups={dup_n}",
        metric_value=float(dup_n),
        rid=rid,
    )
    return int(total["used"] or 0) if partition_col else None


def assert_no_forbidden_columns(
    df: DataFrame, *, component: str, source: str, rid: str
) -> None:
    bad = [c for c in df.columns if c in CLASS_E_COLUMNS]
    check(
        component,
        source,
        "no_class_e_columns",
        not bad,
        detail=f"class E columns present: {bad}",
        metric_value=float(len(bad)),
        rid=rid,
    )


def assert_values_present(
    df: DataFrame,
    column: str,
    expected: list,
    *,
    component: str,
    source: str,
    rid: str,
) -> None:
    seen = {r[0] for r in df.select(column).distinct().collect()}
    missing = [v for v in expected if v not in seen]
    check(
        component,
        source,
        f"values_present:{column}",
        not missing,
        detail=f"missing={missing} seen={sorted(str(s) for s in seen)[:30]}",
        metric_value=float(len(missing)),
        rid=rid,
    )


# COMMAND ----------

# DBTITLE 1,Write, view and read with a per-schema object quota guard


def _schema_object_count(ecosystem: str) -> int:
    return spark.sql(f"SHOW TABLES IN {CATALOG}.{ml_schema_for(ecosystem)}").count()


def _quota_guard(full: str, ecosystem: str) -> None:
    if spark.catalog.tableExists(full):
        return
    n = _schema_object_count(ecosystem)
    if n >= SCHEMA_OBJECT_STOP:
        raise RuntimeError(
            f"{ml_schema_for(ecosystem)} holds {n} objects (quota "
            f"{SCHEMA_OBJECT_QUOTA}); merge structures before adding {full}"
        )
    if n >= SCHEMA_OBJECT_WARN:
        print(f"WARN {ml_schema_for(ecosystem)} holds {n} of {SCHEMA_OBJECT_QUOTA}")


def reopen_family(dataset_id: str) -> None:
    """Make the family table of a dataset writable again: every manifest row of the
    family leaves the frozen state. The gate freezes the family again at its next
    Delta version."""
    spec = dataset_spec(dataset_id)
    eco = spec["ecosystem"]
    where = ecosystem_predicate(eco, f"family = '{spec['family']}'")
    spark.sql(
        f"UPDATE {ml_fqn('dataset_manifest', eco)} SET status = 'fitted', "
        "freeze_status = 'not_frozen', frozen_delta_version = NULL, "
        f"updated_at = current_timestamp() WHERE {where}"
    )
    print(f"OK  family {spec['family']} of {eco} reopened for {dataset_id}")


def _frozen_guard(table: str, ecosystem: str) -> None:
    """A frozen family table is never overwritten; reopen its datasets first."""
    manifest = ml_fqn("dataset_manifest", ecosystem)
    if table == "dataset_manifest" or not spark.catalog.tableExists(manifest):
        return
    if table not in family_tables(ecosystem):
        return
    frozen = (
        read_ml("dataset_manifest", ecosystem=ecosystem)
        .filter(
            (F.col("family") == table.removeprefix("dataset_"))
            & (F.col("freeze_status") == "frozen")
        )
        .count()
    )
    if frozen:
        raise RuntimeError(
            f"{ml_fqn(table, ecosystem)} holds a frozen dataset; reopen it before "
            "a write"
        )


def _ml_delta_rows(table: str) -> int | None:
    try:
        m = (
            spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1")
            .select("operationMetrics")
            .first()[0]
        )
        return int(m.get("numOutputRows")) if m and "numOutputRows" in m else None
    except Exception:
        return None


def delta_version_or_none(full: str) -> int | None:
    """The current Delta version of a table; None for a table that does not exist."""
    if not spark.catalog.tableExists(full):
        return None
    return spark.sql(f"DESCRIBE HISTORY {full} LIMIT 1").first()["version"]


def write_ml(
    df: DataFrame,
    table: str,
    *,
    ecosystem: str,
    source: str,
    component: str,
    rid: str,
) -> int | None:
    """Deterministic full overwrite into the ecosystem's ML schema."""
    started = now_utc()
    full = ml_fqn(table, ecosystem)
    _frozen_guard(table, ecosystem)
    _quota_guard(full, ecosystem)
    print_rollback(full, delta_version_or_none(full))
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(full)
    )
    n = _ml_delta_rows(full)
    log_watermark(rid, source, component, n, started)
    print(f"OK  {full}: {n if n is not None else '?'} rows")
    return n


def write_dataset_rows(
    df: DataFrame,
    dataset_id: str,
    *,
    source: str,
    component: str,
    rid: str,
) -> int | None:
    """Replace the rows of one dataset in its family table; the other datasets of
    the family are untouched. The first write creates the table; a later write may
    add columns (mergeSchema). The caller adds the provenance columns."""
    ecosystem = dataset_spec(dataset_id)["ecosystem"]
    table = dataset_table(dataset_id)
    full = ml_fqn(table, ecosystem)
    _frozen_guard(table, ecosystem)
    _quota_guard(full, ecosystem)
    started = now_utc()
    version = delta_version_or_none(full)
    print_rollback(full, version)
    if version is not None:
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"dataset_id = '{dataset_id}'")
            .option("mergeSchema", "true")
            .saveAsTable(full)
        )
    else:
        df.write.format("delta").mode("overwrite").saveAsTable(full)
    n = spark.table(full).filter(F.col("dataset_id") == dataset_id).count()
    log_watermark(rid, source, component, n, started)
    print(f"OK  {full}: {n} rows of {dataset_id}")
    return n


def read_dataset(dataset_id: str) -> DataFrame:
    """The rows of one dataset from its family table (the other datasets of the
    family are filtered out)."""
    spec = dataset_spec(dataset_id)
    return spark.table(ml_fqn(dataset_table(dataset_id), spec["ecosystem"])).filter(
        F.col("dataset_id") == dataset_id
    )


def read_ml(table: str, *, ecosystem: str) -> DataFrame:
    """The rows of one ecosystem; a shared registry table holds both."""
    df = spark.table(ml_fqn(table, ecosystem))
    if table in ML_SHARED_TABLES:
        df = df.filter(F.col(ECOSYSTEM_COLUMN) == ecosystem)
    return df


_REGISTRY_COLUMNS = {}


def registry_columns(full: str) -> list[str]:
    """The columns of a registry table, read once for each table in a session: only
    `create_ml_registry_table` changes them, and it clears the stored list."""
    if full not in _REGISTRY_COLUMNS:
        _REGISTRY_COLUMNS[full] = spark.table(full).columns
    return _REGISTRY_COLUMNS[full]


def replace_rows(df: DataFrame, table: str, *, ecosystem: str, predicate: str) -> None:
    """Replace only the registry rows matching the predicate (of this ecosystem in a
    shared table)."""
    full = ml_fqn(table, ecosystem)
    cols = registry_columns(full)
    where = predicate
    if table in ML_SHARED_TABLES:
        df = with_ecosystem(df, ecosystem)
        where = ecosystem_predicate(ecosystem, predicate)
    (
        df.select(*cols)
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", where)
        .saveAsTable(full)
    )
    print(f"OK  {full}: rows replaced where {where}")


# COMMAND ----------

# DBTITLE 1,Dataset, split and null-class registration


def split_columns(dataset_id: str) -> tuple:
    """The split part of a manifest row, from the spec file: split family, rule,
    the six calendar dates, embargo days, hash seed, fold scheme and notes."""
    spec = dataset_spec(dataset_id)
    split = spec.get("split")
    if not split:
        return (None,) * 13
    key = split.get("calendar") or split.get("default_calendar")
    cal = SPLIT_CALENDARS.get(key) if key else None
    dates = (*cal["train"], *cal["validation"], *cal["test"]) if cal else (None,) * 6
    mode = spec["fit"]["fold_mode"] if "fit" in spec else "none"
    scheme = {"rolling": "rolling_origin", "grouped": "grouped_kfold"}.get(mode)
    return (
        SPLIT_VERSION,
        split["rule"],
        split["rule_id"],
        *dates,
        EMBARGO_DAYS.get(key, 0) if key else 0,
        None if cal else USER_HASH_SEED,
        scheme,
        spec["notes"] or None,
    )


def register_dataset(dataset_id: str, status: str | None = None) -> None:
    """The manifest row of a dataset from the spec file: identity, family, grain,
    declared status, split specification. The freeze columns start unfrozen."""
    spec = dataset_spec(dataset_id)
    row = spark.createDataFrame(
        [
            (
                dataset_id,
                DATASET_VERSION,
                spec["ecosystem"],
                spec.get("family"),
                spec["capability"],
                list(spec["grain"]),
                spec["dependency_group"],
                spec["target_name"],
                spec["provenance_tier"],
                status or spec.get("status") or "assembled",
                "not_frozen",
                None,
                spec["notes"] or None,
                now_utc(),
                *split_columns(dataset_id),
                None,  # the build fingerprint: the build writes it when it ends
            )
        ],
        REGISTRY_DDL["dataset_manifest"],
    )
    replace_rows(
        row,
        "dataset_manifest",
        ecosystem=spec["ecosystem"],
        predicate=f"dataset_id = '{dataset_id}'",
    )


def set_dataset_statuses(
    changes: list[tuple[str, str, str]], fingerprints: dict | None = None
) -> None:
    """changes: (dataset_id, ecosystem, status). One UPDATE of the manifest for each
    ecosystem and status; `fingerprints` (dataset id -> build fingerprint) go into the
    same UPDATE."""
    by_target = {}
    for dataset_id, ecosystem, status in changes:
        by_target.setdefault((ecosystem, status), []).append(dataset_id)
    for (ecosystem, status), ids in by_target.items():
        full = ml_fqn("dataset_manifest", ecosystem)
        listed = ", ".join(f"'{i}'" for i in ids)
        where = ecosystem_predicate(ecosystem, f"dataset_id IN ({listed})")
        assignments = f"status = '{status}', updated_at = current_timestamp()"
        if fingerprints:
            cases = " ".join(f"WHEN '{i}' THEN '{fingerprints[i]}'" for i in ids)
            assignments += f", build_fingerprint = CASE dataset_id {cases} END"
        spark.sql(f"UPDATE {full} SET {assignments} WHERE {where}")


def _canonical(value):
    """The value with every dict sorted by the text of its keys (a key that the file
    reader made a number or a flag does not stop the sort)."""
    if isinstance(value, dict):
        items = sorted(value.items(), key=lambda item: str(item[0]))
        return {str(k): _canonical(v) for k, v in items}
    if isinstance(value, (list, tuple)):
        return [_canonical(v) for v in value]
    return value


def _short_hash(value) -> str:
    """Sixteen hex characters of the SHA-256 of a value, as JSON."""
    text = _json.dumps(_canonical(value), default=str)
    return _hashlib.sha256(text.encode()).hexdigest()[:16]


def build_fingerprint(dataset_id: str, frame: DataFrame | None = None) -> str:
    """What the stored build of a dataset depends on: its entry in the spec file (the
    notes are text only), the calendars and cutoffs, the constants of the fit and
    `BUILD_LOGIC_VERSION`. With the assembled frame, a hash of its column names and
    types follows after a dot: a feature added in a notebook changes the fingerprint
    although the spec file does not change. A notebook change that alters only values
    is not seen: raise `build_revision` of the dataset in the spec file. A calendar of
    `dataset_calendars` is hashed with the dataset that names it, and with no other."""
    spec = {k: v for k, v in dataset_spec(dataset_id).items() if k != "notes"}
    named = {(spec.get("split") or {}).get("calendar")}
    named.add((spec.get("fit") or {}).get("calendar_key"))
    hashed = {
        "spec": spec,
        "calendars": ML_SPEC["calendars"],
        "cutoffs": ML_SPEC["cutoffs"],
        "constants": [
            DATASET_VERSION,
            SPLIT_VERSION,
            NULL_DROP_THRESHOLD,
            CATEGORY_MIN_COUNT,
            CATEGORY_MAX_LEVELS,
            MIN_REALISED_LAG_DAYS,
            BUILD_LOGIC_VERSION,
        ],
    }
    own = {k: _DATASET_CALENDARS[k] for k in sorted(named & set(_DATASET_CALENDARS))}
    if own:
        hashed["dataset_calendars"] = own
    specification = _short_hash(hashed)
    if frame is None:
        return specification
    return f"{specification}.{_short_hash(sorted(frame.dtypes))}"


def stale_datasets(current: dict) -> list[str]:
    """The datasets of `current` (dataset id -> build fingerprint) whose manifest row
    holds another fingerprint or none, in the order of `current`."""
    stored = {}
    for ecosystem in sorted({dataset_spec(d)["ecosystem"] for d in current}):
        rows = (
            read_ml("dataset_manifest", ecosystem=ecosystem)
            .select("dataset_id", "build_fingerprint")
            .collect()
        )
        stored.update({r["dataset_id"]: r["build_fingerprint"] for r in rows})
    return [d for d, fingerprint in current.items() if stored.get(d) != fingerprint]


def selected_by_rebuild(dataset_id: str, rebuild: tuple) -> bool:
    """True when the REBUILD tuple of a notebook leaves the dataset to the build: the
    tuple is empty (the build picks the datasets that are out of date), or it names
    the dataset, or it holds `REBUILD_ALL`."""
    return not rebuild or REBUILD_ALL in rebuild or dataset_id in rebuild


def register_null_classes(
    dataset_id: str,
    ecosystem: str,
    rows: list[tuple],
    rates: dict | None = None,
) -> None:
    """rows: (column_name, null_class, method, parameters_dict_or_None). rates, when
    given: column_name -> (null rate of the training rows, decision); a column
    without an entry keeps both empty. The rates go into the same write."""
    evaluated = now_utc() if rates is not None else None
    rates = rates or {}
    data = [
        (
            dataset_id,
            c,
            k,
            m,
            None
            if p is None
            else (
                p if isinstance(p, str) else _json.dumps(p, sort_keys=True, default=str)
            ),
            now_utc(),
            rates.get(c, (None, None))[0],
            rates.get(c, (None, None))[1],
            evaluated,
        )
        for c, k, m, p in rows
    ]
    df = spark.createDataFrame(data, REGISTRY_DDL["null_class_registry"])
    replace_rows(
        df,
        "null_class_registry",
        ecosystem=ecosystem,
        predicate=f"dataset_id = '{dataset_id}'",
    )


def register_feature_contract(
    dataset_id: str, ecosystem: str, rows: list[tuple]
) -> None:
    """rows: (column_name, role, clock, lag_days, source_table, notes)."""
    for _c, role, clock, lag, _s, _n in rows:
        if role not in CONTRACT_ROLES:
            raise ValueError(f"unknown role {role}")
        if role == "feature" and clock not in FEATURE_CLOCKS:
            raise ValueError(f"feature clock {clock} not allowed for {_c}")
        if (
            role == "feature"
            and clock == "observation_realised"
            and (lag or 0) < MIN_REALISED_LAG_DAYS
        ):
            raise ValueError(
                f"realised input {_c} needs lag >= {MIN_REALISED_LAG_DAYS}"
            )
    df = spark.createDataFrame(
        [(dataset_id, *r) for r in rows], REGISTRY_DDL["feature_contract"]
    )
    replace_rows(
        df,
        "feature_contract",
        ecosystem=ecosystem,
        predicate=f"dataset_id = '{dataset_id}'",
    )


def record_imputer(
    dataset_id: str,
    ecosystem: str,
    *,
    fold_id: int,
    rows: list[tuple],
    fit_partition: str = "train",
    fit_rows: int | None = None,
    split_version: str = SPLIT_VERSION,
) -> None:
    """rows: (column_name, method, parameters_dict)."""
    record_imputers(
        dataset_id,
        ecosystem,
        [(fold_id, rows, fit_rows)],
        fit_partition=fit_partition,
        split_version=split_version,
    )


def record_imputers(
    dataset_id: str,
    ecosystem: str,
    folds: list[tuple],
    *,
    fit_partition: str = "train",
    split_version: str = SPLIT_VERSION,
) -> None:
    """folds: (fold_id, rows, fit_rows) per fold, rows as in `record_imputer`. All
    folds go into one write; only the listed fold ids are replaced."""
    data = [
        (
            dataset_id,
            split_version,
            fold_id,
            c,
            m,
            _json.dumps(p, sort_keys=True, default=str),
            fit_partition,
            fit_rows,
            now_utc(),
        )
        for fold_id, rows, fit_rows in folds
        for c, m, p in rows
    ]
    if not data:
        return
    ids = ", ".join(str(int(fold_id)) for fold_id, rows, _n in folds if rows)
    df = spark.createDataFrame(data, REGISTRY_DDL["imputer_parameters"])
    replace_rows(
        df,
        "imputer_parameters",
        ecosystem=ecosystem,
        predicate=(
            f"dataset_id = '{dataset_id}' AND split_version = '{split_version}' "
            f"AND fold_id IN ({ids})"
        ),
    )


def partition_manifest_rows(
    keyed: DataFrame,
    dataset_id: str,
    *,
    key_cols: list[str],
    partition_col: str = "partition",
    fold_col: str | None = None,
    group_col: str | None = None,
    rule_id: str,
    diagnostic_col: str | None = None,
) -> DataFrame:
    """keyed: one row per grain key with a partition column."""
    return keyed.select(
        F.lit(dataset_id).alias("dataset_id"),
        F.lit(SPLIT_VERSION).alias("split_version"),
        grain_key(*key_cols).alias("grain_key"),
        F.col(partition_col).alias("partition"),
        (F.col(fold_col).cast("int") if fold_col else F.lit(None).cast("int")).alias(
            "fold_id"
        ),
        (
            F.col(group_col).cast("string") if group_col else F.lit(None).cast("string")
        ).alias("group_key"),
        F.lit(rule_id).alias("rule_id"),
        (
            F.col(diagnostic_col).cast("string")
            if diagnostic_col
            else F.lit(None).cast("string")
        ).alias("diagnostic_group"),
    )


def write_partition_manifests(manifests: dict[str, DataFrame], ecosystem: str) -> None:
    """manifests: id -> rows of `partition_manifest_rows`. All ids go into one write;
    only these ids at this split version are replaced."""
    frames = list(manifests.values())
    rows = frames[0]
    for frame in frames[1:]:
        rows = rows.unionByName(frame)
    ids = ", ".join(f"'{i}'" for i in manifests)
    replace_rows(
        rows,
        "partition_manifest",
        ecosystem=ecosystem,
        predicate=f"dataset_id IN ({ids}) AND split_version = '{SPLIT_VERSION}'",
    )


def read_partition_manifest(dataset_id: str, ecosystem: str) -> DataFrame:
    return read_ml("partition_manifest", ecosystem=ecosystem).filter(
        (F.col("dataset_id") == dataset_id) & (F.col("split_version") == SPLIT_VERSION)
    )


# COMMAND ----------

# DBTITLE 1,Split rules -- date partitions, entity hashes, rolling folds


def calendar_partition(date_col: str, calendar_key: str):
    """train / embargo / validation / embargo / test / excluded by local date. A row
    without a date is excluded: no date means no place on the calendar."""
    cal = SPLIT_CALENDARS[calendar_key]
    emb = EMBARGO_DAYS[calendar_key]
    d = F.col(date_col).cast("date")
    t0 = F.lit(cal["train"][0]).cast("date")
    v0 = F.lit(cal["validation"][0]).cast("date")
    s0 = F.lit(cal["test"][0]).cast("date")
    s_end = cal["test"][1]
    out = (
        F.when(d.isNull(), F.lit("excluded"))
        .when(d < t0, F.lit("excluded"))
        .when(d < F.date_sub(v0, emb), F.lit("train"))
        .when(d < v0, F.lit("embargo"))
        .when(d < F.date_sub(s0, emb), F.lit("validation"))
        .when(d < s0, F.lit("embargo"))
    )
    if s_end:
        out = out.when(d <= F.lit(s_end).cast("date"), F.lit("test")).otherwise(
            F.lit("excluded")
        )
    else:
        out = out.otherwise(F.lit("test"))
    return out


def rolling_fold(date_col: str, calendar_key: str):
    """Index of the rolling validation block a training date belongs to."""
    d = F.col(date_col).cast("date")
    out = F.lit(None).cast("int")
    for i, (a, b) in reversed(list(enumerate(ROLLING_BLOCKS[calendar_key]))):
        out = F.when(
            d.between(F.lit(a).cast("date"), F.lit(b).cast("date")), F.lit(i)
        ).otherwise(out)
    return out


def user_hash_bucket(key_cols: list[str], seed: str = USER_HASH_SEED):
    """0..99 stable bucket for an entity id (same entity, same bucket, always)."""
    parts = [F.lit(seed)] + [F.col(c).cast("string") for c in key_cols]
    return F.pmod(F.xxhash64(*parts), F.lit(100))


def user_partition(key_cols: list[str], seed: str = USER_HASH_SEED):
    b = user_hash_bucket(key_cols, seed)
    tr, va, _ = USER_SPLIT_PERCENT
    return (
        F.when(b < tr, F.lit("train"))
        .when(b < tr + va, F.lit("validation"))
        .otherwise(F.lit("test"))
    )


def grouped_fold(
    key_cols: list[str], seed: str = USER_HASH_SEED, k: int = GROUPED_FOLDS
):
    parts = [F.lit(seed + "-fold")] + [F.col(c).cast("string") for c in key_cols]
    return F.pmod(F.xxhash64(*parts), F.lit(k))


def partition_for_date_py(date_iso: str, calendar_key: str) -> str:
    """Pure-Python twin of calendar_partition (tests and manifests)."""
    cal = SPLIT_CALENDARS[calendar_key]
    emb = EMBARGO_DAYS[calendar_key]
    d = _dt.date.fromisoformat(date_iso)

    def dt(s):
        return _dt.date.fromisoformat(s)

    v0, s0 = dt(cal["validation"][0]), dt(cal["test"][0])
    if d < dt(cal["train"][0]):
        return "excluded"
    if d < v0 - _dt.timedelta(days=emb):
        return "train"
    if d < v0:
        return "embargo"
    if d < s0 - _dt.timedelta(days=emb):
        return "validation"
    if d < s0:
        return "embargo"
    end = cal["test"][1]
    if end and d > dt(end):
        return "excluded"
    return "test"


def rolling_train_condition(date_col: str, calendar_key: str, k: int):
    """The training rows of rolling fold k: the train partition before the block
    start, less the embargo."""
    a, _b = ROLLING_BLOCKS[calendar_key][k]
    emb = EMBARGO_DAYS[calendar_key]
    d = F.col(date_col).cast("date")
    return (F.col("partition") == "train") & (
        d < F.date_sub(F.lit(a).cast("date"), emb)
    )


def _calendar_columns(df: DataFrame, split: dict, date_col: str, calendar_key: str):
    keyed = df.withColumn(
        "partition", calendar_partition(date_col, calendar_key)
    ).withColumn(
        "fold_id",
        F.when(F.col("partition") == "train", rolling_fold(date_col, calendar_key)),
    )
    group_col = split.get("group_col")
    if group_col:
        keyed = keyed.withColumn("group_key", F.col(group_col).cast("string"))
    return keyed


def _user_cutoff_partition(base, split: dict):
    """Train users before the evaluation start, other users from it; the rest is
    excluded. A cutoff name refers to the spec cutoffs."""
    temporal = split.get("temporal") or {}
    group_cols = split["group_cols"]
    p = user_partition(group_cols)
    kind = temporal.get("kind")
    if kind == "user_cutoff":
        d = F.col(temporal["date_col"])
        cut = F.lit(_CUTOFFS[temporal["cutoff"]]).cast("date")
        return (
            F.when((p == "train") & (d >= cut), "excluded")
            .when((p != "train") & (d < cut), "excluded")
            .otherwise(p)
        )
    if kind == "user_cutoffs":
        d = F.col(temporal["date_col"])
        first = F.lit(_CUTOFFS[temporal["train"]]).cast("date")
        second = F.lit(_CUTOFFS[temporal["evaluation"]]).cast("date")
        return (
            F.when((p == "train") & (d != first), "excluded")
            .when((p != "train") & (d != second), "excluded")
            .otherwise(p)
        )
    return p


def _partition_calendar(df: DataFrame, split: dict) -> DataFrame:
    return _calendar_columns(df, split, split["date_col"], split["calendar"])


def _partition_calendar_per_series(df: DataFrame, split: dict) -> DataFrame:
    honda = F.col(split["family_column"]) == split["honda_family"]
    date_col = split["date_col"]
    return df.withColumn(
        "partition",
        F.when(honda, calendar_partition(date_col, split["honda_calendar"])).otherwise(
            calendar_partition(date_col, split["default_calendar"])
        ),
    ).withColumn(
        "fold_id",
        F.when(
            F.col("partition") == "train",
            F.when(honda, rolling_fold(date_col, split["honda_calendar"])).otherwise(
                rolling_fold(date_col, split["default_calendar"])
            ),
        ),
    )


def _partition_hash_unit_stratified(df: DataFrame, split: dict) -> DataFrame:
    group = split["group_col"]
    stratum = F.concat_ws(
        "|",
        F.col("target_event").cast("string"),
        F.col("is_offshore").cast("string"),
    )
    w = Window.partitionBy(stratum).orderBy(user_hash_bucket([group]), group)
    rank = F.percent_rank().over(w)
    tr, va, _ = USER_SPLIT_PERCENT
    diag = F.lit(SURVIVAL_DIAGNOSTIC_DATE).cast("date")
    return (
        df.withColumn("_r", rank)
        .withColumn(
            "partition",
            F.when(F.col("_r") < tr / 100, "train")
            .when(F.col("_r") < (tr + va) / 100, "validation")
            .otherwise("test"),
        )
        .withColumn(
            "fold_id",
            F.when(F.col("partition") == "train", grouped_fold([group])),
        )
        .withColumn("group_key", F.col(group).cast("string"))
        .withColumn(
            "diagnostic_group",
            F.when(
                (F.col("entry_date") <= diag) & (F.col("stop_date") >= diag),
                "calendar_score",
            ).otherwise("calendar_fit_only"),
        )
        .drop("_r")
    )


def _partition_hash_group(df: DataFrame, split: dict) -> DataFrame:
    group_cols = split["group_cols"]
    keyed = (
        df.withColumn("partition", _user_cutoff_partition(df, split))
        .withColumn(
            "fold_id",
            F.when(F.col("partition") == "train", grouped_fold(group_cols)),
        )
        .withColumn("group_key", F.col(group_cols[0]).cast("string"))
    )
    diag = split.get("diagnostic")
    if diag:
        cut = F.lit(_CUTOFFS[diag["date"]]).cast("date")
        keyed = keyed.withColumn(
            "diagnostic_group",
            F.when(F.col(diag["date_col"]) <= cut, "early").otherwise("late"),
        )
    return keyed


def _partition_all_train_grouped(df: DataFrame, split: dict) -> DataFrame:
    group = split["group_col"]
    return (
        df.withColumn("partition", F.lit("train"))
        .withColumn("fold_id", grouped_fold([group]))
        .withColumn("group_key", F.col(group).cast("string"))
    )


def _partition_source_defined(df: DataFrame, split: dict) -> DataFrame:
    column = F.col(split["split_column"])
    source_train = column.startswith("train")
    # a row without a source split is excluded, never a test row
    partition = (
        F.when(column.isNull(), "excluded")
        .when(source_train, "train")
        .otherwise("test")
    )
    share = split.get("validation_percent")
    if share:
        # the source gives no validation rows: a hash share of its train rows,
        # chosen by whole groups (a gene or a protein) when the spec names them
        bucket = user_hash_bucket(
            split.get("validation_group_cols", split["group_cols"])
        )
        partition = (
            F.when(column.isNull(), "excluded")
            .when(source_train & (bucket < share), "validation")
            .when(source_train, "train")
            .otherwise("test")
        )
    return df.withColumn("partition", partition).withColumn(
        "diagnostic_group", column.cast("string")
    )


_PARTITION_RULES = {
    "calendar": _partition_calendar,
    "calendar_per_series": _partition_calendar_per_series,
    "hash_unit_stratified": _partition_hash_unit_stratified,
    "hash_group": _partition_hash_group,
    "all_train_grouped": _partition_all_train_grouped,
    "source_defined": _partition_source_defined,
}


def partition_frame(df: DataFrame, dataset_id: str) -> DataFrame:
    """The frame with `partition`, `fold_id`, `group_key` and `diagnostic_group`,
    from the split rule of the dataset in the spec file. The frame holds the grain
    columns and every column the rule names."""
    split = dataset_spec(dataset_id)["split"]
    rule = split["rule"]
    if rule not in _PARTITION_RULES:
        raise ValueError(f"{dataset_id}: unknown split rule {rule}")
    keyed = _PARTITION_RULES[rule](df, split)
    for name in ("fold_id", "group_key", "diagnostic_group"):
        if name not in keyed.columns:
            keyed = keyed.withColumn(
                name, F.lit(None).cast("int" if name == "fold_id" else "string")
            )
    # the grouped fold is a bigint hash, the table and the manifest keep an int
    return keyed.withColumn("fold_id", F.col("fold_id").cast("int"))


SPLIT_RULE_KEYS = {
    "calendar": ("calendar", "date_col"),
    "calendar_per_series": (
        "family_column",
        "honda_family",
        "honda_calendar",
        "default_calendar",
        "date_col",
    ),
    "hash_unit_stratified": ("group_col",),
    "hash_group": ("group_cols",),
    "all_train_grouped": ("group_col",),
    "source_defined": ("split_column",),
}
SPLIT_RULE_FRAME_COLUMNS = {
    "calendar": ("date_col", "group_col"),
    "calendar_per_series": ("family_column", "date_col"),
    "hash_unit_stratified": ("group_col",),
    "hash_group": ("group_cols",),
    "all_train_grouped": ("group_col",),
    "source_defined": ("split_column", "group_cols", "validation_group_cols"),
}
SPLIT_KEYS = ("rule", "rule_id")
STRATIFIED_COLUMNS = ("target_event", "is_offshore", "entry_date", "stop_date")
REQUIRED_SPEC_KEYS = (
    "ecosystem",
    "family",
    "capability",
    "grain",
    "dependency_group",
    "target_name",
    "provenance_tier",
    "notes",
    "split",
    "fit",
)


def spec_problems(dataset_id: str, columns) -> list[str]:
    """What the spec file declares for a dataset that its frame cannot serve: a
    missing key, an unknown rule or calendar, a column that a rule reads and the
    frame lacks. Nothing is read from Spark."""
    spec = ML_SPEC["datasets"].get(dataset_id)
    if spec is None:
        return [f"{dataset_id}: not in the spec file"]
    missing = [k for k in REQUIRED_SPEC_KEYS if k not in spec]
    if missing:
        return [f"{dataset_id}: no spec key {k}" for k in missing]
    have = set(columns)
    split, fit = spec["split"], spec["fit"]
    found = []

    def absent(kind, names):
        flat = []
        for name in names:
            flat += name if isinstance(name, list) else [name]
        return [
            f"{dataset_id}: {kind} column {c} is not in the frame"
            for c in flat
            if c and c not in have
        ]

    floor = spec.get("min_labelled_rows")
    bad_floor = isinstance(floor, bool) or not isinstance(floor, int) or floor < 1
    if floor is not None and bad_floor:
        found.append(f"{dataset_id}: min_labelled_rows must be a positive whole number")
    found += [f"{dataset_id}: no fit key {k}" for k in FIT_KEYS if k not in fit]
    found += [f"{dataset_id}: no split key {k}" for k in SPLIT_KEYS if k not in split]
    rule = split.get("rule")
    if rule not in SPLIT_RULE_KEYS:
        found.append(f"{dataset_id}: unknown split rule {rule}")
    else:
        wanted = SPLIT_RULE_KEYS[rule]
        found += [f"{dataset_id}: no split key {k}" for k in wanted if k not in split]
        found += absent("split", [split.get(k) for k in SPLIT_RULE_FRAME_COLUMNS[rule]])
        if rule == "hash_unit_stratified":
            found += absent("split", STRATIFIED_COLUMNS)
        temporal = split.get("temporal") or {}
        diagnostic = split.get("diagnostic") or {}
        found += absent("temporal", [temporal.get("date_col")])
        found += absent("diagnostic", [diagnostic.get("date_col")])
        calendars = [split.get(k) for k in ("calendar", "honda_calendar")]
        calendars.append(split.get("default_calendar"))
        found += [
            f"{dataset_id}: unknown calendar {c}"
            for c in calendars
            if c and c not in SPLIT_CALENDARS
        ]
        cutoffs = [temporal.get(k) for k in ("cutoff", "train", "evaluation")]
        cutoffs.append(diagnostic.get("date"))
        found += [
            f"{dataset_id}: unknown cutoff {c}"
            for c in cutoffs
            if c and c not in _CUTOFFS
        ]
    found += absent("grain", [spec["grain"]])
    found += absent("fit group", [fit.get("group_cols") or []])
    mode = fit.get("fold_mode")
    if mode not in ("rolling", "grouped", "none"):
        found.append(f"{dataset_id}: unknown fold mode {mode}")
    if mode == "rolling":
        found += absent("fit date", [fit.get("date_col")])
        key = fit.get("calendar_key")
        if key not in ROLLING_BLOCKS:
            found.append(f"{dataset_id}: no rolling blocks for {key}")
    for diag in spec.get("diagnostics", []):
        found += absent("diagnostic", [diag["keys"], diag["group_col"]])
    return found


def dropped_feature_problems(columns_by_dataset: dict) -> list[str]:
    """The features that a model task leaves out (`drop` of its fit specification) and
    that the frame of its dataset lacks: a wrong name would leave out nothing."""
    tasks = load_yaml("src/schemas/mappings/model_tasks.yml")["tasks"]
    return [
        f"{task_id}: {name} is no column of {task['dataset_id']}"
        for task_id, task in tasks.items()
        if task["dataset_id"] in columns_by_dataset
        for name in task["fit"].get("drop", [])
        if name not in columns_by_dataset[task["dataset_id"]]
    ]


def require_dropped_features(frames: dict) -> None:
    """Stop when a task leaves out a feature that its frame does not have."""
    problems = dropped_feature_problems({k: f.columns for k, f in frames.items()})
    if problems:
        raise RuntimeError("; ".join(problems))


def write_dataset_partitions(assembled: DataFrame, dataset_id: str) -> None:
    """Store the partition manifest of a dataset from its partitioned frame, with the
    diagnostic manifests of the dataset (held-out zone runs, by calendar), in one
    write."""
    spec = dataset_spec(dataset_id)
    split = spec["split"]
    manifests = {
        dataset_id: partition_manifest_rows(
            assembled,
            dataset_id,
            key_cols=list(spec["grain"]),
            fold_col="fold_id",
            group_col="group_key",
            rule_id=split["rule_id"],
            diagnostic_col="diagnostic_group",
        )
    }
    for diag in spec.get("diagnostics", []):
        base = assembled.select(*diag["keys"], split["date_col"])
        if diag.get("where"):
            base = base.filter(F.expr(diag["where"]))
        keyed = _calendar_columns(
            base, {"group_col": diag["group_col"]}, split["date_col"], split["calendar"]
        ).withColumn("diagnostic_group", F.col(diag["group_col"]).cast("string"))
        manifests[diag["id"]] = partition_manifest_rows(
            keyed,
            diag["id"],
            key_cols=list(diag["keys"]),
            fold_col="fold_id",
            group_col="group_key",
            rule_id="diagnostic:zone_held_out",
            diagnostic_col="diagnostic_group",
        )
    write_partition_manifests(manifests, spec["ecosystem"])


# COMMAND ----------

# DBTITLE 1,As-of join and date lags


def add_date_lags(
    df: DataFrame,
    *,
    keys: list[str],
    date_col: str,
    cols: list[str],
    lags: list[int],
    realised: bool = True,
) -> DataFrame:
    """value at date - lag as `<col>_lag<N>`; realised inputs need lag >= 2 days."""
    if realised and min(lags) < MIN_REALISED_LAG_DAYS:
        raise ValueError(f"realised lags must be >= {MIN_REALISED_LAG_DAYS} days")
    out = df
    for n in lags:
        shifted = df.select(
            *keys,
            F.date_add(F.col(date_col), n).alias(date_col),
            *[F.col(c).alias(f"{c}_lag{n}") for c in cols],
        )
        out = out.join(shifted, [*keys, date_col], "left")
    return out


def add_timestamp_lags(
    df: DataFrame,
    *,
    keys: list[str],
    ts_col: str,
    cols: list[str],
    lag_days: list[int],
    realised: bool = True,
) -> DataFrame:
    """value at timestamp - N days as `<col>_lag<N>d` (dense timestamps)."""
    if realised and min(lag_days) < 1:
        raise ValueError("lags must be at least one day")
    out = df
    for n in lag_days:
        shifted = df.select(
            *keys,
            (F.col(ts_col) + F.expr(f"INTERVAL {int(n)} DAYS")).alias(ts_col),
            *[F.col(c).alias(f"{c}_lag{n}d") for c in cols],
        )
        out = out.join(shifted, [*keys, ts_col], "left")
    return out


def require_unique_rows(df: DataFrame, keys: list[str], what: str) -> None:
    """Stop when two rows of `df` share a key: a join or a pivot that reads them would
    pick one of the rows at random."""
    repeated = df.groupBy(*keys).count().filter(F.col("count") > 1).limit(1).count()
    if repeated:
        raise RuntimeError(f"{what}: more than one row for a key of {keys}")


def asof_join_before_day(
    left: DataFrame,
    right: DataFrame,
    *,
    keys: list[str],
    left_date: str,
    right_date: str,
) -> DataFrame:
    """Every left row gets the columns of the latest right row of the same keys on a
    day before its own date (never the same day); a left row without an earlier right
    row keeps them null. The right rows of one key and day must be unique; the call
    stops when they are not."""
    require_unique_rows(right, [*keys, right_date], "as-of join, right rows")
    values = [c for c in right.columns if c not in (*keys, right_date)]
    day, marker, carried = "_asof_day", "_asof_is_left", "_asof_values"
    stacked = left.withColumn(day, F.col(left_date)).withColumn(marker, F.lit(1))
    stacked = stacked.unionByName(
        right.select(
            *keys,
            F.date_add(F.col(right_date), 1).alias(day),
            F.lit(0).alias(marker),
            F.struct(*values).alias(carried),
        ),
        allowMissingColumns=True,
    )
    window = (
        Window.partitionBy(*keys)
        .orderBy(day, marker)
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    return (
        stacked.withColumn(carried, F.last(carried, ignorenulls=True).over(window))
        .filter(F.col(marker) == 1)
        .select(*left.columns, *[F.col(carried)[c].alias(c) for c in values])
    )


def weather_daily_wide(daily: DataFrame, pairs: list[tuple[str, str]]) -> DataFrame:
    """The long rows of `weather_daily` of one source as one row per place and local
    date, one column `weather_<variable>_<statistic>` per (variable, statistic) pair.
    The call stops when two rows share place, date, variable and statistic."""
    wanted = daily.filter(
        F.col("variable").isin(*{variable for variable, _ in pairs})
        & F.col("statistic").isin(*{statistic for _, statistic in pairs})
    )
    require_unique_rows(
        wanted,
        ["location_key", "local_date", "variable", "statistic"],
        "weather pivot",
    )
    values = [
        F.max(
            F.when(
                (F.col("variable") == variable) & (F.col("statistic") == statistic),
                F.col("value"),
            )
        ).alias(f"weather_{variable}_{statistic}")
        for variable, statistic in pairs
    ]
    return (
        daily.filter(F.col("variable").isin(*{variable for variable, _ in pairs}))
        .groupBy("location_key", "local_date")
        .agg(*values)
    )


def daily_weather(source: str) -> DataFrame:
    """The `weather_daily` rows of one source."""
    return read_gold("weather_daily", source=source, schema="energy_gold").filter(
        F.col("source_system") == source
    )


# the weather of the day itself; it stands in for a weather forecast
SAME_DAY_WEATHER = (
    "mean_air_temperature_degc",
    "min_air_temperature_degc",
    "max_air_temperature_degc",
    "precipitation_mm",
    "max_wind_gust_m_per_s",
)


def same_day_columns(names=SAME_DAY_WEATHER) -> list:
    """The measured columns of a day under the name `same_day_<column>`."""
    return [F.col(c).alias(f"same_day_{c}") for c in names]


# COMMAND ----------

# DBTITLE 1,Late marketplace orders
# an order that is still on its way, and past its estimated date, is late
OVERDUE_STATUSES = ("shipped", "invoiced", "processing", "approved", "created")


def overdue_order(orders: DataFrame):
    """True for an order that was never delivered, is still on its way and has an
    estimated date before the end of the data (the last delivery in the table)."""
    data_end = orders.agg(
        F.max(F.to_date("delivered_to_customer_timestamp_local"))
    ).first()[0]
    return (
        F.col("is_delivered_late").isNull()
        & F.col("order_status").isin(*OVERDUE_STATUSES)
        & (F.col("estimated_delivery_date") < F.lit(data_end))
    )


# COMMAND ----------

# DBTITLE 1,Regular grid and causal gap fill


def regular_grid(
    df: DataFrame, *, keys: list[str], ts_col: str, step_seconds: int
) -> DataFrame:
    """One row per key and step between each key's first and last timestamp."""
    span = df.groupBy(*keys).agg(F.min(ts_col).alias("_a"), F.max(ts_col).alias("_b"))
    grid = span.select(
        *keys,
        F.explode(
            F.sequence("_a", "_b", F.expr(f"INTERVAL {int(step_seconds)} SECONDS"))
        ).alias(ts_col),
    )
    return grid.join(df, [*keys, ts_col], "left")


def causal_fill(
    df: DataFrame,
    *,
    keys: list[str],
    ts_col: str,
    value_col: str,
    cap_hours: float,
    method: str = "locf",
    climatology: DataFrame | None = None,
) -> DataFrame:
    """Fill a null with earlier values only, up to cap_hours after the last
    observation. Adds `<v>_filled` and `<v>_gap_hours`; original in `<v>_raw`.
    Methods: locf, locf_diurnal (needs climatology keys + hour_of_day, month,
    climatology_value), linear_extrapolation."""
    v = value_col
    w = Window.partitionBy(*keys).orderBy(ts_col)
    wc = w.rowsBetween(Window.unboundedPreceding, 0)
    base = df.withColumn(f"{v}_raw", F.col(v))
    obs_ts = F.when(F.col(v).isNotNull(), F.col(ts_col))
    base = base.withColumn("_last_ts", F.last(obs_ts, ignorenulls=True).over(wc))
    base = base.withColumn("_last_val", F.last(F.col(v), ignorenulls=True).over(wc))
    gap_h = (F.col(ts_col).cast("long") - F.col("_last_ts").cast("long")) / 3600.0
    base = base.withColumn("_gap_h", gap_h)
    cand = F.col("_last_val")
    if method == "locf_diurnal":
        if climatology is None:
            raise ValueError("locf_diurnal needs a climatology frame")
        clim = climatology.select(
            *keys,
            F.col("hour_of_day").alias("_hod"),
            F.col("month").alias("_mon"),
            F.col("climatology_value").alias("_clim_now"),
        )
        base = (
            base.withColumn("_hod", F.hour(ts_col))
            .withColumn("_mon", F.month(ts_col))
            .join(clim, [*keys, "_hod", "_mon"], "left")
        )
        w2 = (
            Window.partitionBy(*keys)
            .orderBy(ts_col)
            .rowsBetween(Window.unboundedPreceding, 0)
        )
        base = base.withColumn(
            "_clim_last",
            F.last(
                F.when(F.col(v).isNotNull(), F.col("_clim_now")), ignorenulls=True
            ).over(w2),
        )
        cand = F.col("_last_val") + (F.col("_clim_now") - F.col("_clim_last"))
    elif method == "linear_extrapolation":
        obs = base.filter(F.col(v).isNotNull())
        wo = Window.partitionBy(*keys).orderBy(ts_col)
        obs = obs.select(
            *keys,
            ts_col,
            (
                (F.col(v) - F.lag(v).over(wo))
                / (
                    (F.col(ts_col).cast("long") - F.lag(ts_col).over(wo).cast("long"))
                    / 3600.0
                )
            ).alias("_slope_obs"),
        )
        base = base.join(obs, [*keys, ts_col], "left")
        base = base.withColumn(
            "_slope", F.last("_slope_obs", ignorenulls=True).over(wc)
        )
        cand = F.col("_last_val") + F.coalesce(F.col("_slope"), F.lit(0.0)) * F.col(
            "_gap_h"
        )
    fillable = (
        F.col(v).isNull()
        & F.col("_last_val").isNotNull()
        & (F.col("_gap_h") <= F.lit(float(cap_hours)))
    )
    out = (
        base.withColumn(f"{v}_filled", fillable)
        .withColumn(
            f"{v}_gap_hours",
            F.when(F.col(v).isNull(), F.col("_gap_h")).cast("double"),
        )
        .withColumn(v, F.when(fillable, cand).otherwise(F.col(v)))
    )
    drop = [
        c
        for c in out.columns
        if c
        in (
            "_last_ts",
            "_last_val",
            "_gap_h",
            "_hod",
            "_mon",
            "_clim_now",
            "_clim_last",
            "_slope",
            "_slope_obs",
        )
    ]
    return out.drop(*drop)


GAP_LIMIT_DATASET = "gap_limits"


def load_gap_limits(ecosystem: str = "energy") -> dict:
    """Final limits from the evaluation rows of imputer_parameters when present,
    else the caps. A row holds the cap, the final limit and the scores as JSON."""
    limits = dict(GAP_LIMIT_CAPS_HOURS)
    full = ml_fqn("imputer_parameters", ecosystem)
    if spark.catalog.tableExists(full):
        rows = (
            read_ml("imputer_parameters", ecosystem=ecosystem)
            .filter(F.col("dataset_id") == GAP_LIMIT_DATASET)
            .collect()
        )
        for r in rows:
            final = _json.loads(r["parameters"]).get("final_limit_hours")
            if final is not None:
                limits[r["column_name"]] = min(
                    float(final), GAP_LIMIT_CAPS_HOURS.get(r["column_name"], 0)
                )
    return limits


# COMMAND ----------

# DBTITLE 1,Null profile, missing indicators, drop rule


def null_rates(df: DataFrame, cols: list[str] | None = None) -> dict:
    """Null share per column in one pass."""
    cols = cols or df.columns
    row = df.agg(
        *[F.avg(F.col(c).isNull().cast("double")).alias(c) for c in cols]
    ).first()
    return {c: (0.0 if row[c] is None else float(row[c])) for c in cols}


def count_rows(frame: DataFrame, **conditions) -> dict:
    """The rows of a frame and, for each named condition, the rows that meet it, in one
    pass: {"rows": n, name: n_of_name}. A row whose condition is null does not meet it."""
    row = frame.agg(
        F.count(F.lit(1)).alias("rows"),
        *[
            F.sum(F.when(condition, 1).otherwise(0)).alias(name)
            for name, condition in conditions.items()
        ],
    ).first()
    return {name: int(row[name] or 0) for name in row.asDict()}


def rows_dropped(frame: DataFrame, keep) -> int:
    """The rows of a frame that a filter on the condition `keep` drops, in one pass."""
    counted = count_rows(frame, kept=keep)
    return counted["rows"] - counted["kept"]


def columns_to_drop(
    rates: dict, *, threshold: float = NULL_DROP_THRESHOLD, exempt: set | None = None
) -> list[str]:
    """Columns at or above the threshold (always at 1.0); exempt ones stay."""
    exempt = exempt or set()
    return sorted(
        c for c, r in rates.items() if c not in exempt and (r >= threshold or r >= 1.0)
    )


# COMMAND ----------

# DBTITLE 1,Fitted imputers -- fit on the training partition only


def apply_category_levels(
    df: DataFrame,
    col: str,
    levels: list,
    *,
    unknown: str = "unknown",
    rare: str = "other",
) -> DataFrame:
    return df.withColumn(
        col,
        F.when(F.col(col).isNull(), F.lit(unknown))
        .when(F.col(col).cast("string").isin(levels), F.col(col).cast("string"))
        .otherwise(F.lit(rare)),
    )


def _np():
    import numpy as np

    return np


def static_impute_scores(
    pdf,
    target: str,
    features: list[str],
    group_cols: list[str],
    *,
    seed: int = 42,
    mask_fraction: float = 0.2,
    k: int = 5,
) -> dict:
    """Mask known values, refill with each method, return MAE per method.
    pdf is a small pandas frame (driver side, guarded by size)."""
    np = _np()
    if len(pdf) > 1_000_000:
        raise RuntimeError("static imputation is for small entity tables only")
    known = pdf[pdf[target].notna()].reset_index(drop=True)
    rng = np.random.default_rng(seed)
    mask = rng.random(len(known)) < mask_fraction
    train, test = known[~mask], known[mask]
    scores = {}
    med = train.groupby(group_cols)[target].median()
    overall = float(train[target].median())
    pred = test.set_index(group_cols).index.map(lambda i: med.get(i, overall))
    scores["group_median"] = float(
        np.mean(np.abs(np.asarray(pred, float) - test[target].values))
    )
    scores["knn"] = float(
        np.mean(
            np.abs(_knn_predict(train, test, target, features, k) - test[target].values)
        )
    )
    scores["regression"] = float(
        np.mean(
            np.abs(_ols_predict(train, test, target, features) - test[target].values)
        )
    )
    return scores


def _standardise(train, test, features):
    np = _np()
    a = train[features].astype(float).fillna(train[features].astype(float).median())
    b = test[features].astype(float).fillna(train[features].astype(float).median())
    mu, sd = a.mean(), a.std().replace(0, 1.0)
    return ((a - mu) / sd).values, ((b - mu) / sd).values, np


def _knn_predict(train, test, target, features, k):
    a, b, np = _standardise(train, test, features)
    y = train[target].values
    out = np.empty(len(b))
    for i in range(0, len(b), 2000):
        d = ((b[i : i + 2000, None, :] - a[None, :, :]) ** 2).sum(axis=2)
        idx = np.argpartition(d, kth=min(k, d.shape[1] - 1), axis=1)[:, :k]
        out[i : i + 2000] = y[idx].mean(axis=1)
    return out


def _ols_predict(train, test, target, features):
    a, b, np = _standardise(train, test, features)
    a1 = np.hstack([a, np.ones((len(a), 1))])
    b1 = np.hstack([b, np.ones((len(b), 1))])
    coef, *_ = np.linalg.lstsq(a1, train[target].values, rcond=None)
    return b1 @ coef


def static_impute_predict(
    train,
    target_frame,
    target: str,
    features: list[str],
    method: str,
    group_cols: list[str],
    k: int = 5,
):
    """Predictions for target_frame rows using a method fitted on train rows."""
    np = _np()
    if method == "group_median":
        med = train.groupby(group_cols)[target].median()
        overall = float(train[target].median())
        idx = target_frame.set_index(group_cols).index
        return np.asarray(idx.map(lambda i: med.get(i, overall)), float)
    if method == "knn":
        return _knn_predict(train, target_frame, target, features, k)
    return _ols_predict(train, target_frame, target, features)


# COMMAND ----------

# DBTITLE 1,Calendar helpers (rule-based holidays)


def easter_sunday(year: int) -> _dt.date:
    a, b, c = year % 19, year // 100, year % 100
    d, e = b // 4, b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i, k = c // 4, c % 4
    lval = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * lval) // 451
    month = (h + lval - 7 * m + 114) // 31
    day = ((h + lval - 7 * m + 114) % 31) + 1
    return _dt.date(year, month, day)


# Fixed-date holidays by country, plus Easter offsets in days.
HOLIDAY_RULES = {
    "DE": {
        "fixed": [(1, 1), (5, 1), (10, 3), (12, 25), (12, 26)],
        "easter": [-2, 1, 39, 50],
    },
    "AT": {
        "fixed": [
            (1, 1),
            (1, 6),
            (5, 1),
            (8, 15),
            (10, 26),
            (11, 1),
            (12, 8),
            (12, 25),
            (12, 26),
        ],
        "easter": [1, 39, 50, 60],
    },
    "LU": {
        "fixed": [
            (1, 1),
            (5, 1),
            (5, 9),
            (6, 23),
            (8, 15),
            (11, 1),
            (12, 25),
            (12, 26),
        ],
        "easter": [1, 39, 50],
    },
    "PL": {
        "fixed": [
            (1, 1),
            (1, 6),
            (5, 1),
            (5, 3),
            (8, 15),
            (11, 1),
            (11, 11),
            (12, 25),
            (12, 26),
        ],
        "easter": [0, 1, 49, 60],
    },
    # Brazil: national days only. Carnival Monday and Tuesday are optional days (see
    # CARNIVAL_EASTER_OFFSETS), Corpus Christi is left out (sources disagree), and 20
    # November is not a national day before 2024.
    "BR": {
        "fixed": [
            (1, 1),
            (4, 21),
            (5, 1),
            (9, 7),
            (10, 12),
            (11, 2),
            (11, 15),
            (12, 25),
        ],
        "easter": [-2],
    },
}
CARNIVAL_EASTER_OFFSETS = {"BR": [-48, -47]}
MARKET_AREA_COUNTRY = {
    "de_lu": "DE",
    "fifty_hertz": "DE",
    "amprion": "DE",
    "tennet_de": "DE",
    "transnetbw": "DE",
    "pse_poland": "PL",
}


def holiday_dates(country: str, year: int) -> list[_dt.date]:
    rule = HOLIDAY_RULES[country]
    easter = easter_sunday(year)
    out = [_dt.date(year, m, d) for m, d in rule["fixed"]]
    out += [easter + _dt.timedelta(days=o) for o in rule["easter"]]
    return sorted(set(out))


def black_friday(year: int) -> _dt.date:
    """The day after the fourth Thursday of November."""
    first = _dt.date(year, 11, 1)
    return first + _dt.timedelta(days=(3 - first.weekday()) % 7 + 22)


def country_calendar(country: str, date_from: str, date_to: str) -> DataFrame:
    """One row per local date of a country with the weekday (Sunday is 1), the weekend,
    month, holiday, bridge-day, Carnival and Black Friday week (three days either side)
    flags. Every flag follows from the date alone, so the calendar clock holds."""
    first, last = (_dt.date.fromisoformat(d) for d in (date_from, date_to))
    years = range(first.year - 1, last.year + 2)
    holidays = {d for y in years for d in holiday_dates(country, y)}
    carnival = {
        easter_sunday(y) + _dt.timedelta(days=o)
        for y in years
        for o in CARNIVAL_EASTER_OFFSETS.get(country, [])
    }
    fridays = [black_friday(y) for y in years]
    day = _dt.timedelta(days=1)
    rows = []
    for i in range((last - first).days + 1):
        d = first + _dt.timedelta(days=i)
        bridge = (d.weekday() == 0 and d + day in holidays) or (
            d.weekday() == 4 and d - day in holidays
        )
        rows.append(
            (
                d,
                d.isoweekday() % 7 + 1,
                d.isoweekday() >= 6,
                d.month,
                d in holidays,
                bridge,
                d in carnival,
                any(abs((d - f).days) <= 3 for f in fridays),
            )
        )
    return spark.createDataFrame(
        rows,
        "local_date date, day_of_week int, is_weekend boolean, month int, "
        "is_holiday boolean, is_bridge_day boolean, is_carnival boolean, "
        "is_black_friday_week boolean",
    )


# COMMAND ----------

# DBTITLE 1,Wind unit selection and the unit to control-zone chain
WIND_OFFSHORE_PATTERN = "offshore|off_shore|auf_see|see"
OPERATING_STATES = ("operating", "decommissioned", "provisionally_shutdown")


def wind_units(gu: DataFrame) -> DataFrame:
    """Wind units of Gold generation_unit with an offshore flag."""
    return gu.filter(F.col("wind_onshore_or_offshore").isNotNull()).withColumn(
        "is_offshore",
        F.col("offshore_sea_area").isNotNull()
        | F.lower(F.col("wind_onshore_or_offshore")).rlike(WIND_OFFSHORE_PATTERN),
    )


def normalise_zone_key(col):
    return F.regexp_replace(F.lower(F.trim(col)), r"[^a-z0-9]", "")


def zone_code_frame() -> DataFrame:
    """The control zone to market area map of the spec file as a frame."""
    return spark.createDataFrame(
        [tuple(row) for row in ML_SPEC["zone_code_map"]],
        "control_zone_key string, market_area_code string, control_zone_name string",
    )


def unit_zone_map(units: DataFrame, connection_points: DataFrame, zone_map: DataFrame):
    """unit_id -> market_area_code through location -> connection point ->
    control zone. Multi-zone locations and units without a location or zone are
    kept with a status and no zone."""
    cp = connection_points.filter(
        F.col("location_id").isNotNull() & F.col("control_zone").isNotNull()
    )
    loc = cp.groupBy("location_id").agg(
        F.countDistinct("control_zone").alias("n_zones"),
        F.first("control_zone").alias("control_zone"),
    )
    zm = zone_map.select("control_zone_key", "market_area_code")
    j = (
        units.select("unit_id", "location_id")
        .join(loc, "location_id", "left")
        .withColumn("control_zone_key", normalise_zone_key(F.col("control_zone")))
        .join(zm, "control_zone_key", "left")
    )
    return j.select(
        "unit_id",
        F.when(F.col("n_zones") == 1, F.col("market_area_code")).alias(
            "market_area_code"
        ),
        F.when(F.col("location_id").isNull(), F.lit("no_location"))
        .when(F.col("n_zones").isNull(), F.lit("no_zone"))
        .when(F.col("n_zones") > 1, F.lit("multi_zone_location"))
        .when(F.col("market_area_code").isNull(), F.lit("zone_not_mapped"))
        .otherwise(F.lit("zoned"))
        .alias("zone_status"),
    )


# COMMAND ----------

# DBTITLE 1,Session time zone and local-day timestamps


def set_utc_session() -> None:
    spark.conf.set("spark.sql.session.timeZone", "UTC")


def local_day_start_utc(date_col: str):
    """UTC instant of local midnight (Europe/Berlin) for a local date column."""
    return F.to_utc_timestamp(F.col(date_col).cast("timestamp"), PROJECT_TIMEZONE)


def local_day_hours(date_col: str):
    """23, 24 or 25 for a local date."""
    nxt = F.to_utc_timestamp(
        F.date_add(F.col(date_col), 1).cast("timestamp"), PROJECT_TIMEZONE
    )
    return (nxt.cast("long") - local_day_start_utc(date_col).cast("long")) / 3600.0


# COMMAND ----------

# DBTITLE 1,Assembled dataset SQL and contract derivation

PROVENANCE_COLUMNS = (
    "dataset_id",
    "dataset_version",
    "ecosystem",
    "_ml_loaded_at",
    "_ml_run_id",
)
CALENDAR_COLUMNS = (
    "day_of_week",
    "is_weekend",
    "month",
    "day_of_year",
    "iso_week",
    "year",
    "is_holiday",
    "is_bridge_day",
    "is_carnival",
    "is_black_friday_week",
    "local_day_hours",
    "hour_of_day",
    "quarter_of_hour",
    "commissioning_month_number",
)
DERIVED_SUFFIXES_ML = ("_is_missing", "_filled", "_gap_hours", "_raw", "_imputed")
# Gene profile columns that name a drug target class: biology, never a label.
BIOLOGICAL_TARGET_PREFIXES = ("target_class",)


def is_target_column(column: str) -> bool:
    """A column that holds a label: its name starts with `target_`, and it is no
    column of a biological target class."""
    return column.startswith("target_") and not column.startswith(
        BIOLOGICAL_TARGET_PREFIXES
    )


def assembled_frame(
    target: DataFrame,
    joins: list[tuple],
    *,
    drop: list[str] | None = None,
    extra: dict | None = None,
) -> DataFrame:
    """The target rows plus feature frames joined at the dataset grain, in memory
    (no view is stored). joins: (frame, keys) or (frame, keys, columns_to_drop);
    provenance columns of every side are dropped; `extra` adds derived columns
    (name -> expression); `drop` removes columns of the target frame."""
    out = target.drop(*PROVENANCE_COLUMNS, *(drop or []))
    for join in joins:
        frame, keys, *rest = join
        skip = [*PROVENANCE_COLUMNS, *(rest[0] if rest else [])]
        out = out.join(
            frame.drop(*[c for c in skip if c in frame.columns]), keys, "left"
        )
    for name, expression in (extra or {}).items():
        out = out.withColumn(name, expression)
    return out


def is_label_derived(column: str, declared=(), like=()) -> bool:
    """A column the spec declares label-derived: listed by name, or named by a part
    of its name (`label_derived_like`, for families of columns such as the
    population frequency columns of one source)."""
    return column in declared or any(part in column for part in like)


def derive_contract(
    columns: list[str],
    *,
    keys: list[str],
    time_col: str | None,
    static: tuple = (),
    registry: tuple = (),
    perfect_prognosis: tuple = (),
    context: tuple = (),
    group_col: str | None = None,
    overrides: dict | None = None,
    label_derived: tuple = (),
    label_derived_like: tuple = (),
    default_clock: str = "derived_from_earlier",
) -> tuple[list, list, list]:
    """(contract rows, null-class rows, defaulted columns) from column names.
    contract row: (column, role, clock, lag_days, source_table, notes);
    null-class row: (column, class, method, parameters). A declared label-derived
    column gets the role label_derived and is no feature."""
    overrides = overrides or {}
    contract, classes, defaulted = [], [], []
    for c in columns:
        if c in PROVENANCE_COLUMNS:
            continue
        if c in overrides:
            role, clock, lag = overrides[c]
        elif c in keys:
            role, clock, lag = "key", None, None
        elif c == time_col:
            role, clock, lag = "time", None, None
        elif group_col and c == group_col:
            role, clock, lag = "group", None, None
        elif not is_target_column(c) and is_label_derived(
            c, label_derived, label_derived_like
        ):
            role, clock, lag = "label_derived", None, None
        elif is_target_column(c):
            role, clock, lag = "target", None, None
        elif (
            c == "provenance_tier" or c == "as_of_ts" or c.endswith(DERIVED_SUFFIXES_ML)
        ):
            role, clock, lag = "flag", None, None
        elif _re.search(r"_lag(\d+)d?$", c):
            role, clock = "feature", "observation_realised"
            lag = int(_re.search(r"_lag(\d+)d?$", c).group(1))
        elif c.startswith("forecast_"):
            role, clock, lag = "feature", "publication_before_day", None
        elif c.startswith(("prefix_", "seq_")):
            role, clock, lag = "feature", "session_prefix", None
        elif c.startswith(("user_hist_", "lapse_")):
            role, clock, lag = "feature", "user_history_before_session", None
        elif c.startswith("product_pop_"):
            role, clock, lag = "feature", "derived_from_earlier", None
        elif c in CALENDAR_COLUMNS:
            role, clock, lag = "feature", "calendar", None
        elif c in static:
            role, clock, lag = "feature", "static_registry", None
        elif c in registry:
            role, clock, lag = "feature", "registry_effective", None
        elif c in perfect_prognosis:
            role, clock, lag = "feature", "perfect_prognosis", None
        elif c in context:
            role, clock, lag = "feature", "context_window", None
        else:
            role, clock, lag = "feature", default_clock, None
            defaulted.append(c)
        contract.append((c, role, clock, lag, None, None))
        if role == "target":
            classes.append((c, "F", "drop_rows_without_target", None))
        elif role == "feature":
            k = (
                "C"
                if clock == "static_registry"
                else ("A" if clock == "calendar" else "B")
            )
            m = {
                "C": "group_median_or_unknown",
                "A": "none_expected",
                "B": "leave_null_with_flag",
            }[k]
            classes.append((c, k, m, None))
    return contract, classes, defaulted


# COMMAND ----------

# DBTITLE 1,Configuration constants
USED_PARTITIONS = ("train", "validation", "test")
NUMERIC_TYPES = ("double", "float", "int", "bigint", "smallint", "tinyint")
FIT_BATCH_AGGREGATES = 400
FIT_BATCH_TEXT_COLUMNS = 25

# COMMAND ----------

# DBTITLE 1,The partitioned rows of a dataset


def load_partitioned(assembled: DataFrame) -> DataFrame:
    """The assembled rows of the used partitions; embargo and excluded rows are
    dropped. The partition, fold and group columns are stored with the rows."""
    return assembled.drop("diagnostic_group").filter(
        F.col("partition").isin(*USED_PARTITIONS)
    )


def contract_names(contract: list[tuple], role: str) -> list[str]:
    """The column names of one role in contract rows (column_name, role, ...)."""
    return [row[0] for row in contract if row[1] == role]


# COMMAND ----------

# DBTITLE 1,The fits of a dataset -- the final fit and every fold in one pass


def fit_memberships(mode: str, calendar_key: str | None, date_col: str | None) -> dict:
    """Fit id -> the condition that selects its training rows; -1 is the final fit
    (the whole train partition), 0 and up are the folds of the scheme."""
    train = F.col("partition") == "train"
    fits = {-1: train}
    if mode == "rolling":
        for k in range(len(ROLLING_BLOCKS[calendar_key])):
            fits[k] = rolling_train_condition(date_col, calendar_key, k)
    elif mode == "grouped":
        for k in range(GROUPED_FOLDS):
            fits[k] = train & (F.col("fold_id") != k)
    return fits


def _member(condition):
    return F.when(condition, F.lit(1)).otherwise(F.lit(0))


def fit_medians(
    df: DataFrame, cols: list[str], group_cols: list[str], fits: dict
) -> tuple[dict, dict]:
    """Median per column, overall and per group, for every fit, in one pass per
    batch of columns. A fit reads only its own training rows. Returns the
    parameters and the number of training rows per fit id."""
    ids = list(fits)
    df = df.filter(fits[-1])
    counts = [F.sum(_member(fits[j])).alias(f"n{i}") for i, j in enumerate(ids)]
    first = df.agg(*counts).first()
    params = {j: {"group_cols": group_cols, "overall": {}, "groups": {}} for j in ids}
    size = max(1, FIT_BATCH_AGGREGATES // len(ids))
    for start in range(0, len(cols), size):
        batch = cols[start : start + size]
        aggs = [
            F.percentile_approx(F.when(fits[j], F.col(c)), 0.5).alias(f"m{i}_{b}")
            for i, j in enumerate(ids)
            for b, c in enumerate(batch)
        ]
        row = df.agg(*aggs).first()
        for i, j in enumerate(ids):
            for b, c in enumerate(batch):
                params[j]["overall"][c] = row[f"m{i}_{b}"]
        if not group_cols:
            continue
        for r in df.groupBy(*group_cols).agg(*aggs, *counts).collect():
            key = tuple(r[g] for g in group_cols)
            for i, j in enumerate(ids):
                if r[f"n{i}"]:
                    entry = params[j]["groups"].setdefault(
                        key, dict(zip(group_cols, key))
                    )
                    for b, c in enumerate(batch):
                        entry[c] = r[f"m{i}_{b}"]
    for j in ids:
        params[j]["groups"] = list(params[j]["groups"].values())
    return params, {j: int(first[f"n{i}"] or 0) for i, j in enumerate(ids)}


def fit_levels(df: DataFrame, cols: list[str], fits: dict) -> dict:
    """Most frequent levels of every text column for every fit (at least
    CATEGORY_MIN_COUNT training rows, at most CATEGORY_MAX_LEVELS); everything else
    becomes the rare level when applied. One pass per batch of columns."""
    ids = list(fits)
    levels = {j: {c: [] for c in cols} for j in ids}
    members = [_member(fits[j]).alias(f"m{i}") for i, j in enumerate(ids)]
    rows = df.filter(fits[-1])
    for start in range(0, len(cols), FIT_BATCH_TEXT_COLUMNS):
        batch = cols[start : start + FIT_BATCH_TEXT_COLUMNS]
        pairs = []
        for c in batch:
            name, ident = c.replace("'", "''"), c.replace("`", "``")
            pairs.append(f"'{name}', cast(`{ident}` as string)")
        stack = f"stack({len(batch)}, {', '.join(pairs)}) as (column_name, value)"
        stacked = rows.select(F.expr(stack), *members).filter(
            F.col("value").isNotNull()
        )
        counted = stacked.groupBy("column_name", "value").agg(
            *[F.sum(F.col(f"m{i}")).alias(f"n{i}") for i in range(len(ids))]
        )
        top = F.col("n0")
        for i in range(1, len(ids)):
            top = F.greatest(top, F.col(f"n{i}"))
        counted = counted.filter(top >= CATEGORY_MIN_COUNT)
        keep = F.lit(False)
        for i in range(len(ids)):
            order = Window.partitionBy("column_name").orderBy(
                F.col(f"n{i}").desc(), F.col("value")
            )
            counted = counted.withColumn(f"r{i}", F.row_number().over(order))
            keep = keep | (
                (F.col(f"n{i}") >= CATEGORY_MIN_COUNT)
                & (F.col(f"r{i}") <= CATEGORY_MAX_LEVELS)
            )
        for r in counted.filter(keep).collect():
            for i, j in enumerate(ids):
                n, rank = r[f"n{i}"], r[f"r{i}"]
                if n >= CATEGORY_MIN_COUNT and rank <= CATEGORY_MAX_LEVELS:
                    levels[j][r["column_name"]].append(r["value"])
    return {j: {c: sorted(v) for c, v in by.items()} for j, by in levels.items()}


def apply_group_medians(df: DataFrame, cols: list[str], params: dict) -> DataFrame:
    """Add `<col>_imputed` = value, else group median, else overall median."""
    gc = params["group_cols"]
    out = df
    if gc and params["groups"]:
        ref = spark.createDataFrame(
            [
                tuple([g[k] for k in gc] + [g[c] for c in cols])
                for g in params["groups"]
            ],
            [*gc, *[f"_gm_{c}" for c in cols]],
        )
        out = out.join(F.broadcast(ref), gc, "left")
    for c in cols:
        gm = F.col(f"_gm_{c}") if (gc and params["groups"]) else F.lit(None)
        out = out.withColumn(
            f"{c}_imputed",
            F.coalesce(F.col(c), gm, F.lit(params["overall"][c])).cast("double"),
        )
    return out.drop(*[f"_gm_{c}" for c in cols])


# COMMAND ----------

# DBTITLE 1,Record the fitted parameters and the null classes


def _imputer_rows(params, numeric, categorical):
    rows = []
    for c in numeric:
        rows.append(
            (
                c,
                "group_median",
                {
                    "group_cols": params["numeric"]["group_cols"],
                    "overall": params["numeric"]["overall"].get(c),
                    "groups": [
                        {k: g[k] for k in [*params["numeric"]["group_cols"], c]}
                        for g in params["numeric"]["groups"]
                    ][:500],
                },
            )
        )
    for c in categorical:
        rows.append((c, "category_levels", {"levels": params["categorical"][c][:500]}))
    return rows


def merge_null_classes(
    dataset_id: str,
    ecosystem: str,
    declared: list[tuple],
    updates: list[tuple],
    rates: dict | None = None,
) -> None:
    """Write the null classes of a dataset in one write: the declared classes of the
    contract, with the fitted `updates` on top; `rates` (see
    `register_null_classes`) go into the same write."""
    merged = {c: (c, k, m, p) for c, k, m, p in declared}
    for c, k, m, p in updates:
        merged[c] = (c, k, m, p)
    register_null_classes(dataset_id, ecosystem, list(merged.values()), rates)


# COMMAND ----------

# DBTITLE 1,Split, fit, transform


def _fitted_null_classes(
    drop: list[str],
    numeric: list[str],
    categorical: list[str],
    feats: list[str],
    group_cols: list[str],
) -> list[tuple]:
    """The null classes that the fit decides: dropped, imputed and flagged columns."""
    return (
        [
            (c, "A", "dropped_at_null_threshold", {"threshold": NULL_DROP_THRESHOLD})
            for c in drop
        ]
        + [(c, "C", "group_median", {"group_cols": group_cols}) for c in numeric]
        + [(c, "C", "unknown_level", None) for c in categorical]
        + [
            (c, "B", "leave_null_with_flag", None)
            for c in feats
            if c not in numeric and c not in categorical
        ]
    )


def _null_rate_decisions(rates: dict, classed: set, drop: list[str]) -> dict:
    """column -> (null rate of the training rows, decision of the fit)."""
    return {
        c: (
            float(r),
            "exempt_missingness_is_signal"
            if c in classed
            else "drop"
            if c in drop
            else "keep_indicator_impute_if_beats_baseline"
            if r >= 0.5
            else "keep",
        )
        for c, r in rates.items()
    }


def fit_transform(
    assembled: DataFrame,
    dataset_id: str,
    ecosystem: str,
    *,
    group_cols: list[str],
    features: list[str],
    classes: list[tuple],
    fold_mode: str = "none",
    calendar_key: str | None = None,
    date_col: str | None = None,
    impute: bool = True,
    exempt: tuple = (),
    rid: str,
    source: str,
) -> DataFrame:
    """Apply the null rule, fit imputers on the training partition only, apply
    them to every partition and record final and per-fold parameters. `features` and
    `classes` are the feature columns and the declared null classes of the contract;
    the null classes are written once, here, with the decisions of the fit."""
    df = load_partitioned(assembled)
    if not impute:
        # no imputation, but a feature with no value in any row is dropped like in
        # the fitted path; a column with some values stays as the source has it
        feats = [c for c in features if c in df.columns]
        classed = {c for c, k, _m, _p in classes if k in ("D", "F")}
        rates = null_rates(df, feats) if feats else {}
        empty = columns_to_drop(rates, threshold=1.0, exempt=classed | set(exempt))
        merge_null_classes(
            dataset_id,
            ecosystem,
            classes,
            [
                (c, "A", "dropped_at_null_threshold", {"threshold": 1.0})
                if c in empty
                else (c, "A", "no_imputation", None)
                for c in features
            ],
        )
        print(f"{dataset_id}: dropped {len(empty)} empty column(s) {empty[:10]}")
        return df.drop(*empty)
    feats = [c for c in features if c in df.columns]
    train = df.filter(F.col("partition") == "train")
    rates = null_rates(train, feats)
    classed = {c for c, k, _m, _p in classes if k in ("D", "F")}
    drop = columns_to_drop(rates, exempt=classed | set(exempt))
    df = df.drop(*drop)
    feats = [c for c in feats if c not in drop]
    dtypes = dict(df.dtypes)
    numeric = [c for c in feats if dtypes[c] in NUMERIC_TYPES and rates[c] > 0]
    categorical = [c for c in feats if dtypes[c] == "string"]
    print(
        f"{dataset_id}: dropped {len(drop)} column(s) {drop[:10]}; imputing {len(numeric)} numeric, {len(categorical)} categorical"
    )

    fits = fit_memberships(fold_mode, calendar_key, date_col)
    medians, n_rows = fit_medians(df, numeric, group_cols, fits)
    levels = fit_levels(df, categorical, fits)
    folds = [
        (
            j,
            _imputer_rows(
                {"numeric": medians[j], "categorical": levels[j]}, numeric, categorical
            ),
            n_rows[j],
        )
        for j in fits
    ]
    record_imputers(dataset_id, ecosystem, folds)
    final = {"numeric": medians[-1], "categorical": levels[-1]}

    out = df
    for c in numeric:
        out = out.withColumn(f"{c}_is_missing", F.col(c).isNull())
    if numeric:
        out = apply_group_medians(out, numeric, final["numeric"])
    for c in categorical:
        out = apply_category_levels(out, c, final["categorical"][c])
    merge_null_classes(
        dataset_id,
        ecosystem,
        classes,
        _fitted_null_classes(drop, numeric, categorical, feats, group_cols),
        rates=_null_rate_decisions(rates, classed, drop),
    )
    return out


# COMMAND ----------

# DBTITLE 1,Declare, build and finish datasets


def declare_dataset(
    dataset_id: str, columns: list[str]
) -> tuple[list[str], list[tuple], list[tuple]]:
    """Register the manifest row and the feature contract of a dataset from the spec
    file and the columns of its frame. Returns the columns that got the default
    clock, the contract rows and the declared null classes; the fit writes the null
    classes once, with its decisions."""
    spec = dataset_spec(dataset_id)
    eco = spec["ecosystem"]
    rules = spec.get("contract", {})
    label_inputs = rules.get("label_inputs", [])
    contract, classes, defaulted = derive_contract(
        [c for c in columns if c not in label_inputs],
        keys=spec["grain"],
        time_col=spec.get("time_col"),
        static=tuple(rules.get("static", ())),
        registry=tuple(rules.get("registry", ())),
        perfect_prognosis=tuple(rules.get("perfect_prognosis", ())),
        context=tuple(rules.get("context", ())),
        group_col=spec.get("group_col"),
        overrides={k: tuple(v) for k, v in rules.get("overrides", {}).items()},
        label_derived=tuple(spec.get("label_derived", ())),
        label_derived_like=tuple(spec.get("label_derived_like", ())),
        default_clock=DEFAULT_CLOCK[eco],
    )
    contract += [
        (
            c,
            "label_input",
            "observation_realised",
            0,
            None,
            "defines the target; excluded from the dataset",
        )
        for c in label_inputs
    ]
    register_feature_contract(dataset_id, eco, contract)
    register_dataset(dataset_id, status="assembled")
    return defaulted, contract, classes


def build_dataset(
    dataset_id: str,
    frame: DataFrame,
    *,
    rid: str,
    source: str,
    fitted: list,
    blocks: list | None = None,
) -> None:
    """The whole build of one dataset from its assembled frame: the heavy frame is
    computed once and written with its partition, fold and group columns (stage 1),
    the contract, the split manifest and the fit read those rows, and the final rows
    replace them in the family table. `fitted` collects (dataset id, ecosystem,
    status) for the one manifest update of the caller."""
    spec = dataset_spec(dataset_id)
    eco = spec["ecosystem"]
    component = f"ml/{eco}/{dataset_id}"
    label_inputs = spec.get("contract", {}).get("label_inputs", [])
    grain = list(spec["grain"])
    columns = frame.columns
    assembled_rows = write_dataset_rows(
        add_ml_provenance(partition_frame(frame, dataset_id), dataset_id, eco, rid),
        dataset_id,
        source=source,
        component=component + "/assembled",
        rid=rid,
    )
    assembled = read_dataset(dataset_id).select(*columns, *PARTITION_COLUMNS)
    # the same pass counts the rows of the used partitions: the fit drops the embargo
    # and excluded rows, so the fitted rows are compared with these rows, and the
    # grain stays unique when they are equal (no second scan of the fitted plan)
    used_rows = assert_unique_grain(
        assembled,
        grain,
        component=component,
        source=source,
        rid=rid,
        partition_col="partition",
    )
    assert_no_forbidden_columns(
        assembled.drop(*label_inputs), component=component, source=source, rid=rid
    )
    defaulted, contract, classes = declare_dataset(dataset_id, columns)
    if defaulted:
        print(f"WARN {dataset_id}: columns given the default clock:", defaulted)
    write_dataset_partitions(assembled, dataset_id)
    fit = spec["fit"]
    out = fit_transform(
        assembled.drop(*label_inputs),
        dataset_id,
        eco,
        group_cols=fit["group_cols"],
        features=contract_names(contract, "feature"),
        classes=classes,
        fold_mode=fit["fold_mode"],
        calendar_key=fit["calendar_key"],
        date_col=fit["date_col"],
        impute=fit["impute"],
        rid=rid,
        source=source,
    )
    out = add_ml_provenance(out, dataset_id, eco, rid)
    assert_no_forbidden_columns(out, component=component, source=source, rid=rid)
    fitted_rows = write_dataset_rows(
        out, dataset_id, source=source, component=component + "/fit", rid=rid
    )
    check(
        component,
        source,
        "fit_keeps_the_used_rows",
        fitted_rows == used_rows,
        detail=(
            f"assembled={assembled_rows} used_partitions={used_rows} "
            f"fitted={fitted_rows}"
        ),
        metric_value=float(fitted_rows),
        rid=rid,
    )
    fitted.append((dataset_id, eco, "fitted"))
    final = read_dataset(dataset_id).select(*out.columns)
    targets = contract_names(contract, "target")
    inspected = inspect_ml_table(
        final,
        dataset_table(dataset_id),
        ecosystem=eco,
        partition_col="partition",
        target_col=targets[0] if targets else None,
    )
    write_ml_findings(
        eco, "build__" + dataset_id, dataset_id, [*inspected, *(blocks or [])]
    )


def build_datasets(
    frames: dict,
    *,
    rid: str,
    source: str,
    blocks: dict | None = None,
    rebuild: tuple = (),
):
    """Build the datasets of `frames` (dataset id -> assembled frame) that are out of
    date, in order: those whose stored build fingerprint differs from the current one
    (see `build_fingerprint`), and those that were never built. `rebuild` overrides
    it: dataset ids build exactly those, `(REBUILD_ALL,)` builds all of `frames`
    (needed after a change of the Gold data, which the fingerprint does not see).
    `blocks` holds extra findings blocks per dataset (the dropped target rows). The
    spec is checked against every chosen frame first; one problem stops the run before
    any write. The family of each dataset is reopened once, so a rerun after a freeze
    works; the gate freezes the family again at its next Delta version. The manifest
    status and fingerprint of the fitted datasets are updated once at the end, also
    after a failure."""
    unknown = [d for d in rebuild if d != REBUILD_ALL and d not in frames]
    if unknown:
        raise RuntimeError(
            f"REBUILD names datasets this notebook does not build: {unknown}"
        )
    ensure_registry_columns()
    current = {name: build_fingerprint(name, frame) for name, frame in frames.items()}
    if rebuild:
        chosen = [d for d in frames if selected_by_rebuild(d, rebuild)]
    else:
        chosen = stale_datasets(current)
    print(f"build {len(chosen)} of {len(frames)} datasets: {chosen}")
    if not rebuild:
        print(f"current, not built: {[d for d in frames if d not in chosen]}")
    if not chosen:
        return
    frames = {name: frames[name] for name in chosen}
    problems = [
        p for name, frame in frames.items() for p in spec_problems(name, frame.columns)
    ]
    if problems:
        detail = "; ".join(problems)
        raise RuntimeError(f"spec and frames disagree, nothing written: {detail}")
    by_family = {}
    for dataset_id in frames:
        spec = dataset_spec(dataset_id)
        by_family.setdefault((spec["ecosystem"], spec["family"]), dataset_id)
    for dataset_id in by_family.values():
        reopen_family(dataset_id)
    fitted = []
    try:
        for dataset_id, frame in frames.items():
            print(f"=== {dataset_id}")
            with batched_logs():
                build_dataset(
                    dataset_id,
                    frame,
                    rid=rid,
                    source=source,
                    fitted=fitted,
                    blocks=(blocks or {}).get(dataset_id),
                )
    finally:
        set_dataset_statuses(fitted, fingerprints=current)


def print_dataset_status(ecosystem: str, datasets) -> None:
    """One line for each dataset: its id and the status of its manifest row."""
    manifest = read_ml("dataset_manifest", ecosystem=ecosystem)
    for dataset_id in datasets:
        row = manifest.filter(F.col("dataset_id") == dataset_id).first()
        print(dataset_id, row["status"])


def register_waiting_datasets(ecosystem: str) -> None:
    """Register the datasets that are declared but not built (a status in the spec)."""
    for name, spec in ML_SPEC["datasets"].items():
        if spec["ecosystem"] == ecosystem and spec.get("registered_only"):
            register_dataset(name)
            print(f"registered {name}: {spec['status']}")


def write_stored_table(
    df: DataFrame,
    table: str,
    ecosystem: str,
    *,
    key_cols: list[str],
    source: str,
    component: str,
    rid: str,
    section: str = "stored",
    target_col: str | None = None,
    blocks: list | None = None,
) -> None:
    """One table that is kept (a shared target, a shared feature, a helper): the
    provenance, the grain and forbidden-column gates, the write, the findings."""
    out = add_ml_provenance(df, table, ecosystem, rid)
    assert_unique_grain(out, key_cols, component=component, source=source, rid=rid)
    assert_no_forbidden_columns(out, component=component, source=source, rid=rid)
    check(
        component,
        source,
        "non_empty",
        out.limit(1).count() > 0,
        detail="no rows produced; check the input filters",
        rid=rid,
    )
    write_ml(
        out, table, ecosystem=ecosystem, source=source, component=component, rid=rid
    )
    inspected = inspect_ml_table(
        read_ml(table, ecosystem=ecosystem),
        table,
        ecosystem=ecosystem,
        target_col=target_col,
    )
    write_ml_findings(
        ecosystem, f"{section}__{table}", table, [*inspected, *(blocks or [])]
    )


# COMMAND ----------

# DBTITLE 1,Findings export (src/findings/ml_findings/<source>.md)


def write_ml_findings(
    source: str, notebook_key: str, section_title: str, blocks: list
) -> None:
    """The ML findings file of an ecosystem: the Silver writer with the ML stage."""
    write_silver_findings(source, notebook_key, section_title, blocks, stage=ML_STAGE)


# COMMAND ----------

# DBTITLE 1,Common inspection


def inspect_ml_table(
    df_after: DataFrame,
    table: str,
    *,
    ecosystem: str,
    df_before: DataFrame | None = None,
    partition_col: str | None = None,
    target_col: str | None = None,
) -> list:
    """Schema, volume, per-column null rate, forbidden columns and, when the frame
    carries a partition, rows and target coverage per partition. One pass over the
    frame; the grain is proved by the writers before the write."""
    rows: list[tuple] = []
    full = ml_fqn(table, ecosystem)
    cols = df_after.columns

    def add(category, name, metric, observed, expected, status, severity, details=""):
        rows.append(
            (category, name, metric, observed, expected, status, severity, details)
        )

    add("schema", "column_count", "count", float(len(cols)), None, "INFO", "INFO")
    bad = [c for c in cols if c in CLASS_E_COLUMNS]
    add(
        "schema",
        "class_e_columns",
        "count",
        float(len(bad)),
        0.0,
        "PASS" if not bad else "FAIL",
        "INFO" if not bad else "CRITICAL",
        f"columns={bad}",
    )
    partitioned = bool(partition_col) and partition_col in cols
    with_target = partitioned and bool(target_col) and target_col in cols
    aggs = [F.count(F.lit(1)).alias("_rows")]
    aggs += [F.count(F.col(f"`{c}`")).alias(f"_filled{i}") for i, c in enumerate(cols)]
    if with_target:
        aggs += [
            F.count(target_col).alias("_target_n"),
            F.expr(f"avg(try_cast(`{target_col}` AS DOUBLE))").alias("_target_mean"),
        ]
    stats = (
        df_after.groupBy(partition_col).agg(*aggs).collect()
        if partitioned
        else [df_after.agg(*aggs).first()]
    )
    n_after = sum(int(r["_rows"]) for r in stats)
    add("volume", "row_count", "rows", float(n_after), None, "INFO", "INFO")
    if df_before is not None:
        n_before = df_before.count()
        add(
            "volume",
            "input_output_reconciliation",
            "row_delta",
            float(n_after - n_before),
            float(n_before),
            "INFO",
            "INFO",
            f"before={n_before} after={n_after}",
        )
    for i, c in enumerate(cols):
        filled = sum(int(r[f"_filled{i}"]) for r in stats)
        rate = 0.0 if n_after == 0 else (n_after - filled) / n_after
        add("completeness", f"null_rate:{c}", "null_rate", rate, None, "INFO", "INFO")
    if partitioned:
        for r in stats:
            target_n = r["_target_n"] if with_target else None
            target_mean = r["_target_mean"] if with_target else None
            add(
                "partitions",
                f"partition:{r[partition_col]}",
                "rows",
                float(r["_rows"]),
                None,
                "INFO",
                "INFO",
                f"target_n={target_n} target_mean={target_mean}",
            )

    print(f"inspected {full}: {n_after} rows, {len(cols)} columns")
    return check_blocks(rows)


# COMMAND ----------

# DBTITLE 1,Columns that give the label away
# a group of fewer rows than this counts at the base error: a key is pure by size
PROXY_MIN_GROUP = 50
PROXY_BUCKETS = 50
# a column, or a tree of this depth, that makes at most this share of the errors of
# the best constant guess gives the label away
PROXY_ERROR_SHARE = 0.02
# the listed (not failing) tier: a column that halves the errors of the best constant
PROXY_LISTED_ERROR_SHARE = 0.5
PROXY_TREE_DEPTH = 3


def _group_codes(series):
    """Group number of every row: quantile bucket of a number, level of a text; the
    null rows form their own group (-1)."""
    import pandas as pd

    if pd.api.types.is_bool_dtype(series):
        series = series.astype("float64")
    if pd.api.types.is_numeric_dtype(series):
        try:
            codes = pd.qcut(series, q=PROXY_BUCKETS, duplicates="drop").cat.codes
        except ValueError:
            codes = series.rank(method="dense").fillna(-1)
        return codes.to_numpy()
    return series.astype("category").cat.codes.to_numpy()


def _tree_column(series):
    """The column as floats for a tree; a null row is the lowest value."""
    import numpy as np
    import pandas as pd

    if pd.api.types.is_bool_dtype(series):
        series = series.astype("float64")
    if pd.api.types.is_numeric_dtype(series):
        values = series.astype("float64").to_numpy()
    else:
        values = series.astype("category").cat.codes.to_numpy().astype("float64")
        return np.where(values < 0, -1e9, values)
    return np.where(np.isnan(values), -1e9, values)


def _group_error_share(codes, y) -> float:
    """Share of the rows a guess by group gets wrong, relative to the best constant
    guess. A group of fewer than PROXY_MIN_GROUP rows is counted at the base error."""
    import pandas as pd

    n = len(y)
    base = min(y.mean(), 1.0 - y.mean())
    if n == 0 or base == 0:
        return 1.0
    grouped = pd.DataFrame({"g": codes, "y": y}).groupby("g")["y"].agg(["size", "sum"])
    big = grouped[grouped["size"] >= PROXY_MIN_GROUP]
    if len(big) < 2:
        return 1.0
    wrong = (
        big[["sum", "size"]].assign(other=big["size"] - big["sum"]).min(axis=1).sum()
    )
    small = n - big["size"].sum()
    return float((wrong + small * base) / n / base)


def _binary_labels(frame, target: str):
    """The 0/1 labels of a pandas frame as an array; None when the label has a null,
    is not binary or has one class only."""
    y = frame[target]
    if y.isna().any() or set(y.unique()) - {0, 1}:
        return None
    y = y.astype("int64")
    return y.to_numpy() if y.nunique() == 2 else None


def single_column_proxies(frame, target: str, columns, share: float) -> list:
    """(column, error share) of the columns whose groups (null rows included) make at
    most `share` of the errors of the best constant guess, sorted by the share. A
    label that is not binary, or that has one class only, returns an empty list."""
    labels = _binary_labels(frame, target)
    if labels is None:
        return []
    found = []
    for c in (c for c in columns if c in frame.columns and c != target):
        error = _group_error_share(_group_codes(frame[c]), labels)
        if error <= share:
            found.append((c, error))
    return sorted(found, key=lambda pair: pair[1])


def label_proxy_columns(frame, target: str, columns) -> list:
    """(column, how) of the columns that give a binary label away: one column whose
    groups (null rows included) predict it almost exactly, or the columns used by a
    shallow tree that does. `frame` is a pandas frame of train rows. A label that is
    not binary, or that has one class only, returns an empty list."""
    import numpy as np

    labels = _binary_labels(frame, target)
    if labels is None:
        return []
    names = [c for c in columns if c in frame.columns and c != target]
    found = [
        (c, "one column")
        for c, _error in single_column_proxies(frame, target, names, PROXY_ERROR_SHARE)
    ]
    try:
        from sklearn.model_selection import train_test_split
        from sklearn.tree import DecisionTreeClassifier
    except ImportError:
        return found
    # a number keeps its order, a text its level number; a null row is the lowest
    matrix = np.column_stack([_tree_column(frame[c]) for c in names])
    x_fit, x_test, y_fit, y_test = train_test_split(
        matrix, labels, test_size=0.3, random_state=43, stratify=labels
    )
    tree = DecisionTreeClassifier(max_depth=PROXY_TREE_DEPTH, random_state=43)
    tree.fit(x_fit, y_fit)
    base = min(y_test.mean(), 1.0 - y_test.mean())
    wrong = float((tree.predict(x_test) != y_test).mean())
    if base > 0 and wrong <= PROXY_ERROR_SHARE * base:
        weight = tree.feature_importances_
        used = [names[i] for i in np.argsort(-weight) if weight[i] > 0]
        seen = {c for c, _how in found}
        how = f"tree of depth {PROXY_TREE_DEPTH}"
        found += [(c, how) for c in used if c not in seen]
    return found


# a label with more distinct values than this is read as a number
PROXY_MAX_CLASSES = 30


def label_kind(frame, target: str):
    """'binary', 'multiclass' or 'regression' for the labelled rows of a pandas frame;
    None when fewer than two values are left. A text that is all numbers (a decimal
    column read by Spark) counts as a number."""
    import pandas as pd

    y = frame[target].dropna()
    if y.nunique() < 2:
        return None
    if set(y.unique()) <= {0, 1}:
        return "binary"
    numeric = (
        y if pd.api.types.is_numeric_dtype(y) else pd.to_numeric(y, errors="coerce")
    )
    if numeric.notna().all() and y.nunique() > PROXY_MAX_CLASSES:
        return "regression"
    return "multiclass"


def tree_error_share(frame, target: str, columns, depth: int = PROXY_TREE_DEPTH):
    """(share, used columns) of a shallow tree on `columns`: its held-out error relative
    to the error of the best constant guess (the majority class, or the median for a
    number). Rows without a label are left out. (None, []) when no label kind, no column
    or no scikit-learn is there. Works for binary, multiclass and number labels."""
    import numpy as np
    import pandas as pd

    names = [c for c in columns if c in frame.columns and c != target]
    kind = label_kind(frame, target)
    if kind is None or not names:
        return None, []
    try:
        from sklearn.model_selection import train_test_split
        from sklearn.tree import DecisionTreeClassifier, DecisionTreeRegressor
    except ImportError:
        return None, []
    rows = frame[frame[target].notna()]
    matrix = np.column_stack([_tree_column(rows[c]) for c in names])
    if kind == "regression":
        y = pd.to_numeric(rows[target], errors="coerce").astype("float64").to_numpy()
        x_fit, x_test, y_fit, y_test = train_test_split(
            matrix, y, test_size=0.3, random_state=43
        )
        tree = DecisionTreeRegressor(max_depth=depth, random_state=43).fit(x_fit, y_fit)
        base = float(np.abs(y_test - np.median(y_fit)).mean())
        wrong = float(np.abs(tree.predict(x_test) - y_test).mean())
    else:
        y = rows[target].astype("category").cat.codes.to_numpy()
        try:
            parts = train_test_split(
                matrix, y, test_size=0.3, random_state=43, stratify=y
            )
        except ValueError:
            parts = train_test_split(matrix, y, test_size=0.3, random_state=43)
        x_fit, x_test, y_fit, y_test = parts
        tree = DecisionTreeClassifier(max_depth=depth, random_state=43).fit(
            x_fit, y_fit
        )
        base = float((y_test != np.bincount(y_fit).argmax()).mean())
        wrong = float((tree.predict(x_test) != y_test).mean())
    if base <= 0:
        return None, []
    weight = tree.feature_importances_
    used = [names[i] for i in np.argsort(-weight) if weight[i] > 0]
    return wrong / base, used


# COMMAND ----------

# DBTITLE 1,Configuration constants
ERA5_HEIGHT_M = 100.0  # the height of the ERA5 wind speed
EARTH_RADIUS_KM = 6371.0

# COMMAND ----------

# DBTITLE 1,Distance


def haversine_km(lat1, lon1, lat2, lon2):
    p1, p2 = F.radians(lat1), F.radians(lat2)
    dphi = F.radians(lat2 - lat1)
    dlmb = F.radians(lon2 - lon1)
    a = F.sin(dphi / 2) ** 2 + F.cos(p1) * F.cos(p2) * F.sin(dlmb / 2) ** 2
    return F.lit(2 * EARTH_RADIUS_KM) * F.asin(F.sqrt(a))


# COMMAND ----------

# DBTITLE 1,ERA5 cells and the daily wind of a cell


def era5_cells(dim_place: DataFrame) -> DataFrame:
    """One row per ERA5 grid cell with its coordinates and the 100 m height. The ERA5
    city places of the logistics weather share the source and are no grid cells."""
    return dim_place.filter(
        (F.col("source_system") == "era5")
        & (F.col("location_role") == "grid_cell")
        & F.col("latitude").isNotNull()
        & F.col("longitude").isNotNull()
    ).select(
        F.col("location_key").alias("place_key"),
        "name",
        "latitude",
        "longitude",
        F.lit(ERA5_HEIGHT_M).alias("sensor_height_m"),
    )


def cell_day_wind(daily: DataFrame, date_from: str, date_to: str) -> DataFrame:
    """Mean wind speed and mean speed cubed per ERA5 cell and local date (the long
    rows of `weather_daily` as two columns), with the height of the reanalysis."""
    return (
        daily.filter(
            (F.col("source_system") == "era5")
            & (F.col("variable") == "wind_speed_100m")
            & F.col("local_date").between(date_from, date_to)
        )
        .groupBy(F.col("location_key").alias("place_key"), "local_date")
        .agg(
            F.max(F.when(F.col("statistic") == "mean", F.col("value"))).alias(
                "speed_mean"
            ),
            F.max(F.when(F.col("statistic") == "cubed_mean", F.col("value"))).alias(
                "speed_cubed_mean"
            ),
        )
        .filter(F.col("speed_mean").isNotNull() & F.col("speed_cubed_mean").isNotNull())
        .withColumn("sensor_height_m", F.lit(ERA5_HEIGHT_M))
        .withColumn("month", F.trunc("local_date", "month"))
    )


# COMMAND ----------

# DBTITLE 1,Unit to station weights and monthly capacity


def unit_station_weights(
    units: DataFrame, stations: DataFrame, *, k: int, cap_km: float, decay_km=None
):
    """Weight of each of a unit's k nearest stations within cap_km; weights sum
    to one per unit. Inverse distance, or exp(-d/decay_km) when decay_km is set."""
    s = stations.select(
        F.col("place_key"),
        F.col("latitude").alias("s_lat"),
        F.col("longitude").alias("s_lon"),
    )
    d = units.select("unit_id", "latitude", "longitude").crossJoin(F.broadcast(s))
    d = d.withColumn(
        "distance_km",
        haversine_km(
            F.col("latitude"), F.col("longitude"), F.col("s_lat"), F.col("s_lon")
        ),
    ).filter(F.col("distance_km") <= cap_km)
    w = Window.partitionBy("unit_id").orderBy("distance_km")
    d = d.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") <= k)
    raw = (
        F.exp(-F.col("distance_km") / F.lit(float(decay_km)))
        if decay_km
        else F.lit(1.0) / F.greatest(F.col("distance_km"), F.lit(1.0))
    )
    d = d.withColumn("_w", raw)
    tot = Window.partitionBy("unit_id")
    return d.withColumn("weight", F.col("_w") / F.sum("_w").over(tot)).select(
        "unit_id", "place_key", "distance_km", "weight"
    )


def unit_months(units: DataFrame, date_from: str, date_to: str) -> DataFrame:
    """Units alive at the start of each month (commissioned, not yet decommissioned).
    The two dates of `units` are local days (`with_register_days`)."""
    months = units.select(
        "unit_id",
        "market_area_code",
        "capacity_net_kw",
        "hub_height_m",
        "commissioning_date",
        "final_decommissioning_date",
        F.explode(
            F.sequence(
                F.trunc(F.lit(date_from).cast("date"), "month"),
                F.trunc(F.lit(date_to).cast("date"), "month"),
                F.expr("INTERVAL 1 MONTH"),
            )
        ).alias("month"),
    )
    return months.filter(
        (F.col("commissioning_date") <= F.col("month"))
        & (
            F.col("final_decommissioning_date").isNull()
            | (F.col("final_decommissioning_date") > F.col("month"))
        )
    ).drop("commissioning_date", "final_decommissioning_date")


def zone_station_weights(
    umonths: DataFrame, weights: DataFrame, heights: DataFrame, alpha: float
) -> DataFrame:
    """Per zone, station, sensor height and month: capacity weight (w0), shear
    adjusted weight (w1) and cubed adjusted weight (w3)."""
    h = heights.select("place_key", "sensor_height_m").distinct()
    j = (
        umonths.join(weights, "unit_id", "inner")
        .join(h, "place_key", "inner")
        .withColumn("_cw", F.col("capacity_net_kw") * F.col("weight"))
        .withColumn(
            "_f", F.pow(F.col("hub_height_m") / F.col("sensor_height_m"), F.lit(alpha))
        )
    )
    return j.groupBy("market_area_code", "place_key", "sensor_height_m", "month").agg(
        F.sum("_cw").alias("w0"),
        F.sum(F.col("_cw") * F.col("_f")).alias("w1"),
        F.sum(F.col("_cw") * F.pow(F.col("_f"), F.lit(3.0))).alias("w3"),
    )


# COMMAND ----------

# DBTITLE 1,Zone-day wind and radiation


def zone_wind_daily(
    sday: DataFrame, zw: DataFrame, *, min_covered: float = 0.5
) -> DataFrame:
    """Capacity-weighted, shear-adjusted zone wind per local date. Weights are
    renormalised over the stations that reported that day (zone level)."""
    total = (
        zw.groupBy("market_area_code", "place_key", "month")
        .agg(F.max("w0").alias("w0"))
        .groupBy("market_area_code", "month")
        .agg(F.sum("w0").alias("w0_all"))
    )
    j = sday.join(zw, ["place_key", "sensor_height_m", "month"], "inner")
    agg = j.groupBy("market_area_code", "local_date", "month").agg(
        F.sum(F.col("w1") * F.col("speed_mean")).alias("_num1"),
        F.sum(F.col("w3") * F.col("speed_cubed_mean")).alias("_num3"),
        F.sum("w0").alias("_w0"),
        F.countDistinct("place_key").alias("stations_used"),
    )
    out = agg.join(total, ["market_area_code", "month"], "inner")
    cov = F.col("_w0") / F.col("w0_all")
    ok = cov >= F.lit(min_covered)
    return out.select(
        "market_area_code",
        "local_date",
        F.when(ok, F.col("_num1") / F.col("_w0")).alias("wind_speed_adjusted_mean"),
        F.when(ok, F.col("_num3") / F.col("_w0")).alias(
            "wind_speed_cubed_adjusted_mean"
        ),
        cov.alias("covered_weight_share"),
        "stations_used",
    )


def station_day_radiation(radiation: DataFrame, date_from: str, date_to: str):
    hourly = radiation.filter(
        (F.col("source_system") == "dwd")
        & F.col("local_date").between(date_from, date_to)
    ).select(
        F.col("location_key").alias("place_key"),
        "local_date",
        F.col("global_radiation_w_per_m2").alias("radiation"),
    )
    return (
        hourly.filter(F.col("radiation").isNotNull())
        .groupBy("place_key", "local_date")
        .agg(F.count("*").alias("n_hours"), F.avg("radiation").alias("radiation_mean"))
        .filter(F.col("n_hours") >= 20)
    )


def zone_radiation_daily(
    rday: DataFrame, centroids: DataFrame, stations: DataFrame, *, k: int, cap_km: float
):
    """Zone radiation per local date from the k nearest stations of the zone
    centroid, weights renormalised over the stations present that day."""
    s = stations.select(
        "place_key",
        F.col("latitude").alias("s_lat"),
        F.col("longitude").alias("s_lon"),
    )
    d = centroids.crossJoin(F.broadcast(s)).withColumn(
        "distance_km",
        haversine_km(
            F.col("centroid_lat"), F.col("centroid_lon"), F.col("s_lat"), F.col("s_lon")
        ),
    )
    d = d.filter(F.col("distance_km") <= cap_km)
    w = Window.partitionBy("market_area_code").orderBy("distance_km")
    d = d.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") <= k)
    d = d.withColumn(
        "weight", F.lit(1.0) / F.greatest(F.col("distance_km"), F.lit(1.0))
    )
    tot = d.groupBy("market_area_code").agg(F.sum("weight").alias("w_all"))
    j = rday.join(
        d.select("market_area_code", "place_key", "weight"), "place_key", "inner"
    )
    agg = j.groupBy("market_area_code", "local_date").agg(
        F.sum(F.col("weight") * F.col("radiation_mean")).alias("_num"),
        F.sum("weight").alias("_w"),
        F.countDistinct("place_key").alias("stations_used"),
    )
    out = agg.join(tot, "market_area_code", "inner")
    return out.select(
        "market_area_code",
        "local_date",
        (F.col("_num") / F.col("_w")).alias("global_radiation_mean_w_per_m2"),
        (F.col("_w") / F.col("w_all")).alias("covered_weight_share"),
        "stations_used",
    )
