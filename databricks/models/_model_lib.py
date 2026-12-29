# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # MODEL LIBRARY
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** November 2026
# MAGIC
# MAGIC **Purpose:** everything the model notebooks share, pulled in with `%run
# MAGIC ./_model_lib` (`../_model_lib` from a stage folder). Definitions only; the one side effect is adding the model
# MAGIC library folder to the import path. Libraries such as torch and lightgbm are imported
# MAGIC inside the builders, so a missing one becomes a recorded skip, never an import
# MAGIC error.
# MAGIC
# MAGIC Covers, in this order: the plumbing (the tasks of the task file, frozen-dataset
# MAGIC reads, feature resolution, the feature encoder, the isolated candidate runner,
# MAGIC result recording, MLflow logging, the metrics and the gate `guard`; no model logic);
# MAGIC the baselines and candidates of every paradigm and `run_task`; the evaluation
# MAGIC plumbing and the evaluator of every paradigm (the held-out partition is read here
# MAGIC and in the evaluation notebook only); the approval rules, the model card and
# MAGIC findings text, the registry rules and the reproducibility check; the monitoring
# MAGIC rules, the window reads and the scoring of a request.

# COMMAND ----------

# DBTITLE 1,Start of the run time
import time as _time

RUN_STARTED = _time.time()

# COMMAND ----------

# DBTITLE 1,ML shared library (read_ml, ml_fqn, check, user_hash_bucket, ...)
# MAGIC %run ../ml/_ml_lib

# COMMAND ----------

# DBTITLE 1,Imports
import contextlib as _contextlib
import datetime as _datetime
import datetime as _dt
import gc as _gc
import hashlib as _hashlib
import hashlib as _hashlib_registry
import importlib as _importlib
import importlib.metadata as _importlib_metadata
import importlib.util as _importlib_util
import json as _json
import json as _json_operate
import json as _json_registry
import json as _json_text
import logging as _logging
import math as _math
import math as _math_operate
import math as _math_registry
import math as _math_request
import os as _os
import pickle as _pickle
import platform as _platform
import re as _re
import signal as _signal
import sys as _sys
import tempfile as _tempfile
import threading as _threading
import time as _time
import time as _time_request
import traceback as _traceback
import uuid as _uuid

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Configuration constants
MODEL_STAGE = "models"
MODEL_SCHEMA = "ml_models"
ECOSYSTEMS = tuple(ML_SCHEMAS)
MODEL_SCHEMAS = dict.fromkeys(ECOSYSTEMS, MODEL_SCHEMA)
# a check recorded per ecosystem carries the ecosystem after a colon
OTHER_ECOSYSTEM_SUFFIXES = {
    eco: tuple(f":{other}" for other in ECOSYSTEMS if other != eco)
    for eco in ECOSYSTEMS
}
TASK_SPEC = load_yaml("src/schemas/mappings/model_tasks.yml")
_TASK_DEFAULTS = TASK_SPEC.pop("defaults")
for _runner, _layer in _TASK_DEFAULTS["runner"].items():
    apply_defaults(
        {k: t for k, t in TASK_SPEC["tasks"].items() if t["runner"] == _runner}, _layer
    )
apply_defaults(TASK_SPEC["tasks"], _TASK_DEFAULTS["task"])
VOLUME_SCHEMA = "energy_ml_models"
MODEL_SEED = 42
LIBRARY_VOLUME = "model_libraries"
MODEL_SPLIT_VERSION = "e1"
ALLOWED_PARTITIONS = ("train", "validation")
SMOKE_ROWS = 4000
TRAIN_ROW_CAP = 6_000_000
NARROW_ROW_CEILING = 400_000_000
TUNE_MAX_ROWS = 500_000
TUNE_MAX_FOLDS = 3
MIN_CLASS_ROWS = 10
TUNE_HASH_FOLDS = 5
SURVIVAL_HORIZONS_YEARS = (1, 3, 5)
QUANTILES = (0.1, 0.5, 0.9)
RANK_KS = (5, 10, 20)
FORWARD_TOP_N = 2
MLFLOW_EXPERIMENT_PREFIX = "/Shared/ecrmap_models"
RESULT_COLUMNS = (
    "dataset_id string, task_id string, model_name string, family string, "
    "stage string, partition string, metric string, value double, n_rows bigint, "
    "status string, detail string, frozen_delta_version bigint, "
    "mlflow_run_id string, artifact_status string, params string, smoke boolean, "
    "run_id string, run_at timestamp"
)
RUN_CONTEXT_COLUMNS = (
    "task_id string, dataset_id string, smoke boolean, "
    "run_id string, status string, notebook_path string, job_id string, "
    "job_run_id string, frozen_delta_version bigint, data_notes string, "
    "library_versions string, detail string, recorded_at timestamp"
)
MODEL_DDL = {
    "evaluation_spec": (
        "dataset_id string, spec_key string, spec_value string, run_id string, "
        "recorded_at timestamp"
    ),
    "candidate_results": RESULT_COLUMNS,
    "candidate_selection": (
        "task_id string, dataset_id string, model_name string, family string, "
        "rank int, primary_metric string, primary_value double, is_baseline boolean, "
        "mlflow_run_id string, frozen_delta_version bigint, run_id string, "
        "selected_at timestamp"
    ),
    "library_availability": (
        "library string, version string, available boolean, checked_at timestamp"
    ),
    "task_run_context": RUN_CONTEXT_COLUMNS,
    "evaluation_run_context": RUN_CONTEXT_COLUMNS,
    "evaluation_results": (
        "dataset_id string, task_id string, model_name string, family string, "
        "stage string, partition string, metric string, value double, "
        "validation_value double, n_rows bigint, status string, detail string, "
        "frozen_delta_version bigint, mlflow_run_id string, smoke boolean, "
        "run_id string, run_at timestamp"
    ),
    "evaluation_flags": (
        "task_id string, model_name string, stage string, flag string, "
        "detail string, value double, threshold double, run_id string, "
        "flagged_at timestamp"
    ),
    "approval_spec": (
        "rule_id string, rule_class string, description string, parameter string, "
        "parameter_value string, run_id string, recorded_at timestamp"
    ),
    "model_approval": (
        "task_id string, dataset_id string, model_name string, role string, "
        "rank int, decision string, restriction string, "
        "recommended_decision string, recommended_restriction string, "
        "overridden boolean, override_reason string, rules string, "
        "conditions string, segments string, notes string, primary_metric string, "
        "validation_value double, evaluated_value double, "
        "frozen_delta_version bigint, mlflow_run_id string, decided_by string, "
        "recommended_at timestamp, decided_at timestamp, run_id string"
    ),
    "model_registry": (
        "task_id string, dataset_id string, model_name string, role string, "
        "version int, lifecycle_status string, decision string, restriction string, "
        "conditions string, primary_metric string, validation_value double, "
        "frozen_delta_version bigint, mlflow_run_id string, artifact_uri string, "
        "approval_run_id string, approval_decided_at timestamp, card_path string, "
        "fit_library_versions string, reason string, run_id string, "
        "registered_at timestamp, code_version string, data_fingerprint string, "
        "artifact_sha256 string, replaces string, task_spec_hash string"
    ),
    "registry_check": (
        "task_id string, model_name string, role string, registry_version int, "
        "processor_type string, python_version string, library_versions string, "
        "reload_status string, reload_detail string, rescore_status string, "
        "recorded_value double, rescored_value double, gap_relative double, "
        "tolerance double, status string, detail string, run_id string, "
        "checked_at timestamp"
    ),
    "monitoring_spec": (
        "parameter string, parameter_value string, description string, "
        "run_id string, recorded_at timestamp"
    ),
    "reference_profile": (
        "task_id string, model_name string, registry_version int, "
        "dataset_id string, frozen_delta_version bigint, subject string, "
        "value_kind string, n_rows bigint, null_rate double, min_value double, "
        "max_value double, bin_edges string, bin_shares string, run_id string, "
        "recorded_at timestamp"
    ),
    "model_predictions": (
        "task_id string, model_name string, registry_version int, "
        "window_id string, row_key string, prediction double, "
        "prediction_label string, frozen_delta_version bigint, run_id string, "
        "scored_at timestamp"
    ),
    "monitoring_results": (
        "task_id string, model_name string, registry_version int, "
        "window_id string, check_kind string, subject string, value double, "
        "warning_threshold double, flag_threshold double, level string, "
        "n_reference bigint, n_window bigint, detail string, run_id string, "
        "measured_at timestamp"
    ),
    "monitoring_flags": (
        "task_id string, model_name string, registry_version int, "
        "window_id string, check_kind string, subject string, level string, "
        "value double, threshold double, detail string, run_id string, "
        "flagged_at timestamp"
    ),
    "monitoring_triggers": (
        "task_id string, model_name string, registry_version int, "
        "trigger_kind string, source string, condition string, detail string, "
        "value double, threshold double, run_id string, raised_at timestamp"
    ),
    "scoring_requests": (
        "request_id string, task_id string, model_name string, "
        "registry_version int, key_filter string, window_start string, "
        "window_end string, row_key string, prediction double, "
        "prediction_q10 double, prediction_q90 double, "
        "frozen_delta_version bigint, run_id string, scored_at timestamp"
    ),
}
# Several kinds of rows share one physical table (14 tables, not 19). The code keeps
# the logical table names above; a physical table holds the columns of all its kinds (a
# column of another kind is null) and a `kind` column, and a logical table reads and
# writes its own kind only.
KIND_COLUMN = "kind"
SHARED_KINDS = {
    "task_run_context": ("run_context", "fit"),
    "evaluation_run_context": ("run_context", "evaluation"),
    "evaluation_spec": ("model_spec", "evaluation"),
    "approval_spec": ("model_spec", "approval"),
    "monitoring_spec": ("model_spec", "monitoring"),
    "evaluation_flags": ("flags", "evaluation"),
    "monitoring_flags": ("flags", "monitoring"),
    "monitoring_triggers": ("flags", "trigger"),
}
# imported instead of the bare name so a partial install counts as missing
LIBRARY_PROBES = {"torch": "torch.nn", "sksurv": "sksurv.ensemble"}
LIBRARY_OTHER_DISTRIBUTIONS = {"mlflow": ("mlflow-skinny",)}
LIBRARIES = {
    "sklearn": "scikit-learn",
    "lightgbm": "lightgbm",
    "xgboost": "xgboost",
    "lifelines": "lifelines",
    "sksurv": "scikit-survival",
    "torch": "torch",
    "mlflow": "mlflow",
    "cloudpickle": "cloudpickle",
    "psutil": "psutil",
}

# COMMAND ----------

# DBTITLE 1,Tasks from the task file
TASK_FIELDS = (
    "dataset_id",
    "ecosystem",
    "paradigm",
    "task_type",
    "target",
    "baseline",
    "primary_metric",
    "higher_is_better",
    "runner",
    "fit",
    "eval",
)
TASKS = [
    {"task_id": task_id, **{k: v for k, v in entry.items()}}
    for task_id, entry in TASK_SPEC["tasks"].items()
]
TASK_BY_ID = {t["task_id"]: t for t in TASKS}
CHECK_ONLY = {
    name: {"task_id": f"{name}.check", **entry}
    for name, entry in TASK_SPEC["check_only"].items()
}
# a check-only dataset is reported like a task: the identity of the task that scores it
CHECK_TASKS = [
    {
        **TASK_BY_ID[entry["scored_by"]],
        "task_id": entry["task_id"],
        "dataset_id": entry["dataset_id"],
    }
    for entry in CHECK_ONLY.values()
]
FIT_ONLY_KEYS = tuple(TASK_SPEC["fit_only_keys"])
BLOCK_RULES = TASK_SPEC["blocks"]


def tasks_of(runner: str | tuple) -> list[dict]:
    """The tasks of one runner (or several), in the order of the task file."""
    names = (runner,) if isinstance(runner, str) else tuple(runner)
    return [t for t in TASKS if t["runner"] in names]


def eval_spec(task_id: str) -> dict:
    """The evaluation specification: the fit specification without the keys that
    only the training reads (the baseline name included)."""
    fit = TASK_BY_ID[task_id]["fit"]
    spec = {k: v for k, v in fit.items() if k not in FIT_ONLY_KEYS}
    if isinstance(spec.get("baseline"), dict):
        spec["baseline"] = {k: v for k, v in spec["baseline"].items() if k != "name"}
    return spec


# COMMAND ----------

# DBTITLE 1,Naming, run identity and registry access


def model_schema_for(ecosystem: str) -> str:
    return MODEL_SCHEMAS[ecosystem]


def physical_table(table: str) -> str:
    """The table that holds the rows of a logical table."""
    return SHARED_KINDS[table][0] if table in SHARED_KINDS else table


def table_kind(table: str) -> str | None:
    """The `kind` value of a logical table in a shared physical table, else None."""
    return SHARED_KINDS[table][1] if table in SHARED_KINDS else None


def ddl_columns(ddl: str) -> list[tuple[str, str]]:
    """(name, type) of each column of a DDL text."""
    return [tuple(part.split(" ", 1)) for part in ddl.split(", ")]


def physical_ddl(table: str) -> str:
    """The DDL of a physical table: the logical DDL, or the `kind` column and the
    union of the columns of every kind that the table holds."""
    kinds = [logical for logical, (name, _k) in SHARED_KINDS.items() if name == table]
    if not kinds:
        return MODEL_DDL[table]
    columns: dict = {}
    for logical in kinds:
        for name, kind in ddl_columns(MODEL_DDL[logical]):
            columns.setdefault(name, kind)
    parts = [f"{KIND_COLUMN} string", *(f"{n} {t}" for n, t in columns.items())]
    return ", ".join(parts)


def model_fqn(table: str, ecosystem: str) -> str:
    return f"{CATALOG}.{model_schema_for(ecosystem)}.{physical_table(table)}"


def model_run_id() -> str:
    return stage_run_id("model")


def read_model(table: str, *, ecosystem: str) -> DataFrame:
    """The rows of one ecosystem; both ecosystems share each model table. A logical
    table of a shared physical table returns its own kind and its own columns."""
    frame = spark.table(model_fqn(table, ecosystem)).filter(
        F.col(ECOSYSTEM_COLUMN) == ecosystem
    )
    kind = table_kind(table)
    if kind is None:
        return frame
    names = [name for name, _t in ddl_columns(MODEL_DDL[table])]
    return frame.filter(F.col(KIND_COLUMN) == kind).select(*names, ECOSYSTEM_COLUMN)


def row_columns(table: str, *, ecosystem: str) -> list[str]:
    """The columns of a model table that a row tuple holds (no ecosystem column)."""
    if table_kind(table) is not None:
        return [name for name, _t in ddl_columns(MODEL_DDL[table])]
    return [
        c
        for c in spark.table(model_fqn(table, ecosystem)).columns
        if c != ECOSYSTEM_COLUMN
    ]


_CREATED_TABLES: set = set()
_TABLE_FIELDS: dict = {}


def create_model_table(table: str, ddl: str, ecosystem: str) -> str:
    """Create the shared model table if it is missing; returns its full name. A table
    is created once per session."""
    full = model_fqn(table, ecosystem)
    if full in _CREATED_TABLES:
        return full
    use = physical_ddl(physical_table(table)) if table in SHARED_KINDS else ddl
    columns = ddl_with_ecosystem(use)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {full} ({columns}) USING delta")
    _CREATED_TABLES.add(full)
    return full


def _table_fields(full: str) -> list:
    """The schema fields of a model table, read once per session."""
    if full not in _TABLE_FIELDS:
        _TABLE_FIELDS[full] = list(spark.table(full).schema.fields)
    return _TABLE_FIELDS[full]


def _as_table_rows(df: DataFrame, table: str, full: str, ecosystem: str) -> DataFrame:
    """The frame in the column order of the physical table: the kind of a logical
    table is added, a column of another kind is a typed null."""
    kind = table_kind(table)
    if kind is not None:
        df = df.withColumn(KIND_COLUMN, F.lit(kind))
    df = with_ecosystem(df, ecosystem)
    have = set(df.columns)
    return df.select(
        *[
            F.col(f.name)
            if f.name in have
            else F.lit(None).cast(f.dataType).alias(f.name)
            for f in _table_fields(full)
        ]
    )


def kind_predicate(table: str, predicate: str) -> str:
    """The predicate of a logical table of a shared physical table, with its kind."""
    kind = table_kind(table)
    return predicate if kind is None else f"{KIND_COLUMN} = '{kind}' AND ({predicate})"


_ROW_BUFFER = {"open": False, "frames": {}}


def append_model_rows(
    df: DataFrame, table: str, *, ecosystem: str, immediate: bool = False
) -> None:
    """Append rows to a shared model table, in the column order of the table. Inside
    `buffered_model_rows` the rows are held and appended once at the end of the block,
    unless `immediate` is set."""
    if _ROW_BUFFER["open"] and not immediate:
        _ROW_BUFFER["frames"].setdefault((table, ecosystem), []).append(df)
        return
    full = model_fqn(table, ecosystem)
    _as_table_rows(df, table, full, ecosystem).write.format("delta").mode(
        "append"
    ).saveAsTable(full)


def flush_model_rows() -> None:
    """Append the held rows: one commit per table and ecosystem."""
    held, _ROW_BUFFER["frames"] = _ROW_BUFFER["frames"], {}
    for (table, ecosystem), frames in held.items():
        merged = frames[0]
        for frame in frames[1:]:
            merged = merged.unionByName(frame)
        append_model_rows(merged, table, ecosystem=ecosystem, immediate=True)


@_contextlib.contextmanager
def buffered_model_rows():
    """Hold the model rows of the block and append them once at its end, also when
    the block fails, so the rows of a failed task are still stored."""
    if _ROW_BUFFER["open"]:
        yield
        return
    _ROW_BUFFER["open"] = True
    try:
        yield
    finally:
        _ROW_BUFFER["open"] = False
        flush_model_rows()


def replace_model_rows(
    df: DataFrame, table: str, *, ecosystem: str, predicate: str
) -> None:
    """Replace only the registry rows of this ecosystem matching the predicate."""
    full = model_fqn(table, ecosystem)
    where = ecosystem_predicate(ecosystem, kind_predicate(table, predicate))
    (
        _as_table_rows(df, table, full, ecosystem)
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", where)
        .saveAsTable(full)
    )
    print(f"OK  {full}: rows replaced where {where}")


def delete_model_rows(table: str, ecosystem: str, predicate: str) -> None:
    """Delete the rows of this ecosystem (and kind) that match the predicate."""
    where = ecosystem_predicate(ecosystem, kind_predicate(table, predicate))
    spark.sql(f"DELETE FROM {model_fqn(table, ecosystem)} WHERE {where}")


# COMMAND ----------

# DBTITLE 1,Library availability


def library_folder() -> str:
    """One folder per processor type: compiled packages only import on their own."""
    return (
        f"/Volumes/{CATALOG}/{VOLUME_SCHEMA}/{LIBRARY_VOLUME}"
        f"/site_packages_{_platform.machine()}"
    )


def front_library_folder() -> str:
    """Packages that must win over the environment's copy (a version check reads the
    first copy on the path)."""
    return f"{library_folder()}_front"


def use_model_libraries() -> None:
    """Append the installed-once library folder; packages already present win. The
    small front folder goes first."""
    folder, front = library_folder(), front_library_folder()
    if _os.path.isdir(folder) and folder not in _sys.path:
        _sys.path.append(folder)
    if _os.path.isdir(front) and front not in _sys.path:
        _sys.path.insert(0, front)


use_model_libraries()


def library_available(name: str) -> bool:
    """True only when the library really imports; a half-copied folder does not."""
    try:
        module = _importlib.import_module(LIBRARY_PROBES.get(name, name))
    # any import failure means the library is not usable here
    except Exception:
        return False
    return getattr(module, "__file__", None) is not None


def library_version(name: str) -> str | None:
    """The installed version; a library that serverless installs under another
    distribution name (mlflow as mlflow-skinny) is found under that name."""
    for dist in (LIBRARIES.get(name, name), *LIBRARY_OTHER_DISTRIBUTIONS.get(name, ())):
        try:
            return _importlib_metadata.version(dist)
        except _importlib_metadata.PackageNotFoundError:
            continue
    return None


def missing_libraries(requires) -> list[str]:
    return [lib for lib in requires if not library_available(lib)]


# COMMAND ----------

# DBTITLE 1,Frozen dataset reads -- the test partition is never read


_MANIFESTS: dict = {}


def frozen_version(dataset_id: str, ecosystem: str) -> int:
    """The frozen Delta version of a dataset. The manifest of an ecosystem is read
    once per session."""
    if ecosystem not in _MANIFESTS:
        _MANIFESTS[ecosystem] = {
            r["dataset_id"]: r
            for r in read_ml("dataset_manifest", ecosystem=ecosystem)
            .select("dataset_id", "freeze_status", "frozen_delta_version")
            .collect()
        }
    row = _MANIFESTS[ecosystem].get(dataset_id)
    if row is None or row["freeze_status"] != "frozen":
        raise RuntimeError(
            f"{ecosystem}.{dataset_id} is not frozen; models read frozen datasets only"
        )
    return int(row["frozen_delta_version"])


class TaskContext:
    """Identity of one modelling task for one notebook run."""

    def __init__(
        self, task_id: str, rid: str, smoke: bool = False, record: bool = True
    ):
        t = TASK_BY_ID[task_id]
        self.task_id = task_id
        self.dataset_id = t["dataset_id"]
        self.ecosystem = t["ecosystem"]
        self.primary_metric = t["primary_metric"]
        self.higher_is_better = t["higher_is_better"]
        self.rid = rid
        self.smoke = bool(smoke)
        self.frozen_version = frozen_version(self.dataset_id, self.ecosystem)
        self.summary: list = []  # (model, stage, status, primary value) per result
        self.redo = False  # True: the models of an earlier run are not kept
        self.kept: dict = {}  # model name -> metrics, stored by an interrupted run
        self.component = f"models/train/{task_id}"
        if record:
            record_task_context(self, "started")

    def fingerprint(self) -> str:
        """Changes when the task file entry of this task changes."""
        return settings_fingerprint(TASK_BY_ID[self.task_id])


def assert_no_test_partition(partitions) -> None:
    bad = [p for p in partitions if p not in ALLOWED_PARTITIONS]
    if bad:
        raise RuntimeError(
            f"model notebooks may read {ALLOWED_PARTITIONS} only, asked for {bad}"
        )


def smoke_subset(df: DataFrame, rows: int = SMOKE_ROWS) -> DataFrame:
    """A few rows of each partition, enough to exercise every code path."""
    parts = [df.filter(F.col("partition") == p).limit(rows) for p in ALLOWED_PARTITIONS]
    return parts[0].unionByName(parts[1])


def _spec_strings(value) -> set:
    """Every string of a specification (names of columns among them)."""
    if isinstance(value, str):
        return {value}
    if isinstance(value, dict):
        return set().union(*(_spec_strings(v) for v in value.values()), set())
    if isinstance(value, (list, tuple)):
        return set().union(*(_spec_strings(v) for v in value), set())
    return set()


REPLACEMENT_SUFFIXES = ("_imputed", "_is_missing")


def own_columns(ctx: TaskContext, columns, spec=None) -> list[str]:
    """The columns of the dataset of a task inside its family table: the declared
    contract and null-class columns, the partition columns, the columns the
    specification names and their fitted replacements. The other datasets of the
    family add columns that hold no value for this dataset. A replacement
    (`x_imputed`, `x_is_missing`) stays only for a column the imputer of this
    dataset fitted: a family column of another dataset is empty here, and a model
    that reads it loses the real column."""
    declared = {
        r["column_name"]
        for table in ("feature_contract", "null_class_registry")
        for r in read_ml(table, ecosystem=ctx.ecosystem)
        .filter(F.col("dataset_id") == ctx.dataset_id)
        .select("column_name")
        .collect()
    }
    fitted = {
        r["column_name"]
        for r in read_ml("imputer_parameters", ecosystem=ctx.ecosystem)
        .filter(
            (F.col("dataset_id") == ctx.dataset_id)
            & (F.col("fold_id") == -1)
            & (F.col("method") == "group_median")
        )
        .select("column_name")
        .collect()
    }
    wanted = declared | set(PARTITION_COLUMNS) | _spec_strings(spec or {})
    wanted |= {f"{c}{s}" for c in wanted & fitted for s in REPLACEMENT_SUFFIXES}
    return [c for c in columns if c in wanted]


def dropped_replacements(have, kept) -> set:
    """The replacement columns (`x_imputed`, `x_is_missing`) of a family table that
    `own_columns` left out while the column `x` itself stays."""
    kept = set(kept)
    return {
        c
        for c in have
        if c not in kept
        and any(c.endswith(s) and c[: -len(s)] in kept for s in REPLACEMENT_SUFFIXES)
    }


def bundle_features(bundle) -> set:
    """The column names that a stored model reads (empty for a kind without a list)."""
    encoder = getattr(bundle, "encoder", None)
    return set(getattr(encoder, "features", None) or getattr(bundle, "features", ()))


def models_read_dropped_columns(task_id: str, smoke: bool) -> bool:
    """True when a stored model of the task reads a replacement column that the dataset
    no longer gives: it was fitted before `own_columns` kept only the fitted
    replacements, so it cannot score today's frame. The task then trains again."""
    ctx = TaskContext(task_id, "check", smoke, record=False)

    def read() -> set:
        full = ml_fqn(dataset_table(ctx.dataset_id), ctx.ecosystem)
        have = spark.sql(
            f"SELECT * FROM {full} VERSION AS OF {ctx.frozen_version} LIMIT 0"
        ).columns
        kept = own_columns(ctx, have, TASK_BY_ID[task_id]["fit"])
        return dropped_replacements(have, kept)

    dropped = _skip_read(("dropped", ctx.ecosystem, task_id), read)
    if not dropped:
        return False
    # plain dicts, as `forwarded_models` gives: `load_bundle` calls `model.get`
    models = [
        row.asDict()
        for row in read_model("candidate_results", ecosystem=ctx.ecosystem)
        .filter(
            (F.col("task_id") == task_id)
            & (F.col("smoke") == smoke)
            & (F.col("stage") != "baseline")
            & (F.col("artifact_status") == "ok")
        )
        .select("model_name", "mlflow_run_id")
        .distinct()
        .collect()
    ]
    for model in models:
        try:
            read_columns = bundle_features(load_bundle(model))
        # a model that cannot be read is named; the other models are still checked
        except Exception as exc:
            name = model["model_name"]
            print(f"WARN {task_id} {name}: not read ({type(exc).__name__})")
            continue
        found = sorted(read_columns & dropped)
        if found:
            print(f"STALE {task_id} {model['model_name']} reads {found[:3]}")
            return True
    return False


def dataset_at_version(ctx: TaskContext, spec=None) -> DataFrame:
    """The rows of the task's dataset at its frozen Delta version, with the columns
    of that dataset only."""
    full = ml_fqn(dataset_table(ctx.dataset_id), ctx.ecosystem)
    rows_of = getattr(ctx, "rows_dataset_id", ctx.dataset_id)
    df = spark.sql(f"SELECT * FROM {full} VERSION AS OF {ctx.frozen_version}").filter(
        F.col("dataset_id") == rows_of
    )
    return df.select(*own_columns(ctx, df.columns, spec))


def with_tuning_folds(df: DataFrame, key_cols) -> DataFrame:
    """Folds for tuning where the source gives none: a hash of the key columns, for
    the train rows only (a dataset without a validation partition)."""
    fold = F.pmod(
        F.xxhash64(*[F.col(c).cast("string") for c in key_cols]),
        F.lit(TUNE_HASH_FOLDS),
    ).cast("int")
    return df.withColumn(
        "fold_id",
        F.when(F.col("partition") == "train", F.coalesce(F.col("fold_id"), fold)),
    )


def read_frozen(
    ctx: TaskContext, partitions=ALLOWED_PARTITIONS, apply_smoke: bool = True
) -> DataFrame:
    """The dataset at its frozen Delta version, train and validation rows only."""
    assert_no_test_partition(partitions)
    task = TASK_BY_ID[ctx.task_id]
    df = dataset_at_version(ctx, task["fit"]).filter(
        F.col("partition").isin(*partitions)
    )
    if task["fit"].get("tuning_hash"):
        df = with_tuning_folds(df, task["fit"]["tuning_hash"])
    if task.get("read_apply_smoke") is False:
        apply_smoke = False
    return smoke_subset(df) if ctx.smoke and apply_smoke else df


LOAD_KEYS = ["market_area_code", "load_kind"]
CALENDAR_COLUMNS = [
    "day_of_week",
    "is_weekend",
    "month",
    "day_of_year",
    "iso_week",
    "is_holiday",
    "is_bridge_day",
    "local_day_hours",
]
REALISED_LAGS = [2, 7, 14]


def complete_load_features(frame, ctx):
    """The frozen features exist for one market area only. Calendar columns come
    from the calendar table for every area; realised load at least two days back
    comes from the frame itself (earlier partitions included)."""
    keys = ["market_area_code", "local_date"]
    have = [c for c in CALENDAR_COLUMNS if c in frame.columns]
    calendar = read_ml("features_calendar_market_area", ecosystem=ctx.ecosystem)
    out = frame.drop(*have).join(calendar.select(*keys, *have), keys, "left")
    realised = frame.select(
        *LOAD_KEYS, "local_date", F.col("target_value_mwh").alias("_realised")
    )
    for n in REALISED_LAGS:
        shifted = realised.select(
            *LOAD_KEYS,
            F.date_add("local_date", n).alias("local_date"),
            F.col("_realised").alias(f"realised_lag{n}"),
        )
        out = out.join(shifted, [*LOAD_KEYS, "local_date"], "left")
    return out


# COMMAND ----------

# DBTITLE 1,Feature resolution and the pandas conversion


def select_features(roles: dict, columns, *, id_features=(), drop=()) -> list[str]:
    """Contract features, with the fitted replacement where one exists.

    roles maps column -> contract role; `x_imputed` replaces `x` and
    `x_is_missing` is kept alongside it. Keys, time, target and provenance
    columns never enter; `id_features` promotes listed key columns."""
    have = set(columns)
    out: list[str] = []
    for c, r in roles.items():
        if r != "feature" or c not in have or c in drop:
            continue
        out.append(f"{c}_imputed" if f"{c}_imputed" in have else c)
        if f"{c}_is_missing" in have:
            out.append(f"{c}_is_missing")
    out += [c for c in id_features if c in have and c not in drop]
    return list(dict.fromkeys(out))


def resolve_features(
    ctx: TaskContext, columns, *, id_features=(), drop=()
) -> list[str]:
    rows = (
        read_ml("feature_contract", ecosystem=ctx.ecosystem)
        .filter(F.col("dataset_id") == ctx.dataset_id)
        .select("column_name", "role")
        .collect()
    )
    roles = {r["column_name"]: r["role"] for r in rows}
    feats = select_features(roles, columns, id_features=id_features, drop=drop)
    if not feats:
        raise RuntimeError(f"no features resolved for {ctx.dataset_id}")
    return feats


def driver_row_capacity(n_columns: int, ceiling: int) -> int:
    """Rows of this width that fit comfortably in driver memory, at most `ceiling`."""
    cap = ceiling
    if library_available("psutil"):
        import psutil

        avail = psutil.virtual_memory().available
        cap = min(cap, int(0.4 * avail / (8 * max(n_columns, 1) * 3)))
    return max(cap, 10_000)


def training_row_cap(n_columns: int) -> int:
    """Rows that fit comfortably in driver memory for this width."""
    return driver_row_capacity(n_columns, TRAIN_ROW_CAP)


class TooManyRows(RuntimeError):
    """A frame holds more rows than the driver can take. A runner with an all-rows
    path on Spark catches it; the others stop. No rows are ever dropped."""

    def __init__(self, cap: int, n_columns: int):
        super().__init__(
            f"more than {cap} rows of {n_columns} columns do not fit in driver memory"
        )
        self.cap = cap


def to_training_frame(df: DataFrame, *, key_cols: list[str], columns=None):
    """(pandas frame, row fraction). Every row is loaded; a frame above the memory-
    derived cap raises TooManyRows. The fraction is always 1.0: no row is sampled.
    `key_cols` stays for the callers."""
    cols = list(dict.fromkeys(columns or df.columns))
    d = df.select(*cols)
    cap = training_row_cap(len(cols))
    pdf = d.limit(cap + 1).toPandas()
    if len(pdf) > cap:
        raise TooManyRows(cap, len(cols))
    _note_frame(pdf, 1.0, cap=cap)
    return pdf, 1.0


# COMMAND ----------

# DBTITLE 1,Compact frames of the long session tables

# rows read from Spark at once
COMPACT_PART_ROWS = 2_000_000
COMPACT_DTYPES = {
    "text": "int32",
    "date": "datetime64[ns]",
    "time": "datetime64[ns]",
    "long": "float64",
    "number": "float32",
    "step": "int32",
    "hashed": "int64",
}


def compact_kind(type_name: str) -> str:
    """How a Spark column is held in a compact frame."""
    if type_name == "string":
        return "text"
    if type_name == "date":
        return "date"
    if type_name.startswith("timestamp"):
        return "time"
    return "long" if type_name == "bigint" else "number"


def compact_row_capacity(row_bytes: int) -> int:
    """Rows of this size that fit in driver memory with a feature matrix and the
    work arrays of a fit: three times the frame, in four fifths of the free memory."""
    if not library_available("psutil"):
        return NARROW_ROW_CEILING
    import psutil

    free = psutil.virtual_memory().available
    return min(NARROW_ROW_CEILING, int(0.8 * free / (3 * max(row_bytes, 1))))


def compact_values(values: pd.Series, kind: str, levels: dict) -> np.ndarray:
    """One column part in its compact type. Text becomes the codes of `levels`, which
    grows with every new text; a missing text is -1."""
    if kind == "text":
        codes, names = pd.factorize(values)
        ids = [levels.setdefault(str(v), len(levels)) for v in names]
        return np.array([*ids, -1], dtype="int32")[codes]
    if kind == "date":
        values = pd.to_datetime(values, unit="D")
    return values.to_numpy(dtype=COMPACT_DTYPES[kind])


def compact_frame(df: DataFrame, columns, session: str, step: str, hashed=()):
    """Every row of `df` as a small pandas frame, ordered by session and step. The rows
    are read in parts of whole sessions. A column of `hashed` is held as a 64-bit hash
    of its text, another text column as a category. No row is dropped: a frame that
    does not fit raises TooManyRows."""
    types = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    kinds = {c: compact_kind(types[c]) for c in dict.fromkeys(columns)}
    kinds |= dict.fromkeys(hashed, "hashed") | {step: "step"}
    casts = {
        "date": lambda c: F.datediff(F.col(c), F.lit("1970-01-01").cast("date")),
        "long": lambda c: F.col(c).cast("double"),
        "number": lambda c: F.col(c).cast("float"),
        "step": lambda c: F.col(c).cast("int"),
        "hashed": lambda c: F.xxhash64(F.col(c).cast("string")),
    }
    picks = [casts.get(k, F.col)(c).alias(c) for c, k in kinds.items()]
    row_bytes = sum(np.dtype(COMPACT_DTYPES[k]).itemsize for k in kinds.values())
    n = df.count()
    cap = compact_row_capacity(row_bytes)
    if n > cap:
        raise TooManyRows(cap, len(kinds))
    parts = max(1, -(-n // COMPACT_PART_ROWS))
    bucket = F.pmod(F.xxhash64(F.col(session).cast("string")), F.lit(parts))
    levels: dict = {c: {} for c in kinds}
    arrays: dict = {}
    at = 0
    for i in range(parts):
        rows = df if parts == 1 else df.filter(bucket == i)
        pdf = rows.select(*picks).toPandas().sort_values([session, step])
        if parts == 1:
            n = len(pdf)  # a smoke read may differ from its count
        if at + len(pdf) > n:
            raise RuntimeError(f"part {i + 1} of {parts}: more rows than counted ({n})")
        for c, kind in kinds.items():
            if c not in arrays:
                arrays[c] = np.empty(n, dtype=COMPACT_DTYPES[kind])
            arrays[c][at : at + len(pdf)] = compact_values(pdf[c], kind, levels[c])
        at += len(pdf)
        print(f"  .. read part {i + 1} of {parts}: {at} of {n} rows")
    if at != n:
        raise RuntimeError(f"read {at} rows, counted {n}")
    for c, kind in kinds.items():
        if kind == "text":
            arrays[c] = pd.Categorical.from_codes(arrays[c], categories=[*levels[c]])
    out = pd.DataFrame(arrays, copy=False)
    _note_frame(out, 1.0)
    return out


def session_rows(df: DataFrame, columns, spec: dict, required) -> DataFrame:
    """A compact frame of a session task: the rows with every `required` column; the
    session and the split group are held as hashes."""
    session, step = spec["session_col"], spec["step_col"]
    for c in required:
        df = df.filter(F.col(c).isNotNull())
    hashed = [session, *(c for c in ("group_key",) if c in columns)]
    return compact_frame(df, columns, session, step, hashed)


def session_partitions(df: DataFrame, columns, spec: dict, required) -> list:
    """The compact train and validation frames; a task needs rows in both."""
    out = [
        session_rows(df.filter(F.col("partition") == p), columns, spec, required)
        for p in ALLOWED_PARTITIONS
    ]
    if any(frame.empty for frame in out):
        raise RuntimeError(
            f"need train and validation rows, have {len(out[0])} / {len(out[1])}"
        )
    return out


def mapped_levels(series: pd.Series, mapping: dict, missing, dtype="int64"):
    """The mapped value of every row, `missing` for a value without one. A category
    column is mapped once per category."""
    if isinstance(series.dtype, pd.CategoricalDtype):
        found = [mapping.get(v, missing) for v in series.cat.categories]
        return np.array([*found, missing], dtype=dtype)[series.cat.codes.to_numpy()]
    found = [mapping.get(v, missing) for v in series]
    return np.array(found, dtype=dtype)


def level_counts(series: pd.Series) -> pd.Series:
    """Rows per value, most frequent first; a category without rows is left out."""
    counts = series.value_counts()
    counts.index = counts.index.astype(object)
    return counts[counts > 0]


# COMMAND ----------

# DBTITLE 1,Feature encoder


class FeatureEncoder:
    """Frame to float matrix: numeric as is, bool to 0/1, dates to days, text to
    train-fitted level codes (unseen level -> NaN). Plain Python, picklable."""

    def __init__(self, features, max_levels: int = 50, dtype: str = "float64"):
        self.features = list(features)
        self.max_levels = max_levels
        self.dtype = dtype
        self.kinds: dict = {}
        self.levels: dict = {}
        self.medians = np.zeros(len(self.features))

    @staticmethod
    def _kind(s: pd.Series) -> str:
        if s.dtype == bool:
            return "num"
        if pd.api.types.is_datetime64_any_dtype(s):
            return "date"
        if pd.api.types.is_numeric_dtype(s):
            return "num"
        if isinstance(s.dtype, pd.CategoricalDtype):
            counts = level_counts(s)
            num = pd.to_numeric(pd.Series(counts.index), errors="coerce").notna()
            share = counts.to_numpy()[num.to_numpy()].sum() / max(counts.sum(), 1)
            return "num" if counts.empty or share >= 0.95 else "cat"
        nn = s.dropna()
        if not len(nn):
            return "num"
        if isinstance(nn.iloc[0], _dt.date):
            return "date"
        num = pd.to_numeric(nn, errors="coerce")
        return "num" if num.notna().mean() >= 0.95 else "cat"

    def _column(self, pdf: pd.DataFrame, c: str) -> np.ndarray:
        s = pdf[c]
        kind = self.kinds[c]
        if isinstance(s.dtype, pd.CategoricalDtype) and kind != "date":
            names = s.cat.categories
            if kind == "num":
                numbers = pd.to_numeric(pd.Series(names, dtype=object), errors="coerce")
                mapping = dict(zip(names, numbers, strict=True))
            else:
                mapping = self.levels[c]
            return mapped_levels(s, mapping, np.nan, "float64")
        if kind == "num":
            return pd.to_numeric(s, errors="coerce").to_numpy(dtype="float64")
        if kind == "date":
            t = pd.to_datetime(s, errors="coerce")
            days = t.astype("datetime64[ns]").astype("int64") / 86_400_000_000_000
            return np.where(t.isna(), np.nan, days)
        codes = s.map(self.levels[c])
        return pd.to_numeric(codes, errors="coerce").to_numpy(dtype="float64")

    def fit(self, pdf: pd.DataFrame):
        medians = []
        for c in self.features:
            self.kinds[c] = self._kind(pdf[c])
            if self.kinds[c] == "cat":
                top = level_counts(pdf[c]).head(self.max_levels).index
                self.levels[c] = {v: i for i, v in enumerate(top)}
            values = self._column(pdf, c)
            values = values[~np.isnan(values)]
            med = float(np.median(values)) if len(values) else 0.0
            medians.append(med if np.isfinite(med) else 0.0)
        self.medians = np.array(medians, dtype="float64")
        return self

    def transform(self, pdf: pd.DataFrame, fill: bool = False) -> np.ndarray:
        mat = np.empty((len(pdf), len(self.features)), dtype=self.dtype)
        for j, c in enumerate(self.features):
            values = self._column(pdf, c)
            if fill:
                values = np.where(np.isnan(values), self.medians[j], values)
            mat[:, j] = values
        return mat


# COMMAND ----------

# DBTITLE 1,Folds inside the training partition


def fold_splits(
    pdf: pd.DataFrame,
    mode: str,
    *,
    date_col: str | None = None,
    gap_days: int = 0,
    max_folds: int = TUNE_MAX_FOLDS,
):
    """[(train mask, validation mask)] from fold_id over training rows.

    rolling: a fold trains on earlier rows only (rows without a fold are the
    earliest data), with a gap before the block; grouped: a fold trains on all
    other folds."""
    if mode == "none" or "fold_id" not in pdf.columns:
        return []
    tr_rows = (pdf["partition"] == "train").to_numpy()
    fold = pd.to_numeric(pdf["fold_id"], errors="coerce").to_numpy()
    ids = sorted(int(f) for f in np.unique(fold[np.isfinite(fold)]))[-max_folds:]
    out = []
    for f in ids:
        va = tr_rows & (fold == f)
        if mode == "rolling":
            tr = tr_rows & (~np.isfinite(fold) | (fold < f))
            if date_col and gap_days:
                d = pd.to_datetime(pdf[date_col], errors="coerce")
                start = d[va].min()
                tr = tr & (d < start - pd.Timedelta(days=gap_days)).to_numpy()
        else:
            tr = tr_rows & np.isfinite(fold) & (fold != f)
        if tr.any() and va.any():
            out.append((tr, va))
    return out


def pick_params(grid, folds, fit_score, lower_is_better: bool = True) -> dict:
    """Best parameter set by mean fold score; the first set when there are no folds."""
    if not folds or len(grid) == 1:
        return grid[0]
    best, best_score = grid[0], None
    for params in grid:
        scores = [fit_score(params, tr, va) for tr, va in folds]
        mean = float(np.nanmean(scores)) if np.isfinite(scores).any() else None
        if mean is None:
            continue
        better = best_score is None or (
            mean < best_score if lower_is_better else mean > best_score
        )
        if better:
            best, best_score = params, mean
    return best


# COMMAND ----------

# DBTITLE 1,Findings markdown (pure text, no Spark)


def _cell(value, width: int = 160) -> str:
    text = "" if value is None else str(value)
    return " ".join(text.replace("|", "/").split())[:width]


def _number(value) -> str:
    return "" if value is None else f"{float(value):.4g}"


_USER_FOLDER = _re.compile(r"(?:/Workspace)?/Users/[^/\s|]+/")
_EMAIL = _re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")


def scrub_private(text: str) -> str:
    """Remove workspace user folders and e-mail addresses from committed text."""
    return _EMAIL.sub("<email>", _USER_FOLDER.sub("/Users/<user>/", text))


def _repo_relative(path):
    """A notebook path from the repository's `databricks/` folder onwards."""
    if not path:
        return path
    i = path.find("/databricks/")
    return path[i + 1 :] if i >= 0 else path


def markdown_table(headers, rows) -> str:
    """The shared table text with a cell cut to 160 characters."""
    return table_text(headers, rows, width=160)


def _context_by_task(context, smoke: bool) -> dict:
    """Latest run's context rows per task for this mode, oldest first."""
    rows = [c for c in context or [] if bool(c["smoke"]) == smoke]
    latest = {}
    for c in sorted(rows, key=lambda c: str(c["recorded_at"])):
        latest[c["task_id"]] = c["run_id"]
    out = {}
    for c in sorted(rows, key=lambda c: str(c["recorded_at"])):
        if latest.get(c["task_id"]) == c["run_id"]:
            out.setdefault(c["task_id"], []).append(c)
    return out


def _data_note_lines(rows) -> list:
    """Bullet lines for what the models saw, from the data_ready context row."""
    ready = [r for r in rows if r["status"] == "data_ready" and r.get("data_notes")]
    if not ready:
        return []
    try:
        notes = _json.loads(ready[-1]["data_notes"])
    except ValueError:
        return []
    lines = []
    for i, n in enumerate(notes, 1):
        if "target" in n:
            for part, st in n["target"].items():
                shown = ", ".join(f"{k} {_number(v)}" for k, v in st.items())
                lines.append(f"- target, {part}: {shown}")
        elif "diagnostics" in n:
            shown = ", ".join(f"{k} {_number(v)}" for k, v in n["diagnostics"].items())
            lines.append(f"- diagnostics: {shown}")
        else:
            cap = (
                f", row cap {n['row_cap']} of {n['rows_before_cap']} rows"
                if "row_cap" in n
                else ""
            )
            lines.append(
                f"- frame {i}: {n.get('rows')} rows x {n.get('columns')} columns, "
                f"sample fraction {n.get('sample_fraction')}{cap}, rows by partition "
                f"{n.get('rows_by_partition')}, highest null rates "
                f"{n.get('highest_null_rates') or 'none'}"
            )
    return lines


TRAIN_PAIRS_LOWER = (
    ("train_mae", "mae"),
    ("train_rmse", "rmse"),
    ("train_pinball_q50", "pinball_q50"),
    ("train_log_loss", "log_loss"),
    ("train_action_mae", "action_mae"),
)
TRAIN_PAIRS_HIGHER = (
    ("train_pr_auc", "pr_auc"),
    ("train_concordance", "concordance"),
    ("train_action_agreement", "action_agreement"),
    ("train_sign_agreement", "sign_agreement"),
    ("train_skill_mae_mean", "skill_mae_mean"),
    ("train_recall_at_10", "recall_at_10"),
    ("train_ndcg_at_10", "ndcg_at_10"),
    ("train_mrr", "mrr"),
    ("train_balanced_accuracy", "balanced_accuracy"),
)


BOUNDED_PRIMARY_METRICS = (
    "pr_auc",
    "concordance",
    "balanced_accuracy",
    "action_agreement",
    "ndcg_at_10",
    "skill_mae_mean",
)
# a primary metric at or above this (bounded, higher is better), or an error of zero,
# is a score a model does not reach on honest inputs
NEAR_PERFECT = 0.995


def is_near_perfect(metric: str, higher_is_better: bool, value) -> bool:
    if value is None:
        return False
    if higher_is_better:
        return metric in BOUNDED_PRIMARY_METRICS and value >= NEAR_PERFECT
    return abs(value) < 1e-9


def _sampled_frames(rows) -> list:
    """Row fractions below 1 among the model frames of the latest data_ready row."""
    ready = [r for r in rows if r["status"] == "data_ready" and r.get("data_notes")]
    if not ready:
        return []
    try:
        notes = _json.loads(ready[-1]["data_notes"])
    except ValueError:
        return []
    return [n["sample_fraction"] for n in notes if n.get("sample_fraction", 1.0) < 1.0]


def _model_flags(tid, m, v, stage, primary, higher) -> list:
    """The flags of one model of a task: `v` maps its metrics to values."""
    flags = []
    is_baseline = stage == "baseline"
    is_candidate = stage == "candidate"
    p = v.get(primary)
    if is_near_perfect(primary, higher, p):
        flags.append((tid, m, "near-perfect score", f"{primary} = {p:.4g}"))
    for tr_key, va_key in TRAIN_PAIRS_LOWER:
        tr, va = v.get(tr_key), v.get(va_key)
        if tr is not None and va is not None and va > 0 and va > 2 * tr:
            flags.append(
                (
                    tid,
                    m,
                    "validation error far above training error",
                    f"{va_key} {va:.4g} vs {tr_key} {tr:.4g}",
                )
            )
    for tr_key, va_key in TRAIN_PAIRS_HIGHER:
        tr, va = v.get(tr_key), v.get(va_key)
        if tr is not None and va is not None and tr - va > 0.3:
            flags.append(
                (
                    tid,
                    m,
                    "validation score far below training score",
                    f"{va_key} {va:.4g} vs {tr_key} {tr:.4g}",
                )
            )
    for key in ("skill_mae", "skill_pinball_q50"):
        if key in v and v[key] <= 0:
            flags.append(
                (tid, m, "no skill over the baseline", f"{key} = {v[key]:.4g}")
            )
    for key, val in v.items():
        if is_candidate and key.startswith("skill_mae_vs_") and val <= 0:
            flags.append(
                (
                    tid,
                    m,
                    f"no skill over the {key[13:]} diagnostic",
                    f"{key} = {val:.4g}",
                )
            )
    rel = v.get("mean_error_relative")
    if rel is not None and abs(rel) > 0.25:
        flags.append(
            (
                tid,
                m,
                "biased predictions",
                f"mean error is {rel:+.0%} of the mean absolute target",
            )
        )
    ratio = v.get("pred_std_ratio")
    if ratio is not None and ratio < 0.1 and not is_baseline:
        flags.append(
            (
                tid,
                m,
                "near-constant predictions",
                f"prediction spread is {ratio:.2g} of the target spread",
            )
        )
    share = v.get("pred_positive_share")
    if share is not None and share in (0.0, 1.0) and not is_baseline:
        flags.append(
            (
                tid,
                m,
                "a single class is predicted",
                f"share of positive predictions = {share:g}",
            )
        )
    return flags


def _task_flags(t, results, rows) -> list:
    """The flags of one task; `rows` are its run-context rows (None when there are
    none)."""
    flags = []
    tid, primary, higher = t["task_id"], t["primary_metric"], t["higher_is_better"]
    by = {}
    for r in results:
        if r["task_id"] == tid:
            by.setdefault(r["model_name"], []).append(r)
    values = {}
    for m, rs in by.items():
        if rs[0]["status"] != "ok":
            label = "failed" if rs[0]["status"] == "failed" else "skipped"
            flags.append((tid, m, label, rs[0]["detail"]))
            continue
        values[m] = {
            r["metric"]: r["value"]
            for r in rs
            if r["metric"] and r["value"] is not None
        }
    for m, v in values.items():
        flags += _model_flags(tid, m, v, by[m][0]["stage"], primary, higher)
    estimable = [
        x for v in values.values() for k, x in v.items() if k.startswith("estimable__")
    ]
    if estimable and sum(estimable) / len(values) < 2:
        flags.append(
            (
                tid,
                "",
                "fewer than two classes estimable in the evaluation",
                "the primary metric rests on a single class",
            )
        )
    if any(v.get("base_rate") in (0.0, 1.0) for v in values.values()):
        flags.append(
            (
                tid,
                "",
                "single-class evaluation target",
                "validation base rate is 0 or 1",
            )
        )
    scored = {m: v[primary] for m, v in values.items() if primary in v}
    counts = {}
    for val in scored.values():
        counts.setdefault(round(val, 10), []).append(1)
    if any(len(c) >= 3 for c in counts.values()):
        flags.append(
            (
                tid,
                "",
                "identical primary metric across models",
                f"{primary} repeats on 3 or more models",
            )
        )
    base = [m for m in scored if by[m][0]["stage"] == "baseline"]
    cand = [m for m in scored if by[m][0]["stage"] == "candidate"]
    if base and cand:
        top = max if higher else min
        best_candidate = top(scored[m] for m in cand)
        floor = scored[base[0]]
        if (higher and best_candidate <= floor) or (
            not higher and best_candidate >= floor
        ):
            flags.append((tid, base[0], "no candidate beats the baseline", primary))
    if rows and _sampled_frames(rows):
        flags.append(
            (
                tid,
                "",
                "model frame is a sample of the dataset",
                f"row fraction {_sampled_frames(rows)} (memory cap)",
            )
        )
    if rows and rows[-1]["status"] != "finished":
        flags.append(
            (
                tid,
                "",
                "run did not finish",
                f"last recorded step: {rows[-1]['status']}",
            )
        )
    return flags


def findings_flags(tasks, results, context=None) -> list:
    """(task, model, flag, detail) for results a reader should look at first."""
    ctx_rows = context or {}
    flags = []
    for t in tasks:
        flags += _task_flags(t, results, ctx_rows.get(t["task_id"]))
    return flags


def _findings_summary(tasks, results) -> list:
    """One summary row per task: baseline ran, candidates ok, failed, skipped."""
    summary = []
    for t in tasks:
        rows = [r for r in results if r["task_id"] == t["task_id"]]
        models = {}
        for r in rows:
            models.setdefault(r["model_name"], r)
        counts = {"ok": 0, "failed": 0, "skipped_library_unavailable": 0}
        for r in models.values():
            counts[r["status"]] = counts.get(r["status"], 0) + 1
        base = any(
            r["stage"] == "baseline" and r["status"] == "ok" for r in models.values()
        )
        summary.append(
            (
                t["task_id"],
                "yes" if base else "NO",
                sum(
                    r["stage"] == "candidate" and r["status"] == "ok"
                    for r in models.values()
                ),
                counts["failed"],
                counts["skipped_library_unavailable"],
            )
        )
    return summary


def _run_context_lines(tasks, by_task_context) -> list:
    """The `run context` section of the findings."""
    run_rows = []
    for t in tasks:
        rs = by_task_context.get(t["task_id"], [])
        if rs:
            last = rs[-1]
            run_rows.append(
                (
                    t["task_id"],
                    last["run_id"],
                    " > ".join(r["status"] for r in rs),
                    str(bool(last["smoke"])).lower(),
                    last["job_id"],
                    last["job_run_id"],
                    _repo_relative(last["notebook_path"]),
                    str(rs[0]["recorded_at"])[:19],
                    str(last["recorded_at"])[:19],
                )
            )
    out = ["## run context", ""]
    if not run_rows:
        return out + ["_no run context recorded for this mode_", ""]
    out += [
        markdown_table(
            [
                "task",
                "run id",
                "steps",
                "smoke",
                "job id",
                "job run id",
                "notebook",
                "first",
                "last",
            ],
            run_rows,
        ),
        "",
    ]
    try:
        versions = _json.loads(
            next(
                r["library_versions"]
                for r in reversed(by_task_context[run_rows[-1][0]])
                if r["library_versions"]
            )
        )
        out += ["libraries: " + ", ".join(f"{k} {v}" for k, v in versions.items()), ""]
    except (StopIteration, ValueError):
        pass
    return out


def _check_result_lines(checks) -> list:
    """The `check results` section: the latest row of each check."""
    latest = {}
    for c in sorted(checks, key=lambda c: str(c["recorded_at"])):
        latest[(c["component"], c["metric_name"])] = c
    return [
        "## check results",
        "",
        markdown_table(
            ["component", "check", "status", "detail", "recorded"],
            [
                (
                    c["component"],
                    c["metric_name"],
                    c["status"],
                    c["error_detail"],
                    str(c["recorded_at"])[:19],
                )
                for c in latest.values()
            ],
        ),
        "",
    ]


def _task_findings_lines(t, rows, chosen, context_rows, *, smoke, other) -> list:
    """The section of one task: the candidates, the metrics per model and the models
    forwarded for the test evaluation. `rows` are its results, `chosen` its selection,
    `other` the rows of the other run mode (rows, last write) or None."""
    out = [f"## {t['task_id']}", ""]
    if not rows:
        out += ["_no results recorded_", ""]
        if other:
            out += [
                f"_the other run mode holds {other[0]} result row(s) for this task, last written {other[1]}_",
                "",
            ]
        return out
    out += [
        (
            f"_dataset `{t['dataset_id']}`, frozen version "
            f"{rows[0]['frozen_delta_version']}, primary metric `{t['primary_metric']}` "
            f"({'higher' if t['higher_is_better'] else 'lower'} is better)_"
        ),
        "",
    ]
    notes = _data_note_lines(context_rows)
    if notes:
        out += ["### data seen by the models", "", *notes, ""]
    models = {}
    for r in rows:
        models.setdefault(r["model_name"], []).append(r)
    order = sorted(models, key=lambda m: (models[m][0]["stage"] != "baseline", m))
    cand = []
    for m in order:
        first = models[m][0]
        primary = next(
            (r["value"] for r in models[m] if r["metric"] == t["primary_metric"]),
            None,
        )
        cand.append(
            (
                m,
                first["stage"],
                first["status"],
                first["artifact_status"],
                first["n_rows"],
                _number(primary),
                first["detail"] if first["status"] != "ok" else "",
            )
        )
    out += [
        "### candidates",
        "",
        markdown_table(
            [
                "model",
                "stage",
                "status",
                "artifact",
                "rows",
                t["primary_metric"],
                "detail",
            ],
            cand,
        ),
        "",
    ]
    ok = [m for m in order if models[m][0]["status"] == "ok"]
    names = list(
        dict.fromkeys(r["metric"] for m in ok for r in models[m] if r["metric"])
    )
    if ok and names:
        grid = []
        for name in names:
            row = [name]
            for m in ok:
                v = next((r["value"] for r in models[m] if r["metric"] == name), None)
                row.append(_number(v))
            grid.append(row)
        out += [
            "### metrics (validation partition)",
            "",
            markdown_table(["metric", *ok], grid),
            "",
        ]
    if chosen and not smoke:
        out += [
            "### forwarded for test evaluation",
            "",
            markdown_table(
                ["rank", "model", t["primary_metric"]],
                [
                    (s["rank"], s["model_name"], _number(s["primary_value"]))
                    for s in sorted(chosen, key=lambda s: s["rank"])
                ],
            ),
            "",
        ]
    return out


def render_findings(
    ecosystem: str,
    results,
    selection,
    *,
    smoke: bool,
    stamp: str,
    context=None,
    other_mode=None,
    checks=None,
) -> str:
    """One markdown document: a summary table, then per task the candidates with
    status and stored-artifact state, every metric per successful model, and the
    models forwarded for test-partition evaluation.

    results: dicts with task_id, model_name, stage, status, metric, value, n_rows,
    detail, frozen_delta_version, artifact_status, run_id; selection: dicts with
    task_id, model_name, rank, primary_value; context: task_run_context rows;
    other_mode: {task_id: (rows, last write)} for the other run mode; checks:
    quality-log rows of the model notebooks."""
    tasks = [t for t in TASKS if t["ecosystem"] == ecosystem]
    by_task_context = _context_by_task(context, smoke)
    kind = "SMOKE RUN" if smoke else "MODEL"
    out = [
        f"# {ecosystem.upper()} {kind} FINDINGS",
        "",
        (
            "_Auto-generated by `databricks/models/train`. One section"
            f"per task; re-running replaces the file. Generated: {stamp}_"
        ),
        "",
    ]
    out += [
        "## summary",
        "",
        markdown_table(
            ["task", "baseline ran", "candidates ok", "failed", "skipped (library)"],
            _findings_summary(tasks, results),
        ),
        "",
    ]
    if context is not None:
        out += _run_context_lines(tasks, by_task_context)
    flags = findings_flags(tasks, results, by_task_context)
    out += ["## flags", ""]
    if flags:
        out += [markdown_table(["task", "model", "flag", "detail"], flags), ""]
    else:
        out += ["_no automatic flags raised_", ""]
    if checks:
        out += _check_result_lines(checks)
    for t in tasks:
        out += _task_findings_lines(
            t,
            [r for r in results if r["task_id"] == t["task_id"]],
            [s for s in selection if s["task_id"] == t["task_id"]],
            by_task_context.get(t["task_id"], []),
            smoke=smoke,
            other=(other_mode or {}).get(t["task_id"]),
        )
    return scrub_private("\n".join(out))


# COMMAND ----------

# DBTITLE 1,Run context: where and how a task ran, and what data it saw
_FRAME_NOTES: list = []


def _note_frame(pdf, fraction, cap=None, total=None) -> None:
    """Remember what the model frame looks like; written by start_task."""
    try:
        by = pdf["partition"].value_counts().to_dict() if "partition" in pdf else {}
        nulls = pdf.isna().mean()
        worst = nulls[nulls > 0].sort_values(ascending=False).head(5)
        note = {
            "rows": len(pdf),
            "columns": int(pdf.shape[1]),
            "sample_fraction": round(float(fraction), 4),
            "rows_by_partition": {str(k): int(v) for k, v in by.items()},
            "highest_null_rates": {c: round(float(v), 4) for c, v in worst.items()},
        }
        if total is not None:
            note["row_cap"], note["rows_before_cap"] = int(cap), int(total)
        _FRAME_NOTES.append(note)
    # the notes are a record only; a failure never stops the task
    except Exception as exc:
        print(f"WARN frame notes not recorded: {type(exc).__name__}: {exc}")


def note_diagnostics(values: dict) -> None:
    """Named diagnostic figures of the task's data, shown with the data notes."""
    try:
        _FRAME_NOTES.append(
            {"diagnostics": {k: round(float(v), 4) for k, v in values.items()}}
        )
    # the notes are a record only; a failure never stops the task
    except Exception as exc:
        print(f"WARN diagnostics not recorded: {type(exc).__name__}: {exc}")


def note_target(y, tr_m, va_m, kind: str) -> None:
    """Target distribution per partition: positive rate, or mean and spread."""
    try:
        out = {}
        for label, mask in (("train", tr_m), ("validation", va_m)):
            v = np.asarray(y, dtype="float64")[mask]
            v = v[np.isfinite(v)]
            if not len(v):
                continue
            if kind == "classification":
                out[label] = {
                    "rows": len(v),
                    "positive_rate": round(float(v.mean()), 4),
                }
            else:
                out[label] = {
                    "rows": len(v),
                    "mean": float(v.mean()),
                    "std": float(v.std()),
                    "min": float(v.min()),
                    "max": float(v.max()),
                }
        _FRAME_NOTES.append({"target": out})
    # the notes are a record only; a failure never stops the task
    except Exception as exc:
        print(f"WARN target notes not recorded: {type(exc).__name__}: {exc}")


def _take_notes() -> list:
    notes = list(_FRAME_NOTES)
    _FRAME_NOTES.clear()
    return notes


def _notebook_identity():
    """(notebook path, job id, job run id); None where the platform hides them."""
    try:
        info = _json.loads(
            dbutils.notebook.entry_point.getDbutils().notebook().getContext().toJson()
        )
    # the platform may hide the context; the record then has no ids
    except Exception:
        return None, None, None
    tags = info.get("tags") or {}
    extra = info.get("extraContext") or {}
    path = extra.get("notebook_path") or tags.get("notebookPath")
    job = tags.get("jobId") or extra.get("jobId")
    run = tags.get("runId") or info.get("currentRunId") or extra.get("runId")
    return path, job, str(run) if run is not None else None


def train_side(fn) -> dict:
    """Run a train-side metric computation; a failure is printed and never fails
    the candidate."""
    try:
        return fn()
    # a train-side figure is a disclosure; it never fails the candidate
    except Exception as exc:
        print(f"WARN train-side metrics not computed: {type(exc).__name__}: {exc}")
        return {}


def record_task_context(
    ctx,
    status: str,
    detail=None,
    data_notes=None,
    table: str | None = None,
) -> None:
    """Append one run-context row (started, data_ready, finished). Never raises. The
    started row is written at once, so a run that dies is seen as unfinished; the
    other rows are held while rows are buffered."""
    try:
        table = table or getattr(ctx, "context_table", "task_run_context")
        ddl = MODEL_DDL.get(table, RUN_CONTEXT_COLUMNS)
        create_model_table(table, ddl, ctx.ecosystem)
        path, job, run = _notebook_identity()
        versions = {k: library_version(k) or "missing" for k in LIBRARIES}
        row = (
            ctx.task_id,
            ctx.dataset_id,
            ctx.smoke,
            ctx.rid,
            status,
            path,
            job,
            run,
            int(ctx.frozen_version),
            _json.dumps(data_notes, default=str)[:30000] if data_notes else None,
            _json.dumps(versions),
            detail[:900] if detail else None,
            _dt.datetime.now(_dt.UTC),
        )
        append_model_rows(
            spark.createDataFrame([row], ddl),
            table,
            ecosystem=ctx.ecosystem,
            immediate=status == "started",
        )
    # the run context is a record only; a failure never stops the task
    except Exception as exc:
        print(f"WARN run context not recorded: {type(exc).__name__}: {exc}")


# COMMAND ----------

# DBTITLE 1,Skip a task that already finished with the same data and settings


def settings_fingerprint(*parts) -> str:
    """Twelve characters that change when any of the settings a result depends on
    change."""
    text = _json.dumps(parts, sort_keys=True, default=str)
    return _hashlib.sha256(text.encode("utf-8")).hexdigest()[:12]


def finished_detail(baseline_ok: bool, fingerprint: str) -> str:
    """The detail of a finished context row: the baseline state and the settings."""
    return f"baseline_ok={baseline_ok}; fingerprint={fingerprint}"


def run_is_current(rows, frozen_version: int, fingerprint: str) -> bool:
    """True when the latest context row of a task (one ecosystem, one run kind) is a
    finished run with a working baseline, at this frozen version and with these
    settings. A later started or data_ready row means a run that did not finish."""
    if not rows:
        return False
    last = max(rows, key=lambda r: r["recorded_at"])
    detail = last["detail"] or ""
    return (
        last["status"] == "finished"
        and int(last["frozen_delta_version"]) == int(frozen_version)
        and "baseline_ok=True" in detail
        and f"fingerprint={fingerprint}" in detail
    )


_SKIP_READS: dict = {}


def _skip_read(key: tuple, read):
    """One read of a table per session for the skip checks. The checks run before a
    task writes its rows, so a later write never changes the answer for that task."""
    if key not in _SKIP_READS:
        _SKIP_READS[key] = read()
    return _SKIP_READS[key]


def context_rows(
    ecosystem: str, task_id: str, smoke: bool, table: str = "task_run_context"
) -> list:
    """The context rows of one task and one run kind; empty before the first run.
    The rows of every task are read once."""

    def read() -> dict:
        if not spark.catalog.tableExists(model_fqn(table, ecosystem)):
            return {}
        frame = read_model(table, ecosystem=ecosystem).filter(F.col("smoke") == smoke)
        cols = ["task_id", "status", "frozen_delta_version", "detail", "recorded_at"]
        by_task: dict = {}
        for r in frame.select(*cols).collect():
            by_task.setdefault(r["task_id"], []).append(r.asDict())
        return by_task

    return _skip_read(("context", table, ecosystem, smoke), read).get(task_id, [])


def has_ok_baseline(table: str, ecosystem: str, task_id: str, smoke: bool) -> bool:
    """True when the result table still holds a working baseline row of the task.
    The tasks with a baseline are read once."""

    def read() -> set:
        if not spark.catalog.tableExists(model_fqn(table, ecosystem)):
            return set()
        rows = (
            read_model(table, ecosystem=ecosystem)
            .filter(
                (F.col("smoke") == smoke)
                & (F.col("stage") == "baseline")
                & (F.col("status") == "ok")
            )
            .select("task_id")
            .distinct()
            .collect()
        )
        return {r["task_id"] for r in rows}

    return task_id in _skip_read(("baseline", table, ecosystem, smoke), read)


def has_failed_model(table: str, ecosystem: str, task_id: str, smoke: bool) -> bool:
    """True when the result table holds a failed row of the task. The tasks with a
    failed row are read once."""

    def read() -> set:
        if not spark.catalog.tableExists(model_fqn(table, ecosystem)):
            return set()
        rows = (
            read_model(table, ecosystem=ecosystem)
            .filter((F.col("smoke") == smoke) & (F.col("status") == "failed"))
            .select("task_id")
            .distinct()
            .collect()
        )
        return {r["task_id"] for r in rows}

    return task_id in _skip_read(("failed", table, ecosystem, smoke), read)


def train_is_current(task_id: str, rid: str, smoke: bool) -> bool:
    """True when the training of the task finished earlier with the same frozen data
    and the same task file entry, and its baseline row is still stored."""
    ctx = TaskContext(task_id, rid, smoke, record=False)
    return run_is_current(
        context_rows(ctx.ecosystem, task_id, smoke),
        ctx.frozen_version,
        ctx.fingerprint(),
    ) and has_ok_baseline("candidate_results", ctx.ecosystem, task_id, smoke)


def skip_notes(skipped, what: str) -> dict:
    """A findings note per ecosystem for the tasks a run skipped. Each entry starts
    with a task id; a label may follow after a space."""
    eco_of = {t["task_id"]: t["ecosystem"] for t in (*TASKS, *CHECK_TASKS)}
    by_eco: dict = {}
    for entry in skipped:
        by_eco.setdefault(eco_of[entry.split(" ")[0]], []).append(entry)
    tail = "Their rows stay in the tables under the run that wrote them."
    return {
        eco: [f"Skipped, {what}: {', '.join(names)}. {tail}"]
        for eco, names in by_eco.items()
    }


def combined_notes(*notes: dict) -> dict:
    """Several findings notes per ecosystem as one."""
    out: dict = {}
    for note in notes:
        for eco, lines in note.items():
            out.setdefault(eco, []).extend(lines)
    return out


# COMMAND ----------

# DBTITLE 1,Override lists (RETRAIN, REEVALUATE, RECHECK, RERUN)


def redo_task(task_id: str, redo: tuple) -> bool:
    """True when an override list names the task, its dataset or `REBUILD_ALL`."""
    if not redo:
        return False
    datasets = {t["task_id"]: t["dataset_id"] for t in (*TASKS, *CHECK_TASKS)}
    return any(selected_by_rebuild(n, redo) for n in (task_id, datasets[task_id]))


def check_redo_names(setting: str, redo, tasks) -> None:
    """Stop the notebook at its start when an override list is not a tuple, or names
    something that is not a task or a dataset of `tasks`."""
    if not isinstance(redo, tuple):
        raise TypeError(f'{setting} must be a tuple such as ("name",), not {redo!r}')
    known = {REBUILD_ALL, *(t["task_id"] for t in tasks)}
    known |= {t["dataset_id"] for t in tasks}
    unknown = [name for name in redo if name not in known]
    if unknown:
        raise RuntimeError(f"{setting} names no known dataset or task: {unknown}")


# COMMAND ----------

# DBTITLE 1,Models that an interrupted run stored
KEPT_MODELS: list = []


def reusable_models(rows, frozen_version: int, fingerprint: str, names=None) -> dict:
    """model name -> metrics of the stored models that need no new fit: a result with
    its artifact, at this frozen version and with these settings. A baseline is always
    fitted again. `names` limits the answer to these models."""
    by_name: dict = {}
    for r in rows:
        by_name.setdefault(r["model_name"], []).append(r)
    return {
        name: {r["metric"]: r["value"] for r in mine if r["metric"]}
        for name, mine in by_name.items()
        if (names is None or name in names)
        and all(
            r["stage"] != "baseline"
            and r["status"] == "ok"
            and r["artifact_status"] == "ok"
            and int(r["frozen_delta_version"]) == int(frozen_version)
            and f"fingerprint={fingerprint}" in (r["detail"] or "")
            for r in mine
        )
    }


def interrupted_models(ctx: TaskContext, table: str) -> dict:
    """The reusable models of the task. A task of an override list keeps only the
    models it stored since its own start."""
    rows = (
        read_model(table, ecosystem=ctx.ecosystem)
        .filter((F.col("task_id") == ctx.task_id) & (F.col("smoke") == ctx.smoke))
        .select(
            "model_name",
            "stage",
            "status",
            "artifact_status",
            "frozen_delta_version",
            "detail",
            "metric",
            "value",
        )
        .collect()
    )
    names = _SESSION["saved"] if ctx.redo else None
    return reusable_models(rows, ctx.frozen_version, ctx.fingerprint(), names)


# COMMAND ----------

# DBTITLE 1,Result recording


def _finite(v):
    return None if v is None or not np.isfinite(float(v)) else float(v)


def record_result(
    ctx: TaskContext,
    name: str,
    family: str,
    stage: str,
    status: str,
    metrics: dict,
    n_rows,
    detail: str,
    mlflow_run_id,
    artifact_status: str,
    params: dict,
) -> None:
    now = _dt.datetime.now(_dt.UTC)
    base = (
        ctx.dataset_id,
        ctx.task_id,
        name,
        family,
        stage,
        "validation",
    )
    tail = (
        None if n_rows is None else int(n_rows),
        status,
        detail[:900] if detail else None,
        int(ctx.frozen_version),
        mlflow_run_id,
        artifact_status,
        str(params)[:900],
        ctx.smoke,
        ctx.rid,
        now,
    )
    items = list(metrics.items()) if status == "ok" else [(None, None)]
    rows = [(*base, m, None if v is None else _finite(v), *tail) for m, v in items] or [
        (*base, None, None, *tail)
    ]
    table = getattr(ctx, "results_table", "candidate_results")
    append_model_rows(
        spark.createDataFrame(rows, RESULT_COLUMNS), table, ecosystem=ctx.ecosystem
    )
    primary = metrics.get(ctx.primary_metric) if status == "ok" else None
    ctx.summary.append(
        (name, stage, status, None if primary is None else _finite(primary))
    )


def start_task(ctx: TaskContext) -> None:
    """Drop this task's earlier rows of the same kind (smoke or full). The models that
    an interrupted run stored with the same data and settings stay."""
    table = getattr(ctx, "results_table", "candidate_results")
    ctx.kept = interrupted_models(ctx, table)
    rule = f"task_id = '{ctx.task_id}' AND smoke = {str(ctx.smoke).lower()}"
    if ctx.kept:
        names = ", ".join(f"'{name}'" for name in sorted(ctx.kept))
        rule = f"{rule} AND model_name NOT IN ({names})"
    where = ecosystem_predicate(ctx.ecosystem, rule)
    spark.sql(f"DELETE FROM {model_fqn(table, ctx.ecosystem)} WHERE {where}")
    print(
        f"task {ctx.task_id} (smoke={ctx.smoke}) at frozen version {ctx.frozen_version}"
    )
    record_task_context(ctx, "data_ready", data_notes=_take_notes())


def log_candidate_to_mlflow(ctx, name, family, params, metrics, bundle):
    """(run id, artifact status). Never raises: a logging failure is a status."""
    if not library_available("mlflow"):
        return None, "skipped_mlflow_unavailable"
    try:
        import mlflow

        # serverless blocks the notebook-context call MLflow uses for run tags
        _logging.getLogger("mlflow.tracking.context.registry").setLevel(_logging.ERROR)
        mlflow.set_experiment(f"{MLFLOW_EXPERIMENT_PREFIX}_{ctx.dataset_id}")
        with mlflow.start_run(run_name=f"{ctx.task_id}:{name}") as run:
            mlflow.set_tags(
                {
                    "task_id": ctx.task_id,
                    "dataset_id": ctx.dataset_id,
                    "model_name": name,
                    "family": family,
                    "frozen_delta_version": str(ctx.frozen_version),
                    "smoke": str(ctx.smoke),
                    "run_id": ctx.rid,
                }
            )
            mlflow.log_params({str(k)[:200]: str(v)[:450] for k, v in params.items()})
            mlflow.log_metrics(
                {k: float(v) for k, v in metrics.items() if _finite(v) is not None}
            )
            if bundle is None:
                return run.info.run_id, "none"
            if not library_available("cloudpickle"):
                return run.info.run_id, "skipped_cloudpickle_unavailable"
            import cloudpickle

            with _tempfile.TemporaryDirectory() as tmp:
                path = _os.path.join(tmp, "candidate.pkl")
                with open(path, "wb") as fh:
                    cloudpickle.dump(bundle, fh)
                mlflow.log_artifact(path, artifact_path="candidate")
            return run.info.run_id, "ok"
    # the failure is returned as the artifact status and stored with the result
    except Exception as exc:
        return None, f"failed: {type(exc).__name__}: {str(exc)[:200]}"


# COMMAND ----------

# DBTITLE 1,Candidate guard -- time limit, stack print, stage times
CANDIDATE_LIMIT_SECONDS = 1200
# the session models read tens of millions of rows
SESSION_CANDIDATE_LIMIT_SECONDS = 14_400
STACK_PRINT_SECONDS = 300
STACK_PRINT_ROWS = 12


def candidate_limit(family: str) -> int:
    """Seconds one candidate may run."""
    return CANDIDATE_LIMIT_SECONDS


def _print_main_stack(label: str, waited: float, main_id: int) -> None:
    frame = _sys._current_frames().get(main_id)
    rows = _traceback.format_stack(frame)[-STACK_PRINT_ROWS:] if frame else []
    print(f"STACK {label} after {waited:.0f} s:")
    for row in rows:
        for line in row.rstrip().splitlines():
            print(f"  | {line}")


def session_error() -> Exception | None:
    """The error of a small query, or None when the Spark session answers."""
    try:
        spark.sql("SELECT 1").collect()
    except Exception as exc:
        return exc
    return None


def _keep_session_open() -> None:
    """A small query, so that a long fit outside Spark does not end the session."""
    error = session_error()
    # the fit does not need Spark; the check after the fit replaces a lost session
    if error is not None:
        print(f"WARN Spark session not reached: {type(error).__name__}")


def require_spark_session(where: str) -> None:
    """Stop the notebook when the Spark session does not answer. Called outside the
    `try` of a task loop, so a lost session is not recorded as a failed task."""
    error = session_error()
    if error is not None:
        raise RuntimeError(
            f"the Spark session does not answer before {where} "
            f"({type(error).__name__}); start a new session and run the notebook again"
        ) from error


# replaced: new sessions so far; at_task, at_attempt: that count when the task and its
# current try began; saved: models the task stored; finished: tasks done in this run
_SESSION = {
    "replaced": 0,
    "at_task": 0,
    "at_attempt": 0,
    "saved": set(),
    "finished": 0,
}


class SparkSessionStop(RuntimeError):
    """The Spark session ended and no new session answers; the notebook stops."""


def session_losses() -> int:
    """How often the session was replaced since the current task began."""
    return _SESSION["replaced"] - _SESSION["at_task"]


def session_was_lost() -> bool:
    """True when the session ended during the current try of a task. Its frames then
    belong to the ended session, also when a new session already answers."""
    return _SESSION["replaced"] != _SESSION["at_attempt"] or session_error() is not None


def _new_spark_session():
    from databricks.connect import DatabricksSession

    return DatabricksSession.builder.serverless().getOrCreate()


def ensure_spark_session(where: str) -> None:
    """Replace the Spark session when it does not answer; an open session stays. The
    notebook stops when no new session answers either."""
    error = session_error()
    if error is None:
        return
    print(f"WARN the Spark session ended at {where} ({type(error).__name__})")
    started = _time.time()
    for close_first in (False, True):
        try:
            if close_first:
                # the builder can return the ended session while it counts as open
                with _contextlib.suppress(Exception):
                    spark.stop()
            globals()["spark"] = _new_spark_session()
            error = session_error()
            if error is None:
                set_utc_session()
        except Exception as exc:
            error = exc
        if error is None:
            _SESSION["replaced"] += 1
            note_item_time("new Spark session", _time.time() - started, "started")
            return
    note_item_time("new Spark session", _time.time() - started, "failed")
    raise SparkSessionStop(
        f"the Spark session ended at {where} and no new session answers "
        f"({type(error).__name__}: {str(error)[:200]}). {_SESSION['finished']} task(s) "
        "of this run are saved. Detach and attach the notebook, then run it again: it "
        f"continues with {where}"
    ) from error


def with_progress(items, total: int, label: str):
    """The items of a long loop, with one line every STACK_PRINT_SECONDS."""
    last = _time.time()
    for done, item in enumerate(items, 1):
        yield item
        if _time.time() - last >= STACK_PRINT_SECONDS:
            print(f"  .. {label}: {done} of {total}")
            last = _time.time()


@_contextlib.contextmanager
def candidate_guard(
    label: str, limit_seconds: int, stack_seconds: float = STACK_PRINT_SECONDS
):
    """Guard for one candidate. Every `stack_seconds` it prints the stack of the
    calling thread, so a wait shows its line. After `limit_seconds` it raises
    TimeoutError in the calling thread (SIGALRM, main thread only). A wait inside a
    native call is interrupted only when that call returns to Python; the stack print
    still shows where it waits."""
    stop = _threading.Event()
    started = _time.time()
    main_id = _threading.get_ident()

    def watch() -> None:
        while not stop.wait(stack_seconds):
            _print_main_stack(label, _time.time() - started, main_id)
            _keep_session_open()

    def on_alarm(signum, frame):
        raise TimeoutError(f"{label}: timeout after {int(limit_seconds)} s")

    watcher = None
    if stack_seconds and stack_seconds > 0:
        watcher = _threading.Thread(target=watch, daemon=True)
        watcher.start()
    previous = None
    armed = (
        int(limit_seconds) > 0
        and _threading.current_thread() is _threading.main_thread()
    )
    # Without SIGALRM (Windows) a timer thread raises SIGINT in the main thread
    # instead; this also wakes a sleep. The guard turns the interrupt into the timeout.
    use_alarm = armed and hasattr(_signal, "SIGALRM")
    fired = _threading.Event()
    timer = None

    def on_timer() -> None:
        fired.set()
        _signal.raise_signal(_signal.SIGINT)

    if use_alarm:
        previous = _signal.signal(_signal.SIGALRM, on_alarm)
        _signal.alarm(int(limit_seconds))
    elif armed:
        timer = _threading.Timer(int(limit_seconds), on_timer)
        timer.daemon = True
        timer.start()
    try:
        yield
    except KeyboardInterrupt:
        if fired.is_set():
            message = f"{label}: timeout after {int(limit_seconds)} s"
            raise TimeoutError(message) from None
        raise
    finally:
        if use_alarm:
            _signal.alarm(0)
            _signal.signal(_signal.SIGALRM, previous)
        if timer is not None:
            timer.cancel()
            timer.join(timeout=1)
        stop.set()
        if watcher is not None:
            watcher.join(timeout=1)


@_contextlib.contextmanager
def timed_stage(label: str):
    """Prints the seconds of one stage inside a candidate, for example the checkpoint
    load, the fit or one prediction batch."""
    started = _time.time()
    print(f"  .. {label}")
    try:
        yield
    except BaseException:
        print(f"  .. {label}: failed after {_time.time() - started:.1f} s")
        raise
    print(f"  .. {label}: done in {_time.time() - started:.1f} s")


# COMMAND ----------

# DBTITLE 1,Run times of the cells and of the notebook
# one entry per timed cell; `items` holds (label, seconds, state) of its tasks
RUN_TIMES: list = []


def run_time_text(seconds: float) -> str:
    """Seconds as h:mm:ss."""
    minutes, rest = divmod(round(seconds), 60)
    hours, minutes = divmod(minutes, 60)
    return f"{hours}:{minutes:02d}:{rest:02d}"


def note_item_time(label: str, seconds: float, state: str) -> None:
    """Print the time of one task and keep it under the cell that runs."""
    print(f"TIME {label}: {run_time_text(seconds)} ({state})")
    if RUN_TIMES and RUN_TIMES[-1]["state"] == "running":
        RUN_TIMES[-1]["items"].append((label, seconds, state))


def run_time_lines() -> list:
    """The cells with their tasks, and the total since the library began to load."""
    lines = ["RUN TIME (h:mm:ss)"]
    for cell in RUN_TIMES:
        text = run_time_text(cell["seconds"])
        lines.append(f"{text:>9}  {cell['label']} ({cell['state']})")
        lines += [
            f"    {run_time_text(seconds):>9}  {label} ({state})"
            for label, seconds, state in cell["items"]
        ]
    total = run_time_text(_time.time() - RUN_STARTED)
    return [*lines, f"{total:>9}  TOTAL since the start of the model library"]


def print_run_times() -> None:
    print("\n".join(run_time_lines()))


@_contextlib.contextmanager
def timed_cell(label: str, last: bool = False):
    """Print and keep the time of one notebook cell. The summary of all cells follows
    the last cell and a cell that fails."""
    cell = {"label": label, "seconds": 0.0, "state": "running", "items": []}
    RUN_TIMES.append(cell)
    started = _time.time()
    state = "failed"
    try:
        yield
        state = "done"
    finally:
        cell["seconds"], cell["state"] = _time.time() - started, state
        print(f"TIME cell {label}: {run_time_text(cell['seconds'])} ({state})")
        if last or state == "failed":
            print_run_times()


# COMMAND ----------

# DBTITLE 1,Run one task of a long notebook


def _try_task(run) -> tuple:
    """(state, error text, session lost) of one try. The exception ends here, because
    its frames hold the data of the task in memory."""
    _SESSION["at_attempt"] = _SESSION["replaced"]
    _take_notes()
    try:
        return run(), None, False
    except SparkSessionStop:
        raise
    # the caller records the failure and runs the next task
    except Exception as exc:
        error = f"{type(exc).__name__}: {str(exc)[:300]}"
        lost = session_was_lost()
    return ("interrupted" if lost else "failed"), error, lost


def run_saved(label: str, run) -> str | None:
    """Run one task, store its check rows and keep its time. `run` returns the state to
    show. A session that ended is replaced and the task runs once more; the second
    loss in one task is a failure. Returns the error text of a failure, else None."""
    ensure_spark_session(label)
    _SESSION.update(at_task=_SESSION["replaced"], saved=set())
    started = _time.time()
    state = "interrupted"
    try:
        while True:
            state, error, lost = _try_task(run)
            if not lost:
                break
            _gc.collect()
            ensure_spark_session(label)
            if session_losses() > 1:
                state, error = "failed", f"the Spark session ended twice; {error}"
                break
            print(f"CONTINUE {label} in a new Spark session")
        ensure_spark_session(label)
        flush_log_batch()
    finally:
        note_item_time(label, _time.time() - started, state)
    if error is None:
        _SESSION["finished"] += 1
    else:
        print(f"FAIL {label}: {error}")
    return error


# COMMAND ----------

# DBTITLE 1,Stored model bundles


def download_artifact(artifact_uri: str, **kwargs) -> str:
    """The local path of a stored MLflow artifact, downloaded without a progress bar
    (the bar fills the output of a loop over many models)."""
    import mlflow

    _os.environ.setdefault("MLFLOW_ENABLE_ARTIFACTS_PROGRESS_BAR", "false")
    return mlflow.artifacts.download_artifacts(artifact_uri=artifact_uri, **kwargs)


def bundle_file(model: dict) -> str:
    """The local path of the stored pickle of one candidate."""
    if not model["mlflow_run_id"]:
        raise RuntimeError("no stored artifact for this model")
    return download_artifact(f"runs:/{model['mlflow_run_id']}/candidate/candidate.pkl")


def load_bundle(model: dict):
    """The stored fitted model of one candidate; the artifacts are our own runs."""
    import cloudpickle

    path = bundle_file(model)
    try:
        with open(path, "rb") as fh:
            loaded = cloudpickle.load(fh)
    # a Spark pickle of the old form holds the session of its training run: its state
    # is read as plain data; any other pickle that fails to load stops here
    except Exception as exc:
        plain = old_spark_bundle(path)
        if plain is None:
            raise
        name = model.get("model_name", "")
        print(f"NOTE {name}: old Spark pickle read as plain data")
        print(f"NOTE {type(exc).__name__}: {str(exc)[:120]}")
        return plain
    return bundle_from_pickle(loaded)


def bundle_from_pickle(loaded):
    """The bundle of a stored pickle. A Spark bundle is stored as plain data and built
    here with the class of the running notebook, so it uses the current session."""
    if isinstance(loaded, dict) and loaded.get(SPARK_BUNDLE_MARK):
        state = {k: v for k, v in loaded.items() if k != SPARK_BUNDLE_MARK}
        return SparkTabularBundle(**state)
    if type(loaded).__name__ == "SparkTabularBundle" and not isinstance(
        loaded, SparkTabularBundle
    ):
        # old form: its class and globals come from the training notebook
        return spark_bundle_from_state(vars(loaded)) or loaded
    if type(loaded).__name__ == "BaselineModel" and not isinstance(
        loaded, BaselineModel
    ):
        # a baseline stored by value has the class of its training notebook, so the
        # type test of `_spark_expr` fails for it
        return BaselineModel(loaded.kind, **loaded.state)
    return loaded


PLAIN_PICKLE_BUILTINS = frozenset(
    {
        "dict",
        "list",
        "set",
        "tuple",
        "frozenset",
        "int",
        "float",
        "complex",
        "str",
        "bytes",
        "bytearray",
        "bool",
        "slice",
        "range",
        "object",
    }
)
PLAIN_PICKLE_MODULES = ("collections", "copyreg", "datetime", "decimal", "_codecs")
PLAIN_PICKLE_PACKAGES = ("numpy", "pandas")
SPARK_BUNDLE_STATE = ("name", "task", "features", "stats", "model_path")


class OldPickleStub:
    """Stands in for each class, function or object of an old pickle that is not plain
    data. It takes any arguments and holds nothing."""

    def __init__(self, *args, **kwargs):
        pass

    def __call__(self, *args, **kwargs):
        return OldPickleStub()

    def __setstate__(self, state):
        pass

    def __setitem__(self, key, value):
        pass

    def append(self, item):
        pass

    def extend(self, items):
        pass


def _bare_class(_constructor, name, *_rest):
    """A class with a name and no methods, for a class that the pickle holds by value."""
    return type(name, (), {})


def _keep_first(obj, _state, *_rest):
    return obj


PICKLE_REBUILDERS = {
    "_make_skeleton_class": _bare_class,
    "_class_setstate": _keep_first,
}


class PlainUnpickler(_pickle.Unpickler):
    """Reads the plain data of a pickle and never runs its code: a class held by value
    becomes an empty class, and anything that is not plain data becomes a stub."""

    def find_class(self, module, name):
        if module.endswith("cloudpickle"):
            return PICKLE_REBUILDERS.get(name, OldPickleStub)
        top = module.split(".")[0]
        if module == "builtins":
            plain = name in PLAIN_PICKLE_BUILTINS
        else:
            plain = module in PLAIN_PICKLE_MODULES or top in PLAIN_PICKLE_PACKAGES
        return super().find_class(module, name) if plain else OldPickleStub


def holds_stub(value) -> bool:
    """True when a value, or an item inside it, is a stub of an old pickle."""
    if isinstance(value, OldPickleStub):
        return True
    if isinstance(value, dict):
        return any(holds_stub(k) or holds_stub(v) for k, v in value.items())
    if isinstance(value, (list, tuple, set, frozenset)):
        return any(holds_stub(v) for v in value)
    return False


def spark_bundle_from_state(state: dict):
    """A Spark bundle of the running class from the state of a stored one; None when
    a field is missing or a value is not plain data."""
    if not all(k in state for k in SPARK_BUNDLE_STATE):
        return None
    values = [state[k] for k in SPARK_BUNDLE_STATE]
    if holds_stub(values):
        return None
    return SparkTabularBundle(*values)


def old_spark_bundle(path: str):
    """The Spark bundle in a stored pickle of the old form, read as plain data; None
    for any other pickle."""
    try:
        with open(path, "rb") as fh:
            held = PlainUnpickler(fh).load()
    # a pickle that cannot be read as plain data is not an old Spark bundle
    except Exception:
        return None
    if type(held).__name__ != "SparkTabularBundle" or not hasattr(held, "__dict__"):
        return None
    return spark_bundle_from_state(vars(held))


_SESSION_WORDS = (
    b"SparkSession",
    b"session_id",
    b"SparkConnectClient",
    b"createDataFrame",
)
_UUID_BYTES = _re.compile(rb"[\da-f]{8}-[\da-f]{4}-[\da-f]{4}-[\da-f]{4}-[\da-f]{12}")


def pickle_report(blob: bytes) -> dict:
    """What a stored pickle holds, read with pickletools; it is never loaded."""
    import pickletools

    modules: set = set()
    try:
        for op, arg, _position in pickletools.genops(blob):
            if isinstance(arg, str) and arg.split(".")[0] in ("pyspark", "databricks"):
                modules.add(arg)
            if op.name == "STOP":
                break
        read = "complete"
    # a damaged or unknown pickle is reported, the notebook goes on
    except Exception as exc:
        read = f"stopped: {type(exc).__name__}"
    return {
        "bytes": len(blob),
        "read": read,
        "plain_bundle": SPARK_BUNDLE_MARK.encode() in blob,
        "uuids": sorted({u.decode() for u in _UUID_BYTES.findall(blob)}),
        "words": {w.decode(): blob.count(w) for w in _SESSION_WORDS if w in blob},
        "spark_modules": sorted(modules)[:8],
    }


def inspect_spark_bundles(ecosystems) -> None:
    """Print what one stored pickle of each training run holds, so that a session id
    inside it shows. One Spark model per run and ecosystem; a failure is printed."""
    for eco in ecosystems:
        rows = (
            read_model("candidate_results", ecosystem=eco)
            .filter(
                F.col("model_name").endswith("_spark")
                & (F.col("artifact_status") == "ok")
                & ~F.col("smoke")
            )
            .select("task_id", "model_name", "run_id", "mlflow_run_id")
            .distinct()
            .collect()
        )
        first = {}
        for r in sorted(
            rows, key=lambda r: (r["run_id"], r["task_id"], r["model_name"])
        ):
            first.setdefault(r["run_id"], r)
        for run_id, r in first.items():
            label = f"{eco} {run_id} {r['task_id']} {r['model_name']}"
            try:
                with open(bundle_file(r), "rb") as fh:
                    print(f"PICKLE {label}: {pickle_report(fh.read())}")
            # a failed read of one file does not stop the others
            except Exception as exc:
                print(f"PICKLE {label}: {type(exc).__name__}: {str(exc)[:200]}")


# COMMAND ----------

# DBTITLE 1,Isolated candidate runner


def run_candidate(
    ctx: TaskContext,
    name: str,
    family: str,
    fit_fn,
    *,
    requires=(),
    params=None,
    stage: str = "candidate",
    limit_seconds=None,
):
    """Run one candidate in isolation and record exactly what happened.

    fit_fn() returns (bundle, metrics dict, n_rows). A missing library, a timeout
    (`limit_seconds`, default by family) or an exception becomes a recorded row and
    the notebook goes on; a failing baseline is re-raised because it means the
    plumbing is wrong. The rows are stored at once. A model that an interrupted run
    stored is kept, and a lost Spark session is raised, never recorded."""
    kept = getattr(ctx, "kept", {})
    if name in kept:
        metrics = kept.pop(name)
        ctx.summary.append((name, stage, "ok", metrics.get(ctx.primary_metric)))
        note = f"{ctx.task_id} ({name})"
        if note not in KEPT_MODELS:
            KEPT_MODELS.append(note)
        print(f"KEEP {name}: stored earlier, same data and settings")
        return metrics
    if params is None:
        params = {}
    missing = missing_libraries(requires)
    if missing:
        record_result(
            ctx,
            name,
            family,
            stage,
            "skipped_library_unavailable",
            {},
            None,
            f"missing: {', '.join(missing)}",
            None,
            "none",
            params,
        )
        print(f"SKIP {name}: missing {missing}")
        return None
    limit = candidate_limit(family) if limit_seconds is None else limit_seconds
    print(f"START {name} [{family}] task={ctx.task_id} limit={limit} s")
    started = _time.time()
    try:
        with candidate_guard(f"{name} {ctx.task_id}", limit):
            bundle, metrics, n_rows = fit_fn()
    # one failed candidate is recorded and the next one runs
    except Exception as exc:
        if session_was_lost():
            raise
        detail = f"{type(exc).__name__}: {str(exc)[:600]}"
        record_result(
            ctx, name, family, stage, "failed", {}, None, detail, None, "none", params
        )
        print(f"FAIL {name}: {detail}")
        if stage == "baseline":
            raise
        _gc.collect()
        return None
    # a fit outside Spark can outlive the session; its result is stored all the same
    ensure_spark_session(f"{ctx.task_id} ({name})")
    run_id, artifact = log_candidate_to_mlflow(
        ctx, name, family, params, metrics, bundle
    )
    ensure_spark_session(f"{ctx.task_id} ({name})")
    record_result(
        ctx,
        name,
        family,
        stage,
        "ok",
        metrics,
        n_rows,
        f"seconds={_time.time() - started:.1f}; fingerprint={ctx.fingerprint()}",
        run_id,
        artifact,
        params,
    )
    _SESSION["saved"].add(name)
    shown = {k: round(v, 4) for k, v in metrics.items() if _finite(v) is not None}
    print(f"OK   {name} [{artifact}]: {shown}")
    del bundle
    _gc.collect()
    if session_losses() > 1:
        raise RuntimeError(f"stopped after {name}, which is stored")
    return metrics


def finish_task(ctx: TaskContext) -> None:
    """Hard-fail unless the baseline ran; print the per-status summary."""
    unused = getattr(ctx, "kept", {})
    if unused:
        # models of the other path (driver or Spark) that this run did not ask for
        names = ", ".join(f"'{name}'" for name in sorted(unused))
        delete_model_rows(
            "candidate_results",
            ctx.ecosystem,
            f"task_id = '{ctx.task_id}' AND smoke = {str(ctx.smoke).lower()} "
            f"AND model_name IN ({names})",
        )
    for name, stage, status, value in ctx.summary[:50]:
        print(f"  {name:32s} {stage:10s} {status:12s} {ctx.primary_metric}={value}")
    baseline_ok = any(s[1] == "baseline" and s[2] == "ok" for s in ctx.summary)
    record_task_context(
        ctx, "finished", detail=finished_detail(baseline_ok, ctx.fingerprint())
    )
    check(
        ctx.component,
        "models",
        "baseline_recorded",
        baseline_ok,
        detail=f"task={ctx.task_id}",
        rid=ctx.rid,
    )


# COMMAND ----------

# DBTITLE 1,Guard -- one check of a gate notebook


GUARD_SHOWN_OFFENDERS = 50


def guard(component, rid, name, offenders, detail) -> None:
    """A gate check that passes when `offenders` is empty; the detail shows every
    offender up to `GUARD_SHOWN_OFFENDERS`, then the number left out, and the metric
    value is their count."""
    shown = list(offenders)[:GUARD_SHOWN_OFFENDERS]
    left_out = len(offenders) - len(shown)
    more = f" and {left_out} more" if left_out else ""
    check(
        component,
        MODEL_STAGE,
        name,
        not offenders,
        detail=f"{detail}: {shown}{more}",
        metric_value=float(len(offenders)),
        rid=rid,
    )


# COMMAND ----------

# DBTITLE 1,Findings section of one notebook (src/findings/model_findings)

NOTEBOOK_FINDINGS_SUBDIR = "src/findings/model_findings"
FINDINGS_ROW_LIMIT = 30
FINDINGS_COLUMNS = {
    "candidate_results": [
        "task_id",
        "model_name",
        "family",
        "stage",
        "partition",
        "metric",
        "value",
        "n_rows",
        "status",
        "detail",
    ],
    "candidate_selection": [
        "task_id",
        "model_name",
        "rank",
        "primary_metric",
        "primary_value",
        "is_baseline",
    ],
    "task_run_context": [
        "task_id",
        "status",
        "smoke",
        "frozen_delta_version",
        "detail",
        "recorded_at",
    ],
    "evaluation_run_context": [
        "task_id",
        "status",
        "smoke",
        "frozen_delta_version",
        "detail",
        "recorded_at",
    ],
    "evaluation_results": [
        "task_id",
        "model_name",
        "stage",
        "partition",
        "metric",
        "value",
        "validation_value",
        "n_rows",
        "status",
        "detail",
    ],
    "evaluation_flags": [
        "task_id",
        "model_name",
        "stage",
        "flag",
        "detail",
        "value",
        "threshold",
    ],
    "evaluation_spec": ["dataset_id", "spec_key", "spec_value"],
    "approval_spec": ["rule_id", "rule_class", "parameter", "parameter_value"],
    "model_approval": [
        "task_id",
        "model_name",
        "role",
        "decision",
        "restriction",
        "overridden",
        "primary_metric",
        "validation_value",
        "evaluated_value",
    ],
    "model_registry": [
        "task_id",
        "model_name",
        "role",
        "version",
        "lifecycle_status",
        "decision",
        "validation_value",
        "reason",
    ],
    "registry_check": [
        "task_id",
        "model_name",
        "role",
        "registry_version",
        "processor_type",
        "reload_status",
        "rescore_status",
        "gap_relative",
        "status",
        "detail",
    ],
    "monitoring_spec": ["parameter", "parameter_value"],
    "reference_profile": [
        "task_id",
        "model_name",
        "subject",
        "value_kind",
        "n_rows",
        "null_rate",
    ],
    "model_predictions": [
        "task_id",
        "model_name",
        "window_id",
        "row_key",
        "prediction",
    ],
    "monitoring_results": [
        "task_id",
        "model_name",
        "window_id",
        "check_kind",
        "subject",
        "value",
        "level",
    ],
    "monitoring_flags": [
        "task_id",
        "model_name",
        "window_id",
        "check_kind",
        "subject",
        "level",
        "value",
        "threshold",
    ],
    "monitoring_triggers": [
        "task_id",
        "model_name",
        "trigger_kind",
        "source",
        "condition",
        "value",
        "threshold",
    ],
}
# tables without a run id are summarised by these columns
FINDINGS_GROUPED: dict = {}


def _findings_dir() -> str:
    return _os.path.join(find_repo_root(), NOTEBOOK_FINDINGS_SUBDIR)


def findings_file_name(stem: str, smoke: bool) -> str:
    return f"{stem}{'_smoke' if smoke else ''}.md"


def findings_file_text(heading: str, title: str, body: str, smoke: bool, now) -> str:
    """One notebook, one file: no other notebook writes it, so parallel tasks of a
    job cannot overwrite each other."""
    return scrub_private(
        "\n".join(
            [
                f"# {heading}{' (SMOKE RUN)' if smoke else ''}",
                "",
                (
                    "_Auto-generated by the model notebooks (`databricks/models/`). "
                    "One file per notebook; a re-run replaces it. "
                    f"Generated: {now.strftime('%Y-%m-%dT%H:%MZ')}_"
                ),
                "",
                f"## {title}",
                "",
                body,
            ]
        )
        + "\n"
    )


def write_findings_section(stem, heading, title, body, smoke, now) -> None:
    """Write the findings of one notebook run to notebooks/<stem>[_smoke].md."""
    folder = _os.path.join(_findings_dir(), "notebooks")
    _os.makedirs(folder, exist_ok=True)
    path = _os.path.join(folder, findings_file_name(stem, smoke))
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(findings_file_text(heading, title, body, smoke, now))
    print(f"findings export -> {path}")


SECTION_MARK = "<!-- section: "


def notebook_findings_group(name: str) -> tuple[str, bool, str]:
    """(file prefix, smoke run, section key) of a per-notebook findings file name."""
    stem = name[: -len(".md")]
    smoke = stem.endswith("_smoke")
    key = stem[: -len("_smoke")] if smoke else stem
    return key.split("__", 1)[0], smoke, key


def section_of_findings_file(text: str) -> str:
    """The part of a per-notebook file from its first second-level heading on."""
    return text[text.index("\n## ") + 1 :].rstrip("\n")


def read_merged_sections(text: str) -> dict[str, str]:
    sections = {}
    for part in text.split(SECTION_MARK)[1:]:
        key, _, body = part.partition(" -->\n")
        sections[key] = body.strip("\n")
    return sections


def merged_findings_text(prefix: str, sections: dict[str, str], smoke, now) -> str:
    title = prefix.upper().replace("_", " ")
    lines = [
        f"# {title} NOTEBOOK FINDINGS{' (SMOKE RUN)' if smoke else ''}",
        "",
        (
            "_Merged by the findings gate from the files of the model notebooks; "
            "a section is replaced when its notebook runs again. "
            f"Generated: {now.strftime('%Y-%m-%dT%H:%MZ')}_"
        ),
    ]
    for key in sorted(sections):
        lines += ["", f"{SECTION_MARK}{key} -->", sections[key]]
    return "\n".join(lines) + "\n"


def merge_notebook_findings() -> list[str]:
    """Merge notebooks/*.md into <prefix>_notebooks[_smoke].md, then delete them.
    Only a gate task may call it: it is the single writer of the merged files."""
    root = _findings_dir()
    folder = _os.path.join(root, "notebooks")
    names = (
        sorted(n for n in _os.listdir(folder) if n.endswith(".md"))
        if _os.path.isdir(folder)
        else []
    )
    groups: dict[tuple[str, bool], dict[str, str]] = {}
    for name in names:
        prefix, smoke, key = notebook_findings_group(name)
        groups.setdefault((prefix, smoke), {})[key] = name
    now = _dt.datetime.now(tz=_dt.UTC)
    written = []
    for (prefix, smoke), files in sorted(groups.items()):
        target = f"{prefix}_notebooks{'_smoke' if smoke else ''}.md"
        path = _os.path.join(root, target)
        sections = {}
        if _os.path.isfile(path):
            with open(path, encoding="utf-8") as fh:
                sections = read_merged_sections(fh.read())
        for key, name in files.items():
            with open(_os.path.join(folder, name), encoding="utf-8") as fh:
                sections[key] = section_of_findings_file(fh.read())
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(merged_findings_text(prefix, sections, smoke, now))
        written.append(target)
        print(f"OK  {target}: {len(files)} section(s) merged")
    for name in names:
        _os.remove(_os.path.join(folder, name))
    print(f"{len(names)} notebook file(s) merged and removed")
    return written


# A stage with one notebook has no folder: stage -> (file in `databricks/models`,
# stem of its check rows and findings, which keep the earlier numbered name).
ROOT_NOTEBOOKS = {
    "train": ("train.py", "01_train"),
    "evaluate": ("evaluate.py", "01_evaluate"),
    "register": ("register_models.py", "01_register_models"),
}


def notebook_stems(stages) -> set:
    """Stems of the notebooks of the stages in this checkout: the file names in a stage
    folder, or the stem of a stage notebook in `databricks/models`; a check row of a
    notebook that is gone is no current check."""
    root = _os.path.dirname(_os.path.dirname(_os.path.dirname(_findings_dir())))
    models = _os.path.join(root, "databricks", "models")
    names = set()
    for stage in stages:
        folder = _os.path.join(models, stage)
        if _os.path.isdir(folder):
            names |= {n[:-3] for n in _os.listdir(folder) if n.endswith(".py")}
        file, stem = ROOT_NOTEBOOKS.get(stage, (None, None))
        if file and _os.path.isfile(_os.path.join(models, file)):
            names.add(stem)
    return names


def current_check_rows(rows, stems) -> list:
    """The latest row of every (component, check) whose component is `models/<stage>/
    <name>` with a name that is a notebook of `stems`, a task or a check-only task.
    Rows of earlier layouts and earlier runs stay in the audit table, not in the
    findings."""
    names = set(stems) | set(TASK_BY_ID) | {e["task_id"] for e in CHECK_ONLY.values()}
    latest: dict = {}
    for r in rows:
        parts = r["component"].split("/")
        if len(parts) != 3 or parts[2] not in names:
            continue
        key = (r["component"], r["metric_name"])
        if key not in latest or r["recorded_at"] > latest[key]["recorded_at"]:
            latest[key] = r
    return sorted(latest.values(), key=lambda r: r["recorded_at"])


def table_findings(table, ecosystem, run_id, task_ids=None, smoke=None) -> str:
    """Markdown for the rows one run wrote to a model table."""
    full = model_fqn(table, ecosystem)
    if not spark.catalog.tableExists(full):
        return f"_table `{table}` does not exist_"
    frame = read_model(table, ecosystem=ecosystem)
    columns = [c for c in frame.columns if c != ECOSYSTEM_COLUMN]
    if table in FINDINGS_GROUPED:
        keys = FINDINGS_GROUPED[table]
        rows = frame.groupBy(*keys).count().orderBy(*keys).collect()
        return markdown_table([*keys, "rows"], [tuple(r) for r in rows])
    if "run_id" in columns:
        frame = frame.filter(F.col("run_id") == run_id)
    if task_ids and "task_id" in columns:
        frame = frame.filter(F.col("task_id").isin(*task_ids))
    if smoke is not None and "smoke" in columns:
        frame = frame.filter(F.col("smoke") == smoke)
    total = frame.count()
    if total == 0:
        return "_no rows for this run_"
    shown = [c for c in FINDINGS_COLUMNS.get(table, columns) if c in columns]
    rows = frame.select(*shown).limit(FINDINGS_ROW_LIMIT).collect()
    note = f"{total} row(s)"
    if total > FINDINGS_ROW_LIMIT:
        note += f", first {FINDINGS_ROW_LIMIT} shown"
    table_text = markdown_table(
        shown,
        [tuple(round(v, 4) if isinstance(v, float) else v for v in r) for r in rows],
    )
    return f"{note}\n\n{table_text}"


def write_model_findings(
    ecosystems,
    notebook_key,
    title,
    tables,
    run_id,
    task_ids=None,
    smoke=None,
    notes=None,
) -> None:
    """Write what one notebook run recorded in `tables`, one file per ecosystem
    (notebooks/<ecosystem>__<notebook key>.md; smoke runs: ..._smoke.md).
    `notes` maps an ecosystem to extra lines for the section."""
    now = _dt.datetime.now(tz=_dt.UTC)
    for eco in ecosystems:
        lines = (notes or {}).get(eco, [])
        body = [*lines, ""] if lines else []
        for table in tables:
            body += [
                f"### {table}",
                "",
                table_findings(table, eco, run_id, task_ids, smoke),
                "",
            ]
        write_findings_section(
            f"{eco}__{notebook_key}",
            f"{eco.upper()} MODEL NOTEBOOK FINDINGS",
            title,
            "\n".join(body),
            bool(smoke),
            now,
        )


# COMMAND ----------

# DBTITLE 1,Regression


def _pair(y, p):
    y = np.asarray(y, dtype="float64")
    p = np.asarray(p, dtype="float64")
    ok = np.isfinite(y) & np.isfinite(p)
    return y[ok], p[ok]


def mae(y, p) -> float:
    y, p = _pair(y, p)
    return float(np.mean(np.abs(y - p))) if len(y) else float("nan")


def rmse(y, p) -> float:
    y, p = _pair(y, p)
    return float(np.sqrt(np.mean((y - p) ** 2))) if len(y) else float("nan")


def skill(model_error: float, baseline_error: float) -> float:
    """1 - model / baseline; positive means better than the baseline."""
    if not np.isfinite(baseline_error) or baseline_error <= 0:
        return float("nan")
    return float(1.0 - model_error / baseline_error)


def pinball(y, q_pred, tau: float) -> float:
    y, q = _pair(y, q_pred)
    if not len(y):
        return float("nan")
    d = y - q
    return float(np.mean(np.maximum(tau * d, (tau - 1.0) * d)))


def bias_metrics(y, pred) -> dict:
    """Signed mean error, that error relative to the mean absolute target, and the
    spread of the predictions relative to the spread of the target."""
    y_, p = _pair(y, pred)
    if not len(y_):
        return {}
    out = {"mean_error": float(np.mean(p - y_))}
    scale = float(np.mean(np.abs(y_)))
    if scale > 0:
        out["mean_error_relative"] = out["mean_error"] / scale
    spread = float(np.std(y_))
    if spread > 0:
        out["pred_std_ratio"] = float(np.std(p)) / spread
    return out


def regression_metrics(y, pred, baseline_pred=None) -> dict:
    out = {"mae": mae(y, pred), "rmse": rmse(y, pred)}
    out.update(bias_metrics(y, pred))
    if baseline_pred is not None:
        out["skill_mae"] = skill(out["mae"], mae(y, baseline_pred))
        out["skill_rmse"] = skill(out["rmse"], rmse(y, baseline_pred))
    return out


def quantile_metrics(y, preds: dict, baseline_preds: dict | None = None) -> dict:
    """preds: {tau: predictions}; pinball per quantile plus coverage of the
    central interval when tau 0.1 and 0.9 are both present."""
    out = {}
    for tau, q in preds.items():
        out[f"pinball_q{round(tau * 100):02d}"] = pinball(y, q, tau)
        if baseline_preds is not None and tau in baseline_preds:
            out[f"skill_pinball_q{round(tau * 100):02d}"] = skill(
                out[f"pinball_q{round(tau * 100):02d}"],
                pinball(y, baseline_preds[tau], tau),
            )
    if 0.1 in preds and 0.9 in preds:
        y_, lo = _pair(y, preds[0.1])
        _, hi = _pair(y, preds[0.9])
        if len(y_) and len(lo) == len(hi) == len(y_):
            out["interval_coverage_80"] = float(np.mean((y_ >= lo) & (y_ <= hi)))
    return out


# COMMAND ----------

# DBTITLE 1,Classification


def average_precision(y_true, score) -> float:
    """Area under the precision-recall curve as average precision."""
    y, s = _pair(y_true, score)
    n_pos = float(np.sum(y > 0))
    if not len(y) or n_pos == 0:
        return float("nan")
    if np.ptp(s) == 0:
        return n_pos / len(y)
    order = np.argsort(-s, kind="mergesort")
    hit = (y[order] > 0).astype("float64")
    tp = np.cumsum(hit)
    precision = tp / np.arange(1, len(hit) + 1)
    return float(np.sum(precision * hit) / n_pos)


def log_loss(y_true, p, eps: float = 1e-15) -> float:
    y, q = _pair(y_true, p)
    if not len(y):
        return float("nan")
    q = np.clip(q, eps, 1 - eps)
    return float(-np.mean(y * np.log(q) + (1 - y) * np.log(1 - q)))


def calibration_error(y_true, p, bins: int = 10) -> float:
    """Expected calibration error over equal-width probability bins."""
    y, q = _pair(y_true, p)
    if not len(y):
        return float("nan")
    idx = np.minimum((np.clip(q, 0, 1) * bins).astype(int), bins - 1)
    err = 0.0
    for b in range(bins):
        m = idx == b
        if m.any():
            err += m.sum() / len(y) * abs(float(y[m].mean()) - float(q[m].mean()))
    return float(err)


def classification_metrics(y_true, p) -> dict:
    y, q = _pair(y_true, p)
    return {
        "pr_auc": average_precision(y, q),
        "log_loss": log_loss(y, q),
        "calibration_error": calibration_error(y, q),
        "base_rate": float(np.mean(y)) if len(y) else float("nan"),
        "pred_mean": float(np.mean(q)) if len(q) else float("nan"),
        "pred_positive_share": float(np.mean(q >= 0.5)) if len(q) else float("nan"),
    }


# COMMAND ----------

# DBTITLE 1,Survival


def concordance_index(duration, event, risk) -> float:
    """Harrell's C: among comparable pairs, the share where the higher risk
    failed first; risk ties count one half."""
    d = np.asarray(duration, dtype="float64")
    e = np.asarray(event, dtype="float64") > 0
    r = np.asarray(risk, dtype="float64")
    ok = np.isfinite(d) & np.isfinite(r)
    d, e, r = d[ok], e[ok], r[ok]
    conc = 0.0
    comparable = 0.0
    for i in np.flatnonzero(e):
        later = d > d[i]
        n = float(later.sum())
        if n == 0:
            continue
        comparable += n
        conc += float(np.sum(r[i] > r[later])) + 0.5 * float(np.sum(r[i] == r[later]))
    return float(conc / comparable) if comparable else float("nan")


def kaplan_meier(duration, event):
    """(sorted unique event times, survival after each) for right-censored data."""
    d = np.asarray(duration, dtype="float64")
    e = np.asarray(event, dtype="float64") > 0
    ok = np.isfinite(d)
    d, e = d[ok], e[ok]
    times = np.unique(d[e])
    surv = np.ones(len(times))
    s = 1.0
    for k, t in enumerate(times):
        at_risk = float(np.sum(d >= t))
        deaths = float(np.sum((d == t) & e))
        if at_risk > 0:
            s *= 1.0 - deaths / at_risk
        surv[k] = s
    return times, surv


def km_at(times, surv, t) -> np.ndarray:
    """Step-function value of a Kaplan-Meier curve at t (1 before the first event)."""
    t = np.atleast_1d(np.asarray(t, dtype="float64"))
    if len(times) == 0:
        return np.ones(len(t))
    idx = np.searchsorted(times, t, side="right") - 1
    return np.where(idx >= 0, np.asarray(surv)[np.maximum(idx, 0)], 1.0)


def brier_at(duration, event, surv_at_t, horizon: float) -> float:
    """Inverse-probability-of-censoring weighted Brier score at one horizon."""
    d = np.asarray(duration, dtype="float64")
    e = np.asarray(event, dtype="float64") > 0
    s = np.asarray(surv_at_t, dtype="float64")
    ok = np.isfinite(d) & np.isfinite(s)
    d, e, s = d[ok], e[ok], s[ok]
    if not len(d):
        return float("nan")
    ct, cs = kaplan_meier(d, ~e)
    g_d = np.maximum(km_at(ct, cs, d), 1e-6)
    g_h = float(np.maximum(km_at(ct, cs, horizon)[0], 1e-6))
    score = np.zeros(len(d))
    failed = (d <= horizon) & e
    alive = d > horizon
    score[failed] = (s[failed] ** 2) / g_d[failed]
    score[alive] = ((1.0 - s[alive]) ** 2) / g_h
    return float(np.mean(score))


def survival_calibration_gap(duration, event, surv_at_t, horizon: float) -> float:
    """Absolute gap between the mean predicted survival and the Kaplan-Meier
    observed survival at the horizon."""
    times, surv = kaplan_meier(duration, event)
    observed = float(km_at(times, surv, horizon)[0])
    s = np.asarray(surv_at_t, dtype="float64")
    s = s[np.isfinite(s)]
    return float(abs(np.mean(s) - observed)) if len(s) else float("nan")


# COMMAND ----------

# DBTITLE 1,Ranking


def ranking_metrics(ranks, ks=(5, 10, 20)) -> dict:
    """ranks: 1-based rank of the true item per case; inf when it is not ranked."""
    r = np.asarray(ranks, dtype="float64")
    if not len(r):
        return {}
    out = {}
    for k in ks:
        hit = r <= k
        out[f"recall_at_{k}"] = float(np.mean(hit))
        out[f"ndcg_at_{k}"] = float(np.mean(np.where(hit, 1.0 / np.log2(r + 1.0), 0.0)))
    out["mrr"] = float(np.mean(np.where(np.isfinite(r), 1.0 / r, 0.0)))
    return out


# COMMAND ----------

# DBTITLE 1,Reconstruction, anomaly and agreement


def detection_metrics(injected, flagged, flagged_uninjected_rate: float) -> dict:
    """Precision and recall of flags against injected anomalies, plus the flag
    rate on the same series before injection."""
    inj = np.asarray(injected, dtype=bool)
    fl = np.asarray(flagged, dtype=bool)
    tp = float(np.sum(inj & fl))
    precision = tp / float(fl.sum()) if fl.sum() else float("nan")
    recall = tp / float(inj.sum()) if inj.sum() else float("nan")
    return {
        "precision": float(precision),
        "recall": float(recall),
        "flag_rate": float(flagged_uninjected_rate),
    }


def agreement_metrics(logged, predicted, reward) -> dict:
    """Top-1 action agreement and the logged reward where the policy agrees
    and disagrees with the logged action."""
    lg = np.asarray(logged)
    pr = np.asarray(predicted)
    rw = np.asarray(reward, dtype="float64")
    agree = lg == pr
    out = {"action_agreement": float(np.mean(agree)) if len(agree) else float("nan")}
    out["reward_when_agree"] = (
        float(np.mean(rw[agree])) if agree.any() else float("nan")
    )
    out["reward_when_disagree"] = (
        float(np.mean(rw[~agree])) if (~agree).any() else float("nan")
    )
    total = float(np.sum(rw))
    out["reward_weighted_agreement"] = (
        float(np.sum(rw[agree]) / total) if total != 0 else float("nan")
    )
    return out


# COMMAND ----------

# DBTITLE 1,Multi-class metrics


def per_class_precision_recall(y_true, y_pred, labels, min_rows: int = 10) -> dict:
    """{label: (precision, recall, n_true, estimable)}; a class with fewer than
    min_rows true rows is marked not estimable and its scores are nan."""
    yt = np.asarray(y_true)
    yp = np.asarray(y_pred)
    out = {}
    for lab in labels:
        n_true = int(np.sum(yt == lab))
        tp = float(np.sum((yt == lab) & (yp == lab)))
        n_pred = float(np.sum(yp == lab))
        ok = n_true >= min_rows
        precision = tp / n_pred if n_pred else float("nan")
        recall = tp / n_true if n_true else float("nan")
        out[lab] = (
            precision if ok else float("nan"),
            recall if ok else float("nan"),
            n_true,
            ok,
        )
    return out


def multiclass_metrics(y_true, y_pred, labels) -> dict:
    """Accuracy, balanced accuracy and, per class, precision, recall and the true
    row count; a class below the minimum rows is marked not estimable."""
    per = per_class_precision_recall(y_true, y_pred, labels, MIN_CLASS_ROWS)
    yt, yp = np.asarray(y_true), np.asarray(y_pred)
    out = {"accuracy": float(np.mean(yt == yp))}
    recalls = []
    for lab, (p, r, n, ok) in per.items():
        out[f"precision__{lab}"] = p
        out[f"recall__{lab}"] = r
        out[f"n_true__{lab}"] = float(n)
        out[f"estimable__{lab}"] = 1.0 if ok else 0.0
        if n:
            recalls.append(float(np.sum((yt == lab) & (yp == lab))) / n)
    out["estimable_classes"] = float(sum(v[3] for v in per.values()))
    out["balanced_accuracy"] = float(np.mean(recalls)) if recalls else float("nan")
    return out


# COMMAND ----------

# DBTITLE 1,Baselines


def _lookup(pdf, cols, table, fallback):
    merged = pdf[cols].merge(table, on=cols, how="left")
    return merged["value"].fillna(fallback).to_numpy(dtype="float64")


class BaselineModel:
    """A fitted baseline; state holds the train statistics it needs."""

    def __init__(self, kind, **state):
        self.kind = kind
        self.state = state

    def predict(self, pdf):
        k, s = self.kind, self.state
        if k == "constant":
            return np.full(len(pdf), s["value"], dtype="float64")
        if k == "column":
            col = (
                s["column"] if s["column"] in pdf.columns else s["column"] + "_imputed"
            )
            v = pd.to_numeric(pdf[col], errors="coerce").to_numpy(dtype="float64")
            return np.where(np.isfinite(v), v, s["fallback"])
        if k == "group_mean":
            return _lookup(pdf, s["cols"], s["table"], s["fallback"])
        if k == "group_ratio":
            d = s["denominator"]
            d = d + "_imputed" if d + "_imputed" in pdf.columns else d
            denom = pd.to_numeric(pdf[d], errors="coerce").to_numpy(dtype="float64")
            denom = np.where(np.isfinite(denom), denom, s["denominator_fallback"])
            return _lookup(pdf, s["cols"], s["table"], s["fallback"]) * denom
        raise ValueError(f"unknown baseline kind {k}")


def fit_baseline(train: pd.DataFrame, target: str, spec: dict) -> BaselineModel:
    """spec: kind plus its arguments; fitted on the training rows only."""
    kind = spec["kind"]
    y = pd.to_numeric(train[target], errors="coerce")
    if kind in ("train_mean", "base_rate"):
        return BaselineModel("constant", value=float(y.mean()))
    if kind == "zero":
        return BaselineModel("constant", value=0.0)
    if kind == "column":
        return BaselineModel(
            "column", column=spec["column"], fallback=float(y.median())
        )
    if kind == "group_mean":
        cols = spec["cols"]
        table = train.assign(_y=y).groupby(cols)["_y"].mean().reset_index(name="value")
        return BaselineModel(
            "group_mean", cols=cols, table=table, fallback=float(y.mean())
        )
    if kind == "group_ratio":
        d = spec["denominator"]
        dcol = d + "_imputed" if d + "_imputed" in train.columns else d
        denom = pd.to_numeric(train[dcol], errors="coerce")
        ratio = (y / denom).where(denom > 0)
        table = (
            train.assign(_y=ratio)
            .groupby(spec["cols"])["_y"]
            .mean()
            .reset_index(name="value")
        )
        return BaselineModel(
            "group_ratio",
            cols=spec["cols"],
            table=table,
            fallback=float(ratio.mean()),
            denominator=d,
            denominator_fallback=float(denom.median()),
        )
    raise ValueError(f"unknown baseline kind {kind}")


class QuantileBaseline:
    """Empirical train quantiles, optionally by group (for example month)."""

    def __init__(self, taus, cols, tables, fallback):
        self.taus, self.cols, self.tables, self.fallback = taus, cols, tables, fallback

    def predict(self, pdf):
        out = {}
        for tau in self.taus:
            if self.cols:
                out[tau] = _lookup(pdf, self.cols, self.tables[tau], self.fallback[tau])
            else:
                out[tau] = np.full(len(pdf), self.fallback[tau])
        return out


def fit_quantile_baseline(train, target, taus, cols) -> QuantileBaseline:
    y = pd.to_numeric(train[target], errors="coerce")
    tables, fallback = {}, {}
    for tau in taus:
        fallback[tau] = float(y.quantile(tau))
        if cols:
            tables[tau] = (
                train.assign(_y=y)
                .groupby(cols)["_y"]
                .quantile(tau)
                .reset_index(name="value")
            )
    return QuantileBaseline(list(taus), cols, tables, fallback)


# COMMAND ----------

# DBTITLE 1,Estimator builders (each imports its library when called)

GBT_GRID = [
    {"n_estimators": 300, "learning_rate": 0.05, "num_leaves": 31},
    {
        "n_estimators": 300,
        "learning_rate": 0.05,
        "num_leaves": 15,
        "min_child_samples": 50,
    },
]
RIDGE_GRID = [{"alpha": a} for a in (1.0, 10.0, 100.0)]
LOGISTIC_GRID = [{"C": c} for c in (0.1, 1.0, 10.0)]
MLP_GRID = [{"hidden": (32,)}, {"hidden": (64, 32)}]


def _make_ridge(p):
    from sklearn.linear_model import Ridge
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler

    return make_pipeline(StandardScaler(), Ridge(alpha=p["alpha"]))


def _make_mlp(p):
    from sklearn.compose import TransformedTargetRegressor
    from sklearn.neural_network import MLPRegressor
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler

    net = make_pipeline(
        StandardScaler(),
        MLPRegressor(
            hidden_layer_sizes=p["hidden"],
            early_stopping=True,
            max_iter=300,
            random_state=MODEL_SEED,
        ),
    )
    return TransformedTargetRegressor(regressor=net, transformer=StandardScaler())


def _make_lgbm_regressor(p, objective="regression", alpha=None):
    import lightgbm as lgb

    kw = {
        "objective": objective,
        "n_estimators": p["n_estimators"],
        "learning_rate": p["learning_rate"],
        "num_leaves": p["num_leaves"],
        "min_child_samples": p.get("min_child_samples", 20),
        "random_state": MODEL_SEED,
        "verbose": -1,
    }
    if alpha is not None:
        kw["alpha"] = alpha
    return lgb.LGBMRegressor(**kw)


def _make_hgb_regressor(p, loss="squared_error", quantile=None):
    from sklearn.ensemble import HistGradientBoostingRegressor

    kw = {
        "loss": loss,
        "max_iter": p["n_estimators"],
        "learning_rate": p["learning_rate"],
        "max_leaf_nodes": p["num_leaves"],
        "min_samples_leaf": p.get("min_child_samples", 20),
        "random_state": MODEL_SEED,
    }
    if quantile is not None:
        kw["quantile"] = quantile
    return HistGradientBoostingRegressor(**kw)


def _make_logistic(p):
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler

    return make_pipeline(StandardScaler(), LogisticRegression(C=p["C"], max_iter=1000))


def _make_lgbm_classifier(p):
    import lightgbm as lgb

    return lgb.LGBMClassifier(
        n_estimators=p["n_estimators"],
        learning_rate=p["learning_rate"],
        num_leaves=p["num_leaves"],
        min_child_samples=p.get("min_child_samples", 20),
        random_state=MODEL_SEED,
        verbose=-1,
    )


def _make_hgb_classifier(p):
    from sklearn.ensemble import HistGradientBoostingClassifier

    return HistGradientBoostingClassifier(
        max_iter=p["n_estimators"],
        learning_rate=p["learning_rate"],
        max_leaf_nodes=p["num_leaves"],
        min_samples_leaf=p.get("min_child_samples", 20),
        random_state=MODEL_SEED,
    )


# name -> (required libraries, needs filled inputs, grid, builder)
REGRESSORS = {
    "ridge": (("sklearn",), True, RIDGE_GRID, _make_ridge),
    "gbt_lightgbm": (("lightgbm",), False, GBT_GRID, _make_lgbm_regressor),
    "gbt_sklearn": (("sklearn",), False, GBT_GRID, _make_hgb_regressor),
    "poisson_gbt_lightgbm": (
        ("lightgbm",),
        False,
        GBT_GRID,
        lambda p: _make_lgbm_regressor(p, "poisson"),
    ),
    "poisson_gbt_sklearn": (
        ("sklearn",),
        False,
        GBT_GRID,
        lambda p: _make_hgb_regressor(p, "poisson"),
    ),
    "mlp": (("sklearn",), True, MLP_GRID, _make_mlp),
}
CLASSIFIERS = {
    "logistic": (("sklearn",), True, LOGISTIC_GRID, _make_logistic),
    "gbt_lightgbm": (("lightgbm",), False, GBT_GRID, _make_lgbm_classifier),
    "gbt_sklearn": (("sklearn",), False, GBT_GRID, _make_hgb_classifier),
}
QUANTILE_MODELS = {
    "quantile_gbt_lightgbm": (
        ("lightgbm",),
        False,
        lambda p, tau: _make_lgbm_regressor(p, "quantile", alpha=tau),
    ),
    "quantile_gbt_sklearn": (
        ("sklearn",),
        False,
        lambda p, tau: _make_hgb_regressor(p, "quantile", quantile=tau),
    ),
}


class TabularBundle:
    """A fitted candidate plus its encoder; predict() takes the raw frame."""

    def __init__(self, encoder, model, task, fill, quantile_models=None):
        self.encoder = encoder
        self.model = model
        self.task = task
        self.fill = fill
        self.quantile_models = quantile_models

    def predict(self, pdf):
        x = self.encoder.transform(pdf, fill=self.fill)
        if self.task == "classification":
            return self.model.predict_proba(x)[:, 1]
        if self.task == "quantile":
            raw = np.column_stack(
                [
                    self.quantile_models[t].predict(x)
                    for t in sorted(self.quantile_models)
                ]
            )
            srt = np.sort(raw, axis=1)
            return dict(zip(sorted(self.quantile_models), srt.T, strict=True))
        return self.model.predict(x)


# COMMAND ----------

# DBTITLE 1,Frame preparation shared by the tabular runners


def _prepare_columns(ctx, df, spec):
    """(features, columns): the features of the task and every column a runner reads:
    the target, partition, folds, keys and any baseline columns. `extra_features` are
    columns added after the contract was registered (see the load notebook)."""
    feats = resolve_features(
        ctx,
        df.columns,
        id_features=[*spec.get("id_features", ()), *spec.get("extra_features", ())],
        drop=spec.get("drop", ()),
    )
    base = spec.get("baseline", {})
    extra = [base.get("column"), base.get("denominator"), *base.get("cols", [])]
    extra += [*spec.get("quantile_cols", []), spec.get("date_col")]
    extra += spec.get("diagnostic", {}).get("cols", [])
    needed = [spec["target"], "partition", "fold_id", *spec["key_cols"], *extra]
    have = set(df.columns)
    cols = []
    for c in [*feats, *needed]:
        for cand in (c, f"{c}_imputed" if c else None):
            if cand and cand in have and cand not in cols:
                cols.append(cand)
    return feats, cols


def _prepare(ctx, df, spec):
    """(pandas frame, features, row fraction): train and validation rows with
    the target, features, folds and any baseline columns."""
    feats, cols = _prepare_columns(ctx, df, spec)
    pdf, fraction = to_training_frame(df, key_cols=spec["key_cols"], columns=cols)
    y = pd.to_numeric(pdf[spec["target"]], errors="coerce")
    pdf = pdf[np.isfinite(y.to_numpy(dtype="float64"))].reset_index(drop=True)
    parts = pdf["partition"].value_counts().to_dict()
    if not parts.get("train") or not parts.get("validation"):
        raise RuntimeError(f"need train and validation rows, have {parts}")
    return pdf, feats, fraction


def _masks(pdf):
    return (pdf["partition"] == "train").to_numpy(), (
        pdf["partition"] == "validation"
    ).to_numpy()


def _required_masks(pdf):
    """The train and validation masks; a task needs rows in both."""
    tr_m, va_m = _masks(pdf)
    if not tr_m.any() or not va_m.any():
        raise RuntimeError("need train and validation rows")
    return tr_m, va_m


def _train_valid_rows(pdf):
    """The train and validation rows of a frame; a task needs rows in both."""
    train = pdf[pdf["partition"] == "train"].reset_index(drop=True)
    valid = pdf[pdf["partition"] == "validation"].reset_index(drop=True)
    if train.empty or valid.empty:
        raise RuntimeError(
            f"need train and validation rows, have {len(train)} / {len(valid)}"
        )
    return train, valid


def _train_sample(tr_m):
    """Row positions of the training rows used for the train-side metrics, capped."""
    idx = np.flatnonzero(tr_m)
    if len(idx) > TUNE_MAX_ROWS:
        idx = idx[:: len(idx) // TUNE_MAX_ROWS + 1]
    return idx


def _tune(ctx, spec, pdf, x, y, grid, build, scorer, tr_m):
    """Best grid entry by rolling or grouped folds inside train; the first entry
    when the frame is large or has no folds."""
    if int(tr_m.sum()) > TUNE_MAX_ROWS or len(grid) == 1:
        return grid[0]
    folds = fold_splits(
        pdf,
        spec.get("fold_mode", "none"),
        date_col=spec.get("date_col"),
        gap_days=spec.get("gap_days", 0),
    )

    def fit_score(params, tr, va):
        model = build(params).fit(x[tr], y[tr])
        return scorer(model, x[va], y[va])

    return pick_params(grid, folds, fit_score)


# COMMAND ----------

# DBTITLE 1,Regression runner (point and quantile candidates)


def _point_metrics(y, pred, base_pred, price):
    m = regression_metrics(y, pred, base_pred)
    if price:
        m["pinball_q50"] = pinball(y, pred, 0.5)
    return m


def _diagnostic_metrics(y, pred, frame, diag, diag_pred, skill=True):
    """Skill over the group-mean diagnostic and the error per group."""
    out = {}
    denominator = mae(y, diag_pred)
    if skill and denominator > 0:
        out[f"skill_mae_vs_{diag['name']}"] = 1.0 - mae(y, pred) / denominator
    groups = frame[diag["group_col"]].astype(str).to_numpy()
    for g in np.unique(groups):
        sel = groups == g
        out[f"mae__{diag['group_col']}__{g}"] = mae(y[sel], pred[sel])
    return out


def _regression_baselines(ctx, spec, pdf, y, tr_m, va_m, price, fraction):
    """Record the baseline, the diagnostic model and the empirical quantiles of a
    regression task. Returns the baseline predictions on the validation rows, the
    function of the group metrics and the quantile baseline (None without one)."""
    base = fit_baseline(pdf[tr_m], spec["target"], spec["baseline"])
    base_pred = base.predict(pdf[va_m])
    diag = spec.get("diagnostic")
    diag_pred = None
    if diag:
        diag_model = fit_baseline(
            pdf[tr_m], spec["target"], {"kind": "group_mean", "cols": diag["cols"]}
        )
        diag_pred = diag_model.predict(pdf[va_m])

    def group_extras(pred, skill=True):
        if not diag:
            return {}
        return _diagnostic_metrics(
            y[va_m], pred, pdf[va_m], diag, diag_pred, skill=skill
        )

    run_candidate(
        ctx,
        spec["baseline"].get("name", spec["baseline"]["kind"]),
        "baseline",
        lambda: (
            base,
            {
                **_point_metrics(y[va_m], base_pred, None, price),
                **group_extras(base_pred),
            },
            int(va_m.sum()),
        ),
        params={"row_fraction": round(fraction, 4)},
        stage="baseline",
    )
    if diag:
        run_candidate(
            ctx,
            diag["name"],
            "baseline",
            lambda: (
                diag_model,
                {
                    **regression_metrics(y[va_m], diag_pred, base_pred),
                    **group_extras(diag_pred, skill=False),
                },
                int(va_m.sum()),
            ),
            params={"cols": diag["cols"]},
            stage="diagnostic",
        )
    qbase = None
    if spec.get("quantile"):
        qbase = fit_quantile_baseline(
            pdf[tr_m], spec["target"], QUANTILES, spec.get("quantile_cols", [])
        )
        qpred = qbase.predict(pdf[va_m])
        run_candidate(
            ctx,
            "empirical_quantiles",
            "baseline",
            lambda: (qbase, quantile_metrics(y[va_m], qpred), int(va_m.sum())),
            params={"cols": spec.get("quantile_cols", [])},
            stage="baseline",
        )
    return base_pred, group_extras, qbase


def _regression_point_fit(
    ctx, spec, frame, enc, price, base_pred, group_extras, model_spec, params
):
    """The fit step of one point regressor. `frame` is (rows, target, train mask,
    validation mask); the step adds the tuned settings to `params`."""
    pdf, y, tr_m, va_m = frame
    _requires, fill, grid, build = model_spec

    def fit():
        x = enc.transform(pdf, fill=fill)
        best = _tune(
            ctx,
            spec,
            pdf,
            x,
            y,
            grid,
            build,
            lambda m, xv, yv: mae(yv, m.predict(xv)),
            tr_m,
        )
        params.update(best)
        model = build(best).fit(x[tr_m], y[tr_m])
        pred = model.predict(x[va_m])
        metrics = _point_metrics(y[va_m], pred, base_pred, price)
        metrics.update(group_extras(pred))
        tr_s = _train_sample(tr_m)
        metrics.update(
            train_side(
                lambda: {
                    f"train_{k}": v
                    for k, v in regression_metrics(
                        y[tr_s], model.predict(x[tr_s])
                    ).items()
                    if k in ("mae", "rmse")
                }
            )
        )
        return (
            TabularBundle(enc, model, "regression", fill),
            metrics,
            int(va_m.sum()),
        )

    return fit


def _regression_quantile_fit(frame, enc, base_pred, qbase, model_spec, params):
    """The fit step of one quantile model: one model per quantile."""
    pdf, y, tr_m, va_m = frame
    _requires, fill, build = model_spec

    def fit_q():
        x = enc.transform(pdf, fill=fill)
        models = {tau: build(params, tau).fit(x[tr_m], y[tr_m]) for tau in QUANTILES}
        bundle = TabularBundle(enc, None, "quantile", fill, models)
        preds = bundle.predict(pdf[va_m])
        metrics = quantile_metrics(y[va_m], preds, qbase.predict(pdf[va_m]))
        metrics.update(regression_metrics(y[va_m], preds[0.5], base_pred))
        tr_s = _train_sample(tr_m)
        metrics.update(
            train_side(
                lambda: {
                    "train_pinball_q50": pinball(
                        y[tr_s], bundle.predict(pdf.iloc[tr_s])[0.5], 0.5
                    )
                }
            )
        )
        return bundle, metrics, int(va_m.sum())

    return fit_q


def run_regression(ctx, df, spec):
    """Baseline, point candidates and (spec["quantile"]) quantile candidates.

    spec: target, key_cols, models, baseline{kind,...}, optional id_features,
    extra_features, drop, fold_mode, date_col, gap_days, price, quantile,
    quantile_cols, diagnostic{name, cols, group_col}: a group-mean model recorded
    beside the baseline, with every model's skill over it and its error per group."""
    try:
        pdf, feats, fraction = _prepare(ctx, df, spec)
    except TooManyRows:
        return run_spark_tabular(ctx, df, spec, "regression")
    tr_m, va_m = _masks(pdf)
    y = pd.to_numeric(pdf[spec["target"]], errors="coerce").to_numpy(dtype="float64")
    enc = FeatureEncoder(feats).fit(pdf[tr_m])
    price = bool(spec.get("price"))
    note_target(y, tr_m, va_m, "regression")
    start_task(ctx)

    base_pred, group_extras, qbase = _regression_baselines(
        ctx, spec, pdf, y, tr_m, va_m, price, fraction
    )
    frame = (pdf, y, tr_m, va_m)
    for name in spec["models"]:
        model_spec = REGRESSORS[name]
        params = {"row_fraction": round(fraction, 4)}
        fit = _regression_point_fit(
            ctx, spec, frame, enc, price, base_pred, group_extras, model_spec, params
        )
        run_candidate(ctx, name, "tabular", fit, requires=model_spec[0], params=params)

    for name in spec.get("quantile") or []:
        model_spec = QUANTILE_MODELS[name]
        params = {"quantiles": list(QUANTILES), **GBT_GRID[0]}
        fit_q = _regression_quantile_fit(
            frame, enc, base_pred, qbase, model_spec, params
        )
        run_candidate(
            ctx, name, "tabular", fit_q, requires=model_spec[0], params=params
        )
    finish_task(ctx)


# COMMAND ----------

# DBTITLE 1,Binary classification runner


def _class_metrics(y, p):
    m = classification_metrics(y, p)
    base = m["base_rate"]
    m["pr_auc_lift"] = (
        m["pr_auc"] / base if base and np.isfinite(base) else float("nan")
    )
    return m


def run_classification(ctx, df, spec):
    """Base rate baseline and the logistic and boosted-tree candidates.

    spec: target, key_cols, models, optional id_features, drop, fold_mode."""
    try:
        pdf, feats, fraction = _prepare(ctx, df, spec)
    except TooManyRows:
        return run_spark_tabular(ctx, df, spec, "classification")
    tr_m, va_m = _masks(pdf)
    y = pd.to_numeric(pdf[spec["target"]], errors="coerce").to_numpy(dtype="int64")
    enc = FeatureEncoder(feats).fit(pdf[tr_m])
    note_target(y, tr_m, va_m, "classification")
    start_task(ctx)

    rate = float(np.mean(y[tr_m]))
    const = BaselineModel("constant", value=rate)
    run_candidate(
        ctx,
        "base_rate",
        "baseline",
        lambda: (
            const,
            _class_metrics(y[va_m], const.predict(pdf[va_m])),
            int(va_m.sum()),
        ),
        params={"row_fraction": round(fraction, 4)},
        stage="baseline",
    )
    for name in spec["models"]:
        requires, fill, grid, build = CLASSIFIERS[name]
        params = {"row_fraction": round(fraction, 4)}

        def fit(requires=requires, fill=fill, grid=grid, build=build, params=params):
            x = enc.transform(pdf, fill=fill)
            best = _tune(
                ctx,
                spec,
                pdf,
                x,
                y,
                grid,
                build,
                lambda m, xv, yv: log_loss(yv, m.predict_proba(xv)[:, 1]),
                tr_m,
            )
            params.update(best)
            model = build(best).fit(x[tr_m], y[tr_m])
            p = model.predict_proba(x[va_m])[:, 1]
            metrics = _class_metrics(y[va_m], p)
            tr_s = _train_sample(tr_m)
            metrics.update(
                train_side(
                    lambda: {
                        f"train_{k}": v
                        for k, v in classification_metrics(
                            y[tr_s], model.predict_proba(x[tr_s])[:, 1]
                        ).items()
                        if k in ("pr_auc", "log_loss")
                    }
                )
            )
            return (
                TabularBundle(enc, model, "classification", fill),
                metrics,
                int(va_m.sum()),
            )

        run_candidate(ctx, name, "tabular", fit, requires=requires, params=params)
    finish_task(ctx)


# COMMAND ----------

# DBTITLE 1,All-rows path on Spark (a task that does not fit driver memory)
# A task whose rows do not fit in the driver is trained and scored on every row on the
# cluster. The features are encoded once into a temporary table; each fit reads that
# table; each model scores each partition once. Models: Spark ML, saved in a volume.

SPARK_CANDIDATE_LIMIT_SECONDS = 7200
SPARK_MODELS = {
    "logistic": "logistic_spark",
    "ridge": "ridge_spark",
    "gbt_lightgbm": "gbt_spark",
}
SPARK_MODEL_NAMES = tuple(SPARK_MODELS.values())
SPARK_TASK_MODELS = {
    "classification": ("logistic", "gbt_lightgbm"),
    "regression": ("ridge", "gbt_lightgbm"),
}
SPARK_BASELINES = ("train_mean", "base_rate", "zero", "column")
SPARK_LEVELS = 50
SPARK_MEDIAN_ACCURACY = 10_000
SPARK_STATISTICS_COLUMNS = 50
SCORE_PREFIX = "__score__"
SPARK_FEATURE = "xf"


def spark_settings(spec_name: str) -> dict:
    """The settings of the first grid entry: the tuning rule above 500,000 train rows."""
    return {
        "logistic": LOGISTIC_GRID[0],
        "ridge": RIDGE_GRID[0],
        "gbt_lightgbm": GBT_GRID[0],
    }[spec_name]


def spark_logistic_penalty(c: float, rows: int) -> float:
    """Spark's `regParam` for the sklearn setting C: Spark minimises the mean loss plus
    regParam/2 times the squared weights; sklearn minimises C times the summed loss
    plus half the squared weights."""
    return 1.0 / (float(c) * rows)


def spark_ridge_penalty(alpha: float, rows: int) -> float:
    """Spark's `regParam` for the sklearn Ridge `alpha` (summed squared error plus alpha
    times the squared weights)."""
    return float(alpha) / rows


def spark_boosting_settings(p: dict) -> dict:
    """Spark tree settings for the LightGBM grid entry: trees as deep as `num_leaves`
    needs, 255 bins as LightGBM."""
    return {
        "maxIter": int(p["n_estimators"]),
        "stepSize": float(p["learning_rate"]),
        "maxDepth": max(1, _math.ceil(_math.log2(p["num_leaves"]))),
        "minInstancesPerNode": int(p.get("min_child_samples", 20)),
        "maxBins": 255,
        "seed": MODEL_SEED,
    }


def spark_kind(dtype) -> str:
    """How a column is encoded: num, date, datetime or text (decided later)."""
    name = dtype.simpleString()
    if name in ("boolean", "tinyint", "smallint", "int", "bigint", "float", "double"):
        return "num"
    if name.startswith("decimal"):
        return "num"
    if name == "date":
        return "date"
    if name.startswith("timestamp"):
        return "datetime"
    if name == "string":
        return "text"
    raise RuntimeError(f"a column of type {name} has no encoding on the all-rows path")


def filled_moments(rows, count, total, total_sq, median):
    """(median, mean, std) of a column after its missing values take the median. A
    column with no spread keeps the std 1, as the scaler of the pandas path."""
    med = float(median) if median is not None else 0.0
    missing = rows - int(count or 0)
    mean = (float(total or 0.0) + missing * med) / rows
    var = (float(total_sq or 0.0) + missing * med * med) / rows - mean * mean
    return med, mean, _math.sqrt(var) if var > 1e-12 else 1.0


def spark_model_pairs(ctx, spec, task: str) -> list[tuple[str, str]]:
    """(name in the task file, name on Spark) for each model of the task. A task with a
    model, a baseline or a setting that has no all-rows path stops here, before any
    data is read."""
    allowed = SPARK_TASK_MODELS[task]
    bad = [n for n in spec["models"] if n not in allowed]
    unsupported = [k for k in ("quantile", "diagnostic", "price") if spec.get(k)]
    default = "base_rate" if task == "classification" else None
    kind = (spec.get("baseline") or {}).get("kind", default)
    if bad or unsupported or kind not in SPARK_BASELINES:
        raise RuntimeError(
            f"{ctx.task_id}: no all-rows path for models {bad}, settings "
            f"{unsupported}, baseline {kind}"
        )
    return [(n, SPARK_MODELS[n]) for n in spec["models"]]


def spark_value(name: str, stats: dict):
    """The column as a double, null where it is missing. A text column is read as a
    number when most of it parses, else as the code of its most frequent levels."""
    kind, col = stats["kinds"][name], F.col(name)
    if kind == "num":
        x = col.cast("double")
    elif kind == "num_text":
        x = F.expr(f"try_cast(`{name}` as double)")
    elif kind == "date":
        x = F.datediff(col, F.lit("1970-01-01").cast("date")).cast("double")
    elif kind == "datetime":
        x = F.unix_micros(col).cast("double") / 86_400_000_000.0
    else:
        levels = stats["levels"][name]
        if not levels:
            return F.lit(None).cast("double")
        codes = F.create_map(*[F.lit(v) for pair in levels.items() for v in pair])
        x = F.try_element_at(codes, col.cast("string")).cast("double")
    return F.when(F.isnan(x), F.lit(None)).otherwise(x)


def spark_finite_of(value):
    """True where a column expression is a finite number."""
    y = value.cast("double")
    return y.isNotNull() & ~F.isnan(y) & (F.abs(y) != float("inf"))


def spark_finite(name: str):
    """True where the target is a finite number."""
    return spark_finite_of(F.col(name))


def spark_statistics(train, feats: list[str], target: str) -> dict:
    """The encoder figures of the train rows: the kind of each column, the levels of a
    text column, and the median, mean and spread of every column after the missing
    values take the median. One aggregation over all train rows for each group of
    `SPARK_STATISTICS_COLUMNS` columns, so that no statement carries thousands of
    median sketches, and one query for each text column's levels."""
    schema = {f.name: f.dataType for f in train.schema.fields}
    kinds = {c: spark_kind(schema[c]) for c in feats}
    texts = [c for c in feats if kinds[c] == "text"]
    if texts:
        shares = [
            F.avg(
                F.when(
                    F.col(c).isNotNull(),
                    F.expr(f"try_cast(`{c}` as double)").isNotNull().cast("double"),
                )
            ).alias(f"t{i}")
            for i, c in enumerate(texts)
        ]
        share = train.agg(*shares).first()
        for i, c in enumerate(texts):
            numeric = share[f"t{i}"] is None or share[f"t{i}"] >= 0.95
            kinds[c] = "num_text" if numeric else "cat"
    levels = {}
    for c in feats:
        if kinds[c] == "cat":
            top = (
                train.filter(F.col(c).isNotNull())
                .groupBy(F.col(c).cast("string").alias("level"))
                .count()
                .orderBy(F.desc("count"), "level")
                .limit(SPARK_LEVELS)
                .collect()
            )
            levels[c] = {r["level"]: i for i, r in enumerate(top)}
    draft = {"kinds": kinds, "levels": levels}
    head = train.agg(
        F.count(F.lit(1)).alias("rows"),
        F.avg(F.col(target).cast("double")).alias("label_mean"),
        F.percentile_approx(
            F.col(target).cast("double"), 0.5, SPARK_MEDIAN_ACCURACY
        ).alias("label_median"),
    ).first()
    stats = {"kinds": kinds, "levels": levels, "medians": {}, "means": {}, "stds": {}}
    stats["rows"] = int(head["rows"])
    if not stats["rows"]:
        return stats
    stats["label_mean"] = float(head["label_mean"])
    stats["label_median"] = float(head["label_median"])
    for group in batches(list(enumerate(feats)), SPARK_STATISTICS_COLUMNS):
        figures = []
        for i, c in group:
            x = spark_value(c, draft)
            figures += [
                F.percentile_approx(x, 0.5, SPARK_MEDIAN_ACCURACY).alias(f"m{i}"),
                F.count(x).alias(f"n{i}"),
                F.sum(x).alias(f"s{i}"),
                F.sum(x * x).alias(f"q{i}"),
            ]
        row = train.agg(*figures).first()
        for i, c in group:
            med, mean, std = filled_moments(
                stats["rows"], row[f"n{i}"], row[f"s{i}"], row[f"q{i}"], row[f"m{i}"]
            )
            stats["medians"][c], stats["means"][c], stats["stds"][c] = med, mean, std
    return stats


def spark_baseline(spec, stats: dict, columns) -> tuple:
    """(prediction column, fitted baseline) of a task: the train mean, zero, or the
    value of a column with the train median where the column has no value."""
    base = spec.get("baseline") or {}
    kind = base.get("kind", "base_rate")
    if kind == "column":
        name, fallback = base["column"], stats["label_median"]
        source = name if name in columns else f"{name}_imputed"
        value = F.when(spark_finite(source), F.col(source).cast("double"))
        model = BaselineModel("column", column=name, fallback=fallback)
        return value.otherwise(F.lit(fallback)), model
    constant = 0.0 if kind == "zero" else stats["label_mean"]
    return F.lit(constant), BaselineModel("constant", value=constant)


def spark_encoded_columns(feats: list[str], stats: dict) -> list:
    """The features as scaled float columns xf0, xf1, ...: missing values take the
    train median, then the train mean and spread."""
    return [
        (
            (
                F.coalesce(spark_value(c, stats), F.lit(stats["medians"][c]))
                - F.lit(stats["means"][c])
            )
            / F.lit(stats["stds"][c])
        )
        .cast("float")
        .alias(f"{SPARK_FEATURE}{i}")
        for i, c in enumerate(feats)
    ]


def spark_assemble(sdf: DataFrame, n_features: int) -> DataFrame:
    """The encoded columns as one `features` vector."""
    from pyspark.ml.feature import VectorAssembler

    names = [f"{SPARK_FEATURE}{i}" for i in range(n_features)]
    return VectorAssembler(
        inputCols=names, outputCol="features", handleInvalid="keep"
    ).transform(sdf)


def spark_estimator(name: str, task: str, settings: dict, rows: int):
    """The Spark ML estimator of a model on the features vector and the label."""
    from pyspark.ml.classification import GBTClassifier, LogisticRegression
    from pyspark.ml.regression import GBTRegressor, LinearRegression

    cols = {"featuresCol": "features", "labelCol": "label"}
    if name == "logistic_spark":
        penalty = spark_logistic_penalty(settings["C"], rows)
        return LogisticRegression(
            **cols,
            regParam=penalty,
            elasticNetParam=0.0,
            maxIter=100,
            standardization=False,
        )
    if name == "ridge_spark":
        penalty = spark_ridge_penalty(settings["alpha"], rows)
        return LinearRegression(
            **cols, regParam=penalty, elasticNetParam=0.0, standardization=False
        )
    trees = GBTClassifier if task == "classification" else GBTRegressor
    return trees(**cols, **spark_boosting_settings(settings))


def load_spark_model(name: str, task: str, path: str):
    """A fitted Spark model from its folder."""
    from pyspark.ml.classification import (
        GBTClassificationModel,
        LogisticRegressionModel,
    )
    from pyspark.ml.regression import GBTRegressionModel, LinearRegressionModel

    classes = {
        ("logistic_spark", "classification"): LogisticRegressionModel,
        ("ridge_spark", "regression"): LinearRegressionModel,
        ("gbt_spark", "classification"): GBTClassificationModel,
        ("gbt_spark", "regression"): GBTRegressionModel,
    }
    return classes[(name, task)].load(path)


def spark_apply(model, sdf: DataFrame, task: str, out: str) -> DataFrame:
    """The frame with the score of the model in column `out`: the probability of the
    positive class, or the estimate."""
    scored = model.transform(sdf)
    if task == "classification":
        from pyspark.ml.functions import vector_to_array

        return scored.withColumn(out, vector_to_array(F.col("probability"))[1])
    return scored.withColumn(out, F.col("prediction"))


def spark_model_path(ctx, name: str) -> str:
    """The volume folder of one fitted model; the run id keeps earlier runs apart."""
    task = _re.sub(r"[^a-z0-9]+", "_", ctx.task_id.lower())
    root = f"/Volumes/{CATALOG}/{VOLUME_SCHEMA}/{LIBRARY_VOLUME}/spark_models"
    return f"{root}/{ctx.ecosystem}/{task}/{ctx.rid}/{name}"


SPARK_BUNDLE_MARK = "spark_tabular_bundle"


class SparkTabularBundle:
    """A model fitted on Spark: the statistics of its encoder and the folder of the
    saved model. Picklable. predict() takes a pandas frame: a frame that the evaluator
    built already holds the score of this bundle, any other frame is scored on Spark."""

    def __init__(self, name, task, features, stats, model_path):
        self.name = name
        self.task = task
        self.features = list(features)
        self.stats = stats
        self.model_path = model_path

    def __getstate__(self):
        state = dict(self.__dict__)
        state.pop("_loaded", None)
        return state

    def __reduce__(self):
        # plain data only: a pickle of the class would carry the notebook's session
        return dict, ({**self.__getstate__(), SPARK_BUNDLE_MARK: True},)

    def score_column(self) -> str:
        return SCORE_PREFIX + self.name

    def _model(self):
        if getattr(self, "_loaded", None) is None:
            self._loaded = load_spark_model(self.name, self.task, self.model_path)
        return self._loaded

    def scored(self, sdf: DataFrame) -> DataFrame:
        """The Spark frame of raw rows with this model's score column added."""
        encoded = sdf.select("*", *spark_encoded_columns(self.features, self.stats))
        assembled = spark_assemble(encoded, len(self.features))
        out = spark_apply(self._model(), assembled, self.task, self.score_column())
        drop = ["features", "rawPrediction", "probability", "prediction"]
        drop += [f"{SPARK_FEATURE}{i}" for i in range(len(self.features))]
        return out.drop(*drop)

    def predict(self, pdf):
        column = self.score_column()
        if column in pdf.columns:
            return pdf[column].to_numpy(dtype="float64")
        position = "__row"
        frame = spark.createDataFrame(pdf.assign(**{position: np.arange(len(pdf))}))
        out = self.scored(frame).select(position, column).toPandas()
        return out.sort_values(position)[column].to_numpy(dtype="float64")


def _spark_train_metrics(model, train: DataFrame, task: str) -> dict:
    """The train-side figures over every train row, as Spark aggregations."""
    scored = spark_apply(model, train, task, "score")
    label, score = F.col("label"), F.col("score")
    if task == "classification":
        p = F.least(F.greatest(score, F.lit(1e-15)), F.lit(1 - 1e-15))
        loss = -(label * F.log(p) + (F.lit(1.0) - label) * F.log(F.lit(1.0) - p))
        row = scored.agg(F.avg(loss).alias("log_loss")).first()
        from pyspark.ml.evaluation import BinaryClassificationEvaluator

        area = BinaryClassificationEvaluator(
            rawPredictionCol="score", labelCol="label", metricName="areaUnderPR"
        ).evaluate(scored)
        return {"train_log_loss": float(row["log_loss"]), "train_pr_auc": float(area)}
    err = score - label
    row = scored.agg(
        F.avg(F.abs(err)).alias("mae"), F.sqrt(F.avg(err * err)).alias("rmse")
    ).first()
    return {"train_mae": float(row["mae"]), "train_rmse": float(row["rmse"])}


def _note_spark_frame(stats: dict, y_valid, n_columns: int, task: str) -> None:
    """What the task's data looks like, for the data notes of the run."""
    _FRAME_NOTES.append(
        {
            "rows": int(stats["rows"] + len(y_valid)),
            "columns": int(n_columns),
            "sample_fraction": 1.0,
            "rows_by_partition": {
                "train": int(stats["rows"]),
                "validation": len(y_valid),
            },
            "all_rows_on_spark": True,
        }
    )
    valid = {"rows": len(y_valid)}
    train = {"rows": int(stats["rows"])}
    if task == "classification":
        valid["positive_rate"] = round(float(np.mean(y_valid)), 4)
        train["positive_rate"] = round(stats["label_mean"], 4)
    else:
        valid["mean"], valid["std"] = float(np.mean(y_valid)), float(np.std(y_valid))
        valid["min"], valid["max"] = float(np.min(y_valid)), float(np.max(y_valid))
        train["mean"] = stats["label_mean"]
    _FRAME_NOTES.append({"target": {"train": train, "validation": valid}})


def _spark_fit(ctx, task, name, settings, data):
    """The fit step of one model on Spark: fit on every train row, save the model,
    score the validation rows once and the train rows once."""
    train, valid, feats, stats = data
    model = spark_estimator(name, task, settings, stats["rows"]).fit(train)
    path = spark_model_path(ctx, name)
    model.write().overwrite().save(path)
    scored = spark_apply(model, valid, task, "score").select("label", "score", "base")
    got = scored.toPandas()
    y = got["label"].to_numpy(dtype="float64")
    p = got["score"].to_numpy(dtype="float64")
    if task == "classification":
        metrics = _class_metrics(y, p)
    else:
        base = got["base"].to_numpy(dtype="float64")
        metrics = _point_metrics(y, p, base, False)
    metrics.update(train_side(lambda: _spark_train_metrics(model, train, task)))
    bundle = SparkTabularBundle(name, task, feats, stats, path)
    return bundle, metrics, len(y)


def run_spark_tabular(ctx, df, spec, task: str) -> None:
    """The baseline and the candidates of a classification or regression task whose
    rows do not fit in the driver, on every row.

    The encoder figures come from one aggregation over the train rows; the encoded
    train and validation rows are written once to a temporary table that every fit
    reads; the validation rows are scored once for each model."""
    pairs = spark_model_pairs(ctx, spec, task)
    feats, cols = _prepare_columns(ctx, df, spec)
    target = spec["target"]
    parts = F.col("partition").isin(*ALLOWED_PARTITIONS)
    rows = df.select(*cols).filter(spark_finite(target) & parts)
    stats = spark_statistics(rows.filter(F.col("partition") == "train"), feats, target)
    if not stats["rows"]:
        raise RuntimeError(f"{ctx.task_id}: no train rows")
    base, base_model = spark_baseline(spec, stats, cols)
    name = f"model_{_re.sub(r'[^a-z0-9]+', '_', ctx.task_id.lower())}"
    encoded = spark_encoded_columns(feats, stats)
    label = F.col(target).cast("double").alias("label")
    try:
        prepared = store_temporary(
            rows.select(*encoded, label, base.alias("base"), "partition"), name
        )
        train = spark_assemble(
            prepared.filter(F.col("partition") == "train"), len(feats)
        )
        valid = spark_assemble(
            prepared.filter(F.col("partition") == "validation"), len(feats)
        )
        known = valid.select("label", "base").toPandas()
        y_valid = known["label"].to_numpy(dtype="float64")
        if not len(y_valid):
            raise RuntimeError(f"{ctx.task_id}: no validation rows")
        _note_spark_frame(stats, y_valid, len(feats), task)
        start_task(ctx)
        base_pred = known["base"].to_numpy(dtype="float64")
        if task == "classification":
            base_metrics = _class_metrics(y_valid, base_pred)
            base_name = "base_rate"
        else:
            base_metrics = _point_metrics(y_valid, base_pred, None, False)
            base_name = spec["baseline"].get("name", spec["baseline"]["kind"])
        info = {"row_fraction": 1.0, "path": "spark_all_rows"}
        run_candidate(
            ctx,
            base_name,
            "baseline",
            lambda: (base_model, base_metrics, len(y_valid)),
            params=dict(info),
            stage="baseline",
        )
        data = (train, valid, feats, stats)
        for spec_name, model_name in pairs:
            settings = spark_settings(spec_name)
            params = {**info, "spec_model": spec_name, **settings}

            def fit(model_name=model_name, settings=settings):
                return _spark_fit(ctx, task, model_name, settings, data)

            run_candidate(
                ctx,
                model_name,
                "tabular",
                fit,
                params=params,
                limit_seconds=SPARK_CANDIDATE_LIMIT_SECONDS,
            )
        finish_task(ctx)
    finally:
        drop_temporary_tables()


# COMMAND ----------

# DBTITLE 1,Survival curves from risk scores


def breslow_baseline(duration, event, risk):
    """(event times, cumulative baseline hazard) from risk scores, Breslow form."""
    d = np.asarray(duration, dtype="float64")
    e = np.asarray(event) > 0
    r = np.asarray(risk, dtype="float64")
    times = np.unique(d[e])
    cum = np.zeros(len(times))
    total = 0.0
    for k, t in enumerate(times):
        at_risk = float(np.sum(r[d >= t]))
        deaths = float(np.sum((d == t) & e))
        if at_risk > 0:
            total += deaths / at_risk
        cum[k] = total
    return times, cum


def survival_at(times, cum_hazard, risk, horizons):
    """exp(-H0(h) * risk) for each row and horizon."""
    idx = (
        np.searchsorted(times, np.asarray(horizons, dtype="float64"), side="right") - 1
    )
    h0 = np.where(idx >= 0, np.asarray(cum_hazard)[np.maximum(idx, 0)], 0.0)
    r = np.asarray(risk, dtype="float64")[:, None]
    return np.exp(-h0[None, :] * r)


def _score(duration, event, risk, surv):
    out = {"concordance": concordance_index(duration, event, risk)}
    for j, h in enumerate(SURVIVAL_HORIZONS_YEARS):
        out[f"brier_{h}y"] = brier_at(duration, event, surv[:, j], h)
        out[f"calibration_gap_{h}y"] = survival_calibration_gap(
            duration, event, surv[:, j], h
        )
    return out


# COMMAND ----------

# DBTITLE 1,Baseline and fitted bundles


class KaplanMeierBaseline:
    """One Kaplan-Meier curve per group (for example onshore and offshore)."""

    def __init__(self, group_col):
        self.group_col = group_col
        self.curves: dict = {}
        self.overall = None

    def fit(self, train, duration_col, event_col):
        self.overall = kaplan_meier(train[duration_col], train[event_col])
        for g, part in train.groupby(self.group_col):
            self.curves[g] = kaplan_meier(part[duration_col], part[event_col])
        return self

    def survival(self, pdf):
        out = np.ones((len(pdf), len(SURVIVAL_HORIZONS_YEARS)))
        groups = pdf[self.group_col].to_numpy()
        for g in np.unique(groups):
            times, surv = self.curves.get(g, self.overall)
            out[groups == g] = km_at(times, surv, SURVIVAL_HORIZONS_YEARS)
        return out

    def risk(self, pdf):
        return 1.0 - self.survival(pdf)[:, len(SURVIVAL_HORIZONS_YEARS) // 2]


class SurvivalBundle:
    """A fitted survival candidate; risk() is higher for earlier failure."""

    def __init__(self, kind, encoder, model, baseline=None):
        self.kind = kind
        self.encoder = encoder
        self.model = model
        self.baseline = baseline  # (times, cumulative hazard) for hazard-ratio models

    def _x(self, pdf):
        return self.encoder.transform(pdf, fill=True)

    def risk(self, pdf):
        x = self._x(pdf)
        if self.kind == "cox":
            return np.asarray(self.model.predict_partial_hazard(self._frame(x)))
        return np.asarray(self.model.predict(x), dtype="float64")

    def _frame(self, x):
        return pd.DataFrame(x, columns=[f"x{i}" for i in range(x.shape[1])])

    def survival(self, pdf):
        x = self._x(pdf)
        if self.kind == "cox":
            s = self.model.predict_survival_function(
                self._frame(x), times=list(SURVIVAL_HORIZONS_YEARS)
            )
            return s.to_numpy().T
        if self.kind == "forest":
            curves = self.model.predict_survival_function(x, return_array=True)
            idx = np.searchsorted(
                self.model.unique_times_, SURVIVAL_HORIZONS_YEARS, side="right"
            )
            idx = np.clip(idx - 1, 0, curves.shape[1] - 1)
            return curves[:, idx]
        times, cum = self.baseline
        return survival_at(times, cum, self.risk(pdf), SURVIVAL_HORIZONS_YEARS)


# COMMAND ----------

# DBTITLE 1,Survival runner


SURVIVAL_TRAIN_CONCORDANCE_ROWS = 20000


def _train_concordance(bundle, train, dur_tr, ev_tr):
    idx = np.arange(len(train))
    if len(idx) > SURVIVAL_TRAIN_CONCORDANCE_ROWS:
        idx = idx[:: len(idx) // SURVIVAL_TRAIN_CONCORDANCE_ROWS + 1]
    return {
        "train_concordance": concordance_index(
            dur_tr[idx], ev_tr[idx], bundle.risk(train.iloc[idx])
        )
    }


def _make_cox(penalizer=0.1):
    from lifelines import CoxPHFitter

    return CoxPHFitter(penalizer=penalizer)


def _make_forest():
    from sksurv.ensemble import RandomSurvivalForest

    return RandomSurvivalForest(
        n_estimators=200, min_samples_leaf=15, n_jobs=-1, random_state=MODEL_SEED
    )


def _make_boosted_cox():
    import xgboost as xgb

    return xgb.XGBRegressor(
        objective="survival:cox",
        n_estimators=300,
        learning_rate=0.05,
        max_depth=3,
        random_state=MODEL_SEED,
    )


def _survival_inputs(ctx, df, spec):
    """The feature names, the diagnostic feature, the row fraction and the arrays of a
    survival task: (train rows, validation rows, duration, event, entry time, train
    mask, validation mask)."""
    dcol, ecol, ncol = spec["duration_col"], spec["event_col"], spec["entry_col"]
    feats = resolve_features(ctx, df.columns, drop=spec.get("drop", ()))
    diag = spec.get("diagnostic_feature")
    diag = diag if diag in df.columns else None
    cols = list(
        dict.fromkeys(
            [
                *feats,
                *([diag] if diag else []),
                dcol,
                ecol,
                ncol,
                spec["group_col"],
                "partition",
                *spec["key_cols"],
            ]
        )
    )
    pdf, fraction = to_training_frame(df, key_cols=spec["key_cols"], columns=cols)
    pdf = pdf[pd.to_numeric(pdf[dcol], errors="coerce") > 0].reset_index(drop=True)
    tr_m, va_m = _required_masks(pdf)
    train, valid = pdf[tr_m], pdf[va_m]
    dur = pd.to_numeric(pdf[dcol]).to_numpy(dtype="float64")
    ev = pd.to_numeric(pdf[ecol]).to_numpy(dtype="float64")
    entry = np.minimum(
        pd.to_numeric(pdf[ncol], errors="coerce").fillna(0.0).to_numpy(dtype="float64"),
        dur * 0.999,
    )
    return feats, diag, fraction, (train, valid, dur, ev, entry, tr_m, va_m)


def _survival_scored(bundle, sv):
    """The validation metrics of a fitted survival bundle, with the training-side
    concordance."""
    train, valid, dur, ev, _entry, tr_m, va_m = sv
    metrics = _score(dur[va_m], ev[va_m], bundle.risk(valid), bundle.survival(valid))
    metrics.update(
        train_side(lambda: _train_concordance(bundle, train, dur[tr_m], ev[tr_m]))
    )
    return bundle, metrics, int(va_m.sum())


def _survival_cox(sv, enc, n_features):
    """Fit a Cox model with delayed entry on the encoded features."""
    train, _valid, dur, ev, entry, tr_m, _va_m = sv
    model = _make_cox()
    frame = pd.DataFrame(
        enc.transform(train, fill=True),
        columns=[f"x{i}" for i in range(n_features)],
    )
    frame["duration"], frame["event"], frame["entry"] = (
        dur[tr_m],
        ev[tr_m],
        entry[tr_m],
    )
    model.fit(frame, duration_col="duration", event_col="event", entry_col="entry")
    return _survival_scored(SurvivalBundle("cox", enc, model), sv)


def _survival_forest(sv, enc):
    train, _valid, dur, ev, _entry, tr_m, _va_m = sv
    model = _make_forest()
    y = np.array(
        list(zip(ev[tr_m] > 0, dur[tr_m], strict=True)),
        dtype=[("event", "?"), ("time", "<f8")],
    )
    model.fit(enc.transform(train, fill=True), y)
    return _survival_scored(SurvivalBundle("forest", enc, model), sv)


def _survival_boosted(sv, enc):
    train, _valid, dur, ev, _entry, tr_m, _va_m = sv
    model = _make_boosted_cox()
    label = np.where(ev[tr_m] > 0, dur[tr_m], -dur[tr_m])
    model.fit(enc.transform(train, fill=True), label)
    risk_tr = np.asarray(
        model.predict(enc.transform(train, fill=True)), dtype="float64"
    )
    baseline = breslow_baseline(dur[tr_m], ev[tr_m], risk_tr)
    return _survival_scored(SurvivalBundle("boosted_cox", enc, model, baseline), sv)


def run_survival(ctx, df, spec):
    """Kaplan-Meier baseline plus Cox, survival forest and boosted Cox.

    spec: duration_col, event_col, entry_col, key_cols, group_col, drop, models,
    optional diagnostic_feature: a Cox model on that one column, recorded beside the
    baseline, because with one calendar censor date the duration of a censored unit
    follows from its start year."""
    dcol, ecol = spec["duration_col"], spec["event_col"]
    feats, diag, fraction, sv = _survival_inputs(ctx, df, spec)
    train, valid, dur, ev, _entry, _tr_m, va_m = sv
    enc = FeatureEncoder(feats).fit(train)
    start_task(ctx)

    km = KaplanMeierBaseline(spec["group_col"]).fit(train, dcol, ecol)
    run_candidate(
        ctx,
        "kaplan_meier",
        "baseline",
        lambda: (
            km,
            _score(dur[va_m], ev[va_m], km.risk(valid), km.survival(valid)),
            int(va_m.sum()),
        ),
        params={"group": spec["group_col"]},
        stage="baseline",
    )

    keep = np.nanstd(enc.transform(train, fill=True), axis=0) > 0
    enc_keep = [f for f, k in zip(feats, keep, strict=True) if k]
    enc_k = FeatureEncoder(enc_keep).fit(train)

    table = {
        "cox_lifelines": (
            lambda: _survival_cox(sv, enc_k, len(enc_keep)),
            ("lifelines",),
            {"entry": "delayed entry used"},
        ),
        "survival_forest": (
            lambda: _survival_forest(sv, enc_k),
            ("sksurv",),
            {"entry": "ignored"},
        ),
        "boosted_cox_xgboost": (
            lambda: _survival_boosted(sv, enc_k),
            ("xgboost",),
            {"entry": "ignored"},
        ),
    }
    for name in spec["models"]:
        fn, requires, params = table[name]
        run_candidate(
            ctx,
            name,
            "survival",
            fn,
            requires=requires,
            params={**params, "row_fraction": round(fraction, 4)},
        )
    if diag:
        run_candidate(
            ctx,
            f"{diag}_cox",
            "survival",
            lambda: _survival_cox(sv, FeatureEncoder([diag]).fit(train), 1),
            requires=("lifelines",),
            params={"feature": diag, "entry": "delayed entry used"},
            stage="diagnostic",
        )
    finish_task(ctx)


# COMMAND ----------

# DBTITLE 1,Configuration
INJECT_RATE = 0.02
FLAG_QUANTILE = 0.99
AUTOENCODER_EPOCHS = 5
AUTOENCODER_BATCH = 512

# COMMAND ----------

# DBTITLE 1,Injection


def inject_anomalies(
    values, groups, sd, lengths, weights, kinds, magnitudes, rate, seed
):
    """(modified values, injected mask). Rows must be sorted by group then time.

    Windows of the given lengths are placed at random inside each group, never
    overlapping, as a spike (+m sd), a drop (-m sd) or a flat line at the value
    where the window starts; m is drawn from the magnitude range."""
    rng = np.random.default_rng(seed)
    vals = np.asarray(values, dtype="float64").copy()
    injected = np.zeros(len(vals), dtype=bool)
    lengths = np.asarray(lengths, dtype="int64")
    w = np.asarray(weights, dtype="float64")
    w = w / w.sum()
    mean_len = float(np.sum(lengths * w))
    for g in np.unique(groups):
        idx = np.flatnonzero(groups == g)
        n = len(idx)
        for _ in range(round(rate * n / mean_len)):
            length = int(rng.choice(lengths, p=w))
            if n <= length:
                continue
            start = int(rng.integers(0, n - length))
            span = idx[start : start + length]
            if injected[span].any():
                continue
            kind = kinds[int(rng.integers(len(kinds)))]
            m = float(rng.uniform(magnitudes[0], magnitudes[1]))
            if kind == "spike":
                vals[span] += m * sd[g]
            elif kind == "drop":
                vals[span] -= m * sd[g]
            else:
                vals[span] = vals[span[0]]
            injected[span] = True
    return vals, injected


def _mask_rows(ecosystem, dataset_id):
    """The stored mask specification rows of a dataset at the current split version."""
    rows = (
        read_ml("mask_specification", ecosystem=ecosystem)
        .filter(
            (F.col("dataset_id") == dataset_id)
            & (F.col("split_version") == SPLIT_VERSION)
        )
        .collect()
    )
    if not rows:
        raise RuntimeError(f"no mask specification for {dataset_id}")
    return rows


def read_injection_spec(ecosystem, dataset_id):
    """(lengths, weights, kinds, magnitude range) from the stored specification."""
    rows = _mask_rows(ecosystem, dataset_id)
    cfg = _json.loads(rows[0]["held_out_units"])
    return (
        [int(r["mask_length_hours"]) for r in rows],
        [float(r["weight"]) for r in rows],
        list(cfg["kinds"]),
        list(cfg["magnitude_sd"]),
    )


# COMMAND ----------

# DBTITLE 1,Scoring models


class ZScoreModel:
    """Distance from the train mean of the same series, hour and weekday."""

    def __init__(self, cols, table, fallback_mean, fallback_sd, target):
        self.cols, self.table, self.target = cols, table, target
        self.fallback_mean, self.fallback_sd = fallback_mean, fallback_sd

    def score(self, pdf):
        merged = pdf[self.cols].merge(self.table, on=self.cols, how="left")
        mean = merged["mean"].fillna(self.fallback_mean).to_numpy(dtype="float64")
        sd = merged["sd"].fillna(self.fallback_sd).to_numpy(dtype="float64")
        y = pd.to_numeric(pdf[self.target], errors="coerce").to_numpy(dtype="float64")
        return np.abs(y - mean) / np.maximum(sd, 1e-9)


class ResidualModel:
    """Absolute forecast error in units of the train residual spread per series."""

    def __init__(self, encoder, model, series_cols, sd_table, fallback_sd, target):
        self.encoder, self.model, self.series_cols = encoder, model, series_cols
        self.sd_table, self.fallback_sd, self.target = sd_table, fallback_sd, target

    def score(self, pdf):
        pred = self.model.predict(self.encoder.transform(pdf))
        y = pd.to_numeric(pdf[self.target], errors="coerce").to_numpy(dtype="float64")
        merged = pdf[self.series_cols].merge(
            self.sd_table, on=self.series_cols, how="left"
        )
        sd = merged["sd"].fillna(self.fallback_sd).to_numpy(dtype="float64")
        return np.abs(y - pred) / np.maximum(sd, 1e-9)


class IsolationModel:
    def __init__(self, encoder, model):
        self.encoder, self.model = encoder, model

    def score(self, pdf):
        return -self.model.score_samples(self.encoder.transform(pdf, fill=True))


class AutoencoderModel:
    def __init__(self, encoder, mean, std, net):
        self.encoder, self.mean, self.std, self.net = encoder, mean, std, net

    def score(self, pdf):
        import torch

        z = (self.encoder.transform(pdf, fill=True) - self.mean) / self.std
        self.net.eval()
        out = []
        with torch.no_grad():
            for i in range(0, len(z), 4096):
                xb = torch.as_tensor(z[i : i + 4096], dtype=torch.float32)
                out.append(((self.net(xb) - xb) ** 2).mean(dim=1).numpy())
        return np.concatenate(out) if out else np.zeros(0)


def _make_autoencoder(width):
    from torch import nn

    return nn.Sequential(
        nn.Linear(width, 32),
        nn.ReLU(),
        nn.Linear(32, 8),
        nn.ReLU(),
        nn.Linear(8, 32),
        nn.ReLU(),
        nn.Linear(32, width),
    )


def _train_autoencoder(z):
    import torch

    torch.manual_seed(MODEL_SEED)
    net = _make_autoencoder(z.shape[1])
    opt = torch.optim.Adam(net.parameters(), lr=1e-3)
    x = torch.as_tensor(z, dtype=torch.float32)
    net.train()
    for _ in range(AUTOENCODER_EPOCHS):
        order = torch.randperm(len(x))
        for i in range(0, len(x), AUTOENCODER_BATCH):
            xb = x[order[i : i + AUTOENCODER_BATCH]]
            opt.zero_grad()
            ((net(xb) - xb) ** 2).mean().backward()
            opt.step()
    return net


# COMMAND ----------

# DBTITLE 1,Anomaly runner


def _evaluate(
    ctx, name, family, make_scorer, data, params, requires=(), stage="candidate"
):
    """Build the scorer inside the isolated candidate, threshold at a train score
    quantile, then report precision, recall and flag rate on the injected series."""
    train, valid, valid_injected, injected = data

    def fit():
        scorer = make_scorer()
        s_train = scorer.score(train)
        thr = float(np.nanquantile(s_train, FLAG_QUANTILE))
        s_inj = scorer.score(valid_injected)
        s_orig = scorer.score(valid)
        metrics = detection_metrics(injected, s_inj > thr, float(np.mean(s_orig > thr)))
        metrics["pr_auc"] = average_precision(injected, s_inj)
        metrics["threshold"] = thr
        metrics["train_flag_rate"] = float(np.mean(s_train > thr))
        return scorer, metrics, len(valid)

    return run_candidate(
        ctx, name, family, fit, requires=requires, params=dict(params), stage=stage
    )


def _anomaly_frames(ctx, df, spec):
    """The feature names, the seasonal columns, the row fraction and the train and
    validation rows of an anomaly task."""
    sc, tc, yc = spec["series_cols"], spec["time_col"], spec["target"]
    feats = resolve_features(ctx, df.columns, drop=spec.get("drop", ()))
    seasonal = [*sc, "hour_of_day", "day_of_week"]
    cols = list(
        dict.fromkeys([*feats, *seasonal, tc, yc, "partition", *spec["key_cols"]])
    )
    pdf, fraction = to_training_frame(df, key_cols=spec["key_cols"], columns=cols)
    pdf = pdf.dropna(subset=[yc]).sort_values([*sc, tc]).reset_index(drop=True)
    train, valid = _train_valid_rows(pdf)
    return feats, seasonal, fraction, train, valid


def _anomaly_injected(ctx, spec, fraction, train, valid):
    """The validation rows with injected anomalies: ((train, valid, valid with the
    injection, injected flags), the run parameters)."""
    sc, yc = spec["series_cols"], spec["target"]
    lengths, weights, kinds, magnitudes = read_injection_spec(
        ctx.ecosystem, ctx.dataset_id
    )
    group_index = valid.groupby(sc).ngroup().to_numpy()
    keys = valid.assign(_g=group_index).drop_duplicates("_g").sort_values("_g")[sc]
    sd_train = train.groupby(sc)[yc].std().rename("sd").reset_index()
    sd_by_group = (
        keys.merge(sd_train, on=sc, how="left")["sd"]
        .fillna(float(train[yc].std()))
        .to_numpy(dtype="float64")
    )
    vals, injected = inject_anomalies(
        valid[yc].to_numpy(dtype="float64"),
        group_index,
        sd_by_group,
        lengths,
        weights,
        kinds,
        magnitudes,
        INJECT_RATE,
        MODEL_SEED,
    )
    valid_injected = valid.copy()
    valid_injected[yc] = vals
    params = {
        "inject_rate": INJECT_RATE,
        "flag_quantile": FLAG_QUANTILE,
        "injected_rows": int(injected.sum()),
        "row_fraction": round(fraction, 4),
    }
    return (train, valid, valid_injected, injected), params


def _anomaly_residual(builder, enc, train, y_tr, sc, yc):
    """A forecast model on the training rows and the spread of its error by series."""
    model = builder(GBT_GRID[0]).fit(enc.transform(train), y_tr)
    err = np.abs(y_tr - model.predict(enc.transform(train)))
    sd = train[sc].assign(_r=err).groupby(sc)["_r"].std().rename("sd").reset_index()
    return ResidualModel(enc, model, sc, sd, float(np.std(err)), yc)


def _anomaly_isolation(enc_y, train):
    from sklearn.ensemble import IsolationForest

    model = IsolationForest(n_estimators=200, random_state=MODEL_SEED, n_jobs=-1)
    model.fit(enc_y.transform(train, fill=True))
    return IsolationModel(enc_y, model)


def _anomaly_autoencoder(enc_y, train):
    x = enc_y.transform(train, fill=True)
    mean = x.mean(axis=0)
    std = np.where(x.std(axis=0) > 0, x.std(axis=0), 1.0)
    return AutoencoderModel(enc_y, mean, std, _train_autoencoder((x - mean) / std))


def run_anomaly(ctx, df, spec):
    """Seasonal z-score baseline, forecast-residual, isolation forest, autoencoder.

    spec: series_cols, time_col, target, key_cols, models, drop."""
    sc, yc = spec["series_cols"], spec["target"]
    feats, seasonal, fraction, train, valid = _anomaly_frames(ctx, df, spec)
    data, params = _anomaly_injected(ctx, spec, fraction, train, valid)
    start_task(ctx)

    table = (
        train.groupby(seasonal)[yc]
        .agg(["mean", "std"])
        .rename(columns={"std": "sd"})
        .reset_index()
    )
    base = ZScoreModel(
        seasonal, table, float(train[yc].mean()), float(train[yc].std()), yc
    )
    _evaluate(
        ctx, "seasonal_zscore", "baseline", lambda: base, data, params, stage="baseline"
    )

    features = [f for f in feats if f != yc]
    enc = FeatureEncoder(features).fit(train)
    y_tr = train[yc].to_numpy(dtype="float64")
    for name, lib, builder in (
        ("forecast_residual_lightgbm", "lightgbm", _make_lgbm_regressor),
        ("forecast_residual_sklearn", "sklearn", _make_hgb_regressor),
    ):
        if name in spec["models"]:
            _evaluate(
                ctx,
                name,
                "anomaly",
                lambda b=builder: _anomaly_residual(b, enc, train, y_tr, sc, yc),
                data,
                params,
                requires=(lib,),
            )

    enc_y = FeatureEncoder([*features, yc]).fit(train)
    if "isolation_forest" in spec["models"]:
        _evaluate(
            ctx,
            "isolation_forest",
            "anomaly",
            lambda: _anomaly_isolation(enc_y, train),
            data,
            params,
            requires=("sklearn",),
        )
    if "autoencoder" in spec["models"]:
        _evaluate(
            ctx,
            "autoencoder",
            "anomaly",
            lambda: _anomaly_autoencoder(enc_y, train),
            data,
            params,
            requires=("torch",),
        )
    finish_task(ctx)


# COMMAND ----------

# DBTITLE 1,Configuration
TRAIN_EVENTS_PER_VARIABLE = 3000
EVAL_EVENTS_PER_VARIABLE = 1500
SEQUENCE_TRAIN_EVENTS = 15000
SEQUENCE_EPOCHS = 3
SEQUENCE_BATCH = 256
SEQUENCE_HIDDEN = 64
SMOKE_DIVISOR = 20
SMOKE_SERIES = 4
MIN_SERIES_STEPS = 200
CIRCULAR_DEGREES = 360.0

# COMMAND ----------

# DBTITLE 1,Series sets on a regular grid


class SeriesSet:
    """Regular-grid series of one family: values (T, V) per series, a forward
    filled copy (for the last observation before a block) and calendar arrays."""

    def __init__(self, name, ids, arrays, calendars, variables, period, circular=()):
        self.name, self.ids, self.arrays = name, ids, arrays
        self.calendars, self.variables = calendars, list(variables)
        self.period, self.circular = period, set(circular)
        self.filled = [
            pd.DataFrame(a).ffill().to_numpy(dtype="float64") for a in arrays
        ]


def build_series_set(name, pdf, id_col, ts_col, variables, freq, period, circular=()):
    ids, arrays, cals = [], [], []
    for sid, part in pdf.groupby(id_col):
        t = pd.to_datetime(part[ts_col]).dt.floor(freq)
        part = part.assign(_t=t).drop_duplicates("_t").sort_values("_t")
        if len(part) < MIN_SERIES_STEPS:
            continue
        idx = pd.date_range(part["_t"].iloc[0], part["_t"].iloc[-1], freq=freq)
        values = (
            part.set_index("_t")[list(variables)]
            .apply(pd.to_numeric, errors="coerce")
            .reindex(idx)
            .to_numpy(dtype="float64")
        )
        ids.append(sid)
        arrays.append(values)
        cals.append(
            (
                idx.hour.to_numpy(),
                idx.dayofweek.to_numpy(),
                idx.month.to_numpy(),
            )
        )
    if not arrays:
        raise RuntimeError(f"no series with {MIN_SERIES_STEPS} steps for {name}")
    return SeriesSet(name, ids, arrays, cals, variables, period, circular)


def read_mask_spec(ecosystem, dataset_id):
    """(block lengths in hours, weights, held-out series ids) from the stored spec."""
    rows = _mask_rows(ecosystem, dataset_id)
    held = rows[0]["held_out_units"]
    return (
        [int(r["mask_length_hours"]) for r in rows],
        [float(r["weight"]) for r in rows],
        set(_json.loads(held)) if held else set(),
    )


# COMMAND ----------

# DBTITLE 1,Mask events and their features


def sample_events(rng, lengths_steps, weights, series_len, eligible, n):
    """[(series index, block start, block length)] placed inside eligible series,
    starting at step 1 or later so a last observation can exist before the block."""
    w = np.asarray(weights, dtype="float64")
    w = w / w.sum()
    out = []
    attempts = 0
    while len(out) < n and attempts < n * 20:
        attempts += 1
        i = int(rng.choice(eligible))
        length = int(rng.choice(lengths_steps, p=w))
        t = series_len[i]
        if t < length + 2:
            continue
        out.append((i, int(rng.integers(1, t - length + 1)), length))
    return out


def event_features(sset, series_i, var_j, start, length):
    """(features, truth) for each masked step; only data before `start` is used
    for the anchor and the seasonal carry."""
    arr, filled = sset.arrays[series_i], sset.filled[series_i]
    hour, dow, month = sset.calendars[series_i]
    p = np.arange(start, start + length)
    anchor = np.full(length, filled[start - 1, var_j])
    k = np.ceil((p - start + 1) / sset.period).astype("int64")
    q = p - k * sset.period
    seasonal = np.where(q >= 0, arr[np.maximum(q, 0), var_j], np.nan)
    cols = [
        anchor,
        seasonal,
        (p - start + 1).astype("float64"),
        hour[p],
        dow[p],
        month[p],
    ]
    if arr.shape[1] > 1:
        cross = arr[p].copy()
        cross[:, var_j] = np.nan
        cols += [cross[:, c] for c in range(cross.shape[1])]
    return np.column_stack(cols).astype("float64"), arr[p, var_j]


def build_examples(sset, var_j, events):
    xs, ys, sid = [], [], []
    for i, s, length in events:
        x, y = event_features(sset, i, var_j, s, length)
        xs.append(x)
        ys.append(y)
        sid.append(np.full(length, i))
    return np.vstack(xs), np.concatenate(ys), np.concatenate(sid)


def masked_abs_error(variable, circular, truth, pred):
    err = np.abs(np.asarray(truth, dtype="float64") - np.asarray(pred, dtype="float64"))
    if variable in circular:
        err = np.minimum(err, CIRCULAR_DEGREES - err)
    return err[np.isfinite(err)]


# COMMAND ----------

# DBTITLE 1,Masked sequence network


def _make_reconstruction_net(channels, n_vars):
    from torch import nn

    class Net(nn.Module):
        def __init__(self):
            super().__init__()
            self.gru = nn.GRU(channels, SEQUENCE_HIDDEN, batch_first=True)
            self.out = nn.Linear(SEQUENCE_HIDDEN, n_vars)

        def forward(self, x):
            o, _ = self.gru(x)
            return self.out(o)

    return Net()


def series_stats(sset):
    stacked = np.vstack(sset.arrays)
    mean = np.nanmean(stacked, axis=0)
    std = np.nanstd(stacked, axis=0)
    return np.where(np.isfinite(mean), mean, 0.0), np.where(std > 0, std, 1.0)


def make_windows(sset, events, var_js, window, stats):
    """(inputs, target, loss mask) for a batch: the block is the last `length`
    steps of the window; the masked variable is zeroed there and flagged."""
    mean, std = stats
    n_vars = len(sset.variables)
    x = np.zeros((len(events), window, 2 * n_vars + 1), dtype="float32")
    y = np.zeros((len(events), window), dtype="float32")
    m = np.zeros((len(events), window), dtype=bool)
    for b, ((i, s, length), j) in enumerate(zip(events, var_js, strict=True)):
        arr = sset.arrays[i]
        end = s + length
        lo = max(end - window, 0)
        seg = (arr[lo:end] - mean) / std
        obs = np.isfinite(seg)
        z = np.where(obs, seg, 0.0)
        off = window - len(seg)
        x[b, off:, :n_vars] = z
        x[b, off:, n_vars : 2 * n_vars] = obs
        y[b, window - length :] = z[-length:, j]
        m[b, window - length :] = obs[-length:, j]
        x[b, window - length :, j] = 0.0
        x[b, window - length :, n_vars + j] = 0.0
        x[b, window - length :, 2 * n_vars] = 1.0
    return x, y, m


def _sequence_predict(net, sset, events, var_js, window, stats):
    import torch

    mean, std = stats
    net.eval()
    preds = []
    with torch.no_grad():
        for i in range(0, len(events), SEQUENCE_BATCH):
            ev = events[i : i + SEQUENCE_BATCH]
            js = var_js[i : i + SEQUENCE_BATCH]
            x, _, _ = make_windows(sset, ev, js, window, stats)
            out = net(torch.as_tensor(x))
            idx = torch.as_tensor(js, dtype=torch.long)[:, None, None].expand(
                -1, window, 1
            )
            col = out.gather(2, idx).squeeze(2).numpy()
            for b, (_, _, length) in enumerate(ev):
                preds.append(col[b, window - length :] * std[js[b]] + mean[js[b]])
    return np.concatenate(preds) if preds else np.zeros(0)


class SequenceReconstructor:
    def __init__(self, net, stats, window):
        self.net, self.stats, self.window = net, stats, window

    def predict(self, sset, events, var_js):
        return _sequence_predict(
            self.net, sset, events, var_js, self.window, self.stats
        )


def train_sequence(sset, events, var_js, window):
    import torch

    torch.manual_seed(MODEL_SEED)
    stats = series_stats(sset)
    n_vars = len(sset.variables)
    net = _make_reconstruction_net(2 * n_vars + 1, n_vars)
    opt = torch.optim.Adam(net.parameters(), lr=1e-3)
    order_rng = np.random.default_rng(MODEL_SEED)
    net.train()
    for _ in range(SEQUENCE_EPOCHS):
        order = order_rng.permutation(len(events))
        for i in range(0, len(order), SEQUENCE_BATCH):
            sel = order[i : i + SEQUENCE_BATCH]
            ev = [events[k] for k in sel]
            js = [var_js[k] for k in sel]
            x, y, m = make_windows(sset, ev, js, window, stats)
            out = net(torch.as_tensor(x))
            idx = torch.as_tensor(js, dtype=torch.long)[:, None, None].expand(
                -1, window, 1
            )
            pred = out.gather(2, idx).squeeze(2)
            mask = torch.as_tensor(m)
            if not mask.any():
                continue
            loss = ((pred - torch.as_tensor(y)) ** 2)[mask].mean()
            opt.zero_grad()
            loss.backward()
            opt.step()
    return SequenceReconstructor(net, stats, window)


# COMMAND ----------

# DBTITLE 1,Bundles for the per-variable feature models


class FeatureReconstructor:
    """One fitted estimator per variable; predict() takes that variable's
    event feature matrix."""

    def __init__(self, models, medians, fill):
        self.models, self.medians, self.fill = models, medians, fill

    def predict(self, var_j, x):
        x = np.where(np.isnan(x), self.medians[var_j], x) if self.fill else x
        return self.models[var_j].predict(x)


class BaselineReconstructor:
    def __init__(self, kind, fallbacks):
        self.kind, self.fallbacks = kind, fallbacks

    def predict(self, var_j, x):
        anchor, seasonal = x[:, 0], x[:, 1]
        pick = seasonal if self.kind == "seasonal_carry" else anchor
        pick = np.where(np.isfinite(pick), pick, anchor)
        return np.where(np.isfinite(pick), pick, self.fallbacks[var_j])


# COMMAND ----------

# DBTITLE 1,Reconstruction runner


def _lengths_in_steps(lengths_hours, step_hours):
    return [max(1, round(h / step_hours)) for h in lengths_hours]


def _smoke_series(d, id_col, held):
    """A few whole series that are long enough in both partitions."""
    counts = d.groupBy(id_col).pivot("partition", list(ALLOWED_PARTITIONS)).count()
    long_enough = counts.filter(
        (F.col("train") >= MIN_SERIES_STEPS) & (F.col("validation") >= MIN_SERIES_STEPS)
    )
    ids = [r[id_col] for r in long_enough.orderBy(id_col).collect()]
    keep = [i for i in ids if i not in held][:SMOKE_SERIES]
    return d.filter(F.col(id_col).isin(keep))


def _prepare_set(df, cfg, n_train, n_eval, steps, weights, held, smoke=False):
    """(train set, validation set, sampled events per variable) for one family."""
    d = df
    if cfg.get("filter_col"):
        d = d.filter(F.col(cfg["filter_col"]) == cfg["filter_value"])
    if smoke:
        d = _smoke_series(d, cfg["id_col"], held)
    cols = [cfg["id_col"], cfg["ts_col"], *cfg["variables"], "partition"]
    pdf, _ = to_training_frame(d, key_cols=[cfg["id_col"], cfg["ts_col"]], columns=cols)
    sets = {}
    for part in ALLOWED_PARTITIONS:
        rows = pdf[pdf["partition"] == part]
        if part == "train" and held:
            rows = rows[~rows[cfg["id_col"]].isin(held)]
        sets[part] = build_series_set(
            cfg["name"],
            rows,
            cfg["id_col"],
            cfg["ts_col"],
            cfg["variables"],
            cfg["freq"],
            cfg["period"],
            cfg.get("circular", ()),
        )
    rng = np.random.default_rng(MODEL_SEED)
    events = {}
    for part, n in (("train", n_train), ("validation", n_eval)):
        lens = [len(a) for a in sets[part].arrays]
        for j in range(len(cfg["variables"])):
            events[(part, j)] = sample_events(
                rng, steps, weights, lens, np.arange(len(lens)), n
            )
    return sets["train"], sets["validation"], events


def _reconstruction_prepared(ctx, df, spec):
    """The prepared series sets of a reconstruction task, with the mask weights, the
    held-out ids and the smoke divisor."""
    lengths, weights, held = read_mask_spec(ctx.ecosystem, ctx.dataset_id)
    div = SMOKE_DIVISOR if ctx.smoke else 1
    prepared = []
    for cfg in spec["sets"]:
        steps = _lengths_in_steps(lengths, cfg["step_hours"])
        tr, va, ev = _prepare_set(
            df,
            cfg,
            TRAIN_EVENTS_PER_VARIABLE // div,
            EVAL_EVENTS_PER_VARIABLE // div,
            steps,
            weights,
            held,
            ctx.smoke,
        )
        prepared.append((cfg, tr, va, ev, steps))
    return prepared, weights, held, div


def _reconstruction_data(prepared) -> dict:
    """(train inputs, train truth, validation inputs, validation truth, validation
    positions) of each series set and variable."""
    data = {}
    for cfg, tr, va, ev, _ in prepared:
        for j in range(len(cfg["variables"])):
            xt, yt, _s = build_examples(tr, j, ev[("train", j)])
            xv, yv, sv = build_examples(va, j, ev[("validation", j)])
            keep = np.isfinite(yt)
            data[(cfg["name"], j)] = (xt[keep], yt[keep], xv, yv, sv)
    return data


def _baseline_predictor(fallbacks):
    def baseline_predict(cfg, tr, va, ev, j, xv, steps):
        fb = {j: fallbacks[(cfg["name"], j)]}
        return BaselineReconstructor(cfg["baseline"], fb).predict(j, xv)

    return baseline_predict


def _reconstruction_errors(data, cfg, j, pred):
    _, _, _, yv, _ = data[(cfg["name"], j)]
    return masked_abs_error(cfg["variables"][j], cfg.get("circular", ()), yv, pred)


def _reconstruction_score(predict, prepared, data, base_mae, held) -> dict:
    """The validation metrics of one predictor over every series set and variable."""
    out, skills = {}, []
    for cfg, tr, va, ev, steps in prepared:
        for j, var in enumerate(cfg["variables"]):
            _, _, xv, yv, sv = data[(cfg["name"], j)]
            pred = np.asarray(predict(cfg, tr, va, ev, j, xv, steps))
            e = _reconstruction_errors(data, cfg, j, pred)
            key = f"{cfg['name']}__{var}"
            mae_v = float(e.mean()) if len(e) else float("nan")
            out[f"mae__{key}"] = mae_v
            out[f"skill_mae__{key}"] = skill(mae_v, base_mae[(cfg["name"], j)])
            skills.append(out[f"skill_mae__{key}"])
            if held:
                hm = np.isin(np.array(va.ids, dtype=object)[sv], list(held))
                eh = masked_abs_error(var, cfg.get("circular", ()), yv[hm], pred[hm])
                out[f"mae_heldout__{key}"] = (
                    float(eh.mean()) if len(eh) else float("nan")
                )
    out["skill_mae_mean"] = float(np.nanmean(skills)) if skills else float("nan")
    return out


def _reconstruction_train_skill(spec, fallbacks, examples, predict) -> dict:
    """Skill over the baseline on the training events, averaged over variables.
    examples(key) -> (inputs, truth); predict(key, inputs) -> predictions."""
    skills = []
    for cfg in spec["sets"]:
        circ = cfg.get("circular", ())
        for j, var in enumerate(cfg["variables"]):
            key = (cfg["name"], j)
            xt, yt = examples(key)
            if not len(yt):
                continue
            base = BaselineReconstructor(cfg["baseline"], {j: fallbacks[key]})
            e_m = masked_abs_error(var, circ, yt, np.asarray(predict(key, xt)))
            e_b = masked_abs_error(var, circ, yt, base.predict(j, xt))
            skills.append(skill(float(e_m.mean()), float(e_b.mean())))
    mean = float(np.nanmean(skills)) if skills else float("nan")
    return {"train_skill_mae_mean": mean}


def _reconstruction_regressor_fit(spec, data, score, train_skill, build, fill, params):
    """The fit step of one cross-variable regressor: one model per series set and
    variable, with median fill of the missing inputs when `fill` is true."""

    def fit():
        models, medians = {}, {}
        for cfg in spec["sets"]:
            for j in range(len(cfg["variables"])):
                key = (cfg["name"], j)
                xt, yt = data[key][0], data[key][1]
                med = np.nanmedian(xt, axis=0) if len(xt) else np.zeros(xt.shape[1])
                medians[key] = np.where(np.isfinite(med), med, 0.0)
                x = np.where(np.isnan(xt), medians[key], xt) if fill else xt
                models[key] = build(params).fit(x, yt)

        def predict(cfg, tr, va, ev, j, xv, steps):
            key = (cfg["name"], j)
            x = np.where(np.isnan(xv), medians[key], xv) if fill else xv
            return models[key].predict(x)

        metrics = score(predict)
        metrics.update(
            train_side(
                lambda: train_skill(
                    lambda key: data[key][:2],
                    lambda key, x: models[key].predict(
                        np.where(np.isnan(x), medians[key], x) if fill else x
                    ),
                )
            )
        )
        return FeatureReconstructor(models, medians, fill), metrics, len(data)

    return fit


def _reconstruction_sequence_fit(prepared, weights, div, data, score, train_skill):
    """The fit step of the masked sequence model: one network per series set."""

    def fit_sequence():
        nets = {}
        for cfg, tr, va, ev, steps in prepared:
            n_vars = len(cfg["variables"])
            per = max(1, (SEQUENCE_TRAIN_EVENTS // div) // n_vars)
            rng = np.random.default_rng(MODEL_SEED)
            lens = [len(a) for a in tr.arrays]
            events, var_js = [], []
            for j in range(n_vars):
                events += sample_events(
                    rng, steps, weights, lens, np.arange(len(lens)), per
                )
                var_js += [j] * per
            nets[cfg["name"]] = train_sequence(tr, events, var_js, max(steps) + 24)

        def predict(cfg, tr, va, ev, j, xv, steps):
            events = ev[("validation", j)]
            return nets[cfg["name"]].predict(va, events, [j] * len(events))

        train_events = {
            (cfg["name"], j): (tr, ev[("train", j)])
            for cfg, tr, va, ev, steps in prepared
            for j in range(len(cfg["variables"]))
        }

        def train_examples(key):
            tr, events = train_events[key]
            xt, yt, _s = build_examples(tr, key[1], events)
            return xt, yt

        def train_predict(key, x):
            tr, events = train_events[key]
            return nets[key[0]].predict(tr, events, [key[1]] * len(events))

        metrics = score(predict)
        metrics.update(train_side(lambda: train_skill(train_examples, train_predict)))
        return nets, metrics, len(data)

    return fit_sequence


def run_reconstruction(ctx, df, spec):
    """Causal baseline, cross-variable ridge and boosted trees, masked GRU.

    spec: sets (one config per series family: name, id_col, ts_col, variables,
    freq, period, step_hours, baseline, optional circular, filter_col,
    filter_value) and models. The mask specification is read for ctx.dataset_id."""
    set_utc_session()
    prepared, weights, held, div = _reconstruction_prepared(ctx, df, spec)
    start_task(ctx)

    data = _reconstruction_data(prepared)
    fallbacks = {
        key: float(np.nanmean(v[1])) if len(v[1]) else 0.0 for key, v in data.items()
    }
    baseline_predict = _baseline_predictor(fallbacks)

    base_mae = {}
    for cfg, tr, va, ev, steps in prepared:
        for j in range(len(cfg["variables"])):
            xv = data[(cfg["name"], j)][2]
            pred = baseline_predict(cfg, tr, va, ev, j, xv, steps)
            e = _reconstruction_errors(data, cfg, j, pred)
            base_mae[(cfg["name"], j)] = float(e.mean()) if len(e) else float("nan")

    def score(predict):
        return _reconstruction_score(predict, prepared, data, base_mae, held)

    def train_skill(examples, predict):
        return _reconstruction_train_skill(spec, fallbacks, examples, predict)

    kinds = {cfg["name"]: cfg["baseline"] for cfg in spec["sets"]}
    run_candidate(
        ctx,
        "causal_baseline",
        "baseline",
        lambda: (
            {"kinds": kinds, "fallbacks": fallbacks},
            score(baseline_predict),
            len(data),
        ),
        params={"baselines": kinds},
        stage="baseline",
    )

    builders = {
        "ridge_cross_variable": (("sklearn",), True, _make_ridge, RIDGE_GRID[1]),
        "gbt_cross_variable_lightgbm": (
            ("lightgbm",),
            False,
            _make_lgbm_regressor,
            GBT_GRID[0],
        ),
        "gbt_cross_variable_sklearn": (
            ("sklearn",),
            False,
            _make_hgb_regressor,
            GBT_GRID[0],
        ),
    }
    for name in spec["models"]:
        if name not in builders:
            continue
        requires, fill, build, params = builders[name]
        fit = _reconstruction_regressor_fit(
            spec, data, score, train_skill, build, fill, params
        )
        run_candidate(
            ctx, name, "reconstruction", fit, requires=requires, params=dict(params)
        )

    if "masked_sequence_model" in spec["models"]:
        run_candidate(
            ctx,
            "masked_sequence_model",
            "reconstruction",
            _reconstruction_sequence_fit(
                prepared, weights, div, data, score, train_skill
            ),
            requires=("torch",),
            params={
                "hidden": SEQUENCE_HIDDEN,
                "epochs": SEQUENCE_EPOCHS,
                "causal": True,
            },
        )
    finish_task(ctx)


# COMMAND ----------

# DBTITLE 1,Configuration
ACTION_BINS = 9
CQL_ALPHA = 1.0
CQL_EPOCHS = 10
CQL_BATCH = 1024
WEIGHT_CLIP = 3.0
SESSION_HISTORY = 10
SESSION_EPOCHS = 2
SESSION_BATCH = 2048
POLICY_CHUNK_ROWS = 1_000_000

# COMMAND ----------

# DBTITLE 1,Reward weights and action bins


def reward_weights(reward):
    """Positive weights that grow with reward: exp of the clipped z-score."""
    r = np.asarray(reward, dtype="float64")
    sd = r.std()
    z = (r - r.mean()) / sd if sd > 0 else np.zeros(len(r))
    return np.exp(np.clip(z, -WEIGHT_CLIP, WEIGHT_CLIP))


def action_bins(actions, n_bins=ACTION_BINS):
    """(bin edges, bin centres) from train quantiles."""
    edges = np.quantile(actions, np.linspace(0, 1, n_bins + 1))
    idx = bin_index(actions, edges)
    centres = np.array(
        [
            actions[idx == k].mean()
            if (idx == k).any()
            else 0.5 * (edges[k] + edges[k + 1])
            for k in range(n_bins)
        ]
    )
    return edges, centres


def bin_index(values, edges):
    return np.clip(
        np.searchsorted(edges[1:-1], values, side="right"), 0, len(edges) - 2
    )


# COMMAND ----------

# DBTITLE 1,Pumped storage policies (numeric action, recomputable reward)


class RulePolicy:
    """Discharge when the price is at or above the train median, else charge."""

    def __init__(self, column, threshold, magnitude):
        self.column, self.threshold, self.magnitude = column, threshold, magnitude

    def action(self, pdf):
        price = pd.to_numeric(pdf[self.column], errors="coerce").to_numpy(
            dtype="float64"
        )
        return np.where(price >= self.threshold, self.magnitude, -self.magnitude)


class RegressionPolicy:
    def __init__(self, encoder, model, fill):
        self.encoder, self.model, self.fill = encoder, model, fill

    def action(self, pdf):
        return self.model.predict(self.encoder.transform(pdf, fill=self.fill))


class QPolicy:
    """Conservative Q-learning policy over binned actions; greedy in Q."""

    def __init__(self, encoder, mean, std, net, centres):
        self.encoder, self.mean, self.std = encoder, mean, std
        self.net, self.centres = net, centres

    def action(self, pdf):
        import torch

        z = (self.encoder.transform(pdf, fill=True) - self.mean) / self.std
        self.net.eval()
        with torch.no_grad():
            q = self.net(torch.as_tensor(z, dtype=torch.float32)).numpy()
        return self.centres[q.argmax(axis=1)]


def _train_cql(z, action_idx, reward, n_actions):
    import torch
    from torch import nn

    torch.manual_seed(MODEL_SEED)
    net = nn.Sequential(
        nn.Linear(z.shape[1], 64),
        nn.ReLU(),
        nn.Linear(64, 64),
        nn.ReLU(),
        nn.Linear(64, n_actions),
    )
    opt = torch.optim.Adam(net.parameters(), lr=1e-3)
    x = torch.as_tensor(z, dtype=torch.float32)
    a = torch.as_tensor(action_idx, dtype=torch.long)
    r = torch.as_tensor(
        (reward - reward.mean()) / max(reward.std(), 1e-9), dtype=torch.float32
    )
    net.train()
    for _ in range(CQL_EPOCHS):
        order = torch.randperm(len(x))
        for i in range(0, len(x), CQL_BATCH):
            sel = order[i : i + CQL_BATCH]
            q = net(x[sel])
            q_a = q.gather(1, a[sel][:, None]).squeeze(1)
            loss = ((q_a - r[sel]) ** 2).mean() + CQL_ALPHA * (
                torch.logsumexp(q, dim=1) - q_a
            ).mean()
            opt.zero_grad()
            loss.backward()
            opt.step()
    return net


def _episode_net_abs(frame, action, episode_col):
    """Mean over episodes of the absolute summed net energy."""
    return float(
        pd.Series(action, index=frame.index)
        .groupby(frame[episode_col])
        .sum()
        .abs()
        .mean()
    )


def pumped_metrics(valid, action, spec):
    """Actions are clipped to the logged range. reward_policy values any size of
    action; reward_timing keeps the logged size and scores only the direction, since
    no storage state or power limit is modelled."""
    lo, hi = spec.get("action_bounds", (-np.inf, np.inf))
    action = np.clip(np.asarray(action, dtype="float64"), lo, hi)
    logged = valid[spec["action_col"]].to_numpy(dtype="float64")
    price = valid[spec["price_col"]].to_numpy(dtype="float64")
    out = {
        "action_mae": mae(logged, action),
        "reward_policy": float(np.nanmean(price * action)),
        "reward_timing": float(np.nanmean(price * np.sign(action) * np.abs(logged))),
        "reward_logged": float(
            np.nanmean(valid[spec["reward_col"]].to_numpy(dtype="float64"))
        ),
        "sign_agreement": float(np.mean(np.sign(action) == np.sign(logged))),
    }
    out["reward_gain"] = out["reward_policy"] - out["reward_logged"]
    out["reward_timing_gain"] = out["reward_timing"] - out["reward_logged"]
    episode = spec["key_cols"][0]
    out["episode_net_abs_policy"] = _episode_net_abs(valid, action, episode)
    out["episode_net_abs_logged"] = _episode_net_abs(valid, logged, episode)
    return out


RL_TRAIN_EVAL_ROWS = 200_000


def _train_eval_frame(train, session_col=None):
    """The training rows the train-side scores are computed on: all of them, or an
    evenly spaced sample (whole sessions when the policy reads session history)."""
    if len(train) <= RL_TRAIN_EVAL_ROWS:
        return train
    step = len(train) // RL_TRAIN_EVAL_ROWS + 1
    if session_col:
        keep = train[session_col].drop_duplicates().iloc[::step]
        return train[train[session_col].isin(keep)]
    return train.iloc[::step]


def _policy_scores(policy, valid, train_eval, spec, kind):
    """Validation metrics of a policy plus its action score on the training rows."""
    if kind == "pumped":
        metrics = pumped_metrics(valid, policy.action(valid), spec)

        def fitted():
            t = pumped_metrics(train_eval, policy.action(train_eval), spec)
            return {
                "train_action_mae": t["action_mae"],
                "train_sign_agreement": t["sign_agreement"],
            }

    else:
        metrics = action_metrics(valid, policy.action(valid), spec)

        def fitted():
            t = action_metrics(train_eval, policy.action(train_eval), spec)
            return {"train_action_agreement": t["action_agreement"]}

    metrics.update(train_side(fitted))
    return metrics


def _pumped_inputs(df, spec):
    """The rows, the encoder and the arrays of a pumped-storage task: (spec with the
    action bounds, (train rows, validation rows, train evaluation rows, encoder,
    actions, reward weights), the fraction of rows kept)."""
    cols = list(
        dict.fromkeys(
            [
                *spec["state_cols"],
                spec["action_col"],
                spec["reward_col"],
                spec["price_col"],
                "partition",
                *spec["key_cols"],
            ]
        )
    )
    pdf, fraction = to_training_frame(df, key_cols=spec["key_cols"], columns=cols)
    pdf = pdf.dropna(subset=[spec["action_col"], spec["reward_col"], spec["price_col"]])
    train, valid = _train_valid_rows(pdf)
    train_eval = _train_eval_frame(train)
    enc = FeatureEncoder(spec["state_cols"]).fit(train)
    y = train[spec["action_col"]].to_numpy(dtype="float64")
    w = reward_weights(train[spec["reward_col"]])
    spec = {**spec, "action_bounds": (float(y.min()), float(y.max()))}
    return spec, (train, valid, train_eval, enc, y, w), fraction


def _pumped_regression_fit(build, weighted, pin):
    """The fit step of a regression policy; `weighted` weights the rows by reward."""
    spec, (train, valid, train_eval, enc, y, w) = pin

    def fit():
        model = build()
        x = enc.transform(train)
        _fit_policy_model(model, x, y, w, weighted)
        pol = RegressionPolicy(enc, model, False)
        return (
            pol,
            _policy_scores(pol, valid, train_eval, spec, "pumped"),
            len(valid),
        )

    return fit


def _pumped_conservative_q_fit(pin):
    spec, (train, valid, train_eval, enc, y, _w) = pin

    def fit_q():
        x = enc.transform(train, fill=True)
        mean, std = x.mean(axis=0), np.where(x.std(axis=0) > 0, x.std(axis=0), 1.0)
        edges, centres = action_bins(y)
        net = _train_cql(
            (x - mean) / std,
            bin_index(y, edges),
            train[spec["reward_col"]].to_numpy(dtype="float64"),
            ACTION_BINS,
        )
        pol = QPolicy(enc, mean, std, net, centres)
        return (
            pol,
            _policy_scores(pol, valid, train_eval, spec, "pumped"),
            len(valid),
        )

    return fit_q


def run_pumped_storage(ctx, df, spec):
    """Rule baseline, behaviour cloning, reward-weighted regression, conservative Q.

    spec: state_cols, action_col, reward_col, price_col, key_cols, models."""
    spec, arrays, fraction = _pumped_inputs(df, spec)
    train, valid, train_eval, _enc, y, _w = arrays
    pin = (spec, arrays)
    base_params = {
        "row_fraction": round(fraction, 4),
        "reward": "price x net energy, price-taker",
    }
    start_task(ctx)

    rule = RulePolicy(
        spec["price_col"],
        float(train[spec["price_col"]].median()),
        float(np.abs(y).mean()),
    )
    run_candidate(
        ctx,
        "rule_policy",
        "baseline",
        lambda: (
            rule,
            _policy_scores(rule, valid, train_eval, spec, "pumped"),
            len(valid),
        ),
        params=base_params,
        stage="baseline",
    )

    builders = {
        "lightgbm": (("lightgbm",), lambda: _make_lgbm_regressor(GBT_GRID[0])),
        "sklearn": (("sklearn",), lambda: _make_hgb_regressor(GBT_GRID[0])),
    }
    for lib, (requires, build) in builders.items():
        for prefix, weighted in (
            ("behaviour_cloning", False),
            ("reward_weighted_regression", True),
        ):
            name = f"{prefix}_{lib}"
            if name not in spec["models"]:
                continue
            run_candidate(
                ctx,
                name,
                "offline_rl",
                _pumped_regression_fit(build, weighted, pin),
                requires=requires,
                params=dict(base_params),
            )

    if "conservative_q" in spec["models"]:
        run_candidate(
            ctx,
            "conservative_q",
            "offline_rl",
            _pumped_conservative_q_fit(pin),
            requires=("torch",),
            params={
                **base_params,
                "alpha": CQL_ALPHA,
                "bins": ACTION_BINS,
                "discount": 0.0,
            },
        )
    finish_task(ctx)


# COMMAND ----------

# DBTITLE 1,Categorical action policies (redispatch direction, session event type)


class ClassPolicy:
    """Predicts the logged action class from the state. A model fitted on class
    positions gets the class names in `classes`."""

    def __init__(self, encoder, model, fill, classes=None):
        self.encoder, self.model, self.fill = encoder, model, fill
        self.classes = classes

    def action(self, pdf):
        parts = [
            np.asarray(
                self.model.predict(
                    self.encoder.transform(
                        pdf.iloc[i : i + POLICY_CHUNK_ROWS], fill=self.fill
                    )
                )
            )
            for i in range(0, max(len(pdf), 1), POLICY_CHUNK_ROWS)
        ]
        found = np.concatenate(parts)
        if self.classes is None:
            return found
        return np.array(self.classes, dtype=object)[found.astype("int64")]


class MajorityAction:
    def __init__(self, action):
        self.value = action

    def action(self, pdf):
        return np.full(len(pdf), self.value, dtype=object)


def action_text(values) -> np.ndarray:
    """Action names as text objects (a fixed-width text array is far larger)."""
    return pd.Series(values).astype(str).to_numpy(dtype=object)


def action_metrics(valid, predicted, spec):
    return agreement_metrics(
        action_text(valid[spec["action_col"]]),
        action_text(predicted),
        valid[spec["reward_col"]].to_numpy(dtype="float64"),
    )


def _fit_policy_model(model, x, y, w, weighted):
    """Fit a policy model on the actions `y`, weighted by reward when `weighted`."""
    if weighted:
        model.fit(x, y, sample_weight=w)
    else:
        model.fit(x, y)


def _action_inputs(ctx, df, spec):
    """The arrays of an action-policy task: (train rows, validation rows, train
    evaluation rows, encoder, actions, reward weights) and the run parameters."""
    feats = resolve_features(
        ctx,
        df.columns,
        id_features=spec.get("id_features", ()),
        drop=spec.get("drop", ()),
    )
    cols = list(
        dict.fromkeys(
            [
                *feats,
                spec["action_col"],
                spec["reward_col"],
                "partition",
                *spec["key_cols"],
            ]
        )
    )
    pdf, fraction = to_training_frame(df, key_cols=spec["key_cols"], columns=cols)
    pdf = pdf.dropna(subset=[spec["action_col"], spec["reward_col"]])
    pdf[spec["action_col"]] = pdf[spec["action_col"]].astype(str)
    train, valid = _train_valid_rows(pdf)
    train_eval = _train_eval_frame(train)
    enc = FeatureEncoder(feats).fit(train)
    y = train[spec["action_col"]].to_numpy()
    w = reward_weights(train[spec["reward_col"]])
    return (train, valid, train_eval, enc, y, w), {"row_fraction": round(fraction, 4)}


def _action_classifier_fit(build, grid, fill, weighted, pin):
    """The fit step of one classifier policy."""
    spec, (train, valid, train_eval, enc, y, w) = pin

    def fit():
        model = build(grid)
        x = enc.transform(train, fill=fill)
        _fit_policy_model(model, x, y, w, weighted)
        pol = ClassPolicy(enc, model, fill)
        return (
            pol,
            _policy_scores(pol, valid, train_eval, spec, "action"),
            len(valid),
        )

    return fit


def run_action_policy(ctx, df, spec):
    """Majority baseline, behaviour cloning and reward-weighted classifiers.

    spec: action_col, reward_col, key_cols, models, drop, id_features."""
    arrays, params = _action_inputs(ctx, df, spec)
    train, valid, train_eval, _enc, _y, _w = arrays
    pin = (spec, arrays)
    start_task(ctx)

    major = MajorityAction(train[spec["action_col"]].value_counts().idxmax())
    run_candidate(
        ctx,
        "majority_action",
        "baseline",
        lambda: (
            major,
            _policy_scores(major, valid, train_eval, spec, "action"),
            len(valid),
        ),
        params=params,
        stage="baseline",
    )
    classifiers = {
        "logistic": (("sklearn",), True, _make_logistic, LOGISTIC_GRID[1], False),
        "gbt_lightgbm": (
            ("lightgbm",),
            False,
            _make_lgbm_classifier,
            GBT_GRID[0],
            True,
        ),
        "gbt_sklearn": (("sklearn",), False, _make_hgb_classifier, GBT_GRID[0], True),
    }
    for kind, weighted in (("behaviour_cloning", False), ("reward_weighted", True)):
        for lib, (requires, fill, build, grid, can_weight) in classifiers.items():
            name = f"{kind}_{lib}"
            if name not in spec["models"] or (weighted and not can_weight):
                continue
            run_candidate(
                ctx,
                name,
                "offline_rl",
                _action_classifier_fit(build, grid, fill, weighted, pin),
                requires=requires,
                params=dict(params),
            )
    finish_task(ctx)


# COMMAND ----------

# DBTITLE 1,Session event-type sequence policies


class SessionHistory:
    """The last `length` ids of the session at each event, oldest first, zero padded.
    `lag` 0 ends with the event itself, `lag` 1 with the event before it. Rows are
    numbered by session and step (`order` holds the frame positions); a batch is built
    when it is read, so the histories of all rows are never in memory together."""

    def __init__(self, session, step, ids, length, lag=0):
        codes = pd.factorize(session)[0]
        self.order = np.lexsort((np.asarray(step), codes))
        codes = codes[self.order]
        starts = np.ones(len(codes), dtype=bool)
        starts[1:] = codes[1:] != codes[:-1]
        self.first = np.maximum.accumulate(np.where(starts, np.arange(len(codes)), 0))
        self.ids = np.asarray(ids)[self.order]
        self.back = np.arange(length - 1 + lag, lag - 1, -1)

    def __len__(self):
        return len(self.order)

    def batch(self, rows) -> np.ndarray:
        rows = np.asarray(rows)
        at = rows[:, None] - self.back
        inside = at >= self.first[rows][:, None]
        return np.where(inside, self.ids[np.maximum(at, 0)], 0).astype("int64")

    def restore(self, values) -> np.ndarray:
        """Values per numbered row, back in the order of the frame."""
        values = np.asarray(values)
        out = np.empty(len(values), dtype=values.dtype)
        out[self.order] = values
        return out


def row_batches(n: int, size: int) -> list:
    """The row numbers 0 to n - 1 in slices of `size`."""
    return [np.arange(i, min(i + size, n)) for i in range(0, n, size)]


def first_ranked(net, history: SessionHistory, size: int) -> np.ndarray:
    """The class with the highest score of every row, in the order of the frame."""
    import torch

    net.eval()
    out = [np.zeros(0, dtype="int64")]
    with torch.no_grad():
        for rows in row_batches(len(history), size):
            out.append(net(torch.as_tensor(history.batch(rows))).argmax(1).numpy())
    return history.restore(np.concatenate(out))


def event_history(pdf, type_ids, session_col, step_col) -> SessionHistory:
    """The event types before each event of the session."""
    ids = mapped_levels(pdf["seq_event_type"], type_ids, 0, "int32")
    return SessionHistory(pdf[session_col], pdf[step_col], ids, SESSION_HISTORY, 1)


class SequencePolicy:
    def __init__(self, net, type_ids, classes, session_col, step_col):
        self.net, self.type_ids, self.classes = net, type_ids, classes
        self.cols = (session_col, step_col)

    def action(self, pdf):
        history = event_history(pdf, self.type_ids, *self.cols)
        found = first_ranked(self.net, history, SESSION_BATCH)
        return np.array(self.classes, dtype=object)[found]


def _make_event_net(n_types, n_classes):
    from torch import nn

    class Net(nn.Module):
        def __init__(self):
            super().__init__()
            self.emb = nn.Embedding(n_types + 1, 16, padding_idx=0)
            self.gru = nn.GRU(16, 32, batch_first=True)
            self.out = nn.Linear(32, n_classes)

        def forward(self, x):
            o, _ = self.gru(self.emb(x))
            return self.out(o[:, -1])

    return Net()


def shuffled_batches(rows, size: int, epochs: int, label: str):
    """The row numbers in shuffled batches, once per epoch, with progress lines."""
    rng = np.random.default_rng(MODEL_SEED)
    per_epoch = -(-len(rows) // size)

    def batches():
        for _ in range(epochs):
            order = rng.permutation(rows)
            for i in range(0, len(order), size):
                yield order[i : i + size]

    return with_progress(batches(), epochs * per_epoch, f"{label} batches")


def _train_event_net(history, labels, weights, n_types, n_classes):
    """`labels` and `weights` are in the order of the frame of `history`."""
    import torch

    torch.manual_seed(MODEL_SEED)
    net = _make_event_net(n_types, n_classes)
    opt = torch.optim.Adam(net.parameters(), lr=2e-3)
    y = np.asarray(labels, dtype="int64")[history.order]
    w = np.asarray(weights, dtype="float32")[history.order]
    net.train()
    rows = np.arange(len(history))
    for sel in shuffled_batches(rows, SESSION_BATCH, SESSION_EPOCHS, "event network"):
        loss = torch.nn.functional.cross_entropy(
            net(torch.as_tensor(history.batch(sel))),
            torch.as_tensor(y[sel]),
            reduction="none",
        )
        weight = torch.as_tensor(w[sel])
        loss = (loss * weight).sum() / weight.sum()
        opt.zero_grad()
        loss.backward()
        opt.step()
    return net


class MarkovPolicy:
    """Most frequent event type after the previous event type. `table` is previous
    event type -> action."""

    def __init__(self, table: dict, fallback, prev_col):
        self.table, self.fallback, self.prev_col = table, fallback, prev_col

    def action(self, pdf):
        return mapped_levels(pdf[self.prev_col], self.table, self.fallback, object)


def _session_inputs(ctx, df, spec):
    """The rows and arrays of a session-policy task: (train rows, validation rows,
    train evaluation rows, encoder, action classes, class position of each train row,
    reward weights) and the run parameters."""
    feats = resolve_features(
        ctx,
        df.columns,
        id_features=spec.get("id_features", ()),
        drop=spec.get("drop", ()),
    )
    sc, tc, ac, rc = (
        spec["session_col"],
        spec["step_col"],
        spec["action_col"],
        spec["reward_col"],
    )
    cols = [*feats, ac, rc, sc, tc, spec["prev_col"], "seq_event_type", "partition"]
    train, valid = session_partitions(df, cols, spec, [ac, rc])
    train_eval = _train_eval_frame(train, sc)
    enc = FeatureEncoder(feats, dtype="float32").fit(train)
    classes = sorted(level_counts(train[ac]).index)
    y = mapped_levels(train[ac], {c: i for i, c in enumerate(classes)}, -1, "int32")
    w = reward_weights(train[rc])
    return (train, valid, train_eval, enc, classes, y, w), {"row_fraction": 1.0}


def _session_markov_policy(spec, train, major):
    """The most frequent next event after each previous event."""
    prev, ac = spec["prev_col"], spec["action_col"]
    counts = train.groupby([prev, ac], observed=True).size().reset_index(name="n")
    top = counts.sort_values("n", ascending=False).drop_duplicates(prev)
    table = dict(zip(top[prev], top[ac], strict=True))
    return MarkovPolicy(table, major.value, prev)


def _session_boosted_fit(build, weighted, spec, arrays):
    """The fit step of a boosted behaviour-cloning policy."""
    train, valid, train_eval, enc, classes, y, w = arrays

    def fit():
        model = build(GBT_GRID[0])
        with timed_stage(f"fit on {len(train)} rows"):
            _fit_policy_model(model, enc.transform(train), y, w, weighted)
        pol = ClassPolicy(enc, model, False, classes)
        return (
            pol,
            _policy_scores(pol, valid, train_eval, spec, "action"),
            len(valid),
        )

    return fit


def _session_gru_fit(weighted, spec, arrays):
    """The fit step of a GRU policy over the previous event types."""
    train, valid, train_eval, _enc, classes, y, w = arrays
    sc, tc = spec["session_col"], spec["step_col"]
    types = sorted(level_counts(train["seq_event_type"]).index)
    type_ids = {t: i + 1 for i, t in enumerate(types)}

    def fit_gru():
        history = event_history(train, type_ids, sc, tc)
        weights = w if weighted else np.ones(len(train), dtype="float32")
        net = _train_event_net(history, y, weights, len(types), len(classes))
        pol = SequencePolicy(net, type_ids, classes, sc, tc)
        return (
            pol,
            _policy_scores(pol, valid, train_eval, spec, "action"),
            len(valid),
        )

    return fit_gru


def run_session_policy(ctx, df, spec):
    """Frequent-event baseline, Markov, boosted behaviour cloning (plain and reward
    weighted) and the GRU policies over the previous event types.

    spec: action_col, reward_col, session_col, step_col, prev_col, key_cols,
    drop, id_features, models."""
    arrays, params = _session_inputs(ctx, df, spec)
    train, valid, train_eval = arrays[:3]
    ac = spec["action_col"]
    start_task(ctx)

    major = MajorityAction(train[ac].value_counts().idxmax())
    run_candidate(
        ctx,
        "most_frequent_event",
        "baseline",
        lambda: (
            major,
            _policy_scores(major, valid, train_eval, spec, "action"),
            len(valid),
        ),
        params=params,
        stage="baseline",
    )
    if "markov" in spec["models"]:
        markov = _session_markov_policy(spec, train, major)
        run_candidate(
            ctx,
            "markov",
            "offline_rl",
            lambda: (
                markov,
                _policy_scores(markov, valid, train_eval, spec, "action"),
                len(valid),
            ),
            params=params,
            limit_seconds=SESSION_CANDIDATE_LIMIT_SECONDS,
        )

    classifiers = {
        "gbt_lightgbm": (("lightgbm",), _make_lgbm_classifier),
        "gbt_sklearn": (("sklearn",), _make_hgb_classifier),
    }
    for kind, weighted in (("behaviour_cloning", False), ("reward_weighted", True)):
        for lib, (requires, build) in classifiers.items():
            name = f"{kind}_{lib}"
            if name not in spec["models"]:
                continue
            run_candidate(
                ctx,
                name,
                "offline_rl",
                _session_boosted_fit(build, weighted, spec, arrays),
                requires=requires,
                params=dict(params),
                limit_seconds=SESSION_CANDIDATE_LIMIT_SECONDS,
            )

    for kind, weighted in (
        ("sequence_gru", False),
        ("sequence_gru_reward_weighted", True),
    ):
        if kind not in spec["models"]:
            continue
        run_candidate(
            ctx,
            kind,
            "offline_rl",
            _session_gru_fit(weighted, spec, arrays),
            requires=("torch",),
            params={**params, "history": SESSION_HISTORY, "epochs": SESSION_EPOCHS},
            limit_seconds=SESSION_CANDIDATE_LIMIT_SECONDS,
        )
    finish_task(ctx)


# COMMAND ----------

# DBTITLE 1,Configuration
SEQ_LENGTH = 10
SEQ_VOCAB = 20000
SEQ_DIM = 64
SEQ_EPOCHS = 2
SEQ_BATCH = 1024
# wrong items drawn per training batch; scoring always uses the whole vocabulary
SEQ_NEGATIVES = 1024
COOCCURRENCE_TOP = 50

# COMMAND ----------

# DBTITLE 1,Popularity and co-occurrence rankers


class PopularityRanker:
    def __init__(self, rank: dict, truth_col: str):
        self.rank = rank
        self.truth_col = truth_col

    def ranks(self, pdf):
        return mapped_levels(pdf[self.truth_col], self.rank, np.inf, "float64")


def item_pairs(pdf, src_col, truth_col, item_ids: dict) -> np.ndarray:
    """One number per row for its item and next item; -1 with an unknown item."""
    src = mapped_levels(pdf[src_col], item_ids, -1)
    tgt = mapped_levels(pdf[truth_col], item_ids, -1)
    return np.where((src < 0) | (tgt < 0), -1, src * len(item_ids) + tgt)


class CooccurrenceRanker:
    """Next items seen after the current item, most frequent first; items never
    seen after it fall back to popularity behind the listed ones. `pairs` holds the
    listed item pairs in rising order and `rank` the rank of each."""

    def __init__(self, item_ids, pairs, rank, popularity, src_col, truth_col, top):
        self.item_ids, self.pairs, self.rank = item_ids, pairs, rank
        self.popularity = popularity
        self.src_col = src_col
        self.truth_col = truth_col
        self.top = top

    def ranks(self, pdf):
        fallback = self.top + self.popularity.ranks(pdf)
        if not len(self.pairs):
            return fallback
        own = item_pairs(pdf, self.src_col, self.truth_col, self.item_ids)
        at = np.minimum(np.searchsorted(self.pairs, own), len(self.pairs) - 1)
        return np.where(self.pairs[at] == own, self.rank[at], fallback)


def fit_popularity(train, truth_col) -> PopularityRanker:
    counts = level_counts(train[truth_col])
    rank = {item: i + 1 for i, item in enumerate(counts.index)}
    return PopularityRanker(rank, truth_col)


def fit_cooccurrence(train, src_col, truth_col, popularity, top=COOCCURRENCE_TOP):
    items = {*level_counts(train[src_col]).index, *level_counts(train[truth_col]).index}
    item_ids = {item: i for i, item in enumerate(sorted(items))}
    pairs, n = np.unique(
        item_pairs(train, src_col, truth_col, item_ids), return_counts=True
    )
    src = pairs // max(len(item_ids), 1)
    order = np.lexsort((pairs, -n, src))
    first = np.searchsorted(src, src[order], side="left")
    rank = np.empty(len(pairs), dtype="float64")
    rank[order] = np.arange(len(pairs)) - first + 1
    listed = (rank <= top) & (pairs >= 0)
    return CooccurrenceRanker(
        item_ids, pairs[listed], rank[listed], popularity, src_col, truth_col, top
    )


# COMMAND ----------

# DBTITLE 1,Item diagnostics: vocabulary and targets already seen in the session


def item_diagnostics(train, valid, session_col, step_col, item_col, truth_col):
    """Item vocabulary, and how often the target item already occurred earlier in
    the same session (which a ranker can exploit by repeating its history)."""
    seen = {*valid[item_col].unique(), *valid[truth_col].unique()}
    ids = {item: i for i, item in enumerate(seen)}
    rows = pd.DataFrame(
        {
            "session": pd.factorize(valid[session_col])[0],
            "step": valid[step_col].to_numpy(),
            "item": mapped_levels(valid[item_col], ids, -1),
            "next": mapped_levels(valid[truth_col], ids, -1),
        }
    )
    first = (
        rows.groupby(["session", "item"])["step"]
        .min()
        .rename("first_step")
        .reset_index()
        .rename(columns={"item": "next"})
    )
    merged = rows[["session", "step", "next"]].merge(
        first, on=["session", "next"], how="left"
    )
    vocabulary = {*train[item_col].unique(), *train[truth_col].unique()}
    return {
        "item_vocabulary_train": len(vocabulary),
        "target_seen_earlier_in_session": float(
            merged["first_step"].le(merged["step"]).mean()
        ),
        "target_in_train_vocabulary": float(valid[truth_col].isin(vocabulary).mean()),
    }


# COMMAND ----------

# DBTITLE 1,The sequence network


def item_history(pdf, item_ids, session_col, step_col, item_col) -> SessionHistory:
    """The items of the session up to and including each event."""
    ids = mapped_levels(pdf[item_col], item_ids, 0, "int32")
    return SessionHistory(pdf[session_col], pdf[step_col], ids, SEQ_LENGTH)


def _make_sequence_net(kind, vocab, dim=SEQ_DIM, length=SEQ_LENGTH):
    import torch
    from torch import nn

    class Net(nn.Module):
        def __init__(self):
            super().__init__()
            self.emb = nn.Embedding(vocab + 1, dim, padding_idx=0)
            if kind == "gru":
                self.enc = nn.GRU(dim, dim, batch_first=True)
            else:
                layer = nn.TransformerEncoderLayer(
                    d_model=dim, nhead=4, dim_feedforward=2 * dim, batch_first=True
                )
                self.enc = nn.TransformerEncoder(layer, num_layers=2)
                self.pos = nn.Parameter(torch.zeros(length, dim))
            self.out = nn.Linear(dim, vocab + 1)

        def hidden(self, x):
            h = self.emb(x)
            if kind == "gru":
                o, _ = self.enc(h)
            else:
                o = self.enc(h + self.pos)
            return o[:, -1]

        def forward(self, x):
            return self.out(self.hidden(x))

    return Net()


def drawn_items(rng, n: int, vocab: int) -> np.ndarray:
    """`n` item ids from 1 to `vocab`; an id is drawn with the probability
    log(1 + 1 / id) / log(1 + vocab), so popular items (low ids) come more often."""
    drawn = np.exp(rng.random(n) * np.log(vocab + 1)).astype("int64")
    return np.clip(drawn, 1, vocab)


def draw_log_rates(n: int, vocab: int) -> np.ndarray:
    """The log of the expected count of every item id in `n` draws; id 0 is unused."""
    rates = np.zeros(vocab + 1, dtype="float32")
    ids = np.arange(1, vocab + 1)
    rates[1:] = np.log(n * np.log1p(1.0 / ids) / np.log(vocab + 1))
    return rates


def _drawn_items_loss(net, x, y, drawn, log_rates):
    """Cross entropy of the true item against the drawn items. Each score is corrected
    by the log rate of its item, so the network learns the scores of the full
    vocabulary; a drawn item that is the true item is left out."""
    import torch

    h = net.hidden(x)
    weight, bias = net.out.weight, net.out.bias
    own = (h * weight[y]).sum(1) + bias[y] - log_rates[y]
    other = h @ weight[drawn].T + bias[drawn] - log_rates[drawn]
    other = other.masked_fill(drawn[None, :] == y[:, None], -float("inf"))
    logits = torch.cat([own[:, None], other], dim=1)
    return torch.nn.functional.cross_entropy(logits, torch.zeros_like(y))


def _train_sequence(kind, history, target_ids, vocab):
    """Train on every row with a known next item; `target_ids` is in the order of the
    numbered rows of `history`. A small vocabulary uses the full loss."""
    import torch

    torch.manual_seed(MODEL_SEED)
    net = _make_sequence_net(kind, vocab)
    opt = torch.optim.Adam(net.parameters(), lr=1e-3)
    rng = np.random.default_rng(MODEL_SEED)
    log_rates = torch.as_tensor(draw_log_rates(SEQ_NEGATIVES, vocab))
    net.train()
    rows = np.flatnonzero(target_ids > 0)
    for sel in shuffled_batches(rows, SEQ_BATCH, SEQ_EPOCHS, f"{kind} network"):
        x = torch.as_tensor(history.batch(sel))
        y = torch.as_tensor(target_ids[sel].astype("int64"))
        if vocab <= SEQ_NEGATIVES:
            loss = torch.nn.functional.cross_entropy(net(x), y)
        else:
            drawn = torch.as_tensor(drawn_items(rng, SEQ_NEGATIVES, vocab))
            loss = _drawn_items_loss(net, x, y, drawn, log_rates)
        opt.zero_grad()
        loss.backward()
        opt.step()
    return net


def sequence_ranks(net, history, truth_ids):
    """The rank of the true item of every numbered row of `history` among all items."""
    import torch

    net.eval()
    ranks = np.full(len(history), np.inf)
    with torch.no_grad():
        for rows in row_batches(len(history), SEQ_BATCH):
            rows = rows[truth_ids[rows] > 0]
            if not len(rows):
                continue
            logits = net(torch.as_tensor(history.batch(rows)))
            logits[:, 0] = -float("inf")
            truth = torch.as_tensor(truth_ids[rows].astype("int64"))
            own = logits.gather(1, truth[:, None])
            ranks[rows] = ((logits > own).sum(1) + 1).numpy()
    return ranks


class SequenceRanker:
    """A trained sequence network with its item vocabulary."""

    def __init__(self, kind, net, item_ids, session_col, step_col, item_col, truth_col):
        self.kind = kind
        self.net = net
        self.item_ids = item_ids
        self.cols = (session_col, step_col, item_col, truth_col)

    def ranks(self, pdf):
        history = item_history(pdf, self.item_ids, *self.cols[:3])
        truth = mapped_levels(pdf[self.cols[3]], self.item_ids, 0, "int32")
        ranks = sequence_ranks(self.net, history, truth[history.order])
        return history.restore(ranks)


# COMMAND ----------

# DBTITLE 1,Ranking runner


def _ranking_inputs(df, spec):
    """Every train and validation row of a ranking task, and the train rows of the
    train-side figures (whole sessions)."""
    sc, tc, ic, yc = (
        spec["session_col"],
        spec["step_col"],
        spec["src_col"],
        spec["truth_col"],
    )
    train, valid = session_partitions(df, [sc, tc, ic, yc, "partition"], spec, [ic, yc])
    return train, valid, _train_eval_frame(train, sc)


def _ranking_scored(ranker, valid, train_eval) -> dict:
    """The ranking metrics of a ranker on the validation rows, with the training-side
    metrics on the train evaluation rows."""
    metrics = ranking_metrics(ranker.ranks(valid), RANK_KS)

    def fitted():
        r = ranking_metrics(ranker.ranks(train_eval), RANK_KS)
        return {
            f"train_{k}": r[k] for k in ("recall_at_10", "ndcg_at_10", "mrr") if k in r
        }

    metrics.update(train_side(fitted))
    return metrics


def _ranking_sequences(spec, train):
    """The item ids (the most frequent item first), the training histories and the
    next item of each history row for the sequence models."""
    sc, tc, ic, yc = (
        spec["session_col"],
        spec["step_col"],
        spec["src_col"],
        spec["truth_col"],
    )
    counts = level_counts(train[ic]).add(level_counts(train[yc]), fill_value=0)
    items = counts.sort_values(ascending=False, kind="stable").head(SEQ_VOCAB).index
    item_ids = {item: i + 1 for i, item in enumerate(items)}
    history = item_history(train, item_ids, sc, tc, ic)
    target = mapped_levels(train[yc], item_ids, 0, "int32")[history.order]
    return item_ids, history, target


def _ranking_sequence_fit(kind, spec, sequences, scored, n_valid):
    """The fit step of one sequence ranker (`kind` is gru or transformer)."""
    item_ids, history, target = sequences
    sc, tc, ic, yc = (
        spec["session_col"],
        spec["step_col"],
        spec["src_col"],
        spec["truth_col"],
    )

    def fit():
        net = _train_sequence(kind, history, target, len(item_ids))
        ranker = SequenceRanker(kind, net, item_ids, sc, tc, ic, yc)
        return ranker, scored(ranker), n_valid

    return fit


def run_ranking(ctx, df, spec):
    """Popularity baseline and the co-occurrence and sequence candidates.

    spec: session_col, step_col, src_col, truth_col, key_cols, models."""
    sc, tc, ic, yc = (
        spec["session_col"],
        spec["step_col"],
        spec["src_col"],
        spec["truth_col"],
    )
    train, valid, train_eval = _ranking_inputs(df, spec)
    note_diagnostics(item_diagnostics(train, valid, sc, tc, ic, yc))
    start_task(ctx)

    def scored(ranker):
        return _ranking_scored(ranker, valid, train_eval)

    pop = fit_popularity(train, yc)
    run_candidate(
        ctx,
        "popularity",
        "baseline",
        lambda: (pop, scored(pop), len(valid)),
        params={"row_fraction": 1.0},
        stage="baseline",
    )
    if "cooccurrence" in spec["models"]:
        cooc = fit_cooccurrence(train, ic, yc, pop)
        run_candidate(
            ctx,
            "cooccurrence",
            "ranking",
            lambda: (cooc, scored(cooc), len(valid)),
            params={"top": COOCCURRENCE_TOP},
            limit_seconds=SESSION_CANDIDATE_LIMIT_SECONDS,
        )

    sequences = _ranking_sequences(spec, train)
    item_ids, _history, target = sequences
    for kind, name in (
        ("gru", "sequence_gru"),
        ("transformer", "sequence_transformer"),
    ):
        if name not in spec["models"]:
            continue
        params = {
            "vocab": len(item_ids),
            "dim": SEQ_DIM,
            "epochs": SEQ_EPOCHS,
            "history": SEQ_LENGTH,
            "drawn_items": SEQ_NEGATIVES if len(item_ids) > SEQ_NEGATIVES else 0,
            "train_rows": int((target > 0).sum()),
            "eval_rows": len(valid),
            "row_fraction": 1.0,
        }
        run_candidate(
            ctx,
            name,
            "sequence",
            _ranking_sequence_fit(kind, spec, sequences, scored, len(valid)),
            requires=("torch",),
            params=params,
            limit_seconds=SESSION_CANDIDATE_LIMIT_SECONDS,
        )
    finish_task(ctx)


# COMMAND ----------

# DBTITLE 1,Multi-class runner


class ClassClassifier:
    """A fitted multi-class classifier: encoder plus model."""

    def __init__(self, encoder, model, classes, fill):
        self.encoder, self.model, self.classes, self.fill = (
            encoder,
            model,
            classes,
            fill,
        )

    def predict(self, pdf):
        return np.asarray(
            self.model.predict(self.encoder.transform(pdf, fill=self.fill))
        )


class MajorityClass:
    def __init__(self, label):
        self.label = label

    def predict(self, pdf):
        return np.full(len(pdf), self.label, dtype=object)


def _make_multiclass_logistic():
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler

    return make_pipeline(
        StandardScaler(with_mean=False),
        LogisticRegression(C=1.0, max_iter=1000, class_weight="balanced"),
    )


def run_multiclass(ctx, df, spec):
    """Majority-class baseline, logistic regression on the numeric features and
    boosted trees; precision and recall per class."""
    feats = resolve_features(ctx, df.columns)
    cols = list(dict.fromkeys([*feats, spec["target"], "partition"]))
    pdf, fraction = to_training_frame(df, key_cols=spec["key_cols"], columns=cols)
    pdf[spec["target"]] = pdf[spec["target"]].astype(str)
    train, valid = _train_valid_rows(pdf)
    labels = sorted(train[spec["target"]].unique().tolist())
    y_tr, y_va = train[spec["target"]].to_numpy(), valid[spec["target"]].to_numpy()
    enc = FeatureEncoder(feats).fit(train)
    start_task(ctx)

    def scored(model):
        metrics = multiclass_metrics(y_va, model.predict(valid), labels)

        def fitted():
            t = multiclass_metrics(y_tr, model.predict(train), labels)
            return {
                "train_accuracy": t["accuracy"],
                "train_balanced_accuracy": t["balanced_accuracy"],
            }

        metrics.update(train_side(fitted))
        return metrics

    major = MajorityClass(train[spec["target"]].value_counts().idxmax())
    run_candidate(
        ctx,
        "majority_class",
        "baseline",
        lambda: (major, scored(major), len(valid)),
        params={"row_fraction": round(fraction, 4)},
        stage="baseline",
    )

    def classifier(fill, build):
        def fit():
            bundle = ClassClassifier(enc, None, labels, fill)
            bundle.model = build().fit(enc.transform(train, fill=fill), y_tr)
            return bundle, scored(bundle), len(valid)

        return fit

    builders = {
        "logistic_numeric": (True, _make_multiclass_logistic, ("sklearn",), {"C": 1.0}),
        "gbt_lightgbm": (
            False,
            lambda: _make_lgbm_classifier(GBT_GRID[1]),
            ("lightgbm",),
            dict(GBT_GRID[1]),
        ),
        "gbt_sklearn": (
            False,
            lambda: _make_hgb_classifier(GBT_GRID[1]),
            ("sklearn",),
            dict(GBT_GRID[1]),
        ),
    }
    for name, (fill, build, requires, params) in builders.items():
        if name in spec["models"]:
            run_candidate(
                ctx,
                name,
                "multiclass",
                classifier(fill, build),
                requires=requires,
                params=params,
            )
    finish_task(ctx)


# COMMAND ----------

# DBTITLE 1,Run one task of the task file

RUNNERS = {
    "regression": "run_regression",
    "classification": "run_classification",
    "multiclass": "run_multiclass",
    "survival": "run_survival",
    "anomaly": "run_anomaly",
    "reconstruction": "run_reconstruction",
    "pumped_storage": "run_pumped_storage",
    "action_policy": "run_action_policy",
    "session_policy": "run_session_policy",
    "ranking": "run_ranking",
}


def prepare_frame(task: dict, df: DataFrame, ctx) -> DataFrame:
    """The frame of a task as its candidates read it: the calendar and realised lags
    of the load, or the event days of the redispatch energy."""
    if task.get("prepare") == "load_features":
        return complete_load_features(df, ctx)
    if task.get("prepare") == "event_days":
        return df.filter(
            F.col("target_any_event") & F.col("target_log_event_energy_mwh").isNotNull()
        )
    return df


def run_task(task_id: str, rid: str, smoke: bool, redo: bool = False) -> None:
    """Read the frozen dataset of one task and run its candidates. The rows of each
    model are stored when the model ends. `redo` ignores the models of earlier runs."""
    task = TASK_BY_ID[task_id]
    ctx = TaskContext(task_id, rid, smoke)
    ctx.redo = redo
    df = read_frozen(ctx)
    df = prepare_frame(task, df, ctx)
    try:
        globals()[RUNNERS[task["runner"]]](ctx, df, task["fit"])
    except TooManyRows as exc:
        raise RuntimeError(
            f"{task_id}: {exc}; the {task['runner']} runner has no all-rows path"
        ) from exc


# COMMAND ----------

# DBTITLE 1,Configuration constants
TEST_PARTITION = "test"
EVAL_SPEC_DATASET = "evaluation"
EVAL_CONTEXT_TABLE = "evaluation_run_context"
EVAL_SEED = MODEL_SEED + 1
BOOTSTRAP_MAX_ROWS = 100_000
RESIDENT_MODELS = ("empirical_quantiles",)
SEGMENT_MAX_LEVELS = 30
EVAL_SPEC_DEFAULTS = {
    "scoring_rule": "models scored as stored, no refit, no re-selection",
    "bootstrap_resamples": "200",
    "bootstrap_seed": str(EVAL_SEED),
    "interval_flag": "skill interval includes zero",
    "degradation_flag_relative": "0.2",
    "min_bootstrap_blocks": "5",
    "reproduction_tolerance_relative": "1e-06",
    "prediction_range_share_flag": "0.1",
    "min_segment_rows": "30",
    "injection_seed": str(EVAL_SEED),
    "reconstruction_event_seed": str(EVAL_SEED),
}

# COMMAND ----------

# DBTITLE 1,Thresholds recorded before the first read


def read_thresholds(ecosystem: str) -> dict:
    """The recorded evaluation settings; a missing key means the setup did not run."""
    rows = (
        read_model("evaluation_spec", ecosystem=ecosystem)
        .filter(F.col("dataset_id") == EVAL_SPEC_DATASET)
        .collect()
    )
    spec = {r["spec_key"]: r["spec_value"] for r in rows}
    missing = [k for k in EVAL_SPEC_DEFAULTS if k not in spec]
    if missing:
        raise RuntimeError(
            f"evaluation settings not recorded for {ecosystem}: {missing}; "
            "run setup/02_model_setup first"
        )
    tolerance = float(spec["reproduction_tolerance_relative"])
    return {
        "bootstrap_resamples": int(spec["bootstrap_resamples"]),
        "bootstrap_seed": int(spec["bootstrap_seed"]),
        "degradation_flag_relative": float(spec["degradation_flag_relative"]),
        "min_bootstrap_blocks": int(spec["min_bootstrap_blocks"]),
        "reproduction_tolerance_relative": tolerance,
        "prediction_range_share_flag": float(spec["prediction_range_share_flag"]),
        "min_segment_rows": int(spec["min_segment_rows"]),
        "injection_seed": int(spec["injection_seed"]),
        "reconstruction_event_seed": int(spec["reconstruction_event_seed"]),
    }


# COMMAND ----------

# DBTITLE 1,Evaluation context and the partition reads


class EvalContext(TaskContext):
    """One task evaluated on the held-out partition. A smoke run scores the
    validation partition instead, so the held-out rows are not touched."""

    def __init__(self, task_id: str, rid: str, smoke: bool = False):
        super().__init__(task_id, rid, smoke, record=False)
        self.partition = "validation" if smoke else TEST_PARTITION
        self.component = f"models/evaluate/{task_id}"
        self.thresholds = read_thresholds(self.ecosystem)

    def fingerprint(self) -> str:
        """Changes when the task file entry, the check entry, the forwarded models
        (name, rank, stored run, version) or the evaluation settings change."""
        selected = sorted(
            (
                s["model_name"],
                int(s["rank"]),
                s["mlflow_run_id"],
                int(s["frozen_delta_version"]),
            )
            for s in table_rows("candidate_selection", self)
        )
        spec_task = TASK_BY_ID[getattr(self, "spec_task_id", self.task_id)]
        return settings_fingerprint(
            spec_task, getattr(self, "check_entry", None), selected, self.thresholds
        )


def read_partitions(ctx: EvalContext, partitions) -> DataFrame:
    """The dataset at its frozen Delta version, restricted to the given partitions
    (None keeps every row)."""
    allowed = {*ALLOWED_PARTITIONS, ctx.partition}
    if partitions is not None and not set(partitions) <= allowed:
        raise RuntimeError(f"{ctx.task_id} reads {sorted(allowed)}, not {partitions}")
    task = TASK_BY_ID[getattr(ctx, "spec_task_id", ctx.task_id)]
    df = dataset_at_version(ctx, task["fit"])
    return df if partitions is None else df.filter(F.col("partition").isin(*partitions))


def note_counts(ctx: EvalContext, rows, time_range=None, groups=None) -> None:
    """Remember what was read: partition, version, rows, time range, group count."""
    note = {
        "partition": ctx.partition,
        "frozen_delta_version": int(ctx.frozen_version),
        "rows": int(rows),
    }
    if time_range is not None:
        note["time_min"], note["time_max"] = str(time_range[0]), str(time_range[1])
    if groups is not None:
        note["groups"] = int(groups)
    _FRAME_NOTES.append({"read": note})


def note_read(ctx: EvalContext, frame, time_col=None, group_col=None) -> None:
    """The read note of a frame held in the driver."""
    time_range = None
    if time_col and time_col in frame.columns:
        t = pd.to_datetime(frame[time_col], errors="coerce")
        time_range = (t.min(), t.max())
    groups = None
    if group_col and group_col in frame.columns:
        groups = frame[group_col].nunique()
    note_counts(ctx, len(frame), time_range, groups)


# COMMAND ----------

# DBTITLE 1,Forwarded models and their stored artifacts


EVALUATION_LIMIT_SECONDS = 1800
# a session task scores millions of rows of two partitions
SESSION_EVALUATION_LIMIT_SECONDS = 7200


def evaluation_limit(spec: dict) -> int:
    """Seconds one forwarded model may take to be scored."""
    if "session_col" in spec:
        return SESSION_EVALUATION_LIMIT_SECONDS
    return EVALUATION_LIMIT_SECONDS


# (part of the model name, libraries its stored bundle needs); a name without a match
# needs only the base environment
MODEL_LIBRARY_PARTS = (
    ("lightgbm", ("lightgbm",)),
    ("xgboost", ("xgboost",)),
    ("lifelines", ("lifelines",)),
    ("survival_forest", ("sksurv",)),
    ("sequence_", ("torch",)),
    ("conservative_q", ("torch",)),
    ("autoencoder", ("torch",)),
    ("masked_sequence", ("torch",)),
)


def model_libraries(model: dict) -> list[str]:
    """The libraries the stored bundle of a forwarded model needs, from its name."""
    name = str(model.get("model_name", ""))
    found: list[str] = []
    for part, libs in MODEL_LIBRARY_PARTS:
        if part in name:
            found.extend(lib for lib in libs if lib not in found)
    return found


def library_origin(name: str) -> str | None:
    """The folder of an installed library, or None. Found without an import; a
    half-copied folder is a namespace package without an origin and counts as absent."""
    top = LIBRARY_PROBES.get(name, name).split(".")[0]
    try:
        spec = _importlib_util.find_spec(top)
    except (ImportError, ValueError):
        return None
    if spec is None or not spec.origin:
        return None
    return spec.origin.split("/model_libraries/")[-1].rsplit("/", 1)[0]


def check_model_libraries(task_id: str, models: list[dict]) -> None:
    """Print each library the forwarded models need, with version and folder, and stop
    before any data is read when one is not installed."""
    needs: dict[str, list[str]] = {}
    for m in models:
        for lib in model_libraries(m):
            needs.setdefault(lib, []).append(m["model_name"])
    missing = []
    for lib, names in needs.items():
        origin = library_origin(lib)
        if origin is None:
            missing.append(lib)
            print(f"MISS {lib}: for {names}")
        else:
            print(
                f"OK   {lib}: {library_version(lib) or '-'} from {origin} for {names}"
            )
    if missing:
        raise RuntimeError(
            f"{task_id}: libraries missing for the forwarded models: {missing}; "
            "run setup/01_model_libraries"
        )


def table_rows(table: str, ctx: EvalContext, *, smoke: bool | None = None) -> list:
    """The rows of one task from a model table; an empty list while the table does
    not exist yet. The tables of the training are read once per session, because the
    evaluation, the approval and the registry never write them."""
    task_id = getattr(ctx, "selection_task_id", ctx.task_id)
    if table in TRAINING_TABLES:
        by_task = _skip_read(
            ("rows", table, ctx.ecosystem), lambda: _rows_by_task(table, ctx.ecosystem)
        )
        rows = by_task.get(task_id, [])
        return rows if smoke is None else [r for r in rows if r["smoke"] == smoke]
    if not spark.catalog.tableExists(model_fqn(table, ctx.ecosystem)):
        return []
    df = read_model(table, ecosystem=ctx.ecosystem).filter(F.col("task_id") == task_id)
    if smoke is not None:
        df = df.filter(F.col("smoke") == smoke)
    return [r.asDict() for r in df.collect()]


TRAINING_TABLES = ("candidate_selection", "candidate_results")


def _rows_by_task(table: str, ecosystem: str) -> dict:
    """Every row of a model table, grouped by task."""
    if not spark.catalog.tableExists(model_fqn(table, ecosystem)):
        return {}
    by_task: dict = {}
    for r in read_model(table, ecosystem=ecosystem).collect():
        by_task.setdefault(r["task_id"], []).append(r.asDict())
    return by_task


def _selection_rows(ctx: EvalContext) -> list[dict]:
    sel = table_rows("candidate_selection", ctx)
    if not sel:
        raise RuntimeError(f"{ctx.task_id}: no models forwarded by the selection")
    wrong = [
        s["model_name"]
        for s in sel
        if int(s["frozen_delta_version"]) != ctx.frozen_version
    ]
    if wrong:
        raise RuntimeError(f"{ctx.task_id}: selected at another version: {wrong}")
    return sel


def forwarded_models(ctx: EvalContext) -> list[dict]:
    """The selected models of the task (baseline first), each with its stored run id
    and recorded validation metrics, plus any other baseline kept for its metrics."""
    sel = _selection_rows(ctx)
    rows = [
        r
        for r in table_rows("candidate_results", ctx, smoke=False)
        if r["status"] == "ok"
    ]
    by: dict = {}
    for r in rows:
        d = by.setdefault(
            r["model_name"],
            {
                "model_name": r["model_name"],
                "family": r["family"],
                "stage": r["stage"],
                "mlflow_run_id": r["mlflow_run_id"],
                "params": r["params"],
                "validation": {},
            },
        )
        if r["metric"] and r["value"] is not None:
            d["validation"][r["metric"]] = r["value"]
    rank = {s["model_name"]: int(s["rank"]) for s in sel}
    missing = [n for n in rank if n not in by]
    if missing:
        raise RuntimeError(f"{ctx.task_id}: forwarded without a result: {missing}")
    out = []
    for name, d in by.items():
        if name in rank:
            d["rank"] = rank[name]
        elif d["stage"] == "baseline":
            d["rank"] = 99
        else:
            continue
        out.append(d)
    return sorted(out, key=lambda d: (d["rank"], d["model_name"]))


def row_fraction_of(models) -> float:
    """The row fraction the validation frame was built with (recorded in params)."""
    for m in models:
        found = _re.search(r"'row_fraction': ([0-9.]+)", m.get("params") or "")
        if found:
            return float(found.group(1))
    return 1.0


# COMMAND ----------

# DBTITLE 1,Grouped and blocked resampling


def block_labels(frame, rule: dict) -> np.ndarray:
    """Block label per row: a calendar month, a stored group, or the row itself."""
    col = rule.get("col")
    if rule["by"] == "month" and col in frame.columns:
        t = pd.to_datetime(frame[col], errors="coerce")
        return t.dt.strftime("%Y-%m").fillna("none").to_numpy(dtype=object)
    if rule["by"] == "group" and col in frame.columns:
        if pd.api.types.is_integer_dtype(frame[col]):
            return frame[col].to_numpy()
        return frame[col].astype(str).to_numpy(dtype=object)
    return np.arange(len(frame)).astype(str).astype(object)


class BlockSampler:
    """Draws whole blocks with replacement and returns the row positions. Above
    max_rows a seeded subset of blocks is used and the figures say so."""

    def __init__(self, labels, max_rows: int, seed: int):
        if not isinstance(labels, np.ndarray):
            labels = np.asarray(labels, dtype=object)
        codes, uniques = pd.factorize(labels)
        n = len(codes)
        self.order = np.argsort(codes, kind="stable")
        self.counts = np.bincount(codes, minlength=len(uniques))
        self.starts = np.cumsum(self.counts) - self.counts
        ids = np.arange(len(uniques))
        if n > max_rows and len(uniques) > 1:
            keep = np.random.default_rng(seed).random(len(uniques)) < max_rows / n
            if keep.sum() >= 2:
                ids = np.flatnonzero(keep)
        self.ids = ids
        self.rows_total = int(n)
        self.rows_used = int(self.counts[ids].sum())
        self.n_blocks = len(ids)

    def draw(self, rng) -> np.ndarray:
        pick = self.ids[rng.integers(0, len(self.ids), len(self.ids))]
        lens = self.counts[pick]
        offsets = np.cumsum(lens) - lens
        pos = (
            np.arange(int(lens.sum()))
            - np.repeat(offsets, lens)
            + np.repeat(self.starts[pick], lens)
        )
        return self.order[pos]


def bootstrap_interval(stat_fn, resamples: int, seed: int):
    """(2.5th, 97.5th percentile, valid resamples) of stat_fn(rng)."""
    rng = np.random.default_rng(seed)
    vals = np.array([stat_fn(rng) for _ in range(resamples)], dtype="float64")
    vals = vals[np.isfinite(vals)]
    if len(vals) < max(10, resamples // 2):
        return float("nan"), float("nan"), len(vals)
    low, high = np.percentile(vals, [2.5, 97.5])
    return float(low), float(high), len(vals)


def orient_skill(model_value, base_value, higher: bool) -> float:
    """Positive means better than the baseline: the difference for scores where
    higher is better, the relative error reduction otherwise."""
    if model_value is None or base_value is None:
        return float("nan")
    if higher:
        return float(model_value - base_value)
    return skill(float(model_value), float(base_value))


def degradation(test_value, validation_value, higher: bool) -> float:
    """Relative worsening from validation to the evaluated partition; positive
    means worse."""
    if test_value is None or validation_value is None:
        return float("nan")
    t, v = float(test_value), float(validation_value)
    if not (np.isfinite(t) and np.isfinite(v)) or v == 0:
        return float("nan")
    return ((v - t) if higher else (t - v)) / abs(v)


# COMMAND ----------

# DBTITLE 1,Prediction sanity and breakdowns


def prediction_sanity(pred, target) -> dict:
    """Finite share, spread and the share of predictions outside the target range."""
    if pred is None:
        return {}
    p = np.asarray(pred, dtype="float64")
    finite = np.isfinite(p)
    out = {"pred_finite_share": float(finite.mean()) if len(p) else float("nan")}
    if finite.any():
        out["pred_std"] = float(p[finite].std())
    if target is not None and finite.any():
        t = np.asarray(target, dtype="float64")
        t = t[np.isfinite(t)]
        if len(t):
            outside = (p[finite] < t.min()) | (p[finite] > t.max())
            out["pred_outside_range_share"] = float(outside.mean())
    return out


def breakdown(frame, row_stat, name, columns, time_col, min_rows) -> dict:
    """The primary metric by level of each segment column and by calendar month."""
    out: dict = {}
    if row_stat is None or frame is None:
        return out
    groupings = [
        (c, frame[c].astype(str).to_numpy(dtype=object))
        for c in columns
        if c in frame.columns
    ]
    if time_col and time_col in frame.columns:
        month = pd.to_datetime(frame[time_col], errors="coerce").dt.strftime("%Y-%m")
        groupings.append(("month", month.fillna("none").to_numpy(dtype=object)))
    for c, labels in groupings:
        levels = pd.Series(labels).value_counts().head(SEGMENT_MAX_LEVELS).index
        for v in sorted(levels):
            idx = np.flatnonzero(labels == v)
            if len(idx) >= min_rows:
                out[f"{name}__{c}__{v}"] = row_stat(idx)
    return out


# COMMAND ----------

# DBTITLE 1,Scored model and the evaluator base class


class Scored:
    """One model scored on one frame: metrics plus what the checks need."""

    def __init__(self, metrics, n_rows, row_stat=None, pred=None, target=None):
        self.metrics = metrics
        self.n_rows = int(n_rows)
        self.row_stat = row_stat
        self.pred = pred
        self.target = target

    def release(self) -> None:
        self.row_stat = self.pred = self.target = None


class Evaluator:
    """Per-paradigm scoring. A subclass reads and converts its frames in load(),
    inspects the stored models in attach(), and returns Scored from score()."""

    can_reproduce = True
    needs_all_bundles = False
    # a subclass sets this when `_frame` takes the validation fraction
    sample_validation = False

    def __init__(self, ctx: EvalContext, cfg: dict):
        self.ctx, self.cfg = ctx, cfg
        self.spec = cfg["spec"]
        self.frames: dict = {"eval": None, "validation": None}
        self.sampler = None
        self.sample_note = ""
        self.validation_sampled = False
        self.base_name = None
        self.recorded: dict = {}

    def load(self, df_eval, df_validation, validation_fraction: float = 1.0):
        """Convert the evaluated partition and the validation partition with the
        subclass `_frame`."""
        self.frames["eval"] = self._frame(df_eval)
        note_read(
            self.ctx,
            self.frames["eval"],
            self.cfg.get("time_col"),
            self.cfg["blocks"].get("col"),
        )
        if df_validation is not None:
            self.frames["validation"] = (
                self._frame(df_validation, validation_fraction)
                if self.sample_validation
                else self._frame(df_validation)
            )

    def attach(self, bundles: dict, base_name: str) -> None:
        self.base_name = base_name

    @staticmethod
    def name_of(bundle, bundles: dict) -> str:
        return next(n for n, b in bundles.items() if b is bundle)

    def frame(self, part: str):
        return self.frames["eval" if part == "eval" else "validation"]

    def integrity_frames(self) -> tuple:
        """(evaluated frame, validation frame) that the partition checks read."""
        return self.frames["eval"], self.frames["validation"]

    def extra_columns(self, df) -> list:
        """Columns the checks need beyond the model inputs."""
        wanted = [
            self.cfg["blocks"].get("col"),
            self.cfg.get("time_col"),
            "group_key",
            *self.cfg.get("segments", []),
        ]
        return [c for c in wanted if c and c in df.columns]

    def block_sampler(self) -> BlockSampler:
        if self.sampler is None:
            labels = block_labels(self.frames["eval"], self.cfg["blocks"])
            self.sampler = BlockSampler(
                labels,
                self.cfg.get("bootstrap_max_rows", BOOTSTRAP_MAX_ROWS),
                self.ctx.thresholds["bootstrap_seed"],
            )
        return self.sampler

    def can_interval(self, sc: Scored) -> bool:
        return sc.row_stat is not None

    def interval(self, sc: Scored, base: Scored):
        """(low, high, valid resamples, blocks, rows used) of the skill difference
        against the baseline on resampled blocks."""
        sampler = self.block_sampler()
        higher = self.ctx.higher_is_better

        def stat(rng):
            rows = sampler.draw(rng)
            return orient_skill(sc.row_stat(rows), base.row_stat(rows), higher)

        low, high, n = bootstrap_interval(
            stat,
            self.ctx.thresholds["bootstrap_resamples"],
            self.ctx.thresholds["bootstrap_seed"],
        )
        return low, high, n, sampler.n_blocks, sampler.rows_used

    def segments(self, sc: Scored) -> dict:
        return breakdown(
            self.frames["eval"],
            sc.row_stat,
            self.ctx.primary_metric,
            self.cfg.get("segments", []),
            self.cfg.get("time_col"),
            self.ctx.thresholds["min_segment_rows"],
        )


# COMMAND ----------

# DBTITLE 1,Result recording


def start_evaluation(ctx: EvalContext) -> None:
    """Drop this task's earlier rows of the same kind, then note the data read."""
    where = ecosystem_predicate(
        ctx.ecosystem,
        f"task_id = '{ctx.task_id}' AND smoke = {str(ctx.smoke).lower()}",
    )
    spark.sql(
        f"DELETE FROM {model_fqn('evaluation_results', ctx.ecosystem)} WHERE {where}"
    )
    print(f"task {ctx.task_id} on {ctx.partition}, frozen version {ctx.frozen_version}")
    record_task_context(
        ctx, "data_ready", data_notes=_take_notes(), table=EVAL_CONTEXT_TABLE
    )


def record_evaluation(ctx: EvalContext, model, status, metrics, n_rows, detail) -> None:
    now = now_utc()
    base = (
        getattr(ctx, "rows_dataset_id", ctx.dataset_id),
        ctx.task_id,
        model["model_name"],
        model["family"],
        model["stage"],
        ctx.partition,
    )
    tail = (
        None if n_rows is None else int(n_rows),
        status,
        detail[:900] if detail else None,
        int(ctx.frozen_version),
        model["mlflow_run_id"],
        ctx.smoke,
        ctx.rid,
        now,
    )
    items = list(metrics.items()) if status == "ok" else [(None, None)]
    rows = [
        (
            *base,
            m,
            None if v is None else _finite(v),
            None if m is None else _finite(model["validation"].get(m)),
            *tail,
        )
        for m, v in items
    ]
    append_model_rows(
        spark.createDataFrame(rows, MODEL_DDL["evaluation_results"]),
        "evaluation_results",
        ecosystem=ctx.ecosystem,
    )


# COMMAND ----------

# DBTITLE 1,One model: metrics, change from validation, interval, reproduction


def enrich(ctx, evaluator, model, bundle, sc, base_sc, bundles) -> dict:
    """The scored metrics plus the post-training checks of one model."""
    primary, higher = ctx.primary_metric, ctx.higher_is_better
    metrics = dict(sc.metrics)
    value = metrics.get(primary)
    recorded = model["validation"].get(primary)
    metrics["primary_change_relative"] = degradation(value, recorded, higher)
    is_reference = model["model_name"] == evaluator.base_name
    if value is not None and base_sc is not None and not is_reference:
        metrics["skill_primary"] = orient_skill(
            value, base_sc.metrics.get(primary), higher
        )
        if evaluator.can_interval(sc):
            low, high, n, blocks, rows = evaluator.interval(sc, base_sc)
            metrics["skill_primary_ci_low"] = low
            metrics["skill_primary_ci_high"] = high
            metrics["bootstrap_resamples_valid"] = float(n)
            metrics["bootstrap_blocks"] = float(blocks)
            metrics["bootstrap_rows_used"] = float(rows)
    metrics.update(evaluator.segments(sc))
    metrics.update(prediction_sanity(sc.pred, sc.target))
    if (
        evaluator.can_reproduce
        and not getattr(evaluator, "validation_sampled", False)
        and evaluator.frame("validation") is not None
    ):
        again = evaluator.score(bundle, "validation", bundles).metrics.get(primary)
        if again is not None and recorded is not None and np.isfinite(recorded):
            gap = abs(again - recorded) / max(abs(recorded), 1e-12)
            metrics["reproduced_validation_value"] = again
            metrics["reproduction_gap_relative"] = gap
    return metrics


def group_column(held, earlier, rule: dict):
    """The column that names the group of a row in both partitions: `group_key` when
    it holds values, else the block column of the rule (for a calendar split, which
    has no group key, the date). None when neither holds values."""
    for col in dict.fromkeys(("group_key", rule.get("col"))):
        both = col and col in held.columns and col in earlier.columns
        if both and (held[col].notna().any() or earlier[col].notna().any()):
            return col
    return None


def check_partition_integrity(ctx: EvalContext, evaluator: Evaluator) -> None:
    """The evaluated partition lies after validation in time and shares no group
    with it. Skipped in a smoke run, where both are the validation partition."""
    held, earlier = evaluator.integrity_frames()
    if ctx.smoke or held is None or earlier is None:
        return
    time_col = evaluator.cfg.get("time_col")
    if time_col and time_col in held.columns and time_col in earlier.columns:
        first = pd.to_datetime(held[time_col], errors="coerce").min()
        last = pd.to_datetime(earlier[time_col], errors="coerce").max()
        check(
            ctx.component,
            "models",
            "evaluated_partition_after_validation",
            bool(first > last),
            detail=f"evaluated from {first}, validation until {last}",
            rid=ctx.rid,
        )
    rule = evaluator.cfg["blocks"]
    column = group_column(held, earlier, rule) if rule["by"] == "group" else None
    if column:
        shared = set(held[column].drop_duplicates().astype(str)) & set(
            earlier[column].drop_duplicates().astype(str)
        )
        check(
            ctx.component,
            "models",
            "evaluated_partition_shares_no_group",
            not shared,
            detail=f"groups in both partitions: {len(shared)} (by {column})",
            metric_value=float(len(shared)),
            rid=ctx.rid,
        )


def evaluate_task(ctx: EvalContext, evaluator: Evaluator) -> None:
    """Score every forwarded model of the task once and record the results. The
    evaluator has already read its frames."""
    record_task_context(ctx, "started", table=EVAL_CONTEXT_TABLE)
    check_partition_integrity(ctx, evaluator)
    models = forwarded_models(ctx)
    base_name = next(m["model_name"] for m in models if m["rank"] == 0)
    bundles, errors = {}, {}
    resident = {base_name, *RESIDENT_MODELS}

    def fetch(model):
        try:
            bundles[model["model_name"]] = load_bundle(model)
        # the load failure is kept per model and recorded as a failed evaluation
        except Exception as exc:
            if session_was_lost():
                raise
            detail = f"{type(exc).__name__}: {str(exc)[:300]}"
            errors[model["model_name"]] = detail

    for m in models:
        if evaluator.needs_all_bundles or m["model_name"] in resident:
            fetch(m)
    evaluator.recorded = {m["model_name"]: m["validation"] for m in models}
    evaluator.attach(bundles, base_name)
    start_evaluation(ctx)
    scored: dict = {}
    for m in models:
        name = m["model_name"]
        spec = getattr(evaluator, "spec", {})
        limit = 0 if name == base_name else evaluation_limit(spec)
        with candidate_guard(f"{name} {ctx.task_id}", limit):
            if name not in bundles and name not in errors:
                fetch(m)
            if name in errors:
                record_evaluation(ctx, m, "failed", {}, None, errors[name])
                print(f"FAIL {name}: {errors[name]}")
                if name == base_name:
                    raise RuntimeError(
                        f"{ctx.task_id}: the baseline could not be loaded"
                    )
                continue
            try:
                sc = evaluator.score(bundles[name], "eval", bundles)
                scored[name] = sc
                base_sc = scored.get(base_name)
                metrics = enrich(ctx, evaluator, m, bundles[name], sc, base_sc, bundles)
                if name != base_name:
                    sc.release()
                record_evaluation(
                    ctx,
                    m,
                    "ok",
                    metrics,
                    sc.n_rows,
                    f"on {ctx.partition}{evaluator.sample_note}",
                )
                shown = {
                    k: round(v, 4)
                    for k, v in metrics.items()
                    if "__" not in k and _finite(v) is not None
                }
                print(f"OK   {name}: {shown}")
            # a failed model is recorded; only the baseline failure stops the task
            except Exception as exc:
                if session_was_lost():
                    raise
                detail = f"{type(exc).__name__}: {str(exc)[:600]}"
                record_evaluation(ctx, m, "failed", {}, None, detail)
                print(f"FAIL {name}: {detail}")
                if name == base_name:
                    raise
            if not evaluator.needs_all_bundles and name not in resident:
                bundles.pop(name, None)
            _gc.collect()
    ok = base_name in scored
    scored.clear()
    bundles.clear()
    record_task_context(
        ctx,
        "finished",
        detail=finished_detail(ok, ctx.fingerprint()),
        table=EVAL_CONTEXT_TABLE,
    )
    check(
        ctx.component,
        "models",
        "baseline_evaluated",
        ok,
        detail=f"task={ctx.task_id}",
        rid=ctx.rid,
    )


# COMMAND ----------

# DBTITLE 1,Flags raised from the recorded results


def _flag(flags, key, flag, detail, value=None, limit=None) -> None:
    flags.append((*key, flag, detail, value, limit))


def evaluation_flag_rows(results, thresholds: dict) -> list:
    """(task, model, stage, flag, detail, value, threshold) for results a reader
    should look at first. Diagnostic only; nothing here rejects a model."""
    by: dict = {}
    for r in results:
        by.setdefault((r["task_id"], r["model_name"]), []).append(r)
    flags: list = []
    for (task, model), rows in by.items():
        stage = rows[0]["stage"]
        key = (task, model, stage)
        if rows[0]["status"] != "ok":
            _flag(flags, key, "model not evaluated", rows[0]["detail"])
            continue
        v = {
            r["metric"]: r["value"]
            for r in rows
            if r["metric"] and r["value"] is not None
        }
        cut = thresholds["degradation_flag_relative"]
        change = v.get("primary_change_relative")
        if change is not None and change > cut:
            detail = f"primary metric {change:+.1%} worse than on validation"
            name = "validation-to-test degradation above the threshold"
            _flag(flags, key, name, detail, change, cut)
        if stage == "candidate":
            for metric in BOUNDED_PRIMARY_METRICS:
                if is_near_perfect(metric, True, v.get(metric)):
                    detail = f"{metric} = {v[metric]:.4g}"
                    name = "near-perfect score"
                    _flag(flags, key, name, detail, v[metric], NEAR_PERFECT)
        if stage == "candidate" and "skill_primary" in v:
            low, high = v.get("skill_primary_ci_low"), v.get("skill_primary_ci_high")
            if low is None:
                _flag(flags, key, "skill interval not estimable", "too few resamples")
            elif low <= 0:
                detail = f"interval {low:.4g} to {high:.4g}"
                _flag(flags, key, "skill interval includes zero", detail, low, 0.0)
            if v["skill_primary"] <= 0:
                detail = f"skill {v['skill_primary']:.4g}"
                name = "no skill over the baseline"
                _flag(flags, key, name, detail, v["skill_primary"], 0.0)
        blocks = v.get("bootstrap_blocks")
        floor = float(thresholds["min_bootstrap_blocks"])
        if blocks is not None and blocks < floor:
            _flag(flags, key, "few resampling blocks", f"{blocks:.0f}", blocks, floor)
        finite = v.get("pred_finite_share")
        if finite is not None and finite < 1.0:
            detail = f"finite share {finite:.4g}"
            _flag(flags, key, "non-finite predictions", detail, finite, 1.0)
        if stage == "candidate" and v.get("pred_std") == 0.0:
            _flag(flags, key, "constant predictions", "prediction spread is zero")
        outside = v.get("pred_outside_range_share")
        limit = thresholds["prediction_range_share_flag"]
        if outside is not None and outside > limit:
            name = "predictions outside the target range"
            _flag(flags, key, name, f"share {outside:.4g}", outside, limit)
        gap = v.get("reproduction_gap_relative")
        tol = thresholds["reproduction_tolerance_relative"]
        if gap is not None and gap > tol:
            name = "stored model does not reproduce its validation result"
            _flag(flags, key, name, f"relative gap {gap:.3g}", gap, tol)
    return flags


def flag_dicts(rows) -> list:
    """Flag tuples as the dicts the findings text expects."""
    names = ("task_id", "model_name", "stage", "flag", "detail", "value", "threshold")
    return [dict(zip(names, row, strict=True)) for row in rows]


# COMMAND ----------

# DBTITLE 1,Findings markdown (pure text, no Spark)


def _task_models(results, task_id):
    models: dict = {}
    for r in results:
        if r["task_id"] == task_id:
            models.setdefault(r["model_name"], []).append(r)
    return models


def _read_lines(notes) -> list:
    lines = []
    for n in notes:
        if "read" in n:
            shown = ", ".join(f"{k} {v}" for k, v in n["read"].items())
            lines.append(f"- read: {shown}")
        elif "rows" in n:
            lines.append(
                f"- frame: {n['rows']} rows x {n.get('columns')} columns, sample "
                f"fraction {n.get('sample_fraction')}, highest null rates "
                f"{n.get('highest_null_rates') or 'none'}"
            )
    return lines


def _model_row(model, rs, primary):
    v = {r["metric"]: r for r in rs if r["metric"]}

    def pick(name, field="value"):
        return _number(v[name][field]) if name in v else ""

    return (
        model,
        rs[0]["stage"],
        rs[0]["status"],
        pick(primary, "validation_value"),
        pick(primary),
        pick("primary_change_relative"),
        pick("skill_primary"),
        pick("skill_primary_ci_low"),
        pick("skill_primary_ci_high"),
        rs[0]["detail"] if rs[0]["status"] != "ok" else "",
    )


def _task_section(t, models, reads) -> list:
    first = next(iter(models.values()))[0]
    out = [
        f"## {t['task_id']}",
        "",
        (
            f"_dataset `{t['dataset_id']}`, frozen version "
            f"{first['frozen_delta_version']}, partition `{first['partition']}`, "
            f"primary metric `{t['primary_metric']}` "
            f"({'higher' if t['higher_is_better'] else 'lower'} is better)_"
        ),
        "",
    ]
    for c in reversed(reads.get(t["task_id"], [])):
        if c["status"] == "data_ready" and c.get("data_notes"):
            try:
                lines = _read_lines(_json.loads(c["data_notes"]))
            except ValueError:
                lines = []
            if lines:
                out += ["### data seen", "", *lines, ""]
            break
    order = sorted(models, key=lambda m: (models[m][0]["stage"] != "baseline", m))
    heads = ["model", "stage", "status", "validation", "evaluated", "change"]
    heads += ["skill", "ci low", "ci high", "detail"]
    table = [_model_row(m, models[m], t["primary_metric"]) for m in order]
    out += ["### models", "", markdown_table(heads, table), ""]
    ok = [m for m in order if models[m][0]["status"] == "ok"]
    names = list(
        dict.fromkeys(r["metric"] for m in ok for r in models[m] if r["metric"])
    )
    for title, wanted in (
        ("metrics (evaluated partition)", [n for n in names if "__" not in n]),
        ("breakdowns (evaluated partition)", [n for n in names if "__" in n]),
    ):
        if not (ok and wanted):
            continue
        grid = []
        for name in wanted:
            row = [name]
            for m in ok:
                x = next((r["value"] for r in models[m] if r["metric"] == name), None)
                row.append(_number(x))
            grid.append(row)
        out += [f"### {title}", "", markdown_table(["metric", *ok], grid), ""]
    return out


def _evaluation_reads(context, smoke) -> dict:
    """The run-context rows of this run mode by task, oldest first."""
    reads: dict = {}
    for c in sorted(context, key=lambda c: str(c["recorded_at"])):
        if bool(c["smoke"]) == smoke:
            reads.setdefault(c["task_id"], []).append(c)
    return reads


def _evaluation_run_lines(tasks, reads) -> list:
    """The table of the last run of each task, or the note that none was recorded."""
    run_rows = []
    for t in tasks:
        rs = reads.get(t["task_id"], [])
        if rs:
            last = [c for c in rs if c["run_id"] == rs[-1]["run_id"]]
            run_rows.append(
                (
                    t["task_id"],
                    last[-1]["run_id"],
                    " > ".join(c["status"] for c in last),
                    len({c["run_id"] for c in rs}),
                    _repo_relative(last[-1]["notebook_path"]),
                    str(last[0]["recorded_at"])[:19],
                    str(last[-1]["recorded_at"])[:19],
                )
            )
    if not run_rows:
        return ["_no run context recorded for this mode_", ""]
    heads = ["task", "run id", "steps", "runs", "notebook", "first", "last"]
    return [markdown_table(heads, run_rows), ""]


def _evaluation_flag_lines(flags) -> list:
    flag_rows = [
        (
            f["task_id"],
            f["model_name"],
            f["flag"],
            f["detail"],
            _number(f["value"]),
            _number(f["threshold"]),
        )
        for f in flags
    ]
    if not flag_rows:
        return ["_no flags raised_", ""]
    heads = ["task", "model", "flag", "detail", "value", "threshold"]
    return [markdown_table(heads, flag_rows), ""]


def render_evaluation_findings(
    ecosystem, results, flags, context, checks, spec, *, smoke, stamp
) -> str:
    """One markdown document: settings, run context, flags, check results, then per
    task the validation and evaluated-partition values side by side and every
    metric of every model."""
    tasks = [t for t in (*TASKS, *CHECK_TASKS) if t["ecosystem"] == ecosystem]
    kind = "EVALUATION SMOKE RUN" if smoke else "EVALUATION"
    out = [
        f"# {ecosystem.upper()} {kind} FINDINGS",
        "",
        (
            "_Auto-generated by `databricks/models/evaluate`."
            f"Models are scored as stored. Generated: {stamp}_"
        ),
        "",
        "## settings",
        "",
        markdown_table(
            ["setting", "value", "recorded"],
            [
                (s["spec_key"], s["spec_value"], str(s["recorded_at"])[:19])
                for s in spec
            ],
        ),
        "",
    ]
    summary = []
    for t in tasks:
        models = _task_models(results, t["task_id"])
        n_ok = sum(rs[0]["status"] == "ok" for rs in models.values())
        n_flags = sum(f["task_id"] == t["task_id"] for f in flags)
        summary.append((t["task_id"], len(models), n_ok, len(models) - n_ok, n_flags))
    reads = _evaluation_reads(context, smoke)
    out += [
        "## summary",
        "",
        markdown_table(["task", "models", "evaluated", "failed", "flags"], summary),
        "",
        "## run context",
        "",
        *_evaluation_run_lines(tasks, reads),
        "## flags",
        "",
        *_evaluation_flag_lines(flags),
    ]
    if checks:
        out += _check_result_lines(checks)
    for t in tasks:
        models = _task_models(results, t["task_id"])
        if models:
            out += _task_section(t, models, reads)
        else:
            out += [f"## {t['task_id']}", "", "_no evaluation recorded_", ""]
    return scrub_private("\n".join(out))


# COMMAND ----------

# DBTITLE 1,Scoring on Spark: every row, only the figures reach the driver

# score bins of equal size for the exact average precision and for the interval
SPARK_SCORE_BINS = 2000
SPARK_SCORE_ACCURACY = 10_000
# the columns of the stored table of one scored partition
EV_Y, EV_BASE, EV_TIME = "__y", "__base", "__time"
EV_MONTH, EV_BLOCK, EV_GROUP = "__month", "__block", "__group"
EV_SEGMENT = "__seg_"


def _value(x) -> float:
    """A figure from Spark as a float; a missing figure is nan."""
    return float("nan") if x is None else float(x)


def spark_month(column: str):
    """The calendar month of a date column as text; a missing date is none."""
    return F.coalesce(F.date_format(F.col(column), "yyyy-MM"), F.lit("none"))


def spark_text(column: str):
    """A column as text; a missing value is nan, as in a frame of the driver."""
    return F.coalesce(F.col(column).cast("string"), F.lit("nan"))


def ap_from_ordered_groups(pos, count) -> float:
    """Average precision from groups of rows with the same score, listed from the
    highest score down: each group is one step of the curve. `pos` and `count` hold
    the positive rows and all rows of each group."""
    pos = np.asarray(pos, dtype="float64")
    count = np.asarray(count, dtype="float64")
    n_pos = float(pos.sum())
    if n_pos <= 0 or float(count.sum()) <= 0:
        return float("nan")
    seen = np.cumsum(count)
    return float(np.sum(pos * np.cumsum(pos) / np.where(seen > 0, seen, 1.0)) / n_pos)


def level_keys(counts: dict, limit: int) -> list:
    """The levels a breakdown reports: the `limit` with most rows, in label order."""
    return sorted(sorted(counts, key=lambda k: (-counts[k], k))[:limit])


def bin_matrix(frame: pd.DataFrame, levels: list, n_bins: int):
    """(positive rows, rows) of each level and score bin, the bins from the highest
    score down. `frame` has the columns lv, b (bin of the score), pos and cnt."""
    index = {lv: i for i, lv in enumerate(levels)}
    pos, cnt = np.zeros((len(levels), n_bins)), np.zeros((len(levels), n_bins))
    rows = frame["lv"].map(index).to_numpy(dtype="int64")
    cols = n_bins - 1 - frame["b"].to_numpy(dtype="int64")
    pos[rows, cols] = frame["pos"].to_numpy(dtype="float64")
    cnt[rows, cols] = frame["cnt"].to_numpy(dtype="float64")
    return pos, cnt


def spark_score_edges(table, score, bins: int = SPARK_SCORE_BINS) -> list:
    """Cut points that split the finite scores into `bins` groups of about equal size."""
    probs = [i / bins for i in range(1, bins)]
    cuts = F.percentile_approx(score, probs, SPARK_SCORE_ACCURACY).alias("cuts")
    row = table.filter(spark_finite_of(score)).agg(cuts).first()
    found = sorted({float(v) for v in (row["cuts"] or [])})
    return found or [0.0]


def spark_bucket(sdf: DataFrame, column: str, edges: list, name: str) -> DataFrame:
    """The frame with the score bin of each row: 0 below the first cut point, up to
    the number of cut points for the highest scores."""
    from pyspark.ml.feature import Bucketizer

    splits = [float("-inf"), *edges, float("inf")]
    bucketizer = Bucketizer(
        splits=splits, inputCol=column, outputCol=name, handleInvalid="keep"
    )
    return bucketizer.transform(sdf)


def spark_average_precision(table, score) -> float:
    """Average precision of one score over every row of the stored table, with no row
    in the driver. The rows are split into score bins of equal size; each bin is put in
    order on its own and starts at the counts of the bins above it. Rows with the same
    score stand in an arbitrary order, as in the driver."""
    from pyspark.sql import Window

    rows = table.filter(spark_finite_of(score)).select(
        score.cast("double").alias("s"), (F.col(EV_Y) > 0).cast("int").alias("h")
    )
    head = rows.agg(
        F.count(F.lit(1)).alias("n"),
        F.sum("h").alias("pos"),
        F.min("s").alias("lo"),
        F.max("s").alias("hi"),
    ).first()
    n, n_pos = int(head["n"] or 0), int(head["pos"] or 0)
    if not n or not n_pos:
        return float("nan")
    if head["lo"] == head["hi"]:
        return n_pos / n
    binned = spark_bucket(rows, "s", spark_score_edges(rows, F.col("s")), "b")
    sums = binned.groupBy("b").agg(
        F.sum("h").alias("pos"), F.count(F.lit(1)).alias("cnt")
    )
    sums = sums.toPandas().sort_values("b", ascending=False)
    above = sums[["pos", "cnt"]].cumsum() - sums[["pos", "cnt"]]
    starts = pd.DataFrame(
        {
            "b": sums["b"].to_numpy(dtype="float64"),
            "pos_above": above["pos"].to_numpy(dtype="float64"),
            "cnt_above": above["cnt"].to_numpy(dtype="float64"),
        }
    )
    order = (
        Window.partitionBy("b")
        .orderBy(F.col("s").desc())
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    joined = binned.join(F.broadcast(spark.createDataFrame(starts)), "b")
    step = joined.select(
        "h",
        (F.col("pos_above") + F.sum("h").over(order)).alias("tp"),
        (F.col("cnt_above") + F.count(F.lit(1)).over(order)).alias("seen"),
    )
    total = step.agg(F.sum(F.col("h") * F.col("tp") / F.col("seen")).alias("t")).first()
    return float(total["t"]) / n_pos


def spark_regression_figures(table, value, y_range=None) -> dict:
    """The figures of one prediction column over every row where it is finite:
    `regression_metrics` and, with the range of the target, `prediction_sanity`."""
    y, ok = F.col(EV_Y), spark_finite_of(value)
    err = value - y
    aggs = [
        F.count(F.lit(1)).alias("rows"),
        F.sum(ok.cast("int")).alias("ok"),
        F.avg(F.when(ok, F.abs(err))).alias("mae"),
        F.sqrt(F.avg(F.when(ok, err * err))).alias("rmse"),
        F.avg(F.when(ok, err)).alias("mean_error"),
        F.avg(F.when(ok, F.abs(y))).alias("scale"),
        F.stddev_pop(F.when(ok, y)).alias("y_std"),
        F.stddev_pop(F.when(ok, value)).alias("p_std"),
    ]
    if y_range is not None:
        outside = ok & ((value < F.lit(y_range[0])) | (value > F.lit(y_range[1])))
        aggs.append(F.sum(outside.cast("int")).alias("outside"))
    row = table.agg(*aggs).first()
    n_ok = int(row["ok"] or 0)
    out = {"mae": _value(row["mae"]), "rmse": _value(row["rmse"])}
    if n_ok:
        out["mean_error"] = _value(row["mean_error"])
        if row["scale"] > 0:
            out["mean_error_relative"] = out["mean_error"] / _value(row["scale"])
        if row["y_std"] > 0:
            out["pred_std_ratio"] = _value(row["p_std"]) / _value(row["y_std"])
    sanity = {"pred_finite_share": n_ok / row["rows"] if row["rows"] else float("nan")}
    if n_ok:
        sanity["pred_std"] = _value(row["p_std"])
        if y_range is not None:
            sanity["pred_outside_range_share"] = int(row["outside"] or 0) / n_ok
    return {"metrics": out, "sanity": sanity}


def spark_class_figures(table, value) -> dict:
    """The figures of one score column over every row where it is finite:
    `classification_metrics` and `prediction_sanity`, with the exact average
    precision."""
    y, ok = F.col(EV_Y), spark_finite_of(value)
    eps = 1e-15
    q = F.least(F.greatest(value, F.lit(eps)), F.lit(1 - eps))
    loss = -(y * F.log(q) + (F.lit(1.0) - y) * F.log(F.lit(1.0) - q))
    bins = 10
    scaled = F.greatest(F.least(value, F.lit(1.0)), F.lit(0.0)) * F.lit(bins)
    slot = F.least(F.floor(scaled), F.lit(bins - 1))
    aggs = [
        F.count(F.lit(1)).alias("rows"),
        F.sum(ok.cast("int")).alias("ok"),
        F.avg(F.when(ok, y)).alias("base_rate"),
        F.avg(F.when(ok, loss)).alias("log_loss"),
        F.avg(F.when(ok, value)).alias("pred_mean"),
        F.avg(F.when(ok, (value >= 0.5).cast("double"))).alias("positive_share"),
        F.stddev_pop(F.when(ok, value)).alias("p_std"),
    ]
    for b in range(bins):
        hit = ok & (slot == b)
        aggs += [
            F.sum(F.when(hit, y)).alias(f"y{b}"),
            F.sum(F.when(hit, value)).alias(f"p{b}"),
        ]
    row = table.agg(*aggs).first()
    n_ok = int(row["ok"] or 0)
    metrics = {
        "pr_auc": spark_average_precision(table, value),
        "log_loss": _value(row["log_loss"]),
        "calibration_error": float("nan"),
        "base_rate": _value(row["base_rate"]),
        "pred_mean": _value(row["pred_mean"]),
        "pred_positive_share": _value(row["positive_share"]),
    }
    if n_ok:
        gaps = [abs((row[f"y{b}"] or 0.0) - (row[f"p{b}"] or 0.0)) for b in range(bins)]
        metrics["calibration_error"] = float(sum(gaps) / n_ok)
    rate = metrics["base_rate"]
    metrics["pr_auc_lift"] = (
        metrics["pr_auc"] / rate if rate and np.isfinite(rate) else float("nan")
    )
    sanity = {"pred_finite_share": n_ok / row["rows"] if row["rows"] else float("nan")}
    if n_ok:
        sanity["pred_std"] = _value(row["p_std"])
    return {"metrics": metrics, "sanity": sanity}


def spark_level_errors(table, values: dict, level: str) -> pd.DataFrame:
    """Rows of each level, and for each prediction column in `values` the rows where it
    is finite and their summed absolute error (columns n_<name> and s_<name>). A row
    without a level forms the level nan."""
    aggs = [F.count(F.lit(1)).alias("rows")]
    for name, value in values.items():
        ok = spark_finite_of(value)
        aggs.append(F.sum(ok.cast("int")).alias(f"n_{name}"))
        aggs.append(F.sum(F.when(ok, F.abs(value - F.col(EV_Y)))).alias(f"s_{name}"))
    out = table.groupBy(spark_text(level).alias("lv")).agg(*aggs).toPandas()
    return out.sort_values("lv").reset_index(drop=True).fillna(0.0)


def spark_level_bins(table, value, edges: list, level: str) -> pd.DataFrame:
    """Positive rows and rows of each level and score bin (columns lv, b, pos, cnt). A
    row without a level forms the level nan."""
    rows = table.filter(spark_finite_of(value)).select(
        spark_text(level).alias("lv"),
        value.cast("double").alias("s"),
        (F.col(EV_Y) > 0).cast("int").alias("h"),
    )
    binned = spark_bucket(rows, "s", edges, "b")
    sums = binned.groupBy("lv", "b").agg(
        F.sum("h").alias("pos"), F.count(F.lit(1)).alias("cnt")
    )
    return sums.toPandas()


class SparkPartition:
    """One partition scored on Spark: the stored table of its rows and scores, the
    column that holds the block of a row, and the figures read once from it."""

    def __init__(self, table, block: str, figures: dict):
        self.table = table
        self.block = block
        self.rows = figures["rows"]
        self.y_range = figures["y_range"]
        self.time_range = figures["time_range"]
        self.groups = figures["groups"]
        self.checks = figures["frame"]


class SparkScored(Scored):
    """One model scored on a partition on Spark: its figures and the column
    expression that the interval and the breakdowns read again."""

    def __init__(self, metrics, n_rows, name: str, part: str, expr):
        super().__init__(metrics, n_rows)
        self.name, self.part, self.expr = name, part, expr


# COMMAND ----------

# DBTITLE 1,Tabular evaluator


class TabularEvaluator(Evaluator):
    """Regression (point and quantile) and binary classification."""

    sample_validation = True

    def __init__(self, ctx, cfg):
        super().__init__(ctx, cfg)
        task = TASK_BY_ID[getattr(ctx, "spec_task_id", ctx.task_id)]
        self.classification = task["task_type"] == "classification"
        # the forwarded models fitted on Spark; the caller sets them before load()
        self.spark_models: list = []
        self.spark_bundles: dict = {}
        # the partitions scored on Spark and the figures read from them
        self.spark_parts: dict = {}
        self.spark_cache: dict = {}

    def load(self, df_eval, df_validation, validation_fraction: float = 1.0):
        """The frames of the two partitions. With models fitted on Spark, no row
        reaches the driver: the rows and the scores of every model go to one stored
        table for each partition, and the frames hold only the distinct values the
        partition checks read."""
        if not self.spark_models:
            return super().load(df_eval, df_validation, validation_fraction)
        self.spark_bundles = {
            m["model_name"]: load_bundle(m) for m in self.spark_models
        }
        held = self._spark_partition(df_eval, "eval")
        self.spark_parts = {"eval": held}
        self.frames["eval"] = held.checks
        counts = {k: getattr(held, k) for k in ("rows", "time_range", "groups")}
        note_counts(self.ctx, **counts)
        if df_validation is not None:
            earlier = (
                held
                if df_validation is df_eval
                else self._spark_partition(df_validation, "validation")
            )
            self.spark_parts["validation"] = earlier
            self.frames["validation"] = earlier.checks

    def _spark_partition(self, df, label: str) -> SparkPartition:
        """Score every row of the partition with every Spark model in one query and
        store the result: the target, the column of the baseline, the time, the block
        and the segment columns, and the score of each model."""
        rule, time_col = self.cfg["blocks"], self.cfg.get("time_col")
        have = set(df.columns)
        if rule["by"] == "row" or rule["col"] not in have:
            raise RuntimeError(
                f"{self.ctx.task_id}: no all-rows scoring for the resampling {rule}"
            )
        scored = df.filter(spark_finite(self.spec["target"]))
        for bundle in self.spark_bundles.values():
            scored = bundle.scored(scored)
        picks = [F.col(self.spec["target"]).cast("double").alias(EV_Y)]
        base = (self.spec.get("baseline") or {}).get("column")
        if base:
            base = base if base in have else f"{base}_imputed"
            picks.append(F.col(base).cast("double").alias(EV_BASE))
        if time_col in have:
            picks.append(F.col(time_col).alias(EV_TIME))
            picks.append(spark_month(time_col).alias(EV_MONTH))
        if "group_key" in have:
            picks.append(F.col("group_key").cast("string").alias(EV_GROUP))
        block = self._block_column()
        if block == EV_BLOCK and rule["by"] == "month":
            picks.append(spark_month(rule["col"]).alias(EV_BLOCK))
        elif block == EV_BLOCK:
            picks.append(spark_text(rule["col"]).alias(EV_BLOCK))
        for c in self.cfg.get("segments", []):
            if c in have:
                picks.append(spark_text(c).alias(EV_SEGMENT + c))
        for bundle in self.spark_bundles.values():
            picks.append(F.col(bundle.score_column()).cast("double"))
        name = _re.sub(r"[^a-z0-9]+", "_", f"evaluate_{self.ctx.task_id}_{label}")
        table = store_temporary(scored.select(*picks), name.lower())
        return SparkPartition(table, block, self._spark_checks(table, block))

    def _block_column(self) -> str:
        """The stored column that holds the block of a row: the month column when the
        blocks are the months of the time column, the group key when the blocks are
        the group keys, else a column of its own."""
        rule = self.cfg["blocks"]
        if rule["by"] == "month" and rule["col"] == self.cfg.get("time_col"):
            return EV_MONTH
        if rule["by"] == "group" and rule["col"] == "group_key":
            return EV_GROUP
        return EV_BLOCK

    def _spark_checks(self, table, block: str) -> dict:
        """What the partition checks and the read note need from one stored table: the
        rows, the range of the target, the first and last day, the group count, and
        the distinct values of the time, group and block columns."""
        rule, time_col = self.cfg["blocks"], self.cfg.get("time_col")
        have = set(table.columns)
        aggs = [
            F.count(F.lit(1)).alias("rows"),
            F.min(EV_Y).alias("y_min"),
            F.max(EV_Y).alias("y_max"),
        ]
        if EV_TIME in have:
            aggs += [F.min(EV_TIME).alias("t_min"), F.max(EV_TIME).alias("t_max")]
        counted = EV_TIME if rule["col"] == time_col and EV_TIME in have else block
        aggs.append(F.countDistinct(counted).alias("groups"))
        head = table.agg(*aggs).first()
        picks = {}
        if EV_TIME in have:
            picks[time_col] = F.col(EV_TIME)
        if rule["by"] == "group":
            if EV_GROUP in have:
                picks["group_key"] = F.col(EV_GROUP)
            picks.setdefault(rule["col"], F.col(block))
        frame = pd.DataFrame()
        if picks:
            distinct = table.select(*[v.alias(k) for k, v in picks.items()])
            frame = distinct.distinct().toPandas()
        time_range = None
        if EV_TIME in have:
            time_range = (pd.Timestamp(head["t_min"]), pd.Timestamp(head["t_max"]))
        return {
            "rows": int(head["rows"]),
            "y_range": (_value(head["y_min"]), _value(head["y_max"])),
            "time_range": time_range,
            "groups": int(head["groups"]),
            "frame": frame,
        }

    def _columns(self, df, feats) -> list:
        spec = self.spec
        base = spec.get("baseline", {})
        extra = [base.get("column"), base.get("denominator"), *base.get("cols", [])]
        extra += [*spec.get("quantile_cols", []), spec.get("date_col")]
        needed = [spec["target"], "partition", *spec["key_cols"], *extra]
        needed += self.extra_columns(df)
        have = set(df.columns)
        cols: list = []
        for c in [*feats, *needed]:
            for cand in (c, f"{c}_imputed" if c else None):
                if cand and cand in have and cand not in cols:
                    cols.append(cand)
        return cols

    def _frame(self, df, fraction: float = 1.0):
        # `fraction` is kept for the callers: every row is read
        spec = self.spec
        feats = resolve_features(
            self.ctx,
            df.columns,
            id_features=[*spec.get("id_features", ()), *spec.get("extra_features", ())],
            drop=spec.get("drop", ()),
        )
        pdf, _ = to_training_frame(
            df, key_cols=spec["key_cols"], columns=self._columns(df, feats)
        )
        y = pd.to_numeric(pdf[spec["target"]], errors="coerce")
        return pdf[np.isfinite(y.to_numpy(dtype="float64"))].reset_index(drop=True)

    def _target(self, frame) -> np.ndarray:
        col = pd.to_numeric(frame[self.spec["target"]], errors="coerce")
        return col.to_numpy(dtype="float64")

    def score(self, bundle, part, bundles):
        if self.spark_parts:
            return self._score_spark(bundle, part, bundles)
        frame = self.frame(part)
        y = self._target(frame)
        price = bool(self.spec.get("price"))
        is_baseline = bundle is bundles.get(self.base_name)
        if self.classification:
            return self._score_class(bundle, frame, y)
        if hasattr(bundle, "taus"):
            return Scored(quantile_metrics(y, bundle.predict(frame)), len(y))
        base_pred = bundles[self.base_name].predict(frame)
        if getattr(bundle, "task", None) == "quantile":
            preds = bundle.predict(frame)
            qbase = bundles.get("empirical_quantiles")
            baseline = qbase.predict(frame) if qbase is not None else None
            metrics = quantile_metrics(y, preds, baseline)
            metrics.update(regression_metrics(y, preds[0.5], base_pred))
            pred = preds[0.5]
        else:
            pred = bundle.predict(frame)
            skill_base = None if is_baseline else base_pred
            metrics = {**regression_metrics(y, pred, skill_base)}
            if price:
                metrics["pinball_q50"] = pinball(y, pred, 0.5)

        def row_stat(idx, y=y, pred=pred):
            return mae(y[idx], pred[idx])

        return Scored(metrics, len(y), row_stat, pred, y)

    def _score_class(self, bundle, frame, y):
        p = np.asarray(bundle.predict(frame), dtype="float64")
        metrics = classification_metrics(y, p)
        base = metrics["base_rate"]
        metrics["pr_auc_lift"] = (
            metrics["pr_auc"] / base if base and np.isfinite(base) else float("nan")
        )

        def row_stat(idx, y=y, p=p):
            return average_precision(y[idx], p[idx])

        return Scored(metrics, len(y), row_stat, p, None)

    def _spark_expr(self, bundle):
        """The prediction of a forwarded model as a column of the stored table: the
        score column of a Spark model, or the baseline as a constant or a column."""
        if hasattr(bundle, "score_column"):
            return F.col(bundle.score_column())
        if isinstance(bundle, BaselineModel) and bundle.kind == "constant":
            return F.lit(float(bundle.state["value"]))
        if isinstance(bundle, BaselineModel) and bundle.kind == "column":
            raw = F.col(EV_BASE)
            fallback = F.lit(float(bundle.state["fallback"]))
            return F.when(spark_finite_of(raw), raw).otherwise(fallback)
        raise RuntimeError(
            f"{self.ctx.task_id}: no all-rows scoring for {type(bundle).__name__}"
        )

    def _score_spark(self, bundle, part, bundles):
        """One model on one partition: every figure comes from Spark queries over the
        stored table, as the driver code computes it from the rows."""
        held = self.spark_parts[part]
        base_bundle = bundles[self.base_name]
        expr = self._spark_expr(bundle)
        if self.classification:
            figures = spark_class_figures(held.table, expr)
        else:
            figures = spark_regression_figures(held.table, expr, held.y_range)
            if bundle is not base_bundle:
                key = ("base_figures", part)
                if key not in self.spark_cache:
                    base = self._spark_expr(base_bundle)
                    self.spark_cache[key] = spark_regression_figures(held.table, base)
                base = self.spark_cache[key]["metrics"]
                figures["metrics"]["skill_mae"] = skill(
                    figures["metrics"]["mae"], base["mae"]
                )
                figures["metrics"]["skill_rmse"] = skill(
                    figures["metrics"]["rmse"], base["rmse"]
                )
        name = self.name_of(bundle, bundles)
        metrics = {**figures["metrics"], **figures["sanity"]}
        return SparkScored(metrics, held.rows, name, part, expr)

    def _spark_edges(self, sc):
        """The score bins of one model on the evaluated partition."""
        key = ("edges", sc.part, sc.name)
        if key not in self.spark_cache:
            table = self.spark_parts[sc.part].table
            self.spark_cache[key] = spark_score_edges(table, sc.expr)
        return self.spark_cache[key]

    def _spark_levels(self, sc, level: str):
        """The figures of one model for each level of a stored column: the rows, the
        summed absolute error and the rows where the prediction is finite for a
        regression, the positive rows and rows of each score bin for a
        classification."""
        key = ("levels", sc.part, sc.name, level)
        if key not in self.spark_cache:
            table = self.spark_parts[sc.part].table
            if self.classification:
                edges = self._spark_edges(sc)
                found = spark_level_bins(table, sc.expr, edges, level)
            else:
                found = spark_level_errors(table, {"m": sc.expr}, level)
            self.spark_cache[key] = found
        return self.spark_cache[key]

    def can_interval(self, sc) -> bool:
        return isinstance(sc, SparkScored) or super().can_interval(sc)

    def interval(self, sc, base):
        """The interval of the skill difference on resampled blocks. On Spark the rows
        of a block are summed once, and the blocks are drawn again in the driver."""
        if not isinstance(sc, SparkScored):
            return super().interval(sc, base)
        level = self.spark_parts[sc.part].block
        higher = self.ctx.higher_is_better
        if self.classification:
            labels, (model_bins, base_bins) = self._block_bins([sc, base], level)
            n_blocks = len(labels)
            rows = float(model_bins[1].sum())

            def stat(rng):
                pick = rng.integers(0, n_blocks, n_blocks)
                got = [
                    ap_from_ordered_groups(bins[0][pick].sum(0), bins[1][pick].sum(0))
                    for bins in (model_bins, base_bins)
                ]
                return orient_skill(got[0], got[1], higher)

        else:
            found = spark_level_errors(
                self.spark_parts[sc.part].table, {"m": sc.expr, "b": base.expr}, level
            )
            n_blocks = len(found)
            rows = float(found["rows"].sum())

            def stat(rng):
                pick = rng.integers(0, n_blocks, n_blocks)
                sums = found.iloc[pick][["n_m", "s_m", "n_b", "s_b"]].sum()
                mae_m = sums["s_m"] / sums["n_m"] if sums["n_m"] else float("nan")
                mae_b = sums["s_b"] / sums["n_b"] if sums["n_b"] else float("nan")
                return orient_skill(mae_m, mae_b, higher)

        low, high, n = bootstrap_interval(
            stat,
            self.ctx.thresholds["bootstrap_resamples"],
            self.ctx.thresholds["bootstrap_seed"],
        )
        return low, high, n, n_blocks, rows

    def _block_bins(self, scored: list, level: str):
        """(blocks, [(positives, rows) per block and score bin] of each model): every
        model on the same block list, a block without a finite score has no rows."""
        found = [self._spark_levels(sc, level) for sc in scored]
        labels = sorted(set().union(*(set(f["lv"]) for f in found)))
        out = []
        for sc, one in zip(scored, found, strict=True):
            n_bins = len(self._spark_edges(sc)) + 1
            out.append(bin_matrix(one, labels, n_bins))
        return labels, out

    def segments(self, sc) -> dict:
        """The primary metric by level of each segment column and by month, from one
        grouped query for each column."""
        if not isinstance(sc, SparkScored):
            return super().segments(sc)
        groupings = [(c, EV_SEGMENT + c) for c in self.cfg.get("segments", [])]
        have = set(self.spark_parts[sc.part].table.columns)
        groupings = [(c, level) for c, level in groupings if level in have]
        if EV_MONTH in have:
            groupings.append(("month", EV_MONTH))
        min_rows = self.ctx.thresholds["min_segment_rows"]
        name = self.ctx.primary_metric
        out: dict = {}
        for column, level in groupings:
            found = self._spark_levels(sc, level)
            if self.classification:
                edges = len(self._spark_edges(sc)) + 1
                labels = sorted(found["lv"].unique())
                pos, cnt = bin_matrix(found, labels, edges)
                rows = dict(zip(labels, cnt.sum(axis=1), strict=True))
                values = {
                    lv: ap_from_ordered_groups(pos[i], cnt[i])
                    for i, lv in enumerate(labels)
                }
            else:
                rows = dict(zip(found["lv"], found["rows"], strict=True))
                with np.errstate(divide="ignore", invalid="ignore"):
                    mae_of = found["s_m"] / found["n_m"].where(found["n_m"] > 0)
                values = dict(zip(found["lv"], mae_of, strict=True))
            for lv in level_keys(rows, SEGMENT_MAX_LEVELS):
                if rows[lv] >= min_rows:
                    out[f"{name}__{column}__{lv}"] = float(values[lv])
        return out


# COMMAND ----------

# DBTITLE 1,Survival evaluator


class SurvivalEvaluator(Evaluator):
    """Concordance, Brier score and calibration at each horizon."""

    def _frame(self, df):
        spec = self.spec
        dcol, ecol = spec["duration_col"], spec["event_col"]
        feats = resolve_features(self.ctx, df.columns, drop=spec.get("drop", ()))
        have = set(df.columns)
        wanted = [*feats, dcol, ecol, spec["group_col"], "partition"]
        wanted += [*spec["key_cols"], *self.extra_columns(df)]
        cols = [c for c in dict.fromkeys(wanted) if c in have]
        pdf, _ = to_training_frame(df, key_cols=spec["key_cols"], columns=cols)
        return pdf[pd.to_numeric(pdf[dcol], errors="coerce") > 0].reset_index(drop=True)

    def score(self, bundle, part, bundles):
        frame = self.frame(part)
        dur = pd.to_numeric(frame[self.spec["duration_col"]]).to_numpy(dtype="float64")
        ev = pd.to_numeric(frame[self.spec["event_col"]]).to_numpy(dtype="float64")
        risk = np.asarray(bundle.risk(frame), dtype="float64")
        metrics = _score(dur, ev, risk, bundle.survival(frame))

        def row_stat(idx, dur=dur, ev=ev, risk=risk):
            return concordance_index(dur[idx], ev[idx], risk[idx])

        return Scored(metrics, len(frame), row_stat, risk, None)


# COMMAND ----------

# DBTITLE 1,Ranking evaluator


class RankingEvaluator(Evaluator):
    """Recall, NDCG and MRR of the true next item, on every row."""

    def _frame(self, df):
        spec = self.spec
        sc, tc = spec["session_col"], spec["step_col"]
        ic, yc = spec["src_col"], spec["truth_col"]
        wanted = [sc, tc, ic, yc, "partition", *self.extra_columns(df)]
        cols = [c for c in dict.fromkeys(wanted) if c in set(df.columns)]
        if not isinstance(self.ctx, MonitorContext):
            return session_rows(df, cols, spec, [ic, yc])
        # a monitoring window is small and keeps the key text of its rows
        pdf, _ = to_training_frame(df, key_cols=[sc], columns=cols)
        pdf = pdf.dropna(subset=[yc, ic]).sort_values([sc, tc])
        return pdf.reset_index(drop=True)

    def score(self, bundle, part, bundles):
        frame = self.frame(part)
        ranks = np.asarray(bundle.ranks(frame), dtype="float64")
        metrics = ranking_metrics(ranks, RANK_KS)

        def row_stat(idx, ranks=ranks):
            r = ranks[idx]
            with np.errstate(divide="ignore", invalid="ignore"):
                gain = np.where(r <= 10, 1.0 / np.log2(r + 1.0), 0.0)
            return float(np.mean(gain))

        return Scored(metrics, len(frame), row_stat, None, None)


# COMMAND ----------

# DBTITLE 1,Anomaly evaluator


class AnomalyEvaluator(Evaluator):
    """Precision, recall and flag rate on injected anomalies. The injection is drawn
    again, so the validation result cannot be reproduced."""

    can_reproduce = False

    def _frame(self, df):
        spec = self.spec
        sc, tc, yc = spec["series_cols"], spec["time_col"], spec["target"]
        feats = resolve_features(self.ctx, df.columns, drop=spec.get("drop", ()))
        seasonal = [*sc, "hour_of_day", "day_of_week"]
        wanted = [*feats, *seasonal, tc, yc, "partition", *spec["key_cols"]]
        wanted += self.extra_columns(df)
        cols = [c for c in dict.fromkeys(wanted) if c in set(df.columns)]
        pdf, _ = to_training_frame(df, key_cols=spec["key_cols"], columns=cols)
        return pdf.dropna(subset=[yc]).sort_values([*sc, tc]).reset_index(drop=True)

    def _train_spread(self):
        """Per-series and overall spread of the target on the training rows."""
        sc, yc = self.spec["series_cols"], self.spec["target"]
        train = read_partitions(self.ctx, ("train",)).filter(F.col(yc).isNotNull())
        per = train.groupBy(*sc).agg(F.stddev(yc).alias("sd")).collect()
        overall = train.agg(F.stddev(yc).alias("sd")).first()["sd"]
        return pd.DataFrame([r.asDict() for r in per]), float(overall)

    def load(self, df_eval, df_validation, validation_fraction: float = 1.0):
        spec = self.spec
        sc, yc = spec["series_cols"], spec["target"]
        frame = self._frame(df_eval)
        self.frames["eval"] = frame
        note_read(self.ctx, frame, spec["time_col"], self.cfg["blocks"].get("col"))
        lengths, weights, kinds, magnitudes = read_injection_spec(
            self.ctx.ecosystem, self.ctx.dataset_id
        )
        sd_train, overall = self._train_spread()
        group_index = frame.groupby(sc).ngroup().to_numpy()
        keys = frame.assign(_g=group_index).drop_duplicates("_g").sort_values("_g")[sc]
        sd_by_group = (
            keys.merge(sd_train, on=sc, how="left")["sd"]
            .fillna(overall)
            .to_numpy(dtype="float64")
        )
        values, self.injected = inject_anomalies(
            frame[yc].to_numpy(dtype="float64"),
            group_index,
            sd_by_group,
            lengths,
            weights,
            kinds,
            magnitudes,
            INJECT_RATE,
            self.ctx.thresholds["injection_seed"],
        )
        self.injected_frame = frame.copy()
        self.injected_frame[yc] = values

    def score(self, bundle, part, bundles):
        name = self.name_of(bundle, bundles)
        threshold = float(self.recorded[name]["threshold"])
        s_inj = np.asarray(bundle.score(self.injected_frame), dtype="float64")
        s_orig = np.asarray(bundle.score(self.frames["eval"]), dtype="float64")
        injected = self.injected
        metrics = detection_metrics(
            injected, s_inj > threshold, float(np.mean(s_orig > threshold))
        )
        metrics["pr_auc"] = average_precision(injected, s_inj)
        metrics["threshold"] = threshold
        metrics["injected_rows"] = float(injected.sum())

        def row_stat(idx, injected=injected, s_inj=s_inj):
            return average_precision(injected[idx], s_inj[idx])

        return Scored(metrics, len(s_orig), row_stat, s_inj, None)


# COMMAND ----------

# DBTITLE 1,Absolute error that keeps the missing values


def abs_error_full(variable, circular, truth, pred):
    """Absolute error per event step, circular where the variable is an angle; a
    missing value stays missing so the rows keep their series."""
    err = np.abs(np.asarray(truth, dtype="float64") - np.asarray(pred, dtype="float64"))
    if variable in circular:
        err = np.minimum(err, CIRCULAR_DEGREES - err)
    return err


# COMMAND ----------

# DBTITLE 1,Event cap settings for a slow reconstruction model

# MOMENT reads one 512-value window per mask event, about 0.2 to 0.5 s on a CPU, so a
# task that forwards it scores the first events of each variable, for every model
SLOW_RECON_MODELS = ("moment_zero_shot",)
SLOW_RECON_EVENTS_PER_VARIABLE = 500

# COMMAND ----------

# DBTITLE 1,Event cap functions


def recon_event_cap(models):
    """Events per variable when a slow reconstruction model is forwarded, else None."""
    names = {m.get("model_name") for m in models}
    return SLOW_RECON_EVENTS_PER_VARIABLE if names & set(SLOW_RECON_MODELS) else None


def cap_events(events: dict, cap) -> tuple:
    """(events, kept, drawn, digest). The draw is random, so the first `cap` events of
    a variable are a random subset, and a larger cap keeps them."""
    drawn = sum(len(v) for v in events.values())
    if not cap:
        return events, drawn, drawn, ""
    out = {j: list(v[:cap]) for j, v in events.items()}
    text = repr(sorted((j, tuple(v)) for j, v in out.items()))
    digest = _hashlib.sha256(text.encode()).hexdigest()[:8]
    return out, sum(len(v) for v in out.values()), drawn, digest


# COMMAND ----------

# DBTITLE 1,Reconstruction evaluator


class ReconstructionEvaluator(Evaluator):
    """Masked-value error per variable and the skill over the causal baseline. The
    events are drawn again, so the validation result cannot be reproduced."""

    can_reproduce = False
    event_cap = None

    def _series(self, df, cfg):
        d = df
        if cfg.get("filter_col"):
            d = d.filter(F.col(cfg["filter_col"]) == cfg["filter_value"])
        cols = [cfg["id_col"], cfg["ts_col"], *cfg["variables"], "partition"]
        keys = [cfg["id_col"], cfg["ts_col"]]
        pdf, _ = to_training_frame(d, key_cols=keys, columns=cols)
        return build_series_set(
            cfg["name"],
            pdf,
            cfg["id_col"],
            cfg["ts_col"],
            cfg["variables"],
            cfg["freq"],
            cfg["period"],
            cfg.get("circular", ()),
        )

    def load(self, df_eval, df_validation, validation_fraction: float = 1.0):
        set_utc_session()
        lengths, weights, self.held = read_mask_spec(
            self.ctx.ecosystem, self.ctx.dataset_id
        )
        rng = np.random.default_rng(self.ctx.thresholds["reconstruction_event_seed"])
        self.sets, self.data = [], {}
        kept_total, drawn_total, digests = 0, 0, []
        for cfg in self.spec["sets"]:
            steps = _lengths_in_steps(lengths, cfg["step_hours"])
            sset = self._series(df_eval, cfg)
            lens = [len(a) for a in sset.arrays]
            events = {}
            for j in range(len(cfg["variables"])):
                events[j] = sample_events(
                    rng,
                    steps,
                    weights,
                    lens,
                    np.arange(len(lens)),
                    EVAL_EVENTS_PER_VARIABLE,
                )
            events, kept, drawn, digest = cap_events(events, self.event_cap)
            kept_total, drawn_total = kept_total + kept, drawn_total + drawn
            digests.append(digest)
            for j in events:
                self.data[(cfg["name"], j)] = build_examples(sset, j, events[j])
            self.sets.append((cfg, sset, events))
        total = sum(len(v[1]) for v in self.data.values())
        read = {
            "partition": self.ctx.partition,
            "mask_events": kept_total,
            "of_mask_events": drawn_total,
            "masked_steps": int(total),
        }
        _FRAME_NOTES.append({"read": read})
        if self.event_cap:
            self.sample_note = (
                f" (event sample {kept_total} of {drawn_total}, {self.event_cap} per "
                f"variable, hash {'-'.join(digests)})"
            )
        self.frames["eval"] = pd.DataFrame({"masked_steps": [total]})

    def _predict(self, bundle, cfg, sset, events, j, x):
        name = cfg["name"]
        if isinstance(bundle, dict) and "kinds" in bundle:
            fallback = {j: bundle["fallbacks"][(name, j)]}
            return BaselineReconstructor(bundle["kinds"][name], fallback).predict(j, x)
        if hasattr(bundle, "medians"):
            key = (name, j)
            filled = np.where(np.isnan(x), bundle.medians[key], x) if bundle.fill else x
            return bundle.models[key].predict(filled)
        return bundle[name].predict(sset, events[j], [j] * len(events[j]))

    def score(self, bundle, part, bundles):
        base = bundles[self.base_name]
        out, skills, parts = {}, [], {}
        for cfg, sset, events in self.sets:
            circ = cfg.get("circular", ())
            for j, var in enumerate(cfg["variables"]):
                key = (cfg["name"], j)
                x, truth, sid = self.data[key]
                pred = np.asarray(self._predict(bundle, cfg, sset, events, j, x))
                ref = np.asarray(self._predict(base, cfg, sset, events, j, x))
                err = abs_error_full(var, circ, truth, pred)
                err_ref = abs_error_full(var, circ, truth, ref)
                mae_v, mae_ref = np.nanmean(err), np.nanmean(err_ref)
                label = f"{cfg['name']}__{var}"
                out[f"mae__{label}"] = float(mae_v)
                out[f"skill_mae__{label}"] = skill(float(mae_v), float(mae_ref))
                skills.append(out[f"skill_mae__{label}"])
                if self.held:
                    ids = np.array(sset.ids, dtype=object)[sid]
                    held = np.isin(ids, list(self.held))
                    if held.any():
                        out[f"mae_heldout__{label}"] = float(np.nanmean(err[held]))
                parts[key] = (err, err_ref, sid)
        out["skill_mae_mean"] = float(np.nanmean(skills)) if skills else float("nan")
        sc = Scored(out, sum(len(v[1]) for v in self.data.values()))
        sc.parts = parts
        return sc

    def can_interval(self, sc):
        return hasattr(sc, "parts")

    def interval(self, sc, base):
        """Interval of the mean skill over variables, resampling whole series."""
        seed = self.ctx.thresholds["bootstrap_seed"]
        samplers = {
            key: BlockSampler(sid.astype(str).astype(object), BOOTSTRAP_MAX_ROWS, seed)
            for key, (_, _, sid) in sc.parts.items()
        }

        def stat(rng):
            skills = []
            for key, (err, err_ref, _) in sc.parts.items():
                rows = samplers[key].draw(rng)
                skills.append(skill(np.nanmean(err[rows]), np.nanmean(err_ref[rows])))
            return float(np.nanmean(skills))

        low, high, n = bootstrap_interval(
            stat, self.ctx.thresholds["bootstrap_resamples"], seed
        )
        blocks = min(s.n_blocks for s in samplers.values())
        rows = sum(s.rows_used for s in samplers.values())
        return low, high, n, blocks, rows


# COMMAND ----------

# DBTITLE 1,Pumped storage policy evaluator


class PumpedEvaluator(Evaluator):
    """Numeric action policy: reward under a price-taker assumption, with actions
    clipped to the range logged on the training rows."""

    def _frame(self, df):
        spec = self.spec
        wanted = [*spec["state_cols"], spec["action_col"], spec["reward_col"]]
        wanted += [spec["price_col"], "partition", *spec["key_cols"]]
        wanted += self.extra_columns(df)
        cols = [c for c in dict.fromkeys(wanted) if c in set(df.columns)]
        pdf, _ = to_training_frame(df, key_cols=spec["key_cols"], columns=cols)
        needed = [spec["action_col"], spec["reward_col"], spec["price_col"]]
        return pdf.dropna(subset=needed).reset_index(drop=True)

    def _train_bounds(self):
        spec = self.spec
        keep = F.col(spec["action_col"]).isNotNull()
        keep &= F.col(spec["reward_col"]).isNotNull()
        keep &= F.col(spec["price_col"]).isNotNull()
        row = (
            read_partitions(self.ctx, ("train",))
            .filter(keep)
            .agg(
                F.min(spec["action_col"]).alias("lo"),
                F.max(spec["action_col"]).alias("hi"),
            )
            .first()
        )
        return float(row["lo"]), float(row["hi"])

    def load(self, df_eval, df_validation, validation_fraction: float = 1.0):
        super().load(df_eval, df_validation, validation_fraction)
        self.spec = {**self.spec, "action_bounds": self._train_bounds()}

    def score(self, bundle, part, bundles):
        frame = self.frame(part)
        spec = self.spec
        action = np.asarray(bundle.action(frame), dtype="float64")
        metrics = pumped_metrics(frame, action, spec)
        lo, hi = spec["action_bounds"]
        clipped = np.clip(action, lo, hi)
        logged = frame[spec["action_col"]].to_numpy(dtype="float64")
        price = frame[spec["price_col"]].to_numpy(dtype="float64")
        timing = price * np.sign(clipped) * np.abs(logged)

        def row_stat(idx, timing=timing):
            return float(np.nanmean(timing[idx]))

        return Scored(metrics, len(frame), row_stat, clipped, logged)


# COMMAND ----------

# DBTITLE 1,Categorical action policy evaluator


class ActionEvaluator(Evaluator):
    """Predicted action against the logged action, with the logged reward where the
    policy agrees and disagrees. Covers the redispatch and session policies."""

    def __init__(self, ctx, cfg):
        super().__init__(ctx, cfg)
        self.session = "session_col" in self.spec

    def _frame(self, df):
        spec = self.spec
        feats = resolve_features(
            self.ctx,
            df.columns,
            id_features=spec.get("id_features", ()),
            drop=spec.get("drop", ()),
        )
        ac, rc = spec["action_col"], spec["reward_col"]
        wanted = [*feats, ac, rc, "partition", *self.extra_columns(df)]
        keys = spec["key_cols"]
        if self.session:
            sc, tc = spec["session_col"], spec["step_col"]
            wanted += [sc, tc, spec["prev_col"], "seq_event_type"]
            if not isinstance(self.ctx, MonitorContext):
                return session_rows(df, wanted, spec, [ac, rc])
        # a monitoring window is small and keeps the key text of its rows
        cols = [c for c in dict.fromkeys([*wanted, *keys]) if c in set(df.columns)]
        pdf, _ = to_training_frame(df, key_cols=keys, columns=cols)
        pdf = pdf.dropna(subset=[ac, rc])
        if self.session:
            pdf = pdf.sort_values([sc, tc])
        pdf[ac] = pdf[ac].astype(str)
        return pdf.reset_index(drop=True)

    def score(self, bundle, part, bundles):
        frame = self.frame(part)
        pred = action_text(bundle.action(frame))
        metrics = action_metrics(frame, pred, self.spec)
        logged = action_text(frame[self.spec["action_col"]])
        agree = (logged == pred).astype("float64")

        def row_stat(idx, agree=agree):
            return float(np.mean(agree[idx]))

        return Scored(metrics, len(frame), row_stat, None, None)


# COMMAND ----------

# DBTITLE 1,Multi-class evaluator


class MulticlassEvaluator(Evaluator):
    """Multi-class classification; a class with fewer than the minimum rows stays
    not estimable, as in the candidate record."""

    needs_all_bundles = True

    def _frame(self, df):
        spec = self.spec
        feats = resolve_features(self.ctx, df.columns)
        wanted = [*feats, spec["target"], "partition", "group_key"]
        cols = [c for c in dict.fromkeys(wanted) if c in set(df.columns)]
        pdf, _ = to_training_frame(df, key_cols=spec["key_cols"], columns=cols)
        pdf[spec["target"]] = pdf[spec["target"]].astype(str)
        return pdf.reset_index(drop=True)

    def load(self, df_eval, df_validation, validation_fraction: float = 1.0):
        self.frames["eval"] = self._frame(df_eval)
        if df_validation is not None:
            self.frames["validation"] = self._frame(df_validation)
        note_read(self.ctx, self.frames["eval"], None, "group_key")

    def attach(self, bundles, base_name):
        super().attach(bundles, base_name)
        classes = {c for b in bundles.values() for c in getattr(b, "classes", [])}
        self.labels = sorted(classes)
        if not self.labels:
            self.labels = sorted(self.frames["eval"][self.spec["target"]].unique())

    def score(self, bundle, part, bundles):
        frame = self.frame(part)
        y = frame[self.spec["target"]].to_numpy()
        pred = np.asarray(bundle.predict(frame))
        metrics = multiclass_metrics(y, pred, self.labels)
        labels = self.labels

        def row_stat(idx, y=y, pred=pred):
            yt, yp = y[idx], pred[idx]
            recalls = [
                np.mean(yp[yt == lab] == lab) for lab in labels if (yt == lab).any()
            ]
            return float(np.mean(recalls)) if recalls else float("nan")

        return Scored(metrics, len(frame), row_stat, None, None)


# COMMAND ----------

# DBTITLE 1,Evaluation configuration of every task, from the task file


def eval_config(task_id: str) -> dict:
    """How the evaluated partition is read and scored: the evaluator kind, the
    resampling rule, the segments and the evaluation specification."""
    task = TASK_BY_ID[task_id]
    cfg = dict(task["eval"])
    if isinstance(cfg["blocks"], str):
        cfg["blocks"] = BLOCK_RULES[cfg["blocks"]]
    cfg["spec"] = eval_spec(task_id)
    cfg["history"] = task.get("prepare") == "load_features"
    cfg["events_only"] = task.get("prepare") == "event_days"
    return cfg


EVAL_TASKS = {task_id: eval_config(task_id) for task_id in TASK_BY_ID}
EVALUATOR_NAMES = {
    "tabular": "TabularEvaluator",
    "survival": "SurvivalEvaluator",
    "ranking": "RankingEvaluator",
    "anomaly": "AnomalyEvaluator",
    "reconstruction": "ReconstructionEvaluator",
    "multiclass": "MulticlassEvaluator",
    "pumped": "PumpedEvaluator",
    "action": "ActionEvaluator",
}

# COMMAND ----------

# DBTITLE 1,The frame of one partition, prepared as the candidates were


def task_frame(ctx, partition: str) -> DataFrame:
    """Spark frame of one partition of the task."""
    cfg = getattr(ctx, "config", None) or EVAL_TASKS[ctx.task_id]
    if cfg["history"]:
        kept = tuple(dict.fromkeys((*ALLOWED_PARTITIONS, ctx.partition)))
        df = complete_load_features(read_partitions(ctx, kept), ctx)
        df = df.filter(F.col("partition") == partition)
    else:
        df = read_partitions(ctx, (partition,))
    if cfg["events_only"]:
        df = df.filter(
            F.col("target_any_event") & F.col("target_log_event_energy_mwh").isNotNull()
        )
    if ctx.smoke and cfg["kind"] in ("tabular", "survival", "action", "pumped"):
        df = df.limit(SMOKE_ROWS)
    return df


# COMMAND ----------

# DBTITLE 1,Evaluate one task by id


def evaluate_by_id(task_id: str, rid: str, smoke: bool) -> None:
    """Read the frames of the task, build its evaluator and score the forwarded
    models."""
    ctx = EvalContext(task_id, rid, smoke)
    ctx.config = EVAL_TASKS[task_id]
    run_evaluator(ctx)


class CheckContext(EvalContext):
    """A dataset without train rows. The model of another task scores its held-out
    partition once; the rows go to the evaluation results under the check name."""

    def __init__(self, name: str, rid: str, smoke: bool = False):
        entry = CHECK_ONLY[name]
        super().__init__(entry["scored_by"], rid, smoke)
        self.spec_task_id = entry["scored_by"]
        self.selection_task_id = entry["scored_by"]
        self.rows_dataset_id = entry["dataset_id"]
        self.check_entry = entry
        self.task_id = entry["task_id"]
        self.component = f"models/evaluate/{self.task_id}"


class ReproContext(EvalContext):
    """One task scored on the validation partition."""

    def __init__(self, task_id: str, rid: str):
        super().__init__(task_id, rid, smoke=False)
        self.partition = "validation"
        self.component = f"models/register/{task_id}"


def validation_frame(ctx: ReproContext) -> DataFrame:
    """The validation rows of the task; only the earlier partitions are kept."""
    frame = task_frame(ctx, ctx.partition)
    return frame.filter(F.col("partition").isin(*ALLOWED_PARTITIONS))


def evaluate_check_only(name: str, rid: str, smoke: bool) -> None:
    """Score a check-only dataset with the forwarded models of the task that scores
    it. A disclosure only: the check has no approval."""
    ctx = CheckContext(name, rid, smoke)
    ctx.config = eval_config(ctx.spec_task_id)
    ctx.config["spec"] = {
        **ctx.config["spec"],
        "target": CHECK_ONLY[name]["target"],
        "key_cols": CHECK_ONLY[name]["key_cols"],
    }
    run_evaluator(ctx)


def _evaluation_is_current(ctx) -> bool:
    rows = context_rows(ctx.ecosystem, ctx.task_id, ctx.smoke, EVAL_CONTEXT_TABLE)
    return (
        run_is_current(rows, ctx.frozen_version, ctx.fingerprint())
        and has_ok_baseline("evaluation_results", ctx.ecosystem, ctx.task_id, ctx.smoke)
        and not has_failed_model(
            "evaluation_results", ctx.ecosystem, ctx.task_id, ctx.smoke
        )
    )


def evaluation_is_current(task_id: str, rid: str, smoke: bool) -> bool:
    """True when the task was evaluated earlier on the same partition with the same
    frozen data, forwarded models and settings, its baseline row is still stored and
    no model of it failed. A failed evaluation stores no metric, so it is run again."""
    return _evaluation_is_current(EvalContext(task_id, rid, smoke))


def check_only_is_current(name: str, rid: str, smoke: bool) -> bool:
    """The same test for a check-only dataset."""
    return _evaluation_is_current(CheckContext(name, rid, smoke))


def spark_models_of(models) -> list:
    """The forwarded models that were fitted on Spark."""
    return [m for m in models if m["model_name"] in SPARK_MODEL_NAMES]


def run_evaluator(ctx) -> None:
    cfg = ctx.config
    evaluator = globals()[EVALUATOR_NAMES[cfg["kind"]]](ctx, cfg)
    models = forwarded_models(ctx)
    check_model_libraries(ctx.task_id, models)
    if hasattr(evaluator, "event_cap"):
        evaluator.event_cap = recon_event_cap(models)
    if hasattr(evaluator, "spark_models"):
        evaluator.spark_models = spark_models_of(models)
    try:
        evaluator.load(
            task_frame(ctx, ctx.partition),
            None
            if getattr(ctx, "rows_dataset_id", None)
            else task_frame(ctx, "validation"),
            row_fraction_of(models),
        )
        with buffered_model_rows():
            evaluate_task(ctx, evaluator)
    finally:
        evaluator.frames = {"eval": None, "validation": None}
        evaluator.sampler = None
        del evaluator
        drop_temporary_tables()
        _gc.collect()


# COMMAND ----------

# DBTITLE 1,Decisions and the rule table
APPROVAL_CONTEXT_TABLE = "evaluation_run_context"
DECISIONS = ("approved", "approved_with_conditions", "not_approved", "deferred")
RESTRICTIONS = ("diagnostic_only", "offline_only")
ROLES = ("selected", "runner_up", "baseline_fallback")
APPROVED = ("approved", "approved_with_conditions")
BLOCKING_RULES = ("R03", "R05", "R07", "R15")
DECIDER_ENGINE = "rule_engine"
DECIDER_OWNER = "owner"
# (rule id, class, description, parameter, default value); the knowledge corpus reads this
# table as text, so it holds literal values only
APPROVAL_RULES = (
    (
        "R01",
        "selection",
        (
            "one approved model per task, chosen by the validation rank; "
            "the baseline stays as fallback"
        ),
        "",
        "",
    ),
    ("R02", "conditional", "skill interval includes zero", "", ""),
    (
        "R03",
        "blocking",
        "skill at or below zero, or skill interval wholly below zero",
        "",
        "",
    ),
    (
        "R04",
        "conditional",
        "validation-to-evaluated degradation above the limit",
        "degradation_relative",
        "0.2",
    ),
    (
        "R05",
        "blocking",
        "evidence floor per task and per metric tier",
        "min_rows",
        "30",
    ),
    (
        "R05",
        "blocking",
        "evidence floor per task and per metric tier",
        "min_blocks",
        "5",
    ),
    (
        "R06",
        "restriction",
        "diagnostic use only: no ground truth, or a label that moves with the logging",
        "",
        "",
    ),
    ("R07", "segment", "a segment with negative skill is not approved", "", ""),
    (
        "R08",
        "conditional",
        "80% interval coverage outside the tolerance",
        "coverage_target",
        "0.8",
    ),
    (
        "R08",
        "conditional",
        "80% interval coverage outside the tolerance",
        "coverage_tolerance",
        "0.1",
    ),
    (
        "R09",
        "restriction",
        "offline evidence only (offline reinforcement learning, injected anomalies)",
        "",
        "",
    ),
    (
        "R10",
        "disclosure",
        (
            "held-out partition read in more than one evaluation run; the exact read "
            "count is not recoverable and the card states the minimum number of runs"
        ),
        "",
        "",
    ),
    (
        "R11",
        "conditional",
        "segment with positive skill but no uncertainty interval",
        "",
        "",
    ),
    (
        "R12",
        "conditional",
        (
            "task-specific limits: survival calibration gap, unrecorded held-out "
            "event count and revalidation"
        ),
        "",
        "",
    ),
    (
        "R15",
        "blocking",
        (
            "near-perfect primary metric on validation or held-out: the score points "
            "to a label proxy among the inputs; not approved until the inputs are "
            "checked"
        ),
        "",
        "",
    ),
)
APPROVAL_DEFAULTS = {p: v for _r, _c, _d, p, v in APPROVAL_RULES if p}
DIAGNOSTIC_ONLY_TEXT = next(d for r, _c, d, _p, _v in APPROVAL_RULES if r == "R06")

# COMMAND ----------

# DBTITLE 1,Task-specific settings
DIAGNOSTIC_ONLY_TASKS = ("cart_abandonment.purchase",)
OFFLINE_ONLY_TASKS = ("honda_anomaly.anomaly",)
OFFLINE_ONLY_PARADIGMS = ("offline_rl",)
# prefix of the recorded metric, and how its skill is read
SEGMENT_RULES = {
    "weather_imputation.reconstruction": ("skill", "skill_mae__weather__"),
    "bias.bias": ("mae_vs_baseline", "mae__forecast_scope__"),
    "honda_forecast.increment": ("mae_vs_baseline", "mae__channel__"),
}
TASK_NOTES = {
    "next_item_ga4.next_item": [
        (
            "The only baseline is item popularity; there is no baseline that uses "
            "the items already seen in the session."
        )
    ],
    "cart_abandonment.purchase": [
        (
            "The shop changed how it logs carts during the period, so the share of "
            "cart sessions with a purchase falls from the train to the later "
            "partitions; the score does not show the behaviour of buyers alone."
        )
    ],
}
ENERGY_FIGURES = ("episode_net_abs_policy", "episode_net_abs_logged")

# COMMAND ----------

# DBTITLE 1,Approval settings from the recorded table


def spec_from_rows(rows) -> dict:
    """The typed approval settings; a missing parameter means setup did not run."""
    have = {r["parameter"]: r["parameter_value"] for r in rows if r["parameter"]}
    missing = [k for k in APPROVAL_DEFAULTS if k not in have]
    if missing:
        raise RuntimeError(
            f"approval settings not recorded: {missing}; run setup/02_model_setup"
        )
    return {
        "degradation_relative": float(have["degradation_relative"]),
        "min_rows": int(have["min_rows"]),
        "min_blocks": int(have["min_blocks"]),
        "coverage_target": float(have["coverage_target"]),
        "coverage_tolerance": float(have["coverage_tolerance"]),
    }


# COMMAND ----------

# DBTITLE 1,Recorded metrics of one model


def model_metrics(rows) -> dict:
    """metric -> (held-out value, validation value) for one model's result rows."""
    return {
        r["metric"]: (r["value"], r.get("validation_value"))
        for r in rows
        if r["metric"] and r["value"] is not None
    }


def _val(metrics: dict, name: str):
    pair = metrics.get(name)
    return None if pair is None else pair[0]


def _rule(rule_id, outcome, detail="") -> dict:
    return {"rule": rule_id, "outcome": outcome, "detail": detail}


# COMMAND ----------

# DBTITLE 1,Evidence floor, per task and per metric tier


def evidence_floor(task: dict, rows, metrics: dict, spec: dict) -> list:
    """R05 failures as text: too few rows or blocks, or a tier or class too thin."""
    fails = []
    n = rows[0].get("n_rows") if rows else None
    if n is None or n < spec["min_rows"]:
        fails.append(f"{n} evaluated rows, floor {spec['min_rows']}")
    blocks = _val(metrics, "bootstrap_blocks")
    if blocks is not None and blocks < spec["min_blocks"]:
        fails.append(f"{blocks:.0f} resampling blocks, floor {spec['min_blocks']}")
    for name, (value, _validation) in metrics.items():
        if name.startswith("n_true__") and value < spec["min_rows"]:
            fails.append(f"tier {name[8:]} has {value:.0f} rows")
    rate = _val(metrics, "base_rate")
    if task["task_type"] == "classification" and rate is not None and n:
        positives = rate * n
        if positives < spec["min_rows"]:
            fails.append(f"{positives:.0f} positive rows")
    return fails


# COMMAND ----------

# DBTITLE 1,Near-perfect score


def near_perfect_text(task: dict, metrics: dict) -> str:
    """R15 text when the primary metric is near-perfect on validation or held-out."""
    primary = task["primary_metric"]
    held_out, validation = metrics.get(primary, (None, None))
    shown = [
        f"{where} {value:.4g}"
        for where, value in (("held-out", held_out), ("validation", validation))
        if is_near_perfect(primary, task["higher_is_better"], value)
    ]
    if not shown:
        return ""
    return f"{primary} is near-perfect ({', '.join(shown)}); a label proxy is likely"


# COMMAND ----------

# DBTITLE 1,Segment decisions


def segment_decisions(task_id: str, metrics: dict, base_metrics: dict) -> list:
    """One entry per segment: skill from the recorded values, no interval."""
    rule = SEGMENT_RULES.get(task_id)
    if rule is None:
        return []
    kind, prefix = rule
    out = []
    for name, (value, _validation) in sorted(metrics.items()):
        if not name.startswith(prefix):
            continue
        if kind == "skill":
            skill = value
        else:
            base = _val(base_metrics, name)
            skill = None if not base or base <= 0 else 1.0 - value / base
        if skill is None:
            continue
        negative = skill < 0
        out.append(
            {
                "segment": name[len(prefix) :],
                "skill": float(skill),
                "decision": "not_approved" if negative else "approved_with_conditions",
                "detail": "negative skill" if negative else "no segment interval",
            }
        )
    return out


# COMMAND ----------


# DBTITLE 1,Task conditions
def _survival_conditions(metrics: dict, base_metrics: dict) -> list:
    out = []
    gap = _val(metrics, "calibration_gap_5y")
    base_gap = _val(base_metrics, "calibration_gap_5y")
    if gap is not None and base_gap is not None and gap > base_gap:
        out.append(
            f"5-year calibration gap {gap:.3g} against {base_gap:.3g} for the "
            "baseline; predicted risk is less well calibrated than the baseline"
        )
    out.append(
        "the number of events in the held-out partition was not recorded; the "
        "concordance and Brier scores rest on an unknown number of events"
    )
    out.append(
        "revalidate on a new frozen dataset version, with the held-out event "
        "count recorded, before relying on the risk values"
    )
    return out


TASK_CONDITIONS = {"survival.unit_lifetime": _survival_conditions}


def _positive_segment_condition(segments: list) -> list:
    """Positive skill without a segment interval is not enough for approval."""
    positive = [s for s in segments if s["decision"] != "not_approved"]
    if not positive:
        return []
    shown = ", ".join(f"{s['segment']} ({s['skill']:.3g})" for s in positive)
    return [
        (
            "segments with positive skill but no uncertainty interval, conditional "
            f"until an interval is recorded: {shown}"
        )
    ]


# COMMAND ----------

# DBTITLE 1,One selected model: rules, conditions and decision


def _skill_rules(metrics: dict) -> tuple[list, list]:
    point = _val(metrics, "skill_primary")
    if point is not None and point <= 0:
        text = f"skill {point:.4g}: not better than the baseline"
        return [_rule("R03", "blocking", text)], []
    low = _val(metrics, "skill_primary_ci_low")
    high = _val(metrics, "skill_primary_ci_high")
    if low is None or high is None:
        return [_rule("R02", "condition", "skill interval not recorded")], [
            "skill interval not recorded"
        ]
    if high < 0:
        return [_rule("R03", "blocking", f"interval {low:.4g} to {high:.4g}")], []
    if low <= 0:
        text = f"skill interval {low:.4g} to {high:.4g} includes zero"
        return [_rule("R02", "condition", text)], [text]
    return [], []


def _drift_and_coverage(metrics: dict, spec: dict) -> tuple[list, list]:
    rules, conditions = [], []
    change = _val(metrics, "primary_change_relative")
    if change is not None and change > spec["degradation_relative"]:
        text = (
            f"primary metric {change:+.1%} worse than on validation; revalidate on "
            "newer data before relying on it"
        )
        rules.append(_rule("R04", "condition", text))
        conditions.append(text)
    cover = _val(metrics, "interval_coverage_80")
    if cover is not None and (
        abs(cover - spec["coverage_target"]) > spec["coverage_tolerance"]
    ):
        text = (
            f"80% interval covers {cover:.1%}, target "
            f"{spec['coverage_target']:.0%} plus or minus "
            f"{spec['coverage_tolerance']:.0%}"
        )
        rules.append(_rule("R08", "condition", text))
        conditions.append(text)
    return rules, conditions


def _restriction(task: dict, metrics: dict) -> tuple[str | None, list, list]:
    task_id = task["task_id"]
    if task_id in DIAGNOSTIC_ONLY_TASKS:
        text = DIAGNOSTIC_ONLY_TEXT
        return "diagnostic_only", [_rule("R06", "restriction", text)], [text]
    if task_id in OFFLINE_ONLY_TASKS or task["paradigm"] in OFFLINE_ONLY_PARADIGMS:
        text = "offline evidence only; operational feasibility is not shown"
        energy = [_val(metrics, k) for k in ENERGY_FIGURES]
        conditions = [text]
        if None not in energy:
            conditions.append(
                f"net energy per episode {energy[0]:.4g} for the policy against "
                f"{energy[1]:.4g} in the logged data"
            )
        return "offline_only", [_rule("R09", "restriction", text)], conditions
    return None, [], []


# COMMAND ----------

# DBTITLE 1,Decision of the selected model


def decide_selected(task, rows, base_rows, spec, reads) -> dict:
    """Decision, restriction, rules, conditions, segments and notes of one model."""
    metrics = model_metrics(rows)
    out = {
        "decision": "deferred",
        "restriction": None,
        "rules": [],
        "conditions": [],
        "segments": [],
        "notes": list(TASK_NOTES.get(task["task_id"], [])),
    }
    if reads > 1:
        text = (
            f"the held-out partition was read in at least {reads} evaluation runs; "
            "the exact number of held-out reads is not recoverable; scores unchanged"
        )
        out["rules"].append(_rule("R10", "disclosure", text))
        out["notes"].append(text)
    if not rows or rows[0]["status"] != "ok":
        detail = "not evaluated" if not rows else str(rows[0].get("detail"))
        out["rules"].insert(0, _rule("R05", "blocking", detail))
        return out
    fails = evidence_floor(task, rows, metrics, spec)
    if fails:
        out["rules"].insert(0, _rule("R05", "blocking", "; ".join(fails)))
        return out
    perfect = near_perfect_text(task, metrics)
    if perfect:
        out["rules"].append(_rule("R15", "blocking", perfect))
        out["decision"] = "not_approved"
        return out
    skill_rules, skill_conditions = _skill_rules(metrics)
    out["rules"] += skill_rules
    out["conditions"] += skill_conditions
    if any(r["rule"] == "R03" for r in skill_rules):
        out["decision"] = "not_approved"
        return out
    rules, conditions = _drift_and_coverage(metrics, spec)
    out["rules"] += rules
    out["conditions"] += conditions
    restriction, rules, conditions = _restriction(task, metrics)
    out["restriction"] = restriction
    out["rules"] += rules
    out["conditions"] += conditions
    segments = segment_decisions(
        task["task_id"], metrics, model_metrics(base_rows or [])
    )
    out["segments"] = segments
    excluded = [s["segment"] for s in segments if s["decision"] == "not_approved"]
    if segments and len(excluded) == len(segments):
        out["rules"].append(
            _rule("R07", "blocking", "every segment has negative skill")
        )
        out["decision"] = "not_approved"
        return out
    if excluded:
        text = f"segments not approved: {', '.join(excluded)}"
        out["rules"].append(_rule("R07", "segment", text))
        out["conditions"].append(text)
    positive = _positive_segment_condition(segments)
    out["conditions"] += positive
    out["rules"] += [_rule("R11", "condition", text) for text in positive]
    task_conditions = TASK_CONDITIONS.get(task["task_id"])
    limits = (
        task_conditions(metrics, model_metrics(base_rows or []))
        if task_conditions
        else []
    )
    out["conditions"] += limits
    out["rules"] += [_rule("R12", "condition", text) for text in limits]
    clean = not out["conditions"] and restriction is None
    out["decision"] = "approved" if clean else "approved_with_conditions"
    return out


# COMMAND ----------

# DBTITLE 1,Recommendation for every forwarded model of one task


def _row_for(task, sel, rows, role, decision) -> dict:
    metrics = model_metrics(rows)
    primary = metrics.get(task["primary_metric"], (None, None))
    return {
        "task_id": task["task_id"],
        "dataset_id": task["dataset_id"],
        "model_name": sel["model_name"],
        "role": role,
        "rank": int(sel["rank"]),
        "decision": decision["decision"],
        "restriction": decision["restriction"],
        "rules": decision["rules"],
        "conditions": decision["conditions"],
        "segments": decision["segments"],
        "notes": decision["notes"],
        "primary_metric": task["primary_metric"],
        "validation_value": primary[1],
        "evaluated_value": primary[0],
        "frozen_delta_version": int(sel["frozen_delta_version"]),
        "mlflow_run_id": sel["mlflow_run_id"],
    }


def _baseline_of(task, selection) -> dict:
    """The forwarded baseline: the one named like the registry baseline, else the
    only baseline row (a runner records its baseline under its own name)."""
    bases = [s for s in selection if s["is_baseline"]]
    named = [s for s in bases if s["model_name"] == task["baseline"]]
    if named:
        return named[0]
    if len(bases) == 1:
        return bases[0]
    raise ValueError(
        f"{task['task_id']}: {len(bases)} baseline rows, none named {task['baseline']}"
    )


def recommend_task(task, selection, results, spec, reads) -> list:
    """Rows for the selected candidate, the runner-up and the baseline fallback.
    The selected candidate is the best forwarded candidate by validation rank."""
    by_model: dict = {}
    for r in results:
        by_model.setdefault(r["model_name"], []).append(r)
    cands = sorted(
        (s for s in selection if not s["is_baseline"]), key=lambda s: s["rank"]
    )
    if not cands:
        raise ValueError(f"{task['task_id']}: no forwarded candidate")
    base = _baseline_of(task, selection)
    base_rows = by_model.get(base["model_name"], [])
    probes = {
        s["model_name"]: decide_selected(
            task, by_model.get(s["model_name"], []), base_rows, spec, reads
        )
        for s in cands
    }
    out = []
    for i, sel in enumerate(cands):
        rows = by_model.get(sel["model_name"], [])
        if i == 0:
            out.append(_row_for(task, sel, rows, "selected", probes[sel["model_name"]]))
            continue
        probe = probes[sel["model_name"]]
        note = f"not selected: validation rank {sel['rank']}"
        decision = {
            "decision": "not_approved",
            "restriction": None,
            "rules": [_rule("R01", "selection", note), *probe["rules"]],
            "conditions": [],
            "segments": [],
            "notes": [],
        }
        out.append(_row_for(task, sel, rows, "runner_up", decision))
    fallback = {
        "decision": "approved",
        "restriction": None,
        "rules": [_rule("R01", "selection", "baseline fallback")],
        "conditions": [],
        "segments": [],
        "notes": [],
    }
    out.append(_row_for(task, base, base_rows, "baseline_fallback", fallback))
    return out


# COMMAND ----------

# DBTITLE 1,Rows for the decision table


def to_json(value) -> str:
    return _json.dumps(value, default=str, sort_keys=True)


def approval_tuples(rows, rid, now, decided_by=DECIDER_ENGINE) -> list:
    """model_approval tuples in table order from recommendation rows."""
    return [
        (
            r["task_id"],
            r["dataset_id"],
            r["model_name"],
            r["role"],
            r["rank"],
            r["decision"],
            r["restriction"],
            r["decision"],
            r["restriction"],
            False,
            None,
            to_json(r["rules"]),
            to_json(r["conditions"]),
            to_json(r["segments"]),
            to_json(r["notes"]),
            r["primary_metric"],
            r["validation_value"],
            r["evaluated_value"],
            r["frozen_delta_version"],
            r["mlflow_run_id"],
            decided_by,
            now,
            now,
            rid,
        )
        for r in rows
    ]


# COMMAND ----------

# DBTITLE 1,Small helpers


def _loads(text, default):
    try:
        return _json_text.loads(text) if text else default
    except ValueError:
        return default


_OTHER_ECOSYSTEM_SUFFIX = OTHER_ECOSYSTEM_SUFFIXES


def _bullets(items) -> list:
    return [f"- {_cell(i, 400)}" for i in items] or ["- none"]


def _rule_ids(rules) -> str:
    return ", ".join(sorted({r["rule"] for r in rules})) or "none"


# COMMAND ----------

# DBTITLE 1,Approval findings text


def _approval_rule_lines(spec_rows) -> list:
    return [
        "## rules",
        "",
        markdown_table(
            ["rule", "class", "description", "parameter", "value"],
            [
                (
                    r["rule_id"],
                    r["rule_class"],
                    r["description"],
                    r["parameter"],
                    r["parameter_value"],
                )
                for r in sorted(spec_rows, key=lambda r: (r["rule_id"], r["parameter"]))
            ],
        ),
        "",
    ]


def _approval_decision_lines(rows, chosen) -> list:
    """The summary, the decisions and the overrides of the record."""
    counts: dict = {}
    for r in chosen:
        key = (r["decision"], r["restriction"] or "")
        counts[key] = counts.get(key, 0) + 1
    lines = ["## summary", ""]
    lines.append(
        markdown_table(
            ["decision", "restriction", "tasks"],
            [(d, rs, n) for (d, rs), n in sorted(counts.items())],
        )
    )
    lines += ["", "## decisions", ""]
    lines.append(
        markdown_table(
            [
                "task",
                "model",
                "role",
                "decision",
                "restriction",
                "recommended",
                "overridden",
                "decided by",
                "rules",
            ],
            [
                (
                    r["task_id"],
                    r["model_name"],
                    r["role"],
                    r["decision"],
                    r["restriction"],
                    r["recommended_decision"],
                    r["overridden"],
                    r["decided_by"],
                    _rule_ids(_loads(r["rules"], [])),
                )
                for r in sorted(rows, key=lambda r: (r["task_id"], r["rank"]))
            ],
        )
    )
    overridden = [r for r in rows if r["overridden"]]
    lines += ["", "## overrides", ""]
    lines += [
        f"- {r['task_id']} / {r['model_name']}: {r['recommended_decision']} -> "
        f"{r['decision']}: {_cell(r['override_reason'], 300)}"
        for r in overridden
    ] or ["- none"]
    return lines


def _approval_task_lines(r) -> list:
    """The section of one selected model: rules, conditions, segments, disclosures."""
    lines = ["", f"## {r['task_id']}", ""]
    lines.append(
        f"_model `{r['model_name']}`, decision `{r['decision']}`, restriction "
        f"`{r['restriction'] or 'none'}`, frozen version "
        f"{r['frozen_delta_version']}_"
    )
    lines += ["", "### rules", ""]
    lines.append(
        markdown_table(
            ["rule", "outcome", "detail"],
            [(x["rule"], x["outcome"], x["detail"]) for x in _loads(r["rules"], [])],
        )
    )
    lines += ["", "### conditions", ""] + _bullets(_loads(r["conditions"], []))
    segments = _loads(r["segments"], [])
    if segments:
        lines += ["", "### segments", ""]
        lines.append(
            markdown_table(
                ["segment", "skill", "decision", "detail"],
                [
                    (s["segment"], _number(s["skill"]), s["decision"], s["detail"])
                    for s in segments
                ],
            )
        )
    notes = _loads(r["notes"], [])
    if notes:
        lines += ["", "### disclosures", ""] + _bullets(notes)
    return lines


def render_approval_findings(eco, rows, spec_rows, checks, stamp) -> str:
    """The decision record of one ecosystem as markdown."""
    lines = [
        f"# {eco.upper()} APPROVAL FINDINGS",
        "",
        (
            "_Auto-generated by `databricks/models/approve/03_model_cards`. "
            "The decision belongs to the owner; a row decided by the rule engine "
            f"alone is a recommendation. Generated: {stamp}_"
        ),
        "",
        *_approval_rule_lines(spec_rows),
    ]
    chosen = [r for r in rows if r["role"] == "selected"]
    lines += _approval_decision_lines(rows, chosen)
    for r in sorted(chosen, key=lambda r: r["task_id"]):
        lines += _approval_task_lines(r)
    lines += ["", "## check results", ""]
    lines.append(
        markdown_table(
            ["component", "check", "status", "detail", "recorded"],
            [
                (
                    c["component"],
                    c["metric_name"],
                    c["status"],
                    c["error_detail"],
                    c["recorded_at"],
                )
                for c in sorted(checks, key=lambda c: str(c["recorded_at"]))
                if not c["metric_name"].endswith(_OTHER_ECOSYSTEM_SUFFIX[eco])
            ],
        )
    )
    return scrub_private("\n".join(lines))


# COMMAND ----------

# DBTITLE 1,Card constants
INTERNAL_METRIC_PREFIXES = ("bootstrap_", "pred_", "reproduc")
# libraries a model needs; the run records every installed library
MODEL_LIBRARIES = {
    "logistic": ("sklearn",),
    "gbt_sklearn": ("sklearn",),
    "poisson_gbt_sklearn": ("sklearn",),
    "forecast_residual_sklearn": ("sklearn",),
    "reward_weighted_gbt_sklearn": ("sklearn",),
    "gbt_lightgbm": ("lightgbm",),
    "gbt_cross_variable_lightgbm": ("lightgbm",),
    "quantile_gbt_lightgbm": ("lightgbm",),
    "survival_forest": ("sksurv",),
    "conservative_q": ("torch",),
    "sequence_gru": ("torch",),
    "sequence_transformer": ("torch",),
}
INTENDED_USE = {
    "price_daily.price": "estimates the daily electricity price in EUR per MWh",
    "price_quarter_hour.price": (
        "estimates the quarter-hour electricity price in EUR per MWh"
    ),
    "price_quarter_hour.negative_price": (
        "estimates the probability that a quarter-hour has a negative electricity price"
    ),
    "load.load": "estimates the electricity load in MWh",
    "bias.bias": (
        "estimates the bias of the published generation forecast in MWh, per forecast scope"
    ),
    "zone_generation.generation": ("estimates the generation in MWh of a control zone"),
    "honda_forecast.increment": (
        "estimates the next energy increment of a Honda site channel"
    ),
    "honda_anomaly.anomaly": (
        "scores Honda site energy readings for anomalies; the evidence rests on "
        "injected anomalies"
    ),
    "ccpp.output": (
        "estimates the net electrical output in MW of a combined cycle power plant "
        "from its operating conditions"
    ),
    "capacity_additions.additions": ("estimates the capacity in MW added per period"),
    "redispatch.any_event": (
        "estimates the probability that a redispatch event occurs"
    ),
    "redispatch.event_energy": (
        "estimates the logarithm of the energy of a redispatch event in MWh"
    ),
    "survival.unit_lifetime": (
        "estimates the lifetime in years of a generation unit and its probability "
        "of still being in operation after 1, 3 and 5 years"
    ),
    "weather_imputation.reconstruction": (
        "fills missing weather values, per weather variable"
    ),
    "rl_pumped_storage.policy": (
        "proposes the net pumped-storage action in MWh; evaluated on logged data only"
    ),
    "rl_redispatch.policy": (
        "proposes the direction of a redispatch action; evaluated on logged data only"
    ),
    "session_purchase_ga4.purchase": (
        "estimates the probability that a GA4 session ends in a purchase, from "
        "the first events of the session"
    ),
    "session_purchase_rees46.purchase": (
        "estimates the probability that a REES46 session ends in a purchase, from "
        "the first events of the session"
    ),
    "lapse_ga4.return": "estimates the probability that a GA4 user returns",
    "lapse_rees46.return": "estimates the probability that a REES46 user returns",
    "next_item_ga4.next_item": (
        "ranks products by the probability of being the next product in a GA4 session"
    ),
    "next_item_rees46.next_item": (
        "ranks products by the probability of being the next product in a REES46 session"
    ),
    "rl_session_sequences.policy": (
        "proposes the next event type of a session; evaluated on logged data only"
    ),
    "variant_pathogenicity.pathogenic": (
        "estimates the probability that a variant is pathogenic from its annotation"
    ),
    "variant_high_impact.high_impact": (
        "estimates the probability that a variant has a high predicted impact"
    ),
    "variant_carrier_screening.carrier": (
        "estimates the probability that a variant is a carrier-screening candidate"
    ),
    "variant_actionable_rare.actionable": (
        "estimates the probability that a rare variant is clinically actionable"
    ),
    "structural_variant_disruption.disruption": (
        "estimates the probability that a structural variant disrupts a gene"
    ),
    "gene_pharmacogene.pharmacogene": (
        "estimates the probability that a gene is a pharmacogene"
    ),
    "gene_cancer_role.cancer_role": "predicts the cancer role class of a gene",
    "benchmark_clinvar_vs_benign.label": (
        "separates ClinVar variants from benign variants on a benchmark set"
    ),
    "benchmark_gnomad_balanced.label": (
        "separates pathogenic from population variants on a balanced benchmark set"
    ),
    "benchmark_proteingym_clinical.label": (
        "separates clinically pathogenic from benign missense variants"
    ),
    "benchmark_pathogenic_coding.label": (
        "separates pathogenic from benign coding variants on a benchmark set"
    ),
    "benchmark_maps.label": "scores variants on the MAPS benchmark set",
    "benchmark_causal_eqtl.label": (
        "separates causal from non-causal expression variants on a benchmark set"
    ),
    "price_spike.spike": (
        "estimates the probability that the day-ahead price is above 1.5 times the "
        "median of the previous 90 days"
    ),
    "unit_decommissioning.ended": (
        "estimates the probability that a generation unit is decommissioned in a "
        "calendar year"
    ),
    "cross_border_spread.spread": (
        "estimates the day-ahead price spread to a neighbouring market in EUR per MWh"
    ),
    "price_volatility.volatility": (
        "estimates the price volatility of the next seven days"
    ),
    "solar_storage_buildout.units_added": (
        "estimates the number of solar and storage units commissioned per state and "
        "month"
    ),
    "cart_abandonment.purchase": (
        "estimates the probability that a REES46 session buys after the first cart "
        "event"
    ),
    "session_revenue.revenue": (
        "estimates the revenue of a GA4 session that ends in a purchase"
    ),
    "retail_demand_monthly.volume_change": (
        "estimates the monthly change of the German retail volume"
    ),
    "allele_frequency.frequency": (
        "estimates the log10 of the population allele frequency of a variant"
    ),
    "gtex_expression.expression": (
        "estimates the log expression level of a gene in a tissue"
    ),
    "cancer_type.cohort": "predicts the tumour cohort of a sample",
    "clingen_validity.validity": (
        "estimates the probability that a gene and disease pair has definitive or "
        "strong validity"
    ),
    "depmap_essentiality.essential": (
        "estimates the probability that a gene is essential in a cell line"
    ),
    "dms_effect.damaging": (
        "estimates the probability that a mutant is damaging in a deep mutational scan"
    ),
    "gene_disease_progression.strengthened": (
        "estimates the probability that a gene and disease pair gains evidence from "
        "2021 to 2025"
    ),
    "haploinsufficiency.haploinsufficient": (
        "estimates the probability that a gene is intolerant of loss of function"
    ),
    "mhc_binding.binder": (
        "estimates the probability that a peptide binds an MHC allele"
    ),
    "faers_outcome.severe_outcome": (
        "estimates the probability that a case ends in death or hospitalisation"
    ),
    "trial_termination.terminated": (
        "estimates the probability that a clinical trial ends terminated"
    ),
    "variant_reclassification.pathogenic_next": (
        "estimates the probability that an uncertain variant is pathogenic at the "
        "next snapshot"
    ),
    "email_uplift.purchase": (
        "estimates the probability that a customer buys after a randomised e-mail; "
        "it does not measure the effect of the e-mail"
    ),
    "late_delivery_order.late": (
        "estimates the probability that a marketplace order is delivered after its "
        "estimated delivery date"
    ),
    "train_arrival_delay.delay": (
        "estimates the probability that a train stop arrives six minutes or more late"
    ),
    "parcel_late_completion.late": (
        "estimates the probability that a parcel pickup task is completed after its "
        "time window"
    ),
    "citation_class.top_quarter": (
        "estimates the probability that a work is in the top quarter of the "
        "citations per year of its publication year"
    ),
    "train_arrival_delay.minutes": (
        "estimates the arrival delay of a train stop in minutes when the train "
        "leaves the previous stop"
    ),
    "train_cancellation.canceled": (
        "estimates the probability that the arrival or the departure of a train "
        "stop is canceled"
    ),
    "rail_accident_severity.casualty": (
        "estimates the probability that a reported rail accident kills or injures a"
        " person"
    ),
    "parcel_duration.minutes": (
        "estimates the minutes from the acceptance to the completion of a parcel task"
    ),
    "rail_waybill_revenue.revenue_per_ton": (
        "estimates the freight revenue per ton of a rail waybill in US dollars"
    ),
    "vessel_next_position.east": (
        "estimates the movement of an inland vessel to the east in the next five "
        "minutes"
    ),
    "vessel_next_position.north": (
        "estimates the movement of an inland vessel to the north in the next five "
        "minutes"
    ),
    "germany_state_day.late_share": (
        "estimates the share of late train stops of a German state and day"
    ),
    "germany_state_day.late_share_own_data": (
        "estimates the share of late train stops of a German state and day; it "
        "reads only the train history and the calendar"
    ),
    "germany_state_day.home_units": (
        "estimates the number of home solar and battery units that start in a "
        "German state on a day"
    ),
    "germany_state_day.home_units_own_data": (
        "estimates the number of home solar and battery units that start in a "
        "German state on a day; it reads only the purchase history and the calendar"
    ),
    "germany_state_day.stress_day": (
        "estimates the probability that a German state has many late trains on a "
        "day with a high power price"
    ),
    "germany_state_day.stress_day_own_data": (
        "estimates the probability that a German state has many late trains on a "
        "day with a high power price; it reads only the train history and the "
        "calendar"
    ),
    "us_goods_flow_weekly.change": (
        "estimates the weekly change of the rail carloads of a good or of a barge rate"
    ),
    "us_goods_flow_weekly.change_own_data": (
        "estimates the weekly change of the rail carloads of a good or of a barge "
        "rate; it reads only the flow history and the calendar"
    ),
    "border_trade_monthly.change": (
        "estimates the monthly change of the trade value of a good at a border of "
        "the United States"
    ),
    "border_trade_monthly.change_own_data": (
        "estimates the monthly change of the trade value of a good at a border of "
        "the United States; it reads only the trade history and the calendar"
    ),
    "brazil_state_day.orders": (
        "estimates the number of marketplace orders of a Brazilian state and day"
    ),
    "brazil_state_day.orders_own_data": (
        "estimates the number of marketplace orders of a Brazilian state and day; "
        "it reads only the order history and the calendar"
    ),
    "brazil_state_day.late_share": (
        "estimates the share of the orders of a Brazilian state and day that arrive"
        " late"
    ),
    "brazil_state_day.late_share_own_data": (
        "estimates the share of the orders of a Brazilian state and day that arrive"
        " late; it reads only the delivery history and the calendar"
    ),
    "home_energy_purchase_monthly.units_added": (
        "estimates the number of home solar and battery units that start in a "
        "district and month"
    ),
    "home_energy_purchase_monthly.units_added_own_data": (
        "estimates the number of home solar and battery units that start in a "
        "district and month; it reads only the purchase history and the calendar"
    ),
}

# COMMAND ----------

# DBTITLE 1,Facts for a card: data notes and library versions


def _read_note_lines(context_rows) -> list:
    ready = [
        r for r in context_rows or [] if r["status"] == "data_ready" and r["data_notes"]
    ]
    if not ready:
        return ["- not recorded"]
    out = []
    for note in _loads(ready[-1]["data_notes"], []):
        read = note.get("read")
        if read:
            shown = ", ".join(f"{k} {v}" for k, v in read.items())
            out.append(f"- held-out read: {shown}")
        elif "rows" in note:
            out.append(
                f"- frame: {note.get('rows')} rows, columns {note.get('columns')}, "
                f"rows by partition {note.get('rows_by_partition')}"
            )
    return out or ["- not recorded"]


def _library_line(fit_rows, model_name) -> str:
    needed = MODEL_LIBRARIES.get(model_name)
    rows = [r for r in fit_rows or [] if r["library_versions"]]
    if needed is None or not rows:
        return "not recorded"
    if not needed:
        return "none beyond the standard numerical stack"
    last = max(rows, key=lambda r: str(r["recorded_at"]))
    versions = _loads(last["library_versions"], {})
    shown = [
        f"{k} {versions[k]}" for k in needed if versions.get(k, "missing") != "missing"
    ]
    return ", ".join(shown) or "not recorded"


# COMMAND ----------

# DBTITLE 1,Model card text


def _metric_table(selected, baseline, results) -> str:
    def values(model):
        return {
            r["metric"]: (r["value"], r["validation_value"])
            for r in results
            if r["model_name"] == model
            and r["metric"]
            and "__" not in r["metric"]
            and not r["metric"].startswith(INTERNAL_METRIC_PREFIXES)
        }

    mine = values(selected["model_name"])
    base = values(baseline["model_name"])
    rows = [
        (
            name,
            _number(mine[name][0]),
            _number(mine[name][1]),
            _number(base.get(name, (None, None))[0]),
        )
        for name in sorted(mine)
    ]
    heads = [
        "metric",
        f"{selected['model_name']} held-out",
        f"{selected['model_name']} validation",
        f"{baseline['model_name']} held-out",
    ]
    return markdown_table(heads, rows)


def _intended_use_lines(task, selected) -> list:
    text = INTENDED_USE.get(task["task_id"])
    if text is None:
        return [f"- estimates `{task['target']}` on dataset `{task['dataset_id']}`"]
    lines = [
        f"- {text}",
        f"- target `{task['target']}`, dataset `{task['dataset_id']}`",
    ]
    if selected["restriction"]:
        lines.append(
            f"- restricted to {selected['restriction'].replace('_', ' ')} "
            "(see the conditions below)"
        )
    return lines


def _card_segment_lines(segments) -> list:
    return [
        "",
        "## Segments",
        "",
        markdown_table(
            ["segment", "skill", "decision", "detail"],
            [
                (s["segment"], _number(s["skill"]), s["decision"], s["detail"])
                for s in segments
            ],
        ),
    ]


def _card_closing_lines(task, baseline, limit) -> list:
    """The revalidation trigger and the baseline fallback of a model card."""
    return [
        "",
        "## Revalidation trigger",
        "",
        (
            "- a new frozen dataset version, or error on newer data more than "
            f"{limit:.0%} above the validation error"
        ),
        "",
        "## Baseline fallback",
        "",
        (
            f"- `{baseline['model_name']}`: validation "
            f"{_number(baseline['validation_value'])}, held-out "
            f"{_number(baseline['evaluated_value'])} on `{task['primary_metric']}`"
        ),
    ]


def render_model_card(task, selected, baseline, facts, spec, stamp) -> str:
    """One card for an approved model, with its baseline fallback. `facts` holds
    results, flags, eval_context, fit_context, params and extra lines."""
    rules = _loads(selected["rules"], [])
    conditions = _loads(selected["conditions"], [])
    segments = _loads(selected["segments"], [])
    notes = _loads(selected["notes"], [])
    limit = spec["degradation_relative"]
    override = f"yes, {selected['override_reason']}" if selected["overridden"] else "no"
    lines = [
        f"# Model card: {task['task_id']}",
        "",
        (
            f"_model `{selected['model_name']}`, dataset `{task['dataset_id']}`, "
            f"frozen version {selected['frozen_delta_version']}, primary metric "
            f"`{task['primary_metric']}` "
            f"({'higher' if task['higher_is_better'] else 'lower'} is better). "
            f"Generated: {stamp}_"
        ),
        "",
        "## Decision",
        "",
        f"- decision: `{selected['decision']}`",
        f"- restriction: `{selected['restriction'] or 'none'}`",
        f"- recommended by the rules: `{selected['recommended_decision']}`",
        f"- overridden by the owner: {override}",
        f"- decided by: {selected['decided_by']}",
        f"- rules applied: {_rule_ids(rules)}",
        "",
        "## Purpose and task",
        "",
        f"- paradigm: {task['paradigm']}; task type: {task['task_type']}",
        f"- target: `{task['target']}`",
        f"- baseline fallback: `{baseline['model_name']}`",
        "",
        "## Intended use",
        "",
        *_intended_use_lines(task, selected),
        "",
        "## Out of scope",
        "",
        "- use on entities, periods or ecosystems outside the frozen dataset",
        "- operational use of a model restricted to offline or diagnostic use",
        "- registration, versioning and serving are separate steps",
        "",
        "## Data",
        "",
        *_read_note_lines(facts.get("eval_context")),
        *facts.get("extra", []),
        "",
        "## Training",
        "",
        (
            f"- model family: {selected['model_name']}; MLflow run "
            f"`{selected['mlflow_run_id']}`"
        ),
        f"- parameters: {_cell(facts.get('params'), 600) or 'not recorded'}",
        f"- library versions: {_library_line(facts.get('fit_context'), selected['model_name'])}",
        "- processor type: not recorded for the training and evaluation runs",
        "",
        "## Metrics",
        "",
        _metric_table(selected, baseline, facts["results"]),
    ]
    if segments:
        lines += _card_segment_lines(segments)
    flags = facts.get("flags") or []
    lines += ["", "## Flags", ""]
    lines += _bullets(f"{f['flag']}: {f['detail']}" for f in flags)
    lines += ["", "## Conditions and known limits", ""] + _bullets(conditions)
    lines += ["", "## Disclosures", ""] + _bullets(notes)
    lines += _card_closing_lines(task, baseline, limit)
    return scrub_private("\n".join(lines))


# COMMAND ----------

# DBTITLE 1,Registry constants
LIFECYCLE = ("registered", "deprecated", "retired")
# Recorded for each new version: the code of the training run (a commit), the data it
# read, the model file and the task definition. Versions made before these columns
# existed hold NULL in all of them and are reported as not recorded.
VERSION_FIELDS = (
    "code_version",
    "data_fingerprint",
    "artifact_sha256",
    "task_spec_hash",
)
REQUIRED_VERSION_FIELDS = ("data_fingerprint", "artifact_sha256", "task_spec_hash")
COMMIT_TAGS = ("mlflow.source.git.commit", "mlflow.databricks.gitRepoCommit")
REGISTRY_ROLES = ("selected", "baseline_fallback")
CARDS_SUBDIR = "src/model_cards"
# a change in one of these fields creates a new version
LINK_FIELDS = (
    "decision",
    "restriction",
    "conditions",
    "mlflow_run_id",
    "frozen_delta_version",
    "approval_run_id",
    "card_path",
)
REPRODUCED = ("matched", "not_comparable")
CHECK_PASSED = "passed"
CHECK_FAILED = "failed"
_OTHER_ECOSYSTEM = OTHER_ECOSYSTEM_SUFFIXES

# COMMAND ----------

# DBTITLE 1,Table readers


def registry_rows(ecosystem: str) -> list:
    rows = read_model("model_registry", ecosystem=ecosystem).collect()
    return [r.asDict() for r in rows]


def check_rows(ecosystem: str) -> list:
    rows = read_model("registry_check", ecosystem=ecosystem).collect()
    return [r.asDict() for r in rows]


# COMMAND ----------

# DBTITLE 1,Entries the registry may hold


def card_path(ecosystem: str, task_id: str) -> str:
    return f"{CARDS_SUBDIR}/{ecosystem}/{task_id}.md"


def entries_without_card(rows, root: str) -> list:
    """The (task, model, role) of each row that is not retired and has no card file.
    A task that is not approved has no card, and its entries are retired."""
    return [
        (r["task_id"], r["model_name"], r["role"])
        for r in rows
        if r["lifecycle_status"] != "retired"
        and not _os.path.isfile(_os.path.join(root, r["card_path"]))
    ]


def artifact_uri(run_id):
    return f"runs:/{run_id}/candidate/candidate.pkl" if run_id else None


def _entry_fields(row, fit_versions, versions=None) -> dict:
    tid = row["task_id"]
    recorded = (versions or {}).get((tid, row["model_name"], row["role"]), {})
    return {
        "task_id": tid,
        "dataset_id": row["dataset_id"],
        "model_name": row["model_name"],
        "role": row["role"],
        "decision": row["decision"],
        "restriction": row["restriction"],
        "conditions": row["conditions"],
        "primary_metric": row["primary_metric"],
        "validation_value": row["validation_value"],
        "frozen_delta_version": row["frozen_delta_version"],
        "mlflow_run_id": row["mlflow_run_id"],
        "artifact_uri": artifact_uri(row["mlflow_run_id"]),
        "approval_run_id": row["run_id"],
        "approval_decided_at": row["decided_at"],
        "card_path": card_path(TASK_BY_ID[tid]["ecosystem"], tid),
        "fit_library_versions": fit_versions.get(tid),
        **{field: recorded.get(field) for field in VERSION_FIELDS},
        "replaces": None,
    }


def registry_entries(approvals, fit_versions, versions=None) -> list:
    """The approved selected model of each task and the baseline fallback of that
    task, as registry fields. Nothing else may be registered."""
    out = []
    for sel in approvals:
        if sel["role"] != "selected" or sel["decision"] not in APPROVED:
            continue
        if sel["decided_by"] != DECIDER_OWNER:
            continue
        fallback = [
            a
            for a in approvals
            if a["task_id"] == sel["task_id"] and a["role"] == "baseline_fallback"
        ]
        out += [_entry_fields(r, fit_versions, versions) for r in (sel, *fallback)]
    return out


# COMMAND ----------

# DBTITLE 1,Version planning


def _entry_key(row) -> tuple:
    return (row["task_id"], row["model_name"], row["role"])


def latest_versions(rows) -> dict:
    """The highest version row of each (task, model, role)."""
    best: dict = {}
    for r in rows:
        key = _entry_key(r)
        if key not in best or r["version"] > best[key]["version"]:
            best[key] = r
    return best


def _replaced_entries(latest, wanted) -> list:
    """A retired version of each entry whose (task, role) the approval gives to
    another model. Only the registry roles are replaced."""
    taken = {
        (w["task_id"], w["role"]): w for w in wanted if w["role"] in REGISTRY_ROLES
    }
    out = []
    for key, cur in sorted(latest.items()):
        task_id, model_name, role = key
        new_owner = taken.get((task_id, role))
        if (
            new_owner is None
            or new_owner["model_name"] == model_name
            or cur["lifecycle_status"] == "retired"
        ):
            continue
        out.append(
            {
                **cur,
                "version": cur["version"] + 1,
                "lifecycle_status": "retired",
                "reason": (
                    f"replaced by {new_owner['model_name']} "
                    f"(approval run {new_owner['approval_run_id']})"
                ),
            }
        )
    return out


def _replaced_links(replaced_rows) -> dict:
    """{(task, role): ["model@vN", ...]}: what the retired rows of a plan replace."""
    links: dict = {}
    for row in replaced_rows:
        key = (row["task_id"], row["role"])
        links.setdefault(key, []).append(f"{row['model_name']}@v{row['version'] - 1}")
    return {key: sorted(found) for key, found in links.items()}


def withdrawn_changes(existing, approvals) -> dict:
    """A lifecycle change that retires each entry of a task whose selected model the
    owner does not approve any more."""
    text = "approval withdrawn: {decision} (approval run {run_id})"
    reasons = {
        a["task_id"]: text.format(**a)
        for a in approvals
        if a["role"] == "selected"
        and a["decision"] not in APPROVED
        and a["decided_by"] == DECIDER_OWNER
    }
    return {
        key: {"status": "retired", "reason": reasons[key[0]]}
        for key, cur in latest_versions(existing).items()
        if key[0] in reasons and cur["lifecycle_status"] != "retired"
    }


def plan_versions(existing, wanted, changes, rid, now) -> list:
    """New registry rows only. A first entry is version 1. A changed link creates the
    next version with the changed fields as reason, and a retired entry that is
    wanted again is registered as the next version. A lifecycle change from `changes`
    ({(task, model, role): {"status", "reason"}}) creates the next version too. A
    version row is never edited."""
    latest = latest_versions(existing)
    replaced = _replaced_entries(latest, wanted)
    links = _replaced_links(replaced)
    new = []
    for w in wanted:
        key = _entry_key(w)
        cur = latest.get(key)
        replaces = ", ".join(links.get((w["task_id"], w["role"]), [])) or None
        if cur is None:
            new.append(
                {
                    **w,
                    "version": 1,
                    "lifecycle_status": "registered",
                    "reason": w.get("reason") or "first registration",
                    "replaces": replaces,
                }
            )
            continue
        diff = [f for f in LINK_FIELDS if cur[f] != w[f]]
        again = cur["lifecycle_status"] == "retired"
        if diff or again:
            status = "registered" if again else cur["lifecycle_status"]
            reason = "approved again" if again else f"link changed: {', '.join(diff)}"
            new.append(
                {
                    **w,
                    "version": cur["version"] + 1,
                    "lifecycle_status": status,
                    "reason": reason,
                    "replaces": replaces if again else cur.get("replaces"),
                }
            )
    new += replaced
    pending = {**latest, **{_entry_key(r): r for r in new}}
    for key, change in sorted(changes.items()):
        cur = pending.get(key)
        if cur is None:
            raise ValueError(f"lifecycle change for an entry not registered: {key}")
        if change["status"] not in LIFECYCLE:
            raise ValueError(f"lifecycle status not valid: {key}, {change['status']}")
        reason = str(change.get("reason") or "").strip()
        if not reason:
            raise ValueError(f"lifecycle change without a reason: {key}")
        if change["status"] == cur["lifecycle_status"]:
            continue
        row = {
            **cur,
            "version": cur["version"] + 1,
            "lifecycle_status": change["status"],
            "reason": reason,
        }
        new.append(row)
        pending[key] = row
    return [{**r, "run_id": rid, "registered_at": now} for r in new]


# COMMAND ----------

# DBTITLE 1,The version fields of a registered model


def task_spec_hash(task_id: str) -> str:
    """SHA-256 of the task definition (dataset, target, kind, baseline, metric)."""
    text = _json_registry.dumps(TASK_BY_ID[task_id], sort_keys=True, default=str)
    return _hashlib_registry.sha256(text.encode("utf-8")).hexdigest()


def data_fingerprint(task_id: str, version: int) -> str:
    """A fingerprint of the frozen dataset at its Delta version: the row count, the
    schema, and the sum of a hash of the partition and the target of every row. It
    reads two columns. A changed or truncated dataset gives another value. The rows
    are those of the task's dataset in its family table."""
    task = TASK_BY_ID[task_id]
    full = ml_fqn(dataset_table(task["dataset_id"]), task["ecosystem"])
    df = spark.sql(f"SELECT * FROM {full} VERSION AS OF {int(version)}").filter(
        F.col("dataset_id") == task["dataset_id"]
    )
    columns = [F.col("partition")]
    if task["target"] in df.columns:
        columns.append(F.col(task["target"]))
    hashed = F.pmod(F.xxhash64(*columns), F.lit(2147483647))
    row = df.agg(F.count(F.lit(1)).alias("n"), F.sum(hashed).alias("h")).first()
    schema = _hashlib_registry.sha256(df.schema.json().encode("utf-8")).hexdigest()
    text = f"{row['n']}|{row['h']}|{schema}"
    return _hashlib_registry.sha256(text.encode("utf-8")).hexdigest()[:32]


def artifact_digest(run_id: str) -> str:
    """SHA-256 of the stored model file of a run, read in blocks."""
    import tempfile

    with tempfile.TemporaryDirectory() as folder:
        path = download_artifact(artifact_uri(run_id), dst_path=folder)
        digest = _hashlib_registry.sha256()
        with open(path, "rb") as handle:
            while block := handle.read(8 * 1024 * 1024):
                digest.update(block)
        return digest.hexdigest()


def training_commit(run_id: str):
    """The git commit that MLflow recorded for the training run, or None."""
    import mlflow

    tags = mlflow.tracking.MlflowClient().get_run(run_id).data.tags
    return next((tags[t] for t in COMMIT_TAGS if tags.get(t)), None)


def version_fields_of(entry: dict) -> dict:
    """The four version fields of a new entry; each step prints its time."""
    import time as _time_registry

    out = {}
    for name, step in (
        ("task_spec_hash", lambda: task_spec_hash(entry["task_id"])),
        (
            "data_fingerprint",
            lambda: data_fingerprint(entry["task_id"], entry["frozen_delta_version"]),
        ),
        ("artifact_sha256", lambda: artifact_digest(entry["mlflow_run_id"])),
        ("code_version", lambda: training_commit(entry["mlflow_run_id"])),
    ):
        started = _time_registry.monotonic()
        out[name] = step()
        print(
            f"  {entry['task_id']} {entry['model_name']} {name}: "
            f"{_time_registry.monotonic() - started:.1f} s"
        )
    return out


def version_field_problems(rows) -> list:
    """(task, model, role, version, what) for a row that holds some of the required
    version fields but not all of them. A row with none is older than the fields."""
    problems = []
    for r in rows:
        held = [f for f in REQUIRED_VERSION_FIELDS if r.get(f)]
        if held and len(held) != len(REQUIRED_VERSION_FIELDS):
            lacking = [f for f in REQUIRED_VERSION_FIELDS if not r.get(f)]
            problems.append(
                (r["task_id"], r["model_name"], r["role"], r["version"], lacking)
            )
    return problems


def versions_not_recorded(rows) -> int:
    """How many version rows hold none of the required version fields."""
    return sum(1 for r in rows if not any(r.get(f) for f in REQUIRED_VERSION_FIELDS))


def version_field_mismatches(rows) -> list:
    """Recompute the fields of each row that holds them and list the differences.
    The artifact is read again, so only rows with a recorded hash cost time."""
    out = []
    for r in rows:
        if not r.get("data_fingerprint"):
            continue
        if r["task_spec_hash"] != task_spec_hash(r["task_id"]):
            out.append((r["task_id"], r["model_name"], r["version"], "task_spec_hash"))
        if r["data_fingerprint"] != data_fingerprint(
            r["task_id"], r["frozen_delta_version"]
        ):
            out.append(
                (r["task_id"], r["model_name"], r["version"], "data_fingerprint")
            )
        if r["artifact_sha256"] != artifact_digest(r["mlflow_run_id"]):
            out.append((r["task_id"], r["model_name"], r["version"], "artifact_sha256"))
    return out


# COMMAND ----------

# DBTITLE 1,Check of the planned registry


def planned_registry_problems(existing, planned, approvals) -> list:
    """What the registry guards would find after the planned rows are written:
    (task, what, detail) for every approved task without exactly one entry in each
    registry role, every registered entry that differs from its approval row and
    every registered entry of a task that is not approved."""
    latest = latest_versions([*existing, *planned])
    approved = {
        a["task_id"]
        for a in approvals
        if a["role"] == "selected" and a["decision"] in APPROVED
    }
    wanted = {_entry_key(w): w for w in registry_entries(approvals, {})}
    counts: dict = {}
    for r in latest.values():
        if r["lifecycle_status"] != "retired":
            key = (r["task_id"], r["role"])
            counts[key] = counts.get(key, 0) + 1
    out = []
    for task_id in sorted(approved):
        for role in REGISTRY_ROLES:
            n = counts.get((task_id, role), 0)
            if n != 1:
                out.append((task_id, f"{n} entries in role {role}", ""))
    for key, r in sorted(latest.items()):
        if r["lifecycle_status"] != "registered":
            continue
        if r["task_id"] not in approved:
            out.append((r["task_id"], "registered but not approved", r["model_name"]))
            continue
        w = wanted.get(key)
        diff = [f for f in LINK_FIELDS if w is None or r[f] != w[f]]
        if diff:
            out.append((r["task_id"], f"differs from the approval: {diff}", key[1]))
    return out


# COMMAND ----------

# DBTITLE 1,Environment record and reproducibility outcome


def environment_record() -> dict:
    """Processor type, Python version and library versions of this compute."""
    return {
        "processor_type": _platform.machine(),
        "python_version": _platform.python_version(),
        "library_versions": _json_registry.dumps(
            {name: library_version(name) for name in sorted(LIBRARIES)}, sort_keys=True
        ),
    }


def reproduction_outcome(recorded, rescored, tolerance, comparable=True):
    """(rescore status, relative gap) of one validation re-score against the
    recorded validation value."""
    if not comparable:
        return "not_comparable", None
    if recorded is None or not _math_registry.isfinite(recorded):
        return "no_recorded_value", None
    if rescored is None or not _math_registry.isfinite(rescored):
        return "score_failed", None
    gap = abs(rescored - recorded) / max(abs(recorded), 1e-12)
    return ("matched" if gap <= tolerance else "not_matched"), gap


def check_status(reload_status, rescore_status) -> str:
    ok = reload_status == "ok" and rescore_status in REPRODUCED
    return CHECK_PASSED if ok else CHECK_FAILED


def latest_checks(rows) -> dict:
    """The latest check row of each (task, model, role, processor type)."""
    best: dict = {}
    for r in rows:
        key = (*_entry_key(r), r["processor_type"])
        if key not in best or str(r["checked_at"]) > str(best[key]["checked_at"]):
            best[key] = r
    return best


# COMMAND ----------

# DBTITLE 1,Registry findings text


def _count_lines(rows) -> list:
    counts: dict = {}
    for r in rows:
        key = (r["role"], r["lifecycle_status"])
        counts[key] = counts.get(key, 0) + 1
    return [f"- {role}, {state}: {n}" for (role, state), n in sorted(counts.items())]


def _library_table(checks) -> str:
    """One row per library, one column per processor type, from the latest check."""
    by_type: dict = {}
    for r in sorted(checks, key=lambda r: str(r["checked_at"])):
        by_type[r["processor_type"]] = r
    types = sorted(by_type)
    versions = {
        t: _json_registry.loads(by_type[t]["library_versions"] or "{}") for t in types
    }
    names = sorted({n for v in versions.values() for n in v})
    header = ["item", *types]
    rows = [
        ("python", *[by_type[t]["python_version"] for t in types]),
        *[(n, *[versions[t].get(n) or "not installed" for t in types]) for n in names],
    ]
    return markdown_table(header, rows)


def _check_order(c) -> tuple:
    return (c["task_id"], c["role"], c["model_name"], c["processor_type"])


def _registry_latest_table(latest) -> str:
    return markdown_table(
        [
            "task",
            "model",
            "role",
            "version",
            "lifecycle",
            "decision",
            "restriction",
            "frozen version",
            "run id",
            "card",
        ],
        [
            (
                r["task_id"],
                r["model_name"],
                r["role"],
                r["version"],
                r["lifecycle_status"],
                r["decision"],
                r["restriction"] or "-",
                r["frozen_delta_version"],
                r["mlflow_run_id"],
                r["card_path"],
            )
            for r in latest
        ],
    )


def _registry_history_table(registry) -> str:
    return markdown_table(
        ["task", "model", "role", "version", "lifecycle", "reason", "registered"],
        [
            (
                r["task_id"],
                r["model_name"],
                r["role"],
                r["version"],
                r["lifecycle_status"],
                r["reason"],
                r["registered_at"],
            )
            for r in sorted(registry, key=lambda r: (*_entry_key(r), r["version"]))
            if r["version"] > 1
        ],
    )


def _reproducibility_table(current) -> str:
    return markdown_table(
        [
            "task",
            "model",
            "role",
            "version",
            "processor",
            "reload",
            "re-score",
            "recorded",
            "re-scored",
            "gap",
            "tolerance",
            "status",
            "detail",
        ],
        [
            (
                c["task_id"],
                c["model_name"],
                c["role"],
                c["registry_version"],
                c["processor_type"],
                c["reload_status"],
                c["rescore_status"],
                _number(c["recorded_value"]),
                _number(c["rescored_value"]),
                _number(c["gap_relative"]),
                _number(c["tolerance"]),
                c["status"],
                c["detail"] or c["reload_detail"],
            )
            for c in sorted(current.values(), key=_check_order)
        ],
    )


def _check_results_table(results, other_suffix) -> str:
    """The check rows of the notebooks of one stage, without the other ecosystems'."""
    return markdown_table(
        ["component", "check", "status", "detail", "recorded"],
        [
            (
                c["component"],
                c["metric_name"],
                c["status"],
                c["error_detail"],
                c["recorded_at"],
            )
            for c in sorted(results, key=lambda c: str(c["recorded_at"]))
            if not c["metric_name"].endswith(other_suffix)
        ],
    )


def render_registry_findings(eco, registry, checks, results, stamp) -> str:
    """The registry and the reproducibility record of one ecosystem as markdown."""
    latest = sorted(
        latest_versions(registry).values(),
        key=lambda r: (r["task_id"], r["role"], r["model_name"]),
    )
    current = latest_checks(checks)
    lines = [
        f"# {eco.upper()} REGISTRY FINDINGS",
        "",
        (
            "_Auto-generated by `databricks/models/register_models`."
            "A registered version is never edited; a change creates a new version. "
            f"Generated: {stamp}_"
        ),
        "",
        "## summary",
        "",
        f"- entries (latest version of each): {len(latest)}",
        f"- version rows in total: {len(registry)}",
        (
            "- version rows without recorded code, data and file versions (made "
            f"before the columns existed): {versions_not_recorded(registry)}"
        ),
        *_count_lines(latest),
        f"- processor types checked: {sorted({c['processor_type'] for c in checks})}",
        "",
        "## registry (latest version of each entry)",
        "",
        _registry_latest_table(latest),
        "",
        "## version history (a version above 1)",
        "",
        _registry_history_table(registry),
        "",
        "## reproducibility checks (latest of each entry and processor type)",
        "",
        _reproducibility_table(current),
        "",
        "## environment of the checks",
        "",
        _library_table(checks) if checks else "- no check recorded",
        "",
        "## check results",
        "",
        _check_results_table(results, _OTHER_ECOSYSTEM[eco]),
    ]
    return scrub_private("\n".join(lines))


# COMMAND ----------

# DBTITLE 1,Tolerance of the re-score


def tolerance_for(model_name: str, thresholds: dict) -> float:
    return thresholds["reproduction_tolerance_relative"]


# COMMAND ----------

# DBTITLE 1,One check row


def check_row(entry: dict, env: dict, rid: str, now, **fields) -> dict:
    row = {
        "task_id": entry["task_id"],
        "model_name": entry["model_name"],
        "role": entry["role"],
        "registry_version": int(entry["version"]),
        **env,
        "reload_status": None,
        "reload_detail": None,
        "rescore_status": None,
        "recorded_value": entry["validation_value"],
        "rescored_value": None,
        "gap_relative": None,
        "tolerance": None,
        "status": CHECK_FAILED,
        "detail": None,
        "run_id": rid,
        "checked_at": now,
    }
    return {**row, **fields}


def _fail_text(exc: Exception) -> str:
    return f"{type(exc).__name__}: {str(exc)[:300]}"


# COMMAND ----------

# DBTITLE 1,Check the models of one task


def _score_entry(evaluator, ctx, bundles, entry, make) -> dict:
    """Score one reloaded model on the validation rows and compare."""
    if not evaluator.can_reproduce:
        return make(
            entry,
            reload_status="ok",
            rescore_status="not_comparable",
            status=check_status("ok", "not_comparable"),
            detail="events are drawn again, the validation value cannot be reproduced",
        )
    try:
        sc = evaluator.score(bundles[entry["model_name"]], "validation", bundles)
        value = sc.metrics.get(ctx.primary_metric)
        sc.release()
    # the failure is recorded as score_failed in the check row
    except Exception as exc:
        if session_was_lost():
            raise
        return make(
            entry,
            reload_status="ok",
            rescore_status="score_failed",
            detail=_fail_text(exc),
        )
    tolerance = tolerance_for(entry["model_name"], ctx.thresholds)
    status, gap = reproduction_outcome(entry["validation_value"], value, tolerance)
    return make(
        entry,
        reload_status="ok",
        rescore_status=status,
        rescored_value=_finite(value),
        gap_relative=gap,
        status=check_status("ok", status),
        detail=f"{ctx.primary_metric} on validation",
    )


def reproduce_task(task_id: str, entries: list, rid: str) -> list:
    """One check row per registered entry of the task."""
    env, now = environment_record(), now_utc()
    ctx = ReproContext(task_id, rid)

    def make(entry, **fields):
        limit = tolerance_for(entry["model_name"], ctx.thresholds)
        fields.setdefault("tolerance", limit)
        return check_row(entry, env, rid, now, **fields)

    cfg = EVAL_TASKS[task_id]
    evaluator = globals()[EVALUATOR_NAMES[cfg["kind"]]](ctx, cfg)
    models = forwarded_models(ctx)
    by_name = {m["model_name"]: m for m in models}
    base_name = next(m["model_name"] for m in models if m["rank"] == 0)
    bundles, errors, rows = {}, {}, []
    if hasattr(evaluator, "spark_models"):
        evaluator.spark_models = spark_models_of(models)
    try:
        if evaluator.can_reproduce:
            frame = validation_frame(ctx)
            evaluator.load(frame, frame, row_fraction_of(models))
            evaluator.recorded = {n: m["validation"] for n, m in by_name.items()}
        wanted = {base_name, *(e["model_name"] for e in entries)}
        if evaluator.needs_all_bundles:
            wanted |= set(by_name)
        for name in sorted(wanted):
            try:
                bundles[name] = load_bundle(by_name[name])
            # the load failure is kept per model and written to its check row
            except Exception as exc:
                if session_was_lost():
                    raise
                errors[name] = _fail_text(exc)
        if evaluator.can_reproduce and base_name in bundles:
            evaluator.attach(bundles, base_name)
        for entry in entries:
            name = entry["model_name"]
            if name in errors:
                rows.append(
                    make(
                        entry,
                        reload_status="failed",
                        reload_detail=errors[name],
                        rescore_status="not_scored",
                        detail="the stored model did not reload",
                    )
                )
            else:
                rows.append(_score_entry(evaluator, ctx, bundles, entry, make))
    finally:
        evaluator.frames = {"eval": None, "validation": None}
        evaluator.sampler = None
        bundles.clear()
        del evaluator
        drop_temporary_tables()
        _take_notes()
        _gc.collect()
    return rows


# COMMAND ----------

# DBTITLE 1,Check every registered entry of one ecosystem


def passed_checks(stored: list, entries: list) -> list:
    """The stored check rows that passed at the registered version of an entry."""
    current = {_entry_key(e): int(e["version"]) for e in entries}
    return [
        c
        for c in stored
        if c["status"] == CHECK_PASSED
        and current.get(_entry_key(c)) == int(c["registry_version"])
    ]


def reproduce_ecosystem(ecosystem: str, rid: str, redo: tuple = ()) -> list:
    """Check rows for the latest version of every entry that is not retired. The rows
    of a task are stored when the task ends. An entry that passed at the same version
    on this processor type keeps its row, unless `redo` names its task or dataset. A
    task that fails as a whole gets a failed row for each of its entries."""
    latest = latest_versions(registry_rows(ecosystem))
    by_task: dict = {}
    for entry in latest.values():
        if entry["lifecycle_status"] != "retired":
            by_task.setdefault(entry["task_id"], []).append(entry)
    env, rows = environment_record(), []
    processor = env["processor_type"]
    stored = [c for c in check_rows(ecosystem) if c["processor_type"] == processor]
    live = {_entry_key(e) for entries in by_task.values() for e in entries}
    gone = {_entry_key(c) for c in stored} - live
    if gone:
        where = check_predicate(processor, gone)
        delete_model_rows("registry_check", ecosystem, where)
    for task in (t for t in TASKS if t["ecosystem"] == ecosystem):
        tid = task["task_id"]
        if tid not in by_task:
            continue
        kept = [] if redo_task(tid, redo) else passed_checks(stored, by_task[tid])
        have = {_entry_key(c) for c in kept}
        todo = [e for e in by_task[tid] if _entry_key(e) not in have]
        got: list = []

        def one(tid=tid, todo=todo, got=got):
            if not todo:
                return "skipped"
            found = reproduce_task(tid, todo, rid)
            record_checks(ecosystem, found)
            got.extend(found)
            return "checked"

        error = run_saved(tid, one)
        # a failed task gets failed check rows; the other tasks still run
        if error is not None:
            got = [
                check_row(
                    e,
                    env,
                    rid,
                    now_utc(),
                    reload_status="failed",
                    reload_detail=error,
                    rescore_status="not_scored",
                    detail="the task could not be checked",
                )
                for e in todo
            ]
            record_checks(ecosystem, got)
        for c in kept:
            print(f"KEEP {tid} {c['model_name']} ({c['role']}): passed earlier")
        rows += kept
        for r in got:
            mark = "OK  " if r["status"] == CHECK_PASSED else "FAIL"
            print(
                f"{mark} {tid} {r['model_name']} ({r['role']}): reload "
                f"{r['reload_status']}, re-score {r['rescore_status']}, "
                f"gap {r['gap_relative']}"
            )
        rows += got
    return rows


def check_predicate(processor: str, keys) -> str:
    """The check rows of these entries (task, model, role) on one processor type."""
    entries = " OR ".join(
        f"(task_id = '{t}' AND model_name = '{m}' AND role = '{r}')"
        for t, m, r in sorted(keys)
    )
    return f"processor_type = '{processor}' AND ({entries})"


def record_checks(ecosystem: str, rows: list) -> None:
    """Replace the check rows of these entries on this processor type; the rows of
    other entries and of other processor types stay."""
    if not rows:
        return
    cols = row_columns("registry_check", ecosystem=ecosystem)
    tuples = [tuple(r[c] for c in cols) for r in rows]
    replace_model_rows(
        spark.createDataFrame(tuples, MODEL_DDL["registry_check"]),
        "registry_check",
        ecosystem=ecosystem,
        predicate=check_predicate(
            rows[0]["processor_type"], {_entry_key(r) for r in rows}
        ),
    )


# COMMAND ----------

# DBTITLE 1,Default request settings
DEFAULT_WINDOW_DAYS = 1
DEFAULT_ROW_LIMIT = 100
REQUEST_LIMIT_SECONDS = 300
REQUEST_STACK_SECONDS = 60
REQUEST_ECOSYSTEMS = ("energy", "commerce")

# COMMAND ----------

# DBTITLE 1,Check what the request names


def check_request(
    task_id: str, keys, window_start: str, window_end: str, latest_days=None
):
    """The task settings, the time column and the window dates of a request."""
    cfg = EVAL_TASKS.get(task_id)
    if cfg is None or cfg["kind"] != "tabular":
        raise ValueError(f"{task_id!r} is not a task that this request can score")
    if not isinstance(keys, dict) or not set(keys) <= set(key_columns(cfg)):
        raise ValueError(
            f"keys must be key columns {key_columns(cfg)}, not {sorted(keys)}"
        )
    time_col = cfg.get("time_col")
    if not keys and not (window_start or window_end) and not latest_days:
        raise ValueError("give keys or a window")
    if (window_start or window_end) and not time_col:
        raise ValueError(f"{task_id} has no time column, so a window cannot be used")
    start = _datetime.date.fromisoformat(window_start) if window_start else None
    end = _datetime.date.fromisoformat(window_end) if window_end else None
    return cfg, time_col, start, end


# COMMAND ----------

# DBTITLE 1,The registered selected model of a task


def registered_entry(task_id: str):
    """The ecosystem and the newest registered selected entry of a task."""
    ecosystem = TASK_BY_ID[task_id]["ecosystem"]
    entries = sorted(
        (e for e in operate_entries(ecosystem) if e["task_id"] == task_id),
        key=lambda e: str(e["registered_at"]),
    )
    if not entries:
        raise RuntimeError(f"{task_id}: no registered selected model")
    return ecosystem, entries[-1]


# COMMAND ----------

# DBTITLE 1,A stable sample of the rows before the model scores them


def key_sample(df, key_cols: list, rows: int):
    """About `rows` rows chosen by a stable hash of the key columns."""
    if not key_cols or not set(key_cols) <= set(df.columns):
        return df.limit(rows)
    total = df.count()
    if total <= rows:
        return df
    bucket = F.pmod(
        F.xxhash64(*[F.col(c).cast("string") for c in key_cols]), F.lit(1_000_000)
    )
    return df.filter(bucket < _math_request.ceil(rows / total * 1_000_000))


# COMMAND ----------

# DBTITLE 1,Read the rows of the request from the frozen dataset


def request_frame(
    ctx, cfg, task_id, keys, time_col, start, end, latest_days, row_limit=None
):
    """The Spark frame of the request and its window. With `latest_days` and no
    window, the window is the newest days of the data. A task without a time column
    and without keys is sampled to `row_limit` rows before it is scored."""
    df = read_partitions(ctx, None)
    if cfg.get("history"):
        df = complete_load_features(df, ctx)
    for col, value in keys.items():
        df = df.filter(F.col(col).cast("string") == str(value))
    if row_limit and not time_col and not keys:
        df = key_sample(df, key_columns(cfg), row_limit)
    if latest_days and time_col and not (start or end):
        end = df.agg(F.max(F.to_date(F.col(time_col)))).first()[0]
        if end is not None:
            start = end - _datetime.timedelta(days=latest_days - 1)
    if time_col and start:
        df = df.filter(F.to_date(F.col(time_col)) >= F.lit(start.isoformat()))
    if time_col and end:
        df = df.filter(F.to_date(F.col(time_col)) <= F.lit(end.isoformat()))
    return df, start, end


# COMMAND ----------

# DBTITLE 1,Positions of the rows that belong to the request


def request_positions(frame, row_keys_list, time_col, start, end, row_limit):
    """Positions of the frame rows inside the window. With `row_limit` only the
    last rows are kept, in time order (key order without a time column)."""
    keep = np.ones(len(frame), dtype=bool)
    if time_col:
        day = pd.to_datetime(frame[time_col], errors="coerce").dt.date
        if start:
            keep &= (day >= start).to_numpy()
        if end:
            keep &= (day <= end).to_numpy()
    picked = np.flatnonzero(keep)
    if row_limit and len(picked) > row_limit:
        if time_col:
            order = pd.to_datetime(frame[time_col], errors="coerce").to_numpy()
        else:
            order = np.array(row_keys_list, dtype=object)
        picked = picked[np.argsort(order[picked], kind="stable")][-row_limit:]
    return picked


# COMMAND ----------

# DBTITLE 1,Score the rows of one request


def _request_scores(raw):
    """The median and the 10% and 90% quantile of a prediction: a dict of quantile
    predictions, or one array of point predictions (no interval, so NaN)."""
    if isinstance(raw, dict):
        median = np.asarray(raw[0.5], dtype="float64")
        low = np.asarray(raw[0.1], dtype="float64")
        high = np.asarray(raw[0.9], dtype="float64")
    else:
        median = np.asarray(raw, dtype="float64")
        low = high = np.full(len(median), np.nan)
    return median, low, high


def score_request(
    task_id: str,
    keys: dict,
    window_start: str,
    window_end: str,
    request_id: str,
    rid: str,
    latest_days=None,
    row_limit=None,
) -> dict:
    """Score one request and append one row per scored row to `scoring_requests`."""
    cfg, time_col, start, end = check_request(
        task_id, keys, window_start, window_end, latest_days
    )
    request_id = request_id or _uuid.uuid4().hex[:12]
    ecosystem, entry = registered_entry(task_id)
    print(f"request {request_id}: {task_id}, keys {keys}, window {start} to {end}")
    print(f"model {entry['model_name']} version {entry['version']}")
    with timed_stage("load the model"):
        bundle = load_bundle({"mlflow_run_id": entry["mlflow_run_id"]})
    ctx = MonitorContext(task_id, rid, "held_out")
    if int(entry["frozen_delta_version"]) != int(ctx.frozen_version):
        raise RuntimeError(
            f"registered at version {entry['frozen_delta_version']}, "
            f"frozen dataset is at {ctx.frozen_version}"
        )
    with timed_stage("read and prepare the rows"):
        df, start, end = request_frame(
            ctx, cfg, task_id, keys, time_col, start, end, latest_days, row_limit
        )
        evaluator = TabularEvaluator(ctx, cfg)
        evaluator.load(df, None, 1.0)
        frame = evaluator.frames["eval"].reset_index(drop=True)
    _take_notes()
    print(f"OK  {len(frame)} row(s) read")
    with timed_stage("score the rows"):
        raw = bundle.predict(frame)
    median, low, high = _request_scores(raw)
    row_key_list = row_keys(cfg, frame)
    picked = request_positions(frame, row_key_list, time_col, start, end, row_limit)
    now = now_utc()

    request_rows = [
        (
            request_id,
            task_id,
            entry["model_name"],
            int(entry["version"]),
            _json.dumps(keys, sort_keys=True),
            start.isoformat() if start else "",
            end.isoformat() if end else "",
            row_key_list[i],
            _finite(median[i]),
            _finite(low[i]),
            _finite(high[i]),
            int(entry["frozen_delta_version"]),
            rid,
            now,
        )
        for i in picked
    ]
    print(f"{len(request_rows)} row(s) in the window")
    table = create_model_table(
        "scoring_requests", MODEL_DDL["scoring_requests"], ecosystem
    )
    append_model_rows(
        spark.createDataFrame(request_rows, MODEL_DDL["scoring_requests"]),
        "scoring_requests",
        ecosystem=ecosystem,
    )
    stored = (
        read_model("scoring_requests", ecosystem=ecosystem)
        .filter(F.col("request_id") == request_id)
        .count()
    )
    print(f"OK  request {request_id} written to {table}")
    return {
        "request_id": request_id,
        "task_id": task_id,
        "ecosystem": ecosystem,
        "rows": len(request_rows),
        "stored": int(stored),
    }


# COMMAND ----------

# DBTITLE 1,The default request


def default_task_ids() -> list:
    """The tabular tasks that have a registered selected model, both ecosystems."""
    ids = set()
    for eco in REQUEST_ECOSYSTEMS:
        for entry in operate_entries(eco):
            if EVAL_TASKS.get(entry["task_id"], {}).get("kind") == "tabular":
                ids.add(entry["task_id"])
    return sorted(ids)


# COMMAND ----------

# DBTITLE 1,The default request of one task


def score_default_request(task_id: str, rid: str, request_id: str = "") -> dict:
    """The default request of one task: the newest DEFAULT_WINDOW_DAYS days, all keys,
    at most DEFAULT_ROW_LIMIT rows, REQUEST_LIMIT_SECONDS at most."""
    with candidate_guard(
        f"request {task_id}", REQUEST_LIMIT_SECONDS, REQUEST_STACK_SECONDS
    ):
        return score_request(
            task_id,
            {},
            "",
            "",
            request_id,
            rid,
            latest_days=DEFAULT_WINDOW_DAYS,
            row_limit=DEFAULT_ROW_LIMIT,
        )


# COMMAND ----------

# DBTITLE 1,One default request per tabular task


def score_default_requests(rid: str):
    """One request per tabular task: the newest DEFAULT_WINDOW_DAYS days, all keys,
    at most DEFAULT_ROW_LIMIT rows. A task that fails is listed; the others run."""
    results, failed = [], []
    for task_id in default_task_ids():
        require_spark_session(task_id)
        started = _time_request.monotonic()
        try:
            out = score_default_request(task_id, rid)
            results.append(out)
            took = _time_request.monotonic() - started
            print(f"OK   {task_id}: {out['rows']} row(s) in {took:.0f} s")
        # a failed task is listed and the others run
        except Exception as exc:
            failed.append((task_id, f"{type(exc).__name__}: {str(exc)[:300]}"))
            print(f"FAIL {task_id}: {failed[-1][1]}")
        _gc.collect()
    return results, failed


# COMMAND ----------

# DBTITLE 1,Monitoring settings and constants
# (parameter, default value, description)
OPERATE_DEFAULTS = (
    ("psi_warning", "0.10", "population stability index at or above this: warning"),
    ("psi_flag", "0.25", "population stability index at or above this: flag"),
    (
        "null_rate_increase_pp",
        "5.0",
        "rise of the null rate over the reference, in percentage points: flag",
    ),
    ("reference_bins", "10", "bins of a numeric reference profile"),
    ("max_window_rows", "100000", "rows of a window that are profiled and stored"),
    ("max_categories", "20", "levels kept in a categorical reference profile"),
)
OPERATE_PARAMETERS = tuple(p for p, _v, _d in OPERATE_DEFAULTS)
REFERENCE_WINDOW = "train"
MONITOR_WINDOWS = ("validation", "held_out")
# the tables that hold rows of one registered model
RECORD_TABLES = (
    "reference_profile",
    "model_predictions",
    "monitoring_results",
    "monitoring_flags",
    "monitoring_triggers",
)
PREDICTION_SUBJECT = "__prediction__"
NO_SUBJECT = "__none__"
LEVELS = ("ok", "warning", "flag", "info", "not_applicable")
DRIFT_KINDS = ("feature_drift", "null_rate", "prediction_drift", "prediction_null_rate")
CALENDAR_FEATURES = frozenset(
    ("year", "month", "trend_years", "day_of_year", "iso_week")
)
EPSILON = 1e-4

# COMMAND ----------

# DBTITLE 1,The recorded settings


def operate_spec_from_rows(rows) -> dict:
    """The typed monitoring settings; a missing parameter means setup did not run."""
    have = {r["parameter"]: r["parameter_value"] for r in rows if r["parameter"]}
    missing = [p for p in OPERATE_PARAMETERS if p not in have]
    if missing:
        raise RuntimeError(
            f"monitoring settings not recorded: {missing}; run setup/02_model_setup"
        )
    return {
        "psi_warning": float(have["psi_warning"]),
        "psi_flag": float(have["psi_flag"]),
        "null_rate_increase_pp": float(have["null_rate_increase_pp"]),
        "reference_bins": int(have["reference_bins"]),
        "max_window_rows": int(have["max_window_rows"]),
        "max_categories": int(have["max_categories"]),
    }


# COMMAND ----------

# DBTITLE 1,Population stability index and level


def psi(expected, actual) -> float:
    """Population stability index of two share lists over the same bins."""
    e = np.clip(np.asarray(expected, dtype="float64"), EPSILON, None)
    a = np.clip(np.asarray(actual, dtype="float64"), EPSILON, None)
    return float(np.sum((a - e) * np.log(a / e)))


def psi_level(value, spec: dict) -> str:
    if value is None or not _math_operate.isfinite(value):
        return "not_applicable"
    if value >= spec["psi_flag"]:
        return "flag"
    return "warning" if value >= spec["psi_warning"] else "ok"


def null_level(increase_pp, spec: dict) -> str:
    if increase_pp is None or not _math_operate.isfinite(increase_pp):
        return "not_applicable"
    return "flag" if increase_pp >= spec["null_rate_increase_pp"] else "ok"


# COMMAND ----------

# DBTITLE 1,Columns as numbers or levels


def column_kind(series: pd.Series) -> str:
    """numeric (numbers, booleans, dates) or categorical (text levels)."""
    return "categorical" if FeatureEncoder._kind(series) == "cat" else "numeric"


def numeric_array(series: pd.Series) -> np.ndarray:
    """Float values of a numeric, boolean or date column; NaN where missing."""
    if series.dtype == bool:
        return series.to_numpy(dtype="float64")
    if pd.api.types.is_datetime64_any_dtype(series) or (
        series.dtype == object
        and series.notna().any()
        and not _is_number(series)
        and _is_date(series)
    ):
        t = pd.to_datetime(series, errors="coerce", format="mixed")
        days = t.astype("datetime64[ns]").astype("int64") / 86_400_000_000_000
        return np.where(t.isna(), np.nan, days)
    return pd.to_numeric(series, errors="coerce").to_numpy(dtype="float64")


def _is_number(series: pd.Series) -> bool:
    non_null = series.dropna()
    return bool(pd.to_numeric(non_null, errors="coerce").notna().mean() >= 0.95)


def _is_date(series: pd.Series) -> bool:
    """Text is read as dates only when it parses as dates. A window that is mostly
    text (a contig such as `X`) stays numbers and its text counts as missing; it is not
    turned into dates, which made every value missing."""
    non_null = series.dropna()
    parsed = pd.to_datetime(non_null, errors="coerce", format="mixed")
    return bool(parsed.notna().mean() >= 0.95)


def level_values(series: pd.Series) -> tuple[np.ndarray, int]:
    """(text of the non-null values, number of null values)."""
    null = series.isna().to_numpy()
    text = series.astype(str).to_numpy(dtype=object)
    return text[~null], int(null.sum())


def _numeric_shares(finite: np.ndarray, edges) -> list:
    edges = np.asarray(edges, dtype="float64")
    if not len(finite):
        return [0.0] * (len(edges) + 1)
    idx = np.searchsorted(edges, finite, side="left")
    counts = np.bincount(idx, minlength=len(edges) + 1)
    return (counts / len(finite)).tolist()


def _level_shares(text: np.ndarray, levels) -> list:
    """Share of each level, then the share of every other value."""
    if not len(text):
        return [0.0] * (len(levels) + 1)
    counts = pd.Series(text).value_counts()
    shares = [float(counts.get(lv, 0)) / len(text) for lv in levels]
    return [*shares, max(0.0, 1.0 - sum(shares))]


# COMMAND ----------

# DBTITLE 1,Reference profile of one column


def _profile_row(subject, value_kind, n_rows, null_rate) -> dict:
    return {
        "subject": subject,
        "value_kind": value_kind,
        "n_rows": int(n_rows),
        "null_rate": null_rate,
        "min_value": None,
        "max_value": None,
        "bin_edges": "[]",
        "bin_shares": "[]",
    }


def profile_series(subject: str, series: pd.Series, spec: dict) -> dict:
    """The reference profile of one column or of the predictions."""
    n = len(series)
    if column_kind(series) == "categorical":
        text, nulls = level_values(series)
        row = _profile_row(subject, "categorical", n, nulls / n if n else None)
        top = pd.Series(text).value_counts().head(spec["max_categories"])
        levels = [str(i) for i in top.index]
        row["bin_edges"] = _json_operate.dumps(levels)
        row["bin_shares"] = _json_operate.dumps(_level_shares(text, levels))
        return row
    values = numeric_array(series)
    finite = values[np.isfinite(values)]
    row = _profile_row(subject, "numeric", n, 1.0 - len(finite) / n if n else None)
    if not len(finite):
        return row
    cuts = np.linspace(0.0, 1.0, spec["reference_bins"] + 1)[1:-1]
    edges = np.unique(np.quantile(finite, cuts))
    row["min_value"], row["max_value"] = float(finite.min()), float(finite.max())
    row["bin_edges"] = _json_operate.dumps(edges.tolist())
    row["bin_shares"] = _json_operate.dumps(_numeric_shares(finite, edges))
    return row


def profile_window(features: pd.DataFrame, prediction: pd.Series, spec: dict) -> list:
    """Profile rows of every feature column and of the prediction."""
    rows = [profile_series(c, features[c], spec) for c in features.columns]
    return [*rows, profile_series(PREDICTION_SUBJECT, prediction, spec)]


# COMMAND ----------

# DBTITLE 1,One window compared with the reference


def _result(kind, subject, value, level, ref, n_window, detail, spec=None) -> dict:
    warning = flag = None
    if spec and kind.endswith("drift"):
        warning, flag = spec["psi_warning"], spec["psi_flag"]
    elif spec and kind.endswith("null_rate"):
        flag = spec["null_rate_increase_pp"]
    return {
        "check_kind": kind,
        "subject": subject,
        "value": value,
        "warning_threshold": warning,
        "flag_threshold": flag,
        "level": level,
        "n_reference": int(ref["n_rows"]) if ref else None,
        "n_window": int(n_window),
        "detail": detail,
    }


def compare_series(ref: dict, subject: str, series: pd.Series, spec: dict, prefix=""):
    """Result rows of one column or of the predictions against the reference. The
    kinds are `feature_drift`, `null_rate` and one informational check; the
    prediction kinds carry the prefix `prediction_`."""
    drift = "prediction_drift" if prefix else "feature_drift"
    nulls = f"{prefix}null_rate"
    n = len(series)
    shares = _json_operate.loads(ref["bin_shares"])
    edges = _json_operate.loads(ref["bin_edges"])
    if ref["value_kind"] == "categorical":
        text, null_count = level_values(series)
        actual = _level_shares(text, edges)
        outside = actual[-1] if len(text) else None
        extra = ("unseen_category", outside, "share of values outside the kept levels")
        n_value = len(text)
    else:
        values = numeric_array(series)
        finite = values[np.isfinite(values)]
        null_count = n - len(finite)
        actual = _numeric_shares(finite, edges)
        low, high = ref["min_value"], ref["max_value"]
        outside = (
            float(np.mean((finite < low) | (finite > high)))
            if len(finite) and low is not None
            else None
        )
        extra = ("out_of_range", outside, "share of values outside the reference range")
        n_value = len(finite)
    value = psi(shares, actual) if n_value and any(shares) else None
    ref_null = ref["null_rate"] or 0.0
    rise = (null_count / n - ref_null) * 100.0 if n else None
    kind_extra = f"prediction_{extra[0]}" if prefix else extra[0]
    drift_level = psi_level(value, spec)
    calendar = not prefix and subject in CALENDAR_FEATURES
    if calendar and drift_level in ("warning", "flag"):
        drift_level = "info"
    return [
        _result(
            drift,
            subject,
            value,
            drift_level,
            ref,
            n_value,
            f"{len(shares)} bins",
            spec,
        ),
        _result(
            nulls,
            subject,
            rise,
            null_level(rise, spec),
            ref,
            n,
            f"reference {ref_null:.4f}, window {null_count / n if n else 0:.4f}",
            spec,
        ),
        _result(
            kind_extra,
            subject,
            extra[1],
            "info" if extra[1] is not None else "not_applicable",
            ref,
            n_value,
            extra[2],
        ),
    ]


def compare_window(ref_by_subject: dict, features, prediction, spec: dict) -> list:
    """All result rows of one window; a column without a reference row is not
    applicable, and a model without feature columns says so."""
    rows = []
    for column in features.columns:
        ref = ref_by_subject.get(column)
        if ref is None:
            rows.append(
                _result(
                    "feature_drift",
                    column,
                    None,
                    "not_applicable",
                    None,
                    len(features),
                    "no reference profile for this column",
                )
            )
            continue
        rows += compare_series(ref, column, features[column], spec)
    if not len(features.columns):
        rows.append(
            _result(
                "feature_drift",
                NO_SUBJECT,
                None,
                "not_applicable",
                None,
                len(prediction),
                "this model has no feature columns in its frame",
            )
        )
    pref = ref_by_subject.get(PREDICTION_SUBJECT)
    if pref is not None:
        rows += compare_series(
            pref, PREDICTION_SUBJECT, prediction, spec, "prediction_"
        )
    return rows


# COMMAND ----------

# DBTITLE 1,Performance against the recorded values


def relative_degradation(held_out_value, validation_value, higher: bool):
    """Relative worsening from the validation value to the held-out value; positive
    means worse. None when a value is missing or the validation value is zero."""
    if held_out_value is None or validation_value is None:
        return None
    t, v = float(held_out_value), float(validation_value)
    if not (_math_operate.isfinite(t) and _math_operate.isfinite(v)) or v == 0:
        return None
    return ((v - t) if higher else (t - v)) / abs(v)


def performance_result(approval: dict, limit: float) -> dict:
    """The result row of the degradation check of one registered model. It reads
    the recorded evaluation and approval values only."""
    higher = TASK_BY_ID[approval["task_id"]]["higher_is_better"]
    value = relative_degradation(
        approval["evaluated_value"], approval["validation_value"], higher
    )
    if value is None:
        level = "not_applicable"
    else:
        level = "flag" if value > limit else "ok"
    detail = (
        f"{approval['primary_metric']}: validation {approval['validation_value']}, "
        f"held-out {approval['evaluated_value']}"
    )
    return {
        "check_kind": "performance",
        "subject": approval["primary_metric"],
        "value": value,
        "warning_threshold": None,
        "flag_threshold": limit,
        "level": level,
        "n_reference": None,
        "n_window": 0,
        "detail": detail,
    }


# COMMAND ----------

# DBTITLE 1,Retraining triggers


def rule_detail(approval: dict, rule_id: str):
    """The recorded text of one rule on the approval row, or None."""
    for r in _json_operate.loads(approval.get("rules") or "[]"):
        if r.get("rule") == rule_id:
            return r.get("detail") or None
    return None


def _trigger(kind, source, condition, detail, value=None, threshold=None) -> dict:
    return {
        "trigger_kind": kind,
        "source": source,
        "condition": condition,
        "detail": detail,
        "value": value,
        "threshold": threshold,
    }


def build_triggers(approval, results, current_frozen, limit) -> list:
    """Trigger records of one registered model. A trigger is a record only: it never
    changes a decision, a status or a model."""
    out = []
    perf = [
        r for r in results if r["check_kind"] == "performance" and r["level"] == "flag"
    ]
    if perf:
        condition = rule_detail(approval, "R04") or (
            "validation-to-evaluated degradation above the limit"
        )
        out.append(
            _trigger(
                "performance_degradation",
                "R04",
                condition,
                perf[0]["detail"],
                perf[0]["value"],
                limit,
            )
        )
    drift = [
        r for r in results if r["level"] == "flag" and r["check_kind"] in DRIFT_KINDS
    ]
    if drift:
        worst = max(drift, key=lambda r: (r["value"] is not None, r["value"] or 0.0))
        out.append(
            _trigger(
                "drift_flag",
                "monitoring",
                "a drift or input-quality check reached the flag level",
                (
                    f"{len(drift)} flag(s); worst {worst['check_kind']} "
                    f"{worst['subject']} in {worst['window_id']}"
                ),
                worst["value"],
                worst["flag_threshold"],
            )
        )
    if (
        current_frozen is not None
        and current_frozen != approval["frozen_delta_version"]
    ):
        condition = rule_detail(approval, "R12") or (
            "the registered model was trained on an older frozen dataset version"
        )
        out.append(
            _trigger(
                "new_frozen_dataset_version",
                "dataset_manifest",
                condition,
                (
                    f"registered at version {approval['frozen_delta_version']}, "
                    f"current version {current_frozen}"
                ),
                float(current_frozen),
                float(approval["frozen_delta_version"]),
            )
        )
    return out


# COMMAND ----------

# DBTITLE 1,Table rows


def entry_link(entry: dict) -> dict:
    return {
        "task_id": entry["task_id"],
        "model_name": entry["model_name"],
        "registry_version": int(entry["version"]),
    }


def result_rows(rows, entry: dict, window_id: str, rid: str, now) -> list:
    """Result rows linked to the registry entry, the window and the run."""
    link = entry_link(entry)
    return [
        {**link, "window_id": window_id, **r, "run_id": rid, "measured_at": now}
        for r in rows
    ]


def reference_rows(rows, entry: dict, rid: str, now) -> list:
    """Reference profile rows linked to the registry entry and its frozen version."""
    link = {
        **entry_link(entry),
        "dataset_id": entry["dataset_id"],
        "frozen_delta_version": entry["frozen_delta_version"],
    }
    return [{**link, **r, "run_id": rid, "recorded_at": now} for r in rows]


def trigger_rows(triggers, entry: dict, rid: str, now) -> list:
    link = entry_link(entry)
    return [{**link, **t, "run_id": rid, "raised_at": now} for t in triggers]


def flag_rows(results, rid: str, now) -> list:
    """The warning and flag results as flag rows."""
    return [
        {
            "task_id": r["task_id"],
            "model_name": r["model_name"],
            "registry_version": r["registry_version"],
            "window_id": r["window_id"],
            "check_kind": r["check_kind"],
            "subject": r["subject"],
            "level": r["level"],
            "value": r["value"],
            "threshold": r["flag_threshold"]
            if r["level"] == "flag"
            else r["warning_threshold"],
            "detail": r["detail"],
            "run_id": rid,
            "flagged_at": now,
        }
        for r in results
        if r["level"] in ("warning", "flag")
    ]


def operate_entries(ecosystem: str) -> list:
    """The latest registry row of each selected model that is not retired."""
    latest = latest_versions(registry_rows(ecosystem))
    return [
        r
        for r in latest.values()
        if r["role"] == "selected" and r["lifecycle_status"] != "retired"
    ]


def models_without_entry(stored, entries) -> list:
    """The (task, model) pairs of `stored` that no operate entry covers."""
    wanted = {(e["task_id"], e["model_name"]) for e in entries}
    return sorted(set(stored) - wanted)


def stored_models(ecosystem: str) -> set:
    """The (task, model) pairs that hold a row in any operate record table."""
    found = set()
    for table in RECORD_TABLES:
        rows = (
            read_model(table, ecosystem=ecosystem)
            .select("task_id", "model_name")
            .distinct()
            .collect()
        )
        found |= {(r["task_id"], r["model_name"]) for r in rows}
    return found


def remove_rows_without_entry(ecosystem: str) -> list:
    """Delete the rows of every model that is not a current operate entry (a model
    that the registry retired). Returns the (task, model) pairs removed."""
    stored = stored_models(ecosystem)
    if not stored:
        return []
    entries = operate_entries(ecosystem)
    if not entries:
        raise RuntimeError(
            f"{ecosystem}: no registered selected model, nothing removed"
        )
    stale = models_without_entry(stored, entries)
    for task_id, model_name in stale:
        for table in RECORD_TABLES:
            delete_model_rows(
                table,
                ecosystem,
                f"task_id = '{task_id}' AND model_name = '{model_name}'",
            )
        print(
            f"OK  {ecosystem}: rows of {task_id} {model_name} removed (not registered)"
        )
    return stale


def table_tuples(rows, ddl: str) -> list:
    """Tuples in table order from row dicts."""
    cols = [part.split()[0] for part in ddl.split(", ")]
    return [tuple(r.get(c) for c in cols) for r in rows]


def replace_table_rows(rows: list, table: str, ecosystem: str, predicate: str) -> None:
    """Replace the rows of one table that match the predicate."""
    ddl = MODEL_DDL[table]
    replace_model_rows(
        spark.createDataFrame(table_tuples(rows, ddl), ddl),
        table,
        ecosystem=ecosystem,
        predicate=predicate,
    )


def entry_predicate(entry: dict, extra: str = "") -> str:
    return (
        f"task_id = '{entry['task_id']}' AND model_name = '{entry['model_name']}'"
        f"{extra}"
    )


# COMMAND ----------

# DBTITLE 1,Monitoring findings text
MAX_FINDING_ROWS = 500
_OTHER_ECOSYSTEM_OPERATE = OTHER_ECOSYSTEM_SUFFIXES


def _level_counts(results) -> dict:
    out: dict = {}
    for r in results:
        key = (r["task_id"], r["model_name"], r["window_id"])
        out.setdefault(key, dict.fromkeys(LEVELS, 0))[r["level"]] += 1
    return out


def _worst_drift(results) -> dict:
    worst: dict = {}
    for r in results:
        is_drift = r["check_kind"] in ("feature_drift", "prediction_drift")
        if not is_drift or r["value"] is None:
            continue
        key = (r["task_id"], r["model_name"], r["window_id"])
        if key not in worst or r["value"] > worst[key]["value"]:
            worst[key] = r
    return worst


def _reference_table(reference) -> str:
    by_entry: dict = {}
    for r in reference:
        by_entry.setdefault((r["task_id"], r["model_name"]), []).append(r)
    rows = [
        (
            task,
            model,
            max(r["registry_version"] for r in items),
            items[0]["frozen_delta_version"],
            sum(1 for r in items if r["subject"] != PREDICTION_SUBJECT),
            max(r["n_rows"] for r in items),
        )
        for (task, model), items in sorted(by_entry.items())
    ]
    return markdown_table(
        ["task", "model", "version", "frozen version", "columns", "reference rows"],
        rows,
    )


def _level_table(results) -> str:
    worst = _worst_drift(results)
    rows = []
    for (task, model, window), c in sorted(_level_counts(results).items()):
        w = worst.get((task, model, window))
        subject, value = (w["subject"], _number(w["value"])) if w else ("", "")
        rows.append((task, model, window, *[c[lv] for lv in LEVELS], subject, value))
    return markdown_table(
        ["task", "model", "window", *LEVELS, "worst PSI subject", "worst PSI"], rows
    )


def _flag_table(results) -> list:
    flagged = sorted(
        (r for r in results if r["level"] in ("warning", "flag")),
        key=lambda r: (r["level"] != "flag", r["task_id"], r["window_id"]),
    )
    shown = flagged[:MAX_FINDING_ROWS]
    table = markdown_table(
        [
            "task",
            "model",
            "window",
            "check",
            "subject",
            "level",
            "value",
            "threshold",
            "reference rows",
            "window rows",
        ],
        [
            (
                r["task_id"],
                r["model_name"],
                r["window_id"],
                r["check_kind"],
                r["subject"],
                r["level"],
                _number(r["value"]),
                _number(
                    r["flag_threshold"]
                    if r["level"] == "flag"
                    else r["warning_threshold"]
                ),
                r["n_reference"],
                r["n_window"],
            )
            for r in shown
        ],
    )
    return [f"{len(flagged)} row(s); the first {len(shown)} are listed.", "", table]


def _monitoring_settings_table(spec) -> str:
    return markdown_table(
        ["parameter", "value", "description", "recorded"],
        [
            (
                r["parameter"],
                r["parameter_value"],
                r["description"],
                r["recorded_at"],
            )
            for r in sorted(spec, key=lambda r: r["parameter"])
        ],
    )


def _stored_prediction_table(predictions) -> str:
    return markdown_table(
        ["task", "model", "window", "rows"],
        [
            (c["task_id"], c["model_name"], c["window_id"], c["rows"])
            for c in sorted(
                predictions,
                key=lambda c: (c["task_id"], c["model_name"], c["window_id"]),
            )
        ],
    )


def _performance_table(results) -> str:
    return markdown_table(
        ["task", "model", "metric", "degradation", "limit", "level", "detail"],
        [
            (
                r["task_id"],
                r["model_name"],
                r["subject"],
                _number(r["value"]),
                _number(r["flag_threshold"]),
                r["level"],
                r["detail"],
            )
            for r in sorted(results, key=lambda r: (r["task_id"], r["window_id"]))
            if r["check_kind"] == "performance"
        ],
    )


def _trigger_table(triggers) -> str:
    return markdown_table(
        [
            "task",
            "model",
            "version",
            "trigger",
            "source",
            "value",
            "threshold",
            "detail",
        ],
        [
            (
                t["task_id"],
                t["model_name"],
                t["registry_version"],
                t["trigger_kind"],
                t["source"],
                _number(t["value"]),
                _number(t["threshold"]),
                t["detail"],
            )
            for t in sorted(triggers, key=lambda t: (t["task_id"], t["trigger_kind"]))
        ],
    )


def render_monitoring_findings(eco, data: dict, stamp: str) -> str:
    """The monitoring record of one ecosystem as markdown. `data` holds the rows of
    the spec, the reference profile, the prediction counts, the results, the
    triggers and the check results."""
    results = data["results"]
    models = {(r["task_id"], r["model_name"]) for r in data["reference"]}
    lines = [
        f"# {eco.upper()} MONITORING FINDINGS",
        "",
        (
            "_Auto-generated by `databricks/models/operate/01_reference_and_monitor`. "
            "A flag is a record only: it never changes an approval or a lifecycle "
            "status. The windows are time-ordered partitions of the frozen dataset "
            "(a replay); no held-out target is scored. "
            f"Generated: {stamp}_"
        ),
        "",
        "## summary",
        "",
        f"- registered models monitored: {len(models)}",
        f"- result rows: {len(results)}",
        *[
            f"- level {lv}: {sum(1 for r in results if r['level'] == lv)}"
            for lv in LEVELS
        ],
        f"- retraining triggers: {len(data['triggers'])}",
        "",
        "## settings",
        "",
        _monitoring_settings_table(data["spec"]),
        "",
        "## reference profiles (train partition at the registered frozen version)",
        "",
        _reference_table(data["reference"]),
        "",
        "## stored predictions",
        "",
        _stored_prediction_table(data["predictions"]),
        "",
        "## monitoring by model and window",
        "",
        _level_table(results),
        "",
        "## warnings and flags",
        "",
        *_flag_table(results),
        "",
        "## performance against the recorded values",
        "",
        _performance_table(results),
        "",
        "## retraining triggers",
        "",
        _trigger_table(data["triggers"]),
        "",
        "## check results",
        "",
        _check_results_table(data["checks"], _OTHER_ECOSYSTEM_OPERATE[eco]),
    ]
    return scrub_private("\n".join(lines))


# COMMAND ----------

# DBTITLE 1,Windows and the evaluation context
# kinds whose rows cannot be sampled without breaking the unit that is scored
NO_CAP_KINDS = ("reconstruction",)
SPARK_CAP_FACTOR = 10
# the survival forest builds one array of rows x event times per tree
SURVIVAL_CHUNK_ROWS = 2000


class MonitorContext(EvalContext):
    """One task read for one window."""

    def __init__(self, task_id: str, rid: str, window_id: str):
        super().__init__(task_id, rid, smoke=False)
        self.window_id = window_id
        self.partition = window_partition(window_id)
        self.component = f"models/operate/{task_id}"


def window_partition(window_id: str) -> str:
    """The partition read for a window id."""
    return {
        "train": "train",
        "validation": "validation",
        "held_out": TEST_PARTITION,
    }[window_id]


# COMMAND ----------

# DBTITLE 1,Row sampling


def key_columns(cfg: dict) -> list:
    spec = cfg["spec"]
    if spec.get("key_cols"):
        return list(spec["key_cols"])
    return [spec["session_col"]] if "session_col" in spec else []


def capped_frame(df, key_cols: list, cap: int):
    """The Spark frame, or a stable hash sample of its key columns above the cap."""
    if not key_cols or not set(key_cols) <= set(df.columns):
        return df
    if df.limit(cap + 1).count() <= cap:
        return df
    fraction = cap / df.count()
    bucket = F.pmod(
        F.xxhash64(*[F.col(c).cast("string") for c in key_cols]), F.lit(10000)
    )
    return df.filter(bucket < int(fraction * 10000))


def sample_positions(n: int, cap: int) -> np.ndarray:
    """All positions, or a sorted random sample of `cap` of them."""
    if n <= cap:
        return np.arange(n)
    rng = np.random.default_rng(MODEL_SEED)
    return np.sort(rng.choice(n, size=cap, replace=False))


def row_keys(cfg: dict, frame: pd.DataFrame) -> list:
    """The key columns of each row joined by a bar; the row number if a key column
    is not in the frame."""
    spec = cfg["spec"]
    cols = key_columns(cfg)
    if "step_col" in spec:
        cols = [*cols, spec["step_col"]]
    if not cols or not set(cols) <= set(frame.columns):
        return [str(i) for i in range(len(frame))]
    text = frame[cols[0]].astype(str)
    for c in cols[1:]:
        text = text + "|" + frame[c].astype(str)
    return text.tolist()


# COMMAND ----------

# DBTITLE 1,The monitored columns of each model kind


def monitored_columns(kind: str, ctx, evaluator, frame: pd.DataFrame) -> list:
    """The model input columns present in the window frame. A kind without such
    columns (reconstruction) has none."""
    spec = evaluator.spec
    if kind == "pumped":
        return [c for c in spec["state_cols"] if c in frame.columns]
    if kind == "ranking":
        return [c for c in (spec["src_col"],) if c in frame.columns]
    if kind not in ("tabular", "survival", "anomaly", "action", "multiclass"):
        return []
    ids = [*spec.get("id_features", ()), *spec.get("extra_features", ())]
    try:
        return resolve_features(
            ctx, frame.columns, id_features=ids, drop=spec.get("drop", ())
        )
    except RuntimeError:
        return []


# COMMAND ----------

# DBTITLE 1,One prediction per row


def sequence_top_items(bundle, frame: pd.DataFrame) -> np.ndarray:
    """The item the sequence network ranks first after each event."""
    import torch

    history = item_history(frame, bundle.item_ids, *bundle.cols[:3])

    class Items(torch.nn.Module):
        """The network without the padding id."""

        def forward(self, x):
            logits = bundle.net(x)
            logits[:, 0] = -float("inf")
            return logits

    bundle.net.eval()
    names = {i: item for item, i in bundle.item_ids.items()}
    top = first_ranked(Items(), history, SEQ_BATCH)
    return np.array([str(names.get(int(i), "unknown")) for i in top], dtype=object)


def _reconstruction_predictions(evaluator, bundle):
    """The predicted value of every masked event, from the model inputs only."""
    values, keys = [], []
    for cfg, sset, events in evaluator.sets:
        for j, var in enumerate(cfg["variables"]):
            x, _truth, _sid = evaluator.data[(cfg["name"], j)]
            pred = np.asarray(
                evaluator._predict(bundle, cfg, sset, events, j, x), dtype="float64"
            )
            values.append(pred)
            keys += [f"{cfg['name']}|{var}|{i}" for i in range(len(pred))]
    joined = np.concatenate(values) if values else np.zeros(0)
    return joined, None, keys


def chunked_risk(bundle, frame: pd.DataFrame) -> np.ndarray:
    """Risk of every row, scored SURVIVAL_CHUNK_ROWS rows at a time."""
    parts = [
        np.asarray(
            bundle.risk(frame.iloc[i : i + SURVIVAL_CHUNK_ROWS]), dtype="float64"
        )
        for i in range(0, len(frame), SURVIVAL_CHUNK_ROWS)
    ]
    return np.concatenate(parts) if parts else np.zeros(0)


def predict_window(kind: str, evaluator, bundle):
    """(numeric predictions, text predictions, row keys) of the window frame. One of
    the first two is None. Row keys are None where the frame rows carry them."""
    frame = evaluator.frames["eval"]
    if kind == "reconstruction":
        return _reconstruction_predictions(evaluator, bundle)
    if kind == "multiclass":
        return None, np.asarray(bundle.predict(frame)).astype(str), None
    if kind == "action":
        return None, np.asarray(bundle.action(frame)).astype(str), None
    if kind == "ranking":
        return None, sequence_top_items(bundle, frame), None
    if kind == "tabular":
        if getattr(bundle, "task", None) == "quantile":
            values = bundle.predict(frame)[0.5]
        else:
            values = bundle.predict(frame)
    elif kind == "survival":
        values = chunked_risk(bundle, frame)
    elif kind == "anomaly":
        values = bundle.score(frame)
    elif kind == "pumped":
        values = bundle.action(frame)
    else:
        raise ValueError(f"no monitoring prediction for the kind {kind}")
    return np.asarray(values, dtype="float64"), None, None


# COMMAND ----------

# DBTITLE 1,Read, score and sample one window


def collect_window(entry: dict, window_id: str, bundle, rid: str, spec: dict) -> dict:
    """Features, predictions and row keys of one window, sampled to the row limit."""
    task_id = entry["task_id"]
    ctx = MonitorContext(task_id, rid, window_id)
    if int(entry["frozen_delta_version"]) != int(ctx.frozen_version):
        raise RuntimeError(
            f"{task_id}: registered at version {entry['frozen_delta_version']}, "
            f"frozen dataset is at {ctx.frozen_version}"
        )
    cfg = EVAL_TASKS[task_id]
    kind = cfg["kind"]
    evaluator = globals()[EVALUATOR_NAMES[kind]](ctx, cfg)
    try:
        df = task_frame(ctx, ctx.partition)
        if kind not in NO_CAP_KINDS:
            cap = SPARK_CAP_FACTOR * spec["max_window_rows"]
            # a session task keeps whole sessions: its models read the history
            session = cfg["spec"].get("session_col")
            df = capped_frame(df, [session] if session else key_columns(cfg), cap)
        evaluator.load(df, None, 1.0)
        values, labels, keys = predict_window(kind, evaluator, bundle)
        frame = evaluator.frames["eval"]
        n_rows = len(values) if values is not None else len(labels)
        pick = sample_positions(n_rows, spec["max_window_rows"])
        if keys is None:
            columns = monitored_columns(kind, ctx, evaluator, frame)
            features = frame[columns].iloc[pick]
            keys = row_keys(cfg, frame.iloc[pick])
        else:
            features = frame[[]].iloc[:0]
            keys = [keys[i] for i in pick]
        return {
            "window_id": window_id,
            "n_rows": int(n_rows),
            "features": features.reset_index(drop=True),
            "values": None if values is None else values[pick],
            "labels": None if labels is None else labels[pick],
            "keys": keys,
        }
    finally:
        evaluator.frames = {"eval": None, "validation": None}
        evaluator.sampler = None
        del evaluator
        _take_notes()
        _gc.collect()


def prediction_series(data: dict) -> pd.Series:
    """The predictions of a window as one column: numbers or text labels."""
    if data["values"] is not None:
        return pd.Series(data["values"], dtype="float64")
    return pd.Series(data["labels"], dtype="object")


# COMMAND ----------

# DBTITLE 1,Table writers


def write_predictions(entry: dict, data: dict, rid: str, now) -> None:
    link = entry_link(entry)
    labels = data["labels"]
    values = data["values"]
    rows = [
        {
            **link,
            "window_id": data["window_id"],
            "row_key": key,
            "prediction": None if values is None else float(values[i]),
            "prediction_label": None if labels is None else str(labels[i]),
            "frozen_delta_version": int(entry["frozen_delta_version"]),
            "run_id": rid,
            "scored_at": now,
        }
        for i, key in enumerate(data["keys"])
    ]
    eco = TASK_BY_ID[entry["task_id"]]["ecosystem"]
    window = f" AND window_id = '{data['window_id']}'"
    replace_table_rows(rows, "model_predictions", eco, entry_predicate(entry, window))


# COMMAND ----------

# DBTITLE 1,Reference profile and monitoring of one registered model


OPERATE_SKIPPED: list = []


ENTRY_KEY = ("task_id", "model_name", "registry_version")


def _key_set(table: str, eco: str, columns: tuple, condition=None) -> set:
    """The distinct values of the columns in a model table, read once per session.
    A row written later is not in the set, so a check can only ask for work again,
    never skip work that is missing."""

    def read() -> set:
        if not spark.catalog.tableExists(model_fqn(table, eco)):
            return set()
        frame = read_model(table, ecosystem=eco)
        if condition is not None:
            frame = frame.filter(condition)
        return {tuple(r) for r in frame.select(*columns).distinct().collect()}

    return _skip_read(("keys", table, eco, columns), read)


def _registered_version_key(entry: dict) -> tuple:
    return (entry["task_id"], entry["model_name"], int(entry["version"]))


def _at_frozen_version(entry: dict) -> bool:
    """True when the dataset is still at the version the entry was registered at."""
    task = TASK_BY_ID[entry["task_id"]]
    version = frozen_version(task["dataset_id"], task["ecosystem"])
    return version == int(entry["frozen_delta_version"])


def predictions_exist(entry: dict, window_id: str) -> bool:
    """Stored predictions of this entry and window at its frozen version."""
    eco = TASK_BY_ID[entry["task_id"]]["ecosystem"]
    columns = (*ENTRY_KEY, "window_id", "frozen_delta_version")
    key = (
        *_registered_version_key(entry),
        window_id,
        int(entry["frozen_delta_version"]),
    )
    return key in _key_set("model_predictions", eco, columns)


def profile_is_current(entry: dict) -> bool:
    """True when the reference profile of the registered version is stored at the
    frozen version, with the predictions of the train window."""
    eco = TASK_BY_ID[entry["task_id"]]["ecosystem"]
    if not spark.catalog.tableExists(model_fqn("reference_profile", eco)):
        return False
    reference = reference_by_subject(eco, entry)
    return (
        PREDICTION_SUBJECT in reference
        and all(
            int(r["frozen_delta_version"]) == int(entry["frozen_delta_version"])
            for r in reference.values()
        )
        and predictions_exist(entry, REFERENCE_WINDOW)
        and _at_frozen_version(entry)
    )


def window_is_current(entry: dict, window_id: str) -> bool:
    """True when the window has monitoring results of the registered version and its
    predictions. The results are written last, so they show a finished window."""
    eco = TASK_BY_ID[entry["task_id"]]["ecosystem"]
    results = _key_set(
        "monitoring_results",
        eco,
        (*ENTRY_KEY, "window_id"),
        F.col("check_kind") != "performance",
    )
    return (
        (*_registered_version_key(entry), window_id) in results
        and predictions_exist(entry, window_id)
        and _at_frozen_version(entry)
    )


def profile_entry(entry: dict, rid: str, spec: dict, redo: bool = False) -> dict:
    """Profile the train window of one registered model and store its predictions
    and its reference profile. A stored profile of the same version is kept."""
    eco = TASK_BY_ID[entry["task_id"]]["ecosystem"]
    if not redo and profile_is_current(entry):
        OPERATE_SKIPPED.append(f"{entry['task_id']} (profile)")
        return {"skipped": "profile stored at the registered and frozen version"}
    bundle = load_bundle({"mlflow_run_id": entry["mlflow_run_id"]})
    data = collect_window(entry, REFERENCE_WINDOW, bundle, rid, spec)
    now = now_utc()
    profile = profile_window(data["features"], prediction_series(data), spec)
    rows = reference_rows(profile, entry, rid, now)
    replace_table_rows(rows, "reference_profile", eco, entry_predicate(entry))
    write_predictions(entry, data, rid, now)
    return {"columns": len(data["features"].columns), "rows": data["n_rows"]}


def reference_by_subject(ecosystem: str, entry: dict) -> dict:
    """The recorded reference rows of the registered version of one model."""
    rows = (
        read_model("reference_profile", ecosystem=ecosystem)
        .filter(
            (F.col("task_id") == entry["task_id"])
            & (F.col("model_name") == entry["model_name"])
            & (F.col("registry_version") == int(entry["version"]))
        )
        .collect()
    )
    return {r["subject"]: r.asDict() for r in rows}


def monitor_entry(entry: dict, rid: str, spec: dict, redo: bool = False) -> dict:
    """Score the validation and held-out windows of one registered model, store the
    predictions and compare each window with the recorded reference profile. A window
    already monitored at the same version is kept."""
    eco = TASK_BY_ID[entry["task_id"]]["ecosystem"]
    reference = reference_by_subject(eco, entry)
    if not reference:
        raise RuntimeError(f"{entry['task_id']}: no reference profile recorded")
    todo = []
    for window_id in MONITOR_WINDOWS:
        if not redo and window_is_current(entry, window_id):
            note = f"{entry['task_id']} ({window_id})"
            # a second try after a lost session notes the window once
            if note not in OPERATE_SKIPPED:
                OPERATE_SKIPPED.append(note)
        else:
            todo.append(window_id)
    if not todo:
        return {"skipped": "every window stored at the registered and frozen version"}
    bundle = load_bundle({"mlflow_run_id": entry["mlflow_run_id"]})
    counts = {}
    for window_id in todo:
        data = collect_window(entry, window_id, bundle, rid, spec)
        now = now_utc()
        write_predictions(entry, data, rid, now)
        found = compare_window(
            reference, data["features"], prediction_series(data), spec
        )
        results = result_rows(found, entry, window_id, rid, now)
        window = f" AND window_id = '{window_id}' AND check_kind <> 'performance'"
        # the flags first, the results last: the results show a finished window
        flags = flag_rows(results, rid, now)
        where = entry_predicate(entry, window)
        replace_table_rows(flags, "monitoring_flags", eco, where)
        replace_table_rows(results, "monitoring_results", eco, where)
        counts[window_id] = {
            lv: sum(1 for r in results if r["level"] == lv) for lv in LEVELS
        }
    return counts


# COMMAND ----------

# DBTITLE 1,One ecosystem


def operate_ecosystem(ecosystem: str, rid: str, step: str, redo: tuple = ()) -> list:
    """Run `profile_entry` or `monitor_entry` for every registered selected model of
    the ecosystem. A model that fails is listed; the others still run. Work stored
    at the same registered and frozen version is kept unless `redo` names the task or
    its dataset."""
    rows = read_model("monitoring_spec", ecosystem=ecosystem).collect()
    spec = operate_spec_from_rows([r.asDict() for r in rows])
    run = profile_entry if step == "profile" else monitor_entry
    failed = []
    for entry in sorted(operate_entries(ecosystem), key=lambda e: e["task_id"]):
        task_id = entry["task_id"]

        def one(entry=entry):
            again = redo_task(entry["task_id"], redo)
            out = run(entry, rid, spec, again)
            label = "SKIP" if "skipped" in out else "OK  "
            print(f"{label} {entry['task_id']} {entry['model_name']}: {out}")
            return "skipped" if "skipped" in out else "done"

        error = run_saved(f"{task_id} ({step})", one)
        # a failed entry is listed and the others run
        if error is not None:
            failed.append((task_id, error))
        _gc.collect()
    return failed
