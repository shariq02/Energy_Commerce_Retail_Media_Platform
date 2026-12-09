"""Loads a Databricks "notebook source" .py file's definitions for unit
testing, without a live Spark session.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: September 2026

`%run ../x` is a Databricks-notebook magic comment, not real Python -- when a
notebook is loaded as a plain file it does nothing, so a shared-library
notebook's functions are only reachable by reproducing what `%run` does:
executing the target notebook's source into the caller's namespace first.
This loader does exactly that, and stubs `pyspark` in `sys.modules` so the
module-level `from pyspark.sql import ...` imports succeed without the real
dependency installed. The stub satisfies imports only -- it has no behavior,
so any function that actually calls a Spark API is out of scope for the
tests built on this loader and must not be exercised through it.
"""

from __future__ import annotations

import ast
import datetime
import re
import sys
import time
import types
from pathlib import Path

import numpy as np

REPO_ROOT = Path(__file__).resolve().parents[1]


def genomics_bronze_sources() -> dict:
    """The SOURCES dict of the genomics Bronze config: source -> datasets."""
    path = REPO_ROOT / "databricks" / "bronze" / "02_load_genomics_bronze.py"
    for node in ast.parse(path.read_text(encoding="utf-8")).body:
        if isinstance(node, ast.Assign) and any(
            getattr(t, "id", None) == "SOURCES" for t in node.targets
        ):
            return ast.literal_eval(node.value)
    message = "SOURCES not found in the genomics Bronze config"
    raise AssertionError(message)


def _stub_pyspark() -> None:
    if "pyspark.sql" in sys.modules:
        return
    pyspark = types.ModuleType("pyspark")
    pyspark_sql = types.ModuleType("pyspark.sql")
    pyspark_sql.Column = object
    pyspark_sql.DataFrame = object
    pyspark_sql_functions = types.ModuleType("pyspark.sql.functions")
    pyspark_sql_window = types.ModuleType("pyspark.sql.window")
    pyspark_sql_window.Window = object
    sys.modules.setdefault("pyspark", pyspark)
    sys.modules.setdefault("pyspark.sql", pyspark_sql)
    sys.modules.setdefault("pyspark.sql.functions", pyspark_sql_functions)
    sys.modules.setdefault("pyspark.sql.window", pyspark_sql_window)


def _exec_notebook(path: Path, namespace: dict) -> dict:
    source = path.read_text(encoding="utf-8")
    # exec is the mechanism under test here (reproducing what Databricks'
    # own %run does), not a security-relevant use -- the source is always a
    # fixed, repo-local notebook file, never external or user-controlled.
    exec(compile(source, str(path), "exec"), namespace)  # noqa: S102
    return namespace


def _stub_matplotlib() -> None:
    try:
        import matplotlib.pyplot
    except ImportError:
        matplotlib = types.ModuleType("matplotlib")
        pyplot = types.ModuleType("matplotlib.pyplot")
        matplotlib.pyplot = pyplot
        sys.modules.setdefault("matplotlib", matplotlib)
        sys.modules.setdefault("matplotlib.pyplot", pyplot)


def load_common() -> dict:
    """Executes `databricks/_common.py` into a fresh namespace and returns it --
    the pure (non-Spark-API) functions of the Silver, genomics, Gold, EDA and Bronze
    parts are callable directly out of the returned dict (Spark and plotting
    imports are stubs)."""
    _stub_pyspark()
    _stub_matplotlib()
    namespace: dict = {"__name__": "_common_under_test"}
    return _exec_notebook(REPO_ROOT / "databricks" / "_common.py", namespace)


# The layer libraries are cell groups of the one common library; the old loader
# names stay so each test file keeps its fixture.
load_eda_common = load_silver_common = load_genomics_common = load_common
load_gold_common = load_common


def load_wikipedia_library() -> dict:
    """The Silver and Gold shared libraries, then the `Library --` cells of
    `databricks/knowledge.py` (definitions only; the other cells need a cluster)."""
    namespace = load_gold_common()
    namespace.update(_dt=datetime, re=re, time=time, np=np)
    path = REPO_ROOT / "databricks" / "knowledge.py"
    for cell in path.read_text(encoding="utf-8").split("# COMMAND ----------"):
        if "# DBTITLE 1,Library --" in cell:
            exec(compile(cell, str(path), "exec"), namespace)  # noqa: S102
    return namespace


def load_ml_common() -> dict:
    """Silver and Gold shared libraries in order, then `_ml_lib.py` -- the same
    `%run` chain the ML notebooks use (the one ML library holds the plumbing, the
    build of a dataset, the inspection and the zone weather)."""
    namespace = load_gold_common()
    return _exec_notebook(REPO_ROOT / "databricks" / "ml" / "_ml_lib.py", namespace)


def load_ml_inspect() -> dict:
    """The ML library; the label-proxy check lives in it (an alias of
    `load_ml_common`)."""
    return load_ml_common()


def load_model_common() -> dict:
    """The ML library chain, then `databricks/models/_model_lib.py` -- the one
    model library (plumbing, fit, evaluation, governance and operation)."""
    namespace = load_ml_common()
    return _exec_notebook(
        REPO_ROOT / "databricks" / "models" / "_model_lib.py", namespace
    )


def load_model_libs() -> dict:
    """The model library (an alias of `load_model_common`)."""
    return load_model_common()
