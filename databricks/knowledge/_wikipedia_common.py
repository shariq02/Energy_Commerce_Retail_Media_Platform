# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # KNOWLEDGE -- SHARED LIBRARY
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** December 2026
# MAGIC
# MAGIC **Purpose:** the library of the knowledge notebook: constants, run id and
# MAGIC provenance, the wikitext cleaning and section splitting, the embedding helpers,
# MAGIC and the write, gate and findings steps of a table. Pulled in with
# MAGIC `%run ./_wikipedia_common` after `%run ../gold/_gold_common`, whose `check`,
# MAGIC `inspect_table` and findings writer it reuses. The chunker, the embedding model
# MAGIC and the selection terms come from `ai.knowledge`. Definitions only -- no side
# MAGIC effects at import.

# COMMAND ----------

# DBTITLE 1,Imports
import datetime as _dt
import re
import time

import numpy as np
from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Constants
SOURCE_ROOT = "/Volumes/samples/databricks/datasets/wikipedia-datasets/data-001/en_wikipedia/articles-only-parquet"
KNOWLEDGE_SCHEMA = "knowledge"
CLICKSTREAM_ROOT = "/Volumes/samples/databricks/datasets/wikipedia-datasets/data-001/clickstream/raw-uncompressed-json"
SILVER_TABLE = f"{CATALOG}.{KNOWLEDGE_SCHEMA}.wikipedia_article"
GOLD_TABLE = f"{CATALOG}.{KNOWLEDGE_SCHEMA}.wikipedia_selected"
CLICKSTREAM_TABLE = f"{CATALOG}.{KNOWLEDGE_SCHEMA}.wikipedia_clickstream"
EDGES_TABLE = f"{CATALOG}.{KNOWLEDGE_SCHEMA}.wikipedia_edges"
# the chunks and vectors of both corpora and both embedding models
CHUNKS_TABLE = f"{CATALOG}.{KNOWLEDGE_SCHEMA}.chunks"
CHUNKS_STAGING_TABLE = f"{CATALOG}.{KNOWLEDGE_SCHEMA}.chunks_staging"
ENTITY_LINK_TABLE = f"{CATALOG}.genomics_gold.entity_article_link"
# the 16 numeric components of the lead vector of a linked article (Gold has no
# vector column)
ENTITY_COMPONENT_TABLE = f"{CATALOG}.genomics_gold.article_lead_component"
MODEL_VOLUME = "models"
# one folder per embedding model with model.onnx, tokenizer.json and
# model_hashes.json, put there by ai/knowledge/transfer.py
MODEL_ROOT = f"/Volumes/{CATALOG}/{KNOWLEDGE_SCHEMA}/{MODEL_VOLUME}"
LINK_TYPE = "link"
SNAPSHOT = "wikipedia_samples_2015"
SOURCE_SYSTEM = "wikipedia_samples"
FINDINGS_SOURCE = "wikipedia"
# Columns skipped for the distinct count of a findings block: identifiers, free
# text and vectors.
KNOWLEDGE_SKIP_DISTINCT = frozenset(
    {
        "article_id",
        "title",
        "revision_id",
        "sections",
        "prev_title",
        "curr_title",
        "prev_article_id",
        "curr_article_id",
        "chunk_id",
        "text",
        "text_hash",
        "article_content_hash",
        "vector",
    }
)

# COMMAND ----------

# DBTITLE 1,Run identity and provenance columns


def knowledge_run_id():
    return _dt.datetime.now(_dt.UTC).strftime("knowledge-%Y%m%dT%H%M%SZ")


def add_knowledge_provenance(df, source_dataset, rid):
    return (
        df.withColumn("source_system", F.lit(SOURCE_SYSTEM))
        .withColumn("source_dataset", F.lit(source_dataset))
        .withColumn("_knowledge_loaded_at", F.current_timestamp())
        .withColumn("_knowledge_run_id", F.lit(rid))
    )


# COMMAND ----------

# DBTITLE 1,Text constants
LEAD_NAME = "Lead"
# An inline section heading such as "== History ==" inside one-line text.
HEADING_PATTERN = r"\s={2,}\s*([^=\n]{1,100}?)\s*={2,}\s"
_HEADING = re.compile(HEADING_PATTERN)
_REDIRECT = re.compile(r"(?i)^\s*#redirect")
_CLEAN_STEPS = (
    (re.compile(r"(?s)<ref[^>/]*>.*?</ref>"), ""),
    (re.compile(r"<ref[^>]*/>"), ""),
    (re.compile(r"\{\{[^{}]*\}\}"), ""),
    (re.compile(r"\{\{[^{}]*\}\}"), ""),
    (re.compile(r"\{\{[^{}]*\}\}"), ""),
    (re.compile(r"(?i)\[\[(?:file|image|category):[^\]]*\]\]"), ""),
    (re.compile(r"\[\[(?:[^\]|]*\|)?([^\]]*)\]\]"), r"\1"),
    (re.compile(r"\[https?://[^\s\]]+\s?([^\]]*)\]"), r"\1"),
    (re.compile(r"<[^>]+>"), ""),
    (re.compile(r"https?://\S+"), ""),
    (re.compile(r"'{2,5}"), ""),
    (re.compile(r"\s+"), " "),
)

# COMMAND ----------

# DBTITLE 1,Terms, wikitext cleaning and sections


def term_pattern(term):
    # Whole word, any case; valid in Python and in Spark rlike.
    return r"(?i)\b" + re.escape(term) + r"\b"


def clean_wikitext(text):
    for pattern, replacement in _CLEAN_STEPS:
        text = pattern.sub(replacement, text)
    return text.strip()


def is_redirect(text):
    return bool(_REDIRECT.match(text))


def split_sections(text):
    # Split at the inline headings; the lead comes first; empty sections are dropped.
    matches = list(_HEADING.finditer(text))
    bounds = [(LEAD_NAME, 0, matches[0].start() if matches else len(text))]
    for index, match in enumerate(matches):
        end = matches[index + 1].start() if index + 1 < len(matches) else len(text)
        bounds.append((clean_wikitext(match.group(1)), match.end(), end))
    sections = []
    for name, start, end in bounds:
        body = clean_wikitext(text[start:end])
        if body:
            sections.append({"index": len(sections), "section": name, "text": body})
    return sections


# COMMAND ----------

# DBTITLE 1,Embedding helpers


def missing_rows(rows, done):
    """The rows whose (chunk id, text hash) is not in `done`, in their order."""
    return [r for r in rows if (r["chunk_id"], r["text_hash"]) not in done]


def embed_with_norm(embedder, texts, batch_size):
    """(vectors, seconds, largest distance of a vector length from 1)."""
    started = time.monotonic()
    vectors = embedder.embed(texts, batch_size)
    seconds = time.monotonic() - started
    error = float(np.abs(np.linalg.norm(vectors, axis=1) - 1.0).max())
    return vectors, seconds, error


def reduce_components(vectors, count):
    """The first `count` principal components of `vectors` (rows), the part of the
    variance they hold, and the scores of every row. The fit uses the vectors only,
    never a label."""
    centred = vectors - vectors.mean(axis=0)
    _, singular, rotation = np.linalg.svd(centred, full_matrices=False)
    share = float((singular[:count] ** 2).sum() / (singular**2).sum())
    return centred @ rotation[:count].T, share


# COMMAND ----------

# DBTITLE 1,Write, gate and findings steps of a table


def write_table(frame, full_name):
    """Replace the table with `frame`; returns the table as written."""
    frame.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        full_name
    )
    print(f"OK  table written: {full_name}")
    return spark.table(full_name)


def gate_vector_norm(component, source, name, error, rid):
    check(
        component,
        source,
        name,
        error < 1e-3,
        detail=f"max_norm_error={error:.6f}",
        metric_value=error,
        rid=rid,
    )


def gate_written_rows(component, source, name, written, key_cols, expected, rid):
    """Gate: one row per key and, when `expected` is given, every row written;
    returns the row count."""
    total = written.count()
    duplicates = written.groupBy(*key_cols).count().filter(F.col("count") > 1).count()
    check(
        component,
        source,
        name,
        duplicates == 0 and (expected is None or (total == expected and total > 0)),
        detail=f"duplicate_groups={duplicates} written={total} expected={expected}",
        metric_value=duplicates,
        rid=rid,
    )
    return total


def gate_vector_rows(component, source, name, written, dimension, max_tokens, rid):
    """Gate: every vector has the model size and no text is over the token limit."""
    bad_rows = written.filter(
        (F.size("vector") != dimension) | (F.col("token_count") > max_tokens)
    ).count()
    check(
        component,
        source,
        name,
        bad_rows == 0,
        detail=f"bad_rows={bad_rows}",
        metric_value=bad_rows,
        rid=rid,
    )


def inspect_and_export(written, full_name, key_cols, extra, *, component, rid):
    """The findings section of a table: the common inspection of the Silver library
    and the `knowledge` findings file."""
    table = full_name.split(".")[-1]
    blocks = inspect_table(
        written,
        table,
        source=FINDINGS_SOURCE,
        component=component,
        rid=rid,
        key_cols=key_cols,
        extra_checks=extra,
        full_name=full_name,
        skip_distinct=KNOWLEDGE_SKIP_DISTINCT,
    )
    write_silver_findings(
        FINDINGS_SOURCE,
        f"{component.split('/')[-1]}__{table}",
        table,
        blocks,
        stage=KNOWLEDGE_STAGE,
    )


def finish_table(written, full_name, key_cols, extra, *, component, rid, gate):
    """The key gate and the findings of a written table; returns its row count."""
    total = gate_written_rows(
        component, FINDINGS_SOURCE, gate, written, key_cols, None, rid
    )
    inspect_and_export(
        written, full_name, key_cols, extra, component=component, rid=rid
    )
    return total
