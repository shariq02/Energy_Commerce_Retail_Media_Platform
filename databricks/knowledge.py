# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # KNOWLEDGE -- WIKIPEDIA TABLES, CHUNKS, VECTORS AND LEAD COMPONENTS
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** December 2026
# MAGIC
# MAGIC **Purpose:** all knowledge work that needs compute, on serverless CPU.
# MAGIC `articles`, `clickstream`, `selected` and `edges` build the Wikipedia tables of
# MAGIC the `knowledge` schema (latest revision per article, cleaned and split into
# MAGIC sections; one row per clickstream key; the articles that a term of
# MAGIC `selection_terms.yml` matches in the title or the lead, capped per term; the
# MAGIC links between them). `chunks` cuts the approved curated units and the selected
# MAGIC articles into chunks and embeds them into `knowledge.chunks`; blocks go to a
# MAGIC staging table, so a stopped run continues, and the rows of a corpus and model
# MAGIC are replaced only after the gates pass; a set that is already there is skipped.
# MAGIC `entity_leads` keeps the first 16 principal components of the lead vector of
# MAGIC each article linked to a gene, drug or disease, in
# MAGIC `genomics_gold.article_lead_component` (the vectors are not stored). The model
# MAGIC files come from the `models` volume and must match their hashes. Run
# MAGIC `python -m ai.knowledge.run` and push before this notebook. Findings go to
# MAGIC `src/findings/knowledge_findings/wikipedia.md`.

# COMMAND ----------

# DBTITLE 1,ONNX Runtime (CPU) and the tokenizer
# MAGIC %pip install onnxruntime==1.28.0 tokenizers==0.23.1

# COMMAND ----------

# DBTITLE 1,Gold library (check, inspection, findings writer)
# MAGIC %run ./gold/_gold_common

# COMMAND ----------

# DBTITLE 1,Imports and the chunker and embedder of the repository
import datetime as _dt
import os
import re
import sys
import time
from functools import reduce
from pathlib import Path

import numpy as np
import pandas as pd
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

sys.path.insert(0, repo_root())
from ai.knowledge import corpus as kc
from ai.knowledge import index as ix

# COMMAND ----------

# DBTITLE 1,Library -- constants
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

# DBTITLE 1,Library -- run identity and provenance columns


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

# DBTITLE 1,Library -- text constants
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

# DBTITLE 1,Library -- terms, wikitext cleaning and sections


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

# DBTITLE 1,Library -- embedding helpers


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

# DBTITLE 1,Library -- write, gate and findings steps of a table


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


# COMMAND ----------

# DBTITLE 1,Configuration
SOURCE = FINDINGS_SOURCE
COMPONENT = "knowledge"
RID = knowledge_run_id()
# what to build, in order; the later parts read the tables of the earlier ones
PARTS = ("articles", "clickstream", "selected", "edges", "chunks", "entity_leads")
CORPUS_DIR = Path(repo_root(), "ai", "knowledge_corpus")
BATCH_SIZE = 64
# Rows per write of vectors; a stopped run loses at most one block.
WRITE_SLICE = 5000
# Selected articles per read of the chunk step.
ARTICLE_BLOCK = 2000
SCHEMA_DDL = (
    "corpus string, embedder string, source_hash string, chunk_id string, "
    "article_id bigint, piece int, section string, section_index int, text string, "
    "token_count int, text_hash string, article_content_hash string, "
    "model_onnx_sha256 string, tokenizer_sha256 string, vector array<float>"
)
COMPONENT_COUNT = 16
COMPONENT_COLUMNS = [f"component_{i:02d}" for i in range(1, COMPONENT_COUNT + 1)]
COMPONENT_DDL = "article_id bigint, " + ", ".join(
    f"{name} double" for name in COMPONENT_COLUMNS
)

# COMMAND ----------

# DBTITLE 1,Setup -- schema, model volume, audit log and article source
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{KNOWLEDGE_SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{KNOWLEDGE_SCHEMA}.{MODEL_VOLUME}")
if not spark.catalog.tableExists(AUDIT_TABLE):
    raise RuntimeError(
        f"{AUDIT_TABLE} not found: run databricks/setup/00_create_schemas.py first"
    )
parquet_files = [n for n in os.listdir(SOURCE_ROOT) if n.endswith(".parquet")]
assert parquet_files, f"no parquet files in {SOURCE_ROOT}"
print(f"OK  schema, volume and audit log ready; {len(parquet_files)} article files")

# COMMAND ----------

# DBTITLE 1,Articles -- read and keep the latest revision per article id
if "articles" in PARTS:
    articles = spark.read.parquet(SOURCE_ROOT).select(
        "id", "title", "revisionId", "revisionTimestamp", "text"
    )
    article_rows_read = articles.count()
    print(f"OK  rows read: {article_rows_read}")
    latest_window = Window.partitionBy("id").orderBy(
        F.col("revisionTimestamp").desc(), F.col("revisionId").desc()
    )
    latest = (
        articles.withColumn("_rank", F.row_number().over(latest_window))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )

# COMMAND ----------

# DBTITLE 1,Articles -- clean the text and split it into sections
if "articles" in PARTS:
    SECTIONS_TYPE = T.ArrayType(
        T.StructType(
            [
                T.StructField("index", T.IntegerType()),
                T.StructField("section", T.StringType()),
                T.StructField("text", T.StringType()),
            ]
        )
    )

    @F.pandas_udf(SECTIONS_TYPE)
    def split_text(texts: pd.Series) -> pd.Series:
        return texts.map(
            lambda t: [] if is_redirect(t or "") else split_sections(t or "")
        )

    article_frame = (
        latest.withColumn("sections", split_text(F.col("text")))
        .withColumn(
            "status",
            F.when(F.col("text").rlike(r"(?i)^\s*#redirect"), "redirect")
            .when(F.size("sections") == 0, "empty")
            .otherwise("kept"),
        )
        .withColumn("sections", F.when(F.col("status") == "kept", F.col("sections")))
        .select(
            F.col("id").alias("article_id"),
            "title",
            F.col("revisionId").alias("revision_id"),
            F.col("revisionTimestamp").alias("revision_timestamp"),
            "status",
            F.size("sections").alias("section_count"),
            "sections",
            F.lit(SNAPSHOT).alias("snapshot"),
        )
    )
    article_frame = add_knowledge_provenance(
        article_frame, "articles-only-parquet", RID
    )

# COMMAND ----------

# DBTITLE 1,Articles -- write wikipedia_article, gate and inspect
if "articles" in PARTS:
    written = write_table(article_frame, SILVER_TABLE)
    by_status = {
        r["status"]: r["n"]
        for r in written.groupBy("status").agg(F.count("*").alias("n")).collect()
    }
    distinct_ids = sum(by_status.values())
    sections_total = written.agg(F.sum("section_count")).first()[0] or 0
    print(by_status)
    check(
        COMPONENT,
        SOURCE,
        "kept_articles",
        by_status.get("kept", 0) > 0,
        detail=f"by_status={by_status}",
        metric_value=by_status.get("kept", 0),
        rid=RID,
    )
    finish_table(
        written,
        SILVER_TABLE,
        ["article_id"],
        {
            "rows_read": article_rows_read,
            "distinct_article_ids": distinct_ids,
            "duplicate_rows_removed": article_rows_read - distinct_ids,
            "articles_kept": by_status.get("kept", 0),
            "articles_redirect": by_status.get("redirect", 0),
            "articles_empty": by_status.get("empty", 0),
            "sections_total": int(sections_total),
            "snapshot": SNAPSHOT,
        },
        component=COMPONENT,
        rid=RID,
        gate="article_id_duplicates",
    )

# COMMAND ----------

# DBTITLE 1,Clickstream -- read, type the columns and keep one row per key
if "clickstream" in PARTS:
    click_schema = T.StructType(
        [
            T.StructField(name, T.StringType())
            for name in ("prev_id", "curr_id", "prev_title", "curr_title", "n", "type")
        ]
    )
    raw = spark.read.schema(click_schema).json(CLICKSTREAM_ROOT)
    click_rows_read = raw.count()
    print(f"OK  edges read: {click_rows_read}")
    click_key = ["prev_title", "curr_title", "edge_type"]
    key_window = Window.partitionBy(*click_key).orderBy(
        F.col("click_count").desc_nulls_last(), F.col("prev_id"), F.col("curr_id")
    )
    typed = raw.select(
        F.expr("try_cast(prev_id as bigint)").alias("prev_id"),
        F.expr("try_cast(curr_id as bigint)").alias("curr_id"),
        F.col("prev_title"),
        F.col("curr_title"),
        F.expr("try_cast(n as bigint)").alias("click_count"),
        F.col("type").alias("edge_type"),
    )
    deduplicated = (
        typed.withColumn("_rank", F.row_number().over(key_window))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )

# COMMAND ----------

# DBTITLE 1,Clickstream -- flag self-loops, write wikipedia_clickstream, gate, inspect
if "clickstream" in PARTS:
    same_id = F.coalesce(F.col("prev_id") == F.col("curr_id"), F.lit(False))
    same_title = F.coalesce(F.col("prev_title") == F.col("curr_title"), F.lit(False))
    click_frame = deduplicated.withColumn("is_self_loop", same_id | same_title)
    click_frame = add_knowledge_provenance(click_frame, "clickstream", RID)
    written = write_table(click_frame, CLICKSTREAM_TABLE)
    by_type = {
        str(r["edge_type"]): r["n"]
        for r in written.groupBy("edge_type").agg(F.count("*").alias("n")).collect()
    }
    click_total = sum(by_type.values())
    self_loops = written.filter(F.col("is_self_loop")).count()
    unparsed = written.filter(F.col("click_count").isNull()).count()
    print(by_type)
    check(
        COMPONENT,
        SOURCE,
        "link_edges_and_click_counts",
        by_type.get(LINK_TYPE, 0) > 0 and unparsed == 0,
        detail=f"link_edges={by_type.get(LINK_TYPE, 0)} unparsed_counts={unparsed}",
        metric_value=by_type.get(LINK_TYPE, 0),
        rid=RID,
    )
    finish_table(
        written,
        CLICKSTREAM_TABLE,
        click_key,
        {
            "edges_read": click_rows_read,
            "edges_written": click_total,
            "duplicate_edges_removed": click_rows_read - click_total,
            "edges_by_type": by_type,
            "self_loops": self_loops,
            "unparsed_click_counts": unparsed,
        },
        component=COMPONENT,
        rid=RID,
        gate="edge_key_duplicates",
    )

# COMMAND ----------

# DBTITLE 1,Selected -- match the terms in the title and the lead section
if "selected" in PARTS:
    terms = kc.load_terms(CORPUS_DIR / kc.WIKIPEDIA_ID / kc.TERMS_NAME)
    print(
        f"OK  rule version {terms.version}, {len(terms.pairs)} terms, "
        f"cap {terms.cap_per_term} per term"
    )
    kept = spark.table(SILVER_TABLE).filter(F.col("status") == "kept")
    lead = F.expr("try_element_at(sections, 1)")
    kept = kept.withColumn(
        "lead_text", F.when(lead["section"] == LEAD_NAME, lead["text"])
    )
    hits = [
        F.col("title").rlike(term_pattern(term))
        | F.coalesce(F.col("lead_text").rlike(term_pattern(term)), F.lit(False))
        for _, term in terms.pairs
    ]
    term_index = reduce(
        lambda rest, item: F.when(item[1], F.lit(item[0])).otherwise(rest),
        reversed(list(enumerate(hits))),
        F.lit(None).cast("int"),
    )
    matched = kept.withColumn("term_index", term_index).filter(
        F.col("term_index").isNotNull()
    )

# COMMAND ----------

# DBTITLE 1,Selected -- order the matches by a hash of the id, apply the cap and count
if "selected" in PARTS:
    rank_window = Window.partitionBy("term_index").orderBy("id_hash", "article_id")
    ranked = matched.withColumn(
        "id_hash", F.xxhash64(F.col("article_id").cast("string"))
    ).withColumn("rank", F.row_number().over(rank_window))
    selected = ranked.filter(F.col("rank") <= terms.cap_per_term)
    counts = (
        ranked.groupBy("term_index")
        .agg(
            F.count(F.lit(1)).alias("matched"),
            F.sum((F.col("rank") <= terms.cap_per_term).cast("long")).alias("kept"),
        )
        .collect()
    )
    per_term = {
        r["term_index"]: {"matched": r["matched"], "kept": r["kept"]} for r in counts
    }
    for index, (ecosystem, term) in enumerate(terms.pairs):
        stats = per_term.get(index, {"matched": 0, "kept": 0})
        print(
            f"  {ecosystem:<9} {term:<20} "
            f"matched {stats['matched']:>8}  kept {stats['kept']:>6}"
        )

# COMMAND ----------

# DBTITLE 1,Selected -- write wikipedia_selected, gate and inspect
if "selected" in PARTS:
    selected_frame = add_knowledge_provenance(
        selected.select(
            "article_id",
            "title",
            "revision_id",
            "revision_timestamp",
            "term_index",
            F.col("rank").alias("term_rank"),
            F.lit(terms.version).alias("rule_version"),
            F.lit(terms.file_hash).alias("terms_hash"),
            "sections",
            "snapshot",
        ),
        SILVER_TABLE.split(".")[-1],
        RID,
    )
    written = write_table(selected_frame, GOLD_TABLE)
    selected_total = written.count()
    print(f"OK  {selected_total} articles selected")
    check(
        COMPONENT,
        SOURCE,
        "selected_within_cap",
        0 < selected_total <= terms.cap_per_term * len(terms.pairs),
        detail=(
            f"selected={selected_total} cap_per_term={terms.cap_per_term} "
            f"terms={len(terms.pairs)}"
        ),
        metric_value=selected_total,
        rid=RID,
    )
    finish_table(
        written,
        GOLD_TABLE,
        ["article_id"],
        {
            "rule_version": terms.version,
            "terms_hash": terms.file_hash,
            "cap_per_term": terms.cap_per_term,
            "articles_selected": selected_total,
            "terms_without_match": sum(
                1
                for index in range(len(terms.pairs))
                if not per_term.get(index, {}).get("matched")
            ),
            "terms_at_cap": sum(
                1
                for index in range(len(terms.pairs))
                if per_term.get(index, {}).get("matched", 0) > terms.cap_per_term
            ),
            **{
                f"term:{ecosystem}/{term}": (
                    f"matched={per_term.get(index, {'matched': 0})['matched']} "
                    f"kept={per_term.get(index, {'kept': 0})['kept']}"
                )
                for index, (ecosystem, term) in enumerate(terms.pairs)
            },
        },
        component=COMPONENT,
        rid=RID,
        gate="article_id_duplicates",
    )

# COMMAND ----------

# DBTITLE 1,Edges -- keep the link edges between selected articles
if "edges" in PARTS:
    selected_articles = spark.table(GOLD_TABLE)
    selection_hashes = [
        r[0] for r in selected_articles.select("terms_hash").distinct().collect()
    ]
    assert len(selection_hashes) == 1, (
        f"selected articles hold {len(selection_hashes)} rule hashes"
    )
    selected_ids = selected_articles.select("article_id").distinct()
    print(f"OK  selected articles: {selected_ids.count()}")
    links = spark.table(CLICKSTREAM_TABLE).filter(
        (F.col("edge_type") == LINK_TYPE) & (~F.col("is_self_loop"))
    )
    link_count = links.count()
    previous_ids = F.broadcast(selected_ids.withColumnRenamed("article_id", "prev_id"))
    current_ids = F.broadcast(selected_ids.withColumnRenamed("article_id", "curr_id"))
    between = links.join(previous_ids, "prev_id", "inner").join(
        current_ids, "curr_id", "inner"
    )

# COMMAND ----------

# DBTITLE 1,Edges -- keep one row per article pair, write wikipedia_edges, gate, inspect
if "edges" in PARTS:
    pair_window = Window.partitionBy("prev_id", "curr_id").orderBy(
        F.col("click_count").desc(), F.col("prev_title"), F.col("curr_title")
    )
    edge_frame = (
        between.withColumn("_rank", F.row_number().over(pair_window))
        .filter(F.col("_rank") == 1)
        .select(
            F.col("prev_id").alias("prev_article_id"),
            F.col("curr_id").alias("curr_article_id"),
            F.col("prev_title"),
            F.col("curr_title"),
            "click_count",
        )
        .withColumn("selection_terms_hash", F.lit(selection_hashes[0]))
    )
    edge_frame = add_knowledge_provenance(
        edge_frame, CLICKSTREAM_TABLE.split(".")[-1], RID
    )
    written = write_table(edge_frame, EDGES_TABLE)
    edge_total = written.count()
    pair_rows = between.count()
    print(f"OK  edges kept: {edge_total}")
    outside = (
        written.join(
            selected_ids.withColumnRenamed("article_id", "prev_article_id"),
            "prev_article_id",
            "left_anti",
        ).count()
        + written.join(
            selected_ids.withColumnRenamed("article_id", "curr_article_id"),
            "curr_article_id",
            "left_anti",
        ).count()
    )
    check(
        COMPONENT,
        SOURCE,
        "edges_between_selected_articles",
        edge_total > 0 and outside == 0,
        detail=f"edges={edge_total} ends_outside_selection={outside}",
        metric_value=edge_total,
        rid=RID,
    )
    finish_table(
        written,
        EDGES_TABLE,
        ["prev_article_id", "curr_article_id"],
        {
            "link_edges_without_self_loops": link_count,
            "edges_with_both_ends_selected": pair_rows,
            "duplicate_pairs_removed": pair_rows - edge_total,
            "edges_written": edge_total,
            "selection_terms_hash": selection_hashes[0],
        },
        component=COMPONENT,
        rid=RID,
        gate="edge_pair_duplicates",
    )

# COMMAND ----------

# DBTITLE 1,Models -- gate the file hashes and load each embedding model on the CPU
embedders, model_hashes = {}, {}
for profile in ix.PROFILES.values():
    folder = f"{MODEL_ROOT}/{profile.id}"
    found, pinned = ix.volume_hashes(profile, folder)
    check(
        COMPONENT,
        SOURCE,
        f"model_files_match_hashes_{profile.slug}",
        found == pinned,
        detail=f"found={found} pinned={pinned}",
        rid=RID,
    )
    embedders[profile.slug] = ix.Embedder(folder, profile)
    model_hashes[profile.slug] = found
counter = ix.token_counter(f"{MODEL_ROOT}/{ix.MINILM.id}")

# COMMAND ----------

# DBTITLE 1,Chunks -- cut the curated units and the selected articles
chunk_jobs = []
if "chunks" in PARTS:
    curated = ix.read_curated(CORPUS_DIR, counter)
    curated_rows = [
        {
            "chunk_id": chunk.chunk_id,
            "article_id": None,
            "piece": chunk.metadata["piece"],
            "section": chunk.metadata["section"],
            "section_index": None,
            "text": chunk.text,
            "token_count": counter(chunk.text),
            "text_hash": kc.sha256_text(chunk.text),
            "article_content_hash": None,
        }
        for chunk in curated.chunks
    ]
    chunk_jobs.append((kc.CURATED_ID, curated.manifest["fingerprint"], curated_rows))

    selected = spark.table(GOLD_TABLE).select(
        "article_id", "title", "sections", "terms_hash"
    )
    selection_hashes = [
        r[0] for r in selected.select("terms_hash").distinct().collect()
    ]
    assert len(selection_hashes) == 1, (
        f"selected articles hold {len(selection_hashes)} rule hashes"
    )
    started = time.monotonic()
    wiki_rows, sections_read, left_out, dropped, read = [], 0, 0, 0, 0
    # One finished query per block: the server drops a query that stays idle while
    # the driver cuts the rows (as an open local iterator does).
    article_ids = sorted(r[0] for r in selected.select("article_id").collect())
    for start in range(0, len(article_ids), ARTICLE_BLOCK):
        block = article_ids[start : start + ARTICLE_BLOCK]
        in_block = F.col("article_id").between(block[0], block[-1])
        for article in selected.drop("terms_hash").filter(in_block).collect():
            sections = ix.normalize_sections(article["sections"])
            sections_read += len(sections)
            pieces, long_count, drop_count = ix.chunk_article(
                article["article_id"], article["title"], sections, counter
            )
            wiki_rows.extend(pieces)
            left_out += long_count
            dropped += drop_count
            read += 1
        print(f"  [cut] {read} of {len(article_ids)} articles, {len(wiki_rows)} chunks")
    chunk_jobs.append((kc.WIKIPEDIA_ID, selection_hashes[0], wiki_rows))
    print(
        f"OK  {len(curated_rows)} curated chunks; {len(wiki_rows)} chunks of "
        f"{read} articles in {time.monotonic() - started:.0f} s; link-list sections "
        f"dropped {dropped}, sentences left out {left_out}"
    )

# COMMAND ----------

# DBTITLE 1,Chunks -- functions of one corpus and model


def stored_pairs(table, where):
    """The (chunk id, text hash) pairs a table holds for a filter."""
    if not spark.catalog.tableExists(table):
        return set()
    rows = spark.table(table).filter(where).select("chunk_id", "text_hash")
    return {(r["chunk_id"], r["text_hash"]) for r in rows.collect()}


def stage_vectors(corpus_id, slug, source_hash, rows):
    """Embed what the staging table lacks, one block per write; returns the largest
    norm error and the seconds used."""
    hashes = model_hashes[slug]
    base = f"corpus = '{corpus_id}' AND embedder = '{slug}'"
    same = (
        f"{base} AND source_hash = '{source_hash}' "
        f"AND model_onnx_sha256 = '{hashes['model_onnx_sha256']}'"
    )
    wanted = {(r["chunk_id"], r["text_hash"]) for r in rows}
    done = stored_pairs(CHUNKS_STAGING_TABLE, same)
    if spark.catalog.tableExists(CHUNKS_STAGING_TABLE):
        stale = f"NOT ({same})" if done <= wanted else "true"
        spark.sql(f"DELETE FROM {CHUNKS_STAGING_TABLE} WHERE {base} AND {stale}")
        done = done if done <= wanted else set()
    todo = missing_rows(rows, done)
    print(f"  {corpus_id} {slug}: {len(rows)} chunks, {len(todo)} to embed")
    started, worst = time.monotonic(), 0.0
    for start in range(0, len(todo), WRITE_SLICE):
        block = todo[start : start + WRITE_SLICE]
        vectors, _, error = embed_with_norm(
            embedders[slug], [r["text"] for r in block], BATCH_SIZE
        )
        worst = max(worst, error)
        part = [
            {
                **row,
                **hashes,
                "corpus": corpus_id,
                "embedder": slug,
                "source_hash": source_hash,
                "vector": vectors[offset].tolist(),
            }
            for offset, row in enumerate(block)
        ]
        frame = add_knowledge_provenance(
            spark.createDataFrame(part, SCHEMA_DDL), corpus_id, RID
        )
        frame.write.mode("append").saveAsTable(CHUNKS_STAGING_TABLE)
        label = f"{corpus_id} {slug}"
        print(kc.progress_line(label, start + len(block), len(todo), started))
    return worst, time.monotonic() - started


def publish_vectors(corpus_id, slug, rows, norm_error):
    """Gate the staged rows of one corpus and model, then replace them in one step."""
    where = f"corpus = '{corpus_id}' AND embedder = '{slug}'"
    staged = spark.table(CHUNKS_STAGING_TABLE).filter(where)
    name = f"{corpus_id}_{slug}".replace("-", "_")
    gate_vector_norm(COMPONENT, SOURCE, f"vectors_normalised_{name}", norm_error, RID)
    gate_written_rows(
        COMPONENT,
        SOURCE,
        f"chunk_id_duplicates_{name}",
        staged,
        ["chunk_id"],
        len(rows),
        RID,
    )
    gate_vector_rows(
        COMPONENT,
        SOURCE,
        f"vector_size_and_token_limit_{name}",
        staged,
        ix.PROFILES[slug].dimension,
        ix.MAX_TOKENS,
        RID,
    )
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {CHUNKS_TABLE} AS "
        f"SELECT * FROM {CHUNKS_STAGING_TABLE} WHERE false"
    )
    spark.sql(
        f"INSERT INTO {CHUNKS_TABLE} REPLACE WHERE {where} "
        f"SELECT * FROM {CHUNKS_STAGING_TABLE} WHERE {where}"
    )
    print(f"OK  published: {corpus_id} {slug}, {len(rows)} rows")


# COMMAND ----------

# DBTITLE 1,Chunks -- embed, gate and publish each corpus and model
published = {}
if "chunks" in PARTS:
    for corpus_id, source_hash, rows in chunk_jobs:
        for profile in ix.corpus_profiles(corpus_id):
            slug = profile.slug
            where = (
                f"corpus = '{corpus_id}' AND embedder = '{slug}' "
                f"AND source_hash = '{source_hash}' "
                f"AND model_onnx_sha256 = '{model_hashes[slug]['model_onnx_sha256']}'"
            )
            wanted = {(r["chunk_id"], r["text_hash"]) for r in rows}
            if stored_pairs(CHUNKS_TABLE, where) == wanted:
                print(f"OK  {corpus_id} {slug}: already published, skipped")
                published[f"{corpus_id}:{slug}"] = "unchanged"
                continue
            norm_error, seconds = stage_vectors(corpus_id, slug, source_hash, rows)
            publish_vectors(corpus_id, slug, rows, norm_error)
            published[f"{corpus_id}:{slug}"] = (
                f"rows={len(rows)} embed_seconds={seconds:.0f}"
            )

# COMMAND ----------

# DBTITLE 1,Chunks -- drop the staging table, inspect and export findings
if "chunks" in PARTS:
    spark.sql(f"DROP TABLE IF EXISTS {CHUNKS_STAGING_TABLE}")
    inspect_and_export(
        spark.table(CHUNKS_TABLE),
        CHUNKS_TABLE,
        ["embedder", "chunk_id"],
        {
            "articles_read": read,
            "sections_read": sections_read,
            "link_list_sections_dropped": dropped,
            "sentences_left_out": left_out,
            "execution_provider": "CPUExecutionProvider",
            "selection_terms_hash": selection_hashes[0],
            **published,
        },
        component=COMPONENT,
        rid=RID,
    )

# COMMAND ----------

# DBTITLE 1,Entity leads -- cut and embed the first chunk of each linked lead
if "entity_leads" in PARTS:
    leads = (
        spark.table(ENTITY_LINK_TABLE)
        .filter(F.col("type_check_passed"))
        .select("article_id", "lead_text")
        .dropDuplicates(["article_id"])
        .toPandas()
    )
    lead_left_out, lead_rows = [], []
    for lead in leads.itertuples(index=False):
        pieces = ix.split_section(lead.lead_text, counter, lead_left_out.append)
        if pieces:
            lead_rows.append((int(lead.article_id), pieces[0]))
    lead_vectors, lead_seconds, lead_norm_error = embed_with_norm(
        embedders[ix.MINILM.slug], [text for _, text in lead_rows], BATCH_SIZE
    )
    print(
        f"OK  {len(lead_rows)} of {len(leads)} linked leads embedded in "
        f"{lead_seconds:.0f} s; sentences left out {len(lead_left_out)}"
    )
    gate_vector_norm(COMPONENT, SOURCE, "lead_vectors_normalised", lead_norm_error, RID)

# COMMAND ----------

# DBTITLE 1,Entity leads -- reduce to 16 components and write the Gold table
if "entity_leads" in PARTS:
    scores, variance_share = reduce_components(lead_vectors, COMPONENT_COUNT)
    print(f"OK  {COMPONENT_COUNT} components hold {variance_share:.1%} of the variance")
    component_frame = spark.createDataFrame(
        [
            (article_id, *[float(value) for value in scores[index]])
            for index, (article_id, _) in enumerate(lead_rows)
        ],
        COMPONENT_DDL,
    )
    component_frame = add_knowledge_provenance(
        component_frame, ENTITY_LINK_TABLE.split(".")[-1], RID
    )
    component_written = write_table(component_frame, ENTITY_COMPONENT_TABLE)

# COMMAND ----------

# DBTITLE 1,Entity leads -- gates, inspect and export findings
if "entity_leads" in PARTS:
    gate_written_rows(
        COMPONENT,
        SOURCE,
        "component_article_id_duplicates",
        component_written,
        ["article_id"],
        len(lead_rows),
        RID,
    )
    missing_component = F.greatest(
        *[F.col(name).isNull().cast("int") for name in COMPONENT_COLUMNS]
    )
    component_bad_rows = component_written.filter(missing_component > 0).count()
    check(
        COMPONENT,
        SOURCE,
        "lead_components_complete",
        component_bad_rows == 0,
        detail=f"bad_rows={component_bad_rows}",
        metric_value=component_bad_rows,
        rid=RID,
    )
    inspect_and_export(
        component_written,
        ENTITY_COMPONENT_TABLE,
        ["article_id"],
        {
            "leads_read": len(leads),
            "lead_chunks_embedded": len(lead_rows),
            "sentences_left_out": len(lead_left_out),
            "embed_seconds": round(lead_seconds),
            "execution_provider": "CPUExecutionProvider",
            "max_norm_error": lead_norm_error,
            "components": COMPONENT_COUNT,
            "component_variance_share": round(variance_share, 4),
            "model_onnx_sha256": model_hashes[ix.MINILM.slug]["model_onnx_sha256"],
            "tokenizer_sha256": model_hashes[ix.MINILM.slug]["tokenizer_sha256"],
        },
        component=COMPONENT,
        rid=RID,
    )

# COMMAND ----------

# DBTITLE 1,Write the buffered audit rows
flush_logs()
