# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # KNOWLEDGE -- WIKIPEDIA TABLES
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** November 2026
# MAGIC
# MAGIC **Purpose:** the four Wikipedia tables of the `knowledge` schema, each written,
# MAGIC gated and inspected in one cell. `articles` reads the `wikipedia-datasets`
# MAGIC article parquet in place, keeps the latest revision per article id, cleans the
# MAGIC wikitext and splits it into sections (`wikipedia_article`, one row per article
# MAGIC with a `status` of `kept`, `redirect` or `empty`). `clickstream` types the
# MAGIC clickstream JSON lines and keeps one row per previous title, current title and
# MAGIC type (`wikipedia_clickstream`). `selected` selects articles with the term lists
# MAGIC of `ai/knowledge_corpus/wikipedia/selection_terms.yml`: a term matches the title
# MAGIC or the lead section (whole word, any case), the first matching term owns the
# MAGIC article, each term keeps at most `cap_per_term` articles ordered by a hash of
# MAGIC the id (`wikipedia_selected`). `edges` keeps the `link` edges between selected
# MAGIC articles without self-loops (`wikipedia_edges`). `PARTS` names what to build;
# MAGIC after a change of the term lists run `selected` and `edges` only. The source
# MAGIC tables are never changed. Findings go to
# MAGIC `src/findings/knowledge_findings/wikipedia.md`.

# COMMAND ----------

# DBTITLE 1,Gold library (check, inspection, findings writer)
# MAGIC %run ../../gold/_gold_common

# COMMAND ----------

# DBTITLE 1,Wikipedia library
# MAGIC %run ./_wikipedia_common

# COMMAND ----------

# DBTITLE 1,Imports
from functools import reduce

import pandas as pd
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

# COMMAND ----------

# DBTITLE 1,Configuration
SOURCE = FINDINGS_SOURCE
COMPONENT = "knowledge/wikipedia/01_wikipedia_tables"
RID = knowledge_run_id()
# what to build, in order; the later parts read the tables of the earlier ones
PARTS = ("articles", "clickstream", "selected", "edges")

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

# DBTITLE 1,Clickstream -- flag self-loops, write wikipedia_clickstream, gate and inspect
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
        detail=f"link_edges={by_type.get(LINK_TYPE, 0)} unparsed_click_counts={unparsed}",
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
    terms = load_selection_terms()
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

# DBTITLE 1,Edges -- keep one row per article pair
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

# COMMAND ----------

# DBTITLE 1,Edges -- write wikipedia_edges, gate and inspect
if "edges" in PARTS:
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

# DBTITLE 1,Write the buffered audit rows
flush_logs()
