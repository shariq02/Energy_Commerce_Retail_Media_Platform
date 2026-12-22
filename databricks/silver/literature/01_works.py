# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # SILVER -- WORKS (LITERATURE)
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** December 2026
# MAGIC
# MAGIC **Purpose:** the OpenAlex works in `literature_work` (one row per work), and
# MAGIC their authors, topics and referenced works in `literature_work_link` (one row
# MAGIC per link, in the order of the source).

# COMMAND ----------

# DBTITLE 1,Common library
# MAGIC %run ../../_common

# COMMAND ----------

# DBTITLE 1,Imports
from functools import reduce
from operator import and_

from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Configuration
SOURCE = "openalex"
COMPONENT = "silver/literature/01_works"
FINDINGS = "literature"
RID = run_id()
start_log_batch()  # the log rows are appended once, in the last cell or on a failure
WORKS_BT = "openalex_works"
TOPICS_BT = "openalex_topics"
LIST_COLUMNS = ("topic_ids", "author_ids", "author_names", "referenced_works")

# COMMAND ----------

# DBTITLE 1,Session time zone
ensure_utc_session()

# COMMAND ----------

# DBTITLE 1,Read Bronze -- works, one row per work, with their id lists and themes


def theme_pattern(terms):
    """A pattern of any of the terms; a word may have an ending (`price`, `pricing`)
    and the words of a term are joined by spaces or hyphens."""
    words = (
        r"\w*[\s-]+".join(term.replace("-", " ").split()) + r"\w*" for term in terms
    )
    return rf"\b(?:{'|'.join(words)})"


def openalex_id(column):
    """The id without the address in front of it (`https://openalex.org/W1`)."""
    return F.regexp_replace(column, r"^https://openalex\.org/", "")


works_bronze = read_bronze(WORKS_BT)
works_kept, works_quarantine = resolve_conflicts(
    works_bronze,
    ["id"],
    [c for c in works_bronze.columns if c != "id"],
    bronze_table=WORKS_BT,
)
write_quarantine(
    works_quarantine.withColumn("source_system", F.lit(SOURCE)), RID, WORKS_BT
)
works_reconciliation = reconciliation_stats(works_bronze, works_kept, works_quarantine)
lists = {c: F.from_json(F.col(c), "array<string>") for c in LIST_COLUMNS}
for column, parsed in lists.items():
    register_lenient(
        f"{WORKS_BT}.{column}", works_bronze, F.col(column), parsed, column
    )
works = works_kept.withColumns(lists).withColumn("work_id", openalex_id(F.col("id")))

# The search themes that the title or the abstract meets, in the words of the search.
work_text = F.lower(F.concat_ws(". ", "title", "abstract"))
themes = [
    F.when(
        reduce(and_, [work_text.rlike(theme_pattern(terms)) for terms in needed]),
        F.lit(theme),
    )
    for theme, needed in LITERATURE_SEARCH_THEMES.items()
]
works = works.withColumn(
    "search_themes", F.filter(F.array(*themes), lambda theme: theme.isNotNull())
)

# COMMAND ----------

# DBTITLE 1,Transform -- literature_work


def list_count(column):
    return F.when(F.col(column).isNull(), 0).otherwise(F.size(F.col(column)))


cited_works = (
    works.select("work_id", F.explode("referenced_works").alias("_cited"))
    .select("work_id", openalex_id(F.col("_cited")).alias("_cited_id"))
    .distinct()
    .groupBy("_cited_id")
    .agg(F.count(F.lit(1)).alias("_collection_citations"))
)
# full years since the publication year, at least one
years_since = F.greatest(
    F.year(F.current_date()) - F.col("publication_year").cast("int"), F.lit(1)
)
literature_work = works.join(
    cited_works, F.col("work_id") == F.col("_cited_id"), "left"
).select(
    "work_id",
    F.regexp_replace("doi", r"^https://doi\.org/", "").alias("doi"),
    "title",
    "abstract",
    "language",
    F.col("journal").alias("journal_name"),
    "publication_year",
    "cited_by_count",
    list_count("author_ids").alias("author_count"),
    list_count("topic_ids").alias("topic_count"),
    list_count("referenced_works").alias("reference_count"),
    list_count("search_themes").alias("search_theme_count"),
    (F.col("cited_by_count").cast("double") / years_since).alias("citations_per_year"),
    F.coalesce("_collection_citations", F.lit(0)).alias(
        "citations_from_collection_count"
    ),
    F.length("abstract").alias("abstract_length"),
    F.col("work_id").alias("source_record_id"),
)
literature_work = conform(
    add_semantic_provenance(literature_work, SOURCE, WORKS_BT, RID),
    LITERATURE_STRUCTURES["literature_work"],
)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- literature_work
written_works = write_inspect_export(
    literature_work,
    "literature_work",
    source=SOURCE,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["work_id"],
    writer=write_semantic,
    skip_distinct=frozenset({"title", "abstract"}),
    strict=True,
    expected_rows=works_bronze.select("id").distinct().count(),
    extra_blocks=[
        (
            f"dedup/conflict reconciliation -- {WORKS_BT}",
            dict_to_markdown_row(works_reconciliation),
        )
    ],
)

# COMMAND ----------

# DBTITLE 1,Transform -- literature_work_link (authors, topics, references, themes)


def links_of(link_type, ids, names=None):
    """One row per id of a list, numbered from 1; `names` is a list in the same
    order."""
    exploded = works.select(
        "work_id",
        *([F.col(names).alias("_names")] if names else []),
        F.posexplode(ids).alias("_position", "_id"),
    )
    name = F.get("_names", F.col("_position")) if names else F.lit(None)
    return exploded.select(
        "work_id",
        F.lit(link_type).alias("link_type"),
        (F.col("_position") + 1).alias("link_ordinal"),
        openalex_id(F.col("_id")).alias("linked_id"),
        name.cast("string").alias("linked_name"),
    )


collection = written_works.select(
    F.col("work_id").alias("linked_id"), F.lit(True).alias("_in_collection")
)
topic_names = (
    read_bronze(TOPICS_BT)
    .groupBy(openalex_id(F.col("id")).alias("linked_id"))
    .agg(F.min("display_name").alias("_topic_name"))
)
is_reference = F.col("link_type") == "referenced_work"
is_topic = F.col("link_type") == "topic"
links = (
    links_of("author", "author_ids", "author_names")
    .unionByName(links_of("topic", "topic_ids"))
    .unionByName(links_of("referenced_work", "referenced_works"))
    .unionByName(links_of("search_theme", "search_themes", "search_themes"))
    .join(F.broadcast(collection), "linked_id", "left")
    .join(F.broadcast(topic_names), "linked_id", "left")
    .withColumn(
        "linked_name",
        F.when(is_topic, F.col("_topic_name")).otherwise(F.col("linked_name")),
    )
    .withColumn(
        "linked_work_is_in_collection",
        F.when(is_reference, F.col("_in_collection").isNotNull()),
    )
    .withColumn("source_record_id", sha_key("work_id", "link_type", "link_ordinal"))
)
links = conform(
    add_semantic_provenance(links, SOURCE, WORKS_BT, RID),
    LITERATURE_STRUCTURES["literature_work_link"],
)
link_total = written_works.agg(
    F.sum(
        F.col("author_count")
        + F.col("topic_count")
        + F.col("reference_count")
        + F.col("search_theme_count")
    )
).first()[0]

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- literature_work_link
write_inspect_export(
    links,
    "literature_work_link",
    source=SOURCE,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["work_id", "link_type", "link_ordinal"],
    writer=write_semantic,
    strict=True,
    expected_rows=link_total,
    extra_checks={
        "rows_by_link_type": lambda t: {
            r["link_type"]: r["count"] for r in t.groupBy("link_type").count().collect()
        },
        "references_inside_the_collection": lambda t: t.filter(
            F.col("linked_work_is_in_collection")
        ).count(),
        "topics_without_a_name": lambda t: t.filter(
            (F.col("link_type") == "topic") & F.col("linked_name").isNull()
        ).count(),
        "works_without_a_search_theme": written_works.filter(
            F.col("search_theme_count") == 0
        ).count(),
    },
)

# COMMAND ----------

# DBTITLE 1,Check and export -- rejected values of the id lists
export_rejected_values(FINDINGS, COMPONENT)
stop_log_batch()
