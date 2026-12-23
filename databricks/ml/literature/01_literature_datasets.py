# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # ML LITERATURE -- CITATION CLASS DATASET
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** December 2026
# MAGIC
# MAGIC **Purpose:** build the citation class dataset: a work is in the top quarter of the
# MAGIC citations per year of its publication year. The features are the facts of the work
# MAGIC when it appears; every citation count is part of the label. The notebook also
# MAGIC writes the contract, the split, the fit and the family rows.

# COMMAND ----------

# DBTITLE 1,ML library
# MAGIC %run ../_ml_lib

# COMMAND ----------

# DBTITLE 1,Configuration
ECO = "literature"
SOURCE = "openalex"
# works of the last two years are too young for a citation rate
FIRST_YEAR, LAST_YEAR = 2010, 2025
TOP_SHARE = 0.25
FRAMES, BLOCKS = {}, {}

# COMMAND ----------

# DBTITLE 1,Run identity and session time zone
rid = ml_run_id()
set_utc_session()

# COMMAND ----------

# DBTITLE 1,Read Gold -- the works
works = read_gold("literature_record", source=SOURCE).filter(
    F.col("record_kind") == "literature_work"
)

# COMMAND ----------

# DBTITLE 1,Citation class -- the rank inside the publication year is the label
# A work is in the top class when its citations per year reach the 75th percentile of
# the works of its own year, so the label does not follow the age of the work.
_rank = F.percent_rank().over(
    Window.partitionBy("publication_year").orderBy("citations_per_year")
)
FRAMES["citation_class"] = (
    works.filter(
        F.col("citations_per_year").isNotNull()
        & F.col("publication_year").between(FIRST_YEAR, LAST_YEAR)
    )
    .select(
        "work_id",
        F.make_date(F.col("publication_year"), F.lit(1), F.lit(1)).alias(
            "publication_date"
        ),
        "author_count",
        "topic_count",
        "reference_count",
        "abstract_length",
        "language",
        "journal_name",
        (_rank >= 1 - TOP_SHARE).alias("target_is_top_quarter_cited"),
    )
    .withColumn("provenance_tier", F.lit("constructed"))
)
BLOCKS["citation_class"] = [
    (
        "excluded_works",
        markdown_table(
            ["reason", "works"],
            [
                (
                    "published_after_the_last_year",
                    works.filter(F.col("publication_year") > LAST_YEAR).count(),
                ),
                (
                    "published_before_the_first_year",
                    works.filter(F.col("publication_year") < FIRST_YEAR).count(),
                ),
            ],
        ),
    )
]

# COMMAND ----------

# DBTITLE 1,Build the datasets -- contract, split, fit and the family rows
build_datasets(FRAMES, rid=rid, source=SOURCE, blocks=BLOCKS)

# COMMAND ----------

# DBTITLE 1,Summary
print_dataset_status(ECO, FRAMES)
