# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # EDA -- LITERATURE (GOLD)
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** December 2026
# MAGIC
# MAGIC **Purpose:** exploratory analysis of the literature data on the Gold tables, run
# MAGIC after Gold and before ML. `literature_gold.literature_record` holds the works and
# MAGIC their links in rows of their own (`record_kind`). Each section writes its findings
# MAGIC to `src/schemas/profiling/literature.md` (one section key per group).

# COMMAND ----------

# MAGIC %run ../_common

# COMMAND ----------

# MAGIC %md
# MAGIC ## EDA -- WORK AND LINK ROWS
# MAGIC
# MAGIC **Purpose:** Profile `literature_record`: nulls, constant columns, key, rates per
# MAGIC column kind, the fill of the link columns and the date-like columns, the rows of
# MAGIC each record kind and link type, the links per work and the works per publication
# MAGIC year -- as evidence.

# COMMAND ----------

# DBTITLE 1,Configuration, standard profile, record kinds and links per work
CATALOG = "energy_commerce_retail_media"
SCHEMA = "literature_gold"
SOURCE = "literature"
NB_KEY = "01_literature_records"
SECTION_TITLE = "Work and link rows (literature_record)"
RECORD = "literature_record"
TABLES = [RECORD]
FRAMES, *STD = open_group(CATALOG, SCHEMA, TABLES)
KINDS, PROFILES, KEYS, BOOLEANS, NUMERICS, COVERAGE = STD
WORKS = FRAMES[RECORD].filter(qcol("record_kind") == "literature_work")
LINKS = FRAMES[RECORD].filter(qcol("record_kind") != "literature_work")
RECORD_KINDS = value_counts(FRAMES[RECORD], "record_kind")
LINK_TYPES = value_counts(LINKS, "link_type")
PER_WORK = group_size_shares(LINKS, ["work_id"])
print("record kinds:", RECORD_KINDS)
print("link types:", LINK_TYPES)
print("link rows per work:", PER_WORK)

# COMMAND ----------

# DBTITLE 1,Works per year and the share of works with a title, an abstract and a DOI
YEARS = value_counts(WORKS, "publication_year", limit=40)
FILLED = (
    WORKS.agg(
        F.count(F.lit(1)).alias("works"),
        F.avg(qcol("title").isNotNull().cast("double")).alias("title"),
        F.avg(qcol("abstract").isNotNull().cast("double")).alias("abstract"),
        F.avg(qcol("doi").isNotNull().cast("double")).alias("doi"),
        F.avg((qcol("cited_by_count") > 0).cast("double")).alias("cited"),
        F.avg((qcol("topic_count") > 0).cast("double")).alias("with_topic"),
    )
    .first()
    .asDict()
)
print(FILLED)

# COMMAND ----------

# DBTITLE 1,Export profiling findings
kind_lines = [
    "- rows per record kind: "
    + ", ".join(f"{v}: {n:,} ({pct(s)})" for v, n, s in RECORD_KINDS),
    "- rows per link type: "
    + ", ".join(f"{v}: {n:,} ({pct(s)})" for v, n, s in LINK_TYPES),
    "- link rows per work, share of works: "
    + ", ".join(f"{k} {v}" for k, v in PER_WORK.items() if k != "groups"),
    f"- works with at least one link row: {PER_WORK['groups']:,}",
]
work_lines = [
    f"- work rows: {FILLED['works']:,}",
    "- share of works with a title: "
    + f"{pct(FILLED['title'])}, with an abstract: {pct(FILLED['abstract'])},"
    + f" with a DOI: {pct(FILLED['doi'])}",
    f"- share of works cited at least once: {pct(FILLED['cited'])};"
    + f" with at least one topic: {pct(FILLED['with_topic'])}",
    "- work rows per publication year: "
    + ", ".join(f"{v}: {n:,}" for v, n, _s in YEARS),
]
export_group(
    SOURCE,
    NB_KEY,
    SECTION_TITLE,
    STD,
    extra_blocks=[
        ("Record Kinds and Links", "\n".join(kind_lines)),
        ("Works", "\n".join(work_lines)),
    ],
    readiness=[
        (
            "Join multiplication (1:N / M:N expansion)",
            para(
                f"{PER_WORK['groups']:,} works carry the link rows; a join of the work",
                "columns to the link rows repeats a work by its links.",
            ),
        ),
        (
            "Split / entity leakage",
            para(
                "the work rows and the link rows of one work share `work_id`; a split",
                "by row puts one work in several splits unless the split is by work.",
            ),
        ),
    ],
    evidence={
        "Domain understanding": [
            f"{len(YEARS)} publication years, {FILLED['works']:,} works"
        ],
        "Relationships": [
            "link rows per work: "
            + ", ".join(f"{k} {v}" for k, v in PER_WORK.items() if k != "groups")
        ],
    },
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## EDA -- REFERENCE LINKS AND COVERAGE BIAS
# MAGIC
# MAGIC **Purpose:** The reference links point to other works. Measure how many of them
# MAGIC name a work that the collection holds, and how the link rows spread over the
# MAGIC works -- the limit of any citation study on this subset.

# COMMAND ----------

# DBTITLE 1,Reference coverage, rows per work and export
REFERENCE = LINKS.filter(qcol("link_type") == "referenced_work")
IN_COLLECTION = key_overlap(REFERENCE, "linked_id", WORKS, "work_id", normalise=False)
SPREAD = {
    "link rows per work": coverage_bias(rows_per_key(LINKS, "work_id")),
    "reference rows per linked work": coverage_bias(
        rows_per_key(REFERENCE, "linked_id")
    ),
}
print(IN_COLLECTION)
print(bias_block(SPREAD))
coverage_lines = [
    para(
        f"- reference links: {IN_COLLECTION['a_distinct']:,} distinct linked works,",
        f"{IN_COLLECTION['a_not_in_b']:,} of them are not in the collection",
        f"(match rate {IN_COLLECTION['a_share_in_b']}).",
    ),
    para(
        "- share of the collection's works that a reference names:",
        f"{IN_COLLECTION['b_share_in_a']}.",
    ),
]
write_profiling(
    SOURCE,
    "02_links_and_bias",
    "Reference links and coverage bias",
    [
        ("References Inside the Collection", "\n".join(coverage_lines)),
        ("Rows per Work", bias_block(SPREAD)),
        (
            "ML-Readiness Evidence",
            ml_readiness_block(
                [
                    (
                        "Survivorship / coverage bias",
                        para(
                            "the collection is a subset of OpenAlex, so a citation count",
                            "inside it is lower than the published one;",
                            f"{IN_COLLECTION['a_not_in_b']:,} linked works are outside.",
                        ),
                    ),
                    (
                        "Sample-vs-full divergence",
                        para(
                            "every count and rate is read from the whole table; no",
                            "sample is used. The table itself is a subset of the source.",
                        ),
                    ),
                ]
            ),
        ),
    ],
)
