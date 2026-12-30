# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # EDA -- COMMERCE (GOLD)
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** August 2026
# MAGIC
# MAGIC **Purpose:** explore the commerce Gold tables before ML and write the findings to
# MAGIC `src/schemas/profiling/<source>.md`.

# COMMAND ----------

# MAGIC %run ../_common

# COMMAND ----------

# MAGIC %md
# MAGIC ## EDA -- EVENT, SESSION, PRODUCT, STATISTIC AND EXPERIMENT TABLES
# MAGIC
# MAGIC **Purpose:** Profile the commerce Gold tables: nulls, constants, keys and coverage.

# COMMAND ----------

# DBTITLE 1,Standard EDA of the table groups
run_groups(
    CATALOG,
    "commerce",
    [
        {
            "schema": "commerce_gold",
            "nb_key": "01_events",
            "title": "Event and event item tables",
            "tables": ["commerce_event", "commerce_event_item"],
        },
        {
            "schema": "commerce_gold",
            "nb_key": "02_sessions_products_and_trade",
            "title": "Session, product, statistic and experiment tables",
            "tables": [
                "commerce_session",
                "commerce_product",
                "economic_statistic",
                "experiment_record",
            ],
        },
    ],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## EDA -- COMMERCE LINKS AND COVERAGE BIAS
# MAGIC
# MAGIC **Purpose:** Check the keys between the tables and the spread over the products.

# COMMAND ----------

# DBTITLE 1,Link checks, item rows per product and export
GOLD = "commerce_gold"
LINKS = [
    (GOLD, "commerce_event", "session_key", GOLD, "commerce_session", "session_key"),
    (GOLD, "commerce_event", "product_key", GOLD, "commerce_product", "product_key"),
    (GOLD, "commerce_event_item", "event_key", GOLD, "commerce_event", "event_key"),
    (
        GOLD,
        "commerce_event_item",
        "product_key",
        GOLD,
        "commerce_product",
        "product_key",
    ),
]
BLOCKS = link_bias_blocks(
    CATALOG,
    LINKS,
    [("commerce_event_item per product", GOLD, "commerce_event_item", "product_key")],
    "Links between commerce tables",
    "Item rows per product",
)
write_profiling(
    "commerce", "03_links_and_bias", "Commerce links and coverage bias", BLOCKS
)
