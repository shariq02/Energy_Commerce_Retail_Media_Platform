# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # GOLD COMMERCE -- ENTITIES AND EVENTS
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** November 2026
# MAGIC
# MAGIC **Purpose:** the 6 `commerce_gold` tables: sessions (with the columns of their
# MAGIC user), products, `commerce_event` (REES46 view, cart and purchase events
# MAGIC and GA4 web events) and `commerce_event_item` (one row per item of a GA4
# MAGIC event), all with the conformed session, user and product keys;
# MAGIC `economic_statistic` (the German retail trade volume per month, with the
# MAGIC calendar attributes of its month, and the regional gross domestic product and
# MAGIC population per year); and `experiment_record` (the customers of the e-mail
# MAGIC experiment and the results of the product experiments). `record_kind` names the
# MAGIC Silver table of a row in the last two. The last cells check that every Silver
# MAGIC event, item, statistic and experiment row is in a Gold table and that every
# MAGIC Silver commerce table feeds a Gold table.

# COMMAND ----------

# DBTITLE 1,Common library
# MAGIC %run ../../_common

# COMMAND ----------

# DBTITLE 1,Configuration
SOURCE = "rees46"
COMPONENT = "gold/commerce/01_commerce"
RID = gold_run_id()
GATE = {"source": SOURCE, "component": COMPONENT, "rid": RID}
COMMON = {**GATE, "schema": gold_schema_for(SOURCE)}
ENTITY_KEYS = {"commerce_session": "session_key", "commerce_product": "product_key"}
# table -> (parent table, join column, column prefix): the parent columns are joined in
PARENTS = {"commerce_session": ("commerce_user", "user_key", "user_")}
# Gold table -> the Silver tables it is built from
GOLD_FEEDS = {
    "commerce_session": ("commerce_session", "commerce_user"),
    "commerce_product": ("commerce_product",),
    "commerce_event": ("commerce_event",),
    "commerce_event_item": ("ga4_event_item",),
    "economic_statistic": ("retail_trade_index", "region_statistic"),
    "experiment_record": ("email_experiment_customer", "product_experiment_result"),
}
RECORD = ["source_record_id"]
TABLES = {}

# COMMAND ----------

# DBTITLE 1,Read Silver
entities = {
    table: from_silver(read_silver(table))
    for table in (*ENTITY_KEYS, *(p[0] for p in PARENTS.values()))
}
commerce_event = from_silver(read_silver("commerce_event"))
event_item = from_silver(read_silver("ga4_event_item"))
retail_trade = from_silver(read_silver("retail_trade_index"))
region_statistic = from_silver(read_silver("region_statistic"))
email_customer = from_silver(read_silver("email_experiment_customer"))
experiment_result = from_silver(read_silver("product_experiment_result"))
# `year` has the type of the year of the regional statistics
dim_date = read_shared_conformed("dim_date").select(
    "calendar_date",
    "date_key",
    F.col("year").cast("int").alias("year"),
    "quarter",
    "month",
    "month_name",
)

# COMMAND ----------

# DBTITLE 1,Transform -- commerce_session (with its user) and commerce_product
for table, key in ENTITY_KEYS.items():
    frame = entities[table]
    if table in PARENTS:
        parent, on, prefix = PARENTS[table]
        frame = with_parent(frame, entities[parent], on=on, prefix=prefix)
    TABLES[table] = (add_provenance(frame, SOURCE, RID), [key])

# COMMAND ----------

# DBTITLE 1,Transform -- commerce_event (keys as in Silver commerce)
user_id = F.coalesce(F.col("user_id"), F.col("user_pseudo_id"))
session_id = F.coalesce(F.col("user_session"), F.col("session_id").cast("string"))
events = (
    commerce_event.withColumn(
        "session_key", sha_key("source_system", user_id, session_id)
    )
    .withColumn("user_key", sha_key("source_system", user_id))
    .withColumn(
        "product_key",
        F.when(F.col("product_id").isNotNull(), sha_key("source_system", "product_id")),
    )
)
TABLES["commerce_event"] = (add_provenance(events, SOURCE, RID), ["event_key"])

# COMMAND ----------

# DBTITLE 1,Transform -- commerce_event_item (the keys of its event, the product key)
# item_id is a campaign id on promotions: only a product item has a product key
# (only GA4 events have items, so the REES46 events are not read here)
item_events = events.filter(F.col("source_system") == "ga4")
items = event_item.join(
    item_events.select("event_key", "session_key", "user_key"), "event_key", "left"
).withColumn(
    "product_key",
    F.when(
        (F.col("item_context") == "product") & F.col("item_id").isNotNull(),
        sha_key("source_system", "item_id"),
    ),
)
TABLES["commerce_event_item"] = (
    add_provenance(items, SOURCE, RID),
    ["event_key", "item_ordinal"],
)

# COMMAND ----------

# DBTITLE 1,Transform -- economic_statistic (retail trade months and regional years)
retail_months = with_parent(
    retail_trade,
    dim_date,
    on="observation_month",
    parent_key="calendar_date",
    prefix="",
)
statistics, grain = typed_table(
    {
        "retail_trade_index": (retail_months, RECORD),
        "region_statistic": (region_statistic, RECORD),
    }
)
TABLES["economic_statistic"] = (add_provenance(statistics, "eurostat", RID), grain)

# COMMAND ----------

# DBTITLE 1,Transform -- experiment_record (e-mail customers, product experiment results)
experiments, grain = typed_table(
    {
        "email_experiment_customer": (email_customer, RECORD),
        "product_experiment_result": (experiment_result, RECORD),
    }
)
TABLES["experiment_record"] = (add_provenance(experiments, "hillstrom", RID), grain)

# COMMAND ----------

# DBTITLE 1,Write -- every table
write_tables(TABLES, **COMMON)

# COMMAND ----------

# DBTITLE 1,Grain gate -- every written table
gate_tables(TABLES, **COMMON)

# COMMAND ----------

# DBTITLE 1,Inspect and export -- every table
inspect_tables(TABLES, findings="commerce", **COMMON)

# COMMAND ----------

# DBTITLE 1,Validation -- tables have rows and the Gold tables hold every Silver row
validate_tables(TABLES, **COMMON)
check_row_counts(
    {
        "commerce_event": [commerce_event],
        "commerce_event_item": [event_item],
        "economic_statistic": [retail_trade, region_statistic],
        "experiment_record": [email_customer, experiment_result],
    },
    **COMMON,
)

# COMMAND ----------

# DBTITLE 1,Validation -- every Silver commerce table feeds a Gold table
check_every_table_feeds(GOLD_FEEDS, COMMERCE_SILVER_SCHEMAS, **GATE)
