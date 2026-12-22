# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # SILVER -- COMMERCE EVENTS (COMMERCE)
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** November 2026
# MAGIC
# MAGIC **Purpose:** the REES46 shop events and the GA4 web analytics events in one table
# MAGIC (`commerce_event`, one row per event), and the GA4 event items as rows
# MAGIC (`ga4_event_item`, one row per item of an event). The REES46 category path is
# MAGIC three columns. The GA4 event parameters and transaction fields are columns.
# MAGIC The sessions, users and products (`commerce_session`, `commerce_user`,
# MAGIC `commerce_product`) carry their counts, sums and first and last event. The
# MAGIC German retail trade volume index is `retail_trade_index` (one row per month). The
# MAGIC e-mail experiment is `email_experiment_customer` (one row per customer), the
# MAGIC product experiments are `product_experiment_result` (one row per test, variant,
# MAGIC metric and time), the regional statistics are `region_statistic` (one row per
# MAGIC region, unit and year).

# COMMAND ----------

# DBTITLE 1,Common library
# MAGIC %run ../../_common

# COMMAND ----------

# DBTITLE 1,Imports
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# DBTITLE 1,Configuration
COMPONENT = "silver/commerce/01_commerce_events"
FINDINGS = "commerce"
RID = run_id()
start_log_batch()  # the log rows are appended once, in the last cell or on a failure

REES46 = "rees46"
REES46_BT = "rees46_events"
REES46_KEY = ["user_session", "product_id", "event_type", "event_time"]
REES46_CONTENT = ["category_id", "category_code", "brand", "price", "user_id"]
# Same (user, session, second) repeated more often than this -> bot burst.
BOT_BURST_EVENTS = 20

GA4 = "ga4"
GA4_BT = "ga4_events"
GA4_KEY = ["event_date", "event_timestamp", "user_pseudo_id", "event_name"]
GA4_CONTENT = ["event_params", "ecommerce", "items", "geo_country"]
UNSET = ("(not set)", "(none)", "")
PROMOTION_EVENTS = ("view_promotion", "select_promotion")
# output column -> (event_params key, value field); closed 6-key vocabulary
PARAMS = {
    "session_id": ("ga_session_id", "int_value"),
    "session_number": ("ga_session_number", "int_value"),
    "page_location": ("page_location", "string_value"),
    "page_title": ("page_title", "string_value"),
    "search_term": ("search_term", "string_value"),
    "unique_search_term": ("unique_search_term", "int_value"),
}

# COMMAND ----------

# DBTITLE 1,Session time zone
ensure_utc_session()

# COMMAND ----------

# DBTITLE 1,Read Bronze -- REES46 events, deduplicated
rees46_bronze = read_bronze(REES46_BT)
_typed = (
    rees46_bronze.withColumn("event_timestamp_native", F.col("event_time"))
    .withColumn("event_time", F.col("event_time").cast("timestamp"))
    .withColumn("price", F.col("price").cast("double"))
)
_kept, _q = resolve_conflicts(
    _typed, REES46_KEY, REES46_CONTENT, bronze_table=REES46_BT
)
write_quarantine(_q.withColumn("source_system", F.lit(REES46)), RID, REES46_BT)
# The kept rows are read three times below: store them once.
_kept = store_temporary(_kept, f"{REES46_BT}_deduplicated")
_q = spark.table(QUARANTINE_TABLE).filter(quarantine_filter(REES46_BT))
rees46_reconciliation = reconciliation_stats(rees46_bronze, _kept, _q)

# COMMAND ----------

# DBTITLE 1,Transform -- REES46 events (time, category path columns, flags)
_path = F.split(F.col("category_code"), r"\.")
_burst = Window.partitionBy("user_id", "user_session", "event_timestamp_utc")
_ids_per_code = _kept.groupBy("category_code").agg(
    F.countDistinct("category_id").alias("_ids_per_code")
)
rees46_events = (
    _kept.withColumn("event_timestamp_utc", F.col("event_time"))
    .withColumn(
        "event_timestamp_project",
        F.from_utc_timestamp("event_timestamp_utc", PROJECT_TZ),
    )
    .withColumn("local_date", F.to_date("event_timestamp_project"))
    .withColumn("utc_date", F.to_date("event_timestamp_utc"))
    .withColumn("currency_unknown", F.lit(True))
    .withColumn("category_l1", F.get(_path, 0))
    .withColumn("category_l2", F.get(_path, 1))
    .withColumn("category_l3", F.get(_path, 2))
    .join(F.broadcast(_ids_per_code), "category_code", "left")
    .withColumn("key_conflict_resolved", F.col("_had_key_conflict"))
    .withColumn(
        "bot_burst_suspected", F.count(F.lit(1)).over(_burst) > BOT_BURST_EVENTS
    )
    .withColumn("category_code_ambiguous", F.col("_ids_per_code") > 1)
    .withColumn("measurement_basis", F.lit("shop_event_log"))
    .withColumn("event_key", sha_key(F.lit(REES46), *REES46_KEY))
    .withColumn("source_record_id", F.col("event_key"))
)
rees46_events = add_semantic_provenance(rees46_events, REES46, REES46_BT, RID)

# COMMAND ----------

# DBTITLE 1,Read Bronze -- GA4 events, deduplicated


def unset_to_null(col):
    return F.when(col.isin(*UNSET), F.lit(None)).otherwise(col)


ga4_bronze = read_bronze(GA4_BT)
# The device, traffic and region columns exist after the re-export of GA4 only.
GA4_CONTEXT_PRESENT = [c for c in GA4_CONTEXT if c in ga4_bronze.columns]
_kept_ga4, _q_ga4 = resolve_conflicts(
    ga4_bronze,
    GA4_KEY,
    [*GA4_CONTENT, *GA4_CONTEXT_PRESENT],
    bronze_table=GA4_BT,
)
_ecommerce_fields = {f.name for f in ga4_bronze.schema["ecommerce"].dataType.fields}
write_quarantine(_q_ga4.withColumn("source_system", F.lit(GA4)), RID, GA4_BT)
ga4_reconciliation = reconciliation_stats(ga4_bronze, _kept_ga4, _q_ga4)

# COMMAND ----------

# DBTITLE 1,Transform -- GA4 events (parameters and transaction fields as columns)
# event_timestamp is UTC microseconds.
base = (
    _kept_ga4.withColumn("event_key", sha_key(F.lit(GA4), *GA4_KEY))
    .withColumn("event_date_native", F.col("event_date").cast("string"))
    .withColumn("event_timestamp_native", F.col("event_timestamp").cast("string"))
    .withColumn(
        "event_timestamp_utc", F.timestamp_micros(F.col("event_timestamp").cast("long"))
    )
    .withColumn(
        "event_timestamp_project",
        F.from_utc_timestamp("event_timestamp_utc", PROJECT_TZ),
    )
    .withColumn("local_date", F.to_date("event_timestamp_project"))
    .withColumn("utc_date", F.to_date("event_timestamp_utc"))
)
_int_params = F.map_from_entries(
    F.transform("event_params", lambda x: F.struct(x["key"], x["value"]["int_value"]))
)
_str_params = F.map_from_entries(
    F.transform(
        "event_params", lambda x: F.struct(x["key"], x["value"]["string_value"])
    )
)
ga4_events = base
for out_col, (key, field) in PARAMS.items():
    source_map = _int_params if field == "int_value" else _str_params
    ga4_events = ga4_events.withColumn(out_col, source_map[F.lit(key)])
ga4_events = (
    ga4_events.withColumn(
        "transaction_id", unset_to_null(F.col("ecommerce.transaction_id"))
    )
    .withColumn("purchase_revenue", F.col("ecommerce.purchase_revenue"))
    .withColumn("unique_items", F.col("ecommerce.unique_items"))
    .withColumn("total_item_quantity", F.col("ecommerce.total_item_quantity"))
    .withColumn("key_conflict_resolved", F.col("_had_key_conflict"))
    .withColumn("measurement_basis", F.lit("web_analytics_event"))
    .withColumn("source_record_id", F.col("event_key"))
)
for _field in ("tax_value", "shipping_value", "refund_value"):
    if _field in _ecommerce_fields:
        ga4_events = ga4_events.withColumn(_field, F.col(f"ecommerce.{_field}"))
ga4_events = add_semantic_provenance(ga4_events, GA4, GA4_BT, RID)

# COMMAND ----------

# DBTITLE 1,Transform -- GA4 event items (item_id is a campaign id on promotions)
ga4_items = (
    base.select(
        "event_key",
        "event_name",
        "event_timestamp_utc",
        "user_pseudo_id",
        F.posexplode("items").alias("item_ordinal", "item"),
    )
    .select(
        "event_key",
        "event_name",
        "event_timestamp_utc",
        "user_pseudo_id",
        "item_ordinal",
        unset_to_null(F.col("item.item_id")).alias("item_id"),
        unset_to_null(F.col("item.item_name")).alias("item_name"),
        unset_to_null(F.col("item.item_category")).alias("item_category"),
        F.col("item.price").alias("price"),
        F.col("item.quantity").alias("quantity"),
        F.col("item.item_revenue").alias("item_revenue"),
    )
    .withColumn(
        "item_context",
        F.when(F.col("event_name").isin(*PROMOTION_EVENTS), "promotion").otherwise(
            "product"
        ),
    )
    .withColumn("source_record_id", sha_key("event_key", "item_ordinal"))
)
ga4_items = conform(
    add_semantic_provenance(ga4_items, GA4, GA4_BT, RID), GA4_EVENT_ITEM_COLUMNS
)
commerce_event = conform(rees46_events, COMMERCE_EVENT_COLUMNS).unionByName(
    conform(ga4_events, COMMERCE_EVENT_COLUMNS)
)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- commerce_event
written_events = write_inspect_export(
    commerce_event,
    "commerce_event",
    source=REES46,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["event_key"],
    writer=write_semantic,
    extra_checks=structure_extra_checks,
    extra_blocks=[
        (
            f"dedup/conflict reconciliation -- {REES46_BT}",
            dict_to_markdown_row(rees46_reconciliation),
        ),
        (
            f"dedup/conflict reconciliation -- {GA4_BT}",
            dict_to_markdown_row(ga4_reconciliation),
        ),
    ],
)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- ga4_event_item
written_items = write_inspect_export(
    ga4_items,
    "ga4_event_item",
    source=GA4,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["source_record_id"],
    writer=write_semantic,
)

# COMMAND ----------

# DBTITLE 1,Transform -- commerce_session (one row per session, counts per event name)


def name_counts(name_col):
    """One count column per REES46 event type and GA4 event name."""
    return [
        F.sum(F.when(name_col == name, 1).otherwise(0))
        .cast("bigint")
        .alias(f"{name}_event_count")
        for name in COMMERCE_EVENT_NAMES
    ]


def earliest(column, *order):
    """The first value of a column that is not empty, in a fixed order."""
    keys = F.struct(*(order or ("event_timestamp_utc", "event_key")))
    return F.min_by(column, F.when(F.col(column).isNotNull(), keys)).alias(column)


def with_row_provenance(df, key):
    """Provenance that keeps the per-row source_system of the events."""
    df = df.withColumnRenamed("source_system", "_origin")
    df = add_semantic_provenance(df, REES46, None, RID, key)
    return df.withColumn("source_system", F.col("_origin"))


events = (
    written_events.withColumn(
        "source_user_id", F.coalesce(F.col("user_id"), F.col("user_pseudo_id"))
    )
    .withColumn(
        "source_session_id",
        F.coalesce(F.col("user_session"), F.col("session_id").cast("string")),
    )
    .withColumn("_name", F.coalesce(F.col("event_type"), F.col("event_name")))
    .withColumn(
        "_revenue",
        F.coalesce(
            F.col("purchase_revenue"),
            F.when(F.col("event_type") == "purchase", F.col("price")),
        ),
    )
)
SHARED_SUMS = [
    F.min("event_timestamp_utc").alias("first_event_utc"),
    F.max("event_timestamp_utc").alias("last_event_utc"),
    F.count(F.lit(1)).alias("event_count"),
    *name_counts(F.col("_name")),
    F.countDistinct("product_id").alias("distinct_product_count"),
    F.countDistinct("transaction_id").alias("transaction_count"),
    F.sum("_revenue").alias("revenue"),
    F.max(F.coalesce(F.col("currency_unknown"), F.lit(False))).alias(
        "currency_unknown"
    ),
    *[earliest(c) for c in dict.fromkeys(("geo_country", *GA4_CONTEXT))],
    F.min("measurement_basis").alias("measurement_basis"),
    F.min("source_dataset").alias("source_dataset"),
]
sessions = (
    events.groupBy("source_system", "source_user_id", "source_session_id")
    .agg(
        F.max("session_number").alias("session_number"),
        F.min("event_timestamp_project").alias("_first_project"),
        F.min(
            F.when(
                F.col("_name").isin("cart", "add_to_cart"), F.col("event_timestamp_utc")
            )
        ).alias("_first_cart"),
        F.countDistinct("category_id").alias("distinct_category_count"),
        F.countDistinct("price").alias("distinct_price_count"),
        F.max(F.coalesce(F.col("bot_burst_suspected"), F.lit(False))).alias(
            "bot_burst_suspected"
        ),
        *SHARED_SUMS,
    )
    .withColumn("local_date", F.to_date("_first_project"))
    .withColumn("utc_date", F.to_date("first_event_utc"))
    .withColumn(
        "duration_seconds",
        F.col("last_event_utc").cast("double")
        - F.col("first_event_utc").cast("double"),
    )
    .withColumn("start_hour", F.hour("_first_project"))
    .withColumn("start_weekday", F.dayofweek("_first_project"))
    .withColumn(
        "seconds_to_first_cart",
        F.col("_first_cart").cast("double") - F.col("first_event_utc").cast("double"),
    )
    .withColumn(
        "mean_event_gap_seconds",
        F.col("duration_seconds") / F.nullif(F.col("event_count") - 1, F.lit(0)),
    )
    .withColumn(
        "session_key", sha_key("source_system", "source_user_id", "source_session_id")
    )
    .withColumn("user_key", sha_key("source_system", "source_user_id"))
)
sessions = conform(
    with_row_provenance(sessions.withColumn("_srid", F.col("session_key")), "_srid"),
    COMMERCE_SESSION_COLUMNS,
)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- commerce_session
written_sessions = write_inspect_export(
    sessions,
    "commerce_session",
    source=REES46,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["session_key"],
    writer=write_semantic,
    extra_checks=structure_extra_checks,
)

# COMMAND ----------

# DBTITLE 1,Transform -- commerce_user and commerce_product (REES46 events, GA4 items)
# The mean gap between the starts of the sessions of a user is (last start - first
# start) / (sessions - 1); the data end is the last event of the source.
session_starts = written_sessions.groupBy("user_key").agg(
    F.min("first_event_utc").alias("_first_start"),
    F.max("first_event_utc").alias("_last_start"),
)
data_end = events.groupBy("source_system").agg(
    F.max("event_timestamp_utc").alias("_data_end")
)
users = (
    events.groupBy("source_system", "source_user_id")
    .agg(
        F.countDistinct("source_session_id").alias("session_count"),
        F.countDistinct("local_date").alias("days_active"),
        *SHARED_SUMS,
    )
    .withColumn("user_key", sha_key("source_system", "source_user_id"))
    .join(session_starts, "user_key", "left")
    .join(F.broadcast(data_end), "source_system", "left")
    .withColumn(
        "mean_session_gap_hours",
        (F.col("_last_start").cast("double") - F.col("_first_start").cast("double"))
        / 3600
        / F.nullif(F.col("session_count") - 1, F.lit(0)),
    )
    .withColumn(
        "days_before_data_end",
        (F.col("_data_end").cast("double") - F.col("last_event_utc").cast("double"))
        / 86400,
    )
)
users = conform(
    with_row_provenance(users.withColumn("_srid", F.col("user_key")), "_srid"),
    COMMERCE_USER_COLUMNS,
)
PRICE_STATS = [
    F.min("price").alias("minimum_price"),
    F.max("price").alias("maximum_price"),
    F.avg("price").alias("mean_price"),
]
category_median = (
    events.filter(
        (F.col("source_system") == REES46)
        & F.col("price").isNotNull()
        & F.col("category_code").isNotNull()
    )
    .groupBy("category_code")
    .agg(F.percentile_approx("price", 0.5).alias("_category_median"))
)


def with_stage_rates(df, view, cart):
    """The share of the viewers that cart, and of the carts that purchase."""
    return df.withColumn(
        "view_to_cart_rate",
        F.col(f"{cart}_event_count") / F.nullif(F.col(f"{view}_event_count"), F.lit(0)),
    ).withColumn(
        "cart_to_purchase_rate",
        F.col("purchase_event_count")
        / F.nullif(F.col(f"{cart}_event_count"), F.lit(0)),
    )


rees46_products = (
    events.filter((F.col("source_system") == REES46) & F.col("product_id").isNotNull())
    .groupBy("source_system", F.col("product_id").alias("source_product_id"))
    .agg(
        *[
            earliest(c)
            for c in (
                "category_id",
                "category_code",
                "category_l1",
                "category_l2",
                "category_l3",
                "brand",
            )
        ],
        F.min("event_timestamp_utc").alias("first_event_utc"),
        F.max("event_timestamp_utc").alias("last_event_utc"),
        F.count(F.lit(1)).alias("event_count"),
        *name_counts(F.col("_name")),
        F.countDistinct("user_id").alias("distinct_user_count"),
        *PRICE_STATS,
        F.sum("_revenue").alias("revenue"),
        F.lit(True).alias("currency_unknown"),
        F.min("measurement_basis").alias("measurement_basis"),
        F.min("source_dataset").alias("source_dataset"),
    )
)
ITEM_ORDER = ("event_timestamp_utc", "event_key", "item_ordinal")
ga4_products = (
    written_items.filter(
        (F.col("item_context") == "product") & F.col("item_id").isNotNull()
    )
    .groupBy("source_system", F.col("item_id").alias("source_product_id"))
    .agg(
        earliest("item_name", *ITEM_ORDER),
        earliest("item_category", *ITEM_ORDER),
        F.min("event_timestamp_utc").alias("first_event_utc"),
        F.max("event_timestamp_utc").alias("last_event_utc"),
        F.count(F.lit(1)).alias("event_count"),
        *name_counts(F.col("event_name")),
        F.countDistinct("user_pseudo_id").alias("distinct_user_count"),
        *PRICE_STATS,
        F.sum("quantity").alias("total_quantity"),
        F.sum("item_revenue").alias("revenue"),
        F.min("source_dataset").alias("source_dataset"),
    )
    .withColumn("measurement_basis", F.lit("web_analytics_event_item"))
)
rees46_products = with_stage_rates(
    rees46_products.join(F.broadcast(category_median), "category_code", "left"),
    "view",
    "cart",
).withColumn(
    "price_relative_to_category_median",
    F.col("mean_price") / F.nullif(F.col("_category_median"), F.lit(0)),
)
ga4_products = with_stage_rates(ga4_products, "view_item", "add_to_cart")
products = (
    conform(rees46_products, COMMERCE_PRODUCT_COLUMNS)
    .unionByName(conform(ga4_products, COMMERCE_PRODUCT_COLUMNS))
    .withColumn("product_key", sha_key("source_system", "source_product_id"))
    .drop("source_record_id", "_silver_loaded_at", "_silver_run_id")
)
products = conform(
    with_row_provenance(products.withColumn("_srid", F.col("product_key")), "_srid"),
    COMMERCE_PRODUCT_COLUMNS,
)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- commerce_user and commerce_product
for table, frame, key in (
    ("commerce_user", users, "user_key"),
    ("commerce_product", products, "product_key"),
):
    write_inspect_export(
        frame,
        table,
        source=REES46,
        component=COMPONENT,
        rid=RID,
        findings=FINDINGS,
        key_cols=[key],
        writer=write_semantic,
        extra_checks=structure_extra_checks,
    )

# COMMAND ----------

# DBTITLE 1,Transform -- retail_trade_index (the German retail trade volume, per month)
RETAIL = "eurostat"
RETAIL_BT = "eurostat_retail_trade"
MONTH = ("yyyy-MM",)
retail_bronze = read_bronze(RETAIL_BT)
_obs_text = F.trim(F.col("OBS_VALUE"))
_obs_value = F.when(_obs_text.rlike(r"^[-+]?\d+(\.\d+)?$"), _obs_text.cast("double"))
_obs_month = F.to_date(parse_ts("TIME_PERIOD", MONTH, "UTC"))
register_lenient(
    f"{RETAIL_BT}.OBS_VALUE", retail_bronze, _obs_text, _obs_value, "OBS_VALUE"
)
register_lenient(
    f"{RETAIL_BT}.TIME_PERIOD",
    retail_bronze,
    F.col("TIME_PERIOD"),
    _obs_month,
    "TIME_PERIOD",
)
retail_trade_index = retail_bronze.select(
    _obs_month.alias("observation_month"),
    F.col("indic_bt").alias("indicator_code"),
    F.col("nace_r2").alias("activity_code"),
    F.col("s_adj").alias("adjustment_code"),
    F.col("unit").alias("unit_code"),
    F.col("geo").alias("country_code"),
    _obs_value.alias("index_value"),
    F.col("OBS_FLAG").alias("observation_flag"),
).withColumn(
    "source_record_id",
    sha_key(
        F.lit(RETAIL),
        "observation_month",
        "indicator_code",
        "activity_code",
        "adjustment_code",
        "unit_code",
        "country_code",
    ),
)
retail_trade_index = conform(
    add_semantic_provenance(retail_trade_index, RETAIL, RETAIL_BT, RID),
    RETAIL_TRADE_INDEX_COLUMNS,
)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- retail_trade_index
write_inspect_export(
    retail_trade_index,
    "retail_trade_index",
    source=RETAIL,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["source_record_id"],
    writer=write_semantic,
    extra_checks=lambda t: {
        "months": t.select("observation_month").distinct().count(),
        "months_without_a_value": t.filter(F.col("index_value").isNull()).count(),
    },
)

# COMMAND ----------

# DBTITLE 1,Transform -- email_experiment_customer (one row per customer of the e-mail test)
EMAIL = "hillstrom"
EMAIL_BT = "hillstrom_email_campaign"
AREA_TYPES = {"Surburban": "suburban", "Rural": "rural", "Urban": "urban"}
TREATMENTS = {
    "Mens E-Mail": "mens_email",
    "Womens E-Mail": "womens_email",
    "No E-Mail": "no_email",
}
email_bronze = read_bronze(EMAIL_BT)


def is_one(column):
    return F.col(column).cast("int") == 1


# The source has no customer id: equal rows are different customers, so they stay.
customers = within_group_ordinal(
    email_bronze, email_bronze.columns, email_bronze.columns
)
customers = customers.select(
    sha_key(F.lit(EMAIL), *email_bronze.columns, "_source_id_ordinal").alias(
        "customer_key"
    ),
    F.col("_source_id_ordinal").alias("customer_ordinal"),
    F.col("recency").alias("months_since_last_purchase"),
    F.col("history_segment").alias("past_year_spend_segment"),
    F.col("history").alias("past_year_spend_usd"),
    is_one("mens").alias("bought_mens_merchandise"),
    is_one("womens").alias("bought_womens_merchandise"),
    F.col("zip_code").alias("area_type_native"),
    lit_map(AREA_TYPES)[F.col("zip_code")].alias("area_type"),
    is_one("newbie").alias("is_new_customer"),
    F.lower("channel").alias("purchase_channel"),
    F.col("segment").alias("email_segment"),
    lit_map(TREATMENTS)[F.col("segment")].alias("treatment_group"),
    is_one("visit").alias("visited_after_email"),
    is_one("conversion").alias("purchased_after_email"),
    F.col("spend").alias("spend_after_email_usd"),
).withColumn("source_record_id", F.col("customer_key"))
customers = conform(
    add_semantic_provenance(customers, EMAIL, EMAIL_BT, RID),
    EMAIL_EXPERIMENT_CUSTOMER_COLUMNS,
)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- email_experiment_customer
written_customers = write_inspect_export(
    customers,
    "email_experiment_customer",
    source=EMAIL,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["customer_key"],
    writer=write_semantic,
    strict=True,
    expected_rows=email_bronze.count(),
)

# COMMAND ----------

# DBTITLE 1,Transform -- product_experiment_result (one row per test, variant, metric, time)
EXPERIMENT = "asos_experiments"
EXPERIMENT_BT = "asos_experiments_experiment_results"
# two-sided 95 percent interval of the normal distribution
NORMAL_QUANTILE_95 = 1.959964
EXPERIMENT_KEY = ["experiment_id", "variant_id", "metric_id", "time_since_start_days"]
experiment_bronze = read_bronze(EXPERIMENT_BT)
experiments = experiment_bronze.select(
    "experiment_id",
    "variant_id",
    "metric_id",
    F.col("time_since_start").cast("double").alias("time_since_start_days"),
    F.col("count_c").alias("control_count"),
    F.col("count_t").alias("treatment_count"),
    F.col("mean_c").alias("control_mean"),
    F.col("mean_t").alias("treatment_mean"),
    F.col("variance_c").alias("control_variance"),
    F.col("variance_t").alias("treatment_variance"),
).withColumn("source_record_id", sha_key(F.lit(EXPERIMENT), *EXPERIMENT_KEY))
(
    control_count,
    treatment_count,
    control_mean,
    treatment_mean,
    control_variance,
    treatment_variance,
) = (
    F.col(f"{group}_{value}").cast("double")
    for value in ("count", "mean", "variance")
    for group in ("control", "treatment")
)
mean_difference = treatment_mean - control_mean
# the standard error of two groups with unequal variances (Welch)
standard_error = F.sqrt(
    control_variance / F.nullif(control_count, F.lit(0.0))
    + treatment_variance / F.nullif(treatment_count, F.lit(0.0))
)
# the difference in units of the mean standard deviation of the two groups
common_deviation = F.sqrt((control_variance + treatment_variance) / 2)
experiments = experiments.withColumns(
    {
        "mean_difference": mean_difference,
        "relative_mean_difference": (
            mean_difference / F.nullif(F.abs(control_mean), F.lit(0.0))
        ),
        "standardized_effect_size": (
            mean_difference / F.nullif(common_deviation, F.lit(0.0))
        ),
        "difference_standard_error": standard_error,
        "difference_confidence_lower": (
            mean_difference - NORMAL_QUANTILE_95 * standard_error
        ),
        "difference_confidence_upper": (
            mean_difference + NORMAL_QUANTILE_95 * standard_error
        ),
    }
)
experiments = conform(
    add_semantic_provenance(experiments, EXPERIMENT, EXPERIMENT_BT, RID),
    PRODUCT_EXPERIMENT_RESULT_COLUMNS,
)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- product_experiment_result
write_inspect_export(
    experiments,
    "product_experiment_result",
    source=EXPERIMENT,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=EXPERIMENT_KEY,
    writer=write_semantic,
    strict=True,
    expected_rows=experiment_bronze.count(),
)

# COMMAND ----------

# DBTITLE 1,Transform -- region_statistic (regional gross domestic product and population)
REGION_TABLES = {
    "gross_domestic_product": "eurostat_regional_gdp",
    "population": "eurostat_regional_population",
}
REGION_KEY = ["indicator", "region_code", "unit_code", "year"]
region_bronze = {name: read_bronze(bt) for name, bt in REGION_TABLES.items()}
regions = None
for indicator, bt in REGION_TABLES.items():
    value_text = F.trim("OBS_VALUE")
    # `:` = no value
    value = F.when(value_text != ":", value_text).cast("double")
    part = region_bronze[indicator].select(
        F.lit(indicator).alias("indicator"),
        F.col("geo").alias("region_code"),
        F.when(F.length("geo") == 5, F.lit("nuts3")).alias("region_level"),
        F.substring("geo", 1, 2).alias("country_code"),
        F.col("TIME_PERIOD").alias("year"),
        F.col("unit").alias("unit_code"),
        value.alias("value"),
        F.col("OBS_FLAG").alias("observation_flag"),
        F.coalesce(F.col("OBS_FLAG").contains("p"), F.lit(False)).alias(
            "is_provisional"
        ),
        F.col("LAST_UPDATE").alias("source_updated_native"),
        F.lit(bt).alias("source_dataset"),
    )
    regions = part if regions is None else regions.unionByName(part)
regions = conform(
    add_semantic_provenance(
        regions.withColumn("source_record_id", sha_key(F.lit(RETAIL), *REGION_KEY)),
        RETAIL,
        None,
        RID,
    ),
    REGION_STATISTIC_COLUMNS,
)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- region_statistic
write_inspect_export(
    regions,
    "region_statistic",
    source=RETAIL,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=REGION_KEY,
    writer=write_semantic,
    strict=True,
    expected_rows=sum(df.count() for df in region_bronze.values()),
    extra_checks={
        "regions_without_a_level": lambda t: t.filter(
            F.col("region_level").isNull()
        ).count(),
        "rows_without_a_value": lambda t: t.filter(F.col("value").isNull()).count(),
    },
)

# COMMAND ----------

# DBTITLE 1,Check -- event keys, item parents, session and user totals, decoded texts
_events = written_events.agg(
    F.count(F.lit(1)).alias("rows"),
    F.countDistinct("event_key").alias("event_keys"),
    F.count(F.when(F.col("event_timestamp_utc").isNull(), 1)).alias("no_time"),
).first()
report(
    "commerce_event event_key unique",
    _events["rows"] == _events["event_keys"],
    f"{_events['rows']} rows, {_events['event_keys']} keys",
)
report(
    "every event has a time", _events["no_time"] == 0, f"without {_events['no_time']}"
)
_no_parent = written_items.join(written_events, "event_key", "left_anti").count()
report("every GA4 item has its event", _no_parent == 0, f"without {_no_parent}")
for name, frame in (
    ("commerce_session", written_sessions),
    ("commerce_user", read_silver("commerce_user")),
):
    _total = frame.agg(F.sum("event_count")).first()[0]
    report(
        f"{name} event counts add up to the events",
        _total == _events["rows"],
        f"{_total} of {_events['rows']}",
    )
_undecoded = written_customers.filter(
    F.col("treatment_group").isNull() | F.col("area_type").isNull()
).count()
report("every e-mail test text is decoded", _undecoded == 0, f"without {_undecoded}")
write_silver_findings(
    FINDINGS,
    f"{COMPONENT.split('/')[-1]}__validation",
    "commerce validation",
    checks_blocks(),
)

# COMMAND ----------

# DBTITLE 1,Check and export -- rejected values of the lenient reads
export_rejected_values(FINDINGS, COMPONENT)

# COMMAND ----------

# DBTITLE 1,Drop the temporary table and stop the run when a check failed
drop_temporary_tables()
stop_log_batch()
stop_on_failed_checks()
