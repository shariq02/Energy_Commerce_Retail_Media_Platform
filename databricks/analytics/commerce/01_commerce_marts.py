# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # ANALYTICS COMMERCE -- MARTS
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** November 2026
# MAGIC
# MAGIC **Purpose:** the 5 `commerce_analytics` tables from Gold: GA4 demand per day;
# MAGIC the session funnel per source and day; demand per product category and day
# MAGIC (REES46 event, session and distinct product counts); the German retail trade
# MAGIC volume per month against the electricity price, temperature and consumption of
# MAGIC the energy marts (runs after them); and the result of every experiment with its
# MAGIC interval, p-value and design checks.

# COMMAND ----------

# DBTITLE 1,Common library
# MAGIC %run ../../_common

# COMMAND ----------

# DBTITLE 1,Configuration
SOURCE = "rees46"
COMPONENT = "analytics/commerce/01_commerce_marts"
RID = analytics_run_id()
RULES = load_yaml("src/schemas/mappings/analytics_rules.yml")
GATE = {"source": SOURCE, "component": COMPONENT, "rid": RID}
COMMON = {**GATE, "schema": ANALYTICS_SCHEMAS["commerce"]}
HOME = RULES["home_market_area"]
EVENT_KINDS = ("view", "cart", "purchase")
STEPS = sorted({step for steps in RULES["funnel_steps"].values() for step in steps})
TABLES = {}

# COMMAND ----------

# DBTITLE 1,Read Gold
commerce_session = read_gold("commerce_session", source=SOURCE)
shop_events = read_gold("commerce_event", source=SOURCE).filter(
    F.col("source_system") == SOURCE
)
retail_trade = read_gold("economic_statistic", source=SOURCE).filter(
    F.col("record_kind") == "retail_trade_index"
)
experiment_record = read_gold("experiment_record", source=SOURCE)
ENERGY = ANALYTICS_SCHEMAS["energy"]
market_price = read_gold("market_price_daily", source=SOURCE, schema=ENERGY)
national_weather = read_gold("weather_energy_daily", source=SOURCE, schema=ENERGY)

# COMMAND ----------

# DBTITLE 1,Transform -- ga4_demand_daily (GA4 sessions per country and day)
TABLES["ga4_demand_daily"] = (
    add_provenance(
        commerce_session.filter(F.col("source_system") == "ga4")
        .groupBy("geo_country", "local_date")
        .agg(
            F.count(F.lit(1)).alias("session_count"),
            F.sum("transaction_count").alias("transaction_count"),
            F.sum("revenue").alias("revenue"),
            F.sum("event_count").alias("event_count"),
        ),
        "ga4",
        RID,
    ),
    ["geo_country", "local_date"],
)

# COMMAND ----------

# DBTITLE 1,Transform -- customer_journey_daily (session funnel per source and day)
reached = {}
for step in STEPS:
    flag = F.lit(None).cast("boolean")
    for source_system, steps in RULES["funnel_steps"].items():
        if step in steps:
            events = sum(
                (
                    F.coalesce(F.col(f"{name}_event_count"), F.lit(0))
                    for name in steps[step]
                ),
                F.lit(0),
            )
            flag = F.when(
                F.col("source_system") == source_system, events > 0
            ).otherwise(flag)
    reached[step] = flag
# sessions that reached a step and the step before it: a rate of these is at most 1
both_steps = {
    "view_and_cart": reached["view"] & reached["cart"],
    "cart_and_purchase": reached["cart"] & reached["purchase"],
    "view_and_purchase": reached["view"] & reached["purchase"],
}
cart_sources = [
    name for name, steps in RULES["funnel_steps"].items() if "cart" in steps
]
journey_grain = ["source_system", "local_date"]
TABLES["customer_journey_daily"] = (
    add_provenance(
        commerce_session.groupBy(*journey_grain)
        .agg(
            F.count(F.lit(1)).alias("session_count"),
            F.countDistinct("user_key").alias("user_count"),
            *[
                F.count(F.when(flag, 1)).alias(f"{step}_session_count")
                for step, flag in {**reached, **both_steps}.items()
            ],
            F.count(F.when(F.col("event_count") == 1, 1)).alias(
                "single_event_session_count"
            ),
            F.avg("event_count").alias("mean_events_per_session"),
            F.sum("transaction_count").alias("transaction_count"),
            F.sum("revenue").alias("revenue"),
        )
        # a source without cart events in its funnel has no cart count, not zero
        .withColumns(
            {
                name: F.when(F.col("source_system").isin(cart_sources), F.col(name))
                for name in (
                    "cart_session_count",
                    "view_and_cart_session_count",
                    "cart_and_purchase_session_count",
                )
            }
        )
        .withColumn(
            "purchase_session_share", ratio("purchase_session_count", "session_count")
        )
        .withColumn(
            "view_to_cart_rate",
            ratio("view_and_cart_session_count", "view_session_count"),
        )
        .withColumn(
            "cart_to_purchase_rate",
            ratio("cart_and_purchase_session_count", "cart_session_count"),
        )
        .withColumn(
            "view_to_purchase_rate",
            ratio("view_and_purchase_session_count", "view_session_count"),
        ),
        SOURCE,
        RID,
    ),
    journey_grain,
)

# COMMAND ----------

# DBTITLE 1,Transform -- product_demand_daily (REES46 demand per category and day)
# The `category_l1_*` columns count over the whole top-level category of the day (a
# distinct count cannot be added over the second level), per event kind.
event_type = F.col("event_type")
category_grain = ["category_l1", "category_l2", "local_date"]
top_grain = ["category_l1", "local_date"]
top_category = shop_events.groupBy(*top_grain).agg(
    *[
        F.countDistinct(F.when(event_type == kind, F.col("user_session"))).alias(
            f"category_l1_{kind}_session_count"
        )
        for kind in EVENT_KINDS
    ],
    *[
        F.countDistinct(F.when(event_type == kind, F.col("product_id"))).alias(
            f"category_l1_{kind}_distinct_product_count"
        )
        for kind in EVENT_KINDS
    ],
)
TABLES["product_demand_daily"] = (
    add_provenance(
        shop_events.groupBy(*category_grain)
        .agg(
            *[
                F.count(F.when(event_type == kind, 1)).alias(f"{kind}_count")
                for kind in EVENT_KINDS
            ],
            F.sum(F.when(event_type == "purchase", F.col("price"))).alias(
                "purchase_value"
            ),
            F.countDistinct("user_session").alias("session_count"),
            F.countDistinct("product_id").alias("distinct_product_count"),
            F.countDistinct("user_id").alias("distinct_user_count"),
        )
        .withColumn("view_to_purchase_rate", ratio("purchase_count", "view_count"))
        .join(top_category, top_grain, "left"),
        SOURCE,
        RID,
    ),
    category_grain,
)

# COMMAND ----------

# DBTITLE 1,Transform -- retail_energy_monthly (retail trade volume against the energy marts)
# The two sides meet on the calendar month of the home market area (Germany) only.
# The monthly price is the mean of the daily means weighted by their interval counts.
month = F.trunc("local_date", "month").alias("observation_month")
daily_price = F.col("mean_price_eur_per_mwh")
price_month = (
    one_resolution(
        market_price.filter(F.col("market_area_code") == HOME),
        ["local_date"],
        "interval_seconds",
        largest=True,
    )
    .groupBy(month)
    .agg(
        ratio(
            F.sum(daily_price * F.col("interval_count")),
            F.sum(F.when(daily_price.isNotNull(), F.col("interval_count"))),
        ).alias("mean_price_eur_per_mwh"),
        F.countDistinct(F.when(daily_price.isNotNull(), F.col("local_date"))).alias(
            "price_day_count"
        ),
    )
)
weather_month = (
    national_weather.filter(F.col("market_area_code") == HOME)
    .groupBy(month)
    .agg(
        F.avg("mean_air_temperature_degc").alias("mean_air_temperature_degc"),
        F.count("mean_air_temperature_degc").alias("temperature_day_count"),
        F.sum("consumption_mwh").alias("consumption_mwh"),
        F.count("consumption_mwh").alias("consumption_day_count"),
    )
)
TABLES["retail_energy_monthly"] = (
    add_provenance(
        retail_trade.select(
            "observation_month",
            "country_code",
            F.col("index_value").alias("retail_trade_volume_index"),
            F.col("unit_code").alias("retail_trade_unit_code"),
            F.col("observation_flag").alias("retail_trade_observation_flag"),
        )
        .join(F.broadcast(price_month), "observation_month", "left")
        .join(F.broadcast(weather_month), "observation_month", "left"),
        "eurostat",
        RID,
    ),
    ["observation_month", "country_code"],
)

# COMMAND ----------

# DBTITLE 1,Transform -- e-mail experiment, group values and balance of the groups
# One row per e-mail and metric against the customers without an e-mail.
EXPERIMENTS = RULES["experiments"]
CONTROL_GROUP = "no_email"
BALANCE_COLUMNS = (
    "months_since_last_purchase",
    "past_year_spend_usd",
    "bought_mens_merchandise",
    "bought_womens_merchandise",
    "is_new_customer",
)
email_customer = experiment_record.filter(
    F.col("record_kind") == "email_experiment_customer"
)
measured = {
    **EXPERIMENTS["email_metrics"],
    **{f"_balance_{name}": name for name in BALANCE_COLUMNS},
}
group_values = columns_to_rows(
    email_customer,
    ["treatment_group"],
    [
        F.struct(
            F.lit(metric).alias("metric"),
            F.col(column).cast("double").alias("metric_value"),
        )
        for metric, column in measured.items()
    ],
)
group_values = group_values.groupBy("treatment_group", "metric").agg(
    F.count("metric_value").cast("double").alias("count"),
    F.avg("metric_value").alias("mean"),
    F.var_samp("metric_value").alias("variance"),
)
statistic_names = ("count", "mean", "variance")
control_values, treatment_values = (
    group_values.filter(condition).select(
        "metric",
        *names,
        *[F.col(name).alias(f"{side}_{name}") for name in statistic_names],
    )
    for side, names, condition in (
        ("control", (), F.col("treatment_group") == CONTROL_GROUP),
        ("treatment", ("treatment_group",), F.col("treatment_group") != CONTROL_GROUP),
    )
)
email_values = with_experiment_statistics(
    treatment_values.join(control_values, "metric")
)
is_balance_row = F.col("metric").startswith("_balance_")
group_balance = (
    email_values.filter(is_balance_row)
    .groupBy("treatment_group")
    .agg(F.max(F.abs("standardized_effect_size")).alias("largest_group_difference"))
)
email_results = (
    email_values.filter(~is_balance_row)
    .join(group_balance, "treatment_group")
    .withColumns(
        {
            "source_system": F.lit("hillstrom"),
            "experiment_id": F.lit("hillstrom_email"),
            "control_group": F.lit(CONTROL_GROUP),
            "question": F.concat(
                F.lit("Does "),
                F.col("treatment_group"),
                F.lit(" change "),
                F.col("metric"),
                F.lit(" against no e-mail?"),
            ),
        }
    )
)

# COMMAND ----------

# DBTITLE 1,Transform -- experiment_result (every experiment, metric and time point)
# The interim rows of the product experiments stay, so an early stop can be compared
# with the last day; only last rows are judged and adjusted for many tests.
product_results = with_experiment_statistics(
    experiment_record.filter(
        F.col("record_kind") == "product_experiment_result"
    ).select(
        "source_system",
        "experiment_id",
        F.col("variant_id").alias("treatment_group"),
        F.lit("control").alias("control_group"),
        F.col("metric_id").alias("metric"),
        "time_since_start_days",
        *[
            F.col(f"{side}_{name}")
            for side in ("control", "treatment")
            for name in statistic_names
        ],
        F.lit("Does the variant change the metric against the control group?").alias(
            "question"
        ),
    )
)
result_key = [
    "source_system",
    "experiment_id",
    "treatment_group",
    "metric",
    "segment_type",
    "segment",
]
result_grain = [*result_key, "time_since_start_days"]
last_time = F.max("time_since_start_days").over(Window.partitionBy(*result_key))
share_map = lit_map(
    {k: v for k, v in EXPERIMENTS["expected_treatment_share"].items() if v is not None}
)
treated, controls = F.col("treatment_count"), F.col("control_count")
expected_share = F.col("expected_treatment_share")
share_error = F.sqrt(expected_share * (1 - expected_share) / (treated + controls))
results = (
    email_results.unionByName(product_results, allowMissingColumns=True)
    # one segment for all customers; a study of a part adds rows with its own segment
    .withColumns({"segment_type": F.lit("all"), "segment": F.lit("all")})
    .withColumn(
        "is_final_time_point",
        F.col("time_since_start_days").eqNullSafe(last_time),
    )
    .withColumn("treatment_share", ratio(treated, treated + controls))
    .withColumn(
        "expected_treatment_share",
        F.try_element_at(share_map, F.col("source_system")).cast("double"),
    )
    .withColumn(
        "sample_ratio_p_value",
        two_sided_p_value((F.col("treatment_share") - expected_share) / share_error),
    )
    .withColumn(
        "sample_ratio_is_faulty",
        F.col("sample_ratio_p_value") < EXPERIMENTS["sample_ratio_fault_level"],
    )
    .withColumn(
        "groups_are_balanced",
        F.col("largest_group_difference") <= EXPERIMENTS["balance_limit"],
    )
)
final_results = with_adjusted_p_value(
    results.filter(F.col("is_final_time_point")), ["source_system"]
).withColumn(
    "is_significant",
    F.col("p_value_adjusted") <= EXPERIMENTS["significance_level"],
)
experiment_result = (
    final_results.unionByName(
        results.filter(~F.col("is_final_time_point")), allowMissingColumns=True
    )
    .withColumn(
        "method",
        F.lit("difference of two means, unequal variances, normal distribution"),
    )
    .withColumn("confidence_level", F.lit(0.95))
    .withColumn("p_value_adjustment", F.lit("Benjamini-Hochberg, final rows"))
)
TABLES["experiment_result"] = (
    add_provenance(experiment_result, "hillstrom", RID),
    result_grain,
)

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

# DBTITLE 1,Validation -- every table exists and has rows
validate_tables(TABLES, **COMMON)
