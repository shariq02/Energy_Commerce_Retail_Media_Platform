# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # ML LOGISTICS -- ORDER DELIVERY, TRAIN ARRIVAL DELAY AND PARCEL PICKUP DATASETS
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** December 2026
# MAGIC
# MAGIC **Purpose:** build the three logistics datasets: an Olist order is delivered after
# MAGIC the estimated date, a train stop arrives six minutes or more late, and a LaDe pickup
# MAGIC task is completed after its time window. Each dataset gets its features, the contract,
# MAGIC the split, the fit and the family rows.

# COMMAND ----------

# DBTITLE 1,ML library
# MAGIC %run ../_ml_lib

# COMMAND ----------

# DBTITLE 1,Configuration
ECO = "logistics"
SOURCE = "olist"
# the punctuality limit of the railway: from this delay on, a train is late
LATE_MINUTES = 6
# flags of the calendar day on which the estimated delivery falls
DELIVERY_FLAGS = (
    "is_weekend",
    "is_holiday",
    "is_bridge_day",
    "is_carnival",
    "is_black_friday_week",
)
# an order that is still on its way, and past its estimated date, is late
OVERDUE_STATUSES = ("shipped", "invoiced", "processing", "approved", "created")
# the first day of the wider station set of the railway data (the train calendar)
TRAIN_START = SPLIT_CALENDARS["train_delay"]["train"][0]
FRAMES, BLOCKS, COUNTS = {}, {}, {}

# COMMAND ----------

# DBTITLE 1,Run identity and session time zone
rid = ml_run_id()
set_utc_session()

# COMMAND ----------

# DBTITLE 1,Read Gold -- Olist orders, train stops and LaDe tasks
marketplace = read_gold("marketplace_record", source="olist")
orders = marketplace.filter(F.col("record_kind") == "marketplace_order")
order_details = marketplace.filter(F.col("record_kind") == "marketplace_order_detail")
train_stops = read_gold("train_stop", source="deutsche_bahn")
movements = read_gold("movement_record", source="lade")

# COMMAND ----------


# DBTITLE 1,Weather two days before -- one helper for both weather sources
def daily_weather(source):
    """The `weather_daily` rows of one source."""
    return read_gold("weather_daily", source=source, schema="energy_gold").filter(
        F.col("source_system") == source
    )


def lagged_weather(source, pairs):
    """The daily weather of one source as columns `weather_<variable>_<statistic>_lag2`:
    the value of two days before, the lag of a realised observation."""
    wide = weather_daily_wide(daily_weather(source), pairs)
    lagged = add_date_lags(
        wide,
        keys=["location_key"],
        date_col="local_date",
        cols=[c for c in wide.columns if c.startswith("weather_")],
        lags=[MIN_REALISED_LAG_DAYS],
    )
    return lagged.select(
        F.col("location_key").alias("weather_location_key"),
        "local_date",
        *[c for c in lagged.columns if "_lag" in c],
    )


# COMMAND ----------

# DBTITLE 1,Olist order features -- items and payments of the order
# Order and detail rows come from one table, so both sides hold `customer_state_code`;
# the order side gets its own name.
_items = order_details.filter(F.col("detail_type") == "item").join(
    orders.select(
        "order_id", F.col("customer_state_code").alias("order_customer_state_code")
    ),
    "order_id",
)
item_features = (
    _items.groupBy("order_id")
    .agg(
        F.countDistinct("seller_id").alias("item_seller_count"),
        F.countDistinct("product_category").alias("item_category_count"),
        F.sum("product_weight_g").alias("item_weight_total_g"),
        F.max("product_weight_g").alias("item_weight_max_g"),
        F.sum("product_volume_cubic_cm").alias("item_volume_total_cubic_cm"),
        F.max("product_volume_cubic_cm").alias("item_volume_max_cubic_cm"),
        F.max("seller_to_customer_distance_km").alias("item_seller_distance_max_km"),
        F.avg("seller_to_customer_distance_km").alias("item_seller_distance_mean_km"),
        F.avg(
            (F.col("seller_state_code") != F.col("order_customer_state_code")).cast(
                "double"
            )
        ).alias("item_seller_other_state_share"),
        # the category of the dearest item; the item key breaks a tie
        F.max(F.struct("item_price", "product_category", "detail_key")).alias("_top"),
    )
    .withColumn("item_top_category", F.col("_top.product_category"))
    .drop("_top")
)
payment_features = (
    order_details.filter(F.col("detail_type") == "payment")
    .groupBy("order_id")
    .agg(
        F.max("payment_installment_count").alias("payment_installment_max"),
        F.countDistinct("payment_type").alias("payment_type_count"),
        F.max(F.struct("payment_value", "payment_type", "detail_key")).alias("_main"),
    )
    .withColumn("payment_main_type", F.col("_main.payment_type"))
    .drop("_main")
)

# COMMAND ----------

# DBTITLE 1,Olist late delivery -- target, calendars and weather
# Every column is known when the payment is approved. The delivery dates, the carrier
# hand-over, the review and the order status come after it and stay out.
# The label is the delivery flag of the Gold table. An order that was never delivered,
# is still on its way and has an estimated date before the end of the data (the last
# delivery in the table) is late: leaving these orders out would drop the worst cases.
_purchase = F.to_date("purchase_timestamp_local")
_data_end = orders.agg(
    F.max(F.to_date("delivered_to_customer_timestamp_local"))
).first()[0]
_overdue = (
    F.col("is_delivered_late").isNull()
    & F.col("order_status").isin(*OVERDUE_STATUSES)
    & (F.col("estimated_delivery_date") < F.lit(_data_end))
)
_late = F.coalesce(F.col("is_delivered_late"), F.when(_overdue, F.lit(True)))
target_late = (
    orders.withColumn("is_late_with_overdue", _late)
    .filter(F.col("is_late_with_overdue").isNotNull())
    .select(
        "order_id",
        _purchase.alias("purchase_date"),
        "estimated_delivery_date",
        "weather_location_key",
        "customer_state_code",
        F.datediff("estimated_delivery_date", _purchase).alias(
            "estimated_delivery_days"
        ),
        F.hour("purchase_timestamp_local").alias("hour_of_day"),
        "purchase_to_approval_hours",
        "item_count",
        "item_price_total",
        "item_freight_total",
        "order_value",
        "freight_share",
        "payment_value_total",
        F.col("is_late_with_overdue").alias("target_is_delivered_late"),
    )
    .withColumn("provenance_tier", F.lit("sourced"))
)
calendar_brazil = country_calendar("BR", "2016-08-01", "2019-06-30")
purchase_calendar = calendar_brazil.withColumnRenamed("local_date", "purchase_date")
delivery_calendar = calendar_brazil.select(
    F.col("local_date").alias("estimated_delivery_date"),
    *[F.col(c).alias(f"estimated_delivery_{c}") for c in DELIVERY_FLAGS],
)
weather_brazil = lagged_weather(
    "era5",
    [
        ("air_temperature", "mean"),
        ("air_temperature", "max"),
        ("precipitation", "sum"),
        ("wind_gust_10m", "max"),
        ("wind_speed_10m", "max"),
    ],
).withColumnRenamed("local_date", "purchase_date")
FRAMES["late_delivery_order"] = assembled_frame(
    target_late,
    [
        (purchase_calendar, ["purchase_date"]),
        (delivery_calendar, ["estimated_delivery_date"]),
        (weather_brazil, ["weather_location_key", "purchase_date"]),
        (item_features, ["order_id"]),
        (payment_features, ["order_id"]),
    ],
).drop("estimated_delivery_date", "weather_location_key")
_order_use = (
    orders.withColumn(
        "reason",
        F.when(F.col("is_delivered_late").isNotNull(), F.lit("delivered"))
        .when(_overdue, F.lit("not_delivered_estimate_passed_labelled_late"))
        .otherwise(F.concat(F.lit("no_label_status_"), F.col("order_status"))),
    )
    .groupBy("reason")
    .count()
    .orderBy("reason")
    .collect()
)
BLOCKS["late_delivery_order"] = [
    (
        "orders_by_use",
        markdown_table(
            ["reason", "orders"], [(r["reason"], r["count"]) for r in _order_use]
        ),
    )
]

# COMMAND ----------

# DBTITLE 1,Train arrival delay -- target, calendar and weather
# Only the timetable and the station are used. A stop with a cancelled arrival, and a
# stop without an arrival delay (the first stop of a ride), have no label. The stops
# start with the wider station set (TRAIN_START) and end on the last day with weather.
LAST_WEATHER_DAY = daily_weather("dwd").agg(F.max("local_date")).first()[0]
_stops = train_stops.filter(F.col("local_date") >= TRAIN_START)
_stop_use = (
    _stops.withColumn(
        "reason",
        F.when(
            F.col("local_date") > F.lit(LAST_WEATHER_DAY), "after_the_last_weather_day"
        )
        .when(
            F.coalesce(F.col("arrival_is_canceled"), F.lit(False)), "cancelled_arrival"
        )
        .when(F.col("arrival_delay_minutes").isNull(), "no_arrival_delay")
        .otherwise("used"),
    )
    .groupBy("reason")
    .agg(
        F.count("*").alias("stops"),
        F.sum(F.col("weather_location_key").isNull().cast("long")).alias("no_station"),
    )
    .orderBy("reason")
    .collect()
)
BLOCKS["train_arrival_delay"] = [
    (
        "stops_by_use",
        markdown_table(
            ["reason", "stops", "of_them_without_weather_station"],
            [(r["reason"], r["stops"], r["no_station"]) for r in _stop_use],
        ),
    )
]
# the stops of the dataset are the used stops of the block: the row cap needs no count
COUNTS["train_arrival_delay"] = next(
    (r["stops"] for r in _stop_use if r["reason"] == "used"), None
)
target_delay = (
    _stops.filter(
        F.col("arrival_delay_minutes").isNotNull()
        & ~F.coalesce(F.col("arrival_is_canceled"), F.lit(False))
        & (F.col("local_date") <= F.lit(LAST_WEATHER_DAY))
    )
    .select(
        "train_stop_id",
        "local_date",
        "weather_location_key",
        "train_type",
        "stop_number_on_ride",
        F.col("planned_hour").alias("hour_of_day"),
        "planned_stop_minutes",
        "place_station_category",
        "place_region_name",
        "place_latitude",
        "place_longitude",
        "weather_station_distance_km",
        (F.col("arrival_delay_minutes") >= LATE_MINUTES).alias(
            "target_is_arrival_delayed"
        ),
    )
    .withColumn("provenance_tier", F.lit("constructed"))
)
calendar_germany = country_calendar(
    "DE", TRAIN_START, LAST_WEATHER_DAY.isoformat()
).select(
    "local_date", "day_of_week", "is_weekend", "month", "is_holiday", "is_bridge_day"
)
weather_germany = lagged_weather(
    "dwd",
    [
        ("air_temperature", "mean"),
        ("air_temperature", "min"),
        ("air_temperature", "max"),
    ],
)
FRAMES["train_arrival_delay"] = assembled_frame(
    target_delay,
    [
        (calendar_germany, ["local_date"]),
        (weather_germany, ["weather_location_key", "local_date"]),
    ],
).drop("weather_location_key")

# COMMAND ----------

# DBTITLE 1,LaDe pickup tasks -- completed after the time window
# Only pickup tasks have a time window. The columns of the completion (time, position,
# distance) come after the label and stay out; the window and the acceptance are known
# when the courier takes the task.
FRAMES["parcel_late_completion"] = movements.filter(
    (F.col("record_kind") == "parcel_task")
    & (F.col("task_type") == "pickup")
    & F.col("is_completed_after_window").isNotNull()
).select(
    "task_key",
    "courier_id",
    "city",
    "region_id",
    "area_of_interest_type",
    F.col("accept_hour").alias("hour_of_day"),
    "window_length_minutes",
    "acceptance_to_task_distance_km",
    "acceptance_to_task_distance_projected",
    "task_latitude",
    "task_longitude",
    F.col("is_completed_after_window").alias("target_is_completed_after_window"),
    F.lit("sourced").alias("provenance_tier"),
)

# COMMAND ----------

# DBTITLE 1,Build the datasets -- contract, split, fit and the family rows
build_datasets(FRAMES, rid=rid, source=SOURCE, blocks=BLOCKS, counts=COUNTS)

# COMMAND ----------

# DBTITLE 1,Summary
print_dataset_status(ECO, FRAMES)
