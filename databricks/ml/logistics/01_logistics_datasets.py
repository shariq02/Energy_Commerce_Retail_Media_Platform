# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # ML LOGISTICS -- ORDER, TRAIN, PARCEL, RAIL FREIGHT AND VESSEL DATASETS
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** December 2026
# MAGIC
# MAGIC **Purpose:** build the eight datasets with one row per order, stop, task,
# MAGIC accident, waybill or track: an Olist order is late; a train stop arrives late
# MAGIC (yes or no, and the minutes) or is canceled; a LaDe pickup misses its time
# MAGIC window; the minutes of a parcel task; a rail accident has casualties; the
# MAGIC revenue per ton of a rail waybill; the next position of an inland vessel. Each
# MAGIC dataset gets its features, the contract, the split, the fit and the family rows.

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
# the first day of the wider station set of the railway data (the train calendar)
TRAIN_START = SPLIT_CALENDARS["train_delay"]["train"][0]
RULES = load_yaml("src/schemas/mappings/analytics_rules.yml")
# a vessel track holds this many known positions, 30 seconds apart, and as many later
# positions; the target is the last later one, five minutes after the last known one
TRACK_POSITIONS = 10
FRAMES, BLOCKS = {}, {}
# Empty: build the datasets that are out of date (their stored build fingerprint is not
# the current one). Dataset ids: build only these. ("all",): build every dataset, as
# after a change of the Gold data.
REBUILD = ()

# COMMAND ----------

# DBTITLE 1,Run identity and session time zone
rid = ml_run_id()
set_utc_session()

# COMMAND ----------

# DBTITLE 1,Read Gold -- orders, train stops, movements and rail freight
marketplace = read_gold("marketplace_record", source="olist")
orders = marketplace.filter(F.col("record_kind") == "marketplace_order")
order_details = marketplace.filter(F.col("record_kind") == "marketplace_order_detail")
train_stops = read_gold("train_stop", source="deutsche_bahn")
movements = read_gold("movement_record", source="lade")
rail_incident = read_gold("rail_incident", source="freight_rail")
waybills = read_gold("rail_waybill_sample", source="freight_rail")
freight = read_gold("freight_statistic", source="freight_rail")

# COMMAND ----------


# DBTITLE 1,Weather two days before -- one helper for both weather sources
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
# The label is the delivery flag of the Gold table. An overdue order that was never
# delivered is late: leaving these orders out would drop the worst cases.
_purchase = F.to_date("purchase_timestamp_local")
_overdue = overdue_order(orders)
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

# DBTITLE 1,Train stops -- the used stops and the reasons without a label
# A stop with a cancelled arrival, and a stop without an arrival delay (the first stop
# of a ride), have no arrival label. The stops start with the wider station set
# (TRAIN_START) and end on the last day with weather.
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
_used_stops = _stops.filter(F.col("local_date") <= F.lit(LAST_WEATHER_DAY))
# the timetable and the station: known before the day
STOP_FEATURES = [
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
]

# COMMAND ----------

# DBTITLE 1,Train stops -- calendar, weather two days before and weather of the day
# The weather of the day is measured; it stands in for the forecast of that day.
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
_from_start = F.col("local_date") >= TRAIN_START
same_day_weather = station_days(
    daily_weather("dwd").filter(_from_start),
    read_gold("weather_observation", source="dwd").filter(_from_start),
    RULES,
).select(
    F.col("location_key").alias("weather_location_key"),
    "local_date",
    *same_day_columns(),
)
STOP_JOINS = [
    (calendar_germany, ["local_date"]),
    (F.broadcast(weather_germany), ["weather_location_key", "local_date"]),
    (F.broadcast(same_day_weather), ["weather_location_key", "local_date"]),
]

# COMMAND ----------

# DBTITLE 1,Train arrival delay -- the delay at the stop before
# The minutes are predicted when the train leaves the last stop with a known delay. The
# ride is the stop id without its last number; its stops are read from one day before
# the start, because a ride can cross midnight. The first stop of a ride has no value.
_least, _greatest = RULES["train_plausible_delay_minutes"]


def plausible_delay(column, canceled):
    """The delay in minutes; NULL for a canceled movement and for a source time with
    the wrong day."""
    usable = F.col(column).between(_least, _greatest) & ~flag(F.col(canceled))
    return F.when(usable, F.col(column))


_known_delay = F.coalesce(
    plausible_delay("departure_delay_minutes", "departure_is_canceled"),
    plausible_delay("arrival_delay_minutes", "arrival_is_canceled"),
)
_known_stop = F.struct(
    _known_delay.alias("delay"),
    F.col("stop_number_on_ride").alias("number"),
    F.coalesce(
        "departure_planned_timestamp_utc", "arrival_planned_timestamp_utc"
    ).alias("planned_at"),
)
_ride = (
    Window.partitionBy("_ride")
    .orderBy("stop_number_on_ride")
    .rowsBetween(Window.unboundedPreceding, -1)
)
_before = F.last(F.when(_known_delay.isNotNull(), _known_stop), ignorenulls=True)
_planned_at = F.unix_timestamp("arrival_planned_timestamp_utc")
previous_stop = (
    train_stops.filter(
        (F.col("local_date") >= F.date_sub(F.lit(TRAIN_START).cast("date"), 1))
        & (F.col("local_date") <= F.lit(LAST_WEATHER_DAY))
    )
    .withColumn("_ride", F.regexp_extract("train_stop_id", "^(.*)-[0-9]+$", 1))
    .withColumn("_before", _before.over(_ride))
    .withColumns(
        {
            "previous_stop_delay_minutes": F.col("_before.delay"),
            "previous_stop_count_since": F.col("stop_number_on_ride")
            - F.col("_before.number"),
            "previous_stop_planned_travel_minutes": (
                _planned_at - F.unix_timestamp("_before.planned_at")
            )
            / 60.0,
        }
    )
    .drop("_ride", "_before")
)

# COMMAND ----------

# DBTITLE 1,Train arrival delay -- late or not, and the minutes
# A delay with a wrong source day keeps its late label and has no minutes.
target_delay = (
    previous_stop.filter(
        _from_start
        & F.col("arrival_delay_minutes").isNotNull()
        & ~flag(F.col("arrival_is_canceled"))
    )
    .select(
        *STOP_FEATURES,
        "previous_stop_delay_minutes",
        "previous_stop_count_since",
        "previous_stop_planned_travel_minutes",
        (F.col("arrival_delay_minutes") >= LATE_MINUTES).alias(
            "target_is_arrival_delayed"
        ),
        plausible_delay("arrival_delay_minutes", "arrival_is_canceled").alias(
            "target_arrival_delay_minutes"
        ),
    )
    .withColumn("provenance_tier", F.lit("constructed"))
)
FRAMES["train_arrival_delay"] = assembled_frame(target_delay, STOP_JOINS).drop(
    "weather_location_key"
)

# COMMAND ----------

# DBTITLE 1,Train cancellation -- the arrival or the departure is canceled
FRAMES["train_cancellation"] = assembled_frame(
    _used_stops.select(
        *STOP_FEATURES,
        (
            flag(F.col("arrival_is_canceled")) | flag(F.col("departure_is_canceled"))
        ).alias("target_is_canceled"),
        F.lit("constructed").alias("provenance_tier"),
    ),
    STOP_JOINS,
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

# DBTITLE 1,LaDe parcel tasks -- minutes from the acceptance to the completion
# Deliveries and pickups. A task that is completed before it is accepted has a wrong
# source time and is left out.
_parcel_tasks = movements.filter(F.col("record_kind") == "parcel_task")
_has_duration = F.col("accept_to_completion_minutes") >= 0
FRAMES["parcel_duration"] = _parcel_tasks.filter(_has_duration).select(
    "task_key",
    "courier_id",
    "task_type",
    "city",
    "region_id",
    "area_of_interest_type",
    F.col("accept_hour").alias("hour_of_day"),
    "acceptance_to_task_distance_km",
    "acceptance_to_task_distance_projected",
    F.col("accept_to_completion_minutes").alias("target_completion_minutes"),
    F.lit("sourced").alias("provenance_tier"),
)
BLOCKS["parcel_duration"] = [
    (
        "tasks_left_out",
        markdown_table(
            ["reason", "tasks"],
            [("no_valid_duration", rows_dropped(_parcel_tasks, _has_duration))],
        ),
    )
]

# COMMAND ----------

# DBTITLE 1,Rail accidents -- at least one person is killed or injured
# One row per accident: a train accident has one report row per train. The text columns
# come from the first report row, the speeds and the tonnage are the largest values. The
# casualties, the damage, the derailed cars, the evacuated persons, the test results,
# the cause and the narrative come after the accident and stay out.
ACCIDENT_TEXTS = [
    "state_name",
    "track_type",
    "track_class",
    "equipment_type",
    "highway_user",
    "visibility",
    "weather_condition",
]
ACCIDENT_NUMBERS = [
    "train_speed_miles_per_hour",
    "maximum_speed_miles_per_hour",
    "track_density_million_gross_tons",
    "gross_tonnage",
    "vehicle_speed_miles_per_hour",
]
_temperature = F.col("temperature_fahrenheit")
_plausible_temperature = _temperature.between(
    *RULES["accident_plausible_temperature_fahrenheit"]
)
_first_report = F.min_by(
    F.struct(*ACCIDENT_TEXTS, F.col("incident_hour").alias("hour_of_day")),
    "incident_ordinal",
)
_persons = F.coalesce("total_killed", F.lit(0)) + F.coalesce("total_injured", F.lit(0))
FRAMES["rail_accident_severity"] = (
    rail_incident.groupBy("incident_type", "incident_id")
    .agg(
        F.min("incident_date").alias("incident_date"),
        _first_report.alias("_first"),
        *[F.max(c).alias(c) for c in ACCIDENT_NUMBERS],
        F.avg(F.when(_plausible_temperature, _temperature)).alias(
            "accident_air_temperature_fahrenheit"
        ),
        (F.max(_persons) > 0).alias("target_has_casualty"),
    )
    .select("*", "_first.*", F.month("incident_date").alias("month"))
    .drop("_first")
    .withColumn("provenance_tier", F.lit("sourced"))
)

# COMMAND ----------

# DBTITLE 1,Rail waybills -- revenue per ton
# The diesel price is the price of the week before the waybill. A waybill without a
# weight or without a revenue has no price.
_diesel = RULES["us_goods_flow"]["diesel"]
diesel_before = (
    freight.filter(
        (F.col("series") == _diesel["series"])
        & (F.col("metric") == _diesel["metric"])
        & (F.col("segment") == _diesel["segment"])
    )
    .groupBy(
        F.date_add(F.to_date(F.date_trunc("week", "period_date")), 7).alias("_week")
    )
    .agg(F.avg("value").alias("diesel_price_usd_per_gallon_lag7"))
)
_has_price = F.col("revenue_per_ton_usd") > 0
FRAMES["rail_waybill_revenue"] = (
    waybills.filter(_has_price)
    .select(
        F.col("source_record_id").alias("waybill_id"),
        "waybill_date",
        F.month("waybill_date").alias("month"),
        "commodity_code",
        "commodity_group",
        "car_type",
        F.when(F.col("car_capacity") > 0, F.col("car_capacity")).alias("car_capacity"),
        "carload_count",
        "all_rail_intermodal",
        "estimated_short_line_miles",
        "interchange_count",
        F.col("origin_economic_area_code").cast("string").alias("origin_area_code"),
        F.col("termination_economic_area_code")
        .cast("string")
        .alias("termination_area_code"),
        F.to_date(F.date_trunc("week", "waybill_date")).alias("_week"),
        F.col("revenue_per_ton_usd").alias("target_revenue_per_ton_usd"),
        F.lit("sourced").alias("provenance_tier"),
    )
    .join(F.broadcast(diesel_before), "_week", "left")
    .drop("_week")
)
BLOCKS["rail_waybill_revenue"] = [
    (
        "waybills_left_out",
        markdown_table(
            ["reason", "waybills"],
            [("no_weight_or_no_revenue", rows_dropped(waybills, _has_price))],
        ),
    )
]

# COMMAND ----------

# DBTITLE 1,Inland vessel tracks -- the ten known positions and the target position
# A track id names one window of one vessel. The part of the object id before the
# underscore is the vessel: the source split puts one vessel in several parts, so the
# split is by vessel.
_position = F.struct(
    "position_timestamp_utc",
    F.col("projected_x").alias("east"),
    F.col("projected_y").alias("north"),
    F.col("speed_over_ground_native").alias("speed"),
    F.radians("course_over_ground_degrees").alias("course"),
    F.col("rate_of_turn_native").alias("turn_rate"),
)
_is_known = F.col("record_role") == "context"
_is_later = F.col("record_role") == "prediction"
vessel_tracks = (
    movements.filter(F.col("track_type") == "inland_vessel")
    .groupBy("track_id")
    .agg(
        F.max(F.split("tracked_object_id", "_")[0]).alias("vessel_id"),
        F.max("water_area_type").alias("water_area_type"),
        F.max("measurement_site").alias("measurement_site"),
        F.array_sort(F.collect_list(F.when(_is_known, _position))).alias("_known"),
        F.max(F.when(_is_later, _position)).alias("_target"),
        F.count(F.when(_is_later, 1)).alias("_later_count"),
    )
    .filter(
        (F.size("_known") == TRACK_POSITIONS)
        & (F.col("_later_count") == TRACK_POSITIONS)
    )
)

# COMMAND ----------

# DBTITLE 1,Vessel next position -- movement to the east and to the north
# The positions are metres from the last known position. The constant-speed movement
# goes on as in the last 30 seconds; it is the baseline.
_last = F.col("_known")[TRACK_POSITIONS - 1]
_one_before = F.col("_known")[TRACK_POSITIONS - 2]
track_features = {}
for number in range(1, TRACK_POSITIONS + 1):
    point = F.col("_known")[number - 1]
    if number < TRACK_POSITIONS:
        for axis in ("east", "north"):
            track_features[f"position_{number}_{axis}_offset_m"] = (
                point[axis] - _last[axis]
            )
    track_features[f"position_{number}_speed"] = point["speed"]
    track_features[f"position_{number}_course_sine"] = F.sin(point["course"])
    track_features[f"position_{number}_course_cosine"] = F.cos(point["course"])
    track_features[f"position_{number}_turn_rate"] = point["turn_rate"]
for axis in ("east", "north"):
    track_features[f"constant_speed_movement_{axis}_m"] = (
        _last[axis] - _one_before[axis]
    ) * TRACK_POSITIONS
FRAMES["vessel_next_position"] = vessel_tracks.select(
    "track_id",
    "vessel_id",
    "water_area_type",
    "measurement_site",
    *[column.alias(name) for name, column in track_features.items()],
    *[
        (F.col("_target")[axis] - _last[axis]).alias(f"target_movement_{axis}_m")
        for axis in ("east", "north")
    ],
    F.lit("sourced").alias("provenance_tier"),
)

# COMMAND ----------

# DBTITLE 1,Build the datasets -- contract, split, fit and the family rows
require_dropped_features(FRAMES)
build_datasets(FRAMES, rid=rid, source=SOURCE, blocks=BLOCKS, rebuild=REBUILD)

# COMMAND ----------

# DBTITLE 1,Summary
print_dataset_status(ECO, FRAMES)
