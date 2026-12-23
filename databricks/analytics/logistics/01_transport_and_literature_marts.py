# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # ANALYTICS LOGISTICS AND LITERATURE -- MARTS
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** December 2026
# MAGIC
# MAGIC **Purpose:** three tables from Gold. `logistics_analytics.transport_delay_daily`:
# MAGIC late deliveries, pickups and trains per place and day with the weather of the
# MAGIC place, the review scores of the orders and the notice of canceled trains.
# MAGIC `logistics_analytics.rail_safety_yearly`: rail accidents per year and cause, with
# MAGIC a rate per million carloads. `literature_analytics.literature_topic_yearly`: works
# MAGIC and citations per topic, search theme and publication year. A link between two
# MAGIC values in these rows is no proof of a cause.

# COMMAND ----------

# DBTITLE 1,Common library
# MAGIC %run ../../_common

# COMMAND ----------

# DBTITLE 1,Configuration
SOURCE = "deutsche_bahn"
LITERATURE_SOURCE = "openalex"
COMPONENT = "analytics/logistics/01_transport_and_literature_marts"
RID = analytics_run_id()
RULES = load_yaml("src/schemas/mappings/analytics_rules.yml")
GATE = {"component": COMPONENT, "rid": RID}
LOGISTICS = {**GATE, "source": SOURCE, "schema": ANALYTICS_SCHEMAS["logistics"]}
LITERATURE = {
    **GATE,
    "source": LITERATURE_SOURCE,
    "schema": ANALYTICS_SCHEMAS["literature"],
}
PLACE_DAY = ["transport_type", "country_code", "place_level", "place_id", "local_date"]
WEATHER_VALUES = (
    "mean_air_temperature_degc",
    "min_air_temperature_degc",
    "max_air_temperature_degc",
    "precipitation_mm",
    "max_wind_gust_m_per_s",
)
# weather value -> (variable, statistic) of the daily city weather
CITY_WEATHER = {
    "mean_air_temperature_degc": ("air_temperature", "mean"),
    "min_air_temperature_degc": ("air_temperature", "min"),
    "max_air_temperature_degc": ("air_temperature", "max"),
    "precipitation_mm": ("precipitation", "sum"),
    "max_wind_gust_m_per_s": ("wind_gust_10m", "max"),
}
# first letter of an accident cause code -> cause group
RAIL_CAUSE_GROUPS = {
    "E": "mechanical_and_electrical",
    "H": "human_factor",
    "M": "miscellaneous",
    "S": "signal",
    "T": "track",
}
LOGISTICS_TABLES = {}
LITERATURE_TABLES = {}

# COMMAND ----------

# DBTITLE 1,Read Gold
marketplace = read_gold("marketplace_record", source=SOURCE)
movement = read_gold("movement_record", source=SOURCE)
train_stop = read_gold("train_stop", source=SOURCE)
train_message = read_gold("train_stop_message", source=SOURCE)
rail_incident = read_gold("rail_incident", source=SOURCE)
waybill = read_gold("rail_waybill_sample", source=SOURCE)
literature = read_gold("literature_record", source=LITERATURE_SOURCE)
weather_daily = read_gold("weather_daily", source="dwd")
weather_observation = read_gold("weather_observation", source="dwd")

# COMMAND ----------

# DBTITLE 1,Function -- movements of one transport type per place and day


def delays_per_day(
    frame,
    *,
    is_late,
    delay_minutes,
    duration_minutes,
    is_canceled,
    is_implausible,
    extra=(),
):
    """Counts and delays per PLACE_DAY; `is_late` is NULL for a movement without a
    promised time or with an implausible delay, so it is not in `measured_count`.
    `extra` lists the aggregates that only this transport type has."""
    return frame.groupBy(*PLACE_DAY).agg(
        F.max("place_name").alias("place_name"),
        F.max("weather_location_key").alias("weather_location_key"),
        F.max("weather_distance_km").alias("weather_distance_km"),
        F.count(F.lit(1)).alias("movement_count"),
        F.count(is_late).alias("measured_count"),
        F.count(F.when(is_late, 1)).alias("late_count"),
        F.count(F.when(is_canceled, 1)).alias("canceled_count"),
        F.count(F.when(is_implausible, 1)).alias("implausible_delay_count"),
        # the mean over all movements, early ones negative, and over the late ones only
        F.avg(delay_minutes).alias("mean_delay_minutes"),
        F.avg(F.when(is_late, delay_minutes)).alias("mean_late_delay_minutes"),
        F.avg(duration_minutes).alias("mean_duration_minutes"),
        *extra,
    )


NO_NUMBER = F.lit(None).cast("double")

# COMMAND ----------

# DBTITLE 1,Transform -- marketplace deliveries by state and promised day (Brazil)
# The day is the promised delivery day, so the orders of a day share one promise.
# An order can have several sellers: its distance is the mean over its items.
seller_distance = (
    marketplace.filter(
        (F.col("record_kind") == "marketplace_order_detail")
        & F.col("seller_to_customer_distance_km").isNotNull()
    )
    .groupBy("order_id")
    .agg(F.avg("seller_to_customer_distance_km").alias("_seller_distance_km"))
)
promised_orders = marketplace.filter(
    (F.col("record_kind") == "marketplace_order")
    & F.col("estimated_delivery_date").isNotNull()
).drop("seller_to_customer_distance_km")
orders = promised_orders.join(seller_distance, "order_id", "left").select(
    F.lit("marketplace_delivery").alias("transport_type"),
    F.lit("BR").alias("country_code"),
    F.lit("state").alias("place_level"),
    F.col("customer_state_code").alias("place_id"),
    F.col("customer_state_code").alias("place_name"),
    F.col("estimated_delivery_date").alias("local_date"),
    "weather_location_key",
    NO_NUMBER.alias("weather_distance_km"),
    "is_delivered_late",
    "days_after_estimated_delivery",
    "purchase_to_delivery_days",
    "order_status",
    "mean_review_score",
    "_seller_distance_km",
)
review_score, is_late_order = F.col("mean_review_score"), F.col("is_delivered_late")
order_delays = delays_per_day(
    orders,
    is_late=F.col("is_delivered_late"),
    delay_minutes=F.col("days_after_estimated_delivery") * 1440.0,
    duration_minutes=F.col("purchase_to_delivery_days") * 1440.0,
    is_canceled=F.col("order_status") == "canceled",
    is_implausible=F.lit(False),
    extra=[
        F.count(review_score).alias("review_count"),
        F.avg(review_score).alias("mean_review_score"),
        F.avg(F.when(is_late_order, review_score)).alias("mean_late_review_score"),
        F.avg(F.when(~is_late_order, review_score)).alias("mean_on_time_review_score"),
        F.avg("_seller_distance_km").alias("mean_seller_distance_km"),
    ],
)

# COMMAND ----------

# DBTITLE 1,Transform -- parcel deliveries and pickups by city and day (China)
# The files name no year: `parcel_assumed_year` is used, and only the weather needs it.
# A delivery has no promised time in the source, so only pickups can be late.
parcels = movement.filter(F.col("record_kind") == "parcel_task").select(
    F.concat(F.lit("parcel_"), F.col("task_type")).alias("transport_type"),
    F.lit("CN").alias("country_code"),
    F.lit("city").alias("place_level"),
    F.col("city").alias("place_id"),
    F.col("city").alias("place_name"),
    F.to_date(
        F.concat(F.lit(str(RULES["parcel_assumed_year"])), F.col("month_day_native")),
        "yyyyMMdd",
    ).alias("local_date"),
    "weather_location_key",
    NO_NUMBER.alias("weather_distance_km"),
    "is_completed_after_window",
    "minutes_after_window_end",
    "accept_to_completion_minutes",
)
parcel_delays = delays_per_day(
    parcels,
    is_late=F.col("is_completed_after_window"),
    delay_minutes=F.col("minutes_after_window_end"),
    duration_minutes=F.col("accept_to_completion_minutes"),
    is_canceled=F.lit(False),
    is_implausible=F.lit(False),
)

# COMMAND ----------

# DBTITLE 1,Transform -- train stops by station and day (Germany)
# A few source times have the wrong day: a delay outside the plausible range is counted,
# but not measured.
is_canceled = flag(F.col("arrival_is_canceled")) | flag(F.col("departure_is_canceled"))
is_plausible = F.col("delay_minutes").between(*RULES["train_plausible_delay_minutes"])
trains = train_stop.select(
    F.lit("train_stop").alias("transport_type"),
    F.lit("DE").alias("country_code"),
    F.lit("station").alias("place_level"),
    F.col("railway_station_number").alias("place_id"),
    F.coalesce("place_name", "station_name").alias("place_name"),
    "local_date",
    "weather_location_key",
    F.col("weather_station_distance_km").alias("weather_distance_km"),
    is_canceled.alias("_is_canceled"),
    (~is_canceled & ~is_plausible).alias("_is_implausible"),
    # a canceled stop has no delay
    F.when(~is_canceled & is_plausible, F.col("delay_minutes")).alias("_delay"),
)
train_delays = delays_per_day(
    trains,
    is_late=F.col("_delay") >= RULES["train_late_minutes"],
    delay_minutes=F.col("_delay"),
    duration_minutes=NO_NUMBER,
    is_canceled=F.col("_is_canceled"),
    is_implausible=F.col("_is_implausible"),
)

# COMMAND ----------

# DBTITLE 1,Transform -- notice of the canceled train stops by station and day
# The messages repeat a cancellation: the first cancellation time of a stop counts. The
# notice is negative when the stop was canceled after its planned time.
canceled_at = F.least(
    "arrival_cancellation_timestamp_utc", "departure_cancellation_timestamp_utc"
)
first_cancellation = (
    train_message.filter((F.col("message_type") == "change") & canceled_at.isNotNull())
    .groupBy("train_stop_id")
    .agg(F.min(canceled_at).alias("_canceled_at"))
)
planned_at = F.coalesce(
    "arrival_planned_timestamp_utc", "departure_planned_timestamp_utc"
)
notice = (F.unix_timestamp(planned_at) - F.unix_timestamp("_canceled_at")) / 60.0
cancellation_notice = (
    train_stop.filter(is_canceled)
    .join(first_cancellation, "train_stop_id")
    .withColumn("_notice", notice)
    .groupBy(F.col("railway_station_number").alias("place_id"), "local_date")
    .agg(
        F.count("_notice").alias("cancellation_with_notice_count"),
        F.count(
            F.when(F.col("_notice") < RULES["train_short_notice_minutes"], 1)
        ).alias("short_notice_canceled_count"),
        F.percentile_approx("_notice", 0.5).alias("median_cancellation_notice_minutes"),
    )
)
train_delays = train_delays.join(
    cancellation_notice, ["place_id", "local_date"], "left"
)

# COMMAND ----------

# DBTITLE 1,Transform -- weather per place and day (German stations, cities)
city_weather = (
    weather_daily.filter(F.col("source_system") == "era5")
    .groupBy(*STATION_DAY)
    .agg(
        *[
            F.max(
                F.when(
                    (F.col("variable") == variable) & (F.col("statistic") == statistic),
                    F.col("value"),
                )
            ).alias(name)
            for name, (variable, statistic) in CITY_WEATHER.items()
        ]
    )
)
place_weather = (
    station_days(weather_daily, weather_observation, RULES)
    .select(*STATION_DAY, *WEATHER_VALUES)
    .unionByName(city_weather)
    .withColumnRenamed("location_key", "weather_location_key")
)

# COMMAND ----------

# DBTITLE 1,Transform -- transport_delay_daily (delays with the weather of the day)
# A column that a transport type does not have is NULL in its rows.
delays = order_delays.unionByName(parcel_delays, allowMissingColumns=True).unionByName(
    train_delays, allowMissingColumns=True
)
LOGISTICS_TABLES["transport_delay_daily"] = (
    add_provenance(
        delays.join(place_weather, ["weather_location_key", "local_date"], "left")
        .withColumn("late_share", ratio("late_count", "measured_count"))
        .withColumn("canceled_share", ratio("canceled_count", "movement_count"))
        # NULL for a city, whose weather series has no distance
        .withColumn(
            "weather_station_is_far",
            F.col("weather_distance_km") > RULES["far_weather_station_km"],
        )
        .withColumn(
            "date_year_is_assumed", F.col("transport_type").startswith("parcel_")
        )
        .withColumn(
            "source_system",
            lit_map({"BR": "olist", "CN": "lade", "DE": "deutsche_bahn"})[
                F.col("country_code")
            ],
        ),
        SOURCE,
        RID,
        ecosystem="logistics",
    ),
    PLACE_DAY,
)

# COMMAND ----------

# DBTITLE 1,Transform -- rail_safety_yearly (accidents per year and cause group)
# An accident can have several report rows and counts once. In a train accident each
# row gives the casualties and derailed cars of its own train: they add up. In a
# crossing collision the rows repeat the same casualties: the largest value counts. A
# train accident at a crossing can be in both types: do not add the two types.
cause_group = F.when(
    F.col("incident_type") == "highway_rail_crossing", "crossing"
).otherwise(
    F.coalesce(
        F.try_element_at(
            lit_map(RAIL_CAUSE_GROUPS), F.substring("accident_cause_code", 1, 1)
        ),
        F.lit("not_stated"),
    )
)


def casualties(column):
    """Persons of one accident, from its report rows."""
    return (
        F.when(F.col("incident_type") == "train_accident", F.sum(column))
        .otherwise(F.max(column))
        .alias(column)
    )


accidents = rail_incident.groupBy("incident_type", "incident_id").agg(
    F.min("incident_date").alias("incident_date"),
    F.min(cause_group).alias("cause_group"),
    casualties("total_killed"),
    casualties("total_injured"),
    F.sum("derailed_car_count").alias("derailed_car_count"),
    F.max("train_speed_is_above_track_limit").alias("is_above_track_limit"),
)
incident_year = F.year("incident_date").alias("year")
year_months = accidents.groupBy("incident_type", incident_year).agg(
    F.countDistinct(F.month("incident_date")).alias("_incident_months")
)
# The sample misses many months of some years: only a year with twelve filled months
# gives a rate. `expanded_carload_count` is the estimate for all carloads.
carload_years = (
    waybill.groupBy(
        F.year("waybill_date").alias("year"), F.month("waybill_date").alias("_month")
    )
    .agg(F.sum("expanded_carload_count").alias("_carloads"))
    .filter(F.col("_carloads") >= RULES["rail_minimum_month_carloads"])
    .groupBy("year")
    .agg(F.sum("_carloads").alias("carload_count"), F.count(F.lit(1)).alias("_months"))
    .filter(F.col("_months") == 12)
    .drop("_months")
)
carloads = F.col("carload_count")
rail_grain = ["incident_type", "year", "cause_group"]
LOGISTICS_TABLES["rail_safety_yearly"] = (
    add_provenance(
        accidents.groupBy("incident_type", incident_year, "cause_group")
        .agg(
            F.count(F.lit(1)).alias("incident_count"),
            F.count(F.when(F.col("total_killed") > 0, 1)).alias("fatal_incident_count"),
            F.sum("total_killed").alias("killed_count"),
            F.sum("total_injured").alias("injured_count"),
            F.sum("derailed_car_count").alias("derailed_car_count"),
            F.count("is_above_track_limit").alias("speed_checked_count"),
            F.count(F.when(F.col("is_above_track_limit"), 1)).alias(
                "above_track_limit_count"
            ),
        )
        .join(year_months, ["incident_type", "year"])
        .withColumn("year_is_complete", F.col("_incident_months") == 12)
        .drop("_incident_months")
        .join(carload_years, "year", "left")
        .withColumn(
            "incidents_per_million_carloads",
            F.when(
                F.col("year_is_complete"),
                ratio(F.col("incident_count") * 1e6, carloads),
            ),
        )
        .withColumn("country_code", F.lit("US"))
        .withColumn("source_system", F.lit("freight_rail")),
        SOURCE,
        RID,
        ecosystem="logistics",
    ),
    rail_grain,
)

# COMMAND ----------

# DBTITLE 1,Transform -- literature_topic_yearly (topics and search themes per year)
topic_grain = ["topic_type", "topic_id", "publication_year"]
works = literature.filter(F.col("record_kind") == "literature_work").select(
    "work_id",
    "publication_year",
    "cited_by_count",
    "citations_per_year",
    "citations_from_collection_count",
)
topics = (
    literature.filter(
        (F.col("record_kind") == "literature_work_link")
        & F.col("link_type").isin("topic", "search_theme")
    )
    .select(
        "work_id",
        F.col("link_type").alias("topic_type"),
        F.col("linked_id").alias("topic_id"),
        F.col("linked_name").alias("topic_name"),
    )
    .distinct()
)
works_per_year = works.groupBy("publication_year").agg(
    F.count(F.lit(1)).alias("year_work_count")
)
topic_years = (
    topics.join(works, "work_id")
    .groupBy(*topic_grain)
    .agg(
        F.max("topic_name").alias("topic_name"),
        F.count(F.lit(1)).alias("work_count"),
        F.sum("cited_by_count").alias("citation_count"),
        F.avg("citations_per_year").alias("mean_citations_per_year"),
        F.sum("citations_from_collection_count").alias("collection_citation_count"),
    )
    .join(works_per_year, "publication_year", "left")
    .withColumn("work_share", ratio("work_count", "year_work_count"))
)
# the year before counts only when it is really the calendar year before
by_year = Window.partitionBy("topic_type", "topic_id").orderBy("publication_year")
year_before = F.lag("publication_year").over(by_year)
follows = year_before == F.col("publication_year") - 1
LITERATURE_TABLES["literature_topic_yearly"] = (
    add_provenance(
        topic_years.withColumn(
            "work_share_change",
            F.when(follows, F.col("work_share") - F.lag("work_share").over(by_year)),
        ).withColumn(
            "publication_year_is_complete",
            F.col("publication_year") <= RULES["literature_last_complete_year"],
        ),
        LITERATURE_SOURCE,
        RID,
    ),
    topic_grain,
)

# COMMAND ----------

# DBTITLE 1,Write -- every table
write_tables(LOGISTICS_TABLES, **LOGISTICS)
write_tables(LITERATURE_TABLES, **LITERATURE)

# COMMAND ----------

# DBTITLE 1,Grain gate -- every written table
gate_tables(LOGISTICS_TABLES, **LOGISTICS)
gate_tables(LITERATURE_TABLES, **LITERATURE)

# COMMAND ----------

# DBTITLE 1,Inspect and export -- every table
inspect_tables(LOGISTICS_TABLES, findings="logistics", **LOGISTICS)
inspect_tables(LITERATURE_TABLES, findings="literature", **LITERATURE)

# COMMAND ----------

# DBTITLE 1,Validation -- tables have rows and most delay rows have weather
validate_tables(LOGISTICS_TABLES, **LOGISTICS)
validate_tables(LITERATURE_TABLES, **LITERATURE)
matched = (
    read_gold("transport_delay_daily", source=SOURCE, schema=LOGISTICS["schema"])
    .groupBy("transport_type")
    .agg(
        F.count(F.lit(1)).alias("rows"),
        F.count("mean_air_temperature_degc").alias("with_weather"),
    )
    .collect()
)
for row in matched:
    check(
        COMPONENT,
        SOURCE,
        f"{row['transport_type']}_has_weather",
        row["with_weather"] > 0,
        detail=f"rows={row['rows']} with_weather={row['with_weather']}",
        metric_value=row["with_weather"] / row["rows"],
        rid=RID,
    )
flush_logs()

# COMMAND ----------

# DBTITLE 1,Validation -- every rail accident counts once
counted = (
    read_gold("rail_safety_yearly", source=SOURCE, schema=LOGISTICS["schema"])
    .agg(F.sum("incident_count"))
    .first()[0]
)
expected = rail_incident.select("incident_type", "incident_id").distinct().count()
check(
    COMPONENT,
    SOURCE,
    "every_rail_accident_counts_once",
    counted == expected,
    detail=f"counted={counted} accidents={expected}",
    metric_value=float((counted or 0) - expected),
    rid=RID,
)
flush_logs()
