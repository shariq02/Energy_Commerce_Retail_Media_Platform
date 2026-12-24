# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # ANALYTICS LOGISTICS -- CROSS-ECOSYSTEM MARTS
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** December 2026
# MAGIC
# MAGIC **Purpose:** two `logistics_analytics` tables that join the ecosystems.
# MAGIC `germany_state_daily`: trains, new home energy units, weather, power price and
# MAGIC electricity use per German state and day. `us_goods_flow_weekly_signals`: rail
# MAGIC carloads by good and barge rates by river place per week, with the diesel
# MAGIC price, truck rates, imports, consumer spending and the air temperature. The
# MAGIC logistics and energy marts are read. A link between two values in a row is no
# MAGIC proof of a cause.

# COMMAND ----------

# DBTITLE 1,Common library
# MAGIC %run ../../_common

# COMMAND ----------

# DBTITLE 1,Configuration
SOURCE = "deutsche_bahn"
FREIGHT_SOURCE = "freight_rail"
COMPONENT = "analytics/logistics/02_cross_ecosystem_marts"
RID = analytics_run_id()
RULES = load_yaml("src/schemas/mappings/analytics_rules.yml")
FLOW_RULES = RULES["us_goods_flow"]
LOGISTICS = {
    "component": COMPONENT,
    "rid": RID,
    "source": SOURCE,
    "schema": ANALYTICS_SCHEMAS["logistics"],
}
STATE_DAY = ["state_name", "local_date"]
FLOW_WEEK = ["flow_type", "flow_name", "week_start"]
WEATHER_VALUES = (
    "mean_air_temperature_degc",
    "min_air_temperature_degc",
    "max_air_temperature_degc",
    "precipitation_mm",
    "max_wind_gust_m_per_s",
)
# column of weather_energy_daily (all of Germany) -> name in a row of one state
NATIONAL_VALUES = {
    "consumption_mwh": "national_consumption_mwh",
    "solar_generation_mwh": "national_solar_generation_mwh",
    "wind_generation_mwh": "national_wind_generation_mwh",
    "sunshine_duration_minutes": "national_sunshine_duration_minutes",
}
TABLES = {}
ensure_utc_session()

# COMMAND ----------

# DBTITLE 1,Read Gold and the marts
train_stop = read_gold("train_stop", source=SOURCE)
rail_incident = read_gold("rail_incident", source=FREIGHT_SOURCE)
freight = read_gold("freight_statistic", source=FREIGHT_SOURCE)
units = read_gold("generation_unit", source="mastr")
transport_delay = read_gold(
    "transport_delay_daily", source=SOURCE, schema=ANALYTICS_SCHEMAS["logistics"]
)
weather_energy = read_gold(
    "weather_energy_daily", source="dwd", schema=ANALYTICS_SCHEMAS["energy"]
)
market_price = read_gold(
    "market_price_daily", source="energy_charts", schema=ANALYTICS_SCHEMAS["energy"]
)

# COMMAND ----------

# DBTITLE 1,Transform -- trains and weather per German state and day
# Only stations that are in the data from the start count, so a state keeps the same
# stations over time. The weather is the mean over the stations of the state.
state_stations = (
    train_stop.groupBy(F.col("railway_station_number").alias("place_id"))
    .agg(
        F.max("place_region_name").alias("state_name"),
        F.min("local_date").alias("_first_day"),
    )
    .filter(
        F.col("state_name").isNotNull()
        & (F.col("_first_day") < F.lit(RULES["state_day_station_before"]).cast("date"))
    )
    .drop("_first_day")
)
train_days = (
    transport_delay.filter(
        (F.col("transport_type") == "train_stop")
        & (F.col("local_date") >= F.lit(RULES["state_day_start"]).cast("date"))
    )
    .join(F.broadcast(state_stations), "place_id")
    .groupBy(*STATE_DAY)
    .agg(
        F.count(F.lit(1)).alias("station_count"),
        F.sum("movement_count").alias("train_stop_count"),
        F.sum("measured_count").alias("measured_train_stop_count"),
        F.sum("late_count").alias("late_train_stop_count"),
        F.sum("canceled_count").alias("canceled_train_stop_count"),
        *[F.avg(name).alias(name) for name in WEATHER_VALUES],
    )
)

# COMMAND ----------

# DBTITLE 1,Transform -- new home energy units per German state and day
# A day after the last well covered month of the register has NULL, not 0.
register_end = last_complete_register_day(units, RULES)
unit_columns = [f"{product}_units_added" for product in HOME_ENERGY_PRODUCTS]
home_units = (
    home_energy_units(units, RULES)
    .groupBy(
        F.col("federal_state").alias("_state"),
        F.col("commissioning_day").alias("local_date"),
    )
    .agg(
        *[
            F.count(F.when(F.col("home_energy_product") == product, 1)).alias(name)
            for product, name in zip(HOME_ENERGY_PRODUCTS, unit_columns, strict=True)
        ]
    )
)

# COMMAND ----------

# DBTITLE 1,Transform -- germany_state_daily (four ecosystems per state and day)
# The day-ahead price, the electricity use, the generation and the sunshine are values
# of all of Germany: every state of a day has the same value.
home_area = F.col("market_area_code") == RULES["home_market_area"]
national_days = weather_energy.filter(home_area).select(
    "local_date", *[F.col(c).alias(name) for c, name in NATIONAL_VALUES.items()]
)
power_price = one_resolution(
    market_price.filter(home_area), ["local_date"], "interval_seconds", largest=True
).select(
    "local_date",
    F.col("mean_price_eur_per_mwh").alias("national_power_price_eur_per_mwh"),
)
is_registered = F.col("local_date") <= F.lit(register_end)
TABLES["germany_state_daily"] = (
    add_provenance(
        train_days.withColumn("_state", F.lower("state_name"))
        .join(F.broadcast(home_units), ["_state", "local_date"], "left")
        .drop("_state")
        .withColumns(
            {
                name: F.when(is_registered, F.coalesce(F.col(name), F.lit(0)))
                for name in unit_columns
            }
        )
        .join(F.broadcast(national_days), "local_date", "left")
        .join(F.broadcast(power_price), "local_date", "left")
        .withColumn(
            "late_share", ratio("late_train_stop_count", "measured_train_stop_count")
        )
        .withColumn(
            "canceled_share", ratio("canceled_train_stop_count", "train_stop_count")
        )
        .withColumn("country_code", F.lit("DE")),
        SOURCE,
        RID,
    ),
    STATE_DAY,
)

# COMMAND ----------

# DBTITLE 1,Transform -- rail carloads by good and barge rates by river place per week
# A week starts on Monday; the carload weeks end on Saturday and the barge rates are of
# Tuesday or Wednesday.
week_start = F.to_date(F.date_trunc("week", "period_date")).alias("week_start")


def freight_rows(rule):
    """The rows of `freight_statistic` that have every value of a rule."""
    rows = freight
    for column, value in rule.items():
        rows = rows.filter(F.col(column).eqNullSafe(F.lit(value)))
    return rows


rail_weeks = (
    freight_rows(FLOW_RULES["rail"])
    .groupBy(
        F.lit("rail_carloads").alias("flow_type"),
        F.col("commodity").alias("flow_name"),
        week_start,
    )
    .agg(F.sum("value").alias("flow_value"))
    .withColumn("flow_unit", F.lit("carloads"))
)
barge_weeks = (
    freight_rows(FLOW_RULES["barge"])
    .groupBy(
        F.lit("barge_rate").alias("flow_type"),
        F.col("location").alias("flow_name"),
        week_start,
    )
    .agg(F.avg("value").alias("flow_value"))
    .withColumn("flow_unit", F.lit("usd_per_ton"))
)

# COMMAND ----------

# DBTITLE 1,Transform -- diesel price and air temperature per week, indicators per month
# The rail accident reports give the air temperature at the place of each accident; an
# accident counts once.
least, greatest = RULES["accident_plausible_temperature_fahrenheit"]
diesel_weeks = (
    freight_rows(FLOW_RULES["diesel"])
    .groupBy(week_start)
    .agg(F.avg("value").alias("diesel_price_usd_per_gallon"))
)
temperature_weeks = (
    rail_incident.filter(F.col("temperature_fahrenheit").between(least, greatest))
    .groupBy("incident_type", "incident_id")
    .agg(
        F.min("incident_date").alias("period_date"),
        F.avg("temperature_fahrenheit").alias("_temperature"),
    )
    .groupBy(week_start)
    .agg(
        F.avg("_temperature").alias("accident_air_temperature_fahrenheit"),
        F.count("_temperature").alias("accident_temperature_count"),
    )
)
monthly_rules = FLOW_RULES["monthly"]
month_values = (
    freight_rows({"series": FLOW_RULES["diesel"]["series"]})
    .groupBy(F.trunc("period_date", "month").alias("_month"))
    .agg(
        *[
            F.avg(
                F.when(
                    (F.col("metric") == rule["metric"])
                    & F.col("segment").eqNullSafe(F.lit(rule["segment"])),
                    F.col("value"),
                )
            ).alias(name)
            for name, rule in monthly_rules.items()
        ]
    )
)

# COMMAND ----------

# DBTITLE 1,Transform -- us_goods_flow_weekly_signals (flows and signals per week)
# A monthly value stands in every week that starts in its month.
TABLES["us_goods_flow_weekly_signals"] = (
    add_provenance(
        rail_weeks.unionByName(barge_weeks)
        .join(F.broadcast(diesel_weeks), "week_start", "left")
        .join(F.broadcast(temperature_weeks), "week_start", "left")
        .withColumn("_month", F.trunc("week_start", "month"))
        .join(F.broadcast(month_values), "_month", "left")
        .drop("_month")
        .withColumn("country_code", F.lit("US")),
        FREIGHT_SOURCE,
        RID,
    ),
    FLOW_WEEK,
)

# COMMAND ----------

# DBTITLE 1,Write -- every table
write_tables(TABLES, **LOGISTICS)

# COMMAND ----------

# DBTITLE 1,Grain gate -- every written table
gate_tables(TABLES, **LOGISTICS)

# COMMAND ----------

# DBTITLE 1,Inspect and export -- every table
inspect_tables(TABLES, findings="logistics", **LOGISTICS)

# COMMAND ----------

# DBTITLE 1,Validation -- every signal has values and every state is present
validate_tables(TABLES, **LOGISTICS)
SIGNALS = {
    "germany_state_daily": [
        *WEATHER_VALUES,
        *unit_columns,
        *NATIONAL_VALUES.values(),
        "national_power_price_eur_per_mwh",
        "late_share",
    ],
    "us_goods_flow_weekly_signals": [
        "diesel_price_usd_per_gallon",
        "accident_air_temperature_fahrenheit",
        *monthly_rules,
    ],
}
for table, names in SIGNALS.items():
    written = read_gold(table, source=SOURCE, schema=LOGISTICS["schema"])
    filled = written.agg(*[F.count(name).alias(name) for name in names]).first()
    empty = [name for name in names if not filled[name]]
    check(
        COMPONENT,
        SOURCE,
        f"{table}_signals_have_values",
        not empty,
        detail=f"empty={empty}",
        metric_value=float(len(empty)),
        rid=RID,
    )
state_count = (
    read_gold("germany_state_daily", source=SOURCE, schema=LOGISTICS["schema"])
    .select("state_name")
    .distinct()
    .count()
)
check(
    COMPONENT,
    SOURCE,
    "germany_state_daily_has_16_states",
    state_count == 16,
    detail=f"states={state_count}",
    metric_value=float(state_count),
    rid=RID,
)
flush_logs()
