# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # ML LOGISTICS -- CROSS-ECOSYSTEM DATASETS
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** December 2026
# MAGIC
# MAGIC **Purpose:** build the five datasets that join logistics, energy, weather and
# MAGIC commerce: German states per day, weekly goods flows of the United States,
# MAGIC monthly border trade, Brazilian states per day and home energy units per German
# MAGIC district and month. Each dataset gets its features, the contract, the split, the
# MAGIC fit and the family rows. A realised value is at least two days old; the measured
# MAGIC weather of the day stands in for a forecast.

# COMMAND ----------

# DBTITLE 1,ML library
# MAGIC %run ../_ml_lib

# COMMAND ----------

# DBTITLE 1,Configuration
ECO = "logistics"
SOURCE = "deutsche_bahn"
LOGISTICS_ANALYTICS = ANALYTICS_SCHEMAS["logistics"]
ENERGY_ANALYTICS = ANALYTICS_SCHEMAS["energy"]
RULES = load_yaml("src/schemas/mappings/analytics_rules.yml")
# months before -> the days that name the lag
MONTH_LAG_DAYS = {1: 31, 2: 60, 3: 90, 12: 365}
# age in days of a purchase that is counted: units are registered late
PURCHASE_LAG_DAYS = 28
CALENDAR_GERMANY = [
    "local_date",
    "day_of_week",
    "is_weekend",
    "month",
    "is_holiday",
    "is_bridge_day",
]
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

# DBTITLE 1,Read Gold and the analytics tables
state_daily = read_gold(
    "germany_state_daily", source=SOURCE, schema=LOGISTICS_ANALYTICS
)
flow_signals = read_gold(
    "us_goods_flow_weekly_signals", source=SOURCE, schema=LOGISTICS_ANALYTICS
)
market_price = read_gold(
    "market_price_daily", source="energy_charts", schema=ENERGY_ANALYTICS
)
freight = read_gold("freight_statistic", source="freight_rail")
orders = read_gold("marketplace_record", source="olist").filter(
    F.col("record_kind") == "marketplace_order"
)
train_stop = read_gold("train_stop", source=SOURCE)
units = read_gold("generation_unit", source="mastr")
region_statistic = read_gold("economic_statistic", source="eurostat").filter(
    F.col("record_kind") == "region_statistic"
)

# COMMAND ----------


# DBTITLE 1,Helpers -- trailing windows, month lags and logarithmic changes
def trailing(keys, date_col, first, last):
    """The rows of a series that are `first` to `last` days older than the row."""
    day = F.datediff(F.col(date_col), F.lit("1970-01-01").cast("date"))
    return Window.partitionBy(*keys).orderBy(day).rangeBetween(-last, -first)


def add_month_lags(df, *, keys, date_col, cols, months):
    """The value so many months before as `<col>_lag<days>d` (first day of a month)."""
    out = df
    for n in months:
        shifted = df.select(
            *keys,
            F.add_months(date_col, n).alias(date_col),
            *[F.col(c).alias(f"{c}_lag{MONTH_LAG_DAYS[n]}d") for c in cols],
        )
        out = out.join(shifted, [*keys, date_col], "left")
    return out


def log_change(new, old):
    """ln(new / old); NULL when one of the two is missing, zero or negative."""
    new, old = (F.col(c) if isinstance(c, str) else c for c in (new, old))
    return F.when((new > 0) & (old > 0), F.log(new / old))


# COMMAND ----------

# DBTITLE 1,German states per day -- targets and stress limits
# A stress day has a late share and a power price at or above their limits. The limits
# come from the days of the train partition: one for each state, one for the price.
_train_from, _train_to = SPLIT_CALENDARS["state_day"]["train"]
_percentile = RULES["state_stress_percentile"]
_price = "national_power_price_eur_per_mwh"
state_days = state_daily.withColumn(
    "home_units_added",
    sum(F.col(f"{product}_units_added") for product in HOME_ENERGY_PRODUCTS),
)
_limit_days = state_days.filter(F.col("local_date").between(_train_from, _train_to))
late_limits = _limit_days.groupBy("state_name").agg(
    F.percentile("late_share", _percentile).alias("_late_limit")
)
price_limit = (
    _limit_days.select("local_date", _price)
    .distinct()
    .agg(F.percentile(_price, _percentile))
    .first()[0]
)
state_targets = state_days.join(F.broadcast(late_limits), "state_name").select(
    "state_name",
    "local_date",
    F.col("late_share").alias("target_train_late_share"),
    F.col("home_units_added").alias("target_home_units_added"),
    (
        (F.col("late_share") >= F.col("_late_limit")) & (F.col(_price) >= price_limit)
    ).alias("target_is_stress_day"),
)
BLOCKS["germany_state_day"] = [
    (
        "stress_day_price_limit",
        markdown_table(["eur_per_mwh"], [(round(price_limit, 2),)]),
    )
]

# COMMAND ----------

# DBTITLE 1,German states per day -- features and frame
# The day-ahead price of a day is published on the day before. The weather and the
# sunshine of the day are measured; they stand in for the forecast of that day.
STATE = ["state_name"]
state_history = state_days.select(
    *STATE,
    "local_date",
    "late_share",
    "canceled_share",
    "train_stop_count",
    "national_consumption_mwh",
    _price,
    "home_units_added",
)
state_history = add_date_lags(
    state_history,
    keys=STATE,
    date_col="local_date",
    cols=[
        "late_share",
        "canceled_share",
        "train_stop_count",
        "national_consumption_mwh",
        _price,
    ],
    lags=[MIN_REALISED_LAG_DAYS, 7],
)
state_history = state_history.join(
    add_date_lags(
        state_days.select(*STATE, "local_date", "home_units_added"),
        keys=STATE,
        date_col="local_date",
        cols=["home_units_added"],
        lags=[PURCHASE_LAG_DAYS, 35, 364],
    ).drop("home_units_added"),
    [*STATE, "local_date"],
    "left",
).withColumns(
    {
        "late_share_mean_7d_lag2": F.avg("late_share").over(
            trailing(STATE, "local_date", 2, 8)
        ),
        "late_share_mean_28d_lag2": F.avg("late_share").over(
            trailing(STATE, "local_date", 2, 29)
        ),
        "home_units_added_mean_28d_lag28": F.avg("home_units_added").over(
            trailing(STATE, "local_date", 28, 55)
        ),
    }
)
last_weather_day = (
    state_days.filter(F.col("mean_air_temperature_degc").isNotNull())
    .agg(F.max("local_date"))
    .first()[0]
)
FRAMES["germany_state_day"] = assembled_frame(
    state_targets.filter(F.col("local_date").between(_train_from, last_weather_day)),
    [
        (
            country_calendar("DE", _train_from, last_weather_day.isoformat()).select(
                *CALENDAR_GERMANY
            ),
            ["local_date"],
        ),
        (
            state_days.select(
                *STATE,
                "local_date",
                *same_day_columns(
                    [*SAME_DAY_WEATHER, "national_sunshine_duration_minutes"]
                ),
                F.col(_price).alias("day_ahead_power_price_eur_per_mwh"),
            ),
            [*STATE, "local_date"],
        ),
        (
            state_history.select(
                *STATE,
                "local_date",
                *[c for c in state_history.columns if "_lag" in c],
            ),
            [*STATE, "local_date"],
        ),
    ],
    extra={"provenance_tier": F.lit("constructed")},
)

# COMMAND ----------

# DBTITLE 1,United States signals -- weekly and monthly history
# A monthly indicator is published weeks after its month, so the newest one that a row
# reads is three months old. The accident reports give the air temperature.
WEEKLY_SIGNALS = ["diesel_price_usd_per_gallon", "accident_air_temperature_fahrenheit"]
MONTHLY_SIGNALS = list(RULES["us_goods_flow"]["monthly"])
_signal_week = flow_signals.groupBy("week_start").agg(
    *[F.max(c).alias(c) for c in (*WEEKLY_SIGNALS, *MONTHLY_SIGNALS)]
)
signal_weeks = add_date_lags(
    _signal_week.select("week_start", *WEEKLY_SIGNALS),
    keys=[],
    date_col="week_start",
    cols=WEEKLY_SIGNALS,
    lags=[7, 14, 35],
).withColumn(
    "diesel_log_change_4w_lag7",
    log_change("diesel_price_usd_per_gallon_lag7", "diesel_price_usd_per_gallon_lag35"),
)
signal_weeks = signal_weeks.select(
    "week_start",
    *[f"{c}_lag{n}" for c in WEEKLY_SIGNALS for n in (7, 14)],
    "diesel_log_change_4w_lag7",
)
_signal_month = _signal_week.groupBy(
    F.trunc("week_start", "month").alias("month_start")
).agg(
    *[F.avg(c).alias(c) for c in WEEKLY_SIGNALS],
    *[F.max(c).alias(c) for c in MONTHLY_SIGNALS],
)
_signal_month = add_month_lags(
    _signal_month,
    keys=[],
    date_col="month_start",
    cols=MONTHLY_SIGNALS,
    months=[3],
).withColumns(
    {f"{c}_log_change_3m": log_change(c, f"{c}_lag90d") for c in MONTHLY_SIGNALS}
)


def shifted_months(columns, months):
    """The monthly signals so many months before, named by the days of the lag."""
    days = MONTH_LAG_DAYS[months]
    return _signal_month.select(
        F.add_months("month_start", months).alias("month_start"),
        *[F.col(c).alias(f"{c}_lag{days}d") for c in columns],
    )


month_signals = shifted_months(
    [*MONTHLY_SIGNALS, *[f"{c}_log_change_3m" for c in MONTHLY_SIGNALS]], 3
)

# COMMAND ----------

# DBTITLE 1,Goods flows per week -- change against the week before
# The change is the natural logarithm of the ratio, so a carload count and a barge rate
# have one scale. The week before is known when the week is predicted.
FLOW = ["flow_type", "flow_name"]
flow_changes = add_date_lags(
    flow_signals.select(*FLOW, "week_start", "flow_value"),
    keys=FLOW,
    date_col="week_start",
    cols=["flow_value"],
    lags=[7],
).withColumn("flow_log_change", log_change("flow_value", "flow_value_lag7"))
flow_history = add_date_lags(
    flow_changes,
    keys=FLOW,
    date_col="week_start",
    cols=["flow_log_change"],
    lags=[7, 14, 21, 28, 364],
).withColumns(
    {
        f"flow_log_ratio_to_mean_{weeks}w_lag7": log_change(
            F.col("flow_value_lag7"),
            F.avg("flow_value").over(trailing(FLOW, "week_start", 7, 7 * weeks)),
        )
        for weeks in (4, 52)
    }
)
FRAMES["us_goods_flow_weekly"] = assembled_frame(
    flow_history.filter(F.col("flow_log_change").isNotNull())
    .withColumnRenamed("flow_log_change", "target_flow_log_change")
    .drop("flow_value", "flow_value_lag7")
    .withColumn("month_start", F.trunc("week_start", "month")),
    [(signal_weeks, ["week_start"]), (month_signals, ["month_start"])],
    extra={
        "month": F.month("week_start"),
        "iso_week": F.weekofyear("week_start"),
        "provenance_tier": F.lit("constructed"),
    },
).drop("month_start")

# COMMAND ----------

# DBTITLE 1,Border trade per month -- change against the month before
# The source gives the same trade three times: by state and good, by state and port, and
# by port and good. Only the rows by port and good are added up.
TRADE = ["commodity_code", "country_code", "trade_direction"]
trade_months = (
    freight.filter(
        (F.col("series") == "transborder_freight")
        & F.col("commodity_code").isNotNull()
        & F.col("state_code").isNull()
    )
    .groupBy(*TRADE, F.trunc("period_date", "month").alias("month_start"))
    .agg(F.sum("value").alias("trade_value"))
)
trade_changes = add_month_lags(
    trade_months,
    keys=TRADE,
    date_col="month_start",
    cols=["trade_value"],
    months=[1],
).withColumn("trade_log_change", log_change("trade_value", "trade_value_lag31d"))
trade_history = add_month_lags(
    trade_changes,
    keys=TRADE,
    date_col="month_start",
    cols=["trade_log_change"],
    months=[1, 2, 3, 12],
).withColumns(
    {
        # the twelve months before start 28 to 366 days before the row
        "trade_log_ratio_to_mean_12m_lag31d": log_change(
            F.col("trade_value_lag31d"),
            F.avg("trade_value").over(trailing(TRADE, "month_start", 28, 366)),
        ),
        "trade_log_value_lag31d": F.log1p("trade_value_lag31d"),
    }
)
FRAMES["border_trade_monthly"] = assembled_frame(
    trade_history.filter(F.col("trade_log_change").isNotNull())
    .withColumnRenamed("trade_log_change", "target_trade_log_change")
    .drop("trade_value", "trade_value_lag31d"),
    [
        (month_signals, ["month_start"]),
        (shifted_months(WEEKLY_SIGNALS, 2), ["month_start"]),
    ],
    extra={
        "month": F.month("month_start"),
        "provenance_tier": F.lit("constructed"),
    },
)

# COMMAND ----------

# DBTITLE 1,Brazilian states per day -- orders, deliveries and freight cost
# Every state has a row for every day, also a day without an order. A delivery counts on
# the day it arrives, because its delay is known then.
ORDER_STATE = ["customer_state_code"]
_first_order_day, _last_order_day = RULES["olist_order_days"]
calendar_brazil = country_calendar(
    "BR", _first_order_day, _last_order_day
).withColumnRenamed("local_date", "purchase_date")
_is_late = F.coalesce("is_delivered_late", F.when(overdue_order(orders), F.lit(True)))
order_days = orders.groupBy(
    *ORDER_STATE, F.to_date("purchase_timestamp_local").alias("purchase_date")
).agg(
    F.count(F.lit(1)).alias("orders"),
    F.avg(_is_late.cast("double")).alias("target_order_late_share"),
    F.sum("item_freight_total").alias("_freight"),
)
delivery_days = orders.groupBy(
    *ORDER_STATE,
    F.to_date("delivered_to_customer_timestamp_local").alias("purchase_date"),
).agg(
    F.count("is_delivered_late").alias("_deliveries"),
    F.count(F.when(F.col("is_delivered_late"), 1)).alias("_late_deliveries"),
)
state_cities = orders.groupBy(*ORDER_STATE).agg(
    F.max("weather_location_key").alias("weather_location_key")
)
brazil_days = (
    state_cities.crossJoin(calendar_brazil.select("purchase_date"))
    .join(order_days, [*ORDER_STATE, "purchase_date"], "left")
    .join(delivery_days, [*ORDER_STATE, "purchase_date"], "left")
    .fillna(0, ["orders", "_freight", "_deliveries", "_late_deliveries"])
)

# COMMAND ----------

# DBTITLE 1,Brazilian states per day -- features and frame
_four_weeks = trailing(ORDER_STATE, "purchase_date", 2, 29)
_all_states = Window.partitionBy("purchase_date")
brazil_history = add_date_lags(
    brazil_days.withColumn("national_orders", F.sum("orders").over(_all_states)),
    keys=ORDER_STATE,
    date_col="purchase_date",
    cols=["orders", "national_orders"],
    lags=[MIN_REALISED_LAG_DAYS, 7],
).withColumns(
    {
        "orders_mean_7d_lag2": F.avg("orders").over(
            trailing(ORDER_STATE, "purchase_date", 2, 8)
        ),
        "orders_mean_28d_lag2": F.avg("orders").over(_four_weeks),
        "late_delivery_share_28d_lag2": ratio(
            F.sum("_late_deliveries").over(_four_weeks),
            F.sum("_deliveries").over(_four_weeks),
        ),
        "mean_order_freight_28d_lag2": ratio(
            F.sum("_freight").over(_four_weeks), F.sum("orders").over(_four_weeks)
        ),
    }
)
weather_brazil = weather_daily_wide(
    daily_weather("era5"),
    [
        ("air_temperature", "mean"),
        ("air_temperature", "max"),
        ("precipitation", "sum"),
        ("wind_gust_10m", "max"),
    ],
)
weather_brazil = weather_brazil.select(
    F.col("location_key").alias("weather_location_key"),
    F.col("local_date").alias("purchase_date"),
    *[
        F.col(c).alias(c.replace("weather_", "same_day_", 1))
        for c in weather_brazil.columns
        if c.startswith("weather_")
    ],
)
FRAMES["brazil_state_day"] = assembled_frame(
    brazil_history.withColumn("target_orders", F.col("orders")).drop(
        "orders", "national_orders", "_freight", "_deliveries", "_late_deliveries"
    ),
    [
        (calendar_brazil, ["purchase_date"]),
        (weather_brazil, ["weather_location_key", "purchase_date"]),
    ],
    extra={"provenance_tier": F.lit("constructed")},
).drop("weather_location_key")

# COMMAND ----------

# DBTITLE 1,Home energy units per district and month -- the full grid
# A district and month without a new unit counts 0. The newest months are left out,
# because units are registered late. The history starts two years before the first row.
DISTRICT = ["nuts_region_code", "home_energy_product"]
_first_month = SPLIT_CALENDARS["buildout_month"]["train"][0]
_history_from = F.add_months(F.lit(_first_month).cast("date"), -24)
_last_month = F.trunc(F.lit(last_complete_register_day(units, RULES)), "month")
months = spark.range(1).select(
    F.explode(F.sequence(_history_from, _last_month, F.expr("interval 1 month"))).alias(
        "month_start"
    )
)
home_units = home_energy_units(units, RULES).filter(
    F.col("nuts_region_code").isNotNull()
)
# a few units of a district name another state: the most frequent state counts
districts = home_units.groupBy("nuts_region_code").agg(
    F.mode("federal_state").alias("federal_state")
)
products = spark.createDataFrame(
    [(name,) for name in HOME_ENERGY_PRODUCTS], "home_energy_product string"
)
units_per_month = home_units.groupBy(
    *DISTRICT, F.trunc("commissioning_day", "month").alias("month_start")
).agg(F.count(F.lit(1)).alias("units_added"))
_by_month = Window.partitionBy(*DISTRICT).orderBy("month_start")
home_months = add_month_lags(
    districts.crossJoin(products)
    .crossJoin(months)
    .join(units_per_month, [*DISTRICT, "month_start"], "left")
    .fillna(0, ["units_added"]),
    keys=DISTRICT,
    date_col="month_start",
    cols=["units_added"],
    months=[2, 3, 12],
).withColumns(
    {
        "units_added_mean_3m_lag60d": F.avg("units_added").over(
            _by_month.rowsBetween(-4, -2)
        ),
        "units_added_mean_12m_lag60d": F.avg("units_added").over(
            _by_month.rowsBetween(-13, -2)
        ),
    }
)

# COMMAND ----------

# DBTITLE 1,Home energy units -- sunshine of the state and power price a year before
# The weather stations of a state are the stations nearest to its railway stations.
state_weather_stations = (
    train_stop.filter(F.col("weather_location_key").isNotNull())
    .select(
        F.lower("place_region_name").alias("federal_state"),
        F.col("weather_location_key").alias("location_key"),
    )
    .distinct()
)
_since_history = F.col("local_date") >= _history_from
sunshine_months = (
    station_days(
        daily_weather("dwd").filter(_since_history),
        read_gold("weather_observation", source="dwd").filter(_since_history),
        RULES,
    )
    .join(F.broadcast(state_weather_stations), "location_key")
    .groupBy("federal_state", F.trunc("local_date", "month").alias("month_start"))
    .agg(F.avg("sunshine_duration_minutes").alias("sunshine_minutes_per_day"))
)
sunshine_history = (
    months.crossJoin(state_weather_stations.select("federal_state").distinct())
    .join(sunshine_months, ["federal_state", "month_start"], "left")
    .select("federal_state", "month_start", "sunshine_minutes_per_day")
)
sunshine_history = add_month_lags(
    sunshine_history,
    keys=["federal_state"],
    date_col="month_start",
    cols=["sunshine_minutes_per_day"],
    months=[2, 12],
).drop("sunshine_minutes_per_day")
price_months = (
    one_resolution(
        market_price.filter(F.col("market_area_code") == RULES["home_market_area"]),
        ["local_date"],
        "interval_seconds",
        largest=True,
    )
    .groupBy(F.trunc("local_date", "month").alias("month_start"))
    .agg(F.avg("mean_price_eur_per_mwh").alias("_price"))
)
# the mean of the months 12 to 18 before the row
price_history = (
    months.join(price_months, "month_start", "left")
    .withColumn(
        "power_price_mean_7m_lag365d",
        F.avg("_price").over(
            Window.partitionBy(F.lit(1)).orderBy("month_start").rowsBetween(-18, -12)
        ),
    )
    .drop("_price")
)

# COMMAND ----------

# DBTITLE 1,Home energy units -- population and income of the district, and the frame
# The regional statistics of a year are published late: a row reads the year two years
# before, or the last year of the table.
region_years = region_statistic.groupBy(
    F.col("region_code").alias("nuts_region_code"),
    F.col("year").alias("_statistic_year"),
).agg(
    F.max(F.when(F.col("indicator") == "population", F.col("value") * 1000)).alias(
        "population"
    ),
    F.max(F.when(F.col("unit_code") == "EUR_HAB", F.col("value"))).alias(
        "gross_domestic_product_per_person_eur"
    ),
)
_last_statistic_year = region_years.agg(F.max("_statistic_year")).first()[0]
FRAMES["home_energy_purchase_monthly"] = assembled_frame(
    home_months.filter(F.col("month_start") >= _first_month)
    .withColumnRenamed("units_added", "target_units_added")
    .withColumn(
        "_statistic_year",
        F.least(F.year("month_start") - 2, F.lit(_last_statistic_year)),
    ),
    [
        (region_years, ["nuts_region_code", "_statistic_year"]),
        (sunshine_history, ["federal_state", "month_start"]),
        (price_history, ["month_start"]),
    ],
    extra={
        "month": F.month("month_start"),
        "provenance_tier": F.lit("constructed"),
    },
).drop("_statistic_year")

# COMMAND ----------

# DBTITLE 1,Build the datasets -- contract, split, fit and the family rows
require_dropped_features(FRAMES)
build_datasets(FRAMES, rid=rid, source=SOURCE, blocks=BLOCKS, rebuild=REBUILD)

# COMMAND ----------

# DBTITLE 1,Summary
print_dataset_status(ECO, FRAMES)
