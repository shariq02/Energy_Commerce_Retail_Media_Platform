# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # ANALYTICS ENERGY -- ASSET, SITE AND WEATHER MARTS
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** November 2026
# MAGIC
# MAGIC **Purpose:** 11 `energy_analytics` tables: installed capacity, unit lifecycle
# MAGIC events, monthly utilisation, the regional fleet, the yearly capacity margin,
# MAGIC operator concentration, the support scheme build-out, the adoption of solar and
# MAGIC battery units by region, daily site energy with the site weather, national
# MAGIC weather against generation, and the station days beyond the percentile of the
# MAGIC earlier years of their station and month. Runs after `01_market_marts`.

# COMMAND ----------

# DBTITLE 1,Common library
# MAGIC %run ../../_common

# COMMAND ----------

# DBTITLE 1,Configuration
SOURCE = "mastr"
COMPONENT = "analytics/energy/02_asset_site_weather_marts"
RID = analytics_run_id()
RULES = load_yaml("src/schemas/mappings/analytics_rules.yml")
SCHEMA = ANALYTICS_SCHEMAS["energy"]
GATE = {"source": SOURCE, "component": COMPONENT, "rid": RID}
COMMON = {**GATE, "schema": SCHEMA}
HOME = RULES["home_market_area"]
WEATHER_SOURCE = RULES["station_weather_source"]
SITE_SOURCE = "honda_iot"
# unit lifecycle dates -> event kind of fleet_lifecycle_event
UNIT_DATES = {
    "commissioning_date": "commissioning",
    "provisional_shutdown_start_date": "provisional_shutdown",
    "final_decommissioning_date": "final_decommissioning",
}
# date columns of a register event, the first filled one is its date; the last one is
# only the day of the last register update (`event_date_source` names the column)
EVENT_DATES = (
    "decision_date",
    "recommissioning_date",
    "grid_operator_change_effective_date",
    "last_updated_at",
)
# dates of the two support registrations of a unit, the first filled one counts
SUPPORT_DATES = (
    "renewable_energy_act_commissioning_date",
    "commissioning_date",
    "registration_date",
)
SUPPORT_PREFIXES = ("renewable_support_", "chp_support_")
UNIT_ATTRIBUTES = [
    "unit_id",
    "unit_type",
    "carrier_key",
    "generation_technology",
    "federal_state",
    "operator_id",
    "capacity_net_kw",
]
STATION_MEASURES = (
    "mean_air_temperature_degc",
    "min_air_temperature_degc",
    "max_air_temperature_degc",
    "mean_wind_speed_m_per_s",
    "max_wind_gust_m_per_s",
    "precipitation_mm",
    "mean_global_radiation_w_per_m2",
    "sunshine_duration_minutes",
)
TABLES = {}

# COMMAND ----------

# DBTITLE 1,Function -- the units in operation at the end of a period


def operating_at(units, end):
    """Units commissioned on or before `end` and not finally decommissioned by it."""
    commissioned = F.col("commissioning_date") <= end
    retired = F.col("final_decommissioning_date") <= end
    return units.filter(commissioned & (retired.isNull() | ~retired))


# COMMAND ----------

# DBTITLE 1,Read Gold
gold = {
    table: read_gold(table, source=SOURCE)
    for table in (
        "generation_unit",
        "unit_event",
        "capacity_plan",
        "grid_connection_point",
        "market_actor",
        "energy_component",
        "channel_reading",
        "weather_observation",
        "weather_daily",
        "grid_intervention_event",
    )
}
# every register date of a unit or an event is a local day from here on
units = with_register_days(
    gold["generation_unit"],
    [*UNIT_DATES, *(f"{p}{name}" for p in SUPPORT_PREFIXES for name in SUPPORT_DATES)],
)
unit_events = with_register_days(gold["unit_event"], EVENT_DATES)
generation_daily = read_gold(
    "generation_by_carrier_daily", source=SOURCE, schema=SCHEMA
)
dim_place = read_shared_conformed("dim_place").select("location_key", "name", "region")
operator_names = (
    gold["market_actor"]
    .groupBy(F.col("market_actor_id").alias("operator_id"))
    .agg(F.min("company_name").alias("operator_name"))
)
consumption = gold["energy_component"].filter(
    (F.col("source_system") != SITE_SOURCE)
    & (F.col("component_group") == "balance")
    & (F.col("component_kind") == "consumption")
    & (F.col("market_area_code") == HOME)
)

# Units with the same carrier and dates count together: the period tables below cross
# these groups with the periods, not the single units.
unit_groups = units.groupBy(
    "carrier_key", "commissioning_date", "final_decommissioning_date"
).agg(
    F.sum("capacity_net_kw").alias("capacity_net_kw"),
    F.count(F.lit(1)).alias("unit_count"),
)

# COMMAND ----------

# DBTITLE 1,Transform -- capacity_registry (units and capacity by register attributes)
point_attributes = (
    gold["grid_connection_point"]
    .groupBy("location_id")
    .agg(
        sorted_values("voltage_level").alias("voltage_levels"),
        sorted_values("control_zone").alias("control_zones"),
    )
)
registry_grain = [
    "carrier_key",
    "generation_technology",
    "federal_state",
    "voltage_levels",
    "control_zones",
    "operator_id",
    "lifecycle_state",
    "commissioning_year",
]
TABLES["capacity_registry"] = (
    add_provenance(
        units.withColumn("commissioning_year", F.year("commissioning_date"))
        .join(point_attributes, "location_id", "left")
        .groupBy(*registry_grain)
        .agg(
            F.count(F.lit(1)).alias("unit_count"),
            (F.sum("capacity_net_kw") / 1000.0).alias("capacity_net_mw"),
            (F.sum("capacity_gross_kw") / 1000.0).alias("capacity_gross_mw"),
        )
        .join(operator_names, "operator_id", "left"),
        SOURCE,
        RID,
    ),
    registry_grain,
)

# COMMAND ----------

# DBTITLE 1,Transform -- fleet_lifecycle_event (register events and unit dates per unit)
by_support = units.select(
    F.col("renewable_energy_act_support_id").alias("_support_id"),
    F.col("unit_id").alias("_support_unit"),
    F.col("unit_type").alias("_support_unit_type"),
).filter(F.col("_support_id").isNotNull())
by_authorisation = units.select(
    F.col("authorisation_id").alias("_authorisation_id"),
    F.col("unit_id").alias("_authorisation_unit"),
    F.col("unit_type").alias("_authorisation_unit_type"),
).filter(F.col("_authorisation_id").isNotNull())
lifecycle = (
    unit_events.join(
        by_support,
        F.col("renewable_energy_act_support_id") == F.col("_support_id"),
        "left",
    )
    .join(
        by_authorisation,
        F.col("authorisation_id") == F.col("_authorisation_id"),
        "left",
    )
    .select(
        "event_kind",
        "source_record_id",
        F.coalesce("unit_id", "_support_unit", "_authorisation_unit").alias("unit_id"),
        F.coalesce("_support_unit_type", "_authorisation_unit_type").alias(
            "event_unit_type"
        ),
        F.coalesce(*EVENT_DATES).alias("event_date"),
        F.coalesce(
            *[F.when(F.col(name).isNotNull(), F.lit(name)) for name in EVENT_DATES]
        ).alias("event_date_source"),
        "market_actor_id",
        "location_id",
        "change_type",
        "previous_grid_operator_id",
        "new_grid_operator_id",
        "authorisation_type",
        "repowering_type",
        "capacity_increase",
    )
)
for column, kind in UNIT_DATES.items():
    lifecycle = lifecycle.unionByName(
        units.filter(F.col(column).isNotNull()).select(
            F.lit(kind).alias("event_kind"),
            "source_record_id",
            "unit_id",
            F.col("unit_type").alias("event_unit_type"),
            F.col(column).alias("event_date"),
            F.lit(column).alias("event_date_source"),
        ),
        allowMissingColumns=True,
    )
# a unit listed under two unit types (same unit_id) keeps one row per unit type
unit_attributes = units.select(*UNIT_ATTRIBUTES)
one_event = Window.partitionBy("event_kind", "source_record_id")
TABLES["fleet_lifecycle_event"] = (
    add_provenance(
        lifecycle.join(
            unit_attributes,
            (lifecycle["unit_id"] == unit_attributes["unit_id"])
            & (
                lifecycle["event_unit_type"].isNull()
                | (lifecycle["event_unit_type"] == unit_attributes["unit_type"])
            ),
            "left",
        )
        .drop(unit_attributes["unit_id"])
        .drop("event_unit_type")
        # one authorisation or support registration can cover several units
        .withColumn("event_unit_count", F.count(F.lit(1)).over(one_event)),
        SOURCE,
        RID,
    ),
    ["event_kind", "source_record_id", "unit_id", "unit_type"],
)

# COMMAND ----------

# DBTITLE 1,Transform -- capacity in operation on each day with generation data
# The capacity of a day is the running sum of the units that opened minus the units
# that closed; a unit counts until the day before its closing date.
generation_day = one_resolution(
    generation_daily,
    ["market_area_code", "carrier_key", "local_date"],
    "resolution_seconds",
    largest=False,
).withColumn(
    # a carrier with several source series has an interval of each series
    "_hours",
    F.col("interval_count")
    * F.col("resolution_seconds")
    / 3600.0
    / F.greatest("filter_count", "source_count"),
)
opened = unit_groups.filter(F.col("commissioning_date").isNotNull())
capacity_change = opened.select(
    "carrier_key",
    F.col("commissioning_date").alias("local_date"),
    F.col("capacity_net_kw").alias("_change_kw"),
).unionByName(
    opened.filter(F.col("final_decommissioning_date").isNotNull()).select(
        "carrier_key",
        F.greatest("commissioning_date", "final_decommissioning_date").alias(
            "local_date"
        ),
        (-F.col("capacity_net_kw")).alias("_change_kw"),
    )
)
until_day = (
    Window.partitionBy("carrier_key")
    .orderBy("local_date")
    .rangeBetween(Window.unboundedPreceding, Window.currentRow)
)
capacity_day = (
    capacity_change.groupBy("carrier_key", "local_date")
    .agg(F.sum("_change_kw").alias("_change_kw"))
    .withColumn("_is_day", F.lit(False))
    .unionByName(
        generation_day.filter(F.col("market_area_code") == HOME)
        .select("carrier_key", "local_date")
        .distinct()
        .withColumn("_is_day", F.lit(True)),
        allowMissingColumns=True,
    )
    .withColumn("_capacity_mw", F.sum("_change_kw").over(until_day) / 1000.0)
    .filter("_is_day")
    .select(
        F.lit(HOME).alias("market_area_code"),
        "carrier_key",
        "local_date",
        "_capacity_mw",
    )
)

# COMMAND ----------

# DBTITLE 1,Transform -- capacity_utilisation_monthly (generation against capacity)
# Generation, capacity and hours cover the same days, so a month with missing days is
# not too low. The capacity and the unit count of the month end stay beside it.
possible = F.col("_capacity_mw") * F.col("_hours")
monthly_generation = (
    generation_day.join(
        capacity_day, ["market_area_code", "carrier_key", "local_date"], "left"
    )
    .groupBy(
        "market_area_code", "carrier_key", F.trunc("local_date", "month").alias("month")
    )
    .agg(
        F.sum("generation_mwh").alias("generation_mwh"),
        F.countDistinct("local_date").alias("generation_day_count"),
        F.sum("_hours").alias("hours_with_data"),
        F.sum(possible).alias("possible_generation_mwh"),
    )
    .withColumn(
        "mean_capacity_net_mw", ratio("possible_generation_mwh", "hours_with_data")
    )
)
months = (
    monthly_generation.select("month")
    .distinct()
    .withColumn("_month_end", F.last_day("month"))
)
monthly_capacity = (
    operating_at(unit_groups.crossJoin(F.broadcast(months)), F.col("_month_end"))
    .groupBy("carrier_key", "month")
    .agg(
        (F.sum("capacity_net_kw") / 1000.0).alias("capacity_net_mw"),
        F.sum("unit_count").alias("unit_count"),
    )
    .withColumn("market_area_code", F.lit(HOME))
)
utilisation_grain = ["market_area_code", "carrier_key", "month"]
hours = F.datediff(F.add_months("month", 1), F.col("month")) * 24
TABLES["capacity_utilisation_monthly"] = (
    add_provenance(
        monthly_generation.join(monthly_capacity, utilisation_grain, "full")
        .withColumn("hours_in_month", hours)
        .withColumn("utilisation", ratio("generation_mwh", "possible_generation_mwh"))
        .withColumn("utilisation_is_above_one", F.col("utilisation") > 1),
        SOURCE,
        RID,
    ),
    utilisation_grain,
)

# COMMAND ----------

# DBTITLE 1,Transform -- regional_fleet_monthly (units and capacity by state, type and month)
# Units commissioned or decommissioned before FLEET_START count in its first month (set).
FLEET_START = "2000-01-01"
fleet_grain = ["federal_state", "unit_type", "month"]
# A unit without a commissioning date is not in the fleet yet.


def fleet_month(column):
    """The month of a date, FLEET_START at the earliest; an empty date stays empty
    (`greatest` alone would skip it and give FLEET_START)."""
    month = F.trunc(column, "month")
    return F.when(month.isNotNull(), F.greatest(month, F.lit(FLEET_START).cast("date")))


regional = units.filter(
    F.col("federal_state").isNotNull() & F.col("commissioning_date").isNotNull()
).select(
    "federal_state",
    "unit_type",
    "capacity_net_kw",
    fleet_month("commissioning_date").alias("_start"),
    fleet_month("final_decommissioning_date").alias("_end"),
)
# a unit cannot leave the fleet before it joins
regional = regional.withColumn(
    "_end", F.when(F.col("_end").isNotNull(), F.greatest("_start", "_end"))
)


def fleet_events(moment, units_name, capacity_name):
    """Units and capacity (MW) that begin or end in each month."""
    return (
        regional.filter(F.col(moment).isNotNull())
        .groupBy("federal_state", "unit_type", F.col(moment).alias("month"))
        .agg(
            F.count(F.lit(1)).alias(units_name),
            (F.sum("capacity_net_kw") / 1000.0).alias(capacity_name),
        )
    )


month_spine = spark.sql(
    f"SELECT explode(sequence(DATE'{FLEET_START}', "
    "trunc(current_date(), 'month'), interval 1 month)) AS month"
)
running = (
    Window.partitionBy("federal_state", "unit_type")
    .orderBy("month")
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
)
fleet_counts = ("units_added", "units_decommissioned")
fleet_capacity = ("capacity_added_mw", "capacity_decommissioned_mw")
fleet = (
    regional.select("federal_state", "unit_type")
    .distinct()
    .crossJoin(month_spine)
    .join(
        fleet_events("_start", *("units_added", "capacity_added_mw")),
        fleet_grain,
        "left",
    )
    .join(
        fleet_events("_end", *("units_decommissioned", "capacity_decommissioned_mw")),
        fleet_grain,
        "left",
    )
    .fillna(0, subset=[*fleet_counts, *fleet_capacity])
    .withColumn(
        "unit_count",
        F.sum(F.col("units_added") - F.col("units_decommissioned")).over(running),
    )
    .withColumn(
        "capacity_net_mw",
        F.sum(F.col("capacity_added_mw") - F.col("capacity_decommissioned_mw")).over(
            running
        ),
    )
)
TABLES["regional_fleet_monthly"] = (add_provenance(fleet, SOURCE, RID), fleet_grain)

# COMMAND ----------

# DBTITLE 1,Transform -- capacity_margin_yearly (capacity, plan and peak load per year)
# The peak is the highest hour; a year without hourly or quarter-hour values has only
# the highest daily mean, which is no peak. A margin needs the hours of the full year,
# because the peak can be in a missing month.
load_year = F.year("local_date").alias("year")
hourly_load = (
    consumption.filter(F.col("interval_seconds") <= 3600)
    .groupBy(
        load_year,
        F.date_trunc("hour", "observation_timestamp_utc").alias("_hour"),
        "interval_seconds",
    )
    .agg(F.sum("energy_mwh").alias("_mwh"), F.count("energy_mwh").alias("_values"))
    .filter(F.col("_values") * F.col("interval_seconds") == 3600)
)
peak_load = (
    consumption.filter(F.col("interval_seconds") > 3600)
    .groupBy(load_year)
    .agg(
        F.max(F.col("energy_mwh") / (F.col("interval_seconds") / 3600.0)).alias(
            "highest_daily_mean_load_mw"
        )
    )
    .join(
        hourly_load.groupBy("year").agg(
            F.max("_mwh").alias("peak_load_mw"),
            F.countDistinct("_hour").alias("hourly_load_count"),
        ),
        "year",
        "full",
    )
)
section = F.regexp_replace(F.lower(F.col("capacity_section")), "[^a-z0-9]+", "_")
planned = (
    gold["capacity_plan"]
    .filter(~F.coalesce(F.col("is_total"), F.lit(False)))
    .withColumn("_column", F.concat(F.lit("planned_"), section, F.lit("_mw")))
    .groupBy("year")
    .pivot("_column")
    .agg(F.sum("capacity_mw"))
)
years = peak_load.select("year").union(planned.select("year")).distinct()
year_ends = years.withColumn("_year_end", F.make_date("year", F.lit(12), F.lit(31)))
is_firm = F.col("carrier_key").isNotNull() & ~F.col("carrier_key").isin(
    RULES["not_firm_carriers"]
)
installed = (
    operating_at(unit_groups.crossJoin(F.broadcast(year_ends)), F.col("_year_end"))
    .groupBy("year")
    .agg(
        (F.sum("capacity_net_kw") / 1000.0).alias("installed_capacity_mw"),
        (F.sum(F.when(is_firm, F.col("capacity_net_kw"))) / 1000.0).alias(
            "firm_capacity_mw"
        ),
    )
)
peak_is_complete = F.coalesce(
    F.col("hourly_load_count") >= RULES["peak_year_minimum_hours"], F.lit(False)
)
TABLES["capacity_margin_yearly"] = (
    add_provenance(
        years.join(installed, "year", "left")
        .join(peak_load, "year", "left")
        .join(planned, "year", "left")
        .withColumn("market_area_code", F.lit(HOME))
        .withColumn("peak_year_is_complete", peak_is_complete)
        .withColumns(
            {
                name: F.when(
                    F.col("peak_year_is_complete"),
                    F.col(capacity) - F.col("peak_load_mw"),
                )
                for name, capacity in (
                    ("capacity_margin_mw", "installed_capacity_mw"),
                    ("firm_capacity_margin_mw", "firm_capacity_mw"),
                )
            }
        ),
        SOURCE,
        RID,
    ),
    ["year"],
)

# COMMAND ----------

# DBTITLE 1,Transform -- operator_concentration (capacity share and HHI per year)
first_year = RULES["operator_concentration_first_year"]
concentration_ends = spark.range(first_year, _dt.date.today().year + 1).select(
    F.col("id").cast("int").alias("year"),
    F.make_date(F.col("id").cast("int"), F.lit(12), F.lit(31)).alias("_year_end"),
)
market = Window.partitionBy("carrier_key", "federal_state", "year")
concentration_grain = ["operator_id", "carrier_key", "federal_state", "year"]
# Units without an operator are no operator: the shares and the index leave them out,
# and `capacity_share_without_operator` says how much of the market that is.
no_operator = F.when(F.col("operator_id").isNull(), F.col("capacity_net_mw"))
TABLES["operator_concentration"] = (
    add_provenance(
        operating_at(
            units.crossJoin(F.broadcast(concentration_ends)), F.col("_year_end")
        )
        .groupBy(*concentration_grain)
        .agg(
            (F.sum("capacity_net_kw") / 1000.0).alias("capacity_net_mw"),
            F.count(F.lit(1)).alias("unit_count"),
        )
        .withColumn(
            "capacity_share_without_operator",
            ratio(
                F.coalesce(F.sum(no_operator).over(market), F.lit(0.0)),
                F.sum("capacity_net_mw").over(market),
            ),
        )
        .filter(F.col("operator_id").isNotNull())
        .withColumn("market_capacity_net_mw", F.sum("capacity_net_mw").over(market))
        .withColumn(
            "capacity_share", ratio("capacity_net_mw", "market_capacity_net_mw")
        )
        .withColumn(
            "herfindahl_hirschman_index",
            F.sum(F.pow(F.col("capacity_share") * 100.0, 2)).over(market),
        )
        .withColumn("operator_count", F.count(F.lit(1)).over(market))
        .join(operator_names, "operator_id", "left"),
        SOURCE,
        RID,
    ),
    concentration_grain,
)

# COMMAND ----------

# DBTITLE 1,Transform -- support_scheme_buildout (registrations by carrier and vintage)
# The support registrations are columns of generation_unit (prefix per support id);
# one registration is rebuilt from the units that carry its id.
SUPPORT_COLUMNS = [
    "support_scheme",
    "installed_capacity_kw",
    "electrical_combined_heat_and_power_capacity_kw",
    *SUPPORT_DATES,
    "auction_award_number",
]


def registrations_of(id_column, prefix):
    """One row per support registration, with the carrier and state of its units."""
    return (
        units.filter(F.col(id_column).isNotNull())
        .groupBy(id_column)
        .agg(
            F.min("carrier_key").alias("carrier_key"),
            F.min("federal_state").alias("federal_state"),
            *[F.first(f"{prefix}{name}").alias(name) for name in SUPPORT_COLUMNS],
        )
        .drop(id_column)
    )


buildout_grain = ["support_scheme", "carrier_key", "federal_state", "vintage_year"]

capacity_kw = F.coalesce(
    "installed_capacity_kw", "electrical_combined_heat_and_power_capacity_kw"
)
TABLES["support_scheme_buildout"] = (
    add_provenance(
        registrations_of("renewable_energy_act_support_id", SUPPORT_PREFIXES[0])
        .unionByName(
            registrations_of("combined_heat_and_power_support_id", SUPPORT_PREFIXES[1])
        )
        .withColumn("vintage_year", F.year(F.coalesce(*SUPPORT_DATES)))
        .groupBy(*buildout_grain)
        .agg(
            F.count(F.lit(1)).alias("registration_count"),
            (F.sum(capacity_kw) / 1000.0).alias("capacity_mw"),
            F.count("auction_award_number").alias("auction_award_count"),
        ),
        SOURCE,
        RID,
    ),
    buildout_grain,
)

# COMMAND ----------

# DBTITLE 1,Transform -- solar_adoption_monthly (solar and battery units by region)
# One row per region, unit group, size class, use area and month with a new unit. A
# closed unit stays in the sums: the table shows the adoption, not the fleet.
UNIT_GROUPS = {
    "rooftop solar": "rooftop_solar",
    "ground-mounted solar": "ground_mounted_solar",
    "plug-in solar": "plug_in_solar",
    "other solar": "other_solar",
}
capacity_gross = F.col("capacity_gross_kw")
size_class = F.lit(None).cast("string")
for entry in reversed(RULES["solar_size_classes"]):
    below = capacity_gross.isNotNull()
    if entry["limit"] is not None:
        below = capacity_gross <= entry["limit"]
    size_class = F.when(below, entry["name"]).otherwise(size_class)
adoption_series = ["region_code", "unit_group", "size_class", "use_area"]
adopted = (
    units.filter(
        F.col("unit_type").isin("solar", "electricity_storage")
        & F.col("nuts_region_code").isNotNull()
        & (F.col("commissioning_date") <= F.current_date())
    )
    .select(
        F.col("nuts_region_code").alias("region_code"),
        F.when(F.col("unit_type") == "electricity_storage", F.lit("battery_storage"))
        .otherwise(lit_map(UNIT_GROUPS)[F.col("solar_plant_type_label_en")])
        .alias("unit_group"),
        size_class.alias("size_class"),
        F.col("use_area_label_en").alias("use_area"),
        F.trunc("commissioning_date", "month").alias("month"),
        "capacity_gross_kw",
    )
    .groupBy(*adoption_series, "month")
    .agg(
        F.count(F.lit(1)).alias("units_added"),
        F.sum("capacity_gross_kw").alias("capacity_gross_added_kw"),
    )
)
to_date = (
    Window.partitionBy(*adoption_series)
    .orderBy("month")
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
)
region_names = (
    units.filter(F.col("nuts_region_code").isNotNull())
    .groupBy(F.col("nuts_region_code").alias("region_code"))
    .agg(
        F.mode("district").alias("region_name"),
        F.mode("federal_state").alias("federal_state"),
    )
)
# population and gross domestic product per person of the year of the month, or of the
# last year with a value (`region_statistic_year` names it)
region_year = (
    read_gold("economic_statistic", source="eurostat")
    .filter(F.col("record_kind") == "region_statistic")
    .groupBy("region_code", F.col("year").alias("region_statistic_year"))
    .agg(
        F.max(F.when(F.col("indicator") == "population", F.col("value") * 1000)).alias(
            "population"
        ),
        F.max(F.when(F.col("unit_code") == "EUR_HAB", F.col("value"))).alias(
            "gross_domestic_product_per_person_eur"
        ),
    )
)
year_range = region_year.agg(
    F.min("region_statistic_year"), F.max("region_statistic_year")
).first()
statistic_year = F.least(
    F.greatest(F.year("month"), F.lit(year_range[0])), F.lit(year_range[1])
)
TABLES["solar_adoption_monthly"] = (
    add_provenance(
        adopted.withColumns(
            {
                "units_added_to_date": F.sum("units_added").over(to_date),
                "capacity_gross_added_to_date_kw": F.sum(
                    "capacity_gross_added_kw"
                ).over(to_date),
                "region_statistic_year": statistic_year,
            }
        )
        .join(F.broadcast(region_names), "region_code", "left")
        .join(
            F.broadcast(region_year), ["region_code", "region_statistic_year"], "left"
        )
        .withColumn(
            "units_added_to_date_per_1000_people",
            ratio(F.col("units_added_to_date") * 1000.0, "population"),
        ),
        SOURCE,
        RID,
    ),
    [*adoption_series, "month"],
)

# COMMAND ----------

# DBTITLE 1,Transform -- station day values (DWD stations, complete days)
weather = gold["weather_observation"]
station_day = station_days(gold["weather_daily"], weather, RULES)

# COMMAND ----------

# DBTITLE 1,Transform -- site_energy_weather_daily (site energy per resolution, weather)
site_weather = (
    weather.filter(
        (F.col("source_system") == SITE_SOURCE)
        & F.col("air_temperature_degc").isNotNull()
    )
    .groupBy(*STATION_DAY)
    .agg(
        F.avg("air_temperature_degc").alias("mean_air_temperature_degc"),
        F.min("air_temperature_degc").alias("min_air_temperature_degc"),
        F.max("air_temperature_degc").alias("max_air_temperature_degc"),
        F.count(F.lit(1)).alias("weather_observation_count"),
    )
)
site_grain = [*STATION_DAY, "subsystem", "channel", "resolution_seconds"]
site_energy = (
    gold["channel_reading"]
    .filter(F.col("value_kind") == "increment")
    .withColumnRenamed("interval_seconds", "resolution_seconds")
    .groupBy(*site_grain, "unit")
    .agg(
        F.sum("value").alias("daily_energy"),
        F.count(F.lit(1)).alias("interval_count"),
    )
)
TABLES["site_energy_weather_daily"] = (
    add_provenance(
        site_energy.join(site_weather, STATION_DAY, "left"), SITE_SOURCE, RID
    ),
    site_grain,
)

# COMMAND ----------

# DBTITLE 1,Check -- every site of the energy rows has weather rows
unmatched_sites = (
    site_energy.select("location_key")
    .distinct()
    .join(site_weather.select("location_key").distinct(), "location_key", "left_anti")
    .count()
)
check(
    COMPONENT,
    SITE_SOURCE,
    "site_place_keys_match_weather",
    unmatched_sites == 0,
    detail=f"unmatched_site_count={unmatched_sites}",
    metric_value=float(unmatched_sites),
    rid=RID,
)

# COMMAND ----------

# DBTITLE 1,Transform -- weather_energy_daily (national weather against generation)
carriers = RULES["weather_generation_carriers"]
generation = (
    one_resolution(
        generation_daily.filter(F.col("market_area_code") == HOME),
        ["carrier_key", "local_date"],
        "resolution_seconds",
        largest=True,
    )
    .groupBy("local_date")
    .agg(
        F.sum("generation_mwh").alias("generation_mwh"),
        *[
            F.sum(
                F.when(F.col("carrier_key").isin(keys), F.col("generation_mwh"))
            ).alias(f"{name}_generation_mwh")
            for name, keys in carriers.items()
        ],
    )
)
daily_consumption = one_resolution(
    consumption.groupBy("local_date", "interval_seconds").agg(
        F.sum("energy_mwh").alias("consumption_mwh")
    ),
    ["local_date"],
    "interval_seconds",
    largest=True,
).select("local_date", "consumption_mwh")
national_weather = station_day.groupBy("local_date").agg(
    *[F.avg(name).alias(name) for name in STATION_MEASURES],
    F.countDistinct("location_key").alias("station_count"),
)
TABLES["weather_energy_daily"] = (
    add_provenance(
        national_weather.join(generation, "local_date", "full")
        .join(daily_consumption, "local_date", "left")
        .withColumn("market_area_code", F.lit(HOME)),
        WEATHER_SOURCE,
        RID,
    ),
    ["market_area_code", "local_date"],
)

# COMMAND ----------

# DBTITLE 1,Transform -- extreme_weather_stress_event (station days beyond the percentile)
# The limit of a year comes from the same station and month in the years before it.
station_month = station_day.withColumns(
    {"month": F.month("local_date"), "year": F.year("local_date")}
)
earlier_years = (
    Window.partitionBy("location_key", "month")
    .orderBy("year")
    .rangeBetween(Window.unboundedPreceding, -1)
)
intervention_day = (
    gold["grid_intervention_event"]
    .withColumn("local_date", F.to_date("event_start_project"))
    .groupBy("local_date")
    .agg(
        F.count(F.lit(1)).alias("grid_intervention_count"),
        F.sum("energy_mwh").alias("grid_intervention_energy_mwh"),
    )
)
stress = None
for kind, rule in RULES["stress_kinds"].items():
    value = F.col(rule["value"])
    complete = F.col(rule["complete"]) if "complete" in rule else value.isNotNull()
    beyond = value > F.col("threshold") if rule["above"] else value < F.col("threshold")
    part = (
        station_month.filter(complete & value.isNotNull())
        .withColumn(
            "threshold",
            F.percentile_approx(rule["value"], rule["percentile"]).over(earlier_years),
        )
        .withColumn(
            "threshold_year_count", F.size(F.collect_set("year").over(earlier_years))
        )
        .filter(
            beyond
            & (F.col("threshold_year_count") >= RULES["stress_minimum_earlier_years"])
        )
        .select(
            F.lit(kind).alias("stress_kind"),
            *STATION_DAY,
            value.alias("value"),
            "threshold",
            F.lit(rule["percentile"]).alias("percentile"),
            "threshold_year_count",
        )
    )
    stress = part if stress is None else stress.unionByName(part)
TABLES["extreme_weather_stress_event"] = (
    add_provenance(
        stress.join(dim_place, "location_key", "left").join(
            intervention_day, "local_date", "left"
        ),
        WEATHER_SOURCE,
        RID,
    ),
    ["stress_kind", *STATION_DAY],
)

# COMMAND ----------

# DBTITLE 1,Write -- every table
write_tables(TABLES, **COMMON)

# COMMAND ----------

# DBTITLE 1,Grain gate -- every written table
gate_tables(TABLES, **COMMON)

# COMMAND ----------

# DBTITLE 1,Inspect and export -- every table
inspect_tables(TABLES, findings="energy", **COMMON)

# COMMAND ----------

# DBTITLE 1,Validation -- every table exists and has rows
validate_tables(TABLES, **COMMON)

# COMMAND ----------

# DBTITLE 1,Validation -- the last month of the regional fleet equals the register
this_month = F.trunc(F.current_date(), "month")
register_units = units.filter(
    F.col("federal_state").isNotNull()
    & (F.trunc("commissioning_date", "month") <= this_month)
    & (
        F.col("final_decommissioning_date").isNull()
        | (F.trunc("final_decommissioning_date", "month") > this_month)
    )
).count()
fleet_units = (
    read_gold("regional_fleet_monthly", source=SOURCE, schema=SCHEMA)
    .filter(F.col("month") == this_month)
    .agg(F.sum("unit_count"))
    .first()[0]
)
check(
    COMPONENT,
    SOURCE,
    "last_fleet_month_equals_the_register",
    fleet_units == register_units,
    detail=f"fleet={fleet_units} register={register_units}",
    metric_value=float((fleet_units or 0) - register_units),
    rid=RID,
)
flush_logs()
