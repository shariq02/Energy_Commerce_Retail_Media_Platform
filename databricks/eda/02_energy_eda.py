# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # EDA -- ENERGY (GOLD)
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** September 2026
# MAGIC
# MAGIC **Purpose:** explore the energy Gold tables before ML and write the findings to
# MAGIC `src/schemas/profiling/<source>.md`.

# COMMAND ----------

# MAGIC %run ../_common

# COMMAND ----------

# MAGIC %md
# MAGIC ## EDA -- ENERGY TABLE GROUPS
# MAGIC
# MAGIC **Purpose:** Profile the energy Gold tables: nulls, constants, keys and coverage.

# COMMAND ----------

# DBTITLE 1,Standard EDA of the table groups
run_groups(
    CATALOG,
    "energy",
    [
        {
            "schema": "energy_gold",
            "nb_key": "01_series",
            "title": "Energy series tables",
            "tables": [
                "channel_reading",
                "energy_component",
                "market_price",
                "market_zone_price_daily",
                "forecast_actual",
            ],
        },
        {
            "schema": "energy_gold",
            "nb_key": "02_devices_and_grid_events",
            "title": "Device, plant sensor and grid intervention tables",
            "tables": [
                "iot_device",
                "plant_sensor_observation",
                "grid_intervention_event",
            ],
        },
        {
            "schema": "shared_conformed",
            "nb_key": "03_shared_series_coverage",
            "title": "Series coverage and reference tables",
            "tables": [
                "series_coverage",
                "ref_measure",
                "ref_energy_carrier",
                "ref_energy_carrier_map",
                "dim_place",
                "metric_definition",
            ],
        },
    ],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## EDA -- SERIES CONTINUITY AND COMMON PERIOD
# MAGIC
# MAGIC **Purpose:** Measure each series against its time grid, and the shared period.

# COMMAND ----------

# DBTITLE 1,Continuity, common period and export
SCHEMA = "energy_gold"
SERIES = ["channel_reading", "energy_component", "market_price", "forecast_actual"]
TS_COL = "observation_timestamp_utc"
CONTINUITY = {}
for table in SERIES:
    frame = spark.table(f"{CATALOG}.{SCHEMA}.{table}")
    CONTINUITY.update(series_continuity(frame, table, TS_COL))
# the zone prices are daily rows of a market area, with no timestamp column
CONTINUITY["market_zone_price_daily / 86400 s"] = continuity_grid(
    spark.table(f"{CATALOG}.{SCHEMA}.market_zone_price_daily"),
    "local_date",
    86400,
    entity_col="market_area_code",
)
print(continuity_block(CONTINUITY))
SPANS = {}
for table in [*SERIES, "weather_observation"]:
    row = (
        spark.table(f"{CATALOG}.{SCHEMA}.{table}")
        .agg(F.min(TS_COL), F.max(TS_COL))
        .first()
    )
    SPANS[table] = (str(row[0]), str(row[1]))
OVERLAP = {"series and weather": cross_source_overlap(SPANS)}
print(overlap_block(OVERLAP))
write_profiling(
    "energy",
    "04_series_continuity",
    "Series continuity and common period",
    [
        ("Continuity against the expected grid", continuity_block(CONTINUITY)),
        ("Common period of the series tables and weather", overlap_block(OVERLAP)),
    ],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## EDA -- SERIES LINKS AND COVERAGE BIAS
# MAGIC
# MAGIC **Purpose:** Check the location keys and the spread of the rows over the locations.

# COMMAND ----------

# DBTITLE 1,Link checks, rows per location and export
LINKS = [("energy_gold", table, "location_key", *PLACE) for table in SERIES]
BLOCKS = link_bias_blocks(
    CATALOG,
    LINKS,
    [(f"{t} per location", "energy_gold", t, "location_key") for t in SERIES],
    "Links to the place table",
    "Rows per location",
)
write_profiling("energy", "05_links_and_bias", "Series links and coverage bias", BLOCKS)
