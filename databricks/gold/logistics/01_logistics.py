# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # GOLD LOGISTICS -- ORDERS, PLACES, MOVEMENTS, TRAINS AND FREIGHT
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** December 2026
# MAGIC
# MAGIC **Purpose:** the 9 `logistics_gold` tables from the 13 Silver tables. Four typed
# MAGIC tables hold two Silver tables each (`record_kind` names the Silver table of a
# MAGIC row): marketplace orders and details, places and roads, parcel tasks and tracked
# MAGIC positions, carriers and company relations. Orders, parcel tasks, stations and
# MAGIC train stops carry the key of the place whose weather they use. The last cells
# MAGIC check that no Silver row and no Silver table is left out.

# COMMAND ----------

# DBTITLE 1,Common library
# MAGIC %run ../../_common

# COMMAND ----------

# DBTITLE 1,Configuration
SOURCE = "deutsche_bahn"
COMPONENT = "gold/logistics/01_logistics"
RID = gold_run_id()
GATE = {"source": SOURCE, "component": COMPONENT, "rid": RID}
COMMON = {**GATE, "schema": gold_schema_for(SOURCE)}
RECORD = ["source_record_id"]
# typed table -> (its source, Silver table -> the columns that make a row unique)
TYPED = {
    "marketplace_record": (
        "olist",
        {"marketplace_order": ["order_id"], "marketplace_order_detail": ["detail_key"]},
    ),
    "logistics_location": (
        "db_stations",
        {"logistics_place": ["place_key"], "road_segment": ["road_segment_id"]},
    ),
    "movement_record": (
        "lade",
        {"parcel_task": ["task_key"], "tracked_position": ["position_key"]},
    ),
    "logistics_company_record": (
        "supply_chain",
        {"motor_carrier": ["carrier_number"], "company_relation": RECORD},
    ),
}
# Silver table -> its source and grain, copied as they are
COPIES = {
    "train_stop_message": ("deutsche_bahn", RECORD),
    "freight_statistic": ("freight_rail", RECORD),
    "rail_waybill_sample": ("freight_rail", RECORD),
    "rail_incident": (
        "freight_rail",
        ["incident_type", "incident_id", "incident_ordinal"],
    ),
}
# Gold table -> the Silver tables whose rows it holds
ROW_SOURCES = {
    **{table: tuple(members) for table, (_, members) in TYPED.items()},
    **{table: (table,) for table in COPIES},
    "train_stop": ("train_stop",),
}
# Gold table -> the Silver tables it is built from
GOLD_FEEDS = {**ROW_SOURCES, "train_stop": ("train_stop", "logistics_place")}
# station columns of a train stop; the other ones are in `logistics_location`
STATION_COLUMNS = (
    "name",
    "latitude",
    "longitude",
    "region_name",
    "city",
    "postal_code",
    "official_municipality_key",
    "station_category",
)
# Brazilian state -> its capital, the city of the weather series of the state
STATE_WEATHER_CITIES = {
    "AC": "Rio Branco",
    "AL": "Maceio",
    "AM": "Manaus",
    "AP": "Macapa",
    "BA": "Salvador",
    "CE": "Fortaleza",
    "DF": "Brasilia",
    "ES": "Vitoria",
    "GO": "Goiania",
    "MA": "Sao Luis",
    "MG": "Belo Horizonte",
    "MS": "Campo Grande",
    "MT": "Cuiaba",
    "PA": "Belem",
    "PB": "Joao Pessoa",
    "PE": "Recife",
    "PI": "Teresina",
    "PR": "Curitiba",
    "RJ": "Rio de Janeiro",
    "RN": "Natal",
    "RO": "Porto Velho",
    "RR": "Boa Vista",
    "RS": "Porto Alegre",
    "SC": "Florianopolis",
    "SE": "Aracaju",
    "SP": "Sao Paulo",
    "TO": "Palmas",
}
# The columns with a distinct count in the findings of the largest tables.
COUNTED = {
    "movement_record": ("record_kind", "task_type", "city", "track_type"),
    "train_stop": ("railway_station_number", "train_type", "local_date"),
    "train_stop_message": ("message_type", "train_type"),
}
TABLES = {}

# COMMAND ----------

# DBTITLE 1,Read Silver
silver = {
    name: from_silver(read_silver(name))
    for name in (
        "marketplace_order",
        "marketplace_order_detail",
        "logistics_place",
        "road_segment",
        "parcel_task",
        "tracked_position",
        "train_stop",
        "train_stop_message",
        "freight_statistic",
        "rail_waybill_sample",
        "rail_incident",
        "motor_carrier",
        "company_relation",
    )
}
weather_places = read_silver("weather_location").select(
    F.col("location_key").alias("weather_location_key"),
    "source_system",
    "location_role",
    "name",
    F.col("latitude").alias("_weather_latitude"),
    F.col("longitude").alias("_weather_longitude"),
)

# COMMAND ----------

# DBTITLE 1,Transform -- the weather place of an order, a parcel task and a place
# Orders and postal code areas take the capital of the state, parcel tasks their city,
# railway stations the nearest station of the German weather service.


def weather_city_key(city):
    """The key of the weather series of a city name; NULL without a city."""
    return F.when(city.isNotNull(), location_key("era5", city))


state_city = lit_map(STATE_WEATHER_CITIES)
place = silver["logistics_place"]
distance = great_circle_km(
    F.col("latitude"),
    F.col("longitude"),
    F.col("_weather_latitude"),
    F.col("_weather_longitude"),
)
nearest = (
    place.filter(F.col("place_type") == "railway_station")
    .filter(F.col("latitude").isNotNull() & F.col("longitude").isNotNull())
    .select("place_key", "latitude", "longitude")
    .crossJoin(
        F.broadcast(
            weather_places.filter(
                (F.col("source_system") == "dwd")
                & (F.col("location_role") == "station")
            ).select("weather_location_key", "_weather_latitude", "_weather_longitude")
        )
    )
    .withColumn("weather_station_distance_km", distance)
    .groupBy("place_key")
    .agg(
        F.min_by("weather_location_key", "weather_station_distance_km").alias(
            "_station_key"
        ),
        F.min("weather_station_distance_km").alias("weather_station_distance_km"),
    )
)
area_state = F.when(
    F.col("place_type") == "postal_code_area",
    F.regexp_replace("region_code", "^BR-", ""),
)
silver["logistics_place"] = (
    place.join(nearest, "place_key", "left")
    .withColumn(
        "weather_location_key",
        F.coalesce("_station_key", weather_city_key(state_city[area_state])),
    )
    .drop("_station_key")
)
silver["marketplace_order"] = silver["marketplace_order"].withColumn(
    "weather_location_key", weather_city_key(state_city[F.col("customer_state_code")])
)
silver["parcel_task"] = silver["parcel_task"].withColumn(
    "weather_location_key", weather_city_key(F.col("city"))
)

# COMMAND ----------

# DBTITLE 1,Transform -- the typed tables (two Silver tables each)
for table, (system, members) in TYPED.items():
    frame, grain = typed_table(
        {name: (silver[name], members[name]) for name in members}
    )
    TABLES[table] = (add_provenance(frame, system, RID), grain)

# COMMAND ----------

# DBTITLE 1,Transform -- train_stop (with the main columns and weather of its station)
stations = silver["logistics_place"].select(
    "place_key",
    *STATION_COLUMNS,
    "weather_location_key",
    "weather_station_distance_km",
)
stops = with_parent(
    silver["train_stop"], stations, on="place_key", prefix="place_"
).withColumnsRenamed(
    {
        f"place_{name}": name
        for name in ("weather_location_key", "weather_station_distance_km")
    }
)
TABLES["train_stop"] = (add_provenance(stops, SOURCE, RID), ["train_stop_id"])

# COMMAND ----------

# DBTITLE 1,Transform -- the tables copied from Silver
for table, (system, grain) in COPIES.items():
    TABLES[table] = (add_provenance(silver[table], system, RID), grain)

# COMMAND ----------

# DBTITLE 1,Write -- every table
write_tables(TABLES, **COMMON)

# COMMAND ----------

# DBTITLE 1,Grain gate -- every written table
gate_tables(TABLES, **COMMON)

# COMMAND ----------

# DBTITLE 1,Inspect and export -- every table
inspect_tables(TABLES, findings="logistics", counted=COUNTED, **COMMON)

# COMMAND ----------

# DBTITLE 1,Validation -- tables have rows, every Silver row and table is used
validate_tables(TABLES, **COMMON)
check_row_counts(
    {
        table: [read_silver(name) for name in names]
        for table, names in ROW_SOURCES.items()
    },
    **COMMON,
)
check_every_table_feeds(GOLD_FEEDS, LOGISTICS_SILVER_SCHEMAS, **GATE)

# COMMAND ----------

# DBTITLE 1,Validation -- every weather key names a place of the weather tables
keyed = None
for table in ("marketplace_record", "movement_record", "logistics_location"):
    part = (
        read_gold(table, source=SOURCE)
        .select("weather_location_key")
        .filter(F.col("weather_location_key").isNotNull())
        .distinct()
    )
    keyed = part if keyed is None else keyed.unionByName(part)
unknown = (
    keyed.distinct().join(weather_places, "weather_location_key", "left_anti").count()
)
check(
    COMPONENT,
    SOURCE,
    "every_weather_key_names_a_weather_place",
    unknown == 0,
    detail=f"unknown_weather_keys={unknown}",
    metric_value=float(unknown),
    rid=RID,
)
flush_logs()
