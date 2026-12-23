# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # EDA -- LOGISTICS (GOLD)
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** December 2026
# MAGIC
# MAGIC **Purpose:** exploratory analysis of the logistics data on the Gold tables, run
# MAGIC after Gold and before ML. Each section profiles one group of tables and writes
# MAGIC its findings to `src/schemas/profiling/logistics.md` (one section key per group).
# MAGIC The movement and train tables hold 144, 225 and 635 million rows: their sections
# MAGIC read the table several times, so they take the longest.

# COMMAND ----------

# MAGIC %run ../_common

# COMMAND ----------

# MAGIC %md
# MAGIC ## EDA -- LOGISTICS TABLE GROUPS
# MAGIC
# MAGIC **Purpose:** Profile the logistics Gold tables in five groups: deliveries and
# MAGIC movements, train stops, train stop messages, rail safety and freight, and places
# MAGIC and companies: nulls, constant columns, key, rates per column kind, coverage by
# MAGIC source, the fill of the link columns and the date-like columns -- as evidence.
# MAGIC The key of `movement_record`, `train_stop` and `train_stop_message` is not tested
# MAGIC again here: the grain gate of the Gold run proved it, and an exact distinct count
# MAGIC would read the table again.

# COMMAND ----------

# DBTITLE 1,Standard EDA of the table groups
run_groups(
    "energy_commerce_retail_media",
    "logistics",
    [
        {
            "schema": "logistics_gold",
            "nb_key": "01_deliveries_and_movements",
            "title": "Marketplace order and movement tables",
            "tables": ["marketplace_record", "movement_record"],
            "skip_keys": ("movement_record",),
        },
        {
            "schema": "logistics_gold",
            "nb_key": "02_train_stops",
            "title": "Train stop table",
            "tables": ["train_stop"],
            "skip_keys": ("train_stop",),
            "coverage": False,
        },
        {
            "schema": "logistics_gold",
            "nb_key": "03_train_stop_messages",
            "title": "Train stop message table",
            "tables": ["train_stop_message"],
            "skip_keys": ("train_stop_message",),
            "coverage": False,
        },
        {
            "schema": "logistics_gold",
            "nb_key": "04_rail_safety_and_freight",
            "title": "Rail incident, waybill and freight statistic tables",
            "tables": ["rail_incident", "rail_waybill_sample", "freight_statistic"],
        },
        {
            "schema": "logistics_gold",
            "nb_key": "05_places_and_companies",
            "title": "Place and company tables",
            "tables": ["logistics_location", "logistics_company_record"],
        },
    ],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## EDA -- DELAYS, CANCELLATIONS AND REPEATED REPORTS
# MAGIC
# MAGIC **Purpose:** The delay columns carry the signal of every transport study, so
# MAGIC measure them before ML: how many movements have a promised time at all, how
# MAGIC often a value is negative (early) or outside the plausible range, and how many
# MAGIC rows one rail incident identifier has.

# COMMAND ----------

# DBTITLE 1,Configuration and the delay columns of the three transport types
CATALOG = "energy_commerce_retail_media"
GOLD = "logistics_gold"
RULES = load_yaml("src/schemas/mappings/analytics_rules.yml")
LOW, HIGH = RULES["train_plausible_delay_minutes"]
TRAIN = spark.table(f"{CATALOG}.{GOLD}.train_stop")
MOVEMENT = spark.table(f"{CATALOG}.{GOLD}.movement_record")
MARKETPLACE = spark.table(f"{CATALOG}.{GOLD}.marketplace_record")
INCIDENT = spark.table(f"{CATALOG}.{GOLD}.rail_incident")


def delay_exprs(column, low=None, high=None):
    """The aggregates of one delay column: rows with a value, and the share of values
    that are zero, negative or outside the plausible range."""
    value = qcol(column).cast("double")
    outside = F.lit(None).cast("double")
    if low is not None:
        outside = ((value < low) | (value > high)).cast("double")
    return [
        F.count(value).alias(f"{column}__measured"),
        F.avg((value == 0).cast("double")).alias(f"{column}__zero"),
        F.avg((value < 0).cast("double")).alias(f"{column}__negative"),
        F.avg(outside).alias(f"{column}__outside"),
    ]


def delay_result(row, column):
    """The aggregates of `delay_exprs` of one column as a dict."""
    names = ("measured", "zero", "negative", "outside")
    return {
        "column": column,
        "rows": row["rows"],
        **{name: row[f"{column}__{name}"] for name in names},
    }


ALL_ROWS = F.count(F.lit(1)).alias("rows")
TRAIN_FLAGS = (
    "arrival_is_canceled",
    "departure_is_canceled",
    "has_plan_record",
    "is_additional_stop",
    "is_replacement_train",
)
# one query for both delay columns and the flags of the train stops
TRAIN_STOPS = TRAIN.agg(
    ALL_ROWS,
    *delay_exprs("arrival_delay_minutes", LOW, HIGH),
    *delay_exprs("departure_delay_minutes", LOW, HIGH),
    *[F.avg(qcol(c).cast("double")).alias(c) for c in TRAIN_FLAGS],
).first()
DELAYS = [
    delay_result(TRAIN_STOPS, "arrival_delay_minutes"),
    delay_result(TRAIN_STOPS, "departure_delay_minutes"),
]
for frame, column in (
    (MOVEMENT, "minutes_after_window_end"),
    (MARKETPLACE, "days_after_estimated_delivery"),
):
    DELAYS.append(
        delay_result(frame.agg(ALL_ROWS, *delay_exprs(column)).first(), column)
    )
for row in DELAYS:
    print(row)

# COMMAND ----------

# DBTITLE 1,Cancellations, stops without a plan row and rows per incident
TRAIN_SHARES = {name: TRAIN_STOPS[name] for name in TRAIN_FLAGS}
PER_INCIDENT = group_size_shares(INCIDENT, ["incident_type", "incident_id"])
INCIDENT_TYPES = value_counts(INCIDENT, "incident_type")
print(TRAIN_SHARES)
print("rows per incident:", PER_INCIDENT)
print("incident types:", INCIDENT_TYPES)

# COMMAND ----------

# DBTITLE 1,Export profiling findings
delay_rows = [
    (
        f"`{r['column']}`",
        f"{r['rows']:,}",
        f"{r['measured']:,}",
        pct(r["zero"]),
        pct(r["negative"]),
        pct(r["outside"]),
    )
    for r in DELAYS
]
delay_table = md_table(
    ("column", "rows", "rows with a value", "zero", "negative", "outside the range"),
    delay_rows,
)
train_lines = [
    f"- train stops: {TRAIN_STOPS['rows']:,}",
    f"- canceled arrivals: {pct(TRAIN_SHARES['arrival_is_canceled'])};"
    + f" canceled departures: {pct(TRAIN_SHARES['departure_is_canceled'])}",
    f"- stops with a plan row: {pct(TRAIN_SHARES['has_plan_record'])};"
    + f" additional stops: {pct(TRAIN_SHARES['is_additional_stop'])};"
    + f" replacement trains: {pct(TRAIN_SHARES['is_replacement_train'])}",
]
incident_lines = [
    "- rows per incident identifier, share of identifiers: "
    + ", ".join(f"{k} {v}" for k, v in PER_INCIDENT.items() if k != "groups"),
    f"- incident identifiers: {PER_INCIDENT['groups']:,}; rows per type: "
    + ", ".join(f"{v} {n:,}" for v, n, _s in INCIDENT_TYPES),
]
write_profiling(
    "logistics",
    "06_delays_and_reports",
    "Delays, cancellations and repeated reports",
    [
        ("Delay Columns", delay_table),
        ("Train Stops", "\n".join(train_lines)),
        ("Rows per Incident", "\n".join(incident_lines)),
        (
            "ML-Readiness Evidence",
            ml_readiness_block(
                [
                    (
                        "Target contamination",
                        para(
                            "a delay column and its flags (`arrival_is_canceled`,",
                            "`is_completed_after_window`) come from the same source",
                            "times; a model of the delay may use only one of them.",
                        ),
                    ),
                    (
                        "Label availability lag",
                        para(
                            "the changed time of a stop and the delivery date of an",
                            "order are known after the event; a forecast may use only",
                            "the planned values of its own moment.",
                        ),
                    ),
                    (
                        "Duplicate-event leakage",
                        para(
                            f"the {sum(n for _v, n, _s in INCIDENT_TYPES):,} incident",
                            f"rows hold {PER_INCIDENT['groups']:,} identifiers; where an",
                            "identifier repeats, a split by row divides one incident.",
                        ),
                    ),
                    (
                        "Class / label instability",
                        para(
                            "a delay outside",
                            f"{LOW} to {HIGH} minutes marks a wrong day in the source;",
                            "the analytics counts those rows and does not measure them.",
                        ),
                    ),
                    (
                        "Sample-vs-full divergence",
                        "every count and rate is read from the whole table.",
                    ),
                ]
            ),
        ),
    ],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## EDA -- CONTINUITY, LINKS AND COVERAGE BIAS
# MAGIC
# MAGIC **Purpose:** Measure the train stops against a daily grid per station, check
# MAGIC that the place and weather keys resolve to a place row, and measure how the rows
# MAGIC spread over the stations and the cities.

# COMMAND ----------

# DBTITLE 1,Continuity, link checks, rows per place and export
PLACE = ("shared_conformed", "dim_place", "location_key")
CONTINUITY = {
    "train_stop / station / 86400 s": continuity_grid(
        TRAIN, "local_date", 86400, entity_col="railway_station_number"
    )
}
print(continuity_block(CONTINUITY))
LINKS = [
    (GOLD, "train_stop", "place_key", GOLD, "logistics_location", "place_key"),
    (GOLD, "train_stop", "weather_location_key", *PLACE),
    (GOLD, "marketplace_record", "weather_location_key", *PLACE),
    (GOLD, "movement_record", "weather_location_key", *PLACE),
]
BLOCKS = link_bias_blocks(
    CATALOG,
    LINKS,
    [
        ("train_stop per station", GOLD, "train_stop", "railway_station_number"),
        ("movement_record per city", GOLD, "movement_record", "city"),
        (
            "marketplace_record per customer state",
            GOLD,
            "marketplace_record",
            "customer_state_code",
        ),
    ],
    "Links to the place tables",
    "Rows per place",
)
write_profiling(
    "logistics",
    "07_continuity_links_and_bias",
    "Continuity, links and coverage bias",
    [("Continuity against the expected grid", continuity_block(CONTINUITY)), *BLOCKS],
)
