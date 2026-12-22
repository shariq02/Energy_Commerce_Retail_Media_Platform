# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # SILVER -- ENERGY OBSERVATION AND COMPONENTS (ENERGY)
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** November 2026
# MAGIC
# MAGIC **Purpose:** the Honda site meters, the SMARD market series and the Energy-Charts
# MAGIC cross-border flows. `energy_observation` is wide: one row per place and window
# MAGIC with the thermal power, the meter registers (with their forward increment), the
# MAGIC day-ahead price (Germany and the neighbour zones) and the balancing energy price.
# MAGIC `energy_component` has one row per component of an energy balance, forecast or
# MAGIC exchange (generation by carrier, consumption, residual load, forecast scope,
# MAGIC commercial exchange and physical flow per neighbour). Sign is always native.
# MAGIC `market_zone_price_daily` holds the ENTSO-E day-ahead price of Germany and each
# MAGIC neighbour zone per local day, from one source, for the price spread.

# COMMAND ----------

# DBTITLE 1,Common library
# MAGIC %run ../../_common

# COMMAND ----------

# DBTITLE 1,Imports
import re

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# DBTITLE 1,Configuration
SOURCE = "energy"
COMPONENT = "silver/energy/03_energy_observation"
FINDINGS = "energy"
RID = run_id()
start_log_batch()  # the log rows are appended once, in the last cell or on a failure

HONDA = "honda_iot"
SITE_ID = "honda_site"
KEY = ["frequency", "datetime_utc"]
CHANNELS = {
    "electricity": ["total", "PV", "CHP"],
    "heating": ["total", "CHP_heat", "CHP_elec"],
    "cooling": ["total", "cool_elec"],
}
STUCK_LOOKBACK_STEPS_BY_FREQ = {"1h": 9, "15min": 39, "1min": 599}
DUPLICATE_AGREEMENT_THRESHOLD = 0.99
_W = Window.partitionBy("frequency").orderBy(F.col("datetime_utc").cast("timestamp"))

# P channel -> (component_kind, carrier_code) of the electricity balance.
HONDA_BALANCE = {
    "electricity__total": ("net_total", None),
    "electricity__PV": ("generation", "photovoltaic"),
    "electricity__CHP": ("generation", "combined_heat_and_power"),
    "cooling__cool_elec": ("subsystem_consumption", None),
}
THERMAL = {
    "heating_total_w": "heating__total",
    "heating_combined_heat_and_power_heat_w": "heating__CHP_heat",
    "cooling_total_w": "cooling__total",
}

SMARD = "smard"
SMARD_TABLE = "smard_energy_timeseries"
SMARD_KEY = ["metric", "filter_id", "region", "resolution", "timestamp_utc"]
PRICE_METRIC = "day_ahead_prices"
FORECAST_PREFIX = "forecast_generation_"
DISPUTED_METRIC = "forecast_generation_photovoltaic"
SEMANTIC_ISSUE_REF = "smard.quality_rules.forecast_pv_sign_mirror"
# metric -> (component_kind, carrier_code); values are MWh per window.
SMARD_BALANCE = {
    **{
        f"generation_{c}": ("generation", c)
        for c in (
            "biomass",
            "hard_coal",
            "hydro",
            "lignite",
            "natural_gas",
            "nuclear",
            "offshore_wind",
            "onshore_wind",
            "other_conventional",
            "other_renewable",
            "photovoltaic",
            "pumped_storage",
        )
    },
    "total_power_consumption": ("consumption", None),
    "pumped_storage_consumption": ("pumped_storage_consumption", "pumped_storage"),
    "residual_load": ("residual_load", None),
}
# Forecasts other than generation: metric -> forecast scope.
FORECAST_OTHER = {
    "forecast_consumption_total": "consumption_total",
    "forecast_residual_load": "residual_load",
}
# SMARD CSV exports (manual download): local Europe/Berlin start time in English.
SMARD_EXPORT_TIME = "MMM d, yyyy h:mm a"
BALANCING_TABLE = "smard_balancing_energy"
EXCHANGES_TABLE = "smard_commercial_exchanges"
EXCHANGE_COLUMN = r"^(.+)_(export|import)_MWh_Original_resolutions$"
FLOWS = "energy_charts"
FLOWS_TABLE = "energy_charts_physical_flows"
ENTSOE = "entsoe_observatory"
ENTSOE_TABLE = "entsoe_observatory_zone_daily"
# ENTSO-E bidding zone -> market area of this project (Germany and its neighbours)
ENTSOE_AREAS = {
    "DE_LU": "de_lu",
    "AT": "at",
    "BE": "be",
    "CH": "ch",
    "CZ": "cz",
    "DK_1": "dk1",
    "DK_2": "dk2",
    "FR": "fr",
    "HU": "hu",
    "IT_NORD": "it_north",
    "NL": "nl",
    "NO_2": "no2",
    "PL": "pl",
    "SI": "si",
}
QUARTER_HOUR_SECONDS = 900
GW_QUARTER_HOUR_TO_MWH = 250.0  # 1 GW for 15 minutes = 250 MWh
NO_TEXT = F.lit(None).cast("string")
NO_FLAG = F.lit(None).cast("boolean")
NO_NUMBER = F.lit(None).cast("double")
RECONCILIATION = {}

# COMMAND ----------

# DBTITLE 1,Session time zone
ensure_utc_session()

# COMMAND ----------

# DBTITLE 1,Read Bronze -- Honda electricity, heating and cooling, deduplicated
kept = {}
for t, cols in CHANNELS.items():
    bt = f"honda_iot_{t}"
    bronze = read_bronze(bt)
    kept[t], _q = resolve_conflicts(
        bronze, ["measurement_type", *KEY], cols, bronze_table=bt
    )
    write_quarantine(_q.withColumn("source_system", F.lit(HONDA)), RID, bt)
    RECONCILIATION[bt] = reconciliation_stats(bronze, kept[t], _q)


def _wide(measurement_type):
    """(frequency, datetime_utc) rows with `<table>__<channel>` doubles."""
    joined = None
    for t, cols in CHANNELS.items():
        part = (
            kept[t]
            .filter(F.col("measurement_type") == measurement_type)
            .select(*KEY, *[F.col(c).cast("double").alias(f"{t}__{c}") for c in cols])
        )
        joined = part if joined is None else joined.join(part, KEY, "full_outer")
    return joined


p_wide = _wide("p")
w_wide = _wide("w")
W_COLS = [c for c in w_wide.columns if c not in KEY]

# COMMAND ----------

# DBTITLE 1,Check -- heating P CHP_elec still mirrors electricity P CHP (else halt)
_pair = p_wide.filter(
    F.col("electricity__CHP").isNotNull() & F.col("heating__CHP_elec").isNotNull()
)
_agreement = _pair.filter(
    F.col("electricity__CHP") == F.col("heating__CHP_elec")
).count() / max(_pair.count(), 1)
print(f"CHP_elec mirror agreement: {_agreement:.6f}")
if _agreement < DUPLICATE_AGREEMENT_THRESHOLD:
    raise ValueError("heating P CHP_elec no longer mirrors electricity P CHP")

# COMMAND ----------

# DBTITLE 1,Helper -- place and window columns of a Honda row


def utc_offset_hours(local, utc):
    """Hours that the local wall clock is ahead of UTC."""
    return (F.unix_timestamp(local) - F.unix_timestamp(utc)) / 3600


def honda_window(df):
    """The site place and the window columns of a Honda row."""
    df = (
        df.withColumn("source_location_id", F.lit(SITE_ID))
        .withColumn("location_key", location_key(HONDA, "source_location_id"))
        .withColumn("market_area_code", NO_TEXT)
        .withColumn("observation_timestamp_native", F.col("datetime_utc"))
        .withColumn("time_basis", F.lit("utc"))
        .withColumn(
            "observation_timestamp_utc", F.col("datetime_utc").cast("timestamp")
        )
        .withColumn(
            "interval_seconds",
            lit_map(HONDA_INTERVAL_SECONDS)[F.col("frequency")].cast("int"),
        )
        .withColumn("interval_reference", F.lit("clock"))
        .withColumn("measurement_basis", F.lit("site_meter"))
        .withColumn("sign_convention", F.lit("native_generation_negative"))
        .withColumn("source_system", F.lit(HONDA))
        .withColumn("source_dataset", F.lit(HONDA))
    )
    return add_project_time(df).withColumn(
        "utc_offset_hours",
        utc_offset_hours("observation_timestamp_project", "observation_timestamp_utc"),
    )


# COMMAND ----------

# DBTITLE 1,Transform -- Honda thermal power and meter registers (wide, with flags)
# Thermal power (P): five-sigma and stuck-reading flags per column.
thermal = any_present(
    p_wide.select(*KEY, *[F.col(src).alias(dst) for dst, src in THERMAL.items()]),
    list(THERMAL),
)
thermal = five_sigma_flags(thermal, {c: f"{c}_outlier_five_sigma" for c in THERMAL})
thermal = add_stuck_reading_flags(
    thermal, list(THERMAL), STUCK_LOOKBACK_STEPS_BY_FREQ, _W
)
for c in THERMAL:
    thermal = thermal.withColumnRenamed(
        f"_{c}_stuck_reading_flag", f"{c}_stuck_reading"
    )

# Meter registers (W) are monotone in magnitude (generation counts down); a
# violation is a drop in |reading|. Increment = next reading minus this one. A
# register has no five-sigma flag: its mean says nothing about one reading.
meter = w_wide
_ts = F.col("datetime_utc").cast("timestamp")
_next_gap_s = F.unix_timestamp(F.lead(_ts).over(_W)) - F.unix_timestamp(_ts)
_interval_s = lit_map(HONDA_INTERVAL_SECONDS)[F.col("frequency")]
for ch, (t, native) in HONDA_METER_CHANNELS.items():
    reading = F.col(f"{t}__{native}")
    meter = (
        meter.withColumn(f"{ch}_kwh", reading)
        .withColumn(f"{ch}_increment_kwh", F.lead(reading).over(_W) - reading)
        .withColumn(
            f"{ch}_increment_kwh_spans_gap",
            F.coalesce(
                F.col(f"{ch}_increment_kwh").isNotNull() & (_next_gap_s > _interval_s),
                F.lit(False),
            ),
        )
    )
meter_cols = [f"{ch}_kwh" for ch in HONDA_METER_CHANNELS]
for c in meter_cols:
    meter = meter.withColumn(
        f"{c}_magnitude_decrease",
        F.coalesce(F.abs(F.col(c)) < F.abs(F.lag(F.col(c)).over(_W)), F.lit(False)),
    )
meter = any_present(meter.drop(*W_COLS), meter_cols)
meter = add_stuck_reading_flags(meter, meter_cols, STUCK_LOOKBACK_STEPS_BY_FREQ, _W)
for c in meter_cols:
    meter = meter.withColumnRenamed(f"_{c}_stuck_reading_flag", f"{c}_stuck_reading")

# One row per (frequency, instant): thermal power and meters side by side.
honda_observation = thermal.join(meter, KEY, "full_outer").withColumn(
    "increment_derivation_rule",
    F.lit("next reading minus this reading, same frequency"),
)
honda_observation = honda_window(honda_observation)

# COMMAND ----------

# DBTITLE 1,Transform -- Honda electricity balance components (one row per channel)
p_flagged = five_sigma_flags(p_wide, {c: f"_{c}_outlier" for c in HONDA_BALANCE})
p_flagged = add_stuck_reading_flags(
    p_flagged, list(HONDA_BALANCE), STUCK_LOOKBACK_STEPS_BY_FREQ, _W
)
honda_components = None
for c, (kind, carrier) in HONDA_BALANCE.items():
    part = p_flagged.filter(F.col(c).isNotNull()).select(
        *KEY,
        F.lit("balance").alias("component_group"),
        F.lit(kind).alias("component_kind"),
        F.lit(None).cast("string").alias("forecast_scope"),
        F.lit(carrier).cast("string").alias("carrier_code"),
        F.lit(c.replace("__", ".")).alias("native_label"),
        NO_NUMBER.alias("energy_mwh"),
        F.col(c).alias("power_w"),
        F.lit("honda_iot_" + c.split("__")[0] + ".p").alias("source_series"),
        NO_TEXT.alias("source_filter_id"),
        NO_TEXT.alias("semantic_status"),
        NO_TEXT.alias("semantic_issue_ref"),
        F.col(f"_{c}_outlier").alias("is_outlier_five_sigma"),
        F.col(f"_{c}_stuck_reading_flag").alias("is_stuck_reading"),
    )
    honda_components = (
        part if honda_components is None else honda_components.unionByName(part)
    )
honda_components = honda_window(honda_components)

# COMMAND ----------

# DBTITLE 1,Read Bronze -- SMARD time series, deduplicated, with the five-sigma flag
# A later staging repeats weeks, with changed values: per key the newest staging wins
# (the time in the folder name of a row; rows without one are the oldest).
_staged_at = F.regexp_extract("_metadata.file_path", r"_chunk_\d{5}_(\d{12})\.", 1)
bronze_smard = (
    read_bronze(SMARD_TABLE)
    .withColumn("_staged_at", _staged_at)
    .withColumn("_newest", F.max("_staged_at").over(Window.partitionBy(*SMARD_KEY)))
    .filter(F.col("_staged_at") == F.col("_newest"))
    .drop("_staged_at", "_newest")
)
_kept, _q = resolve_conflicts(
    bronze_smard, SMARD_KEY, ["value"], bronze_table=SMARD_TABLE
)
write_quarantine(_q.withColumn("source_system", F.lit(SMARD)), RID, SMARD_TABLE)
RECONCILIATION[SMARD_TABLE] = reconciliation_stats(bronze_smard, _kept, _q)

# Five-sigma per series: day and quarter-hour differ ~96x in scale.
_series = F.concat_ws("|", "metric", "filter_id", "region", "resolution")
long_df = (
    _kept.withColumn("value", F.col("value").cast("double"))
    .filter(F.col("value").isNotNull())
    .withColumn("source_series", _series)
)
long_df = five_sigma_flags(long_df, {"value": "_outlier"}, by="source_series")


def smard_window(df, system=SMARD, dataset=SMARD_TABLE):
    """The market-area place and the window columns of a SMARD (or Energy-Charts)
    row. A day window is the Europe/Berlin local day (23, 24 or 25 hours); an hour
    window is 3600 s, any other 900 s. A frame with `market_area_code` keeps it."""
    utc = F.col("timestamp_utc").cast("timestamp")
    is_day = F.col("resolution") == "day"
    project = F.from_utc_timestamp(utc, PROJECT_TZ)
    next_day_utc = F.to_utc_timestamp(
        F.date_add(F.to_date(project), 1).cast("timestamp"), PROJECT_TZ
    )
    area = lit_map(MARKET_AREA_CODES)[F.col("region")]
    # a SMARD export row gives its own window (End_date - Start_date)
    export_interval = (
        F.col("export_interval_seconds")
        if "export_interval_seconds" in df.columns
        else F.lit(None).cast("long")
    )
    if "market_area_code" in df.columns:
        area = F.coalesce(F.col("market_area_code"), area)
    return (
        df.withColumn("source_system", F.lit(system))
        .withColumn("source_dataset", F.lit(dataset))
        .withColumn("source_location_id", F.col("region"))
        .withColumn("location_key", NO_TEXT)
        .withColumn("market_area_code", area)
        .withColumn("observation_timestamp_native", F.col("timestamp_utc"))
        .withColumn("time_basis", F.lit("utc"))
        .withColumn("utc_offset_hours", utc_offset_hours(project, utc))
        .withColumn("observation_timestamp_utc", utc)
        .withColumn("observation_timestamp_project", project)
        .withColumn("local_date", F.to_date(project))
        .withColumn(
            "interval_seconds",
            F.coalesce(
                export_interval,
                F.when(is_day, next_day_utc.cast("long") - utc.cast("long"))
                .when(F.col("resolution") == "hour", 3600)
                .otherwise(QUARTER_HOUR_SECONDS),
            ).cast("int"),
        )
        .withColumn(
            "interval_reference",
            F.when(is_day, F.lit("local_day_europe_berlin")).otherwise(F.lit("clock")),
        )
        .withColumn("measurement_basis", F.lit("market_statistic"))
        .withColumn("sign_convention", F.lit("native_as_published"))
    )


# COMMAND ----------

# DBTITLE 1,Transform -- SMARD price rows and balance and forecast component rows
# Day-ahead prices of Germany (region area) and of the neighbour zones (metric area).
price = long_df.filter(F.col("metric").isin(PRICE_METRIC, *NEIGHBOUR_PRICES)).select(
    "region",
    "resolution",
    "timestamp_utc",
    lit_map(NEIGHBOUR_PRICES)[F.col("metric")].alias("market_area_code"),
    F.col("value").alias("price_eur_per_mwh"),
    F.col("_outlier").alias("price_eur_per_mwh_outlier_five_sigma"),
)

# Balancing energy price (SMARD export; local start time, `-` = no value), joined
# onto the German quarter-hour of the day-ahead price.


def export_rows(table):
    """The rows of a SMARD export with `timestamp_utc` (text) and
    `export_interval_seconds`. The export writes the repeated autumn hour twice with
    the same local time, one hour (four rows) after the other: the second row in file
    order is the later instant. Any other pattern stops the run."""
    start = F.to_timestamp(F.trim("Start_date"), SMARD_EXPORT_TIME)
    end = F.to_timestamp(F.trim("End_date"), SMARD_EXPORT_TIME)
    first, repeated = local_to_utc(F.col("_start"))
    same_time = Window.partitionBy("_file", "_start").orderBy("_row")
    rows = (
        read_bronze(table)
        .select(
            "*",
            F.col("_metadata.file_path").alias("_file"),
            F.col("_metadata.row_index").alias("_row"),
        )
        .withColumn("_start", start)
        .withColumn("_end", end)
        .withColumn("_first", first)
        .withColumn("_repeated", repeated)
        .withColumn("_occurrence", F.row_number().over(same_time))
        .withColumn("_distance", F.col("_row") - F.lag("_row").over(same_time))
    )
    unexpected = rows.filter(
        F.col("_repeated") & ((F.col("_occurrence") > 2) | (F.col("_distance") != 4))
    ).count()
    if unexpected:
        message = f"{table}: {unexpected} rows of the repeated hour in no known order"
        raise ValueError(message)
    is_second = F.col("_repeated") & (F.col("_occurrence") == 2)
    instant = F.when(is_second, F.col("_first") + F.expr("INTERVAL 1 HOUR")).otherwise(
        F.col("_first")
    )
    # the end of a repeated time can be the ambiguous one: take the wall clock
    end_utc = local_to_utc(F.col("_end"))[0]
    seconds = F.when(
        F.col("_repeated"), F.unix_timestamp("_end") - F.unix_timestamp("_start")
    ).otherwise(F.unix_timestamp(end_utc) - F.unix_timestamp("_first"))
    return (
        rows.withColumn(
            "timestamp_utc", F.date_format(instant, "yyyy-MM-dd'T'HH:mm:ss'+00:00'")
        )
        .withColumn("export_interval_seconds", seconds)
        .drop(*[c for c in rows.columns if c.startswith("_")])
    )


def export_number(column):
    """Double of a SMARD export value: "-" is null, "," is the thousands separator
    (English export); any other text goes to the strict cast and stops the run."""
    text = F.trim(F.col(column))
    grouped = text.rlike(r"^-?\d{1,3}(,\d{3})+(\.\d+)?$")
    plain = F.when(grouped, F.regexp_replace(text, ",", "")).otherwise(text)
    return F.when(text != "-", plain).cast("double")


bronze_balancing = export_rows(BALANCING_TABLE)
price_column = next(c for c in bronze_balancing.columns if c.startswith("Price_"))
balancing = (
    bronze_balancing.select(
        "timestamp_utc",
        "export_interval_seconds",
        export_number(price_column).alias("balancing_price_eur_per_mwh"),
    )
    .filter(F.col("timestamp_utc").isNotNull())
    .withColumn("region", F.lit("DE-LU"))
    .withColumn("resolution", F.lit("quarterhour"))
)
_balancing_kept, _q = resolve_conflicts(
    balancing,
    ["region", "resolution", "timestamp_utc"],
    ["balancing_price_eur_per_mwh"],
    bronze_table=BALANCING_TABLE,
)
write_quarantine(_q.withColumn("source_system", F.lit(SMARD)), RID, BALANCING_TABLE)
RECONCILIATION[BALANCING_TABLE] = reconciliation_stats(balancing, _balancing_kept, _q)
german = F.col("market_area_code").isNull()
price = smard_window(
    price.filter(german)
    .join(
        _balancing_kept.filter(F.col("balancing_price_eur_per_mwh").isNotNull()),
        ["region", "resolution", "timestamp_utc"],
        "full_outer",
    )
    .unionByName(price.filter(~german), allowMissingColumns=True)
)

_kind = lit_map({m: k for m, (k, _) in SMARD_BALANCE.items()})
_carrier = lit_map({m: c for m, (_, c) in SMARD_BALANCE.items() if c})
balance = long_df.filter(F.col("metric").isin(list(SMARD_BALANCE))).select(
    "region",
    "resolution",
    "timestamp_utc",
    F.lit("balance").alias("component_group"),
    _kind[F.col("metric")].alias("component_kind"),
    NO_TEXT.alias("forecast_scope"),
    _carrier[F.col("metric")].alias("carrier_code"),
    F.col("metric").alias("native_label"),
    F.col("value").alias("energy_mwh"),
    NO_NUMBER.alias("power_w"),
    NO_TEXT.alias("semantic_status"),
    NO_TEXT.alias("semantic_issue_ref"),
    "source_series",
    # A metric can legitimately publish under more than one filter id for the
    # same window; the id keeps two such rows two distinct components.
    F.col("filter_id").alias("source_filter_id"),
    F.col("_outlier").alias("is_outlier_five_sigma"),
)
_disputed = F.col("metric") == DISPUTED_METRIC
_scope = F.coalesce(
    lit_map(FORECAST_OTHER)[F.col("metric")],
    F.regexp_replace("metric", f"^{FORECAST_PREFIX}", ""),
)
forecast = long_df.filter(
    F.col("metric").startswith(FORECAST_PREFIX)
    | F.col("metric").isin(list(FORECAST_OTHER))
).select(
    "region",
    "resolution",
    "timestamp_utc",
    F.lit("forecast").alias("component_group"),
    NO_TEXT.alias("component_kind"),
    _scope.alias("forecast_scope"),
    NO_TEXT.alias("carrier_code"),
    F.col("metric").alias("native_label"),
    F.col("value").alias("energy_mwh"),
    NO_NUMBER.alias("power_w"),
    F.when(_disputed, F.lit("disputed"))
    .otherwise(F.lit("confirmed"))
    .alias("semantic_status"),
    F.when(_disputed, F.lit(SEMANTIC_ISSUE_REF)).alias("semantic_issue_ref"),
    "source_series",
    F.col("filter_id").alias("source_filter_id"),
    F.col("_outlier").alias("is_outlier_five_sigma"),
)
smard_components = smard_window(balance.unionByName(forecast))

# COMMAND ----------

# DBTITLE 1,Transform -- cross-border exchanges: SMARD commercial and Energy-Charts physical
# SMARD scheduled commercial exchanges: one column per neighbour and direction (MWh per
# quarter-hour) and the net export; the counterpart is the neighbour of the column.
bronze_exchanges = export_rows(EXCHANGES_TABLE)
exchange_values = []
for column in bronze_exchanges.columns:
    match = re.match(EXCHANGE_COLUMN, column)
    if not match:
        continue
    neighbour, direction = match.group(1), match.group(2)
    net = neighbour.lower() == "net"
    exchange_values.append(
        F.struct(
            F.lit("all_neighbours" if net else neighbour.lower()).alias(
                "counterpart_area_code"
            ),
            F.lit(
                f"commercial_net_{direction}" if net else f"commercial_{direction}"
            ).alias("component_kind"),
            F.lit(column).alias("native_label"),
            export_number(column).alias("energy_mwh"),
        )
    )
exchanges = (
    bronze_exchanges.select(
        "timestamp_utc",
        "export_interval_seconds",
        F.inline(F.array(*exchange_values)),
    )
    .filter(F.col("timestamp_utc").isNotNull() & F.col("energy_mwh").isNotNull())
    .withColumn("region", F.lit("DE-LU"))
    .withColumn("resolution", F.lit("quarterhour"))
    .withColumn(
        "source_series", F.concat_ws("|", F.lit(EXCHANGES_TABLE), "native_label")
    )
)
_exchanges_kept, _q = resolve_conflicts(
    exchanges,
    ["timestamp_utc", "native_label"],
    ["energy_mwh"],
    bronze_table=EXCHANGES_TABLE,
)
write_quarantine(_q.withColumn("source_system", F.lit(SMARD)), RID, EXCHANGES_TABLE)
RECONCILIATION[EXCHANGES_TABLE] = reconciliation_stats(exchanges, _exchanges_kept, _q)
EXCHANGE_FLAG = {"energy_mwh": "is_outlier_five_sigma"}
EXCHANGE_EMPTY = {
    "forecast_scope": NO_TEXT,
    "carrier_code": NO_TEXT,
    "source_filter_id": NO_TEXT,
}
commercial = smard_window(
    five_sigma_flags(_exchanges_kept, EXCHANGE_FLAG, by="source_series")
    .withColumn("component_group", F.lit("exchange"))
    .withColumn("power_w", NO_NUMBER)
    .withColumns(EXCHANGE_EMPTY),
    dataset=EXCHANGES_TABLE,
)

# Energy-Charts physical flows: GW per quarter-hour, positive = import (the source's
# sign); MWh = GW x 250. `sum` is the total over all borders.
bronze_flows = read_bronze(FLOWS_TABLE)
# the session is UTC, so the parsed offset time is the UTC instant
flow_utc = F.to_timestamp(F.col("timestamp"), "yyyy-MM-dd'T'HH:mm:ssXXX")
gigawatts = F.col("value").cast("double")
flows = (
    bronze_flows.select(
        F.date_format(flow_utc, "yyyy-MM-dd'T'HH:mm:ss'+00:00'").alias("timestamp_utc"),
        F.when(F.col("border") == "sum", F.lit("all_neighbours"))
        .otherwise(F.col("border"))
        .alias("counterpart_area_code"),
        F.lit("physical_flow").alias("component_kind"),
        F.concat_ws(
            " ", F.col("border"), F.col("unit"), F.col("sign_convention")
        ).alias("native_label"),
        (gigawatts * GW_QUARTER_HOUR_TO_MWH).alias("energy_mwh"),
        (gigawatts * 1e9).alias("power_w"),
        F.col("license").alias("source_license"),
    )
    .filter(F.col("timestamp_utc").isNotNull() & F.col("energy_mwh").isNotNull())
    .withColumn("region", F.lit("DE-LU"))
    .withColumn("resolution", F.lit("quarterhour"))
    .withColumn(
        "source_series", F.concat_ws("|", F.lit(FLOWS_TABLE), "counterpart_area_code")
    )
)
_flows_kept, _q = resolve_conflicts(
    flows,
    ["timestamp_utc", "counterpart_area_code"],
    ["energy_mwh"],
    bronze_table=FLOWS_TABLE,
)
write_quarantine(_q.withColumn("source_system", F.lit(FLOWS)), RID, FLOWS_TABLE)
RECONCILIATION[FLOWS_TABLE] = reconciliation_stats(flows, _flows_kept, _q)
physical = smard_window(
    five_sigma_flags(_flows_kept, EXCHANGE_FLAG, by="source_series")
    .withColumn("component_group", F.lit("exchange"))
    .withColumns(EXCHANGE_EMPTY),
    system=FLOWS,
    dataset=FLOWS_TABLE,
)

# COMMAND ----------

# DBTITLE 1,Transform -- the two sources in one observation table and one component table
KEYED = ["observation_timestamp_utc", "interval_seconds", "interval_reference"]


def finish(df, source, components):
    """Observation key from the grain, carrier key and record id of a component,
    provenance and conformance."""
    key = sha_key("source_system", "location_key", "market_area_code", *KEYED)
    df = df.withColumn("observation_key", key)
    if components:
        df = df.withColumn("carrier_key", energy_carrier_key(F.col("carrier_code")))
        df = df.withColumn(
            "source_record_id",
            sha_key(
                "observation_key",
                "component_group",
                "component_kind",
                "forecast_scope",
                "carrier_code",
                "native_label",
                "source_series",
                "source_filter_id",
            ),
        )
    else:
        df = df.withColumn("source_record_id", F.col("observation_key"))
    df = add_semantic_provenance(df, source, None, RID)
    return conform(
        df, ENERGY_COMPONENT_COLUMNS if components else ENERGY_OBSERVATION_COLUMNS
    )


energy_observation = finish(honda_observation, HONDA, False).unionByName(
    finish(price, SMARD, False)
)
energy_component = (
    finish(honda_components, HONDA, True)
    .unionByName(finish(smard_components, SMARD, True))
    .unionByName(finish(commercial, SMARD, True))
    .unionByName(finish(physical, FLOWS, True))
)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- energy_observation
reconciliation_blocks = [
    (f"dedup/conflict reconciliation -- {table}", dict_to_markdown_row(stats))
    for table, stats in RECONCILIATION.items()
]
write_inspect_export(
    energy_observation,
    "energy_observation",
    source=SOURCE,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=ENERGY_GRAIN,
    writer=write_semantic,
    extra_checks=lambda t: {
        **structure_extra_checks(t),
        "chp_elec_mirror_agreement": _agreement,
    },
    extra_blocks=reconciliation_blocks,
)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- energy_component
write_inspect_export(
    energy_component,
    "energy_component",
    source=SOURCE,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["source_record_id"],
    writer=write_semantic,
    extra_checks=structure_extra_checks,
)

# COMMAND ----------

# DBTITLE 1,Transform -- ENTSO-E day-ahead price per market zone and local day
# The staged rows are daily already (the mean of the hourly prices of the local day).
# Germany and each neighbour come from one source, so a spread has one basis.
bronze_zone_price = read_bronze(ENTSOE_TABLE)
_zone_kept, _q = resolve_conflicts(
    bronze_zone_price,
    ["zone_key", "local_date"],
    ["price_eur_mean", "price_coverage"],
    bronze_table=ENTSOE_TABLE,
)
write_quarantine(_q.withColumn("source_system", F.lit(ENTSOE)), RID, ENTSOE_TABLE)
zone_price_stats = reconciliation_stats(bronze_zone_price, _zone_kept, _q)
zone_price_daily = (
    _zone_kept.select(
        F.col("zone_key").alias("source_zone_key"),
        F.to_date(F.col("local_date"), "yyyy-MM-dd").alias("local_date"),
        F.col("price_eur_mean").cast("double").alias("price_eur_per_mwh"),
        F.col("price_coverage").cast("double").alias("price_coverage"),
    )
    .filter(F.col("price_eur_per_mwh").isNotNull())
    .withColumn("market_area_code", lit_map(ENTSOE_AREAS)[F.col("source_zone_key")])
    .withColumn("interval_reference", F.lit("local_day_europe_berlin"))
    .withColumn("zone_price_key", sha_key("source_zone_key", "local_date"))
    .withColumn("source_record_id", F.col("zone_price_key"))
)
zone_price_daily = conform(
    add_semantic_provenance(zone_price_daily, ENTSOE, ENTSOE_TABLE, RID),
    MARKET_ZONE_PRICE_DAILY_COLUMNS,
)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- market_zone_price_daily
write_inspect_export(
    zone_price_daily,
    "market_zone_price_daily",
    source=SOURCE,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["zone_price_key"],
    writer=write_semantic,
    extra_checks=structure_extra_checks,
    extra_blocks=[
        (
            f"dedup/conflict reconciliation -- {ENTSOE_TABLE}",
            dict_to_markdown_row(zone_price_stats),
        )
    ],
)
stop_log_batch()
