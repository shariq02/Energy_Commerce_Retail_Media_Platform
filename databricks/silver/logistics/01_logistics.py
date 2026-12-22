# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # SILVER -- LOGISTICS (LOGISTICS)
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** December 2026
# MAGIC
# MAGIC **Purpose:** the thirteen logistics tables: marketplace orders and their details,
# MAGIC logistics places, road segments, parcel tasks, tracked positions, train stops and
# MAGIC their messages, freight statistics, the rail waybill sample, rail incidents, motor
# MAGIC carriers and company relations. A repeated key or a lost row stops the run.

# COMMAND ----------

# DBTITLE 1,Common library
# MAGIC %run ../../_common

# COMMAND ----------

# DBTITLE 1,Imports
from functools import reduce
from operator import or_

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# DBTITLE 1,Configuration
COMPONENT = "silver/logistics/01_logistics"
FINDINGS = "logistics"
RID = run_id()
start_log_batch()  # the log rows are appended once, in the last cell or on a failure

ORDERS = "olist"
PARCELS = "lade"
VESSELS = "ais_inland_vessels"
TRAINS = "deutsche_bahn"
STATIONS = "db_stations"
HUBS = "inland_freight_hubs"
FREIGHT = "freight_rail"
RELATIONS = "supply_chain"
STOPS_BT = "deutsche_bahn_monthly_processed_data"
CITY_NAMES = {
    "上海市": "Shanghai",
    "重庆市": "Chongqing",
    "杭州市": "Hangzhou",
    "吉林市": "Jilin",
    "烟台市": "Yantai",
}
CARRIER_OPERATIONS = {
    "A": "interstate",
    "B": "intrastate_hazardous_materials",
    "C": "intrastate_non_hazardous_materials",
}
# half of the width of the Web Mercator map, in metres
WEB_MERCATOR_HALF_WIDTH = 20037508.342789244
WEB_MERCATOR_RADIUS = 6378137.0
# a longer pause between two positions of a track is a gap
TRACK_GAP_SECONDS = 600

# COMMAND ----------

# DBTITLE 1,Session time zone
ensure_utc_session()

# COMMAND ----------

# DBTITLE 1,Helpers -- numbers, times, record ids, columns without a distinct count


def number(column):
    return F.col(column).cast("double")


def wall_clock(column):
    """A `yyyy-MM-dd HH:mm:ss` text as a timestamp without a zone change."""
    return F.to_timestamp(F.col(column), "yyyy-MM-dd HH:mm:ss")


def share(part, total):
    """`part` / `total`, NULL for a total of zero."""
    return part / F.nullif(total, F.lit(0.0))


def between(start, end, seconds):
    """The time from `start` to `end` in units of `seconds`."""
    return (F.unix_timestamp(end) - F.unix_timestamp(start)) / seconds


def with_record_id(df, *columns):
    """`source_record_id` from the whole source row. Equal rows stay: they get a
    number inside the id."""
    hashed = df.withColumn("_row_hash", sha_key(*columns))
    numbered = within_group_ordinal(hashed, ["_row_hash"], ["_row_hash"])
    return numbered.withColumn(
        "source_record_id", sha_key("_row_hash", "_source_id_ordinal")
    )


def german_times(columns):
    """The UTC columns of the source times (target -> source column) and
    `has_repeated_hour_time`."""
    parts = {
        target: local_to_utc(nanoseconds_to_timestamp(source))
        for target, source in columns.items()
    }
    repeated = reduce(or_, [flag for _, flag in parts.values()])
    return [
        *[instant.alias(target) for target, (instant, _) in parts.items()],
        repeated.alias("has_repeated_hour_time"),
    ]


def all_but(structure, *counted):
    """The columns of a very large table that get no distinct count."""
    return frozenset(name for name, _ in structure if name not in counted)


# COMMAND ----------

# DBTITLE 1,Transform -- marketplace_order (one row per order, with its customer)


def olist(name):
    """An Olist table; its Bronze column names hold quote characters."""
    df = read_bronze(f"olist_{name}")
    return df.toDF(*[c.strip('"') for c in df.columns])


orders_bronze = olist("orders")
customers = olist("customers").select(
    "customer_id",
    "customer_unique_id",
    F.col("customer_zip_code_prefix").alias("customer_postal_code_prefix"),
    "customer_city",
    F.col("customer_state").alias("customer_state_code"),
)
purchase = wall_clock("order_purchase_timestamp")
approved = wall_clock("order_approved_at")
handed_over = wall_clock("order_delivered_carrier_date")
delivered = wall_clock("order_delivered_customer_date")
estimated = F.to_date(wall_clock("order_estimated_delivery_date"))
item_totals = (
    olist("order_items")
    .groupBy("order_id")
    .agg(
        F.count(F.lit(1)).alias("item_count"),
        F.sum(number("price")).alias("item_price_total"),
        F.sum(number("freight_value")).alias("item_freight_total"),
    )
)
payment_totals = (
    olist("order_payments")
    .groupBy("order_id")
    .agg(F.sum(number("payment_value")).alias("payment_value_total"))
)
review_scores = (
    olist("order_reviews")
    .groupBy("order_id")
    .agg(F.avg(number("review_score")).alias("mean_review_score"))
)
order_value = F.col("item_price_total") + F.col("item_freight_total")
orders = (
    orders_bronze.join(customers, "customer_id", "left")
    .join(item_totals, "order_id", "left")
    .join(payment_totals, "order_id", "left")
    .join(review_scores, "order_id", "left")
)
orders = orders.select(
    "order_id",
    *customers.columns,
    "order_status",
    purchase.alias("purchase_timestamp_local"),
    approved.alias("payment_approved_timestamp_local"),
    handed_over.alias("handed_to_carrier_timestamp_local"),
    delivered.alias("delivered_to_customer_timestamp_local"),
    estimated.alias("estimated_delivery_date"),
    between(purchase, delivered, 86400).alias("purchase_to_delivery_days"),
    (F.to_date(delivered) > estimated).alias("is_delivered_late"),
    between(purchase, approved, 3600).alias("purchase_to_approval_hours"),
    between(approved, handed_over, 86400).alias("approval_to_handover_days"),
    between(handed_over, delivered, 86400).alias("handover_to_delivery_days"),
    F.datediff(F.to_date(delivered), estimated).alias("days_after_estimated_delivery"),
    F.coalesce("item_count", F.lit(0)).alias("item_count"),
    "item_price_total",
    "item_freight_total",
    order_value.alias("order_value"),
    share(F.col("item_freight_total"), order_value).alias("freight_share"),
    "payment_value_total",
    F.lit("BRL").alias("currency_code"),
    "mean_review_score",
    F.col("order_id").alias("source_record_id"),
)
orders = conform(
    add_semantic_provenance(orders, ORDERS, "olist_orders", RID),
    MARKETPLACE_ORDER_COLUMNS,
)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- marketplace_order
written_orders = write_inspect_export(
    orders,
    "marketplace_order",
    source=ORDERS,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["order_id"],
    writer=write_semantic,
    strict=True,
    expected_rows=orders_bronze.count(),
)

# COMMAND ----------

# DBTITLE 1,Transform -- marketplace_order_detail (items, payments, reviews)
categories = read_bronze("olist_category_translation").select(
    "product_category_name",
    F.col("product_category_name_english").alias("product_category"),
)
# the source writes `lenght`
products = (
    olist("products")
    .join(F.broadcast(categories), "product_category_name", "left")
    .select(
        "product_id",
        F.col("product_category_name").alias("product_category_native"),
        "product_category",
        F.col("product_name_lenght").alias("product_name_length"),
        F.col("product_description_lenght").alias("product_description_length"),
        F.col("product_photos_qty").alias("product_photo_count"),
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
        (
            number("product_length_cm")
            * number("product_height_cm")
            * number("product_width_cm")
        ).alias("product_volume_cubic_cm"),
    )
)
# One postal code prefix has many source points: the median point.
postal_points = olist("geolocation").withColumnRenamed(
    "geolocation_zip_code_prefix", "postal_code"
)
postal_medians = postal_points.groupBy("postal_code").agg(
    F.median(number("geolocation_lat")).alias("latitude"),
    F.median(number("geolocation_lng")).alias("longitude"),
    F.count(F.lit(1)).alias("source_point_count"),
)


def postal_point_of(party):
    """The median point of the postal code prefix of a seller or a customer."""
    return F.broadcast(
        postal_medians.select(
            F.col("postal_code").alias(f"{party}_postal_code_prefix"),
            F.col("latitude").alias(f"_{party}_latitude"),
            F.col("longitude").alias(f"_{party}_longitude"),
        )
    )


order_customers = orders_bronze.join(customers, "customer_id").select(
    "order_id", "customer_postal_code_prefix"
)
sellers = olist("sellers").select(
    "seller_id",
    F.col("seller_zip_code_prefix").alias("seller_postal_code_prefix"),
    "seller_city",
    F.col("seller_state").alias("seller_state_code"),
)
items = (
    olist("order_items")
    .join(products, "product_id", "left")
    .join(F.broadcast(sellers), "seller_id", "left")
    .join(order_customers, "order_id", "left")
    .join(postal_point_of("seller"), "seller_postal_code_prefix", "left")
    .join(postal_point_of("customer"), "customer_postal_code_prefix", "left")
    .select(
        "order_id",
        F.lit("item").alias("detail_type"),
        F.col("order_item_id").alias("detail_id"),
        *products.columns,
        *sellers.columns,
        wall_clock("shipping_limit_date").alias("shipping_limit_timestamp_local"),
        F.col("price").alias("item_price"),
        F.col("freight_value").alias("item_freight_value"),
        share(number("freight_value"), number("price") + number("freight_value")).alias(
            "item_freight_share"
        ),
        great_circle_km(
            F.col("_seller_latitude"),
            F.col("_seller_longitude"),
            F.col("_customer_latitude"),
            F.col("_customer_longitude"),
        ).alias("seller_to_customer_distance_km"),
        F.lit("BRL").alias("currency_code"),
        F.lit("olist_order_items").alias("source_dataset"),
    )
)
payments = olist("order_payments").select(
    "order_id",
    F.lit("payment").alias("detail_type"),
    F.col("payment_sequential").alias("detail_id"),
    "payment_type",
    F.col("payment_installments").alias("payment_installment_count"),
    "payment_value",
    F.lit("BRL").alias("currency_code"),
    F.lit("olist_order_payments").alias("source_dataset"),
)
reviews = olist("order_reviews").select(
    "order_id",
    F.lit("review").alias("detail_type"),
    F.col("review_id").alias("detail_id"),
    "review_score",
    "review_comment_title",
    "review_comment_message",
    F.to_date(wall_clock("review_creation_date")).alias("review_creation_date"),
    wall_clock("review_answer_timestamp").alias("review_answer_timestamp_local"),
    F.lit("olist_order_reviews").alias("source_dataset"),
)
details = (
    items.unionByName(payments, allowMissingColumns=True)
    .unionByName(reviews, allowMissingColumns=True)
    .withColumn("detail_key", sha_key("order_id", "detail_type", "detail_id"))
    .withColumn("source_record_id", F.col("detail_key"))
)
details = conform(
    add_semantic_provenance(details, ORDERS, None, RID),
    MARKETPLACE_ORDER_DETAIL_COLUMNS,
)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- marketplace_order_detail
written_details = write_inspect_export(
    details,
    "marketplace_order_detail",
    source=ORDERS,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["detail_key"],
    writer=write_semantic,
    skip_distinct=frozenset({"review_comment_title", "review_comment_message"}),
    strict=True,
    expected_rows=sum(
        read_bronze(f"olist_order_{name}").count()
        for name in ("items", "payments", "reviews")
    ),
)

# COMMAND ----------

# DBTITLE 1,Transform -- logistics_place (stations, freight hubs, postal code areas)
stations_bronze = read_bronze("db_stations_stations")
OPERATING_POINTS = (
    "array<struct<rilIdentifier: string, isMain: boolean, primaryLocationCode: string>>"
)
points = F.from_json("ril100Identifiers", OPERATING_POINTS)
register_lenient(
    "db_stations_stations.ril100Identifiers",
    stations_bronze,
    F.col("ril100Identifiers"),
    points,
    "ril100Identifiers",
)
# the main operating point, or the first one
main_point = F.coalesce(
    F.get(F.filter(points, lambda p: p["isMain"]), 0), F.get(points, 0)
)


def opening_window(source_prefix, day, suffix):
    """`06:00-22:00` of the two time columns of a day."""
    start = F.col(f"{source_prefix}_{day}{suffix}_fromTime")
    end = F.col(f"{source_prefix}_{day}{suffix}_toTime")
    return F.when(start.isNotNull() | end.isNotNull(), F.concat_ws("-", start, end))


def minutes_of_day(column):
    """Minutes since midnight of a `HH:mm` text (`24:00` is the end of the day)."""
    hour, minute = (
        F.nullif(F.regexp_extract(column, r"^(\d{1,2}):(\d{2})", group), F.lit(""))
        for group in (1, 2)
    )
    return hour.cast("int") * 60 + minute.cast("int")


def weekly_hours(source_prefix, suffix):
    """Open hours of the seven weekdays; an end at or before the start is the next
    day, and equal times are 24 hours. NULL without any window."""
    lengths = []
    for day in WEEKDAYS:
        start = minutes_of_day(f"{source_prefix}_{day}{suffix}_fromTime")
        end = minutes_of_day(f"{source_prefix}_{day}{suffix}_toTime")
        minutes = F.pmod(end - start, F.lit(1440))
        lengths.append(F.when(minutes == 0, 1440).otherwise(minutes))
    total = reduce(lambda a, b: a + b, [F.coalesce(n, F.lit(0)) for n in lengths])
    return F.when(F.coalesce(*lengths).isNotNull(), total / 60)


station_number = F.when(
    F.col("eva_number").isNotNull(), F.lpad(strip_float_suffix("eva_number"), 8, "0")
)
stations = stations_bronze.select(
    F.lit("railway_station").alias("place_type"),
    F.concat_ws("|", strip_float_suffix("number"), station_number).alias(
        "source_place_id"
    ),
    "name",
    number("latitude").alias("latitude"),
    number("longitude").alias("longitude"),
    F.col("countryCode").alias("country_code"),
    F.col("federalState").alias("region_name"),
    F.col("mailingAddress_city").alias("city"),
    F.col("mailingAddress_zipcode").alias("postal_code"),
    F.col("mailingAddress_street").alias("street_address"),
    F.regexp_replace("municipalityCode", r"\s+", "").alias("official_municipality_key"),
    station_number.alias("railway_station_number"),
    main_point["rilIdentifier"].alias("operating_point_code"),
    main_point["primaryLocationCode"].alias("primary_location_code"),
    F.when(points.isNotNull(), F.size(points)).alias("operating_point_count"),
    *[strip_float_suffix(src).alias(dst) for src, dst in STATION_TEXTS.items()],
    *[
        lit_map({"True": True, "False": False})[F.col(src)].alias(dst)
        for src, dst in STATION_FLAGS.items()
    ],
    number("DBinformation_latitude").alias("information_desk_latitude"),
    number("DBinformation_longitude").alias("information_desk_longitude"),
    number("wirelessLan_amount").alias("wireless_access_point_count"),
    F.to_date("wirelessLan_installDate", "dd.MM.yyyy").alias(
        "wireless_network_installation_date"
    ),
    *[
        opening_window(source_prefix, day, suffix).alias(f"{prefix}_{day}")
        for prefix, (source_prefix, suffix, days) in STATION_HOURS.items()
        for day in days
    ],
    *[
        weekly_hours(source_prefix, suffix).alias(f"{prefix}_per_week")
        for prefix, (source_prefix, suffix, _) in STATION_HOURS.items()
    ],
)
hubs_bronze = read_bronze("inland_freight_hubs_hubs")
hubs = hubs_bronze.select(
    F.lit("inland_freight_hub").alias("place_type"),
    F.col("hub_name").alias("source_place_id"),
    F.col("hub_name").alias("name"),
    number("latitude").alias("latitude"),
    number("longitude").alias("longitude"),
    F.col("country_iso2").alias("country_code"),
    F.col("country").alias("country_name"),
    F.col("region").alias("region_name"),
    continent_of("country_iso2").alias("continent_name"),
    "city",
    F.col("address").alias("street_address"),
    F.col("rank").alias("hub_rank"),
    F.col("unlocode").alias("un_location_code"),
    F.col("teu").alias("annual_container_volume_teu"),
    F.col("yoy").alias("annual_growth_percent"),
    F.col("operator").alias("operator_name"),
    "website",
)
# A postal code area takes the city and state that most of its source points name.
main_city = (
    postal_points.groupBy("postal_code", "geolocation_city", "geolocation_state")
    .agg(F.count(F.lit(1)).alias("points"))
    .groupBy("postal_code")
    .agg(F.max(F.struct("points", "geolocation_city", "geolocation_state")).alias("_m"))
)
postal_areas = postal_medians.join(main_city, "postal_code").select(
    F.lit("postal_code_area").alias("place_type"),
    F.col("postal_code").alias("source_place_id"),
    "postal_code",
    "latitude",
    "longitude",
    F.lit("BR").alias("country_code"),
    F.lit("Brazil").alias("country_name"),
    F.concat(F.lit("BR-"), F.col("_m.geolocation_state")).alias("region_code"),
    F.col("_m.geolocation_city").alias("city"),
    "source_point_count",
)
places = None
for frame, system, dataset in (
    (stations, STATIONS, "db_stations_stations"),
    (hubs, HUBS, "inland_freight_hubs_hubs"),
    (postal_areas, ORDERS, "olist_geolocation"),
):
    keyed = frame.withColumn("place_key", sha_key("place_type", "source_place_id"))
    keyed = keyed.withColumn("source_record_id", F.col("place_key"))
    part = conform(
        add_semantic_provenance(keyed, system, dataset, RID), LOGISTICS_PLACE_COLUMNS
    )
    places = part if places is None else places.unionByName(part)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- logistics_place
written_places = write_inspect_export(
    places,
    "logistics_place",
    source=STATIONS,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["place_key"],
    writer=write_semantic,
    strict=True,
    expected_rows=(
        stations_bronze.count()
        + hubs_bronze.count()
        + postal_points.select("postal_code").distinct().count()
    ),
    extra_checks={
        "rows_by_place_type": lambda t: {
            r["place_type"]: r["count"]
            for r in t.groupBy("place_type").count().collect()
        }
    },
)

# COMMAND ----------

# DBTITLE 1,Transform -- road_segment (one line per road, start point also in degrees)
roads_bronze = read_bronze("lade_roads")
start_x = F.regexp_extract("geometry", r"\(\s*(-?[\d.]+)\s+(-?[\d.]+)", 1).cast(
    "double"
)
start_y = F.regexp_extract("geometry", r"\(\s*(-?[\d.]+)\s+(-?[\d.]+)", 2).cast(
    "double"
)
flag_text = lit_map({"T": True, "F": False})


def line_length(line):
    """Length in metres of one Web Mercator line (`x y, x y, ...`). Map metres are
    longer than ground metres by cosh(y / radius)."""
    points = F.transform(
        F.split(F.trim(line), r"\s*,\s*"),
        lambda point: F.struct(
            F.split(point, r"\s+")[0].cast("double").alias("x"),
            F.split(point, r"\s+")[1].cast("double").alias("y"),
        ),
    )
    steps = F.zip_with(
        F.slice(points, 1, F.size(points) - 1),
        F.slice(points, 2, F.size(points) - 1),
        lambda a, b: (
            F.hypot(b["x"] - a["x"], b["y"] - a["y"])
            / F.cosh((a["y"] + b["y"]) / 2 / WEB_MERCATOR_RADIUS)
        ),
    )
    return F.aggregate(steps, F.lit(0.0), lambda total, step: total + step)


road_lines = F.split(
    F.regexp_replace("geometry", r"^\w+\s*\(+|\)+\s*$", ""), r"\)\s*,\s*\("
)
road_length = F.aggregate(
    F.transform(road_lines, line_length),
    F.lit(0.0),
    lambda total, length: total + length,
)
roads = roads_bronze.select(
    F.col("osm_id").alias("road_segment_id"),
    F.col("code").alias("road_class_code"),
    F.col("fclass").alias("road_class"),
    "name",
    F.col("ref").alias("road_reference"),
    F.col("oneway").alias("direction_code"),
    # 0 = not known
    F.nullif(number("maxspeed"), F.lit(0.0)).alias("maximum_speed_km_per_h"),
    "layer",
    flag_text[F.col("bridge")].alias("is_bridge"),
    flag_text[F.col("tunnel")].alias("is_tunnel"),
    lit_map(CITY_NAMES)[F.col("city")].alias("city"),
    F.col("city").alias("city_native"),
    F.col("geometry").alias("geometry_wkt"),
    F.lit("EPSG:3857").alias("coordinate_reference_system"),
    F.size(F.split("geometry", ",")).alias("point_count"),
    road_length.alias("length_m"),
    F.degrees(
        2 * F.atan(F.exp(start_y / WEB_MERCATOR_HALF_WIDTH * F.pi())) - F.pi() / 2
    ).alias("start_latitude"),
    (start_x / WEB_MERCATOR_HALF_WIDTH * 180).alias("start_longitude"),
    F.col("osm_id").alias("source_record_id"),
)
roads = conform(
    add_semantic_provenance(roads, PARCELS, "lade_roads", RID), ROAD_SEGMENT_COLUMNS
)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- road_segment
written_roads = write_inspect_export(
    roads,
    "road_segment",
    source=PARCELS,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["road_segment_id"],
    writer=write_semantic,
    skip_distinct=frozenset({"geometry_wkt", "name"}),
    strict=True,
    expected_rows=roads_bronze.count(),
)

# COMMAND ----------

# DBTITLE 1,Transform -- parcel_task (deliveries and pickups of two file families)
_POINTS = ("task", "acceptance", "completion")
# Bronze table -> (task type, Silver column -> source column, the longitude and
# latitude columns of the three points)
CITY_FILE = {
    "region_id": "region_id",
    "city": "city",
    "courier_id": "courier_id",
    "area_of_interest_type": "aoi_type",
    "accept_time_native": "accept_time",
    "accept_position_time_native": "accept_gps_time",
}
FIVE_CITY_FILE = {
    "depot_id": "from_dipan_id",
    "city_native": "from_city_name",
    "courier_id": "delivery_user_id",
    "area_of_interest_type": "typecode",
}
PARCEL_FILES = {
    "lade_delivery": (
        "delivery",
        {
            **CITY_FILE,
            "completion_time_native": "delivery_time",
            "completion_position_time_native": "delivery_gps_time",
        },
        ("", "accept_gps_", "delivery_gps_"),
    ),
    "lade_pickup": (
        "pickup",
        {
            **CITY_FILE,
            "window_start_time_native": "time_window_start",
            "window_end_time_native": "time_window_end",
            "completion_time_native": "pickup_time",
            "completion_position_time_native": "pickup_gps_time",
        },
        ("", "accept_gps_", "pickup_gps_"),
    ),
    "lade_delivery_five_cities": (
        "delivery",
        {
            **FIVE_CITY_FILE,
            "accept_time_native": "receipt_time",
            "completion_time_native": "sign_time",
        },
        ("poi_", "receipt_", "sign_"),
    ),
    "lade_pickup_five_cities": (
        "pickup",
        {
            **FIVE_CITY_FILE,
            "accept_time_native": "accept_time",
            "accept_position_time_native": "accept_gps_time",
            "window_start_time_native": "book_start_time",
            "window_end_time_native": "expect_got_time",
            "completion_time_native": "got_time",
            "completion_position_time_native": "got_gps_time",
        },
        ("poi_", "accept_gps_", "got_gps_"),
    ),
}


def task_seconds(column):
    """Seconds of a `MM-dd HH:mm:ss` text in a leap year (the source has no year)."""
    return F.unix_timestamp(
        F.concat(F.lit("2020-"), F.col(column)), "yyyy-MM-dd HH:mm:ss"
    )


tasks = None
parcel_rows = 0
for table, (task_type, columns, prefixes) in PARCEL_FILES.items():
    bronze_tasks = read_bronze(table)
    parcel_rows += bronze_tasks.count()
    projected = table.endswith("five_cities")
    axes = ("projected_x", "projected_y") if projected else ("longitude", "latitude")
    part = bronze_tasks.select(
        "order_id",
        F.lit(task_type).alias("task_type"),
        F.col("aoi_id").alias("area_of_interest_id"),
        F.lpad("ds", 4, "0").alias("month_day_native"),
        *[F.col(src).alias(dst) for dst, src in columns.items()],
        *[
            number(f"{prefix}{axis}").alias(f"{point}_{name}")
            for point, prefix in zip(_POINTS, prefixes, strict=True)
            for axis, name in zip(("lng", "lat"), axes, strict=True)
        ],
        F.lit(table).alias("source_dataset"),
    )
    tasks = part if tasks is None else tasks.unionByName(part, allowMissingColumns=True)
accepted = task_seconds("accept_time_native")
completed = task_seconds("completion_time_native")
window_start = task_seconds("window_start_time_native")
window_end = task_seconds("window_end_time_native")
task_distances = {}
for name, (first, second) in TASK_DISTANCES.items():
    task_distances[f"{name}_km"] = great_circle_km(
        F.col(f"{first}_latitude"),
        F.col(f"{first}_longitude"),
        F.col(f"{second}_latitude"),
        F.col(f"{second}_longitude"),
    )
    task_distances[f"{name}_projected"] = F.hypot(
        F.col(f"{first}_projected_x") - F.col(f"{second}_projected_x"),
        F.col(f"{first}_projected_y") - F.col(f"{second}_projected_y"),
    )
tasks = (
    tasks.withColumn(
        "city", F.coalesce("city", lit_map(CITY_NAMES)[F.col("city_native")])
    )
    .withColumns(
        {
            "accept_to_completion_minutes": (completed - accepted) / 60,
            "is_completed_after_window": completed > window_end,
            "accept_hour": F.hour(F.timestamp_seconds(accepted)),
            "window_length_minutes": (window_end - window_start) / 60,
            "minutes_after_window_end": (completed - window_end) / 60,
            **task_distances,
        }
    )
    .withColumn("task_key", sha_key("source_dataset", "order_id"))
    .withColumn("source_record_id", F.col("task_key"))
)
tasks = conform(add_semantic_provenance(tasks, PARCELS, None, RID), PARCEL_TASK_COLUMNS)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- parcel_task
written_tasks = write_inspect_export(
    tasks,
    "parcel_task",
    source=PARCELS,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["task_key"],
    writer=write_semantic,
    skip_distinct=all_but(
        PARCEL_TASK_COLUMNS,
        "task_type",
        "city",
        "region_id",
        "depot_id",
        "courier_id",
        "area_of_interest_type",
        "source_dataset",
    ),
    strict=True,
    expected_rows=parcel_rows,
)

# COMMAND ----------

# DBTITLE 1,Transform -- tracked_position (couriers and inland vessels)
TRAJECTORY_BT = "lade_courier_detailed_trajectory"
VESSEL_BT = "ais_inland_vessels_windows"
trajectory_bronze = read_bronze(TRAJECTORY_BT)
vessel_bronze = read_bronze(VESSEL_BT)
courier_positions = trajectory_bronze.select(
    F.lit("courier").alias("track_type"),
    F.col("postman_id").alias("tracked_object_id"),
    F.col("gps_time").alias("position_time_native"),
    F.lpad("ds", 4, "0").alias("month_day_native"),
    number("lng").alias("projected_x"),
    number("lat").alias("projected_y"),
    task_seconds("gps_time").alias("_seconds"),
    F.lit(PARCELS).alias("_system"),
    F.lit(TRAJECTORY_BT).alias("source_dataset"),
)
# the part folder is `<month>_<site>_<area>_<split>`
PART_FOLDER = r"windows/\d{4}-\d{2}_([^/]+)_([^/_]+)/"
vessel_positions = vessel_bronze.select(
    F.lit("inland_vessel").alias("track_type"),
    F.col("vessel_id").alias("tracked_object_id"),
    F.col("track_id").cast("string").alias("track_id"),
    F.col("role").alias("record_role"),
    F.col("t_utc").alias("position_time_native"),
    wall_clock("t_utc").alias("position_timestamp_utc"),
    F.unix_timestamp(wall_clock("t_utc")).alias("_seconds"),
    number("x").alias("projected_x"),
    number("y").alias("projected_y"),
    number("sog").alias("speed_over_ground_native"),
    number("cog").alias("course_over_ground_degrees"),
    number("rot").alias("rate_of_turn_native"),
    number("dt").alias("seconds_to_source_message"),
    F.col("context").alias("water_area_type"),
    F.regexp_extract("_metadata.file_path", PART_FOLDER, 1).alias("measurement_site"),
    F.regexp_extract("_metadata.file_path", PART_FOLDER, 2).alias("data_split"),
    F.lit(VESSELS).alias("_system"),
    F.lit(VESSEL_BT).alias("source_dataset"),
)
positions = courier_positions.unionByName(
    vessel_positions, allowMissingColumns=True
).withColumn(
    "position_key",
    sha_key(
        "track_type",
        "tracked_object_id",
        "track_id",
        "record_role",
        "month_day_native",
        "position_time_native",
        "water_area_type",
    ),
)
track = Window.partitionBy(
    "source_dataset",
    "tracked_object_id",
    "track_id",
    "record_role",
    "month_day_native",
    "water_area_type",
    "measurement_site",
    "data_split",
).orderBy("_seconds", "position_key")
positions = (
    positions.withColumns(
        {
            "seconds_since_previous_position": F.col("_seconds")
            - F.lag("_seconds").over(track),
            "distance_since_previous_position": F.hypot(
                F.col("projected_x") - F.lag("projected_x").over(track),
                F.col("projected_y") - F.lag("projected_y").over(track),
            ),
        }
    )
    .withColumn(
        "speed_since_previous_position",
        share(
            F.col("distance_since_previous_position"),
            F.col("seconds_since_previous_position").cast("double"),
        ),
    )
    .withColumn(
        "has_gap_before",
        flag(F.col("seconds_since_previous_position") > TRACK_GAP_SECONDS),
    )
)
positions = add_semantic_provenance(positions, PARCELS, None, RID).withColumns(
    {"source_system": F.col("_system"), "source_record_id": F.col("position_key")}
)
positions = conform(positions, TRACKED_POSITION_COLUMNS)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- tracked_position
write_inspect_export(
    positions,
    "tracked_position",
    source=PARCELS,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["position_key"],
    writer=write_semantic,
    skip_distinct=all_but(
        TRACKED_POSITION_COLUMNS,
        "track_type",
        "record_role",
        "water_area_type",
        "measurement_site",
        "data_split",
    ),
    strict=True,
    expected_rows=trajectory_bronze.count() + vessel_bronze.count(),
)

# COMMAND ----------

# DBTITLE 1,Transform -- train_stop (the final state of every stop)
stops_bronze = read_bronze(STOPS_BT)
station_places = (
    written_places.filter(F.col("place_type") == "railway_station")
    .filter(F.col("railway_station_number").isNotNull())
    .groupBy(F.col("railway_station_number").alias("_station"))
    .agg(F.min("place_key").alias("place_key"))
)
planned_event = nanoseconds_to_timestamp(
    F.coalesce("departure_planned_time", "arrival_planned_time")
)
stops = stops_bronze.select(
    F.col("id").alias("train_stop_id"),
    F.col("eva").alias("railway_station_number"),
    "station_name",
    F.col("xml_station_name").alias("station_name_native"),
    "train_type",
    "train_number",
    "line_number",
    F.col("final_destination_station").alias("final_destination_station_name"),
    F.col("train_line_ride_id").alias("train_ride_id"),
    F.col("train_line_station_num").alias("stop_number_on_ride"),
    *german_times(
        {
            "event_timestamp_utc": "time",
            "arrival_planned_timestamp_utc": "arrival_planned_time",
            "arrival_changed_timestamp_utc": "arrival_change_time",
            "departure_planned_timestamp_utc": "departure_planned_time",
            "departure_changed_timestamp_utc": "departure_change_time",
        }
    ),
    F.to_date(nanoseconds_to_timestamp("time")).alias("local_date"),
    F.col("delay_in_min").alias("delay_minutes"),
    F.hour(planned_event).alias("planned_hour"),
    (F.weekday(planned_event) + 1).alias("planned_weekday"),
    "arrival_is_canceled",
    "departure_is_canceled",
    "is_additional_stop",
    "is_replacement_train",
    "has_plan_record",
    "replaced_train_type",
    "replaced_train_number",
    F.col("id").alias("source_record_id"),
)
arrival_delay, departure_delay = (
    between(f"{event}_planned_timestamp_utc", f"{event}_changed_timestamp_utc", 60)
    for event in ("arrival", "departure")
)
stops = stops.withColumns(
    {
        "arrival_delay_minutes": arrival_delay,
        "departure_delay_minutes": departure_delay,
        "delay_change_minutes": departure_delay - arrival_delay,
        **{
            f"{state}_stop_minutes": between(
                f"arrival_{state}_timestamp_utc", f"departure_{state}_timestamp_utc", 60
            )
            for state in ("planned", "changed")
        },
    }
).join(
    F.broadcast(station_places),
    F.lpad("railway_station_number", 8, "0") == F.col("_station"),
    "left",
)
stops = conform(
    add_semantic_provenance(stops, TRAINS, STOPS_BT, RID), TRAIN_STOP_COLUMNS
)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- train_stop
written_stops = write_inspect_export(
    stops,
    "train_stop",
    source=TRAINS,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["train_stop_id"],
    writer=write_semantic,
    skip_distinct=all_but(
        TRAIN_STOP_COLUMNS, "railway_station_number", "train_type", "local_date"
    ),
    strict=True,
    expected_rows=stops_bronze.count(),
)

# COMMAND ----------

# DBTITLE 1,Transform -- train_stop_message (plans and changes, exact repeats removed)
SNAPSHOT_DAY = F.coalesce(
    F.floor(F.col("snapshot_timestamp") / 86_400_000_000_000), F.lit(-1)
)


def path_columns(event, state, source):
    """The first and last station and the station count of a path."""
    path = F.col(source)
    return [
        F.get(path, 0).alias(f"{event}_{state}_path_first_station"),
        F.get(path, F.size(path) - 1).alias(f"{event}_{state}_path_last_station"),
        F.when(path.isNotNull(), F.size(path)).alias(
            f"{event}_{state}_path_station_count"
        ),
    ]


def announced_values(event):
    """The delay, lead time and changes that a message itself gives."""
    planned, changed = (
        F.col(f"{event}_{state}_timestamp_utc") for state in ("planned", "changed")
    )
    return {
        f"{event}_announced_delay_minutes": between(planned, changed, 60),
        f"{event}_minutes_before_planned_time": between(
            F.col("snapshot_timestamp_utc"), planned, 60
        ),
        f"{event}_platform_is_changed": (
            F.col(f"{event}_changed_platform") != F.col(f"{event}_planned_platform")
        ),
        f"{event}_path_station_count_change": (
            F.col(f"{event}_changed_path_station_count")
            - F.col(f"{event}_planned_path_station_count")
        ),
    }


def message_frame(df, bronze_table, message_type):
    """The messages of rows of one Bronze table; a plan has no changed values."""
    is_change = message_type == "change"
    times = {"snapshot_timestamp_utc": "snapshot_timestamp"}
    columns = []
    for event in ("arrival", "departure"):
        times[f"{event}_planned_timestamp_utc"] = f"{event}_planned_time"
        columns += path_columns(event, "planned", f"{event}_planned_path")
        renamed = {
            f"{event}_planned_platform": f"{event}_planned_platform",
            f"{event}_line_number": f"{event}_line_number",
            f"{event}_planned_distant_endpoint": f"{event}_planned_distant_endpoint",
            f"{event}_coupled_train_id": f"{event}_wings",
        }
        if is_change:
            times[f"{event}_changed_timestamp_utc"] = f"{event}_change_time"
            times[f"{event}_cancellation_timestamp_utc"] = f"{event}_cancellation_time"
            columns += path_columns(event, "changed", f"{event}_change_path")
            renamed |= {
                f"{event}_changed_platform": f"{event}_change_platform",
                f"{event}_planned_status": f"{event}_planned_status",
                f"{event}_changed_status": f"{event}_change_status",
            }
        else:
            renamed[f"{event}_transition"] = f"{event}_transition"
        columns += [F.col(src).alias(dst) for dst, src in renamed.items()]
        wings = F.col(f"{event}_wings")
        columns.append(
            F.when(wings.isNotNull(), F.size(F.split(wings, r"\|"))).alias(
                f"{event}_coupled_train_count"
            )
        )
    if is_change:
        columns += [
            "replaced_train_type",
            "replaced_train_number",
            "replaced_train_label_type",
            F.col("replaced_train_owner").alias("replaced_train_owner_code"),
            "replaced_train_filter_flags",
        ]
    messages = df.select(
        F.lit(message_type).alias("message_type"),
        F.col("id").alias("train_stop_id"),
        F.col("eva").alias("railway_station_number"),
        "station_name",
        F.col("xml_station_name").alias("station_name_native"),
        "train_type",
        "train_number",
        "train_label_type",
        F.col("train_owner").alias("train_owner_code"),
        "train_filter_flags",
        *german_times(times),
        *columns,
        sha_key(F.lit(message_type), *df.columns).alias("source_record_id"),
    )
    messages = add_semantic_provenance(messages, TRAINS, bronze_table, RID)
    messages = conform(messages, TRAIN_STOP_MESSAGE_COLUMNS)
    if is_change:
        for event in ("arrival", "departure"):
            messages = messages.withColumns(announced_values(event))
    else:
        for event in ("arrival", "departure"):
            lead_time = f"{event}_minutes_before_planned_time"
            messages = messages.withColumn(
                lead_time, announced_values(event)[lead_time]
            )
    return conform(messages, TRAIN_STOP_MESSAGE_COLUMNS)


# An equal row has the same snapshot day. A narrow pass over row hashes counts the
# rows and finds the days with repeats; only those days are deduplicated.
message_parts = []
source_messages = 0
for message_type in ("change", "plan"):
    table = f"{STOPS_BT}_{message_type}"
    bronze_messages = read_bronze(table)
    days = (
        bronze_messages.select(
            SNAPSHOT_DAY.alias("day"),
            F.xxhash64(*bronze_messages.columns).alias("row_hash"),
        )
        .groupBy("day", "row_hash")
        .agg(F.count(F.lit(1)).alias("rows"))
        .groupBy("day")
        .agg(F.sum("rows").alias("rows"), F.max("rows").alias("most"))
        .collect()
    )
    source_messages += sum(day["rows"] for day in days)
    repeat_days = [day["day"] for day in days if day["most"] > 1]
    print(f"{table}: {len(repeat_days)} of {len(days)} days with repeated rows")
    has_repeats = SNAPSHOT_DAY.isin(repeat_days) if repeat_days else F.lit(False)
    single = message_frame(bronze_messages.filter(~has_repeats), table, message_type)
    repeated = message_frame(bronze_messages.filter(has_repeats), table, message_type)
    message_parts += [single, repeated.dropDuplicates(["source_record_id"])]
messages = reduce(lambda a, b: a.unionByName(b), message_parts)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- train_stop_message
write_inspect_export(
    messages,
    "train_stop_message",
    source=TRAINS,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    writer=write_semantic,
    skip_distinct=all_but(
        TRAIN_STOP_MESSAGE_COLUMNS,
        "message_type",
        "train_type",
        "arrival_changed_status",
        "departure_changed_status",
    ),
    extra_checks={
        "source_messages": source_messages,
        "exact_repeats_removed": lambda t: source_messages - t.count(),
    },
)

# COMMAND ----------

# DBTITLE 1,Transform -- freight statistics of the rail, port and indicator series


def raw(field):
    """A field of the source record that has no column in Bronze."""
    return F.get_json_object("raw_record", f"$.{field}")


def metric_rows(table, dimensions, metrics):
    """One row per metric with a value. `dimensions` is Silver column -> Column,
    `metrics` is a list of (metric, value Column, unit)."""
    df = read_bronze(f"freight_rail_{table}")
    df = with_record_id(df, *[c for c in df.columns if c != "ingested_at"])
    values = F.array(
        *[
            F.struct(
                (F.lit(metric) if isinstance(metric, str) else metric).alias("metric"),
                value.cast("double").alias("value"),
                (F.lit(unit) if isinstance(unit, str) else unit).alias("unit"),
            )
            for metric, value, unit in metrics
        ]
    )
    rows = df.select(
        *[
            column.alias(name)
            for name, column in {
                "series": F.lit(table),
                "period_date": F.col("snapshot_date"),
                **dimensions,
            }.items()
        ],
        F.col("source_record_id").alias("_record"),
        F.inline(values),
    ).filter(F.col("value").isNotNull())
    rows = rows.withColumn("source_record_id", sha_key("_record", "metric"))
    return conform(
        add_semantic_provenance(rows, FREIGHT, f"freight_rail_{table}", RID),
        FREIGHT_STATISTIC_COLUMNS,
    )


def single_metric(name):
    """The metric column of a series that names its metric in the row."""
    return [(F.col(name), F.col("value"), F.col("units"))]


year, week = F.col("year"), F.col("week_number")
freight_parts = [
    metric_rows(
        "aar_weekly_traffic",
        {
            "year": year,
            "week_number": week,
            "region": F.col("region"),
            "segment": F.col("category"),
        },
        [
            ("weekly_carloads", F.col("this_week_cars"), "carloads"),
            ("weekly_change_on_previous_year", F.col("this_week_yoy_pct"), "percent"),
            ("year_to_date_carloads", F.col("ytd_cars"), "carloads"),
            (
                "year_to_date_average_weekly_carloads",
                F.col("ytd_avg_week_cars"),
                "carloads",
            ),
            ("year_to_date_change_on_previous_year", F.col("ytd_yoy_pct"), "percent"),
        ],
    ),
    metric_rows(
        "fmc_containerized",
        {
            "year": year,
            "quarter": F.col("quarter"),
            "entity_type": F.col("entity_type"),
            "entity_name": F.col("entity_name"),
        },
        [
            ("laden_export_containers", F.col("laden_export_teu"), "teu"),
            ("empty_export_containers", F.col("empty_export_teu"), "teu"),
            ("laden_import_containers", F.col("laden_import_teu"), "teu"),
            ("empty_import_containers", F.col("empty_import_teu"), "teu"),
            ("export_weight", F.col("export_tonnage"), "tons"),
            ("import_weight", F.col("import_tonnage"), "tons"),
        ],
    ),
    metric_rows(
        "freight_indicators",
        {
            "year": raw("year"),
            "segment": F.col("measure1"),
            "sub_segment": F.col("measure2"),
            "source_record_label": raw("measure1_description"),
            "underlying_source": F.col("underlying_source"),
        },
        single_metric("indicator"),
    ),
    metric_rows(
        "rail_carloadings",
        {
            "year": raw("year"),
            "month": raw("month"),
            "week_number": raw("week"),
            "railroad_code": F.col("railroad"),
            "commodity": F.col("commodity"),
            "traffic_type": F.col("traffic_type"),
            "state_code": raw("state"),
            "origin": F.col("origin_region"),
            "destination": F.col("destination_region"),
        },
        [
            ("carloads", F.col("carloads"), "carloads"),
            (
                "dedicated_or_shuttle_train_carloads",
                raw("dedicated_or_shuttle"),
                "carloads",
            ),
            ("other_train_carloads", raw("other"), "carloads"),
        ],
    ),
    metric_rows(
        "rail_eurostat_freight",
        {
            "year": F.substring("period", 1, 4),
            "country_code": F.col("country_code"),
            "country_name": F.col("country_name"),
        },
        [(F.col("metric"), F.col("value"), F.col("unit"))],
    ),
    metric_rows(
        "rail_service_metrics",
        {
            "year": raw("year"),
            "month": raw("month"),
            "railroad_code": F.col("railroad"),
            "region": F.col("region"),
            "segment": F.col("segment"),
            "sub_segment": raw("subvariable"),
        },
        [
            (
                F.col("metric_name"),
                F.col("metric_value"),
                F.nullif(F.col("unit"), F.lit("unknown")),
            )
        ],
    ),
]

# COMMAND ----------

# DBTITLE 1,Transform -- freight statistics of the grain, tariff and border series
is_vessel_rate = F.col("series") == "vessel_rates"
grain_dimensions = {
    "series": F.concat(F.lit("grain_transport."), F.col("series")),
    "year": year,
    "quarter": F.right("quarter", F.lit(1)),
    "month": F.month("snapshot_date"),
    "week_number": week,
    "location": F.when(~is_vessel_rate, F.col("location")),
    "region": raw("region"),
    "state_code": raw("state"),
    "origin": F.col("origin"),
    "destination": F.col("destination"),
    "commodity": F.col("commodity"),
    "grain_class": raw("class"),
    "grain_subclass": raw("subclass"),
    "grain_grade": raw("grade"),
    "container_type": F.col("container_type"),
    "carrier_name": raw("carrier_name"),
    "carrier_type": raw("type_carrier_text"),
    "shipment_type": raw("type_shipm"),
    "field_office": raw("field_office"),
    "inspection_region": raw("fgis_reg"),
    "marketing_region": raw("ams_reg"),
    "distance_miles": F.nullif(
        F.regexp_extract(raw("distance"), r"^([\d.]+)", 1), F.lit("")
    ),
}
freight_parts += [
    metric_rows(
        "grain_transport",
        grain_dimensions,
        [
            (
                F.when(
                    is_vessel_rate, F.lit("gulf_minus_pacific_northwest_rate")
                ).otherwise(F.col("metric")),
                F.col("value"),
                F.col("units"),
            ),
            ("gulf_to_japan_rate", raw("gulf_to_japan"), F.col("units")),
            ("pacific_northwest_to_japan_rate", raw("pnw_to_japan"), F.col("units")),
        ],
    ),
    metric_rows(
        "rail_tariff_rates",
        {
            "year": raw("year"),
            "month": raw("month"),
            "railroad_code": F.col("railroad"),
            "commodity": F.col("commodity"),
            "origin": raw("origin_city"),
            "origin_state_code": raw("origin_state"),
            "destination": raw("destination_city"),
            "destination_state_code": raw("destination_state"),
            "train_type": F.col("movement_type"),
            "distance_miles": raw("mileage"),
        },
        [
            ("tariff_rate_per_car", raw("tariff_car"), "usd_per_car"),
            ("tariff_rate_per_metric_ton", raw("tariff_mt"), "usd_per_metric_ton"),
            ("tariff_rate_per_bushel", raw("tariff_bushel"), "usd_per_bushel"),
            ("fuel_surcharge_per_mile", raw("fsc_mile"), "usd_per_car_mile"),
            ("fuel_surcharge_per_car", raw("fsc_car"), "usd_per_car"),
            ("total_rate_per_car", raw("tariffplusfsc_car"), "usd_per_car"),
            (
                "total_rate_per_metric_ton",
                raw("tariffplusfsc_mt"),
                "usd_per_metric_ton",
            ),
            ("total_rate_per_bushel", raw("tariffplusfsc_bushel"), "usd_per_bushel"),
        ],
    ),
]
BORDER_DIMENSIONS = {
    "year": year,
    "month": F.col("month"),
    "country_code": F.col("country"),
    "state_code": F.col("us_state"),
    "transport_mode": F.col("mode"),
    "transport_mode_code": F.col("disagg_mode"),
    "district_port_code": F.col("district_port"),
    "canadian_province_code": F.col("canada_province"),
    "mexican_state_code": F.col("mexico_state"),
    "distribution_code": F.col("distribution_flag"),
    "freight_charges_usd": F.col("freight_charges_usd"),
    "ship_weight_kg": F.col("ship_weight_kg"),
    "source_file": F.col("source_file"),
}
border_value = [("trade_value", F.col("value_usd"), "usd")]
freight_parts += [
    metric_rows(
        "transborder_freight",
        {
            **BORDER_DIMENSIONS,
            "trade_direction": F.col("trade_type"),
            "commodity_code": F.col("commodity_2digit"),
            "is_containerized": F.col("containerized"),
        },
        border_value,
    ),
    metric_rows(
        "transborder_legacy_1993_2006",
        {
            **BORDER_DIMENSIONS,
            "country_code": F.coalesce("country", "partner"),
            "trade_direction": F.col("direction"),
            "commodity_code": F.col("commodity_code"),
            "freight_charges_usd": F.col("freight_usd"),
            "import_charges_usd": F.col("charges_usd"),
            "ship_weight_kg": F.col("ship_weight"),
            "aggregated_record_count": F.col("aggregate_count"),
            "tariff_treatment_code": F.col("ntar"),
            "container_code": F.col("contcode"),
            "mexican_region_code": F.col("mexregion"),
            "united_states_region_code": F.col("usregion"),
            "district_group_code": F.col("distgroup"),
            "table_emphasis": F.col("emphasis"),
            "source_table": F.col("source_table"),
            "is_revision": F.col("revision"),
            "is_supplement": F.col("supplement"),
        },
        border_value,
    ),
]
freight = reduce(lambda a, b: a.unionByName(b), freight_parts)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- freight_statistic
written_freight = write_inspect_export(
    freight,
    "freight_statistic",
    source=FREIGHT,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["source_record_id"],
    writer=write_semantic,
    skip_distinct=all_but(
        FREIGHT_STATISTIC_COLUMNS,
        "series",
        "metric",
        "unit",
        "year",
        "country_code",
        "commodity",
        "transport_mode",
        "source_dataset",
    ),
    strict=True,
    extra_checks={
        "rows_by_series": lambda t: {
            r["series"]: r["count"] for r in t.groupBy("series").count().collect()
        }
    },
)

# COMMAND ----------

# DBTITLE 1,Transform -- rail_waybill_sample (sampled shipments, codes and their labels)
WAYBILL_BT = "freight_rail_waybill_shipments"
WAYBILL_CODES = load_yaml("src/schemas/reference/rail_waybill_codes.yml")


def waybill_label(code, code_list):
    """The label of a code; leading zeros of the code do not count."""
    labels = {key.lstrip("0") or "0": label for key, label in code_list.items()}
    text = F.regexp_replace(F.trim(code.cast("string")), r"^0+(?=.)", "")
    return lit_map(labels)[text]


waybill_bronze = read_bronze(WAYBILL_BT)
waybills = with_record_id(
    waybill_bronze, *[c for c in waybill_bronze.columns if c != "ingested_at"]
).select(
    *[F.col(src).alias(dst) for src, (dst, _) in WAYBILL_COLUMNS.items()],
    "source_record_id",
)
commodities = spark.createDataFrame(
    list(WAYBILL_CODES["commodity"].items()),
    "commodity_code string, commodity string",
)
services = WAYBILL_CODES["trailer_container_service"]
SERVICE_POSITIONS = {"termination_service": 1, "origination_service": 2}
waybills = waybills.join(
    F.broadcast(commodities), "commodity_code", "left"
).withColumns(
    {
        **{
            name: waybill_label(
                F.col(code).cast(dict(WAYBILL_COLUMNS.values())[code]),
                WAYBILL_CODES[code_list],
            )
            for name, (code, code_list) in WAYBILL_LABELS.items()
            if name != "commodity"
        },
        "commodity_group": lit_map(WAYBILL_CODES["commodity_group"])[
            F.left("commodity_code", F.lit(2))
        ],
        **{
            name: lit_map(services)[
                F.regexp_extract(
                    "trailer_container_service_code", r"^(\S)\s*(\S)$", position
                )
            ]
            for name, position in SERVICE_POSITIONS.items()
        },
        "revenue_per_ton_usd": share(
            number("freight_revenue_usd"), number("billed_tons")
        ),
        "revenue_per_carload_usd": share(
            number("freight_revenue_usd"), number("carload_count")
        ),
    }
)
waybills = conform(
    add_semantic_provenance(waybills, FREIGHT, WAYBILL_BT, RID),
    RAIL_WAYBILL_SAMPLE_COLUMNS,
)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- rail_waybill_sample
write_inspect_export(
    waybills,
    "rail_waybill_sample",
    source=FREIGHT,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["source_record_id"],
    writer=write_semantic,
    skip_distinct=frozenset({"source_record_id"}),
    strict=True,
    expected_rows=waybill_bronze.count(),
)

# COMMAND ----------

# DBTITLE 1,Transform -- rail_incident (accidents and crossing collisions)
INCIDENT_BT = "freight_rail_rail_safety_incidents"
incident_bronze = read_bronze(INCIDENT_BT)
incidents = within_group_ordinal(
    incident_bronze, ["incident_type", "external_id"], ["raw_record"]
).withColumn("_raw", F.from_json("raw_record", "map<string,string>"))
is_crossing = F.col("incident_type") == "highway_rail_crossing"


def incident_text(accident_key, crossing_key):
    """The source text of a field: the two record types name it differently."""
    accident = F.col("_raw")[accident_key] if accident_key else F.lit(None)
    crossing = F.col("_raw")[crossing_key] if crossing_key else F.lit(None)
    value = F.when(is_crossing, crossing).otherwise(accident)
    return F.nullif(F.trim(value), F.lit(""))


def incident_number(name, accident_key, crossing_key):
    """A field as a number, registered for the rejected-values check."""
    source_text = incident_text(accident_key, crossing_key)
    is_number = source_text.rlike(r"^-?\d+(\.\d+)?$")
    value = F.when(is_number, source_text).cast("double")
    register_lenient(f"{INCIDENT_BT}.{name}", incidents, source_text, value)
    return value


def minutes_on_duty(role):
    """Hours and minutes on duty of a crew role as minutes."""
    hours = incident_number(f"{role} hours", f"hours{role}onduty", None)
    minutes = incident_number(f"{role} minutes", f"minutes{role}onduty", None)
    return F.when(
        F.coalesce(hours, minutes).isNotNull(),
        F.coalesce(hours, F.lit(0)) * 60 + F.coalesce(minutes, F.lit(0)),
    )


incident_fields = []
for name, (kind, accident_key, crossing_key) in RAIL_INCIDENT_FIELDS.items():
    if kind == "string":
        value = incident_text(accident_key, crossing_key)
    else:
        value = incident_number(name, accident_key, crossing_key)
    # the source writes 0 for a driver age that is not known
    if name == "driver_age":
        value = F.nullif(value, F.lit(0.0))
    incident_fields.append(value.alias(name))
incidents = incidents.select(
    "incident_type",
    F.col("external_id").alias("incident_id"),
    F.col("_source_id_ordinal").alias("incident_ordinal"),
    "incident_date",
    "railroad_code",
    "railroad_name",
    F.col("state").alias("state_name"),
    F.col("county").alias("county_name"),
    F.col("category").alias("incident_category"),
    "total_killed",
    "total_injured",
    "damage_cost_usd",
    "latitude",
    "longitude",
    *incident_fields,
    minutes_on_duty("engineers").alias("engineer_minutes_on_duty"),
    minutes_on_duty("conductors").alias("conductor_minutes_on_duty"),
    "narrative",
    sha_key("incident_type", "external_id", "_source_id_ordinal").alias(
        "source_record_id"
    ),
)
# `h:mm AM/PM`; another form has no certain hour
CLOCK = r"^(\d{1,2}):\d{2} (AM|PM)$"
clock_hour = F.nullif(F.regexp_extract("local_time_native", CLOCK, 1), F.lit(""))
afternoon = F.regexp_extract("local_time_native", CLOCK, 2) == "PM"
is_passenger_train = flag(
    F.col("equipment_type").rlike("(?i)passenger|commuter|[ed]mu")
)
freight_limits, passenger_limits = (
    lit_map({c: s[i] for c, s in TRACK_CLASS_SPEEDS.items() if s[i] is not None})
    for i in (0, 1)
)
track_class = F.upper("track_class")
speed_limit = F.when(is_passenger_train, passenger_limits[track_class]).otherwise(
    freight_limits[track_class]
)
incidents = incidents.withColumns(
    {
        "incident_hour": clock_hour.cast("int") % 12
        + F.when(afternoon, 12).otherwise(0),
        "severity_class": F.when(F.col("total_killed") > 0, "fatal")
        .when(F.col("total_injured") > 0, "injury")
        .when(
            F.col("total_killed").isNotNull() & F.col("total_injured").isNotNull(),
            "no_casualty",
        ),
        "derailed_car_count": (
            F.col("derailed_loaded_freight_cars")
            + F.col("derailed_loaded_passenger_cars")
            + F.col("derailed_empty_freight_cars")
            + F.col("derailed_empty_passenger_cars")
            + F.col("derailed_cabooses")
        ),
        "train_speed_is_above_track_limit": (
            F.col("train_speed_miles_per_hour") > speed_limit
        ),
    }
)
incidents = conform(
    add_semantic_provenance(incidents, FREIGHT, INCIDENT_BT, RID),
    RAIL_INCIDENT_COLUMNS,
)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- rail_incident
write_inspect_export(
    incidents,
    "rail_incident",
    source=FREIGHT,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["incident_type", "incident_id", "incident_ordinal"],
    writer=write_semantic,
    skip_distinct=frozenset({"narrative"}),
    strict=True,
    expected_rows=incident_bronze.count(),
)

# COMMAND ----------

# DBTITLE 1,Transform -- motor_carrier and company_relation
CARRIER_BT = "freight_rail_motor_carrier_census"
RELATION_BT = "supply_chain_relations"
carrier_bronze = read_bronze(CARRIER_BT)
carriers = carrier_bronze.select(
    F.col("dot_number").alias("carrier_number"),
    "snapshot_date",
    F.col("carrier_operation").alias("operation_code"),
    lit_map(CARRIER_OPERATIONS)[F.col("carrier_operation")].alias("operation"),
    F.col("state").alias("state_code"),
    F.col("power_units").alias("power_unit_count"),
    "driver_count",
    F.col("mileage").alias("annual_mileage"),
    "mileage_year",
    F.col("dot_number").alias("source_record_id"),
)
carriers = conform(
    add_semantic_provenance(carriers, FREIGHT, CARRIER_BT, RID), MOTOR_CARRIER_COLUMNS
)
relation_bronze = read_bronze(RELATION_BT)
relations = relation_bronze.select(
    F.to_date("snapshot").alias("snapshot_date"),
    F.col("source_cik").alias("company_register_id"),
    F.col("source_ticker").alias("company_ticker"),
    F.col("source_name").alias("company_name"),
    "relation_type",
    F.col("related_name").alias("related_company_name"),
    F.col("related_ticker").alias("related_company_ticker"),
    F.to_date("filing_date").alias("filing_date"),
    F.col("filing_accession").alias("filing_accession_number"),
    F.col("collected_at").cast("timestamp").alias("collected_timestamp_utc"),
    sha_key(
        "snapshot", "source_cik", "relation_type", "related_name", "filing_accession"
    ).alias("source_record_id"),
)
relations = conform(
    add_semantic_provenance(relations, RELATIONS, RELATION_BT, RID),
    COMPANY_RELATION_COLUMNS,
)

# COMMAND ----------

# DBTITLE 1,Write, inspect and export -- motor_carrier and company_relation
written_carriers = write_inspect_export(
    carriers,
    "motor_carrier",
    source=FREIGHT,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["carrier_number"],
    writer=write_semantic,
    strict=True,
    expected_rows=carrier_bronze.count(),
)
write_inspect_export(
    relations,
    "company_relation",
    source=RELATIONS,
    component=COMPONENT,
    rid=RID,
    findings=FINDINGS,
    key_cols=["source_record_id"],
    writer=write_semantic,
    strict=True,
    expected_rows=relation_bronze.count(),
)

# COMMAND ----------

# DBTITLE 1,Check and export -- rejected values of the lenient reads
export_rejected_values(FINDINGS, COMPONENT)

# COMMAND ----------

# DBTITLE 1,Check -- parents, decoded texts, coordinates and times
_no_order = written_details.join(written_orders, "order_id", "left_anti").count()
report("every order detail has its order", _no_order == 0, f"without {_no_order}")
for name, frame, column in (
    ("road_segment", written_roads, "city"),
    ("parcel_task", written_tasks, "city"),
    ("motor_carrier", written_carriers, "operation"),
):
    _missing = frame.filter(F.col(column).isNull()).count()
    report(f"{name} {column} is decoded", _missing == 0, f"without {_missing}")
for name, frame, latitude, longitude in (
    ("logistics_place", written_places, "latitude", "longitude"),
    ("road_segment", written_roads, "start_latitude", "start_longitude"),
    ("parcel_task", written_tasks, "task_latitude", "task_longitude"),
):
    _outside = frame.filter((F.abs(latitude) > 90) | (F.abs(longitude) > 180)).count()
    report(f"{name} coordinates are degrees", _outside == 0, f"outside {_outside}")
_stop_times = written_stops.agg(
    F.count(F.when(F.col("event_timestamp_utc").isNull(), 1)).alias("empty"),
    F.min("local_date").alias("first_day"),
    F.max("local_date").alias("last_day"),
).first()
report(
    "every train stop has a time",
    _stop_times["empty"] == 0,
    f"without {_stop_times['empty']}, {_stop_times['first_day']} to "
    f"{_stop_times['last_day']}",
)
_series = written_freight.select("source_dataset").distinct().count()
report(
    "freight_statistic holds every source table",
    _series == len(freight_parts),
    f"{_series} of {len(freight_parts)}",
)
write_silver_findings(
    FINDINGS,
    f"{COMPONENT.split('/')[-1]}__validation",
    "logistics validation",
    checks_blocks(),
)
stop_log_batch()
stop_on_failed_checks()
