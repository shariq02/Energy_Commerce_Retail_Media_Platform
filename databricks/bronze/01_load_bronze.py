# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # BRONZE LOAD
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** December 2026
# MAGIC
# MAGIC **Purpose:** load the staged files of every source from the landing Volume into
# MAGIC the Bronze Volume as zstd Parquet folders (`<ecosystem>/<table>/<part>/`), run the
# MAGIC standard gate on each folder (row count against the source, date range, null rate
# MAGIC per column, duplicate rows), write the findings, and remove the landing files of a
# MAGIC source whose folders all passed. One source folder in the landing Volume is one
# MAGIC run. A file adds its rows, or replaces the rows of the file of the same name;
# MAGIC other rows stay, so a repeat run adds nothing twice.
# MAGIC
# MAGIC `GATE_ONLY = True` loads nothing: it runs the standard gate over the stored
# MAGIC tables (of `RUN_SOURCES`, or all) and writes their findings sections again.

# COMMAND ----------

# DBTITLE 1,Common library
# MAGIC %run ../_common

# COMMAND ----------

# DBTITLE 1,Imports
import json
import os
import re
from functools import reduce

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Configuration
RUN_SOURCES = []  # empty = every source with a file in the landing Volume
GATE_ONLY = False  # True: no load, the gate runs over the stored tables
PART = None  # a label: write each table only as this part (a split source, a later run)
FINDINGS = "src/findings/bronze_findings/bronze_load.md"
COMPONENT = "bronze/01_load_bronze"
RID = stage_run_id("bronze")

CSV_OPTIONS = {
    "header": "true",
    "inferSchema": "false",
    "enforceSchema": "false",  # verify every file's header, fail loud on a mismatch
    "multiLine": "false",  # keep the CSV splittable
    "mode": "FAILFAST",  # a row with the wrong field count stops the run
}
CSV_EXTENSIONS = r"csv|csv\.gz|txt"
STAGED_CSV = {"quote": '"', "escape": '"'}  # the staged CSV doubles a quote

# COMMAND ----------

# DBTITLE 1,Sources -- energy and commerce
DWD_DATASETS = [
    "air_temperature",
    "cloudiness",
    "moisture",
    "precipitation",
    "pressure",
    "sun",
    "wind",
    "dew_point",
    "soil_temperature",
    "visibility",
    "cloud_type",
    "wind_synop",
    "extreme_wind",
    "weather_phenomena",
    "solar",
    "station_geography",
    "station_name_history",
    "device_instrument",
    "parameter_unit",
    "missing_value_periods",
]

MASTR_DATASETS = [
    "einheiten_wind",
    "einheiten_biomasse",
    "einheiten_wasser",
    "einheiten_verbrennung",
    "einheiten_kernkraft",
    "einheiten_geothermie_gsgk",
    "anlagen_eeg_wind",
    "anlagen_eeg_biomasse",
    "anlagen_eeg_wasser",
    "anlagen_eeg_geothermie_gsgk",
    "anlagen_kwk",
    "marktakteure",
    "marktakteure_und_rollen",
    "netzanschlusspunkte",
    "netze",
    "lokationen",
    "bilanzierungsgebiete",
    "einheiten_genehmigung",
    "geloeschte_deaktivierte_einheiten",
    "geloeschte_deaktivierte_marktakteure",
    "einheiten_aenderung_netzbetreiberzuordnungen",
    "ertuechtigungen",
    "katalogkategorien",
    "katalogwerte",
    "einheiten_solar",
    "anlagen_eeg_solar",
    "einheiten_stromspeicher",
    "anlagen_eeg_speicher",
    "anlagen_stromspeicher",
    "einheiten_gaserzeuger",
    "einheiten_gasspeicher",
    "anlagen_gasspeicher",
    "einheiten_gasverbraucher",
]
# Four small code lists with the same Id / Wert shape share one table.
MASTR_CODE_LISTS = [
    "einheitentypen",
    "lokationstypen",
    "marktfunktionen",
    "marktrollen",
]

# source folder in the landing Volume ->
#   ecosystem: the folder of the Bronze Volume
#   datasets: (file dataset name, Bronze table, value for the discriminator column)
#   discriminator: column added first when several datasets share one table
#   renames: source column names that Delta rejects, per dataset
#   options, per_file, format: how the files are read (csv, json or parquet)
#   nanoseconds_as_long: Parquet nanosecond timestamps (Spark cannot read the type)
#     are read as the raw integer
#   part_column: a column whose values each get a part folder of the table
#   keep_parts: part folders that stay as they are when they exist
#   optional_prefix: the file name may omit `<source>_` (the first energy sources)
ENERGY_COMMERCE_SOURCES = {
    "dwd": {
        "ecosystem": "energy",
        "optional_prefix": True,
        "datasets": [(d, f"dwd_{d}", None) for d in DWD_DATASETS],
        "renames": {
            "device_instrument": {
                "Geo. Laenge [Grad]": "geo_longitude_deg",
                "Geo. Breite [Grad]": "geo_latitude_deg",
                "Stationshoehe [m]": "station_elevation_m",
                "Geberhoehe ueber Grund [m]": "sensor_height_m",
                "Geraetetyp Name": "device_type_name",
            },
            "parameter_unit": {
                "Datenquelle (Strukturversion=SV)": "data_source",
            },
        },
    },
    "smard": {
        "ecosystem": "energy",
        "optional_prefix": True,
        "datasets": [
            ("energy_timeseries", "smard_energy_timeseries", None),
            ("balancing_energy", "smard_balancing_energy", None),
            ("commercial_exchanges", "smard_commercial_exchanges", None),
        ],
    },
    "energy_charts": {
        "ecosystem": "energy",
        "optional_prefix": True,
        "datasets": [("physical_flows", "energy_charts_physical_flows", None)],
    },
    "era5": {
        "ecosystem": "energy",
        "optional_prefix": True,
        "options": STAGED_CSV,
        "datasets": [
            ("wind_100m_daily", "era5_wind_100m_daily", None),
            ("city_daily", "era5_city_daily", None),
        ],
    },
    "entsoe_observatory": {
        "ecosystem": "energy",
        "optional_prefix": True,
        "datasets": [("zone_daily", "entsoe_observatory_zone_daily", None)],
    },
    "eurostat": {
        "ecosystem": "commerce",
        "optional_prefix": True,
        "datasets": [
            ("retail_trade", "eurostat_retail_trade", None),
            ("regional_population", "eurostat_regional_population", None),
            ("regional_gdp", "eurostat_regional_gdp", None),
        ],
    },
    "vg250": {
        "ecosystem": "energy",
        "optional_prefix": True,
        "datasets": [("municipality_point", "vg250_municipality_point", None)],
    },
    "honda_iot": {
        "ecosystem": "energy",
        "optional_prefix": True,
        "datasets": [
            (f"{kind}_{unit}", f"honda_iot_{kind}", unit.lower())
            for kind in ("electricity", "heating", "cooling")
            for unit in ("P", "W")
        ]
        + [("weather", "honda_iot_weather", None)],
        "discriminator": "measurement_type",
    },
    "rees46": {
        "ecosystem": "commerce",
        "optional_prefix": True,
        "datasets": [("events", "rees46_events", None)],
    },
    "mastr": {
        "ecosystem": "energy",
        "optional_prefix": True,
        "datasets": [(d, f"mastr_{d}", None) for d in MASTR_DATASETS]
        + [(d, "mastr_code_lookup", d) for d in MASTR_CODE_LISTS],
        "discriminator": "catalog_kind",
        # MaStR text fields hold line breaks, and the column order of a chunk can differ
        "options": {"multiLine": "true", "quote": '"', "escape": '"'},
        "per_file": True,
    },
    "power_plant_list": {
        "ecosystem": "energy",
        "optional_prefix": True,
        "datasets": [
            ("kraftwerksliste", "power_plant_list", None),
            ("zu_und_rueckbau", "power_plant_capacity_additions", None),
        ],
    },
    "redispatch": {
        "ecosystem": "energy",
        "optional_prefix": True,
        "datasets": [("redispatch_measures", "redispatch_measures", None)],
    },
    "ga4": {
        "ecosystem": "commerce",
        "optional_prefix": True,
        "datasets": [("events", "ga4_events", None)],
        "format": "json",
    },
    "hillstrom": {
        "ecosystem": "commerce",
        "options": STAGED_CSV,
        "datasets": [("email_campaign", "hillstrom_email_campaign", None)],
    },
    "asos_experiments": {
        "ecosystem": "commerce",
        "options": STAGED_CSV,
        "datasets": [
            ("experiment_results", "asos_experiments_experiment_results", None)
        ],
    },
}

# COMMAND ----------

# DBTITLE 1,Sources -- genomics
# source folder in data/staging -> datasets. One Bronze table per dataset, named
# <source>_<dataset> like its staged chunk files (a merge with `at_load` in
# bronze_merges.yml puts several datasets into one table).
GENOMICS_SOURCES = {
    "aact": [
        "browse_conditions",
        "browse_interventions",
        "conditions",
        "designs",
        "eligibilities",
        "interventions",
        "keywords",
        "outcome_analyses",
        "outcomes",
        "studies",
    ],
    "acmg": ["secondary_findings_genes"],
    "alphafold": ["residue_confidence"],
    "alphamissense": ["variant_scores"],
    "biogrid": ["interactions"],
    "blosum62": ["scores"],
    "cadd": ["scores"],
    "chembl": ["compounds", "uniprot_mapping"],
    "clingen": ["dosage_sensitivity", "gene_validity"],
    "clinvar": ["variant_position_grch37", "variant_summary", "variation_allele"],
    "clinvar_vs_benign": ["variants"],
    "collectri": ["regulons"],
    "cpic": ["pairs"],
    "dbvar": ["variants"],
    "ddinter": ["interactions"],
    "depmap": ["gene_effect", "models"],
    "encode": ["ccre_registry", "enhancer_gene_links"],
    "ensembl_compara": ["orthologues", "paralogues"],
    "faers": ["demo", "drug", "indi", "outc", "reac", "rpsr", "ther"],
    "fda": ["pgx_biomarkers"],
    "gencode": ["annotation"],
    "gene_ages": ["consensus"],
    "genome_sequence": ["chunk"],
    "gnomad": ["variants"],
    "gnomad_balanced": ["variants"],
    "gnomad_constraint": ["metrics"],
    "gnomad_mtdna": ["variants"],
    "gtex": ["gene_median_tpm"],
    "gtr": ["test_condition_gene"],
    "hpo": ["genes_to_phenotype", "phenotype_annotations", "terms", "term_relations"],
    "iedb": ["epitopes", "mhc_ligands"],
    "long_range_benchmark": [
        "causal_eqtl",
        "pathogenic_coding",
        "pathogenic_non_coding",
    ],
    "maps_embeddings": ["metadata"],
    "medgen": ["concepts", "relations"],
    "ncbi_gene": ["gene2refseq", "gene_info", "mim2gene_medgen"],
    "opentargets": [
        "association_by_datasource_direct",
        "association_overall_direct",
        "disease",
        "drug_mechanism_of_action",
        "drug_molecule",
        "evidence_gwas_credible_sets",
        "target",
    ],
    "pharmgkb": ["drugs", "genes", "relationships", "variants"],
    "proteingym": [
        "clinical_reference",
        "clinical_substitutions",
        "dms_reference",
        "dms_substitutions",
    ],
    "reactome": ["pathways", "pathway_mappings", "pathway_relations"],
    "refseq": ["annotation"],
    "spectralbio": ["variants"],
    "string": ["protein_aliases", "protein_info", "protein_links"],
    "tahoe": [
        "cell_line_metadata",
        "drug_metadata",
        "gene_metadata",
        "pseudobulk_differential_expression",
        "sample_metadata",
    ],
    "tcga": ["mc3_somatic_mutations", "site_codes"],
    "thousand_genomes": ["variants"],
    "ucsc_conservation": ["phastcons_100way", "phylop_100way"],
    "uniprot": ["entries", "features"],
}

# Datasets with a text value that spans lines; the others are read line by line.
MULTILINE_TABLES = {"hpo_terms", "opentargets_disease", "opentargets_drug_molecule"}

# ClinVar keeps one part folder per snapshot. The snapshots listed stay as they are
# when their folder exists; any other snapshot (the `current` one) is replaced.
CLINVAR_TABLE = "clinvar_variant_summary"
CLINVAR_KEPT_SNAPSHOTS = ["2026-10-26", "2026-01", "2025-01"]

# COMMAND ----------

# DBTITLE 1,Sources -- literature and logistics
OLIST_DATASETS = [
    "customers",
    "geolocation",
    "order_items",
    "order_payments",
    "order_reviews",
    "orders",
    "products",
    "sellers",
    "category_translation",
]

FREIGHT_RAIL_DATASETS = [
    "aar_weekly_traffic",
    "fmc_containerized",
    "freight_indicators",
    "grain_transport",
    "motor_carrier_census",
    "rail_carloadings",
    "rail_eurostat_freight",
    "rail_safety_incidents",
    "rail_service_metrics",
    "rail_tariff_rates",
    "transborder_freight",
    "transborder_legacy_1993_2006",
    "waybill_shipments",
]

# A Parquet file is staged as <source>_<dataset>_part_<part>__<number>.parquet; the
# part names its folder (a month, a station and month). A file without `_part_` is a
# whole table. `overlaps` lists (table, table it repeats): the gate reports both counts.
# A large table without a part may be several files ending in `__<number>`.
NEW_ECOSYSTEM_SOURCES = {
    "openalex": {
        "ecosystem": "literature",
        "datasets": [
            ("works", "openalex_works", None),
            ("topics", "openalex_topics", None),
        ],
        "part_column": "publication_year",
        "part_tables": ["openalex_works"],
        "options": {**STAGED_CSV, "multiLine": "true"},  # abstracts hold line breaks
    },
    "lade": {
        "ecosystem": "logistics",
        "options": STAGED_CSV,
        "datasets": [
            ("delivery", "lade_delivery", None),
            ("pickup", "lade_pickup", None),
            ("delivery_five_cities", "lade_delivery_five_cities", None),
            ("pickup_five_cities", "lade_pickup_five_cities", None),
            ("roads", "lade_roads", None),
            (
                "courier_detailed_trajectory",
                "lade_courier_detailed_trajectory",
                None,
            ),
        ],
        "part_column": "city",
        "part_tables": ["lade_delivery", "lade_pickup"],
        "overlaps": [
            ("lade_delivery_five_cities", "lade_delivery"),
            ("lade_pickup_five_cities", "lade_pickup"),
        ],
    },
    "olist": {
        "ecosystem": "logistics",
        "options": STAGED_CSV,
        "multiline": ["olist_order_reviews"],  # review comments hold line breaks
        "datasets": [(d, f"olist_{d}", None) for d in OLIST_DATASETS],
    },
    "deutsche_bahn": {
        "ecosystem": "logistics",
        "format": "parquet",
        "nanoseconds_as_long": True,
        "datasets": [
            ("monthly_processed_data", "deutsche_bahn_monthly_processed_data", None),
            (
                "monthly_processed_data_change",
                "deutsche_bahn_monthly_processed_data_change",
                None,
            ),
            (
                "monthly_processed_data_plan",
                "deutsche_bahn_monthly_processed_data_plan",
                None,
            ),
        ],
    },
    "db_stations": {
        "ecosystem": "logistics",
        "options": STAGED_CSV,
        "multiline": ["db_stations_stations"],  # texts hold line breaks
        "datasets": [("stations", "db_stations_stations", None)],
    },
    "ais_inland_vessels": {
        "ecosystem": "logistics",
        "format": "parquet",
        "datasets": [("windows", "ais_inland_vessels_windows", None)],
    },
    "freight_rail": {
        "ecosystem": "logistics",
        "format": "parquet",
        "datasets": [(d, f"freight_rail_{d}", None) for d in FREIGHT_RAIL_DATASETS],
    },
    "supply_chain": {
        "ecosystem": "logistics",
        "options": STAGED_CSV,
        "datasets": [("relations", "supply_chain_relations", None)],
        "part_column": "snapshot",
    },
    "inland_freight_hubs": {
        "ecosystem": "logistics",
        "options": STAGED_CSV,
        "datasets": [("hubs", "inland_freight_hubs_hubs", None)],
    },
}

# COMMAND ----------

# DBTITLE 1,Build the source table
GROUPS = load_groups("genomics_bronze")
# merged table -> discriminator column; such a table is one folder per value
MERGED_TABLES = {
    m["table"]: m["discriminator"] for m in load_merges() if m["discriminator"]
}
SOURCES = {**ENERGY_COMMERCE_SOURCES, **NEW_ECOSYSTEM_SOURCES}
TABLE_DISCRIMINATOR: dict[str, str | None] = {}

for _source, _spec in SOURCES.items():
    for _dataset, _table, _value in _spec["datasets"]:
        if _value is not None:
            TABLE_DISCRIMINATOR[_table] = _spec["discriminator"]

for _source, _datasets in GENOMICS_SOURCES.items():
    _members = []
    for _dataset in _datasets:
        _name = f"{_source}_{_dataset}"
        _table, _column, _value = GROUPS.get(_name, (_name, None, None))
        _members.append((_dataset, _table, _value))
        if _value is not None:
            TABLE_DISCRIMINATOR[_table] = _column
    SOURCES[_source] = {
        "ecosystem": "genomics",
        "datasets": _members,
        "columns": "strict",
        "union_missing": True,
        "options": {"quote": '"', "escape": '"'},  # the staged CSV doubles a quote
        "multiline": MULTILINE_TABLES,
    }
SOURCES["clinvar"].update(
    part_tables=[CLINVAR_TABLE],
    part_column="snapshot",
    keep_parts=CLINVAR_KEPT_SNAPSHOTS,
)

if RUN_SOURCES:
    unknown = [s for s in RUN_SOURCES if s not in SOURCES]
    if unknown:
        raise RuntimeError(f"not a Bronze source: {unknown}")
print(f"Sources: {len(SOURCES)}")

# COMMAND ----------

# DBTITLE 1,Helper -- field alignment checks
# A MaStR record starts with a MastrNummer. A row split by a line break leaves a
# text fragment in column 0, and a name column that reads as numbers means the
# fields moved.
MASTR_ID_PATTERN = r"^[A-Z]{2,4}[0-9]{6,}$"
MASTR_NAME_COLUMNS = {"marktakteure": ["MarktakteurNachname", "Firmenname"]}
MASTR_CODE_COLUMNS = {
    "marktakteure": ["Personenart", "MarktakteurAnrede", "Marktfunktion"]
}


def share(df, condition, present):
    row = df.agg(
        F.sum(present.cast("long")).alias("present"),
        F.sum(condition.cast("long")).alias("hit"),
    ).first()
    return row["present"], row["hit"]


def alignment_error(source: str, dataset: str, df) -> str | None:
    if source == "power_plant_list":
        unnamed = [c for c in df.columns if c.lower().startswith(("unnamed", "_c"))]
        if len(unnamed) > 0.2 * len(df.columns):
            return (
                f"{len(unnamed)} of {len(df.columns)} columns are unnamed: "
                "the header was not applied"
            )
    if source != "mastr":
        return None
    problems = []
    first = df.columns[0]
    if first.lower().endswith(("mastrnummer", "mastrnr")):
        text = F.trim(F.col(first).cast("string"))
        present = text.isNotNull() & (text != "")
        total, valid = share(df, present & text.rlike(MASTR_ID_PATTERN), present)
        if total and 1 - valid / total > 0.005:
            problems.append(
                f"{total - valid} of {total} values of {first!r} are no MastrNummer"
            )
    lower = {c.lower(): c for c in df.columns}
    for wanted in MASTR_NAME_COLUMNS.get(dataset, []):
        column = lower.get(wanted.lower())
        if column:
            text = F.col(column).cast("string")
            present = text.isNotNull() & (F.trim(text) != "")
            digits = F.regexp_replace(F.trim(text), r"[\d.,\-]", "").eqNullSafe("")
            total, numeric = share(df, present & digits, present)
            if total and numeric / total > 0.3:
                problems.append(
                    f"name column {column!r} is {numeric / total:.0%} numeric"
                )
    for wanted in MASTR_CODE_COLUMNS.get(dataset, []):
        column = lower.get(wanted.lower())
        if column:
            longest = df.agg(F.max(F.length(F.col(column).cast("string")))).first()[0]
            if longest and longest > 40:
                problems.append(
                    f"code column {column!r} has a {longest}-character value"
                )
    return "; ".join(problems) or None


# COMMAND ----------


# DBTITLE 1,Helper -- read one dataset
def clean_columns(columns: list[str]) -> list[str]:
    """Replace the characters Delta rejects in a column name with `_`.
    A name that is already clean is kept as it is."""
    cleaned = [
        re.sub(r"[^0-9A-Za-z_]+", "_", name).strip("_")
        if re.search(r"[^0-9A-Za-z_]", name)
        else name
        for name in columns
    ]
    lowered = [name.lower() for name in cleaned]
    if "" in cleaned or len(set(lowered)) != len(lowered):
        raise RuntimeError(f"column names collide after cleaning: {columns}")
    return cleaned


PARQUET_DDL = {
    "bool": "BOOLEAN",
    "int32": "INT",
    "int64": "BIGINT",
    "string": "STRING",
    "list<element: string>": "ARRAY<STRING>",
}


def nanosecond_schema(files: list[str]) -> str:
    """The Spark schema of Parquet files that hold nanosecond timestamps: each such
    column is BIGINT, the raw integer. A type without an entry stops the load."""
    columns: dict[str, str] = {}
    for path in files:
        for field in pq.read_schema(path.removeprefix("dbfs:")):
            nanos = pa.types.is_timestamp(field.type) and field.type.unit == "ns"
            kind = "BIGINT" if nanos else PARQUET_DDL.get(str(field.type))
            if kind is None:
                raise RuntimeError(f"{field.name}: no schema entry for {field.type}")
            if columns.setdefault(field.name, kind) != kind:
                raise RuntimeError(f"{field.name}: the files hold two types")
    return ", ".join(f"`{name}` {kind}" for name, kind in columns.items())


def read_dataset(source: str, dataset: str, files: list[str]):
    spec = SOURCES[source]
    kind = spec.get("format", "csv")
    if kind == "parquet":
        reader = spark.read.option("mergeSchema", "true")
        if spec.get("nanoseconds_as_long"):
            reader = reader.schema(nanosecond_schema(files))
        return with_file_name(reader.parquet(*files), "load_file")
    if kind == "json":
        df = with_file_name(
            spark.read.option("multiLine", "false").json(files), "load_file"
        )
        if "_corrupt_record" in df.columns:
            raise RuntimeError(f"{source}/{dataset}: malformed JSON records")
        return df
    options = {**CSV_OPTIONS, **spec.get("options", {})}
    if f"{source}_{dataset}" in spec.get("multiline", ()):
        options["multiLine"] = "true"

    def read(paths):
        reader = spark.read
        for key, value in options.items():
            reader = reader.option(key, value)
        return with_file_name(reader.csv(paths), "load_file")

    if spec.get("per_file"):
        frames = [read(path) for path in files]
        return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), frames)
    return read(files)


def prepare_frame(source: str, dataset: str, value, files: list[str]):
    spec = SOURCES[source]
    df = read_dataset(source, dataset, files)
    error = alignment_error(source, dataset, df)
    if error:
        raise RuntimeError(f"field alignment is wrong: {error}")
    if spec.get("columns") == "strict":
        df = df.toDF(*clean_columns(df.columns))
    else:
        for old, new in spec.get("renames", {}).get(dataset, {}).items():
            if old in df.columns:
                df = df.withColumnRenamed(old, new)
        df, _ = sanitize_columns(df)
    if value is not None:
        column = TABLE_DISCRIMINATOR.get(table_of(source, dataset))
        if column:
            columns = df.columns
            df = df.withColumn(column, F.lit(value)).select(column, *columns)
    return df


def table_of(source: str, dataset: str) -> str:
    return next(t for d, t, _ in SOURCES[source]["datasets"] if d == dataset)


# COMMAND ----------


# DBTITLE 1,Select the sources and map each dataset to its files
# A file counts when its name matches a dataset, in any folder of the landing root.
def file_pattern(source: str, dataset: str) -> re.Pattern:
    spec = SOURCES[source]
    prefix = r"(?:{}_)?" if spec.get("optional_prefix") else "{}_"
    prefix = prefix.format(re.escape(source))
    name = re.escape(dataset)
    kind = spec.get("format", "csv")
    if kind == "parquet":
        return re.compile(
            rf"^{prefix}{name}(?:_part_(?P<part>.+?))?(?:__\d+)?\.parquet$"
        )
    extension = "jsonl" if kind == "json" else CSV_EXTENSIONS
    chunk = r"(?:_chunk_\d{5}(?:_\d{12})?)?"  # a moving window adds its stamp
    return re.compile(rf"^{prefix}{name}{chunk}\.(?:{extension})$")


paths = landing_files()
seen = {p for p in paths if not p.endswith(".rows.json")}  # counts: no data

plan: dict[str, dict[str, list[str]]] = {}
for source in RUN_SOURCES or SOURCES:
    plan[source] = {}
    for dataset, _table, _value in SOURCES[source]["datasets"]:
        pattern = file_pattern(source, dataset)
        plan[source][dataset] = sorted(
            p for p in paths if pattern.match(p.rsplit("/", 1)[-1])
        )
selected = list(RUN_SOURCES) or [s for s in plan if any(plan[s].values())]
without_files = [s for s in selected if not any(plan[s].values())]
if GATE_ONLY:
    selected = []  # nothing is loaded and no landing file is removed
elif without_files:
    raise RuntimeError(f"FAIL  no file for {without_files} in {landing_root()}")
elif not selected:
    raise RuntimeError(f"FAIL  no Bronze file in {landing_root()}")
plan = {source: plan[source] for source in selected}
claim_files(plan, seen)
for source in selected:
    found = sum(1 for files in plan[source].values() if files)
    print(f"{source}: {found} of {len(plan[source])} datasets have files")

# COMMAND ----------


# DBTITLE 1,Helper -- write one table as folders
def part_files(
    source: str, dataset: str, files: list[str]
) -> dict[str | None, list[str]]:
    """The files of a Parquet dataset grouped by the part in their names."""
    pattern = file_pattern(source, dataset)
    grouped: dict[str | None, list[str]] = {}
    for path in files:
        part = pattern.match(path.rsplit("/", 1)[-1]).group("part")
        grouped.setdefault(part, []).append(path)
    return grouped


def union_frames(source: str, frames: list):
    """Union the datasets of one table; genomics datasets may lack a column."""
    missing_ok = SOURCES[source].get("union_missing", False)
    return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=missing_ok), frames)


def write_table(
    source: str, table: str, df, stale: frozenset = frozenset()
) -> list[tuple[str, int]]:
    """Write the frame into the folders of the table; return (folder, rows) pairs."""
    spec = SOURCES[source]
    ecosystem = spec["ecosystem"]
    column = None
    if spec.get("part_column") and table in spec.get("part_tables", [table]):
        column = spec["part_column"]
    elif table in MERGED_TABLES:  # a merged table is one folder per value
        column = MERGED_TABLES[table]
    if column:
        present = bronze_parts_of(table)
        # the earlier `current` rows of ClinVar must carry their tag
        untagged = "current" in present and CLINVAR_KEPT_SNAPSHOTS[0] not in present
        if table == CLINVAR_TABLE and untagged:
            raise RuntimeError(
                f"{table}: a `current` folder without {CLINVAR_KEPT_SNAPSHOTS[0]}; "
                "the export tags the earlier current rows"
            )
        df = df.withColumn("part_dir", F.col(column).cast("string"))
        kept = [p for p in spec.get("keep_parts", []) if p in present]
        if kept:
            print(f"KEEP  {table}: folders {kept} exist")
            df = df.filter(~F.col("part_dir").isin(kept))
    elif PART:
        df = df.withColumn("part_dir", F.lit(PART))
    rows = df.count()
    return write_bronze_files(df, ecosystem, table, rows, stale) if rows else []


def bronze_parts_of(table: str) -> set[str]:
    """The part folders a table has now (empty when it has no folder yet)."""
    if table not in bronze_tables():
        return set()
    return set(sub_folders(bronze_folder(bronze_ecosystem(table), table)))


# COMMAND ----------


# DBTITLE 1,Helper -- the staged counts of a table
def staged_counts(source: str, datasets: list[str]) -> dict[str, tuple[str, dict]]:
    """dataset -> (path, content) of its `<source>_<dataset>.rows.json`."""
    found = {}
    for dataset in datasets:
        name = f"{source}_{dataset}.rows.json"
        for path in paths:
            if path.rsplit("/", 1)[-1] == name:
                found[dataset] = (path, json.loads(dbutils.fs.head(path, 50_000_000)))
    return found


def check_counts(
    source: str, table: str, counts: dict, datasets: list[str]
) -> tuple[int | None, frozenset]:
    """(rows the upload must hold, loaded file names to remove). The rows are None
    when a dataset of the upload has no count file. Fail when a staged file is
    neither uploaded nor loaded before."""
    if any(dataset not in counts for dataset in datasets):
        return None, frozenset()
    spec = SOURCES[source]
    loaded = bronze_files(spec["ecosystem"], table)
    expected, stale = 0, set()
    for dataset in datasets:
        content = counts[dataset][1]
        listed = set(content["files"])
        uploaded = {p.rsplit("/", 1)[-1] for p in plan[source][dataset]}
        absent = sorted(listed - uploaded - set(loaded))
        if absent:
            raise RuntimeError(
                f"{len(absent)} staged file(s) are neither uploaded nor loaded, "
                f"for example {absent[0]}"
            )
        earlier = [f for name in sorted(listed - uploaded) for f in loaded[name]]
        expected += content["rows"]
        if earlier:
            expected -= read_bronze_folder(*earlier).count()
        if content.get("moving_window"):
            continue  # older files hold rows that the source no longer gives
        pattern = file_pattern(source, dataset)
        parquet = spec.get("format") == "parquet"
        tags = {pattern.match(n).group("part") for n in uploaded} if parquet else None
        for name in set(loaded) - listed:
            found = pattern.match(name)
            # a monthly part of a copied source stays unless it is uploaded again
            if found and (not parquet or found.group("part") in tags):
                stale.add(name)
    return expected, frozenset(stale)


def check_rows(expected: int | None, read: int) -> None:
    if expected is not None and read != expected:
        raise RuntimeError(f"{read} rows read, {expected} rows expected")


# COMMAND ----------

# DBTITLE 1,Load each Bronze table
load_results: list[dict] = []

for source in selected:
    spec = SOURCES[source]
    groups: dict[str, list[tuple[str, object]]] = {}
    for dataset, table, value in spec["datasets"]:
        groups.setdefault(table, []).append((dataset, value))
    for table, members in groups.items():
        files = [f for d, _ in members for f in plan[source][d]]
        missing = [d for d, _ in members if not plan[source][d]]
        if not files:  # a later run of a source holds only the files it adds
            print(f"SKIP  {table}: no file in the landing Volume")
            continue
        column = TABLE_DISCRIMINATOR.get(table)
        present = [d for d, _ in members if plan[source][d]]
        counts = staged_counts(source, present)
        result = {
            "source": source,
            "ecosystem": spec["ecosystem"],
            "table": table,
            "files": len(files),
            "rows": None,
            "folders": [],
            "validated": False,
            "error": None,
            "expected": {v for _, v in members if v is not None} if column else set(),
            "column": column,
            "paths": files + [path for path, _ in counts.values()],
        }
        if missing and table not in bronze_tables():  # the first load needs all
            result["error"] = f"no file for {missing}"
        else:
            try:
                expected, stale = check_counts(source, table, counts, present)
                if expected is None:
                    print(f"NOTE  {table}: no count file, rows not compared")
                if spec.get("format") == "parquet":
                    dataset = members[0][0]
                    grouped = part_files(source, dataset, files)
                    bare = grouped.pop(None, [])
                    batches = []  # all files with a part: one frame, one write
                    if grouped:
                        part_of = {
                            path.rsplit("/", 1)[-1]: part
                            for part, part_paths in grouped.items()
                            for path in part_paths
                        }
                        pairs = [F.lit(x) for item in part_of.items() for x in item]
                        part_column = F.create_map(*pairs)[F.col("load_file")]
                        with_part = [p for ps in grouped.values() for p in ps]
                        batches.append((sorted(with_part), part_column))
                    if bare:
                        batches.append((bare, F.lit(PART) if PART else None))
                    frames = []
                    for batch_paths, part_column in batches:
                        df = prepare_frame(source, dataset, None, batch_paths)
                        if part_column is not None:
                            df = df.withColumn("part_dir", part_column)
                        frames.append((df, df.count()))
                    check_rows(expected, sum(rows for _, rows in frames))
                    written = []
                    for df, rows in frames:
                        written += write_bronze_files(
                            df, spec["ecosystem"], table, rows, stale
                        )
                        print(f"OK    {table}: {rows} rows added")
                else:
                    frames = [
                        prepare_frame(source, d, v, plan[source][d])
                        for d, v in members
                        if plan[source][d]
                    ]
                    frame = union_frames(source, frames)
                    if expected is not None:
                        check_rows(expected, frame.count())
                    written = write_table(source, table, frame, stale)
                result["folders"] = written
                result["rows"] = sum(rows for _, rows in written)
                print(f"OK    {table}: {result['rows']} rows from {len(files)} file(s)")
            except Exception as exc:
                result["error"] = str(exc)
                print(f"FAIL  {table}: {exc}")
        load_results.append(result)

# COMMAND ----------

# DBTITLE 1,List the stored tables (GATE_ONLY)
if GATE_ONLY:
    wanted = {t for s in RUN_SOURCES for _, t, _ in SOURCES[s]["datasets"]}
    source_of = {t: s for s in SOURCES for _, t, _ in SOURCES[s]["datasets"]}
    for table, ecosystem in sorted(bronze_tables().items()):
        if wanted and table not in wanted:
            continue
        load_results.append(
            {
                "source": source_of.get(table, ecosystem),
                "ecosystem": ecosystem,
                "table": table,
                "files": 0,
                "rows": 0,
                "folders": [(bronze_folder(ecosystem, table), None)],
                "validated": False,
                "error": None,
                "expected": set(),
                "column": None,
                "paths": [],
            }
        )
    absent = sorted(wanted - {r["table"] for r in load_results})
    if absent or not load_results:
        raise RuntimeError(f"FAIL  no stored table for {absent or bronze_root()}")

# COMMAND ----------

# DBTITLE 1,Run the standard gate on each written folder
for result in load_results:
    if result["rows"] is None:
        continue
    result["gates"] = []
    error = None
    table_folder = bronze_folder(result["ecosystem"], result["table"])
    gated = result["folders"]
    if len(gated) > 1:  # many part folders: one gate over the table folder
        gated = [(table_folder, None)]
    for folder, rows in gated:
        gate = bronze_gate(folder, rows)
        result["gates"].append((folder, gate))
        print(f"GATE  {folder.removeprefix(bronze_root() + '/')}: {gate_line(gate)}")
        error = error or gate["error"]
    if GATE_ONLY:
        result["rows"] = result["gates"][0][1]["rows"]
    if not error and result["column"] and result["expected"]:
        found_values = {
            row[0]
            for row in read_bronze_folder(table_folder)
            .select(result["column"])
            .distinct()
            .collect()
        }
        if result["expected"] - found_values:
            missing_values = sorted(result["expected"] - found_values)
            error = f"{result['column']} lacks {missing_values}"
    result["error"] = error
    result["validated"] = error is None
    if error:
        print(f"FAIL  {result['table']}: {error}")

# COMMAND ----------

# DBTITLE 1,Write each gate result to the quality audit log
for result in load_results:
    audit(
        COMPONENT,
        result["source"],
        f"gate_rows:{result['table']}",
        result["rows"],
        status="PASS" if result["validated"] else "FAIL",
        error=result["error"],
        rid=RID,
        stage="bronze",
    )
flush_logs()

# COMMAND ----------

# DBTITLE 1,Compare tables that repeat another table
overlap_rows: list[tuple] = []
for source in dict.fromkeys(
    r["source"] for r in load_results if r["source"] in SOURCES
):
    for table, other in SOURCES[source].get("overlaps", []):
        counts = {}
        for name in (table, other):
            known = [r for r in load_results if r["table"] == name]
            if known and known[0]["validated"]:
                counts[name] = known[0]["rows"]
            elif name in bronze_tables():
                folder = bronze_folder(bronze_ecosystem(name), name)
                counts[name] = read_bronze_folder(folder).count()
        if len(counts) == 2:
            same = counts[table] == counts[other]
            overlap_rows.append((table, counts[table], other, counts[other], same))
            print(f"NOTE  {table} {counts[table]} rows, {other} {counts[other]} rows")

# COMMAND ----------

# DBTITLE 1,Write the findings
INTRO = (
    "One section per table: the standard gate over the whole folder. Null rates are "
    "listed for the columns that have an empty value; the other columns have none. "
    "A run replaces the sections of the tables it loads; the other sections stay."
)
findings_dir = os.path.join(repo_root(), os.path.dirname(FINDINGS))
findings_name = os.path.splitext(os.path.basename(FINDINGS))[0]
for result in load_results:
    for folder, gate in result.get("gates", []):
        lines = [
            f"- result: {'PASS' if not gate['error'] else gate['error']}",
            f"- rows: {gate['rows']:,}",
            f"- duplicate rows: {gate['duplicates']}",
        ]
        for column, (low, high) in gate["dates"].items():
            lines.append(f"- {column}: {low} to {high}")
        rates = {c: r for c, r in gate["nulls"].items() if r}
        lines.append(
            "- null rates: "
            + (", ".join(f"{c} {r:.4f}" for c, r in rates.items()) or "none")
        )
        name = folder.removeprefix(bronze_root() + "/")
        merge_findings_file(
            findings_dir,
            findings_name,
            name.replace("/", "_"),
            name,
            [("Gate", "\n".join(lines))],
            title="Bronze load",
            intro=INTRO,
            stamp=False,
            label="Findings written",
        )
if overlap_rows:
    lines = [
        f"- {a} {ra:,} rows; {b} {rb:,} rows; {'same rows' if same else 'different'}"
        for a, ra, b, rb, same in overlap_rows
    ]
    merge_findings_file(
        findings_dir,
        findings_name,
        "tables_that_repeat_another_table",
        "Tables that repeat another table",
        [("Rows", "\n".join(lines))],
        title="Bronze load",
        intro=INTRO,
        stamp=False,
        label="Findings written",
    )

# COMMAND ----------

# DBTITLE 1,Remove the files of every source that passed
for source in selected:
    results = [r for r in load_results if r["source"] == source]
    if results and all(r["validated"] for r in results):
        remove_loaded([p for r in results for p in r["paths"]])
        print(f"REMOVED    files of {source}")
    else:
        print(f"PRESERVED  files of {source} (a table did not pass)")

# COMMAND ----------

# DBTITLE 1,Summary
print_summary("BRONZE GATE" if GATE_ONLY else "BRONZE LOAD", load_results)
if not all(r["validated"] for r in load_results):
    raise RuntimeError("FAIL  at least one table did not load; see the lines above")
