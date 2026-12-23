# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # GOLD GENOMICS -- ENTITIES
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** November 2026
# MAGIC
# MAGIC **Purpose:** 20 `genomics_gold` tables: ten entity profiles (the entity rows
# MAGIC with every attribute of their type; somatic mutations are keyed by their Silver
# MAGIC record id), every relation row (`relation_record`), structural
# MAGIC variants (variant rows and variant x gene rows), somatic sites, the ClinVar
# MAGIC class changes in snapshot order and five typed tables that hold the many-side
# MAGIC Silver rows (`record_kind` names the Silver table of a row). The 20th table,
# MAGIC `entity_article_link`, holds the part of the Wikipedia corpus that ML needs: the
# MAGIC kept article whose title equals a gene, drug or disease name, its lead text and a
# MAGIC type check of the lead (a homonym fails it). It is read in place from
# MAGIC `knowledge.wikipedia_article`; its vectors stay in the `knowledge` schema.

# COMMAND ----------

# DBTITLE 1,Common library
# MAGIC %run ../../_common

# COMMAND ----------

# DBTITLE 1,Configuration
SOURCE = "genomics"
COMPONENT = "gold/genomics/02_entities"
RID = gold_run_id()
GATE = {"source": SOURCE, "component": COMPONENT, "rid": RID}
COMMON = {**GATE, "schema": GENOMICS_GOLD_SCHEMA}
# the Wikipedia link: a name of a gene, drug or disease that equals the title of a kept
# article is a link; the first 500 characters of the lead must hold a word of the type
ARTICLE_TABLE = f"{CATALOG}.knowledge.wikipedia_article"
LEAD_SECTION = "Lead"
TYPE_CHECK_CHARACTERS = 500
# entity type -> words of the lead of an article of that type (my choice)
TYPE_WORDS = {
    "gene": r"gene|protein|enzyme|receptor|transcription factor|encodes",
    "drug": (
        r"drug|medication|medicine|pharmaceutical|compound|antibiotic|inhibitor|"
        r"agonist|antagonist|vaccine|therapy"
    ),
    "disease": (
        r"disease|disorder|syndrome|condition|cancer|infection|illness|neoplasm|"
        r"tumou?r|deficiency"
    ),
}
# (entity type, profile table, key column, name column, match method)
LINK_NAMES = (
    ("gene", "gene_profile", "gene_key", "symbol", "symbol"),
    ("gene", "gene_profile", "gene_key", "full_name", "full_name"),
    ("drug", "drug_profile", "drug_key", "name", "name"),
    ("disease", "disease_profile", "disease_key", "name", "name"),
)
MASTER_TYPES = ("transcript", "protein", "disease", "drug")
# profile table -> (entity type, key, Silver table or None for entity_master, grain)
PROFILES = {
    **{f"{t}_profile": (t, f"{t}_key", None, [f"{t}_key"]) for t in MASTER_TYPES},
    "cell_line_profile": (
        "cell_line",
        "cell_line_key",
        "cell_line",
        ["cell_line_key", "source_record_id"],
    ),
    "genetic_test_profile": (
        "genetic_test",
        "test_key",
        "genetic_test",
        ["test_key", "source_record_id"],
    ),
    "clinical_trial_profile": (
        "clinical_trial",
        "nct_id",
        "clinical_trial",
        ["nct_id"],
    ),
    "epitope_profile": ("epitope", "epitope_id", "epitope", ["epitope_id"]),
    "tumor_sample_profile": (
        "tumor_sample",
        "sample_barcode",
        "tumor_sample",
        ["sample_barcode"],
    ),
    "somatic_mutation_profile": (
        "somatic_mutation",
        "source_record_id",
        "somatic_mutation",
        ["source_record_id"],
    ),
}
# Gold site column -> Silver `somatic_mutation` column (the parts of the site key)
SITE_PARTS = {
    "assembly": "assembly",
    "contig": "contig",
    "start_position": "start_position",
    "reference_allele": "reference_allele",
    "tumor_allele": "tumor_allele2",
}
CHANGE_COLUMNS = [
    "variant_key",
    "classification_type",
    "term",
    "clinical_significance_simple",
    "first_source_snapshot",
    "last_source_snapshot",
]
SNAPSHOT_DATES = load_yaml("src/schemas/mappings/genomics_rules.yml")[
    "clinvar_snapshot_dates"
]
# typed table -> Silver table -> the columns that make one row of it unique
SEQUENCE = ["quarter", "primary_id", "drug_sequence", "dose_record_number"]
RECORD = ["source_record_id"]
MANY_SIDE = {
    "gene_measurement": {
        "gene_dependency": RECORD,
        "gene_expression_median": ["gene_ensembl_id", "tissue_key"],
        "perturbation_expression": RECORD,
        "perturbation_sample": RECORD,
        "gene_disease_score_year": RECORD,
        "regulatory_element_gene_link": RECORD,
    },
    "protein_variant_record": {
        "protein_residue_score": RECORD,
        "protein_feature": RECORD,
        "protein_gene_link": RECORD,
        "variant_hgvs": RECORD,
        "variant_classification": RECORD,
        "variant_condition": RECORD,
        "variant_feature_overlap": RECORD,
    },
    "case_assay_record": {
        "faers_case": ["quarter", "primary_id"],
        "faers_case_drug": SEQUENCE,
        "faers_case_item": RECORD,
        "epitope_mhc_assay": ["assay_id"],
    },
    "clinical_trial_outcome_record": {
        "clinical_trial_outcome": ["outcome_id"],
        "clinical_trial_outcome_analysis": ["analysis_id"],
    },
    "entity_identity_record": {
        "entity_id_crosswalk": [
            "entity_type",
            "entity_key",
            "id_type",
            "id_value",
            "source_dataset",
            "source_field",
        ],
        "entity_name": RECORD,
        "entity_claim": RECORD,
        "entity_coordinate": RECORD,
        "ontology_relation": RECORD,
    },
}
TABLES = {}

# COMMAND ----------

# DBTITLE 1,Read Silver
attributes = read_silver("entity_derived_attribute")
master = read_silver("entity_master")
relation = read_silver("entity_relation")
substitution = from_silver(read_silver("amino_acid_substitution"))
classification = read_silver("variant_classification")
variant_labels = read_silver("variant").select(
    "variant_key", "assembly", "contig", "position", "end_position", "variant_type"
)
bases = {
    table: (
        master_rows(master, entity_type, key)
        if silver is None
        else from_silver(read_silver(silver))
    )
    for table, (entity_type, key, silver, _) in PROFILES.items()
}

# COMMAND ----------

# DBTITLE 1,Transform -- the ten entity profiles (somatic mutations with the amino acid change)
for table, (entity_type, key, _, grain) in PROFILES.items():
    profile = full_profile(bases[table], attributes, entity_type, key=key, **GATE)
    if table == "somatic_mutation_profile":
        profile = with_substitution(
            profile,
            substitution,
            "protein_reference_amino_acid",
            "protein_alternate_amino_acid",
        )
    TABLES[table] = (profile, grain)

# COMMAND ----------

# DBTITLE 1,Transform -- relation_record (every relation row, gene symbol, disease name)
names = {
    entity_type: master.filter(F.col("entity_type") == entity_type).select(
        F.col("entity_key").alias(f"{entity_type}_key"), F.col(column).alias(alias)
    )
    for entity_type, column, alias in (
        ("gene", "symbol", "gene_symbol"),
        ("disease", "name", "disease_name"),
    )
}
TABLES["relation_record"] = (
    add_provenance(
        drop_empty_columns(from_silver(relation))
        .join(names["gene"], "gene_key", "left")
        .join(names["disease"], "disease_key", "left"),
        SOURCE,
        RID,
        ecosystem="genomics",
    ),
    ["relation_kind", "source_record_id"],
)

# COMMAND ----------

# DBTITLE 1,Transform -- structural_variant_profile (variant rows, variant x gene rows)
variant_attributes = pivot_attributes(
    attributes,
    "variant",
    attribute_columns(attributes, "variant"),
    key="variant_key",
    rules=STRUCTURAL_RULES,
    **GATE,
)
variant_rows = add_provenance(
    join_profile(variant_labels, variant_attributes, "variant_key", "right"),
    SOURCE,
    RID,
    ecosystem="genomics",
).withColumn("record_kind", F.lit("variant"))
pair_rows = pivot_attributes(
    attributes,
    "structural_variant_gene",
    attribute_columns(attributes, "structural_variant_gene"),
    key="pair_key",
    **GATE,
)
pair_rows = add_provenance(
    pair_rows.withColumn("variant_key", F.substring_index("pair_key", "|", 1))
    .withColumn("overlapping_gene_key", F.substring_index("pair_key", "|", -1))
    .drop("pair_key")
    .join(variant_labels, "variant_key", "left")
    .withColumn("record_kind", F.lit("variant_gene")),
    SOURCE,
    RID,
    ecosystem="genomics",
)
TABLES["structural_variant_profile"] = (
    variant_rows.withColumn(
        "overlapping_gene_key", F.lit(None).cast("string")
    ).unionByName(pair_rows, allowMissingColumns=True),
    ["record_kind", "variant_key", "overlapping_gene_key"],
)

# COMMAND ----------

# DBTITLE 1,Transform -- somatic_site_profile (site attributes, site key parts)
# The Silver site key skips an empty allele, so its parts cannot be split by
# position; the parts come from `somatic_mutation` (a site key with more than one
# distinct set of parts keeps them empty).
sites = pivot_attributes(
    attributes,
    "somatic_site",
    attribute_columns(attributes, "somatic_site"),
    key="site_key",
    **GATE,
)
site_parts = (
    read_silver("somatic_mutation")
    .groupBy(
        F.concat_ws(
            ":",
            "assembly",
            "contig",
            F.col("start_position").cast("string"),
            "reference_allele",
            "tumor_allele2",
        ).alias("site_key")
    )
    .agg(
        F.countDistinct(F.struct(*SITE_PARTS.values())).alias("_part_sets"),
        *[F.first(source).alias(name) for name, source in SITE_PARTS.items()],
    )
    .select(
        "site_key",
        *[
            F.when(F.col("_part_sets") == 1, F.col(name)).alias(name)
            for name in SITE_PARTS
        ],
    )
)
TABLES["somatic_site_profile"] = (
    add_provenance(
        sites.join(site_parts, "site_key", "left").select(
            "site_key",
            *SITE_PARTS,
            *[c for c in sites.columns if c != "site_key"],
        ),
        SOURCE,
        RID,
        ecosystem="genomics",
    ),
    ["site_key"],
)

# COMMAND ----------

# DBTITLE 1,Transform -- clinvar_classification_change (term and the term before it)
labels = {
    r[0]
    for r in classification.select("first_source_snapshot")
    .union(classification.select("last_source_snapshot"))
    .distinct()
    .collect()
    if r[0]
}
order = sorted(labels, key=lambda label: str(SNAPSHOT_DATES.get(label, label)))
rank = F.create_map(*[F.lit(p) for i, label in enumerate(order) for p in (label, i)])
runs = (
    classification.select(*CHANGE_COLUMNS)
    .distinct()
    .withColumn("_rank", F.try_element_at(rank, F.col("first_source_snapshot")))
)
in_order = Window.partitionBy("variant_key", "classification_type").orderBy(
    "_rank", "term"
)
for column in CHANGE_COLUMNS[2:]:
    runs = runs.withColumn(f"previous_{column}", F.lag(column).over(in_order))
TABLES["clinvar_classification_change"] = (
    add_provenance(
        runs.filter(
            F.col("previous_term").isNotNull()
            & (F.col("previous_term") != F.col("term"))
        ).drop("_rank"),
        "clinvar",
        RID,
        ecosystem="genomics",
    ),
    CHANGE_COLUMNS,
)

# COMMAND ----------

# DBTITLE 1,Transform -- the typed tables of the many-side Silver rows
for table, members in MANY_SIDE.items():
    frame, grain = typed_table(
        {
            name: (
                with_substitution(
                    from_silver(read_silver(name)),
                    substitution,
                    "protein_reference_amino_acid",
                    "protein_alternate_amino_acid",
                )
                if name == "variant_hgvs"
                else from_silver(read_silver(name)),
                keys,
            )
            for name, keys in members.items()
        }
    )
    TABLES[table] = (add_provenance(frame, SOURCE, RID, ecosystem="genomics"), grain)

# COMMAND ----------

# DBTITLE 1,Read the names of the genes, drugs and diseases (the Wikipedia link)
link_names = None
for _type, _table, _key, _column, _method in LINK_NAMES:
    # the drug and disease profiles are built above; the gene profile is read from Gold
    _profile = (
        TABLES[_table][0]
        if _table in TABLES
        else read_gold(_table, source=SOURCE, schema=GENOMICS_GOLD_SCHEMA)
    )
    _part = (
        _profile.select(
            F.lit(_type).alias("entity_type"),
            F.col(_key).alias("entity_key"),
            F.col(_column).alias("matched_name"),
            F.lit(_method).alias("match_method"),
        )
        .withColumn("match_name", F.lower(F.trim("matched_name")))
        .filter(F.length("match_name") > 1)
    )
    link_names = _part if link_names is None else link_names.unionByName(_part)

# COMMAND ----------

# DBTITLE 1,Match the names with the titles of the kept Wikipedia articles
articles = spark.table(ARTICLE_TABLE).filter(F.col("status") == "kept")
titles = articles.select(
    "article_id",
    F.col("title").alias("article_title"),
    F.lower(F.trim("title")).alias("match_name"),
)
pairs = link_names.join(titles, "match_name")

# COMMAND ----------

# DBTITLE 1,Read the lead text of the matched articles only
# the ids are joined back, so the section column is read for the matched rows
lead = F.expr("try_element_at(sections, 1)")
leads = (
    pairs.select("article_id")
    .distinct()
    .join(articles.select("article_id", "sections"), "article_id")
    .select(
        "article_id",
        F.when(lead["section"] == LEAD_SECTION, lead["text"]).alias("lead_text"),
    )
    .filter(F.col("lead_text").isNotNull() & (F.length(F.trim("lead_text")) > 0))
)

# COMMAND ----------

# DBTITLE 1,Transform -- entity_article_link (a link, its lead and the type check)
opening = F.lower(F.substring("lead_text", 1, TYPE_CHECK_CHARACTERS))
type_check = F.lit(False)
for _type, _words in TYPE_WORDS.items():
    type_check = F.when(
        F.col("entity_type") == _type, opening.rlike(rf"\b({_words})\b")
    ).otherwise(type_check)
TABLES["entity_article_link"] = (
    add_provenance(
        pairs.join(leads, "article_id")
        .withColumn("type_check_passed", type_check)
        .withColumn("lead_word_count", F.size(F.split(F.trim("lead_text"), r"\s+")))
        .select(
            "entity_type",
            "entity_key",
            "match_method",
            "matched_name",
            "article_id",
            "article_title",
            "lead_text",
            "lead_word_count",
            "type_check_passed",
        ),
        SOURCE,
        RID,
        ecosystem="genomics",
    ),
    ["entity_type", "entity_key", "match_method", "article_id"],
)

# COMMAND ----------

# DBTITLE 1,Write -- every table
write_tables(TABLES, **COMMON)

# COMMAND ----------

# DBTITLE 1,Grain gate -- every written table
gate_tables(TABLES, **COMMON)

# COMMAND ----------

# DBTITLE 1,Inspect and export -- every table
inspect_tables(TABLES, findings="genomics", **COMMON)

# COMMAND ----------

# DBTITLE 1,Validation -- every table exists and has rows
validate_tables(TABLES, **COMMON)
