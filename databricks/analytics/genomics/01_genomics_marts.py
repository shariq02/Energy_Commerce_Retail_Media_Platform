# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # ANALYTICS GENOMICS -- MARTS
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** November 2026
# MAGIC
# MAGIC **Purpose:** the 8 `genomics_analytics` tables from Gold: genes with their
# MAGIC Silver scores, drug and somatic values and ranks, one overview row per disease,
# MAGIC the genes of each genetic test, the review queue of uncertain and conflicting
# MAGIC variants, population frequencies of the pathogenic variants, ClinVar class
# MAGIC changes per snapshot pair, the drug and side effect pairs that are reported
# MAGIC more often than expected (a report is no proof of a cause), and the share of
# MAGIC significant results per trial phase (not every trial reports its results).

# COMMAND ----------

# DBTITLE 1,Common library
# MAGIC %run ../../_common

# COMMAND ----------

# DBTITLE 1,Configuration
SOURCE = "genomics"
COMPONENT = "analytics/genomics/01_genomics_marts"
RID = analytics_run_id()
RULES = load_yaml("src/schemas/mappings/analytics_rules.yml")
GATE = {"source": SOURCE, "component": COMPONENT, "rid": RID}
COMMON = {**GATE, "schema": ANALYTICS_SCHEMAS["genomics"]}
GOLD = {"source": SOURCE, "schema": GENOMICS_GOLD_SCHEMA}
# Silver attribute -> its rule (the pivot name when two rules share it)
GENE_VALUES = {
    "gene_importance_score": "gene_importance",
    "gene_annotation_quality": "gene_annotation_quality",
    "primary_gene_category": "primary_gene_category",
    "primary_function": "primary_function",
    "druggability_score": "druggability",
    "pathogenic_variant_count": "pathogenic_variant_count",
    "total_disease_count": "gene_disease_count",
    "is_pharmacogene": "pharmacogene",
    "pharmacogene_category": "pharmacogene",
    "pharmacogene_evidence_level": "pharmacogene",
    "related_drug_count": "related_drug_count",
    "gene_test_count": "gene_test_count",
    "somatic_mutation_count": "somatic_mutation_count",
    "is_frequently_mutated": "somatic_mutation_count",
    "tumor_sample_count": "tumor_sample_count",
}
# gene rank column -> the value it orders, largest first
GENE_RANKS = {
    "importance_rank": "gene_importance_score",
    "disease_link_rank": "linked_disease_count",
    "druggability_rank": "druggability_score",
    "somatic_mutation_rank": "somatic_mutation_count",
}
VARIANT_LABELS = [
    "variant_key",
    "assembly",
    "contig",
    "position",
    "reference_allele",
    "alternate_allele",
    "gene_key",
]
LABEL = ("clinical_significance_label", "clinical_significance_label")
DRUG_VARIANT = ("is_pharmgkb_annotated_variant", "drug_response_features")
# Silver attribute -> its rule
REVIEW_VALUES = {
    "quality_tier": "review_quality",
    "review_quality_score": "review_quality",
    "predicted_pathogenicity": "protein_impact",
    "pathogenicity_score": "protein_impact",
    "mutation_severity_score": "protein_impact",
    "protein_impact_category": "protein_impact",
    "is_loss_of_function": "protein_impact",
    "conservation_level": "conservation",
    "frequency_band": "frequency_bands",
    "max_population_frequency": "frequency_bands",
    "days_since_evaluation": "review_recency",
    "is_recently_evaluated": "review_recency",
}
FREQUENCY_VALUES = {
    "allele_frequency": "double",
    "allele_count": "bigint",
    "allele_number": "bigint",
    "homozygote_count": "bigint",
    "filter_status": "string",
}
CHANGE_GRAIN = [
    "classification_type",
    "previous_clinical_significance_simple",
    "clinical_significance_simple",
    "previous_last_source_snapshot",
    "first_source_snapshot",
]
TABLES = {}

# COMMAND ----------

# DBTITLE 1,Read Gold
genes = from_gold(read_gold("gene_profile", **GOLD))
clinical = read_gold("variant_profile", **GOLD)
disease_profile = from_gold(read_gold("disease_profile", **GOLD))
gene_disease = read_gold("relation_record", **GOLD).filter(
    (F.col("relation_kind") == "gene_disease")
    & (F.col("gene_key").isNotNull() | F.col("source_gene_id").isNotNull())
    & (F.col("disease_key").isNotNull() | F.col("source_disease_id").isNotNull())
)
genetic_test = read_gold("genetic_test_profile", **GOLD)
classification_change = read_gold("clinvar_classification_change", **GOLD)
label = pick_column(clinical, *LABEL)
gene_symbols = genes.select("gene_key", F.col("symbol").alias("gene_symbol"))

# COMMAND ----------

# DBTITLE 1,Transform -- gene_prioritization (Silver values, drug variants, ranks)
disease_links = (
    gene_disease.filter(F.col("gene_key").isNotNull())
    .groupBy("gene_key")
    .agg(
        F.countDistinct("disease_key").alias("linked_disease_count"),
        F.max("gene_disease_score").alias("max_gene_disease_score"),
    )
)
drug_variant = pick_column(clinical, *DRUG_VARIANT)
drug_variants = (
    clinical.filter(F.col(drug_variant) & F.col("gene_key").isNotNull())
    .groupBy("gene_key")
    .agg(F.countDistinct("variant_key").alias("drug_variant_count"))
)
prioritization = (
    genes.select(
        "gene_key",
        "symbol",
        "full_name",
        *[
            F.col(pick_column(genes, name, rule)).alias(name)
            for name, rule in GENE_VALUES.items()
        ],
    )
    .join(disease_links, "gene_key", "left")
    .join(drug_variants, "gene_key", "left")
)
for rank, value in GENE_RANKS.items():
    order = Window.orderBy(F.col(value).desc_nulls_last())
    prioritization = prioritization.withColumn(rank, F.dense_rank().over(order))
TABLES["gene_prioritization"] = (
    add_provenance(prioritization, SOURCE, RID, ecosystem="genomics"),
    ["gene_key"],
)

# COMMAND ----------

# DBTITLE 1,Transform -- disease_overview (disease profile and linked genes)
linked_genes = (
    gene_disease.filter(F.col("disease_key").isNotNull())
    .groupBy("disease_key")
    .agg(
        F.countDistinct("gene_key").alias("linked_gene_count"),
        F.count(F.lit(1)).alias("relation_count"),
        sorted_values("relation_kind").alias("relation_kinds"),
        F.max("gene_disease_score").alias("max_gene_disease_score"),
        # the symbol is part of the order: equal scores give the same gene every run
        F.max_by(
            "gene_symbol",
            F.when(
                F.col("gene_disease_score").isNotNull(),
                F.struct("gene_disease_score", "gene_symbol"),
            ),
        ).alias("top_scored_gene_symbol"),
    )
)
# `genetic_test_count` is a Silver attribute of disease_profile (distinct tests per
# disease), so it is not counted again here.
TABLES["disease_overview"] = (
    add_provenance(
        disease_profile.join(linked_genes, "disease_key", "left"),
        SOURCE,
        RID,
        ecosystem="genomics",
    ),
    ["disease_key"],
)

# COMMAND ----------

# DBTITLE 1,Transform -- genetic_test_panel (one row per test and gene)
# Gold holds the genes and the conditions of a test in rows of their own (`link_kind`),
# and a condition row carries no gene. The conditions are therefore counted per test and
# joined to every gene of that test: a condition belongs to the test, not to one gene.
panel_grain = ["test_key", "gene_key"]
test_conditions = (
    genetic_test.filter(F.col("link_kind") == "condition")
    .groupBy("test_key")
    .agg(
        F.countDistinct("condition_name").alias("condition_count"),
        sorted_values("condition_name").alias("condition_names"),
        sorted_values("disease_key").alias("disease_keys"),
    )
)
test_genes = (
    genetic_test.filter(F.col("gene_key").isNotNull())
    .groupBy(*panel_grain)
    .agg(
        F.min("gene_symbol").alias("gene_symbol"),
        F.min("test_type").alias("test_type"),
        F.min("latest_version").alias("latest_version"),
    )
    .withColumn(
        "panel_gene_count", F.count(F.lit(1)).over(Window.partitionBy("test_key"))
    )
)
# without a match the three condition columns would be empty in every row
matched_tests = test_conditions.join(test_genes, "test_key", "left_semi").count()
check(
    COMPONENT,
    SOURCE,
    "gene_tests_with_a_condition",
    matched_tests > 0,
    detail=f"tests with a gene and a condition={matched_tests}",
    metric_value=float(matched_tests),
    rid=RID,
)
TABLES["genetic_test_panel"] = (
    add_provenance(
        test_genes.join(test_conditions, "test_key", "left").fillna(
            {"condition_count": 0}
        ),
        SOURCE,
        RID,
        ecosystem="genomics",
    ),
    panel_grain,
)

# COMMAND ----------

# DBTITLE 1,Transform -- variant_review_queue (uncertain and conflicting variants)
queue = clinical.filter(F.col(label).isin(RULES["review_queue_labels"])).select(
    *VARIANT_LABELS, F.col(label).alias("clinical_significance_label")
)
queue = queue.join(
    clinical.select(
        "variant_key",
        *[
            F.col(pick_column(clinical, name, rule)).alias(name)
            for name, rule in REVIEW_VALUES.items()
        ],
    ),
    "variant_key",
    "left",
)
in_queue = Window.orderBy(
    F.col("pathogenicity_score").desc_nulls_last(),
    F.col("review_quality_score").asc_nulls_first(),
    "variant_key",
)
TABLES["variant_review_queue"] = (
    add_provenance(
        queue.join(gene_symbols, "gene_key", "left").withColumn(
            "queue_rank", F.row_number().over(in_queue)
        ),
        SOURCE,
        RID,
        ecosystem="genomics",
    ),
    ["variant_key"],
)

# COMMAND ----------

# DBTITLE 1,Transform -- population_risk (pathogenic variants x population group)
suffix = "_allele_frequency"
columns = set(clinical.columns)
# A population group has an allele frequency and a filter status column
# (variant_profile holds more columns than the frequency ones); its count
# columns exist only where the source holds counts, and the others are null.
groups = sorted(
    group
    for group in (c[: -len(suffix)] for c in columns if c.endswith(suffix))
    if f"{group}_filter_status" in columns
)
group_rows = [
    F.struct(
        F.lit(group).alias("population_group"),
        *[
            (F.col(f"{group}_{name}") if f"{group}_{name}" in columns else F.lit(None))
            .cast(kind)
            .alias(name)
            for name, kind in FREQUENCY_VALUES.items()
        ],
    )
    for group in groups
]
pathogenic = clinical.filter(F.col(label).isin(RULES["population_risk_labels"])).select(
    "variant_key", F.col(label).alias("clinical_significance_label")
)
TABLES["population_risk"] = (
    add_provenance(
        columns_to_rows(clinical, ["variant_key", "gene_key"], group_rows)
        .filter(F.col("allele_frequency").isNotNull())
        .join(pathogenic, "variant_key")
        .join(gene_symbols, "gene_key", "left"),
        SOURCE,
        RID,
        ecosystem="genomics",
    ),
    ["variant_key", "population_group"],
)

# COMMAND ----------

# DBTITLE 1,Transform -- classification_change_summary (changes per snapshot pair)
TABLES["classification_change_summary"] = (
    add_provenance(
        classification_change.groupBy(*CHANGE_GRAIN).agg(
            F.count(F.lit(1)).alias("change_count"),
            F.countDistinct("variant_key").alias("variant_count"),
        ),
        "clinvar",
        RID,
        ecosystem="genomics",
    ),
    CHANGE_GRAIN,
)

# COMMAND ----------

# DBTITLE 1,Read -- the last version of each side effect case, its drug and its events
# A case can be reported again with a higher version; only the last one counts. Only
# the primary suspect drug of a case is used.
SIGNAL = RULES["drug_event_signal"]
VERSION = ["quarter", "primary_id"]
case_rows = read_gold("case_assay_record", **GOLD)
last_versions = (
    case_rows.filter(
        (F.col("record_kind") == "faers_case") & F.col("case_id").isNotNull()
    )
    .groupBy("case_id")
    .agg(
        F.max_by(
            F.struct(*VERSION),
            F.struct(F.expr("try_cast(case_version AS int)"), *VERSION),
        ).alias("_last")
    )
    .select("case_id", *[F.col(f"_last.{name}").alias(name) for name in VERSION])
)
suspects = (
    case_rows.filter(
        (F.col("record_kind") == "faers_case_drug")
        & (F.col("role_code") == SIGNAL["suspect_role"])
    )
    .select(*VERSION, "drug_key")
    .join(last_versions, VERSION)
    .select("case_id", "drug_key")
    .distinct()
)
reactions = (
    case_rows.filter(
        (F.col("record_kind") == "faers_case_item")
        & (F.col("item_kind") == "reaction")
        & F.col("item_value").isNotNull()
    )
    .select(*VERSION, F.initcap(F.trim("item_value")).alias("adverse_event"))
    .join(last_versions, VERSION)
    .select("case_id", "adverse_event")
    .distinct()
)

# COMMAND ----------

# DBTITLE 1,Transform -- drug_event_signal (pairs reported more often than expected)
# The comparison group holds every case with a suspect drug and an event, also when
# the drug has no link to a known drug; only linked drugs get rows.
studied = suspects.select("case_id").distinct().join(reactions, "case_id")
case_totals = (
    studied.select("case_id")
    .distinct()
    .join(
        suspects.groupBy("case_id").agg(F.count("drug_key").alias("_links")), "case_id"
    )
    .agg(
        F.count(F.lit(1)).cast("double"),
        F.count(F.when(F.col("_links") == 0, 1)),
    )
    .first()
)
total = F.lit(case_totals[0])
event_cases = studied.groupBy("adverse_event").agg(
    F.count(F.lit(1)).alias("event_case_count")
)
linked = suspects.filter(F.col("drug_key").isNotNull()).join(
    reactions.select("case_id").distinct(), "case_id", "left_semi"
)
drug_cases = linked.groupBy("drug_key").agg(F.count(F.lit(1)).alias("drug_case_count"))
pairs = (
    linked.join(reactions, "case_id")
    .groupBy("drug_key", "adverse_event")
    .agg(F.count(F.lit(1)).alias("case_count"))
    .filter(F.col("case_count") >= SIGNAL["minimum_cases"])
    .join(drug_cases, "drug_key")
    .join(event_cases, "adverse_event")
)
# the four cells: drug and event, drug only, event only, neither
both = F.col("case_count").cast("double")
drug_only = F.col("drug_case_count") - both
event_only = F.col("event_case_count") - both
neither = total - both - drug_only - event_only
reporting_ratio = ratio(both / F.col("drug_case_count"), event_only) * (
    total - F.col("drug_case_count")
)
odds_ratio = ratio(both * neither, drug_only * event_only)
log_error = F.sqrt(
    sum(ratio(F.lit(1.0), n) for n in (both, drug_only, event_only, neither))
)
distance = F.greatest(
    F.abs(both * neither - drug_only * event_only) - total / 2, F.lit(0.0)
)
chi_square = ratio(
    total * distance * distance,
    (both + drug_only)
    * (event_only + neither)
    * (both + event_only)
    * (drug_only + neither),
)
drug_names = from_gold(read_gold("drug_profile", **GOLD)).select(
    "drug_key", F.col("name").alias("drug_name")
)
TABLES["drug_event_signal"] = (
    add_provenance(
        pairs.withColumns(
            {
                "expected_case_count": F.col("drug_case_count")
                * F.col("event_case_count")
                / total,
                "proportional_reporting_ratio": reporting_ratio,
                "chi_square": chi_square,
                "reporting_odds_ratio": odds_ratio,
                "reporting_odds_ratio_lower": F.exp(
                    F.ln(odds_ratio) - NORMAL_QUANTILE * log_error
                ),
                "reporting_odds_ratio_upper": F.exp(
                    F.ln(odds_ratio) + NORMAL_QUANTILE * log_error
                ),
            }
        )
        # an event that only this drug has gives no ratio: it passes that limit
        .withColumn(
            "is_signal",
            F.coalesce(
                F.col("proportional_reporting_ratio")
                >= SIGNAL["minimum_proportional_reporting_ratio"],
                F.lit(True),
            )
            & (F.col("chi_square") >= SIGNAL["minimum_chi_square"]),
        )
        .withColumn("studied_case_count", total.cast("bigint"))
        .withColumn("unlinked_drug_case_count", F.lit(case_totals[1]).cast("bigint"))
        .join(drug_names, "drug_key", "left"),
        "faers",
        RID,
        ecosystem="genomics",
    ),
    ["drug_key", "adverse_event"],
)

# COMMAND ----------

# DBTITLE 1,Transform -- clinical_trial_result_summary (significant results per phase)
# A p-value outside 0 to 1 is an entry error and does not count. The modifier can make a
# value open (`> 0.01`): then the result is unknown. In a non-inferiority test a low
# p-value means "not worse", so the comparison type is part of the grain.
TRIAL_LEVEL = RULES["clinical_trial_significance_level"]
outcome_rows = read_gold("clinical_trial_outcome_record", **GOLD)
outcome_types = outcome_rows.filter(
    F.col("record_kind") == "clinical_trial_outcome"
).select("outcome_id", F.lower("outcome_type").alias("outcome_type"))
trial_phases = read_gold("clinical_trial_profile", **GOLD).select(
    "nct_id",
    F.lower(F.coalesce("phase", F.lit("not_stated"))).alias("phase"),
    # the profile holds the date as text
    F.expr("try_cast(left(cast(primary_completion_date AS string), 4) AS int)").alias(
        "primary_completion_year"
    ),
)
design = F.upper("non_inferiority_type")
comparison_type = (
    F.when(
        design.contains("NON_INFERIORITY") | design.contains("EQUIVALENCE"),
        "non_inferiority_or_equivalence",
    )
    .when(design.startswith("SUPERIORITY"), "superiority_or_other")
    .otherwise("other")
)
p_value = F.when(F.col("p_value").between(0, 1), F.col("p_value"))
modifier = F.coalesce(F.trim("p_value_modifier"), F.lit("="))
is_significant = (
    F.when(modifier == "=", p_value < TRIAL_LEVEL)
    .when(modifier.isin("<", "<=", "p<"), F.when(p_value <= TRIAL_LEVEL, F.lit(True)))
    .when(modifier.isin(">", ">="), F.when(p_value >= TRIAL_LEVEL, F.lit(False)))
)
trial_results = (
    outcome_rows.filter(F.col("record_kind") == "clinical_trial_outcome_analysis")
    .select(
        "nct_id",
        "outcome_id",
        comparison_type.alias("comparison_type"),
        is_significant.alias("_is_significant"),
        p_value.isNotNull().alias("_has_p_value"),
        F.col("confidence_interval_lower_limit").isNotNull().alias("_has_interval"),
    )
    .join(outcome_types, "outcome_id", "left")
    .join(trial_phases, "nct_id", "left")
)
trial_grain = ["phase", "outcome_type", "comparison_type", "primary_completion_year"]
significant = F.col("_is_significant")
TABLES["clinical_trial_result_summary"] = (
    add_provenance(
        trial_results.groupBy(*trial_grain)
        .agg(
            F.countDistinct("nct_id").alias("trial_count"),
            F.count(F.lit(1)).alias("analysis_count"),
            F.count(F.when(F.col("_has_p_value"), 1)).alias(
                "analysis_with_p_value_count"
            ),
            F.count(F.when(F.col("_has_interval"), 1)).alias(
                "analysis_with_confidence_interval_count"
            ),
            F.count(significant).alias("judged_analysis_count"),
            F.count(F.when(significant, 1)).alias("significant_analysis_count"),
            F.countDistinct(F.when(significant.isNotNull(), F.col("nct_id"))).alias(
                "judged_trial_count"
            ),
            F.countDistinct(F.when(significant, F.col("nct_id"))).alias(
                "trial_with_significant_result_count"
            ),
        )
        .withColumn(
            "significant_analysis_share",
            ratio("significant_analysis_count", "judged_analysis_count"),
        )
        .withColumn(
            "trial_with_significant_result_share",
            ratio("trial_with_significant_result_count", "judged_trial_count"),
        ),
        "aact",
        RID,
        ecosystem="genomics",
    ),
    trial_grain,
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
