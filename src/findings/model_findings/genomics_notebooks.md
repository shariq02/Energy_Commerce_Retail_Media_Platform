# GENOMICS NOTEBOOK FINDINGS

_Merged by the findings gate from the files of the model notebooks; a section is replaced when its notebook runs again. Generated: 2027-01-02T14:38Z_

<!-- section: genomics__approve__01_recommend -->
## Approval Recommendation

### model_approval

73 row(s), first 30 shown

| task_id | model_name | role | decision | restriction | overridden | primary_metric | validation_value | evaluated_value |
|---|---|---|---|---|---|---|---|---|
| variant_pathogenicity.pathogenic | logistic_spark | selected | approved |  | False | pr_auc | 0.9882 | 0.9905 |
| variant_pathogenicity.pathogenic | gbt_spark | runner_up | not_approved |  | False | pr_auc | 0.987 | 0.9917 |
| variant_pathogenicity.pathogenic | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.2115 | 0.2221 |
| variant_high_impact.high_impact | logistic_spark | selected | approved |  | False | pr_auc | 0.9766 | 0.9772 |
| variant_high_impact.high_impact | gbt_spark | runner_up | not_approved |  | False | pr_auc | 0.9749 | 0.9749 |
| variant_high_impact.high_impact | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.3737 | 0.3691 |
| variant_carrier_screening.carrier | gbt_spark | selected | approved |  | False | pr_auc | 0.6028 | 0.6022 |
| variant_carrier_screening.carrier | logistic_spark | runner_up | not_approved |  | False | pr_auc | 0.4715 | 0.4694 |
| variant_carrier_screening.carrier | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.0903 | 0.0881 |
| variant_actionable_rare.actionable | gbt_spark | selected | approved |  | False | pr_auc | 0.9163 | 0.9285 |
| variant_actionable_rare.actionable | logistic_spark | runner_up | not_approved |  | False | pr_auc | 0.8489 | 0.8687 |
| variant_actionable_rare.actionable | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.0139 | 0.0149 |
| structural_variant_disruption.disruption | gbt_lightgbm | selected | not_approved |  | False | pr_auc | 0.9999 | 0.9998 |
| structural_variant_disruption.disruption | logistic | runner_up | not_approved |  | False | pr_auc | 0.9994 | 0.9994 |
| structural_variant_disruption.disruption | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.8285 | 0.8287 |
| gene_pharmacogene.pharmacogene | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.9938 | 0.9938 |
| gene_pharmacogene.pharmacogene | logistic | runner_up | not_approved |  | False | pr_auc | 0.9778 | 0.9804 |
| gene_pharmacogene.pharmacogene | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.1086 | 0.1096 |
| gene_cancer_role.cancer_role | gbt_lightgbm | selected | approved |  | False | balanced_accuracy | 0.9786 | 0.9725 |
| gene_cancer_role.cancer_role | logistic_numeric | runner_up | not_approved |  | False | balanced_accuracy | 0.8346 | 0.8527 |
| gene_cancer_role.cancer_role | majority_class | baseline_fallback | approved |  | False | balanced_accuracy | 0.3333 | 0.3333 |
| benchmark_clinvar_vs_benign.label | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.9204 | 0.9095 |
| benchmark_clinvar_vs_benign.label | logistic | runner_up | not_approved |  | False | pr_auc | 0.9188 | 0.907 |
| benchmark_clinvar_vs_benign.label | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.4667 | 0.4339 |
| benchmark_gnomad_balanced.label | gbt_spark | selected | not_approved |  | False | pr_auc | 0.5005 | 0.4981 |
| benchmark_gnomad_balanced.label | logistic_spark | runner_up | not_approved |  | False | pr_auc | 0.4993 | 0.5 |
| benchmark_gnomad_balanced.label | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.5002 | 0.4992 |
| benchmark_proteingym_clinical.label | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.7409 | 0.7468 |
| benchmark_proteingym_clinical.label | logistic | runner_up | not_approved |  | False | pr_auc | 0.7062 | 0.6875 |
| benchmark_proteingym_clinical.label | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.4891 | 0.5181 |

<!-- section: genomics__approve__02_record_decisions -->
## Approval Decisions

### model_approval

73 row(s), first 30 shown

| task_id | model_name | role | decision | restriction | overridden | primary_metric | validation_value | evaluated_value |
|---|---|---|---|---|---|---|---|---|
| variant_pathogenicity.pathogenic | logistic_spark | selected | approved |  | False | pr_auc | 0.9882 | 0.9905 |
| variant_pathogenicity.pathogenic | gbt_spark | runner_up | not_approved |  | False | pr_auc | 0.987 | 0.9917 |
| variant_pathogenicity.pathogenic | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.2115 | 0.2221 |
| variant_high_impact.high_impact | logistic_spark | selected | approved |  | False | pr_auc | 0.9766 | 0.9772 |
| variant_high_impact.high_impact | gbt_spark | runner_up | not_approved |  | False | pr_auc | 0.9749 | 0.9749 |
| variant_high_impact.high_impact | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.3737 | 0.3691 |
| variant_carrier_screening.carrier | gbt_spark | selected | approved |  | False | pr_auc | 0.6028 | 0.6022 |
| variant_carrier_screening.carrier | logistic_spark | runner_up | not_approved |  | False | pr_auc | 0.4715 | 0.4694 |
| variant_carrier_screening.carrier | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.0903 | 0.0881 |
| variant_actionable_rare.actionable | gbt_spark | selected | approved |  | False | pr_auc | 0.9163 | 0.9285 |
| variant_actionable_rare.actionable | logistic_spark | runner_up | not_approved |  | False | pr_auc | 0.8489 | 0.8687 |
| variant_actionable_rare.actionable | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.0139 | 0.0149 |
| structural_variant_disruption.disruption | gbt_lightgbm | selected | not_approved |  | False | pr_auc | 0.9999 | 0.9998 |
| structural_variant_disruption.disruption | logistic | runner_up | not_approved |  | False | pr_auc | 0.9994 | 0.9994 |
| structural_variant_disruption.disruption | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.8285 | 0.8287 |
| gene_pharmacogene.pharmacogene | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.9938 | 0.9938 |
| gene_pharmacogene.pharmacogene | logistic | runner_up | not_approved |  | False | pr_auc | 0.9778 | 0.9804 |
| gene_pharmacogene.pharmacogene | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.1086 | 0.1096 |
| gene_cancer_role.cancer_role | gbt_lightgbm | selected | approved |  | False | balanced_accuracy | 0.9786 | 0.9725 |
| gene_cancer_role.cancer_role | logistic_numeric | runner_up | not_approved |  | False | balanced_accuracy | 0.8346 | 0.8527 |
| gene_cancer_role.cancer_role | majority_class | baseline_fallback | approved |  | False | balanced_accuracy | 0.3333 | 0.3333 |
| benchmark_clinvar_vs_benign.label | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.9204 | 0.9095 |
| benchmark_clinvar_vs_benign.label | logistic | runner_up | not_approved |  | False | pr_auc | 0.9188 | 0.907 |
| benchmark_clinvar_vs_benign.label | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.4667 | 0.4339 |
| benchmark_gnomad_balanced.label | gbt_spark | selected | not_approved |  | False | pr_auc | 0.5005 | 0.4981 |
| benchmark_gnomad_balanced.label | logistic_spark | runner_up | not_approved |  | False | pr_auc | 0.4993 | 0.5 |
| benchmark_gnomad_balanced.label | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.5002 | 0.4992 |
| benchmark_proteingym_clinical.label | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.7409 | 0.7468 |
| benchmark_proteingym_clinical.label | logistic | runner_up | not_approved |  | False | pr_auc | 0.7062 | 0.6875 |
| benchmark_proteingym_clinical.label | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.4891 | 0.5181 |

<!-- section: genomics__approve__03_model_cards -->
## Model Cards

19 card(s) written to src/model_cards/genomics

<!-- section: genomics__evaluate__01_evaluate -->
## Model Evaluation

### evaluation_results

1729 row(s), first 30 shown

| task_id | model_name | stage | partition | metric | value | validation_value | n_rows | status | detail |
|---|---|---|---|---|---|---|---|---|---|
| variant_pathogenicity.pathogenic | base_rate | baseline | test | pr_auc | 0.2221 | 0.2115 | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | log_loss | 0.5304 | 0.516 | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | calibration_error | 0.0168 | 0.0062 | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | base_rate | 0.2221 | 0.2115 | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | pred_mean | 0.2053 | 0.2053 | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | pred_positive_share | 0.0 | 0.0 | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | pr_auc_lift | 1.0 | 1.0 | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | pred_finite_share | 1.0 |  | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | pred_std | 0.0 |  | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | primary_change_relative | -0.0502 |  | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | reproduced_validation_value | 0.2115 |  | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | reproduction_gap_relative | 0.0 |  | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | logistic_spark | candidate | test | pr_auc | 0.9905 | 0.9882 | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | logistic_spark | candidate | test | log_loss | 0.0535 | 0.0574 | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | logistic_spark | candidate | test | calibration_error | 0.0048 | 0.0049 | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | logistic_spark | candidate | test | base_rate | 0.2221 | 0.2115 | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | logistic_spark | candidate | test | pred_mean | 0.2232 | 0.2119 | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | logistic_spark | candidate | test | pred_positive_share | 0.2199 | 0.2081 | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | logistic_spark | candidate | test | pr_auc_lift | 4.4595 | 4.6725 | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | logistic_spark | candidate | test | pred_finite_share | 1.0 |  | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | logistic_spark | candidate | test | pred_std | 0.3973 |  | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | logistic_spark | candidate | test | primary_change_relative | -0.0023 |  | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | logistic_spark | candidate | test | skill_primary | 0.7684 |  | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | logistic_spark | candidate | test | skill_primary_ci_low | 0.749 |  | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | logistic_spark | candidate | test | skill_primary_ci_high | 0.7889 |  | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | logistic_spark | candidate | test | bootstrap_resamples_valid | 200.0 |  | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | logistic_spark | candidate | test | bootstrap_blocks | 4534.0 |  | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | logistic_spark | candidate | test | bootstrap_rows_used | 303651.0 |  | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | logistic_spark | candidate | test | reproduced_validation_value | 0.9882 |  | 303651 | ok | on test |
| variant_pathogenicity.pathogenic | logistic_spark | candidate | test | reproduction_gap_relative | 0.0 |  | 303651 | ok | on test |

### evaluation_flags

_no rows for this run_

### evaluation_run_context

81 row(s), first 30 shown

| task_id | status | smoke | frozen_delta_version | detail | recorded_at |
|---|---|---|---|---|---|
| variant_pathogenicity.pathogenic | started | False | 220 |  | 2027-01-01 19:38:01.111636 |
| variant_pathogenicity.pathogenic | data_ready | False | 220 |  | 2027-01-01 19:38:05.042374 |
| variant_pathogenicity.pathogenic | finished | False | 220 | baseline_ok=True; fingerprint=f81f28ed1542 | 2027-01-01 19:38:30.917437 |
| variant_high_impact.high_impact | started | False | 220 |  | 2027-01-01 19:39:30.300139 |
| variant_high_impact.high_impact | data_ready | False | 220 |  | 2027-01-01 19:39:34.127078 |
| variant_high_impact.high_impact | finished | False | 220 | baseline_ok=True; fingerprint=7b1fe57b499a | 2027-01-01 19:39:59.547415 |
| variant_carrier_screening.carrier | started | False | 220 |  | 2027-01-01 19:41:10.909680 |
| variant_carrier_screening.carrier | data_ready | False | 220 |  | 2027-01-01 19:41:14.841351 |
| variant_carrier_screening.carrier | finished | False | 220 | baseline_ok=True; fingerprint=de3ac7d36800 | 2027-01-01 19:41:38.611696 |
| variant_actionable_rare.actionable | started | False | 220 |  | 2027-01-01 19:43:04.331049 |
| variant_actionable_rare.actionable | data_ready | False | 220 |  | 2027-01-01 19:43:08.301359 |
| variant_actionable_rare.actionable | finished | False | 220 | baseline_ok=True; fingerprint=ca7744d43874 | 2027-01-01 19:43:29.760213 |
| structural_variant_disruption.disruption | started | False | 220 |  | 2027-01-01 19:44:04.831170 |
| structural_variant_disruption.disruption | data_ready | False | 220 |  | 2027-01-01 19:44:08.616092 |
| structural_variant_disruption.disruption | finished | False | 220 | baseline_ok=True; fingerprint=8c145b0ef0f2 | 2027-01-01 19:44:13.316885 |
| gene_pharmacogene.pharmacogene | started | False | 98 |  | 2027-01-01 19:44:32.149302 |
| gene_pharmacogene.pharmacogene | data_ready | False | 98 |  | 2027-01-01 19:44:36.098067 |
| gene_pharmacogene.pharmacogene | finished | False | 98 | baseline_ok=True; fingerprint=b2a95e568796 | 2027-01-01 19:44:54.151150 |
| gene_cancer_role.cancer_role | started | False | 98 |  | 2027-01-01 19:45:07.890779 |
| gene_cancer_role.cancer_role | data_ready | False | 98 |  | 2027-01-01 19:45:12.867785 |
| gene_cancer_role.cancer_role | finished | False | 98 | baseline_ok=True; fingerprint=186d61b5fccd | 2027-01-01 19:45:25.723544 |
| benchmark_clinvar_vs_benign.label | started | False | 353 |  | 2027-01-01 19:45:38.210207 |
| benchmark_clinvar_vs_benign.label | data_ready | False | 353 |  | 2027-01-01 19:45:42.004450 |
| benchmark_clinvar_vs_benign.label | finished | False | 353 | baseline_ok=True; fingerprint=df040c8b43d4 | 2027-01-01 19:45:45.088751 |
| benchmark_gnomad_balanced.label | started | False | 353 |  | 2027-01-01 19:46:23.232166 |
| benchmark_gnomad_balanced.label | data_ready | False | 353 |  | 2027-01-01 19:46:27.571539 |
| benchmark_gnomad_balanced.label | finished | False | 353 | baseline_ok=True; fingerprint=c673bbd02fa9 | 2027-01-01 19:48:37.393300 |
| benchmark_proteingym_clinical.label | started | False | 353 |  | 2027-01-01 19:49:12.711594 |
| benchmark_proteingym_clinical.label | data_ready | False | 353 |  | 2027-01-01 19:49:16.471626 |
| benchmark_proteingym_clinical.label | finished | False | 353 | baseline_ok=True; fingerprint=e984df68813a | 2027-01-01 19:49:19.587951 |

<!-- section: genomics__operate__01_reference_and_monitor -->
## Reference Profiles And Monitoring

Skipped, stored at the registered and frozen version: allele_frequency.frequency (profile), benchmark_causal_eqtl.label (profile), benchmark_clinvar_vs_benign.label (profile), benchmark_maps.label (profile), benchmark_pathogenic_coding.label (profile), benchmark_proteingym_clinical.label (profile), clingen_validity.validity (profile), dms_effect.damaging (profile), gene_cancer_role.cancer_role (profile), gene_disease_progression.strengthened (profile), gene_pharmacogene.pharmacogene (profile), haploinsufficiency.haploinsufficient (profile), trial_termination.terminated (profile), variant_actionable_rare.actionable (profile), variant_carrier_screening.carrier (profile). Their rows stay in the tables under the run that wrote them.

### reference_profile

1146 row(s), first 30 shown

| task_id | model_name | subject | value_kind | n_rows | null_rate |
|---|---|---|---|---|---|
| depmap_essentiality.essential | logistic_spark | cell_line_lineage | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | cell_line_primary_disease | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | cell_line_model_type | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | gene_type | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | chromosome | numeric | 100000 | 0.0376 |
| depmap_essentiality.essential | logistic_spark | map_location | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | cytoband_arm | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | cytoband_band | numeric | 100000 | 0.0001 |
| depmap_essentiality.essential | logistic_spark | cytoband_sub_band | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | grch38_contig | numeric | 100000 | 0.0376 |
| depmap_essentiality.essential | logistic_spark | grch38_start_position | numeric | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | grch38_end_position | numeric | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | grch38_strand | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | annotation_priority_level | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | cancer_expression_relevance | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | cancer_mutation_burden | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | cancer_protein_classification | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | chain_type | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | clinical_actionability_tier | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | cytoband_last_band_digit | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | disease_count_category | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | disease_impact_category | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | disease_specific_domains | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | disease_specific_expression_pattern | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | disease_test_correlation | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | domain_expression_correlation | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | drug_metabolism_context | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | drug_metabolism_tissue_expression | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | drug_target_category | categorical | 100000 | 0.0 |
| depmap_essentiality.essential | logistic_spark | expression_breadth | categorical | 100000 | 0.0 |

### monitoring_results

17322 row(s), first 30 shown

| task_id | model_name | window_id | check_kind | subject | value | level |
|---|---|---|---|---|---|---|
| allele_frequency.frequency | gbt_spark | validation | feature_drift | assembly | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | assembly | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | unseen_category | assembly | 0.0 | info |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | contig | 0.0047 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | contig | 0.024 | ok |
| allele_frequency.frequency | gbt_spark | validation | out_of_range | contig | 0.0 | info |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | position | 0.0124 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | position | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | out_of_range | position | 0.0002 | info |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | reference_allele | 0.0006 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | reference_allele | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | unseen_category | reference_allele | 0.02 | info |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | alternate_allele | 0.0012 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | alternate_allele | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | unseen_category | alternate_allele | 0.0275 | info |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | in_clinvar | 0.0003 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | in_clinvar | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | out_of_range | in_clinvar | 0.0 | info |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | in_gnomad | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | in_gnomad | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | out_of_range | in_gnomad | 0.0 | info |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | in_alphamissense | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | in_alphamissense | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | out_of_range | in_alphamissense | 0.0 | info |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | in_cadd | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | in_cadd | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | out_of_range | in_cadd | 0.0 | info |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | in_dbvar | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | in_dbvar | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | out_of_range | in_dbvar | 0.0 | info |

### monitoring_flags

61 row(s), first 30 shown

| task_id | model_name | window_id | check_kind | subject | level | value | threshold |
|---|---|---|---|---|---|---|---|
| allele_frequency.frequency | gbt_spark | validation | feature_drift | locus_block | warning | 0.213 | 0.1 |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | alphamissense_pathogenicity_context | flag | 1.7707 | 0.25 |
| allele_frequency.frequency | gbt_spark | held_out | feature_drift | locus_block | warning | 0.2227 | 0.1 |
| allele_frequency.frequency | gbt_spark | held_out | feature_drift | alphamissense_pathogenicity_context | flag | 1.7589 | 0.25 |
| benchmark_causal_eqtl.label | gbt_lightgbm | validation | feature_drift | split_group | flag | 0.414 | 0.25 |
| benchmark_causal_eqtl.label | gbt_lightgbm | validation | prediction_drift | __prediction__ | warning | 0.12 | 0.1 |
| benchmark_causal_eqtl.label | gbt_lightgbm | held_out | feature_drift | split_group | flag | 0.414 | 0.25 |
| benchmark_causal_eqtl.label | gbt_lightgbm | held_out | prediction_drift | __prediction__ | warning | 0.1161 | 0.1 |
| benchmark_maps.label | gbt_lightgbm | held_out | feature_drift | protein_position | flag | 0.3151 | 0.25 |
| benchmark_maps.label | gbt_lightgbm | held_out | feature_drift | sequence_length | flag | 1.0028 | 0.25 |
| benchmark_maps.label | gbt_lightgbm | held_out | prediction_drift | __prediction__ | warning | 0.1291 | 0.1 |
| benchmark_pathogenic_coding.label | gbt_lightgbm | validation | feature_drift | split_group | flag | 0.4088 | 0.25 |
| benchmark_pathogenic_coding.label | gbt_lightgbm | validation | prediction_drift | __prediction__ | flag | 0.7306 | 0.25 |
| benchmark_pathogenic_coding.label | gbt_lightgbm | held_out | feature_drift | consequence | warning | 0.1538 | 0.1 |
| benchmark_pathogenic_coding.label | gbt_lightgbm | held_out | feature_drift | split_group | flag | 0.4088 | 0.25 |
| benchmark_pathogenic_coding.label | gbt_lightgbm | held_out | prediction_drift | __prediction__ | flag | 0.7551 | 0.25 |
| depmap_essentiality.essential | logistic_spark | validation | feature_drift | paralogue_group_key | warning | 0.195 | 0.1 |
| depmap_essentiality.essential | logistic_spark | held_out | feature_drift | paralogue_group_key | warning | 0.2285 | 0.1 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | study_first_submitted_date | flag | 1.9969 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | study_first_submitted_quality_check_date | flag | 2.1177 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | study_first_posted_date | flag | 2.2049 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | study_first_posted_date_type | flag | 5.0489 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | start_date_type | flag | 6.4614 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | phase | warning | 0.1589 | 0.1 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | is_fda_regulated_drug | flag | 4.7493 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | is_fda_regulated_device | flag | 4.7927 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | plan_to_share_individual_participant_data | flag | 0.9228 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | prediction_drift | __prediction__ | flag | 0.7385 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | held_out | feature_drift | study_first_submitted_date | flag | 4.0628 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | held_out | feature_drift | study_first_submitted_quality_check_date | flag | 4.2639 | 0.25 |

### model_predictions

2410196 row(s), first 30 shown

| task_id | model_name | window_id | row_key | prediction |
|---|---|---|---|---|
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:9:128617620:G:A | 0.0068 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:5:33984524:G:A | 0.0 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:4:154744626:C:G | 0.0 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:9:134767071:A:C | 0.0029 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:5:74718874:C:T | 0.0034 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:9:77209544:A:T | 0.0297 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:2:26193605:C:G | 0.0021 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:4:80202212:C:G | 0.0 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:2:25275518:G:A | 0.0 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:3:64533169:C:T | 0.0 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:22:50465305:G:A | 0.0 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:7:152224023:T:C | 0.0 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:4:39266151:C:T | 0.0 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:9:77407513:T:C | 0.0085 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:X:71119669:C:T | 0.0045 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:4:113292499:C:T | 0.005 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:3:9474700:G:A | 0.0 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:4:93829568:G:A | 0.0 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:6:116399677:G:A | 0.3247 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:9:128627952:GTT:TTC | 0.0058 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:2:88448369:T:C | 0.0001 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:5:38510612:C:G | 0.0 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:X:48905141:G:A | 0.0 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:3:123739988:C:T | 0.0057 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:2:237341065:G:A | 0.0049 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:6:76022210:T:C | 0.0 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:5:131671914:T:C | 0.0 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:2:237334642:G:A | 0.0 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:22:50720305:G:C | 0.0 |
| variant_high_impact.high_impact | logistic_spark | validation | GRCh38:2:189045212:T:C | 0.0043 |

<!-- section: genomics__operate__02_performance_and_triggers -->
## Performance And Triggers

### monitoring_results

17341 row(s), first 30 shown

| task_id | model_name | window_id | check_kind | subject | value | level |
|---|---|---|---|---|---|---|
| allele_frequency.frequency | gbt_spark | validation | feature_drift | assembly | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | assembly | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | unseen_category | assembly | 0.0 | info |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | contig | 0.0047 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | contig | 0.024 | ok |
| allele_frequency.frequency | gbt_spark | validation | out_of_range | contig | 0.0 | info |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | position | 0.0124 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | position | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | out_of_range | position | 0.0002 | info |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | reference_allele | 0.0006 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | reference_allele | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | unseen_category | reference_allele | 0.02 | info |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | alternate_allele | 0.0012 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | alternate_allele | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | unseen_category | alternate_allele | 0.0275 | info |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | in_clinvar | 0.0003 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | in_clinvar | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | out_of_range | in_clinvar | 0.0 | info |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | in_gnomad | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | in_gnomad | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | out_of_range | in_gnomad | 0.0 | info |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | in_alphamissense | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | in_alphamissense | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | out_of_range | in_alphamissense | 0.0 | info |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | in_cadd | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | in_cadd | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | out_of_range | in_cadd | 0.0 | info |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | in_dbvar | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | null_rate | in_dbvar | 0.0 | ok |
| allele_frequency.frequency | gbt_spark | validation | out_of_range | in_dbvar | 0.0 | info |

### monitoring_flags

61 row(s), first 30 shown

| task_id | model_name | window_id | check_kind | subject | level | value | threshold |
|---|---|---|---|---|---|---|---|
| allele_frequency.frequency | gbt_spark | validation | feature_drift | locus_block | warning | 0.213 | 0.1 |
| allele_frequency.frequency | gbt_spark | validation | feature_drift | alphamissense_pathogenicity_context | flag | 1.7707 | 0.25 |
| allele_frequency.frequency | gbt_spark | held_out | feature_drift | locus_block | warning | 0.2227 | 0.1 |
| allele_frequency.frequency | gbt_spark | held_out | feature_drift | alphamissense_pathogenicity_context | flag | 1.7589 | 0.25 |
| benchmark_causal_eqtl.label | gbt_lightgbm | validation | feature_drift | split_group | flag | 0.414 | 0.25 |
| benchmark_causal_eqtl.label | gbt_lightgbm | validation | prediction_drift | __prediction__ | warning | 0.12 | 0.1 |
| benchmark_causal_eqtl.label | gbt_lightgbm | held_out | feature_drift | split_group | flag | 0.414 | 0.25 |
| benchmark_causal_eqtl.label | gbt_lightgbm | held_out | prediction_drift | __prediction__ | warning | 0.1161 | 0.1 |
| benchmark_maps.label | gbt_lightgbm | held_out | feature_drift | protein_position | flag | 0.3151 | 0.25 |
| benchmark_maps.label | gbt_lightgbm | held_out | feature_drift | sequence_length | flag | 1.0028 | 0.25 |
| benchmark_maps.label | gbt_lightgbm | held_out | prediction_drift | __prediction__ | warning | 0.1291 | 0.1 |
| benchmark_pathogenic_coding.label | gbt_lightgbm | validation | feature_drift | split_group | flag | 0.4088 | 0.25 |
| benchmark_pathogenic_coding.label | gbt_lightgbm | validation | prediction_drift | __prediction__ | flag | 0.7306 | 0.25 |
| benchmark_pathogenic_coding.label | gbt_lightgbm | held_out | feature_drift | consequence | warning | 0.1538 | 0.1 |
| benchmark_pathogenic_coding.label | gbt_lightgbm | held_out | feature_drift | split_group | flag | 0.4088 | 0.25 |
| benchmark_pathogenic_coding.label | gbt_lightgbm | held_out | prediction_drift | __prediction__ | flag | 0.7551 | 0.25 |
| depmap_essentiality.essential | logistic_spark | validation | feature_drift | paralogue_group_key | warning | 0.195 | 0.1 |
| depmap_essentiality.essential | logistic_spark | held_out | feature_drift | paralogue_group_key | warning | 0.2285 | 0.1 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | study_first_submitted_date | flag | 1.9969 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | study_first_submitted_quality_check_date | flag | 2.1177 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | study_first_posted_date | flag | 2.2049 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | study_first_posted_date_type | flag | 5.0489 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | start_date_type | flag | 6.4614 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | phase | warning | 0.1589 | 0.1 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | is_fda_regulated_drug | flag | 4.7493 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | is_fda_regulated_device | flag | 4.7927 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | plan_to_share_individual_participant_data | flag | 0.9228 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | prediction_drift | __prediction__ | flag | 0.7385 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | held_out | feature_drift | study_first_submitted_date | flag | 4.0628 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | held_out | feature_drift | study_first_submitted_quality_check_date | flag | 4.2639 | 0.25 |

### monitoring_triggers

9 row(s)

| task_id | model_name | trigger_kind | source | condition | value | threshold |
|---|---|---|---|---|---|---|
| variant_actionable_rare.actionable | gbt_spark | drift_flag | monitoring | a drift or input-quality check reached the flag level | 2.4874 | 0.25 |
| variant_carrier_screening.carrier | gbt_spark | drift_flag | monitoring | a drift or input-quality check reached the flag level | 2.4874 | 0.25 |
| allele_frequency.frequency | gbt_spark | drift_flag | monitoring | a drift or input-quality check reached the flag level | 1.7707 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 7.0203 | 0.25 |
| benchmark_pathogenic_coding.label | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 0.7551 | 0.25 |
| variant_pathogenicity.pathogenic | logistic_spark | drift_flag | monitoring | a drift or input-quality check reached the flag level | 9.831 | 5.0 |
| variant_high_impact.high_impact | logistic_spark | drift_flag | monitoring | a drift or input-quality check reached the flag level | 6.232 | 5.0 |
| benchmark_causal_eqtl.label | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 0.414 | 0.25 |
| benchmark_maps.label | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 1.0028 | 0.25 |

<!-- section: genomics__register__01_register_models -->
## Register Models

### model_registry

_no rows for this run_

<!-- section: genomics__register__02_reproducibility -->
## Reproducibility Check

Skipped, passed earlier at the same version on this processor type: variant_pathogenicity.pathogenic (logistic_spark), variant_pathogenicity.pathogenic (base_rate), variant_high_impact.high_impact (logistic_spark), variant_high_impact.high_impact (base_rate), variant_carrier_screening.carrier (gbt_spark), variant_carrier_screening.carrier (base_rate), variant_actionable_rare.actionable (gbt_spark), variant_actionable_rare.actionable (base_rate), gene_pharmacogene.pharmacogene (gbt_lightgbm), gene_pharmacogene.pharmacogene (base_rate), gene_cancer_role.cancer_role (gbt_lightgbm), gene_cancer_role.cancer_role (majority_class), benchmark_clinvar_vs_benign.label (gbt_lightgbm), benchmark_clinvar_vs_benign.label (base_rate), benchmark_proteingym_clinical.label (gbt_lightgbm), benchmark_proteingym_clinical.label (base_rate), benchmark_pathogenic_coding.label (gbt_lightgbm), benchmark_pathogenic_coding.label (base_rate), benchmark_maps.label (gbt_lightgbm), benchmark_maps.label (base_rate), benchmark_causal_eqtl.label (gbt_lightgbm), benchmark_causal_eqtl.label (base_rate), allele_frequency.frequency (gbt_spark), allele_frequency.frequency (train_mean), gtex_expression.expression (ridge_spark), gtex_expression.expression (train_mean), clingen_validity.validity (gbt_lightgbm), clingen_validity.validity (base_rate), depmap_essentiality.essential (logistic_spark), depmap_essentiality.essential (base_rate), dms_effect.damaging (gbt_lightgbm), dms_effect.damaging (base_rate), gene_disease_progression.strengthened (logistic), gene_disease_progression.strengthened (base_rate), haploinsufficiency.haploinsufficient (gbt_lightgbm), haploinsufficiency.haploinsufficient (base_rate), trial_termination.terminated (gbt_lightgbm), trial_termination.terminated (base_rate). Their rows stay in the tables under the run that wrote them.

### registry_check

_no rows for this run_

<!-- section: genomics__setup__02_model_setup -->
## Model Setup

### evaluation_spec

10 row(s)

| dataset_id | spec_key | spec_value |
|---|---|---|
| benchmark_pathogenic_coding | tuning_folds | 5 |
| benchmark_pathogenic_coding | tuning_rule | hash of source_record_id |
| benchmark_maps | tuning_folds | 5 |
| benchmark_maps | tuning_rule | hash of source_record_id |
| benchmark_causal_eqtl | tuning_folds | 5 |
| benchmark_causal_eqtl | tuning_rule | hash of source_record_id |
| benchmark_pathogenic_non_coding | scored_by | benchmark_pathogenic_coding.label |
| benchmark_pathogenic_non_coding | use | disclosure only |
| benchmark_spectralbio | scored_by | benchmark_pathogenic_coding.label |
| benchmark_spectralbio | use | disclosure only |

### approval_spec

15 row(s)

| rule_id | rule_class | parameter | parameter_value |
|---|---|---|---|
| R01 | selection |  |  |
| R02 | conditional |  |  |
| R03 | blocking |  |  |
| R04 | conditional | degradation_relative | 0.2 |
| R05 | blocking | min_rows | 30 |
| R05 | blocking | min_blocks | 5 |
| R06 | restriction |  |  |
| R07 | segment |  |  |
| R08 | conditional | coverage_target | 0.8 |
| R08 | conditional | coverage_tolerance | 0.1 |
| R09 | restriction |  |  |
| R10 | disclosure |  |  |
| R11 | conditional |  |  |
| R12 | conditional |  |  |
| R15 | blocking |  |  |

### monitoring_spec

_no rows for this run_

<!-- section: genomics__train__01_train -->
## Model Training

Skipped, finished earlier with the same data and settings: variant_pathogenicity.pathogenic, variant_carrier_screening.carrier, variant_actionable_rare.actionable, structural_variant_disruption.disruption, gene_pharmacogene.pharmacogene, gene_cancer_role.cancer_role, benchmark_clinvar_vs_benign.label, benchmark_gnomad_balanced.label, benchmark_proteingym_clinical.label, benchmark_pathogenic_coding.label, benchmark_maps.label, benchmark_causal_eqtl.label, allele_frequency.frequency, cancer_type.cohort, clingen_validity.validity, dms_effect.damaging, gene_disease_progression.strengthened, haploinsufficiency.haploinsufficient, mhc_binding.binder, faers_outcome.severe_outcome, trial_termination.terminated, variant_reclassification.pathogenic_next. Their rows stay in the tables under the run that wrote them.
Skipped, stored before the task was interrupted: variant_high_impact.high_impact (logistic_spark), gtex_expression.expression (ridge_spark), depmap_essentiality.essential (logistic_spark). Their rows stay in the tables under the run that wrote them.

### candidate_results

30 row(s)

| task_id | model_name | family | stage | partition | metric | value | n_rows | status | detail |
|---|---|---|---|---|---|---|---|---|---|
| variant_high_impact.high_impact | base_rate | baseline | baseline | validation | pr_auc | 0.3737 | 637728 | ok | seconds=1.7; fingerprint=4ca0b9f9e523 |
| variant_high_impact.high_impact | base_rate | baseline | baseline | validation | log_loss | 0.6611 | 637728 | ok | seconds=1.7; fingerprint=4ca0b9f9e523 |
| variant_high_impact.high_impact | base_rate | baseline | baseline | validation | calibration_error | 0.0089 | 637728 | ok | seconds=1.7; fingerprint=4ca0b9f9e523 |
| variant_high_impact.high_impact | base_rate | baseline | baseline | validation | base_rate | 0.3737 | 637728 | ok | seconds=1.7; fingerprint=4ca0b9f9e523 |
| variant_high_impact.high_impact | base_rate | baseline | baseline | validation | pred_mean | 0.3648 | 637728 | ok | seconds=1.7; fingerprint=4ca0b9f9e523 |
| variant_high_impact.high_impact | base_rate | baseline | baseline | validation | pred_positive_share | 0.0 | 637728 | ok | seconds=1.7; fingerprint=4ca0b9f9e523 |
| variant_high_impact.high_impact | base_rate | baseline | baseline | validation | pr_auc_lift | 1.0 | 637728 | ok | seconds=1.7; fingerprint=4ca0b9f9e523 |
| variant_high_impact.high_impact | gbt_spark | tabular | candidate | validation | pr_auc | 0.9749 | 637728 | ok | seconds=855.6; fingerprint=4ca0b9f9e523 |
| variant_high_impact.high_impact | gbt_spark | tabular | candidate | validation | log_loss | 0.1989 | 637728 | ok | seconds=855.6; fingerprint=4ca0b9f9e523 |
| variant_high_impact.high_impact | gbt_spark | tabular | candidate | validation | calibration_error | 0.0641 | 637728 | ok | seconds=855.6; fingerprint=4ca0b9f9e523 |
| variant_high_impact.high_impact | gbt_spark | tabular | candidate | validation | base_rate | 0.3737 | 637728 | ok | seconds=855.6; fingerprint=4ca0b9f9e523 |
| variant_high_impact.high_impact | gbt_spark | tabular | candidate | validation | pred_mean | 0.3905 | 637728 | ok | seconds=855.6; fingerprint=4ca0b9f9e523 |
| variant_high_impact.high_impact | gbt_spark | tabular | candidate | validation | pred_positive_share | 0.3759 | 637728 | ok | seconds=855.6; fingerprint=4ca0b9f9e523 |
| variant_high_impact.high_impact | gbt_spark | tabular | candidate | validation | pr_auc_lift | 2.6089 | 637728 | ok | seconds=855.6; fingerprint=4ca0b9f9e523 |
| variant_high_impact.high_impact | gbt_spark | tabular | candidate | validation | train_log_loss | 0.1982 | 637728 | ok | seconds=855.6; fingerprint=4ca0b9f9e523 |
| variant_high_impact.high_impact | gbt_spark | tabular | candidate | validation | train_pr_auc | 0.9743 | 637728 | ok | seconds=855.6; fingerprint=4ca0b9f9e523 |
| gtex_expression.expression | train_mean | baseline | baseline | validation | mae | 0.9528 | 603976 | ok | seconds=1.3; fingerprint=b7e4c00eb455 |
| gtex_expression.expression | train_mean | baseline | baseline | validation | rmse | 1.2596 | 603976 | ok | seconds=1.3; fingerprint=b7e4c00eb455 |
| gtex_expression.expression | train_mean | baseline | baseline | validation | mean_error | 0.0014 | 603976 | ok | seconds=1.3; fingerprint=b7e4c00eb455 |
| gtex_expression.expression | train_mean | baseline | baseline | validation | mean_error_relative | 0.0019 | 603976 | ok | seconds=1.3; fingerprint=b7e4c00eb455 |
| gtex_expression.expression | train_mean | baseline | baseline | validation | pred_std_ratio | 0.0 | 603976 | ok | seconds=1.3; fingerprint=b7e4c00eb455 |
| gtex_expression.expression | gbt_spark | tabular | candidate | validation |  |  |  | failed | fit_version=1; BoostingTooSlow: estimated 36840 s for 300 trees (568 s for 1 tree, 811 s for 3), probe 1379 s, limit 7200 s |
| depmap_essentiality.essential | base_rate | baseline | baseline | validation | pr_auc | 0.1016 | 3632502 | ok | seconds=1.2; fingerprint=48cff48c66fd |
| depmap_essentiality.essential | base_rate | baseline | baseline | validation | log_loss | 0.3286 | 3632502 | ok | seconds=1.2; fingerprint=48cff48c66fd |
| depmap_essentiality.essential | base_rate | baseline | baseline | validation | calibration_error | 0.0034 | 3632502 | ok | seconds=1.2; fingerprint=48cff48c66fd |
| depmap_essentiality.essential | base_rate | baseline | baseline | validation | base_rate | 0.1016 | 3632502 | ok | seconds=1.2; fingerprint=48cff48c66fd |
| depmap_essentiality.essential | base_rate | baseline | baseline | validation | pred_mean | 0.1049 | 3632502 | ok | seconds=1.2; fingerprint=48cff48c66fd |
| depmap_essentiality.essential | base_rate | baseline | baseline | validation | pred_positive_share | 0.0 | 3632502 | ok | seconds=1.2; fingerprint=48cff48c66fd |
| depmap_essentiality.essential | base_rate | baseline | baseline | validation | pr_auc_lift | 1.0 | 3632502 | ok | seconds=1.2; fingerprint=48cff48c66fd |
| depmap_essentiality.essential | gbt_spark | tabular | candidate | validation |  |  |  | failed | fit_version=1; BoostingTooSlow: estimated 53615 s for 300 trees (700 s for 1 tree, 1054 s for 3), probe 1754 s, limit 7200 s |

### task_run_context

9 row(s)

| task_id | status | smoke | frozen_delta_version | detail | recorded_at |
|---|---|---|---|---|---|
| variant_high_impact.high_impact | started | False | 220 |  | 2026-12-31 10:56:14.788276 |
| variant_high_impact.high_impact | data_ready | False | 220 |  | 2026-12-31 10:59:22.982825 |
| variant_high_impact.high_impact | finished | False | 220 | baseline_ok=True; fingerprint=4ca0b9f9e523 | 2026-12-31 11:13:46.370083 |
| gtex_expression.expression | started | False | 29 |  | 2026-12-31 11:14:15.190128 |
| gtex_expression.expression | data_ready | False | 29 |  | 2026-12-31 11:20:18.365558 |
| gtex_expression.expression | finished | False | 29 | baseline_ok=True; fingerprint=b7e4c00eb455 | 2026-12-31 11:43:25.012477 |
| depmap_essentiality.essential | started | False | 47 |  | 2026-12-31 11:43:31.906503 |
| depmap_essentiality.essential | data_ready | False | 47 |  | 2026-12-31 11:54:24.447877 |
| depmap_essentiality.essential | finished | False | 47 | baseline_ok=True; fingerprint=48cff48c66fd | 2026-12-31 12:23:46.409827 |
