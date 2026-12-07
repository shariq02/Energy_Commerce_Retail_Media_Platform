# GENOMICS NOTEBOOK FINDINGS

_Merged by the findings gate from the files of the model notebooks; a section is replaced when its notebook runs again. Generated: 2026-12-07T20:49Z_

<!-- section: genomics__approve__01_recommend -->
## Approval Recommendation

### model_approval

75 row(s), first 30 shown

| task_id | model_name | role | decision | restriction | overridden | primary_metric | validation_value | evaluated_value |
|---|---|---|---|---|---|---|---|---|
| variant_pathogenicity.pathogenic | gbt_lightgbm | selected | not_approved |  | False | pr_auc | 0.9961 | 0.9905 |
| variant_pathogenicity.pathogenic | logistic | runner_up | not_approved |  | False | pr_auc | 0.9883 | 0.9694 |
| variant_pathogenicity.pathogenic | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.2092 | 0.2315 |
| variant_high_impact.high_impact | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.9874 | 0.9876 |
| variant_high_impact.high_impact | logistic | runner_up | not_approved |  | False | pr_auc | 0.9773 | 0.9754 |
| variant_high_impact.high_impact | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.3754 | 0.3627 |
| variant_carrier_screening.carrier | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.6498 | 0.647 |
| variant_carrier_screening.carrier | logistic | runner_up | not_approved |  | False | pr_auc | 0.47 | 0.4702 |
| variant_carrier_screening.carrier | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.0903 | 0.0887 |
| variant_actionable_rare.actionable | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.9456 | 0.9505 |
| variant_actionable_rare.actionable | logistic | runner_up | not_approved |  | False | pr_auc | 0.8253 | 0.8501 |
| variant_actionable_rare.actionable | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.0138 | 0.0149 |
| structural_variant_disruption.disruption | gbt_lightgbm | selected | not_approved |  | False | pr_auc | 0.9998 | 0.9998 |
| structural_variant_disruption.disruption | logistic | runner_up | not_approved |  | False | pr_auc | 0.9994 | 0.9994 |
| structural_variant_disruption.disruption | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.8285 | 0.8287 |
| gene_pharmacogene.pharmacogene | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.9937 | 0.9939 |
| gene_pharmacogene.pharmacogene | logistic | runner_up | not_approved |  | False | pr_auc | 0.9777 | 0.9803 |
| gene_pharmacogene.pharmacogene | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.1086 | 0.1096 |
| gene_cancer_role.cancer_role | gbt_lightgbm | selected | approved |  | False | balanced_accuracy | 0.8474 | 0.8598 |
| gene_cancer_role.cancer_role | logistic_numeric | runner_up | not_approved |  | False | balanced_accuracy | 0.8018 | 0.8442 |
| gene_cancer_role.cancer_role | majority_class | baseline_fallback | approved |  | False | balanced_accuracy | 0.3333 | 0.3333 |
| benchmark_clinvar_vs_benign.label | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.9204 | 0.9089 |
| benchmark_clinvar_vs_benign.label | logistic | runner_up | not_approved |  | False | pr_auc | 0.9188 | 0.907 |
| benchmark_clinvar_vs_benign.label | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.4667 | 0.4339 |
| benchmark_gnomad_balanced.label | logistic | selected | approved_with_conditions |  | False | pr_auc | 0.5 | 0.4992 |
| benchmark_gnomad_balanced.label | gbt_lightgbm | runner_up | not_approved |  | False | pr_auc | 0.4993 | 0.4994 |
| benchmark_gnomad_balanced.label | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.5 | 0.4992 |
| benchmark_proteingym_clinical.label | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.7406 | 0.7472 |
| benchmark_proteingym_clinical.label | logistic | runner_up | not_approved |  | False | pr_auc | 0.7062 | 0.6875 |
| benchmark_proteingym_clinical.label | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.4891 | 0.5181 |

<!-- section: genomics__approve__02_record_decisions -->
## Approval Decisions

### model_approval

75 row(s), first 30 shown

| task_id | model_name | role | decision | restriction | overridden | primary_metric | validation_value | evaluated_value |
|---|---|---|---|---|---|---|---|---|
| variant_pathogenicity.pathogenic | gbt_lightgbm | selected | not_approved |  | False | pr_auc | 0.9961 | 0.9905 |
| variant_pathogenicity.pathogenic | logistic | runner_up | not_approved |  | False | pr_auc | 0.9883 | 0.9694 |
| variant_pathogenicity.pathogenic | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.2092 | 0.2315 |
| variant_high_impact.high_impact | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.9874 | 0.9876 |
| variant_high_impact.high_impact | logistic | runner_up | not_approved |  | False | pr_auc | 0.9773 | 0.9754 |
| variant_high_impact.high_impact | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.3754 | 0.3627 |
| variant_carrier_screening.carrier | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.6498 | 0.647 |
| variant_carrier_screening.carrier | logistic | runner_up | not_approved |  | False | pr_auc | 0.47 | 0.4702 |
| variant_carrier_screening.carrier | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.0903 | 0.0887 |
| variant_actionable_rare.actionable | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.9456 | 0.9505 |
| variant_actionable_rare.actionable | logistic | runner_up | not_approved |  | False | pr_auc | 0.8253 | 0.8501 |
| variant_actionable_rare.actionable | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.0138 | 0.0149 |
| structural_variant_disruption.disruption | gbt_lightgbm | selected | not_approved |  | False | pr_auc | 0.9998 | 0.9998 |
| structural_variant_disruption.disruption | logistic | runner_up | not_approved |  | False | pr_auc | 0.9994 | 0.9994 |
| structural_variant_disruption.disruption | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.8285 | 0.8287 |
| gene_pharmacogene.pharmacogene | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.9937 | 0.9939 |
| gene_pharmacogene.pharmacogene | logistic | runner_up | not_approved |  | False | pr_auc | 0.9777 | 0.9803 |
| gene_pharmacogene.pharmacogene | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.1086 | 0.1096 |
| gene_cancer_role.cancer_role | gbt_lightgbm | selected | approved |  | False | balanced_accuracy | 0.8474 | 0.8598 |
| gene_cancer_role.cancer_role | logistic_numeric | runner_up | not_approved |  | False | balanced_accuracy | 0.8018 | 0.8442 |
| gene_cancer_role.cancer_role | majority_class | baseline_fallback | approved |  | False | balanced_accuracy | 0.3333 | 0.3333 |
| benchmark_clinvar_vs_benign.label | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.9204 | 0.9089 |
| benchmark_clinvar_vs_benign.label | logistic | runner_up | not_approved |  | False | pr_auc | 0.9188 | 0.907 |
| benchmark_clinvar_vs_benign.label | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.4667 | 0.4339 |
| benchmark_gnomad_balanced.label | logistic | selected | approved_with_conditions |  | False | pr_auc | 0.5 | 0.4992 |
| benchmark_gnomad_balanced.label | gbt_lightgbm | runner_up | not_approved |  | False | pr_auc | 0.4993 | 0.4994 |
| benchmark_gnomad_balanced.label | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.5 | 0.4992 |
| benchmark_proteingym_clinical.label | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.7406 | 0.7472 |
| benchmark_proteingym_clinical.label | logistic | runner_up | not_approved |  | False | pr_auc | 0.7062 | 0.6875 |
| benchmark_proteingym_clinical.label | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.4891 | 0.5181 |

<!-- section: genomics__approve__03_model_cards -->
## Model Cards

19 card(s) written to src/model_cards/genomics

<!-- section: genomics__evaluate__01_evaluate -->
## Model Evaluation

### evaluation_results

1772 row(s), first 30 shown

| task_id | model_name | stage | partition | metric | value | validation_value | n_rows | status | detail |
|---|---|---|---|---|---|---|---|---|---|
| variant_pathogenicity.pathogenic | base_rate | baseline | test | pr_auc | 0.2315 | 0.2092 | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | log_loss | 0.5435 | 0.513 | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | calibration_error | 0.0282 | 0.0058 | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | base_rate | 0.2315 | 0.2092 | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | pred_mean | 0.2034 | 0.2034 | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | pred_positive_share | 0.0 | 0.0 | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | pr_auc_lift | 1.0 | 1.0 | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | primary_change_relative | -0.1067 |  | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | pred_finite_share | 1.0 |  | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | pred_std | 0.0 |  | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | reproduced_validation_value | 0.2092 |  | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | base_rate | baseline | test | reproduction_gap_relative | 0.0 |  | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | gbt_lightgbm | candidate | test | pr_auc | 0.9905 | 0.9961 | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | gbt_lightgbm | candidate | test | log_loss | 0.0687 | 0.0318 | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | gbt_lightgbm | candidate | test | calibration_error | 0.013 | 0.0022 | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | gbt_lightgbm | candidate | test | base_rate | 0.2315 | 0.2092 | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | gbt_lightgbm | candidate | test | pred_mean | 0.2204 | 0.2114 | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | gbt_lightgbm | candidate | test | pred_positive_share | 0.2178 | 0.2105 | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | gbt_lightgbm | candidate | test | pr_auc_lift | 4.2783 | 4.7611 | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | gbt_lightgbm | candidate | test | primary_change_relative | 0.0055 |  | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | gbt_lightgbm | candidate | test | skill_primary | 0.759 |  | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | gbt_lightgbm | candidate | test | skill_primary_ci_low | 0.6434 |  | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | gbt_lightgbm | candidate | test | skill_primary_ci_high | 0.8278 |  | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | gbt_lightgbm | candidate | test | bootstrap_resamples_valid | 200.0 |  | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | gbt_lightgbm | candidate | test | bootstrap_blocks | 830.0 |  | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | gbt_lightgbm | candidate | test | bootstrap_rows_used | 111885.0 |  | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | gbt_lightgbm | candidate | test | pred_finite_share | 1.0 |  | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | gbt_lightgbm | candidate | test | pred_std | 0.4029 |  | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | gbt_lightgbm | candidate | test | reproduced_validation_value | 0.9961 |  | 314548 | ok | on test |
| variant_pathogenicity.pathogenic | gbt_lightgbm | candidate | test | reproduction_gap_relative | 0.0 |  | 314548 | ok | on test |

### evaluation_flags

_no rows for this run_

### evaluation_run_context

81 row(s), first 30 shown

| task_id | status | smoke | frozen_delta_version | detail | recorded_at |
|---|---|---|---|---|---|
| variant_pathogenicity.pathogenic | started | False | 121 |  | 2026-12-07 17:23:24.101900 |
| variant_pathogenicity.pathogenic | data_ready | False | 121 |  | 2026-12-07 17:23:28.975307 |
| variant_pathogenicity.pathogenic | finished | False | 121 | baseline_ok=True; fingerprint=95a91773b548 | 2026-12-07 17:23:58.915506 |
| variant_high_impact.high_impact | started | False | 121 |  | 2026-12-07 17:24:58.674547 |
| variant_high_impact.high_impact | data_ready | False | 121 |  | 2026-12-07 17:25:03.444584 |
| variant_high_impact.high_impact | finished | False | 121 | baseline_ok=True; fingerprint=231cb94eef43 | 2026-12-07 17:25:49.502501 |
| variant_carrier_screening.carrier | started | False | 121 |  | 2026-12-07 17:26:24.906601 |
| variant_carrier_screening.carrier | data_ready | False | 121 |  | 2026-12-07 17:26:29.416632 |
| variant_carrier_screening.carrier | finished | False | 121 | baseline_ok=True; fingerprint=228817773064 | 2026-12-07 17:26:56.929945 |
| variant_actionable_rare.actionable | started | False | 121 |  | 2026-12-07 17:27:28.040061 |
| variant_actionable_rare.actionable | data_ready | False | 121 |  | 2026-12-07 17:27:32.705237 |
| variant_actionable_rare.actionable | finished | False | 121 | baseline_ok=True; fingerprint=f171f0d94e9d | 2026-12-07 17:27:57.211717 |
| structural_variant_disruption.disruption | started | False | 121 |  | 2026-12-07 17:28:13.217862 |
| structural_variant_disruption.disruption | data_ready | False | 121 |  | 2026-12-07 17:28:17.612592 |
| structural_variant_disruption.disruption | finished | False | 121 | baseline_ok=True; fingerprint=a58391e315b8 | 2026-12-07 17:28:22.776233 |
| gene_pharmacogene.pharmacogene | started | False | 51 |  | 2026-12-07 17:28:41.818261 |
| gene_pharmacogene.pharmacogene | data_ready | False | 51 |  | 2026-12-07 17:28:46.208387 |
| gene_pharmacogene.pharmacogene | finished | False | 51 | baseline_ok=True; fingerprint=3175abc47ec2 | 2026-12-07 17:29:03.260761 |
| gene_cancer_role.cancer_role | started | False | 51 |  | 2026-12-07 17:29:17.654466 |
| gene_cancer_role.cancer_role | data_ready | False | 51 |  | 2026-12-07 17:29:23.661480 |
| gene_cancer_role.cancer_role | finished | False | 51 | baseline_ok=True; fingerprint=608fa459d230 | 2026-12-07 17:29:35.743613 |
| benchmark_clinvar_vs_benign.label | started | False | 193 |  | 2026-12-07 17:29:49.228479 |
| benchmark_clinvar_vs_benign.label | data_ready | False | 193 |  | 2026-12-07 17:29:53.709414 |
| benchmark_clinvar_vs_benign.label | finished | False | 193 | baseline_ok=True; fingerprint=831fa33fa998 | 2026-12-07 17:29:57.195622 |
| benchmark_gnomad_balanced.label | started | False | 193 |  | 2026-12-07 17:30:25.057854 |
| benchmark_gnomad_balanced.label | data_ready | False | 193 |  | 2026-12-07 17:30:31.289855 |
| benchmark_gnomad_balanced.label | finished | False | 193 | baseline_ok=True; fingerprint=b898800ddc95 | 2026-12-07 17:30:46.396330 |
| benchmark_proteingym_clinical.label | started | False | 193 |  | 2026-12-07 17:30:59.722001 |
| benchmark_proteingym_clinical.label | data_ready | False | 193 |  | 2026-12-07 17:31:04.459997 |
| benchmark_proteingym_clinical.label | finished | False | 193 | baseline_ok=True; fingerprint=9b93cfd509e9 | 2026-12-07 17:31:08.251999 |

<!-- section: genomics__operate__01_reference_and_monitor -->
## Reference Profiles And Monitoring

### reference_profile

2613 row(s), first 30 shown

| task_id | model_name | subject | value_kind | n_rows | null_rate |
|---|---|---|---|---|---|
| allele_frequency.frequency | gbt_lightgbm | assembly | categorical | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | contig | numeric | 100000 | 0.0284 |
| allele_frequency.frequency | gbt_lightgbm | position | numeric | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | reference_allele | categorical | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | alternate_allele | categorical | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | in_clinvar | numeric | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | in_gnomad | numeric | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | in_alphamissense | numeric | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | in_cadd | numeric | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | in_dbvar | numeric | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | in_pharmgkb | numeric | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | in_long_range_pathogenic_coding | numeric | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | in_long_range_pathogenic_non_coding | numeric | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | in_long_range_causal_eqtl | numeric | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | in_clinvar_vs_benign | numeric | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | in_gnomad_balanced | numeric | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | in_gnomad_mtdna | numeric | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | in_thousand_genomes | numeric | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | variant_type | categorical | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | origin | categorical | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | allele_class | categorical | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | cancer_variant_priority | categorical | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | clinical_actionability | categorical | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | clinical_impact_priority | categorical | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | clinical_significance_label | categorical | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | clinvar_first_snapshot | categorical | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | clinvar_last_snapshot | categorical | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | conservation_impact_class | categorical | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | disease_specific_priority | categorical | 100000 | 0.0 |
| allele_frequency.frequency | gbt_lightgbm | domain_impact_severity | categorical | 100000 | 0.0 |

### monitoring_results

15678 row(s), first 30 shown

| task_id | model_name | window_id | check_kind | subject | value | level |
|---|---|---|---|---|---|---|
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | assembly | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | assembly | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | unseen_category | assembly | 0.0 | info |
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | contig | 0.004 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | contig | 0.027 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | out_of_range | contig | 0.0 | info |
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | position | 0.0105 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | position | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | out_of_range | position | 0.0 | info |
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | reference_allele | 0.0005 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | reference_allele | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | unseen_category | reference_allele | 0.015 | info |
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | alternate_allele | 0.0012 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | alternate_allele | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | unseen_category | alternate_allele | 0.0214 | info |
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | in_clinvar | 0.0003 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | in_clinvar | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | out_of_range | in_clinvar | 0.0 | info |
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | in_gnomad | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | in_gnomad | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | out_of_range | in_gnomad | 0.0 | info |
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | in_alphamissense | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | in_alphamissense | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | out_of_range | in_alphamissense | 0.0 | info |
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | in_cadd | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | in_cadd | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | out_of_range | in_cadd | 0.0 | info |
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | in_dbvar | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | in_dbvar | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | out_of_range | in_dbvar | 0.0 | info |

### monitoring_flags

54 row(s), first 30 shown

| task_id | model_name | window_id | check_kind | subject | level | value | threshold |
|---|---|---|---|---|---|---|---|
| trial_termination.terminated | gbt_lightgbm | held_out | feature_drift | study_first_submitted_date | flag | 4.0694 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | held_out | feature_drift | study_first_submitted_quality_check_date | flag | 4.2725 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | held_out | feature_drift | study_first_posted_date | flag | 4.5565 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | held_out | feature_drift | study_first_posted_date_type | flag | 7.0405 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | held_out | feature_drift | start_date_type | flag | 6.4827 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | held_out | feature_drift | phase | warning | 0.1862 | 0.1 |
| trial_termination.terminated | gbt_lightgbm | held_out | feature_drift | is_fda_regulated_drug | flag | 4.7366 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | held_out | feature_drift | is_fda_regulated_device | flag | 4.7041 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | held_out | feature_drift | plan_to_share_individual_participant_data | flag | 1.0502 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | held_out | feature_drift | patient_registry | warning | 0.1259 | 0.1 |
| trial_termination.terminated | gbt_lightgbm | held_out | prediction_drift | __prediction__ | flag | 1.0539 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | study_first_submitted_date | flag | 2.0056 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | study_first_submitted_quality_check_date | flag | 2.1402 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | study_first_posted_date | flag | 2.1582 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | study_first_posted_date_type | flag | 5.0705 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | start_date_type | flag | 6.4827 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | phase | warning | 0.1608 | 0.1 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | is_fda_regulated_drug | flag | 4.7648 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | is_fda_regulated_device | flag | 4.8099 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | plan_to_share_individual_participant_data | flag | 0.9285 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | prediction_drift | __prediction__ | flag | 0.8789 | 0.25 |
| variant_high_impact.high_impact | gbt_lightgbm | held_out | feature_drift | locus_block | flag | 0.4697 | 0.25 |
| variant_high_impact.high_impact | gbt_lightgbm | held_out | null_rate | is_druggable_gene | flag | 7.479 | 5.0 |
| variant_high_impact.high_impact | gbt_lightgbm | held_out | null_rate | is_key_protein_type | flag | 5.838 | 5.0 |
| variant_high_impact.high_impact | gbt_lightgbm | held_out | feature_drift | alphamissense_pathogenicity_context | flag | 2.7737 | 0.25 |
| variant_high_impact.high_impact | gbt_lightgbm | validation | feature_drift | locus_block | flag | 0.4153 | 0.25 |
| variant_high_impact.high_impact | gbt_lightgbm | validation | null_rate | is_pharmgkb_annotated_variant | flag | 5.831 | 5.0 |
| variant_high_impact.high_impact | gbt_lightgbm | validation | feature_drift | alphamissense_pathogenicity_context | flag | 2.8403 | 0.25 |
| benchmark_pathogenic_coding.label | gbt_lightgbm | held_out | feature_drift | consequence | warning | 0.1538 | 0.1 |
| benchmark_pathogenic_coding.label | gbt_lightgbm | held_out | feature_drift | split_group | flag | 0.4088 | 0.25 |

### model_predictions

3427010 row(s), first 30 shown

| task_id | model_name | window_id | row_key | prediction |
|---|---|---|---|---|
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 124975 | 0.0196 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 126070 | 0.0519 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 126306 | 0.0108 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 126308 | 0.0525 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 126526 | 0.0392 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 126541 | 0.0022 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 126638 | 0.0138 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 127077 | 0.0045 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 127700 | 0.043 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 1290 | 0.879 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 129804 | 0.0534 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 1303 | 0.2917 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 130951 | 0.0164 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 131096 | 0.1166 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 131149 | 0.0251 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 132321 | 0.0313 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 133558 | 0.0498 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 133686 | 0.0154 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 136541 | 0.0194 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 1374 | 0.0233 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 137994 | 0.0339 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 138151 | 0.0741 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 138255 | 0.017 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 140453 | 0.0515 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 140545 | 0.0166 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 140576 | 0.022 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 140850 | 0.0039 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 140856 | 0.0166 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 140885 | 0.0438 |
| haploinsufficiency.haploinsufficient | gbt_lightgbm | validation | 140894 | 0.0221 |

<!-- section: genomics__operate__02_performance_and_triggers -->
## Performance And Triggers

### monitoring_results

15697 row(s), first 30 shown

| task_id | model_name | window_id | check_kind | subject | value | level |
|---|---|---|---|---|---|---|
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | assembly | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | assembly | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | unseen_category | assembly | 0.0 | info |
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | contig | 0.004 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | contig | 0.027 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | out_of_range | contig | 0.0 | info |
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | position | 0.0105 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | position | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | out_of_range | position | 0.0 | info |
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | reference_allele | 0.0005 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | reference_allele | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | unseen_category | reference_allele | 0.015 | info |
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | alternate_allele | 0.0012 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | alternate_allele | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | unseen_category | alternate_allele | 0.0214 | info |
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | in_clinvar | 0.0003 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | in_clinvar | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | out_of_range | in_clinvar | 0.0 | info |
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | in_gnomad | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | in_gnomad | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | out_of_range | in_gnomad | 0.0 | info |
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | in_alphamissense | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | in_alphamissense | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | out_of_range | in_alphamissense | 0.0 | info |
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | in_cadd | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | in_cadd | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | out_of_range | in_cadd | 0.0 | info |
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | in_dbvar | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | null_rate | in_dbvar | 0.0 | ok |
| allele_frequency.frequency | gbt_lightgbm | validation | out_of_range | in_dbvar | 0.0 | info |

### monitoring_flags

54 row(s), first 30 shown

| task_id | model_name | window_id | check_kind | subject | level | value | threshold |
|---|---|---|---|---|---|---|---|
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | locus_block | warning | 0.2328 | 0.1 |
| allele_frequency.frequency | gbt_lightgbm | validation | feature_drift | alphamissense_pathogenicity_context | flag | 1.7829 | 0.25 |
| allele_frequency.frequency | gbt_lightgbm | held_out | feature_drift | locus_block | warning | 0.2406 | 0.1 |
| allele_frequency.frequency | gbt_lightgbm | held_out | feature_drift | alphamissense_pathogenicity_context | flag | 1.7698 | 0.25 |
| benchmark_causal_eqtl.label | gbt_lightgbm | validation | feature_drift | split_group | flag | 0.414 | 0.25 |
| benchmark_causal_eqtl.label | gbt_lightgbm | validation | prediction_drift | __prediction__ | warning | 0.1139 | 0.1 |
| benchmark_causal_eqtl.label | gbt_lightgbm | held_out | feature_drift | split_group | flag | 0.414 | 0.25 |
| benchmark_causal_eqtl.label | gbt_lightgbm | held_out | prediction_drift | __prediction__ | warning | 0.1118 | 0.1 |
| benchmark_maps.label | gbt_lightgbm | held_out | feature_drift | protein_position | flag | 0.3141 | 0.25 |
| benchmark_maps.label | gbt_lightgbm | held_out | feature_drift | sequence_length | flag | 1.0034 | 0.25 |
| benchmark_maps.label | gbt_lightgbm | held_out | prediction_drift | __prediction__ | warning | 0.1292 | 0.1 |
| benchmark_pathogenic_coding.label | gbt_lightgbm | validation | feature_drift | split_group | flag | 0.4088 | 0.25 |
| benchmark_pathogenic_coding.label | gbt_lightgbm | validation | prediction_drift | __prediction__ | flag | 0.7349 | 0.25 |
| benchmark_pathogenic_coding.label | gbt_lightgbm | held_out | feature_drift | consequence | warning | 0.1538 | 0.1 |
| benchmark_pathogenic_coding.label | gbt_lightgbm | held_out | feature_drift | split_group | flag | 0.4088 | 0.25 |
| benchmark_pathogenic_coding.label | gbt_lightgbm | held_out | prediction_drift | __prediction__ | flag | 0.7591 | 0.25 |
| depmap_essentiality.essential | gbt_lightgbm | validation | feature_drift | paralogue_group_key | warning | 0.2007 | 0.1 |
| depmap_essentiality.essential | gbt_lightgbm | held_out | feature_drift | paralogue_group_key | warning | 0.2323 | 0.1 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | study_first_submitted_date | flag | 2.0056 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | study_first_submitted_quality_check_date | flag | 2.1402 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | study_first_posted_date | flag | 2.1582 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | study_first_posted_date_type | flag | 5.0705 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | start_date_type | flag | 6.4827 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | phase | warning | 0.1608 | 0.1 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | is_fda_regulated_drug | flag | 4.7648 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | is_fda_regulated_device | flag | 4.8099 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | feature_drift | plan_to_share_individual_participant_data | flag | 0.9285 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | validation | prediction_drift | __prediction__ | flag | 0.8789 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | held_out | feature_drift | study_first_submitted_date | flag | 4.0694 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | held_out | feature_drift | study_first_submitted_quality_check_date | flag | 4.2725 | 0.25 |

### monitoring_triggers

8 row(s)

| task_id | model_name | trigger_kind | source | condition | value | threshold |
|---|---|---|---|---|---|---|
| variant_actionable_rare.actionable | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 2.4877 | 0.25 |
| variant_carrier_screening.carrier | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 2.4839 | 0.25 |
| allele_frequency.frequency | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 1.7829 | 0.25 |
| trial_termination.terminated | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 7.0405 | 0.25 |
| benchmark_pathogenic_coding.label | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 0.7591 | 0.25 |
| variant_high_impact.high_impact | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 7.479 | 5.0 |
| benchmark_causal_eqtl.label | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 0.414 | 0.25 |
| benchmark_maps.label | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 1.0034 | 0.25 |

<!-- section: genomics__register__01_register_models -->
## Register Models

### model_registry

_no rows for this run_

<!-- section: genomics__register__02_reproducibility -->
## Reproducibility Check

### registry_check

38 row(s), first 30 shown

| task_id | model_name | role | registry_version | processor_type | reload_status | rescore_status | gap_relative | status | detail |
|---|---|---|---|---|---|---|---|---|---|
| variant_high_impact.high_impact | gbt_lightgbm | selected | 2 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| variant_high_impact.high_impact | base_rate | baseline_fallback | 2 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| variant_carrier_screening.carrier | gbt_lightgbm | selected | 2 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| variant_carrier_screening.carrier | base_rate | baseline_fallback | 2 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| variant_actionable_rare.actionable | gbt_lightgbm | selected | 2 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| variant_actionable_rare.actionable | base_rate | baseline_fallback | 2 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| gene_pharmacogene.pharmacogene | gbt_lightgbm | selected | 1 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| gene_pharmacogene.pharmacogene | base_rate | baseline_fallback | 2 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| gene_cancer_role.cancer_role | gbt_lightgbm | selected | 2 | aarch64 | ok | matched | 0.0 | passed | balanced_accuracy on validation |
| gene_cancer_role.cancer_role | majority_class | baseline_fallback | 2 | aarch64 | ok | matched | 0.0 | passed | balanced_accuracy on validation |
| benchmark_clinvar_vs_benign.label | gbt_lightgbm | selected | 1 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| benchmark_clinvar_vs_benign.label | base_rate | baseline_fallback | 2 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| benchmark_gnomad_balanced.label | logistic | selected | 1 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| benchmark_gnomad_balanced.label | base_rate | baseline_fallback | 2 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| benchmark_proteingym_clinical.label | gbt_lightgbm | selected | 2 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| benchmark_proteingym_clinical.label | base_rate | baseline_fallback | 2 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| benchmark_pathogenic_coding.label | gbt_lightgbm | selected | 2 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| benchmark_pathogenic_coding.label | base_rate | baseline_fallback | 2 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| benchmark_maps.label | gbt_lightgbm | selected | 2 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| benchmark_maps.label | base_rate | baseline_fallback | 2 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| benchmark_causal_eqtl.label | gbt_lightgbm | selected | 2 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| benchmark_causal_eqtl.label | base_rate | baseline_fallback | 2 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| allele_frequency.frequency | gbt_lightgbm | selected | 1 | aarch64 | ok | matched | 0.0 | passed | mae on validation |
| allele_frequency.frequency | train_mean | baseline_fallback | 1 | aarch64 | ok | matched | 0.0 | passed | mae on validation |
| gtex_expression.expression | gbt_lightgbm | selected | 1 | aarch64 | ok | matched | 0.0 | passed | mae on validation |
| gtex_expression.expression | train_mean | baseline_fallback | 1 | aarch64 | ok | matched | 0.0 | passed | mae on validation |
| clingen_validity.validity | gbt_lightgbm | selected | 1 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| clingen_validity.validity | base_rate | baseline_fallback | 1 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| depmap_essentiality.essential | gbt_lightgbm | selected | 1 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |
| depmap_essentiality.essential | base_rate | baseline_fallback | 1 | aarch64 | ok | matched | 0.0 | passed | pr_auc on validation |

<!-- section: genomics__setup__02_model_setup -->
## Model Setup

### evaluation_spec

21 row(s)

| dataset_id | spec_key | spec_value |
|---|---|---|
| evaluation | scoring_rule | models scored as stored, no refit, no re-selection |
| evaluation | bootstrap_resamples | 200 |
| evaluation | bootstrap_seed | 43 |
| evaluation | interval_flag | skill interval includes zero |
| evaluation | degradation_flag_relative | 0.2 |
| evaluation | min_bootstrap_blocks | 5 |
| evaluation | reproduction_tolerance_relative | 1e-06 |
| evaluation | prediction_range_share_flag | 0.1 |
| evaluation | min_segment_rows | 30 |
| evaluation | injection_seed | 43 |
| evaluation | reconstruction_event_seed | 43 |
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

6 row(s)

| parameter | parameter_value |
|---|---|
| psi_warning | 0.10 |
| psi_flag | 0.25 |
| null_rate_increase_pp | 5.0 |
| reference_bins | 10 |
| max_window_rows | 100000 |
| max_categories | 20 |

<!-- section: genomics__train__01_train -->
## Model Training

### candidate_results

1033 row(s), first 30 shown

| task_id | model_name | family | stage | partition | metric | value | n_rows | status | detail |
|---|---|---|---|---|---|---|---|---|---|
| variant_pathogenicity.pathogenic | base_rate | baseline | baseline | validation | pr_auc | 0.2092 | 180203 | ok | seconds=1.2 |
| variant_pathogenicity.pathogenic | base_rate | baseline | baseline | validation | log_loss | 0.513 | 180203 | ok | seconds=1.2 |
| variant_pathogenicity.pathogenic | base_rate | baseline | baseline | validation | calibration_error | 0.0058 | 180203 | ok | seconds=1.2 |
| variant_pathogenicity.pathogenic | base_rate | baseline | baseline | validation | base_rate | 0.2092 | 180203 | ok | seconds=1.2 |
| variant_pathogenicity.pathogenic | base_rate | baseline | baseline | validation | pred_mean | 0.2034 | 180203 | ok | seconds=1.2 |
| variant_pathogenicity.pathogenic | base_rate | baseline | baseline | validation | pred_positive_share | 0.0 | 180203 | ok | seconds=1.2 |
| variant_pathogenicity.pathogenic | base_rate | baseline | baseline | validation | pr_auc_lift | 1.0 | 180203 | ok | seconds=1.2 |
| variant_pathogenicity.pathogenic | logistic | tabular | candidate | validation | pr_auc | 0.9883 | 180203 | ok | seconds=38.6 |
| variant_pathogenicity.pathogenic | logistic | tabular | candidate | validation | log_loss | 0.0559 | 180203 | ok | seconds=38.6 |
| variant_pathogenicity.pathogenic | logistic | tabular | candidate | validation | calibration_error | 0.0047 | 180203 | ok | seconds=38.6 |
| variant_pathogenicity.pathogenic | logistic | tabular | candidate | validation | base_rate | 0.2092 | 180203 | ok | seconds=38.6 |
| variant_pathogenicity.pathogenic | logistic | tabular | candidate | validation | pred_mean | 0.2093 | 180203 | ok | seconds=38.6 |
| variant_pathogenicity.pathogenic | logistic | tabular | candidate | validation | pred_positive_share | 0.2063 | 180203 | ok | seconds=38.6 |
| variant_pathogenicity.pathogenic | logistic | tabular | candidate | validation | pr_auc_lift | 4.724 | 180203 | ok | seconds=38.6 |
| variant_pathogenicity.pathogenic | logistic | tabular | candidate | validation | train_pr_auc | 0.9895 | 180203 | ok | seconds=38.6 |
| variant_pathogenicity.pathogenic | logistic | tabular | candidate | validation | train_log_loss | 0.0515 | 180203 | ok | seconds=38.6 |
| variant_pathogenicity.pathogenic | gbt_lightgbm | tabular | candidate | validation | pr_auc | 0.9961 | 180203 | ok | seconds=45.3 |
| variant_pathogenicity.pathogenic | gbt_lightgbm | tabular | candidate | validation | log_loss | 0.0318 | 180203 | ok | seconds=45.3 |
| variant_pathogenicity.pathogenic | gbt_lightgbm | tabular | candidate | validation | calibration_error | 0.0022 | 180203 | ok | seconds=45.3 |
| variant_pathogenicity.pathogenic | gbt_lightgbm | tabular | candidate | validation | base_rate | 0.2092 | 180203 | ok | seconds=45.3 |
| variant_pathogenicity.pathogenic | gbt_lightgbm | tabular | candidate | validation | pred_mean | 0.2114 | 180203 | ok | seconds=45.3 |
| variant_pathogenicity.pathogenic | gbt_lightgbm | tabular | candidate | validation | pred_positive_share | 0.2105 | 180203 | ok | seconds=45.3 |
| variant_pathogenicity.pathogenic | gbt_lightgbm | tabular | candidate | validation | pr_auc_lift | 4.7611 | 180203 | ok | seconds=45.3 |
| variant_pathogenicity.pathogenic | gbt_lightgbm | tabular | candidate | validation | train_pr_auc | 0.9984 | 180203 | ok | seconds=45.3 |
| variant_pathogenicity.pathogenic | gbt_lightgbm | tabular | candidate | validation | train_log_loss | 0.0196 | 180203 | ok | seconds=45.3 |
| variant_high_impact.high_impact | base_rate | baseline | baseline | validation | pr_auc | 0.3754 | 158938 | ok | seconds=1.1 |
| variant_high_impact.high_impact | base_rate | baseline | baseline | validation | log_loss | 0.662 | 158938 | ok | seconds=1.1 |
| variant_high_impact.high_impact | base_rate | baseline | baseline | validation | calibration_error | 0.0096 | 158938 | ok | seconds=1.1 |
| variant_high_impact.high_impact | base_rate | baseline | baseline | validation | base_rate | 0.3754 | 158938 | ok | seconds=1.1 |
| variant_high_impact.high_impact | base_rate | baseline | baseline | validation | pred_mean | 0.3659 | 158938 | ok | seconds=1.1 |

### task_run_context

75 row(s), first 30 shown

| task_id | status | smoke | frozen_delta_version | detail | recorded_at |
|---|---|---|---|---|---|
| variant_pathogenicity.pathogenic | started | False | 121 |  | 2026-12-07 14:58:16.995018 |
| variant_pathogenicity.pathogenic | data_ready | False | 121 |  | 2026-12-07 15:01:03.429167 |
| variant_pathogenicity.pathogenic | finished | False | 121 | baseline_ok=True; fingerprint=0db31d1adbfb | 2026-12-07 15:02:30.444875 |
| variant_high_impact.high_impact | started | False | 121 |  | 2026-12-07 15:02:35.170394 |
| variant_high_impact.high_impact | data_ready | False | 121 |  | 2026-12-07 15:05:03.780887 |
| variant_high_impact.high_impact | finished | False | 121 | baseline_ok=True; fingerprint=4ca0b9f9e523 | 2026-12-07 15:06:47.175327 |
| variant_carrier_screening.carrier | started | False | 121 |  | 2026-12-07 15:06:51.318416 |
| variant_carrier_screening.carrier | data_ready | False | 121 |  | 2026-12-07 15:09:40.541146 |
| variant_carrier_screening.carrier | finished | False | 121 | baseline_ok=True; fingerprint=0948756ece15 | 2026-12-07 15:11:06.041201 |
| variant_actionable_rare.actionable | started | False | 121 |  | 2026-12-07 15:11:10.490829 |
| variant_actionable_rare.actionable | data_ready | False | 121 |  | 2026-12-07 15:13:13.042829 |
| variant_actionable_rare.actionable | finished | False | 121 | baseline_ok=True; fingerprint=a2320d8a4fc1 | 2026-12-07 15:14:13.195455 |
| structural_variant_disruption.disruption | started | False | 121 |  | 2026-12-07 15:14:17.107702 |
| structural_variant_disruption.disruption | data_ready | False | 121 |  | 2026-12-07 15:14:28.637569 |
| structural_variant_disruption.disruption | finished | False | 121 | baseline_ok=True; fingerprint=5ea285a785ea | 2026-12-07 15:14:57.920375 |
| gene_pharmacogene.pharmacogene | started | False | 51 |  | 2026-12-07 15:15:01.974745 |
| gene_pharmacogene.pharmacogene | data_ready | False | 51 |  | 2026-12-07 15:15:46.420393 |
| gene_pharmacogene.pharmacogene | finished | False | 51 | baseline_ok=True; fingerprint=0f07eeae0a52 | 2026-12-07 15:18:44.325625 |
| gene_cancer_role.cancer_role | started | False | 51 |  | 2026-12-07 15:18:48.343758 |
| gene_cancer_role.cancer_role | data_ready | False | 51 |  | 2026-12-07 15:19:06.487726 |
| gene_cancer_role.cancer_role | finished | False | 51 | baseline_ok=True; fingerprint=a1c075dbb569 | 2026-12-07 15:20:38.737548 |
| benchmark_clinvar_vs_benign.label | started | False | 193 |  | 2026-12-07 15:20:42.755216 |
| benchmark_clinvar_vs_benign.label | data_ready | False | 193 |  | 2026-12-07 15:20:51.687733 |
| benchmark_clinvar_vs_benign.label | finished | False | 193 | baseline_ok=True; fingerprint=c446ad643806 | 2026-12-07 15:21:03.426221 |
| benchmark_gnomad_balanced.label | started | False | 193 |  | 2026-12-07 15:21:11.369611 |
| benchmark_gnomad_balanced.label | data_ready | False | 193 |  | 2026-12-07 15:22:03.631905 |
| benchmark_gnomad_balanced.label | finished | False | 193 | baseline_ok=True; fingerprint=f458382c350d | 2026-12-07 15:22:44.541729 |
| benchmark_proteingym_clinical.label | started | False | 193 |  | 2026-12-07 15:22:48.194989 |
| benchmark_proteingym_clinical.label | data_ready | False | 193 |  | 2026-12-07 15:22:56.699634 |
| benchmark_proteingym_clinical.label | finished | False | 193 | baseline_ok=True; fingerprint=e9400cd746c9 | 2026-12-07 15:23:09.080861 |
