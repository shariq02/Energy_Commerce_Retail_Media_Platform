# LITERATURE NOTEBOOK FINDINGS

_Merged by the findings gate from the files of the model notebooks; a section is replaced when its notebook runs again. Generated: 2027-01-02T14:38Z_

<!-- section: literature__approve__01_recommend -->
## Approval Recommendation

### model_approval

3 row(s)

| task_id | model_name | role | decision | restriction | overridden | primary_metric | validation_value | evaluated_value |
|---|---|---|---|---|---|---|---|---|
| citation_class.top_quarter | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.4836 | 0.4743 |
| citation_class.top_quarter | logistic | runner_up | not_approved |  | False | pr_auc | 0.4497 | 0.4603 |
| citation_class.top_quarter | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.2457 | 0.2456 |

<!-- section: literature__approve__02_record_decisions -->
## Approval Decisions

### model_approval

3 row(s)

| task_id | model_name | role | decision | restriction | overridden | primary_metric | validation_value | evaluated_value |
|---|---|---|---|---|---|---|---|---|
| citation_class.top_quarter | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.4836 | 0.4743 |
| citation_class.top_quarter | logistic | runner_up | not_approved |  | False | pr_auc | 0.4497 | 0.4603 |
| citation_class.top_quarter | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.2457 | 0.2456 |

<!-- section: literature__approve__03_model_cards -->
## Model Cards

1 card(s) written to src/model_cards/literature

<!-- section: literature__evaluate__01_evaluate -->
## Model Evaluation

### evaluation_results

48 row(s), first 30 shown

| task_id | model_name | stage | partition | metric | value | validation_value | n_rows | status | detail |
|---|---|---|---|---|---|---|---|---|---|
| citation_class.top_quarter | base_rate | baseline | test | pr_auc | 0.2456 | 0.2457 | 3990 | ok | on test |
| citation_class.top_quarter | base_rate | baseline | test | log_loss | 0.5575 | 0.5576 | 3990 | ok | on test |
| citation_class.top_quarter | base_rate | baseline | test | calibration_error | 0.0021 | 0.002 | 3990 | ok | on test |
| citation_class.top_quarter | base_rate | baseline | test | base_rate | 0.2456 | 0.2457 | 3990 | ok | on test |
| citation_class.top_quarter | base_rate | baseline | test | pred_mean | 0.2477 | 0.2477 | 3990 | ok | on test |
| citation_class.top_quarter | base_rate | baseline | test | pred_positive_share | 0.0 | 0.0 | 3990 | ok | on test |
| citation_class.top_quarter | base_rate | baseline | test | pr_auc_lift | 1.0 | 1.0 | 3990 | ok | on test |
| citation_class.top_quarter | base_rate | baseline | test | primary_change_relative | 0.0004 |  | 3990 | ok | on test |
| citation_class.top_quarter | base_rate | baseline | test | pred_finite_share | 1.0 |  | 3990 | ok | on test |
| citation_class.top_quarter | base_rate | baseline | test | pred_std | 0.0 |  | 3990 | ok | on test |
| citation_class.top_quarter | base_rate | baseline | test | reproduced_validation_value | 0.2457 |  | 3990 | ok | on test |
| citation_class.top_quarter | base_rate | baseline | test | reproduction_gap_relative | 0.0 |  | 3990 | ok | on test |
| citation_class.top_quarter | gbt_lightgbm | candidate | test | pr_auc | 0.4743 | 0.4836 | 3990 | ok | on test |
| citation_class.top_quarter | gbt_lightgbm | candidate | test | log_loss | 0.4962 | 0.5024 | 3990 | ok | on test |
| citation_class.top_quarter | gbt_lightgbm | candidate | test | calibration_error | 0.0744 | 0.0839 | 3990 | ok | on test |
| citation_class.top_quarter | gbt_lightgbm | candidate | test | base_rate | 0.2456 | 0.2457 | 3990 | ok | on test |
| citation_class.top_quarter | gbt_lightgbm | candidate | test | pred_mean | 0.32 | 0.3296 | 3990 | ok | on test |
| citation_class.top_quarter | gbt_lightgbm | candidate | test | pred_positive_share | 0.218 | 0.2097 | 3990 | ok | on test |
| citation_class.top_quarter | gbt_lightgbm | candidate | test | pr_auc_lift | 1.9312 | 1.968 | 3990 | ok | on test |
| citation_class.top_quarter | gbt_lightgbm | candidate | test | primary_change_relative | 0.0191 |  | 3990 | ok | on test |
| citation_class.top_quarter | gbt_lightgbm | candidate | test | skill_primary | 0.2287 |  | 3990 | ok | on test |
| citation_class.top_quarter | gbt_lightgbm | candidate | test | skill_primary_ci_low | 0.2016 |  | 3990 | ok | on test |
| citation_class.top_quarter | gbt_lightgbm | candidate | test | skill_primary_ci_high | 0.2623 |  | 3990 | ok | on test |
| citation_class.top_quarter | gbt_lightgbm | candidate | test | bootstrap_resamples_valid | 200.0 |  | 3990 | ok | on test |
| citation_class.top_quarter | gbt_lightgbm | candidate | test | bootstrap_blocks | 3990.0 |  | 3990 | ok | on test |
| citation_class.top_quarter | gbt_lightgbm | candidate | test | bootstrap_rows_used | 3990.0 |  | 3990 | ok | on test |
| citation_class.top_quarter | gbt_lightgbm | candidate | test | pred_finite_share | 1.0 |  | 3990 | ok | on test |
| citation_class.top_quarter | gbt_lightgbm | candidate | test | pred_std | 0.2225 |  | 3990 | ok | on test |
| citation_class.top_quarter | gbt_lightgbm | candidate | test | reproduced_validation_value | 0.4836 |  | 3990 | ok | on test |
| citation_class.top_quarter | gbt_lightgbm | candidate | test | reproduction_gap_relative | 0.0 |  | 3990 | ok | on test |

### evaluation_flags

_no rows for this run_

### evaluation_run_context

3 row(s)

| task_id | status | smoke | frozen_delta_version | detail | recorded_at |
|---|---|---|---|---|---|
| citation_class.top_quarter | started | False | 13 |  | 2027-01-01 20:41:19.970474 |
| citation_class.top_quarter | data_ready | False | 13 |  | 2027-01-01 20:41:23.328559 |
| citation_class.top_quarter | finished | False | 13 | baseline_ok=True; fingerprint=ee5a13af0fc2 | 2027-01-01 20:41:25.950327 |

<!-- section: literature__operate__01_reference_and_monitor -->
## Reference Profiles And Monitoring

Skipped, stored at the registered and frozen version: citation_class.top_quarter (profile). Their rows stay in the tables under the run that wrote them.

### reference_profile

_no rows for this run_

### monitoring_results

42 row(s), first 30 shown

| task_id | model_name | window_id | check_kind | subject | value | level |
|---|---|---|---|---|---|---|
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | author_count | 0.1064 | warning |
| citation_class.top_quarter | gbt_lightgbm | validation | null_rate | author_count | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | validation | out_of_range | author_count | 0.0 | info |
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | topic_count | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | validation | null_rate | topic_count | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | validation | out_of_range | topic_count | 0.0004 | info |
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | reference_count | 0.2886 | flag |
| citation_class.top_quarter | gbt_lightgbm | validation | null_rate | reference_count | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | validation | out_of_range | reference_count | 0.0004 | info |
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | abstract_length | 0.2075 | warning |
| citation_class.top_quarter | gbt_lightgbm | validation | null_rate | abstract_length | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | validation | out_of_range | abstract_length | 0.0009 | info |
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | language | 0.2343 | warning |
| citation_class.top_quarter | gbt_lightgbm | validation | null_rate | language | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | validation | unseen_category | language | 0.0 | info |
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | journal_name | 0.3494 | flag |
| citation_class.top_quarter | gbt_lightgbm | validation | null_rate | journal_name | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | validation | unseen_category | journal_name | 0.0355 | info |
| citation_class.top_quarter | gbt_lightgbm | validation | prediction_drift | __prediction__ | 0.2912 | flag |
| citation_class.top_quarter | gbt_lightgbm | validation | prediction_null_rate | __prediction__ | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | validation | prediction_out_of_range | __prediction__ | 0.0 | info |
| citation_class.top_quarter | gbt_lightgbm | held_out | feature_drift | author_count | 0.0838 | ok |
| citation_class.top_quarter | gbt_lightgbm | held_out | null_rate | author_count | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | held_out | out_of_range | author_count | 0.0 | info |
| citation_class.top_quarter | gbt_lightgbm | held_out | feature_drift | topic_count | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | held_out | null_rate | topic_count | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | held_out | out_of_range | topic_count | 0.0 | info |
| citation_class.top_quarter | gbt_lightgbm | held_out | feature_drift | reference_count | 0.2352 | warning |
| citation_class.top_quarter | gbt_lightgbm | held_out | null_rate | reference_count | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | held_out | out_of_range | reference_count | 0.0003 | info |

### monitoring_flags

11 row(s)

| task_id | model_name | window_id | check_kind | subject | level | value | threshold |
|---|---|---|---|---|---|---|---|
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | author_count | warning | 0.1064 | 0.1 |
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | reference_count | flag | 0.2886 | 0.25 |
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | abstract_length | warning | 0.2075 | 0.1 |
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | language | warning | 0.2343 | 0.1 |
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | journal_name | flag | 0.3494 | 0.25 |
| citation_class.top_quarter | gbt_lightgbm | validation | prediction_drift | __prediction__ | flag | 0.2912 | 0.25 |
| citation_class.top_quarter | gbt_lightgbm | held_out | feature_drift | reference_count | warning | 0.2352 | 0.1 |
| citation_class.top_quarter | gbt_lightgbm | held_out | feature_drift | abstract_length | flag | 0.3763 | 0.25 |
| citation_class.top_quarter | gbt_lightgbm | held_out | feature_drift | language | warning | 0.1089 | 0.1 |
| citation_class.top_quarter | gbt_lightgbm | held_out | feature_drift | journal_name | flag | 0.3364 | 0.25 |
| citation_class.top_quarter | gbt_lightgbm | held_out | prediction_drift | __prediction__ | warning | 0.2004 | 0.1 |

### model_predictions

6269 row(s), first 30 shown

| task_id | model_name | window_id | row_key | prediction |
|---|---|---|---|---|
| citation_class.top_quarter | gbt_lightgbm | held_out | W2904234092 | 0.0072 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4293196716 | 0.0848 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4295101719 | 0.0669 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4381431699 | 0.0637 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4390876685 | 0.1207 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4391378746 | 0.1605 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4391607590 | 0.1136 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4391880089 | 0.1647 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4392060002 | 0.0953 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4392522443 | 0.1587 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4392617930 | 0.4239 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4392713417 | 0.0805 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4392715966 | 0.012 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4392769386 | 0.0232 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4392823108 | 0.0865 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4393084949 | 0.0068 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4393118168 | 0.2636 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4393168665 | 0.2181 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4393411575 | 0.0469 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4393865130 | 0.2715 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4394599128 | 0.0289 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4394722959 | 0.0348 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4394852473 | 0.0155 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4394974152 | 0.0585 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4395040314 | 0.1002 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4395048288 | 0.1385 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4395450834 | 0.0117 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4395468537 | 0.0162 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4395470813 | 0.0078 |
| citation_class.top_quarter | gbt_lightgbm | held_out | W4395955816 | 0.124 |

<!-- section: literature__operate__02_performance_and_triggers -->
## Performance And Triggers

### monitoring_results

43 row(s), first 30 shown

| task_id | model_name | window_id | check_kind | subject | value | level |
|---|---|---|---|---|---|---|
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | author_count | 0.1064 | warning |
| citation_class.top_quarter | gbt_lightgbm | validation | null_rate | author_count | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | validation | out_of_range | author_count | 0.0 | info |
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | topic_count | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | validation | null_rate | topic_count | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | validation | out_of_range | topic_count | 0.0004 | info |
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | reference_count | 0.2886 | flag |
| citation_class.top_quarter | gbt_lightgbm | validation | null_rate | reference_count | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | validation | out_of_range | reference_count | 0.0004 | info |
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | abstract_length | 0.2075 | warning |
| citation_class.top_quarter | gbt_lightgbm | validation | null_rate | abstract_length | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | validation | out_of_range | abstract_length | 0.0009 | info |
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | language | 0.2343 | warning |
| citation_class.top_quarter | gbt_lightgbm | validation | null_rate | language | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | validation | unseen_category | language | 0.0 | info |
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | journal_name | 0.3494 | flag |
| citation_class.top_quarter | gbt_lightgbm | validation | null_rate | journal_name | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | validation | unseen_category | journal_name | 0.0355 | info |
| citation_class.top_quarter | gbt_lightgbm | validation | prediction_drift | __prediction__ | 0.2912 | flag |
| citation_class.top_quarter | gbt_lightgbm | validation | prediction_null_rate | __prediction__ | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | validation | prediction_out_of_range | __prediction__ | 0.0 | info |
| citation_class.top_quarter | gbt_lightgbm | held_out | feature_drift | author_count | 0.0838 | ok |
| citation_class.top_quarter | gbt_lightgbm | held_out | null_rate | author_count | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | held_out | out_of_range | author_count | 0.0 | info |
| citation_class.top_quarter | gbt_lightgbm | held_out | feature_drift | topic_count | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | held_out | null_rate | topic_count | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | held_out | out_of_range | topic_count | 0.0 | info |
| citation_class.top_quarter | gbt_lightgbm | held_out | feature_drift | reference_count | 0.2352 | warning |
| citation_class.top_quarter | gbt_lightgbm | held_out | null_rate | reference_count | 0.0 | ok |
| citation_class.top_quarter | gbt_lightgbm | held_out | out_of_range | reference_count | 0.0003 | info |

### monitoring_flags

11 row(s)

| task_id | model_name | window_id | check_kind | subject | level | value | threshold |
|---|---|---|---|---|---|---|---|
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | author_count | warning | 0.1064 | 0.1 |
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | reference_count | flag | 0.2886 | 0.25 |
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | abstract_length | warning | 0.2075 | 0.1 |
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | language | warning | 0.2343 | 0.1 |
| citation_class.top_quarter | gbt_lightgbm | validation | feature_drift | journal_name | flag | 0.3494 | 0.25 |
| citation_class.top_quarter | gbt_lightgbm | validation | prediction_drift | __prediction__ | flag | 0.2912 | 0.25 |
| citation_class.top_quarter | gbt_lightgbm | held_out | feature_drift | reference_count | warning | 0.2352 | 0.1 |
| citation_class.top_quarter | gbt_lightgbm | held_out | feature_drift | abstract_length | flag | 0.3763 | 0.25 |
| citation_class.top_quarter | gbt_lightgbm | held_out | feature_drift | language | warning | 0.1089 | 0.1 |
| citation_class.top_quarter | gbt_lightgbm | held_out | feature_drift | journal_name | flag | 0.3364 | 0.25 |
| citation_class.top_quarter | gbt_lightgbm | held_out | prediction_drift | __prediction__ | warning | 0.2004 | 0.1 |

### monitoring_triggers

1 row(s)

| task_id | model_name | trigger_kind | source | condition | value | threshold |
|---|---|---|---|---|---|---|
| citation_class.top_quarter | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 0.3763 | 0.25 |

<!-- section: literature__register__01_register_models -->
## Register Models

### model_registry

_no rows for this run_

<!-- section: literature__register__02_reproducibility -->
## Reproducibility Check

Skipped, passed earlier at the same version on this processor type: citation_class.top_quarter (gbt_lightgbm), citation_class.top_quarter (base_rate). Their rows stay in the tables under the run that wrote them.

### registry_check

_no rows for this run_

<!-- section: literature__setup__02_model_setup -->
## Model Setup

### evaluation_spec

11 row(s)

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

<!-- section: literature__train__01_train -->
## Model Training

### candidate_results

25 row(s)

| task_id | model_name | family | stage | partition | metric | value | n_rows | status | detail |
|---|---|---|---|---|---|---|---|---|---|
| citation_class.top_quarter | base_rate | baseline | baseline | validation | pr_auc | 0.2457 | 2279 | ok | seconds=1.3; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | base_rate | baseline | baseline | validation | log_loss | 0.5576 | 2279 | ok | seconds=1.3; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | base_rate | baseline | baseline | validation | calibration_error | 0.002 | 2279 | ok | seconds=1.3; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | base_rate | baseline | baseline | validation | base_rate | 0.2457 | 2279 | ok | seconds=1.3; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | base_rate | baseline | baseline | validation | pred_mean | 0.2477 | 2279 | ok | seconds=1.3; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | base_rate | baseline | baseline | validation | pred_positive_share | 0.0 | 2279 | ok | seconds=1.3; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | base_rate | baseline | baseline | validation | pr_auc_lift | 1.0 | 2279 | ok | seconds=1.3; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | logistic | tabular | candidate | validation | pr_auc | 0.4497 | 2279 | ok | seconds=2.4; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | logistic | tabular | candidate | validation | log_loss | 0.5159 | 2279 | ok | seconds=2.4; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | logistic | tabular | candidate | validation | calibration_error | 0.0908 | 2279 | ok | seconds=2.4; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | logistic | tabular | candidate | validation | base_rate | 0.2457 | 2279 | ok | seconds=2.4; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | logistic | tabular | candidate | validation | pred_mean | 0.3366 | 2279 | ok | seconds=2.4; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | logistic | tabular | candidate | validation | pred_positive_share | 0.1764 | 2279 | ok | seconds=2.4; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | logistic | tabular | candidate | validation | pr_auc_lift | 1.83 | 2279 | ok | seconds=2.4; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | logistic | tabular | candidate | validation | train_pr_auc | 0.462 | 2279 | ok | seconds=2.4; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | logistic | tabular | candidate | validation | train_log_loss | 0.4849 | 2279 | ok | seconds=2.4; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | gbt_lightgbm | tabular | candidate | validation | pr_auc | 0.4836 | 2279 | ok | seconds=3.2; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | gbt_lightgbm | tabular | candidate | validation | log_loss | 0.5024 | 2279 | ok | seconds=3.2; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | gbt_lightgbm | tabular | candidate | validation | calibration_error | 0.0839 | 2279 | ok | seconds=3.2; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | gbt_lightgbm | tabular | candidate | validation | base_rate | 0.2457 | 2279 | ok | seconds=3.2; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | gbt_lightgbm | tabular | candidate | validation | pred_mean | 0.3296 | 2279 | ok | seconds=3.2; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | gbt_lightgbm | tabular | candidate | validation | pred_positive_share | 0.2097 | 2279 | ok | seconds=3.2; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | gbt_lightgbm | tabular | candidate | validation | pr_auc_lift | 1.968 | 2279 | ok | seconds=3.2; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | gbt_lightgbm | tabular | candidate | validation | train_pr_auc | 0.7437 | 2279 | ok | seconds=3.2; fingerprint=8a5cd09cfbdd |
| citation_class.top_quarter | gbt_lightgbm | tabular | candidate | validation | train_log_loss | 0.3543 | 2279 | ok | seconds=3.2; fingerprint=8a5cd09cfbdd |

### task_run_context

3 row(s)

| task_id | status | smoke | frozen_delta_version | detail | recorded_at |
|---|---|---|---|---|---|
| citation_class.top_quarter | started | False | 13 |  | 2026-12-31 13:50:16.683507 |
| citation_class.top_quarter | data_ready | False | 13 |  | 2026-12-31 13:50:22.733622 |
| citation_class.top_quarter | finished | False | 13 | baseline_ok=True; fingerprint=8a5cd09cfbdd | 2026-12-31 13:50:36.533298 |
