# Model card: allele_frequency.frequency

_model `gbt_spark`, dataset `allele_frequency`, frozen version 46, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_log_allele_frequency`
- baseline fallback: `train_mean`

## Intended use

- estimates the log10 of the population allele frequency of a variant
- target `target_log_allele_frequency`, dataset `allele_frequency`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- held-out read: partition test, frozen_delta_version 46, rows 430151, groups 25953

## Training

- model family: gbt_spark; MLflow run `160f3f772902401abfa7f681da63311f`
- parameters: {'row_fraction': 1.0, 'path': 'spark_all_rows', 'spec_model': 'gbt_lightgbm', 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_spark held-out | gbt_spark validation | train_mean held-out |
|---|---|---|---|
| mae | 0.4147 | 0.4213 | 0.8247 |
| mean_error | -0.01019 | 0.002451 | 0.02163 |
| mean_error_relative | -0.002343 | 0.0005656 | 0.004972 |
| primary_change_relative | -0.01571 |  | -0.01935 |
| rmse | 0.5955 | 0.606 | 1.151 |
| skill_mae | 0.4972 | 0.499 |  |
| skill_primary | 0.4972 |  |  |
| skill_primary_ci_high | 0.5042 |  |  |
| skill_primary_ci_low | 0.4892 |  |  |
| skill_rmse | 0.4826 | 0.4841 |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `train_mean`: validation 0.841, held-out 0.8247 on `mae`
