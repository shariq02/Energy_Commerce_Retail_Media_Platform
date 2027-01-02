# Model card: benchmark_clinvar_vs_benign.label

_model `gbt_lightgbm`, dataset `benchmark_clinvar_vs_benign`, frozen version 353, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_label_integer`
- baseline fallback: `base_rate`

## Intended use

- separates ClinVar variants from benign variants on a benchmark set
- target `target_label_integer`, dataset `benchmark_clinvar_vs_benign`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 8007 rows, columns 22, rows by partition {'test': 8007}
- held-out read: partition test, frozen_delta_version 353, rows 8007, groups 1180
- frame: 7120 rows, columns 22, rows by partition {'validation': 7120}

## Training

- model family: gbt_lightgbm; MLflow run `704f4757873f49889344174a231e46b5`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.4339 | 0.4667 | 0.4339 |
| calibration_error | 0.007031 | 0.02275 | 0.007292 |
| log_loss | 0.332 | 0.3411 | 0.6845 |
| pr_auc | 0.9095 | 0.9204 | 0.4339 |
| pr_auc_lift | 2.096 | 1.972 | 1 |
| primary_change_relative | 0.01187 |  | 0.07037 |
| skill_primary | 0.4756 |  |  |
| skill_primary_ci_high | 0.5126 |  |  |
| skill_primary_ci_low | 0.4283 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.4667, held-out 0.4339 on `pr_auc`
