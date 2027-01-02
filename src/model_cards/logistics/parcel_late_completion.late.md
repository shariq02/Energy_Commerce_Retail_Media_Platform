# Model card: parcel_late_completion.late

_model `gbt_lightgbm`, dataset `parcel_late_completion`, frozen version 61, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_completed_after_window`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a parcel pickup task is completed after its time window
- target `target_is_completed_after_window`, dataset `parcel_late_completion`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 919433 rows, columns 16, rows by partition {'test': 919433}
- held-out read: partition test, frozen_delta_version 61, rows 919433, groups 3668
- frame: 971868 rows, columns 16, rows by partition {'validation': 971868}

## Training

- model family: gbt_lightgbm; MLflow run `e322b65c73ca4c97b9350d42e45cbb2e`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.02035 | 0.017 | 0.02035 |
| calibration_error | 0.001455 | 0.001158 | 0.001542 |
| log_loss | 0.09196 | 0.07926 | 0.09946 |
| pr_auc | 0.05882 | 0.05423 | 0.02035 |
| pr_auc_lift | 2.89 | 3.189 | 1 |
| primary_change_relative | -0.08451 |  | -0.1967 |
| skill_primary | 0.03847 |  |  |
| skill_primary_ci_high | 0.04444 |  |  |
| skill_primary_ci_low | 0.006922 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.017, held-out 0.02035 on `pr_auc`
