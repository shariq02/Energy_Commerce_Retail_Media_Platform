# Model card: parcel_duration.minutes

_model `gbt_spark`, dataset `parcel_duration`, frozen version 61, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_completion_minutes`
- baseline fallback: `train_mean`

## Intended use

- estimates the minutes from the acceptance to the completion of a parcel task
- target `target_completion_minutes`, dataset `parcel_duration`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- held-out read: partition test, frozen_delta_version 61, rows 1656614, groups 3930

## Training

- model family: gbt_spark; MLflow run `95f66553929b4b849c3b3f70c698ed82`
- parameters: {'row_fraction': 1.0, 'path': 'spark_all_rows', 'spec_model': 'gbt_lightgbm', 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_spark held-out | gbt_spark validation | train_mean held-out |
|---|---|---|---|
| mae | 169.9 | 167.8 | 177.3 |
| mean_error | 3.941 | 4.833 | 4.998 |
| mean_error_relative | 0.01922 | 0.02391 | 0.02437 |
| primary_change_relative | 0.01273 |  | 0.01316 |
| rmse | 525.5 | 451.1 | 533.9 |
| skill_mae | 0.04158 | 0.04117 |  |
| skill_primary | 0.04158 |  |  |
| skill_primary_ci_high | 0.05882 |  |  |
| skill_primary_ci_low | 0.02506 |  |  |
| skill_rmse | 0.01585 | 0.01724 |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 2 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `train_mean`: validation 175, held-out 177.3 on `mae`
