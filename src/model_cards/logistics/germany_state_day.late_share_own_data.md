# Model card: germany_state_day.late_share_own_data

_model `gbt_lightgbm`, dataset `germany_state_day`, frozen version 23, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_train_late_share`
- baseline fallback: `last_four_weeks`

## Intended use

- estimates the share of late train stops of a German state and day; it reads only the train history and the calendar
- target `target_train_late_share`, dataset `germany_state_day`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 3312 rows, columns 18, rows by partition {'test': 3312}
- held-out read: partition test, frozen_delta_version 23, rows 3312, time_min 2026-05-01 00:00:00, time_max 2026-11-23 00:00:00, groups 207
- frame: 1888 rows, columns 18, rows by partition {'validation': 1888}

## Training

- model family: gbt_lightgbm; MLflow run `67a1e5c67adc424898469432237cafe7`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | last_four_weeks held-out |
|---|---|---|---|
| mae | 0.03251 | 0.03534 | 0.03953 |
| mean_error | -0.003852 | -0.008497 | -0.001865 |
| mean_error_relative | -0.02036 | -0.04935 | -0.009857 |
| primary_change_relative | -0.08004 |  | -0.1293 |
| rmse | 0.04391 | 0.05168 | 0.05229 |
| skill_mae | 0.1774 | 0.2214 |  |
| skill_primary | 0.1774 |  |  |
| skill_primary_ci_high | 0.2149 |  |  |
| skill_primary_ci_low | 0.1437 |  |  |
| skill_rmse | 0.1602 | 0.1546 |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 2 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `last_four_weeks`: validation 0.04539, held-out 0.03953 on `mae`
