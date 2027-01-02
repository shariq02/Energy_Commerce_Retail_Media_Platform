# Model card: germany_state_day.stress_day_own_data

_model `gbt_lightgbm`, dataset `germany_state_day`, frozen version 23, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_stress_day`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a German state has many late trains on a day with a high power price; it reads only the train history and the calendar
- target `target_is_stress_day`, dataset `germany_state_day`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 3312 rows, columns 18, rows by partition {'test': 3312}
- held-out read: partition test, frozen_delta_version 23, rows 3254, time_min 2026-05-01 00:00:00, time_max 2026-11-23 00:00:00, groups 207
- frame: 1888 rows, columns 18, rows by partition {'validation': 1888}

## Training

- model family: gbt_lightgbm; MLflow run `fb13c1b399ab4aa49a1604d0b9f00c1c`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.1266 | 0.0339 | 0.1266 |
| calibration_error | 0.1228 | 0.03335 | 0.1145 |
| log_loss | 0.8493 | 0.2723 | 0.5695 |
| pr_auc | 0.1882 | 0.06878 | 0.1266 |
| pr_auc_lift | 1.487 | 2.029 | 1 |
| primary_change_relative | -1.737 |  | -2.735 |
| skill_primary | 0.06162 |  |  |
| skill_primary_ci_high | 0.09789 |  |  |
| skill_primary_ci_low | 0.03867 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 6 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.0339, held-out 0.1266 on `pr_auc`
