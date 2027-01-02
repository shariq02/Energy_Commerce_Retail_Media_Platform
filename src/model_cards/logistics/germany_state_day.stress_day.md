# Model card: germany_state_day.stress_day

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

- estimates the probability that a German state has many late trains on a day with a high power price
- target `target_is_stress_day`, dataset `germany_state_day`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 3312 rows, columns 37, rows by partition {'test': 3312}
- held-out read: partition test, frozen_delta_version 23, rows 3254, time_min 2026-05-01 00:00:00, time_max 2026-11-23 00:00:00, groups 207
- frame: 1888 rows, columns 37, rows by partition {'validation': 1888}

## Training

- model family: gbt_lightgbm; MLflow run `b4e0bb1f6dcc4e6ebedcde9416152e24`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.1266 | 0.0339 | 0.1266 |
| calibration_error | 0.07923 | 0.02963 | 0.1145 |
| log_loss | 0.3875 | 0.1457 | 0.5695 |
| pr_auc | 0.5092 | 0.3928 | 0.1266 |
| pr_auc_lift | 4.022 | 11.59 | 1 |
| primary_change_relative | -0.2963 |  | -2.735 |
| skill_primary | 0.3826 |  |  |
| skill_primary_ci_high | 0.4458 |  |  |
| skill_primary_ci_low | 0.3236 |  |  |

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
