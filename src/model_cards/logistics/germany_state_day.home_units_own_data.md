# Model card: germany_state_day.home_units_own_data

_model `poisson_gbt_lightgbm`, dataset `germany_state_day`, frozen version 23, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: regression_count
- target: `target_home_units_added`
- baseline fallback: `four_weeks_before`

## Intended use

- estimates the number of home solar and battery units that start in a German state on a day; it reads only the purchase history and the calendar
- target `target_home_units_added`, dataset `germany_state_day`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 3312 rows, columns 16, rows by partition {'test': 3312}
- held-out read: partition test, frozen_delta_version 23, rows 976, time_min 2026-05-01 00:00:00, time_max 2026-06-30 00:00:00, groups 61
- frame: 1888 rows, columns 16, rows by partition {'validation': 1888}

## Training

- model family: poisson_gbt_lightgbm; MLflow run `ec390703b2f641aaa96fbcf57a8656a6`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | poisson_gbt_lightgbm held-out | poisson_gbt_lightgbm validation | four_weeks_before held-out |
|---|---|---|---|
| mae | 53.63 | 53.08 | 71 |
| mean_error | -8.592 | -17.38 | 3.277 |
| mean_error_relative | -0.0292 | -0.08074 | 0.01114 |
| primary_change_relative | 0.01029 |  | -0.09272 |
| rmse | 113.5 | 103.7 | 157.5 |
| skill_mae | 0.2447 | 0.3217 |  |
| skill_primary | 0.2447 |  |  |
| skill_primary_ci_high | 0.3885 |  |  |
| skill_primary_ci_low | 0.005192 |  |  |
| skill_rmse | 0.279 | 0.2524 |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 6 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `four_weeks_before`: validation 78.26, held-out 71 on `mae`
