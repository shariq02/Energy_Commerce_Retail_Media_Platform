# Model card: germany_state_day.home_units

_model `poisson_gbt_lightgbm`, dataset `germany_state_day`, frozen version 23, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02, R10

## Purpose and task

- paradigm: supervised; task type: regression_count
- target: `target_home_units_added`
- baseline fallback: `four_weeks_before`

## Intended use

- estimates the number of home solar and battery units that start in a German state on a day
- target `target_home_units_added`, dataset `germany_state_day`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 3312 rows, columns 37, rows by partition {'test': 3312}
- held-out read: partition test, frozen_delta_version 23, rows 976, time_min 2026-05-01 00:00:00, time_max 2026-06-30 00:00:00, groups 61
- frame: 1888 rows, columns 37, rows by partition {'validation': 1888}

## Training

- model family: poisson_gbt_lightgbm; MLflow run `2844d13e7b8549ac9dd65eefced03c25`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | poisson_gbt_lightgbm held-out | poisson_gbt_lightgbm validation | four_weeks_before held-out |
|---|---|---|---|
| mae | 58.13 | 53.95 | 71 |
| mean_error | -2.593 | -11.34 | 3.277 |
| mean_error_relative | -0.008813 | -0.05268 | 0.01114 |
| primary_change_relative | 0.07747 |  | -0.09272 |
| rmse | 115.2 | 101.9 | 157.5 |
| skill_mae | 0.1814 | 0.3107 |  |
| skill_primary | 0.1814 |  |  |
| skill_primary_ci_high | 0.336 |  |  |
| skill_primary_ci_low | -0.01538 |  |  |
| skill_rmse | 0.2682 | 0.2654 |  |

## Flags

- skill interval includes zero: interval -0.01538 to 0.336

## Conditions and known limits

- skill interval -0.01538 to 0.336 includes zero

## Disclosures

- the held-out partition was read in at least 6 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `four_weeks_before`: validation 78.26, held-out 71 on `mae`
