# Model card: solar_storage_buildout.units_added

_model `poisson_gbt_lightgbm`, dataset `solar_storage_buildout`, frozen version 23, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: regression_count
- target: `target_units_added`
- baseline fallback: `seasonal_mean`

## Intended use

- estimates the number of solar and storage units commissioned per state and month
- target `target_units_added`, dataset `solar_storage_buildout`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 352 rows, columns 15, rows by partition {'test': 352}
- held-out read: partition test, frozen_delta_version 23, rows 352, time_min 2025-08-01 00:00:00, time_max 2026-06-01 00:00:00, groups 11
- frame: 192 rows, columns 15, rows by partition {'validation': 192}

## Training

- model family: poisson_gbt_lightgbm; MLflow run `b575f20cd11e4b928b575923a5b12d7b`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | poisson_gbt_lightgbm held-out | poisson_gbt_lightgbm validation | seasonal_mean held-out |
|---|---|---|---|
| mae | 704.1 | 665.4 | 1833 |
| mean_error | 414.1 | 565.1 | -1832 |
| mean_error_relative | 0.1149 | 0.1423 | -0.5082 |
| primary_change_relative | 0.05819 |  | -0.1617 |
| rmse | 1121 | 1125 | 2693 |
| skill_mae | 0.616 | 0.6958 |  |
| skill_primary | 0.616 |  |  |
| skill_primary_ci_high | 0.7289 |  |  |
| skill_primary_ci_low | 0.4319 |  |  |
| skill_rmse | 0.5837 | 0.6371 |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `seasonal_mean`: validation 2187, held-out 1833 on `mae`
