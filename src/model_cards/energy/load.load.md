# Model card: load.load

_model `gbt_lightgbm`, dataset `load`, frozen version 66, primary metric `mae` (lower is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_value_mwh`
- baseline fallback: `seasonal_mean`

## Intended use

- estimates the electricity load in MWh
- target `target_value_mwh`, dataset `load`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 4073 rows, columns 106, rows by partition {'test': 4073}
- held-out read: partition test, frozen_delta_version 66, rows 4073, time_min 2025-01-01 00:00:00, time_max 2026-11-10 00:00:00, groups 679
- frame: 2184 rows, columns 106, rows by partition {'validation': 2184}

## Training

- model family: gbt_lightgbm; MLflow run `dd88f998d6f14cf4b24d47c547916fd8`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | seasonal_mean held-out |
|---|---|---|---|
| mae | 2.459e+04 | 2.299e+04 | 6.491e+04 |
| mean_error | 5203 | 737.9 | 4.606e+04 |
| mean_error_relative | 0.009608 | 0.001345 | 0.08504 |
| primary_change_relative | 0.06952 |  | 0.1386 |
| rmse | 4.169e+04 | 4.022e+04 | 1.273e+05 |
| skill_mae | 0.6212 | 0.5967 |  |
| skill_primary | 0.6212 |  |  |
| skill_primary_ci_high | 0.6603 |  |  |
| skill_primary_ci_low | 0.5786 |  |  |
| skill_rmse | 0.6726 | 0.6349 |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `seasonal_mean`: validation 5.7e+04, held-out 6.491e+04 on `mae`
