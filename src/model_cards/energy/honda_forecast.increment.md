# Model card: honda_forecast.increment

_model `gbt_lightgbm`, dataset `honda_forecast`, frozen version 37, primary metric `mae` (lower is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02, R07, R11

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_increment`
- baseline fallback: `persistence`

## Intended use

- estimates the next energy increment of a Honda site channel
- target `target_increment`, dataset `honda_forecast`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 131394 rows, columns 23, rows by partition {'test': 131394}
- held-out read: partition test, frozen_delta_version 37, rows 131394, time_min 2023-01-01 00:00:00, time_max 2023-12-31 00:00:00, groups 365
- frame: 131040 rows, columns 23, rows by partition {'validation': 131040}

## Training

- model family: gbt_lightgbm; MLflow run `586a6a35ece94701a297498f8e746729`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | persistence held-out |
|---|---|---|---|
| mae | 20.45 | 17.94 | 23.28 |
| mean_error | 2.671 | 1.579 | 0.02136 |
| mean_error_relative | 0.07036 | 0.04027 | 0.0005626 |
| primary_change_relative | 0.1396 |  | 0.1468 |
| rmse | 37.81 | 35.29 | 49.99 |
| skill_mae | 0.1217 | 0.1162 |  |
| skill_primary | 0.1217 |  |  |
| skill_primary_ci_high | 0.1404 |  |  |
| skill_primary_ci_low | -0.02056 |  |  |
| skill_rmse | 0.2437 | 0.233 |  |

## Segments

| segment | skill | decision | detail |
|---|---|---|---|
| electricity_combined_heat_and_power | -0.02516 | not_approved | negative skill |
| electricity_solar_photovoltaic | 0.04241 | approved_with_conditions | no segment interval |
| electricity_total | 0.216 | approved_with_conditions | no segment interval |

## Flags

- skill interval includes zero: interval -0.02056 to 0.1404

## Conditions and known limits

- skill interval -0.02056 to 0.1404 includes zero
- segments not approved: electricity_combined_heat_and_power
- segments with positive skill but no uncertainty interval, conditional until an interval is recorded: electricity_solar_photovoltaic (0.0424), electricity_total (0.216)

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `persistence`: validation 20.3, held-out 23.28 on `mae`
