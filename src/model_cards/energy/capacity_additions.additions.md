# Model card: capacity_additions.additions

_model `poisson_gbt_lightgbm`, dataset `capacity_additions`, frozen version 100, primary metric `mae` (lower is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02

## Purpose and task

- paradigm: supervised; task type: regression_count
- target: `target_capacity_added_mw`
- baseline fallback: `seasonal_mean`

## Intended use

- estimates the capacity in MW added per period
- target `target_capacity_added_mw`, dataset `capacity_additions`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 168 rows, columns 6, rows by partition {'test': 168}
- held-out read: partition test, frozen_delta_version 100, rows 168, time_min 2025-01-01 00:00:00, time_max 2026-09-01 00:00:00, groups 21
- frame: 100 rows, columns 6, rows by partition {'validation': 100}

## Training

- model family: poisson_gbt_lightgbm; MLflow run `237b000e06f44229931a95ea096d86a4`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | poisson_gbt_lightgbm held-out | poisson_gbt_lightgbm validation | seasonal_mean held-out |
|---|---|---|---|
| mae | 172.7 | 152.2 | 173.8 |
| mean_error | -131.7 | -109 | -134.2 |
| mean_error_relative | -0.5066 | -0.4502 | -0.5162 |
| primary_change_relative | 0.1353 |  | 0.1435 |
| rmse | 300.8 | 287.9 | 301.3 |
| skill_mae | 0.006175 | -0.001068 |  |
| skill_primary | 0.006175 |  |  |
| skill_primary_ci_high | 0.02099 |  |  |
| skill_primary_ci_low | -0.01055 |  |  |
| skill_rmse | 0.001642 | -0.004204 |  |

## Flags

- skill interval includes zero: interval -0.01055 to 0.02099

## Conditions and known limits

- skill interval -0.01055 to 0.02099 includes zero

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `seasonal_mean`: validation 152, held-out 173.8 on `mae`
