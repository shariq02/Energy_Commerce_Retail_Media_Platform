# Model card: cross_border_spread.spread

_model `gbt_lightgbm`, dataset `cross_border_spread`, frozen version 12, primary metric `mae` (lower is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_spread_eur_per_mwh`
- baseline fallback: `seasonal_naive`

## Intended use

- estimates the day-ahead price spread to a neighbouring market in EUR per MWh
- target `target_spread_eur_per_mwh`, dataset `cross_border_spread`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 8437 rows, columns 23, rows by partition {'test': 8437}
- held-out read: partition test, frozen_delta_version 12, rows 8437, time_min 2025-01-01 00:00:00, time_max 2026-10-12 00:00:00, groups 649
- frame: 4732 rows, columns 23, rows by partition {'validation': 4732}

## Training

- model family: gbt_lightgbm; MLflow run `3ab62967e0244302b88ba334ed37d1aa`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | seasonal_naive held-out |
|---|---|---|---|
| mae | 13.01 | 12.68 | 17.27 |
| mean_error | 0.03127 | -0.4315 | 0.1431 |
| mean_error_relative | 0.001927 | -0.02619 | 0.008815 |
| primary_change_relative | 0.02583 |  | 0.05778 |
| rmse | 19.49 | 20.37 | 26.23 |
| skill_mae | 0.2469 | 0.2234 |  |
| skill_primary | 0.2469 |  |  |
| skill_primary_ci_high | 0.2695 |  |  |
| skill_primary_ci_low | 0.2253 |  |  |
| skill_rmse | 0.2569 | 0.2331 |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `seasonal_naive`: validation 16.33, held-out 17.27 on `mae`
