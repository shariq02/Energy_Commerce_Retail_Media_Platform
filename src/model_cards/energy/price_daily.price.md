# Model card: price_daily.price

_model `quantile_gbt_lightgbm`, dataset `price_daily`, frozen version 66, primary metric `mae` (lower is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R04

## Purpose and task

- paradigm: supervised; task type: regression_price
- target: `target_price_eur_per_mwh`
- baseline fallback: `seasonal_naive`

## Intended use

- estimates the daily electricity price in EUR per MWh
- target `target_price_eur_per_mwh`, dataset `price_daily`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 681 rows, columns 98, rows by partition {'test': 681}
- held-out read: partition test, frozen_delta_version 66, rows 681, time_min 2025-01-01 00:00:00, time_max 2026-11-12 00:00:00, groups 681
- frame: 364 rows, columns 98, rows by partition {'validation': 364}

## Training

- model family: quantile_gbt_lightgbm; MLflow run `01769976d7fe45339dae1d4600b9c87d`
- parameters: {'quantiles': [0.1, 0.5, 0.9], 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | quantile_gbt_lightgbm held-out | quantile_gbt_lightgbm validation | seasonal_naive held-out |
|---|---|---|---|
| interval_coverage_80 | 0.7004 | 0.6758 |  |
| mae | 20.29 | 12.45 | 32.74 |
| mean_error | -13.13 | -4.564 | -1.893 |
| mean_error_relative | -0.1267 | -0.0581 | -0.01827 |
| pinball_q10 | 3.797 | 2.928 |  |
| pinball_q50 | 10.14 | 6.224 | 16.37 |
| pinball_q90 | 4.773 | 4.465 |  |
| primary_change_relative | 0.6298 |  | 0.1675 |
| rmse | 28.21 | 21.19 | 45.64 |
| skill_mae | 0.3804 | 0.5561 |  |
| skill_pinball_q10 | 0.5372 | 0.4954 |  |
| skill_pinball_q50 | 0.5721 | 0.5732 |  |
| skill_pinball_q90 | 0.7125 | 0.7342 |  |
| skill_primary | 0.3804 |  |  |
| skill_primary_ci_high | 0.4744 |  |  |
| skill_primary_ci_low | 0.2794 |  |  |
| skill_rmse | 0.3819 | 0.5061 |  |

## Flags

- validation-to-test degradation above the threshold: primary metric +63.0% worse than on validation

## Conditions and known limits

- primary metric +63.0% worse than on validation; revalidate on newer data before relying on it

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `seasonal_naive`: validation 28.04, held-out 32.74 on `mae`
