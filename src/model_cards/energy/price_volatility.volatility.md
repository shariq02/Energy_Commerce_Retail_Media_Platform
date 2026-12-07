# Model card: price_volatility.volatility

_model `gbt_lightgbm`, dataset `price_volatility`, frozen version 66, primary metric `mae` (lower is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_price_volatility_next_7d`
- baseline fallback: `persistence`

## Intended use

- estimates the price volatility of the next seven days
- target `target_price_volatility_next_7d`, dataset `price_volatility`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 674 rows, columns 99, rows by partition {'test': 674}
- held-out read: partition test, frozen_delta_version 66, rows 674, time_min 2025-01-01 00:00:00, time_max 2026-11-05 00:00:00, groups 674
- frame: 359 rows, columns 99, rows by partition {'validation': 359}

## Training

- model family: gbt_lightgbm; MLflow run `b5cea7c1ea924892aa585afe5cfafaa5`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | persistence held-out |
|---|---|---|---|
| mae | 12.82 | 11.63 | 12.15 |
| mean_error | 3.495 | -5.325 | 0.1288 |
| mean_error_relative | 0.1138 | -0.1833 | 0.004194 |
| primary_change_relative | 0.1016 |  | -0.04834 |
| rmse | 15.71 | 17.11 | 16.1 |
| skill_mae | -0.05516 | 0.08846 |  |
| skill_primary | -0.05516 |  |  |
| skill_primary_ci_high | 0.08164 |  |  |
| skill_primary_ci_low | -0.2736 |  |  |
| skill_rmse | 0.02424 | 0.1479 |  |

## Flags

- skill interval includes zero: interval -0.2736 to 0.08164
- no skill over the baseline: skill -0.05516

## Conditions and known limits

- skill interval -0.2736 to 0.08164 includes zero

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `persistence`: validation 12.76, held-out 12.15 on `mae`
