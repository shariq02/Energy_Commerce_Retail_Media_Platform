# Model card: price_quarter_hour.price

_model `quantile_gbt_lightgbm`, dataset `price_quarter_hour`, frozen version 22, primary metric `mae` (lower is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02, R04, R08

## Purpose and task

- paradigm: supervised; task type: regression_price
- target: `target_price_eur_per_mwh`
- baseline fallback: `persistence`

## Intended use

- estimates the quarter-hour electricity price in EUR per MWh
- target `target_price_eur_per_mwh`, dataset `price_quarter_hour`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 30336 rows, columns 45, rows by partition {'test': 30336}
- held-out read: partition test, frozen_delta_version 22, rows 30336, time_min 2026-01-01 00:00:00, time_max 2026-11-12 00:00:00, groups 316
- frame: 17476 rows, columns 45, rows by partition {'validation': 17476}

## Training

- model family: quantile_gbt_lightgbm; MLflow run `c23ad481dc6b4626a838b4b1de57fe33`
- parameters: {'quantiles': [0.1, 0.5, 0.9], 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | quantile_gbt_lightgbm held-out | quantile_gbt_lightgbm validation | persistence held-out |
|---|---|---|---|
| interval_coverage_80 | 0.4133 | 0.6076 |  |
| mae | 39.14 | 18.59 | 42.93 |
| mean_error | -25.4 | -0.9708 | -1.078 |
| mean_error_relative | -0.2081 | -0.01099 | -0.008831 |
| pinball_q10 | 6.941 | 4.629 |  |
| pinball_q50 | 19.57 | 9.294 | 21.47 |
| pinball_q90 | 18.24 | 5.6 |  |
| primary_change_relative | 1.106 |  | 0.2952 |
| rmse | 56.37 | 29.71 | 65.12 |
| skill_mae | 0.08842 | 0.4392 |  |
| skill_pinball_q10 | 0.4442 | 0.4422 |  |
| skill_pinball_q50 | 0.3526 | 0.4203 |  |
| skill_pinball_q90 | 0.1012 | 0.4143 |  |
| skill_primary | 0.08842 |  |  |
| skill_primary_ci_high | 0.2287 |  |  |
| skill_primary_ci_low | -0.1328 |  |  |
| skill_rmse | 0.1344 | 0.4247 |  |

## Flags

- validation-to-test degradation above the threshold: primary metric +110.6% worse than on validation
- skill interval includes zero: interval -0.1328 to 0.2287

## Conditions and known limits

- skill interval -0.1328 to 0.2287 includes zero
- primary metric +110.6% worse than on validation; revalidate on newer data before relying on it
- 80% interval covers 41.3%, target 80% plus or minus 10%

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `persistence`: validation 33.15, held-out 42.93 on `mae`
