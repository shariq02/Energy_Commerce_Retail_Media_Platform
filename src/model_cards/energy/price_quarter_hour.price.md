# Model card: price_quarter_hour.price

_model `quantile_gbt_lightgbm`, dataset `price_quarter_hour`, frozen version 37, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02, R04, R08, R10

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
- held-out read: partition test, frozen_delta_version 37, rows 30336, time_min 2026-01-01 00:00:00, time_max 2026-11-12 00:00:00, groups 316
- frame: 17476 rows, columns 45, rows by partition {'validation': 17476}

## Training

- model family: quantile_gbt_lightgbm; MLflow run `1d277cb9dacb4f958abb16a0a5aed86d`
- parameters: {'quantiles': [0.1, 0.5, 0.9], 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | quantile_gbt_lightgbm held-out | quantile_gbt_lightgbm validation | persistence held-out |
|---|---|---|---|
| interval_coverage_80 | 0.4138 | 0.601 |  |
| mae | 39.06 | 18.38 | 42.93 |
| mean_error | -25.17 | -1.088 | -1.078 |
| mean_error_relative | -0.2062 | -0.01232 | -0.008831 |
| pinball_q10 | 7.036 | 4.725 |  |
| pinball_q50 | 19.53 | 9.192 | 21.47 |
| pinball_q90 | 17.71 | 5.528 |  |
| primary_change_relative | 1.125 |  | 0.2952 |
| rmse | 56.11 | 28.97 | 65.12 |
| skill_mae | 0.09015 | 0.4454 |  |
| skill_pinball_q10 | 0.4366 | 0.4306 |  |
| skill_pinball_q50 | 0.3538 | 0.4267 |  |
| skill_pinball_q90 | 0.1271 | 0.4218 |  |
| skill_primary | 0.09015 |  |  |
| skill_primary_ci_high | 0.2363 |  |  |
| skill_primary_ci_low | -0.1184 |  |  |
| skill_rmse | 0.1383 | 0.4392 |  |

## Flags

- validation-to-test degradation above the threshold: primary metric +112.5% worse than on validation
- skill interval includes zero: interval -0.1184 to 0.2363

## Conditions and known limits

- skill interval -0.1184 to 0.2363 includes zero
- primary metric +112.5% worse than on validation; revalidate on newer data before relying on it
- 80% interval covers 41.4%, target 80% plus or minus 10%

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `persistence`: validation 33.15, held-out 42.93 on `mae`
