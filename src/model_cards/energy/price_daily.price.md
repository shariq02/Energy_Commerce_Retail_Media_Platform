# Model card: price_daily.price

_model `gbt_lightgbm`, dataset `price_daily`, frozen version 123, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R04, R10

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

- frame: 316 rows, columns 89, rows by partition {'test': 316}
- held-out read: partition test, frozen_delta_version 123, rows 316, time_min 2026-01-01 00:00:00, time_max 2026-11-12 00:00:00, groups 316
- frame: 182 rows, columns 89, rows by partition {'validation': 182}

## Training

- model family: gbt_lightgbm; MLflow run `c0fd9e38535b43079c395889f1629289`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | seasonal_naive held-out |
|---|---|---|---|
| mae | 22.46 | 10.26 | 39.02 |
| mean_error | -14.45 | 0.2886 | -4.334 |
| mean_error_relative | -0.1203 | 0.003281 | -0.03608 |
| pinball_q50 | 11.23 | 5.131 | 19.51 |
| primary_change_relative | 1.189 |  | 0.5152 |
| rmse | 29.9 | 13.45 | 53.28 |
| skill_mae | 0.4243 | 0.6015 |  |
| skill_primary | 0.4243 |  |  |
| skill_primary_ci_high | 0.5441 |  |  |
| skill_primary_ci_low | 0.2901 |  |  |
| skill_rmse | 0.4388 | 0.639 |  |

## Flags

- validation-to-test degradation above the threshold: primary metric +118.9% worse than on validation

## Conditions and known limits

- primary metric +118.9% worse than on validation; revalidate on newer data before relying on it

## Disclosures

- the held-out partition was read in at least 4 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `seasonal_naive`: validation 25.75, held-out 39.02 on `mae`
