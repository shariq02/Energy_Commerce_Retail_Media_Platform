# Model card: load.load

_model `gbt_lightgbm`, dataset `load`, frozen version 123, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R04, R10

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

- frame: 1883 rows, columns 99, rows by partition {'test': 1883}
- held-out read: partition test, frozen_delta_version 123, rows 1883, time_min 2026-01-01 00:00:00, time_max 2026-11-10 00:00:00, groups 314
- frame: 1092 rows, columns 99, rows by partition {'validation': 1092}

## Training

- model family: gbt_lightgbm; MLflow run `d60a788f42594fa18cedcdf958b89077`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | seasonal_mean held-out |
|---|---|---|---|
| mae | 2.405e+04 | 1.936e+04 | 6.146e+04 |
| mean_error | 5823 | 2346 | 4.043e+04 |
| mean_error_relative | 0.0109 | 0.004323 | 0.07566 |
| primary_change_relative | 0.2423 |  | 0.04304 |
| rmse | 4.087e+04 | 3.51e+04 | 1.252e+05 |
| skill_mae | 0.6087 | 0.6715 |  |
| skill_primary | 0.6087 |  |  |
| skill_primary_ci_high | 0.6473 |  |  |
| skill_primary_ci_low | 0.5603 |  |  |
| skill_rmse | 0.6735 | 0.6989 |  |

## Flags

- validation-to-test degradation above the threshold: primary metric +24.2% worse than on validation

## Conditions and known limits

- primary metric +24.2% worse than on validation; revalidate on newer data before relying on it

## Disclosures

- the held-out partition was read in at least 4 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `seasonal_mean`: validation 5.892e+04, held-out 6.146e+04 on `mae`
