# Model card: brazil_state_day.orders_own_data

_model `poisson_gbt_lightgbm`, dataset `brazil_state_day`, frozen version 23, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R04, R10

## Purpose and task

- paradigm: supervised; task type: regression_count
- target: `target_orders`
- baseline fallback: `week_before`

## Intended use

- estimates the number of marketplace orders of a Brazilian state and day; it reads only the order history and the calendar
- target `target_orders`, dataset `brazil_state_day`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 1431 rows, columns 25, rows by partition {'test': 1431}
- held-out read: partition test, frozen_delta_version 23, rows 1431, time_min 2018-07-01 00:00:00, time_max 2018-08-22 00:00:00, groups 53
- frame: 1188 rows, columns 25, rows by partition {'validation': 1188}

## Training

- model family: poisson_gbt_lightgbm; MLflow run `1dc2a1df6189463695d2a287f5099045`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | poisson_gbt_lightgbm held-out | poisson_gbt_lightgbm validation | week_before held-out |
|---|---|---|---|
| mae | 2.664 | 2.182 | 3.324 |
| mean_error | -0.2964 | -0.6307 | -0.1579 |
| mean_error_relative | -0.03451 | -0.06925 | -0.01839 |
| primary_change_relative | 0.2211 |  | 0.3096 |
| rmse | 6.176 | 4.765 | 7.813 |
| skill_mae | 0.1984 | 0.1403 |  |
| skill_primary | 0.1984 |  |  |
| skill_primary_ci_high | 0.2492 |  |  |
| skill_primary_ci_low | 0.131 |  |  |
| skill_rmse | 0.2095 | 0.02886 |  |

## Flags

- validation-to-test degradation above the threshold: primary metric +22.1% worse than on validation

## Conditions and known limits

- primary metric +22.1% worse than on validation; revalidate on newer data before relying on it

## Disclosures

- the held-out partition was read in at least 6 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `week_before`: validation 2.538, held-out 3.324 on `mae`
