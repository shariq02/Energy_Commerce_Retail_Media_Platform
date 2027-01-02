# Model card: brazil_state_day.orders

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

- estimates the number of marketplace orders of a Brazilian state and day
- target `target_orders`, dataset `brazil_state_day`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 1431 rows, columns 33, rows by partition {'test': 1431}
- held-out read: partition test, frozen_delta_version 23, rows 1431, time_min 2018-07-01 00:00:00, time_max 2018-08-22 00:00:00, groups 53
- frame: 1188 rows, columns 33, rows by partition {'validation': 1188}

## Training

- model family: poisson_gbt_lightgbm; MLflow run `9d005800432542d9a96765e963b4c3c8`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | poisson_gbt_lightgbm held-out | poisson_gbt_lightgbm validation | week_before held-out |
|---|---|---|---|
| mae | 2.707 | 2.106 | 3.324 |
| mean_error | -0.4848 | -0.5847 | -0.1579 |
| mean_error_relative | -0.05645 | -0.0642 | -0.01839 |
| primary_change_relative | 0.2857 |  | 0.3096 |
| rmse | 6.392 | 4.444 | 7.813 |
| skill_mae | 0.1854 | 0.1703 |  |
| skill_primary | 0.1854 |  |  |
| skill_primary_ci_high | 0.2405 |  |  |
| skill_primary_ci_low | 0.1162 |  |  |
| skill_rmse | 0.1818 | 0.09423 |  |

## Flags

- validation-to-test degradation above the threshold: primary metric +28.6% worse than on validation

## Conditions and known limits

- primary metric +28.6% worse than on validation; revalidate on newer data before relying on it

## Disclosures

- the held-out partition was read in at least 6 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `week_before`: validation 2.538, held-out 3.324 on `mae`
