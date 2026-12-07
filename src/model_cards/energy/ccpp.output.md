# Model card: ccpp.output

_model `gbt_lightgbm`, dataset `ccpp`, frozen version 100, primary metric `mae` (lower is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_net_output_mw`
- baseline fallback: `train_mean`

## Intended use

- estimates the net electrical output in MW of a combined cycle power plant from its operating conditions
- target `target_net_output_mw`, dataset `ccpp`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 1447 rows, columns 8, rows by partition {'test': 1447}
- held-out read: partition test, frozen_delta_version 100, rows 1447, groups 1447
- frame: 1369 rows, columns 8, rows by partition {'validation': 1369}

## Training

- model family: gbt_lightgbm; MLflow run `257a50e2c71b481ea783508b9cff9ad3`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | train_mean held-out |
|---|---|---|---|
| mae | 2.273 | 2.503 | 15.03 |
| mean_error | -0.07873 | -0.04592 | 0.01432 |
| mean_error_relative | -0.0001733 | -0.0001009 | 3.152e-05 |
| primary_change_relative | -0.09208 |  | 0.01593 |
| rmse | 3.113 | 3.447 | 17.28 |
| skill_mae | 0.8488 | 0.8308 |  |
| skill_primary | 0.8488 |  |  |
| skill_primary_ci_high | 0.8582 |  |  |
| skill_primary_ci_low | 0.8413 |  |  |
| skill_rmse | 0.8199 | 0.7974 |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `train_mean`: validation 14.79, held-out 15.03 on `mae`
