# Model card: border_trade_monthly.change

_model `gbt_lightgbm`, dataset `border_trade_monthly`, frozen version 23, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_trade_log_change`
- baseline fallback: `no_change`

## Intended use

- estimates the monthly change of the trade value of a good at a border of the United States
- target `target_trade_log_change`, dataset `border_trade_monthly`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 11682 rows, columns 44, rows by partition {'test': 11682}
- held-out read: partition test, frozen_delta_version 23, rows 11682, time_min 2024-01-01 00:00:00, time_max 2026-06-01 00:00:00, groups 30
- frame: 4284 rows, columns 44, rows by partition {'validation': 4284}

## Training

- model family: gbt_lightgbm; MLflow run `ad450c8dfdba49b6bd52f1af4ba12003`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | no_change held-out |
|---|---|---|---|
| mae | 0.1628 | 0.1456 | 0.1947 |
| mean_error | 0.01 | 0.0007634 | -0.003937 |
| mean_error_relative | 0.0514 | 0.004108 | -0.02022 |
| primary_change_relative | 0.1181 |  | 0.04764 |
| rmse | 0.2948 | 0.2641 | 0.3545 |
| skill_mae | 0.1637 | 0.2164 |  |
| skill_primary | 0.1637 |  |  |
| skill_primary_ci_high | 0.1885 |  |  |
| skill_primary_ci_low | 0.1381 |  |  |
| skill_rmse | 0.1684 | 0.1922 |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 2 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `no_change`: validation 0.1858, held-out 0.1947 on `mae`
