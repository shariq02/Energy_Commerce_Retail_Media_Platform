# Model card: us_goods_flow_weekly.change

_model `gbt_lightgbm`, dataset `us_goods_flow_weekly`, frozen version 23, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02, R10

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_flow_log_change`
- baseline fallback: `no_change`

## Intended use

- estimates the weekly change of the rail carloads of a good or of a barge rate
- target `target_flow_log_change`, dataset `us_goods_flow_weekly`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 4831 rows, columns 52, rows by partition {'test': 4831}
- held-out read: partition test, frozen_delta_version 23, rows 4831, time_min 2025-01-06 00:00:00, time_max 2026-12-07 00:00:00, groups 101
- frame: 2492 rows, columns 52, rows by partition {'validation': 2492}

## Training

- model family: gbt_lightgbm; MLflow run `6c9574a72ef14c53aa2b4ea1190c844a`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | no_change held-out |
|---|---|---|---|
| mae | 0.05995 | 0.06568 | 0.06125 |
| mean_error | -0.004195 | -0.01602 | -0.002457 |
| mean_error_relative | -0.06849 | -0.2151 | -0.04012 |
| primary_change_relative | -0.08725 |  | -0.1778 |
| rmse | 0.0825 | 0.09821 | 0.0923 |
| skill_mae | 0.02127 | 0.1183 |  |
| skill_primary | 0.02127 |  |  |
| skill_primary_ci_high | 0.1038 |  |  |
| skill_primary_ci_low | -0.03925 |  |  |
| skill_rmse | 0.1062 | 0.1448 |  |

## Flags

- skill interval includes zero: interval -0.03925 to 0.1038

## Conditions and known limits

- skill interval -0.03925 to 0.1038 includes zero

## Disclosures

- the held-out partition was read in at least 2 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `no_change`: validation 0.0745, held-out 0.06125 on `mae`
