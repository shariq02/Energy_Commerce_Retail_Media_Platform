# Model card: us_goods_flow_weekly.change_own_data

_model `gbt_lightgbm`, dataset `us_goods_flow_weekly`, frozen version 23, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_flow_log_change`
- baseline fallback: `no_change`

## Intended use

- estimates the weekly change of the rail carloads of a good or of a barge rate; it reads only the flow history and the calendar
- target `target_flow_log_change`, dataset `us_goods_flow_weekly`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 4831 rows, columns 20, rows by partition {'test': 4831}
- held-out read: partition test, frozen_delta_version 23, rows 4831, time_min 2025-01-06 00:00:00, time_max 2026-12-07 00:00:00, groups 101
- frame: 2492 rows, columns 20, rows by partition {'validation': 2492}

## Training

- model family: gbt_lightgbm; MLflow run `86f1e26b519148b8af6f001c5f370a62`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | no_change held-out |
|---|---|---|---|
| mae | 0.05457 | 0.06121 | 0.06125 |
| mean_error | -0.000337 | -0.0009667 | -0.002457 |
| mean_error_relative | -0.005502 | -0.01298 | -0.04012 |
| primary_change_relative | -0.1085 |  | -0.1778 |
| rmse | 0.07778 | 0.09463 | 0.0923 |
| skill_mae | 0.1092 | 0.1784 |  |
| skill_primary | 0.1092 |  |  |
| skill_primary_ci_high | 0.1815 |  |  |
| skill_primary_ci_low | 0.05294 |  |  |
| skill_rmse | 0.1573 | 0.176 |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 2 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `no_change`: validation 0.0745, held-out 0.06125 on `mae`
