# Model card: retail_demand_monthly.volume_change

_model `ridge`, dataset `retail_demand_monthly`, frozen version 25, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_retail_volume_change`
- baseline fallback: `persistence`

## Intended use

- estimates the monthly change of the German retail volume
- target `target_retail_volume_change`, dataset `retail_demand_monthly`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 33 rows, columns 12, rows by partition {'test': 33}
- held-out read: partition test, frozen_delta_version 25, rows 33, time_min 2024-01-01 00:00:00, time_max 2026-09-01 00:00:00, groups 33
- frame: 11 rows, columns 12, rows by partition {'validation': 11}

## Training

- model family: ridge; MLflow run `ac924c1c239540fd8ca22b9a8e5c9458`
- parameters: {'row_fraction': 1.0, 'alpha': 100.0}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | ridge held-out | ridge validation | persistence held-out |
|---|---|---|---|
| mae | 5.268 | 5.044 | 8.221 |
| mean_error | 1.23 | 1.556 | 0.1788 |
| mean_error_relative | 0.2394 | 0.3072 | 0.03481 |
| primary_change_relative | 0.04437 |  | -0.05602 |
| rmse | 7.377 | 7.196 | 11.05 |
| skill_mae | 0.3592 | 0.4208 |  |
| skill_primary | 0.3592 |  |  |
| skill_primary_ci_high | 0.498 |  |  |
| skill_primary_ci_low | 0.1608 |  |  |
| skill_rmse | 0.3322 | 0.3374 |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `persistence`: validation 8.709, held-out 8.221 on `mae`
