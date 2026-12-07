# Model card: session_revenue.revenue

_model `ridge`, dataset `session_revenue`, frozen version 98, primary metric `mae` (lower is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_session_revenue`
- baseline fallback: `train_mean`

## Intended use

- estimates the revenue of a GA4 session that ends in a purchase
- target `target_session_revenue`, dataset `session_revenue`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 615 rows, columns 21, rows by partition {'test': 615}
- held-out read: partition test, frozen_delta_version 98, rows 615, groups 560
- frame: 562 rows, columns 21, rows by partition {'validation': 562}

## Training

- model family: ridge; MLflow run `24597705e57f4589b5aaaf2fb8e970e8`
- parameters: {'row_fraction': 1.0, 'alpha': 100.0}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | ridge held-out | ridge validation | train_mean held-out |
|---|---|---|---|
| mae | 56.45 | 56.88 | 56.98 |
| mean_error | 0.4336 | -4.421 | 0.04092 |
| mean_error_relative | 0.005219 | -0.05084 | 0.0004925 |
| primary_change_relative | -0.007519 |  | -0.01535 |
| rmse | 99.18 | 97.6 | 100.2 |
| skill_mae | 0.009261 | 0.01707 |  |
| skill_primary | 0.009261 |  |  |
| skill_primary_ci_high | 0.0333 |  |  |
| skill_primary_ci_low | -0.02119 |  |  |
| skill_rmse | 0.009722 | 0.01088 |  |

## Flags

- skill interval includes zero: interval -0.02119 to 0.0333

## Conditions and known limits

- skill interval -0.02119 to 0.0333 includes zero

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `train_mean`: validation 57.87, held-out 56.98 on `mae`
