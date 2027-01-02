# Model card: session_revenue.revenue

_model `ridge`, dataset `session_revenue`, frozen version 179, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02, R10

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

- frame: 589 rows, columns 21, rows by partition {'test': 589}
- held-out read: partition test, frozen_delta_version 179, rows 589, groups 542
- frame: 533 rows, columns 21, rows by partition {'validation': 533}

## Training

- model family: ridge; MLflow run `3301d633eb2942cfac13fbe83485452d`
- parameters: {'row_fraction': 1.0, 'alpha': 100.0}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | ridge held-out | ridge validation | train_mean held-out |
|---|---|---|---|
| mae | 56.55 | 56.02 | 57.38 |
| mean_error | 0.3453 | -3.968 | 0.6141 |
| mean_error_relative | 0.004141 | -0.04562 | 0.007364 |
| primary_change_relative | 0.009453 |  | -0.002054 |
| rmse | 99.36 | 97.24 | 100.6 |
| skill_mae | 0.01443 | 0.02566 |  |
| skill_primary | 0.01443 |  |  |
| skill_primary_ci_high | 0.03765 |  |  |
| skill_primary_ci_low | -0.009563 |  |  |
| skill_rmse | 0.01208 | 0.01696 |  |

## Flags

- skill interval includes zero: interval -0.009563 to 0.03765

## Conditions and known limits

- skill interval -0.009563 to 0.03765 includes zero

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `train_mean`: validation 57.49, held-out 57.38 on `mae`
